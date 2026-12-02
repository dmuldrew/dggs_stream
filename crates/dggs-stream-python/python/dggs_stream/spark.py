"""dggs_stream as an Apache Spark data source (Spark 4.0+ Python Data Source API).

    import dggs_stream.spark

    dggs_stream.spark.register(spark)
    df = (spark.read.format("dggs_stream")
          .option("resolutions", "8,9")
          .option("target_chunks", 256)
          .load("dem.tif"))
    cells = dggs_stream.spark.merge_partials(df)

    # or both steps at once:
    cells = dggs_stream.spark.read(spark, "dem.tif", resolutions=[8, 9])

    -- or in SQL (register() also registers the dggs_stream_merge table function):
    CREATE TEMPORARY VIEW dem_parts USING dggs_stream OPTIONS (path 'dem.tif', resolutions '8,9');
    SELECT * FROM dggs_stream_merge(TABLE(dem_parts));

Each Spark partition scans one partition planned by `dggs_stream.plan_partitions` (a disjoint
set of TIFF tiles or strips), so executors read one raster in parallel and no pixel is read
twice. The data source returns the scan's columns with Spark's signed types plus
`partial_state`: rows where it is null are final cells, the others are shares of cells that
several partitions reach. Weighted H3 overlay on WGS84 tiles can finalize cells inside
a partition. `merge_partials` shuffles rows by the grid's cell index and merges the
partial rows, so
the result equals one unpartitioned scan (up to floating-point summation order).

Options (all optional except the path), with the names and meanings of
`dggs_stream.RasterArrowStream`:

    resolutions          "8" or "7,8,9" (default 8)
    grid                 h3 (default), a5, s2 or healpix
    target_chunks        TIFF tiles or strips per partition (default 256)
    categorical          "true" for categorical aggregation (wide format)
    ground_area          "true" for ground-area-weighted center scans of one single-band
                         EPSG:4326 raster (`pixel_count`, `retained_area_m2`,
                         `area_weighted_sum`, `area_weighted_mean`)
    columns              comma-separated output columns (keep the grid's index and resolution)
    crs, nodata, bbox    CRS override, NoData override, "minx,miny,maxx,maxy" in WGS84
    transfer             assign_centers (default) or overlay (single-band continuous)
    valid_coverage_threshold   minimum valid share of covered area for overlay
    band, sampling, overlap_rule, spectral_formula, nir_band, red_band, green_band,
    blue_band, swir_band, quantiles, remap, min_count, min_mean, max_mean,
    min_majority_fraction, strict_transforms

Pass the same `categorical`, `ground_area`, `columns`, `quantiles` and filters to
`merge_partials` (`read` does this), so merged rows have the scan's columns and pass the
same filters. The `dggs_stream_merge` SQL function recognises categorical and ground-area
scans from their columns.

With filter pushdown (Spark 4.1+, `register(spark, pushdown=True)` or
`spark.sql.python.filterPushdown.enabled` set before `register`), `WHERE` filters on `resolution` (`=`, `IN`, `<`, `<=`, `>`, `>=`) and on
`partial_state IS [NOT] NULL` are pushed into the scan: only matching resolutions are
indexed, and only final or only partial rows are produced. Filters on statistics (`count`,
`mean`, ...) are left to Spark: before the merge they would see a partition's share of an
edge cell, and after the merge Spark cannot push them through it, so narrow the scan with
the options above (`min_count`, ...) instead. `LIMIT` and column selection apply after the
scan; use `columns` to project.

Every executor needs this package (with its native library) and must be able to open the
path: a shared file system or an `http(s)://` / `s3://` URL.
"""

from __future__ import annotations

from typing import Any, Dict, Iterator, List, Mapping, Optional, Sequence

import pyarrow as pa

import dggs_stream

from ._options import _normalize_grid

SHORT_NAME = "dggs_stream"

# Spark option name -> parser of its string value. Spark lower-cases option keys.
_INT = int
_FLOAT = float
_STR = str


def _bool(value: str) -> bool:
    lowered = str(value).strip().lower()
    if lowered in ("true", "1", "yes"):
        return True
    if lowered in ("false", "0", "no"):
        return False
    raise ValueError(f"expected true or false, got {value!r}")


def _int_list(value: str) -> List[int]:
    return [int(v) for v in str(value).split(",") if v.strip()]


def _str_list(value: str) -> List[str]:
    return [v.strip() for v in str(value).split(",") if v.strip()]


_SCAN_OPTIONS = {
    "resolutions": _int_list,
    "grid": _normalize_grid,
    "categorical": _bool,
    "ground_area": _bool,
    "crs": _STR,
    "nodata": _FLOAT,
    "bbox": _STR,
    "columns": _str_list,
    "strict_transforms": _bool,
    "band": _INT,
    "sampling": _STR,
    "transfer": _STR,
    "valid_coverage_threshold": _FLOAT,
    "overlap_rule": _STR,
    "spectral_formula": _STR,
    "nir_band": _INT,
    "red_band": _INT,
    "green_band": _INT,
    "blue_band": _INT,
    "swir_band": _INT,
    "quantiles": _STR,
    "remap": _STR,
    "min_count": _FLOAT,
    "min_mean": _FLOAT,
    "max_mean": _FLOAT,
    "min_majority_fraction": _FLOAT,
}
_PLAN_OPTIONS = ("crs", "bbox", "overlap_rule")
_MERGE_OPTIONS = (
    "categorical",
    "ground_area",
    "columns",
    "quantiles",
    "min_count",
    "min_mean",
    "max_mean",
    "min_majority_fraction",
)
_OTHER_OPTIONS = ("path", "target_chunks")

# Spark has no unsigned integers. Keep all 64 bits of a cell ID in a signed long.
_SIGNED = {
    pa.uint8(): pa.int16(),
    pa.uint16(): pa.int32(),
    pa.uint32(): pa.int64(),
    pa.uint64(): pa.int64(),
    pa.large_binary(): pa.binary(),
    pa.large_string(): pa.string(),
}
_CELL_INDEX_COLUMNS = {f"{grid}_index": grid for grid in dggs_stream.GRIDS}


def _signed_schema(schema: pa.Schema) -> pa.Schema:
    return pa.schema(
        [pa.field(f.name, _SIGNED.get(f.type, f.type), nullable=True) for f in schema]
    )


def _to_schema(batch: pa.RecordBatch, schema: pa.Schema) -> pa.RecordBatch:
    """Cast `batch` to `schema`, adding a null column for any field it lacks."""
    names = batch.schema.names
    columns = []
    for field in schema:
        if field.name in names:
            column = batch.column(names.index(field.name))
            signed_cell = (
                field.name in _CELL_INDEX_COLUMNS
                and column.type == pa.uint64()
                and field.type == pa.int64()
            )
            columns.append(column.cast(field.type, safe=not signed_cell))
        else:
            columns.append(pa.nulls(batch.num_rows, field.type))
    return pa.RecordBatch.from_arrays(columns, schema=schema)


def _merge_key(names: Sequence[str]) -> tuple[str, str]:
    missing = [name for name in ("resolution", dggs_stream.PARTIAL_STATE_COLUMN) if name not in names]
    if missing:
        raise ValueError(f"dggs_stream merge needs a partitioned scan; missing column(s): {', '.join(missing)}")
    keys = [name for name in _CELL_INDEX_COLUMNS if name in names]
    if len(keys) != 1:
        raise ValueError("dggs_stream merge needs exactly one grid index column")
    return keys[0], _CELL_INDEX_COLUMNS[keys[0]]


def _parse_options(options: Mapping[str, Any]) -> Dict[str, Any]:
    """Spark's string options as typed `RasterArrowStream` arguments."""
    lowered = {str(k).lower(): v for k, v in options.items()}
    unknown = sorted(set(lowered) - set(_SCAN_OPTIONS) - set(_OTHER_OPTIONS))
    if unknown:
        raise ValueError(f"unknown dggs_stream option(s): {', '.join(unknown)}")
    if "path" not in lowered:
        raise ValueError("dggs_stream needs a path: spark.read.format('dggs_stream').load(path)")
    parsed: Dict[str, Any] = {"path": str(lowered["path"])}
    parsed["target_chunks"] = int(lowered.get("target_chunks", 256))
    for name, parse in _SCAN_OPTIONS.items():
        if name in lowered and lowered[name] is not None:
            try:
                parsed[name] = parse(lowered[name])
            except ValueError as exc:
                raise ValueError(f"dggs_stream option {name}: {exc}") from None
    parsed.setdefault("resolutions", [8])
    return parsed


def _scan_kwargs(config: Mapping[str, Any]) -> Dict[str, Any]:
    return {k: v for k, v in config.items() if k in _SCAN_OPTIONS}


try:
    from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition
except ImportError as _exc:  # pragma: no cover - exercised only without PySpark 4
    _IMPORT_ERROR: Optional[ImportError] = _exc
    DataSource = DataSourceReader = InputPartition = object  # type: ignore[misc,assignment]
else:
    _IMPORT_ERROR = None

try:  # Spark 4.1+: filter pushdown
    from pyspark.sql.datasource import (
        EqualTo,
        GreaterThan,
        GreaterThanOrEqual,
        In,
        IsNotNull,
        IsNull,
        LessThan,
        LessThanOrEqual,
    )
except ImportError:
    _PUSHDOWN = False
else:
    _PUSHDOWN = True


class RasterPartition(InputPartition):  # type: ignore[misc,valid-type]
    """One `plan_partitions` spec: the TIFF chunks one Spark task scans."""

    def __init__(self, index: int, spec: str) -> None:
        if _IMPORT_ERROR is None:
            super().__init__(index)
        self.index = index
        self.spec = spec


class RasterDataSource(DataSource):  # type: ignore[misc,valid-type]
    """`spark.read.format("dggs_stream")`: see the module documentation for options."""

    @classmethod
    def name(cls) -> str:
        return SHORT_NAME

    def __init__(self, options: Mapping[str, Any]) -> None:
        super().__init__(options)
        self.config = _parse_options(options)
        self._specs: Optional[List[str]] = None
        self._arrow_schema: Optional[pa.Schema] = None

    def specs(self) -> List[str]:
        """The partition specs, planned once from the raster's metadata."""
        if self._specs is None:
            plan = {k: self.config[k] for k in _PLAN_OPTIONS if k in self.config}
            self._specs = dggs_stream.plan_partitions(
                self.config["path"], target_chunks=self.config["target_chunks"], **plan
            )
        return self._specs

    def arrow_schema(self) -> pa.Schema:
        """The partitioned scan's schema in Spark's signed types (with `partial_state`)."""
        if self._arrow_schema is None:
            stream = dggs_stream.RasterArrowStream(
                self.config["path"], partition=self.specs()[0], **_scan_kwargs(self.config)
            )
            self._arrow_schema = _signed_schema(pa.schema(stream))
        return self._arrow_schema

    def schema(self):
        from pyspark.sql.pandas.types import from_arrow_schema

        return from_arrow_schema(self.arrow_schema())

    def reader(self, schema) -> "RasterReader":
        return RasterReader(self.config, self.specs(), self.arrow_schema())


def _resolution_filter(flt: Any) -> Optional[Any]:
    """A predicate on one resolution value for a pushable `resolution` filter, else None."""
    if getattr(flt, "attribute", None) != ("resolution",):
        return None
    if isinstance(flt, IsNotNull):
        return lambda r: True  # every row has a resolution
    if not hasattr(flt, "value"):
        return None
    value = flt.value
    if isinstance(flt, EqualTo):
        return lambda r: r == value
    if isinstance(flt, In):
        values = set(value)
        return lambda r: r in values
    if isinstance(flt, GreaterThan):
        return lambda r: r > value
    if isinstance(flt, GreaterThanOrEqual):
        return lambda r: r >= value
    if isinstance(flt, LessThan):
        return lambda r: r < value
    if isinstance(flt, LessThanOrEqual):
        return lambda r: r <= value
    return None


class RasterReader(DataSourceReader):  # type: ignore[misc,valid-type]
    def __init__(self, config: Mapping[str, Any], specs: Sequence[str], schema: pa.Schema) -> None:
        self.config = dict(config)
        self.specs = list(specs)
        self.arrow_schema = schema
        # Set by pushFilters (Spark 4.1+): "final" or "partial" rows only, "none", or both (None).
        self.rows: Optional[str] = None

    def partitions(self) -> List[RasterPartition]:
        return [RasterPartition(i, spec) for i, spec in enumerate(self.specs)]

    def read(self, partition: RasterPartition) -> Iterator[pa.RecordBatch]:
        import pyarrow.compute as pc

        if not self.config["resolutions"] or self.rows == "none":
            return  # the pushed filters exclude every row
        stream = dggs_stream.RasterArrowStream(
            self.config["path"], partition=partition.spec, **_scan_kwargs(self.config)
        )
        for batch in pa.RecordBatchReader.from_stream(stream):
            if self.rows is not None:
                state = batch.column(batch.schema.get_field_index(dggs_stream.PARTIAL_STATE_COLUMN))
                mask = pc.is_null(state) if self.rows == "final" else pc.is_valid(state)
                batch = batch.filter(mask)
                if batch.num_rows == 0:
                    continue
            yield _to_schema(batch, self.arrow_schema)


class RasterPushdownReader(RasterReader):
    """`RasterReader` with Spark 4.1 filter pushdown.

    Kept separate because Spark refuses a reader that defines `pushFilters` while
    `spark.sql.python.filterPushdown.enabled` is false; `register` picks the reader.
    """

    def pushFilters(self, filters: List[Any]) -> List[Any]:
        """Push `resolution` comparisons and `partial_state IS [NOT] NULL`; keep the rest.

        Both are exact for every row the scan produces, final or partial, so Spark need not
        evaluate them again. Filters on statistics are returned: on partial rows they would
        see only one partition's share of a cell.
        """
        resolutions = list(self.config["resolutions"])
        state = (dggs_stream.PARTIAL_STATE_COLUMN,)
        wanted = {"final", "partial"}
        remaining = []
        for flt in filters:
            keep = _resolution_filter(flt)
            if keep is not None:
                resolutions = [r for r in resolutions if keep(r)]
            elif isinstance(flt, IsNull) and flt.attribute == state:
                wanted &= {"final"}
            elif isinstance(flt, IsNotNull) and flt.attribute == state:
                wanted &= {"partial"}
            else:
                remaining.append(flt)
        self.config["resolutions"] = resolutions
        self.rows = None if len(wanted) == 2 else (wanted.pop() if wanted else "none")
        return remaining


class RasterPushdownDataSource(RasterDataSource):
    """`dggs_stream` with filter pushdown (Spark 4.1+, filter pushdown enabled)."""

    def reader(self, schema) -> "RasterPushdownReader":
        return RasterPushdownReader(self.config, self.specs(), self.arrow_schema())


def _require_pyspark() -> None:
    if _IMPORT_ERROR is not None:
        raise ImportError(
            "dggs_stream.spark needs PySpark 4.0 or later (pyspark.sql.datasource)"
        ) from _IMPORT_ERROR


_PUSHDOWN_CONF = "spark.sql.python.filterPushdown.enabled"


def register(spark, pushdown: Optional[bool] = None) -> None:
    """Register the `dggs_stream` data source and the
    `dggs_stream_merge` SQL table function.

    `pushdown` selects filter pushdown (Spark 4.1+). `None` follows the session's
    `spark.sql.python.filterPushdown.enabled` (false by default); `True` sets it and uses
    pushdown; `False` registers the source without it. Register again after changing that
    setting: Spark rejects a pushdown reader while it is false.

    Spark 4.1.4 and 4.3.0 can reuse a pushed filter on another query built from
    the same source DataFrame (SPARK-58551). Use `pushdown=False` before loading
    a DataFrame for reuse, or load a fresh DataFrame for each query.
    """
    _require_pyspark()
    from pyspark.sql.functions import udtf

    if pushdown is None:
        pushdown = _PUSHDOWN and str(spark.conf.get(_PUSHDOWN_CONF, "false")).lower() == "true"
    elif pushdown:
        if not _PUSHDOWN:
            raise RuntimeError("filter pushdown needs Spark 4.1 or later")
        spark.conf.set(_PUSHDOWN_CONF, "true")
    spark.dataSource.register(RasterPushdownDataSource if pushdown else RasterDataSource)
    spark.udtf.register("dggs_stream_merge", udtf(RasterMerge))


def merge_partials(
    df,
    *,
    categorical: Optional[bool] = None,
    ground_area: Optional[bool] = None,
    columns: Optional[Sequence[str]] = None,
    quantiles: Optional[str] = None,
    min_count: Optional[float] = None,
    min_mean: Optional[float] = None,
    max_mean: Optional[float] = None,
    min_majority_fraction: Optional[float] = None,
):
    """Final cells of a `dggs_stream` DataFrame: merge the rows that have a `partial_state`.

    The grid is inferred from the input's index column. Pass the scan's `categorical`,
    `ground_area`, `columns`, `quantiles` and filters (with `ground_area`, `min_count`
    applies to the pixel count and the mean bounds to the area-weighted mean). Merge each raster's
    DataFrame on its own: partial states of different rasters must not be combined.
    Returns a DataFrame with the scan's columns, without `partial_state`.

    An omitted `categorical` or `ground_area` is read from the partial states' headers, as
    in `dggs_stream.merge_partials`; a value passed explicitly is used as given.
    """
    _require_pyspark()
    from pyspark.sql.pandas.types import to_arrow_schema
    from pyspark.sql.types import StructType

    state = dggs_stream.PARTIAL_STATE_COLUMN
    index_col, grid = _merge_key(df.columns)
    out_schema = StructType([f for f in df.schema.fields if f.name != state])
    arrow_out = to_arrow_schema(out_schema)
    options = {
        "grid": grid,
        "categorical": categorical,
        "ground_area": ground_area,
        "columns": list(columns) if columns is not None else None,
        "quantiles": quantiles,
        "min_count": min_count,
        "min_mean": min_mean,
        "max_mean": max_mean,
        "min_majority_fraction": min_majority_fraction,
    }
    # An omitted `categorical` / `ground_area` is inferred from the states by each merge.
    options = {k: v for k, v in options.items() if v is not None}

    def merge(batches: Iterator[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
        import pyarrow.compute as pc

        partial = []
        for batch in batches:
            is_final = pc.is_null(batch.column(batch.schema.get_field_index(state)))
            final = batch.filter(is_final)
            if final.num_rows:
                yield _to_schema(final, arrow_out)
            shares = batch.filter(pc.invert(is_final))
            if shares.num_rows:
                partial.append(shares)
        if partial:
            merged = dggs_stream.merge_partials(pa.Table.from_batches(partial), **options)
            for batch in merged.to_batches():
                yield _to_schema(batch, arrow_out)

    # A caller-owned cache lets both branches share a single raster scan. Without
    # a cache, keep the one-branch plan so Spark reads each raster partition once.
    if df.is_cached:
        finals = df.filter(df[state].isNull()).drop(state)
        edges = df.filter(df[state].isNotNull())
        return finals.unionByName(edges.repartition(index_col).mapInArrow(merge, out_schema))
    return df.repartition(index_col).mapInArrow(merge, out_schema)


# Columns found only in the ground-area schema, so a projection naming any of them is a
# ground-area scan.
_GROUND_AREA_COLUMNS = (
    "pixel_count",
    "retained_area_m2",
    "area_weighted_sum",
    "area_weighted_mean",
)

# Columns found only in the categorical (wide) schema, so a projection naming any of them
# is a categorical scan. Partitioned scans do not produce the long format.
_CATEGORICAL_COLUMNS = (
    "majority_class",
    "majority_fraction",
    "majority_count",
    "unique_classes",
    "total_count",
    "histogram",
    "shannon_entropy",
    "entropy",
    "distinct_classes",
)


class RasterMerge:
    """`dggs_stream_merge(TABLE(t) [, 'name=value, ...'])`: the SQL form of `merge_partials`.

    `t` is a `dggs_stream` scan (with `partial_state`). Final rows pass through; partial rows
    are merged per cell. The options are those of `merge_partials` (`quantiles`,
    `min_count`, `min_mean`, `max_mean`, `min_majority_fraction`, `categorical`,
    `ground_area`), plus `buckets` (default 64), the number of groups the rows are hashed
    into by cell index. Without `categorical` or `ground_area`, categorical and ground-area
    input is recognised from its columns, or, when the input has none of the
    distinguishing columns (a projection of only the keys), from the partial states'
    headers.
    """

    @staticmethod
    def _options(text: Optional[str]) -> Dict[str, str]:
        options: Dict[str, str] = {}
        for item in (text or "").replace(";", ",").split(","):
            if item.strip():
                name, sep, value = item.partition("=")
                if not sep:
                    raise ValueError(f"dggs_stream_merge option {item.strip()!r} is not name=value")
                options[name.strip().lower()] = value.strip()
        unknown = sorted(set(options) - set(_MERGE_OPTIONS) - {"buckets"} - {"columns"})
        if unknown or "columns" in options:
            raise ValueError(f"unknown dggs_stream_merge option(s): {', '.join(unknown or ['columns'])}")
        return options

    @staticmethod
    def analyze(table, options=None):
        from pyspark.sql.types import StructType
        from pyspark.sql.udtf import AnalyzeResult, PartitioningColumn

        state = dggs_stream.PARTIAL_STATE_COLUMN
        if not getattr(table, "isTable", False):
            raise ValueError("dggs_stream_merge takes a table: dggs_stream_merge(TABLE(t))")
        names = [f.name for f in table.dataType.fields]
        index_col, _ = _merge_key(names)
        parsed = RasterMerge._options(options.value if options is not None else None)
        buckets = int(parsed.get("buckets", 64))
        if buckets < 1:
            raise ValueError("dggs_stream_merge option buckets must be at least 1")
        return AnalyzeResult(
            schema=StructType([f for f in table.dataType.fields if f.name != state]),
            partitionBy=[PartitioningColumn(f"pmod(xxhash64({index_col}), {buckets})")],
        )

    def __init__(self) -> None:
        self.names: Optional[List[str]] = None
        self.index_col: str
        self.merge_options: Dict[str, Any] = {}
        self.partial: Dict[str, list] = {}

    def _setup(self, row: Any, options: Optional[str]) -> None:
        state = dggs_stream.PARTIAL_STATE_COLUMN
        self.index_col, grid = _merge_key(row.__fields__)
        self.names = [n for n in row.__fields__ if n != state]
        self.partial = {name: [] for name in ("resolution", self.index_col, state)}
        parsed = self._options(options)
        parsed.pop("buckets", None)
        typed = _parse_options({**parsed, "path": "-"})
        self.merge_options = {k: typed[k] for k in _MERGE_OPTIONS if k in typed}
        self.merge_options["grid"] = grid
        self.merge_options["columns"] = self.names
        # Explicit options are authoritative. Otherwise a distinguishing column selects the
        # kind; with none (e.g. only the keys projected), `merge_partials` reads it from the
        # states, so a key-only categorical or ground-area projection still merges.
        if "categorical" not in typed and any(c in self.names for c in _CATEGORICAL_COLUMNS):
            self.merge_options["categorical"] = True
        if "ground_area" not in typed and any(c in self.names for c in _GROUND_AREA_COLUMNS):
            self.merge_options["ground_area"] = True

    def eval(self, row: Any, options: Optional[str] = None) -> Iterator[tuple]:
        if self.names is None:
            self._setup(row, options)
        state = row[dggs_stream.PARTIAL_STATE_COLUMN]
        if state is None:
            yield tuple(row[n] for n in self.names)
        else:
            self.partial["resolution"].append(row["resolution"])
            self.partial[self.index_col].append(row[self.index_col])
            self.partial[dggs_stream.PARTIAL_STATE_COLUMN].append(bytes(state))

    def terminate(self) -> Iterator[tuple]:
        if not self.partial or not self.partial[self.index_col]:
            return
        state = dggs_stream.PARTIAL_STATE_COLUMN
        table = pa.table(
            {
                "resolution": pa.array(self.partial["resolution"], pa.int16()),
                self.index_col: pa.array(self.partial[self.index_col], pa.int64()),
                state: pa.array(self.partial[state], pa.binary()),
            }
        )
        # Explicit `false` options are kept: only omitted ones are inferred from the states.
        merged = dggs_stream.merge_partials(table, **self.merge_options)
        key_pos = merged.schema.get_field_index(self.index_col)
        merged = merged.set_column(
            key_pos, self.index_col, merged.column(key_pos).cast(pa.int64(), safe=False)
        )
        columns = [merged.column(n).to_pylist() for n in self.names]
        yield from zip(*columns)


def _option_string(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (list, tuple)):
        return ",".join(str(v) for v in value)
    return str(value)


def read(spark, path: str, **options: Any):
    """Load `path` with the `dggs_stream` data source and merge its partial cells.

    `options` are the data source options as Python values (`resolutions=[8, 9]`,
    `target_chunks=256`, `quantiles="p50"`, ...). Returns the final cells.
    """
    register(spark)
    reader = spark.read.format(SHORT_NAME)
    for name, value in options.items():
        if value is not None:
            reader = reader.option(name, _option_string(value))
    df = reader.load(str(path))
    parsed = _parse_options({**{k: _option_string(v) for k, v in options.items() if v is not None}, "path": path})
    return merge_partials(df, **{k: parsed[k] for k in _MERGE_OPTIONS if k in parsed})


__all__ = [
    "SHORT_NAME",
    "RasterDataSource",
    "RasterMerge",
    "RasterPartition",
    "RasterPushdownDataSource",
    "RasterPushdownReader",
    "RasterReader",
    "merge_partials",
    "read",
    "register",
]
