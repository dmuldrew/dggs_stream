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
                         `area_weighted_sum`, `area_weighted_mean`); with categorical,
                         class areas (`majority_class`, `majority_area_m2`,
                         `majority_fraction`, `unique_classes`, `class_areas_m2`)
    columns              comma-separated output columns (keep the grid's index and resolution)
    crs, nodata, bbox    CRS override, NoData override, "minx,miny,maxx,maxy" in WGS84
    transfer             auto (default; resolves to assign_centers for partitioned scans) or overlay (single-band continuous)
    valid_coverage_threshold   minimum valid share of covered area for overlay
    band, sampling, overlap_rule, spectral_formula, nir_band, red_band, green_band,
    blue_band, swir_band, quantiles, remap, min_count, min_mean, max_mean,
    min_majority_fraction, strict_transforms

Pass the same `categorical`, `ground_area`, `columns`, `quantiles` and filters to
`merge_partials` (`read` does this), so merged rows have the scan's columns and pass the
same filters. The `dggs_stream_merge` SQL function recognizes categorical and ground-area
scans from their columns, and the merges read the kind from the partial states when
neither option is given. A flag given, `false` included, is authoritative.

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

import json
from typing import Any, Dict, Iterator, List, Mapping, Optional, Sequence, Union

import pyarrow as pa

import dggs_stream

from ._options import _normalize_grid
from ._partitions import _CATEGORICAL_COLUMNS, _GROUND_AREA_COLUMNS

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


def _require_pyspark_sql() -> None:
    try:
        import pyspark.sql  # noqa: F401
    except ImportError as exc:
        raise ImportError(
            "dggs_stream.spark point aggregation needs PySpark 3.5 or later"
        ) from exc


def _require_stateful_streaming() -> None:
    import pyspark

    major = int(pyspark.__version__.split(".")[0])
    if major < 4:
        raise RuntimeError(
            "dggs_stream.spark.stream_points_to_cells needs PySpark 4.0 or later, not "
            f"{pyspark.__version__}: PySpark 3.5's applyInPandasWithState fails on a "
            "micro-batch with more than one row for a key. On Spark 3.5, use "
            "points_to_partials with writeStream.foreachBatch and merge_windowed_partials."
        )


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
    `ground_area` (each `True`, `False` or `None` to infer it from the columns or the partial
    states; a flag given is authoritative), `columns`, `quantiles` and filters (with `ground_area`, `min_count`
    applies to the pixel count and the mean bounds to the area-weighted mean). Merge each raster's
    DataFrame on its own: partial states of different rasters must not be combined.
    Returns a DataFrame with the scan's columns, without `partial_state`.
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
    # `None` is "not given"; a given `False` is kept so the merge enforces it.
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


class RasterMerge:
    """`dggs_stream_merge(TABLE(t) [, 'name=value, ...'])`: the SQL form of `merge_partials`.

    `t` is a `dggs_stream` scan (with `partial_state`). Final rows pass through; partial rows
    are merged per cell. The options are those of `merge_partials` (`quantiles`,
    `min_count`, `min_mean`, `max_mean`, `min_majority_fraction`, `categorical`,
    `ground_area`), plus `buckets` (default 64), the number of groups the rows are hashed
    into by cell index. Categorical and ground-area input is recognized from its columns,
    or, for a key-only projection, from its partial states.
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
        # A flag given as false stays: the merge enforces it.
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


# -- Structured Streaming: windowed point aggregation ------------------------------------

_ROCKSDB_PROVIDER = "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
_ROCKSDB_CONF = "spark.sql.streaming.stateStore.providerClass"


def _normalize_resolutions(resolutions: Any) -> List[int]:
    if isinstance(resolutions, int) and not isinstance(resolutions, bool):
        return [int(resolutions)]
    if isinstance(resolutions, str):
        return [int(r.strip()) for r in resolutions.split(",") if r.strip()]
    return [int(r) for r in resolutions]


def _splitmix64_shards(cells: Any, merge_shards: int) -> Any:
    """Vectorized SplitMix64 finalizer routing cell IDs evenly across merge shards."""
    import numpy as np

    if merge_shards < 1:
        raise ValueError(f"merge_shards must be at least 1, got {merge_shards}")
    x = np.asarray(cells, dtype=np.uint64)
    x = (x ^ (x >> np.uint64(30))) * np.uint64(0xBF58476D1CE4E5B9)
    x = (x ^ (x >> np.uint64(27))) * np.uint64(0x94D049BB133111EB)
    return ((x ^ (x >> np.uint64(31))) % np.uint64(merge_shards)).astype(np.int32)


def _to_epoch_ms(col: pa.Array) -> pa.Array:
    """Convert an integer-ms or Arrow timestamp array to int64 epoch milliseconds."""
    import pyarrow.compute as pc

    if pa.types.is_timestamp(col.type):
        rounded = pc.floor_temporal(col, unit="millisecond")
        return pc.cast(rounded, pa.timestamp("ms", tz=col.type.tz)).cast(pa.int64())
    return pc.cast(col, pa.int64())


def _point_output_schema(
    resolutions: Sequence[int],
    *,
    grid: str = "h3",
    value: Optional[str] = None,
    weight: Optional[str] = None,
    kind: str = "continuous",
    quantiles: Optional[Any] = None,
    columns: Optional[Sequence[str]] = None,
):
    """Exact Spark StructType and Arrow Schema for finalized `(window_start, ...)` rows."""
    from pyspark.sql.pandas.types import from_arrow_schema

    probe: Dict[str, pa.Array] = {
        "lon": pa.array([], pa.float64()),
        "lat": pa.array([], pa.float64()),
    }
    if value is not None:
        probe[value] = pa.array([], pa.float64())
    if weight is not None:
        probe[weight] = pa.array([], pa.float64())
    stream = dggs_stream.points_to_cells(
        pa.table(probe),
        list(resolutions),
        value=value,
        weight=weight,
        grid=grid,
        kind=kind,
        quantiles=quantiles,
        columns=list(columns) if columns is not None else None,
        stream=True,
    )
    try:
        native_schema = stream.schema
    finally:
        stream.close()
    signed = _signed_schema(native_schema)
    arrow_out = pa.schema([pa.field("window_start", pa.int64(), nullable=False), *signed])
    return from_arrow_schema(arrow_out), arrow_out


def configure_streaming(spark) -> None:
    """Configure Spark for `stream_points_to_cells` (RocksDB state store and UTC timezone)."""
    spark.conf.set(_ROCKSDB_CONF, _ROCKSDB_PROVIDER)
    spark.conf.set("spark.sql.session.timeZone", "UTC")


def cell_udf(resolution: int, *, grid: str = "h3"):
    """Vectorized Spark pandas UDF mapping `(lon, lat)` to signed 64-bit DGGS cell IDs."""
    _require_pyspark_sql()
    from pyspark.sql.functions import pandas_udf
    from pyspark.sql.types import LongType

    norm_grid = _normalize_grid(grid) or "h3"
    res = int(resolution)
    index_col = f"{norm_grid}_index"

    @pandas_udf(LongType())
    def _cell(lon, lat):
        import pandas as pd

        points = pa.table(
            {
                "lon": pa.Array.from_pandas(lon, type=pa.float64()),
                "lat": pa.Array.from_pandas(lat, type=pa.float64()),
            }
        )
        shares = dggs_stream.point_shares(points, res, grid=norm_grid)
        cells = shares.column(index_col).cast(pa.int64(), safe=False).to_numpy()
        if len(cells) == len(lon):
            return pd.Series(cells)
        out = pd.Series(pd.array([pd.NA] * len(lon), dtype="Int64"))
        pt_idx = shares.column("point").to_numpy()
        if len(pt_idx):
            out.iloc[pt_idx] = cells
        return out

    return _cell


def plain_windowed_points(
    df,
    resolution: int = 9,
    *,
    lon: str = "lon",
    lat: str = "lat",
    value: Optional[str] = "speed",
    time: str = "ts",
    window_ms: int = 60_000,
    allowed_lateness_ms: int = 10_000,
    grid: str = "h3",
):
    """Level 1 streaming/batch job: one cell per point + Spark SQL window aggregation.

    Expects `time` as epoch milliseconds (`BIGINT`) or Spark `TimestampType`. Returns
    `(window_start [ms], resolution, <grid>_index, count, [sum, mean, min, max])`.
    """
    _require_pyspark_sql()
    from pyspark.sql import functions as F
    from pyspark.sql.types import TimestampType

    if window_ms <= 0:
        raise ValueError(f"window_ms must be positive, got {window_ms}")
    if allowed_lateness_ms < 0:
        raise ValueError(f"allowed_lateness_ms must be non-negative, got {allowed_lateness_ms}")
    norm_grid = _normalize_grid(grid) or "h3"
    index_col = f"{norm_grid}_index"
    res = int(resolution)

    ts_type = df.schema[time].dataType
    event_col = F.col(time) if isinstance(ts_type, TimestampType) else F.timestamp_millis(F.col(time).cast("long"))
    base = df.withColumn("_dggs_event_time", event_col)
    if df.isStreaming:
        base = base.withWatermark("_dggs_event_time", f"{int(allowed_lateness_ms)} milliseconds")

    cell_fn = cell_udf(res, grid=norm_grid)
    celled = base.withColumn(index_col, cell_fn(F.col(lon), F.col(lat))).filter(
        F.col(index_col).isNotNull() & F.col("_dggs_event_time").isNotNull()
    )
    if value is not None:
        val_col = F.col(value).cast("double")
        # Keep null-value rows past the watermark/window operator so they still advance
        # event time, then count only non-null finite values and drop empty cells.
        # Spark orders NaN above infinity, so this comparison rejects NaN, infinities and nulls.
        celled = celled.withColumn("_dggs_val", F.when(F.abs(val_col) < F.lit(float("inf")), val_col))
        aggs = [
            F.count(F.col("_dggs_val")).cast("double").alias("count"),
            F.sum("_dggs_val").cast("double").alias("sum"),
            F.avg("_dggs_val").cast("double").alias("mean"),
            F.min("_dggs_val").cast("double").alias("min"),
            F.max("_dggs_val").cast("double").alias("max"),
        ]
    else:
        aggs = [F.count(F.lit(1)).cast("double").alias("count")]

    win = F.window(F.col("_dggs_event_time"), f"{int(window_ms)} milliseconds")
    grouped = celled.groupBy(win.alias("_dggs_win"), F.col(index_col)).agg(*aggs).filter(F.col("count") > 0)
    return grouped.select(
        (F.unix_millis(F.col("_dggs_win.start"))).alias("window_start"),
        F.lit(res).cast("smallint").alias("resolution"),
        F.col(index_col),
        *[F.col(c) for c in (["count", "sum", "mean", "min", "max"] if value is not None else ["count"])],
    )


# The `merge_shard` under which `stream_points_to_cells` saves its `merge_shards` and
# `window_ms`, to compare them when a query restarts from a checkpoint.
_LAYOUT_SHARD = -1


def points_to_partials(
    df,
    resolutions: Union[int, str, Sequence[int]],
    *,
    lon: str = "lon",
    lat: str = "lat",
    value: Optional[str] = None,
    weight: Optional[str] = None,
    accuracy: Optional[str] = None,
    accuracy_model: str = "disk",
    accuracy_samples: int = 32,
    max_accuracy: Optional[float] = None,
    grid: str = "h3",
    kind: str = "continuous",
    quantiles: Optional[Any] = None,
    time: str = "ts",
    window_ms: int = 60_000,
    merge_shards: int = 32,
    emit_progress: bool = False,
    _layout_row: bool = False,
):
    """Stage 1 via `mapInArrow`: aggregate each micro-batch slice into sharded `partial_state` rows.

    Returns a DataFrame with `(window_start, event_time, merge_shard, resolution,
    <grid>_index, partial_state)` ready for `merge_windowed_partials` or
    `stream_points_to_cells`. When `emit_progress=True`, an empty-state progress row is
    emitted for the partition's maximum timestamp if later pings produced no cell
    partials, so downstream watermarks keep advancing.
    """
    _require_pyspark_sql()
    from pyspark.sql.types import (
        BinaryType,
        IntegerType,
        LongType,
        ShortType,
        StructField,
        StructType,
        TimestampType,
    )

    if window_ms <= 0:
        raise ValueError(f"window_ms must be positive, got {window_ms}")
    if merge_shards < 1:
        raise ValueError(f"merge_shards must be at least 1, got {merge_shards}")

    res_list = _normalize_resolutions(resolutions)
    norm_grid = _normalize_grid(grid) or "h3"
    index_col = f"{norm_grid}_index"
    state_col = dggs_stream.PARTIAL_STATE_COLUMN

    out_schema = StructType(
        [
            StructField("window_start", LongType(), False),
            StructField("event_time", TimestampType(), False),
            StructField("merge_shard", IntegerType(), False),
            StructField("resolution", ShortType(), True),
            StructField(index_col, LongType(), True),
            StructField(state_col, BinaryType(), True),
        ]
    )
    # Not `to_arrow_schema(out_schema)`: PySpark 4.2 needs a `timezone` argument there for a
    # timestamp column, which earlier versions do not accept. The JVM expects UTC.
    arrow_out = pa.schema(
        [
            pa.field("window_start", pa.int64(), False),
            pa.field("event_time", pa.timestamp("us", tz="UTC"), False),
            pa.field("merge_shard", pa.int32(), False),
            pa.field("resolution", pa.int16(), True),
            pa.field(index_col, pa.int64(), True),
            pa.field(state_col, pa.binary(), True),
        ]
    )

    keep_cols = [time, lon, lat]
    for opt_col in (value, weight, accuracy):
        if opt_col is not None and opt_col not in keep_cols:
            keep_cols.append(opt_col)
    projected = df.select(*keep_cols)

    pt_options: Dict[str, Any] = {
        "lon": lon,
        "lat": lat,
        "value": value,
        "weight": weight,
        "accuracy": accuracy,
        "accuracy_model": accuracy_model,
        "accuracy_samples": int(accuracy_samples),
        "max_accuracy": max_accuracy,
        "grid": norm_grid,
        "kind": kind,
        "quantiles": quantiles,
        "columns": ["resolution", index_col],
        "partial": True,
    }
    pt_options = {k: v for k, v in pt_options.items() if v is not None}
    win_ms = int(window_ms)
    shards = int(merge_shards)

    def _partition_to_partials(batches: Iterator[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
        import numpy as np
        import pyarrow.compute as pc

        collected = [b for b in batches if b.num_rows > 0]
        if not collected:
            return
        table = pa.Table.from_batches(collected)
        ts_ms = _to_epoch_ms(table.column(time)).to_numpy(zero_copy_only=False)
        valid_ts = pc.is_valid(table.column(time)).to_numpy(zero_copy_only=False)
        if not valid_ts.all():
            table = table.filter(pa.array(valid_ts))
            if table.num_rows == 0:
                return
            ts_ms = ts_ms[valid_ts]

        starts = (ts_ms // win_ms) * win_ms
        # Sort by window_start once so each window becomes a contiguous zero-copy slice.
        if len(starts) > 1 and np.any(starts[1:] < starts[:-1]):
            order = np.argsort(starts, kind="mergesort")
            table = table.take(order)
            starts = starts[order]
            ts_ms = ts_ms[order]

        pts_table = table.select([c for c in table.column_names if c != time])
        splits = np.flatnonzero(starts[1:] != starts[:-1]) + 1
        bounds = np.concatenate(([0], splits, [len(starts)]))

        max_seen_us = int(ts_ms.max()) * 1000
        max_emitted_us = -1
        for idx in range(len(bounds) - 1):
            lo, hi = int(bounds[idx]), int(bounds[idx + 1])
            w_start = int(starts[lo])
            max_ts_us = int(ts_ms[lo:hi].max()) * 1000
            partial = dggs_stream.points_to_cells(pts_table.slice(lo, hi - lo), res_list, **pt_options)
            for part_batch in partial.to_batches():
                if part_batch.num_rows == 0:
                    continue
                n = part_batch.num_rows
                max_emitted_us = max(max_emitted_us, max_ts_us)
                raw_cells = part_batch.column(index_col)
                shard_arr = pa.array(_splitmix64_shards(raw_cells.to_numpy(zero_copy_only=False), shards), type=pa.int32())
                signed_cells = raw_cells.cast(pa.int64(), safe=False)
                res_arr = part_batch.column("resolution").cast(pa.int16())
                state_arr = part_batch.column(state_col).cast(pa.binary())
                yield pa.RecordBatch.from_arrays(
                    [
                        pa.array(np.full(n, w_start, dtype=np.int64), type=pa.int64()),
                        pa.array(np.full(n, max_ts_us, dtype=np.int64), type=arrow_out.field("event_time").type),
                        shard_arr,
                        res_arr,
                        signed_cells,
                        state_arr,
                    ],
                    schema=arrow_out,
                )

        # `stream_points_to_cells` gets its row from every partition, at the latest timestamp:
        # if Spark drops the row as late, it drops all others of the partition too.
        if _layout_row or (emit_progress and max_seen_us > max_emitted_us):
            max_win = 0 if _layout_row else int((ts_ms.max() // win_ms) * win_ms)
            yield pa.RecordBatch.from_arrays(
                [
                    pa.array([max_win], type=pa.int64()),
                    pa.array([max_seen_us], type=arrow_out.field("event_time").type),
                    pa.array([_LAYOUT_SHARD if _layout_row else 0], type=pa.int32()),
                    pa.nulls(1, type=pa.int16()),
                    pa.nulls(1, type=pa.int64()),
                    pa.nulls(1, type=pa.binary()),
                ],
                schema=arrow_out,
            )

    return projected.mapInArrow(_partition_to_partials, out_schema)


def merge_windowed_partials(
    df,
    *,
    grid: Optional[str] = None,
    value: Optional[str] = "speed",
    categorical: Optional[bool] = None,
    columns: Optional[Sequence[str]] = None,
    quantiles: Optional[Any] = None,
    min_count: Optional[float] = None,
    min_mean: Optional[float] = None,
    max_mean: Optional[float] = None,
    min_majority_fraction: Optional[float] = None,
    resolutions: Sequence[int] = (9,),
):
    """Stage 2 for batch DataFrames or `writeStream.foreachBatch`: merge sharded window partials.

    Repartitions `df` by `("window_start", "merge_shard")` (or `("window_start", index_col)`
    if `merge_shard` is absent), merges each window via `dggs_stream.merge_partials`, and
    emits finalized `(window_start, resolution, <grid>_index, ...)` rows.
    """
    _require_pyspark_sql()
    from pyspark.sql.pandas.types import to_arrow_schema

    index_col, inferred_grid = _merge_key(df.columns)
    norm_grid = _normalize_grid(grid) if grid is not None else inferred_grid
    norm_grid = norm_grid or inferred_grid
    state_col = dggs_stream.PARTIAL_STATE_COLUMN
    kind = "categorical" if categorical else "continuous"
    out_schema, _ = _point_output_schema(
        _normalize_resolutions(resolutions),
        grid=norm_grid,
        value=value,
        kind=kind,
        quantiles=quantiles,
        columns=columns,
    )
    arrow_out = to_arrow_schema(out_schema)
    inner_cols = [f.name for f in arrow_out if f.name != "window_start"]

    options: Dict[str, Any] = {
        "grid": norm_grid,
        "categorical": categorical,
        "columns": inner_cols,
        "quantiles": quantiles,
        "min_count": min_count,
        "min_mean": min_mean,
        "max_mean": max_mean,
        "min_majority_fraction": min_majority_fraction,
    }
    options = {k: v for k, v in options.items() if v is not None}

    def _merge(batches: Iterator[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
        import numpy as np
        import pyarrow.compute as pc

        collected = [b for b in batches if b.num_rows > 0]
        if not collected:
            return
        table = pa.Table.from_batches(collected)
        table = table.filter(pc.is_valid(table.column(state_col)))
        if table.num_rows == 0:
            return
        starts = table.column("window_start").to_numpy(zero_copy_only=False)
        if len(starts) > 1 and np.any(starts[1:] < starts[:-1]):
            order = np.argsort(starts, kind="mergesort")
            table = table.take(order)
            starts = starts[order]

        narrow = table.select(["resolution", index_col, state_col])
        splits = np.flatnonzero(starts[1:] != starts[:-1]) + 1
        bounds = np.concatenate(([0], splits, [len(starts)]))

        for idx in range(len(bounds) - 1):
            lo, hi = int(bounds[idx]), int(bounds[idx + 1])
            w_start = int(starts[lo])
            merged = dggs_stream.merge_partials(narrow.slice(lo, hi - lo), **options)
            inner_schema = pa.schema([f for f in arrow_out if f.name != "window_start"])
            for batch in merged.to_batches():
                inner_batch = _to_schema(batch, inner_schema)
                w_arr = pa.array(np.full(inner_batch.num_rows, w_start, dtype=np.int64), type=pa.int64())
                yield pa.RecordBatch.from_arrays([w_arr, *inner_batch.columns], schema=arrow_out)

    key_cols = ("window_start", "merge_shard") if "merge_shard" in df.columns else ("window_start", index_col)
    return df.repartition(*key_cols).mapInArrow(_merge, out_schema)


# How far `stream_points_to_cells` runs Spark's event-time clock ahead of the points'.
_CLOCK_SHIFT_MS = 2


def _stateful_state_schema():
    """The state of `stream_points_to_cells`: a list of Arrow IPC blobs of partial cells.

    Kept as it was before state was compacted, when the list held one blob per trigger, so
    that queries resume from checkpoints written then: Spark refuses a changed state schema.
    Compacted state is a one-element list.

    From PySpark 4.2 it is the blob itself: `applyInPandasWithState` there lowercases the
    state schema's JSON, so its worker cannot read an array (`KeyError: 'elementType'`).
    """
    import pyspark
    from pyspark.sql.types import ArrayType, BinaryType, StructField, StructType

    if tuple(int(part) for part in pyspark.__version__.split(".")[:2]) >= (4, 2):
        return StructType([StructField("batch", BinaryType(), False)])
    return StructType([StructField("batches", ArrayType(BinaryType(), False), False)])


def _saved_partials(blobs: Sequence[Any], index_col: str, schema: "pa.Schema") -> List["pa.Table"]:
    """The partial cells in a `stream_points_to_cells` state's blobs, as tables of `schema`.

    Blobs written before compaction hold signed (`int16` resolution, `int64` cell id)
    columns, those written since `merge_partials(partial=True)`'s unsigned ones; both are
    cast to `schema` (cell ids bit for bit) so they merge together.
    """
    import pyarrow.ipc as ipc

    tables = []
    for blob in blobs:
        if not blob:
            continue
        with ipc.open_stream(pa.py_buffer(bytes(blob))) as reader:
            table = reader.read_all()
        if table.num_rows == 0:
            continue
        state_col = schema.field(2).name
        tables.append(
            pa.table(
                [
                    table.column("resolution").cast(pa.uint8()),
                    table.column(index_col).cast(pa.uint64(), safe=False),
                    table.column(state_col).cast(pa.binary()),
                ],
                schema=schema,
            )
        )
    return tables


def _check_layout(saved: bytes, layout: Dict[str, int]) -> None:
    """Refuse to continue a checkpoint written with other `merge_shards` or `window_ms`."""
    before = json.loads(saved)
    changed = [name for name in layout if before[name] != layout[name]]
    if changed:
        was, now = (", ".join(f"{name}={values[name]}" for name in changed) for values in (before, layout))
        raise ValueError(
            f"this query's checkpoint was written with {was}, not {now}: cells of its open windows "
            "would be split into partial rows. Restart with the earlier setting, or use a new "
            "checkpoint location"
        )


def stream_points_to_cells(
    df,
    resolutions: Union[int, str, Sequence[int]],
    *,
    lon: str = "lon",
    lat: str = "lat",
    value: Optional[str] = "speed",
    weight: Optional[str] = None,
    accuracy: Optional[str] = None,
    accuracy_model: str = "disk",
    accuracy_samples: int = 32,
    max_accuracy: Optional[float] = None,
    grid: str = "h3",
    kind: str = "continuous",
    quantiles: Optional[Any] = None,
    time: str = "ts",
    window_ms: int = 60_000,
    allowed_lateness_ms: int = 10_000,
    merge_shards: int = 32,
    columns: Optional[Sequence[str]] = None,
    min_count: Optional[float] = None,
    min_mean: Optional[float] = None,
    max_mean: Optional[float] = None,
    min_majority_fraction: Optional[float] = None,
):
    """End-to-end Spark Structured Streaming two-stage point aggregator (`append` mode).

    Stage 1 calls `points_to_partials` via `mapInArrow` and watermarks on `event_time`;
    Stage 2 keys by `("window_start", "merge_shard")` and incrementally compacts
    partial states per trigger via `dggs_stream.merge_partials(..., partial=True)` inside
    `applyInPandasWithState` (`GroupStateTimeout.EventTimeTimeout`), so state stays
    O(distinct cells) across triggers regardless of micro-batch count. Once the
    watermark passes `window_start + window_ms`, the single compacted state per shard is
    finalized and emitted via `dggs_stream.merge_partials`. Needs Spark 4.0+: PySpark
    3.5's `applyInPandasWithState` reads a micro-batch's row offsets as floats once a key
    has more than one row in it, and fails. The other point functions work on Spark 3.5.
    Call `dggs_stream.spark.configure_streaming(spark)` for RocksDB-backed state.

    Keep `merge_shards` and `window_ms` when a query restarts from its checkpoint: open
    windows are saved per window start and shard, so another value would return some cells
    in two partial rows. The query fails with a `ValueError` if they changed, and can then
    be restarted with the earlier values.
    """
    _require_pyspark_sql()
    _require_stateful_streaming()
    from pyspark.sql import functions as F
    from pyspark.sql.streaming.state import GroupStateTimeout

    if not df.isStreaming:
        raise ValueError("stream_points_to_cells requires a streaming DataFrame (use merge_windowed_partials for batch)")
    if allowed_lateness_ms < 0:
        raise ValueError(f"allowed_lateness_ms must be non-negative, got {allowed_lateness_ms}")

    res_list = _normalize_resolutions(resolutions)
    norm_grid = _normalize_grid(grid) or "h3"
    index_col = f"{norm_grid}_index"
    partials = points_to_partials(
        df,
        res_list,
        lon=lon,
        lat=lat,
        value=value,
        weight=weight,
        accuracy=accuracy,
        accuracy_model=accuracy_model,
        accuracy_samples=accuracy_samples,
        max_accuracy=max_accuracy,
        grid=norm_grid,
        kind=kind,
        quantiles=quantiles,
        time=time,
        window_ms=window_ms,
        merge_shards=merge_shards,
        emit_progress=True,
        _layout_row=True,
    )

    categorical = kind == "categorical"
    out_schema, _ = _point_output_schema(
        res_list,
        grid=norm_grid,
        value=value,
        weight=weight,
        kind=kind,
        quantiles=quantiles,
        columns=columns,
    )
    out_col_names = [f.name for f in out_schema.fields]
    merge_options: Dict[str, Any] = {
        "grid": norm_grid,
        "categorical": categorical,
        "columns": out_col_names[1:],
        "quantiles": quantiles,
        "min_count": min_count,
        "min_mean": min_mean,
        "max_mean": max_mean,
        "min_majority_fraction": min_majority_fraction,
    }
    merge_options = {k: v for k, v in merge_options.items() if v is not None}
    compact_options: Dict[str, Any] = {
        "grid": norm_grid,
        "categorical": categorical,
        "partial": True,
    }
    state_schema = _stateful_state_schema()
    state_is_list = state_schema.fieldNames() == ["batches"]
    win_ms = int(window_ms)
    state_col = dggs_stream.PARTIAL_STATE_COLUMN
    compact_schema = pa.schema(
        [
            pa.field("resolution", pa.uint8(), False),
            pa.field(index_col, pa.uint64(), False),
            pa.field(state_col, pa.binary(), False),
        ]
    )

    layout = {"merge_shards": int(merge_shards), "window_ms": win_ms}

    def _saved(state) -> List[pa.Table]:
        saved = state.get[0] if state.exists else []
        return _saved_partials(list(saved) if state_is_list or not state.exists else [saved], index_col, compact_schema)

    def _merge_stateful(key, pdfs, state):
        import numpy as np
        import pandas as pd
        import pyarrow.ipc as ipc

        w_start = int(key[0])
        if int(key[1]) == _LAYOUT_SHARD:
            # Every batch with points reaches this key, so a changed layout fails the first
            # batch after the restart, before anything of it is committed.
            for _ in pdfs:
                pass
            if state.exists:
                saved = state.get[0]
                _check_layout(bytes(saved[0] if state_is_list else saved), layout)
            else:
                blob = json.dumps(layout).encode()
                state.update(([blob] if state_is_list else blob,))
            return
        if state.hasTimedOut:
            saved = _saved(state)
            if state.exists:
                state.remove()
            if not saved:
                return
            compacted = pa.concat_tables(saved) if len(saved) > 1 else saved[0]
            merged = dggs_stream.merge_partials(compacted, **merge_options)
            if merged.num_rows == 0:
                return

            idx_pos = merged.schema.get_field_index(index_col)
            if idx_pos >= 0 and merged.column(idx_pos).type == pa.uint64():
                merged = merged.set_column(idx_pos, index_col, merged.column(idx_pos).cast(pa.int64(), safe=False))
            res_pos = merged.schema.get_field_index("resolution")
            if res_pos >= 0 and merged.column(res_pos).type != pa.int16():
                merged = merged.set_column(res_pos, "resolution", merged.column(res_pos).cast(pa.int16()))

            data: Dict[str, Any] = {"window_start": pd.Series([w_start] * merged.num_rows, dtype="int64")}
            for name in out_col_names[1:]:
                col = merged.column(name)
                if name == "resolution":
                    data[name] = pd.Series(col.to_numpy(zero_copy_only=False), dtype="int16")
                elif name == index_col:
                    data[name] = pd.Series(col.to_numpy(zero_copy_only=False), dtype="int64")
                else:
                    data[name] = col.to_pandas()
            yield pd.DataFrame(data, columns=out_col_names)
            return

        # Spark watermark uses `window_ms + allowed_lateness_ms` so W_spark = W_true - window_ms.
        # That keeps Spark from dropping pings in open windows [w, w + window_ms); the window
        # closes and its timeout fires as soon as W_spark >= w_start (i.e. W_true >= w_start + window_ms).
        # Both are on Spark's clock, _CLOCK_SHIFT_MS ahead of the points' (see below).
        closes_at = w_start + _CLOCK_SHIFT_MS
        wm = int(state.getCurrentWatermarkMs())
        if wm != state.NO_TIMESTAMP and wm >= closes_at:
            for _ in pdfs:
                pass
            return

        chunks = _saved(state)
        has_incoming = False
        for pdf in pdfs:
            pdf = pdf[pdf[state_col].notna()]
            if pdf.empty:
                continue
            has_incoming = True
            chunks.append(
                pa.table(
                    {
                        "resolution": pa.array(pdf["resolution"].to_numpy(dtype=np.uint8), type=pa.uint8()),
                        index_col: pa.array(
                            pdf[index_col].to_numpy(dtype=np.int64).view(np.uint64),
                            type=pa.uint64(),
                        ),
                        state_col: pa.array(pdf[state_col], type=pa.binary()),
                    },
                    schema=compact_schema,
                )
            )
        if not has_incoming:
            return
        combined = pa.concat_tables(chunks) if len(chunks) > 1 else chunks[0]
        compacted = dggs_stream.merge_partials(combined, **compact_options)
        sink = pa.BufferOutputStream()
        with ipc.new_stream(sink, compacted.schema) as writer:
            writer.write_table(compacted)
        blob = sink.getvalue().to_pybytes()
        state.update(([blob] if state_is_list else blob,))
        state.setTimeoutTimestamp(closes_at - 1)  # fires once the watermark is past it

    spark_watermark_delay_ms = int(win_ms) + int(allowed_lateness_ms)
    # Spark's watermark is 0 before it has one, and timeouts must be positive and fire only once
    # the watermark is past them. Shifted by 2 ms, the window that starts at 0 closes at a
    # watermark of 2, by a timeout at 1, so neither is taken for "no watermark yet".
    partials = partials.withColumn(
        "event_time", F.col("event_time") + F.expr(f"INTERVAL {_CLOCK_SHIFT_MS} MILLISECONDS")
    )
    return (
        partials.withWatermark("event_time", f"{spark_watermark_delay_ms} milliseconds")
        .groupBy("window_start", "merge_shard")
        .applyInPandasWithState(
            _merge_stateful,
            outputStructType=out_schema,
            stateStructType=state_schema,
            outputMode="append",
            timeoutConf=GroupStateTimeout.EventTimeTimeout,
        )
    )


__all__ = [
    "SHORT_NAME",
    "RasterDataSource",
    "RasterMerge",
    "RasterPartition",
    "RasterPushdownDataSource",
    "RasterPushdownReader",
    "RasterReader",
    "cell_udf",
    "configure_streaming",
    "merge_partials",
    "merge_windowed_partials",
    "plain_windowed_points",
    "points_to_partials",
    "read",
    "register",
    "stream_points_to_cells",
]
