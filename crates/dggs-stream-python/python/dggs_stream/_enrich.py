"""Tag points with the statistics of the cells they fall in (raster enrichment)."""

from __future__ import annotations

import json
from typing import Any, Dict, List, Optional, Sequence

from ._options import GRIDS, _normalize_grid
from ._points import _as_batch_reader, point_shares

# Columns a raster scan writes that are not per-cell statistics.
_NOT_STATISTICS = {"resolution", "wkb", "partial_state"}
_HISTOGRAM = "histogram"
_FROM_HISTOGRAM = ("majority_class", "majority_fraction")


def _is_numeric(t: Any) -> bool:
    import pyarrow as pa  # type: ignore

    return pa.types.is_integer(t) or pa.types.is_floating(t)


def _histogram_text(shares: Dict[str, float]) -> str:
    """A combined histogram in the scans' format: `{"1": 0.2338, "2": 0.7662}`."""

    def order(key: str) -> Any:
        try:
            return (0, int(key), key)
        except ValueError:
            return (1, 0, key)

    return "{" + ", ".join(f'"{k}": {shares[k]:.4f}' for k in sorted(shares, key=order)) + "}"


def _majority(shares: Dict[str, float]) -> Any:
    """(class, share) of the largest share; ties go to the smaller class code."""

    def key(item: Any) -> Any:
        k, v = item
        try:
            return (-v, 0, int(k), k)
        except ValueError:
            return (-v, 1, 0, k)

    k, v = min(shares.items(), key=key)
    try:
        return int(k), v
    except ValueError:
        return k, v


class CellLookup:
    """
    Per-cell statistics, such as the output of `raster_to_cells`, indexed for tagging
    points with the statistics of the cells they fall in. Build it once (for example in a
    stream processor's worker setup) and call `enrich` on each batch of points.

    `cells` is a PyArrow Table, Polars DataFrame, list of batches or Arrow stream holding a
    grid index column (`h3_index`, `a5_index`, ...; signed 64-bit ids are read as their
    unsigned bit pattern) and, when it holds several resolutions, a `resolution` column
    (pick one with `resolution`). Each cell may appear once. `columns` chooses the
    statistics to carry; the default is every numeric column and `histogram`.
    """

    def __init__(
        self,
        cells: Any,
        *,
        columns: Optional[Sequence[str]] = None,
        resolution: Optional[int] = None,
        grid: Optional[str] = None,
    ) -> None:
        import pyarrow as pa  # type: ignore
        import pyarrow.compute as pc  # type: ignore

        reader = _as_batch_reader(cells, 1 << 20)
        if reader is None:
            raise ValueError("cells is empty")
        table = reader.read_all()
        names = table.schema.names
        if grid is None:
            found = [g for g in GRIDS if f"{g}_index" in names]
            if len(found) != 1:
                raise ValueError(
                    f"cells must have exactly one grid index column ({', '.join(f'{g}_index' for g in GRIDS)}); "
                    f"pass grid= to choose. Columns: {names}"
                )
            grid = found[0]
        self.grid = _normalize_grid(grid)
        self.index = f"{self.grid}_index"
        if self.index not in names:
            raise ValueError(f"cells have no {self.index} column; columns: {names}")

        if "resolution" in names:
            present = sorted(pc.unique(table.column("resolution")).to_pylist())
            if resolution is None:
                if len(present) != 1:
                    raise ValueError(
                        f"cells hold resolutions {present}: pass resolution= to choose one"
                    )
                resolution = present[0]
            elif int(resolution) not in present:
                raise ValueError(f"cells hold resolutions {present}, not {resolution}")
            table = table.filter(pc.equal(table.column("resolution"), int(resolution)))
        elif resolution is None:
            raise ValueError("cells have no resolution column: pass resolution=")
        self.resolution = int(resolution)

        ids = table.column(self.index).combine_chunks()
        if pa.types.is_int64(ids.type):
            ids = ids.view(pa.uint64())
        elif not pa.types.is_uint64(ids.type):
            ids = ids.cast(pa.uint64())
        if ids.null_count:
            raise ValueError(f"{self.index} has nulls")
        if pc.count_distinct(ids).as_py() != len(ids):
            raise ValueError(f"cells repeat {self.index} values: each cell may appear once")
        self.ids = ids

        if columns is None:
            columns = [
                f.name
                for f in table.schema
                if f.name != self.index
                and f.name not in _NOT_STATISTICS
                and (_is_numeric(f.type) or f.name == _HISTOGRAM)
            ]
        columns = list(columns)
        for name in columns:
            if name not in names:
                raise ValueError(f"cells have no column {name!r}; columns: {names}")
            if name == self.index or name in _NOT_STATISTICS:
                raise ValueError(f"{name!r} is not a cell statistic")
            t = table.schema.field(name).type
            if not (_is_numeric(t) or pa.types.is_boolean(t) or pa.types.is_string(t)
                    or pa.types.is_large_string(t)):
                raise ValueError(f"column {name!r} has type {t}, which cannot be combined")
        if len(set(columns)) != len(columns):
            raise ValueError(f"columns repeat: {columns}")
        self.columns = columns
        self.values = {name: table.column(name).combine_chunks() for name in columns}
        self.types = {name: table.schema.field(name).type for name in columns}
        self._histograms: Optional[List[Optional[Dict[str, float]]]] = None
        if _HISTOGRAM in names and (
            _HISTOGRAM in columns or any(c in columns for c in _FROM_HISTOGRAM)
        ):
            self._histograms = [
                None if h is None else {str(k): float(v) for k, v in json.loads(h).items()}
                for h in table.column(_HISTOGRAM).to_pylist()
            ]

    def __len__(self) -> int:
        return len(self.ids)

    def enrich(
        self,
        points: Any,
        *,
        lon: str = "lon",
        lat: str = "lat",
        accuracy: Optional[str] = None,
        accuracy_model: str = "disk",
        accuracy_samples: int = 32,
        max_accuracy: Optional[float] = None,
        prefix: str = "",
        coverage: Optional[str] = None,
        batch_size: int = 1_000_000,
    ) -> Any:
        """
        `points` with the statistics of their cells appended, named `prefix` + column.

        A point without an accuracy radius takes the values of the one cell it falls in.
        A point with a radius is spread over cells as in `point_shares`, and each statistic
        is combined over the cells with a value, weighted by the point's fraction in each:
        floating-point columns by weighted mean; `histogram` by the weighted mean of the
        class shares, from which `majority_class` and `majority_fraction` are then read;
        other columns by the value with the largest total fraction (ties go to the smaller
        value). A point whose shares with a value all lie in one cell takes that cell's
        value as is, so plain points match a join on the cell id exactly. Points in no cell
        of the lookup, or with an invalid coordinate or a radius above `max_accuracy`, get
        nulls.

        `coverage`, if given, names a column holding the fraction of each point in cells
        of the lookup (0 to 1; null for a point with no cells at all). Returns a PyArrow
        Table, read and enriched `batch_size` rows at a time.
        """
        import pyarrow as pa  # type: ignore

        reader = _as_batch_reader(points, batch_size)
        if reader is None:
            raise ValueError("points is empty: pass at least a schema")
        added = [prefix + c for c in self.columns] + ([coverage] if coverage else [])
        clashes = sorted(set(added) & set(reader.schema.names))
        if clashes:
            raise ValueError(f"enriched columns {clashes} clash with point columns; pass prefix=")
        if len(set(added)) != len(added):
            raise ValueError(f"enriched columns repeat: {added}")
        missing = [c for c in (lon, lat, accuracy) if c and c not in reader.schema.names]
        if missing:
            raise ValueError(f"points have no column(s) {missing}; columns: {reader.schema.names}")
        options = dict(
            lon=lon,
            lat=lat,
            accuracy=accuracy,
            accuracy_model=accuracy_model,
            accuracy_samples=accuracy_samples,
            max_accuracy=max_accuracy,
        )
        # One empty batch first, so empty input still has every column and all checks run.
        empty = pa.RecordBatch.from_pylist([], schema=reader.schema)
        tables = [self._enrich_batch(empty, options, prefix, coverage)]
        for batch in reader:
            tables.append(self._enrich_batch(batch, options, prefix, coverage))
        return pa.concat_tables(tables)

    def _enrich_batch(self, batch: Any, options: dict, prefix: str, coverage: Optional[str]) -> Any:
        import pyarrow as pa  # type: ignore
        import pyarrow.compute as pc  # type: ignore

        n = batch.num_rows
        source = [options["lon"], options["lat"]] + ([options["accuracy"]] if options["accuracy"] else [])
        shares = point_shares(
            pa.Table.from_batches([batch.select(source)]),
            self.resolution,
            grid=self.grid,
            **options,
        )
        rows = pc.index_in(shares.column(self.index), value_set=self.ids)
        present = pa.table(
            {
                "point": shares.column("point"),
                "row": rows,
                "fraction": shares.column("fraction"),
            }
        ).filter(pc.is_valid(rows))
        everyone = pa.array(range(n), pa.uint64())

        def scatter(points: Any, values: Any) -> Any:
            """`values` of `points`, as a column over all `n` points (null elsewhere)."""
            return pc.take(values, pc.index_in(everyone, value_set=points))

        out = pa.Table.from_batches([batch])
        histograms = None
        if self._histograms is not None:
            histograms = self._combine_histograms(present, n)
        for name in self.columns:
            out = out.append_column(
                pa.field(prefix + name, self.types[name]),
                self._combine(name, present, histograms, scatter),
            )
        if coverage:
            had = pc.unique(shares.column("point"))
            total = present.group_by("point").aggregate([("fraction", "sum")])
            got = scatter(total.column("point"), total.column("fraction_sum"))
            in_any = pc.is_in(everyone, value_set=had)
            col = pc.if_else(in_any, pc.fill_null(got, 0.0), pa.scalar(None, pa.float64()))
            out = out.append_column(pa.field(coverage, pa.float64()), col)
        return out

    def _combine(self, name: str, present: Any, histograms: Any, scatter: Any) -> Any:
        import pyarrow as pa  # type: ignore
        import pyarrow.compute as pc  # type: ignore

        values = self.values[name]
        typ = self.types[name]
        taken = pc.take(values, present.column("row"))
        shares = present.append_column("value", taken).filter(pc.is_valid(taken))
        # A point whose shares with a value all lie in one cell takes that value as is.
        # (group_by does not promise an order, so every aggregate is sorted by point.)
        per_point = (
            shares.group_by("point").aggregate([("row", "min"), ("row", "max")]).sort_by("point")
        )
        points = per_point.column("point")
        single = pc.equal(per_point.column("row_min"), per_point.column("row_max"))
        verbatim = pc.take(values, per_point.column("row_min"))

        if histograms is not None and (name == _HISTOGRAM or name in _FROM_HISTOGRAM):
            combined = pc.take(histograms[name], points)
        elif pa.types.is_floating(typ):
            weighted = shares.append_column(
                "weighted",
                pc.multiply(shares.column("fraction"), shares.column("value").cast(pa.float64())),
            )
            sums = (
                weighted.group_by("point")
                .aggregate([("weighted", "sum"), ("fraction", "sum")])
                .sort_by("point")
            )
            combined = pc.divide(sums.column("weighted_sum"), sums.column("fraction_sum")).cast(typ)
        else:
            by_value = shares.group_by(["point", "value"]).aggregate([("fraction", "sum")])
            ranked = by_value.sort_by(
                [("point", "ascending"), ("fraction_sum", "descending"), ("value", "ascending")]
            )
            # Ordered aggregation keeps the first row per point: the largest total fraction.
            first = (
                ranked.group_by("point", use_threads=False)
                .aggregate([("value", "first")])
                .sort_by("point")
            )
            combined = first.column("value_first")
        return scatter(points, pc.if_else(single, verbatim, combined))

    def _combine_histograms(self, present: Any, n: int) -> Dict[str, Any]:
        """Per point (indexed by point id): the combined histogram and what it implies."""
        import pyarrow as pa  # type: ignore

        mix: Dict[int, Dict[str, float]] = {}
        weight: Dict[int, float] = {}
        assert self._histograms is not None
        for point, row, fraction in zip(
            present.column("point").to_pylist(),
            present.column("row").to_pylist(),
            present.column("fraction").to_pylist(),
        ):
            h = self._histograms[row]
            if h is None:
                continue
            acc = mix.setdefault(point, {})
            for k, v in h.items():
                acc[k] = acc.get(k, 0.0) + fraction * v
            weight[point] = weight.get(point, 0.0) + fraction
        text: List[Optional[str]] = [None] * n
        cls: List[Any] = [None] * n
        share: List[Optional[float]] = [None] * n
        for point, acc in mix.items():
            w = weight[point]
            normalised = {k: v / w for k, v in acc.items()}
            text[point] = _histogram_text(normalised)
            if normalised:
                cls[point], share[point] = _majority(normalised)
        out: Dict[str, Any] = {_HISTOGRAM: pa.array(text, pa.string())}
        if "majority_class" in self.types:
            out["majority_class"] = pa.array(cls).cast(self.types["majority_class"])
        if "majority_fraction" in self.types:
            out["majority_fraction"] = pa.array(share, pa.float64()).cast(
                self.types["majority_fraction"]
            )
        if _HISTOGRAM in self.types:
            out[_HISTOGRAM] = out[_HISTOGRAM].cast(self.types[_HISTOGRAM])
        return out


def enrich_points(
    points: Any,
    cells: Any,
    *,
    columns: Optional[Sequence[str]] = None,
    resolution: Optional[int] = None,
    grid: Optional[str] = None,
    lon: str = "lon",
    lat: str = "lat",
    accuracy: Optional[str] = None,
    accuracy_model: str = "disk",
    accuracy_samples: int = 32,
    max_accuracy: Optional[float] = None,
    prefix: str = "",
    coverage: Optional[str] = None,
    batch_size: int = 1_000_000,
) -> Any:
    """
    Tag each point with the statistics of the cell it falls in, from per-cell statistics
    such as `raster_to_cells` output (land cover, population, elevation, ...).

    Shorthand for `CellLookup(cells, columns=..., resolution=..., grid=...).enrich(points,
    ...)`; build a `CellLookup` once instead when enriching many batches. See
    `CellLookup.enrich` for how points with an accuracy radius are combined.
    """
    lookup = CellLookup(cells, columns=columns, resolution=resolution, grid=grid)
    return lookup.enrich(
        points,
        lon=lon,
        lat=lat,
        accuracy=accuracy,
        accuracy_model=accuracy_model,
        accuracy_samples=accuracy_samples,
        max_accuracy=max_accuracy,
        prefix=prefix,
        coverage=coverage,
        batch_size=batch_size,
    )
