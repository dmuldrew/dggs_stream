"""Tag points with the statistics of the cells they fall in (raster enrichment)."""

from __future__ import annotations

import json
import math
from typing import Any, Dict, List, Optional, Sequence

from ._options import GRIDS, _normalize_grid, _require_resolution, _validate_batch_size
from ._points import _as_batch_reader, point_shares

# Columns a raster scan writes that are not per-cell statistics.
_NOT_STATISTICS = {"resolution", "wkb", "partial_state"}
_HISTOGRAM = "histogram"
_FROM_HISTOGRAM = ("majority_class", "majority_fraction")


def _is_numeric(t: Any) -> bool:
    import pyarrow as pa  # type: ignore

    return pa.types.is_integer(t) or pa.types.is_floating(t)


def _class_order(key: Any) -> Any:
    """Classes in numeric order where they are numbers, then by text."""
    try:
        return (0, float(key), str(key))
    except (TypeError, ValueError):
        return (1, 0.0, str(key))


def _majority(shares: Dict[Any, float]) -> Any:
    """(class, share) of the largest share; ties go to the smaller class."""
    k = min(shares, key=lambda c: (-shares[c], _class_order(c)))
    return k, shares[k]


def _as_shares(items: Any) -> Optional[Dict[Any, float]]:
    """(key, weight) pairs as shares summing to 1; None for a histogram with no weight
    (a cell without valid pixels)."""
    pairs = []
    for k, w in items:
        if w is None:
            continue
        fw = float(w)
        if not math.isfinite(fw) or fw < 0.0:
            raise ValueError(f"histogram weight must be finite and non-negative, got {w!r}")
        pairs.append((k, fw))
    total = sum(w for _, w in pairs)
    if not pairs or total <= 0:
        return None
    out: Dict[Any, float] = {}
    for k, w in pairs:
        out[k] = out.get(k, 0.0) + w / total
    return out


class _Histograms:
    """
    A scan's `histogram` column, in any of its layouts, as per-cell shares:

    - JSON text of class shares or weights, `{"41": 0.62, ...}` (scans without a
      histogram spec, and DuckDB);
    - JSON text of bins, `[[lower, upper, weight], ...]` (DuckDB with a binned spec);
    - lists of `{class, weight}` or `{lower, upper, weight}` structs (a histogram spec).

    Weights (counts, areas or fractions) become shares of the cell, so combined
    histograms are shares of the point. A histogram with no weight, such as `{}` for a
    cell without valid pixels, counts as missing.
    """

    def __init__(self, column: Any, typ: Any) -> None:
        import pyarrow as pa  # type: ignore

        self.type = typ
        self.shares: List[Optional[Dict[Any, float]]] = []
        self.kind = None  # "classes" or "bins"
        self.text = pa.types.is_string(typ) or pa.types.is_large_string(typ)
        rows = column.to_pylist()
        already_shares = True
        if self.text:
            for h in rows:
                value = None if h is None else json.loads(h)
                if value is None:
                    self.shares.append(None)
                    continue
                if isinstance(value, dict):
                    kind, items = "classes", [(str(k), w) for k, w in value.items()]
                elif isinstance(value, list):
                    kind = "bins"
                    items = [((float(lo), float(hi)), w) for lo, hi, w in value]
                else:
                    raise ValueError(f"histogram {h[:40]!r} is neither a JSON object nor list")
                self._set_kind(kind)
                total = sum(float(w) for _, w in items if w is not None)
                already_shares &= not items or abs(total - 1.0) <= 1e-3
                self.shares.append(_as_shares(items))
        elif pa.types.is_list(typ) or pa.types.is_large_list(typ):
            entry = typ.value_type
            fields = [entry.field(i).name for i in range(entry.num_fields)] if pa.types.is_struct(entry) else []
            if "weight" in fields and "class" in fields:
                self._set_kind("classes")
                key = lambda e: e["class"]  # noqa: E731
            elif "weight" in fields and "lower" in fields and "upper" in fields:
                self._set_kind("bins")
                key = lambda e: (e["lower"], e["upper"])  # noqa: E731
            else:
                raise ValueError(f"histogram type {typ} is not a list of class or bin weights")
            weight_type = entry.field("weight").type
            for h in rows:
                if h is None:
                    self.shares.append(None)
                    continue
                total = sum(e["weight"] or 0 for e in h)
                already_shares &= not h or abs(total - 1.0) <= 1e-3
                self.shares.append(_as_shares((key(e), e["weight"]) for e in h))
            already_shares &= pa.types.is_float64(weight_type)
            out_entry = pa.struct(
                [entry.field(i) for i in range(entry.num_fields) if entry.field(i).name != "weight"]
                + [pa.field("weight", pa.float64())]
            )
            self.type = (pa.large_list if pa.types.is_large_list(typ) else pa.list_)(out_entry)
        else:
            raise ValueError(f"histogram column has type {typ}, which cannot be combined")
        # A point in one cell keeps that cell's histogram as written only when the scan's
        # histograms are shares already; otherwise every point gets shares.
        self.verbatim = already_shares and self.type == typ
        self.valid = [s is not None for s in self.shares]

    def _set_kind(self, kind: str) -> None:
        if self.kind not in (None, kind):
            raise ValueError("histogram mixes class and bin layouts")
        self.kind = kind

    def encode(self, shares: List[Optional[Dict[Any, float]]]) -> Any:
        """Per-point shares in the column's layout."""
        import pyarrow as pa  # type: ignore

        def ordered(h: Dict[Any, float]) -> List[Any]:
            if self.kind == "bins":
                return sorted(h)
            return sorted(h, key=_class_order)

        if self.text:
            out: List[Optional[str]] = []
            for h in shares:
                if h is None:
                    out.append(None)
                elif self.kind == "bins":
                    out.append(json.dumps([[lo, hi, round(h[(lo, hi)], 6)] for lo, hi in ordered(h)]))
                else:
                    out.append("{" + ", ".join(f"{json.dumps(str(k))}: {h[k]:.4f}" for k in ordered(h)) + "}")
            return pa.array(out, self.type)
        rows: List[Any] = []
        for h in shares:
            if h is None:
                rows.append(None)
            elif self.kind == "bins":
                rows.append([{"lower": lo, "upper": hi, "weight": h[(lo, hi)]} for lo, hi in ordered(h)])
            else:
                rows.append([{"class": k, "weight": h[k]} for k in ordered(h)])
        return pa.array(rows, self.type)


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
            present = sorted(r for r in pc.unique(table.column("resolution")).to_pylist() if r is not None)
            if resolution is None:
                if len(present) != 1:
                    raise ValueError(
                        f"cells hold resolutions {present}: pass resolution= to choose one"
                    )
                resolution = _require_resolution(present[0], self.grid)
            else:
                resolution = _require_resolution(resolution, self.grid)
                if present and resolution not in present:
                    raise ValueError(f"cells hold resolutions {present}, not {resolution}")
            table = table.filter(pc.equal(table.column("resolution"), resolution))
        elif resolution is None:
            raise ValueError("cells have no resolution column: pass resolution=")
        else:
            resolution = _require_resolution(resolution, self.grid)
        self.resolution = resolution

        ids = table.column(self.index).combine_chunks()
        if pa.types.is_int64(ids.type):
            ids = ids.view(pa.uint64())
        elif not pa.types.is_uint64(ids.type):
            ids = ids.cast(pa.uint64())
        if ids.null_count:
            raise ValueError(f"{self.index} has nulls")
        if pc.count_distinct(ids).as_py() != len(ids):
            raise ValueError(f"cells repeat {self.index} values: each cell may appear once")
        order = pc.sort_indices(ids)
        ids = pc.take(ids, order)
        table = table.take(order)
        self.ids = ids
        try:
            self._ids_np = ids.to_numpy(zero_copy_only=False)
        except Exception:
            self._ids_np = None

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
            if name != _HISTOGRAM and not (
                _is_numeric(t)
                or pa.types.is_boolean(t)
                or pa.types.is_string(t)
                or pa.types.is_large_string(t)
            ):
                raise ValueError(f"column {name!r} has type {t}, which cannot be combined")
        if len(set(columns)) != len(columns):
            raise ValueError(f"columns repeat: {columns}")
        self.columns = columns
        self.values = {name: table.column(name).combine_chunks() for name in columns}
        self.types = {name: table.schema.field(name).type for name in columns}
        # The histogram, if any, is mixed as shares; for a class histogram the majority
        # class and share are read from the mix rather than voted between cells.
        self._histograms: Optional[_Histograms] = None
        self._from_histogram: List[str] = []
        self._hist_valid_arr: Any = None
        if _HISTOGRAM in names:
            uses = [c for c in columns if c == _HISTOGRAM]
            hist: Optional[_Histograms] = None
            try:
                hist = _Histograms(table.column(_HISTOGRAM), table.schema.field(_HISTOGRAM).type)
            except ValueError:
                if uses:
                    raise
            if hist is not None:
                if hist.kind == "classes":
                    uses += [c for c in columns if c in _FROM_HISTOGRAM]
                if uses:
                    self._histograms = hist
                    self._from_histogram = uses
                    self._hist_valid_arr = pa.array(hist.valid, pa.bool_())
                if _HISTOGRAM in columns:
                    self.types[_HISTOGRAM] = hist.type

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
        floating-point columns by weighted mean; `histogram` (JSON text or a histogram
        spec's list of class or bin weights) by the weighted mean of each cell's shares,
        so it comes back as shares in the same layout, and for a class histogram
        `majority_class` and `majority_fraction` are read from that mix; cells whose
        histogram is empty (NoData) are left out of those three, though not of coverage;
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

        chunk = _validate_batch_size(batch_size)
        reader = _as_batch_reader(points, chunk)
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
        for batch in reader:  # streams keep their producer's batches: slice them too
            for offset in range(0, batch.num_rows, chunk):
                tables.append(self._enrich_batch(batch.slice(offset, chunk), options, prefix, coverage))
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
        if self._ids_np is not None:
            import numpy as np  # type: ignore

            q = shares.column(self.index).to_numpy(zero_copy_only=False)
            if len(self._ids_np) == 0 or len(q) == 0:
                rows = pa.array([None] * len(q), type=pa.int64())
            else:
                idx = np.searchsorted(self._ids_np, q)
                in_bounds = idx < len(self._ids_np)
                matched = np.zeros(len(q), dtype=bool)
                matched[in_bounds] = self._ids_np[idx[in_bounds]] == q[in_bounds]
                rows = pa.array(idx, type=pa.int64(), mask=~matched)
        else:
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
        if self._histograms is not None and not (options["accuracy"] is None and self._histograms.verbatim):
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
        is_hist_col = self._histograms is not None and name in self._from_histogram
        if is_hist_col:
            # Cells without histogram data (NoData) count for coverage but not here.
            assert self._histograms is not None
            present = present.filter(pc.take(self._hist_valid_arr, present.column("row")))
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

        if histograms is None and is_hist_col:
            return scatter(points, verbatim)
        from_histogram = histograms is not None and is_hist_col
        if from_histogram:
            combined = pc.take(histograms[name], points)
            if name == _HISTOGRAM and not self._histograms.verbatim:
                return scatter(points, combined)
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
        """Per point (indexed by point id): the mixed histogram and what it implies."""
        import pyarrow as pa  # type: ignore

        hist = self._histograms
        assert hist is not None
        mix: Dict[int, Dict[Any, float]] = {}
        weight: Dict[int, float] = {}
        for point, row, fraction in zip(
            present.column("point").to_pylist(),
            present.column("row").to_pylist(),
            present.column("fraction").to_pylist(),
        ):
            h = hist.shares[row]
            if h is None:
                continue  # no class data in this cell
            acc = mix.setdefault(point, {})
            for k, v in h.items():
                acc[k] = acc.get(k, 0.0) + fraction * v
            weight[point] = weight.get(point, 0.0) + fraction
        shares: List[Optional[Dict[Any, float]]] = [None] * n
        cls: List[Any] = [None] * n
        best: List[Optional[float]] = [None] * n
        for point, acc in mix.items():
            normalised = {k: v / weight[point] for k, v in acc.items()}
            shares[point] = normalised
            if hist.kind == "classes" and normalised:
                cls[point], best[point] = _majority(normalised)
        out: Dict[str, Any] = {_HISTOGRAM: hist.encode(shares)}
        if "majority_class" in self.types:
            cls_type = self.types["majority_class"]
            if pa.types.is_string(cls_type) or pa.types.is_large_string(cls_type):
                coerced = [None if c is None else str(c) for c in cls]
                out["majority_class"] = pa.array(coerced, cls_type)
            elif pa.types.is_integer(cls_type):
                coerced = [None if c is None else int(c) for c in cls]
                out["majority_class"] = pa.array(coerced, pa.int64()).cast(cls_type)
            elif pa.types.is_floating(cls_type):
                coerced = [None if c is None else float(c) for c in cls]
                out["majority_class"] = pa.array(coerced, pa.float64()).cast(cls_type)
            else:
                out["majority_class"] = pa.array(cls).cast(cls_type)
        if "majority_fraction" in self.types:
            out["majority_fraction"] = pa.array(best, pa.float64()).cast(
                self.types["majority_fraction"]
            )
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
