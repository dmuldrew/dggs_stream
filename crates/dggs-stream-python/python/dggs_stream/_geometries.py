"""Aggregate GeoParquet/WKB polygons and lines onto DGGS cells, with spatial sorting and dasymetric weights."""

from __future__ import annotations

import ctypes
import json
import math
import statistics
import warnings
from pathlib import Path
from typing import Any, Iterator, List, Optional, Sequence, Tuple, Union

from ._arrow import _OwnedArrowStream
from ._native import _capsule_object_pointer, _get_lib, _raise_if_err
from ._options import (
    _encode_quantiles,
    _normalize_grid,
    _validate_batch_size,
)
from ._points import _as_batch_reader
from ._sorting import _parquet_paths

_UNREAD_BOUND_COLUMN = "__unread_bound"


def _geoparquet_meta(schema_arrow: Any, geometry: str) -> dict[str, Any]:
    meta = schema_arrow.metadata or {}
    raw = meta.get(b"geo")
    if not raw:
        return {}
    try:
        parsed = json.loads(raw.decode("utf-8"))
        return parsed if isinstance(parsed, dict) else {}
    except Exception:
        return {}


def _find_bbox_covering(
    file_meta: Any, schema_arrow: Any, geometry: str, bbox_column: Optional[str]
) -> Optional[str]:
    """Return the Parquet leaf path prefix of a GeoParquet 1.1 bbox covering struct, or None."""
    col_names = {
        file_meta.schema.column(i).path for i in range(file_meta.num_columns)
    }
    if bbox_column is not None:
        if f"{bbox_column}.ymax" in col_names and f"{bbox_column}.ymin" in col_names:
            return bbox_column
        raise ValueError(
            f"bbox covering column {bbox_column!r} with ymin/ymax subcolumns not found"
        )
    geo = _geoparquet_meta(schema_arrow, geometry)
    col_meta = (geo.get("columns") or {}).get(geometry) or {}
    covering = (col_meta.get("covering") or {}).get("bbox") or {}
    ymax_path = covering.get("ymax")
    ymin_path = covering.get("ymin")
    if (
        isinstance(ymax_path, list)
        and isinstance(ymin_path, list)
        and len(ymax_path) == 2
        and len(ymin_path) == 2
        and ymax_path[0] == ymin_path[0]
    ):
        prefix = ymax_path[0]
        if f"{prefix}.{ymax_path[1]}" in col_names and f"{prefix}.{ymin_path[1]}" in col_names:
            return prefix
    if "bbox.ymax" in col_names and "bbox.ymin" in col_names:
        return "bbox"
    return None


def _scan_rg_bounds(
    paths: Sequence[str], geometry: str, bbox_column: Optional[str] = None
) -> Tuple[str, List[Tuple[str, int, float, float]]]:
    """
    Inspect GeoParquet row-group `bbox.ymin`/`bbox.ymax` statistics.

    Returns `(order, entries)` where `order` is `"north_to_south"`, `"unsorted"`, or
    `"unknown"`, and each entry is `(path, rg_idx, lo_ymin, hi_ymax)` when stats exist.
    """
    import pyarrow.parquet as pq  # type: ignore

    entries: List[Tuple[str, int, float, float]] = []
    missing_stats = False
    non_empty_rgs = 0
    for path in paths:
        pf = pq.ParquetFile(path)
        meta = pf.metadata
        if geometry not in pf.schema_arrow.names:
            raise ValueError(f"{path} has no geometry column {geometry!r}")
        prefix = _find_bbox_covering(meta, pf.schema_arrow, geometry, bbox_column)
        if prefix is None:
            missing_stats = True
            continue
        col_paths = [meta.schema.column(i).path for i in range(meta.num_columns)]
        ymin_idx = col_paths.index(f"{prefix}.ymin")
        ymax_idx = col_paths.index(f"{prefix}.ymax")
        for rg_i in range(meta.num_row_groups):
            rg = meta.row_group(rg_i)
            if rg.num_rows == 0:
                continue
            non_empty_rgs += 1
            s_min = rg.column(ymin_idx).statistics
            s_max = rg.column(ymax_idx).statistics
            if (
                s_min is None
                or s_max is None
                or not s_min.has_min_max
                or not s_max.has_min_max
            ):
                missing_stats = True
                continue
            lo_y = float(s_min.min)
            hi_y = float(s_max.max)
            if not (-90.0 <= lo_y <= 90.0 and -90.0 <= hi_y <= 90.0):
                missing_stats = True
                continue
            entries.append((path, rg_i, lo_y, hi_y))

    if missing_stats or not entries or non_empty_rgs == 0:
        return ("unknown", [])
    if len(entries) == 1:
        return ("north_to_south", entries)

    # Multi-row-group: check monotone descending `ymax` and tight row-group latitude bands.
    global_min = min(e[2] for e in entries)
    global_max = max(e[3] for e in entries)
    total_span = global_max - global_min
    monotone_desc = all(
        entries[i][3] >= entries[i + 1][3] for i in range(len(entries) - 1)
    )
    if not monotone_desc:
        return ("unsorted", entries)
    if total_span > 0.0:
        spans = [e[3] - e[2] for e in entries]
        med_span = statistics.median(spans)
        if med_span > 0.65 * total_span:
            return ("unsorted", entries)
    return ("north_to_south", entries)


def parquet_geometry_order(
    geometries: Union[str, Path, Sequence[Union[str, Path]]],
    *,
    geometry: str = "geometry",
    bbox_column: Optional[str] = None,
) -> str:
    """
    Inspect GeoParquet footer `bbox` covering statistics without reading data rows:

    - `"north_to_south"`: row groups have tight descending `bbox.ymax` bounds so
      `geometries_to_cells` can evict completed cells north-to-south while reading.
    - `"unsorted"`: row groups have `bbox` statistics but overlap broadly or are out of
      latitude order; sort with `sort_geometries` to enable bounded-memory streaming.
    - `"unknown"`: no GeoParquet `bbox` covering statistics were found.
    """
    paths = _parquet_paths(geometries)
    if paths is None:
        raise TypeError(
            "parquet_geometry_order takes a Parquet file, directory or list of files"
        )
    order, _ = _scan_rg_bounds(paths, geometry, bbox_column)
    return order


def sort_geometries(
    source: Any,
    destination: Union[str, Path],
    *,
    geometry: str = "geometry",
    row_group_size: int = 16_384,
    bbox_column: str = "bbox",
) -> dict[str, Any]:
    """
    Sort GeoParquet or tabular WKB geometries north-to-south by `ymax`, attach a
    GeoParquet 1.1 `bbox` covering struct column and `geo` metadata, and write `destination`.

    Row groups written by `sort_geometries` have tight descending `ymax` bounds so
    `geometries_to_cells(destination)` streams and evicts completed cells in bounded memory.
    Returns `{"rows": ..., "row_groups": ..., "bbox": [...], "order": "north_to_south"}`.
    """
    import pyarrow as pa  # type: ignore
    import pyarrow.parquet as pq  # type: ignore

    if isinstance(row_group_size, bool) or int(row_group_size) <= 0:
        raise ValueError(
            f"row_group_size must be a positive integer, got {row_group_size!r}"
        )
    row_group_size = int(row_group_size)

    lib = _get_lib()
    if not hasattr(lib, "dggs_stream_py_wkb_bboxes"):
        raise RuntimeError("sort_geometries requires a newer dggs_stream native library")

    reader = _as_batch_reader(source, 65_536)
    if reader is None:
        table = pa.table({geometry: pa.array([], pa.binary())})
    else:
        table = reader.read_all()
    if geometry not in table.column_names:
        raise ValueError(
            f"geometry column {geometry!r} not found; columns: {table.column_names}"
        )

    wkb_tbl = pa.table({"geometry": table.column(geometry).cast(pa.binary())})
    wkb_reader = wkb_tbl.to_reader()
    capsule = wkb_reader.__arrow_c_stream__()
    stream = _capsule_object_pointer(capsule, b"arrow_array_stream")
    err = ctypes.c_void_p(0)
    out = lib.dggs_stream_py_wkb_bboxes(stream, ctypes.byref(err))
    del capsule
    _raise_if_err(err)
    if not out:
        raise RuntimeError("wkb_bboxes failed")
    bboxes = pa.table(_OwnedArrowStream(out))

    # Build GeoParquet 1.1 struct<xmin, ymin, xmax, ymax>.
    bbox_struct = pa.StructArray.from_arrays(
        [bboxes.column(k).combine_chunks() for k in ("xmin", "ymin", "xmax", "ymax")],
        names=["xmin", "ymin", "xmax", "ymax"],
    )
    base_tbl = table
    if bbox_column in base_tbl.column_names:
        idx = base_tbl.column_names.index(bbox_column)
        base_tbl = base_tbl.set_column(idx, bbox_column, bbox_struct)
    else:
        base_tbl = base_tbl.append_column(bbox_column, bbox_struct)

    if base_tbl.num_rows > 0:
        sort_tbl = pa.table(
            {
                "__ymax": bboxes.column("ymax"),
                "__xmin": bboxes.column("xmin"),
                "__row": pa.array(range(base_tbl.num_rows), pa.int64()),
            }
        ).sort_by([("__ymax", "descending"), ("__xmin", "ascending")])
        sorted_tbl = base_tbl.take(sort_tbl.column("__row"))
        sorted_bboxes = bboxes.take(sort_tbl.column("__row"))
    else:
        sorted_tbl = base_tbl
        sorted_bboxes = bboxes

    import pyarrow.compute as pc  # type: ignore

    valid_xmin = pc.drop_null(sorted_bboxes.column("xmin"))
    if len(valid_xmin) > 0:
        file_bbox = [
            float(pc.min(valid_xmin).as_py()),
            float(pc.min(sorted_bboxes.column("ymin")).as_py()),
            float(pc.max(sorted_bboxes.column("xmax")).as_py()),
            float(pc.max(sorted_bboxes.column("ymax")).as_py()),
        ]
    else:
        file_bbox = []

    geo = _geoparquet_meta(table.schema, geometry)
    columns_meta = dict(geo.get("columns") or {})
    col_entry = dict(columns_meta.get(geometry) or {})
    col_entry.setdefault("encoding", "WKB")
    col_entry["covering"] = {
        "bbox": {
            "xmin": [bbox_column, "xmin"],
            "ymin": [bbox_column, "ymin"],
            "xmax": [bbox_column, "xmax"],
            "ymax": [bbox_column, "ymax"],
        }
    }
    if file_bbox:
        col_entry["bbox"] = file_bbox
    columns_meta[geometry] = col_entry
    geo_meta = {
        **geo,
        "version": "1.1.0",
        "primary_column": geometry,
        "columns": columns_meta,
    }
    meta = dict(sorted_tbl.schema.metadata or {})
    meta[b"geo"] = json.dumps(geo_meta).encode("utf-8")
    sorted_tbl = sorted_tbl.replace_schema_metadata(meta)

    dest_path = str(destination)
    pq.write_table(
        sorted_tbl,
        dest_path,
        row_group_size=row_group_size,
        write_statistics=True,
    )
    rg_count = pq.ParquetFile(dest_path).metadata.num_row_groups
    return {
        "rows": sorted_tbl.num_rows,
        "row_groups": rg_count,
        "bbox": file_bbox,
        "order": parquet_geometry_order(dest_path, geometry=geometry, bbox_column=bbox_column),
    }


def _resolve_dasymetric_stream(
    weights: Any, grid: str, column: Optional[str]
) -> Any:
    import pyarrow as pa  # type: ignore

    idx_col = f"{grid}_index"
    reader = _as_batch_reader(weights, 65_536)
    if reader is None:
        schema = pa.schema([(idx_col, pa.uint64()), ("weight", pa.float64())])
        return pa.RecordBatchReader.from_batches(schema, [])

    names = reader.schema.names
    if idx_col not in names:
        raise ValueError(
            f"dasymetric_weights has no {idx_col!r} column; columns: {names}"
        )
    if column is not None:
        if column not in names:
            raise ValueError(
                f"dasymetric_column {column!r} not found in dasymetric_weights; columns: {names}"
            )
        w_col = column
    else:
        for candidate in ("weight", "mean", "fraction", "count"):
            if candidate in names:
                w_col = candidate
                break
        else:
            raise ValueError(
                f"dasymetric_weights has no default weight column ('weight', 'mean', 'fraction', "
                f"'count'); pass dasymetric_column=... (columns: {names})"
            )

    idx_t = reader.schema.field(idx_col).type
    idx_cast = pa.int64() if pa.types.is_int64(idx_t) else pa.uint64()
    w_schema = pa.schema([(idx_col, idx_cast), ("weight", pa.float64())])

    def iter_weights() -> Iterator[Any]:
        for batch in reader:
            yield pa.RecordBatch.from_arrays(
                [batch.column(idx_col).cast(idx_cast), batch.column(w_col).cast(pa.float64())],
                schema=w_schema,
            )

    return pa.RecordBatchReader.from_batches(w_schema, iter_weights())


class GeometryCellsReader:
    """
    Lazy streaming reader of `geometries_to_cells(..., stream=True)`.

    Counters (`geometries`, `skipped_geometries`, `peak_cells`, `spill_runs`,
    `dasymetric_fallbacks`, `dasymetric_dropped`) stay live as batches drain.
    """

    def __init__(self) -> None:
        raise TypeError("GeometryCellsReader is returned by geometries_to_cells(..., stream=True)")

    @classmethod
    def _open(
        cls,
        lib: Any,
        reader: Any,
        options: dict[str, Any],
        weights_reader: Any = None,
    ) -> "GeometryCellsReader":
        import pyarrow as pa  # type: ignore

        self = cls.__new__(cls)
        self._lib = lib
        self._handle = None
        self._final = (0, 0, 0, 0, 0, 0)

        in_cap = reader.__arrow_c_stream__()
        in_ptr = _capsule_object_pointer(in_cap, b"arrow_array_stream")
        w_cap = None
        w_ptr = None
        if weights_reader is not None:
            w_cap = weights_reader.__arrow_c_stream__()
            w_ptr = _capsule_object_pointer(w_cap, b"arrow_array_stream")

        err = ctypes.c_void_p(0)
        handle = lib.dggs_stream_py_geometries_open(
            in_ptr, json.dumps(options).encode("utf-8"), w_ptr, ctypes.byref(err)
        )
        del in_cap
        if w_cap is not None:
            del w_cap
        _raise_if_err(err)
        if not handle:
            raise RuntimeError("geometries_to_cells failed")
        self._handle = handle
        try:
            err = ctypes.c_void_p(0)
            empty = lib.dggs_stream_py_geometries_schema(handle, ctypes.byref(err))
            _raise_if_err(err)
            self._schema = pa.table(_OwnedArrowStream(empty)).schema
        except Exception:
            self.close()
            raise
        return self

    def _stats(self) -> Tuple[int, int, int, int, int, int]:
        if not self._handle:
            return self._final
        vals = [ctypes.c_uint64(0) for _ in range(6)]
        self._lib.dggs_stream_py_geometries_stats(
            self._handle, *(ctypes.byref(v) for v in vals)
        )
        return tuple(v.value for v in vals)  # type: ignore[return-value]

    @property
    def geometries(self) -> int:
        return self._stats()[0]

    @property
    def skipped_geometries(self) -> int:
        return self._stats()[1]

    @property
    def peak_cells(self) -> int:
        return self._stats()[2]

    @property
    def spill_runs(self) -> int:
        return self._stats()[3]

    @property
    def dasymetric_fallbacks(self) -> int:
        return self._stats()[4]

    @property
    def dasymetric_dropped(self) -> int:
        return self._stats()[5]

    @property
    def schema(self) -> Any:
        return self._schema

    def read_next_batch(self) -> Any:
        import pyarrow as pa  # type: ignore

        if not self._handle:
            raise StopIteration
        err = ctypes.c_void_p(0)
        ptr = self._lib.dggs_stream_py_geometries_next(self._handle, ctypes.byref(err))
        if err.value or not ptr:
            self.close()
            _raise_if_err(err)
            raise StopIteration
        table = pa.table(_OwnedArrowStream(ptr))
        batches = table.to_batches()
        return batches[0] if batches else pa.RecordBatch.from_pylist([], schema=self._schema)

    def __iter__(self) -> Iterator[Any]:
        try:
            while True:
                yield self.read_next_batch()
        except StopIteration:
            return

    def read_all(self) -> Any:
        import pyarrow as pa  # type: ignore

        batches = list(self)
        table = pa.Table.from_batches(batches, schema=self._schema)
        geoms, skipped, peak, spills, fallbacks, dropped = self._final
        meta = dict(table.schema.metadata or {})
        meta.update(
            {
                b"geometries": str(geoms).encode("utf-8"),
                b"skipped_geometries": str(skipped).encode("utf-8"),
                b"peak_cells": str(peak).encode("utf-8"),
                b"spill_runs": str(spills).encode("utf-8"),
                b"dasymetric_fallbacks": str(fallbacks).encode("utf-8"),
                b"dasymetric_dropped": str(dropped).encode("utf-8"),
            }
        )
        return table.replace_schema_metadata(meta)

    def close(self) -> None:
        if self._handle:
            self._final = self._stats()
            self._lib.dggs_stream_py_geometries_free(self._handle)
            self._handle = None

    def __enter__(self) -> "GeometryCellsReader":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def __del__(self) -> None:
        self.close()


def geometries_to_cells(
    geometries: Any,
    resolutions: Union[int, str, Sequence[int]],
    *,
    geometry: str = "geometry",
    value: Optional[str] = None,
    weight: Optional[str] = None,
    weight_by: str = "fraction",
    dasymetric_weights: Any = None,
    dasymetric_column: Optional[str] = None,
    dasymetric_fallback: str = "area",
    order: Optional[str] = None,
    grid: Optional[str] = None,
    kind: str = "continuous",
    quantiles: Optional[Union[str, Sequence[Union[str, float]]]] = None,
    min_count: Optional[float] = None,
    columns: Optional[Sequence[str]] = None,
    batch_size: int = 65_536,
    stream: bool = False,
    partial: bool = False,
    aggregation_budget_mb: Optional[int] = None,
) -> Any:
    """
    Aggregate WKB polygons and lines (`POLYGON`, `MULTIPOLYGON`, `LINESTRING`,
    `MULTILINESTRING` in WGS84 degrees) onto the cells of `grid` at each of `resolutions`.

    - `weight_by`: `"fraction"` (default; splits totals conservatively over cells by area
      or geodesic length fraction), `"area"` (polygons only; area in m²), or `"length"`
      (lines only; length in spherical metres).
    - `dasymetric_weights`: optional cell table (`<grid>_index` + weight column) to
      reweight `"fraction"` splits proportionally to ancillary weights (e.g. built-up
      fraction from a raster), preventing population/totals from landing in zero-weight cells.
    - `dasymetric_fallback`: `"area"` (default; fall back to uniform area/length fraction if
      all covered cells have zero weight) or `"drop"`.
    - `order`: `None` (auto-detect GeoParquet `bbox` covering order, warning when row groups
      are unsorted), `"north_to_south"` (require GeoParquet `bbox` stats and evict cells live
      north-to-south), or `"none"`.
    """
    import pyarrow as pa  # type: ignore

    lib = _get_lib()
    if not hasattr(lib, "dggs_stream_py_geometries_open"):
        raise RuntimeError("geometries_to_cells requires a newer dggs_stream native library")

    grid = _normalize_grid(grid)
    batch_size = _validate_batch_size(batch_size)
    if kind not in ("continuous", "categorical"):
        raise ValueError(f"kind must be 'continuous' or 'categorical', got {kind!r}")
    if kind == "categorical" and value is None:
        raise ValueError("kind='categorical' needs a value column of class codes")
    if weight_by not in ("fraction", "area", "length"):
        raise ValueError(
            f"weight_by must be 'fraction', 'area' or 'length', got {weight_by!r}"
        )
    if dasymetric_fallback not in ("area", "uniform", "drop"):
        raise ValueError(
            f"dasymetric_fallback must be 'area' or 'drop', got {dasymetric_fallback!r}"
        )
    if order not in (None, "none", "north_to_south"):
        raise ValueError(
            f"order must be None, 'none' or 'north_to_south', got {order!r}"
        )
    if min_count is not None and not math.isfinite(float(min_count)):
        raise ValueError(f"min_count must be finite, got {min_count!r}")

    sources: dict[str, str] = {"geometry": geometry}
    if value is not None:
        sources["value"] = value
    if weight is not None:
        sources["weight"] = weight

    paths = _parquet_paths(geometries)
    ordered = False
    rg_plan: Optional[List[Tuple[str, int, float]]] = None

    if paths is not None and order != "none":
        detected, entries = _scan_rg_bounds(paths, geometry)
        if detected == "unknown":
            if order == "north_to_south":
                raise ValueError(
                    "geometries have no GeoParquet bbox covering statistics; run "
                    "sort_geometries first"
                )
            warnings.warn(
                "GeoParquet file has no bbox covering statistics; scanning unordered "
                "(run sort_geometries to enable north-to-south eviction)",
                stacklevel=2,
            )
        else:
            if detected == "unsorted":
                warnings.warn(
                    "GeoParquet row groups are unsorted or span most of the latitude "
                    "range; run sort_geometries for bounded-memory streaming",
                    stacklevel=2,
                )
            # Reorder row groups descending by hi_ymax and attach exact suffix unread_bounds.
            sorted_entries = sorted(entries, key=lambda e: (-e[3], -e[2], e[0], e[1]))
            suffix_max = [float("-inf")] * (len(sorted_entries) + 1)
            for i in range(len(sorted_entries) - 1, -1, -1):
                suffix_max[i] = max(sorted_entries[i][3], suffix_max[i + 1])
            rg_plan = [
                (p, rg_i, suffix_max[idx + 1])
                for idx, (p, rg_i, _, _) in enumerate(sorted_entries)
            ]
            ordered = bool(rg_plan)
    elif paths is None and order == "north_to_south":
        raise ValueError(
            "order='north_to_south' for geometries requires GeoParquet file path(s) sorted "
            "with sort_geometries"
        )

    if rg_plan is not None:
        import pyarrow.parquet as pq  # type: ignore

        first_schema = pq.read_schema(rg_plan[0][0])
        missing = [c for c in sources.values() if c not in first_schema.names]
        if missing:
            raise ValueError(
                f"geometries have no column(s) {missing}; columns: {first_schema.names}"
            )
        types: dict[str, Any] = {"geometry": pa.binary()}
        if value is not None:
            vt = first_schema.field(value).type
            types["value"] = (
                pa.int64() if kind == "categorical" and pa.types.is_integer(vt) else pa.float64()
            )
        if weight is not None:
            types["weight"] = pa.float64()
        types[_UNREAD_BOUND_COLUMN] = pa.float64()
        out_schema = pa.schema(list(types.items()))
        req_cols = list(dict.fromkeys(sources.values()))

        def bounded_batches() -> Iterator[Any]:
            open_files: dict[str, Any] = {}
            try:
                for p, rg_i, next_bound in rg_plan:
                    pf = open_files.get(p)
                    if pf is None:
                        pf = pq.ParquetFile(p)
                        open_files[p] = pf
                    tbl = pf.read_row_group(rg_i, columns=req_cols)
                    if tbl.num_rows == 0:
                        continue
                    bound_arr = pa.repeat(float(next_bound), tbl.num_rows)
                    arrays = [
                        tbl.column(src).combine_chunks().cast(types[dst])
                        for dst, src in sources.items()
                    ] + [bound_arr]
                    yield pa.RecordBatch.from_arrays(arrays, schema=out_schema)
            finally:
                for pf in open_files.values():
                    pf.close()

        reader = pa.RecordBatchReader.from_batches(out_schema, bounded_batches())
    else:
        source = _as_batch_reader(geometries, batch_size, columns=list(sources.values()))
        if source is None:
            source = pa.table(
                {geometry: pa.array([], type=pa.binary())}
                | {src: pa.array([], type=pa.float64()) for k, src in sources.items() if k != "geometry"}
            ).to_reader()
        missing = [c for c in sources.values() if c not in source.schema.names]
        if missing:
            raise ValueError(
                f"geometries have no column(s) {missing}; columns: {source.schema.names}"
            )
        types = {"geometry": pa.binary()}
        if value is not None:
            vt = source.schema.field(value).type
            types["value"] = (
                pa.int64() if kind == "categorical" and pa.types.is_integer(vt) else pa.float64()
            )
        if weight is not None:
            types["weight"] = pa.float64()
        out_schema = pa.schema(list(types.items()))

        def narrowed() -> Iterator[Any]:
            for batch in source:
                yield pa.RecordBatch.from_arrays(
                    [batch.column(src).cast(types[dst]) for dst, src in sources.items()],
                    schema=out_schema,
                )

        reader = pa.RecordBatchReader.from_batches(out_schema, narrowed())

    weights_reader = (
        _resolve_dasymetric_stream(dasymetric_weights, grid, dasymetric_column)
        if dasymetric_weights is not None
        else None
    )

    if not isinstance(resolutions, (str, int)):
        resolutions = ",".join(str(int(r)) for r in resolutions)
    options: dict[str, Any] = {
        "grid": grid,
        "resolutions": str(resolutions),
        "kind": kind,
        "weight_by": weight_by,
        "ordered": bool(ordered),
        "dasymetric_fallback": dasymetric_fallback,
    }
    if quantiles is not None:
        options["quantiles"] = _encode_quantiles(quantiles)
    if min_count is not None:
        options["min_count"] = float(min_count)
    if columns is not None:
        options["columns"] = list(columns)
    if partial:
        options["partial"] = True
    if aggregation_budget_mb is not None:
        options["aggregation_budget_mb"] = int(aggregation_budget_mb)

    cells = GeometryCellsReader._open(lib, reader, options, weights_reader)
    if stream:
        return cells
    with cells:
        return cells.read_all()


def geometry_shares(
    geometries: Any,
    resolutions: Union[int, str, Sequence[int]],
    *,
    geometry: str = "geometry",
    grid: Optional[str] = None,
    keep: Optional[Sequence[str]] = None,
    batch_size: int = 65_536,
) -> Any:
    """
    The cells each WKB polygon or line crosses before aggregation: one row per feature,
    resolution and cell, with `fraction` (summing to 1 per feature) and `measure`
    (`area_m2` for polygons, `length_m` for lines).
    """
    import pyarrow as pa  # type: ignore

    lib = _get_lib()
    if not hasattr(lib, "dggs_stream_py_geometry_shares"):
        raise RuntimeError("geometry_shares requires a newer dggs_stream native library")
    grid = _normalize_grid(grid)
    batch_size = _validate_batch_size(batch_size)
    keep_cols = list(keep or [])
    if len(set(keep_cols)) != len(keep_cols):
        raise ValueError(f"keep names repeat: {keep_cols}")

    source = _as_batch_reader(geometries, batch_size)
    if source is None:
        source = pa.table({geometry: pa.array([], type=pa.binary())}).to_reader()
    missing = [c for c in [geometry, *keep_cols] if c not in source.schema.names]
    if missing:
        raise ValueError(
            f"geometries have no column(s) {missing}; columns: {source.schema.names}"
        )

    if not isinstance(resolutions, (str, int)):
        resolutions = ",".join(str(int(r)) for r in resolutions)
    encoded = json.dumps({"grid": grid, "resolutions": str(resolutions)}).encode("utf-8")
    in_schema = pa.schema([("geometry", pa.binary())])

    tables: List[Any] = []
    offset = 0
    for batch in source:
        narrowed = pa.RecordBatch.from_arrays(
            [batch.column(geometry).cast(pa.binary())], schema=in_schema
        )
        reader = pa.RecordBatchReader.from_batches(in_schema, [narrowed])
        cap = reader.__arrow_c_stream__()
        stream = _capsule_object_pointer(cap, b"arrow_array_stream")
        err = ctypes.c_void_p(0)
        out = lib.dggs_stream_py_geometry_shares(stream, encoded, ctypes.byref(err))
        del cap
        _raise_if_err(err)
        if not out:
            raise RuntimeError("geometry_shares failed")
        shares = pa.table(_OwnedArrowStream(out))
        if offset:
            idx_pos = shares.schema.get_field_index("feature")
            import pyarrow.compute as pc  # type: ignore

            shares = shares.set_column(
                idx_pos,
                shares.schema.field(idx_pos),
                pc.add(shares.column("feature"), pa.scalar(offset, pa.uint64())),
            )
        if keep_cols:
            local = shares.column("feature")
            if offset:
                import pyarrow.compute as pc  # type: ignore

                local = pc.subtract(local, pa.scalar(offset, pa.uint64()))
            kept = pa.Table.from_batches([batch.select(keep_cols)]).take(local)
            for name in reversed(keep_cols):
                shares = shares.add_column(0, source.schema.field(name), kept.column(name))
        tables.append(shares)
        offset += batch.num_rows

    if not tables:
        empty = pa.RecordBatch.from_arrays(
            [pa.array([], pa.binary())], schema=in_schema
        )
        reader = pa.RecordBatchReader.from_batches(in_schema, [empty])
        cap = reader.__arrow_c_stream__()
        stream = _capsule_object_pointer(cap, b"arrow_array_stream")
        err = ctypes.c_void_p(0)
        out = lib.dggs_stream_py_geometry_shares(stream, encoded, ctypes.byref(err))
        del cap
        _raise_if_err(err)
        shares = pa.table(_OwnedArrowStream(out))
        for name in reversed(keep_cols):
            shares = shares.add_column(0, source.schema.field(name), pa.array([], source.schema.field(name).type))
        return shares
    return pa.concat_tables(tables)
