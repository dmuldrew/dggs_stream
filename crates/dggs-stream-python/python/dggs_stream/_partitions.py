"""Partitioned scan planning and partial-cell merging."""

from __future__ import annotations

import ctypes
import json
from pathlib import Path
from typing import Any, List, Optional, Sequence, Union

from ._arrow import _OwnedArrowStream
from ._native import _capsule_object_pointer, _get_lib, _raise_if_err
from ._options import (
    _encode_bbox,
    _encode_columns,
    _encode_scan_options,
    _normalize_grid,
)

PARTIAL_STATE_COLUMN = "partial_state"


def plan_partitions(
    path: Union[str, Path],
    *,
    target_chunks: int = 256,
    crs: Optional[str] = None,
    bbox: Optional[Union[str, Sequence[float]]] = None,
    overlap_rule: Optional[str] = None,
) -> List[str]:
    """
    Split a raster (or mosaic) scan into independent partitions of about
    `target_chunks` TIFF tiles or strips each, reading only metadata.

    Returns one JSON string per partition. Scan each with
    `RasterArrowStream(path, ..., partition=spec)` using the same `path`, `crs`, `bbox`
    and `overlap_rule` (a raster with another layout, or another bbox, refuses the spec); every TIFF
    chunk belongs to exactly one partition, so no pixel is read twice.

    Each partitioned scan returns the normal columns plus `partial_state`:

    - rows where `partial_state` is null are final cells;
    - rows where it is set are cells that other partitions also hold samples of. Collect
      them from all partitions (grouped by the grid's index column) and pass them to
      `merge_partials`.

    Larger partitions mean less per-task overhead and fewer partial rows; a few hundred
    chunks per partition is a good start.

    A plan depends only on the files, `crs`, `bbox` and `overlap_rule`, so the same plan
    serves continuous, categorical and `ground_area=True` center scans; there is no
    `ground_area` keyword here. Choose the kind when scanning and when merging
    (`merge_partials(..., ground_area=True)`).
    """
    lib = _get_lib()
    if not hasattr(lib, "dggs_stream_py_plan_partitions"):
        raise RuntimeError("plan_partitions requires a newer dggs_stream native library")
    err = ctypes.c_void_p(0)
    args = (
        str(path).encode("utf-8"),
        crs.encode("utf-8") if crs else None,
        _encode_bbox(bbox),
        int(target_chunks),
    )
    options = _encode_scan_options({"overlap_rule": overlap_rule})
    if hasattr(lib, "dggs_stream_py_plan_partitions_v2"):
        ptr = lib.dggs_stream_py_plan_partitions_v2(*args, options, ctypes.byref(err))
    elif options is not None:
        raise RuntimeError("overlap_rule requires a newer dggs_stream native library")
    else:
        ptr = lib.dggs_stream_py_plan_partitions(*args, ctypes.byref(err))
    _raise_if_err(err)
    if not ptr:
        raise RuntimeError("Failed to plan partitions")
    try:
        plan = json.loads(ctypes.string_at(ptr).decode("utf-8"))
    finally:
        lib.dggs_stream_py_free_string(ptr)
    return [json.dumps(p, separators=(",", ":")) for p in plan]


def _as_pyarrow_table(data: Any) -> Any:
    import pyarrow as pa  # type: ignore

    if isinstance(data, pa.Table):
        return data
    if isinstance(data, pa.RecordBatch):
        return pa.Table.from_batches([data])
    if isinstance(data, (list, tuple)):
        if data and all(isinstance(b, pa.RecordBatch) for b in data):
            return pa.Table.from_batches(list(data))
        if data and all(isinstance(t, pa.Table) for t in data):
            return pa.concat_tables(list(data))
        if not data:
            return None
    if hasattr(data, "to_arrow"):
        # Polars. Its own conversion targets the installed PyArrow; its Arrow stream can
        # carry types an older PyArrow cannot import (string views, format `vu`).
        return data.to_arrow()
    return pa.table(data)


# Columns found only in the ground-area schemas, so input or `columns` naming any of them
# come from a ground-area scan.
_GROUND_AREA_COLUMNS = (
    "pixel_count",
    "retained_area_m2",
    "area_weighted_sum",
    "area_weighted_mean",
    "majority_area_m2",
    "class_areas_m2",
)

# Columns found only in the categorical (wide) schemas, so input or `columns` naming any of
# them come from a categorical scan (a categorical ground-area scan names ground-area
# columns too). Partitioned scans do not produce the long format.
_CATEGORICAL_COLUMNS = (
    "majority_area_m2",
    "class_areas_m2",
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


def merge_partials(
    partials: Any,
    *,
    categorical: Optional[bool] = None,
    ground_area: Optional[bool] = None,
    partial: bool = False,
    columns: Optional[Sequence[str]] = None,
    quantiles: Optional[Union[str, Sequence[Union[str, float]]]] = None,
    min_count: Optional[float] = None,
    min_mean: Optional[float] = None,
    max_mean: Optional[float] = None,
    min_majority_fraction: Optional[float] = None,
    grid: Optional[str] = None,
    nodata_policy: Optional[str] = None,
    emit_nodata_value: Optional[float] = None,
    decimals: Optional[int] = None,
) -> Any:
    """
    Merge the partial rows of every partition of a partitioned scan into final rows, or compact
    partial states when `partial=True`.

    `partials` holds the rows whose `partial_state` is set, from all partitions (every
    partial row of a cell must be included, in any order). It can be a PyArrow Table,
    RecordBatch or list of them, or anything exposing `__arrow_c_stream__` (e.g. a Polars
    DataFrame); only `resolution`, the selected grid's index column and `partial_state`
    are read. Signed 64-bit cell IDs from Spark are interpreted as unsigned bit patterns.

    `categorical`, `ground_area`, `columns`, `quantiles` and the filters (`min_count`,
    `min_mean`, `max_mean`, `min_majority_fraction`) must match the scans'. By default
    (`partial=False`), returns a PyArrow Table with the scan's output columns (without
    `partial_state`), sorted by resolution and cell ID. Requires pyarrow.

    When `partial=True`, partial states are compacted into one row per distinct
    `(resolution, <grid>_index)` with schema `(resolution: uint8, <grid>_index: uint64,
    partial_state: binary)` sorted by `(resolution, <grid>_index)` instead of finalizing
    statistics, preserving any quantile sketches and overlay coverage thresholds for a
    subsequent `merge_partials(..., partial=False)`. Cannot be combined with `columns`,
    filters (`min_count`, `min_mean`, `max_mean`, `min_majority_fraction`), `nodata_policy`,
    `emit_nodata_value`, or `decimals`.

    Pass `ground_area=True` for partitions of `ground_area=True` center scans: the merged
    rows then hold `pixel_count`, `retained_area_m2`, `area_weighted_sum` and
    `area_weighted_mean`, and a merge fails if a merged cell's statistics overflow. With
    `categorical=True` as well, they hold the categorical ground-area columns.
    `categorical` and `ground_area` are each `True`, `False` or `None` (the default). A
    flag left `None` is recognised from the input's (or `columns`') scan columns, or else
    read from the partial states' headers, so key-only projections merge without either. A
    flag given, `False` included, is authoritative: states of another kind are refused.

    With Spark, for example::

        rows = cells.filter("partial_state IS NOT NULL")
        merged = rows.repartition("h3_index").mapInArrow(
            lambda batches: merge_partials(list(batches)).to_batches(), schema
        )
    """
    import pyarrow as pa  # type: ignore

    if not isinstance(partial, bool):
        raise TypeError(f"partial must be a bool, got {type(partial).__name__}")
    lib = _get_lib()
    if not hasattr(lib, "dggs_stream_py_merge_partials"):
        raise RuntimeError("merge_partials requires a newer dggs_stream native library")
    grid = _normalize_grid(grid)
    index_col = f"{grid}_index"
    keys = {"resolution": pa.uint8(), index_col: pa.uint64(), PARTIAL_STATE_COLUMN: pa.binary()}
    # Native batches already in merge layout can cross the stream directly.
    streaming = isinstance(partials, pa.RecordBatchReader) and partials.schema.equals(pa.schema(keys))
    tables = None
    if not streaming:
        if (
            isinstance(partials, (list, tuple))
            and partials
            and all(isinstance(item, (pa.Table, pa.RecordBatch)) for item in partials)
        ):
            tables = [
                pa.Table.from_batches([item]) if isinstance(item, pa.RecordBatch) else item
                for item in partials
            ]
        else:
            single = _as_pyarrow_table(partials)
            tables = [
                pa.table({name: pa.array([], type=t) for name, t in keys.items()})
                if single is None
                else single
            ]
    # A kind not given is recognised from the scan's columns (the input's, and those asked
    # for), and otherwise read from the partial states' headers by the native merge, which
    # cannot when there are no partial rows.
    names = set(columns or ())
    if tables is not None:
        for tbl in tables:
            names.update(tbl.column_names)
    if categorical is None and names.intersection(_CATEGORICAL_COLUMNS):
        categorical = True
    if ground_area is None and names.intersection(_GROUND_AREA_COLUMNS):
        ground_area = True
    options = _encode_scan_options(
        dict(
            grid=grid,
            ground_area=ground_area,
            # `categorical=True` travels as the C argument (as with older libraries); only
            # an explicit `False` needs the options.
            categorical=False if categorical is False else None,
            partial=True if partial else None,
            quantiles=quantiles,
            min_count=min_count,
            min_mean=min_mean,
            max_mean=max_mean,
            min_majority_fraction=min_majority_fraction,
            nodata_policy=nodata_policy,
            emit_nodata_value=emit_nodata_value,
            decimals=decimals,
        )
    )
    if options is not None and not hasattr(lib, "dggs_stream_py_merge_partials_v2"):
        raise RuntimeError(
            "grid, ground_area, partial, quantiles and filters in merge_partials require a newer "
            "dggs_stream native library"
        )
    if streaming:
        narrow = partials
    else:
        assert tables is not None
        narrowed_parts = []
        for tbl in tables:
            missing = [name for name in keys if name not in tbl.column_names]
            if missing:
                raise ValueError(f"partial rows need the columns {list(keys)}; missing {missing}")
            state = tbl.column(PARTIAL_STATE_COLUMN)
            if state.null_count:
                raise ValueError(
                    f"{state.null_count} rows have no {PARTIAL_STATE_COLUMN}: pass only partial rows "
                    "(rows without a state are already final)"
                )
            arrays = {}
            for name, data_type in keys.items():
                column = tbl.column(name)
                signed_cell = name == index_col and column.type == pa.int64()
                arrays[name] = column.cast(data_type, safe=not signed_cell)
            narrowed_parts.append(pa.table(arrays))
        narrow = (
            narrowed_parts[0]
            if len(narrowed_parts) == 1
            else pa.concat_tables(narrowed_parts)
        ).combine_chunks()
    capsule = narrow.__arrow_c_stream__()
    stream = _capsule_object_pointer(capsule, b"arrow_array_stream")
    err = ctypes.c_void_p(0)
    if hasattr(lib, "dggs_stream_py_merge_partials_v2"):
        out = lib.dggs_stream_py_merge_partials_v2(
            stream,
            1 if categorical else 0,
            _encode_columns(columns),
            options,
            ctypes.byref(err),
        )
    else:
        out = lib.dggs_stream_py_merge_partials(
            stream,
            1 if categorical else 0,
            _encode_columns(columns),
            ctypes.byref(err),
        )
    del capsule  # the native side moved the stream out; releasing the capsule is a no-op
    _raise_if_err(err)
    if not out:
        raise RuntimeError("Failed to merge partial cells")
    return pa.table(_OwnedArrowStream(out))
