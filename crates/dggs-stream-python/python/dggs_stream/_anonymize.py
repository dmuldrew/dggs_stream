"""Adaptive-resolution k-anonymity rollups over DGGS cells."""

from __future__ import annotations

import ctypes
import json
import operator
import warnings
from typing import Any, Optional, Sequence, Union

from ._arrow import _OwnedArrowStream
from ._native import _capsule_object_pointer, _get_lib, _raise_if_err
from ._options import (
    _encode_quantiles,
    _normalize_grid,
    _require_resolution,
    _validate_batch_size,
)
from ._partitions import PARTIAL_STATE_COLUMN
from ._points import _as_batch_reader

ENTITY_STATE_COLUMN = "entity_state"
_PUBLIC_METADATA_KEYS = ("k_anonymity", "min_resolution", "rollup_mode")
# Grids whose children cross their parent's boundary.
_CROSSING_CHILDREN = ("h3", "a5")


def _int_opt(name: str, value: Any, *, minimum: int = 1) -> int:
    if isinstance(value, bool):
        raise ValueError(f"{name} must be an integer, got {value!r}")
    try:
        n = operator.index(value)
    except TypeError as e:
        raise ValueError(f"{name} must be an integer, got {value!r}") from e
    if n < minimum:
        raise ValueError(f"{name} must be at least {minimum}, got {n}")
    return n


def rollup_k_anonymous(
    data: Any,
    *,
    k: int,
    min_resolution: Optional[int] = None,
    resolution: Optional[int] = None,
    grid: Optional[str] = None,
    lon: str = "lon",
    lat: str = "lat",
    entity: str = "entity",
    value: Optional[str] = None,
    weight: Optional[str] = None,
    kind: Optional[str] = None,
    quantiles: Optional[Union[str, Sequence[Union[str, float]]]] = None,
    mode: str = "collapse",
    partial: bool = False,
    aggregation_budget_mb: Optional[int] = None,
    batch_size: int = 8192,
    return_stats: bool = False,
) -> Any:
    """
    Roll sparse DGGS cells up to coarser parents until every emitted cell has at least `k`
    distinct entities, down to `min_resolution`, or produce mergeable entity-tracked partial
    states when `partial=True`.

    `data` accepts any of three input shapes:

    1. **Raw points** (`lon`, `lat`, `entity`, plus optional `value` and `weight`): requires
       `resolution`, indexes each point on `grid`, and runs the k-anonymity rollup.
    2. **Pre-indexed cells** (`<grid>_index`, `entity`, plus optional `resolution`, `value`,
       and `weight`): accumulates rows per cell and runs the rollup.
    3. **Entity-tracked partial states** (`resolution`, `<grid>_index`, `partial_state`,
       `entity_state`, emitted by a prior `rollup_k_anonymous(..., partial=True)` call):
       merges and rolls them up across batches, workers, or tumbling windows.

    `data` may be a PyArrow Table, RecordBatch or list of them, a RecordBatchReader, a
    Polars DataFrame, anything exposing `__arrow_c_stream__`, or Parquet path(s).

    - `k`: minimum distinct entities required per emitted cell (`>= 1`). When `partial=True`,
      sets the saturation cap stored in `entity_state` (`limit >= final_k`).
    - `min_resolution`: coarsest resolution to merge up to (required unless `partial=True`).
    - `mode`: `"collapse"` (default, also accepted as `"disjoint"`) collapses all siblings
      into their parent whenever any non-empty child has `< k` distinct entities;
      `"preserve_dense"` keeps dense (`>= k`) children at fine resolution while rolling up
      sparse-only parents and suppressing isolated sparse siblings next to dense ones. In
      both modes every output cell has at least `k` distinct entities and no output cell is
      another's ancestor. The polygons are disjoint on `s2` and `healpix`; on `h3` and `a5`,
      whose children cross their parent's boundary, cells kept at different resolutions can
      overlap geometrically. No point is counted twice, but it matters for maps and
      area sums, so a `UserWarning` says so when the result mixes resolutions there.
    - `kind`: `"continuous"` (default for raw/pre-indexed) or `"categorical"` (inferred from
      `partial_state` headers when merging partial inputs).
    - Use consistent integer or string entity IDs across workers. DGGE v2 partials
      record this distinction. Regenerate older partials from their source rows.
    - `aggregation_budget_mb` (default 64 MiB) limits estimated live input cell state
      and serialized partial row size. Input buffers, temporary rollup storage and
      output tables require additional memory. Exceeding the estimate raises an error.
    - `return_stats`: when `True`, return `(table, stats)` where `stats` is a dict of
      operator-facing counters (`input_cells`, `output_cells`, `rolled_up_cells`,
      `suppressed_cells`, `suppressed_points`, `skipped_points`, plus the policy keys).

    Returns a PyArrow Table sorted by `(resolution, <grid>_index)` (or `(table, stats)` when
    `return_stats=True`). `table.schema.metadata` records only the non-sensitive release
    policy (`k_anonymity`, `min_resolution`, `rollup_mode`) — suppressed and skipped counts
    are withheld from schema metadata by default so a published table cannot reveal a single
    withheld cell's exact contribution count. Requires pyarrow.
    """
    import pyarrow as pa  # type: ignore
    import pyarrow.compute  # type: ignore # noqa: F401

    lib = _get_lib()
    if not hasattr(lib, "dggs_stream_py_rollup_k_anonymous"):
        raise RuntimeError(
            "rollup_k_anonymous requires a newer dggs_stream native library"
        )

    if not isinstance(partial, bool):
        raise TypeError(f"partial must be a bool, got {type(partial).__name__}")
    if not isinstance(return_stats, bool):
        raise TypeError(
            f"return_stats must be a bool, got {type(return_stats).__name__}"
        )
    grid = _normalize_grid(grid)
    k = _int_opt("k", k, minimum=1)
    batch_size = _validate_batch_size(batch_size)
    if partial:
        if min_resolution is not None:
            raise ValueError(
                "min_resolution cannot be combined with partial=True; roll up on the final call"
            )
    else:
        if min_resolution is None:
            raise ValueError("min_resolution is required unless partial=True")
        min_resolution = _require_resolution(min_resolution, grid)
    if resolution is not None:
        resolution = _require_resolution(resolution, grid)
        if min_resolution is not None and resolution < min_resolution:
            raise ValueError(
                f"resolution ({resolution}) must be >= min_resolution ({min_resolution})"
            )
    if kind is not None and kind not in ("continuous", "categorical"):
        raise ValueError(f"kind must be 'continuous' or 'categorical', got {kind!r}")
    if mode not in ("collapse", "disjoint", "preserve_dense"):
        raise ValueError(
            f"mode must be 'collapse' or 'preserve_dense', got {mode!r}"
        )
    if quantiles is not None and kind == "categorical":
        raise ValueError("quantiles apply to continuous rollups only")

    source = _as_batch_reader(data, batch_size)
    idx_col = f"{grid}_index"
    if source is None:
        # Empty list input: synthesize an empty raw or pre-indexed table under the
        # configured column names, with the selected value and weight columns.
        empty_fields = (
            [
                (idx_col, pa.uint64()),
                (entity, pa.utf8()),
            ]
            if resolution is None
            else [
                (lon, pa.float64()),
                (lat, pa.float64()),
                (entity, pa.utf8()),
            ]
        )
        if value is not None:
            empty_fields.append(
                (value, pa.int64() if kind == "categorical" else pa.float64())
            )
        if weight is not None:
            empty_fields.append((weight, pa.float64()))
        source = pa.table(
            {name: pa.array([], type=ty) for name, ty in empty_fields}
        ).to_reader()

    in_names = set(source.schema.names)
    has_partial = PARTIAL_STATE_COLUMN in in_names or ENTITY_STATE_COLUMN in in_names

    mappings: list[tuple[str, str, Any]] = []
    if has_partial:
        missing = [
            col
            for col in ("resolution", idx_col, PARTIAL_STATE_COLUMN, ENTITY_STATE_COLUMN)
            if col not in in_names
        ]
        if missing:
            raise ValueError(
                f"partial rollup input is missing column(s) {missing}; "
                f"columns: {source.schema.names}"
            )
        res_t = source.schema.field("resolution").type
        if not pa.types.is_integer(res_t):
            raise ValueError(f"resolution column must be an integer, got {res_t}")
        idx_t = source.schema.field(idx_col).type
        if not pa.types.is_integer(idx_t):
            raise ValueError(f"{idx_col} column must be an integer, got {idx_t}")
        mappings = [
            ("resolution", "resolution", pa.uint8()),
            (idx_col, idx_col, pa.int64() if pa.types.is_int64(idx_t) else pa.uint64()),
            (PARTIAL_STATE_COLUMN, PARTIAL_STATE_COLUMN, pa.binary()),
            (ENTITY_STATE_COLUMN, ENTITY_STATE_COLUMN, pa.binary()),
        ]
    elif idx_col in in_names:
        if entity not in in_names:
            raise ValueError(
                f"rollup input has no entity column {entity!r}; columns: {source.schema.names}"
            )
        idx_t = source.schema.field(idx_col).type
        if not pa.types.is_integer(idx_t):
            raise ValueError(f"{idx_col} column must be an integer, got {idx_t}")
        mappings.append(
            (idx_col, idx_col, pa.int64() if pa.types.is_int64(idx_t) else pa.uint64())
        )
        if "resolution" in in_names:
            if not pa.types.is_integer(source.schema.field("resolution").type):
                raise ValueError("resolution column must be an integer")
            mappings.append(("resolution", "resolution", pa.uint8()))
    elif lon in in_names and lat in in_names:
        if resolution is None:
            raise ValueError(
                "resolution is required when aggregating raw (lon, lat) point inputs"
            )
        if entity not in in_names:
            raise ValueError(
                f"rollup input has no entity column {entity!r}; columns: {source.schema.names}"
            )
        mappings.extend(
            [
                (lon, "lon", pa.float64()),
                (lat, "lat", pa.float64()),
            ]
        )
    else:
        raise ValueError(
            f"rollup_k_anonymous needs ('{PARTIAL_STATE_COLUMN}', '{ENTITY_STATE_COLUMN}', "
            f"'{idx_col}', 'resolution'), ('{idx_col}', {entity!r}), or ({lon!r}, {lat!r}, "
            f"{entity!r}); columns: {source.schema.names}"
        )

    if not has_partial:
        ent_t = source.schema.field(entity).type
        if pa.types.is_dictionary(ent_t):
            # The cast below decodes dictionary-encoded IDs to their values.
            ent_t = ent_t.value_type
        if pa.types.is_signed_integer(ent_t):
            ent_cast = pa.int64()
        elif pa.types.is_unsigned_integer(ent_t):
            ent_cast = pa.uint64()
        elif (
            pa.types.is_string(ent_t)
            or pa.types.is_large_string(ent_t)
            or (hasattr(pa.types, "is_string_view") and pa.types.is_string_view(ent_t))
        ):
            ent_cast = pa.utf8()
        else:
            raise ValueError(
                f"entity column {entity!r} must be an integer or string type, got {ent_t}"
            )
        mappings.append((entity, "entity", ent_cast))

        if value is not None:
            if value not in in_names:
                raise ValueError(
                    f"rollup input has no value column {value!r}; columns: {source.schema.names}"
                )
            val_t = source.schema.field(value).type
            val_cast = (
                pa.int64()
                if kind == "categorical" and pa.types.is_integer(val_t)
                else pa.float64()
            )
            mappings.append((value, "value", val_cast))
        elif kind == "categorical":
            raise ValueError("kind='categorical' needs a value column of class codes")

        if weight is not None:
            if weight not in in_names:
                raise ValueError(
                    f"rollup input has no weight column {weight!r}; columns: {source.schema.names}"
                )
            mappings.append((weight, "weight", pa.float64()))

    out_schema = pa.schema([(dst, ty) for _, dst, ty in mappings])

    def narrowed() -> Any:
        for batch in source:
            yield pa.RecordBatch.from_arrays(
                [batch.column(src).cast(ty) for src, _, ty in mappings],
                schema=out_schema,
            )

    reader = pa.RecordBatchReader.from_batches(out_schema, narrowed())

    options: dict[str, Any] = {
        "grid": grid,
        "k": int(k),
        "mode": mode,
        "partial": partial,
        "batch_size": int(batch_size),
    }
    if min_resolution is not None:
        options["min_resolution"] = int(min_resolution)
    if resolution is not None:
        options["resolution"] = int(resolution)
    if kind is not None:
        options["kind"] = kind
    if quantiles is not None:
        options["quantiles"] = _encode_quantiles(quantiles)
    if aggregation_budget_mb is not None:
        options["aggregation_budget_mb"] = _int_opt(
            "aggregation_budget_mb", aggregation_budget_mb, minimum=1
        )

    capsule = reader.__arrow_c_stream__()
    stream = _capsule_object_pointer(capsule, b"arrow_array_stream")
    stats_ptr = ctypes.c_void_p(0)
    err = ctypes.c_void_p(0)
    out = lib.dggs_stream_py_rollup_k_anonymous(
        stream,
        json.dumps(options).encode("utf-8"),
        ctypes.byref(stats_ptr),
        ctypes.byref(err),
    )
    del capsule  # the native side moved the stream out; releasing the capsule is a no-op
    try:
        _raise_if_err(err)
        if not out:
            raise RuntimeError("rollup_k_anonymous failed")
        table = pa.table(_OwnedArrowStream(out))
        stats = (
            json.loads(ctypes.string_at(stats_ptr.value).decode("utf-8"))
            if stats_ptr.value
            else {}
        )
        if stats:
            meta = dict(table.schema.metadata or {})
            for key in _PUBLIC_METADATA_KEYS:
                val = stats.get(key)
                if val is not None:
                    meta[key.encode("utf-8")] = str(val).encode("utf-8")
            table = table.replace_schema_metadata(meta)
        if not partial and grid in _CROSSING_CHILDREN:
            levels = pa.compute.unique(table.column("resolution")).to_pylist()
            if len(levels) > 1:
                warnings.warn(
                    f"the {grid} cells returned have resolutions {sorted(levels)}, and cells of "
                    "different resolutions can overlap on this grid: no point is "
                    "counted twice, but do not add up cell areas or read the map as a "
                    "partition (grid='s2' or 'healpix' gives disjoint cells)",
                    stacklevel=2,
                )
        return (table, stats) if return_stats else table
    finally:
        if stats_ptr.value:
            lib.dggs_stream_py_free_string(stats_ptr)
