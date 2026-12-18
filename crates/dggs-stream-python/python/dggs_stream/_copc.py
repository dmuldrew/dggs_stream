"""Inspect and stream COPC 1.0, LAZ, and LAS point clouds onto DGGS cells."""

from __future__ import annotations

import ctypes
import json
import math
import numbers
import threading
from typing import Any, Iterator, Optional, Sequence, Union

from . import _native
from ._arrow import _OwnedArrowStream
from ._native import _get_lib, _raise_if_err
from ._options import _encode_bbox, _normalize_grid


def _decode_and_free_json(lib: Any, ptr: Any) -> dict[str, Any]:
    raw = ctypes.string_at(ptr).decode("utf-8", errors="replace")
    lib.dggs_stream_py_free_string(ptr)
    return json.loads(raw)


def copc_info(path: str, *, crs: Optional[str] = None) -> dict[str, Any]:
    """Read header, octree hierarchy, and CRS metadata from a COPC/LAZ/LAS file or URL.

    Only reads headers, VLRs/EVLRs, and COPC hierarchy pages without fetching point chunks.
    """
    lib = _get_lib()
    if not hasattr(lib, "dggs_stream_py_copc_info"):
        raise RuntimeError("copc_info requires a newer dggs_stream native library")
    err = ctypes.c_void_p(0)
    crs_bytes = None if crs is None else str(crs).encode("utf-8")
    ptr = lib.dggs_stream_py_copc_info(str(path).encode("utf-8"), crs_bytes, ctypes.byref(err))
    _raise_if_err(err)
    if not ptr:
        raise RuntimeError("copc_info failed")
    return _decode_and_free_json(lib, ptr)


class CopcCellsReader:
    """Streaming cell reader returned by `scan_copc(..., stream=True)`.

    Reads COPC octree nodes lazily one completed batch at a time; when the source is a COPC
    file with certified CRS bounds, completed cells leave memory north-to-south as scanning
    progresses (`evicting=True`).

    Supports iteration for `pyarrow.RecordBatch`es, `read_next_batch()`, `read_all()`,
    `__arrow_c_stream__()` (Polars, DuckDB, PyArrow), and context-manager cleanup.
    """

    def __init__(self) -> None:
        raise TypeError("CopcCellsReader is returned by scan_copc(..., stream=True)")

    @classmethod
    def _open(cls, lib: Any, path: str, options: dict[str, Any]) -> "CopcCellsReader":
        import pyarrow as pa  # type: ignore

        self = cls.__new__(cls)
        self._lib = lib
        self._handle = None
        # ctypes releases the GIL during native calls: serialize every native operation
        # on this reader so `close` cannot free it under an in-flight `next`/`stats`.
        self._lock = threading.RLock()
        self._final_stats: dict[str, Any] = {}
        err = ctypes.c_void_p(0)
        handle = lib.dggs_stream_py_copc_open(
            str(path).encode("utf-8"),
            json.dumps(options).encode("utf-8"),
            ctypes.byref(err),
        )
        _raise_if_err(err)
        if not handle:
            raise RuntimeError("scan_copc failed")
        self._handle = handle
        try:
            err = ctypes.c_void_p(0)
            empty = lib.dggs_stream_py_copc_schema(handle, ctypes.byref(err))
            _raise_if_err(err)
            self._schema = pa.table(_OwnedArrowStream(empty)).schema
        except Exception:
            self.close()
            raise
        return self

    @property
    def schema(self) -> Any:
        """The `pyarrow.Schema` of batches yielded by this scan."""
        return self._schema

    def _read_stats_from(self, handle: Any) -> dict[str, Any]:
        err = ctypes.c_void_p(0)
        ptr = self._lib.dggs_stream_py_copc_stats(handle, ctypes.byref(err))
        if err.value or not ptr:
            if err.value:
                self._lib.dggs_stream_py_free_string(err.value)
            return dict(self._final_stats)
        return _decode_and_free_json(self._lib, ptr)

    @property
    def stats(self) -> dict[str, Any]:
        """Telemetry snapshot (`nodes_planned`, `nodes_read`, `points_decoded`,
        `points_used`, `peak_cells`, `spill_runs`, `bytes_read`, `range_requests`, `evicting`).
        """
        with self._lock:
            if self._handle:
                return self._read_stats_from(self._handle)
            return dict(self._final_stats)

    @property
    def nodes_planned(self) -> int:
        return int(self.stats.get("nodes_planned", 0))

    @property
    def nodes_read(self) -> int:
        return int(self.stats.get("nodes_read", 0))

    @property
    def points_decoded(self) -> int:
        return int(self.stats.get("points_decoded", 0))

    @property
    def points_used(self) -> int:
        return int(self.stats.get("points_used", 0))

    @property
    def peak_cells(self) -> int:
        return int(self.stats.get("peak_cells", 0))

    @property
    def spill_runs(self) -> int:
        return int(self.stats.get("spill_runs", 0))

    @property
    def bytes_read(self) -> int:
        return int(self.stats.get("bytes_read", 0))

    @property
    def range_requests(self) -> int:
        return int(self.stats.get("range_requests", 0))

    @property
    def evicting(self) -> bool:
        return bool(self.stats.get("evicting", False))

    def read_next_batch(self) -> Any:
        """Return the next `pyarrow.RecordBatch`; raises `StopIteration` at EOF."""
        import pyarrow as pa  # type: ignore

        with self._lock:
            if not self._handle:
                raise StopIteration
            err = ctypes.c_void_p(0)
            ptr = self._lib.dggs_stream_py_copc_next(self._handle, ctypes.byref(err))
            if err.value or not ptr:
                self.close()
                _raise_if_err(err)
                raise StopIteration
        batches = pa.table(_OwnedArrowStream(ptr)).to_batches()
        return batches[0] if batches else pa.RecordBatch.from_pylist([], schema=self._schema)

    def __iter__(self) -> Iterator[Any]:
        while True:
            try:
                yield self.read_next_batch()
            except StopIteration:
                return

    def read_all(self) -> Any:
        """Consume remaining batches into one `pyarrow.Table` with scan telemetry in
        `schema.metadata`."""
        import pyarrow as pa  # type: ignore

        # Final telemetry is available after consuming the stream. Apply it
        # at construction because replace_schema_metadata loses zero-column rows.
        batches = list(self)
        metadata = dict(self._schema.metadata or {})
        for k, v in self.stats.items():
            metadata[str(k).encode("utf-8")] = str(v).encode("utf-8")
        return pa.Table.from_batches(batches, schema=self._schema.with_metadata(metadata))

    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any:
        import pyarrow as pa  # type: ignore

        reader = pa.RecordBatchReader.from_batches(self._schema, iter(self))
        return reader.__arrow_c_stream__(requested_schema)

    def close(self) -> None:
        """Close the reader and release native resources while preserving final telemetry."""
        with self._lock:
            handle, self._handle = self._handle, None
            if handle:
                self._final_stats = self._read_stats_from(handle)
                self._lib.dggs_stream_py_copc_free(handle)

    def __enter__(self) -> "CopcCellsReader":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def __del__(self) -> None:
        if getattr(self, "_handle", None) and _native._LIB is not None:
            self.close()


def _check_finite_num(val: Any, name: str) -> float:
    if isinstance(val, bool) or not isinstance(val, numbers.Real) or not math.isfinite(val):
        raise ValueError(f"{name} must be a finite number, got {val!r}")
    return float(val)


def scan_copc(
    path: str,
    resolutions: Union[int, str, Sequence[int]],
    *,
    grid: Optional[str] = None,
    mode: str = "z",
    kind: Optional[str] = None,
    quantiles: Optional[Union[str, Sequence[Union[str, float]]]] = None,
    canopy_quantile: Optional[float] = None,
    classes: Optional[Sequence[int]] = None,
    exclude_classes: Optional[Sequence[int]] = None,
    ground_classes: Optional[Sequence[int]] = None,
    canopy_classes: Optional[Sequence[int]] = None,
    returns: str = "all",
    exclude_withheld: bool = True,
    exclude_synthetic: bool = False,
    exclude_overlap: bool = False,
    min_z: Optional[float] = None,
    max_z: Optional[float] = None,
    crs: Optional[str] = None,
    bbox: Optional[Any] = None,
    max_depth: Optional[int] = None,
    target_spacing: Optional[float] = None,
    min_count: Optional[float] = None,
    partial: bool = False,
    aggregation_budget_mb: Optional[int] = None,
    columns: Optional[Sequence[str]] = None,
    stream: bool = False,
) -> Any:
    """Stream a COPC 1.0 (`.copc.laz`), LAZ, or LAS point cloud onto DGGS cells.

    For COPC files in a certified CRS, octree nodes are planned north-to-south after
    `bbox` and LOD (`max_depth` / `target_spacing`) pruning, so completed cells evict from
    memory as scanning progresses (`evicting=True` in telemetry).

    `mode`:
      - `"z"` (default), `"intensity"`, `"classification"`, `"return_number"`,
        `"number_of_returns"`, `"density"`: streams into `PointAggregator`.
        `"classification"` defaults to `kind="categorical"` (class fractions/histogram).
      - `"canopy"`: single-pass ground DEM (`ground_classes`, default `[2]`) and
        canopy top/height (`canopy_top`, `canopy_height`, `point_count`,
        `first_return_count`). Optionally pass `canopy_quantile` (e.g. `0.95`).

    Returns a `pyarrow.Table` (or `CopcCellsReader` when `stream=True`). Requires pyarrow.
    """
    lib = _get_lib()
    if not hasattr(lib, "dggs_stream_py_copc_open"):
        raise RuntimeError("scan_copc requires a newer dggs_stream native library")

    grid = _normalize_grid(grid)
    if not isinstance(resolutions, (str, int)):
        resolutions = ",".join(str(int(r)) for r in resolutions)

    options: dict[str, Any] = {
        "grid": grid,
        "resolutions": str(resolutions),
        "mode": str(mode),
        "returns": str(returns),
        "exclude_withheld": bool(exclude_withheld),
        "exclude_synthetic": bool(exclude_synthetic),
        "exclude_overlap": bool(exclude_overlap),
        "partial": bool(partial),
    }
    if kind is not None:
        options["kind"] = str(kind)
    if quantiles is not None:
        options["quantiles"] = (
            [str(q) for q in quantiles]
            if not isinstance(quantiles, str)
            else quantiles
        )
    if canopy_quantile is not None:
        options["canopy_quantile"] = _check_finite_num(canopy_quantile, "canopy_quantile")
    if classes is not None:
        options["classes"] = [int(c) for c in classes]
    if exclude_classes is not None:
        options["exclude_classes"] = [int(c) for c in exclude_classes]
    if ground_classes is not None:
        options["ground_classes"] = [int(c) for c in ground_classes]
    if canopy_classes is not None:
        options["canopy_classes"] = [int(c) for c in canopy_classes]
    if min_z is not None:
        options["min_z"] = _check_finite_num(min_z, "min_z")
    if max_z is not None:
        options["max_z"] = _check_finite_num(max_z, "max_z")
    if crs is not None:
        options["crs"] = str(crs)
    if bbox is not None:
        encoded = _encode_bbox(bbox)
        options["bbox"] = [float(x) for x in encoded.split(",")]
    if max_depth is not None:
        if isinstance(max_depth, bool) or not isinstance(max_depth, numbers.Integral):
            raise ValueError(f"max_depth must be an integer, got {max_depth!r}")
        options["max_depth"] = int(max_depth)
    if target_spacing is not None:
        options["target_spacing"] = _check_finite_num(target_spacing, "target_spacing")
    if min_count is not None:
        options["min_count"] = _check_finite_num(min_count, "min_count")
    if aggregation_budget_mb is not None:
        if (
            isinstance(aggregation_budget_mb, bool)
            or not isinstance(aggregation_budget_mb, numbers.Integral)
            or int(aggregation_budget_mb) <= 0
        ):
            raise ValueError(
                f"aggregation_budget_mb must be a positive integer, got {aggregation_budget_mb!r}"
            )
        options["aggregation_budget_mb"] = int(aggregation_budget_mb)
    if columns is not None:
        options["columns"] = [str(c) for c in columns]

    reader = CopcCellsReader._open(lib, path, options)
    if stream:
        return reader
    with reader:
        return reader.read_all()
