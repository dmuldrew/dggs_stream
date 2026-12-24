"""Pure-Rust streaming Zarr v2/v3 & Kerchunk climate cube aggregation onto DGGS cells."""

from __future__ import annotations

import ctypes
import json
import numbers
import os
from pathlib import Path
from typing import (
    Any,
    Callable,
    Dict,
    Iterator,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    Union,
)

from ._arrow import _OwnedArrowStream
from ._native import _get_lib, _raise_if_err
from ._options import _normalize_grid, _validate_batch_size


def _require_zarr_lib() -> Any:
    lib = _get_lib()
    if not hasattr(lib, "dggs_stream_py_zarr_open"):
        raise RuntimeError(
            "Loaded native library does not export dggs_stream_py_zarr_*; rebuild dggs-stream-python"
        )
    return lib


def _encode_res(resolutions: Union[int, str, Sequence[int]]) -> Union[str, Sequence[int]]:
    if isinstance(resolutions, numbers.Integral) and not isinstance(resolutions, bool):
        return int(resolutions)
    if isinstance(resolutions, str):
        return resolutions
    return [int(r) for r in resolutions]


class ZarrCellsReader:
    """Streaming batch reader returned by `scan_zarr(..., stream=True)`.

    Iterates `pyarrow.RecordBatch`es, implements `__arrow_c_stream__`, and tracks
    `chunks_read`, `time_steps`, `traversal`, `transfer`, and `resolutions`.
    """

    def __init__(self) -> None:
        raise TypeError("ZarrCellsReader is returned by scan_zarr(..., stream=True)")

    @classmethod
    def _open(cls, lib: Any, path: str, options: dict) -> "ZarrCellsReader":
        import pyarrow as pa  # type: ignore

        self = cls.__new__(cls)
        self._lib = lib
        self._handle = None
        self._stats: Dict[str, Any] = {
            "chunks_read": 0,
            "time_steps": 0,
            "traversal_used": "time_major",
            "resolved_transfer": "Auto",
            "is_utc_timestamp": False,
            "resolutions": [],
        }
        err = ctypes.c_void_p(0)
        handle = lib.dggs_stream_py_zarr_open(
            path.encode("utf-8"), json.dumps(options).encode("utf-8"), ctypes.byref(err)
        )
        _raise_if_err(err)
        if not handle:
            raise RuntimeError("scan_zarr failed to open store")
        self._handle = handle
        try:
            self._refresh_stats()
            err = ctypes.c_void_p(0)
            empty = lib.dggs_stream_py_zarr_schema(handle, ctypes.byref(err))
            _raise_if_err(err)
            self._schema = self._convert(pa.table(_OwnedArrowStream(empty))).schema
        except Exception:
            self.close()
            raise
        return self

    def _refresh_stats(self) -> None:
        if not self._handle:
            return
        err = ctypes.c_void_p(0)
        ptr = self._lib.dggs_stream_py_zarr_stats(self._handle, ctypes.byref(err))
        _raise_if_err(err)
        if ptr:
            try:
                raw = ctypes.string_at(ptr).decode("utf-8", errors="replace")
                self._stats = json.loads(raw)
            finally:
                self._lib.dggs_stream_py_free_string(ptr)

    def _convert(self, data: Any) -> Any:
        import pyarrow as pa  # type: ignore

        if not self._stats.get("is_utc_timestamp"):
            return data
        idx = data.schema.get_field_index("time")
        if idx < 0:
            return data
        ts_type = pa.timestamp("us", tz="UTC")
        field = data.schema.field(idx).with_type(ts_type)
        return data.set_column(idx, field, data.column(idx).cast(ts_type))

    @property
    def schema(self) -> Any:
        return self._schema

    @property
    def chunks_read(self) -> int:
        self._refresh_stats()
        return int(self._stats.get("chunks_read", 0))

    @property
    def time_steps(self) -> int:
        return int(self._stats.get("time_steps", 0))

    @property
    def traversal(self) -> str:
        return str(self._stats.get("traversal_used", "time_major"))

    @property
    def transfer(self) -> str:
        return str(self._stats.get("resolved_transfer", "Auto"))

    @property
    def resolutions(self) -> list[int]:
        return [int(r) for r in self._stats.get("resolutions", [])]

    @property
    def is_utc_timestamp(self) -> bool:
        return bool(self._stats.get("is_utc_timestamp", False))

    def read_next_batch(self) -> Any:
        import pyarrow as pa  # type: ignore

        if self._handle is None:
            raise StopIteration
        err = ctypes.c_void_p(0)
        ptr = self._lib.dggs_stream_py_zarr_next(self._handle, ctypes.byref(err))
        _raise_if_err(err)
        self._refresh_stats()
        if not ptr:
            raise StopIteration
        tbl = self._convert(pa.table(_OwnedArrowStream(ptr)))
        batches = tbl.to_batches()
        if not batches:
            return pa.RecordBatch.from_pydict(
                {name: [] for name in self._schema.names}, schema=self._schema
            )
        return batches[0] if len(batches) == 1 else tbl.combine_chunks().to_batches()[0]

    def read_all(self) -> Any:
        import pyarrow as pa  # type: ignore

        batches = list(self)
        if not batches:
            return self._schema.empty_table()
        return pa.Table.from_batches(batches, schema=self._schema)

    def __iter__(self) -> Iterator[Any]:
        return self

    def __next__(self) -> Any:
        return self.read_next_batch()

    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any:
        import pyarrow as pa  # type: ignore

        if requested_schema is not None:
            raise NotImplementedError("requested_schema is not supported on ZarrCellsReader")
        return pa.RecordBatchReader.from_batches(self._schema, self).__arrow_c_stream__()

    def close(self) -> None:
        if self._handle is not None:
            self._refresh_stats()
            self._lib.dggs_stream_py_zarr_free(self._handle)
            self._handle = None

    def __del__(self) -> None:
        self.close()

    def __enter__(self) -> "ZarrCellsReader":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()


def zarr_info(
    path: Union[str, os.PathLike[str]],
    *,
    variable: Optional[str] = None,
    x_dim: Optional[str] = None,
    y_dim: Optional[str] = None,
    time_dim: Optional[str] = None,
    sel: Optional[Mapping[str, int]] = None,
    crs: Optional[str] = None,
    nodata: Optional[float] = None,
    scale_offset: bool = True,
) -> Dict[str, Any]:
    """Inspect metadata of a Zarr v2/v3 directory, HTTP/S3 store, or Kerchunk v1 JSON file."""
    lib = _require_zarr_lib()
    opts: Dict[str, Any] = {
        "variable": variable,
        "x_dim": x_dim,
        "y_dim": y_dim,
        "time_dim": time_dim,
        "sel": {str(k): int(v) for k, v in sel.items()} if sel else None,
        "crs": crs,
        "nodata": nodata,
        "scale_offset": bool(scale_offset),
    }
    clean = {k: v for k, v in opts.items() if v is not None}
    err = ctypes.c_void_p(0)
    ptr = lib.dggs_stream_py_zarr_inspect(
        os.fspath(path).encode("utf-8"), json.dumps(clean).encode("utf-8"), ctypes.byref(err)
    )
    _raise_if_err(err)
    if not ptr:
        raise RuntimeError("zarr_info returned NULL")
    try:
        raw = ctypes.string_at(ptr).decode("utf-8", errors="replace")
        return json.loads(raw)
    finally:
        lib.dggs_stream_py_free_string(ptr)


def _encode_rollup(rollup: Union[bool, str, None]) -> Optional[str]:
    if rollup is False or rollup is None:
        return None
    if rollup is True:
        return "pixels"
    return rollup


def scan_zarr(
    path: Union[str, os.PathLike[str]],
    resolutions: Union[int, str, Sequence[int]] = "auto",
    *,
    variable: Optional[str] = None,
    x_dim: Optional[str] = None,
    y_dim: Optional[str] = None,
    time_dim: Optional[str] = None,
    sel: Optional[Mapping[str, int]] = None,
    grid: str = "h3",
    kind: Optional[str] = None,
    transfer: Optional[str] = None,
    interpolation: Optional[str] = None,
    overlay_weighted: Optional[bool] = None,
    mass_preserve: Optional[bool] = None,
    ground_area: bool = False,
    crs: Optional[str] = None,
    nodata: Optional[float] = None,
    bbox: Optional[Union[str, Sequence[float]]] = None,
    scale_offset: bool = True,
    statistics: Optional[Sequence[str]] = None,
    rollup: Union[bool, str] = False,
    time_agg: Optional[str] = None,
    time_slice: Optional[Tuple[int, int]] = None,
    traversal: str = "auto",
    batch_size: int = 65_536,
    min_count: Optional[float] = None,
    min_mean: Optional[float] = None,
    max_mean: Optional[float] = None,
    nodata_policy: Optional[str] = None,
    emit_nodata_value: Optional[float] = None,
    decimals: Optional[int] = None,
    stream: bool = False,
) -> Any:
    """Aggregate a Zarr v2/v3 cube or Kerchunk v1 reference onto DGGS cells.

    For continuous time series without time aggregation or ground_area, pass
    statistics=["mean", "stddev", "p95"] to select output in that order.
    Other choices include count, sum, min, max, variance (weighted sample),
    rms, median, iqr and coverage (valid fraction of overlapping pixel area,
    requiring weighted overlay without mass preservation). Percentiles use
    streaming sketches. Omitting statistics keeps the original schema.

    With rollup=True (grid="healpix" or "s2", weighted overlay), only the finest
    resolution is overlaid and the coarser ones are merged from its cells, which is
    faster for several resolutions. It takes statistics chosen from count, sum, mean,
    min, max, rms and coverage, and no cell filters. rollup=True (or "pixels") weighs
    cells by the pixels they hold. rollup="equal_area" (healpix) weighs them equally,
    each by its fraction of valid data, so coarse means do not lean toward the poles,
    where longitude-latitude pixels shrink; it does not offer count and sum.
    """
    if isinstance(statistics, str):
        raise TypeError("statistics must be a sequence of names")
    lib = _require_zarr_lib()
    grid_name = _normalize_grid(grid)
    _validate_batch_size(batch_size)
    opts: Dict[str, Any] = {
        "variable": variable,
        "x_dim": x_dim,
        "y_dim": y_dim,
        "time_dim": time_dim,
        "sel": {str(k): int(v) for k, v in sel.items()} if sel else None,
        "grid": grid_name,
        "resolutions": _encode_res(resolutions),
        "kind": kind,
        "transfer": transfer,
        "interpolation": interpolation,
        "overlay_weighted": overlay_weighted,
        "mass_preserve": mass_preserve,
        "ground_area": bool(ground_area),
        "crs": crs,
        "nodata": nodata,
        "bbox": list(bbox) if bbox is not None and not isinstance(bbox, str) else bbox,
        "scale_offset": bool(scale_offset),
        "statistics": list(statistics) if statistics is not None else None,
        "rollup": _encode_rollup(rollup),
        "time_agg": time_agg,
        "time_slice": list(time_slice) if time_slice is not None else None,
        "traversal": traversal,
        "batch_size": int(batch_size),
        "min_count": min_count,
        "min_mean": min_mean,
        "max_mean": max_mean,
        "nodata_policy": nodata_policy,
        "emit_nodata_value": emit_nodata_value,
        "decimals": decimals,
    }
    clean = {k: v for k, v in opts.items() if v is not None}
    reader = ZarrCellsReader._open(lib, os.fspath(path), clean)
    if stream:
        return reader
    with reader:
        return reader.read_all()


def write_zarr_pyramid(
    source: Union[str, os.PathLike[str]],
    output: Union[str, os.PathLike[str]],
    max_level: int,
    *,
    min_level: int = 0,
    variables: Optional[Union[str, Sequence[str]]] = None,
    statistics: Sequence[str] = ("mean",),
    rollup: Union[bool, str] = "equal_area",
    dtype: str = "float32",
    chunks: Optional[Tuple[int, int]] = None,
    time_slice: Optional[Tuple[int, int]] = None,
    x_dim: Optional[str] = None,
    y_dim: Optional[str] = None,
    time_dim: Optional[str] = None,
    sel: Optional[Mapping[str, int]] = None,
    crs: Optional[str] = None,
    nodata: Optional[float] = None,
    bbox: Optional[Union[str, Sequence[float]]] = None,
    resume: bool = False,
    progress: Optional[Callable[[int, int], None]] = None,
) -> Dict[int, Path]:
    """Regrid variables of a Zarr cube to HEALPix and write them as a Zarr pyramid.

    `output` becomes a local directory with one Zarr v2 store per level,
    `level_<n>.zarr`, holding every variable over (time, cell) with all cells of the
    level in nested order. Open one with `xarray.open_zarr(output / "level_7.zarr")`.
    Returns the path of each level.

    The source needs a time axis. `variables` names those to write, which must share it;
    None takes the store's only one. The mean keeps the variable's name, other statistics
    are appended to it (`t2m_max`). `rollup` is that of `scan_zarr`: the default builds
    the coarser levels as area means of the finest, False overlays every level.
    `chunks` is (time steps, cells) for every level; None picks them by level.

    `progress` is called with the time steps written and in total, over all variables.
    `output` must not exist. It appears once complete: an error or interrupt before that
    leaves nothing behind.

    With `resume` it leaves `<output>.partial` instead, and the same call continues from
    there. A killed process loses the last minute at most. Other options or another source
    are refused; delete the directory to start again.
    """
    lib = _require_zarr_lib()
    if not hasattr(lib, "dggs_stream_py_zarr_pyramid_open"):
        raise RuntimeError(
            "Loaded native library does not export dggs_stream_py_zarr_pyramid_*; "
            "rebuild dggs-stream-python"
        )
    if isinstance(statistics, str):
        raise TypeError("statistics must be a sequence of names")
    if variables is None:
        names = []
    elif isinstance(variables, str):
        names = [variables]
    else:
        names = list(variables)
        if not names:
            raise ValueError("variables must not be empty")
    opts: Dict[str, Any] = {
        "x_dim": x_dim,
        "y_dim": y_dim,
        "time_dim": time_dim,
        "sel": {str(k): int(v) for k, v in sel.items()} if sel else None,
        "crs": crs,
        "nodata": nodata,
        "bbox": list(bbox) if bbox is not None and not isinstance(bbox, str) else bbox,
        "statistics": list(statistics),
        "rollup": _encode_rollup(rollup),
        "time_slice": list(time_slice) if time_slice is not None else None,
    }
    clean = {k: v for k, v in opts.items() if v is not None}
    clean["pyramid"] = {
        "min_level": int(min_level),
        "max_level": int(max_level),
        "variables": names,
        "dtype": dtype,
        "chunks": [int(n) for n in chunks] if chunks is not None else None,
        "resume": bool(resume),
    }
    err = ctypes.c_void_p(0)
    handle = lib.dggs_stream_py_zarr_pyramid_open(
        os.fspath(source).encode("utf-8"),
        os.fspath(output).encode("utf-8"),
        json.dumps(clean).encode("utf-8"),
        ctypes.byref(err),
    )
    _raise_if_err(err)
    if not handle:
        raise RuntimeError("write_zarr_pyramid failed to open the source")
    try:
        done, total, seen = ctypes.c_uint64(0), ctypes.c_uint64(0), -1
        complete = 0
        while complete == 0:
            err = ctypes.c_void_p(0)
            complete = lib.dggs_stream_py_zarr_pyramid_advance(
                handle, ctypes.byref(done), ctypes.byref(total), ctypes.byref(err)
            )
            _raise_if_err(err)
            if complete not in (0, 1):
                raise RuntimeError("write_zarr_pyramid failed")
            if progress is not None and done.value != seen:
                seen = done.value
                progress(done.value, total.value)
    finally:
        lib.dggs_stream_py_zarr_pyramid_free(handle)
    return {
        level: Path(output) / f"level_{level}.zarr"
        for level in range(int(min_level), int(max_level) + 1)
    }
