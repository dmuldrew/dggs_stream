"""Aggregate satellite swaths (Sentinel-5P, MODIS, VIIRS) onto DGGS cells."""

from __future__ import annotations

import ctypes
import json
import math
import numbers
from typing import Any, Iterator, Mapping, Optional, Sequence, Union

from . import _native
from ._arrow import _OwnedArrowStream
from ._native import _capsule_object_pointer, _get_lib, _raise_if_err
from ._options import _encode_bbox, _normalize_grid
from ._points import _as_batch_reader
from ._sorting import _parquet_paths


def _decode_and_free_json(lib: Any, ptr: Any) -> dict[str, Any]:
    raw = ctypes.string_at(ptr).decode("utf-8", errors="replace")
    lib.dggs_stream_py_free_string(ptr)
    return json.loads(raw)


def _flatten_2d(arr: Any) -> tuple[int, int, list[Any]]:
    """Return `(along_track, across_track, flat_row_major)` for a 2D array/nested sequence."""
    if hasattr(arr, "shape") and hasattr(arr, "reshape") and len(arr.shape) == 2:
        ny, nx = int(arr.shape[0]), int(arr.shape[1])
        return ny, nx, arr.reshape(ny * nx).tolist()
    rows = list(arr)
    if not rows:
        return 0, 0, []
    first = list(rows[0])
    ny, nx = len(rows), len(first)
    flat: list[Any] = []
    for r in rows:
        row_list = list(r)
        if len(row_list) != nx:
            raise ValueError(
                f"inconsistent across_track row lengths: {len(row_list)} vs {nx}"
            )
        flat.extend(row_list)
    return ny, nx, flat


def _flatten_bounds(arr: Any, ny: int, nx: int) -> tuple[list[Optional[float]], ...]:
    """Flatten `(ny, nx, 4)` corner array into four flat lists `(c0, c1, c2, c3)`."""
    if hasattr(arr, "shape") and hasattr(arr, "reshape"):
        if tuple(int(d) for d in arr.shape) != (ny, nx, 4):
            raise ValueError(f"bounds shape {arr.shape} does not match ({ny}, {nx}, 4)")
        flat4 = arr.reshape(ny * nx, 4).tolist()
        return tuple(
            [None if x is None else _opt_float(x[i]) for x in flat4] for i in range(4)
        )
    c0: list[Optional[float]] = []
    c1: list[Optional[float]] = []
    c2: list[Optional[float]] = []
    c3: list[Optional[float]] = []
    for row in arr:
        for corners in row:
            c0.append(_opt_float(corners[0]))
            c1.append(_opt_float(corners[1]))
            c2.append(_opt_float(corners[2]))
            c3.append(_opt_float(corners[3]))
    if len(c0) != ny * nx:
        raise ValueError(f"bounds length {len(c0)} does not match {ny * nx}")
    return c0, c1, c2, c3


def _opt_float(x: Any) -> Optional[float]:
    """`float(x)`, keeping masked/missing entries (`None`) as nulls."""
    return None if x is None else float(x)


def _datetime_array_to_ms(arr: Any) -> Any:
    """Convert a NumPy `datetime64` array (any unit) to epoch-millisecond ints.

    `tolist()` on `datetime64[ns]` yields bare integer nanoseconds, which would
    otherwise be read as milliseconds. `NaT` becomes `None`. Other inputs pass through.
    """
    dtype = getattr(arr, "dtype", None)
    if getattr(dtype, "kind", None) != "M":
        return arr
    import numpy as np

    ms = np.asarray(arr).astype("datetime64[ms]")
    nat = np.isnat(ms)
    mask = np.ma.getmaskarray(arr) if np.ma.isMaskedArray(arr) else None
    out = ms.astype("int64").astype(object)
    out[nat] = None
    if mask is not None:
        out[mask] = None
    return out


def _to_epoch_ms(t: Any) -> Optional[int]:
    if t is None:
        return None
    if isinstance(t, numbers.Integral) and not isinstance(t, bool):
        return int(t)
    if hasattr(t, "timestamp"):
        return int(round(t.timestamp() * 1000.0))
    raise TypeError(f"unsupported swath time value {t!r}; pass epoch ms or datetime")


def _mapping_batches(granules: Sequence[Mapping[str, Any]], size: int) -> Iterator[Any]:
    import pyarrow as pa

    for g_idx, granule in enumerate(granules):
        rows = len(granule["lon"])
        width = len(granule["lon"][0]) if rows else 0
        if (granule.get("lon_bounds") is None) != (granule.get("lat_bounds") is None):
            raise ValueError("pass both lon_bounds and lat_bounds")
        for name in (
            "lat",
            "value",
            "qa",
            "qa_flags",
            "view_zenith",
            "lon_bounds",
            "lat_bounds",
        ):
            if granule.get(name) is not None and len(granule[name]) != rows:
                raise ValueError(f"incorrect row count for {name}")
        for start in range(0, rows, size):
            end = min(rows, start + size)
            g = dict(granule)
            if g.get("time") is not None:
                g["time"] = _datetime_array_to_ms(g["time"])
            for key in (
                "lon",
                "lat",
                "value",
                "qa",
                "qa_flags",
                "view_zenith",
                "lon_bounds",
                "lat_bounds",
            ):
                if g.get(key) is not None:
                    g[key] = g[key][start:end]
            t = g.get("time")
            if (
                t is not None
                and not isinstance(t, numbers.Integral)
                and not hasattr(t, "timestamp")
            ):
                if len(t) == rows:
                    g["time"] = t[start:end]
                elif len(t) == rows * width:
                    g["time"] = list(t[start * width : end * width])
                elif len(t) == 1:
                    g["time"] = t[0]
                else:
                    raise ValueError("invalid swath time length")
            yield _mapping_block(g, g_idx, start, width, pa)


def _mapping_block(
    g: Mapping[str, Any], g_idx: int, start: int, width: int, pa: Any
) -> Any:
    ny, nx, lons = _flatten_2d(g["lon"])
    ny_la, nx_la, lats = _flatten_2d(g["lat"])
    ny_v, nx_v, vals = _flatten_2d(g["value"])
    if (ny_la, nx_la) != (ny, nx) or (ny_v, nx_v) != (ny, nx):
        raise ValueError(
            "granule 'lon', 'lat', and 'value' must have identical 2D shape"
        )
    gid = int(g.get("granule_id", g_idx))
    n = ny * nx
    scanline = [start + r for r in range(ny) for _ in range(nx)]
    pixel = [c for _ in range(ny) for c in range(nx)]

    cols: dict[str, Any] = {
        "_implicit_granule": pa.repeat(int("granule_id" not in g), n),
        "granule_id": pa.array([gid] * n, type=pa.int64()),
        "scanline": pa.array(scanline, type=pa.int64()),
        "pixel": pa.array(pixel, type=pa.int64()),
        "lon": pa.array([_opt_float(x) for x in lons], type=pa.float64()),
        "lat": pa.array([_opt_float(x) for x in lats], type=pa.float64()),
        "value": pa.array([_opt_float(x) for x in vals], type=pa.float64()),
    }
    if "lon_bounds" in g and g["lon_bounds"] is not None:
        c0, c1, c2, c3 = _flatten_bounds(g["lon_bounds"], ny, nx)
        cols["lon0"] = pa.array(c0, type=pa.float64())
        cols["lon1"] = pa.array(c1, type=pa.float64())
        cols["lon2"] = pa.array(c2, type=pa.float64())
        cols["lon3"] = pa.array(c3, type=pa.float64())
    if "lat_bounds" in g and g["lat_bounds"] is not None:
        c0, c1, c2, c3 = _flatten_bounds(g["lat_bounds"], ny, nx)
        cols["lat0"] = pa.array(c0, type=pa.float64())
        cols["lat1"] = pa.array(c1, type=pa.float64())
        cols["lat2"] = pa.array(c2, type=pa.float64())
        cols["lat3"] = pa.array(c3, type=pa.float64())
    if "qa" in g and g["qa"] is not None:
        _, _, qa_flat = _flatten_2d(g["qa"])
        cols["qa"] = pa.array([_opt_float(x) for x in qa_flat], type=pa.float64())
    if "qa_flags" in g and g["qa_flags"] is not None:
        _, _, qf_flat = _flatten_2d(g["qa_flags"])
        cols["qa_flags"] = pa.array(
            [None if x is None else int(x) for x in qf_flat], type=pa.uint64()
        )
    if "view_zenith" in g and g["view_zenith"] is not None:
        _, _, vz_flat = _flatten_2d(g["view_zenith"])
        cols["view_zenith"] = pa.array(
            [_opt_float(x) for x in vz_flat], type=pa.float64()
        )
    if "time" in g and g["time"] is not None:
        t_raw = _datetime_array_to_ms(g["time"])
        if isinstance(t_raw, numbers.Integral) or hasattr(t_raw, "timestamp"):
            t_flat = [_to_epoch_ms(t_raw)] * n
        elif hasattr(t_raw, "shape") and len(t_raw.shape) == 2:
            _, _, tl = _flatten_2d(t_raw)
            t_flat = [_to_epoch_ms(x) for x in tl]
        elif hasattr(t_raw, "shape") and len(t_raw.shape) == 1:
            tl = list(t_raw.tolist())
            t_flat = [_to_epoch_ms(t_r) for t_r in tl for _ in range(nx)]
        elif isinstance(t_raw, Sequence) and t_raw and isinstance(t_raw[0], Sequence):
            _, _, tl = _flatten_2d(t_raw)
            t_flat = [_to_epoch_ms(x) for x in tl]
        else:
            tl = list(t_raw)
            if len(tl) == 1:
                t_flat = [_to_epoch_ms(tl[0])] * n
            elif len(tl) == ny:
                t_flat = [_to_epoch_ms(t_r) for t_r in tl for _ in range(nx)]
            elif len(tl) == n:
                t_flat = [_to_epoch_ms(x) for x in tl]
            else:
                raise ValueError(f"time length {len(tl)} must be 1, {ny}, or {n}")
        cols["time"] = pa.array(t_flat, type=pa.int64())

    if nx != width:
        raise ValueError("inconsistent swath width")
    return pa.RecordBatch.from_pydict(cols)


def _input_reader(swath: Any, size: int) -> Any:
    import pyarrow as pa

    if size <= 0:
        raise ValueError("block_scanlines must be positive")
    required = ("scanline", "pixel", "lon", "lat", "value")
    bounds = [f"{axis}{i}" for axis in ("lon", "lat") for i in range(4)]
    types = {k: pa.int64() for k in ("granule_id", "scanline", "pixel", "time")}
    types["_implicit_granule"] = pa.int64()
    types["qa_flags"] = pa.uint64()
    types.update(
        {k: pa.float64() for k in ("lon", "lat", "value", "qa", "view_zenith", *bounds)}
    )
    schema = pa.schema(types)

    def sources() -> Iterator[Any]:
        paths = _parquet_paths(swath)
        if paths is not None:
            if not paths:
                raise ValueError("no Parquet files to read")
            for path in paths:
                yield _as_batch_reader(path, 65536)
        elif isinstance(swath, Mapping):
            yield _mapping_batches([swath], size)
        elif isinstance(swath, Sequence) and swath and isinstance(swath[0], Mapping):
            yield _mapping_batches(swath, size)
        else:
            reader = _as_batch_reader(swath, 65536)
            if reader is not None:
                yield reader

    def batches() -> Iterator[Any]:
        for file_id, reader in enumerate(sources()):
            for batch in reader:
                names = set(batch.schema.names)
                missing = set(required) - names
                if missing:
                    raise ValueError(
                        f"missing required swath columns {sorted(missing)}"
                    )
                if names.intersection(bounds) and not names.issuperset(bounds):
                    raise ValueError("incomplete swath corner columns")
                arrays = []
                for name, dtype in types.items():
                    if name in names:
                        col = batch.column(name)
                        if name == "time" and pa.types.is_timestamp(col.type):
                            col = col.cast(
                                pa.timestamp("ms", tz=col.type.tz), safe=False
                            )
                        arrays.append(col.cast(dtype))
                    elif name == "_implicit_granule":
                        arrays.append(
                            pa.repeat(int("granule_id" not in names), batch.num_rows)
                        )
                    elif name == "granule_id":
                        arrays.append(
                            pa.repeat(pa.scalar(file_id, type=dtype), batch.num_rows)
                        )
                    else:
                        arrays.append(pa.nulls(batch.num_rows, type=dtype))
                yield pa.RecordBatch.from_arrays(arrays, schema=schema)

    return pa.RecordBatchReader.from_batches(schema, batches())


class SwathCellsReader:
    """Streaming cell reader returned by `swath_to_cells(..., stream=True)`.

    Evicts finished cells incrementally by scanline block (`evicting=True`,
    `eviction_key='scanline'`), handling polar-turning orbits and multi-orbit composites.
    """

    def __init__(self) -> None:
        raise TypeError(
            "SwathCellsReader is returned by swath_to_cells(..., stream=True)"
        )

    @classmethod
    def _open(
        cls, lib: Any, reader: Any, options: dict[str, Any]
    ) -> "SwathCellsReader":
        import pyarrow as pa  # type: ignore

        self = cls.__new__(cls)
        self._lib = lib
        self._handle = None
        self._final_stats: dict[str, Any] = {}
        self._binned = options.get("composite", "none") != "none"

        capsule = reader.__arrow_c_stream__()
        stream_ptr = _capsule_object_pointer(capsule, b"arrow_array_stream")
        err = ctypes.c_void_p(0)
        handle = lib.dggs_stream_py_swath_open(
            stream_ptr,
            json.dumps(options).encode("utf-8"),
            ctypes.byref(err),
        )
        del capsule
        _raise_if_err(err)
        if not handle:
            raise RuntimeError("swath_to_cells failed")
        self._handle = handle
        try:
            err = ctypes.c_void_p(0)
            empty = lib.dggs_stream_py_swath_schema(handle, ctypes.byref(err))
            _raise_if_err(err)
            self._schema = self._convert(pa.table(_OwnedArrowStream(empty))).schema
        except Exception:
            self.close()
            raise
        return self

    def _convert(self, data: Any) -> Any:
        import pyarrow as pa  # type: ignore

        if not self._binned:
            return data
        utc_ms = pa.timestamp("ms", tz="UTC")
        for col in ("time_bin_start", "time_bin_end"):
            idx = data.schema.get_field_index(col)
            if idx >= 0:
                field = data.schema.field(idx).with_type(utc_ms)
                data = data.set_column(idx, field, data.column(idx).cast(utc_ms))
        return data

    @property
    def schema(self) -> Any:
        return self._schema

    def _read_stats_from(self, handle: Any) -> dict[str, Any]:
        err = ctypes.c_void_p(0)
        ptr = self._lib.dggs_stream_py_swath_stats(handle, ctypes.byref(err))
        if err.value or not ptr:
            if err.value:
                self._lib.dggs_stream_py_free_string(err.value)
            return dict(self._final_stats)
        return _decode_and_free_json(self._lib, ptr)

    @property
    def stats(self) -> dict[str, Any]:
        return (
            self._read_stats_from(self._handle)
            if self._handle
            else dict(self._final_stats)
        )

    @property
    def peak_cells(self) -> int:
        return int(self.stats.get("peak_cells", 0))

    @property
    def pixels_qa_filtered(self) -> int:
        return int(self.stats.get("pixels_qa_filtered", 0))

    @property
    def evicting(self) -> bool:
        return bool(self.stats.get("evicting", False))

    def read_next_batch(self) -> Any:
        import pyarrow as pa  # type: ignore

        if not self._handle:
            raise StopIteration
        err = ctypes.c_void_p(0)
        ptr = self._lib.dggs_stream_py_swath_next(self._handle, ctypes.byref(err))
        if err.value or not ptr:
            self.close()
            _raise_if_err(err)
            raise StopIteration
        batches = self._convert(pa.table(_OwnedArrowStream(ptr))).to_batches()
        return (
            batches[0]
            if batches
            else pa.RecordBatch.from_pylist([], schema=self._schema)
        )

    def __iter__(self) -> Iterator[Any]:
        while True:
            try:
                yield self.read_next_batch()
            except StopIteration:
                return

    def read_all(self) -> Any:
        import pyarrow as pa  # type: ignore

        table = pa.Table.from_batches(list(self), schema=self._schema)
        metadata = dict(table.schema.metadata or {})
        for k, v in self.stats.items():
            metadata[str(k).encode("utf-8")] = str(v).encode("utf-8")
        return table.replace_schema_metadata(metadata)

    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any:
        import pyarrow as pa  # type: ignore

        reader = pa.RecordBatchReader.from_batches(self._schema, iter(self))
        return reader.__arrow_c_stream__(requested_schema)

    def close(self) -> None:
        handle, self._handle = self._handle, None
        if handle:
            self._final_stats = self._read_stats_from(handle)
            self._lib.dggs_stream_py_swath_free(handle)

    def __enter__(self) -> "SwathCellsReader":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def __del__(self) -> None:
        if getattr(self, "_handle", None) and _native._LIB is not None:
            self.close()


def _finite(v: Any, name: str) -> float:
    if isinstance(v, bool) or not isinstance(v, numbers.Real) or not math.isfinite(v):
        raise ValueError(f"{name} must be a finite number, got {v!r}")
    return float(v)


def swath_to_cells(
    swath: Any,
    resolutions: Union[int, str, Sequence[int]],
    *,
    grid: Optional[str] = None,
    kind: str = "continuous",
    quantiles: Optional[Union[str, Sequence[Union[str, float]]]] = None,
    footprint: str = "auto",
    footprint_weight: str = "area",
    overlap_rule: str = "average",
    qa_min: Optional[float] = None,
    qa_max: Optional[float] = None,
    qa_mask_zero: Optional[int] = None,
    qa_mask_one: Optional[int] = None,
    nodata: Optional[float] = None,
    composite: Optional[str] = None,
    bbox: Optional[Any] = None,
    min_count: Optional[float] = None,
    block_scanlines: int = 64,
    detector_rows: Optional[int] = None,
    aggregation_budget_mb: Optional[int] = None,
    columns: Optional[Sequence[str]] = None,
    stream: bool = False,
) -> Any:
    """Aggregate one or more satellite swath granules (Sentinel-5P, MODIS, VIIRS) onto DGGS cells.

    `swath` may be:
      - a mapping `{"lon", "lat", "value", ...}` of 2D arrays (`lon_bounds`/`lat_bounds` with
        shape `(ny, nx, 4)`, `qa`, `qa_flags`, `time`, `view_zenith`),
      - a list/sequence of such granule mappings (e.g. multiple orbits), or
      - a Parquet file/directory or Arrow/Polars table with `scanline`, `pixel`, `lon`, `lat`, `value` columns.

    Evicts finished cells incrementally by scanline block (`eviction_key='scanline'`), supporting
    polar-turning orbits, antimeridian-crossing pixel quads, quality masks, bow-tie/inter-orbit
    `overlap_rule` (`"average"`, `"first"`, `"cutline"`), and UTC `composite` periods
    (`"hourly"`, `"daily"`, `"monthly"`, `"6h"`, ...).

    For polygons, first and cutline remove only the area covered by higher-priority
    footprints. Center-only scans use unit weights. Use `footprint_weight="fraction"`
    when mixing centers and polygons, including fallback pixels without usable corners.
    Files and mappings without granule IDs remain separate from explicitly numbered ones.
    """
    lib = _get_lib()
    if not hasattr(lib, "dggs_stream_py_swath_open"):
        raise RuntimeError("swath_to_cells requires a newer dggs_stream native library")

    grid = _normalize_grid(grid)
    if not isinstance(resolutions, (str, int)):
        resolutions = ",".join(str(int(r)) for r in resolutions)

    options: dict[str, Any] = {
        "grid": grid,
        "resolutions": str(resolutions),
        "kind": str(kind),
        "footprint": str(footprint),
        "footprint_weight": str(footprint_weight),
        "overlap_rule": str(overlap_rule),
        "block_scanlines": int(block_scanlines),
    }
    if quantiles is not None:
        options["quantiles"] = (
            [str(q) for q in quantiles] if not isinstance(quantiles, str) else quantiles
        )
    if qa_min is not None:
        options["qa_min"] = _finite(qa_min, "qa_min")
    if qa_max is not None:
        options["qa_max"] = _finite(qa_max, "qa_max")
    if qa_mask_zero is not None:
        options["qa_mask_zero"] = int(qa_mask_zero)
    if qa_mask_one is not None:
        options["qa_mask_one"] = int(qa_mask_one)
    if nodata is not None:
        options["nodata"] = _finite(nodata, "nodata")
    if composite is not None:
        options["composite"] = str(composite)
    if bbox is not None:
        encoded = _encode_bbox(bbox)
        options["bbox"] = [float(x) for x in encoded.split(b",")]
    if min_count is not None:
        options["min_count"] = _finite(min_count, "min_count")
    if detector_rows is not None:
        options["detector_rows"] = int(detector_rows)
    if aggregation_budget_mb is not None:
        options["aggregation_budget_mb"] = int(aggregation_budget_mb)
    if columns is not None:
        options["columns"] = [str(c) for c in columns]

    batch_reader = _input_reader(swath, int(block_scanlines))
    reader = SwathCellsReader._open(lib, batch_reader, options)
    if stream:
        return reader
    with reader:
        return reader.read_all()
