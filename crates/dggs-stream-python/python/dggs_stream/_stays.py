"""Stay-point detection: where tracks stopped."""

from __future__ import annotations

import ctypes
import math
import numbers
from fractions import Fraction
from typing import Any, Optional, Sequence, Union

from ._native import _get_lib, _raise_if_err
from ._options import _TICKS_PER_SECOND, _normalize_grid, _require_resolution
from ._points import point_shares
from ._tracks import _sorted_fixes, _unit_vectors


def _bound(value: float, time_type: Any, at_least: bool) -> float:
    """
    A duration bound in the times' units. For timestamps, seconds become a whole number
    of ticks exactly: the decimal `value` as written (so 0.1 is a tenth of a second, not
    its binary approximation) times the ticks per second, rounded up for a minimum and
    down for a maximum, so a span of exactly that many ticks meets the bound.
    """
    import pyarrow as pa  # type: ignore

    if not pa.types.is_timestamp(time_type):
        return float(value)
    if math.isinf(value):
        return float("inf")
    ticks = Fraction(repr(float(value))) * _TICKS_PER_SECOND[time_type.unit]
    return float(math.ceil(ticks) if at_least else math.floor(ticks))



def stay_points(
    fixes: Any,
    radius: float,
    min_duration: float,
    *,
    lon: str = "lon",
    lat: str = "lat",
    time: str = "time",
    track: Union[None, str, Sequence[str]] = None,
    max_gap: Optional[float] = None,
    resolution: Optional[int] = None,
    grid: Optional[str] = None,
    pending: bool = False,
) -> Any:
    """
    Where each track stopped: runs of consecutive fixes that stay within `radius` meters
    of the run's first fix for at least `min_duration`, one row per stay.

    The scan follows Li et al. (2008): each fix in turn anchors a run, which extends
    while the next fix is within `radius` (great-circle meters) of the anchor. A run
    spanning at least `min_duration` from its first fix to its last is a stay, and the
    scan resumes after it; otherwise the next fix becomes the anchor. A fix belongs to at
    most one stay.

    - `time`: a timestamp column, or numbers in any unit (seconds, ...). `min_duration`
      and `max_gap` are in seconds for timestamps, else in the time column's unit.
    - `track`: column(s) naming each track, such as a device id; `None` treats all fixes
      as one track.
    - `max_gap`: consecutive fixes further apart in time than this end a run, so a
      device switched off for hours in one place is not one long stay.
    - `resolution` (with `grid`, H3 by default): also return the cell of each stay's
      center, for footfall per cell.

    Fixes with a null or non-finite coordinate or time, or a latitude outside [-90, 90],
    are skipped.

    Returns a PyArrow Table with the `track` columns, then `arrive` and `depart` (the
    times of the stay's first and last fixes, in the time column's type), `duration`
    (seconds for timestamps, else the time column's unit), `fixes` (how many), `lon` and
    `lat` (the center: the normalized mean of the fixes' positions) and, with
    `resolution`, the grid's index column (`h3_index`, ...); ordered by track and time.

    For a stream, pass `pending=True`: a track's last run, which later fixes could still
    extend, is not decided. The call then returns `(stays, pending_fixes)`, where
    `pending_fixes` holds that run's input rows; pass them again with the track's next
    fixes. The stays of every call add up to those of one call over the whole track; at
    the end of the stream, call once more without `pending` on what is left. Requires
    pyarrow and numpy.
    """
    try:
        import numpy as np  # type: ignore
    except ImportError as e:  # pragma: no cover - pyarrow installs numpy in practice
        raise ImportError("stay_points requires numpy") from e
    import pyarrow as pa  # type: ignore

    if (
        isinstance(radius, bool)
        or not (isinstance(radius, numbers.Real) and math.isfinite(radius) and radius >= 0)
    ):
        raise ValueError(f"radius must be a non-negative number of meters, got {radius!r}")
    if (
        isinstance(min_duration, bool)
        or not (isinstance(min_duration, numbers.Real) and math.isfinite(min_duration)
                and min_duration >= 0)
    ):
        raise ValueError(f"min_duration must be non-negative, got {min_duration!r}")
    if max_gap is not None and (
        isinstance(max_gap, bool)
        or not isinstance(max_gap, numbers.Real)
        or math.isnan(max_gap)
        or not max_gap >= 0
    ):
        raise ValueError(f"max_gap must be non-negative, got {max_gap!r}")
    index = None
    if resolution is not None:
        grid = _normalize_grid(grid)
        resolution = _require_resolution(resolution, grid)
        index = f"{grid}_index"
    elif grid is not None:
        raise ValueError("grid is only used with a resolution")
    produced = ["arrive", "depart", "duration", "fixes", "lon", "lat"]
    produced += [] if index is None else [index]
    fx = _sorted_fixes(fixes, lon, lat, time, track, produced)
    n = len(fx.time)

    lib = _get_lib()
    if not hasattr(lib, "dggs_stream_py_stays"):
        raise RuntimeError("the dggs_stream native library is too old for stay_points")
    integral = fx.time.dtype.kind == "i"
    x = np.ascontiguousarray(fx.lon, dtype=np.float64)
    y = np.ascontiguousarray(fx.lat, dtype=np.float64)
    t = np.ascontiguousarray(fx.time, dtype=np.int64 if integral else np.float64)
    starts = np.ascontiguousarray(np.r_[True, ~fx.same_track][:n], dtype=np.uint8)
    out_first, out_last = np.empty(n, np.uint64), np.empty(n, np.uint64)
    pend_first = np.empty(n, np.uint64) if pending else None
    pend_end = np.empty(n, np.uint64) if pending else None
    # Always writable: libraries before the null checks write the count unconditionally.
    pend_count = ctypes.c_uint64(0)
    err = ctypes.c_void_p(0)
    f64p, i64p = ctypes.POINTER(ctypes.c_double), ctypes.POINTER(ctypes.c_int64)
    u8p, u64p = ctypes.POINTER(ctypes.c_uint8), ctypes.POINTER(ctypes.c_uint64)
    count = lib.dggs_stream_py_stays(
        n,
        x.ctypes.data_as(f64p),
        y.ctypes.data_as(f64p),
        t.ctypes.data_as(i64p) if integral else None,
        None if integral else t.ctypes.data_as(f64p),
        starts.ctypes.data_as(u8p),
        float(radius),
        _bound(min_duration, fx.time_type, at_least=True),
        -1.0 if max_gap is None else _bound(max_gap, fx.time_type, at_least=False),
        1 if pending else 0,
        out_first.ctypes.data_as(u64p),
        out_last.ctypes.data_as(u64p),
        pend_first.ctypes.data_as(u64p) if pend_first is not None else None,
        pend_end.ctypes.data_as(u64p) if pend_end is not None else None,
        ctypes.byref(pend_count),
        ctypes.byref(err),
    )
    _raise_if_err(err)
    if count < 0:
        raise RuntimeError("stay_points failed")
    first = out_first[:count].astype(np.int64)
    last = out_last[:count].astype(np.int64)

    # Centers: the normalized sum of the fixes' unit vectors (falling back to the first
    # fix when they cancel out, which a radius under a quarter of the globe rules out).
    # Each stay's own fixes are summed, so a center does not depend on what else the call
    # holds. The native library sums them in a fixed order with scalar math, so the center
    # is the same to the last bit in every process and wherever the stay sits in the input;
    # NumPy's vectorized sin/cos can round elements differently with the array's alignment.
    if count and hasattr(lib, "dggs_stream_py_stay_centers"):
        c_lon, c_lat = np.empty(count, np.float64), np.empty(count, np.float64)
        stay_first = np.ascontiguousarray(out_first[:count])
        stay_last = np.ascontiguousarray(out_last[:count])
        written = lib.dggs_stream_py_stay_centers(
            n,
            x.ctypes.data_as(f64p),
            y.ctypes.data_as(f64p),
            count,
            stay_first.ctypes.data_as(u64p),
            stay_last.ctypes.data_as(u64p),
            c_lon.ctypes.data_as(f64p),
            c_lat.ctypes.data_as(f64p),
            ctypes.byref(err),
        )
        _raise_if_err(err)
        if written != count:
            raise RuntimeError("stay_points failed to compute stay centers")
    else:
        # Older native libraries: the same sums in NumPy.
        sizes = last - first + 1
        offsets = np.cumsum(sizes) - sizes
        members = np.repeat(first - offsets, sizes) + np.arange(int(sizes.sum()))
        v = _unit_vectors(x[members], y[members])
        centre = np.add.reduceat(v, offsets, axis=0) if count else np.empty((0, 3))
        norm = np.linalg.norm(centre, axis=1)
        small = norm < 1e-12
        centre = np.where(small[:, None], v[offsets], centre / np.where(small, 1.0, norm)[:, None])
        c_lon = np.degrees(np.arctan2(centre[:, 1], centre[:, 0]))
        c_lat = np.degrees(np.arctan2(centre[:, 2], np.hypot(centre[:, 0], centre[:, 1])))

    rows = pa.array(first, pa.int64())
    times = fx.table.column(time)
    columns = [fx.table.column(k).take(rows) for k in fx.keys]
    fields = [fx.table.schema.field(k) for k in fx.keys]
    columns += [
        times.take(rows),
        times.take(pa.array(last, pa.int64())),
        pa.array((fx.time[last] - fx.time[first]).astype(np.float64) * fx.unit, pa.float64()),
        pa.array(last - first + 1, pa.int64()),
        pa.array(c_lon, pa.float64()),
        pa.array(c_lat, pa.float64()),
    ]
    fields += [
        pa.field("arrive", fx.time_type, nullable=False),
        pa.field("depart", fx.time_type, nullable=False),
        pa.field("duration", pa.float64(), nullable=False),
        pa.field("fixes", pa.int64(), nullable=False),
        pa.field("lon", pa.float64(), nullable=False),
        pa.field("lat", pa.float64(), nullable=False),
    ]
    if index is not None:
        shares = point_shares(pa.table({"lon": c_lon, "lat": c_lat}), resolution, grid=grid)
        cells = shares.column(index)
        if len(cells) != count:  # every center is a valid coordinate
            raise RuntimeError("stay_points: a stay center has no cell")
        columns.append(cells)
        fields.append(pa.field(index, pa.uint64(), nullable=False))
    stays = pa.Table.from_arrays(columns, schema=pa.schema(fields))
    if not pending:
        return stays
    assert pend_first is not None and pend_end is not None
    kept = [np.arange(a, b) for a, b in zip(pend_first[: pend_count.value].astype(np.int64),
                                             pend_end[: pend_count.value].astype(np.int64))]
    rows = np.concatenate(kept) if kept else np.empty(0, np.int64)
    return stays, fx.table.take(pa.array(rows, pa.int64()))
