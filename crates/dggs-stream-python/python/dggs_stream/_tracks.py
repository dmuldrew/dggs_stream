"""Walk the grid path between consecutive fixes of a track (track interpolation)."""

from __future__ import annotations

import ctypes
import math
import numbers
from fractions import Fraction
from typing import Any, List, NamedTuple, Optional, Sequence, Union

from ._arrow import _OwnedArrowStream
from ._native import _get_lib, _raise_if_err
from ._options import _TICKS_PER_SECOND, _normalize_grid, _require_resolution
from ._points import _as_batch_reader

# Mean Earth radius (IUGG), meters: great-circle distances.
_EARTH_RADIUS = 6_371_008.8


def _unit_vectors(lon: Any, lat: Any) -> Any:
    import numpy as np  # type: ignore

    lam, phi = np.radians(lon), np.radians(lat)
    return np.stack([np.cos(phi) * np.cos(lam), np.cos(phi) * np.sin(lam), np.sin(phi)], axis=1)


def _seconds_per_unit(typ: Any) -> float:
    return {"s": 1.0, "ms": 1e-3, "us": 1e-6, "ns": 1e-9}[typ.unit]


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


class _Fixes(NamedTuple):
    """Valid fixes ordered by track, then time."""

    table: Any  # the input rows kept, in that order
    lon: Any
    lat: Any
    time: Any  # int64 (timestamp ticks or integers) or float64
    time_type: Any
    timestamp: bool
    unit: float  # seconds per time unit for timestamps, else 1
    keys: List[str]
    same_track: Any  # per neighbor pair, whether both fixes are in the same track


def _sorted_fixes(fixes: Any, lon: str, lat: str, time: str,
                  track: Union[None, str, Sequence[str]], produced: List[str]) -> _Fixes:
    """
    The fixes with a valid position and time, ordered by track and time. `produced` are
    the caller's output columns, which track names must not take.
    """
    import numpy as np  # type: ignore
    import pyarrow as pa  # type: ignore
    import pyarrow.compute as pc  # type: ignore

    keys = [] if track is None else [track] if isinstance(track, str) else list(track)
    if len(set(keys)) != len(keys):
        raise ValueError(f"track names repeat: {keys}")

    reader = _as_batch_reader(fixes, 1 << 20)
    table = None if reader is None else reader.read_all()
    if table is None:
        table = pa.table(
            {lon: pa.array([], pa.float64()), lat: pa.array([], pa.float64()),
             time: pa.array([], pa.float64())}
        )
    missing = [c for c in [lon, lat, time, *keys] if c not in table.schema.names]
    if missing:
        raise ValueError(f"fixes have no column(s) {missing}; columns: {table.schema.names}")
    clashes = sorted(set(keys) & set(produced))
    if clashes:
        raise ValueError(f"track names {clashes} clash with output columns {produced}")

    # Integer and timestamp times stay integers: epoch nanoseconds exceed float64's exact
    # range.
    time_type = table.schema.field(time).type
    timestamp = pa.types.is_timestamp(time_type)
    if timestamp:
        unit = _seconds_per_unit(time_type)
        t = table.column(time).cast(pa.int64())
    elif pa.types.is_integer(time_type):
        unit = 1.0
        t = table.column(time).cast(pa.int64())
    elif pa.types.is_floating(time_type):
        unit = 1.0
        t = table.column(time).cast(pa.float64())
    else:
        raise ValueError(f"time column {time!r} must be a timestamp or numeric, got {time_type}")

    def as_numpy(col: Any) -> Any:
        return pc.fill_null(col.cast(pa.float64()), float("nan")).to_numpy()

    x, y = as_numpy(table.column(lon)), as_numpy(table.column(lat))
    if pa.types.is_integer(t.type):
        tt = pc.fill_null(t, 0).to_numpy()
        time_ok = pc.is_valid(t).to_numpy(zero_copy_only=False)
    else:
        tt = as_numpy(t)
        time_ok = np.isfinite(tt)
    valid = np.isfinite(x) & np.isfinite(y) & time_ok & (np.abs(y) <= 90.0)
    table = table.filter(pa.array(valid))
    x, y, tt = x[valid], y[valid], tt[valid]

    def decoded(col: Any) -> Any:
        """Dictionary-encoded track ids by value, for sorting and comparing."""
        return col.cast(col.type.value_type) if pa.types.is_dictionary(col.type) else col

    time_key = "__t"
    while time_key in keys:
        time_key = "_" + time_key
    sort_keys = [(k, "ascending") for k in keys] + [(time_key, "ascending")]
    keyed = pa.table({**{k: decoded(table.column(k)) for k in keys}, time_key: pa.array(tt)})
    order = pc.sort_indices(keyed, sort_keys=sort_keys).to_numpy()
    table, x, y, tt = table.take(pa.array(order)), x[order], y[order], tt[order]
    same = np.ones(max(len(tt) - 1, 0), dtype=bool)
    for k in keys:
        col = decoded(table.column(k))
        equal = pc.equal(col.slice(1), col.slice(0, len(col) - 1))
        both_null = pc.and_(pc.is_null(col.slice(1)), pc.is_null(col.slice(0, len(col) - 1)))
        same &= pc.or_kleene(pc.fill_null(equal, False), both_null).to_numpy(
            zero_copy_only=False
        )
    return _Fixes(table, x, y, tt, time_type, timestamp, unit, keys, same)


def track_cells(
    fixes: Any,
    resolution: int,
    *,
    lon: str = "lon",
    lat: str = "lat",
    time: str = "time",
    track: Union[None, str, Sequence[str]] = None,
    max_gap: Optional[float] = None,
    step: Optional[float] = None,
    grid: Optional[str] = None,
) -> Any:
    """
    The cells a track passes through between its fixes, as visits: one row per stay of
    the track in a cell, with the time it entered and left.

    Consecutive fixes of a track (rows with equal `track` values, ordered by `time`) are
    joined by the great circle between them, traveled at constant speed. Where pings are
    sparse (AIS, low-rate GPS) the path crosses cells no fix lands in; this attributes
    time and distance to each of them, so "time in cell" and "transits per cell" hold
    between fixes. Sum `duration` per cell for time in cell, and count rows with
    `entered` for transits.

    - `time`: a timestamp column, or numbers in any unit (seconds, ...).
    - `track`: column(s) naming each track, such as a device or vessel id; `None` treats
      all fixes as one track.
    - `max_gap`: fixes further apart in time than this (seconds for timestamps, else the
      time column's unit) are not joined; the track restarts at the later fix.
    - `step`: sample spacing in meters along each segment; defaults to a sixteenth of the
      side of a mean-area cell at `resolution`. Cell changes between samples are then
      located by bisection to 1/256 of a step, so a path that only clips a cell corner
      for less than a step can miss it.

    Fixes with a null or non-finite coordinate or time, or a latitude outside [-90, 90],
    are skipped. A fix not joined to another (a track with one fix, or one isolated by
    `max_gap`) has no visits.

    Returns a PyArrow Table with the `track` columns, then the grid's index column
    (`h3_index`, ...), `enter` and `exit` (timestamps keep their type, numbers come out
    as float64), `duration` (seconds for timestamps, else the time column's unit), `distance` (meters along the path),
    `entered` (the visit began by crossing into the cell, not at the track's first fix)
    and `exited` (it ended by crossing out, not at the track's last fix); ordered by
    track and time.

    For a stream, keep each track's previous fix in the processor's keyed state and call
    this on the pair [previous, new]: the visits of every pair add up to those of the
    whole track, with a visit that spans fixes split into pieces whose `entered` and
    `exited` are false at the fix. Requires pyarrow and numpy.
    """
    try:
        import numpy as np  # type: ignore
    except ImportError as e:  # pragma: no cover - pyarrow installs numpy in practice
        raise ImportError("track_cells requires numpy") from e
    import pyarrow as pa  # type: ignore
    import pyarrow.compute as pc  # type: ignore

    grid = _normalize_grid(grid)
    resolution = _require_resolution(resolution, grid)
    if step is not None and (
        isinstance(step, bool)
        or not isinstance(step, numbers.Real)
        or not (math.isfinite(step) and step > 0)
    ):
        raise ValueError(f"step must be a positive number of meters, got {step!r}")
    if max_gap is not None and (
        isinstance(max_gap, bool)
        or not isinstance(max_gap, numbers.Real)
        or math.isnan(max_gap)
        or not max_gap >= 0
    ):
        raise ValueError(f"max_gap must be non-negative, got {max_gap!r}")
    index = f"{grid}_index"
    produced = [index, "enter", "exit", "duration", "distance", "entered", "exited"]
    fx = _sorted_fixes(fixes, lon, lat, time, track, produced)
    n = len(fx.time)

    lib = _get_lib()
    if not hasattr(lib, "dggs_stream_py_tracks"):
        raise RuntimeError("the dggs_stream native library is too old for track_cells")
    integral = fx.time.dtype.kind == "i"
    x = np.ascontiguousarray(fx.lon, dtype=np.float64)
    y = np.ascontiguousarray(fx.lat, dtype=np.float64)
    t = np.ascontiguousarray(fx.time, dtype=np.int64 if integral else np.float64)
    starts = np.ascontiguousarray(np.r_[True, ~fx.same_track][:n], dtype=np.uint8)
    err = ctypes.c_void_p(0)
    f64p, i64p = ctypes.POINTER(ctypes.c_double), ctypes.POINTER(ctypes.c_int64)
    out = lib.dggs_stream_py_tracks(
        n,
        x.ctypes.data_as(f64p),
        y.ctypes.data_as(f64p),
        t.ctypes.data_as(i64p) if integral else None,
        None if integral else t.ctypes.data_as(f64p),
        1 if fx.timestamp else 0,
        starts.ctypes.data_as(ctypes.POINTER(ctypes.c_uint8)),
        grid.encode(),
        resolution,
        -1.0 if max_gap is None else _bound(max_gap, fx.time_type, at_least=False),
        0.0 if step is None else float(step),
        ctypes.byref(err),
    )
    try:
        _raise_if_err(err)
    except RuntimeError as e:
        # The fixes and options were checked above, so what is left to refuse is a `step`
        # too small for a segment.
        raise ValueError(str(e)) from None
    if not out:
        raise RuntimeError("track_cells failed")
    visits = pa.table(_OwnedArrowStream(out))

    owner = visits.column("fix").cast(pa.int64())
    columns = [fx.table.column(k).take(owner) for k in fx.keys]
    fields = [fx.table.schema.field(k) for k in fx.keys]
    for name in produced:
        column = visits.column(name)
        if fx.timestamp and name in ("enter", "exit"):
            column = column.cast(fx.time_type)
        elif fx.timestamp and name == "duration":
            column = pc.multiply(column, fx.unit)
        columns.append(column)
        fields.append(pa.field(name, column.type, nullable=False))
    return pa.Table.from_arrays(columns, schema=pa.schema(fields))
