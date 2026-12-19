"""Walk the grid path between consecutive fixes of a track (track interpolation)."""

from __future__ import annotations

import math
import numbers
from fractions import Fraction
from typing import Any, List, NamedTuple, Optional, Sequence, Union

from ._options import _TICKS_PER_SECOND, _normalize_grid, _require_resolution
from ._points import _as_batch_reader, point_shares

# Mean Earth radius (IUGG), meters: great-circle distances and the grids' mean cell areas.
_EARTH_RADIUS = 6_371_008.8
# Samples per `point_shares` call, to bound memory on long segments at fine resolutions.
_CHUNK_SAMPLES = 1 << 20
# Samples per piece of a segment: a long segment is walked in pieces of at most this.
_PIECE_SAMPLES = 1 << 16
# A cell change is located to within this fraction of the sample step.
_REFINE = 1.0 / 256.0


def _cell_count(grid: str, resolution: int) -> float:
    if grid == "h3":
        return 2.0 + 120.0 * 7.0**resolution
    if grid == "a5":
        return 12.0 if resolution == 0 else 60.0 * 4.0 ** (resolution - 1)
    if grid == "s2":
        return 6.0 * 4.0**resolution
    return 12.0 * 4.0**resolution  # healpix


def _default_step(grid: str, resolution: int) -> float:
    """A sample spacing, in meters, of a sixteenth of the side of a mean-area cell."""
    area = 4.0 * math.pi * _EARTH_RADIUS**2 / _cell_count(grid, resolution)
    return math.sqrt(area) / 16.0


def _unit_vectors(lon: Any, lat: Any) -> Any:
    import numpy as np  # type: ignore

    lam, phi = np.radians(lon), np.radians(lat)
    return np.stack([np.cos(phi) * np.cos(lam), np.cos(phi) * np.sin(lam), np.sin(phi)], axis=1)


def _lon_lat(p: Any) -> Any:
    """Longitudes and latitudes in degrees of the unit vectors `p`, shape (n, 3).

    Each column is copied first. On strided input NumPy can switch between its SIMD and
    its scalar `arctan2` loop depending on where the arrays happen to sit in memory, and
    the two can differ in the last bit. A one-row column view counts as contiguous, so
    `np.ascontiguousarray` would hand it back uncopied; `.copy()` always gives unit stride.
    Without this, the same vector could get a different angle from one call to the next
    and a streamed result would not always equal the same data processed at once.
    """
    import numpy as np  # type: ignore

    x, y, z = (p[:, k].copy() for k in range(3))
    return np.degrees(np.arctan2(y, x)), np.degrees(np.arctan2(z, np.hypot(x, y)))


def _seconds_per_unit(typ: Any) -> float:
    return {"s": 1.0, "ms": 1e-3, "us": 1e-6, "ns": 1e-9}[typ.unit]


class _Segments:
    """The great-circle segments between consecutive fixes, and the cell along them."""

    def __init__(self, a: Any, b: Any, grid: str, resolution: int) -> None:
        import numpy as np  # type: ignore

        self.a, self.b = a, b
        cross = np.linalg.norm(np.cross(a, b), axis=1)
        self.angle = np.arctan2(cross, np.einsum("ij,ij->i", a, b))
        self.length = self.angle * _EARTH_RADIUS
        self.grid, self.resolution = grid, resolution

    def positions(self, seg: Any, f: Any) -> Any:
        """(lon, lat) in degrees at fraction `f` of the way along segments `seg`."""
        import numpy as np  # type: ignore

        angle = self.angle[seg]
        sin = np.sin(angle)
        short = angle < 1e-7
        antipodal = angle > np.pi - 1e-7
        normal = ~(short | antipodal)
        safe = np.where(normal, sin, 1.0)
        wa = np.where(normal, np.sin((1.0 - f) * angle) / safe, 1.0 - f)
        wb = np.where(normal, np.sin(f * angle) / safe, f)
        p = wa[:, None] * self.a[seg] + wb[:, None] * self.b[seg]
        if np.any(antipodal):
            idx = np.flatnonzero(antipodal)
            a_vec = self.a[seg[idx]]
            ref = np.where(
                (np.abs(a_vec[:, 2]) < 0.9)[:, None],
                np.array([[0.0, 0.0, 1.0]]),
                np.array([[1.0, 0.0, 0.0]]),
            )
            u = np.cross(a_vec, ref)
            u /= np.linalg.norm(u, axis=1, keepdims=True)
            ang = f[idx] * np.pi
            p[idx] = np.cos(ang)[:, None] * a_vec + np.sin(ang)[:, None] * u
        return _lon_lat(p)

    def cells(self, seg: Any, f: Any) -> Any:
        """The cell id at fraction `f` along segments `seg`."""
        import numpy as np  # type: ignore
        import pyarrow as pa  # type: ignore

        out = np.empty(len(seg), dtype=np.uint64)
        for start in range(0, len(seg), _CHUNK_SAMPLES):
            part = slice(start, start + _CHUNK_SAMPLES)
            lon, lat = self.positions(seg[part], f[part])
            shares = point_shares(
                pa.table({"lon": lon, "lat": lat}), self.resolution, grid=self.grid
            )
            ids = shares.column(f"{self.grid}_index").to_numpy()
            if len(ids) != len(lon):  # every interpolated position is a valid coordinate
                raise RuntimeError("track_cells: a sample position has no cell")
            out[part] = ids
        return out


def _block_runs(segments: _Segments, parent: Any, lo: Any, hi: Any, n: Any,
                step: float) -> Any:
    """
    The cells along pieces of segments: piece `i` covers fractions `lo[i]` to `hi[i]`
    of segment `parent[i]`, sampled at `n[i]` intervals. Returns runs
    (segment, cell, start, end), with start and end the fractions of the segment where
    the path enters and leaves the cell (or the piece begins and ends).
    """
    import numpy as np  # type: ignore

    piece = np.repeat(np.arange(len(n)), n + 1)
    first = np.cumsum(n + 1) - (n + 1)
    local = (np.arange(len(piece)) - first[piece]) / n[piece]
    f = np.where(local >= 1.0, hi[piece], lo[piece] + local * (hi[piece] - lo[piece]))
    cell = segments.cells(parent[piece], f)

    # Bisect between neighboring samples in different cells until the change is
    # located to `_REFINE` of a step, keeping every midpoint as a sample: a cell the
    # path only clips between two samples shows up as one of them.
    differ = np.flatnonzero((piece[1:] == piece[:-1]) & (cell[1:] != cell[:-1]))
    i_piece, f_lo, f_hi = piece[differ], f[differ], f[differ + 1]
    c_lo, c_hi = cell[differ], cell[differ + 1]
    all_piece: List[Any] = [piece]
    all_f: List[Any] = [f]
    all_cell: List[Any] = [cell]
    tolerance = step * _REFINE
    while len(i_piece):
        wide = (f_hi - f_lo) * segments.length[parent[i_piece]] > tolerance
        i_piece, f_lo, f_hi = i_piece[wide], f_lo[wide], f_hi[wide]
        c_lo, c_hi = c_lo[wide], c_hi[wide]
        if not len(i_piece):
            break
        mid = 0.5 * (f_lo + f_hi)
        can_split = (mid > f_lo) & (mid < f_hi)
        if not np.any(can_split):
            break
        if not np.all(can_split):
            i_piece, f_lo, f_hi = i_piece[can_split], f_lo[can_split], f_hi[can_split]
            c_lo, c_hi, mid = c_lo[can_split], c_hi[can_split], mid[can_split]
        c_mid = segments.cells(parent[i_piece], mid)
        all_piece.append(i_piece)
        all_f.append(mid)
        all_cell.append(c_mid)
        left, right = c_lo != c_mid, c_mid != c_hi
        i_piece = np.concatenate([i_piece[left], i_piece[right]])
        f_lo = np.concatenate([f_lo[left], mid[right]])
        f_hi = np.concatenate([mid[left], f_hi[right]])
        c_lo = np.concatenate([c_lo[left], c_mid[right]])
        c_hi = np.concatenate([c_mid[left], c_hi[right]])

    piece, f, cell = (np.concatenate(x) for x in (all_piece, all_f, all_cell))
    order = np.lexsort((f, piece))
    piece, f, cell = piece[order], f[order], cell[order]

    # A run starts at each piece's first sample and at each change of cell; it ends
    # halfway between its last sample and the next run's first.
    starts = np.flatnonzero(np.r_[True, (piece[1:] != piece[:-1]) | (cell[1:] != cell[:-1])])
    run_piece, run_cell = piece[starts], cell[starts]
    first_of_piece = np.r_[True, run_piece[1:] != run_piece[:-1]]
    last_of_piece = np.r_[first_of_piece[1:], True]
    boundary = 0.5 * (f[starts[1:] - 1] + f[starts[1:]])
    start = np.where(first_of_piece, lo[run_piece], np.r_[0.0, boundary])
    end = np.where(last_of_piece, hi[run_piece], np.r_[boundary, 0.0])
    return parent[run_piece], run_cell, start, end


#: The most samples one segment may take: beyond this the sample count overflows int64
#: and fractions of the segment are no longer distinct in float64.
_MAX_SEGMENT_SAMPLES = float(1 << 52)


def _runs(segments: _Segments, step: float) -> Any:
    """
    Per segment, the cells the path passes through in order, as (segment, cell, start,
    end) with start and end the fractions of the segment where the path enters and
    leaves the cell.

    Segments are cut into pieces of at most `_PIECE_SAMPLES` samples and walked in blocks
    of at most `_CHUNK_SAMPLES`, so memory stays bounded however long the track and fine
    the resolution; runs that meet at a cut are joined again.
    """
    import numpy as np  # type: ignore

    samples = np.maximum(1.0, np.ceil(segments.length / step))
    if len(samples) and not samples.max() <= _MAX_SEGMENT_SAMPLES:
        raise ValueError(
            f"step {step!r} m is too small for this track: a segment would need "
            f"{samples.max():.3g} samples (at most {_MAX_SEGMENT_SAMPLES:.3g})"
        )
    n = samples.astype(np.int64)
    pieces = (n + _PIECE_SAMPLES - 1) // _PIECE_SAMPLES
    parent = np.repeat(np.arange(len(n)), pieces)
    k = np.arange(len(parent)) - np.repeat(np.cumsum(pieces) - pieces, pieces)
    total = n[parent]
    piece_n = np.minimum(_PIECE_SAMPLES, total - k * _PIECE_SAMPLES)
    lo = k * _PIECE_SAMPLES / total
    hi = np.where(k == pieces[parent] - 1, 1.0, (k * _PIECE_SAMPLES + piece_n) / total)

    out: List[Any] = []
    block_start, block_samples = 0, 0
    for i, samples in enumerate((piece_n + 1).tolist() + [None]):
        if samples is None or (block_samples and block_samples + samples > _CHUNK_SAMPLES):
            part = slice(block_start, i)
            out.append(_block_runs(segments, parent[part], lo[part], hi[part], piece_n[part],
                                   step))
            block_start, block_samples = i, 0
        if samples is not None:
            block_samples += samples
    run_seg, run_cell, start, end = (np.concatenate(x) for x in zip(*out))

    # Join runs split at a cut: the same position on either side, so the same cell.
    keep = np.r_[True, (run_seg[1:] != run_seg[:-1]) | (run_cell[1:] != run_cell[:-1])]
    first = np.flatnonzero(keep)
    last = np.r_[first[1:], len(run_seg)] - 1
    return run_seg[first], run_cell[first], start[first], end[last]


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

    grid = _normalize_grid(grid)
    resolution = _require_resolution(resolution, grid)
    if step is None:
        step = _default_step(grid, resolution)
    elif isinstance(step, bool) or not isinstance(step, numbers.Real) or not (math.isfinite(step) and step > 0):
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
    table, x, y, tt, unit = fx.table, fx.lon, fx.lat, fx.time, fx.unit
    time_type, timestamp, keys = fx.time_type, fx.timestamp, fx.keys
    joined = fx.same_track.copy()
    if max_gap is not None and not math.isinf(max_gap):
        if timestamp:
            max_ticks = math.floor(Fraction(repr(float(max_gap))) * _TICKS_PER_SECOND[time_type.unit])
            if max_ticks < (1 << 64):
                diff = tt[1:].astype(np.uint64) - tt[:-1].astype(np.uint64)
                joined &= diff <= np.uint64(max_ticks)
        elif pa.types.is_integer(time_type):
            max_ticks = math.floor(max_gap)
            if max_ticks < (1 << 64):
                diff = tt[1:].astype(np.uint64) - tt[:-1].astype(np.uint64)
                joined &= diff <= np.uint64(max_ticks)
        else:
            joined &= (tt[1:] - tt[:-1]) <= float(max_gap)
    first_fix = np.flatnonzero(joined)

    v = _unit_vectors(x, y)
    segments = _Segments(v[first_fix], v[first_fix + 1], grid, resolution)
    if len(first_fix):
        run_seg, run_cell, start, end = _runs(segments, float(step))
    else:
        run_seg = np.empty(0, dtype=np.int64)
        run_cell = np.empty(0, dtype=np.uint64)
        start = end = np.empty(0)

    # Times and distances of each piece, then pieces joined across fixes into visits: a
    # piece ending at a fix continues into the next segment's first piece when that
    # segment starts at the same fix and cell.
    t0 = tt[first_fix][run_seg]
    dt = (tt[first_fix + 1][run_seg] - t0).astype(np.float64)
    enter_off, leave_off = start * dt, end * dt
    distance = (end - start) * segments.length[run_seg]
    seg_continues = np.r_[False, first_fix[1:] == first_fix[:-1] + 1]
    piece_first = np.r_[True, run_seg[1:] != run_seg[:-1]] if len(run_seg) else np.empty(0, bool)
    same_cell = np.r_[False, run_cell[1:] == run_cell[:-1]] if len(run_seg) else np.empty(0, bool)
    continues = piece_first & seg_continues[run_seg] & same_cell
    visit_starts = np.flatnonzero(~continues)
    visit_ends = np.r_[visit_starts[1:], len(run_seg)][: len(visit_starts)] - 1
    entered = start[visit_starts] > 0.0
    exited = end[visit_ends] < 1.0
    enter_base, enter_off = t0[visit_starts], enter_off[visit_starts]
    leave_base, leave_off = t0[visit_ends], leave_off[visit_ends]
    distance = np.add.reduceat(distance, visit_starts) if len(visit_starts) else distance
    cell = run_cell[visit_starts]
    owner = first_fix[run_seg[visit_starts]]

    if timestamp:
        enter_ticks = enter_base + np.rint(enter_off).astype(np.int64)
        t1 = tt[first_fix + 1][run_seg[visit_ends]]
        exit_ticks = np.where(
            end[visit_ends] == 1.0,
            t1,
            leave_base + np.rint(leave_off).astype(np.int64),
        )
        duration = (exit_ticks.astype(np.uint64) - enter_ticks.astype(np.uint64)).astype(np.float64) * unit
        enter_arr = pa.array(enter_ticks).cast(time_type)
        exit_arr = pa.array(exit_ticks).cast(time_type)
    else:
        duration = ((leave_base - enter_base) + (leave_off - enter_off)) * unit
        enter_arr = pa.array(enter_base + enter_off, pa.float64())
        exit_arr = pa.array(leave_base + leave_off, pa.float64())
    columns = [table.column(k).take(pa.array(owner, pa.int64())) for k in keys]
    columns += [
        pa.array(cell, pa.uint64()),
        enter_arr,
        exit_arr,
        pa.array(duration, pa.float64()),
        pa.array(distance, pa.float64()),
        pa.array(entered, pa.bool_()),
        pa.array(exited, pa.bool_()),
    ]
    fields = [table.schema.field(k) for k in keys] + [
        pa.field(index, pa.uint64(), nullable=False),
        pa.field("enter", enter_arr.type, nullable=False),
        pa.field("exit", exit_arr.type, nullable=False),
        pa.field("duration", pa.float64(), nullable=False),
        pa.field("distance", pa.float64(), nullable=False),
        pa.field("entered", pa.bool_(), nullable=False),
        pa.field("exited", pa.bool_(), nullable=False),
    ]
    return pa.Table.from_arrays(columns, schema=pa.schema(fields))
