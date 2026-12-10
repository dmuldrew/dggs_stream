"""Walk the grid path between consecutive fixes of a track (track interpolation)."""

from __future__ import annotations

import math
from typing import Any, List, Optional, Sequence, Union

from ._options import GRIDS, _normalize_grid
from ._points import _as_batch_reader, point_shares

# Mean Earth radius (IUGG), metres: great-circle distances and the grids' mean cell areas.
_EARTH_RADIUS = 6_371_008.8
# Samples per `point_shares` call, to bound memory on long segments at fine resolutions.
_CHUNK_SAMPLES = 1 << 20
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
    """A sample spacing, in metres, of a sixteenth of the side of a mean-area cell."""
    area = 4.0 * math.pi * _EARTH_RADIUS**2 / _cell_count(grid, resolution)
    return math.sqrt(area) / 16.0


def _unit_vectors(lon: Any, lat: Any) -> Any:
    import numpy as np  # type: ignore

    lam, phi = np.radians(lon), np.radians(lat)
    return np.stack([np.cos(phi) * np.cos(lam), np.cos(phi) * np.sin(lam), np.sin(phi)], axis=1)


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
        short = sin < 1e-15
        safe = np.where(short, 1.0, sin)
        wa = np.where(short, 1.0 - f, np.sin((1.0 - f) * angle) / safe)
        wb = np.where(short, f, np.sin(f * angle) / safe)
        p = wa[:, None] * self.a[seg] + wb[:, None] * self.b[seg]
        lon = np.degrees(np.arctan2(p[:, 1], p[:, 0]))
        lat = np.degrees(np.arctan2(p[:, 2], np.hypot(p[:, 0], p[:, 1])))
        return lon, lat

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


def _runs(segments: _Segments, step: float) -> Any:
    """
    Per segment, the cells the path passes through in order, as (segment, cell, start,
    end) with start and end the fractions of the segment where the path enters and
    leaves the cell.
    """
    import numpy as np  # type: ignore

    n = np.maximum(1, np.ceil(segments.length / step)).astype(np.int64)
    seg = np.repeat(np.arange(len(n)), n + 1)
    first = np.cumsum(n + 1) - (n + 1)
    f = (np.arange(len(seg)) - np.repeat(first, n + 1)) / np.repeat(n, n + 1)
    cell = segments.cells(seg, f)

    # Bisect between neighbouring samples in different cells until the change is
    # located to `_REFINE` of a step, keeping every midpoint as a sample: a cell the
    # path only clips between two samples shows up as one of them.
    same_seg = seg[1:] == seg[:-1]
    differ = np.flatnonzero(same_seg & (cell[1:] != cell[:-1]))
    i_seg, lo, hi = seg[differ], f[differ], f[differ + 1]
    c_lo, c_hi = cell[differ], cell[differ + 1]
    extra_seg: List[Any] = [seg]
    extra_f: List[Any] = [f]
    extra_cell: List[Any] = [cell]
    tolerance = step * _REFINE
    while len(i_seg):
        wide = (hi - lo) * segments.length[i_seg] > tolerance
        i_seg, lo, hi, c_lo, c_hi = i_seg[wide], lo[wide], hi[wide], c_lo[wide], c_hi[wide]
        if not len(i_seg):
            break
        mid = 0.5 * (lo + hi)
        c_mid = segments.cells(i_seg, mid)
        extra_seg.append(i_seg)
        extra_f.append(mid)
        extra_cell.append(c_mid)
        left, right = c_lo != c_mid, c_mid != c_hi
        i_seg = np.concatenate([i_seg[left], i_seg[right]])
        lo, hi = np.concatenate([lo[left], mid[right]]), np.concatenate([mid[left], hi[right]])
        c_lo = np.concatenate([c_lo[left], c_mid[right]])
        c_hi = np.concatenate([c_mid[left], c_hi[right]])

    seg, f, cell = (np.concatenate(x) for x in (extra_seg, extra_f, extra_cell))
    order = np.lexsort((f, seg))
    seg, f, cell = seg[order], f[order], cell[order]

    # A run starts at each segment's first sample and at each change of cell; it ends
    # halfway between its last sample and the next run's first.
    starts = np.flatnonzero(np.r_[True, (seg[1:] != seg[:-1]) | (cell[1:] != cell[:-1])])
    run_seg, run_cell = seg[starts], cell[starts]
    first_of_seg = np.r_[True, run_seg[1:] != run_seg[:-1]]
    boundary = 0.5 * (f[starts[1:] - 1] + f[starts[1:]])
    start = np.where(first_of_seg, 0.0, np.r_[0.0, boundary])
    end = np.where(np.r_[first_of_seg[1:], True], 1.0, np.r_[boundary, 1.0])
    return run_seg, run_cell, start, end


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
    joined by the great circle between them, travelled at constant speed. Where pings are
    sparse (AIS, low-rate GPS) the path crosses cells no fix lands in; this attributes
    time and distance to each of them, so "time in cell" and "transits per cell" hold
    between fixes. Sum `duration` per cell for time in cell, and count rows with
    `entered` for transits.

    - `time`: a timestamp column, or numbers in any unit (seconds, ...).
    - `track`: column(s) naming each track, such as a device or vessel id; `None` treats
      all fixes as one track.
    - `max_gap`: fixes further apart in time than this (seconds for timestamps, else the
      time column's unit) are not joined; the track restarts at the later fix.
    - `step`: sample spacing in metres along each segment; defaults to a sixteenth of the
      side of a mean-area cell at `resolution`. Cell changes between samples are then
      located by bisection to 1/256 of a step, so a path that only clips a cell corner
      for less than a step can miss it.

    Fixes with a null or non-finite coordinate or time, or a latitude outside [-90, 90],
    are skipped. A fix not joined to another (a track with one fix, or one isolated by
    `max_gap`) has no visits.

    Returns a PyArrow Table with the `track` columns, then the grid's index column
    (`h3_index`, ...), `enter` and `exit` (in the type of `time`), `duration` (seconds for
    timestamps, else the time column's unit), `distance` (metres along the path),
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
    resolution = int(resolution)
    if not 0 <= resolution <= GRIDS[grid]:
        raise ValueError(f"resolution {resolution} is outside {grid}'s range 0-{GRIDS[grid]}")
    if step is None:
        step = _default_step(grid, resolution)
    elif not (math.isfinite(step) and step > 0):
        raise ValueError(f"step must be a positive number of metres, got {step!r}")
    if max_gap is not None and not max_gap >= 0:
        raise ValueError(f"max_gap must be non-negative, got {max_gap!r}")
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
    index = f"{grid}_index"
    produced = [index, "enter", "exit", "duration", "distance", "entered", "exited"]
    clashes = sorted(set(keys) & set(produced))
    if clashes:
        raise ValueError(f"track names {clashes} clash with output columns {produced}")

    time_type = table.schema.field(time).type
    if pa.types.is_timestamp(time_type):
        unit = _seconds_per_unit(time_type)
        t = table.column(time).cast(pa.int64())
    elif pa.types.is_integer(time_type) or pa.types.is_floating(time_type):
        unit = 1.0
        t = table.column(time)
    else:
        raise ValueError(f"time column {time!r} must be a timestamp or numeric, got {time_type}")

    def as_numpy(col: Any) -> Any:
        return pc.fill_null(col.cast(pa.float64()), float("nan")).to_numpy()

    x, y, tt = as_numpy(table.column(lon)), as_numpy(table.column(lat)), as_numpy(t)
    valid = np.isfinite(x) & np.isfinite(y) & np.isfinite(tt) & (np.abs(y) <= 90.0)
    table = table.filter(pa.array(valid))
    x, y, tt = x[valid], y[valid], tt[valid]

    # Fixes ordered by track, then time; a segment joins neighbours in the same track.
    sort_keys = [(k, "ascending") for k in keys] + [("__t", "ascending")]
    keyed = table.select(keys).append_column("__t", pa.array(tt))
    order = pc.sort_indices(keyed, sort_keys=sort_keys).to_numpy()
    table, x, y, tt = table.take(pa.array(order)), x[order], y[order], tt[order]
    joined = np.ones(max(len(tt) - 1, 0), dtype=bool)
    for k in keys:
        col = table.column(k)
        same = pc.equal(col.slice(1), col.slice(0, len(col) - 1))
        both_null = pc.and_(pc.is_null(col.slice(1)), pc.is_null(col.slice(0, len(col) - 1)))
        joined &= pc.or_kleene(pc.fill_null(same, False), both_null).to_numpy(
            zero_copy_only=False
        )
    if max_gap is not None:
        joined &= (tt[1:] - tt[:-1]) * unit <= max_gap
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
    # segment starts at the same fix (the same position, so the same cell).
    t0, t1 = tt[first_fix][run_seg], tt[first_fix + 1][run_seg]
    enter = t0 + start * (t1 - t0)
    leave = t0 + end * (t1 - t0)
    distance = (end - start) * segments.length[run_seg]
    seg_continues = np.r_[False, first_fix[1:] == first_fix[:-1] + 1]
    piece_first = np.r_[True, run_seg[1:] != run_seg[:-1]] if len(run_seg) else np.empty(0, bool)
    continues = piece_first & seg_continues[run_seg]
    visit_starts = np.flatnonzero(~continues)
    visit_ends = np.r_[visit_starts[1:], len(run_seg)][: len(visit_starts)] - 1
    entered = start[visit_starts] > 0.0
    exited = end[visit_ends] < 1.0
    enter, leave = enter[visit_starts], leave[visit_ends]
    distance = np.add.reduceat(distance, visit_starts) if len(visit_starts) else distance
    cell = run_cell[visit_starts]
    owner = first_fix[run_seg[visit_starts]]

    if pa.types.is_timestamp(time_type):
        enter_arr = pa.array(np.rint(enter).astype(np.int64)).cast(time_type)
        exit_arr = pa.array(np.rint(leave).astype(np.int64)).cast(time_type)
    else:
        enter_arr, exit_arr = pa.array(enter, pa.float64()), pa.array(leave, pa.float64())
    columns = [table.column(k).take(pa.array(owner, pa.int64())) for k in keys]
    columns += [
        pa.array(cell, pa.uint64()),
        enter_arr,
        exit_arr,
        pa.array((leave - enter) * unit, pa.float64()),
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
