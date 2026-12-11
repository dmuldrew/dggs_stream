"""
Port calls and shipping-lane traffic from AIS positions: stay points and track
interpolation.

Ships report their position over AIS. A feed that reaches you through a satellite or an
aggregator often thins this to a fix every few minutes underway and every quarter of an
hour at berth. Two questions need more than counting those fixes per cell:

- **Port calls** (`port_calls`): when did each vessel arrive at and leave which port, and
  where did it wait at anchor first? `stay_points` finds the runs of fixes that stay
  within a radius for a minimum time. Each stay's centre cell is looked up in a table of
  port cells, filled once from the port polygons with `polygon_to_cells`. A stay in no
  port is an anchorage or a drift.
- **Lane traffic** (`lane_traffic`): how many vessel-hours and transits does each cell of
  the sea get? A vessel at 12 knots moves 3.7 km between fixes 10 minutes apart and is
  never seen in most of the cells it crosses. `track_cells` follows the great circle
  between consecutive fixes and returns every cell the path passes through, with the time
  spent in it, so cells between fixes get their transits and time.

`VesselStreams` does both on a live feed, one batch at a time, without a stream
processor: it keeps each vessel's last fix (for `track_cells`) and its undecided last run
(`stay_points(..., pending=True)`), so the batches add up to one run over the whole
feed. `pyflink_cells.py` has the same two steps as Flink keyed process functions.

`synthetic_ais` makes a day of positions for a few vessels sailing between two harbours,
so `python vessel_traffic.py` runs without data. Needs pyarrow, numpy and `dggs_stream`.
"""

from __future__ import annotations

import math
import random
import struct
from typing import Dict, Iterable, List, Optional, Tuple

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

import dggs_stream

PORT_RESOLUTION = 9  # H3 cells of about 0.1 km²: a berth is a few of them
LANE_RESOLUTION = 8  # about 0.74 km², cells 1 km across: lanes, not berths
STAY_RADIUS_M = 300.0  # a ship at berth or swinging at anchor stays within this
MIN_STAY_S = 3_600  # an hour: shorter stops are traffic, not calls
MAX_GAP_S = 2 * 3_600  # a vessel silent for longer is not drawn across the gap

FIX_SCHEMA = pa.schema(
    [
        ("mmsi", pa.int64()),
        ("time", pa.timestamp("ms", tz="UTC")),
        ("lon", pa.float64()),
        ("lat", pa.float64()),
    ]
)


def box_wkb(west: float, south: float, east: float, north: float) -> bytes:
    """A lon/lat rectangle as little-endian WKB, for ports without shapely."""
    ring = [(west, south), (east, south), (east, north), (west, north), (west, south)]
    return struct.pack("<BIII", 1, 3, 1, len(ring)) + b"".join(
        struct.pack("<dd", x, y) for x, y in ring
    )


def port_cells(ports: Dict[str, bytes], resolution: int = PORT_RESOLUTION) -> pa.Table:
    """
    `(h3_index, port)` for every cell whose centre lies in a port polygon (WKB). Ports
    should not overlap: a cell in two of them would match both.
    """
    names: List[str] = []
    cells: List[int] = []
    for name, wkb in ports.items():
        filled = dggs_stream.polygon_to_cells(wkb, resolution)
        if filled is None:
            raise ValueError(f"port {name!r}: not a valid polygon")
        cells += filled
        names += [name] * len(filled)
    return pa.table(
        {"h3_index": pa.array(cells, pa.uint64()), "port": pa.array(names, pa.string())}
    )


def port_calls(
    fixes: pa.Table,
    ports: pa.Table,
    *,
    radius: float = STAY_RADIUS_M,
    min_duration: float = MIN_STAY_S,
    max_gap: float = MAX_GAP_S,
) -> pa.Table:
    """
    One row per stay of each vessel: `mmsi`, `port` (null for a stay outside every port,
    such as at anchor), `arrive`, `depart`, `hours`, `fixes`, `lon`, `lat` and the
    centre's `h3_index`. `ports` is a `port_cells` table at the resolution to look up.
    """
    resolution = _resolution_of(ports)
    stays = dggs_stream.stay_points(
        fixes, radius, min_duration, track="mmsi", max_gap=max_gap, resolution=resolution
    )
    return _name_ports(stays, ports)


def lane_traffic(
    fixes: pa.Table, *, resolution: int = LANE_RESOLUTION, max_gap: float = MAX_GAP_S
) -> pa.Table:
    """Per cell: `vessel_hours`, `transits` and `vessels` (see `traffic_by_cell`)."""
    visits = dggs_stream.track_cells(
        fixes, resolution, track="mmsi", max_gap=max_gap
    )
    return traffic_by_cell(visits)


def traffic_by_cell(visits: pa.Table) -> pa.Table:
    """
    Sums `track_cells` visits per cell: `vessel_hours` (time in the cell), `transits`
    (visits that began by crossing into it) and `vessels` (distinct MMSIs), sorted by
    `vessel_hours`, largest first. A visit split by a batch boundary or a fix comes out
    as several rows, only the first with `entered`, so the sums do not depend on how
    the track was cut.
    """
    per_cell = visits.group_by("h3_index").aggregate(
        [("duration", "sum"), ("entered", "sum"), ("mmsi", "count_distinct")]
    )
    return pa.table(
        {
            "h3_index": per_cell["h3_index"],
            "vessel_hours": pc.divide(per_cell["duration_sum"], 3_600.0),
            "transits": pc.cast(per_cell["entered_sum"], pa.int64()),
            "vessels": per_cell["mmsi_count_distinct"],
        }
    ).sort_by([("vessel_hours", "descending"), ("h3_index", "ascending")])


def ping_counts(fixes: pa.Table, resolution: int = LANE_RESOLUTION) -> pa.Table:
    """`(h3_index, pings)`: the fixes per cell, what counting without a track gives."""
    cells = dggs_stream.points_to_cells(fixes, resolution, columns=["h3_index", "count"])
    return pa.table(
        {"h3_index": cells["h3_index"], "pings": pc.cast(cells["count"], pa.int64())}
    )


class VesselStreams:
    """
    Port calls and lane visits from a live feed, one batch of fixes at a time.

    `update(batch)` returns `(visits, calls)`: the `track_cells` visits of the paths up
    to the batch's fixes, and the port calls that are now decided. `flush()` decides the
    rest when the feed ends. Over a whole feed the calls equal `port_calls` over all the
    fixes, and `traffic_by_cell` of the visits equals `lane_traffic` (time to rounding).

    State per vessel is its last fix, and the fixes of its last run, which a later fix
    could still extend into a stay. A run is decided once the feed's newest fix, less
    `lateness`, is `max_gap` past the run's last fix: no later fix can join it then.
    Fixes at or behind that watermark, or not after their vessel's last fix, are dropped
    and counted in `dropped`: the fixes before them are decided. So are fixes without a
    valid position (as `track_cells` and `stay_points` skip them) and repeats of a fix
    (same vessel and time) within a poll, so a feed's duplicates give the same result
    however they fall into polls.
    """

    def __init__(
        self,
        ports: pa.Table,
        *,
        lane_resolution: int = LANE_RESOLUTION,
        radius: float = STAY_RADIUS_M,
        min_duration: float = MIN_STAY_S,
        max_gap: float = MAX_GAP_S,
        lateness_s: float = 60.0,
    ):
        self.ports = ports
        self.port_resolution = _resolution_of(ports)
        self.lane_resolution = lane_resolution
        self.radius = radius
        self.min_duration = min_duration
        self.max_gap = max_gap
        self.lateness_ms = int(lateness_s * 1_000)
        self.max_gap_ms = int(max_gap * 1_000)
        self.last = FIX_SCHEMA.empty_table()  # one row per vessel: its last fix
        self.run = FIX_SCHEMA.empty_table()  # undecided fixes of each vessel's last run
        self.watermark: Optional[int] = None  # ms since the epoch
        self.dropped = 0

    def update(self, batch: pa.Table) -> Tuple[pa.Table, pa.Table]:
        batch = self._accept(batch.select(FIX_SCHEMA.names).cast(FIX_SCHEMA))
        if batch.num_rows == 0:
            return self._no_visits(), _name_ports(self._stays(batch), self.ports)

        # Tracks: join each vessel's last fix to its new ones. The pieces of every
        # segment add up to the whole track's visits.
        seen = pc.is_in(self.last["mmsi"], value_set=batch["mmsi"])
        visits = dggs_stream.track_cells(
            pa.concat_tables([self.last.filter(seen), batch]),
            self.lane_resolution,
            track="mmsi",
            max_gap=self.max_gap,
        )
        self.last = _last_per_vessel(pa.concat_tables([self.last, batch]))

        # Stays: decide what no later fix can change, keep each vessel's last run.
        newest = pc.max(batch["time"]).cast(pa.int64()).as_py()
        candidate = newest - self.lateness_ms
        if self.watermark is None or candidate > self.watermark:
            self.watermark = candidate
        stays, run = dggs_stream.stay_points(
            pa.concat_tables([self.run, batch]),
            self.radius,
            self.min_duration,
            track="mmsi",
            max_gap=self.max_gap,
            resolution=self.port_resolution,
            pending=True,
        )
        run = run.select(FIX_SCHEMA.names).cast(FIX_SCHEMA)
        ended = self._ended(run)
        self.run = run.filter(pc.invert(ended))
        closed = run.filter(ended)
        if closed.num_rows:
            stays = pa.concat_tables([stays, self._stays(closed)])
        return visits, _name_ports(stays, self.ports)

    def flush(self) -> pa.Table:
        """The calls of every run still open, when the feed ends."""
        stays = self._stays(self.run)
        self.run = FIX_SCHEMA.empty_table()
        return _name_ports(stays, self.ports)

    def _accept(self, batch: pa.Table) -> pa.Table:
        keep = pc.and_(pc.is_valid(batch["mmsi"]), pc.is_valid(batch["time"]))
        # The positions `track_cells` and `stay_points` use: anything else would replace
        # a vessel's last fix, or move the watermark, without being joined to anything.
        position = pc.and_(pc.is_finite(batch["lon"]), pc.is_finite(batch["lat"]))
        position = pc.and_(position, pc.less_equal(pc.abs(batch["lat"]), 90.0))
        keep = pc.and_(keep, pc.fill_null(position, False))
        if self.watermark is not None:
            ahead = pc.greater(batch["time"].cast(pa.int64()), self.watermark)
            keep = pc.and_(keep, pc.fill_null(ahead, False))
        if self.last.num_rows:
            joined = batch.append_column("_row", pa.array(range(batch.num_rows), pa.int64())).join(
                self.last.select(["mmsi", "time"]).rename_columns(["mmsi", "_last"]),
                "mmsi",
                join_type="left outer",
            ).sort_by("_row")
            after = pc.greater(joined["time"], joined["_last"])
            keep = pc.and_(keep, pc.fill_null(after, True))
        accepted = batch.filter(pc.fill_null(keep, False))
        accepted = accepted.sort_by([("mmsi", "ascending"), ("time", "ascending")])
        # One fix per vessel and time, as if the repeat had come in a later poll.
        mmsi = accepted["mmsi"].to_numpy()
        ms = accepted["time"].cast(pa.int64()).to_numpy()
        first = np.ones(len(ms), dtype=bool)
        first[1:] = (mmsi[1:] != mmsi[:-1]) | (ms[1:] != ms[:-1])
        accepted = accepted.filter(pa.array(first))
        self.dropped += batch.num_rows - accepted.num_rows
        return accepted

    def _ended(self, run: pa.Table) -> pa.ChunkedArray:
        """Rows of `run` whose vessel's last fix is `max_gap` or more behind the watermark."""
        if run.num_rows == 0:
            return pa.chunked_array([pa.array([], pa.bool_())])
        last = run.group_by("mmsi").aggregate([("time", "max")])
        cutoff = self.watermark - self.max_gap_ms
        stale = last.filter(pc.less_equal(last["time_max"].cast(pa.int64()), cutoff))
        return pc.is_in(run["mmsi"], value_set=stale["mmsi"])

    def _stays(self, fixes: pa.Table) -> pa.Table:
        return dggs_stream.stay_points(
            fixes,
            self.radius,
            self.min_duration,
            track="mmsi",
            max_gap=self.max_gap,
            resolution=self.port_resolution,
        )

    def _no_visits(self) -> pa.Table:
        return dggs_stream.track_cells(
            FIX_SCHEMA.empty_table(), self.lane_resolution, track="mmsi"
        )


def _resolution_of(ports: pa.Table) -> int:
    if ports.num_rows == 0:
        return PORT_RESOLUTION
    return dggs_stream.cell_resolution(ports["h3_index"][0].as_py())


def _name_ports(stays: pa.Table, ports: pa.Table) -> pa.Table:
    named = stays.join(ports, "h3_index", join_type="left outer")
    named = named.append_column("hours", pc.divide(named["duration"], 3_600.0))
    columns = ["mmsi", "port", "arrive", "depart", "hours", "fixes", "lon", "lat", "h3_index"]
    return named.select(columns).sort_by([("mmsi", "ascending"), ("arrive", "ascending")])


def _last_per_vessel(fixes: pa.Table) -> pa.Table:
    ordered = fixes.sort_by([("mmsi", "ascending"), ("time", "descending")])
    mmsi = ordered["mmsi"].to_pylist()
    first = [i for i in range(len(mmsi)) if i == 0 or mmsi[i] != mmsi[i - 1]]
    return ordered.take(first)


# --- Synthetic data -----------------------------------------------------------------

T0_MS = 1_767_225_600_000  # 2026-01-01T00:00:00Z
NORTH_HARBOUR = box_wkb(3.000, 51.990, 3.030, 52.010)
SOUTH_HARBOUR = box_wkb(3.380, 51.590, 3.410, 51.610)
HARBOURS = {"North Harbour": NORTH_HARBOUR, "South Harbour": SOUTH_HARBOUR}
BERTHS = {"North Harbour": (3.015, 52.000), "South Harbour": (3.395, 51.600)}
ANCHORAGE = (3.330, 51.660)  # off South Harbour, where ships wait for a berth


def synthetic_ais(vessels: int = 6, hours: float = 30.0, seed: int = 7) -> pa.Table:
    """
    A day and a bit of AIS fixes for `vessels` ships shuttling between two harbours 53 km
    apart: a fix every 15 minutes at berth or at anchor (within 60 m of where the ship
    lies), every 10 minutes underway at 10 to 14 knots, with a few hundred metres of
    drift across the lane. Ships bound for South Harbour wait at the anchorage for a
    berth for one to three hours. The last vessel goes silent for three hours on one
    crossing, past `MAX_GAP_S`. Times are jittered by up to 30 s.
    """
    rng = random.Random(seed)
    rows: List[Tuple[int, int, float, float]] = []
    end = T0_MS + int(hours * 3_600_000)
    for v in range(vessels):
        mmsi = 244_000_100 + v
        t = T0_MS + rng.randint(0, 4 * 3_600_000)
        at = "North Harbour" if v % 2 == 0 else "South Harbour"
        crossing = 0
        while t < end:
            t = _lie(rows, rng, mmsi, t, BERTHS[at], rng.uniform(2.0, 5.0))
            to = "South Harbour" if at == "North Harbour" else "North Harbour"
            dark = v == vessels - 1 and crossing == 0
            if to == "South Harbour":
                t = _sail(rows, rng, mmsi, t, BERTHS[at], ANCHORAGE, dark)
                t = _lie(rows, rng, mmsi, t, ANCHORAGE, rng.uniform(1.0, 3.0))
                t = _sail(rows, rng, mmsi, t, ANCHORAGE, BERTHS[to], False)
            else:
                t = _sail(rows, rng, mmsi, t, BERTHS[at], BERTHS[to], dark)
            at = to
            crossing += 1
    rows = [r for r in rows if r[1] < end]
    rows.sort(key=lambda r: (r[1], r[0]))
    mmsi, time, lon, lat = zip(*rows)
    return pa.table(
        {"mmsi": mmsi, "time": pa.array(time, FIX_SCHEMA.field("time").type),
         "lon": lon, "lat": lat},
        schema=FIX_SCHEMA,
    )


def _lie(rows, rng, mmsi, t, at, hours) -> int:
    """At berth or anchor for `hours`, a fix every 15 minutes."""
    until = t + int(hours * 3_600_000)
    while t < until:
        rows.append((mmsi, t + rng.randint(-30_000, 30_000), *_nudge(rng, at, 60.0)))
        t += 15 * 60_000
    return t


def _sail(rows, rng, mmsi, t, start, end, dark: bool) -> int:
    """From `start` to `end` at 10 to 14 knots, a fix every 10 minutes."""
    speed = rng.uniform(10.0, 14.0) * 1_852.0 / 3_600.0  # m/s
    duration_ms = int(_metres(start, end) / speed * 1_000)
    drift = rng.uniform(-400.0, 400.0)
    silent = (0.3 * duration_ms, 0.3 * duration_ms + 3 * 3_600_000) if dark else None
    step = 10 * 60_000
    for k in range(1, duration_ms // step + 1):
        elapsed = k * step
        if silent and silent[0] <= elapsed:
            break
        f = elapsed / duration_ms
        across = drift * math.sin(math.pi * f)  # off the straight line mid-crossing
        lon, lat = _offset(_lerp(start, end, f), across, start, end)
        rows.append((mmsi, t + elapsed + rng.randint(-30_000, 30_000), lon, lat))
    if silent:
        # Reappears three hours later, already in port: the gap is not drawn.
        return t + int(silent[1])
    return t + duration_ms


def _lerp(a, b, f):
    return (a[0] + (b[0] - a[0]) * f, a[1] + (b[1] - a[1]) * f)


def _metres(a, b) -> float:
    kx = 111_320.0 * math.cos(math.radians((a[1] + b[1]) / 2))
    return math.hypot((b[0] - a[0]) * kx, (b[1] - a[1]) * 110_540.0)


def _offset(p, metres, a, b):
    """`p` moved `metres` to the right of the direction from `a` to `b`."""
    kx = 111_320.0 * math.cos(math.radians(p[1]))
    dx, dy = (b[0] - a[0]) * kx, (b[1] - a[1]) * 110_540.0
    norm = math.hypot(dx, dy)
    return (p[0] + dy / norm * metres / kx, p[1] - dx / norm * metres / 110_540.0)


def _nudge(rng, p, metres):
    r, theta = metres * math.sqrt(rng.random()), rng.uniform(0, 2 * math.pi)
    kx = 111_320.0 * math.cos(math.radians(p[1]))
    return (p[0] + r * math.cos(theta) / kx, p[1] + r * math.sin(theta) / 110_540.0)


def batches_of(fixes: pa.Table, minutes: int) -> Iterable[pa.Table]:
    """`fixes` (sorted by time) cut into batches of `minutes`, as a feed would deliver."""
    ms = fixes["time"].cast(pa.int64())
    start = pc.min(ms).as_py()
    stop = pc.max(ms).as_py()
    width = minutes * 60_000
    while start <= stop:
        inside = pc.and_(pc.greater_equal(ms, start), pc.less(ms, start + width))
        yield fixes.filter(inside)
        start += width


def main() -> None:
    fixes = synthetic_ais()
    ports = port_cells(HARBOURS)
    calls = port_calls(fixes, ports)
    print(f"{fixes.num_rows} fixes from {len(set(fixes['mmsi'].to_pylist()))} vessels")
    print(f"\nPort calls and anchorage stays ({calls.num_rows}):")
    for c in calls.to_pylist():
        where = c["port"] or "at anchor"
        print(f"  {c['mmsi']}  {where:<14} {c['arrive']:%d %H:%M} to "
              f"{c['depart']:%d %H:%M}  {c['hours']:4.1f} h  {c['fixes']:3d} fixes")

    traffic = lane_traffic(fixes)
    pings = ping_counts(fixes)
    unseen = traffic.join(pings, "h3_index", join_type="left outer").filter(
        pc.is_null(pc.field("pings"))
    )
    print(f"\nLane traffic: {traffic.num_rows} cells crossed, {pings.num_rows} with a fix; "
          f"{unseen.num_rows} cells have transits but no fix")
    for row in traffic.slice(0, 5).to_pylist():
        print(f"  {row['h3_index']:x}  {row['vessel_hours']:5.2f} vessel-hours  "
              f"{row['transits']} transits  {row['vessels']} vessels")

    streams = VesselStreams(ports)
    visits, streamed = [], []
    for batch in batches_of(fixes, 30):
        v, c = streams.update(batch)
        visits.append(v)
        streamed.append(c)
    streamed.append(streams.flush())
    same = pa.concat_tables(streamed).sort_by([("mmsi", "ascending"), ("arrive", "ascending")])
    print(f"\nStreamed in 30-minute batches: {same.num_rows} calls, "
          f"{'equal to' if same.equals(calls) else 'DIFFERENT from'} the batch run")


if __name__ == "__main__":
    main()
