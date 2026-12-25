"""
Fingerprints of places from windowed cell aggregates: who comes when, for how long, from
where, and how often they return.

The work is split so that device traces never leave the first step:

1. `WindowAggregates.add_day` runs where the traces are, once per window of the feed. It
   finds the stays of each device, and keeps only sums per cell: points per hour of the
   week, the durations' mergeable state, stays per origin cell, and visits with how many of
   them were a device's first. To tell a first visit it remembers one salted hash per
   device and place; the salt lives as long as the object and is never written out.
2. `fingerprints` takes those sums only. It adds up the windows, joins the cells of each
   site, and calls `cell_fingerprints`, which leaves out sites with too few visitors and
   folds rare origins together.

Hours are local to each site: the time zone comes from the site's entry, so 9 in the morning
in New York and in Paris fall in the same bin.

The hour profiles then compare places: `most_similar` pairs each site with the one whose
week looks most like its own.

`synthetic_visits` makes four weeks of positions around five invented places, so
`python site_fingerprints.py` runs without data. Needs pyarrow, numpy and `dggs_stream`.
"""

from __future__ import annotations

import hashlib
import random
import secrets
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterator, List, Sequence, Set, Tuple
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.compute as pc

import dggs_stream

RESOLUTION = 9  # cells of about 0.1 km²
ORIGIN_RESOLUTION = 5  # about 250 km²: a district, not a home
STAY_RADIUS_M = 80.0
MIN_STAY_S = 300
MAX_GAP_S = 3600
MIN_VISITORS = 10


@dataclass(frozen=True)
class Site:
    """A place, by its position and time zone."""

    name: str
    lon: float
    lat: float
    zone: str

    @property
    def cell(self) -> int:
        cell = dggs_stream.lonlat_to_cell(self.lon, self.lat, RESOLUTION)
        assert cell is not None
        return cell


SITES = (
    Site("Paris office", 2.2400, 48.8920, "Europe/Paris"),
    Site("Paris nightclub", 2.3320, 48.8830, "Europe/Paris"),
    Site("New York office", -73.9850, 40.7550, "America/New_York"),
    Site("New York nightclub", -73.9930, 40.7220, "America/New_York"),
    Site("Quiet chapel", 2.6000, 48.7000, "Europe/Paris"),
)

# Local days (0 = Monday) and hours of arrival, minutes stayed, regulars and passers-by.
_HABITS = {
    "office": (range(0, 5), (8, 10), (400, 520), 30, 5),
    "nightclub": (range(4, 6), (21, 23), (120, 240), 8, 60),
    "chapel": (range(6, 7), (10, 11), (40, 60), 3, 0),
}


def synthetic_visits(seed: int = 11, weeks: int = 4) -> Iterator[pa.Table]:
    """Positions of devices visiting `SITES`, one table per UTC day, in time order."""
    rng = random.Random(seed)
    monday = datetime(2026, 3, 2)
    rows: List[Tuple[datetime, str, float, float, float, float]] = []
    for site in SITES:
        days, arrivals, minutes, regulars, passers = _HABITS[site.name.split()[-1]]
        homes: Dict[str, Tuple[float, float]] = {}
        for week in range(weeks):
            for day in days:
                people = [f"{site.name}/{i}" for i in range(regulars) if rng.random() < 0.8]
                people += [f"{site.name}/{week}-{day}-{i}" for i in range(passers)]
                for person in people:
                    home = homes.setdefault(
                        person,
                        (site.lon + rng.choice([0.0, 0.0, 0.25]) + rng.uniform(-0.03, 0.03),
                         site.lat + rng.uniform(-0.03, 0.03)),
                    )
                    local = monday + timedelta(
                        weeks=week, days=day, minutes=rng.randint(arrivals[0] * 60,
                                                                  arrivals[1] * 60)
                    )
                    start = local.replace(tzinfo=ZoneInfo(site.zone)).astimezone(timezone.utc)
                    for minute in range(0, rng.randint(*minutes), 5):
                        rows.append((
                            start + timedelta(minutes=minute),
                            person,
                            site.lon + rng.uniform(-0.0003, 0.0003),
                            site.lat + rng.uniform(-0.0002, 0.0002),
                            *home,
                        ))
    rows.sort()
    columns = list(zip(*rows))
    table = pa.table(
        {
            "time": pa.array(columns[0], pa.timestamp("ms", tz="UTC")),
            "device": pa.array(columns[1], pa.string()),
            **{name: pa.array(columns[i], pa.float64())
               for i, name in enumerate(("lon", "lat", "home_lon", "home_lat"), start=2)},
        }
    )
    days_of = pc.floor_temporal(table["time"], unit="day")
    for day in pc.unique(days_of).to_pylist():
        yield table.filter(pc.equal(days_of, pa.scalar(day, days_of.type)))


def _stays(fixes: pa.Table, **options: Any) -> Any:
    return dggs_stream.stay_points(
        fixes, STAY_RADIUS_M, MIN_STAY_S, track=["device", "home_lon", "home_lat"],
        max_gap=MAX_GAP_S, resolution=RESOLUTION, **options,
    )


@dataclass
class WindowAggregates:
    """
    Sums per cell of the windows added so far. The fields that start with `_` are the
    operator's own state: fixes of stays still going on, and the hashes. They are never
    exported, and `finish` drops them.
    """

    sites: Sequence[Site] = SITES
    hours: List[pa.Table] = field(default_factory=list)
    dwell: List[pa.Table] = field(default_factory=list)
    origins: "Counter[Tuple[int, int]]" = field(default_factory=Counter)
    visits: "Counter[int]" = field(default_factory=Counter)
    first_visits: "Counter[int]" = field(default_factory=Counter)
    _pending: Any = field(default=None, repr=False)
    _salt: bytes = field(default_factory=lambda: secrets.token_bytes(16), repr=False)
    _known: Set[bytes] = field(default_factory=set, repr=False)

    def _zone(self, lon: float) -> str:
        """The zone of the nearest site; use a time zone map for points anywhere."""
        return min(self.sites, key=lambda s: abs(s.lon - lon)).zone

    def add_day(self, fixes: pa.Table) -> None:
        """Add one window of the feed. A stay that crosses its end counts once it is over."""
        zones = pa.array([self._zone(x) for x in fixes["lon"].to_pylist()])
        hour = dggs_stream.hour_of_week(fixes["time"], timezone=zones)
        self.hours.append(
            dggs_stream.points_to_cells(
                fixes.append_column("hour", hour), RESOLUTION,
                value="hour", kind="categorical", partial=True,
            )
        )

        if self._pending is not None:
            fixes = pa.concat_tables([self._pending, fixes])
        stays, self._pending = _stays(fixes, pending=True)
        # A run silent for longer than MAX_GAP_S is over, though its device sends no more.
        now = pc.max(fixes["time"])
        last = self._pending.group_by("device").aggregate([("time", "max")])
        over = last.filter(pc.less(last["time_max"], pc.subtract(now, timedelta(seconds=MAX_GAP_S))))
        gone = pc.is_in(self._pending["device"], over["device"].combine_chunks())
        ended = _stays(self._pending.filter(gone))
        self._pending = self._pending.filter(pc.invert(gone))
        self._add_stays(pa.concat_tables([stays, ended]))

    def finish(self) -> None:
        """At the end of the feed: count the stays still open, and drop the private state."""
        if self._pending is not None:
            self._add_stays(_stays(self._pending))
        self._pending = None
        self._known.clear()
        self._salt = b""

    def _add_stays(self, stays: pa.Table) -> None:
        if not stays.num_rows:
            return
        self.dwell.append(
            dggs_stream.points_to_cells(
                stays, RESOLUTION, value="duration", quantiles="p25,p50,p75", partial=True
            )
        )
        for row in stays.select(["device", "home_lon", "home_lat", "h3_index"]).to_pylist():
            # A device in two cells of one site is still one visitor of it.
            cell = row["h3_index"]
            site = site_of_cells(self.sites, [cell]).get(cell)
            cell = site.cell if site else cell
            origin = dggs_stream.lonlat_to_cell(row["home_lon"], row["home_lat"],
                                                ORIGIN_RESOLUTION)
            self.origins[cell, origin] += 1
            self.visits[cell] += 1
            seen = hashlib.blake2b(f"{cell}/{row['device']}".encode(), key=self._salt,
                                   digest_size=8).digest()
            if seen not in self._known:
                self._known.add(seen)
                self.first_visits[cell] += 1


def site_of_cells(sites: Sequence[Site], cells: Sequence[int]) -> Dict[int, Site]:
    """Each cell's site: the site whose own cell it is, or one next to it."""
    out = {}
    for cell in cells:
        lon, lat = dggs_stream.cell_to_lng(cell), dggs_stream.cell_to_lat(cell)
        nearest = min(sites, key=lambda s: (s.lon - lon) ** 2 + (s.lat - lat) ** 2)
        if abs(nearest.lon - lon) < 0.005 and abs(nearest.lat - lat) < 0.005:
            out[cell] = nearest
    return out


def fingerprints(aggregates: WindowAggregates, min_visitors: int = MIN_VISITORS) -> pa.Table:
    """One fingerprint per site, from the cell sums alone."""
    cells = set(aggregates.visits)
    for table in aggregates.hours:
        cells.update(table["h3_index"].to_pylist())
    sites = site_of_cells(aggregates.sites, sorted(cells))

    def merged(tables: List[pa.Table], **options) -> pa.Table:
        """The windows' states joined per site: a site's cells take the id of its own cell,
        so that `merge_partials` adds them up, quantiles included."""
        rows = pa.concat_tables(
            t.select(["resolution", "h3_index", "partial_state"]) for t in tables
        )
        rows = rows.filter(pc.is_in(rows["h3_index"], pa.array(list(sites), pa.uint64())))
        ids = [sites[c].cell for c in rows["h3_index"].to_pylist()]
        return dggs_stream.merge_partials(
            rows.set_column(1, "h3_index", pa.array(ids, pa.uint64())), **options
        )

    def table(counts: Dict[str, "Counter"]) -> pa.Table:
        keys = sorted({key for counter in counts.values() for key in counter})
        return pa.table({
            "h3_index": pa.array([k[0] for k in keys], pa.uint64()),
            "origin": pa.array([k[1] for k in keys], pa.uint64()),
            **{name: [counter[k] for k in keys] for name, counter in counts.items()},
        })

    origins: "Counter[Tuple[int, int]]" = Counter()
    for (cell, origin), n in aggregates.origins.items():
        if cell in sites:
            origins[sites[cell].cell, origin] += n
    visits: "Counter[Tuple[int, int]]" = Counter()
    visitors: "Counter[Tuple[int, int]]" = Counter()
    for cell, site in sites.items():
        visits[site.cell, 0] += aggregates.visits[cell]
        visitors[site.cell, 0] += aggregates.first_visits[cell]
    out = dggs_stream.cell_fingerprints(
        merged(aggregates.hours, categorical=True),
        dwell=merged(aggregates.dwell, quantiles="p25,p50,p75"),
        origins=table({"count": origins}),
        visits=table({"visits": visits, "visitors": visitors}),
        min_count=min_visitors,
        by="h3_index",
    )
    names = {site.cell: site.name for site in aggregates.sites}
    return out.add_column(
        0, "site", pa.array([names[c] for c in out["h3_index"].to_pylist()], pa.string())
    )


def similarity(a: Sequence[float], b: Sequence[float]) -> float:
    """How alike two hour profiles are: 1 for the same shape, 0 for no hour in common."""
    dot = sum(x * y for x, y in zip(a, b))
    return dot / (sum(x * x for x in a) * sum(y * y for y in b)) ** 0.5


def most_similar(prints: pa.Table) -> Dict[str, Tuple[str, float]]:
    """For each site, the other site with the most similar week."""
    hours = dict(zip(prints["site"].to_pylist(), prints["hours"].to_pylist()))
    return {
        name: max(((other, similarity(h, hours[other])) for other in hours if other != name),
                  key=lambda pair: pair[1])
        for name, h in hours.items()
    }


def main() -> None:
    aggregates = WindowAggregates()
    for day in synthetic_visits():
        aggregates.add_day(day)
    aggregates.finish()
    prints = fingerprints(aggregates)
    days = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
    similar = most_similar(prints)
    for row in prints.to_pylist():
        busiest = max(range(168), key=lambda h: row["hours"][h])
        origins = ", ".join(
            f"{o['share']:.0%} {'elsewhere' if o['origin'] is None else format(o['origin'], 'x')}"
            for o in row["origins"]
        )
        other, score = similar[row["site"]]
        print(
            f"{row['site']}: busiest {days[busiest // 24]} {busiest % 24:02}:00, "
            f"median stay {row['dwell_p50'] / 60:.0f} min, "
            f"{row['repeat_rate']:.0%} of visits are returns\n"
            f"  from {origins}\n"
            f"  week most like {other} ({score:.2f})"
        )
    left_out = {s.name for s in SITES} - set(prints["site"].to_pylist())
    print(f"left out, fewer than {MIN_VISITORS} visitors: {', '.join(sorted(left_out))}")


if __name__ == "__main__":
    main()
