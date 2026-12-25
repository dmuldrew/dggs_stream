"""
Where website requests come from: request logs geolocated by IP address, aggregated per
cell without keeping an address, and set against the population.

Per batch of the log:

1. `locate` looks each address up in a database you supply (`maxmind_lookup` opens a
   GeoLite2 or GeoIP2 City file; any function from an address to a `Location` will do) and
   returns the requests with a position and accuracy radius *instead of* the address.
2. `DefaultLocations` drops the positions databases give addresses they cannot place, such
   as the middle of a country. Left in, they make one cell the busiest on the map.
3. `OriginCounts` spreads each request over its accuracy radius with
   `points_to_cells(accuracy=...)` and adds up mergeable partial states, so a city-level
   position does not claim to be a street corner.

`per_thousand_residents` then joins a population raster on the cell id. What to know before
publishing such a map:

- **An address is not a person's position.** A VPN or proxy places its users at its exit,
  often a data centre in another country, and mobile carriers send whole regions through a
  few gateways. Filter hosting networks if your database marks them, drop radii too wide to
  say anything (`max_radius_m`), and use coarse cells.
- **Requests are not people.** One client can send thousands, and many can share one
  address. `min_requests` is therefore a floor on noise, not a guarantee of anonymity: count
  distinct clients (`rollup_k_anonymous`) if you need one, before the address is dropped.
- **Publish only cells above a minimum**, here `min_requests` and `min_residents`. A rate
  over a handful of residents is noise, and points at them.
- **The database has a licence.** GeoLite2, for one, needs an account and asks for
  attribution wherever its data is shown; check the terms on redistribution and on how old
  a copy may be, for the database you use.
- IP addresses are personal data in many places, so this drops them in the first step.
  Records whose address is malformed or unknown are counted, not logged.

The demo uses invented logs, a lookup over private addresses and a made-up population
raster: `python request_origins.py`. Needs pyarrow, polars and `dggs_stream`.
"""

from __future__ import annotations

import ipaddress
import random
import struct
import tempfile
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, NamedTuple, Optional, Set, Tuple

import pyarrow as pa

import dggs_stream

RESOLUTION = 5  # H3 cells of about 250 km²: finer than most city-level positions
MAX_RADIUS_M = 100_000.0
MIN_REQUESTS = 20.0
MIN_RESIDENTS = 1_000.0


class Location(NamedTuple):
    """What a database knows about an address: a position and its accuracy radius."""

    lon: float
    lat: float
    radius_m: float


Lookup = Callable[[str], Optional[Location]]


def maxmind_lookup(path: str) -> Lookup:
    """A lookup in a MaxMind City database (`pip install geoip2`), whose radii are in km."""
    import geoip2.database  # type: ignore
    import geoip2.errors  # type: ignore

    reader = geoip2.database.Reader(path)

    def lookup(address: str) -> Optional[Location]:
        try:
            found = reader.city(address).location
        except geoip2.errors.AddressNotFoundError:
            return None
        if found.longitude is None or found.latitude is None or found.accuracy_radius is None:
            return None
        return Location(found.longitude, found.latitude, found.accuracy_radius * 1000.0)

    return lookup


# Positions MaxMind databases have given addresses known only to be in the United States.
KNOWN_DEFAULTS = ((-97.822, 37.751), (-97.0, 38.0))


@dataclass
class DefaultLocations:
    """
    Positions that stand for "unknown": the `known` ones, and any that `min_networks`
    networks (/16, or /32 for IPv6) share with a radius of at least `min_radius_m`. A real
    city has many networks too, but a radius of tens of kilometres.

    Networks are remembered only until their position is found out, as a set per position
    for the wide radii, so nothing identifies a client.
    """

    known: Iterable[Tuple[float, float]] = KNOWN_DEFAULTS
    min_networks: int = 20
    min_radius_m: float = 200_000.0
    _defaults: Set[Tuple[float, float]] = field(init=False, repr=False)
    _networks: Dict[Tuple[float, float], Set[int]] = field(
        default_factory=lambda: defaultdict(set), init=False, repr=False
    )

    def __post_init__(self) -> None:
        self._defaults = {self._key(lon, lat) for lon, lat in self.known}

    @staticmethod
    def _key(lon: float, lat: float) -> Tuple[float, float]:
        return round(lon, 3), round(lat, 3)

    @property
    def found(self) -> List[Tuple[float, float]]:
        """The positions treated as defaults so far."""
        return sorted(self._defaults)

    def learn(self, address: Any, location: Location) -> None:
        """Note which network was given a wide `location`."""
        key = self._key(location.lon, location.lat)
        if location.radius_m < self.min_radius_m or key in self._defaults:
            return
        networks = self._networks[key]
        # The version keeps an IPv4 and an IPv6 prefix of the same bits apart.
        prefix = int(address) >> (16 if address.version == 4 else 96)
        networks.add(prefix * 2 + (address.version == 6))
        if len(networks) >= self.min_networks:
            self._defaults.add(key)
            del self._networks[key]

    def is_default(self, location: Location) -> bool:
        return self._key(location.lon, location.lat) in self._defaults


@dataclass
class Skipped:
    """Requests left out, by reason."""

    malformed: int = 0
    unknown: int = 0
    default: int = 0


def locate(
    requests: Iterable[Dict[str, Any]],
    lookup: Lookup,
    defaults: DefaultLocations,
    skipped: Skipped,
) -> pa.Table:
    """
    The requests of a batch that have a usable position, as `time`, `lon`, `lat` and
    `radius_m`. The address goes no further than this function.

    The whole batch is looked up before any default is dropped, so a position found out
    late in the batch is dropped from all of it. Batches already counted keep theirs: run
    the first day through `DefaultLocations.learn` beforehand if that matters.
    """
    located = []
    for request in requests:
        try:
            address = ipaddress.ip_address(request["ip"])
        except ValueError:
            skipped.malformed += 1
            continue
        if address.version == 6 and address.ipv4_mapped is not None:
            address = address.ipv4_mapped
        location = lookup(str(address))
        if location is None:
            skipped.unknown += 1
            continue
        defaults.learn(address, location)
        located.append((request["time"], location))
    kept = [(time, at) for time, at in located if not defaults.is_default(at)]
    skipped.default += len(located) - len(kept)
    return pa.table(
        {
            "time": pa.array([time for time, _ in kept], pa.int64()),
            "lon": pa.array([at.lon for _, at in kept], pa.float64()),
            "lat": pa.array([at.lat for _, at in kept], pa.float64()),
            "radius_m": pa.array([at.radius_m for _, at in kept], pa.float64()),
        }
    )


@dataclass
class OriginCounts:
    """Requests per cell, as mergeable partial states of the batches added so far."""

    resolution: int = RESOLUTION
    max_radius_m: float = MAX_RADIUS_M
    too_wide: int = 0
    _partials: List[pa.Table] = field(default_factory=list, repr=False)

    def add(self, located: pa.Table) -> None:
        cells = dggs_stream.points_to_cells(
            located,
            self.resolution,
            accuracy="radius_m",
            accuracy_model="exact",
            max_accuracy=self.max_radius_m,
            columns=["resolution", "h3_index"],
            partial=True,
        )
        self.too_wide += int(cells.schema.metadata[b"skipped_points"])
        self._partials.append(cells)

    def cells(self, min_requests: Optional[float] = None) -> pa.Table:
        """`h3_index` and `requests`, the expected number of requests from each cell."""
        merged = dggs_stream.merge_partials(
            self._partials, categorical=False, columns=["h3_index", "count"],
            min_count=min_requests,
        )
        return merged.rename_columns(["h3_index", "requests"])


def population_per_cell(raster: str, resolution: int = RESOLUTION) -> pa.Table:
    """`h3_index` and `residents`, splitting a raster of people per pixel by area."""
    cells = dggs_stream.read_raster(raster, resolution, transfer="overlay", mass_preserve=True)
    return cells.select("h3_index", "sum").rename({"sum": "residents"}).to_arrow()


def per_thousand_residents(
    requests: pa.Table,
    population: pa.Table,
    min_requests: float = MIN_REQUESTS,
    min_residents: float = MIN_RESIDENTS,
) -> pa.Table:
    """The cells with enough of both, with `requests_per_1000`, highest first."""
    import pyarrow.compute as pc

    joined = requests.join(population, "h3_index", join_type="inner").combine_chunks()
    enough = pc.and_(
        pc.greater_equal(joined["requests"], min_requests),
        pc.greater_equal(joined["residents"], min_residents),
    )
    joined = joined.filter(enough)
    rate = pc.multiply(pc.divide(joined["requests"], joined["residents"]), 1000.0)
    return joined.append_column("requests_per_1000", rate).sort_by(
        [("requests_per_1000", "descending"), ("h3_index", "ascending")]
    )


# -- the demo ----------------------------------------------------------------------------

# Second octet of a 10.x.0.0/16 network -> where the demo's database places it. Networks
# not listed get the default position in the middle of the map; 10.255.0.0/16 is unknown.
_CITIES = {
    **{i: Location(4.90, 52.37, 10_000.0) for i in range(0, 6)},
    **{i: Location(4.48, 51.92, 20_000.0) for i in range(6, 9)},
    9: Location(5.12, 52.09, 5_000.0),
    10: Location(6.57, 53.22, 50_000.0),
}
DEMO_DEFAULT = Location(5.75, 52.25, 300_000.0)


def demo_lookup(address: str) -> Optional[Location]:
    network = int(address.split(".")[1])
    return None if network == 255 else _CITIES.get(network, DEMO_DEFAULT)


def synthetic_requests(n: int = 20_000, seed: int = 5) -> List[Dict[str, Any]]:
    """Log records with private addresses: most from the cities, a third unplaceable."""
    rng = random.Random(seed)
    records = []
    for i in range(n):
        network = rng.choice([*range(0, 11), *range(0, 11), *range(50, 60), 255])
        if network >= 50 and network != 255:
            network = rng.randrange(50, 100)
        address = f"10.{network}.{rng.randrange(256)}.{rng.randrange(256)}"
        records.append({"time": 1_767_225_600_000 + i * 100, "ip": address, "path": "/"})
    records[7]["ip"] = "-"
    return records


def write_population(path: Path) -> None:
    """A GeoTIFF of people per 0.05° pixel over the demo's area, dense at the cities."""
    west, north, size, width, height = 3.0, 54.0, 0.05, 90, 70
    values = []
    for row in range(height):
        for column in range(width):
            lon, lat = west + (column + 0.5) * size, north - (row + 0.5) * size
            near = sum(1.0 for at in set(_CITIES.values())
                       if abs(at.lon - lon) < 0.15 and abs(at.lat - lat) < 0.1)
            values.append(300.0 + 25_000.0 * near)
    tags = [  # tag, type (3 SHORT, 4 LONG, 12 DOUBLE), values
        (256, 3, [width]), (257, 3, [height]), (258, 3, [32]), (259, 3, [1]), (262, 3, [1]),
        (273, 4, [0]), (277, 3, [1]), (278, 3, [height]), (279, 4, [4 * len(values)]),
        (339, 3, [3]), (33550, 12, [size, size, 0.0]),
        (33922, 12, [0.0, 0.0, 0.0, west, north, 0.0]),
        (34735, 3, [1, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326]),
    ]
    extra_at = 8 + 2 + 12 * len(tags) + 4
    extra = b""
    packed = [struct.pack(f"<{len(v)}{ {3: 'H', 4: 'I', 12: 'd'}[t] }", *v) for _, t, v in tags]
    data_at = extra_at + sum(len(p) for p in packed if len(p) > 4)
    entries = b""
    for (tag, kind, items), data in zip(tags, packed):
        if tag == 273:
            data = struct.pack("<I", data_at)
        if len(data) > 4:
            data, extra = struct.pack("<I", extra_at + len(extra)), extra + data
        entries += struct.pack("<HHI", tag, kind, len(items)) + data.ljust(4, b"\0")
    path.write_bytes(
        b"II*\0" + struct.pack("<IH", 8, len(tags)) + entries + struct.pack("<I", 0) + extra
        + struct.pack(f"<{len(values)}f", *values)
    )


def main() -> None:
    defaults, skipped, counts = DefaultLocations(), Skipped(), OriginCounts()
    log = synthetic_requests()
    for start in range(0, len(log), 5_000):
        counts.add(locate(log[start : start + 5_000], demo_lookup, defaults, skipped))
    with tempfile.TemporaryDirectory() as directory:
        raster = Path(directory) / "population.tif"
        write_population(raster)
        population = population_per_cell(str(raster))
    print(f"default positions left out: {defaults.found}")
    print(f"requests left out: {skipped}, radius too wide: {counts.too_wide}")
    top = per_thousand_residents(counts.cells(), population)
    print(f"{top.num_rows} cells with enough requests and residents; the highest rates:")
    for row in top.slice(0, 8).to_pylist():
        print(
            f"  {row['h3_index']:x}  {row['requests']:8.1f} requests "
            f"{row['residents']:10.0f} residents  {row['requests_per_1000']:6.2f} per 1,000"
        )


if __name__ == "__main__":
    main()
