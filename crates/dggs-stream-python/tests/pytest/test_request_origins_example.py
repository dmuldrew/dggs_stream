"""Tests of examples/streaming/request_origins.py: no address leaves the first step, default
positions are dropped, and rates are requests over the raster's residents."""

from __future__ import annotations

import ipaddress
import sys
from pathlib import Path

import pytest

pa = pytest.importorskip("pyarrow")
pytest.importorskip("polars")

EXAMPLES = Path(__file__).resolve().parents[4] / "examples" / "streaming"
sys.path.insert(0, str(EXAMPLES))

import request_origins as ro  # noqa: E402


def request(ip, time=0):
    return {"ip": ip, "time": time}


def test_locating_drops_addresses_and_counts_what_it_leaves_out():
    seen = []

    def lookup(address):
        seen.append(address)
        return {"192.0.2.1": ro.Location(1.0, 2.0, 5000.0),
                "192.0.2.2": ro.Location(-97.822, 37.751, 1_000_000.0)}.get(address)

    skipped = ro.Skipped()
    out = ro.locate(
        [request("192.0.2.1", 7), request("::ffff:192.0.2.1", 8), request("192.0.2.2"),
         request("198.51.100.9"), request("not an address")],
        lookup, ro.DefaultLocations(), skipped,
    )
    assert out.to_pydict() == {"time": [7, 8], "lon": [1.0, 1.0], "lat": [2.0, 2.0],
                               "radius_m": [5000.0, 5000.0]}
    assert skipped == ro.Skipped(malformed=1, unknown=1, default=1)
    assert seen[1] == "192.0.2.1"


def test_wide_positions_shared_by_many_networks_are_defaults():
    defaults = ro.DefaultLocations(known=(), min_networks=3)
    wide, city = ro.Location(10.0, 50.0, 500_000.0), ro.Location(11.0, 51.0, 20_000.0)

    def learn(address, location):
        defaults.learn(ipaddress.ip_address(address), location)

    for host in range(9):
        learn(f"10.1.0.{host}", wide)
    for network in range(9):
        learn(f"10.{network}.0.1", city)
    learn("2001:db8::1", wide)
    assert defaults.found == []
    learn("10.2.0.1", wide)
    assert defaults.found == [(10.0, 50.0)]
    assert defaults.is_default(wide) and not defaults.is_default(city)


def test_a_default_found_late_in_a_batch_is_dropped_from_all_of_it():
    skipped = ro.Skipped()
    log = [request(f"10.{i}.0.1") for i in range(50, 100)]
    out = ro.locate(log, ro.demo_lookup, ro.DefaultLocations(), skipped)
    assert out.num_rows == 0 and skipped.default == 50


def test_batches_add_up_to_one_run_and_every_request_is_accounted_for():
    log = ro.synthetic_requests(6000)
    split, whole = ro.OriginCounts(), ro.OriginCounts()
    skipped, defaults = ro.Skipped(), ro.DefaultLocations()
    for start in range(0, len(log), 1000):
        split.add(ro.locate(log[start : start + 1000], ro.demo_lookup, defaults, skipped))
    whole.add(ro.locate(log, ro.demo_lookup, ro.DefaultLocations(), ro.Skipped()))
    a, b = split.cells(), whole.cells()
    assert a["h3_index"].to_pylist() == b["h3_index"].to_pylist()
    assert a["requests"].to_pylist() == pytest.approx(b["requests"].to_pylist(), rel=1e-9)
    left_out = skipped.malformed + skipped.unknown + skipped.default
    assert sum(a["requests"].to_pylist()) == pytest.approx(len(log) - left_out, rel=1e-9)

    narrow = ro.OriginCounts(max_radius_m=30_000.0)
    located = ro.locate(log, ro.demo_lookup, ro.DefaultLocations(), ro.Skipped())
    narrow.add(located)
    assert narrow.too_wide == sum(r > 30_000 for r in located["radius_m"].to_pylist()) > 0


def test_rates_are_requests_over_the_rasters_residents(tmp_path):
    raster = tmp_path / "population.tif"
    ro.write_population(raster)
    population = ro.population_per_cell(str(raster))
    # Pixels are split between cells, so no one is lost: 90 by 70 pixels of 300, plus
    # 25,000 for each pixel at a city.
    people = sum(population["residents"].to_pylist())
    assert (people - 90 * 70 * 300) % 25_000 == pytest.approx(0, abs=1) or (
        people - 90 * 70 * 300) % 25_000 == pytest.approx(25_000, abs=1)

    cells = population["h3_index"].to_pylist()[:3]
    requests = pa.table({"h3_index": pa.array([*cells, 1], pa.uint64()),
                         "requests": [30.0, 5.0, 60.0, 99.0]})
    residents = pa.table({"h3_index": pa.array(cells, pa.uint64()),
                          "residents": [2000.0, 2000.0, 900.0]})
    got = ro.per_thousand_residents(requests, residents)
    assert got.to_pylist() == [{"h3_index": cells[0], "requests": 30.0, "residents": 2000.0,
                                "requests_per_1000": 15.0}]


def test_the_demo_runs(capsys):
    ro.main()
    out = capsys.readouterr().out
    assert "(5.75, 52.25)" in out and "per 1,000" in out and "10." not in out.split("rates:")[0]
