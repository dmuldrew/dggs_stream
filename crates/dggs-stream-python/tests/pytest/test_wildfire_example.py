"""
Tests of the streaming enrichment worked example (examples/streaming/wildfire_*.py): the
lookup table conserves what the rasters hold, the per-batch context equals
`enrich_points`, and the Flink job's alerts and exposure counts equal the same queries
over the pings enriched in one batch.
"""

from __future__ import annotations

import calendar
import datetime as dt
import json
import math
import random
import sys
from collections import defaultdict
from pathlib import Path

import pytest

pa = pytest.importorskip("pyarrow")
pytest.importorskip("polars")

import dggs_stream  # noqa: E402
from conftest import write_geotiff  # noqa: E402

EXAMPLES = Path(__file__).resolve().parents[4] / "examples" / "streaming"
sys.path.insert(0, str(EXAMPLES))

import wildfire_lookup as wl  # noqa: E402

T0 = 1_767_225_600_000  # 2026-01-01T00:00:00Z, in ms
WEST, NORTH = -120.0, 39.0
HAZARD_PIXEL, POP_PIXEL = 0.0025, 0.001  # about 270 m and 100 m
POP_COLUMNS = 130  # the population raster reaches 0.03° east of the hazard map


def hazard_class(c, r):
    """A town (non-burnable) in the west, a lake, then hazard rising to the east."""
    if c < 8 and r < 10:
        return 6
    if 14 <= c < 18 and 20 <= r < 24:
        return 7
    return min(5, 1 + (c + r // 3) // 8)


def people(c, r):
    return 40.0 if c < 20 and r < 25 else (0.0 if 35 <= c < 45 and 50 <= r < 60 else 1.5)


@pytest.fixture(scope="module")
def rasters(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("wildfire")
    hazard, population = tmp / "whp.tif", tmp / "pop.tif"
    write_geotiff(hazard, 40, 30, hazard_class, dtype="u8", origin=(WEST, NORTH),
                  pixel=HAZARD_PIXEL, photometric=3)
    write_geotiff(population, POP_COLUMNS, 75, people, origin=(WEST, NORTH), pixel=POP_PIXEL)
    return str(hazard), str(population), tmp


@pytest.fixture(scope="module")
def lookup(rasters):
    hazard, population, tmp = rasters
    path = str(tmp / "wildfire_cells.parquet")
    return wl.build_lookup(hazard, population, path), path


def pings(n=1_200, minutes=3, seed=11):
    """Devices over the hazard map and a little past its eastern edge, where only the
    population raster reaches."""
    rng = random.Random(seed)
    out = []
    for i in range(n):
        out.append(
            {
                "device": rng.randrange(30),
                "ts": T0 + int(i * minutes * 60_000 / n) + rng.randint(-2_000, 2_000),
                "lon": WEST + rng.uniform(0.002, 0.115),
                "lat": NORTH - rng.uniform(0.002, 0.073),
                "acc": rng.choice([None, 8.0, 30.0, 400.0, 1_500.0]),
            }
        )
    return out


def test_lookup_conserves_people_and_class_shares(rasters, lookup):
    cells, _ = lookup
    assert cells.column("h3_index").null_count == 0
    assert len(set(cells.column("h3_index").to_pylist())) == cells.num_rows
    # Mass-preserving overlay: the cells hold every person in the raster.
    total = sum(people(c, r) for r in range(75) for c in range(POP_COLUMNS))
    assert sum(v or 0.0 for v in cells.column("people").to_pylist()) == pytest.approx(total, rel=1e-9)
    # high_hazard is the share of classes 4 and 5 in each cell's histogram.
    columns = ("histogram", "high_hazard", "hazard_mapped")
    for hist, high, mapped in zip(*(cells.column(c).to_pylist() for c in columns)):
        if hist is None:
            assert high is None and mapped == 0.0
            continue
        assert mapped == 1.0
        shares = json.loads(hist)
        assert high == pytest.approx(shares.get("4", 0.0) + shares.get("5", 0.0), abs=1e-12)
        assert 0.0 <= high <= 1.0 + 1e-9
    # Cells on class boundaries get each class's share, not the class at their centre.
    mixed = [h for h in cells.column("histogram").to_pylist() if h and len(json.loads(h)) > 1]
    assert len(mixed) > 100


def test_context_matches_enrich_points(lookup):
    cells, path = lookup
    recs = pings(n=400)
    cols = {k: [r[k] for r in recs] for k in ("lon", "lat", "acc")}
    got = wl.HazardLookup.from_parquet(path).context(cols["lon"], cols["lat"], cols["acc"])
    assert got.column_names == list(wl.CONTEXT_COLUMNS)
    want = dggs_stream.enrich_points(
        pa.table(cols), cells, columns=["high_hazard", "histogram", "majority_class", "people"],
        accuracy="acc",
    )
    assert got.column("high_hazard").to_pylist() == want.column("high_hazard").to_pylist()
    assert got.column("hazard_class").to_pylist() == want.column("majority_class").to_pylist()
    assert got.column("people").to_pylist() == want.column("people").to_pylist()
    # Coverage is of the hazard map alone: what enrich_points reports against its cells.
    hazard_cells = cells.filter(pa.compute.is_valid(cells.column("histogram")))
    on_map = dggs_stream.enrich_points(
        pa.table(cols), hazard_cells, columns=["high_hazard"], accuracy="acc", coverage="coverage"
    )
    for g, w in zip(got.column("coverage").to_pylist(), on_map.column("coverage").to_pylist()):
        assert g == pytest.approx(w, rel=1e-12, abs=1e-15)
    assert any(0.0 < c < 1.0 for c in got.column("coverage").to_pylist())


def test_coverage_counts_only_the_hazard_map(lookup):
    _, path = lookup
    hz = wl.HazardLookup.from_parquet(path)
    # 1.5 km around a point on the hazard map's eastern edge: about half the circle lies
    # east of it, where only the population raster has cells.
    lon, lat = WEST + 40 * HAZARD_PIXEL, NORTH - 15 * HAZARD_PIXEL
    (edge,) = hz.context([lon], [lat], [1_500.0]).to_pylist()
    assert 0.35 < edge["coverage"] < 0.65
    assert edge["high_hazard"] > 0.9  # the mapped half is class 5
    assert edge["people"] is not None
    # East of the hazard map, on the population raster alone.
    (east,) = hz.context([lon + 0.02], [lat], [None]).to_pylist()
    assert east["coverage"] == 0.0 and east["high_hazard"] is None and east["hazard_class"] is None
    # 1.5 people per 0.001° pixel, about 111 m by 86 m at 39°N, in a cell of about 0.105 km².
    pixel_m2 = (111_320 * POP_PIXEL) ** 2 * math.cos(math.radians(NORTH))
    assert east["people"] == pytest.approx(1.5 * 0.105e6 / pixel_m2, rel=0.15)


def test_context_weights_a_vague_ping_over_the_hazard_it_may_be_in(lookup):
    _, path = lookup
    hz = wl.HazardLookup.from_parquet(path)
    # Columns 16-23 of the hazard raster's top rows are class 3; class 4 starts at column 24.
    lon = WEST + 20.0 * HAZARD_PIXEL  # the middle of the class 3 band
    lat = NORTH - 1.5 * HAZARD_PIXEL
    out = hz.context([lon, lon, lon + 0.5], [lat, lat, lat], [None, 1_500.0, 5.0])
    exact, vague, outside = out.to_pylist()
    assert exact["coverage"] == 1.0 and exact["high_hazard"] == 0.0 and exact["hazard_class"] == 3
    # 1.5 km reaches into the class 4 ground to the east and past the rasters' northern
    # edge: high_hazard is the share of the covered part, coverage says how much that is.
    assert 0.0 < vague["high_hazard"] < 0.5 and 0.5 < vague["coverage"] < 1.0
    assert vague["high_hazard"] > exact["high_hazard"]
    assert outside == {"high_hazard": None, "hazard_class": None, "people": None, "coverage": 0.0}


def test_build_lookup_empty_and_duplicate_high_classes(rasters, tmp_path):
    hazard, population, _ = rasters
    empty_tbl = wl.build_lookup(hazard, population, high_classes=())
    mapped = [v for v in empty_tbl.column("high_hazard").to_pylist() if v is not None]
    assert mapped and all(v == 0.0 for v in mapped)
    dup_tbl = wl.build_lookup(hazard, population, high_classes=(4, 4, 5))
    ref_tbl = wl.build_lookup(hazard, population, high_classes=(4, 5))
    assert dup_tbl.column("high_hazard").to_pylist() == pytest.approx(
        ref_tbl.column("high_hazard").to_pylist(), nan_ok=True
    )


# -- the Flink job ---------------------------------------------------------------------------


@pytest.fixture()
def flink():
    pytest.importorskip("pyflink")
    import pyflink_wildfire

    return pyflink_wildfire


def millis(t):
    if isinstance(t, dt.datetime):
        if t.tzinfo is not None:
            t = t.astimezone(dt.timezone.utc)
        return calendar.timegm(t.timetuple()) * 1000
    return int(t)


def batch_context(recs, path):
    cols = {k: [r[k] for r in recs] for k in ("lon", "lat", "acc")}
    ctx = wl.HazardLookup.from_parquet(path).context(cols["lon"], cols["lat"], cols["acc"])
    return [dict(r, **c) for r, c in zip(recs, ctx.to_pylist())]


def flink_env(flink, recs, lookup_path, tmp_path):
    path = tmp_path / "pings.json"
    with path.open("w") as f:
        for r in recs:
            f.write(json.dumps(r) + "\n")
    t_env = flink.table_env()
    t_env.execute_sql(flink.pings_ddl(str(path)))
    flink.enrich(t_env, lookup_path)
    return t_env


def collect(table):
    with table.execute().collect() as rows:
        return [tuple(r) for r in rows]


def test_flink_alerts_match_the_batch_context(flink, lookup, tmp_path):
    _, path = lookup
    recs = pings()
    got = collect(flink.alerts_sql(flink_env(flink, recs, path, tmp_path)))
    want = [
        r for r in batch_context(recs, path)
        if r["high_hazard"] is not None and r["high_hazard"] >= 0.5 and r["coverage"] >= 0.9
    ]
    assert 0 < len(want) < len(recs)
    key = {(r["device"], r["ts"]): r for r in want}
    assert len(got) == len(key)
    for device, ts, high, cls, ppl in got:
        r = key[(device, ts)]
        assert high == pytest.approx(r["high_hazard"], rel=1e-12)
        assert cls == r["hazard_class"]
        assert ppl == pytest.approx(r["people"], rel=1e-12)


def test_flink_exposure_matches_the_batch_context(flink, lookup, tmp_path):
    _, path = lookup
    recs = pings()
    got = collect(flink.exposure_sql(flink_env(flink, recs, path, tmp_path)))
    want = defaultdict(lambda: [set(), 0, 0.0])
    for r in batch_context(recs, path):
        if r["hazard_class"] is None:
            continue
        w = want[(r["ts"] // 60_000 * 60_000, r["hazard_class"])]
        w[0].add(r["device"])
        w[1] += 1
        w[2] += r["high_hazard"] * r["coverage"]
    assert len(got) == len(want)
    for start, cls, devices, n, high in got:
        devs, count, total = want[(millis(start), cls)]
        assert (devices, n) == (len(devs), count)
        assert high == pytest.approx(total, rel=1e-9, abs=1e-12)
