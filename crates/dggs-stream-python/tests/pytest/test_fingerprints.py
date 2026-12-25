"""`hour_of_week` against the standard library's zones, `cell_fingerprints` against sums in
plain Python, and the example built on them (examples/streaming/site_fingerprints.py)."""

from __future__ import annotations

import datetime as dt
import random
import sys
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

pa = pytest.importorskip("pyarrow")
pytest.importorskip("numpy")

from dggs_stream import cell_fingerprints, hour_of_week, points_to_cells  # noqa: E402

EXAMPLES = Path(__file__).resolve().parents[4] / "examples" / "streaming"
sys.path.insert(0, str(EXAMPLES))

ZONES = ["UTC", "Europe/Paris", "America/New_York", "Asia/Kolkata", "Pacific/Chatham"]


def instants(n=2000):
    """Times over two years, so both sides of every clock change, and before 1970."""
    rng = random.Random(6)
    start = int(dt.datetime(2025, 1, 1, tzinfo=dt.timezone.utc).timestamp())
    return [start + rng.randrange(2 * 365 * 86400) for _ in range(n)] + [-1, 0, -86_400 * 400]


def expected(seconds, zone):
    local = dt.datetime.fromtimestamp(seconds, dt.timezone.utc).astimezone(ZoneInfo(zone))
    return local.weekday() * 24 + local.hour


@pytest.mark.parametrize("zone", ZONES)
def test_hours_follow_the_named_zone(zone):
    seconds = instants()
    want = [expected(s, zone) for s in seconds]
    naive = pa.array(seconds, pa.timestamp("s"))
    assert hour_of_week(naive, zone).to_pylist() == want
    # An instant is the same whatever zone its column is labelled with.
    aware = naive.cast(pa.timestamp("ms")).cast(pa.timestamp("ms", tz="UTC"))
    aware = aware.cast(pa.timestamp("ms", tz="Asia/Tokyo"))
    assert hour_of_week(pa.chunked_array([aware]), zone).to_pylist() == want


def test_each_point_may_have_its_own_zone():
    seconds = instants(500)
    zones = [ZONES[i % len(ZONES)] for i in range(len(seconds))]
    want = [expected(s, z) for s, z in zip(seconds, zones)]
    times = pa.array(seconds, pa.timestamp("s"))
    assert hour_of_week(times, zones).to_pylist() == want
    assert hour_of_week(times, pa.array(zones).dictionary_encode()).to_pylist() == want
    assert hour_of_week(pa.array([0, None, 0], pa.timestamp("s")),
                        ["UTC", "UTC", None]).to_pylist() == [72, None, None]
    assert hour_of_week(times).to_pylist() == [expected(s, "UTC") for s in seconds]
    assert hour_of_week(pa.array([], pa.timestamp("us")), []).type == pa.int32()


def test_hour_of_week_errors():
    times = pa.array([0], pa.timestamp("s"))
    with pytest.raises(ValueError, match="unknown time zone 'Mars/Base'"):
        hour_of_week(times, "Mars/Base")
    with pytest.raises(ValueError, match="2 entries for 1 times"):
        hour_of_week(times, ["UTC", "UTC"])
    with pytest.raises(ValueError, match="must be timestamps"):
        hour_of_week(pa.array([1, 2]))


def hour_rows(*rows):
    return pa.table(
        {
            "site": [r[0] for r in rows],
            "hour_of_week": pa.array([r[1] for r in rows], pa.int32()),
            "count": [float(r[2]) for r in rows],
        }
    )


def test_hours_of_a_scan_match_counts_in_python():
    rng = random.Random(2)
    n = 5000
    table = pa.table(
        {
            "lon": [rng.choice([0.0, 1.0]) for _ in range(n)],
            "lat": [0.0] * n,
            "t": pa.array([rng.randrange(10**9) for _ in range(n)], pa.timestamp("s")),
        }
    )
    table = table.append_column("hour", hour_of_week(table["t"], "Asia/Kolkata"))
    parts = [table.slice(0, 3000), table.slice(3000)]
    windows = [points_to_cells(p, 5, value="hour", kind="categorical") for p in parts]
    got = cell_fingerprints(pa.concat_tables(windows), min_count=10)
    assert got.column_names == ["resolution", "h3_index", "count", "hours"]
    cells = points_to_cells(table, 5).to_pylist()
    assert got["h3_index"].to_pylist() == [c["h3_index"] for c in cells]
    assert got["count"].to_pylist() == pytest.approx([c["count"] for c in cells], rel=1e-3)
    by_place = {}
    for lon, hour in zip(table["lon"].to_pylist(), table["hour"].to_pylist()):
        by_place.setdefault(lon, [0] * 168)[hour] += 1
    from dggs_stream import lonlat_to_cell

    for row in got.to_pylist():
        counts = next(c for x, c in by_place.items()
                      if lonlat_to_cell(x, 0.0, 5) == row["h3_index"])
        assert sum(row["hours"]) == pytest.approx(1.0, abs=1e-12)
        # A scan's histogram has four decimals.
        assert row["hours"] == pytest.approx([c / sum(counts) for c in counts], abs=1.1e-4)


def test_thresholds_hide_small_groups():
    hours = hour_rows(("a", 9, 30), ("a", 9, 20), ("a", 10, 50), ("b", 3, 4), ("c", 1, 80))
    dwell = pa.table({"site": ["a", "c"], "count": [40.0, 3.0], "p50": [60.0, 1.0],
                      "p99_9": [90.0, 2.0], "mean": [1.0, 1.0]})
    origins = pa.table(
        {
            "site": ["a"] * 5 + ["c"] * 3 + ["b"],
            "origin": ["x", "x", "y", "z", "w", "x", "y", "z", "x"],
            "count": [20, 20, 12, 3, 2, 12, 11, 4, 100],
        }
    )
    visits = pa.table({"site": ["a", "b", "c"], "visitors": [20, 50, 10], "visits": [80, 60, 10]})
    got = cell_fingerprints(hours, dwell=dwell, origins=origins, visits=visits, by="site",
                            min_count=10).to_pylist()
    assert [r["site"] for r in got] == ["a", "c"]  # b has 4 points
    a, c = got
    assert (a["count"], a["hours"][9], a["hours"][10]) == (100.0, 0.5, 0.5)
    assert (a["dwell_p50"], a["dwell_p99_9"], a["repeat_rate"]) == (60.0, 90.0, 0.75)
    assert (c["dwell_p50"], c["repeat_rate"]) == (None, 0.0)  # 3 stays
    # z and w together are 5, which 57 - 40 - 12 would give away: y joins them.
    assert [(o["origin"], round(o["share"] * 57)) for o in a["origins"]] == [("x", 40), (None, 17)]
    assert [(o["origin"], round(o["share"] * 27)) for o in c["origins"]] == [("x", 12), (None, 15)]

    # The threshold holds against visitors too, and against a cell without a visits row.
    fewer = visits.set_column(1, "visitors", pa.array([9, 50, 10]))
    got = cell_fingerprints(hours, visits=fewer, by="site", min_count=10)
    assert got["site"].to_pylist() == ["c"]
    assert cell_fingerprints(hours, visits=visits.slice(0, 1), by="site",
                             min_count=10)["site"].to_pylist() == ["a"]
    empty = cell_fingerprints(hours, dwell=dwell, origins=origins, visits=visits, by="site",
                              min_count=1000)
    assert empty.num_rows == 0
    assert empty.schema.field("site").type == pa.string()


def test_bad_fingerprint_inputs_are_refused():
    hours = hour_rows(("a", 9, 30))
    twice = pa.table({"site": ["a", "a"], "count": [9.0, 9.0], "p50": [1.0, 2.0]})
    for options, message in [
        ({"min_count": 0}, "at least 1"),
        ({"min_count": 5, "by": "place"}, "no column"),
        ({"min_count": 5, "by": "site", "dwell": twice}, "merge_partials"),
        ({"min_count": 5, "by": "site", "dwell": twice.drop(["p50"])}, "no quantile columns"),
        ({"min_count": 5, "by": "site",
          "visits": pa.table({"site": ["a"], "visitors": [3], "visits": [2]})}, "more visitors"),
    ]:
        with pytest.raises(ValueError, match=message):
            cell_fingerprints(hours, **options)
    with pytest.raises(ValueError, match="hours of the week are 0 to 167"):
        cell_fingerprints(hour_rows(("a", 168, 30)), by="site", min_count=5)
    with pytest.raises(TypeError):
        cell_fingerprints(hours, by="site")  # no threshold


def test_the_example_describes_sites_from_cell_sums_alone():
    import site_fingerprints as sf

    aggregates = sf.WindowAggregates()
    for day in sf.synthetic_visits():
        aggregates.add_day(day)
    aggregates.finish()
    assert aggregates._pending is None and not aggregates._known
    for table in aggregates.hours + aggregates.dwell:
        assert "device" not in table.column_names and "home_lon" not in table.column_names
    prints = {row["site"]: row for row in sf.fingerprints(aggregates).to_pylist()}
    assert set(prints) == {s.name for s in sf.SITES} - {"Quiet chapel"}
    for name, row in prints.items():
        busy = [h for h, share in enumerate(row["hours"]) if share > 0]
        if "office" in name:  # local office hours, on weekdays only
            assert all(h // 24 < 5 and 8 <= h % 24 < 20 for h in busy)
            assert row["dwell_p50"] > 6 * 3600 and row["repeat_rate"] > 0.6
        else:
            assert row["repeat_rate"] < 0.2
        assert sum(o["share"] for o in row["origins"]) == pytest.approx(1.0)
    similar = sf.most_similar(sf.fingerprints(aggregates))
    assert similar["Paris office"][0] == "New York office"
    assert similar["New York nightclub"][0] == "Paris nightclub"


def test_the_example_counts_stays_across_windows_once():
    import site_fingerprints as sf

    days = list(sf.synthetic_visits(weeks=1))
    split, whole = sf.WindowAggregates(), sf.WindowAggregates()
    for day in days:
        split.add_day(day)
    whole.add_day(pa.concat_tables(days))
    split.finish()
    whole.finish()
    assert split.visits == whole.visits and split.first_visits == whole.first_visits
    assert split.origins == whole.origins
    assert (sf.fingerprints(split)["dwell_p50"].to_pylist()
            == sf.fingerprints(whole)["dwell_p50"].to_pylist())
