"""stay_points: where tracks stopped."""

import datetime as dt
import math
import random

import pytest

pa = pytest.importorskip("pyarrow")
np = pytest.importorskip("numpy")

import dggs_stream  # noqa: E402
from dggs_stream import point_shares, stay_points  # noqa: E402

R = 6_371_008.8


def haversine(lon1, lat1, lon2, lat2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    h = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * R * math.asin(math.sqrt(min(1.0, h)))


def reference(points, radius, min_duration, max_gap=None):
    """Li et al.'s scan over one track's (time, lon, lat), in time order: (first, last)."""
    out, i, n = [], 0, len(points)
    while i < n:
        j = i + 1
        while (
            j < n
            and (max_gap is None or points[j][0] - points[j - 1][0] <= max_gap)
            and haversine(points[i][1], points[i][2], points[j][1], points[j][2]) <= radius
        ):
            j += 1
        if points[j - 1][0] - points[i][0] >= min_duration:
            out.append((i, j - 1))
            i = j
        else:
            i += 1
    return out


def walks(devices=5, n=400, seed=3):
    """Tracks alternating dwells (jitter of up to 15 m around a spot) and travel (steps of
    30-90 m), with irregular sampling: (device, time, lon, lat) rows, shuffled."""
    rng = random.Random(seed)
    rows = []
    for d in range(devices):
        lon, lat, t = 2.3 + d * 0.01, 48.85, 1_000 * d
        while len([r for r in rows if r[0] == d]) < n:
            spot = (lon, lat)
            for _ in range(rng.randint(2, 20)):  # dwell
                t += rng.randint(1, 30)
                dlat = math.degrees(rng.uniform(-10, 10) / R)
                dlon = math.degrees(rng.uniform(-10, 10) / R) / math.cos(math.radians(lat))
                rows.append((d, t, spot[0] + dlon, spot[1] + dlat))
            for _ in range(rng.randint(1, 10)):  # travel
                t += rng.randint(1, 30)
                step = rng.uniform(30, 90)
                angle = rng.uniform(0, 2 * math.pi)
                lat += math.degrees(step * math.sin(angle) / R)
                lon += math.degrees(step * math.cos(angle) / R) / math.cos(math.radians(lat))
                rows.append((d, t, lon, lat))
    rng.shuffle(rows)
    return rows


def table(rows):
    return pa.table(
        {
            "device": pa.array([r[0] for r in rows], pa.int64()),
            "time": pa.array([r[1] for r in rows], pa.int64()),
            "lon": pa.array([r[2] for r in rows], pa.float64()),
            "lat": pa.array([r[3] for r in rows], pa.float64()),
        }
    )


def test_matches_the_reference_scan():
    rows = walks()
    for max_gap in (None, 20):
        got = stay_points(table(rows), 40.0, 90, track="device", max_gap=max_gap)
        want = []
        for d in sorted({r[0] for r in rows}):
            pts = sorted((r[1], r[2], r[3]) for r in rows if r[0] == d)
            for a, b in reference(pts, 40.0, 90, max_gap):
                want.append((d, pts[a][0], pts[b][0], b - a + 1))
        assert len(want) >= 5
        have = list(
            zip(*(got.column(c).to_pylist() for c in ("device", "arrive", "depart", "fixes")))
        )
        assert have == want
        assert got.column("duration").to_pylist() == [float(b - a) for _, a, b, _ in want]


def test_centres_are_the_mean_position():
    rows = walks(devices=1, seed=8)
    got = stay_points(table(rows), 40.0, 90)
    pts = sorted((r[1], r[2], r[3]) for r in rows)
    times = [p[0] for p in pts]
    for arrive, depart, lon, lat in zip(
        *(got.column(c).to_pylist() for c in ("arrive", "depart", "lon", "lat"))
    ):
        inside = [p for p in pts if arrive <= p[0] <= depart]
        assert len(inside) == times.index(depart) - times.index(arrive) + 1
        assert lon == pytest.approx(sum(p[1] for p in inside) / len(inside), abs=1e-9)
        assert lat == pytest.approx(sum(p[2] for p in inside) / len(inside), abs=1e-9)
        # Every fix of the stay is within the radius of its first.
        assert all(haversine(inside[0][1], inside[0][2], p[1], p[2]) <= 40.0 for p in inside)


def test_centres_do_not_depend_on_the_other_tracks():
    # Bit for bit: a stay's center is summed from its own fixes in a fixed order (#408).
    rows = walks()
    whole = stay_points(table(rows), 40.0, 90, track="device")
    for d in sorted({r[0] for r in rows}):
        alone = stay_points(table([r for r in rows if r[0] == d]), 40.0, 90, track="device")
        mask = pa.compute.equal(whole["device"], d)
        assert alone.equals(whole.filter(mask)), d


def test_pending_fixes_add_up_to_one_call():
    rows = sorted(walks(), key=lambda r: r[1])  # arrival order
    whole = stay_points(table(rows), 40.0, 90, track="device", max_gap=40)
    for piece in (1, 13, 250):
        carried = table([])
        found = []
        for start in range(0, len(rows), piece):
            batch = pa.concat_tables([carried, table(rows[start : start + piece])])
            stays, carried = stay_points(batch, 40.0, 90, track="device", max_gap=40,
                                         pending=True)
            found.append(stays)
        found.append(stay_points(carried, 40.0, 90, track="device", max_gap=40))
        got = pa.concat_tables(found).sort_by([("device", "ascending"), ("arrive", "ascending")])
        assert got.equals(whole), piece


def test_max_gap_ends_a_stay():
    # One place, with a pause of 100 between two pairs of fixes.
    rows = [(0, t, 2.0, 48.0) for t in (0, 10, 110, 120)]
    assert stay_points(table(rows), 10.0, 100).column("fixes").to_pylist() == [4]
    gapped = stay_points(table(rows), 10.0, 10, max_gap=50)
    assert gapped.column("arrive").to_pylist() == [0, 110]
    assert stay_points(table(rows), 10.0, 100, max_gap=50).num_rows == 0


def test_timestamps_keep_their_type_and_count_seconds():
    t0 = dt.datetime(2026, 1, 1, 12, 0, 0, 123_456)
    times = [t0 + dt.timedelta(seconds=s) for s in (0, 30, 60, 90, 400)]
    ns = pa.array(times, pa.timestamp("ns", tz="UTC"))
    ns = pa.compute.add(ns, pa.scalar(7, pa.duration("ns")))  # beyond float64 precision
    lat = [48.0, 48.00001, 48.0, 48.00002, 48.1]
    got = stay_points(
        pa.table({"time": ns, "lon": [2.0] * 5, "lat": lat}), 50.0, 60, max_gap=45
    )
    assert got.schema.field("arrive").type == pa.timestamp("ns", tz="UTC")
    assert got.column("arrive")[0] == ns[0]
    assert got.column("depart")[0] == ns[3]
    assert got.column("duration").to_pylist() == [90.0]
    # min_duration and max_gap are seconds too.
    assert stay_points(pa.table({"time": ns, "lon": [2.0] * 5, "lat": lat}), 50.0, 91).num_rows == 0


@pytest.mark.parametrize("unit", ["s", "ms", "us", "ns"])
def test_timestamp_bounds_are_exact_in_every_unit(unit):
    # Fixes exactly 1 s and then 0.1 s apart (in whole ticks of `unit`, where it has them).
    per_second = {"s": 1, "ms": 1_000, "us": 1_000_000, "ns": 1_000_000_000}[unit]
    tenth = per_second // 10
    ticks = [0, per_second] + ([per_second + tenth] if tenth else [])
    fixes = pa.table(
        {
            "time": pa.array(ticks, pa.int64()).cast(pa.timestamp(unit)),
            "lon": [2.0] * len(ticks),
            "lat": [48.0] * len(ticks),
        }
    )
    whole = 1.0 + (0.1 if tenth else 0.0)
    # A span of exactly `whole` seconds meets a minimum of `whole`, and a gap of exactly
    # 1 s (and 0.1 s) is within a maximum gap of 1 s.
    got = stay_points(fixes, 5.0, whole, max_gap=1.0)
    assert got.column("fixes").to_pylist() == [len(ticks)]
    # One tick beyond, either way, they are not.
    tick = 1.0 / per_second
    assert stay_points(fixes, 5.0, whole + tick).num_rows == 0
    split = stay_points(fixes, 5.0, 0.0, max_gap=1.0 - tick)
    assert split.column("fixes").to_pylist() == [1, len(ticks) - 1]


def test_float_times_and_multi_column_tracks():
    t = pa.table(
        {
            "fleet": ["a", "a", "a", "b", "b", "b"],
            "id": [1, 1, 1, 1, 1, 1],
            "ts": [0.0, 0.5, 1.25, 0.0, 0.5, 1.25],
            "x": [10.0] * 6,
            "y": [0.0] * 6,
        }
    )
    got = stay_points(t, 1.0, 1.0, lon="x", lat="y", time="ts", track=["fleet", "id"])
    assert got.column_names[:2] == ["fleet", "id"]
    assert got.column("fleet").to_pylist() == ["a", "b"]
    assert got.column("duration").to_pylist() == [1.25, 1.25]
    assert got.schema.field("arrive").type == pa.float64()


def test_cells_of_the_centres():
    rows = walks(devices=2, seed=4)
    for grid, res in (("h3", 10), ("s2", 16)):
        got = stay_points(table(rows), 40.0, 90, track="device", resolution=res, grid=grid)
        want = point_shares(got.select(["lon", "lat"]), res, grid=grid)
        assert got.column(f"{grid}_index").equals(want.column(f"{grid}_index"))


def test_the_antimeridian():
    t = pa.table(
        {"time": [0, 10, 20], "lon": [179.99995, -179.99995, 179.99999], "lat": [0.0] * 3}
    )
    got = stay_points(t, 20.0, 20, resolution=9)
    assert got.column("fixes").to_pylist() == [3]
    assert abs(got.column("lon")[0].as_py()) > 179.9999


def test_invalid_fixes_are_skipped():
    t = pa.table(
        {
            "time": pa.array([0, 10, None, 20, 30, 40], pa.int64()),
            "lon": pa.array([2.0, 2.0, 2.0, None, 2.0, float("nan")]),
            "lat": pa.array([48.0, 48.0, 48.0, 48.0, 91.0, 48.0]),
        }
    )
    got = stay_points(t, 5.0, 10)
    assert got.column("fixes").to_pylist() == [2]
    stays, pending = stay_points(t, 5.0, 10, pending=True)
    assert stays.num_rows == 0
    assert pending.column("time").to_pylist() == [0, 10]


def test_polars_input():
    pl = pytest.importorskip("polars")
    df = pl.DataFrame({"time": [0, 60, 120], "lon": [2.0] * 3, "lat": [48.0] * 3})
    assert stay_points(df, 10.0, 120).column("fixes").to_pylist() == [3]


def test_errors():
    t = pa.table({"time": [0, 1], "lon": [0.0, 0.0], "lat": [0.0, 0.0], "fixes": [1, 1]})
    with pytest.raises(ValueError, match="radius"):
        stay_points(t, -1.0, 1)
    with pytest.raises(ValueError, match="min_duration"):
        stay_points(t, 1.0, float("nan"))
    with pytest.raises(ValueError, match="max_gap"):
        stay_points(t, 1.0, 1, max_gap=-2)
    with pytest.raises(ValueError, match="grid is only used"):
        stay_points(t, 1.0, 1, grid="s2")
    with pytest.raises(ValueError, match="outside"):
        stay_points(t, 1.0, 1, resolution=99)
    with pytest.raises(ValueError, match="clash"):
        stay_points(t, 1.0, 1, track="fixes")
    with pytest.raises(ValueError, match="no column"):
        stay_points(t, 1.0, 1, time="when")
    for bad_res in (True, 8.5):
        with pytest.raises(ValueError, match="resolution"):
            stay_points(t, 1.0, 1, resolution=bad_res)
    with pytest.raises(ValueError, match="radius"):
        stay_points(t, True, 1)
    with pytest.raises(ValueError, match="max_gap"):
        stay_points(t, 1.0, 1, max_gap=float("nan"))
    # Infinite max_gap on timestamps behaves as unbounded instead of crashing Fraction.
    ts = pa.table(
        {
            "time": pa.array([0, 60_000, 120_000], pa.timestamp("ms")),
            "lon": [2.0] * 3,
            "lat": [48.0] * 3,
        }
    )
    assert stay_points(ts, 10.0, 60.0, max_gap=float("inf")).column("fixes").to_pylist() == [3]
    assert "stay_points" in dggs_stream.__all__
