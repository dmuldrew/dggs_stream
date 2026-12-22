"""track_cells: the cells a track passes through between consecutive fixes."""

import math

import pytest

pa = pytest.importorskip("pyarrow")
np = pytest.importorskip("numpy")
pc = pytest.importorskip("pyarrow.compute")

import dggs_stream  # noqa: E402
from dggs_stream import track_cells  # noqa: E402
from dggs_stream._tracks import _EARTH_RADIUS, _lon_lat, _unit_vectors  # noqa: E402


def dense_reference(lons, lats, times, resolution, grid="h3", samples=20_000):
    """Time per cell from dense sampling along each segment, brute force."""
    v = _unit_vectors(np.asarray(lons, float), np.asarray(lats, float))
    seconds = {}
    distance = 0.0
    for i in range(len(lons) - 1):
        a, b = v[i], v[i + 1]
        angle = math.atan2(np.linalg.norm(np.cross(a, b)), float(a @ b))
        distance += angle * _EARTH_RADIUS
        f = (np.arange(samples) + 0.5) / samples
        if angle < 1e-15:
            p = np.repeat(a[None, :], samples, axis=0)
        else:
            wa = np.sin((1 - f) * angle) / math.sin(angle)
            wb = np.sin(f * angle) / math.sin(angle)
            p = wa[:, None] * a + wb[:, None] * b
        lon = np.degrees(np.arctan2(p[:, 1], p[:, 0]))
        lat = np.degrees(np.arctan2(p[:, 2], np.hypot(p[:, 0], p[:, 1])))
        cells = dggs_stream.point_shares(
            pa.table({"lon": lon, "lat": lat}), resolution, grid=grid
        ).column(f"{grid}_index").to_numpy()
        dt = (times[i + 1] - times[i]) / samples
        for c, n in zip(*np.unique(cells, return_counts=True)):
            seconds[int(c)] = seconds.get(int(c), 0.0) + n * dt
    return seconds, distance


def per_cell(visits, index="h3_index"):
    out = {}
    for c, d in zip(visits.column(index).to_pylist(), visits.column("duration").to_pylist()):
        out[c] = out.get(c, 0.0) + d
    return out


@pytest.mark.parametrize("grid,resolution", [("h3", 8), ("s2", 14), ("healpix", 12), ("a5", 12)])
def test_time_in_cell_matches_dense_sampling(grid, resolution):
    lons = [8.50, 8.56, 8.53, 8.60]
    lats = [47.30, 47.34, 47.39, 47.37]
    times = [0.0, 600.0, 900.0, 2000.0]
    fixes = pa.table({"lon": lons, "lat": lats, "time": times})
    visits = track_cells(fixes, resolution, grid=grid)
    index = f"{grid}_index"
    assert visits.schema.names == [
        index, "enter", "exit", "duration", "distance", "entered", "exited"
    ]
    expected, length = dense_reference(lons, lats, times, resolution, grid)
    got = per_cell(visits, index)
    # Every cell the dense walk spends real time in is found, with the same time.
    span = times[-1] - times[0]
    for cell, seconds in expected.items():
        if seconds > 1e-3 * span:
            assert cell in got
            assert got[cell] == pytest.approx(seconds, abs=2e-4 * span)
    assert set(got) <= set(expected) | {c for c, s in got.items() if s < 1e-3 * span}
    assert pc.sum(visits["duration"]).as_py() == pytest.approx(span)
    assert pc.sum(visits["distance"]).as_py() == pytest.approx(length, rel=1e-9)
    # Visits tile the track in time: each starts where the previous ended.
    enter, leave = visits["enter"].to_pylist(), visits["exit"].to_pylist()
    assert enter[0] == times[0] and leave[-1] == times[-1]
    assert enter[1:] == leave[:-1]
    # Neighboring visits are in different cells; a visit spanning a fix is one row.
    cells = visits.column(index).to_pylist()
    assert all(a != b for a, b in zip(cells, cells[1:]))
    assert visits["entered"].to_pylist() == [False] + [True] * (len(cells) - 1)
    assert visits["exited"].to_pylist() == [True] * (len(cells) - 1) + [False]


def test_fixes_in_one_cell_are_one_visit():
    fixes = pa.table({"lon": [8.5, 8.50001, 8.50002], "lat": [47.3] * 3, "time": [0, 10, 30]})
    visits = track_cells(fixes, 5)
    assert visits.num_rows == 1
    row = visits.to_pylist()[0]
    assert row["h3_index"] == dggs_stream.lonlat_to_cell(8.5, 47.3, 5)
    assert (row["enter"], row["exit"], row["duration"]) == (0.0, 30.0, 30.0)
    assert not row["entered"] and not row["exited"]


def test_stationary_and_simultaneous_fixes():
    fixes = pa.table({"lon": [8.5, 8.5, 8.6], "lat": [47.3, 47.3, 47.3], "time": [0, 60, 60]})
    visits = track_cells(fixes, 7)
    assert visits["enter"].to_pylist()[0] == 0.0
    assert visits["duration"].to_pylist()[0] == 60.0  # stationary, then a zero-time jump
    assert pc.sum(visits["duration"]).as_py() == 60.0
    assert pc.sum(visits["distance"]).as_py() > 7000


def test_pairs_add_up_to_the_whole_track():
    """What a stream processor sees: each new fix with the track's previous fix."""
    rng = np.random.default_rng(7)
    lons = 8.5 + np.cumsum(rng.normal(0, 0.01, 12))
    lats = 47.3 + np.cumsum(rng.normal(0, 0.01, 12))
    times = np.cumsum(rng.uniform(30, 300, 12))
    fixes = pa.table({"lon": lons, "lat": lats, "time": times})
    whole = track_cells(fixes, 8)
    pieces = pa.concat_tables([track_cells(fixes.slice(i, 2), 8) for i in range(11)])
    got, want = per_cell(pieces), per_cell(whole)
    assert got.keys() == want.keys()
    for cell in want:
        assert got[cell] == pytest.approx(want[cell], abs=1e-6)

    def entries(t):
        out = {}
        for c, e in zip(t["h3_index"].to_pylist(), t["entered"].to_pylist()):
            out[c] = out.get(c, 0) + int(e)
        return out

    assert entries(pieces) == entries(whole)
    assert pieces.num_rows - whole.num_rows == 10  # one extra piece per inner fix


def test_tracks_are_separate_and_sorted_by_time():
    fixes = pa.table(
        {
            "vessel": ["b", "a", "b", "a", None, None],
            "lon": [10.0, 0.0, 10.05, 0.05, 20.0, 20.02],
            "lat": [5.0, 0.0, 5.0, 0.0, 1.0, 1.0],
            "time": [50.0, 100.0, 0.0, 0.0, 0.0, 10.0],
        }
    )
    visits = track_cells(fixes, 7, track="vessel")
    assert visits.schema.names[0] == "vessel"
    by_track = {}
    for row in visits.to_pylist():
        by_track.setdefault(row["vessel"], []).append(row)
    assert list(by_track) == ["a", "b", None]
    for rows, (t0, t1) in zip(by_track.values(), [(0, 100), (0, 50), (0, 10)]):
        assert rows[0]["enter"] == t0 and rows[-1]["exit"] == t1
        assert sum(r["duration"] for r in rows) == pytest.approx(t1 - t0)
    # Without `track` the fixes are one track, joined across the vessels.
    assert pc.sum(track_cells(fixes, 7)["duration"]).as_py() == pytest.approx(100.0)


def test_multi_column_tracks():
    fixes = pa.table(
        {
            "fleet": [1, 1, 2, 2],
            "id": ["x", "x", "x", "x"],
            "lon": [0.0, 0.01, 0.0, 0.01],
            "lat": [0.0, 0.0, 0.0, 0.0],
            "time": [0.0, 10.0, 0.0, 20.0],
        }
    )
    visits = track_cells(fixes, 9, track=["fleet", "id"])
    assert visits.schema.names[:2] == ["fleet", "id"]
    totals = {}
    for row in visits.to_pylist():
        totals[row["fleet"]] = totals.get(row["fleet"], 0.0) + row["duration"]
    assert totals == {1: pytest.approx(10.0), 2: pytest.approx(20.0)}


def test_max_gap_restarts_the_track():
    fixes = pa.table(
        {"lon": [0.0, 0.01, 0.5, 0.51, 0.52], "lat": [0.0] * 5, "time": [0, 60, 4000, 4060, 9999]}
    )
    visits = track_cells(fixes, 8, max_gap=600)
    assert pc.sum(visits["duration"]).as_py() == pytest.approx(120.0)
    assert pc.min(visits["enter"]).as_py() == 0.0
    assert pc.max(visits["exit"]).as_py() == 4060.0
    assert not any(e > 60 and e < 4000 for e in visits["enter"].to_pylist())
    # Each restart begins a visit that was not entered by crossing.
    assert visits["entered"].to_pylist().count(False) == 2


def test_timestamps_keep_their_type():
    ts = pa.array([0, 90_000, 300_000], pa.timestamp("ms", tz="UTC"))
    fixes = pa.table({"lon": [0.0, 0.02, 0.04], "lat": [0.0, 0.0, 0.0], "t": ts})
    visits = track_cells(fixes, 8, time="t", max_gap=200)  # seconds for timestamps
    assert visits.schema.field("enter").type == pa.timestamp("ms", tz="UTC")
    assert visits.schema.field("exit").type == pa.timestamp("ms", tz="UTC")
    assert pc.sum(visits["duration"]).as_py() == pytest.approx(90.0, abs=1e-3)
    assert visits["exit"].to_pylist()[-1] == ts[1].as_py()


def test_epoch_nanoseconds_stay_exact():
    t0 = 1_700_000_000_123_456_789
    ts = pa.array([t0, t0 + 60_000_000_001], pa.timestamp("ns"))
    fixes = pa.table({"lon": [0.0, 0.03], "lat": [0.0, 0.0], "t": ts})
    visits = track_cells(fixes, 8, time="t", max_gap=61)
    assert visits.schema.field("enter").type == pa.timestamp("ns")
    enter = visits["enter"].cast(pa.int64()).to_pylist()
    leave = visits["exit"].cast(pa.int64()).to_pylist()
    assert enter[0] == t0 and leave[-1] == t0 + 60_000_000_001
    assert enter[1:] == leave[:-1]
    assert pc.sum(visits["duration"]).as_py() == pytest.approx(60.000000001, abs=1e-9)
    # Large integer times too.
    ints = pa.table({"lon": [0.0, 0.03], "lat": [0.0, 0.0], "t": pa.array([t0, t0 + 60], pa.int64())})
    visits = track_cells(ints, 8, time="t")
    assert pc.sum(visits["duration"]).as_py() == pytest.approx(60.0)


def test_dictionary_track_ids():
    plain = pa.table(
        {
            "id": ["v-b", "v-a", "v-b", "v-a"],
            "lon": [1.0, 0.0, 1.02, 0.02],
            "lat": [0.0] * 4,
            "time": [0.0, 0.0, 30.0, 40.0],
        }
    )
    encoded = plain.set_column(0, "id", plain["id"].dictionary_encode())
    got, want = track_cells(encoded, 8, track="id"), track_cells(plain, 8, track="id")
    assert got.schema.field("id").type == encoded.schema.field("id").type
    assert got["id"].cast(pa.string()).to_pylist() == want["id"].to_pylist()
    assert got.drop(["id"]).equals(want.drop(["id"]))


def test_long_segments_are_walked_in_pieces(monkeypatch):
    """Pieces and blocks bound memory; the result is the same as one pass."""
    from dggs_stream import _tracks

    lons, lats = [8.5, 8.62, 8.55, 8.7], [47.3, 47.36, 47.41, 47.38]
    fixes = pa.table({"lon": lons, "lat": lats, "time": [0.0, 500.0, 900.0, 1500.0]})
    whole = track_cells(fixes, 9)
    monkeypatch.setattr(_tracks, "_PIECE_SAMPLES", 37)
    monkeypatch.setattr(_tracks, "_CHUNK_SAMPLES", 100)
    cut = track_cells(fixes, 9)
    flags = ["h3_index", "entered", "exited"]
    assert cut.select(flags).equals(whole.select(flags))
    for name in ("enter", "exit", "duration", "distance"):
        assert np.allclose(cut[name].to_numpy(), whole[name].to_numpy(), rtol=0, atol=1e-6)


def test_integer_times():
    fixes = pa.table({"lon": [0.0, 0.02], "lat": [0.0, 0.0], "time": pa.array([5, 25], pa.int32())})
    visits = track_cells(fixes, 8)
    assert visits.schema.field("enter").type == pa.float64()
    assert pc.sum(visits["duration"]).as_py() == pytest.approx(20.0)


def test_antimeridian_takes_the_short_way():
    fixes = pa.table({"lon": [179.99, -179.99], "lat": [10.0, 10.0], "time": [0.0, 100.0]})
    visits = track_cells(fixes, 9)
    length = pc.sum(visits["distance"]).as_py()
    assert length == pytest.approx(0.02 * math.pi / 180 * _EARTH_RADIUS * math.cos(math.radians(10)), rel=1e-3)
    assert pc.sum(visits["duration"]).as_py() == pytest.approx(100.0)


def test_invalid_and_lone_fixes_have_no_visits():
    fixes = pa.table(
        {
            "lon": [0.0, float("nan"), 0.01, None, 5.0],
            "lat": [0.0, 0.0, 0.0, 0.0, 95.0],
            "time": [0.0, 5.0, 10.0, 15.0, 20.0],
        }
    )
    visits = track_cells(fixes, 8)
    assert pc.sum(visits["duration"]).as_py() == pytest.approx(10.0)
    assert track_cells(fixes.slice(0, 1), 8).num_rows == 0
    empty = track_cells(fixes.slice(0, 0), 8)
    assert empty.num_rows == 0
    assert empty.schema.names[0] == "h3_index"
    assert track_cells([], 8).num_rows == 0


def test_polars_input():
    pl = pytest.importorskip("polars")
    fixes = pl.DataFrame({"id": [1, 1], "lon": [0.0, 0.02], "lat": [0.0, 0.0], "time": [0.0, 20.0]})
    visits = track_cells(fixes, 8, track="id")
    assert visits["id"].to_pylist() == [1] * visits.num_rows
    assert pc.sum(visits["duration"]).as_py() == pytest.approx(20.0)


def test_errors():
    fixes = pa.table({"lon": [0.0], "lat": [0.0], "time": [0.0]})
    with pytest.raises(ValueError, match="no column"):
        track_cells(fixes, 8, time="ts")
    with pytest.raises(ValueError, match="no column"):
        track_cells(fixes, 8, track="id")
    with pytest.raises(ValueError, match="outside"):
        track_cells(fixes, 16)
    with pytest.raises(ValueError, match="unknown grid"):
        track_cells(fixes, 8, grid="hex")
    with pytest.raises(ValueError, match="step"):
        track_cells(fixes, 8, step=0)
    with pytest.raises(ValueError, match="max_gap"):
        track_cells(fixes, 8, max_gap=-1)
    with pytest.raises(ValueError, match="timestamp or numeric"):
        track_cells(fixes.append_column("s", pa.array(["x"])), 8, time="s")
    with pytest.raises(ValueError, match="clash"):
        track_cells(fixes.append_column("enter", pa.array([1])), 8, track="enter")
    for bad_res in (True, 8.5):
        with pytest.raises(ValueError, match="resolution"):
            track_cells(fixes, bad_res)
    with pytest.raises(ValueError, match="step"):
        track_cells(fixes, 8, step=True)
    with pytest.raises(ValueError, match="max_gap"):
        track_cells(fixes, 8, max_gap=float("nan"))


def test_antipodal_and_nanosecond_gap_and_track_column_t():
    # Antipodal segment: intermediate samples stay finite (no NaN from sin(pi) == 0).
    antipodal = pa.table({"lon": [0.0, 180.0], "lat": [0.0, 0.0], "time": [0.0, 1000.0]})
    visits = track_cells(antipodal, 2, step=500_000.0)
    assert visits.num_rows > 1
    assert pc.sum(visits["duration"]).as_py() == pytest.approx(1000.0)

    # Nanosecond timestamps far past 2^53: exact 15s max_gap distinguishes +0ns from +1ns.
    base_ns = 1_767_225_600_000_000_000
    ts = pa.array([base_ns, base_ns + 15_000_000_000, base_ns + 30_000_000_001], pa.timestamp("ns"))
    ns_fixes = pa.table({"__t": [1, 1, 1], "lon": [8.5, 8.52, 8.54], "lat": [47.3] * 3, "time": ts})
    ns_visits = track_cells(ns_fixes, 8, track="__t", max_gap=15.0)
    assert ns_visits.column("enter")[0].as_py().timestamp() == pytest.approx(1_767_225_600.0)
    assert ns_visits.column("exit")[-1].as_py() == ts[1].as_py()

    # A step too small to sample the track (about 1e23 samples) fails cleanly instead
    # of overflowing the sample count.
    with pytest.raises(ValueError, match="too small"):
        track_cells(pa.table({"lon": [8.5, 8.52], "lat": [47.3, 47.3], "time": [0.0, 10.0]}), 8, step=1e-20)

    # A tiny but feasible step still finds every crossing and the whole duration.
    fine = track_cells(pa.table({"lon": [8.5, 8.52], "lat": [47.3, 47.3], "time": [0.0, 10.0]}), 8, step=0.05)
    assert pc.sum(fine["duration"]).as_py() == pytest.approx(10.0)


def test_numpy_scalars_are_accepted_as_numbers():
    fixes = pa.table({"lon": [8.5, 8.52], "lat": [47.3, 47.3], "time": [0.0, 10.0]})
    want = track_cells(fixes, 8, step=20.0, max_gap=60)
    got = track_cells(fixes, 8, step=np.float32(20.0), max_gap=np.int64(60))
    assert got.equals(want)
    with pytest.raises(ValueError, match="step"):
        track_cells(fixes, 8, step=True)
    with pytest.raises(ValueError, match="max_gap"):
        track_cells(fixes, 8, max_gap=np.float64("nan"))


def test_positions_do_not_depend_on_where_the_output_is_allocated(monkeypatch):
    # NumPy 1.26's arctan2 can round differently when its output directly follows a strided
    # input in memory. Force that placement for any input that is a view of `memory`; other
    # NumPy versions and CPUs may pass either way.
    n = 1000
    vectors = np.random.default_rng(1).normal(size=(n, 3))
    vectors /= np.linalg.norm(vectors, axis=1)[:, None]
    memory = np.zeros(4 * n)
    p = memory[: 3 * n].reshape(n, 3)
    p[:] = vectors
    x, y, z = np.ascontiguousarray(vectors.T)
    want = np.degrees(np.arctan2(y, x)), np.degrees(np.arctan2(z, np.hypot(x, y)))

    arctan2 = np.arctan2
    calls = []

    def output_behind_input(a, b):
        calls.append(len(a))
        if np.shares_memory(a, memory):
            return arctan2(a, b, out=memory[3 * n :]).copy()
        return arctan2(a, b)

    monkeypatch.setattr(np, "arctan2", output_behind_input)
    lon, lat = _lon_lat(p)
    assert calls == [n, n]
    np.testing.assert_array_equal(lon, want[0])
    np.testing.assert_array_equal(lat, want[1])
