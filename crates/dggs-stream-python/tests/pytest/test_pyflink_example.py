"""
Runs examples/streaming/pyflink_cells.py on a local Flink mini-cluster and checks each
windowed job against a batch run over each window's points. Skipped unless apache-flink
(and Java) are installed; CI does not install them.
"""

from __future__ import annotations

import calendar
import datetime as dt
import json
import random
import sys
from collections import Counter, defaultdict
from pathlib import Path

import pytest

pytest.importorskip("pyflink")
pa = pytest.importorskip("pyarrow")

import dggs_stream  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parents[4] / "examples" / "streaming"))

import pyflink_cells as pf  # noqa: E402
from pyflink.common import Row  # noqa: E402
from pyflink.datastream import StreamExecutionEnvironment  # noqa: E402

T0 = 1_767_225_600_000  # 2026-01-01T00:00:00Z


def records(n=1_500, minutes=3, seed=5):
    rng = random.Random(seed)
    out = []
    for i in range(n):
        out.append(
            {
                "device": rng.randrange(40),
                "ts": T0 + int(i * minutes * 60_000 / n) + rng.randint(-3_000, 3_000),
                "lon": 2.30 + rng.uniform(0, 0.08),
                "lat": 48.82 + rng.uniform(0, 0.05),
                "speed": rng.gauss(8, 3),
                "acc": rng.choice([None, 15.0, 120.0]),
            }
        )
    return out


def by_window(recs):
    windows = defaultdict(list)
    for r in recs:
        windows[r["ts"] // 60_000 * 60_000].append(r)
    return windows


def batch(recs, resolutions, accuracy=True, quantiles=None):
    table = pa.table(
        {k: pa.array([r[k] for r in recs], pa.float64()) for k in ("lon", "lat", "speed", "acc")}
    )
    out = dggs_stream.points_to_cells(
        table, resolutions, value="speed", accuracy="acc" if accuracy else None, quantiles=quantiles
    )
    return {
        (res, cell): row
        for res, cell, row in zip(
            out.column("resolution").to_pylist(), out.column("h3_index").to_pylist(), out.to_pylist()
        )
    }


def millis(window_start):
    if isinstance(window_start, dt.datetime):
        if window_start.tzinfo is not None:
            window_start = window_start.astimezone(dt.timezone.utc)
        return calendar.timegm(window_start.timetuple()) * 1000
    return int(window_start)


@pytest.fixture()
def pings_file(tmp_path):
    recs = records()
    path = tmp_path / "pings.json"
    with path.open("w") as f:  # the Kafka example's payload: ts in epoch milliseconds
        for r in recs:
            f.write(json.dumps(r) + "\n")
    return recs, str(path)


def collect(table):
    with table.execute().collect() as rows:
        return [tuple(r) for r in rows]


def test_plain_sql_counts_match_a_batch_run(pings_file):
    recs, path = pings_file
    t_env = pf.table_env()
    t_env.execute_sql(pf.file_source_ddl(path))
    got = collect(pf.plain_sql(t_env, resolution=9))
    want = {w: batch(rs, [9], accuracy=False) for w, rs in by_window(recs).items()}
    assert len(got) == sum(len(v) for v in want.values())
    for start, cell, points, mean in got:
        row = want[millis(start)][(9, cell)]
        assert points == row["count"]
        assert mean == pytest.approx(row["mean"], rel=1e-9)


def test_spread_sql_matches_points_to_cells(pings_file):
    recs, path = pings_file
    t_env = pf.table_env()
    t_env.execute_sql(pf.file_source_ddl(path))
    got = collect(pf.spread_sql(t_env, resolutions=(7, 9)))
    want = {w: batch(rs, [7, 9]) for w, rs in by_window(recs).items()}
    assert len(got) == sum(len(v) for v in want.values())
    for start, res, cell, points, mean in got:
        row = want[millis(start)][(res, cell)]
        assert points == pytest.approx(row["count"], rel=1e-9)
        assert mean == pytest.approx(row["mean"], rel=1e-9)


def test_merge_shard_spreads_h3_cells():
    rng = random.Random(3)
    for res in (7, 9, 11):
        cells = {
            dggs_stream.lonlat_to_cell(2.25 + rng.random() * 0.2, 48.8 + rng.random() * 0.12, res)
            for _ in range(2_000)
        }
        # `cell % 16` is the same for every one of these cells: their low bits are all 1.
        assert len({c % 16 for c in cells}) == 1
        counts = Counter(pf.merge_shard(c, 16) for c in cells)
        assert len(counts) == 16
        assert max(counts.values()) < 2 * len(cells) / 16


@pytest.mark.parametrize("merge_shards", [1, 32])
def test_partial_quantiles_equal_a_batch_run(merge_shards):
    recs = records(seed=9)
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_python_executable(sys.executable)
    env.set_parallelism(2)
    rows = [Row(r["device"], r["ts"], r["lon"], r["lat"], r["speed"], r["acc"]) for r in recs]
    pings = env.from_collection(rows, type_info=pf.PING_TYPE)
    cells = pf.partial_quantiles(pings, resolutions=(7, 9), shards=4, merge_shards=merge_shards)
    with cells.execute_and_collect() as it:
        got = [tuple(r) for r in it]
    want = {w: batch(rs, [7, 9], quantiles=pf.QUANTILES) for w, rs in by_window(recs).items()}
    assert len(got) == sum(len(v) for v in want.values())
    for start, res, cell, *stats in got:
        row = want[start][(res, cell)]
        for name, value in zip(pf.STATS, stats):
            if name in ("count", "min", "max", "p50", "p90"):
                assert value == row[name], name
            else:
                assert value == pytest.approx(row[name], rel=1e-9, abs=1e-12), name


def test_enrich_sql_matches_enrich_points(pings_file, tmp_path):
    import pyarrow.parquet as pq

    from conftest import write_geotiff

    recs, path = pings_file
    # An elevation-like raster under the pings: 0.001° pixels from (2.29, 48.88).
    raster = tmp_path / "dem.tif"
    write_geotiff(raster, 110, 80, lambda c, r: float((c * 7 + r * 3) % 50), origin=(2.29, 48.88), pixel=0.001)
    cells = dggs_stream.raster_to_cells(str(raster), 9).to_arrow()
    cells_path = str(tmp_path / "cells.parquet")
    pq.write_table(cells, cells_path)

    t_env = pf.table_env()
    t_env.execute_sql(pf.file_source_ddl(path))
    got = {(d, ts): v for d, ts, v in collect(pf.enrich_sql(t_env, cells_path, "mean"))}
    points = pa.table({k: [r[k] for r in recs] for k in ("device", "ts", "lon", "lat", "acc")})
    want = dggs_stream.enrich_points(points, cells, columns=["mean"], accuracy="acc")
    assert len(got) == len(recs)
    for d, ts, v in zip(*(want.column(c).to_pylist() for c in ("device", "ts", "mean"))):
        g = got[(d, ts)]
        assert (g is None or g != g) if v is None else g == pytest.approx(v, rel=1e-12)


def test_track_visits_add_up_to_track_cells():
    recs = records(n=600, seed=11)
    # One ping per device and millisecond, so the order of a device's pings is defined.
    recs = list({(r["device"], r["ts"]): r for r in recs}.values())
    # Pings without a valid position, between valid ones: skipped, not joined to.
    taken = {(r["device"], r["ts"]) for r in recs}
    for i, (lon, lat) in enumerate([(None, 48.83), (2.31, 91.0), (2.32, None)] * 4):
        device = i % 3
        ts = T0 + 40_000 + i * 7_001
        if (device, ts) not in taken:
            recs.append(dict(device=device, ts=ts, lon=lon, lat=lat, speed=1.0, acc=None))
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_python_executable(sys.executable)
    env.set_parallelism(2)
    rows = [Row(r["device"], r["ts"], r["lon"], r["lat"], r["speed"], r["acc"]) for r in recs]
    pings = env.from_collection(rows, type_info=pf.PING_TYPE)
    with pf.track_visits(pings, resolution=9, max_gap_minutes=1).execute_and_collect() as it:
        got = [tuple(r) for r in it]
    whole = dggs_stream.track_cells(
        pa.table(
            {
                "device": [r["device"] for r in recs],
                "ts": [r["ts"] for r in recs],
                "lon": pa.array([r["lon"] for r in recs], pa.float64()),
                "lat": pa.array([r["lat"] for r in recs], pa.float64()),
            }
        ),
        9,
        time="ts",
        track="device",
        max_gap=60_000,
    )
    want_time, want_entries = defaultdict(float), defaultdict(int)
    for row in whole.to_pylist():
        want_time[row["device"], row["h3_index"]] += row["duration"]
        want_entries[row["device"], row["h3_index"]] += row["entered"]
    got_time, got_entries = defaultdict(float), defaultdict(int)
    for device, cell, _enter, _exit, duration, entered in got:
        got_time[device, cell] += duration
        got_entries[device, cell] += entered
    assert got_time.keys() == want_time.keys()
    for key, ms in want_time.items():
        assert got_time[key] == pytest.approx(ms, abs=1e-6), key
    assert dict(got_entries) == dict(want_entries)


def test_device_stays_match_stay_points():
    rng = random.Random(21)
    recs = []
    for device in range(4):
        lon, lat, ts = 2.30 + device * 0.01, 48.85, T0
        while ts < T0 + 30 * 60_000:
            spot = (lon, lat)
            for _ in range(rng.randint(2, 25)):  # dwell, jittered within about 15 m
                ts += rng.randint(1_000, 20_000)
                recs.append(
                    dict(device=device, ts=ts, lon=spot[0] + rng.uniform(-1e-4, 1e-4),
                         lat=spot[1] + rng.uniform(-7e-5, 7e-5), speed=0.0, acc=None)
                )
            if rng.random() < 0.2:
                ts += rng.randint(60_000, 200_000)  # a gap: the device was off
            for _ in range(rng.randint(1, 6)):  # travel
                ts += rng.randint(1_000, 20_000)
                lon += rng.uniform(-1e-3, 1e-3)
                lat += rng.uniform(-1e-3, 1e-3)
                recs.append(dict(device=device, ts=ts, lon=lon, lat=lat, speed=5.0, acc=None))
    # Pings without a valid position, between valid ones: skipped.
    for i, (lon, lat) in enumerate([(None, 48.85), (2.3, 91.0)] * 3):
        recs.append(dict(device=i % 4, ts=T0 + 7 + i * 60_001, lon=lon, lat=lat, speed=1.0,
                         acc=None))
    # One ping per device and millisecond, so the order of a device's pings is defined.
    recs = list({(r["device"], r["ts"]): r for r in recs}.values())
    # Out of order by up to 5 s, within the jobs' 10 s watermark delay.
    recs.sort(key=lambda r: r["ts"] + rng.randint(-5_000, 5_000))
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_python_executable(sys.executable)
    env.set_parallelism(2)
    rows = [Row(r["device"], r["ts"], r["lon"], r["lat"], r["speed"], r["acc"]) for r in recs]
    pings = env.from_collection(rows, type_info=pf.PING_TYPE)
    job = pf.device_stays(pings, radius_m=40.0, min_minutes=1, max_gap_minutes=1,
                          resolution=9)
    with job.execute_and_collect() as it:
        got = sorted(tuple(r) for r in it)
    whole = dggs_stream.stay_points(
        pa.table(
            {
                "device": [r["device"] for r in recs],
                "ts": [r["ts"] for r in recs],
                "lon": pa.array([r["lon"] for r in recs], pa.float64()),
                "lat": pa.array([r["lat"] for r in recs], pa.float64()),
            }
        ),
        40.0,
        60_000,
        time="ts",
        track="device",
        max_gap=60_000,
        resolution=9,
    )
    want = sorted(tuple(r.values()) for r in whole.to_pylist())
    assert len(want) > 10
    assert got == want


class _Value:
    def __init__(self):
        self.v = None

    def value(self):
        return self.v

    def update(self, v):
        self.v = v

    def clear(self):
        self.v = None


class _List:
    def __init__(self):
        self.items = []

    def get(self):
        return iter(list(self.items))

    def add(self, v):
        self.items.append(v)

    def add_all(self, vs):
        self.items.extend(vs)

    def update(self, vs):
        self.items = list(vs)

    def clear(self):
        self.items = []


class _Map(dict):
    def put(self, k, v):
        self[k] = v

    def remove(self, k):
        del self[k]

    def contains(self, k):
        return k in self


class _Operator:
    """Drives one key of a KeyedProcessFunction: state, event-time timers, watermark."""

    def __init__(self, function, key=0):
        self.f, self.key = function, key
        self.watermark, self.timers, self.out = -(2**63), set(), []

        class Runtime:
            def get_map_state(_, d):
                return _Map()

            def get_list_state(_, d):
                return _List()

            def get_state(_, d):
                return _Value()

        function.open(Runtime())
        operator = self

        class Timers:
            def register_event_time_timer(_, t):
                operator.timers.add(t)

            def delete_event_time_timer(_, t):
                operator.timers.discard(t)

            def current_watermark(_):
                return operator.watermark

        class Context:
            def timer_service(_):
                return Timers()

            def get_current_key(_):
                return operator.key

        self.ctx = Context()

    def ping(self, ts, lon, lat):
        self.f.process_element(Row(device=self.key, ts=ts, lon=lon, lat=lat), self.ctx)

    def advance(self, watermark):
        self.watermark = watermark
        while self.timers and min(self.timers) <= watermark:
            t = min(self.timers)
            self.timers.remove(t)
            self.out.extend(tuple(r) for r in self.f.on_timer(t, self.ctx) or [])


def test_stay_points_drops_pings_behind_the_watermark():
    op = _Operator(pf.StayPoints(40.0, 30_000, 60_000, 9))
    op.ping(0, 2.3, 48.85)
    op.ping(30_000, 2.3, 48.85)
    op.advance(95_000)  # past the last fix plus max_gap: the stay is decided
    assert [r[1:3] for r in op.out] == [(0, 30_000)]
    op.ping(60_000, 2.3, 48.85)  # late, inside the gap that closed the stay: dropped
    op.ping(110_000, 2.3, 48.85)
    op.advance(10**12)
    assert len(op.out) == 1


def test_stay_points_extends_an_open_run_without_rescanning(monkeypatch):
    scanned = []
    real = dggs_stream.stay_points

    def counting(fixes, *args, **kwargs):
        scanned.append(fixes.num_rows)
        return real(fixes, *args, **kwargs)

    monkeypatch.setattr(pf.dggs_stream, "stay_points", counting)
    op = _Operator(pf.StayPoints(40.0, 60_000, 60_000, 9))
    n = 3_000  # a device parked for 50 minutes, one ping a second
    for i in range(n):
        op.ping(i * 1_000, 2.3 + 1e-6 * (i % 7), 48.85)
        op.advance(i * 1_000)
    op.advance(10**12)
    assert [r[4] for r in op.out] == [n]
    # Each ping is checked once against the anchor; the run is scanned when it ends.
    assert sum(scanned) < 4 * n, sum(scanned)


def test_stay_points_operator_matches_stay_points_on_random_tracks():
    rng = random.Random(9)
    for trial in range(20):
        op = _Operator(pf.StayPoints(40.0, 60_000, 60_000, 9))
        lon, lat, ts, fixes = 2.3, 48.85, T0, []
        for _ in range(rng.randint(5, 150)):
            ts += rng.choice([rng.randint(1_000, 20_000), rng.randint(50_000, 120_000)])
            if rng.random() < 0.3:
                lon += rng.uniform(-1e-3, 1e-3)
            fixes.append((ts, lon + rng.uniform(-2e-4, 2e-4), lat + rng.uniform(-2e-4, 2e-4)))
        for f in fixes:
            op.ping(*f)
            if rng.random() < 0.5:
                op.advance(f[0] - rng.randint(0, 5_000))
        op.advance(10**15)
        whole = dggs_stream.stay_points(
            pa.table(
                {
                    "ts": [f[0] for f in fixes],
                    "lon": pa.array([f[1] for f in fixes], pa.float64()),
                    "lat": pa.array([f[2] for f in fixes], pa.float64()),
                }
            ),
            40.0,
            60_000,
            time="ts",
            max_gap=60_000,
            resolution=9,
        )
        assert op.out == [(0, *r.values()) for r in whole.to_pylist()], trial


def test_stay_points_and_track_visits_use_single_expiry_timer_and_clear_state():
    stays_op = _Operator(pf.StayPoints(40.0, 60_000, 60_000, 9))
    for i in range(10):
        stays_op.ping(i * 10_000, 2.3, 48.85)
        stays_op.advance(i * 10_000)
        # Only one active expiry timer is scheduled rather than one per ping.
        assert len(stays_op.timers) <= 1
    stays_op.advance(10**12)
    assert len(stays_op.out) == 1
    assert stays_op.f.anchor.value() is None and stays_op.f.last.value() is None
    assert stays_op.f.expiry.value() is None

    track_op = _Operator(pf.TrackVisits(9, 60_000.0))
    track_op.ping(0, 2.3, 48.85)
    track_op.advance(10_000)
    track_op.ping(5_000, 2.31, 48.86)  # behind watermark: dropped
    assert track_op.f.previous.value()[0] == 0
    track_op.advance(100_000)  # past max_gap: previous state cleared
    assert track_op.f.previous.value() is None and track_op.f.expiry.value() is None


def test_expiry_update_keeps_a_buffered_pings_timer():
    # Flink keeps one event-time timer per key and time. With a 100 ms gap, the fix at
    # 0 ms sets the expiry timer at 101 ms; a ping at 101 ms shares that timer. When the
    # 50 ms fix moves the expiry to 151 ms, the 101 ms timer must stay for the ping.
    for function in (pf.TrackVisits(9, 100.0), pf.StayPoints(40.0, 60_000, 100, 9)):
        op = _Operator(function)
        op.ping(0, 8.54, 47.37)
        op.advance(0)
        op.ping(50, 8.54, 47.37)
        op.ping(101, 8.54, 47.37)
        op.advance(101)
        assert 101 not in function.pending, type(function).__name__
