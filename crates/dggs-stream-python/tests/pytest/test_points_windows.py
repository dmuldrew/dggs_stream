"""`points_to_cells(time=..., window=...)`: point events per tumbling event-time window.
Expected cells come from `lonlat_to_cell` over the points of each window, and the late
points from replaying the watermark rule in plain Python."""

from __future__ import annotations

import datetime as dt
import math
import random
from collections import Counter

import pytest

pa = pytest.importorskip("pyarrow")

from dggs_stream import lonlat_to_cell, points_to_cells  # noqa: E402


def pings(n: int, jitter: int, seed: int = 3) -> "pa.Table":
    """Pings near San Francisco every 2 s of event time, arriving out of order by up to
    `jitter` seconds."""
    rng = random.Random(seed)
    lons, lats, times = [], [], []
    for i in range(n):
        lons.append(-122.42 + rng.uniform(-0.03, 0.03))
        lats.append(37.77 + rng.uniform(-0.03, 0.03))
        times.append(2 * i - rng.randint(0, jitter))
    return pa.table({"lon": lons, "lat": lats, "t": pa.array(times, pa.int64())})


def expected(table, window, lateness, res):
    """((window_start, cell) -> count, late) by replaying the watermark in Python."""
    counts, late, latest = Counter(), 0, None
    cols = table.to_pydict()
    for lon, lat, t in zip(cols["lon"], cols["lat"], cols["t"]):
        start = (t // window) * window
        if latest is not None and start + window <= latest - lateness:
            late += 1
            continue
        latest = t if latest is None else max(latest, t)
        counts[(start, lonlat_to_cell(lon, lat, res))] += 1
    return counts, late


@pytest.mark.parametrize("lateness", [0, 15])
@pytest.mark.parametrize("batch_size", [1, 37, 10_000])
def test_windows_count_the_points_that_arrive_in_time(lateness, batch_size):
    table = pings(800, jitter=20)
    out = points_to_cells(table, 8, time="t", window=60, allowed_lateness=lateness,
                          batch_size=batch_size)
    want, late = expected(table, 60, lateness, 8)
    assert int(out.schema.metadata[b"late_points"]) == late
    if lateness == 0:
        assert late > 0
    got = Counter()
    for start, end, cell, count in zip(*(out.column(c).to_pylist()
                                         for c in ("window_start", "window_end", "h3_index",
                                                   "count"))):
        assert end == start + 60
        got[(start, cell)] += count
    assert got == want
    assert int(out.schema.metadata[b"windows"]) == len({w for w, _ in want})
    # Windows come out in time order.
    starts = out.column("window_start").to_pylist()
    assert starts == sorted(starts)


def test_timestamp_windows_are_in_seconds_and_keep_the_type():
    base = dt.datetime(2026, 12, 12, 8, 0, tzinfo=dt.timezone.utc)
    times = [base + dt.timedelta(seconds=s) for s in (0, 30, 59.5, 61, 125)]
    table = pa.table({
        "lon": [-122.42] * 5,
        "lat": [37.77] * 5,
        "ts": pa.array(times, pa.timestamp("ms", tz="UTC")),
    })
    out = points_to_cells(table, 7, time="ts", window=60)
    assert out.schema.field("window_start").type == pa.timestamp("ms", tz="UTC")
    rows = sorted(zip(out.column("window_start").to_pylist(), out.column("count").to_pylist()))
    assert rows == [
        (base, 3.0),
        (base + dt.timedelta(minutes=1), 1.0),
        (base + dt.timedelta(minutes=2), 1.0),
    ]
    # A tenth of a second is exactly 100 ms.
    tenths = points_to_cells(table, 7, time="ts", window=0.1)
    assert len(tenths) == 5
    with pytest.raises(ValueError, match="whole number"):
        points_to_cells(table, 7, time="ts", window=0.0001)


def test_streamed_windows_leave_before_the_input_ends():
    table = pings(400, jitter=0)
    reader = points_to_cells(table, 8, time="t", window=100, batch_size=10, stream=True)
    first = reader.read_next_batch()
    assert first.num_rows > 0
    assert set(first.column("window_start").to_pylist()) == {0}
    rest = reader.read_all()
    assert reader.late_points == 0 and reader.windows == 8
    assert min(rest.column("window_start").to_pylist()) == 100


def test_null_times_are_skipped_and_columns_can_be_chosen():
    table = pa.table({
        "lon": [-122.42, -122.42, -122.42],
        "lat": [37.77, 37.77, 37.77],
        "t": pa.array([1, None, 2], pa.int64()),
    })
    out = points_to_cells(table, 8, time="t", window=10,
                          columns=["h3_index", "window_end", "count"])
    assert out.column_names == ["h3_index", "window_end", "count"]
    assert out.column("count").to_pylist() == [2.0]
    assert int(out.schema.metadata[b"skipped_points"]) == 1


def test_window_arguments_are_checked():
    table = pings(10, jitter=0)
    with pytest.raises(ValueError, match="time column and a window"):
        points_to_cells(table, 8, window=60)
    with pytest.raises(ValueError, match="time column and a window"):
        points_to_cells(table, 8, time="t")
    with pytest.raises(ValueError, match="arrival order"):
        points_to_cells(table, 8, time="t", window=60, order="north_to_south")
    with pytest.raises(ValueError, match="whole number"):
        points_to_cells(table, 8, time="t", window=1.5)
    with pytest.raises(ValueError, match="negative"):
        points_to_cells(table, 8, time="t", window=60, allowed_lateness=-1)
    floats = table.set_column(2, "t", table.column("t").cast(pa.float64()))
    with pytest.raises(ValueError, match="cast float times"):
        points_to_cells(floats, 8, time="t", window=60)


def test_integer_time_boundaries_are_int64():
    table = pa.table({"lon": [0.0], "lat": [0.0], "t": pa.array([7], pa.int32())})
    out = points_to_cells(table, 7, time="t", window=10)
    for name in ("window_start", "window_end"):
        assert out.schema.field(name).type == pa.int64()


def test_large_integer_timestamp_window_keeps_its_last_tick():
    size = 2**53 + 1
    table = pa.table({"lon": [0.0], "lat": [0.0],
                      "t": pa.array([size - 1], pa.int64()).cast(pa.timestamp("s"))})
    out = points_to_cells(table, 7, time="t", window=size)
    assert out.column("window_start").cast(pa.int64()).to_pylist() == [0]
    assert out.column("window_end").cast(pa.int64()).to_pylist() == [size]


def expected_sliding(table, window, slide, lateness, res):
    """((window_start, cell) -> count, late): each point in every window holding it that
    is still open when it arrives."""
    counts, late, latest = Counter(), 0, None
    cols = table.to_pydict()
    for lon, lat, t in zip(cols["lon"], cols["lat"], cols["t"]):
        watermark = None if latest is None else latest - lateness
        last = (t // slide) * slide
        starts = [s for s in range(last, t - window, -slide)
                  if watermark is None or s + window > watermark]
        if not starts:
            late += 1
            continue
        latest = t if latest is None else max(latest, t)
        for start in starts:
            counts[(start, lonlat_to_cell(lon, lat, res))] += 1
    return counts, late


@pytest.mark.parametrize("batch_size", [1, 37, 10_000])
def test_sliding_windows_count_each_point_in_every_open_window(batch_size):
    # Late only once its newest window has closed: out of order by more than 40 s.
    table = pings(600, jitter=60)
    out = points_to_cells(table, 8, time="t", window=60, slide=20, allowed_lateness=5,
                          batch_size=batch_size)
    want, late = expected_sliding(table, 60, 20, 5, 8)
    assert late > 0
    assert int(out.schema.metadata[b"late_points"]) == late
    got = Counter()
    for start, end, cell, count in zip(*(out.column(c).to_pylist()
                                         for c in ("window_start", "window_end", "h3_index",
                                                   "count"))):
        assert end == start + 60 and start % 20 == 0
        got[(start, cell)] += count
    assert got == want


def expected_sessions(table, gap, lateness, res):
    """((start, end, cell) -> count, late): each cell's points split at gaps of `gap` or
    more, after dropping points earlier than the watermark."""
    per_cell, late, latest = {}, 0, None
    cols = table.to_pydict()
    for lon, lat, t in zip(cols["lon"], cols["lat"], cols["t"]):
        if latest is not None and t < latest - lateness:
            late += 1
            continue
        latest = t if latest is None else max(latest, t)
        per_cell.setdefault(lonlat_to_cell(lon, lat, res), []).append(t)
    sessions = Counter()
    for cell, times in per_cell.items():
        times.sort()
        first = 0
        for i in range(1, len(times) + 1):
            if i == len(times) or times[i] - times[i - 1] >= gap:
                sessions[(times[first], times[i - 1] + gap, cell)] += i - first
                first = i
    return sessions, late


@pytest.mark.parametrize("batch_size", [1, 37, 10_000])
def test_sessions_split_each_cells_points_at_gaps(batch_size):
    table = pings(600, jitter=20)
    out = points_to_cells(table, 7, time="t", session_gap=30, allowed_lateness=20,
                          batch_size=batch_size)
    want, late = expected_sessions(table, 30, 20, 7)
    assert int(out.schema.metadata[b"late_points"]) == late
    got = Counter()
    for start, end, cell, count in zip(*(out.column(c).to_pylist()
                                         for c in ("window_start", "window_end", "h3_index",
                                                   "count"))):
        got[(start, end, cell)] += count
    assert got == want
    assert int(out.schema.metadata[b"windows"]) == len(want)


def test_sessions_keep_timestamp_types():
    base = dt.datetime(2026, 12, 12, 8, 0, tzinfo=dt.timezone.utc)
    times = [base + dt.timedelta(seconds=s) for s in (0, 20, 100)]
    table = pa.table({
        "lon": [-122.42] * 3,
        "lat": [37.77] * 3,
        "ts": pa.array(times, pa.timestamp("ms", tz="UTC")),
    })
    out = points_to_cells(table, 7, time="ts", session_gap=30)
    assert out.schema.field("window_end").type == pa.timestamp("ms", tz="UTC")
    rows = sorted(zip(out.column("window_start").to_pylist(),
                      out.column("window_end").to_pylist(), out.column("count").to_pylist()))
    assert rows == [
        (base, base + dt.timedelta(seconds=50), 2.0),
        (base + dt.timedelta(seconds=100), base + dt.timedelta(seconds=130), 1.0),
    ]


def test_sliding_and_session_arguments_are_checked():
    table = pings(10, jitter=0)
    with pytest.raises(ValueError, match="slide needs window"):
        points_to_cells(table, 8, time="t", slide=10)
    with pytest.raises(ValueError, match="not both"):
        points_to_cells(table, 8, time="t", window=60, session_gap=10)
    with pytest.raises(ValueError, match="time column"):
        points_to_cells(table, 8, session_gap=10)
    with pytest.raises(ValueError, match="must not exceed"):
        points_to_cells(table, 8, time="t", window=60, slide=90)
    with pytest.raises(ValueError, match="whole number"):
        points_to_cells(table, 8, time="t", session_gap=0)


@pytest.mark.parametrize("tick", [-(2**63), 2**63 - 1])
@pytest.mark.parametrize("options", [{"window": 1}, {"session_gap": 1}])
def test_extreme_ticks_preserve_repeated_points(tick, options):
    table = pa.table({"lon": [0., 0.], "lat": [0., 0.], "t": [tick, tick]})
    out = points_to_cells(table, 7, time="t", batch_size=1, **options)
    assert out["count"].to_pylist() == [2.]
    assert out.schema.metadata[b"late_points"] == b"0"


def test_sparse_windows_drain_before_the_batch_ends():
    n = 1000
    table = pa.table({"lon": [0.] * n, "lat": [0.] * n, "t": range(n)})
    with points_to_cells(table, 7, time="t", window=1, stream=True,
                         aggregation_budget_mb=1) as reader:
        assert reader.read_all().num_rows == n
        assert reader.peak_cells <= 2


def test_first_window_clips_start_but_keeps_epoch_alignment():
    first = -(2**63)
    table = pa.table({"lon": [0., 0.], "lat": [0., 0.], "t": [first, first + 8]})
    out = points_to_cells(table, 7, time="t", window=10)
    assert out["window_start"].to_pylist() == [first, first + 8]
    assert out["window_end"].to_pylist() == [first + 8, first + 18]
    with pytest.raises(RuntimeError, match="minimum Int64 tick"):
        points_to_cells(table, 7, time="t", window=10, slide=2)


@pytest.mark.parametrize("batch_size", [1, 2])
def test_expired_sliding_starts_below_int64_are_ignored(batch_size):
    first = -(2**63)

    def scan(watermark):
        table = pa.table({"lon": [0., 0.], "lat": [0., 0.], "t": [watermark, first]})
        return points_to_cells(table, 7, time="t", window=10, slide=2, batch_size=batch_size)

    late = scan(0)
    assert late["window_start"].to_pylist() == [-8, -6, -4, -2, 0]
    assert late["count"].to_pylist() == [1.] * 5
    assert late.schema.metadata[b"late_points"] == b"1"

    # The last unrepresentable start (first - 2) ends exactly at this watermark.
    partial = scan(first + 8)
    assert partial["window_start"].to_pylist() == list(range(first, first + 10, 2))
    assert partial["count"].to_pylist() == [2., 1., 1., 1., 1.]
    assert partial.schema.metadata[b"late_points"] == b"0"


def _window_counts(out) -> Counter:
    return Counter({
        (start, cell): count
        for start, cell, count in zip(*(out.column(c).to_pylist()
                                         for c in ("window_start", "h3_index", "count")))
    })


def test_input_mostly_out_of_time_order_raises_instead_of_dropping_it():
    table = pings(800, jitter=0).take(list(range(799, -1, -1)))  # newest first
    with pytest.raises(RuntimeError, match="max_late_fraction") as err:
        points_to_cells(table, 8, time="t", window=60)
    assert "math.inf" not in str(err.value)  # the message names the option, not Python
    assert "unbounded" in str(err.value)
    # Accepting the drops returns what arrived in time.
    out = points_to_cells(table, 8, time="t", window=60, max_late_fraction=1)
    _, late = expected(table, 60, 0, 8)
    assert int(out.schema.metadata[b"late_points"]) == late > 400


def test_some_late_points_are_still_dropped_and_counted():
    # Jitter beyond the lateness: a few late points, well under half.
    table = pings(800, jitter=20)
    out = points_to_cells(table, 8, time="t", window=60)
    _, late = expected(table, 60, 0, 8)
    assert 0 < int(out.schema.metadata[b"late_points"]) == late < 400
    with pytest.raises(RuntimeError, match="max_late_fraction"):
        points_to_cells(table, 8, time="t", window=60, max_late_fraction=0)


@pytest.mark.parametrize("batch_size", [1, 64, 10_000])
def test_unbounded_lateness_aggregates_unsorted_history_exactly(batch_size):
    table = pings(800, jitter=0)
    order = list(range(800))
    random.Random(5).shuffle(order)
    shuffled = table.take(order)
    want = _window_counts(points_to_cells(table, 8, time="t", window=60))
    out = points_to_cells(shuffled, 8, time="t", window=60, allowed_lateness=math.inf,
                          batch_size=batch_size)
    assert int(out.schema.metadata[b"late_points"]) == 0
    assert _window_counts(out) == want
    starts = out.column("window_start").to_pylist()
    assert starts == sorted(starts)
    # Sliding windows and sessions too.
    for kwargs in ({"window": 60, "slide": 20}, {"session_gap": 10}):
        sorted_out = points_to_cells(table, 8, time="t", **kwargs)
        any_order = points_to_cells(shuffled, 8, time="t", allowed_lateness=math.inf,
                                    batch_size=batch_size, **kwargs)
        assert sorted(any_order.to_pylist(), key=str) == sorted(sorted_out.to_pylist(), key=str)


def test_max_late_fraction_is_checked():
    table = pings(10, jitter=0)
    for bad in (-0.1, 1.5, True, "half", math.nan):
        with pytest.raises(ValueError, match="max_late_fraction"):
            points_to_cells(table, 8, time="t", window=60, max_late_fraction=bad)
    with pytest.raises(ValueError, match="window"):
        points_to_cells(table, 8, time="t", max_late_fraction=0.5)


def feed(*messages):
    """`(partition, time)` messages at one place, as a table."""
    return pa.table(
        {
            "lon": [0.0] * len(messages),
            "lat": [0.0] * len(messages),
            "p": pa.array([p for p, _ in messages], pa.int32()),
            "t": pa.array([t for _, t in messages], pa.int64()),
        }
    )


def test_the_watermark_follows_the_slowest_partition():
    table = feed((0, 5), (0, 95), (1, 3), (1, 99))

    def scan(**options):
        out = points_to_cells(table, 5, time="t", window=10, batch_size=1, **options)
        late = int(out.schema.metadata[b"late_points"])
        return dict(zip(out["window_start"].to_pylist(), out["count"].to_pylist())), late

    assert scan() == ({0: 1.0, 90: 2.0}, 1)
    assert scan(partition="p", partitions=2) == ({0: 2.0, 90: 2.0}, 0)
    # A partition nobody announced is late if windows closed before its first point.
    assert scan(partition="p") == ({0: 1.0, 90: 2.0}, 1)


def test_an_idle_partition_lets_windows_close():
    import time

    schema = feed((0, 0)).schema

    def batches():
        yield feed((0, 1), (1, 2)).to_batches()[0]
        yield feed((0, 50)).to_batches()[0]
        time.sleep(0.3)
        yield feed((0, 51)).to_batches()[0]
        reached.append(True)
        yield feed((1, 52)).to_batches()[0]

    reached = []
    source = pa.RecordBatchReader.from_batches(schema, batches())
    with points_to_cells(source, 5, time="t", window=10, partition="p", partitions=2,
                         idle_timeout=0.1, stream=True) as cells:
        first = cells.read_next_batch()
        assert not reached, "the window closed while partition 1 was silent"
        assert first["window_start"].to_pylist() == [0]
        assert first["count"].to_pylist() == [2.0]
        rest = cells.read_all()
    assert rest["count"].to_pylist() == [3.0]


@pytest.mark.parametrize(
    "options, message",
    [
        ({"partition": "p"}, "partition needs windows"),
        ({"time": "t", "window": 5, "partitions": 2}, "need partition"),
        ({"time": "t", "window": 5, "idle_timeout": 2}, "need partition"),
        ({"time": "t", "window": 5, "partition": "p", "partitions": 0}, "positive integer"),
        ({"time": "t", "window": 5, "partition": "p", "idle_timeout": 0}, "positive number"),
        ({"time": "t", "window": 5, "partition": "lon"}, "must be an integer column"),
        ({"time": "t", "window": 5, "compact": True}, "event-time windows"),
    ],
)
def test_partition_options_are_checked(options, message):
    with pytest.raises((ValueError, RuntimeError), match=message):
        points_to_cells(feed((0, 1)), 5, **options)
