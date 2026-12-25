"""
Tests of examples/streaming: windowed streaming results must equal a batch run over each
window's points, and a replay after a crash must not change them.
"""

from __future__ import annotations

import dataclasses
import json
import random
import sys
import types
from collections import defaultdict
from pathlib import Path

import pytest

pa = pytest.importorskip("pyarrow")

import dggs_stream  # noqa: E402

EXAMPLES = Path(__file__).resolve().parents[4] / "examples" / "streaming"
sys.path.insert(0, str(EXAMPLES))

import kafka_microbatch as km  # noqa: E402

T0 = 1_767_225_600_000  # 2026-01-01T00:00:00Z, in ms
CONFIG = km.WindowConfig(window_ms=60_000, allowed_lateness_ms=10_000, resolutions=(7, 9))
EXACT = ("resolution", "h3_index", "count", "min", "max", "p50", "p90")
ROUNDED = ("sum", "mean", "stddev")


def pings(n=6_000, minutes=5, partitions=3, seed=7, jitter_ms=3_000):
    """Kafka messages: in order per partition, event times jittered by up to `jitter_ms`."""
    rng = random.Random(seed)
    messages = []
    offsets = [0] * partitions
    for i in range(n):
        ts = T0 + int(i * minutes * 60_000 / n) + rng.randint(-jitter_ms, jitter_ms)
        record = {
            "ts": ts,
            "lon": 2.30 + rng.uniform(0, 0.12),
            "lat": 48.82 + rng.uniform(0, 0.08),
            "speed": rng.gauss(8, 3),
            "acc": rng.choice([None, 15.0, 120.0]),
        }
        p = rng.randrange(partitions)
        messages.append(km.Message(p, offsets[p], json.dumps(record).encode()))
        offsets[p] += 1
    return messages


def batch_result(messages, window_start):
    """What a batch run over the window's points gives, for comparison."""
    records = [json.loads(m.value) for m in messages]
    records = [r for r in records if window_start <= r["ts"] < window_start + CONFIG.window_ms]
    table = pa.table(
        {k: pa.array([r[k] for r in records], pa.float64()) for k in ("lon", "lat", "speed", "acc")}
    )
    out = dggs_stream.points_to_cells(
        table, list(CONFIG.resolutions), value="speed", accuracy="acc", quantiles="p50,p90"
    )
    return out.sort_by([("resolution", "ascending"), ("h3_index", "ascending")])


def windows_of(messages):
    return sorted({json.loads(m.value)["ts"] // 60_000 * 60_000 for m in messages})


def assert_matches_batch(store, messages):
    windows = windows_of(messages)
    assert sorted(set(store.cells().column("window_start").to_pylist())) == windows
    for start in windows:
        got, want = store.cells(start), batch_result(messages, start)
        assert got.num_rows == want.num_rows > 0
        for name in EXACT:
            assert got.column(name).to_pylist() == want.column(name).to_pylist(), (start, name)
        for name in ROUNDED:
            assert got.column(name).to_pylist() == pytest.approx(
                want.column(name).to_pylist(), rel=1e-9, abs=1e-12
            ), (start, name)


def assert_same_cells(got, want):
    """Equal cells; sums only up to summation order, as partials group points differently."""
    assert got.num_rows == want.num_rows
    for name in ("window_start", *EXACT):
        assert got.column(name).to_pylist() == want.column(name).to_pylist(), name
    for name in ROUNDED:
        assert got.column(name).to_pylist() == pytest.approx(
            want.column(name).to_pylist(), rel=1e-9, abs=1e-12
        ), name


def in_batches(messages, seed=1):
    rng = random.Random(seed)
    i = 0
    while i < len(messages):
        size = rng.randint(1, 700)
        yield messages[i : i + size]
        i += size


def test_microbatch_windows_match_a_batch_run(tmp_path):
    messages = pings()
    store = km.CellStore(str(tmp_path / "cells.sqlite"), CONFIG)
    for batch in in_batches(messages):
        store.process(batch)
    # Windows close as the watermark passes them, before the end of the stream.
    assert len(set(store.cells().column("window_start").to_pylist())) >= 3
    store.flush()
    assert store.late_records == 0
    assert_matches_batch(store, messages)


def test_replays_after_a_crash_count_once(tmp_path, monkeypatch):
    messages = pings(seed=11)
    path = str(tmp_path / "cells.sqlite")
    store = km.CellStore(path, CONFIG)
    batches = list(in_batches(messages, seed=2))
    half = len(batches) // 2
    for batch in batches[:half]:
        store.process(batch)

    # A crash while closing a window: the whole batch rolls back.
    def crash(*_):
        raise RuntimeError("crash")

    monkeypatch.setattr(km.CellStore, "_close_windows", crash)
    with pytest.raises(RuntimeError):
        store.process([m for b in batches[half:] for m in b])
    monkeypatch.undo()
    store.db.close()

    # Restart: Kafka redelivers from older offsets, in different batch sizes.
    store = km.CellStore(path, CONFIG)
    for batch in in_batches(messages, seed=3):
        store.process(batch)
    store.flush()
    assert_matches_batch(store, messages)


def test_late_records_are_dropped_and_counted(tmp_path):
    messages = pings(n=2_000, minutes=3)
    store = km.CellStore(str(tmp_path / "cells.sqlite"), CONFIG)
    store.process(messages)
    first = windows_of(messages)[0]
    before = store.cells(first)
    late = {"ts": first + 5_000, "lon": 2.35, "lat": 48.86, "speed": 99.0, "acc": None}
    store.process([km.Message(0, 10_000, json.dumps(late).encode())])
    assert store.late_records == 1
    assert store.cells(first).equals(before)
    assert store.next_offset(0) == 10_001


def message(partition, offset, record):
    return km.Message(partition, offset, json.dumps(record).encode())


def ping(ts_s, **kw):
    return {"ts": T0 + ts_s * 1000, "lon": 2.35, "lat": 48.86, "speed": 5.0, "acc": None, **kw}


def run_batches(path, batches, partitions=(0, 1, 2)):
    store = km.CellStore(str(path), CONFIG)
    store.add_partitions(partitions)
    for batch in batches:
        store.process(batch)
    store.flush()
    return store


def test_lateness_does_not_depend_on_poll_boundaries(tmp_path):
    # 60 s windows, 10 s lateness: partition 0 reaches 75 s before partition 1's 30 s ping.
    a, b, c = message(0, 0, ping(1)), message(0, 1, ping(75)), message(1, 0, ping(30))
    results = []
    for k, batches in enumerate([[[a, b, c]], [[a, b], [c]], [[a], [b], [c]], [[c], [a, b]]]):
        store = run_batches(tmp_path / f"{k}.sqlite", batches)
        assert store.late_records == 0
        results.append(store.cells())
    for r in results[1:]:
        assert_same_cells(r, results[0])
    assert results[0].column("count").to_pylist()[:2] == [2.0, 2.0]  # 0-60 s at r7 and r9


def interleave(messages, seed):
    """The same records with partitions interleaved differently, each partition in order."""
    rng = random.Random(seed)
    queues = defaultdict(list)
    for m in messages:
        queues[m.partition].append(m)
    out = []
    while queues:
        p = rng.choice(sorted(queues))
        out.append(queues[p].pop(0))
        if not queues[p]:
            del queues[p]
    return out


def test_late_records_do_not_depend_on_interleaving(tmp_path):
    # 20 s of jitter against 10 s of lateness: some records are late in every run.
    messages = pings(n=3_000, minutes=4, jitter_ms=20_000, seed=4)
    runs = []
    for k in range(3):
        order = interleave(messages, seed=k)
        store = run_batches(tmp_path / f"{k}.sqlite", in_batches(order, seed=10 + k))
        runs.append((store.late_records, store.cells()))
    assert runs[0][0] > 0
    for late, cells in runs[1:]:
        assert late == runs[0][0]
        assert_same_cells(cells, runs[0][1])


def test_unusable_records_are_quarantined_without_blocking(tmp_path):
    good = [message(0, i, ping(i)) for i in range(0, 50, 2)]
    bad = [
        km.Message(0, 1, None),  # a tombstone
        km.Message(0, 3, b"{not json"),
        message(0, 5, ping(5, lon="2.35")),
        message(0, 7, {"lon": 2.35, "lat": 48.86}),
        message(0, 9, ping(9, speed="fast")),
        km.Message(0, 11, b"[1, 2]"),
    ]
    batch = sorted(good + bad, key=lambda m: m.offset)
    store = km.CellStore(str(tmp_path / "cells.sqlite"), CONFIG)
    store.process(batch)
    store.process([message(0, 100, ping(52))])
    store.flush()
    assert store.quarantined == len(bad)
    reasons = dict(store.db.execute("SELECT offset, reason FROM quarantine").fetchall())
    assert reasons[1] == "tombstone" and reasons[3] == "invalid JSON"
    assert store.next_offset(0) == 101
    assert store.cells().column("count").to_pylist()[:2] == [len(good) + 1.0] * 2


def test_a_store_belongs_to_one_stream(tmp_path):
    path = str(tmp_path / "cells.sqlite")
    km.CellStore(path, CONFIG).db.close()
    km.CellStore(path, CONFIG).db.close()  # the same stream reopens
    for other in (
        km.WindowConfig(**{**CONFIG.__dict__, "topic": "other"}),
        km.WindowConfig(**{**CONFIG.__dict__, "window_ms": 30_000}),
    ):
        with pytest.raises(ValueError, match="another stream"):
            km.CellStore(path, other)


class FakeRecord:
    def __init__(self, message, error=None):
        self.message = message
        self._error = error

    def partition(self):
        return self.message.partition

    def offset(self):
        return self.message.offset

    def value(self):
        return self.message.value

    def error(self):
        return self._error


class FakeConsumer:
    def __init__(self, messages):
        self.batches = [[FakeRecord(m) for m in b] for b in in_batches(messages, seed=5)]
        self.commits = 0

    def consume(self, num_messages, timeout):
        return self.batches.pop(0) if self.batches else []

    def commit(self, asynchronous):
        self.commits += 1


def test_run_feeds_consumer_batches_to_the_store(tmp_path):
    messages = pings(n=2_000, minutes=3)
    consumer = FakeConsumer(messages)
    n_batches = len(consumer.batches)
    store = km.CellStore(str(tmp_path / "cells.sqlite"), CONFIG)
    km.run(consumer, store, max_idle_polls=2)
    assert consumer.commits == n_batches
    store.flush()
    assert_matches_batch(store, messages)


def test_run_stops_on_consumer_errors(tmp_path):
    messages = pings(n=200, minutes=1)
    consumer = FakeConsumer(messages)
    consumer.batches[0].append(FakeRecord(messages[0], error="offset out of range"))
    store = km.CellStore(str(tmp_path / "cells.sqlite"), CONFIG)
    with pytest.raises(RuntimeError, match="out of range"):
        km.run(consumer, store, max_idle_polls=2)
    assert store.next_offset(messages[0].partition) is None  # nothing of the poll kept


class FakeGroupConsumer:
    """A confluent_kafka.Consumer that keeps the callbacks a rebalance would call."""

    def __init__(self, config):
        self.callbacks = {}
        self.assigned = []

    def subscribe(self, topics, **callbacks):
        self.callbacks = callbacks

    def assign(self, partitions):
        self.assigned = [(p.partition, p.offset) for p in partitions]

    def rebalance(self, event, *partitions):
        parts = [types.SimpleNamespace(partition=p, offset=None) for p in partitions]
        if event in self.callbacks:
            self.callbacks[event](self, parts)


@pytest.mark.parametrize("event", ["on_revoke", "on_lost"])
def test_a_rebalance_drops_no_on_time_records(tmp_path, monkeypatch, event):
    fake = types.SimpleNamespace(Consumer=FakeGroupConsumer, OFFSET_BEGINNING=-2)
    monkeypatch.setitem(sys.modules, "confluent_kafka", fake)
    path = str(tmp_path / "cells.sqlite")
    with km.CellStore(path, CONFIG) as first, km.CellStore(path, CONFIG) as second:
        consumer = km.kafka_consumer("broker", first)
        consumer.rebalance("on_assign", 0, 1)
        # Partition 0 reaches 75 s; partition 1's ping at 30 s is still unread.
        first.process([message(0, 0, ping(1)), message(0, 1, ping(75)), message(1, 0, ping(2))])
        consumer.rebalance(event, 0, 1)
        consumer.rebalance("on_assign", 0)
        first.process([message(0, 2, ping(80))])
        assert first.cells(T0).num_rows == 0

        joined = km.kafka_consumer("broker", second)
        joined.rebalance("on_assign", 1)
        assert joined.assigned == [(1, 1)]
        second.process([message(1, 1, ping(30)), message(1, 2, ping(76))])
        assert second.late_records == 0
        assert first.cells(T0).column("count").to_pylist() == [3.0, 3.0]


def test_stores_with_an_active_column_wait_for_revoked_partitions(tmp_path):
    path = str(tmp_path / "cells.sqlite")
    with km.CellStore(path, CONFIG) as store:
        store.add_partitions([0, 1])
        with store.db:
            store.db.execute("ALTER TABLE offsets DROP COLUMN retired")
            store.db.execute("ALTER TABLE offsets ADD COLUMN active INTEGER NOT NULL DEFAULT 1")
            store.db.execute("UPDATE offsets SET active = 0")
    with km.CellStore(path, CONFIG) as store:
        store.add_partitions([0, 1])
        store.process([message(0, 0, ping(1)), message(0, 1, ping(75))])
        assert store.cells(T0).num_rows == 0
        store.process([message(1, 0, ping(30)), message(1, 1, ping(75))])
        assert store.late_records == 0
        assert store.cells(T0).column("count").to_pylist() == [2.0, 2.0]


def test_partition_removal_flush_reuse_and_input_guards(tmp_path):
    with pytest.raises(ValueError, match="window_ms"):
        km.WindowConfig(window_ms=0)
    with km.CellStore(str(tmp_path / "removed.sqlite"), CONFIG) as store:
        store.add_partitions([0, 1])
        # Partition 1 stays idle; removing it lets partition 0 close window 0.
        store.process([message(0, 0, ping(1)), message(0, 1, ping(75))])
        assert store.cells(T0).num_rows == 0
        store.remove_partitions([1])
        assert store.cells(T0).num_rows == 2
        assert store.cells(T0).column("count").to_pylist() == [1.0, 1.0]
        # Kafka assigns a retired partition again; it is waited for once it has a record.
        store.add_partitions([0, 1])
        assert store.watermark == T0 + 65_000
        store.process([message(1, 0, ping(70))])
        assert store.watermark == T0 + 60_000
        # Flushing does not seal _MAX, so later windows still process cleanly.
        store.flush()
        assert store.cells(T0 + 60_000).num_rows == 2
        store.process([message(0, 2, ping(130))])
        store.flush()
        assert store.cells(T0 + 120_000).num_rows == 2

        # NaN and out-of-range int64 timestamps are quarantined rather than poisoning JSON/SQLite.
        bad = [
            km.Message(0, 3, b'{"ts": 1767225600000, "lon": NaN, "lat": 48.86, "speed": 1.0}'),
            km.Message(0, 4, json.dumps({"ts": 1 << 63, "lon": 2.35, "lat": 48.86}).encode()),
        ]
        store.process(bad)
        assert store.quarantined == 2


def test_idle_partitions_hold_no_window_open(tmp_path):
    now = [100.0]
    config = dataclasses.replace(CONFIG, idle_timeout_ms=30_000)
    path = str(tmp_path / "idle.sqlite")
    with km.CellStore(path, config, clock=lambda: now[0],
                      wall_clock=lambda: now[0]) as store:
        store.add_partitions([0, 1])
        store.process([message(0, 0, ping(1)), message(1, 0, ping(2))])
        now[0] += 20
        store.process([message(0, 1, ping(75))])
        store.expire_idle()
        assert store.cells(T0).num_rows == 0
        now[0] += 10
        # `run` checks after empty polls too.
        km.run(FakeConsumer([]), store, max_idle_polls=1)
        assert store.cells(T0).column("count").to_pylist() == [2.0, 2.0]
        # A record of the quiet partition counts again: on time in an open window, late in
        # a closed one.
        store.process([message(1, 1, ping(3)), message(1, 2, ping(70))])
        assert store.late_records == 1
        assert store.watermark == T0 + 60_000
        # With every partition idle, the watermark stays and open windows stay open.
        now[0] += 60
        store.expire_idle()
        assert store.cells(T0 + 60_000).num_rows == 0

    # The setting may change between runs, and the clock starts with the assignment.
    with km.CellStore(path, dataclasses.replace(config, idle_timeout_ms=50_000),
                      clock=lambda: now[0],
                      wall_clock=lambda: now[0]) as store:
        store.add_partitions([0, 1])
        store.process([message(0, 2, ping(140))])
        store.release_partitions([1])
        now[0] += 60
        store.process([message(0, 3, ping(141))])
        store.expire_idle()  # partition 1 is no longer this consumer's to call idle
        assert store.cells(T0 + 60_000).num_rows == 0
    with pytest.raises(ValueError, match="idle_timeout_ms"):
        km.WindowConfig(idle_timeout_ms=0)


@pytest.mark.parametrize("killed", [False, True])
def test_a_partition_that_changes_owner_while_idle_holds_windows_open(tmp_path, killed):
    """Whether its consumer releases it or dies, the records the next owner finds unread in
    an idle partition are on time."""
    now = [100.0]
    config = dataclasses.replace(CONFIG, idle_timeout_ms=30_000)
    path = str(tmp_path / "handover.sqlite")

    def store():
        return km.CellStore(path, config, clock=lambda: now[0], wall_clock=lambda: now[0])

    with store() as old, store() as new:
        old.add_partitions([1])
        new.add_partitions([0])
        old.process([message(1, 0, ping(1))])
        new.process([message(0, 0, ping(2))])
        now[0] += 30
        old.expire_idle()
        new.process([message(0, 1, ping(70))])
        assert new.cells(T0).num_rows == 2  # idle: partition 0 alone closes the window
        # Saying so again keeps it idle for longer than one timeout.
        for _ in range(4):
            now[0] += 10
            old.expire_idle()
        new.process([message(0, 2, ping(130))])
        assert new.cells(T0 + 60_000).num_rows == 2
        if killed:
            now[0] += 31
        else:
            old.release_partitions([1])
        new.process([message(0, 3, ping(400))])
        new.add_partitions([1])
        new.process([message(1, 1, ping(125)), message(1, 2, ping(200))])
        assert new.late_records == 0
