"""
Tests of examples/streaming: windowed streaming results must equal a batch run over each
window's points, and a replay after a crash must not change them.
"""

from __future__ import annotations

import json
import random
import sys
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


def pings(n=6_000, minutes=5, partitions=3, seed=7):
    """Kafka messages: in order per partition, event times jittered by up to 3 s."""
    rng = random.Random(seed)
    messages = []
    offsets = [0] * partitions
    for i in range(n):
        ts = T0 + int(i * minutes * 60_000 / n) + rng.randint(-3_000, 3_000)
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


class FakeRecord:
    def __init__(self, message):
        self.message = message

    def partition(self):
        return self.message.partition

    def offset(self):
        return self.message.offset

    def value(self):
        return self.message.value

    def error(self):
        return None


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
