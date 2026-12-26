"""
Tests for examples/streaming/kafka_sharded.py:
- sharded two-tier ingest -> Arrow IPC -> merge matches a single batch run;
- duplicate replays, crash rollbacks, rebalance handoffs, late records, idle partitions,
  corrupt/unusable inputs, and multi-process workers preserve exact results.
"""

from __future__ import annotations

import json
import random
import sys
from collections import Counter, defaultdict
from pathlib import Path

import pytest

pa = pytest.importorskip("pyarrow")

import dggs_stream  # noqa: E402

EXAMPLES = Path(__file__).resolve().parents[4] / "examples" / "streaming"
sys.path.insert(0, str(EXAMPLES))

import kafka_sharded as ks  # noqa: E402

T0 = 1_767_225_600_000  # 2026-01-01T00:00:00Z, in ms
EXACT = ("resolution", "h3_index", "count", "min", "max", "p50", "p90")
ROUNDED = ("sum", "mean", "stddev")


def make_messages(
    n: int = 6_000,
    minutes: int = 5,
    partitions: int = 8,
    seed: int = 7,
    jitter_ms: int = 3_000,
):
    rng = random.Random(seed)
    messages = []
    offsets = [0] * partitions
    for i in range(n):
        ts = T0 + int(i * minutes * 60_000 / n) + rng.randint(-jitter_ms, jitter_ms)
        rec = {
            "ts": ts,
            "lon": 2.30 + rng.uniform(0, 0.12),
            "lat": 48.82 + rng.uniform(0, 0.08),
            "speed": rng.gauss(8, 3),
            "acc": rng.choice([None, 15.0, 120.0]),
        }
        p = rng.randrange(partitions)
        messages.append(ks.Message(p, offsets[p], json.dumps(rec).encode()))
        offsets[p] += 1
    return messages


def batch_reference(messages, cfg: ks.ShardedConfig):
    records = [json.loads(m.value) for m in messages if m.value is not None]
    by_win = defaultdict(list)
    for r in records:
        by_win[r["ts"] - (r["ts"] % cfg.window_ms)].append(r)
    tables = []
    for start in sorted(by_win):
        recs = by_win[start]
        table = pa.table(
            {k: pa.array([r[k] for r in recs], pa.float64()) for k in ("lon", "lat", "speed", "acc")}
        )
        out = dggs_stream.points_to_cells(
            table,
            list(cfg.resolutions),
            value=cfg.value,
            accuracy=cfg.accuracy,
            quantiles=cfg.quantiles,
            grid=cfg.grid,
        )
        out = out.add_column(0, "window_start", pa.array([start] * out.num_rows, pa.int64()))
        tables.append(out)
    return ks.combine_shard_tables(tables, grid=cfg.grid)


def assert_tables_match(got: pa.Table, want: pa.Table):
    assert got.num_rows == want.num_rows > 0
    for name in ("window_start", *EXACT):
        assert got.column(name).to_pylist() == want.column(name).to_pylist(), name
    for name in ROUNDED:
        assert got.column(name).to_pylist() == pytest.approx(
            want.column(name).to_pylist(), rel=1e-9, abs=1e-12
        ), name


def route_to_shards(workers, batches, stores, flush_workers=None):
    """Feed batches across ingest workers and route envelopes in FIFO order to merge shards."""
    shard_offsets = defaultdict(int)
    for worker, batch in zip(workers, batches):
        res = worker.process_batch(batch)
        for shard, frames in res.envelopes_by_shard.items():
            if not frames:
                continue
            msgs = []
            for frame in frames:
                msgs.append(ks.PartialMessage(shard, shard_offsets[shard], frame))
                shard_offsets[shard] += 1
            stores[shard].process(msgs)
    if flush_workers is not None:
        for worker, parts in flush_workers:
            flushed = worker.flush_envelopes(parts)
            for shard, frames in flushed.items():
                msgs = []
                for frame in frames:
                    msgs.append(ks.PartialMessage(shard, shard_offsets[shard], frame))
                    shard_offsets[shard] += 1
                stores[shard].process(msgs)


def in_batches(messages, seed: int = 1, max_size: int = 700):
    rng = random.Random(seed)
    i = 0
    while i < len(messages):
        size = rng.randint(1, max_size)
        yield messages[i : i + size]
        i += size


def test_merge_shard_spreads_h3_cells_and_arrow_matches_scalar():
    rng = random.Random(3)
    for res, shards in ((7, 16), (9, 32), (11, 32)):
        cells = sorted(
            {
                dggs_stream.lonlat_to_cell(
                    2.25 + rng.random() * 0.2, 48.8 + rng.random() * 0.12, res
                )
                for _ in range(2_000)
            }
        )
        counts = Counter(ks.merge_shard(c, shards) for c in cells)
        assert len(counts) == shards
        assert max(counts.values()) < 2 * len(cells) / shards

    high_bit_cells = [0x8928308280FFFFF, (1 << 63) + 123456789, (1 << 64) - 1, 0, 1]
    got = ks.merge_shards_arrow(pa.array(high_bit_cells, pa.uint64()), 32).to_pylist()
    want = [ks.merge_shard(c, 32) for c in high_bit_cells]
    assert got == want

    signed_view = pa.array([c - (1 << 64) if c >= (1 << 63) else c for c in high_bit_cells], pa.int64())
    assert ks.merge_shards_arrow(signed_view, 32).to_pylist() == want


def test_envelope_roundtrip():
    p_env = ks.PartialEnvelope(3, 10, 25, T0, 7, b"arrow-ipc-payload")
    p_dec = ks.decode_envelope(ks.encode_envelope(p_env))
    assert p_dec == p_env

    w_env = ks.WatermarkEnvelope(3, 25, T0 + 50_000, flush=True)
    w_dec = ks.decode_envelope(ks.encode_envelope(w_env))
    assert w_dec == w_env

    with pytest.raises(ValueError):
        ks.decode_envelope(b"BAD")
    with pytest.raises(ValueError):
        ks.decode_envelope(b"DGSP\x01\x01short")


def test_sharded_pipeline_matches_batch_run(tmp_path):
    cfg = ks.ShardedConfig(source_partitions=8, merge_shards=16)
    messages = make_messages(n=6_000, minutes=5, partitions=8, seed=7)
    ingest_workers = [ks.IngestWorker(cfg) for _ in range(3)]
    stores = {
        s: ks.MergeShardStore(str(tmp_path / f"shard-{s}.sqlite"), s, cfg)
        for s in range(cfg.merge_shards)
    }
    try:
        batches = list(in_batches(messages, seed=42))
        part_owner = {p: p % 3 for p in range(8)}
        ordered_batches = []
        ordered_workers = []
        for b in batches:
            per_owner = defaultdict(list)
            for m in b:
                per_owner[part_owner[m.partition]].append(m)
            for oid, grp in per_owner.items():
                ordered_workers.append(ingest_workers[oid])
                ordered_batches.append(grp)

        route_to_shards(
            ordered_workers,
            ordered_batches,
            stores,
            flush_workers=[(ingest_workers[p % 3], [p]) for p in range(8)],
        )
        got = ks.combine_shard_tables([st.cells() for st in stores.values()], grid=cfg.grid)
        want = batch_reference(messages, cfg)
        assert_tables_match(got, want)
    finally:
        for st in stores.values():
            st.close()


def test_ingest_duplicate_replay_and_overlap_guard(tmp_path):
    cfg = ks.ShardedConfig(source_partitions=2, merge_shards=4)
    msgs = make_messages(n=400, minutes=2, partitions=2, seed=15)
    worker = ks.IngestWorker(cfg)
    stores = {
        s: ks.MergeShardStore(str(tmp_path / f"shard-{s}.sqlite"), s, cfg)
        for s in range(cfg.merge_shards)
    }
    try:
        res1 = worker.process_batch(msgs[:200])
        res_dup = worker.process_batch(msgs[:200])
        assert all(not v for v in res_dup.envelopes_by_shard.values())

        # Deliver res1 twice to merge shards at new merge offsets -> still counted once.
        off = defaultdict(int)
        for s, frames in res1.envelopes_by_shard.items():
            for frame in frames:
                stores[s].process([ks.PartialMessage(s, off[s], frame)])
                off[s] += 1
        for s, frames in res1.envelopes_by_shard.items():
            for frame in frames:
                stores[s].process([ks.PartialMessage(s, off[s], frame)])
                off[s] += 1

        # Overlapping partial [0, 300) after committed [0, 200) must raise rather than double-count.
        fresh_worker = ks.IngestWorker(cfg)
        res_overlap = fresh_worker.process_batch([m for m in msgs if m.partition == 0][:150])
        target_shard = next(s for s, frames in res_overlap.envelopes_by_shard.items() if len(frames) > 1)
        with pytest.raises(ValueError, match="overlapping partial replay"):
            stores[target_shard].process(
                [ks.PartialMessage(target_shard, off[target_shard], res_overlap.envelopes_by_shard[target_shard][0])]
            )

        res2 = worker.process_batch(msgs[200:])
        for s, frames in res2.envelopes_by_shard.items():
            for frame in frames:
                stores[s].process([ks.PartialMessage(s, off[s], frame)])
                off[s] += 1
        for s, frames in worker.flush_envelopes().items():
            for frame in frames:
                stores[s].process([ks.PartialMessage(s, off[s], frame)])
                off[s] += 1
        got = ks.combine_shard_tables([st.cells() for st in stores.values()])
        assert_tables_match(got, batch_reference(msgs, cfg))
    finally:
        for st in stores.values():
            st.close()


def test_merge_crash_and_replay_counts_once(tmp_path, monkeypatch):
    cfg = ks.ShardedConfig(source_partitions=4, merge_shards=4)
    msgs = make_messages(n=2_000, minutes=4, partitions=4, seed=11)
    worker = ks.IngestWorker(cfg)
    batches = list(in_batches(msgs, seed=9, max_size=400))
    shard_logs = defaultdict(list)
    for b in batches:
        res = worker.process_batch(b)
        for s, frames in res.envelopes_by_shard.items():
            shard_logs[s].extend(frames)
    for s, frames in worker.flush_envelopes().items():
        shard_logs[s].extend(frames)

    stores = {
        s: ks.MergeShardStore(str(tmp_path / f"shard-{s}.sqlite"), s, cfg)
        for s in range(cfg.merge_shards)
    }
    half = {s: len(frames) // 2 for s, frames in shard_logs.items()}
    for s, st in stores.items():
        st.process([ks.PartialMessage(s, i, f) for i, f in enumerate(shard_logs[s][: half[s]])])

    # Crash inside _close_windows on shard 0: entire batch rolls back.
    def crash(*_):
        raise RuntimeError("boom")

    monkeypatch.setattr(ks.MergeShardStore, "_close_windows", crash)
    with pytest.raises(RuntimeError, match="boom"):
        stores[0].process(
            [ks.PartialMessage(0, i, f) for i, f in enumerate(shard_logs[0][half[0] :], start=half[0])]
        )
    monkeypatch.undo()
    for st in stores.values():
        st.close()

    # Reopen and replay from older offset 0 on shard 0.
    reopened = {
        s: ks.MergeShardStore(str(tmp_path / f"shard-{s}.sqlite"), s, cfg)
        for s in range(cfg.merge_shards)
    }
    try:
        for s, st in reopened.items():
            st.process([ks.PartialMessage(s, i, f) for i, f in enumerate(shard_logs[s])])
        got = ks.combine_shard_tables([st.cells() for st in reopened.values()])
        assert_tables_match(got, batch_reference(msgs, cfg))
    finally:
        for st in reopened.values():
            st.close()


def test_rebalance_handoff_preserves_offsets_and_watermarks(tmp_path):
    cfg = ks.ShardedConfig(source_partitions=2, merge_shards=4)
    cp_path = str(tmp_path / "cp.sqlite")
    # Partition 0 advances watermark past window 0 (0-60s).
    p0_first = [
        ks.Message(0, 0, json.dumps({"ts": T0 + 1_000, "lon": 2.35, "lat": 48.86, "speed": 5.0}).encode()),
        ks.Message(0, 1, json.dumps({"ts": T0 + 75_000, "lon": 2.35, "lat": 48.86, "speed": 5.0}).encode()),
    ]
    p0_late = [
        ks.Message(0, 2, json.dumps({"ts": T0 + 5_000, "lon": 2.35, "lat": 48.86, "speed": 99.0}).encode()),
    ]
    p1_msgs = [
        ks.Message(1, 0, json.dumps({"ts": T0 + 80_000, "lon": 2.35, "lat": 48.86, "speed": 7.0}).encode()),
    ]
    cp1 = ks.PartitionCheckpoint(cp_path, cfg)
    w1 = ks.IngestWorker(cfg, checkpoint=cp1)
    r1 = w1.process_batch(p0_first)
    cp1.close()

    # Rebalance partition 0 to a brand-new worker w2 sharing checkpoint db.
    cp2 = ks.PartitionCheckpoint(cp_path, cfg)
    w2 = ks.IngestWorker(cfg, checkpoint=cp2)
    # Replay of offset 1 is skipped; late offset 2 is dropped because watermark stayed at T0 + 65_000.
    r2 = w2.process_batch([p0_first[1], *p0_late, *p1_msgs])
    assert r2.late_records == 1
    cp2.close()

    stores = {
        s: ks.MergeShardStore(str(tmp_path / f"shard-{s}.sqlite"), s, cfg)
        for s in range(cfg.merge_shards)
    }
    try:
        off = defaultdict(int)
        for res in (r1, r2):
            for s, frames in res.envelopes_by_shard.items():
                for f in frames:
                    stores[s].process([ks.PartialMessage(s, off[s], f)])
                    off[s] += 1
        for s, frames in w2.flush_envelopes().items():
            for f in frames:
                stores[s].process([ks.PartialMessage(s, off[s], f)])
                off[s] += 1
        got = ks.combine_shard_tables([st.cells() for st in stores.values()])
        # Window 0 has 1 ping (ts=1s), window 1 has 2 pings (ts=75s and ts=80s).
        by_win = defaultdict(float)
        for row in got.to_pylist():
            if row["resolution"] == 9:
                by_win[row["window_start"]] += row["count"]
        assert by_win == {T0: 1.0, T0 + 60_000: 2.0}
    finally:
        for st in stores.values():
            st.close()


def test_quarantine_and_lateness_independent_of_poll_boundaries_and_interleaving(tmp_path):
    cfg = ks.ShardedConfig(source_partitions=3, merge_shards=4)
    # Mixed valid and invalid records forces fallback from bulk Arrow JSON to per-record _parse_record.
    good = [
        ks.Message(0, i, json.dumps({"ts": T0 + i * 1000, "lon": 2.35, "lat": 48.86, "speed": 5.0}).encode())
        for i in range(0, 20, 2)
    ]
    bad = [
        ks.Message(0, 1, None),
        ks.Message(0, 3, b"{not json"),
        ks.Message(0, 5, json.dumps({"ts": T0 + 5000, "lon": "2.35", "lat": 48.86}).encode()),
        ks.Message(0, 7, b'{"ts": 1767225600000, "lon": NaN, "lat": 48.86}'),
        ks.Message(0, 9, json.dumps({"ts": 1 << 63, "lon": 2.35, "lat": 48.86}).encode()),
        ks.Message(0, 11, json.dumps({"ts": True, "lon": 2.35, "lat": 48.86}).encode()),
    ]
    mixed = sorted(good + bad, key=lambda m: m.offset)
    w = ks.IngestWorker(cfg)
    res = w.process_batch(mixed)
    assert len(res.quarantined) == len(bad)
    assert res.quarantined[0].reason == "tombstone"
    assert res.quarantined[1].reason == "invalid JSON"

    # Interleaving partitions with 20s jitter against 10s lateness yields identical late count & output.
    msgs = make_messages(n=2_400, minutes=4, partitions=3, jitter_ms=20_000, seed=4)
    runs = []
    for k in range(3):
        rng = random.Random(k)
        queues = defaultdict(list)
        for m in msgs:
            queues[m.partition].append(m)
        worker = ks.IngestWorker(cfg)
        stores = {
            s: ks.MergeShardStore(str(tmp_path / f"run{k}-s{s}.sqlite"), s, cfg)
            for s in range(cfg.merge_shards)
        }
        try:
            off = defaultdict(int)
            late = 0
            while queues:
                p = rng.choice(sorted(queues))
                take = min(len(queues[p]), rng.randint(1, 150))
                batch = queues[p][:take]
                del queues[p][:take]
                if not queues[p]:
                    del queues[p]
                r = worker.process_batch(batch)
                late += r.late_records
                for s, frames in r.envelopes_by_shard.items():
                    for f in frames:
                        stores[s].process([ks.PartialMessage(s, off[s], f)])
                        off[s] += 1
            for s, frames in worker.flush_envelopes().items():
                for f in frames:
                    stores[s].process([ks.PartialMessage(s, off[s], f)])
                    off[s] += 1
            runs.append((late, ks.combine_shard_tables([st.cells() for st in stores.values()])))
        finally:
            for st in stores.values():
                st.close()
    assert runs[0][0] > 0
    for late, tbl in runs[1:]:
        assert late == runs[0][0]
        assert_tables_match(tbl, runs[0][1])


def test_idle_partition_timeout_and_config_mismatch(tmp_path):
    cfg = ks.ShardedConfig(source_partitions=2, merge_shards=2, idle_timeout_ms=5_000)
    db_path = str(tmp_path / "shard-0.sqlite")
    with ks.MergeShardStore(db_path, 0, cfg) as st:
        assert st.merge_shard == 0
    with pytest.raises(ValueError, match="another stream"):
        ks.MergeShardStore(db_path, 0, ks.ShardedConfig(source_partitions=2, merge_shards=2, window_ms=30_000))

    worker = ks.IngestWorker(cfg)
    r1 = worker.process_batch(
        [ks.Message(0, 0, json.dumps({"ts": T0 + 1_000, "lon": 2.35, "lat": 48.86, "speed": 4.0}).encode())]
    )
    r2 = worker.process_batch(
        [ks.Message(0, 1, json.dumps({"ts": T0 + 75_000, "lon": 2.35, "lat": 48.86, "speed": 6.0}).encode())]
    )
    stores = {
        s: ks.MergeShardStore(str(tmp_path / f"idle-s{s}.sqlite"), s, cfg)
        for s in range(cfg.merge_shards)
    }
    try:
        off = defaultdict(int)
        for s, frames in r1.envelopes_by_shard.items():
            for f in frames:
                stores[s].process([ks.PartialMessage(s, off[s], f)], now_ms=1_000)
                off[s] += 1
        # Partition 1 has never sent anything, so window 0 is still open at now_ms=1000.
        assert sum(st.cells(T0).num_rows for st in stores.values()) == 0
        # Advance partition 0 at now_ms=7000 (> idle_timeout_ms=5000 after 1000): partition 1 is idle.
        for s, frames in r2.envelopes_by_shard.items():
            for f in frames:
                stores[s].process([ks.PartialMessage(s, off[s], f)], now_ms=7_000)
                off[s] += 1
        assert sum(st.cells(T0).num_rows for st in stores.values()) == 2
    finally:
        for st in stores.values():
            st.close()


def test_multiprocess_workers_match_batch_run(tmp_path):
    cfg = ks.ShardedConfig(source_partitions=4, merge_shards=8)
    part_dir = ks._write_synthetic_partitions(tmp_path / "parts", 2_000, 5.0, cfg.source_partitions)
    res = ks.run_local_multiprocess(part_dir, tmp_path / "run", cfg, workers=2, batch_size=300)
    tables = []
    for s in range(cfg.merge_shards):
        with ks.MergeShardStore(str(res["db_dir"] / f"shard-{s}.sqlite"), s, cfg) as st:
            tables.append(st.cells())
    got = ks.combine_shard_tables(tables, grid=cfg.grid)

    all_msgs = []
    for p in range(cfg.source_partitions):
        with (part_dir / f"part-{p}.ndjson").open("rb") as f:
            for off, line in enumerate(f):
                all_msgs.append(ks.Message(p, off, line.rstrip(b"\r\n")))
    want = batch_reference(all_msgs, cfg)
    assert_tables_match(got, want)


def test_empty_shard_generator_keeps_schema():
    empty = pa.table({"window_start": pa.array([], pa.int64()), "count": pa.array([], pa.float64())})
    assert ks.combine_shard_tables(iter([empty])).schema == empty.schema


def test_kafka_transaction_restores_watermark_after_handoff(tmp_path):
    import os
    from uuid import uuid4

    bootstrap = os.environ.get("DGGS_TEST_KAFKA_BOOTSTRAP")
    if not bootstrap:
        pytest.skip("set DGGS_TEST_KAFKA_BOOTSTRAP to run the live Kafka test")
    from confluent_kafka import Consumer, Producer, TopicPartition
    from confluent_kafka.admin import AdminClient, NewTopic

    prefix = f"dggs-test-{uuid4().hex}"
    cfg = ks.ShardedConfig(topic=prefix, partials_topic=prefix + "-partials",
                           source_partitions=1, merge_shards=1, allowed_lateness_ms=0)
    kafka = {"bootstrap.servers": bootstrap}
    admin = AdminClient(kafka)
    topics = [cfg.topic, cfg.partials_topic]
    for future in admin.create_topics([NewTopic(t, 1, 1) for t in topics]).values():
        future.result(20)

    producer = Producer({**kafka, "enable.idempotence": True})
    observer = Consumer({**kafka, "group.id": prefix, "enable.auto.commit": False})
    try:
        for offset, ts in enumerate([T0 + cfg.window_ms, T0]):
            producer.produce(cfg.topic, json.dumps({"ts": ts, "lon": 2, "lat": 48, "speed": 5}))
            assert producer.flush(10) == 0
            ks.run_ingest_kafka(bootstrap, cfg, group=prefix, transactional_id=prefix,
                                checkpoint_db=str(tmp_path / f"worker-{offset}.sqlite"),
                                timeout=0.5, max_idle_polls=10)
            part = observer.committed([TopicPartition(cfg.topic, 0)], timeout=10)[0]
            assert part.offset == offset + 1
            assert int(part.metadata) == T0 + cfg.window_ms
            with ks.PartitionCheckpoint(str(tmp_path / f"worker-{offset}.sqlite"), cfg) as db:
                assert db.load(0) == (part.offset, int(part.metadata))
    finally:
        observer.close()
        for future in admin.delete_topics(topics).values():
            future.result(20)


def test_oversized_shard_slices_split_into_replay_safe_pieces(tmp_path):
    # One merge shard and a small record budget: each (partition, window) slice needs
    # several pieces. Each must fit, and replaying them all must count each once.
    cfg = ks.ShardedConfig(source_partitions=2, merge_shards=1, max_record_bytes=4096)
    msgs = make_messages(n=3_000, minutes=2, partitions=2, seed=21)
    worker = ks.IngestWorker(cfg)
    frames = []
    for batch in in_batches(msgs, seed=4, max_size=1_500):
        frames += worker.process_batch(batch).envelopes_by_shard[0]
    frames += worker.flush_envelopes()[0]
    partials = [ks.decode_envelope(f) for f in frames]
    partials = [e for e in partials if isinstance(e, ks.PartialEnvelope)]
    assert all(len(f) <= cfg.max_record_bytes for f in frames)
    pieces = Counter((e.source_partition, e.offset_start, e.window_start) for e in partials)
    assert max(pieces.values()) > 1
    for key, n in pieces.items():
        got = sorted(e.piece for e in partials if (e.source_partition, e.offset_start, e.window_start) == key)
        assert got == list(range(n))

    with ks.MergeShardStore(str(tmp_path / "shard-0.sqlite"), 0, cfg) as store:
        # Every partial delivered twice before its watermark, at new merge offsets.
        offset = 0
        for frame in frames:
            env = ks.decode_envelope(frame)
            copies = 2 if isinstance(env, ks.PartialEnvelope) else 1
            for _ in range(copies):
                store.process([ks.PartialMessage(0, offset, frame)])
                offset += 1
        assert_tables_match(store.cells(), batch_reference(msgs, cfg))


def test_numbers_too_large_for_a_float_are_quarantined():
    cfg = ks.ShardedConfig(source_partitions=1, merge_shards=2)
    huge = "1" + "0" * 400
    good = {"ts": T0, "lon": 2.3, "lat": 48.8, "speed": 5.0, "acc": 15.0}
    values = [
        json.dumps(good).encode(),
        json.dumps(good).replace('"lon": 2.3', f'"lon": {huge}').encode(),
        json.dumps(good).replace('"speed": 5.0', f'"speed": {huge}').encode(),
    ]
    res = ks.IngestWorker(cfg).process_batch([ks.Message(0, i, v) for i, v in enumerate(values)])
    assert [(q.offset, q.reason) for q in res.quarantined] == [
        (1, "lon or lat is not a number"), (2, "speed is not a number")]
    assert res.offsets == {0: (3, T0 - cfg.allowed_lateness_ms)}


class _FakeConsumer:
    def __init__(self, low):
        self.low = low
        self.assigned = None

    def get_watermark_offsets(self, partition, timeout=None, cached=False):
        return self.low[partition.partition], 1_000

    def assign(self, partitions):
        self.assigned = [(p.partition, p.offset) for p in partitions]


class _Partition:
    def __init__(self, partition, topic="pings.partials"):
        self.topic, self.partition, self.offset = topic, partition, None


def test_merge_assignment_refuses_a_shard_whose_history_expired(tmp_path):
    cfg = ks.ShardedConfig(source_partitions=1, merge_shards=3)
    stores = {s: ks.MergeShardStore(str(tmp_path / f"shard-{s}.sqlite"), s, cfg) for s in range(3)}
    try:
        with stores[1].db:
            stores[1].db.execute("INSERT INTO merge_offsets VALUES (1, 40)")
        # Shard 0: no state, log from 0. Shard 1: state at 40, log from 30. Both resume.
        consumer = _FakeConsumer({0: 0, 1: 30, 2: 0})
        ks.assign_merge_shards(consumer, [_Partition(0), _Partition(1)], stores.get, tmp_path, -2)
        assert consumer.assigned == [(0, -2), (1, 40)]
        # A shard without its database, or behind the retained log, is refused.
        for shard, low in ((2, 5), (1, 41)):
            consumer = _FakeConsumer({shard: low})
            with pytest.raises(RuntimeError, match=f"merge shard {shard}: .* begins at offset {low}"):
                ks.assign_merge_shards(consumer, [_Partition(shard)], stores.get, tmp_path, -2)
            assert consumer.assigned is None
    finally:
        for st in stores.values():
            st.close()


def _live_kafka():
    import os

    bootstrap = os.environ.get("DGGS_TEST_KAFKA_BOOTSTRAP")
    if not bootstrap:
        pytest.skip("set DGGS_TEST_KAFKA_BOOTSTRAP to run the live Kafka test")
    return bootstrap


def test_kafka_ingest_quarantines_and_splits_records(tmp_path):
    from uuid import uuid4

    bootstrap = _live_kafka()
    from confluent_kafka import Consumer, Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    prefix = f"dggs-test-{uuid4().hex}"
    cfg = ks.ShardedConfig(topic=prefix, partials_topic=prefix + "-partials",
                           quarantine_topic=prefix + "-quarantine", source_partitions=1,
                           merge_shards=1, max_record_bytes=4096)
    kafka = {"bootstrap.servers": bootstrap}
    admin = AdminClient(kafka)
    topics = [cfg.topic, cfg.partials_topic, cfg.quarantine_topic]
    for future in admin.create_topics([NewTopic(t, 1, 1) for t in topics]).values():
        future.result(20)
    msgs = [m for m in make_messages(n=600, minutes=1, partitions=1, seed=3)]
    producer = Producer({**kafka, "enable.idempotence": True})
    reader = Consumer({**kafka, "group.id": prefix + "-reader", "auto.offset.reset": "earliest",
                       "isolation.level": "read_committed"})
    try:
        for m in msgs[:300]:
            producer.produce(cfg.topic, m.value)
        producer.produce(cfg.topic, b"{not json")
        for m in msgs[300:]:
            producer.produce(cfg.topic, m.value)
        assert producer.flush(10) == 0
        ks.run_ingest_kafka(bootstrap, cfg, group=prefix, transactional_id=prefix,
                            timeout=0.5, max_idle_polls=20)

        reader.subscribe([cfg.quarantine_topic, cfg.partials_topic])
        records = []
        for _ in range(20):
            records += [r for r in reader.consume(1_000, 0.5) if r.error() is None]
        dead = [r for r in records if r.topic() == cfg.quarantine_topic]
        assert len(dead) == 1
        assert dead[0].value() == b"{not json"
        assert dead[0].key() == f"{cfg.topic}:0:300".encode()
        assert dict(dead[0].headers())["reason"] == b"invalid JSON"
        partials = [r for r in records if r.topic() == cfg.partials_topic]
        assert all(len(r.value()) <= cfg.max_record_bytes for r in partials)
        pieces = [e.piece for e in map(ks.decode_envelope, (r.value() for r in partials))
                  if isinstance(e, ks.PartialEnvelope)]
        assert max(pieces) > 0
    finally:
        reader.close()
        for future in admin.delete_topics(topics).values():
            future.result(20)


def test_kafka_merge_refuses_a_shard_without_its_history(tmp_path):
    from uuid import uuid4

    bootstrap = _live_kafka()
    from confluent_kafka import Producer, TopicPartition
    from confluent_kafka.admin import AdminClient, NewTopic

    prefix = f"dggs-test-{uuid4().hex}"
    cfg = ks.ShardedConfig(partials_topic=prefix, source_partitions=1, merge_shards=1)
    kafka = {"bootstrap.servers": bootstrap}
    admin = AdminClient(kafka)
    for future in admin.create_topics([NewTopic(prefix, 1, 1)]).values():
        future.result(20)
    try:
        producer = Producer({**kafka, "enable.idempotence": True})
        frame = ks.encode_envelope(ks.WatermarkEnvelope(0, 1, T0))
        for _ in range(3):
            producer.produce(prefix, frame, partition=0)
        assert producer.flush(10) == 0
        # Retention deleted the first two partials records.
        for future in admin.delete_records([TopicPartition(prefix, 0, 2)]).values():
            future.result(20)
        with pytest.raises(RuntimeError, match="merge shard 0: .* begins at offset 2"):
            ks.run_merge_kafka(bootstrap, cfg, str(tmp_path / "shards"), group=prefix,
                               timeout=0.5, max_idle_polls=10)
    finally:
        for future in admin.delete_topics([prefix]).values():
            future.result(20)


def test_resuming_partition_holds_window_across_polls_and_restart(tmp_path, monkeypatch):
    cfg = ks.ShardedConfig(source_partitions=2, merge_shards=1, idle_timeout_ms=50,
                           window_ms=100, allowed_lateness_ms=0, resolutions=(9,),
                           accuracy=None, max_record_bytes=2048)
    worker = ks.IngestWorker(cfg)

    def ping(partition, offset, ts):
        row = dict(ts=ts, lon=1 + offset * 0.05, lat=1, speed=1)
        return ks.Message(partition, offset, json.dumps(row).encode())

    active = worker.process_batch([ping(0, 0, 101)]).envelopes_by_shard[0]
    resumed = worker.process_batch([ping(1, i, 1) for i in range(20)]).envelopes_by_shard[0]
    assert len(resumed) >= 3
    frames = [ks.PartialMessage(0, i, f) for i, f in enumerate(active + resumed)]
    path = str(tmp_path / "resume.db")
    split = len(active) + 1
    with ks.MergeShardStore(path, 0, cfg) as store:
        store.process([], now_ms=0)
        store.process(frames[:split], now_ms=100)
        assert store.cells(0).num_rows == 0
    with ks.MergeShardStore(path, 0, cfg) as store:
        store.process(frames[split:], now_ms=200)
        assert store.late_partials == 0
        monkeypatch.setattr(ks, "_MERGE_BYTES", 1)
        monkeypatch.setattr(ks, "_MERGE_KEYS", 3)
        store.flush()
        assert store.cells(0).num_rows == 20


def test_oversized_single_state_fails_before_checkpoint(monkeypatch):
    worker = ks.IngestWorker(ks.ShardedConfig(source_partitions=2, merge_shards=1))
    messages = [ks.Message(0, 0, None), *make_messages(n=1, partitions=1)]
    messages[1] = ks.Message(1, 0, messages[1].value)
    monkeypatch.setattr(ks, "_ipc_stream", lambda table: b"x" * 1_000_000)
    with pytest.raises(ValueError, match="max_record_bytes"):
        worker.process_batch(messages)
    assert worker.checkpoint_state(0)[0] is None
    assert worker.checkpoint_state(1)[0] is None


def test_disk_merge_keeps_repeated_keys_together(tmp_path, monkeypatch):
    cfg = ks.ShardedConfig(source_partitions=1, merge_shards=1, accuracy=None)
    worker = ks.IngestWorker(cfg)
    monkeypatch.setattr(ks, "_MERGE_BYTES", 1)
    monkeypatch.setattr(ks, "_MERGE_KEYS", 1)
    messages = [
        ks.Message(0, i, json.dumps(dict(ts=T0, lon=2, lat=48, speed=i, acc=None)).encode())
        for i in range(10)
    ]
    with ks.MergeShardStore(str(tmp_path / "merge.sqlite"), 0, cfg) as store:
        offset = 0
        for message in messages:
            frames = worker.process_batch([message]).envelopes_by_shard[0]
            store.process([ks.PartialMessage(0, offset + j, f) for j, f in enumerate(frames)])
            offset += len(frames)
        store.flush()
        assert_tables_match(store.cells(), batch_reference(messages, cfg))
