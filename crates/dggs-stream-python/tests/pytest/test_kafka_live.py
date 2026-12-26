"""
The Kafka workers of examples/streaming against a real broker. Their results are compared
with one batch run over the same pings after a crash at the worst moment and after a
rebalance, and expired records must stop them.

Set DGGS_TEST_KAFKA_BOOTSTRAP to a broker's address to run them (see docs/testing.md).
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4

import pytest

pytest.importorskip("pyarrow")
BOOTSTRAP = os.environ.get("DGGS_TEST_KAFKA_BOOTSTRAP")
if not BOOTSTRAP:
    pytest.skip("set DGGS_TEST_KAFKA_BOOTSTRAP to run the live Kafka tests",
                allow_module_level=True)
# No skip without confluent-kafka: a broker was asked for.
from confluent_kafka import Consumer, Producer, TopicPartition  # noqa: E402
from confluent_kafka.admin import AdminClient, NewTopic  # noqa: E402

EXAMPLES = Path(__file__).resolve().parents[4] / "examples" / "streaming"
sys.path.insert(0, str(EXAMPLES))

import kafka_microbatch as km  # noqa: E402
import kafka_sharded as ks  # noqa: E402
from test_sharded_kafka_example import (  # noqa: E402
    T0,
    assert_tables_match,
    batch_reference,
    make_messages,
)

KAFKA = {"bootstrap.servers": BOOTSTRAP}
WORKER = Path(__file__).with_name("kafka_live_worker.py")
MINUTES = 5
PARTITIONS = 3
SHARDS = 4


def wait_for(what, condition, seconds=60):
    deadline = time.monotonic() + seconds
    while not (result := condition()):
        assert time.monotonic() < deadline, f"no {what} after {seconds} s"
        time.sleep(0.1)
    return result


class Pipeline:
    """Topics of one test, and the workers that read them."""

    def __init__(self, tmp_path):
        self.dir = tmp_path
        self.topic = f"dggs-test-{uuid4().hex}"
        self.config = ks.ShardedConfig(
            topic=self.topic, partials_topic=f"{self.topic}-partials", quarantine_topic=None,
            source_partitions=PARTITIONS, merge_shards=SHARDS,
        )
        self.workers = []
        self.admin = AdminClient(KAFKA)
        # Idempotence keeps a partition's order when a batch is retried, as the first ones to a
        # new topic can be. Pings out of order would be late, rightly.
        self.producer = Producer({**KAFKA, "enable.idempotence": True})
        topics = [NewTopic(self.topic, PARTITIONS, 1),
                  NewTopic(self.config.partials_topic, SHARDS, 1)]
        for future in self.admin.create_topics(topics).values():
            future.result(20)

    def close(self):
        for worker in self.workers:
            worker.kill()
            worker.wait()
        for future in self.admin.delete_topics([self.topic, self.config.partials_topic]).values():
            future.result(20)

    def send(self, messages):
        for m in messages:
            self.producer.produce(self.topic, m.value, partition=m.partition)
        assert self.producer.flush(20) == 0

    def end(self):
        """Closes every window of the pings: one far later ping in each partition."""
        ping = {"ts": T0 + 60 * 60_000, "lon": 2.35, "lat": 48.86, "speed": 1.0, "acc": None}
        self.send([ks.Message(p, 0, json.dumps(ping).encode()) for p in range(PARTITIONS)])

    def start(self, kind, name="w0", batch=100, kill=None, nth=1):
        config = {k: getattr(self.config, k) for k in
                  ("topic", "partials_topic", "quarantine_topic", "source_partitions",
                   "merge_shards")}
        spec = {
            "kind": kind, "name": name, "batch": batch, "kill": kill, "nth": nth,
            "bootstrap": BOOTSTRAP, "group": self.topic, "dir": str(self.dir),
            "log": str(self.dir / f"{kind}-{name}.log"), "examples": str(EXAMPLES),
            "config": config,
        }
        worker = subprocess.Popen([sys.executable, str(WORKER), json.dumps(spec)])
        self.workers.append(worker)
        return worker

    def events(self, kind, name="w0"):
        path = self.dir / f"{kind}-{name}.log"
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def assigned(self, kind, name="w0"):
        """The partitions a worker was assigned last, None before it was."""
        lists = [detail for event, detail in self.events(kind, name) if event == "assigned"]
        return lists[-1] if lists else None

    def dies(self, worker, kind, step):
        """Waits until a worker has killed itself at `step`, and not failed otherwise."""
        assert worker.wait(60) == -signal.SIGKILL
        assert ["killed", step] in self.events(kind)

    def running(self):
        """That no worker has failed, for conditions that would otherwise time out."""
        assert all(w.poll() in (None, -signal.SIGKILL) for w in self.workers)
        return True

    def microbatch_store(self):
        return km.CellStore(str(self.dir / "cells.sqlite"), km.WindowConfig(topic=self.topic))

    def microbatch_cells(self):
        """The micro-batch store's rows once every window has closed, and its late records."""
        with self.microbatch_store() as store:
            wait_for("closed windows", lambda: self.running() and store.watermark > T0 + 50 * 60_000)
            return store.cells(), store.late_records

    def sharded_cells(self):
        """The merge shards' rows once every window has closed, and their late partials."""
        tables, late = [], 0
        for shard in range(SHARDS):
            path = self.dir / "shards" / f"shard-{shard}.sqlite"
            wait_for("shard", lambda path=path: self.running() and path.exists())
            with ks.MergeShardStore(str(path), shard, self.config) as store:
                wait_for("closed windows",
                         lambda s=store: self.running() and s.watermark() > T0 + 50 * 60_000)
                tables.append(store.cells())
                late += store.late_partials
        return ks.combine_shard_tables(tables), late

    def expected(self, messages):
        return batch_reference(messages, self.config)


@pytest.fixture
def pipeline(tmp_path):
    p = Pipeline(tmp_path)
    try:
        yield p
    finally:
        p.close()


@pytest.fixture
def messages():
    return make_messages(n=1_500, minutes=MINUTES, partitions=PARTITIONS, seed=31)


@pytest.mark.parametrize("step", ["window close", "consumer commit"])
def test_microbatch_counts_once_after_a_kill(pipeline, messages, step):
    pipeline.send(messages)
    pipeline.dies(pipeline.start("microbatch", kill=step, nth=4), "microbatch", step)
    with pipeline.microbatch_store() as store:
        stored = [store.next_offset(p) or 0 for p in range(PARTITIONS)]
    assert 0 < sum(stored) < len(messages)
    pipeline.start("microbatch")
    pipeline.end()
    cells, late = pipeline.microbatch_cells()
    assert late == 0
    assert_tables_match(cells, pipeline.expected(messages))


def split_for_rebalance(messages):
    """
    The pings before a rebalance, those of partition 0 just after it, and the rest. Partition 0
    is nearly done while the others have only their first minute, so a rebalance that stopped
    waiting for them would close their windows at the next ping of partition 0.
    """
    ahead = [m for m in messages if m.partition == 0]
    behind = [m for m in messages if m.partition != 0]
    first = [m for m in behind if json.loads(m.value)["ts"] < T0 + 60_000]
    return ahead[:-10] + first, ahead[-10:], [m for m in behind if m not in first]


def test_microbatch_rebalance_loses_nothing(pipeline, messages):
    before, ahead, rest = split_for_rebalance(messages)

    def stored(store, count):
        return lambda: pipeline.running() and count == sum(
            store.next_offset(p) or 0 for p in range(PARTITIONS))

    pipeline.send(before)
    pipeline.start("microbatch", "w0")
    with pipeline.microbatch_store() as store:
        wait_for("early pings", stored(store, len(before)))
        pipeline.start("microbatch", "w1")
        wait_for("partitions of both workers", lambda: pipeline.running()
                 and pipeline.assigned("microbatch", "w1")
                 and len(pipeline.assigned("microbatch", "w0")) < PARTITIONS)
        pipeline.send(ahead)
        wait_for("pings of partition 0", stored(store, len(before) + len(ahead)))
    pipeline.send(rest)
    pipeline.end()
    cells, late = pipeline.microbatch_cells()
    assert late == 0
    assert_tables_match(cells, pipeline.expected(messages))


def test_microbatch_stops_at_records_deleted_unread(pipeline, messages):
    pipeline.send(messages[:600])
    # A group that has the partitions at once: nothing else is in it.
    with pipeline.microbatch_store() as store:
        consumer = km.kafka_consumer(BOOTSTRAP, store, pipeline.topic + "-a")
        km.run(consumer, store, timeout=0.5, max_idle_polls=12)
        consumer.close()
        offsets = [store.next_offset(p) for p in range(PARTITIONS)]
        assert sum(offsets) == 600
        cells = store.cells()
        pipeline.send(messages[600:])
        gap = TopicPartition(pipeline.topic, 1, offsets[1] + 5)
        for future in pipeline.admin.delete_records([gap]).values():
            future.result(20)
        consumer = km.kafka_consumer(BOOTSTRAP, store, pipeline.topic + "-b")
        try:
            with pytest.raises(RuntimeError, match="(?i)offset out of range"):
                km.run(consumer, store, timeout=0.5, max_idle_polls=40)
        finally:
            consumer.close()
        assert store.next_offset(1) == offsets[1]
        assert store.cells().slice(0, cells.num_rows).equals(cells)


@pytest.mark.parametrize("step", ["transaction commit", "checkpoint"])
def test_ingest_counts_once_after_a_kill(pipeline, messages, step):
    pipeline.send(messages)
    # The checkpoint is also saved once per partition on assignment.
    nth = 4 + (PARTITIONS if step == "checkpoint" else 0)
    pipeline.start("merge")
    pipeline.dies(pipeline.start("ingest", kill=step, nth=nth), "ingest", step)
    # Other batches than before: an aborted one that was read would overlap them.
    pipeline.start("ingest", batch=70)
    pipeline.end()
    cells, late = pipeline.sharded_cells()
    assert late == 0
    assert_tables_match(cells, pipeline.expected(messages))

    if step == "transaction commit":
        # The killed worker's batch did reach the log, where only its abort hides it.
        counts = {}
        for level in ("read_uncommitted", "read_committed"):
            reader = Consumer({**KAFKA, "group.id": level + pipeline.topic, "isolation.level": level,
                               "enable.partition.eof": True})
            reader.assign([TopicPartition(pipeline.config.partials_topic, s, 0)
                           for s in range(SHARDS)])
            counts[level], ends = 0, 0
            while ends < SHARDS:
                record = reader.poll(10)
                assert record is not None
                ends += record.error() is not None
                counts[level] += record.error() is None
            reader.close()
        assert counts["read_uncommitted"] > counts["read_committed"]


def test_merge_counts_once_after_a_kill(pipeline, messages):
    pipeline.send(messages)
    pipeline.start("ingest")
    worker = pipeline.start("merge", batch=20, kill="consumer commit", nth=4)
    pipeline.dies(worker, "merge", "consumer commit")
    pipeline.start("merge")
    pipeline.end()
    cells, late = pipeline.sharded_cells()
    assert late == 0
    assert_tables_match(cells, pipeline.expected(messages))


def test_sharded_workers_join_without_losing_pings(pipeline, messages):
    before, ahead, rest = split_for_rebalance(messages)
    pipeline.send(before)
    kinds = ("ingest", "merge")
    for kind in kinds:
        pipeline.start(kind, "w0")
    wait_for("assignments", lambda: pipeline.running()
             and all(pipeline.assigned(kind, "w0") for kind in kinds))
    for kind in kinds:
        pipeline.start(kind, "w1")
    wait_for("partitions of both workers", lambda: pipeline.running() and all(
        pipeline.assigned(kind, "w1")
        and len(pipeline.assigned(kind, "w0")) + len(pipeline.assigned(kind, "w1")) == total
        for kind, total in zip(kinds, (PARTITIONS, SHARDS))))
    pipeline.send(ahead)
    pipeline.send(rest)
    pipeline.end()
    cells, late = pipeline.sharded_cells()
    assert late == 0
    assert_tables_match(cells, pipeline.expected(messages))
