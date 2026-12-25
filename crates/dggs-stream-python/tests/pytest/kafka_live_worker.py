"""
One worker of examples/streaming in a process of its own, for test_kafka_live.py to run, kill
and restart. Its argument is a JSON object: the worker's kind and settings, and optionally
`kill`, a step before which the process kills itself, on its `nth` time there.
"""

import json
import os
import signal
import sys
from pathlib import Path

spec = json.loads(sys.argv[1])
# The in-tree package, as conftest.py does for the tests themselves.
sys.path[:0] = [spec["examples"], str(Path(__file__).resolve().parents[2] / "python")]

import confluent_kafka  # noqa: E402
import kafka_microbatch as km  # noqa: E402
import kafka_sharded as ks  # noqa: E402


def log(event, detail=None):
    with open(spec["log"], "a") as f:
        f.write(json.dumps([event, detail]) + "\n")


class Consumer(confluent_kafka.Consumer):
    def __init__(self, config):
        # The broker's shortest session: a killed worker's partitions move on after 6 s, not 45.
        super().__init__({**config, "session.timeout.ms": 6000, "heartbeat.interval.ms": 500})

    def assign(self, partitions):
        super().assign(partitions)
        log("assigned", sorted(p.partition for p in partitions))

    def commit(self, *args, **kwargs):
        return super().commit(*args, **kwargs)


class Producer(confluent_kafka.Producer):
    def commit_transaction(self, *args):
        return super().commit_transaction(*args)


STEPS = {
    # The batch is stored, or its transaction is open: Kafka does not know of it yet.
    "consumer commit": (Consumer, "commit"),
    "transaction commit": (Producer, "commit_transaction"),
    # Kafka's transaction is committed, and the worker's own copy of it is not saved.
    "checkpoint": (ks.PartitionCheckpoint, "save"),
    # In the store's transaction, after the batch's partial rows.
    "window close": (km.CellStore, "_close_windows"),
}


def kill_before(step, nth):
    cls, name = STEPS[step]
    real, calls = getattr(cls, name), [0]

    def wrapped(self, *args, **kwargs):
        calls[0] += 1
        if calls[0] == nth:
            if step == "transaction commit":
                self.flush()  # every record of the open transaction is in the log
            log("killed", step)
            os.kill(os.getpid(), signal.SIGKILL)
        return real(self, *args, **kwargs)

    setattr(cls, name, wrapped)


def main():
    confluent_kafka.Consumer, confluent_kafka.Producer = Consumer, Producer
    if spec.get("kill"):
        kill_before(spec["kill"], spec["nth"])
    bootstrap, group, workdir = spec["bootstrap"], spec["group"], spec["dir"]
    run = {"batch_size": spec["batch"], "timeout": 0.2}
    if spec["kind"] == "microbatch":
        with km.CellStore(f"{workdir}/cells.sqlite", km.WindowConfig(topic=group)) as store:
            km.run(km.kafka_consumer(bootstrap, store, group), store, **run)
        return
    config = ks.ShardedConfig(**spec["config"])
    if spec["kind"] == "ingest":
        ks.run_ingest_kafka(
            bootstrap, config, group=f"{group}-ingest",
            transactional_id=f"{group}-{spec['name']}",
            checkpoint_db=f"{workdir}/{spec['name']}.sqlite", **run,
        )
    else:
        ks.run_merge_kafka(bootstrap, config, f"{workdir}/shards", group=f"{group}-merge", **run)


if __name__ == "__main__":
    main()
