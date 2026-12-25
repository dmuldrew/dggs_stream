"""
Micro-batch Kafka consumer: per-window DGGS cell statistics with exactly-once results.

Each batch of Kafka records is split by tumbling event-time window and aggregated with
`points_to_cells(partial=True)`. The partial rows, the consumer's next offsets, each
partition's watermark and any quarantined records are written in one database
transaction, so a crash at any point either keeps a whole batch or none of it. On restart the consumer seeks to the stored offsets: records it
sees again are skipped, so replays never count twice. When every partition's watermark
has passed a window's end, its partial rows are merged with `merge_partials` into final rows keyed by window,
resolution and cell.

SQLite stands in for the sink here; any store with transactions works the same way (put
the offsets in the same transaction as the results). Kafka's own committed offsets are
then only for lag monitoring.

Records are JSON objects such as `{"ts": 1767225600000, "lon": 2.35, "lat": 48.86,
"speed": 4.2, "acc": 25.0}`: event time in milliseconds, a position, a value and an
optional GPS accuracy radius in meters.

    python kafka_microbatch.py --bootstrap localhost:9092 --topic pings --db cells.sqlite

needs `pip install confluent-kafka`; the `CellStore` logic itself needs only pyarrow.
"""

from __future__ import annotations

import argparse
import json
import math
import sqlite3
import time
from dataclasses import dataclass
from typing import Any, Callable, Iterable, Optional, Sequence

import pyarrow as pa

import dggs_stream

_U64 = 1 << 64
_I64_MAX = (1 << 63) - 1


@dataclass(frozen=True)
class Message:
    """The parts of a Kafka record the store needs."""

    partition: int
    offset: int
    value: Optional[bytes]


@dataclass(frozen=True)
class WindowConfig:
    window_ms: int = 60_000
    allowed_lateness_ms: int = 10_000
    resolutions: Sequence[int] = (7, 9)
    value: str = "speed"
    accuracy: Optional[str] = "acc"
    quantiles: str = "p50,p90"
    grid: str = "h3"
    topic: str = "pings"
    # A partition its consumer has polled this long without a record holds no window open.
    # None: every partition does, however quiet. Can be changed between runs.
    idle_timeout_ms: Optional[int] = None

    def __post_init__(self) -> None:
        if isinstance(self.window_ms, bool) or self.window_ms <= 0:
            raise ValueError(f"window_ms must be a positive integer, got {self.window_ms!r}")
        if isinstance(self.allowed_lateness_ms, bool) or self.allowed_lateness_ms < 0:
            raise ValueError(
                f"allowed_lateness_ms must be non-negative, got {self.allowed_lateness_ms!r}"
            )
        idle = self.idle_timeout_ms
        if idle is not None and (isinstance(idle, bool) or idle <= 0):
            raise ValueError(f"idle_timeout_ms must be a positive integer, got {idle!r}")

    @property
    def stats(self) -> list:
        quantiles = [q.strip() for q in self.quantiles.split(",") if q.strip()]
        return ["count", "sum", "mean", "stddev", "min", "max", *quantiles]


def _signed(cell: int) -> int:
    """A 64-bit cell id as SQLite's signed INTEGER (merge_partials reads both)."""
    return cell - _U64 if cell > _I64_MAX else cell


_MIN = -(1 << 62)
_MAX = 1 << 62


def _number(x: Any) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)


def _parse(value: Optional[bytes], config: WindowConfig) -> "tuple[Optional[dict], str]":
    """A record as a dict, or None and why it cannot be used."""
    if value is None:
        return None, "tombstone"
    try:
        rec = json.loads(value)
    except (ValueError, UnicodeDecodeError):
        return None, "invalid JSON"
    if not isinstance(rec, dict):
        return None, "not a JSON object"
    ts = rec.get("ts")
    if not isinstance(ts, int) or isinstance(ts, bool) or not (-(1 << 63) <= ts <= _I64_MAX):
        return None, "ts is not an integer (epoch milliseconds)"
    if not (_number(rec.get("lon")) and _number(rec.get("lat"))):
        return None, "lon or lat is not a number"
    for name in (config.value, config.accuracy):
        if name and rec.get(name) is not None and not _number(rec[name]):
            return None, f"{name} is not a number"
    return rec, ""


class CellStore:
    """
    Windowed cell statistics of one topic in SQLite, updated one transaction per batch.

    Each partition has its own watermark (its latest event time minus the allowed
    lateness), and a record is late only against its own partition's watermark. Kafka
    keeps each partition's order, so which records are late does not depend on how polls
    split or interleave the partitions. Windows close when the lowest partition watermark
    passes them; an idle partition therefore holds windows open, as in Flink without an
    idleness timeout, unless `idle_timeout_ms` is set: `expire_idle`, which `run` calls after
    every poll, then leaves out a partition whose consumer has polled it that long without a
    record. It counts again from its next record, which is late if its window has closed.
    Only the consumer that owns a partition can call it idle, and it has to keep doing so: a
    partition between two owners during a rebalance holds windows open again, and so does one
    whose consumer died, once the last word on it is `idle_timeout_ms` old. Its unread records
    are then not late, and its next owner reads them from the stored offset; only what
    arrives in an idle partition within that time of its consumer's death can be late.
    Consumers of one group must therefore share one store. Choose a timeout longer than a
    partition can go unread while others are, on a backlog say. Register partitions with
    `add_partitions` before reading them: a partition first seen after windows closed has its
    records in those windows counted as late.

    Records that cannot be used (tombstones, invalid JSON, missing or non-numeric fields)
    go to the `quarantine` table with their offsets, in the same transaction, so they
    neither block the partition nor vanish.
    """

    def __init__(
        self,
        path: str,
        config: Optional[WindowConfig] = None,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
    ):
        self.config = config = config or WindowConfig()
        self._clock = clock
        # Dates `idle_at` in the store, which other processes and later runs read.
        self._wall_clock = wall_clock
        # When each partition this process owns was assigned or last had a record.
        self._active: "dict[int, float]" = {}
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode=WAL;")
        self.db.execute("PRAGMA busy_timeout=5000;")
        stats = ", ".join(f'"{s}" REAL' for s in config.stats)
        with self.db:
            self.db.executescript(
                f"""
                CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
                CREATE TABLE IF NOT EXISTS offsets (
                    partition INTEGER PRIMARY KEY, next_offset INTEGER, watermark INTEGER,
                    retired INTEGER NOT NULL DEFAULT 0, idle_at REAL);
                CREATE TABLE IF NOT EXISTS progress (key TEXT PRIMARY KEY, value INTEGER);
                CREATE TABLE IF NOT EXISTS quarantine (
                    partition INTEGER, offset INTEGER, payload BLOB, reason TEXT,
                    PRIMARY KEY (partition, offset));
                CREATE TABLE IF NOT EXISTS partials (
                    window_start INTEGER, resolution INTEGER, cell INTEGER, state BLOB);
                CREATE INDEX IF NOT EXISTS partials_window ON partials (window_start);
                CREATE TABLE IF NOT EXISTS cells (
                    window_start INTEGER, resolution INTEGER, cell INTEGER, {stats},
                    PRIMARY KEY (window_start, resolution, cell));
                """
            )
            cols = {r[1] for r in self.db.execute("PRAGMA table_info(offsets)").fetchall()}
            if "retired" not in cols:
                # Older stores have an `active` column that also marked revoked partitions.
                self.db.execute("ALTER TABLE offsets ADD COLUMN retired INTEGER NOT NULL DEFAULT 0")
            if "idle_at" not in cols:
                self.db.execute("ALTER TABLE offsets ADD COLUMN idle_at REAL")
            # A store belongs to one topic and one window definition: offsets, windows and
            # partial states mean nothing under another.
            settings = json.dumps(
                {
                    "topic": config.topic,
                    "window_ms": config.window_ms,
                    "allowed_lateness_ms": config.allowed_lateness_ms,
                    "resolutions": list(config.resolutions),
                    "value": config.value,
                    "accuracy": config.accuracy,
                    "quantiles": config.quantiles,
                    "grid": config.grid,
                },
                sort_keys=True,
            )
            row = self.db.execute("SELECT value FROM meta WHERE key = 'config'").fetchone()
            if row is None:
                self.db.execute("INSERT INTO meta VALUES ('config', ?)", (settings,))
            elif row[0] != settings:
                raise ValueError(
                    f"{path} holds results of another stream or window configuration: "
                    f"{row[0]}; use a new database for {settings}"
                )

    def close(self) -> None:
        self.db.close()

    def __enter__(self) -> "CellStore":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    # -- state kept with the results ------------------------------------------------------

    def add_partitions(self, partitions: Iterable[int]) -> None:
        """
        Register partitions before reading them, so that windows wait for their records
        (`kafka_consumer` does this on assignment). Known partitions keep their state, so one
        that `remove_partitions` retired stays retired.
        """
        parts = list(partitions)
        with self.db:
            self.db.executemany(
                "INSERT INTO offsets (partition, watermark) VALUES (?, ?) "
                "ON CONFLICT(partition) DO UPDATE SET idle_at = NULL",
                ((p, _MIN) for p in parts),
            )
        self._active.update(dict.fromkeys(parts, self._clock()))

    def release_partitions(self, partitions: Iterable[int]) -> None:
        """Another consumer takes these partitions over. Until it has, they hold windows open."""
        parts = list(partitions)
        for p in parts:
            self._active.pop(p, None)
        with self.db:
            self.db.executemany(
                "UPDATE offsets SET idle_at = NULL WHERE partition = ?", ((p,) for p in parts)
            )

    def expire_idle(self) -> None:
        """
        With `idle_timeout_ms`, stop waiting for the partitions of this process that had no
        record for that long, and close the windows only they held open. With every partition
        idle the watermark stays where it is.
        """
        if self.config.idle_timeout_ms is None:
            return
        timeout = self.config.idle_timeout_ms / 1000
        cutoff = self._clock() - timeout
        idle = [p for p, at in self._active.items() if at <= cutoff]
        if not idle:
            return
        now = self._wall_clock()
        with self.db:
            # Said again well before it lapses, but not after every poll.
            changed = self.db.executemany(
                "UPDATE offsets SET idle_at = ? WHERE partition = ? "
                "AND (idle_at IS NULL OR idle_at NOT BETWEEN ? AND ?)",
                ((now, p, now - timeout / 4, now) for p in idle),
            ).rowcount
            if changed > 0:
                self._close_windows(self.watermark)

    def remove_partitions(self, partitions: Iterable[int]) -> None:
        """
        Stop waiting for partitions that will get no more records, and close the windows only
        they held open. This outlasts restarts and rebalances, until a record of the partition
        arrives. Offsets are kept, and records that arrive in a closed window are late. This is an operator's decision: do not call it when a
        rebalance revokes a partition, which may still hold unread, on-time records.
        """
        parts = list(partitions)
        if not parts:
            return
        with self.db:
            self.db.executemany(
                "UPDATE offsets SET retired = 1 WHERE partition = ?",
                ((p,) for p in parts),
            )
            remaining = self.db.execute(
                "SELECT COUNT(*) FROM offsets WHERE retired = 0"
            ).fetchone()[0]
            if remaining > 0:
                self._close_windows(self.watermark)

    def next_offset(self, partition: int) -> Optional[int]:
        row = self.db.execute(
            "SELECT next_offset FROM offsets WHERE partition = ?", (partition,)
        ).fetchone()
        return None if row is None else row[0]

    def _progress(self, key: str, default: int) -> int:
        row = self.db.execute("SELECT value FROM progress WHERE key = ?", (key,)).fetchone()
        return default if row is None else row[0]

    def _set_progress(self, key: str, value: int) -> None:
        self.db.execute(
            "INSERT INTO progress VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = ?",
            (key, value, value),
        )

    @property
    def watermark(self) -> int:
        """
        The lowest watermark (ms) of the partitions neither retired nor idle: windows ending
        at or before it close.
        """
        now = self._wall_clock()
        # Without a timeout no partition is idle: the range is empty.
        since = now - self.config.idle_timeout_ms / 1000 if self.config.idle_timeout_ms else now + 1
        row = self.db.execute(
            "SELECT MIN(watermark) FROM offsets WHERE retired = 0 "
            "AND (idle_at IS NULL OR idle_at NOT BETWEEN ? AND ?)",
            (since, now),
        ).fetchone()
        return _MIN if row[0] is None else row[0]

    @property
    def late_records(self) -> int:
        """Records dropped because their window had passed their partition's watermark."""
        return self._progress("late_records", 0)

    @property
    def quarantined(self) -> int:
        """Records that could not be used, kept in the `quarantine` table."""
        return self.db.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0]

    # -- processing -----------------------------------------------------------------------

    def process(self, messages: Iterable[Message]) -> None:
        """Add one batch of records, atomically. Records already stored are skipped."""
        cfg = self.config
        with self.db:  # one transaction: commits on success, rolls back on any error
            closed = self._progress("closed", _MIN)
            partitions: dict = {}  # partition -> [next offset, watermark]
            windows: dict = {}
            late = 0
            for m in messages:
                if m.partition not in partitions:
                    row = self.db.execute(
                        "SELECT next_offset, watermark FROM offsets WHERE partition = ?",
                        (m.partition,),
                    ).fetchone()
                    partitions[m.partition] = list(row) if row else [None, _MIN]
                state = partitions[m.partition]
                if state[0] is not None and m.offset < state[0]:
                    continue  # a replay of a record this store already has
                state[0] = m.offset + 1
                rec, reason = _parse(m.value, cfg)
                if rec is None:
                    self.db.execute(
                        "INSERT OR REPLACE INTO quarantine VALUES (?, ?, ?, ?)",
                        (m.partition, m.offset, m.value, reason),
                    )
                    continue
                ts = rec["ts"]
                start = ts - ts % cfg.window_ms
                end = start + cfg.window_ms
                # In record order, so the decision depends only on the partition's order.
                if end <= state[1] or end <= closed:
                    late += 1
                else:
                    windows.setdefault(start, []).append(rec)
                state[1] = max(state[1], ts - cfg.allowed_lateness_ms)

            for start, records in windows.items():
                self._add_partials(start, records)
            self.db.executemany(
                "INSERT INTO offsets (partition, next_offset, watermark) VALUES (?, ?, ?) ON CONFLICT(partition) DO UPDATE SET "
                "next_offset = excluded.next_offset, watermark = excluded.watermark, retired = 0, "
                "idle_at = NULL",
                ((p, offset, mark) for p, (offset, mark) in partitions.items()),
            )
            if late:
                self._set_progress("late_records", self.late_records + late)
            self._close_windows(self.watermark)
        self._active.update(dict.fromkeys(partitions, self._clock()))

    def flush(self) -> None:
        """Close every open window, e.g. at the end of a bounded replay."""
        with self.db:
            row = self.db.execute("SELECT MAX(window_start) FROM partials").fetchone()
            if row[0] is not None:
                self._close_windows(row[0] + self.config.window_ms)

    def _add_partials(self, start: int, records: list) -> None:
        cfg = self.config
        columns = {
            "lon": pa.array([r["lon"] for r in records], pa.float64()),
            "lat": pa.array([r["lat"] for r in records], pa.float64()),
            cfg.value: pa.array([r.get(cfg.value) for r in records], pa.float64()),
        }
        if cfg.accuracy:
            columns[cfg.accuracy] = pa.array([r.get(cfg.accuracy) for r in records], pa.float64())
        partial = dggs_stream.points_to_cells(
            pa.table(columns),
            list(cfg.resolutions),
            value=cfg.value,
            accuracy=cfg.accuracy,
            quantiles=cfg.quantiles,
            grid=cfg.grid,
            columns=["resolution", f"{cfg.grid}_index"],
            partial=True,
        )
        self.db.executemany(
            "INSERT INTO partials VALUES (?, ?, ?, ?)",
            (
                (start, res, _signed(cell), state)
                for res, cell, state in zip(
                    partial.column("resolution").to_pylist(),
                    partial.column(f"{cfg.grid}_index").to_pylist(),
                    partial.column(dggs_stream.PARTIAL_STATE_COLUMN).to_pylist(),
                )
            ),
        )

    def _close_windows(self, watermark: int) -> None:
        cfg = self.config
        if watermark > self._progress("closed", _MIN):
            self._set_progress("closed", watermark)
        index = f"{cfg.grid}_index"
        starts = [
            row[0]
            for row in self.db.execute(
                "SELECT DISTINCT window_start FROM partials WHERE window_start + ? <= ?",
                (cfg.window_ms, watermark),
            )
        ]
        for start in starts:
            rows = self.db.execute(
                "SELECT resolution, cell, state FROM partials WHERE window_start = ?", (start,)
            ).fetchall()
            res, cells, states = zip(*rows)
            merged = dggs_stream.merge_partials(
                pa.table(
                    {
                        "resolution": pa.array(res, pa.uint8()),
                        index: pa.array(cells, pa.int64()),
                        dggs_stream.PARTIAL_STATE_COLUMN: pa.array(states, pa.binary()),
                    }
                ),
                quantiles=cfg.quantiles,
                grid=cfg.grid,
                columns=["resolution", index, *cfg.stats],
            )
            values = [merged.column(c).to_pylist() for c in ["resolution", index, *cfg.stats]]
            marks = ", ".join("?" * (3 + len(cfg.stats)))
            # INSERT OR REPLACE: closing a window twice (it cannot here) would still be safe.
            self.db.executemany(
                f"INSERT OR REPLACE INTO cells VALUES ({marks})",
                ((start, r, _signed(c), *rest) for r, c, *rest in zip(*values)),
            )
            self.db.execute("DELETE FROM partials WHERE window_start = ?", (start,))

    # -- reading results ------------------------------------------------------------------

    def cells(self, window_start: Optional[int] = None) -> pa.Table:
        """Final rows, of one window or all, as a table with unsigned cell ids."""
        cfg = self.config
        sql = "SELECT * FROM cells"
        args: tuple = ()
        if window_start is not None:
            sql += " WHERE window_start = ?"
            args = (window_start,)
        rows = self.db.execute(
            sql + " ORDER BY window_start, resolution, (cell < 0), cell", args
        ).fetchall()
        names = ["window_start", "resolution", f"{cfg.grid}_index", *cfg.stats]
        cols = list(zip(*rows)) if rows else [[] for _ in names]
        types = [pa.int64(), pa.uint8(), pa.uint64()] + [pa.float64()] * len(cfg.stats)
        cols[2] = [c % _U64 for c in cols[2]]
        return pa.table([pa.array(c, t) for c, t in zip(cols, types)], names=names)


def run(consumer: Any, store: CellStore, batch_size: int = 10_000, timeout: float = 1.0,
        max_idle_polls: Optional[int] = None) -> None:
    """
    Poll `consumer` (a confluent_kafka.Consumer, or anything with the same `consume`) and
    feed each batch to `store`. Stops after `max_idle_polls` empty polls in a row, if set,
    and raises on a consumer error, committing nothing of that poll.
    """
    idle = 0
    while max_idle_polls is None or idle < max_idle_polls:
        records = consumer.consume(batch_size, timeout)
        for r in records:
            if r.error() is not None:
                # Includes an out-of-range stored offset (auto.offset.reset=error): stop
                # rather than skip records, and let the operator choose how to resume.
                raise RuntimeError(f"Kafka error: {r.error()}")
        batch = [Message(r.partition(), r.offset(), r.value()) for r in records]
        if not batch:
            store.expire_idle()
            idle += 1
            continue
        idle = 0
        store.process(batch)
        store.expire_idle()
        # Only for lag monitoring: the store's own offsets decide where a restart resumes.
        consumer.commit(asynchronous=True)


def kafka_consumer(bootstrap: str, store: CellStore, group: str = "dggs-cells") -> Any:
    """
    A confluent_kafka consumer that resumes each partition at the store's offset.

    `auto.offset.reset` is `error`: if retention has deleted records past a stored offset,
    `run` stops with the error instead of jumping to the end of the partition (librdkafka's
    default), which would also skip records Kafka still holds. To resume, decide how to
    account for the gap, then set that partition's `next_offset` in the store to the first
    retained offset.

    `run` stores each batch before it polls again, so a revoked partition only has to leave
    the idleness clock; it holds windows open until its next owner has read on.
    """
    from confluent_kafka import OFFSET_BEGINNING, Consumer  # type: ignore

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group,
            "enable.auto.commit": False,
            "auto.offset.reset": "error",
        }
    )

    def on_assign(c: Any, partitions: list) -> None:
        store.add_partitions(p.partition for p in partitions)
        for p in partitions:
            stored = store.next_offset(p.partition)
            p.offset = OFFSET_BEGINNING if stored is None else stored
        c.assign(partitions)

    def on_revoke(_: Any, partitions: list) -> None:
        store.release_partitions(p.partition for p in partitions)

    consumer.subscribe([store.config.topic], on_assign=on_assign, on_revoke=on_revoke)
    return consumer


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="pings")
    parser.add_argument("--db", default="cells.sqlite")
    parser.add_argument("--window-seconds", type=int, default=60)
    parser.add_argument(
        "--idle-timeout",
        type=float,
        help="seconds without a record after which a partition holds no window open",
    )
    args = parser.parse_args()
    config = WindowConfig(
        window_ms=args.window_seconds * 1000,
        topic=args.topic,
        idle_timeout_ms=None if args.idle_timeout is None else int(args.idle_timeout * 1000),
    )
    with CellStore(args.db, config) as store:
        consumer = kafka_consumer(args.bootstrap, store)
        try:
            run(consumer, store)
        finally:
            consumer.close()


if __name__ == "__main__":
    main()
