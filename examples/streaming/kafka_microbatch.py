"""
Micro-batch Kafka consumer: per-window DGGS cell statistics with exactly-once results.

Each batch of Kafka records is split by tumbling event-time window and aggregated with
`points_to_cells(partial=True)`. The partial rows, the consumer's next offsets and the
watermark are written in one database transaction, so a crash at any point either keeps a
whole batch or none of it. On restart the consumer seeks to the stored offsets: records it
sees again are skipped, so replays never count twice. When the watermark passes a window's
end, its partial rows are merged with `merge_partials` into final rows keyed by window,
resolution and cell.

SQLite stands in for the sink here; any store with transactions works the same way (put
the offsets in the same transaction as the results). Kafka's own committed offsets are
then only for lag monitoring.

Records are JSON objects such as `{"ts": 1767225600000, "lon": 2.35, "lat": 48.86,
"speed": 4.2, "acc": 25.0}`: event time in milliseconds, a position, a value and an
optional GPS accuracy radius in metres.

    python kafka_microbatch.py --bootstrap localhost:9092 --topic pings --db cells.sqlite

needs `pip install confluent-kafka`; the `CellStore` logic itself needs only pyarrow.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
from dataclasses import dataclass
from typing import Any, Iterable, Optional, Sequence

import pyarrow as pa

import dggs_stream

_U64 = 1 << 64
_I64_MAX = (1 << 63) - 1


@dataclass(frozen=True)
class Message:
    """The parts of a Kafka record the store needs."""

    partition: int
    offset: int
    value: bytes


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

    @property
    def stats(self) -> list:
        quantiles = [q.strip() for q in self.quantiles.split(",") if q.strip()]
        return ["count", "sum", "mean", "stddev", "min", "max", *quantiles]


def _signed(cell: int) -> int:
    """A 64-bit cell id as SQLite's signed INTEGER (merge_partials reads both)."""
    return cell - _U64 if cell > _I64_MAX else cell


class CellStore:
    """Windowed cell statistics in SQLite, updated one transaction per batch."""

    def __init__(self, path: str, config: Optional[WindowConfig] = None):
        self.config = config = config or WindowConfig()
        self.db = sqlite3.connect(path)
        stats = ", ".join(f'"{s}" REAL' for s in config.stats)
        with self.db:
            self.db.executescript(
                f"""
                CREATE TABLE IF NOT EXISTS offsets (
                    topic TEXT, partition INTEGER, next_offset INTEGER,
                    PRIMARY KEY (topic, partition));
                CREATE TABLE IF NOT EXISTS progress (key TEXT PRIMARY KEY, value INTEGER);
                CREATE TABLE IF NOT EXISTS partials (
                    window_start INTEGER, resolution INTEGER, cell INTEGER, state BLOB);
                CREATE INDEX IF NOT EXISTS partials_window ON partials (window_start);
                CREATE TABLE IF NOT EXISTS cells (
                    window_start INTEGER, resolution INTEGER, cell INTEGER, {stats},
                    PRIMARY KEY (window_start, resolution, cell));
                """
            )

    # -- state kept with the results ------------------------------------------------------

    def next_offset(self, partition: int) -> Optional[int]:
        row = self.db.execute(
            "SELECT next_offset FROM offsets WHERE topic = ? AND partition = ?",
            (self.config.topic, partition),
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
        """Event time (ms) below which every window is closed."""
        return self._progress("watermark", -(1 << 62))

    @property
    def late_records(self) -> int:
        """Records dropped because their window had already closed."""
        return self._progress("late_records", 0)

    # -- processing -----------------------------------------------------------------------

    def process(self, messages: Iterable[Message]) -> None:
        """Add one batch of records, atomically. Records already stored are skipped."""
        cfg = self.config
        with self.db:  # one transaction: commits on success, rolls back on any error
            watermark = self.watermark
            seen = {}
            windows: dict = {}
            late = 0
            max_ts = None
            stored_offsets: dict = {}
            for m in messages:
                if m.partition not in stored_offsets:
                    stored_offsets[m.partition] = self.next_offset(m.partition)
                stored = stored_offsets[m.partition]
                if stored is not None and m.offset < stored:
                    continue  # a replay of a record this store already has
                seen[m.partition] = max(seen.get(m.partition, -1), m.offset)
                rec = json.loads(m.value)
                ts = int(rec["ts"])
                max_ts = ts if max_ts is None else max(max_ts, ts)
                start = ts - ts % cfg.window_ms
                if start + cfg.window_ms <= watermark:
                    late += 1
                    continue
                windows.setdefault(start, []).append(rec)

            for start, records in windows.items():
                self._add_partials(start, records)
            for partition, offset in seen.items():
                self.db.execute(
                    "INSERT INTO offsets VALUES (?, ?, ?) ON CONFLICT(topic, partition) "
                    "DO UPDATE SET next_offset = excluded.next_offset",
                    (cfg.topic, partition, offset + 1),
                )
            if late:
                self._set_progress("late_records", self.late_records + late)
            if max_ts is not None and max_ts - cfg.allowed_lateness_ms > watermark:
                self._set_progress("watermark", max_ts - cfg.allowed_lateness_ms)
            self._close_windows(self.watermark)

    def flush(self) -> None:
        """Close every open window, e.g. at the end of a bounded replay."""
        with self.db:
            self._set_progress("watermark", 1 << 62)
            self._close_windows(1 << 62)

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
        rows = self.db.execute(sql + " ORDER BY window_start, resolution, cell", args).fetchall()
        names = ["window_start", "resolution", f"{cfg.grid}_index", *cfg.stats]
        cols = list(zip(*rows)) if rows else [[] for _ in names]
        types = [pa.int64(), pa.uint8(), pa.uint64()] + [pa.float64()] * len(cfg.stats)
        cols[2] = [c % _U64 for c in cols[2]]
        return pa.table([pa.array(c, t) for c, t in zip(cols, types)], names=names)


def run(consumer: Any, store: CellStore, batch_size: int = 10_000, timeout: float = 1.0,
        max_idle_polls: Optional[int] = None) -> None:
    """
    Poll `consumer` (a confluent_kafka.Consumer, or anything with the same `consume`) and
    feed each batch to `store`. Stops after `max_idle_polls` empty polls in a row, if set.
    """
    idle = 0
    while max_idle_polls is None or idle < max_idle_polls:
        records = consumer.consume(batch_size, timeout)
        batch = [
            Message(r.partition(), r.offset(), r.value())
            for r in records
            if r.error() is None
        ]
        if not batch:
            idle += 1
            continue
        idle = 0
        store.process(batch)
        # Only for lag monitoring: the store's own offsets decide where a restart resumes.
        consumer.commit(asynchronous=True)


def kafka_consumer(bootstrap: str, store: CellStore, group: str = "dggs-cells") -> Any:
    """A confluent_kafka consumer that resumes each partition at the store's offset."""
    from confluent_kafka import OFFSET_BEGINNING, Consumer  # type: ignore

    consumer = Consumer(
        {"bootstrap.servers": bootstrap, "group.id": group, "enable.auto.commit": False}
    )

    def on_assign(c: Any, partitions: list) -> None:
        for p in partitions:
            stored = store.next_offset(p.partition)
            p.offset = OFFSET_BEGINNING if stored is None else stored
        c.assign(partitions)

    consumer.subscribe([store.config.topic], on_assign=on_assign)
    return consumer


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="pings")
    parser.add_argument("--db", default="cells.sqlite")
    parser.add_argument("--window-seconds", type=int, default=60)
    args = parser.parse_args()
    config = WindowConfig(window_ms=args.window_seconds * 1000, topic=args.topic)
    store = CellStore(args.db, config)
    run(kafka_consumer(args.bootstrap, store), store)


if __name__ == "__main__":
    main()
