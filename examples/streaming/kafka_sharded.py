"""
Sharded two-tier Kafka workers: partitioned ingest + lock-free merge shards.

`kafka_microbatch.py` writes one topic's partitions into one SQLite store. To scale
across machines and CPU cores without Flink, split the work into two Kafka consumer
groups linked by an intermediate partials topic (`pings.partials`, with `merge_shards`
partitions):

1. **Tier 1 (`IngestWorker`)**: a consumer group over `pings` (`K` source partitions).
   Each worker process parses its assigned partitions in Arrow batches, aggregates each
   window with `points_to_cells(partial=True)` using native Rayon threads, splits each
   partial table by `(window_start, merge_shard(cell, S))` (SplitMix64 finalizer), packs
   each shard slice into numbered Arrow IPC frames (`PartialEnvelope`), and sends them to
   partition `merge_shard` of `pings.partials` followed by a per-source-partition
   `WatermarkEnvelope`. Transactional Kafka writes (`send_offsets_to_transaction`) bind
   source offsets and emitted envelopes atomically.
2. **Tier 2 (`MergeShardStore`)**: a second consumer group over `pings.partials` (`S`
   merge shards). Each merge shard owns an independent SQLite database (no cross-shard
   locks). Because Kafka preserves order per `(source_partition, merge_shard)`, a
   `WatermarkEnvelope` only arrives on shard `s` after all `PartialEnvelope`s up to that
   offset on shard `s`. Once the lowest active source partition watermark passes a
   window's end, the shard merges complete groups of cells from its staged Arrow IPC blobs.

Core worker and store logic require only `pyarrow` and `dggs_stream`; `confluent-kafka`
is imported only by the live Kafka runners (`run_ingest_kafka`, `run_merge_kafka`).

    python examples/streaming/kafka_sharded.py demo --points 200000 --workers 4
"""

from __future__ import annotations

import argparse
import json
import math
import multiprocessing as mp
import os
import random
import shutil
import sqlite3
import struct
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple, Union

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.ipc as ipc
import pyarrow.json as pj

import dggs_stream

_U64 = 1 << 64
_I64_MAX = (1 << 63) - 1
_MIN = -(1 << 62)

# Small windows bypass disk sorting. Large windows stream complete cell groups.
_MERGE_BYTES = 16 * 1024 * 1024
_MERGE_KEYS = 8192

_MAGIC = b"DGSP\x02"
_TAG_PARTIAL = 1
_TAG_WATERMARK = 2
_PARTIAL_STRUCT = struct.Struct("<5sbqqqqqi")
_WATERMARK_STRUCT = struct.Struct("<5sbqqq?")


@dataclass(frozen=True)
class Message:
    """One raw ping record from the source topic."""

    partition: int
    offset: int
    value: Optional[bytes]


@dataclass(frozen=True)
class PartialMessage:
    """One packed envelope read from the intermediate partials topic."""

    merge_shard: int
    offset: int
    payload: bytes


@dataclass(frozen=True)
class QuarantinedRecord:
    """A source record that could not be parsed or had invalid numeric fields."""

    partition: int
    offset: int
    payload: Optional[bytes]
    reason: str


@dataclass(frozen=True)
class PartialEnvelope:
    """
    Packed Arrow IPC partial states for one `(source_partition, window_start, shard)`.
    A slice larger than `ShardedConfig.max_record_bytes` is split into several envelopes,
    numbered by `piece`, so that each fits in one Kafka record.
    """

    source_partition: int
    offset_start: int
    offset_end: int
    window_start: int
    merge_shard: int
    ipc_bytes: bytes
    piece: int = 0


@dataclass(frozen=True)
class WatermarkEnvelope:
    """Per-source-partition watermark tick sent to every merge shard after its partials."""

    source_partition: int
    offset_end: int
    watermark: int
    flush: bool = False


@dataclass(frozen=True)
class ShardedConfig:
    window_ms: int = 60_000
    allowed_lateness_ms: int = 10_000
    resolutions: Sequence[int] = (7, 9)
    value: str = "speed"
    accuracy: Optional[str] = "acc"
    quantiles: str = "p50,p90"
    grid: str = "h3"
    topic: str = "pings"
    partials_topic: str = "pings.partials"
    # Dead-letter topic for pings that cannot be parsed (None: count and drop them).
    quarantine_topic: Optional[str] = "pings.quarantine"
    # Largest partials record to produce; below Kafka's default 1 MB `message.max.bytes`.
    max_record_bytes: int = 900_000
    source_partitions: int = 16
    merge_shards: int = 32
    idle_timeout_ms: Optional[int] = None

    def __post_init__(self) -> None:
        for name, val, minimum in (
            ("window_ms", self.window_ms, 1),
            ("allowed_lateness_ms", self.allowed_lateness_ms, 0),
            ("source_partitions", self.source_partitions, 1),
            ("merge_shards", self.merge_shards, 1),
            ("max_record_bytes", self.max_record_bytes, 1024),
        ):
            if isinstance(val, bool) or not isinstance(val, int) or val < minimum:
                raise ValueError(f"{name} must be an integer >= {minimum}, got {val!r}")
        if self.idle_timeout_ms is not None and (
            isinstance(self.idle_timeout_ms, bool)
            or not isinstance(self.idle_timeout_ms, int)
            or self.idle_timeout_ms < 0
        ):
            raise ValueError(
                f"idle_timeout_ms must be a non-negative integer, got {self.idle_timeout_ms!r}"
            )

    @property
    def stats(self) -> List[str]:
        quantiles = [q.strip() for q in self.quantiles.split(",") if q.strip()]
        return ["count", "sum", "mean", "stddev", "min", "max", *quantiles]

    def settings_json(self) -> str:
        return json.dumps(
            {
                "topic": self.topic,
                "partials_topic": self.partials_topic,
                "window_ms": self.window_ms,
                "allowed_lateness_ms": self.allowed_lateness_ms,
                "resolutions": list(self.resolutions),
                "value": self.value,
                "accuracy": self.accuracy,
                "quantiles": self.quantiles,
                "grid": self.grid,
                "source_partitions": self.source_partitions,
                "merge_shards": self.merge_shards,
            },
            sort_keys=True,
        )


def _signed(cell: int) -> int:
    """A 64-bit cell id as SQLite's signed INTEGER (`merge_partials` accepts both)."""
    return cell - _U64 if cell > _I64_MAX else cell


def merge_shard(cell: int, shards: int) -> int:
    """
    Merge shard of a 64-bit cell id using the SplitMix64 finalizer.

    H3 indexes below resolution 15 end in runs of 1 bits, so `cell % shards` maps
    almost all cells to one shard. Mixing the bits first spreads cells uniformly.
    """
    if shards <= 0:
        raise ValueError(f"shards must be >= 1, got {shards!r}")
    x = cell & 0xFFFFFFFFFFFFFFFF
    x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & 0xFFFFFFFFFFFFFFFF
    x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & 0xFFFFFFFFFFFFFFFF
    return (x ^ (x >> 31)) % shards


def merge_shards_arrow(cells: pa.Array, shards: int) -> pa.Array:
    """Vectorized PyArrow equivalent of `merge_shard` over a 64-bit cell array."""
    if shards <= 0:
        raise ValueError(f"shards must be >= 1, got {shards!r}")
    x = pc.cast(cells, pa.uint64(), safe=False)
    x = pc.multiply(
        pc.bit_wise_xor(x, pc.shift_right(x, pa.scalar(30, pa.uint64()))),
        pa.scalar(0xBF58476D1CE4E5B9, pa.uint64()),
    )
    x = pc.multiply(
        pc.bit_wise_xor(x, pc.shift_right(x, pa.scalar(27, pa.uint64()))),
        pa.scalar(0x94D049BB133111EB, pa.uint64()),
    )
    x = pc.bit_wise_xor(x, pc.shift_right(x, pa.scalar(31, pa.uint64())))
    s = pa.scalar(shards, pa.uint64())
    return pc.cast(pc.subtract(x, pc.multiply(pc.divide(x, s), s)), pa.int64())


def encode_envelope(envelope: Union[PartialEnvelope, WatermarkEnvelope]) -> bytes:
    """Serialize a partial or watermark envelope into a compact binary frame."""
    if isinstance(envelope, PartialEnvelope):
        header = _PARTIAL_STRUCT.pack(
            _MAGIC,
            _TAG_PARTIAL,
            envelope.source_partition,
            envelope.offset_start,
            envelope.offset_end,
            envelope.window_start,
            envelope.merge_shard,
            envelope.piece,
        )
        return header + envelope.ipc_bytes
    if isinstance(envelope, WatermarkEnvelope):
        return _WATERMARK_STRUCT.pack(
            _MAGIC,
            _TAG_WATERMARK,
            envelope.source_partition,
            envelope.offset_end,
            envelope.watermark,
            envelope.flush,
        )
    raise TypeError(f"unsupported envelope type: {type(envelope)!r}")


def decode_envelope(data: bytes) -> Union[PartialEnvelope, WatermarkEnvelope]:
    """Deserialize a binary frame produced by `encode_envelope`."""
    if len(data) < 6 or data[:5] != _MAGIC:
        raise ValueError("invalid sharded envelope header")
    tag = data[5]
    if tag == _TAG_PARTIAL:
        if len(data) < _PARTIAL_STRUCT.size:
            raise ValueError("truncated PartialEnvelope")
        _, _, src_p, off_start, off_end, win_start, shard, piece = _PARTIAL_STRUCT.unpack_from(
            data, 0
        )
        return PartialEnvelope(
            src_p, off_start, off_end, win_start, shard, data[_PARTIAL_STRUCT.size :], piece
        )
    if tag == _TAG_WATERMARK:
        if len(data) != _WATERMARK_STRUCT.size:
            raise ValueError("invalid WatermarkEnvelope length")
        _, _, src_p, off_end, watermark, flush = _WATERMARK_STRUCT.unpack_from(data, 0)
        return WatermarkEnvelope(src_p, off_end, watermark, flush)
    raise ValueError(f"unknown envelope tag: {tag!r}")


def _number(x: Any) -> bool:
    if isinstance(x, bool) or not isinstance(x, (int, float)):
        return False
    try:
        return math.isfinite(x)
    except OverflowError:  # a JSON integer too large for a float
        return False


def _parse_record(value: Optional[bytes], config: ShardedConfig) -> Tuple[Optional[dict], str]:
    """Parse one JSON ping, returning `(dict, '')` or `(None, reason)`."""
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


def _all_finite(arr: pa.Array, allow_null: bool) -> bool:
    if not allow_null and arr.null_count > 0:
        return False
    if arr.null_count == len(arr):
        return allow_null
    finite = pc.is_finite(arr)
    if arr.null_count > 0:
        finite = pc.or_kleene(pc.is_null(arr), finite)
    return bool(pc.all(finite).as_py())


class PartitionCheckpoint:
    """Optional SQLite checkpoint storing source partition offsets and watermarks."""

    def __init__(self, path: str, config: ShardedConfig):
        self.config = config
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode=WAL;")
        self.db.execute("PRAGMA busy_timeout=5000;")
        with self.db:
            self.db.executescript(
                """
                CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
                CREATE TABLE IF NOT EXISTS checkpoints (
                    partition INTEGER PRIMARY KEY, next_offset INTEGER, watermark INTEGER);
                """
            )
            settings = config.settings_json()
            row = self.db.execute("SELECT value FROM meta WHERE key = 'config'").fetchone()
            if row is None:
                self.db.execute("INSERT INTO meta VALUES ('config', ?)", (settings,))
            elif row[0] != settings:
                raise ValueError(f"{path} belongs to another stream configuration")

    def close(self) -> None:
        self.db.close()

    def __enter__(self) -> "PartitionCheckpoint":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def load(self, partition: int) -> Tuple[Optional[int], int]:
        row = self.db.execute(
            "SELECT next_offset, watermark FROM checkpoints WHERE partition = ?", (partition,)
        ).fetchone()
        return (None, _MIN) if row is None else (row[0], row[1])

    def save(self, updates: Iterable[Tuple[int, Optional[int], int]]) -> None:
        with self.db:
            self.db.executemany(
                "INSERT INTO checkpoints VALUES (?, ?, ?) ON CONFLICT(partition) DO UPDATE SET "
                "next_offset = excluded.next_offset, watermark = excluded.watermark",
                updates,
            )


def _ipc_stream(table: pa.Table) -> bytes:
    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


def _ipc_pieces(table: pa.Table, budget: int) -> List[bytes]:
    """`table` as Arrow IPC streams of at most `budget` bytes each, halving the rows until
    each fits. An indivisible oversized state fails before the offset advances."""
    blob = _ipc_stream(table)
    if len(blob) <= budget:
        return [blob]
    if table.num_rows <= 1:
        raise ValueError(
            f"single partial requires {len(blob) + _PARTIAL_STRUCT.size} bytes, "
            f"exceeding max_record_bytes={budget + _PARTIAL_STRUCT.size}"
        )
    del blob
    half = table.num_rows // 2
    return _ipc_pieces(table.slice(0, half), budget) + _ipc_pieces(table.slice(half), budget)


@dataclass
class IngestBatchResult:
    """Outputs produced by `IngestWorker.process_batch`."""

    envelopes_by_shard: Dict[int, List[bytes]]
    quarantined: List[QuarantinedRecord]
    late_records: int
    offsets: Dict[int, Tuple[int, int]]


class IngestWorker:
    """
    Tier 1 worker: parses source-partition pings, runs `points_to_cells(partial=True)`,
    packs partials into Arrow IPC blobs keyed by `(window_start, merge_shard)`, and
    appends per-partition `WatermarkEnvelope`s to every merge shard.
    """

    def __init__(
        self,
        config: Optional[ShardedConfig] = None,
        checkpoint: Optional[PartitionCheckpoint] = None,
    ):
        self.config = config or ShardedConfig()
        self.checkpoint = checkpoint
        self._states: Dict[int, Tuple[Optional[int], int]] = {}
        fields = [("ts", pa.int64()), ("lon", pa.float64()), ("lat", pa.float64())]
        for col in (self.config.value, self.config.accuracy):
            if col and col not in {f[0] for f in fields}:
                fields.append((col, pa.float64()))
        self._json_schema = pa.schema(fields)
        self._json_opts = pj.ParseOptions(
            explicit_schema=self._json_schema, unexpected_field_behavior="ignore"
        )

    def checkpoint_state(self, partition: int) -> Tuple[Optional[int], int]:
        if partition not in self._states and self.checkpoint is not None:
            self._states[partition] = self.checkpoint.load(partition)
        return self._states.get(partition, (None, _MIN))

    def restore_state(self, partition: int, next_offset: Optional[int], watermark: int) -> None:
        self._states[partition] = (next_offset, watermark)
        if self.checkpoint is not None:
            self.checkpoint.save([(partition, next_offset, watermark)])

    def _try_arrow_parse(self, messages: List[Message]) -> Optional[pa.Table]:
        if not messages or any(
            m.value is None or b"\n" in m.value or b"\r" in m.value for m in messages
        ):
            return None
        try:
            table = pj.read_json(
                pa.py_buffer(b"\n".join(m.value for m in messages)),  # type: ignore[arg-type]
                parse_options=self._json_opts,
            )
        except (pa.ArrowInvalid, pa.ArrowTypeError, pa.ArrowNotImplementedError):
            return None
        if table.num_rows != len(messages):
            return None
        if table.column("ts").null_count > 0:
            return None
        if not (_all_finite(table.column("lon"), False) and _all_finite(table.column("lat"), False)):
            return None
        for col in (self.config.value, self.config.accuracy):
            if col and not _all_finite(table.column(col), True):
                return None
        return table

    def _emit_window_partials(
        self,
        source_partition: int,
        offset_start: int,
        offset_end: int,
        window_start: int,
        win_table: pa.Table,
        envelopes_by_shard: Dict[int, List[bytes]],
    ) -> None:
        cfg = self.config
        index_col = f"{cfg.grid}_index"
        partial = dggs_stream.points_to_cells(
            win_table,
            list(cfg.resolutions),
            value=cfg.value,
            accuracy=cfg.accuracy,
            quantiles=cfg.quantiles,
            grid=cfg.grid,
            columns=["resolution", index_col],
            partial=True,
        )
        if partial.num_rows == 0:
            return
        shards = merge_shards_arrow(partial.column(index_col), cfg.merge_shards)
        order = pc.sort_indices(shards)
        sorted_shards = shards.take(order).to_pylist()
        sorted_partial = partial.take(order)
        start_idx = 0
        n = len(sorted_shards)
        while start_idx < n:
            shard = sorted_shards[start_idx]
            end_idx = start_idx + 1
            while end_idx < n and sorted_shards[end_idx] == shard:
                end_idx += 1
            chunk = sorted_partial.slice(start_idx, end_idx - start_idx)
            budget = cfg.max_record_bytes - _PARTIAL_STRUCT.size
            for piece, blob in enumerate(_ipc_pieces(chunk, budget)):
                env = PartialEnvelope(
                    source_partition=source_partition,
                    offset_start=offset_start,
                    offset_end=offset_end,
                    window_start=window_start,
                    merge_shard=shard,
                    ipc_bytes=blob,
                    piece=piece,
                )
                envelopes_by_shard[shard].append(encode_envelope(env))
            start_idx = end_idx

    def process_batch(self, messages: Iterable[Message]) -> IngestBatchResult:
        """Aggregate one batch of source records into shard-routed binary envelopes."""
        cfg = self.config
        by_partition: Dict[int, List[Message]] = {}
        for m in messages:
            if not (0 <= m.partition < cfg.source_partitions):
                raise ValueError(
                    f"partition {m.partition} out of range [0, {cfg.source_partitions})"
                )
            by_partition.setdefault(m.partition, []).append(m)

        envelopes_by_shard: Dict[int, List[bytes]] = {s: [] for s in range(cfg.merge_shards)}
        quarantined: List[QuarantinedRecord] = []
        late_total = 0
        checkpoint_updates: List[Tuple[int, Optional[int], int]] = []
        offsets_out: Dict[int, Tuple[int, int]] = {}

        for partition, part_msgs in by_partition.items():
            next_off, wm = self.checkpoint_state(partition)
            fresh = []
            for m in part_msgs:
                if next_off is not None and m.offset < next_off:
                    continue
                next_off = m.offset + 1
                fresh.append(m)
            if not fresh:
                continue

            offset_start = fresh[0].offset
            offset_end = next_off  # exclusive upper bound
            assert offset_end is not None

            parsed = self._try_arrow_parse(fresh)
            if parsed is not None:
                ts_vals = parsed.column("ts").to_pylist()
                keep_indices: List[int] = []
                win_starts: List[int] = []
                for idx, ts in enumerate(ts_vals):
                    start = ts - (ts % cfg.window_ms)
                    if start + cfg.window_ms <= wm:
                        late_total += 1
                    else:
                        keep_indices.append(idx)
                        win_starts.append(start)
                    wm = max(wm, ts - cfg.allowed_lateness_ms)
                if keep_indices:
                    kept = parsed.take(keep_indices).drop(["ts"])
                    win_arr = pa.array(win_starts, pa.int64())
                    order = pc.sort_indices(win_arr)
                    sorted_wins = win_arr.take(order).to_pylist()
                    sorted_tbl = kept.take(order)
                    i = 0
                    n = len(sorted_wins)
                    while i < n:
                        w = sorted_wins[i]
                        j = i + 1
                        while j < n and sorted_wins[j] == w:
                            j += 1
                        self._emit_window_partials(
                            partition,
                            offset_start,
                            offset_end,
                            w,
                            sorted_tbl.slice(i, j - i),
                            envelopes_by_shard,
                        )
                        i = j
            else:
                windows: Dict[int, List[dict]] = {}
                for m in fresh:
                    rec, reason = _parse_record(m.value, cfg)
                    if rec is None:
                        quarantined.append(QuarantinedRecord(partition, m.offset, m.value, reason))
                        continue
                    ts = rec["ts"]
                    start = ts - (ts % cfg.window_ms)
                    if start + cfg.window_ms <= wm:
                        late_total += 1
                    else:
                        windows.setdefault(start, []).append(rec)
                    wm = max(wm, ts - cfg.allowed_lateness_ms)
                for w, recs in sorted(windows.items()):
                    cols = {
                        "lon": pa.array([r["lon"] for r in recs], pa.float64()),
                        "lat": pa.array([r["lat"] for r in recs], pa.float64()),
                        cfg.value: pa.array([r.get(cfg.value) for r in recs], pa.float64()),
                    }
                    if cfg.accuracy:
                        cols[cfg.accuracy] = pa.array(
                            [r.get(cfg.accuracy) for r in recs], pa.float64()
                        )
                    self._emit_window_partials(
                        partition,
                        offset_start,
                        offset_end,
                        w,
                        pa.table(cols),
                        envelopes_by_shard,
                    )

            # Emit WatermarkEnvelope after every PartialEnvelope from this batch so each
            # shard sees partials before the watermark that could close their window.
            wm_bytes = encode_envelope(WatermarkEnvelope(partition, offset_end, wm, flush=False))
            for shard in range(cfg.merge_shards):
                envelopes_by_shard[shard].append(wm_bytes)

            offsets_out[partition] = (offset_end, wm)
            checkpoint_updates.append((partition, next_off, wm))

        if checkpoint_updates and self.checkpoint is not None:
            self.checkpoint.save(checkpoint_updates)

        self._states.update(offsets_out)
        return IngestBatchResult(
            envelopes_by_shard=envelopes_by_shard,
            quarantined=quarantined,
            late_records=late_total,
            offsets=offsets_out,
        )

    def flush_envelopes(self, partitions: Optional[Iterable[int]] = None) -> Dict[int, List[bytes]]:
        """Emit flush watermarks so merge shards close all remaining windows on bounded runs."""
        cfg = self.config
        target_parts = list(range(cfg.source_partitions)) if partitions is None else list(partitions)
        envelopes: Dict[int, List[bytes]] = {s: [] for s in range(cfg.merge_shards)}
        for p in target_parts:
            next_off, wm = self.checkpoint_state(p)
            frame = encode_envelope(
                WatermarkEnvelope(p, 0 if next_off is None else next_off, wm, flush=True)
            )
            for s in range(cfg.merge_shards):
                envelopes[s].append(frame)
        return envelopes


class MergeShardStore:
    """
    Tier 2 transactional store for one merge shard.

    Each merge shard is independent (zero cross-shard coordination) and merges all
    staged Arrow IPC blobs for a window in complete cell groups
    once every active source partition's watermark passes the window end.
    """

    def __init__(self, path: str, merge_shard: int, config: Optional[ShardedConfig] = None):
        self.config = cfg = config or ShardedConfig()
        if isinstance(merge_shard, bool) or not (0 <= merge_shard < cfg.merge_shards):
            raise ValueError(f"merge_shard must be in [0, {cfg.merge_shards}), got {merge_shard!r}")
        self.merge_shard = merge_shard
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode=WAL;")
        self.db.execute("PRAGMA busy_timeout=5000;")
        stats = ", ".join(f'"{s}" REAL' for s in cfg.stats)
        with self.db:
            self.db.executescript(
                f"""
                CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
                CREATE TABLE IF NOT EXISTS merge_offsets (
                    merge_shard INTEGER PRIMARY KEY, next_offset INTEGER);
                CREATE TABLE IF NOT EXISTS source_state (
                    source_partition INTEGER PRIMARY KEY,
                    last_offset_end INTEGER,
                    watermark INTEGER NOT NULL,
                    flushed INTEGER NOT NULL DEFAULT 0,
                    updated_at_ms INTEGER);
                CREATE TABLE IF NOT EXISTS seen_batches (
                    source_partition INTEGER,
                    offset_start INTEGER,
                    offset_end INTEGER,
                    window_start INTEGER,
                    piece INTEGER,
                    PRIMARY KEY (source_partition, offset_start, offset_end, window_start, piece));
                CREATE TABLE IF NOT EXISTS staged_partials (
                    window_start INTEGER, ipc_bytes BLOB);
                CREATE INDEX IF NOT EXISTS staged_partials_window
                    ON staged_partials (window_start);
                CREATE TABLE IF NOT EXISTS progress (key TEXT PRIMARY KEY, value INTEGER);
                CREATE TABLE IF NOT EXISTS cells (
                    window_start INTEGER, resolution INTEGER, cell INTEGER, {stats},
                    PRIMARY KEY (window_start, resolution, cell));
                """
            )
            settings = json.dumps(
                {"merge_shard": merge_shard, "config": json.loads(cfg.settings_json())},
                sort_keys=True,
            )
            row = self.db.execute("SELECT value FROM meta WHERE key = 'config'").fetchone()
            if row is None:
                self.db.execute("INSERT INTO meta VALUES ('config', ?)", (settings,))
            elif row[0] != settings:
                raise ValueError(
                    f"{path} holds results of another stream or shard ({row[0]}), expected {settings}"
                )
            self.db.executemany(
                "INSERT OR IGNORE INTO source_state VALUES (?, NULL, ?, 0, NULL)",
                ((p, _MIN) for p in range(cfg.source_partitions)),
            )

    def close(self) -> None:
        self.db.close()

    def __enter__(self) -> "MergeShardStore":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def next_offset(self) -> Optional[int]:
        row = self.db.execute(
            "SELECT next_offset FROM merge_offsets WHERE merge_shard = ?", (self.merge_shard,)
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
    def late_partials(self) -> int:
        return self._progress("late_partials", 0)

    def watermark(self, now_ms: Optional[int] = None) -> int:
        """Lowest non-flushed, non-idle source partition watermark."""
        cfg = self.config
        if cfg.idle_timeout_ms is not None and now_ms is not None:
            # A partial's source remains active across polls and restarts until
            # its trailing watermark atomically clears the deduplication rows.
            cutoff = now_ms - cfg.idle_timeout_ms
            row = self.db.execute(
                "SELECT MIN(watermark) FROM source_state "
                "WHERE flushed = 0 AND (updated_at_ms IS NULL OR updated_at_ms >= ? "
                "OR EXISTS (SELECT 1 FROM seen_batches b "
                "WHERE b.source_partition = source_state.source_partition))",
                (cutoff,),
            ).fetchone()
        else:
            row = self.db.execute(
                "SELECT MIN(watermark) FROM source_state WHERE flushed = 0"
            ).fetchone()
        return _MIN if row[0] is None else row[0]

    def process(self, messages: Iterable[PartialMessage], now_ms: Optional[int] = None) -> int:
        """Consume one batch of envelopes in a single transaction, returning closed windows."""
        cfg = self.config
        closed_windows = 0
        with self.db:
            next_off = self.next_offset()
            closed_mark = self._progress("closed", _MIN)
            late = 0
            touched = False
            if cfg.idle_timeout_ms is not None and now_ms is not None:
                self.db.execute(
                    "UPDATE source_state SET updated_at_ms = ? WHERE updated_at_ms IS NULL",
                    (now_ms,),
                )

            for m in messages:
                if m.merge_shard != self.merge_shard:
                    raise ValueError(
                        f"message for shard {m.merge_shard} routed to shard {self.merge_shard}"
                    )
                if next_off is not None and m.offset < next_off:
                    continue
                next_off = m.offset + 1
                touched = True
                env = decode_envelope(m.payload)
                if isinstance(env, PartialEnvelope):
                    if env.merge_shard != self.merge_shard:
                        raise ValueError(
                            f"envelope for shard {env.merge_shard} routed to shard {self.merge_shard}"
                        )
                    src_row = self.db.execute(
                        "SELECT last_offset_end FROM source_state WHERE source_partition = ?",
                        (env.source_partition,),
                    ).fetchone()
                    if src_row is None:
                        raise ValueError(f"unknown source_partition {env.source_partition}")
                    last_end = src_row[0]
                    if last_end is not None:
                        if env.offset_end <= last_end:
                            continue  # already covered by a committed WatermarkEnvelope
                        if env.offset_start < last_end:
                            raise ValueError(
                                f"overlapping partial replay for partition {env.source_partition}: "
                                f"[{env.offset_start}, {env.offset_end}) vs committed {last_end}"
                            )
                    seen = self.db.execute(
                        "SELECT 1 FROM seen_batches WHERE source_partition = ? "
                        "AND offset_start = ? AND offset_end = ? AND window_start = ? AND piece = ?",
                        (env.source_partition, env.offset_start, env.offset_end, env.window_start,
                         env.piece),
                    ).fetchone()
                    if seen is not None:
                        continue
                    if env.window_start + cfg.window_ms <= closed_mark:
                        late += 1
                    else:
                        self.db.execute(
                            "INSERT INTO staged_partials VALUES (?, ?)",
                            (env.window_start, env.ipc_bytes),
                        )
                    self.db.execute(
                        "INSERT INTO seen_batches VALUES (?, ?, ?, ?, ?)",
                        (env.source_partition, env.offset_start, env.offset_end, env.window_start,
                         env.piece),
                    )
                else:
                    src_row = self.db.execute(
                        "SELECT last_offset_end, watermark, flushed FROM source_state "
                        "WHERE source_partition = ?",
                        (env.source_partition,),
                    ).fetchone()
                    if src_row is None:
                        raise ValueError(f"unknown source_partition {env.source_partition}")
                    prev_end, prev_wm, prev_flushed = src_row
                    new_end = env.offset_end if prev_end is None else max(prev_end, env.offset_end)
                    self.db.execute(
                        "DELETE FROM seen_batches WHERE source_partition = ? AND offset_end <= ?",
                        (env.source_partition, new_end),
                    )
                    new_wm = max(prev_wm, env.watermark)
                    new_flushed = 1 if (prev_flushed or env.flush) else 0
                    self.db.execute(
                        "UPDATE source_state SET last_offset_end = ?, watermark = ?, flushed = ?, "
                        "updated_at_ms = COALESCE(?, updated_at_ms) WHERE source_partition = ?",
                        (new_end, new_wm, new_flushed, now_ms, env.source_partition),
                    )

            if touched and next_off is not None:
                self.db.execute(
                    "INSERT INTO merge_offsets VALUES (?, ?) ON CONFLICT(merge_shard) "
                    "DO UPDATE SET next_offset = excluded.next_offset",
                    (self.merge_shard, next_off),
                )
            if late:
                self._set_progress("late_partials", self.late_partials + late)

            unflushed = self.db.execute(
                "SELECT COUNT(*) FROM source_state WHERE flushed = 0"
            ).fetchone()[0]
            if unflushed == 0:
                closed_windows = self._close_windows(None)
            else:
                wm = self.watermark(now_ms)
                if wm > _MIN:
                    closed_windows = self._close_windows(wm)
        return closed_windows

    def flush(self) -> int:
        """Close every remaining open window on this shard."""
        with self.db:
            return self._close_windows(None)

    def _close_windows(self, watermark: Optional[int]) -> int:
        cfg = self.config
        if watermark is not None and watermark > self._progress("closed", _MIN):
            self._set_progress("closed", watermark)
        if watermark is None:
            starts = [
                r[0]
                for r in self.db.execute(
                    "SELECT DISTINCT window_start FROM staged_partials ORDER BY window_start"
                )
            ]
        else:
            starts = [
                r[0]
                for r in self.db.execute(
                    "SELECT DISTINCT window_start FROM staged_partials "
                    "WHERE window_start <= ? ORDER BY window_start",
                    (max(-(1 << 63), watermark - cfg.window_ms),),
                )
            ]
        index = f"{cfg.grid}_index"
        for start in starts:
            for combined in self._merge_groups(start, index):
                merged = dggs_stream.merge_partials(
                    combined,
                    quantiles=cfg.quantiles,
                    grid=cfg.grid,
                    columns=["resolution", index, *cfg.stats],
                )
                values = [merged.column(c).to_pylist() for c in ["resolution", index, *cfg.stats]]
                marks = ", ".join("?" * (3 + len(cfg.stats)))
                self.db.executemany(
                    f"INSERT OR REPLACE INTO cells VALUES ({marks})",
                    ((start, r, _signed(c), *rest) for r, c, *rest in zip(*values)),
                )
            self.db.execute("DELETE FROM staged_partials WHERE window_start = ?", (start,))
        return len(starts)

    def _merge_groups(self, start: int, index: str) -> Iterable[pa.RecordBatchReader]:
        """Keep a hot key together while bounding input batches and distinct output keys."""
        schema = pa.schema([("resolution", pa.uint8()), (index, pa.uint64()),
                            ("partial_state", pa.binary())])
        total = self.db.execute(
            "SELECT SUM(length(ipc_bytes)) FROM staged_partials WHERE window_start = ?", (start,)
        ).fetchone()[0]

        def batches():
            for (blob,) in self.db.execute(
                "SELECT ipc_bytes FROM staged_partials WHERE window_start = ? ORDER BY rowid",
                (start,),
            ):
                with ipc.open_stream(pa.py_buffer(blob)) as reader:
                    for batch in reader:
                        yield pa.RecordBatch.from_arrays([batch.column(n) for n in schema.names], schema=schema)

        if total <= _MERGE_BYTES:
            yield pa.RecordBatchReader.from_batches(schema, batches())
            return

        # SQLite orders the states on disk. Equal keys retain their arrival order.
        self.db.execute("CREATE TEMP TABLE IF NOT EXISTS merge_rows (res INTEGER, cell INTEGER, state BLOB)")
        self.db.execute("CREATE INDEX IF NOT EXISTS temp.merge_keys ON merge_rows(res, cell)")
        for batch in batches():
            self.db.executemany(
                "INSERT INTO merge_rows VALUES (?, ?, ?)",
                ((r, _signed(cell), state) for r, cell, state in
                 zip(*(column.to_pylist() for column in batch.columns))),
            )

        def ordered_batches(first, last):
            rows = self.db.execute(
                "SELECT res, cell, state FROM merge_rows WHERE (res, cell) BETWEEN (?, ?) AND (?, ?) "
                "ORDER BY res, cell, rowid", (*first, *last),
            )
            chunk = []
            buffered = 0
            for row in rows:
                chunk.append(row)
                buffered += len(row[2])
                if len(chunk) >= 1024 or buffered >= _MERGE_BYTES:
                    yield make_batch(chunk)
                    chunk.clear()
                    buffered = 0
            if chunk:
                yield make_batch(chunk)

        def make_batch(chunk):
            res, cells, states = zip(*chunk)
            return pa.RecordBatch.from_arrays(
                [pa.array(res, pa.uint8()), pa.array([c % _U64 for c in cells], pa.uint64()),
                 pa.array(states, pa.binary())], schema=schema,
            )

        keys = self.db.execute("SELECT DISTINCT res, cell FROM merge_rows ORDER BY res, cell")
        while group := keys.fetchmany(_MERGE_KEYS):
            yield pa.RecordBatchReader.from_batches(schema, ordered_batches(group[0], group[-1]))
        self.db.execute("DELETE FROM merge_rows")

    def cells(self, window_start: Optional[int] = None) -> pa.Table:
        """Final rows on this shard, sorted by `(window_start, resolution, cell)`."""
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


def combine_shard_tables(tables: Iterable[pa.Table], grid: str = "h3") -> pa.Table:
    """Concatenate shard result tables into one globally sorted table."""
    tables = list(tables)
    non_empty = [t for t in tables if t.num_rows > 0]
    if not non_empty:
        first = next(iter(tables), None)
        if first is not None:
            return first.slice(0, 0)
        return pa.table({"window_start": pa.array([], pa.int64())})
    combined = non_empty[0] if len(non_empty) == 1 else pa.concat_tables(non_empty)
    return combined.sort_by(
        [("window_start", "ascending"), ("resolution", "ascending"), (f"{grid}_index", "ascending")]
    )


# -- Live Kafka runners (confluent-kafka imported lazily) --------------------------------


def quarantine_headers(topic: str, q: QuarantinedRecord) -> List[Tuple[str, bytes]]:
    """Kafka headers of a dead-letter record: where the ping came from and why it failed."""
    return [
        ("source_topic", topic.encode()),
        ("source_partition", str(q.partition).encode()),
        ("source_offset", str(q.offset).encode()),
        ("reason", q.reason.encode()),
    ]


def run_ingest_kafka(
    bootstrap: str,
    config: ShardedConfig,
    group: str = "dggs-ingest",
    transactional_id: str = "dggs-ingest-0",
    checkpoint_db: Optional[str] = None,
    batch_size: int = 20_000,
    timeout: float = 1.0,
    max_idle_polls: Optional[int] = None,
) -> None:
    """
    Run one Tier 1 ingest worker with Kafka transactions (`send_offsets_to_transaction`).
    Unparseable pings go to `config.quarantine_topic` in the same transaction as the
    partials and source offsets, keyed `topic:partition:offset` with the reason in headers.
    """
    from confluent_kafka import OFFSET_BEGINNING, Consumer, Producer, TopicPartition  # type: ignore

    checkpoint = PartitionCheckpoint(checkpoint_db, config) if checkpoint_db else None
    worker = IngestWorker(config)
    producer = Producer(
        {
            "bootstrap.servers": bootstrap,
            "transactional.id": transactional_id,
            "enable.idempotence": True,
        }
    )
    producer.init_transactions()
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group,
            "enable.auto.commit": False,
            "auto.offset.reset": "error",
            "isolation.level": "read_committed",
        }
    )
    def on_assign(c: Any, partitions: list) -> None:
        committed = c.committed(partitions)
        for part in committed:
            if part.error is not None:
                raise RuntimeError(f"Cannot restore Kafka partition: {part.error}")
            # Older commits can have a watermark in a matching local checkpoint.
            wm = _MIN
            if part.metadata:
                wm = int(part.metadata)
            elif checkpoint is not None:
                cached_offset, cached_wm = checkpoint.load(part.partition)
                if part.offset == cached_offset:
                    wm = cached_wm
            offset = part.offset if part.offset >= 0 else None
            worker.restore_state(part.partition, offset, wm)
            if offset is None:
                part.offset = OFFSET_BEGINNING
        c.assign(committed)

    consumer.subscribe([config.topic], on_assign=on_assign)
    idle = 0
    try:
        while max_idle_polls is None or idle < max_idle_polls:
            records = consumer.consume(batch_size, timeout)
            if not records:
                idle += 1
                continue
            idle = 0
            for r in records:
                if r.error() is not None:
                    raise RuntimeError(f"Kafka error: {r.error()}")
            batch = [Message(r.partition(), r.offset(), r.value()) for r in records]
            res = worker.process_batch(batch)
            producer.begin_transaction()
            try:
                for shard, frames in res.envelopes_by_shard.items():
                    for frame in frames:
                        producer.produce(config.partials_topic, value=frame, partition=shard)
                if config.quarantine_topic:
                    for q in res.quarantined:
                        producer.produce(
                            config.quarantine_topic,
                            key=f"{config.topic}:{q.partition}:{q.offset}".encode(),
                            value=q.payload,
                            headers=quarantine_headers(config.topic, q),
                        )
                tp_offsets = [
                    TopicPartition(config.topic, p, off, str(wm))
                    for p, (off, wm) in res.offsets.items()
                ]
                if tp_offsets:
                    producer.send_offsets_to_transaction(
                        tp_offsets, consumer.consumer_group_metadata()
                    )
                producer.commit_transaction()
            except Exception:
                producer.abort_transaction()
                raise
            if checkpoint is not None:
                checkpoint.save((p, off, wm) for p, (off, wm) in res.offsets.items())
    finally:
        consumer.close()
        if checkpoint is not None:
            checkpoint.close()


def assign_merge_shards(
    consumer: Any, partitions: list, get_store: Any, shard_dir: Path, offset_beginning: int
) -> None:
    """
    Resume each assigned partials partition at its store's offset. A store only holds
    what it has merged, so a shard whose store is missing or behind the start of the
    retained log (a shard moved to a host without its database, after retention deleted
    older partials) cannot be rebuilt by replay: refuse it rather than silently serve
    a shard without its history.
    """
    for p in partitions:
        stored = get_store(p.partition).next_offset()
        low, _ = consumer.get_watermark_offsets(p, timeout=10, cached=False)
        if (0 if stored is None else stored) < low:
            held = "no state" if stored is None else f"state up to offset {stored}"
            raise RuntimeError(
                f"merge shard {p.partition}: {shard_dir / f'shard-{p.partition}.sqlite'} has "
                f"{held}, but {p.topic} partition {p.partition} now begins at offset {low}, "
                "so the partials before it are gone. Restore the shard's database from its "
                "previous owner (keep each shard's database on storage that follows the "
                "shard), or keep the partials topic's full history."
            )
        p.offset = offset_beginning if stored is None else stored
    consumer.assign(partitions)


def run_merge_kafka(
    bootstrap: str,
    config: ShardedConfig,
    shard_dir: str,
    group: str = "dggs-merge",
    batch_size: int = 1_000,
    timeout: float = 1.0,
    max_idle_polls: Optional[int] = None,
) -> None:
    """Run one Tier 2 merge worker owning whichever `pings.partials` shards Kafka assigns."""
    from confluent_kafka import OFFSET_BEGINNING, Consumer  # type: ignore

    root = Path(shard_dir)
    root.mkdir(parents=True, exist_ok=True)
    stores: Dict[int, MergeShardStore] = {}

    def get_store(shard: int) -> MergeShardStore:
        if shard not in stores:
            stores[shard] = MergeShardStore(str(root / f"shard-{shard}.sqlite"), shard, config)
        return stores[shard]

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group,
            "enable.auto.commit": False,
            "auto.offset.reset": "error",
            "isolation.level": "read_committed",
        }
    )

    def on_assign(c: Any, partitions: list) -> None:
        assign_merge_shards(c, partitions, get_store, root, OFFSET_BEGINNING)

    def on_revoke(c: Any, partitions: list) -> None:
        for p in partitions:
            st = stores.pop(p.partition, None)
            if st is not None:
                st.close()

    consumer.subscribe(
        [config.partials_topic], on_assign=on_assign, on_revoke=on_revoke, on_lost=on_revoke
    )
    idle = 0
    try:
        while max_idle_polls is None or idle < max_idle_polls:
            records = consumer.consume(batch_size, timeout)
            if not records:
                idle += 1
                continue
            idle = 0
            for r in records:
                if r.error() is not None:
                    raise RuntimeError(f"Kafka error: {r.error()}")
            by_shard: Dict[int, List[PartialMessage]] = {}
            for r in records:
                by_shard.setdefault(r.partition(), []).append(
                    PartialMessage(r.partition(), r.offset(), r.value())
                )
            now_ms = int(time.time() * 1000)
            for shard, msgs in by_shard.items():
                get_store(shard).process(msgs, now_ms=now_ms)
            consumer.commit(asynchronous=True)
    finally:
        consumer.close()
        for st in stores.values():
            st.close()


# -- Local multi-process demonstration (no Kafka broker needed) --------------------------


def _ingest_worker_task(args: tuple) -> Tuple[int, int]:
    worker_id, partitions, part_dir, stage_dir, cfg, batch_size, rayon_threads = args
    os.environ["RAYON_NUM_THREADS"] = str(rayon_threads)
    worker = IngestWorker(cfg)
    shard_files = {
        s: (Path(stage_dir) / f"from-w{worker_id}-shard-{s}.bin").open("wb")
        for s in range(cfg.merge_shards)
    }
    late = 0
    try:
        readers = {p: (Path(part_dir) / f"part-{p}.ndjson").open("rb") for p in partitions}
        offsets = {p: 0 for p in partitions}
        try:
            active = list(partitions)
            while active:
                batch: List[Message] = []
                next_active: List[int] = []
                per_p = max(1, batch_size // len(active))
                for p in active:
                    f = readers[p]
                    count = 0
                    while count < per_p:
                        line = f.readline()
                        if not line:
                            break
                        batch.append(Message(p, offsets[p], line.rstrip(b"\r\n")))
                        offsets[p] += 1
                        count += 1
                    if count == per_p:
                        next_active.append(p)
                if batch:
                    res = worker.process_batch(batch)
                    late += res.late_records
                    for s, frames in res.envelopes_by_shard.items():
                        out_f = shard_files[s]
                        for frame in frames:
                            out_f.write(struct.pack("<I", len(frame)))
                            out_f.write(frame)
                active = next_active
            flushed = worker.flush_envelopes(partitions)
            for s, frames in flushed.items():
                out_f = shard_files[s]
                for frame in frames:
                    out_f.write(struct.pack("<I", len(frame)))
                    out_f.write(frame)
        finally:
            for f in readers.values():
                f.close()
    finally:
        for f in shard_files.values():
            f.close()
    return sum(offsets.values()), late


def _merge_worker_task(args: tuple) -> int:
    shards, ingest_workers, stage_dir, db_dir, cfg, rayon_threads = args
    os.environ["RAYON_NUM_THREADS"] = str(rayon_threads)
    total_rows = 0
    for s in shards:
        with MergeShardStore(str(Path(db_dir) / f"shard-{s}.sqlite"), s, cfg) as store:
            msgs: List[PartialMessage] = []
            buffered_bytes = 0
            offset = 0
            for wid in range(ingest_workers):
                path = Path(stage_dir) / f"from-w{wid}-shard-{s}.bin"
                if not path.exists():
                    continue
                with path.open("rb") as frames:
                    while header := frames.read(4):
                        (length,) = struct.unpack("<I", header)
                        data = frames.read(length)
                        if len(data) != length:
                            raise ValueError(f"truncated partial in {path}")
                        msgs.append(PartialMessage(s, offset, data))
                        offset += 1
                        buffered_bytes += length
                        if len(msgs) >= 256 or buffered_bytes >= _MERGE_BYTES:
                            store.process(msgs)
                            msgs.clear()
                            buffered_bytes = 0
            if msgs:
                store.process(msgs)
            total_rows += store.db.execute("SELECT COUNT(*) FROM cells").fetchone()[0]
    return total_rows


def run_local_multiprocess(
    part_dir: Path,
    workdir: Path,
    cfg: ShardedConfig,
    workers: int,
    batch_size: int = 50_000,
    rayon_threads_per_worker: int = 1,
) -> Dict[str, Any]:
    """Run `workers` ingest processes followed by `workers` merge processes locally."""
    stage_dir = workdir / "stage"
    db_dir = workdir / "dbs"
    shutil.rmtree(stage_dir, ignore_errors=True)
    shutil.rmtree(db_dir, ignore_errors=True)
    stage_dir.mkdir(parents=True)
    db_dir.mkdir(parents=True)

    ctx = mp.get_context("spawn")
    part_groups = [
        [p for p in range(cfg.source_partitions) if p % workers == w] for w in range(workers)
    ]
    part_groups = [g for g in part_groups if g]
    ingest_tasks = [
        (w, group, str(part_dir), str(stage_dir), cfg, batch_size, rayon_threads_per_worker)
        for w, group in enumerate(part_groups)
    ]

    t0 = time.perf_counter()
    with ProcessPoolExecutor(max_workers=len(ingest_tasks), mp_context=ctx) as pool:
        ingest_stats = list(pool.map(_ingest_worker_task, ingest_tasks))
    ingest_s = time.perf_counter() - t0

    shard_groups = [[s for s in range(cfg.merge_shards) if s % workers == w] for w in range(workers)]
    shard_groups = [g for g in shard_groups if g]
    merge_tasks = [
        (group, len(ingest_tasks), str(stage_dir), str(db_dir), cfg, rayon_threads_per_worker)
        for group in shard_groups
    ]
    t1 = time.perf_counter()
    with ProcessPoolExecutor(max_workers=len(merge_tasks), mp_context=ctx) as pool:
        merge_counts = list(pool.map(_merge_worker_task, merge_tasks))
    merge_s = time.perf_counter() - t1

    return {
        "ingest_seconds": ingest_s,
        "merge_seconds": merge_s,
        "total_seconds": ingest_s + merge_s,
        "rows": sum(merge_counts),
        "pings": sum(x[0] for x in ingest_stats),
        "late_records": sum(x[1] for x in ingest_stats),
        "db_dir": db_dir,
    }


def _write_synthetic_partitions(part_dir: Path, n: int, minutes: float, partitions: int) -> Path:
    rng = random.Random(7)
    t0 = 1_767_225_600_000
    span = minutes * 60_000
    part_dir.mkdir(parents=True, exist_ok=True)
    files = [(part_dir / f"part-{p}.ndjson").open("w") for p in range(partitions)]
    try:
        for i in range(n):
            ts = t0 + int(i * span / n) + rng.randint(-3_000, 3_000)
            p = rng.randrange(partitions)
            rec = {
                "ts": ts,
                "lon": 2.25 + rng.uniform(0, 0.2),
                "lat": 48.80 + rng.uniform(0, 0.12),
                "speed": rng.gauss(8, 3),
                "acc": rng.choice([15.0, 120.0]),
            }
            files[p].write(json.dumps(rec, separators=(",", ":")))
            files[p].write("\n")
    finally:
        for f in files:
            f.close()
    return part_dir


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_ing = sub.add_parser("ingest", help="run one Kafka Tier-1 ingest worker")
    p_ing.add_argument("--bootstrap", default="localhost:9092")
    p_ing.add_argument("--topic", default="pings")
    p_ing.add_argument("--partials-topic", default="pings.partials")
    p_ing.add_argument("--quarantine-topic", default="pings.quarantine",
                       help="dead-letter topic for unparseable pings ('' to drop them)")
    p_ing.add_argument("--group", default="dggs-ingest")
    p_ing.add_argument("--transactional-id", default="dggs-ingest-0")
    p_ing.add_argument("--source-partitions", type=int, default=16)
    p_ing.add_argument("--merge-shards", type=int, default=32)
    p_ing.add_argument("--window-seconds", type=int, default=60)

    p_mrg = sub.add_parser("merge", help="run one Kafka Tier-2 merge worker")
    p_mrg.add_argument("--bootstrap", default="localhost:9092")
    p_mrg.add_argument("--partials-topic", default="pings.partials")
    p_mrg.add_argument("--group", default="dggs-merge")
    p_mrg.add_argument("--shard-dir", default="merge_shards")
    p_mrg.add_argument("--source-partitions", type=int, default=16)
    p_mrg.add_argument("--merge-shards", type=int, default=32)
    p_mrg.add_argument("--window-seconds", type=int, default=60)

    p_demo = sub.add_parser("demo", help="run a local multi-process sharded demo (no Kafka)")
    p_demo.add_argument("--points", type=int, default=100_000)
    p_demo.add_argument("--minutes", type=float, default=60.0)
    p_demo.add_argument("--workers", type=int, default=4)
    p_demo.add_argument("--source-partitions", type=int, default=16)
    p_demo.add_argument("--merge-shards", type=int, default=32)

    args = parser.parse_args()
    if args.cmd == "ingest":
        cfg = ShardedConfig(
            window_ms=args.window_seconds * 1000,
            topic=args.topic,
            partials_topic=args.partials_topic,
            quarantine_topic=args.quarantine_topic or None,
            source_partitions=args.source_partitions,
            merge_shards=args.merge_shards,
        )
        run_ingest_kafka(
            args.bootstrap,
            cfg,
            group=args.group,
            transactional_id=args.transactional_id,
        )
    elif args.cmd == "merge":
        cfg = ShardedConfig(
            window_ms=args.window_seconds * 1000,
            partials_topic=args.partials_topic,
            source_partitions=args.source_partitions,
            merge_shards=args.merge_shards,
        )
        run_merge_kafka(args.bootstrap, cfg, shard_dir=args.shard_dir, group=args.group)
    elif args.cmd == "demo":
        cfg = ShardedConfig(
            source_partitions=args.source_partitions,
            merge_shards=args.merge_shards,
        )
        workdir = Path(tempfile.mkdtemp(prefix="dggs-sharded-demo-"))
        try:
            part_dir = _write_synthetic_partitions(
                workdir / "parts", args.points, args.minutes, cfg.source_partitions
            )
            res = run_local_multiprocess(part_dir, workdir, cfg, workers=args.workers)
            print(
                f"sharded demo ({args.points:,} pings, {args.workers} workers, "
                f"{cfg.source_partitions} source partitions -> {cfg.merge_shards} merge shards): "
                f"ingest={res['ingest_seconds']:.2f}s merge={res['merge_seconds']:.2f}s "
                f"total={res['total_seconds']:.2f}s ({res['pings'] / res['total_seconds']:,.0f} pings/s) "
                f"rows={res['rows']:,}"
            )
        finally:
            shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    main()
