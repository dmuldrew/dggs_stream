"""
PyFlink jobs that aggregate points onto DGGS cells per event-time window.

Flink owns time, state and delivery (watermarks, keyed window state, checkpoints, Kafka
offsets); dggs_stream only answers "which cells, with what weight" and, for statistics
Flink cannot merge itself, provides mergeable partial states. Three levels of
aggregation, and enrichment:

1. `plain_sql`: one cell per point. A scalar UDF gives the cell; Flink SQL's window
   aggregation does the rest (COUNT, AVG, ...).
2. `spread_sql`: GPS accuracy (low-rate reference example). A row-at-a-time table function
   returns `point_shares`' (resolution, cell, fraction) rows per point, and the window
   aggregation sums `fraction` (and `fraction * value`). Each point still counts once in
   total. Because PyFlink has no vectorized table function, high-throughput workloads should
   use `examples/flink-java` (or `kafka_sharded.py` without Flink).
3. `partial_quantiles`: quantiles and other sketch statistics (low-rate reference example).
   A window function runs `points_to_cells(partial=True)` on each key's points in a
   window; a second window, keyed by a hash of the cell, merges each key's partials in one
   `merge_partials` call. Results equal a batch run over each window's points. Because
   PyFlink DataStream crosses JVM ↔ Python Beam gRPC per record and does not scale across
   cores, high-throughput Flink workloads should use `DggsFlinkJobs.twoStageBatched` in
   `examples/flink-java` (or `kafka_sharded.py` without Flink).

`enrich_sql` tags each ping with a statistic of its cell from a raster scan's output
(`CellLookup` in a vectorized UDF), weighting pings with an accuracy radius over cells.

`track_visits` interpolates each device's track between its pings (`track_cells`), with
the previous ping in keyed state, for time in cell and transits per cell.
`device_stays` finds where each device stopped (`stay_points`), keeping only the pings a
later ping could still extend in keyed state.

`kafka_source_ddl` shows the Kafka table the SQL jobs read in production; the tests read
the same schema from a JSON file. The Python workers need `dggs_stream` importable (and
its native library) on every TaskManager.
"""

from __future__ import annotations

import math
import os
import sys
from collections import Counter
from typing import Iterable, Sequence

import pyarrow as pa
from pyflink.common import Duration, Row, Types, WatermarkStrategy
from pyflink.common.time import Time
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import (
    KeyedProcessFunction,
    ProcessWindowFunction,
    StreamExecutionEnvironment,
)
from pyflink.datastream.state import (
    ListStateDescriptor,
    MapStateDescriptor,
    ValueStateDescriptor,
)
from pyflink.datastream.window import TumblingEventTimeWindows
from pyflink.table import DataTypes, StreamTableEnvironment
from pyflink.table.udf import ScalarFunction, udf, udtf

import dggs_stream

QUANTILES = "p50,p90"


# -- SQL: the source table -----------------------------------------------------------------

# The records of kafka_microbatch.py: `ts` is event time in epoch milliseconds, which
# Flink's JSON format reads as BIGINT; `rowtime` is the time attribute derived from it.
PINGS_COLUMNS = """
    device BIGINT,
    ts BIGINT,
    lon DOUBLE,
    lat DOUBLE,
    speed DOUBLE,
    acc DOUBLE,
    rowtime AS TO_TIMESTAMP_LTZ(ts, 3),
    WATERMARK FOR rowtime AS rowtime - INTERVAL '10' SECOND
"""


def kafka_source_ddl(topic: str = "pings", bootstrap: str = "localhost:9092") -> str:
    """The pings table read from Kafka (needs the flink-sql-connector-kafka jar)."""
    topic = topic.replace("'", "''")
    bootstrap = bootstrap.replace("'", "''")
    return f"""
        CREATE TABLE pings ({PINGS_COLUMNS}) WITH (
            'connector' = 'kafka',
            'topic' = '{topic}',
            'properties.bootstrap.servers' = '{bootstrap}',
            'properties.group.id' = 'dggs-cells',
            'scan.startup.mode' = 'group-offsets',
            'format' = 'json'
        )"""


def file_source_ddl(path: str) -> str:
    """The same table read from newline-delimited JSON, for tests and backfills."""
    path = path.replace("'", "''")
    return f"""
        CREATE TABLE pings ({PINGS_COLUMNS}) WITH (
            'connector' = 'filesystem',
            'path' = '{path}',
            'format' = 'json'
        )"""


# -- SQL: user-defined functions -----------------------------------------------------------


@udf(result_type=DataTypes.BIGINT())
def h3_cell(lon: float, lat: float, resolution: int):
    """The H3 cell holding a point (H3 ids fit a signed BIGINT), or NULL if invalid."""
    if lon is None or lat is None:
        return None
    return dggs_stream.lonlat_to_cell(lon, lat, resolution)


def cell_shares(resolutions: Sequence[int], accuracy_samples: int = 32):
    """A table function: `point_shares` rows (resolution, cell, fraction) of one point."""

    @udtf(result_types=[DataTypes.INT(), DataTypes.BIGINT(), DataTypes.DOUBLE()])
    def shares(lon: float, lat: float, acc: float):
        if lon is None or lat is None:
            return
        rows = dggs_stream.point_shares(
            pa.table(
                {
                    "lon": pa.array([lon], pa.float64()),
                    "lat": pa.array([lat], pa.float64()),
                    "acc": pa.array([acc], pa.float64()),
                }
            ),
            list(resolutions),
            accuracy="acc",
            accuracy_samples=accuracy_samples,
        )
        yield from zip(
            rows.column("resolution").to_pylist(),
            rows.column("h3_index").to_pylist(),
            rows.column("fraction").to_pylist(),
        )

    return shares


def table_env() -> StreamTableEnvironment:
    env = StreamExecutionEnvironment.get_execution_environment()
    t_env = StreamTableEnvironment.create(env)
    t_env.get_config().set("python.executable", sys.executable)
    # Windows over TIMESTAMP_LTZ are aligned and reported in the session time zone.
    t_env.get_config().set("table.local-time-zone", "UTC")
    return t_env


def plain_sql(t_env: StreamTableEnvironment, resolution: int = 9):
    """Level 1: count and mean speed per cell and minute, one cell per point."""
    t_env.create_temporary_function("h3_cell", h3_cell)
    t_env.execute_sql(
        f"""
        CREATE TEMPORARY VIEW celled AS
        SELECT rowtime, speed, h3_cell(lon, lat, {int(resolution)}) AS cell FROM pings"""
    )
    return t_env.sql_query(
        """
        SELECT window_start, cell, COUNT(*) AS points, AVG(speed) AS mean_speed
        FROM TABLE(TUMBLE(TABLE celled, DESCRIPTOR(rowtime), INTERVAL '1' MINUTE))
        WHERE cell IS NOT NULL AND speed IS NOT NULL
        GROUP BY window_start, window_end, cell"""
    )


def spread_sql(t_env: StreamTableEnvironment, resolutions: Sequence[int] = (7, 9)):
    """
    Level 2 (low-rate reference example): points spread over their accuracy radius,
    weighted sums per cell. Runs row-at-a-time (~3,000 pings/s) because PyFlink has no
    vectorized table function; for high-throughput Flink workloads see `examples/flink-java`
    (or `kafka_sharded.py` without Flink).
    """
    t_env.create_temporary_function("cell_shares", cell_shares(resolutions))
    t_env.execute_sql(
        """
        CREATE TEMPORARY VIEW spread AS
        SELECT p.rowtime, p.speed, s.resolution, s.cell, s.fraction
        FROM pings AS p, LATERAL TABLE(cell_shares(p.lon, p.lat, p.acc))
            AS s(resolution, cell, fraction)"""
    )
    return t_env.sql_query(
        """
        SELECT window_start, resolution, cell,
               SUM(fraction) AS points,
               SUM(fraction * speed) / SUM(fraction) AS mean_speed
        FROM TABLE(TUMBLE(TABLE spread, DESCRIPTOR(rowtime), INTERVAL '1' MINUTE))
        WHERE speed IS NOT NULL
        GROUP BY window_start, window_end, resolution, cell"""
    )


# -- SQL: enrichment from raster cell statistics -------------------------------------------


class CellValue(ScalarFunction):
    """
    A vectorized UDF tagging each point with a statistic of its cell, read from per-cell
    statistics (a `raster_to_cells` result saved as Parquet). Each worker loads the lookup
    once, in `open`; points with an accuracy radius get the fraction-weighted value.
    """

    def __init__(self, cells_path: str, column: str):
        self.cells_path = cells_path
        self.column = column

    def open(self, function_context) -> None:
        import pyarrow.parquet as pq

        self.lookup = dggs_stream.CellLookup(pq.read_table(self.cells_path), columns=[self.column])

    def eval(self, lon, lat, acc):  # pandas Series of one Arrow batch each
        points = pa.table(
            {
                "lon": pa.Array.from_pandas(lon, type=pa.float64()),
                "lat": pa.Array.from_pandas(lat, type=pa.float64()),
                "acc": pa.Array.from_pandas(acc, type=pa.float64()),
            }
        )
        return self.lookup.enrich(points, accuracy="acc").column(self.column).to_pandas()


def enrich_sql(t_env: StreamTableEnvironment, cells_path: str, column: str = "mean",
               name: str = "elevation"):
    """Each ping with `column` of its cell (a floating-point statistic) as `name`."""
    t_env.add_python_file(os.path.abspath(__file__))
    t_env.create_temporary_function(
        "cell_value",
        udf(CellValue(cells_path, column), result_type=DataTypes.DOUBLE(), func_type="pandas"),
    )
    return t_env.sql_query(
        f"SELECT device, ts, cell_value(lon, lat, acc) AS {name} FROM pings"
    )


# -- DataStream: quantiles through partial states ------------------------------------------


class EventTime(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp) -> int:
        return value.ts


class PartialCells(ProcessWindowFunction):
    """One window of one key's points → partial rows (window_start, resolution, cell, state)."""

    def __init__(self, resolutions: Sequence[int]):
        self.resolutions = list(resolutions)

    def process(self, key, context, elements: Iterable[Row]):
        rows = list(elements)
        partial = dggs_stream.points_to_cells(
            pa.table(
                {
                    name: pa.array([getattr(r, name) for r in rows], pa.float64())
                    for name in ("lon", "lat", "speed", "acc")
                }
            ),
            self.resolutions,
            value="speed",
            accuracy="acc",
            quantiles=QUANTILES,
            columns=["resolution", "h3_index"],
            partial=True,
        )
        start = context.window().start
        for res, cell, state in zip(
            partial.column("resolution").to_pylist(),
            partial.column("h3_index").to_pylist(),
            partial.column(dggs_stream.PARTIAL_STATE_COLUMN).to_pylist(),
        ):
            yield Row(start, res, cell, state)


STATS = ["count", "mean", "stddev", "min", "max", "p50", "p90"]


class MergeCells(ProcessWindowFunction):
    """Every partial of one (window, merge shard) → final statistics of its cells, in one
    `merge_partials` call. Calling it once per cell instead costs a Python call, an Arrow
    table and a native merge per cell, which dominates the job (several times slower)."""

    def process(self, key, context, elements: Iterable[Row]):
        rows = list(elements)
        merged = dggs_stream.merge_partials(
            pa.table(
                {
                    "resolution": pa.array([r[1] for r in rows], pa.uint8()),
                    "h3_index": pa.array([r[2] for r in rows], pa.int64()),
                    dggs_stream.PARTIAL_STATE_COLUMN: pa.array([r[3] for r in rows], pa.binary()),
                }
            ),
            quantiles=QUANTILES,
            columns=["resolution", "h3_index", *STATS],
        )
        start = key[0]
        columns = [merged.column(c).to_pylist() for c in ["resolution", "h3_index", *STATS]]
        for res, cell, *stats in zip(*columns):
            yield Row(start, res, cell, *stats)


_MASK64 = (1 << 64) - 1


def merge_shard(cell: int, shards: int) -> int:
    """The merge shard of a cell. An H3 index below resolution 15 ends in runs of 1 bits
    (its unused finer digits), so `cell % shards` would put every cell in one shard: the
    bits are mixed first (the SplitMix64 finalizer)."""
    x = cell & _MASK64
    x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & _MASK64
    x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & _MASK64
    return (x ^ (x >> 31)) % shards


PING_TYPE = Types.ROW_NAMED(
    ["device", "ts", "lon", "lat", "speed", "acc"],
    [Types.LONG(), Types.LONG(), Types.DOUBLE(), Types.DOUBLE(), Types.DOUBLE(), Types.DOUBLE()],
)
PARTIAL_TYPE = Types.ROW(
    [Types.LONG(), Types.INT(), Types.LONG(), Types.PRIMITIVE_ARRAY(Types.BYTE())]
)
RESULT_TYPE = Types.ROW_NAMED(
    ["window_start", "resolution", "h3_index", *STATS],
    [Types.LONG(), Types.INT(), Types.LONG()] + [Types.DOUBLE()] * len(STATS),
)


def partial_quantiles(pings, resolutions: Sequence[int] = (7, 9), shards: int = 4,
                      window_minutes: int = 1, merge_shards: int = 32):
    """
    Level 3 (low-rate reference example): per-window cell statistics with quantiles. `pings`
    is a DataStream of PING_TYPE rows (ts in epoch milliseconds). Points are pre-aggregated
    per shard of devices, so no task sees a whole window; the partials are then merged per
    (window, merge shard), a hash of the cell, so each merge call takes many cells.

    PyFlink DataStream crosses JVM ↔ Python Beam gRPC per record (~1,200–2,000 pings/s and
    regresses past `p=4`); for production Flink throughput, use
    `DggsFlinkJobs.twoStageBatched` in `examples/flink-java` (or `kafka_sharded.py` without
    Flink).

    Each extra device shard splits a cell's points over more partial rows, so keep
    `shards` near the number of tasks. `merge_shards` bounds the merge stage's
    parallelism per window; a few times the job's parallelism is enough.
    """
    window = Time.minutes(window_minutes)
    timed = pings.assign_timestamps_and_watermarks(
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(10))
        .with_timestamp_assigner(EventTime())
    )
    partials = (
        timed.key_by(lambda r: (r.device or 0) % shards, key_type=Types.LONG())
        .window(TumblingEventTimeWindows.of(window))
        .process(PartialCells(resolutions), output_type=PARTIAL_TYPE)
    )
    # A window's output is stamped with the window's last millisecond, so the same
    # tumbling window collects every shard's partials of a cell.
    return (
        partials.key_by(
            lambda r: (r[0], merge_shard(r[2], merge_shards)),
            key_type=Types.TUPLE([Types.LONG(), Types.INT()]),
        )
        .window(TumblingEventTimeWindows.of(window))
        .process(MergeCells(), output_type=RESULT_TYPE)
    )


# -- DataStream: track interpolation -------------------------------------------------------

VISIT_TYPE = Types.ROW_NAMED(
    ["device", "h3_index", "enter", "exit", "duration", "entered"],
    [Types.LONG(), Types.LONG(), Types.DOUBLE(), Types.DOUBLE(), Types.DOUBLE(), Types.BOOLEAN()],
)


def _valid_position(lon, lat) -> bool:
    """The fixes `track_cells` keeps: finite coordinates, latitude within ±90°."""
    return (
        lon is not None and lat is not None and math.isfinite(lon) and math.isfinite(lat)
        and abs(lat) <= 90.0
    )


class TrackVisits(KeyedProcessFunction):
    """
    One device's pings → the cells its path crosses between consecutive pings.

    Pings wait in state until the watermark passes them, so they are joined in event-time
    order however they arrive; the last joined ping stays in state for the next one. A
    ping behind one already joined (later than the watermark allows) is dropped, as is
    one `track_cells` would skip (no valid position), so it never replaces the last
    valid ping in state.
    """

    def __init__(self, resolution: int, max_gap_ms: float):
        self.resolution = resolution
        self.max_gap_ms = max_gap_ms

    def open(self, runtime_context):
        self.pending = runtime_context.get_map_state(
            MapStateDescriptor("pending", Types.LONG(), Types.PICKLED_BYTE_ARRAY())
        )
        self.previous = runtime_context.get_state(
            ValueStateDescriptor("previous", Types.PICKLED_BYTE_ARRAY())
        )
        self.expiry = runtime_context.get_state(ValueStateDescriptor("expiry", Types.LONG()))

    def process_element(self, value, ctx):
        if not _valid_position(value.lon, value.lat):
            return
        if value.ts <= ctx.timer_service().current_watermark():
            return  # behind the track already walked
        last = self.previous.value()
        if last is not None and value.ts < last[0]:
            return  # behind the track already walked
        waiting = self.pending.get(value.ts) or []
        self.pending.put(value.ts, waiting + [(value.ts, value.lon, value.lat)])
        ctx.timer_service().register_event_time_timer(value.ts)

    def on_timer(self, timestamp, ctx):
        due = sorted(ts for ts in self.pending.keys() if ts <= timestamp)
        prev = self.previous.value()
        fixes = [] if prev is None else [prev]
        for ts in due:
            fixes.extend(self.pending.get(ts))
            self.pending.remove(ts)
        timers = ctx.timer_service()
        if not due:
            if prev is not None and timestamp > prev[0] + self.max_gap_ms:
                self.previous.clear()
                self.expiry.clear()
            return
        self.previous.update(fixes[-1])
        if math.isfinite(self.max_gap_ms):
            exp = fixes[-1][0] + math.floor(self.max_gap_ms) + 1
            old = self.expiry.value()
            if old != exp:
                # Flink keeps one timer per key and time: a buffered ping may share it.
                if old is not None and not self.pending.contains(old):
                    timers.delete_event_time_timer(old)
                timers.register_event_time_timer(exp)
                self.expiry.update(exp)
        if len(fixes) < 2:
            return
        visits = dggs_stream.track_cells(
            pa.table(
                {
                    "ts": pa.array([f[0] for f in fixes], pa.float64()),
                    "lon": pa.array([f[1] for f in fixes], pa.float64()),
                    "lat": pa.array([f[2] for f in fixes], pa.float64()),
                }
            ),
            self.resolution,
            time="ts",
            max_gap=self.max_gap_ms,
        )
        device = ctx.get_current_key()
        for row in visits.to_pylist():
            yield Row(device, row["h3_index"], row["enter"], row["exit"], row["duration"],
                      row["entered"])


def track_visits(pings, resolution: int = 9, max_gap_minutes: float = 30):
    """
    Each device's path between consecutive pings, as pieces of cell visits: `pings` is a
    DataStream of PING_TYPE rows (ts in epoch milliseconds). Sum `duration` (milliseconds)
    per cell and window for time in cell, and count `entered` for transits. A visit that
    spans a ping comes out as one piece per segment; the pieces add up to the visits of
    `track_cells` over the whole track.
    """
    timed = pings.assign_timestamps_and_watermarks(
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(10))
        .with_timestamp_assigner(EventTime())
    )
    return timed.key_by(lambda r: r.device, key_type=Types.LONG()).process(
        TrackVisits(resolution, max_gap_minutes * 60_000.0), output_type=VISIT_TYPE
    )


# -- DataStream: stay points ---------------------------------------------------------------

STAY_TYPE = Types.ROW_NAMED(
    ["device", "arrive", "depart", "duration", "fixes", "lon", "lat", "h3_index"],
    [Types.LONG(), Types.LONG(), Types.LONG(), Types.DOUBLE(), Types.LONG(), Types.DOUBLE(),
     Types.DOUBLE(), Types.LONG()],
)


def _fix_table(fixes) -> pa.Table:
    return pa.table(
        {
            "ts": pa.array([f[0] for f in fixes], pa.int64()),
            "lon": pa.array([f[1] for f in fixes], pa.float64()),
            "lat": pa.array([f[2] for f in fixes], pa.float64()),
        }
    )


class StayPoints(KeyedProcessFunction):
    """
    One device's pings → where it stopped (`stay_points`).

    Pings wait in state until the watermark passes them, then join the device's open run:
    the fixes `stay_points(..., pending=True)` left undecided, which all lie within the
    radius of the first (the anchor) and are joined by gaps of at most `max_gap`. A ping
    that keeps to both just extends the run, checked against the anchor alone. One that
    breaks it ends the run, and only then is the run scanned again with the new pings, to
    emit what can be decided. Once the watermark is more than `max_gap` past the newest
    fix, no later ping can extend the run, so it is decided too. A ping at or behind the
    watermark, or without a valid position, is dropped: the fixes before the watermark
    are decided and their stays may be out. The stays add up to `stay_points` over the
    whole track.
    """

    def __init__(self, radius_m: float, min_duration_ms: float, max_gap_ms: float,
                 resolution: int):
        self.radius_m = radius_m
        self.min_duration_ms = min_duration_ms
        self.max_gap_ms = max_gap_ms
        self.resolution = resolution

    def open(self, runtime_context):
        self.pending = runtime_context.get_map_state(
            MapStateDescriptor("pending", Types.LONG(), Types.PICKLED_BYTE_ARRAY())
        )
        # The open run, oldest first: appended to as it grows, rewritten when it ends.
        self.run = runtime_context.get_list_state(
            ListStateDescriptor("run", Types.PICKLED_BYTE_ARRAY())
        )
        self.anchor = runtime_context.get_state(
            ValueStateDescriptor("anchor", Types.PICKLED_BYTE_ARRAY())
        )
        self.last = runtime_context.get_state(
            ValueStateDescriptor("last", Types.PICKLED_BYTE_ARRAY())
        )
        self.expiry = runtime_context.get_state(ValueStateDescriptor("expiry", Types.LONG()))

    def process_element(self, value, ctx):
        if not _valid_position(value.lon, value.lat):
            return
        if value.ts <= ctx.timer_service().current_watermark():
            return  # late: the fixes up to the watermark are decided
        waiting = self.pending.get(value.ts) or []
        self.pending.put(value.ts, waiting + [(value.ts, value.lon, value.lat)])
        ctx.timer_service().register_event_time_timer(value.ts)

    def _stays(self, fixes, pending: bool):
        out = dggs_stream.stay_points(
            _fix_table(fixes), self.radius_m, self.min_duration_ms, time="ts",
            max_gap=self.max_gap_ms, resolution=self.resolution, pending=pending,
        )
        return out if pending else (out, None)

    def _extending(self, anchor, last, fixes) -> int:
        """How many of `fixes` (in time order) extend the run from `anchor` to `last`."""
        max_gap = math.floor(self.max_gap_ms)  # as stay_points compares whole ticks
        prev, joined = last[0], 0
        for f in fixes:
            if f[0] - prev > max_gap:
                break
            prev, joined = f[0], joined + 1
        if not joined:
            return 0
        # Within the radius of the anchor, by stay_points' own test: as a two-fix track
        # [anchor, fix], a fix within the radius leaves both undecided.
        pairs = _fix_table([p for f in fixes[:joined] for p in (anchor, f)]).append_column(
            "pair", pa.array([i // 2 for i in range(2 * joined)], pa.int64())
        )
        _, open_rows = dggs_stream.stay_points(pairs, self.radius_m, 0, time="ts",
                                               track="pair", pending=True)
        rows_left = Counter(open_rows.column("pair").to_pylist())
        extending = 0
        while extending < joined and rows_left[extending] == 2:
            extending += 1
        return extending

    def on_timer(self, timestamp, ctx):
        due = []
        for ts in sorted(ts for ts in self.pending.keys() if ts <= timestamp):
            due.extend(self.pending.get(ts))
            self.pending.remove(ts)
        anchor, last = self.anchor.value(), self.last.value()
        stays = []
        if due and anchor is not None:
            k = self._extending(anchor, last, due)
            if k:
                self.run.add_all(due[:k])
                last, due = due[k - 1], due[k:]
        if due:  # the run (if any) has ended: decide what can be
            fixes = (list(self.run.get()) if anchor is not None else []) + due
            found, rest = self._stays(fixes, pending=True)
            stays.append(found)
            run = list(zip(*(rest.column(c).to_pylist() for c in ("ts", "lon", "lat"))))
            self.run.update(run)
            anchor, last = run[0], run[-1]
        timers = ctx.timer_service()
        if anchor is not None and timestamp > last[0] + self.max_gap_ms:
            stays.append(self._stays(list(self.run.get()), pending=False)[0])
            self.run.clear()
            self.anchor.clear()
            self.last.clear()
            self.expiry.clear()
            anchor = last = None
        elif anchor is not None:
            self.anchor.update(anchor)
            self.last.update(last)
            if math.isfinite(self.max_gap_ms):
                exp = last[0] + math.floor(self.max_gap_ms) + 1
                old = self.expiry.value()
                if old != exp:
                    # Flink keeps one timer per key and time: a buffered ping may share it.
                    if old is not None and not self.pending.contains(old):
                        timers.delete_event_time_timer(old)
                    timers.register_event_time_timer(exp)
                    self.expiry.update(exp)
        else:
            self.anchor.clear()
            self.last.clear()
            self.expiry.clear()
        device = ctx.get_current_key()
        for table in stays:
            for row in table.to_pylist():
                yield Row(device, row["arrive"], row["depart"], row["duration"], row["fixes"],
                          row["lon"], row["lat"], row["h3_index"])


def device_stays(pings, radius_m: float = 50.0, min_minutes: float = 5,
                 max_gap_minutes: float = 30, resolution: int = 9):
    """
    Each device's stays: where it stayed within `radius_m` metres for at least
    `min_minutes`, with no gap between pings over `max_gap_minutes`. `pings` is a
    DataStream of PING_TYPE rows (ts in epoch milliseconds); `duration` is milliseconds
    and `h3_index` the cell of the stay's centre. Count stays per cell and window for
    visits, or join `h3_index` to site footprints.
    """
    timed = pings.assign_timestamps_and_watermarks(
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(10))
        .with_timestamp_assigner(EventTime())
    )
    return timed.key_by(lambda r: r.device, key_type=Types.LONG()).process(
        StayPoints(radius_m, min_minutes * 60_000.0, max_gap_minutes * 60_000.0, resolution),
        output_type=STAY_TYPE,
    )


def main() -> None:
    t_env = table_env()
    t_env.execute_sql(kafka_source_ddl())
    spread_sql(t_env).execute().print()


if __name__ == "__main__":
    main()
