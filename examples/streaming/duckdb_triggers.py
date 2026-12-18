"""
Windowed cell statistics from a live feed with DuckDB 2.0 triggers, without a stream processor.

DuckDB 2.0 runs triggers inside the writer's transaction. A statement-level trigger with
`REFERENCING NEW TABLE AS batch` sees every row one `INSERT` (or `con.append`) added, so
each micro-batch is folded into cell statistics in the same transaction that stores it: the
batch and everything derived from it commit together, or roll back together.

The triggers below chain into a pipeline that runs on every insert into `pings`:

    pings ─fold_pings─▶ cell_minutes ─advance_clock─▶ stream_clock ─close_windows─▶ closed_windows
      └─live_counts─▶ cell_live                                    prune_state, prune_live ◀─┘

- `fold_pings` spreads each ping over its accuracy disk (`point_shares`) and appends one
  mergeable `point_partial` state per cell and minute to `cell_minutes`. Pings of windows
  the watermark has already passed are skipped.
- `live_counts` keeps a running ping count per cell for the open 5-minute windows (`MERGE`,
  since DuckDB 2.0 does not allow `ON CONFLICT DO UPDATE` in these triggers).
- `advance_clock` fires after every fold, even one that added no state, and moves the
  watermark in `stream_clock`: the latest event time of all stored pings (those without a
  usable position included) minus `LATENESS_MINUTES`, rounded down to a window boundary.
- `close_windows` fires on that update. Every window between the old and the new watermark
  closes: its minute states are merged (`h3_merge_partials`) into one row per cell in
  `closed_windows`. Windows close in order and once, so `closed_windows` is an outbox: a
  consumer reads rows with `seq` above the last one it saw (`TriggerPipeline.poll`).
- `prune_state` and `prune_live` fire on `closed_windows` and delete the minute states and
  live counts of closed windows, so the state stays bounded however long the feed runs.

The clock is a table rather than the last window in the outbox because a window can close
with no rows (a gap in the feed): a delayed ping must not reopen it.

What triggers do not give you: no timers (a window closes only when a later insert moves the
watermark), no `BEFORE`, `WHEN` or row-level `UPDATE` triggers, and no push to consumers (the
outbox is polled). A ping for a window that has already closed is stored in `pings` but
adds no state and is not emitted; `TriggerPipeline.late` counts such pings. A ping without a
usable position or speed adds to no cell's statistics, as in `points_to_cells`. To stay short, the
clock reads `max(ts)` over all of `pings` on every insert, a scan that grows with the table.

`python duckdb_triggers.py [path/to/dggs_stream.duckdb_extension]` runs a synthetic feed of
delivery vans. Needs `duckdb>=2.0`, `pyarrow` and the DuckDB extension built against the
v1.5.6 C API (`cargo build --release -p dggs_stream --lib --features duckdb-api-v1_5_6`, then
`package_extension --duckdb-version v1.5.6`; see docs/engines/duckdb.md). The path can also
come from `DGGS_STREAM_DUCKDB_EXTENSION`.
"""

from __future__ import annotations

import math
import os
import random
import sys
from datetime import datetime, timedelta
from typing import Iterator, List, Optional

import duckdb
import pyarrow as pa

RESOLUTION = 9  # H3 cells of about 0.1 km²
WINDOW_MINUTES = 5
LATENESS_MINUTES = 2  # pings up to this late still count towards their window

PING_SCHEMA = pa.schema(
    [
        ("device", pa.string()),
        ("ts", pa.timestamp("us")),
        ("lon", pa.float64()),
        ("lat", pa.float64()),
        ("accuracy_m", pa.float64()),
        ("speed", pa.float64()),
    ]
)

SCHEMA_SQL = f"""
CREATE TABLE pings (
    device VARCHAR, ts TIMESTAMP, lon DOUBLE, lat DOUBLE, accuracy_m DOUBLE, speed DOUBLE
);

-- One mergeable state per cell and minute and insert.
CREATE TABLE cell_minutes (cell UBIGINT, minute TIMESTAMP, partial_state BLOB);

-- The stream's clock, one row: the latest event time stored and the watermark rounded down
-- to a window boundary. Every window that ends at or before `closed_through` is closed.
CREATE TABLE stream_clock (id INTEGER PRIMARY KEY, max_ts TIMESTAMP, closed_through TIMESTAMP);
INSERT INTO stream_clock VALUES (1, '-infinity', '-infinity');

-- Running ping counts for the open windows.
CREATE TABLE cell_live (
    cell UBIGINT, window_start TIMESTAMP, pings DOUBLE, PRIMARY KEY (cell, window_start)
);

-- The outbox: one row per cell of every closed window, in `seq` order.
CREATE SEQUENCE closed_seq;
CREATE TABLE closed_windows (
    seq BIGINT DEFAULT nextval('closed_seq'),
    cell UBIGINT,
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    pings DOUBLE,
    mean_speed DOUBLE,
    stddev_speed DOUBLE,
    min_speed DOUBLE,
    max_speed DOUBLE
);

-- Pings of windows the watermark has already passed add no state. The clock is read before
-- this batch moves it, because it moves only further down this trigger's chain.
CREATE TRIGGER fold_pings AFTER INSERT ON pings
REFERENCING NEW TABLE AS batch FOR EACH STATEMENT
INSERT INTO cell_minutes
SELECT u.s.cell, time_bucket(INTERVAL 1 MINUTE, ts), point_partial(speed, u.s.fraction)
FROM batch, UNNEST(point_shares(lon, lat, {RESOLUTION}, accuracy_m)) AS u(s)
WHERE time_bucket(INTERVAL {WINDOW_MINUTES} MINUTE, ts)
      >= (SELECT closed_through FROM stream_clock)
GROUP BY ALL;

-- Live counts read the clock either before or after this batch moves it, as DuckDB does
-- not document the order of triggers on one table. Either way no count survives for a
-- closed window: one added before the close is pruned by it.
CREATE TRIGGER live_counts AFTER INSERT ON pings
REFERENCING NEW TABLE AS batch FOR EACH STATEMENT
MERGE INTO cell_live USING (
    SELECT u.s.cell AS cell,
           time_bucket(INTERVAL {WINDOW_MINUTES} MINUTE, ts) AS window_start,
           sum(u.s.fraction) AS pings
    FROM batch, UNNEST(point_shares(lon, lat, {RESOLUTION}, accuracy_m)) AS u(s)
    WHERE time_bucket(INTERVAL {WINDOW_MINUTES} MINUTE, ts)
          >= (SELECT closed_through FROM stream_clock)
    GROUP BY ALL
) d ON cell_live.cell = d.cell AND cell_live.window_start = d.window_start
WHEN MATCHED THEN UPDATE SET pings = cell_live.pings + d.pings
WHEN NOT MATCHED THEN INSERT VALUES (d.cell, d.window_start, d.pings);

-- Fires after every fold, also one that added no state, and takes the event time from all
-- stored pings, including those without usable coordinates.
CREATE TRIGGER advance_clock AFTER INSERT ON cell_minutes FOR EACH STATEMENT
UPDATE stream_clock SET
    max_ts = greatest(max_ts, coalesce((SELECT max(ts) FROM pings), max_ts)),
    closed_through = greatest(
        closed_through,
        coalesce(time_bucket(INTERVAL {WINDOW_MINUTES} MINUTE,
                             (SELECT max(ts) FROM pings) - INTERVAL {LATENESS_MINUTES} MINUTE),
                 closed_through));

-- The windows between the old and the new `closed_through` close, in order and once. A cell
-- whose pings carried no usable speed has no statistics and is left out, as in
-- `points_to_cells`.
CREATE TRIGGER close_windows AFTER UPDATE ON stream_clock
REFERENCING OLD TABLE AS old_clock NEW TABLE AS new_clock FOR EACH STATEMENT
INSERT INTO closed_windows
    (cell, window_start, window_end, pings, mean_speed, stddev_speed, min_speed, max_speed)
SELECT cell, window_start, window_start + INTERVAL {WINDOW_MINUTES} MINUTE,
       st.count, st.mean, st.stddev, st.min, st.max
FROM (
    SELECT cell, time_bucket(INTERVAL {WINDOW_MINUTES} MINUTE, minute) AS window_start,
           h3_merge_partials(partial_state) AS st
    FROM cell_minutes
    WHERE minute >= (SELECT closed_through FROM old_clock)
      AND minute < (SELECT closed_through FROM new_clock)
    GROUP BY ALL
)
WHERE st IS NOT NULL
ORDER BY window_start, cell;

-- A closed window's state is no longer needed. This fires after every close, also one that
-- emitted no rows.
CREATE TRIGGER prune_state AFTER INSERT ON closed_windows FOR EACH STATEMENT
DELETE FROM cell_minutes WHERE minute < (SELECT closed_through FROM stream_clock);
"""

# DuckDB 2.0 allows one statement per trigger body, so the live counts are pruned by a
# second trigger on the same table.
PRUNE_LIVE_SQL = """
CREATE TRIGGER prune_live AFTER INSERT ON closed_windows FOR EACH STATEMENT
DELETE FROM cell_live WHERE window_start < (SELECT closed_through FROM stream_clock);
"""


def connect(extension: str, database: str = ":memory:") -> duckdb.DuckDBPyConnection:
    """A connection with the extension loaded and the tables and triggers created."""
    con = duckdb.connect(database, config={"allow_unsigned_extensions": "true"})
    con.execute(f"LOAD '{extension}'")
    con.execute(SCHEMA_SQL)
    con.execute(PRUNE_LIVE_SQL)
    return con


class TriggerPipeline:
    """Push micro-batches of pings in; poll closed windows out.

    Each `push` is one `INSERT`, so one transaction: the pings, their minute states, any
    windows they close and the pruning all commit together. `poll` returns the closed-window
    rows added since the previous poll, in order.
    """

    def __init__(self, con: duckdb.DuckDBPyConnection):
        self.con = con
        self.last_seq = 0
        self.late = 0

    def push(self, batch: pa.Table) -> None:
        # Pings of windows the watermark has already passed are counted before they are stored.
        self.late += self.con.execute(
            f"""
            SELECT count(*) FROM batch
            WHERE time_bucket(INTERVAL {WINDOW_MINUTES} MINUTE, ts)
                  < (SELECT closed_through FROM stream_clock)
            """
        ).fetchall()[0][0]
        self.con.execute("INSERT INTO pings SELECT * FROM batch")

    def poll(self) -> pa.Table:
        out = self.con.sql(
            "SELECT * FROM closed_windows WHERE seq > $1 ORDER BY seq", params=[self.last_seq]
        ).to_arrow_table()
        if out.num_rows:
            self.last_seq = out.column("seq")[-1].as_py()
        return out

    def live(self, top: int = 5) -> list:
        """The busiest cells of the open windows so far."""
        return self.con.execute(
            "SELECT cell, window_start, pings FROM cell_live ORDER BY pings DESC, cell LIMIT ?",
            [top],
        ).fetchall()


def synthetic_pings(
    vans: int = 12,
    minutes: int = 40,
    batch_seconds: int = 30,
    late_fraction: float = 0.02,
    seed: int = 7,
) -> Iterator[pa.Table]:
    """Delivery vans driving loops around central San Francisco, one ping each every 10 s,
    delivered in batches of `batch_seconds`. A few pings arrive one batch late,
    `late_fraction` of them arrive long after their window has closed, and about 3% have no
    position fix and 3% no speed."""
    rng = random.Random(seed)
    start = datetime(2026, 12, 18, 9, 0)
    centers = [(-122.42 + rng.uniform(-0.02, 0.02), 37.77 + rng.uniform(-0.02, 0.02))
               for _ in range(vans)]
    held: List[dict] = []  # delayed pings: (deliver_at_batch, row)
    batches = minutes * 60 // batch_seconds
    for b in range(batches + 20):
        rows = [r for at, r in held if at == b]
        held = [(at, r) for at, r in held if at != b]
        if b < batches:
            for t in range(b * batch_seconds, (b + 1) * batch_seconds, 10):
                for v, (cx, cy) in enumerate(centers):
                    angle = t / 600 * 2 * math.pi + v
                    row = {
                        "device": f"van-{v:02d}",
                        "ts": start + timedelta(seconds=t),
                        "lon": cx + 0.004 * math.cos(angle),
                        "lat": cy + 0.003 * math.sin(angle),
                        "accuracy_m": rng.choice([None, 5.0, 15.0, 40.0]),
                        "speed": max(0.0, rng.gauss(8.0, 3.0)),
                    }
                    if rng.random() < 0.03:  # no fix: the ping still moves the clock
                        row["lon"] = row["lat"] = None
                    elif rng.random() < 0.03:  # no speed reading
                        row["speed"] = None
                    u = rng.random()
                    if u < late_fraction:
                        held.append((b + 20, row))  # 10 minutes late: its window has closed
                    elif u < 0.1:
                        held.append((b + 1, row))  # within the allowed lateness
                    else:
                        rows.append(row)
        if rows:
            yield pa.Table.from_pylist(rows, schema=PING_SCHEMA)


def main(extension: Optional[str] = None) -> None:
    extension = extension or os.environ.get("DGGS_STREAM_DUCKDB_EXTENSION")
    if not extension:
        sys.exit("usage: python duckdb_triggers.py path/to/dggs_stream.duckdb_extension "
                 "(or set DGGS_STREAM_DUCKDB_EXTENSION)")
    con = connect(extension)
    pipeline = TriggerPipeline(con)
    for i, batch in enumerate(synthetic_pings()):
        pipeline.push(batch)
        closed = pipeline.poll()
        if closed.num_rows:
            ends = sorted(set(closed.column("window_end").to_pylist()))
            print(f"batch {i:3d}: closed {closed.num_rows:3d} cell rows of window(s) ending "
                  + ", ".join(e.strftime("%H:%M") for e in ends))
        if i % 20 == 0:
            print(f"batch {i:3d}: busiest open cells {[(f'{c:x}', round(n, 1)) for c, _, n in pipeline.live(3)]}")
    state = con.execute("SELECT count(*) FROM cell_minutes").fetchall()[0][0]
    total = con.execute("SELECT count(*) FROM closed_windows").fetchall()[0][0]
    print(f"{total} closed cell-window rows; {state} minute states still held; "
          f"{pipeline.late} pings arrived after their window closed")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else None)
