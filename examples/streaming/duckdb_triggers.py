"""
Windowed cell statistics from a live feed with DuckDB 2.0 triggers, without a stream processor.

DuckDB 2.0 runs triggers inside the writer's transaction. A statement-level trigger with
`REFERENCING NEW TABLE AS batch` sees every row one `INSERT` (or `con.append`) added, so
each micro-batch is folded into cell statistics in the same transaction that stores it: the
batch and everything derived from it commit together, or roll back together.

The triggers below chain into a pipeline that runs on every insert into `pings`:

    pings ──fold_pings──▶ cell_minutes ──close_windows──▶ closed_windows ──prune_state──▶ (DELETE)
      └────live_counts──▶ cell_live

- `fold_pings` spreads each ping over its accuracy disk (`point_shares`) and appends one
  mergeable `point_partial` state per cell and minute to `cell_minutes`. Pings of windows
  that have already closed are skipped.
- `live_counts` keeps a running ping count per cell for the open 5-minute windows (`MERGE`,
  since DuckDB 2.0 does not allow `ON CONFLICT DO UPDATE` in these triggers).
- `close_windows` fires on `cell_minutes`. Once the watermark (the latest event time seen,
  minus `LATENESS`) passes the end of a 5-minute window, it merges that window's minute
  states (`h3_merge_partials`) into one row per cell in `closed_windows`. Windows close in
  order and once, so `closed_windows` is an outbox: a consumer reads rows with `seq` above
  the last one it saw (`TriggerPipeline.poll`).
- `prune_state` fires on `closed_windows` and deletes the minute states and live counts of
  windows that just closed, so the state stays bounded however long the feed runs.

What triggers do not give you: no timers (a window closes only when a later insert moves the
watermark), no `BEFORE`, `WHEN` or row-level `UPDATE` triggers, and no push to consumers (the
outbox is polled). A ping for a window that has already closed is stored in `pings` but
adds no state and is not emitted; `TriggerPipeline.late` counts such pings.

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

-- One mergeable state per cell and minute and insert; max_ts carries the event time.
CREATE TABLE cell_minutes (
    cell UBIGINT, minute TIMESTAMP, partial_state BLOB, max_ts TIMESTAMP
);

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

CREATE TRIGGER fold_pings AFTER INSERT ON pings
REFERENCING NEW TABLE AS batch FOR EACH STATEMENT
INSERT INTO cell_minutes
SELECT u.s.cell,
       time_bucket(INTERVAL 1 MINUTE, ts),
       point_partial(speed, u.s.fraction),
       max(ts)
FROM batch, UNNEST(point_shares(lon, lat, {RESOLUTION}, accuracy_m)) AS u(s)
-- Late pings of windows that have already closed add no state.
WHERE time_bucket(INTERVAL {WINDOW_MINUTES} MINUTE, ts)
      > (SELECT coalesce(max(window_start), '-infinity'::TIMESTAMP) FROM closed_windows)
GROUP BY ALL;

CREATE TRIGGER live_counts AFTER INSERT ON pings
REFERENCING NEW TABLE AS batch FOR EACH STATEMENT
MERGE INTO cell_live USING (
    SELECT u.s.cell AS cell,
           time_bucket(INTERVAL {WINDOW_MINUTES} MINUTE, ts) AS window_start,
           sum(u.s.fraction) AS pings
    FROM batch, UNNEST(point_shares(lon, lat, {RESOLUTION}, accuracy_m)) AS u(s)
    WHERE time_bucket(INTERVAL {WINDOW_MINUTES} MINUTE, ts)
          > (SELECT coalesce(max(window_start), '-infinity'::TIMESTAMP) FROM closed_windows)
    GROUP BY ALL
) d ON cell_live.cell = d.cell AND cell_live.window_start = d.window_start
WHEN MATCHED THEN UPDATE SET pings = cell_live.pings + d.pings
WHEN NOT MATCHED THEN INSERT VALUES (d.cell, d.window_start, d.pings);

-- Windows close in order: every window after the last closed one whose end the watermark
-- has passed. A late cell of an already closed window is never emitted.
CREATE TRIGGER close_windows AFTER INSERT ON cell_minutes FOR EACH STATEMENT
INSERT INTO closed_windows
    (cell, window_start, window_end, pings, mean_speed, stddev_speed, min_speed, max_speed)
SELECT cell, window_start, window_start + INTERVAL {WINDOW_MINUTES} MINUTE,
       st.count, st.mean, st.stddev, st.min, st.max
FROM (
    SELECT cell, window_start, h3_merge_partials(partial_state) AS st
    FROM (
        SELECT cell, time_bucket(INTERVAL {WINDOW_MINUTES} MINUTE, minute) AS window_start,
               partial_state
        FROM cell_minutes
    )
    WHERE window_start + INTERVAL {WINDOW_MINUTES} MINUTE
              <= (SELECT max(max_ts) FROM cell_minutes) - INTERVAL {LATENESS_MINUTES} MINUTE
      AND window_start > (SELECT coalesce(max(window_start), '-infinity'::TIMESTAMP)
                          FROM closed_windows)
    GROUP BY cell, window_start
)
ORDER BY window_start, cell;

-- A closed window's state is no longer needed.
CREATE TRIGGER prune_state AFTER INSERT ON closed_windows
REFERENCING NEW TABLE AS closed FOR EACH STATEMENT
DELETE FROM cell_minutes WHERE minute < (SELECT max(window_end) FROM closed);
"""

# DuckDB 2.0 allows one statement per trigger body, so the live counts are pruned by a
# second trigger on the same table.
PRUNE_LIVE_SQL = """
CREATE TRIGGER prune_live AFTER INSERT ON closed_windows
REFERENCING NEW TABLE AS closed FOR EACH STATEMENT
DELETE FROM cell_live WHERE window_start < (SELECT max(window_end) FROM closed);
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
        # Pings for a window that has already closed are counted before they are stored.
        self.late += self.con.execute(
            f"""
            SELECT count(*) FROM batch
            WHERE time_bucket(INTERVAL {WINDOW_MINUTES} MINUTE, ts)
                  <= (SELECT max(window_start) FROM closed_windows)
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
    delivered in batches of `batch_seconds`. A few pings arrive one batch late, and
    `late_fraction` of them arrive long after their window has closed."""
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
