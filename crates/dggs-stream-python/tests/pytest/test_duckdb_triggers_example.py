"""
Tests of the DuckDB 2.0 trigger example (examples/streaming/duckdb_triggers.py): every
closed window equals `points_to_cells` over the pings that arrived before it closed, each
window closes once and in order, a rolled-back insert leaves no trace, and the state the
triggers keep stays bounded.

Needs `duckdb>=2.0` and the DuckDB extension built against the v1.5.6 C API, given by
`DGGS_STREAM_DUCKDB_EXTENSION` (CI's pytest job builds and packages it); skipped otherwise.
"""

from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pytest

pa = pytest.importorskip("pyarrow")
duckdb = pytest.importorskip("duckdb")
EXTENSION = os.environ.get("DGGS_STREAM_DUCKDB_EXTENSION")
if int(duckdb.__version__.split(".")[0]) < 2 or not EXTENSION:
    pytest.skip("needs duckdb>=2.0 and DGGS_STREAM_DUCKDB_EXTENSION", allow_module_level=True)

import dggs_stream  # noqa: E402

EXAMPLES = Path(__file__).resolve().parents[4] / "examples" / "streaming"
sys.path.insert(0, str(EXAMPLES))

import duckdb_triggers as dt  # noqa: E402

EXACT = ("h3_index", "count", "min", "max")
ROUNDED = ("mean", "stddev")


def window_of(ts):
    return ts.replace(minute=ts.minute - ts.minute % dt.WINDOW_MINUTES, second=0, microsecond=0)


def closed_through(con):
    """The watermark's window boundary, None before any window has closed."""
    return con.execute(
        "SELECT nullif(closed_through, '-infinity'::TIMESTAMP) FROM stream_clock"
    ).fetchall()[0][0]


@pytest.fixture(scope="module")
def run():
    """The synthetic feed pushed through the triggers. Records the pings that reached each
    window before it closed, the most minute states held at once and, through one more
    trigger, how many minute states were inserted in all."""
    con = dt.connect(EXTENSION)
    con.execute(
        """
        CREATE TABLE folded (n BIGINT);
        CREATE TRIGGER count_folded AFTER INSERT ON cell_minutes
        REFERENCING NEW TABLE AS added FOR EACH STATEMENT
        INSERT INTO folded SELECT count(*) FROM added;
        """
    )
    pipeline = dt.TriggerPipeline(con)
    on_time, emitted, most_state = {}, [], 0
    for batch in dt.synthetic_pings():
        closed = closed_through(con)
        for row in batch.to_pylist():
            if closed is None or window_of(row["ts"]) >= closed:
                on_time.setdefault(window_of(row["ts"]), []).append(row)
        pipeline.push(batch)
        emitted.append(pipeline.poll())
        after = con.execute("SELECT count(*) FROM cell_minutes").fetchall()[0][0]
        most_state = max(most_state, after)
    return con, pipeline, on_time, pa.concat_tables(emitted), most_state


def batch_result(rows):
    table = pa.Table.from_pylist(rows, schema=dt.PING_SCHEMA)
    out = dggs_stream.points_to_cells(
        table, dt.RESOLUTION, value="speed", accuracy="accuracy_m"
    )
    return out.sort_by("h3_index")


def test_every_closed_window_equals_a_batch_run(run):
    con, _, on_time, emitted, _ = run
    assert len(set(emitted.column("window_start").to_pylist())) >= 7
    for start in sorted(w for w in on_time if w < closed_through(con)):
        got = con.sql(
            """
            SELECT cell AS h3_index, pings AS count, min_speed AS min, max_speed AS max,
                   mean_speed AS mean, stddev_speed AS stddev
            FROM closed_windows WHERE window_start = $1 ORDER BY cell
            """,
            params=[start],
        ).to_arrow_table()
        want = batch_result(on_time[start])
        assert got.num_rows == want.num_rows, start
        for name in EXACT:
            g, w = got.column(name).to_pylist(), want.column(name).to_pylist()
            if name == "count":
                assert g == pytest.approx(w, rel=1e-12), (start, name)
            else:
                assert g == w, (start, name)
        for name in ROUNDED:
            assert got.column(name).to_pylist() == pytest.approx(
                want.column(name).to_pylist(), rel=1e-9, abs=1e-12
            ), (start, name)


def test_windows_close_once_in_order_and_the_outbox_is_complete(run):
    con, _, _, emitted, _ = run
    assert emitted.column("seq").to_pylist() == sorted(emitted.column("seq").to_pylist())
    starts = emitted.column("window_start").to_pylist()
    assert starts == sorted(starts)
    total = con.execute("SELECT count(*) FROM closed_windows").fetchall()[0][0]
    assert emitted.num_rows == total
    dupes = con.execute(
        "SELECT count(*) FROM (SELECT cell, window_start FROM closed_windows GROUP BY ALL HAVING count(*) > 1)"
    ).fetchall()[0][0]
    assert dupes == 0


def test_late_pings_are_counted_and_not_emitted(run):
    con, pipeline, on_time, _, _ = run
    stored = con.execute("SELECT count(*) FROM pings").fetchall()[0][0]
    assert pipeline.late > 0
    assert stored == sum(len(r) for r in on_time.values()) + pipeline.late


def test_state_stays_bounded(run):
    con, _, _, _, most_state = run
    inserted = con.execute("SELECT sum(n) FROM folded").fetchall()[0][0]
    # Minute states of about two windows at a time, not of the whole 40-minute feed.
    assert most_state < inserted / 3
    last_end = con.execute("SELECT max(window_end) FROM closed_windows").fetchall()[0][0]
    live_old = con.execute(
        "SELECT count(*) FROM cell_live WHERE window_start < ?", [last_end]
    ).fetchall()[0][0]
    assert live_old == 0


def test_a_rolled_back_insert_leaves_no_trace():
    con = dt.connect(EXTENSION)
    pipeline = dt.TriggerPipeline(con)
    batches = list(dt.synthetic_pings(minutes=20, late_fraction=0.0))
    for batch in batches[:16]:
        pipeline.push(batch)
    tables = ("pings", "cell_minutes", "cell_live", "closed_windows")
    before = {t: con.execute(f"SELECT count(*) FROM {t}").fetchall()[0][0] for t in tables}
    con.execute("BEGIN")
    for batch in batches[16:]:
        pipeline.push(batch)
    assert con.execute("SELECT count(*) FROM closed_windows").fetchall()[0][0] > before["closed_windows"]
    con.execute("ROLLBACK")
    after = {t: con.execute(f"SELECT count(*) FROM {t}").fetchall()[0][0] for t in tables}
    assert after == before


def test_triggers_fire_on_append_and_on_a_reopened_database(tmp_path):
    path = str(tmp_path / "feed.duckdb")
    con = dt.connect(EXTENSION, path)
    con.close()
    con = duckdb.connect(path, config={"allow_unsigned_extensions": "true"})
    con.execute(f"LOAD '{EXTENSION}'")
    pipeline = dt.TriggerPipeline(con)
    batch = next(dt.synthetic_pings())
    try:
        con.append("pings", batch.to_pandas())  # the appender fires the triggers too
    except ImportError:  # no pandas
        pipeline.push(batch)
    assert con.execute("SELECT count(*) FROM cell_minutes").fetchall()[0][0] > 0
    located = batch.num_rows - batch.column("lon").null_count
    assert con.execute("SELECT sum(pings) FROM cell_live").fetchall()[0][0] == pytest.approx(located)



BASE = datetime(2026, 12, 18, 9, 0)


def pings(*rows):
    """A batch of pings given as (minutes after 09:00, lon, lat, speed)."""
    return pa.Table.from_pylist(
        [
            {"device": "van", "ts": BASE + timedelta(minutes=m), "lon": lon, "lat": lat,
             "accuracy_m": None, "speed": speed}
            for m, lon, lat, speed in rows
        ],
        schema=dt.PING_SCHEMA,
    )


def closed_rows(con):
    return con.execute(
        "SELECT window_start, cell, pings FROM closed_windows ORDER BY seq"
    ).fetchall()


def test_a_window_the_watermark_passed_while_empty_stays_closed():
    con = dt.connect(EXTENSION)
    pipeline = dt.TriggerPipeline(con)
    pipeline.push(pings((0, -122.42, 37.77, 5.0)))
    pipeline.push(pings((18, -122.42, 37.77, 5.0)))  # watermark 09:16: 09:05-09:10 has passed
    pipeline.push(pings((6, -122.42, 37.77, 5.0)))  # so this ping is late
    assert pipeline.late == 1
    assert {w for w, _, _ in closed_rows(con)} == {BASE}
    held = con.execute(
        "SELECT count(*) FROM cell_minutes WHERE minute < ?", [BASE + timedelta(minutes=15)]
    ).fetchall()[0][0]
    assert held == 0


def test_pings_without_a_fix_move_the_watermark():
    con = dt.connect(EXTENSION)
    pipeline = dt.TriggerPipeline(con)
    pipeline.push(pings((0, -122.42, 37.77, 5.0)))
    pipeline.push(pings((8, None, None, 5.0)))  # watermark 09:06 closes 09:00-09:05
    assert [n for _, _, n in closed_rows(con)] == [1.0]
    pipeline.push(pings((1, -122.42, 37.77, 5.0)))
    assert pipeline.late == 1
    assert [n for _, _, n in closed_rows(con)] == [1.0]


def test_cells_without_a_speed_reading_are_left_out():
    con = dt.connect(EXTENSION)
    pipeline = dt.TriggerPipeline(con)
    batch = pings((0, -122.42, 37.77, None), (1, -122.30, 37.80, 3.0))
    pipeline.push(batch)
    pipeline.push(pings((8, -122.42, 37.77, 5.0)))
    want = batch_result(batch.to_pylist())
    assert want.num_rows == 1
    assert [(c, n) for _, c, n in closed_rows(con)] == [
        (want.column("h3_index")[0].as_py(), 1.0)
    ]
