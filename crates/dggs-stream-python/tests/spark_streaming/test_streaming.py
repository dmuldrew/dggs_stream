"""Structured Streaming tests for `dggs_stream.spark`.

Runs on plain PySpark (3.5 or 4.x, no Apache Sedona) with the `spark` session fixture
from `conftest.py`, and checks every windowed output against `dggs_stream.points_to_cells`.
CI runs it on Spark 4.0 in the `sedona-spark` job, and on 3.5 and the latest 4.x in
`python-pytest`.
"""

from __future__ import annotations

import json
import random

import pyarrow as pa
import pyspark
import pytest

import dggs_stream
import dggs_stream.spark as spark_dggs

# `stream_points_to_cells` needs Spark 4.0 (see its docstring); the rest also runs on 3.5.
_VERSION = tuple(int(part) for part in pyspark.__version__.split(".")[:2])
_SPARK4 = _VERSION >= (4, 0)
requires_spark4 = pytest.mark.skipif(not _SPARK4, reason="stream_points_to_cells needs PySpark 4.0+")

_PING_DDL = "ts BIGINT, lon DOUBLE, lat DOUBLE, speed DOUBLE, acc DOUBLE"
_T0 = 1_767_225_600_000


def _generate_pings(n: int = 400, *, minutes: float = 3.0, seed: int = 11) -> list[dict]:
    rng = random.Random(seed)
    span = minutes * 60_000
    rows = []
    for i in range(n):
        ts = _T0 + int(i * span / n) + rng.randint(-2_000, 2_000)
        rows.append(
            {
                "ts": ts,
                "lon": 2.25 + rng.uniform(0, 0.2),
                "lat": 48.80 + rng.uniform(0, 0.12),
                "speed": round(rng.gauss(10.0, 3.0), 4),
                "acc": rng.choice([15.0, 120.0]),
            }
        )
    return rows


def _arrow_from_rows(rows: list[dict]) -> pa.Table:
    return pa.table(
        {
            "ts": pa.array([r["ts"] for r in rows], type=pa.int64()),
            "lon": pa.array([r["lon"] for r in rows], type=pa.float64()),
            "lat": pa.array([r["lat"] for r in rows], type=pa.float64()),
            "speed": pa.array([r["speed"] for r in rows], type=pa.float64()),
            "acc": pa.array([r["acc"] for r in rows], type=pa.float64()),
        }
    )


def _rows_by_key(rows, cols: tuple[str, ...]) -> dict[tuple[int, int, int], dict[str, float]]:
    out = {}
    for r in rows:
        w = int(r["window_start"])
        res = int(r["resolution"])
        cell = int(r["h3_index"]) % (1 << 64)
        out[(w, res, cell)] = {c: float(r[c]) for c in cols}
    return out


def _ref_by_key(table: pa.Table, cols: tuple[str, ...]) -> dict[tuple[int, int, int], dict[str, float]]:
    w_list = table.column("window_start").to_pylist()
    r_list = table.column("resolution").to_pylist()
    c_list = table.column("h3_index").to_pylist()
    stat_cols = {c: table.column(c).to_pylist() for c in cols}
    out = {}
    for i in range(table.num_rows):
        out[(int(w_list[i]), int(r_list[i]), int(c_list[i]))] = {
            c: float(stat_cols[c][i]) for c in cols
        }
    return out


@pytest.fixture(autouse=True)
def _rocksdb_conf(spark):
    prev_provider = spark.conf.get("spark.sql.streaming.stateStore.providerClass", "")
    prev_tz = spark.conf.get("spark.sql.session.timeZone", "UTC")
    spark_dggs.configure_streaming(spark)
    try:
        yield
    finally:
        if prev_provider:
            spark.conf.set("spark.sql.streaming.stateStore.providerClass", prev_provider)
        else:
            spark.conf.unset("spark.sql.streaming.stateStore.providerClass")
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_splitmix64_shards_spreads_h3_cells():
    import numpy as np

    cells = np.array(
        [
            dggs_stream.lonlat_to_cell(2.25 + 0.01 * i, 48.80 + 0.008 * i, 9)
            for i in range(64)
        ],
        dtype=np.uint64,
    )
    shards = spark_dggs._splitmix64_shards(cells, 16)
    assert shards.dtype == np.int32
    assert len(set(shards.tolist())) > 8


def test_plain_windowed_points_batch_and_stream_match_reference(spark, tmp_path):
    rows = _generate_pings(300, minutes=3.0, seed=17)
    ref = dggs_stream.points_to_cells(
        _arrow_from_rows(rows),
        [9],
        value="speed",
        time="ts",
        window=60_000,
        allowed_lateness=10_000,
    )
    want = _ref_by_key(ref, ("count", "sum", "mean", "min", "max"))

    in_dir = tmp_path / "plain_in"
    in_dir.mkdir()
    for part_idx, sl in enumerate((rows[:150], rows[150:])):
        (in_dir / f"part-{part_idx}.ndjson").write_text(
            "\n".join(json.dumps(r) for r in sl) + "\n"
        )

    batch_df = spark.read.schema(_PING_DDL).json(str(in_dir))
    batch_out = spark_dggs.plain_windowed_points(batch_df, resolution=9).collect()
    got_batch = _rows_by_key(batch_out, ("count", "sum", "mean", "min", "max"))
    assert got_batch.keys() == want.keys()
    for k, exp in want.items():
        for stat, val in exp.items():
            assert got_batch[k][stat] == pytest.approx(val, rel=1e-9, abs=1e-9)

    out_dir = tmp_path / "plain_out"
    ckpt_dir = tmp_path / "plain_ckpt"
    stream_df = spark.readStream.schema(_PING_DDL).json(str(in_dir))
    plain_s = spark_dggs.plain_windowed_points(stream_df, resolution=9)
    q = (
        plain_s.writeStream.format("parquet")
        .option("path", str(out_dir))
        .option("checkpointLocation", str(ckpt_dir))
        .outputMode("append")
        .trigger(availableNow=True)
        .start()
    )
    q.awaitTermination()

    # Append a ping 10 minutes later so the watermark closes all prior windows.
    (in_dir / "part-9-sentinel.ndjson").write_text(
        json.dumps({"ts": _T0 + 10 * 60_000, "lon": 2.30, "lat": 48.85, "speed": 1.0, "acc": 15.0}) + "\n"
    )
    q2 = (
        plain_s.writeStream.format("parquet")
        .option("path", str(out_dir))
        .option("checkpointLocation", str(ckpt_dir))
        .outputMode("append")
        .trigger(availableNow=True)
        .start()
    )
    q2.awaitTermination()

    got_stream = _rows_by_key(spark.read.parquet(str(out_dir)).collect(), ("count", "sum", "mean", "min", "max"))
    assert got_stream.keys() == want.keys()
    for k, exp in want.items():
        for stat, val in exp.items():
            assert got_stream[k][stat] == pytest.approx(val, rel=1e-9, abs=1e-9)


def test_plain_windowed_points_skips_non_finite_values(spark):
    values = [1.0, float("inf"), 3.0, float("-inf"), float("nan"), None]
    rows = [{"ts": _T0 + i, "lon": 2.35, "lat": 48.85, "speed": v, "acc": 15.0} for i, v in enumerate(values)]
    # A cell with only non-finite values has nothing to report.
    rows += [{"ts": _T0, "lon": 2.45, "lat": 48.85, "speed": v, "acc": 15.0} for v in (float("inf"), float("nan"))]
    cols = ("count", "sum", "mean", "min", "max")
    ref = dggs_stream.points_to_cells(_arrow_from_rows(rows), [9], value="speed", time="ts", window=60_000)
    want = _ref_by_key(ref, cols)
    assert [tuple(stats[c] for c in cols) for stats in want.values()] == [(2.0, 4.0, 2.0, 1.0, 3.0)]

    df = spark.createDataFrame([(r["ts"], r["lon"], r["lat"], r["speed"], r["acc"]) for r in rows], _PING_DDL)
    assert _rows_by_key(spark_dggs.plain_windowed_points(df, resolution=9).collect(), cols) == want


def test_points_to_partials_and_merge_windowed_partials_match_reference(spark, tmp_path):
    rows = _generate_pings(350, minutes=3.0, seed=23)
    ref = dggs_stream.points_to_cells(
        _arrow_from_rows(rows),
        [7, 9],
        value="speed",
        accuracy="acc",
        quantiles="p50,p90",
        time="ts",
        window=60_000,
        allowed_lateness=10_000,
    )
    cols = ("count", "sum", "mean", "min", "max", "p50", "p90")
    want = _ref_by_key(ref, cols)

    in_dir = tmp_path / "batch_in"
    in_dir.mkdir()
    (in_dir / "pings.ndjson").write_text("\n".join(json.dumps(r) for r in rows) + "\n")

    raw_batch = spark.read.schema(_PING_DDL).json(str(in_dir))
    partials = spark_dggs.points_to_partials(
        raw_batch,
        (7, 9),
        value="speed",
        accuracy="acc",
        quantiles="p50,p90",
        time="ts",
        window_ms=60_000,
        merge_shards=8,
    )
    merged = spark_dggs.merge_windowed_partials(
        partials,
        value="speed",
        quantiles="p50,p90",
        resolutions=(7, 9),
    )
    got = _rows_by_key(merged.collect(), cols)
    assert got.keys() == want.keys()
    for k, exp in want.items():
        for stat, val in exp.items():
            assert got[k][stat] == pytest.approx(val, rel=1e-7, abs=1e-9)


@requires_spark4
def test_stream_points_to_cells_rocksdb_multi_microbatch_and_late_data(spark, tmp_path):
    rows = _generate_pings(400, minutes=3.0, seed=31)
    # Sort into two micro-batches with an hour gap only at the end to flush timers cleanly.
    rows.sort(key=lambda r: r["ts"])
    ref = dggs_stream.points_to_cells(
        _arrow_from_rows(rows),
        [7, 9],
        value="speed",
        accuracy="acc",
        quantiles="p50,p90",
        time="ts",
        window=60_000,
        allowed_lateness=10_000,
    )
    cols = ("count", "mean", "p50", "p90")
    want = _ref_by_key(ref, cols)

    in_dir = tmp_path / "stream_in"
    out_dir = tmp_path / "stream_out"
    ckpt_dir = tmp_path / "stream_ckpt"
    in_dir.mkdir()

    # Trigger 1: first half of pings
    (in_dir / "batch-001.ndjson").write_text("\n".join(json.dumps(r) for r in rows[:200]) + "\n")

    raw = spark.readStream.schema(_PING_DDL).json(str(in_dir))
    stream_out = spark_dggs.stream_points_to_cells(
        raw,
        (7, 9),
        value="speed",
        accuracy="acc",
        quantiles="p50,p90",
        time="ts",
        window_ms=60_000,
        allowed_lateness_ms=10_000,
        merge_shards=8,
    )

    def _run_once():
        q = (
            stream_out.writeStream.format("parquet")
            .option("path", str(out_dir))
            .option("checkpointLocation", str(ckpt_dir))
            .outputMode("append")
            .trigger(availableNow=True)
            .start()
        )
        q.awaitTermination()

    _run_once()

    # Trigger 2: second half of pings
    (in_dir / "batch-002.ndjson").write_text("\n".join(json.dumps(r) for r in rows[200:]) + "\n")
    _run_once()

    # Trigger 3: advance watermark +10 min to expire & merge all open timers.
    (in_dir / "batch-003-sentinel.ndjson").write_text(
        json.dumps({"ts": _T0 + 10 * 60_000, "lon": 2.30, "lat": 48.85, "speed": 1.0, "acc": 15.0}) + "\n"
    )
    _run_once()

    # Trigger 4: inject a very late record from before window closure; watermark must drop it.
    (in_dir / "batch-004-late.ndjson").write_text(
        json.dumps({"ts": _T0 + 1_000, "lon": 2.30, "lat": 48.85, "speed": 999.0, "acc": 15.0}) + "\n"
    )
    _run_once()

    got = _rows_by_key(spark.read.parquet(str(out_dir)).collect(), cols)
    assert got.keys() == want.keys()
    for k, exp in want.items():
        for stat, val in exp.items():
            assert got[k][stat] == pytest.approx(val, rel=1e-7, abs=1e-9)


@requires_spark4
def test_stream_points_to_cells_keeps_the_window_that_starts_at_0(spark, tmp_path):
    rows = [dict(r, ts=max(r["ts"] - _T0, 0)) for r in _generate_pings(200, minutes=2.0, seed=5)]
    rows.sort(key=lambda r: r["ts"])
    rows[0]["ts"] = 0
    in_dir, out_dir = tmp_path / "in", tmp_path / "out"
    in_dir.mkdir()
    stream_out = spark_dggs.stream_points_to_cells(
        spark.readStream.schema(_PING_DDL).json(str(in_dir)),
        8,
        value="speed",
        time="ts",
        window_ms=60_000,
        allowed_lateness_ms=10_000,
        merge_shards=2,
    )
    sentinel = [{"ts": 10 * 60_000, "lon": 2.30, "lat": 48.85, "speed": 1.0, "acc": 15.0}]
    # The first trigger holds a single ping, at exactly 0 ms.
    for i, batch in enumerate([rows[:1], rows[1:120], rows[120:], sentinel]):
        (in_dir / f"batch-{i}.ndjson").write_text("\n".join(json.dumps(r) for r in batch) + "\n")
        (
            stream_out.writeStream.format("parquet")
            .option("path", str(out_dir))
            .option("checkpointLocation", str(tmp_path / "ckpt"))
            .outputMode("append")
            .trigger(availableNow=True)
            .start()
            .awaitTermination()
        )

    cols = ("count", "mean")
    ref = dggs_stream.points_to_cells(_arrow_from_rows(rows), [8], value="speed", time="ts", window=60_000)
    want = _ref_by_key(ref, cols)
    assert {key[0] for key in want} >= {0, 60_000}
    got = _rows_by_key(spark.read.parquet(str(out_dir)).collect(), cols)
    assert got.keys() == want.keys()
    for key, expected in want.items():
        assert got[key] == pytest.approx(expected, rel=1e-7, abs=1e-9)


@requires_spark4
@pytest.mark.parametrize("start", [0, _T0])
def test_stream_points_to_cells_closes_a_window_exactly_at_its_cutoff(spark, tmp_path, start):
    """A window closes, and is emitted, once the latest point is a window plus the allowed
    lateness past its start; a point for it after that changes nothing."""
    in_dir, out_dir = tmp_path / "in", tmp_path / "out"
    in_dir.mkdir()
    stream_out = spark_dggs.stream_points_to_cells(
        spark.readStream.schema(_PING_DDL).json(str(in_dir)),
        8,
        value="speed",
        time="ts",
        window_ms=60_000,
        allowed_lateness_ms=10_000,
        merge_shards=1,
    )
    emitted = []
    for i, (ts, speed) in enumerate([(10_000, 5.0), (69_999, 1.0), (30_000, 7.0), (70_000, 1.0), (30_000, 99.0)]):
        ping = {"ts": start + ts, "lon": 2.30, "lat": 48.85, "speed": speed, "acc": 15.0}
        (in_dir / f"batch-{i}.ndjson").write_text(json.dumps(ping) + "\n")
        (
            stream_out.writeStream.format("parquet")
            .option("path", str(out_dir))
            .option("checkpointLocation", str(tmp_path / "ckpt"))
            .outputMode("append")
            .trigger(availableNow=True)
            .start()
            .awaitTermination()
        )
        rows = spark.read.schema(stream_out.schema).parquet(str(out_dir)).collect()
        emitted.append([(r["window_start"] - start, r["count"], r["mean"]) for r in rows])
    closed = [(0, 2.0, 6.0)]
    assert emitted == [[], [], [], closed, closed]


@requires_spark4
@pytest.mark.parametrize("change", [{}, {"merge_shards": 3}, {"window_ms": 30_000}])
def test_stream_points_to_cells_refuses_a_checkpoint_with_another_layout(spark, tmp_path, change):
    """Open windows are saved per window start and shard: another `merge_shards` or
    `window_ms` would return their cells in partial rows."""
    in_dir, out_dir = tmp_path / "in", tmp_path / "out"
    in_dir.mkdir()
    pings = sorted((r for r in _generate_pings(400, minutes=1.0, seed=3)), key=lambda r: r["ts"])
    sentinel = [{"ts": _T0 + 10 * 60_000, "lon": 2.30, "lat": 48.85, "speed": 1.0, "acc": 15.0}]

    def run(i, batch, **layout):
        (in_dir / f"batch-{i}.ndjson").write_text("\n".join(json.dumps(r) for r in batch) + "\n")
        stream_out = spark_dggs.stream_points_to_cells(
            spark.readStream.schema(_PING_DDL).json(str(in_dir)),
            9,
            value="speed",
            time="ts",
            allowed_lateness_ms=0,
            **{"merge_shards": 2, "window_ms": 60_000, **layout},
        )
        (
            stream_out.writeStream.format("parquet")
            .option("path", str(out_dir))
            .option("checkpointLocation", str(tmp_path / "ckpt"))
            .outputMode("append")
            .trigger(availableNow=True)
            .start()
            .awaitTermination()
        )

    run(0, pings[:200])
    if change:
        from pyspark.errors import StreamingQueryException

        (name, value), before = next(iter(change.items())), {"merge_shards": 2, "window_ms": 60_000}
        with pytest.raises(StreamingQueryException, match=f"{name}={before[name]}, not {name}={value}"):
            run(1, pings[200:], **change)
    # The earlier layout continues from the same checkpoint, without losing the failed batch.
    run(1, pings[200:])
    run(2, sentinel)
    cols = ("count", "mean")
    want = _ref_by_key(
        dggs_stream.points_to_cells(_arrow_from_rows(pings), [9], value="speed", time="ts", window=60_000), cols
    )
    rows = spark.read.parquet(str(out_dir)).collect()
    got = _rows_by_key(rows, cols)
    assert len(rows) == len(got) and got.keys() == want.keys()
    for key, expected in want.items():
        assert got[key] == pytest.approx(expected, rel=1e-7, abs=1e-9)


@requires_spark4
def test_stream_points_to_cells_open_window_out_of_order_and_null_speed_watermark(spark, tmp_path):
    """Pings older than the true watermark inside an open window must survive, and
    null-speed-only batches must advance the watermark to close earlier windows."""
    # Batch 1 ends at +55s (true watermark +45s); Batch 2 at +40s is behind +45s
    # yet still inside the open [0, 60s) window. Batch 3 has only null-speed pings at +120s.
    p1 = {"ts": _T0 + 55_000, "lon": 2.35, "lat": 48.86, "speed": 10.0, "acc": 15.0}
    p2 = {"ts": _T0 + 40_000, "lon": 2.35, "lat": 48.86, "speed": 20.0, "acc": 15.0}
    p3 = {"ts": _T0 + 120_000, "lon": 2.35, "lat": 48.86, "speed": None, "acc": None}
    ref = dggs_stream.points_to_cells(
        _arrow_from_rows([p1, p2]),
        [9],
        value="speed",
        accuracy="acc",
        quantiles="p50,p90",
        time="ts",
        window=60_000,
        allowed_lateness=10_000,
    )
    cols = ("count", "mean", "p50", "p90")
    want = _ref_by_key(ref, cols)

    in_dir = tmp_path / "open_in"
    out_dir = tmp_path / "open_out"
    ckpt_dir = tmp_path / "open_ckpt"
    in_dir.mkdir()
    (in_dir / "b1.ndjson").write_text(json.dumps(p1) + "\n")

    raw = spark.readStream.schema(_PING_DDL).json(str(in_dir))
    stream_out = spark_dggs.stream_points_to_cells(
        raw,
        [9],
        value="speed",
        accuracy="acc",
        quantiles="p50,p90",
        time="ts",
        window_ms=60_000,
        allowed_lateness_ms=10_000,
        merge_shards=4,
    )

    def _run():
        q = (
            stream_out.writeStream.format("parquet")
            .option("path", str(out_dir))
            .option("checkpointLocation", str(ckpt_dir))
            .outputMode("append")
            .trigger(availableNow=True)
            .start()
        )
        q.awaitTermination()

    _run()
    (in_dir / "b2.ndjson").write_text(json.dumps(p2) + "\n")
    _run()
    (in_dir / "b3-nulls.ndjson").write_text(json.dumps(p3) + "\n")
    _run()

    got = _rows_by_key(spark.read.parquet(str(out_dir)).collect(), cols)
    assert got.keys() == want.keys()
    for k, exp in want.items():
        for stat, val in exp.items():
            assert got[k][stat] == pytest.approx(val, rel=1e-7, abs=1e-9)


def test_points_to_partials_submillisecond_timestamp_and_column_projection(spark):
    """Microsecond TimestampType columns must truncate safely, and projected `columns`
    omitting `resolution` must work in merge_windowed_partials."""
    from datetime import datetime, timezone

    rows = [
        {"ts": datetime(2026, 1, 1, 0, 0, 5, 123456, tzinfo=timezone.utc), "lon": 2.35, "lat": 48.86, "speed": 12.0},
        {"ts": datetime(2026, 1, 1, 0, 0, 20, 654321, tzinfo=timezone.utc), "lon": 2.35, "lat": 48.86, "speed": 18.0},
    ]
    batch_df = spark.createDataFrame(rows)
    partials = spark_dggs.points_to_partials(batch_df, [9], value="speed", time="ts", merge_shards=4)
    merged = spark_dggs.merge_windowed_partials(
        partials,
        value="speed",
        columns=["h3_index", "count", "mean"],
        resolutions=(9,),
    )
    out = merged.collect()
    assert len(out) == 1
    assert set(merged.columns) == {"window_start", "h3_index", "count", "mean"}
    assert out[0]["count"] == pytest.approx(2.0)
    assert out[0]["mean"] == pytest.approx(15.0)



@requires_spark4
def test_stream_points_to_cells_submillisecond_timestamp_and_column_projection(spark, tmp_path):
    """The same in stream_points_to_cells: a submillisecond ISO timestamp string read as a
    TIMESTAMP, and projected `columns` omitting `resolution`."""
    from pyspark.sql import functions as F

    in_dir = tmp_path / "proj_in"
    out_dir = tmp_path / "proj_out"
    ckpt_dir = tmp_path / "proj_ckpt"
    in_dir.mkdir()
    (in_dir / "b1.ndjson").write_text(
        "\n".join(
            [
                json.dumps({"ts": "2026-01-01T00:00:05.123456Z", "lon": 2.35, "lat": 48.86, "speed": 12.0}),
                json.dumps({"ts": "2026-01-01T00:00:20.654321Z", "lon": 2.35, "lat": 48.86, "speed": 18.0}),
            ]
        )
        + "\n"
    )
    raw = spark.readStream.schema("ts STRING, lon DOUBLE, lat DOUBLE, speed DOUBLE").json(str(in_dir)).withColumn(
        "ts", F.to_timestamp("ts")
    )
    stream_out = spark_dggs.stream_points_to_cells(
        raw,
        [9],
        value="speed",
        time="ts",
        columns=["h3_index", "count", "mean"],
        merge_shards=4,
    )

    def _run():
        q = (
            stream_out.writeStream.format("parquet")
            .option("path", str(out_dir))
            .option("checkpointLocation", str(ckpt_dir))
            .outputMode("append")
            .trigger(availableNow=True)
            .start()
        )
        q.awaitTermination()

    _run()
    (in_dir / "b2.ndjson").write_text(
        json.dumps({"ts": "2026-01-01T00:05:00.000001Z", "lon": 2.35, "lat": 48.86, "speed": None}) + "\n"
    )
    _run()

    res_df = spark.read.parquet(str(out_dir))
    assert set(res_df.columns) == {"window_start", "h3_index", "count", "mean"}
    got = res_df.collect()
    assert len(got) == 1
    assert got[0]["count"] == pytest.approx(2.0)
    assert got[0]["mean"] == pytest.approx(15.0)


@pytest.mark.skipif(_SPARK4, reason="checks the refusal on PySpark 3.5")
def test_stream_points_to_cells_refuses_spark_3_5(spark, tmp_path):
    (tmp_path / "b1.ndjson").write_text(json.dumps({"ts": _T0, "lon": 2.35, "lat": 48.86, "speed": 1.0}) + "\n")
    raw = spark.readStream.schema(_PING_DDL).json(str(tmp_path))
    with pytest.raises(RuntimeError, match="needs PySpark 4.0"):
        spark_dggs.stream_points_to_cells(raw, [9], value="speed", time="ts")


@requires_spark4
def test_stream_points_to_cells_incremental_compaction_many_triggers(spark, tmp_path):
    """Feed many micro-batches into the same open window so Stage 2 compacts RocksDB state
    repeatedly across triggers, while delaying `min_count` filtering until window finalization."""
    # Cluster 30 pings across 6 micro-batches inside [T0, T0 + 60s): cluster A gets 1 ping per
    # trigger (6 total, passes min_count=2.0 only after merging >= 2 triggers), cluster B gets
    # 1 ping total (dropped by min_count=2.0 on finalization).
    rows = []
    for trigger_idx in range(6):
        for i in range(5):
            rows.append(
                {
                    "ts": _T0 + 2_000 + trigger_idx * 8_000 + i * 500,
                    "lon": 2.35 + 0.0001 * i,
                    "lat": 48.86 + 0.0001 * i,
                    "speed": 10.0 + trigger_idx * 5.0 + i,
                    "acc": 120.0,
                }
            )
    rows.append({"ts": _T0 + 5_000, "lon": 2.50, "lat": 48.95, "speed": 99.0, "acc": 15.0})
    ref = dggs_stream.points_to_cells(
        _arrow_from_rows(rows),
        [9],
        value="speed",
        accuracy="acc",
        quantiles="p50,p90",
        min_count=2.0,
        time="ts",
        window=60_000,
        allowed_lateness=10_000,
    )
    cols = ("count", "sum", "mean", "p50", "p90")
    want = _ref_by_key(ref, cols)
    ref_unfiltered = dggs_stream.points_to_cells(
        _arrow_from_rows(rows),
        [9],
        value="speed",
        accuracy="acc",
        time="ts",
        window=60_000,
        allowed_lateness=10_000,
    )
    assert 0 < len(want) < ref_unfiltered.num_rows

    in_dir = tmp_path / "compact_in"
    out_dir = tmp_path / "compact_out"
    ckpt_dir = tmp_path / "compact_ckpt"
    in_dir.mkdir()

    raw = spark.readStream.schema(_PING_DDL).json(str(in_dir))
    stream_out = spark_dggs.stream_points_to_cells(
        raw,
        [9],
        value="speed",
        accuracy="acc",
        quantiles="p50,p90",
        min_count=2.0,
        time="ts",
        window_ms=60_000,
        allowed_lateness_ms=10_000,
        merge_shards=4,
    )

    def _run():
        q = (
            stream_out.writeStream.format("parquet")
            .option("path", str(out_dir))
            .option("checkpointLocation", str(ckpt_dir))
            .outputMode("append")
            .trigger(availableNow=True)
            .start()
        )
        q.awaitTermination()

    # Run 6 triggers all landing inside the same [T0, T0 + 60s) window so overlapping cells
    # are compacted state-to-state 5 times before the sentinel closes the window.
    for idx in range(6):
        sl = rows[idx * 5 : (idx + 1) * 5]
        if idx == 0:
            sl = sl + [rows[-1]]
        (in_dir / f"trigger-{idx:02d}.ndjson").write_text(
            "\n".join(json.dumps(r) for r in sl) + "\n"
        )
        _run()

    (in_dir / "sentinel.ndjson").write_text(
        json.dumps({"ts": _T0 + 10 * 60_000, "lon": 2.30, "lat": 48.85, "speed": None, "acc": None}) + "\n"
    )
    _run()

    got = _rows_by_key(spark.read.parquet(str(out_dir)).collect(), cols)
    assert got.keys() == want.keys()
    for k, exp in want.items():
        for stat, val in exp.items():
            assert got[k][stat] == pytest.approx(val, rel=1e-7, abs=1e-9)


def _legacy_merge_stateful(index_col: str, state_col: str):
    """The update step of `stream_points_to_cells` before state was compacted: it appended
    one Arrow IPC blob (int16 resolution, int64 cell id) per trigger to a list."""

    def merge(key, pdfs, state):
        import pyarrow.ipc as ipc

        if state.hasTimedOut:
            raise AssertionError("the legacy query stops before its windows close")
        chunks = []
        for pdf in pdfs:
            pdf = pdf[pdf[state_col].notna()]
            if not pdf.empty:
                chunks.append(
                    pa.table(
                        {
                            "resolution": pa.array(pdf["resolution"].astype("int16"), type=pa.int16()),
                            index_col: pa.array(pdf[index_col].astype("int64"), type=pa.int64()),
                            state_col: pa.array(pdf[state_col], type=pa.binary()),
                        }
                    )
                )
        if chunks:
            combined = pa.concat_tables(chunks)
            sink = pa.BufferOutputStream()
            with ipc.new_stream(sink, combined.schema) as writer:
                writer.write_table(combined)
            blobs = list(state.get[0]) if state.exists else []
            blobs.append(sink.getvalue().to_pybytes())
            state.update((blobs,))
            state.setTimeoutTimestamp(int(key[0]))
        yield from ()

    return merge


@requires_spark4
@pytest.mark.skipif(_VERSION >= (4, 2), reason="PySpark 4.2 cannot read the state these checkpoints hold")
def test_stream_points_to_cells_resumes_from_a_pre_compaction_checkpoint(spark, tmp_path):
    """A checkpoint written before state was compacted (a list of per-trigger blobs) must
    resume: the state schema is unchanged, and its blobs are read both by the next update
    of a window and by a window that closes without another point."""
    from pyspark.sql.streaming.state import GroupStateTimeout
    from pyspark.sql.types import ArrayType, BinaryType, StructField, StructType

    legacy_state = StructType([StructField("batches", ArrayType(BinaryType(), False), False)])
    assert spark_dggs._stateful_state_schema() == legacy_state

    # Two legacy triggers over several cells (several merge shards), then one more ping in
    # one of those cells after the upgrade, then a ping that closes the window.
    first = [{**p, "ts": _T0 + 1_000 + i * 100} for i, p in enumerate(_generate_pings(40, minutes=0.3, seed=5))]
    second = [{**p, "ts": _T0 + 20_000 + i * 100} for i, p in enumerate(_generate_pings(40, minutes=0.3, seed=6))]
    after = [{**first[0], "ts": _T0 + 50_000, "speed": 77.0}]
    closing = {"ts": _T0 + 10 * 60_000, "lon": 2.30, "lat": 48.85, "speed": None, "acc": None}
    options = dict(value="speed", accuracy="acc", quantiles="p50,p90", time="ts")
    ref = dggs_stream.points_to_cells(
        _arrow_from_rows(first + second + after), [9], window=60_000, allowed_lateness=10_000, **options
    )
    cols = ("count", "sum", "mean", "p50", "p90")
    want = _ref_by_key(ref, cols)

    in_dir, out_dir, ckpt_dir = tmp_path / "in", tmp_path / "out", tmp_path / "ckpt"
    in_dir.mkdir()
    raw = spark.readStream.schema(_PING_DDL).json(str(in_dir))

    def run(frame):
        frame.writeStream.format("parquet").option("path", str(out_dir)).option(
            "checkpointLocation", str(ckpt_dir)
        ).outputMode("append").trigger(availableNow=True).start().awaitTermination()

    partials = spark_dggs.points_to_partials(
        raw, [9], window_ms=60_000, merge_shards=4, emit_progress=True, **options
    )
    out_schema, _ = spark_dggs._point_output_schema([9], value="speed", quantiles="p50,p90")
    legacy = (
        partials.withWatermark("event_time", "70000 milliseconds")
        .groupBy("window_start", "merge_shard")
        .applyInPandasWithState(
            _legacy_merge_stateful("h3_index", dggs_stream.PARTIAL_STATE_COLUMN),
            outputStructType=out_schema,
            stateStructType=legacy_state,
            outputMode="append",
            timeoutConf=GroupStateTimeout.EventTimeTimeout,
        )
    )
    for name, rows in (("b1", first), ("b2", second)):
        (in_dir / f"{name}.ndjson").write_text("\n".join(json.dumps(r) for r in rows) + "\n")
        run(legacy)

    upgraded = spark_dggs.stream_points_to_cells(
        raw, [9], window_ms=60_000, allowed_lateness_ms=10_000, merge_shards=4, **options
    )
    (in_dir / "b3.ndjson").write_text(json.dumps(after[0]) + "\n")
    run(upgraded)
    (in_dir / "b4.ndjson").write_text(json.dumps(closing) + "\n")
    run(upgraded)

    got = _rows_by_key(spark.read.parquet(str(out_dir)).collect(), cols)
    assert got.keys() == want.keys()
    for k, exp in want.items():
        for stat, val in exp.items():
            assert got[k][stat] == pytest.approx(val, rel=1e-7, abs=1e-9)
