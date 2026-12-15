"""Structured Streaming tests for `dggs_stream.spark`.

Runs against real Apache Spark 4.0 inside the `sedona` container (using the shared
`sedona` session fixture from `conftest.py`) and checks every windowed output against
`dggs_stream.points_to_cells`.
"""

from __future__ import annotations

import json
import random

import pyarrow as pa
import pytest

import dggs_stream
import dggs_stream.spark as spark_dggs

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
def _rocksdb_conf(sedona):
    prev_provider = sedona.conf.get("spark.sql.streaming.stateStore.providerClass", "")
    prev_tz = sedona.conf.get("spark.sql.session.timeZone", "UTC")
    spark_dggs.configure_streaming(sedona)
    try:
        yield
    finally:
        if prev_provider:
            sedona.conf.set("spark.sql.streaming.stateStore.providerClass", prev_provider)
        else:
            sedona.conf.unset("spark.sql.streaming.stateStore.providerClass")
        sedona.conf.set("spark.sql.session.timeZone", prev_tz)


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


def test_plain_windowed_points_batch_and_stream_match_reference(sedona, tmp_path):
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

    batch_df = sedona.read.schema(_PING_DDL).json(str(in_dir))
    batch_out = spark_dggs.plain_windowed_points(batch_df, resolution=9).collect()
    got_batch = _rows_by_key(batch_out, ("count", "sum", "mean", "min", "max"))
    assert got_batch.keys() == want.keys()
    for k, exp in want.items():
        for stat, val in exp.items():
            assert got_batch[k][stat] == pytest.approx(val, rel=1e-9, abs=1e-9)

    out_dir = tmp_path / "plain_out"
    ckpt_dir = tmp_path / "plain_ckpt"
    stream_df = sedona.readStream.schema(_PING_DDL).json(str(in_dir))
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

    got_stream = _rows_by_key(sedona.read.parquet(str(out_dir)).collect(), ("count", "sum", "mean", "min", "max"))
    assert got_stream.keys() == want.keys()
    for k, exp in want.items():
        for stat, val in exp.items():
            assert got_stream[k][stat] == pytest.approx(val, rel=1e-9, abs=1e-9)


def test_points_to_partials_and_merge_windowed_partials_match_reference(sedona, tmp_path):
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

    raw_batch = sedona.read.schema(_PING_DDL).json(str(in_dir))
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


def test_stream_points_to_cells_rocksdb_multi_microbatch_and_late_data(sedona, tmp_path):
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

    raw = sedona.readStream.schema(_PING_DDL).json(str(in_dir))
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

    got = _rows_by_key(sedona.read.parquet(str(out_dir)).collect(), cols)
    assert got.keys() == want.keys()
    for k, exp in want.items():
        for stat, val in exp.items():
            assert got[k][stat] == pytest.approx(val, rel=1e-7, abs=1e-9)


def test_stream_points_to_cells_open_window_out_of_order_and_null_speed_watermark(sedona, tmp_path):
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

    raw = sedona.readStream.schema(_PING_DDL).json(str(in_dir))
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

    got = _rows_by_key(sedona.read.parquet(str(out_dir)).collect(), cols)
    assert got.keys() == want.keys()
    for k, exp in want.items():
        for stat, val in exp.items():
            assert got[k][stat] == pytest.approx(val, rel=1e-7, abs=1e-9)


def test_points_to_partials_submillisecond_timestamp_and_column_projection(sedona, tmp_path):
    """Microsecond TimestampType columns must truncate safely, and projected `columns`
    omitting `resolution` must work in both merge_windowed_partials and stream_points_to_cells."""
    from datetime import datetime, timezone

    from pyspark.sql import functions as F

    rows = [
        {"ts": datetime(2026, 1, 1, 0, 0, 5, 123456, tzinfo=timezone.utc), "lon": 2.35, "lat": 48.86, "speed": 12.0},
        {"ts": datetime(2026, 1, 1, 0, 0, 20, 654321, tzinfo=timezone.utc), "lon": 2.35, "lat": 48.86, "speed": 18.0},
    ]
    batch_df = sedona.createDataFrame(rows)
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

    # Same submillisecond ISO timestamp string -> TIMESTAMP in streaming + column projection.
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
    raw = sedona.readStream.schema("ts STRING, lon DOUBLE, lat DOUBLE, speed DOUBLE").json(str(in_dir)).withColumn(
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

    res_df = sedona.read.parquet(str(out_dir))
    assert set(res_df.columns) == {"window_start", "h3_index", "count", "mean"}
    got = res_df.collect()
    assert len(got) == 1
    assert got[0]["count"] == pytest.approx(2.0)
    assert got[0]["mean"] == pytest.approx(15.0)


def test_stream_points_to_cells_incremental_compaction_many_triggers(sedona, tmp_path):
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

    raw = sedona.readStream.schema(_PING_DDL).json(str(in_dir))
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

    got = _rows_by_key(sedona.read.parquet(str(out_dir)).collect(), cols)
    assert got.keys() == want.keys()
    for k, exp in want.items():
        for stat, val in exp.items():
            assert got[k][stat] == pytest.approx(val, rel=1e-7, abs=1e-9)
