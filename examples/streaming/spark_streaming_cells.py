"""
Apache Spark Structured Streaming jobs that aggregate points onto DGGS cells per
event-time window (micro-batch + Lakehouse).

Two levels of aggregation from `dggs_stream.spark`:

1. `plain_stream`: one cell per point using the vectorized pandas UDF
   `dggs_stream.spark.cell_udf` inside Spark SQL's tumbling window aggregation.
2. `partial_quantiles_stream`: GPS accuracy spread (`accuracy="acc"`) + sketch
   quantiles (`quantiles="p50,p90"`) across arbitrary resolutions. Stage 1 runs
   `points_to_partials` via `mapInArrow` (`points_to_cells(partial=True)`); Stage 2
   uses `stream_points_to_cells` (`applyInPandasWithState` backed by Spark's
   state store / RocksDB) to buffer partials per `(window_start, merge_shard)` and
   merge them once the watermark passes `window_end`.

For Delta Lake / Apache Iceberg upsert pipelines that prefer `foreachBatch`, Stage 1
`points_to_partials` can also be combined directly with `merge_windowed_partials`.

    python examples/streaming/spark_streaming_cells.py --demo
"""

from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import sys
import tempfile
import time
from pathlib import Path
from typing import Callable, Sequence

import dggs_stream
import dggs_stream.spark as spark_dggs


PINGS_DDL = "ts BIGINT, lon DOUBLE, lat DOUBLE, speed DOUBLE, acc DOUBLE"


def create_spark_session(
    app_name: str = "dggs_stream-streaming",
    *,
    master: str = "local[*]",
    shuffle_partitions: int = 8,
    rayon_threads_per_task: int = 1,
):
    """Build a SparkSession configured for Structured Streaming + RocksDB state store."""
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.master(master)
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
    )
    if rayon_threads_per_task > 0:
        builder = builder.config("spark.executorEnv.RAYON_NUM_THREADS", str(rayon_threads_per_task))
    spark = builder.getOrCreate()
    spark_dggs.configure_streaming(spark)
    return spark


def kafka_pings_stream(spark, *, topic: str = "pings", bootstrap: str = "localhost:9092"):
    """Read raw JSON ping records from Kafka (`spark-sql-kafka-0-10` package required)."""
    from pyspark.sql import functions as F

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .load()
    )
    return raw.select(F.from_json(F.col("value").cast("string"), PINGS_DDL).alias("r")).select("r.*")


def plain_stream(
    df,
    resolution: int = 9,
    *,
    window_ms: int = 60_000,
    allowed_lateness_ms: int = 10_000,
    grid: str = "h3",
):
    """Level 1: vectorized pandas UDF cell lookup + Spark SQL window aggregation."""
    return spark_dggs.plain_windowed_points(
        df,
        resolution=resolution,
        value="speed",
        time="ts",
        window_ms=window_ms,
        allowed_lateness_ms=allowed_lateness_ms,
        grid=grid,
    )


def partial_quantiles_stream(
    df,
    resolutions: Sequence[int] = (7, 9),
    *,
    quantiles: str = "p50,p90",
    window_ms: int = 60_000,
    allowed_lateness_ms: int = 10_000,
    merge_shards: int = 32,
    grid: str = "h3",
):
    """Level 2/3: `mapInArrow` partial aggregation + `applyInPandasWithState` merge."""
    return spark_dggs.stream_points_to_cells(
        df,
        resolutions,
        value="speed",
        accuracy="acc",
        quantiles=quantiles,
        time="ts",
        window_ms=window_ms,
        allowed_lateness_ms=allowed_lateness_ms,
        merge_shards=merge_shards,
        grid=grid,
    )


def write_lakehouse_batches(
    df,
    resolutions: Sequence[int],
    handle_batch: Callable[[object, int], None],
    *,
    checkpoint_dir: str,
    quantiles: str = "p50,p90",
    window_ms: int = 60_000,
    merge_shards: int = 32,
    grid: str = "h3",
    trigger_interval: str = "30 seconds",
):
    """Stream Stage-1 partials into `foreachBatch(merge_windowed_partials)` for Lakehouse sinks."""
    partials = spark_dggs.points_to_partials(
        df,
        resolutions,
        value="speed",
        accuracy="acc",
        quantiles=quantiles,
        time="ts",
        window_ms=window_ms,
        merge_shards=merge_shards,
        grid=grid,
    )

    def _on_batch(batch_df, batch_id: int) -> None:
        merged = spark_dggs.merge_windowed_partials(
            batch_df,
            grid=grid,
            value="speed",
            quantiles=quantiles,
            resolutions=resolutions,
        )
        handle_batch(merged, batch_id)

    return (
        partials.writeStream.foreachBatch(_on_batch)
        .option("checkpointLocation", checkpoint_dir)
        .trigger(processingTime=trigger_interval)
        .start()
    )


def _write_synthetic_ndjson(dir_path: Path, n: int, minutes: float = 5.0, seed: int = 7) -> Path:
    t0 = 1_767_225_600_000
    span = minutes * 60_000
    rng = random.Random(seed)
    dir_path.mkdir(parents=True, exist_ok=True)
    part = dir_path / "batch-000.ndjson"
    with part.open("w") as f:
        for i in range(n):
            ts = t0 + int(i * span / n) + rng.randint(-3_000, 3_000)
            rec = {
                "ts": ts,
                "lon": 2.25 + rng.uniform(0, 0.2),
                "lat": 48.80 + rng.uniform(0, 0.12),
                "speed": rng.gauss(8, 3),
                "acc": rng.choice([15.0, 120.0]),
            }
            f.write(json.dumps(rec, separators=(",", ":")) + "\n")
    return part


def run_demo(points: int = 20_000) -> None:
    import pyarrow as pa
    import pyarrow.json as pj

    spark = create_spark_session("dggs-spark-streaming-demo", master="local[2]", shuffle_partitions=4)
    spark.sparkContext.setLogLevel("ERROR")
    workdir = Path(tempfile.mkdtemp(prefix="dggs-spark-stream-demo-"))
    try:
        in_dir = workdir / "input"
        out_dir = workdir / "output"
        ckpt_dir = workdir / "ckpt"
        ndjson = _write_synthetic_ndjson(in_dir, points)

        table = pj.read_json(ndjson)
        table = table.set_column(table.schema.get_field_index("ts"), "ts", table.column("ts").cast(pa.int64()))
        ref = dggs_stream.points_to_cells(
            table,
            [7, 9],
            value="speed",
            accuracy="acc",
            quantiles="p50,p90",
            time="ts",
            window=60_000,
            allowed_lateness=10_000,
        )

        raw = spark.readStream.schema(PINGS_DDL).json(str(in_dir))
        cells = partial_quantiles_stream(raw, resolutions=(7, 9), quantiles="p50,p90", merge_shards=8)

        t0 = time.perf_counter()
        query = (
            cells.writeStream.format("parquet")
            .option("path", str(out_dir))
            .option("checkpointLocation", str(ckpt_dir))
            .outputMode("append")
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()

        # Advance event-time watermark past the final synthetic window to flush RocksDB timers.
        sentinel = in_dir / "batch-999-sentinel.ndjson"
        sentinel.write_text(
            json.dumps(
                {
                    "ts": 1_767_225_600_000 + 10 * 60_000,
                    "lon": 2.30,
                    "lat": 48.85,
                    "speed": 1.0,
                    "acc": 15.0,
                }
            )
            + "\n"
        )
        query2 = (
            cells.writeStream.format("parquet")
            .option("path", str(out_dir))
            .option("checkpointLocation", str(ckpt_dir))
            .outputMode("append")
            .trigger(availableNow=True)
            .start()
        )
        query2.awaitTermination()
        dt = time.perf_counter() - t0

        got = spark.read.parquet(str(out_dir))
        got_rows = got.count()
        print(
            f"Spark Structured Streaming demo: {points:,} pings -> {got_rows:,} rows "
            f"(reference {ref.num_rows:,}) in {dt:.2f} s"
        )
        if got_rows != ref.num_rows:
            raise AssertionError(f"row mismatch: got {got_rows}, expected {ref.num_rows}")
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--demo", action="store_true", help="Run the synthetic end-to-end streaming demo")
    parser.add_argument("--points", type=int, default=20_000, help="Number of pings for --demo")
    args = parser.parse_args()
    if args.demo:
        run_demo(args.points)
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
