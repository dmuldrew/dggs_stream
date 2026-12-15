"""Scaling benchmark for Apache Spark Structured Streaming point aggregation (`dggs_stream.spark`).

Measures the same 1,000,000 synthetic pings over 60 minutes (1-minute tumbling windows,
10 s allowed lateness) as `benchmarks/benchmark_pyflink.py` and
`benchmarks/benchmark_sharded_workers.py` across:

- **plain**: `dggs_stream.spark.plain_windowed_points` (`pandas_udf` cell lookup + Spark SQL window)
- **spread-foreachbatch**: `points_to_partials` + `foreachBatch(merge_windowed_partials)` (`mapInArrow`)
- **spread-stateful**: `stream_points_to_cells` (`mapInArrow` + `applyInPandasWithState`)

Every Spark job writes Parquet via Structured Streaming (`availableNow=True`) and is
verified against an in-process `dggs_stream.points_to_cells` reference run on the same pings.

    DGGS_STREAM_PYTHON_LIB=$PWD/target/release/libdggs_stream_python.so \\
    PYTHONPATH=$PWD/crates/dggs-stream-python/python \\
        python3 benchmarks/benchmark_spark_streaming.py --points 1000000 --markdown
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
from typing import Dict, List

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.json as pj

import dggs_stream
import dggs_stream.spark as spark_dggs

T0 = 1_767_225_600_000
LATENESS_MS = 10_000
JITTER_MS = 3_000
PING_DDL = "ts BIGINT, lon DOUBLE, lat DOUBLE, speed DOUBLE, acc DOUBLE"


def write_partitioned_ndjson(in_dir: Path, n: int, minutes: float, files: int = 8, seed: int = 7) -> Path:
    rng = random.Random(seed)
    span = minutes * 60_000
    in_dir.mkdir(parents=True, exist_ok=True)
    handles = [(in_dir / f"part-{i:02d}.ndjson").open("w") for i in range(files)]
    combined = in_dir.parent / "all_pings.ndjson"
    try:
        with combined.open("w") as all_f:
            for i in range(n):
                ts = T0 + int(i * span / n) + rng.randint(-JITTER_MS, JITTER_MS)
                rec = {
                    "ts": ts,
                    "lon": 2.25 + rng.uniform(0, 0.2),
                    "lat": 48.80 + rng.uniform(0, 0.12),
                    "speed": rng.gauss(8, 3),
                    "acc": rng.choice([15.0, 120.0]),
                }
                line = json.dumps(rec, separators=(",", ":")) + "\n"
                handles[i % files].write(line)
                all_f.write(line)
    finally:
        for h in handles:
            h.close()
    return combined


def reference(combined: Path, job: str) -> dict:
    table = pj.read_json(combined)
    table = table.set_column(table.schema.get_field_index("ts"), "ts", table.column("ts").cast(pa.int64()))
    t0 = time.perf_counter()
    resolutions = [9] if job == "plain" else [7, 9]
    kwargs = dict(value="speed", time="ts", window=60_000, allowed_lateness=LATENESS_MS)
    if job != "plain":
        kwargs["accuracy"] = "acc"
        kwargs["quantiles"] = "p50,p90"
    out = dggs_stream.points_to_cells(table, resolutions, **kwargs)
    dt = time.perf_counter() - t0
    pts = {
        r: float(pc.sum(out.filter(pc.equal(out["resolution"], r))["count"]).as_py() or 0.0)
        for r in resolutions
    }
    return {"seconds": dt, "rows": out.num_rows, "points": pts}


def summarize_parquet(spark, out_dir: Path, resolutions: List[int]) -> tuple[int, Dict[int, float]]:
    df = spark.read.parquet(str(out_dir))
    rows = df.count()
    sums = df.groupBy("resolution").sum("count").collect()
    pts = {int(r["resolution"]): float(r["sum(count)"]) for r in sums}
    for r in resolutions:
        pts.setdefault(r, 0.0)
    return rows, pts


def matches(rows: int, pts: Dict[int, float], ref: dict) -> str:
    if rows != ref["rows"]:
        return f"NO (rows {rows} != {ref['rows']})"
    for r, want in ref["points"].items():
        if abs(pts.get(r, 0.0) - want) > 1e-2:
            return f"NO (res {r}: {pts.get(r, 0.0):.2f} != {want:.2f})"
    return "yes"


def run_job(spark, job: str, in_dir: Path, sentinel_file: Path, run_dir: Path, merge_shards: int) -> dict:
    out_dir = run_dir / "out"
    ckpt_dir = run_dir / "ckpt"
    stream_dir = run_dir / "in"
    shutil.copytree(in_dir, stream_dir)

    raw = spark.readStream.schema(PING_DDL).json(str(stream_dir))
    t0 = time.perf_counter()

    if job == "plain":
        res = spark_dggs.plain_windowed_points(raw, resolution=9, window_ms=60_000, allowed_lateness_ms=LATENESS_MS)
        for trigger_src in (None, sentinel_file):
            if trigger_src is not None:
                shutil.copy2(trigger_src, stream_dir / "part-99-sentinel.ndjson")
            q = (
                res.writeStream.format("parquet")
                .option("path", str(out_dir))
                .option("checkpointLocation", str(ckpt_dir))
                .outputMode("append")
                .trigger(availableNow=True)
                .start()
            )
            q.awaitTermination()
    elif job == "spread-foreachbatch":
        partials = spark_dggs.points_to_partials(
            raw,
            (7, 9),
            value="speed",
            accuracy="acc",
            quantiles="p50,p90",
            time="ts",
            window_ms=60_000,
            merge_shards=merge_shards,
        )

        def _write_batch(batch_df, _batch_id: int) -> None:
            merged = spark_dggs.merge_windowed_partials(
                batch_df,
                value="speed",
                quantiles="p50,p90",
                resolutions=(7, 9),
            )
            merged.write.mode("append").parquet(str(out_dir))

        q = (
            partials.writeStream.foreachBatch(_write_batch)
            .option("checkpointLocation", str(ckpt_dir))
            .trigger(availableNow=True)
            .start()
        )
        q.awaitTermination()
    elif job == "spread-stateful":
        cells = spark_dggs.stream_points_to_cells(
            raw,
            (7, 9),
            value="speed",
            accuracy="acc",
            quantiles="p50,p90",
            time="ts",
            window_ms=60_000,
            allowed_lateness_ms=LATENESS_MS,
            merge_shards=merge_shards,
        )
        for trigger_src in (None, sentinel_file):
            if trigger_src is not None:
                shutil.copy2(trigger_src, stream_dir / "part-99-sentinel.ndjson")
            q = (
                cells.writeStream.format("parquet")
                .option("path", str(out_dir))
                .option("checkpointLocation", str(ckpt_dir))
                .outputMode("append")
                .trigger(availableNow=True)
                .start()
            )
            q.awaitTermination()
    else:
        raise ValueError(f"unknown job: {job}")

    dt = time.perf_counter() - t0
    rows, pts = summarize_parquet(spark, out_dir, [9] if job == "plain" else [7, 9])
    return {"seconds": dt, "rows": rows, "points": pts}


def main() -> None:
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--points", type=int, default=1_000_000)
    parser.add_argument("--minutes", type=float, default=60.0)
    parser.add_argument("--jobs", default="plain,spread-foreachbatch,spread-stateful")
    parser.add_argument("--parallelism", default=str(os.cpu_count() or 4))
    parser.add_argument("--merge-shards", type=int, default=40)
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--markdown", action="store_true")
    args = parser.parse_args()

    cpus = os.cpu_count() or 1
    p_list = [int(x) for x in args.parallelism.split(",")]
    jobs = [j.strip() for j in args.jobs.split(",") if j.strip()]

    workdir = Path(tempfile.mkdtemp(prefix="dggs-spark-bench-"))
    try:
        in_dir = workdir / "parts"
        combined = write_partitioned_ndjson(in_dir, args.points, args.minutes, files=max(8, max(p_list)))
        sentinel = workdir / "sentinel.ndjson"
        sentinel.write_text(
            json.dumps({"ts": T0 + int(args.minutes * 60_000) + 120_000, "lon": 2.30, "lat": 48.85, "speed": 1.0, "acc": 15.0})
            + "\n"
        )

        refs = {
            "plain": reference(combined, "plain"),
            "spread": reference(combined, "spread"),
        }

        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        spark_version = "unknown"
        rows_out = []
        for p in p_list:
            spark = (
                SparkSession.builder.master(f"local[{p}]")
                .appName(f"dggs-spark-bench-p{p}")
                .config("spark.sql.shuffle.partitions", str(max(p * 2, 8)))
                .config("spark.sql.execution.arrow.pyspark.enabled", "true")
                .config("spark.executorEnv.RAYON_NUM_THREADS", "1")
                .getOrCreate()
            )
            spark_version = spark.version
            spark.sparkContext.setLogLevel("ERROR")
            spark_dggs.configure_streaming(spark)
            try:
                for job in jobs:
                    print(f"spark: {job} p={p} ...", file=sys.stderr, flush=True)
                    best = None
                    for idx in range(args.runs):
                        run_dir = workdir / f"run-{job}-p{p}-{idx}"
                        r = run_job(spark, job, in_dir, sentinel, run_dir, args.merge_shards)
                        shutil.rmtree(run_dir, ignore_errors=True)
                        if best is None or r["seconds"] < best["seconds"]:
                            best = r
                    assert best is not None
                    ref = refs["plain"] if job == "plain" else refs["spread"]
                    ok = matches(best["rows"], best["points"], ref)
                    rows_out.append(
                        [
                            job,
                            str(p),
                            f"{best['seconds']:.2f}",
                            f"{args.points / best['seconds']:,.0f}",
                            f"{best['rows']:,}",
                            ok,
                        ]
                    )
            finally:
                spark.stop()

        print(f"\n{cpus} CPUs; {args.points:,} pings over {args.minutes:g} minutes; Spark {spark_version}; best of {args.runs}.\n")
        header = ["Job", "Parallelism", "Seconds", "Pings/s", "Rows", "Matches"]
        if args.markdown:
            print("| " + " | ".join(header) + " |")
            print("| " + " | ".join(["---"] * len(header)) + " |")
            for row in rows_out:
                print("| " + " | ".join(row) + " |")
        else:
            widths = [max(len(x) for x in col) for col in zip(header, *rows_out)]
            for row in [header, *rows_out]:
                print("  ".join(x.ljust(w) for x, w in zip(row, widths)))
        print(
            f"\nIn-process points_to_cells reference: plain={refs['plain']['seconds']:.2f} s "
            f"({refs['plain']['rows']:,} rows), spread+p50/p90={refs['spread']['seconds']:.2f} s "
            f"({refs['spread']['rows']:,} rows)."
        )
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    main()
