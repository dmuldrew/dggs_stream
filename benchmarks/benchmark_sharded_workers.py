"""Scaling benchmark for partitioned Kafka-style workers + sharded merge tier.

Measures how `examples/streaming/kafka_sharded.py` scales across independent worker
processes (`1, 2, 4, ... CPUs`):

- Stage 1 (`IngestWorker` processes): each process reads its assigned source partition
  files in micro-batches, computes `points_to_cells(partial=True)` per window, shards
  by SplitMix64 `merge_shard(cell, S)`, and writes Arrow IPC frames to per-shard files.
- Stage 2 (`MergeShardStore` processes): each process owns a disjoint set of merge
  shards and commits final cell aggregates into independent per-shard SQLite stores.

Every worker count is verified against a single-process `points_to_cells` batch run on
the exact same pings (`rows` and summed `count` per resolution).

    DGGS_STREAM_PYTHON_LIB=$PWD/target/release/libdggs_stream_python.dylib \\
    PYTHONPATH=$PWD/crates/dggs-stream-python/python \\
        .venv/bin/python benchmarks/benchmark_sharded_workers.py --markdown
"""

from __future__ import annotations

import argparse
import json
import math
import os
import random
import shutil
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples" / "streaming"
sys.path.insert(0, str(EXAMPLES))

import kafka_sharded as ks  # noqa: E402

T0 = 1_767_225_600_000
LATENESS_S = 10
JITTER_MS = 3_000


def write_partitioned_pings(
    part_dir: Path,
    combined_path: Path,
    n: int,
    minutes: float,
    partitions: int,
    seed: int = 7,
) -> None:
    rng = random.Random(seed)
    span = minutes * 60_000
    part_dir.mkdir(parents=True, exist_ok=True)
    files = [(part_dir / f"part-{p}.ndjson").open("w") for p in range(partitions)]
    try:
        with combined_path.open("w") as all_f:
            for i in range(n):
                ts = T0 + int(i * span / n) + rng.randint(-JITTER_MS, JITTER_MS)
                p = rng.randrange(partitions)
                rec = {
                    "ts": ts,
                    "lon": 2.25 + rng.uniform(0, 0.2),
                    "lat": 48.80 + rng.uniform(0, 0.12),
                    "speed": rng.gauss(8, 3),
                    "acc": rng.choice([15.0, 120.0]),
                }
                line = json.dumps(rec, separators=(",", ":")) + "\n"
                files[p].write(line)
                all_f.write(line)
    finally:
        for f in files:
            f.close()


def batch_reference(combined_path: Path, job: str) -> dict:
    import pyarrow as pa
    import pyarrow.json as pj

    import dggs_stream

    table = pj.read_json(combined_path)
    table = table.set_column(
        table.schema.get_field_index("ts"), "ts", table.column("ts").cast(pa.int64())
    )
    kwargs: dict = dict(
        value="speed",
        time="ts",
        window=60_000,
        allowed_lateness=LATENESS_S * 1000,
        columns=["resolution", "count"],
    )
    if job == "spread":
        kwargs.update(accuracy="acc", quantiles="p50,p90")
        resolutions: list[int] | int = [7, 9]
    else:
        resolutions = 9
    t0 = time.perf_counter()
    out = dggs_stream.points_to_cells(table, resolutions, **kwargs)
    seconds = time.perf_counter() - t0
    points: dict[int, float] = {}
    for res, cnt in zip(out.column("resolution").to_pylist(), out.column("count").to_pylist()):
        points[res] = points.get(res, 0.0) + cnt
    return {"seconds": seconds, "rows": out.num_rows, "points": points}


def summarize_shards(db_dir: Path, merge_shards: int) -> tuple[int, dict[int, float]]:
    rows = 0
    points: dict[int, float] = {}
    for s in range(merge_shards):
        db_path = db_dir / f"shard-{s}.sqlite"
        if not db_path.exists():
            continue
        conn = sqlite3.connect(str(db_path))
        try:
            rows += conn.execute("SELECT COUNT(*) FROM cells").fetchone()[0]
            for res, total in conn.execute(
                "SELECT resolution, SUM(count) FROM cells GROUP BY resolution"
            ):
                points[res] = points.get(res, 0.0) + total
        finally:
            conn.close()
    return rows, points


def matches(rows: int, points: dict[int, float], ref: dict) -> str:
    same_rows = rows == ref["rows"]
    same_points = all(
        math.isclose(points.get(k, 0.0), v, rel_tol=1e-9, abs_tol=1e-6)
        for k, v in ref["points"].items()
    )
    return "yes" if same_rows and same_points else "NO"


def table_out(header: list[str], lines: list[list[str]], markdown: bool) -> None:
    if markdown:
        print("| " + " | ".join(header) + " |")
        print("| " + " | ".join(["---"] * len(header)) + " |")
        for line in lines:
            print("| " + " | ".join(line) + " |")
    else:
        widths = [max(len(x) for x in col) for col in zip(header, *lines)]
        for line in [header, *lines]:
            print("  ".join(x.ljust(w) for x, w in zip(line, widths)))


def ints(text: str) -> list[int]:
    return [int(x) for x in text.split(",")]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--points", type=int, default=1_000_000)
    parser.add_argument("--minutes", type=float, default=60.0)
    parser.add_argument("--jobs", default="plain,spread", help="comma-separated: plain,spread")
    parser.add_argument("--workers", type=ints, default=None, help="worker counts (default 1..CPUs)")
    parser.add_argument("--source-partitions", type=int, default=40)
    parser.add_argument("--merge-shards", type=int, default=40)
    parser.add_argument("--batch-size", type=int, default=50_000)
    parser.add_argument("--threads-per-worker", type=int, default=1)
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--markdown", action="store_true")
    parser.add_argument("--json", type=Path)
    args = parser.parse_args()

    cpus = os.cpu_count() or 1
    default_counts = [1 << i for i in range(cpus.bit_length()) if 1 << i <= cpus]
    if default_counts[-1] != cpus:
        default_counts.append(cpus)
    workers_list = args.workers or default_counts
    jobs = args.jobs.split(",")

    os.environ["PYTHONPATH"] = os.pathsep.join(
        [str(EXAMPLES), *filter(None, [os.environ.get("PYTHONPATH")])]
    )

    workdir = Path(tempfile.mkdtemp(prefix="dggs-sharded-bench-"))
    results: dict = {"cpus": cpus, "points": args.points, "jobs": [], "references": {}}
    try:
        part_dir = workdir / "parts"
        combined = workdir / "pings.ndjson"
        write_partitioned_pings(
            part_dir, combined, args.points, args.minutes, args.source_partitions
        )

        for job in jobs:
            ref = batch_reference(combined, job)
            results["references"][job] = ref
            cfg = ks.ShardedConfig(
                window_ms=60_000,
                allowed_lateness_ms=LATENESS_S * 1000,
                resolutions=(7, 9) if job == "spread" else (9,),
                value="speed",
                accuracy="acc" if job == "spread" else None,
                quantiles="p50,p90" if job == "spread" else "",
                source_partitions=args.source_partitions,
                merge_shards=args.merge_shards,
            )
            for w in workers_list:
                print(f"{job}: {w} workers ...", file=sys.stderr, flush=True)
                runs = []
                for idx in range(args.runs):
                    run_dir = workdir / f"run-{job}-w{w}-{idx}"
                    r = ks.run_local_multiprocess(
                        part_dir,
                        run_dir,
                        cfg,
                        workers=w,
                        batch_size=args.batch_size,
                        rayon_threads_per_worker=args.threads_per_worker,
                    )
                    rows, pts = summarize_shards(r["db_dir"], cfg.merge_shards)
                    r["rows"] = rows
                    r["matches"] = matches(rows, pts, ref)
                    shutil.rmtree(run_dir, ignore_errors=True)
                    runs.append(r)
                best = min(runs, key=lambda x: x["total_seconds"])
                best.pop("db_dir", None)
                best.update(job=job, workers=w)
                results["jobs"].append(best)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)

    print()
    print(
        f"{cpus} CPUs; {args.points:,} pings; {args.source_partitions} source partitions -> "
        f"{args.merge_shards} merge shards; {args.threads_per_worker} Rayon thread/worker; "
        f"best of {args.runs}."
    )
    print()
    lines = []
    for job in jobs:
        job_rows = [r for r in results["jobs"] if r["job"] == job]
        base = next((r["total_seconds"] for r in job_rows if r["workers"] == 1), None)
        for r in job_rows:
            lines.append(
                [
                    job,
                    str(r["workers"]),
                    f"{r['ingest_seconds']:.2f}",
                    f"{r['merge_seconds']:.2f}",
                    f"{r['total_seconds']:.2f}",
                    f"{r['pings'] / r['total_seconds']:,.0f}",
                    f"{base / r['total_seconds']:.2f}x" if base else "",
                    f"{r['rows']:,}",
                    r["matches"],
                ]
            )
    table_out(
        [
            "Job",
            "Workers",
            "Ingest (s)",
            "Merge (s)",
            "Total (s)",
            "Pings/s",
            "Speed-up",
            "Rows",
            "Matches",
        ],
        lines,
        args.markdown,
    )
    for job, ref in results["references"].items():
        print(
            f"\n{job}: single-process points_to_cells on {args.points:,} pings: "
            f"{ref['seconds']:.2f} s ({ref['rows']:,} rows)."
        )
    if args.json:
        args.json.write_text(json.dumps(results, indent=2, default=str))


if __name__ == "__main__":
    main()
