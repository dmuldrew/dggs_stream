"""Scaling out: dggs_stream threads, Flink parallelism, and the two-stage partial merge.

`benchmark_pyflink.py` compares engines at one parallelism. This one asks how each scales,
and what the documented scale-out layout (`points_to_cells(partial=True)` per shard, then
`merge_partials` per cell) costs inside Flink. Parts (`--parts`):

- `threads`: `points_to_cells` in one process at each `--threads` count
  (`RAYON_NUM_THREADS`, a fresh process per count), on `plain` (resolution 9, count and
  mean) and `spread` (accuracy spread at resolutions 7 and 9, with p50/p90) pings.
- `flink`: at each `--parallelism`, with the pings split into one file per source task:
  - **SQL + pandas UDF**: the plain query of `benchmark_pyflink.py`.
  - **two-stage, per-cell merge**: the layout of `partial_quantiles` in
    `examples/streaming/pyflink_cells.py` as first written: partials per (device shard,
    window), then one `merge_partials` call per (window, resolution, cell).
  - **two-stage, batched merge**: the same partials, merged per (window, hashed cell %
    16), so each `merge_partials` call takes many cells at once.
  Each run is checked against `points_to_cells` on the same pings (rows and points per
  resolution). Splitting matters: a source task reads its files one after another, so
  with several time-ordered files per task, the later files arrive behind the watermark
  and are dropped as late.
- `shuffle`: the payload bytes the two-stage layout sends from stage 1 to the merge (key
  plus partial state per row, without serialization framing), against sending the raw pings (6 fields of 8 bytes), by
  resolution, window length and number of device shards. In process, no Flink.

Each timed run also reports how busy the machine's CPUs were (from `/proc/stat`, Linux),
since a mini-cluster at parallelism p on a machine with p cores shares them with the JVM,
the Python workers and the driver.

Setup: as in `benchmark_pyflink.py`, then

    DGGS_STREAM_PYTHON_LIB=$PWD/target/release/libdggs_stream_python.so \\
    PYTHONPATH=$PWD/crates/dggs-stream-python/python \\
        .venv-flink/bin/python benchmarks/benchmark_pyflink_scaling.py --markdown

`threads` and `shuffle` need only `pyarrow` and `dggs_stream`.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "examples" / "streaming"
sys.path.insert(0, str(Path(__file__).resolve().parent))

from benchmark_pyflink import LATENESS_S, run_flink, write_pings  # noqa: E402

MERGE_SHARDS = 16
RAW_BYTES = 6 * 8  # device, ts, lon, lat, speed, acc
KEY_BYTES = 8 + 4 + 8  # window start, resolution, cell: PARTIAL_TYPE's long, int, long


# -- helpers -----------------------------------------------------------------------------


def cpu_ticks() -> tuple[int, int] | None:
    """(busy, total) jiffies since boot, or None off Linux."""
    try:
        with open("/proc/stat") as f:
            fields = [int(x) for x in f.readline().split()[1:]]
    except OSError:
        return None
    idle = fields[3] + (fields[4] if len(fields) > 4 else 0)
    return sum(fields) - idle, sum(fields)


def timed(fn) -> dict:
    """Run `fn`, adding the share of all CPUs that were busy meanwhile."""
    before = cpu_ticks()
    result = fn()
    after = cpu_ticks()
    if before and after and after[1] > before[1]:
        result["cpu_busy"] = (after[0] - before[0]) / (after[1] - before[1])
    return result


def read_pings(path: Path):
    import pyarrow as pa
    import pyarrow.json as pj

    table = pj.read_json(path)
    return table.set_column(
        table.schema.get_field_index("ts"), "ts", table.column("ts").cast(pa.int64())
    )


def split_by_device(path: Path, parts: int, out: Path) -> Path:
    """`path`'s lines in `parts` files by device, each still in time order."""
    out.mkdir(parents=True, exist_ok=True)
    files = [(out / f"part-{i}.ndjson").open("w") for i in range(parts)]
    try:
        with path.open() as f:
            for line in f:
                files[json.loads(line)["device"] % parts].write(line)
    finally:
        for f in files:
            f.close()
    return out


def points_by_resolution(resolutions, counts) -> dict:
    points: dict = {}
    for res, count in zip(resolutions, counts):
        points[res] = points.get(res, 0.0) + count
    return points


def matches(result: dict, reference: dict) -> str:
    same_rows = result["rows"] == reference["rows"]
    same_points = all(
        math.isclose(result["points"].get(k, 0.0), v, rel_tol=1e-9, abs_tol=1e-6)
        for k, v in reference["points"].items()
    )
    return "yes" if same_rows and same_points else "NO"


# -- threads -----------------------------------------------------------------------------


def run_points(path: Path, job: str) -> dict:
    """One in-process `points_to_cells` run on pings already in memory (read untimed)."""
    import dggs_stream

    table = read_pings(path)
    kwargs = dict(value="speed", time="ts", window=60_000, allowed_lateness=LATENESS_S * 1000)
    if job == "spread":
        kwargs.update(accuracy="acc", quantiles="p50,p90")
    resolutions = [7, 9] if job == "spread" else 9
    start = time.perf_counter()
    out = dggs_stream.points_to_cells(table, resolutions, **kwargs)
    seconds = time.perf_counter() - start
    return {"seconds": seconds, "rows": out.num_rows,
            "points": points_by_resolution(out.column("resolution").to_pylist(),
                                           out.column("count").to_pylist())}


def run_threads(path: Path, job: str, threads: int) -> dict:
    env = dict(os.environ, RAYON_NUM_THREADS=str(threads))
    command = [sys.executable, str(Path(__file__).resolve()), "--one", job, str(path)]
    proc = subprocess.run(command, env=env, check=True, capture_output=True, text=True)
    return json.loads(proc.stdout.strip().splitlines()[-1])


# -- Flink two-stage ---------------------------------------------------------------------


def two_stage_reference(path: Path) -> dict:
    """What the two-stage jobs compute, in one `points_to_cells` call."""
    import dggs_stream

    out = dggs_stream.points_to_cells(
        read_pings(path), [7, 9], value="speed", accuracy="acc", time="ts", window=60_000,
        allowed_lateness=LATENESS_S * 1000, columns=["resolution", "count"],
    )
    return {"rows": out.num_rows,
            "points": points_by_resolution(out.column("resolution").to_pylist(),
                                           out.column("count").to_pylist())}


def cell_shard(cell: int, shards: int) -> int:
    """A cell's merge shard. H3 indexes below resolution 15 end in runs of 1 bits (the
    unused finer digits), so `cell % shards` sends every cell to one shard: mix first
    (the SplitMix64 finalizer)."""
    x = cell & 0xFFFFFFFFFFFFFFFF
    x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & 0xFFFFFFFFFFFFFFFF
    x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & 0xFFFFFFFFFFFFFFFF
    return (x ^ (x >> 31)) % shards


def merge_window():
    """A window function merging every partial of its key, one `merge_partials` call."""
    import pyarrow as pa
    import pyflink_cells as pf
    from pyflink.common import Row
    from pyflink.datastream.functions import ProcessWindowFunction

    import dggs_stream

    class MergePartials(ProcessWindowFunction):
        def process(self, key, context, elements):
            rows = list(elements)
            merged = dggs_stream.merge_partials(
                pa.table({
                    "resolution": pa.array([r[1] for r in rows], pa.uint8()),
                    "h3_index": pa.array([r[2] for r in rows], pa.int64()),
                    dggs_stream.PARTIAL_STATE_COLUMN: pa.array([r[3] for r in rows],
                                                               pa.binary()),
                }),
                quantiles=pf.QUANTILES,
                columns=["resolution", "h3_index", *pf.STATS],
            )
            columns = [merged.column(c).to_pylist()
                       for c in ["resolution", "h3_index", *pf.STATS]]
            for values in zip(*columns):
                yield Row(rows[0][0], *values)

    return MergePartials()


def two_stage(pings, merge: str, shards: int, resolutions=(7, 9)):
    """Partials per (device shard, window), merged either per (window, resolution, cell),
    one `merge_partials` call per cell, or per (window, cell hash % MERGE_SHARDS)."""
    import pyflink_cells as pf
    from pyflink.common import Duration, Types, WatermarkStrategy
    from pyflink.common.time import Time
    from pyflink.datastream.window import TumblingEventTimeWindows

    window = Time.minutes(1)
    partials = (
        pings.assign_timestamps_and_watermarks(
            WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(LATENESS_S))
            .with_timestamp_assigner(pf.EventTime()))
        .key_by(lambda r: (r.device or 0) % shards, key_type=Types.LONG())
        .window(TumblingEventTimeWindows.of(window))
        .process(pf.PartialCells(resolutions), output_type=pf.PARTIAL_TYPE)
    )
    if merge == "per-cell":
        keyed = partials.key_by(lambda r: (r[0], r[1], r[2]),
                                key_type=Types.TUPLE([Types.LONG(), Types.INT(), Types.LONG()]))
    else:
        keyed = partials.key_by(lambda r: (r[0], cell_shard(r[2], MERGE_SHARDS)),
                                key_type=Types.TUPLE([Types.LONG(), Types.INT()]))
    return (keyed.window(TumblingEventTimeWindows.of(window))
            .process(merge_window(), output_type=pf.RESULT_TYPE))


def run_two_stage(path: Path, merge: str, parallelism: int, shards: int, out: Path) -> dict:
    """One two-stage job into a JSON file sink, read back (untimed) for rows and points."""
    import pyflink_cells as pf
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.table import StreamTableEnvironment

    shutil.rmtree(out, ignore_errors=True)
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(parallelism)
    t_env = StreamTableEnvironment.create(env)
    t_env.get_config().set("python.executable", sys.executable)
    t_env.get_config().set("table.local-time-zone", "UTC")
    start = time.perf_counter()
    t_env.execute_sql(
        f"""CREATE TABLE pings (device BIGINT, ts BIGINT, lon DOUBLE, lat DOUBLE,
            speed DOUBLE, acc DOUBLE)
            WITH ('connector' = 'filesystem', 'path' = '{path}', 'format' = 'json')"""
    )
    pings = t_env.to_data_stream(t_env.from_path("pings")).map(
        lambda r: r, output_type=pf.PING_TYPE)
    cells = two_stage(pings, merge, shards)
    t_env.execute_sql(
        "CREATE TABLE sink (window_start BIGINT, resolution INT, h3_index BIGINT, "
        + ", ".join(f"`{s}` DOUBLE" for s in pf.STATS)
        + f") WITH ('connector' = 'filesystem', 'path' = '{out}', 'format' = 'json')"
    )
    t_env.from_data_stream(cells).execute_insert("sink").wait()
    seconds = time.perf_counter() - start
    rows, points = 0, {}
    for part in out.rglob("*"):
        if part.is_file() and not part.name.startswith("."):
            with part.open() as f:
                for line in f:
                    row = json.loads(line)
                    rows += 1
                    points[row["resolution"]] = points.get(row["resolution"], 0.0) + row["count"]
    return {"seconds": seconds, "rows": rows, "points": points}


# -- shuffle volume ----------------------------------------------------------------------


def shuffle_volume(path: Path, shard_counts: list[int]) -> list[dict]:
    import pyarrow as pa
    import pyarrow.compute as pc

    import dggs_stream

    table = read_pings(path)
    table = table.set_column(table.schema.get_field_index("ts"), "ts",
                             table.column("ts").cast(pa.timestamp("ms")))
    device = table.column("device").to_numpy()
    configs = [(r, w, False) for r in (7, 9, 11) for w in (1, 5, 15)]
    configs += [(9, 1, True), (9, 15, True)]
    results = []
    for res, minutes, quantiles in configs:
        for shards in shard_counts:
            rows = state_bytes = 0
            for s in range(shards):
                part = table.filter(pa.array(device % shards == s))
                out = dggs_stream.points_to_cells(
                    part, res, value="speed", time="ts", window=minutes * 60, partial=True,
                    allowed_lateness=LATENESS_S,
                    quantiles="p50,p90" if quantiles else None,
                    columns=["resolution", "h3_index"],
                )
                rows += out.num_rows
                state_bytes += pc.sum(
                    pc.binary_length(out.column(dggs_stream.PARTIAL_STATE_COLUMN))
                ).as_py() or 0
            results.append({"resolution": res, "window_min": minutes, "quantiles": quantiles,
                            "shards": shards, "pings": table.num_rows, "partial_rows": rows,
                            "partial_bytes": rows * KEY_BYTES + state_bytes,
                            "raw_bytes": table.num_rows * RAW_BYTES})
    return results


# -- report ------------------------------------------------------------------------------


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


def heading(text: str, markdown: bool) -> None:
    print()
    print(f"**{text}**" if markdown else f"{text}:")
    print()


def cpu_cell(r: dict) -> str:
    return f"{r['cpu_busy']:.0%}" if "cpu_busy" in r else ""


def report(results: dict, args) -> None:
    md = args.markdown
    print()
    print(f"{os.cpu_count()} CPUs; best of {args.runs}.")
    if results.get("threads"):
        heading(f"points_to_cells by thread count ({args.points:,} pings)", md)
        lines = []
        for job in ("plain", "spread"):
            rows = [r for r in results["threads"] if r["job"] == job]
            base = next((r["seconds"] for r in rows if r["threads"] == 1), None)
            for r in rows:
                lines.append([job, str(r["threads"]), f"{r['seconds']:.2f}",
                              f"{base / r['seconds']:.2f}x" if base else "",
                              f"{r['rows']:,}"])
        table_out(["Job", "Threads", "Seconds", "Speed-up", "Rows"], lines, md)
    if results.get("flink"):
        sizes = {r["job"]: r["input_points"] for r in results["flink"]}
        heading("Flink by parallelism (one input file per source task)", md)
        lines = []
        for r in results["flink"]:
            lines.append([LABELS[r["job"]], f"{r['input_points']:,}", str(r["parallelism"]),
                          f"{r['seconds']:.2f}", f"{r['input_points'] / r['seconds']:,.0f}",
                          cpu_cell(r), f"{r['rows']:,}", r["matches"]])
        table_out(["Job", "Pings", "Parallelism", "Seconds", "Pings/s", "CPU busy", "Rows",
                   "Matches"], lines, md)
        for job, ref in results.get("references", {}).items():
            if job in sizes:
                print(f"\n{LABELS[job]}: points_to_cells on the same {sizes[job]:,} pings, "
                      f"in process: {ref['seconds']:.2f} s.")
    if results.get("shuffle"):
        heading("Two-stage shuffle: partial rows and bytes against raw pings", md)
        lines = []
        for r in results["shuffle"]:
            lines.append([str(r["resolution"]), f"{r['window_min']} min",
                          "p50, p90" if r["quantiles"] else "", str(r["shards"]),
                          f"{r['partial_rows']:,}", f"{r['partial_rows'] / r['pings']:.3f}",
                          f"{r['partial_bytes'] / r['partial_rows']:.0f}",
                          f"{r['partial_bytes'] / r['raw_bytes']:.1%}"])
        table_out(["Res", "Window", "Quantiles", "Shards", "Partial rows", "Rows per ping",
                   "Bytes per row", "Bytes vs raw"], lines, md)


# -- driver ------------------------------------------------------------------------------

LABELS = {
    "sql": "SQL + pandas UDF (plain)",
    "per-cell": "two-stage, per-cell merge",
    "batched": "two-stage, batched merge",
}


def best_of(runs: int, fn) -> dict:
    results = [fn() for _ in range(runs)]
    best = min(results, key=lambda r: r["seconds"])
    best["all_seconds"] = [r["seconds"] for r in results]
    return best


def ints(text: str) -> list[int]:
    return [int(x) for x in text.split(",")]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--parts", default="threads,flink,shuffle")
    parser.add_argument("--points", type=int, default=200_000,
                        help="pings for threads, Flink SQL and shuffle")
    parser.add_argument("--two-stage-points", type=int, default=20_000,
                        help="pings for the two-stage Flink jobs (the per-cell merge is slow)")
    parser.add_argument("--minutes", type=float, default=60.0)
    parser.add_argument("--threads", type=ints, default=None,
                        help="comma-separated thread counts (default 1, 2, 4 ... CPUs)")
    parser.add_argument("--parallelism", type=ints, default=None,
                        help="comma-separated Flink parallelisms (default as --threads)")
    parser.add_argument("--jobs", default="sql,per-cell,batched",
                        help="Flink jobs: comma-separated subset of " + ", ".join(LABELS))
    parser.add_argument("--shards", type=int, default=16,
                        help="device shards in the two-stage jobs' first stage")
    parser.add_argument("--shuffle-shards", type=ints, default=[1, 4, 16, 64])
    parser.add_argument("--runs", type=int, default=1, help="runs per measurement; best kept")
    parser.add_argument("--markdown", action="store_true")
    parser.add_argument("--json", type=Path, help="also write the results here")
    parser.add_argument("--one", nargs=2, metavar=("JOB", "INPUT"), help=argparse.SUPPRESS)
    args = parser.parse_args()

    if args.one:
        job, path = args.one
        print(json.dumps(best_of(args.runs, lambda: run_points(Path(path), job))))
        return

    cpus = os.cpu_count() or 1
    default_counts = [1 << i for i in range(cpus.bit_length()) if 1 << i <= cpus]
    if default_counts[-1] != cpus:
        default_counts.append(cpus)
    threads = args.threads or default_counts
    parallelism = args.parallelism or default_counts
    parts = set(args.parts.split(","))
    jobs = args.jobs.split(",")

    # The Flink Python workers import the example module, and inherit this.
    os.environ["PYTHONPATH"] = os.pathsep.join(
        [str(EXAMPLES), *filter(None, [os.environ.get("PYTHONPATH")])])
    sys.path.insert(0, str(EXAMPLES))

    workdir = Path(tempfile.mkdtemp(prefix="dggs-pyflink-scaling-"))
    results: dict = {}
    try:
        pings = workdir / "pings.ndjson"
        write_pings(pings, args.points, args.minutes, spread=True)

        if "threads" in parts:
            results["threads"] = []
            for job in ("plain", "spread"):
                for n in threads:
                    print(f"threads: {job} x{n} ...", file=sys.stderr, flush=True)
                    r = best_of(args.runs, lambda j=job, n=n: run_threads(pings, j, n))
                    r.update(job=job, threads=n)
                    results["threads"].append(r)

        if "flink" in parts:
            small = workdir / "pings-two-stage.ndjson"
            write_pings(small, args.two_stage_points, args.minutes, spread=True)
            references = {}
            if "sql" in jobs:
                references["sql"] = run_points(pings, "plain")
            two_stage = two_stage_reference(small)
            for job in ("per-cell", "batched"):
                if job in jobs:
                    references[job] = {**two_stage, "seconds": best_of(
                        args.runs, lambda: run_points(small, "spread"))["seconds"]}
            print("warm-up: one small Flink job ...", file=sys.stderr, flush=True)
            warm = workdir / "warm-up.ndjson"
            write_pings(warm, 1_000, 5, spread=False)
            run_flink(warm, "pandas", "plain", 1, workdir / "warm-up-out")
            results["flink"] = []
            for p in parallelism:
                for job in jobs:
                    source = pings if job == "sql" else small
                    split = split_by_device(source, p, workdir / f"{source.stem}-x{p}")
                    out = workdir / f"out-{job}-{p}-{time.monotonic_ns()}"
                    print(f"flink: {job} at parallelism {p} ...", file=sys.stderr, flush=True)
                    if job == "sql":
                        fn = lambda s=split, p=p, o=out: run_flink(s, "pandas", "plain", p, o)  # noqa: E731
                    else:
                        fn = lambda s=split, j=job, p=p, o=out: run_two_stage(  # noqa: E731
                            s, j, p, args.shards, o)
                    r = best_of(args.runs, lambda fn=fn: timed(fn))
                    r.update(job=job, parallelism=p,
                             input_points=args.points if job == "sql" else args.two_stage_points,
                             matches=matches(r, references[job]))
                    results["flink"].append(r)
            results["references"] = references

        if "shuffle" in parts:
            print("shuffle volume ...", file=sys.stderr, flush=True)
            results["shuffle"] = shuffle_volume(pings, args.shuffle_shards)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)

    report(results, args)
    if args.json:
        args.json.write_text(json.dumps(results, indent=2, default=str))


if __name__ == "__main__":
    main()
