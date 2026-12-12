"""Windowed point aggregation: dggs_stream's own event-time windows against PyFlink.

The same ping feed (NDJSON, event time in order up to a few seconds of jitter) is
aggregated per (window, cell) by:

- **Flink, built-ins only**: the same window query with the cell replaced by a rounded
  coordinate (`FLOOR(lon * 100)`), so no Python runs. This is the floor: JSON reading,
  watermarks, window state and mini-cluster start-up, which every Flink row pays.
- **Flink + scalar UDF**: `h3_cell(lon, lat, 9)` as a row-at-a-time Python UDF, the level-1
  pattern in docs/stream-processors.md.
- **Flink + pandas UDF**: the same cell from a vectorized (`func_type="pandas"`) UDF that
  indexes each Arrow batch with `point_shares`. The strongest Flink option for plain cells.
- **Flink + table function** (spread scenario): `point_shares` per point as a `LATERAL
  TABLE`, emitting one row per (point, resolution, cell share), the level-2 pattern.
  PyFlink has no vectorized table function, so this one runs row at a time.
- **dggs_stream Python**: `points_to_cells(time=..., window=...)` over the NDJSON read with
  `pyarrow.json` (the read is timed).
- **dggs_stream CLI**: `dggs-stream-cli points file.ndjson ... --window` (if built).

Scenarios (`--scenarios`):

- `plain`: one cell per point at resolution 9; count and mean speed per 1-minute window.
- `spread`: points with accuracy radii (15 m or 120 m) spread over 32 samples at
  resolutions 7 and 9; weighted count and mean speed per 1-minute window. Uses
  `--spread-points`, since the row-at-a-time table function is slow.
- `sliding`: as `plain`, in 10-minute windows sliding every minute (Flink `HOP`,
  `points_to_cells(window=600, slide=60)`).

Every engine uses the same watermark (latest time minus 10 s) and the same late-point rule,
so each run's (window, cell) row count and total point count are compared, and a mismatch
is flagged. Times are wall clock, end to end: Flink jobs write their windows to a JSON file
sink (read back afterwards, untimed), and each includes its mini-cluster start-up, so
compare against the built-in floor to see what Python adds. An untimed warm-up job runs
first, since the first job also starts the JVM gateway.

With `--memory` (Linux), each engine also runs once more, untimed, in a fresh process, and
its peak memory is sampled every 20 ms from `/proc`: the proportional set size (PSS, so
shared libraries are not counted once per process) of every process the run starts, by
kind. A Flink run counts its Python driver, JVM and Python UDF workers; a dggs_stream
Python run, its Python process (pyarrow's JSON read included); a CLI run, the CLI alone.

Setup (PyFlink supports Python 3.9-3.12 and needs Java 11+):

    cargo build --release -p dggs-stream-python --lib
    cargo build --release -p dggs-stream-cli
    python3.11 -m venv .venv-flink
    .venv-flink/bin/pip install apache-flink pyarrow
    DGGS_STREAM_PYTHON_LIB=$PWD/target/release/libdggs_stream_python.so \\
    PYTHONPATH=$PWD/crates/dggs-stream-python/python \\
        .venv-flink/bin/python benchmarks/benchmark_pyflink.py --markdown

The Flink Python workers inherit `DGGS_STREAM_PYTHON_LIB` and `PYTHONPATH`.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import random
import shutil
import subprocess
import sys
import tempfile
import time
from functools import partial
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
T0 = 1_767_225_600_000  # 2026-01-01T00:00:00Z, epoch milliseconds
LATENESS_S = 10
JITTER_MS = 3_000


# -- input -------------------------------------------------------------------------------


def write_pings(path: Path, n: int, minutes: float, spread: bool, seed: int = 7) -> None:
    """`n` pings over `minutes` of event time near Paris, in time order up to
    `JITTER_MS`. `ts` is epoch milliseconds (Flink, Python); `t` the same in seconds (CLI).
    With `spread`, each ping has an accuracy radius of 15 m or 120 m."""
    rng = random.Random(seed)
    span = minutes * 60_000
    with path.open("w") as f:
        for i in range(n):
            ts = T0 + int(i * span / n) + rng.randint(-JITTER_MS, JITTER_MS)
            rec = {
                "device": rng.randrange(500),
                "ts": ts,
                "t": ts / 1000,
                "lon": 2.25 + rng.uniform(0, 0.2),
                "lat": 48.80 + rng.uniform(0, 0.12),
                "speed": rng.gauss(8, 3),
                "acc": rng.choice([15.0, 120.0]) if spread else None,
            }
            f.write(json.dumps(rec, separators=(",", ":")))
            f.write("\n")


# -- Flink -------------------------------------------------------------------------------

PINGS_DDL = """
    CREATE TABLE pings (
        device BIGINT, ts BIGINT, lon DOUBLE, lat DOUBLE, speed DOUBLE, acc DOUBLE,
        rowtime AS TO_TIMESTAMP_LTZ(ts, 3),
        WATERMARK FOR rowtime AS rowtime - INTERVAL '{lateness}' SECOND
    ) WITH ('connector' = 'filesystem', 'path' = '{path}', 'format' = 'json')"""


def flink_env(parallelism: int):
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.table import StreamTableEnvironment

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(parallelism)
    t_env = StreamTableEnvironment.create(env)
    config = t_env.get_config()
    config.set("python.executable", sys.executable)
    config.set("table.local-time-zone", "UTC")
    return t_env


def window_clause(view: str, sliding: bool) -> str:
    if sliding:
        return (
            f"TABLE(HOP(TABLE {view}, DESCRIPTOR(rowtime), "
            "INTERVAL '1' MINUTE, INTERVAL '10' MINUTE))"
        )
    return f"TABLE(TUMBLE(TABLE {view}, DESCRIPTOR(rowtime), INTERVAL '1' MINUTE))"


def scalar_udf():
    from pyflink.table import DataTypes
    from pyflink.table.udf import udf

    import dggs_stream

    @udf(result_type=DataTypes.BIGINT())
    def h3_cell(lon, lat, resolution):
        if lon is None or lat is None:
            return None
        return dggs_stream.lonlat_to_cell(lon, lat, resolution)

    return h3_cell


def pandas_udf(resolution: int):
    from pyflink.table import DataTypes
    from pyflink.table.udf import udf

    @udf(result_type=DataTypes.BIGINT(), func_type="pandas")
    def h3_cells(lon, lat):
        import numpy as np
        import pandas as pd
        import pyarrow as pa

        import dggs_stream

        points = pa.table(
            {
                "lon": pa.Array.from_pandas(lon, type=pa.float64()),
                "lat": pa.Array.from_pandas(lat, type=pa.float64()),
            }
        )
        shares = dggs_stream.point_shares(points, resolution)
        cells = shares.column("h3_index").cast(pa.int64()).to_numpy()
        if len(cells) == len(lon):
            return pd.Series(cells)
        # Some points have no cell: PyFlink takes nulls only from an object Series.
        out = np.full(len(lon), None, dtype=object)
        out[shares.column("point").to_numpy()] = cells
        return pd.Series(out)

    return h3_cells


def shares_udtf(resolutions, samples: int):
    from pyflink.table import DataTypes
    from pyflink.table.udf import udtf

    @udtf(result_types=[DataTypes.INT(), DataTypes.BIGINT(), DataTypes.DOUBLE()])
    def shares(lon, lat, acc):
        import pyarrow as pa

        import dggs_stream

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
            accuracy_samples=samples,
        )
        yield from zip(
            rows.column("resolution").to_pylist(),
            rows.column("h3_index").to_pylist(),
            rows.column("fraction").to_pylist(),
        )

    return shares


def run_flink(path: Path, variant: str, scenario: str, parallelism: int, out: Path) -> dict:
    """Run one Flink job into a JSON file sink, then read the files back for its rows and
    total points. (Collecting results to the client with `execute().collect()` runs at
    under a thousand rows a second, which would time the client rather than the job.)"""
    shutil.rmtree(out, ignore_errors=True)
    t_env = flink_env(parallelism)
    sliding = scenario == "sliding"
    start = time.perf_counter()
    t_env.execute_sql(PINGS_DDL.format(lateness=LATENESS_S, path=path))
    if scenario == "spread":
        if variant != "udtf":
            raise ValueError(variant)
        t_env.create_temporary_function("cell_shares", shares_udtf((7, 9), 32))
        t_env.execute_sql(
            """
            CREATE TEMPORARY VIEW src AS
            SELECT p.rowtime, p.speed, s.resolution AS res, s.cell, s.fraction AS w
            FROM pings AS p, LATERAL TABLE(cell_shares(p.lon, p.lat, p.acc))
                AS s(resolution, cell, fraction)"""
        )
    else:
        if variant == "builtin":
            cell = "CAST(FLOOR(lon * 100) * 100000 + FLOOR(lat * 100) AS BIGINT)"
        elif variant == "scalar":
            t_env.create_temporary_function("h3_cell", scalar_udf())
            cell = "h3_cell(lon, lat, 9)"
        elif variant == "pandas":
            t_env.create_temporary_function("h3_cells", pandas_udf(9))
            cell = "h3_cells(lon, lat)"
        else:
            raise ValueError(variant)
        t_env.execute_sql(
            f"""
            CREATE TEMPORARY VIEW src AS
            SELECT rowtime, speed, 9 AS res, {cell} AS cell, CAST(1 AS DOUBLE) AS w FROM pings"""
        )
    t_env.execute_sql(
        f"""
        CREATE TABLE sink (
            window_start STRING, res INT, cell BIGINT, points DOUBLE, mean_speed DOUBLE
        ) WITH ('connector' = 'filesystem', 'path' = '{out}', 'format' = 'json')"""
    )
    t_env.execute_sql(
        f"""
        INSERT INTO sink
        SELECT CAST(window_start AS STRING), res, cell, SUM(w),
               SUM(w * speed) / SUM(w)
        FROM {window_clause('src', sliding)}
        WHERE cell IS NOT NULL
        GROUP BY window_start, window_end, res, cell"""
    ).wait()
    seconds = time.perf_counter() - start
    rows = 0
    points: dict = {}
    for part in out.rglob("*"):
        if not part.is_file() or part.name.startswith("."):
            continue
        with part.open() as f:
            for line in f:
                row = json.loads(line)
                rows += 1
                points[row["res"]] = points.get(row["res"], 0.0) + row["points"]
    return {"seconds": seconds, "rows": rows, "points": points}


# -- dggs_stream -------------------------------------------------------------------------


def window_args(scenario: str) -> dict:
    if scenario == "sliding":
        return {"window": 600, "slide": 60}
    return {"window": 60}


def run_python(path: Path, scenario: str) -> dict:
    import pyarrow as pa
    import pyarrow.json as pj

    import dggs_stream

    start = time.perf_counter()
    table = pj.read_json(path)
    table = table.set_column(
        table.schema.get_field_index("ts"), "ts", table.column("ts").cast(pa.int64())
    )
    spread = scenario == "spread"
    out = dggs_stream.points_to_cells(
        table,
        [7, 9] if spread else 9,
        value="speed",
        accuracy="acc" if spread else None,
        time="ts",
        allowed_lateness=LATENESS_S * 1000,
        **{k: v * 1000 for k, v in window_args(scenario).items()},
    )
    seconds = time.perf_counter() - start
    points: dict = {}
    for res, count in zip(out.column("resolution").to_pylist(), out.column("count").to_pylist()):
        points[res] = points.get(res, 0.0) + count
    return {"seconds": seconds, "rows": out.num_rows, "points": points}


def run_cli(cli: Path, path: Path, scenario: str, workdir: Path) -> dict:
    spread = scenario == "spread"
    out_path = workdir / f"cli-{scenario}.jsonl"
    args = [str(cli), "points", str(path), "-r", "7,9" if spread else "9",
            "--value", "speed", "--time", "t",
            "--allowed-lateness", str(LATENESS_S), "-o", str(out_path)]
    for key, value in window_args(scenario).items():
        args += [f"--{key}", str(value)]
    if spread:
        args += ["--accuracy", "acc"]
    start = time.perf_counter()
    subprocess.run(args, check=True, capture_output=True)
    seconds = time.perf_counter() - start
    rows = 0
    points: dict = {}
    with out_path.open() as f:
        for line in f:
            row = json.loads(line)
            rows += 1
            points[row["resolution"]] = points.get(row["resolution"], 0.0) + row["count"]
    return {"seconds": seconds, "rows": rows, "points": points}


# -- driver ------------------------------------------------------------------------------

ENGINES = {
    "plain": ["flink-builtin", "flink-scalar", "flink-pandas", "python", "cli"],
    "spread": ["flink-udtf", "python", "cli"],
    "sliding": ["flink-builtin", "flink-scalar", "flink-pandas", "python", "cli"],
}

LABELS = {
    "flink-builtin": "Flink, built-ins only (floor; no cells)",
    "flink-scalar": "Flink + scalar Python UDF",
    "flink-pandas": "Flink + pandas UDF",
    "flink-udtf": "Flink + table function",
    "python": "dggs_stream points_to_cells",
    "cli": "dggs-stream-cli points",
}


# -- memory ------------------------------------------------------------------------------

def _process_tree(root: int) -> list[int]:
    """`root` and every process below it."""
    children: dict[int, list[int]] = {}
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/stat") as f:
                ppid = int(f.read().rsplit(")", 1)[1].split()[1])
        except (OSError, IndexError, ValueError):
            continue
        children.setdefault(ppid, []).append(int(entry))
    tree, todo = [], [root]
    while todo:
        pid = todo.pop()
        tree.append(pid)
        todo += children.get(pid, [])
    return tree


def _pss_kib(pid: int) -> int:
    try:
        with open(f"/proc/{pid}/smaps_rollup") as f:
            for line in f:
                if line.startswith("Pss:"):
                    return int(line.split()[1])
    except OSError:
        pass
    return 0


def _process_kind(pid: int, root: int) -> str:
    if pid == root:
        return "driver"
    try:
        name = os.path.basename(os.readlink(f"/proc/{pid}/exe"))
    except OSError:
        return "other"
    if name == "java":
        return "jvm"
    if name.startswith("python"):
        return "udf_workers"
    if name == "dggs-stream-cli":
        return "cli"
    return "other"


def measure_memory(scenario: str, engine: str, path: Path, args, workdir: Path) -> dict:
    """Peak PSS (MiB) of one untimed run of `engine` in a fresh process, by kind."""
    command = [
        sys.executable, str(Path(__file__).resolve()), "--one", scenario, engine, str(path),
        "--parallelism", str(args.parallelism), "--cli", str(args.cli.resolve()),
    ]
    # Without the gateway settings PyFlink leaves here, so the run starts its own JVM.
    env = {k: v for k, v in os.environ.items() if not k.startswith("PYFLINK_")}
    proc = subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                            cwd=workdir, env=env)
    counted = {"cli"} if engine == "cli" else None
    peak_total, peak = 0, {}
    while proc.poll() is None:
        now: dict[str, int] = {}
        for pid in _process_tree(proc.pid):
            kind = _process_kind(pid, proc.pid)
            now[kind] = now.get(kind, 0) + _pss_kib(pid)
        now = {k: v for k, v in now.items() if counted is None or k in counted}
        peak_total = max(peak_total, sum(now.values()))
        for kind, kib in now.items():
            peak[kind] = max(peak.get(kind, 0), kib)
        time.sleep(0.02)
    if proc.returncode != 0:
        raise RuntimeError(f"{scenario} {engine} memory run failed: {proc.stderr.read().decode()}")
    return {"peak_mib": round(peak_total / 1024),
            **{f"{k}_mib": round(v / 1024) for k, v in sorted(peak.items())}}


def engine_run(engine: str, scenario: str, path: Path, args, workdir: Path):
    """A function that runs `engine` once on `path` and returns its result."""
    if engine.startswith("flink-"):
        variant = engine.removeprefix("flink-")
        out = workdir / f"flink-{scenario}-{variant}-{time.monotonic_ns()}"
        return partial(run_flink, path, variant, scenario, args.parallelism, out)
    if engine == "python":
        return partial(run_python, path, scenario)
    return partial(run_cli, args.cli, path, scenario, workdir)


def best_of(runs: int, fn) -> dict:
    results = [fn() for _ in range(runs)]
    best = min(results, key=lambda r: r["seconds"])
    best["all_seconds"] = [r["seconds"] for r in results]
    return best


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--points", type=int, default=200_000)
    parser.add_argument("--spread-points", type=int, default=20_000)
    parser.add_argument("--minutes", type=float, default=60.0)
    parser.add_argument("--scenarios", default="plain,spread,sliding")
    parser.add_argument("--engines", default=None,
                        help="comma-separated subset of " + ", ".join(LABELS))
    parser.add_argument("--parallelism", type=int, default=os.cpu_count() or 1)
    parser.add_argument("--runs", type=int, default=1, help="runs per engine; best kept")
    parser.add_argument("--cli", type=Path, default=ROOT / "target/release/dggs-stream-cli")
    parser.add_argument("--markdown", action="store_true")
    parser.add_argument("--json", type=Path, help="also write the results here")
    parser.add_argument("--memory", action="store_true",
                        help="also measure each engine's peak memory (Linux), in one more run")
    parser.add_argument("--one", nargs=3, metavar=("SCENARIO", "ENGINE", "INPUT"),
                        help=argparse.SUPPRESS)
    args = parser.parse_args()

    if args.one:
        # A --memory run: one engine, once, in this fresh process.
        scenario, engine, path = args.one
        engine_run(engine, scenario, Path(path), args, Path.cwd())()
        return
    if args.memory and not Path("/proc/self/smaps_rollup").exists():
        parser.error("--memory needs Linux /proc/<pid>/smaps_rollup")

    wanted = set(args.engines.split(",")) if args.engines else None
    workdir = Path(tempfile.mkdtemp(prefix="dggs-pyflink-bench-"))
    results = []
    try:
        if not wanted or any(e.startswith("flink-") for e in wanted):
            # Untimed: the first job also starts the JVM gateway and loads the classes.
            print("warm-up: one small Flink job ...", file=sys.stderr, flush=True)
            warm = workdir / "warm-up.ndjson"
            write_pings(warm, 1_000, 5, spread=False)
            run_flink(warm, "scalar", "plain", args.parallelism, workdir / "warm-up-out")
        for scenario in args.scenarios.split(","):
            n = args.spread_points if scenario == "spread" else args.points
            path = workdir / f"pings-{scenario}.ndjson"
            write_pings(path, n, args.minutes, spread=scenario == "spread")
            for engine in ENGINES[scenario]:
                if wanted and engine not in wanted:
                    continue
                if engine == "cli" and not args.cli.exists():
                    print(f"skip cli: {args.cli} not built", file=sys.stderr)
                    continue
                print(f"{scenario}: {engine} ...", file=sys.stderr, flush=True)
                r = best_of(args.runs, lambda e=engine, sc=scenario, p=path:
                            engine_run(e, sc, p, args, workdir)())
                r.update(scenario=scenario, engine=engine, input_points=n)
                if args.memory:
                    r["memory"] = measure_memory(scenario, engine, path, args, workdir)
                results.append(r)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)

    report(results, args)
    if args.json:
        args.json.write_text(json.dumps(results, indent=2, default=str))


MEMORY_KINDS = {"jvm": "JVM", "udf_workers": "Python UDF workers", "driver": "Python",
                "cli": "CLI", "other": "other"}


def memory_cells(memory: dict | None) -> list[str]:
    """The peak memory and its largest parts, for the report."""
    if not memory:
        return ["", ""]
    parts = [(memory[f"{k}_mib"], label) for k, label in MEMORY_KINDS.items()
             if memory.get(f"{k}_mib")]
    parts.sort(reverse=True)
    return [f"{memory['peak_mib']:,}",
            ", ".join(f"{label} {mib:,}" for mib, label in parts if mib >= 1)]


def report(results: list, args) -> None:
    print()
    print(f"Points: {args.points:,} (spread: {args.spread_points:,}) over {args.minutes:g} "
          f"minutes; Flink parallelism {args.parallelism}; best of {args.runs}; "
          f"{os.cpu_count()} CPUs.")
    for scenario in dict.fromkeys(r["scenario"] for r in results):
        rows = [r for r in results if r["scenario"] == scenario]
        reference = next((r for r in rows if r["engine"] == "python"), None)
        print()
        print(f"{scenario}:" if not args.markdown else f"**{scenario}**")
        print()
        header = ["Engine", "Seconds", "Points/s", "Rows", "Points counted", "Matches"]
        memory = any("memory" in r for r in rows)
        if memory:
            header += ["Peak memory (MiB)", "Of which"]
        lines = []
        for r in rows:
            total = sum(r["points"].values())
            if r["engine"] == "flink-builtin" or reference is None:
                match = "n/a"
            else:
                same_rows = r["rows"] == reference["rows"]
                same_points = all(
                    math.isclose(r["points"].get(k, 0.0), v, rel_tol=1e-9, abs_tol=1e-6)
                    for k, v in reference["points"].items()
                )
                match = "yes" if same_rows and same_points else "NO"
            lines.append([
                LABELS[r["engine"]],
                f"{r['seconds']:.2f}",
                f"{r['input_points'] / r['seconds']:,.0f}",
                f"{r['rows']:,}",
                f"{total:,.1f}",
                match,
            ])
            if memory:
                lines[-1] += memory_cells(r.get("memory"))
        if args.markdown:
            print("| " + " | ".join(header) + " |")
            print("| " + " | ".join(["---"] * len(header)) + " |")
            for line in lines:
                print("| " + " | ".join(line) + " |")
        else:
            widths = [max(len(x) for x in col) for col in zip(header, *lines)]
            for line in [header, *lines]:
                print("  ".join(x.ljust(w) for x, w in zip(line, widths)))


if __name__ == "__main__":
    main()
