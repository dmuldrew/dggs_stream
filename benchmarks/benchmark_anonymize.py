"""Run one workload per process for independent Linux peak RSS measurements."""

import argparse
import resource
import time

import pyarrow as pa

import dggs_stream


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", choices=("dense", "sparse", "large-k"))
    parser.add_argument("--rows", type=int, default=100_000)
    args = parser.parse_args()
    n = args.rows
    if n < 10 or n % 10:
        parser.error("--rows must be a positive multiple of 10")
    per_cell = {"dense": 10, "sparse": 1, "large-k": n}[args.case]
    k = n if args.case == "large-k" else 10
    data = pa.table({
        "lon": [160 * (i // per_cell) / (n // per_cell) for i in range(n)],
        "lat": [0.0] * n,
        "entity": range(n),
    })
    start = time.perf_counter()
    result, stats = dggs_stream.rollup_k_anonymous(
        data, grid="s2", resolution=24, min_resolution=0, k=k,
        aggregation_budget_mb=512, return_stats=True,
    )
    elapsed = time.perf_counter() - start
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    assert stats["input_cells"] == n // per_cell
    assert sum(result["count"].to_pylist()) == n
    print(f"{args.case} {n} rows, {elapsed:.3f}s, process peak {peak:.1f} MiB")


if __name__ == "__main__":
    main()
