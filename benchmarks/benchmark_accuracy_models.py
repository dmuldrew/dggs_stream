"""Cost and error of the accuracy models of `points_to_cells`: samples of a disk against its
exact area shares, for radii from a fraction of a cell to a hundred cells.

    python benchmarks/benchmark_accuracy_models.py [--points 20000] [--grid h3] [--resolution 9]

Error is the share of a point put in the wrong cells, averaged over the points: half the sum
of the differences from the exact shares. Needs pyarrow and a release build of the bindings.
"""

import argparse
import random
import time

import pyarrow as pa

from dggs_stream import point_shares

MODELS = (("disk", 8), ("disk", 32), ("disk", 1024), ("exact", 32))


def by_cell(shares, grid):
    keys = zip(shares["point"].to_pylist(), shares[f"{grid}_index"].to_pylist())
    return dict(zip(keys, shares["fraction"].to_pylist()))


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--points", type=int, default=20_000)
    parser.add_argument("--grid", default="h3")
    parser.add_argument("--resolution", type=int, default=9)
    parser.add_argument("--radii", type=float, nargs="+", default=[20, 100, 400, 1600])
    args = parser.parse_args()
    rng = random.Random(1)
    n = args.points
    lon = [rng.uniform(-10, 30) for _ in range(n)]
    lat = [rng.uniform(35, 60) for _ in range(n)]
    print("radius_m,model,samples,cells_per_point,us_per_point,misplaced_percent")
    for radius in args.radii:
        points = pa.table({"lon": lon, "lat": lat, "radius": [float(radius)] * n})

        def shares(model, samples, points=points):
            return point_shares(points, args.resolution, accuracy="radius",
                                accuracy_model=model, accuracy_samples=samples,
                                grid=args.grid)

        exact = by_cell(shares("exact", 1), args.grid)
        for model, samples in MODELS:
            best = float("inf")
            for _ in range(3):
                start = time.perf_counter()
                table = shares(model, samples)
                best = min(best, time.perf_counter() - start)
            got = by_cell(table, args.grid)
            wrong = sum(abs(exact.get(k, 0.0) - got.get(k, 0.0)) for k in exact.keys() | got.keys())
            print(f"{radius:g},{model},{samples if model == 'disk' else ''},"
                  f"{len(got) / n:.1f},{best / n * 1e6:.2f},{100 * wrong / 2 / n:.3f}", flush=True)


if __name__ == "__main__":
    main()
