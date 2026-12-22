"""Time grid_doctor (the tool behind DKRZ WaterPark) next to dggs_stream on the same ERA5.

Companion to `benchmark_era5_healpix.py`, which scores the cell values; this script
measures what each tool costs to produce them, on one machine, in fresh processes.

grid_doctor (BSD-3, DKRZ, https://github.com/freva-org/grid-doctor) remaps with a
sparse weight matrix that ESMF computes once per source grid and target level; each
field is then a sparse matrix product, and a pyramid's coarser levels are averaged from
the finest. dggs_stream computes cell statistics from the pixels on every scan. So
grid_doctor is timed in three steps:

- `weights`: compute the ESMF weights for level 7 and remap (one-off cost per grid);
- `apply`: remap with the stored weights (the cost per new batch of hours);
- `pyramid`: levels 0-7 from the stored weights (level 7 remapped, 6-0 coarsened).

against dggs_stream's `scan_zarr(grid="healpix")` at level 7 and at levels 0-7 in one
scan. Inputs:

- `ll`: the 0.25-degree lon/lat copy (`--data`, written by `benchmark_era5_cells.py`):
  `2m_temperature` and `total_precipitation`, `--steps` hours. Both tools read it.
- `n320`: native reduced Gaussian N320 `t2m` for the same hours from ARCO-ERA5, which
  is what WaterPark remapped. Only grid_doctor can read it (dggs_stream needs a 2-D
  raster). Cells get the same bounds as the exact reference in
  `benchmark_era5_healpix.py`: latitude bands whose areas are the Gaussian weights,
  longitude split evenly around each point. Neighbouring rows have different point
  counts, so each cell's top and bottom edges carry the corners of the cells above and
  below it (a conforming mesh for ESMF).

If `benchmark_era5_healpix.py` has cached its references and WaterPark values for level
7 under `<data dir>/healpix_runs`, grid_doctor's first-hour level-7 2 m temperature is
scored against them too (mean / max absolute error, K).

grid_doctor and ESMPy come from conda-forge (ESMF is not on PyPI), so this script runs
in that environment and starts dggs_stream with `--dggs-python`:

    micromamba create -p ./gdenv -c conda-forge python=3.12 grid-doctor esmpy zarr fsspec aiohttp
    ./gdenv/bin/python benchmarks/benchmark_grid_doctor.py --dggs-python .venv/bin/python --markdown
"""

import argparse
import datetime as dt
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from _report import peak_rss_mb, to_json

ARCO_N320 = "https://storage.googleapis.com/gcp-public-data-arco-era5/co/single-level-reanalysis.zarr-v2"
HTTP = {"client_kwargs": {"trust_env": True}}
REPO = Path(__file__).resolve().parents[1]
LEVEL = 7
GD_STEPS = ("weights", "apply", "pyramid", "write")


# --------------------------------------------------------------------------- inputs


def n320_store(cache: Path, start: str, steps: int) -> Path:
    """Native N320 t2m for `steps` hours as an unstructured Zarr store grid_doctor reads."""
    out = cache / f"n320_t2m_{start}_{steps}h.zarr"
    if (out / ".complete").exists():
        return out
    import numpy as np
    import xarray as xr
    import zarr

    g = zarr.open_group(ARCO_N320, mode="r", zarr_format=2, storage_options=HTTP)
    t = g["time"][:]
    h = int((dt.datetime.fromisoformat(start) - dt.datetime(1900, 1, 1)).total_seconds() // 3600)
    i = int(np.searchsorted(t, h))
    assert t[i] == h
    values = np.asarray(g["t2m"][i:i + steps], dtype=np.float32)
    lat = np.asarray(g["latitude"][:])
    lon = np.asarray(g["longitude"][:])
    lon_v, lat_v = n320_vertices(lat, lon)
    times = np.datetime64(start) + np.arange(steps).astype("timedelta64[h]")
    ds = xr.Dataset(
        {"t2m": (("time", "cell"), values),
         "lon_vertices": (("cell", "nv"), lon_v),
         "lat_vertices": (("cell", "nv"), lat_v)},
        coords={"time": times, "lat": ("cell", lat), "lon": ("cell", lon)})
    ds.to_zarr(out, mode="w", zarr_format=2, consolidated=True)
    (out / ".complete").write_text("")
    return out


def n320_vertices(lat, lon):
    """Corner (lon, lat) arrays (cell, nv), NaN-padded, counter-clockwise; each edge
    shared with the next row carries that row's corners so the mesh is conforming."""
    import numpy as np

    starts = np.flatnonzero(np.r_[True, np.diff(lat) != 0])
    counts = np.diff(np.r_[starts, len(lat)])
    nodes, weights = np.polynomial.legendre.leggauss(len(starts))
    weights = weights[::-1]
    zn = 1.0 - np.r_[0.0, np.cumsum(weights)[:-1]]
    zs = np.clip(1.0 - np.cumsum(weights), -1.0, 1.0)
    lat_n, lat_s = np.degrees(np.arcsin(zn)), np.degrees(np.arcsin(zs))
    lat_n[0], lat_s[-1] = 90.0, -90.0
    lon0 = lon[starts]
    edges = [l0 - 180.0 / n + np.arange(n + 1) * 360.0 / n for l0, n in zip(lon0, counts)]

    def corners(r):
        """Sorted corner longitudes of row r, repeated a period either side."""
        if r < 0 or r >= len(counts):
            return np.array([])
        return np.unique((edges[r][:, None] + np.array([-360.0, 0.0, 360.0])).ravel())

    polys = []
    for r, n in enumerate(counts):
        e, above, below = edges[r], corners(r - 1), corners(r + 1)
        for k in range(n):
            w, east = e[k], e[k + 1]
            # Bottom edge west -> east with the corners of the row below in between,
            # then the top edge east -> west with those of the row above. A pole row
            # closes on one vertex at the pole instead.
            ring = [(w, lat_s[r])]
            if lat_s[r] > -90:
                ring += [(x, lat_s[r]) for x in _within(below, w, east)]
            ring.append((east, lat_s[r]))
            if lat_n[r] < 90:
                ring.append((east, lat_n[r]))
                ring += [(x, lat_n[r]) for x in _within(above, w, east)[::-1]]
                ring.append((w, lat_n[r]))
            else:
                ring.append((0.5 * (w + east), 90.0))
            if lat_s[r] <= -90:
                ring = ([(0.5 * (w + east), -90.0), (east, lat_n[r])]
                        + [(x, lat_n[r]) for x in _within(above, w, east)[::-1]]
                        + [(w, lat_n[r])])
            polys.append(ring)
    nv = max(len(p) for p in polys)
    lon_v = np.full((len(polys), nv), np.nan)
    lat_v = np.full((len(polys), nv), np.nan)
    for i, p in enumerate(polys):
        a = np.asarray(p)
        lon_v[i, :len(p)], lat_v[i, :len(p)] = a[:, 0], a[:, 1]
    return lon_v, lat_v


def _within(sorted_corners, w, east, tol=1e-9):
    """Corners strictly between longitudes w and east, west to east."""
    import numpy as np

    i0 = np.searchsorted(sorted_corners, w + tol, side="right")
    i1 = np.searchsorted(sorted_corners, east - tol, side="left")
    return list(sorted_corners[i0:i1])


def check_hours(data: Path, start: str, steps: int) -> None:
    """Stop unless `data` starts at `start`, whose references score it, and has `steps` hours."""
    import numpy as np
    import xarray as xr

    times = xr.open_zarr(data, chunks=None)["time"].values
    want = np.datetime64(start) + np.arange(steps).astype("timedelta64[h]")
    if len(times) < steps or (times[:steps] != want).any():
        sys.exit(f"{data} has {len(times)} h from {times[0]}; "
                 f"--start {start} --steps {steps} needs {want[0]} to {want[-1]}")


# --------------------------------------------------------------------------- steps


def gd_step(source: str, step: str, path: Path, weights: Path, out: Path, steps: int) -> dict:
    import grid_doctor  # also registers the xarray .gd accessor
    import numpy as np
    import xarray as xr

    ds = xr.open_zarr(path, chunks=None)
    if source == "ll":
        ds = ds[["2m_temperature", "total_precipitation"]].isel(time=slice(0, steps))
        first = "2m_temperature"
    else:
        ds = ds.isel(time=slice(0, steps))
        first = "t2m"
    if step == "weights" and weights.exists():
        weights.unlink()
    if step == "write":
        levels = ds.gd.create_healpix_pyramid(max_level=LEVEL, weights_path=str(weights))
        with tempfile.TemporaryDirectory(dir=out.parent) as tmp:
            store = Path(tmp) / "pyramid"
            grid_doctor.save_pyramid(levels, str(store), zarr_format=2)
            seconds = time.perf_counter()
            hpx = xr.open_zarr(store / f"level_{LEVEL}.zarr", chunks=None)
            np.savez(out, t2m=np.asarray(hpx[first].isel(time=0).values, dtype=np.float64))
            return {"written_at": seconds, "disk_mb": disk_mb(store)}
    if step == "pyramid":
        levels = ds.gd.create_healpix_pyramid(max_level=LEVEL, weights_path=str(weights))
        levels = {k: v.load() for k, v in levels.items()}
        hpx = levels[LEVEL]
    else:
        hpx = ds.gd.regrid_to_healpix(LEVEL, weights_path=str(weights)).load()
    cell_dim = next(d for d in hpx[first].dims if d != "time")
    np.savez(out, t2m=np.asarray(hpx[first].isel(time=0).values, dtype=np.float64),
             cells=hpx[first].sizes[cell_dim])
    return {}


def disk_mb(store: Path) -> float:
    return sum(f.stat().st_size for f in store.rglob("*") if f.is_file()) / 1e6


def dggs_write(data: Path, steps: int, out: Path) -> dict:
    import dggs_stream as ds

    with tempfile.TemporaryDirectory(dir=out.parent) as tmp:
        store = Path(tmp) / "pyramid"
        ds.write_zarr_pyramid(data, store, LEVEL, time_slice=(0, steps),
                              variables=["2m_temperature", "total_precipitation"])
        return {"written_at": time.perf_counter(), "disk_mb": disk_mb(store)}


def dggs_step(levels: list[int], data: Path, steps: int, statistics: list[str] | None,
              rollup: bool = False) -> dict:
    import dggs_stream as ds

    rows = 0
    for var in ("2m_temperature", "total_precipitation"):
        reader = ds.scan_zarr(str(data), levels, variable=var, grid="healpix",
                              time_slice=(0, steps), stream=True, statistics=statistics,
                              rollup=rollup)
        for batch in reader:
            rows += batch.num_rows
    return {"rows": rows}


def child(args) -> None:
    t0 = time.perf_counter()
    if args.run == "dggs:write":
        extra = dggs_write(Path(args.path), args.steps, Path(args.out))
    elif args.run == "dggs":
        statistics = args.statistics.split(",") if args.statistics else None
        extra = dggs_step([int(v) for v in args.levels.split(",")], Path(args.path), args.steps,
                          statistics, args.rollup)
    else:
        source, step = args.run.split(":")
        extra = gd_step(source, step, Path(args.path), Path(args.weights), Path(args.out),
                        args.steps)
    seconds = extra.pop("written_at", time.perf_counter()) - t0
    print(json.dumps({"seconds": seconds, "peak_mb": peak_rss_mb(), **extra}))


def spawn(python: str, argv: list[str], env=None) -> dict:
    proc = subprocess.run([python, __file__, *argv], capture_output=True, text=True, env=env)
    if proc.returncode != 0:
        return {"error": proc.stderr.strip().splitlines()[-1] if proc.stderr else "failed",
                "stderr_tail": proc.stderr[-3000:]}
    return json.loads(proc.stdout.strip().splitlines()[-1])


# ------------------------------------------------------------------------ scoring


def score(out: Path, ref: Path, wp: Path, key: str) -> dict:
    import numpy as np

    if not (out.exists() and ref.exists()):
        return {}
    got = np.load(out)["t2m"]
    r = np.load(ref)[key]
    res = {"mae_vs_ref": float(np.nanmean(np.abs(got - r))),
           "max_vs_ref": float(np.nanmax(np.abs(got - r)))}
    if wp.exists():
        w = np.load(wp)["tas"]
        res.update({"mae_vs_waterpark": float(np.nanmean(np.abs(got - w))),
                    "max_vs_waterpark": float(np.nanmax(np.abs(got - w)))})
    return res


def fmt_markdown(rows, meta) -> str:
    def num(v, spec):
        return "n/a" if v is None else f"{v:{spec}}"

    lines = [
        f"ERA5 from {meta['start']}, {meta['steps']} h; level {LEVEL} = 196,608 cells; "
        f"{meta['cpus']} CPUs. `ll` reads 2 variables, `n320` reads 1.",
        "",
        "| tool | input | step | time (s) | per field-hour (s) | peak RSS (MB) | "
        "t2m MAE vs ref (K) | max | MAE vs WaterPark (K) | max |",
        "| :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for r in rows:
        if "error" in r:
            lines.append(f"| {r['tool']} | {r['input']} | {r['step']} | failed: "
                         f"{r['error'][:80]} | | | | | | |")
            continue
        lines.append(
            f"| {r['tool']} | {r['input']} | {r['step']} | {r['seconds']:.1f} | "
            f"{r['seconds'] / r['field_hours']:.3f} | {num(r['peak_mb'], '.0f')} | "
            f"{num(r.get('mae_vs_ref'), '.4f')} | {num(r.get('max_vs_ref'), '.3f')} | "
            f"{num(r.get('mae_vs_waterpark'), '.4f')} | {num(r.get('max_vs_waterpark'), '.3f')} |")
    return "\n".join(lines)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--data", default=str(Path(os.environ.get("XDG_CACHE_HOME", Path.home() / ".cache"))
                                         / "dggs_stream" / "era5_subset.zarr"))
    p.add_argument("--start", default="2023-07-15T00")
    p.add_argument("--steps", type=int, default=6)
    p.add_argument("--inputs", default="ll,n320")
    p.add_argument("--dggs-python", help="interpreter with dggs_stream's dependencies "
                                         "(skips dggs_stream if omitted)")
    p.add_argument("--markdown", action="store_true")
    p.add_argument("--json")
    p.add_argument("--run", help=argparse.SUPPRESS)
    p.add_argument("--path", help=argparse.SUPPRESS)
    p.add_argument("--weights", help=argparse.SUPPRESS)
    p.add_argument("--out", help=argparse.SUPPRESS)
    p.add_argument("--levels", help=argparse.SUPPRESS)
    p.add_argument("--statistics", help=argparse.SUPPRESS)
    p.add_argument("--rollup", action="store_true", help=argparse.SUPPRESS)
    args = p.parse_args()
    if args.run:
        return child(args)

    data = Path(args.data)
    if "ll" in args.inputs.split(",") or args.dggs_python:
        check_hours(data, args.start, args.steps)
    cache = data.parent / "grid_doctor_runs"
    cache.mkdir(exist_ok=True)
    hp_cache = data.parent / "healpix_runs"
    rows = []
    common = ["--steps", str(args.steps)]
    for source in args.inputs.split(","):
        path = data if source == "ll" else n320_store(cache, args.start, args.steps)
        fields = 2 if source == "ll" else 1
        weights = cache / f"weights_{source}_l{LEVEL}.nc"
        for step in GD_STEPS:
            out = cache / f"gd_{source}_{step}.npz"
            r = spawn(sys.executable, ["--run", f"{source}:{step}", "--path", str(path),
                                       "--weights", str(weights), "--out", str(out), *common])
            r.update({"tool": "grid_doctor", "input": source, "step": step,
                      "field_hours": fields * args.steps})
            if "error" not in r:
                key = "tas_ll" if source == "ll" else "tas_n320"
                r.update(score(out, hp_cache / f"reference_l{LEVEL}_{args.start}.npz",
                               hp_cache / f"waterpark_l{LEVEL}_{args.start}.npz", key))
            rows.append(r)
            print(json.dumps({k: v for k, v in r.items() if k != "stderr_tail"}), file=sys.stderr)
            if "error" in r:
                print(r["stderr_tail"], file=sys.stderr)
    if args.dggs_python:
        env = dict(os.environ)
        env["PYTHONPATH"] = os.pathsep.join(
            [str(REPO / "crates/dggs-stream-python/python"), env.get("PYTHONPATH", "")])
        # grid_doctor produces the mean alone; dggs_stream's default schema adds count,
        # sum, min, max and stddev.
        # `rollup` builds the coarser levels from level 7, as grid_doctor's pyramid does.
        every = ",".join(str(v) for v in range(LEVEL + 1))
        for step, levels, stats, rollup in (
                ("level 7", str(LEVEL), None, False),
                ("level 7, mean only", str(LEVEL), "mean", False),
                ("levels 5-7, mean only", ",".join(str(v) for v in range(5, LEVEL + 1)), "mean",
                 False),
                ("levels 0-7", every, None, False),
                ("levels 0-7, mean only", every, "mean", False),
                ("levels 0-7, mean only, rollup", every, "mean", True),
                # As grid_doctor's `write`: the pyramid made and saved as Zarr v2 stores.
                ("write", every, None, False)):
            extra = ["--statistics", stats] if stats else []
            extra += ["--rollup"] if rollup else []
            r = spawn(args.dggs_python, ["--run", "dggs:write" if step == "write" else "dggs",
                                        "--path", str(data), "--out", str(cache / "dggs.npz"), "--levels",
                                         levels, *extra, *common], env)
            r.update({"tool": "dggs_stream", "input": "ll", "step": step,
                      "field_hours": 2 * args.steps})
            rows.append(r)
            print(json.dumps({k: v for k, v in r.items() if k != "stderr_tail"}), file=sys.stderr)
    meta = {"start": args.start, "steps": args.steps, "cpus": os.cpu_count()}
    if args.json:
        Path(args.json).write_text(to_json({"meta": meta, "rows": rows}) + "\n")
    if args.markdown:
        print(fmt_markdown(rows, meta))


if __name__ == "__main__":
    main()
