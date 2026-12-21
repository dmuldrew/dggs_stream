"""Compare dggs_stream with the usual hand-written pixel-center aggregation on real ERA5.

The usual way to put a lon/lat climate grid onto H3 is to tag every pixel center with
`h3.latlng_to_cell` and average per cell with a group-by. This script runs that and two
dggs_stream configurations on the same ERA5 hours and scores all three against a
reference computed independently of both, with shapely and pyproj.

Data: hourly 0.25-degree ERA5 (721 x 1440, latitude 90 to -90, longitude 0 to 359.75)
from Google's public ARCO-ERA5 store. `2m_temperature` (K) and `total_precipitation`
(m of water per hour) for `--steps` hours from `--start` are copied once into a local
Zarr v2 store (`--data`, about 8 MB per variable and hour), so every method reads the
same local bytes.

Methods:

- `center`: pixel-center tagging with h3-py, then an unweighted mean per cell (numpy
  bincount over the pixels' cell ids, computed once per resolution and reused per hour).
  This is the common baseline; it is written to be fast, not naive.
- `dggs_auto`: `dggs_stream.scan_zarr` with its defaults (`transfer="auto"`: overlay
  when cells are larger than pixels, interpolation when they are smaller).
- `dggs_area`: `transfer="overlay", ground_area=True`: pixels weighted by the true m2
  they share with each cell, the setting the docs recommend for amounts per unit area on
  a lon/lat grid. It cannot run on the whole globe: it refuses pixels that reach past a
  pole (ERA5's first and last rows are centered on the poles) and cells around a pole,
  and under `auto` it falls back to center assignment for the whole scan; `bbox` does
  not keep it away from either. So this method reads a copy of the data cut to latitudes
  within +-`--band` (default 85). It is scored on sampled cells whose boundary lies inside
  the band (others are out of scope, not missing) and has no global total. Its `cells`
  share is of all cells, so it is below 100% by design.

Reference: each ERA5 value is taken to represent the 0.25-degree box centered on it
(clipped at the poles), the convention dggs_stream's overlay also uses. For a sample of
cells, the reference mean is the geodesic-area-weighted mean of the boxes each cell
polygon overlaps (cell edges densified along great circles, shapely intersection, pyproj
geodesic areas). The sample is `--sample` cells drawn uniformly by area plus
`--seam-sample` cells on the 0/360 longitude seam, where the grid wraps. Cells that
contain a pole are skipped by the reference and reported. The reference global
precipitation total is the sum of value x box area over all pixels.

Reported per method and resolution:

- `cells`: share of the resolution's cells the method returns (the data is global, so
  every cell has data).
- `missing`: share of sampled cells the method leaves out.
- `t2m MAE` / `p99` / `max`: absolute error of 2 m temperature cell means (K) on sampled
  cells it returns; `seam MAE` on the seam sample only.
- `precip total`: relative error of the global water total (m3) in the first hour,
  sum(cell mean x `h3.cell_area`), against sum(value x box area) over all pixels. Missing
  cells add nothing. `h3.cell_area` is spherical (authalic radius, which the reference
  polygons match to 2e-8), so this reference uses the same sphere; on the WGS84 ellipsoid
  cell areas differ from it by -0.45% to +0.83% with latitude, which would otherwise
  dominate the comparison.
- `time`, `peak RSS`: wall time and peak resident memory (VmHWM) of a fresh process that reads
  both variables for all `--steps` hours and builds the cell tables (`center` includes
  tagging the pixels once per resolution).

Usage (needs the native library: `cargo build --release -p dggs-stream-python`):

    pip install numpy xarray zarr fsspec aiohttp h3 shapely pyproj polars pyarrow
    python3 benchmarks/benchmark_era5_cells.py --markdown
    python3 benchmarks/benchmark_era5_cells.py --resolutions 2,3 --steps 2 --sample 300
"""

import argparse
import json
import math
import os
import subprocess
import sys
import time
from pathlib import Path

ARCO = "https://storage.googleapis.com/gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3"
VARIABLES = ("2m_temperature", "total_precipitation")
METHODS = ("center", "dggs_auto", "dggs_area")
NLAT, NLON, STEP = 721, 1440, 0.25
REPO = Path(__file__).resolve().parents[1]


# --------------------------------------------------------------------------- data


def download(data: Path, start: str, steps: int) -> None:
    """Copy `steps` hours of the two variables from ARCO-ERA5 into a local Zarr v2 store."""
    marker = data / ".complete.json"
    want = {"start": start, "steps": steps, "variables": list(VARIABLES)}
    if marker.exists() and json.loads(marker.read_text()) == want:
        return
    import xarray as xr

    print(f"downloading {steps} h of ERA5 from {start} ...", file=sys.stderr)
    src = xr.open_zarr(ARCO, chunks=None, consolidated=True)
    t0 = src.indexes["time"].get_loc(start)
    sub = src[list(VARIABLES)].isel(time=slice(t0, t0 + steps)).load()
    for name in list(sub.variables):
        sub[name].encoding = {}
    for var in VARIABLES:  # one hour per chunk, as in ARCO-ERA5
        sub[var].encoding = {"chunks": (1, NLAT, NLON)}
    sub.to_zarr(data, mode="w", zarr_format=2, consolidated=True)
    marker.write_text(json.dumps(want))


def band_copy(data: Path, band: float) -> Path:
    """A copy of the store cut to latitudes within +-band, for `dggs_area`.

    ground_area overlay rejects pixels that extend past a pole (ERA5's polar rows are
    centered on +-90) and cells around a pole, and `bbox` does not keep it away from
    either, so the data itself is cut, as a user would with xarray."""
    out = data.with_name(f"{data.stem}_band{band:g}.zarr")
    marker = out / ".complete.json"
    want = {"source": json.loads((data / ".complete.json").read_text()), "band": band}
    if marker.exists() and json.loads(marker.read_text()) == want:
        return out
    import xarray as xr

    sub = xr.open_zarr(data, chunks=None).sel(latitude=slice(band, -band)).load()
    for name in list(sub.variables):
        sub[name].encoding = {}
    for var in VARIABLES:
        sub[var].encoding = {"chunks": (1, sub.sizes["latitude"], NLON)}
    sub.to_zarr(out, mode="w", zarr_format=2, consolidated=True)
    marker.write_text(json.dumps(want))
    return out


def load_step(data: Path, var: str, step: int):
    import zarr

    return zarr.open_group(str(data), mode="r")[var][step]


# ------------------------------------------------------------------ method runners


def run_center(data: Path, res: int, steps: int, out: Path) -> None:
    import h3
    import numpy as np
    import zarr

    g = zarr.open_group(str(data), mode="r")
    lat = np.asarray(g["latitude"][:], dtype=np.float64)
    lon = np.asarray(g["longitude"][:], dtype=np.float64)
    ids = np.empty(NLAT * NLON, dtype=np.uint64)
    k = 0
    for la in lat:
        for lo in lon:
            ids[k] = h3.str_to_int(h3.latlng_to_cell(float(la), float(lo), res))
            k += 1
    cells, inv = np.unique(ids, return_inverse=True)
    counts = np.bincount(inv, minlength=len(cells)).astype(np.float64)
    first = {}
    for var in VARIABLES:
        arr = g[var]
        for t in range(steps):
            means = np.bincount(inv, weights=np.asarray(arr[t], dtype=np.float64).ravel(),
                                minlength=len(cells)) / counts
            if t == 0:
                first[var] = means
    np.savez(out, cells=cells, t2m=first["2m_temperature"], tp=first["total_precipitation"])


def run_dggs(data: Path, res: int, steps: int, out: Path, area: bool, band: float) -> None:
    import numpy as np
    import polars as pl

    import dggs_stream as ds

    opts = {"transfer": "overlay", "ground_area": True} if area else {}
    path = band_copy(data, band) if area else data
    mean_col = "area_weighted_mean" if area else "mean"
    first = {}
    for var in VARIABLES:
        # Stream the batches and keep only the first hour, as `center` keeps only its
        # first hour, so peak memory compares the aggregation rather than how much
        # output is held.
        reader = ds.scan_zarr(str(path), res, variable=var, time_slice=(0, steps),
                              stream=True, **opts)
        kept, t_first = [], None
        for batch in reader:
            df = pl.from_arrow(batch)
            if df.height == 0:
                continue
            if t_first is None:
                t_first = df["time"].min()
            kept.append(df.filter(pl.col("time") == t_first))
        first[var] = pl.concat(kept)
    t2m, tp = first["2m_temperature"], first["total_precipitation"]
    idx = next(c for c in t2m.columns if c.endswith("_index"))
    np.savez(
        out,
        cells=t2m[idx].cast(pl.UInt64).to_numpy(),
        t2m=t2m[mean_col].to_numpy(),
        tp_cells=tp[idx].cast(pl.UInt64).to_numpy(),
        tp=tp[mean_col].to_numpy(),
        tp_area_sum=tp["area_weighted_sum"].to_numpy() if area else np.array([]),
        columns=np.array(t2m.columns),
    )


def child(args) -> None:
    out = Path(args.out)
    t0 = time.perf_counter()
    if args.run == "center":
        run_center(Path(args.data), args.res, args.steps, out)
    else:
        run_dggs(Path(args.data), args.res, args.steps, out, area=args.run == "dggs_area",
                 band=args.band)
    seconds = time.perf_counter() - t0
    # ru_maxrss survives exec on Linux (it would report the parent's peak); VmHWM does not.
    hwm = next(line for line in Path("/proc/self/status").read_text().splitlines()
               if line.startswith("VmHWM:"))
    peak_mb = int(hwm.split()[1]) / 1024
    print(json.dumps({"seconds": seconds, "peak_mb": peak_mb}))


# ---------------------------------------------------------------------- reference


AUTHALIC_RADIUS_M = 6_371_007.180918475  # h3's sphere


def box_areas_m2():
    """Area of one 0.25-degree box in each latitude row (clipped at the poles), on h3's
    sphere so it matches `h3.cell_area`."""
    from pyproj import Geod
    from shapely.geometry import box

    geod = Geod(a=AUTHALIC_RADIUS_M, b=AUTHALIC_RADIUS_M)
    out = []
    for i in range(NLAT):
        c = 90.0 - STEP * i
        s, n = max(c - STEP / 2, -90.0), min(c + STEP / 2, 90.0)
        out.append(abs(geod.geometry_area_perimeter(box(0, s, STEP, n))[0]))
    return out


def cell_polygon(cell: str):
    """Cell boundary in (lon, lat), edges densified along great circles and longitudes
    unwrapped to be continuous. Returns None for a cell that contains a pole."""
    import h3
    from pyproj import Geod
    from shapely.geometry import Polygon

    geod = Geod(ellps="WGS84")
    ring = list(h3.cell_to_boundary(cell))
    pts = []
    for (la0, lo0), (la1, lo1) in zip(ring, ring[1:] + ring[:1]):
        pts.append((lo0, la0))
        pts.extend((lo, la) for lo, la in geod.npts(lo0, la0, lo1, la1, 8))
    lons = [pts[0][0]]
    for lo, _ in pts[1:]:
        d = lo - lons[-1]
        lons.append(lo - 360 * round(d / 360))
    closing = pts[0][0] - lons[-1]
    if abs(lons[-1] + closing - 360 * round(closing / 360) - lons[0]) > 1e-6:
        return None  # winds around a pole
    return Polygon([(lo, la) for lo, (_, la) in zip(lons, pts)])


def reference_mean(poly, values):
    """Geodesic-area-weighted mean of the ERA5 boxes overlapping `poly` (lon, lat)."""
    from pyproj import Geod
    from shapely.geometry import box

    geod = Geod(ellps="WGS84")
    minx, miny, maxx, maxy = poly.bounds
    i0 = max(0, math.floor((90.0 - maxy) / STEP - 0.5))
    i1 = min(NLAT - 1, math.ceil((90.0 - miny) / STEP + 0.5))
    j0, j1 = math.floor(minx / STEP - 0.5), math.ceil(maxx / STEP + 0.5)
    num = den = 0.0
    for i in range(i0, i1 + 1):
        c = 90.0 - STEP * i
        s, n = max(c - STEP / 2, -90.0), min(c + STEP / 2, 90.0)
        for j in range(j0, j1 + 1):
            lo = STEP * j
            part = poly.intersection(box(lo - STEP / 2, s, lo + STEP / 2, n))
            if part.is_empty:
                continue
            a = abs(geod.geometry_area_perimeter(part)[0])
            num += a * float(values[i, j % NLON])
            den += a
    return num / den if den else float("nan")


def sample_cells(res: int, n: int, n_seam: int, seed: int):
    import random

    import h3

    rng = random.Random(seed * 1000 + res)
    uniform, seam = set(), set()
    while len(uniform) < n:
        la = math.degrees(math.asin(rng.uniform(-1, 1)))
        uniform.add(h3.latlng_to_cell(la, rng.uniform(-180, 180), res))
    tries = 0
    while len(seam) < n_seam and tries < 50 * n_seam:
        tries += 1
        la = math.degrees(math.asin(rng.uniform(-0.95, 0.95)))
        c = h3.latlng_to_cell(la, rng.uniform(-0.05, 0.05), res)
        lons = [lo for _, lo in h3.cell_to_boundary(c)]
        if min(lons) < 0 < max(lons):
            seam.add(c)
    return sorted(uniform), sorted(seam - uniform)


# ------------------------------------------------------------------------ scoring


def score(method, res, result, t2m0, tp0, ref, ref_total, timing, band):
    import h3
    import numpy as np

    cells = [h3.int_to_str(int(c)) for c in result["cells"]]
    t2m = dict(zip(cells, result["t2m"]))
    total_cells = h3.get_num_cells(res)

    def in_scope(c):
        return method != "dggs_area" or all(abs(la) < band for la, _ in h3.cell_to_boundary(c))

    def errors(sample):
        errs, missing, skipped = [], 0, 0
        for c in sample:
            r = ref.get(c)
            if r is None or not in_scope(c):
                skipped += 1
                continue
            if c not in t2m or not math.isfinite(t2m[c]):
                missing += 1
                continue
            errs.append(abs(float(t2m[c]) - r))
        return errs, missing, skipped

    errs, missing, skipped = errors(ref["__uniform__"])
    seam_errs, seam_missing, _ = errors(ref["__seam__"])
    if method == "dggs_area":
        total = float("nan")
    else:
        tp_cells = result["tp_cells"] if "tp_cells" in result.files else result["cells"]
        total = float(np.nansum([
            v * h3.cell_area(h3.int_to_str(int(c)), unit="m^2")
            for c, v in zip(tp_cells, result["tp"])
        ]))
    scored = len(ref["__uniform__"]) - skipped
    e = sorted(errs)
    return {
        "method": method,
        "res": res,
        "cells_share": len(set(cells)) / total_cells,
        "missing_share": missing / scored if scored else float("nan"),
        "t2m_mae": sum(e) / len(e) if e else float("nan"),
        "t2m_p99": e[min(len(e) - 1, int(0.99 * len(e)))] if e else float("nan"),
        "t2m_max": e[-1] if e else float("nan"),
        "seam_mae": sum(seam_errs) / len(seam_errs) if seam_errs else float("nan"),
        "seam_missing": seam_missing,
        "seam_n": len(ref["__seam__"]),
        "precip_total_rel_err": total / ref_total - 1,
        "seconds": timing["seconds"],
        "peak_mb": timing["peak_mb"],
        "sampled": scored,
        "out_of_scope": skipped,
    }


def fmt_markdown(rows, meta):
    lines = [
        f"ERA5 {meta['start']}, {meta['steps']} h, 2 variables; reference on {meta['sample']} "
        f"area-uniform + up to {meta['seam_sample']} seam cells per resolution.",
        "",
        "| res | method | cells | missing | t2m MAE (K) | t2m p99 | t2m max | seam MAE | "
        "precip total | time (s) | peak RSS (MB) |",
        "| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    def num(v, spec, suffix=""):
        return "n/a" if math.isnan(v) else f"{v:{spec}}{suffix}"

    for r in rows:
        lines.append(
            f"| {r['res']} | `{r['method']}` | {100 * r['cells_share']:.1f}% | "
            f"{num(100 * r['missing_share'], '.1f', '%')} | {num(r['t2m_mae'], '.4f')} | "
            f"{num(r['t2m_p99'], '.3f')} | {num(r['t2m_max'], '.3f')} | "
            f"{num(r['seam_mae'], '.4f')} | {num(100 * r['precip_total_rel_err'], '+.3f', '%')} | "
            f"{r['seconds']:.1f} | {r['peak_mb']:.0f} |"
        )
    return "\n".join(lines)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--data", default=str(Path(os.environ.get("XDG_CACHE_HOME", Path.home() / ".cache"))
                                         / "dggs_stream" / "era5_subset.zarr"))
    p.add_argument("--start", default="2023-07-15T00")
    p.add_argument("--steps", type=int, default=6)
    p.add_argument("--resolutions", default="2,3,4,5")
    p.add_argument("--methods", default=",".join(METHODS))
    p.add_argument("--sample", type=int, default=1500)
    p.add_argument("--seam-sample", type=int, default=150)
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--band", type=float, default=85.0,
                   help="latitude limit of the dggs_area scan (degrees)")
    p.add_argument("--markdown", action="store_true")
    p.add_argument("--json", help="write rows to this JSON file")
    p.add_argument("--run", choices=METHODS, help=argparse.SUPPRESS)
    p.add_argument("--res", type=int, help=argparse.SUPPRESS)
    p.add_argument("--out", help=argparse.SUPPRESS)
    args = p.parse_args()
    if args.run:
        return child(args)

    import numpy as np

    data = Path(args.data)
    data.parent.mkdir(parents=True, exist_ok=True)
    download(data, args.start, args.steps)
    if "dggs_area" in args.methods:
        band_copy(data, args.band)
    t2m0 = np.asarray(load_step(data, "2m_temperature", 0), dtype=np.float64)
    tp0 = np.asarray(load_step(data, "total_precipitation", 0), dtype=np.float64)
    areas = np.asarray(box_areas_m2())
    ref_total = float((tp0 * areas[:, None]).sum())

    rows = []
    workdir = data.parent / "era5_runs"
    workdir.mkdir(exist_ok=True)
    for res in [int(r) for r in args.resolutions.split(",")]:
        uniform, seam = sample_cells(res, args.sample, args.seam_sample, args.seed)
        t0 = time.perf_counter()
        ref = {"__uniform__": uniform, "__seam__": seam}
        for c in uniform + seam:
            poly = cell_polygon(c)
            if poly is not None:
                ref[c] = reference_mean(poly, t2m0)
        print(f"res {res}: reference for {len(ref) - 2} cells in "
              f"{time.perf_counter() - t0:.1f} s", file=sys.stderr)
        for method in args.methods.split(","):
            out = workdir / f"{method}_r{res}.npz"
            env = dict(os.environ)
            env["PYTHONPATH"] = os.pathsep.join(
                [str(REPO / "crates/dggs-stream-python/python"), env.get("PYTHONPATH", "")])
            proc = subprocess.run(
                [sys.executable, __file__, "--run", method, "--res", str(res), "--data",
                 str(data), "--steps", str(args.steps), "--out", str(out),
                 "--band", str(args.band)],
                capture_output=True, text=True, env=env)
            if proc.returncode != 0:
                print(f"res {res} {method} failed:\n{proc.stderr[-2000:]}", file=sys.stderr)
                continue
            timing = json.loads(proc.stdout.strip().splitlines()[-1])
            row = score(method, res, np.load(out, allow_pickle=False), t2m0, tp0, ref,
                        ref_total, timing, args.band)
            rows.append(row)
            print(json.dumps(row), file=sys.stderr)

    meta = {"start": args.start, "steps": args.steps, "sample": args.sample,
            "seam_sample": args.seam_sample, "band": args.band}
    if args.json:
        Path(args.json).write_text(json.dumps({"meta": meta, "rows": rows}, indent=2))
    if args.markdown:
        print(fmt_markdown(rows, meta))


if __name__ == "__main__":
    main()
