"""Compare dggs_stream's HEALPix output with DKRZ WaterPark's published HEALPix ERA5.

WaterPark (https://waterpark.dkrz.de) serves ERA5 remapped onto nested HEALPix levels
0-7 as Zarr v2 on S3 (`s3://reanalysis/healpix/era5/PT1H/level_<n>.zarr`, endpoint
https://s3.waterpark.dkrz.de, anonymous). Its attributes say level 7 is a conservative
remap of ERA5's native reduced Gaussian N320 grid (`grid_doctor_method: conservative`,
`orig_grid: redGG-N320`) and each coarser level is coarsened from the one below.

dggs_stream instead reads the 0.25-degree lon/lat ERA5 product (the same local copy of
ARCO-ERA5 that `benchmark_era5_cells.py` uses, which that script downloads), so the two
start from different source grids. To keep that difference apart from aggregation error,
2 m temperature is scored against two exact references on the same HEALPix cells:

- `ref_ll`: the area-weighted mean of the 0.25-degree boxes each cell overlaps (what
  dggs_stream and `center` read; each value represents the box centered on it, clipped
  at the poles).
- `ref_n320`: the area-weighted mean of the native N320 cells each HEALPix cell overlaps
  (what WaterPark read), from ARCO-ERA5's native `co/single-level-reanalysis.zarr-v2`.
  N320 cells are bounded in latitude so that each row's area equals its Gaussian
  quadrature weight (the usual convention, as in CDO) and split evenly in longitude
  around each point.

Both references are exact for every cell of each level, not a sample: HEALPix lives on
the sphere with latitude taken as spherical, so in the cylindrical equal-area plane
(longitude, z = sin latitude) source cells are rectangles, plane area is proportional to
spherical area, and shapely's polygon clipping gives the overlaps exactly (HEALPix edges
are densified; in the polar caps they are curves in that plane).

Precipitation is scored only against the 0.25-degree reference (native accumulations are
stored as forecasts). ARCO's `total_precipitation` at hour t is the accumulation over
the hour ending at t; WaterPark's `pr` is a flux in kg m-2 s-1 (1 h total / 3600 s,
water density 1000 kg m-3), converted back to m here, and its time stamp is matched to
ARCO's by trying hours t-1, t and t+1 and keeping the best fit (reported).

Methods:

- `waterpark`: values read from WaterPark at the same hour.
- `center`: pixel-center assignment (`astropy_healpix.lonlat_to_healpix` on every
  0.25-degree pixel center, unweighted mean per cell), the usual hand-written way
  (DestinE and CRIM style).
- `dggs_auto`: `dggs_stream.scan_zarr(grid="healpix")` with default settings.
- `dggs_overlay`: the same with `transfer="overlay"` (area-weighted at every level).

Reported per method and level (first hour): `cells` share returned; temperature MAE /
p99 / max (K) against each reference over all cells; `seam` MAE on cells crossing
longitude 0; precipitation MAE (mm/h) and the relative error of the global water total
(equal-area cells, so the total is the mean of the cell means times the sphere's area;
the reference is sum(value x box area)). `time` and `peak RSS` are measured in a fresh
process for `center` and `dggs_auto` (both variables, all `--steps` hours); WaterPark's
values are precomputed, so it has none.

Usage (needs the native library: `cargo build --release -p dggs-stream-python`, the
0.25-degree copy from `benchmark_era5_cells.py`, and network access to
s3.waterpark.dkrz.de and storage.googleapis.com):

    pip install numpy zarr fsspec aiohttp astropy-healpix shapely polars pyarrow
    python3 benchmarks/benchmark_era5_healpix.py --markdown
"""

import argparse
import datetime as dt
import json
import math
import os
import subprocess
import sys
import time
from pathlib import Path

from _report import peak_rss_mb, to_json

WATERPARK = "https://s3.waterpark.dkrz.de/reanalysis/healpix/era5/PT1H/level_{}.zarr"
ARCO_N320 = "https://storage.googleapis.com/gcp-public-data-arco-era5/co/single-level-reanalysis.zarr-v2"
HTTP = {"client_kwargs": {"trust_env": True}}  # honour HTTPS_PROXY
METHODS = ("waterpark", "center", "dggs_auto", "dggs_overlay")
NLAT, NLON, STEP = 721, 1440, 0.25
REPO = Path(__file__).resolve().parents[1]
PLANE_AREA = 720.0  # sphere area in (lon degrees, z) units: 360 * 2


def hours_since(epoch: dt.datetime, when: str) -> int:
    t = dt.datetime.fromisoformat(when)
    return int((t - epoch).total_seconds() // 3600)


# --------------------------------------------------------------------------- data


def fetch_waterpark(cache: Path, level: int, start: str):
    """WaterPark `tas` (K) and `pr` (converted to m per hour) at hours start-1..start+1,
    NaN where the archive has no such hour."""
    import numpy as np

    out = cache / f"waterpark_l{level}_{start}.npz"
    # Copies from before missing hours were filled in hold fewer than three.
    if not out.exists() or len(np.load(out)["pr"]) != 3:
        import zarr

        g = zarr.open_group(WATERPARK.format(level), mode="r", zarr_format=2,
                            storage_options=HTTP)
        t = g["time"][:]
        h = hours_since(dt.datetime(1940, 1, 1), start)
        i = int(np.searchsorted(t, h))
        assert t[i] == h, (t[i], h)
        cell = np.asarray(g["cell"][:])
        assert (cell == np.arange(12 * 4**level)).all()
        pr = np.full((3, len(cell)), np.nan)
        for k, j in enumerate(range(i - 1, i + 2)):
            if 0 <= j < len(t) and t[j] == h + k - 1:
                pr[k] = np.asarray(g["pr"][j]) * 3.6  # kg m-2 s-1 -> m per hour
        np.savez(out, tas=np.asarray(g["tas"][i]), pr=pr,
                 attrs=json.dumps(dict(g.attrs)))
    return np.load(out)


def fetch_n320(cache: Path, start: str):
    import numpy as np

    out = cache / f"n320_t2m_{start}.npz"
    if not out.exists():
        import zarr

        g = zarr.open_group(ARCO_N320, mode="r", zarr_format=2, storage_options=HTTP)
        t = g["time"][:]
        h = hours_since(dt.datetime(1900, 1, 1), start)
        i = int(np.searchsorted(t, h))
        assert t[i] == h, (t[i], h)
        np.savez(out, t2m=np.asarray(g["t2m"][i], dtype=np.float64),
                 lat=np.asarray(g["latitude"][:]), lon=np.asarray(g["longitude"][:]))
    return np.load(out)


# ------------------------------------------------------------------- source grids


class Rows:
    """A source grid of latitude rows, each split evenly in longitude: row r spans
    z in [zs[r], zn[r]] and holds n[r] cells centered at lon0[r] + k * 360 / n[r];
    values are stored row after row from offset[r]."""

    def __init__(self, zs, zn, n, lon0):
        import numpy as np

        self.zs, self.zn = np.asarray(zs, float), np.asarray(zn, float)
        self.n, self.lon0 = np.asarray(n, int), np.asarray(lon0, float)
        self.offset = np.concatenate([[0], np.cumsum(self.n)[:-1]])

    def cell_plane_areas(self):
        import numpy as np

        return np.repeat((self.zn - self.zs) * 360.0 / self.n, self.n)


def latlon_rows() -> Rows:
    import numpy as np

    c = 90.0 - STEP * np.arange(NLAT)
    s = np.radians(np.clip(c - STEP / 2, -90, 90))
    n = np.radians(np.clip(c + STEP / 2, -90, 90))
    return Rows(np.sin(s), np.sin(n), np.full(NLAT, NLON), np.zeros(NLAT))


def n320_rows(lat, lon) -> Rows:
    """Rows of the reduced Gaussian grid, ordered north to south as stored."""
    import numpy as np

    starts = np.flatnonzero(np.r_[True, np.diff(lat) != 0])
    counts = np.diff(np.r_[starts, len(lat)])
    nodes, weights = np.polynomial.legendre.leggauss(len(starts))  # ascending sin(lat)
    nodes, weights = nodes[::-1], weights[::-1]
    assert np.allclose(np.degrees(np.arcsin(nodes)), lat[starts], atol=1e-6)
    zn = 1.0 - np.r_[0.0, np.cumsum(weights)[:-1]]
    zs = 1.0 - np.cumsum(weights)
    zs[-1] = -1.0
    return Rows(zs, zn, counts, lon[starts])


# ---------------------------------------------------------------- HEALPix geometry


def healpix_polygons(level: int, step: int = 16, cap_step: int = 128):
    """Nested HEALPix cells as shapely polygons in (lon degrees, z), longitudes
    continuous around each cell's center; a corner on a pole becomes an edge along
    z = +-1. Edges are straight in that plane in the equatorial zone and curved in the
    polar caps, so cap cells get `cap_step` points per edge (area error about 1e-5 on
    the cells at the poles, 1e-7 elsewhere)."""
    import numpy as np
    from astropy_healpix import HEALPix

    hp = HEALPix(nside=2**level, order="nested")
    pix = np.arange(hp.npix)
    _, clat = hp.healpix_to_lonlat(pix)
    cap = np.abs(np.sin(clat.to_value("rad"))) > 0.6  # caps start at |z| = 2/3
    polys = np.empty(hp.npix, dtype=object)
    seam = np.empty(hp.npix, dtype=bool)
    for sel, s in ((~cap, step), (cap, cap_step)):
        polys[sel], seam[sel] = _polygons(hp, pix[sel], s)
    return polys, seam


def _polygons(hp, pix, step):
    import numpy as np
    import shapely

    lon, lat = hp.boundaries_lonlat(pix, step)
    lon, lat = lon.to_value("deg"), lat.to_value("deg")
    clon, _ = hp.healpix_to_lonlat(pix)
    clon = clon.to_value("deg")[:, None]
    lon = clon + (lon - clon + 180.0) % 360.0 - 180.0
    z = np.sin(np.radians(lat))
    polar = np.abs(lat) > 90 - 1e-9
    polys = np.empty(len(pix), dtype=object)
    plain = ~polar.any(axis=1)
    polys[plain] = shapely.polygons(np.stack([lon[plain], z[plain]], axis=-1))
    for k in np.flatnonzero(~plain):
        pts, m = [], lon.shape[1]
        for i in range(m):
            if polar[k, i]:
                zz = math.copysign(1.0, lat[k, i])
                pts += [(lon[k, i - 1], zz), (lon[k, (i + 1) % m], zz)]
            else:
                pts.append((lon[k, i], z[k, i]))
        polys[k] = shapely.Polygon(pts)
    seam = (lon.min(axis=1) < 0) | (lon.max(axis=1) > 360)
    return polys, seam


def reference(polys, rows: Rows, values, batch: int = 4096):
    """Exact area-weighted mean of the source cells overlapping each polygon."""
    import numpy as np
    import shapely

    bounds = shapely.bounds(polys)
    out = np.empty(len(polys))
    covered = np.empty(len(polys))
    for b0 in range(0, len(polys), batch):
        pidx, cand_val, boxes = [], [], []
        for k in range(b0, min(b0 + batch, len(polys))):
            x0, z0, x1, z1 = bounds[k]
            for r in np.flatnonzero((rows.zn > z0) & (rows.zs < z1)):
                w = 360.0 / rows.n[r]
                j = np.arange(math.floor((x0 - rows.lon0[r]) / w - 0.5),
                              math.ceil((x1 - rows.lon0[r]) / w + 0.5) + 1)
                lo = rows.lon0[r] + j * w
                boxes.append(shapely.box(lo - w / 2, rows.zs[r], lo + w / 2, rows.zn[r]))
                cand_val.append(values[rows.offset[r] + j % rows.n[r]])
                pidx.append(np.full(len(j), k))
        pidx = np.concatenate(pidx)
        area = shapely.area(shapely.intersection(polys[pidx], np.concatenate(boxes)))
        vals = np.concatenate(cand_val)
        sl = slice(b0, b0 + batch)
        num = np.bincount(pidx - b0, weights=area * vals, minlength=len(out[sl]))
        den = np.bincount(pidx - b0, weights=area, minlength=len(out[sl]))
        out[sl], covered[sl] = num / den, den
    return out, covered


# ------------------------------------------------------------------ method runners


def run_center(data: Path, level: int, steps: int, out: Path) -> None:
    import astropy.units as u
    import numpy as np
    import zarr
    from astropy_healpix import HEALPix

    g = zarr.open_group(str(data), mode="r")
    lat = np.asarray(g["latitude"][:], dtype=np.float64)
    lon = np.asarray(g["longitude"][:], dtype=np.float64)
    lo, la = np.meshgrid(lon, lat)
    hp = HEALPix(nside=2**level, order="nested")
    pix = hp.lonlat_to_healpix(lo.ravel() * u.deg, la.ravel() * u.deg)
    counts = np.bincount(pix, minlength=hp.npix).astype(np.float64)
    first = {}
    for var in ("2m_temperature", "total_precipitation"):
        for t in range(steps):
            with np.errstate(invalid="ignore", divide="ignore"):
                means = np.bincount(pix, weights=np.asarray(g[var][t], np.float64).ravel(),
                                    minlength=hp.npix) / counts
            if t == 0:
                first[var] = means
    keep = counts > 0
    np.savez(out, pix=np.flatnonzero(keep), tas=first["2m_temperature"][keep],
             tp=first["total_precipitation"][keep])


def run_dggs(data: Path, level: int, steps: int, out: Path, transfer=None) -> None:
    import numpy as np
    import polars as pl

    import dggs_stream as ds

    first, chosen = {}, None
    for var in ("2m_temperature", "total_precipitation"):
        opts = {"transfer": transfer} if transfer else {}
        reader = ds.scan_zarr(str(data), level, variable=var, grid="healpix",
                              time_slice=(0, steps), stream=True, **opts)
        kept, t_first = [], None
        for batch in reader:
            df = pl.from_arrow(batch)
            if df.height == 0:
                continue
            if t_first is None:
                t_first = df["time"].min()
            kept.append(df.filter(pl.col("time") == t_first))
        chosen = str(getattr(reader, "transfer", ""))
        first[var] = pl.concat(kept).sort("healpix_index")
    base = 4 * 4**level  # NUNIQ id = 4 * 4^level + nested pixel
    tas, tp = first["2m_temperature"], first["total_precipitation"]
    assert (tas["healpix_index"] == tp["healpix_index"]).all()
    np.savez(out, pix=(tas["healpix_index"].to_numpy() - base).astype(np.int64),
             tas=tas["mean"].to_numpy(), tp=tp["mean"].to_numpy(), transfer=chosen)


def child(args) -> None:
    out = Path(args.out)
    t0 = time.perf_counter()
    if args.run == "center":
        run_center(Path(args.data), args.level, args.steps, out)
    else:
        run_dggs(Path(args.data), args.level, args.steps, out,
                 transfer="overlay" if args.run == "dggs_overlay" else None)
    seconds = time.perf_counter() - t0
    print(json.dumps({"seconds": seconds, "peak_mb": peak_rss_mb()}))


# ------------------------------------------------------------------------ scoring


def stats(err):
    import numpy as np

    err = np.sort(np.abs(err[np.isfinite(err)]))
    if not len(err):
        return float("nan"), float("nan"), float("nan")
    return float(err.mean()), float(err[min(len(err) - 1, int(0.99 * len(err)))]), float(err[-1])


def score(method, level, pix, tas, tp, refs, seam, ref_total, timing, extra=None):
    import numpy as np

    npix = 12 * 4**level
    full_tas = np.full(npix, np.nan)
    full_tp = np.full(npix, np.nan)
    full_tas[pix], full_tp[pix] = tas, tp
    row = {"method": method, "level": level, "cells_share": len(np.unique(pix)) / npix}
    for name in ("ll", "n320"):
        mae, p99, mx = stats(full_tas - refs[f"tas_{name}"])
        row.update({f"tas_mae_{name}": mae, f"tas_p99_{name}": p99, f"tas_max_{name}": mx})
        row[f"seam_mae_{name}"] = stats((full_tas - refs[f"tas_{name}"])[seam])[0]
    row["tp_mae_mm"] = stats((full_tp - refs["tp_ll"]) * 1000)[0]
    row["tp_max_mm"] = stats((full_tp - refs["tp_ll"]) * 1000)[2]
    row["precip_total_rel_err"] = float(np.nansum(full_tp) * PLANE_AREA / npix / ref_total - 1)
    row["seconds"] = timing.get("seconds", float("nan"))
    row["peak_mb"] = timing.get("peak_mb", float("nan"))
    row.update(extra or {})
    return row


def fmt_markdown(rows, meta):
    def num(v, spec, suffix=""):
        return "n/a" if v is None or math.isnan(v) else f"{v:{spec}}{suffix}"

    lines = [
        f"ERA5 {meta['start']}, first hour scored on every cell; {meta['steps']} h timed. "
        f"`ll` = exact reference from the 0.25-degree grid, `n320` = from native N320.",
        "",
        "| level | method | cells | t2m MAE ll | p99 ll | max ll | t2m MAE n320 | p99 n320 | "
        "max n320 | seam MAE ll | precip MAE (mm/h) | precip total | time (s) | peak RSS (MB) |",
        "| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for r in rows:
        lines.append(
            f"| {r['level']} | `{r['method']}` | {100 * r['cells_share']:.1f}% | "
            f"{num(r['tas_mae_ll'], '.4f')} | {num(r['tas_p99_ll'], '.3f')} | "
            f"{num(r['tas_max_ll'], '.3f')} | {num(r['tas_mae_n320'], '.4f')} | "
            f"{num(r['tas_p99_n320'], '.3f')} | {num(r['tas_max_n320'], '.3f')} | "
            f"{num(r['seam_mae_ll'], '.4f')} | {num(r['tp_mae_mm'], '.4f')} | "
            f"{num(100 * r['precip_total_rel_err'], '+.3f', '%')} | "
            f"{num(r['seconds'], '.1f')} | {num(r['peak_mb'], '.0f')} |")
    return "\n".join(lines)


def main() -> None:
    import numpy as np

    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--data", default=str(Path(os.environ.get("XDG_CACHE_HOME", Path.home() / ".cache"))
                                         / "dggs_stream" / "era5_subset.zarr"),
                   help="0.25-degree copy written by benchmark_era5_cells.py")
    p.add_argument("--start", default="2023-07-15T00",
                   help="must be the first hour of --data")
    p.add_argument("--steps", type=int, default=6)
    p.add_argument("--levels", default="4,5,6,7")
    p.add_argument("--methods", default=",".join(METHODS))
    p.add_argument("--markdown", action="store_true")
    p.add_argument("--json", help="write rows to this JSON file")
    p.add_argument("--run", choices=METHODS, help=argparse.SUPPRESS)
    p.add_argument("--level", type=int, help=argparse.SUPPRESS)
    p.add_argument("--out", help=argparse.SUPPRESS)
    args = p.parse_args()
    if args.run:
        return child(args)

    import zarr

    data = Path(args.data)
    marker = json.loads((data / ".complete.json").read_text())
    assert marker["start"] == args.start and marker["steps"] >= args.steps, marker
    cache = data.parent / "healpix_runs"
    cache.mkdir(exist_ok=True)
    g = zarr.open_group(str(data), mode="r")
    t2m0 = np.asarray(g["2m_temperature"][0], np.float64).ravel()
    tp0 = np.asarray(g["total_precipitation"][0], np.float64).ravel()
    ll = latlon_rows()
    ref_total = float((tp0 * ll.cell_plane_areas()).sum())
    n320 = fetch_n320(cache, args.start)
    nr = n320_rows(n320["lat"], n320["lon"])

    rows, notes = [], {}
    for level in [int(v) for v in args.levels.split(",")]:
        t0 = time.perf_counter()
        polys, seam = healpix_polygons(level)
        ref_file = cache / f"reference_l{level}_{args.start}.npz"
        if ref_file.exists():
            saved = np.load(ref_file)
            refs = {k: saved[k] for k in ("tas_ll", "tp_ll", "tas_n320")}
            cov, cov_n = saved["cov"], saved["cov_n"]
        else:
            refs = {}
            refs["tas_ll"], cov = reference(polys, ll, t2m0)
            refs["tp_ll"], _ = reference(polys, ll, tp0)
            refs["tas_n320"], cov_n = reference(polys, nr, n320["t2m"])
            np.savez(ref_file, cov=cov, cov_n=cov_n, **refs)
        want = PLANE_AREA / len(polys)
        notes[level] = {
            "coverage_err_ll": float(np.abs(cov / want - 1).max()),
            "coverage_err_n320": float(np.abs(cov_n / want - 1).max()),
            "ref_ll_vs_n320_mae": stats(refs["tas_ll"] - refs["tas_n320"])[0],
            "ref_ll_vs_n320_max": stats(refs["tas_ll"] - refs["tas_n320"])[2],
            "reference_seconds": time.perf_counter() - t0,
        }
        print(f"level {level}: {json.dumps(notes[level])}", file=sys.stderr)
        for method in args.methods.split(","):
            if method == "waterpark":
                wp = fetch_waterpark(cache, level, args.start)
                fits = [stats(wp["pr"][k] - refs["tp_ll"])[0] for k in range(3)]
                k = int(np.nanargmin(fits))
                row = score(method, level, np.arange(len(polys)), wp["tas"], wp["pr"][k],
                            refs, seam, ref_total, {},
                            {"pr_hour_offset": k - 1,
                             "pr_mae_by_offset_mm": [f * 1000 for f in fits]})
            else:
                out = cache / f"{method}_l{level}.npz"
                env = dict(os.environ)
                env["PYTHONPATH"] = os.pathsep.join(
                    [str(REPO / "crates/dggs-stream-python/python"), env.get("PYTHONPATH", "")])
                proc = subprocess.run(
                    [sys.executable, __file__, "--run", method, "--level", str(level),
                     "--data", str(data), "--steps", str(args.steps), "--out", str(out)],
                    capture_output=True, text=True, env=env)
                if proc.returncode != 0:
                    print(f"level {level} {method} failed:\n{proc.stderr[-2000:]}",
                          file=sys.stderr)
                    continue
                timing = json.loads(proc.stdout.strip().splitlines()[-1])
                res = np.load(out, allow_pickle=False)
                extra = {"transfer": str(res["transfer"])} if "transfer" in res.files else {}
                row = score(method, level, res["pix"], res["tas"], res["tp"], refs, seam,
                            ref_total, timing, extra)
            rows.append(row)
            print(json.dumps(row), file=sys.stderr)

    meta = {"start": args.start, "steps": args.steps, "notes": notes}
    if args.json:
        Path(args.json).write_text(to_json({"meta": meta, "rows": rows}) + "\n")
    if args.markdown:
        print(fmt_markdown(rows, meta))


if __name__ == "__main__":
    main()
