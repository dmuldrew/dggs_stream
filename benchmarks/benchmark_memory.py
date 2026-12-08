#!/usr/bin/env python3
"""Measure the CLI's heap as one raster grows, for ``assets/memory_profile.svg``.

Scans single GeoTIFFs of 1, 4, 16 and 36 Copernicus DEM GLO-30 tiles over Colorado
(30 m float32, 49 MiB to 1.7 GiB decompressed) with ``dggs-stream-cli ipc -r 9`` and
samples the process's resident heap (``RssAnon`` in ``/proc/<pid>/status``, Linux only)
every 20 ms. Memory-mapped file pages are left out: they are the kernel's page cache,
not memory the scan holds. Writes ``benchmarks/results/memory_profile.json``, which
``scripts/generate_memory_figure.py`` draws.

    python3 benchmarks/benchmark_memory.py --build   # once: download 1.3 GB, merge
    python3 benchmarks/benchmark_memory.py --runs 3

``--build`` downloads the 36 tiles (N37-N42, W103-W108) from the public
``copernicus-dem-30m`` AWS bucket into ``data/colorado/`` and merges the square blocks
into ``data/colorado_merged/square_<n>.tif`` with rasterio (tiled, deflate, the
tiles' own 1024-pixel blocks), the only step that needs it: ``pip install rasterio``.

Copernicus DEM: produced using Copernicus WorldDEM-30 (c) DLR e.V. 2010-2014 and
(c) Airbus Defence and Space GmbH 2014-2018, provided under COPERNICUS by the European
Union and ESA; all rights reserved.
"""

from __future__ import annotations

import argparse
import json
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TILES = ROOT / "data" / "colorado"
MERGED = ROOT / "data" / "colorado_merged"
RESULTS = ROOT / "benchmarks" / "results" / "memory_profile.json"
URL = "https://copernicus-dem-30m.s3.amazonaws.com/{name}/{name}.tif"
SIDES = (1, 2, 4, 6)  # tiles per side of each square block
TILE_PIXELS = 3600


def tile_name(lat, lon):
    return f"Copernicus_DSM_COG_10_N{lat}_00_W{lon}_00_DEM"


def block(side):
    """The tiles of the side x side block anchored at N42 W108, north-west first."""
    return [
        tile_name(lat, lon)
        for lat in range(42, 42 - side, -1)
        for lon in range(108, 108 - side, -1)
    ]


def build():
    import rasterio  # only for --build
    from rasterio.merge import merge

    TILES.mkdir(parents=True, exist_ok=True)
    MERGED.mkdir(parents=True, exist_ok=True)
    for name in block(max(SIDES)):
        path = TILES / f"{name}.tif"
        if not path.exists():
            print(f"downloading {name}.tif", flush=True)
            urllib.request.urlretrieve(URL.format(name=name), path.with_suffix(".part"))
            path.with_suffix(".part").replace(path)
    for side in SIDES:
        out = MERGED / f"square_{side}.tif"
        if out.exists():
            continue
        sources = [rasterio.open(TILES / f"{name}.tif") for name in block(side)]
        data, transform = merge(sources)
        profile = sources[0].profile | {
            "width": data.shape[2],
            "height": data.shape[1],
            "transform": transform,
            "predictor": 3,
            "BIGTIFF": "IF_SAFER",
        }
        with rasterio.open(out, "w", **profile) as dst:
            dst.write(data)
        print(
            f"wrote {out.relative_to(ROOT)} ({data.shape[2]} x {data.shape[1]})",
            flush=True,
        )


def sample(command):
    """Runs `command`; returns (seconds, [(t, heap MiB), ...]) sampled every 20 ms."""
    start = time.perf_counter()
    series = []
    with subprocess.Popen(
        command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    ) as proc:
        status = Path(f"/proc/{proc.pid}/status")
        while proc.poll() is None:
            try:
                for line in status.read_text().splitlines():
                    if line.startswith("RssAnon:"):
                        series.append(
                            (
                                round(time.perf_counter() - start, 3),
                                int(line.split()[1]) / 1024,
                            )
                        )
            except (FileNotFoundError, ProcessLookupError):
                break
            time.sleep(0.02)
    if proc.returncode:
        raise subprocess.CalledProcessError(proc.returncode, command)
    return time.perf_counter() - start, series


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--cli", default=str(ROOT / "target" / "release" / "dggs-stream-cli")
    )
    parser.add_argument("--resolution", type=int, default=9)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument(
        "--build", action="store_true", help="download and merge the inputs, then exit"
    )
    args = parser.parse_args()
    if args.build:
        build()
        return
    if not sys.platform.startswith("linux"):
        sys.exit("needs Linux: heap is read from /proc/<pid>/status")

    runs = []
    with tempfile.TemporaryDirectory() as tmp:
        for side in SIDES:
            raster = MERGED / f"square_{side}.tif"
            if not raster.exists():
                sys.exit(f"missing {raster.relative_to(ROOT)}; run with --build first")
            command = [
                args.cli,
                "ipc",
                str(raster),
                "-r",
                str(args.resolution),
                "-o",
                str(Path(tmp) / "out.ipc"),
            ]
            peaks, seconds, series = [], [], []
            for _ in range(args.runs):
                elapsed, series = sample(command)
                peaks.append(max(heap for _, heap in series))
                seconds.append(elapsed)
            pixels = (side * TILE_PIXELS) ** 2
            runs.append(
                {
                    "tiles": side * side,
                    "width": side * TILE_PIXELS,
                    "height": side * TILE_PIXELS,
                    "raster_mib": round(pixels * 4 / 2**20, 1),
                    "peak_heap_mib": round(statistics.median(peaks), 1),
                    "seconds": round(statistics.median(seconds), 2),
                    "series": series[::5],  # the last run, every 100 ms
                }
            )
            print(
                f"{side * side:2d} tiles: raster {runs[-1]['raster_mib']:7.1f} MiB, "
                f"peak heap {runs[-1]['peak_heap_mib']:6.1f} MiB, {runs[-1]['seconds']:5.1f} s",
                flush=True,
            )
    RESULTS.parent.mkdir(parents=True, exist_ok=True)
    meta = {
        "command": f"dggs-stream-cli ipc <raster> -r {args.resolution}",
        "runs": args.runs,
    }
    RESULTS.write_text(json.dumps({**meta, "results": runs}, indent=1) + "\n")
    print(f"wrote {RESULTS.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
