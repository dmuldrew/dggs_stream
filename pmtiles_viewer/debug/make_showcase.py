#!/usr/bin/env python3
"""Build the Kauai archives `capture.js`, `compare.js` and `ladder.js` film, into `showcase/`.

Downloads its sources once into the repository's `data/` (git-ignored), from public AWS
Open Data buckets, then converts them with the project CLI:

* Elevation from the two Copernicus DEM GLO-30 tiles that cover Kauai (30 m, about
  6.5 MB). The DEM gives the ocean 0 m, so 0 is passed as NoData.
  - `kauai_dem_h3.pmtiles`: H3 resolutions 6-10.
  - `kauai_dem_{a5,s2,healpix}.pmtiles`: resolutions 11-16, the nearest cell sizes on
    those grids (at zoom 12, about 300-800 cells cover Kauai on each grid).
* Land cover from the ESA WorldCover 2021 tile over Hawaii (10 m, 11 classes, about
  4.3 MB). WorldCover gives the ocean the class of permanent water, 80, so 80 is passed
  as NoData, which drops a few inland reservoirs too.
  - `kauai_worldcover_h3.pmtiles`: categorical, H3 resolutions 6-10.

Standard library only:

    cargo build --release -p dggs-stream-cli
    python3 pmtiles_viewer/debug/make_showcase.py target/release/dggs-stream-cli

Copernicus DEM: produced using Copernicus WorldDEM-30 (c) DLR e.V. 2010-2014 and
(c) Airbus Defence and Space GmbH 2014-2018, provided under COPERNICUS by the European
Union and ESA; all rights reserved.
ESA WorldCover: (c) ESA WorldCover project 2021 / Contains modified Copernicus Sentinel
data (2021) processed by ESA WorldCover consortium; CC BY 4.0.
"""

import os
import subprocess
import sys
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.normpath(os.path.join(HERE, "..", "..", "data"))
KAUAI = "-159.83,21.83,-159.25,22.30"

DEM_URL = "https://copernicus-dem-30m.s3.amazonaws.com/{name}/{name}.tif"
DEM_TILES = [
    f"Copernicus_DSM_COG_10_{tile}_DEM" for tile in ("N21_00_W160_00", "N22_00_W160_00")
]
DEM_GRIDS = {
    "h3": "6,7,8,9,10",
    "a5": "11,12,13,14,15,16",
    "s2": "11,12,13,14,15,16",
    "healpix": "11,12,13,14,15,16",
}

WORLDCOVER_URL = (
    "https://esa-worldcover.s3.eu-central-1.amazonaws.com/v200/2021/map/{name}.tif"
)
WORLDCOVER_TILE = "ESA_WorldCover_10m_2021_v200_N21W162_Map"


def fetch(url, name):
    """The local path of `name`.tif in data/, downloading it from `url` if missing."""
    path = os.path.join(DATA, f"{name}.tif")
    if not os.path.exists(path):
        print(f"downloading {name}.tif")
        urllib.request.urlretrieve(url.format(name=name), path + ".part")
        os.replace(path + ".part", path)
    return path


def pmtiles(cli, source, output, *args):
    subprocess.run(
        [cli, "pmtiles", source, *args, "--bbox", KAUAI, "-o", output], check=True
    )
    print(f"wrote {output} ({os.path.getsize(output)} bytes)")


def main():
    if len(sys.argv) != 2:
        sys.exit(f"usage: {sys.argv[0]} <path to dggs-stream-cli>")
    cli = sys.argv[1]
    out_dir = os.path.join(HERE, "showcase")
    os.makedirs(out_dir, exist_ok=True)
    os.makedirs(DATA, exist_ok=True)

    # The CLI reads a comma-separated list of rasters as one mosaic.
    dem = ",".join(fetch(DEM_URL, name) for name in DEM_TILES)
    for grid, resolutions in DEM_GRIDS.items():
        output = os.path.join(out_dir, f"kauai_dem_{grid}.pmtiles")
        pmtiles(cli, dem, output, "--grid", grid, "--nodata", "0", "-r", resolutions)

    worldcover = fetch(WORLDCOVER_URL, WORLDCOVER_TILE)
    output = os.path.join(out_dir, "kauai_worldcover_h3.pmtiles")
    pmtiles(cli, worldcover, output, "-c", "--nodata", "80", "-r", "6,7,8,9,10")


if __name__ == "__main__":
    main()
