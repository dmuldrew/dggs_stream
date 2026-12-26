#!/usr/bin/env python3
"""
Write the two small rasters that stand in for the Hawaii datasets in the core tests:

* ``hawaii-continuous.tif``, for the 30 m flame length raster ``CFL_HI.tif`` (Float32), and
* ``hawaii-classes.tif``, for LANDFIRE's fuel models ``LF2024_FBFM40_HI.tif`` (Int16).

The values are made up. What they share with the datasets is the file: GDAL's own LZW
encoder, 128 x 128 tiles, 30 m pixels in Hawaii's Albers projection, and an ocean of NoData.
They cover the coast of West Maui, across the west edge of the box the class test asks for.
Needs `pip install rasterio`; run it from the repository root. The output is committed.
"""

from pathlib import Path

import numpy as np
import rasterio
from rasterio.crs import CRS
from rasterio.transform import from_origin
from rasterio.warp import transform

OUT = Path("crates/dggs-stream-core/tests/fixtures")
ALBERS = CRS.from_proj4(
    "+proj=aea +lat_1=8 +lat_2=18 +lat_0=13 +lon_0=-157 +x_0=0 +y_0=0 +datum=NAD83 +units=m"
)
# Not a multiple of the tile size, so the last row and column of tiles are padded.
WIDTH, HEIGHT = 450, 400
NODATA = -9999
# Fuel models: urban, water, bare, then grass, shrub and timber types.
CLASSES = np.array([91, 98, 99, 101, 102, 107, 121, 142, 145, 161, 165, 183, 188], np.int16)


def main() -> None:
    (x,), (y,) = transform("EPSG:4326", ALBERS, [-156.76], [20.95])
    grid = from_origin(round(x / 30) * 30, round(y / 30) * 30, 30, 30)
    row, col = np.mgrid[0:HEIGHT, 0:WIDTH].astype(np.float64)
    relief = np.sin(col / 37) * np.cos(row / 29) + 0.5 * np.sin((col + 2 * row) / 11)
    # The sea west of a winding coast, and a bay.
    sea = col < 90 + 25 * np.sin(row / 40)
    sea |= (col - 260) ** 2 + (row - 330) ** 2 < 45**2
    noise = np.random.RandomState(1).randint(0, 4, (HEIGHT, WIDTH))

    # Steps of a quarter, as modeled flame lengths come in few distinct values.
    flame = np.round((relief + 1.5) * 12 + noise) / 4
    flame = np.where(sea, NODATA, np.maximum(flame, 0)).astype(np.float32)
    patch = np.floor((relief + 1.5) / 3 * (len(CLASSES) - 1) + noise / 4).astype(int)
    fuel = np.where(sea, NODATA, CLASSES[np.clip(patch, 0, len(CLASSES) - 1)]).astype(np.int16)

    for name, values, predictor in [
        ("hawaii-continuous.tif", flame, 3),
        ("hawaii-classes.tif", fuel, 2),
    ]:
        with rasterio.open(
            OUT / name, "w", driver="GTiff", width=WIDTH, height=HEIGHT, count=1,
            dtype=values.dtype, crs=ALBERS, transform=grid, nodata=NODATA, tiled=True,
            blockxsize=128, blockysize=128, compress="LZW", predictor=predictor,
        ) as out:
            out.write(values, 1)


if __name__ == "__main__":
    main()
