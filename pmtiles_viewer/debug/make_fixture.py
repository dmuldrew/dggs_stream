#!/usr/bin/env python3
"""Regenerate the viewer test fixtures, `fixtures/terrain.pmtiles`,
`fixtures/terrain_sparse.pmtiles`, `fixtures/dateline.pmtiles` and
`fixtures/classes.pmtiles`.

Writes a small float32 GeoTIFF of synthetic terrain near San Francisco (EPSG:4326, one
strip, standard library only) and converts it with the project CLI. The sparse archive
holds nonconsecutive resolutions, so it has no tiles at the zooms between their bands,
including the zoom the raster's extent fits at. The dateline archive is the same terrain
moved across the antimeridian near Fiji, so its `data_bounds` wrap (`west > east`).
The classes archive is categorical, over a raster of class codes that include 0:

    cargo build -p dggs-stream-cli
    python3 pmtiles_viewer/debug/make_fixture.py target/debug/dggs-stream-cli
"""

import math
import os
import struct
import subprocess
import sys
import tempfile

SIDE = 256
PIXEL = 0.0004  # degrees, about 35 m
SF = (-122.52, 37.81)  # upper-left corner, lon/lat
FIJI = (179.95, -16.70)  # spans 179.95 to 180.05 (-179.95)
CLASSES = (0, 10, 20, 30)


def terrain(row, col):
    return 300 + 120 * math.sin(col / 37) * math.cos(row / 51) + 40 * math.sin((col + row) / 13)


def classes(row, col):
    """Vertical bands, one per class."""
    return CLASSES[col * len(CLASSES) // SIDE]


FIXTURES = {
    "terrain.pmtiles": ("7,8,9", SF, terrain),
    # Tiles at zooms 0-9 and 14 only; the raster's extent fits at about zoom 11.
    "terrain_sparse.pmtiles": ("5,9", SF, terrain),
    "dateline.pmtiles": ("7,8,9", FIJI, terrain),
    "classes.pmtiles": ("7,8", SF, classes),
}

HERE = os.path.dirname(os.path.abspath(__file__))


def write_geotiff(path, origin, value_at):
    data = bytearray()
    for row in range(SIDE):
        for col in range(SIDE):
            data += struct.pack("<f", value_at(row, col))
    pixel_scale = struct.pack("<3d", PIXEL, PIXEL, 0.0)
    tiepoint = struct.pack("<6d", 0, 0, 0, origin[0], origin[1], 0)
    geokeys = struct.pack("<12H", 1, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326)
    # Header, then the out-of-line tag values, then the pixels, then the IFD.
    extra = pixel_scale + tiepoint + geokeys
    extra_offset = 8
    data_offset = extra_offset + len(extra)
    ifd_offset = data_offset + len(data)
    entries = [
        (256, 3, 1, SIDE),  # ImageWidth
        (257, 3, 1, SIDE),  # ImageLength
        (258, 3, 1, 32),  # BitsPerSample
        (259, 3, 1, 1),  # Compression: none
        (262, 3, 1, 1),  # Photometric: min-is-black
        (273, 4, 1, data_offset),  # StripOffsets
        (277, 3, 1, 1),  # SamplesPerPixel
        (278, 3, 1, SIDE),  # RowsPerStrip
        (279, 4, 1, len(data)),  # StripByteCounts
        (284, 3, 1, 1),  # PlanarConfiguration: chunky
        (339, 3, 1, 3),  # SampleFormat: IEEE float
        (33550, 12, 3, extra_offset),  # ModelPixelScaleTag
        (33922, 12, 6, extra_offset + len(pixel_scale)),  # ModelTiepointTag
        (34735, 3, 12, extra_offset + len(pixel_scale) + len(tiepoint)),  # GeoKeyDirectoryTag
    ]
    ifd = struct.pack("<H", len(entries))
    for tag, kind, count, value in entries:
        if kind == 3 and count == 1:
            ifd += struct.pack("<HHIHH", tag, kind, count, value, 0)
        else:
            ifd += struct.pack("<HHII", tag, kind, count, value)
    ifd += struct.pack("<I", 0)
    with open(path, "wb") as out:
        out.write(b"II*\x00" + struct.pack("<I", ifd_offset))
        out.write(extra)
        out.write(data)
        out.write(ifd)


def main():
    if len(sys.argv) != 2:
        sys.exit(f"usage: {sys.argv[0]} <path to dggs-stream-cli>")
    cli = sys.argv[1]
    os.makedirs(os.path.join(HERE, "fixtures"), exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        for name, (resolutions, origin, value_at) in FIXTURES.items():
            tif = os.path.join(tmp, name.replace(".pmtiles", ".tif"))
            write_geotiff(tif, origin, value_at)
            output = os.path.join(HERE, "fixtures", name)
            categorical = ["--categorical"] if value_at is classes else []
            subprocess.run([cli, "pmtiles", tif, "-r", resolutions, "-o", output, *categorical], check=True)
            print(f"wrote {output} ({os.path.getsize(output)} bytes)")


if __name__ == "__main__":
    main()
