#!/usr/bin/env python3
"""Build the archives `capture.js` films when no real archive is at hand.

Writes two GeoTIFFs over one synthetic volcanic island (EPSG:4326, about 55 m pixels,
ocean as NoData) and converts each to an H3 pyramid with the project CLI:

* `showcase/island_terrain.pmtiles`: continuous elevation in metres (resolutions 6-10).
* `showcase/island_fbfm40.pmtiles`: categorical LANDFIRE FBFM40 codes assigned from
  elevation, aspect and distance to the coast (resolutions 6-10), so the viewer's
  built-in FBFM40 palette applies (it keys on `fbfm40` in the file name).

The island is made up; the README captions say so. Standard library only:

    cargo build --release -p dggs-stream-cli
    python3 pmtiles_viewer/debug/make_showcase.py target/release/dggs-stream-cli
"""

import math
import os
import random
import struct
import subprocess
import sys
import tempfile

WIDTH, HEIGHT = 1200, 900
PIXEL = 0.0005  # degrees, about 55 m
ORIGIN = (-157.30, 21.75)  # upper-left corner, lon/lat (open ocean)
RESOLUTIONS = "6,7,8,9,10"
NODATA = -9999

HERE = os.path.dirname(os.path.abspath(__file__))


def value_noise(seed, cells):
    rng = random.Random(seed)
    return [[rng.random() for _ in range(cells + 2)] for _ in range(cells + 2)]


def sample(grid, cells, u, v):
    x, y = u * cells, v * cells
    i, j = int(x), int(y)
    fx, fy = x - i, y - j
    fx, fy = fx * fx * (3 - 2 * fx), fy * fy * (3 - 2 * fy)
    a = grid[j][i] + (grid[j][i + 1] - grid[j][i]) * fx
    b = grid[j + 1][i] + (grid[j + 1][i + 1] - grid[j + 1][i]) * fx
    return a + (b - a) * fy


def fbm(octaves, u, v):
    total, amp = 0.0, 0.5
    for cells, grid in octaves:
        total += amp * (sample(grid, cells, u, v) - 0.5)
        amp *= 0.5
    return total


def elevation_field():
    octaves = [(c, value_noise(11 + c, c)) for c in (4, 8, 16, 32, 64)]
    ridges = [(c, value_noise(97 + c, c)) for c in (6, 12, 24)]
    rows = []
    for row in range(HEIGHT):
        v = row / HEIGHT
        line = []
        for col in range(WIDTH):
            u = col / WIDTH
            # Two overlapping shield volcanoes, the older one eroded.
            dx1, dy1 = (u - 0.42) * 1.25, (v - 0.48)
            dx2, dy2 = (u - 0.66) * 1.25, (v - 0.58)
            shield = 1.0 - math.hypot(dx1, dy1) / 0.36
            shield = max(shield, 0.75 * (1.0 - math.hypot(dx2, dy2) / 0.22))
            shield += 0.35 * fbm(octaves, u, v)
            if shield <= 0:
                line.append(None)
                continue
            # Radial valleys cut into the slopes.
            angle = math.atan2(dy1, dx1)
            valleys = abs(math.sin(angle * 9 + 6 * fbm(ridges, u, v)))
            z = 1600 * shield**1.6 * (0.55 + 0.45 * valleys)
            line.append(max(z, 1.0))
        rows.append(line)
    return rows


def fuel_model(z, coast, east_facing, noise):
    """A plausible FBFM40 code for one pixel."""
    if coast < 0.015:
        return 99 if noise > 0.2 else 98  # barren shoreline, water
    if z < 60 and noise > 0.35:
        return 91  # urban along the low coast
    if z > 1300:
        return 99 if noise > 0.4 else 101  # summit barren / sparse grass
    if east_facing:  # windward: wet forest and understory
        return 183 if z > 500 else (165 if noise > 0.5 else 162)
    # Leeward: dry grass and shrub, timber higher up.
    if z < 400:
        return 102 if noise > 0.55 else (122 if noise > 0.25 else 142)
    return 145 if z < 800 else 186


def categorical_field(elev):
    patches = [(c, value_noise(503 + c, c)) for c in (20, 40, 80)]
    rows = []
    for row in range(HEIGHT):
        line = []
        for col in range(WIDTH):
            z = elev[row][col]
            if z is None:
                line.append(None)
                continue
            # Distance to the coast, coarsely, from the nearest NoData within 6 px.
            coast = 1.0
            for d in (2, 4, 6):
                if any(
                    not (0 <= row + dy < HEIGHT and 0 <= col + dx < WIDTH)
                    or elev[row + dy][col + dx] is None
                    for dx, dy in ((d, 0), (-d, 0), (0, d), (0, -d))
                ):
                    coast = d * 0.004
                    break
            right = elev[row][min(col + 3, WIDTH - 1)] or 0.0
            left = elev[row][max(col - 3, 0)] or 0.0
            east_facing = left > right
            noise = fbm(patches, col / WIDTH, row / HEIGHT) + 0.5
            line.append(fuel_model(z, coast, east_facing, noise))
        rows.append(line)
    return rows


def write_geotiff(path, rows, fmt, sample_format, bits):
    data = bytearray()
    for line in rows:
        for value in line:
            data += struct.pack(fmt, NODATA if value is None else value)
    nodata = f"{NODATA}\0".encode()
    pixel_scale = struct.pack("<3d", PIXEL, PIXEL, 0.0)
    tiepoint = struct.pack("<6d", 0, 0, 0, ORIGIN[0], ORIGIN[1], 0)
    geokeys = struct.pack("<12H", 1, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326)
    extra = pixel_scale + tiepoint + geokeys + nodata
    extra_offset = 8
    data_offset = extra_offset + len(extra)
    ifd_offset = data_offset + len(data)
    ifd_offset += ifd_offset % 2
    entries = [
        (256, 3, 1, WIDTH),  # ImageWidth
        (257, 3, 1, HEIGHT),  # ImageLength
        (258, 3, 1, bits),  # BitsPerSample
        (259, 3, 1, 1),  # Compression: none
        (262, 3, 1, 1),  # Photometric: min-is-black
        (273, 4, 1, data_offset),  # StripOffsets
        (277, 3, 1, 1),  # SamplesPerPixel
        (278, 3, 1, HEIGHT),  # RowsPerStrip
        (279, 4, 1, len(data)),  # StripByteCounts
        (284, 3, 1, 1),  # PlanarConfiguration: chunky
        (339, 3, 1, sample_format),  # SampleFormat
        (33550, 12, 3, extra_offset),  # ModelPixelScaleTag
        (33922, 12, 6, extra_offset + len(pixel_scale)),  # ModelTiepointTag
        (
            34735,
            3,
            12,
            extra_offset + len(pixel_scale) + len(tiepoint),
        ),  # GeoKeyDirectoryTag
        (
            42113,
            2,
            len(nodata),
            extra_offset + len(pixel_scale) + len(tiepoint) + len(geokeys),
        ),  # GDAL_NODATA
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
        out.write(b"\0" * (ifd_offset - data_offset - len(data)))
        out.write(ifd)


def main():
    if len(sys.argv) != 2:
        sys.exit(f"usage: {sys.argv[0]} <path to dggs-stream-cli>")
    cli = sys.argv[1]
    out_dir = os.path.join(HERE, "showcase")
    os.makedirs(out_dir, exist_ok=True)
    elev = elevation_field()
    fuels = categorical_field(elev)
    with tempfile.TemporaryDirectory() as tmp:
        terrain_tif = os.path.join(tmp, "island_terrain.tif")
        fuels_tif = os.path.join(tmp, "island_fbfm40.tif")
        write_geotiff(terrain_tif, elev, "<f", 3, 32)
        write_geotiff(fuels_tif, fuels, "<h", 2, 16)
        for tif, name, extra in (
            (terrain_tif, "island_terrain.pmtiles", []),
            (fuels_tif, "island_fbfm40.pmtiles", ["-c"]),
        ):
            output = os.path.join(out_dir, name)
            subprocess.run(
                [cli, "pmtiles", tif, *extra, "-r", RESOLUTIONS, "-o", output],
                check=True,
            )
            print(f"wrote {output} ({os.path.getsize(output)} bytes)")


if __name__ == "__main__":
    main()
