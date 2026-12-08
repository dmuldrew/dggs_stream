"""Fixtures for the pytest suite that runs the in-tree `dggs_stream` package against real
Polars and PyArrow.

The package is imported from `crates/dggs-stream-python/python` and loads the native library
from `DGGS_STREAM_PYTHON_LIB` or, failing that, `target/{release,debug}` (build it with
`cargo build -p dggs-stream-python --lib`). Rasters are written by a minimal TIFF writer, and
the expected per-cell values are computed independently by indexing every pixel centre with
the `h3` package.
"""

from __future__ import annotations

import struct
import sys
from collections import defaultdict
from pathlib import Path
from typing import Callable, Dict, Tuple

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "python"))

# Near San Francisco; 0.0005° pixels give a few dozen resolution-9 cells per raster.
ORIGIN = (-122.45, 37.80)
PIXEL = 0.0005
RES = 9


def write_geotiff(
    path: Path,
    width: int,
    height: int,
    value: Callable[[int, int], float],
    *,
    dtype: str = "f32",
    origin: Tuple[float, float] = ORIGIN,
    pixel: float = PIXEL,
    rows_per_strip: int = 0,
    bands: int = 1,
    photometric: int = 1,
) -> None:
    """Uncompressed little-endian GeoTIFF (EPSG:4326 GeoKeys) of one or two bands.

    `dtype` is `"f16"` or `"f32"` (IEEE float), or `"u8"`; `value(col, row)` gives each pixel, as a
    tuple of `bands` values when `bands` is 2 (stored pixel-interleaved). The image is one
    strip unless `rows_per_strip` is set. `photometric` is the TIFF
    PhotometricInterpretation (3 marks palette indices, i.e. class codes).
    """
    assert bands in (1, 2), "per-sample tags of more than two bands do not fit inline"
    fmt, bits, sample_format = {"f16": ("e", 16, 3), "f32": ("f", 32, 3), "u8": ("B", 8, 1)}[dtype]
    values = [value(c, r) for r in range(height) for c in range(width)]
    if bands > 1:
        values = [v for px in values for v in px]
    data = struct.pack(f"<{len(values)}{fmt}", *values)
    rows = rows_per_strip or height
    row_bytes = width * bits // 8 * bands
    strips = [data[y * row_bytes : min(y + rows, height) * row_bytes] for y in range(0, height, rows)]
    n = len(strips)
    scale = struct.pack("<3d", pixel, pixel, 0.0)
    tiepoint = struct.pack("<6d", 0.0, 0.0, 0.0, origin[0], origin[1], 0.0)
    geokeys = struct.pack("<12H", 1, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326)
    counts = struct.pack(f"<{n}I", *(len(strip) for strip in strips))
    # Strip offsets are patched in once the data offset is known.
    blobs = [scale, tiepoint, geokeys, counts, b"\0" * 4 * n]
    # (tag, type, count, value-or-blob-index); SHORT=3, LONG=4, DOUBLE=12
    entries = [
        (256, 3, 1, width), (257, 3, 1, height), (258, 3, bands, bits), (259, 3, 1, 1),
        (262, 3, 1, photometric), (273, 4, n, "offsets"), (277, 3, 1, bands), (278, 3, 1, rows),
        (279, 4, n, "counts"), (339, 3, bands, sample_format),
        (33550, 12, 3, 0), (33922, 12, 6, 1), (34735, 3, 12, 2),
    ]
    offset = 8 + 2 + 12 * len(entries) + 4
    blob_offsets = []
    for blob in blobs:
        blob_offsets.append(offset)
        offset += len(blob)
    strip_offsets = []
    for strip in strips:
        strip_offsets.append(offset)
        offset += len(strip)
    blobs[4] = struct.pack(f"<{n}I", *strip_offsets)

    out = bytearray(b"II*\x00" + struct.pack("<I", 8) + struct.pack("<H", len(entries)))
    for tag, typ, count, val in entries:
        if val == "offsets":
            val = strip_offsets[0] if n == 1 else blob_offsets[4]
        elif val == "counts":
            val = len(strips[0]) if n == 1 else blob_offsets[3]
        elif tag in (33550, 33922, 34735):
            val = blob_offsets[val]
        if typ == 3 and count == 1:
            out += struct.pack("<HHIHH", tag, typ, count, val, 0)
        elif typ == 3 and count == 2 and tag in (258, 339):
            # Two per-sample SHORTs fit in the entry's 4-byte value field.
            out += struct.pack("<HHIHH", tag, typ, count, val, val)
        else:
            out += struct.pack("<HHII", tag, typ, count, val)
    out += struct.pack("<I", 0)
    for blob in blobs:
        out += blob
    for strip in strips:
        out += strip
    path.write_bytes(bytes(out))


def gradient_value(c: int, r: int) -> float:
    # Integers keep float32 sums exact.
    return float((c + 3 * r) % 17 + 1)


def class_value(c: int, r: int) -> int:
    return (c // 4 + r // 4) % 5 + 1


def pixel_cells(width: int, height: int, res: int) -> Dict[Tuple[int, int], int]:
    """H3 cell of each pixel centre, indexed directly with the `h3` package."""
    h3 = pytest.importorskip("h3")
    cells = {}
    for r in range(height):
        for c in range(width):
            lng = ORIGIN[0] + PIXEL * (c + 0.5)
            lat = ORIGIN[1] - PIXEL * (r + 0.5)
            cells[(c, r)] = h3.str_to_int(h3.latlng_to_cell(lat, lng, res))
    return cells


def frame(obj):
    """`pl.from_arrow` result as a DataFrame (Polars 2 reads a struct stream as a Series)."""
    import polars as pl

    out = pl.from_arrow(obj)
    return out.struct.unnest() if isinstance(out, pl.Series) else out


def sort(df):
    return df.sort("h3_index")


def sort_cells(df):
    keys = [k for k in ("resolution", "h3_index", "category") if k in df.columns]
    return df.sort(keys)


def assert_frames_close(got, expected):
    """Equal rows, floats compared to 1e-12: narrowing resolutions, filtering in the
    engine or projecting columns changes the floating-point summation order of overlay
    weights, not the values."""
    import polars as pl

    got, expected = sort_cells(got), sort_cells(expected)
    assert got.columns == expected.columns
    assert got.height == expected.height
    for name in expected.columns:
        a, b = expected[name].to_list(), got[name].to_list()
        if expected[name].dtype == pl.Float64:
            assert b == pytest.approx(a, rel=1e-12, abs=1e-12, nan_ok=True), name
        else:
            assert b == a, name


@pytest.fixture(scope="session")
def dggs_stream():
    import dggs_stream

    dggs_stream._native._get_lib()
    return dggs_stream


@pytest.fixture(scope="session")
def gradient_tif(tmp_path_factory) -> Path:
    path = tmp_path_factory.mktemp("rasters") / "gradient.tif"
    write_geotiff(path, 64, 48, gradient_value)
    return path


@pytest.fixture(scope="session")
def classes_tif(tmp_path_factory) -> Path:
    path = tmp_path_factory.mktemp("rasters") / "classes.tif"
    write_geotiff(path, 48, 48, class_value, dtype="u8")
    return path


@pytest.fixture(scope="session")
def eager(dggs_stream, gradient_tif):
    """Full continuous scan of `gradient_tif`, read through `pyarrow.table`, sorted by cell."""
    pa = pytest.importorskip("pyarrow")
    pytest.importorskip("polars")
    return sort(frame(pa.table(dggs_stream.RasterArrowStream(gradient_tif, RES))))


@pytest.fixture(scope="session")
def gradient_expected() -> Dict[int, Dict[str, float]]:
    """Per-cell count, sum, mean, min and max of `gradient_tif`."""
    acc: Dict[int, list] = defaultdict(list)
    for (c, r), cell in pixel_cells(64, 48, RES).items():
        acc[cell].append(gradient_value(c, r))
    return {
        cell: {
            "count": float(len(v)),
            "sum": sum(v),
            "mean": sum(v) / len(v),
            "min": min(v),
            "max": max(v),
        }
        for cell, v in acc.items()
    }


@pytest.fixture(scope="session")
def classes_expected() -> Dict[int, Dict[int, float]]:
    """Per-cell pixel count of each class in `classes_tif`."""
    acc: Dict[int, Dict[int, float]] = defaultdict(lambda: defaultdict(float))
    for (c, r), cell in pixel_cells(48, 48, RES).items():
        acc[cell][class_value(c, r)] += 1.0
    return {cell: dict(classes) for cell, classes in acc.items()}
