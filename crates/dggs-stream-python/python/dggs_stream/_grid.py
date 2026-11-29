"""Grid-neutral scalar helper functions."""

from __future__ import annotations

import ctypes
from pathlib import Path
from typing import List, Optional, Tuple, Union

from ._native import _get_lib, _raise_if_err
from ._options import _normalize_grid


def _grid_code(grid: Optional[str]) -> Tuple[ctypes.CDLL, int]:
    lib = _get_lib()
    if not hasattr(lib, "dggs_stream_py_grid_code"):
        raise RuntimeError("grid scalar functions require a newer dggs_stream native library")
    return lib, int(lib.dggs_stream_py_grid_code(_normalize_grid(grid).encode("utf-8")))


def _as_cell(cell_or_hex: Union[int, str]) -> int:
    """A cell id from an integer or its hexadecimal string; 0 (never a cell) if malformed."""
    if isinstance(cell_or_hex, str):
        try:
            cell = int(cell_or_hex, 16)
        except ValueError:
            return 0
    else:
        cell = int(cell_or_hex)
    return cell if 0 < cell < 1 << 64 else 0


def auto_resolution(
    path: Union[str, Path], grid: str = "h3", *, offset: int = 0, crs: Optional[str] = None
) -> int:
    """The resolution `resolutions="auto"` picks for a raster on `grid`: the one whose
    cells are closest in area to the raster's ground pixels (`offset=0`). A positive
    `offset` N picks the N-th resolution whose cells are smaller than a pixel, a negative
    one the N-th whose cells are at least pixel-sized, clamped to the grid's range. `crs` overrides the raster's CRS.
    """
    lib, code = _grid_code(grid)
    if not hasattr(lib, "dggs_stream_py_auto_resolution"):
        raise RuntimeError("auto_resolution requires a newer dggs_stream native library")
    if isinstance(offset, bool) or not isinstance(offset, int):
        raise TypeError(f"offset must be an int, got {type(offset).__name__}")
    err = ctypes.c_void_p(0)
    res = lib.dggs_stream_py_auto_resolution(
        str(path).encode("utf-8"),
        code,
        max(-1000, min(1000, offset)),
        crs.encode("utf-8") if crs else None,
        ctypes.byref(err),
    )
    _raise_if_err(err)
    if res < 0:
        raise RuntimeError("Failed to determine the auto resolution")
    return int(res)


def lonlat_to_cell(lon: float, lat: float, resolution: int, grid: str = "h3") -> Optional[int]:
    """The cell of `grid` holding a WGS84 point (degrees) at `resolution`, or `None` if
    the latitude is outside -90..90 or the resolution outside the grid's range."""
    lib, code = _grid_code(grid)
    cell = int(lib.dggs_stream_py_grid_lonlat_to_cell(code, float(lon), float(lat), int(resolution)))
    return cell or None


def cell_to_string(cell: int, grid: str = "h3") -> Optional[str]:
    """A cell id as its lowercase hexadecimal string (the `{grid}_hex` column), or `None`
    if it is not a cell of `grid`."""
    return format(int(cell), "x") if cell_is_valid(cell, grid) else None


def string_to_cell(hex_str: str, grid: str = "h3") -> Optional[int]:
    """The cell id of a hexadecimal string, or `None` if it is not a cell of `grid`."""
    cell = _as_cell(hex_str)
    return cell if cell and cell_is_valid(cell, grid) else None


def cell_is_valid(cell_or_hex: Union[int, str], grid: str = "h3") -> bool:
    lib, code = _grid_code(grid)
    cell = _as_cell(cell_or_hex)
    return bool(cell) and bool(lib.dggs_stream_py_grid_is_valid(code, cell))


def cell_to_lat(cell_or_hex: Union[int, str], grid: str = "h3") -> float:
    """Centre latitude in degrees (NaN for an invalid cell)."""
    lib, code = _grid_code(grid)
    return float(lib.dggs_stream_py_grid_to_lat(code, _as_cell(cell_or_hex)))


def cell_to_lng(cell_or_hex: Union[int, str], grid: str = "h3") -> float:
    """Centre longitude in degrees (NaN for an invalid cell)."""
    lib, code = _grid_code(grid)
    return float(lib.dggs_stream_py_grid_to_lng(code, _as_cell(cell_or_hex)))


def cell_resolution(cell_or_hex: Union[int, str], grid: str = "h3") -> int:
    """The cell's resolution, or -1 for an invalid cell."""
    lib, code = _grid_code(grid)
    return int(lib.dggs_stream_py_grid_get_resolution(code, _as_cell(cell_or_hex)))


def cell_to_parent(
    cell_or_hex: Union[int, str], parent_res: int, grid: str = "h3"
) -> Optional[Union[int, str]]:
    """The ancestor at `parent_res`, in the form given (integer or hex string); `None` if
    the cell is invalid or `parent_res` is finer than it."""
    lib, code = _grid_code(grid)
    parent = int(lib.dggs_stream_py_grid_cell_to_parent(code, _as_cell(cell_or_hex), int(parent_res)))
    if not parent:
        return None
    return format(parent, "x") if isinstance(cell_or_hex, str) else parent


def cell_to_wkb(cell_or_hex: Union[int, str], grid: str = "h3") -> Optional[bytes]:
    """OGC WKB for a cell: a Polygon, or a MultiPolygon for cells crossing 180°."""
    lib, code = _grid_code(grid)
    cap = lib.dggs_stream_py_wkb_buf_len()
    buf = (ctypes.c_uint8 * cap)()
    written = lib.dggs_stream_py_grid_to_wkb(code, _as_cell(cell_or_hex), buf, cap)
    return bytes(buf[:written]) if written else None


def polygon_to_cells(
    wkb: bytes, resolution: int, containment: str = "contains_centroid", grid: str = "h3"
) -> Optional[List[int]]:
    """Fill a WKB POLYGON / MULTIPOLYGON (WGS84 lon/lat degrees) with cells of `grid`.

    As `h3_polygon_to_cells`: the cells sorted ascending and deduplicated, `None` for an
    invalid polygon or a resolution outside the grid's range, and `ValueError` for an
    unknown containment mode or a polygon that would exceed 10,000,000 cells.
    """
    lib, code = _grid_code(grid)
    data = bytes(wkb)
    out_cells = ctypes.POINTER(ctypes.c_uint64)()
    out_len = ctypes.c_size_t(0)
    status = lib.dggs_stream_py_grid_polygon_to_cells(
        code,
        data,
        len(data),
        int(resolution),
        containment.encode("utf-8"),
        ctypes.byref(out_cells),
        ctypes.byref(out_len),
    )
    if status == 0:
        try:
            return [int(out_cells[i]) for i in range(out_len.value)]
        finally:
            lib.dggs_stream_py_free_cells(out_cells, out_len.value)
    if status == 2:
        raise ValueError(f"unknown containment mode {containment!r}")
    if status == 3:
        raise ValueError(
            "polygon would produce more than 10,000,000 cells; "
            "use a coarser resolution or split the polygon"
        )
    return None
