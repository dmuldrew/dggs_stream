"""Legacy H3 scalar helper functions."""

from __future__ import annotations

import ctypes
from typing import List, Optional, Union

from ._native import _get_lib


def h3_to_string(cell: int) -> Optional[str]:
    lib = _get_lib()
    ptr = lib.dggs_stream_py_h3_to_string(int(cell))
    if not ptr:
        return None
    try:
        return ctypes.string_at(ptr).decode("utf-8")
    finally:
        lib.dggs_stream_py_free_string(ptr)


def string_to_h3(hex_str: str) -> int:
    return int(_get_lib().dggs_stream_py_string_to_h3(hex_str.encode("utf-8")))


def h3_to_lat(cell: int) -> float:
    return float(_get_lib().dggs_stream_py_h3_to_lat(int(cell)))


def h3_to_lng(cell: int) -> float:
    return float(_get_lib().dggs_stream_py_h3_to_lng(int(cell)))


def h3_get_resolution(cell: int) -> int:
    return int(_get_lib().dggs_stream_py_h3_get_resolution(int(cell)))


def h3_is_valid(cell_or_hex: Union[int, str]) -> bool:
    lib = _get_lib()
    if isinstance(cell_or_hex, str):
        return bool(lib.dggs_stream_py_h3_is_valid_str(cell_or_hex.encode("utf-8")))
    return bool(lib.dggs_stream_py_h3_is_valid_u64(int(cell_or_hex)))


def h3_to_wkb(cell_or_hex: Union[int, str]) -> Optional[bytes]:
    """OGC WKB for a cell: a Polygon, or a MultiPolygon for cells crossing 180°."""
    cell = string_to_h3(cell_or_hex) if isinstance(cell_or_hex, str) else int(cell_or_hex)
    if cell == 0:
        return None
    lib = _get_lib()
    # The native library reports the capacity that fits every cell
    # (dggs-stream-core's WKB_BUF_LEN), so the two cannot drift apart.
    cap = lib.dggs_stream_py_wkb_buf_len()
    buf = (ctypes.c_uint8 * cap)()
    written = lib.dggs_stream_py_h3_to_wkb(cell, buf, cap)
    if written == 0:
        return None
    return bytes(buf[:written])


def h3_cell_to_parent(
    cell_or_hex: Union[int, str], parent_res: int
) -> Optional[Union[int, str]]:
    lib = _get_lib()
    if isinstance(cell_or_hex, str):
        ptr = lib.dggs_stream_py_h3_cell_to_parent_str(
            cell_or_hex.encode("utf-8"), int(parent_res)
        )
        if not ptr:
            return None
        try:
            return ctypes.string_at(ptr).decode("utf-8")
        finally:
            lib.dggs_stream_py_free_string(ptr)
    res = int(lib.dggs_stream_py_h3_cell_to_parent_u64(int(cell_or_hex), int(parent_res)))
    return res if res != 0 else None


def h3_polygon_to_cells(
    wkb: bytes, resolution: int, containment: str = "contains_centroid"
) -> Optional[List[int]]:
    """Fill a WKB POLYGON / MULTIPOLYGON (WGS84 lon/lat degrees) with H3 cells.

    Returns the cells sorted ascending and deduplicated, or ``None`` if ``wkb`` is not a
    valid polygonal WKB or ``resolution`` is outside 0..15. ``containment`` is one of
    ``contains_centroid`` (default, alias ``center``), ``contains_boundary`` (``full``),
    ``intersects_boundary`` or ``covers`` (``overlapping``); an unknown name, or a polygon
    that would exceed 10,000,000 cells, raises ``ValueError``.
    """
    resolution = int(resolution)
    if not 0 <= resolution <= 15:
        return None
    lib = _get_lib()
    data = bytes(wkb)
    out_cells = ctypes.POINTER(ctypes.c_uint64)()
    out_len = ctypes.c_size_t(0)
    status = lib.dggs_stream_py_h3_polygon_to_cells(
        data,
        len(data),
        resolution,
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
