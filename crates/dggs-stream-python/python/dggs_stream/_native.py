"""Native library discovery, ctypes ABI declarations, and Arrow capsule ownership."""

from __future__ import annotations

import ctypes
import os
import sys
import threading
import warnings
from pathlib import Path
from typing import Any, Dict, Optional

# -----------------------------------------------------------------------------
# Dynamic Library Discovery & C-ABI Signatures
# -----------------------------------------------------------------------------

def _find_native_library() -> str:
    env_override = os.environ.get("DGGS_STREAM_PYTHON_LIB")
    if env_override and os.path.exists(env_override):
        return env_override

    if sys.platform == "darwin":
        names = ["libdggs_stream_python.dylib"]
    elif sys.platform == "win32":
        names = ["dggs_stream_python.dll", "libdggs_stream_python.dll"]
    else:
        names = ["libdggs_stream_python.so"]

    pkg_dir = Path(__file__).resolve().parent
    # Search package directory and workspace target/{release,debug} directories
    search_dirs = [
        pkg_dir,
        pkg_dir.parent.parent.parent.parent / "target" / "release",
        pkg_dir.parent.parent.parent.parent / "target" / "debug",
    ]
    for d in search_dirs:
        for name in names:
            cand = d / name
            if cand.exists():
                return str(cand)

    raise RuntimeError(
        "Could not locate libdggs_stream_python shared library. "
        "Run `cargo build -p dggs-stream-python` or set DGGS_STREAM_PYTHON_LIB."
    )


_LIB: Optional[ctypes.CDLL] = None
_LIB_LOCK = threading.Lock()


def _get_lib() -> ctypes.CDLL:
    global _LIB
    if _LIB is not None:
        return _LIB

    with _LIB_LOCK:
        if _LIB is not None:
            return _LIB
        return _load_lib_locked()


def _load_lib_locked() -> ctypes.CDLL:
    global _LIB

    lib = ctypes.CDLL(_find_native_library())
    if not hasattr(lib, "dggs_stream_py_create_arrow_schema"):
        raise RuntimeError(
            f"The native library at {lib._name} uses an incompatible dggs_stream Python ABI. "
            "Rebuild it from this checkout or set DGGS_STREAM_PYTHON_LIB to a matching build."
        )

    # Schema & Stream C-ABI
    lib.dggs_stream_py_create_arrow_schema.argtypes = [
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.POINTER(ctypes.c_void_p),
    ]
    lib.dggs_stream_py_create_arrow_schema.restype = ctypes.c_void_p

    lib.dggs_stream_py_free_arrow_schema.argtypes = [ctypes.c_void_p]
    lib.dggs_stream_py_free_arrow_schema.restype = None

    lib.dggs_stream_py_create_arrow_stream.argtypes = [
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_double,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_int64,
        ctypes.POINTER(ctypes.c_void_p),
    ]
    lib.dggs_stream_py_create_arrow_stream.restype = ctypes.c_void_p

    lib.dggs_stream_py_free_arrow_stream.argtypes = [ctypes.c_void_p]
    lib.dggs_stream_py_free_arrow_stream.restype = None

    lib.dggs_stream_py_open_batch_reader.argtypes = [
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_double,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_int64,
        ctypes.c_int64,
        ctypes.POINTER(ctypes.c_void_p),
    ]
    lib.dggs_stream_py_open_batch_reader.restype = ctypes.c_void_p

    lib.dggs_stream_py_batch_reader_next.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_void_p),
    ]
    lib.dggs_stream_py_batch_reader_next.restype = ctypes.c_void_p

    lib.dggs_stream_py_free_batch_reader.argtypes = [ctypes.c_void_p]
    lib.dggs_stream_py_free_batch_reader.restype = None

    lib.dggs_stream_py_scan_json.argtypes = [
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_double,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_int64,
        ctypes.POINTER(ctypes.c_void_p),
    ]
    lib.dggs_stream_py_scan_json.restype = ctypes.c_void_p

    lib.dggs_stream_py_free_string.argtypes = [ctypes.c_void_p]
    lib.dggs_stream_py_free_string.restype = None

    # `_ex` scan variants (newer libraries) add `strict_transforms`; the JSON scan
    # also reports dropped samples, and batch readers expose a running count.
    scan_args = list(lib.dggs_stream_py_scan_json.argtypes[:-1])
    err_ptr = [ctypes.POINTER(ctypes.c_void_p)]
    if hasattr(lib, "dggs_stream_py_create_arrow_stream_ex"):
        lib.dggs_stream_py_create_arrow_stream_ex.argtypes = scan_args + [ctypes.c_int] + err_ptr
        lib.dggs_stream_py_create_arrow_stream_ex.restype = ctypes.c_void_p
        lib.dggs_stream_py_open_batch_reader_ex.argtypes = (
            scan_args + [ctypes.c_int64, ctypes.c_int] + err_ptr
        )
        lib.dggs_stream_py_open_batch_reader_ex.restype = ctypes.c_void_p
        lib.dggs_stream_py_scan_json_ex.argtypes = (
            scan_args + [ctypes.c_int, ctypes.POINTER(ctypes.c_uint64)] + err_ptr
        )
        lib.dggs_stream_py_scan_json_ex.restype = ctypes.c_void_p
        lib.dggs_stream_py_batch_reader_transform_failures.argtypes = [ctypes.c_void_p]
        lib.dggs_stream_py_batch_reader_transform_failures.restype = ctypes.c_uint64

        # Partitioned scans (newer libraries).
        if hasattr(lib, "dggs_stream_py_merge_partials"):
            lib.dggs_stream_py_plan_partitions.argtypes = [
                ctypes.c_char_p,
                ctypes.c_char_p,
                ctypes.c_char_p,
                ctypes.c_int64,
            ] + err_ptr
            lib.dggs_stream_py_plan_partitions.restype = ctypes.c_void_p
            lib.dggs_stream_py_create_arrow_schema_partitioned.argtypes = list(
                lib.dggs_stream_py_create_arrow_schema.argtypes
            )
            lib.dggs_stream_py_create_arrow_schema_partitioned.restype = ctypes.c_void_p
            lib.dggs_stream_py_create_arrow_stream_partitioned.argtypes = (
                scan_args + [ctypes.c_int, ctypes.c_char_p] + err_ptr
            )
            lib.dggs_stream_py_create_arrow_stream_partitioned.restype = ctypes.c_void_p
            lib.dggs_stream_py_open_batch_reader_partitioned.argtypes = (
                scan_args + [ctypes.c_int64, ctypes.c_int, ctypes.c_char_p] + err_ptr
            )
            lib.dggs_stream_py_open_batch_reader_partitioned.restype = ctypes.c_void_p
            lib.dggs_stream_py_merge_partials.argtypes = [
                ctypes.c_void_p,
                ctypes.c_int,
                ctypes.c_char_p,
            ] + err_ptr
            lib.dggs_stream_py_merge_partials.restype = ctypes.c_void_p

    # `_v2` scan variants (newer libraries) add a partition argument (NULL for a whole
    # scan) and an options JSON object, which carries band, sampling and the other options
    # the positional arguments have no slot for.
    if hasattr(lib, "dggs_stream_py_create_arrow_stream_v2"):
        lib.dggs_stream_py_create_arrow_stream_v2.argtypes = (
            scan_args + [ctypes.c_int, ctypes.c_char_p, ctypes.c_char_p] + err_ptr
        )
        lib.dggs_stream_py_create_arrow_stream_v2.restype = ctypes.c_void_p
        lib.dggs_stream_py_open_batch_reader_v2.argtypes = (
            scan_args + [ctypes.c_int64, ctypes.c_int, ctypes.c_char_p, ctypes.c_char_p] + err_ptr
        )
        lib.dggs_stream_py_open_batch_reader_v2.restype = ctypes.c_void_p
        lib.dggs_stream_py_scan_json_v2.argtypes = (
            scan_args
            + [ctypes.c_int, ctypes.c_char_p, ctypes.POINTER(ctypes.c_uint64)]
            + err_ptr
        )
        lib.dggs_stream_py_scan_json_v2.restype = ctypes.c_void_p
        lib.dggs_stream_py_plan_partitions_v2.argtypes = [
            ctypes.c_char_p,
            ctypes.c_char_p,
            ctypes.c_char_p,
            ctypes.c_int64,
            ctypes.c_char_p,
        ] + err_ptr
        lib.dggs_stream_py_plan_partitions_v2.restype = ctypes.c_void_p

    if hasattr(lib, "dggs_stream_py_merge_partials_v2"):
        lib.dggs_stream_py_merge_partials_v2.argtypes = [
            ctypes.c_void_p,
            ctypes.c_int,
            ctypes.c_char_p,
            ctypes.c_char_p,
        ] + err_ptr
        lib.dggs_stream_py_merge_partials_v2.restype = ctypes.c_void_p
        lib.dggs_stream_py_create_arrow_schema_v2.argtypes = [
            ctypes.c_int,
            ctypes.c_char_p,
            ctypes.c_char_p,
            ctypes.c_int,
            ctypes.c_char_p,
        ] + err_ptr
        lib.dggs_stream_py_create_arrow_schema_v2.restype = ctypes.c_void_p
        lib.dggs_stream_py_quantile_columns.argtypes = [ctypes.c_char_p] + err_ptr
        lib.dggs_stream_py_quantile_columns.restype = ctypes.c_void_p
    if hasattr(lib, "dggs_stream_py_points_open"):
        lib.dggs_stream_py_points_open.argtypes = [ctypes.c_void_p, ctypes.c_char_p] + err_ptr
        lib.dggs_stream_py_points_open.restype = ctypes.c_void_p
        lib.dggs_stream_py_points_schema.argtypes = [ctypes.c_void_p] + err_ptr
        lib.dggs_stream_py_points_schema.restype = ctypes.c_void_p
        lib.dggs_stream_py_points_next.argtypes = [ctypes.c_void_p] + err_ptr
        lib.dggs_stream_py_points_next.restype = ctypes.c_void_p
        lib.dggs_stream_py_points_stats.argtypes = [
            ctypes.c_void_p,
            ctypes.POINTER(ctypes.c_uint64),
            ctypes.POINTER(ctypes.c_uint64),
        ]
        lib.dggs_stream_py_points_stats.restype = None
        lib.dggs_stream_py_points_free.argtypes = [ctypes.c_void_p]
        lib.dggs_stream_py_points_free.restype = None
    if hasattr(lib, "dggs_stream_py_swath_open"):
        lib.dggs_stream_py_swath_open.argtypes = [ctypes.c_void_p, ctypes.c_char_p] + err_ptr
        lib.dggs_stream_py_swath_open.restype = ctypes.c_void_p
        lib.dggs_stream_py_swath_schema.argtypes = [ctypes.c_void_p] + err_ptr
        lib.dggs_stream_py_swath_schema.restype = ctypes.c_void_p
        lib.dggs_stream_py_swath_next.argtypes = [ctypes.c_void_p] + err_ptr
        lib.dggs_stream_py_swath_next.restype = ctypes.c_void_p
        lib.dggs_stream_py_swath_stats.argtypes = [ctypes.c_void_p] + err_ptr
        lib.dggs_stream_py_swath_stats.restype = ctypes.c_void_p
        lib.dggs_stream_py_swath_free.argtypes = [ctypes.c_void_p]
        lib.dggs_stream_py_swath_free.restype = None
    if hasattr(lib, "dggs_stream_py_copc_open"):
        lib.dggs_stream_py_copc_info.argtypes = [
            ctypes.c_char_p,
            ctypes.c_char_p,
        ] + err_ptr
        lib.dggs_stream_py_copc_info.restype = ctypes.c_void_p
        lib.dggs_stream_py_copc_open.argtypes = [
            ctypes.c_char_p,
            ctypes.c_char_p,
        ] + err_ptr
        lib.dggs_stream_py_copc_open.restype = ctypes.c_void_p
        lib.dggs_stream_py_copc_schema.argtypes = [ctypes.c_void_p] + err_ptr
        lib.dggs_stream_py_copc_schema.restype = ctypes.c_void_p
        lib.dggs_stream_py_copc_next.argtypes = [ctypes.c_void_p] + err_ptr
        lib.dggs_stream_py_copc_next.restype = ctypes.c_void_p
        lib.dggs_stream_py_copc_stats.argtypes = [ctypes.c_void_p] + err_ptr
        lib.dggs_stream_py_copc_stats.restype = ctypes.c_void_p
        lib.dggs_stream_py_copc_free.argtypes = [ctypes.c_void_p]
        lib.dggs_stream_py_copc_free.restype = None
    if hasattr(lib, "dggs_stream_py_zarr_open"):
        lib.dggs_stream_py_zarr_inspect.argtypes = [
            ctypes.c_char_p,
            ctypes.c_char_p,
        ] + err_ptr
        lib.dggs_stream_py_zarr_inspect.restype = ctypes.c_void_p
        lib.dggs_stream_py_zarr_open.argtypes = [
            ctypes.c_char_p,
            ctypes.c_char_p,
        ] + err_ptr
        lib.dggs_stream_py_zarr_open.restype = ctypes.c_void_p
        lib.dggs_stream_py_zarr_schema.argtypes = [ctypes.c_void_p] + err_ptr
        lib.dggs_stream_py_zarr_schema.restype = ctypes.c_void_p
        lib.dggs_stream_py_zarr_next.argtypes = [ctypes.c_void_p] + err_ptr
        lib.dggs_stream_py_zarr_next.restype = ctypes.c_void_p
        lib.dggs_stream_py_zarr_stats.argtypes = [ctypes.c_void_p] + err_ptr
        lib.dggs_stream_py_zarr_stats.restype = ctypes.c_void_p
        lib.dggs_stream_py_zarr_free.argtypes = [ctypes.c_void_p]
        lib.dggs_stream_py_zarr_free.restype = None
    if hasattr(lib, "dggs_stream_py_zarr_pyramid_open"):
        lib.dggs_stream_py_zarr_pyramid_open.argtypes = [
            ctypes.c_char_p,
            ctypes.c_char_p,
            ctypes.c_char_p,
        ] + err_ptr
        lib.dggs_stream_py_zarr_pyramid_open.restype = ctypes.c_void_p
        lib.dggs_stream_py_zarr_pyramid_advance.argtypes = [
            ctypes.c_void_p,
            ctypes.POINTER(ctypes.c_uint64),
            ctypes.POINTER(ctypes.c_uint64),
        ] + err_ptr
        lib.dggs_stream_py_zarr_pyramid_advance.restype = ctypes.c_int32
        lib.dggs_stream_py_zarr_pyramid_free.argtypes = [ctypes.c_void_p]
        lib.dggs_stream_py_zarr_pyramid_free.restype = None
    if hasattr(lib, "dggs_stream_py_stays"):
        f64p, u64p = ctypes.POINTER(ctypes.c_double), ctypes.POINTER(ctypes.c_uint64)
        lib.dggs_stream_py_stays.argtypes = [
            ctypes.c_size_t,
            f64p,
            f64p,
            ctypes.POINTER(ctypes.c_int64),
            f64p,
            ctypes.POINTER(ctypes.c_uint8),
            ctypes.c_double,
            ctypes.c_double,
            ctypes.c_double,
            ctypes.c_int32,
            u64p,
            u64p,
            u64p,
            u64p,
            u64p,
        ] + err_ptr
        lib.dggs_stream_py_stays.restype = ctypes.c_int64
    if hasattr(lib, "dggs_stream_py_tracks"):
        f64p = ctypes.POINTER(ctypes.c_double)
        lib.dggs_stream_py_tracks.argtypes = [
            ctypes.c_size_t,
            f64p,
            f64p,
            ctypes.POINTER(ctypes.c_int64),
            f64p,
            ctypes.c_int32,
            ctypes.POINTER(ctypes.c_uint8),
            ctypes.c_char_p,
            ctypes.c_uint8,
            ctypes.c_double,
            ctypes.c_double,
        ] + err_ptr
        lib.dggs_stream_py_tracks.restype = ctypes.c_void_p
    if hasattr(lib, "dggs_stream_py_stay_centers"):
        f64p, u64p = ctypes.POINTER(ctypes.c_double), ctypes.POINTER(ctypes.c_uint64)
        lib.dggs_stream_py_stay_centers.argtypes = [
            ctypes.c_size_t,
            f64p,
            f64p,
            ctypes.c_size_t,
            u64p,
            u64p,
            f64p,
            f64p,
        ] + err_ptr
        lib.dggs_stream_py_stay_centers.restype = ctypes.c_int64
    if hasattr(lib, "dggs_stream_py_points_spill_stats"):
        lib.dggs_stream_py_points_spill_stats.argtypes = [
            ctypes.c_void_p,
            ctypes.POINTER(ctypes.c_uint64),
            ctypes.POINTER(ctypes.c_uint64),
        ]
        lib.dggs_stream_py_points_spill_stats.restype = None
    if hasattr(lib, "dggs_stream_py_points_window_stats"):
        lib.dggs_stream_py_points_window_stats.argtypes = [
            ctypes.c_void_p,
            ctypes.POINTER(ctypes.c_uint64),
            ctypes.POINTER(ctypes.c_uint64),
        ]
        lib.dggs_stream_py_points_window_stats.restype = None
    if hasattr(lib, "dggs_stream_py_point_shares"):
        lib.dggs_stream_py_point_shares.argtypes = [ctypes.c_void_p, ctypes.c_char_p] + err_ptr
        lib.dggs_stream_py_point_shares.restype = ctypes.c_void_p
    if hasattr(lib, "dggs_stream_py_geometries_open"):
        u64p = ctypes.POINTER(ctypes.c_uint64)
        lib.dggs_stream_py_geometries_open.argtypes = [
            ctypes.c_void_p,
            ctypes.c_char_p,
            ctypes.c_void_p,
        ] + err_ptr
        lib.dggs_stream_py_geometries_open.restype = ctypes.c_void_p
        lib.dggs_stream_py_geometries_schema.argtypes = [ctypes.c_void_p] + err_ptr
        lib.dggs_stream_py_geometries_schema.restype = ctypes.c_void_p
        lib.dggs_stream_py_geometries_next.argtypes = [ctypes.c_void_p] + err_ptr
        lib.dggs_stream_py_geometries_next.restype = ctypes.c_void_p
        lib.dggs_stream_py_geometries_stats.argtypes = [
            ctypes.c_void_p,
            u64p,
            u64p,
            u64p,
            u64p,
            u64p,
            u64p,
        ]
        lib.dggs_stream_py_geometries_stats.restype = None
        lib.dggs_stream_py_geometries_free.argtypes = [ctypes.c_void_p]
        lib.dggs_stream_py_geometries_free.restype = None
    if hasattr(lib, "dggs_stream_py_geometry_shares"):
        lib.dggs_stream_py_geometry_shares.argtypes = [ctypes.c_void_p, ctypes.c_char_p] + err_ptr
        lib.dggs_stream_py_geometry_shares.restype = ctypes.c_void_p
    if hasattr(lib, "dggs_stream_py_wkb_bboxes"):
        lib.dggs_stream_py_wkb_bboxes.argtypes = [ctypes.c_void_p] + err_ptr
        lib.dggs_stream_py_wkb_bboxes.restype = ctypes.c_void_p
    if hasattr(lib, "dggs_stream_py_rollup_k_anonymous"):
        lib.dggs_stream_py_rollup_k_anonymous.argtypes = [
            ctypes.c_void_p,
            ctypes.c_char_p,
            ctypes.POINTER(ctypes.c_void_p),
        ] + err_ptr
        lib.dggs_stream_py_rollup_k_anonymous.restype = ctypes.c_void_p
    if hasattr(lib, "dggs_stream_py_profile_scan_v2"):
        lib.dggs_stream_py_profile_scan_v2.argtypes = [
            ctypes.c_char_p,
            ctypes.c_char_p,
            ctypes.c_int,
            ctypes.c_char_p,
            ctypes.c_char_p,
            ctypes.c_int,
            ctypes.c_double,
            ctypes.c_char_p,
            ctypes.c_char_p,
            ctypes.c_int64,
            ctypes.c_char_p,
        ] + err_ptr
        lib.dggs_stream_py_profile_scan_v2.restype = ctypes.c_void_p
    if hasattr(lib, "dggs_stream_py_resolve_transfer_v2"):
        lib.dggs_stream_py_resolve_transfer_v2.argtypes = (
            scan_args + [ctypes.c_int, ctypes.c_char_p] + err_ptr
        )
        lib.dggs_stream_py_resolve_transfer_v2.restype = ctypes.c_void_p

    if hasattr(lib, "dggs_stream_py_parquet_to_pmtiles"):
        lib.dggs_stream_py_parquet_to_pmtiles.argtypes = [
            ctypes.c_char_p,
            ctypes.c_char_p,
            ctypes.c_char_p,
        ] + err_ptr
        lib.dggs_stream_py_parquet_to_pmtiles.restype = ctypes.c_int64

    if hasattr(lib, "dggs_stream_py_parquet_to_pmtiles_v2"):
        lib.dggs_stream_py_parquet_to_pmtiles_v2.argtypes = [
            ctypes.c_char_p,
            ctypes.c_char_p,
            ctypes.c_char_p,
            ctypes.c_char_p,
        ] + err_ptr
        lib.dggs_stream_py_parquet_to_pmtiles_v2.restype = ctypes.c_int64

    # Grid-neutral scalar C-ABI (absent from older builds); `grid` is a grid code.
    if hasattr(lib, "dggs_stream_py_grid_code"):
        u64, i64, cint = ctypes.c_uint64, ctypes.c_int64, ctypes.c_int
        lib.dggs_stream_py_grid_code.argtypes = [ctypes.c_char_p]
        lib.dggs_stream_py_grid_code.restype = cint
        lib.dggs_stream_py_grid_max_resolution.argtypes = [cint]
        lib.dggs_stream_py_grid_max_resolution.restype = cint
        lib.dggs_stream_py_grid_lonlat_to_cell.argtypes = [
            cint,
            ctypes.c_double,
            ctypes.c_double,
            i64,
        ]
        lib.dggs_stream_py_grid_lonlat_to_cell.restype = u64
        lib.dggs_stream_py_grid_is_valid.argtypes = [cint, u64]
        lib.dggs_stream_py_grid_is_valid.restype = cint
        lib.dggs_stream_py_grid_to_lat.argtypes = [cint, u64]
        lib.dggs_stream_py_grid_to_lat.restype = ctypes.c_double
        lib.dggs_stream_py_grid_to_lng.argtypes = [cint, u64]
        lib.dggs_stream_py_grid_to_lng.restype = ctypes.c_double
        lib.dggs_stream_py_grid_get_resolution.argtypes = [cint, u64]
        lib.dggs_stream_py_grid_get_resolution.restype = i64
        lib.dggs_stream_py_grid_cell_to_parent.argtypes = [cint, u64, i64]
        lib.dggs_stream_py_grid_cell_to_parent.restype = u64
        lib.dggs_stream_py_grid_to_wkb.argtypes = [
            cint,
            u64,
            ctypes.POINTER(ctypes.c_uint8),
            ctypes.c_size_t,
        ]
        lib.dggs_stream_py_grid_to_wkb.restype = ctypes.c_size_t
        lib.dggs_stream_py_grid_polygon_to_cells.argtypes = [
            cint,
            ctypes.c_char_p,
            ctypes.c_size_t,
            i64,
            ctypes.c_char_p,
            ctypes.POINTER(ctypes.POINTER(u64)),
            ctypes.POINTER(ctypes.c_size_t),
        ]
        lib.dggs_stream_py_grid_polygon_to_cells.restype = ctypes.c_int
    if hasattr(lib, "dggs_stream_py_scan_option_catalogue"):
        lib.dggs_stream_py_scan_option_catalogue.argtypes = []
        lib.dggs_stream_py_scan_option_catalogue.restype = ctypes.c_void_p
    if hasattr(lib, "dggs_stream_py_resolve_kind"):
        lib.dggs_stream_py_resolve_kind.argtypes = [
            ctypes.c_char_p,
            ctypes.c_char_p,
            ctypes.c_int,
            ctypes.c_char_p,
        ] + err_ptr
        lib.dggs_stream_py_resolve_kind.restype = ctypes.c_int
    if hasattr(lib, "dggs_stream_py_auto_resolution"):
        lib.dggs_stream_py_auto_resolution.argtypes = [
            ctypes.c_char_p,
            ctypes.c_int,
            ctypes.c_int,
            ctypes.c_char_p,
        ] + err_ptr
        lib.dggs_stream_py_auto_resolution.restype = ctypes.c_int

    # Scalar C-ABI
    lib.dggs_stream_py_h3_to_string.argtypes = [ctypes.c_uint64]
    lib.dggs_stream_py_h3_to_string.restype = ctypes.c_void_p

    lib.dggs_stream_py_string_to_h3.argtypes = [ctypes.c_char_p]
    lib.dggs_stream_py_string_to_h3.restype = ctypes.c_uint64

    lib.dggs_stream_py_h3_to_lat.argtypes = [ctypes.c_uint64]
    lib.dggs_stream_py_h3_to_lat.restype = ctypes.c_double

    lib.dggs_stream_py_h3_to_lng.argtypes = [ctypes.c_uint64]
    lib.dggs_stream_py_h3_to_lng.restype = ctypes.c_double

    lib.dggs_stream_py_h3_get_resolution.argtypes = [ctypes.c_uint64]
    lib.dggs_stream_py_h3_get_resolution.restype = ctypes.c_int64

    lib.dggs_stream_py_h3_is_valid_u64.argtypes = [ctypes.c_uint64]
    lib.dggs_stream_py_h3_is_valid_u64.restype = ctypes.c_int

    lib.dggs_stream_py_h3_is_valid_str.argtypes = [ctypes.c_char_p]
    lib.dggs_stream_py_h3_is_valid_str.restype = ctypes.c_int

    lib.dggs_stream_py_h3_cell_to_parent_u64.argtypes = [ctypes.c_uint64, ctypes.c_int64]
    lib.dggs_stream_py_h3_cell_to_parent_u64.restype = ctypes.c_uint64

    lib.dggs_stream_py_h3_cell_to_parent_str.argtypes = [ctypes.c_char_p, ctypes.c_int64]
    lib.dggs_stream_py_h3_cell_to_parent_str.restype = ctypes.c_void_p

    lib.dggs_stream_py_h3_to_wkb.argtypes = [
        ctypes.c_uint64,
        ctypes.POINTER(ctypes.c_uint8),
        ctypes.c_size_t,
    ]
    lib.dggs_stream_py_h3_to_wkb.restype = ctypes.c_size_t

    lib.dggs_stream_py_wkb_buf_len.argtypes = []
    lib.dggs_stream_py_wkb_buf_len.restype = ctypes.c_size_t

    lib.dggs_stream_py_h3_polygon_to_cells.argtypes = [
        ctypes.c_char_p,
        ctypes.c_size_t,
        ctypes.c_int64,
        ctypes.c_char_p,
        ctypes.POINTER(ctypes.POINTER(ctypes.c_uint64)),
        ctypes.POINTER(ctypes.c_size_t),
    ]
    lib.dggs_stream_py_h3_polygon_to_cells.restype = ctypes.c_int

    lib.dggs_stream_py_free_cells.argtypes = [ctypes.POINTER(ctypes.c_uint64), ctypes.c_size_t]
    lib.dggs_stream_py_free_cells.restype = None

    # Exporters. The `_with_stats` variants (newer libraries) also report the
    # transform-failure count; the original symbols keep their signatures.
    parquet_args = [
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_int,
    ]
    pmtiles_args = [
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
    ]
    err_arg = [ctypes.POINTER(ctypes.c_void_p)]
    stats_args = [ctypes.POINTER(ctypes.c_uint64)] + err_arg
    for name, args in (
        ("dggs_stream_py_export_parquet", parquet_args),
        ("dggs_stream_py_export_pmtiles", pmtiles_args),
    ):
        fn = getattr(lib, name)
        fn.argtypes = args + err_arg
        fn.restype = ctypes.c_int64
        if hasattr(lib, name + "_with_stats"):
            fn = getattr(lib, name + "_with_stats")
            fn.argtypes = args + stats_args
            fn.restype = ctypes.c_int64
        if hasattr(lib, name + "_v2"):
            # `_v2` adds an options JSON object before the stats pointer.
            fn = getattr(lib, name + "_v2")
            fn.argtypes = args + [ctypes.c_char_p] + stats_args
            fn.restype = ctypes.c_int64

    # Capsule destructors implemented in the library (absent from older builds). It never
    # links libpython, so hand it the two CPython functions it needs to reach a payload.
    if hasattr(lib, "dggs_stream_py_set_capsule_api"):
        lib.dggs_stream_py_set_capsule_api.argtypes = [ctypes.c_void_p, ctypes.c_void_p]
        lib.dggs_stream_py_set_capsule_api.restype = None
        lib.dggs_stream_py_set_capsule_api(
            ctypes.cast(ctypes.pythonapi.PyCapsule_GetName, ctypes.c_void_p),
            ctypes.cast(ctypes.pythonapi.PyCapsule_GetPointer, ctypes.c_void_p),
        )
        for kind in ("stream", "schema"):
            _NATIVE_CAPSULE_DESTRUCTORS[kind] = _PYCAPSULE_DESTRUCTOR(
                (f"dggs_stream_py_{kind}_capsule_destructor", lib)
            )

    _LIB = lib
    return lib


# -----------------------------------------------------------------------------
# PyCapsule Destructors for Arrow C Data / Stream Interface
# -----------------------------------------------------------------------------

_PYCAPSULE_DESTRUCTOR = ctypes.CFUNCTYPE(None, ctypes.c_void_p)

# Private callable wrappers so we never overwrite `argtypes` / `restype` on the
# process-wide `ctypes.pythonapi` singleton.
_pycapsule_new = ctypes.PYFUNCTYPE(
    ctypes.py_object,
    ctypes.c_void_p,
    ctypes.c_char_p,
    _PYCAPSULE_DESTRUCTOR,
)(("PyCapsule_New", ctypes.pythonapi))

# PYFUNCTYPE, not CFUNCTYPE: these are CPython API calls, so they must keep the GIL
# (as `ctypes.pythonapi`'s own functions do) rather than release it around the call.
_pycapsule_get_name = ctypes.PYFUNCTYPE(ctypes.c_void_p, ctypes.c_void_p)(
    ("PyCapsule_GetName", ctypes.pythonapi)
)

_pycapsule_get_pointer = ctypes.PYFUNCTYPE(ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p)(
    ("PyCapsule_GetPointer", ctypes.pythonapi)
)


def _new_capsule(ptr: int, name: bytes, kind: str) -> Any:
    return _pycapsule_new(ptr, name, _capsule_destructor(kind))


# `PyCapsule_GetPointer` taking the capsule as a Python object (the prototype above takes
# raw pointers, as the destructors receive them).
_capsule_object_pointer = ctypes.PYFUNCTYPE(ctypes.c_void_p, ctypes.py_object, ctypes.c_char_p)(
    ("PyCapsule_GetPointer", ctypes.pythonapi)
)


def _capsule_pointer(capsule_ptr: int) -> Optional[int]:
    # Consumers may rename a capsule once they take ownership (e.g. to
    # `used_arrow_array_stream`), so look it up by whatever name it has now.
    # The outer struct is still ours to free; a consumed payload has its
    # `release` set to NULL, which the native free skips.
    name = _pycapsule_get_name(capsule_ptr)
    return _pycapsule_get_pointer(capsule_ptr, name)


@_PYCAPSULE_DESTRUCTOR
def _schema_capsule_destructor(capsule_ptr: int) -> None:
    if capsule_ptr and _LIB is not None:
        ptr = _capsule_pointer(capsule_ptr)
        if ptr:
            _LIB.dggs_stream_py_free_arrow_schema(ptr)


@_PYCAPSULE_DESTRUCTOR
def _stream_capsule_destructor(capsule_ptr: int) -> None:
    if capsule_ptr and _LIB is not None:
        ptr = _capsule_pointer(capsule_ptr)
        if ptr:
            _LIB.dggs_stream_py_free_arrow_stream(ptr)


# Destructors exported by the native library, by capsule kind; filled in by `_get_lib`.
_NATIVE_CAPSULE_DESTRUCTORS: Dict[str, Any] = {}


def _capsule_destructor(kind: str) -> Any:
    """Destructor for a `"stream"` or `"schema"` capsule.

    A capsule can be destroyed while an exception is propagating: PyArrow raises the
    stream's own error and then drops the capsule. A destructor written in Python cannot
    run in that state without clearing the pending exception, which turns the scan's
    error into `SystemError: ... returned NULL without setting an exception` and leaks
    the stream. The native destructor does not touch the error state, so it is used
    whenever the loaded library has one.
    """
    native = _NATIVE_CAPSULE_DESTRUCTORS.get(kind)
    if native is not None:
        return native
    return _stream_capsule_destructor if kind == "stream" else _schema_capsule_destructor


def _raise_if_err(err_ptr: ctypes.c_void_p) -> None:
    if err_ptr.value:
        lib = _get_lib()
        msg = ctypes.string_at(err_ptr.value).decode("utf-8", errors="replace")
        lib.dggs_stream_py_free_string(err_ptr.value)
        raise RuntimeError(msg)

def _warn_transform_failures(failures: int, stacklevel: int = 4) -> None:
    """Warn when valid samples were dropped by failed coordinate transforms."""
    if failures:
        warnings.warn(
            f"dggs_stream: {failures} valid sample(s) were dropped because their coordinate "
            "transform failed or fell outside the valid latitude/longitude range; check crs "
            "(strict_transforms=True raises instead)",
            RuntimeWarning,
            stacklevel=stacklevel,
        )
