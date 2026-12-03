"""Direct raster and Parquet export entry points."""

from __future__ import annotations

import ctypes
from pathlib import Path
from typing import Any, Mapping, Optional, Sequence, Tuple, Union

from ._native import _get_lib, _raise_if_err, _warn_transform_failures
from ._options import (
    _encode_resolutions,
    _encode_scan_options,
    _normalize_grid,
    _resolve_kind,
)


def _run_export(
    name: str,
    args: Tuple[Any, ...],
    grid: Optional[str] = None,
    output: Optional[Mapping[str, Any]] = None,
) -> int:
    """Call a native exporter, preferring its newest variant available. A grid other than
    H3 and the output options (`nodata_policy`, `emit_nodata_value`, `decimals`) need the
    `_v2` variant, which takes them in an options JSON object."""
    lib = _get_lib()
    err = ctypes.c_void_p(0)
    grid = _normalize_grid(grid)
    options = _encode_scan_options({"grid": grid, **(output or {})})
    if hasattr(lib, name + "_v2"):
        failures = ctypes.c_uint64(0)
        count = getattr(lib, name + "_v2")(
            *args, options, ctypes.byref(failures), ctypes.byref(err)
        )
        _raise_if_err(err)
        _warn_transform_failures(failures.value)
    elif options is not None:
        raise RuntimeError(
            "grid, nodata_policy, emit_nodata_value and decimals require a newer dggs_stream "
            "native library"
        )
    elif hasattr(lib, name + "_with_stats"):
        failures = ctypes.c_uint64(0)
        count = getattr(lib, name + "_with_stats")(
            *args, ctypes.byref(failures), ctypes.byref(err)
        )
        _raise_if_err(err)
        _warn_transform_failures(failures.value)
    else:
        count = getattr(lib, name)(*args, ctypes.byref(err))
        _raise_if_err(err)
    return int(count)


def raster_to_parquet(
    input_path: Union[str, Path],
    output_path: Union[str, Path],
    resolutions: Union[int, str, Sequence[int]] = 8,
    *,
    kind: Optional[str] = None,
    categorical: Optional[bool] = None,
    crs: Optional[str] = None,
    geoparquet: bool = True,
    bands: Optional[Sequence[int]] = None,
    grid: Optional[str] = None,
    nodata_policy: Optional[str] = None,
    emit_nodata_value: Optional[float] = None,
    decimals: Optional[int] = None,
    transfer: Optional[str] = None,
    interpolation: Optional[str] = None,
    overlay_weighted: Optional[bool] = None,
    mass_preserve: Optional[bool] = None,
    valid_coverage_threshold: Optional[float] = None,
) -> int:
    """Aggregate a raster onto `grid` (H3 by default) and write the cells to a Parquet
    file (GeoParquet by default). Returns the number of cells written.

    `nodata_policy`, `emit_nodata_value`, `decimals` and the `transfer` options are as
    in `scan_raster`. With `bands`, the output uses the scan schema, including nullable
    band-prefixed statistics and the binary `wkb` column. For single-band exports the
    file's statistics columns are required, so under `nodata_policy="emit"` a
    statistic without a value is NaN, and a categorical export needs an integer
    `emit_nodata_value`. `kind` is as in `scan_raster` (`categorical=True` is the older
    spelling of `kind="categorical"`)."""
    categorical = _resolve_kind(kind, categorical, path=input_path, band=None, set_options=())
    output = dict(
        bands=bands,
        nodata_policy=nodata_policy,
        emit_nodata_value=emit_nodata_value,
        decimals=decimals,
        transfer=transfer,
        interpolation=interpolation,
        overlay_weighted=overlay_weighted,
        mass_preserve=mass_preserve,
        valid_coverage_threshold=valid_coverage_threshold,
    )
    args = (
        str(input_path).encode("utf-8"),
        str(output_path).encode("utf-8"),
        _encode_resolutions(resolutions),
        1 if categorical else 0,
        crs.encode("utf-8") if crs else None,
        1 if geoparquet else 0,
    )
    return _run_export("dggs_stream_py_export_parquet", args, grid, output)


def raster_to_pmtiles(
    input_path: Union[str, Path],
    output_path: Union[str, Path],
    resolutions: Union[int, str, Sequence[int]] = 8,
    *,
    kind: Optional[str] = None,
    categorical: Optional[bool] = None,
    crs: Optional[str] = None,
    grid: Optional[str] = None,
    nodata_policy: Optional[str] = None,
    emit_nodata_value: Optional[float] = None,
    decimals: Optional[int] = None,
    transfer: Optional[str] = None,
    interpolation: Optional[str] = None,
    overlay_weighted: Optional[bool] = None,
    mass_preserve: Optional[bool] = None,
    valid_coverage_threshold: Optional[float] = None,
) -> int:
    """Aggregate a raster onto `grid` (H3 by default) and write the cells to a PMTiles v3
    vector archive. Returns the cells written. `kind`, `nodata_policy`,
    `emit_nodata_value` and `decimals` are as in `scan_raster`."""
    categorical = _resolve_kind(kind, categorical, path=input_path, band=None, set_options=())
    output = dict(
        nodata_policy=nodata_policy,
        emit_nodata_value=emit_nodata_value,
        decimals=decimals,
        transfer=transfer,
        interpolation=interpolation,
        overlay_weighted=overlay_weighted,
        mass_preserve=mass_preserve,
        valid_coverage_threshold=valid_coverage_threshold,
    )
    args = (
        str(input_path).encode("utf-8"),
        str(output_path).encode("utf-8"),
        _encode_resolutions(resolutions),
        1 if categorical else 0,
        crs.encode("utf-8") if crs else None,
    )
    return _run_export("dggs_stream_py_export_pmtiles", args, grid, output)


def parquet_to_pmtiles(
    parquet_path: Union[str, Path],
    output_path: Union[str, Path],
    *,
    cell_column: Optional[str] = None,
    grid: Optional[str] = None,
    h3_column: Optional[str] = None,
) -> int:
    """
    Transcode a cell-indexed Parquet file into a PMTiles v3 vector archive, one cell
    feature per row with the other columns as properties (DuckDB's `h3_parquet_to_pmtiles`).

    `cell_column` names the cell column (integer or hex string, matched
    case-insensitively); by default the first of `{h3,a5,s2,healpix}_{index,hex}`, a bare
    grid name, `cell` or `hex` is used. The grid is the one the column is named for;
    ambiguous names are rejected unless `grid` is passed. `h3_column` is
    the earlier name of `cell_column`. Returns the number of cell features written.
    """
    if h3_column is not None:
        if cell_column is not None and cell_column != h3_column:
            raise ValueError("pass cell_column or h3_column, not both")
        cell_column = h3_column
    lib = _get_lib()
    if not hasattr(lib, "dggs_stream_py_parquet_to_pmtiles"):
        raise RuntimeError("parquet_to_pmtiles requires a newer dggs_stream native library")
    err = ctypes.c_void_p(0)
    column = cell_column.encode("utf-8") if cell_column else None
    paths = (str(parquet_path).encode("utf-8"), str(output_path).encode("utf-8"))
    if hasattr(lib, "dggs_stream_py_parquet_to_pmtiles_v2"):
        grid_arg = None if grid is None else _normalize_grid(grid).encode("utf-8")
        count = lib.dggs_stream_py_parquet_to_pmtiles_v2(
            *paths, column, grid_arg, ctypes.byref(err)
        )
    elif grid is not None and _normalize_grid(grid) != "h3":
        raise RuntimeError(f"grid={grid!r} requires a newer dggs_stream native library")
    else:
        count = lib.dggs_stream_py_parquet_to_pmtiles(*paths, column, ctypes.byref(err))
    _raise_if_err(err)
    return int(count)
