"""
dggs_stream: High-performance Python, Polars, and Arrow PyCapsule bindings for GeoTIFF/COG aggregation on H3, A5, S2, and HEALPix grids.

Provides:
- `RasterArrowStream`: Zero-copy Arrow PyCapsule producer (`__arrow_c_stream__`, `__arrow_c_schema__`)
  compatible with `polars.from_arrow()`, `pyarrow.table()`, `duckdb`, `daft`, `lonboard`, and `pydeck`.
- `scan_raster()` / `read_raster()` (alias `raster_to_cells()`): Polars IO plugin (`register_io_source`) with column projection
  and row-limit pushdown.
- Scalar and vectorized H3 helpers (`h3_to_string`, `string_to_h3`, `h3_to_lat`, `h3_to_lng`,
  `h3_get_resolution`, `h3_is_valid`, `h3_to_wkb`, `h3_cell_to_parent`, `h3_polygon_to_cells`).
- Direct file exporters (`raster_to_parquet`, `raster_to_pmtiles`).
- `points_to_cells()`: aggregation of WGS84 point events (GPS fixes, geolocated
  requests) onto the same cells and columns as the raster scans; `point_shares()` gives
  each point's cells and fractions before aggregation, for engines with their own state.
- `geometries_to_cells()` / `geometry_shares()`: exact area- or length-weighted
  aggregation of WKB polygons and lines onto DGGS cells, with optional `dasymetric_weights`
  and north-to-south GeoParquet streaming (`sort_geometries`, `parquet_geometry_order`).
- `sort_points()` sorts point Parquet north to south (out of core), so
  `points_to_cells(..., order="north_to_south")` completes cells while it reads;
  `parquet_point_order()` reads a file's order from its metadata.
- `plan_point_partitions()`, `write_point_partition()` and `merge_point_partitions()` split
  a large point backfill between workers and write Parquet partitioned by parent cell.
- Enrichment: `enrich_points()` / `CellLookup` tag points with the statistics of their
  cells from a raster scan's output, weighting points with an accuracy radius over cells.
- `track_cells()`: the cells a track passes through between sparse fixes (AIS, low-rate
  GPS), with entry and exit times, for time in cell and transits per cell.
- `stay_points()`: where tracks stopped (fixes within a radius for a minimum time), with
  each stay's center and, optionally, its cell.
- `cell_fingerprints()`: who comes to a place when (hour-of-week histogram from
  `hour_of_week()`, dwell quantiles, origins, repeat rate), from cell aggregates alone.
- `rollup_k_anonymous()`: adaptive-resolution k-anonymity rollups (with mergeable
  `entity_state` partials across workers and windows).
- Partitioned scans for distributed engines such as Spark (`plan_partitions`,
  `RasterArrowStream(partition=...)`, `merge_partials`).
"""

from ._anonymize import ENTITY_STATE_COLUMN, rollup_k_anonymous
from ._arrow import RasterArrowStream
from ._copc import CopcCellsReader, copc_info, scan_copc
from ._enrich import CellLookup, enrich_points
from ._exports import parquet_to_pmtiles, raster_to_parquet, raster_to_pmtiles
from ._fingerprints import cell_fingerprints, hour_of_week
from ._geometries import (
    GeometryCellsReader,
    geometries_to_cells,
    geometry_shares,
    parquet_geometry_order,
    sort_geometries,
)
from ._grid import (
    auto_resolution,
    cell_is_valid,
    cell_resolution,
    cell_to_lat,
    cell_to_lng,
    cell_to_parent,
    cell_to_string,
    cell_to_wkb,
    lonlat_to_cell,
    polygon_to_cells,
    string_to_cell,
)
from ._h3 import (
    h3_cell_to_parent,
    h3_get_resolution,
    h3_is_valid,
    h3_polygon_to_cells,
    h3_to_lat,
    h3_to_lng,
    h3_to_string,
    h3_to_wkb,
    string_to_h3,
)
from ._options import GRIDS, KINDS
from ._partitions import PARTIAL_STATE_COLUMN, merge_partials, plan_partitions
from ._point_partitions import (
    merge_point_partitions,
    plan_point_partitions,
    write_point_partition,
)
from ._points import PointCellsReader, point_shares, points_to_cells
from ._scan import profile_raster, raster_to_cells, read_raster, scan_raster
from ._sorting import parquet_point_order, sort_points
from ._stays import stay_points
from ._swath import SwathCellsReader, swath_to_cells
from ._tracks import track_cells
from ._zarr import ZarrCellsReader, scan_zarr, write_zarr_pyramid, zarr_info

__all__ = [
    "ENTITY_STATE_COLUMN",
    "PARTIAL_STATE_COLUMN",
    "rollup_k_anonymous",
    "RasterArrowStream",
    "merge_partials",
    "parquet_to_pmtiles",
    "plan_partitions",
    "points_to_cells",
    "point_shares",
    "plan_point_partitions",
    "write_point_partition",
    "merge_point_partitions",
    "sort_points",
    "parquet_point_order",
    "enrich_points",
    "CellLookup",
    "hour_of_week",
    "cell_fingerprints",
    "track_cells",
    "stay_points",
    "swath_to_cells",
    "SwathCellsReader",
    "PointCellsReader",
    "CopcCellsReader",
    "copc_info",
    "scan_copc",
    "GeometryCellsReader",
    "geometries_to_cells",
    "geometry_shares",
    "sort_geometries",
    "parquet_geometry_order",
    "scan_raster",
    "read_raster",
    "raster_to_cells",
    "scan_zarr",
    "write_zarr_pyramid",
    "zarr_info",
    "ZarrCellsReader",
    "KINDS",
    "GRIDS",
    "auto_resolution",
    "profile_raster",
    "lonlat_to_cell",
    "cell_to_string",
    "string_to_cell",
    "cell_is_valid",
    "cell_to_lat",
    "cell_to_lng",
    "cell_resolution",
    "cell_to_parent",
    "cell_to_wkb",
    "polygon_to_cells",
    "h3_to_string",
    "string_to_h3",
    "h3_to_lat",
    "h3_to_lng",
    "h3_get_resolution",
    "h3_is_valid",
    "h3_to_wkb",
    "h3_cell_to_parent",
    "h3_polygon_to_cells",
    "raster_to_parquet",
    "raster_to_pmtiles",
]
