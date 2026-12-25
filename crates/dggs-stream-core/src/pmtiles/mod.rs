//! PMTiles v3 Vector Hexagon Tile Generation Module
//!
//! Provides zero-intermediate-file streaming aggregation of GeoTIFF rasters
//! into Mapbox Vector Tile (MVT) format and single-file PMTiles v3 archives.

pub(crate) const CELL_LAYER_ID: &str = "dggs_cells";
/// Metadata key describing the area columns of ground-area scans (see
/// [`ground_area_metadata`](crate::columnar::ground_area::ground_area_metadata)).
pub(crate) const GROUND_AREA: &str = "ground_area";
pub(crate) const CELLS_OVER_TILE_CAP: &str = "cells_over_tile_cap";
/// Metadata key of the raster tilers' data extent, `[min_lon, min_lat, max_lon,
/// max_lat]` over the requested-resolution cells (`min_lon > max_lon` across the
/// antimeridian). The header bounds also cover the low zooms' coarse parent cells.
pub(crate) const DATA_BOUNDS: &str = "data_bounds";

pub(crate) mod export_tiles;
pub mod external_export;
pub mod features;
mod ground_area;
pub mod mvt;
mod overview;
mod sorted_tiles;
mod spill_state;
pub use crate::transcode::parquet_tiler;
pub mod pyramid;
pub mod tiler;
pub mod writer;

pub use crate::transcode::{process_parquet_to_pmtiles, RowGroupExtent};
pub use external_export::{ExternalFeatureExport, DEFAULT_EXPORT_MEMORY_BUDGET};
pub use features::{
    build_default_h3_pmtiles_fields, build_pmtiles_metadata, CellFeature, PmtilesExportSummary,
    ResolutionAccumulatorStats, TileEvictionEntry, TilePyramidAccumulator,
};
pub use ground_area::write_ground_area_pmtiles;
pub use mvt::{FeatureProperties, MercatorPoint, MvtFeature, MvtLayer, MvtValue};
pub use pyramid::{
    cell_boundary_mercator, cell_boundary_mercator_for, cell_tile_range, cell_tile_range_mercator,
    grid_res_for_zoom, grid_res_to_zoom, h3_res_for_zoom, h3_res_to_zoom, lon_lat_to_tile_xy,
    max_cell_radius_deg, max_h3_cell_radius_deg, mercator_to_tile_xy, tile_xy_to_bbox,
    zoom_to_h3_res, zooms_for_grid_res, zooms_for_h3_res,
};
pub use tiler::PmtilesTiler;
pub use writer::{zxy_to_tile_id, PmtilesWriter, TilePayload};
