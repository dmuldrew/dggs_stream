//! DuckDB C-FFI table function and scalar function registrations.
//!
//! This module implements the DuckDB C-FFI table function and scalar function
//! registrations. Each table function follows DuckDB's execution lifecycle:
//!
//! ```text
//! bind (parameter parsing) -> init (state setup) -> function (row emission) -> cleanup
//! ```
//!
//! The [`bind_utils`] submodule centralizes shared bind state management, parameter
//! parsing, chunk writing, and lifecycle management across all table functions.
//!
//! # Submodules
//!
//! - [`table_function`]: Continuous raster aggregation table function (`h3_raster_continuous_aggregate`, alias `h3_raster_continuous`).
//! - [`categorical_table_function`]: Categorical raster aggregation table function (`h3_raster_categorical_aggregate`).
//! - [`raster_to_cells`]: `raster_to_cells(path, grid := ..., kind := ...)`, the generic continuous or categorical scan.
//! - [`pmtiles_table_function`]: Direct streaming export of H3 aggregations to PMTiles archives (`h3_raster_to_pmtiles`).
//! - [`parquet_table_function`]: Direct streaming export of H3 aggregations to Parquet files (`h3_raster_to_parquet`).
//! - [`scalar`]: Helper scalar functions (such as `h3_to_string`).
//! - [`bind_utils`]: Shared bind infrastructure, parameter parsing, chunk writing, and lifecycle management.
//! - [`fast_hex`]: Fast hexadecimal formatting and parsing for 64-bit H3 cell indices.
//! - [`wkb`]: Well-Known Binary (WKB) geometry serialization for H3 cells.

/// Shared bind state management, parameter parsing, chunk writing, and lifecycle management.
pub mod bind_utils;
/// Categorical raster aggregation table function (`h3_raster_categorical_aggregate`).
pub mod categorical_table_function;
/// DuckDB session configuration options (`SET dggs_stream_*`) and the DuckDB
/// file-system raster source factory.
pub mod config;
/// `COPY ... TO (FORMAT pmtiles)` streaming PMTiles export (v1.5.6 build).
#[cfg(feature = "duckdb-api-v1_5_6")]
pub mod copy_function;
/// Combining cell statistics over a point's shares (`cell_mean`, ...).
pub mod enrich_functions;
/// Fast zero-allocation hexadecimal formatting and parsing for 64-bit H3 cell indices (re-exported from crate::encoding).
pub use crate::encoding::fast_hex;
/// Registers the `pmtiles` COPY format function (v1.5.6 build).
#[cfg(feature = "duckdb-api-v1_5_6")]
pub use copy_function::register_copy_functions;
/// Grid-generic scalar functions (`cell_to_lat(cell, grid)` and friends).
pub mod generic_scalar;
/// Direct streaming export of H3 aggregations to Parquet files (`h3_raster_to_parquet`).
pub mod parquet_table_function;
/// Partitioned scans: `h3_raster_plan_partitions`, the `partition` scan parameter and the
/// `h3_merge_partials` aggregates.
pub mod partition_functions;
/// Direct streaming export of H3 aggregations to PMTiles archives (`h3_raster_to_pmtiles`).
pub mod pmtiles_table_function;
/// Point functions: `point_shares` and the point aggregates (`point_stats`, ...).
pub mod point_functions;
/// Shared bind/init/scan driver for the raster aggregation table functions.
pub(crate) mod raster_table;
/// `raster_to_cells`: the grid- and kind-generic raster aggregation table function.
pub mod raster_to_cells;
/// Aggregates with a Rust state per group.
pub(crate) mod row_aggregate;
/// Helper scalar functions such as `h3_to_string` and coordinate extractors.
pub mod scalar;
/// Continuous raster aggregation table function (`h3_raster_continuous_aggregate`, alias `h3_raster_continuous`).
pub mod table_function;
/// Track functions: `track_cells` and `stay_points`.
pub mod track_functions;
/// Well-Known Binary (WKB) geometry serialization for H3 cells (re-exported from crate::encoding).
pub use crate::encoding::wkb;

/// Well-Known Binary (WKB) geometry encoding utilities for H3 cells.
pub use crate::encoding::{cell_to_wkb, h3_index_to_wkb, WkbBuf, WKB_BUF_LEN};
/// Fast hexadecimal encoding and decoding utilities for H3 cell index `u64` values.
pub use crate::encoding::{fast_hex_u64, parse_hex_u64};
/// Shared parameter parsing, bind state, chunk writing, and lifecycle utilities.
pub use bind_utils::{
    add_named_parameter, add_positional_parameter, delete_boxed, estimate_raster_cardinality,
    extract_projected_columns, register_common_raster_named_parameters, BindHelper, ChunkWriter,
    CommonRasterBindParams, CommonRasterParams, TableFunctionLocalData,
};
/// Registers the `h3_raster_categorical_aggregate` DuckDB table function for categorical raster aggregation.
pub use categorical_table_function::register_categorical_table_function;
/// Registers the aggregates that combine cell statistics over a point's shares.
pub use enrich_functions::register_enrich_functions;
/// Registers the `h3_raster_to_parquet` DuckDB table function for direct Parquet export.
pub use parquet_table_function::register_parquet_table_function;
/// Registers `h3_raster_plan_partitions` and the partial-state merge aggregates.
pub use partition_functions::{register_merge_functions, register_plan_partitions_function};
/// Registers the `h3_raster_to_pmtiles` DuckDB table function for direct PMTiles export.
pub use pmtiles_table_function::register_pmtiles_table_function;
/// Registers `point_shares` and the point aggregates.
pub use point_functions::register_point_functions;
/// Registers helper scalar functions (e.g. `h3_to_string`) with DuckDB.
pub use scalar::register_scalar_functions;
/// Registers the `dggs_stream` DuckDB table function for continuous raster aggregation.
pub use table_function::register_table_function;
/// Registers `track_cells` and `stay_points`.
pub use track_functions::register_track_functions;
