//! # `dggs-stream-cli`
//!
//! Command-line pipeline utilities for [`dggs_stream_core`], supporting:
//! - Binary Columnar IPC (`DGGSIPC1`) streaming to `stdout` or file
//! - Newline-delimited JSON (`JSONEachRow` / NDJSON) streaming to `stdout` for ClickHouse
//!   executable table functions and shell pipelines
//! - Native Parquet / GeoParquet and PMTiles v3 exports
//! - Points to cells, tracks to cell visits and stays, and points tagged with cell
//!   statistics ([`points`], [`tracks`], [`enrich`])
//! - Transcoding any cell-indexed Parquet file to PMTiles v3 ([`transcode_parquet_to_pmtiles`])
//! - Partitioned scans for shell fan-outs: [`plan_raster_partitions`], a partition per
//!   [`CliStreamOptions::partition`] scan, and [`merge_partition_files`]

mod args;
mod arrow_input;
pub mod copc;
pub mod enrich;
mod export;
mod ground_area;
mod input;
#[cfg(feature = "kafka")]
pub mod kafka;
mod merge;
mod partition;
pub mod points;
pub mod polyfill;
mod stream;
pub mod swath;
pub mod tracks;
pub mod zarr;

use std::sync::Arc;

use dggs_stream_core::run_profile::RunProfile;

pub use args::{
    parse_merge_args, parse_parquet_args, parse_parquet_to_pmtiles_args, parse_plan_args,
    parse_stream_args, CliPlanArgs, CliTranscodeArgs,
};
pub use export::{
    export_raster_to_parquet, export_raster_to_parquet_with_config,
    export_raster_to_parquet_with_grid, export_raster_to_parquet_with_options,
    export_raster_to_parquet_with_policy, export_raster_to_parquet_with_transfer,
    export_raster_to_pmtiles, export_raster_to_pmtiles_with_config,
    export_raster_to_pmtiles_with_grid, export_raster_to_pmtiles_with_options,
    export_raster_to_pmtiles_with_policy, export_raster_to_pmtiles_with_transfer,
    transcode_parquet_to_pmtiles, transcode_parquet_to_pmtiles_for, RasterExportOptions,
};
pub use ground_area::export_ground_area_pmtiles;
pub use merge::{merge_partition_files, CliMergeOptions};
pub use partition::{plan_raster_partitions, read_partition_spec, write_plan};
pub use stream::{export_parquet, stream_raster_to_writer, CliStreamOptions, StreamOutputFormat};

/// Print the runtime profile of a finished scan on stderr (`--profile`).
pub(crate) fn print_profile(profile: &Option<Arc<RunProfile>>) {
    if let Some(profile) = profile {
        eprintln!("{}", profile.report());
    }
}

/// Report valid samples the coordinate transform could not place, on stderr
/// so streamed output stays clean.
pub fn warn_transform_failures(failures: u64) {
    if failures > 0 {
        eprintln!(
            "warning: {failures} valid sample(s) were dropped because their coordinate \
             transform failed or fell outside the valid latitude/longitude range; check the source CRS"
        );
    }
}

#[cfg(test)]
mod tests;
