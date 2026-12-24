//! Direct raster export implementations and compatibility entry points.
//!
//! This module owns options-driven Parquet/GeoParquet and PMTiles export, the legacy
//! widening wrapper shims, parent-partitioned layout writing, and Parquet-to-PMTiles
//! transcoding.

use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::{
    MultiCategoricalHorizonStreamer, MultiResolutionConfig, MultiScanHorizonStreamer,
};
use dggs_stream_core::aggregator::output_policy::OutputPolicy;
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::parquet::{
    write_parent_records, CategoricalRowGroupBuffer, ContinuousRowGroupBuffer, ParquetExportConfig,
    ParquetWriter,
};
use dggs_stream_core::pmtiles::{PmtilesExportSummary, PmtilesTiler};
use dggs_stream_core::raster::mosaic::{
    check_vrt_bands, resolve_raster_sources_with, MosaicReader,
};
use dggs_stream_core::run_profile::RunProfile;
use dggs_stream_core::transfer::TransferMode;

use crate::{print_profile, warn_transform_failures};

/// Scan and aggregation-mode options shared by direct raster exporters.
///
/// This is the preferred input for new export calls. The widening positional
/// `export_raster_to_*` functions remain as compatibility shims and only translate
/// their arguments into this struct.
#[derive(Debug, Clone)]
pub struct RasterExportOptions {
    /// Fully resolved scan configuration, including grid, resolutions, transfer mode,
    /// output policy, raster overrides, workers, budgets, and optional profiling.
    pub scan: MultiResolutionConfig,
    /// Whether the scan aggregates categorical class fractions rather than continuous statistics.
    pub categorical: bool,
}

impl RasterExportOptions {
    pub fn new(scan: MultiResolutionConfig, categorical: bool) -> Self {
        Self { scan, categorical }
    }
}

#[allow(clippy::too_many_arguments)]
fn compatibility_export_options(
    grid: GridKind,
    resolutions: Vec<u8>,
    categorical: bool,
    source_crs: Option<String>,
    nodata: Option<f64>,
    bbox: Option<[f64; 4]>,
    apply_scale_offset: bool,
    policy: &OutputPolicy,
    transfer: TransferMode,
    profile: Option<Arc<RunProfile>>,
) -> RasterExportOptions {
    let mut scan = MultiResolutionConfig::new(resolutions).with_grid(grid);
    scan.custom_crs = source_crs;
    scan.custom_nodata = nodata;
    scan.apply_scale_offset = apply_scale_offset;
    scan.bbox = bbox;
    scan.transfer = transfer;
    scan.profile = profile;
    scan.apply_output_policy(*policy);
    RasterExportOptions::new(scan, categorical)
}

/// Export a raster directly to a Parquet / GeoParquet file.
///
/// Compatibility wrapper; new code should use [`export_raster_to_parquet_with_options`].
#[allow(clippy::too_many_arguments)]
pub fn export_raster_to_parquet(
    input_path: &str,
    output_path: &Path,
    resolutions: Vec<u8>,
    categorical: bool,
    source_crs: Option<String>,
    nodata: Option<f64>,
    bbox: Option<[f64; 4]>,
    geoparquet: bool,
    apply_scale_offset: bool,
) -> Result<usize> {
    export_raster_to_parquet_with_options(
        input_path,
        output_path,
        geoparquet,
        compatibility_export_options(
            GridKind::H3,
            resolutions,
            categorical,
            source_crs,
            nodata,
            bbox,
            apply_scale_offset,
            &OutputPolicy::default(),
            TransferMode::AssignCenters,
            None,
        ),
    )
}

/// Export a raster directly to a Parquet / GeoParquet file using `grid`.
///
/// Compatibility wrapper; new code should use [`export_raster_to_parquet_with_options`].
#[allow(clippy::too_many_arguments)]
pub fn export_raster_to_parquet_with_grid(
    grid: GridKind,
    input_path: &str,
    output_path: &Path,
    resolutions: Vec<u8>,
    categorical: bool,
    source_crs: Option<String>,
    nodata: Option<f64>,
    bbox: Option<[f64; 4]>,
    geoparquet: bool,
    apply_scale_offset: bool,
) -> Result<usize> {
    export_raster_to_parquet_with_options(
        input_path,
        output_path,
        geoparquet,
        compatibility_export_options(
            grid,
            resolutions,
            categorical,
            source_crs,
            nodata,
            bbox,
            apply_scale_offset,
            &OutputPolicy::default(),
            TransferMode::AssignCenters,
            None,
        ),
    )
}

/// [`export_raster_to_parquet_with_grid`] under an [`OutputPolicy`] (NoData policy and
/// value, decimal rounding). Parquet statistics columns are `REQUIRED`, so a statistic
/// without a value is written as NaN.
///
/// Compatibility wrapper; new code should use [`export_raster_to_parquet_with_options`].
#[allow(clippy::too_many_arguments)]
pub fn export_raster_to_parquet_with_policy(
    grid: GridKind,
    input_path: &str,
    output_path: &Path,
    resolutions: Vec<u8>,
    categorical: bool,
    source_crs: Option<String>,
    nodata: Option<f64>,
    bbox: Option<[f64; 4]>,
    geoparquet: bool,
    apply_scale_offset: bool,
    policy: &OutputPolicy,
) -> Result<usize> {
    export_raster_to_parquet_with_options(
        input_path,
        output_path,
        geoparquet,
        compatibility_export_options(
            grid,
            resolutions,
            categorical,
            source_crs,
            nodata,
            bbox,
            apply_scale_offset,
            policy,
            TransferMode::AssignCenters,
            None,
        ),
    )
}

/// [`export_raster_to_parquet_with_policy`] with a [`TransferMode`] (`interpolate` or
/// `overlay` instead of pixel-center assignment) and an optional runtime profile.
///
/// Compatibility wrapper; new code should use [`export_raster_to_parquet_with_options`].
#[allow(clippy::too_many_arguments)]
pub fn export_raster_to_parquet_with_transfer(
    grid: GridKind,
    input_path: &str,
    output_path: &Path,
    resolutions: Vec<u8>,
    categorical: bool,
    source_crs: Option<String>,
    nodata: Option<f64>,
    bbox: Option<[f64; 4]>,
    geoparquet: bool,
    apply_scale_offset: bool,
    policy: &OutputPolicy,
    transfer: TransferMode,
    profile: Option<Arc<RunProfile>>,
) -> Result<usize> {
    export_raster_to_parquet_with_options(
        input_path,
        output_path,
        geoparquet,
        compatibility_export_options(
            grid,
            resolutions,
            categorical,
            source_crs,
            nodata,
            bbox,
            apply_scale_offset,
            policy,
            transfer,
            profile,
        ),
    )
}

/// Export a raster using shared raster-export options.
pub fn export_raster_to_parquet_with_options(
    input_path: &str,
    output_path: &Path,
    geoparquet: bool,
    options: RasterExportOptions,
) -> Result<usize> {
    let RasterExportOptions { scan, categorical } = options;
    export_parquet_layout(
        input_path,
        output_path,
        ParquetExportConfig {
            geoparquet,
            is_categorical: categorical,
            ..Default::default()
        },
        scan,
        None,
    )
}

/// Export a raster using the supplied scan configuration.
///
/// Compatibility wrapper; new code should use [`export_raster_to_parquet_with_options`].
pub fn export_raster_to_parquet_with_config(
    input_path: &str,
    output_path: &Path,
    categorical: bool,
    geoparquet: bool,
    config: MultiResolutionConfig,
) -> Result<usize> {
    export_raster_to_parquet_with_options(
        input_path,
        output_path,
        geoparquet,
        RasterExportOptions::new(config, categorical),
    )
}

pub(crate) fn export_parquet_layout(
    input_path: &str,
    output_path: &Path,
    pq_cfg: ParquetExportConfig,
    mut config: MultiResolutionConfig,
    parent: Option<u8>,
) -> Result<usize> {
    let report_profile = config.profile.clone();
    let paths = resolve_raster_sources_with(input_path, config.remote_source_factory.as_ref())?;
    check_vrt_bands(input_path, &config.input_bands())?;
    let failures = Arc::clone(
        config
            .transform_failure_counter
            .get_or_insert_with(Default::default),
    );
    let before = failures.load(Ordering::Relaxed);

    let mosaic = Arc::new(MosaicReader::open_with_remote_source_factory(
        &paths,
        config.bbox,
        config.custom_crs.as_deref(),
        config.overlap_rule,
        config.remote_source_factory.as_ref(),
    )?);

    let rows = if !pq_cfg.is_categorical {
        let streamer = MultiScanHorizonStreamer::new_mosaic(mosaic, &config)?;
        if let Some(parent) = parent {
            write_parent_records::<_, ContinuousRowGroupBuffer>(
                streamer,
                output_path,
                parent,
                pq_cfg,
                |r| r.cell_id,
            )
        } else {
            ParquetWriter::write_continuous_streamer_to_parquet(streamer, output_path, pq_cfg)
        }
    } else {
        let streamer = MultiCategoricalHorizonStreamer::new_mosaic(mosaic, &config)?;
        if let Some(parent) = parent {
            write_parent_records::<_, CategoricalRowGroupBuffer>(
                streamer,
                output_path,
                parent,
                pq_cfg,
                |r| r.cell_id,
            )
        } else {
            ParquetWriter::write_categorical_streamer_to_parquet(streamer, output_path, pq_cfg)
        }
    }
    .map_err(|e| DggsStreamError::StreamFailed(e.to_string()))?;
    warn_transform_failures(failures.load(Ordering::Relaxed).saturating_sub(before));
    print_profile(&report_profile);
    Ok(rows)
}

/// Export a raster directly to a PMTiles v3 archive.
///
/// Compatibility wrapper; new code should use [`export_raster_to_pmtiles_with_options`].
#[allow(clippy::too_many_arguments)]
pub fn export_raster_to_pmtiles(
    input_path: &str,
    output_path: &Path,
    resolutions: Vec<u8>,
    categorical: bool,
    source_crs: Option<String>,
    nodata: Option<f64>,
    bbox: Option<[f64; 4]>,
    apply_scale_offset: bool,
) -> Result<usize> {
    export_raster_to_pmtiles_with_options(
        input_path,
        output_path,
        compatibility_export_options(
            GridKind::H3,
            resolutions,
            categorical,
            source_crs,
            nodata,
            bbox,
            apply_scale_offset,
            &OutputPolicy::default(),
            TransferMode::AssignCenters,
            None,
        ),
    )
}

/// Export a raster directly to a PMTiles v3 archive using `grid`.
///
/// Compatibility wrapper; new code should use [`export_raster_to_pmtiles_with_options`].
#[allow(clippy::too_many_arguments)]
pub fn export_raster_to_pmtiles_with_grid(
    grid: GridKind,
    input_path: &str,
    output_path: &Path,
    resolutions: Vec<u8>,
    categorical: bool,
    source_crs: Option<String>,
    nodata: Option<f64>,
    bbox: Option<[f64; 4]>,
    apply_scale_offset: bool,
) -> Result<usize> {
    export_raster_to_pmtiles_with_options(
        input_path,
        output_path,
        compatibility_export_options(
            grid,
            resolutions,
            categorical,
            source_crs,
            nodata,
            bbox,
            apply_scale_offset,
            &OutputPolicy::default(),
            TransferMode::AssignCenters,
            None,
        ),
    )
}

/// [`export_raster_to_pmtiles_with_grid`] under an [`OutputPolicy`]. Vector tile
/// properties have no NULL, so a statistic without a value is written as NaN.
///
/// Compatibility wrapper; new code should use [`export_raster_to_pmtiles_with_options`].
#[allow(clippy::too_many_arguments)]
pub fn export_raster_to_pmtiles_with_policy(
    grid: GridKind,
    input_path: &str,
    output_path: &Path,
    resolutions: Vec<u8>,
    categorical: bool,
    source_crs: Option<String>,
    nodata: Option<f64>,
    bbox: Option<[f64; 4]>,
    apply_scale_offset: bool,
    policy: &OutputPolicy,
) -> Result<usize> {
    export_raster_to_pmtiles_with_options(
        input_path,
        output_path,
        compatibility_export_options(
            grid,
            resolutions,
            categorical,
            source_crs,
            nodata,
            bbox,
            apply_scale_offset,
            policy,
            TransferMode::AssignCenters,
            None,
        ),
    )
}

/// [`export_raster_to_pmtiles_with_policy`] with a [`TransferMode`].
///
/// Compatibility wrapper; new code should use [`export_raster_to_pmtiles_with_options`].
#[allow(clippy::too_many_arguments)]
pub fn export_raster_to_pmtiles_with_transfer(
    grid: GridKind,
    input_path: &str,
    output_path: &Path,
    resolutions: Vec<u8>,
    categorical: bool,
    source_crs: Option<String>,
    nodata: Option<f64>,
    bbox: Option<[f64; 4]>,
    apply_scale_offset: bool,
    policy: &OutputPolicy,
    transfer: TransferMode,
    profile: Option<Arc<RunProfile>>,
) -> Result<usize> {
    export_raster_to_pmtiles_with_options(
        input_path,
        output_path,
        compatibility_export_options(
            grid,
            resolutions,
            categorical,
            source_crs,
            nodata,
            bbox,
            apply_scale_offset,
            policy,
            transfer,
            profile,
        ),
    )
}

/// Export a raster using shared raster-export options.
pub fn export_raster_to_pmtiles_with_options(
    input_path: &str,
    output_path: &Path,
    options: RasterExportOptions,
) -> Result<usize> {
    let RasterExportOptions {
        scan: mut config,
        categorical,
    } = options;
    let report_profile = config.profile.clone();
    let failures = Arc::clone(
        config
            .transform_failure_counter
            .get_or_insert_with(Default::default),
    );
    let before = failures.load(Ordering::Relaxed);

    let tiles = if !categorical {
        PmtilesTiler::process_raster_source_to_pmtiles(input_path, output_path, config)
    } else {
        PmtilesTiler::process_categorical_source_to_pmtiles(input_path, output_path, config)
    }
    .map_err(|e| DggsStreamError::StreamFailed(e.to_string()))?;
    warn_transform_failures(failures.load(Ordering::Relaxed).saturating_sub(before));
    print_profile(&report_profile);
    Ok(tiles)
}

/// Export a raster using the supplied scan configuration.
///
/// Compatibility wrapper; new code should use [`export_raster_to_pmtiles_with_options`].
pub fn export_raster_to_pmtiles_with_config(
    input_path: &str,
    output_path: &Path,
    categorical: bool,
    config: MultiResolutionConfig,
) -> Result<usize> {
    export_raster_to_pmtiles_with_options(
        input_path,
        output_path,
        RasterExportOptions::new(config, categorical),
    )
}

/// Transcode a cell-indexed Parquet file (from `dggs-stream-cli parquet`, DuckDB, Spark, Polars,
/// ...) into a PMTiles v3 archive: one cell feature per row, the other columns as
/// properties. `cell_column` names the cell column (integer or hex string, matched
/// case-insensitively); `None` picks the first recognized grid column or `cell`/`hex`.
/// Rows whose cell value is null or invalid are skipped and counted in
/// [`PmtilesExportSummary::invalid_features_dropped`]. The grid is inferred from
/// a grid-specific column name; ambiguous columns require
/// [`transcode_parquet_to_pmtiles_for`].
pub fn transcode_parquet_to_pmtiles(
    input_path: &Path,
    output_path: &Path,
    cell_column: Option<&str>,
) -> Result<PmtilesExportSummary> {
    transcode_parquet_to_pmtiles_for(input_path, output_path, cell_column, None)
}

/// [`transcode_parquet_to_pmtiles`] with an explicit grid override for columns
/// whose names do not identify one.
pub fn transcode_parquet_to_pmtiles_for(
    input_path: &Path,
    output_path: &Path,
    cell_column: Option<&str>,
    grid: Option<GridKind>,
) -> Result<PmtilesExportSummary> {
    if !input_path.is_file() {
        return Err(DggsStreamError::InvalidParameter(format!(
            "Input Parquet file does not exist: {}",
            input_path.display()
        )));
    }
    PmtilesTiler::process_parquet_to_pmtiles_for(input_path, output_path, cell_column, grid)
        .map_err(|e| DggsStreamError::StreamFailed(e.to_string()))
}
