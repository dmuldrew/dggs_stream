//! CLI raster streaming and direct scan-output orchestration.
//!
//! This module owns stream options, projection selection, IPC/JSONL output, multiband
//! scans, partitioned scan output, and the scan-config bridge into core readers.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::{
    MultiResolutionConfig, ScanExecutionOverrides, ScanPartition,
};
use dggs_stream_core::aggregator::output_policy::OutputPolicy;
use dggs_stream_core::aggregator::sampling::SamplingPattern;
use dggs_stream_core::columnar::ipc::{write_ipc_stream, write_jsonl_stream};
use dggs_stream_core::columnar::partitioned::{PartitionedBatchReader, PARTIAL_STATE_COLUMN};
use dggs_stream_core::columnar::{
    CategoricalBatchReader, CategoricalFormat, ColumnSchema, ContinuousBatchReader,
};
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::histogram::HistogramSpec;
use dggs_stream_core::parquet::ParquetExportConfig;
use dggs_stream_core::raster::mosaic::{check_vrt_bands, resolve_raster_sources, OverlapRule};
use dggs_stream_core::run_profile::RunProfile;
use dggs_stream_core::transfer::TransferMode;
use parquet::basic::Compression;

use crate::export::export_parquet_layout;
use crate::ground_area;
use crate::partition::{scan_identity, write_partition_header, PartitionHeader};
use crate::{print_profile, warn_transform_failures};

/// Output wire format for streaming CLI queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamOutputFormat {
    /// Binary columnar IPC stream (`DGGSIPC1`).
    Ipc,
    /// Newline-delimited JSON (`JSONEachRow`), compatible with ClickHouse executable table functions.
    Jsonl,
}

/// Configuration for streaming a raster aggregation to a writer (`stdout` or file).
#[derive(Debug, Clone)]
pub struct CliStreamOptions {
    /// Hive-partition the CLI GeoParquet dataset by this H3 parent resolution.
    pub partition_by_parent_res: Option<u8>,
    pub input_path: String,
    /// Column codec for every Parquet export layout.
    pub compression: Compression,
    pub bands: Option<String>,
    /// Weight continuous center assignments by ellipsoidal pixel area.
    pub ground_area: bool,
    pub grid: GridKind,
    pub resolutions: Vec<u8>,
    pub categorical: bool,
    pub categorical_format: CategoricalFormat,
    pub source_crs: Option<String>,
    pub nodata: Option<f64>,
    /// Calibrate stored values with GDAL band scale/offset (`--raw-values` disables).
    pub apply_scale_offset: bool,
    pub bbox: Option<[f64; 4]>,
    pub columns: Option<Vec<String>>,
    pub batch_size: usize,
    pub limit: Option<usize>,
    pub output_format: StreamOutputFormat,
    /// Scan only this partition (from [`crate::plan_raster_partitions`]). The output gains a
    /// nullable `partial_state` column; combine the partitions with [`crate::merge_partition_files`].
    pub partition: Option<ScanPartition>,
    /// `--nodata-policy`, `--emit-nodata-value` and `--decimals`: whether all-NoData
    /// cells are output and with what value, and the decimal rounding of statistics.
    pub output: OutputPolicy,
    /// `--transfer`, `--interpolation`, `--overlay-weighted` and `--mass-preserve`: how
    /// pixels map onto cells (default: each pixel into the cell holding its center;
    /// `auto` chooses from the cell-to-pixel area ratio and scan options).
    pub transfer: TransferMode,
    /// `--overview auto`: approximate `assign_centers` and `interpolate` scans from the
    /// coarsest compatible COG overview whose pixels fit the smallest requested cell area.
    /// Native pixels are used by default, when no overview qualifies, and for overlay.
    pub auto_overview: bool,
    /// `--sampling`: quadrature pattern for `assign_centers` (sub-pixel) and `interpolate`
    /// (sub-cell polygon quadrature), defaulting to single-center sampling.
    pub sampling: SamplingPattern,
    /// Minimum valid fraction of selected raster overlap.
    pub valid_coverage_threshold: Option<f64>,
    /// `--histogram`, `--histogram-weight` and `--histogram-normalize`: a structured
    /// per-cell histogram (see [`dggs_stream_core::histogram`]). Implies `--categorical`.
    pub histogram: Option<HistogramSpec>,
    /// `--profile`: collect runtime telemetry of the scan (see
    /// [`dggs_stream_core::run_profile`]); the binary prints the report on stderr.
    pub profile: Option<Arc<RunProfile>>,
    /// Override `MultiResolutionConfig::decode_workers` when `Some`.
    pub decode_workers: Option<usize>,
    /// Override `MultiResolutionConfig::aggregation_workers` when `Some`.
    pub aggregation_workers: Option<usize>,
}

impl Default for CliStreamOptions {
    fn default() -> Self {
        Self {
            input_path: String::new(),
            compression: ParquetExportConfig::default().compression,
            partition_by_parent_res: None,
            bands: None,
            ground_area: false,
            grid: GridKind::H3,
            resolutions: vec![8],
            categorical: false,
            categorical_format: CategoricalFormat::Wide,
            source_crs: None,
            nodata: None,
            apply_scale_offset: true,
            bbox: None,
            columns: None,
            batch_size: 8192,
            limit: None,
            output_format: StreamOutputFormat::Ipc,
            partition: None,
            output: OutputPolicy::default(),
            transfer: TransferMode::Auto,
            auto_overview: false,
            sampling: SamplingPattern::default(),
            valid_coverage_threshold: None,
            histogram: None,
            profile: None,
            decode_workers: None,
            aggregation_workers: None,
        }
    }
}

pub(crate) fn resolve_projection_indices(
    schema: &ColumnSchema,
    columns: &Option<Vec<String>>,
) -> Result<Option<Vec<usize>>> {
    let Some(cols) = columns else {
        return Ok(None);
    };
    if cols.is_empty() {
        return Ok(None);
    }
    let mut indices = Vec::with_capacity(cols.len());
    for name in cols {
        let idx = schema.index_of(name).ok_or_else(|| {
            DggsStreamError::InvalidParameter(format!(
                "Unknown column name in projection: '{}'",
                name
            ))
        })?;
        indices.push(idx);
    }
    Ok(Some(indices))
}

impl CliStreamOptions {
    /// Shared scan settings for streamed and file outputs.
    pub fn scan_config(&self) -> MultiResolutionConfig {
        let mut config = MultiResolutionConfig::new(self.resolutions.clone()).with_grid(self.grid);
        config.custom_crs = self.source_crs.clone();
        config.custom_nodata = self.nodata;
        config.apply_scale_offset = self.apply_scale_offset;
        config.bbox = self.bbox;
        config.overlap_rule = OverlapRule::Cutline;
        config.apply_output_policy(self.output);
        config.transfer = self.transfer;
        config.auto_overview = self.auto_overview;
        config.sampling = self.sampling.clone();
        config.valid_coverage_threshold = self.valid_coverage_threshold;
        ScanExecutionOverrides {
            aggregation_workers: self.aggregation_workers,
            decode_workers: self.decode_workers,
            profile: self.profile.clone(),
            ..Default::default()
        }
        .apply(&mut config);
        config
    }
}

/// Stream a GeoTIFF/COG aggregation directly to `writer` in binary IPC or JSONL format.
/// Returns the total number of rows emitted.
pub fn stream_raster_to_writer<W: Write>(opts: &CliStreamOptions, writer: &mut W) -> Result<usize> {
    let rows = stream_raster(opts, writer);
    // The scan's stream has been dropped by now, so its totals are in the profile.
    print_profile(&opts.profile);
    rows
}

fn open_multiband(
    opts: &CliStreamOptions,
    selector: &str,
    paths: &[PathBuf],
    config: &MultiResolutionConfig,
) -> Result<dggs_stream_core::columnar::multiband::MultiBandBatchReader> {
    use dggs_stream_core::columnar::multiband::{parse_bands, wide_schema, MultiBandBatchReader};
    if opts.categorical || opts.partition.is_some() || opts.histogram.is_some() {
        return Err(DggsStreamError::InvalidParameter(
            "--bands requires an unpartitioned continuous scan".into(),
        ));
    }
    let [path] = paths else {
        return Err(DggsStreamError::InvalidParameter(
            "--bands requires one raster".into(),
        ));
    };
    let raster = dggs_stream_core::raster::geotiff::GeoTiffStreamReader::open(path)?;
    let bands = parse_bands(selector, raster.metadata.samples_per_pixel)?;
    check_vrt_bands(&opts.input_path, &bands)?;
    let projection = resolve_projection_indices(
        &wide_schema(opts.grid, &bands, &config.quantiles),
        &opts.columns,
    )?;
    MultiBandBatchReader::open(
        raster,
        config,
        &bands,
        projection.as_deref(),
        opts.batch_size,
        opts.limit,
    )
}

/// Export from the CLI scan options, preserving wide column order for selected bands.
pub fn export_parquet(opts: &CliStreamOptions, path: &Path) -> Result<usize> {
    if opts.ground_area {
        return Err(DggsStreamError::InvalidParameter(
            "--ground-area supports ipc and jsonl output".into(),
        ));
    }
    if let Some(parent) = opts.partition_by_parent_res {
        if opts.grid != GridKind::H3 || parent > 15 || opts.resolutions.iter().any(|&r| r < parent)
        {
            return Err(DggsStreamError::InvalidParameter("--partition-by-parent-res requires H3 and a resolution in 0..=15 no finer than any output resolution".into()));
        }
    }
    let config = opts.scan_config();
    let parquet = ParquetExportConfig {
        geoparquet: true,
        is_categorical: opts.categorical,
        compression: opts.compression,
        ..Default::default()
    };
    let Some(selector) = &opts.bands else {
        return export_parquet_layout(
            &opts.input_path,
            path,
            parquet,
            config,
            opts.partition_by_parent_res,
        );
    };
    let paths = resolve_raster_sources(&opts.input_path)?;
    // Keep the routing key internally even for a projection that omits it.
    let mut scan = opts.clone();
    let hidden_index = opts.partition_by_parent_res.is_some()
        && scan.columns.as_ref().is_some_and(|cols| {
            !cols.is_empty() && !cols.iter().any(|c| c.eq_ignore_ascii_case("h3_index"))
        });
    if hidden_index {
        scan.columns.as_mut().unwrap().push("h3_index".into());
    }
    let mut reader = open_multiband(&scan, selector, &paths, &config)?;
    let rows = if let Some(parent) = opts.partition_by_parent_res {
        dggs_stream_core::parquet::write_parent_multiband_with_config(
            &mut reader,
            path,
            parent,
            hidden_index,
            &parquet,
        )
    } else {
        dggs_stream_core::parquet::write_multiband_parquet_with_config(&mut reader, path, &parquet)
    }
    .map_err(|e| DggsStreamError::StreamFailed(e.to_string()))?;
    warn_transform_failures(reader.transform_failures());
    drop(reader);
    print_profile(&opts.profile);
    Ok(rows)
}

fn stream_raster<W: Write>(opts: &CliStreamOptions, writer: &mut W) -> Result<usize> {
    let paths = resolve_raster_sources(&opts.input_path)?;
    let mut config = opts.scan_config();
    if opts.bands.is_none() {
        check_vrt_bands(&opts.input_path, &config.input_bands())?;
    }
    if opts.ground_area {
        return ground_area::stream(opts, &paths, &config, writer);
    }
    if let Some(spec) = &opts.histogram {
        if opts.partition.is_some() {
            return Err(DggsStreamError::InvalidParameter(
                "--histogram cannot be combined with --partition".into(),
            ));
        }
        config.set_histogram(spec.clone())?;
    }

    if let Some(selector) = &opts.bands {
        let mut reader = open_multiband(opts, selector, &paths, &config)?;
        let schema = reader.schema();
        let rows = match opts.output_format {
            StreamOutputFormat::Ipc => write_ipc_stream(writer, &schema, &mut reader),
            StreamOutputFormat::Jsonl => write_jsonl_stream(writer, &mut reader),
        }?;
        warn_transform_failures(reader.transform_failures());
        return Ok(rows);
    }
    if let Some(partition) = &opts.partition {
        config.partition = Some(partition.clone());
        return stream_partition(opts, &paths, &config, writer);
    }

    if !opts.categorical {
        let full_schema = ColumnSchema::continuous_for(opts.grid, &config.quantiles);
        let projection = resolve_projection_indices(&full_schema, &opts.columns)?;
        let mut reader =
            ContinuousBatchReader::open(&paths, &config, projection, opts.batch_size, opts.limit)?;
        let schema = reader.schema();
        let rows = match opts.output_format {
            StreamOutputFormat::Ipc => write_ipc_stream(writer, &schema, &mut reader),
            StreamOutputFormat::Jsonl => write_jsonl_stream(writer, &mut reader),
        }?;
        warn_transform_failures(reader.transform_failures());
        Ok(rows)
    } else {
        let full_schema = match opts.categorical_format {
            CategoricalFormat::Wide => ColumnSchema::categorical_wide_for(opts.grid),
            CategoricalFormat::Long => ColumnSchema::categorical_long_for(opts.grid),
        };
        let projection = resolve_projection_indices(&full_schema, &opts.columns)?;
        let mut reader = CategoricalBatchReader::open(
            &paths,
            &config,
            opts.categorical_format,
            projection,
            opts.batch_size,
            opts.limit,
        )?;
        let schema = reader.schema();
        let rows = match opts.output_format {
            StreamOutputFormat::Ipc => write_ipc_stream(writer, &schema, &mut reader),
            StreamOutputFormat::Jsonl => write_jsonl_stream(writer, &mut reader),
        }?;
        warn_transform_failures(reader.transform_failures());
        Ok(rows)
    }
}

/// Options every partitioned scan (`config.partition`) needs to write a mergeable file.
pub(crate) fn check_partition_output(
    opts: &CliStreamOptions,
    config: &MultiResolutionConfig,
) -> Result<()> {
    let refuse = |why: &str| {
        Err(DggsStreamError::InvalidParameter(format!(
            "--partition {why}"
        )))
    };
    if opts.output_format != StreamOutputFormat::Ipc {
        return refuse("needs `ipc` output: `merge` reads the partitions' IPC files");
    }
    if opts.limit.is_some() {
        return refuse("cannot be combined with --limit (a partition holds parts of cells)");
    }
    if !matches!(
        config.transfer,
        TransferMode::AssignCenters | TransferMode::Auto
    ) {
        return refuse(
            "supports center assignment only: partition files do not record the transfer \
             mode, so `merge` could mix them (weighted overlay partitions come from Python \
             and Spark)",
        );
    }
    Ok(())
}

/// `--columns` without `partial_state`, which a partitioned scan always appends.
pub(crate) fn columns_without_partial_state(opts: &CliStreamOptions) -> Option<Vec<String>> {
    opts.columns.as_ref().map(|cols| {
        cols.iter()
            .filter(|c| !c.eq_ignore_ascii_case(PARTIAL_STATE_COLUMN))
            .cloned()
            .collect()
    })
}

/// Scan one partition (`config.partition`) to `writer`: the projected columns plus
/// `partial_state`. Only IPC output is mergeable, so other formats are refused.
fn stream_partition<W: Write>(
    opts: &CliStreamOptions,
    paths: &[PathBuf],
    config: &MultiResolutionConfig,
    writer: &mut W,
) -> Result<usize> {
    check_partition_output(opts, config)?;
    if opts.categorical && opts.categorical_format == CategoricalFormat::Long {
        return Err(DggsStreamError::InvalidParameter(
            "--partition needs the wide categorical format".into(),
        ));
    }
    let columns = columns_without_partial_state(opts);
    let mut reader = if opts.categorical {
        let projection =
            resolve_projection_indices(&ColumnSchema::categorical_wide_for(opts.grid), &columns)?;
        PartitionedBatchReader::open_categorical(paths, config, projection, opts.batch_size)?
    } else {
        let full = ColumnSchema::continuous_for(opts.grid, &config.quantiles);
        let projection = resolve_projection_indices(&full, &columns)?;
        PartitionedBatchReader::open_continuous(paths, config, projection, opts.batch_size)?
    };
    let header = PartitionHeader {
        partition: config
            .partition
            .clone()
            .expect("a partitioned scan has a partition"),
        scan: scan_identity(opts),
    };
    write_partition_header(writer, &header)?;
    let schema = reader.schema();
    let rows = write_ipc_stream(writer, &schema, &mut reader)?;
    warn_transform_failures(reader.transform_failures());
    Ok(rows)
}
