//! Scan configuration shared by the Rust scanner and the C-ABI entry points.

use std::sync::atomic::AtomicU64;
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::{
    MultiResolutionConfig, QuantileTarget, ScanPartition, SpectralFormula,
};
use dggs_stream_core::aggregator::{CategoryRemapper, NodataPolicy, OutputPolicy, SamplingPattern};
use dggs_stream_core::columnar::ground_area::{
    categorical_ground_area_schema, ground_area_schema_with_quantiles,
};
use dggs_stream_core::columnar::multiband::wide_schema;
use dggs_stream_core::columnar::{CategoricalFormat, ColumnSchema, PARTIAL_STATE_COLUMN};
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::raster::mosaic::OverlapRule;
use dggs_stream_core::transfer::TransferMode;

/// Configuration for a Python / Polars raster scan onto a DGGS grid.
#[derive(Debug, Clone)]
pub struct PyScanConfig {
    pub path: String,
    /// Grid the raster is aggregated onto (default H3). It names the cell columns
    /// (`{grid}_index`, `{grid}_hex`) and bounds `resolutions`.
    pub grid: GridKind,
    pub resolutions: Vec<u8>,
    pub categorical: bool,
    /// Weight continuous center or overlay contributions by their WGS84 area.
    pub ground_area: bool,
    pub format: CategoricalFormat,
    pub crs: Option<String>,
    pub nodata: Option<f64>,
    pub bbox: Option<[f64; 4]>,
    pub columns: Option<Vec<String>>,
    pub batch_size: usize,
    /// Override the core aggregation budget for center assignment.
    pub aggregation_budget_bytes: Option<usize>,
    /// Override the decoded chunk buffer budget for center assignment.
    pub decode_budget_bytes: Option<usize>,
    /// Dedicated aggregation pool size (`workers`).
    pub aggregation_workers: Option<usize>,
    /// Chunk decompression threads (`decode_workers`).
    pub decode_workers: Option<usize>,
    /// Concurrent remote range requests (`fetch_workers`).
    pub fetch_workers: Option<usize>,
    /// Convert stored values with each band's GDAL `SCALE`/`OFFSET` (`scale_offset`).
    pub scale_offset: bool,
    pub limit: Option<usize>,
    /// Fail the scan when a valid sample point cannot be transformed to WGS84.
    pub strict_transforms: bool,
    /// Receives the number of sample points dropped by failed transforms.
    pub transform_failure_counter: Option<Arc<AtomicU64>>,
    /// Scan only this partition of the mosaic (see `plan_partitions`). The output gains a
    /// nullable `partial_state` column; rows where it is set must be merged with
    /// `merge_partials`.
    pub partition: Option<ScanPartition>,
    /// 1-indexed raster band to aggregate.
    pub band: usize,
    /// Ordered one-based bands for wide continuous output.
    pub bands: Option<Vec<usize>>,
    /// Sub-pixel sampling pattern (default: one sample at each pixel center).
    pub sampling: SamplingPattern,
    /// How overlapping mosaic tiles are resolved (default `Cutline`).
    pub overlap_rule: OverlapRule,
    /// Categorical only: drop cells whose majority class covers less than this fraction.
    pub min_majority_fraction: Option<f64>,
    /// Continuous only: aggregate a spectral index computed from several bands.
    pub spectral_formula: Option<SpectralFormula>,
    /// Continuous only: streaming quantile columns appended to the output.
    pub quantiles: Vec<QuantileTarget>,
    /// Categorical only: class remapping applied to every sample.
    pub remapper: Option<Arc<CategoryRemapper>>,
    /// Drop cells with fewer samples (`count`, or `total_count` for categorical scans).
    pub min_count: Option<f64>,
    /// Continuous only: drop cells whose mean is below this value.
    pub min_mean: Option<f64>,
    /// Continuous only: drop cells whose mean is above this value.
    pub max_mean: Option<f64>,
    /// Whether all-NoData cells are output and with what value, and the decimal
    /// rounding of statistics.
    pub output: OutputPolicy,
    /// How pixels map onto cells (default: each pixel into the cell holding its center).
    pub transfer: TransferMode,
    /// Minimum valid fraction of the selected raster overlap.
    pub valid_coverage_threshold: Option<f64>,
    /// A structured per-cell histogram of a categorical scan.
    pub histogram: Option<dggs_stream_core::histogram::HistogramSpec>,
    /// Runtime telemetry of the scan, if asked for.
    pub profile: Option<Arc<dggs_stream_core::run_profile::RunProfile>>,
    /// Merge-only flag: when set, `merge_partials` compacts states without finalizing.
    pub partial: bool,
}

impl PyScanConfig {
    /// Copy the options that shape aggregated cells (filters and quantiles) onto a core
    /// config. Scans and `merge_partials` both use it, so merged boundary cells get the same
    /// filters and quantile columns as the scans' interior cells.
    pub(crate) fn apply_cell_options(&self, mr_cfg: &mut MultiResolutionConfig) {
        mr_cfg.grid = self.grid;
        mr_cfg.min_majority_fraction = self.min_majority_fraction;
        mr_cfg.quantiles = self.quantiles.clone();
        mr_cfg.min_count = self.min_count;
        mr_cfg.min_mean = self.min_mean;
        mr_cfg.max_mean = self.max_mean;
        mr_cfg.apply_output_policy(self.output);
    }
}

/// Output schema and column projection: shared by raster scans and partial merges, and
/// independent of any raster source.
impl PyScanConfig {
    /// The full output schema of a scan with this configuration, before any `columns`
    /// projection (and without the `partial_state` a partitioned scan appends).
    pub(crate) fn base_schema(&self) -> ColumnSchema {
        let grid = self.grid;
        if self.ground_area {
            return if self.categorical {
                categorical_ground_area_schema(grid, true)
            } else {
                ground_area_schema_with_quantiles(grid, &self.quantiles)
            };
        }
        if let Some(bands) = &self.bands {
            return wide_schema(grid, bands, &self.quantiles);
        }
        let schema = if !self.categorical {
            ColumnSchema::continuous_for(grid, &self.quantiles)
        } else {
            match self.format {
                CategoricalFormat::Wide => ColumnSchema::categorical_wide_for(grid),
                CategoricalFormat::Long => ColumnSchema::categorical_long_for(grid),
            }
        };
        schema
            .with_output_policy(&self.output)
            .with_histogram(self.histogram.as_ref())
    }

    /// Validate the output options and resolve `columns` to indices into
    /// [`Self::base_schema`] (`None` for every column). With a partition, a listed
    /// `partial_state` is accepted, since partitioned scans append it.
    pub(crate) fn resolve_projection(&self) -> Result<Option<Vec<usize>>> {
        let cfg = self;
        if cfg.ground_area
            && ((cfg.categorical
                && (cfg.format != CategoricalFormat::Wide || cfg.histogram.is_some()))
                || cfg.bands.is_some()
                || cfg.band != 1
                || cfg.spectral_formula.is_some()
                || !matches!(
                    cfg.transfer,
                    TransferMode::AssignCenters | TransferMode::OVERLAY | TransferMode::Auto
                )
                || (cfg.transfer == TransferMode::OVERLAY
                    && cfg.sampling != SamplingPattern::center())
                || cfg.output.nodata != NodataPolicy::Omit)
        {
            return Err(DggsStreamError::InvalidParameter(
                "ground_area requires a single-band center scan or weighted overlay with omitted NoData and no bands, formulas, histograms, long categorical format or mass normalization; sampling patterns apply to center scans".into(),
            ));
        }
        if cfg.ground_area
            && cfg.valid_coverage_threshold.is_some_and(|t| {
                !matches!(cfg.transfer, TransferMode::OVERLAY | TransferMode::Auto)
                    || !(0.0..=1.0).contains(&t)
            })
        {
            return Err(DggsStreamError::InvalidParameter("ground_area valid_coverage_threshold requires weighted overlay and a fraction in [0, 1]".into()));
        }
        if cfg.ground_area
            && cfg.partition.is_some()
            && !matches!(
                cfg.transfer,
                TransferMode::AssignCenters | TransferMode::Auto
            )
        {
            return Err(DggsStreamError::InvalidParameter(
                "ground_area partitions require center assignment: ground-area overlay has no \
                 partial states"
                    .into(),
            ));
        }
        if self.bands.is_some() && self.partition.is_some() {
            return Err(DggsStreamError::InvalidParameter(
                "bands cannot be combined with partitions".into(),
            ));
        }
        let Some(cols) = &self.columns else {
            return Ok(None);
        };
        if cols.is_empty() {
            return Ok(None);
        }
        let base = self.base_schema();
        let mut indices = Vec::with_capacity(cols.len());
        // A partitioned scan appends `partial_state` itself, so the caller may list the
        // output columns as they appear.
        let partitioned = self.partition.is_some();
        for name in cols
            .iter()
            .filter(|c| !(partitioned && *c == PARTIAL_STATE_COLUMN))
        {
            let idx = base.index_of(name).ok_or_else(|| {
                DggsStreamError::InvalidParameter(format!(
                    "Column '{}' not found in dggs_stream schema (grid '{}')",
                    name, self.grid
                ))
            })?;
            indices.push(idx);
        }
        Ok(Some(indices))
    }
}

impl Default for PyScanConfig {
    fn default() -> Self {
        Self {
            path: String::new(),
            grid: GridKind::H3,
            resolutions: vec![8],
            categorical: false,
            ground_area: false,
            format: CategoricalFormat::Wide,
            crs: None,
            nodata: None,
            bbox: None,
            columns: None,
            batch_size: 2048,
            aggregation_budget_bytes: None,
            decode_budget_bytes: None,
            aggregation_workers: None,
            decode_workers: None,
            fetch_workers: None,
            scale_offset: true,
            limit: None,
            strict_transforms: false,
            transform_failure_counter: None,
            partition: None,
            band: 1,
            bands: None,
            sampling: SamplingPattern::default(),
            overlap_rule: OverlapRule::Cutline,
            min_majority_fraction: None,
            spectral_formula: None,
            quantiles: Vec::new(),
            remapper: None,
            min_count: None,
            min_mean: None,
            max_mean: None,
            output: OutputPolicy::default(),
            transfer: TransferMode::Auto,
            valid_coverage_threshold: None,
            histogram: None,
            profile: None,
            partial: false,
        }
    }
}
