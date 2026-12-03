//! Scan configuration shared by the Rust scanner and the C-ABI entry points.

use std::sync::atomic::AtomicU64;
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::{
    MultiResolutionConfig, QuantileTarget, ScanPartition, SpectralFormula,
};
use dggs_stream_core::aggregator::OutputPolicy;
use dggs_stream_core::aggregator::{CategoryRemapper, SamplingPattern};
use dggs_stream_core::columnar::CategoricalFormat;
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
    /// Sub-pixel sampling pattern (default: one sample at each pixel centre).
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
    /// How pixels map onto cells (default: each pixel into the cell holding its centre).
    pub transfer: TransferMode,
    /// Minimum valid fraction of the selected raster overlap.
    pub valid_coverage_threshold: Option<f64>,
    /// A structured per-cell histogram of a categorical scan.
    pub histogram: Option<dggs_stream_core::histogram::HistogramSpec>,
    /// Runtime telemetry of the scan, if asked for.
    pub profile: Option<Arc<dggs_stream_core::run_profile::RunProfile>>,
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
            transfer: TransferMode::AssignCenters,
            valid_coverage_threshold: None,
            histogram: None,
            profile: None,
        }
    }
}
