//! Configuration for multi-resolution DGGS aggregation.
//!
//! Defines [`MultiResolutionConfig`] and supporting types for multi-resolution DGGS
//! raster processing, including resolution ranges, spectral indices ([`SpectralFormula`]),
//! streaming quantile and percentile targets ([`QuantileTarget`]), and category remapping.

use std::sync::Arc;

use crate::aggregator::accumulator::ContinuousAccumulator;
use crate::aggregator::output_policy::{NodataPolicy, OutputPolicy};
use crate::aggregator::remap::CategoryRemapper;
use crate::aggregator::sampling::SamplingPattern;
use crate::error::{DggsStreamError, Result};
use crate::grid::GridKind;
use crate::raster::mosaic::OverlapRule;

pub use super::spectral::SpectralFormula;

/// Quantile target specification (percentile in [0.0, 1.0] or interquartile range)
#[derive(Debug, Clone, PartialEq)]
pub enum QuantileTarget {
    /// A specific percentile (e.g. 0.50 for P50), along with its output column name.
    Percentile(f64, String),
    /// Interquartile range (IQR = P75 - P25), along with its output column name.
    Iqr(String),
}

impl QuantileTarget {
    pub fn column_name(&self) -> &str {
        match self {
            Self::Percentile(_, name) => name,
            Self::Iqr(name) => name,
        }
    }

    /// Parse a comma- or space-separated list of quantile targets or presets.
    ///
    /// Presets:
    /// - `"true"` / `"all"` / `"default"` -> p50, p90, p95, p99, iqr
    /// - `"box"` -> p25, p50, p75, iqr
    /// - `"tails"` -> p01, p05, p10, p90, p95, p99
    /// - `"deciles"` -> p10, p20, p30, p40, p50, p60, p70, p80, p90
    /// - `"false"` / `"none"` / `"off"` -> none
    ///
    /// Individual items:
    /// - Percentiles: `p50`, `p95`, `p01`, `p5`, `p99.5`, `p99_5`
    /// - Decimals: `0.5`, `0.05`, `0.95`, `0.99`
    /// - Aliases: `median`, `q1`, `q2`, `q3`, `iqr`
    pub fn parse_list(s: &str) -> Result<Vec<Self>> {
        let mut targets = Vec::new();
        for raw_token in s.split(|c: char| c == ',' || c.is_whitespace()) {
            let token = raw_token.trim().to_lowercase();
            if token.is_empty() {
                continue;
            }
            match token.as_str() {
                "false" | "none" | "off" => {}
                "true" | "all" | "default" => {
                    targets.push(Self::Percentile(0.50, "p50".to_string()));
                    targets.push(Self::Percentile(0.90, "p90".to_string()));
                    targets.push(Self::Percentile(0.95, "p95".to_string()));
                    targets.push(Self::Percentile(0.99, "p99".to_string()));
                    targets.push(Self::Iqr("iqr".to_string()));
                }
                "box" => {
                    targets.push(Self::Percentile(0.25, "p25".to_string()));
                    targets.push(Self::Percentile(0.50, "p50".to_string()));
                    targets.push(Self::Percentile(0.75, "p75".to_string()));
                    targets.push(Self::Iqr("iqr".to_string()));
                }
                "tails" => {
                    targets.push(Self::Percentile(0.01, "p01".to_string()));
                    targets.push(Self::Percentile(0.05, "p05".to_string()));
                    targets.push(Self::Percentile(0.10, "p10".to_string()));
                    targets.push(Self::Percentile(0.90, "p90".to_string()));
                    targets.push(Self::Percentile(0.95, "p95".to_string()));
                    targets.push(Self::Percentile(0.99, "p99".to_string()));
                }
                "deciles" => {
                    for d in 1..=9 {
                        let pct = d * 10;
                        let q = pct as f64 / 100.0;
                        let name = format!("p{}", pct);
                        targets.push(Self::Percentile(q, name));
                    }
                }
                "iqr" => {
                    targets.push(Self::Iqr("iqr".to_string()));
                }
                "median" => {
                    targets.push(Self::Percentile(0.50, "median".to_string()));
                }
                "q1" => {
                    targets.push(Self::Percentile(0.25, "q1".to_string()));
                }
                "q2" => {
                    targets.push(Self::Percentile(0.50, "q2".to_string()));
                }
                "q3" => {
                    targets.push(Self::Percentile(0.75, "q3".to_string()));
                }
                _ => {
                    if let Some(stripped) = token.strip_prefix('p') {
                        let num_str = stripped.replace('_', ".");
                        let val: f64 = num_str.parse().map_err(|_| {
                            DggsStreamError::InvalidParameter(format!(
                                "Invalid percentile specification '{}'",
                                raw_token
                            ))
                        })?;
                        if !val.is_finite() || val <= 0.0 || val >= 100.0 {
                            return Err(DggsStreamError::InvalidParameter(format!(
                                "Percentile '{}' must be strictly between 0 and 100",
                                raw_token
                            )));
                        }
                        let q = val / 100.0;
                        let name = if (val.round() - val).abs() < 1e-6 {
                            format!("p{:02}", val.round() as u32)
                        } else {
                            format!("p{}", val).replace('.', "_")
                        };
                        targets.push(Self::Percentile(q, name));
                    } else if let Ok(val) = token.parse::<f64>() {
                        if !val.is_finite() || val <= 0.0 || val >= 1.0 {
                            return Err(DggsStreamError::InvalidParameter(format!(
                                "Decimal quantile '{}' must be strictly between 0 and 1",
                                raw_token
                            )));
                        }
                        let pct = val * 100.0;
                        let name = if (pct.round() - pct).abs() < 1e-6 {
                            format!("p{:02}", pct.round() as u32)
                        } else {
                            format!("p{}", pct).replace('.', "_")
                        };
                        targets.push(Self::Percentile(val, name));
                    } else {
                        return Err(DggsStreamError::InvalidParameter(format!(
                            "Unrecognized quantile/percentile target '{}'",
                            raw_token
                        )));
                    }
                }
            }
        }

        // Deduplicate while preserving order
        let mut seen = std::collections::HashSet::new();
        let mut deduped = Vec::new();
        for t in targets {
            if seen.insert(t.column_name().to_string()) {
                deduped.push(t);
            }
        }
        Ok(deduped)
    }
}

/// Evaluates a list of [`QuantileTarget`]s against one cell with a single
/// sorted sweep of its sketch, instead of one sweep (and key sort) per target.
///
/// Values match [`ContinuousAccumulator::quantile`] and [`ContinuousAccumulator::iqr`] exactly.
#[derive(Debug, Clone, Default)]
pub struct QuantilePlan {
    /// Distinct probabilities to query, deduplicated by bit pattern.
    probs: Vec<f64>,
    outputs: Vec<PlanOutput>,
}

#[derive(Debug, Clone, Copy)]
enum PlanOutput {
    Prob(usize),
    Iqr { p25: usize, p75: usize },
}

impl QuantilePlan {
    /// Build a plan producing one output per target, in order.
    pub fn new<'a>(targets: impl IntoIterator<Item = &'a QuantileTarget>) -> Self {
        let mut plan = Self::default();
        for target in targets {
            let output = match target {
                QuantileTarget::Percentile(q, _) => PlanOutput::Prob(plan.slot(*q)),
                QuantileTarget::Iqr(_) => PlanOutput::Iqr {
                    p25: plan.slot(0.25),
                    p75: plan.slot(0.75),
                },
            };
            plan.outputs.push(output);
        }
        plan
    }

    fn slot(&mut self, q: f64) -> usize {
        match self.probs.iter().position(|p| p.to_bits() == q.to_bits()) {
            Some(i) => i,
            None => {
                self.probs.push(q);
                self.probs.len() - 1
            }
        }
    }

    /// Number of output values per cell.
    pub fn len(&self) -> usize {
        self.outputs.len()
    }

    /// Whether the plan produces no outputs.
    pub fn is_empty(&self) -> bool {
        self.outputs.is_empty()
    }

    /// Replace `out` with one value per target for `acc` (NaN when it has no sketch).
    pub fn evaluate_into(&self, acc: &ContinuousAccumulator, out: &mut Vec<f64>) {
        out.clear();
        if self.is_empty() {
            return;
        }
        let Some(sketch) = acc.quantiles.as_deref() else {
            out.resize(self.outputs.len(), f64::NAN);
            return;
        };
        if let [q] = self.probs.as_slice() {
            out.resize(self.outputs.len(), sketch.quantile(*q, acc.min, acc.max));
            return;
        }
        let values = sketch.quantiles_batch(&self.probs, acc.min, acc.max);
        out.extend(self.outputs.iter().map(|output| match *output {
            PlanOutput::Prob(i) => values[i],
            PlanOutput::Iqr { p25, p75 } => (values[p75] - values[p25]).max(0.0),
        }));
    }
}

/// Optional execution, memory, transform-error and telemetry overrides for a scan.
///
/// Every `None` leaves the corresponding [`MultiResolutionConfig`] value unchanged.
/// This is an override patch, not a complete execution configuration, so optional
/// settings cannot be cleared back to `None` through it. Adapters parse these options
/// in their native form, then use this one application path so worker, budget,
/// transform-failure and profile semantics stay aligned.
#[derive(Debug, Clone, Default)]
pub struct ScanExecutionOverrides {
    /// Active aggregation budget in bytes.
    pub aggregation_budget_bytes: Option<usize>,
    /// Decoded chunk memory budget in bytes.
    pub decode_budget_bytes: Option<usize>,
    /// Pending compaction-group memory budget in bytes.
    pub compaction_budget_bytes: Option<usize>,
    /// Dedicated aggregation worker count.
    pub aggregation_workers: Option<usize>,
    /// TIFF decode worker count.
    pub decode_workers: Option<usize>,
    /// Concurrent remote range-request worker count.
    pub fetch_workers: Option<usize>,
    /// Whether the scan fails when a valid sample point cannot be transformed.
    pub strict_transforms: Option<bool>,
    /// Counter receiving valid samples dropped by failed transforms.
    pub transform_failure_counter: Option<Arc<std::sync::atomic::AtomicU64>>,
    /// Runtime telemetry collected by the scan.
    pub profile: Option<Arc<crate::run_profile::RunProfile>>,
}

impl ScanExecutionOverrides {
    /// Apply every requested override to `config`; absent fields keep their defaults.
    pub fn apply(&self, config: &mut MultiResolutionConfig) {
        if let Some(bytes) = self.aggregation_budget_bytes {
            config.aggregation_budget_bytes = bytes;
        }
        if let Some(bytes) = self.decode_budget_bytes {
            config.decode_budget_bytes = bytes;
        }
        if let Some(bytes) = self.compaction_budget_bytes {
            config.compaction_budget_bytes = Some(bytes);
        }
        if self.aggregation_workers.is_some() {
            config.aggregation_workers = self.aggregation_workers;
        }
        if let Some(n) = self.decode_workers {
            config.decode_workers = n;
        }
        if let Some(n) = self.fetch_workers {
            config.fetch_workers = n;
        }
        if let Some(strict) = self.strict_transforms {
            config.strict_transforms = strict;
        }
        if let Some(counter) = &self.transform_failure_counter {
            config.transform_failure_counter = Some(Arc::clone(counter));
        }
        if let Some(profile) = &self.profile {
            config.profile = Some(Arc::clone(profile));
        }
    }
}

/// Configuration for multi-resolution aggregation
#[derive(Debug, Clone)]
pub struct MultiResolutionConfig {
    /// Active aggregation budget in bytes (not a whole-process RSS limit).
    /// Includes table capacity and dynamic accumulator state; oversized individual states fail.
    pub aggregation_budget_bytes: usize,
    /// Reject transfer kernels that would ignore a user-specified center-assignment budget.
    pub require_aggregation_budget: bool,
    /// Optional directory for automatically cleaned-up temporary aggregation runs.
    pub spill_directory: Option<std::path::PathBuf>,
    /// Decoded chunk ring and idle pool capacity (minimum 16).
    pub prefetch_chunks: usize,
    /// Bytes of decoded chunk buffers held at once: decoding, queued, being
    /// aggregated, and idle for reuse. Separate from the aggregation budget.
    /// A chunk larger than this is decoded only when no other is held.
    pub decode_budget_bytes: usize,
    /// Optional limit on pending compaction groups, in bytes. Past it, the
    /// groups nearest completion are emitted as individual children. Which
    /// groups this affects depends on chunk batch timing, so compacted output
    /// may differ between runs (never in samples or totals). `None` keeps
    /// compaction deterministic and its memory unbounded.
    pub compaction_budget_bytes: Option<usize>,
    /// Maximum simultaneously decoding workers (dedicated OS threads).
    pub decode_workers: usize,
    /// Kernel (aggregation) worker threads. `None` runs windows on the
    /// caller's ambient Rayon pool, and serially when the caller is itself a
    /// Rayon worker (it may hold locks other tasks on that pool need). `Some(n)`
    /// runs them on a dedicated pool of `n` threads, shared by every stream
    /// configured with the same `n`, from any calling thread.
    ///
    /// From a Rayon worker, prefer `Some(n)`: each kernel wave then costs one
    /// helper-thread spawn instead of running serially. That overhead grows as
    /// a small `aggregation_budget_bytes` shrinks windows and multiplies waves.
    ///
    /// For overlay, `None` uses the caller's ambient Rayon pool while `Some(n)`
    /// uses a dedicated `n`-thread pool (`Some(1)` runs serially). Either way,
    /// cell clipping stays serial when the scan is called from a Rayon worker,
    /// because queuing it there could stall an unrelated query.
    pub aggregation_workers: Option<usize>,
    /// Concurrent HTTP range-request workers for remote tiles.
    pub fetch_workers: usize,
    /// Discrete Global Grid System backend (H3, A5, S2 or HEALPix).
    pub grid: GridKind,
    /// Sorted list of target resolution levels (`0..=15` for H3, `0..=30` for A5 and S2, `0..=29` for HEALPix).
    pub resolutions: Vec<u8>,
    /// 1-indexed raster band to extract.
    pub band: usize,
    /// Optional user-specified NoData override.
    pub custom_nodata: Option<f64>,
    /// Convert stored values to physical values with each band's GDAL
    /// `SCALE`/`OFFSET` before continuous statistics and spectral indices.
    /// NoData is always matched against stored values. Categorical
    /// classes are never scaled.
    /// Invalid scale/offset metadata is rejected when the file is opened,
    /// even when this is `false`.
    pub apply_scale_offset: bool,
    /// Optional spatial bounding box for chunk-level pruning.
    pub bbox: Option<[f64; 4]>,
    /// Sub-pixel super-sampling pattern.
    pub sampling: SamplingPattern,
    /// Optional CRS override string (e.g. `"EPSG:4326"`).
    pub custom_crs: Option<String>,
    /// Optional property whitelist for selective output.
    pub properties: Option<String>,
    /// Optional spectral index formula for multi-band computation.
    pub spectral_formula: Option<SpectralFormula>,
    /// Minimum pixel count threshold for output.
    pub min_count: Option<f64>,
    /// Minimum mean value filter.
    pub min_mean: Option<f64>,
    /// Maximum mean value filter.
    pub max_mean: Option<f64>,
    /// Minimum majority class fraction for categorical filtering.
    pub min_majority_fraction: Option<f64>,
    /// Whether to compact complete sibling groups into parent cells hierarchically.
    pub compact_children: bool,
    /// Which complete groups compaction replaces: all of them (the default), or only
    /// those whose children hold one identical value. Ignored without `compact_children`.
    pub compaction_rule: super::compaction::CompactionRule,
    /// With `compaction_rule` `Identical`: how far apart (absolute, in the raster's
    /// values) a group's continuous values may be and still compact. `0` asks for one
    /// identical value. Not applied to class codes.
    pub compaction_tolerance: f64,
    /// Mosaic overlap resolution strategy.
    pub overlap_rule: OverlapRule,
    /// List of quantile/percentile targets to compute.
    pub quantiles: Vec<QuantileTarget>,
    /// Optional category remapping configuration.
    pub remapper: Option<Arc<CategoryRemapper>>,
    /// Optional shared counter that streams built from this configuration add
    /// their transform failures to (see `transform_failures()` on the
    /// streamers). Lets callers of pipelines that own the streamer, such as
    /// the Parquet and PMTiles exporters, read the count afterwards.
    pub transform_failure_counter: Option<Arc<std::sync::atomic::AtomicU64>>,
    /// Fail the stream with [`crate::error::DggsStreamError::TransformFailures`]
    /// as soon as any valid sample point is dropped by a failed coordinate
    /// transform, instead of skipping it and only counting it.
    pub strict_transforms: bool,
    /// Optional factory resolving raster byte sources through a host file
    /// system (e.g. a database file-system layer). None uses mmap for local
    /// files and the built-in HTTP range client for remote URLs.
    pub remote_source_factory: Option<crate::io::http_range::RemoteSourceFactory>,
    /// Whether cells that received only NoData samples are output (default: omitted).
    pub nodata_policy: NodataPolicy,
    /// Under [`NodataPolicy::Emit`], the value the statistics of an all-NoData cell
    /// take; `None` leaves them NULL.
    pub emit_nodata_value: Option<f64>,
    /// Round floating-point output statistics to this many decimals (at most
    /// [`crate::aggregator::output_policy::MAX_DECIMALS`]); `None` leaves them as computed.
    pub decimals: Option<u8>,
    /// Collect runtime telemetry of the scan into this profile (see
    /// [`crate::run_profile`]). `None` (the default) costs one check per chunk.
    pub profile: Option<Arc<crate::run_profile::RunProfile>>,
    /// How pixels are transferred onto cells: center assignment (the default, the
    /// single-pass horizon kernel), interpolation at cell centers, or an area-weighted
    /// overlay. See [`crate::transfer`].
    pub transfer: crate::transfer::TransferMode,
    /// Cell overlaps shared by the overlay scans of one raster geometry, such as the
    /// time steps of a Zarr cube: the first scan of each block clips its cells, later
    /// ones reuse the overlaps. Share it only between scans of the same grid, tiles,
    /// resolutions and bbox. `None` (the default) clips on every scan.
    pub overlap_cache: Option<Arc<crate::transfer::OverlapCache>>,
    /// Use a compatible reduced COG image for approximate center scans.
    pub auto_overview: bool,
    /// Minimum fraction of selected overlap with valid band data. Overlay only.
    pub valid_coverage_threshold: Option<f64>,
    /// A per-cell histogram of a categorical scan: its classes (pixel values or bins),
    /// the weight of a pixel and the scaling of the result. Set it with
    /// [`Self::set_histogram`], which also picks the transfer mode area weights need.
    /// See [`crate::histogram`].
    pub histogram: Option<crate::histogram::HistogramSpec>,
    /// Stream only this part of the mosaic (see [`super::partition`]). Cells that other
    /// partitions may also hold samples for are emitted as unfiltered partial states for a
    /// later merge, so the stream must be drained with `drain_partitioned_into`.
    /// Incompatible with child compaction.
    pub partition: Option<super::partition::ScanPartition>,
    /// Let a center-assignment scan finish cells by column band when
    /// one tile row of active cells would not fit its aggregation map (default `true`).
    /// Consumers that release output by the published latitude horizon alone, such as
    /// the PMTiles tiler, turn this off: under column bands that horizon stays near the
    /// raster's north edge until the last band, so they would hold almost all output.
    pub column_band_eviction: bool,
}

impl MultiResolutionConfig {
    /// The 1-based bands that a single-band or spectral scan reads.
    pub fn input_bands(&self) -> Vec<usize> {
        match self.spectral_formula {
            Some(formula) => formula.bands(),
            None => vec![self.band],
        }
    }

    /// Default decode worker count for background TIFF decompression.
    pub fn default_decode_workers() -> usize {
        std::thread::available_parallelism()
            .map(|p| (p.get().saturating_sub(2)).clamp(4, 12))
            .unwrap_or(4)
    }

    /// Create a new multi-resolution configuration
    pub fn new(resolutions: Vec<u8>) -> Self {
        Self {
            aggregation_budget_bytes: 64 * 1024 * 1024,
            require_aggregation_budget: false,
            spill_directory: None,
            prefetch_chunks: 16,
            decode_budget_bytes: 256 * 1024 * 1024,
            compaction_budget_bytes: None,
            decode_workers: Self::default_decode_workers(),
            aggregation_workers: None,
            fetch_workers: crate::raster::remote_prefetch::DEFAULT_PREFETCH_WORKERS,
            grid: GridKind::H3,
            resolutions,
            band: 1,
            custom_nodata: None,
            apply_scale_offset: true,
            bbox: None,
            sampling: SamplingPattern::center(),
            custom_crs: None,
            properties: None,
            spectral_formula: None,
            min_count: None,
            min_mean: None,
            max_mean: None,
            min_majority_fraction: None,
            compact_children: false,
            compaction_rule: super::compaction::CompactionRule::Merge,
            compaction_tolerance: 0.0,
            overlap_rule: OverlapRule::default(),
            quantiles: Vec::new(),
            remapper: None,
            transform_failure_counter: None,
            strict_transforms: false,
            remote_source_factory: None,
            nodata_policy: NodataPolicy::Omit,
            emit_nodata_value: None,
            decimals: None,
            profile: None,
            transfer: crate::transfer::TransferMode::Auto,
            overlap_cache: None,
            auto_overview: false,
            valid_coverage_threshold: None,
            histogram: None,
            partition: None,
            column_band_eviction: true,
        }
    }

    /// Create a configuration with the adapters' usual fallback resolution (8)
    /// when `resolutions` is empty.
    pub fn new_or_default(resolutions: Vec<u8>) -> Self {
        Self::new(if resolutions.is_empty() {
            vec![8]
        } else {
            resolutions
        })
    }

    /// Create a single-resolution configuration (convenience constructor)
    pub fn single(resolution: u8) -> Self {
        Self::new(vec![resolution])
    }

    /// Builder helper to select the Discrete Global Grid System (H3, A5, S2 or HEALPix).
    pub fn with_grid(mut self, grid: GridKind) -> Self {
        self.grid = grid;
        self
    }

    /// Builder helper to select the pixel-to-cell transfer mode.
    pub fn with_transfer(mut self, transfer: crate::transfer::TransferMode) -> Self {
        self.transfer = transfer;
        self
    }

    /// How finished cells are turned into output values: the NoData policy and value,
    /// and the decimal rounding.
    pub fn output_policy(&self) -> OutputPolicy {
        OutputPolicy {
            nodata: self.nodata_policy,
            nodata_value: self.emit_nodata_value,
            decimals: self.decimals,
        }
    }

    /// Copy an output policy onto this configuration.
    pub fn apply_output_policy(&mut self, policy: OutputPolicy) {
        self.nodata_policy = policy.nodata;
        self.emit_nodata_value = policy.nodata_value;
        self.decimals = policy.decimals;
    }

    /// Builder form of [`Self::apply_output_policy`].
    pub fn with_output_policy(mut self, policy: OutputPolicy) -> Self {
        self.apply_output_policy(policy);
        self
    }

    /// Whether hierarchical child-to-parent compaction is enabled.
    #[inline(always)]
    pub fn should_compact_children(&self) -> bool {
        self.compact_children
    }

    /// Check whether streaming quantile calculations are enabled
    #[inline(always)]
    pub fn track_quantiles(&self) -> bool {
        !self.quantiles.is_empty()
    }

    /// Validate configuration parameters and invariants.
    ///
    /// Hierarchical compaction (`compact_children`) merges a complete group of fine-resolution
    /// sibling cells into their coarser parent cell. When adjacent resolutions (e.g. [7, 8]) are both requested
    /// and compaction is active, the child resolution (8) would emit parent cells (7) that collide
    /// and duplicate records from the requested parent resolution (7). Therefore, adjacent
    /// resolutions cannot be combined with hierarchical compaction.
    /// Ask for a per-cell histogram. Area weights run the `overlay` transfer mode, so a
    /// scan left on the default mode switches to it; `interpolate` is refused.
    pub fn set_histogram(&mut self, spec: crate::histogram::HistogramSpec) -> Result<()> {
        spec.validate()?;
        self.transfer = spec.transfer_mode(self.transfer)?;
        self.histogram = Some(spec);
        Ok(())
    }

    pub(crate) fn validate_coverage_threshold(&self) -> Result<()> {
        if let Some(t) = self.valid_coverage_threshold {
            if !(0.0..=1.0).contains(&t)
                || !matches!(
                    self.transfer,
                    crate::transfer::TransferMode::Overlay { .. }
                        | crate::transfer::TransferMode::Auto
                )
            {
                return Err(DggsStreamError::InvalidParameter(
                    "valid_coverage_threshold requires overlay and a finite fraction in [0, 1]"
                        .into(),
                ));
            }
            // `auto` falls back to center assignment for these options, which cannot
            // enforce a coverage threshold: refuse instead of dropping the filter.
            if self.transfer.is_auto()
                && (self.spectral_formula.is_some()
                    || !self.sampling.is_single_point()
                    || self.strict_transforms
                    || self.auto_overview)
            {
                return Err(DggsStreamError::InvalidParameter(
                    "valid_coverage_threshold needs overlay, but a spectral formula, \
                     sub-pixel sampling, strict transforms and auto overview force center \
                     assignment; use transfer 'overlay' without them or drop the threshold"
                        .into(),
                ));
            }
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        self.validate_coverage_threshold()?;
        if self.auto_overview && self.partition.is_some() {
            return Err(DggsStreamError::InvalidParameter(
                "overview scans cannot use native chunk partitions".into(),
            ));
        }
        if let Some(spec) = &self.histogram {
            spec.validate()?;
            if spec.transfer_mode(self.transfer)? != self.transfer {
                return Err(DggsStreamError::InvalidParameter(
                    "histogram weight 'area' needs transfer 'overlay'".into(),
                ));
            }
            if self.partition.is_some() {
                return Err(DggsStreamError::InvalidParameter(
                    "a histogram cannot be combined with a partition".into(),
                ));
            }
            if spec.is_binned() && self.remapper.is_some() {
                return Err(DggsStreamError::InvalidParameter(
                    "a binned histogram cannot be combined with a category remap".into(),
                ));
            }
        }
        if self.aggregation_budget_bytes < self.resolutions.len().max(1) * 64 * 1024 {
            return Err(DggsStreamError::InvalidParameter(
                "aggregation budget must provide at least 64 KiB per resolution".into(),
            ));
        }
        if self.prefetch_chunks < 16 || self.decode_workers == 0 {
            return Err(DggsStreamError::InvalidParameter(
                "prefetch_chunks must be >=16 and decode_workers >=1".into(),
            ));
        }
        if self.decode_budget_bytes == 0 || self.compaction_budget_bytes == Some(0) {
            return Err(DggsStreamError::InvalidParameter(
                "decode_budget_bytes and compaction_budget_bytes must be positive".into(),
            ));
        }
        if self.aggregation_workers == Some(0) || self.fetch_workers == 0 {
            return Err(DggsStreamError::InvalidParameter(
                "aggregation_workers and fetch_workers must be >=1".into(),
            ));
        }
        if self.sampling.points.is_empty()
            || self.sampling.points.iter().any(|p| {
                !p.dx.is_finite()
                    || !p.dy.is_finite()
                    || !(0.0..=1.0).contains(&p.dx)
                    || !(0.0..=1.0).contains(&p.dy)
                    || !p.weight.is_finite()
                    || p.weight <= 0.0
            })
        {
            return Err(DggsStreamError::InvalidParameter(
                "samples require finite offsets in [0,1] and positive finite weights".into(),
            ));
        }
        if self.resolutions.is_empty() {
            return Err(DggsStreamError::InvalidParameter(
                "Resolutions list cannot be empty".to_string(),
            ));
        }
        if let Some(decimals) = self.decimals {
            let max = crate::aggregator::output_policy::MAX_DECIMALS;
            if decimals > max {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "decimals must be between 0 and {max}, got {decimals}"
                )));
            }
        }
        if self.emit_nodata_value.is_some_and(|v| !v.is_finite()) {
            return Err(DggsStreamError::InvalidParameter(
                "emit_nodata_value must be finite; leave it unset for NULL".into(),
            ));
        }
        if self.nodata_policy == NodataPolicy::Emit {
            if self.should_compact_children() {
                return Err(DggsStreamError::InvalidParameter(
                    "nodata_policy 'emit' cannot be combined with compaction: a parent of \
                     empty and non-empty children has no single NoData state"
                        .into(),
                ));
            }
            if self.min_count.is_some_and(|c| c > 0.0) {
                return Err(DggsStreamError::InvalidParameter(
                    "nodata_policy 'emit' cannot be combined with min_count: all-NoData \
                     cells have count 0"
                        .into(),
                ));
            }
            if self
                .remapper
                .as_ref()
                .is_some_and(|r| r.targets(super::categorical::NODATA_CLASS))
            {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "nodata_policy 'emit' reserves class {} for NoData pixels; remap to \
                     another class",
                    super::categorical::NODATA_CLASS
                )));
            }
        }
        let max_res = self.grid.max_resolution();
        let grid_label = self.grid.label();
        let unique: std::collections::HashSet<_> = self.resolutions.iter().collect();
        if unique.len() != self.resolutions.len() {
            return Err(DggsStreamError::InvalidParameter(format!(
                "duplicate {grid_label} resolutions"
            )));
        }
        for &r in &self.resolutions {
            if r > max_res {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "Invalid {grid_label} resolution: {}",
                    r
                )));
            }
        }
        if self.partition.is_some() && self.should_compact_children() {
            return Err(DggsStreamError::InvalidParameter(format!(
                "partitioned scans cannot compact {grid_label} children: sibling groups may span partitions; \
                 compact after merging the partials"
            )));
        }
        if !(self.compaction_tolerance.is_finite() && self.compaction_tolerance >= 0.0) {
            return Err(DggsStreamError::InvalidParameter(format!(
                "compaction_tolerance must be a finite value >= 0, got {}",
                self.compaction_tolerance
            )));
        }
        if self.compaction_tolerance > 0.0
            && !(self.should_compact_children()
                && self.compaction_rule == super::compaction::CompactionRule::Identical)
        {
            return Err(DggsStreamError::InvalidParameter(
                "compaction_tolerance needs compact 'identical'".into(),
            ));
        }
        if self.should_compact_children() {
            let requested: std::collections::HashSet<u8> =
                self.resolutions.iter().copied().collect();
            if let Some(&child) = self
                .resolutions
                .iter()
                .find(|&&res| res > 0 && requested.contains(&(res - 1)))
            {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "compact output cannot combine {grid_label} resolutions {} and {}: compaction would emit duplicate parent cells",
                    child - 1,
                    child
                )));
            }
        }
        Ok(())
    }
}

impl Default for MultiResolutionConfig {
    fn default() -> Self {
        Self::new(vec![8])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_config_defaults() {
        let cfg = MultiResolutionConfig::default();
        assert_eq!(cfg.resolutions, vec![8]);
        assert_eq!(cfg.quantiles.len(), 0);
        assert!(cfg.spectral_formula.is_none());
    }

    #[test]
    fn resolution_fallback_and_output_policy_are_shared() {
        assert_eq!(
            MultiResolutionConfig::new_or_default(Vec::new()).resolutions,
            vec![8]
        );
        assert_eq!(
            MultiResolutionConfig::new_or_default(vec![3, 5]).resolutions,
            vec![3, 5]
        );

        let policy = OutputPolicy {
            nodata: NodataPolicy::Emit,
            nodata_value: Some(-1.0),
            decimals: Some(2),
        };
        let cfg = MultiResolutionConfig::default().with_output_policy(policy);
        assert_eq!(cfg.output_policy(), policy);
    }

    #[test]
    fn scan_execution_overrides_leave_unset_fields_and_apply_requested_fields() {
        let mut cfg = MultiResolutionConfig::default();
        let defaults = (
            cfg.aggregation_budget_bytes,
            cfg.decode_budget_bytes,
            cfg.compaction_budget_bytes,
            cfg.aggregation_workers,
            cfg.decode_workers,
            cfg.fetch_workers,
            cfg.strict_transforms,
        );
        ScanExecutionOverrides::default().apply(&mut cfg);
        assert_eq!(
            (
                cfg.aggregation_budget_bytes,
                cfg.decode_budget_bytes,
                cfg.compaction_budget_bytes,
                cfg.aggregation_workers,
                cfg.decode_workers,
                cfg.fetch_workers,
                cfg.strict_transforms,
            ),
            defaults
        );

        let failures = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let profile = crate::run_profile::RunProfile::new();
        ScanExecutionOverrides {
            aggregation_budget_bytes: Some(1024),
            decode_budget_bytes: Some(2048),
            compaction_budget_bytes: Some(4096),
            aggregation_workers: Some(3),
            decode_workers: Some(2),
            fetch_workers: Some(5),
            strict_transforms: Some(true),
            transform_failure_counter: Some(Arc::clone(&failures)),
            profile: Some(Arc::clone(&profile)),
        }
        .apply(&mut cfg);
        assert_eq!(cfg.aggregation_budget_bytes, 1024);
        assert_eq!(cfg.decode_budget_bytes, 2048);
        assert_eq!(cfg.compaction_budget_bytes, Some(4096));
        assert_eq!(cfg.aggregation_workers, Some(3));
        assert_eq!(cfg.decode_workers, 2);
        assert_eq!(cfg.fetch_workers, 5);
        assert!(cfg.strict_transforms);
        assert!(Arc::ptr_eq(
            cfg.transform_failure_counter.as_ref().unwrap(),
            &failures
        ));
        assert!(Arc::ptr_eq(cfg.profile.as_ref().unwrap(), &profile));
    }

    #[test]
    fn auto_transfer_refuses_a_coverage_threshold_it_cannot_enforce() {
        let mut cfg = MultiResolutionConfig {
            transfer: crate::transfer::TransferMode::Auto,
            valid_coverage_threshold: Some(1.0),
            ..Default::default()
        };
        cfg.validate().expect("auto can resolve to overlay");
        cfg.sampling = SamplingPattern::nine_point();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("valid_coverage_threshold"), "{err}");
    }

    #[test]
    fn test_quantile_target() {
        let qt = QuantileTarget::Percentile(0.9, "p90".into());
        assert_eq!(qt.column_name(), "p90");
        let iqr = QuantileTarget::Iqr("iqr".into());
        assert_eq!(iqr.column_name(), "iqr");
    }
}
