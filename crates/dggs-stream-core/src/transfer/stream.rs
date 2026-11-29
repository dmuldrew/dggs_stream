//! The streaming driver of the `interpolate` and `overlay` transfer modes.

mod accumulators;
mod edges;
mod ground_area;
mod planning;
pub use accumulators::{Filters, TransferAccumulator};
pub(crate) use ground_area::ground_area_overlay_tile;
pub use ground_area::scan_ground_area_overlay;

use rayon::prelude::*;
use rustc_hash::FxHashSet;
use std::collections::{HashMap, VecDeque};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::aggregator::multi_horizon::coordinates::is_point_in_bbox;
use crate::aggregator::multi_horizon::MultiResolutionConfig;
use crate::aggregator::output_policy::NodataPolicy;
use crate::aggregator::remap::CategoryRemapper;
use crate::aggregator::sampling::{CellPolygonSampler, SamplingPattern};
use crate::crs::transformer::CrsTransformer;
use crate::error::{DggsStreamError, Result};
use crate::grid::{wrap_lon_180, GridKind, PolygonFill};
use crate::raster::mosaic::{MosaicReader, TileDescriptor};
use crate::raster::prefetch::PrefetchedChunkReader;
use crate::scalar_ops::{
    grid_polygon_to_cells_wkb_into, ContainmentMode, PolygonToCellsError,
    H3_POLYGON_TO_CELLS_MAX_CELLS,
};
use planning::{
    interpolate_margins, interpolate_reach, pad_block_extent, partition_blocks,
    plan_run_chunk_misses, plan_tile, prune_blocks_to_bbox, raw_block_extent,
};

use super::clip::{merge_overlapping_runs, visit_overlap_spans_into, ClipScratch, PixelRun};
use super::interp::{interpolate, Interpolation};
use super::window::{chunk_is_absent, BandSelection, ChunkCache, RowWindow};
use super::{TransferMode, COARSE_CELL_DIAMETER_KM};

/// Values of one window: enough for wide rasters without holding much more than a
/// chunk band.
const MAX_WINDOW_VALUES: usize = 4 << 20;
/// Cap expanded native chunk-row windows so very tall strips do not widen blocks indefinitely.
pub(super) const MAX_NATIVE_CHUNK_ROW_WINDOW: u32 = 1024;
/// Cells listed per block, so the cell list stays small next to the window.
const TARGET_BLOCK_CELLS: f64 = 150_000.0;
// Limit the speculative overlap lists to 128 × 1024 `OverlapRun`s (16 bytes each).
// Leave room for irregular shapes around the estimated mean cell area.
const OVERLAP_BATCH_CELLS: usize = 128;
const MAX_PREPARED_OVERLAPS: usize = 1024;
const MAX_MEAN_PIXELS_PER_CELL: f64 = 512.0;
/// Batch size and threshold for end-to-end parallel clip + accumulate workers.
pub(super) const DIRECT_BATCH_CELLS: usize = 4096;
pub(super) const MIN_PARALLEL_DIRECT_CELLS: usize = 16;
const MIN_PARALLEL_INTERPOLATE_CELLS: usize = 64;
/// Shortest unit-weight run routed through the vectorized slice accumulator;
/// shorter runs are cheaper pixel by pixel.
const MIN_SIMD_RUN: usize = 4;

/// Widest rectangle handed to a polygon fill, in degrees of longitude: fills read a
/// polygon's edges as the short way round, so wide boxes are cut into slices.
const MAX_FILL_LON_SPAN: f64 = 60.0;

/// Unpadded WGS84 extent computed once per `(tile, rows, cols)` pixel block.
#[derive(Debug, Clone)]
pub(super) struct RawBlockExtent {
    centre_lon: f64,
    west: f64,
    east: f64,
    south: f64,
    north: f64,
    full_lon: bool,
}

/// A rectangle of pixels of one tile, processed once across all resolutions.
#[derive(Debug, Clone)]
struct Block {
    tile: usize,
    rows: Range<u32>,
    cols: Range<u32>,
    /// Unpadded WGS84 extent of this pixel block; `None` if no sample point mapped.
    extent: Option<RawBlockExtent>,
    /// The last block of its tile.
    last_of_tile: bool,
}

/// A cell an overlay has started and not finished.
struct Pending<A> {
    acc: A,
    /// Whether any pixel (valid or not) overlapped it.
    touched: bool,
    /// Exclusive end row in `last_tile`, once the cell has been located on that tile.
    end_row: Option<i64>,
    /// The last tile whose footprint the cell may overlap.
    last_tile: usize,
}

#[derive(Default)]
struct BandCoverage {
    valid_area: Vec<f64>,
    covered_area: f64,
}

struct CoverageFilter {
    minimum: f64,
    cells: Vec<HashMap<u64, BandCoverage>>,
}

pub(super) enum OverlapParallelism {
    Serial,
    Ambient,
    Dedicated(Arc<rayon::ThreadPool>),
}

impl OverlapParallelism {
    pub(super) fn from_workers(workers: Option<usize>) -> Result<Self> {
        Ok(match workers {
            Some(1) => Self::Serial,
            Some(n) => Self::Dedicated(
                crate::aggregator::multi_horizon::controller::shared_aggregation_pool(n)?,
            ),
            None => Self::Ambient,
        })
    }

    #[inline]
    pub(super) fn should_run_parallel(&self, len: usize, min_len: usize) -> bool {
        len >= min_len && rayon::current_thread_index().is_none() && !matches!(self, Self::Serial)
    }

    #[inline]
    pub(super) fn install(&self, f: impl FnOnce() + Send) {
        match self {
            Self::Dedicated(pool) => pool.install(f),
            Self::Ambient => f(),
            Self::Serial => unreachable!(),
        }
    }
}

/// Streams `(resolution, cell, accumulator)` for the `interpolate` and `overlay` modes.
pub struct TransferStream<A: TransferAccumulator> {
    mosaic: Arc<MosaicReader>,
    grid: GridKind,
    resolutions: Vec<u8>,
    /// Index of the finest resolution when rolling up strictly nested `overlay` grids.
    nested_rollup_finest: Option<usize>,
    mode: TransferMode,
    sampling: SamplingPattern,
    overlap_parallelism: OverlapParallelism,
    selection: BandSelection,
    bands: Vec<usize>,
    emit_nodata: bool,
    bbox: Option<[f64; 4]>,
    track_quantiles: bool,
    filters: Filters,
    coverage_filter: Option<CoverageFilter>,
    remapper: Option<Arc<CategoryRemapper>>,
    /// Bins of a binned histogram scan: a value's class is the index of its bin.
    histogram_bins: Option<Arc<crate::histogram::HistogramBins>>,
    blocks: Vec<Block>,
    /// `horizon[i]`: the northernmost latitude any cell of blocks `i..` can reach.
    horizon: Vec<f64>,
    next_block: usize,
    decode_workers: usize,
    fetch_workers: usize,
    prefetch_chunks: usize,
    decode_budget_bytes: usize,
    prefetcher: Option<PrefetchedChunkReader>,
    prefetch_run_end: usize,
    cache: ChunkCache,
    cache_tile: usize,
    pending: Vec<HashMap<u64, Pending<A>>>,
    output: VecDeque<(u8, u64, A)>,
    transform_failures: u64,
    /// Set when a block fails, so later reads cannot mistake the failed scan for EOF.
    failure: Option<String>,
    failure_counter: Option<Arc<AtomicU64>>,
    strict_transforms: bool,
    /// Runtime telemetry, updated once per block.
    profile: Option<Arc<crate::run_profile::RunProfile>>,
    /// Worker batches run, and cells those workers handed back to the serial
    /// reducer, so tests can tell the parallel path from the serial one.
    #[cfg(test)]
    overlap_batches: usize,
    #[cfg(test)]
    overlap_retries: usize,
    /// Overlay clipping passes (one per block and clipped resolution).
    #[cfg(test)]
    overlay_passes: usize,
}

impl<A: TransferAccumulator> TransferStream<A> {
    /// A stream over `mosaic` for the non-default `config.transfer`.
    pub fn new(mosaic: Arc<MosaicReader>, config: &MultiResolutionConfig) -> Result<Self> {
        Self::new_bands(mosaic, config, vec![config.band])
    }

    pub(crate) fn new_bands(
        mosaic: Arc<MosaicReader>,
        config: &MultiResolutionConfig,
        bands: Vec<usize>,
    ) -> Result<Self> {
        Self::build(mosaic, config, bands, false)
    }

    fn build(
        mosaic: Arc<MosaicReader>,
        config: &MultiResolutionConfig,
        bands: Vec<usize>,
        partial_overlay: bool,
    ) -> Result<Self> {
        config.validate_coverage_threshold()?;
        let mode = config.transfer;
        let histogram_bins = config
            .histogram
            .as_ref()
            .filter(|spec| A::CATEGORICAL && spec.is_binned())
            .map(|spec| Arc::new(spec.bins.clone()));
        let invalid = |message: &str| {
            Err(DggsStreamError::InvalidParameter(format!(
                "transfer '{}' {message}",
                mode.as_str()
            )))
        };
        match mode {
            TransferMode::AssignCenters => {
                return invalid("is the default scan, not a transfer stream")
            }
            TransferMode::Auto => {
                return invalid("must be resolved before opening a transfer stream")
            }
            TransferMode::Interpolate(method)
                if A::CATEGORICAL && method != Interpolation::Nearest =>
            {
                return invalid(
                    "of class codes needs interpolation 'nearest': classes cannot be \
                     interpolated",
                )
            }
            _ => {}
        }
        if config.partition.is_some() && !partial_overlay {
            return invalid("cannot be combined with a partitioned scan");
        }
        if config.should_compact_h3_children() {
            return invalid("cannot be combined with compaction");
        }
        if config.spectral_formula.is_some() {
            return invalid("cannot be combined with a spectral formula");
        }
        if config.sampling.points.is_empty()
            || config.sampling.points.iter().any(|p| {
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
        if matches!(mode, TransferMode::Overlay { .. }) && !config.sampling.is_single_point() {
            return invalid("replaces sub-pixel sampling: leave sampling at 'center'");
        }
        let sampling = config.sampling.normalized();
        if let (TransferMode::Interpolate(method), Some(&coarsest_res)) =
            (mode, config.resolutions.iter().min())
        {
            // A stencil reaching past the rows a block's window can hold would lose its
            // outer samples and report partial counts, so refuse it instead.
            for tile in &mosaic.tiles {
                let reach = interpolate_reach(
                    tile,
                    config.grid,
                    coarsest_res,
                    method,
                    &sampling,
                    bands.len(),
                );
                if reach.needed_rows > reach.rows {
                    return invalid(&format!(
                        "with sub-cell sampling reaches {} rows beyond a block at resolution {coarsest_res}, more than \
                         the {}-row window margin of this {}-pixel-wide raster allows: use a \
                         finer resolution, transfer='overlay', or sampling='center'",
                        reach.needed_rows,
                        reach.rows,
                        tile.reader.metadata.width
                    ));
                }
            }
        }
        let allow_chunk_row_window = matches!(
            mode,
            TransferMode::Overlay {
                mass_preserve: false,
                ..
            }
        );
        let grid = config.grid;
        let resolutions = config.resolutions.clone();
        let mut blocks = Vec::new();
        if !resolutions.is_empty() {
            let finest_res = resolutions.iter().copied().max().unwrap_or(0);
            let coarsest_res = resolutions.iter().copied().min().unwrap_or(0);
            let any_coarse = resolutions
                .iter()
                .any(|&r| grid.spec().max_cell_diameter_km(r) > COARSE_CELL_DIAMETER_KM);
            for (tile_idx, tile) in mosaic.tiles.iter().enumerate() {
                plan_tile(
                    grid,
                    mode,
                    finest_res,
                    coarsest_res,
                    &sampling,
                    any_coarse,
                    tile_idx,
                    tile,
                    bands.len(),
                    allow_chunk_row_window,
                    &mut blocks,
                );
            }
            if let Some(bbox) = config.bbox {
                blocks = prune_blocks_to_bbox(&mosaic, bbox, blocks);
            }
            if partial_overlay {
                let partition = config.partition.as_ref().expect("partitioned overlay");
                partition.validate_for(&mosaic)?;
                blocks = partition_blocks(&mosaic, partition, blocks);
            }
            let mut seen_tiles = vec![false; mosaic.tiles.len()];
            for block in blocks.iter_mut().rev() {
                if !seen_tiles[block.tile] {
                    block.last_of_tile = true;
                    seen_tiles[block.tile] = true;
                } else {
                    block.last_of_tile = false;
                }
            }
            for block in &mut blocks {
                block.extent =
                    raw_block_extent(&mosaic.tiles[block.tile], &block.rows, &block.cols);
            }
        }
        let overlay = matches!(mode, TransferMode::Overlay { .. });
        // Everything a later block can still emit lies south of this latitude.
        let mut horizon = vec![f64::NEG_INFINITY; blocks.len() + 1];
        for i in (0..blocks.len()).rev() {
            let reach = match &blocks[i].extent {
                Some(extent) => resolutions
                    .iter()
                    .map(|&res| {
                        pad_block_extent(extent, grid, res, overlay)[3]
                            + grid.spec().max_cell_radius_deg(res)
                    })
                    .fold(f64::NEG_INFINITY, f64::max),
                None => f64::NEG_INFINITY,
            };
            horizon[i] = horizon[i + 1].max(reach);
        }
        let res_count = resolutions.len();
        let nested_rollup_finest = (res_count > 1
            && super::nested_overlay_rollup(grid, mode, A::CATEGORICAL)
            && A::NESTED_ROLLUP
            && A::SUPPORTS_MERGE
            && !resolutions
                .iter()
                .any(|&r| grid.spec().max_cell_diameter_km(r) > COARSE_CELL_DIAMETER_KM))
        .then(|| {
            let mut sorted = resolutions.clone();
            sorted.sort_unstable();
            let all_distinct = sorted.windows(2).all(|w| w[0] != w[1]);
            all_distinct.then(|| {
                resolutions
                    .iter()
                    .enumerate()
                    .max_by_key(|&(_, &r)| r)
                    .map(|(idx, _)| idx)
            })
        })
        .flatten()
        .flatten();
        Ok(Self {
            mosaic,
            grid,
            resolutions,
            nested_rollup_finest,
            mode,
            sampling,
            bands,
            overlap_parallelism: OverlapParallelism::from_workers(config.aggregation_workers)?,
            selection: BandSelection {
                band: config.band,
                nodata: config.custom_nodata,
                // Classes are stored values; bins are in calibrated units.
                apply_scale_offset: config.apply_scale_offset
                    && (!A::CATEGORICAL || histogram_bins.is_some()),
            },
            emit_nodata: config.nodata_policy == NodataPolicy::Emit,
            bbox: config.bbox,
            track_quantiles: config.track_quantiles(),
            coverage_filter: match mode {
                TransferMode::Overlay {
                    mass_preserve: false,
                    ..
                } => config
                    .valid_coverage_threshold
                    .filter(|_| !partial_overlay)
                    .filter(|&t| t > 0.0)
                    .map(|minimum| CoverageFilter {
                        minimum,
                        cells: (0..res_count).map(|_| HashMap::new()).collect(),
                    }),
                _ => None,
            },
            filters: Filters {
                min_count: config.min_count,
                min_mean: config.min_mean,
                max_mean: config.max_mean,
                min_majority_fraction: config.min_majority_fraction,
            },
            remapper: config.remapper.clone(),
            histogram_bins,
            blocks,
            horizon,
            next_block: 0,
            decode_workers: config.decode_workers,
            fetch_workers: config.fetch_workers,
            prefetch_chunks: config.prefetch_chunks,
            decode_budget_bytes: config.decode_budget_bytes,
            prefetcher: None,
            prefetch_run_end: 0,
            cache: ChunkCache::default(),
            cache_tile: usize::MAX,
            pending: (0..res_count).map(|_| HashMap::new()).collect(),
            output: VecDeque::new(),
            transform_failures: 0,
            failure: None,
            failure_counter: config.transform_failure_counter.clone(),
            strict_transforms: config.strict_transforms,
            profile: config.profile.clone(),
            #[cfg(test)]
            overlap_batches: 0,
            #[cfg(test)]
            overlap_retries: 0,
            #[cfg(test)]
            overlay_passes: 0,
        })
    }

    /// Whether every cell has been drained.
    pub fn is_finished(&self) -> bool {
        self.next_block >= self.blocks.len() && self.output.is_empty()
    }

    /// Every cell not yet drained lies south of this latitude (`-inf` once finished).
    pub fn current_lat_horizon(&self) -> f64 {
        if !self.output.is_empty() || self.pending.iter().any(|m| !m.is_empty()) {
            // Cells already built may lie north of the remaining blocks.
            return f64::INFINITY;
        }
        self.horizon[self.next_block.min(self.blocks.len())]
    }

    /// Cells whose position could not be taken through the raster's CRS.
    pub fn transform_failures(&self) -> u64 {
        self.transform_failures
    }

    /// Process blocks until at least `min_rows` finished cells wait to be drained, or
    /// every block is processed.
    pub fn advance_until_completed(&mut self, min_rows: usize) -> Result<()> {
        self.check_failed()?;
        while self.output.len() < min_rows && self.next_block < self.blocks.len() {
            self.process_next()?;
        }
        Ok(())
    }

    /// Hand up to `max_rows` finished cells to `consumer`; `0` means the end.
    pub fn drain_into(
        &mut self,
        max_rows: usize,
        mut consumer: impl FnMut(usize, u8, u64, A),
    ) -> Result<usize> {
        self.check_failed()?;
        let mut drained = 0;
        while drained < max_rows {
            if let Some((resolution, cell, acc)) = self.output.pop_front() {
                consumer(drained, resolution, cell, acc);
                drained += 1;
                continue;
            }
            if self.next_block >= self.blocks.len() {
                break;
            }
            self.process_next()?;
        }
        Ok(drained)
    }

    fn check_failed(&self) -> Result<()> {
        match &self.failure {
            Some(reason) => Err(DggsStreamError::StreamFailed(reason.clone())),
            None => Ok(()),
        }
    }

    /// Process the next block. A failure is latched: the block is already passed, so
    /// resuming would silently drop its contribution.
    fn process_next(&mut self) -> Result<()> {
        let block_idx = self.next_block;
        let block = self.blocks[block_idx].clone();
        self.next_block += 1;
        let result = self.process(block_idx, &block);
        if let Err(e) = &result {
            self.failure = Some(e.to_string());
        }
        result
    }

    fn record_failures(&mut self, failures: u64) -> Result<()> {
        if failures == 0 {
            return Ok(());
        }
        self.transform_failures += failures;
        if let Some(profile) = &self.profile {
            profile.count(crate::run_profile::Counter::TransformFailures, failures);
        }
        if let Some(counter) = &self.failure_counter {
            counter.fetch_add(failures, Ordering::Relaxed);
        }
        if self.strict_transforms {
            return Err(DggsStreamError::TransformFailures(self.transform_failures));
        }
        Ok(())
    }

    /// Read a window of `tile`, timed as decoding when no background prefetcher is running.
    fn load_window(
        &mut self,
        tile: &TileDescriptor,
        rows: Range<u32>,
        cols: Range<u32>,
    ) -> Result<RowWindow> {
        use crate::run_profile::{Phase, PhaseTimer};
        let timer = self
            .prefetcher
            .is_none()
            .then(|| self.profile.as_ref().map(|_| PhaseTimer::start()))
            .flatten();
        let window = RowWindow::load_bands(
            tile,
            &self.bands,
            self.selection,
            rows,
            cols,
            &mut self.cache,
            self.prefetcher.as_ref(),
            self.profile.as_deref(),
        )?;
        if let (Some(profile), Some(timer)) = (&self.profile, timer) {
            timer.stop(profile, Phase::Decode);
        }
        Ok(window)
    }

    fn process(&mut self, block_idx: usize, block: &Block) -> Result<()> {
        use crate::run_profile::{Counter, Phase, PhaseTimer};
        let timer = self.profile.as_ref().map(|_| PhaseTimer::start());
        let outcome = self.process_block(block_idx, block);
        if let (Some(profile), Some(timer)) = (&self.profile, timer) {
            // The block's time, window reading included, is the transfer kernel's.
            timer.stop(profile, Phase::Kernel);
            profile.count(Counter::Windows, 1);
            profile.count(
                Counter::PixelsRead,
                block.rows.len() as u64 * block.cols.len() as u64,
            );
        }
        outcome
    }

    fn process_block(&mut self, block_idx: usize, block: &Block) -> Result<()> {
        if block_idx >= self.prefetch_run_end || self.cache_tile != block.tile {
            self.cache.clear_and_recycle(self.prefetcher.as_ref());
            self.prefetcher = None;
            self.cache_tile = block.tile;
            let run_end = block_idx
                + self.blocks[block_idx..]
                    .iter()
                    .take_while(|b| b.tile == block.tile)
                    .count();
            let tile = &self.mosaic.tiles[block.tile];
            let coarsest_res = self.resolutions.iter().copied().min().unwrap_or(0);
            let (misses, blocks_covered) = plan_run_chunk_misses(
                tile,
                &self.blocks[block_idx..run_end],
                &self.bands,
                self.mode,
                self.grid,
                coarsest_res,
                &self.sampling,
            );
            self.prefetch_run_end = block_idx + blocks_covered;
            if !misses.is_empty()
                && (tile.reader.is_remote() || (self.decode_workers > 1 && misses.len() > 2))
            {
                let chunk_bytes = tile.reader.decoded_chunk_bytes().max(1);
                let budget_chunks = (self.decode_budget_bytes / chunk_bytes).max(16);
                let target_lookahead = (tile.reader.chunk_layout.chunks_across as usize)
                    .max(self.prefetch_chunks)
                    .max(self.decode_workers * 4)
                    .min(512);
                let queue_cap = target_lookahead
                    .min(budget_chunks)
                    .min(misses.len())
                    .max(16);
                self.prefetcher = Some(PrefetchedChunkReader::spawn_with_profile(
                    tile.reader.clone(),
                    misses,
                    queue_cap,
                    self.decode_workers,
                    self.fetch_workers,
                    self.profile.clone(),
                ));
            }
        }
        match &block.extent {
            None => self.record_failures(1)?,
            Some(extent) => {
                let mosaic = Arc::clone(&self.mosaic);
                let tile = &mosaic.tiles[block.tile];
                match self.mode {
                    TransferMode::Interpolate(method) => {
                        let coarsest_res = self.resolutions.iter().copied().min().unwrap_or(0);
                        let (row_margin, col_margin) = interpolate_margins(
                            tile,
                            self.grid,
                            coarsest_res,
                            method,
                            &self.sampling,
                            self.bands.len(),
                        );
                        let rows = block.rows.start.saturating_sub(row_margin)
                            ..block.rows.end.saturating_add(row_margin);
                        let cols = block.cols.start.saturating_sub(col_margin)
                            ..block
                                .cols
                                .end
                                .saturating_add(col_margin)
                                .min(tile.reader.metadata.width);
                        let window = self.load_window(tile, rows, cols)?;
                        for res_idx in 0..self.resolutions.len() {
                            let res = self.resolutions[res_idx];
                            let bbox = pad_block_extent(extent, self.grid, res, false);
                            self.interpolate_block_for_res(res, block, bbox, &window, method)?;
                        }
                    }
                    TransferMode::Overlay {
                        weighted,
                        mass_preserve,
                    } => {
                        let window =
                            self.load_window(tile, block.rows.clone(), block.cols.clone())?;
                        if let Some(finest_idx) = self.nested_rollup_finest {
                            let res = self.resolutions[finest_idx];
                            let bbox = pad_block_extent(extent, self.grid, res, true);
                            self.overlay_block_for_res(
                                finest_idx,
                                block,
                                bbox,
                                &window,
                                weighted,
                                mass_preserve,
                            )?;
                        } else {
                            for res_idx in 0..self.resolutions.len() {
                                let res = self.resolutions[res_idx];
                                let bbox = pad_block_extent(extent, self.grid, res, true);
                                self.overlay_block_for_res(
                                    res_idx,
                                    block,
                                    bbox,
                                    &window,
                                    weighted,
                                    mass_preserve,
                                )?;
                            }
                        }
                    }
                    TransferMode::AssignCenters | TransferMode::Auto => {}
                }
            }
        }
        self.finish_cells(block);
        Ok(())
    }

    /// The class a value stands for after remapping, or the value itself.
    fn mapped(
        bins: Option<&crate::histogram::HistogramBins>,
        remapper: Option<&CategoryRemapper>,
        value: f64,
    ) -> Option<f64> {
        if let Some(bins) = bins {
            return bins.bin_of(value).map(|bin| bin as f64);
        }
        match remapper {
            Some(remapper) if A::CATEGORICAL => {
                remapper.remap(value.round() as i64).map(|c| c as f64)
            }
            _ => Some(value),
        }
    }

    fn interpolate_block_for_res(
        &mut self,
        resolution: u8,
        block: &Block,
        bbox: [f64; 4],
        window: &RowWindow,
        method: Interpolation,
    ) -> Result<()> {
        let mosaic = Arc::clone(&self.mosaic);
        let tile = &mosaic.tiles[block.tile];
        let cells = cells_in_bbox(
            self.grid,
            bbox,
            resolution,
            ContainmentMode::ContainsCentroid,
        )?;
        let periodic_lon = periodic_longitude_bounds(tile).is_some();
        let histogram_bins_arc = self.histogram_bins.clone();
        let remapper_arc = self.remapper.clone();
        let ctx = InterpBlockCtx {
            grid: self.grid,
            mosaic: &mosaic,
            tile,
            tile_idx: block.tile,
            window,
            method,
            sampling: &self.sampling,
            periodic_lon,
            rows: block.rows.clone(),
            cols: block.cols.clone(),
            track_quantiles: self.track_quantiles,
            emit_nodata: self.emit_nodata,
            bbox: self.bbox,
            filters: self.filters,
            histogram_bins: histogram_bins_arc.as_deref(),
            remapper: remapper_arc.as_deref(),
        };
        let mut failures = 0;
        let output = &mut self.output;
        let mut apply_outcome = |cell: u64, outcome: InterpOutcome<A>| match outcome {
            InterpOutcome::Skip => {}
            InterpOutcome::Failed => failures += 1,
            InterpOutcome::Emit(acc) => output.push_back((resolution, cell, acc)),
        };

        if self
            .overlap_parallelism
            .should_run_parallel(cells.len(), MIN_PARALLEL_INTERPOLATE_CELLS)
        {
            let mut outcomes: Vec<InterpOutcome<A>> = Vec::new();
            for batch in cells.chunks(DIRECT_BATCH_CELLS) {
                #[cfg(test)]
                {
                    self.overlap_batches += 1;
                }
                outcomes.resize_with(batch.len(), InterpOutcome::default);
                self.overlap_parallelism.install(|| {
                    outcomes.par_iter_mut().zip(batch).for_each(|(out, &cell)| {
                        *out = interpolate_cell(cell, &ctx);
                    });
                });
                for (&cell, outcome) in batch.iter().zip(outcomes.drain(..)) {
                    apply_outcome(cell, outcome);
                }
            }
        } else {
            for &cell in &cells {
                apply_outcome(cell, interpolate_cell(cell, &ctx));
            }
        }
        self.record_failures(failures)
    }

    fn overlay_block_for_res(
        &mut self,
        res_idx: usize,
        block: &Block,
        bbox: [f64; 4],
        window: &RowWindow,
        weighted: bool,
        mass_preserve: bool,
    ) -> Result<()> {
        #[cfg(test)]
        {
            self.overlay_passes += 1;
        }
        let resolution = self.resolutions[res_idx];
        let mosaic = Arc::clone(&self.mosaic);
        let tile = &mosaic.tiles[block.tile];
        let width = i64::from(window.width());
        let rows = (i64::from(block.rows.start), i64::from(block.rows.end));
        let band_width = window.width() as usize;
        let cells = cells_in_bbox(self.grid, bbox, resolution, ContainmentMode::Covers)?;
        let several_tiles = mosaic.tiles.len() > 1;
        let gt = &tile.reader.metadata.geotransform;

        // Ordinary overlay reuses this buffer per cell. Conservation needs a second pass.
        let mut overlaps: Vec<OverlapRun> = Vec::new();
        let mut clip_scratch = ClipScratch::default();
        let mut totals = if mass_preserve {
            vec![0.0f64; band_width * block.rows.len()]
        } else {
            Vec::new()
        };
        let mut cell_ends = Vec::new();
        let longitude_bounds = periodic_longitude_bounds(tile);
        let mut failures = 0;
        // Cells this large are assigned whole pixels by centre (see below).
        let coarse = self.grid.spec().max_cell_diameter_km(resolution) > COARSE_CELL_DIAMETER_KM;
        // The cell holding each pixel centre of the block, built when first needed.
        let mut pixel_cells: Option<Vec<Option<u64>>> = None;
        let owners_of_block = || {
            let mut owners = Vec::with_capacity(band_width * block.rows.len());
            for r in rows.0..rows.1 {
                for c in 0..width {
                    let (x, y) = gt.pixel_to_coord(c as f64 + 0.5, r as f64 + 0.5);
                    owners.push(tile.crs_transformer.transform_point(x, y).ok().and_then(
                        |(lon, lat)| self.grid.cell_at(lat, wrap_lon_180(lon), resolution),
                    ));
                }
            }
            owners
        };

        let band_count = self.bands.len();
        let track_quantiles = self.track_quantiles;
        let grid = self.grid;
        let bbox_filter = self.bbox;
        let histogram_bins_arc = self.histogram_bins.clone();
        let remapper_arc = self.remapper.clone();
        let histogram_bins = histogram_bins_arc.as_deref();
        let remapper = remapper_arc.as_deref();
        let emit_nodata = self.emit_nodata;
        let mut selected = (!(!mass_preserve && !coarse && A::SUPPORTS_MERGE)
            && (bbox_filter.is_some() || several_tiles))
            .then(|| vec![None; band_width * block.rows.len()]);
        // `min_mean` and `max_mean` compare the rounded mean with an inclusive bound.
        // Slice accumulation sums in a different order than per-pixel updates, so a
        // mean that is exactly on the bound could land one ulp outside it. Keep the
        // per-pixel order whenever such a filter is set.
        let mean_filtered = self.filters.min_mean.is_some() || self.filters.max_mean.is_some();
        let mut contribute_run = |pending: &mut Pending<A>,
                                  mut coverage: Option<&mut BandCoverage>,
                                  run: OverlapRun,
                                  weight: f64| {
            let start_pixel = run.pixel as usize;
            let row_off = start_pixel / band_width;
            let col0 = start_pixel % band_width;
            let col1 = col0 + run.len as usize;
            let clipped_c0 = col0.max(block.cols.start as usize);
            let clipped_c1 = col1.min(block.cols.end as usize);
            if clipped_c0 >= clipped_c1 {
                return;
            }
            let clipped_len = clipped_c1 - clipped_c0;
            let start = row_off * band_width + clipped_c0;
            let row = rows.0 + row_off as i64;
            // Whole, unit-weight pixels whose samples need no mapping can be
            // accumulated as contiguous slices.
            let unit = run.area == 1.0
                && weight == 1.0
                && !mean_filtered
                && histogram_bins.is_none()
                && (!A::CATEGORICAL || remapper.is_none());
            // Whether a pixel centre lies in the bbox and, in a mosaic, this tile.
            let pixel_selected = |offset: usize| {
                let col = (clipped_c0 + offset) as f64;
                let (x, y) = gt.pixel_to_coord(col + 0.5, row as f64 + 0.5);
                tile.crs_transformer
                    .transform_point(x, y)
                    .is_ok_and(|(lon, lat)| {
                        is_point_in_bbox(wrap_lon_180(lon), lat, bbox_filter)
                            && (!several_tiles || mosaic.is_point_owned_by(block.tile, lon, lat))
                    })
            };
            // The direct parallel path keeps no cache (its polygon spans select pixels
            // themselves), but this centre-assignment fallback must still filter.
            let filtered = bbox_filter.is_some() || several_tiles;
            let mut is_selected = |offset: usize| match selected.as_mut() {
                Some(cache) => *cache[start + offset].get_or_insert_with(|| pixel_selected(offset)),
                None => !filtered || pixel_selected(offset),
            };
            let mut offset = 0;
            while offset < clipped_len {
                if !is_selected(offset) {
                    offset += 1;
                    continue;
                }
                // Extend over the following selected pixels when they can be
                // accumulated together.
                let mut end = offset + 1;
                if unit {
                    while end < clipped_len && is_selected(end) {
                        end += 1;
                    }
                }
                let len = end - offset;
                let index = start + offset;
                pending.touched = true;
                if len >= MIN_SIMD_RUN {
                    pending.acc.cover(len as f64);
                    if let Some(c) = coverage.as_mut() {
                        c.covered_area += len as f64;
                    }
                    for slot in 0..band_count {
                        let valid = window.accumulate_unit_span(
                            slot,
                            row_off,
                            clipped_c0 + offset,
                            clipped_c0 + offset + len,
                            &mut pending.acc,
                        );
                        if let Some(c) = coverage.as_mut() {
                            c.valid_area[slot] += valid as f64;
                        }
                    }
                } else {
                    for index in index..index + len {
                        let col = index - row_off * band_width;
                        pending.acc.cover(run.area);
                        if let Some(c) = coverage.as_mut() {
                            c.covered_area += run.area;
                        }
                        for slot in 0..band_count {
                            if let Some(sample) = window.band_value_at(slot, row_off, col) {
                                if let Some(c) = coverage.as_mut() {
                                    c.valid_area[slot] += run.area;
                                }
                                if let Some(value) = Self::mapped(histogram_bins, remapper, sample)
                                {
                                    pending.acc.add_band(slot, value, weight);
                                }
                            }
                        }
                    }
                }
                offset = end;
            }
        };

        if !mass_preserve && !coarse && A::SUPPORTS_MERGE {
            let ctx = OverlayBlockCtx {
                grid,
                mosaic: &mosaic,
                tile,
                tile_idx: block.tile,
                several_tiles,
                window,
                longitude_bounds,
                rows,
                cols: block.cols.clone(),
                width,
                band_count,
                weighted,
                track_quantiles,
                need_coverage: self.coverage_filter.is_some(),
                emit_nodata,
                bbox: bbox_filter,
                histogram_bins,
                remapper,
                mean_filtered,
            };
            let use_parallel = cells.len() >= MIN_PARALLEL_DIRECT_CELLS
                && rayon::current_thread_index().is_none()
                && !matches!(self.overlap_parallelism, OverlapParallelism::Serial);
            let pending_map = &mut self.pending[res_idx];
            let mut cov_map = self.coverage_filter.as_mut().map(|f| &mut f.cells[res_idx]);
            let mut apply_outcome = |cell: u64, outcome: CellOutcome<A>| match outcome {
                CellOutcome::NoDataOnly { end_row } => {
                    if let Some(pending) = pending_map.get_mut(&cell) {
                        if block.tile == pending.last_tile {
                            pending.end_row = Some(end_row);
                        }
                    }
                }
                CellOutcome::Failed => failures += 1,
                CellOutcome::Pole => {
                    let before = overlaps.len();
                    let end_row = i64::from(tile.reader.metadata.height);
                    let owners = pixel_cells.get_or_insert_with(&owners_of_block);
                    for (pixel, owner) in owners.iter().enumerate() {
                        if *owner == Some(cell) {
                            overlaps.push(OverlapRun {
                                pixel: pixel as u32,
                                len: 1,
                                area: 1.0,
                            });
                        }
                    }
                    if overlaps.len() > before || pending_map.contains_key(&cell) {
                        let pending = pending_map.entry(cell).or_insert_with(|| Pending {
                            acc: A::empty_bands(track_quantiles, band_count),
                            touched: false,
                            end_row: None,
                            last_tile: if several_tiles {
                                last_overlapping_tile(&mosaic, grid, cell, block.tile)
                            } else {
                                block.tile
                            },
                        });
                        if block.tile == pending.last_tile {
                            pending.end_row = Some(end_row);
                        }
                        let mut coverage = cov_map.as_mut().map(|map| {
                            map.entry(cell).or_insert_with(|| BandCoverage {
                                valid_area: vec![0.0; band_count],
                                covered_area: 0.0,
                            })
                        });
                        for run in overlaps.drain(..) {
                            let weight = if weighted { run.area } else { 1.0 };
                            contribute_run(pending, coverage.as_deref_mut(), run, weight);
                        }
                    }
                }
                CellOutcome::Accumulated {
                    end_row,
                    acc,
                    touched,
                    coverage: cell_cov,
                } => {
                    let last_tile = if several_tiles {
                        last_overlapping_tile(&mosaic, grid, cell, block.tile)
                    } else {
                        block.tile
                    };
                    match pending_map.entry(cell) {
                        std::collections::hash_map::Entry::Vacant(slot) => {
                            slot.insert(Pending {
                                acc,
                                touched,
                                end_row: (block.tile == last_tile).then_some(end_row),
                                last_tile,
                            });
                        }
                        std::collections::hash_map::Entry::Occupied(mut slot) => {
                            let pending = slot.get_mut();
                            pending.acc.merge_from(&acc);
                            pending.touched |= touched;
                            if block.tile == pending.last_tile {
                                pending.end_row = Some(end_row);
                            }
                        }
                    }
                    if let (Some(map), Some(cov)) = (cov_map.as_mut(), cell_cov) {
                        let entry = map.entry(cell).or_insert_with(|| BandCoverage {
                            valid_area: vec![0.0; band_count],
                            covered_area: 0.0,
                        });
                        entry.covered_area += cov.covered_area;
                        for (dst, src) in entry.valid_area.iter_mut().zip(cov.valid_area) {
                            *dst += src;
                        }
                    }
                }
            };

            if use_parallel {
                let mut outcomes: Vec<CellOutcome<A>> = Vec::new();
                for batch in cells.chunks(DIRECT_BATCH_CELLS) {
                    #[cfg(test)]
                    {
                        self.overlap_batches += 1;
                    }
                    outcomes.resize_with(batch.len(), CellOutcome::default);
                    let mut run_batch = || {
                        outcomes.par_iter_mut().zip(batch).for_each_init(
                            CellWorkerScratch::default,
                            |scratch, (out, &cell)| {
                                *out = clip_and_accumulate_cell(cell, &ctx, scratch);
                            },
                        );
                    };
                    match &self.overlap_parallelism {
                        OverlapParallelism::Dedicated(pool) => pool.install(run_batch),
                        OverlapParallelism::Ambient => run_batch(),
                        OverlapParallelism::Serial => unreachable!(),
                    }
                    for (&cell, outcome) in batch.iter().zip(outcomes.drain(..)) {
                        apply_outcome(cell, outcome);
                    }
                }
            } else {
                let mut direct_scratch = CellWorkerScratch::default();
                for &cell in &cells {
                    let outcome = clip_and_accumulate_cell(cell, &ctx, &mut direct_scratch);
                    apply_outcome(cell, outcome);
                }
            }
            return self.record_failures(failures);
        }

        // Coarse cells are exactly those holding a pixel centre.
        let cells = if coarse {
            let owners = owners_of_block();
            let mut cells: Vec<u64> = owners.iter().flatten().copied().collect();
            cells.sort_unstable();
            cells.dedup();
            pixel_cells = Some(owners);
            cells
        } else {
            cells
        };
        let geometry = OverlayGeometry {
            grid,
            tile,
            longitude_bounds,
            rows,
            width,
        };
        // Installing work while the caller is a Rayon worker could steal an
        // unrelated query that waits for the caller's engine lock.
        let parallel_prep = !coarse
            && cells.len() >= OVERLAP_BATCH_CELLS / 2
            && rayon::current_thread_index().is_none()
            && !matches!(self.overlap_parallelism, OverlapParallelism::Serial)
            && crate::resolution::pixel_ground_area_m2(tile)
                .is_ok_and(|area| self.grid.area_m2(resolution) <= MAX_MEAN_PIXELS_PER_CELL * area);
        let mut prepared = Vec::<(Option<i64>, Vec<OverlapRun>)>::new();
        let pending_map = &mut self.pending[res_idx];
        let mut cov_map = self.coverage_filter.as_mut().map(|f| &mut f.cells[res_idx]);
        for (i, &cell) in cells.iter().enumerate() {
            // Keep the serial reducer in original cell and pixel order.
            let slot = i % OVERLAP_BATCH_CELLS;
            if parallel_prep && slot == 0 {
                #[cfg(test)]
                {
                    self.overlap_batches += 1;
                }
                let batch = &cells[i..cells.len().min(i + OVERLAP_BATCH_CELLS)];
                prepared.resize_with(batch.len(), Default::default);
                let mut run_prep = || {
                    prepared.par_iter_mut().zip(batch).for_each_init(
                        ClipScratch::default,
                        |scratch, ((end, pixels), &id)| {
                            pixels.clear();
                            *end = geometry.clip(id, pixels, MAX_PREPARED_OVERLAPS, scratch);
                        },
                    );
                };
                match &self.overlap_parallelism {
                    OverlapParallelism::Dedicated(pool) => pool.install(run_prep),
                    OverlapParallelism::Ambient => run_prep(),
                    OverlapParallelism::Serial => unreachable!(),
                }
            }
            let before = overlaps.len();
            let clipped_end = match prepared.get_mut(slot) {
                Some((Some(end), pixels)) => {
                    overlaps.append(pixels);
                    Some(*end)
                }
                _ if !coarse => {
                    #[cfg(test)]
                    if parallel_prep {
                        self.overlap_retries += 1;
                    }
                    geometry.clip(cell, &mut overlaps, usize::MAX, &mut clip_scratch)
                }
                _ => None,
            };
            let end_row;
            if let Some(end) = clipped_end {
                end_row = end;
            } else if coarse || self.grid.interior_pole(cell).is_some() {
                // A cell holding a pole has no polygon in a lon/lat raster, and the edges
                // of a very large cell are far from straight in pixel space: such a cell
                // takes the pixels whose centres it holds.
                end_row = i64::from(tile.reader.metadata.height);
                let owners = pixel_cells.get_or_insert_with(&owners_of_block);
                for (pixel, owner) in owners.iter().enumerate() {
                    if *owner == Some(cell) {
                        // Extend the previous run along its row so whole-pixel
                        // stretches reach the slice accumulator.
                        match overlaps[before..].last_mut() {
                            Some(last)
                                if last.pixel as usize + last.len as usize == pixel
                                    && pixel % band_width != 0 =>
                            {
                                last.len += 1;
                            }
                            _ => overlaps.push(OverlapRun {
                                pixel: pixel as u32,
                                len: 1,
                                area: 1.0,
                            }),
                        }
                    }
                }
            } else {
                // A later longitude copy can fail after the first contributed.
                overlaps.truncate(before);
                failures += 1;
                continue;
            }
            if overlaps.len() == before && !pending_map.contains_key(&cell) {
                continue;
            }
            let pending = pending_map.entry(cell).or_insert_with(|| Pending {
                acc: A::empty_bands(track_quantiles, band_count),
                touched: false,
                end_row: None,
                last_tile: if several_tiles {
                    last_overlapping_tile(&mosaic, grid, cell, block.tile)
                } else {
                    block.tile
                },
            });
            if block.tile == pending.last_tile {
                pending.end_row = Some(end_row);
            }
            if mass_preserve {
                for &run in &overlaps[before..] {
                    let start = run.pixel as usize;
                    for total in &mut totals[start..start + run.len as usize] {
                        *total += run.area;
                    }
                }
                cell_ends.push((cell, overlaps.len()));
            } else {
                let mut coverage = cov_map.as_mut().map(|map| {
                    map.entry(cell).or_insert_with(|| BandCoverage {
                        valid_area: vec![0.0; band_count],
                        covered_area: 0.0,
                    })
                });
                for run in overlaps.drain(..) {
                    let weight = if weighted { run.area } else { 1.0 };
                    contribute_run(pending, coverage.as_deref_mut(), run, weight);
                }
            }
        }
        let mut start = 0;
        for (cell, end) in cell_ends {
            let pending = pending_map
                .get_mut(&cell)
                .expect("cell remains pending until block completion");
            for &run in &overlaps[start..end] {
                let run_start = run.pixel as usize;
                let run_len = run.len as usize;
                if run_len >= MIN_SIMD_RUN
                    && !mean_filtered
                    && run.area == 1.0
                    && totals[run_start..run_start + run_len]
                        .iter()
                        .all(|&t| t == 1.0)
                {
                    contribute_run(pending, None, run, 1.0);
                } else {
                    for offset in 0..run_len {
                        let px = run_start + offset;
                        contribute_run(
                            pending,
                            None,
                            OverlapRun {
                                pixel: px as u32,
                                len: 1,
                                area: run.area,
                            },
                            run.area / totals[px],
                        );
                    }
                }
            }
            start = end;
        }
        self.record_failures(failures)
    }

    /// Move the cells no later pixel can reach from `pending` to the output.
    fn finish_cells(&mut self, block: &Block) {
        let last_overall = self.next_block >= self.blocks.len();
        let end = i64::from(
            self.blocks
                .get(self.next_block)
                .filter(|b| b.tile == block.tile)
                .map_or(block.rows.end, |b| b.rows.start),
        );
        if let Some(finest_idx) = self.nested_rollup_finest {
            self.finish_resolution_cells(finest_idx, block, last_overall, end, true);
        }
        for res_idx in 0..self.resolutions.len() {
            if self.nested_rollup_finest == Some(res_idx) {
                continue;
            }
            self.finish_resolution_cells(res_idx, block, last_overall, end, false);
        }
    }

    fn finish_resolution_cells(
        &mut self,
        res_idx: usize,
        block: &Block,
        last_overall: bool,
        end: i64,
        roll_up_to_coarser: bool,
    ) {
        let resolution = self.resolutions[res_idx];
        let mut done: Vec<u64> = {
            let pending_map = &self.pending[res_idx];
            if pending_map.is_empty() {
                return;
            }
            pending_map
                .iter()
                .filter(|(_, p)| {
                    last_overall
                        || (p.last_tile == block.tile
                            && (p.end_row.is_some_and(|row| row <= end) || block.last_of_tile))
                        || p.last_tile < block.tile
                })
                .map(|(cell, _)| *cell)
                .collect()
        };
        // A rolled-up parent must wait for every finest child still pending (one held
        // for a later tile, say): emitting it first would make that child's rollup
        // start a second row for the same parent.
        if let Some(finest_idx) = self.nested_rollup_finest.filter(|&f| f != res_idx) {
            if !done.is_empty() && !self.pending[finest_idx].is_empty() {
                let waiting: std::collections::HashSet<u64> = self.pending[finest_idx]
                    .keys()
                    .filter_map(|&child| self.grid.parent(child, resolution))
                    .collect();
                done.retain(|parent| !waiting.contains(parent));
            }
        }
        // Deterministic output order within a band and resolution.
        done.sort_unstable();
        for cell in done {
            let Some(mut pending) = self.pending[res_idx].remove(&cell) else {
                continue;
            };
            let cov = self
                .coverage_filter
                .as_mut()
                .and_then(|filter| filter.cells[res_idx].remove(&cell));
            if roll_up_to_coarser {
                self.roll_up_finished_cell(res_idx, cell, block, &pending, cov.as_ref());
            }
            let keep = pending.acc.has_samples() || (self.emit_nodata && pending.touched);
            let valid = match (self.coverage_filter.as_ref(), cov) {
                (Some(filter), Some(coverage)) => pending
                    .acc
                    .retain_covered(&coverage.valid_area, filter.minimum * coverage.covered_area),
                (Some(_), None) => false,
                (None, _) => true,
            };
            if keep && valid && pending.acc.passes(&self.filters) {
                self.output.push_back((resolution, cell, pending.acc));
            }
        }
    }

    fn roll_up_finished_cell(
        &mut self,
        finest_idx: usize,
        cell: u64,
        block: &Block,
        pending: &Pending<A>,
        cov: Option<&BandCoverage>,
    ) {
        let tile = &self.mosaic.tiles[block.tile];
        let lon_bounds = periodic_longitude_bounds(tile);
        for parent_idx in 0..self.resolutions.len() {
            if parent_idx == finest_idx {
                continue;
            }
            let parent_res = self.resolutions[parent_idx];
            let Some(parent) = self.grid.parent(cell, parent_res) else {
                continue;
            };
            match self.pending[parent_idx].entry(parent) {
                std::collections::hash_map::Entry::Occupied(o) => {
                    let entry = o.into_mut();
                    entry.acc.merge_from(&pending.acc);
                    entry.touched |= pending.touched;
                    if entry.last_tile == block.tile {
                        if entry.end_row.is_none() {
                            entry.end_row = Some(cell_end_row(self.grid, parent, tile, lon_bounds));
                        }
                        if pending.last_tile == block.tile {
                            if let Some(child_end) = pending.end_row {
                                entry.end_row =
                                    Some(entry.end_row.map_or(child_end, |e| e.max(child_end)));
                            }
                        }
                    }
                }
                std::collections::hash_map::Entry::Vacant(v) => {
                    let last_tile =
                        last_overlapping_tile(&self.mosaic, self.grid, parent, block.tile);
                    let end_row = (last_tile == block.tile).then(|| {
                        let mut row = cell_end_row(self.grid, parent, tile, lon_bounds);
                        if pending.last_tile == block.tile {
                            if let Some(child_end) = pending.end_row {
                                row = row.max(child_end);
                            }
                        }
                        row
                    });
                    let mut acc = A::empty_bands(self.track_quantiles, self.bands.len());
                    acc.merge_from(&pending.acc);
                    v.insert(Pending {
                        acc,
                        touched: pending.touched,
                        end_row,
                        last_tile,
                    });
                }
            }
            if let (Some(filter), Some(child_cov)) = (self.coverage_filter.as_mut(), cov) {
                let parent_cov = filter.cells[parent_idx].entry(parent).or_default();
                if parent_cov.valid_area.len() < child_cov.valid_area.len() {
                    parent_cov
                        .valid_area
                        .resize(child_cov.valid_area.len(), 0.0);
                }
                for (dst, &src) in parent_cov.valid_area.iter_mut().zip(&child_cov.valid_area) {
                    *dst += src;
                }
                parent_cov.covered_area += child_cov.covered_area;
            }
        }
    }
}

/// Widest slice handed to A5's spherical great-circle polygon fill, in degrees of
/// longitude: shorter slices limit inward chord bowing along parallels.
const MAX_A5_FILL_LON_SPAN: f64 = 10.0;
/// Conservative upper bound (degrees / deg²) on the latitude sagitta of a great-circle
/// chord spanning `d_deg` degrees of longitude (`pi / 1440`, ~2x the small-angle
/// maximum `pi / 2880`).
const A5_CHORD_SAGITTA_COEFF: f64 = std::f64::consts::PI / 1440.0;

/// Maximum longitude slice width (degrees) for `PolygonFill::A5Native`, kept short
/// enough that both chord bowing and `check_a5_fill_budget`'s circular spherical cap
/// stay bounded on wide, thin raster strips.
fn a5_fill_lon_span(grid: GridKind, south: f64, north: f64, resolution: u8) -> f64 {
    let max_cap_diam_m = a5_max_cap_diameter_m(grid, resolution);
    let min_abs_lat = if south <= 0.0 && north >= 0.0 {
        0.0
    } else {
        south.abs().min(north.abs())
    };
    let cos_lat = min_abs_lat.min(89.9).to_radians().cos().max(0.05);
    let cap_lon_span = (max_cap_diam_m / (EARTH_RADIUS_M * cos_lat)).to_degrees();
    // No floor: a floor wider than the budget lets the fill guard reject strips
    // that would fit once sliced finely enough (metre-scale pixels at fine resolutions).
    cap_lon_span.clamp(MIN_A5_FILL_SPAN, MAX_A5_FILL_LON_SPAN)
}

/// Diameter (metres) of the largest spherical cap whose cell estimate stays inside the
/// A5 fill budget, with a safety factor.
fn a5_max_cap_diameter_m(grid: GridKind, resolution: u8) -> f64 {
    let budget_cells = (H3_POLYGON_TO_CELLS_MAX_CELLS / 4) as f64;
    let max_cap_area_m2 = budget_cells * grid.area_m2(resolution);
    2.0 * (max_cap_area_m2 / std::f64::consts::PI).sqrt() * 0.7
}

/// Tallest latitude slice (degrees) that keeps the enclosing cap inside the fill budget.
fn a5_fill_lat_span(grid: GridKind, resolution: u8) -> f64 {
    const METRES_PER_DEG_LAT: f64 = 110_000.0;
    (a5_max_cap_diameter_m(grid, resolution) / METRES_PER_DEG_LAT).clamp(MIN_A5_FILL_SPAN, 180.0)
}

/// Narrowest slice (degrees) the A5 fill planner will cut.
const MIN_A5_FILL_SPAN: f64 = 1e-7;
/// Most slices one box may be cut into before asking for a coarser resolution.
const MAX_A5_FILL_SLICES: u64 = 200_000;

const EARTH_RADIUS_M: f64 = 6_371_007.2;

/// The cells of `grid` at `resolution` selected by `mode` against the lon/lat box
/// `[west, south, east, north]` (`west > east` across the antimeridian), sorted and
/// without repeats.
fn cells_in_bbox(
    grid: GridKind,
    bbox: [f64; 4],
    resolution: u8,
    mode: ContainmentMode,
) -> Result<Vec<u64>> {
    let [west, south, east, north] = bbox;
    let spans: Vec<(f64, f64)> = if west <= east {
        vec![(west, east)]
    } else {
        vec![(west, 180.0), (-180.0, east)]
    };
    let a5_native = grid.spec().polygon_fill == PolygonFill::A5Native;
    let max_lon_span = if a5_native {
        a5_fill_lon_span(grid, south, north, resolution)
    } else {
        MAX_FILL_LON_SPAN
    };
    let max_lat_span = if a5_native {
        a5_fill_lat_span(grid, resolution)
    } else {
        f64::INFINITY
    };
    let lat_slices = ((north - south) / max_lat_span).ceil().max(1.0) as u64;
    if a5_native {
        let lon_total: f64 = spans.iter().map(|(w, e)| e - w).sum();
        let total = ((lon_total / max_lon_span).ceil().max(1.0) as u64).saturating_mul(lat_slices);
        if total > MAX_A5_FILL_SLICES {
            return Err(DggsStreamError::InvalidParameter(format!(
                "transfer: a block of the raster needs {total} A5 fill slices at \
                 resolution {resolution} (limit {MAX_A5_FILL_SLICES}); use a coarser resolution"
            )));
        }
    }
    let max_seg_deg = if a5_native {
        let tol = (0.05 * (north - south))
            .min(0.05 * grid.spec().max_cell_radius_deg(resolution))
            .max(1e-5);
        (tol / A5_CHORD_SAGITTA_COEFF).sqrt()
    } else {
        0.0
    };
    let mut cells = Vec::new();
    let mut part = Vec::new();
    for (span_west, span_east) in spans {
        let slices = ((span_east - span_west) / max_lon_span).ceil().max(1.0) as u32;
        for (slice, lat_slice) in (0..slices).flat_map(|i| (0..lat_slices).map(move |j| (i, j))) {
            let w = span_west + (span_east - span_west) * f64::from(slice) / f64::from(slices);
            let e = span_west + (span_east - span_west) * f64::from(slice + 1) / f64::from(slices);
            let (south, north) = (
                south + (north - south) * lat_slice as f64 / lat_slices as f64,
                south + (north - south) * (lat_slice + 1) as f64 / lat_slices as f64,
            );
            if e - w < 1e-12 || north - south < 1e-12 {
                continue;
            }
            // A cell that holds the whole rectangle has neither its centre nor an edge
            // crossing in it, so the fill can miss it; the rectangle's corners are in it.
            if mode == ContainmentMode::Covers {
                for (lon, lat) in [(w, south), (e, south), (e, north), (w, north)] {
                    cells.extend(grid.cell_at(lat, lon, resolution));
                }
            }
            // A5 connects polygon vertices along great-circle arcs rather than parallels.
            // Densify and slightly pad north/south by the residual chord sagitta so wide,
            // thin strips do not bow inside the target parallel band.
            let (wkb_south, wkb_north, lon_segments) = if a5_native {
                let lon_segments = ((e - w) / max_seg_deg).ceil().clamp(1.0, 256.0) as usize;
                let actual_seg_deg = (e - w) / (lon_segments as f64);
                let sagitta = A5_CHORD_SAGITTA_COEFF * actual_seg_deg * actual_seg_deg;
                (
                    (south - sagitta).max(-90.0),
                    (north + sagitta).min(90.0),
                    lon_segments,
                )
            } else {
                (south, north, 1)
            };
            let fill_result = if grid.spec().polygon_fill == PolygonFill::NestedDescent {
                crate::polygon_fill::fill_nested_grid_rect(
                    grid,
                    [w, wkb_south, e, wkb_north],
                    resolution,
                    mode,
                    &mut part,
                )
            } else {
                let wkb = densified_rectangle_wkb(w, wkb_south, e, wkb_north, lon_segments);
                grid_polygon_to_cells_wkb_into(grid, &wkb, i64::from(resolution), mode, &mut part)
            };
            match fill_result {
                Ok(()) => cells.extend_from_slice(&part),
                Err(PolygonToCellsError::TooManyCells { estimate, limit }) => {
                    return Err(DggsStreamError::InvalidParameter(format!(
                        "transfer: a block of the raster holds about {estimate} cells at \
                         resolution {resolution} (limit {limit}); use a coarser resolution"
                    )))
                }
                Err(e) => {
                    return Err(DggsStreamError::StreamFailed(format!(
                        "transfer: listing cells of [{w}, {south}, {e}, {north}] failed: {e}"
                    )))
                }
            }
        }
    }
    cells.sort_unstable();
    cells.dedup();
    Ok(cells)
}

/// WKB of the lon/lat rectangle `[west, south, east, north]`, counter-clockwise, with
/// `lon_segments` equal steps along the south and north edges.
fn densified_rectangle_wkb(
    west: f64,
    south: f64,
    east: f64,
    north: f64,
    lon_segments: usize,
) -> Vec<u8> {
    let segs = lon_segments.max(1);
    let point_count = 2 * segs + 3;
    let mut wkb = Vec::with_capacity(13 + 16 * point_count);
    wkb.push(1u8);
    wkb.extend(3u32.to_le_bytes());
    wkb.extend(1u32.to_le_bytes());
    wkb.extend((point_count as u32).to_le_bytes());
    let span = east - west;
    let inv_segs = 1.0 / (segs as f64);
    for i in 0..=segs {
        let lon = if i == segs {
            east
        } else {
            west + span * (i as f64) * inv_segs
        };
        wkb.extend(lon.to_le_bytes());
        wkb.extend(south.to_le_bytes());
    }
    for i in 0..=segs {
        let lon = if i == segs {
            west
        } else {
            east - span * (i as f64) * inv_segs
        };
        wkb.extend(lon.to_le_bytes());
        wkb.extend(north.to_le_bytes());
    }
    wkb.extend(west.to_le_bytes());
    wkb.extend(south.to_le_bytes());
    wkb
}

/// Pixel position `(col, row)` of a WGS84 point in `tile`, wherever it falls.
fn to_pixel_raw(tile: &TileDescriptor, lon: f64, lat: f64) -> Option<(f64, f64)> {
    let (x, y) = tile.crs_transformer.wgs84_to_source(lon, lat).ok()?;
    let (col, row) = tile.reader.metadata.geotransform.coord_to_pixel(x, y)?;
    (col.is_finite() && row.is_finite()).then_some((col, row))
}

/// Pixel position and longitude shift (`0.0`, `360.0`, or `-360.0`) of a WGS84 point
/// in `tile`. A lon/lat raster may store longitudes a whole turn away (`0..360`), so
/// those turns are tried when the point misses the columns.
fn to_pixel_with_turn(tile: &TileDescriptor, lon: f64, lat: f64) -> Option<((f64, f64), f64)> {
    let width = f64::from(tile.reader.metadata.width);
    let first = to_pixel_raw(tile, lon, lat)?;
    if (0.0..width).contains(&first.0)
        || !matches!(tile.crs_transformer, CrsTransformer::Wgs84Identity)
    {
        return Some((first, 0.0));
    }
    for turn in [360.0, -360.0] {
        if let Some(shifted) = to_pixel_raw(tile, lon + turn, lat) {
            if (0.0..width).contains(&shifted.0) {
                return Some((shifted, turn));
            }
        }
    }
    Some((first, 0.0))
}

/// A contiguous horizontal run of pixels within one row sharing the same overlap area.
#[derive(Clone, Copy)]
struct OverlapRun {
    pixel: u32,
    len: u32,
    area: f64,
}

impl PixelRun for OverlapRun {
    fn start(&self) -> u64 {
        u64::from(self.pixel)
    }
    fn end(&self) -> u64 {
        u64::from(self.pixel) + u64::from(self.len)
    }
    fn with_range(self, start: u64, end: u64) -> Self {
        Self {
            pixel: start as u32,
            len: (end - start) as u32,
            area: self.area,
        }
    }
    fn add_payload(self, other: Self) -> Self {
        Self {
            area: self.area + other.area,
            ..self
        }
    }
}

struct CellCoverage {
    valid_area: Vec<f64>,
    covered_area: f64,
}

#[derive(Default)]
enum CellOutcome<A> {
    NoDataOnly {
        end_row: i64,
    },
    #[default]
    Failed,
    Pole,
    Accumulated {
        end_row: i64,
        acc: A,
        touched: bool,
        coverage: Option<CellCoverage>,
    },
}

#[derive(Default)]
struct CellWorkerScratch {
    clip: ClipScratch,
    seam_runs: Vec<OverlapRun>,
}

#[derive(Default)]
enum InterpOutcome<A> {
    #[default]
    Skip,
    Failed,
    Emit(A),
}

struct InterpBlockCtx<'a> {
    grid: GridKind,
    mosaic: &'a MosaicReader,
    tile: &'a TileDescriptor,
    tile_idx: usize,
    window: &'a RowWindow,
    method: Interpolation,
    sampling: &'a SamplingPattern,
    periodic_lon: bool,
    rows: Range<u32>,
    cols: Range<u32>,
    track_quantiles: bool,
    emit_nodata: bool,
    bbox: Option<[f64; 4]>,
    filters: Filters,
    histogram_bins: Option<&'a crate::histogram::HistogramBins>,
    remapper: Option<&'a CategoryRemapper>,
}

fn build_cell_sampler(
    ctx: &InterpBlockCtx<'_>,
    cell: u64,
    center_lon: f64,
    center_px: (f64, f64),
    turn: f64,
) -> Option<CellPolygonSampler> {
    if ctx.periodic_lon && ctx.grid.interior_pole(cell).is_some() {
        return None;
    }
    let mut ring_ll = [(0.0, 0.0); 10];
    let n = ctx.grid.boundary_lng_lat(cell, &mut ring_ll);
    if n < 3 {
        return None;
    }
    let mut ring_px = [(0.0, 0.0); 10];
    for (dst, &(v_lon, v_lat)) in ring_px[..n].iter_mut().zip(&ring_ll[..n]) {
        let u_lon = center_lon + ((v_lon - center_lon + 540.0).rem_euclid(360.0) - 180.0);
        *dst = to_pixel_raw(ctx.tile, u_lon + turn, v_lat)?;
    }
    CellPolygonSampler::new(center_px, &ring_px[..n])
}

/// Whether a sample of the cell's stencil lies outside the pixels of the tile holding the
/// cell's centre, yet on raster data: the same tile one longitude period away (a 360°
/// raster's seam) or another tile of the mosaic. Samples outside every tile are simply
/// off the data, as on a single raster, and still lower the count.
fn stencil_reaches_unread_data(ctx: &InterpBlockCtx<'_>, sampler: &CellPolygonSampler) -> bool {
    let meta = &ctx.tile.reader.metadata;
    let (width, height) = (f64::from(meta.width), f64::from(meta.height));
    ctx.sampling.points.iter().any(|sp| {
        let (sc, sr) = sampler.sample(sp.dx, sp.dy);
        if sc >= 0.0 && sr >= 0.0 && sc < width && sr < height {
            return false;
        }
        let (x, y) = meta.geotransform.pixel_to_coord(sc, sr);
        let Ok((lon, lat)) = ctx.tile.crs_transformer.transform_point(x, y) else {
            return false;
        };
        ctx.mosaic.tiles.iter().any(|tile| tile.contains(lon, lat))
    })
}

fn interpolate_cell<A: TransferAccumulator>(
    cell: u64,
    ctx: &InterpBlockCtx<'_>,
) -> InterpOutcome<A> {
    let Some((lat, lng)) = ctx.grid.center_lat_lng(cell) else {
        return InterpOutcome::Skip;
    };
    if !is_point_in_bbox(lng, lat, ctx.bbox) {
        return InterpOutcome::Skip;
    }
    let Some(((col, row), turn)) = to_pixel_with_turn(ctx.tile, lng, lat) else {
        return InterpOutcome::Failed;
    };
    // A cell belongs to the block holding its centre, so it is emitted once.
    let in_block = col >= f64::from(ctx.cols.start)
        && col < f64::from(ctx.cols.end)
        && row >= f64::from(ctx.rows.start)
        && row < f64::from(ctx.rows.end);
    if !in_block || !ctx.mosaic.is_point_owned_by(ctx.tile_idx, lng, lat) {
        return InterpOutcome::Skip;
    }
    let mut acc = A::empty(ctx.track_quantiles);
    // Sub-cell samples come from the tile holding the cell's centre. A stencil reaching
    // data this window cannot read (across a 360° raster's seam, or into another tile of
    // the mosaic) falls back to the centre sample, as pole cells do, rather than dropping
    // those samples and reporting a partial count.
    let sampler = (!ctx.sampling.is_single_point())
        .then(|| build_cell_sampler(ctx, cell, lng, (col, row), turn))
        .flatten()
        .filter(|sampler| !stencil_reaches_unread_data(ctx, sampler));
    if let Some(sampler) = sampler {
        for sp in &ctx.sampling.points {
            let (sc, sr) = sampler.sample(sp.dx, sp.dy);
            if let Some(value) = interpolate(ctx.window, ctx.method, sc, sr)
                .and_then(|v| TransferStream::<A>::mapped(ctx.histogram_bins, ctx.remapper, v))
            {
                acc.add(value, sp.weight);
            }
        }
    } else if let Some(value) = interpolate(ctx.window, ctx.method, col, row)
        .and_then(|v| TransferStream::<A>::mapped(ctx.histogram_bins, ctx.remapper, v))
    {
        acc.add(value, 1.0);
    }
    if (acc.has_samples() || ctx.emit_nodata) && acc.passes(&ctx.filters) {
        InterpOutcome::Emit(acc)
    } else {
        InterpOutcome::Skip
    }
}

struct DirectState<A> {
    acc: A,
    touched: bool,
    coverage: Option<CellCoverage>,
}

struct OverlayBlockCtx<'a> {
    grid: GridKind,
    mosaic: &'a MosaicReader,
    tile: &'a TileDescriptor,
    tile_idx: usize,
    several_tiles: bool,
    window: &'a RowWindow,
    longitude_bounds: Option<(f64, f64)>,
    rows: (i64, i64),
    cols: Range<u32>,
    width: i64,
    band_count: usize,
    weighted: bool,
    track_quantiles: bool,
    need_coverage: bool,
    emit_nodata: bool,
    bbox: Option<[f64; 4]>,
    histogram_bins: Option<&'a crate::histogram::HistogramBins>,
    remapper: Option<&'a CategoryRemapper>,
    mean_filtered: bool,
}

impl OverlayBlockCtx<'_> {
    #[inline]
    fn is_pixel_selected(&self, col: i64, row: i64) -> bool {
        if self.bbox.is_none() && !self.several_tiles {
            return true;
        }
        let gt = &self.tile.reader.metadata.geotransform;
        let (x, y) = gt.pixel_to_coord(col as f64 + 0.5, row as f64 + 0.5);
        self.tile
            .crs_transformer
            .transform_point(x, y)
            .is_ok_and(|(lon, lat)| {
                is_point_in_bbox(wrap_lon_180(lon), lat, self.bbox)
                    && (!self.several_tiles
                        || self.mosaic.is_point_owned_by(self.tile_idx, lon, lat))
            })
    }
}

fn accumulate_span_direct<A: TransferAccumulator>(
    ctx: &OverlayBlockCtx<'_>,
    row: i64,
    c0: i64,
    c1: i64,
    area: f64,
    weight: f64,
    state: &mut DirectState<A>,
) {
    let clipped_c0 = (c0.max(0) as usize).max(ctx.cols.start as usize);
    let clipped_c1 = (c1.max(0) as usize).min(ctx.cols.end as usize);
    if clipped_c0 >= clipped_c1 {
        return;
    }
    let row_off = (row - ctx.rows.0) as usize;
    let unit = area == 1.0
        && weight == 1.0
        && !ctx.mean_filtered
        && ctx.histogram_bins.is_none()
        && (!A::CATEGORICAL || ctx.remapper.is_none());
    let filter_pixels = ctx.bbox.is_some() || ctx.several_tiles;
    let mut col = clipped_c0;
    while col < clipped_c1 {
        if filter_pixels && !ctx.is_pixel_selected(col as i64, row) {
            col += 1;
            continue;
        }
        // Extend over following selected pixels when they can be summed as a slice.
        let mut end = col + 1;
        if unit {
            while end < clipped_c1 && (!filter_pixels || ctx.is_pixel_selected(end as i64, row)) {
                end += 1;
            }
        }
        state.touched = true;
        if end - col >= MIN_SIMD_RUN {
            let len = (end - col) as f64;
            state.acc.cover(len);
            if let Some(cov) = state.coverage.as_mut() {
                cov.covered_area += len;
            }
            for slot in 0..ctx.band_count {
                let valid =
                    ctx.window
                        .accumulate_unit_span(slot, row_off, col, end, &mut state.acc);
                if let Some(cov) = state.coverage.as_mut() {
                    cov.valid_area[slot] += valid as f64;
                }
            }
        } else {
            for col in col..end {
                state.acc.cover(area);
                if let Some(cov) = state.coverage.as_mut() {
                    cov.covered_area += area;
                }
                for slot in 0..ctx.band_count {
                    if let Some(sample) = ctx.window.band_value_at(slot, row_off, col) {
                        if let Some(cov) = state.coverage.as_mut() {
                            cov.valid_area[slot] += area;
                        }
                        if let Some(value) =
                            TransferStream::<A>::mapped(ctx.histogram_bins, ctx.remapper, sample)
                        {
                            state.acc.add_band(slot, value, weight);
                        }
                    }
                }
            }
        }
        col = end;
    }
}

fn clip_and_accumulate_cell<A: TransferAccumulator>(
    cell: u64,
    ctx: &OverlayBlockCtx<'_>,
    scratch: &mut CellWorkerScratch,
) -> CellOutcome<A> {
    let mut rings = ProjectedRings::default();
    let copies =
        match project_cell_polygons(ctx.grid, cell, ctx.tile, ctx.longitude_bounds, &mut rings) {
            ProjectedCell::Polygons { count } => count,
            ProjectedCell::Pole => return CellOutcome::Pole,
            ProjectedCell::Failed => return CellOutcome::Failed,
        };
    if copies == 0 {
        return CellOutcome::NoDataOnly { end_row: i64::MIN };
    }
    let mut last_row = f64::NEG_INFINITY;
    let mut any_data = false;
    let check_data = !ctx.emit_nodata && !ctx.need_coverage && !A::NEEDS_COVER;
    for copy in 0..copies {
        let poly = rings.ring(copy);
        let mut min_x = f64::INFINITY;
        let mut max_x = f64::NEG_INFINITY;
        let mut min_y = f64::INFINITY;
        let mut max_y = f64::NEG_INFINITY;
        for &(x, y) in poly {
            min_x = min_x.min(x);
            max_x = max_x.max(x);
            min_y = min_y.min(y);
            max_y = max_y.max(y);
            last_row = last_row.max(y);
        }
        if !any_data {
            let bx0 = min_x.max(f64::from(ctx.cols.start));
            let bx1 = max_x.min(f64::from(ctx.cols.end));
            let by0 = min_y.max(ctx.rows.0 as f64);
            let by1 = max_y.min(ctx.rows.1 as f64);
            if bx0 < bx1
                && by0 < by1
                && (!check_data || ctx.window.bbox_has_any_data(bx0, bx1, by0, by1))
            {
                any_data = true;
            }
        }
    }
    let end_row = last_row.ceil() as i64;
    if !any_data {
        return CellOutcome::NoDataOnly { end_row };
    }

    let mut state = DirectState {
        acc: A::empty_bands(ctx.track_quantiles, ctx.band_count),
        touched: false,
        coverage: ctx.need_coverage.then(|| CellCoverage {
            valid_area: vec![0.0; ctx.band_count],
            covered_area: 0.0,
        }),
    };

    if copies == 1 {
        let completed = visit_overlap_spans_into(
            rings.ring(0),
            ctx.rows,
            ctx.width,
            &mut scratch.clip,
            |r, c0, c1, area| {
                if area > 1e-12 {
                    let weight = if ctx.weighted { area } else { 1.0 };
                    accumulate_span_direct(ctx, r, c0, c1, area, weight, &mut state);
                }
                true
            },
        );
        if !completed {
            return CellOutcome::Failed;
        }
    } else {
        scratch.seam_runs.clear();
        for copy in 0..copies {
            let completed = visit_overlap_spans_into(
                rings.ring(copy),
                ctx.rows,
                ctx.width,
                &mut scratch.clip,
                |r, c0, c1, area| {
                    if area > 1e-12 {
                        let pixel = (r - ctx.rows.0) as usize * ctx.width as usize + c0 as usize;
                        scratch.seam_runs.push(OverlapRun {
                            pixel: pixel as u32,
                            len: (c1 - c0) as u32,
                            area,
                        });
                    }
                    true
                },
            );
            if !completed {
                return CellOutcome::Failed;
            }
        }
        if !scratch.seam_runs.is_empty() {
            merge_overlapping_runs(&mut scratch.seam_runs, 0);
            for &run in &scratch.seam_runs {
                let pixel = run.pixel as usize;
                let row = ctx.rows.0 + (pixel as i64 / ctx.width);
                let c0 = pixel as i64 % ctx.width;
                let c1 = c0 + i64::from(run.len);
                let weight = if ctx.weighted { run.area } else { 1.0 };
                accumulate_span_direct(ctx, row, c0, c1, run.area, weight, &mut state);
            }
        }
    }

    if !state.touched || (check_data && !state.acc.has_samples()) {
        return CellOutcome::NoDataOnly { end_row };
    }
    CellOutcome::Accumulated {
        end_row,
        acc: state.acc,
        touched: state.touched,
        coverage: state.coverage,
    }
}

/// Geometry shared by workers processing different cells in one row window.
struct OverlayGeometry<'a> {
    grid: GridKind,
    tile: &'a TileDescriptor,
    longitude_bounds: Option<(f64, f64)>,
    rows: (i64, i64),
    width: i64,
}

impl OverlayGeometry<'_> {
    /// A worker retains at most `limit` overlaps. Larger cells are processed
    /// by the serial reducer with its reusable buffer.
    fn clip(
        &self,
        cell: u64,
        overlaps: &mut Vec<OverlapRun>,
        limit: usize,
        scratch: &mut ClipScratch,
    ) -> Option<i64> {
        let start = overlaps.len();
        // A bounded visit also bounds the clipper's edge events, which are buffered
        // before any run is emitted. A cell with over twice `limit` events nearly
        // always yields more than `limit` runs (each boundary pixel adds about one
        // event and two runs). The rare exception costs only a serial retry.
        scratch.set_event_limit((limit != usize::MAX).then(|| limit.saturating_mul(2)));
        let mut pieces = 0;
        let mut last_row = f64::NEG_INFINITY;
        let completed = visit_cell_polygons(
            self.grid,
            cell,
            self.tile,
            self.longitude_bounds,
            |polygon| {
                pieces += 1;
                for &(_, row) in polygon {
                    last_row = last_row.max(row);
                }
                visit_overlap_spans_into(
                    polygon,
                    self.rows,
                    self.width,
                    scratch,
                    |r, c0, c1, area| {
                        if area > 1e-12 {
                            if overlaps.len() == limit {
                                return false;
                            }
                            let pixel =
                                (r - self.rows.0) as usize * self.width as usize + c0 as usize;
                            overlaps.push(OverlapRun {
                                pixel: pixel as u32,
                                len: (c1 - c0) as u32,
                                area,
                            });
                        }
                        true
                    },
                )
            },
        );
        if !completed {
            return None;
        }
        if pieces > 1 {
            // Two seam pieces can touch the same source pixel (e.g. a one-column
            // global raster). Combine its weight before counting it or updating
            // variance. Merging splits runs only where they overlap.
            merge_overlapping_runs(overlaps, start);
            if overlaps.len() > limit {
                return None;
            }
        }
        Some(last_row.ceil() as i64)
    }
}

/// The continuous longitude extent of a tile whose longitude is affine in pixel space.
fn periodic_longitude_bounds(tile: &TileDescriptor) -> Option<(f64, f64)> {
    let meta = &tile.reader.metadata;
    let gt = &meta.geotransform;
    let dx = gt.a * f64::from(meta.width);
    let dy = gt.b * f64::from(meta.height);
    let west = gt.c0 + dx.min(0.0) + dy.min(0.0);
    let east = gt.c0 + dx.max(0.0) + dy.max(0.0);
    match tile.crs_transformer {
        CrsTransformer::Wgs84Identity => Some((west, east)),
        CrsTransformer::WebMercatorFast => {
            use crate::crs::transformer::web_mercator_lon;
            Some((web_mercator_lon(west), web_mercator_lon(east)))
        }
        _ => None,
    }
}

pub(super) enum ProjectedCell {
    Polygons { count: usize },
    Pole,
    Failed,
}

/// Pixel-space rings of one cell, one per longitude copy. Rings of up to ten points
/// (the corners of a cell) live inline; traced rings spill to the heap.
#[derive(Default)]
pub(super) struct ProjectedRings {
    inline: [[(f64, f64); 10]; 3],
    spill: [Vec<(f64, f64)>; 3],
    len: usize,
}

impl ProjectedRings {
    pub(super) fn ring(&self, copy: usize) -> &[(f64, f64)] {
        if self.len <= 10 {
            &self.inline[copy][..self.len]
        } else {
            &self.spill[copy][..self.len]
        }
    }

    fn prepare(&mut self, copy: usize, len: usize) -> &mut [(f64, f64)] {
        self.len = len;
        if len <= 10 {
            &mut self.inline[copy][..len]
        } else {
            self.spill[copy].resize(len, (0.0, 0.0));
            &mut self.spill[copy][..len]
        }
    }
}

pub(super) fn project_cell_polygons(
    grid: GridKind,
    cell: u64,
    tile: &TileDescriptor,
    longitude_bounds: Option<(f64, f64)>,
    rings: &mut ProjectedRings,
) -> ProjectedCell {
    let mut ring = [(0.0, 0.0); 10];
    let n = grid.boundary_lng_lat(cell, &mut ring);
    if n < 3 || (longitude_bounds.is_some() && grid.interior_pole(cell).is_some()) {
        return if grid.interior_pole(cell).is_some() {
            ProjectedCell::Pole
        } else {
            ProjectedCell::Failed
        };
    }
    // A pole vertex has been expanded into a longitude cap. `trace` keeps the sides
    // touching the pole straight and traces the rest, so a polar cell follows the
    // same curve as its neighbour along a shared side.
    let mut traced;
    let ring = if edges::corners_suffice(grid, &ring[..n], tile) {
        &mut ring[..n]
    } else {
        match edges::trace(grid, cell, &ring[..n], tile, longitude_bounds) {
            None => {
                return if grid.interior_pole(cell).is_some() {
                    ProjectedCell::Pole
                } else {
                    ProjectedCell::Failed
                }
            }
            Some(edges::Traced::Corners) => &mut ring[..n],
            Some(edges::Traced::Ring(points)) => {
                traced = points;
                traced.as_mut_slice()
            }
        }
    };
    let mut shifts = [0.0; 3];
    let mut copies = 1;
    if let Some((west, east)) = longitude_bounds {
        let first = ring[0].0;
        let mut left = first;
        let mut right = first;
        for (lon, _) in ring.iter_mut() {
            *lon = first + ((*lon - first + 540.0).rem_euclid(360.0) - 180.0);
            left = left.min(*lon);
            right = right.max(*lon);
        }
        // Anchor at the tile's longitude convention. On a single globe the
        // ring and its immediate neighbours cover both possible seam pieces.
        let centre_shift = (((west + east) * 0.5 - first) / 360.0).round() * 360.0;
        copies = 0;
        for shift in [centre_shift - 360.0, centre_shift, centre_shift + 360.0] {
            if right + shift > west && left + shift < east {
                shifts[copies] = shift;
                copies += 1;
            }
        }
    }
    let len = ring.len();
    for (copy_idx, &shift) in shifts[..copies].iter().enumerate() {
        let points = rings.prepare(copy_idx, len);
        for (point, &(lon, lat)) in points.iter_mut().zip(ring.iter()) {
            let Some(pixel) = to_pixel_raw(tile, lon + shift, lat) else {
                return if grid.interior_pole(cell).is_some() {
                    ProjectedCell::Pole
                } else {
                    ProjectedCell::Failed
                };
            };
            *point = pixel;
        }
    }
    ProjectedCell::Polygons { count: copies }
}

/// Exclusive end row on `tile` for `cell`'s projected boundary, falling back to
/// the tile height when the boundary cannot be projected as finite polygons.
fn cell_end_row(
    grid: GridKind,
    cell: u64,
    tile: &TileDescriptor,
    longitude_bounds: Option<(f64, f64)>,
) -> i64 {
    let tile_height = i64::from(tile.reader.metadata.height);
    let mut rings = ProjectedRings::default();
    let ProjectedCell::Polygons { count } =
        project_cell_polygons(grid, cell, tile, longitude_bounds, &mut rings)
    else {
        return tile_height;
    };
    let mut max_row = f64::NEG_INFINITY;
    for copy in 0..count {
        for &(_, row) in rings.ring(copy) {
            max_row = max_row.max(row);
        }
    }
    if max_row.is_finite() {
        (max_row.ceil() as i64)
            .saturating_add(1)
            .clamp(0, tile_height)
    } else {
        tile_height
    }
}

/// Visit the cell polygon on each longitude branch touching the raster. A
/// straddling cell uses the same accumulator for the pieces at its two edges.
fn visit_cell_polygons(
    grid: GridKind,
    cell: u64,
    tile: &TileDescriptor,
    longitude_bounds: Option<(f64, f64)>,
    mut visit: impl FnMut(&[(f64, f64)]) -> bool,
) -> bool {
    let mut rings = ProjectedRings::default();
    let ProjectedCell::Polygons { count } =
        project_cell_polygons(grid, cell, tile, longitude_bounds, &mut rings)
    else {
        return false;
    };
    for copy in 0..count {
        if !visit(rings.ring(copy)) {
            return false;
        }
    }
    true
}

/// The highest tile index from `from` on whose footprint may overlap `cell`.
fn last_overlapping_tile(mosaic: &MosaicReader, grid: GridKind, cell: u64, from: usize) -> usize {
    let Some([west, south, east, north]) = grid.wgs84_bbox(cell) else {
        return mosaic.tiles.len() - 1;
    };
    let mut last = from;
    for (idx, tile) in mosaic.tiles.iter().enumerate().skip(from + 1) {
        let [t_west, t_south, t_east, t_north] =
            tile.crs_transformer.rejection_bounds(tile.bounds_wgs84);
        let lat_overlap = south <= t_north && north >= t_south;
        // Boxes that cross the antimeridian are taken to overlap in longitude.
        let lon_overlap = west > east || t_west > t_east || (west <= t_east && east >= t_west);
        if lat_overlap && lon_overlap {
            last = idx;
        }
    }
    last
}

impl TransferStream<super::OverlayPartial> {
    pub(crate) fn partitioned_overlay(
        mosaic: Arc<MosaicReader>,
        config: &MultiResolutionConfig,
    ) -> Result<Self> {
        config.validate()?;
        crate::aggregator::multi_horizon::controller::check_bands_exist(&mosaic, config)?;
        Self::build(mosaic, config, vec![config.band], true)
    }
}

#[cfg(test)]
mod tests;
