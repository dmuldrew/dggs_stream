//! The streaming driver of the `interpolate` and `overlay` transfer modes.

mod accumulators;
mod cell_clip;
mod edges;
mod geometry;
mod ground_area;
mod planning;
mod workers;
pub use accumulators::{Filters, TransferAccumulator};
pub(crate) use ground_area::ground_area_overlay;
pub use ground_area::{scan_ground_area_categorical_overlay, scan_ground_area_overlay};

use rayon::prelude::*;
use rustc_hash::FxHashSet;
use std::collections::{HashMap, VecDeque};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;

use crate::aggregator::cell_hash::CellIdBuildHasher;
use crate::aggregator::exact::{ExactWeight, ScaledTotal};
use crate::aggregator::multi_horizon::coordinates::is_point_in_bbox;
use crate::aggregator::multi_horizon::MultiResolutionConfig;
use crate::aggregator::output_policy::NodataPolicy;
use crate::aggregator::remap::CategoryRemapper;
use crate::aggregator::sampling::{CellPolygonSampler, SamplingPattern};
use crate::crs::transformer::CrsTransformer;
use crate::error::{DggsStreamError, Result};
use crate::grid::{wrap_lon_180, GridKind, PolygonFill};
use crate::raster::mosaic::{MosaicReader, OverlapRule, TileDescriptor};
use crate::raster::prefetch::PrefetchedChunkReader;
use crate::scalar_ops::{
    grid_polygon_to_cells_wkb_into, ContainmentMode, PolygonToCellsError,
    POLYGON_TO_CELLS_MAX_CELLS,
};
use cell_clip::{
    project_cell, visit_cell_spans, CellRings, CellView, GroundAreaClipper, OverlapClipper, SeamRun,
};
#[cfg(test)]
use geometry::cells_in_bbox;
use geometry::{
    cell_end_row, cells_in_bboxes, last_overlapping_tile, periodic_longitude_bounds,
    to_pixel_in_tile, to_pixel_raw, to_pixel_with_turn, wraps_longitude, ProjectedRings,
};
use planning::{
    interpolate_margins, interpolate_window_cols, pad_block_extent, partition_blocks,
    plan_run_chunk_misses, plan_tile, prune_blocks_to_bbox, raw_block_extent, spawn_run_prefetcher,
    widened_window_bytes, window_bytes_per_chunk_row, BlockLayout, BlockNeighbors, ColumnFloor,
    PrefetchSettings, WindowCols,
};
use workers::{
    clip_and_accumulate_cell, interpolate_cell, resolve_deferred_cell, single_owner_mosaic,
    CellOutcome, CellWorkerScratch, DeferredBudget, InterpBlockCtx, InterpOutcome, OnDemandWindows,
    OverlapRun, OverlayBlockCtx, OverlayGeometry,
};

use super::clip::{merge_overlapping_runs, visit_overlap_spans_into, ClipScratch, PixelRun};
use super::interp::{interpolate_wrapping, Interpolation};
use super::window::{
    chunk_col_in_gap, chunk_in_window, chunk_is_absent, supports_native_tiled_window,
    BandSelection, ChunkCache, RowWindow,
};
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
pub(super) const DIRECT_BATCH_CELLS: usize = 16384;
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

/// `bounds` (lon/lat rectangles, on any longitude branch) as rectangles of `tile`'s
/// pixels, padded by one pixel, or `None` unless the tile is north-up lon/lat or Web
/// Mercator, whose columns follow longitude and rows latitude monotonically.
fn shared_bounds_in_pixels(tile: &TileDescriptor, bounds: &[[f64; 4]]) -> Option<Vec<[f64; 4]>> {
    let gt = &tile.reader.metadata.geotransform;
    let axis_aligned = gt.b == 0.0
        && gt.d == 0.0
        && matches!(
            tile.crs_transformer,
            CrsTransformer::Wgs84Identity | CrsTransformer::WebMercatorFast
        );
    if !axis_aligned || bounds.is_empty() {
        return None;
    }
    let mut rects = Vec::with_capacity(bounds.len() * 3);
    for &[w, s, e, n] in bounds {
        // Mercator rows are undefined at the poles: past its latitude limit, the bounds
        // reach the raster's edge row anyway.
        let (s, n) = if matches!(tile.crs_transformer, CrsTransformer::WebMercatorFast) {
            (s.max(-89.999_999), n.min(89.999_999))
        } else {
            (s, n)
        };
        for shift in [-360.0, 0.0, 360.0] {
            let a = to_pixel_raw(tile, w + shift, s)?;
            let b = to_pixel_raw(tile, e + shift, n)?;
            rects.push([
                a.0.min(b.0) - 1.0,
                a.1.min(b.1) - 1.0,
                a.0.max(b.0) + 1.0,
                a.1.max(b.1) + 1.0,
            ]);
        }
    }
    Some(rects)
}

/// The rejection bounds among `bounds` that may meet a window of tile `tile_idx`, so
/// points in the window may belong to their tiles. Each tile's rejection bounds contain
/// every point it [contains](TileDescriptor::contains). Conservative: when the window's
/// extent wraps, spans every longitude or cannot be computed, every bound is returned,
/// and unordered bounds become the whole globe.
fn bounds_meeting_window(
    mosaic: &MosaicReader,
    tile_idx: usize,
    rows: &Range<u32>,
    cols: &Range<u32>,
    bounds: impl Iterator<Item = [f64; 4]>,
) -> Vec<[f64; 4]> {
    const WORLD: [f64; 4] = [-540.0, -90.0, 540.0, 90.0];
    // False for NaN as well as reversed bounds.
    let ordered = |lo: f64, hi: f64| lo <= hi;
    let bounds = bounds.map(|b| {
        if ordered(b[0], b[2]) && ordered(b[1], b[3]) {
            b
        } else {
            WORLD
        }
    });
    let extent = raw_block_extent(&mosaic.tiles[tile_idx], rows, cols)
        .filter(|e| !e.full_lon && ordered(e.west, e.east) && ordered(e.south, e.north));
    let Some(e) = extent else {
        return bounds.collect();
    };
    bounds
        .filter(|&[w, s, east, n]| {
            // The extent's longitudes are offsets from its centre. Either extent may sit on
            // another longitude branch.
            let (west, east_lon) = (e.centre_lon + e.west, e.centre_lon + e.east);
            e.south <= n
                && e.north >= s
                && [-360.0, 0.0, 360.0]
                    .iter()
                    .any(|shift| west + shift <= east && east_lon + shift >= w)
        })
        .collect()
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

/// Where the blocks still to come on the current tile begin: a cell whose rows end by
/// then can receive no more pixels.
struct Completion {
    /// The first row any remaining block of the tile starts at.
    rows: i64,
    /// The same per column band, when the plan's bands are disjoint.
    cols: Option<ColumnFloor>,
}

impl Completion {
    /// The first row a remaining block overlapping columns `cols` starts at.
    fn of(&self, cols: Option<(i64, i64)>) -> i64 {
        match (&self.cols, cols) {
            (Some(floor), Some((c0, c1))) => floor.rows_for(c0, c1).max(self.rows),
            _ => self.rows,
        }
    }
}

/// A cell an overlay has started and not finished.
struct Pending<A> {
    acc: A,
    /// Whether any pixel (valid or not) overlapped it.
    touched: bool,
    /// Exclusive end row in `last_tile`, once the cell has been located on that tile.
    end_row: Option<i64>,
    /// The pixel columns `start..end` the cell's polygons (every longitude copy) span on
    /// `last_tile`, when known. Lets a cell finish while later blocks only touch other
    /// columns; `None` finishes it by rows alone (pole cells, rolled-up parents).
    cols: Option<(i64, i64)>,
    /// The last tile whose footprint the cell may overlap.
    last_tile: usize,
}

#[derive(Default)]
struct BandCoverage {
    valid_area: Vec<ExactWeight>,
    covered_area: ExactWeight,
}

struct CoverageFilter {
    minimum: f64,
    cells: Vec<HashMap<u64, BandCoverage, CellIdBuildHasher>>,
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
    pub(super) fn can_run_parallel(&self) -> bool {
        rayon::current_thread_index().is_none() && !matches!(self, Self::Serial)
    }

    #[inline]
    pub(super) fn should_run_parallel(&self, len: usize, min_len: usize) -> bool {
        len >= min_len && self.can_run_parallel()
    }

    #[inline]
    pub(super) fn num_threads(&self) -> usize {
        match self {
            Self::Serial => 1,
            Self::Ambient => rayon::current_num_threads().max(1),
            Self::Dedicated(pool) => pool.current_num_threads().max(1),
        }
    }

    #[inline]
    pub(super) fn install<R: Send>(&self, f: impl FnOnce() -> R + Send) -> R {
        match self {
            Self::Dedicated(pool) => pool.install(f),
            Self::Ambient => f(),
            Self::Serial => unreachable!(),
        }
    }
}

/// Records a Rayon worker's wall and CPU time for [`crate::run_profile::Phase::TransferWorker`]
/// once per worker batch when dropped, avoiding per-cell timer or atomic overhead.
struct WorkerPhaseGuard<'a> {
    profile: Option<&'a crate::run_profile::RunProfile>,
    timer: Option<crate::run_profile::PhaseTimer>,
}

impl<'a> WorkerPhaseGuard<'a> {
    fn new(profile: Option<&'a crate::run_profile::RunProfile>) -> Self {
        Self {
            timer: profile.map(|_| crate::run_profile::PhaseTimer::start()),
            profile,
        }
    }
}

impl Drop for WorkerPhaseGuard<'_> {
    fn drop(&mut self) {
        if let (Some(profile), Some(timer)) = (self.profile, self.timer.take()) {
            timer.stop(profile, crate::run_profile::Phase::TransferWorker);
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
    /// Neighbor and completion lookups over `blocks`, built on first use.
    block_layout: Option<BlockLayout>,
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
    /// Chunks read for interpolation samples outside a block's window.
    on_demand: OnDemandWindows,
    pending: Vec<HashMap<u64, Pending<A>, CellIdBuildHasher>>,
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
    /// Batches of cells accumulated in parallel by the mass-preserving second pass.
    #[cfg(test)]
    accumulate_batches: usize,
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
        if A::GROUND_AREA {
            A::validate_ground_area(&mosaic, config)?;
        }
        config.validate_coverage_threshold()?;
        let mode = config.transfer;
        if config.require_aggregation_budget {
            return Err(DggsStreamError::InvalidParameter(format!(
                "aggregation_budget_mb applies only to assign_centers; scan selected '{}'. Pass transfer='assign_centers' or drop aggregation_budget_mb",
                mode.as_str()
            )));
        }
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
        if config.should_compact_children() {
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
        let allow_chunk_row_window = matches!(
            mode,
            TransferMode::Overlay {
                mass_preserve: false,
                ..
            } | TransferMode::Interpolate(_)
        );
        let grid = config.grid;
        let resolutions = config.resolutions.clone();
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
        let mut blocks = Vec::new();
        if !resolutions.is_empty() {
            let finest_res = resolutions.iter().copied().max().unwrap_or(0);
            let coarsest_res = resolutions.iter().copied().min().unwrap_or(0);
            let any_coarse = resolutions
                .iter()
                .any(|&r| grid.spec().max_cell_diameter_km(r) > COARSE_CELL_DIAMETER_KM);
            // Cells finish by their own rows and columns (see `Completion`), so a band's
            // cells are released as it advances even when they cannot emit directly
            // (coverage filter, nested rollup, several tiles). Inclusive mean bounds
            // compare a sum whose rounding depends on the block shape, so they keep the
            // full-width (row-order) reduction.
            let allow_col_split = !any_coarse
                && A::SUPPORTS_MERGE
                && matches!(
                    mode,
                    TransferMode::Overlay {
                        mass_preserve: false,
                        ..
                    } | TransferMode::Interpolate(_)
                )
                && config.min_mean.is_none()
                && config.max_mean.is_none();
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
                    allow_col_split,
                    config.decode_budget_bytes,
                    &mut blocks,
                );
            }
            if let Some(bbox) = config.bbox {
                blocks = prune_blocks_to_bbox(&mosaic, bbox, blocks);
                if A::GROUND_AREA {
                    blocks = ground_area::trim_blocks_to_bbox(&mosaic, bbox, blocks);
                }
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
                        cells: (0..res_count)
                            .map(|_| HashMap::with_hasher(CellIdBuildHasher))
                            .collect(),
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
            block_layout: None,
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
            on_demand: OnDemandWindows::new(config.profile.clone()),
            pending: (0..res_count)
                .map(|_| HashMap::with_hasher(CellIdBuildHasher))
                .collect(),
            output: VecDeque::new(),
            transform_failures: 0,
            failure: None,
            failure_counter: config.transform_failure_counter.clone(),
            strict_transforms: config.strict_transforms,
            profile: config.profile.clone(),
            #[cfg(test)]
            overlap_batches: 0,
            #[cfg(test)]
            accumulate_batches: 0,
            #[cfg(test)]
            overlap_retries: 0,
            #[cfg(test)]
            overlay_passes: 0,
        })
    }

    /// The plan's neighbor and completion lookups, built once on first use (after any
    /// test has finished editing `blocks`).
    fn layout(&mut self) -> &BlockLayout {
        if self
            .block_layout
            .as_ref()
            .is_none_or(|l| l.row_floor.len() != self.blocks.len())
        {
            self.block_layout = Some(BlockLayout::new(&self.blocks));
        }
        self.block_layout.as_ref().expect("built above")
    }

    /// Run a serialization step under this stream's `aggregation_workers` budget:
    /// `f` receives whether it may use Rayon, and runs on the dedicated pool when one
    /// is configured.
    pub(crate) fn run_serialize<R: Send>(&self, f: impl FnOnce(bool) -> R + Send) -> R {
        match &self.overlap_parallelism {
            _ if !self.overlap_parallelism.can_run_parallel() => f(false),
            OverlapParallelism::Dedicated(pool) => pool.install(|| f(true)),
            _ => f(true),
        }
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
        gap: Option<&Range<u32>>,
    ) -> Result<RowWindow> {
        use crate::run_profile::{Phase, PhaseTimer};
        let window_timer = self.profile.as_ref().map(|_| PhaseTimer::start());
        let decode_timer = self
            .prefetcher
            .is_none()
            .then(|| self.profile.as_ref().map(|_| PhaseTimer::start()))
            .flatten();
        let window = RowWindow::load_bands_skipping(
            tile,
            &self.bands,
            self.selection,
            rows,
            cols,
            gap,
            &mut self.cache,
            self.prefetcher.as_ref(),
            self.profile.as_deref(),
        )?;
        if let (Some(profile), Some(timer)) = (&self.profile, decode_timer) {
            timer.stop(profile, Phase::Decode);
        }
        if let (Some(profile), Some(timer)) = (&self.profile, window_timer) {
            timer.stop(profile, Phase::TransferWindowLoad);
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
            profile.peak(
                Counter::PeakDecodedBytes,
                self.cache.decoded_bytes(self.prefetcher.as_ref()) as u64,
            );
        }
        outcome
    }

    fn process_block(&mut self, block_idx: usize, block: &Block) -> Result<()> {
        let block_output_start = self.output.len();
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
            let (misses, blocks_covered, max_window_chunks) = plan_run_chunk_misses(
                tile,
                &self.blocks[block_idx..run_end],
                &self.bands,
                self.mode,
                self.grid,
                coarsest_res,
                &self.sampling,
            );
            self.prefetch_run_end = block_idx + blocks_covered;
            let chunk_width = tile.reader.chunk_layout.chunk_width.max(1);
            let run_row_chunks = self.blocks[block_idx..self.prefetch_run_end]
                .iter()
                .map(|b| (b.cols.end.div_ceil(chunk_width) - b.cols.start / chunk_width) as usize)
                .max()
                .unwrap_or(tile.reader.chunk_layout.chunks_across as usize);
            self.prefetcher = spawn_run_prefetcher(
                tile,
                misses,
                max_window_chunks,
                run_row_chunks,
                &PrefetchSettings {
                    decode_budget_bytes: self.decode_budget_bytes,
                    resident_bytes: widened_window_bytes(tile, self.bands.len(), max_window_chunks),
                    decode_workers: self.decode_workers,
                    fetch_workers: self.fetch_workers,
                    prefetch_chunks: self.prefetch_chunks,
                    profile: self.profile.as_ref(),
                    skip_all_nodata: supports_native_tiled_window(tile, self.bands.len())
                        .then(|| self.selection.nodata.or(tile.reader.metadata.nodata)),
                },
            );
        }
        match &block.extent {
            None if A::GROUND_AREA => return Err(ground_area::invalid_extent()),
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
                        let cols = interpolate_window_cols(tile, &block.cols, col_margin);
                        let window =
                            self.load_window(tile, rows, cols.cols.clone(), cols.gap.as_ref())?;
                        for res_idx in 0..self.resolutions.len() {
                            let res = self.resolutions[res_idx];
                            let bbox = pad_block_extent(extent, self.grid, res, false);
                            self.interpolate_block_for_res(
                                res, block, bbox, &window, method, &cols,
                            )?;
                        }
                        // Deferred windows end with the block, before the next window
                        // waits for prefetched chunks their budget held back.
                        self.on_demand.release(self.prefetcher.as_ref());
                    }
                    TransferMode::Overlay {
                        weighted,
                        mass_preserve,
                    } => {
                        let window =
                            self.load_window(tile, block.rows.clone(), block.cols.clone(), None)?;
                        if let Some(finest_idx) = self.nested_rollup_finest {
                            let res = self.resolutions[finest_idx];
                            let bbox = pad_block_extent(extent, self.grid, res, true);
                            self.overlay_block_for_res(
                                finest_idx,
                                block_idx,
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
                                    block_idx,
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
        if let Some(profile) = &self.profile {
            let pending_bytes: usize = self
                .pending
                .iter()
                .map(|m| m.len() * (size_of::<u64>() + size_of::<Pending<A>>()))
                .sum();
            profile.peak(
                crate::run_profile::Counter::PeakActiveBytes,
                pending_bytes as u64,
            );
        }
        let finish_timer = self
            .profile
            .as_ref()
            .map(|_| crate::run_profile::PhaseTimer::start());
        let pending_output_start = self.output.len();
        self.finish_cells(block);
        if block_output_start < pending_output_start && pending_output_start < self.output.len() {
            self.merge_finished_rows(block_output_start, pending_output_start);
        }
        if let (Some(profile), Some(timer)) = (&self.profile, finish_timer) {
            timer.stop(profile, crate::run_profile::Phase::TransferReduceFinish);
        }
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

    /// Narrow `block`'s cell-lookup bounds to contiguous non-NoData chunk runs inside `probe_cols`,
    /// returning `None` when the probed window contains only all-NoData chunks.
    #[allow(clippy::too_many_arguments)]
    fn pruned_cell_bboxes<'a>(
        &self,
        tile: &TileDescriptor,
        resolution: u8,
        block: &Block,
        bbox: &'a [f64; 4],
        window: &RowWindow,
        probe_rows: Range<u32>,
        probe_cols: Range<u32>,
        col_pad: u32,
        pad_for_overlap: bool,
        can_prune: bool,
        run_bboxes_buf: &'a mut Vec<[f64; 4]>,
    ) -> Option<&'a [[f64; 4]]> {
        let coarse = self.grid.spec().max_cell_diameter_km(resolution) > COARSE_CELL_DIAMETER_KM;
        let prune_empty = can_prune
            && !coarse
            && A::SUPPORTS_MERGE
            // These modes must inspect boundaries even where the raster is NoData.
            && !self.strict_transforms
            && !A::GROUND_AREA
            && !self.emit_nodata
            && self.coverage_filter.is_none()
            && !A::NEEDS_COVER;
        if !prune_empty {
            return Some(std::slice::from_ref(bbox));
        }
        let Some(runs) = window.data_col_runs(&probe_rows, &probe_cols) else {
            return Some(std::slice::from_ref(bbox));
        };
        let mut clamped: Vec<Range<u32>> = Vec::with_capacity(runs.len());
        for run in runs {
            let start = run.start.saturating_sub(col_pad).max(block.cols.start);
            let end = run.end.saturating_add(col_pad).min(block.cols.end);
            if start >= end {
                continue;
            }
            if let Some(prev) = clamped.last_mut() {
                if start <= prev.end {
                    prev.end = prev.end.max(end);
                    continue;
                }
            }
            clamped.push(start..end);
        }
        if clamped.is_empty() {
            return None;
        }
        if clamped.len() == 1 && clamped[0] == block.cols {
            return Some(std::slice::from_ref(bbox));
        }
        let mapped: Option<Vec<[f64; 4]>> = clamped
            .iter()
            .map(|run| {
                raw_block_extent(tile, &block.rows, run)
                    .map(|ext| pad_block_extent(&ext, self.grid, resolution, pad_for_overlap))
            })
            .collect();
        if let Some(bboxes) = mapped {
            *run_bboxes_buf = bboxes;
            Some(run_bboxes_buf.as_slice())
        } else {
            Some(std::slice::from_ref(bbox))
        }
    }

    fn interpolate_block_for_res(
        &mut self,
        resolution: u8,
        block: &Block,
        bbox: [f64; 4],
        window: &RowWindow,
        method: Interpolation,
        window_cols: &WindowCols,
    ) -> Result<()> {
        let mosaic = Arc::clone(&self.mosaic);
        let tile = &mosaic.tiles[block.tile];
        let single_owner = single_owner_mosaic(&mosaic);
        // Other retained tiles, and files outside the bbox, whose bounds meet the window.
        let (shared_bounds, context_bounds) = if single_owner {
            let rows = window.rows();
            let retained = mosaic
                .tiles
                .iter()
                .enumerate()
                .filter(|&(idx, _)| idx != block.tile)
                .map(|(_, t)| t.crs_transformer.rejection_bounds(t.bounds_wgs84));
            (
                bounds_meeting_window(&mosaic, block.tile, &rows, &window_cols.cols, retained),
                bounds_meeting_window(
                    &mosaic,
                    block.tile,
                    &rows,
                    &window_cols.cols,
                    mosaic.context_bounds().map(|(_, b)| b),
                ),
            )
        } else {
            (Vec::new(), Vec::new())
        };
        let cell_list_timer = self
            .profile
            .as_ref()
            .map(|_| crate::run_profile::PhaseTimer::start());
        let mut run_bboxes_buf = Vec::new();
        let Some(cell_bboxes) = self.pruned_cell_bboxes(
            tile,
            resolution,
            block,
            &bbox,
            window,
            window.rows(),
            window_cols.cols.clone(),
            method.margin().saturating_add(1),
            false,
            // Wrapped taps reach across the seam modulo the width; run expansion is linear.
            self.sampling.is_single_point()
                && !window_cols.wraps
                && window_cols.gap.is_none()
                && shared_bounds.is_empty()
                && context_bounds.is_empty(),
            &mut run_bboxes_buf,
        ) else {
            if let (Some(profile), Some(timer)) = (&self.profile, cell_list_timer) {
                timer.stop(profile, crate::run_profile::Phase::TransferCellList);
            }
            return Ok(());
        };
        let cells = cells_in_bboxes(
            self.grid,
            cell_bboxes,
            resolution,
            ContainmentMode::ContainsCentroid,
            &self.overlap_parallelism,
        )?;
        if let (Some(profile), Some(timer)) = (&self.profile, cell_list_timer) {
            timer.stop(profile, crate::run_profile::Phase::TransferCellList);
        }
        let periodic_lon = periodic_longitude_bounds(tile).is_some();
        let histogram_bins_arc = self.histogram_bins.clone();
        let remapper_arc = self.remapper.clone();
        let all_bounds: Vec<[f64; 4]> = shared_bounds
            .iter()
            .chain(&context_bounds)
            .copied()
            .collect();
        let shared_pixels = shared_bounds_in_pixels(tile, &all_bounds);
        let ctx = InterpBlockCtx {
            grid: self.grid,
            mosaic: &mosaic,
            tile,
            tile_idx: block.tile,
            window,
            method,
            sampling: &self.sampling,
            periodic_lon,
            // A seam window of a 360° tile wraps samples and taps across its
            // west/east edge.
            wrap_cols: window_cols.wraps,
            gap: window_cols.gap.clone(),
            loaded_cols: window_cols.cols.clone(),
            tile_wraps: wraps_longitude(tile),
            shared_bounds: &shared_bounds,
            context_bounds: &context_bounds,
            shared_pixels: shared_pixels.as_deref(),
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
        let on_demand = &mut self.on_demand;
        let (bands, selection) = (&self.bands, self.selection);
        // Deferred windows get the budget the block's window leaves (see `plan_tile`).
        let window_rows = window.rows();
        let chunk_height = tile.reader.chunk_layout.chunk_height.max(1);
        let window_chunk_rows = if window_rows.is_empty() {
            0
        } else {
            ((window_rows.end - 1) / chunk_height - window_rows.start / chunk_height + 1) as usize
        };
        let budget = DeferredBudget {
            prefetcher: self.prefetcher.as_ref(),
            serial_bytes_left: self.decode_budget_bytes.saturating_sub(
                window_chunk_rows.saturating_mul(window_bytes_per_chunk_row(tile, bands.len())),
            ),
            main_tile: tile.tile_idx,
            main_cache: &self.cache,
        };
        // Cells needing samples outside the window are read on demand, serially and in
        // cell order, so results do not depend on the worker count.
        let mut apply_outcome = |cell: u64, outcome: InterpOutcome<A>| -> Result<()> {
            let outcome = match outcome {
                InterpOutcome::Deferred => {
                    resolve_deferred_cell(cell, &ctx, on_demand, bands, selection, &budget)?
                }
                outcome => outcome,
            };
            match outcome {
                InterpOutcome::Skip | InterpOutcome::Deferred => {}
                InterpOutcome::Failed => failures += 1,
                InterpOutcome::Emit(acc) => output.push_back((resolution, cell, acc)),
            }
            Ok(())
        };

        let profile = self.profile.as_deref();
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
                    outcomes
                        .par_chunks_mut(16)
                        .zip(batch.par_chunks(16))
                        .for_each_init(
                            || WorkerPhaseGuard::new(profile),
                            |_guard, (out_chunk, cell_chunk)| {
                                for (out, &cell) in out_chunk.iter_mut().zip(cell_chunk) {
                                    *out = interpolate_cell(cell, &ctx);
                                }
                            },
                        );
                });
                let reduce_timer = profile.map(|_| crate::run_profile::PhaseTimer::start());
                for (&cell, outcome) in batch.iter().zip(outcomes.drain(..)) {
                    apply_outcome(cell, outcome)?;
                }
                if let (Some(profile), Some(timer)) = (profile, reduce_timer) {
                    timer.stop(profile, crate::run_profile::Phase::TransferReduceFinish);
                }
            }
        } else {
            let worker_timer = profile.map(|_| crate::run_profile::PhaseTimer::start());
            for &cell in &cells {
                apply_outcome(cell, interpolate_cell(cell, &ctx))?;
            }
            if let (Some(profile), Some(timer)) = (profile, worker_timer) {
                timer.stop(profile, crate::run_profile::Phase::TransferWorker);
            }
        }
        self.record_failures(failures)
    }

    #[allow(clippy::too_many_arguments)]
    fn overlay_block_for_res(
        &mut self,
        res_idx: usize,
        block_idx: usize,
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
        let BlockNeighbors {
            above: any_above,
            below: any_below,
            left: any_left,
            right: any_right,
            overlaps: overlaps_other,
        } = self.layout().neighbors[block_idx];
        let resolution = self.resolutions[res_idx];
        let mosaic = Arc::clone(&self.mosaic);
        let tile = &mosaic.tiles[block.tile];
        let width = i64::from(window.width());
        let rows = (i64::from(block.rows.start), i64::from(block.rows.end));
        let band_width = window.width() as usize;
        // Cells this large are assigned whole pixels by centre (see below).
        let coarse = self.grid.spec().max_cell_diameter_km(resolution) > COARSE_CELL_DIAMETER_KM;
        let cells = if coarse {
            Vec::new()
        } else {
            let cell_list_timer = self
                .profile
                .as_ref()
                .map(|_| crate::run_profile::PhaseTimer::start());
            let mut run_bboxes_buf = Vec::new();
            let Some(cell_bboxes) = self.pruned_cell_bboxes(
                tile,
                resolution,
                block,
                &bbox,
                window,
                block.rows.clone(),
                block.cols.clone(),
                0,
                true,
                !mass_preserve,
                &mut run_bboxes_buf,
            ) else {
                if let (Some(profile), Some(timer)) = (&self.profile, cell_list_timer) {
                    timer.stop(profile, crate::run_profile::Phase::TransferCellList);
                }
                return Ok(());
            };
            let cells = cells_in_bboxes(
                self.grid,
                cell_bboxes,
                resolution,
                ContainmentMode::Covers,
                &self.overlap_parallelism,
            )?;
            if let (Some(profile), Some(timer)) = (&self.profile, cell_list_timer) {
                timer.stop(profile, crate::run_profile::Phase::TransferCellList);
            }
            cells
        };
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
        let selected = (!(!mass_preserve && !coarse && A::SUPPORTS_MERGE)
            && (bbox_filter.is_some() || several_tiles))
            .then(|| {
                (0..band_width * block.rows.len())
                    .map(|_| AtomicU8::new(0))
                    .collect::<Vec<_>>()
            });
        // `min_mean` and `max_mean` compare the rounded mean with an inclusive bound.
        // Slice accumulation sums in a different order than per-pixel updates, so a
        // mean that is exactly on the bound could land one ulp outside it. Keep the
        // per-pixel order whenever such a filter is set.
        let mean_filtered = self.filters.min_mean.is_some() || self.filters.max_mean.is_some();
        let contribute_run = |pending: &mut Pending<A>,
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
            let is_selected = |offset: usize| match selected.as_ref() {
                Some(cache) => {
                    // Each byte caches only this predicate. Concurrent misses compute the
                    // same value, so no other memory needs synchronizing.
                    let entry = &cache[start + offset];
                    match entry.load(Ordering::Relaxed) {
                        0 => {
                            let keep = pixel_selected(offset);
                            entry.store(if keep { 2 } else { 1 }, Ordering::Relaxed);
                            keep
                        }
                        value => value == 2,
                    }
                }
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
                        c.covered_area
                            .add_assign(ExactWeight::from_count(len as u64));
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
                            c.valid_area[slot].add_assign(ExactWeight::from_count(valid as u64));
                        }
                    }
                } else {
                    for index in index..index + len {
                        let col = index - row_off * band_width;
                        pending.acc.cover(run.area);
                        if let Some(c) = coverage.as_mut() {
                            c.covered_area
                                .add_assign(ExactWeight::from_weight_or_zero(run.area));
                        }
                        for slot in 0..band_count {
                            if let Some(sample) = window.band_value_at(slot, row_off, col) {
                                if let Some(c) = coverage.as_mut() {
                                    c.valid_area[slot]
                                        .add_assign(ExactWeight::from_weight_or_zero(run.area));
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
            let ground_row_areas: Vec<f64> = if A::GROUND_AREA {
                block
                    .rows
                    .clone()
                    .map(|r| crate::raster::ground_area::wgs84_pixel_area(gt, 0, r as usize))
                    .collect::<Result<_>>()?
            } else {
                Vec::new()
            };
            let corners_always_suffice =
                edges::window_corners_suffice(grid, resolution, tile, bbox);
            // When the block's exact WGS84 extent lies wholly inside the query bbox,
            // every pixel in the block is selected so per-pixel bbox checks can be skipped.
            let block_bbox = bbox_filter.filter(|&[bw, bs, be, bn]| {
                if !matches!(tile.crs_transformer, CrsTransformer::Wgs84Identity)
                    || gt.b != 0.0
                    || gt.d != 0.0
                    || bw > be
                {
                    return true;
                }
                let x0 = gt.c0 + f64::from(block.cols.start) * gt.a;
                let x1 = gt.c0 + f64::from(block.cols.end) * gt.a;
                let y0 = gt.f0 + f64::from(block.rows.start) * gt.e;
                let y1 = gt.f0 + f64::from(block.rows.end) * gt.e;
                let (min_x, max_x) = (x0.min(x1), x0.max(x1));
                let (min_y, max_y) = (y0.min(y1), y0.max(y1));
                let enclosed = min_x >= -180.0
                    && max_x <= 180.0
                    && (max_x < 180.0 || be >= 180.0)
                    && min_x >= bw
                    && max_x <= be
                    && min_y >= bs
                    && max_y <= bn;
                !enclosed
            });
            let ctx = OverlayBlockCtx {
                grid,
                mosaic: &mosaic,
                tile,
                tile_idx: block.tile,
                several_tiles,
                window,
                longitude_bounds,
                corners_always_suffice,
                rows,
                cols: block.cols.clone(),
                width,
                band_count,
                weighted,
                track_quantiles,
                need_coverage: self.coverage_filter.is_some(),
                emit_nodata,
                bbox: block_bbox,
                histogram_bins,
                remapper,
                mean_filtered,
                ground_row_areas: &ground_row_areas,
            };
            let use_parallel = cells.len() >= MIN_PARALLEL_DIRECT_CELLS
                && rayon::current_thread_index().is_none()
                && !matches!(self.overlap_parallelism, OverlapParallelism::Serial);
            let cols_start = i64::from(block.cols.start);
            let cols_end = i64::from(block.cols.end);
            // Cells wholly inside a single isolated block rectangle on a single-tile
            // raster can emit straight to `output` without round-tripping through `pending`.
            let can_bypass_pending = !several_tiles
                && self.nested_rollup_finest.is_none()
                && self.coverage_filter.is_none()
                && !overlaps_other;
            let pending_map = &mut self.pending[res_idx];
            let output = &mut self.output;
            let filters = self.filters;
            let mut cov_map = self.coverage_filter.as_mut().map(|f| &mut f.cells[res_idx]);
            let mut skipped = 0u64;
            let mut apply_outcome = |cell: u64, outcome: CellOutcome<A>| -> Result<()> {
                match outcome {
                    CellOutcome::Skipped {
                        end_row,
                        nodata_fast_path,
                    } => {
                        skipped += u64::from(nodata_fast_path);
                        if several_tiles && !pending_map.is_empty() {
                            if let Some(pending) = pending_map.get_mut(&cell) {
                                if block.tile == pending.last_tile {
                                    pending.end_row = Some(end_row);
                                }
                            }
                        }
                    }
                    CellOutcome::Failed => failures += 1,
                    CellOutcome::Invalid(err) => return Err(err),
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
                                cols: None,
                                last_tile: if several_tiles {
                                    last_overlapping_tile(&mosaic, grid, cell, block.tile)
                                } else {
                                    block.tile
                                },
                            });
                            pending.cols = None;
                            if block.tile == pending.last_tile {
                                pending.end_row = Some(end_row);
                            }
                            let mut coverage = cov_map.as_mut().map(|map| {
                                map.entry(cell).or_insert_with(|| BandCoverage {
                                    valid_area: vec![ExactWeight::ZERO; band_count],
                                    covered_area: ExactWeight::ZERO,
                                })
                            });
                            for run in overlaps.drain(..) {
                                let weight = if weighted { run.area } else { 1.0 };
                                contribute_run(pending, coverage.as_deref_mut(), run, weight);
                            }
                        }
                    }
                    CellOutcome::Accumulated {
                        start_row,
                        end_row,
                        start_col,
                        end_col,
                        acc,
                        touched,
                        coverage: cell_cov,
                    } => {
                        if can_bypass_pending
                            && (!any_above || start_row >= rows.0)
                            && (!any_below || end_row <= rows.1)
                            && (!any_left || start_col >= cols_start)
                            && (!any_right || end_col <= cols_end)
                        {
                            debug_assert!(!pending_map.contains_key(&cell));
                            let keep = acc.has_samples() || (emit_nodata && touched);
                            if keep && acc.passes(&filters) {
                                output.push_back((resolution, cell, acc));
                            }
                            return Ok(());
                        }
                        let last_tile = if several_tiles {
                            last_overlapping_tile(&mosaic, grid, cell, block.tile)
                        } else {
                            block.tile
                        };
                        match pending_map.entry(cell) {
                            std::collections::hash_map::Entry::Vacant(slot) => {
                                let here = block.tile == last_tile;
                                slot.insert(Pending {
                                    acc,
                                    touched,
                                    end_row: here.then_some(end_row),
                                    cols: here.then_some((start_col, end_col)),
                                    last_tile,
                                });
                            }
                            std::collections::hash_map::Entry::Occupied(mut slot) => {
                                let pending = slot.get_mut();
                                pending.acc.merge_from(&acc);
                                pending.acc.check_finite()?;
                                pending.touched |= touched;
                                if block.tile == pending.last_tile {
                                    pending.end_row = Some(end_row);
                                    pending.cols = Some((start_col, end_col));
                                }
                            }
                        }
                        if let (Some(map), Some(cov)) = (cov_map.as_mut(), cell_cov) {
                            let entry = map.entry(cell).or_insert_with(|| BandCoverage {
                                valid_area: vec![ExactWeight::ZERO; band_count],
                                covered_area: ExactWeight::ZERO,
                            });
                            entry.covered_area.add_assign(cov.covered_area);
                            for (dst, src) in entry.valid_area.iter_mut().zip(cov.valid_area) {
                                dst.add_assign(src);
                            }
                        }
                    }
                }
                Ok(())
            };

            let profile = self.profile.as_deref();
            if use_parallel {
                let mut outcomes: Vec<CellOutcome<A>> = Vec::new();
                for batch in cells.chunks(DIRECT_BATCH_CELLS) {
                    #[cfg(test)]
                    {
                        self.overlap_batches += 1;
                    }
                    outcomes.resize_with(batch.len(), CellOutcome::default);
                    let mut run_batch = || {
                        outcomes
                            .par_chunks_mut(16)
                            .zip(batch.par_chunks(16))
                            .for_each_init(
                                || (CellWorkerScratch::default(), WorkerPhaseGuard::new(profile)),
                                |(scratch, _guard), (out_chunk, cell_chunk)| {
                                    for (out, &cell) in out_chunk.iter_mut().zip(cell_chunk) {
                                        *out = clip_and_accumulate_cell(cell, &ctx, scratch);
                                    }
                                },
                            );
                    };
                    match &self.overlap_parallelism {
                        OverlapParallelism::Dedicated(pool) => pool.install(run_batch),
                        OverlapParallelism::Ambient => run_batch(),
                        OverlapParallelism::Serial => unreachable!(),
                    }
                    let reduce_timer = profile.map(|_| crate::run_profile::PhaseTimer::start());
                    for (&cell, outcome) in batch.iter().zip(outcomes.drain(..)) {
                        apply_outcome(cell, outcome)?;
                    }
                    if let (Some(profile), Some(timer)) = (profile, reduce_timer) {
                        timer.stop(profile, crate::run_profile::Phase::TransferReduceFinish);
                    }
                }
            } else {
                let worker_timer = profile.map(|_| crate::run_profile::PhaseTimer::start());
                let mut direct_scratch = CellWorkerScratch::default();
                for &cell in &cells {
                    let outcome = clip_and_accumulate_cell(cell, &ctx, &mut direct_scratch);
                    apply_outcome(cell, outcome)?;
                }
                if let (Some(profile), Some(timer)) = (profile, worker_timer) {
                    timer.stop(profile, crate::run_profile::Phase::TransferWorker);
                }
            }
            if skipped > 0 {
                if let Some(profile) = profile {
                    profile.count(crate::run_profile::Counter::CellsSkipped, skipped);
                }
            }
            return self.record_failures(failures);
        }

        // Time the fused serial clip/accumulate work, pausing the caller's clock
        // during parallel batches whose worker clocks are summed separately.
        let profile = self.profile.as_deref();
        // Coarse cells are exactly those holding a pixel centre.
        let cells = if coarse {
            let timer = profile.map(|_| crate::run_profile::PhaseTimer::start());
            let owners = owners_of_block();
            let mut cells: Vec<u64> = owners.iter().flatten().copied().collect();
            cells.sort_unstable();
            cells.dedup();
            if let (Some(profile), Some(timer)) = (profile, timer) {
                timer.stop(profile, crate::run_profile::Phase::TransferCellList);
            }
            pixel_cells = Some(owners);
            cells
        } else {
            cells
        };
        let mut serial_worker = WorkerPhaseGuard::new(profile);
        let geometry = OverlayGeometry {
            grid,
            tile,
            longitude_bounds,
            corners_always_suffice: edges::window_corners_suffice(grid, resolution, tile, bbox),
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
                drop(serial_worker);
                let mut run_prep = || {
                    prepared
                        .par_chunks_mut(8)
                        .zip(batch.par_chunks(8))
                        .for_each_init(
                            || (ClipScratch::default(), WorkerPhaseGuard::new(profile)),
                            |(scratch, _guard), (prep_chunk, id_chunk)| {
                                for ((end, pixels), &id) in prep_chunk.iter_mut().zip(id_chunk) {
                                    pixels.clear();
                                    *end =
                                        geometry.clip(id, pixels, MAX_PREPARED_OVERLAPS, scratch);
                                }
                            },
                        );
                };
                match &self.overlap_parallelism {
                    OverlapParallelism::Dedicated(pool) => pool.install(run_prep),
                    OverlapParallelism::Ambient => run_prep(),
                    OverlapParallelism::Serial => unreachable!(),
                }
                serial_worker = WorkerPhaseGuard::new(profile);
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
                cols: None,
                last_tile: if several_tiles {
                    last_overlapping_tile(&mosaic, grid, cell, block.tile)
                } else {
                    block.tile
                },
            });
            pending.cols = None;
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
                        valid_area: vec![ExactWeight::ZERO; band_count],
                        covered_area: ExactWeight::ZERO,
                    })
                });
                for run in overlaps.drain(..) {
                    let weight = if weighted { run.area } else { 1.0 };
                    contribute_run(pending, coverage.as_deref_mut(), run, weight);
                }
            }
        }
        // Denominators are complete. Cells can now consume their normalized weights
        // independently, preserving the order of observations in each accumulator.
        let accumulate = |pending: &mut Pending<A>, runs: &[OverlapRun]| {
            for &run in runs {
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
        };
        let mut start = 0;
        if self
            .overlap_parallelism
            .should_run_parallel(cell_ends.len(), MIN_PARALLEL_DIRECT_CELLS)
        {
            let mut work = Vec::new();
            for batch in cell_ends.chunks(DIRECT_BATCH_CELLS) {
                #[cfg(test)]
                {
                    self.accumulate_batches += 1;
                }
                for &(cell, end) in batch {
                    let pending = pending_map.remove(&cell).expect("cell remains pending");
                    work.push((cell, pending, &overlaps[start..end]));
                    start = end;
                }
                drop(serial_worker);
                self.overlap_parallelism.install(|| {
                    work.par_chunks_mut(16).for_each_init(
                        || WorkerPhaseGuard::new(profile),
                        |_guard, chunk| {
                            for (_, pending, runs) in chunk {
                                accumulate(pending, runs);
                            }
                        },
                    );
                });
                serial_worker = WorkerPhaseGuard::new(profile);
                pending_map.extend(work.drain(..).map(|(cell, pending, _)| (cell, pending)));
            }
        } else {
            for (cell, end) in cell_ends {
                let pending = pending_map.get_mut(&cell).expect("cell remains pending");
                accumulate(pending, &overlaps[start..end]);
                start = end;
            }
        }
        drop(serial_worker);
        self.record_failures(failures)
    }

    /// Merge this block's two sorted runs in scan resolution and cell order.
    /// Only rows flushed from pending need a temporary buffer.
    fn merge_finished_rows(&mut self, block_start: usize, pending_start: usize) {
        let mut rank = [0usize; 256];
        for (i, &res) in self.resolutions.iter().enumerate() {
            rank[usize::from(res)] = i;
        }
        let key = |row: &(u8, u64, A)| (rank[usize::from(row.0)], row.1);
        let mut pending = self.output.split_off(pending_start);
        self.output.rotate_left(block_start);
        for _ in block_start..pending_start {
            let direct = self.output.pop_front().expect("direct row");
            while pending.front().is_some_and(|row| key(row) < key(&direct)) {
                self.output
                    .push_back(pending.pop_front().expect("pending row"));
            }
            self.output.push_back(direct);
        }
        self.output.append(&mut pending);
    }

    /// Move the cells no later pixel can reach from `pending` to the output.
    fn finish_cells(&mut self, block: &Block) {
        let last_overall = self.next_block >= self.blocks.len();
        let next_block = self.next_block;
        let same_tile_next = self
            .blocks
            .get(next_block)
            .is_some_and(|b| b.tile == block.tile);
        let (end, col_floor) = if same_tile_next {
            let layout = self.layout();
            (
                i64::from(layout.row_floor[next_block]),
                layout.col_floor(next_block),
            )
        } else {
            (i64::from(block.rows.end), None)
        };
        let floor = Completion {
            rows: end,
            cols: col_floor,
        };
        if let Some(finest_idx) = self.nested_rollup_finest {
            self.finish_resolution_cells(finest_idx, block, last_overall, &floor, true);
        }
        for res_idx in 0..self.resolutions.len() {
            if self.nested_rollup_finest == Some(res_idx) {
                continue;
            }
            self.finish_resolution_cells(res_idx, block, last_overall, &floor, false);
        }
    }

    fn finish_resolution_cells(
        &mut self,
        res_idx: usize,
        block: &Block,
        last_overall: bool,
        floor: &Completion,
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
                            && (p.end_row.is_some_and(|row| row <= floor.of(p.cols))
                                || block.last_of_tile))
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
                let mut waiting = std::collections::HashSet::with_capacity_and_hasher(
                    self.pending[finest_idx].len(),
                    CellIdBuildHasher,
                );
                waiting.extend(
                    self.pending[finest_idx]
                        .keys()
                        .filter_map(|&child| self.grid.parent(child, resolution)),
                );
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
                // Compared exactly, so a cell exactly at the cutoff passes whatever
                // order its areas were summed in.
                (Some(filter), Some(coverage)) => pending.acc.retain_covered(
                    &coverage.valid_area,
                    &ScaledTotal::new(coverage.covered_area, filter.minimum),
                ),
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
                        cols: None,
                        last_tile,
                    });
                }
            }
            if let (Some(filter), Some(child_cov)) = (self.coverage_filter.as_mut(), cov) {
                let parent_cov = filter.cells[parent_idx].entry(parent).or_default();
                if parent_cov.valid_area.len() < child_cov.valid_area.len() {
                    parent_cov
                        .valid_area
                        .resize(child_cov.valid_area.len(), ExactWeight::ZERO);
                }
                for (dst, &src) in parent_cov.valid_area.iter_mut().zip(&child_cov.valid_area) {
                    dst.add_assign(src);
                }
                parent_cov.covered_area.add_assign(child_cov.covered_area);
            }
        }
    }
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
