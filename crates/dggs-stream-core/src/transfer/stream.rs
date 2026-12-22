//! The streaming driver of the `interpolate` and `overlay` transfer modes.

mod accumulators;
mod cell_clip;
mod compaction;
mod edges;
mod geometry;
mod ground_area;
mod overlap_cache;
mod planning;
mod source;
mod workers;
pub use accumulators::{Filters, TransferAccumulator};
pub(crate) use ground_area::ground_area_overlay;
pub use ground_area::{scan_ground_area_categorical_overlay, scan_ground_area_overlay};
pub use overlap_cache::{OverlapCache, DEFAULT_OVERLAP_CACHE_BYTES};
pub use source::{TransferBlocks, TransferChunk};

use rayon::prelude::*;
use rustc_hash::FxHashSet;
use std::collections::{HashMap, VecDeque};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;

use crate::aggregator::cell_hash::CellIdBuildHasher;
use crate::aggregator::multi_horizon::coordinates::is_point_in_bbox;
use crate::aggregator::multi_horizon::MultiResolutionConfig;
use crate::aggregator::output_policy::NodataPolicy;
use crate::aggregator::remap::CategoryRemapper;
use crate::aggregator::sampling::{CellPolygonSampler, SamplingPattern};
use crate::crs::transformer::CrsTransformer;
use crate::error::{DggsStreamError, Result};
use crate::grid::{wrap_lon_180, GridKind, PolygonFill};
use crate::raster::mosaic::{MosaicReader, OverlapRule, TileDescriptor, TileOwner};
use crate::raster::prefetch::PrefetchedChunkReader;
use crate::scalar_ops::{
    grid_polygon_to_cells_wkb_into, ContainmentMode, PolygonToCellsError,
    POLYGON_TO_CELLS_MAX_CELLS,
};
use crate::source::ChunkSource;
use cell_clip::{project_cell, visit_cell_spans, CellRings, CellView, GroundAreaClipper, SeamRun};
#[cfg(test)]
use geometry::cells_in_bbox;
use geometry::{
    cell_end_row, cells_in_bboxes, last_overlapping_tile, periodic_longitude_bounds,
    to_pixel_in_tile, to_pixel_raw, to_pixel_with_turn, wraps_longitude, ProjectedRings,
};
use planning::{
    pad_block_extent, partition_blocks, plan_tile, prune_blocks_to_bbox, raw_block_extent,
    window_bytes_per_chunk_row, BlockNeighbors, ColumnFloor, WindowCols,
};
use workers::{
    accumulate_cell_geometry, cell_geometry, clip_and_accumulate_cell, interpolate_cell,
    resolve_deferred_cell, single_owner_mosaic, CellOutcome, CellWorkerScratch, DeferredBudget,
    InterpBlockCtx, InterpOutcome, OnDemandWindows, OverlapRun, OverlayBlockCtx, OverlayGeometry,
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
            // The extent's longitudes are offsets from its center. Either extent may sit on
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
    valid_area: Vec<f64>,
    covered_area: f64,
}

struct CoverageFilter {
    minimum: f64,
    cells: Vec<HashMap<u64, BandCoverage, CellIdBuildHasher>>,
}

pub(crate) enum OverlapParallelism {
    Serial,
    Ambient,
    Dedicated(Arc<rayon::ThreadPool>),
}

impl OverlapParallelism {
    pub(crate) fn from_workers(workers: Option<usize>) -> Result<Self> {
        Ok(match workers {
            Some(1) => Self::Serial,
            Some(n) => Self::Dedicated(
                crate::aggregator::multi_horizon::controller::shared_aggregation_pool(n)?,
            ),
            None => Self::Ambient,
        })
    }

    #[inline]
    pub(crate) fn can_run_parallel(&self) -> bool {
        rayon::current_thread_index().is_none() && !matches!(self, Self::Serial)
    }

    #[inline]
    pub(super) fn should_run_parallel(&self, len: usize, min_len: usize) -> bool {
        len >= min_len && self.can_run_parallel()
    }

    #[inline]
    pub(crate) fn num_threads(&self) -> usize {
        match self {
            Self::Serial => 1,
            Self::Ambient => rayon::current_num_threads().max(1),
            Self::Dedicated(pool) => pool.current_num_threads().max(1),
        }
    }

    #[inline]
    pub(crate) fn install<R: Send>(&self, f: impl FnOnce() -> R + Send) -> R {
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
    /// The planned blocks, their windows and the bound on the blocks still unread.
    source: TransferBlocks,
    /// Chunks read for interpolation samples outside a block's window.
    on_demand: OnDemandWindows,
    pending: Vec<HashMap<u64, Pending<A>, CellIdBuildHasher>>,
    output: VecDeque<(u8, u64, A)>,
    /// Child-to-parent compaction of finished cells (`compact_children`). Finished
    /// cells pass from `output` through it, and are drained from its ready queue.
    compactor: Option<compaction::TransferCompactor<A>>,
    transform_failures: u64,
    /// Set when a block fails, so later reads cannot mistake the failed scan for EOF.
    failure: Option<String>,
    failure_counter: Option<Arc<AtomicU64>>,
    strict_transforms: bool,
    /// Runtime telemetry, updated once per block.
    profile: Option<Arc<crate::run_profile::RunProfile>>,
    /// Projected Zarr output can omit second moments when replaying cached spans.
    pub(crate) skip_variance: bool,
    /// Cell overlaps shared with other scans of the same raster geometry.
    overlap_cache: Option<Arc<OverlapCache>>,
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
        if config.should_compact_children() && (!A::SUPPORTS_MERGE || partial_overlay) {
            return invalid("cannot be combined with compaction");
        }
        if config.should_compact_children() && super::compaction_needs_centers(&mosaic) {
            return invalid(
                "cannot be combined with compaction under overlap_rule 'average': each file \
                 emits its own copy of a cell. Use transfer='assign_centers' or another \
                 overlap rule",
            );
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
        let selection = BandSelection {
            band: config.band,
            nodata: config.custom_nodata,
            // Classes are stored values; bins are in calibrated units.
            apply_scale_offset: config.apply_scale_offset
                && (!A::CATEGORICAL || histogram_bins.is_some()),
        };
        let source = TransferBlocks::new(
            Arc::clone(&mosaic),
            config,
            mode,
            sampling.clone(),
            bands.clone(),
            selection,
            &resolutions,
            blocks,
        );
        Ok(Self {
            mosaic,
            grid,
            resolutions,
            nested_rollup_finest,
            mode,
            sampling,
            bands,
            overlap_parallelism: OverlapParallelism::from_workers(config.aggregation_workers)?,
            selection,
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
            source,
            on_demand: OnDemandWindows::new(config.profile.clone()),
            pending: (0..res_count)
                .map(|_| HashMap::with_hasher(CellIdBuildHasher))
                .collect(),
            output: VecDeque::new(),
            compactor: config.should_compact_children().then(|| {
                compaction::TransferCompactor::new(
                    grid,
                    config.compaction_rule,
                    config.compaction_tolerance,
                    config.compaction_budget_bytes.unwrap_or(usize::MAX),
                )
            }),
            transform_failures: 0,
            failure: None,
            failure_counter: config.transform_failure_counter.clone(),
            strict_transforms: config.strict_transforms,
            profile: config.profile.clone(),
            skip_variance: false,
            overlap_cache: config.overlap_cache.clone(),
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

    /// The stream's reader: its planned blocks and the bound on those not yet read.
    pub fn source(&self) -> &TransferBlocks {
        &self.source
    }

    /// Whether every cell has been drained.
    pub fn is_finished(&self) -> bool {
        self.source.is_exhausted()
            && self.output.is_empty()
            && self.compactor.as_ref().is_none_or(|c| c.is_empty())
    }

    /// Every cell not yet drained lies south of this latitude (`-inf` once finished).
    pub fn current_lat_horizon(&self) -> f64 {
        if !self.output.is_empty()
            || self.pending.iter().any(|m| !m.is_empty())
            || self.compactor.as_ref().is_some_and(|c| !c.is_empty())
        {
            // Cells already built may lie north of the remaining blocks.
            return f64::INFINITY;
        }
        self.source.unread_bound()
    }

    /// Cells whose position could not be taken through the raster's CRS.
    pub fn transform_failures(&self) -> u64 {
        self.transform_failures
    }

    /// Process blocks until at least `min_rows` finished cells wait to be drained, or
    /// every block is processed.
    pub fn advance_until_completed(&mut self, min_rows: usize) -> Result<()> {
        self.check_failed()?;
        self.compact_finished();
        while self.ready_len() < min_rows && !self.source.is_exhausted() {
            self.process_next()?;
            self.compact_finished();
        }
        Ok(())
    }

    /// Finished cells ready to drain.
    fn ready_len(&self) -> usize {
        match &self.compactor {
            Some(compactor) => compactor.ready_len(),
            None => self.output.len(),
        }
    }

    fn pop_ready(&mut self) -> Option<(u8, u64, A)> {
        match &mut self.compactor {
            Some(compactor) => compactor.pop_ready(),
            None => self.output.pop_front(),
        }
    }

    /// Pass the finished cells through the compactor, and decompose the groups no
    /// sibling can still join: those the unread blocks cannot reach and whose missing
    /// children are not pending, or every group once the source is exhausted.
    fn compact_finished(&mut self) {
        let Some(compactor) = self.compactor.as_mut() else {
            return;
        };
        for (res, cell, acc) in self.output.drain(..) {
            compactor.push(res, cell, acc);
        }
        if self.source.is_exhausted() {
            compactor.flush_all();
            return;
        }
        self.source.prepare_reach();
        let (pending, resolutions, source) = (&self.pending, &self.resolutions, &self.source);
        compactor.flush_passed(
            source.returned(),
            source.current_run_bound(),
            |area| source.reaches(area),
            |res, cell| {
                resolutions
                    .iter()
                    .position(|&r| r == res)
                    .is_some_and(|idx| pending[idx].contains_key(&cell))
            },
        );
    }

    /// Hand up to `max_rows` finished cells to `consumer`; `0` means the end.
    pub fn drain_into(
        &mut self,
        max_rows: usize,
        mut consumer: impl FnMut(usize, u8, u64, A),
    ) -> Result<usize> {
        self.check_failed()?;
        let mut drained = 0;
        self.compact_finished();
        while drained < max_rows {
            if let Some((resolution, cell, acc)) = self.pop_ready() {
                consumer(drained, resolution, cell, acc);
                drained += 1;
                continue;
            }
            if self.source.is_exhausted() {
                break;
            }
            self.process_next()?;
            self.compact_finished();
        }
        Ok(drained)
    }

    fn check_failed(&self) -> Result<()> {
        match &self.failure {
            Some(reason) => Err(DggsStreamError::StreamFailed(reason.clone())),
            None => Ok(()),
        }
    }

    /// Read and process the next block. A failure is latched: the block is already
    /// passed, so resuming would silently drop its contribution.
    fn process_next(&mut self) -> Result<()> {
        use crate::run_profile::{Counter, Phase, PhaseTimer};
        // The block's time, window reading included, is the transfer kernel's.
        let timer = self.profile.as_ref().map(|_| PhaseTimer::start());
        let outcome = match self.source.next_chunk() {
            Ok(Some(chunk)) => {
                let pixels = chunk.block.rows.len() as u64 * chunk.block.cols.len() as u64;
                self.process_block(chunk).map(|()| pixels)
            }
            Ok(None) => Ok(0),
            Err(e) => Err(e),
        };
        if let (Some(profile), Some(timer)) = (&self.profile, timer) {
            timer.stop(profile, Phase::Kernel);
            profile.count(Counter::Windows, 1);
            profile.count(Counter::PixelsRead, *outcome.as_ref().unwrap_or(&0));
            profile.peak(
                Counter::PeakDecodedBytes,
                self.source.decoded_bytes() as u64,
            );
        }
        if let Err(e) = &outcome {
            self.failure = Some(e.to_string());
        }
        outcome.map(|_| ())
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

    fn process_block(&mut self, chunk: TransferChunk) -> Result<()> {
        let TransferChunk {
            index: block_idx,
            block,
            window,
            window_cols,
        } = chunk;
        let block = &block;
        let block_output_start = self.output.len();
        match (&block.extent, window) {
            (None, _) if A::GROUND_AREA => return Err(ground_area::invalid_extent()),
            (None, _) => self.record_failures(1)?,
            (Some(extent), Some(window)) => match self.mode {
                TransferMode::Interpolate(method) => {
                    let cols = window_cols.expect("interpolate windows carry their columns");
                    for res_idx in 0..self.resolutions.len() {
                        let res = self.resolutions[res_idx];
                        let bbox = pad_block_extent(extent, self.grid, res, false);
                        self.interpolate_block_for_res(res, block, bbox, &window, method, &cols)?;
                    }
                    // Deferred windows end with the block, before the next window
                    // waits for prefetched chunks their budget held back.
                    self.on_demand.release(self.source.prefetcher());
                }
                TransferMode::Overlay {
                    weighted,
                    mass_preserve,
                } => {
                    let finest = self.nested_rollup_finest;
                    for res_idx in 0..self.resolutions.len() {
                        if finest.is_some_and(|f| f != res_idx) {
                            continue;
                        }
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
                TransferMode::AssignCenters | TransferMode::Auto => {}
            },
            (Some(_), None) => {}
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
            prefetcher: self.source.prefetcher(),
            serial_bytes_left: self.source.decode_budget_bytes.saturating_sub(
                window_chunk_rows.saturating_mul(window_bytes_per_chunk_row(tile, bands.len())),
            ),
            main_tile: tile.tile_idx,
            main_cache: self.source.cache(),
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

    /// Projects and clips `cells` against the block of `ctx`, for an [`OverlapCache`].
    fn block_overlaps(
        &self,
        cells: Vec<u64>,
        ctx: &OverlayBlockCtx<'_>,
    ) -> overlap_cache::BlockOverlaps {
        let profile = self.profile.as_deref();
        let parallel = cells.len() >= MIN_PARALLEL_DIRECT_CELLS
            && rayon::current_thread_index().is_none()
            && !matches!(self.overlap_parallelism, OverlapParallelism::Serial);
        // Build many rows in each worker allocation, then concatenate in cell order.
        let build = |chunk: &[u64], scratch: &mut CellWorkerScratch| {
            let mut runs = Vec::new();
            let rows = chunk
                .iter()
                .map(|&cell| {
                    let start = runs.len();
                    let geometry = cell_geometry(cell, ctx, scratch, &mut runs);
                    if !matches!(geometry, overlap_cache::CellGeometry::Ready { .. }) {
                        runs.truncate(start);
                    }
                    (geometry, runs.len())
                })
                .collect();
            overlap_cache::RowBatch { rows, runs }
        };
        let batches = if parallel {
            self.overlap_parallelism.install(|| {
                cells
                    .par_chunks(256)
                    .map_init(
                        || (CellWorkerScratch::default(), WorkerPhaseGuard::new(profile)),
                        |(scratch, _guard), chunk| build(chunk, scratch),
                    )
                    .collect()
            })
        } else {
            let _guard = WorkerPhaseGuard::new(profile);
            vec![build(&cells, &mut CellWorkerScratch::default())]
        };
        overlap_cache::BlockOverlaps::new(cells, batches)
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
        } = self.source.neighbors(block_idx);
        let resolution = self.resolutions[res_idx];
        let mosaic = Arc::clone(&self.mosaic);
        let tile = &mosaic.tiles[block.tile];
        let width = i64::from(window.width());
        let rows = (i64::from(block.rows.start), i64::from(block.rows.end));
        let band_width = window.width() as usize;
        // Cells this large are assigned whole pixels by center (see below).
        let coarse = self.grid.spec().max_cell_diameter_km(resolution) > COARSE_CELL_DIAMETER_KM;
        let several_tiles = mosaic.tiles.len() > 1;
        // Pixels are selected by their centers.
        let centers = |r: &Range<u32>| (f64::from(r.start) + 0.5, f64::from(r.end) - 0.5);
        let rivals = mosaic.rivals(block.tile, centers(&block.cols), centers(&block.rows), None);
        let owner = TileOwner::new(&mosaic, block.tile, &rivals);
        // Overlaps kept from an earlier scan of this geometry replace clipping, and for
        // coarse cells the pixel centers each holds. The cache covers the direct overlay
        // path of a single tile.
        let overlap_cache = self
            .overlap_cache
            .clone()
            .filter(|_| !mass_preserve && A::SUPPORTS_MERGE && !A::GROUND_AREA && !several_tiles);
        let cache_key = overlap_cache::BlockKey {
            resolution,
            tile: block.tile,
            rows: (block.rows.start, block.rows.end),
            cols: (block.cols.start, block.cols.end),
        };
        let cached = overlap_cache
            .as_ref()
            .and_then(|cache| cache.get(&cache_key));
        let mut cells = if coarse || cached.is_some() {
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
                // Kept overlaps must hold for any data, so cells are not pruned by it.
                !mass_preserve && overlap_cache.is_none(),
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
        // The cell holding each pixel center of `block.cols`, built when first needed.
        let mut pixel_cells: Option<Vec<Option<u64>>> = None;
        let owners_of_block = || {
            let mut owners = Vec::with_capacity(block.cols.len() * block.rows.len());
            for r in rows.0..rows.1 {
                for c in i64::from(block.cols.start)..i64::from(block.cols.end) {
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
            && (bbox_filter.is_some() || owner.is_some()))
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
            // Whether a pixel center lies in the bbox and, in a mosaic, this tile.
            let pixel_selected = |offset: usize| {
                let col = (clipped_c0 + offset) as f64;
                let (x, y) = gt.pixel_to_coord(col + 0.5, row as f64 + 0.5);
                tile.crs_transformer
                    .transform_point(x, y)
                    .is_ok_and(|(lon, lat)| {
                        is_point_in_bbox(wrap_lon_180(lon), lat, bbox_filter)
                            && owner.is_none_or(|owner| owner.owns(lon, lat))
                    })
            };
            // The direct parallel path keeps no cache (its polygon spans select pixels
            // themselves), but this center-assignment fallback must still filter.
            let filtered = bbox_filter.is_some() || owner.is_some();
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

        if !mass_preserve && (!coarse || overlap_cache.is_some()) && A::SUPPORTS_MERGE {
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
            let flat = (overlap_cache.is_some()
                && weighted
                && !A::CATEGORICAL
                && !mean_filtered
                && !track_quantiles
                && block_bbox.is_none()
                && histogram_bins.is_none()
                && self.coverage_filter.is_none()
                && ((band_count > 1 && !A::NEEDS_COVER)
                    || (band_count == 1 && A::SUPPORTS_TYPED_FAST_PATH)))
                .then(|| accumulators::FlatInput::new(window, band_count))
                .flatten();
            #[cfg(test)]
            let flat = flat.filter(|_| {
                let cache = overlap_cache.as_ref().unwrap();
                if cache.force_span_replay {
                    return false;
                }
                cache.flat_blocks.fetch_add(1, Ordering::Relaxed);
                true
            });
            let ctx = OverlayBlockCtx {
                flat,
                grid,
                tile,
                owner,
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
                skip_variance: self.skip_variance,
                ground_row_areas: &ground_row_areas,
            };
            let block_overlaps = overlap_cache.map(|cache| {
                cached.unwrap_or_else(|| {
                    if coarse {
                        // Each coarse cell takes the pixels whose centers it holds, as the
                        // serial path below assigns them.
                        let owners = pixel_cells.get_or_insert_with(&owners_of_block);
                        let mut by_cell = owner_runs(owners, block.cols.clone(), band_width);
                        let mut cells: Vec<u64> = by_cell.keys().copied().collect();
                        cells.sort_unstable();
                        let rows = cells
                            .iter()
                            .map(|cell| {
                                let runs = by_cell.remove(cell).unwrap_or_default();
                                (overlap_cache::CellGeometry::PoleRuns(runs.into()), 0)
                            })
                            .collect();
                        let overlaps = Arc::new(overlap_cache::BlockOverlaps::new(
                            cells,
                            vec![overlap_cache::RowBatch {
                                rows,
                                runs: Vec::new(),
                            }],
                        ));
                        cache.insert(cache_key, &overlaps);
                        return overlaps;
                    }
                    let mut overlaps = self.block_overlaps(std::mem::take(&mut cells), &ctx);
                    // A pole cell holds the pixel centers it contains, grouped in one pass.
                    let mut pole_runs: Option<HashMap<u64, Vec<OverlapRun>, CellIdBuildHasher>> =
                        None;
                    for (&cell, geometry) in overlaps.cells.iter().zip(&mut overlaps.geometry) {
                        if matches!(geometry, overlap_cache::CellGeometry::Pole) {
                            let by_cell = pole_runs.get_or_insert_with(|| {
                                let owners = pixel_cells.get_or_insert_with(&owners_of_block);
                                owner_runs(owners, block.cols.clone(), band_width)
                            });
                            let runs = by_cell.remove(&cell).unwrap_or_default();
                            *geometry = overlap_cache::CellGeometry::PoleRuns(runs.into());
                        }
                    }
                    let overlaps = Arc::new(overlaps);
                    cache.insert(cache_key, &overlaps);
                    overlaps
                })
            });
            let cells = block_overlaps
                .as_deref()
                .map_or(&cells[..], |o| &o.cells[..]);
            let process =
                |index: usize, cell: u64, scratch: &mut CellWorkerScratch| match block_overlaps
                    .as_deref()
                {
                    Some(overlaps) => accumulate_cell_geometry(
                        cell,
                        &overlaps.geometry[index],
                        overlaps.row(index),
                        &ctx,
                        scratch,
                    ),
                    None => clip_and_accumulate_cell(cell, &ctx, scratch),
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
            let mut held_pole_runs: Option<HashMap<u64, Vec<OverlapRun>, CellIdBuildHasher>> = None;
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
                    CellOutcome::PoleAccumulated { acc, touched } => {
                        let end_row = i64::from(tile.reader.metadata.height);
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
                                    cols: None,
                                    last_tile,
                                });
                            }
                            std::collections::hash_map::Entry::Occupied(mut slot) => {
                                let pending = slot.get_mut();
                                pending.acc.merge_from(&acc);
                                pending.acc.check_finite()?;
                                pending.touched |= touched;
                                pending.cols = None;
                                if block.tile == pending.last_tile {
                                    pending.end_row = Some(end_row);
                                }
                            }
                        }
                    }
                    outcome @ (CellOutcome::Pole | CellOutcome::PoleRuns(_)) => {
                        let before = overlaps.len();
                        let end_row = i64::from(tile.reader.metadata.height);
                        if let CellOutcome::PoleRuns(runs) = outcome {
                            overlaps.extend(runs);
                        } else {
                            let by_cell = held_pole_runs.get_or_insert_with(|| {
                                let owners = pixel_cells.get_or_insert_with(&owners_of_block);
                                owner_runs(owners, block.cols.clone(), band_width)
                            });
                            if let Some(runs) = by_cell.remove(&cell) {
                                overlaps.extend(runs);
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
                                valid_area: vec![0.0; band_count],
                                covered_area: 0.0,
                            });
                            entry.covered_area += cov.covered_area;
                            for (dst, src) in entry.valid_area.iter_mut().zip(cov.valid_area) {
                                *dst += src;
                            }
                        }
                    }
                }
                Ok(())
            };

            let profile = self.profile.as_deref();
            if use_parallel {
                let mut outcomes: Vec<CellOutcome<A>> = Vec::new();
                for (batch_idx, batch) in cells.chunks(DIRECT_BATCH_CELLS).enumerate() {
                    #[cfg(test)]
                    {
                        self.overlap_batches += 1;
                    }
                    let batch_start = batch_idx * DIRECT_BATCH_CELLS;
                    outcomes.resize_with(batch.len(), CellOutcome::default);
                    let mut run_batch = || {
                        outcomes
                            .par_chunks_mut(16)
                            .zip(batch.par_chunks(16))
                            .enumerate()
                            .for_each_init(
                                || (CellWorkerScratch::default(), WorkerPhaseGuard::new(profile)),
                                |(scratch, _guard), (chunk_idx, (out_chunk, cell_chunk))| {
                                    let first = batch_start + chunk_idx * 16;
                                    for (offset, (out, &cell)) in
                                        out_chunk.iter_mut().zip(cell_chunk).enumerate()
                                    {
                                        *out = process(first + offset, cell, scratch);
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
                for (index, &cell) in cells.iter().enumerate() {
                    let outcome = process(index, cell, &mut direct_scratch);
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
        // Coarse cells are exactly those holding a pixel center.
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
        // The pixels each coarse or pole cell holds, grouped in one pass over the block.
        let mut held_runs: Option<HashMap<u64, Vec<OverlapRun>, CellIdBuildHasher>> = None;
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
                // takes the pixels whose centers it holds.
                end_row = i64::from(tile.reader.metadata.height);
                let held = held_runs.get_or_insert_with(|| {
                    owner_runs(
                        pixel_cells.get_or_insert_with(&owners_of_block),
                        block.cols.clone(),
                        band_width,
                    )
                });
                if let Some(runs) = held.remove(&cell) {
                    overlaps.extend(runs);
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
        let (last_overall, floor) = self.source.completion(block);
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

/// The pixels of `cols` whose centers each cell holds (`owners`, row-major over `cols`),
/// as runs in window pixel order (row stride `band_width`). A run extends along its row so
/// whole-pixel stretches reach the slice accumulator.
fn owner_runs(
    owners: &[Option<u64>],
    cols: Range<u32>,
    band_width: usize,
) -> HashMap<u64, Vec<OverlapRun>, CellIdBuildHasher> {
    let mut runs: HashMap<u64, Vec<OverlapRun>, CellIdBuildHasher> =
        HashMap::with_hasher(CellIdBuildHasher);
    let cols_start = cols.start as usize;
    let cols_len = cols.len();
    if cols_len == 0 {
        return runs;
    }
    for (idx, owner) in owners.iter().enumerate() {
        let Some(cell) = *owner else { continue };
        let row_off = idx / cols_len;
        let local_col = idx % cols_len;
        let pixel = row_off * band_width + cols_start + local_col;
        let cell_runs = runs.entry(cell).or_default();
        match cell_runs.last_mut() {
            Some(last) if last.pixel as usize + last.len as usize == pixel && local_col != 0 => {
                last.len += 1;
            }
            _ => cell_runs.push(OverlapRun {
                pixel: pixel as u32,
                len: 1,
                area: 1.0,
            }),
        }
    }
    runs
}

#[cfg(test)]
mod tests;
