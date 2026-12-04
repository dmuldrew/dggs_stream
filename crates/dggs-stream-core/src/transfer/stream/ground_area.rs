//! Physical-area overlay for a single north-up WGS84 raster.
use super::{
    cells_in_bbox, pad_block_extent, periodic_longitude_bounds, plan_run_chunk_misses, plan_tile,
    project_cell, raw_block_extent, spawn_run_prefetcher, visit_cell_spans, Block, CellRings,
    CellView, ContainmentMode, GroundAreaClipper, OverlapParallelism, PrefetchSettings,
    ProjectedRings, RawBlockExtent, SeamRun, COARSE_CELL_DIAMETER_KM, DIRECT_BATCH_CELLS,
    MIN_PARALLEL_DIRECT_CELLS,
};
use crate::aggregator::accumulator::ContinuousAccumulator;
use crate::aggregator::area_accumulator::AreaAccumulator;
use crate::aggregator::area_categorical::CategoricalAreaAccumulator;
use crate::aggregator::multi_horizon::{
    area_continuous::validate_ground_area_raster, coordinates::is_point_in_bbox,
    MultiResolutionConfig,
};
use crate::aggregator::remap::CategoryRemapper;
use crate::aggregator::{NodataPolicy, SamplingPattern};
use crate::error::{DggsStreamError, Result};
use crate::grid::{wrap_lon_180, GridKind};
use crate::raster::geotiff::GeoTiffStreamReader;
use crate::raster::geotransform::GeoTransform;
use crate::raster::ground_area::wgs84_pixel_area;
use crate::raster::mosaic::TileDescriptor;
use crate::raster::prefetch::PrefetchedChunkReader;
use crate::run_profile::{Counter, Phase, PhaseTimer};
use crate::transfer::clip::ClipScratch;
use crate::transfer::window::{BandSelection, ChunkCache, RowWindow};
use crate::transfer::TransferMode;
use rayon::prelude::*;
use std::collections::BTreeMap;
use std::ops::Range;

/// Stream (resolution, cell ID, statistics) from the adaptively traced cell
/// polygons used by weighted overlay. Set `config.transfer = TransferMode::OVERLAY`.
/// Pixel count is the sum of planar pixel fractions. Retained area and the
/// coverage threshold use ellipsoidal square metres. For densities per m² the
/// weighted sum is the integrated quantity. A bbox selects whole pixels by center.
/// Coarse resolutions and pole-containing candidate cells requiring the ordinary
/// overlay's center fallback are unsupported.
///
/// All resolutions share one pass, and cells are yielded in completion order, so
/// resolutions interleave. Take a prefix only if any subset of completed cells
/// will do.
pub fn scan_ground_area_overlay(
    reader: GeoTiffStreamReader,
    config: &MultiResolutionConfig,
) -> Result<impl Iterator<Item = Result<(u8, u64, AreaAccumulator)>> + Send + 'static> {
    let tile = TileDescriptor::new(0, reader, config.custom_crs.as_deref())?;
    ground_area_overlay_tile(tile, config)
}

/// [`scan_ground_area_overlay`] for categorical rasters: per cell, the pixel count and the
/// retained area of each class in m², measured on the same traced cell polygons. Classes
/// are stored pixel values (rounded), after the optional remap; `min_majority_fraction`
/// applies to the majority class's share of retained area.
pub fn scan_ground_area_categorical_overlay(
    reader: GeoTiffStreamReader,
    config: &MultiResolutionConfig,
) -> Result<impl Iterator<Item = Result<(u8, u64, CategoricalAreaAccumulator)>> + Send + 'static> {
    let tile = TileDescriptor::new(0, reader, config.custom_crs.as_deref())?;
    ground_area_overlay_tile(tile, config)
}

/// Statistics the ground-area overlay accumulates per cell: continuous
/// ([`AreaAccumulator`]) or categorical ([`CategoricalAreaAccumulator`]).
pub(crate) trait GroundAreaStats: Default + Send + 'static {
    /// Categorical: windows hold stored classes rather than calibrated values.
    const CATEGORICAL: bool;

    /// Add one pixel's overlap with a cell: its window value, retained fraction and
    /// overlap area in m².
    fn add_overlap(
        &mut self,
        value: f64,
        fraction: f64,
        m2: f64,
        remapper: Option<&CategoryRemapper>,
    ) -> Result<()>;

    /// Add a run of whole pixels of one row, each of area `m2`, from `window`. Returns
    /// `false`, adding nothing, for kinds without a run fast path.
    fn add_whole_pixels(
        &mut self,
        window: &RowWindow,
        row_off: usize,
        cols: Range<usize>,
        m2: f64,
    ) -> Result<bool>;

    fn merge(&mut self, other: &Self);
    fn is_finite(&self) -> bool;
    fn pixel_count(&self) -> f64;
    fn retained_area_m2(&self) -> f64;
    /// The value filters of `config` other than `min_count` and coverage.
    fn passes_value_filters(&self, config: &MultiResolutionConfig) -> bool;
    /// Refuse options this kind cannot honour.
    fn check_options(config: &MultiResolutionConfig) -> Result<()>;
}

impl GroundAreaStats for AreaAccumulator {
    const CATEGORICAL: bool = false;

    fn add_overlap(
        &mut self,
        value: f64,
        fraction: f64,
        m2: f64,
        _: Option<&CategoryRemapper>,
    ) -> Result<()> {
        self.update_overlap(value, fraction, m2)
    }

    fn add_whole_pixels(
        &mut self,
        window: &RowWindow,
        row_off: usize,
        cols: Range<usize>,
        m2: f64,
    ) -> Result<bool> {
        let mut unit = ContinuousAccumulator::default();
        if window.accumulate_unit_span(0, row_off, cols.start, cols.end, &mut unit) > 0 {
            self.merge_unit_span(&unit, m2)?;
        }
        Ok(true)
    }

    fn merge(&mut self, other: &Self) {
        AreaAccumulator::merge(self, other);
    }
    fn is_finite(&self) -> bool {
        AreaAccumulator::is_finite(self)
    }
    fn pixel_count(&self) -> f64 {
        AreaAccumulator::pixel_count(self)
    }
    fn retained_area_m2(&self) -> f64 {
        AreaAccumulator::retained_area_m2(self)
    }
    fn passes_value_filters(&self, config: &MultiResolutionConfig) -> bool {
        config
            .min_mean
            .is_none_or(|n| self.area_stats().mean() >= n)
            && config
                .max_mean
                .is_none_or(|n| self.area_stats().mean() <= n)
    }
    fn check_options(config: &MultiResolutionConfig) -> Result<()> {
        if config.remapper.is_some() || config.min_majority_fraction.is_some() {
            return Err(DggsStreamError::InvalidParameter(
                "remap and min_majority_fraction apply to categorical ground-area overlay only"
                    .into(),
            ));
        }
        Ok(())
    }
}

impl GroundAreaStats for CategoricalAreaAccumulator {
    const CATEGORICAL: bool = true;

    fn add_overlap(
        &mut self,
        value: f64,
        fraction: f64,
        m2: f64,
        remapper: Option<&CategoryRemapper>,
    ) -> Result<()> {
        // Windows hold samples as f64, which is exact for class IDs up to 2^53 in
        // magnitude; past that, distinct 64-bit classes could share one value and so one
        // class area. Refuse them (center assignment reads native classes exactly).
        const EXACT: f64 = 9_007_199_254_740_992.0;
        if value.is_nan() || value.abs() >= EXACT {
            return Err(DggsStreamError::InvalidParameter(format!(
                "categorical ground-area overlay cannot tell class {value} from its \
                 neighbours: class IDs must be below 2^53 in magnitude; use center assignment"
            )));
        }
        // As the categorical overlay maps a stored value to its class.
        let class = value.round() as i64;
        match remapper {
            Some(remapper) => match remapper.remap(class) {
                Some(class) => self.update_overlap(class, fraction, m2),
                None => Ok(()),
            },
            None => self.update_overlap(class, fraction, m2),
        }
    }

    fn add_whole_pixels(
        &mut self,
        _: &RowWindow,
        _: usize,
        _: Range<usize>,
        _: f64,
    ) -> Result<bool> {
        Ok(false)
    }

    fn merge(&mut self, other: &Self) {
        CategoricalAreaAccumulator::merge(self, other);
    }
    fn is_finite(&self) -> bool {
        CategoricalAreaAccumulator::is_finite(self)
    }
    fn pixel_count(&self) -> f64 {
        CategoricalAreaAccumulator::pixel_count(self)
    }
    fn retained_area_m2(&self) -> f64 {
        CategoricalAreaAccumulator::retained_area_m2(self)
    }
    fn passes_value_filters(&self, config: &MultiResolutionConfig) -> bool {
        config
            .min_majority_fraction
            .is_none_or(|f| self.majority().2 >= f)
    }
    fn check_options(config: &MultiResolutionConfig) -> Result<()> {
        if config.min_mean.is_some() || config.max_mean.is_some() {
            return Err(DggsStreamError::InvalidParameter(
                "min_mean and max_mean apply to continuous scans only".into(),
            ));
        }
        Ok(())
    }
}

pub(crate) fn ground_area_overlay_tile<S: GroundAreaStats>(
    tile: TileDescriptor,
    config: &MultiResolutionConfig,
) -> Result<impl Iterator<Item = Result<(u8, u64, S)>> + Send + 'static> {
    config.validate()?;
    validate_ground_area_raster(&tile.reader, config)?;
    if config.partition.is_some() {
        return Err(DggsStreamError::InvalidParameter(
            "ground-area overlay does not support partitioned scans; use center assignment".into(),
        ));
    }
    if config.transfer != TransferMode::OVERLAY
        || config.nodata_policy != NodataPolicy::Omit
        || config.sampling != SamplingPattern::center()
        || config.track_quantiles()
        || config.histogram.is_some()
        || config.spectral_formula.is_some()
        || config.should_compact_children()
    {
        return Err(DggsStreamError::InvalidParameter("ground-area overlay requires weighted overlay with omitted NoData and no mass normalization, supersampling, compaction, quantiles, histogram or formula".into()));
    }
    S::check_options(config)?;
    let meta = &tile.reader.metadata;
    let gt = &meta.geotransform;
    let mut columns = Vec::<Range<u32>>::new();
    let mut rows = 0..meta.height;
    if let Some(bbox) = config.bbox {
        // The transform is north-up. Latitude decreases monotonically and
        // wrapped longitude can select two disjoint runs across the seam.
        let latitude = |r: u32| gt.pixel_to_coord(0.0, f64::from(r) + 0.5).1;
        let mut selected = rows.clone().filter(|&r| {
            let lat = latitude(r);
            lat >= bbox[1] && lat <= bbox[3]
        });
        rows = selected.next().map_or(0..0, |first| {
            first..selected.next_back().unwrap_or(first) + 1
        });
        for c in 0..meta.width {
            let lon = gt.pixel_to_coord(f64::from(c) + 0.5, 0.0).0;
            if is_point_in_bbox(wrap_lon_180(lon), bbox[1], Some(bbox)) {
                match columns.last_mut() {
                    Some(run) if run.end == c => run.end += 1,
                    _ => columns.push(c..c + 1),
                }
            }
        }
    } else {
        columns.push(0..meta.width);
    }
    let parallelism = OverlapParallelism::from_workers(config.aggregation_workers)?;
    let layout = tile.reader.chunk_layout;
    let chunk_cols_across = if columns.len() == 1 {
        let c = &columns[0];
        if c.is_empty() {
            0
        } else {
            (c.end.div_ceil(layout.chunk_width) - c.start / layout.chunk_width) as usize
        }
    } else {
        layout.chunks_across as usize
    };
    let one_row_native_bytes = chunk_cols_across.saturating_mul(tile.reader.decoded_chunk_bytes());
    let allow_chunk_row_window = one_row_native_bytes <= config.decode_budget_bytes;
    for &res in &config.resolutions {
        if config.grid.spec().max_cell_diameter_km(res) > COARSE_CELL_DIAMETER_KM {
            return Err(DggsStreamError::InvalidParameter("ground-area overlay requires a valid resolution with polygon clipping (cell diameter bound at most 500 km)".into()));
        }
    }
    let mut blocks = Vec::new();
    if !config.resolutions.is_empty() && !rows.is_empty() && !columns.is_empty() {
        let finest_res = config.resolutions.iter().copied().max().unwrap_or(0);
        let mut bands = Vec::new();
        plan_tile(
            config.grid,
            config.transfer,
            finest_res,
            finest_res,
            &config.sampling,
            false,
            0,
            &tile,
            1,
            allow_chunk_row_window,
            &mut bands,
        );
        for mut block in bands {
            block.rows = block.rows.start.max(rows.start)..block.rows.end.min(rows.end);
            if columns.len() == 1 {
                block.cols = columns[0].clone();
            }
            block.last_of_tile = false;
            if !block.rows.is_empty() && !block.cols.is_empty() {
                // Chunk planning reads only blocks with an extent.
                block.extent = Some(
                    raw_block_extent(&tile, &block.rows, &block.cols).ok_or_else(invalid_extent)?,
                );
                blocks.push(block);
            }
        }
        if let Some(last) = blocks.last_mut() {
            last.last_of_tile = true;
        }
    }
    let config = config.clone();
    let mut cache = ChunkCache::default();
    let mut prefetcher: Option<PrefetchedChunkReader> = None;
    let mut prefetch_run_end = 0usize;
    // Masked windows widen samples to f64, so window sizes counted in native chunks
    // understate them: those rasters keep the byte-limited cache and no prefetcher.
    let native_window = !tile.reader.metadata.has_internal_mask();
    let mut pending: Vec<BTreeMap<u64, Cell<S>>> = (0..config.resolutions.len())
        .map(|_| BTreeMap::new())
        .collect();
    let mut ready = Vec::new().into_iter();
    let mut next_block = 0usize;
    let mut failed = false;
    Ok(std::iter::from_fn(move || {
        while !failed {
            if let Some(row) = ready.next() {
                return Some(Ok(row));
            }
            let block = blocks.get(next_block)?.clone();
            if next_block >= prefetch_run_end {
                cache.clear_and_recycle(prefetcher.as_ref());
                prefetcher = None;
                let (misses, blocks_covered, max_window_chunks) = plan_run_chunk_misses(
                    &tile,
                    &blocks[next_block..],
                    &[1],
                    config.transfer,
                    config.grid,
                    0,
                    &config.sampling,
                );
                prefetch_run_end = next_block + blocks_covered;
                let window_fits = max_window_chunks
                    .saturating_add(1)
                    .saturating_mul(tile.reader.decoded_chunk_bytes().max(1))
                    <= config.decode_budget_bytes;
                if native_window && window_fits {
                    cache = ChunkCache::default();
                    prefetcher = spawn_run_prefetcher(
                        &tile,
                        misses,
                        max_window_chunks,
                        chunk_cols_across,
                        &PrefetchSettings {
                            decode_budget_bytes: config.decode_budget_bytes,
                            decode_workers: config.decode_workers,
                            fetch_workers: config.fetch_workers,
                            prefetch_chunks: config.prefetch_chunks,
                            profile: config.profile.as_ref(),
                        },
                    );
                } else {
                    cache = ChunkCache::with_budget(config.decode_budget_bytes);
                }
            }
            next_block += 1;
            let mut run = || {
                scan_block(
                    &tile,
                    &config,
                    &block,
                    &columns,
                    &mut cache,
                    prefetcher.as_ref(),
                    &mut pending,
                    &parallelism,
                )
            };
            let result = match &config.profile {
                Some(profile) => {
                    profile.count(Counter::Windows, 1);
                    profile.count(
                        Counter::PixelsRead,
                        block.rows.len() as u64 * block.cols.len() as u64,
                    );
                    let result = profile.time(Phase::Kernel, run);
                    // Decoded chunks held by the window cache or, with a prefetcher,
                    // charged to its decode budget (decoding, queued, held and idle
                    // buffers). The window's own copy of its rows is bounded by the
                    // window size instead.
                    let prefetched = prefetcher
                        .as_ref()
                        .map_or(0, PrefetchedChunkReader::peak_decoded_bytes);
                    profile.peak(
                        Counter::PeakDecodedBytes,
                        cache.peak_bytes().max(prefetched) as u64,
                    );
                    result
                }
                None => run(),
            };
            match result {
                Ok(rows) => ready = rows.into_iter(),
                Err(err) => {
                    failed = true;
                    return Some(Err(err));
                }
            }
        }
        None
    }))
}

struct Cell<S> {
    stats: S,
    covered_m2: f64,
    end_row: i64,
}

impl<S: Default> Default for Cell<S> {
    fn default() -> Self {
        Self {
            stats: S::default(),
            covered_m2: 0.0,
            end_row: 0,
        }
    }
}

struct GroundAreaCtx<'a> {
    grid: GridKind,
    tile: &'a TileDescriptor,
    window: &'a RowWindow,
    gt: &'a GeoTransform,
    longitude: Option<(f64, f64)>,
    rows: (i64, i64),
    cols: Range<u32>,
    width: i64,
    row_areas: &'a [f64],
    bbox: Option<[f64; 4]>,
    need_coverage: bool,
    remapper: Option<&'a CategoryRemapper>,
}

#[derive(Default)]
struct GroundAreaWorkerScratch {
    clip: ClipScratch,
    seam_runs: Vec<SeamRun<(f64, f64)>>,
}

#[derive(Default)]
enum GroundAreaOutcome<S> {
    #[default]
    Empty,
    NoDataOnly {
        end_row: i64,
    },
    Accumulated {
        end_row: i64,
        stats: S,
        covered_m2: f64,
    },
    Invalid(DggsStreamError),
}

fn invalid_extent() -> DggsStreamError {
    DggsStreamError::InvalidParameter("invalid WGS84 overlay extent".into())
}

fn unrepresentable_boundary(id: u64) -> DggsStreamError {
    DggsStreamError::InvalidParameter(format!(
        "ground-area overlay cannot represent the boundary of cell {id:x} in longitude/latitude"
    ))
}

fn overflow() -> DggsStreamError {
    DggsStreamError::InvalidParameter("overflow in ground-area overlay statistics".into())
}

fn clip_and_accumulate_ground_area_cell<S: GroundAreaStats>(
    id: u64,
    ctx: &GroundAreaCtx<'_>,
    scratch: &mut GroundAreaWorkerScratch,
) -> GroundAreaOutcome<S> {
    let view = CellView {
        grid: ctx.grid,
        tile: ctx.tile,
        window: ctx.window,
        longitude_bounds: ctx.longitude,
        rows: ctx.rows,
        cols: ctx.cols.clone(),
    };
    let mut rings = ProjectedRings::default();
    let (copies, end_row) = match project_cell(&view, id, !ctx.need_coverage, &mut rings) {
        CellRings::Ready { copies, end_row } => (copies, end_row),
        CellRings::NoData { end_row } => return GroundAreaOutcome::NoDataOnly { end_row },
        CellRings::Empty => return GroundAreaOutcome::Empty,
        CellRings::Pole | CellRings::Failed => {
            return GroundAreaOutcome::Invalid(unrepresentable_boundary(id))
        }
    };

    let mut stats = S::default();
    let mut covered_m2 = 0.0f64;
    let mut touched = false;
    let mut span_error: Option<DggsStreamError> = None;
    let mut clipper = GroundAreaClipper {
        rows: ctx.rows,
        width: ctx.width,
        gt: ctx.gt,
        row_areas: ctx.row_areas,
        scratch: &mut scratch.clip,
    };
    let completed = visit_cell_spans(
        &mut clipper,
        &rings,
        copies,
        ctx.rows.0,
        &mut scratch.seam_runs,
        |r, c0, c1, (fraction, m2)| {
            let c0 = c0.max(i64::from(ctx.cols.start));
            let c1 = c1.min(i64::from(ctx.cols.end));
            if c0 >= c1 {
                return true;
            }
            let row_off = (r - ctx.rows.0) as usize;
            if fraction == 1.0 && (c1 - c0) >= 4 && ctx.bbox.is_none() {
                match stats.add_whole_pixels(ctx.window, row_off, c0 as usize..c1 as usize, m2) {
                    Ok(true) => {
                        touched = true;
                        covered_m2 += (c1 - c0) as f64 * m2;
                        if stats.is_finite() {
                            return true;
                        }
                        span_error = Some(overflow());
                        return false;
                    }
                    Ok(false) => {}
                    Err(err) => {
                        span_error = Some(err);
                        return false;
                    }
                }
            }
            for c in c0..c1 {
                if let Some(bbox) = ctx.bbox {
                    let (lon, lat) = ctx.gt.pixel_to_coord(c as f64 + 0.5, r as f64 + 0.5);
                    if !is_point_in_bbox(wrap_lon_180(lon), lat, Some(bbox)) {
                        continue;
                    }
                }
                touched = true;
                covered_m2 += m2;
                if let Some(value) = ctx.window.band_value_at(0, row_off, c as usize) {
                    if let Err(err) = stats.add_overlap(value, fraction.min(1.0), m2, ctx.remapper)
                    {
                        span_error = Some(err);
                        return false;
                    }
                    if !stats.is_finite() {
                        span_error = Some(overflow());
                        return false;
                    }
                }
            }
            true
        },
    );
    if let Some(err) = span_error {
        return GroundAreaOutcome::Invalid(err);
    }
    if !completed {
        return GroundAreaOutcome::Invalid(unrepresentable_boundary(id));
    }

    if !touched || (!ctx.need_coverage && stats.retained_area_m2() == 0.0) {
        return GroundAreaOutcome::NoDataOnly { end_row };
    }
    GroundAreaOutcome::Accumulated {
        end_row,
        stats,
        covered_m2,
    }
}

#[allow(clippy::too_many_arguments)]
fn scan_block<S: GroundAreaStats>(
    tile: &TileDescriptor,
    config: &MultiResolutionConfig,
    block: &Block,
    columns: &[Range<u32>],
    cache: &mut ChunkCache,
    prefetcher: Option<&PrefetchedChunkReader>,
    pending_by_res: &mut [BTreeMap<u64, Cell<S>>],
    parallelism: &OverlapParallelism,
) -> Result<Vec<(u8, u64, S)>> {
    let decode = prefetcher
        .is_none()
        .then(|| config.profile.as_ref().map(|_| PhaseTimer::start()))
        .flatten();
    let window = RowWindow::load_bands(
        tile,
        &[1],
        BandSelection {
            band: 1,
            nodata: config.custom_nodata,
            // Classes are stored values.
            apply_scale_offset: config.apply_scale_offset && !S::CATEGORICAL,
        },
        block.rows.clone(),
        block.cols.clone(),
        cache,
        prefetcher,
        config.profile.as_deref(),
    )?;
    if let (Some(profile), Some(timer)) = (&config.profile, decode) {
        timer.stop(profile, Phase::Decode);
    }
    let gt = &tile.reader.metadata.geotransform;
    let row_areas: Vec<_> = block
        .rows
        .clone()
        .map(|r| wgs84_pixel_area(gt, 0, r as usize))
        .collect::<Result<_>>()?;
    let rows = (i64::from(block.rows.start), i64::from(block.rows.end));
    let longitude = periodic_longitude_bounds(tile);
    let raw_extents: Vec<RawBlockExtent> = columns
        .iter()
        .map(|cols| raw_block_extent(tile, &block.rows, cols).ok_or_else(invalid_extent))
        .collect::<Result<_>>()?;

    let ctx = GroundAreaCtx {
        grid: config.grid,
        tile,
        window: &window,
        gt,
        longitude,
        rows,
        cols: block.cols.clone(),
        width: i64::from(window.width()),
        row_areas: &row_areas,
        bbox: config.bbox,
        need_coverage: config.valid_coverage_threshold.is_some_and(|t| t > 0.0),
        remapper: config.remapper.as_deref(),
    };

    let mut ready = Vec::new();
    let mut outcomes: Vec<GroundAreaOutcome<S>> = Vec::new();
    for (res_idx, &resolution) in config.resolutions.iter().enumerate() {
        let mut candidates = Vec::new();
        for ext in &raw_extents {
            let bbox = pad_block_extent(ext, config.grid, resolution, true);
            candidates.extend(cells_in_bbox(
                config.grid,
                bbox,
                resolution,
                ContainmentMode::Covers,
            )?);
        }
        if raw_extents.len() > 1 {
            candidates.sort_unstable();
            candidates.dedup();
        }

        let pending = &mut pending_by_res[res_idx];
        let mut apply_outcome = |id: u64, outcome: GroundAreaOutcome<S>| -> Result<()> {
            match outcome {
                GroundAreaOutcome::Empty => {}
                GroundAreaOutcome::NoDataOnly { end_row } => {
                    if let Some(cell) = pending.get_mut(&id) {
                        cell.end_row = end_row;
                    }
                }
                GroundAreaOutcome::Invalid(err) => return Err(err),
                GroundAreaOutcome::Accumulated {
                    end_row,
                    stats,
                    covered_m2,
                } => {
                    let cell = pending.entry(id).or_default();
                    cell.end_row = end_row;
                    cell.covered_m2 += covered_m2;
                    cell.stats.merge(&stats);
                    if !cell.stats.is_finite() {
                        return Err(overflow());
                    }
                }
            }
            Ok(())
        };

        if parallelism.should_run_parallel(candidates.len(), MIN_PARALLEL_DIRECT_CELLS) {
            for batch in candidates.chunks(DIRECT_BATCH_CELLS) {
                outcomes.resize_with(batch.len(), GroundAreaOutcome::default);
                parallelism.install(|| {
                    outcomes.par_iter_mut().zip(batch).for_each_init(
                        GroundAreaWorkerScratch::default,
                        |scratch, (out, &id)| {
                            *out = clip_and_accumulate_ground_area_cell(id, &ctx, scratch);
                        },
                    );
                });
                for (&id, outcome) in batch.iter().zip(outcomes.drain(..)) {
                    apply_outcome(id, outcome)?;
                }
            }
        } else {
            let mut scratch = GroundAreaWorkerScratch::default();
            for &id in &candidates {
                apply_outcome(
                    id,
                    clip_and_accumulate_ground_area_cell(id, &ctx, &mut scratch),
                )?;
            }
        }

        pending.retain(|id, cell| {
            if cell.end_row > rows.1 && !block.last_of_tile {
                return true;
            }
            let a = &cell.stats;
            if a.retained_area_m2() > 0.0
                && config
                    .valid_coverage_threshold
                    .is_none_or(|t| a.retained_area_m2() >= t * cell.covered_m2)
                && config.min_count.is_none_or(|n| a.pixel_count() >= n)
                && a.passes_value_filters(config)
            {
                ready.push((resolution, *id, std::mem::take(&mut cell.stats)));
            }
            false
        });
    }
    Ok(ready)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cells_crossing_a_window_boundary_are_emitted_once() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/internal-mask.tif");
        let tile = TileDescriptor::new(0, GeoTiffStreamReader::open(path).unwrap(), None).unwrap();
        let mut config = MultiResolutionConfig::single(10);
        config.transfer = TransferMode::OVERLAY;
        let width = tile.reader.metadata.width;
        let height = tile.reader.metadata.height;
        let run = |ends: &[u32]| {
            let mut cells = BTreeMap::new();
            let mut pending: Vec<BTreeMap<u64, Cell<AreaAccumulator>>> = vec![BTreeMap::new()];
            let mut cache = ChunkCache::with_budget(256);
            let mut start = 0;
            for &end in ends {
                let rows = start..end;
                let cols = 0..width;
                let block = Block {
                    tile: 0,
                    rows: rows.clone(),
                    cols: cols.clone(),
                    extent: raw_block_extent(&tile, &rows, &cols),
                    last_of_tile: end == height,
                };
                for (_, id, stats) in scan_block(
                    &tile,
                    &config,
                    &block,
                    std::slice::from_ref(&(0..width)),
                    &mut cache,
                    None,
                    &mut pending,
                    &OverlapParallelism::Serial,
                )
                .unwrap()
                {
                    assert!(cells.insert(id, stats).is_none());
                }
                if end < height {
                    assert!(!pending[0].is_empty());
                }
                start = end;
            }
            assert!(pending[0].is_empty());
            cells
        };
        let split = run(&[8, height]);
        let whole = run(&[height]);
        assert_eq!(
            split.keys().collect::<Vec<_>>(),
            whole.keys().collect::<Vec<_>>()
        );
        for (id, a) in &split {
            let b = &whole[id];
            assert!(
                (a.pixel_count() - b.pixel_count()).abs() <= 1e-12,
                "{id:x} pixel_count"
            );
            assert!(
                (a.retained_area_m2() - b.retained_area_m2()).abs()
                    <= 1e-12 * b.retained_area_m2().max(1.0),
                "{id:x} area"
            );
            assert!(
                (a.area_weighted_sum() - b.area_weighted_sum()).abs()
                    <= 1e-12 * b.area_weighted_sum().abs().max(1.0),
                "{id:x} sum"
            );
            let (sa, sb) = (a.area_stats(), b.area_stats());
            assert_eq!(sa.min, sb.min, "{id:x} min");
            assert_eq!(sa.max, sb.max, "{id:x} max");
            assert!(
                (sa.m2 - sb.m2).abs() <= 1e-12 * sb.m2.abs().max(1.0),
                "{id:x} m2"
            );
            assert!(
                (sa.sum_w2 - sb.sum_w2).abs() <= 1e-12 * sb.sum_w2.abs().max(1.0),
                "{id:x} sum_w2"
            );
        }
    }

    #[test]
    fn categorical_overlay_refuses_classes_a_window_cannot_hold_exactly() {
        // Window samples are f64: exact below 2^53, where neighbouring 64-bit classes
        // would otherwise share one class area.
        let limit = 9_007_199_254_740_992.0f64;
        let mut acc = CategoricalAreaAccumulator::default();
        for class in [limit - 1.0, -(limit - 1.0), 7.0] {
            acc.add_overlap(class, 1.0, 2.0, None).unwrap();
        }
        assert_eq!(acc.class_areas().unique_classes(), 3);
        for class in [limit, -limit, 1e300, f64::NAN] {
            let err = acc.add_overlap(class, 1.0, 2.0, None).unwrap_err();
            assert!(err.to_string().contains("2^53"), "{class}: {err}");
        }
        assert_eq!(acc.pixel_count(), 3.0);
    }

    #[test]
    fn parallel_ground_area_overlay_matches_serial_and_skips_nodata() {
        use tiff::encoder::{colortype, TiffEncoder};
        use tiff::tags::Tag;

        let nodata = -9999.0f32;
        let (width, height) = (64u32, 64u32);
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut encoder = TiffEncoder::new(file.as_file()).unwrap();
        let mut image = encoder
            .new_image::<colortype::Gray32Float>(width, height)
            .unwrap();
        image.rows_per_strip(16).unwrap();
        let tags = image.encoder();
        tags.write_tag(
            Tag::GeoKeyDirectoryTag,
            &[1u16, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326][..],
        )
        .unwrap();
        tags.write_tag(Tag::ModelPixelScaleTag, &[0.002f64, 0.002, 0.0][..])
            .unwrap();
        tags.write_tag(
            Tag::ModelTiepointTag,
            &[0.0f64, 0.0, 0.0, -122.5, 37.85, 0.0][..],
        )
        .unwrap();
        tags.write_tag(Tag::Unknown(42113), "-9999").unwrap();
        let pixels: Vec<f32> = (0..height)
            .flat_map(|r| {
                // Leave strip 1 (rows 16..32) all-NoData to exercise AllNoData skip across window boundaries.
                let all_nd = (16..32).contains(&r);
                (0..width).map(move |c| {
                    if all_nd {
                        nodata
                    } else {
                        ((r * 5 + c) % 23 + 1) as f32
                    }
                })
            })
            .collect();
        image.write_data(&pixels).unwrap();

        let run_reading = |workers: Option<usize>, decode_workers: usize, budget: usize| {
            let reader = GeoTiffStreamReader::open(file.path()).unwrap();
            let mut cfg = MultiResolutionConfig::single(9);
            cfg.transfer = TransferMode::OVERLAY;
            cfg.aggregation_workers = workers;
            cfg.decode_workers = decode_workers;
            cfg.decode_budget_bytes = budget;
            let mut cells = BTreeMap::new();
            for row in scan_ground_area_overlay(reader, &cfg).unwrap() {
                let (res, id, acc) = row.unwrap();
                assert!(cells.insert((res, id), acc).is_none());
            }
            cells
        };

        let run = |workers| run_reading(workers, 1, 256 << 20);

        let serial = run(Some(1));
        // The four strips read through the prefetcher, and through a decode budget
        // too small for a window (the byte-limited cache), give the same cells.
        let prefetched = run_reading(Some(1), 4, 256 << 20);
        let tight = run_reading(Some(1), 4, 1);
        assert_eq!(prefetched.len(), serial.len());
        assert_eq!(tight.len(), serial.len());
        for (k, a) in &serial {
            for other in [&prefetched[k], &tight[k]] {
                assert_eq!(a.pixel_count(), other.pixel_count());
                assert_eq!(a.retained_area_m2(), other.retained_area_m2());
                assert_eq!(a.area_weighted_sum(), other.area_weighted_sum());
            }
        }
        let dedicated = run(Some(4));
        let ambient = run(None);
        assert!(!serial.is_empty());
        for other in [&dedicated, &ambient] {
            assert_eq!(other.len(), serial.len());
            for (k, a) in &serial {
                let b = &other[k];
                assert!((a.pixel_count() - b.pixel_count()).abs() < 1e-12);
                assert!((a.retained_area_m2() - b.retained_area_m2()).abs() < 1e-6);
                assert!((a.area_weighted_sum() - b.area_weighted_sum()).abs() < 1e-6);
                assert!((a.area_stats().variance() - b.area_stats().variance()).abs() < 1e-10);
            }
        }
    }
}
