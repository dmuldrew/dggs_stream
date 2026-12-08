//! Unified pixel walker for the continuous and categorical engines.
//!
//! Every valid pixel projects each sample position once, filters it by the
//! bounding box and mosaic tile ownership, and indexes it exactly at every
//! resolution. Consecutive contributions to the same cell accumulate in a
//! per-resolution run that is merged into the chunk map when the cell changes.
//! Single-band center sampling additionally batches contiguous pixels through
//! the engine's span kernels. Scratch storage is bounded by the sampling
//! pattern and resolution count, not by row or raster size.

use crate::aggregator::cell_hash::CellIdBuildHasher;
use crate::grid::{A5Backend, GridKind, H3Backend, HealpixBackend, RowBatchBackend, S2Backend};
use h3o::Resolution;
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::ops::Range;

use crate::aggregator::sampling::{SamplePoint, SamplingPattern};
use crate::crs::transformer::{web_mercator_lat, web_mercator_lon, AlbersInverse, CrsTransformer};
use crate::raster::geotransform::GeoTransform;
use crate::raster::metadata::BandScaling;
use crate::raster::mosaic::MosaicReader;
use crate::raster::RasterChunk;

pub use super::coordinates::{is_point_in_bbox, CoordinateTransformer, RAD_TO_DEG, WGS84_A};

/// Fast check if an entire row slice consists purely of NoData values using centralized NoDataRule
pub use crate::aggregator::nodata::is_slice_all_native_nodata;

/// Trait implemented by accumulator engines (continuous and categorical) to drive the generic scanline walker
pub trait ScanlineEngine<T, Acc> {
    type Sample: Copy;

    /// Contribution of a masked pixel under the active NoData policy.
    fn masked_sample(&self) -> Option<Self::Sample> {
        None
    }

    /// Opt in only when combining weights for the same pixel preserves semantics.
    fn combine_sample_weights(&self) -> bool {
        false
    }

    /// Opt in to absolute pixel coordinates for each retained cell contribution.
    /// This disables the span fast path for direct walks.
    fn needs_pixel_coordinates(&self) -> bool {
        false
    }

    /// Allocate a fresh empty accumulator (or with quantiles if configured)
    fn new_acc(&self) -> Acc;

    /// Reset an accumulator to its zero/empty state
    fn clear_acc(&self, acc: &mut Acc);

    /// Check if accumulator contains valid observations
    fn has_samples(&self, acc: &Acc) -> bool;

    /// Merge the source accumulator into the destination
    fn merge_acc(&self, dest: &mut Acc, src: &Acc);

    /// Accumulate a span of pixels into a single accumulator
    fn accumulate_span(&self, acc: &mut Acc, slice: &[T]);

    /// Accumulate a span of pixels into every resolution's accumulator
    fn accumulate_span_multi(&self, run_accs: &mut [Acc], slice: &[T]);

    /// Extract a valid sample from a raw pixel, or None if nodata
    fn get_sample(&self, pixel: T) -> Option<Self::Sample>;

    /// Update an accumulator with a sample and weight
    fn update_sample(&self, acc: &mut Acc, sample: Self::Sample, weight: f64);

    /// Update with absolute raster column and row for location-dependent weights.
    /// Called only when `needs_pixel_coordinates` returns true.
    fn update_sample_at(
        &self,
        acc: &mut Acc,
        sample: Self::Sample,
        weight: f64,
        _col: usize,
        _row: usize,
    ) {
        self.update_sample(acc, sample, weight);
    }
}

type CellMap<Acc> = HashMap<u64, Acc, CellIdBuildHasher>;

/// Borrowed inputs shared by every row of one chunk window.
#[derive(Clone, Copy)]
pub struct WalkContext<'a> {
    pub chunk: &'a RasterChunk,
    pub grid: GridKind,
    pub resolutions: &'a [Resolution],
    pub resolution_u8s: &'a [u8],
    pub crs: &'a CrsTransformer,
    pub gt: &'a GeoTransform,
    pub sampling: &'a SamplingPattern,
    pub bbox: Option<[f64; 4]>,
    /// Physical row stride in pixels; 0 means the chunk width.
    pub stride: u32,
    /// Interleaved samples per pixel; 1 for single-band data.
    pub samples_per_pixel: u16,
    /// Keep only samples owned by this tile of an overlapping mosaic.
    pub owner: Option<(usize, &'a MosaicReader)>,
    /// Per-band stored-to-physical calibration, indexed by zero-based band;
    /// empty means stored values are used unchanged.
    pub band_scaling: &'a [BandScaling],
    /// Internal TIFF validity bits for this data chunk.
    pub mask: Option<&'a crate::raster::geotiff::MaskWindow>,
    /// Stored sample slots in a partially sparse planar chunk.
    pub band_presence: Option<&'a [bool]>,
    /// Zero-based interleaved alpha sample; pixels with zero alpha are skipped.
    pub alpha_sample: Option<u16>,
    /// `NodataPolicy::Emit`: NoData pixels are walked too, so the cells they fall in
    /// exist in the output with no samples.
    pub emit_nodata: bool,
    /// Bins of a binned histogram scan: the categorical kernel's classes are then the
    /// indices of the bins holding the (calibrated) pixel values.
    pub histogram_bins: Option<&'a crate::histogram::HistogramBins>,
}

impl WalkContext<'_> {
    /// Whether the zero-based sample slot has a stored plane for this chunk.
    #[inline]
    pub fn band_present(&self, slot: usize) -> bool {
        self.band_presence.is_none_or(|present| present[slot])
    }

    /// Calibration for the 1-based `band`, or identity when uncalibrated.
    #[inline]
    pub fn scaling(&self, band: usize) -> BandScaling {
        self.band_scaling
            .get(band.saturating_sub(1))
            .copied()
            .unwrap_or(BandScaling::IDENTITY)
    }
}

/// Whether an interleaved pixel's alpha sample marks it fully transparent.
#[inline(always)]
pub fn is_transparent<T: Copy + Default + PartialEq>(ctx: &WalkContext<'_>, px: &[T]) -> bool {
    ctx.alpha_sample
        .is_some_and(|a| !ctx.band_present(a as usize) || px.get(a as usize) == Some(&T::default()))
}

/// Walk a single-band window. Center sampling batches contiguous pixels
/// through the engine's span kernels.
#[inline(always)]
pub fn walk_direct<T, Acc, E, N>(
    ctx: &WalkContext<'_>,
    slice: &[T],
    is_row_all_nodata: N,
    engine: &E,
    maps: &mut [CellMap<Acc>],
) where
    T: Copy,
    Acc: Clone,
    E: ScanlineEngine<T, Acc>,
    N: Fn(&[T]) -> bool,
{
    let batch =
        ctx.mask.is_none() && ctx.sampling.is_single_point() && !engine.needs_pixel_coordinates();
    walk(
        ctx,
        slice,
        1,
        is_row_all_nodata,
        |px| engine.get_sample(px[0]),
        batch,
        engine,
        maps,
    );
}

/// Walk a window of `ctx.samples_per_pixel` interleaved values; `read` reduces
/// one pixel's values (a band selection or spectral index) to a sample.
#[inline(always)]
pub fn walk_interleaved<'a, T, Acc, E, R>(
    ctx: &WalkContext<'_>,
    slice: &'a [T],
    read: R,
    engine: &E,
    maps: &mut [CellMap<Acc>],
) where
    T: Copy,
    Acc: Clone,
    E: ScanlineEngine<T, Acc>,
    R: Fn(&'a [T]) -> Option<E::Sample>,
{
    walk(
        ctx,
        slice,
        ctx.samples_per_pixel as usize,
        |_| false,
        read,
        false,
        engine,
        maps,
    );
}

/// Single-band walk without mosaic ownership; retained for existing callers.
#[allow(clippy::too_many_arguments)]
#[inline(always)]
pub fn scanline_walk<T, Acc, E, FNoData>(
    slice: &[T],
    chunk: &RasterChunk,
    resolutions: &[Resolution],
    crs_transformer: &CrsTransformer,
    gt: &GeoTransform,
    sampling: &SamplingPattern,
    bbox: Option<[f64; 4]>,
    chunk_stride: u32,
    is_row_all_nodata: FNoData,
    engine: &E,
    chunk_maps: &mut [CellMap<Acc>],
) where
    T: Copy,
    Acc: Clone,
    E: ScanlineEngine<T, Acc>,
    FNoData: Fn(&[T]) -> bool,
{
    let ctx = WalkContext {
        chunk,
        grid: GridKind::H3,
        resolutions,
        resolution_u8s: &[],
        crs: crs_transformer,
        gt,
        sampling,
        bbox,
        stride: chunk_stride,
        samples_per_pixel: 1,
        owner: None,
        band_scaling: &[],
        mask: None,
        band_presence: None,
        alpha_sample: None,
        emit_nodata: false,
        histogram_bins: None,
    };
    walk_direct(&ctx, slice, is_row_all_nodata, engine, chunk_maps);
}

#[allow(clippy::too_many_arguments)]
#[inline(always)]
fn walk<'a, T, Acc, E, N, R>(
    ctx: &WalkContext<'_>,
    slice: &'a [T],
    spp: usize,
    is_row_all_nodata: N,
    read: R,
    batch: bool,
    engine: &E,
    maps: &mut [CellMap<Acc>],
) where
    T: Copy,
    Acc: Clone,
    E: ScanlineEngine<T, Acc>,
    N: Fn(&[T]) -> bool,
    R: Fn(&'a [T]) -> Option<E::Sample>,
{
    let owned_res: Vec<u8>;
    let res_u8s: &[u8] = if !ctx.resolution_u8s.is_empty() {
        ctx.resolution_u8s
    } else {
        owned_res = ctx.resolutions.iter().map(|&r| u8::from(r)).collect();
        &owned_res
    };
    match ctx.grid {
        GridKind::H3 => walk_grid::<T, Acc, E, N, R, H3Backend>(
            ctx,
            res_u8s,
            slice,
            spp,
            is_row_all_nodata,
            read,
            batch,
            engine,
            maps,
        ),
        GridKind::A5 => walk_grid::<T, Acc, E, N, R, A5Backend>(
            ctx,
            res_u8s,
            slice,
            spp,
            is_row_all_nodata,
            read,
            batch,
            engine,
            maps,
        ),
        GridKind::S2 => walk_grid::<T, Acc, E, N, R, S2Backend>(
            ctx,
            res_u8s,
            slice,
            spp,
            is_row_all_nodata,
            read,
            batch,
            engine,
            maps,
        ),
        GridKind::Healpix => walk_grid::<T, Acc, E, N, R, HealpixBackend>(
            ctx,
            res_u8s,
            slice,
            spp,
            is_row_all_nodata,
            read,
            batch,
            engine,
            maps,
        ),
    }
}

#[allow(clippy::too_many_arguments)]
#[inline(always)]
fn walk_grid<'a, T, Acc, E, N, R, B>(
    ctx: &WalkContext<'_>,
    res_u8s: &[u8],
    slice: &'a [T],
    spp: usize,
    is_row_all_nodata: N,
    read: R,
    batch: bool,
    engine: &E,
    maps: &mut [CellMap<Acc>],
) where
    T: Copy,
    Acc: Clone,
    E: ScanlineEngine<T, Acc>,
    N: Fn(&[T]) -> bool,
    R: Fn(&'a [T]) -> Option<E::Sample>,
    B: RowBatchBackend,
{
    let chunk = ctx.chunk;
    let width = chunk.width as usize;
    let spp = spp.max(1);
    if width == 0 || slice.is_empty() {
        return;
    }
    let stride = match ctx.stride as usize * spp {
        s if s > 0 && slice.len() >= s => s,
        _ => width * spp,
    };
    let num_res = res_u8s.len();
    let max_res = res_u8s.iter().copied().max().unwrap_or(0);
    let combine = engine.combine_sample_weights();
    let pruner = RowPruner::new(ctx);
    let mut projector = SampleProjector::new(ctx);
    let mut runs = Runs::<Acc, B>::new(num_res, res_u8s, engine);
    let mut positions: Vec<(B::Point, f64)> = Vec::with_capacity(ctx.sampling.points.len());
    let mut assignments: Vec<(u64, f64)> = Vec::with_capacity(ctx.sampling.points.len());
    let mut position_cells: Vec<u64> = Vec::with_capacity(ctx.sampling.points.len() * num_res);

    for r in 0..chunk.height as usize {
        let start = r * stride;
        if start >= slice.len() {
            break;
        }
        let row_px = ((slice.len() - start) / spp).min(width);
        let row = &slice[start..start + row_px * spp];
        if is_row_all_nodata(row) {
            continue;
        }
        let row_idx = chunk.row_offset as usize + r;
        let cols = match &pruner {
            Some(p) => match p.columns(ctx, row_idx, row_px) {
                Some(cols) => cols,
                None => continue,
            },
            None => 0..row_px,
        };
        projector.start_row(ctx, row_idx);
        // Batch mode: pixels in `span_start..` all map to `runs.cells`.
        // Invalid pixels may sit inside a span; the span kernels skip them.
        let mut span_start: Option<usize> = None;

        if batch && ctx.owner.is_none() {
            debug_assert_eq!(spp, 1);
            let sp = ctx.sampling.points[0];
            let col_offset = chunk.col_offset as usize;
            if B::SUPPORTS_ROW_BATCH
                && !res_u8s.is_empty()
                && (B::SUPPORTS_MULTI_RES_ROW_BATCH || res_u8s.len() == 1)
            {
                if let Some((lat_deg, lon_col0, dlon)) =
                    projector.constant_lat_affine_lon(ctx, col_offset, sp)
                {
                    if lat_deg.is_finite() && (-90.0..=90.0).contains(&lat_deg) {
                        let active_cols = match ctx.bbox {
                            None => {
                                let last_c = cols.end.saturating_sub(1);
                                let first_lon = lon_col0 + cols.start as f64 * dlon;
                                let last_lon = lon_col0 + last_c as f64 * dlon;
                                (first_lon.is_finite() && last_lon.is_finite())
                                    .then_some(cols.clone())
                            }
                            Some([min_lon, min_lat, max_lon, max_lat]) => {
                                if lat_deg < min_lat || lat_deg > max_lat {
                                    continue;
                                }
                                if dlon > 0.0 && min_lon <= max_lon {
                                    let last_c = cols.end.saturating_sub(1);
                                    let row_west = lon_col0 + cols.start as f64 * dlon;
                                    let row_east = lon_col0 + last_c as f64 * dlon;
                                    // `is_point_in_bbox` takes -180 as part of a box that
                                    // reaches 180; raw longitudes cannot express that, so
                                    // such rows take the scalar predicate. Within
                                    // [-180, 180) normalization is monotone, so searching
                                    // the normalized longitudes the scalar predicate
                                    // compares selects exactly the pixels it would.
                                    let seam = row_west <= -180.0 && max_lon >= 180.0;
                                    if row_west.is_finite()
                                        && row_east.is_finite()
                                        && row_west >= -180.0
                                        && row_east < 180.0
                                        && !seam
                                    {
                                        let col_lon = |c: usize| {
                                            super::coordinates::wrap_lon(projector.affine_lon(
                                                col_offset + c,
                                                row_idx,
                                                sp,
                                            ))
                                        };
                                        let mut lo = cols.start;
                                        let mut lo_hi = cols.end;
                                        while lo < lo_hi {
                                            let m = lo + (lo_hi - lo) / 2;
                                            if col_lon(m) < min_lon {
                                                lo = m + 1;
                                            } else {
                                                lo_hi = m;
                                            }
                                        }
                                        let mut hi = lo;
                                        let mut hi_hi = cols.end;
                                        while hi < hi_hi {
                                            let m = hi + (hi_hi - hi) / 2;
                                            if col_lon(m) <= max_lon {
                                                hi = m + 1;
                                            } else {
                                                hi_hi = m;
                                            }
                                        }
                                        if lo >= hi {
                                            continue;
                                        }
                                        Some(lo..hi)
                                    } else {
                                        None
                                    }
                                } else {
                                    None
                                }
                            }
                        };
                        if let Some(active_cols) = active_cols {
                            if let Some(row_state) = B::prepare_row(
                                &mut runs.indexer,
                                lat_deg,
                                lon_col0,
                                dlon,
                                projector.exact_lon(col_offset, sp),
                                max_res,
                            ) {
                                const BATCH: usize = 64;
                                let mut fine_cells = [0u64; BATCH];
                                let mut cur_fine: Option<u64> = None;
                                let mut c = active_cols.start;
                                while c < active_cols.end {
                                    let n = (active_cols.end - c).min(BATCH);
                                    if is_row_all_nodata(&row[c..c + n]) {
                                        c += n;
                                        continue;
                                    }
                                    B::index_row_batch(
                                        &mut runs.indexer,
                                        &row_state,
                                        c,
                                        &mut fine_cells[..n],
                                    );
                                    for (k, &cell) in fine_cells[..n].iter().enumerate() {
                                        if Some(cell) == cur_fine {
                                            continue;
                                        }
                                        let col_c = c + k;
                                        if read(&row[col_c..col_c + 1]).is_none() {
                                            continue;
                                        }
                                        runs.advance_from_finest(
                                            cell,
                                            max_res,
                                            res_u8s,
                                            &row[..col_c],
                                            &mut span_start,
                                            engine,
                                            maps,
                                        );
                                        cur_fine = Some(cell);
                                    }
                                    c += n;
                                }
                                if let Some(s) = span_start {
                                    runs.add_span(&row[s..active_cols.end], engine);
                                }
                                continue;
                            }
                        }
                    }
                }
            }
            // Fallback for multi-res H3 or when row-batching does not apply: share
            // the coordinate transform across this single-sample row.
            if ctx.grid == GridKind::H3 && ctx.bbox.is_none() {
                if let Some((lat, _, _)) = projector.constant_lat_affine_lon(ctx, col_offset, sp) {
                    if (-90.0..=90.0).contains(&lat) {
                        let exact = projector.exact_lon(col_offset, sp);
                        for c in cols.clone() {
                            if read(&row[c..c + 1]).is_none() {
                                continue;
                            }
                            // Counted like the scalar path's per-sample transform.
                            let lon = super::profile::measure_transform(|| exact.at(c));
                            let Some(point) = B::make_point(lon, lat) else {
                                super::profile::transform_failed();
                                if let Some(s) = span_start.take() {
                                    runs.add_span(&row[s..c], engine);
                                }
                                continue;
                            };
                            runs.advance_cells(
                                point,
                                res_u8s,
                                &row[..c],
                                &mut span_start,
                                engine,
                                maps,
                            );
                        }
                        if let Some(s) = span_start {
                            runs.add_span(&row[s..cols.end], engine);
                        }
                        continue;
                    }
                }
            }
            for c in cols.clone() {
                if read(&row[c..c + 1]).is_none() {
                    continue;
                }
                let Some((lon, lat)) = projector
                    .project(col_offset + c, row_idx, 0, sp)
                    .filter(|&(_, lat)| (-90.0..=90.0).contains(&lat))
                else {
                    super::profile::transform_failed();
                    if let Some(s) = span_start.take() {
                        runs.add_span(&row[s..c], engine);
                    }
                    continue;
                };
                if !is_point_in_bbox(lon, lat, ctx.bbox) {
                    if let Some(s) = span_start.take() {
                        runs.add_span(&row[s..c], engine);
                    }
                    continue;
                }
                let Some(ll) = B::make_point(lon, lat) else {
                    super::profile::transform_failed();
                    if let Some(s) = span_start.take() {
                        runs.add_span(&row[s..c], engine);
                    }
                    continue;
                };
                runs.advance_cells(ll, res_u8s, &row[..c], &mut span_start, engine, maps);
            }
            if let Some(s) = span_start {
                runs.add_span(&row[s..cols.end], engine);
            }
            continue;
        }

        for c in cols.clone() {
            let col = chunk.col_offset as usize + c;
            let sample = if ctx.mask.is_some_and(|mask| !mask.is_valid(col, row_idx)) {
                engine.masked_sample()
            } else {
                read(&row[c * spp..(c + 1) * spp])
            };
            let Some(sample) = sample else {
                continue;
            };
            positions.clear();
            for (k, sp) in ctx.sampling.points.iter().enumerate() {
                let Some((lon, lat)) = projector
                    .project(col, row_idx, k, *sp)
                    .filter(|&(_, lat)| (-90.0..=90.0).contains(&lat))
                else {
                    super::profile::transform_failed();
                    continue;
                };
                if !is_point_in_bbox(lon, lat, ctx.bbox) {
                    continue;
                }
                if let Some((tile_idx, mosaic)) = ctx.owner {
                    if !mosaic.is_point_owned_by(tile_idx, lon, lat) {
                        continue;
                    }
                }
                match B::make_point(lon, lat) {
                    Some(ll) => positions.push((ll, sp.weight)),
                    None => super::profile::transform_failed(),
                }
            }
            if positions.is_empty() {
                // A valid pixel outside the walk must not enter a span.
                if let Some(s) = span_start.take() {
                    runs.add_span(&row[s..c], engine);
                }
                continue;
            }

            if batch {
                runs.advance_cells(
                    positions[0].0,
                    res_u8s,
                    &row[..c],
                    &mut span_start,
                    engine,
                    maps,
                );
                continue;
            }

            // Row-major by position: `position_cells[p * num_res + i]`.
            position_cells.resize(positions.len() * num_res, 0);
            for (&(ll, _), cells) in positions
                .iter()
                .zip(position_cells.chunks_exact_mut(num_res))
            {
                B::index_all(&mut runs.indexer, ll, res_u8s, cells);
            }
            for i in 0..num_res {
                assignments.clear();
                assignments.extend(
                    positions
                        .iter()
                        .zip(position_cells.chunks_exact(num_res))
                        .map(|(&(_, w), cells)| (cells[i], w)),
                );
                // A pixel contributes its retained weight in each cell once;
                // custom patterns need not sum to one. Cells keep the order
                // of their first sample.
                if combine && assignments.len() > 1 {
                    combine_by_cell(&mut assignments);
                }
                for &(cell, weight) in &assignments {
                    runs.update(
                        i,
                        cell,
                        sample,
                        weight,
                        (col, row_idx),
                        engine,
                        &mut maps[i],
                    );
                }
            }
        }
        if let Some(s) = span_start {
            runs.add_span(&row[s..cols.end], engine);
        }
    }
    runs.finish(engine, maps);
}

/// Merge the weights of samples that share a cell, keeping each cell at the
/// position of its first sample. Left unchanged if a merged weight could
/// overflow, so no observation gets an infinite weight.
fn combine_by_cell(assignments: &mut Vec<(u64, f64)>) {
    if !assignments
        .iter()
        .map(|a| a.1.abs())
        .sum::<f64>()
        .is_finite()
    {
        return;
    }
    let mut len = 0;
    for k in 0..assignments.len() {
        let (cell, weight) = assignments[k];
        match assignments[..len].iter_mut().find(|a| a.0 == cell) {
            Some(prev) => prev.1 += weight,
            None => {
                assignments[len] = (cell, weight);
                len += 1;
            }
        }
    }
    assignments.truncate(len);
}

/// Row-dependent projection terms. Horizontal shear is allowed: only d affects y.
enum RowCache<'a> {
    None,
    Wgs84(Vec<f64>),
    Mercator(Vec<f64>),
    Albers(AlbersInverse<'a>, Option<Vec<(f64, f64)>>),
}

struct SampleProjector<'a> {
    transformer: CoordinateTransformer<'a>,
    gt: &'a GeoTransform,
    cache: RowCache<'a>,
}

impl<'a> SampleProjector<'a> {
    fn new(ctx: &WalkContext<'a>) -> Self {
        let row_invariant = ctx.gt.d == 0.0;
        let capacity = ctx.sampling.points.len();
        let cache = match ctx.crs {
            CrsTransformer::Wgs84Identity if row_invariant => {
                RowCache::Wgs84(Vec::with_capacity(capacity))
            }
            CrsTransformer::WebMercatorFast if row_invariant => {
                RowCache::Mercator(Vec::with_capacity(capacity))
            }
            CrsTransformer::AlbersConic(albers) => RowCache::Albers(
                albers.prepare_inverse(),
                row_invariant.then(|| Vec::with_capacity(capacity)),
            ),
            _ => RowCache::None,
        };
        Self {
            transformer: CoordinateTransformer::new(ctx.gt, ctx.crs),
            gt: ctx.gt,
            cache,
        }
    }

    fn start_row(&mut self, ctx: &WalkContext<'_>, row_idx: usize) {
        let row_y = |sp: &SamplePoint| self.gt.pixel_to_coord(0.0, row_idx as f64 + sp.dy).1;
        match &mut self.cache {
            RowCache::Wgs84(lats) => {
                lats.clear();
                lats.extend(ctx.sampling.points.iter().map(row_y));
            }
            RowCache::Mercator(lats) => {
                lats.clear();
                lats.extend(
                    ctx.sampling
                        .points
                        .iter()
                        .map(|sp| web_mercator_lat(row_y(sp))),
                );
            }
            RowCache::Albers(inverse, Some(yps)) => {
                yps.clear();
                yps.extend(
                    ctx.sampling
                        .points
                        .iter()
                        .map(|sp| inverse.row_yp(row_y(sp))),
                );
            }
            _ => {}
        }
    }

    /// Project sampling point k, skipping samples outside the projection's domain.
    #[inline(always)]
    fn project(&self, col: usize, row_idx: usize, k: usize, sp: SamplePoint) -> Option<(f64, f64)> {
        if matches!(self.cache, RowCache::None) {
            return self.transformer.subpixel_to_wgs84(col, row_idx, sp).ok();
        }
        super::profile::measure_transform(|| {
            let (x, y) = self
                .gt
                .pixel_to_coord(col as f64 + sp.dx, row_idx as f64 + sp.dy);
            let (lon, lat) = match &self.cache {
                RowCache::Wgs84(lats) => (x, lats[k]),
                RowCache::Mercator(lats) => (web_mercator_lon(x), lats[k]),
                RowCache::Albers(inverse, Some(yps)) => {
                    let (y_p, y_p_sq) = yps[k];
                    inverse.transform_with_yp(x, y_p, y_p_sq)
                }
                RowCache::Albers(inverse, None) => inverse.transform_point(x, y),
                RowCache::None => unreachable!(),
            };
            (lon.is_finite() && lat.is_finite()).then_some((lon, lat))
        })
    }

    /// Extract row-constant latitude and affine longitude parameters `(lat_deg, lon_col0_deg, dlon_deg)`
    /// for north-up/south-up WGS84 and Web Mercator center rows without shear.
    #[inline(always)]
    fn constant_lat_affine_lon(
        &self,
        ctx: &WalkContext<'_>,
        col_offset: usize,
        sp: SamplePoint,
    ) -> Option<(f64, f64, f64)> {
        if ctx.gt.b != 0.0 || ctx.gt.d != 0.0 {
            return None;
        }
        match &self.cache {
            RowCache::Wgs84(lats) => Some((
                lats[0],
                self.gt.c0 + (col_offset as f64 + sp.dx) * self.gt.a,
                self.gt.a,
            )),
            RowCache::Mercator(lats) => {
                let scale = RAD_TO_DEG / WGS84_A;
                Some((
                    lats[0],
                    (self.gt.c0 + (col_offset as f64 + sp.dx) * self.gt.a) * scale,
                    self.gt.a * scale,
                ))
            }
            _ => None,
        }
    }

    /// The exact column-longitude formula of [`Self::affine_lon`] for a row whose
    /// first column is `col_offset`, for batched rows to recompute guarded samples.
    fn exact_lon(&self, col_offset: usize, sp: SamplePoint) -> crate::grid::ExactLon {
        crate::grid::ExactLon {
            c0: self.gt.c0,
            a: self.gt.a,
            col_offset,
            dx: sp.dx,
            mercator: matches!(self.cache, RowCache::Mercator(_)),
        }
    }

    /// Exact longitude for `col` matching [`Self::project`] on constant-latitude rows.
    #[inline(always)]
    fn affine_lon(&self, col: usize, row_idx: usize, sp: SamplePoint) -> f64 {
        let x = self
            .gt
            .pixel_to_coord(col as f64 + sp.dx, row_idx as f64 + sp.dy)
            .0;
        match &self.cache {
            RowCache::Wgs84(_) => x,
            RowCache::Mercator(_) => web_mercator_lon(x),
            _ => unreachable!(),
        }
    }
}

/// Current cell (None before the first) and partial accumulator per
/// resolution, and the indexer that remembers recent cells across samples.
struct Runs<Acc, B: RowBatchBackend> {
    cells: Vec<Option<u64>>,
    next_cells: Vec<u64>,
    accs: Vec<Acc>,
    indexer: B::Indexer,
}

impl<Acc: Clone, B: RowBatchBackend> Runs<Acc, B> {
    fn new<T, E: ScanlineEngine<T, Acc>>(num_res: usize, res_u8s: &[u8], engine: &E) -> Self {
        Self {
            cells: vec![None; num_res],
            next_cells: vec![0; num_res],
            accs: (0..num_res).map(|_| engine.new_acc()).collect(),
            indexer: B::new_indexer(res_u8s),
        }
    }

    /// Flush the preceding span if any resolution changed and restart changed runs.
    #[inline(always)]
    fn commit_next_cells<T, E: ScanlineEngine<T, Acc>>(
        &mut self,
        preceding: &[T],
        span_start: &mut Option<usize>,
        engine: &E,
        maps: &mut [CellMap<Acc>],
    ) {
        let changed = self
            .next_cells
            .iter()
            .zip(&self.cells)
            .any(|(&next, &cell)| Some(next) != cell);
        if changed {
            if let Some(s) = span_start.take() {
                self.add_span(&preceding[s..], engine);
            }
            for (i, map) in maps.iter_mut().enumerate() {
                let cell = self.next_cells[i];
                if Some(cell) != self.cells[i] {
                    self.restart(i, cell, engine, map);
                }
            }
        }
        span_start.get_or_insert(preceding.len());
    }

    /// Index every resolution and flush the preceding span before restarting any run.
    #[inline(always)]
    fn advance_cells<T, E: ScanlineEngine<T, Acc>>(
        &mut self,
        ll: B::Point,
        resolutions: &[u8],
        preceding: &[T],
        span_start: &mut Option<usize>,
        engine: &E,
        maps: &mut [CellMap<Acc>],
    ) {
        B::index_all(&mut self.indexer, ll, resolutions, &mut self.next_cells);
        self.commit_next_cells(preceding, span_start, engine, maps);
    }

    /// Derive every requested resolution from a pre-indexed `finest_cell` at `max_res`
    /// and flush/restart runs.
    #[inline(always)]
    #[allow(clippy::too_many_arguments)]
    fn advance_from_finest<T, E: ScanlineEngine<T, Acc>>(
        &mut self,
        finest_cell: u64,
        max_res: u8,
        resolutions: &[u8],
        preceding: &[T],
        span_start: &mut Option<usize>,
        engine: &E,
        maps: &mut [CellMap<Acc>],
    ) {
        B::parents_from_finest(finest_cell, max_res, resolutions, &mut self.next_cells);
        self.commit_next_cells(preceding, span_start, engine, maps);
    }

    #[inline]
    fn restart<T, E: ScanlineEngine<T, Acc>>(
        &mut self,
        i: usize,
        cell: u64,
        engine: &E,
        map: &mut CellMap<Acc>,
    ) {
        flush_run(map, self.cells[i], &mut self.accs[i], engine);
        self.cells[i] = Some(cell);
    }

    #[allow(clippy::too_many_arguments)]
    #[inline]
    fn update<T, E: ScanlineEngine<T, Acc>>(
        &mut self,
        i: usize,
        cell: u64,
        sample: E::Sample,
        weight: f64,
        pixel: (usize, usize),
        engine: &E,
        map: &mut CellMap<Acc>,
    ) {
        if Some(cell) != self.cells[i] {
            self.restart(i, cell, engine, map);
        }
        if engine.needs_pixel_coordinates() {
            engine.update_sample_at(&mut self.accs[i], sample, weight, pixel.0, pixel.1);
        } else {
            engine.update_sample(&mut self.accs[i], sample, weight);
        }
    }

    /// Only called once every resolution has a current cell.
    #[inline]
    fn add_span<T, E: ScanlineEngine<T, Acc>>(&mut self, values: &[T], engine: &E) {
        if let [acc] = self.accs.as_mut_slice() {
            engine.accumulate_span(acc, values);
        } else {
            engine.accumulate_span_multi(&mut self.accs, values);
        }
    }

    fn finish<T, E: ScanlineEngine<T, Acc>>(mut self, engine: &E, maps: &mut [CellMap<Acc>]) {
        for (i, map) in maps.iter_mut().enumerate() {
            flush_run(map, self.cells[i], &mut self.accs[i], engine);
        }
    }
}

/// Merge a finished run into the chunk map, moving rather than cloning new entries.
#[inline]
fn flush_run<T, Acc, E: ScanlineEngine<T, Acc>>(
    map: &mut CellMap<Acc>,
    cell: Option<u64>,
    acc: &mut Acc,
    engine: &E,
) {
    let Some(cell) = cell.filter(|_| engine.has_samples(acc)) else {
        return;
    };
    if cell == 0 {
        // 0 is no cell in any grid: it marks a sample the backend could not index.
        engine.clear_acc(acc);
        return;
    }
    match map.entry(cell) {
        Entry::Occupied(mut entry) => {
            engine.merge_acc(entry.get_mut(), acc);
            engine.clear_acc(acc);
        }
        Entry::Vacant(entry) => {
            entry.insert(std::mem::replace(acc, engine.new_acc()));
        }
    }
}

/// Conservative row and column limits for bbox queries on north-up WGS84 and
/// Web Mercator grids, where latitude depends only on the row and longitude is
/// affine in the column. Every retained sample is still tested exactly.
struct RowPruner {
    bbox: [f64; 4],
    lon0: f64,
    lon_step: f64,
    dx_min: f64,
    dx_max: f64,
}

impl RowPruner {
    fn new(ctx: &WalkContext<'_>) -> Option<Self> {
        let bbox = ctx.bbox?;
        let gt = ctx.gt;
        if !(gt.b == 0.0 && gt.d == 0.0 && gt.a > 0.0 && gt.e < 0.0) {
            return None;
        }
        let (lon0, lon_step) = match ctx.crs {
            CrsTransformer::Wgs84Identity => (gt.c0, gt.a),
            CrsTransformer::WebMercatorFast => {
                (gt.c0 / WGS84_A * RAD_TO_DEG, gt.a / WGS84_A * RAD_TO_DEG)
            }
            _ => return None,
        };
        let points = &ctx.sampling.points;
        Some(Self {
            bbox,
            lon0,
            lon_step,
            dx_min: points.iter().map(|p| p.dx).fold(f64::INFINITY, f64::min),
            dx_max: points
                .iter()
                .map(|p| p.dx)
                .fold(f64::NEG_INFINITY, f64::max),
        })
    }

    /// Columns of this row that may hold a sample inside the bbox, or None
    /// when no sample of the row can be inside it.
    fn columns(
        &self,
        ctx: &WalkContext<'_>,
        row_idx: usize,
        row_px: usize,
    ) -> Option<Range<usize>> {
        let [min_lon, min_lat, max_lon, max_lat] = self.bbox;

        // Same expressions as sample projection, so the latitude test is exact.
        let (mut lat_lo, mut lat_hi) = (f64::INFINITY, f64::NEG_INFINITY);
        for sp in &ctx.sampling.points {
            let (x, y) = ctx.gt.pixel_to_coord(0.0, row_idx as f64 + sp.dy);
            let Ok((_, lat)) = ctx.crs.transform_point(x, y) else {
                return Some(0..row_px);
            };
            lat_lo = lat_lo.min(lat);
            lat_hi = lat_hi.max(lat);
        }
        if lat_hi < min_lat || lat_lo > max_lat {
            return None;
        }

        // Longitude windows are only linear when neither the bbox nor the row
        // wraps; otherwise leave the exact per-sample test to decide.
        let col0 = ctx.chunk.col_offset as f64;
        let row_west = self.lon0 + col0 * self.lon_step;
        let row_east = self.lon0 + (col0 + row_px as f64) * self.lon_step;
        if min_lon > max_lon || row_west < -180.0 || row_east > 180.0 {
            return Some(0..row_px);
        }
        // Pad one column on each side to absorb rounding in the linear model.
        let first = ((min_lon - self.lon0) / self.lon_step - self.dx_max - col0).floor() - 1.0;
        let last = ((max_lon - self.lon0) / self.lon_step - self.dx_min - col0).floor() + 2.0;
        if !first.is_finite() || !last.is_finite() {
            return Some(0..row_px);
        }
        let clamp = |v: f64| v.clamp(0.0, row_px as f64) as usize;
        let cols = clamp(first)..clamp(last);
        (!cols.is_empty()).then_some(cols)
    }
}

/// Walk contexts for checking that two kernel builds agree: WGS84 north-up,
/// WGS84 rotated and sheared, UTM and Web Mercator, each with centre and
/// sixteen-point sampling, at resolutions 7, 9 and 11. `f` gets each context.
#[cfg(all(test, target_arch = "x86_64"))]
pub(crate) fn for_each_kernel_test_context(mut f: impl FnMut(&str, &WalkContext<'_>)) {
    let chunk = RasterChunk {
        col_offset: 3,
        row_offset: 5,
        width: 48,
        height: 32,
    };
    let resolutions = [7u8, 9, 11].map(|r| Resolution::try_from(r).unwrap());
    let utm = CrsTransformer::from_epsg_code(32610).unwrap();
    let mercator = CrsTransformer::from_epsg_code(3857).unwrap();
    let wgs84 = CrsTransformer::Wgs84Identity;
    let cases: [(&str, &CrsTransformer, GeoTransform); 4] = [
        (
            "wgs84",
            &wgs84,
            GeoTransform {
                c0: -122.41,
                a: 0.0007,
                b: 0.0,
                f0: 37.81,
                d: 0.0,
                e: -0.0007,
            },
        ),
        (
            "wgs84 rotated",
            &wgs84,
            GeoTransform {
                c0: -122.41,
                a: 0.0006,
                b: 0.0002,
                f0: 37.81,
                d: 0.0001,
                e: -0.0006,
            },
        ),
        (
            "utm 10n",
            &utm,
            GeoTransform {
                c0: 551_000.0,
                a: 30.0,
                b: 0.0,
                f0: 4_180_000.0,
                d: 0.0,
                e: -30.0,
            },
        ),
        (
            "web mercator",
            &mercator,
            GeoTransform {
                c0: -13_627_665.27,
                a: 38.2,
                b: 0.0,
                f0: 4_547_675.35,
                d: 0.0,
                e: -38.2,
            },
        ),
    ];
    for (name, crs, gt) in cases {
        for sampling in [SamplingPattern::center(), SamplingPattern::sixteen_point()] {
            let ctx = WalkContext {
                chunk: &chunk,
                grid: GridKind::H3,
                resolutions: &resolutions,
                resolution_u8s: &[7, 9, 11],
                crs,
                gt: &gt,
                sampling: &sampling,
                bbox: None,
                stride: 0,
                samples_per_pixel: 1,
                owner: None,
                band_scaling: &[],
                mask: None,
                band_presence: None,
                alpha_sample: None,
                emit_nodata: false,
                histogram_bins: None,
            };
            f(name, &ctx);
        }
    }
}

#[cfg(test)]
mod tests;
