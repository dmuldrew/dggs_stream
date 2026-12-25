//! Continuous, ground-area-weighted window aggregation.
//!
//! See [`scan_ground_area`] for the streaming entry point.

use std::cell::RefCell;
use std::collections::HashMap;

use crate::aggregator::area_accumulator::AreaAccumulator;
use crate::aggregator::cell_hash::CellIdBuildHasher;
use crate::aggregator::sampling::SamplingPattern;
use crate::aggregator::simd::SimdSpanAccumulate;
use crate::error::{DggsStreamError, Result};
use crate::raster::ground_area::{is_north_up_wgs84, wgs84_pixel_area, PixelAreas};
use crate::raster::metadata::BandScaling;

use super::borrowed::BorrowedSamples;
use super::partial::PartialMerger;
use super::{HorizonStreamKernel, MultiHorizonStreamer, MultiResolutionConfig};
use crate::raster::geotiff::GeoTiffStreamReader;

use super::walker::{
    is_slice_all_native_nodata, is_transparent, walk_direct, walk_interleaved, ScanlineEngine,
    WalkContext,
};

/// A window's per-resolution area-weighted cell maps.
pub type AreaWindowMaps = Vec<HashMap<u64, AreaAccumulator, CellIdBuildHasher>>;

struct AreaEngine<'a, T> {
    areas: PixelAreas<'a>,
    nodata: Option<T>,
    scaling: BandScaling,
    track_quantiles: bool,
    error: RefCell<Option<DggsStreamError>>,
}

impl<T: SimdSpanAccumulate> ScanlineEngine<T, AreaAccumulator> for AreaEngine<'_, T> {
    type Sample = f64;

    fn combine_sample_weights(&self) -> bool {
        true
    }
    fn needs_pixel_coordinates(&self) -> bool {
        true
    }
    fn new_acc(&self) -> AreaAccumulator {
        AreaAccumulator::empty(self.track_quantiles)
    }
    fn clear_acc(&self, acc: &mut AreaAccumulator) {
        acc.clear();
    }
    fn has_samples(&self, acc: &AreaAccumulator) -> bool {
        acc.pixel_count() > 0.0
    }
    fn merge_acc(&self, dest: &mut AreaAccumulator, src: &AreaAccumulator) {
        dest.merge(src);
    }
    fn accumulate_span(&self, _: &mut AreaAccumulator, _: &[T]) {
        unreachable!("area aggregation requires pixel coordinates")
    }
    fn accumulate_span_multi(&self, _: &mut [AreaAccumulator], _: &[T]) {
        unreachable!("area aggregation requires pixel coordinates")
    }
    fn get_sample(&self, pixel: T) -> Option<f64> {
        if !pixel.is_valid(self.nodata) {
            return None;
        }
        let value = self.scaling.apply(pixel.to_f64_val());
        value.is_finite().then_some(value)
    }
    fn update_sample(&self, _: &mut AreaAccumulator, _: f64, _: f64) {
        unreachable!("area aggregation requires pixel coordinates")
    }
    fn update_sample_at(
        &self,
        acc: &mut AreaAccumulator,
        value: f64,
        fraction: f64,
        col: usize,
        row: usize,
    ) {
        if self.error.borrow().is_some() {
            return;
        }
        // Normalized equal weights can round just above one when combined.
        let fraction = if fraction > 1.0 && fraction <= 1.0 + 1e-12 {
            1.0
        } else {
            fraction
        };
        let result = self
            .areas
            .pixel_area(col, row)
            .and_then(|area| acc.update_pixel(value, fraction, area));
        if let Err(error) = result {
            *self.error.borrow_mut() = Some(error);
        }
    }
}

/// Aggregate a single-band WGS84 window into fresh area-weighted maps.
///
/// `source_epsg` must be the effective source CRS, including any user override;
/// the caller is responsible for resolving it from the raster metadata. This
/// currently accepts only EPSG:4326, north-up geometry and uniform sampling
/// patterns whose weights sum to one. Outputs remain private until the entire
/// window succeeds. Nodata is matched before calibration.
pub fn aggregate_wgs84_area_window<T: SimdSpanAccumulate + Default>(
    ctx: &WalkContext<'_>,
    values: &[T],
    nodata: Option<T>,
    source_epsg: u32,
) -> Result<AreaWindowMaps> {
    let mut maps: AreaWindowMaps = (0..resolution_count(ctx))
        .map(|_| HashMap::default())
        .collect();
    if source_epsg != 4326 || !is_north_up_wgs84(ctx.gt, ctx.crs) {
        return Err(DggsStreamError::InvalidParameter(
            "aggregate_wgs84_area_window requires a north-up EPSG:4326 window".into(),
        ));
    }
    aggregate_into(ctx, values, nodata, false, &mut maps)?;
    Ok(maps)
}

fn resolution_count(ctx: &WalkContext<'_>) -> usize {
    if ctx.resolution_u8s.is_empty() {
        ctx.resolutions.len()
    } else {
        ctx.resolution_u8s.len()
    }
}

/// Whether pixels hold one value, alone or followed by an alpha sample: the layouts
/// area weighting accepts.
fn single_band_layout(samples_per_pixel: u16, alpha_sample: Option<u16>) -> bool {
    matches!((samples_per_pixel, alpha_sample), (1, None) | (2, Some(1)))
}

/// Walk an area-weighted window whose pixels are a value, or a value and an alpha
/// sample. Transparent pixels are skipped as NoData.
pub(super) fn walk_area_window<T, Acc, E>(
    ctx: &WalkContext<'_>,
    values: &[T],
    nodata: Option<T>,
    engine: &E,
    maps: &mut [HashMap<u64, Acc, CellIdBuildHasher>],
) where
    T: crate::aggregator::nodata::NativeNoData + Default,
    Acc: Clone,
    E: ScanlineEngine<T, Acc>,
{
    if ctx.alpha_sample.is_none() {
        walk_direct(
            ctx,
            values,
            |s| is_slice_all_native_nodata(s, nodata),
            engine,
            maps,
        );
        return;
    }
    walk_interleaved(
        ctx,
        values,
        |px: &[T]| {
            if !ctx.band_present(0) || is_transparent(ctx, px) {
                return None;
            }
            engine.get_sample(px[0])
        },
        engine,
        maps,
    );
}

/// Check that `sampling` gives every point inside the pixel an equal share of it, the
/// patterns area weighting accepts: a point then stands for that share of the pixel's
/// ellipsoidal area.
pub(super) fn validate_area_sampling(sampling: &SamplingPattern) -> Result<()> {
    let points = &sampling.points;
    if points.is_empty()
        || points.iter().any(|p| {
            !p.weight.is_finite()
                || p.weight <= 0.0
                || !p.dx.is_finite()
                || !p.dy.is_finite()
                || !(0.0..=1.0).contains(&p.dx)
                || !(0.0..=1.0).contains(&p.dy)
        })
    {
        return Err(DggsStreamError::InvalidParameter(
            "invalid area sampling pattern".into(),
        ));
    }
    let first = points[0].weight;
    let total: f64 = points.iter().map(|p| p.weight).sum();
    if points.iter().any(|p| (p.weight - first).abs() > 1e-12) || (total - 1.0).abs() > 1e-12 {
        return Err(DggsStreamError::InvalidParameter(
            "area weighting requires uniform sample weights summing to one".into(),
        ));
    }
    Ok(())
}

/// Check that a window can be area-weighted: one band (optionally with an alpha sample),
/// a uniform sampling pattern, and a non-empty window of `len` samples whose pixels, on a
/// north-up WGS84 raster, have a valid area. Shared by the continuous and categorical kernels.
pub(super) fn validate_area_window(
    ctx: &WalkContext<'_>,
    len: usize,
    resolutions: usize,
) -> Result<()> {
    if !single_band_layout(ctx.samples_per_pixel, ctx.alpha_sample) {
        return Err(DggsStreamError::InvalidParameter(
            "area window kernel requires a single band, optionally with alpha".into(),
        ));
    }
    validate_area_sampling(ctx.sampling)?;
    let width = ctx.chunk.width as usize;
    let height = ctx.chunk.height as usize;
    if width == 0 || height == 0 || resolutions == 0 {
        return Err(DggsStreamError::InvalidParameter(
            "area window must be non-empty".into(),
        ));
    }
    let stride = if ctx.stride == 0 {
        width
    } else {
        ctx.stride as usize
    };
    let required = (height - 1)
        .checked_mul(stride)
        .and_then(|n| n.checked_add(width))
        .and_then(|n| n.checked_mul(ctx.samples_per_pixel as usize))
        .ok_or_else(|| DggsStreamError::InvalidParameter("area window size overflow".into()))?;
    if stride < width || len < required {
        return Err(DggsStreamError::InvalidParameter(
            "truncated or invalid area window".into(),
        ));
    }
    let last_col = (ctx.chunk.col_offset as usize)
        .checked_add(width - 1)
        .ok_or_else(|| DggsStreamError::InvalidParameter("area column overflow".into()))?;
    let last_row = (ctx.chunk.row_offset as usize)
        .checked_add(height - 1)
        .ok_or_else(|| DggsStreamError::InvalidParameter("area row overflow".into()))?;
    // Validate the window endpoints even when all values are nodata or filtered. In any
    // other CRS the pixels at the raster's edges may lie outside its domain, which matters
    // only where they hold a value.
    if is_north_up_wgs84(ctx.gt, ctx.crs) {
        wgs84_pixel_area(
            ctx.gt,
            ctx.chunk.col_offset as usize,
            ctx.chunk.row_offset as usize,
        )?;
        wgs84_pixel_area(ctx.gt, last_col, last_row)?;
    }
    Ok(())
}

fn aggregate_into<T: SimdSpanAccumulate + Default>(
    ctx: &WalkContext<'_>,
    values: &[T],
    nodata: Option<T>,
    track_quantiles: bool,
    maps: &mut [HashMap<u64, AreaAccumulator, CellIdBuildHasher>],
) -> Result<()> {
    validate_area_window(ctx, values.len(), maps.len())?;
    let engine = AreaEngine {
        areas: PixelAreas::new(ctx.gt, ctx.crs),
        nodata,
        scaling: ctx.scaling(1),
        track_quantiles,
        error: RefCell::new(None),
    };
    walk_area_window(ctx, values, nodata, &engine, maps);
    if let Some(error) = engine.error.into_inner() {
        return Err(error);
    }
    Ok(())
}

/// One completed cell. The accumulator retains both pixel count and area in m².
#[derive(Debug)]
pub struct GroundAreaRecord {
    pub resolution: u8,
    pub cell_id: u64,
    pub accumulator: AreaAccumulator,
}

/// Continuous center-assignment kernel created by [`scan_ground_area`].
pub struct GroundAreaKernel {
    min_count: Option<f64>,
    min_mean: Option<f64>,
    max_mean: Option<f64>,
    track_quantiles: bool,
    error: std::sync::Mutex<Option<DggsStreamError>>,
}

impl HorizonStreamKernel for GroundAreaKernel {
    type Accumulator = AreaAccumulator;
    type Record = GroundAreaRecord;

    fn new_parent_accumulator(&self) -> AreaAccumulator {
        AreaAccumulator::empty(self.track_quantiles)
    }

    fn passes_filter(&self, acc: &AreaAccumulator) -> bool {
        // Check before the filters, which would silently drop a non-finite mean.
        if !self.check_finite(acc) {
            return false;
        }
        self.min_count.is_none_or(|n| acc.pixel_count() >= n)
            && self.min_mean.is_none_or(|n| acc.area_stats().mean() >= n)
            && self.max_mean.is_none_or(|n| acc.area_stats().mean() <= n)
    }

    fn buffer_record(
        &self,
        resolution: u8,
        key: u64,
        acc: AreaAccumulator,
        output: &mut crate::aggregator::multi_horizon::lifecycle::OutputBuffer<GroundAreaRecord>,
    ) {
        // Compacted parents are merged after `passes_filter` saw their children.
        if !self.check_finite(&acc) {
            return;
        }
        let bytes = size_of::<GroundAreaRecord>()
            + crate::aggregator::multi_horizon::sharded_map::AccumulatorMerge::heap_bytes(&acc);
        output.push_sized(self.make_record(resolution, key, acc), bytes);
    }

    fn make_record(
        &self,
        resolution: u8,
        cell_id: u64,
        accumulator: AreaAccumulator,
    ) -> GroundAreaRecord {
        GroundAreaRecord {
            resolution,
            cell_id,
            accumulator,
        }
    }

    fn process_chunk(
        &self,
        ctx: &WalkContext<'_>,
        data: &mut tiff::decoder::DecodingResult,
        nodata: Option<f64>,
        maps: &mut [HashMap<u64, AreaAccumulator, CellIdBuildHasher>],
    ) -> bool {
        self.process_window(ctx, BorrowedSamples::from(&*data), nodata, maps)
    }

    fn process_window(
        &self,
        ctx: &WalkContext<'_>,
        data: BorrowedSamples<'_>,
        nodata: Option<f64>,
        maps: &mut [HashMap<u64, AreaAccumulator, CellIdBuildHasher>],
    ) -> bool {
        let result = crate::dispatch_samples!(data, nodata, |values, nd| aggregate_into(
            ctx,
            values,
            nd,
            self.track_quantiles,
            maps
        ));
        if let Err(err) = result {
            self.error.lock().unwrap().get_or_insert(err);
            return false;
        }
        maps.iter().any(|map| !map.is_empty())
    }

    fn finish_batch(&mut self) -> Result<()> {
        match self.error.get_mut().unwrap().take() {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

impl GroundAreaKernel {
    /// Record an error for a cell whose merged statistics overflowed. Each
    /// window checks its own contributions; merges across windows, spill runs
    /// and compaction are checked here, when the cell is emitted.
    fn check_finite(&self, acc: &AreaAccumulator) -> bool {
        if acc.is_finite() {
            return true;
        }
        self.error.lock().unwrap().get_or_insert_with(|| {
            DggsStreamError::InvalidParameter(
                "overflowing area-weighted statistics after merging cell contributions".into(),
            )
        });
        false
    }
}

/// Stream continuous statistics weighted by the ellipsoidal area of each valid
/// source pixel, in any supported CRS and orientation (see
/// [`PixelAreas`]). Supports center assignment on one band, optionally followed by an alpha
/// sample; pixels with zero alpha are NoData.
///
/// With a sub-pixel [`SamplingPattern`] each of the `n` points carries `1/n` of its
/// pixel's ellipsoidal area and of its pixel count, so every pattern keeps the exact
/// total area and denser ones split it between cells more finely. The share ignores how
/// the area density varies inside one pixel. Patterns must weigh their points equally,
/// so `gaussian` is refused. Quantiles are weighted by the same areas.
///
/// With [`MultiResolutionConfig::partition`] set, drain the stream with
/// `drain_partitioned_into`: interior cells arrive as filtered records and boundary
/// cells as unfiltered partial states. Merge every partition's partials with
/// [`GroundAreaKernel::partial_merger`] and finish it with
/// [`PartialMerger::finish`](super::partial::PartialMerger::finish).
pub fn scan_ground_area(
    reader: GeoTiffStreamReader,
    config: &MultiResolutionConfig,
) -> Result<MultiHorizonStreamer<GroundAreaKernel>> {
    let reader = if config.auto_overview {
        config.validate()?;
        let mut tile =
            crate::raster::mosaic::TileDescriptor::new(0, reader, config.custom_crs.as_deref())?;
        tile.select_overview(config)?;
        tile.reader
    } else {
        reader
    };
    let kernel = GroundAreaKernel::for_reader(&reader, config)?;
    MultiHorizonStreamer::new(reader, config, kernel)
}

impl GroundAreaKernel {
    pub(crate) fn for_reader(
        reader: &GeoTiffStreamReader,
        config: &MultiResolutionConfig,
    ) -> Result<Self> {
        config.validate()?;
        validate_ground_area_raster(reader, config)?;
        validate_area_sampling(&config.sampling)?;
        if !matches!(
            config.transfer,
            crate::transfer::TransferMode::AssignCenters | crate::transfer::TransferMode::Auto
        ) || config.histogram.is_some()
            || config.spectral_formula.is_some()
            || config.nodata_policy != crate::aggregator::output_policy::NodataPolicy::Omit
        {
            return Err(DggsStreamError::InvalidParameter("ground-area scans require center assignment and omitted NoData, with no spectral formula or histogram".into()));
        }
        Ok(Self::filters_from(config))
    }

    fn filters_from(config: &MultiResolutionConfig) -> Self {
        Self {
            min_count: config.min_count,
            min_mean: config.min_mean,
            max_mean: config.max_mean,
            track_quantiles: config.track_quantiles(),
            error: Default::default(),
        }
    }

    /// A merger turning every partition's boundary cells of a partitioned
    /// [`scan_ground_area`] into final records. `config` must carry the scan's
    /// filters: `min_count` (on pixel count) and the area-weighted mean bounds
    /// apply to merged states only. Feed it [`AreaAccumulator`] states, directly or
    /// encoded with [`encode_partial_state`](super::partial::encode_partial_state),
    /// and call [`PartialMerger::finish`](super::partial::PartialMerger::finish),
    /// which fails if a merged cell's statistics overflow `f64`.
    pub fn partial_merger(config: &MultiResolutionConfig) -> PartialMerger<Self> {
        PartialMerger::new(Self::filters_from(config))
    }
}

/// Refuse rasters whose pixels cannot be weighed by ground area: no CRS, several bands, or
/// a geotransform that maps pixels to nothing.
pub(crate) fn validate_ground_area_raster(
    reader: &GeoTiffStreamReader,
    config: &MultiResolutionConfig,
) -> Result<()> {
    let metadata = &reader.metadata;
    if !single_band_layout(metadata.samples_per_pixel, metadata.alpha_sample) || config.band != 1 {
        return Err(DggsStreamError::InvalidParameter(
            "ground-area scans require a single-band raster, optionally with an alpha sample"
                .into(),
        ));
    }
    if config.custom_crs.is_none() && metadata.epsg.is_none() && metadata.proj_string.is_none() {
        return Err(DggsStreamError::CrsNotDetected(
            "ground-area scans need the raster's CRS, which its metadata does not name; pass \
             one, e.g. crs := 'EPSG:4326'"
                .into(),
        ));
    }
    if !metadata.geotransform.is_valid() {
        return Err(DggsStreamError::InvalidParameter(
            "ground-area scans require a finite, invertible geotransform".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::transformer::CrsTransformer;
    use crate::raster::{GeoTransform, RasterChunk};
    use h3o::Resolution;

    #[test]
    fn area_window_conserves_weighted_values_and_pixel_counts() {
        let chunk = RasterChunk {
            col_offset: 10,
            row_offset: 20,
            width: 1,
            height: 2,
        };
        let gt = GeoTransform::from_gdal_array([0.0, 1.0, 0.0, 81.0, 0.0, -1.0]);
        let resolutions = [
            Resolution::try_from(2).unwrap(),
            Resolution::try_from(5).unwrap(),
        ];
        let crs = CrsTransformer::Wgs84Identity;
        let areas = [
            wgs84_pixel_area(&gt, 10, 20).unwrap(),
            wgs84_pixel_area(&gt, 10, 21).unwrap(),
        ];
        for sampling in [
            SamplingPattern::center(),
            SamplingPattern::rgss(),
            SamplingPattern::nine_point(),
        ] {
            let ctx = WalkContext {
                chunk: &chunk,
                resolutions: &resolutions,
                crs: &crs,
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
                grid: crate::grid::GridKind::H3,
                resolution_u8s: &[],
            };
            let maps = aggregate_wgs84_area_window(&ctx, &[10.0_f64, 30.0], None, 4326).unwrap();
            for map in &maps {
                let count: f64 = map.values().map(AreaAccumulator::pixel_count).sum();
                let area: f64 = map.values().map(|a| a.area_stats().count).sum();
                let sum: f64 = map.values().map(|a| a.area_stats().sum).sum();
                assert!((count - 2.0).abs() < 1e-12);
                assert!((area - (areas[0] + areas[1])).abs() < (areas[0] + areas[1]) * 1e-12);
                assert!((sum - (10.0 * areas[0] + 30.0 * areas[1])).abs() < sum.abs() * 1e-12);
            }
            let nodata =
                aggregate_wgs84_area_window(&ctx, &[10.0_f64, -9999.0], Some(-9999.0), 4326)
                    .unwrap();
            for map in &nodata {
                assert!(
                    (map.values().map(AreaAccumulator::pixel_count).sum::<f64>() - 1.0).abs()
                        < 1e-12
                );
                assert!(
                    (map.values().map(|a| a.area_stats().count).sum::<f64>() - areas[0]).abs()
                        < areas[0] * 1e-12
                );
            }
        }
    }

    #[test]
    fn rejects_unsupported_crs_geometry_and_nonuniform_sampling() {
        let chunk = RasterChunk {
            col_offset: 0,
            row_offset: 0,
            width: 1,
            height: 1,
        };
        let resolutions = [Resolution::try_from(5).unwrap()];
        let crs = CrsTransformer::Wgs84Identity;
        let gt = GeoTransform::from_gdal_array([0.0, 1.0, 0.0, 1.0, 0.0, -1.0]);
        let sampling = SamplingPattern::center();
        let ctx = WalkContext {
            chunk: &chunk,
            resolutions: &resolutions,
            crs: &crs,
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
            grid: crate::grid::GridKind::H3,
            resolution_u8s: &[],
        };
        assert!(aggregate_wgs84_area_window(&ctx, &[1.0_f64], None, 4269).is_err());
        assert!(aggregate_wgs84_area_window::<f64>(&ctx, &[], None, 4326).is_err());
        assert!(aggregate_wgs84_area_window(&ctx, &[f64::MAX], None, 4326).is_err());
        let rotated = GeoTransform { b: 0.1, ..gt };
        assert!(aggregate_wgs84_area_window(
            &WalkContext {
                gt: &rotated,
                ..ctx
            },
            &[1.0_f64],
            None,
            4326
        )
        .is_err());
        let gaussian = SamplingPattern::gaussian_five_point();
        assert!(aggregate_wgs84_area_window(
            &WalkContext {
                sampling: &gaussian,
                ..ctx
            },
            &[1.0_f64],
            None,
            4326
        )
        .is_err());
    }
}
