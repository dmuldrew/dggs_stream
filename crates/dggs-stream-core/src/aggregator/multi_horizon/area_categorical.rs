//! Categorical, ground-area-weighted window aggregation.
//!
//! See [`scan_ground_area_categorical`] for the streaming entry point.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;

use crate::aggregator::area_categorical::CategoricalAreaAccumulator;
use crate::aggregator::categorical::{CategoricalUniformity, OVERFLOW_BYTES_PER_CLASS};
use crate::aggregator::cell_hash::CellIdBuildHasher;
use crate::aggregator::nodata::PixelValidity;
use crate::aggregator::remap::CategoryRemapper;
use crate::error::{DggsStreamError, Result};
use crate::raster::geotiff::GeoTiffStreamReader;
use crate::raster::ground_area::wgs84_pixel_area;

use super::area_continuous::{validate_area_window, validate_ground_area_raster};
use super::borrowed::BorrowedSamples;
use super::partial::PartialMerger;
use super::walker::{is_slice_all_native_nodata, walk_direct, ScanlineEngine, WalkContext};
use super::{HorizonStreamKernel, MultiHorizonStreamer, MultiResolutionConfig};

struct CategoricalAreaEngine<'a, T> {
    ctx: &'a WalkContext<'a>,
    nodata: Option<T>,
    remapper: Option<&'a CategoryRemapper>,
    error: RefCell<Option<DggsStreamError>>,
}

impl<T: CategoricalUniformity> ScanlineEngine<T, CategoricalAreaAccumulator>
    for CategoricalAreaEngine<'_, T>
{
    type Sample = i64;

    fn combine_sample_weights(&self) -> bool {
        true
    }
    fn needs_pixel_coordinates(&self) -> bool {
        true
    }
    fn new_acc(&self) -> CategoricalAreaAccumulator {
        CategoricalAreaAccumulator::default()
    }
    fn clear_acc(&self, acc: &mut CategoricalAreaAccumulator) {
        *acc = CategoricalAreaAccumulator::default();
    }
    fn has_samples(&self, acc: &CategoricalAreaAccumulator) -> bool {
        acc.pixel_count() > 0.0
    }
    fn merge_acc(&self, dest: &mut CategoricalAreaAccumulator, src: &CategoricalAreaAccumulator) {
        dest.merge(src);
    }
    fn accumulate_span(&self, _: &mut CategoricalAreaAccumulator, _: &[T]) {
        unreachable!("area aggregation requires pixel coordinates")
    }
    fn accumulate_span_multi(&self, _: &mut [CategoricalAreaAccumulator], _: &[T]) {
        unreachable!("area aggregation requires pixel coordinates")
    }
    /// The pixel's class, as the categorical kernel resolves it: NoData is matched on
    /// the stored value, then the optional remap applies.
    fn get_sample(&self, pixel: T) -> Option<i64> {
        if !PixelValidity::new(self.nodata).is_valid(pixel) {
            return None;
        }
        let class = pixel.to_category_exact()?;
        match self.remapper {
            Some(remapper) => remapper.remap(class),
            None => Some(class),
        }
    }
    fn update_sample(&self, _: &mut CategoricalAreaAccumulator, _: i64, _: f64) {
        unreachable!("area aggregation requires pixel coordinates")
    }
    fn update_sample_at(
        &self,
        acc: &mut CategoricalAreaAccumulator,
        class: i64,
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
        let result = wgs84_pixel_area(self.ctx.gt, col, row)
            .and_then(|area| acc.update_pixel(class, fraction, area));
        if let Err(error) = result {
            *self.error.borrow_mut() = Some(error);
        }
    }
}

fn aggregate_into<T: CategoricalUniformity>(
    ctx: &WalkContext<'_>,
    values: &[T],
    nodata: Option<T>,
    remapper: Option<&CategoryRemapper>,
    maps: &mut [HashMap<u64, CategoricalAreaAccumulator, CellIdBuildHasher>],
) -> Result<()> {
    validate_area_window(ctx, values.len(), 4326, maps.len())?;
    let engine = CategoricalAreaEngine {
        ctx,
        nodata,
        remapper,
        error: RefCell::new(None),
    };
    walk_direct(
        ctx,
        values,
        |s| is_slice_all_native_nodata(s, nodata),
        &engine,
        maps,
    );
    match engine.error.into_inner() {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// One completed cell. The accumulator retains pixel count and area per class in m².
#[derive(Debug)]
pub struct GroundAreaCategoricalRecord {
    pub resolution: u8,
    pub cell_id: u64,
    pub accumulator: CategoricalAreaAccumulator,
}

/// Categorical center-assignment kernel created by [`scan_ground_area_categorical`].
pub struct GroundAreaCategoricalKernel {
    min_count: Option<f64>,
    min_majority_fraction: Option<f64>,
    remapper: Option<Arc<CategoryRemapper>>,
    error: std::sync::Mutex<Option<DggsStreamError>>,
}

impl HorizonStreamKernel for GroundAreaCategoricalKernel {
    type Accumulator = CategoricalAreaAccumulator;
    type Record = GroundAreaCategoricalRecord;

    fn new_parent_accumulator(&self) -> CategoricalAreaAccumulator {
        CategoricalAreaAccumulator::default()
    }

    /// As the categorical kernel's bound, plus the pixel count.
    fn worker_bytes_per_sample(&self) -> usize {
        super::controller::inline_worker_bytes_per_sample::<CategoricalAreaAccumulator>()
            + OVERFLOW_BYTES_PER_CLASS
    }

    fn passes_filter(&self, acc: &CategoricalAreaAccumulator) -> bool {
        if !self.check_finite(acc) {
            return false;
        }
        self.min_count.is_none_or(|n| acc.pixel_count() >= n)
            && self
                .min_majority_fraction
                .is_none_or(|f| acc.majority().2 >= f)
    }

    fn buffer_record(
        &self,
        resolution: u8,
        key: u64,
        acc: CategoricalAreaAccumulator,
        output: &mut crate::aggregator::multi_horizon::lifecycle::OutputBuffer<
            GroundAreaCategoricalRecord,
        >,
    ) {
        // Compacted parents are merged after `passes_filter` saw their children.
        if !self.check_finite(&acc) {
            return;
        }
        let bytes = size_of::<GroundAreaCategoricalRecord>()
            + crate::aggregator::multi_horizon::sharded_map::AccumulatorMerge::heap_bytes(&acc);
        output.push_sized(self.make_record(resolution, key, acc), bytes);
    }

    fn make_record(
        &self,
        resolution: u8,
        cell_id: u64,
        accumulator: CategoricalAreaAccumulator,
    ) -> GroundAreaCategoricalRecord {
        GroundAreaCategoricalRecord {
            resolution,
            cell_id,
            accumulator,
        }
    }

    fn sample_count(acc: &CategoricalAreaAccumulator) -> f64 {
        acc.pixel_count()
    }

    fn process_chunk(
        &self,
        ctx: &WalkContext<'_>,
        data: &mut tiff::decoder::DecodingResult,
        nodata: Option<f64>,
        maps: &mut [HashMap<u64, CategoricalAreaAccumulator, CellIdBuildHasher>],
    ) -> bool {
        self.process_window(ctx, BorrowedSamples::from(&*data), nodata, maps)
    }

    fn process_window(
        &self,
        ctx: &WalkContext<'_>,
        data: BorrowedSamples<'_>,
        nodata: Option<f64>,
        maps: &mut [HashMap<u64, CategoricalAreaAccumulator, CellIdBuildHasher>],
    ) -> bool {
        let remapper = self.remapper.as_deref();
        let result = crate::dispatch_samples!(data, nodata, |values, nd| aggregate_into(
            ctx, values, nd, remapper, maps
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

impl GroundAreaCategoricalKernel {
    /// Record an error for a cell whose merged class areas overflowed (see
    /// `GroundAreaKernel::check_finite`).
    fn check_finite(&self, acc: &CategoricalAreaAccumulator) -> bool {
        if acc.is_finite() {
            return true;
        }
        self.error.lock().unwrap().get_or_insert_with(|| {
            DggsStreamError::InvalidParameter(
                "overflowing area-weighted class areas after merging cell contributions".into(),
            )
        });
        false
    }

    pub(crate) fn for_reader(
        reader: &GeoTiffStreamReader,
        config: &MultiResolutionConfig,
    ) -> Result<Self> {
        config.validate()?;
        validate_ground_area_raster(reader, config)?;
        if !matches!(config.sampling.points.as_slice(), [p] if p.dx == 0.5 && p.dy == 0.5 && p.weight == 1.0)
            || !matches!(
                config.transfer,
                crate::transfer::TransferMode::AssignCenters | crate::transfer::TransferMode::Auto
            )
            || config.track_quantiles()
            || config.histogram.is_some()
            || config.spectral_formula.is_some()
            || config.min_mean.is_some()
            || config.max_mean.is_some()
            || config.nodata_policy != crate::aggregator::output_policy::NodataPolicy::Omit
        {
            return Err(DggsStreamError::InvalidParameter("categorical ground-area scans require center assignment and omitted NoData, with no spectral formula, quantiles, histogram or mean bounds".into()));
        }
        Ok(Self::filters_from(config))
    }

    fn filters_from(config: &MultiResolutionConfig) -> Self {
        Self {
            min_count: config.min_count,
            min_majority_fraction: config.min_majority_fraction,
            remapper: config.remapper.clone(),
            error: Default::default(),
        }
    }

    /// A merger turning every partition's boundary cells of a partitioned
    /// [`scan_ground_area_categorical`] into final records. `config` must carry the
    /// scan's filters: `min_count` (on pixel count) and `min_majority_fraction` (on the
    /// majority class's share of retained area) apply to merged states only.
    pub fn partial_merger(config: &MultiResolutionConfig) -> PartialMerger<Self> {
        PartialMerger::new(Self::filters_from(config))
    }
}

/// Stream categorical statistics weighted by the ellipsoidal area of each valid source
/// pixel: per cell, the pixel count and the retained area of each class in m², so class
/// fractions are shares of retained ground area rather than of pixels. Supports center
/// assignment on one north-up EPSG:4326 band, with an optional class remap.
///
/// Partitions work as in [`scan_ground_area`](super::area_continuous::scan_ground_area);
/// merge boundary cells with [`GroundAreaCategoricalKernel::partial_merger`].
pub fn scan_ground_area_categorical(
    reader: GeoTiffStreamReader,
    config: &MultiResolutionConfig,
) -> Result<MultiHorizonStreamer<GroundAreaCategoricalKernel>> {
    let reader = if config.auto_overview {
        config.validate()?;
        let mut tile =
            crate::raster::mosaic::TileDescriptor::new(0, reader, config.custom_crs.as_deref())?;
        tile.select_overview(config)?;
        tile.reader
    } else {
        reader
    };
    let kernel = GroundAreaCategoricalKernel::for_reader(&reader, config)?;
    MultiHorizonStreamer::new(reader, config, kernel)
}
