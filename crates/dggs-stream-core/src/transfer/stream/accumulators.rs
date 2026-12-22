//! Accumulator abstraction and implementations used by transfer streams.

use super::cell_clip::DirectSpanDriver;
use crate::aggregator::accumulator::ContinuousAccumulator;
use crate::aggregator::categorical::category_via_f64;
use crate::aggregator::categorical::{CategoricalAccumulator, CategoricalUniformity};
use crate::aggregator::multi_horizon::borrowed::BorrowedSamples;
use crate::aggregator::multi_horizon::compaction::GroupValues;
use crate::aggregator::multi_horizon::sharded_map::AccumulatorMerge;
use crate::aggregator::multi_horizon::MultiResolutionConfig;
use crate::aggregator::remap::CategoryRemapper;
use crate::aggregator::simd::SimdSpanAccumulate;
use crate::error::Result;
use crate::raster::metadata::BandScaling;
use crate::raster::mosaic::MosaicReader;
use crate::transfer::window::RowWindow;
use std::ops::Range;

/// An accumulator the transfer modes can fill: the continuous statistics or the class
/// histogram.
pub trait TransferAccumulator: Send + 'static {
    /// A fresh accumulator; `track_quantiles` asks for a quantile sketch where supported.
    fn empty(track_quantiles: bool) -> Self;
    /// Add `value` with `weight`.
    fn add(&mut self, value: f64, weight: f64);
    /// Accumulate a contiguous slice of unit-weight pixel values (`weight == 1.0`).
    /// Returns the number of finite (valid) observations in `slice`.
    ///
    /// Precondition: `slice` holds raw band samples that need no value mapping, so
    /// callers must only use this when there are no histogram bins and, for
    /// categorical accumulators, no category remapper (NaN marks NoData).
    ///
    /// Continuous implementations combine the slice with a two-pass reduction and a
    /// parallel merge rather than per-sample Welford updates, so the variance can
    /// differ from per-pixel accumulation in the last bits.
    fn add_band_unit_slice(&mut self, slot: usize, slice: &[f64]) -> usize {
        let mut valid = 0;
        for &value in slice {
            if value.is_finite() {
                self.add_band(slot, value, 1.0);
                valid += 1;
            }
        }
        valid
    }
    /// Accumulate a contiguous native-typed slice of unit-weight pixel values (`weight == 1.0`).
    /// Returns the number of valid observations accumulated.
    fn add_band_native_unit_slice(
        &mut self,
        slot: usize,
        samples: BorrowedSamples<'_>,
        nodata: Option<f64>,
        scaling: BandScaling,
    ) -> usize {
        // Route through `add_band_unit_slice` so accumulators overriding it behave
        // the same on native and dense windows.
        let values: Vec<f64> = crate::dispatch_samples!(samples, nodata, |slice, nd| {
            slice
                .iter()
                .filter(|&&raw| SimdSpanAccumulate::is_valid(raw, nd))
                .map(|&raw| scaling.apply(SimdSpanAccumulate::to_f64_val(raw)))
                .filter(|v| v.is_finite())
                .collect()
        });
        self.add_band_unit_slice(slot, &values)
    }
    /// Record geometric overlap, including missing pixels, for partition merging.
    fn cover(&mut self, _area: f64) {}
    /// Initialize the selected bands of an overlay cell.
    fn empty_bands(track_quantiles: bool, bands: usize) -> Self
    where
        Self: Sized,
    {
        debug_assert_eq!(bands, 1);
        Self::empty(track_quantiles)
    }
    /// Add a contribution to one selected band.
    fn add_band(&mut self, slot: usize, value: f64, weight: f64) {
        debug_assert_eq!(slot, 0);
        self.add(value, weight);
    }
    /// Discard bands below the required area. Keep the cell if any band qualifies.
    fn retain_covered(&mut self, valid: &[f64], required: f64) -> bool {
        valid[0] >= required
    }
    /// Whether anything was added.
    fn has_samples(&self) -> bool;
    /// Whether the cell passes the configured output filters.
    fn passes(&self, filters: &Filters) -> bool;
    /// Whether values are class codes (only whole pixels' values make sense).
    const CATEGORICAL: bool;
    /// Whether [`Self::merge_from`] losslessly combines two accumulators for the same cell.
    const SUPPORTS_MERGE: bool = false;
    /// Whether geometric overlap over NoData pixels must still be recorded (e.g. partial coverage).
    const NEEDS_COVER: bool = false;
    /// Whether merging the states of a cell's children gives the parent's exact state.
    /// Nested-grid overlay then clips only the finest resolution and rolls cells up.
    /// A pixel split across several children must count once, so this holds only when
    /// no statistic depends on squared per-pixel weights (e.g. not for variance).
    /// Requires [`Self::SUPPORTS_MERGE`].
    const NESTED_ROLLUP: bool = false;
    /// Combine another accumulator built for the same cell into `self`.
    fn merge_from(&mut self, _other: &Self) {
        debug_assert!(Self::SUPPORTS_MERGE);
    }
    /// Heap bytes owned by the accumulator, for the compaction budget.
    fn heap_bytes(&self) -> usize {
        0
    }
    /// Add this cell to the values of its sibling group, for `compact = 'identical'`.
    /// The default makes the group mixed, so it never compacts.
    fn add_to_group_values(&self, group: &mut GroupValues) {
        *group = GroupValues::Mixed;
    }

    /// Ground-area overlay: spans also carry their ellipsoidal area, and cells are
    /// weighed in m². Only the crate's area accumulators set this.
    #[doc(hidden)]
    const GROUND_AREA: bool = false;
    /// Refuse a raster or options ground-area overlay cannot honor.
    #[doc(hidden)]
    fn validate_ground_area(_mosaic: &MosaicReader, _config: &MultiResolutionConfig) -> Result<()> {
        Ok(())
    }
    /// Add one pixel's overlap with a cell: its stored value (before any remap), the
    /// retained planar fraction and the overlap area in m².
    #[doc(hidden)]
    fn add_ground_overlap(
        &mut self,
        _value: f64,
        _fraction: f64,
        _m2: f64,
        _remapper: Option<&CategoryRemapper>,
    ) -> Result<()> {
        unreachable!("only ground-area accumulators take spans with their area")
    }
    /// Add `cols` of window row `row_off`, whole pixels of `m2` each. Returns `false`,
    /// adding nothing, for kinds without a run fast path.
    #[doc(hidden)]
    fn add_ground_unit_span(
        &mut self,
        _window: &RowWindow,
        _row_off: usize,
        _cols: Range<usize>,
        _m2: f64,
    ) -> Result<bool> {
        Ok(false)
    }
    /// Fail once the statistics are no longer finite.
    #[doc(hidden)]
    fn check_finite(&self) -> Result<()> {
        Ok(())
    }

    /// Whether this accumulator implements [`Self::accumulate_typed_single_chunk`].
    #[doc(hidden)]
    const SUPPORTS_TYPED_FAST_PATH: bool = false;

    /// Fast typed accumulation for one cell whose clipped pixel bounds lie inside a single
    /// identity-scaled native chunk (single band, no coverage/bbox/quantile/remapper).
    ///
    /// Returns `Some((completed, touched))` when handled directly, or `None` to fall back
    /// to the general span-by-span accumulator path.
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    fn accumulate_typed_single_chunk<T: SimdSpanAccumulate + CategoricalUniformity>(
        &mut self,
        slice: &[T],
        nd: Option<T>,
        row_stride: usize,
        chunk_row_offset: i64,
        chunk_col_offset: i64,
        cols: Range<i64>,
        weighted: bool,
        driver: DirectSpanDriver<'_>,
    ) -> Option<(bool, bool)> {
        let target = self.typed_continuous()?;
        let mut covered = 0.0;
        let input = ContinuousInput {
            covered: &mut covered,
            slice,
            nd,
            row_stride,
            chunk_row_offset,
            chunk_col_offset,
            cols,
            weighted,
        };
        let (acc, completed, touched) = if matches!(
            driver.0,
            super::cell_clip::SpanDriver::Replay {
                skip_variance: true,
                ..
            }
        ) {
            input.accumulate::<false>(driver)?
        } else {
            input.accumulate::<true>(driver)?
        };
        *target = acc;
        if Self::NEEDS_COVER {
            self.cover(covered);
        }
        Some((completed, touched))
    }

    /// Destination for a single native continuous band, if supported.
    #[doc(hidden)]
    fn typed_continuous(&mut self) -> Option<&mut ContinuousAccumulator> {
        None
    }
}

/// The cell filters of a scan (`min_count`, `min_mean`, `max_mean`,
/// `min_majority_fraction`).
#[derive(Debug, Clone, Copy, Default)]
pub struct Filters {
    pub min_count: Option<f64>,
    pub min_mean: Option<f64>,
    pub max_mean: Option<f64>,
    pub min_majority_fraction: Option<f64>,
}

/// Borrow the whole block once. All cache rows use offsets into the same
/// window, independent of which time step(s) currently occupy its planes.
pub(super) enum FlatInput<'a> {
    F32(&'a [f32], Option<f32>),
    F64(&'a [f64], Option<f64>),
    Bands(&'a [f64], usize),
}

impl<'a> FlatInput<'a> {
    pub(super) fn new(window: &'a RowWindow, bands: usize) -> Option<Self> {
        use crate::aggregator::nodata::NodataCast;
        let rows = window.rows();
        let width = window.width();
        if bands > 1 {
            return Some(Self::Bands(
                window.dense_planes()?,
                rows.len() * width as usize,
            ));
        }
        if let Some((bounds, stride, samples, nd)) =
            window.single_native_chunk_for(0, width, rows.start, rows.end)
        {
            if stride == width as usize {
                let start = (rows.start - bounds.row_offset) as usize * stride;
                return match samples {
                    BorrowedSamples::F32(v) => {
                        Some(Self::F32(&v[start..], f32::from_nodata_f64(nd)))
                    }
                    BorrowedSamples::F64(v) => {
                        Some(Self::F64(&v[start..], f64::from_nodata_f64(nd)))
                    }
                    _ => None,
                };
            }
        }
        window.dense_planes().map(|v| Self::F64(v, None))
    }

    pub(super) fn apply<A: TransferAccumulator>(
        &self,
        runs: &[super::OverlapRun],
        bands: usize,
        skip_variance: bool,
    ) -> Option<A> {
        let mut acc = A::empty_bands(false, bands);
        match self {
            Self::F32(v, nd) => flat_native(&mut acc, runs, v, *nd, skip_variance)?,
            Self::F64(v, nd) => flat_native(&mut acc, runs, v, *nd, skip_variance)?,
            Self::Bands(values, plane_len) => {
                debug_assert!(!A::NEEDS_COVER);
                // Space-major Zarr places each time step in a separate plane.
                // Preserve each band's sample order, including SIMD unit runs.
                for run in runs {
                    let start = run.pixel as usize;
                    let len = run.len as usize;
                    for (slot, plane) in values.chunks_exact(*plane_len).enumerate() {
                        let slice = &plane[start..start + len];
                        if run.area == 1.0 && len >= super::MIN_SIMD_RUN {
                            acc.add_band_unit_slice(slot, slice);
                        } else {
                            for &v in slice {
                                if v.is_finite() {
                                    acc.add_band(slot, v, run.area);
                                }
                            }
                        }
                    }
                }
            }
        }
        Some(acc)
    }
}

fn flat_native<A: TransferAccumulator, T: SimdSpanAccumulate>(
    acc: &mut A,
    runs: &[super::OverlapRun],
    values: &[T],
    nd: Option<T>,
    skip_variance: bool,
) -> Option<()> {
    let mut covered = 0.0;
    let target = acc.typed_continuous()?;
    *target = if skip_variance {
        flat_moments::<false, _>(runs, values, nd, &mut covered)?
    } else {
        flat_moments::<true, _>(runs, values, nd, &mut covered)?
    };
    if A::NEEDS_COVER {
        acc.cover(covered);
    }
    Some(())
}

#[inline(always)]
fn flat_moments<const VARIANCE: bool, T: SimdSpanAccumulate>(
    runs: &[super::OverlapRun],
    values: &[T],
    nd: Option<T>,
    covered: &mut f64,
) -> Option<ContinuousAccumulator> {
    let mut cell = ShiftedContinuousCell::default();
    for run in runs {
        let start = run.pixel as usize;
        *covered += f64::from(run.len) * run.area;
        cell.add_run::<VARIANCE, _>(values, start, run.len as usize, nd, run.area);
    }
    cell.finish::<VARIANCE>()
}

struct ContinuousInput<'a, T> {
    covered: &'a mut f64,
    slice: &'a [T],
    nd: Option<T>,
    row_stride: usize,
    chunk_row_offset: i64,
    chunk_col_offset: i64,
    cols: Range<i64>,
    weighted: bool,
}

impl<T: SimdSpanAccumulate> ContinuousInput<'_, T> {
    #[inline(always)]
    fn accumulate<const VARIANCE: bool>(
        self,
        driver: DirectSpanDriver<'_>,
    ) -> Option<(ContinuousAccumulator, bool, bool)> {
        let Self {
            covered,
            slice,
            nd,
            row_stride,
            chunk_row_offset,
            chunk_col_offset,
            cols,
            weighted,
        } = self;
        let mut cell = ShiftedContinuousCell::default();
        let mut touched = false;
        let completed = driver.drive(|r, c0, c1, area| {
            let cc0 = c0.max(cols.start);
            let cc1 = c1.min(cols.end);
            if cc0 >= cc1 {
                return true;
            }
            touched = true;
            *covered += (cc1 - cc0) as f64 * area;
            let row_base = (r - chunk_row_offset) as usize * row_stride;
            let local_c0 = (cc0 - chunk_col_offset) as usize;
            let weight = if weighted { area } else { 1.0 };
            cell.add_run::<VARIANCE, _>(
                slice,
                row_base + local_c0,
                (cc1 - cc0) as usize,
                nd,
                weight,
            );
            true
        });
        if !completed {
            return Some((ContinuousAccumulator::default(), false, touched));
        }
        Some((cell.finish::<VARIANCE>()?, true, touched))
    }
}

impl TransferAccumulator for ContinuousAccumulator {
    const CATEGORICAL: bool = false;
    const SUPPORTS_MERGE: bool = true;
    const SUPPORTS_TYPED_FAST_PATH: bool = true;
    fn merge_from(&mut self, other: &Self) {
        self.merge(other);
    }
    fn heap_bytes(&self) -> usize {
        AccumulatorMerge::heap_bytes(self)
    }
    fn add_to_group_values(&self, group: &mut GroupValues) {
        AccumulatorMerge::add_to_group_values(self, group);
    }

    fn typed_continuous(&mut self) -> Option<&mut ContinuousAccumulator> {
        Some(self)
    }

    fn empty(track_quantiles: bool) -> Self {
        if track_quantiles {
            Self::with_quantiles()
        } else {
            Self::default()
        }
    }

    fn add(&mut self, value: f64, weight: f64) {
        if weight == 1.0 {
            self.update(value);
        } else {
            self.update_weighted(value, weight);
        }
    }

    fn add_band_unit_slice(&mut self, slot: usize, slice: &[f64]) -> usize {
        debug_assert_eq!(slot, 0);
        // `merge` never touches `self.quantiles` for a sketch-less span, so the
        // sketch is fed here and the moments come from one vectorized reduction.
        if let Some(sketch) = self.quantiles.as_mut() {
            for &value in slice {
                if value.is_finite() {
                    sketch.update(value, 1.0);
                }
            }
        }
        let span = <f64 as SimdSpanAccumulate>::accumulate_span(slice, None);
        let valid = span.count as usize;
        if valid > 0 {
            self.merge(&span);
        }
        valid
    }

    fn add_band_native_unit_slice(
        &mut self,
        slot: usize,
        samples: BorrowedSamples<'_>,
        nodata: Option<f64>,
        scaling: BandScaling,
    ) -> usize {
        debug_assert_eq!(slot, 0);
        crate::dispatch_samples!(samples, nodata, |slice, nd| {
            if self.quantiles.is_some() {
                let mut valid = 0;
                for &raw in slice {
                    if SimdSpanAccumulate::is_valid(raw, nd) {
                        let val = scaling.apply(SimdSpanAccumulate::to_f64_val(raw));
                        if val.is_finite() {
                            self.update(val);
                            valid += 1;
                        }
                    }
                }
                return valid;
            }
            let mut span = <_ as SimdSpanAccumulate>::accumulate_span(slice, nd);
            if span.count == 0.0 {
                return 0;
            }
            if scaling.is_identity() {
                self.merge(&span);
                return span.count as usize;
            }
            // Calibrating the reduced span equals calibrating each sample unless the
            // offset cancels most of the raw magnitude: the raw sums then cannot hold
            // the small differences that calibrating first would keep. Losing at most
            // three bits of the mean is accepted; anything more takes the per-sample path.
            let raw_mean = scaling.scale * (span.sum / span.count);
            let cancels = (raw_mean + scaling.offset).abs() * 8.0 < raw_mean.abs();
            if !cancels
                && scaling.scale.is_finite()
                && scaling.offset.is_finite()
                && (scaling.scale * scaling.scale).is_finite()
                && scaling.apply(span.min).is_finite()
                && scaling.apply(span.max).is_finite()
            {
                span.apply_affine(scaling.scale, scaling.offset);
                if span.sum.is_finite() && span.m2.is_finite() {
                    self.merge(&span);
                    return span.count as usize;
                }
            }
            let mut valid = 0;
            for &raw in slice {
                if SimdSpanAccumulate::is_valid(raw, nd) {
                    let val = scaling.apply(SimdSpanAccumulate::to_f64_val(raw));
                    if val.is_finite() {
                        self.update(val);
                        valid += 1;
                    }
                }
            }
            valid
        })
    }

    fn has_samples(&self) -> bool {
        self.count > 0.0
    }

    fn passes(&self, filters: &Filters) -> bool {
        if self.count <= 0.0 {
            return true;
        }
        let mean = self.mean();
        filters.min_count.is_none_or(|c| self.count >= c)
            && filters.min_mean.is_none_or(|m| mean >= m)
            && filters.max_mean.is_none_or(|m| mean <= m)
    }
}

impl TransferAccumulator for Vec<ContinuousAccumulator> {
    const CATEGORICAL: bool = false;
    const SUPPORTS_MERGE: bool = true;
    fn merge_from(&mut self, other: &Self) {
        for (a, b) in self.iter_mut().zip(other) {
            a.merge(b);
        }
    }
    fn heap_bytes(&self) -> usize {
        self.capacity() * size_of::<ContinuousAccumulator>()
            + self.iter().map(AccumulatorMerge::heap_bytes).sum::<usize>()
    }
    fn add_to_group_values(&self, group: &mut GroupValues) {
        if self.is_empty() {
            *group = GroupValues::Mixed;
        }
        for (band, stats) in self.iter().enumerate() {
            group.add_range(band, self.len(), stats.value_range());
        }
    }
    fn empty(track_quantiles: bool) -> Self {
        Self::empty_bands(track_quantiles, 1)
    }
    fn empty_bands(track_quantiles: bool, bands: usize) -> Self {
        (0..bands)
            .map(|_| ContinuousAccumulator::empty(track_quantiles))
            .collect()
    }
    fn add(&mut self, value: f64, weight: f64) {
        self[0].add(value, weight);
    }
    fn add_band(&mut self, slot: usize, value: f64, weight: f64) {
        self[slot].add(value, weight);
    }
    fn add_band_unit_slice(&mut self, slot: usize, slice: &[f64]) -> usize {
        self[slot].add_band_unit_slice(0, slice)
    }
    fn add_band_native_unit_slice(
        &mut self,
        slot: usize,
        samples: BorrowedSamples<'_>,
        nodata: Option<f64>,
        scaling: BandScaling,
    ) -> usize {
        self[slot].add_band_native_unit_slice(0, samples, nodata, scaling)
    }
    fn has_samples(&self) -> bool {
        self.iter().any(TransferAccumulator::has_samples)
    }
    fn passes(&self, _: &Filters) -> bool {
        true
    } // Single-band row filters are rejected at bind time.
    fn retain_covered(&mut self, valid: &[f64], required: f64) -> bool {
        let mut keep = false;
        for (stats, &area) in self.iter_mut().zip(valid) {
            if area >= required {
                keep = true;
            } else {
                stats.clear();
            }
        }
        keep
    }
}

impl TransferAccumulator for CategoricalAccumulator {
    const CATEGORICAL: bool = true;
    const SUPPORTS_MERGE: bool = true;
    // Class weights are plain sums of overlap areas, so children add up exactly.
    const NESTED_ROLLUP: bool = true;
    const SUPPORTS_TYPED_FAST_PATH: bool = true;
    fn merge_from(&mut self, other: &Self) {
        self.merge(other);
    }
    fn heap_bytes(&self) -> usize {
        AccumulatorMerge::heap_bytes(self)
    }
    fn add_to_group_values(&self, group: &mut GroupValues) {
        AccumulatorMerge::add_to_group_values(self, group);
    }

    #[allow(clippy::too_many_arguments)]
    fn accumulate_typed_single_chunk<T: SimdSpanAccumulate + CategoricalUniformity>(
        &mut self,
        slice: &[T],
        nd: Option<T>,
        row_stride: usize,
        chunk_row_offset: i64,
        chunk_col_offset: i64,
        cols: Range<i64>,
        weighted: bool,
        driver: DirectSpanDriver<'_>,
    ) -> Option<(bool, bool)> {
        let mut touched = false;
        let completed = driver.drive(|r, c0, c1, area| {
            let cc0 = c0.max(cols.start);
            let cc1 = c1.min(cols.end);
            if cc0 >= cc1 {
                return true;
            }
            touched = true;
            let row_base = (r - chunk_row_offset) as usize * row_stride;
            let local_c0 = (cc0 - chunk_col_offset) as usize;
            let weight = if weighted { area } else { 1.0 };
            if cc0 + 1 == cc1 {
                let raw = slice[row_base + local_c0];
                if raw.is_valid(nd) {
                    if let Some(cat) = raw.to_category() {
                        self.update_weighted(cat, weight);
                    }
                }
            } else {
                let local_c1 = (cc1 - chunk_col_offset) as usize;
                let span = &slice[row_base + local_c0..row_base + local_c1];
                if weight == 1.0 {
                    accumulate_categorical_native(self, span, nd);
                } else {
                    for &raw in span {
                        if raw.is_valid(nd) {
                            if let Some(cat) = raw.to_category() {
                                self.update_weighted(cat, weight);
                            }
                        }
                    }
                }
            }
            true
        });
        Some((completed, touched))
    }

    fn empty(_track_quantiles: bool) -> Self {
        Self::default()
    }

    fn add(&mut self, value: f64, weight: f64) {
        self.update_weighted(category_via_f64(value), weight);
    }

    fn add_band_unit_slice(&mut self, slot: usize, slice: &[f64]) -> usize {
        debug_assert_eq!(slot, 0);
        let mut valid = 0;
        for &value in slice {
            if value.is_finite() {
                self.update(category_via_f64(value));
                valid += 1;
            }
        }
        valid
    }

    fn add_band_native_unit_slice(
        &mut self,
        slot: usize,
        samples: BorrowedSamples<'_>,
        nodata: Option<f64>,
        scaling: BandScaling,
    ) -> usize {
        debug_assert_eq!(slot, 0);
        crate::dispatch_samples!(samples, nodata, |slice, nd| {
            if scaling.is_identity() {
                accumulate_categorical_native(self, slice, nd)
            } else {
                let mut valid = 0;
                for &raw in slice {
                    if SimdSpanAccumulate::is_valid(raw, nd) {
                        let val = scaling.apply(SimdSpanAccumulate::to_f64_val(raw));
                        if val.is_finite() {
                            self.update(val.round() as i64);
                            valid += 1;
                        }
                    }
                }
                valid
            }
        })
    }

    fn has_samples(&self) -> bool {
        self.total_count > 0.0
    }

    fn passes(&self, filters: &Filters) -> bool {
        if self.total_count <= 0.0 {
            return true;
        }
        filters.min_count.is_none_or(|c| self.total_count >= c)
            && filters
                .min_majority_fraction
                .is_none_or(|f| self.majority().2 >= f)
    }
}

fn accumulate_categorical_native<T: SimdSpanAccumulate + CategoricalUniformity>(
    acc: &mut CategoricalAccumulator,
    slice: &[T],
    nd: Option<T>,
) -> usize {
    if slice.is_empty() {
        return 0;
    }
    if T::is_uniform(slice) {
        let first = slice[0];
        if first.is_valid(nd) {
            if let Some(cat) = first.to_category() {
                acc.update_weighted(cat, slice.len() as f64);
                return slice.len();
            }
        }
        return 0;
    }
    let mut valid = 0usize;
    let mut curr_cat: Option<i64> = None;
    let mut curr_count = 0usize;
    for &raw in slice {
        if !raw.is_valid(nd) {
            continue;
        }
        let Some(cat) = raw.to_category() else {
            continue;
        };
        valid += 1;
        if Some(cat) == curr_cat {
            curr_count += 1;
        } else {
            if let Some(prev) = curr_cat {
                acc.update_weighted(prev, curr_count as f64);
            }
            curr_cat = Some(cat);
            curr_count = 1;
        }
    }
    if let Some(last) = curr_cat {
        acc.update_weighted(last, curr_count as f64);
    }
    valid
}

/// Single-pass shifted moment accumulator for one continuous overlay cell.
///
/// Shifting all observations by the cell's first valid value `anchor` avoids per-pixel
/// Welford divisions and per-span parallel merges while keeping `m2` numerically stable
/// across arbitrary means. If catastrophic cancellation is detected at finalization
/// (e.g. an outlier first pixel far from a tightly clustered cell), [`Self::finish`]
/// returns `None` so the caller falls back to exact Welford accumulation.
struct ShiftedContinuousCell {
    anchor: f64,
    has_anchor: bool,
    unit_count: usize,
    count: f64,
    sum_w2: f64,
    sd: [f64; 2],
    s2: [f64; 2],
    min: f64,
    max: f64,
}

impl Default for ShiftedContinuousCell {
    #[inline(always)]
    fn default() -> Self {
        Self {
            anchor: 0.0,
            has_anchor: false,
            unit_count: 0,
            count: 0.0,
            sum_w2: 0.0,
            sd: [0.0; 2],
            s2: [0.0; 2],
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
        }
    }
}

impl ShiftedContinuousCell {
    #[inline(always)]
    fn add_run<const VARIANCE: bool, T: SimdSpanAccumulate>(
        &mut self,
        values: &[T],
        start: usize,
        len: usize,
        nd: Option<T>,
        weight: f64,
    ) {
        if len == 1 {
            self.add_weighted::<VARIANCE, _>(values[start], nd, weight);
        } else if weight == 1.0 {
            self.add_unit_slice(&values[start..start + len], nd);
        } else {
            for &raw in &values[start..start + len] {
                self.add_weighted::<VARIANCE, _>(raw, nd, weight);
            }
        }
    }

    #[inline(always)]
    fn add_weighted<const VARIANCE: bool, T: SimdSpanAccumulate>(
        &mut self,
        raw: T,
        nd: Option<T>,
        weight: f64,
    ) {
        if !raw.is_valid(nd) {
            return;
        }
        let v = raw.to_f64_val();
        if !self.has_anchor {
            self.anchor = v;
            self.has_anchor = true;
            self.count = weight;
            if VARIANCE {
                self.sum_w2 = weight * weight;
            }
            self.min = v;
            self.max = v;
            return;
        }
        let d = v - self.anchor;
        let wd = weight * d;
        self.count += weight;
        if VARIANCE {
            self.sum_w2 += weight * weight;
            self.s2[0] += wd * d;
        }
        self.sd[0] += wd;
        self.min = self.min.min(v);
        self.max = self.max.max(v);
    }

    #[inline(always)]
    fn add_unit_slice<T: SimdSpanAccumulate>(&mut self, mut slice: &[T], nd: Option<T>) {
        if !self.has_anchor {
            let Some(pos) = slice.iter().position(|&raw| raw.is_valid(nd)) else {
                return;
            };
            let v = slice[pos].to_f64_val();
            self.anchor = v;
            self.has_anchor = true;
            self.unit_count = 1;
            self.min = v;
            self.max = v;
            slice = &slice[pos + 1..];
            if slice.is_empty() {
                return;
            }
        }
        T::accumulate_shifted_unit(
            slice,
            nd,
            self.anchor,
            &mut self.unit_count,
            &mut self.sd,
            &mut self.s2,
            &mut self.min,
            &mut self.max,
        );
    }

    #[inline(always)]
    fn finish<const VARIANCE: bool>(self) -> Option<ContinuousAccumulator> {
        if !self.has_anchor {
            return Some(ContinuousAccumulator::default());
        }
        let unit = self.unit_count as f64;
        let count = self.count + unit;
        let sum_w2 = self.sum_w2 + unit;
        let sum_d = self.sd[0] + self.sd[1];
        let sum_d2 = self.s2[0] + self.s2[1];
        let sum = self.anchor * count + sum_d;
        if !sum.is_finite() || !sum_d2.is_finite() {
            return None;
        }
        let m2 = if !VARIANCE || self.min == self.max {
            0.0
        } else {
            let shift_sq = (sum_d * sum_d) / count;
            let raw_m2 = sum_d2 - shift_sq;
            // Require at least ~12 decimal digits of f64 precision in m2; otherwise
            // fall back to exact per-pixel Welford accumulation.
            if raw_m2 < sum_d2 * 1e-4 {
                return None;
            }
            raw_m2.max(0.0)
        };
        Some(ContinuousAccumulator::from_weighted_stats(
            sum, count, sum_w2, self.min, self.max, m2,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flat_f64_runs_count_missing_area_and_preserve_moments() {
        use super::super::OverlapRun;
        use crate::transfer::OverlayPartial;
        let values = [99., -999., 2., 3., f64::NAN, 5., 6., 8.];
        let runs = [
            OverlapRun {
                pixel: 1,
                len: 2,
                area: 0.5,
            },
            OverlapRun {
                pixel: 3,
                len: 4,
                area: 1.,
            },
            OverlapRun {
                pixel: 7,
                len: 1,
                area: 0.25,
            },
        ];
        let input = FlatInput::F64(&values, Some(-999.));
        let mut expected = ContinuousAccumulator::default();
        for (v, w) in [(2., 0.5), (3., 1.), (5., 1.), (6., 1.), (8., 0.25)] {
            expected.update_weighted(v, w);
        }
        for basic in [true, false] {
            let result = input.apply::<OverlayPartial>(&runs, 1, basic).unwrap();
            assert_eq!(result.covered, 5.25);
            assert_eq!(result.stats.count, expected.count);
            assert_eq!(result.stats.sum, expected.sum);
            if !basic {
                assert!((result.stats.variance() - expected.variance()).abs() < 1e-12);
            }
        }
    }

    #[test]
    fn shifted_continuous_cell_matches_welford_and_falls_back_on_cancellation() {
        // Normal mixed weighted + unit spans with high offset (e.g. DEM elevation ~2000 m).
        let mut shifted = ShiftedContinuousCell::default();
        let mut exact = ContinuousAccumulator::default();
        let boundary = [(2000.25f32, 0.35), (2001.5f32, 0.65), (-9999.0f32, 0.5)];
        for &(v, w) in &boundary {
            shifted.add_weighted::<true, _>(v, Some(-9999.0f32), w);
            if v != -9999.0 {
                exact.update_weighted(f64::from(v), w);
            }
        }
        let span = [
            2000.5f32, 2001.0, 2002.25, -9999.0, 1999.75, 2000.0, 2001.75,
        ];
        shifted.add_unit_slice(&span, Some(-9999.0f32));
        for &v in &span {
            if v != -9999.0 {
                exact.update(f64::from(v));
            }
        }
        let got = shifted
            .finish::<true>()
            .expect("well-conditioned cell must not fall back");
        assert!((got.count - exact.count).abs() < 1e-12);
        assert!((got.sum - exact.sum).abs() < 1e-10);
        assert!((got.sum_w2 - exact.sum_w2).abs() < 1e-12);
        assert_eq!(got.min, exact.min);
        assert_eq!(got.max, exact.max);
        assert!((got.m2 - exact.m2).abs() < 1e-10);

        // Adversarial tiny-weight outlier anchor far from a tightly clustered cell triggers fallback (`None`).
        let mut bad = ShiftedContinuousCell::default();
        bad.add_weighted::<true, _>(0.0f64, None, 1e-6);
        let clustered = [1e9f64 + 1e-3, 1e9 + 2e-3, 1e9 + 3e-3, 1e9 + 4e-3];
        bad.add_unit_slice(&clustered, None);
        assert!(
            bad.finish::<true>().is_none(),
            "catastrophic cancellation must trigger exact Welford fallback"
        );
    }
}
