//! Accumulator abstraction and implementations used by transfer streams.

use crate::aggregator::accumulator::ContinuousAccumulator;
use crate::aggregator::categorical::{CategoricalAccumulator, CategoricalUniformity};
use crate::aggregator::multi_horizon::borrowed::BorrowedSamples;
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

    /// Ground-area overlay: spans also carry their ellipsoidal area, and cells are
    /// weighed in m². Only the crate's area accumulators set this.
    #[doc(hidden)]
    const GROUND_AREA: bool = false;
    /// Refuse a raster or options ground-area overlay cannot honour.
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

impl TransferAccumulator for ContinuousAccumulator {
    const CATEGORICAL: bool = false;
    const SUPPORTS_MERGE: bool = true;
    fn merge_from(&mut self, other: &Self) {
        self.merge(other);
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
    fn merge_from(&mut self, other: &Self) {
        self.merge(other);
    }

    fn empty(_track_quantiles: bool) -> Self {
        Self::default()
    }

    fn add(&mut self, value: f64, weight: f64) {
        self.update_weighted(value.round() as i64, weight);
    }

    fn add_band_unit_slice(&mut self, slot: usize, slice: &[f64]) -> usize {
        debug_assert_eq!(slot, 0);
        let mut valid = 0;
        for &value in slice {
            if value.is_finite() {
                self.update(value.round() as i64);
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
