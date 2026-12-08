use crate::aggregator::cell_hash::CellIdBuildHasher;
use std::collections::HashMap;
use tiff::decoder::DecodingResult;

use crate::aggregator::categorical::{CategoricalAccumulator, CategoricalUniformity};
use crate::aggregator::nodata::PixelValidity;
use crate::aggregator::remap::CategoryRemapper;

use super::walker::{
    is_slice_all_native_nodata, is_transparent, walk_direct, walk_interleaved, ScanlineEngine,
    WalkContext,
};
/// Categorical record yielded by the multi-resolution categorical streamer
#[derive(Debug, Clone, PartialEq)]
pub struct MultiCategoricalRecord {
    pub resolution: u8,
    /// Unsigned cell identifier in the selected grid.
    pub cell_id: u64,
    pub accumulator: CategoricalAccumulator,
}

/// One output row of the long categorical format: a single (cell, category) pair.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CategoricalLongRow {
    pub cell_u64: u64,
    pub resolution: u8,
    pub category: i64,
    pub count: f64,
    pub fraction: f64,
    pub total_count: f64,
    /// Shannon entropy of the cell, or `NaN` when the cursor was built without entropy.
    pub entropy: f64,
    pub distinct_classes: i64,
}

/// Incrementally expands one categorical record at a time into long-format rows.
///
/// Holding a single cell's sorted categories (instead of eagerly expanding a
/// whole batch of cells) bounds pending output state by the largest cell's
/// cardinality rather than `cells × categories`. The entry buffer is reused
/// across cells.
#[derive(Debug, Default)]
pub struct CategoricalLongCursor {
    with_entropy: bool,
    cell_u64: u64,
    resolution: u8,
    total_count: f64,
    entropy: f64,
    distinct_classes: i64,
    entries: Vec<(i64, f64)>,
    next: usize,
}

impl CategoricalLongCursor {
    /// Create a cursor; `with_entropy` controls whether Shannon entropy is computed per cell.
    pub fn new(with_entropy: bool) -> Self {
        Self {
            with_entropy,
            ..Default::default()
        }
    }

    /// Replace any remaining rows with the categories of `rec`, sorted by category.
    pub fn load(&mut self, rec: &MultiCategoricalRecord) {
        let acc = &rec.accumulator;
        self.cell_u64 = rec.cell_id;
        self.resolution = rec.resolution;
        self.total_count = acc.total_count;
        self.distinct_classes = acc.unique_classes() as i64;
        self.entropy = if self.with_entropy {
            acc.shannon_entropy()
        } else {
            f64::NAN
        };
        self.entries.clear();
        self.next = 0;
        acc.for_each_class(|cat, cnt| self.entries.push((cat, cnt)));
        self.entries.sort_unstable_by_key(|&(cat, _)| cat);
    }

    /// Rows of the current cell not yet emitted.
    pub fn remaining(&self) -> usize {
        self.entries.len() - self.next
    }

    /// Emit up to `max_rows` rows of the current cell, returning how many were emitted.
    pub fn emit_into<F: FnMut(CategoricalLongRow)>(&mut self, max_rows: usize, mut f: F) -> usize {
        let take = max_rows.min(self.remaining());
        let total = self.total_count;
        for &(category, count) in &self.entries[self.next..self.next + take] {
            f(CategoricalLongRow {
                cell_u64: self.cell_u64,
                resolution: self.resolution,
                category,
                count,
                fraction: if total > 0.0 { count / total } else { 0.0 },
                total_count: total,
                entropy: self.entropy,
                distinct_classes: self.distinct_classes,
            });
        }
        self.next += take;
        take
    }
}

/// Process a single typed chunk slice for categorical landcover aggregation across resolutions
fn process_categorical_slice_into_maps<T: CategoricalUniformity + Default>(
    ctx: &WalkContext<'_>,
    slice: &[T],
    native_nodata: Option<T>,
    band: usize,
    remapper: Option<&CategoryRemapper>,
    chunk_maps: &mut [HashMap<u64, CategoricalAccumulator, CellIdBuildHasher>],
) {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("fma") {
        // SAFETY: the running CPU supports FMA, checked just above.
        unsafe {
            process_categorical_slice_into_maps_fma(
                ctx,
                slice,
                native_nodata,
                band,
                remapper,
                chunk_maps,
            )
        };
        return;
    }
    process_categorical_slice_into_maps_impl(ctx, slice, native_nodata, band, remapper, chunk_maps);
}

/// [`process_categorical_slice_into_maps`] compiled with hardware FMA. h3o's projection math uses
/// `f64::mul_add`, which without the `fma` target feature lowers to a software
/// routine; hardware and software FMA are both correctly rounded, so results
/// are bit-identical.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "fma")]
unsafe fn process_categorical_slice_into_maps_fma<T: CategoricalUniformity + Default>(
    ctx: &WalkContext<'_>,
    slice: &[T],
    native_nodata: Option<T>,
    band: usize,
    remapper: Option<&CategoryRemapper>,
    chunk_maps: &mut [HashMap<u64, CategoricalAccumulator, CellIdBuildHasher>],
) {
    process_categorical_slice_into_maps_impl(ctx, slice, native_nodata, band, remapper, chunk_maps);
}

#[inline(always)]
fn process_categorical_slice_into_maps_impl<T: CategoricalUniformity + Default>(
    ctx: &WalkContext<'_>,
    slice: &[T],
    native_nodata: Option<T>,
    band: usize,
    remapper: Option<&CategoryRemapper>,
    chunk_maps: &mut [HashMap<u64, CategoricalAccumulator, CellIdBuildHasher>],
) {
    let emit = ctx.emit_nodata;
    let mut engine = CategoricalEngine::new(native_nodata, remapper);
    engine.emit_nodata = emit;
    engine.bins = ctx.histogram_bins.map(|bins| (bins, ctx.scaling(band)));
    let samples_per_pixel = ctx.samples_per_pixel as usize;
    if samples_per_pixel <= 1 {
        walk_direct(
            ctx,
            slice,
            |s| !emit && is_slice_all_native_nodata(s, native_nodata),
            &engine,
            chunk_maps,
        );
    } else {
        let b = band.saturating_sub(1).min(samples_per_pixel - 1);
        walk_interleaved(
            ctx,
            slice,
            |px| {
                if !ctx.band_present(b) || is_transparent(ctx, px) {
                    // Under `emit` a pixel without a class still marks its cell.
                    emit.then_some(NODATA_CLASS)
                } else {
                    engine.get_sample(px[b])
                }
            },
            &engine,
            chunk_maps,
        );
    }
}

struct CategoricalEngine<'a, T> {
    native_nodata: Option<T>,
    remapper: Option<&'a CategoryRemapper>,
    /// `NodataPolicy::Emit`: NoData pixels are reported as [`NODATA_CLASS`], which adds
    /// nothing to a cell but makes it exist.
    emit_nodata: bool,
    /// Binned histogram: classes are bin indices of the calibrated pixel value.
    bins: Option<(
        &'a crate::histogram::HistogramBins,
        crate::raster::metadata::BandScaling,
    )>,
    _marker: std::marker::PhantomData<T>,
}

/// The sample standing for a NoData pixel under `NodataPolicy::Emit`, which reserves
/// it: a remap may not target it (the configuration is refused), and a stored pixel of
/// this value (only a 64-bit signed raster can hold one, where it is the conventional
/// NoData) counts as NoData. Without `emit` it is an ordinary class.
pub(crate) const NODATA_CLASS: i64 = i64::MIN;

impl<'a, T: CategoricalUniformity> CategoricalEngine<'a, T> {
    fn new(native_nodata: Option<T>, remapper: Option<&'a CategoryRemapper>) -> Self {
        Self {
            native_nodata,
            remapper,
            emit_nodata: false,
            bins: None,
            _marker: std::marker::PhantomData,
        }
    }

    #[inline(always)]
    fn resolve_category(&self, val: T) -> Option<i64> {
        let rule = PixelValidity::new(self.native_nodata);
        if !rule.is_valid(val) {
            return None;
        }
        if let Some((bins, scaling)) = self.bins {
            return bins.bin_of(scaling.apply(val.to_bin_value()));
        }
        let raw_cat = val.to_category_exact()?;
        if let Some(rem) = self.remapper {
            rem.remap(raw_cat)
        } else {
            Some(raw_cat)
        }
    }
}

impl<'a, T: CategoricalUniformity> ScanlineEngine<T, CategoricalAccumulator>
    for CategoricalEngine<'a, T>
{
    type Sample = i64;

    fn combine_sample_weights(&self) -> bool {
        true
    }

    #[inline(always)]
    fn new_acc(&self) -> CategoricalAccumulator {
        CategoricalAccumulator::default()
    }

    #[inline(always)]
    fn clear_acc(&self, acc: &mut CategoricalAccumulator) {
        *acc = CategoricalAccumulator::default();
    }

    #[inline(always)]
    fn has_samples(&self, acc: &CategoricalAccumulator) -> bool {
        // Under `emit` an empty run is kept: its cell was seen.
        acc.total_count > 0.0 || self.emit_nodata
    }

    #[inline(always)]
    fn merge_acc(&self, dest: &mut CategoricalAccumulator, src: &CategoricalAccumulator) {
        dest.merge(src);
    }

    #[inline(always)]
    fn accumulate_span(&self, acc: &mut CategoricalAccumulator, sub_slice: &[T]) {
        if sub_slice.is_empty() {
            return;
        }
        let first_val = sub_slice[0];
        let is_uniform = T::is_uniform(sub_slice);

        if is_uniform {
            if let Some(cat) = self.resolve_category(first_val) {
                acc.update_weighted(cat, sub_slice.len() as f64);
            }
        } else {
            let mut curr_cat: Option<i64> = None;
            let mut curr_cat_count: f64 = 0.0;

            for &val_raw in sub_slice {
                let cat = match self.resolve_category(val_raw) {
                    Some(c) => c,
                    None => continue,
                };
                if Some(cat) == curr_cat {
                    curr_cat_count += 1.0;
                } else {
                    if let Some(prev) = curr_cat {
                        acc.update_weighted(prev, curr_cat_count);
                    }
                    curr_cat = Some(cat);
                    curr_cat_count = 1.0;
                }
            }
            if let Some(last_cat) = curr_cat {
                if curr_cat_count > 0.0 {
                    acc.update_weighted(last_cat, curr_cat_count);
                }
            }
        }
    }

    #[inline(always)]
    fn accumulate_span_multi(&self, run_accs: &mut [CategoricalAccumulator], sub_slice: &[T]) {
        if sub_slice.is_empty() {
            return;
        }
        let first_val = sub_slice[0];
        let is_uniform = T::is_uniform(sub_slice);

        if is_uniform {
            if let Some(cat) = self.resolve_category(first_val) {
                let weight = sub_slice.len() as f64;
                for acc in run_accs.iter_mut() {
                    acc.update_weighted(cat, weight);
                }
            }
        } else {
            let mut curr_cat: Option<i64> = None;
            let mut curr_cat_count: f64 = 0.0;

            for &val_raw in sub_slice {
                let cat = match self.resolve_category(val_raw) {
                    Some(c) => c,
                    None => continue,
                };
                if Some(cat) == curr_cat {
                    curr_cat_count += 1.0;
                } else {
                    if let Some(prev) = curr_cat {
                        for acc in run_accs.iter_mut() {
                            acc.update_weighted(prev, curr_cat_count);
                        }
                    }
                    curr_cat = Some(cat);
                    curr_cat_count = 1.0;
                }
            }

            if let Some(last_cat) = curr_cat {
                if curr_cat_count > 0.0 {
                    for acc in run_accs.iter_mut() {
                        acc.update_weighted(last_cat, curr_cat_count);
                    }
                }
            }
        }
    }

    fn masked_sample(&self) -> Option<Self::Sample> {
        self.emit_nodata.then_some(NODATA_CLASS)
    }

    #[inline(always)]
    fn get_sample(&self, pixel: T) -> Option<i64> {
        let class = self.resolve_category(pixel);
        if self.emit_nodata {
            class.or(Some(NODATA_CLASS))
        } else {
            class
        }
    }

    #[inline(always)]
    fn update_sample(&self, acc: &mut CategoricalAccumulator, sample: i64, weight: f64) {
        if self.emit_nodata && sample == NODATA_CLASS {
            return;
        }
        acc.update_weighted(sample, weight);
    }
}

/// Process a categorical chunk across all resolutions into thread-local hash maps.
/// Returns false when a single-band chunk is entirely nodata.
pub fn process_categorical_chunk_payload_into(
    window: &WalkContext<'_>,
    decoding_result: &DecodingResult,
    nodata: Option<f64>,
    band: usize,
    remapper: Option<&CategoryRemapper>,
    chunk_maps: &mut [HashMap<u64, CategoricalAccumulator, CellIdBuildHasher>],
) -> bool {
    process_categorical_borrowed_into(
        window,
        super::borrowed::BorrowedSamples::from(decoding_result),
        nodata,
        band,
        remapper,
        chunk_maps,
    )
}

/// Borrowed-window form of [`process_categorical_chunk_payload_into`].
pub fn process_categorical_borrowed_into(
    window: &WalkContext<'_>,
    samples: super::borrowed::BorrowedSamples<'_>,
    nodata: Option<f64>,
    band: usize,
    remapper: Option<&CategoryRemapper>,
    chunk_maps: &mut [HashMap<u64, CategoricalAccumulator, CellIdBuildHasher>],
) -> bool {
    if !window.emit_nodata && window.samples_per_pixel <= 1 && samples.all_nodata(nodata) {
        return false;
    }
    crate::dispatch_samples!(samples, nodata, |slice, nd| {
        process_categorical_slice_into_maps(window, slice, nd, band, remapper, chunk_maps);
    });
    true
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "x86_64")]
    use super::*;

    /// The hardware-FMA copy of the kernel must produce exactly the class
    /// counts the portable copy does.
    #[cfg(target_arch = "x86_64")]
    #[test]
    fn fma_and_portable_kernels_agree_bit_for_bit() {
        if !std::arch::is_x86_feature_detected!("fma") {
            eprintln!("skipping: this CPU has no FMA");
            return;
        }
        let values: Vec<u8> = (0..48 * 32)
            .map(|i| if i % 41 == 0 { 255 } else { (i % 23) as u8 })
            .collect();
        super::super::walker::for_each_kernel_test_context(|name, ctx| {
            let mut portable = vec![HashMap::default(); ctx.resolution_u8s.len()];
            let mut fma = vec![HashMap::default(); ctx.resolution_u8s.len()];
            process_categorical_slice_into_maps_impl(
                ctx,
                &values,
                Some(255),
                1,
                None,
                &mut portable,
            );
            // SAFETY: FMA support was checked above.
            unsafe {
                process_categorical_slice_into_maps_fma(ctx, &values, Some(255), 1, None, &mut fma)
            };
            assert!(portable.iter().all(|m| !m.is_empty()), "{name}: empty maps");
            assert!(portable == fma, "{name}: kernels disagree");
        });
    }
}
