use crate::aggregator::cell_hash::CellIdBuildHasher;
use std::collections::HashMap;
use tiff::decoder::DecodingResult;

use crate::aggregator::accumulator::ContinuousAccumulator;
use crate::aggregator::simd::SimdSpanAccumulate;

use super::config::SpectralFormula;
use super::walker::{
    is_slice_all_native_nodata, is_transparent, walk_direct, walk_interleaved, ScanlineEngine,
    WalkContext,
};
use crate::raster::metadata::BandScaling;

/// Continuous record yielded by the multi-resolution streamer
#[derive(Debug, Clone, PartialEq)]
pub struct MultiContinuousRecord {
    pub resolution: u8,
    /// Unsigned cell identifier in the selected grid.
    pub cell_id: u64,
    pub accumulator: ContinuousAccumulator,
}

/// Per-stream options for continuous aggregation.
#[derive(Debug, Clone, Copy)]
pub struct ContinuousOptions {
    /// 1-based band read when no spectral formula is set.
    pub band: usize,
    pub spectral_formula: Option<SpectralFormula>,
    pub track_quantiles: bool,
}

/// Process a single typed chunk slice for continuous numeric aggregation across resolutions
fn process_continuous_slice_into_maps<T: SimdSpanAccumulate + Default>(
    ctx: &WalkContext<'_>,
    slice: &[T],
    native_nodata: Option<T>,
    options: ContinuousOptions,
    chunk_maps: &mut [HashMap<u64, ContinuousAccumulator, CellIdBuildHasher>],
) {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("fma") {
        // SAFETY: the running CPU supports FMA, checked just above.
        unsafe {
            process_continuous_slice_into_maps_fma(ctx, slice, native_nodata, options, chunk_maps)
        };
        return;
    }
    process_continuous_slice_into_maps_impl(ctx, slice, native_nodata, options, chunk_maps);
}

/// [`process_continuous_slice_into_maps`] compiled with hardware FMA. h3o's projection math uses
/// `f64::mul_add`, which without the `fma` target feature lowers to a software
/// routine; hardware and software FMA are both correctly rounded, so results
/// are bit-identical.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "fma")]
unsafe fn process_continuous_slice_into_maps_fma<T: SimdSpanAccumulate + Default>(
    ctx: &WalkContext<'_>,
    slice: &[T],
    native_nodata: Option<T>,
    options: ContinuousOptions,
    chunk_maps: &mut [HashMap<u64, ContinuousAccumulator, CellIdBuildHasher>],
) {
    process_continuous_slice_into_maps_impl(ctx, slice, native_nodata, options, chunk_maps);
}

#[inline(always)]
fn process_continuous_slice_into_maps_impl<T: SimdSpanAccumulate + Default>(
    ctx: &WalkContext<'_>,
    slice: &[T],
    native_nodata: Option<T>,
    options: ContinuousOptions,
    chunk_maps: &mut [HashMap<u64, ContinuousAccumulator, CellIdBuildHasher>],
) {
    let emit = ctx.emit_nodata;
    let engine = ContinuousEngine {
        native_nodata,
        track_quantiles: options.track_quantiles,
        scaling: ctx.scaling(1),
        emit_nodata: emit,
    };
    if ctx.samples_per_pixel <= 1 && options.spectral_formula.is_none() {
        walk_direct(
            ctx,
            slice,
            |s| !emit && is_slice_all_native_nodata(s, native_nodata),
            &engine,
            chunk_maps,
        );
    } else {
        walk_interleaved(
            ctx,
            slice,
            |px| {
                let value = pixel_value(
                    ctx,
                    px,
                    native_nodata,
                    options.band,
                    options.spectral_formula,
                );
                // Under `emit` a pixel without a value still marks its cell.
                if emit {
                    value.or(Some(f64::NAN))
                } else {
                    value
                }
            },
            &engine,
            chunk_maps,
        );
    }
}

struct ContinuousEngine<T> {
    native_nodata: Option<T>,
    track_quantiles: bool,
    /// Calibration of single-band samples; interleaved pixels are
    /// calibrated per band by [`pixel_value`].
    scaling: BandScaling,
    /// `NodataPolicy::Emit`: NoData pixels are reported as NaN samples, which add
    /// nothing to a cell but make it exist. Valid samples are always finite.
    emit_nodata: bool,
}

impl<T: SimdSpanAccumulate> ContinuousEngine<T> {
    /// The calibrated value of a pixel, `None` if it is NoData or not finite.
    #[inline(always)]
    fn valid_sample(&self, pixel: T) -> Option<f64> {
        if pixel.is_valid(self.native_nodata) {
            let value = self.scaling.apply(pixel.to_f64_val());
            value.is_finite().then_some(value)
        } else {
            None
        }
    }

    /// Accumulate a span of stored values as calibrated values. The SIMD
    /// kernel sums stored values; use its affine image when representable.
    /// Otherwise calibrate individually so overflow cannot poison valid pixels.
    #[inline(always)]
    fn span_accumulator(&self, slice: &[T]) -> ContinuousAccumulator {
        let mut span_acc = T::accumulate_span(slice, self.native_nodata);
        if !self.scaling.is_identity() {
            span_acc.apply_affine(self.scaling.scale, self.scaling.offset);
            if span_acc.count > 0.0
                && !(span_acc.sum.is_finite()
                    && span_acc.min.is_finite()
                    && span_acc.max.is_finite()
                    && span_acc.m2.is_finite())
            {
                span_acc = ContinuousAccumulator::default();
                for &v in slice {
                    if let Some(value) = self.valid_sample(v) {
                        span_acc.update(value);
                    }
                }
            }
        }
        span_acc
    }
}

impl<T: SimdSpanAccumulate> ScanlineEngine<T, ContinuousAccumulator> for ContinuousEngine<T> {
    type Sample = f64;

    /// A pixel is one observation of its cell: its samples in the same cell
    /// merge into one weight, so `sum(w_i^2)` (and the weighted variance) does
    /// not depend on the sampling pattern's point count. The quantile sketch
    /// receives the same total weight per pixel either way.
    fn combine_sample_weights(&self) -> bool {
        true
    }

    #[inline(always)]
    fn new_acc(&self) -> ContinuousAccumulator {
        if self.track_quantiles {
            ContinuousAccumulator::with_quantiles()
        } else {
            ContinuousAccumulator::default()
        }
    }

    #[inline(always)]
    fn clear_acc(&self, acc: &mut ContinuousAccumulator) {
        acc.clear();
    }

    #[inline(always)]
    fn has_samples(&self, acc: &ContinuousAccumulator) -> bool {
        // Under `emit` an empty run is kept: its cell was seen.
        acc.count > 0.0 || self.emit_nodata
    }

    #[inline(always)]
    fn merge_acc(&self, dest: &mut ContinuousAccumulator, src: &ContinuousAccumulator) {
        dest.merge(src);
    }

    #[inline(always)]
    fn accumulate_span(&self, acc: &mut ContinuousAccumulator, slice: &[T]) {
        let span_acc = self.span_accumulator(slice);
        if span_acc.count > 0.0 {
            acc.merge(&span_acc);
            if self.track_quantiles {
                if let Some(ref mut q) = acc.quantiles {
                    for &v in slice {
                        if let Some(value) = self.valid_sample(v) {
                            q.update(value, 1.0);
                        }
                    }
                }
            }
        }
    }

    #[inline(always)]
    fn accumulate_span_multi(&self, run_accs: &mut [ContinuousAccumulator], slice: &[T]) {
        let span_acc = self.span_accumulator(slice);
        if span_acc.count > 0.0 {
            for acc in run_accs.iter_mut() {
                acc.merge(&span_acc);
            }
            if self.track_quantiles {
                for &v in slice {
                    if let Some(fv) = self.valid_sample(v) {
                        for q in run_accs.iter_mut().filter_map(|a| a.quantiles.as_mut()) {
                            q.update(fv, 1.0);
                        }
                    }
                }
            }
        }
    }

    fn masked_sample(&self) -> Option<Self::Sample> {
        self.emit_nodata.then_some(f64::NAN)
    }

    #[inline(always)]
    fn get_sample(&self, pixel: T) -> Option<f64> {
        let value = self.valid_sample(pixel);
        if self.emit_nodata {
            value.or(Some(f64::NAN))
        } else {
            value
        }
    }

    #[inline(always)]
    fn update_sample(&self, acc: &mut ContinuousAccumulator, sample: f64, weight: f64) {
        if self.emit_nodata && sample.is_nan() {
            return;
        }
        if weight == 1.0 {
            acc.update(sample);
        } else {
            acc.update_weighted(sample, weight);
        }
        // update/update_weighted already update the optional quantile sketch.
    }
}

/// Reduce one pixel's interleaved band values to the selected band or
/// spectral index. Nodata is tested on stored values; formulas see
/// calibrated values. Pixels with zero alpha have no value.
#[inline(always)]
fn pixel_value<T: SimdSpanAccumulate + Default>(
    ctx: &WalkContext<'_>,
    px: &[T],
    nodata: Option<T>,
    band: usize,
    formula: Option<SpectralFormula>,
) -> Option<f64> {
    if is_transparent(ctx, px) {
        return None;
    }
    let get = |b: usize| {
        let b = b.saturating_sub(1).min(px.len() - 1);
        if !ctx.band_present(b) {
            return None;
        }
        let v = px[b];
        v.is_valid(nodata)
            .then(|| ctx.scaling(b + 1).apply(v.to_f64_val()))
            .filter(|value| value.is_finite())
    };
    let ratio = |num: f64, den: f64| {
        (num.is_finite() && den.is_finite() && den.abs() > 1e-12)
            .then_some(num / den)
            .filter(|value| value.is_finite())
    };
    match formula {
        Some(SpectralFormula::Ndvi { nir_band, red_band }) => {
            let (nir, red) = (get(nir_band)?, get(red_band)?);
            ratio(nir - red, nir + red)
        }
        Some(SpectralFormula::Ndwi {
            green_band,
            nir_band,
        }) => {
            let (green, nir) = (get(green_band)?, get(nir_band)?);
            ratio(green - nir, green + nir)
        }
        Some(SpectralFormula::Nbr {
            nir_band,
            swir_band,
        }) => {
            let (nir, swir) = (get(nir_band)?, get(swir_band)?);
            ratio(nir - swir, nir + swir)
        }
        Some(SpectralFormula::Evi {
            nir_band,
            red_band,
            blue_band,
        }) => {
            let (nir, red, blue) = (get(nir_band)?, get(red_band)?, get(blue_band)?);
            ratio(2.5 * (nir - red), nir + 6.0 * red - 7.5 * blue + 1.0)
        }
        None => get(band),
    }
}

/// Process a continuous chunk across all resolutions into thread-local hash maps.
/// Returns false when a single-band chunk is entirely nodata.
pub fn process_continuous_chunk_payload_into(
    window: &WalkContext<'_>,
    decoding_result: &DecodingResult,
    nodata: Option<f64>,
    options: ContinuousOptions,
    chunk_maps: &mut [HashMap<u64, ContinuousAccumulator, CellIdBuildHasher>],
) -> bool {
    process_continuous_borrowed_into(
        window,
        super::borrowed::BorrowedSamples::from(decoding_result),
        nodata,
        options,
        chunk_maps,
    )
}

/// Borrowed-window form of [`process_continuous_chunk_payload_into`].
pub fn process_continuous_borrowed_into(
    window: &WalkContext<'_>,
    samples: super::borrowed::BorrowedSamples<'_>,
    nodata: Option<f64>,
    options: ContinuousOptions,
    chunk_maps: &mut [HashMap<u64, ContinuousAccumulator, CellIdBuildHasher>],
) -> bool {
    if !window.emit_nodata
        && window.samples_per_pixel <= 1
        && options.spectral_formula.is_none()
        && samples.all_nodata(nodata)
    {
        return false;
    }
    crate::dispatch_samples!(samples, nodata, |slice, nd| {
        process_continuous_slice_into_maps(window, slice, nd, options, chunk_maps);
    });
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The hardware-FMA copy of the kernel must produce exactly the maps the
    /// portable copy does: every statistic bit for bit, and the same sketches.
    #[cfg(target_arch = "x86_64")]
    #[test]
    fn fma_and_portable_kernels_agree_bit_for_bit() {
        if !std::arch::is_x86_feature_detected!("fma") {
            eprintln!("skipping: this CPU has no FMA");
            return;
        }
        let values: Vec<f32> = (0..48 * 32)
            .map(|i| {
                if i % 37 == 0 {
                    -9999.0
                } else {
                    (i % 211) as f32 * 0.37 - 20.0
                }
            })
            .collect();
        let options = ContinuousOptions {
            band: 1,
            spectral_formula: None,
            track_quantiles: true,
        };
        let bits = |maps: &[HashMap<u64, ContinuousAccumulator, CellIdBuildHasher>]| {
            let mut out: Vec<_> = maps
                .iter()
                .enumerate()
                .flat_map(|(r, m)| {
                    m.iter().map(move |(&cell, a)| {
                        let stats =
                            [a.sum, a.count, a.min, a.max, a.m2, a.sum_w2].map(f64::to_bits);
                        (r, cell, stats, a.quantiles.clone())
                    })
                })
                .collect();
            out.sort_by_key(|(r, cell, ..)| (*r, *cell));
            out
        };
        super::super::walker::for_each_kernel_test_context(|name, ctx| {
            let mut portable = vec![HashMap::default(); ctx.resolution_u8s.len()];
            let mut fma = vec![HashMap::default(); ctx.resolution_u8s.len()];
            process_continuous_slice_into_maps_impl(
                ctx,
                &values,
                Some(-9999.0),
                options,
                &mut portable,
            );
            // SAFETY: FMA support was checked above.
            unsafe {
                process_continuous_slice_into_maps_fma(
                    ctx,
                    &values,
                    Some(-9999.0),
                    options,
                    &mut fma,
                )
            };
            assert!(portable.iter().all(|m| !m.is_empty()), "{name}: empty maps");
            assert!(bits(&portable) == bits(&fma), "{name}: kernels disagree");
        });
    }

    #[test]
    fn calibrated_overflow_agrees_between_samples_and_spans() {
        for (scaling, values, expected) in [
            (
                BandScaling {
                    scale: 1e308,
                    offset: 0.0,
                },
                [1e-308, 2.0, -2.0],
                1.0,
            ),
            (
                BandScaling {
                    scale: 1.0,
                    offset: 1e308,
                },
                [-1e308, 1e308, 1e308],
                0.0,
            ),
        ] {
            let engine = ContinuousEngine::<f64> {
                native_nodata: None,
                track_quantiles: true,
                scaling,
                emit_nodata: false,
            };
            let mut scalar = engine.new_acc();
            for value in values {
                if let Some(value) = engine.get_sample(value) {
                    engine.update_sample(&mut scalar, value, 1.0);
                }
            }
            let mut span = engine.new_acc();
            engine.accumulate_span(&mut span, &values);
            let mut multi = vec![engine.new_acc(), engine.new_acc()];
            engine.accumulate_span_multi(&mut multi, &values);
            for acc in [scalar, span].iter().chain(multi.iter()) {
                assert_eq!(acc.count, 1.0);
                assert!((acc.mean() - expected).abs() < 1e-12);
                assert_eq!(acc.m2, 0.0);
                assert!((acc.quantile(0.5) - expected).abs() < 1e-12);
            }
            assert_eq!(engine.span_accumulator(&[values[1], values[2]]).count, 0.0);
        }
    }
}
