//! Band calibration and validity: GDAL `SCALE`/`OFFSET` and TIFF alpha.
//!
//! Continuous statistics, quantiles and spectral indices use physical values
//! (`stored * scale + offset`), nodata is matched on stored values, and
//! pixels whose alpha sample is zero carry no observation.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use tiff::encoder::{colortype, TiffEncoder};
use tiff::tags::{ExtraSamples, Tag};

use dggs_stream_core::aggregator::multi_horizon::{
    MultiCategoricalHorizonStreamer, MultiResolutionConfig, MultiScanHorizonStreamer,
    QuantileTarget, SpectralFormula,
};
use dggs_stream_core::aggregator::ContinuousAccumulator;
use dggs_stream_core::columnar::{
    CategoricalBatchReader, CategoricalFormat, ContinuousBatchReader,
};
use dggs_stream_core::error::DggsStreamError;
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
use dggs_stream_core::raster::mosaic::{MosaicReader, OverlapRule};
use dggs_stream_core::transfer::TransferMode;

/// Optional GDAL/TIFF tags written by [`write_tiff!`].
#[derive(Default)]
struct Tags<'a> {
    gdal_metadata: Option<&'a str>,
    gdal_nodata: Option<&'a str>,
    extra_samples: Option<&'a [u16]>,
    /// Overrides the Compression tag without compressing the data.
    compression: Option<u16>,
}

macro_rules! write_tiff {
    ($colortype:ty, $path:expr, $w:expr, $h:expr, $origin:expr, $data:expr, $tags:expr) => {{
        let (w, h, origin, tags): (u32, u32, (f64, f64), &Tags<'_>) = ($w, $h, $origin, $tags);
        let file = std::fs::File::create($path).unwrap();
        let mut encoder = TiffEncoder::new(std::io::BufWriter::new(file)).unwrap();
        let mut image = encoder.new_image::<$colortype>(w, h).unwrap();
        if let Some(extra) = tags.extra_samples {
            let extra: Vec<ExtraSamples> = extra
                .iter()
                .map(|&k| ExtraSamples::from_u16(k).unwrap())
                .collect();
            image.extra_samples(&extra).unwrap();
        }
        let enc = image.encoder();
        enc.write_tag(
            Tag::ModelTiepointTag,
            &[0.0, 0.0, 0.0, origin.0, origin.1, 0.0][..],
        )
        .unwrap();
        enc.write_tag(Tag::ModelPixelScaleTag, &[0.001f64, 0.001, 0.0][..])
            .unwrap();
        let geokeys: [u16; 12] = [1, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326];
        enc.write_tag(Tag::GeoKeyDirectoryTag, &geokeys[..])
            .unwrap();
        if let Some(xml) = tags.gdal_metadata {
            enc.write_tag(Tag::Unknown(42112), xml).unwrap();
        }
        if let Some(nd) = tags.gdal_nodata {
            enc.write_tag(Tag::Unknown(42113), nd).unwrap();
        }
        if let Some(code) = tags.compression {
            enc.write_tag(Tag::Compression, code).unwrap();
        }
        image.write_data($data).unwrap();
    }};
}

fn gdal_metadata(items: &[(&str, usize, f64)]) -> String {
    let body: String = items
        .iter()
        .map(|(role, sample, v)| {
            format!(
                "  <Item name=\"{}\" sample=\"{sample}\" role=\"{role}\">{v}</Item>\n",
                role.to_uppercase()
            )
        })
        .collect();
    format!("<GDALMetadata>\n  <Item name=\"AREA_OR_POINT\">Area</Item>\n{body}</GDALMetadata>\n")
}

fn drain(mut streamer: MultiScanHorizonStreamer) -> HashMap<(u8, u64), ContinuousAccumulator> {
    let mut cells = HashMap::new();
    loop {
        let batch = streamer.fetch_next_batch(4096).unwrap();
        if batch.is_empty() {
            return cells;
        }
        for r in batch {
            assert!(
                cells
                    .insert((r.resolution, r.cell_id), r.accumulator)
                    .is_none(),
                "duplicate cell emitted"
            );
        }
    }
}

fn run(path: &Path, config: &MultiResolutionConfig) -> HashMap<(u8, u64), ContinuousAccumulator> {
    let reader = GeoTiffStreamReader::open(path).unwrap();
    drain(MultiScanHorizonStreamer::new(reader, config).unwrap())
}

fn config(apply_scale_offset: bool) -> MultiResolutionConfig {
    MultiResolutionConfig {
        resolutions: vec![7, 9],
        apply_scale_offset,
        quantiles: vec![QuantileTarget::Percentile(0.5, "p50".into())],
        transfer: TransferMode::AssignCenters,
        ..Default::default()
    }
}

/// Stored u16 values with a nodata sentinel (0) on a diagonal pattern.
fn stored_u16(w: usize, h: usize) -> Vec<u16> {
    (0..h)
        .flat_map(|r| {
            (0..w).map(move |c| {
                if (c + 2 * r) % 13 == 0 {
                    0
                } else {
                    100 + ((c * 7 + r * 3) % 900) as u16
                }
            })
        })
        .collect()
}

fn assert_calibrated(scale: f64, offset: f64) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scaled.tif");
    let (w, h) = (96u32, 80u32);
    let xml = gdal_metadata(&[("scale", 0, scale), ("offset", 0, offset)]);
    let tags = Tags {
        gdal_metadata: Some(&xml),
        gdal_nodata: Some("0"),
        ..Default::default()
    };
    let data = stored_u16(w as usize, h as usize);
    write_tiff!(
        colortype::Gray16,
        &path,
        w,
        h,
        (-122.45, 37.80),
        &data[..],
        &tags
    );

    let reader = GeoTiffStreamReader::open(&path).unwrap();
    assert_eq!(reader.metadata.band_scaling(1).scale, scale);
    assert_eq!(reader.metadata.band_scaling(1).offset, offset);

    let raw = run(&path, &config(false));
    let physical = run(&path, &config(true));
    assert!(!raw.is_empty());
    assert_eq!(raw.len(), physical.len());
    let expected_valid = data.iter().filter(|&&v| v != 0).count() as f64;
    let total: f64 = physical
        .iter()
        .filter(|(k, _)| k.0 == 9)
        .map(|(_, a)| a.count)
        .sum();
    assert_eq!(total, expected_valid, "nodata is matched on stored values");

    for (key, r) in &raw {
        let p = &physical[key];
        let tol = |x: f64| 1e-9 * x.abs().max(1.0);
        assert_eq!(p.count, r.count);
        assert!((p.mean() - (r.mean() * scale + offset)).abs() < tol(p.mean()));
        assert!((p.sum - (r.sum * scale + offset * r.count)).abs() < tol(p.sum) * r.count);
        let (lo, hi) = (r.min * scale + offset, r.max * scale + offset);
        let (lo, hi) = if scale < 0.0 { (hi, lo) } else { (lo, hi) };
        assert!((p.min - lo).abs() < tol(lo) && (p.max - hi).abs() < tol(hi));
        assert!((p.variance() - r.variance() * scale * scale).abs() < 1e-6 * p.variance().max(1.0));
        // The quantile sketch has bounded relative error; compare on the
        // physical value range rather than bit-for-bit.
        let range = (p.max - p.min).abs().max(1e-12);
        let expected_p50 = r.quantile(0.5) * scale + offset;
        assert!(
            (p.quantile(0.5) - expected_p50).abs() <= 0.03 * range + 0.03 * expected_p50.abs(),
            "p50 {} vs expected {expected_p50}",
            p.quantile(0.5)
        );
    }
}

#[test]
fn scale_and_offset_calibrate_continuous_statistics() {
    assert_calibrated(0.01, 5.0);
}

#[test]
fn negative_scale_swaps_min_and_max() {
    assert_calibrated(-0.5, 1000.0);
}

#[test]
fn spectral_indices_use_per_band_physical_values() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rgbn.tif");
    let (w, h) = (32u32, 32u32);
    let data: Vec<u8> = (0..w * h).flat_map(|_| [50u8, 100, 150, 200]).collect();
    // NIR (sample 3) stored 200 -> physical 100; red stays 50.
    let xml = gdal_metadata(&[("scale", 3, 0.5)]);
    let tags = Tags {
        gdal_metadata: Some(&xml),
        ..Default::default()
    };
    write_tiff!(
        colortype::RGBA8,
        &path,
        w,
        h,
        (-122.45, 37.80),
        &data[..],
        &tags
    );

    let mut cfg = config(true);
    cfg.quantiles.clear();
    cfg.spectral_formula = Some(SpectralFormula::Ndvi {
        nir_band: 4,
        red_band: 1,
    });
    for acc in run(&path, &cfg).values() {
        assert!((acc.mean() - 50.0 / 150.0).abs() < 1e-12, "{}", acc.mean());
    }
    cfg.apply_scale_offset = false;
    for acc in run(&path, &cfg).values() {
        assert!((acc.mean() - 150.0 / 250.0).abs() < 1e-12, "{}", acc.mean());
    }
}

fn write_alpha_tiff(path: &Path, extra_samples: &[u16]) -> (u32, u32) {
    let (w, h) = (40u32, 30u32);
    // Left half transparent (alpha 0), right half opaque.
    let data: Vec<u8> = (0..h)
        .flat_map(|_| (0..w).flat_map(|c| [7u8, 9, 11, if c < w / 2 { 0 } else { 255 }]))
        .collect();
    let tags = Tags {
        extra_samples: Some(extra_samples),
        ..Default::default()
    };
    // RGB plus one extra sample, as GDAL writes RGBA (PHOTOMETRIC=RGB).
    write_tiff!(
        colortype::RGB8,
        path,
        w,
        h,
        (-122.45, 37.80),
        &data[..],
        &tags
    );
    (w, h)
}

fn categorical_total(path: &Path, cfg: &MultiResolutionConfig) -> f64 {
    let reader = GeoTiffStreamReader::open(path).unwrap();
    let mut streamer = MultiCategoricalHorizonStreamer::new(reader, cfg).unwrap();
    let mut total = 0.0;
    loop {
        let batch = streamer.fetch_next_batch(4096).unwrap();
        if batch.is_empty() {
            return total;
        }
        total += batch
            .iter()
            .filter(|r| r.resolution == 9)
            .map(|r| r.accumulator.total_count)
            .sum::<f64>();
    }
}

#[test]
fn zero_alpha_pixels_have_no_observation() {
    let dir = tempfile::tempdir().unwrap();
    for kind in [2u16, 1] {
        let path = dir.path().join(format!("alpha_{kind}.tif"));
        let (w, h) = write_alpha_tiff(&path, &[kind]);
        let reader = GeoTiffStreamReader::open(&path).unwrap();
        assert_eq!(reader.metadata.alpha_sample, Some(3));

        let expected = (w * h / 2) as f64;
        let mut cfg = config(true);
        cfg.quantiles.clear();
        cfg.band = 1;
        let continuous: f64 = run(&path, &cfg)
            .iter()
            .filter(|(k, _)| k.0 == 9)
            .map(|(_, a)| a.count)
            .sum();
        assert_eq!(continuous, expected, "continuous, ExtraSamples = {kind}");
        assert_eq!(
            categorical_total(&path, &cfg),
            expected,
            "categorical, ExtraSamples = {kind}"
        );
    }
}

fn band_totals(path: &Path, band: usize) -> (f64, f64) {
    let mut cfg = config(true);
    cfg.quantiles.clear();
    cfg.band = band;
    run(path, &cfg)
        .iter()
        .filter(|(k, _)| k.0 == 9)
        .fold((0.0, 0.0), |(n, s), (_, a)| (n + a.count, s + a.sum))
}

#[test]
fn unspecified_extra_samples_are_data_not_alpha() {
    // Uncompressed RGB plus one unspecified extra sample (e.g. NIR): the
    // `tiff` decoder drops such samples, so these chunks must be decoded
    // from the SamplesPerPixel layout instead.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rgbn.tif");
    let (w, h) = write_alpha_tiff(&path, &[0]);
    let reader = GeoTiffStreamReader::open(&path).unwrap();
    assert_eq!(reader.metadata.samples_per_pixel, 4);
    assert_eq!(reader.metadata.alpha_sample, None);

    let pixels = (w * h) as f64;
    assert_eq!(band_totals(&path, 3), (pixels, 11.0 * pixels));
    assert_eq!(band_totals(&path, 4), (pixels, 255.0 * pixels / 2.0));
}

#[test]
fn gray_with_unspecified_extra_samples_reads_every_band() {
    // GDAL's default layout for a 4-band Byte GeoTIFF: MINISBLACK with
    // three unspecified extra samples.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("gray4.tif");
    let (w, h) = (24u32, 16u32);
    let data: Vec<u8> = (0..w * h).flat_map(|_| [10u8, 20, 30, 40]).collect();
    let tags = Tags {
        extra_samples: Some(&[0, 0, 0]),
        ..Default::default()
    };
    write_tiff!(
        colortype::Gray8,
        &path,
        w,
        h,
        (-122.45, 37.80),
        &data[..],
        &tags
    );
    let reader = GeoTiffStreamReader::open(&path).unwrap();
    assert_eq!(reader.metadata.samples_per_pixel, 4);
    let pixels = (w * h) as f64;
    for (band, value) in [(1, 10.0), (2, 20.0), (3, 30.0), (4, 40.0)] {
        assert_eq!(
            band_totals(&path, band),
            (pixels, value * pixels),
            "band {band}"
        );
    }
}

#[test]
fn unknown_compression_is_never_read_as_raw_samples() {
    // Uncompressed bytes tagged with an unsupported codec (LZMA, 34925).
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lzma.tif");
    let tags = Tags {
        compression: Some(34925),
        ..Default::default()
    };
    write_tiff!(
        colortype::Gray16,
        &path,
        8,
        8,
        (-122.45, 37.80),
        &[7u16; 64][..],
        &tags
    );
    let reader = GeoTiffStreamReader::open(&path).unwrap();
    let mut cfg = config(true);
    cfg.quantiles.clear();
    let result =
        MultiScanHorizonStreamer::new(reader, &cfg).and_then(|mut s| s.fetch_next_batch(4096));
    assert!(result.is_err(), "unsupported compression was decoded");
}

#[test]
fn categorical_classes_are_not_scaled() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("classes.tif");
    let data = vec![42u16; 20 * 20];
    let xml = gdal_metadata(&[("scale", 0, 0.1), ("offset", 0, 3.0)]);
    let tags = Tags {
        gdal_metadata: Some(&xml),
        ..Default::default()
    };
    write_tiff!(
        colortype::Gray16,
        &path,
        20,
        20,
        (-122.45, 37.80),
        &data[..],
        &tags
    );
    let reader = GeoTiffStreamReader::open(&path).unwrap();
    let mut streamer = MultiCategoricalHorizonStreamer::new(reader, &config(true)).unwrap();
    let batch = streamer.fetch_next_batch(4096).unwrap();
    assert!(!batch.is_empty());
    for r in batch {
        assert_eq!(r.accumulator.majority().0, 42);
    }
}

#[test]
fn mosaic_tiles_use_their_own_calibration() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = (dir.path().join("a.tif"), dir.path().join("b.tif"));
    let data = vec![10u16; 50 * 50];
    let xml_b = gdal_metadata(&[("scale", 0, 2.0), ("offset", 0, 1.0)]);
    write_tiff!(
        colortype::Gray16,
        &a,
        50,
        50,
        (-122.50, 37.85),
        &data[..],
        &Tags::default()
    );
    let tags_b = Tags {
        gdal_metadata: Some(&xml_b),
        ..Default::default()
    };
    write_tiff!(
        colortype::Gray16,
        &b,
        50,
        50,
        (-122.45, 37.85),
        &data[..],
        &tags_b
    );

    let mosaic = Arc::new(MosaicReader::open(&[a, b], None, None, OverlapRule::Cutline).unwrap());
    let mut cfg = config(true);
    cfg.quantiles.clear();
    cfg.resolutions = vec![9];
    let cells = drain(MultiScanHorizonStreamer::new_mosaic(mosaic, &cfg).unwrap());
    let count: f64 = cells.values().map(|a| a.count).sum();
    let sum: f64 = cells.values().map(|a| a.sum).sum();
    assert_eq!(count, 5000.0);
    assert!(
        (sum - (2500.0 * 10.0 + 2500.0 * 21.0)).abs() < 1e-6,
        "{sum}"
    );
    for acc in cells.values() {
        assert!(acc.min >= 10.0 && acc.max <= 21.0);
    }
}

#[test]
fn malformed_calibration_metadata_is_rejected_in_all_modes() {
    let dir = tempfile::tempdir().unwrap();
    for (name, xml) in [
        ("nan", gdal_metadata(&[("scale", 0, f64::NAN)])),
        ("zero", gdal_metadata(&[("scale", 0, 0.0)])),
        (
            "infinite_offset",
            gdal_metadata(&[("offset", 0, f64::INFINITY)]),
        ),
        (
            "non_numeric_scale",
            "<GDALMetadata><Item sample=\"0\" role=\"scale\">abc</Item></GDALMetadata>".into(),
        ),
        ("band", gdal_metadata(&[("offset", 4, 1.0)])),
    ] {
        let path = dir.path().join(format!("{name}.tif"));
        let tags = Tags {
            gdal_metadata: Some(&xml),
            ..Default::default()
        };
        write_tiff!(
            colortype::Gray16,
            &path,
            4,
            4,
            (-122.45, 37.80),
            &[1u16; 16][..],
            &tags
        );
        let error = GeoTiffStreamReader::open(&path).err().expect(name);
        assert!(matches!(error, DggsStreamError::InvalidMetadata(_)));
        for apply_scale_offset in [true, false] {
            let cfg = config(apply_scale_offset);
            let paths = [path.clone()];
            let continuous = ContinuousBatchReader::open(&paths, &cfg, None, 4096, None);
            let categorical = CategoricalBatchReader::open(
                &paths,
                &cfg,
                CategoricalFormat::Wide,
                None,
                4096,
                None,
            );
            for error in [continuous.err(), categorical.err()] {
                let error = error.unwrap_or_else(|| {
                    panic!("{name} accepted with apply_scale_offset={apply_scale_offset}")
                });
                assert!(
                    matches!(&error, DggsStreamError::InvalidMetadata(message) if message.contains("GDAL_METADATA")),
                    "{name} with apply_scale_offset={apply_scale_offset}: {error}"
                );
            }
        }
    }
}

#[test]
fn calibration_overflow_drops_only_nonfinite_physical_values() {
    use dggs_stream_core::aggregator::sampling::SamplingPattern;

    let dir = tempfile::tempdir().unwrap();
    for (name, scale, offset, values, expected) in [
        ("multiply", 1e308, 0.0, [1e-308, 2.0], 1.0),
        ("add", 1.0, 1e308, [-1e308, 1e308], 0.0),
    ] {
        let path = dir.path().join(format!("overflow_{name}.tif"));
        let xml = gdal_metadata(&[("scale", 0, scale), ("offset", 0, offset)]);
        let tags = Tags {
            gdal_metadata: Some(&xml),
            ..Default::default()
        };
        let data: Vec<f64> = (0..128).map(|i| values[i % 2]).collect();
        write_tiff!(
            colortype::Gray64Float,
            &path,
            128,
            1,
            (-122.45, 37.80),
            &data[..],
            &tags
        );
        for sampling in [SamplingPattern::center(), SamplingPattern::rgss()] {
            for quantiles in [false, true] {
                let mut cfg = config(true);
                cfg.resolutions = vec![0, 9];
                cfg.sampling = sampling.clone();
                if !quantiles {
                    cfg.quantiles.clear();
                }
                let cells = run(&path, &cfg);
                for resolution in [0, 9] {
                    let count: f64 = cells
                        .iter()
                        .filter(|(k, _)| k.0 == resolution)
                        .map(|(_, acc)| acc.count)
                        .sum();
                    assert_eq!(count, 64.0, "{name}, res {resolution}");
                }
                for acc in cells.values() {
                    assert!((acc.mean() - expected).abs() < 1e-12);
                    assert!(acc.min.is_finite() && acc.max.is_finite());
                    assert!(acc.m2.is_finite());
                    if quantiles {
                        assert!((acc.quantile(0.5) - expected).abs() < 1e-12);
                    }
                }
            }
        }
    }
}

#[test]
fn interleaved_calibration_and_spectral_overflow_are_filtered() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("spectral_overflow.tif");
    let xml = gdal_metadata(&[("scale", 0, 1e308), ("scale", 1, 1e308)]);
    let tags = Tags {
        gdal_metadata: Some(&xml),
        extra_samples: Some(&[0]),
        ..Default::default()
    };
    // Valid ratio, calibration overflow, denominator overflow, numerator overflow.
    let data: Vec<f64> = (0..32)
        .flat_map(|_| [0.75, 0.25, 2.0, 0.25, 1.0, 1.0, -1.0, 1.0])
        .collect();
    write_tiff!(
        colortype::Gray64Float,
        &path,
        128,
        1,
        (-122.45, 37.80),
        &data[..],
        &tags
    );
    let mut cfg = config(true);
    cfg.resolutions = vec![9];
    for formula in [
        SpectralFormula::Ndvi {
            nir_band: 1,
            red_band: 2,
        },
        SpectralFormula::Ndwi {
            green_band: 1,
            nir_band: 2,
        },
        SpectralFormula::Nbr {
            nir_band: 1,
            swir_band: 2,
        },
    ] {
        cfg.spectral_formula = Some(formula);
        let cells = run(&path, &cfg);
        assert_eq!(cells.values().map(|a| a.count).sum::<f64>(), 32.0);
        for acc in cells.values() {
            assert!((acc.mean() - 0.5).abs() < 1e-12);
            assert!((acc.quantile(0.5) - 0.5).abs() < 1e-12);
        }
    }
}

#[test]
fn single_pass_band_statistics_match_independent_scans() {
    use dggs_stream_core::aggregator::multi_horizon::multiband::{Bands, MultiBandStreamer};
    use dggs_stream_core::aggregator::output_policy::NodataPolicy;
    use dggs_stream_core::aggregator::sampling::SamplingPattern;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("calibrated-rgba.tif");
    let xml = gdal_metadata(&[("scale", 2, 2.0), ("offset", 2, -10.0)]);
    let tags = Tags {
        extra_samples: Some(&[2]),
        gdal_metadata: Some(&xml),
        gdal_nodata: Some("250"),
        ..Default::default()
    };
    let (w, h) = (24, 16);
    let data: Vec<u8> = (0..w * h)
        .flat_map(|i| {
            [
                if i % w < 10 { 250 } else { (i % 41) as u8 },
                19,
                (i % 55) as u8,
                if i % w > 17 { 0 } else { 255 },
            ]
        })
        .collect();
    write_tiff!(
        colortype::RGB8,
        &path,
        w,
        h,
        (-122.45, 37.80),
        &data[..],
        &tags
    );
    let reader = GeoTiffStreamReader::open(&path).unwrap();
    for bands in [&[][..], &[0], &[1, 1], &[5]] {
        assert!(MultiBandStreamer::new(
            reader.clone(),
            &MultiResolutionConfig::default(),
            Bands::Selected(bands)
        )
        .is_err());
    }

    for (selection, ids, policy) in [
        (Bands::All, vec![1, 2, 3, 4], NodataPolicy::Omit),
        (Bands::Selected(&[3, 1]), vec![3, 1], NodataPolicy::Emit),
    ] {
        let cfg = MultiResolutionConfig {
            resolutions: vec![8, 10],
            sampling: SamplingPattern::rgss(),
            nodata_policy: policy,
            quantiles: vec![QuantileTarget::Percentile(0.5, "p50".into())],
            ..Default::default()
        };
        let profile = dggs_stream_core::run_profile::RunProfile::new();
        let scan_config = MultiResolutionConfig {
            profile: Some(profile.clone()),
            aggregation_budget_bytes: 512 * 1024,
            ..cfg.clone()
        };
        let mut stream = MultiBandStreamer::new(reader.clone(), &scan_config, selection).unwrap();
        let expected: Vec<_> = ids
            .iter()
            .map(|&band| {
                run(
                    &path,
                    &MultiResolutionConfig {
                        band,
                        ..cfg.clone()
                    },
                )
            })
            .collect();
        let mut keys: std::collections::HashSet<_> =
            expected.iter().flat_map(|m| m.keys().copied()).collect();
        loop {
            let rows = stream.fetch_next_batch(7).unwrap();
            if rows.is_empty() {
                break;
            }
            for r in rows {
                let key = (r.resolution, r.cell_id);
                assert!(keys.remove(&key));
                assert_eq!(r.statistics.len(), ids.len());
                for (actual, reference) in r.statistics.iter().zip(&expected) {
                    let Some(want) = reference.get(&key) else {
                        assert_eq!(actual.count, 0.0);
                        continue;
                    };
                    for (a, b) in [
                        (actual.count, want.count),
                        (actual.sum, want.sum),
                        (actual.sum_w2, want.sum_w2),
                        (actual.m2, want.m2),
                    ] {
                        assert!((a - b).abs() < 1e-8);
                    }
                    assert_eq!((actual.min, actual.max), (want.min, want.max));
                    if want.count > 0.0 {
                        assert_eq!(actual.quantile(0.5), want.quantile(0.5));
                    }
                }
            }
        }
        assert!(keys.is_empty());
        drop(stream);
        assert_eq!(
            profile.report().chunks,
            u64::from(reader.chunk_layout.total_chunks)
        );
    }
}

#[test]
fn multi_band_scan_honors_internal_mask_and_spills() {
    use dggs_stream_core::aggregator::multi_horizon::multiband::{Bands, MultiBandStreamer};
    use dggs_stream_core::aggregator::NodataPolicy;
    use dggs_stream_core::run_profile::RunProfile;

    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/internal-mask.tif");
    for policy in [NodataPolicy::Omit, NodataPolicy::Emit] {
        let mut cfg = MultiResolutionConfig::single(12).with_transfer(TransferMode::AssignCenters);
        cfg.nodata_policy = policy;
        let mut expected = run(&path, &cfg);
        if policy == NodataPolicy::Emit {
            assert!(expected.values().any(|a| a.count == 0.0));
        }
        let profile = RunProfile::new();
        cfg.profile = Some(profile.clone());
        cfg.aggregation_budget_bytes = 64 * 1024;
        let reader = GeoTiffStreamReader::open(&path).unwrap();
        let mut stream = MultiBandStreamer::new(reader, &cfg, Bands::All).unwrap();
        loop {
            let rows = stream.fetch_next_batch(11).unwrap();
            if rows.is_empty() {
                break;
            }
            for r in rows {
                let want = expected.remove(&(r.resolution, r.cell_id)).unwrap();
                let a = &r.statistics[0];
                assert_eq!((a.count, a.sum), (want.count, want.sum));
            }
        }
        drop(stream);
        assert!(expected.is_empty());
        assert!(profile.report().spill_runs > 0);
    }
}

#[test]
fn dropping_multiband_scan_announces_work_done() {
    use dggs_stream_core::aggregator::multi_horizon::multiband::{Bands, MultiBandStreamer};
    use dggs_stream_core::run_profile::{last_report, RunProfile};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rgba.tif");
    write_alpha_tiff(&path, &[2]);
    let profile = RunProfile::announcing();
    let mut config = MultiResolutionConfig::single(11);
    config.profile = Some(profile.clone());
    let mut scan = MultiBandStreamer::new(
        GeoTiffStreamReader::open(path).unwrap(),
        &config,
        Bands::All,
    )
    .unwrap();
    assert_eq!(scan.fetch_next_batch(1).unwrap().len(), 1);
    drop(scan);
    let announced = last_report().expect("early drop must publish the announcing profile");
    assert!(announced.windows > 0);
    assert_eq!(announced.windows, profile.report().windows);
    assert_eq!(announced.pixels_read, profile.report().pixels_read);
}

#[test]
fn twelve_band_layouts_match_independent_calibrated_scans() {
    use dggs_stream_core::aggregator::multi_horizon::multiband::{Bands, MultiBandStreamer};
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let chunky = fixtures.join("multiband-12-interleaved.tif");
    let cfg = MultiResolutionConfig::single(12).with_transfer(TransferMode::AssignCenters);
    let expected = [3, 1].map(|band| {
        run(
            &chunky,
            &MultiResolutionConfig {
                band,
                ..cfg.clone()
            },
        )
    });
    // Distinct NoData regions in bands 3 and 1; the first seven columns have zero alpha.
    for (reference, count) in expected.iter().zip([84 * 103, 85 * 103]) {
        assert_eq!(
            reference.values().map(|a| a.count).sum::<f64>(),
            f64::from(count)
        );
    }
    for layout in ["interleaved", "planar"] {
        let path = fixtures.join(format!("multiband-12-{layout}.tif"));
        let reader = GeoTiffStreamReader::open(&path).unwrap();
        assert_eq!(reader.metadata.alpha_sample, Some(11));
        assert_eq!(reader.metadata.band_scaling(3).scale, 0.5);
        assert_eq!(reader.metadata.band_scaling(1).offset, -10.0);
        let mut scan = MultiBandStreamer::new(reader, &cfg, Bands::Selected(&[3, 1])).unwrap();
        let mut keys: std::collections::HashSet<_> =
            expected.iter().flat_map(|m| m.keys().copied()).collect();
        loop {
            let rows = scan.fetch_next_batch(64).unwrap();
            if rows.is_empty() {
                break;
            }
            for row in rows {
                let key = (row.resolution, row.cell_id);
                assert!(keys.remove(&key));
                for (stat, reference) in row.statistics.iter().zip(&expected) {
                    if let Some(want) = reference.get(&key) {
                        assert_eq!(
                            (stat.sum, stat.count, stat.min, stat.max),
                            (want.sum, want.count, want.min, want.max)
                        );
                    } else {
                        assert_eq!(stat.count, 0.0);
                    }
                }
            }
        }
        assert!(keys.is_empty());
    }
}

#[test]
fn sparse_planar_band_has_no_observations_under_nodata_overrides() {
    use dggs_stream_core::aggregator::multi_horizon::multiband::{Bands, MultiBandStreamer};
    use std::sync::Arc;

    let file = tempfile::NamedTempFile::new().unwrap();
    crate::codecs::write_planar_geotiff(file.path(), 32, 32, 4);
    let mut reader = GeoTiffStreamReader::open(file.path()).unwrap();
    // In this one-strip-per-plane fixture band 1 is unallocated and band 3 stores 90.
    let info = Arc::make_mut(reader.chunk_info.as_mut().unwrap());
    Arc::make_mut(&mut info.chunk_offsets)[0] = 0;
    Arc::make_mut(&mut info.chunk_bytes)[0] = 0;
    for (stored, override_value) in [(None, None), (Some(250.), Some(249.))] {
        reader.metadata.nodata = stored;
        let cfg = MultiResolutionConfig {
            custom_nodata: override_value,
            transfer: TransferMode::AssignCenters,
            ..MultiResolutionConfig::single(8)
        };
        let mut scan =
            MultiBandStreamer::new(reader.clone(), &cfg, Bands::Selected(&[3, 1])).unwrap();
        let mut count = 0.;
        loop {
            let rows = scan.fetch_next_batch(100).unwrap();
            if rows.is_empty() {
                break;
            }
            for row in rows {
                assert_eq!(row.statistics[0].mean(), 90.);
                count += row.statistics[0].count;
                assert_eq!(row.statistics[1].count, 0.);
            }
        }
        assert_eq!(count, 1024.);
        let absent = MultiScanHorizonStreamer::new(reader.clone(), &cfg).unwrap();
        assert!(drain(absent).is_empty());
    }
}

#[test]
fn multiband_overlay_matches_masked_single_band_scans() {
    use dggs_stream_core::aggregator::multi_horizon::multiband::{Bands, MultiBandStreamer};
    use dggs_stream_core::transfer::TransferMode;

    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    for layout in ["interleaved", "planar"] {
        let path = fixtures.join(format!("multiband-12-{layout}.tif"));
        for (weighted, mass_preserve, threshold) in [
            (true, false, None),
            (false, false, None),
            (true, false, Some(0.5)),
            (true, true, Some(1.0)),
        ] {
            let cfg = MultiResolutionConfig {
                transfer: TransferMode::Overlay {
                    weighted,
                    mass_preserve,
                },
                valid_coverage_threshold: threshold,
                quantiles: vec![QuantileTarget::Percentile(0.5, "p50".into())],
                ..MultiResolutionConfig::single(11)
            };
            let single_profile = dggs_stream_core::run_profile::RunProfile::new();
            let expected = [3, 1].map(|band| {
                run(
                    &path,
                    &MultiResolutionConfig {
                        profile: Some(single_profile.clone()),
                        band,
                        ..cfg.clone()
                    },
                )
            });
            let mut keys: std::collections::HashSet<_> =
                expected.iter().flat_map(|m| m.keys().copied()).collect();
            assert!(!keys.is_empty());
            if threshold == Some(0.5) {
                assert!(keys
                    .iter()
                    .any(|k| expected[0].contains_key(k) != expected[1].contains_key(k)));
            }
            let wide_profile = dggs_stream_core::run_profile::RunProfile::new();
            let cfg = MultiResolutionConfig {
                profile: Some(wide_profile.clone()),
                ..cfg
            };
            let reader = GeoTiffStreamReader::open(&path).unwrap();
            // A planar scan reads both selected planes plus alpha. An interleaved
            // scan reads one physical chunk containing all three samples.
            let expected_chunks = u64::from(reader.chunk_layout.total_chunks)
                * if layout == "planar" { 3 } else { 1 };
            let mut scan = MultiBandStreamer::new(reader, &cfg, Bands::Selected(&[3, 1])).unwrap();
            let mut totals = [0.0; 2];
            loop {
                let rows = scan.fetch_next_batch(13).unwrap();
                if rows.is_empty() {
                    break;
                }
                for row in rows {
                    let key = (row.resolution, row.cell_id);
                    assert!(keys.remove(&key));
                    for (slot, stats) in row.statistics.iter().enumerate() {
                        if let Some(want) = expected[slot].get(&key) {
                            assert_eq!(
                                (
                                    stats.count,
                                    stats.sum,
                                    stats.min,
                                    stats.max,
                                    stats.quantile(0.5)
                                ),
                                (want.count, want.sum, want.min, want.max, want.quantile(0.5))
                            );
                            totals[slot] += stats.sum;
                        } else {
                            assert_eq!(stats.count, 0.0);
                        }
                    }
                }
            }
            assert!(keys.is_empty());
            let wide = wide_profile.report();
            let separate = single_profile.report();
            assert_eq!(wide.chunks, expected_chunks);
            assert_eq!(wide.windows * 2, separate.windows);
            assert!(wide.cells > 0);
            assert!(
                wide.samples_indexed > 0,
                "overlay scans count indexed samples"
            );
            if mass_preserve {
                for (slot, band) in [3, 1].into_iter().enumerate() {
                    let source: f64 = run(
                        &path,
                        &MultiResolutionConfig {
                            band,
                            ..MultiResolutionConfig::single(11)
                        },
                    )
                    .values()
                    .map(|a| a.sum)
                    .sum();
                    assert!((totals[slot] - source).abs() < source.abs() * 1e-10);
                }
            }
        }
    }
}

/// Cells of every ground-area scan of `path` (continuous, then categorical; by centers,
/// then by overlay) as `(cell, [pixel count, area, area-weighted sum or class-1 area])`.
fn ground_area_cells(
    path: &Path,
    valid_coverage_threshold: Option<f64>,
) -> Vec<std::collections::BTreeMap<u64, [f64; 3]>> {
    use dggs_stream_core::aggregator::multi_horizon::{
        area_categorical::scan_ground_area_categorical, area_continuous::scan_ground_area,
    };
    use dggs_stream_core::transfer::{
        scan_ground_area_categorical_overlay, scan_ground_area_overlay,
    };

    let open = || GeoTiffStreamReader::open(path).unwrap();
    let mut centers = MultiResolutionConfig::single(9);
    centers.transfer = TransferMode::AssignCenters;
    let mut overlay = MultiResolutionConfig::single(9);
    overlay.transfer = TransferMode::OVERLAY;
    overlay.valid_coverage_threshold = valid_coverage_threshold;
    let mut out = vec![std::collections::BTreeMap::new(); 4];
    let mut stream = scan_ground_area(open(), &centers).unwrap();
    while !stream.is_finished() {
        for r in stream.fetch_next_batch(64).unwrap() {
            let a = &r.accumulator;
            let row = [a.pixel_count(), a.retained_area_m2(), a.area_weighted_sum()];
            out[0].insert(r.cell_id, row);
        }
    }
    let mut stream = scan_ground_area_categorical(open(), &centers).unwrap();
    while !stream.is_finished() {
        for r in stream.fetch_next_batch(64).unwrap() {
            let a = &r.accumulator;
            let class = a.class_areas().get_class_count(1);
            out[1].insert(r.cell_id, [a.pixel_count(), a.retained_area_m2(), class]);
        }
    }
    for row in scan_ground_area_overlay(open(), &overlay).unwrap() {
        let (_, id, a) = row.unwrap();
        let row = [a.pixel_count(), a.retained_area_m2(), a.area_weighted_sum()];
        out[2].insert(id, row);
    }
    for row in scan_ground_area_categorical_overlay(open(), &overlay).unwrap() {
        let (_, id, a) = row.unwrap();
        let class = a.class_areas().get_class_count(1);
        out[3].insert(id, [a.pixel_count(), a.retained_area_m2(), class]);
    }
    out
}

#[test]
fn ground_area_scans_treat_zero_alpha_as_nodata() {
    let dir = tempfile::tempdir().unwrap();
    let (w, h) = (40u32, 30u32);
    let hidden = |c: u32, r: u32| c < 9 || (c + 3 * r).is_multiple_of(7);
    let class = |c: u32, r: u32| 1 + ((c / 4 + r / 3) % 3) as u8;
    let pixels = || (0..h).flat_map(|r| (0..w).map(move |c| (c, r)));
    // Transparent pixels hold a value no visible pixel has, so counting one shows.
    let with_alpha: Vec<u8> = pixels()
        .flat_map(|(c, r)| {
            if hidden(c, r) {
                [200, 0]
            } else {
                [class(c, r), 255]
            }
        })
        .collect();
    let with_nodata: Vec<u8> = pixels()
        .map(|(c, r)| if hidden(c, r) { 0 } else { class(c, r) })
        .collect();
    let (alpha, nodata) = (dir.path().join("alpha.tif"), dir.path().join("nodata.tif"));
    let origin = (-122.45, 37.80);
    let tags = Tags {
        extra_samples: Some(&[2]),
        ..Default::default()
    };
    write_tiff!(
        colortype::Gray8,
        &alpha,
        w,
        h,
        origin,
        &with_alpha[..],
        &tags
    );
    let tags = Tags {
        gdal_nodata: Some("0"),
        ..Default::default()
    };
    write_tiff!(
        colortype::Gray8,
        &nodata,
        w,
        h,
        origin,
        &with_nodata[..],
        &tags
    );
    let meta = GeoTiffStreamReader::open(&alpha).unwrap().metadata;
    assert_eq!((meta.samples_per_pixel, meta.alpha_sample), (2, Some(1)));

    // A threshold compares valid area with covered area, which includes hidden pixels.
    let mut kept = Vec::new();
    for threshold in [None, Some(0.8)] {
        let actual = ground_area_cells(&alpha, threshold);
        let expected = ground_area_cells(&nodata, threshold);
        for (scan, (a, b)) in actual.iter().zip(&expected).enumerate() {
            assert!(!b.is_empty(), "scan {scan}");
            assert!(a.keys().eq(b.keys()), "scan {scan}, {threshold:?}");
            for (id, row) in a {
                for (x, y) in row.iter().zip(&b[id]) {
                    assert!((x - y).abs() <= 1e-9 * y.abs(), "scan {scan} {id:x}");
                }
            }
        }
        kept.push(actual[2].len());
    }
    assert!(kept[1] < kept[0], "the threshold dropped no cell: {kept:?}");
}

#[test]
fn ground_area_scans_refuse_several_bands_with_alpha() {
    use dggs_stream_core::aggregator::multi_horizon::area_continuous::scan_ground_area;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rgba.tif");
    write_alpha_tiff(&path, &[2]);
    let config = MultiResolutionConfig::single(9);
    let err = scan_ground_area(GeoTiffStreamReader::open(&path).unwrap(), &config)
        .err()
        .unwrap();
    assert!(err.to_string().contains("single-band"), "{err}");
}
