//! Valid samples dropped by failed or out-of-domain coordinate transforms
//! are counted, so missing pixels are visible instead of silent.

use crate::helpers::create_constant_f32_geotiff;
use dggs_stream_core::aggregator::multi_horizon::{
    MultiCategoricalHorizonStreamer, MultiResolutionConfig, MultiScanHorizonStreamer,
};
use dggs_stream_core::aggregator::sampling::SamplingPattern;
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
use dggs_stream_core::transfer::TransferMode;
use std::path::Path;

fn config(sampling: SamplingPattern, bbox: Option<[f64; 4]>) -> MultiResolutionConfig {
    MultiResolutionConfig {
        resolutions: vec![3],
        sampling,
        bbox,
        transfer: TransferMode::AssignCenters,
        ..Default::default()
    }
}

/// (transform failures, total sample weight at the configured resolution).
fn continuous(path: &Path, cfg: &MultiResolutionConfig) -> (u64, f64) {
    let reader = GeoTiffStreamReader::open(path).unwrap();
    let mut streamer = MultiScanHorizonStreamer::new(reader, cfg).unwrap();
    let mut weight = 0.0;
    loop {
        let batch = streamer.fetch_next_batch(4096).unwrap();
        if batch.is_empty() {
            return (streamer.transform_failures(), weight);
        }
        weight += batch.iter().map(|r| r.accumulator.count).sum::<f64>();
    }
}

fn categorical(path: &Path, cfg: &MultiResolutionConfig) -> u64 {
    let reader = GeoTiffStreamReader::open(path).unwrap();
    let mut streamer = MultiCategoricalHorizonStreamer::new(reader, cfg).unwrap();
    while !streamer.fetch_next_batch(4096).unwrap().is_empty() {}
    streamer.transform_failures()
}

#[test]
fn samples_beyond_the_pole_are_counted() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("past_pole.tif");
    // 10 x 20 one-degree pixels from 95N: the top 5 rows (95N..90N) lie
    // beyond the pole and have no valid H3 cell.
    create_constant_f32_geotiff(&path, 10, 20, 0.0, 95.0, 1.0, 3.0);

    let (failures, weight) = continuous(&path, &config(SamplingPattern::center(), None));
    assert_eq!(failures, 50);
    assert_eq!(weight, 150.0);
    assert_eq!(
        categorical(&path, &config(SamplingPattern::center(), None)),
        50
    );

    // Supersampling counts sample points, not pixels.
    let (failures, _) = continuous(&path, &config(SamplingPattern::rgss(), None));
    assert_eq!(failures, 5 * 10 * 4);
}

#[test]
fn valid_rasters_and_bbox_exclusions_report_no_failures() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("valid.tif");
    create_constant_f32_geotiff(&path, 10, 20, 0.0, 60.0, 1.0, 3.0);
    let (failures, weight) = continuous(&path, &config(SamplingPattern::center(), None));
    assert_eq!((failures, weight), (0, 200.0));

    // Pixels outside a bbox are excluded on purpose, not by a failure.
    let bbox = Some([0.0, 45.0, 10.0, 60.0]);
    let (failures, weight) = continuous(&path, &config(SamplingPattern::center(), bbox));
    assert_eq!(failures, 0);
    assert!(weight < 200.0);
}

#[test]
fn failed_inverse_projections_are_counted() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("laea.tif");
    // Spherical Lambert azimuthal equal-area has no inverse beyond 2R
    // (~12,756 km) from the centre. Pixel centres sit at x = 1, 3, ..., 15 Mm
    // and |y| <= 1.5 Mm, so the columns at 13 and 15 Mm fail.
    create_constant_f32_geotiff(&path, 8, 4, 0.0, 2_000_000.0, 2_000_000.0, 3.0);
    let mut cfg = config(SamplingPattern::center(), None);
    cfg.custom_crs = Some("+proj=laea +lat_0=0 +lon_0=0 +R=6378137 +units=m".into());
    let (failures, weight) = continuous(&path, &cfg);
    assert_eq!(
        failures + weight as u64,
        32,
        "every valid pixel is kept or counted"
    );
    assert_eq!(failures, 2 * 4);
}

#[test]
fn batch_readers_report_transform_failures() {
    use dggs_stream_core::columnar::{
        CategoricalBatchReader, CategoricalFormat, ContinuousBatchReader,
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("past_pole.tif");
    create_constant_f32_geotiff(&path, 10, 20, 0.0, 95.0, 1.0, 3.0);
    let cfg = config(SamplingPattern::center(), None);
    let paths = [path];

    let mut reader = ContinuousBatchReader::open(&paths, &cfg, None, 64, None).unwrap();
    for batch in &mut reader {
        batch.unwrap();
    }
    assert_eq!(reader.transform_failures(), 50);

    let mut reader =
        CategoricalBatchReader::open(&paths, &cfg, CategoricalFormat::Wide, None, 64, None)
            .unwrap();
    for batch in &mut reader {
        batch.unwrap();
    }
    assert_eq!(reader.transform_failures(), 50);
}

#[test]
fn exporters_report_through_the_shared_counter() {
    use dggs_stream_core::parquet::{ParquetExportConfig, ParquetWriter};
    use dggs_stream_core::pmtiles::PmtilesTiler;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("past_pole.tif");
    create_constant_f32_geotiff(&path, 10, 20, 0.0, 95.0, 1.0, 3.0);

    let counter = Arc::new(AtomicU64::new(0));
    let mut cfg = config(SamplingPattern::center(), None);
    cfg.transform_failure_counter = Some(Arc::clone(&counter));
    ParquetWriter::process_raster_source_to_parquet(
        &path,
        dir.path().join("out.parquet"),
        cfg.clone(),
        ParquetExportConfig::default(),
    )
    .unwrap();
    assert_eq!(counter.swap(0, Ordering::Relaxed), 50);

    PmtilesTiler::process_raster_source_to_pmtiles(&path, dir.path().join("out.pmtiles"), cfg)
        .unwrap();
    assert_eq!(counter.load(Ordering::Relaxed), 50);
}

#[test]
fn strict_mode_fails_the_stream_instead_of_dropping_samples() {
    use dggs_stream_core::columnar::{
        CategoricalBatchReader, CategoricalFormat, ContinuousBatchReader,
    };
    use dggs_stream_core::error::DggsStreamError;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("past_pole.tif");
    create_constant_f32_geotiff(&path, 10, 20, 0.0, 95.0, 1.0, 3.0);
    let mut cfg = config(SamplingPattern::center(), None).with_transfer(TransferMode::Auto);
    cfg.strict_transforms = true;

    let reader = GeoTiffStreamReader::open(&path).unwrap();
    let mut streamer = MultiScanHorizonStreamer::new(reader, &cfg).unwrap();
    let err = loop {
        match streamer.fetch_next_batch(4096) {
            Ok(batch) => assert!(!batch.is_empty(), "strict stream ended without failing"),
            Err(e) => break e,
        }
    };
    assert!(
        matches!(err, DggsStreamError::TransformFailures(n) if n > 0),
        "{err}"
    );
    // The failure is latched: later reads fail too rather than looking like EOF.
    let again = streamer.fetch_next_batch(4096).unwrap_err().to_string();
    assert!(again.contains("strict_transforms"), "{again}");

    let paths = [path];
    let first_err = |mut it: Box<dyn Iterator<Item = dggs_stream_core::error::Result<_>>>| {
        it.find_map(
            |b: dggs_stream_core::error::Result<dggs_stream_core::columnar::RecordBatch>| b.err(),
        )
        .map(|e| e.to_string())
    };
    let msg = first_err(Box::new(
        ContinuousBatchReader::open(&paths, &cfg, None, 64, None).unwrap(),
    ))
    .expect("continuous reader must fail");
    assert!(msg.contains("strict_transforms"), "{msg}");
    let msg = first_err(Box::new(
        CategoricalBatchReader::open(&paths, &cfg, CategoricalFormat::Long, None, 64, None)
            .unwrap(),
    ))
    .expect("categorical reader must fail");
    assert!(msg.contains("strict_transforms"), "{msg}");
}

#[test]
fn strict_mode_accepts_rasters_without_failures() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("valid.tif");
    create_constant_f32_geotiff(&path, 10, 20, 0.0, 60.0, 1.0, 3.0);
    let mut cfg = config(SamplingPattern::center(), None).with_transfer(TransferMode::Auto);
    cfg.strict_transforms = true;
    assert_eq!(continuous(&path, &cfg), (0, 200.0));
}

#[test]
fn overview_preview_keeps_native_image_when_the_tile_centre_is_outside_the_projection() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("laea-wide.tif");
    // Spherical Lambert azimuthal equal-area has no inverse beyond ~12.76 Mm
    // from the centre. These 4 Mm pixels put the raster's centre at x = 16 Mm
    // while the leftmost columns remain valid.
    create_constant_f32_geotiff(&path, 8, 4, 0.0, 4_000_000.0, 4_000_000.0, 3.0);
    let mut cfg = config(SamplingPattern::center(), None);
    cfg.custom_crs = Some("+proj=laea +lat_0=0 +lon_0=0 +R=6378137 +units=m".into());
    let (_, native_weight) = continuous(&path, &cfg);
    assert!(native_weight > 0.0);
    cfg.auto_overview = true;
    let (_, preview_weight) = continuous(&path, &cfg);
    assert_eq!(preview_weight, native_weight);
}
