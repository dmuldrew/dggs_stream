//! Streaming correctness, memory bounds, and conservation regression tests.
//!
//! Evaluates streaming throughput baselines, memory bounds, multi-resolution scaling,
//! categorical aggregation efficiency, and sub-pixel super-sampling conservation.

use crate::helpers;

use std::time::Instant;
use tempfile::NamedTempFile;

use dggs_stream_core::aggregator::multi_horizon::{
    MultiCategoricalHorizonStreamer, MultiResolutionConfig, MultiScanHorizonStreamer,
};
use dggs_stream_core::aggregator::sampling::SamplingPattern;
use dggs_stream_core::raster::GeoTiffStreamReader;
use dggs_stream_core::transfer::TransferMode;

/// Helper to generate synthetic floating point test GeoTIFF
fn create_benchmark_geotiff(
    width: u32,
    height: u32,
    base_val: f32,
) -> (NamedTempFile, std::path::PathBuf) {
    helpers::TestGeoTiffBuilder::new(width, height)
        .origin(-122.45, 37.85)
        .pixel_size(0.0005)
        .create_f32_tempfile(|col, row| base_val + (row as f32 * 0.1) + (col as f32 * 0.05))
}

#[test]
fn test_streaming_throughput_and_memory_bounding() {
    let width = 512u32;
    let height = 512u32;
    let total_pixels = (width * height) as f64;
    let (_tmp, path) = create_benchmark_geotiff(width, height, 100.0);

    let reader = GeoTiffStreamReader::open(&path).unwrap();
    let config = MultiResolutionConfig::single(8).with_transfer(TransferMode::AssignCenters);

    let start = Instant::now();
    let mut streamer = MultiScanHorizonStreamer::new(reader, &config).unwrap();

    let mut accumulated_pixels = 0.0;
    let mut total_batches = 0;
    let mut total_cells = 0;

    loop {
        let batch = streamer.fetch_next_batch(64).unwrap();
        if batch.is_empty() {
            break;
        }
        total_batches += 1;
        for rec in batch {
            let acc = rec.accumulator;
            total_cells += 1;
            accumulated_pixels += acc.count;
            assert!(acc.mean() >= 100.0);
            assert!(acc.min >= 100.0);
            assert!(acc.max >= 100.0);
        }
    }

    let elapsed = start.elapsed();
    let throughput_mpps = (total_pixels / elapsed.as_secs_f64()) / 1_000_000.0;

    println!(
        "Continuous Streamer: 512x512 (262,144 px) -> {} cells across {} batches in {:.2?} ({:.2} Mpx/sec)",
        total_cells, total_batches, elapsed, throughput_mpps
    );

    assert_eq!(accumulated_pixels, total_pixels);
    assert!(total_cells > 0);
    assert!(total_batches > 1);
}

#[test]
fn test_multi_resolution_conservation_and_scaling() {
    let width = 256u32;
    let height = 256u32;
    let expected_pixels = (width * height) as f64;
    let (_tmp, path) = create_benchmark_geotiff(width, height, 50.0);

    // Test across resolutions 6 (coarse), 7 (medium), 8 (fine), 9 (high-res)
    let resolutions = [6u8, 7, 8, 9];
    let mut cell_counts = Vec::new();

    for &res in &resolutions {
        let reader = GeoTiffStreamReader::open(&path).unwrap();
        let config = MultiResolutionConfig::single(res).with_transfer(TransferMode::AssignCenters);

        let start = Instant::now();
        let mut streamer = MultiScanHorizonStreamer::new(reader, &config).unwrap();
        let mut res_pixels = 0.0;
        let mut res_cells = 0;

        loop {
            let batch = streamer.fetch_next_batch(32).unwrap();
            if batch.is_empty() {
                break;
            }
            for rec in batch {
                let acc = rec.accumulator;
                res_cells += 1;
                res_pixels += acc.count;
            }
        }
        let elapsed = start.elapsed();

        assert_eq!(
            res_pixels, expected_pixels,
            "Pixel conservation failed at H3 resolution {}",
            res
        );
        cell_counts.push(res_cells);

        println!(
            "Resolution {}: {} cells, conserved {:.0} pixels in {:.2?}",
            res, res_cells, res_pixels, elapsed
        );
    }

    // Finer resolution should produce monotonically more cells for the same spatial extent
    for i in 1..cell_counts.len() {
        assert!(
            cell_counts[i] >= cell_counts[i - 1],
            "Cell count should increase with resolution: res {} ({}) < res {} ({})",
            resolutions[i],
            cell_counts[i],
            resolutions[i - 1],
            cell_counts[i - 1]
        );
    }
}

#[test]
fn test_categorical_streaming_performance_scaling() {
    let width = 256u32;
    let height = 256u32;
    let total_pixels = (width * height) as f64;

    let (_temp_file, path) = helpers::TestGeoTiffBuilder::new(width, height)
        .origin(-122.45, 37.85)
        .pixel_size(0.0005)
        .create_f32_tempfile(|col, row| ((row / 32) * 2 + (col / 128) + 1) as f32);

    let reader = GeoTiffStreamReader::open(&path).unwrap();
    let config = MultiResolutionConfig::single(8).with_transfer(TransferMode::AssignCenters);

    let start = Instant::now();
    let mut streamer = MultiCategoricalHorizonStreamer::new(reader, &config).unwrap();

    let mut accumulated_pixels = 0.0;
    let mut total_cells = 0;

    loop {
        let batch = streamer.fetch_next_batch(32).unwrap();
        if batch.is_empty() {
            break;
        }
        for rec in batch {
            let acc = rec.accumulator;
            total_cells += 1;
            accumulated_pixels += acc.total_count;
            assert!(acc.unique_classes() >= 1);
            let (maj_class, maj_count, maj_frac) = acc.majority();
            assert!((1..=16).contains(&maj_class));
            assert!(maj_count > 0.0);
            assert!(maj_frac > 0.0 && maj_frac <= 1.0);
        }
    }

    let elapsed = start.elapsed();
    println!(
        "Categorical Streamer: 256x256 (65,536 px) -> {} cells in {:.2?}",
        total_cells, elapsed
    );

    assert_eq!(accumulated_pixels, total_pixels);
    assert!(total_cells > 0);
}

#[test]
fn test_subpixel_sampling_scaling_and_conservation() {
    let width = 128u32;
    let height = 128u32;
    let expected_pixels = (width * height) as f64;
    let (_tmp, path) = create_benchmark_geotiff(width, height, 10.0);

    let patterns = [
        ("center", SamplingPattern::center()),
        ("rgss", SamplingPattern::rgss()),
        ("hex", SamplingPattern::hex_seven_point()),
        ("16point", SamplingPattern::sixteen_point()),
    ];

    for (name, pattern) in patterns {
        let reader = GeoTiffStreamReader::open(&path).unwrap();
        let mut config = MultiResolutionConfig::single(8);
        config.sampling = pattern;

        let start = Instant::now();
        let mut streamer = MultiScanHorizonStreamer::new(reader, &config).unwrap();
        let mut total_weighted_count = 0.0;
        let mut cells = 0;

        loop {
            let batch = streamer.fetch_next_batch(32).unwrap();
            if batch.is_empty() {
                break;
            }
            for rec in batch {
                let acc = rec.accumulator;
                cells += 1;
                total_weighted_count += acc.count;
            }
        }
        let elapsed = start.elapsed();

        // In super-sampling, total weighted count must strictly equal pixel count
        assert!(
            (total_weighted_count - expected_pixels).abs() < 1e-6,
            "Pattern {} weighted count {} != expected {}",
            name,
            total_weighted_count,
            expected_pixels
        );

        println!(
            "Sub-pixel pattern '{}': {} cells, {:.0} weighted px in {:.2?}",
            name, cells, total_weighted_count, elapsed
        );
    }
}
