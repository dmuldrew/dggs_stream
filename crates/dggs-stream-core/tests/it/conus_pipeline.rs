//! Smoke tests for the CONUS-scale mosaic aggregation and export pipeline.
//!
//! Validates multi-tile mosaic ingestion, multi-resolution batch eviction streaming,
//! Parquet export progress tracking, and PMTiles generation from partitioned raster inputs.

use std::fs::{self, File};
use std::io::Read;
use std::sync::Arc;

use crate::helpers;
use dggs_stream_core::aggregator::multi_horizon::{
    MultiResolutionConfig, MultiScanHorizonStreamer,
};
use dggs_stream_core::parquet::{ParquetExportConfig, ParquetWriter};
use dggs_stream_core::pmtiles::PmtilesTiler;
use dggs_stream_core::raster::mosaic::{resolve_raster_sources, MosaicReader, OverlapRule};
use parquet::file::reader::{FileReader, SerializedFileReader};
use tempfile::TempDir;

use helpers::create_constant_f32_geotiff as create_test_geotiff;

#[test]
fn test_conus_batch_and_evict_pipeline_simulation() {
    let temp_dir = TempDir::new().expect("create temp dir");
    let base_path = temp_dir.path();
    let raw_staging_dir = base_path.join("raw_band_0");
    let output_dir = base_path.join("output");
    fs::create_dir_all(&raw_staging_dir).unwrap();
    fs::create_dir_all(&output_dir).unwrap();

    // 1. Create a 2x2 grid of synthetic tiles simulating a latitudinal band
    let tile_00 = raw_staging_dir.join("tile_r00_c00.tif");
    let tile_01 = raw_staging_dir.join("tile_r00_c01.tif");
    let tile_10 = raw_staging_dir.join("tile_r01_c00.tif");
    let tile_11 = raw_staging_dir.join("tile_r01_c01.tif");

    create_test_geotiff(&tile_00, 32, 32, -120.00, 38.00, 0.002, 0.25);
    create_test_geotiff(&tile_01, 32, 32, -119.94, 38.00, 0.002, 0.35);
    create_test_geotiff(&tile_10, 32, 32, -120.00, 37.94, 0.002, 0.45);
    create_test_geotiff(&tile_11, 32, 32, -119.94, 37.94, 0.002, 0.55);

    let pattern = format!("{}/tile_*.tif", raw_staging_dir.display());
    let tile_paths = resolve_raster_sources(&pattern).expect("resolve sources");
    assert_eq!(tile_paths.len(), 4);

    // 2. Open MosaicReader across the tiles
    let mosaic =
        Arc::new(MosaicReader::open(&tile_paths, None, None, OverlapRule::Cutline).unwrap());
    assert_eq!(mosaic.chunk_refs.len(), 4);

    // 3. Configure multi-resolution streaming for H3 resolutions 8 and 9
    let resolutions = vec![8u8, 9u8];
    let mut config = MultiResolutionConfig::new(resolutions.clone());
    config.overlap_rule = OverlapRule::Cutline;

    // 4. Test Parquet output with progress callback
    let out_parquet = output_dir.join("conus_bp_band_0.parquet");
    let streamer_parquet =
        MultiScanHorizonStreamer::new_mosaic(Arc::clone(&mosaic), &config).unwrap();

    let mut progress_invocations = 0usize;
    let mut last_progress_count = 0usize;
    let parquet_config = ParquetExportConfig {
        omit_redundant_columns: true,
        compact: true,
        compression: parquet::basic::Compression::SNAPPY,
        row_group_size: 64,
        is_categorical: false,
        geoparquet: false,
    };

    let total_written = ParquetWriter::write_continuous_streamer_to_parquet_with_progress(
        streamer_parquet,
        &out_parquet,
        parquet_config,
        |count| {
            progress_invocations += 1;
            last_progress_count = count;
        },
    )
    .expect("write parquet");

    assert!(total_written > 0, "Should write hexagons to Parquet");
    assert!(
        progress_invocations > 0,
        "Progress callback should be invoked"
    );
    assert_eq!(last_progress_count, total_written);

    // Verify Parquet file contents
    let parquet_file = File::open(&out_parquet).expect("open parquet file");
    let reader = SerializedFileReader::new(parquet_file).expect("create parquet reader");
    let meta = reader.metadata();
    assert_eq!(meta.file_metadata().num_rows() as usize, total_written);

    // 5. Test PMTiles output
    let out_pmtiles = output_dir.join("conus_bp_band_0.pmtiles");
    let streamer_pmtiles =
        MultiScanHorizonStreamer::new_mosaic(Arc::clone(&mosaic), &config).unwrap();
    let total_pmtiles_hex =
        PmtilesTiler::generate_from_continuous_streamer(streamer_pmtiles, &out_pmtiles)
            .expect("generate pmtiles");

    assert_eq!(total_pmtiles_hex, total_written);
    assert!(out_pmtiles.exists());
    let mut pmtiles_bytes = [0u8; 7];
    let mut f = File::open(&out_pmtiles).unwrap();
    f.read_exact(&mut pmtiles_bytes).unwrap();
    assert_eq!(
        &pmtiles_bytes, b"PMTiles",
        "PMTiles archive must start with PMTiles magic bytes"
    );
}
