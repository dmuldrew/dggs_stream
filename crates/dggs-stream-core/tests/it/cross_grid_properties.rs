//! Property-style cross-grid scans near the poles and antimeridian.
//!
//! These tests use small deterministic rasters whose every pixel center is valid,
//! so continuous and categorical scans must conserve exactly the input pixel mass
//! for every supported grid.

use crate::helpers::TestGeoTiffBuilder;
use dggs_stream_core::aggregator::multi_horizon::{
    MultiCategoricalHorizonStreamer, MultiResolutionConfig, MultiScanHorizonStreamer,
};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
use dggs_stream_core::transfer::TransferMode;
use tempfile::NamedTempFile;

fn continuous_mass(path: &std::path::Path, grid: GridKind, res: u8) -> f64 {
    let config = MultiResolutionConfig::single(res)
        .with_grid(grid)
        .with_transfer(TransferMode::AssignCenters);
    let reader = GeoTiffStreamReader::open(path).unwrap();
    let mut streamer = MultiScanHorizonStreamer::new(reader, &config).unwrap();
    let mut total = 0.0;
    loop {
        let batch = streamer.fetch_next_batch(64).unwrap();
        if batch.is_empty() {
            break;
        }
        total += batch.iter().map(|rec| rec.accumulator.count).sum::<f64>();
    }
    total
}

fn categorical_mass(path: &std::path::Path, grid: GridKind, res: u8) -> f64 {
    let config = MultiResolutionConfig::single(res)
        .with_grid(grid)
        .with_transfer(TransferMode::AssignCenters);
    let reader = GeoTiffStreamReader::open(path).unwrap();
    let mut streamer = MultiCategoricalHorizonStreamer::new(reader, &config).unwrap();
    let mut total = 0.0;
    loop {
        let batch = streamer.fetch_next_batch(64).unwrap();
        if batch.is_empty() {
            break;
        }
        total += batch
            .iter()
            .map(|rec| rec.accumulator.total_count)
            .sum::<f64>();
    }
    total
}

fn check_polar_strip(origin_lat: f64, label: &str) {
    let (width, height) = (12, 6);
    let builder = TestGeoTiffBuilder::new(width, height)
        .origin(179.95, origin_lat)
        .pixel_size(0.01);
    let continuous = NamedTempFile::new().unwrap();
    builder.write_f32_constant(continuous.path(), 1.0).unwrap();
    let categorical = NamedTempFile::new().unwrap();
    builder.write_gray8_constant(categorical.path(), 3).unwrap();
    let expected = f64::from(width * height);

    for (grid, res) in [
        (GridKind::H3, 8),
        (GridKind::A5, 12),
        (GridKind::S2, 13),
        (GridKind::Healpix, 13),
    ] {
        assert_eq!(
            continuous_mass(continuous.path(), grid, res),
            expected,
            "{label}/{grid}: continuous mass"
        );
        assert_eq!(
            categorical_mass(categorical.path(), grid, res),
            expected,
            "{label}/{grid}: categorical mass"
        );
    }
}

#[test]
fn near_north_pole_antimeridian_strip_conserves_mass_on_all_grids() {
    check_polar_strip(90.0, "north-pole");
}

#[test]
fn near_south_pole_antimeridian_strip_conserves_mass_on_all_grids() {
    check_polar_strip(-89.93, "south-pole");
}
