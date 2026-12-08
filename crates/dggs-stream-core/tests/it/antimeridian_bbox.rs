//! Bounding boxes that cross the antimeridian, and rasters whose longitudes
//! extend past 180 degrees, must keep every sample that falls inside the bbox.

use crate::helpers;
use dggs_stream_core::aggregator::compute_h3_cell_south_lat;
use dggs_stream_core::aggregator::multi_horizon::{
    MultiCategoricalHorizonStreamer, MultiResolutionConfig, MultiScanHorizonStreamer,
};
use dggs_stream_core::aggregator::sampling::SamplingPattern;
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
use dggs_stream_core::transfer::TransferMode;
use h3o::{LatLng, Resolution};
use helpers::TestGeoTiffBuilder;
use std::fs::File;
use std::io::BufWriter;
use tempfile::NamedTempFile;
use tiff::encoder::colortype::RGBA8;
use tiff::encoder::TiffEncoder;
use tiff::tags::Tag;

const FIJI: [f64; 4] = [178.0, -20.0, -178.0, -15.0];

struct Grid {
    width: u32,
    height: u32,
    origin_lon: f64,
    origin_lat: f64,
    pixel: f64,
}

impl Grid {
    fn builder(&self) -> TestGeoTiffBuilder {
        TestGeoTiffBuilder::new(self.width, self.height)
            .origin(self.origin_lon, self.origin_lat)
            .pixel_size(self.pixel)
    }

    /// Independent reference: total sample weight whose position lies in `bbox`.
    fn expected_weight(&self, sampling: &SamplingPattern, bbox: [f64; 4]) -> f64 {
        let [min_lon, min_lat, max_lon, max_lat] = bbox;
        let mut total = 0.0;
        for row in 0..self.height {
            for col in 0..self.width {
                for sp in &sampling.points {
                    let lon = self.origin_lon + (col as f64 + sp.dx) * self.pixel;
                    let lat = self.origin_lat - (row as f64 + sp.dy) * self.pixel;
                    let lon = (lon + 180.0).rem_euclid(360.0) - 180.0;
                    let lon_in = if min_lon <= max_lon {
                        lon >= min_lon && lon <= max_lon
                    } else {
                        lon >= min_lon || lon <= max_lon
                    };
                    if lon_in && lat >= min_lat && lat <= max_lat {
                        total += sp.weight;
                    }
                }
            }
        }
        total
    }
}

fn grid_config(
    grid_kind: GridKind,
    bbox: [f64; 4],
    sampling: SamplingPattern,
) -> MultiResolutionConfig {
    let mut config = MultiResolutionConfig::single(5)
        .with_grid(grid_kind)
        .with_transfer(TransferMode::AssignCenters);
    config.resolutions = vec![4, 6];
    config.bbox = Some(bbox);
    config.sampling = sampling;
    config
}

fn config(bbox: [f64; 4], sampling: SamplingPattern) -> MultiResolutionConfig {
    grid_config(GridKind::H3, bbox, sampling)
}

fn continuous_weights(path: &std::path::Path, config: &MultiResolutionConfig) -> Vec<f64> {
    let reader = GeoTiffStreamReader::open(path).unwrap();
    let mut streamer = MultiScanHorizonStreamer::new(reader, config).unwrap();
    let mut totals = vec![0.0; config.resolutions.len()];
    loop {
        let batch = streamer.fetch_next_batch(256).unwrap();
        if batch.is_empty() {
            break;
        }
        for rec in batch {
            let i = config
                .resolutions
                .iter()
                .position(|&r| r == rec.resolution)
                .unwrap();
            totals[i] += rec.accumulator.count;
        }
    }
    totals
}

fn categorical_weights(path: &std::path::Path, config: &MultiResolutionConfig) -> Vec<f64> {
    let reader = GeoTiffStreamReader::open(path).unwrap();
    let mut streamer = MultiCategoricalHorizonStreamer::new(reader, config).unwrap();
    let mut totals = vec![0.0; config.resolutions.len()];
    loop {
        let batch = streamer.fetch_next_batch(256).unwrap();
        if batch.is_empty() {
            break;
        }
        for rec in batch {
            let i = config
                .resolutions
                .iter()
                .position(|&r| r == rec.resolution)
                .unwrap();
            totals[i] += rec.accumulator.total_count;
        }
    }
    totals
}

fn assert_weights(actual: &[f64], expected: f64, label: &str) {
    assert!(expected > 0.0, "{label}: test grid must intersect the bbox");
    for (i, total) in actual.iter().enumerate() {
        assert!(
            (total - expected).abs() < 1e-6,
            "{label}: resolution #{i} kept weight {total}, expected {expected}"
        );
    }
}

fn check_grid_for(grid: &Grid, bbox: [f64; 4], label: &str, grid_kind: GridKind) {
    let tmp = NamedTempFile::new().unwrap();
    grid.builder()
        .write_f32_fn(tmp.path(), |c, r| (c + r) as f32)
        .unwrap();
    let gray = NamedTempFile::new().unwrap();
    grid.builder()
        .write_gray8_fn(gray.path(), |c, _| (c % 7) as u8 + 1)
        .unwrap();
    for (name, sampling) in [
        ("center", SamplingPattern::center()),
        ("rgss", SamplingPattern::rgss()),
        ("9point", SamplingPattern::nine_point()),
    ] {
        let expected = grid.expected_weight(&sampling, bbox);
        let config = grid_config(grid_kind, bbox, sampling);
        assert_weights(
            &continuous_weights(tmp.path(), &config),
            expected,
            &format!("{label}/continuous/{name}"),
        );
        assert_weights(
            &categorical_weights(gray.path(), &config),
            expected,
            &format!("{label}/categorical/{name}"),
        );
    }
}

fn check_grid(grid: &Grid, bbox: [f64; 4], label: &str) {
    check_grid_for(grid, bbox, label, GridKind::H3);
}

#[test]
fn antimeridian_bbox_on_grid_ending_at_180() {
    let grid = Grid {
        width: 200,
        height: 20,
        origin_lon: 160.0,
        origin_lat: -16.0,
        pixel: 0.1,
    };
    check_grid(&grid, FIJI, "160..180");
}

#[test]
fn antimeridian_bbox_on_grid_crossing_180() {
    let grid = Grid {
        width: 200,
        height: 20,
        origin_lon: 170.0,
        origin_lat: -16.0,
        pixel: 0.1,
    };
    check_grid(&grid, FIJI, "170..190");
}

#[test]
fn western_bbox_on_grid_crossing_180() {
    let grid = Grid {
        width: 200,
        height: 20,
        origin_lon: 170.0,
        origin_lat: -16.0,
        pixel: 0.1,
    };
    check_grid(&grid, [-179.5, -20.0, -175.0, -15.0], "170..190/west");
}

#[test]
fn bbox_on_0_to_360_grid() {
    // Longitudes 100..300: the bbox below is 260..280 in this grid's convention.
    let grid = Grid {
        width: 200,
        height: 4,
        origin_lon: 100.0,
        origin_lat: 2.0,
        pixel: 1.0,
    };
    check_grid(&grid, [-100.0, -1.5, -80.0, 1.5], "0..360");
}

fn create_rgba_geotiff(grid: &Grid) -> NamedTempFile {
    let tmp = NamedTempFile::new().unwrap();
    let mut data = Vec::with_capacity((grid.width * grid.height * 4) as usize);
    for _ in 0..grid.width * grid.height {
        data.extend_from_slice(&[10, 20, 30, 40]);
    }
    let writer = BufWriter::new(File::create(tmp.path()).unwrap());
    let mut encoder = TiffEncoder::new(writer).unwrap();
    let mut image = encoder.new_image::<RGBA8>(grid.width, grid.height).unwrap();
    let tiepoint = [0.0, 0.0, 0.0, grid.origin_lon, grid.origin_lat, 0.0];
    image
        .encoder()
        .write_tag(Tag::Unknown(33922), &tiepoint[..])
        .unwrap();
    image
        .encoder()
        .write_tag(Tag::Unknown(33550), &[grid.pixel, grid.pixel, 0.0][..])
        .unwrap();
    let geokeys: [u16; 12] = [1, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326];
    image
        .encoder()
        .write_tag(Tag::Unknown(34735), &geokeys[..])
        .unwrap();
    image.write_data(&data).unwrap();
    tmp
}

#[test]
fn antimeridian_bbox_on_multiband_raster() {
    let grid = Grid {
        width: 200,
        height: 20,
        origin_lon: 160.0,
        origin_lat: -16.0,
        pixel: 0.1,
    };
    let tmp = create_rgba_geotiff(&grid);
    for band in [1, 2] {
        for sampling in [SamplingPattern::center(), SamplingPattern::rgss()] {
            let expected = grid.expected_weight(&sampling, FIJI);
            let mut config = config(FIJI, sampling);
            config.band = band;
            assert_weights(
                &continuous_weights(tmp.path(), &config),
                expected,
                &format!("multiband/continuous/band{band}"),
            );
            assert_weights(
                &categorical_weights(tmp.path(), &config),
                expected,
                &format!("multiband/categorical/band{band}"),
            );
        }
    }
}

#[test]
fn test_antimeridian_crossing_and_wrap() {
    use dggs_stream_core::pmtiles::mvt::MercatorPoint;
    use dggs_stream_core::pmtiles::tiler::lon_lat_to_tile_xy;

    // 1. Longitude wrapping and clamping on Date Line
    let (tx_west, ty_west) = lon_lat_to_tile_xy(-179.999, 51.5, 8);
    let (tx_east, ty_east) = lon_lat_to_tile_xy(179.999, 51.5, 8);

    assert_eq!(tx_west, 0, "Westmost longitude should map to tile column 0");
    assert_eq!(
        tx_east, 255,
        "Eastmost longitude should map to tile column 255 (2^8 - 1)"
    );
    assert_eq!(
        ty_west, ty_east,
        "Identical latitudes must share tile row Y"
    );

    // 2. Normalized Mercator coordinates
    let merc_west = MercatorPoint::from_lat_lng(51.5, -180.0);
    let merc_east = MercatorPoint::from_lat_lng(51.5, 180.0);
    assert!((merc_west.x - 0.0).abs() < 1e-6);
    assert!((merc_east.x - 1.0).abs() < 1e-6);

    // 3. H3 cell indexing across Date Line
    let cell_west = LatLng::new(51.5, -179.99)
        .unwrap()
        .to_cell(Resolution::Eight);
    let cell_east = LatLng::new(51.5, 179.99)
        .unwrap()
        .to_cell(Resolution::Eight);
    let south_west = compute_h3_cell_south_lat(cell_west.into());
    let south_east = compute_h3_cell_south_lat(cell_east.into());
    assert!(south_west.is_finite());
    assert!(south_east.is_finite());
}

#[test]
fn test_extreme_polar_latitudes_clamping() {
    use dggs_stream_core::pmtiles::mvt::MercatorPoint;
    use dggs_stream_core::pmtiles::tiler::lon_lat_to_tile_xy;

    // 1. Extreme North Pole (+89.99°)
    let (tx_north, ty_north) = lon_lat_to_tile_xy(0.0, 89.99, 10);
    assert_eq!(ty_north, 0, "North pole must clamp safely to tile Y=0");
    assert!(tx_north < 1024);

    // 2. Extreme South Pole (-89.99°)
    let (tx_south, ty_south) = lon_lat_to_tile_xy(0.0, -89.99, 10);
    assert_eq!(
        ty_south, 1023,
        "South pole must clamp safely to tile Y=1023 (2^10 - 1)"
    );
    assert!(tx_south < 1024);

    // 3. Mercator coordinate finite clamping
    let merc_north = MercatorPoint::from_lat_lng(90.0, 0.0);
    let merc_south = MercatorPoint::from_lat_lng(-90.0, 0.0);
    assert!(merc_north.y >= 0.0 && merc_north.y <= 1.0);
    assert!(merc_south.y >= 0.0 && merc_south.y <= 1.0);
    assert!(!merc_north.y.is_nan() && !merc_north.y.is_infinite());
    assert!(!merc_south.y.is_nan() && !merc_south.y.is_infinite());
}

#[test]
fn antimeridian_bbox_preserves_weight_on_all_grids() {
    let grid = Grid {
        width: 200,
        height: 20,
        origin_lon: 170.0,
        origin_lat: -16.0,
        pixel: 0.1,
    };
    for grid_kind in GridKind::ALL {
        check_grid_for(&grid, FIJI, &format!("all-grids/{grid_kind}"), grid_kind);
    }
}

/// Single-resolution H3 and A5 rows clip a bbox in batch; they must keep exactly the
/// pixels the scalar predicate keeps, which compares normalized longitudes. At decimal
/// bbox edges the raw and normalized longitudes of one pixel centre can fall on either
/// side (here -10.1 raw vs -10.099999999999994 normalized).
#[test]
fn row_batch_bbox_clipping_matches_the_scalar_predicate_at_decimal_edges() {
    let grid = Grid {
        width: 400,
        height: 4,
        origin_lon: -10.125,
        origin_lat: 0.1,
        pixel: 0.05,
    };
    let tmp = NamedTempFile::new().unwrap();
    grid.builder()
        .write_f32_fn(tmp.path(), |c, r| (c + r) as f32)
        .unwrap();
    let center = SamplingPattern::center();
    for grid_kind in [GridKind::H3, GridKind::A5] {
        for bbox in [
            [-30.0, -1.0, -10.1, 1.0],
            [-10.1, -1.0, -2.35, 1.0],
            [-9.725, -1.0, 7.3, 1.0],
        ] {
            let mut config = grid_config(grid_kind, bbox, center.clone());
            config.resolutions = vec![4];
            let label = format!("{grid_kind:?} {bbox:?}");
            let expected = grid.expected_weight(&center, bbox);
            let got = continuous_weights(tmp.path(), &config)[0];
            assert_eq!(got, expected, "{label}");
        }
    }
}
