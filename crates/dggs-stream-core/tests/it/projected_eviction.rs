//! Projected rasters aggregate exactly while uncertified bounds disable early eviction.

use std::collections::HashMap;
use tiff::encoder::{colortype, TiffEncoder};
use tiff::tags::Tag;

use dggs_stream_core::aggregator::multi_horizon::coordinates::eviction_north_bound;
use dggs_stream_core::aggregator::multi_horizon::{
    continuous_streamer::ContinuousKernel, MultiHorizonStreamer, MultiResolutionConfig,
};
use dggs_stream_core::aggregator::{ContinuousAccumulator, SamplingPattern};
use dggs_stream_core::crs::transformer::CrsTransformer;
use dggs_stream_core::raster::{
    geotiff::GeoTiffStreamReader, geotransform::GeoTransform, RasterChunk,
};
use h3o::{LatLng, Resolution};

fn create_projected_fixture(
    epsg: u16,
    width: u32,
    height: u32,
    rows_per_strip: u32,
) -> tempfile::NamedTempFile {
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut encoder = TiffEncoder::new(std::fs::File::create(file.path()).unwrap()).unwrap();
    let mut image = encoder
        .new_image::<colortype::Gray32Float>(width, height)
        .unwrap();
    image.rows_per_strip(rows_per_strip).unwrap();
    image
        .encoder()
        .write_tag(Tag::ModelPixelScaleTag, &[30.0, 30.0, 0.0][..])
        .unwrap();

    let tiepoint = if epsg == 5070 {
        // CONUS Albers coordinates in meters: pixel (0, 0) at (-100000, 1500000)
        [0.0, 0.0, 0.0, -100000.0, 1500000.0, 0.0]
    } else {
        // UTM Zone 10N coordinates in meters: pixel (0, 0) at (500000, 4180000)
        [0.0, 0.0, 0.0, 500000.0, 4180000.0, 0.0]
    };
    image
        .encoder()
        .write_tag(Tag::ModelTiepointTag, &tiepoint[..])
        .unwrap();
    image
        .encoder()
        .write_tag(
            Tag::GeoKeyDirectoryTag,
            &[1u16, 1, 0, 2, 1024, 0, 1, 1, 3072, 0, 1, epsg][..],
        )
        .unwrap();

    let data: Vec<f32> = (0..height)
        .flat_map(|r| (0..width).map(move |c| ((c * 11 + r * 5) % 37) as f32 + 1.0))
        .collect();
    image.write_data(&data).unwrap();
    file
}

#[test]
fn utm_raster_retains_cells_without_a_certificate() {
    let file = create_projected_fixture(32610, 128, 96, 8); // 12 strips
    let reader = GeoTiffStreamReader::open(file.path()).unwrap();
    let gt = reader.metadata.geotransform;
    let crs = CrsTransformer::from_crs_or_epsg(Some(32610), None).unwrap();

    let mut config = MultiResolutionConfig::single(9);
    config.aggregation_budget_bytes = 64 * 1024 * 1024; // 64 MiB default
    let kernel = ContinuousKernel {
        band: 1,
        spectral_formula: None,
        min_count: None,
        min_mean: None,
        max_mean: None,
        track_quantiles: false,
    };

    let mut stream = MultiHorizonStreamer::new(reader, &config, kernel).unwrap();
    assert!(!stream.can_evict_early());

    let mut actual = HashMap::new();
    let first_batch = stream.fetch_next_batch(10).unwrap();
    assert!(
        !first_batch.is_empty(),
        "First batch should yield completed records"
    );
    assert!(
        stream.processed_chunk_count() == stream.mosaic().chunk_refs.len(),
        "Uncertified projected output must wait until EOF"
    );

    for rec in first_batch {
        assert!(
            actual.insert(rec.cell_id, rec.accumulator).is_none(),
            "Duplicate cell emitted"
        );
    }

    loop {
        let batch = stream.fetch_next_batch(10).unwrap();
        if batch.is_empty() {
            break;
        }
        for rec in batch {
            assert!(
                actual.insert(rec.cell_id, rec.accumulator).is_none(),
                "Duplicate cell emitted"
            );
        }
    }

    assert_eq!(
        stream.spill_run_count(),
        0,
        "No disk spills should occur on streaming UTM raster"
    );
    assert!(stream.is_finished());

    // Compute ground-truth reference in memory
    let mut expected = HashMap::<u64, ContinuousAccumulator>::new();
    for r in 0..96 {
        for c in 0..128 {
            let val = ((c * 11 + r * 5) % 37) as f64 + 1.0;
            let (x, y) = gt.pixel_center_to_coord(c as usize, r as usize);
            let (lon, lat) = crs.transform_point(x, y).unwrap();
            let key = u64::from(LatLng::new(lat, lon).unwrap().to_cell(Resolution::Nine));
            expected.entry(key).or_default().update(val);
        }
    }

    assert_eq!(
        actual.len(),
        expected.len(),
        "Cell counts must match exactly"
    );
    let actual_sum: f64 = actual.values().map(|a| a.sum).sum();
    let expected_sum: f64 = expected.values().map(|a| a.sum).sum();
    assert!(
        (actual_sum - expected_sum).abs() < 1e-4,
        "Total sums must match"
    );

    for (key, actual_acc) in &actual {
        let expected_acc = &expected[key];
        assert_eq!(actual_acc.count, expected_acc.count);
        assert!((actual_acc.sum - expected_acc.sum).abs() < 1e-6);
        assert_eq!(actual_acc.min, expected_acc.min);
        assert_eq!(actual_acc.max, expected_acc.max);
    }
}

#[test]
fn albers_raster_evicts_early_soundly() {
    let file = create_projected_fixture(5070, 128, 96, 8); // 12 strips
    let reader = GeoTiffStreamReader::open(file.path()).unwrap();
    let gt = reader.metadata.geotransform;
    let crs = CrsTransformer::from_crs_or_epsg(Some(5070), None).unwrap();

    let mut config = MultiResolutionConfig::single(9);
    config.aggregation_budget_bytes = 64 * 1024 * 1024;
    let kernel = ContinuousKernel {
        band: 1,
        spectral_formula: None,
        min_count: None,
        min_mean: None,
        max_mean: None,
        track_quantiles: false,
    };

    let mut stream = MultiHorizonStreamer::new(reader, &config, kernel).unwrap();
    assert!(stream.can_evict_early());

    let mut actual = HashMap::new();
    let first_batch = stream.fetch_next_batch(10).unwrap();
    assert!(
        !first_batch.is_empty(),
        "First batch should yield completed records"
    );
    assert!(
        stream.processed_chunk_count() < stream.mosaic().chunk_refs.len(),
        "Certified projected output should evict early before EOF"
    );

    for rec in first_batch {
        assert!(
            actual.insert(rec.cell_id, rec.accumulator).is_none(),
            "Duplicate cell emitted"
        );
    }

    loop {
        let batch = stream.fetch_next_batch(10).unwrap();
        if batch.is_empty() {
            break;
        }
        for rec in batch {
            assert!(
                actual.insert(rec.cell_id, rec.accumulator).is_none(),
                "Duplicate cell emitted"
            );
        }
    }

    assert_eq!(
        stream.spill_run_count(),
        0,
        "No disk spills should occur on streaming Albers raster"
    );
    assert!(stream.is_finished());

    // Compute ground-truth reference in memory
    let mut expected = HashMap::<u64, ContinuousAccumulator>::new();
    for r in 0..96 {
        for c in 0..128 {
            let val = ((c * 11 + r * 5) % 37) as f64 + 1.0;
            let (x, y) = gt.pixel_center_to_coord(c as usize, r as usize);
            let (lon, lat) = crs.transform_point(x, y).unwrap();
            let key = u64::from(LatLng::new(lat, lon).unwrap().to_cell(Resolution::Nine));
            expected.entry(key).or_default().update(val);
        }
    }

    assert_eq!(
        actual.len(),
        expected.len(),
        "Cell counts must match exactly"
    );
    let actual_sum: f64 = actual.values().map(|a| a.sum).sum();
    let expected_sum: f64 = expected.values().map(|a| a.sum).sum();
    assert!(
        (actual_sum - expected_sum).abs() < 1e-4,
        "Total sums must match"
    );

    for (key, actual_acc) in &actual {
        let expected_acc = &expected[key];
        assert_eq!(actual_acc.count, expected_acc.count);
        assert!((actual_acc.sum - expected_acc.sum).abs() < 1e-6);
        assert_eq!(actual_acc.min, expected_acc.min);
        assert_eq!(actual_acc.max, expected_acc.max);
    }
}

#[test]
fn eviction_north_bound_is_sound_over_curvature() {
    let chunk = RasterChunk {
        col_offset: 10,
        row_offset: 20,
        width: 64,
        height: 48,
    };
    for epsg in [32610, 5070] {
        let crs = CrsTransformer::from_crs_or_epsg(Some(epsg), None).unwrap();
        let gt = if epsg == 5070 {
            GeoTransform {
                c0: -100000.0,
                f0: 1500000.0,
                a: 30.0,
                b: 0.0,
                d: 0.0,
                e: -30.0,
            }
        } else {
            GeoTransform {
                c0: 500000.0,
                f0: 4180000.0,
                a: 30.0,
                b: 0.0,
                d: 0.0,
                e: -30.0,
            }
        };

        let upper = eviction_north_bound(&chunk, &gt, &crs);
        if epsg == 32610 {
            assert_eq!(upper, f64::INFINITY);
        } else {
            assert!(upper.is_finite(), "Analytical Albers bound must be finite");
        }

        // Dense sampling over the entire chunk area and perimeter
        for r in 20..68 {
            for c in 10..74 {
                for sp in SamplingPattern::rgss().points {
                    let (x, y) = gt.pixel_to_coord(c as f64 + sp.dx, r as f64 + sp.dy);
                    let (_, lat) = crs.transform_point(x, y).unwrap();
                    assert!(
                        lat <= upper,
                        "Sample latitude {} exceeded certified upper bound {} for EPSG {}",
                        lat,
                        upper,
                        epsg
                    );
                }
            }
        }
    }
}

#[test]
fn off_grid_pole_cannot_supply_a_finite_eviction_certificate() {
    let crs = CrsTransformer::from_crs_or_epsg(
        None,
        Some("+proj=stere +lat_0=90 +lat_ts=70 +lon_0=0 +datum=WGS84 +units=m"),
    )
    .unwrap();
    let gt = GeoTransform {
        c0: -550000.0,
        f0: 550000.0,
        a: 10000.0,
        e: -10000.0,
        b: 0.0,
        d: 0.0,
    };
    let chunk = RasterChunk {
        col_offset: 0,
        row_offset: 0,
        width: 120,
        height: 120,
    };
    // Even the former combined padding misses the pole between interior probes.
    assert!(crs.transform_rect_bounds(&gt, 0.0, 0.0, 120.0, 120.0)[3] + 0.005 < 90.0);
    assert_eq!(eviction_north_bound(&chunk, &gt, &crs), f64::INFINITY);
}

#[test]
fn large_polar_chunk_cannot_hide_a_pole_inside_its_boundary() {
    let crs = CrsTransformer::from_crs_or_epsg(
        None,
        Some("+proj=stere +lat_0=90 +lat_ts=70 +lon_0=0 +datum=WGS84 +units=m"),
    )
    .unwrap();
    let gt = GeoTransform {
        c0: -2000000.0,
        f0: 2000000.0,
        a: 10000.0,
        e: -10000.0,
        b: 0.0,
        d: 0.0,
    };
    let chunk = RasterChunk {
        col_offset: 0,
        row_offset: 0,
        width: 400,
        height: 400,
    };
    // Boundary latitudes are below 80 degrees, but the interior contains the pole.
    let upper = eviction_north_bound(&chunk, &gt, &crs);
    let (_, lat) = crs.transform_point(5000.0, -5000.0).unwrap();
    assert!(lat > 89.0);
    assert!(
        lat <= upper,
        "Interior latitude {lat} exceeds bound {upper}"
    );
    assert_eq!(upper, f64::INFINITY);
}

#[test]
fn albers_apex_inside_chunk_disables_boundary_certificate() {
    use dggs_stream_core::crs::transformer::AlbersConicFast;
    let albers = AlbersConicFast::epsg_5070();
    let crs = CrsTransformer::AlbersConic(albers);
    let chunk = RasterChunk {
        col_offset: 0,
        row_offset: 0,
        width: 1000,
        height: 1000,
    };
    for rotation in [0.0, 2000.0] {
        let gt = GeoTransform {
            a: 10000.0,
            b: rotation,
            c0: -5000000.0 - rotation * 500.0,
            d: rotation,
            e: -10000.0,
            f0: albers.rho0 + 5000000.0 - rotation * 500.0,
        };
        let upper = eviction_north_bound(&chunk, &gt, &crs);
        // The unrotated case previously returned 69.43 for this 76.15 degree pixel.
        let (x, y) = gt.pixel_center_to_coord(500, 950);
        let (_, lat) = crs.transform_point(x, y).unwrap();
        assert!(lat > 70.0 && lat < 90.0);
        assert!(lat <= upper);
        assert_eq!(upper, f64::INFINITY);
    }
}

/// A wide CONUS Albers strip near the east edge, where rows cut across
/// parallels: a row's west end lies about 0.15 degrees north of its east end, more
/// than the raster's height. Keyed by latitude, almost no cell could be
/// evicted before the last strip; keyed by rows, cells are emitted as the scan
/// passes them. Output must still match a direct computation exactly, with
/// no cell emitted twice.
#[test]
fn albers_wide_rows_evict_by_row_soundly_and_promptly() {
    let (width, height, strip_rows) = (3000u32, 160u32, 1u32);
    let file = tempfile::NamedTempFile::new().unwrap();
    {
        let mut encoder = TiffEncoder::new(std::fs::File::create(file.path()).unwrap()).unwrap();
        let mut image = encoder
            .new_image::<colortype::Gray32Float>(width, height)
            .unwrap();
        image.rows_per_strip(strip_rows).unwrap();
        image
            .encoder()
            .write_tag(Tag::ModelPixelScaleTag, &[30.0, 30.0, 0.0][..])
            .unwrap();
        image
            .encoder()
            .write_tag(
                Tag::ModelTiepointTag,
                &[0.0, 0.0, 0.0, 1_500_000.0, 1_700_000.0, 0.0][..],
            )
            .unwrap();
        image
            .encoder()
            .write_tag(
                Tag::GeoKeyDirectoryTag,
                &[1u16, 1, 0, 2, 1024, 0, 1, 1, 3072, 0, 1, 5070][..],
            )
            .unwrap();
        let data: Vec<f32> = (0..height)
            .flat_map(|r| (0..width).map(move |c| ((c * 7 + r * 13) % 29) as f32 + 1.0))
            .collect();
        image.write_data(&data).unwrap();
    }
    let reader = GeoTiffStreamReader::open(file.path()).unwrap();
    let gt = reader.metadata.geotransform;
    let crs = CrsTransformer::from_crs_or_epsg(Some(5070), None).unwrap();
    let kernel = ContinuousKernel {
        band: 1,
        spectral_formula: None,
        min_count: None,
        min_mean: None,
        max_mean: None,
        track_quantiles: false,
    };
    let config = MultiResolutionConfig::single(9);
    let mut stream = MultiHorizonStreamer::new(reader, &config, kernel).unwrap();
    assert!(stream.can_evict_early());
    let chunks = stream.mosaic().chunk_refs.len();

    let mut actual = HashMap::new();
    let mut emitted_by_half = 0usize;
    let mut strictest = f64::INFINITY;
    loop {
        let batch = stream.fetch_next_batch(64).unwrap();
        if batch.is_empty() {
            break;
        }
        let horizon_before = strictest;
        for rec in batch {
            // Records never lie north of a latitude horizon already published.
            let south = dggs_stream_core::aggregator::compute_h3_cell_south_lat(rec.cell_id);
            assert!(
                south <= horizon_before,
                "cell {:x} (south {south}) emitted after the horizon reached {horizon_before}",
                rec.cell_id
            );
            assert!(
                actual.insert(rec.cell_id, rec.accumulator).is_none(),
                "cell {:x} emitted twice",
                rec.cell_id
            );
            if stream.processed_chunk_count() * 2 < chunks {
                emitted_by_half += 1;
            }
        }
        strictest = strictest.min(stream.current_lat_horizon());
    }
    assert!(stream.is_finished());
    assert_eq!(stream.spill_run_count(), 0);

    let mut expected = HashMap::<u64, ContinuousAccumulator>::new();
    for r in 0..height {
        for c in 0..width {
            let val = ((c * 7 + r * 13) % 29) as f64 + 1.0;
            let (x, y) = gt.pixel_center_to_coord(c as usize, r as usize);
            let (lon, lat) = crs.transform_point(x, y).unwrap();
            let key = u64::from(LatLng::new(lat, lon).unwrap().to_cell(Resolution::Nine));
            expected.entry(key).or_default().update(val);
        }
    }
    assert_eq!(actual.len(), expected.len(), "cell sets differ");
    for (key, exp) in &expected {
        let act = &actual[key];
        assert_eq!(act.count, exp.count, "count of {key:x}");
        assert_eq!((act.min, act.max), (exp.min, exp.max), "min/max of {key:x}");
        assert!(
            (act.sum - exp.sum).abs() <= 1e-9 * exp.sum.abs(),
            "sum of {key:x}"
        );
    }
    assert!(
        emitted_by_half * 10 >= actual.len() * 3,
        "only {emitted_by_half} of {} cells emitted before half the strips",
        actual.len()
    );
}

/// A south-up CONUS Albers grid placed beyond the projection's longitude cut
/// (directly above the cone apex, about 300 degrees east of the central
/// meridian by the inverse). Its samples' cells project back onto the
/// canonical branch, far below the apex, so row keys taken there would
/// evict each cell before its later rows arrive and emit it twice. Such a
/// raster must fall back to latitude keys and still match a direct
/// per-pixel computation exactly.
#[test]
fn albers_raster_beyond_the_cut_aggregates_each_cell_once() {
    use dggs_stream_core::crs::transformer::AlbersConicFast;
    let albers = AlbersConicFast::epsg_5070();
    let (width, height) = (400u32, 120u32);
    let (c0, f0) = (albers.x_0 - 6000.0, albers.y_0 + 2.0 * albers.rho0);
    let file = tempfile::NamedTempFile::new().unwrap();
    {
        let mut encoder = TiffEncoder::new(std::fs::File::create(file.path()).unwrap()).unwrap();
        let mut image = encoder
            .new_image::<colortype::Gray32Float>(width, height)
            .unwrap();
        image.rows_per_strip(1).unwrap();
        // x = c0 + 30 col, y = f0 + 30 row: rows run north in projected y.
        let matrix = [
            30.0, 0.0, 0.0, c0, 0.0, 30.0, 0.0, f0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0,
        ];
        image
            .encoder()
            .write_tag(Tag::ModelTransformationTag, &matrix[..])
            .unwrap();
        image
            .encoder()
            .write_tag(
                Tag::GeoKeyDirectoryTag,
                &[1u16, 1, 0, 2, 1024, 0, 1, 1, 3072, 0, 1, 5070][..],
            )
            .unwrap();
        let data: Vec<f32> = (0..height)
            .flat_map(|r| (0..width).map(move |c| ((c * 7 + r * 13) % 29) as f32 + 1.0))
            .collect();
        image.write_data(&data).unwrap();
    }
    let reader = GeoTiffStreamReader::open(file.path()).unwrap();
    let gt = reader.metadata.geotransform;
    let crs = CrsTransformer::from_crs_or_epsg(Some(5070), None).unwrap();
    // The inverse really does leave the canonical branch here.
    let (x, y) = gt.pixel_center_to_coord(200, 60);
    let (lon, _) = crs.transform_point(x, y).unwrap();
    assert!(
        (lon - albers.lon_origin_rad.to_degrees()).abs() > 180.0,
        "lon {lon}"
    );

    let kernel = ContinuousKernel {
        band: 1,
        spectral_formula: None,
        min_count: None,
        min_mean: None,
        max_mean: None,
        track_quantiles: false,
    };
    let config = MultiResolutionConfig::single(9);
    let mut stream = MultiHorizonStreamer::new(reader, &config, kernel).unwrap();
    let mut actual = HashMap::new();
    loop {
        let batch = stream.fetch_next_batch(64).unwrap();
        if batch.is_empty() {
            break;
        }
        for rec in batch {
            assert!(
                actual.insert(rec.cell_id, rec.accumulator).is_none(),
                "cell {:x} emitted twice",
                rec.cell_id
            );
        }
    }
    assert!(stream.is_finished());

    let mut expected = HashMap::<u64, ContinuousAccumulator>::new();
    for r in 0..height {
        for c in 0..width {
            let val = ((c * 7 + r * 13) % 29) as f64 + 1.0;
            let (x, y) = gt.pixel_center_to_coord(c as usize, r as usize);
            let (lon, lat) = crs.transform_point(x, y).unwrap();
            let key = u64::from(LatLng::new(lat, lon).unwrap().to_cell(Resolution::Nine));
            expected.entry(key).or_default().update(val);
        }
    }
    assert_eq!(actual.len(), expected.len(), "cell sets differ");
    for (key, exp) in &expected {
        let act = &actual[key];
        assert_eq!(act.count, exp.count, "count of {key:x}");
        assert_eq!((act.min, act.max), (exp.min, exp.max), "min/max of {key:x}");
    }
}

/// Wide single-tile WGS84 GeoTIFFs partition their traversal into north-to-south
/// column bands when a full tile-row of active cells would exceed half of
/// `map_budget`, eliminating horizon spills across all four DGGSs while preserving
/// exact cell values and conservative `current_lat_horizon()` bounds.
#[test]
fn wide_tiled_wgs84_evicts_by_column_band_across_all_grids() {
    use crate::helpers::{write_tiled, Crs};
    use dggs_stream_core::aggregator::horizon_streamer::compute_cell_south_lat_for;
    use dggs_stream_core::grid::GridKind;

    let width = 512u32;
    let height = 128u32;
    let pixel_deg = 0.01_f64;
    let crs = Crs::Geographic {
        lon: -115.0,
        lat: 40.0,
        pixel_deg,
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wide_tiled_wgs84.tif");
    write_tiled(&path, (width, height), (32, 32), crs, "-9999", |c, r| {
        ((c * 7 + r * 13) % 29) as f32 + 1.0
    });

    let cases = [
        (GridKind::H3, 7u8),
        (GridKind::A5, 11u8),
        (GridKind::S2, 12u8),
        (GridKind::Healpix, 11u8),
    ];

    for (grid, res) in cases {
        let reader = GeoTiffStreamReader::open(&path).unwrap();
        let gt = reader.metadata.geotransform;
        let mut config = MultiResolutionConfig::single(res);
        config.grid = grid;
        config.aggregation_budget_bytes = 2 * 1024 * 1024; // 2 MiB -> 512 KiB map_budget
        let kernel = ContinuousKernel {
            band: 1,
            spectral_formula: None,
            min_count: None,
            min_mean: None,
            max_mean: None,
            track_quantiles: false,
        };
        let mut stream = MultiHorizonStreamer::new(reader, &config, kernel).unwrap();
        assert!(
            stream.can_evict_early(),
            "{grid:?}: expected early eviction"
        );
        // Verify chunk_refs switched to column-banded traversal rather than strict global North-to-South.
        let chunk_refs = &stream.mosaic().chunk_refs;
        assert!(
            chunk_refs
                .windows(2)
                .any(|w| w[1].north_lat > w[0].north_lat),
            "{grid:?}: expected ColumnBands to reorder chunk_refs into north-to-south bands"
        );

        let mut actual = HashMap::new();
        let mut strictest = f64::INFINITY;
        loop {
            let batch = stream.fetch_next_batch(128).unwrap();
            if batch.is_empty() {
                break;
            }
            let horizon_before = strictest;
            for rec in batch {
                let south = compute_cell_south_lat_for(grid, rec.cell_id);
                assert!(
                    south <= horizon_before,
                    "{grid:?}: cell {:x} (south {south}) emitted after horizon {horizon_before}",
                    rec.cell_id
                );
                assert!(
                    actual.insert(rec.cell_id, rec.accumulator).is_none(),
                    "{grid:?}: cell {:x} emitted twice",
                    rec.cell_id
                );
            }
            strictest = strictest.min(stream.current_lat_horizon());
        }
        assert!(stream.is_finished(), "{grid:?}: stream not finished");
        assert_eq!(
            stream.spill_run_count(),
            0,
            "{grid:?}: ColumnBands should eliminate horizon spills"
        );

        let mut expected = HashMap::<u64, ContinuousAccumulator>::new();
        for r in 0..height {
            for c in 0..width {
                let val = ((c * 7 + r * 13) % 29) as f64 + 1.0;
                let (lon, lat) = gt.pixel_center_to_coord(c as usize, r as usize);
                let key = grid.cell_at(lat, lon, res).unwrap();
                expected.entry(key).or_default().update(val);
            }
        }
        assert_eq!(actual.len(), expected.len(), "{grid:?}: cell sets differ");
        for (key, exp) in &expected {
            let act = &actual[key];
            assert_eq!(act.count, exp.count, "{grid:?}: count of {key:x}");
            assert!(
                (act.sum - exp.sum).abs() <= 1e-9 * exp.sum.abs(),
                "{grid:?}: sum of {key:x}"
            );
        }
    }

    // With a generous budget where one tile-row fits comfortably, standard north-to-south
    // latitude order is preserved without activating ColumnBands.
    let reader = GeoTiffStreamReader::open(&path).unwrap();
    let config = MultiResolutionConfig::single(5);
    let kernel = ContinuousKernel {
        band: 1,
        spectral_formula: None,
        min_count: None,
        min_mean: None,
        max_mean: None,
        track_quantiles: false,
    };
    let stream = MultiHorizonStreamer::new(reader, &config, kernel).unwrap();
    assert!(
        stream
            .mosaic()
            .chunk_refs
            .windows(2)
            .all(|w| w[1].north_lat <= w[0].north_lat),
        "coarse resolution within budget should stay in global north-to-south order"
    );

    // Consumers that drain by the latitude horizon alone (the PMTiles tiler) turn
    // column bands off: the budget that banded above then keeps latitude order.
    let reader = GeoTiffStreamReader::open(&path).unwrap();
    let mut config = MultiResolutionConfig::single(7);
    config.aggregation_budget_bytes = 2 * 1024 * 1024;
    config.column_band_eviction = false;
    let kernel = ContinuousKernel {
        band: 1,
        spectral_formula: None,
        min_count: None,
        min_mean: None,
        max_mean: None,
        track_quantiles: false,
    };
    let stream = MultiHorizonStreamer::new(reader, &config, kernel).unwrap();
    assert!(
        stream
            .mosaic()
            .chunk_refs
            .windows(2)
            .all(|w| w[1].north_lat <= w[0].north_lat),
        "column_band_eviction = false must keep global north-to-south order"
    );
}
