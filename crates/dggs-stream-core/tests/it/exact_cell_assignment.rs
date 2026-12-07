//! Independent reference: index every sample directly, without scanline or cache helpers.
use crate::helpers;

use dggs_stream_core::aggregator::accumulator::ContinuousAccumulator;
use dggs_stream_core::aggregator::multi_horizon::{
    MultiCategoricalHorizonStreamer, MultiResolutionConfig, MultiScanHorizonStreamer,
};
use dggs_stream_core::aggregator::sampling::SamplingPattern;
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
use dggs_stream_core::transfer::TransferMode;
use h3o::{LatLng, Resolution};
use helpers::TestGeoTiffBuilder;
use std::collections::HashMap;

fn pixel_value(col: u32, row: u32) -> f32 {
    if (col + row * 32).is_multiple_of(17) {
        f32::NAN
    } else {
        (1 + (col / 3 + row / 2) % 5) as f32
    }
}

#[test]
fn short_scanline_reentry_and_boundary_match_every_pixel() {
    for (width, lon, lat, step, tilt, resolution) in [
        (
            9,
            179.99317800481052,
            -79.99933372467333,
            0.00016092421954994052,
            0.0002098967973935639,
            9,
        ),
        (
            5,
            179.9933964270366,
            -79.999048780463,
            0.0001,
            0.00013041895539389023,
            9,
        ),
        (5, -180.0, -89.95, 120.0, 0.0, 0),
    ] {
        let (_file, path) = TestGeoTiffBuilder::new(width, 1)
            .origin(lon, lat)
            .epsg(4326)
            .pixel_size(step)
            .create_f32_tempfile(|col, _| (col + 1) as f32);
        let mut reader = GeoTiffStreamReader::open(&path).unwrap();
        let gt = &mut reader.metadata.geotransform;
        gt.c0 = lon - 0.5 * step;
        gt.d = tilt;
        gt.e = -0.0001;
        gt.f0 = lat - 0.5 * tilt - 0.5 * gt.e;
        let gt = *gt;
        let res = Resolution::try_from(resolution).unwrap();
        let cells: Vec<u64> = (0..width)
            .map(|col| {
                let (lon, lat) = gt.pixel_to_coord(col as f64 + 0.5, 0.5);
                LatLng::new(lat, lon).unwrap().to_cell(res).into()
            })
            .collect();
        if width == 5 {
            assert_eq!(cells[0], cells[1]);
            assert_ne!(cells[0], cells[2]);
            assert_eq!(cells[0], cells[3]);
            assert_eq!(cells[0], cells[4]);
        } else {
            // A three-column bisection must not skip column 5's short excursion.
            assert!(cells[..5].iter().all(|&cell| cell == cells[0]));
            assert_ne!(cells[0], cells[5]);
            assert_eq!(cells[0], cells[6]);
            assert_eq!(cells[7], cells[8]);
            assert_ne!(cells[0], cells[8]);
            assert_ne!(cells[5], cells[8]);
        }

        for resolutions in [vec![resolution], vec![resolution, resolution + 1]] {
            let mut expected: HashMap<(u8, u64), (f64, f64)> = HashMap::new();
            let mut expected_classes = HashMap::new();
            for &res in &resolutions {
                for col in 0..width {
                    let (lon, lat) = gt.pixel_to_coord(col as f64 + 0.5, 0.5);
                    let cell = u64::from(
                        LatLng::new(lat, lon)
                            .unwrap()
                            .to_cell(Resolution::try_from(res).unwrap()),
                    );
                    let stats = expected.entry((res, cell)).or_default();
                    stats.0 += 1.0;
                    stats.1 += (col + 1) as f64;
                    expected_classes.insert((res, cell, (col + 1) as i64), 1.0);
                }
            }
            let config =
                MultiResolutionConfig::new(resolutions).with_transfer(TransferMode::AssignCenters);
            let mut reader = GeoTiffStreamReader::open(&path).unwrap();
            reader.metadata.geotransform = gt;
            let mut streamer = MultiScanHorizonStreamer::new(reader, &config).unwrap();
            let mut actual = HashMap::new();
            loop {
                let batch = streamer.fetch_next_batch(7).unwrap();
                if batch.is_empty() {
                    break;
                }
                for rec in batch {
                    assert!(actual
                        .insert(
                            (rec.resolution, rec.cell_id),
                            (rec.accumulator.count, rec.accumulator.sum),
                        )
                        .is_none());
                }
            }
            assert_eq!(
                actual, expected,
                "continuous reentry at resolution {resolution}"
            );

            let mut reader = GeoTiffStreamReader::open(&path).unwrap();
            reader.metadata.geotransform = gt;
            let mut streamer = MultiCategoricalHorizonStreamer::new(reader, &config).unwrap();
            let mut actual_classes = HashMap::new();
            loop {
                let batch = streamer.fetch_next_batch(7).unwrap();
                if batch.is_empty() {
                    break;
                }
                for rec in batch {
                    rec.accumulator.for_each_class(|class, count| {
                        assert!(actual_classes
                            .insert((rec.resolution, rec.cell_id, class), count)
                            .is_none());
                    });
                }
            }
            assert_eq!(actual_classes, expected_classes);
        }
    }
}

#[test]
fn supersampling_matches_direct_h3_per_cell_and_per_class() {
    // Includes the neighborhood of a known nearest-centroid mismatch, high latitudes,
    // and a raster crossing +180 degrees longitude.
    for (lon, lat, epsg, pixel_size, b, d) in [
        (-153.6792, -74.8768, 4326, 0.0004, 0.0, 0.0),
        (-122.45, 37.85, 4326, 0.0004, 0.0, 0.0),
        (25.0, 80.0, 4326, 0.0004, 0.0, 0.0),
        (179.999, 10.0, 4326, 0.0004, 0.0, 0.0),
        (-122.45, 37.85, 4326, 0.0004, 0.0003, 0.005),
        (-122.45, 37.85, 4326, 0.0004, -0.0007, 0.0),
        (-13631000.0, 4551000.0, 3857, 40.0, 30.0, 500.0),
        (-13631000.0, 4551000.0, 3857, 40.0, -70.0, 0.0),
    ] {
        let (_file, path) = TestGeoTiffBuilder::new(32, 32)
            .origin(lon, lat)
            .epsg(epsg)
            .pixel_size(pixel_size)
            .create_f32_tempfile(pixel_value);
        for pattern in [
            SamplingPattern::center(),
            SamplingPattern::rgss(),
            SamplingPattern::five_point(),
            SamplingPattern::gaussian_five_point(),
            SamplingPattern::hex_seven_point(),
            SamplingPattern::sixteen_point(),
        ] {
            for bbox in [None, Some([-122.46, 37.87, -122.40, 37.96])] {
                for resolutions in [vec![8], vec![7, 8, 9]] {
                    let mut reader = GeoTiffStreamReader::open(&path).unwrap();
                    // Override the affine geometry to isolate walker behavior from TIFF tags.
                    reader.metadata.geotransform.b = b;
                    reader.metadata.geotransform.d = d;
                    let gt = reader.metadata.geotransform;
                    let mut expected: HashMap<(u8, u64), ContinuousAccumulator> = HashMap::new();
                    let mut classes: HashMap<(u8, u64, i64), f64> = HashMap::new();
                    for row in 0..32 {
                        for col in 0..32 {
                            let value = pixel_value(col, row);
                            if !value.is_finite() {
                                continue;
                            }
                            for sample in &pattern.points {
                                let (x, y) = gt
                                    .pixel_to_coord(col as f64 + sample.dx, row as f64 + sample.dy);
                                let (x, y) = if epsg == 3857 {
                                    (
                                        (x / 6378137.0).to_degrees(),
                                        (2.0 * (y / 6378137.0).exp().atan()
                                            - std::f64::consts::FRAC_PI_2)
                                            .to_degrees(),
                                    )
                                } else {
                                    (x, y)
                                };
                                if let Some([min_x, min_y, max_x, max_y]) = bbox {
                                    if x < min_x || x > max_x || y < min_y || y > max_y {
                                        continue;
                                    }
                                }
                                for &res in &resolutions {
                                    let cell: u64 = LatLng::new(y, x)
                                        .unwrap()
                                        .to_cell(Resolution::try_from(res).unwrap())
                                        .into();
                                    expected
                                        .entry((res, cell))
                                        .or_default()
                                        .update_weighted(value as f64, sample.weight);
                                    *classes.entry((res, cell, value as i64)).or_default() +=
                                        sample.weight;
                                }
                            }
                        }
                    }
                    let mut config = MultiResolutionConfig::new(resolutions)
                        .with_transfer(TransferMode::AssignCenters);
                    config.sampling = pattern.clone();
                    config.bbox = bbox;
                    let mut streamer = MultiScanHorizonStreamer::new(reader, &config).unwrap();
                    let mut actual = HashMap::new();
                    loop {
                        let batch = streamer.fetch_next_batch(7).unwrap();
                        if batch.is_empty() {
                            break;
                        }
                        for rec in batch {
                            assert!(
                                actual
                                    .insert((rec.resolution, rec.cell_id), rec.accumulator)
                                    .is_none(),
                                "duplicate cell emitted"
                            );
                        }
                    }
                    assert_eq!(
                        actual.len(),
                        expected.len(),
                        "cell set differs at {lon},{lat}, pattern {pattern:?}"
                    );
                    for (key, reference) in &expected {
                        let got = actual.get(key).expect("missing reference cell");
                        assert!(
                            (got.count - reference.count).abs() < 1e-8,
                            "count mismatch for {key:?} at {lon},{lat}: {} vs {}",
                            got.count,
                            reference.count
                        );
                        assert!((got.sum - reference.sum).abs() < 1e-7);
                        assert!((got.m2 - reference.m2).abs() < 1e-7);
                        assert_eq!(got.min, reference.min);
                        assert_eq!(got.max, reference.max);
                    }
                    let mut reader = GeoTiffStreamReader::open(&path).unwrap();
                    reader.metadata.geotransform = gt;
                    let mut streamer =
                        MultiCategoricalHorizonStreamer::new(reader, &config).unwrap();
                    let mut actual_classes = HashMap::new();
                    let mut actual_cells = HashMap::new();
                    loop {
                        let batch = streamer.fetch_next_batch(7).unwrap();
                        if batch.is_empty() {
                            break;
                        }
                        for rec in batch {
                            assert!(actual_cells
                                .insert((rec.resolution, rec.cell_id), rec.accumulator.total_count)
                                .is_none());
                            rec.accumulator.for_each_class(|class, count| {
                                assert!(actual_classes
                                    .insert((rec.resolution, rec.cell_id, class), count)
                                    .is_none());
                            });
                        }
                    }
                    assert_eq!(actual_cells.len(), expected.len());
                    assert_eq!(actual_classes.len(), classes.len());
                    for (key, count) in classes {
                        assert!(
                            (actual_classes.get(&key).expect("missing reference class") - count)
                                .abs()
                                < 1e-8
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn nan_nodata_preserves_finite_raster_values() {
    for marker in ["nan", "NaN"] {
        let (_file, path) = TestGeoTiffBuilder::new(32, 32)
            .origin(-122.45, 37.85)
            .pixel_size(0.00001)
            .gdal_nodata(marker)
            .create_f32_tempfile(pixel_value);
        for pattern in [SamplingPattern::center(), SamplingPattern::five_point()] {
            let mut config = MultiResolutionConfig::new(vec![7, 8]);
            config.sampling = pattern;
            let mut streamer =
                MultiScanHorizonStreamer::new(GeoTiffStreamReader::open(&path).unwrap(), &config)
                    .unwrap();
            let mut totals: HashMap<u8, (f64, f64)> = HashMap::new();
            loop {
                let batch = streamer.fetch_next_batch(7).unwrap();
                if batch.is_empty() {
                    break;
                }
                for rec in batch {
                    let total = totals.entry(rec.resolution).or_default();
                    total.0 += rec.accumulator.count;
                    total.1 += rec.accumulator.sum;
                }
            }
            let finite: Vec<_> = (0..32)
                .flat_map(|r| (0..32).map(move |c| pixel_value(c, r)))
                .filter(|v| v.is_finite())
                .collect();
            for res in [7, 8] {
                let (count, sum) = totals[&res];
                assert!((count - finite.len() as f64).abs() < 1e-8);
                assert!((sum - finite.iter().map(|v| *v as f64).sum::<f64>()).abs() < 1e-8);
            }
        }
    }
}

#[test]
fn fractional_integer_nodata_does_not_exclude_pixel_values() {
    let (_file, path) = TestGeoTiffBuilder::new(16, 16)
        .origin(-122.45, 37.85)
        .pixel_size(0.0001)
        .gdal_nodata("1.9")
        .create_constant_tempfile(1u8);
    let config = MultiResolutionConfig::single(7);
    let mut streamer =
        MultiScanHorizonStreamer::new(GeoTiffStreamReader::open(&path).unwrap(), &config).unwrap();
    let mut count = 0.0;
    loop {
        let batch = streamer.fetch_next_batch(16).unwrap();
        if batch.is_empty() {
            break;
        }
        count += batch.iter().map(|rec| rec.accumulator.count).sum::<f64>();
    }
    assert_eq!(count, 256.0);
}

#[test]
fn compact_adjacent_resolutions_are_rejected() {
    let (_file, path) = TestGeoTiffBuilder::new(8, 8)
        .origin(-122.45, 37.85)
        .pixel_size(0.001)
        .create_f32_tempfile(|_, _| 1.0);
    let mut config = MultiResolutionConfig::new(vec![7, 8]);
    config.compact_children = true;

    let err =
        match MultiScanHorizonStreamer::new(GeoTiffStreamReader::open(&path).unwrap(), &config) {
            Ok(_) => panic!("adjacent compact resolutions should be rejected"),
            Err(err) => err,
        };
    assert!(err.to_string().contains("duplicate parent cells"));

    config.resolutions = vec![7, 9];
    assert!(
        MultiScanHorizonStreamer::new(GeoTiffStreamReader::open(&path).unwrap(), &config).is_ok()
    );
}

#[test]
fn bbox_keeps_subpixel_samples_when_center_is_outside() {
    let (_file, path) = TestGeoTiffBuilder::new(1, 1)
        .origin(0.0, 1.0)
        .pixel_size(1.0)
        .create_f32_tempfile(|_, _| 7.0);
    let mut config = MultiResolutionConfig::single(5).with_transfer(TransferMode::AssignCenters);
    config.sampling = SamplingPattern::five_point();
    config.bbox = Some([0.1, 0.7, 0.3, 0.9]);

    let mut continuous =
        MultiScanHorizonStreamer::new(GeoTiffStreamReader::open(&path).unwrap(), &config).unwrap();
    let mut categorical =
        MultiCategoricalHorizonStreamer::new(GeoTiffStreamReader::open(&path).unwrap(), &config)
            .unwrap();
    let records = continuous.fetch_next_batch(10).unwrap();
    let categories = categorical.fetch_next_batch(10).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(categories.len(), 1);
    assert!((records[0].accumulator.count - 0.2).abs() < 1e-10);
    assert!((records[0].accumulator.sum - 1.4).abs() < 1e-10);
    assert!((categories[0].accumulator.total_count - 0.2).abs() < 1e-10);
}

#[test]
fn boundary_assignments_do_not_depend_on_worker_partitioning() {
    // Place a pixel center at an H3 vertex after a long row prefix. Different
    // budgets split rows into different jobs; all must use absolute coordinates.
    let cell = LatLng::new(37.8, -122.4).unwrap().to_cell(Resolution::Nine);
    let vertex = cell.boundary()[0];
    let step = 0.00037;
    let (_file, path) = TestGeoTiffBuilder::new(4096, 2)
        .origin(vertex.lng() - 1023.5 * step, vertex.lat() + 0.5 * step)
        .pixel_size(step)
        .epsg(4326)
        .create_f32_tempfile(|col, _| (1 + col % 7) as f32);
    let reader = GeoTiffStreamReader::open(&path).unwrap();
    let gt = reader.metadata.geotransform;
    for resolutions in [vec![9], vec![8, 9]] {
        let mut expected = HashMap::<u64, (f64, f64)>::new();
        for row in 0..2 {
            for col in 0..4096 {
                let (lon, lat) = gt.pixel_center_to_coord(col, row);
                for &res in &resolutions {
                    let key = LatLng::new(lat, lon)
                        .unwrap()
                        .to_cell(Resolution::try_from(res).unwrap())
                        .into();
                    let acc = expected.entry(key).or_default();
                    acc.0 += 1.0;
                    acc.1 += (1 + col % 7) as f64;
                }
            }
        }
        for budget in [64 * 1024, 64 * 1024 * 1024] {
            let mut config = MultiResolutionConfig::new(resolutions.clone())
                .with_transfer(TransferMode::AssignCenters);
            config.aggregation_budget_bytes = budget * resolutions.len();
            let mut stream = MultiScanHorizonStreamer::new(reader.clone(), &config).unwrap();
            let mut actual = HashMap::new();
            while !stream.is_finished() {
                for rec in stream.fetch_next_batch(37).unwrap() {
                    assert!(actual
                        .insert(rec.cell_id, (rec.accumulator.count, rec.accumulator.sum))
                        .is_none());
                }
            }
            assert_eq!(actual, expected);
        }
    }
}

/// North-up WGS84 and Web Mercator rows take the row-shared coordinate path for H3.
/// Straddling H3 cell vertices in one-ULP pixel steps, every pixel must land in the
/// cell its own centre indexes to, at each requested resolution.
#[test]
fn h3_affine_rows_match_direct_indexing_at_cell_vertices() {
    use dggs_stream_core::crs::transformer::CrsTransformer;
    use dggs_stream_core::GridKind;

    const WIDTH: u32 = 64;
    const HEIGHT: u32 = 16;
    let resolutions = [7u8, 11];
    for (lon, lat) in [(-122.0, 39.0), (179.99, -17.0)] {
        let cell = GridKind::H3.cell_at(lat, lon, 11).unwrap();
        let mut vertices = [(0.0, 0.0); 10];
        let n = GridKind::H3.boundary_lng_lat(cell, &mut vertices);
        for &(v_lon, v_lat) in &vertices[..n] {
            for epsg in [4326u16, 3857] {
                let crs = CrsTransformer::from_crs_or_epsg(Some(u32::from(epsg)), None).unwrap();
                let (x, y) = if epsg == 3857 {
                    (
                        6_378_137.0 * v_lon.to_radians(),
                        6_378_137.0 * v_lat.to_radians().tan().asinh(),
                    )
                } else {
                    (v_lon, v_lat)
                };
                let (_file, path) = TestGeoTiffBuilder::new(WIDTH, HEIGHT)
                    .epsg(epsg)
                    .create_f32_tempfile(|col, row| (1 + col + row * WIDTH) as f32);
                let mut reader = GeoTiffStreamReader::open(&path).unwrap();
                let gt = &mut reader.metadata.geotransform;
                let (a, e) = (x.next_up() - x, y.next_down() - y);
                (gt.a, gt.b, gt.d, gt.e) = (a, 0.0, 0.0, e);
                gt.c0 = x - (f64::from(WIDTH) / 2.0 + 0.5) * a;
                gt.f0 = y - (f64::from(HEIGHT) / 2.0 + 0.5) * e;
                let gt = *gt;

                let mut expected = HashMap::new();
                for row in 0..HEIGHT {
                    for col in 0..WIDTH {
                        let (px, py) =
                            gt.pixel_to_coord(f64::from(col) + 0.5, f64::from(row) + 0.5);
                        let (p_lon, p_lat) = crs.transform_point(px, py).unwrap();
                        for &res in &resolutions {
                            let cell = u64::from(
                                LatLng::new(p_lat, p_lon)
                                    .unwrap()
                                    .to_cell(Resolution::try_from(res).unwrap()),
                            );
                            expected.insert((res, i64::from(1 + col + row * WIDTH)), cell);
                        }
                    }
                }

                let config = MultiResolutionConfig::new(resolutions.to_vec());
                let mut streamer = MultiCategoricalHorizonStreamer::new(reader, &config).unwrap();
                let mut actual = HashMap::new();
                loop {
                    let batch = streamer.fetch_next_batch(64).unwrap();
                    if batch.is_empty() {
                        break;
                    }
                    for rec in batch {
                        rec.accumulator.for_each_class(|class, _| {
                            assert!(actual
                                .insert((rec.resolution, class), rec.cell_id)
                                .is_none());
                        });
                    }
                }
                assert_eq!(
                    actual, expected,
                    "EPSG:{epsg} vertex ({v_lon}, {v_lat}) of {cell:x}"
                );
            }
        }
    }
}
