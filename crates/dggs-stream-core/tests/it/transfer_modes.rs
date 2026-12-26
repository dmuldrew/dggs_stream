//! The `interpolate` and `overlay` transfer modes against analytic rasters, on every grid.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use dggs_stream_core::aggregator::multi_horizon::{
    MultiCategoricalHorizonStreamer, MultiResolutionConfig, MultiScanHorizonStreamer,
};
use dggs_stream_core::aggregator::ContinuousAccumulator;
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
use dggs_stream_core::raster::mosaic::{MosaicReader, OverlapRule};
use dggs_stream_core::resolution::area_matched_resolution;
use dggs_stream_core::transfer::{Interpolation, TransferMode};
use dggs_stream_core::GridKind;

use crate::helpers::TestGeoTiffBuilder;

const ORIGIN: (f64, f64) = (-122.45, 37.80);
const PIXEL: f64 = 0.001;
const W: u32 = 60;
const H: u32 = 48;

/// A field linear in longitude and latitude.
fn plane(lon: f64, lat: f64) -> f64 {
    1000.0 + 4000.0 * (lon - ORIGIN.0) - 2500.0 * (lat - ORIGIN.1)
}

fn pixel_centre(c: u32, r: u32) -> (f64, f64) {
    (
        ORIGIN.0 + PIXEL * (f64::from(c) + 0.5),
        ORIGIN.1 - PIXEL * (f64::from(r) + 0.5),
    )
}

fn scan(path: &Path, config: &MultiResolutionConfig) -> BTreeMap<u64, ContinuousAccumulator> {
    let reader = GeoTiffStreamReader::open(path).unwrap();
    let streamer = MultiScanHorizonStreamer::new(reader, config).unwrap();
    if config.transfer.is_auto() {
        assert!(!streamer.transfer_mode().is_auto());
    } else {
        assert_eq!(streamer.transfer_mode(), config.transfer);
    }
    collect_cells(streamer)
}

fn collect_cells(mut streamer: MultiScanHorizonStreamer) -> BTreeMap<u64, ContinuousAccumulator> {
    let mut cells = BTreeMap::new();
    while streamer
        .drain_completed_into(777, |_, rec| {
            assert!(
                cells.insert(rec.cell_id, rec.accumulator).is_none(),
                "cell twice"
            );
        })
        .unwrap()
        > 0
    {}
    assert!(streamer.is_finished());
    assert_eq!(streamer.current_lat_horizon(), f64::NEG_INFINITY);
    cells
}

fn config(grid: GridKind, res: u8, transfer: TransferMode) -> MultiResolutionConfig {
    let mut config = MultiResolutionConfig::single(res).with_grid(grid);
    config.transfer = transfer;
    config
}

/// The resolution whose cells match the test pixels, plus `offset`.
fn matched(grid: GridKind, offset: i32) -> u8 {
    let pixel_m2 = 111_320.0 * PIXEL * 111_320.0 * PIXEL * ORIGIN.1.to_radians().cos();
    (i32::from(area_matched_resolution(grid, pixel_m2)) + offset) as u8
}

#[test]
fn auto_assigns_centers_where_a_block_would_hold_too_many_cells() {
    let (_tmp, path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(|c, r| ((3 * c + r) % 23) as f32);
    let paths = [path.clone()];
    let bilinear = TransferMode::Interpolate(Interpolation::Bilinear);
    let (overlay, centers) = (TransferMode::OVERLAY, TransferMode::AssignCenters);
    // A pixel measures about 9800 m2. An interpolated block can be one pixel, an overlay block
    // is a row of 60: too many cells for neither, for the row only, and for both.
    for (grid, res, continuous, other) in [
        (GridKind::H3, 15, bilinear, overlay),
        (GridKind::S2, 20, bilinear, overlay),
        (GridKind::S2, 26, bilinear, centers),
        (GridKind::S2, 30, centers, centers),
        (GridKind::A5, 26, bilinear, centers),
        (GridKind::A5, 30, centers, centers),
        (GridKind::Healpix, 19, bilinear, overlay),
        (GridKind::Healpix, 25, bilinear, centers),
        (GridKind::Healpix, 29, centers, centers),
    ] {
        let mosaic = MosaicReader::open(&paths, None, None, OverlapRule::default()).unwrap();
        let cfg = config(grid, res, TransferMode::Auto);
        let auto = TransferMode::Auto;
        let resolved = [
            auto.resolve_for_mosaic(&mosaic, &cfg, false),
            auto.resolve_for_mosaic(&mosaic, &cfg, true),
            auto.resolve_for_multiband(&mosaic, &cfg),
            auto.resolve_for_ground_area(&mosaic, &cfg),
        ];
        assert_eq!(resolved, [continuous, other, other, other], "{grid} {res}");
        // Only overlay can apply a coverage threshold.
        let mut covered = cfg.clone();
        covered.valid_coverage_threshold = Some(0.5);
        let covered = auto.resolve_for_mosaic(&mosaic, &covered, false);
        assert_eq!(covered, overlay, "{grid} {res}");

        if continuous == centers {
            let cells = scan(&path, &cfg);
            assert_eq!(cells.len(), (W * H) as usize, "{grid} {res}");
            // The mode that `auto` avoids is refused.
            let reader = GeoTiffStreamReader::open(&path).unwrap();
            let error = MultiScanHorizonStreamer::new(reader, &config(grid, res, bilinear))
                .and_then(|mut s| s.drain_completed_into(1, |_, _| {}))
                .unwrap_err();
            assert!(error.to_string().contains("coarser resolution"), "{error}");
        }
    }
}

#[test]
fn parallel_overlay_matches_serial_on_all_grids() {
    let (_tmp, path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(|c, r| ((3 * c + r) % 23) as f32);
    for grid in GridKind::ALL {
        for mass_preserve in [false, true] {
            let mut cfg = config(
                grid,
                matched(grid, 0),
                TransferMode::Overlay {
                    weighted: true,
                    mass_preserve,
                },
            );
            cfg.custom_nodata = Some(0.0);
            if !mass_preserve {
                cfg.valid_coverage_threshold = Some(0.8);
            }
            let expected = scan(&path, &cfg);
            assert!(expected.len() > 128);
            cfg.aggregation_workers = Some(4);
            assert_eq!(
                scan(&path, &cfg),
                expected,
                "{grid} mass_preserve={mass_preserve}"
            );
        }
    }
}

#[test]
fn polar_overlay_counts_every_pixel_once_at_its_own_pole() {
    // proj4rs maps the far pole to the projection center, where the near pole is.
    let (_tmp, path) = TestGeoTiffBuilder::new(60, 50)
        .origin(-60_000.0, 50_000.0)
        .pixel_size(2000.0)
        .create_f32_tempfile(|c, r| (1 + (c + 3 * r) % 31) as f32);
    for (crs, sign) in [("EPSG:3413", 1.0), ("EPSG:3031", -1.0)] {
        for (grid, res) in [
            (GridKind::H3, 3),
            (GridKind::S2, 7),
            (GridKind::A5, 6),
            (GridKind::Healpix, 6),
        ] {
            let mut cfg = config(grid, res, TransferMode::OVERLAY);
            cfg.custom_crs = Some(crs.into());
            let cells = scan(&path, &cfg);
            let total: f64 = cells.values().map(|a| a.count).sum();
            assert!((total - 3000.0).abs() < 1e-6, "{crs} {grid}: {total}");
            for &cell in cells.keys() {
                let (lat, _) = grid.center_lat_lng(cell).unwrap();
                assert!(lat * sign > 0.0, "{crs} {grid}: cell at latitude {lat}");
            }
        }
    }
}

#[test]
fn cells_with_a_corner_at_the_pole_take_every_sub_cell_sample() {
    use dggs_stream_core::aggregator::SamplingPattern;
    // A polar projection maps the pole's two longitudes in such a cell's outline to one pixel.
    let (_tmp, path) = TestGeoTiffBuilder::new(60, 50)
        .origin(-60_000.0, 50_000.0)
        .pixel_size(2000.0)
        .create_f32_tempfile(|c, r| (c + 3 * r) as f32);
    for (crs, pole) in [("EPSG:3413", 90.0), ("EPSG:3031", -90.0)] {
        for (grid, res) in [
            (GridKind::H3, 5),
            (GridKind::S2, 9),
            (GridKind::A5, 8),
            (GridKind::Healpix, 8),
        ] {
            let mut cfg = config(
                grid,
                res,
                TransferMode::Interpolate(Interpolation::Bilinear),
            );
            cfg.custom_crs = Some(crs.into());
            cfg.sampling = SamplingPattern::sixteen_point();
            let cells = scan(&path, &cfg);
            for lon in [-179.0, -134.0, -89.0, -44.0, 1.0, 46.0, 91.0, 136.0] {
                let cell = grid.cell_at(pole * 0.999_999, lon, res).unwrap();
                let a = &cells[&cell];
                assert!(a.max > a.min, "{crs} {grid} {cell:x}: one value, {}", a.min);
            }
        }
    }
}

#[test]
fn oversized_parallel_overlay_cells_retry_without_losing_or_repeating_pixels() {
    // Narrow columns and tall rows: the mean cell area fits the worker gate,
    // yet one cell can intersect over 1,024 columns within a single row.
    let (_tmp, path) = TestGeoTiffBuilder::new(2048, 8)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size_xy(0.000002, 0.25)
        .create_f32_tempfile(|c, r| (1 + (c + 3 * r) % 31) as f32);
    let mut cfg = config(
        GridKind::H3,
        8,
        TransferMode::Overlay {
            weighted: false,
            mass_preserve: false,
        },
    );
    let touched = scan(&path, &cfg);
    assert!(touched.len() > 128);
    assert!(touched.values().any(|a| a.count > 1024.0));
    cfg.aggregation_workers = Some(4);
    assert_eq!(scan(&path, &cfg), touched);

    for mass_preserve in [false, true] {
        cfg.transfer = TransferMode::Overlay {
            weighted: true,
            mass_preserve,
        };
        cfg.aggregation_workers = Some(1);
        let serial = scan(&path, &cfg);
        cfg.aggregation_workers = Some(4);
        assert_eq!(scan(&path, &cfg), serial);
    }
}

#[test]
fn sampling_fills_cells_finer_than_pixels_with_interpolated_values() {
    let (_tmp, path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(|c, r| {
            let (lon, lat) = pixel_centre(c, r);
            plane(lon, lat) as f32
        });
    for grid in GridKind::ALL {
        // Two steps finer than the pixels: several cells per pixel.
        let res = matched(grid, 2);
        let centres = scan(&path, &config(grid, res, TransferMode::AssignCenters));
        for method in [
            Interpolation::Nearest,
            Interpolation::Bilinear,
            Interpolation::Bicubic,
            Interpolation::Lanczos,
        ] {
            let sampled = scan(&path, &config(grid, res, TransferMode::Interpolate(method)));
            // Center assignment leaves most fine cells empty; sampling fills them.
            assert!(
                sampled.len() > 3 * centres.len(),
                "{grid} {method:?}: {} sampled vs {} assigned",
                sampled.len(),
                centres.len()
            );
            let mut worst = 0.0f64;
            for (&cell, acc) in &sampled {
                assert_eq!(acc.count, 1.0);
                let (lat, lng) = grid.center_lat_lng(cell).unwrap();
                // Every sampled cell's center is on the raster.
                assert!(lng >= ORIGIN.0 && lng <= ORIGIN.0 + PIXEL * f64::from(W));
                assert!(lat <= ORIGIN.1 && lat >= ORIGIN.1 - PIXEL * f64::from(H));
                // Away from the border, where kernels are not clamped.
                let col = (lng - ORIGIN.0) / PIXEL;
                let row = (ORIGIN.1 - lat) / PIXEL;
                if col > 3.5 && col < f64::from(W) - 3.5 && row > 3.5 && row < f64::from(H) - 3.5 {
                    worst = worst.max((acc.mean() - plane(lng, lat)).abs());
                }
            }
            // f32 pixels hold the plane to about 1e-4; one pixel spans 4 units.
            let tolerance = match method {
                Interpolation::Nearest => 4.0,
                Interpolation::Bilinear | Interpolation::Bicubic => 2e-3,
                Interpolation::Lanczos => 0.2,
            };
            assert!(worst < tolerance, "{grid} {method:?}: off by {worst}");
            if method == Interpolation::Nearest {
                assert!(worst > 0.1, "nearest should show the pixel steps");
            }
        }
        // Every cell with a pixel center is also sampled.
        let sampled = scan(
            &path,
            &config(
                grid,
                res,
                TransferMode::Interpolate(Interpolation::Bilinear),
            ),
        );
        assert!(
            centres.keys().all(|cell| sampled.contains_key(cell)),
            "{grid}"
        );
    }
}

#[test]
fn full_width_interpolation_matches_every_h3_centre_in_the_latitude_band() {
    let grid = GridKind::H3;
    let config = config(grid, 2, TransferMode::Interpolate(Interpolation::Nearest));
    for west in [-180.0, 0.0] {
        let (_tmp, path) = TestGeoTiffBuilder::new(360, 8)
            .origin(west, 4.0)
            .pixel_size(1.0)
            .create_f32_tempfile(|col, _| (west + f64::from(col)).rem_euclid(360.0) as f32);
        let actual: BTreeMap<_, _> = scan(&path, &config)
            .into_iter()
            .map(|(cell, acc)| (cell, acc.mean()))
            .collect();

        // Enumerate H3 independently of the transfer kernel's candidate bounding box.
        let expected: BTreeMap<_, _> = h3o::CellIndex::base_cells()
            .flat_map(|base| base.children(h3o::Resolution::Two))
            .filter_map(|cell| {
                let id = u64::from(cell);
                let (lat, lon) = grid.center_lat_lng(id).unwrap();
                ((0.0..8.0).contains(&(4.0 - lat))).then_some((id, lon.floor().rem_euclid(360.0)))
            })
            .collect();
        assert_eq!(actual.len(), expected.len(), "raster starts at {west}");
        assert_eq!(actual, expected, "raster starts at {west}");
    }
}

#[test]
fn full_width_overlay_matches_a_regional_scan_inside_the_longitude_gap() {
    let grid = GridKind::H3;
    let config = config(grid, 4, TransferMode::OVERLAY);
    let make_tile = |west, width, col_offset| {
        TestGeoTiffBuilder::new(width, 2)
            .origin(west, 0.25)
            .pixel_size(0.25)
            .create_f32_tempfile(|c, r| ((c + col_offset) % 17 + r) as f32)
    };
    for west in [-180.0, 0.0] {
        let (_global, path) = make_tile(west, 1440, 0);
        let actual = scan(&path, &config);
        // Same pixels around the omitted strip, with ample margins on both sides.
        let (_region, path) = make_tile(west + 330.0, 64, 1320);
        let mut checked = 0;
        for (id, expected) in scan(&path, &config) {
            let (_, lon) = grid.center_lat_lng(id).unwrap();
            if (336.0..339.0).contains(&(lon - west).rem_euclid(360.0)) {
                let cell = actual
                    .get(&id)
                    .expect("global overlay missed regional cell");
                assert!((cell.count - expected.count).abs() < 1e-8);
                assert!((cell.sum - expected.sum).abs() < 1e-7);
                checked += 1;
            }
        }
        assert!(checked > 0);
    }
}

#[test]
fn overlay_counts_both_sides_of_each_global_longitude_seam() {
    let grid = GridKind::H3;
    let tile = |west: i32, width, epsg| {
        let unit = if epsg == 3857 {
            6_378_137.0 * 1_f64.to_radians()
        } else {
            1.0
        };
        TestGeoTiffBuilder::new(width, 4)
            .epsg(epsg)
            .origin(f64::from(west) * unit, 0.5 * unit)
            .pixel_size(0.25 * unit)
            .create_f32_tempfile(|c, _| {
                if (west * 4 + c as i32).rem_euclid(720) < 360 {
                    3.0
                } else {
                    11.0
                }
            })
    };
    for (west, epsg) in [(-180, 4326), (0, 4326), (-180, 3857), (0, 3857)] {
        let (_global, full) = tile(west, 1440, epsg);
        let (_region, region) = tile(west - 4, 32, epsg);
        for (weighted, mass_preserve) in [(true, false), (true, true), (false, false)] {
            let config = config(
                grid,
                4,
                TransferMode::Overlay {
                    weighted,
                    mass_preserve,
                },
            );
            let global = scan(&full, &config);
            let mut crossing = 0;
            for (id, reference) in scan(&region, &config) {
                // Only cells straddling the seam receive both 3 and 11.
                if reference.min == reference.max {
                    continue;
                }
                crossing += 1;
                let cell = &global[&id];
                assert_eq!((cell.min, cell.max), (3.0, 11.0), "seam {west}, cell {id}");
                assert!((cell.count - reference.count).abs() < 1e-8);
                assert!((cell.sum - reference.sum).abs() < 1e-7);
            }
            assert!(crossing > 0);
        }
    }
}

#[test]
fn seam_pieces_in_one_source_pixel_are_one_observation() {
    let (_tmp, path) = TestGeoTiffBuilder::new(1, 1)
        .origin(-180.0, 0.125)
        .pixel_size_xy(360.0, 0.25)
        .create_f32_tempfile(|_, _| 7.0);
    for weighted in [true, false] {
        let mode = TransferMode::Overlay {
            weighted,
            mass_preserve: false,
        };
        let cells = scan(&path, &config(GridKind::H3, 4, mode));
        assert!(!cells.is_empty());
        for acc in cells.values() {
            if !weighted {
                assert_eq!(acc.count, 1.0);
            }
            assert_eq!(acc.sum_w2, acc.count * acc.count);
        }
    }
}

#[test]
fn projected_mosaic_keeps_cells_across_uncertified_tile_bounds() {
    let tile = |width, start_col| {
        TestGeoTiffBuilder::new(width, 16)
            .epsg(2154)
            .origin(700_000.0 + 100.0 * f64::from(start_col), 6_600_000.0)
            .pixel_size(100.0)
            .create_f32_tempfile(|col, _| if col + start_col < 16 { 3.0 } else { 11.0 })
    };
    let (_full, full_path) = tile(32, 0);
    let (_left, left_path) = tile(16, 0);
    let (_right, right_path) = tile(16, 16);
    let config = config(GridKind::H3, 9, TransferMode::OVERLAY);
    let expected = scan(&full_path, &config);
    assert!(expected.values().any(|a| a.min == 3.0 && a.max == 11.0));

    let mut mosaic =
        MosaicReader::open(&[left_path, right_path], None, None, OverlapRule::First).unwrap();
    let right = &mut mosaic.tiles[1];
    assert!(!right.crs_transformer.bounds_certified());
    // Inject an underestimated western extent. This exercises the safety
    // contract independently of the projection sampler's current probe spacing.
    right.bounds_wgs84[0] = right.bounds_wgs84[2] - 0.00001;
    let actual =
        collect_cells(MultiScanHorizonStreamer::new_mosaic(mosaic.into(), &config).unwrap());
    assert!(expected.keys().eq(actual.keys()));
    for (id, a) in actual {
        let reference = &expected[&id];
        assert_eq!((a.min, a.max), (reference.min, reference.max));
        assert!((a.count - reference.count).abs() < 1e-8, "count for {id}");
        assert!((a.sum - reference.sum).abs() < 1e-7, "sum for {id}");
    }
}

/// A float32 GeoTIFF of `cols` x `rows` pixels in strips of 16 rows, placed by the affine
/// `[x0, dx/dcol, dx/drow, y0, dy/dcol, dy/drow]`.
fn write_affine_f32(
    path: &Path,
    (cols, rows): (u32, u32),
    epsg: u16,
    [x0, a, b, y0, d, e]: [f64; 6],
    value: impl Fn(u32, u32) -> f32,
) {
    use tiff::encoder::{colortype::Gray32Float, TiffEncoder};
    use tiff::tags::Tag;
    let matrix = [
        a, b, 0.0, x0, d, e, 0.0, y0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0,
    ];
    let (model, key) = if epsg == 4326 { (2, 2048) } else { (1, 3072) };
    let geokeys = [1, 1, 0, 2, 1024, 0, 1, model, key, 0, 1, epsg];
    let mut encoder = TiffEncoder::new(std::fs::File::create(path).unwrap()).unwrap();
    let mut image = encoder.new_image::<Gray32Float>(cols, rows).unwrap();
    image.rows_per_strip(16).unwrap();
    let tags = image.encoder();
    tags.write_tag(Tag::Unknown(34264), &matrix[..]).unwrap();
    tags.write_tag(Tag::Unknown(34735), &geokeys[..]).unwrap();
    let data: Vec<f32> = (0..rows)
        .flat_map(|r| (0..cols).map(move |c| (c, r)))
        .map(|(c, r)| value(c, r))
        .collect();
    image.write_data(&data).unwrap();
}

/// Overlapping files in several projections, some rotated, give each cell what the files give
/// it one by one after every pixel another file owns is blanked. The owner of a pixel is
/// worked out here from the files' affines, not with the reader's own ownership test.
#[test]
fn mosaics_of_rotated_files_in_mixed_projections_match_their_masked_files() {
    use dggs_stream_core::crs::transformer::CrsTransformer;

    struct File {
        size: (u32, u32),
        epsg: u16,
        affine: [f64; 6],
        crs: CrsTransformer,
    }
    impl File {
        fn lonlat(&self, col: f64, row: f64) -> (f64, f64) {
            let [x0, a, b, y0, d, e] = self.affine;
            let (x, y) = (x0 + a * col + b * row, y0 + d * col + e * row);
            self.crs.transform_point(x, y).unwrap()
        }
        fn holds(&self, (lon, lat): (f64, f64)) -> bool {
            let [x0, a, b, y0, d, e] = self.affine;
            let (x, y) = self.crs.wgs84_to_source(lon, lat).unwrap();
            let (x, y, det) = (x - x0, y - y0, a * e - b * d);
            let (col, row) = ((e * x - b * y) / det, (a * y - d * x) / det);
            (0.0..f64::from(self.size.0)).contains(&col)
                && (0.0..f64::from(self.size.1)).contains(&row)
        }
    }
    /// The haversine of the angle between two positions, which grows with their distance.
    fn haversine(p: (f64, f64), q: (f64, f64)) -> f64 {
        let half = |a: f64, b: f64| ((a - b).to_radians() / 2.0).sin().powi(2);
        half(p.1, q.1) + p.1.to_radians().cos() * q.1.to_radians().cos() * half(p.0, q.0)
    }

    // Position of the north-west corner, pixel size in CRS units and clockwise rotation.
    let files: Vec<File> = [
        ((130, 90), 32632, (11.70, 48.08), 150.0, 0.0),
        ((110, 120), 3035, (11.82, 48.10), 150.0, 20.0),
        ((100, 100), 4326, (11.60, 48.03), 0.0018, 0.0),
        ((90, 120), 32633, (11.75, 48.02), 200.0, -35.0),
    ]
    .into_iter()
    .map(
        |(size, epsg, (lon, lat), pixel, turn): (_, u16, _, f64, f64)| {
            let crs = CrsTransformer::from_epsg_code(u32::from(epsg)).unwrap();
            let (x, y) = crs.wgs84_to_source(lon, lat).unwrap();
            let (sin, cos) = turn.to_radians().sin_cos();
            let affine = [x, pixel * cos, -pixel * sin, y, -pixel * sin, -pixel * cos];
            File {
                size,
                epsg,
                affine,
                crs,
            }
        },
    )
    .collect();
    let centers: Vec<_> = files
        .iter()
        .map(|f| f.lonlat(f64::from(f.size.0) / 2.0, f64::from(f.size.1) / 2.0))
        .collect();
    // Each file has values of its own, so a pixel taken from the wrong one shows.
    let value = |i: usize, c: u32, r: u32| (100 * (i + 1)) as f32 + ((7 * c + 3 * r) % 50) as f32;

    let dir = tempfile::tempdir().unwrap();
    let write = |name: &str, i: usize, keep: &dyn Fn(u32, u32) -> bool| {
        let path = dir.path().join(format!("{name}_{i}.tif"));
        let f = &files[i];
        write_affine_f32(&path, f.size, f.epsg, f.affine, |c, r| {
            if keep(c, r) {
                value(i, c, r)
            } else {
                f32::NAN
            }
        });
        path
    };
    let paths: Vec<PathBuf> = (0..files.len())
        .map(|i| write("whole", i, &|_, _| true))
        .collect();
    for rule in [OverlapRule::First, OverlapRule::Cutline] {
        let mut blanked = vec![0; files.len()];
        let masked: Vec<PathBuf> = (0..files.len())
            .map(|i| {
                let owns = |c: u32, r: u32| {
                    let p = files[i].lonlat(f64::from(c) + 0.5, f64::from(r) + 0.5);
                    !files.iter().enumerate().any(|(j, other)| {
                        let before = match rule {
                            OverlapRule::First => j < i,
                            _ => haversine(p, centers[j]) < haversine(p, centers[i]),
                        };
                        j != i && before && other.holds(p)
                    })
                };
                let pixels = |c| (0..files[i].size.1).filter(move |&r| !owns(c, r)).count();
                blanked[i] = (0..files[i].size.0).map(pixels).sum::<usize>();
                write(&format!("{rule:?}"), i, &owns)
            })
            .collect();
        assert!(
            blanked.iter().filter(|&&n| n > 500).count() >= 3,
            "the files hardly overlap: {blanked:?}"
        );

        for grid in GridKind::ALL {
            for transfer in [TransferMode::AssignCenters, TransferMode::OVERLAY] {
                let config = config(grid, area_matched_resolution(grid, 2e6), transfer);
                let mut expected: BTreeMap<u64, (f64, f64, f64, f64)> = BTreeMap::new();
                for (cell, a) in masked.iter().flat_map(|path| scan(path, &config)) {
                    let e = expected.entry(cell).or_insert((0.0, 0.0, a.min, a.max));
                    *e = (e.0 + a.count, e.1 + a.sum, e.2.min(a.min), e.3.max(a.max));
                }
                let mosaic = MosaicReader::open(&paths, None, None, rule).unwrap();
                let cells = collect_cells(
                    MultiScanHorizonStreamer::new_mosaic(mosaic.into(), &config).unwrap(),
                );
                let what = format!("{grid} {rule:?} {transfer:?}");
                assert!(expected.keys().eq(cells.keys()), "{what}");
                for (cell, a) in cells {
                    let (count, sum, min, max) = expected[&cell];
                    assert!(
                        (a.count - count).abs() < 1e-6 && (a.sum / sum - 1.0).abs() < 1e-9,
                        "{what} {cell:x}: {} {} not {count} {sum}",
                        a.count,
                        a.sum
                    );
                    assert_eq!((a.min, a.max), (min, max), "{what} {cell:x}");
                }
            }
        }
    }
}

/// Blocks no other tile meets skip the ownership test, so an overlay must still give every
/// pixel to the tile `is_point_owned_by` names, whatever way the tiles meet.
#[test]
fn overlay_of_a_mosaic_counts_each_pixel_for_its_owner() {
    use dggs_stream_core::crs::transformer::CrsTransformer;
    let geographic = |lon: f64, lat: f64, value: f32| {
        TestGeoTiffBuilder::new(96, 80)
            .origin(lon, lat)
            .pixel_size(0.001)
            .create_constant_tempfile(value)
    };
    // The second overlaps the first's corner, the third touches the first's east edge, and
    // the fourth, in UTM, crosses the first's south edge at an angle.
    let (_a, a) = geographic(-122.0, 38.0, 1.0);
    let (_b, b) = geographic(-122.04, 38.03, 1e3);
    let (_c, c) = geographic(-122.0 + 0.096, 38.0, 1e6);
    let (x, y) = CrsTransformer::from_epsg_code(32611)
        .unwrap()
        .wgs84_to_source(-121.98, 37.94)
        .unwrap();
    let (_d, d) = TestGeoTiffBuilder::new(60, 60)
        .epsg(32611)
        .origin(x, y)
        .pixel_size(100.0)
        .create_constant_tempfile(1e9f32);
    let paths = [a, b, c, d];
    let values = [1.0, 1e3, 1e6, 1e9];
    for rule in [
        OverlapRule::First,
        OverlapRule::Cutline,
        OverlapRule::Average,
    ] {
        let mosaic = MosaicReader::open(&paths, None, None, rule).unwrap();
        let mut owned = [0.0; 4];
        let mut total = 0.0;
        for (i, tile) in mosaic.tiles.iter().enumerate() {
            let md = &tile.reader.metadata;
            total += f64::from(md.width * md.height);
            for row in 0..md.height {
                for col in 0..md.width {
                    let (x, y) = md
                        .geotransform
                        .pixel_to_coord(f64::from(col) + 0.5, f64::from(row) + 0.5);
                    let (lon, lat) = tile.crs_transformer.transform_point(x, y).unwrap();
                    owned[i] += f64::from(u8::from(mosaic.is_point_owned_by(i, lon, lat)));
                }
            }
        }
        if rule == OverlapRule::Average {
            assert_eq!(owned.iter().sum::<f64>(), total);
        } else {
            assert!(owned.iter().sum::<f64>() < total - 1000.0);
        }
        for grid in GridKind::ALL {
            let res = area_matched_resolution(grid, 200_000.0);
            let cells = collect_cells(
                MultiScanHorizonStreamer::new_mosaic(
                    MosaicReader::open(&paths, None, None, rule).unwrap().into(),
                    &config(grid, res, TransferMode::OVERLAY),
                )
                .unwrap(),
            );
            let count: f64 = cells.values().map(|c| c.count).sum();
            let sum: f64 = cells.values().map(|c| c.sum).sum();
            let expected: f64 = owned.iter().zip(values).map(|(n, v)| n * v).sum();
            let pixels: f64 = owned.iter().sum();
            assert!(
                (count - pixels).abs() < 0.01,
                "{grid} {rule:?}: {count} {pixels}"
            );
            assert!(
                (sum / expected - 1.0).abs() < 1e-6,
                "{grid} {rule:?}: {sum} {expected}"
            );
        }
    }
}

#[test]
fn sampling_a_projected_raster_follows_its_crs() {
    // 30 m UTM zone 10N pixels; the field is linear in easting and northing.
    let field = |x: f64, y: f64| 0.01 * (x - 500_000.0) + 0.02 * (4_200_000.0 - y);
    let (_tmp, path) = TestGeoTiffBuilder::new(64, 64)
        .epsg(32610)
        .origin(500_000.0, 4_200_000.0)
        .pixel_size(30.0)
        .create_f32_tempfile(|c, r| {
            field(
                500_000.0 + 30.0 * (f64::from(c) + 0.5),
                4_200_000.0 - 30.0 * (f64::from(r) + 0.5),
            ) as f32
        });
    let transformer =
        dggs_stream_core::crs::transformer::CrsTransformer::from_epsg_code(32610).unwrap();
    for grid in GridKind::ALL {
        let res = area_matched_resolution(grid, 900.0) + 1;
        let cells = scan(
            &path,
            &config(
                grid,
                res,
                TransferMode::Interpolate(Interpolation::Bilinear),
            ),
        );
        assert!(cells.len() > 64 * 64, "{grid}: {}", cells.len());
        let mut checked = 0;
        for (&cell, acc) in &cells {
            let (lat, lng) = grid.center_lat_lng(cell).unwrap();
            let (x, y) = transformer.wgs84_to_source(lng, lat).unwrap();
            let (col, row) = ((x - 500_000.0) / 30.0, (4_200_000.0 - y) / 30.0);
            assert!(
                (0.0..64.0).contains(&col) && (0.0..64.0).contains(&row),
                "{grid}"
            );
            if col > 2.0 && col < 62.0 && row > 2.0 && row < 62.0 {
                assert!((acc.mean() - field(x, y)).abs() < 2e-3, "{grid}");
                checked += 1;
            }
        }
        assert!(checked > 1000);
    }
}

#[test]
fn overlay_is_area_weighted_and_conserves_mass() {
    // Values vary, so weights matter; integers keep the total exact.
    let value = |c: u32, r: u32| ((c * 7 + r * 13) % 23 + 1) as f32;
    let (_tmp, path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(value);
    let total: f64 = (0..H)
        .flat_map(|r| (0..W).map(move |c| f64::from(value(c, r))))
        .sum();
    let pixels = f64::from(W * H);
    for grid in GridKind::ALL {
        // Cells a few pixels across.
        for offset in [-2, 0] {
            let res = matched(grid, offset);
            let overlay = scan(&path, &config(grid, res, TransferMode::OVERLAY));
            let (mut area, mut mass) = (0.0, 0.0);
            for acc in overlay.values() {
                assert!(acc.count > 0.0);
                assert!(acc.min >= 1.0 && acc.max <= 23.0);
                assert!(acc.mean() >= acc.min - 1e-9 && acc.mean() <= acc.max + 1e-9);
                area += acc.count;
                mass += acc.sum;
            }
            // Cells tile the plane: their overlaps cover every pixel once, to the
            // precision neighboring cells agree on their shared edges.
            assert!(
                (area / pixels - 1.0).abs() < 1e-6,
                "{grid} res {res}: area {area}"
            );
            assert!(
                (mass / total - 1.0).abs() < 1e-6,
                "{grid} res {res}: mass {mass}"
            );

            // mass_preserve normalizes each pixel's weights: conservation is exact.
            let preserve = TransferMode::Overlay {
                weighted: true,
                mass_preserve: true,
            };
            let preserved = scan(&path, &config(grid, res, preserve));
            assert_eq!(preserved.len(), overlay.len(), "{grid}");
            let mass: f64 = preserved.values().map(|a| a.sum).sum();
            let area: f64 = preserved.values().map(|a| a.count).sum();
            assert!(
                (mass - total).abs() < 1e-7 * total,
                "{grid} res {res}: {mass} vs {total}"
            );
            assert!((area - pixels).abs() < 1e-7 * pixels, "{grid} res {res}");

            // More cells than center assignment reaches: every cell touching the raster.
            let centres = scan(&path, &config(grid, res, TransferMode::AssignCenters));
            assert!(overlay.len() >= centres.len(), "{grid}");
            assert!(centres.keys().all(|c| overlay.contains_key(c)), "{grid}");
            // A cell well inside the raster averages what center assignment averages,
            // roughly: both see the same pixels, weighted differently at the rim.
            let unweighted = TransferMode::Overlay {
                weighted: false,
                mass_preserve: false,
            };
            let touched = scan(&path, &config(grid, res, unweighted));
            assert_eq!(touched.len(), overlay.len());
            for (cell, acc) in &touched {
                // Touch weights are whole pixels and at least the center-assigned ones.
                assert_eq!(acc.count.fract(), 0.0);
                assert!(acc.count >= centres.get(cell).map_or(0.0, |c| c.count));
                assert!(acc.count + 1e-9 >= overlay[cell].count);
            }
        }
    }
}

/// Area of `polygon` inside the unit pixel `(c, r)`, clipped against its four
/// edges independently of the library's row/column slicing.
fn reference_pixel_area(polygon: &[(f64, f64)], c: i64, r: i64) -> f64 {
    let (x0, x1, y0, y1) = (c as f64, (c + 1) as f64, r as f64, (r + 1) as f64);
    let edges: [&dyn Fn((f64, f64)) -> f64; 4] =
        [&|p| p.0 - x0, &|p| x1 - p.0, &|p| p.1 - y0, &|p| y1 - p.1];
    let mut ring = polygon.to_vec();
    for inside in edges {
        let mut out = Vec::with_capacity(ring.len() + 2);
        for (i, &p) in ring.iter().enumerate() {
            let q = ring[(i + 1) % ring.len()];
            let (dp, dq) = (inside(p), inside(q));
            if dp >= 0.0 {
                out.push(p);
            }
            if (dp >= 0.0) != (dq >= 0.0) {
                let t = dp / (dp - dq);
                out.push((p.0 + t * (q.0 - p.0), p.1 + t * (q.1 - p.1)));
            }
        }
        ring = out;
        if ring.is_empty() {
            return 0.0;
        }
    }
    dggs_stream_core::transfer::polygon_area(&ring).abs()
}

#[test]
fn overlay_pixel_weights_of_cells_spanning_many_pixels() {
    use dggs_stream_core::transfer::{pixel_overlaps, polygon_area};
    // Hexagons and trapezoids wide enough for whole interior pixels, some rotated
    // or clipped by the raster edge, plus a concave notch with two spans per row.
    let hexagon = |cx: f64, cy: f64, rad: f64, turn: f64| -> Vec<(f64, f64)> {
        (0..6)
            .map(|k| {
                let a = turn + std::f64::consts::FRAC_PI_3 * f64::from(k);
                (cx + rad * a.cos(), cy + rad * a.sin())
            })
            .collect()
    };
    let shapes = [
        hexagon(12.3, 9.7, 8.4, 0.0),
        hexagon(12.3, 9.7, 8.4, 0.37),
        hexagon(2.0, 20.5, 9.1, 0.11),
        vec![(-3.5, 0.5), (30.25, 0.5), (26.0, 17.0), (1.75, 17.0)],
        vec![
            (1.0, 1.0),
            (22.0, 1.0),
            (22.0, 15.0),
            (15.0, 15.0),
            (15.0, 5.5),
            (8.0, 5.5),
            (8.0, 15.0),
            (1.0, 15.0),
        ],
    ];
    let (width, rows) = (24, (0, 26));
    let mut whole = 0;
    for shape in &shapes {
        let mut seen = std::collections::BTreeSet::new();
        let mut total = 0.0;
        pixel_overlaps(shape, rows, width, |c, r, a| {
            assert!(seen.insert((c, r)), "pixel ({c}, {r}) visited twice");
            assert!(a > 0.0 && a <= 1.0, "({c}, {r}): {a}");
            let expected = reference_pixel_area(shape, c, r);
            assert!(
                (a - expected).abs() < 1e-12,
                "({c}, {r}): {a} vs {expected}"
            );
            whole += usize::from(a == 1.0);
            total += a;
        });
        // Every pixel the polygon overlaps by more than a sliver is visited.
        let mut inside = 0.0;
        for r in rows.0..rows.1 {
            for c in 0..width {
                let expected = reference_pixel_area(shape, c, r);
                inside += expected;
                if expected > 1e-12 {
                    assert!(seen.contains(&(c, r)), "missed ({c}, {r}): {expected}");
                }
            }
        }
        assert!((total - inside).abs() < 1e-9, "{total} vs {inside}");
        assert!(total <= polygon_area(shape).abs() + 1e-9);
    }
    assert!(whole > 500, "interior pixels: {whole}");

    // End to end, cells many pixels across still tile the raster exactly.
    let value = |c: u32, r: u32| ((c * 7 + r * 13) % 23 + 1) as f32;
    let (_tmp, path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(value);
    let total: f64 = (0..H)
        .flat_map(|r| (0..W).map(move |c| f64::from(value(c, r))))
        .sum();
    let pixels = f64::from(W * H);
    for grid in GridKind::ALL {
        let res = matched(grid, -3);
        for mass_preserve in [false, true] {
            let mode = TransferMode::Overlay {
                weighted: true,
                mass_preserve,
            };
            let cells = scan(&path, &config(grid, res, mode));
            let area: f64 = cells.values().map(|a| a.count).sum();
            let mass: f64 = cells.values().map(|a| a.sum).sum();
            assert!(
                (area / pixels - 1.0).abs() < 1e-6,
                "{grid} res {res}: {area}"
            );
            assert!(
                (mass / total - 1.0).abs() < 1e-6,
                "{grid} res {res}: {mass}"
            );
        }
    }
}

#[test]
fn overlay_of_a_constant_is_that_constant_and_skips_nodata() {
    let (_tmp, path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(|c, _| if c < W / 2 { -9999.0 } else { 7.5 });
    for grid in GridKind::ALL {
        let res = matched(grid, -1);
        let mut cfg = config(grid, res, TransferMode::OVERLAY);
        cfg.custom_nodata = Some(-9999.0);
        let cells = scan(&path, &cfg);
        assert!(!cells.is_empty());
        let area: f64 = cells.values().map(|a| a.count).sum();
        // Only the valid half carries weight.
        assert!(
            (area / f64::from(W * H / 2) - 1.0).abs() < 1e-6,
            "{grid}: {area}"
        );
        for acc in cells.values() {
            assert!((acc.mean() - 7.5).abs() < 1e-9 && acc.min == 7.5 && acc.max == 7.5);
        }
        // `emit` adds the cells that only NoData pixels touch.
        cfg.nodata_policy = dggs_stream_core::aggregator::NodataPolicy::Emit;
        let emitted = scan(&path, &cfg);
        let empty = emitted.values().filter(|a| a.count == 0.0).count();
        assert!(empty > 0 && emitted.len() == cells.len() + empty, "{grid}");

        // Sampling skips NoData too, and `emit` keeps those cells empty.
        let mut sample = config(
            grid,
            matched(grid, 1),
            TransferMode::Interpolate(Interpolation::Nearest),
        );
        sample.custom_nodata = Some(-9999.0);
        let valid = scan(&path, &sample);
        assert!(valid.values().all(|a| a.mean() == 7.5));
        sample.nodata_policy = dggs_stream_core::aggregator::NodataPolicy::Emit;
        let all = scan(&path, &sample);
        assert!(
            all.len() > valid.len() && all.values().any(|a| a.count == 0.0),
            "{grid}"
        );
    }
}

#[test]
fn categorical_transfers_keep_class_codes() {
    let class = |c: u32, r: u32| ((c / 6 + r / 6) % 4 + 1) as u8;
    let (_tmp, path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_tempfile(class);
    let drain = |config: &MultiResolutionConfig| {
        let reader = GeoTiffStreamReader::open(&path).unwrap();
        let mut streamer = MultiCategoricalHorizonStreamer::new(reader, config)?;
        let mut cells = BTreeMap::new();
        while streamer.drain_completed_into(500, |_, rec| {
            cells.insert(rec.cell_id, rec.accumulator);
        })? > 0
        {}
        Ok::<_, dggs_stream_core::error::DggsStreamError>(cells)
    };
    for grid in GridKind::ALL {
        // Nearest sampling: each fine cell takes the class of the pixel under its center.
        let sample = config(
            grid,
            matched(grid, 2),
            TransferMode::Interpolate(Interpolation::Nearest),
        );
        let cells = drain(&sample).unwrap();
        assert!(cells.len() > 3 * (W * H) as usize, "{grid}");
        for (&cell, acc) in &cells {
            let (lat, lng) = grid.center_lat_lng(cell).unwrap();
            let c = ((lng - ORIGIN.0) / PIXEL).floor() as u32;
            let r = ((ORIGIN.1 - lat) / PIXEL).floor() as u32;
            assert_eq!(acc.majority().0, i64::from(class(c, r)), "{grid}");
            assert_eq!(acc.total_count, 1.0);
        }
        // Classes cannot be interpolated.
        let bilinear = config(
            grid,
            matched(grid, 2),
            TransferMode::Interpolate(Interpolation::Bilinear),
        );
        let err = drain(&bilinear).unwrap_err().to_string();
        assert!(err.contains("nearest"), "{err}");

        // Overlay: class areas add up to the raster.
        let overlay = drain(&config(grid, matched(grid, -2), TransferMode::OVERLAY)).unwrap();
        let area: f64 = overlay.values().map(|a| a.total_count).sum();
        assert!(
            (area / f64::from(W * H) - 1.0).abs() < 1e-6,
            "{grid}: {area}"
        );
        assert!(overlay.values().all(|a| (1..=4).contains(&a.majority().0)));
    }
}

/// 64-bit integer class codes map to the same class on every path (exact within
/// ±2^53, the nearest `f64` beyond, saturating at `i64::MAX`), so no pixel is dropped
/// and overlay area is conserved whichever worker handles a cell.
#[test]
fn categorical_overlay_maps_64_bit_codes_consistently() {
    fn check<T: crate::helpers::TestTiffSample + Copy>(code: T, want: i64) {
        let (_tmp, path) = TestGeoTiffBuilder::new(W, H)
            .origin(ORIGIN.0, ORIGIN.1)
            .pixel_size(PIXEL)
            .create_tempfile(|_, _| code);
        for grid in GridKind::ALL {
            for offset in [-2, 0] {
                let reader = GeoTiffStreamReader::open(&path).unwrap();
                let cfg = config(grid, matched(grid, offset), TransferMode::OVERLAY);
                let mut streamer = MultiCategoricalHorizonStreamer::new(reader, &cfg).unwrap();
                let mut cells = BTreeMap::new();
                while streamer
                    .drain_completed_into(500, |_, rec| {
                        cells.insert(rec.cell_id, rec.accumulator);
                    })
                    .unwrap()
                    > 0
                {}
                let area: f64 = cells.values().map(|a| a.total_count).sum();
                assert!(
                    (area / f64::from(W * H) - 1.0).abs() < 1e-6,
                    "{grid} {offset}: {area}"
                );
                assert!(
                    cells
                        .values()
                        .all(|a| a.majority().0 == want && a.unique_classes() == 1),
                    "{grid} {offset}"
                );
            }
        }
    }
    check(1u64 << 63, i64::MAX);
    check(u64::MAX, i64::MAX);
    check((1u64 << 53) + 7, 1i64 << 53 | 8);
    check(42u64, 42);
    check(-((1i64 << 53) + 7), -((1i64 << 53) | 8));
    check(i64::MIN, i64::MIN);
}

/// Center assignment reads native samples, so adjacent 64-bit codes beyond ±2^53 stay
/// distinct, by pixel count and by ground area. Ground-area overlay rejects those codes
/// and points users to center assignment, so it must not merge them.
#[test]
fn center_assignment_keeps_adjacent_64_bit_codes_distinct() {
    use dggs_stream_core::aggregator::multi_horizon::area_categorical::scan_ground_area_categorical;
    const A: i64 = 1 << 53;
    const B: i64 = (1 << 53) + 1;
    let (_tmp, path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_tempfile(|col, _| if col % 2 == 0 { A } else { B });
    let mut auto = MultiResolutionConfig::single(8);
    auto.valid_coverage_threshold = Some(0.5);
    let error =
        MultiCategoricalHorizonStreamer::new(GeoTiffStreamReader::open(&path).unwrap(), &auto)
            .map(|_| ())
            .unwrap_err()
            .to_string();
    assert!(
        error.contains("valid_coverage_threshold") && error.contains("categorical IDs"),
        "{error}"
    );

    let error = dggs_stream_core::columnar::ground_area::GroundAreaBatchReader::open_categorical(
        GeoTiffStreamReader::open(&path).unwrap(),
        &auto,
        vec![0],
        128,
        None,
    )
    .map(|_| ())
    .unwrap_err()
    .to_string();
    assert!(error.contains("valid_coverage_threshold"), "{error}");

    let half = f64::from(W * H / 2);
    for grid in GridKind::ALL {
        let cfg = config(grid, matched(grid, -4), TransferMode::AssignCenters);

        let reader = GeoTiffStreamReader::open(&path).unwrap();
        let mut streamer = MultiCategoricalHorizonStreamer::new(reader, &cfg).unwrap();
        let (mut count_a, mut count_b) = (0.0, 0.0);
        while streamer
            .drain_completed_into(500, |_, rec| {
                assert!(rec.accumulator.unique_classes() <= 2);
                count_a += rec.accumulator.get_class_count(A);
                count_b += rec.accumulator.get_class_count(B);
            })
            .unwrap()
            > 0
        {}
        assert_eq!((count_a, count_b), (half, half), "{grid} counts");

        let mut stream =
            scan_ground_area_categorical(GeoTiffStreamReader::open(&path).unwrap(), &cfg).unwrap();
        let (mut area_a, mut area_b, mut pixels) = (0.0, 0.0, 0.0);
        while !stream.is_finished() {
            for rec in stream.fetch_next_batch(64).unwrap() {
                pixels += rec.accumulator.pixel_count();
                area_a += rec.accumulator.class_areas().get_class_count(A);
                area_b += rec.accumulator.class_areas().get_class_count(B);
            }
        }
        assert_eq!(pixels, f64::from(W * H), "{grid}");
        // Columns alternate, so each class holds half the area, to within one column.
        assert!(
            area_a > 0.0 && (area_a / area_b - 1.0).abs() < 0.05,
            "{grid}: {area_a} {area_b}"
        );
    }
}

#[test]
fn transfer_modes_refuse_options_of_the_centre_kernel() {
    let (_tmp, path) = TestGeoTiffBuilder::new(8, 8)
        .pixel_size(PIXEL)
        .create_f32_tempfile(|_, _| 1.0);
    let open = |config: &MultiResolutionConfig| {
        MultiScanHorizonStreamer::new(GeoTiffStreamReader::open(&path).unwrap(), config).map(|_| ())
    };
    let base = config(GridKind::H3, 9, TransferMode::OVERLAY);
    assert!(open(&base).is_ok());
    let mut compact = base.clone();
    compact.compact_children = true;
    assert!(open(&compact).is_ok());
    let mut sampling = base.clone();
    sampling.sampling = dggs_stream_core::aggregator::SamplingPattern::parse("5point").unwrap();
    assert!(open(&sampling)
        .unwrap_err()
        .to_string()
        .contains("sampling"));
    let mut interp_sampling = config(
        GridKind::H3,
        9,
        TransferMode::Interpolate(Interpolation::Bilinear),
    );
    interp_sampling.sampling = sampling.sampling.clone();
    assert!(open(&interp_sampling).is_ok());
    let mut spectral = base.clone();
    spectral.spectral_formula =
        dggs_stream_core::aggregator::multi_horizon::SpectralFormula::parse("ndvi", 4, 3, 2, 1, 6);
    assert!(open(&spectral)
        .unwrap_err()
        .to_string()
        .contains("spectral"));
    // Filters apply to transferred cells too.
    let mut filtered = config(
        GridKind::H3,
        9,
        TransferMode::Interpolate(Interpolation::Nearest),
    );
    filtered.min_mean = Some(2.0);
    assert!(scan(&path, &filtered).is_empty());
    filtered.min_mean = Some(0.5);
    assert!(!scan(&path, &filtered).is_empty());
}

/// Cells larger than the raster, or than the bbox, still take every pixel: a bbox
/// selects pixels by center (as the center kernel does), not cells by center.
#[test]
fn overlay_keeps_cells_larger_than_the_raster_or_the_bbox() {
    let (_tmp, path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(|c, r| (c + 2 * r) as f32);
    let total: f64 = (0..H)
        .flat_map(|r| (0..W).map(move |c| f64::from(c + 2 * r)))
        .sum();
    // Columns 10..30 and rows 8..20, with edges between pixel centers.
    let bbox = [
        ORIGIN.0 + PIXEL * 10.0,
        ORIGIN.1 - PIXEL * 20.0,
        ORIGIN.0 + PIXEL * 30.0,
        ORIGIN.1 - PIXEL * 8.0,
    ];
    let boxed: f64 = (8..20)
        .flat_map(|r| (10..30).map(move |c| f64::from(c + 2 * r)))
        .sum();
    let overlay = TransferMode::Overlay {
        weighted: true,
        mass_preserve: false,
    };
    let totals = |cells: &BTreeMap<u64, ContinuousAccumulator>| {
        cells
            .values()
            .fold((0.0, 0.0), |(n, s), a| (n + a.count, s + a.sum))
    };
    for grid in GridKind::ALL {
        // Resolution 0 (one cell holds the raster), a coarse one, and one near the pixels.
        for res in [0, matched(grid, -6), matched(grid, -2)] {
            let whole = scan(&path, &config(grid, res, overlay));
            let (count, sum) = totals(&whole);
            assert!(
                (count / f64::from(W * H) - 1.0).abs() < 1e-6,
                "{grid} res {res}: {count}"
            );
            assert!((sum / total - 1.0).abs() < 1e-6, "{grid} res {res}: {sum}");

            let mut config = config(grid, res, overlay);
            config.bbox = Some(bbox);
            let cut = scan(&path, &config);
            let (count, sum) = totals(&cut);
            assert!(
                (count / 240.0 - 1.0).abs() < 1e-6,
                "{grid} res {res} bbox: {count}"
            );
            assert!(
                (sum / boxed - 1.0).abs() < 1e-6,
                "{grid} res {res} bbox: {sum}"
            );
            // The center kernel sees the same pixels.
            config.transfer = TransferMode::AssignCenters;
            assert_eq!(
                totals(&scan(&path, &config)),
                (240.0, boxed),
                "{grid} res {res}"
            );
        }
    }
}

#[test]
fn transfer_streamers_advance_explicitly() {
    let (_tmp, path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(|c, r| {
            let (lon, lat) = pixel_centre(c, r);
            plane(lon, lat) as f32
        });
    let res = matched(GridKind::H3, 0);
    for mode in [
        TransferMode::Interpolate(Interpolation::Nearest),
        TransferMode::OVERLAY,
    ] {
        let config = config(GridKind::H3, res, mode);
        let want = scan(&path, &config);
        let reader = GeoTiffStreamReader::open(&path).unwrap();
        let mut streamer = MultiScanHorizonStreamer::new(reader, &config).unwrap();
        let mut got = BTreeMap::new();
        loop {
            streamer.advance_until_completed(1).unwrap();
            let drained = streamer
                .drain_completed_into(1, |_, rec| {
                    got.insert(rec.cell_id, rec.accumulator.count);
                })
                .unwrap();
            if drained == 0 {
                break;
            }
        }
        assert_eq!(got.len(), want.len(), "{mode:?}");

        let reader = GeoTiffStreamReader::open(&path).unwrap();
        let mut categorical = MultiCategoricalHorizonStreamer::new(reader, &config).unwrap();
        categorical.advance_until_completed(1).unwrap();
        assert!(categorical.drain_completed_into(1, |_, _| {}).unwrap() > 0);
    }
}

#[test]
fn overlay_emit_lists_only_cells_with_selected_pixels() {
    // No NoData anywhere: under `emit` every listed cell must hold a selected pixel.
    let (_tmp, path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(|c, r| {
            let (lon, lat) = pixel_centre(c, r);
            plane(lon, lat) as f32
        });
    let bbox = [
        ORIGIN.0 + 0.0153,
        ORIGIN.1 - 0.0317,
        ORIGIN.0 + 0.0411,
        ORIGIN.1 - 0.0089,
    ];
    for grid in GridKind::ALL {
        let mut config = config(grid, matched(grid, -1), TransferMode::OVERLAY);
        config.bbox = Some(bbox);
        let omit = scan(&path, &config);
        config.nodata_policy = dggs_stream_core::aggregator::NodataPolicy::Emit;
        let emit = scan(&path, &config);
        assert!(!emit.is_empty(), "{grid}");
        assert!(emit.values().all(|a| a.count > 0.0), "{grid}");
        assert_eq!(
            emit.keys().collect::<Vec<_>>(),
            omit.keys().collect::<Vec<_>>(),
            "{grid}"
        );
    }
}

/// An RGBA GeoTIFF on the test grid: red 200 under zero alpha in the left third,
/// red 100 under full alpha elsewhere.
fn rgba_with_transparent_border() -> tempfile::NamedTempFile {
    use std::io::BufWriter;
    use tiff::encoder::colortype::RGBA8;
    use tiff::encoder::TiffEncoder;
    use tiff::tags::Tag;

    let file = tempfile::NamedTempFile::new().unwrap();
    let mut data = Vec::with_capacity((W * H * 4) as usize);
    for _ in 0..H {
        for c in 0..W {
            let transparent = c < W / 3;
            data.extend_from_slice(&[if transparent { 200 } else { 100 }, 0, 0]);
            data.push(if transparent { 0 } else { 255 });
        }
    }
    let mut encoder =
        TiffEncoder::new(BufWriter::new(std::fs::File::create(file.path()).unwrap())).unwrap();
    let mut image = encoder.new_image::<RGBA8>(W, H).unwrap();
    let tie = [0.0f64, 0.0, 0.0, ORIGIN.0, ORIGIN.1, 0.0];
    image
        .encoder()
        .write_tag(Tag::Unknown(33922), &tie[..])
        .unwrap();
    image
        .encoder()
        .write_tag(Tag::Unknown(33550), &[PIXEL, PIXEL, 0.0][..])
        .unwrap();
    let geokeys: [u16; 12] = [1, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326];
    image
        .encoder()
        .write_tag(Tag::Unknown(34735), &geokeys[..])
        .unwrap();
    // The fourth sample is unassociated alpha.
    image
        .encoder()
        .write_tag(Tag::ExtraSamples, &[2u16][..])
        .unwrap();
    image.write_data(&data).unwrap();
    file
}

#[test]
fn transfer_modes_skip_transparent_pixels() {
    let file = rgba_with_transparent_border();
    for grid in GridKind::ALL {
        for (mode, offset) in [
            (TransferMode::AssignCenters, 0),
            (TransferMode::Interpolate(Interpolation::Nearest), 1),
            (TransferMode::Interpolate(Interpolation::Bilinear), 1),
            (TransferMode::OVERLAY, -1),
        ] {
            let cells = scan(file.path(), &config(grid, matched(grid, offset), mode));
            assert!(!cells.is_empty(), "{grid} {mode:?}");
            for acc in cells.values() {
                let close = |v: f64| (v - 100.0).abs() < 1e-9;
                assert!(close(acc.min) && close(acc.max), "{grid} {mode:?}: {acc:?}");
            }
        }
    }
}

#[test]
fn internal_mask_matches_nodata_without_discarding_valid_black_pixels() {
    // GDAL-generated tiled GeoTIFF. The right and bottom tiles are partial.
    // Values alternate in pairs of columns (0, 0, 30, 30). The validity
    // pattern cuts across those pairs, and the left three columns are masked.
    let masked = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/internal-mask.tif");
    let reader = GeoTiffStreamReader::open(&masked).unwrap();
    assert!(reader.has_internal_mask());
    let gt = reader.metadata.geotransform;
    let valid = |x: u32, y: u32| x >= 3 && !(x + y).is_multiple_of(3);
    let (_tmp, reference) = TestGeoTiffBuilder::new(19, 17)
        .origin(gt.c0, gt.f0)
        .pixel_size_xy(gt.a, -gt.e)
        .gdal_nodata("255")
        .create_tempfile(|x, y| {
            if !valid(x, y) {
                255u8
            } else if x % 4 < 2 {
                0
            } else {
                30
            }
        });
    let grid = GridKind::H3;
    for mode in [
        TransferMode::AssignCenters,
        TransferMode::OVERLAY,
        TransferMode::Interpolate(Interpolation::Nearest),
        TransferMode::Interpolate(Interpolation::Bilinear),
    ] {
        for policy in [
            dggs_stream_core::aggregator::NodataPolicy::Omit,
            dggs_stream_core::aggregator::NodataPolicy::Emit,
        ] {
            let mut opts = config(grid, matched(grid, 0), mode);
            opts.nodata_policy = policy;
            let expected = scan(&reference, &opts);
            let actual = scan(&masked, &opts);
            assert!(expected.values().any(|a| a.min == 0.0 && a.count > 0.0));
            assert!(actual.keys().eq(expected.keys()), "{mode:?} {policy:?}");
            for (id, a) in actual {
                let e = &expected[&id];
                assert!(
                    (a.count - e.count).abs() < 1e-8 && (a.sum - e.sum).abs() < 1e-7,
                    "{mode:?} {policy:?} {id}"
                );
            }
        }
    }
    let mut classes = MultiCategoricalHorizonStreamer::new(
        reader,
        &config(grid, matched(grid, 0), TransferMode::AssignCenters),
    )
    .unwrap();
    let mut black = 0.0;
    while classes
        .drain_completed_into(50, |_, rec| black += rec.accumulator.get_class_count(0))
        .unwrap()
        > 0
    {}
    let expected_black = (0..17)
        .flat_map(|y| (0..19).map(move |x| (x, y)))
        .filter(|&(x, y)| valid(x, y) && x % 4 < 2)
        .count();
    assert_eq!(black, expected_black as f64);
}

#[test]
fn striped_subifd_mask_combines_with_alpha() {
    use tiff::{
        encoder::{colortype::RGBA8, TiffEncoder},
        tags::Tag,
    };
    let file = tempfile::NamedTempFile::new().unwrap();
    {
        let mut enc = TiffEncoder::new(std::fs::File::create(file.path()).unwrap()).unwrap();
        let mut mask = enc.extra_directory().unwrap();
        // Three nine-pixel rows in two strips, least significant bit first.
        let a = mask.write_data(&[1u8, 0, 2, 0][..]).unwrap() as u32;
        let b = mask.write_data(&[0u8, 1][..]).unwrap() as u32;
        mask.write_tag(Tag::NewSubfileType, 4u32).unwrap();
        mask.write_tag(Tag::ImageWidth, 9u32).unwrap();
        mask.write_tag(Tag::ImageLength, 3u32).unwrap();
        mask.write_tag(Tag::RowsPerStrip, 2u32).unwrap();
        mask.write_tag(Tag::FillOrder, 2u16).unwrap();
        mask.write_tag(Tag::PhotometricInterpretation, 4u16)
            .unwrap();
        mask.write_tag(Tag::StripOffsets, &[a, b][..]).unwrap();
        mask.write_tag(Tag::StripByteCounts, &[4u32, 2][..])
            .unwrap();
        let ptr = mask.finish_with_offsets().unwrap();
        let mut image = enc.new_image::<RGBA8>(9, 3).unwrap();
        image.rows_per_strip(1).unwrap();
        let tags = image.encoder();
        tags.write_tag(Tag::SubIfd, ptr.offset).unwrap();
        tags.write_tag(Tag::ExtraSamples, &[2u16][..]).unwrap();
        tags.write_tag(Tag::ModelPixelScaleTag, &[PIXEL, PIXEL, 0.0][..])
            .unwrap();
        tags.write_tag(
            Tag::ModelTiepointTag,
            &[0.0, 0.0, 0.0, ORIGIN.0, ORIGIN.1, 0.0][..],
        )
        .unwrap();
        tags.write_tag(
            Tag::GeoKeyDirectoryTag,
            &[1u16, 1, 0, 1, 2048, 0, 1, 4326][..],
        )
        .unwrap();
        let samples: Vec<_> = (0..27u8)
            .flat_map(|i| [i, 0, 0, if i == 10 { 0 } else { 255 }])
            .collect();
        image.write_data(&samples).unwrap();
    }
    // Only pixels 0, 10 and 26 have a set mask bit. Alpha removes pixel 10.
    let cells = scan(
        file.path(),
        &config(GridKind::H3, 9, TransferMode::AssignCenters),
    );
    assert_eq!(cells.values().map(|a| a.count).sum::<f64>(), 2.0);
    assert_eq!(cells.values().map(|a| a.sum).sum::<f64>(), 26.0);
}

#[test]
fn valid_coverage_uses_selected_area_even_for_unweighted_statistics() {
    // With all samples valid, the weighted mean of this binary indicator is
    // an independent reference for the valid fraction after zeros become NoData.
    let (_tmp, path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(|x, y| f32::from((x + y) % 3 != 0));
    let mut cfg = config(
        GridKind::H3,
        matched(GridKind::H3, 0),
        TransferMode::OVERLAY,
    );
    cfg.bbox = Some([ORIGIN.0, ORIGIN.1 - 0.02, ORIGIN.0 + 0.02, ORIGIN.1]);
    let reference = scan(&path, &cfg);
    cfg.custom_nodata = Some(0.0);
    cfg.nodata_policy = dggs_stream_core::aggregator::NodataPolicy::Emit;
    for weighted in [false, true] {
        cfg.transfer = TransferMode::Overlay {
            weighted,
            mass_preserve: false,
        };
        for t in [0.0, 0.6, 1.0] {
            cfg.valid_coverage_threshold = Some(t);
            let got = scan(&path, &cfg);
            let expected: Vec<_> = reference
                .iter()
                .filter(|(_, a)| a.sum >= t * a.count)
                .map(|(&id, _)| id)
                .collect();
            assert!(got.keys().copied().eq(expected.iter().copied()));
            if t > 0.0 {
                assert!(!got.is_empty() && got.len() < reference.len());
            }
        }
    }
    cfg.transfer = TransferMode::Overlay {
        weighted: true,
        mass_preserve: true,
    };
    let exempt = scan(&path, &cfg);
    cfg.valid_coverage_threshold = None;
    assert_eq!(exempt, scan(&path, &cfg));
    for t in [f64::NAN, f64::INFINITY, -0.1, 1.1] {
        cfg.valid_coverage_threshold = Some(t);
        assert!(cfg.validate().is_err());
    }
    cfg.valid_coverage_threshold = Some(0.5);
    cfg.transfer = TransferMode::AssignCenters;
    assert!(cfg.validate().is_err());
}

#[test]
fn ground_area_overlay_conserves_masked_density_on_all_grids() {
    use dggs_stream_core::raster::ground_area::wgs84_rectangle_area;
    use dggs_stream_core::transfer::scan_ground_area_overlay;
    for (west, north) in [(179.995, 0.02), (14.0, 75.0)] {
        let step = 0.005;
        let (_tmp, path) = TestGeoTiffBuilder::new(4, 3)
            .origin(west, north)
            .pixel_size(step)
            .create_f32_tempfile(|c, r| if c == r { -99.0 } else { (r + 1) as f32 });
        let mut expected_area = 0.0;
        let mut expected_sum = 0.0;
        for r in 0..3 {
            let top = north - f64::from(r) * step;
            let area = 3.0 * wgs84_rectangle_area(0.0, top - step, step, top).unwrap();
            expected_area += area;
            expected_sum += area * f64::from(r + 1);
        }
        for grid in GridKind::ALL {
            let mut cfg = config(grid, matched(grid, -1), TransferMode::OVERLAY);
            cfg.custom_nodata = Some(-99.0);
            let open = || GeoTiffStreamReader::open(&path).unwrap();
            let mut count = 0.0;
            let mut m2 = 0.0;
            let mut sum = 0.0;
            let mut partial = false;
            let mut ids = std::collections::HashSet::new();
            for row in scan_ground_area_overlay(open(), &cfg).unwrap() {
                let (_, id, a) = row.unwrap();
                assert!(ids.insert(id));
                partial |= a.pixel_count() > 0.0 && a.pixel_count() < 1.0;
                count += a.pixel_count();
                m2 += a.retained_area_m2();
                sum += a.area_weighted_sum();
            }
            assert!(partial, "{grid}");
            assert!((count - 9.0).abs() < 1e-7, "{grid}: {count}");
            assert!(
                (m2 / expected_area - 1.0).abs() < 1e-8,
                "{grid}: {m2} vs {expected_area}"
            );
            assert!(
                (sum / expected_sum - 1.0).abs() < 1e-8,
                "{grid}: {sum} vs {expected_sum}"
            );
        }
    }
}

#[test]
fn ground_area_overlay_coverage_uses_mask_and_completed_cell_area() {
    use dggs_stream_core::transfer::scan_ground_area_overlay;
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/internal-mask.tif");
    let mut cfg = config(GridKind::H3, 10, TransferMode::OVERLAY);
    let run = |cfg: &MultiResolutionConfig| {
        scan_ground_area_overlay(GeoTiffStreamReader::open(&path).unwrap(), cfg)
            .unwrap()
            .map(|row| {
                let (_, id, a) = row.unwrap();
                (id, a)
            })
            .collect::<BTreeMap<_, _>>()
    };
    let before = run(&cfg);
    cfg.valid_coverage_threshold = Some(1.0);
    let after = run(&cfg);
    assert!(!after.is_empty() && after.len() < before.len());
    for (id, a) in after {
        assert_eq!(a, before[&id]);
    }
    cfg.transfer = TransferMode::AssignCenters;
    assert!(scan_ground_area_overlay(GeoTiffStreamReader::open(&path).unwrap(), &cfg).is_err());
}

/// The covered area includes the NoData part of long runs of whole pixels.
#[test]
fn ground_area_overlay_coverage_matches_an_unmasked_scan() {
    use dggs_stream_core::transfer::scan_ground_area_overlay;
    let (_tmp, path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(|x, y| f32::from((x / 7 + y / 5) % 3 != 0));
    // Coarse enough for runs of several whole pixels in one cell.
    let mut cfg = config(
        GridKind::H3,
        matched(GridKind::H3, -2),
        TransferMode::OVERLAY,
    );
    let areas = |cfg: &MultiResolutionConfig| {
        scan_ground_area_overlay(GeoTiffStreamReader::open(&path).unwrap(), cfg)
            .unwrap()
            .map(|row| {
                let (_, id, a) = row.unwrap();
                (id, a.retained_area_m2())
            })
            .collect::<BTreeMap<_, _>>()
    };
    let covered = areas(&cfg);
    cfg.custom_nodata = Some(0.0);
    let valid = areas(&cfg);
    let mut fractions: Vec<_> = valid.iter().map(|(id, m2)| m2 / covered[id]).collect();
    fractions.sort_by(f64::total_cmp);
    assert!(fractions.len() > 8 && fractions[0] < 0.6);
    // Thresholds halfway between two cells keep exactly the cells above.
    for (i, pair) in fractions.windows(2).enumerate() {
        if pair[1] - pair[0] < 1e-6 {
            continue;
        }
        cfg.valid_coverage_threshold = Some(pair[0].midpoint(pair[1]));
        assert_eq!(areas(&cfg).len(), fractions.len() - 1 - i, "{pair:?}");
    }
}

#[test]
fn ground_area_small_wrapped_bbox_selects_whole_pixels_on_a_wide_raster() {
    let (_tmp, path) = TestGeoTiffBuilder::new(36000, 2)
        .origin(-180.0, 0.01)
        .pixel_size(0.01)
        .create_f32_tempfile(|_, r| if r == 0 { 3.0 } else { 8.0 });
    let mut cfg = config(GridKind::S2, 18, TransferMode::OVERLAY);
    cfg.bbox = Some([179.994, 0.004, -179.994, 0.006]);
    let rows = dggs_stream_core::transfer::scan_ground_area_overlay(
        GeoTiffStreamReader::open(path).unwrap(),
        &cfg,
    )
    .unwrap();
    let mut pixels = 0.0;
    for row in rows {
        let (_, _, a) = row.unwrap();
        pixels += a.pixel_count();
        assert!((a.area_stats().mean() - 3.0).abs() < 1e-12);
    }
    assert!((pixels - 2.0).abs() < 1e-8, "{pixels}");
}

/// The single-run counterpart of the wrapped case above: a bbox inside one
/// pixel of a 36,000-column raster lists only the cells near that pixel and
/// counts exactly that whole pixel.
#[test]
fn ground_area_small_bbox_selects_one_whole_pixel_on_a_wide_raster() {
    let (_tmp, path) = TestGeoTiffBuilder::new(36000, 2)
        .origin(-180.0, 0.01)
        .pixel_size(0.01)
        .create_f32_tempfile(|_, r| if r == 0 { 3.0 } else { 8.0 });
    let mut cfg = config(GridKind::S2, 18, TransferMode::OVERLAY);
    cfg.bbox = Some([10.004, 0.004, 10.006, 0.006]);
    let rows = dggs_stream_core::transfer::scan_ground_area_overlay(
        GeoTiffStreamReader::open(path).unwrap(),
        &cfg,
    )
    .unwrap();
    let mut pixels = 0.0;
    for row in rows {
        let (_, _, a) = row.unwrap();
        pixels += a.pixel_count();
        assert!((a.area_stats().mean() - 3.0).abs() < 1e-12);
    }
    assert!((pixels - 1.0).abs() < 1e-8, "{pixels}");
}

/// Ground-area overlay's chunk cache holds at most `decode_budget_bytes` of
/// decoded chunks (or one chunk row, when a chunk row alone exceeds the budget),
/// and the budget does not change results. Both bounded budgets are smaller than a
/// chunk row, so no prefetcher runs and the cache holds one chunk row at a time.
#[test]
fn ground_area_overlay_stays_within_the_decode_budget() {
    use crate::helpers::{write_tiled, Crs};
    use dggs_stream_core::run_profile::RunProfile;
    use dggs_stream_core::transfer::scan_ground_area_overlay;
    use std::sync::Arc;

    // 512 x 64 pixels in 16 x 16 tiles: one chunk row is 32 tiles of 1 KiB
    // native f32, which the default budget holds whole.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tiled.tif");
    let crs = Crs::Geographic {
        lon: 10.0,
        lat: 0.32,
        pixel_deg: 0.01,
    };
    write_tiled(&path, (512, 64), (16, 16), crs, "-9999", |c, r| {
        (1 + (c * 7 + r * 3) % 13) as f32
    });
    const DENSE_CHUNK_BYTES: u64 = 16 * 16 * 8;
    const CHUNK_ROW_BYTES: u64 = (512 / 16) * 16 * 16 * 4;

    let run = |budget: Option<usize>| {
        let mut cfg = config(GridKind::S2, 12, TransferMode::OVERLAY);
        if let Some(budget) = budget {
            cfg.decode_budget_bytes = budget;
        }
        let profile = RunProfile::new();
        cfg.profile = Some(Arc::clone(&profile));
        let mut cells = BTreeMap::new();
        for row in
            scan_ground_area_overlay(GeoTiffStreamReader::open(&path).unwrap(), &cfg).unwrap()
        {
            let (res, cell, a) = row.unwrap();
            cells.insert(
                (res, cell),
                (a.pixel_count(), a.retained_area_m2(), a.area_stats().sum),
            );
        }
        (cells, profile.report().peak_decoded_bytes)
    };

    let (reference, default_peak) = run(None);
    assert!(reference.len() > 50, "{} cells", reference.len());
    assert!(
        default_peak > CHUNK_ROW_BYTES,
        "the default budget should hold more than one chunk row: {default_peak}"
    );
    for budget in [4 * DENSE_CHUNK_BYTES as usize, 1] {
        let (bounded, peak) = run(Some(budget));
        assert!(
            peak <= (budget as u64).max(CHUNK_ROW_BYTES),
            "budget {budget}: peak {peak} bytes"
        );
        assert_eq!(bounded.len(), reference.len(), "budget {budget}");
        for (key, (count, area, sum)) in &reference {
            let (c, a, s) = bounded[key];
            assert!((c - count).abs() <= 1e-9 * count.max(1.0), "{key:?}");
            assert!((a - area).abs() <= 1e-9 * area.max(1.0), "{key:?}");
            assert!((s - sum).abs() <= 1e-9 * sum.abs().max(1.0), "{key:?}");
        }
    }
}

#[test]
fn auto_transfer_resolves_across_scales_and_constraints() {
    let (_tmp, cont_path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(|c, r| {
            let (lon, lat) = pixel_centre(c, r);
            plane(lon, lat) as f32
        });
    let (_cat_tmp, cat_path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_tempfile(|c, r| ((c / 4 + r / 4) % 5 + 1) as u8);

    let mosaic = MosaicReader::open(
        std::slice::from_ref(&cont_path),
        None,
        None,
        OverlapRule::default(),
    )
    .unwrap();
    let pixel_m2 = dggs_stream_core::resolution::mosaic_pixel_ground_area_m2(&mosaic).unwrap();

    for grid in GridKind::ALL {
        let fine_res = (0..=grid.max_resolution())
            .find(|&r| grid.area_m2(r) < pixel_m2)
            .unwrap();
        // The finest resolution at or above 1:1, and the finest at or above 16:1.
        let near_res = (0..=grid.max_resolution())
            .rev()
            .find(|&r| grid.area_m2(r) >= pixel_m2)
            .unwrap();
        let overlay_res = (0..=grid.max_resolution())
            .rev()
            .find(|&r| grid.area_m2(r) >= 16.0 * pixel_m2)
            .unwrap();

        // Fine cells (< 1:1): continuous -> Interpolate(Bilinear), categorical -> OVERLAY.
        let auto_cont_fine = scan(&cont_path, &config(grid, fine_res, TransferMode::Auto));
        let exp_cont_fine = scan(
            &cont_path,
            &config(
                grid,
                fine_res,
                TransferMode::Interpolate(Interpolation::Bilinear),
            ),
        );
        assert_eq!(
            auto_cont_fine, exp_cont_fine,
            "{grid} fine_res={fine_res} continuous"
        );

        let cat_reader = GeoTiffStreamReader::open(&cat_path).unwrap();
        let auto_cat = MultiCategoricalHorizonStreamer::new(
            cat_reader,
            &config(grid, fine_res, TransferMode::Auto),
        )
        .unwrap();
        assert_eq!(auto_cat.transfer_mode(), TransferMode::OVERLAY, "{grid}");

        // At or just above 1:1 -> OVERLAY, with the same rows as an explicit overlay.
        let s_near = MultiScanHorizonStreamer::new(
            GeoTiffStreamReader::open(&cont_path).unwrap(),
            &config(grid, near_res, TransferMode::Auto),
        )
        .unwrap();
        assert_eq!(
            s_near.transfer_mode(),
            TransferMode::OVERLAY,
            "{grid} near_res={near_res}"
        );
        assert_eq!(
            scan(&cont_path, &config(grid, near_res, TransferMode::Auto)),
            scan(&cont_path, &config(grid, near_res, TransferMode::OVERLAY)),
            "{grid} near_res={near_res}"
        );

        // Coarse (>= 16:1) -> OVERLAY.
        let s_overlay = MultiScanHorizonStreamer::new(
            GeoTiffStreamReader::open(&cont_path).unwrap(),
            &config(grid, overlay_res, TransferMode::Auto),
        )
        .unwrap();
        assert_eq!(
            s_overlay.transfer_mode(),
            TransferMode::OVERLAY,
            "{grid} overlay_res={overlay_res}"
        );

        // valid_coverage_threshold forces OVERLAY even below 1:1, where a continuous scan
        // would otherwise interpolate.
        let mut cov_cfg = config(grid, fine_res, TransferMode::Auto);
        cov_cfg.valid_coverage_threshold = Some(0.5);
        let s_cov =
            MultiScanHorizonStreamer::new(GeoTiffStreamReader::open(&cont_path).unwrap(), &cov_cfg)
                .unwrap();
        assert_eq!(s_cov.transfer_mode(), TransferMode::OVERLAY);

        // Compaction no longer forces AssignCenters: the transfer modes compact too.
        if grid == GridKind::H3 {
            let mut cmp_cfg = config(grid, overlay_res, TransferMode::Auto);
            cmp_cfg.compact_children = true;
            let s_cmp = MultiScanHorizonStreamer::new(
                GeoTiffStreamReader::open(&cont_path).unwrap(),
                &cmp_cfg,
            )
            .unwrap();
            assert_eq!(s_cmp.transfer_mode(), TransferMode::OVERLAY);
        }
    }
}

/// Fixed, dense native-grid references, independent of the overlay subdivision.
fn reference_ring(
    grid: GridKind,
    cell: u64,
    corners: &[(f64, f64)],
    steps: u32,
) -> Vec<(f64, f64)> {
    match grid {
        GridKind::A5 => a5::cell_to_boundary(
            cell,
            Some(a5::CellToBoundaryOptions {
                closed_ring: false,
                segments: Some(steps as i32),
            }),
        )
        .unwrap()
        .iter()
        .map(|v| (v.longitude(), v.latitude()))
        .collect(),
        GridKind::Healpix => {
            let (depth, id) = dggs_stream_core::grid::healpix_decode(cell).unwrap();
            healpix::get(depth)
                .path_along_cell_edge(id, healpix::dir::Cardinal::S, false, steps)
                .iter()
                .map(|v| (v.lon.to_degrees(), v.lat.to_degrees()))
                .collect()
        }
        GridKind::S2 | GridKind::H3 => {
            use s2::{latlng::LatLng, point::Point};
            let points: Vec<_> = corners
                .iter()
                .map(|&(lon, lat)| Point::from(LatLng::from_degrees(lat, lon)))
                .collect();
            let mut out = Vec::new();
            for (i, a) in points.iter().enumerate() {
                let b = &points[(i + 1) % points.len()];
                for j in 0..steps {
                    let p = LatLng::from(s2::edgeutil::interpolate(
                        f64::from(j) / f64::from(steps),
                        a,
                        b,
                    ));
                    out.push((p.lng.deg(), p.lat.deg()));
                }
            }
            out
        }
    }
}

#[test]
fn adaptive_overlay_per_cell_area_matches_dense_edges() {
    const STEPS: u32 = 1024;
    const SIZE: u32 = 96;
    const METRES_PER_RADIAN: f64 = 6_378_137.0;
    for grid in GridKind::ALL {
        let res = (0..=grid.max_resolution())
            .find(|&r| grid.spec().max_cell_diameter_km(r) <= 500.0)
            .unwrap();
        for (lon, lat, epsg) in [
            (-37.0, 76.0, 4326),
            (180.0, 54.125, 4326),
            (-37.0, 76.0, 3857),
        ] {
            let id = grid.cell_at(lat, lon, res).unwrap();
            let mut vertices = [(0., 0.); 10];
            let n = grid.boundary_lng_lat(id, &mut vertices);
            let corners = &vertices[..n];
            let dense = reference_ring(grid, id, corners, STEPS);
            let wrap = |x: f64| (x + 180.0).rem_euclid(360.0) - 180.0;
            // Place a small raster astride a real edge. At the seam, S2 and
            // HEALPix can have an entire edge on the meridian: sample near
            // its endpoint so the footprint also contains a curved edge.
            let center = if lon == 180.0 {
                let nearest = dense
                    .iter()
                    .min_by(|a, b| wrap(a.0 - lon).abs().total_cmp(&wrap(b.0 - lon).abs()))
                    .unwrap();
                (lon, nearest.1)
            } else {
                dense[STEPS as usize / 2]
            };
            let project = |lon: f64, lat: f64| {
                let x = center.0 + wrap(lon - center.0);
                if epsg == 3857 {
                    (
                        METRES_PER_RADIAN * x.to_radians(),
                        METRES_PER_RADIAN * lat.to_radians().tan().asinh(),
                    )
                } else {
                    (x, lat)
                }
            };
            let pixel = if epsg == 3857 { 25.0 } else { 0.00025 };
            let span = f64::from(SIZE) * pixel;
            let (x, y) = project(center.0, center.1);
            let west = x - span * 0.5;
            let north = y + span * 0.5;
            let fraction = |ring: &[(f64, f64)]| {
                let unit: Vec<_> = ring
                    .iter()
                    .map(|&(lon, lat)| {
                        let (x, y) = project(lon, lat);
                        ((x - west) / span, (north - y) / span)
                    })
                    .collect();
                let mut area = 0.0;
                dggs_stream_core::transfer::pixel_overlaps(&unit, (0, 1), 1, |_, _, v| area += v);
                area
            };
            let expected = fraction(&dense);
            let baseline = (fraction(corners) - expected).abs();
            let (_dir, path) = TestGeoTiffBuilder::new(SIZE, SIZE)
                .origin(west, north)
                .epsg(epsg)
                .pixel_size(pixel)
                .create_f32_tempfile(|_, _| 1.0);
            let result = scan(&path, &config(grid, res, TransferMode::OVERLAY));
            let actual = result.get(&id).map_or(0., |a| a.count) / f64::from(SIZE).powi(2);
            let error = (actual - expected).abs();
            eprintln!("{grid} {lat} EPSG:{epsg} res={res} expected={expected:.8} corner_error={baseline:.8} adaptive_error={error:.8}");
            if epsg == 4326 {
                // Independent physical-area oracle: clip the dense ring to narrow
                // latitude strips and weight each fraction by its WGS84 rectangle area.
                use dggs_stream_core::raster::ground_area::wgs84_rectangle_area;
                use dggs_stream_core::transfer::{pixel_overlaps, scan_ground_area_overlay};
                const STRIPS: i64 = 128;
                let strip_height = span / STRIPS as f64;
                let strips: Vec<_> = dense
                    .iter()
                    .map(|&(lon, lat)| {
                        (
                            0.5 + wrap(lon - center.0) / span,
                            (north - lat) / strip_height,
                        )
                    })
                    .collect();
                let mut expected_m2 = 0.0;
                pixel_overlaps(&strips, (0, STRIPS), 1, |_, row, frac| {
                    let top = north - row as f64 * strip_height;
                    expected_m2 +=
                        frac * wgs84_rectangle_area(0.0, top - strip_height, span, top).unwrap();
                });
                let records = scan_ground_area_overlay(
                    GeoTiffStreamReader::open(&path).unwrap(),
                    &config(grid, res, TransferMode::OVERLAY),
                )
                .unwrap();
                let areas: BTreeMap<_, _> = records
                    .map(|row| {
                        let (_, cell, stats) = row.unwrap();
                        (cell, stats.retained_area_m2())
                    })
                    .collect();
                let raster_area = wgs84_rectangle_area(0.0, north - span, span, north).unwrap();
                assert!((areas[&id] - expected_m2).abs() / raster_area < 0.0005);
            }
            assert!(expected > 0.0 && expected < 1.0);
            assert!(error < 0.0005, "{grid} {lat}: {error}");
            assert!(
                error < baseline * 0.1,
                "{grid} {lat}: {error} vs {baseline}"
            );
        }
    }
}

/// Near an A5 face center, cell edges bend about linearly in their length (the inverse
/// projection turns polar there), so a fine raster must still trace them: per-cell
/// overlay area matches the densely sampled edges.
#[test]
fn a5_overlay_near_face_centre_matches_dense_edges() {
    const STEPS: u32 = 1024;
    const SIZE: u32 = 96;
    let grid = GridKind::A5;
    let res = 16;
    let pixel = 0.000009;
    let id = grid.cell_at(26.667, -93.0, res).unwrap();
    let mut vertices = [(0., 0.); 10];
    let n = grid.boundary_lng_lat(id, &mut vertices);
    let corners = &vertices[..n];
    let dense = reference_ring(grid, id, corners, STEPS);
    let span = f64::from(SIZE) * pixel;
    let center = dense[STEPS as usize / 2];
    let (west, north) = (center.0 - span * 0.5, center.1 + span * 0.5);
    let fraction = |ring: &[(f64, f64)]| {
        let unit: Vec<_> = ring
            .iter()
            .map(|&(lon, lat)| ((lon - west) / span, (north - lat) / span))
            .collect();
        let mut area = 0.0;
        dggs_stream_core::transfer::pixel_overlaps(&unit, (0, 1), 1, |_, _, v| area += v);
        area
    };
    let expected = fraction(&dense);
    let baseline = (fraction(corners) - expected).abs();
    let (_dir, path) = TestGeoTiffBuilder::new(SIZE, SIZE)
        .origin(west, north)
        .pixel_size(pixel)
        .create_f32_tempfile(|_, _| 1.0);
    let result = scan(&path, &config(grid, res, TransferMode::OVERLAY));
    let actual = result.get(&id).map_or(0., |a| a.count) / f64::from(SIZE).powi(2);
    let error = (actual - expected).abs();
    eprintln!("expected={expected:.8} corner_error={baseline:.8} adaptive_error={error:.8}");
    assert!(expected > 0.0 && expected < 1.0);
    assert!(
        baseline > 1e-4,
        "corners alone must be visibly off: {baseline}"
    );
    assert!(error < baseline * 0.25, "{error} vs {baseline}");
}

#[test]
fn mean_filter_bounds_are_inclusive_for_fully_covered_runs() {
    // 0.99 is inexact in binary, so summing a run in several lanes, or in another order,
    // rounds `sum / count` an ulp or two away from 0.99. `mean()` is kept within
    // `[min, max]`, so a constant raster's cells all have mean exactly 0.99 and all pass
    // inclusive bounds at that value.
    const VALUE: f64 = 0.99;
    let (_tmp, path) = TestGeoTiffBuilder::new(160, 120)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_tempfile::<f64, _>(|_, _| VALUE);
    let mut cfg = config(
        GridKind::H3,
        matched(GridKind::H3, -2),
        TransferMode::Overlay {
            weighted: false,
            mass_preserve: false,
        },
    );
    let unfiltered = scan(&path, &cfg);
    assert!(unfiltered.len() > 4);
    assert!(unfiltered.values().all(|acc| acc.mean() == VALUE));
    let expected: Vec<u64> = unfiltered.keys().copied().collect();
    for (min_mean, max_mean) in [
        (Some(VALUE), None),
        (None, Some(VALUE)),
        (Some(VALUE), Some(VALUE)),
    ] {
        cfg.min_mean = min_mean;
        cfg.max_mean = max_mean;
        let kept: Vec<u64> = scan(&path, &cfg).keys().copied().collect();
        assert_eq!(kept, expected, "{min_mean:?} {max_mean:?}");
    }
}

/// Total weighted pixel count and total retained ground area of every cell a scan
/// emits for the raster at `path`, with the raster's own footprint area.
fn overlay_totals(
    path: &Path,
    grid: GridKind,
    res: u8,
    footprint: [f64; 4],
) -> (f64, f64, f64, usize) {
    use dggs_stream_core::raster::ground_area::wgs84_rectangle_area;
    use dggs_stream_core::transfer::scan_ground_area_overlay;
    let cells = scan(path, &config(grid, res, TransferMode::OVERLAY));
    let pixels: f64 = cells.values().map(|a| a.count).sum();
    let retained: f64 = scan_ground_area_overlay(
        GeoTiffStreamReader::open(path).unwrap(),
        &config(grid, res, TransferMode::OVERLAY),
    )
    .unwrap()
    .map(|row| row.unwrap().2.retained_area_m2())
    .sum();
    let [west, south, east, north] = footprint;
    let area = wgs84_rectangle_area(west, south, east, north).unwrap();
    (pixels, retained, area, cells.len())
}

#[test]
fn polar_cells_follow_the_curve_they_share_with_a_non_polar_neighbour() {
    // At HEALPix depth 6 the polar cell of the 0-90°E quadrant shares an edge with a
    // non-polar cell whose native boundary bows away from the chord between its end
    // vertices (at 60°E the chord is at 88.78°N, the edge at 88.90°N). A raster in
    // the strip between them was counted by both cells while the polar cell kept
    // the chord.
    const SIZE: u32 = 40;
    let (west, north, dx, dy) = (59.5, 88.88, 0.025, 0.002);
    let (_tmp, path) = TestGeoTiffBuilder::new(SIZE, SIZE)
        .origin(west, north)
        .pixel_size_xy(dx, dy)
        .create_f32_tempfile(|_, _| 1.0);
    let footprint = [
        west,
        north - f64::from(SIZE) * dy,
        west + f64::from(SIZE) * dx,
        north,
    ];
    let (pixels, retained, area, cells) = overlay_totals(&path, GridKind::Healpix, 6, footprint);
    assert!(cells >= 1);
    // Every pixel is shared out exactly once across the cells.
    assert!((pixels - f64::from(SIZE * SIZE)).abs() < 1e-6, "{pixels}");
    assert!((retained / area - 1.0).abs() < 1e-6, "{retained} vs {area}");
}

#[test]
fn rasters_along_a_pole_are_shared_out_exactly_once_on_grids_with_a_pole_vertex() {
    // A band of rows just south of the north pole crosses the polar cells and
    // their non-polar neighbors. Pole sides stay straight; every other side is
    // traced identically from both cells.
    let (width, height, west, north, dx, dy) = (180u32, 100u32, 0.0, 89.5, 0.5, 0.005);
    let (_tmp, path) = TestGeoTiffBuilder::new(width, height)
        .origin(west, north)
        .pixel_size_xy(dx, dy)
        .create_f32_tempfile(|c, r| 1.0 + ((c + r) % 7) as f32);
    let footprint = [
        west,
        north - f64::from(height) * dy,
        west + f64::from(width) * dx,
        north,
    ];
    for (grid, res) in [(GridKind::Healpix, 6), (GridKind::S2, 8)] {
        let (pixels, retained, area, cells) = overlay_totals(&path, grid, res, footprint);
        assert!(cells > 2, "{grid}");
        assert!(
            (pixels - f64::from(width * height)).abs() < 1e-5,
            "{grid}: {pixels}"
        );
        assert!(
            (retained / area - 1.0).abs() < 1e-6,
            "{grid}: {retained} vs {area}"
        );
    }
}

#[test]
fn overlay_slice_accumulation_matches_per_pixel_accumulation_on_all_grids() {
    // An always-true mean filter makes the scan accumulate pixel by pixel, which
    // is the reference for the span path used when no mean filter is set.
    let (_tmp, path) = TestGeoTiffBuilder::new(160, 120)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_tempfile::<f64, _>(|c, r| {
            1.0 + f64::from((3 * c + r) % 23) * 0.37 + f64::from(c) * 0.001
        });
    for grid in GridKind::ALL {
        for (weighted, mass_preserve) in [(false, false), (true, false), (true, true)] {
            let mut cfg = config(
                grid,
                matched(grid, -2),
                TransferMode::Overlay {
                    weighted,
                    mass_preserve,
                },
            );
            // Spans with four workers (the parallel direct / prepared paths,
            // including `mass_preserve`) against serial per-pixel accumulation.
            cfg.aggregation_workers = Some(4);
            let spans = scan(&path, &cfg);
            cfg.aggregation_workers = Some(1);
            cfg.min_mean = Some(-1.0e300);
            let per_pixel = scan(&path, &cfg);
            let label = format!("{grid} weighted={weighted} mass_preserve={mass_preserve}");
            assert!(spans.len() > 4, "{label}");
            assert_eq!(
                spans.keys().collect::<Vec<_>>(),
                per_pixel.keys().collect::<Vec<_>>(),
                "{label}"
            );
            for (id, a) in &spans {
                let b = &per_pixel[id];
                assert_eq!((a.min, a.max), (b.min, b.max), "{label} cell {id}");
                assert!(
                    (a.count - b.count).abs() <= 1e-9 * b.count.max(1.0),
                    "{label} {id}"
                );
                assert!(
                    (a.sum - b.sum).abs() <= 1e-9 * b.sum.abs().max(1.0),
                    "{label} {id}"
                );
                assert!(
                    (a.m2 - b.m2).abs() <= 1e-8 * b.m2.abs().max(1.0),
                    "{label} {id}"
                );
            }
        }
    }
}

fn collect_multi_scan(
    path: &Path,
    cfg: &MultiResolutionConfig,
) -> BTreeMap<(u8, u64), ContinuousAccumulator> {
    use std::sync::Arc;
    let mosaic =
        MosaicReader::open(&[path.to_path_buf()], None, None, OverlapRule::Cutline).unwrap();
    let mut streamer = MultiScanHorizonStreamer::new_mosaic(Arc::new(mosaic), cfg).unwrap();
    let mut out = BTreeMap::new();
    while streamer
        .drain_completed_into(1024, |_, row| {
            assert!(
                out.insert((row.resolution, row.cell_id), row.accumulator)
                    .is_none(),
                "duplicate cell ({}, {:x})",
                row.resolution,
                row.cell_id
            );
        })
        .unwrap()
        > 0
    {}
    out
}

fn assert_continuous_close(a: &ContinuousAccumulator, b: &ContinuousAccumulator, ctx: &str) {
    let close = |x: f64, y: f64, label: &str| {
        assert!(
            (x - y).abs() <= 1e-10 * y.abs().max(1.0),
            "{ctx} {label}: left={x} right={y}"
        );
    };
    close(a.count, b.count, "count");
    close(a.sum, b.sum, "sum");
    close(a.min, b.min, "min");
    close(a.max, b.max, "max");
    close(a.m2, b.m2, "m2");
    close(a.sum_w2, b.sum_w2, "sum_w2");
}

#[test]
fn multi_resolution_overlay_and_interpolate_decode_single_pass() {
    use dggs_stream_core::run_profile::RunProfile;
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tiled_128.tif");
    crate::helpers::write_tiled(
        &path,
        (128, 128),
        (32, 32),
        crate::helpers::Crs::Geographic {
            lon: ORIGIN.0,
            lat: ORIGIN.1,
            pixel_deg: PIXEL,
        },
        "-9999",
        |x, y| -> f32 {
            if (x * 7 + y * 5).is_multiple_of(97) {
                -9999.0
            } else {
                plane(
                    ORIGIN.0 + (f64::from(x) + 0.5) * PIXEL,
                    ORIGIN.1 - (f64::from(y) + 0.5) * PIXEL,
                ) as f32
            }
        },
    );

    let resolutions = vec![7u8, 8, 9];
    for mode in [
        TransferMode::OVERLAY,
        TransferMode::Interpolate(Interpolation::Bilinear),
    ] {
        let mut multi_cfg = MultiResolutionConfig::new(resolutions.clone());
        multi_cfg.grid = GridKind::H3;
        multi_cfg.transfer = mode;
        let multi_profile = RunProfile::new();
        multi_cfg.profile = Some(Arc::clone(&multi_profile));
        let multi_cells = collect_multi_scan(&path, &multi_cfg);
        assert!(!multi_cells.is_empty());

        let mut single_expected = BTreeMap::new();
        let mut ref_single_report = None;
        for &res in &resolutions {
            let mut single_cfg = config(GridKind::H3, res, mode);
            let single_profile = RunProfile::new();
            single_cfg.profile = Some(Arc::clone(&single_profile));
            let res_cells = collect_multi_scan(&path, &single_cfg);
            assert!(!res_cells.is_empty());
            single_expected.extend(res_cells);
            ref_single_report.get_or_insert_with(|| single_profile.report());
        }

        assert_eq!(multi_cells, single_expected, "mode={mode:?}");

        let m_rep = multi_profile.report();
        let s_rep = ref_single_report.unwrap();
        assert!(m_rep.chunks > 0);
        assert!(
            m_rep.chunks <= s_rep.chunks,
            "mode={mode:?}: multi chunks {} exceeded single chunks {}",
            m_rep.chunks,
            s_rep.chunks
        );
        assert_eq!(
            m_rep.windows, s_rep.windows,
            "mode={mode:?}: expected single-pass window count"
        );
    }
}

/// Multi-resolution overlay over many planned windows: coarse cells, each
/// taller than a window, stay pending across windows planned for the finest
/// resolution and must still match per-resolution scans, for both ordinary
/// and ground-area overlay.
#[test]
fn multi_resolution_overlay_matches_single_scans_across_many_windows() {
    use dggs_stream_core::run_profile::RunProfile;
    use dggs_stream_core::transfer::scan_ground_area_overlay;
    use std::sync::Arc;

    // Windows hold about 150,000 finest-resolution cells. With 0.01 degree
    // pixels (about 9 H3 resolution-9 cells each) and 256 columns, that is
    // one 32-row tile row per window: 4 windows over 128 rows. Resolution-3
    // cells (about 1.2 degrees across) span every window.
    const PX: f64 = 0.01;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tiled_windows.tif");
    crate::helpers::write_tiled(
        &path,
        (256, 128),
        (32, 32),
        crate::helpers::Crs::Geographic {
            lon: ORIGIN.0,
            lat: ORIGIN.1,
            pixel_deg: PX,
        },
        "-9999",
        |x, y| -> f32 {
            if (x * 7 + y * 5).is_multiple_of(97) {
                -9999.0
            } else {
                plane(
                    ORIGIN.0 + (f64::from(x) + 0.5) * PX,
                    ORIGIN.1 - (f64::from(y) + 0.5) * PX,
                ) as f32
            }
        },
    );
    let resolutions = vec![3u8, 6, 9];

    let mode = TransferMode::OVERLAY;
    let mut multi_cfg = MultiResolutionConfig::new(resolutions.clone());
    multi_cfg.transfer = mode;
    let profile = RunProfile::new();
    multi_cfg.profile = Some(Arc::clone(&profile));
    let multi = collect_multi_scan(&path, &multi_cfg);
    let windows = profile.report().windows;
    assert!(windows >= 4, "expected several windows, got {windows}");

    let mut expected = BTreeMap::new();
    for &res in &resolutions {
        expected.extend(collect_multi_scan(&path, &config(GridKind::H3, res, mode)));
    }
    assert_eq!(
        multi.keys().collect::<Vec<_>>(),
        expected.keys().collect::<Vec<_>>()
    );
    for (key, a) in &multi {
        assert_continuous_close(a, &expected[key], &format!("{key:?}"));
    }
    assert!(multi.keys().any(|&(res, _)| res == 3));

    // Ground-area overlay: one pass over all resolutions.
    let ground = |resolutions: Vec<u8>| {
        let mut cfg = MultiResolutionConfig::new(resolutions);
        cfg.transfer = TransferMode::OVERLAY;
        let mut cells = BTreeMap::new();
        for row in
            scan_ground_area_overlay(GeoTiffStreamReader::open(&path).unwrap(), &cfg).unwrap()
        {
            let (res, cell, a) = row.unwrap();
            let summary = (a.pixel_count(), a.retained_area_m2(), a.area_stats().sum);
            assert!(cells.insert((res, cell), summary).is_none());
        }
        cells
    };
    let multi = ground(resolutions.clone());
    let mut expected = BTreeMap::new();
    for &res in &resolutions {
        expected.extend(ground(vec![res]));
    }
    assert_eq!(
        multi.keys().collect::<Vec<_>>(),
        expected.keys().collect::<Vec<_>>()
    );
    for (key, (c, a, s)) in &multi {
        let (ec, ea, es) = expected[key];
        assert!((c - ec).abs() <= 1e-9 * ec.max(1.0), "{key:?}");
        assert!((a - ea).abs() <= 1e-9 * ea.max(1.0), "{key:?}");
        assert!((s - es).abs() <= 1e-9 * es.abs().max(1.0), "{key:?}");
    }
}

#[test]
fn wrapped_bbox_decodes_each_chunk_of_a_tile_row_once() {
    use crate::helpers::{write_geotiff, Crs, Layout};
    use dggs_stream_core::run_profile::RunProfile;
    use std::sync::Arc;

    // 64 x 16 pixels of 5.625 degrees cover -180..180 and 45..-45, in 16 x 1 tiles of
    // 4 x 16 pixels.
    let dir = tempfile::tempdir().unwrap();
    let tiled_path = dir.path().join("globe_tiled.tif");
    let strip_path = dir.path().join("globe_strip.tif");
    let crs = Crs::Geographic {
        lon: -180.0,
        lat: 45.0,
        pixel_deg: 5.625,
    };
    let pixel = |x: u32, y: u32| -> f32 { 100.0 + ((x * 7 + y * 3) % 61) as f32 };
    write_geotiff(
        &tiled_path,
        (64, 16),
        Layout::Tiles(4, 16),
        crs,
        "-9999",
        pixel,
    );
    write_geotiff(
        &strip_path,
        (64, 16),
        Layout::Strips(16),
        crs,
        "-9999",
        pixel,
    );

    let profile = RunProfile::new();
    // H3 resolution 5 cells are far smaller than the pixels, so interpolation plans
    // one-row bands: every band of the one chunk row would otherwise reload both edges.
    let mut cfg = config(
        GridKind::H3,
        5,
        TransferMode::Interpolate(Interpolation::Nearest),
    );
    cfg.bbox = Some([170.0, -45.0, -170.0, 45.0]);
    let mut oracle_cfg = cfg.clone();
    cfg.profile = Some(Arc::clone(&profile));
    oracle_cfg.profile = None;

    let tiled_cells = collect_multi_scan(&tiled_path, &cfg);
    let oracle_cells = collect_multi_scan(&strip_path, &oracle_cfg);
    assert!(tiled_cells.len() > 500, "{} cells", tiled_cells.len());
    assert_eq!(
        tiled_cells.keys().collect::<Vec<_>>(),
        oracle_cells.keys().collect::<Vec<_>>()
    );
    for (k, a) in &tiled_cells {
        assert_continuous_close(a, &oracle_cells[k], &format!("key={k:?}"));
    }
    let chunks = profile.report().chunks;
    assert!(
        chunks <= 16,
        "{chunks} chunk decodes for a raster of 16 chunks"
    );
}

#[test]
fn bbox_ending_at_180_keeps_the_seam_chunk_for_interpolation() {
    use crate::helpers::{write_geotiff, Crs, Layout};

    // A tiled globe whose first chunk column starts at -180. The S2 face center at
    // longitude 180, latitude 0 lies in a bbox ending at 180 and reads that chunk.
    let dir = tempfile::tempdir().unwrap();
    let tiled_path = dir.path().join("seam_tiled.tif");
    let strip_path = dir.path().join("seam_strip.tif");
    let crs = Crs::Geographic {
        lon: -180.0,
        lat: 45.0,
        pixel_deg: 5.625,
    };
    let pixel = |x: u32, y: u32| -> f32 { 100.0 + ((x * 7 + y * 3) % 61) as f32 };
    write_geotiff(
        &tiled_path,
        (64, 16),
        Layout::Tiles(4, 16),
        crs,
        "-9999",
        pixel,
    );
    write_geotiff(
        &strip_path,
        (64, 16),
        Layout::Strips(16),
        crs,
        "-9999",
        pixel,
    );

    let mut cfg = config(
        GridKind::S2,
        0,
        TransferMode::Interpolate(Interpolation::Nearest),
    );
    cfg.bbox = Some([179.0, -1.0, 180.0, 1.0]);
    let tiled_cells = collect_multi_scan(&tiled_path, &cfg);
    let strip_cells = collect_multi_scan(&strip_path, &cfg);
    assert!(
        !strip_cells.is_empty(),
        "the full-width scan finds the seam cell"
    );
    assert_eq!(
        tiled_cells.keys().collect::<Vec<_>>(),
        strip_cells.keys().collect::<Vec<_>>()
    );
    for (k, a) in &tiled_cells {
        assert_continuous_close(a, &strip_cells[k], &format!("key={k:?}"));
    }
}

#[test]
fn bbox_prunes_transfer_chunks_and_matches_full_scan() {
    use crate::helpers::{write_geotiff, Crs, Layout};
    use dggs_stream_core::run_profile::RunProfile;
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let tiled_path = dir.path().join("sf_tiled.tif");
    let strip_path = dir.path().join("sf_strip.tif");
    let crs = Crs::Geographic {
        lon: -122.45,
        lat: 37.80,
        pixel_deg: 0.0005,
    };
    let sf_pixel = |x: u32, y: u32| -> f32 {
        if (x * 11 + y * 13).is_multiple_of(89) {
            -9999.0
        } else {
            100.0 + 25.0 * (f32::from(x as u16) / 19.0).sin() + f32::from(y as u16) * 0.25
        }
    };
    write_geotiff(
        &tiled_path,
        (256, 256),
        Layout::Tiles(32, 32),
        crs,
        "-9999",
        sf_pixel,
    );
    write_geotiff(
        &strip_path,
        (256, 256),
        Layout::Strips(256),
        crs,
        "-9999",
        sf_pixel,
    );

    let interior_bbox = [-122.398, 37.740, -122.390, 37.748];
    let modes = [
        TransferMode::OVERLAY,
        TransferMode::Overlay {
            weighted: true,
            mass_preserve: true,
        },
        TransferMode::Interpolate(Interpolation::Nearest),
        TransferMode::Interpolate(Interpolation::Bilinear),
        TransferMode::Interpolate(Interpolation::Bicubic),
        TransferMode::Interpolate(Interpolation::Lanczos),
    ];

    for mode in modes {
        let profile = RunProfile::new();
        let mut cfg = config(GridKind::H3, 10, mode);
        cfg.bbox = Some(interior_bbox);
        let mut oracle_cfg = cfg.clone();
        cfg.profile = Some(Arc::clone(&profile));
        oracle_cfg.profile = None;

        let tiled_cells = collect_multi_scan(&tiled_path, &cfg);
        let oracle_cells = collect_multi_scan(&strip_path, &oracle_cfg);
        assert!(!tiled_cells.is_empty(), "mode={mode:?} produced no cells");
        assert_eq!(
            tiled_cells.keys().collect::<Vec<_>>(),
            oracle_cells.keys().collect::<Vec<_>>(),
            "mode={mode:?} key mismatch"
        );
        for (k, a) in &tiled_cells {
            assert_continuous_close(a, &oracle_cells[k], &format!("mode={mode:?} key={k:?}"));
        }
        let report = profile.report();
        assert!(
            report.chunks > 0 && report.chunks < 16,
            "mode={mode:?}: expected < 16 of 64 chunks, got {}",
            report.chunks
        );
    }

    // Disjoint bbox must decode 0 chunks and emit 0 cells.
    for mode in [
        TransferMode::OVERLAY,
        TransferMode::Interpolate(Interpolation::Bilinear),
    ] {
        let profile = RunProfile::new();
        let mut cfg = config(GridKind::H3, 10, mode);
        cfg.bbox = Some([10.0, 10.0, 11.0, 11.0]);
        cfg.profile = Some(Arc::clone(&profile));
        let cells = collect_multi_scan(&tiled_path, &cfg);
        assert!(cells.is_empty(), "mode={mode:?} expected empty cells");
        assert_eq!(
            profile.report().chunks,
            0,
            "mode={mode:?} expected 0 chunks"
        );
    }

    // Antimeridian-crossing bbox (`west > east`) on a global 360°-wide raster.
    let global_tiled = dir.path().join("global_tiled.tif");
    let global_strip = dir.path().join("global_strip.tif");
    let global_crs = Crs::Geographic {
        lon: -180.0,
        lat: 90.0,
        pixel_deg: 360.0 / 256.0,
    };
    let global_pixel = |x: u32, y: u32| -> f32 {
        if (x * 17 + y * 5).is_multiple_of(73) {
            -9999.0
        } else {
            ((x * 3 + y * 7) % 100 + 1) as f32
        }
    };
    write_geotiff(
        &global_tiled,
        (256, 128),
        Layout::Tiles(32, 32),
        global_crs,
        "-9999",
        global_pixel,
    );
    write_geotiff(
        &global_strip,
        (256, 128),
        Layout::Strips(128),
        global_crs,
        "-9999",
        global_pixel,
    );
    let antimeridian_bbox = [170.0, 2.0, -170.0, 35.0];
    for mode in [
        TransferMode::OVERLAY,
        TransferMode::Interpolate(Interpolation::Bilinear),
    ] {
        let profile = RunProfile::new();
        let mut cfg = config(GridKind::H3, 3, mode);
        cfg.bbox = Some(antimeridian_bbox);
        let mut oracle_cfg = cfg.clone();
        cfg.profile = Some(Arc::clone(&profile));
        oracle_cfg.profile = None;

        let tiled_cells = collect_multi_scan(&global_tiled, &cfg);
        let oracle_cells = collect_multi_scan(&global_strip, &oracle_cfg);
        assert!(!tiled_cells.is_empty(), "antimeridian mode={mode:?}");
        assert_eq!(
            tiled_cells.keys().collect::<Vec<_>>(),
            oracle_cells.keys().collect::<Vec<_>>(),
            "antimeridian key mismatch for mode={mode:?}"
        );
        for (k, a) in &tiled_cells {
            assert_continuous_close(a, &oracle_cells[k], &format!("antimeridian {mode:?} {k:?}"));
        }
        let report = profile.report();
        assert!(
            report.chunks > 0 && report.chunks < 16,
            "antimeridian mode={mode:?}: expected < 16 of 32 chunks, got {}",
            report.chunks
        );
    }
}

#[test]
fn ground_area_multi_resolution_and_bbox_prune_match_single_resolution() {
    use crate::helpers::{write_geotiff, Crs, Layout};
    use dggs_stream_core::run_profile::RunProfile;
    use dggs_stream_core::transfer::scan_ground_area_overlay;
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let tiled_path = dir.path().join("ga_tiled.tif");
    let strip_path = dir.path().join("ga_strip.tif");
    let crs = Crs::Geographic {
        lon: -122.45,
        lat: 37.80,
        pixel_deg: 0.0005,
    };
    let px = |x: u32, y: u32| -> f32 {
        if (x * 9 + y * 7).is_multiple_of(83) {
            -9999.0
        } else {
            ((x * 5 + y * 3) % 41 + 1) as f32
        }
    };
    write_geotiff(
        &tiled_path,
        (256, 256),
        Layout::Tiles(32, 32),
        crs,
        "-9999",
        px,
    );
    write_geotiff(
        &strip_path,
        (256, 256),
        Layout::Strips(256),
        crs,
        "-9999",
        px,
    );

    let bbox = [-122.398, 37.724, -122.374, 37.748];
    let run_ga = |path: &Path, resolutions: Vec<u8>| {
        let reader = GeoTiffStreamReader::open(path).unwrap();
        let mut cfg = MultiResolutionConfig::new(resolutions);
        cfg.grid = GridKind::H3;
        cfg.transfer = TransferMode::OVERLAY;
        cfg.bbox = Some(bbox);
        let profile = RunProfile::new();
        cfg.profile = Some(Arc::clone(&profile));
        let mut out = BTreeMap::new();
        for row in scan_ground_area_overlay(reader, &cfg).unwrap() {
            let (res, id, acc) = row.unwrap();
            assert!(out.insert((res, id), acc).is_none());
        }
        (out, profile.report())
    };

    let (multi_tiled, multi_report) = run_ga(&tiled_path, vec![8, 9]);
    let (single_8, report_8) = run_ga(&tiled_path, vec![8]);
    let (single_9, _) = run_ga(&tiled_path, vec![9]);
    let (multi_oracle, _) = run_ga(&strip_path, vec![8, 9]);

    let mut single_combined = single_8;
    single_combined.extend(single_9);

    assert!(!multi_tiled.is_empty());
    assert_eq!(
        multi_tiled.keys().collect::<Vec<_>>(),
        single_combined.keys().collect::<Vec<_>>()
    );
    assert_eq!(
        multi_tiled.keys().collect::<Vec<_>>(),
        multi_oracle.keys().collect::<Vec<_>>()
    );

    for other in [&single_combined, &multi_oracle] {
        for (k, a) in &multi_tiled {
            let b = &other[k];
            assert!(
                (a.pixel_count() - b.pixel_count()).abs() <= 1e-10 * b.pixel_count().max(1.0),
                "{k:?} pixel_count"
            );
            assert!(
                (a.retained_area_m2() - b.retained_area_m2()).abs()
                    <= 1e-10 * b.retained_area_m2().max(1.0),
                "{k:?} area"
            );
            assert!(
                (a.area_weighted_sum() - b.area_weighted_sum()).abs()
                    <= 1e-10 * b.area_weighted_sum().abs().max(1.0),
                "{k:?} sum"
            );
            assert!(
                (a.area_stats().mean() - b.area_stats().mean()).abs()
                    <= 1e-10 * b.area_stats().mean().abs().max(1.0),
                "{k:?} mean"
            );
            assert!(
                (a.area_stats().variance() - b.area_stats().variance()).abs()
                    <= 1e-10 * b.area_stats().variance().abs().max(1.0),
                "{k:?} variance"
            );
        }
    }

    assert!(
        multi_report.chunks > 0 && multi_report.chunks < 16,
        "expected < 16 of 64 chunks, got {}",
        multi_report.chunks
    );
    assert_eq!(
        multi_report.chunks, report_8.chunks,
        "multi-resolution ground_area should decode chunks once"
    );
}

#[test]
fn nested_overlay_rollup_matches_single_res_continuous_quantiles_and_filters() {
    use crate::helpers::{write_geotiff, Crs, Layout};
    use dggs_stream_core::aggregator::{NodataPolicy, QuantileTarget};
    use dggs_stream_core::run_profile::RunProfile;
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nested_cont.tif");
    let crs = Crs::Geographic {
        lon: -122.45,
        lat: 37.80,
        pixel_deg: 0.002,
    };
    write_geotiff(
        &path,
        (64, 64),
        Layout::Tiles(16, 16),
        crs,
        "-9999",
        |x, y| {
            if (x * 11 + y * 7) % 13 == 0 {
                -9999.0
            } else {
                10.0 + ((x * 5 + y * 3) % 47) as f32 * 0.5
            }
        },
    );

    for (grid, resolutions) in [
        (GridKind::S2, vec![12u8, 13, 14]),
        (GridKind::Healpix, vec![11u8, 12, 13]),
    ] {
        for (nodata_policy, min_count, valid_cov, bbox) in [
            (NodataPolicy::Omit, None, None, None),
            (
                NodataPolicy::Emit,
                None,
                Some(0.5f64),
                Some([-122.43, 37.70, -122.34, 37.78]),
            ),
            (
                NodataPolicy::Omit,
                Some(2.0f64),
                Some(0.5f64),
                Some([-122.43, 37.70, -122.34, 37.78]),
            ),
        ] {
            let mut multi_cfg = MultiResolutionConfig::new(resolutions.clone()).with_grid(grid);
            multi_cfg.transfer = TransferMode::OVERLAY;
            multi_cfg.quantiles = QuantileTarget::parse_list("p50").unwrap();
            multi_cfg.nodata_policy = nodata_policy;
            multi_cfg.min_count = min_count;
            multi_cfg.valid_coverage_threshold = valid_cov;
            multi_cfg.bbox = bbox;
            let multi_profile = RunProfile::new();
            multi_cfg.profile = Some(Arc::clone(&multi_profile));
            let multi_cells = collect_multi_scan(&path, &multi_cfg);
            assert!(!multi_cells.is_empty(), "{grid:?} produced no cells");

            let mut single_combined = BTreeMap::new();
            let mut finest_single_report = None;
            for &res in &resolutions {
                let mut single_cfg = multi_cfg.clone();
                single_cfg.resolutions = vec![res];
                let single_profile = RunProfile::new();
                single_cfg.profile = Some(Arc::clone(&single_profile));
                let res_cells = collect_multi_scan(&path, &single_cfg);
                assert!(
                    !res_cells.is_empty(),
                    "{grid:?} res {res} produced no cells"
                );
                single_combined.extend(res_cells);
                if res == *resolutions.iter().max().unwrap() {
                    finest_single_report = Some(single_profile.report());
                }
            }

            assert_eq!(
                multi_cells.keys().collect::<Vec<_>>(),
                single_combined.keys().collect::<Vec<_>>(),
                "{grid:?} key mismatch"
            );
            for (k, a) in &multi_cells {
                let b = &single_combined[k];
                let tol = if k.0 == *resolutions.iter().max().unwrap() {
                    1e-10
                } else {
                    // Coarser S2/HEALPix polygons use 4-corner chords while the
                    // nested finest children follow the subdivided curved edge.
                    2e-3
                };
                for (x, y, label) in [
                    (a.count, b.count, "count"),
                    (a.sum, b.sum, "sum"),
                    (a.min, b.min, "min"),
                    (a.max, b.max, "max"),
                    (a.m2, b.m2, "m2"),
                ] {
                    assert!(
                        (x - y).abs() <= tol * y.abs().max(1.0),
                        "{grid:?} {k:?} {label}: left={x} right={y}"
                    );
                }
                if k.0 == *resolutions.iter().max().unwrap() {
                    assert!(
                        (a.sum_w2 - b.sum_w2).abs() <= 1e-10 * b.sum_w2.abs().max(1.0),
                        "{grid:?} {k:?} sum_w2: left={} right={}",
                        a.sum_w2,
                        b.sum_w2
                    );
                }
                let (qa, qb) = (a.quantile(0.5), b.quantile(0.5));
                if qa.is_finite() && qb.is_finite() {
                    assert!(
                        (qa - qb).abs() <= 1.0,
                        "{grid:?} {k:?} median: left={qa} right={qb}"
                    );
                } else {
                    assert_eq!(qa.is_nan(), qb.is_nan(), "{grid:?} {k:?} median NaN");
                }
            }

            let m_rep = multi_profile.report();
            let f_rep = finest_single_report.unwrap();
            assert!(m_rep.chunks > 0);
            assert!(
                m_rep.chunks <= f_rep.chunks,
                "{grid:?}: multi chunks {} exceeded finest single chunks {}",
                m_rep.chunks,
                f_rep.chunks
            );
            assert_eq!(m_rep.windows, f_rep.windows, "{grid:?} windows");
        }
    }
}

#[test]
fn nested_overlay_rollup_matches_single_res_categorical_and_multi_tile() {
    use crate::helpers::{write_geotiff, Crs, Layout};
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let tile_north = dir.path().join("cat_north.tif");
    let tile_south = dir.path().join("cat_south.tif");

    // Two vertically adjacent tiles so parents straddle the tile seam.
    write_geotiff(
        &tile_north,
        (48, 32),
        Layout::Tiles(16, 16),
        Crs::Geographic {
            lon: -122.45,
            lat: 37.80,
            pixel_deg: 0.002,
        },
        "255",
        |x, y| {
            if (x + y * 3) % 11 == 0 {
                255
            } else {
                ((x * 3 + y) % 5 + 1) as u8
            }
        },
    );
    write_geotiff(
        &tile_south,
        (48, 32),
        Layout::Tiles(16, 16),
        Crs::Geographic {
            lon: -122.45,
            lat: 37.80 - 32.0 * 0.002,
            pixel_deg: 0.002,
        },
        "255",
        |x, y| {
            if (x * 5 + y) % 13 == 0 {
                255
            } else {
                ((x + y * 2) % 5 + 1) as u8
            }
        },
    );

    let paths = [tile_north, tile_south];
    let collect_cat = |cfg: &MultiResolutionConfig| -> BTreeMap<(u8, u64), _> {
        let mosaic = Arc::new(MosaicReader::open(&paths, None, None, OverlapRule::First).unwrap());
        let mut streamer = MultiCategoricalHorizonStreamer::new_mosaic(mosaic, cfg).unwrap();
        let mut out = BTreeMap::new();
        while streamer
            .drain_completed_into(256, |_i, rec| {
                assert!(
                    out.insert((rec.resolution, rec.cell_id), rec.accumulator)
                        .is_none(),
                    "duplicate cell ({}, {})",
                    rec.resolution,
                    rec.cell_id
                );
            })
            .unwrap()
            > 0
        {}
        out
    };

    for (grid, resolutions) in [
        (GridKind::S2, vec![12u8, 13, 14]),
        (GridKind::Healpix, vec![11u8, 12, 13]),
    ] {
        let mut multi_cfg = MultiResolutionConfig::new(resolutions.clone()).with_grid(grid);
        multi_cfg.transfer = TransferMode::OVERLAY;
        multi_cfg.valid_coverage_threshold = Some(0.4);
        let multi_cells = collect_cat(&multi_cfg);
        assert!(!multi_cells.is_empty(), "{grid:?} produced no cells");

        let mut single_combined = BTreeMap::new();
        for &res in &resolutions {
            let mut single_cfg = multi_cfg.clone();
            single_cfg.resolutions = vec![res];
            single_combined.extend(collect_cat(&single_cfg));
        }

        assert_eq!(
            multi_cells.keys().collect::<Vec<_>>(),
            single_combined.keys().collect::<Vec<_>>(),
            "{grid:?} categorical key mismatch"
        );
        for (k, a) in &multi_cells {
            let b = &single_combined[k];
            let tol = if k.0 == *resolutions.iter().max().unwrap() {
                1e-10
            } else {
                2e-3
            };
            assert!(
                (a.total_count - b.total_count).abs() <= tol * b.total_count.max(1.0),
                "{grid:?} {k:?} total_count: left={} right={}",
                a.total_count,
                b.total_count
            );
            assert_eq!(a.majority().0, b.majority().0, "{grid:?} {k:?} mode");
            assert_eq!(
                a.unique_classes(),
                b.unique_classes(),
                "{grid:?} {k:?} classes"
            );
            a.for_each_class(|cls, w_a| {
                let w_b = b.get_class_count(cls);
                assert!(
                    (w_a - w_b).abs() <= tol * w_b.max(1.0),
                    "{grid:?} {k:?} class {cls} weight: left={w_a} right={w_b}"
                );
            });
        }
    }
}

#[test]
fn centre_scans_keep_minus_180_centres_in_a_bbox_ending_at_180() {
    // One-degree pixels whose first center is longitude -180, which the point filter
    // places in a box reaching 180. Batched S2 and HEALPix rows must keep it too.
    let (_tmp, path) = TestGeoTiffBuilder::new(10, 4)
        .origin(-180.5, 10.0)
        .pixel_size(1.0)
        .create_tempfile::<f32, _>(|c, r| 1.0 + c as f32 + 10.0 * r as f32);
    for grid in [GridKind::S2, GridKind::Healpix, GridKind::H3] {
        let mut cfg = config(grid, 3, TransferMode::AssignCenters);
        cfg.bbox = Some([179.0, -90.0, 180.0, 90.0]);
        let cells = scan(&path, &cfg);
        let count: f64 = cells.values().map(|a| a.count).sum();
        let sum: f64 = cells.values().map(|a| a.sum).sum();
        // Column 0 of each of the 4 rows: values 1, 11, 21, 31.
        assert_eq!(count, 4.0, "{grid}");
        assert_eq!(sum, 64.0, "{grid}");
    }
}

#[test]
fn nested_rollup_emits_each_parent_once_when_children_wait_for_a_later_tile() {
    use crate::helpers::{write_geotiff, Crs, Layout};
    use std::sync::Arc;

    // Tile A touches 180 degrees just south of the equator: its fine children straddling
    // the antimeridian have bounds that overlap every longitude, so they wait for tile B
    // to end. Tile B lies farther west in the same level-7 parent (the equatorial
    // HEALPix cell centered on 180 degrees) and reaches south past it. Level-15 cells are
    // smaller than B's pixels, so B is planned in two row blocks and the parent's end row
    // on B passes in the first, while those children still wait.
    const GRID: GridKind = GridKind::Healpix;
    const COARSE: u8 = 7;
    const FINE: u8 = 15;
    let dir = tempfile::tempdir().unwrap();
    let seam = dir.path().join("seam.tif");
    let tall = dir.path().join("tall.tif");
    let class = |x: u32, y: u32| ((x * 3 + y) % 5 + 1) as u8;
    write_geotiff(
        &seam,
        (10, 20),
        Layout::Tiles(16, 16),
        Crs::Geographic {
            lon: 179.95,
            lat: 0.0,
            pixel_deg: 0.005,
        },
        "255",
        class,
    );
    write_geotiff(
        &tall,
        (20, 256),
        Layout::Tiles(16, 16),
        Crs::Geographic {
            lon: 179.5,
            lat: 0.5,
            pixel_deg: 0.01,
        },
        "255",
        class,
    );
    let paths = [seam, tall];
    let mut cfg = MultiResolutionConfig::new(vec![COARSE, FINE]).with_grid(GRID);
    cfg.transfer = TransferMode::OVERLAY;
    let mosaic = Arc::new(MosaicReader::open(&paths, None, None, OverlapRule::First).unwrap());
    let mut streamer = MultiCategoricalHorizonStreamer::new_mosaic(mosaic, &cfg).unwrap();
    let mut cells = BTreeMap::new();
    while streamer
        .drain_completed_into(256, |_i, rec| {
            assert!(
                cells
                    .insert((rec.resolution, rec.cell_id), rec.accumulator.total_count)
                    .is_none(),
                "duplicate cell ({}, {:x})",
                rec.resolution,
                rec.cell_id
            );
        })
        .unwrap()
        > 0
    {}
    // Each parent's weight is the sum of its children's.
    let mut children = BTreeMap::<u64, f64>::new();
    for (&(res, id), &total) in &cells {
        if res == FINE {
            *children
                .entry(GRID.parent(id, COARSE).unwrap())
                .or_default() += total;
        }
    }
    assert!(!children.is_empty());
    for (parent, total) in children {
        let got = cells[&(COARSE, parent)];
        assert!(
            (got - total).abs() <= 1e-9 * total.max(1.0),
            "{parent:x}: {got} vs {total}"
        );
    }
}

#[test]
fn interpolate_subcell_sampling_reproduces_planes_and_captures_cell_spread() {
    use crate::helpers::{write_geotiff, Crs, Layout};
    use dggs_stream_core::aggregator::{QuantileTarget, SamplingPattern};

    let dir = tempfile::tempdir().unwrap();
    let tiled_path = dir.path().join("plane_tiled.tif");
    let strip_path = dir.path().join("plane_strip.tif");
    let crs = Crs::Geographic {
        lon: ORIGIN.0,
        lat: ORIGIN.1,
        pixel_deg: PIXEL,
    };
    let linear_val = |x: u32, y: u32| -> f32 {
        let (lon, lat) = pixel_centre(x, y);
        plane(lon, lat) as f32
    };
    write_geotiff(
        &tiled_path,
        (W, H),
        Layout::Tiles(16, 16),
        crs,
        "-9999",
        linear_val,
    );
    write_geotiff(
        &strip_path,
        (W, H),
        Layout::Strips(H),
        crs,
        "-9999",
        linear_val,
    );

    for grid in GridKind::ALL {
        let res = matched(grid, 1);
        for bbox in [
            None,
            Some([
                ORIGIN.0 + 0.01,
                ORIGIN.1 - 0.038,
                ORIGIN.0 + 0.05,
                ORIGIN.1 - 0.01,
            ]),
        ] {
            let mut cfg = config(
                grid,
                res,
                TransferMode::Interpolate(Interpolation::Bilinear),
            );
            cfg.sampling = SamplingPattern::rgss();
            cfg.bbox = bbox;

            let tiled = scan(&tiled_path, &cfg);
            let strip = scan(&strip_path, &cfg);
            assert!(!tiled.is_empty(), "{grid}");
            assert_eq!(tiled.len(), strip.len(), "{grid} tiled vs strip count");
            for (&cell, acc_t) in &tiled {
                let acc_s = &strip[&cell];
                assert!((acc_t.count - acc_s.count).abs() < 1e-12, "{grid} {cell}");
                assert!(
                    (acc_t.mean() - acc_s.mean()).abs() < 1e-10,
                    "{grid} {cell} mean mismatch"
                );
                let (lat, lng) = grid.center_lat_lng(cell).unwrap();
                let col = (lng - ORIGIN.0) / PIXEL;
                let row = (ORIGIN.1 - lat) / PIXEL;
                if col > 4.0 && col < f64::from(W) - 4.0 && row > 4.0 && row < f64::from(H) - 4.0 {
                    assert!((acc_t.count - 1.0).abs() < 1e-12, "{grid} {cell} count");
                    // A5 pentagons are asymmetric, so polygon centroid differs slightly from
                    // spherical cell_to_lonlat (~0.01 px); H3/S2/HEALPix match closely.
                    let plane_tol = if grid == GridKind::A5 { 0.2 } else { 1e-2 };
                    assert!(
                        (acc_t.mean() - plane(lng, lat)).abs() < plane_tol,
                        "{grid} {cell} plane mean={} exact={}",
                        acc_t.mean(),
                        plane(lng, lat)
                    );
                }
            }
        }
    }

    // Smooth non-linear field: multi-point cell sampling captures intra-cell spread (min, max,
    // variance, quantiles) and reduces cell-mean error relative to single-point center sampling.
    let (_tmp, wave_path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(|c, r| {
            let x = f64::from(c) * 0.45;
            let y = f64::from(r) * 0.45;
            (100.0 + 30.0 * x.sin() * y.cos() + 5.0 * (x - y)) as f32
        });

    for grid in GridKind::ALL {
        let res = matched(grid, 0);
        let overlay = scan(&wave_path, &config(grid, res, TransferMode::OVERLAY));

        let mut bilinear_rgss_cfg = config(
            grid,
            res,
            TransferMode::Interpolate(Interpolation::Bilinear),
        );
        bilinear_rgss_cfg.sampling = SamplingPattern::rgss();
        bilinear_rgss_cfg.quantiles = QuantileTarget::parse_list("p50").unwrap();
        let rgss_cells = scan(&wave_path, &bilinear_rgss_cfg);

        // With Interpolation::Nearest, Overlay is the exact K->inf limit over each cell polygon.
        let mut nearest_center_cfg =
            config(grid, res, TransferMode::Interpolate(Interpolation::Nearest));
        nearest_center_cfg.sampling = SamplingPattern::center();
        let nearest_center_cells = scan(&wave_path, &nearest_center_cfg);

        let mut nearest_16_cfg = nearest_center_cfg.clone();
        nearest_16_cfg.sampling = SamplingPattern::sixteen_point();
        let nearest_16_cells = scan(&wave_path, &nearest_16_cfg);

        let mut spread_ok = 0usize;
        let (mut err_center, mut err_q16, mut interior_n) = (0.0, 0.0, 0usize);
        for (&cell, acc_o) in &overlay {
            let (lat, lng) = grid.center_lat_lng(cell).unwrap();
            let col = (lng - ORIGIN.0) / PIXEL;
            let row = (ORIGIN.1 - lat) / PIXEL;
            if !(col > 4.0 && col < f64::from(W) - 4.0 && row > 4.0 && row < f64::from(H) - 4.0) {
                continue;
            }
            let acc_c = &nearest_center_cells[&cell];
            let acc_r = &rgss_cells[&cell];
            let acc_16 = &nearest_16_cells[&cell];
            if acc_r.max - acc_r.min > 1e-3 {
                assert!(acc_r.min < acc_r.mean() && acc_r.mean() < acc_r.max);
                assert!(acc_r.variance() > 0.0, "{grid} {cell}");
                let q50 = acc_r.quantile(0.5);
                assert!(q50.is_finite() && q50 >= acc_r.min - 1e-9 && q50 <= acc_r.max + 1e-9);
                spread_ok += 1;
            }
            err_center += (acc_c.mean() - acc_o.mean()).abs();
            err_q16 += (acc_16.mean() - acc_o.mean()).abs();
            interior_n += 1;
        }
        assert!(spread_ok > 20, "{grid}: spread_ok={spread_ok}");
        assert!(interior_n > 20, "{grid}: interior_n={interior_n}");
        assert!(
            err_q16 < err_center,
            "{grid}: expected Nearest+16point MAE ({}) < Nearest+center MAE ({})",
            err_q16 / interior_n as f64,
            err_center / interior_n as f64
        );
    }
}

#[test]
fn interpolate_subcell_sampling_categorical_projected_and_auto() {
    use dggs_stream_core::aggregator::SamplingPattern;
    use std::sync::Arc;

    // 1. Categorical Interpolate(Nearest) + 16point captures multi-class boundary fractions.
    let (_tmp_cat, cat_path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_tempfile::<u8, _>(|c, r| if c + r < W { 1 } else { 2 });

    for grid in GridKind::ALL {
        let mut cfg = config(
            grid,
            matched(grid, 0),
            TransferMode::Interpolate(Interpolation::Nearest),
        );
        cfg.sampling = SamplingPattern::sixteen_point();
        let reader = GeoTiffStreamReader::open(&cat_path).unwrap();
        let mut streamer = MultiCategoricalHorizonStreamer::new(reader, &cfg).unwrap();
        let mut out = BTreeMap::new();
        while streamer
            .drain_completed_into(256, |_, rec| {
                out.insert(rec.cell_id, rec.accumulator);
            })
            .unwrap()
            > 0
        {}
        assert!(!out.is_empty(), "{grid}");
        let boundary_cells = out.values().filter(|a| a.unique_classes() > 1).count();
        assert!(
            boundary_cells > 5,
            "{grid}: expected boundary cells with >1 class, got {boundary_cells}"
        );
        let full_cells = out
            .values()
            .filter(|a| (a.total_count - 1.0).abs() < 1e-10)
            .count();
        assert!(
            full_cells > out.len() / 2,
            "{grid}: full_cells={full_cells}"
        );
    }

    // 2. Projected UTM GeoTIFF succeeds with zero transform failures under RGSS sampling.
    let field = |x: f64, y: f64| 0.01 * (x - 500_000.0) + 0.02 * (4_200_000.0 - y);
    let (_tmp_utm, utm_path) = TestGeoTiffBuilder::new(64, 64)
        .epsg(32610)
        .origin(500_000.0, 4_200_000.0)
        .pixel_size(30.0)
        .create_f32_tempfile(|c, r| {
            field(
                500_000.0 + 30.0 * (f64::from(c) + 0.5),
                4_200_000.0 - 30.0 * (f64::from(r) + 0.5),
            ) as f32
        });
    for grid in GridKind::ALL {
        let res = area_matched_resolution(grid, 900.0) + 1;
        let mut cfg = config(
            grid,
            res,
            TransferMode::Interpolate(Interpolation::Bilinear),
        );
        cfg.sampling = SamplingPattern::rgss();
        let reader = GeoTiffStreamReader::open(&utm_path).unwrap();
        let mut streamer = MultiScanHorizonStreamer::new(reader, &cfg).unwrap();
        let mut count = 0usize;
        while streamer
            .drain_completed_into(256, |_, _| count += 1)
            .unwrap()
            > 0
        {}
        assert!(count > 64 * 64, "{grid}: count={count}");
        assert_eq!(streamer.transform_failures(), 0, "{grid}");
    }

    // 3. TransferMode::Auto with non-default sampling never resolves to Overlay, which
    // refuses sampling: cells finer than the pixels interpolate with sub-cell samples
    // (nearest for classes), and from 1:1 up it assigns centers with sub-pixel samples.
    let mosaic = Arc::new(
        MosaicReader::open(
            std::slice::from_ref(&cat_path),
            None,
            None,
            OverlapRule::First,
        )
        .unwrap(),
    );
    for grid in GridKind::ALL {
        let mut fine_cfg = config(grid, matched(grid, 2), TransferMode::Auto);
        fine_cfg.sampling = SamplingPattern::rgss();
        assert_eq!(
            TransferMode::Auto.resolve_for_mosaic(&mosaic, &fine_cfg, false),
            TransferMode::Interpolate(Interpolation::Bilinear),
            "{grid} fine Auto+sampling"
        );
        assert_eq!(
            TransferMode::Auto.resolve_for_mosaic(&mosaic, &fine_cfg, true),
            TransferMode::Interpolate(Interpolation::Nearest),
            "{grid} fine categorical Auto+sampling"
        );

        for offset in [0, -3] {
            let mut coarse_cfg = config(grid, matched(grid, offset), TransferMode::Auto);
            coarse_cfg.sampling = SamplingPattern::rgss();
            for categorical in [false, true] {
                let resolved =
                    TransferMode::Auto.resolve_for_mosaic(&mosaic, &coarse_cfg, categorical);
                // `matched(grid, 0)` can land just under 1:1, where interpolation is right.
                let expected = if offset == 0 && matches!(resolved, TransferMode::Interpolate(_)) {
                    resolved
                } else {
                    TransferMode::AssignCenters
                };
                assert_eq!(
                    resolved, expected,
                    "{grid} offset {offset} categorical={categorical} Auto+sampling"
                );
            }
        }

        // A categorical scan resolves the same way end to end, and gives the same cells as
        // asking for nearest-neighbor interpolation with the preset explicitly.
        let scan_classes = |cfg: &MultiResolutionConfig| {
            let reader = GeoTiffStreamReader::open(&cat_path).unwrap();
            let mut streamer = MultiCategoricalHorizonStreamer::new(reader, cfg).unwrap();
            let mode = streamer.transfer_mode();
            let mut out = BTreeMap::new();
            while streamer
                .drain_completed_into(256, |_, rec| {
                    out.insert(rec.cell_id, rec.accumulator.histogram_json());
                })
                .unwrap()
                > 0
            {}
            (mode, out)
        };
        let mut auto_cfg = config(grid, matched(grid, 2), TransferMode::Auto);
        auto_cfg.sampling = SamplingPattern::sixteen_point();
        let mut explicit_cfg = config(
            grid,
            matched(grid, 2),
            TransferMode::Interpolate(Interpolation::Nearest),
        );
        explicit_cfg.sampling = SamplingPattern::sixteen_point();
        let (auto_mode, auto_cells) = scan_classes(&auto_cfg);
        let (_, explicit_cells) = scan_classes(&explicit_cfg);
        assert_eq!(
            auto_mode,
            TransferMode::Interpolate(Interpolation::Nearest),
            "{grid}"
        );
        assert!(!auto_cells.is_empty(), "{grid}");
        assert_eq!(auto_cells, explicit_cells, "{grid}");
    }
}

#[test]
fn interpolate_subcell_sampling_keeps_fully_valid_cells_at_min_count_one() {
    use dggs_stream_core::aggregator::SamplingPattern;

    let (_tmp, path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(|_, _| 42.0);
    for grid in GridKind::ALL {
        let res = matched(grid, 0);
        for name in [
            "rgss", "5point", "gaussian", "hex", "8rooks", "9point", "16point",
        ] {
            let mut cfg = config(grid, res, TransferMode::Interpolate(Interpolation::Nearest));
            cfg.sampling = SamplingPattern::parse(name).unwrap();
            let all = scan(&path, &cfg);
            cfg.min_count = Some(1.0);
            let kept = scan(&path, &cfg);
            let mut interior = 0;
            for (&cell, acc) in &all {
                let (lat, lng) = grid.center_lat_lng(cell).unwrap();
                let col = (lng - ORIGIN.0) / PIXEL;
                let row = (ORIGIN.1 - lat) / PIXEL;
                if col > 4.0 && col < f64::from(W) - 4.0 && row > 4.0 && row < f64::from(H) - 4.0 {
                    interior += 1;
                    assert_eq!(acc.count, 1.0, "{grid} {name} {cell}");
                    assert!(
                        kept.contains_key(&cell),
                        "{grid} {name} {cell} dropped by min_count=1"
                    );
                }
            }
            assert!(interior > 0, "{grid} {name}");
        }
    }
}

#[test]
fn interpolate_subcell_sampling_reads_stencils_beyond_the_window_margin() {
    use dggs_stream_core::aggregator::SamplingPattern;

    // 65,536 columns cap a block's row margin at 16 rows, while resolution-6 hexagons
    // (about 60 pixels across here) reach further. Their outer samples are read on
    // demand, so cells match a 512-column copy of the raster's west end, whose margin
    // is not capped, wherever their stencils stay on that copy.
    let field = |c: u32, r: u32| {
        (100.0
            + 30.0 * (f64::from(c) / 37.0).sin() * (f64::from(r) / 11.0).cos()
            + 0.5 * f64::from(r)) as f32
    };
    let (_wide, wide) = TestGeoTiffBuilder::new(65_536, 64)
        .origin(-170.0, 37.8)
        .pixel_size(PIXEL)
        .create_f32_tempfile(field);
    let (_narrow, narrow) = TestGeoTiffBuilder::new(512, 64)
        .origin(-170.0, 37.8)
        .pixel_size(PIXEL)
        .create_f32_tempfile(field);
    for sampling in [SamplingPattern::sixteen_point(), SamplingPattern::rgss()] {
        let mut cfg = config(
            GridKind::H3,
            6,
            TransferMode::Interpolate(Interpolation::Bilinear),
        );
        cfg.sampling = sampling.clone();
        let reference = scan(&narrow, &cfg);
        // Only the copy's footprint, so the wide scan decodes a few strips' worth.
        cfg.bbox = Some([-170.0, 37.7, -169.488, 37.8]);
        let got = scan(&wide, &cfg);
        let mut compared = 0;
        for (cell, r) in &reference {
            let (_, lng) = GridKind::H3.center_lat_lng(*cell).unwrap();
            // Away from the copy's east edge, where only the wide raster has data.
            if lng > -169.488 - 0.15 {
                continue;
            }
            let g = &got[cell];
            assert_eq!(g.count, r.count, "{cell:x}");
            assert_eq!(g.mean(), r.mean(), "{cell:x}");
            assert_eq!((g.min, g.max), (r.min, r.max), "{cell:x}");
            assert_eq!(g.variance(), r.variance(), "{cell:x}");
            compared += 1;
        }
        assert!(compared > 5, "{compared} cells compared");
        // Cells off the north and south edges lose samples, as on any raster; the
        // rest keep every sample.
        assert!(got.values().any(|a| a.count == 1.0 && a.variance() > 0.0));
    }
}

#[test]
fn interpolate_subcell_sampling_keeps_full_counts_across_a_global_seam() {
    use dggs_stream_core::aggregator::SamplingPattern;

    // A constant, fully valid 360° raster in both longitude layouts. Cells straddling the
    // raster's west/east edge used to lose the samples beyond it.
    for west in [-180.0, 0.0] {
        let (_tmp, path) = TestGeoTiffBuilder::new(720, 360)
            .origin(west, 90.0)
            .pixel_size(0.5)
            .create_f32_tempfile(|_, _| 42.0);
        for grid in [GridKind::H3, GridKind::Healpix] {
            let res = if grid == GridKind::H3 { 3 } else { 6 };
            let mut cfg = config(grid, res, TransferMode::Interpolate(Interpolation::Nearest));
            cfg.sampling = SamplingPattern::sixteen_point();
            let cells = scan(&path, &cfg);
            let mut seam = 0;
            for (&cell, acc) in &cells {
                let (lat, lng) = grid.center_lat_lng(cell).unwrap();
                if lat.abs() > 80.0 {
                    continue;
                }
                let edge = if west == 0.0 { lng } else { 180.0 - lng.abs() };
                if edge.abs() < 2.0 {
                    seam += 1;
                }
                assert_eq!(acc.count, 1.0, "{west} {grid} {cell} at ({lng}, {lat})");
                assert_eq!(acc.mean(), 42.0);
            }
            assert!(seam > 0, "{west} {grid}: no cells near the seam");
        }
    }
}

#[test]
fn interpolate_wraps_samples_and_taps_across_a_global_seam() {
    use dggs_stream_core::aggregator::SamplingPattern;

    // The same smooth field on two 360° rasters whose seams are half a turn apart.
    // Every cell lies away from the seam of at least one raster, so seam cells must
    // match the other raster's interior result: full counts and the same spread, from
    // samples and kernel taps that wrap rather than a center-sample fallback.
    let field = |west: f64| {
        move |col: u32, row: u32| {
            let lon = (west + (f64::from(col) + 0.5) * 0.5).to_radians();
            let lat = 90.0 - (f64::from(row) + 0.5) * 0.5;
            (100.0 + 30.0 * (3.0 * lon).sin() * lat.to_radians().cos() + 0.1 * lat) as f32
        }
    };
    // 64 px tiles, so a seam window needs chunks from the far edge of the raster.
    let dir = tempfile::tempdir().unwrap();
    let raster = |west: f64| {
        let path = dir.path().join(format!("global{west}.tif"));
        let crs = crate::helpers::Crs::Geographic {
            lon: west,
            lat: 90.0,
            pixel_deg: 0.5,
        };
        crate::helpers::write_tiled(&path, (720, 360), (64, 64), crs, "-9999", field(west));
        path
    };
    let dateline = raster(-180.0);
    let greenwich = raster(0.0);
    let near_seam = |west: f64, lng: f64| {
        let edge = if west == 0.0 { lng } else { 180.0 - lng.abs() };
        edge.abs() < 2.0
    };
    for grid in [GridKind::H3, GridKind::Healpix] {
        let res = if grid == GridKind::H3 { 3 } else { 6 };
        for (method, sampling) in [
            (Interpolation::Bilinear, SamplingPattern::sixteen_point()),
            (Interpolation::Bicubic, SamplingPattern::rgss()),
            (Interpolation::Bicubic, SamplingPattern::center()),
        ] {
            let mut cfg = config(grid, res, TransferMode::Interpolate(method));
            cfg.sampling = sampling.clone();
            for workers in [1, 4] {
                // Several decode workers prefetch the far-edge chunks of seam windows.
                cfg.decode_workers = workers;
                let a = scan(&dateline, &cfg);
                let b = scan(&greenwich, &cfg);
                let what = format!(
                    "{grid} {method:?} {} workers {workers}",
                    sampling.points.len()
                );
                assert!(a.keys().eq(b.keys()), "{what}: cell sets differ");
                let mut seam = [0, 0];
                for (cell, x) in &a {
                    let y = &b[cell];
                    let close = |p: f64, q: f64, stat: &str| {
                        assert!(
                            (p - q).abs() <= 1e-9 * p.abs().max(q.abs()).max(1.0),
                            "{what}: {stat} of {cell:x} differs: {p} vs {q}"
                        );
                    };
                    close(x.count, y.count, "count");
                    close(x.mean(), y.mean(), "mean");
                    close(x.min, y.min, "min");
                    close(x.max, y.max, "max");
                    close(x.variance(), y.variance(), "variance");
                    let (lat, lng) = grid.center_lat_lng(*cell).unwrap();
                    if lat.abs() > 80.0 {
                        continue;
                    }
                    for (n, west) in seam.iter_mut().zip([-180.0, 0.0]) {
                        if near_seam(west, lng) {
                            *n += 1;
                            assert_eq!(x.count, 1.0, "{what}: {cell:x}");
                            if sampling.points.len() > 1 {
                                assert!(x.variance() > 0.0, "{what}: {cell:x} lost its spread");
                            }
                        }
                    }
                }
                assert!(seam.iter().all(|&n| n > 0), "{what}: no seam cells");
            }
        }
    }
}

/// On a 360° raster whose only data is the last column (a one-column tile), bilinear
/// taps of cells just west of the seam wrap to that column: NoData pruning must not
/// drop those cells. The same raster rotated by half a turn holds that column in its
/// interior and gives the expected cells independently of any wrapping.
#[test]
fn interpolate_pruning_keeps_cells_fed_across_the_seam() {
    // 353 columns in 16-pixel tiles leave a one-column tile at the east edge.
    const WIDTH: u32 = 353;
    let pixel = 360.0 / f64::from(WIDTH);
    let target = -180.0 + (f64::from(WIDTH) - 0.5) * pixel;
    let dir = tempfile::tempdir().unwrap();
    let raster = |west: f64| {
        let path = dir.path().join(format!("edge{west}.tif"));
        let crs = crate::helpers::Crs::Geographic {
            lon: west,
            lat: 2.0,
            pixel_deg: pixel,
        };
        let field = move |col: u32, _row: u32| {
            let lon = west + (f64::from(col) + 0.5) * pixel;
            if ((lon - target).rem_euclid(360.0) + 1e-9) % 360.0 < 2e-9 {
                5.0f32
            } else {
                -9999.0
            }
        };
        // A thin equatorial strip, so cells can be far smaller than a pixel.
        crate::helpers::write_tiled(&path, (WIDTH, 4), (16, 4), crs, "-9999", field);
        path
    };
    let seam = raster(-180.0);
    let interior = raster(-180.0 + 176.0 * pixel);
    for grid in [GridKind::H3, GridKind::Healpix] {
        let res = if grid == GridKind::H3 { 5 } else { 9 };
        let cfg = config(
            grid,
            res,
            TransferMode::Interpolate(Interpolation::Bilinear),
        );
        let a = scan(&seam, &cfg);
        let b = scan(&interior, &cfg);
        let beyond = |cells: &BTreeMap<u64, ContinuousAccumulator>| {
            cells
                .keys()
                .filter(|&&c| grid.center_lat_lng(c).unwrap().1 < -179.0)
                .count()
        };
        assert!(beyond(&b) > 0, "{grid}: no cells beyond the seam");
        assert_eq!(beyond(&a), beyond(&b), "{grid}: cells beyond the seam");
        assert!(
            a.keys().eq(b.keys()),
            "{grid}: {} vs {} cells",
            a.len(),
            b.len()
        );
        assert!(a.values().all(|x| (x.mean() - 5.0).abs() < 1e-9), "{grid}");
    }
}

#[test]
fn interpolate_polar_seam_stencils_never_read_skipped_chunks() {
    use dggs_stream_core::aggregator::SamplingPattern;

    // Near the pole a stencil spans more longitude than the column margin, which is
    // estimated at 89.5°, allows: each HEALPix cell touching the pole spans 90°. A narrow
    // bbox keeps a seam block whose window skips the middle of the row. Samples wrapping
    // into the skipped chunks are read on demand: on a fully valid raster every cell
    // keeps a full count and, on a field varying by column, its spread. With 1° pixels
    // the margin is a few columns, so the cell's far samples wrap into skipped chunks.
    let dir = tempfile::tempdir().unwrap();
    for (pixel_deg, width) in [(0.1, 3600), (1.0, 360)] {
        let path = dir.path().join(format!("polar{width}.tif"));
        let crs = crate::helpers::Crs::Geographic {
            lon: 44.0,
            lat: 90.0,
            pixel_deg,
        };
        crate::helpers::write_tiled(&path, (width, 4), (32, 32), crs, "-9999", |c, _| {
            (40.0 + f64::from(c % 7)) as f32
        });
        let mut cfg = config(
            GridKind::Healpix,
            12,
            TransferMode::Interpolate(Interpolation::Nearest),
        );
        cfg.sampling = SamplingPattern::sixteen_point();
        cfg.bbox = Some([44.9, 89.98, 45.1, 89.995]);
        let cells = scan(&path, &cfg);
        assert!(!cells.is_empty(), "{pixel_deg}°");
        for (cell, acc) in &cells {
            assert_eq!(acc.count, 1.0, "{pixel_deg}°: {cell:x} lost samples");
            assert!(acc.variance() > 0.0, "{pixel_deg}°: {cell:x} fell back");
        }
    }
}

#[test]
fn interpolate_wraps_across_the_seam_of_a_global_equal_area_raster() {
    use dggs_stream_core::aggregator::SamplingPattern;
    use dggs_stream_core::crs::transformer::CrsTransformer;

    // The same field on two global EPSG:6933 (EASE-Grid 2.0) rasters whose seams are half
    // a turn apart, as for lon/lat in `interpolate_wraps_samples_and_taps_across_a_global_seam`.
    // Longitude is linear in x, so every cell must match across them.
    let ease = CrsTransformer::from_epsg_code(6933).unwrap();
    let half = ease.wgs84_to_source(180.0, 0.0).unwrap().0;
    let top = ease.wgs84_to_source(0.0, 80.0).unwrap().1;
    let (width, height) = (720u32, 240u32);
    let (px, py) = (2.0 * half / f64::from(width), 2.0 * top / f64::from(height));
    let field = |west: f64| {
        move |col: u32, row: u32| {
            let lon = (west + (f64::from(col) + 0.5) * 360.0 / f64::from(width)).to_radians();
            (100.0 + 30.0 * (3.0 * lon).sin() + 0.2 * f64::from(row)) as f32
        }
    };
    let raster = |west: f64| {
        TestGeoTiffBuilder::new(width, height)
            .origin(west / 180.0 * half, top)
            .pixel_size_xy(px, py)
            .epsg(6933)
            .create_f32_tempfile(field(west))
    };
    let (_a, dateline) = raster(-180.0);
    let (_b, greenwich) = raster(0.0);
    let near_seam = |west: f64, lng: f64| {
        let edge = if west == 0.0 { lng } else { 180.0 - lng.abs() };
        edge.abs() < 2.0
    };
    for (method, sampling) in [
        (Interpolation::Bilinear, SamplingPattern::sixteen_point()),
        (Interpolation::Bicubic, SamplingPattern::center()),
    ] {
        let mut cfg = config(GridKind::H3, 3, TransferMode::Interpolate(method));
        cfg.sampling = sampling.clone();
        let a = scan(&dateline, &cfg);
        let b = scan(&greenwich, &cfg);
        let what = format!("{method:?} {}", sampling.points.len());
        assert!(a.keys().eq(b.keys()), "{what}: cell sets differ");
        let mut seam = [0, 0];
        for (cell, x) in &a {
            let y = &b[cell];
            let close = |p: f64, q: f64, stat: &str| {
                assert!(
                    (p - q).abs() <= 1e-9 * p.abs().max(q.abs()).max(1.0),
                    "{what}: {stat} of {cell:x} differs: {p} vs {q}"
                );
            };
            close(x.count, y.count, "count");
            close(x.mean(), y.mean(), "mean");
            close(x.min, y.min, "min");
            close(x.max, y.max, "max");
            close(x.variance(), y.variance(), "variance");
            let (lat, lng) = GridKind::H3.center_lat_lng(*cell).unwrap();
            if lat.abs() > 70.0 {
                continue;
            }
            for (n, west) in seam.iter_mut().zip([-180.0, 0.0]) {
                if near_seam(west, lng) {
                    *n += 1;
                    assert_eq!(x.count, 1.0, "{what}: {cell:x}");
                    if sampling.points.len() > 1 {
                        assert!(x.variance() > 0.0, "{what}: {cell:x} lost its spread");
                    }
                }
            }
        }
        assert!(seam.iter().all(|&n| n > 0), "{what}: no seam cells");
    }
}

#[test]
fn transfer_scans_of_a_global_equal_area_raster_cover_every_longitude() {
    use dggs_stream_core::crs::transformer::CrsTransformer;

    // A block spanning a whole EPSG:6933 raster used to alias its east edge (+180°) to
    // -180° while measuring its extent, so cells between about 150°E and 165°E were
    // never considered. Every 10° band near the equator must hold cells, in each mode.
    let ease = CrsTransformer::from_epsg_code(6933).unwrap();
    let half = ease.wgs84_to_source(180.0, 0.0).unwrap().0;
    let top = ease.wgs84_to_source(0.0, 80.0).unwrap().1;
    let (_a, path) = TestGeoTiffBuilder::new(720, 240)
        .origin(-half, top)
        .pixel_size_xy(2.0 * half / 720.0, 2.0 * top / 240.0)
        .epsg(6933)
        .create_f32_tempfile(|_, _| 1.0);
    let bands = |mode: TransferMode| {
        let mut bands = [0u32; 36];
        for cell in scan(&path, &config(GridKind::H3, 3, mode)).keys() {
            let (lat, lng) = GridKind::H3.center_lat_lng(*cell).unwrap();
            if lat.abs() < 10.0 {
                bands[((lng + 180.0) / 10.0).floor().clamp(0.0, 35.0) as usize] += 1;
            }
        }
        bands
    };
    let reference = bands(TransferMode::AssignCenters);
    for mode in [
        TransferMode::Interpolate(Interpolation::Nearest),
        TransferMode::OVERLAY,
    ] {
        let got = bands(mode);
        for (band, (&g, &r)) in got.iter().zip(&reference).enumerate() {
            assert!(
                g * 10 >= r * 9,
                "{mode:?}: {g} cells at {}°..{}°, center assignment has {r}",
                band as i32 * 10 - 180,
                band as i32 * 10 - 170
            );
        }
    }
}

#[test]
fn interpolate_subcell_sampling_matches_a_single_raster_across_mosaic_tiles() {
    use dggs_stream_core::aggregator::SamplingPattern;

    // One raster split into two files. A stencil reaching across the split reads its
    // samples from the other file, so every cell, edge cells included, matches the
    // single raster.
    let field = |c: u32, r: u32| (100.0 + 7.0 * f64::from(c % 13) + 3.0 * f64::from(r % 7)) as f32;
    let tile = |width, start_col: u32| {
        TestGeoTiffBuilder::new(width, H)
            .origin(ORIGIN.0 + PIXEL * f64::from(start_col), ORIGIN.1)
            .pixel_size(PIXEL)
            .create_f32_tempfile(move |c, r| field(c + start_col, r))
    };
    let (_full, full_path) = tile(W, 0);
    let (_left, left_path) = tile(W / 2, 0);
    let (_right, right_path) = tile(W / 2, W / 2);
    for grid in GridKind::ALL {
        for rule in [OverlapRule::First, OverlapRule::Cutline] {
            for method in [Interpolation::Nearest, Interpolation::Bilinear] {
                let mut cfg = config(grid, matched(grid, 0), TransferMode::Interpolate(method));
                cfg.sampling = SamplingPattern::sixteen_point();
                let single = scan(&full_path, &cfg);
                let mosaic =
                    MosaicReader::open(&[left_path.clone(), right_path.clone()], None, None, rule)
                        .unwrap();
                let tiled = collect_cells(
                    MultiScanHorizonStreamer::new_mosaic(mosaic.into(), &cfg).unwrap(),
                );
                let what = format!("{grid} {rule:?} {method:?}");
                assert!(single.keys().eq(tiled.keys()), "{what}");
                for (cell, a) in &tiled {
                    let b = &single[cell];
                    // Bilinear taps at the split read the edge pixel of the sample's own
                    // file, as at any raster edge.
                    if method == Interpolation::Nearest {
                        assert_eq!(a.count, b.count, "{what} {cell:x}");
                        assert_eq!(a.mean(), b.mean(), "{what} {cell:x}");
                        assert_eq!((a.min, a.max), (b.min, b.max), "{what} {cell:x}");
                        assert_eq!(a.variance(), b.variance(), "{what} {cell:x}");
                    } else {
                        assert_eq!(a.count, b.count, "{what} {cell:x}");
                    }
                }
                assert!(
                    tiled.values().any(|a| a.count < 1.0),
                    "{what}: no outer-edge cells"
                );
            }
        }
    }
}

#[test]
fn interpolate_subcell_samples_cross_the_antimeridian_between_mercator_files() {
    use dggs_stream_core::aggregator::SamplingPattern;

    // Two Web Mercator files meeting at the antimeridian, neither spanning 360°. A cell
    // centered next to it on either side reads its samples across it from the other file
    // at the longitude one turn away, so it keeps every sample.
    const HALF: f64 = 20_037_508.342_789_244;
    let file = |x0: f64, value: f32| {
        TestGeoTiffBuilder::new(64, 32)
            .origin(x0, 16_000.0)
            .pixel_size(1_000.0)
            .epsg(3857)
            .create_f32_tempfile(move |_, _| value)
    };
    let (_w, west) = file(HALF - 64_000.0, 10.0);
    let (_e, east) = file(-HALF, 50.0);
    for rule in [OverlapRule::First, OverlapRule::Cutline] {
        let mut cfg = config(
            GridKind::H3,
            6,
            TransferMode::Interpolate(Interpolation::Nearest),
        );
        cfg.sampling = SamplingPattern::sixteen_point();
        let mosaic = MosaicReader::open(&[west.clone(), east.clone()], None, None, rule).unwrap();
        let cells =
            collect_cells(MultiScanHorizonStreamer::new_mosaic(mosaic.into(), &cfg).unwrap());
        let mut seam = 0;
        let mut mixed = 0;
        for (cell, acc) in &cells {
            let (lat, lng) = GridKind::H3.center_lat_lng(*cell).unwrap();
            // Away from the files' north, south and outer edges.
            if lat.abs() > 0.06 || 180.0 - lng.abs() > 0.25 {
                continue;
            }
            seam += 1;
            assert_eq!(acc.count, 1.0, "{rule:?} {cell:x} at ({lng}, {lat})");
            mixed += usize::from(acc.min == 10.0 && acc.max == 50.0);
        }
        assert!(seam > 0, "{rule:?}: no cells by the antimeridian");
        assert!(mixed > 0, "{rule:?}: no cell drew from both files");
    }
}

#[test]
fn interpolate_subcell_bbox_scans_match_the_full_scan_inside_the_bbox() {
    use dggs_stream_core::aggregator::SamplingPattern;

    // Two files overlapping by 16 columns; the bbox drops the west file. Cells inside the
    // bbox whose stencils reach the overlap or past the bbox's edge still read the west
    // file where it owns the point, so a bbox scan equals the full scan's cells inside it.
    let left = |c: u32, r: u32| (10.0 + f64::from((c + 3 * r) % 11)) as f32;
    let right = |c: u32, r: u32| (50.0 + f64::from((2 * c + r) % 9)) as f32;
    let (lw, rs) = (W / 2 + 8, W / 2 - 8);
    let (_l, l) = TestGeoTiffBuilder::new(lw, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(left);
    let (_r, r) = TestGeoTiffBuilder::new(W - rs, H)
        .origin(ORIGIN.0 + PIXEL * f64::from(rs), ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(move |c, row| right(c + rs, row));
    let paths = [l, r];
    // West edge two pixels east of the west file, so its bounds miss the bbox.
    let west = ORIGIN.0 + PIXEL * f64::from(lw + 2);
    let bbox = [
        west,
        ORIGIN.1 - PIXEL * f64::from(H),
        ORIGIN.0 + PIXEL * f64::from(W),
        ORIGIN.1,
    ];
    let mut reached = 0;
    for rule in [OverlapRule::First, OverlapRule::Cutline] {
        for grid in [GridKind::H3, GridKind::S2] {
            let mut cfg = config(
                grid,
                matched(grid, -2),
                TransferMode::Interpolate(Interpolation::Nearest),
            );
            cfg.sampling = SamplingPattern::sixteen_point();
            let full = collect_cells(
                MultiScanHorizonStreamer::new_mosaic(
                    MosaicReader::open(&paths, None, None, rule).unwrap().into(),
                    &cfg,
                )
                .unwrap(),
            );
            cfg.bbox = Some(bbox);
            let mosaic = MosaicReader::open(&paths, Some(bbox), None, rule).unwrap();
            assert_eq!(mosaic.tiles.len(), 1, "the bbox drops the west file");
            let clipped =
                collect_cells(MultiScanHorizonStreamer::new_mosaic(mosaic.into(), &cfg).unwrap());
            let what = format!("{grid} {rule:?}");
            assert!(!clipped.is_empty(), "{what}");
            // Exactly the full scan's cells whose center is in the bbox.
            let inside: Vec<u64> = full
                .keys()
                .copied()
                .filter(|&cell| {
                    let (lat, lng) = grid.center_lat_lng(cell).unwrap();
                    dggs_stream_core::aggregator::multi_horizon::coordinates::is_point_in_bbox(
                        lng,
                        lat,
                        Some(bbox),
                    )
                })
                .collect();
            assert!(
                clipped.keys().copied().eq(inside),
                "{what}: cell sets differ"
            );
            for (cell, a) in &clipped {
                let b = &full[cell];
                assert_eq!(a.count, b.count, "{what} {cell:x}");
                assert_eq!(a.mean(), b.mean(), "{what} {cell:x}");
                assert_eq!((a.min, a.max), (b.min, b.max), "{what} {cell:x}");
                reached += usize::from(a.min < 50.0);
            }
        }
    }
    assert!(reached > 0, "no stencil reached the dropped file");
}

#[test]
fn interpolate_subcell_bbox_scans_read_files_across_a_gap() {
    use dggs_stream_core::aggregator::SamplingPattern;

    // A one-column gap between the files, and a bbox that drops the west file. Stencils
    // of cells near the east file's west edge cross the gap into the west file, which no
    // block window of the east file meets; they still read it.
    let value = |c: u32, r: u32| (10.0 + f64::from((c + 3 * r) % 11)) as f32;
    let (lw, rs) = (30, 31);
    let (_l, l) = TestGeoTiffBuilder::new(lw, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(value);
    let (_r, r) = TestGeoTiffBuilder::new(W - rs, H)
        .origin(ORIGIN.0 + PIXEL * f64::from(rs), ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(move |c, row| 40.0 + value(c + rs, row));
    let paths = [l, r];
    let bbox = [
        ORIGIN.0 + PIXEL * f64::from(rs),
        ORIGIN.1 - PIXEL * f64::from(H),
        ORIGIN.0 + PIXEL * f64::from(W),
        ORIGIN.1,
    ];
    let mut reached = 0;
    for rule in [OverlapRule::First, OverlapRule::Cutline] {
        for grid in [GridKind::H3, GridKind::S2] {
            let mut cfg = config(
                grid,
                // Cells about 20 pixels across, so stencils reach the west file.
                matched(grid, if grid == GridKind::S2 { -5 } else { -3 }),
                TransferMode::Interpolate(Interpolation::Nearest),
            );
            cfg.sampling = SamplingPattern::sixteen_point();
            let full = collect_cells(
                MultiScanHorizonStreamer::new_mosaic(
                    MosaicReader::open(&paths, None, None, rule).unwrap().into(),
                    &cfg,
                )
                .unwrap(),
            );
            cfg.bbox = Some(bbox);
            let mosaic = MosaicReader::open(&paths, Some(bbox), None, rule).unwrap();
            assert_eq!(mosaic.tiles.len(), 1, "the bbox drops the west file");
            let clipped =
                collect_cells(MultiScanHorizonStreamer::new_mosaic(mosaic.into(), &cfg).unwrap());
            let what = format!("{grid} {rule:?}");
            assert!(!clipped.is_empty(), "{what}");
            for (cell, a) in &clipped {
                let b = &full[cell];
                assert_eq!(a.count, b.count, "{what} {cell:x}");
                assert_eq!((a.min, a.max), (b.min, b.max), "{what} {cell:x}");
                reached += usize::from(a.min < 40.0);
            }
        }
    }
    assert!(reached > 0, "no stencil crossed the gap");
}

#[test]
fn interpolate_subcell_bbox_scans_refuse_a_band_a_dropped_file_lacks() {
    use dggs_stream_core::aggregator::SamplingPattern;
    use tiff::encoder::{colortype, TiffEncoder};
    use tiff::tags::Tag;

    // A single-band west file outside the bbox, a three-band east file inside it, and
    // band 2. A stencil reaching the west file must fail the scan, as a full scan of the
    // same mosaic does, rather than read another band.
    let dir = tempfile::tempdir().unwrap();
    let write = |name: &str, width: u32, start_col: u32, bands: usize| {
        let path = dir.path().join(name);
        let file = std::fs::File::create(&path).unwrap();
        let mut encoder = TiffEncoder::new(std::io::BufWriter::new(file)).unwrap();
        let data = vec![7.0f32; (width * H) as usize * bands];
        macro_rules! image {
            ($ct:ty) => {{
                let mut image = encoder.new_image::<$ct>(width, H).unwrap();
                let enc = image.encoder();
                enc.write_tag(
                    Tag::ModelTiepointTag,
                    &[
                        0.0,
                        0.0,
                        0.0,
                        ORIGIN.0 + PIXEL * f64::from(start_col),
                        ORIGIN.1,
                        0.0,
                    ][..],
                )
                .unwrap();
                enc.write_tag(Tag::ModelPixelScaleTag, &[PIXEL, PIXEL, 0.0][..])
                    .unwrap();
                enc.write_tag(
                    Tag::GeoKeyDirectoryTag,
                    &[1u16, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326][..],
                )
                .unwrap();
                image.write_data(&data).unwrap();
            }};
        }
        if bands == 1 {
            image!(colortype::Gray32Float);
        } else {
            image!(colortype::RGB32Float);
        }
        path
    };
    let (lw, rs) = (W / 2 + 8, W / 2 - 8);
    let paths = [
        write("west.tif", lw, 0, 1),
        write("east.tif", W - rs, rs, 3),
    ];
    let bbox = [
        ORIGIN.0 + PIXEL * f64::from(lw + 2),
        ORIGIN.1 - PIXEL * f64::from(H),
        ORIGIN.0 + PIXEL * f64::from(W),
        ORIGIN.1,
    ];
    let mut cfg = config(
        GridKind::H3,
        matched(GridKind::H3, -2),
        TransferMode::Interpolate(Interpolation::Nearest),
    );
    cfg.sampling = SamplingPattern::sixteen_point();
    cfg.band = 2;
    cfg.bbox = Some(bbox);
    let mosaic = MosaicReader::open(&paths, Some(bbox), None, OverlapRule::First).unwrap();
    assert_eq!(mosaic.tiles.len(), 1, "the bbox drops the west file");
    let mut streamer = MultiScanHorizonStreamer::new_mosaic(mosaic.into(), &cfg).unwrap();
    let err = loop {
        match streamer.drain_completed_into(777, |_, _| {}) {
            Ok(0) => panic!("the scan finished without reading the west file"),
            Ok(_) => {}
            Err(err) => break err.to_string(),
        }
    };
    assert!(err.contains("band 2 does not exist"), "{err}");
}

#[test]
fn interpolate_subcell_samples_follow_the_overlap_rule() {
    use dggs_stream_core::aggregator::SamplingPattern;

    // Two files overlapping by 16 columns with different values. Each sample takes the
    // value of the file that owns its point: the first file under `First`, the file
    // with the nearer center under `Cutline`. A single raster composed the same way is
    // the reference.
    let left = |c: u32, r: u32| (10.0 + f64::from((c + 3 * r) % 11)) as f32;
    let right = |c: u32, r: u32| (50.0 + f64::from((2 * c + r) % 9)) as f32;
    let (lw, rs) = (W / 2 + 8, W / 2 - 8);
    let (_l, l) = TestGeoTiffBuilder::new(lw, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(left);
    let (_r, r) = TestGeoTiffBuilder::new(W - rs, H)
        .origin(ORIGIN.0 + PIXEL * f64::from(rs), ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(move |c, row| right(c + rs, row));
    // Both files span the same rows, so the cutline is the meridian halfway between
    // their centers: column W / 2.
    for (rule, split) in [(OverlapRule::First, lw), (OverlapRule::Cutline, W / 2)] {
        let (_c, composite) = TestGeoTiffBuilder::new(W, H)
            .origin(ORIGIN.0, ORIGIN.1)
            .pixel_size(PIXEL)
            .create_f32_tempfile(move |c, row| {
                if c < split {
                    left(c, row)
                } else {
                    right(c, row)
                }
            });
        let mut mixed = 0;
        for grid in [GridKind::H3, GridKind::S2] {
            let mut cfg = config(
                grid,
                matched(grid, 0),
                TransferMode::Interpolate(Interpolation::Nearest),
            );
            cfg.sampling = SamplingPattern::sixteen_point();
            let expected = scan(&composite, &cfg);
            let mosaic = MosaicReader::open(&[l.clone(), r.clone()], None, None, rule).unwrap();
            let got =
                collect_cells(MultiScanHorizonStreamer::new_mosaic(mosaic.into(), &cfg).unwrap());
            let what = format!("{grid} {rule:?}");
            assert!(expected.keys().eq(got.keys()), "{what}");
            for (cell, a) in &got {
                let b = &expected[cell];
                assert_eq!(a.count, b.count, "{what} {cell:x}");
                assert_eq!(a.mean(), b.mean(), "{what} {cell:x}");
                assert_eq!((a.min, a.max), (b.min, b.max), "{what} {cell:x}");
                mixed += usize::from(a.min < 50.0 && a.max >= 50.0);
            }
        }
        assert!(mixed > 0, "{rule:?}: no cell drew from both files");
    }
}

#[test]
fn overlay_of_overlapping_files_matches_their_composite_in_every_block() {
    // Enough cells for several blocks a file, so most blocks start away from the file's
    // corner. The files overlap by 60 columns, which one of them owns.
    const SIZE: u32 = 320;
    let left = |c: u32, r: u32| (10.0 + f64::from((c + 3 * r) % 11)) as f32;
    let right = |c: u32, r: u32| (50.0 + f64::from((2 * c + r) % 9)) as f32;
    let raster = |cols: std::ops::Range<u32>, value: &dyn Fn(u32, u32) -> f32| {
        TestGeoTiffBuilder::new(cols.end - cols.start, SIZE)
            .origin(ORIGIN.0 + PIXEL * f64::from(cols.start), ORIGIN.1)
            .pixel_size(PIXEL)
            .create_f32_tempfile(|c, r| value(c + cols.start, r))
    };
    let (_l, l) = raster(0..190, &left);
    let (_r, r) = raster(130..SIZE, &right);
    let mut cfg = config(
        GridKind::S2,
        matched(GridKind::S2, 1),
        TransferMode::OVERLAY,
    );
    let west = ORIGIN.0 + PIXEL * 100.0;
    let south = ORIGIN.1 - PIXEL * 260.0;
    // Both files span the same rows, so the cutline is halfway between their centers.
    for (rule, split) in [(OverlapRule::First, 190), (OverlapRule::Cutline, 160)] {
        let composite = |c: u32, r: u32| if c < split { left(c, r) } else { right(c, r) };
        let (_c, composite) = raster(0..SIZE, &composite);
        for bbox in [
            None,
            Some([west, south, ORIGIN.0 + PIXEL * 260.0, ORIGIN.1]),
        ] {
            cfg.bbox = bbox;
            let expected = scan(&composite, &cfg);
            assert!(expected.len() > 100_000, "{}", expected.len());
            let mosaic = MosaicReader::open(&[l.clone(), r.clone()], bbox, None, rule).unwrap();
            let got =
                collect_cells(MultiScanHorizonStreamer::new_mosaic(mosaic.into(), &cfg).unwrap());
            assert!(expected.keys().eq(got.keys()), "{rule:?}");
            let mut mixed = 0;
            for (cell, a) in &got {
                let b = &expected[cell];
                assert!((a.count - b.count).abs() < 1e-9, "{rule:?} {cell:x}");
                assert!((a.mean() - b.mean()).abs() < 1e-6, "{rule:?} {cell:x}");
                assert_eq!((a.min, a.max), (b.min, b.max), "{rule:?} {cell:x}");
                mixed += usize::from(a.min < 50.0 && a.max >= 50.0);
            }
            assert!(mixed > 0, "{rule:?}: no cell drew from both files");
        }
    }
}

#[test]
fn mass_preserving_overlay_conserves_selected_pixels_across_workers() {
    // NoData rows span whole strips, and the bbox selects only part of the
    // raster. Each cell's observations arrive in the same order for any worker
    // count, so serial and parallel scans match and the sums equal the selected
    // pixels' total.
    const NODATA: f32 = -9999.0;
    let empty_rows = |r: u32| (12..16).contains(&r) || (44..48).contains(&r);
    let value = |c: u32, r: u32| {
        if empty_rows(r) || (r + c).is_multiple_of(19) {
            NODATA
        } else {
            ((r * 3 + c) % 17 + 1) as f32
        }
    };
    let (_tmp, path) = TestGeoTiffBuilder::new(128, 96)
        .origin(-122.5, 37.85)
        .pixel_size(0.002)
        .gdal_nodata("-9999")
        .create_f32_tempfile(value);
    let expected: f64 = (8..88)
        .flat_map(|r| (16..112).map(move |c| (r, c)))
        .filter(|&(r, c)| value(c, r) != NODATA)
        .map(|(r, c)| f64::from(value(c, r)))
        .sum();
    for (grid, res) in [
        (GridKind::H3, 8),
        (GridKind::S2, 12),
        (GridKind::Healpix, 12),
    ] {
        let mut cfg = config(
            grid,
            res,
            TransferMode::Overlay {
                weighted: true,
                mass_preserve: true,
            },
        );
        cfg.bbox = Some([-122.468, 37.674, -122.276, 37.834]);
        cfg.aggregation_workers = Some(1);
        let serial = scan(&path, &cfg);
        cfg.aggregation_workers = Some(4);
        let parallel = scan(&path, &cfg);
        assert!(!serial.is_empty());
        assert_eq!(parallel, serial, "{grid}");
        let total: f64 = parallel.values().map(|cell| cell.sum).sum();
        assert!(
            (total - expected).abs() < 1e-7,
            "{grid}: {total} vs {expected}"
        );
    }
}

#[test]
fn transfer_profile_reports_subphases_and_peak_bytes() {
    use dggs_stream_core::run_profile::RunProfile;

    let (_tmp, path) = TestGeoTiffBuilder::new(128, 96)
        .origin(-122.5, 37.85)
        .pixel_size(0.002)
        .gdal_nodata("-9999")
        .create_f32_tempfile(|c, r| (c + r) as f32);

    for (label, res, mode) in [
        (
            "overlay",
            9,
            TransferMode::Overlay {
                weighted: true,
                mass_preserve: false,
            },
        ),
        (
            "mass_preserve",
            9,
            TransferMode::Overlay {
                weighted: true,
                mass_preserve: true,
            },
        ),
        ("coarse", 2, TransferMode::OVERLAY),
        (
            "interpolate",
            9,
            TransferMode::Interpolate(Interpolation::Bilinear),
        ),
    ] {
        let profile = RunProfile::new();
        let mut cfg = config(GridKind::H3, res, mode);
        cfg.profile = Some(profile.clone());
        let cells = scan(&path, &cfg);
        assert!(!cells.is_empty(), "{label}");
        let report = profile.report();
        let kernel = report.phase("kernel").unwrap();
        let names: Vec<&str> = kernel.children.iter().map(|c| c.name).collect();
        assert_eq!(
            names,
            vec!["window_load", "cell_list", "worker", "reduce_finish"],
            "{label}: {names:?}"
        );
        assert!(
            report.phase("window_load").unwrap().wall_ms > 0.0,
            "{label}"
        );
        assert!(report.phase("cell_list").unwrap().wall_ms > 0.0, "{label}");
        assert!(report.phase("worker").unwrap().wall_ms > 0.0, "{label}");
        assert!(
            report.phase("reduce_finish").unwrap().wall_ms > 0.0,
            "{label}"
        );
        assert!(report.peak_decoded_bytes > 0, "{label}");
        assert_eq!(report.cells_skipped, 0, "{label}");
        match label {
            // Single-block direct overlay and interpolate bypass `pending` completely.
            "overlay" | "interpolate" => assert_eq!(report.peak_active_bytes, 0, "{label}"),
            _ => assert!(report.peak_active_bytes > 0, "{label}"),
        }
    }

    // Multi-block overlay still holds seam cells in `pending` across window boundaries.
    let multi_dir = tempfile::tempdir().unwrap();
    let multi_path = multi_dir.path().join("multi.tif");
    crate::helpers::write_tiled(
        &multi_path,
        (128, 96),
        (64, 16),
        crate::helpers::Crs::Geographic {
            lon: -122.5,
            lat: 37.85,
            pixel_deg: 0.002,
        },
        "-9999",
        |c, r| (c + r) as f32,
    );
    let profile = RunProfile::new();
    let mut cfg = config(GridKind::H3, 9, TransferMode::OVERLAY);
    cfg.decode_budget_bytes = 128 * 16 * 4;
    cfg.profile = Some(profile.clone());
    assert!(!scan(&multi_path, &cfg).is_empty());
    let report = profile.report();
    assert!(report.windows > 1);
    assert!(report.peak_active_bytes > 0);

    let (_tmp, path) = TestGeoTiffBuilder::new(128, 96)
        .origin(-122.5, 37.85)
        .pixel_size(0.002)
        .gdal_nodata("-9999")
        .create_f32_tempfile(|_, _| -9999.0);
    let profile = RunProfile::new();
    let mut cfg = config(GridKind::H3, 9, TransferMode::OVERLAY);
    cfg.profile = Some(profile.clone());
    assert!(scan(&path, &cfg).is_empty());
    // The entire NoData window was pruned before any candidate was enumerated.
    assert_eq!(profile.report().cells_skipped, 0);
    assert_eq!(profile.report().phase("worker").unwrap().wall_ms, 0.0);
    assert!(profile.report().peak_decoded_bytes > 0);

    // Strict scans still project the candidates so boundary errors can surface.
    cfg.strict_transforms = true;
    let strict_profile = RunProfile::new();
    cfg.profile = Some(strict_profile.clone());
    assert!(scan(&path, &cfg).is_empty());
    assert!(strict_profile.report().cells_skipped > 0);
}

/// Compacted `overlay` and `interpolate` output against the same scan uncompacted: every
/// parent row is the merge of all its children, every other child is kept as is, and no
/// cell is reported both as itself and through its parent.
#[test]
fn transfer_modes_compact_complete_sibling_groups_on_all_grids() {
    let (_tmp, path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(|c, r| ((3 * c + r) % 23) as f32);
    let modes = [
        TransferMode::OVERLAY,
        TransferMode::Overlay {
            weighted: true,
            mass_preserve: true,
        },
        TransferMode::Interpolate(Interpolation::Bilinear),
    ];
    for grid in GridKind::ALL {
        for mode in modes {
            let offset = if matches!(mode, TransferMode::Interpolate(_)) {
                1
            } else {
                -1
            };
            let res = matched(grid, offset);
            let mut cfg = config(grid, res, mode);
            // Small blocks, so groups span blocks and wait for the horizon.
            cfg.decode_budget_bytes = 64 * 1024;
            let plain = scan(&path, &cfg);
            cfg.compact_children = true;
            let compact = scan(&path, &cfg);
            let label = format!("{grid} {mode:?} r{res}");

            let mut parents = 0;
            let mut covered = std::collections::BTreeSet::new();
            for (&cell, acc) in &compact {
                let cell_res = grid.resolution(cell).unwrap();
                if cell_res == res {
                    let child = &plain[&cell];
                    assert_eq!(acc.count, child.count, "{label}");
                    assert_eq!(acc.sum, child.sum, "{label}");
                    assert!(covered.insert(cell), "{label}");
                    continue;
                }
                assert_eq!(cell_res + 1, res, "{label}");
                parents += 1;
                let mut kids = Vec::new();
                grid.children_into(cell, res, &mut kids);
                assert_eq!(
                    kids.len(),
                    grid.expected_immediate_children(cell, cell_res),
                    "{label}"
                );
                let mut merged = ContinuousAccumulator::default();
                for kid in &kids {
                    merged.merge(plain.get(kid).expect("every child scanned"));
                    assert!(!compact.contains_key(kid), "{label}: child and parent");
                    assert!(covered.insert(*kid), "{label}");
                }
                assert!(
                    (acc.count - merged.count).abs() <= 1e-9 * merged.count,
                    "{label}"
                );
                assert!(
                    (acc.sum - merged.sum).abs() <= 1e-9 * merged.sum.abs().max(1.0),
                    "{label}"
                );
                assert_eq!((acc.min, acc.max), (merged.min, merged.max), "{label}");
            }
            assert_eq!(
                covered.len(),
                plain.len(),
                "{label}: every cell kept or compacted"
            );
            assert!(parents > 0, "{label}: no group compacted");
        }
    }
}

#[test]
fn categorical_overlay_compaction_conserves_class_areas() {
    let (_tmp, path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(|c, r| ((c / 5 + r / 7) % 3) as f32);
    let totals = |cfg: &MultiResolutionConfig| {
        let reader = GeoTiffStreamReader::open(&path).unwrap();
        let mut streamer = MultiCategoricalHorizonStreamer::new(reader, cfg).unwrap();
        assert_eq!(streamer.transfer_mode(), TransferMode::OVERLAY);
        let (mut rows, mut parents, mut classes) = (0, 0, [0.0; 3]);
        while streamer
            .drain_completed_into(333, |_, rec| {
                rows += 1;
                parents += usize::from(rec.resolution + 1 == cfg.resolutions[0]);
                for (class, total) in classes.iter_mut().enumerate() {
                    *total += rec.accumulator.get_class_count(class as i64);
                }
            })
            .unwrap()
            > 0
        {}
        assert!(streamer.is_finished());
        (rows, parents, classes)
    };
    for grid in GridKind::ALL {
        let mut cfg = config(grid, matched(grid, -1), TransferMode::OVERLAY);
        let (plain_rows, _, plain) = totals(&cfg);
        cfg.compact_children = true;
        let (rows, parents, compact) = totals(&cfg);
        assert!(parents > 0 && rows < plain_rows, "{grid}");
        for (a, b) in plain.iter().zip(&compact) {
            assert!((a - b).abs() <= 1e-9 * a.max(1.0), "{grid}: {a} vs {b}");
        }
    }
}

/// `compact = 'identical'` on a raster of uniform 24-pixel blocks, in every mode: only
/// groups whose children all hold one shared value become parents, a parent keeps that
/// value exactly, and every other cell is output as it is without compaction.
#[test]
fn identical_compaction_merges_only_uniform_groups_in_every_mode() {
    use dggs_stream_core::aggregator::multi_horizon::CompactionRule;
    let (_tmp, path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(|c, r| ((c / 24 + 7 * (r / 24)) % 5) as f32);
    let modes = [
        TransferMode::AssignCenters,
        TransferMode::OVERLAY,
        TransferMode::Interpolate(Interpolation::Nearest),
    ];
    for grid in GridKind::ALL {
        for mode in modes {
            let res = matched(grid, -1);
            let mut cfg = config(grid, res, mode);
            cfg.decode_budget_bytes = 64 * 1024;
            let plain = scan(&path, &cfg);
            cfg.compact_children = true;
            let merged = scan(&path, &cfg);
            cfg.compaction_rule = CompactionRule::Identical;
            let identical = scan(&path, &cfg);
            let label = format!("{grid} {mode:?} r{res}");

            let (mut kept, mut uniform_parents, mut mixed_groups) = (0, 0, 0);
            for (&cell, acc) in &identical {
                if grid.resolution(cell).unwrap() == res {
                    assert_eq!(acc.count, plain[&cell].count, "{label}");
                    assert_eq!(acc.sum, plain[&cell].sum, "{label}");
                    kept += 1;
                    continue;
                }
                uniform_parents += 1;
                let value = acc.constant_value().expect("a parent holds one value");
                let mut kids = Vec::new();
                grid.children_into(cell, res, &mut kids);
                let mut count = 0.0;
                for kid in &kids {
                    assert_eq!(plain[kid].constant_value(), Some(value), "{label}");
                    assert!(!identical.contains_key(kid), "{label}");
                    count += plain[kid].count;
                }
                assert!((acc.count - count).abs() <= 1e-9 * count, "{label}");
                // The same group compacts under the default rule.
                assert!(merged.contains_key(&cell), "{label}");
            }
            // Groups the default rule merged but `identical` kept apart are mixed.
            for (&cell, acc) in &merged {
                if grid.resolution(cell).unwrap() + 1 == res && !identical.contains_key(&cell) {
                    assert!(acc.constant_value().is_none(), "{label}");
                    mixed_groups += 1;
                }
            }
            let children: usize = identical
                .keys()
                .filter(|&&c| grid.resolution(c).unwrap() + 1 == res)
                .map(|&c| grid.expected_immediate_children(c, res - 1))
                .sum();
            assert_eq!(kept + children, plain.len(), "{label}: every cell once");
            assert!(uniform_parents > 0, "{label}: no uniform group compacted");
            assert!(mixed_groups > 0, "{label}: no mixed group kept apart");
        }
    }
}

#[test]
fn identical_categorical_compaction_needs_a_single_shared_class() {
    use dggs_stream_core::aggregator::multi_horizon::CompactionRule;
    let (_tmp, path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(|c, r| ((c / 24 + r / 24) % 3) as f32);
    for grid in GridKind::ALL {
        for mode in [TransferMode::AssignCenters, TransferMode::OVERLAY] {
            let res = matched(grid, -1);
            let mut cfg = config(grid, res, mode);
            cfg.compact_children = true;
            cfg.compaction_rule = CompactionRule::Identical;
            let reader = GeoTiffStreamReader::open(&path).unwrap();
            let mut streamer = MultiCategoricalHorizonStreamer::new(reader, &cfg).unwrap();
            let (mut parents, mut children_mixed) = (0, 0);
            while streamer
                .drain_completed_into(333, |_, rec| {
                    if rec.resolution + 1 == res {
                        parents += 1;
                        assert_eq!(rec.accumulator.unique_classes(), 1, "{grid} {mode:?}");
                    } else if rec.accumulator.unique_classes() > 1 {
                        children_mixed += 1;
                    }
                })
                .unwrap()
                > 0
            {}
            assert!(parents > 0 && children_mixed > 0, "{grid} {mode:?}");
        }
    }
}

/// `compaction_tolerance` on uniform blocks with up to 0.04 of noise: without a tolerance
/// the noise keeps groups apart; with 0.05 every group inside a block compacts, its values
/// span at most the tolerance, and groups across block edges (values 1 apart) do not.
#[test]
fn compaction_tolerance_bounds_the_spread_of_compacted_groups() {
    use dggs_stream_core::aggregator::multi_horizon::CompactionRule;
    let (_tmp, path) = TestGeoTiffBuilder::new(W, H)
        .origin(ORIGIN.0, ORIGIN.1)
        .pixel_size(PIXEL)
        .create_f32_tempfile(|c, r| {
            ((c / 24 + 7 * (r / 24)) % 5) as f32 + ((7 * c + 3 * r) % 5) as f32 * 0.01
        });
    let tolerance = 0.05;
    for grid in GridKind::ALL {
        for mode in [
            TransferMode::AssignCenters,
            TransferMode::OVERLAY,
            TransferMode::Interpolate(Interpolation::Bilinear),
        ] {
            let res = matched(grid, -1);
            let label = format!("{grid} {mode:?} r{res}");
            let mut cfg = config(grid, res, mode);
            let plain = scan(&path, &cfg);
            cfg.compact_children = true;
            cfg.compaction_rule = CompactionRule::Identical;
            let exact = scan(&path, &cfg);
            cfg.compaction_tolerance = tolerance;
            let tolerant = scan(&path, &cfg);

            let parents = |cells: &BTreeMap<u64, ContinuousAccumulator>| {
                cells
                    .keys()
                    .filter(|&&c| grid.resolution(c).unwrap() + 1 == res)
                    .count()
            };
            assert!(parents(&tolerant) > parents(&exact), "{label}");
            let mut kids = Vec::new();
            let mut covered = 0;
            for (&cell, acc) in &tolerant {
                if grid.resolution(cell).unwrap() == res {
                    covered += 1;
                    continue;
                }
                assert!(acc.max - acc.min <= tolerance, "{label}: {acc:?}");
                grid.children_into(cell, res, &mut kids);
                for kid in &kids {
                    let child = &plain[kid];
                    assert!(child.min >= acc.min && child.max <= acc.max, "{label}");
                    assert!((child.mean() - acc.mean()).abs() <= tolerance, "{label}");
                    covered += 1;
                }
            }
            assert_eq!(covered, plain.len(), "{label}: every cell once");
        }
    }
}

#[test]
fn compaction_tolerance_is_validated() {
    use dggs_stream_core::aggregator::multi_horizon::CompactionRule;
    let mut cfg = config(GridKind::H3, 8, TransferMode::AssignCenters);
    cfg.compaction_tolerance = 0.1;
    assert!(cfg
        .validate()
        .unwrap_err()
        .to_string()
        .contains("'identical'"));
    cfg.compact_children = true;
    assert!(cfg
        .validate()
        .unwrap_err()
        .to_string()
        .contains("'identical'"));
    cfg.compaction_rule = CompactionRule::Identical;
    assert!(cfg.validate().is_ok());
    for bad in [-0.1, f64::NAN, f64::INFINITY] {
        cfg.compaction_tolerance = bad;
        assert!(cfg.validate().is_err(), "{bad}");
    }
}
