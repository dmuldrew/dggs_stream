use super::*;

#[test]
fn coordinate_aware_engine_receives_absolute_pixel_positions() {
    type Observation = (usize, usize, u8, f64);
    struct Engine;
    impl ScanlineEngine<u8, Vec<Observation>> for Engine {
        type Sample = u8;

        fn needs_pixel_coordinates(&self) -> bool {
            true
        }
        fn combine_sample_weights(&self) -> bool {
            true
        }
        fn new_acc(&self) -> Vec<Observation> {
            Vec::new()
        }
        fn clear_acc(&self, acc: &mut Vec<Observation>) {
            acc.clear();
        }
        fn has_samples(&self, acc: &Vec<Observation>) -> bool {
            !acc.is_empty()
        }
        fn merge_acc(&self, dest: &mut Vec<Observation>, src: &Vec<Observation>) {
            dest.extend_from_slice(src);
        }
        fn accumulate_span(&self, _: &mut Vec<Observation>, _: &[u8]) {
            panic!("coordinate-aware scans must not use spans");
        }
        fn accumulate_span_multi(&self, _: &mut [Vec<Observation>], _: &[u8]) {
            panic!("coordinate-aware scans must not use spans");
        }
        fn get_sample(&self, value: u8) -> Option<u8> {
            (value != 0).then_some(value)
        }
        fn update_sample(&self, _: &mut Vec<Observation>, _: u8, _: f64) {
            panic!("expected an update with coordinates");
        }
        fn update_sample_at(
            &self,
            acc: &mut Vec<Observation>,
            value: u8,
            weight: f64,
            col: usize,
            row: usize,
        ) {
            acc.push((col, row, value, weight));
        }
    }

    let chunk = RasterChunk {
        col_offset: 10,
        row_offset: 20,
        width: 2,
        height: 2,
    };
    let gt = GeoTransform {
        c0: -122.5,
        a: 0.001,
        b: 0.0,
        f0: 38.0,
        d: 0.0,
        e: -0.001,
    };
    let resolutions = [5u8, 9].map(|r| Resolution::try_from(r).unwrap());
    let crs = CrsTransformer::Wgs84Identity;
    let engine = Engine;

    for sampling in [SamplingPattern::center(), SamplingPattern::rgss()] {
        let ctx = WalkContext {
            chunk: &chunk,
            resolutions: &resolutions,
            crs: &crs,
            gt: &gt,
            sampling: &sampling,
            bbox: None,
            stride: 0,
            samples_per_pixel: 1,
            owner: None,
            band_scaling: &[],
            mask: None,
            band_presence: None,
            alpha_sample: None,
            emit_nodata: false,
            histogram_bins: None,
            grid: GridKind::H3,
            resolution_u8s: &[],
        };
        for interleaved in [false, true] {
            let mut maps: Vec<CellMap<Vec<Observation>>> =
                (0..resolutions.len()).map(|_| CellMap::default()).collect();
            if interleaved {
                let ctx = WalkContext {
                    samples_per_pixel: 2,
                    ..ctx
                };
                walk_interleaved(
                    &ctx,
                    &[1, 99, 2, 99, 3, 99, 4, 99],
                    |p| Some(p[0]),
                    &engine,
                    &mut maps,
                );
            } else {
                walk_direct(&ctx, &[1, 2, 3, 4], |_| false, &engine, &mut maps);
            }
            for map in maps {
                let mut sums = [0.0; 4];
                for &(col, row, value, weight) in map.values().flatten() {
                    let index = (value - 1) as usize;
                    assert_eq!((col, row), (10 + index % 2, 20 + index / 2));
                    sums[index] += weight;
                }
                for sum in sums {
                    assert!((sum - 1.0).abs() < 1e-12);
                }
            }
        }
    }
}

#[test]
fn test_is_point_in_bbox() {
    let bbox = Some([-122.5, 37.5, -122.0, 38.0]);
    assert!(is_point_in_bbox(-122.25, 37.75, bbox));
    assert!(is_point_in_bbox(-122.5, 37.5, bbox));
    assert!(is_point_in_bbox(-122.0, 38.0, bbox));
    assert!(!is_point_in_bbox(-122.6, 37.75, bbox));
    assert!(!is_point_in_bbox(-122.25, 38.1, bbox));
    assert!(is_point_in_bbox(0.0, 0.0, None));

    // Antimeridian-crossing bbox (e.g. Fiji [178.0, -20.0, -178.0, -15.0])
    let fiji_bbox = Some([178.0, -20.0, -178.0, -15.0]);
    assert!(is_point_in_bbox(179.0, -18.0, fiji_bbox));
    assert!(is_point_in_bbox(-179.0, -18.0, fiji_bbox));
    // Unnormalized longitude wrapping (181.0 -> -179.0)
    assert!(is_point_in_bbox(181.0, -18.0, fiji_bbox));
    // Outside longitude
    assert!(!is_point_in_bbox(175.0, -18.0, fiji_bbox));
    assert!(!is_point_in_bbox(-175.0, -18.0, fiji_bbox));
    // Outside latitude
    assert!(!is_point_in_bbox(179.0, -21.0, fiji_bbox));
}

fn pruned(c0: f64, bbox: [f64; 4], sampling: &SamplingPattern) -> Option<Range<usize>> {
    let gt = GeoTransform {
        c0,
        a: 0.1,
        b: 0.0,
        f0: -17.0,
        d: 0.0,
        e: -0.1,
    };
    let chunk = RasterChunk {
        col_offset: 0,
        row_offset: 0,
        width: 200,
        height: 1,
    };
    let ctx = WalkContext {
        chunk: &chunk,
        grid: GridKind::H3,
        resolutions: &[],
        resolution_u8s: &[],
        crs: &CrsTransformer::Wgs84Identity,
        gt: &gt,
        sampling,
        bbox: Some(bbox),
        stride: 200,
        samples_per_pixel: 1,
        owner: None,
        band_scaling: &[],
        mask: None,
        band_presence: None,
        alpha_sample: None,
        emit_nodata: false,
        histogram_bins: None,
    };
    RowPruner::new(&ctx).unwrap().columns(&ctx, 0, 200)
}

#[test]
fn mercator_row_latitudes_match_per_sample_projection_bitwise() {
    let chunk = RasterChunk {
        col_offset: 0,
        row_offset: 0,
        width: 1,
        height: 1,
    };
    for gt in [
        // North-up, origin north of the equator.
        GeoTransform {
            c0: -13_627_665.27,
            a: 30.0,
            b: 0.0,
            f0: 4_547_675.35,
            d: 0.0,
            e: -30.0,
        },
        // Southern hemisphere, origin at -0.0, south-up rows.
        GeoTransform {
            c0: 0.0,
            a: 152.874_057_3,
            b: 0.0,
            f0: -0.0,
            d: -0.0,
            e: 152.874_057_3,
        },
    ] {
        for sampling in [SamplingPattern::center(), SamplingPattern::sixteen_point()] {
            let ctx = WalkContext {
                chunk: &chunk,
                grid: GridKind::H3,
                resolutions: &[],
                resolution_u8s: &[],
                crs: &CrsTransformer::WebMercatorFast,
                gt: &gt,
                sampling: &sampling,
                bbox: None,
                stride: 1,
                samples_per_pixel: 1,
                owner: None,
                band_scaling: &[],
                mask: None,
                band_presence: None,
                alpha_sample: None,
                emit_nodata: false,
                histogram_bins: None,
            };
            let mut projector = SampleProjector::new(&ctx);
            assert!(matches!(projector.cache, RowCache::Mercator(_)));
            let reference = CoordinateTransformer::new(&gt, ctx.crs);
            for row in [0usize, 1, 7, 4_095, 100_000] {
                projector.start_row(&ctx, row);
                for col in [0usize, 3, 65_535] {
                    for (k, sp) in sampling.points.iter().enumerate() {
                        let (lon, lat) = projector.project(col, row, k, *sp).unwrap();
                        let (rlon, rlat) = reference.subpixel_to_wgs84(col, row, *sp).unwrap();
                        assert_eq!(lon.to_bits(), rlon.to_bits());
                        assert_eq!(lat.to_bits(), rlat.to_bits());
                    }
                }
            }
        }
    }
}

fn check_row_cache_shear(d: f64) {
    use crate::crs::transformer::AlbersConicFast;

    let chunk = RasterChunk {
        col_offset: 3,
        row_offset: 7,
        width: 4,
        height: 2,
    };
    for crs in [
        CrsTransformer::Wgs84Identity,
        CrsTransformer::WebMercatorFast,
        CrsTransformer::AlbersConic(AlbersConicFast::epsg_5070()),
        CrsTransformer::AlbersConic(AlbersConicFast::with_offsets(
            -18.0, -36.0, -25.0, 132.0, 12345.0, -9876.0,
        )),
    ] {
        let gt = GeoTransform {
            c0: 1.0,
            a: 0.1,
            b: 0.03,
            f0: 2.0,
            d,
            e: -0.1,
        };
        for sampling in [SamplingPattern::center(), SamplingPattern::rgss()] {
            let ctx = WalkContext {
                chunk: &chunk,
                grid: GridKind::H3,
                resolutions: &[],
                resolution_u8s: &[],
                crs: &crs,
                gt: &gt,
                sampling: &sampling,
                bbox: None,
                stride: 4,
                samples_per_pixel: 1,
                owner: None,
                band_scaling: &[],
                mask: None,
                band_presence: None,
                alpha_sample: None,
                emit_nodata: false,
                histogram_bins: None,
            };
            let mut projector = SampleProjector::new(&ctx);
            match (&crs, &projector.cache) {
                (CrsTransformer::Wgs84Identity, RowCache::Wgs84(_))
                | (CrsTransformer::WebMercatorFast, RowCache::Mercator(_))
                | (CrsTransformer::AlbersConic(_), RowCache::Albers(_, Some(_))) => {
                    assert_eq!(d, 0.0)
                }
                (_, RowCache::None | RowCache::Albers(_, None)) => assert_ne!(d, 0.0),
                _ => panic!("incorrect row-cache mode"),
            }
            #[cfg(feature = "stream-profile")]
            let scope = super::super::profile::WorkerScope::new();
            for row in [7, 8] {
                projector.start_row(&ctx, row);
                for col in [3, 4, 6] {
                    for (k, &sp) in sampling.points.iter().enumerate() {
                        let (x, y) = gt.pixel_to_coord(col as f64 + sp.dx, row as f64 + sp.dy);
                        assert_eq!(
                            projector.project(col, row, k, sp),
                            Some(crs.transform_point(x, y).unwrap())
                        );
                    }
                }
            }
            #[cfg(feature = "stream-profile")]
            assert_eq!(
                scope.snapshot().transform_calls,
                (6 * sampling.points.len()) as u64
            );
        }
    }
}

#[test]
fn horizontal_shear_keeps_row_hoisting_and_exact_coordinates() {
    check_row_cache_shear(0.0);
}

#[test]
fn vertical_shear_disables_row_hoisting_and_keeps_exact_coordinates() {
    check_row_cache_shear(0.02);
}

#[test]
fn row_pruner_is_conservative_and_never_prunes_wrapped_rows() {
    let center = SamplingPattern::center();
    // Centers 160.05 + 0.1c inside [170, 171] -> c in 100..=109.
    let cols = pruned(160.0, [170.0, -20.0, 171.0, -15.0], &center).unwrap();
    assert!(cols.start <= 100 && cols.end >= 110 && cols.len() <= 14);
    // Antimeridian bboxes and rows past 180 keep every column.
    let fiji = [178.0, -20.0, -178.0, -15.0];
    assert_eq!(pruned(160.0, fiji, &center), Some(0..200));
    assert_eq!(
        pruned(170.0, [-179.0, -20.0, -178.0, -15.0], &center),
        Some(0..200)
    );
    // Latitude outside the bbox drops the row.
    assert_eq!(pruned(160.0, [170.0, 0.0, 171.0, 1.0], &center), None);
    // Supersampled pixels reach further than their centers.
    let nine = SamplingPattern::nine_point();
    let cols = pruned(160.0, [170.0, -20.0, 171.0, -15.0], &nine).unwrap();
    assert!(cols.start <= 99 && cols.end >= 111);
}

#[derive(Clone, Default)]
struct OracleAcc {
    count: usize,
    sum: f64,
    empty_seen: bool,
}

struct OracleEngine {
    emit_nodata: bool,
}

impl ScanlineEngine<f32, OracleAcc> for OracleEngine {
    type Sample = f64;

    fn masked_sample(&self) -> Option<f64> {
        self.emit_nodata.then_some(f64::NAN)
    }

    fn new_acc(&self) -> OracleAcc {
        OracleAcc::default()
    }

    fn clear_acc(&self, acc: &mut OracleAcc) {
        *acc = OracleAcc::default();
    }

    fn has_samples(&self, acc: &OracleAcc) -> bool {
        acc.count > 0 || (self.emit_nodata && acc.empty_seen)
    }

    fn merge_acc(&self, dest: &mut OracleAcc, src: &OracleAcc) {
        dest.count += src.count;
        dest.sum += src.sum;
        dest.empty_seen |= src.empty_seen;
    }

    fn accumulate_span(&self, acc: &mut OracleAcc, slice: &[f32]) {
        if self.emit_nodata && !slice.is_empty() {
            acc.empty_seen = true;
        }
        for &v in slice {
            if v.is_finite() {
                acc.count += 1;
                acc.sum += f64::from(v);
            }
        }
    }

    fn accumulate_span_multi(&self, run_accs: &mut [OracleAcc], slice: &[f32]) {
        for acc in run_accs {
            self.accumulate_span(acc, slice);
        }
    }

    fn get_sample(&self, pixel: f32) -> Option<f64> {
        if pixel.is_finite() {
            Some(f64::from(pixel))
        } else if self.emit_nodata {
            Some(f64::NAN)
        } else {
            None
        }
    }

    fn update_sample(&self, acc: &mut OracleAcc, sample: f64, _weight: f64) {
        if self.emit_nodata {
            acc.empty_seen = true;
        }
        if sample.is_finite() {
            acc.count += 1;
            acc.sum += sample;
        }
    }
}

fn verify_walk_direct_against_oracle(
    grid: GridKind,
    res_u8s: &[u8],
    crs: &CrsTransformer,
    gt: &GeoTransform,
    bbox: Option<[f64; 4]>,
    emit_nodata: bool,
) {
    let width = 160usize;
    let height = 10usize;
    let chunk = RasterChunk {
        col_offset: 5,
        row_offset: 7,
        width: width as u32,
        height: height as u32,
    };
    let mut values = vec![0.0f32; width * height];
    for r in 0..height {
        for c in 0..width {
            let idx = r * width + c;
            values[idx] =
                if (r == 2) || ((70..136).contains(&c) && r % 3 == 1) || idx.is_multiple_of(17) {
                    f32::NAN
                } else {
                    ((c * 7 + r * 13) % 97) as f32 * 0.5 + 1.0
                };
        }
    }
    let dummy_res = [Resolution::Seven];
    let ctx = WalkContext {
        chunk: &chunk,
        grid,
        resolutions: &dummy_res,
        resolution_u8s: res_u8s,
        crs,
        gt,
        sampling: &SamplingPattern::center(),
        bbox,
        stride: width as u32,
        samples_per_pixel: 1,
        owner: None,
        band_scaling: &[],
        mask: None,
        band_presence: None,
        alpha_sample: None,
        emit_nodata,
        histogram_bins: None,
    };
    let engine = OracleEngine { emit_nodata };
    let mut actual: Vec<CellMap<OracleAcc>> =
        (0..res_u8s.len()).map(|_| CellMap::default()).collect();
    walk_direct(
        &ctx,
        &values,
        |row| !emit_nodata && row.iter().all(|v| !v.is_finite()),
        &engine,
        &mut actual,
    );

    let mut expected: Vec<CellMap<OracleAcc>> =
        (0..res_u8s.len()).map(|_| CellMap::default()).collect();
    for r in 0..height {
        let row_idx = chunk.row_offset as usize + r;
        for c in 0..width {
            let v = values[r * width + c];
            if !emit_nodata && !v.is_finite() {
                continue;
            }
            let col_idx = chunk.col_offset as usize + c;
            let (x, y) = gt.pixel_center_to_coord(col_idx, row_idx);
            let Ok((lon, lat)) = crs.transform_point(x, y) else {
                continue;
            };
            if !(-90.0..=90.0).contains(&lat) || !is_point_in_bbox(lon, lat, bbox) {
                continue;
            }
            for (i, &res) in res_u8s.iter().enumerate() {
                let Some(cell) = grid.cell_at(lat, lon, res) else {
                    continue;
                };
                let entry = expected[i].entry(cell).or_default();
                if emit_nodata {
                    entry.empty_seen = true;
                }
                if v.is_finite() {
                    entry.count += 1;
                    entry.sum += f64::from(v);
                }
            }
        }
    }
    assert_eq!(actual.len(), expected.len());
    for i in 0..res_u8s.len() {
        assert_eq!(
            actual[i].len(),
            expected[i].len(),
            "{grid:?} res={} bbox={bbox:?} emit={emit_nodata}",
            res_u8s[i]
        );
        for (cell, exp) in &expected[i] {
            let got = &actual[i][cell];
            assert_eq!(got.count, exp.count, "{grid:?} cell={cell:#x}");
            assert!(
                (got.sum - exp.sum).abs() <= 1e-12,
                "{grid:?} cell={cell:#x}: {} != {}",
                got.sum,
                exp.sum
            );
        }
    }
}

#[test]
fn h3_affine_centers_match_scalar_at_cell_vertices() {
    for (lon, lat) in [(-122.0, 39.0), (179.99, -17.0)] {
        let cell = GridKind::H3.cell_at(lat, lon, 11).unwrap();
        let mut vertices = [(0.0, 0.0); 10];
        let n = GridKind::H3.boundary_lng_lat(cell, &mut vertices);
        for &(lon, lat) in &vertices[..n] {
            for crs in [
                CrsTransformer::Wgs84Identity,
                CrsTransformer::WebMercatorFast,
            ] {
                let (x, y) = match crs {
                    CrsTransformer::WebMercatorFast => (
                        WGS84_A * lon.to_radians(),
                        WGS84_A * lat.to_radians().tan().asinh(),
                    ),
                    _ => (lon, lat),
                };
                // Straddle the vertex in steps of one representable coordinate.
                let a = x.next_up() - x;
                let e = y.next_down() - y;
                let gt = GeoTransform {
                    c0: x - 80.5 * a,
                    a,
                    b: 0.0,
                    f0: y - 12.5 * e,
                    d: 0.0,
                    e,
                };
                verify_walk_direct_against_oracle(GridKind::H3, &[7, 11], &crs, &gt, None, false);
            }
        }
    }
}

#[test]
fn walk_direct_row_batch_and_bbox_match_reference_oracle() {
    let wgs84 = CrsTransformer::Wgs84Identity;
    let wgs84_gt = GeoTransform {
        c0: -101.2,
        a: 0.005,
        b: 0.0,
        f0: 40.5,
        d: 0.0,
        e: -0.005,
    };
    let wgs84_wrap_gt = GeoTransform {
        c0: 179.6,
        a: 0.005,
        b: 0.0,
        f0: -17.0,
        d: 0.0,
        e: -0.005,
    };
    let mercator = CrsTransformer::WebMercatorFast;
    let mercator_gt = GeoTransform {
        c0: -11_200_000.0,
        a: 500.0,
        b: 0.0,
        f0: 4_850_000.0,
        d: 0.0,
        e: -500.0,
    };

    for (grid, res_u8s) in [
        (GridKind::H3, &[7u8, 9][..]),
        (GridKind::A5, &[10u8, 13][..]),
        (GridKind::S2, &[10u8, 14][..]),
        (GridKind::Healpix, &[9u8, 12][..]),
    ] {
        for emit in [false, true] {
            verify_walk_direct_against_oracle(grid, res_u8s, &wgs84, &wgs84_gt, None, emit);
            verify_walk_direct_against_oracle(
                grid,
                res_u8s,
                &wgs84,
                &wgs84_gt,
                Some([-101.05, 40.42, -100.55, 40.48]),
                emit,
            );
            verify_walk_direct_against_oracle(
                grid,
                res_u8s,
                &wgs84,
                &wgs84_wrap_gt,
                Some([179.7, -17.2, -179.7, -16.9]),
                emit,
            );
            verify_walk_direct_against_oracle(
                grid,
                res_u8s,
                &mercator,
                &mercator_gt,
                Some([-100.55, 39.8, -100.1, 39.92]),
                emit,
            );
        }
    }
}
