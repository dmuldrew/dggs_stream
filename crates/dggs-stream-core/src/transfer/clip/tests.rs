use super::*;
use crate::crs::transformer::CrsTransformer;
use crate::raster::ground_area::reference::clipped_pixel_area;
use crate::raster::ground_area::{wgs84_pixel_area, PixelAreaWindow};
use proptest::prelude::*;

fn clip_half_plane_ref(
    input: &[(f64, f64)],
    out: &mut Vec<(f64, f64)>,
    vertical: bool,
    bound: f64,
    keep_greater: bool,
) {
    out.clear();
    let n = input.len();
    if n == 0 {
        return;
    }
    let coordinate = |p: (f64, f64)| if vertical { p.0 } else { p.1 };
    let inside = |p: (f64, f64)| {
        if keep_greater {
            coordinate(p) >= bound
        } else {
            coordinate(p) <= bound
        }
    };
    let mut previous = input[n - 1];
    let mut previous_inside = inside(previous);
    for &current in input {
        let current_inside = inside(current);
        if current_inside != previous_inside {
            let (a, b) = (coordinate(previous), coordinate(current));
            let t = (bound - a) / (b - a);
            let crossing = if vertical {
                (bound, previous.1 + t * (current.1 - previous.1))
            } else {
                (previous.0 + t * (current.0 - previous.0), bound)
            };
            out.push(crossing);
        }
        if current_inside {
            out.push(current);
        }
        previous = current;
        previous_inside = current_inside;
    }
}

fn reference_pixel_shapes(
    polygon: &[(f64, f64)],
    rows: (i64, i64),
    width: i64,
    mut visit: impl FnMut(i64, i64, &[(f64, f64)]),
) {
    if polygon.len() < 3 {
        return;
    }
    let (mut min_y, mut max_y) = (f64::INFINITY, f64::NEG_INFINITY);
    for &(_, y) in polygon {
        min_y = min_y.min(y);
        max_y = max_y.max(y);
    }
    if !(min_y.is_finite() && max_y.is_finite()) {
        return;
    }
    let first_row = (min_y.floor() as i64).max(rows.0);
    let last_row = (max_y.ceil() as i64).min(rows.1);
    let (mut below, mut slab, mut right, mut cell) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for r in first_row..last_row {
        clip_half_plane_ref(polygon, &mut below, false, r as f64, true);
        clip_half_plane_ref(&below, &mut slab, false, (r + 1) as f64, false);
        if slab.len() < 3 {
            continue;
        }
        let (mut min_x, mut max_x) = (f64::INFINITY, f64::NEG_INFINITY);
        for &(x, _) in &slab {
            min_x = min_x.min(x);
            max_x = max_x.max(x);
        }
        let first_col = (min_x.floor() as i64).max(0);
        let last_col = (max_x.ceil() as i64).min(width);
        for c in first_col..last_col {
            clip_half_plane_ref(&slab, &mut right, true, c as f64, true);
            clip_half_plane_ref(&right, &mut cell, true, (c + 1) as f64, false);
            if cell.len() >= 3 {
                visit(c, r, &cell);
            }
        }
    }
}

fn reference_pixel_overlaps(
    polygon: &[(f64, f64)],
    rows: (i64, i64),
    width: i64,
) -> std::collections::BTreeMap<(i64, i64), f64> {
    let mut out = std::collections::BTreeMap::new();
    reference_pixel_shapes(polygon, rows, width, |c, r, cell| {
        let area = polygon_area(cell);
        if area > 1e-13 {
            out.insert((c, r), area.min(1.0));
        }
    });
    out
}

fn overlaps(polygon: &[(f64, f64)], rows: (i64, i64), width: i64) -> Vec<(i64, i64, f64)> {
    let mut out = Vec::new();
    pixel_overlaps(polygon, rows, width, |c, r, a| out.push((c, r, a)));
    out
}

fn assert_matches_reference(shape: &[(f64, f64)], rows: (i64, i64), width: i64, tol: f64) {
    let got_vec = overlaps(shape, rows, width);
    let mut got = std::collections::BTreeMap::new();
    for &(c, r, a) in &got_vec {
        assert!(a > 0.0 && a <= 1.0, "out of range ({c}, {r}): {a}");
        assert!(
            got.insert((c, r), a).is_none(),
            "duplicate pixel ({c}, {r})"
        );
    }
    let expected = reference_pixel_overlaps(shape, rows, width);
    for (&key, &want) in &expected {
        let actual = got.get(&key).copied().unwrap_or(0.0);
        assert!(
            (actual - want).abs() <= tol,
            "pixel {key:?}: actual={actual} want={want}"
        );
    }
    for (&key, &actual) in &got {
        let want = expected.get(&key).copied().unwrap_or(0.0);
        assert!(
            (actual - want).abs() <= tol,
            "extra pixel {key:?}: actual={actual} want={want}"
        );
    }
}

#[test]
fn stopping_at_a_boundary_or_interior_overlap_ends_the_walk() {
    let rect = [(0.5, 0.0), (4095.5, 0.0), (4095.5, 4.0), (0.5, 4.0)];
    let mut scratch = ClipScratch::default();
    for stop_at in [1, 1025] {
        let mut visits = 0;
        assert!(!visit_overlaps(
            &rect,
            (0, 4),
            4096,
            &mut scratch,
            |_, _, _| {
                visits += 1;
                visits < stop_at
            }
        ));
        assert_eq!(visits, stop_at);
    }
    // Span callback emits contiguous interior runs rather than per-pixel callbacks.
    let mut span_runs = 0usize;
    let mut covered_pixels = 0i64;
    assert!(visit_overlap_spans_into(
        &rect,
        (0, 4),
        4096,
        &mut scratch,
        |_, c0, c1, area| {
            if c1 - c0 > 4 {
                span_runs += 1;
                assert_eq!(area, 1.0);
            }
            covered_pixels += c1 - c0;
            true
        }
    ));
    assert_eq!(span_runs, 4);
    assert_eq!(covered_pixels, 4 * 4096);
}

#[test]
fn event_limit_stops_the_walk_before_buffering_the_whole_boundary() {
    // A wide, thin diamond crosses many columns in each of a few rows.
    let diamond = [(0.5, 20.5), (2000.5, 16.5), (4000.5, 20.5), (2000.5, 24.5)];
    let mut scratch = ClipScratch::default();
    let mut visits = 0;
    scratch.set_event_limit(Some(10));
    assert!(!visit_overlap_spans_into(
        &diamond,
        (0, 40),
        4100,
        &mut scratch,
        |_, _, _, _| {
            visits += 1;
            true
        }
    ));
    assert_eq!(visits, 0, "the visitor must not run on a truncated walk");
    assert!(
        scratch.events.len() <= 11,
        "{} events",
        scratch.events.len()
    );

    // Lifting the cap visits the same polygon in full.
    scratch.set_event_limit(None);
    let mut covered = 0.0;
    assert!(visit_overlap_spans_into(
        &diamond,
        (0, 40),
        4100,
        &mut scratch,
        |_, c0, c1, area| {
            covered += area * (c1 - c0) as f64;
            true
        }
    ));
    assert!((covered - polygon_area(&diamond)).abs() < 1e-6);
    assert!(scratch.events.len() > 1000);
}

#[test]
fn non_finite_vertices_visit_nothing_in_every_build_profile() {
    for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        for polygon in [
            [(0.0, 0.0), (1.0, 0.0), (bad, 1.0)],
            [(0.0, 0.0), (1.0, 0.0), (1.0, bad)],
            [(bad, bad), (1.0, 0.0), (0.0, 1.0)],
        ] {
            let mut visits = 0;
            pixel_overlaps(&polygon, (0, 1), 1, |_, _, _| visits += 1);
            assert_eq!(visits, 0, "{polygon:?}");
            let mut scratch = ClipScratch::default();
            assert!(visit_overlap_spans_into(
                &polygon,
                (0, 1),
                1,
                &mut scratch,
                |_, _, _, _| {
                    visits += 1;
                    true
                }
            ));
            assert_eq!(visits, 0, "{polygon:?}");
        }
    }
}

#[test]
fn tiny_overlaps_above_the_documented_floor_are_reported() {
    let square = |side: f64| {
        [
            (0.5, 0.5),
            (0.5 + side, 0.5),
            (0.5 + side, 0.5 + side),
            (0.5, 0.5 + side),
        ]
    };
    // 2^-40 of a pixel, far below the 1e-12 cutoff of ordinary overlay but above
    // the clipper's floor.
    let side = 2f64.powi(-20);
    let got = overlaps(&square(side), (0, 2), 2);
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!((got[0].0, got[0].1), (0, 0));
    assert!((got[0].2 / (side * side) - 1.0).abs() < 1e-3, "{got:?}");
    // 2^-48 is under the floor and is documented as skipped.
    assert!(overlaps(&square(2f64.powi(-24)), (0, 2), 2).is_empty());
}

#[test]
fn interior_weights_match_individual_column_clips() {
    let shapes = [
        vec![(-4.25, 1.25), (24.5, 2.25), (20.0, 11.5), (-1.0, 9.5)],
        // A U has two disconnected spans in the same row.
        vec![
            (0., 0.),
            (20., 0.),
            (20., 12.),
            (14., 12.),
            (14., 3.75),
            (6., 3.75),
            (6., 12.),
            (0., 12.),
        ],
        vec![(-1.5, 2.1), (20.5, 2.2), (20.5, 2.3)],
        vec![(2., 2.), (22., 2.), (22., 8.), (2., 8.)],
        // Enclosing the full column & row window.
        vec![(-2.0, -2.0), (25.0, -2.0), (25.0, 20.0), (-2.0, 20.0)],
        // Diamond whose vertices sit strictly inside rows & graze pixel corners.
        vec![(9.0, 2.5), (14.5, 7.0), (9.0, 11.5), (3.5, 7.0)],
    ];
    for mut shape in shapes {
        for _ in 0..2 {
            for rows in [(0, 15), (3, 7)] {
                assert_matches_reference(&shape, rows, 18, 1e-12);
            }
            shape.reverse();
        }
    }
}

#[test]
fn areas_of_simple_shapes() {
    assert_eq!(
        polygon_area(&[(0.0, 0.0), (4.0, 0.0), (4.0, 3.0), (0.0, 3.0)]),
        12.0
    );
    assert_eq!(
        polygon_area(&[(0.0, 0.0), (0.0, 3.0), (4.0, 3.0), (4.0, 0.0)]),
        12.0
    );
    assert_eq!(polygon_area(&[(0.0, 0.0), (4.0, 0.0), (0.0, 3.0)]), 6.0);
    assert_eq!(polygon_area(&[(0.0, 0.0), (1.0, 1.0)]), 0.0);
    // Large coordinate offset still retains sub-pixel accuracy.
    let shifted = [
        (150_000.25, 100_000.5),
        (150_004.25, 100_000.5),
        (150_004.25, 100_003.5),
        (150_000.25, 100_003.5),
    ];
    assert!((polygon_area(&shifted) - 12.0).abs() < 1e-12);
}

#[test]
fn an_aligned_rectangle_covers_whole_and_part_pixels() {
    // x in [0.5, 2.5], y in [1.0, 2.25].
    let rect = [(0.5, 1.0), (2.5, 1.0), (2.5, 2.25), (0.5, 2.25)];
    let got = overlaps(&rect, (0, 10), 10);
    let expected = [
        (0, 1, 0.5),
        (1, 1, 1.0),
        (2, 1, 0.5),
        (0, 2, 0.125),
        (1, 2, 0.25),
        (2, 2, 0.125),
    ];
    assert_eq!(got.len(), expected.len());
    for ((c, r, a), (ec, er, ea)) in got.iter().zip(expected) {
        assert_eq!((*c, *r), (ec, er));
        assert!((a - ea).abs() < 1e-12);
    }
}

#[test]
fn overlaps_sum_to_the_polygon_area_and_respect_the_window() {
    let shapes: [&[(f64, f64)]; 4] = [
        // A hexagon.
        &[
            (3.2, 1.1),
            (6.7, 0.9),
            (8.4, 3.8),
            (6.9, 6.6),
            (3.1, 6.9),
            (1.3, 4.0),
        ],
        // A thin sliver.
        &[(0.2, 0.3), (9.7, 5.1), (9.6, 5.3)],
        // A concave arrow, clockwise.
        &[(1.0, 1.0), (5.0, 4.0), (1.0, 7.0), (2.5, 4.0)],
        // Smaller than a pixel.
        &[(4.2, 4.2), (4.6, 4.3), (4.4, 4.7)],
    ];
    for shape in shapes {
        let all = overlaps(shape, (0, 20), 20);
        let total: f64 = all.iter().map(|o| o.2).sum();
        assert!((total - polygon_area(shape)).abs() < 1e-9, "{shape:?}");
        assert!(all.iter().all(|o| o.2 > 0.0 && o.2 <= 1.0));
        // No pixel is reported twice.
        let mut seen: Vec<(i64, i64)> = all.iter().map(|o| (o.0, o.1)).collect();
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(seen.len(), all.len());
        // Two halves of the rows partition the whole, bit-for-bit.
        let top = overlaps(shape, (0, 4), 20);
        let bottom = overlaps(shape, (4, 20), 20);
        let mut split = top.clone();
        split.extend_from_slice(&bottom);
        assert_eq!(split, all);
        assert!(top.iter().all(|o| o.1 < 4) && bottom.iter().all(|o| o.1 >= 4));
        // A narrower raster keeps only its columns.
        let narrow = overlaps(shape, (0, 20), 5);
        let kept: Vec<_> = all.iter().filter(|o| o.0 < 5).collect();
        assert_eq!(narrow.len(), kept.len());
    }
    // Outside the raster entirely.
    assert!(overlaps(&[(-5.0, -5.0), (-1.0, -5.0), (-1.0, -1.0)], (0, 10), 10).is_empty());
    assert!(overlaps(&[(1.0, 1.0), (2.0, 2.0)], (0, 10), 10).is_empty());
}

#[test]
fn neighbouring_polygons_partition_each_pixel() {
    // Two polygons sharing an edge cover the square [1, 7] x [1, 7] between them.
    let left = [(1.0, 1.0), (4.3, 1.0), (2.9, 7.0), (1.0, 7.0)];
    let right = [(4.3, 1.0), (7.0, 1.0), (7.0, 7.0), (2.9, 7.0)];
    let mut coverage = std::collections::BTreeMap::new();
    for polygon in [&left[..], &right[..]] {
        pixel_overlaps(polygon, (0, 10), 10, |c, r, a| {
            *coverage.entry((c, r)).or_insert(0.0) += a;
        });
    }
    assert_eq!(coverage.len(), 36);
    for ((c, r), area) in coverage {
        assert!((area - 1.0).abs() < 1e-13, "pixel ({c}, {r}): {area}");
    }
}

#[test]
fn large_coordinate_cell_and_vertex_rows_match_reference() {
    let hex: Vec<(f64, f64)> = (0..6)
        .map(|k| {
            let a = 0.41 + std::f64::consts::FRAC_PI_3 * f64::from(k);
            (150_012.3 + 5.7 * a.cos(), 100_008.7 + 5.7 * a.sin())
        })
        .collect();
    assert_matches_reference(&hex, (100_000, 100_020), 150_025, 1e-10);
    let mut reversed = hex.clone();
    reversed.reverse();
    assert_matches_reference(&reversed, (100_000, 100_020), 150_025, 1e-10);
}

/// Area and first moments of `polygon` about `center`, from a fan of triangles.
fn reference_moments(polygon: &[(f64, f64)], center: (f64, f64)) -> OverlapMoments {
    let at = |i: usize| (polygon[i].0 - center.0, polygon[i].1 - center.1);
    let mut sum = (0.0, 0.0, 0.0);
    for i in 1..polygon.len().saturating_sub(1) {
        let (a, b, c) = (at(0), at(i), at(i + 1));
        let area = 0.5 * ((b.0 - a.0) * (c.1 - a.1) - (c.0 - a.0) * (b.1 - a.1));
        sum.0 += area;
        sum.1 += area * (a.0 + b.0 + c.0) / 3.0;
        sum.2 += area * (a.1 + b.1 + c.1) / 3.0;
    }
    let sign = sum.0.signum();
    (sum.0 * sign, sum.1 * sign, sum.2 * sign)
}

#[test]
fn ground_area_spans_match_sutherland_hodgman_at_low_and_high_latitudes() {
    let polygons = [
        // Rotated hexagon
        (0..6)
            .map(|k| {
                let a = 0.29 + std::f64::consts::FRAC_PI_3 * f64::from(k);
                (5.4 + 3.6 * a.cos(), 5.3 + 3.6 * a.sin())
            })
            .collect::<Vec<_>>(),
        // Negatively sloped shallow triangle + left/right clipping
        vec![(-1.3, 2.2), (12.4, 2.7), (4.1, 8.9)],
        // Positively sloped pentagon with vertex rows and concave indent
        vec![(1.2, 1.3), (8.7, 2.4), (9.3, 6.8), (5.0, 4.9), (0.8, 7.6)],
    ];
    for north in [5.0, 85.0] {
        let gt = GeoTransform::from_gdal_array([-10.0, 0.5, 0.0, north, 0.0, -0.4]);
        let (width, height) = (10i64, 10i64);
        let row_areas: Vec<_> = (0..height as usize)
            .map(|r| wgs84_pixel_area(&gt, 0, r).unwrap())
            .collect();
        let areas = PixelAreaWindow::new(
            &gt,
            &CrsTransformer::Wgs84Identity,
            0..height as u32,
            0..width as u32,
        );
        let mut scratch = ClipScratch::default();
        for mut poly in polygons.clone() {
            for _ in 0..2 {
                let mut actual = std::collections::BTreeMap::new();
                visit_ground_area_spans_into(
                    &poly,
                    (0, height),
                    width,
                    &gt,
                    &row_areas,
                    &mut scratch,
                    |r, c0, c1, frac, m2| {
                        for c in c0..c1 {
                            assert!(actual.insert((c, r), (frac, m2)).is_none());
                        }
                        true
                    },
                );

                // Split row window check (0..5 and 5..10 must match 0..10)
                let mut split_actual = std::collections::BTreeMap::new();
                for band in [0..5, 5..height] {
                    visit_ground_area_spans_into(
                        &poly,
                        (band.start, band.end),
                        width,
                        &gt,
                        &row_areas[band.start as usize..band.end as usize],
                        &mut scratch,
                        |r, c0, c1, frac, m2| {
                            for c in c0..c1 {
                                assert!(split_actual.insert((c, r), (frac, m2)).is_none());
                            }
                            true
                        },
                    );
                }
                assert_eq!(actual, split_actual);

                // The moments any other raster uses, and the areas they give here.
                let mut moments = std::collections::BTreeMap::new();
                visit_moment_spans_into(&poly, (0, height), width, &mut scratch, |r, c0, c1, m| {
                    for c in c0..c1 {
                        assert!(moments.insert((c, r), m).is_none());
                    }
                    true
                });
                reference_pixel_shapes(&poly, (0, height), width, |c, r, cell| {
                    let got = moments.get(&(c, r)).copied().unwrap_or_default();
                    let want = reference_moments(cell, (c as f64 + 0.5, r as f64 + 0.5));
                    for (got, want) in [(got.0, want.0), (got.1, want.1), (got.2, want.2)] {
                        assert!((got - want).abs() < 1e-12, "({c},{r}): {got} vs {want}");
                    }
                });
                for (&(c, r), &m) in &moments {
                    let want = actual.get(&(c, r)).map_or(0.0, |a| a.1);
                    let got = areas.part(c, r, m);
                    assert!(
                        (got - want).abs() < 1e-5 * row_areas[r as usize],
                        "({c},{r}): {got} vs {want}"
                    );
                }

                let mut expected = std::collections::BTreeMap::new();
                reference_pixel_shapes(&poly, (0, height), width, |c, r, cell| {
                    let (frac, m2) = clipped_pixel_area(&gt, cell);
                    if frac > 1e-12 && m2 > row_areas[r as usize] * 1e-12 {
                        expected.insert((c, r), (frac, m2));
                    }
                });
                for (&(c, r), &(want_f, want_m2)) in &expected {
                    let (got_f, got_m2) = actual.get(&(c, r)).copied().unwrap_or((0.0, 0.0));
                    assert!((got_f - want_f).abs() < 1e-12, "({c},{r}) frac");
                    assert!(
                        (got_m2 - want_m2).abs() <= want_m2.max(row_areas[r as usize]) * 1e-12,
                        "({c},{r}) m2: {got_m2} vs {want_m2}"
                    );
                }
                for (&(c, r), &(got_f, got_m2)) in &actual {
                    if let Some(&(want_f, want_m2)) = expected.get(&(c, r)) {
                        assert!((got_f - want_f).abs() < 1e-12);
                        assert!(
                            (got_m2 - want_m2).abs() <= want_m2.max(row_areas[r as usize]) * 1e-12
                        );
                    } else {
                        assert!(got_f <= 1e-12, "extra pixel ({c},{r}): {got_f}");
                        assert!(got_m2 <= row_areas[r as usize] * 1e-12);
                    }
                }
                poly.reverse();
            }
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn random_ngons_match_sutherland_hodgman(
        cx in -2.0f64..20.0,
        cy in -2.0f64..20.0,
        rad in 0.2f64..10.0,
        turn in 0.0f64..std::f64::consts::TAU,
        sides in 4usize..=9,
        clockwise in any::<bool>(),
        squash in 0.3f64..1.8,
    ) {
        let mut poly: Vec<(f64, f64)> = (0..sides)
            .map(|k| {
                let a = turn + std::f64::consts::TAU * (k as f64) / (sides as f64);
                (cx + rad * a.cos(), cy + rad * squash * a.sin())
            })
            .collect();
        if clockwise {
            poly.reverse();
        }
        assert_matches_reference(&poly, (0, 18), 18, 1e-12);
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct TestRun(u64, u64, f64);

impl PixelRun for TestRun {
    fn start(&self) -> u64 {
        self.0
    }
    fn end(&self) -> u64 {
        self.1
    }
    fn with_range(self, start: u64, end: u64) -> Self {
        TestRun(start, end, self.2)
    }
    fn add_payload(self, other: Self) -> Self {
        TestRun(self.0, self.1, self.2 + other.2)
    }
}

#[test]
fn merging_runs_sums_only_shared_pixels_and_keeps_spans() {
    // Disjoint runs are only sorted.
    let mut runs = vec![TestRun(20, 30, 1.0), TestRun(0, 10, 0.5)];
    merge_overlapping_runs(&mut runs, 0);
    assert_eq!(runs, [TestRun(0, 10, 0.5), TestRun(20, 30, 1.0)]);

    // Two seam pieces share pixels 8..12; a prefix before `from` is untouched.
    let mut runs = vec![
        TestRun(100, 101, 0.1),
        TestRun(10, 20, 0.25),
        TestRun(0, 12, 0.5),
        TestRun(8, 9, 0.125),
    ];
    merge_overlapping_runs(&mut runs, 1);
    assert_eq!(
        runs,
        [
            TestRun(100, 101, 0.1),
            TestRun(0, 8, 0.5),
            TestRun(8, 9, 0.625),
            TestRun(9, 10, 0.5),
            TestRun(10, 12, 0.75),
            TestRun(12, 20, 0.25),
        ]
    );
    // Pixel totals are preserved.
    let total: f64 = runs[1..].iter().map(|r| (r.1 - r.0) as f64 * r.2).sum();
    assert!((total - (10.0 * 0.25 + 12.0 * 0.5 + 0.125)).abs() < 1e-12);
}

#[test]
fn small_polygon_scanline_matches_general_dda_bit_for_bit() {
    let mut rng = 0x517c_c1b7_2722_0a95_u64;
    let mut next_f64 = || {
        rng = rng
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((rng >> 11) as f64) / ((1u64 << 53) as f64)
    };
    let mut shapes: Vec<Vec<(f64, f64)>> = vec![
        // Wide nearly-horizontal sliver spanning > 20 columns on a single row (triggers row event spill).
        vec![(-2.5, 1.1), (25.4, 1.9), (25.1, 2.8), (-1.7, 2.2)],
        // Left-clipped hexagon.
        vec![
            (-3.2, 2.1),
            (4.7, 0.9),
            (6.4, 4.8),
            (4.9, 8.6),
            (-2.1, 8.9),
            (-4.3, 5.0),
        ],
        // Concave star/arrow.
        vec![
            (1.2, 0.5),
            (9.8, 3.1),
            (4.1, 4.5),
            (8.7, 8.2),
            (0.4, 6.4),
            (2.8, 4.0),
        ],
        // Sub-pixel triangle.
        vec![(3.15, 2.25), (3.85, 2.4), (3.4, 2.9)],
    ];
    for case in 0..120 {
        let n = 3 + (case % 8); // 3..=10 vertices
        let cx = -3.0 + next_f64() * 24.0;
        let cy = -2.0 + next_f64() * 18.0;
        let mut angles: Vec<f64> = (0..n).map(|_| next_f64() * std::f64::consts::TAU).collect();
        angles.sort_by(|a, b| a.total_cmp(b));
        let poly: Vec<(f64, f64)> = angles
            .into_iter()
            .map(|a| {
                let rad = 0.2 + next_f64() * 9.0;
                (cx + rad * a.cos(), cy + rad * a.sin())
            })
            .collect();
        shapes.push(poly);
    }

    let mut scratch_small = ClipScratch::default();
    let mut scratch_general = ClipScratch::default();
    for shape in &shapes {
        for &(rows, width) in &[((0, 20), 20), ((2, 9), 15), ((0, 12), 8)] {
            let Some(prep) = prepare_clip(shape, rows, width) else {
                continue;
            };
            let mut got_small = Vec::new();
            let mut got_general = Vec::new();
            assert!(visit_overlap_spans_small(
                shape,
                &prep,
                &mut scratch_small,
                &mut |r, c0, c1, a| {
                    got_small.push((r, c0, c1, a));
                    true
                },
            ));
            assert!(visit_overlap_spans_chunk(
                shape,
                &prep,
                &mut scratch_general,
                &mut |r, c0, c1, a| {
                    got_general.push((r, c0, c1, a));
                    true
                },
            ));
            assert_eq!(
                got_small.len(),
                got_general.len(),
                "span count mismatch for shape {shape:?}"
            );
            for (s, g) in got_small.iter().zip(&got_general) {
                assert_eq!(
                    (s.0, s.1, s.2),
                    (g.0, g.1, g.2),
                    "span mismatch for {shape:?}"
                );
                assert!(
                    (s.3 - g.3).abs() <= 1e-14,
                    "area mismatch for {shape:?}: {} vs {}",
                    s.3,
                    g.3
                );
            }
        }
    }
}
