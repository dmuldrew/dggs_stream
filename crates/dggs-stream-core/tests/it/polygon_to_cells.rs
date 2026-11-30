use dggs_stream_core::grid::GridKind;
use dggs_stream_core::scalar_ops::{
    grid_polygon_to_cells_wkb_into, h3_polygon_to_cells_wkb, H3_POLYGON_TO_CELLS_MAX_CELLS,
    POLYGON_TO_CELLS_MAX_CELLS,
};
use geo_types::{Coord, LineString, MultiPolygon, Polygon};
use h3o::geom::{ContainmentMode, TilerBuilder};
use h3o::Resolution;

enum TestGeometry {
    Polygon(Polygon<f64>),
    MultiPolygon(MultiPolygon<f64>),
}

impl TestGeometry {
    fn wkb(&self) -> Vec<u8> {
        match self {
            Self::Polygon(polygon) => polygon_wkb(polygon),
            Self::MultiPolygon(multipolygon) => {
                let mut wkb = vec![1];
                wkb.extend(6u32.to_le_bytes());
                wkb.extend((multipolygon.0.len() as u32).to_le_bytes());
                for polygon in &multipolygon.0 {
                    wkb.extend(polygon_wkb(polygon));
                }
                wkb
            }
        }
    }

    fn reference_cells(&self, resolution: Resolution, containment: ContainmentMode) -> Vec<u64> {
        let mut tiler = TilerBuilder::new(resolution)
            .containment_mode(containment)
            .build();
        match self {
            Self::Polygon(polygon) => tiler.add(polygon.clone()).unwrap(),
            Self::MultiPolygon(multipolygon) => tiler.add_batch(multipolygon.clone()).unwrap(),
        }
        let cells = tiler.into_coverage().map(u64::from).collect();
        sorted_unique(cells)
    }
}

fn sorted_unique(mut cells: Vec<u64>) -> Vec<u64> {
    cells.sort_unstable();
    cells.dedup();
    cells
}

fn line_string(points: &[(f64, f64)]) -> LineString<f64> {
    LineString::new(points.iter().map(|&(x, y)| Coord { x, y }).collect())
}

fn rectangle(min_x: f64, min_y: f64, max_x: f64, max_y: f64) -> Polygon<f64> {
    Polygon::new(
        line_string(&[
            (min_x, min_y),
            (max_x, min_y),
            (max_x, max_y),
            (min_x, max_y),
            (min_x, min_y),
        ]),
        Vec::new(),
    )
}

#[test]
fn polygon_fill_budget_alias_matches_grid_neutral_constant() {
    assert_eq!(H3_POLYGON_TO_CELLS_MAX_CELLS, POLYGON_TO_CELLS_MAX_CELLS);
    assert_eq!(POLYGON_TO_CELLS_MAX_CELLS, 10_000_000);
}

fn polygon_wkb(polygon: &Polygon<f64>) -> Vec<u8> {
    let mut wkb = vec![1];
    wkb.extend(3u32.to_le_bytes());
    wkb.extend((1_u32 + polygon.interiors().len() as u32).to_le_bytes());
    for ring in std::iter::once(polygon.exterior()).chain(polygon.interiors()) {
        wkb.extend((ring.0.len() as u32).to_le_bytes());
        for point in &ring.0 {
            wkb.extend(point.x.to_le_bytes());
            wkb.extend(point.y.to_le_bytes());
        }
    }
    wkb
}

fn full_fill(grid: GridKind, level: i64, parts: Vec<Polygon<f64>>) -> Vec<u64> {
    let wkb = TestGeometry::MultiPolygon(MultiPolygon::new(parts)).wkb();
    let mut out = Vec::new();
    grid_polygon_to_cells_wkb_into(
        grid,
        &wkb,
        level,
        ContainmentMode::ContainsBoundary,
        &mut out,
    )
    .unwrap();
    out
}

#[test]
fn rejoined_a5_polygon_keeps_vertices_off_the_antimeridian() {
    let west = rectangle(150.0, 10.0, 180.0, 55.0);
    let east = Polygon::new(
        line_string(&[
            (-180.0, 10.0),
            (-110.0, 10.0),
            (-110.0, 55.0),
            (-145.0, 55.0),
            (-180.0, 55.0),
        ]),
        vec![],
    );
    let unsplit = Polygon::new(
        line_string(&[
            (150.0, 10.0),
            (250.0, 10.0),
            (250.0, 55.0),
            (215.0, 55.0),
            (150.0, 55.0),
        ]),
        vec![],
    );
    let expected = full_fill(GridKind::A5, 3, vec![unsplit]);
    let simplified = full_fill(GridKind::A5, 3, vec![rectangle(150.0, 10.0, 250.0, 55.0)]);
    assert_ne!(
        expected, simplified,
        "the off-seam vertex changes the great-circle boundary"
    );
    let mut split = vec![west, east];
    assert_eq!(full_fill(GridKind::A5, 3, split.clone()), expected);

    // The southern component touches the first only at (180, 10). It
    // must not simplify the northern component's densified boundary.
    let south = vec![
        Polygon::new(
            line_string(&[(130.0, -35.0), (180.0, -35.0), (180.0, 10.0)]),
            vec![],
        ),
        Polygon::new(
            line_string(&[(-180.0, -35.0), (-130.0, -35.0), (-180.0, 10.0)]),
            vec![],
        ),
    ];
    let mut expected = expected;
    expected.extend(full_fill(GridKind::A5, 3, south.clone()));
    split.extend(south);
    assert_eq!(full_fill(GridKind::A5, 3, split), sorted_unique(expected));
}

#[test]
fn overlapping_parts_use_the_union_for_full_containment() {
    let split = vec![
        rectangle(130.0, -49.0, 180.0, 7.0),
        rectangle(130.0, -7.0, 180.0, 49.0),
        rectangle(-180.0, -49.0, -130.0, 49.0),
    ];
    let unsplit = rectangle(130.0, -49.0, 230.0, 49.0);
    for grid in [GridKind::S2, GridKind::Healpix, GridKind::A5] {
        let expected = full_fill(grid, 2, vec![unsplit.clone()]);
        assert!(!expected.is_empty());
        assert_eq!(full_fill(grid, 2, split.clone()), expected, "{grid:?}");
    }
}

#[test]
fn covered_vertices_near_the_outline_do_not_exclude_a_cell() {
    let grid = GridKind::S2;
    let cell = grid.cell_at(10.0, 154.0, 2).unwrap();
    let mut vertices = [(0.0, 0.0); 10];
    let len = grid.boundary_lng_lat(cell, &mut vertices);
    let &(lon, lat) = vertices[..len]
        .iter()
        .max_by(|a, b| a.1.total_cmp(&b.1))
        .unwrap();
    let north = lat + 1e-6;
    let mut split = vec![
        rectangle(125.0, -50.0, 180.0, north),
        rectangle(-180.0, -50.0, -130.0, north),
    ];
    assert!(full_fill(grid, 2, split.clone()).contains(&cell));
    // The triangle is already covered. Its northern tip is close enough to
    // the outline that putting it there would exclude the cell's vertex.
    split.push(Polygon::new(
        line_string(&[(lon, lat - 1e-6), (180.0, lat - 10.0), (180.0, lat - 5.0)]),
        vec![],
    ));
    assert!(full_fill(grid, 2, split).contains(&cell));
}

#[test]
fn signed_zero_at_the_equator_keeps_shared_edges_joined() {
    let split = vec![
        rectangle(130.0, -49.0, 180.0, -0.0),
        rectangle(130.0, 0.0, 180.0, 49.0),
        rectangle(-180.0, 0.0, -130.0, 49.0),
    ];
    let unsplit = Polygon::new(
        line_string(&[
            (130.0, -49.0),
            (180.0, -49.0),
            (180.0, 0.0),
            (230.0, 0.0),
            (230.0, 49.0),
            (130.0, 49.0),
        ]),
        vec![],
    );
    let grid = GridKind::Healpix;
    let cell = grid.cell_at(0.0, 150.0, 3).unwrap();
    let expected = full_fill(grid, 3, vec![unsplit]);
    assert!(expected.contains(&cell));
    assert_eq!(full_fill(grid, 3, split), expected);
}

#[test]
fn seam_groups_can_overlap_away_from_the_cut() {
    let west_south = Polygon::new(
        line_string(&[
            (130.0, -45.0),
            (180.0, -45.0),
            (180.0, -3.0),
            (165.0, -3.0),
            (165.0, 1.0),
            (130.0, 1.0),
        ]),
        vec![],
    );
    let west_north = Polygon::new(
        line_string(&[
            (130.0, -1.0),
            (165.0, -1.0),
            (165.0, 3.0),
            (180.0, 3.0),
            (180.0, 45.0),
            (130.0, 45.0),
        ]),
        vec![],
    );
    let split = vec![
        west_south,
        west_north,
        rectangle(-180.0, -45.0, -150.0, -3.0),
        rectangle(-180.0, 3.0, -150.0, 45.0),
    ];
    let unsplit = Polygon::new(
        line_string(&[
            (130.0, -45.0),
            (210.0, -45.0),
            (210.0, -3.0),
            (165.0, -3.0),
            (165.0, 3.0),
            (210.0, 3.0),
            (210.0, 45.0),
            (130.0, 45.0),
        ]),
        vec![],
    );
    for grid in [GridKind::S2, GridKind::Healpix, GridKind::A5] {
        let expected = full_fill(grid, 3, vec![unsplit.clone()]);
        assert!(!expected.is_empty());
        assert_eq!(full_fill(grid, 3, split.clone()), expected, "{grid:?}");
    }
}

#[test]
fn narrow_antimeridian_parts_fit_the_nested_fill_budget() {
    let west = rectangle(130.0, -0.00005, 180.0, 0.00005);
    let east = rectangle(-180.0, -0.00005, -179.9999, 50.0);
    for grid in [GridKind::S2, GridKind::Healpix] {
        assert!(full_fill(grid, 13, vec![west.clone(), east.clone()]).is_empty());
    }
}

#[test]
fn split_antimeridian_full_containment_matches_unsplit() {
    let unsplit = rectangle(130.0, -50.0, 230.0, 50.0);
    let mut east = rectangle(-180.0, -50.0, -130.0, 50.0);
    east.exterior_mut(|ring| ring.0.reverse());
    let west = rectangle(130.0, -50.0, 180.0, 50.0);
    let split = vec![east, west.clone()];
    let gap = vec![west, rectangle(-179.0, -50.0, -130.0, 50.0)];
    for (grid, levels) in [
        (GridKind::S2, 0..=5),
        (GridKind::Healpix, 0..=5),
        (GridKind::A5, 1..=3),
    ] {
        let mut saw_gap = false;
        for level in levels {
            let expected = full_fill(grid, level, vec![unsplit.clone()]);
            assert_eq!(
                full_fill(grid, level, split.clone()),
                expected,
                "{grid:?} resolution {level}"
            );
            let with_gap = full_fill(grid, level, gap.clone());
            saw_gap |= expected
                .iter()
                .any(|cell| with_gap.binary_search(cell).is_err());
        }
        assert!(saw_gap, "{grid:?}: the gap must exclude cells");
    }
}

#[test]
fn disjoint_antimeridian_edges_leave_a5_parts_intact() {
    let east = Polygon::new(
        line_string(&[
            (-180.0, 10.0),
            (-110.0, 10.0),
            (-110.0, 55.0),
            (-145.0, 55.0),
            (-180.0, 55.0),
        ]),
        vec![],
    );
    let west = rectangle(140.0, -55.0, 180.0, -20.0);
    let grid = GridKind::A5;
    let mut expected = full_fill(grid, 3, vec![east.clone()]);
    expected.extend(full_fill(grid, 3, vec![west.clone()]));
    assert_eq!(
        full_fill(grid, 3, vec![east, west]),
        sorted_unique(expected)
    );
}

#[test]
fn rejoining_the_antimeridian_preserves_a_tiny_interior_hole() {
    let mut west = rectangle(130.0, -50.0, 180.0, 50.0);
    let east = rectangle(-180.0, -50.0, -130.0, 50.0);
    let hole = rectangle(160.0, 1.0, 160.0 + 1e-9, 1.0 + 1e-9);
    assert_eq!(
        full_fill(GridKind::S2, 0, vec![west.clone(), east.clone()]).len(),
        1
    );
    west.interiors_push(hole.exterior().clone());
    assert!(full_fill(GridKind::S2, 0, vec![west, east]).is_empty());
}

#[test]
fn inland_overlay_preserves_an_untouched_tiny_hole() {
    let mut west = rectangle(130.0, -50.0, 180.0, 50.0);
    let east = rectangle(-180.0, -50.0, -130.0, 50.0);
    // The triangle meets the eastern part only at (180, -50) but shares the
    // western part's southern edge, so the group goes through the overlay.
    let triangle = Polygon::new(
        line_string(&[(130.0, -50.0), (180.0, -51.0), (180.0, -50.0)]),
        vec![],
    );
    let parts = vec![west.clone(), east.clone(), triangle.clone()];
    assert_eq!(full_fill(GridKind::S2, 0, parts).len(), 1);
    west.interiors_push(
        rectangle(160.0, 1.0, 160.0 + 1e-9, 1.0 + 1e-9)
            .exterior()
            .clone(),
    );
    assert!(full_fill(GridKind::S2, 0, vec![west, east, triangle]).is_empty());
}

#[test]
fn inland_overlay_keeps_a5_vertices_off_the_antimeridian() {
    let west = rectangle(150.0, 10.0, 180.0, 55.0);
    let east = Polygon::new(
        line_string(&[
            (-180.0, 10.0),
            (-110.0, 10.0),
            (-110.0, 55.0),
            (-145.0, 55.0),
            (-180.0, 55.0),
        ]),
        vec![],
    );
    // Shares the western part's southern edge and meets the eastern part
    // only at (180, 10).
    let attachment = rectangle(150.0, 0.0, 180.0, 10.0);
    let unsplit = |top: &[(f64, f64)]| {
        let mut points = vec![(150.0, 0.0), (180.0, 0.0), (180.0, 10.0), (250.0, 10.0)];
        points.extend_from_slice(top);
        Polygon::new(line_string(&points), vec![])
    };
    let expected = full_fill(
        GridKind::A5,
        3,
        vec![unsplit(&[(250.0, 55.0), (215.0, 55.0), (150.0, 55.0)])],
    );
    let simplified = full_fill(
        GridKind::A5,
        3,
        vec![unsplit(&[(250.0, 55.0), (150.0, 55.0)])],
    );
    assert_ne!(
        expected, simplified,
        "the off-seam vertex changes the great-circle boundary"
    );
    assert_eq!(
        full_fill(GridKind::A5, 3, vec![west, east, attachment]),
        expected
    );
}

#[test]
fn many_disjoint_strips_join_through_one_opposite_part() {
    // Slanted strips whose boxes all overlap but whose boundaries never meet.
    let count = 2000;
    let step = 50.0 / f64::from(count);
    let mut parts: Vec<_> = (0..count)
        .map(|i| {
            let y = f64::from(i) * step;
            Polygon::new(
                line_string(&[
                    (130.0, -60.0 + y),
                    (180.0, -10.0 + y),
                    (180.0, -10.0 + y + step / 2.0),
                    (130.0, -60.0 + y + step / 2.0),
                ]),
                vec![],
            )
        })
        .collect();
    parts.push(rectangle(-180.0, -10.0, -170.0, 41.0));
    for grid in [GridKind::S2, GridKind::Healpix] {
        assert!(full_fill(grid, 0, parts.clone()).is_empty(), "{grid:?}");
    }
}

#[test]
fn antimeridian_notches_rejoin_into_a_hole() {
    let shell = rectangle(130.0, -50.0, 230.0, 50.0);
    let hole = rectangle(175.0, -5.0, 185.0, 5.0);
    let mut unsplit = shell.clone();
    unsplit.interiors_push(hole.exterior().clone());
    let split = vec![
        Polygon::new(
            line_string(&[
                (130.0, -50.0),
                (180.0, -50.0),
                (180.0, -5.0),
                (175.0, -5.0),
                (175.0, 5.0),
                (180.0, 5.0),
                (180.0, 50.0),
                (130.0, 50.0),
            ]),
            vec![],
        ),
        Polygon::new(
            line_string(&[
                (-180.0, -50.0),
                (-130.0, -50.0),
                (-130.0, 50.0),
                (-180.0, 50.0),
                (-180.0, 5.0),
                (-175.0, 5.0),
                (-175.0, -5.0),
                (-180.0, -5.0),
            ]),
            vec![],
        ),
    ];
    for (grid, level) in [(GridKind::S2, 4), (GridKind::Healpix, 4), (GridKind::A5, 2)] {
        let expected = full_fill(grid, level, vec![unsplit.clone()]);
        let no_hole = full_fill(grid, level, vec![shell.clone()]);
        assert!(
            no_hole
                .iter()
                .any(|cell| expected.binary_search(cell).is_err()),
            "{grid:?}: the hole must exclude cells"
        );
        assert_eq!(full_fill(grid, level, split.clone()), expected, "{grid:?}");
    }
}

#[test]
fn polygon_to_cells_matches_h3o_for_containment_modes_and_overlaps() {
    let exterior_with_hole = Polygon::new(
        line_string(&[
            (-122.49, 37.71),
            (-122.35, 37.71),
            (-122.35, 37.83),
            (-122.49, 37.83),
            (-122.49, 37.71),
        ]),
        vec![line_string(&[
            (-122.45, 37.75),
            (-122.40, 37.75),
            (-122.40, 37.79),
            (-122.45, 37.79),
            (-122.45, 37.75),
        ])],
    );
    let geometries = [
        (
            "simple polygon",
            TestGeometry::Polygon(rectangle(-122.47, 37.73, -122.37, 37.81)),
        ),
        (
            "polygon with a hole",
            TestGeometry::Polygon(exterior_with_hole),
        ),
        (
            "overlapping multipolygon",
            TestGeometry::MultiPolygon(MultiPolygon::new(vec![
                rectangle(-122.48, 37.73, -122.40, 37.81),
                rectangle(-122.43, 37.73, -122.35, 37.81),
            ])),
        ),
    ];
    let modes = [
        ContainmentMode::ContainsCentroid,
        ContainmentMode::ContainsBoundary,
        ContainmentMode::IntersectsBoundary,
        ContainmentMode::Covers,
    ];

    for (name, geometry) in &geometries {
        let wkb = geometry.wkb();
        for resolution in [6_u8, 7] {
            for mode in modes {
                let expected =
                    geometry.reference_cells(Resolution::try_from(resolution).unwrap(), mode);
                let actual = h3_polygon_to_cells_wkb(&wkb, i64::from(resolution), mode).unwrap();
                assert_eq!(
                    actual, expected,
                    "{name}, resolution {resolution}, containment {mode:?}"
                );
                assert!(
                    actual.windows(2).all(|pair| pair[0] < pair[1]),
                    "{name}, resolution {resolution}, containment {mode:?}: \
                     output must be sorted and deduplicated"
                );
            }
        }
    }
}

#[test]
fn s2_polar_faces_cover_every_longitude_at_level_zero() {
    use dggs_stream_core::scalar_ops::grid_polygon_to_cells_wkb_into;
    use dggs_stream_core::GridKind;

    // A polar face's boundary circles the pole; its ring must close the full turn, or a
    // wedge next to the closing meridian is missed.
    for lat in [84.0, -84.2] {
        let face = GridKind::S2.cell_at(lat, 0.0, 0).unwrap();
        let mut lon = -180.0;
        while lon < 180.0 {
            let wkb = polygon_wkb(&rectangle(lon, lat, lon + 0.2, lat + 0.2));
            for mode in [ContainmentMode::Covers, ContainmentMode::IntersectsBoundary] {
                let mut out = Vec::new();
                grid_polygon_to_cells_wkb_into(GridKind::S2, &wkb, 0, mode, &mut out).unwrap();
                assert_eq!(out, vec![face], "lon {lon} lat {lat} {mode:?}");
            }
            lon += 0.25;
        }
    }
}

#[test]
fn a5_compacted_polygon_expands_to_requested_resolution() {
    use dggs_stream_core::grid::GridKind;
    use dggs_stream_core::scalar_ops::a5_polygon_to_cells_wkb;

    let grid = GridKind::A5;
    let cell = grid.cell_at(37.8, -122.4, 5).unwrap();
    let mut vertices = [(0.0, 0.0); 10];
    let count = grid.boundary_lng_lat(cell, &mut vertices);
    let mut ring: Vec<_> = vertices[..count]
        .iter()
        .map(|&(x, y)| Coord { x, y })
        .collect();
    ring.push(ring[0]);
    let wkb = polygon_wkb(&Polygon::new(LineString::new(ring), vec![]));
    let cells = a5_polygon_to_cells_wkb(&wkb, 7, ContainmentMode::ContainsCentroid).unwrap();
    assert!(!cells.is_empty());
    assert!(cells.iter().all(|&id| grid.resolution(id) == Some(7)));
    assert!(cells.windows(2).all(|pair| pair[0] < pair[1]));
    assert!(cells.contains(&grid.cell_at(37.8, -122.4, 7).unwrap()));
}
