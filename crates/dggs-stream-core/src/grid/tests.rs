use super::*;

#[test]
fn a5_near_pole_flags_only_the_guard_band() {
    // Exactly at the poles: always inside the guard band.
    assert!(a5_near_pole(90.0));
    assert!(a5_near_pole(-90.0));
    // Just inside the 1e-3 degree guard band (89.999 is exactly the threshold).
    assert!(a5_near_pole(89.9991));
    assert!(a5_near_pole(-89.9991));
    // Just outside the guard band.
    assert!(!a5_near_pole(89.9989));
    assert!(!a5_near_pole(-89.9989));
    // Equator and mid-latitudes are never flagged.
    assert!(!a5_near_pole(0.0));
    assert!(!a5_near_pole(45.0));
    assert!(!a5_near_pole(-45.0));
}

/// `GridKind::H3::interior_pole` must identify exactly one cell as holding the north pole
/// (`Some(true)`) and exactly one as holding the south pole (`Some(false)`) at every resolution,
/// and must report `None` for every other cell. The row-group writer relies on this to decide
/// whether to emit a full-globe bounding box; a misidentified or missed pole cell would corrupt
/// the bounds of an entire row group.
#[test]
fn h3_interior_pole_distinguishes_pole_cells_from_neighbors_at_every_resolution() {
    use h3o::{LatLng, Resolution};

    for res in 0u8..=15 {
        let r = Resolution::try_from(res).unwrap();
        // Index the pole directly to get the canonical cell IDs (guaranteed valid).
        let north = u64::from(LatLng::new(90.0, 0.0).unwrap().to_cell(r));
        let south = u64::from(LatLng::new(-90.0, 0.0).unwrap().to_cell(r));

        // The two poles must be distinct cells (except they are, always distinct).
        assert_ne!(north, south, "res {res}: north and south pole cells differ");

        // Each is recognized as its respective pole.
        assert_eq!(
            GridKind::H3.interior_pole(north),
            Some(true),
            "res {res}: north pole"
        );
        assert_eq!(
            GridKind::H3.interior_pole(south),
            Some(false),
            "res {res}: south pole"
        );

        for pole in [north, south] {
            let center = CellIndex::try_from(pole).unwrap();
            for neighbor in center.grid_disk::<Vec<_>>(1) {
                if neighbor != center {
                    assert_eq!(
                        GridKind::H3.interior_pole(neighbor.into()),
                        None,
                        "res {res}: neighbor {neighbor}"
                    );
                }
            }
        }

        // Also sample cells away from the poles.
        for (lat, lon) in [
            (0.0, 0.0),
            (45.0, 120.0),
            (-45.0, -120.0),
            (10.0, -160.0),
            (-30.0, 179.0),
            (30.0, -179.0),
        ] {
            let cell = GridKind::H3
                .cell_at(lat, lon, res)
                .expect("valid H3 sample");
            assert_eq!(
                GridKind::H3.interior_pole(cell),
                None,
                "res {res}: cell {cell:x} at ({lat}, {lon}) is not a pole cell"
            );
        }
    }
}

#[test]
fn test_grid_kind_basics() {
    assert_eq!(GridKind::parse("h3"), Some(GridKind::H3));
    assert_eq!(GridKind::parse("A5"), Some(GridKind::A5));
    assert_eq!(GridKind::parse("s9"), None);
    assert_eq!(GridKind::H3.max_resolution(), 15);
    assert_eq!(GridKind::A5.max_resolution(), 30);
    assert_eq!(GridKind::H3.index_column_name(), "h3_index");
    assert_eq!(GridKind::A5.index_column_name(), "a5_index");
}

#[test]
fn test_a5_validity_and_hierarchy() {
    let cell = GridKind::A5.cell_at(37.7749, -122.4194, 10).unwrap();
    assert!(GridKind::A5.is_valid(cell));
    assert!(!GridKind::A5.is_valid(0));
    assert_eq!(GridKind::A5.resolution(cell), Some(10));

    let (parent_res, parent) = GridKind::A5.immediate_parent(cell).unwrap();
    assert_eq!(parent_res, 9);
    assert!(GridKind::A5.is_valid(parent));
    assert_eq!(GridKind::A5.resolution(parent), Some(9));

    let mut children = Vec::new();
    GridKind::A5.children_into(parent, 10, &mut children);
    assert_eq!(children.len(), 4);
    assert!(children.contains(&cell));

    let (lat, lng) = GridKind::A5.center_lat_lng(cell).unwrap();
    assert!((lat - 37.7749).abs() < 0.1);
    assert!((lng - (-122.4194)).abs() < 0.1);

    let mut boundary = [(0.0, 0.0); 10];
    let n = GridKind::A5.boundary_lng_lat(cell, &mut boundary);
    assert_eq!(n, 5);
}

#[test]
fn a5_south_lat_bound_covers_curved_edges() {
    use crate::aggregator::horizon_streamer::compute_cell_south_lat_for;
    for res in 2u8..=5 {
        let mut lat = -88.0;
        while lat < 89.0 {
            let mut lon = -179.0;
            while lon < 180.0 {
                let cell = GridKind::A5.cell_at(lat, lon, res).unwrap();
                let dense = a5::cell_to_boundary(
                    cell,
                    Some(a5::CellToBoundaryOptions {
                        closed_ring: false,
                        segments: Some(32),
                    }),
                )
                .unwrap();
                let true_south = dense
                    .iter()
                    .map(|p| p.latitude())
                    .fold(f64::INFINITY, f64::min);
                let bound = compute_cell_south_lat_for(GridKind::A5, cell);
                assert!(bound <= true_south, "res {res} cell {cell:x}");
                lon += 9.7;
            }
            lat += 4.3;
        }
    }
}

#[test]
fn a5_pole_vertex_is_spread_along_neighbour_meridians() {
    let mut buf = [0u8; crate::encoding::WKB_BUF_LEN];
    for lat in [89.999, -89.999] {
        for res in [1u8, 2, 5] {
            let cell = GridKind::A5.cell_at(lat, 100.0, res).unwrap();
            let mut verts = [(0.0, 0.0); 10];
            let n = GridKind::A5.boundary_lng_lat(cell, &mut verts);
            let verts = &verts[..n];
            assert_eq!(verts.iter().filter(|v| v.1.abs() == 90.0).count(), 2);
            let (w, e) = verts
                .iter()
                .fold((f64::MAX, f64::MIN), |(w, e), v| (w.min(v.0), e.max(v.0)));
            assert!(w <= 100.0 && 100.0 <= e && e - w < 180.0, "{verts:?}");
            // One plain polygon, not an antimeridian split.
            let len = crate::encoding::a5_index_to_wkb(cell, &mut buf).unwrap();
            assert_eq!(buf[1..5], 3u32.to_le_bytes());
            assert_eq!(len, 9 + 4 + 16 * (n + 1));
        }
    }
}

const NESTED: [GridKind; 2] = [GridKind::S2, GridKind::Healpix];

#[test]
fn grid_parent_resolution_is_transitive() {
    for grid in [GridKind::H3, GridKind::A5, GridKind::S2, GridKind::Healpix] {
        for (lat, lon) in sample_points() {
            let cell = grid.cell_at(lat, lon, 8).unwrap();
            let intermediate = grid.parent(cell, 5).unwrap();
            assert_eq!(
                grid.parent(intermediate, 2),
                grid.parent(cell, 2),
                "{grid} parent hierarchy is not transitive at {lat}, {lon}"
            );
        }
    }
}

/// Sample points spread over the globe, poles and antimeridian included.
fn sample_points() -> Vec<(f64, f64)> {
    let mut points = vec![(90.0, 0.0), (-90.0, 0.0), (0.0, 180.0), (0.0, -180.0)];
    let mut lat = -89.5;
    while lat < 90.0 {
        let mut lon = -179.5;
        while lon < 180.0 {
            points.push((lat, lon));
            lon += 13.7;
        }
        lat += 6.1;
    }
    points
}

#[test]
fn nested_grids_parse_and_name_their_columns() {
    assert_eq!(GridKind::parse("S2"), Some(GridKind::S2));
    assert_eq!(GridKind::parse("healpix"), Some(GridKind::Healpix));
    assert_eq!(GridKind::S2.max_resolution(), 30);
    assert_eq!(GridKind::Healpix.max_resolution(), 29);
    assert_eq!(GridKind::S2.index_column_name(), "s2_index");
    assert_eq!(GridKind::Healpix.hex_column_name(), "healpix_hex");
    assert_eq!(
        GridKind::from_cell_column_name("HEALPIX_INDEX"),
        Some(GridKind::Healpix)
    );
    assert_eq!(GridKind::from_cell_column_name("mean"), None);
    assert_eq!(
        serde_json::to_string(&GridKind::Healpix).unwrap(),
        "\"healpix\""
    );
}

#[test]
fn healpix_ids_are_nuniq() {
    // 4 * nside^2 + pixel.
    assert_eq!(healpix_encode(0, 0), 4);
    assert_eq!(healpix_encode(0, 11), 15);
    assert_eq!(healpix_encode(1, 0), 16);
    assert_eq!(healpix_encode(29, 0), 4 << 58);
    for (depth, pixel) in [(0u8, 0u64), (0, 11), (3, 767), (29, 12 * (1 << 58) - 1)] {
        assert_eq!(
            healpix_decode(healpix_encode(depth, pixel)),
            Some((depth, pixel))
        );
    }
    for bad in [0, 3, 1 << 62, u64::MAX] {
        assert_eq!(healpix_decode(bad), None);
        assert!(!GridKind::Healpix.is_valid(bad));
    }
    // Matches the healpix crate's own IVOA uniq encoding.
    assert_eq!(
        healpix::checked::to_uniq_ivoa(7, 1234),
        healpix_encode(7, 1234)
    );
}

#[test]
fn s2_ids_match_the_reference_library() {
    let ll = s2::latlng::LatLng::from_degrees(37.7749, -122.4194);
    for level in [0u8, 1, 12, 30] {
        let expected = S2CellId::from(ll).parent(u64::from(level)).0;
        assert_eq!(
            GridKind::S2.cell_at(37.7749, -122.4194, level),
            Some(expected)
        );
    }
    assert!(!GridKind::S2.is_valid(0));
    assert!(!GridKind::S2.is_valid(u64::MAX));
    assert_eq!(GridKind::S2.cell_at(0.0, 0.0, 31), None);
}

#[test]
fn nested_grid_hierarchy_round_trips() {
    for grid in NESTED {
        for (lat, lon) in sample_points() {
            for res in [0u8, 1, 5, 12, grid.max_resolution()] {
                let cell = grid.cell_at(lat, lon, res).unwrap();
                assert!(grid.is_valid(cell), "{grid} {lat} {lon} {res}");
                assert_eq!(grid.resolution(cell), Some(res));
                if res == 0 {
                    assert_eq!(grid.immediate_parent(cell), None);
                    continue;
                }
                let (parent_res, parent) = grid.immediate_parent(cell).unwrap();
                assert_eq!(parent_res, res - 1);
                assert_eq!(grid.cell_at(lat, lon, res - 1), Some(parent));
                let mut children = Vec::new();
                grid.children_into(parent, res, &mut children);
                assert_eq!(
                    children.len(),
                    grid.expected_immediate_children(parent, parent_res)
                );
                assert!(children.contains(&cell));
                assert_eq!(grid.parent(cell, res + 1), None);
            }
        }
    }
}

#[test]
fn nested_grid_centres_index_back_to_their_cell() {
    for grid in NESTED {
        for (lat, lon) in sample_points() {
            for res in [0u8, 3, 9, 20] {
                let cell = grid.cell_at(lat, lon, res).unwrap();
                let (c_lat, c_lng) = grid.center_lat_lng(cell).unwrap();
                assert!((-180.0..=180.0).contains(&c_lng));
                assert_eq!(grid.cell_at(c_lat, c_lng, res), Some(cell), "{grid} {res}");
            }
        }
    }
}

#[test]
fn nested_grid_south_bound_and_radius_cover_the_cell() {
    use crate::aggregator::horizon_streamer::compute_cell_south_lat_for;
    use crate::pmtiles::max_cell_radius_deg;
    for grid in NESTED {
        for res in 0u8..=6 {
            let radius = max_cell_radius_deg(grid, res);
            for (lat, lon) in sample_points() {
                let cell = grid.cell_at(lat, lon, res).unwrap();
                let south = compute_cell_south_lat_for(grid, cell);
                assert!(south <= lat, "{grid} res {res}: {south} > {lat}");
                let (c_lat, _) = grid.center_lat_lng(cell).unwrap();
                assert!((lat - c_lat).abs() <= radius, "{grid} res {res}");
                let mut verts = [(0.0, 0.0); 10];
                let n = grid.boundary_lng_lat(cell, &mut verts);
                assert!((4..=5).contains(&n));
                for &(v_lng, v_lat) in &verts[..n] {
                    assert!((-180.0..=180.0).contains(&v_lng));
                    assert!(south <= v_lat && (v_lat - c_lat).abs() <= radius);
                }
            }
        }
    }
}

#[test]
fn nested_grid_pole_cells_are_plain_polygons() {
    let mut buf = [0u8; crate::encoding::WKB_BUF_LEN];
    for grid in NESTED {
        for lat in [89.9999, -89.9999] {
            for res in [1u8, 4, 9] {
                let cell = grid.cell_at(lat, 100.0, res).unwrap();
                let mut verts = [(0.0, 0.0); 10];
                let n = grid.boundary_lng_lat(cell, &mut verts);
                assert_eq!(n, 5, "{grid} res {res}");
                assert_eq!(verts[..n].iter().filter(|v| v.1.abs() == 90.0).count(), 2);
                let (w, e) = verts[..n]
                    .iter()
                    .fold((f64::MAX, f64::MIN), |(w, e), v| (w.min(v.0), e.max(v.0)));
                assert!(
                    w <= 100.0 && 100.0 <= e && e - w < 180.0,
                    "{grid} {verts:?}"
                );
                crate::encoding::cell_index_to_wkb(grid, cell, &mut buf).unwrap();
                assert_eq!(buf[1..5], 3u32.to_le_bytes());
            }
        }
    }
    // An S2 face holds the pole in its interior; HEALPix base cells meet at it.
    let north_face = GridKind::S2.cell_at(90.0, 0.0, 0).unwrap();
    assert_eq!(GridKind::S2.interior_pole(north_face), Some(true));
    assert!(GridKind::S2.is_south_pole_cell(GridKind::S2.cell_at(-90.0, 0.0, 0).unwrap()));
    let base = GridKind::Healpix.cell_at(90.0, 0.0, 0).unwrap();
    assert_eq!(GridKind::Healpix.interior_pole(base), None);
}

#[test]
fn nested_backends_index_every_resolution_like_cell_at() {
    let resolutions = [0u8, 4, 11, 29];
    let mut cells = [0u64; 4];
    for (lat, lon) in sample_points() {
        let p = S2Backend::make_point(lon, lat).unwrap();
        S2Backend::index_all(&mut (), p, &resolutions, &mut cells);
        for (cell, res) in cells.iter().zip(resolutions) {
            assert_eq!(GridKind::S2.resolution(*cell), Some(res));
            assert_eq!(GridKind::S2.parent(cells[3], res), Some(*cell));
        }
        let p = HealpixBackend::make_point(lon, lat).unwrap();
        HealpixBackend::index_all(&mut (), p, &resolutions, &mut cells);
        for (cell, res) in cells.iter().zip(resolutions) {
            let direct =
                healpix::get(res).hash([lon.rem_euclid(360.0).to_radians(), lat.to_radians()]);
            assert_eq!(
                *cell,
                healpix_encode(res, direct),
                "{lat} {lon} depth {res}"
            );
        }
    }
    assert!(S2Backend::make_point(f64::NAN, 0.0).is_none());
    assert!(HealpixBackend::make_point(0.0, 91.0).is_none());
}

#[test]
fn spec_names_and_ranges_agree_with_the_grid() {
    assert_eq!(GridSpec::all().len(), GridKind::ALL.len());
    for (grid, spec) in GridKind::ALL.into_iter().zip(GridSpec::all()) {
        assert_eq!(spec.kind, grid);
        assert_eq!(grid.spec(), spec);
        assert_eq!(GridKind::parse(spec.name), Some(grid));
        assert_eq!(GridKind::from_index(grid as u8), grid);
        assert_eq!(spec.index_column, format!("{}_index", spec.name));
        assert_eq!(spec.hex_column, format!("{}_hex", spec.name));
        assert_eq!(
            GridKind::from_cell_column_name(spec.index_column),
            Some(grid)
        );
        assert!(usize::from(spec.max_resolution) < MAX_GRID_RESOLUTIONS);
        assert!(spec.has_resolution(spec.max_resolution));
        assert!(!spec.has_resolution(spec.max_resolution + 1));
        // The range is exactly what indexing accepts.
        let finest = grid.cell_at(10.0, 20.0, spec.max_resolution).unwrap();
        assert!(grid.is_valid(finest));
        assert_eq!(grid.cell_at(10.0, 20.0, spec.max_resolution + 1), None);
        // Areas shrink with resolution and cover the globe at resolution 0.
        let covered = spec.area_m2(0) * f64::from(spec.base_cell_count);
        // H3's table is the average hexagon; its pentagons are smaller.
        let tolerance = if spec.equal_area { 1e-6 } else { 0.05 };
        assert!(
            (covered / EARTH_AREA_M2 - 1.0).abs() < tolerance,
            "{grid}: {covered}"
        );
        for res in 1..=spec.max_resolution {
            assert!(spec.area_m2(res) < spec.area_m2(res - 1), "{grid} {res}");
        }
    }
}

#[test]
fn spec_base_cells_and_aperture_match_the_hierarchy() {
    for grid in GridKind::ALL {
        let spec = grid.spec();
        let mut base = Vec::new();
        grid.base_cells_into(&mut base);
        assert_eq!(base.len(), usize::from(spec.base_cell_count), "{grid}");
        let mut unique = base.clone();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(unique.len(), base.len());
        for &cell in &base {
            assert_eq!(grid.resolution(cell), Some(0), "{grid}");
        }
        // Every point's resolution-0 cell is a base cell.
        for (lat, lon) in sample_points() {
            assert!(base.contains(&grid.cell_at(lat, lon, 0).unwrap()), "{grid}");
        }
        // An ordinary cell has `aperture` children.
        let parent = grid.cell_at(37.7749, -122.4194, 5).unwrap();
        let mut children = Vec::new();
        grid.children_into(parent, 6, &mut children);
        assert_eq!(children.len(), usize::from(spec.aperture), "{grid}");
        assert_eq!(grid.expected_immediate_children(parent, 5), children.len());
    }
}

#[test]
fn spec_sign_bit_flag_matches_the_ids() {
    for grid in GridKind::ALL {
        let spec = grid.spec();
        let mut seen_top_bit = false;
        for (lat, lon) in sample_points() {
            for res in [0, 3, spec.max_resolution - 1] {
                seen_top_bit |= grid.cell_at(lat, lon, res).unwrap() >> 63 == 1;
            }
        }
        assert_eq!(seen_top_bit, spec.ids_use_sign_bit, "{grid}");
        assert_eq!(spec.needs_unsigned_ids(), spec.ids_use_sign_bit);
        // Ids that use the sign bit are always written unsigned.
        assert!(spec.parquet_index_unsigned || !spec.ids_use_sign_bit);
    }
}

#[test]
fn spec_pole_model_matches_the_cells() {
    for grid in GridKind::ALL {
        let spec = grid.spec();
        for res in [0u8, 1, 4] {
            let north = grid.cell_at(90.0, 0.0, res).unwrap();
            let interior = grid.interior_pole(north) == Some(true);
            let expected = match spec.poles {
                PoleModel::InteriorAtEveryResolution => true,
                PoleModel::InteriorAtBaseOnly => res == 0,
                PoleModel::VertexOnly => false,
            };
            assert_eq!(interior, expected, "{grid} res {res}");
            let mut verts = [(0.0, 0.0); 10];
            let n = grid.boundary_lng_lat(north, &mut verts);
            let on_pole = verts[..n].iter().any(|v| v.1 >= 90.0 - 1e-9);
            assert_eq!(on_pole, !interior, "{grid} res {res}");
            assert!(!on_pole || spec.has_pole_vertices());
        }
    }
}

#[test]
fn spec_edge_model_bounds_the_true_southern_extent() {
    use crate::aggregator::horizon_streamer::compute_cell_south_lat_for;
    for grid in GridKind::ALL {
        let spec = grid.spec();
        assert_eq!(grid.has_geodesic_edges(), spec.edges == EdgeModel::Geodesic);
        assert!(!spec.edge_dips_south(10.0, 20.0) || spec.edges == EdgeModel::Curved);
        assert_eq!(
            spec.edge_dips_south(-10.0, 20.0),
            spec.edges != EdgeModel::IsoLatitudeDiamond
        );
        assert_eq!(
            spec.edge_bulges_north(10.0, -20.0),
            spec.edges != EdgeModel::IsoLatitudeDiamond
        );
        // Points inside a cell are never south of its bound, nor outside its box.
        for res in [1u8, 3, 6] {
            for (lat, lon) in sample_points() {
                let cell = grid.cell_at(lat, lon, res).unwrap();
                let south = compute_cell_south_lat_for(grid, cell);
                assert!(
                    south <= lat,
                    "{grid} {res} ({lat}, {lon}) cell {cell:x}: {south}"
                );
                let [w, s, e, n] = grid.wgs84_bbox(cell).unwrap();
                assert!(s <= lat && lat <= n, "{grid} {res}: {lat} not in {s}..{n}");
                let inside = if w <= e {
                    w <= lon && lon <= e
                } else {
                    lon >= w || lon <= e
                };
                assert!(inside, "{grid} {res}: lon {lon} not in {w}..{e}");
                let (c_lat, _) = grid.center_lat_lng(cell).unwrap();
                assert!((lat - c_lat).abs() <= spec.max_cell_radius_deg(res));
            }
        }
        assert_eq!(grid.wgs84_bbox(0), None);
    }
}

#[test]
fn spec_radius_and_zoom_models() {
    use crate::pmtiles::pyramid::{
        grid_res_for_zoom, grid_res_to_zoom, max_cell_radius_deg, zooms_for_grid_res,
    };
    for grid in GridKind::ALL {
        let spec = grid.spec();
        for res in 0..=spec.max_resolution {
            assert_eq!(
                max_cell_radius_deg(grid, res),
                spec.max_cell_radius_deg(res)
            );
            if res > 0 {
                assert!(spec.max_cell_radius_deg(res) < spec.max_cell_radius_deg(res - 1));
                assert!(grid_res_to_zoom(grid, res) >= grid_res_to_zoom(grid, res - 1));
            }
            let zooms = zooms_for_grid_res(grid, res, res);
            assert_eq!(
                zooms.first(),
                Some(&0),
                "the coarsest resolution fills from zoom 0"
            );
            assert!(zooms.contains(&grid_res_to_zoom(grid, res)), "{grid} {res}");
        }
        match spec.zoom {
            ZoomModel::OnePerLevel { max_zoom } => {
                assert_eq!(grid_res_to_zoom(grid, 7), 7);
                assert_eq!(grid_res_to_zoom(grid, spec.max_resolution), max_zoom);
                assert_eq!(grid_res_for_zoom(grid, 40), spec.max_resolution);
            }
            ZoomModel::Aperture7Table => {
                assert_eq!(spec.aperture, 7);
                assert!(grid_res_for_zoom(grid, 40) <= spec.max_resolution);
            }
        }
    }
    // The H3 table is the published one, entry for entry.
    assert_eq!(GridKind::H3.spec().max_cell_radius_deg(0), 13.5);
    assert_eq!(GridKind::H3.spec().max_cell_radius_deg(15), 0.00001);
    assert_eq!(
        crate::pmtiles::pyramid::max_h3_cell_radius_deg(200),
        0.00001
    );
}

#[test]
fn spec_capabilities_drive_the_pipeline() {
    use crate::scalar_ops::{grid_polygon_to_cells_wkb_into, ContainmentMode};
    // A small square around San Francisco fills on every grid.
    let ring = [
        (-122.45f64, 37.75f64),
        (-122.40, 37.75),
        (-122.40, 37.80),
        (-122.45, 37.80),
        (-122.45, 37.75),
    ];
    let mut wkb = vec![1u8];
    wkb.extend(3u32.to_le_bytes());
    wkb.extend(1u32.to_le_bytes());
    wkb.extend((ring.len() as u32).to_le_bytes());
    for (x, y) in ring {
        wkb.extend(x.to_le_bytes());
        wkb.extend(y.to_le_bytes());
    }
    for grid in GridKind::ALL {
        let spec = grid.spec();
        let res = if spec.aperture == 7 { 8 } else { 13 };
        let mut cells = Vec::new();
        grid_polygon_to_cells_wkb_into(
            grid,
            &wkb,
            res,
            ContainmentMode::ContainsCentroid,
            &mut cells,
        )
        .unwrap();
        assert!(!cells.is_empty(), "{grid} ({:?})", spec.polygon_fill);
        assert!(cells.contains(&grid.cell_at(37.775, -122.425, res as u8).unwrap()));
        // Equal-area grids report one area for every cell of a resolution.
        if spec.equal_area {
            let total = spec.area_m2(res as u8) * cells.len() as f64;
            let polygon_m2 = 0.05f64.to_radians()
                * (37.80f64.to_radians().sin() - 37.75f64.to_radians().sin())
                * 6_371_007.18f64.powi(2);
            assert!(
                (total / polygon_m2 - 1.0).abs() < 0.1,
                "{grid}: {total} vs {polygon_m2}"
            );
        }
    }
    assert!(GridKind::H3.spec().row_space_eviction);
    assert!(
        GridSpec::all()
            .iter()
            .filter(|s| s.row_space_eviction)
            .count()
            == 1
    );
}

#[test]
fn a5_pole_points_do_not_inherit_the_previous_cell() {
    // The `a5` crate's last-cell cache would hand a pole point the polar cell looked
    // up before it, even one at the other pole.
    for res in [1u8, 3, 9, 20] {
        for (first, second) in [(90.0, -90.0), (-90.0, 90.0), (89.99999, -89.9999999999)] {
            for lon in [0.0, 100.0] {
                let a = GridKind::A5.cell_at(first, lon, res).unwrap();
                let b = GridKind::A5.cell_at(second, lon, res).unwrap();
                let (a_lat, _) = GridKind::A5.center_lat_lng(a).unwrap();
                let (b_lat, _) = GridKind::A5.center_lat_lng(b).unwrap();
                assert!(a_lat * first > 0.0, "res {res}: {first} -> {a_lat}");
                assert!(b_lat * second > 0.0, "res {res}: {second} -> {b_lat}");
                // The scan backend agrees with `cell_at`, whatever came before.
                let mut cells = [0u64; 2];
                let mut indexer = A5Backend::new_indexer(&[res, res]);
                for (lat, want) in [(first, a), (second, b), (first, a)] {
                    let p = A5Backend::make_point(lon, lat).unwrap();
                    A5Backend::index_all(&mut indexer, p, &[res, res], &mut cells);
                    assert_eq!(cells, [want, want], "res {res} lat {lat}");
                }
            }
        }
    }
}

#[test]
fn batched_rows_match_scalar_cells_for_centres_on_cell_boundaries() {
    // The walker steps from the first center; column 97 of this row is exactly
    // longitude 0 in the scalar formula (an S2 and HEALPix boundary) but about
    // -7e-15 when stepped. The boundary guard must recompute the exact longitude.
    let (c0, a, dx) = (-32.5, 1.0 / 3.0, 0.5);
    for col_offset in [0usize, 7] {
        let exact = ExactLon {
            c0,
            a,
            col_offset,
            dx,
            mercator: false,
        };
        let lon_col0 = c0 + (col_offset as f64 + dx) * a;
        let mut batch = [0u64; 64];
        for lat in [10.0, -10.0, 41.8103148957786] {
            for max_res in [1u8, 2, 5, 12] {
                let s2 = S2Backend::prepare_row(&mut (), lat, lon_col0, a, exact, max_res)
                    .expect("S2 row state");
                let healpix =
                    HealpixBackend::prepare_row(&mut (), lat, lon_col0, a, exact, max_res);
                for start in [0usize, 64, 128] {
                    S2Backend::index_row_batch(&mut (), &s2, start, &mut batch);
                    for (k, &got) in batch.iter().enumerate() {
                        let lon = exact.at(start + k);
                        let want = GridKind::S2.cell_at(lat, lon, max_res).unwrap();
                        assert_eq!(got, want, "S2 res={max_res} lat={lat} lon={lon}");
                    }
                    if let Some(state) = &healpix {
                        HealpixBackend::index_row_batch(&mut (), state, start, &mut batch);
                        for (k, &got) in batch.iter().enumerate() {
                            let lon = exact.at(start + k);
                            let want = GridKind::Healpix.cell_at(lat, lon, max_res).unwrap();
                            assert_eq!(got, want, "HEALPix res={max_res} lat={lat} lon={lon}");
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn healpix_row_batch_matches_reference_bit_for_bit() {
    let lats = [
        -90.0,
        -89.99995,
        -89.5,
        -75.125,
        -60.0,
        -45.0,
        -41.8103148957786, // south transition -2/3
        -41.7,
        -30.5,
        -12.345,
        0.0,
        12.345,
        30.5,
        41.7,
        41.8103148957786, // north transition +2/3
        45.0,
        60.0,
        75.125,
        89.5,
        89.99995,
        90.0,
    ];
    let lon_starts = [-540.0, -180.0, -90.0, -45.3, 0.0, 89.99, 179.95, 270.0];
    let dlons = [0.0002777777777777778, 0.75, 15.0, -0.25];
    let depths = [0u8, 1, 5, 12, 15, 20, 29];
    let mut batch = [0u64; 64];

    for &max_res in &depths {
        let parent_res: Vec<u8> = depths.iter().copied().filter(|&d| d <= max_res).collect();
        let mut parents_fast = vec![0u64; parent_res.len()];
        let mut parents_ref = vec![0u64; parent_res.len()];
        for &lat in &lats {
            for &lon0 in &lon_starts {
                for &dlon in &dlons {
                    let prepared = HealpixBackend::prepare_row(
                        &mut (),
                        lat,
                        lon0,
                        dlon,
                        ExactLon::linear(lon0, dlon),
                        max_res,
                    );
                    if lat.abs() > 89.9999
                        || ((lat.to_radians().sin().abs() - 2.0 / 3.0).abs() < 1e-6)
                    {
                        assert!(prepared.is_none(), "expected fallback near lat {lat}");
                        continue;
                    }
                    let state = prepared.expect("valid healpix row state");
                    for start_col in [0usize, 13, 64] {
                        HealpixBackend::index_row_batch(&mut (), &state, start_col, &mut batch);
                        for (k, &got) in batch.iter().enumerate() {
                            let col = start_col + k;
                            let lon = lon0 + col as f64 * dlon;
                            let pt = HealpixBackend::make_point(lon, lat).unwrap();
                            HealpixBackend::index_all(&mut (), pt, &parent_res, &mut parents_ref);
                            let expected_finest = *parents_ref.last().unwrap();
                            assert_eq!(
                                got, expected_finest,
                                "healpix mismatch res={max_res} lat={lat} lon={lon} col={col}"
                            );
                            HealpixBackend::parents_from_finest(
                                got,
                                max_res,
                                &parent_res,
                                &mut parents_fast,
                            );
                            assert_eq!(
                                parents_fast, parents_ref,
                                "healpix parents mismatch max_res={max_res} lat={lat} lon={lon}"
                            );
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn h3_row_batch_matches_scalar_exact() {
    let cases = [
        // CONUS slices at 30m ~ 0.0002778 deg/px across H3 res 4, 7, 9, 11
        (-115.0, 38.5, 0.0002777777777777778_f64, 9u8, 64usize),
        (-110.2, 36.2, 0.0002777777777777778, 7, 48),
        (-105.5, 39.7, 0.0025, 4, 32),
        (-98.0, 35.0, 0.00005, 11, 32),
        // High and southern latitudes, plus pentagon neighborhoods & icosahedron seams
        (10.5, 50.1, 0.001, 6, 40),
        (-58.2, 10.4, 0.002, 5, 40),
        (25.0, -75.0, 0.0005, 8, 32),
        (25.0, 75.0, 0.0005, 8, 32),
        // Antimeridian crossing (-180..180 and >180)
        (178.5, 22.0, 0.01, 5, 24),
        // Unaligned & edge longitudes
        (-179.95, 15.0, 0.002, 7, 24),
    ];

    for (lon0, lat0, dlon, max_res, rows) in cases {
        let mut batch_indexer = H3Backend::new_indexer(&[max_res]);
        let mut scalar_indexer = H3Backend::new_indexer(&[max_res]);
        let mut batch = [0u64; 64];

        // Fine resolution fallback check on fine spacing at high res.
        assert!(H3Backend::prepare_row(
            &mut batch_indexer,
            40.0,
            -100.0,
            0.001,
            ExactLon::linear(-100.0, 0.001),
            15,
        )
        .is_none());

        for r in 0..rows {
            let lat = lat0 - r as f64 * dlon;
            let exact = ExactLon::linear(lon0, dlon);
            let state = H3Backend::prepare_row(&mut batch_indexer, lat, lon0, dlon, exact, max_res)
                .expect("expected active H3 span-cache row state");
            // Test both contiguous batches and a gap skipping columns (like nodata skipping).
            for start_col in [0usize, 64, 192, 256] {
                H3Backend::index_row_batch(&mut batch_indexer, &state, start_col, &mut batch);
                for (k, &got) in batch.iter().enumerate() {
                    let col = start_col + k;
                    let lon = exact.at(col);
                    let pt = H3Backend::make_point(lon, lat).unwrap();
                    let mut expected = [0u64; 1];
                    H3Backend::index_all(&mut scalar_indexer, pt, &[max_res], &mut expected);
                    assert_eq!(
                        got, expected[0],
                        "H3 mismatch res={max_res} r={r} lat={lat} lon={lon} col={col}"
                    );
                }
            }
        }
    }

    // Web Mercator ExactLon check + resolution switch resetting cache cleanly.
    let mut indexer = H3Backend::new_indexer(&[8]);
    let mut scalar = H3Backend::new_indexer(&[8]);
    let a = 30.0_f64;
    let c0 = -12_000_000.0_f64;
    let scale = 180.0 / (std::f64::consts::PI * 6_378_137.0);
    let exact = ExactLon {
        c0,
        a,
        col_offset: 5,
        dx: 0.5,
        mercator: true,
    };
    let lon_col0 = (c0 + 5.5 * a) * scale;
    let dlon = a * scale;
    let mut batch = [0u64; 64];
    for r in 0..20 {
        let lat = 38.0 - r as f64 * dlon;
        let state = H3Backend::prepare_row(&mut indexer, lat, lon_col0, dlon, exact, 8)
            .expect("Mercator H3 row state");
        for start in [0usize, 64, 128] {
            H3Backend::index_row_batch(&mut indexer, &state, start, &mut batch);
            for (k, &got) in batch.iter().enumerate() {
                let lon = exact.at(start + k);
                let pt = H3Backend::make_point(lon, lat).unwrap();
                let mut exp = [0u64; 1];
                H3Backend::index_all(&mut scalar, pt, &[8], &mut exp);
                assert_eq!(got, exp[0], "H3 Mercator mismatch r={r} col={}", start + k);
            }
        }
    }
}

#[test]
fn a5_row_batch_matches_scalar_exact() {
    let cases = [
        // CONUS slices at 30m ~ 0.0002778 deg/px across A5 res 8, 11, 14, 16
        (-115.0, 38.5, 0.0002777777777777778_f64, 14u8, 64usize),
        (-110.2, 36.2, 0.0002777777777777778, 11, 48),
        (-105.5, 39.7, 0.0025, 8, 32),
        (-98.0, 35.0, 0.00005, 16, 32),
        (-85.0, 32.0, 0.01, 5, 24),
        // Dodecahedron quintant/face boundaries, southern/high lats, antimeridian
        (10.5, 50.1, 0.001, 11, 40),
        (-58.2, 10.4, 0.002, 10, 40),
        (25.0, -75.0, 0.0005, 13, 32),
        (25.0, 75.0, 0.0005, 13, 32),
        (178.5, 22.0, 0.01, 9, 24),
        (-179.95, 15.0, 0.002, 11, 24),
    ];

    for (lon0, lat0, dlon, max_res, rows) in cases {
        let mut batch_indexer = A5Backend::new_indexer(&[max_res]);
        let mut scalar_indexer = A5Backend::new_indexer(&[max_res]);
        let mut batch = [0u64; 64];

        // Fine resolution fallback check when cell width < 3.5 * dlon.
        assert!(A5Backend::prepare_row(
            &mut batch_indexer,
            40.0,
            -100.0,
            0.001,
            ExactLon::linear(-100.0, 0.001),
            20,
        )
        .is_none());

        for r in 0..rows {
            let lat = lat0 - r as f64 * dlon;
            let exact = ExactLon::linear(lon0, dlon);
            let state = A5Backend::prepare_row(&mut batch_indexer, lat, lon0, dlon, exact, max_res)
                .expect("expected active A5 span-cache row state");
            for start_col in [0usize, 64, 192, 256] {
                A5Backend::index_row_batch(&mut batch_indexer, &state, start_col, &mut batch);
                for (k, &got) in batch.iter().enumerate() {
                    let col = start_col + k;
                    let lon = exact.at(col);
                    let pt = A5Backend::make_point(lon, lat).unwrap();
                    let mut expected = [0u64; 1];
                    A5Backend::index_all(&mut scalar_indexer, pt, &[max_res], &mut expected);
                    assert_eq!(
                        got, expected[0],
                        "A5 mismatch res={max_res} r={r} lat={lat} lon={lon} col={col}"
                    );
                }
            }
        }
    }

    // Web Mercator ExactLon check.
    let mut indexer = A5Backend::new_indexer(&[13]);
    let mut scalar = A5Backend::new_indexer(&[13]);
    let a = 30.0_f64;
    let c0 = -12_000_000.0_f64;
    let scale = 180.0 / (std::f64::consts::PI * 6_378_137.0);
    let exact = ExactLon {
        c0,
        a,
        col_offset: 5,
        dx: 0.5,
        mercator: true,
    };
    let lon_col0 = (c0 + 5.5 * a) * scale;
    let dlon = a * scale;
    let mut batch = [0u64; 64];
    for r in 0..20 {
        let lat = 38.0 - r as f64 * dlon;
        let state = A5Backend::prepare_row(&mut indexer, lat, lon_col0, dlon, exact, 13)
            .expect("Mercator A5 row state");
        for start in [0usize, 64, 128] {
            A5Backend::index_row_batch(&mut indexer, &state, start, &mut batch);
            for (k, &got) in batch.iter().enumerate() {
                let lon = exact.at(start + k);
                let pt = A5Backend::make_point(lon, lat).unwrap();
                let mut exp = [0u64; 1];
                A5Backend::index_all(&mut scalar, pt, &[13], &mut exp);
                assert_eq!(got, exp[0], "A5 Mercator mismatch r={r} col={}", start + k);
            }
        }
    }
}

#[test]
fn s2_row_batch_matches_reference_bit_for_bit() {
    let lats = [
        -90.0,
        -89.99995,
        -89.5,
        -60.0,
        -45.0,
        -35.264389682754654, // cube corner latitude
        -12.345,
        0.0,
        12.345,
        35.264389682754654,
        45.0,
        60.0,
        89.5,
        89.99995,
        90.0,
    ];
    let lon_starts = [
        -540.0, -180.0, -135.0, -45.0, 0.0, 44.95, 134.95, 179.95, 270.0,
    ];
    let dlons = [0.0002777777777777778, 0.75, 15.0, -0.25];
    let levels = [0u8, 1, 2, 10, 14, 16, 20, 30];
    let mut batch = [0u64; 64];

    for &max_res in &levels {
        let parent_res: Vec<u8> = levels.iter().copied().filter(|&l| l <= max_res).collect();
        let mut parents_fast = vec![0u64; parent_res.len()];
        let mut parents_ref = vec![0u64; parent_res.len()];
        for &lat in &lats {
            for &lon0 in &lon_starts {
                for &dlon in &dlons {
                    let prepared = S2Backend::prepare_row(
                        &mut (),
                        lat,
                        lon0,
                        dlon,
                        ExactLon::linear(lon0, dlon),
                        max_res,
                    );
                    if lat.abs() > 89.9999 {
                        assert!(prepared.is_none(), "expected fallback near lat {lat}");
                        continue;
                    }
                    let state = prepared.expect("valid s2 row state");
                    for start_col in [0usize, 13, 64] {
                        S2Backend::index_row_batch(&mut (), &state, start_col, &mut batch);
                        for (k, &got) in batch.iter().enumerate() {
                            let col = start_col + k;
                            let lon = lon0 + col as f64 * dlon;
                            let pt = S2Backend::make_point(lon, lat).unwrap();
                            S2Backend::index_all(&mut (), pt, &parent_res, &mut parents_ref);
                            let expected_finest = *parents_ref.last().unwrap();
                            assert_eq!(
                                got, expected_finest,
                                "s2 mismatch res={max_res} lat={lat} lon={lon} col={col}"
                            );
                            S2Backend::parents_from_finest(
                                got,
                                max_res,
                                &parent_res,
                                &mut parents_fast,
                            );
                            assert_eq!(
                                parents_fast, parents_ref,
                                "s2 parents mismatch max_res={max_res} lat={lat} lon={lon}"
                            );
                        }
                    }
                }
            }
        }
    }
}

/// Great-circle distance between two `(lng, lat)` points, in degrees of arc.
fn arc_deg((lng0, lat0): (f64, f64), (lng1, lat1): (f64, f64)) -> f64 {
    let (p0, p1) = (lat0.to_radians(), lat1.to_radians());
    let h = ((p1 - p0) / 2.0).sin().powi(2)
        + p0.cos() * p1.cos() * ((lng1 - lng0).to_radians() / 2.0).sin().powi(2);
    2.0 * h.sqrt().min(1.0).asin().to_degrees()
}

#[test]
fn healpix_diameter_bound_covers_the_widest_cells() {
    use std::collections::BTreeSet;

    let grid = GridKind::Healpix;
    let spec = grid.spec();
    let mut widest = [0.0_f64; 13];
    for depth in 0u8..=12 {
        let mut cells = BTreeSet::new();
        if depth <= 3 {
            for base in 0..12u64 {
                let mut out = Vec::new();
                grid.children_into(healpix_encode(0, base), depth, &mut out);
                cells.extend(out);
            }
        } else {
            // The widest cells sit by the polar-cap boundary (|z| = 2/3, latitude 41.81)
            // next to the base-cell corners at multiples of 90 degrees of longitude.
            if depth <= 6 {
                for (lat, lon) in sample_points() {
                    cells.insert(grid.cell_at(lat, lon, depth).unwrap());
                }
            }
            for lat in [41.0, 41.81, 42.2, 42.6, 43.4, -41.81, -42.2] {
                for corner in [0.0, 90.0, 180.0, -90.0] {
                    for k in -4..=4 {
                        let lon = corner + f64::from(k) * 0.25 * 90.0 / f64::from(1u32 << depth);
                        cells.insert(grid.cell_at(lat, lon, depth).unwrap());
                    }
                }
            }
        }
        for &cell in &cells {
            // Vertices of the descendants three depths down sample the cell's curved
            // edges every eighth of an edge.
            let mut kids = Vec::new();
            grid.children_into(cell, depth + 3, &mut kids);
            let mut points = Vec::with_capacity(4 * kids.len());
            let mut verts = [(0.0, 0.0); 10];
            for kid in kids {
                let n = grid.boundary_lng_lat(kid, &mut verts);
                points.extend_from_slice(&verts[..n]);
            }
            for (i, &a) in points.iter().enumerate() {
                for &b in &points[i + 1..] {
                    widest[usize::from(depth)] = widest[usize::from(depth)].max(arc_deg(a, b));
                }
            }
        }
        let bound_km = spec.max_cell_diameter_km(depth);
        let widest_km = widest[usize::from(depth)] * 111.195;
        assert!(
            widest_km < bound_km,
            "depth {depth}: {widest_km} km >= {bound_km} km"
        );
        // Tight enough to matter: within 10% of the widest cell past the top depths.
        if depth >= 4 {
            assert!(
                bound_km < 1.1 * widest_km,
                "depth {depth}: {bound_km} km is loose"
            );
        }
    }
}
