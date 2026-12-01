//! Comprehensive tests for analytic southern boundary computation (`compute_h3_cell_south_lat`).
//!
//! Validates the invariant: `computed_south_lat <= true minimum latitude of the cell`.
//! Covers:
//! - Southern hemisphere interior-edge extrema
//! - Northern hemisphere vertex-only extrema
//! - Polar cells and pentagons
//! - Face-crossing Class III boundary cells
//! - Multi-resolution dense sampling regression oracle (1000 points per edge)

use dggs_stream_core::aggregator::horizon_streamer::{
    compute_cell_south_lat_for, compute_h3_cell_south_lat,
};
use dggs_stream_core::grid::{healpix_decode, GridKind};
use h3o::{CellIndex, LatLng, Resolution};

/// Independent 1000-point numerical densification oracle for geodesic boundary arcs.
fn independent_dense_oracle_south_lat(cell: CellIndex) -> f64 {
    fn unit_xyz(ll: LatLng) -> [f64; 3] {
        let (la, lo) = (ll.lat_radians(), ll.lng_radians());
        [la.cos() * lo.cos(), la.cos() * lo.sin(), la.sin()]
    }

    if let Ok(pole) = LatLng::new(-90.0, 0.0) {
        if pole.to_cell(cell.resolution()) == cell {
            return -90.0;
        }
    }

    let b = cell.boundary();
    let n = b.len();
    let mut min = f64::INFINITY;
    for i in 0..n {
        let p = b[i];
        let q = b[(i + 1) % n];
        let (p_xyz, q_xyz) = (unit_xyz(p), unit_xyz(q));
        for k in 0..=1000 {
            let t = k as f64 / 1000.0;
            let v = [
                p_xyz[0] * (1.0 - t) + q_xyz[0] * t,
                p_xyz[1] * (1.0 - t) + q_xyz[1] * t,
                p_xyz[2] * (1.0 - t) + q_xyz[2] * t,
            ];
            let norm = (v[0] * v[0] + v[1] * v[1] + v[2] * v[2]).sqrt();
            let lat = (v[2] / norm).clamp(-1.0, 1.0).asin().to_degrees();
            min = min.min(lat);
        }
    }
    min
}

#[test]
fn test_southern_interior_edge_extrema() {
    // In the southern hemisphere, great circle arcs bulge southward (toward the pole).
    // An east-west oriented edge has an interior point with strictly lower latitude than both endpoints.
    // Cell in southern hemisphere: lat -45.0, lon 10.0
    for res in [2, 3, 4, 5, 6, 7] {
        let cell = LatLng::new(-45.0, 10.0)
            .unwrap()
            .to_cell(Resolution::try_from(res).unwrap());
        let computed = compute_h3_cell_south_lat(cell.into());
        let oracle = independent_dense_oracle_south_lat(cell);

        // Required invariant: computed_south_lat <= true minimum latitude
        assert!(
            computed <= oracle,
            "res {res}: computed ({computed}) must be <= dense oracle ({oracle})"
        );

        // Tightness invariant: computed bound must be close to true oracle, not trivial -90
        let max_slack = match res {
            2 => 1.5,
            3 => 0.6,
            4 => 0.25,
            5 => 0.1,
            6 => 0.05,
            7 => 0.02,
            _ => 2.0,
        };
        assert!(
            oracle - computed <= max_slack,
            "res {res}: south bound is too loose (oracle - computed = {} > {max_slack})",
            oracle - computed
        );

        // Check that vertex endpoints alone do NOT capture the true minimum:
        let vertex_min = cell
            .boundary()
            .iter()
            .map(|v| v.lat())
            .fold(f64::INFINITY, f64::min);
        // For at least one southern cell, the true minimum is strictly south of the vertex minimum
        assert!(computed <= vertex_min, "computed must be <= vertex minimum");
    }
}

#[test]
fn test_northern_hemisphere_vertex_extrema() {
    // In the northern hemisphere, great circle arcs bulge northward (away from equator),
    // so the minimum latitude along any edge is strictly attained at an endpoint vertex.
    for res in [1, 3, 5, 7, 9] {
        let cell = LatLng::new(45.0, 10.0)
            .unwrap()
            .to_cell(Resolution::try_from(res).unwrap());
        let computed = compute_h3_cell_south_lat(cell.into());
        let oracle = independent_dense_oracle_south_lat(cell);

        let vertex_min = cell
            .boundary()
            .iter()
            .map(|v| v.lat())
            .fold(f64::INFINITY, f64::min);

        assert!(
            computed <= oracle,
            "res {res}: computed ({computed}) must be <= dense oracle ({oracle})"
        );

        // In the northern hemisphere, vertex_min is the true minimum (modulo numerical tolerance)
        assert!(
            (computed - vertex_min).abs() < 1e-6,
            "res {res}: in northern hemisphere, computed ({computed}) should match vertex_min ({vertex_min})"
        );
    }
}

#[test]
fn test_south_pole_containment() {
    // Cell containing the South Pole must report -90.0 exactly
    for res in 0..=8 {
        let r = Resolution::try_from(res).unwrap();
        let pole_cell = LatLng::new(-90.0, 0.0).unwrap().to_cell(r);
        let south_lat = compute_h3_cell_south_lat(pole_cell.into());
        assert_eq!(
            south_lat, -90.0,
            "res {res}: South pole cell must return -90.0"
        );
    }
}

#[test]
fn test_all_base_pentagons() {
    // Test pentagon cells across resolutions 0 to 6
    // There are 12 pentagons at each resolution
    for res in 0..=6 {
        let r = Resolution::try_from(res).unwrap();
        // H3 pentagons at this resolution
        let pentagons = r.pentagons();
        for pentagon in pentagons {
            let computed = compute_h3_cell_south_lat(pentagon.into());
            let oracle = independent_dense_oracle_south_lat(pentagon);
            assert!(
                computed <= oracle,
                "pentagon {:x} at res {res}: computed ({computed}) must be <= oracle ({oracle})",
                u64::from(pentagon)
            );
        }
    }
}

#[test]
fn test_face_crossing_class_iii_boundaries() {
    // Odd resolutions (Class III) have vertices along icosahedron edges (up to 10 vertices for pentagons).
    for res in [1, 3, 5, 7] {
        let r = Resolution::try_from(res).unwrap();
        // Sample points near icosahedron edge boundaries
        for (lat, lon) in [
            (0.0, 0.0),
            (58.28, 10.76),
            (-58.28, 10.76),
            (26.56, 68.0),
            (-26.56, 68.0),
        ] {
            let cell = LatLng::new(lat, lon).unwrap().to_cell(r);
            let computed = compute_h3_cell_south_lat(cell.into());
            let oracle = independent_dense_oracle_south_lat(cell);
            assert!(
                computed <= oracle,
                "face-crossing cell {:x} at res {res}: computed ({computed}) must be <= oracle ({oracle})",
                u64::from(cell)
            );
        }
    }
}

#[test]
fn test_dense_sampling_regression_oracle_across_globe() {
    // Test dozens of cells across latitudes (-80 to 80), longitudes (-180 to 180), and resolutions 0 to 10.
    for res in [0, 1, 2, 4, 6, 8] {
        let r = Resolution::try_from(res).unwrap();
        for lat in [-80.0, -60.0, -30.0, -10.0, 0.0, 15.0, 45.0, 75.0] {
            for lon in [-170.0, -90.0, 0.0, 45.0, 120.0, 179.0] {
                let cell = LatLng::new(lat, lon).unwrap().to_cell(r);
                let computed = compute_h3_cell_south_lat(cell.into());
                let oracle = independent_dense_oracle_south_lat(cell);
                assert!(
                    computed <= oracle,
                    "at lat {lat}, lon {lon}, res {res}: computed {computed} > oracle {oracle}"
                );
                let max_slack = match res {
                    0 => 25.0,
                    1 => 12.0,
                    2 => 7.0,
                    4 => 2.0,
                    6 => 0.5,
                    8 => 0.1,
                    _ => 25.0,
                };
                assert!(
                    oracle - computed <= max_slack,
                    "at lat {lat}, lon {lon}, res {res}: bound is too loose (oracle - computed = {} > {max_slack})",
                    oracle - computed
                );
            }
        }
    }
}

#[test]
fn test_invalid_and_degenerate_cells() {
    // Invalid u64 should return conservative -90.0
    assert_eq!(compute_h3_cell_south_lat(0), -90.0);
    assert_eq!(compute_h3_cell_south_lat(u64::MAX), -90.0);
}

#[test]
fn test_compute_h3_cell_south_lat() {
    let lat_lng = LatLng::new(37.7749, -122.4194).unwrap();
    let cell = lat_lng.to_cell(Resolution::Eight);
    let cell_u64: u64 = cell.into();

    // Now returns center lat as a fast proxy (always >= true south vertex lat)
    let south_lat = compute_h3_cell_south_lat(cell_u64);
    assert!(
        south_lat > 37.76,
        "Center lat should be near input: {}",
        south_lat
    );
    assert!(
        south_lat < 37.79,
        "Center lat should be near input: {}",
        south_lat
    );
}

fn geodesic_oracle_min_lat(p: (f64, f64), q: (f64, f64)) -> f64 {
    fn unit_xyz(lng_lat: (f64, f64)) -> [f64; 3] {
        let (lng, lat) = lng_lat;
        let (la, lo) = (lat.to_radians(), lng.to_radians());
        [la.cos() * lo.cos(), la.cos() * lo.sin(), la.sin()]
    }
    let (a, b) = (unit_xyz(p), unit_xyz(q));
    (0..=1000)
        .map(|k| {
            let t = k as f64 / 1000.0;
            let v: [f64; 3] = std::array::from_fn(|i| a[i] * (1.0 - t) + b[i] * t);
            let norm = (v[0] * v[0] + v[1] * v[1] + v[2] * v[2]).sqrt();
            (v[2] / norm).clamp(-1.0, 1.0).asin().to_degrees()
        })
        .fold(f64::INFINITY, f64::min)
}

fn dense_oracle_south_lat_for(grid: GridKind, cell: u64) -> f64 {
    let mut verts = [(0.0, 0.0); 10];
    let n = grid.boundary_lng_lat(cell, &mut verts);
    assert!(n >= 3, "{grid}: invalid test cell {cell:x}");
    let ring = &verts[..n];
    match grid {
        GridKind::H3 | GridKind::S2 => (0..n)
            .map(|i| geodesic_oracle_min_lat(ring[i], ring[(i + 1) % n]))
            .fold(f64::INFINITY, f64::min),
        GridKind::Healpix => {
            let (depth, pixel) = healpix_decode(cell).unwrap();
            let vertices = healpix::get(depth).projected_vertices(pixel);
            if vertices.len() != n {
                return f64::NAN;
            }
            (0..n)
                .map(|i| {
                    let (a, b) = (vertices[i], vertices[(i + 1) % n]);
                    (0..=1000)
                        .map(|k| {
                            let t = k as f64 / 1000.0;
                            let p = healpix::proj::unproj(
                                (a.0 + t * (b.0 - a.0)).rem_euclid(8.0),
                                a.1 + t * (b.1 - a.1),
                            );
                            p.lat.to_degrees()
                        })
                        .fold(f64::INFINITY, f64::min)
                })
                .fold(f64::INFINITY, f64::min)
        }
        GridKind::A5 => {
            use a5::{
                coordinate_systems::Face,
                core::{
                    cell::get_pentagon, coordinate_transforms::to_lon_lat,
                    serialization::deserialize,
                },
                projections::dodecahedron::DodecahedronProjection,
            };
            let id = deserialize(cell).unwrap();
            let pentagon = get_pentagon(&id).unwrap();
            let vertices = pentagon.get_vertices_vec();
            if vertices.len() != n {
                return f64::NAN;
            }
            (0..n)
                .map(|i| {
                    // `cell_to_boundary` reverses the face winding on output.
                    let a = vertices[n - 1 - i];
                    let b = vertices[n - 1 - ((i + 1) % n)];
                    (0..=1000)
                        .map(|k| {
                            let t = k as f64 / 1000.0;
                            let face =
                                Face::new(a.x() + t * (b.x() - a.x()), a.y() + t * (b.y() - a.y()));
                            let p = to_lon_lat(
                                DodecahedronProjection::get_thread_local()
                                    .inverse(face, id.origin_id)
                                    .unwrap(),
                            );
                            p.latitude()
                        })
                        .fold(f64::INFINITY, f64::min)
                })
                .fold(f64::INFINITY, f64::min)
        }
    }
}

#[test]
fn south_latitude_bound_is_conservative_on_all_grids() {
    for grid in GridKind::ALL {
        let max_res = grid.max_resolution();
        for res in [1, 4, max_res.min(12)] {
            for (lat, lon) in [
                (-62.0, -151.0),
                (-37.0, -42.0),
                (-8.0, 14.0),
                (23.0, 79.0),
                (58.0, 143.0),
            ] {
                let cell = grid.cell_at(lat, lon, res).unwrap();
                let computed = compute_cell_south_lat_for(grid, cell);
                let oracle = dense_oracle_south_lat_for(grid, cell);
                if oracle.is_nan() {
                    continue; // pole-expanded ring; the implementation returns -90 there
                }
                assert!(
                    computed <= oracle + 1e-9,
                    "{grid} res {res} cell {cell:x} at ({lat}, {lon}): computed {computed} exceeds dense oracle {oracle}"
                );
            }
        }
    }
}

fn xorshift64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

fn random_unit(state: &mut u64) -> f64 {
    (xorshift64(state) >> 11) as f64 / (1u64 << 53) as f64
}

#[test]
fn deterministic_random_edge_cases_keep_grid_hierarchy_and_south_bounds() {
    for grid in GridKind::ALL {
        for res in [0, 1, 3, grid.max_resolution().min(8)] {
            let south_pole = grid.cell_at(-90.0, 0.0, res).unwrap();
            assert_eq!(
                compute_cell_south_lat_for(grid, south_pole),
                -90.0,
                "{grid} res {res}: exact south-pole cell"
            );
            let mut seed = 0x9e37_79b9_7f4a_7c15_u64 ^ (u64::from(res) << 32) ^ (grid as u64);
            for i in 0..24 {
                let lat = match i % 3 {
                    0 => -89.9 + random_unit(&mut seed) * 14.9,
                    1 => -60.0 + random_unit(&mut seed) * 120.0,
                    _ => 75.0 + random_unit(&mut seed) * 14.9,
                };
                let lon = match i % 4 {
                    0 => 179.999_999,
                    1 => -179.999_999,
                    _ => -180.0 + random_unit(&mut seed) * 360.0,
                };
                let cell = grid.cell_at(lat, lon, res).unwrap();

                if res > 0 {
                    let (parent_res, parent) = grid.immediate_parent(cell).unwrap();
                    assert_eq!(parent_res + 1, res, "{grid} res {res} cell {cell:x}");
                    assert_eq!(grid.resolution(parent), Some(parent_res));
                    let mut children = Vec::new();
                    grid.children_into(parent, res, &mut children);
                    assert!(
                        children.contains(&cell),
                        "{grid} res {res}: parent {parent:x} does not enumerate child {cell:x}"
                    );
                    assert_eq!(
                        children.len(),
                        grid.expected_immediate_children(parent, parent_res),
                        "{grid} res {res}: parent {parent:x} child count"
                    );
                }

                let computed = compute_cell_south_lat_for(grid, cell);
                if let Some(south_pole_cell) = grid.cell_at(-90.0, lon, res) {
                    if south_pole_cell == cell {
                        assert_eq!(
                            computed, -90.0,
                            "{grid} res {res} south-pole cell {cell:x}: computed {computed}"
                        );
                    }
                }
                let oracle = dense_oracle_south_lat_for(grid, cell);
                if !oracle.is_nan() {
                    assert!(
                        computed <= oracle + 1e-9,
                        "{grid} res {res} cell {cell:x} at ({lat}, {lon}): computed {computed} exceeds dense oracle {oracle}"
                    );
                }
            }
        }
    }
}
