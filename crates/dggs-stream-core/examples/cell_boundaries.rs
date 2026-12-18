//! Cell lookups and densified cell outlines for figure scripts, over stdin/stdout.
//!
//! `scripts/generate_grid_zoom.py` drives this to draw the four grids with the engine's
//! own cell code. Each input line is one request; each answer is one JSON line:
//!
//! - `area <grid> <res>`: the grid's mean cell area at `res`, in m².
//! - `cells <grid> <res> <lat>,<lng> <lat>,<lng> ...`: the distinct cells holding the
//!   points, each as `[cell_id_hex, [[lng, lat], ...]]` with its outline densified so
//!   curved and great-circle edges draw smoothly once projected.
//!
//! ```sh
//! echo "cells h3 3 22.05,-159.5" | cargo run -q --release --example cell_boundaries
//! ```

use std::collections::HashSet;
use std::io::{self, BufRead, BufWriter, Write};

use dggs_stream_core::grid::healpix_decode;
use dggs_stream_core::healpix::dir::Cardinal;
use dggs_stream_core::{a5, healpix, GridKind};

/// Largest angle between drawn points along an edge, in degrees.
const MAX_STEP_DEG: f64 = 0.5;

fn main() -> io::Result<()> {
    let stdin = io::stdin();
    let mut out = BufWriter::new(io::stdout().lock());
    for line in stdin.lock().lines() {
        let line = line?;
        let mut parts = line.split_whitespace();
        let (Some(cmd), Some(grid), Some(res)) = (parts.next(), parts.next(), parts.next()) else {
            writeln!(out, "null")?;
            continue;
        };
        let (Some(grid), Ok(res)) = (GridKind::parse(grid), res.parse::<u8>()) else {
            writeln!(out, "null")?;
            continue;
        };
        match cmd {
            "area" => writeln!(out, "{}", grid.area_m2(res))?,
            "cells" => {
                let mut seen = HashSet::new();
                let mut cells = Vec::new();
                for p in parts {
                    let Some((lat, lng)) = p.split_once(',') else {
                        continue;
                    };
                    let (Ok(lat), Ok(lng)) = (lat.parse::<f64>(), lng.parse::<f64>()) else {
                        continue;
                    };
                    if let Some(cell) = grid.cell_at(lat, lng, res) {
                        if seen.insert(cell) {
                            cells.push(serde_json::json!([
                                format!("{cell:x}"),
                                outline(grid, cell)
                            ]));
                        }
                    }
                }
                writeln!(out, "{}", serde_json::Value::Array(cells))?;
            }
            _ => writeln!(out, "null")?,
        }
        out.flush()?;
    }
    Ok(())
}

/// The cell's outline as `[lng, lat]` points, with each edge split into short steps.
fn outline(grid: GridKind, cell: u64) -> Vec<[f64; 2]> {
    match grid {
        GridKind::A5 => {
            // A5 edges are straight on the dodecahedron face, curved on the sphere.
            let segments = 1 << 6_i32.saturating_sub(a5_res(cell)).clamp(0, 6);
            a5::cell_to_boundary(
                cell,
                Some(a5::CellToBoundaryOptions {
                    closed_ring: false,
                    segments: Some(segments),
                }),
            )
            .map(|v| v.iter().map(|p| [p.longitude(), p.latitude()]).collect())
            .unwrap_or_default()
        }
        GridKind::Healpix => {
            // HEALPix edges are straight in the HEALPix projection, not on the sphere.
            let Some((depth, pixel)) = healpix_decode(cell) else {
                return Vec::new();
            };
            let n = (32_u32 >> depth.min(5)).max(1);
            healpix::get(depth)
                .path_along_cell_edge(pixel, Cardinal::S, false, n)
                .iter()
                .map(|v| [v.lon.to_degrees(), v.lat.to_degrees()])
                .collect()
        }
        GridKind::H3 | GridKind::S2 => {
            // Great-circle edges: interpolate along the sphere between vertices.
            let mut ring = [(0.0, 0.0); 10];
            let n = grid.boundary_lng_lat(cell, &mut ring);
            let mut pts = Vec::new();
            for i in 0..n {
                let a = ring[i];
                let b = ring[(i + 1) % n];
                let (va, vb) = (unit(a), unit(b));
                let ang = dot(va, vb).clamp(-1.0, 1.0).acos();
                let steps = ((ang.to_degrees() / MAX_STEP_DEG).ceil() as usize).max(1);
                for s in 0..steps {
                    pts.push(lng_lat(slerp(va, vb, ang, s as f64 / steps as f64)));
                }
            }
            pts
        }
    }
}

fn a5_res(cell: u64) -> i32 {
    a5::get_resolution(cell) as i32
}

fn unit((lng, lat): (f64, f64)) -> [f64; 3] {
    let (lng, lat) = (lng.to_radians(), lat.to_radians());
    [lat.cos() * lng.cos(), lat.cos() * lng.sin(), lat.sin()]
}

fn dot(a: [f64; 3], b: [f64; 3]) -> f64 {
    a[0] * b[0] + a[1] * b[1] + a[2] * b[2]
}

fn slerp(a: [f64; 3], b: [f64; 3], ang: f64, t: f64) -> [f64; 3] {
    if ang < 1e-12 {
        return a;
    }
    let (wa, wb) = (
        ((1.0 - t) * ang).sin() / ang.sin(),
        (t * ang).sin() / ang.sin(),
    );
    [
        wa * a[0] + wb * b[0],
        wa * a[1] + wb * b[1],
        wa * a[2] + wb * b[2],
    ]
}

fn lng_lat(v: [f64; 3]) -> [f64; 2] {
    [
        v[1].atan2(v[0]).to_degrees(),
        v[2].atan2(v[0].hypot(v[1])).to_degrees(),
    ]
}
