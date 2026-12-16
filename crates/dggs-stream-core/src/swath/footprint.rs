//! Swath pixel footprint polygons (with antimeridian unwrapping) and 3D unit-sphere
//! bounding volumes for scanline-block eviction across poles and ±180°.

use geo_types::{Coord, LineString, MultiPolygon, Polygon};

use crate::crs::transformer::wrap_lon;
use crate::grid::GridKind;

use super::types::{FootprintMode, SwathGranule};

/// Project `(lon_deg, lat_deg)` onto the unit sphere `(x, y, z)`.
#[inline]
pub fn unit_xyz(lon_deg: f64, lat_deg: f64) -> [f64; 3] {
    let (sin_lat, cos_lat) = lat_deg.to_radians().sin_cos();
    let (sin_lon, cos_lon) = lon_deg.to_radians().sin_cos();
    [cos_lat * cos_lon, cos_lat * sin_lon, sin_lat]
}

/// 3D axis-aligned bounding box on the unit sphere enclosing a scanline block, safe across
/// polar orbits and antimeridian crossings.
#[derive(Debug, Clone, Copy)]
pub struct UnitAabb {
    pub min: [f64; 3],
    pub max: [f64; 3],
}

impl UnitAabb {
    pub fn empty() -> Self {
        Self {
            min: [f64::INFINITY; 3],
            max: [f64::NEG_INFINITY; 3],
        }
    }

    #[inline]
    pub fn include_xyz(&mut self, p: [f64; 3]) {
        for ((lo, hi), &v) in self.min.iter_mut().zip(&mut self.max).zip(&p) {
            *lo = lo.min(v);
            *hi = hi.max(v);
        }
    }

    #[inline]
    pub fn include_lonlat(&mut self, lon_deg: f64, lat_deg: f64) {
        if lon_deg.is_finite() && lat_deg.is_finite() && (-90.0..=90.0).contains(&lat_deg) {
            self.include_xyz(unit_xyz(lon_deg, lat_deg));
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.min[0] > self.max[0]
    }

    /// Squared Euclidean distance from `p` to this AABB.
    #[inline]
    pub fn min_dist_sq_to(&self, p: [f64; 3]) -> f64 {
        if self.is_empty() {
            return f64::INFINITY;
        }
        let mut d2 = 0.0;
        for ((&lo, &hi), &v) in self.min.iter().zip(&self.max).zip(&p) {
            if v < lo {
                let d = lo - v;
                d2 += d * d;
            } else if v > hi {
                let d = v - hi;
                d2 += d * d;
            }
        }
        d2
    }
}

/// Unit-sphere center `p_c` and squared chord radius `d_c^2` enclosing `cell` (vertices plus
/// conservative edge headroom). Works across poles and the antimeridian.
pub fn cell_bounding_sphere(grid: GridKind, cell: u64) -> ([f64; 3], f64) {
    let res = grid.resolution(cell).unwrap_or(0);
    let mut verts = [(0.0, 0.0); 10];
    let n = grid.boundary_lng_lat(cell, &mut verts);
    if n == 0 {
        return ([0.0, 0.0, 1.0], 4.0);
    }
    let pts: Vec<[f64; 3]> = verts[..n]
        .iter()
        .map(|&(lo, la)| unit_xyz(lo, la))
        .collect();
    let mut cx = 0.0;
    let mut cy = 0.0;
    let mut cz = 0.0;
    for &[x, y, z] in &pts {
        cx += x;
        cy += y;
        cz += z;
    }
    let norm = (cx * cx + cy * cy + cz * cz).sqrt();
    if norm < 1e-12 {
        return ([0.0, 0.0, 1.0], 4.0);
    }
    let p_c = [cx / norm, cy / norm, cz / norm];
    let mut max_chord = 0.0_f64;
    for &[x, y, z] in &pts {
        let d = ((x - p_c[0]).powi(2) + (y - p_c[1]).powi(2) + (z - p_c[2]).powi(2)).sqrt();
        max_chord = max_chord.max(d);
    }
    // Add edge-curvature and discrete-boundary slack.
    let slack = (grid.spec().radius.at(res) * 0.25).to_radians().min(0.35) + 1e-4;
    let r = (max_chord + slack).min(2.0);
    (p_c, r * r)
}

/// Unwrap corner longitudes continuously near the antimeridian so `polygon_shares` receives a
/// planar-continuous ring (which handles longitudes outside `[-180, 180]`).
fn continuous_quad_ring(lons: [f64; 4], lats: [f64; 4]) -> Option<Vec<Coord<f64>>> {
    if !lons.iter().all(|v| v.is_finite())
        || !lats
            .iter()
            .all(|&v| v.is_finite() && (-90.0..=90.0).contains(&v))
    {
        return None;
    }
    let lon0 = wrap_lon(lons[0]);
    let mut coords = Vec::with_capacity(5);
    coords.push(Coord {
        x: lon0,
        y: lats[0],
    });
    for i in 1..4 {
        let wrapped = wrap_lon(lons[i]);
        let delta = (wrapped - lon0 + 180.0).rem_euclid(360.0) - 180.0;
        coords.push(Coord {
            x: lon0 + delta,
            y: lats[i],
        });
    }
    // Reject degenerate zero-area quads before expensive clipping.
    let area2: f64 = (0..4)
        .map(|i| {
            let j = (i + 1) % 4;
            coords[i].x * coords[j].y - coords[j].x * coords[i].y
        })
        .sum();
    if area2.abs() < 1e-18 {
        return None;
    }
    coords.push(coords[0]);
    Some(coords)
}

/// Reconstruct a 4-corner pixel footprint `MultiPolygon` for `(row, col)`: uses explicit
/// `lon_bounds`/`lat_bounds` when present, or synthesizes corners from neighbor midpoints while
/// respecting `detector_rows` scan-mirror boundaries.
pub fn pixel_footprint_polygon(
    granule: &SwathGranule,
    row: usize,
    col: usize,
) -> Option<MultiPolygon<f64>> {
    footprint_at(granule, row, col, 0)
}

pub(super) fn footprint_at(
    granule: &SwathGranule,
    row: usize,
    col: usize,
    offset: usize,
) -> Option<MultiPolygon<f64>> {
    let across = granule.across_track;
    let along = granule.along_track;
    let idx = row * across + col;

    let (clons, clats) = if let (Some(lb), Some(latb)) = (&granule.lon_bounds, &granule.lat_bounds)
    {
        (lb[idx], latb[idx])
    } else {
        let c_lon = granule.lons[idx];
        let c_lat = granule.lats[idx];
        if !c_lon.is_finite() || !c_lat.is_finite() || !(-90.0..=90.0).contains(&c_lat) {
            return None;
        }
        let pt = |r: isize, c: isize| -> Option<(f64, f64)> {
            if r < 0
                || r >= along as isize
                || granule.scan_index(offset + r as usize) != granule.scan_index(offset + row)
                || c < 0
                || c >= across as isize
            {
                return None;
            }
            let i = (r as usize) * across + (c as usize);
            let lo = granule.lons[i];
            let la = granule.lats[i];
            (lo.is_finite() && la.is_finite() && (-90.0..=90.0).contains(&la)).then_some((lo, la))
        };

        let unwrap_rel = |base: f64, target: f64| -> f64 {
            let b = wrap_lon(base);
            let t = wrap_lon(target);
            b + ((t - b + 180.0).rem_euclid(360.0) - 180.0)
        };

        let base_lon = wrap_lon(c_lon);
        // Interpolate each shared corner from the same four centres. Extrapolate
        // only at the edge of a detector sweep or the edge of the swath.
        let corner = |dr: isize, dc: isize| -> Option<(f64, f64)> {
            let (r, c) = (row as isize, col as isize);
            let (rr, wr) = if pt(r + dr, c).is_some() {
                (r + dr, 0.5)
            } else {
                (r - dr, -0.5)
            };
            let (cc, wc) = if pt(r, c + dc).is_some() {
                (c + dc, 0.5)
            } else {
                (c - dc, -0.5)
            };
            let mut lon = 0.0;
            let mut lat = 0.0;
            for (i, u) in [(r, 1.0 - wr), (rr, wr)] {
                for (j, v) in [(c, 1.0 - wc), (cc, wc)] {
                    let (x, y) = pt(i, j)?;
                    lon += u * v * unwrap_rel(base_lon, x);
                    lat += u * v * y;
                }
            }
            Some((lon, lat.clamp(-90.0, 90.0)))
        };
        let p0 = corner(-1, -1)?;
        let p1 = corner(-1, 1)?;
        let p2 = corner(1, 1)?;
        let p3 = corner(1, -1)?;
        ([p0.0, p1.0, p2.0, p3.0], [p0.1, p1.1, p2.1, p3.1])
    };

    let ring = continuous_quad_ring(clons, clats)?;
    Some(MultiPolygon::new(vec![Polygon::new(
        LineString::new(ring),
        Vec::new(),
    )]))
}

/// Resolve [`FootprintMode::Auto`] into `Polygon` vs `Center` from a granule's pixel
/// spacing relative to `grid` at `max_res`.
pub fn resolve_footprint_mode(
    granule: Option<&SwathGranule>,
    mode: FootprintMode,
    grid: GridKind,
    max_res: u8,
) -> FootprintMode {
    match mode {
        FootprintMode::Polygon => FootprintMode::Polygon,
        FootprintMode::Center => FootprintMode::Center,
        FootprintMode::Auto => {
            let Some(g) = granule else {
                return FootprintMode::Center;
            };
            auto_at(g, (g.along_track - 1) / 2, grid, max_res)
        }
    }
}

pub(super) fn auto_at(g: &SwathGranule, r: usize, grid: GridKind, max_res: u8) -> FootprintMode {
    if g.lon_bounds.is_some()
        || sample_pixel_span_deg(g, r).is_some_and(|d| d >= grid.spec().radius.at(max_res) * 0.25)
    {
        FootprintMode::Polygon
    } else {
        FootprintMode::Center
    }
}

fn sample_pixel_span_deg(g: &SwathGranule, r: usize) -> Option<f64> {
    let c = (g.across_track - 1) / 2;
    let mut best = 0.0_f64;
    let mut found = false;
    let idx = r * g.across_track + c;
    let lon0 = g.lons[idx];
    let lat0 = g.lats[idx];
    if !lon0.is_finite() || !lat0.is_finite() {
        return None;
    }
    for (dr, dc) in [(0, 1), (1, 0)] {
        if r + dr < g.along_track && c + dc < g.across_track {
            let ni = (r + dr) * g.across_track + (c + dc);
            let lon1 = g.lons[ni];
            let lat1 = g.lats[ni];
            if lon1.is_finite() && lat1.is_finite() {
                let dlon = (wrap_lon(lon1) - wrap_lon(lon0) + 180.0).rem_euclid(360.0) - 180.0;
                let dlat = lat1 - lat0;
                let d = (dlat * dlat + (dlon * lat0.to_radians().cos()).powi(2)).sqrt();
                best = best.max(d);
                found = true;
            }
        }
    }
    found.then_some(best)
}
