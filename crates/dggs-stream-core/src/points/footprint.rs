//! Exact accuracy footprints: the share of a disk on the sphere inside each cell.
//!
//! The disk of radius `R` around a point is drawn in Lambert's azimuthal equal-area
//! projection centered on that point. There it is a circle, areas are areas on the
//! sphere, and neither the poles nor the antimeridian is special. Cell edges are taken as
//! they run on the sphere (great-circle arcs for H3 and S2, the grid's own curves for A5
//! and HEALPix) and split until their projections are straight to within a ten-millionth
//! of the disk's radius, so the area of a cell inside the circle is a sum of closed-form
//! triangle and sector terms.
//!
//! Cells are found from the one holding the point outward: a cell's neighbor is visited
//! when part of their shared edge lies inside the circle, which is convex, so this reaches
//! every cell with area in it. The areas found are checked against the circle's own area,
//! and a search that comes up short is repeated from many more places.

use rustc_hash::FxHashSet;

use super::EARTH_RADIUS_M;
use crate::error::{DggsStreamError, Result};
use crate::grid::{EdgeModel, GridKind};

/// Most cells one point's footprint may cover at one resolution.
pub(super) const MAX_FOOTPRINT_CELLS: usize = 1_000_000;

/// How far an edge's projection may stray from a straight line, relative to the radius.
const EDGE_TOLERANCE: f64 = 1e-7;

/// How far the areas found may add up from the disk's before the search is widened.
const AREA_TOLERANCE: f64 = 1e-6;

type V3 = [f64; 3];
type P2 = (f64, f64);

/// Buffers reused between points.
#[derive(Default)]
pub(super) struct FootprintScratch {
    queue: Vec<u64>,
    seen: FxHashSet<u64>,
    boundary: Vec<P2>,
    /// The cell's outline in the plane, and which of its edges each piece belongs to.
    outline: Vec<P2>,
    edge_of: Vec<u32>,
}

fn unit(lon: f64, lat: f64) -> V3 {
    let (sp, cp) = lat.to_radians().sin_cos();
    let (sl, cl) = lon.to_radians().sin_cos();
    [cp * cl, cp * sl, sp]
}

fn dot(a: V3, b: V3) -> f64 {
    a[0] * b[0] + a[1] * b[1] + a[2] * b[2]
}

/// The projection's frame: the disk's center and its local east and north.
struct Plane {
    center: V3,
    east: V3,
    north: V3,
}

impl Plane {
    fn at(lat: f64, lon: f64) -> Self {
        let (sp, cp) = lat.to_radians().sin_cos();
        let (sl, cl) = lon.to_radians().sin_cos();
        Self {
            center: [cp * cl, cp * sl, sp],
            east: [-sl, cl, 0.0],
            north: [-sp * cl, -sp * sl, cp],
        }
    }

    fn project(&self, v: V3) -> P2 {
        let k = (2.0 / (1.0 + dot(self.center, v)).max(1e-300)).sqrt();
        (k * dot(self.east, v), k * dot(self.north, v))
    }

    /// The (lat, lon) in degrees at `p`, within the projection's disk of radius 2.
    fn unproject(&self, (x, y): P2) -> (f64, f64) {
        let q = (x * x + y * y).min(4.0);
        let k = (1.0 - q / 4.0).sqrt();
        let z = 1.0 - q / 2.0;
        let v: V3 = std::array::from_fn(|i| {
            z * self.center[i] + k * (x * self.east[i] + y * self.north[i])
        });
        let lon = v[1].atan2(v[0]).to_degrees();
        (
            v[2].atan2(v[0].hypot(v[1])).to_degrees(),
            if lon == -180.0 { 180.0 } else { lon },
        )
    }
}

/// The part of the segment `a`–`b` inside the circle of radius `r` around the origin, as
/// parameters in `[0, 1]`.
fn inside_interval(a: P2, b: P2, r: f64) -> Option<(f64, f64)> {
    let d = (b.0 - a.0, b.1 - a.1);
    let dd = d.0 * d.0 + d.1 * d.1;
    if dd == 0.0 {
        return None;
    }
    let half_b = a.0 * d.0 + a.1 * d.1;
    let c = a.0 * a.0 + a.1 * a.1 - r * r;
    let disc = half_b * half_b - dd * c;
    if disc <= 0.0 {
        return None;
    }
    let s = disc.sqrt();
    let lo = ((-half_b - s) / dd).max(0.0);
    let hi = ((-half_b + s) / dd).min(1.0);
    (hi > lo).then_some((lo, hi))
}

/// The signed area of the triangle origin–`a`–`b` inside the circle of radius `r`.
fn wedge(a: P2, b: P2, r: f64) -> f64 {
    let cross = |p: P2, q: P2| p.0 * q.1 - p.1 * q.0;
    let sector = |p: P2, q: P2| r * r * cross(p, q).atan2(p.0 * q.0 + p.1 * q.1) / 2.0;
    let Some((lo, hi)) = inside_interval(a, b, r) else {
        return sector(a, b);
    };
    let at = |t: f64| (a.0 + t * (b.0 - a.0), a.1 + t * (b.1 - a.1));
    let (p, q) = (at(lo), at(hi));
    let mut area = cross(p, q) / 2.0;
    if lo > 0.0 {
        area += sector(a, p);
    }
    if hi < 1.0 {
        area += sector(q, b);
    }
    area
}

/// Append the great-circle arc `a`–`b`, from `a` up to but not including `b`, split where
/// it runs inside the circle until each piece is straight to within `tol`.
fn push_arc(
    plane: &Plane,
    (a, pa): (V3, P2),
    (b, pb): (V3, P2),
    r: f64,
    tol: f64,
    depth: u32,
    out: &mut Vec<P2>,
) {
    let sum: V3 = std::array::from_fn(|i| a[i] + b[i]);
    let norm = dot(sum, sum).sqrt();
    if depth < 24 && norm > 1e-9 {
        let mid = sum.map(|v| v / norm);
        let pm = plane.project(mid);
        let bend = (pm.0 - (pa.0 + pb.0) / 2.0).hypot(pm.1 - (pa.1 + pb.1) / 2.0);
        // Away from the circle only the angle between the ends matters. An arc strays
        // from its chord by about its midpoint's bend: twice that is a safe bound.
        if bend > tol && inside_interval(pa, pb, r + 2.0 * bend).is_some() {
            push_arc(plane, (a, pa), (mid, pm), r, tol, depth + 1, out);
            push_arc(plane, (mid, pm), (b, pb), r, tol, depth + 1, out);
            return;
        }
    }
    out.push(pa);
}

/// About how many cells a disk of `radius_m` reaches at `res`.
pub(super) fn estimated_cells(grid: GridKind, res: u8, radius_m: f64) -> f64 {
    let cell = grid.area_m2(res);
    let reach = radius_m + cell.sqrt();
    std::f64::consts::PI * reach * reach / cell
}

/// Whether a disk of `radius_m` can be intersected with cells at `res`: it and any cell
/// touching it must keep clear of the antipode, where the projection breaks down.
fn is_supported(grid: GridKind, res: u8, radius_m: f64) -> bool {
    let reach = radius_m / EARTH_RADIUS_M + grid.spec().max_cell_diameter_km(res) / 6371.0;
    reach < 0.95 * std::f64::consts::PI
}

/// The cells of `grid` at `res` that the disk of `radius_m` around (`lat`, `lon`) reaches,
/// with the share of the disk's area in each, into `out` (cleared first) in cell order.
/// Shares sum to 1. Returns `false`, with `out` empty, for a disk too large for the
/// projection (see [`is_supported`]).
pub(super) fn disk_shares(
    grid: GridKind,
    res: u8,
    (lat, lon): (f64, f64),
    radius_m: f64,
    scratch: &mut FootprintScratch,
    out: &mut Vec<(u64, f64)>,
) -> Result<bool> {
    out.clear();
    if !is_supported(grid, res, radius_m) {
        return Ok(false);
    }
    let estimate = estimated_cells(grid, res, radius_m);
    if estimate > MAX_FOOTPRINT_CELLS as f64 {
        return Err(DggsStreamError::InvalidParameter(format!(
            "an accuracy radius of {radius_m} m reaches about {estimate:.0} {} cells at \
             resolution {res}, more than the exact model's limit of {MAX_FOOTPRINT_CELLS}: use a \
             coarser resolution, skip such points with max_accuracy, or use the disk model",
            grid.label()
        )));
    }
    let Some(first) = grid.cell_at(lat, lon, res) else {
        return Ok(true);
    };
    let plane = Plane::at(lat, lon);
    let r = 2.0 * (radius_m / EARTH_RADIUS_M / 2.0).sin();
    let whole = std::f64::consts::PI * r * r;

    scratch.seen.clear();
    scratch.queue.clear();
    scratch.seen.insert(first);
    scratch.queue.push(first);
    let mut total = visit(grid, res, &plane, r, false, scratch, out);
    if (total / whole - 1.0).abs() > AREA_TOLERANCE {
        // Look again from more places: every piece of every edge, and points all over the
        // disk. Cells found before keep their areas.
        let golden = std::f64::consts::PI * (3.0 - 5.0f64.sqrt());
        for k in 0..1024 {
            let q = r * ((f64::from(k) + 0.5) / 1024.0).sqrt();
            let (s, c) = (f64::from(k) * golden).sin_cos();
            let (lat, lon) = plane.unproject((q * c, q * s));
            if let Some(cell) = grid.cell_at(lat, lon, res) {
                scratch.seen.insert(cell);
            }
        }
        out.clear();
        scratch.queue.extend(scratch.seen.iter().copied());
        total = visit(grid, res, &plane, r, true, scratch, out);
    }
    if total.is_nan() || total <= 0.0 {
        // A radius too small for f64 to tell from a point.
        out.clear();
        out.push((first, 1.0));
        return Ok(true);
    }
    if let [only] = out.as_mut_slice() {
        only.1 = 1.0;
        return Ok(true);
    }
    // In cell order first, so the sum does not depend on where the search went.
    out.sort_unstable_by_key(|s| s.0);
    let total: f64 = out.iter().map(|s| s.1).sum();
    for share in out.iter_mut() {
        share.1 /= total;
    }
    Ok(true)
}

/// Take cells off the queue until it is empty, adding each one's area inside the circle to
/// `out` and queueing the neighbors behind its edges inside the circle: one probe per
/// edge (three on A5), or with `thorough` one per piece of an edge as well. Returns the area found.
fn visit(
    grid: GridKind,
    res: u8,
    plane: &Plane,
    r: f64,
    thorough: bool,
    scratch: &mut FootprintScratch,
    out: &mut Vec<(u64, f64)>,
) -> f64 {
    let FootprintScratch {
        queue,
        seen,
        boundary,
        outline,
        edge_of,
    } = scratch;
    let mut total = 0.0;
    while let Some(cell) = queue.pop() {
        let segments = edge_segments(grid, cell, boundary);
        if boundary.len() < 3 {
            continue;
        }
        outline.clear();
        edge_of.clear();
        let point = |i: usize| {
            let (lon, lat) = boundary[i % boundary.len()];
            let v = unit(lon, lat);
            (v, plane.project(v))
        };
        let mut from = point(0);
        for i in 0..boundary.len() {
            let to = point(i + 1);
            push_arc(plane, from, to, r, EDGE_TOLERANCE * r, 0, outline);
            edge_of.resize(outline.len(), (i / segments) as u32);
            from = to;
        }
        let n = outline.len();
        let mut area = 0.0;
        let mut turn = 0.0;
        for i in 0..n {
            let (a, b) = (outline[i], outline[(i + 1) % n]);
            area += wedge(a, b, r);
            // Relative to the first corner, so small cells keep their precision.
            let o = outline[0];
            turn += (a.0 - o.0) * (b.1 - o.1) - (a.1 - o.1) * (b.0 - o.0);
        }
        let area = if turn < 0.0 { -area } else { area };
        if area > 0.0 {
            out.push((cell, area));
            total += area;
        }

        let outward = if turn < 0.0 { -1.0 } else { 1.0 };
        // Queue the cell across the edge at `share` of the way along the piece `a`–`b`
        // between `lo` and `hi`.
        let mut probe = |(a, b, (lo, hi)): (P2, P2, (f64, f64)), share: f64| {
            let t = lo + share * (hi - lo);
            let d = (b.0 - a.0, b.1 - a.1);
            let len = d.0.hypot(d.1);
            let at = (a.0 + t * d.0, a.1 + t * d.1);
            let normal = (outward * d.1 / len, -outward * d.0 / len);
            // Just across the edge; further where the grid's own idea of the edge
            // differs from its vertices by more than that.
            for step in [1e-3, 1e-2, 1e-1, 0.5] {
                let e = step * (hi - lo) * len;
                let (lat, lon) = plane.unproject((at.0 + e * normal.0, at.1 + e * normal.1));
                match grid.cell_at(lat, lon, res) {
                    Some(next) if next != cell => {
                        if seen.insert(next) {
                            queue.push(next);
                        }
                        return;
                    }
                    _ => {}
                }
            }
        };
        // The pieces inside the circle of the edge being walked: the longest, the first and
        // the last.
        type Piece = (P2, P2, (f64, f64));
        let mut longest: Option<(f64, Piece)> = None;
        let mut ends: Option<(Piece, Piece)> = None;
        for i in 0..n {
            let (a, b) = (outline[i], outline[(i + 1) % n]);
            if let Some(part) = inside_interval(a, b, r) {
                let piece = (a, b, part);
                if thorough {
                    probe(piece, 0.5);
                }
                let len = (part.1 - part.0) * (b.0 - a.0).hypot(b.1 - a.1);
                if longest.is_none_or(|l| len > l.0) {
                    longest = Some((len, piece));
                }
                ends = Some((ends.map_or(piece, |e| e.0), piece));
            }
            if i + 1 == n || edge_of[i + 1] != edge_of[i] {
                if let Some((_, piece)) = longest.take() {
                    probe(piece, 0.5);
                }
                // A5's cells do not all meet edge to edge: a vertex of one can lie on
                // another's edge, which then has two neighbors.
                if let Some((first, last)) = ends.take().filter(|_| grid == GridKind::A5) {
                    probe(first, 0.01);
                    probe(last, 0.99);
                }
            }
        }
    }
    total
}

/// The boundary of `cell` as (lon, lat) degrees into `out`, unclosed, with enough points
/// on each edge that great-circle arcs between them follow it. Returns the points per
/// edge.
fn edge_segments(grid: GridKind, cell: u64, out: &mut Vec<P2>) -> usize {
    if grid.spec().edges == EdgeModel::Geodesic {
        grid.dense_boundary_lng_lat(cell, 1, out);
        return 1;
    }
    // How far the middle of an edge lies from the arc between its ends, relative to the
    // edge, falls with the square of the number of points.
    grid.dense_boundary_lng_lat(cell, 2, out);
    let n = out.len();
    let mut bend: f64 = 0.0;
    for i in (0..n).step_by(2) {
        let [a, m, b] = [i, i + 1, (i + 2) % n].map(|k| unit(out[k].0, out[k].1));
        let sum: V3 = std::array::from_fn(|k| a[k] + b[k]);
        let norm = dot(sum, sum).sqrt().max(1e-300);
        let off: V3 = std::array::from_fn(|k| m[k] - sum[k] / norm);
        let chord: V3 = std::array::from_fn(|k| b[k] - a[k]);
        bend = bend.max((dot(off, off) / dot(chord, chord).max(1e-300)).sqrt());
    }
    let segments = ((bend / 1e-7).sqrt().ceil() as usize).clamp(1, 256);
    if segments != 2 {
        grid.dense_boundary_lng_lat(cell, segments, out);
    }
    segments
}

#[cfg(test)]
mod tests {
    use super::super::destination_radians;
    use super::*;

    fn shares(grid: GridKind, res: u8, lat: f64, lon: f64, radius: f64) -> Vec<(u64, f64)> {
        let mut out = Vec::new();
        let mut scratch = FootprintScratch::default();
        assert!(disk_shares(grid, res, (lat, lon), radius, &mut scratch, &mut out).unwrap());
        out
    }

    /// The share of `n` equal-area samples of the disk in each cell.
    fn sampled(
        grid: GridKind,
        res: u8,
        lat: f64,
        lon: f64,
        radius: f64,
        n: u32,
    ) -> std::collections::HashMap<u64, f64> {
        let delta = radius / EARTH_RADIUS_M;
        let golden = std::f64::consts::PI * (3.0 - 5.0f64.sqrt());
        let mut out = std::collections::HashMap::new();
        for k in 0..n {
            // Equal areas on the sphere, not in the tangent plane.
            let q = (f64::from(k) + 0.5) / f64::from(n);
            let d = 2.0 * ((delta / 2.0).sin() * q.sqrt()).asin();
            let (s_lat, s_lon) = destination_radians(lat, lon, d, f64::from(k) * golden);
            let cell = grid.cell_at(s_lat, s_lon, res).unwrap();
            *out.entry(cell).or_insert(0.0) += 1.0 / f64::from(n);
        }
        out
    }

    /// Resolutions whose cells are about as large as a disk of 40 km, and centers with
    /// each difficulty: plain, poles, antimeridian, HEALPix's polar cap, an H3 pentagon.
    const GRIDS: [(GridKind, u8); 4] = [
        (GridKind::H3, 4),
        (GridKind::A5, 7),
        (GridKind::S2, 8),
        (GridKind::Healpix, 8),
    ];
    const CENTERS: [(f64, f64); 9] = [
        (47.3, 8.5),
        (90.0, 0.0),
        (89.9, 137.0),
        (-90.0, 45.0),
        (0.0, 180.0),
        (-17.6, -179.95),
        (41.8103, 44.99),
        (64.7, 10.5362),
        (0.0, 0.0),
    ];

    #[test]
    fn shares_match_dense_sampling_everywhere() {
        for (grid, res) in GRIDS {
            for (lat, lon) in CENTERS {
                for radius in [500.0, 40_000.0, 150_000.0] {
                    let exact = shares(grid, res, lat, lon, radius);
                    let sum: f64 = exact.iter().map(|s| s.1).sum();
                    assert!((sum - 1.0).abs() < 1e-12, "{grid:?} {lat} {lon}: {sum}");
                    let mut want = sampled(grid, res, lat, lon, radius, 200_000);
                    for (cell, share) in &exact {
                        let w = want.remove(cell).unwrap_or(0.0);
                        assert!(
                            (share - w).abs() < 6e-4,
                            "{grid:?} ({lat}, {lon}) r={radius}: {cell:x} {share} vs {w}"
                        );
                    }
                    let missed: f64 = want.values().sum();
                    assert!(missed < 1e-4, "{grid:?} ({lat}, {lon}): missed {want:?}");
                }
            }
        }
    }

    /// The search finds the whole disk by itself, without the wider second look.
    #[test]
    fn areas_add_up_to_the_disk() {
        let mut scratch = FootprintScratch::default();
        let mut state = 7u64;
        let mut next = || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 11) as f64 / (1u64 << 53) as f64
        };
        for i in 0..1500 {
            let (grid, coarse) = GRIDS[i % 4];
            let res = coarse + (i / 4 % 4) as u8;
            let lat = (2.0 * next() - 1.0).asin().to_degrees();
            let lon = 360.0 * next() - 180.0;
            let radius = 10f64.powf(1.0 + 3.7 * next());
            let plane = Plane::at(lat, lon);
            let r = 2.0 * (radius / EARTH_RADIUS_M / 2.0).sin();
            let first = grid.cell_at(lat, lon, res).unwrap();
            scratch.seen.clear();
            scratch.seen.insert(first);
            scratch.queue.push(first);
            let mut out = Vec::new();
            let total = visit(grid, res, &plane, r, false, &mut scratch, &mut out);
            let rel = total / (std::f64::consts::PI * r * r) - 1.0;
            assert!(
                rel.abs() < AREA_TOLERANCE,
                "{grid:?} res {res} ({lat}, {lon}) r={radius}: {rel:e}"
            );
        }
    }

    #[test]
    fn one_cell_takes_the_whole_point_and_limits_are_checked() {
        let cell = GridKind::H3.cell_at(47.3, 8.5, 3).unwrap();
        assert_eq!(shares(GridKind::H3, 3, 47.3, 8.5, 1.0), [(cell, 1.0)]);
        assert_eq!(shares(GridKind::H3, 3, 47.3, 8.5, 1e-12), [(cell, 1.0)]);
        let mut out = vec![(1, 1.0)];
        let mut scratch = FootprintScratch::default();
        let far = disk_shares(GridKind::H3, 0, (0.0, 0.0), 2e7, &mut scratch, &mut out);
        assert!(!far.unwrap() && out.is_empty());
        let err = disk_shares(GridKind::H3, 12, (0.0, 0.0), 5e5, &mut scratch, &mut out);
        assert!(err.unwrap_err().to_string().contains("max_accuracy"));
        // Large disks on the coarsest cells.
        for (grid, _) in GRIDS {
            let exact = shares(grid, 1, 30.0, 20.0, 2e6);
            let want = sampled(grid, 1, 30.0, 20.0, 2e6, 200_000);
            assert_eq!(exact.len(), want.len(), "{grid:?}");
            for (cell, share) in exact {
                assert!((share - want[&cell]).abs() < 6e-4, "{grid:?}");
            }
        }
    }
}
