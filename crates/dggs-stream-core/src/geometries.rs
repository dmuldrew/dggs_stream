//! Polygons to cells by area share: the footprint step that lets any polygon (parcels,
//! census tracts, flood or burn footprints, another grid's cells) feed the same cell
//! aggregation as points.
//!
//! [`polygon_shares`](crate::geometries::polygon_shares) returns each cell a polygon
//! overlaps, with the polygon's area in the cell and the fraction of the polygon's area
//! that is. Fractions sum to exactly 1 over a polygon's cells, so values split by them
//! are conserved: a tract's population split over hexagons adds back up to the tract's
//! population (areal interpolation).
//!
//! # Area model
//!
//! Areas are measured on Lambert's cylindrical equal-area projection of the sphere
//! (`x` = longitude, `y` = sine of latitude), where a region's planar area is its area on
//! the sphere (radius 6,371,008.8 m). Polygon and cell edges are taken as straight lines
//! in that projection, which differs from the lon/lat-planar model of published cell
//! geometry by a sliver along each edge: negligible for cells and polygons much smaller
//! than a continent. A ring that encircles a pole in longitude (a polar cell) is closed
//! along the pole.
//!
//! # How cells are found
//!
//! The cells along the rings are found by sampling points on them, an eighth of a cell
//! apart, and one or two such steps to either side (on the rings as they are clipped:
//! long edges are first split at points on their equal-area lines), and are clipped against the polygon's rings (Sutherland–Hodgman against
//! the cell, split into convex pieces when it is not convex). Every other cell the polygon
//! reaches is wholly inside it, and takes its whole area: those are the cells whose center
//! is inside, from the grid's polygon fill
//! ([`ContainsCentroid`](crate::scalar_ops::ContainmentMode::ContainsCentroid)), less the
//! cells along the rings. The work grows with the polygon's boundary, not its area.
//!
//! The members of a multipolygon are taken as disjoint, as OGC requires: an area two
//! members overlap is counted for each. Longitudes must be continuous along each ring: split a
//! polygon that crosses the antimeridian at ±180°, or give it longitudes beyond ±180°.

use geo_types::{LineString, MultiLineString, MultiPolygon};

use crate::encoding::wkb_reader::{wkb_to_multilinestring, wkb_to_multipolygon};
use crate::grid::GridKind;
use crate::scalar_ops::{grid_polygon_to_cells_into, ContainmentMode, PolygonToCellsError};

/// Mean Earth radius (IUGG), in meters: areas are reported on a sphere of this radius.
const EARTH_RADIUS_M: f64 = 6_371_008.8;

const TAU: f64 = std::f64::consts::TAU;
const PI: f64 = std::f64::consts::PI;

/// A cell's share of a polygon.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CellShare {
    pub cell: u64,
    /// The fraction of the polygon's area in the cell; the fractions of a polygon's cells
    /// sum to 1.
    pub fraction: f64,
    /// The polygon's area in the cell, in square meters.
    pub area_m2: f64,
}

/// A cell's share of a linestring or multilinestring.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LineShare {
    pub cell: u64,
    /// The fraction of the line's length in the cell; the fractions across cells sum to 1.
    pub fraction: f64,
    /// The line length inside the cell, in spherical meters.
    pub length_m: f64,
}

/// The cells `lines` (WGS84 longitude/latitude degrees) crosses at resolution `res` of
/// `grid`, in cell-id order, with the share and length of each. Empty when zero length.
pub fn line_shares(
    grid: GridKind,
    res: u8,
    lines: &MultiLineString<f64>,
) -> Result<Vec<LineShare>, PolygonToCellsError> {
    let mut out = Vec::new();
    line_shares_into(grid, res, lines, &mut Scratch::default(), &mut out)?;
    Ok(out)
}

/// [`line_shares`] of a WKB `LINESTRING` or `MULTILINESTRING`.
pub fn line_shares_wkb(
    grid: GridKind,
    res: u8,
    wkb: &[u8],
) -> Result<Vec<LineShare>, PolygonToCellsError> {
    let lines = wkb_to_multilinestring(wkb).map_err(PolygonToCellsError::InvalidGeometry)?;
    line_shares(grid, res, &lines)
}

/// A point of the equal-area plane: (longitude in radians, sine of latitude).
type Pt = (f64, f64);

/// A ring in the equal-area plane, unclosed, with its bounding box.
struct Ring {
    points: Vec<Pt>,
    /// `[min_x, min_y, max_x, max_y]`.
    bbox: [f64; 4],
}

/// One member polygon: its exterior ring first, then its holes.
struct Part {
    rings: Vec<Ring>,
}

/// The cells `polygon` (WGS84 longitude/latitude degrees) overlaps at resolution `res` of
/// `grid`, in cell-id order, with the share of the polygon's area in each (see the
/// module docs). Empty for a polygon without area.
pub fn polygon_shares(
    grid: GridKind,
    res: u8,
    polygon: &MultiPolygon<f64>,
) -> Result<Vec<CellShare>, PolygonToCellsError> {
    let mut out = Vec::new();
    polygon_shares_into(grid, res, polygon, &mut Scratch::default(), &mut out)?;
    Ok(out)
}

/// [`polygon_shares`] of a WKB `POLYGON` or `MULTIPOLYGON`.
pub fn polygon_shares_wkb(
    grid: GridKind,
    res: u8,
    wkb: &[u8],
) -> Result<Vec<CellShare>, PolygonToCellsError> {
    let polygon = wkb_to_multipolygon(wkb).map_err(PolygonToCellsError::InvalidGeometry)?;
    polygon_shares(grid, res, &polygon)
}

/// Buffers reused across polygons.
#[derive(Default)]
pub(crate) struct Scratch {
    interior: Vec<u64>,
    /// The cells along the rings, sorted, with their rings in the equal-area plane.
    crossed: Vec<(u64, Vec<Pt>)>,
    clip: ClipScratch,
}

/// Buffers for clipping.
#[derive(Default)]
struct ClipScratch {
    a: Vec<Pt>,
    b: Vec<Pt>,
    pieces: Vec<Vec<Pt>>,
}

/// [`line_shares`] into `out` (cleared first), with reusable buffers.
pub(crate) fn line_shares_into(
    grid: GridKind,
    res: u8,
    lines: &MultiLineString<f64>,
    scratch: &mut Scratch,
    out: &mut Vec<LineShare>,
) -> Result<(), PolygonToCellsError> {
    out.clear();
    if res > grid.max_resolution() {
        return Err(PolygonToCellsError::InvalidResolution(i64::from(res)));
    }
    use crate::grid::wrap_lon_180;
    use crate::scalar_ops::POLYGON_TO_CELLS_MAX_CELLS as LIMIT;
    let step = boundary_step_deg(grid, res);
    let mut cell_lengths: rustc_hash::FxHashMap<u64, f64> = Default::default();
    let mut intervals: Vec<(f64, f64, u64)> = Vec::new();
    let mut pending = Vec::new();
    for line in &lines.0 {
        if line
            .0
            .iter()
            .any(|c| !c.x.is_finite() || !(-90.0..=90.0).contains(&c.y))
        {
            return Err(PolygonToCellsError::InvalidGeometry(
                "invalid line coordinate",
            ));
        }
        for edge in line.0.windows(2) {
            let (mut a, mut b) = (edge[0], edge[1]);
            a.x = wrap_lon_180(a.x);
            b.x = a.x + wrap_lon_180(wrap_lon_180(b.x) - a.x);
            pending.push((a, b, 0));
            while let Some((a, b, depth)) = pending.pop() {
                if a == b {
                    continue;
                }
                // The normalized sum of the endpoint unit vectors bisects the
                // minor arc. Rotate longitude so a lies on the prime meridian.
                let (sa, ca) = a.y.to_radians().sin_cos();
                let (sb, cb) = b.y.to_radians().sin_cos();
                let (sd, cd) = (b.x - a.x).to_radians().sin_cos();
                let (x, y, z) = (ca + cb * cd, cb * sd, sa + sb);
                let r = x.hypot(y);
                if r.hypot(z) < 1e-14 {
                    return Err(PolygonToCellsError::InvalidGeometry(
                        "antipodal line endpoints require an intermediate vertex",
                    ));
                }
                let mid = geo_types::Coord {
                    x: a.x + y.atan2(x).to_degrees(),
                    y: z.atan2(r).to_degrees(),
                };
                let bend = ((mid.x - (a.x + b.x) * 0.5) * mid.y.to_radians().cos())
                    .hypot(mid.y - ((sa + sb) * 0.5).asin().to_degrees());
                // Bound both projection error and the number of candidate cells
                // per chord. The stack holds only one branch of the subdivision.
                // Opposite bends can cancel at the midpoint of an arc crossing
                // the equator. Test each half separately in that case.
                let crosses_equator = depth == 0 && sa * sb < 0.0;
                if depth < 40
                    && (crosses_equator
                        || bend > (step / 32.0).min(0.0001)
                        || edge_steps(a, b, step) > 64)
                {
                    pending.push((mid, b, depth + 1));
                    pending.push((a, mid, depth + 1));
                    continue;
                }
                clip_line_chord(
                    grid,
                    res,
                    [a, b],
                    step,
                    scratch,
                    &mut intervals,
                    &mut cell_lengths,
                );
                if cell_lengths.len() > LIMIT {
                    return Err(PolygonToCellsError::TooManyCells {
                        estimate: cell_lengths.len(),
                        limit: LIMIT,
                    });
                }
            }
        }
    }

    let total: f64 = cell_lengths.values().sum();
    if total <= 0.0 {
        return Ok(());
    }
    out.extend(cell_lengths.into_iter().map(|(cell, length_m)| LineShare {
        cell,
        fraction: length_m / total,
        length_m,
    }));
    out.sort_unstable_by_key(|s| s.cell);
    Ok(())
}

fn clip_line_chord(
    grid: GridKind,
    res: u8,
    [a, b]: [geo_types::Coord<f64>; 2],
    step: f64,
    scratch: &mut Scratch,
    intervals: &mut Vec<(f64, f64, u64)>,
    cell_lengths: &mut rustc_hash::FxHashMap<u64, f64>,
) {
    let edge = [a, b];
    sample_chain_cells(
        grid,
        res,
        std::iter::once(edge.as_slice()),
        step,
        &mut scratch.crossed,
    );
    let p0 = (a.x.to_radians(), a.y.to_radians().sin());
    let p1 = (b.x.to_radians(), b.y.to_radians().sin());
    let dp = (p1.0 - p0.0, p1.1 - p0.1);
    let seg_box = [
        p0.0.min(p1.0),
        p0.1.min(p1.1),
        p0.0.max(p1.0),
        p0.1.max(p1.1),
    ];
    intervals.clear();
    for (cell, ring) in &scratch.crossed {
        let origin = ring[0];
        let bounds = bbox(ring);
        if bounds[1] > seg_box[3] || bounds[3] < seg_box[1] {
            continue;
        }
        // Polar rings can span a whole turn. Clip every copy
        // intersecting the chord, including both sides of the seam.
        let first = ((seg_box[0] - bounds[2]) / TAU).ceil() as i32;
        let last = ((seg_box[2] - bounds[0]) / TAU).floor() as i32;
        if first > last {
            continue;
        }
        let local = &mut scratch.clip.a;
        local.clear();
        local.extend(ring.iter().map(|&(x, y)| (x - origin.0, y - origin.1)));
        convex_pieces(local, &mut scratch.clip.pieces);
        for turn in first..=last {
            let shift = f64::from(turn) * TAU;
            for piece in &scratch.clip.pieces {
                if let Some((lo, hi)) =
                    segment_convex_interval(p0, dp, (origin.0 + shift, origin.1), piece)
                {
                    intervals.push((lo, hi, *cell));
                }
            }
        }
    }
    intervals.sort_unstable_by(|x, y| x.0.total_cmp(&y.0).then_with(|| x.2.cmp(&y.2)));

    // Measure cumulative distances from the same origin so subdivision
    // conserves the arc length, even when a chord spans several cells.
    let point = |t: f64| (p0.0 + t * dp.0, (p0.1 + t * dp.1).clamp(-1.0, 1.0).asin());
    let length = spherical_distance_m(p0.0, a.y.to_radians(), p1.0, b.y.to_radians());
    let mut measured = 0.0;
    let mut add = |end: f64, cell: u64| {
        let (lon, lat) = point(end);
        let distance = if end >= 1.0 {
            length
        } else {
            spherical_distance_m(p0.0, a.y.to_radians(), lon, lat).min(length)
        };
        if distance > measured {
            *cell_lengths.entry(cell).or_default() += distance - measured;
            measured = distance;
        }
    };
    let mut covered = 0.0;
    // A sentinel closes any trailing gap between projected cell boundaries.
    for &(lo, hi, cell) in intervals.iter().chain(std::iter::once(&(1.0, 1.0, 0))) {
        if lo > covered + 1e-12 {
            let (lon, lat) = point((lo + covered) * 0.5);
            if let Some(id) = grid.cell_at(
                lat.to_degrees(),
                crate::grid::wrap_lon_180(lon.to_degrees()),
                res,
            ) {
                add(lo, id);
            }
        }
        if hi > lo && hi > covered {
            add(hi, cell);
            covered = hi;
        }
    }
}

/// Spherical haversine distance in meters between two `(lon_rad, lat_rad)` coordinates.
fn spherical_distance_m(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
    let dlat = (lat2 - lat1) * 0.5;
    let dlon = (lon2 - lon1) * 0.5;
    let a = dlat.sin().powi(2) + lat1.cos() * lat2.cos() * dlon.sin().powi(2);
    2.0 * EARTH_RADIUS_M * a.min(1.0).sqrt().asin()
}

/// Parameter interval `[lo, hi] ⊆ [0, 1]` where segment `s(t) = (p0 - at) + t * dp` lies inside
/// convex CCW `clip`.
fn segment_convex_interval(p0: Pt, dp: Pt, at: Pt, clip: &[Pt]) -> Option<(f64, f64)> {
    let m = clip.len();
    if m < 3 {
        return None;
    }
    let s0 = (p0.0 - at.0, p0.1 - at.1);
    let mut t_enter = 0.0f64;
    let mut t_exit = 1.0f64;
    for e in 0..m {
        let (p, q) = (clip[e], clip[(e + 1) % m]);
        let (ex, ey) = (q.0 - p.0, q.1 - p.1);
        let num = ex * (s0.1 - p.1) - ey * (s0.0 - p.0);
        let den = ex * dp.1 - ey * dp.0;
        if den.abs() <= 1e-18 {
            if num < -1e-12 {
                return None;
            }
        } else if den > 0.0 {
            t_enter = t_enter.max(-num / den);
        } else {
            t_exit = t_exit.min(-num / den);
        }
        if t_enter >= t_exit - 1e-12 {
            return None;
        }
    }
    (t_exit > t_enter + 1e-12).then_some((t_enter, t_exit))
}

/// [`polygon_shares`] into `out` (cleared first), with reusable buffers.
pub(crate) fn polygon_shares_into(
    grid: GridKind,
    res: u8,
    polygon: &MultiPolygon<f64>,
    scratch: &mut Scratch,
    out: &mut Vec<CellShare>,
) -> Result<(), PolygonToCellsError> {
    out.clear();
    let parts = prepare(polygon)?;
    if parts.is_empty() {
        return Ok(());
    }
    let step = boundary_step_deg(grid, res);
    // The rings as they are clipped, straight in the equal-area plane, with points added
    // until the edges between them drawn straight in longitude and latitude (as the fill
    // and the boundary samples draw them) stray from those lines by a quarter of a step:
    // well within the band of samples beside each ring.
    let rings = on_clip_edges(polygon, step / 4.0);
    // The cells whose center is inside: wholly inside, unless the rings pass through
    // them. Long edges are split first, so the fill's model of an edge (a great-circle arc
    // on A5) agrees with the straight one to well within a cell. The fill also refuses a
    // polygon of too many cells before its rings are sampled.
    grid_polygon_to_cells_into(
        grid,
        densified(&rings, fill_step_deg(step)),
        res,
        ContainmentMode::ContainsCentroid,
        &mut scratch.interior,
    )?;
    // The cells the rings pass through, and those beside them: always clipped. Sampling
    // beside the rings catches the cells a ring only clips a corner of, and on A5, whose
    // cell edges are curved, those its straight-edged cells overlap a ring in.
    boundary_cells(grid, res, &rings, step, &mut scratch.crossed);
    let crossed = &scratch.crossed;
    let along = |cell: &u64| crossed.binary_search_by_key(cell, |c| c.0).is_ok();
    scratch.interior.retain(|cell| !along(cell));
    let mut total = 0.0;
    let mut push = |cell: u64, area: f64| {
        total += area;
        out.push(CellShare {
            cell,
            fraction: area,
            area_m2: area * EARTH_RADIUS_M * EARTH_RADIUS_M,
        });
    };
    for (cell, ring) in &scratch.crossed {
        let area = clipped_area(&parts, ring, &mut scratch.clip);
        // Clipping a cell beside a ring can leave rounding noise, not area.
        if area > 1e-12 * signed_area(ring, ring[0]) && area.is_finite() {
            push(*cell, area);
        }
    }
    let mut boundary = [(0.0, 0.0); 10];
    for &cell in &scratch.interior {
        let n = grid.boundary_lng_lat(cell, &mut boundary);
        if let Some(ring) = cell_ring(&boundary[..n]) {
            push(cell, signed_area(&ring, ring[0]));
        }
    }
    out.sort_unstable_by_key(|s| s.cell);
    // A sum of positive areas: zero only when no cell holds any of the polygon.
    if total <= 0.0 {
        out.clear();
        return Ok(());
    }
    for share in out.iter_mut() {
        share.fraction /= total;
    }
    Ok(())
}

/// An eighth of the largest cell diameter of `grid` at `res`, in degrees of arc.
fn boundary_step_deg(grid: GridKind, res: u8) -> f64 {
    grid.spec().max_cell_diameter_km(res) / 8.0 / 111.195
}

/// The longest edge the polygon fill is given when cells are sampled every `step`
/// degrees of arc, as (degrees of arc, degrees of longitude): an edge within both strays
/// from its straight version in another model of edges (lon/lat-planar, great-circle) by
/// a small part of `step`. Near a pole, a short arc can span many degrees of longitude,
/// over which a great circle bends far from a parallel: hence the second bound.
fn fill_step_deg(step: f64) -> (f64, f64) {
    let rad = step.to_radians();
    (
        rad.sqrt().to_degrees().max(step),
        (2.0 * rad).sqrt().to_degrees().max(step),
    )
}

/// Pieces to split the edge `a`–`b` into so each spans at most `step` degrees of arc
/// east–west and north–south, measuring longitude at the latitude nearest the equator.
fn edge_steps(a: geo_types::Coord<f64>, b: geo_types::Coord<f64>, step: f64) -> usize {
    let equatorward = if a.y.signum() != b.y.signum() {
        0.0
    } else {
        a.y.abs().min(b.y.abs())
    };
    let east = (b.x - a.x).abs() * equatorward.to_radians().cos();
    let span = east.max((b.y - a.y).abs());
    ((span / step).ceil() as usize).clamp(1, 1 << 20)
}

/// `polygon` with points added on its edges as they are clipped (straight in the
/// equal-area plane), until the edge drawn straight in longitude and latitude between
/// neighboring points strays from the clipped one by at most `tol` degrees of latitude.
/// The bend grows with the square of an edge's length and with latitude, so short edges
/// (most) are kept as they are.
fn on_clip_edges(polygon: &MultiPolygon<f64>, tol: f64) -> MultiPolygon<f64> {
    let ring = |line: &LineString<f64>| {
        let mut out = Vec::with_capacity(line.0.len());
        for edge in line.0.windows(2) {
            let (a, b) = (edge[0], edge[1]);
            out.push(a);
            split_onto_clip_edge(a, b, tol, 0, &mut out);
        }
        out.extend(line.0.last().copied());
        LineString(out)
    };
    MultiPolygon(
        polygon
            .0
            .iter()
            .map(|p| {
                geo_types::Polygon::new(
                    ring(p.exterior()),
                    p.interiors().iter().map(ring).collect(),
                )
            })
            .collect(),
    )
}

/// Pushes the points strictly between `a` and `b` that [`on_clip_edges`] adds, in order.
/// Halving the edge in its equal-area parameter halves its longitude as well, so the
/// clipped edge's midpoint and the longitude–latitude chord's are at the same longitude.
fn split_onto_clip_edge(
    a: geo_types::Coord<f64>,
    b: geo_types::Coord<f64>,
    tol: f64,
    depth: u32,
    out: &mut Vec<geo_types::Coord<f64>>,
) {
    let sine = (a.y.to_radians().sin() + b.y.to_radians().sin()) / 2.0;
    let mid = geo_types::Coord {
        x: (a.x + b.x) / 2.0,
        y: sine.clamp(-1.0, 1.0).asin().to_degrees(),
    };
    // The depth bound only stops runaway splitting of non-finite input, which the fill
    // refuses anyway: the bend shrinks with the square of a piece's length.
    let bend = (mid.y - (a.y + b.y) / 2.0).abs();
    if depth >= 40 || bend.is_nan() || bend <= tol {
        return;
    }
    split_onto_clip_edge(a, mid, tol, depth + 1, out);
    out.push(mid);
    split_onto_clip_edge(mid, b, tol, depth + 1, out);
}

/// `polygon` with points added along its edges, so no edge spans more than `arc` degrees
/// of arc east–west or north–south, or more than `lon` degrees of longitude.
fn densified(polygon: &MultiPolygon<f64>, (arc, lon): (f64, f64)) -> MultiPolygon<f64> {
    let ring = |line: &LineString<f64>| {
        let mut out = Vec::with_capacity(line.0.len());
        for edge in line.0.windows(2) {
            let (a, b) = (edge[0], edge[1]);
            let east = ((b.x - a.x).abs() / lon).ceil() as usize;
            let steps = edge_steps(a, b, arc).max(east.min(1 << 20));
            out.extend((0..steps).map(|k| a + (b - a) * (k as f64 / steps as f64)));
        }
        out.extend(line.0.last().copied());
        LineString(out)
    };
    MultiPolygon(
        polygon
            .0
            .iter()
            .map(|p| {
                geo_types::Polygon::new(
                    ring(p.exterior()),
                    p.interiors().iter().map(ring).collect(),
                )
            })
            .collect(),
    )
}

/// The cells of `grid` at `res` along `polygon`'s rings, sorted by cell into `out` with
/// their rings ([`cell_ring`]): the cells holding points sampled every `step` degrees of
/// arc along each ring, or one or two steps from them across the ring.
fn boundary_cells(
    grid: GridKind,
    res: u8,
    polygon: &MultiPolygon<f64>,
    step: f64,
    out: &mut Vec<(u64, Vec<Pt>)>,
) {
    let rings = polygon
        .0
        .iter()
        .flat_map(|p| std::iter::once(p.exterior()).chain(p.interiors()))
        .map(|ring| ring.0.as_slice());
    sample_chain_cells(grid, res, rings, step, out);
}

fn sample_chain_cells<'a>(
    grid: GridKind,
    res: u8,
    chains: impl Iterator<Item = &'a [geo_types::Coord<f64>]>,
    step: f64,
    out: &mut Vec<(u64, Vec<Pt>)>,
) {
    out.clear();
    // Neighboring samples mostly fall in the same few cells: test the cells found last
    // before looking a point up.
    let mut recent = RecentCells::default();
    let mut boundary = [(0.0, 0.0); 10];
    for ring in chains {
        for edge in ring.windows(2) {
            let (a, b) = (edge[0], edge[1]);
            let steps = edge_steps(a, b, step);
            // The unit normal of the edge, in local degrees of arc.
            let mid_cos = ((a.y + b.y) / 2.0).to_radians().cos().max(0.01);
            let (ex, ey) = ((b.x - a.x) * mid_cos, b.y - a.y);
            let len = ex.hypot(ey);
            let (nx, ny) = if len > 0.0 {
                (-ey / len, ex / len)
            } else {
                (0.0, 0.0)
            };
            for k in 0..=steps {
                let t = k as f64 / steps as f64;
                let (lon, lat) = (a.x + t * (b.x - a.x), a.y + t * (b.y - a.y));
                let cos = lat.to_radians().cos().max(0.01);
                for d in [0.0, step, -step, 2.0 * step, -2.0 * step] {
                    let lat = (lat + ny * d).clamp(-90.0, 90.0);
                    let lon = lon + nx * d / cos;
                    let p = (lon.to_radians(), lat.to_radians().sin());
                    if recent.holds(p) {
                        continue;
                    }
                    let Some(cell) = grid.cell_at(lat, crate::grid::wrap_lon_180(lon), res) else {
                        continue;
                    };
                    let n = grid.boundary_lng_lat(cell, &mut boundary);
                    if let Some(ring) = cell_ring(&boundary[..n]) {
                        recent.add(&ring);
                        out.push((cell, ring));
                    }
                }
            }
        }
    }
    out.sort_unstable_by_key(|c| c.0);
    out.dedup_by_key(|c| c.0);
}

/// The last few cells found along a ring, with their rings and bounding boxes.
#[derive(Default)]
struct RecentCells {
    cells: Vec<(Vec<Pt>, [f64; 4])>,
    next: usize,
}

impl RecentCells {
    const LEN: usize = 8;

    /// Whether `p` lies in one of the recent cells (a full turn of longitude apart from
    /// it, or not).
    fn holds(&self, p: Pt) -> bool {
        self.cells.iter().any(|(ring, bbox)| {
            let centre = (bbox[0] + bbox[2]) / 2.0;
            let x = p.0 - ((p.0 - centre) / TAU).round() * TAU;
            overlaps(&[x, p.1, x, p.1], bbox) && contains(ring, (x, p.1))
        })
    }

    fn add(&mut self, ring: &[Pt]) {
        let entry = (ring.to_vec(), bbox(ring));
        if self.cells.len() < Self::LEN {
            self.cells.push(entry);
        } else {
            self.cells[self.next] = entry;
        }
        self.next = (self.next + 1) % Self::LEN;
    }
}

/// Whether `p` lies inside `ring` (even–odd rule).
fn contains(ring: &[Pt], p: Pt) -> bool {
    let n = ring.len();
    let mut inside = false;
    let mut j = n - 1;
    for i in 0..n {
        let (a, b) = (ring[i], ring[j]);
        if (a.1 > p.1) != (b.1 > p.1) && p.0 < (b.0 - a.0) * (p.1 - a.1) / (b.1 - a.1) + a.0 {
            inside = !inside;
        }
        j = i;
    }
    inside
}

/// The polygon's rings in the equal-area plane, without closing points; rings with fewer
/// than three distinct points are dropped, and a member without an exterior is.
fn prepare(polygon: &MultiPolygon<f64>) -> Result<Vec<Part>, PolygonToCellsError> {
    let ring = |line: &LineString<f64>| -> Result<Option<Ring>, PolygonToCellsError> {
        let mut points: Vec<Pt> = Vec::with_capacity(line.0.len());
        for c in &line.0 {
            if !c.x.is_finite() || !(-90.0..=90.0).contains(&c.y) {
                return Err(PolygonToCellsError::InvalidGeometry(
                    "coordinates must be finite longitudes and latitudes within ±90°",
                ));
            }
            let p = (c.x.to_radians(), c.y.to_radians().sin());
            if points.last() != Some(&p) {
                points.push(p);
            }
        }
        if points.len() > 1 && points.first() == points.last() {
            points.pop();
        }
        if points.len() < 3 {
            return Ok(None);
        }
        let bbox = bbox(&points);
        Ok(Some(Ring { points, bbox }))
    };
    let mut parts = Vec::new();
    for member in &polygon.0 {
        let Some(exterior) = ring(member.exterior())? else {
            continue;
        };
        let mut rings = vec![exterior];
        for hole in member.interiors() {
            rings.extend(ring(hole)?);
        }
        parts.push(Part { rings });
    }
    Ok(parts)
}

fn bbox(points: &[Pt]) -> [f64; 4] {
    points.iter().fold(
        [
            f64::INFINITY,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NEG_INFINITY,
        ],
        |[x0, y0, x1, y1], &(x, y)| [x0.min(x), y0.min(y), x1.max(x), y1.max(y)],
    )
}

/// A cell's boundary (`(lng, lat)` degrees) as a counter-clockwise ring in the equal-area
/// plane, with longitudes unwrapped to be continuous; a ring encircling a pole is closed
/// along it. `None` for a degenerate boundary.
pub(crate) fn cell_ring(boundary: &[(f64, f64)]) -> Option<Vec<Pt>> {
    if boundary.len() < 3 {
        return None;
    }
    let mut ring: Vec<Pt> = Vec::with_capacity(boundary.len() + 3);
    for &(lng, lat) in boundary {
        let mut x = lng.to_radians();
        if let Some(&(prev, _)) = ring.last() {
            while x - prev > PI {
                x -= TAU;
            }
            while x - prev < -PI {
                x += TAU;
            }
        }
        ring.push((x, lat.to_radians().sin()));
    }
    // The closing edge, unwrapped like the others: around a pole, the ring's longitudes
    // advance by a full turn.
    let (first, last) = (ring[0], ring[ring.len() - 1]);
    let mut close = first.0 - last.0;
    while close > PI {
        close -= TAU;
    }
    while close < -PI {
        close += TAU;
    }
    let turn = last.0 + close - first.0;
    if turn.abs() > PI {
        // Encircles a pole: close the ring along the pole the cell is nearer.
        let pole = if ring.iter().map(|p| p.1).sum::<f64>() >= 0.0 {
            1.0
        } else {
            -1.0
        };
        let end = first.0 + turn;
        ring.push((end, first.1));
        ring.push((end, pole));
        ring.push((first.0, pole));
    }
    if signed_area(&ring, ring[0]) < 0.0 {
        ring.reverse();
    }
    Some(ring)
}

/// The shoelace area of `ring`, positive when counter-clockwise, computed relative to
/// `origin` so that small rings keep their precision far from (0, 0).
fn signed_area(ring: &[Pt], origin: Pt) -> f64 {
    let n = ring.len();
    let mut twice = 0.0;
    for i in 0..n {
        let (ax, ay) = (ring[i].0 - origin.0, ring[i].1 - origin.1);
        let (bx, by) = (
            ring[(i + 1) % n].0 - origin.0,
            ring[(i + 1) % n].1 - origin.1,
        );
        twice += ax * by - bx * ay;
    }
    twice / 2.0
}

/// The area of `parts` inside the counter-clockwise cell `ring`: each member's exterior
/// less its holes, summed over the copies of the cell a full turn of longitude apart that
/// the member reaches.
fn clipped_area(parts: &[Part], ring: &[Pt], scratch: &mut ClipScratch) -> f64 {
    let origin = ring[0];
    let local: Vec<Pt> = ring
        .iter()
        .map(|&(x, y)| (x - origin.0, y - origin.1))
        .collect();
    convex_pieces(&local, &mut scratch.pieces);
    let cell_box = bbox(ring);
    let mut area = 0.0;
    for part in parts {
        let reach = part.rings[0].bbox;
        for turns in -2..=2 {
            let shift = f64::from(turns) * TAU;
            let shifted = [
                cell_box[0] + shift,
                cell_box[1],
                cell_box[2] + shift,
                cell_box[3],
            ];
            if !overlaps(&reach, &shifted) {
                continue;
            }
            let at = (origin.0 + shift, origin.1);
            let mut member = 0.0;
            for (i, r) in part.rings.iter().enumerate() {
                if !overlaps(&r.bbox, &shifted) {
                    continue;
                }
                let mut inside = 0.0;
                for piece in &scratch.pieces {
                    inside += clip_convex(&r.points, at, piece, &mut scratch.a, &mut scratch.b);
                }
                // Each ring's clipped area has its orientation's sign; take magnitudes so
                // holes subtract whichever way the input winds them.
                if i == 0 {
                    member += inside.abs();
                } else {
                    member -= inside.abs();
                }
            }
            area += member.max(0.0);
        }
    }
    area
}

fn overlaps(a: &[f64; 4], b: &[f64; 4]) -> bool {
    a[0] <= b[2] && b[0] <= a[2] && a[1] <= b[3] && b[1] <= a[3]
}

/// `ring` (counter-clockwise) split into convex counter-clockwise pieces: itself when
/// convex, else triangles by ear clipping.
fn convex_pieces(ring: &[Pt], out: &mut Vec<Vec<Pt>>) {
    out.clear();
    let n = ring.len();
    let turn = |a: Pt, b: Pt, c: Pt| (b.0 - a.0) * (c.1 - a.1) - (b.1 - a.1) * (c.0 - a.0);
    let scale = bbox(ring);
    let eps = 1e-12 * ((scale[2] - scale[0]) * (scale[3] - scale[1])).max(f64::MIN_POSITIVE);
    if (0..n).all(|i| turn(ring[i], ring[(i + 1) % n], ring[(i + 2) % n]) >= -eps) {
        out.push(ring.to_vec());
        return;
    }
    let mut idx: Vec<usize> = (0..n).collect();
    while idx.len() > 3 {
        let m = idx.len();
        let ear = (0..m).find(|&k| {
            let (a, b, c) = (
                ring[idx[(k + m - 1) % m]],
                ring[idx[k]],
                ring[idx[(k + 1) % m]],
            );
            turn(a, b, c) > eps
                && idx.iter().all(|&j| {
                    let p = ring[j];
                    p == a
                        || p == b
                        || p == c
                        || !(turn(a, b, p) >= 0.0 && turn(b, c, p) >= 0.0 && turn(c, a, p) >= 0.0)
                })
        });
        // A ring without an ear is degenerate (collinear points): drop a middle point.
        let k = ear.unwrap_or(0);
        if ear.is_some() {
            out.push(vec![
                ring[idx[(k + m - 1) % m]],
                ring[idx[k]],
                ring[idx[(k + 1) % m]],
            ]);
        }
        idx.remove(k);
    }
    let tri = [ring[idx[0]], ring[idx[1]], ring[idx[2]]];
    if turn(tri[0], tri[1], tri[2]) > eps {
        out.push(tri.to_vec());
    }
}

/// The signed area of `subject` (translated by `-origin`) inside the convex
/// counter-clockwise `clip`, by Sutherland–Hodgman: exact for any simple subject, since
/// the degenerate edges clipping a concave subject leaves enclose no area.
fn clip_convex(subject: &[Pt], origin: Pt, clip: &[Pt], a: &mut Vec<Pt>, b: &mut Vec<Pt>) -> f64 {
    a.clear();
    a.extend(subject.iter().map(|&(x, y)| (x - origin.0, y - origin.1)));
    let m = clip.len();
    for e in 0..m {
        if a.is_empty() {
            return 0.0;
        }
        let (p, q) = (clip[e], clip[(e + 1) % m]);
        let (ex, ey) = (q.0 - p.0, q.1 - p.1);
        let side = |v: Pt| ex * (v.1 - p.1) - ey * (v.0 - p.0);
        b.clear();
        let mut prev = a[a.len() - 1];
        let mut prev_side = side(prev);
        for &cur in a.iter() {
            let cur_side = side(cur);
            if (cur_side >= 0.0) != (prev_side >= 0.0) {
                let t = prev_side / (prev_side - cur_side);
                b.push((prev.0 + t * (cur.0 - prev.0), prev.1 + t * (cur.1 - prev.1)));
            }
            if cur_side >= 0.0 {
                b.push(cur);
            }
            prev = cur;
            prev_side = cur_side;
        }
        std::mem::swap(a, b);
    }
    if a.len() < 3 {
        return 0.0;
    }
    signed_area(a, (0.0, 0.0))
}

#[cfg(test)]
mod tests {
    use super::*;
    use geo_types::{polygon, Coord, Polygon};

    const GRIDS: [GridKind; 4] = [GridKind::H3, GridKind::A5, GridKind::S2, GridKind::Healpix];

    /// A resolution of `grid` with cells of about `km` across.
    fn res_near(grid: GridKind, km: f64) -> u8 {
        (0..=grid.max_resolution())
            .min_by(|&a, &b| {
                let d = |r| (grid.spec().max_cell_diameter_km(r) / km).ln().abs();
                d(a).total_cmp(&d(b))
            })
            .unwrap()
    }

    fn rect(w: f64, s: f64, e: f64, n: f64) -> Polygon<f64> {
        polygon![(x: w, y: s), (x: e, y: s), (x: e, y: n), (x: w, y: n), (x: w, y: s)]
    }

    /// The equal-area-plane area of a lon/lat rectangle, in square meters.
    fn rect_area(w: f64, s: f64, e: f64, n: f64) -> f64 {
        (e - w).to_radians()
            * (n.to_radians().sin() - s.to_radians().sin())
            * EARTH_RADIUS_M
            * EARTH_RADIUS_M
    }

    fn total(shares: &[CellShare]) -> (f64, f64) {
        shares
            .iter()
            .fold((0.0, 0.0), |(f, a), s| (f + s.fraction, a + s.area_m2))
    }

    fn assert_close(got: f64, want: f64, rel: f64, what: &str) {
        assert!(
            (got - want).abs() <= rel * want.abs(),
            "{what}: got {got}, want {want} (rel {})",
            (got - want).abs() / want.abs()
        );
    }

    #[test]
    fn a_rectangle_is_split_by_area_and_conserved() {
        let (w, s, e, n) = (2.0, 48.0, 2.6, 48.4);
        let p = MultiPolygon(vec![rect(w, s, e, n)]);
        for grid in GRIDS {
            let res = res_near(grid, 5.0);
            let shares = polygon_shares(grid, res, &p).unwrap();
            assert!(shares.len() > 10, "{grid:?}: {} cells", shares.len());
            assert!(shares.windows(2).all(|w| w[0].cell < w[1].cell));
            let (fractions, area) = total(&shares);
            assert_close(fractions, 1.0, 1e-12, "fractions");
            assert_close(area, rect_area(w, s, e, n), 1e-9, "area");
            assert!(shares.iter().all(|s| s.fraction > 0.0 && s.fraction <= 1.0));
        }
    }

    #[test]
    fn long_diagonal_edges_are_found_where_they_are_clipped() {
        // An edge from (0°, 49°) to (2°, 51°) is straight in the equal-area plane, so at
        // its midpoint it runs about 0.0104° south of 50°, twice a cell of ~600 m.
        // Thin bands on either side of it: if the cells were found along the edge drawn
        // in longitude and latitude, the band would be missed or credited whole.
        let d = 0.012;
        let above = polygon![
            (x: 0.0, y: 49.0), (x: 2.0, y: 51.0), (x: 2.0, y: 51.0 + d), (x: 0.0, y: 49.0 + d),
            (x: 0.0, y: 49.0)
        ];
        let below = polygon![
            (x: 0.0, y: 49.0 - d), (x: 2.0, y: 51.0 - d), (x: 2.0, y: 51.0), (x: 0.0, y: 49.0),
            (x: 0.0, y: 49.0 - d)
        ];
        for band in [above, below] {
            let p = MultiPolygon(vec![band]);
            let parts = prepare(&p).unwrap();
            let ring = &parts[0].rings[0].points;
            let want = signed_area(ring, ring[0]).abs() * EARTH_RADIUS_M * EARTH_RADIUS_M;
            for grid in GRIDS {
                let res = res_near(grid, 0.6);
                let shares = polygon_shares(grid, res, &p).unwrap();
                assert_close(total(&shares).1, want, 1e-9, &format!("{grid:?} area"));
                // Every share is its cell's clipped area: none is credited whole.
                let mut scratch = ClipScratch::default();
                let mut boundary = [(0.0, 0.0); 10];
                for s in &shares {
                    let n = grid.boundary_lng_lat(s.cell, &mut boundary);
                    let ring = cell_ring(&boundary[..n]).unwrap();
                    let clipped = clipped_area(&parts, &ring, &mut scratch);
                    assert_close(
                        clipped * EARTH_RADIUS_M * EARTH_RADIUS_M,
                        s.area_m2,
                        1e-6,
                        &format!("{grid:?} cell"),
                    );
                }
            }
        }
    }

    #[test]
    fn a_one_degree_box_at_the_equator_has_its_known_area() {
        let p = MultiPolygon(vec![rect(10.0, 0.0, 11.0, 1.0)]);
        let shares = polygon_shares(GridKind::H3, 5, &p).unwrap();
        // 12,364 km² on the authalic-radius sphere.
        assert_close(total(&shares).1, 1.2364e10, 1e-3, "area");
    }

    #[test]
    fn interior_cells_take_their_whole_clipped_area() {
        // Every candidate clipped, as the shortcut must reproduce.
        let p = MultiPolygon(vec![rect(-74.1, 40.6, -73.8, 40.9)]);
        for grid in GRIDS {
            let res = res_near(grid, 3.0);
            let shares = polygon_shares(grid, res, &p).unwrap();
            let parts = prepare(&p).unwrap();
            let mut scratch = ClipScratch::default();
            let mut boundary = [(0.0, 0.0); 10];
            let brute: f64 = shares
                .iter()
                .map(|s| {
                    let n = grid.boundary_lng_lat(s.cell, &mut boundary);
                    let ring = cell_ring(&boundary[..n]).unwrap();
                    let clipped = clipped_area(&parts, &ring, &mut scratch);
                    assert_close(
                        clipped * EARTH_RADIUS_M * EARTH_RADIUS_M,
                        s.area_m2,
                        1e-6,
                        "cell",
                    );
                    clipped
                })
                .sum();
            assert!(brute > 0.0);
        }
    }

    #[test]
    fn a_polygon_inside_one_cell_is_all_in_that_cell() {
        let (lon, lat) = (13.4, 52.5);
        for grid in GRIDS {
            let res = res_near(grid, 50.0);
            let cell = grid.cell_at(lat, lon, res).unwrap();
            let d = 0.001;
            let p = MultiPolygon(vec![rect(lon - d, lat - d, lon + d, lat + d)]);
            let shares = polygon_shares(grid, res, &p).unwrap();
            assert_eq!(shares.len(), 1, "{grid:?}");
            assert_eq!(shares[0].cell, cell);
            assert_eq!(shares[0].fraction, 1.0);
            assert_close(
                shares[0].area_m2,
                rect_area(lon - d, lat - d, lon + d, lat + d),
                1e-6,
                "area",
            );
        }
    }

    #[test]
    fn a_cell_covers_itself_and_splits_over_nested_children() {
        let mut boundary = [(0.0, 0.0); 10];
        for grid in GRIDS {
            let res = res_near(grid, 20.0);
            let cell = grid.cell_at(-33.9, 151.2, res).unwrap();
            let n = grid.boundary_lng_lat(cell, &mut boundary);
            let mut coords: Vec<Coord<f64>> =
                boundary[..n].iter().map(|&(x, y)| Coord { x, y }).collect();
            coords.push(coords[0]);
            let p = MultiPolygon(vec![Polygon::new(LineString(coords), vec![])]);
            let own = polygon_shares(grid, res, &p).unwrap();
            let main = own.iter().find(|s| s.cell == cell).unwrap();
            // The cell's own edges in the equal-area model differ from lon/lat-planar
            // neighbors' by slivers.
            assert!(main.fraction > 0.995, "{grid:?}: {}", main.fraction);
            let children = polygon_shares(grid, res + 1, &p).unwrap();
            assert_close(total(&children).0, 1.0, 1e-12, "fractions");
            if matches!(grid, GridKind::S2 | GridKind::Healpix) {
                // Children nest exactly: each holds its own area, and nothing leaks.
                let mut kids = Vec::new();
                grid.children_into(cell, res + 1, &mut kids);
                let inside: f64 = children
                    .iter()
                    .filter(|s| kids.contains(&s.cell))
                    .map(|s| s.fraction)
                    .sum();
                assert!(inside > 0.999, "{grid:?}: {inside}");
            }
        }
    }

    #[test]
    fn holes_are_subtracted_whichever_way_they_wind() {
        let outer = rect(5.0, 45.0, 6.0, 46.0);
        let hole = rect(5.25, 45.25, 5.75, 45.75);
        let want = rect_area(5.0, 45.0, 6.0, 46.0) - rect_area(5.25, 45.25, 5.75, 45.75);
        let mut reversed = hole.exterior().clone();
        reversed.0.reverse();
        for hole_ring in [hole.exterior().clone(), reversed] {
            let p = MultiPolygon(vec![Polygon::new(
                outer.exterior().clone(),
                vec![hole_ring],
            )]);
            for grid in GRIDS {
                let shares = polygon_shares(grid, res_near(grid, 10.0), &p).unwrap();
                assert_close(total(&shares).1, want, 1e-9, "area");
                assert_close(total(&shares).0, 1.0, 1e-12, "fractions");
            }
        }
    }

    #[test]
    fn polygons_split_at_the_antimeridian_and_near_the_poles() {
        let split = MultiPolygon(vec![
            rect(179.5, -17.0, 180.0, -16.5),
            rect(-180.0, -17.0, -179.5, -16.5),
        ]);
        let polar = MultiPolygon(vec![rect(-30.0, 87.0, 30.0, 89.5)]);
        for grid in GRIDS {
            let res = res_near(grid, 10.0);
            let shares = polygon_shares(grid, res, &split).unwrap();
            assert_close(
                total(&shares).1,
                2.0 * rect_area(179.5, -17.0, 180.0, -16.5),
                1e-9,
                "antimeridian area",
            );
            let shares = polygon_shares(grid, res, &polar).unwrap();
            assert_close(
                total(&shares).1,
                rect_area(-30.0, 87.0, 30.0, 89.5),
                1e-9,
                "polar area",
            );
            assert_close(total(&shares).0, 1.0, 1e-12, "polar fractions");
        }
    }

    #[test]
    fn a_ring_around_a_pole_closes_along_it() {
        // An octagon around the north pole, as a polar cell's boundary is.
        let boundary: Vec<(f64, f64)> = (0..8).map(|i| (-180.0 + 45.0 * i as f64, 85.0)).collect();
        let ring = cell_ring(&boundary).unwrap();
        let area = signed_area(&ring, ring[0]);
        // The cap above a polygon close to the 85° circle.
        let cap = TAU * (1.0 - 85f64.to_radians().sin());
        assert_close(area, cap, 1e-12, "cap");
    }

    #[test]
    fn every_cell_of_a_resolution_tiles_the_sphere() {
        // Polar cells close along their pole, and cells crossing the antimeridian unwrap.
        let mut boundary = [(0.0, 0.0); 10];
        for grid in GRIDS {
            let mut base = Vec::new();
            grid.base_cells_into(&mut base);
            let res = grid.resolution(base[0]).unwrap() + 2;
            let mut total = 0.0;
            for &parent in &base {
                let mut cells = Vec::new();
                grid.children_into(parent, res, &mut cells);
                for cell in cells {
                    let n = grid.boundary_lng_lat(cell, &mut boundary);
                    let ring = cell_ring(&boundary[..n]).unwrap();
                    let area = signed_area(&ring, ring[0]);
                    assert!(area > 0.0, "{grid:?} {cell:x}");
                    total += area;
                }
            }
            assert_close(total, 2.0 * TAU, 1e-12, "sphere");
        }
    }

    #[test]
    fn concave_cells_are_clipped_by_convex_pieces() {
        // An L-shaped clip ring and a square subject over its notch.
        let ring = vec![
            (0.0, 0.0),
            (2.0, 0.0),
            (2.0, 1.0),
            (1.0, 1.0),
            (1.0, 2.0),
            (0.0, 2.0),
        ];
        let mut pieces = Vec::new();
        convex_pieces(&ring, &mut pieces);
        assert!(pieces.len() > 1);
        let subject = [(0.5, 0.5), (1.5, 0.5), (1.5, 1.5), (0.5, 1.5)];
        let (mut a, mut b) = (Vec::new(), Vec::new());
        let area: f64 = pieces
            .iter()
            .map(|p| clip_convex(&subject, (0.0, 0.0), p, &mut a, &mut b))
            .sum();
        assert_close(area, 0.75, 1e-12, "L ∩ square");
    }

    #[test]
    fn empty_degenerate_and_invalid_polygons() {
        let grid = GridKind::H3;
        assert!(polygon_shares(grid, 7, &MultiPolygon(vec![]))
            .unwrap()
            .is_empty());
        let line = polygon![(x: 1.0, y: 1.0), (x: 2.0, y: 2.0), (x: 1.0, y: 1.0)];
        assert!(polygon_shares(grid, 7, &MultiPolygon(vec![line]))
            .unwrap()
            .is_empty());
        let bad = polygon![(x: 1.0, y: 1.0), (x: 2.0, y: 95.0), (x: 2.0, y: 1.0), (x: 1.0, y: 1.0)];
        assert!(matches!(
            polygon_shares(grid, 7, &MultiPolygon(vec![bad])),
            Err(PolygonToCellsError::InvalidGeometry(_))
        ));
        assert!(polygon_shares_wkb(grid, 7, b"not wkb").is_err());
    }

    #[test]
    fn wkb_input_matches_the_geometry() {
        let p = MultiPolygon(vec![rect(-0.2, 51.4, 0.1, 51.6)]);
        let mut wkb = vec![1u8, 3, 0, 0, 0, 1, 0, 0, 0, 5, 0, 0, 0];
        for c in &p.0[0].exterior().0 {
            wkb.extend(c.x.to_le_bytes());
            wkb.extend(c.y.to_le_bytes());
        }
        assert_eq!(
            polygon_shares_wkb(GridKind::H3, 8, &wkb).unwrap(),
            polygon_shares(GridKind::H3, 8, &p).unwrap()
        );
    }

    #[test]
    fn equator_crossing_matches_explicit_great_circle_midpoint() {
        let shares = |points: Vec<(f64, f64)>| {
            line_shares(
                GridKind::S2,
                3,
                &MultiLineString(vec![LineString::from(points)]),
            )
            .unwrap()
        };
        let arc = shares(vec![(-40., -30.), (40., 30.)]);
        let halves = shares(vec![(-40., -30.), (0., 0.), (40., 30.)]);
        assert_eq!(arc.len(), halves.len());
        for (a, b) in arc.iter().zip(halves) {
            assert_eq!(a.cell, b.cell);
            assert_close(a.length_m, b.length_m, 1e-8, "equator crossing");
        }
    }

    #[test]
    fn great_circle_visits_the_apex_cell_instead_of_the_parallel() {
        let route = MultiLineString(vec![LineString::from(vec![(-40., 70.), (40., 70.)])]);
        let apex = (70_f64.to_radians().tan() / 40_f64.to_radians().cos())
            .atan()
            .to_degrees();
        for grid in GRIDS {
            let res = res_near(grid, 25.);
            let shares = line_shares(grid, res, &route).unwrap();
            let visits = |lat| {
                let cell = grid.cell_at(lat, 0., res).unwrap();
                shares.iter().any(|share| share.cell == cell)
            };
            assert!(visits(apex), "{grid:?}");
            assert!(!visits(70.), "{grid:?}");
        }
    }

    #[test]
    fn polar_and_dateline_multilines_conserve_length() {
        let lines = MultiLineString(vec![
            LineString::from(vec![(0.0, 80.0), (180.0, 80.0)]),
            LineString::from(vec![(179.0, 0.0), (-179.0, 0.0)]),
        ]);
        let expected = 22.0_f64.to_radians() * EARTH_RADIUS_M;
        for grid in GRIDS {
            let shares = line_shares(grid, 4, &lines).unwrap();
            let length = shares.iter().map(|s| s.length_m).sum::<f64>();
            assert_close(length, expected, 1e-8, "polar and dateline arcs");
        }
    }

    #[test]
    fn lines_split_geodesic_length_and_conserve_fractions_across_grids() {
        let line: LineString<f64> = LineString::new(vec![
            Coord { x: -0.2, y: 51.4 },
            Coord { x: 0.1, y: 51.55 },
            Coord { x: 0.25, y: 51.5 },
        ]);
        let expected_m: f64 = line
            .0
            .windows(2)
            .map(|e| {
                spherical_distance_m(
                    e[0].x.to_radians(),
                    e[0].y.to_radians(),
                    e[1].x.to_radians(),
                    e[1].y.to_radians(),
                )
            })
            .sum();
        let mls = MultiLineString(vec![line]);
        for grid in GRIDS {
            let res = res_near(grid, 2.0);
            let shares = line_shares(grid, res, &mls).unwrap();
            assert!(shares.len() >= 5, "{grid:?}: {} cells", shares.len());
            assert!(shares.windows(2).all(|w| w[0].cell < w[1].cell));
            let frac_sum: f64 = shares.iter().map(|s| s.fraction).sum();
            let len_sum: f64 = shares.iter().map(|s| s.length_m).sum();
            assert_close(frac_sum, 1.0, 1e-12, "line fractions");
            assert_close(len_sum, expected_m, 1e-3, "line length_m");
            assert!(shares.iter().all(|s| s.fraction > 0.0 && s.length_m > 0.0));
        }

        // Empty / point-only lines yield no shares.
        assert!(line_shares(
            GridKind::S2,
            10,
            &MultiLineString(vec![LineString::new(vec![Coord { x: 0.0, y: 0.0 }])])
        )
        .unwrap()
        .is_empty());
    }

    #[test]
    fn split_onto_clip_edge_pushes_midpoints_in_order_and_stops_on_straight_edges() {
        // A chord spanning widely different latitudes bends: the sin-lat midpoint
        // diverges from the linear midpoint, so it is subdivided. Pushed mids must
        // lie on the chord (between the endpoint bounds) in increasing-longitude order.
        let a = Coord { x: 0.0, y: 80.0 };
        let b = Coord { x: 10.0, y: 40.0 };
        let mut out = Vec::new();
        split_onto_clip_edge(a, b, 1e-9, 0, &mut out);
        assert!(!out.is_empty(), "bent edge should be subdivided");
        for p in &out {
            assert!(
                p.x >= a.x.min(b.x) && p.x <= a.x.max(b.x),
                "midpoint off chord in lon: {:?}",
                p
            );
            assert!(
                p.y >= a.y.min(b.y) && p.y <= a.y.max(b.y),
                "midpoint off chord in lat: {:?}",
                p
            );
        }
        // Mids appear in order of increasing longitude along the chain.
        for w in out.windows(2) {
            assert!(
                w[0].x <= w[1].x,
                "mids not in order: {:?} -> {:?}",
                w[0],
                w[1]
            );
        }

        // A perfectly straight edge (equal lats, small bend) adds nothing.
        let flat_a = Coord { x: 0.0, y: 10.0 };
        let flat_b = Coord { x: 5.0, y: 10.0 };
        let mut flat = Vec::new();
        split_onto_clip_edge(flat_a, flat_b, 1e-6, 0, &mut flat);
        assert!(flat.is_empty(), "straight edge should not subdivide");

        // A NaN latitude makes the bend NaN, which must stop the splitting at once.
        // Start near the depth bound, so a missing check fails instead of running away.
        let nan = Coord {
            x: 0.0,
            y: f64::NAN,
        };
        let mut with_nan = Vec::new();
        split_onto_clip_edge(nan, flat_b, 1e-6, 38, &mut with_nan);
        assert!(with_nan.is_empty(), "NaN endpoint must not push points");
    }
}
