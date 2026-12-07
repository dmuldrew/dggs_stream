//! Raster and cell geometry helpers used by transfer streams.

use std::collections::HashSet;

use super::*;
use crate::aggregator::cell_hash::CellIdBuildHasher;

/// Widest slice handed to A5's spherical great-circle polygon fill, in degrees of
/// longitude: shorter slices limit inward chord bowing along parallels.
const MAX_A5_FILL_LON_SPAN: f64 = 10.0;
/// Conservative upper bound (degrees / deg²) on the latitude sagitta of a great-circle
/// chord spanning `d_deg` degrees of longitude (`pi / 1440`, ~2x the small-angle
/// maximum `pi / 2880`).
pub(super) const A5_CHORD_SAGITTA_COEFF: f64 = std::f64::consts::PI / 1440.0;

/// Maximum longitude slice width (degrees) for `PolygonFill::A5Native`, kept short
/// enough that both chord bowing and `check_a5_fill_budget`'s circular spherical cap
/// stay bounded on wide, thin raster strips.
pub(super) fn a5_fill_lon_span(grid: GridKind, south: f64, north: f64, resolution: u8) -> f64 {
    let max_cap_diam_m = a5_max_cap_diameter_m(grid, resolution);
    let min_abs_lat = if south <= 0.0 && north >= 0.0 {
        0.0
    } else {
        south.abs().min(north.abs())
    };
    let cos_lat = min_abs_lat.min(89.9).to_radians().cos().max(0.05);
    let cap_lon_span = (max_cap_diam_m / (EARTH_RADIUS_M * cos_lat)).to_degrees();
    // No floor: a floor wider than the budget lets the fill guard reject strips
    // that would fit once sliced finely enough (metre-scale pixels at fine resolutions).
    cap_lon_span.clamp(MIN_A5_FILL_SPAN, MAX_A5_FILL_LON_SPAN)
}

/// Diameter (metres) of the largest spherical cap whose cell estimate stays inside the
/// A5 fill budget, with a safety factor.
fn a5_max_cap_diameter_m(grid: GridKind, resolution: u8) -> f64 {
    let budget_cells = (POLYGON_TO_CELLS_MAX_CELLS / 4) as f64;
    let max_cap_area_m2 = budget_cells * grid.area_m2(resolution);
    2.0 * (max_cap_area_m2 / std::f64::consts::PI).sqrt() * 0.7
}

/// Tallest latitude slice (degrees) that keeps the enclosing cap inside the fill budget.
pub(super) fn a5_fill_lat_span(grid: GridKind, resolution: u8) -> f64 {
    const METRES_PER_DEG_LAT: f64 = 110_000.0;
    (a5_max_cap_diameter_m(grid, resolution) / METRES_PER_DEG_LAT).clamp(MIN_A5_FILL_SPAN, 180.0)
}

/// Narrowest slice (degrees) the A5 fill planner will cut.
const MIN_A5_FILL_SPAN: f64 = 1e-7;
/// Most slices one box may be cut into before asking for a coarser resolution.
pub(super) const MAX_A5_FILL_SLICES: u64 = 200_000;

const EARTH_RADIUS_M: f64 = 6_371_007.2;

/// Pentagon area lower bound in steradians (`rad²`) per H3 resolution (`0..=15`), matching
/// `h3o::geom::tiler::bbox_hex_estimate`.
const H3_PENT_AREA_RADS2: [f64; 16] = [
    0.05505118472518226,
    0.006358420186890303,
    0.0009676234334810151,
    0.00012132336301389888,
    0.000019309418286620768,
    0.0000024521770265310696,
    0.0000003928026439666205,
    0.00000004997535264470275,
    0.000000008012690511075445,
    0.0000000010197039091132572,
    0.00000000016351353999538285,
    0.000000000020809697203105007,
    0.000000000003336979666606075,
    0.0000000000004246859893033221,
    0.00000000000006810153522091642,
    0.000000000000008667056198238203,
];

/// Pentagon diameter in radians per H3 resolution (`0..=15`), matching `h3o::geom::tiler`.
const H3_PENT_DIAMETER_RADS: [f64; 16] = [
    0.32549355508382627,
    0.11062000431697926,
    0.0431531246375496,
    0.015280278825461551,
    0.006095981694441515,
    0.00217237586248339,
    0.0008694532999397082,
    0.0003101251537809772,
    0.00012417902430910614,
    0.00004429922220615181,
    0.00001773927716796858,
    0.000006328371112691009,
    0.0000025341705472716865,
    0.0000009040511973807097,
    0.00000036202412300873475,
    0.00000012915013523209886,
];

#[inline]
fn unwrap_lon_near(lon: f64, mid: f64) -> f64 {
    mid + ((lon - mid + 540.0).rem_euclid(360.0) - 180.0)
}

#[inline]
fn h3_neighbors(cell: h3o::CellIndex, buf: &mut [h3o::CellIndex; 7]) -> usize {
    let mut count = 0;
    for cand in cell.grid_disk_fast(1) {
        if let Some(n) = cand {
            buf[count] = n;
            count += 1;
        } else {
            count = 0;
            break;
        }
    }
    if count == 0 {
        for n in cell.grid_disk_safe(1) {
            buf[count] = n;
            count += 1;
        }
    }
    count
}

#[inline]
fn segment_intersects_rect(a: (f64, f64), b: (f64, f64), rect: [f64; 4]) -> bool {
    let [w, s, e, n] = rect;
    if a.0.max(b.0) < w || a.0.min(b.0) > e || a.1.max(b.1) < s || a.1.min(b.1) > n {
        return false;
    }
    let dx = b.0 - a.0;
    let dy = b.1 - a.1;
    let mut t0 = 0.0_f64;
    let mut t1 = 1.0_f64;
    for (p, q) in [(-dx, a.0 - w), (dx, e - a.0), (-dy, a.1 - s), (dy, n - a.1)] {
        if p == 0.0 {
            if q < 0.0 {
                return false;
            }
        } else {
            let t = q / p;
            if p < 0.0 {
                t0 = t0.max(t);
            } else {
                t1 = t1.min(t);
            }
            if t0 > t1 {
                return false;
            }
        }
    }
    true
}

#[inline]
fn point_in_ring(p: (f64, f64), pts: &[(f64, f64)]) -> bool {
    let n = pts.len();
    if n < 3 {
        return false;
    }
    let mut inside = false;
    let mut j = n - 1;
    for i in 0..n {
        let (x1, y1) = pts[i];
        let (x2, y2) = pts[j];
        if (y1 > p.1) != (y2 > p.1) && p.0 < x1 + (p.1 - y1) * (x2 - x1) / (y2 - y1) {
            inside = !inside;
        }
        j = i;
    }
    inside
}

struct H3RectPred {
    w: f64,
    s: f64,
    e: f64,
    n: f64,
    mid_lon: f64,
    centroid_rect_rad: [f64; 4],
    span_rad: [f64; 2],
    r_lat: f64,
    r_lon: f64,
    mode: ContainmentMode,
}

impl H3RectPred {
    fn new(rect: [f64; 4], span: [f64; 2], resolution: u8, mode: ContainmentMode) -> Self {
        let [w, s, e, n] = rect;
        let mid_lon = 0.5 * (w + e);
        let r_lat = 1.5 * GridKind::H3.spec().max_cell_radius_deg(resolution);
        let max_abs_lat = (s.abs().max(n.abs()) + r_lat).min(89.0);
        let r_lon = r_lat / max_abs_lat.to_radians().cos().max(0.01);
        Self {
            w,
            s,
            e,
            n,
            mid_lon,
            centroid_rect_rad: rect.map(f64::to_radians),
            span_rad: span.map(f64::to_radians),
            r_lat,
            r_lon,
            mode,
        }
    }

    #[inline]
    fn matches(&self, cell: h3o::CellIndex) -> bool {
        let ll = h3o::LatLng::from(cell);
        let lat = ll.lat();
        match self.mode {
            ContainmentMode::ContainsCentroid => {
                // h3o resolves an exact boundary hit by moving the centroid north
                // by one epsilon in radians. Internal slice seams stay included.
                let [w, s, e, n] = self.centroid_rect_rad;
                let (x, y) = (ll.lng_radians(), ll.lat_radians());
                x >= w
                    && x <= e
                    && x > self.span_rad[0]
                    && x < self.span_rad[1]
                    && ((y > s && y < n) || (y == s && y + f64::EPSILON < n))
            }
            ContainmentMode::Covers => {
                let lon = unwrap_lon_near(ll.lng(), self.mid_lon);
                if lat >= self.s && lat <= self.n && lon >= self.w && lon <= self.e {
                    return true;
                }
                if lat < self.s - self.r_lat
                    || lat > self.n + self.r_lat
                    || lon < self.w - self.r_lon
                    || lon > self.e + self.r_lon
                {
                    return false;
                }
                let boundary = cell.boundary();
                let n_pts = boundary.len().min(10);
                let mut pts = [(0.0_f64, 0.0_f64); 10];
                let mut bw = f64::INFINITY;
                let mut bs = f64::INFINITY;
                let mut be = f64::NEG_INFINITY;
                let mut bn = f64::NEG_INFINITY;
                for (dst, v) in pts[..n_pts].iter_mut().zip(boundary.iter()) {
                    let vx = unwrap_lon_near(v.lng(), self.mid_lon);
                    let vy = v.lat();
                    if vx >= self.w && vx <= self.e && vy >= self.s && vy <= self.n {
                        return true;
                    }
                    bw = bw.min(vx);
                    be = be.max(vx);
                    bs = bs.min(vy);
                    bn = bn.max(vy);
                    *dst = (vx, vy);
                }
                if be < self.w || bw > self.e || bn < self.s || bs > self.n {
                    return false;
                }
                let rect = [self.w, self.s, self.e, self.n];
                for i in 0..n_pts {
                    let j = if i + 1 == n_pts { 0 } else { i + 1 };
                    if segment_intersects_rect(pts[i], pts[j], rect) {
                        return true;
                    }
                }
                point_in_ring(
                    (0.5 * (self.w + self.e), 0.5 * (self.s + self.n)),
                    &pts[..n_pts],
                )
            }
            _ => unreachable!("fill_h3_rect only supports ContainsCentroid and Covers"),
        }
    }
}

/// Direct H3 rectangle fill matching `h3o::geom::Tiler` without constructing a
/// WKB `Polygon` or `geo::PreparedGeometry` DE-9IM topology graph.
fn fill_h3_rect(
    rect: [f64; 4],
    span: [f64; 2],
    resolution: u8,
    mode: ContainmentMode,
    out: &mut Vec<u64>,
) -> std::result::Result<(), PolygonToCellsError> {
    out.clear();
    let [w, s, e, n] = rect;
    let res_idx = usize::from(resolution);
    let h3_res = h3o::Resolution::try_from(resolution)
        .map_err(|_| PolygonToCellsError::InvalidResolution(i64::from(resolution)))?;

    let d_lon = (e - w).to_radians();
    let d_lat = (n - s).to_radians();
    let min_abs_lat = if s <= 0.0 && n >= 0.0 {
        0.0
    } else {
        s.abs().min(n.abs())
    };
    let est = ((d_lon * d_lat * min_abs_lat.to_radians().cos()) / H3_PENT_AREA_RADS2[res_idx])
        .ceil() as usize
        + 12;
    if est > POLYGON_TO_CELLS_MAX_CELLS {
        return Err(PolygonToCellsError::TooManyCells {
            estimate: est,
            limit: POLYGON_TO_CELLS_MAX_CELLS,
        });
    }

    out.reserve(est.min(65_536));

    let step = H3_PENT_DIAMETER_RADS[res_idx];
    let steps_lon = ((d_lon * min_abs_lat.to_radians().cos().max(0.05)) / step)
        .ceil()
        .max(1.0) as u64;
    let steps_lat = (d_lat / step).ceil().max(1.0) as u64;

    let perim_cap = ((steps_lon + steps_lat) as usize)
        .saturating_mul(6)
        .clamp(32, 65_536);
    let edge_cap = ((steps_lon + steps_lat) as usize)
        .saturating_mul(2)
        .clamp(16, 65_536);
    let mut seen: HashSet<u64, CellIdBuildHasher> =
        HashSet::with_capacity_and_hasher(perim_cap, CellIdBuildHasher);
    let mut edge_cells: Vec<h3o::CellIndex> = Vec::with_capacity(edge_cap);
    let mut record_point = |lat: f64, lon: f64| -> std::result::Result<(), PolygonToCellsError> {
        let ll = h3o::LatLng::new(lat, lon)
            .map_err(|_| PolygonToCellsError::InvalidGeometry("non-finite coordinates"))?;
        let cell = ll.to_cell(h3_res);
        if seen.insert(u64::from(cell)) {
            edge_cells.push(cell);
        }
        Ok(())
    };

    let inv_lon = 1.0 / (steps_lon as f64);
    for i in 0..=steps_lon {
        let lon = if i == steps_lon {
            e
        } else {
            w + (e - w) * (i as f64) * inv_lon
        };
        record_point(s, lon)?;
        record_point(n, lon)?;
    }
    let inv_lat = 1.0 / (steps_lat as f64);
    for j in 0..=steps_lat {
        let lat = if j == steps_lat {
            n
        } else {
            s + (n - s) * (j as f64) * inv_lat
        };
        record_point(lat, w)?;
        record_point(lat, e)?;
    }

    seen.clear();
    let pred = H3RectPred::new(rect, span, resolution, mode);
    let mut buf = [h3o::CellIndex::first(h3_res); 7];
    let mut outlines: Vec<h3o::CellIndex> = Vec::new();

    for ec in edge_cells {
        let count = h3_neighbors(ec, &mut buf);
        for &cand in &buf[..count] {
            let id = u64::from(cand);
            if seen.insert(id) && pred.matches(cand) {
                outlines.push(cand);
                out.push(id);
            }
        }
    }

    if outlines.is_empty() && mode == ContainmentMode::Covers {
        let center = h3o::LatLng::new(0.5 * (s + n), 0.5 * (w + e))
            .map_err(|_| PolygonToCellsError::InvalidGeometry("non-finite coordinates"))?
            .to_cell(h3_res);
        out.push(u64::from(center));
        return Ok(());
    }

    let mut frontier: Vec<h3o::CellIndex> = Vec::new();
    for &c in &outlines {
        let count = h3_neighbors(c, &mut buf);
        for &cand in &buf[..count] {
            let id = u64::from(cand);
            if seen.insert(id) && pred.matches(cand) {
                frontier.push(cand);
                out.push(id);
            }
        }
    }
    if out.len() > POLYGON_TO_CELLS_MAX_CELLS {
        return Err(PolygonToCellsError::TooManyCells {
            estimate: out.len(),
            limit: POLYGON_TO_CELLS_MAX_CELLS,
        });
    }

    if !frontier.is_empty() {
        // Track only the active wave boundary so `seen` and `next_seen` stay
        // O(perimeter) instead of retaining every visited interior cell.
        let mut next_seen: HashSet<u64, CellIdBuildHasher> =
            HashSet::with_capacity_and_hasher(seen.len(), CellIdBuildHasher);
        let mut next_frontier: Vec<h3o::CellIndex> = Vec::with_capacity(frontier.len() * 2);
        while !frontier.is_empty() {
            for &c in &frontier {
                let count = h3_neighbors(c, &mut buf);
                for &cand in &buf[..count] {
                    let id = u64::from(cand);
                    next_seen.insert(id);
                    if seen.insert(id) {
                        next_frontier.push(cand);
                        out.push(id);
                    }
                }
            }
            if out.len() > POLYGON_TO_CELLS_MAX_CELLS {
                return Err(PolygonToCellsError::TooManyCells {
                    estimate: out.len(),
                    limit: POLYGON_TO_CELLS_MAX_CELLS,
                });
            }
            std::mem::swap(&mut frontier, &mut next_frontier);
            next_frontier.clear();
            std::mem::swap(&mut seen, &mut next_seen);
            next_seen.clear();
        }
    }

    Ok(())
}

struct RectFillTask {
    span: [f64; 2],
    w: f64,
    s: f64,
    e: f64,
    n: f64,
    wkb_south: f64,
    wkb_north: f64,
    lon_segments: usize,
}

fn fill_rect_task(
    grid: GridKind,
    resolution: u8,
    mode: ContainmentMode,
    task: &RectFillTask,
    out: &mut Vec<u64>,
) -> Result<()> {
    out.clear();
    let RectFillTask {
        span,
        w,
        s,
        e,
        n,
        wkb_south,
        wkb_north,
        lon_segments,
    } = *task;
    let fill_result = if grid == GridKind::H3
        && resolution >= 2
        && wkb_south > -85.0
        && wkb_north < 85.0
        && e > w
        && e - w <= MAX_FILL_LON_SPAN
        && matches!(
            mode,
            ContainmentMode::ContainsCentroid | ContainmentMode::Covers
        ) {
        fill_h3_rect([w, wkb_south, e, wkb_north], span, resolution, mode, out)
    } else if grid.spec().polygon_fill == PolygonFill::NestedDescent {
        crate::polygon_fill::fill_nested_grid_rect(
            grid,
            [w, wkb_south, e, wkb_north],
            resolution,
            mode,
            out,
        )
    } else {
        let wkb = densified_rectangle_wkb(w, wkb_south, e, wkb_north, lon_segments);
        grid_polygon_to_cells_wkb_into(grid, &wkb, i64::from(resolution), mode, out)
    };
    match fill_result {
        Ok(()) => {
            // A cell that holds the whole rectangle has neither its centre nor an edge
            // crossing in it, so the fill can miss it; the rectangle's corners are in it.
            if mode == ContainmentMode::Covers {
                for (lon, lat) in [(w, s), (e, s), (e, n), (w, n)] {
                    out.extend(grid.cell_at(lat, lon, resolution));
                }
            }
            Ok(())
        }
        Err(PolygonToCellsError::TooManyCells { estimate, limit }) => {
            Err(DggsStreamError::InvalidParameter(format!(
                "transfer: a block of the raster holds about {estimate} cells at \
                 resolution {resolution} (limit {limit}); use a coarser resolution"
            )))
        }
        Err(e) => Err(DggsStreamError::StreamFailed(format!(
            "transfer: listing cells of [{w}, {s}, {e}, {n}] failed: {e}"
        ))),
    }
}

/// The cells of `grid` at `resolution` selected by `mode` against the lon/lat box
/// `[west, south, east, north]` (`west > east` across the antimeridian), sorted and
/// without repeats.
#[cfg_attr(not(test), allow(dead_code))]
pub(super) fn cells_in_bbox(
    grid: GridKind,
    bbox: [f64; 4],
    resolution: u8,
    mode: ContainmentMode,
) -> Result<Vec<u64>> {
    cells_in_bboxes(grid, &[bbox], resolution, mode, &OverlapParallelism::Serial)
}

/// The cells of `grid` at `resolution` selected by `mode` against one or more lon/lat
/// boxes `[west, south, east, north]` (`west > east` across the antimeridian), filled in
/// parallel across `parallelism` when worthwhile, sorted and without repeats.
pub(super) fn cells_in_bboxes(
    grid: GridKind,
    bboxes: &[[f64; 4]],
    resolution: u8,
    mode: ContainmentMode,
    parallelism: &OverlapParallelism,
) -> Result<Vec<u64>> {
    if bboxes.is_empty() {
        return Ok(Vec::new());
    }
    let a5_native = grid.spec().polygon_fill == PolygonFill::A5Native;
    let can_parallel = parallelism.can_run_parallel();

    let mut a5_total_slices = 0u64;
    let mut tasks: Vec<RectFillTask> = Vec::new();

    for &[west, south, east, north] in bboxes {
        let mut span_buf = [(0.0, 0.0); 2];
        let span_count = if west <= east {
            span_buf[0] = (west, east);
            1
        } else {
            span_buf[0] = (west, 180.0);
            span_buf[1] = (-180.0, east);
            2
        };
        let spans = &span_buf[..span_count];

        let max_lon_span = if a5_native {
            a5_fill_lon_span(grid, south, north, resolution)
        } else {
            MAX_FILL_LON_SPAN
        };
        let max_lat_span = if a5_native {
            a5_fill_lat_span(grid, resolution)
        } else {
            f64::INFINITY
        };
        let lat_slices = ((north - south) / max_lat_span).ceil().max(1.0) as u64;
        if a5_native {
            for &(w, e) in spans {
                let lon_slices = ((e - w) / max_lon_span).ceil().max(1.0) as u64;
                a5_total_slices =
                    a5_total_slices.saturating_add(lon_slices.saturating_mul(lat_slices));
            }
            if a5_total_slices > MAX_A5_FILL_SLICES {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "transfer: a block of the raster needs {a5_total_slices} A5 fill slices at \
                     resolution {resolution} (limit {MAX_A5_FILL_SLICES}); use a coarser resolution"
                )));
            }
        } else {
            let estimate = spans.iter().fold(0usize, |sum, &(w, e)| {
                sum.saturating_add(crate::polygon_fill::estimate_cells(
                    grid,
                    resolution,
                    &[w, south, e, north],
                ))
            });
            if estimate > POLYGON_TO_CELLS_MAX_CELLS * 5 / 4 {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "transfer: a block of the raster holds about {estimate} cells at \
                     resolution {resolution} (limit {POLYGON_TO_CELLS_MAX_CELLS}); use a coarser resolution"
                )));
            }
        }

        let max_seg_deg = if a5_native {
            let tol = (0.05 * (north - south))
                .min(0.05 * grid.spec().max_cell_radius_deg(resolution))
                .max(1e-5);
            (tol / A5_CHORD_SAGITTA_COEFF).sqrt()
        } else {
            0.0
        };

        let min_abs_lat = if south <= 0.0 && north >= 0.0 {
            0.0
        } else {
            south.abs().min(north.abs())
        };
        let cos_min_lat = min_abs_lat.to_radians().cos();

        for &(span_west, span_east) in spans {
            let base_slices = ((span_east - span_west) / max_lon_span).ceil().max(1.0) as u32;
            // Plan identical tasks for all worker counts: each fill backend checks
            // its own size estimate before visiting the cells of a task.
            let slices = if !a5_native
                && (grid != GridKind::H3 || (resolution >= 2 && south > -85.0 && north < 85.0))
            {
                let est_cells = (span_east - span_west).max(0.0)
                    * (north - south).max(0.0)
                    * cos_min_lat
                    * (111_320.0_f64 * 111_320.0_f64)
                    / grid.area_m2(resolution).max(1e-9);
                if est_cells >= 4096.0 {
                    let parallel_slices = ((est_cells / 2048.0).floor() as u32).clamp(1, 32);
                    base_slices.max(parallel_slices)
                } else {
                    base_slices
                }
            } else {
                base_slices
            };

            for (slice, lat_slice) in (0..slices).flat_map(|i| (0..lat_slices).map(move |j| (i, j)))
            {
                let w = span_west + (span_east - span_west) * f64::from(slice) / f64::from(slices);
                let e =
                    span_west + (span_east - span_west) * f64::from(slice + 1) / f64::from(slices);
                let (s, n) = (
                    south + (north - south) * lat_slice as f64 / lat_slices as f64,
                    south + (north - south) * (lat_slice + 1) as f64 / lat_slices as f64,
                );
                if e - w < 1e-12 || n - s < 1e-12 {
                    continue;
                }
                let (wkb_south, wkb_north, lon_segments) = if a5_native {
                    let lon_segments = ((e - w) / max_seg_deg).ceil().clamp(1.0, 256.0) as usize;
                    let actual_seg_deg = (e - w) / (lon_segments as f64);
                    let sagitta = A5_CHORD_SAGITTA_COEFF * actual_seg_deg * actual_seg_deg;
                    (
                        (s - sagitta).max(-90.0),
                        (n + sagitta).min(90.0),
                        lon_segments,
                    )
                } else {
                    (s, n, 1)
                };
                tasks.push(RectFillTask {
                    span: [span_west, span_east],
                    w,
                    s,
                    e,
                    n,
                    wkb_south,
                    wkb_north,
                    lon_segments,
                });
            }
        }
    }

    let mut cells = Vec::new();
    if tasks.len() == 1 {
        fill_rect_task(grid, resolution, mode, &tasks[0], &mut cells)?;
        if cells.len() > POLYGON_TO_CELLS_MAX_CELLS {
            cells.sort_unstable();
            cells.dedup();
            if cells.len() > POLYGON_TO_CELLS_MAX_CELLS {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "transfer: a block of the raster holds {} cells at resolution {resolution} (limit {POLYGON_TO_CELLS_MAX_CELLS}); use a coarser resolution", cells.len()
                )));
            }
        }
    } else {
        let mut part = Vec::new();
        // Bound the number of live task results, including when pruning yields
        // thousands of overlapping candidate boxes.
        let batch_size = if can_parallel {
            parallelism.num_threads().clamp(1, 32)
        } else {
            1
        };
        for batch in tasks.chunks(batch_size) {
            if batch.len() == 1 {
                fill_rect_task(grid, resolution, mode, &batch[0], &mut part)?;
                cells.extend_from_slice(&part);
            } else {
                let parts = parallelism.install(|| {
                    batch
                        .par_iter()
                        .map(|task| {
                            let mut part = Vec::new();
                            fill_rect_task(grid, resolution, mode, task, &mut part)?;
                            Ok(part)
                        })
                        .collect::<Result<Vec<_>>>()
                })?;
                for part in parts {
                    cells.extend(part);
                }
            }
            if cells.len() > POLYGON_TO_CELLS_MAX_CELLS {
                cells.sort_unstable();
                cells.dedup();
                if cells.len() > POLYGON_TO_CELLS_MAX_CELLS {
                    return Err(DggsStreamError::InvalidParameter(format!(
                        "transfer: a block of the raster holds {} cells at resolution {resolution} (limit {POLYGON_TO_CELLS_MAX_CELLS}); use a coarser resolution", cells.len()
                    )));
                }
            }
        }
    }
    cells.sort_unstable();
    cells.dedup();
    Ok(cells)
}

/// WKB of the lon/lat rectangle `[west, south, east, north]`, counter-clockwise, with
/// `lon_segments` equal steps along the south and north edges.
#[cfg_attr(not(test), allow(dead_code))]
pub(super) fn densified_rectangle_wkb(
    west: f64,
    south: f64,
    east: f64,
    north: f64,
    lon_segments: usize,
) -> Vec<u8> {
    let segs = lon_segments.max(1);
    let point_count = 2 * segs + 3;
    let mut wkb = Vec::with_capacity(13 + 16 * point_count);
    wkb.push(1u8);
    wkb.extend(3u32.to_le_bytes());
    wkb.extend(1u32.to_le_bytes());
    wkb.extend((point_count as u32).to_le_bytes());
    let span = east - west;
    let inv_segs = 1.0 / (segs as f64);
    for i in 0..=segs {
        let lon = if i == segs {
            east
        } else {
            west + span * (i as f64) * inv_segs
        };
        wkb.extend(lon.to_le_bytes());
        wkb.extend(south.to_le_bytes());
    }
    for i in 0..=segs {
        let lon = if i == segs {
            west
        } else {
            east - span * (i as f64) * inv_segs
        };
        wkb.extend(lon.to_le_bytes());
        wkb.extend(north.to_le_bytes());
    }
    wkb.extend(west.to_le_bytes());
    wkb.extend(south.to_le_bytes());
    wkb
}

/// Pixel position `(col, row)` of a WGS84 point in `tile`, wherever it falls.
pub(super) fn to_pixel_raw(tile: &TileDescriptor, lon: f64, lat: f64) -> Option<(f64, f64)> {
    let (x, y) = tile.crs_transformer.wgs84_to_source(lon, lat).ok()?;
    let (col, row) = tile.reader.metadata.geotransform.coord_to_pixel(x, y)?;
    (col.is_finite() && row.is_finite()).then_some((col, row))
}

/// Pixel position and longitude shift (`0.0`, `360.0`, or `-360.0`) of a WGS84 point
/// in `tile`. A lon/lat raster may store longitudes a whole turn away (`0..360`), so
/// those turns are tried when the point misses the columns.
pub(super) fn to_pixel_with_turn(
    tile: &TileDescriptor,
    lon: f64,
    lat: f64,
) -> Option<((f64, f64), f64)> {
    let width = f64::from(tile.reader.metadata.width);
    let first = to_pixel_raw(tile, lon, lat)?;
    if (0.0..width).contains(&first.0) {
        return Some((first, 0.0));
    }
    if !matches!(tile.crs_transformer, CrsTransformer::Wgs84Identity) {
        // A 360° tile in another cylindrical CRS holds the point one period away.
        if wraps_longitude(tile) {
            let col = crate::transfer::interp::wrap_col(first.0, width);
            return Some(((col, first.1), 0.0));
        }
        return Some((first, 0.0));
    }
    for turn in [360.0, -360.0] {
        if let Some(shifted) = to_pixel_raw(tile, lon + turn, lat) {
            if (0.0..width).contains(&shifted.0) {
                return Some((shifted, turn));
            }
        }
    }
    Some((first, 0.0))
}

/// The pixel position of a WGS84 point inside `tile`, on whichever longitude branch puts
/// it in the tile's half-open pixel range, or `None` if no branch does. A tile can store
/// longitudes a turn away (`0..360`), and a point found by [`TileDescriptor::contains`]
/// across the antimeridian sits on another branch, for Web Mercator as for lon/lat.
pub(super) fn to_pixel_in_tile(tile: &TileDescriptor, lon: f64, lat: f64) -> Option<(f64, f64)> {
    let meta = &tile.reader.metadata;
    let (width, height) = (f64::from(meta.width), f64::from(meta.height));
    let wraps = wraps_longitude(tile);
    [0.0, 360.0, -360.0].into_iter().find_map(|turn| {
        let (col, row) = to_pixel_raw(tile, lon + turn, lat)?;
        let col = if wraps {
            crate::transfer::interp::wrap_col(col, width)
        } else {
            col
        };
        ((0.0..width).contains(&col) && (0.0..height).contains(&row)).then_some((col, row))
    })
}

/// The continuous longitude extent of a tile whose longitude is affine in pixel space.
pub(super) fn periodic_longitude_bounds(tile: &TileDescriptor) -> Option<(f64, f64)> {
    let meta = &tile.reader.metadata;
    let gt = &meta.geotransform;
    let dx = gt.a * f64::from(meta.width);
    let dy = gt.b * f64::from(meta.height);
    let west = gt.c0 + dx.min(0.0) + dy.min(0.0);
    let east = gt.c0 + dx.max(0.0) + dy.max(0.0);
    match tile.crs_transformer {
        CrsTransformer::Wgs84Identity => Some((west, east)),
        CrsTransformer::WebMercatorFast => {
            use crate::crs::transformer::web_mercator_lon;
            Some((web_mercator_lon(west), web_mercator_lon(east)))
        }
        _ => None,
    }
}

/// Whether a north-up tile's columns span exactly one turn of longitude, so column `c`
/// and column `c ± width` are the same place, and samples and kernel taps can wrap
/// across its west/east edge. Lon/lat and Web Mercator tiles qualify by their longitude
/// extent ([`periodic_longitude_bounds`] is `Some` for every such tile, global or not);
/// other cylindrical CRSs (EPSG:6933 and other equal-area, equidistant or Miller
/// cylindrical projections) when one longitude period, along x, is the raster's width.
pub(super) fn wraps_longitude(tile: &TileDescriptor) -> bool {
    let meta = &tile.reader.metadata;
    let gt = &meta.geotransform;
    if meta.width == 0 || gt.b != 0.0 || gt.d != 0.0 {
        return false;
    }
    if let Some((west, east)) = periodic_longitude_bounds(tile) {
        // Within a thousandth of a pixel, so rounded geotransforms still qualify.
        let pixel = (east - west) / f64::from(meta.width);
        return ((east - west) - 360.0).abs() <= pixel * 1e-3;
    }
    match tile.longitude_period() {
        Some((period_x, 0.0)) => {
            let span = gt.a.abs() * f64::from(meta.width);
            (span - period_x.abs()).abs() <= gt.a.abs() * 1e-3
        }
        _ => false,
    }
}

pub(super) enum ProjectedCell {
    Polygons { count: usize },
    Pole,
    Failed,
}

/// Pixel-space rings of one cell, one per longitude copy. Rings of up to ten points
/// (the corners of a cell) live inline; traced rings spill to the heap.
#[derive(Default)]
pub(super) struct ProjectedRings {
    inline: [[(f64, f64); 10]; 3],
    spill: [Vec<(f64, f64)>; 3],
    len: usize,
}

impl ProjectedRings {
    pub(super) fn ring(&self, copy: usize) -> &[(f64, f64)] {
        if self.len <= 10 {
            &self.inline[copy][..self.len]
        } else {
            &self.spill[copy][..self.len]
        }
    }

    fn prepare(&mut self, copy: usize, len: usize) -> &mut [(f64, f64)] {
        self.len = len;
        if len <= 10 {
            &mut self.inline[copy][..len]
        } else {
            self.spill[copy].resize(len, (0.0, 0.0));
            &mut self.spill[copy][..len]
        }
    }
}

pub(super) fn project_cell_polygons(
    grid: GridKind,
    cell: u64,
    tile: &TileDescriptor,
    longitude_bounds: Option<(f64, f64)>,
    rings: &mut ProjectedRings,
) -> ProjectedCell {
    project_cell_polygons_with_hint(grid, cell, tile, longitude_bounds, false, rings)
}

pub(super) fn project_cell_polygons_with_hint(
    grid: GridKind,
    cell: u64,
    tile: &TileDescriptor,
    longitude_bounds: Option<(f64, f64)>,
    corners_always_suffice: bool,
    rings: &mut ProjectedRings,
) -> ProjectedCell {
    let mut ring = [(0.0, 0.0); 10];
    let n = grid.boundary_lng_lat_trusted(cell, &mut ring);
    if n < 3 || (longitude_bounds.is_some() && grid.interior_pole(cell).is_some()) {
        return if grid.interior_pole(cell).is_some() {
            ProjectedCell::Pole
        } else {
            ProjectedCell::Failed
        };
    }
    // A pole vertex has been expanded into a longitude cap. `trace` keeps the sides
    // touching the pole straight and traces the rest, so a polar cell follows the
    // same curve as its neighbour along a shared side.
    let mut traced;
    let ring = if corners_always_suffice || edges::corners_suffice(grid, &ring[..n], tile) {
        &mut ring[..n]
    } else {
        match edges::trace(grid, cell, &ring[..n], tile, longitude_bounds) {
            None => {
                return if grid.interior_pole(cell).is_some() {
                    ProjectedCell::Pole
                } else {
                    ProjectedCell::Failed
                }
            }
            Some(edges::Traced::Corners) => &mut ring[..n],
            Some(edges::Traced::Ring(points)) => {
                traced = points;
                traced.as_mut_slice()
            }
        }
    };
    let mut shifts = [0.0; 3];
    let mut copies = 1;
    if let Some((west, east)) = longitude_bounds {
        let first = ring[0].0;
        let mut left = first;
        let mut right = first;
        for (lon, _) in ring.iter_mut() {
            let d = *lon - first;
            if d.abs() > 180.0 {
                *lon = first + ((d + 540.0).rem_euclid(360.0) - 180.0);
            }
            left = left.min(*lon);
            right = right.max(*lon);
        }
        if right > west && left < east && left >= west && right <= east && east - west < 360.0 {
            // Fast path: non-global tile and cell ring sits strictly inside `[west, east]`,
            // so neither `±360°` periodic copy can reach the tile.
            shifts[0] = 0.0;
            copies = 1;
        } else {
            // Anchor at the tile's longitude convention. On a single globe the
            // ring and its immediate neighbours cover both possible seam pieces.
            let centre_shift = (((west + east) * 0.5 - first) / 360.0).round() * 360.0;
            copies = 0;
            for shift in [centre_shift - 360.0, centre_shift, centre_shift + 360.0] {
                if right + shift > west && left + shift < east {
                    shifts[copies] = shift;
                    copies += 1;
                }
            }
        }
    }
    let len = ring.len();
    let gt = &tile.reader.metadata.geotransform;
    let fast_wgs84_north_up = matches!(tile.crs_transformer, CrsTransformer::Wgs84Identity)
        && gt.b == 0.0
        && gt.d == 0.0
        && gt.is_invertible();
    if fast_wgs84_north_up {
        let (c0, f0, inv_a, inv_e) = (gt.c0, gt.f0, 1.0 / gt.a, 1.0 / gt.e);
        for (copy_idx, &shift) in shifts[..copies].iter().enumerate() {
            let points = rings.prepare(copy_idx, len);
            for (point, &(lon, lat)) in points.iter_mut().zip(ring.iter()) {
                let col = (lon + shift - c0) * inv_a;
                let row = (lat - f0) * inv_e;
                if !(col.is_finite() && row.is_finite()) {
                    return if grid.interior_pole(cell).is_some() {
                        ProjectedCell::Pole
                    } else {
                        ProjectedCell::Failed
                    };
                }
                *point = (col, row);
            }
        }
    } else {
        for (copy_idx, &shift) in shifts[..copies].iter().enumerate() {
            let points = rings.prepare(copy_idx, len);
            for (point, &(lon, lat)) in points.iter_mut().zip(ring.iter()) {
                let Some(pixel) = to_pixel_raw(tile, lon + shift, lat) else {
                    return if grid.interior_pole(cell).is_some() {
                        ProjectedCell::Pole
                    } else {
                        ProjectedCell::Failed
                    };
                };
                *point = pixel;
            }
        }
    }
    ProjectedCell::Polygons { count: copies }
}

/// Exclusive end row on `tile` for `cell`'s projected boundary, falling back to
/// the tile height when the boundary cannot be projected as finite polygons.
pub(super) fn cell_end_row(
    grid: GridKind,
    cell: u64,
    tile: &TileDescriptor,
    longitude_bounds: Option<(f64, f64)>,
) -> i64 {
    let tile_height = i64::from(tile.reader.metadata.height);
    let mut rings = ProjectedRings::default();
    let ProjectedCell::Polygons { count } =
        project_cell_polygons(grid, cell, tile, longitude_bounds, &mut rings)
    else {
        return tile_height;
    };
    let mut max_row = f64::NEG_INFINITY;
    for copy in 0..count {
        for &(_, row) in rings.ring(copy) {
            max_row = max_row.max(row);
        }
    }
    if max_row.is_finite() {
        (max_row.ceil() as i64)
            .saturating_add(1)
            .clamp(0, tile_height)
    } else {
        tile_height
    }
}

/// The highest tile index from `from` on whose footprint may overlap `cell`.
pub(super) fn last_overlapping_tile(
    mosaic: &MosaicReader,
    grid: GridKind,
    cell: u64,
    from: usize,
) -> usize {
    let Some([west, south, east, north]) = grid.wgs84_bbox(cell) else {
        return mosaic.tiles.len() - 1;
    };
    let mut last = from;
    for (idx, tile) in mosaic.tiles.iter().enumerate().skip(from + 1) {
        let [t_west, t_south, t_east, t_north] =
            tile.crs_transformer.rejection_bounds(tile.bounds_wgs84);
        let lat_overlap = south <= t_north && north >= t_south;
        // Boxes that cross the antimeridian are taken to overlap in longitude.
        let lon_overlap = west > east || t_west > t_east || (west <= t_east && east >= t_west);
        if lat_overlap && lon_overlap {
            last = idx;
        }
    }
    last
}
