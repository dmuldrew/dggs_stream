//! Exact overlap areas between a polygon and the unit squares of a pixel grid.
//!
//! Uses an Edge-DDA grid traversal combined with Green's-theorem signed trapezoid
//! accumulation and a left-to-right row prefix sum. Interior pixels are emitted as
//! horizontal `(row, col_start, col_end, area)` spans rather than per-pixel clips.

use crate::raster::geotransform::GeoTransform;
use crate::raster::ground_area::segment_ellipsoidal_integrals;

/// Overlaps at or below this fraction of a pixel are not reported: the prefix-sum
/// sweep cannot tell them from floating-point cancellation noise (a few ulps of 1.0
/// per pixel crossed). Coverage within this much of 1.0 is snapped to a full pixel.
/// The effect on any total is below `1e-14` of a pixel per boundary pixel, and
/// ordinary overlay already ignores overlaps under `1e-12`.
const AREA_EPS: f64 = 1e-14;

/// Maximum rows or columns per packed `u64` `(rel_row << 32) | rel_col` chunk.
const MAX_PACKED_DIM: i64 = u32::MAX as i64;

/// Rows with at most this many events are ordered by insertion sort after bucketing.
const INSERTION_SORT_MAX: usize = 16;

/// Below this many events a single comparison sort beats bucketing by row.
const ROW_BUCKET_MIN_EVENTS: usize = 256;

/// Unsigned area of a polygon given by its vertices in order (shoelace formula).
///
/// Shifts coordinates relative to the first vertex to avoid catastrophic
/// cancellation when a small cell sits at large raster coordinates.
pub fn polygon_area(points: &[(f64, f64)]) -> f64 {
    0.5 * signed_twice_area(points).abs()
}

/// Twice the signed area of `points` relative to `points[0]` (positive for CCW
/// polygons in standard Cartesian `(x, y)` coordinates).
#[inline]
fn signed_twice_area(points: &[(f64, f64)]) -> f64 {
    let n = points.len();
    if n < 3 {
        return 0.0;
    }
    let (ox, oy) = points[0];
    let mut twice = 0.0;
    for i in 1..n - 1 {
        let (x0, y0) = (points[i].0 - ox, points[i].1 - oy);
        let (x1, y1) = (points[i + 1].0 - ox, points[i + 1].1 - oy);
        twice += x0 * y1 - x1 * y0;
    }
    twice
}

#[derive(Clone, Copy)]
struct CellEvent {
    key: u64,
    local: f64,
    carry: f64,
}

#[derive(Clone, Copy)]
struct GroundCellEvent {
    key: u64,
    local_frac: f64,
    carry_frac: f64,
    local_m2: f64,
    carry_m2: f64,
}

/// Overlap of one pixel as planar moments: its fraction of the pixel, and the integrals of
/// the column and row offsets from the pixel's center.
pub(super) type OverlapMoments = (f64, f64, f64);

#[derive(Clone, Copy)]
struct MomentEvent {
    key: u64,
    local: OverlapMoments,
    carry: OverlapMoments,
}

/// Reusable scratch buffers for Edge-DDA polygon clipping across cells.
#[derive(Default)]
pub(super) struct ClipScratch {
    events: Vec<CellEvent>,
    row_carry: Vec<f64>,
    ground_events: Vec<GroundCellEvent>,
    ground_row_carry: Vec<(f64, f64)>,
    moment_events: Vec<MomentEvent>,
    moment_row_carry: Vec<OverlapMoments>,
    /// Destination of the row-bucketing pass; swapped with the event buffer.
    sorted_events: Vec<CellEvent>,
    sorted_ground_events: Vec<GroundCellEvent>,
    sorted_moment_events: Vec<MomentEvent>,
    row_offsets: Vec<usize>,
    /// Most edge events one visit may buffer; `None` is unbounded.
    event_limit: Option<usize>,
}

impl ClipScratch {
    /// Cap the edge events a visit buffers before sorting. A visit that would exceed
    /// `limit` stops without calling the visitor and returns `false`, exactly as if
    /// the visitor had declined, so callers that bound their own output also bound
    /// this scratch. `None` removes the cap.
    pub(super) fn set_event_limit(&mut self, limit: Option<usize>) {
        self.event_limit = limit;
    }
}

/// Order `events` by `(row, col)` key: a counting sort into row buckets, then a
/// per-row sort. The DDA emits few events per row, so for large cells the per-row
/// pass is a short insertion sort instead of a full `O(E log E)` comparison sort;
/// small cells keep the single comparison sort, which is cheaper at their size.
fn sort_events_by_key<E: DdaEvent>(
    events: &mut Vec<E>,
    sorted: &mut Vec<E>,
    row_offsets: &mut Vec<usize>,
    num_rows: usize,
) {
    if events.len() < ROW_BUCKET_MIN_EVENTS {
        events.sort_unstable_by_key(|e| e.key());
        return;
    }
    row_offsets.clear();
    row_offsets.resize(num_rows + 1, 0);
    for e in events.iter() {
        row_offsets[(e.key() >> 32) as usize + 1] += 1;
    }
    for r in 0..num_rows {
        row_offsets[r + 1] += row_offsets[r];
    }
    // `sorted` is fully overwritten below; seed its length with copies.
    sorted.clear();
    sorted.extend_from_slice(events);
    for &e in events.iter() {
        let slot = &mut row_offsets[(e.key() >> 32) as usize];
        sorted[*slot] = e;
        *slot += 1;
    }
    // `row_offsets[r]` now holds the end of row `r` (= start of row `r + 1`).
    let mut start = 0;
    for &end in &row_offsets[..num_rows] {
        let row = &mut sorted[start..end];
        if row.len() <= INSERTION_SORT_MAX {
            insertion_sort_by_key(row);
        } else {
            row.sort_unstable_by_key(|e| e.key());
        }
        start = end;
    }
    std::mem::swap(events, sorted);
}

#[inline]
fn insertion_sort_by_key<E: DdaEvent>(items: &mut [E]) {
    for i in 1..items.len() {
        let item = items[i];
        let key = item.key();
        let mut j = i;
        while j > 0 && items[j - 1].key() > key {
            items[j] = items[j - 1];
            j -= 1;
        }
        items[j] = item;
    }
}

trait DdaEvent: Copy {
    type Acc: Copy + Default;
    fn key(self) -> u64;
    fn local(self) -> Self::Acc;
    fn carry(self) -> Self::Acc;
    fn add(a: Self::Acc, b: Self::Acc) -> Self::Acc;
}

impl DdaEvent for CellEvent {
    type Acc = f64;
    #[inline(always)]
    fn key(self) -> u64 {
        self.key
    }
    #[inline(always)]
    fn local(self) -> f64 {
        self.local
    }
    #[inline(always)]
    fn carry(self) -> f64 {
        self.carry
    }
    #[inline(always)]
    fn add(a: f64, b: f64) -> f64 {
        a + b
    }
}

impl DdaEvent for GroundCellEvent {
    type Acc = (f64, f64);
    #[inline(always)]
    fn key(self) -> u64 {
        self.key
    }
    #[inline(always)]
    fn local(self) -> (f64, f64) {
        (self.local_frac, self.local_m2)
    }
    #[inline(always)]
    fn carry(self) -> (f64, f64) {
        (self.carry_frac, self.carry_m2)
    }
    #[inline(always)]
    fn add(a: (f64, f64), b: (f64, f64)) -> (f64, f64) {
        (a.0 + b.0, a.1 + b.1)
    }
}

impl DdaEvent for MomentEvent {
    type Acc = OverlapMoments;
    #[inline(always)]
    fn key(self) -> u64 {
        self.key
    }
    #[inline(always)]
    fn local(self) -> OverlapMoments {
        self.local
    }
    #[inline(always)]
    fn carry(self) -> OverlapMoments {
        self.carry
    }
    #[inline(always)]
    fn add(a: OverlapMoments, b: OverlapMoments) -> OverlapMoments {
        (a.0 + b.0, a.1 + b.1, a.2 + b.2)
    }
}

#[derive(Clone, Copy)]
struct PreparedClip {
    first_row: i64,
    last_row: i64,
    first_col: i64,
    last_col: i64,
    min_x: f64,
    orient_sign: f64,
}

impl PreparedClip {
    #[inline]
    fn with_bounds(&self, row_start: i64, row_end: i64, col_start: i64, col_end: i64) -> Self {
        Self {
            first_row: row_start,
            last_row: row_end,
            first_col: col_start,
            last_col: col_end,
            min_x: self.min_x,
            orient_sign: self.orient_sign,
        }
    }

    #[inline]
    fn has_left_clip(&self) -> bool {
        self.min_x <= self.first_col as f64
    }
}

/// Bounds of the pixel window `polygon` can touch, or `None` when nothing can be
/// visited: fewer than three vertices, a non-finite vertex, zero signed area, or a
/// polygon outside the window.
fn prepare_clip(polygon: &[(f64, f64)], rows: (i64, i64), width: i64) -> Option<PreparedClip> {
    if polygon.len() < 3 || rows.0 >= rows.1 || width <= 0 {
        return None;
    }
    let (mut min_x, mut max_x) = (f64::INFINITY, f64::NEG_INFINITY);
    let (mut min_y, mut max_y) = (f64::INFINITY, f64::NEG_INFINITY);
    for &(x, y) in polygon {
        // The public contract is to visit nothing, in every build profile.
        if !(x.is_finite() && y.is_finite()) {
            return None;
        }
        min_x = min_x.min(x);
        max_x = max_x.max(x);
        min_y = min_y.min(y);
        max_y = max_y.max(y);
    }
    if max_x <= 0.0 || min_x >= width as f64 || max_y <= rows.0 as f64 || min_y >= rows.1 as f64 {
        return None;
    }
    let twice_area = signed_twice_area(polygon);
    if !twice_area.is_finite() || twice_area == 0.0 {
        return None;
    }
    let first_row = (min_y.floor() as i64).max(rows.0);
    let last_row = (max_y.ceil() as i64).min(rows.1);
    let first_col = (min_x.floor() as i64).max(0);
    let last_col = (max_x.ceil() as i64).min(width);
    if first_row >= last_row || first_col >= last_col {
        return None;
    }
    Some(PreparedClip {
        first_row,
        last_row,
        first_col,
        last_col,
        min_x,
        orient_sign: if twice_area > 0.0 { 1.0 } else { -1.0 },
    })
}

/// Run `f` on sub-windows of `prep` whose relative row and column indices fit the
/// packed `u64` event key. Stream callers address rasters with `u32` dimensions and
/// always get a single chunk; only the public [`pixel_overlaps`], which accepts any
/// `i64` width, can need more than one.
fn for_each_packed_chunk(prep: &PreparedClip, mut f: impl FnMut(&PreparedClip) -> bool) -> bool {
    let mut r0 = prep.first_row;
    while r0 < prep.last_row {
        let r1 = r0.saturating_add(MAX_PACKED_DIM).min(prep.last_row);
        let mut c0 = prep.first_col;
        while c0 < prep.last_col {
            let c1 = c0.saturating_add(MAX_PACKED_DIM).min(prep.last_col);
            if !f(&prep.with_bounds(r0, r1, c0, c1)) {
                return false;
            }
            c0 = c1;
        }
        r0 = r1;
    }
    true
}

#[inline(always)]
fn make_key(rel_row: usize, rel_col: usize) -> u64 {
    ((rel_row as u64) << 32) | (rel_col as u64)
}

#[inline(always)]
fn snap_unit(area: f64) -> f64 {
    if area >= 1.0 - AREA_EPS {
        1.0
    } else {
        area
    }
}

struct LeftPiece {
    rel_row: usize,
    r: i64,
    ry_a: f64,
    ry_b: f64,
    dir: f64,
    dh: f64,
}

struct ColPiece {
    rel_row: usize,
    rel_col: usize,
    r: i64,
    ry_a: f64,
    ry_b: f64,
    rx_a: f64,
    rx_b: f64,
    dir: f64,
    dh: f64,
}

/// Traverse every polygon edge across `[prep.first_row, prep.last_row) x [prep.first_col, prep.last_col)`
/// using canonical bottom-to-top DDA stepping.
///
/// Returns `false` as soon as `on_col` returns `false`, abandoning the traversal.
#[inline(always)]
fn walk_polygon_dda(
    polygon: &[(f64, f64)],
    prep: &PreparedClip,
    mut on_left: impl FnMut(LeftPiece),
    mut on_col: impl FnMut(ColPiece) -> bool,
) -> bool {
    let first_row = prep.first_row;
    let last_row = prep.last_row;
    let first_col = prep.first_col;
    let last_col = prep.last_col;
    let first_col_f = first_col as f64;
    let last_col_f = last_col as f64;
    let n = polygon.len();

    for i in 0..n {
        let p0 = polygon[i];
        let p1 = polygon[(i + 1) % n];
        if p0.1 == p1.1 {
            continue;
        }
        // Canonicalize bottom-to-top (`ya < yb`) so shared edges between neighboring
        // cells compute bit-identical crossings with exact opposite `dir`.
        let (xa, ya, xb, yb, dir) = if p0.1 < p1.1 {
            (p0.0, p0.1, p1.0, p1.1, prep.orient_sign)
        } else {
            (p1.0, p1.1, p0.0, p0.1, -prep.orient_sign)
        };
        let r_start = (ya.floor() as i64).max(first_row);
        let r_end = (yb.ceil() as i64).min(last_row);
        if r_start >= r_end {
            continue;
        }
        let dx = xb - xa;
        let dy_edge = yb - ya;
        let inv_dy = 1.0 / dy_edge;
        let abs_dy_per_dx = if dx != 0.0 { dy_edge / dx.abs() } else { 0.0 };
        let (x_min_edge, x_max_edge) = if xa <= xb { (xa, xb) } else { (xb, xa) };
        let x_at_y = |y: f64| -> f64 {
            if y <= ya {
                xa
            } else if y >= yb {
                xb
            } else {
                let t = (y - ya) * inv_dy;
                (xa + t * dx).clamp(x_min_edge, x_max_edge)
            }
        };

        let mut y_cur = ya.max(r_start as f64);
        let mut x_cur = x_at_y(y_cur);

        for r in r_start..r_end {
            let r_f = r as f64;
            let y_next = yb.min((r + 1) as f64);
            let x_next = x_at_y(y_next);
            let ry0 = (y_cur - r_f).clamp(0.0, 1.0);
            let ry1 = (y_next - r_f).clamp(0.0, 1.0);
            let row_h = ry1 - ry0;
            if row_h <= 0.0 {
                y_cur = y_next;
                x_cur = x_next;
                continue;
            }
            let rel_row = (r - first_row) as usize;
            let (x_lo, x_hi) = if x_cur <= x_next {
                (x_cur, x_next)
            } else {
                (x_next, x_cur)
            };

            if x_hi <= first_col_f {
                on_left(LeftPiece {
                    rel_row,
                    r,
                    ry_a: ry0,
                    ry_b: ry1,
                    dir,
                    dh: row_h,
                });
            } else if x_lo < last_col_f {
                let c0 = x_lo.floor() as i64;
                if c0 >= first_col && x_hi <= (c0 + 1) as f64 {
                    let cf = c0 as f64;
                    if !on_col(ColPiece {
                        rel_row,
                        rel_col: (c0 - first_col) as usize,
                        r,
                        ry_a: ry0,
                        ry_b: ry1,
                        rx_a: (x_cur - cf).clamp(0.0, 1.0),
                        rx_b: (x_next - cf).clamp(0.0, 1.0),
                        dir,
                        dh: row_h,
                    }) {
                        return false;
                    }
                } else {
                    let x_span = x_hi - x_lo;
                    if x_span > 0.0 {
                        let h_per_x = if abs_dy_per_dx.is_finite() && abs_dy_per_dx > 0.0 {
                            abs_dy_per_dx
                        } else {
                            row_h / x_span
                        };
                        let pos_slope = x_cur < x_next;
                        let mut x_prev = x_lo.max(first_col_f);
                        let mut h_prev = if x_lo < first_col_f {
                            let h_clip = ((first_col_f - x_lo) * h_per_x).min(row_h);
                            if h_clip > 0.0 {
                                let (left_rya, left_ryb) = if pos_slope {
                                    (ry0, (ry0 + h_clip).min(ry1))
                                } else {
                                    ((ry1 - h_clip).max(ry0), ry1)
                                };
                                on_left(LeftPiece {
                                    rel_row,
                                    r,
                                    ry_a: left_rya,
                                    ry_b: left_ryb,
                                    dir,
                                    dh: h_clip,
                                });
                            }
                            h_clip
                        } else {
                            0.0
                        };
                        let c_start = (x_prev.floor() as i64).max(first_col);
                        let c_end = (x_hi.ceil() as i64).min(last_col);
                        for c in c_start..c_end {
                            let cf = c as f64;
                            let x_next_c = x_hi.min((c + 1) as f64);
                            let h_next = if x_next_c >= x_hi {
                                row_h
                            } else {
                                ((x_next_c - x_lo) * h_per_x).min(row_h)
                            };
                            let dh = h_next - h_prev;
                            if dh > 0.0 {
                                let rx_prev = (x_prev - cf).clamp(0.0, 1.0);
                                let rx_next = (x_next_c - cf).clamp(0.0, 1.0);
                                let (ry_a, ry_b, rx_a, rx_b) = if pos_slope {
                                    (
                                        (ry0 + h_prev).clamp(ry0, ry1),
                                        (ry0 + h_next).clamp(ry0, ry1),
                                        rx_prev,
                                        rx_next,
                                    )
                                } else {
                                    (
                                        (ry1 - h_next).clamp(ry0, ry1),
                                        (ry1 - h_prev).clamp(ry0, ry1),
                                        rx_next,
                                        rx_prev,
                                    )
                                };
                                if !on_col(ColPiece {
                                    rel_row,
                                    rel_col: (c - first_col) as usize,
                                    r,
                                    ry_a,
                                    ry_b,
                                    rx_a,
                                    rx_b,
                                    dir,
                                    dh,
                                }) {
                                    return false;
                                }
                            }
                            x_prev = x_next_c;
                            h_prev = h_next;
                        }
                    }
                }
            }

            y_cur = y_next;
            x_cur = x_next;
        }
    }
    true
}

#[inline(always)]
fn sweep_single_row<E: DdaEvent>(
    r: i64,
    first_col: i64,
    last_col: i64,
    mut cover: E::Acc,
    row_events: &[E],
    emit_span: &mut impl FnMut(i64, i64, i64, E::Acc) -> bool,
) -> bool {
    let mut prev_col = first_col;
    let mut i = 0;
    while i < row_events.len() {
        let key = row_events[i].key();
        let col = first_col + (key & 0xffff_ffff) as i64;
        let mut local = row_events[i].local();
        let mut carry = row_events[i].carry();
        i += 1;
        while i < row_events.len() && row_events[i].key() == key {
            local = E::add(local, row_events[i].local());
            carry = E::add(carry, row_events[i].carry());
            i += 1;
        }
        if prev_col < col && !emit_span(r, prev_col, col, cover) {
            return false;
        }
        let area = E::add(cover, local);
        cover = E::add(cover, carry);
        if !emit_span(r, col, col + 1, area) {
            return false;
        }
        prev_col = col + 1;
    }
    prev_col >= last_col || emit_span(r, prev_col, last_col, cover)
}

#[inline(always)]
fn sweep_dda_events<E: DdaEvent>(
    prep: &PreparedClip,
    events: &[E],
    row_carry: &[E::Acc],
    mut emit_span: impl FnMut(i64, i64, i64, E::Acc) -> bool,
) -> bool {
    if prep.has_left_clip() {
        let num_rows = (prep.last_row - prep.first_row) as usize;
        let mut ev_idx = 0;
        for (rel_row, &init_cover) in row_carry.iter().enumerate().take(num_rows) {
            let start = ev_idx;
            while ev_idx < events.len() && (events[ev_idx].key() >> 32) as usize == rel_row {
                ev_idx += 1;
            }
            let r = prep.first_row + rel_row as i64;
            if !sweep_single_row(
                r,
                prep.first_col,
                prep.last_col,
                init_cover,
                &events[start..ev_idx],
                &mut emit_span,
            ) {
                return false;
            }
        }
    } else {
        let mut ev_idx = 0;
        while ev_idx < events.len() {
            let rel_row = (events[ev_idx].key() >> 32) as usize;
            let start = ev_idx;
            ev_idx += 1;
            while ev_idx < events.len() && (events[ev_idx].key() >> 32) as usize == rel_row {
                ev_idx += 1;
            }
            let r = prep.first_row + rel_row as i64;
            if !sweep_single_row(
                r,
                prep.first_col,
                prep.last_col,
                E::Acc::default(),
                &events[start..ev_idx],
                &mut emit_span,
            ) {
                return false;
            }
        }
    }
    true
}

fn visit_overlap_spans_chunk(
    polygon: &[(f64, f64)],
    prep: &PreparedClip,
    scratch: &mut ClipScratch,
    visit_span: &mut impl FnMut(i64, i64, i64, f64) -> bool,
) -> bool {
    scratch.events.clear();
    if prep.has_left_clip() {
        let num_rows = (prep.last_row - prep.first_row) as usize;
        scratch.row_carry.clear();
        scratch.row_carry.resize(num_rows, 0.0);
    }

    let row_carry = &mut scratch.row_carry;
    let events = &mut scratch.events;
    let event_limit = scratch.event_limit.unwrap_or(usize::MAX);
    let walked = walk_polygon_dda(
        polygon,
        prep,
        |left| {
            row_carry[left.rel_row] -= left.dir * left.dh;
        },
        |col| {
            let dy = col.dir * col.dh;
            events.push(CellEvent {
                key: make_key(col.rel_row, col.rel_col),
                local: (0.5 * (col.rx_a + col.rx_b) - 1.0) * dy,
                carry: -dy,
            });
            events.len() <= event_limit
        },
    );
    if !walked {
        return false;
    }

    sort_events_by_key(
        &mut scratch.events,
        &mut scratch.sorted_events,
        &mut scratch.row_offsets,
        (prep.last_row - prep.first_row) as usize,
    );
    sweep_dda_events(
        prep,
        &scratch.events,
        &scratch.row_carry,
        |r, c0, c1, acc| {
            if acc > AREA_EPS {
                visit_span(r, c0, c1, snap_unit(acc))
            } else {
                true
            }
        },
    )
}

const MAX_SMALL_POLY_EDGES: usize = 10;
const SMALL_ROW_INLINE_EVENTS: usize = 16;

#[derive(Clone, Copy)]
struct ScanEdge {
    xa: f64,
    ya: f64,
    xb: f64,
    yb: f64,
    dx: f64,
    inv_dy: f64,
    abs_dy_per_dx: f64,
    x_min_edge: f64,
    x_max_edge: f64,
    dir: f64,
    r_start: i64,
    r_end: i64,
    y_cur: f64,
    x_cur: f64,
}

impl ScanEdge {
    const EMPTY: Self = Self {
        xa: 0.0,
        ya: 0.0,
        xb: 0.0,
        yb: 0.0,
        dx: 0.0,
        inv_dy: 1.0,
        abs_dy_per_dx: 0.0,
        x_min_edge: 0.0,
        x_max_edge: 0.0,
        dir: 0.0,
        r_start: 0,
        r_end: 0,
        y_cur: 0.0,
        x_cur: 0.0,
    };

    #[inline(always)]
    fn x_at_y(&self, y: f64) -> f64 {
        if y <= self.ya {
            self.xa
        } else if y >= self.yb {
            self.xb
        } else {
            let t = (y - self.ya) * self.inv_dy;
            (self.xa + t * self.dx).clamp(self.x_min_edge, self.x_max_edge)
        }
    }
}

/// Row-by-row stack-buffered scanline DDA for small polygons (`polygon.len() <= 10`,
/// covering un-traced H3, S2, A5, and HEALPix cells). Emits the exact same Green's
/// theorem events as [`visit_overlap_spans_chunk`] while sorting only the 2–6 events
/// belonging to each pixel row instead of materializing and sorting the whole polygon.
fn visit_overlap_spans_small(
    polygon: &[(f64, f64)],
    prep: &PreparedClip,
    scratch: &mut ClipScratch,
    visit_span: &mut impl FnMut(i64, i64, i64, f64) -> bool,
) -> bool {
    let first_row = prep.first_row;
    let last_row = prep.last_row;
    let first_col = prep.first_col;
    let last_col = prep.last_col;
    let first_col_f = first_col as f64;
    let last_col_f = last_col as f64;
    let n = polygon.len();

    let mut edges = [ScanEdge::EMPTY; MAX_SMALL_POLY_EDGES];
    let mut edge_count = 0usize;
    let mut min_r = last_row;
    let mut max_r = first_row;

    for i in 0..n {
        let p0 = polygon[i];
        let p1 = polygon[(i + 1) % n];
        if p0.1 == p1.1 {
            continue;
        }
        let (xa, ya, xb, yb, dir) = if p0.1 < p1.1 {
            (p0.0, p0.1, p1.0, p1.1, prep.orient_sign)
        } else {
            (p1.0, p1.1, p0.0, p0.1, -prep.orient_sign)
        };
        let r_start = (ya.floor() as i64).max(first_row);
        let r_end = (yb.ceil() as i64).min(last_row);
        if r_start >= r_end {
            continue;
        }
        let dx = xb - xa;
        let dy_edge = yb - ya;
        let inv_dy = 1.0 / dy_edge;
        let abs_dy_per_dx = if dx != 0.0 { dy_edge / dx.abs() } else { 0.0 };
        let (x_min_edge, x_max_edge) = if xa <= xb { (xa, xb) } else { (xb, xa) };
        let y_cur = ya.max(r_start as f64);
        let mut edge = ScanEdge {
            xa,
            ya,
            xb,
            yb,
            dx,
            inv_dy,
            abs_dy_per_dx,
            x_min_edge,
            x_max_edge,
            dir,
            r_start,
            r_end,
            y_cur,
            x_cur: 0.0,
        };
        edge.x_cur = edge.x_at_y(y_cur);
        edges[edge_count] = edge;
        edge_count += 1;
        min_r = min_r.min(r_start);
        max_r = max_r.max(r_end);
    }

    if edge_count == 0 {
        return true;
    }

    let row_lo = if prep.has_left_clip() {
        first_row
    } else {
        min_r
    };
    let row_hi = if prep.has_left_clip() {
        last_row
    } else {
        max_r
    };

    let mut inline_events = [CellEvent {
        key: 0,
        local: 0.0,
        carry: 0.0,
    }; SMALL_ROW_INLINE_EVENTS];

    for r in row_lo..row_hi {
        let r_f = r as f64;
        let r_next = (r + 1) as f64;
        let mut row_cover = 0.0_f64;
        let mut inline_len = 0usize;
        let mut spilled = false;

        let mut push_event = |rel_col: usize, rx_a: f64, rx_b: f64, dy: f64| {
            let ev = CellEvent {
                key: rel_col as u64,
                local: (0.5 * (rx_a + rx_b) - 1.0) * dy,
                carry: -dy,
            };
            if !spilled {
                if inline_len < SMALL_ROW_INLINE_EVENTS {
                    inline_events[inline_len] = ev;
                    inline_len += 1;
                    return;
                }
                scratch.events.clear();
                scratch
                    .events
                    .extend_from_slice(&inline_events[..inline_len]);
                spilled = true;
            }
            scratch.events.push(ev);
        };

        for edge in &mut edges[..edge_count] {
            if r < edge.r_start || r >= edge.r_end {
                continue;
            }
            let (y_next, row_h) = if edge.y_cur == r_f && edge.yb >= r_next {
                (r_next, 1.0)
            } else {
                let yn = edge.yb.min(r_next);
                let ry0 = (edge.y_cur - r_f).clamp(0.0, 1.0);
                let ry1 = (yn - r_f).clamp(0.0, 1.0);
                (yn, ry1 - ry0)
            };
            let x_next = edge.x_at_y(y_next);
            if row_h > 0.0 {
                let x_cur = edge.x_cur;
                let dir = edge.dir;
                let (x_lo, x_hi) = if x_cur <= x_next {
                    (x_cur, x_next)
                } else {
                    (x_next, x_cur)
                };
                if x_hi <= first_col_f {
                    row_cover -= dir * row_h;
                } else if x_lo < last_col_f {
                    let c0 = x_lo.floor() as i64;
                    if c0 >= first_col && x_hi <= (c0 + 1) as f64 {
                        let cf = c0 as f64;
                        push_event(
                            (c0 - first_col) as usize,
                            (x_cur - cf).clamp(0.0, 1.0),
                            (x_next - cf).clamp(0.0, 1.0),
                            dir * row_h,
                        );
                    } else {
                        let x_span = x_hi - x_lo;
                        if x_span > 0.0 {
                            let h_per_x =
                                if edge.abs_dy_per_dx.is_finite() && edge.abs_dy_per_dx > 0.0 {
                                    edge.abs_dy_per_dx
                                } else {
                                    row_h / x_span
                                };
                            let pos_slope = x_cur < x_next;
                            let mut x_prev = x_lo.max(first_col_f);
                            let mut h_prev = if x_lo < first_col_f {
                                let h_clip = ((first_col_f - x_lo) * h_per_x).min(row_h);
                                if h_clip > 0.0 {
                                    row_cover -= dir * h_clip;
                                }
                                h_clip
                            } else {
                                0.0
                            };
                            let c_start = (x_prev.floor() as i64).max(first_col);
                            let c_end = (x_hi.ceil() as i64).min(last_col);
                            if x_lo >= first_col_f && x_hi <= c_end as f64 && c_start + 2 == c_end {
                                let c0_f = c_start as f64;
                                let x_mid = (c_start + 1) as f64;
                                let h_mid = ((x_mid - x_lo) * h_per_x).min(row_h);
                                if h_mid > 0.0 {
                                    let rx_prev = (x_lo - c0_f).clamp(0.0, 1.0);
                                    let (rx_a, rx_b) = if pos_slope {
                                        (rx_prev, 1.0)
                                    } else {
                                        (1.0, rx_prev)
                                    };
                                    push_event(
                                        (c_start - first_col) as usize,
                                        rx_a,
                                        rx_b,
                                        dir * h_mid,
                                    );
                                }
                                let dh1 = row_h - h_mid;
                                if dh1 > 0.0 {
                                    let rx_next = (x_hi - x_mid).clamp(0.0, 1.0);
                                    let (rx_a, rx_b) = if pos_slope {
                                        (0.0, rx_next)
                                    } else {
                                        (rx_next, 0.0)
                                    };
                                    push_event(
                                        (c_start + 1 - first_col) as usize,
                                        rx_a,
                                        rx_b,
                                        dir * dh1,
                                    );
                                }
                            } else {
                                for c in c_start..c_end {
                                    let cf = c as f64;
                                    let x_next_c = x_hi.min((c + 1) as f64);
                                    let h_next = if x_next_c >= x_hi {
                                        row_h
                                    } else {
                                        ((x_next_c - x_lo) * h_per_x).min(row_h)
                                    };
                                    let dh = h_next - h_prev;
                                    if dh > 0.0 {
                                        let rx_prev = (x_prev - cf).clamp(0.0, 1.0);
                                        let rx_next = (x_next_c - cf).clamp(0.0, 1.0);
                                        let (rx_a, rx_b) = if pos_slope {
                                            (rx_prev, rx_next)
                                        } else {
                                            (rx_next, rx_prev)
                                        };
                                        push_event((c - first_col) as usize, rx_a, rx_b, dir * dh);
                                    }
                                    x_prev = x_next_c;
                                    h_prev = h_next;
                                }
                            }
                        }
                    }
                }
            }
            edge.y_cur = y_next;
            edge.x_cur = x_next;
        }

        let mut emit = |row: i64, c0: i64, c1: i64, acc: f64| {
            if acc > AREA_EPS {
                visit_span(row, c0, c1, snap_unit(acc))
            } else {
                true
            }
        };
        if !spilled {
            if inline_len == 0 {
                if !emit(r, first_col, last_col, row_cover) {
                    return false;
                }
            } else if inline_len == 2 {
                let (e0, e1) = if inline_events[0].key <= inline_events[1].key {
                    (inline_events[0], inline_events[1])
                } else {
                    (inline_events[1], inline_events[0])
                };
                if row_cover == 0.0 && e0.key != e1.key {
                    let col0 = first_col + e0.key as i64;
                    let col1 = first_col + e1.key as i64;
                    if !emit(r, col0, col0 + 1, e0.local) {
                        return false;
                    }
                    let cover1 = e0.carry;
                    if col0 + 1 < col1 && !emit(r, col0 + 1, col1, cover1) {
                        return false;
                    }
                    if !emit(r, col1, col1 + 1, cover1 + e1.local) {
                        return false;
                    }
                    let cover2 = cover1 + e1.carry;
                    if col1 + 1 < last_col
                        && cover2 > AREA_EPS
                        && !emit(r, col1 + 1, last_col, cover2)
                    {
                        return false;
                    }
                    continue;
                }
                inline_events[0] = e0;
                inline_events[1] = e1;
                if !sweep_single_row(
                    r,
                    first_col,
                    last_col,
                    row_cover,
                    &inline_events[..2],
                    &mut emit,
                ) {
                    return false;
                }
            } else {
                if inline_len > 2 {
                    insertion_sort_by_key(&mut inline_events[..inline_len]);
                }
                if !sweep_single_row(
                    r,
                    first_col,
                    last_col,
                    row_cover,
                    &inline_events[..inline_len],
                    &mut emit,
                ) {
                    return false;
                }
            }
        } else {
            scratch.events.sort_unstable_by_key(|e| e.key);
            if !sweep_single_row(
                r,
                first_col,
                last_col,
                row_cover,
                &scratch.events,
                &mut emit,
            ) {
                return false;
            }
        }
    }
    true
}

/// Visit every pixel and horizontal interior span covered by `polygon` within
/// `0 <= c < width` and `rows.0 <= r < rows.1`.
///
/// `visit(row, col_start, col_end, area)` is called in row-major order for
/// contiguous uniform-coverage runs `[col_start, col_end)` (`col_start < col_end`),
/// including single boundary pixels (`col_end == col_start + 1`).
/// Returns `false` immediately if `visit` returns `false`.
pub(super) fn visit_overlap_spans_into(
    polygon: &[(f64, f64)],
    rows: (i64, i64),
    width: i64,
    scratch: &mut ClipScratch,
    mut visit: impl FnMut(i64, i64, i64, f64) -> bool,
) -> bool {
    let Some(prep) = prepare_clip(polygon, rows, width) else {
        return true;
    };
    if polygon.len() <= MAX_SMALL_POLY_EDGES
        && scratch.event_limit.is_none()
        && (prep.last_col - prep.first_col) <= 256
    {
        return for_each_packed_chunk(&prep, |chunk| {
            visit_overlap_spans_small(polygon, chunk, scratch, &mut visit)
        });
    }
    for_each_packed_chunk(&prep, |chunk| {
        visit_overlap_spans_chunk(polygon, chunk, scratch, &mut visit)
    })
}

/// Visit every pixel overlapped by `polygon` with `rows.0 <= r < rows.1` and
/// `0 <= c < width` and area `1e-14 < area <= 1`, as `visit(row, col, area)` (the same
/// row-first order as the span visitors). Returns `false` immediately when `visit`
/// declines an overlap.
pub(super) fn visit_overlaps(
    polygon: &[(f64, f64)],
    rows: (i64, i64),
    width: i64,
    scratch: &mut ClipScratch,
    mut visit: impl FnMut(i64, i64, f64) -> bool,
) -> bool {
    visit_overlap_spans_into(polygon, rows, width, scratch, |r, c0, c1, area| {
        for c in c0..c1 {
            if !visit(r, c, area) {
                return false;
            }
        }
        true
    })
}

/// For a polygon in pixel coordinates (pixel `(c, r)` is the unit square
/// `[c, c + 1] x [r, r + 1]`), call `visit(c, r, area)` for every pixel with
/// `rows.0 <= r < rows.1` and `0 <= c < width` that the polygon overlaps, with the
/// overlapped area. The polygon may be convex or concave, in either orientation; it
/// must not self-intersect.
///
/// Reported areas satisfy `1e-14 < area <= 1`: an overlap of at most `1e-14` of a pixel
/// is indistinguishable from rounding noise in the sweep and is skipped. Polygons with
/// fewer than three vertices, a non-finite vertex, or zero area visit nothing.
pub fn pixel_overlaps(
    polygon: &[(f64, f64)],
    rows: (i64, i64),
    width: i64,
    mut visit: impl FnMut(i64, i64, f64),
) {
    let mut scratch = ClipScratch::default();
    visit_overlaps(polygon, rows, width, &mut scratch, |r, c, area| {
        visit(c, r, area);
        true
    });
}

#[allow(clippy::too_many_arguments)]
fn visit_ground_area_spans_chunk(
    polygon: &[(f64, f64)],
    prep: &PreparedClip,
    rows_start: i64,
    gt: &GeoTransform,
    row_areas: &[f64],
    scratch: &mut ClipScratch,
    visit_span: &mut impl FnMut(i64, i64, i64, f64, f64) -> bool,
) -> bool {
    scratch.ground_events.clear();
    if prep.has_left_clip() {
        let num_rows = (prep.last_row - prep.first_row) as usize;
        scratch.ground_row_carry.clear();
        scratch.ground_row_carry.resize(num_rows, (0.0, 0.0));
    }

    let ground_row_carry = &mut scratch.ground_row_carry;
    let ground_events = &mut scratch.ground_events;
    let event_limit = scratch.event_limit.unwrap_or(usize::MAX);
    let walked = walk_polygon_dda(
        polygon,
        prep,
        |left| {
            let full_m2 = if left.ry_a == 0.0 && left.ry_b == 1.0 {
                row_areas[(left.r - rows_start) as usize]
            } else {
                let r_f = left.r as f64;
                segment_ellipsoidal_integrals(gt, 0.0, r_f + left.ry_a, 0.0, r_f + left.ry_b).1
            };
            let entry = &mut ground_row_carry[left.rel_row];
            entry.0 -= left.dir * left.dh;
            entry.1 -= left.dir * full_m2;
        },
        |col| {
            let r_f = col.r as f64;
            let (seg_local_m2, seg_full_m2) = segment_ellipsoidal_integrals(
                gt,
                col.rx_a,
                r_f + col.ry_a,
                col.rx_b,
                r_f + col.ry_b,
            );
            let dy = col.dir * col.dh;
            ground_events.push(GroundCellEvent {
                key: make_key(col.rel_row, col.rel_col),
                local_frac: (0.5 * (col.rx_a + col.rx_b) - 1.0) * dy,
                carry_frac: -dy,
                local_m2: -col.dir * seg_local_m2,
                carry_m2: -col.dir * seg_full_m2,
            });
            ground_events.len() <= event_limit
        },
    );
    if !walked {
        return false;
    }

    sort_events_by_key(
        &mut scratch.ground_events,
        &mut scratch.sorted_ground_events,
        &mut scratch.row_offsets,
        (prep.last_row - prep.first_row) as usize,
    );
    sweep_dda_events(
        prep,
        &scratch.ground_events,
        &scratch.ground_row_carry,
        |r, c0, c1, (frac, m2)| {
            let row_area = row_areas[(r - rows_start) as usize];
            if frac >= 1.0 - AREA_EPS {
                visit_span(r, c0, c1, 1.0, row_area)
            } else if frac > AREA_EPS && m2 > row_area * AREA_EPS {
                visit_span(r, c0, c1, frac, m2.min(row_area))
            } else {
                true
            }
        },
    )
}

/// Visit every pixel and horizontal interior span covered by `polygon` on a north-up
/// WGS84 raster, yielding `(row, col_start, col_end, fraction, ellipsoidal_m2)`
/// without per-pixel polygon clipping.
#[allow(clippy::too_many_arguments)]
pub(super) fn visit_ground_area_spans_into(
    polygon: &[(f64, f64)],
    rows: (i64, i64),
    width: i64,
    gt: &GeoTransform,
    row_areas: &[f64],
    scratch: &mut ClipScratch,
    mut visit: impl FnMut(i64, i64, i64, f64, f64) -> bool,
) -> bool {
    let Some(prep) = prepare_clip(polygon, rows, width) else {
        return true;
    };
    debug_assert_eq!(row_areas.len(), (rows.1 - rows.0) as usize);
    for_each_packed_chunk(&prep, |chunk| {
        visit_ground_area_spans_chunk(polygon, chunk, rows.0, gt, row_areas, scratch, &mut visit)
    })
}

/// Moments of the part of a pixel right of an edge running from `(rx_a, ry_a)` to
/// `(rx_b, ry_b)` (offsets in the pixel, `ry_a < ry_b`), between those rows.
fn moments_right_of_edge(rx_a: f64, ry_a: f64, rx_b: f64, ry_b: f64) -> OverlapMoments {
    let dh = ry_b - ry_a;
    let (mut mx, mut my) = (0.0, 0.0);
    // Two-point Gauss-Legendre quadrature, exact for these quadratics.
    for t in [0.211_324_865_405_187_1, 0.788_675_134_594_812_9] {
        let rx = (rx_b - rx_a).mul_add(t, rx_a);
        let ry = dh.mul_add(t, ry_a);
        mx += 0.25 * dh * rx * (1.0 - rx);
        my += 0.5 * dh * (1.0 - rx) * (ry - 0.5);
    }
    ((1.0 - 0.5 * (rx_a + rx_b)) * dh, mx, my)
}

fn visit_moment_spans_chunk(
    polygon: &[(f64, f64)],
    prep: &PreparedClip,
    scratch: &mut ClipScratch,
    visit_span: &mut impl FnMut(i64, i64, i64, OverlapMoments) -> bool,
) -> bool {
    let num_rows = (prep.last_row - prep.first_row) as usize;
    scratch.moment_events.clear();
    if prep.has_left_clip() {
        scratch.moment_row_carry.clear();
        scratch
            .moment_row_carry
            .resize(num_rows, OverlapMoments::default());
    }
    let row_carry = &mut scratch.moment_row_carry;
    let events = &mut scratch.moment_events;
    let event_limit = scratch.event_limit.unwrap_or(usize::MAX);
    // Each edge takes or gives everything to its right, by its direction.
    let signed = |dir: f64, m: OverlapMoments| (-dir * m.0, -dir * m.1, -dir * m.2);
    let walked = walk_polygon_dda(
        polygon,
        prep,
        |left| {
            let full = moments_right_of_edge(0.0, left.ry_a, 0.0, left.ry_b);
            let entry = &mut row_carry[left.rel_row];
            *entry = MomentEvent::add(*entry, signed(left.dir, full));
        },
        |col| {
            events.push(MomentEvent {
                key: make_key(col.rel_row, col.rel_col),
                local: signed(
                    col.dir,
                    moments_right_of_edge(col.rx_a, col.ry_a, col.rx_b, col.ry_b),
                ),
                carry: signed(col.dir, moments_right_of_edge(0.0, col.ry_a, 0.0, col.ry_b)),
            });
            events.len() <= event_limit
        },
    );
    if !walked {
        return false;
    }
    sort_events_by_key(
        &mut scratch.moment_events,
        &mut scratch.sorted_moment_events,
        &mut scratch.row_offsets,
        num_rows,
    );
    sweep_dda_events(
        prep,
        &scratch.moment_events,
        &scratch.moment_row_carry,
        |r, c0, c1, moments| {
            if moments.0 >= 1.0 - AREA_EPS {
                visit_span(r, c0, c1, (1.0, 0.0, 0.0))
            } else {
                moments.0 <= AREA_EPS || visit_span(r, c0, c1, moments)
            }
        },
    )
}

/// [`visit_overlap_spans_into`] with the moments of every overlap.
pub(super) fn visit_moment_spans_into(
    polygon: &[(f64, f64)],
    rows: (i64, i64),
    width: i64,
    scratch: &mut ClipScratch,
    mut visit: impl FnMut(i64, i64, i64, OverlapMoments) -> bool,
) -> bool {
    let Some(prep) = prepare_clip(polygon, rows, width) else {
        return true;
    };
    for_each_packed_chunk(&prep, |chunk| {
        visit_moment_spans_chunk(polygon, chunk, scratch, &mut visit)
    })
}

/// A horizontal run of pixels `[start, end)` in a row-major linear pixel index,
/// carrying an additive per-pixel payload (e.g. overlap area).
pub(super) trait PixelRun: Copy {
    fn start(&self) -> u64;
    fn end(&self) -> u64;
    /// The same payload over `[start, end)`.
    fn with_range(self, start: u64, end: u64) -> Self;
    /// Payload of a pixel covered by both `self` and `other`.
    fn add_payload(self, other: Self) -> Self;
}

/// Make `runs[from..]` disjoint: wherever runs overlap (pieces of one cell split at
/// the antimeridian can reach the same pixel), each pixel appears once with the
/// summed payload. Runs are left sorted by start. Disjoint runs keep their full
/// length, and nothing is expanded to single pixels, so the result holds at most
/// `2 * n - 1` runs for `n` inputs.
///
/// Runs never span rows, so splitting at run endpoints never yields a cross-row run.
pub(super) fn merge_overlapping_runs<R: PixelRun>(runs: &mut Vec<R>, from: usize) {
    runs[from..].sort_by_key(PixelRun::start);
    let mut max_end = 0;
    let overlapping = runs[from..].iter().any(|run| {
        let overlaps = run.start() < max_end;
        max_end = max_end.max(run.end());
        overlaps
    });
    if !overlapping {
        return;
    }
    let sorted: Vec<R> = runs.drain(from..).collect();
    let mut bounds: Vec<u64> = sorted.iter().flat_map(|r| [r.start(), r.end()]).collect();
    bounds.sort_unstable();
    bounds.dedup();
    // Runs of one piece are disjoint, so at most `pieces` runs are active at once.
    let mut active: Vec<R> = Vec::new();
    let mut next = 0;
    for window in bounds.windows(2) {
        let (lo, hi) = (window[0], window[1]);
        active.retain(|run| run.end() > lo);
        while next < sorted.len() && sorted[next].start() == lo {
            active.push(sorted[next]);
            next += 1;
        }
        if let Some((&first, rest)) = active.split_first() {
            let merged = rest.iter().fold(first, |acc, &run| acc.add_payload(run));
            runs.push(merged.with_range(lo, hi));
        }
    }
}

#[cfg(test)]
mod tests;
