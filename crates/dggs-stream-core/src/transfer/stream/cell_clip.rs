//! Clipping one cell's polygons against a row window, shared by weighted overlay
//! and ground-area overlay. They differ only in what a clipped span reports (its
//! planar overlap, or that plus its ellipsoidal area) and in what they accumulate.

use super::geometry::{project_cell_polygons_with_hint, ProjectedCell, ProjectedRings};
use super::*;
use crate::raster::geotransform::GeoTransform;
use crate::transfer::clip::{
    visit_ground_area_spans_into, visit_moment_spans_into, OverlapMoments,
};

/// The row window a cell is clipped against.
pub(super) struct CellView<'a> {
    pub(super) grid: GridKind,
    pub(super) tile: &'a TileDescriptor,
    pub(super) window: &'a RowWindow,
    pub(super) longitude_bounds: Option<(f64, f64)>,
    pub(super) corners_always_suffice: bool,
    pub(super) rows: (i64, i64),
    pub(super) cols: Range<u32>,
}

/// A cell's polygons projected into the window's pixel space.
pub(super) enum CellRings {
    /// `copies` rings (one per longitude copy) reaching the window; the cell's
    /// polygons span `start_row..end_row` and `start_col..end_col` on the tile and
    /// intersect `clipped_cols x clipped_rows`.
    Ready {
        copies: usize,
        start_row: i64,
        end_row: i64,
        start_col: i64,
        end_col: i64,
        clipped_cols: Range<u32>,
        clipped_rows: Range<u32>,
    },
    /// At least one ring bounds a region in the window, all of it NoData.
    NoData { end_row: i64 },
    /// No ring reaches the window.
    Empty { end_row: i64 },
    /// The cell encloses a pole.
    Pole,
    /// The cell's boundary could not be projected.
    Failed,
}

/// Project `cell` into `rings` and check its rings against the window: their
/// bounding boxes must meet it and, when `check_data`, cover valid data in it.
pub(super) fn project_cell(
    view: &CellView<'_>,
    cell: u64,
    check_data: bool,
    rings: &mut ProjectedRings,
) -> CellRings {
    let copies = match project_cell_polygons_with_hint(
        view.grid,
        cell,
        view.tile,
        view.longitude_bounds,
        view.corners_always_suffice,
        rings,
    ) {
        ProjectedCell::Polygons { count } => count,
        ProjectedCell::Pole => return CellRings::Pole,
        ProjectedCell::Failed => return CellRings::Failed,
    };
    if copies == 0 {
        return CellRings::Empty { end_row: i64::MIN };
    }
    let mut first_row = f64::INFINITY;
    let mut last_row = f64::NEG_INFINITY;
    let mut first_col = f64::INFINITY;
    let mut last_col = f64::NEG_INFINITY;
    let mut any_overlap = false;
    let mut any_data = false;
    let mut clipped_c0 = u32::MAX;
    let mut clipped_c1 = 0u32;
    let mut clipped_r0 = u32::MAX;
    let mut clipped_r1 = 0u32;
    for copy in 0..copies {
        let poly = rings.ring(copy);
        let mut min_x = f64::INFINITY;
        let mut max_x = f64::NEG_INFINITY;
        let mut min_y = f64::INFINITY;
        let mut max_y = f64::NEG_INFINITY;
        for &(x, y) in poly {
            min_x = min_x.min(x);
            max_x = max_x.max(x);
            min_y = min_y.min(y);
            max_y = max_y.max(y);
            first_row = first_row.min(y);
            last_row = last_row.max(y);
            first_col = first_col.min(x);
            last_col = last_col.max(x);
        }
        let bx0 = min_x.max(f64::from(view.cols.start));
        let bx1 = max_x.min(f64::from(view.cols.end));
        let by0 = min_y.max(view.rows.0 as f64);
        let by1 = max_y.min(view.rows.1 as f64);
        if bx0 < bx1 && by0 < by1 {
            any_overlap = true;
            if !any_data {
                any_data = !check_data || view.window.bbox_has_any_data(bx0, bx1, by0, by1);
            }
            clipped_c0 = clipped_c0.min(bx0.floor() as u32);
            clipped_c1 = clipped_c1.max((bx1.ceil() as u32).min(view.cols.end));
            clipped_r0 = clipped_r0.min(by0.floor() as u32);
            clipped_r1 = clipped_r1.max((by1.ceil() as u32).min(view.rows.1 as u32));
        }
    }
    let start_row = first_row.floor() as i64;
    let end_row = last_row.ceil() as i64;
    let start_col = first_col.floor() as i64;
    let end_col = last_col.ceil() as i64;
    if any_data {
        CellRings::Ready {
            copies,
            start_row,
            end_row,
            start_col,
            end_col,
            clipped_cols: clipped_c0..clipped_c1,
            clipped_rows: clipped_r0..clipped_r1,
        }
    } else if any_overlap {
        CellRings::NoData { end_row }
    } else {
        CellRings::Empty { end_row }
    }
}

/// What a clipped span reports for each of its pixels. Additive, so the
/// contributions of a cell's longitude copies to one pixel can be summed.
pub(super) trait SpanPayload: Copy {
    fn add(self, other: Self) -> Self;
}

/// Planar overlap, as a fraction of a pixel.
impl SpanPayload for f64 {
    #[inline]
    fn add(self, other: Self) -> Self {
        self + other
    }
}

/// Planar overlap and ellipsoidal area in m².
impl SpanPayload for (f64, f64) {
    #[inline]
    fn add(self, other: Self) -> Self {
        (self.0 + other.0, self.1 + other.1)
    }
}

/// Planar overlap and its moments about the pixel's center.
impl SpanPayload for OverlapMoments {
    #[inline]
    fn add(self, other: Self) -> Self {
        (self.0 + other.0, self.1 + other.1, self.2 + other.2)
    }
}

/// Clips one ring against the window, visiting `(row, col_start, col_end, payload)`
/// spans of pixels with the same per-pixel payload. Returns `false` when the
/// visitor stops or the ring cannot be clipped.
pub(super) trait SpanClipper {
    type Payload: SpanPayload;
    fn clip(
        &mut self,
        ring: &[(f64, f64)],
        visit: impl FnMut(i64, i64, i64, Self::Payload) -> bool,
    ) -> bool;
}

/// Overlaps below this fraction of a pixel are rounding noise.
const MIN_OVERLAP: f64 = 1e-12;

/// Weighted overlay: each span's planar overlap.
pub(super) struct OverlapClipper<'a> {
    pub(super) rows: (i64, i64),
    pub(super) width: i64,
    pub(super) scratch: &'a mut ClipScratch,
}

impl SpanClipper for OverlapClipper<'_> {
    type Payload = f64;
    #[inline]
    fn clip(
        &mut self,
        ring: &[(f64, f64)],
        mut visit: impl FnMut(i64, i64, i64, f64) -> bool,
    ) -> bool {
        visit_overlap_spans_into(ring, self.rows, self.width, self.scratch, |r, c0, c1, a| {
            a <= MIN_OVERLAP || visit(r, c0, c1, a)
        })
    }
}

/// Ground-area overlay on a north-up WGS84 raster: each span's planar overlap
/// and ellipsoidal area (the clipper skips its own rounding noise).
pub(super) struct GroundAreaClipper<'a> {
    pub(super) rows: (i64, i64),
    pub(super) width: i64,
    pub(super) gt: &'a GeoTransform,
    /// Full pixel area of each window row, in m².
    pub(super) row_areas: &'a [f64],
    pub(super) scratch: &'a mut ClipScratch,
}

impl SpanClipper for GroundAreaClipper<'_> {
    type Payload = (f64, f64);
    #[inline]
    fn clip(
        &mut self,
        ring: &[(f64, f64)],
        mut visit: impl FnMut(i64, i64, i64, (f64, f64)) -> bool,
    ) -> bool {
        visit_ground_area_spans_into(
            ring,
            self.rows,
            self.width,
            self.gt,
            self.row_areas,
            self.scratch,
            |r, c0, c1, fraction, m2| visit(r, c0, c1, (fraction, m2)),
        )
    }
}

/// Ground-area overlay on any other raster: each span's planar overlap and moments, which
/// weigh the pixels' own areas.
pub(super) struct MomentClipper<'a> {
    pub(super) rows: (i64, i64),
    pub(super) width: i64,
    pub(super) scratch: &'a mut ClipScratch,
}

impl SpanClipper for MomentClipper<'_> {
    type Payload = OverlapMoments;
    #[inline]
    fn clip(
        &mut self,
        ring: &[(f64, f64)],
        mut visit: impl FnMut(i64, i64, i64, OverlapMoments) -> bool,
    ) -> bool {
        visit_moment_spans_into(ring, self.rows, self.width, self.scratch, |r, c0, c1, m| {
            m.0 <= MIN_OVERLAP || visit(r, c0, c1, m)
        })
    }
}

/// A span buffered from one longitude copy of a cell, keyed by window row and
/// column so runs of different rows never merge.
#[derive(Clone, Copy)]
pub(super) struct SeamRun<P> {
    start: u64,
    end: u64,
    payload: P,
}

impl<P> SeamRun<P> {
    const COLUMN_BITS: u32 = 32;

    fn new(row_offset: i64, c0: i64, c1: i64, payload: P) -> Self {
        debug_assert!(row_offset >= 0 && 0 <= c0 && c0 < c1 && c1 < 1 << Self::COLUMN_BITS);
        let row = (row_offset as u64) << Self::COLUMN_BITS;
        Self {
            start: row | c0 as u64,
            end: row | c1 as u64,
            payload,
        }
    }

    /// `(row offset, col_start, col_end)`.
    fn span(&self) -> (i64, i64, i64) {
        let mask = (1u64 << Self::COLUMN_BITS) - 1;
        (
            (self.start >> Self::COLUMN_BITS) as i64,
            (self.start & mask) as i64,
            (self.end & mask) as i64,
        )
    }
}

impl<P: SpanPayload> PixelRun for SeamRun<P> {
    fn start(&self) -> u64 {
        self.start
    }
    fn end(&self) -> u64 {
        self.end
    }
    fn with_range(self, start: u64, end: u64) -> Self {
        Self { start, end, ..self }
    }
    fn add_payload(self, other: Self) -> Self {
        Self {
            payload: self.payload.add(other.payload),
            ..self
        }
    }
}

/// Visit the spans of a cell's `copies` rings. One ring is visited straight from
/// the clipper. Several (a cell split at the antimeridian) are buffered in `seam`
/// and merged first, so a pixel two copies reach is visited once with their
/// summed payload, as variance needs. Returns `false` when a ring cannot be
/// clipped, or when the visitor stops the single-ring clip.
pub(super) fn visit_cell_spans<C: SpanClipper>(
    clipper: &mut C,
    rings: &ProjectedRings,
    copies: usize,
    first_row: i64,
    seam: &mut Vec<SeamRun<C::Payload>>,
    mut visit: impl FnMut(i64, i64, i64, C::Payload) -> bool,
) -> bool {
    if copies == 1 {
        return clipper.clip(rings.ring(0), visit);
    }
    seam.clear();
    for copy in 0..copies {
        let completed = clipper.clip(rings.ring(copy), |r, c0, c1, payload| {
            seam.push(SeamRun::new(r - first_row, c0, c1, payload));
            true
        });
        if !completed {
            return false;
        }
    }
    merge_overlapping_runs(seam, 0);
    for run in seam.iter() {
        let (row_offset, c0, c1) = run.span();
        if !visit(first_row + row_offset, c0, c1, run.payload) {
            break;
        }
    }
    true
}

/// Statically dispatched driver for visiting one cell's planar overlap spans inside
/// a typed single-chunk accumulator fast path: by clipping its rings, or by replaying
/// spans an [`super::overlap_cache::OverlapCache`] kept from an earlier clip.
#[doc(hidden)]
pub struct DirectSpanDriver<'a>(pub(super) SpanDriver<'a>);

pub(super) enum SpanDriver<'a> {
    Clip {
        rows: (i64, i64),
        width: i64,
        rings: &'a ProjectedRings,
        copies: usize,
        scratch: &'a mut ClipScratch,
        seam: &'a mut Vec<SeamRun<f64>>,
    },
    Replay {
        runs: &'a [OverlapRun],
        first_row: i64,
        width: i64,
        skip_variance: bool,
    },
}

impl DirectSpanDriver<'_> {
    #[inline(always)]
    pub(super) fn drive(self, mut visit: impl FnMut(i64, i64, i64, f64) -> bool) -> bool {
        match self.0 {
            SpanDriver::Clip {
                rows,
                width,
                rings,
                copies,
                scratch,
                seam,
            } => {
                let mut clipper = OverlapClipper {
                    rows,
                    width,
                    scratch,
                };
                visit_cell_spans(&mut clipper, rings, copies, rows.0, seam, visit)
            }
            SpanDriver::Replay {
                runs,
                first_row,
                width,
                ..
            } => runs.iter().all(|run| {
                let pixel = i64::from(run.pixel);
                let col = pixel % width;
                visit(
                    first_row + pixel / width,
                    col,
                    col + i64::from(run.len),
                    run.area,
                )
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seam_runs_keep_rows_apart_and_sum_shared_pixels() {
        let mut runs = vec![
            SeamRun::new(0, 2, 6, (0.5, 10.0)),
            SeamRun::new(0, 4, 8, (0.25, 5.0)),
            // A later row starting at a lower column never merges with row 0.
            SeamRun::new(1, 0, 3, (1.0, 20.0)),
        ];
        merge_overlapping_runs(&mut runs, 0);
        let spans: Vec<_> = runs.iter().map(|r| (r.span(), r.payload)).collect();
        assert_eq!(
            spans,
            vec![
                ((0, 2, 4), (0.5, 10.0)),
                ((0, 4, 6), (0.75, 15.0)),
                ((0, 6, 8), (0.25, 5.0)),
                ((1, 0, 3), (1.0, 20.0)),
            ]
        );
    }

    #[test]
    fn moments_of_shared_pixels_sum_part_by_part() {
        let mut runs = vec![
            SeamRun::new(0, 2, 4, (0.5, 0.125, -0.25)),
            SeamRun::new(0, 3, 4, (0.25, 0.5, 0.75)),
        ];
        merge_overlapping_runs(&mut runs, 0);
        let spans: Vec<_> = runs.iter().map(|r| (r.span(), r.payload)).collect();
        assert_eq!(
            spans,
            vec![
                ((0, 2, 3), (0.5, 0.125, -0.25)),
                ((0, 3, 4), (0.75, 0.625, 0.5)),
            ]
        );
    }
}
