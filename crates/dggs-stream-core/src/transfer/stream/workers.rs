//! Interpolation and overlay cell workers used by transfer streams.

use super::*;

/// A contiguous horizontal run of pixels within one row sharing the same overlap area.
#[derive(Clone, Copy)]
pub(super) struct OverlapRun {
    pub(super) pixel: u32,
    pub(super) len: u32,
    pub(super) area: f64,
}

impl PixelRun for OverlapRun {
    fn start(&self) -> u64 {
        u64::from(self.pixel)
    }
    fn end(&self) -> u64 {
        u64::from(self.pixel) + u64::from(self.len)
    }
    fn with_range(self, start: u64, end: u64) -> Self {
        Self {
            pixel: start as u32,
            len: (end - start) as u32,
            area: self.area,
        }
    }
    fn add_payload(self, other: Self) -> Self {
        Self {
            area: self.area + other.area,
            ..self
        }
    }
}

pub(super) struct CellCoverage {
    pub(super) valid_area: Vec<f64>,
    pub(super) covered_area: f64,
}

#[derive(Default)]
pub(super) enum CellOutcome<A> {
    NoDataOnly {
        end_row: i64,
    },
    #[default]
    Failed,
    Pole,
    Accumulated {
        end_row: i64,
        acc: A,
        touched: bool,
        coverage: Option<CellCoverage>,
    },
}

#[derive(Default)]
pub(super) struct CellWorkerScratch {
    clip: ClipScratch,
    seam_runs: Vec<OverlapRun>,
}

#[derive(Default)]
pub(super) enum InterpOutcome<A> {
    #[default]
    Skip,
    Failed,
    Emit(A),
}

pub(super) struct InterpBlockCtx<'a> {
    pub(super) grid: GridKind,
    pub(super) mosaic: &'a MosaicReader,
    pub(super) tile: &'a TileDescriptor,
    pub(super) tile_idx: usize,
    pub(super) window: &'a RowWindow,
    pub(super) method: Interpolation,
    pub(super) sampling: &'a SamplingPattern,
    pub(super) periodic_lon: bool,
    /// The window holds the full row width of a tile spanning 360° of longitude:
    /// sample columns and kernel taps wrap across its west/east edge.
    pub(super) wrap_cols: bool,
    /// Columns of a wrapping window left unread between its two edges.
    pub(super) gap: Option<Range<u32>>,
    pub(super) rows: Range<u32>,
    pub(super) cols: Range<u32>,
    pub(super) track_quantiles: bool,
    pub(super) emit_nodata: bool,
    pub(super) bbox: Option<[f64; 4]>,
    pub(super) filters: Filters,
    pub(super) histogram_bins: Option<&'a crate::histogram::HistogramBins>,
    pub(super) remapper: Option<&'a CategoryRemapper>,
}

fn build_cell_sampler(
    ctx: &InterpBlockCtx<'_>,
    cell: u64,
    center_lon: f64,
    center_px: (f64, f64),
    turn: f64,
) -> Option<CellPolygonSampler> {
    if ctx.periodic_lon && ctx.grid.interior_pole(cell).is_some() {
        return None;
    }
    let mut ring_ll = [(0.0, 0.0); 10];
    let n = ctx.grid.boundary_lng_lat(cell, &mut ring_ll);
    if n < 3 {
        return None;
    }
    let mut ring_px = [(0.0, 0.0); 10];
    for (dst, &(v_lon, v_lat)) in ring_px[..n].iter_mut().zip(&ring_ll[..n]) {
        let u_lon = center_lon + ((v_lon - center_lon + 540.0).rem_euclid(360.0) - 180.0);
        *dst = to_pixel_raw(ctx.tile, u_lon + turn, v_lat)?;
    }
    CellPolygonSampler::new(center_px, &ring_px[..n])
}

/// Whether a sample of the cell's stencil lies outside the pixels of the tile holding the
/// cell's centre, yet on raster data: the same tile one longitude period away (a 360°
/// raster's seam, unless the window wraps across it) or another tile of the mosaic.
/// Samples outside every tile are simply off the data, as on a single raster, and still
/// lower the count.
fn stencil_reaches_unread_data(ctx: &InterpBlockCtx<'_>, sampler: &CellPolygonSampler) -> bool {
    let meta = &ctx.tile.reader.metadata;
    let (width, height) = (f64::from(meta.width), f64::from(meta.height));
    ctx.sampling.points.iter().any(|sp| {
        let (sc, sr) = sampler.sample(sp.dx, sp.dy);
        let sc = if ctx.wrap_cols {
            crate::transfer::interp::wrap_col(sc, width)
        } else {
            sc
        };
        if sc >= 0.0 && sr >= 0.0 && sc < width && sr < height {
            // The column margin is an estimate, so near a pole a wrapped stencil can
            // reach columns the window left unread. Treat taps touching them as unread.
            return ctx.gap.as_ref().is_some_and(|gap| {
                let reach = f64::from(ctx.method.margin()) + 1.0;
                sc + reach > f64::from(gap.start) && sc - reach < f64::from(gap.end)
            });
        }
        let (x, y) = meta.geotransform.pixel_to_coord(sc, sr);
        let Ok((lon, lat)) = ctx.tile.crs_transformer.transform_point(x, y) else {
            return false;
        };
        ctx.mosaic.tiles.iter().any(|tile| tile.contains(lon, lat))
    })
}

pub(super) fn interpolate_cell<A: TransferAccumulator>(
    cell: u64,
    ctx: &InterpBlockCtx<'_>,
) -> InterpOutcome<A> {
    let Some((lat, lng)) = ctx.grid.center_lat_lng(cell) else {
        return InterpOutcome::Skip;
    };
    if !is_point_in_bbox(lng, lat, ctx.bbox) {
        return InterpOutcome::Skip;
    }
    let Some(((col, row), turn)) = to_pixel_with_turn(ctx.tile, lng, lat) else {
        return InterpOutcome::Failed;
    };
    // A cell belongs to the block holding its centre, so it is emitted once.
    let in_block = col >= f64::from(ctx.cols.start)
        && col < f64::from(ctx.cols.end)
        && row >= f64::from(ctx.rows.start)
        && row < f64::from(ctx.rows.end);
    if !in_block || !ctx.mosaic.is_point_owned_by(ctx.tile_idx, lng, lat) {
        return InterpOutcome::Skip;
    }
    let mut acc = A::empty(ctx.track_quantiles);
    // Sub-cell samples come from the tile holding the cell's centre. A window of a 360°
    // raster that holds the full row width wraps them across the seam. A stencil
    // reaching data this window cannot read (into another tile of the mosaic, or across
    // the seam of a window that does not wrap) falls back to the centre sample, as pole
    // cells do, rather than dropping those samples and reporting a partial count.
    let sampler = (!ctx.sampling.is_single_point())
        .then(|| build_cell_sampler(ctx, cell, lng, (col, row), turn))
        .flatten()
        .filter(|sampler| !stencil_reaches_unread_data(ctx, sampler));
    if let Some(sampler) = sampler {
        for sp in &ctx.sampling.points {
            let (sc, sr) = sampler.sample(sp.dx, sp.dy);
            if let Some(value) = interpolate_wrapping(ctx.window, ctx.method, sc, sr, ctx.wrap_cols)
                .and_then(|v| TransferStream::<A>::mapped(ctx.histogram_bins, ctx.remapper, v))
            {
                acc.add(value, sp.weight);
            }
        }
    } else if let Some(value) =
        interpolate_wrapping(ctx.window, ctx.method, col, row, ctx.wrap_cols)
            .and_then(|v| TransferStream::<A>::mapped(ctx.histogram_bins, ctx.remapper, v))
    {
        acc.add(value, 1.0);
    }
    if (acc.has_samples() || ctx.emit_nodata) && acc.passes(&ctx.filters) {
        InterpOutcome::Emit(acc)
    } else {
        InterpOutcome::Skip
    }
}

struct DirectState<A> {
    acc: A,
    touched: bool,
    coverage: Option<CellCoverage>,
}

pub(super) struct OverlayBlockCtx<'a> {
    pub(super) grid: GridKind,
    pub(super) mosaic: &'a MosaicReader,
    pub(super) tile: &'a TileDescriptor,
    pub(super) tile_idx: usize,
    pub(super) several_tiles: bool,
    pub(super) window: &'a RowWindow,
    pub(super) longitude_bounds: Option<(f64, f64)>,
    pub(super) rows: (i64, i64),
    pub(super) cols: Range<u32>,
    pub(super) width: i64,
    pub(super) band_count: usize,
    pub(super) weighted: bool,
    pub(super) track_quantiles: bool,
    pub(super) need_coverage: bool,
    pub(super) emit_nodata: bool,
    pub(super) bbox: Option<[f64; 4]>,
    pub(super) histogram_bins: Option<&'a crate::histogram::HistogramBins>,
    pub(super) remapper: Option<&'a CategoryRemapper>,
    pub(super) mean_filtered: bool,
}

impl OverlayBlockCtx<'_> {
    #[inline]
    fn is_pixel_selected(&self, col: i64, row: i64) -> bool {
        if self.bbox.is_none() && !self.several_tiles {
            return true;
        }
        let gt = &self.tile.reader.metadata.geotransform;
        let (x, y) = gt.pixel_to_coord(col as f64 + 0.5, row as f64 + 0.5);
        self.tile
            .crs_transformer
            .transform_point(x, y)
            .is_ok_and(|(lon, lat)| {
                is_point_in_bbox(wrap_lon_180(lon), lat, self.bbox)
                    && (!self.several_tiles
                        || self.mosaic.is_point_owned_by(self.tile_idx, lon, lat))
            })
    }
}

fn accumulate_span_direct<A: TransferAccumulator>(
    ctx: &OverlayBlockCtx<'_>,
    row: i64,
    c0: i64,
    c1: i64,
    area: f64,
    weight: f64,
    state: &mut DirectState<A>,
) {
    let clipped_c0 = (c0.max(0) as usize).max(ctx.cols.start as usize);
    let clipped_c1 = (c1.max(0) as usize).min(ctx.cols.end as usize);
    if clipped_c0 >= clipped_c1 {
        return;
    }
    let row_off = (row - ctx.rows.0) as usize;
    let unit = area == 1.0
        && weight == 1.0
        && !ctx.mean_filtered
        && ctx.histogram_bins.is_none()
        && (!A::CATEGORICAL || ctx.remapper.is_none());
    let filter_pixels = ctx.bbox.is_some() || ctx.several_tiles;
    let mut col = clipped_c0;
    while col < clipped_c1 {
        if filter_pixels && !ctx.is_pixel_selected(col as i64, row) {
            col += 1;
            continue;
        }
        // Extend over following selected pixels when they can be summed as a slice.
        let mut end = col + 1;
        if unit {
            while end < clipped_c1 && (!filter_pixels || ctx.is_pixel_selected(end as i64, row)) {
                end += 1;
            }
        }
        state.touched = true;
        if end - col >= MIN_SIMD_RUN {
            let len = (end - col) as f64;
            state.acc.cover(len);
            if let Some(cov) = state.coverage.as_mut() {
                cov.covered_area += len;
            }
            for slot in 0..ctx.band_count {
                let valid =
                    ctx.window
                        .accumulate_unit_span(slot, row_off, col, end, &mut state.acc);
                if let Some(cov) = state.coverage.as_mut() {
                    cov.valid_area[slot] += valid as f64;
                }
            }
        } else {
            for col in col..end {
                state.acc.cover(area);
                if let Some(cov) = state.coverage.as_mut() {
                    cov.covered_area += area;
                }
                for slot in 0..ctx.band_count {
                    if let Some(sample) = ctx.window.band_value_at(slot, row_off, col) {
                        if let Some(cov) = state.coverage.as_mut() {
                            cov.valid_area[slot] += area;
                        }
                        if let Some(value) =
                            TransferStream::<A>::mapped(ctx.histogram_bins, ctx.remapper, sample)
                        {
                            state.acc.add_band(slot, value, weight);
                        }
                    }
                }
            }
        }
        col = end;
    }
}

pub(super) fn clip_and_accumulate_cell<A: TransferAccumulator>(
    cell: u64,
    ctx: &OverlayBlockCtx<'_>,
    scratch: &mut CellWorkerScratch,
) -> CellOutcome<A> {
    let mut rings = ProjectedRings::default();
    let copies =
        match project_cell_polygons(ctx.grid, cell, ctx.tile, ctx.longitude_bounds, &mut rings) {
            ProjectedCell::Polygons { count } => count,
            ProjectedCell::Pole => return CellOutcome::Pole,
            ProjectedCell::Failed => return CellOutcome::Failed,
        };
    if copies == 0 {
        return CellOutcome::NoDataOnly { end_row: i64::MIN };
    }
    let mut last_row = f64::NEG_INFINITY;
    let mut any_data = false;
    let check_data = !ctx.emit_nodata && !ctx.need_coverage && !A::NEEDS_COVER;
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
            last_row = last_row.max(y);
        }
        if !any_data {
            let bx0 = min_x.max(f64::from(ctx.cols.start));
            let bx1 = max_x.min(f64::from(ctx.cols.end));
            let by0 = min_y.max(ctx.rows.0 as f64);
            let by1 = max_y.min(ctx.rows.1 as f64);
            if bx0 < bx1
                && by0 < by1
                && (!check_data || ctx.window.bbox_has_any_data(bx0, bx1, by0, by1))
            {
                any_data = true;
            }
        }
    }
    let end_row = last_row.ceil() as i64;
    if !any_data {
        return CellOutcome::NoDataOnly { end_row };
    }

    let mut state = DirectState {
        acc: A::empty_bands(ctx.track_quantiles, ctx.band_count),
        touched: false,
        coverage: ctx.need_coverage.then(|| CellCoverage {
            valid_area: vec![0.0; ctx.band_count],
            covered_area: 0.0,
        }),
    };

    if copies == 1 {
        let completed = visit_overlap_spans_into(
            rings.ring(0),
            ctx.rows,
            ctx.width,
            &mut scratch.clip,
            |r, c0, c1, area| {
                if area > 1e-12 {
                    let weight = if ctx.weighted { area } else { 1.0 };
                    accumulate_span_direct(ctx, r, c0, c1, area, weight, &mut state);
                }
                true
            },
        );
        if !completed {
            return CellOutcome::Failed;
        }
    } else {
        scratch.seam_runs.clear();
        for copy in 0..copies {
            let completed = visit_overlap_spans_into(
                rings.ring(copy),
                ctx.rows,
                ctx.width,
                &mut scratch.clip,
                |r, c0, c1, area| {
                    if area > 1e-12 {
                        let pixel = (r - ctx.rows.0) as usize * ctx.width as usize + c0 as usize;
                        scratch.seam_runs.push(OverlapRun {
                            pixel: pixel as u32,
                            len: (c1 - c0) as u32,
                            area,
                        });
                    }
                    true
                },
            );
            if !completed {
                return CellOutcome::Failed;
            }
        }
        if !scratch.seam_runs.is_empty() {
            merge_overlapping_runs(&mut scratch.seam_runs, 0);
            for &run in &scratch.seam_runs {
                let pixel = run.pixel as usize;
                let row = ctx.rows.0 + (pixel as i64 / ctx.width);
                let c0 = pixel as i64 % ctx.width;
                let c1 = c0 + i64::from(run.len);
                let weight = if ctx.weighted { run.area } else { 1.0 };
                accumulate_span_direct(ctx, row, c0, c1, run.area, weight, &mut state);
            }
        }
    }

    if !state.touched || (check_data && !state.acc.has_samples()) {
        return CellOutcome::NoDataOnly { end_row };
    }
    CellOutcome::Accumulated {
        end_row,
        acc: state.acc,
        touched: state.touched,
        coverage: state.coverage,
    }
}

/// Geometry shared by workers processing different cells in one row window.
pub(super) struct OverlayGeometry<'a> {
    pub(super) grid: GridKind,
    pub(super) tile: &'a TileDescriptor,
    pub(super) longitude_bounds: Option<(f64, f64)>,
    pub(super) rows: (i64, i64),
    pub(super) width: i64,
}

impl OverlayGeometry<'_> {
    /// A worker retains at most `limit` overlaps. Larger cells are processed
    /// by the serial reducer with its reusable buffer.
    pub(super) fn clip(
        &self,
        cell: u64,
        overlaps: &mut Vec<OverlapRun>,
        limit: usize,
        scratch: &mut ClipScratch,
    ) -> Option<i64> {
        let start = overlaps.len();
        // A bounded visit also bounds the clipper's edge events, which are buffered
        // before any run is emitted. A cell with over twice `limit` events nearly
        // always yields more than `limit` runs (each boundary pixel adds about one
        // event and two runs). The rare exception costs only a serial retry.
        scratch.set_event_limit((limit != usize::MAX).then(|| limit.saturating_mul(2)));
        let mut pieces = 0;
        let mut last_row = f64::NEG_INFINITY;
        let completed = visit_cell_polygons(
            self.grid,
            cell,
            self.tile,
            self.longitude_bounds,
            |polygon| {
                pieces += 1;
                for &(_, row) in polygon {
                    last_row = last_row.max(row);
                }
                visit_overlap_spans_into(
                    polygon,
                    self.rows,
                    self.width,
                    scratch,
                    |r, c0, c1, area| {
                        if area > 1e-12 {
                            if overlaps.len() == limit {
                                return false;
                            }
                            let pixel =
                                (r - self.rows.0) as usize * self.width as usize + c0 as usize;
                            overlaps.push(OverlapRun {
                                pixel: pixel as u32,
                                len: (c1 - c0) as u32,
                                area,
                            });
                        }
                        true
                    },
                )
            },
        );
        if !completed {
            return None;
        }
        if pieces > 1 {
            // Two seam pieces can touch the same source pixel (e.g. a one-column
            // global raster). Combine its weight before counting it or updating
            // variance. Merging splits runs only where they overlap.
            merge_overlapping_runs(overlaps, start);
            if overlaps.len() > limit {
                return None;
            }
        }
        Some(last_row.ceil() as i64)
    }
}
