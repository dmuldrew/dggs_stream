//! Interpolation and overlay cell workers used by transfer streams.

use super::overlap_cache::CellGeometry;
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
    Skipped {
        end_row: i64,
        nodata_fast_path: bool,
    },
    #[default]
    Failed,
    Pole,
    /// A pole or coarse cell whose pixels an [`OverlapCache`] holds.
    PoleRuns(Vec<OverlapRun>),
    /// A pole or coarse cell accumulated directly by a worker from cached runs.
    PoleAccumulated {
        acc: A,
        touched: bool,
    },
    Accumulated {
        start_row: i64,
        end_row: i64,
        start_col: i64,
        end_col: i64,
        acc: A,
        touched: bool,
        coverage: Option<CellCoverage>,
    },
    /// The scan cannot go on (ground-area overlay only).
    Invalid(DggsStreamError),
}

#[derive(Default)]
pub(super) struct CellWorkerScratch {
    pub(super) clip: ClipScratch,
    pub(super) rings: ProjectedRings,
    seam_runs: Vec<SeamRun<f64>>,
    pub(super) ground_seam_runs: Vec<SeamRun<(f64, f64)>>,
    pub(super) moment_seam_runs: Vec<SeamRun<(f64, f64, f64)>>,
}

#[derive(Default)]
pub(super) enum InterpOutcome<A> {
    #[default]
    Skip,
    Failed,
    Emit(A),
    /// The cell's stencil needs data this block's window does not hold (another file
    /// of the mosaic, rows beyond the window margin, or columns a seam window left
    /// unread): resolve it with [`resolve_deferred_cell`].
    Deferred,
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
    /// Columns of the raster the window holds (its whole width for a seam window).
    pub(super) loaded_cols: Range<u32>,
    /// The tile spans exactly 360° of longitude ([`wraps_longitude`]).
    pub(super) tile_wraps: bool,
    /// Rejection bounds of the other tiles of a `First` or `Cutline` mosaic that meet
    /// the window. Only a sample inside one of them can belong to another tile, so
    /// only those samples have their owner tested.
    pub(super) shared_bounds: &'a [[f64; 4]],
    /// Rejection bounds of the mosaic's files outside its bbox that meet the window. A
    /// sample inside one of them is deferred: such a file may own it.
    pub(super) context_bounds: &'a [[f64; 4]],
    /// `shared_bounds` and `context_bounds` as `[col_min, row_min, col_max, row_max]` rectangles of this tile's
    /// pixels, padded by a pixel, when its pixels map to lon/lat by an axis-aligned
    /// monotonic transform. A sample outside them needs no owner test.
    pub(super) shared_pixels: Option<&'a [[f64; 4]]>,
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
    if (ctx.periodic_lon || ctx.tile_wraps) && ctx.grid.interior_pole(cell).is_some() {
        return None;
    }
    let mut ring_ll = [(0.0, 0.0); 10];
    let n = ctx.grid.boundary_lng_lat(cell, &mut ring_ll);
    if n < 3 {
        return None;
    }
    let width = f64::from(ctx.tile.reader.metadata.width);
    let mut ring_px = [(0.0, 0.0); 10];
    for (dst, &(v_lon, v_lat)) in ring_px[..n].iter_mut().zip(&ring_ll[..n]) {
        let u_lon = center_lon + ((v_lon - center_lon + 540.0).rem_euclid(360.0) - 180.0);
        *dst = to_pixel_raw(ctx.tile, u_lon + turn, v_lat)?;
        if ctx.tile_wraps {
            // A projection may normalize longitudes past ±180°; keep each vertex on
            // the copy of the raster nearest the center, so the ring stays whole.
            dst.0 -= ((dst.0 - center_px.0) / width).round() * width;
        }
    }
    CellPolygonSampler::new(center_px, &ring_px[..n])
}

/// Where a stencil sample's value comes from.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SampleSource {
    /// This block's window holds the sample and every kernel tap.
    Window,
    /// The sample is off every tile: no value, as at the edge of a single raster.
    OffData,
    /// The sample needs data the window does not hold: the same tile beyond the
    /// window, or another tile that owns it under the overlap rule.
    Elsewhere,
    /// Another tile covers the sample under `OverlapRule::Average`, whose records are
    /// per tile: the cell falls back to its center sample.
    AverageNeighbour,
}

/// Whether the overlap rule picks one file per point, so a sample comes from its owner.
/// Files outside the mosaic's bbox count: a stencil near the bbox's edge can reach them.
pub(super) fn single_owner_mosaic(mosaic: &MosaicReader) -> bool {
    (mosaic.tiles.len() > 1 || mosaic.has_context()) && mosaic.overlap_rule != OverlapRule::Average
}

/// Whether `(lon, lat)` is inside one of `bounds`, on any longitude branch.
fn in_any_bounds(bounds: &[[f64; 4]], lon: f64, lat: f64) -> bool {
    bounds.iter().any(|&[w, s, e, n]| {
        (s..=n).contains(&lat)
            && [-360.0, 0.0, 360.0]
                .iter()
                .any(|shift| (w..=e).contains(&(lon + shift)))
    })
}

/// The geographic position of pixel position `(col, row)` of `tile`.
fn pixel_lon_lat(tile: &TileDescriptor, col: f64, row: f64) -> Option<(f64, f64)> {
    let (x, y) = tile.reader.metadata.geotransform.pixel_to_coord(col, row);
    tile.crs_transformer.transform_point(x, y).ok()
}

/// Kernel taps of a point at pixel position `p` in one axis, widened by one pixel so
/// every tap of every method is inside.
fn tap_span(p: f64, method: Interpolation) -> (i64, i64) {
    let m = i64::from(method.margin()) + 1;
    let base = p.floor() as i64;
    (base - m, base + m)
}

fn classify_sample(ctx: &InterpBlockCtx<'_>, sc: f64, sr: f64) -> SampleSource {
    let meta = &ctx.tile.reader.metadata;
    let (width, height) = (f64::from(meta.width), f64::from(meta.height));
    let sc = if ctx.tile_wraps {
        crate::transfer::interp::wrap_col(sc, width)
    } else {
        sc
    };
    let on_tile = sc >= 0.0 && sr >= 0.0 && sc < width && sr < height;
    if !on_tile || !ctx.shared_bounds.is_empty() || !ctx.context_bounds.is_empty() {
        // Off this tile, or a mosaic where another tile may own the point.
        if ctx.mosaic.tiles.len() > 1 || ctx.mosaic.has_context() {
            let maybe_shared = on_tile
                && ctx.shared_pixels.is_none_or(|rects| {
                    rects
                        .iter()
                        .any(|&[c0, r0, c1, r1]| (c0..=c1).contains(&sc) && (r0..=r1).contains(&sr))
                });
            if on_tile && !maybe_shared {
                // No other tile's bounds reach the sample: this tile owns it.
            } else if let Some((lon, lat)) = pixel_lon_lat(ctx.tile, sc, sr) {
                // A file outside the bbox may own the point: the resolver opens it. Off this
                // tile a sample can cross a gap to a file the window does not meet.
                let context_hit = if on_tile {
                    in_any_bounds(ctx.context_bounds, lon, lat)
                } else {
                    single_owner_mosaic(ctx.mosaic)
                        && ctx
                            .mosaic
                            .context_bounds()
                            .any(|(_, b)| in_any_bounds(&[b], lon, lat))
                };
                if context_hit {
                    return SampleSource::Elsewhere;
                }
                if !on_tile {
                    if ctx.mosaic.tiles.iter().any(|t| t.contains(lon, lat)) {
                        return if single_owner_mosaic(ctx.mosaic) {
                            SampleSource::Elsewhere
                        } else {
                            SampleSource::AverageNeighbour
                        };
                    }
                    return SampleSource::OffData;
                }
                if in_any_bounds(ctx.shared_bounds, lon, lat)
                    && !ctx.mosaic.is_point_owned_by(ctx.tile_idx, lon, lat)
                {
                    return SampleSource::Elsewhere;
                }
            } else if !on_tile {
                return SampleSource::OffData;
            }
        } else if !on_tile {
            return SampleSource::OffData;
        }
    }
    // On this tile: every kernel tap must be in the window. Taps past the raster's
    // edge repeat the edge pixel, or wrap on a 360° tile.
    let (r0, r1) = tap_span(sr, ctx.method);
    let last_row = i64::from(meta.height) - 1;
    let rows = ctx.window.rows();
    if r0.clamp(0, last_row) < i64::from(rows.start) || r1.clamp(0, last_row) >= i64::from(rows.end)
    {
        return SampleSource::Elsewhere;
    }
    let (c0, c1) = tap_span(sc, ctx.method);
    let w = i64::from(meta.width);
    let cols_loaded = if ctx.wrap_cols {
        // The window holds the whole row except its gap; taps wrap.
        ctx.gap.as_ref().is_none_or(|gap| {
            (c0..=c1).all(|c| {
                let c = c.rem_euclid(w);
                c < i64::from(gap.start) || c >= i64::from(gap.end)
            })
        })
    } else {
        let crosses_seam = ctx.tile_wraps && (c0 < 0 || c1 >= w);
        !crosses_seam
            && c0.clamp(0, w - 1) >= i64::from(ctx.loaded_cols.start)
            && c1.clamp(0, w - 1) < i64::from(ctx.loaded_cols.end)
    };
    if cols_loaded {
        SampleSource::Window
    } else {
        SampleSource::Elsewhere
    }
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
    // A cell belongs to the block holding its center, so it is emitted once.
    let in_block = col >= f64::from(ctx.cols.start)
        && col < f64::from(ctx.cols.end)
        && row >= f64::from(ctx.rows.start)
        && row < f64::from(ctx.rows.end);
    if !in_block || !ctx.mosaic.is_point_owned_by(ctx.tile_idx, lng, lat) {
        return InterpOutcome::Skip;
    }
    let mut acc = A::empty(ctx.track_quantiles);
    // Each sub-cell sample comes from the tile owning it under the overlap rule. Cells
    // whose samples all lie in this block's window are evaluated here; the others are
    // deferred and read on demand (`resolve_deferred_cell`). Under
    // `OverlapRule::Average`, whose records are per tile, a stencil reaching another
    // tile falls back to the center sample, as pole cells do.
    let mut sampler = (!ctx.sampling.is_single_point())
        .then(|| build_cell_sampler(ctx, cell, lng, (col, row), turn))
        .flatten();
    if let Some(s) = &sampler {
        let mut deferred = false;
        for sp in &ctx.sampling.points {
            let (sc, sr) = s.sample(sp.dx, sp.dy);
            match classify_sample(ctx, sc, sr) {
                SampleSource::Window | SampleSource::OffData => {}
                SampleSource::Elsewhere => deferred = true,
                SampleSource::AverageNeighbour => {
                    deferred = false;
                    sampler = None;
                    break;
                }
            }
        }
        if deferred {
            return InterpOutcome::Deferred;
        }
    }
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

/// The decode budget a block's deferred reads may use, and the block's own window
/// chunks they may share.
pub(super) struct DeferredBudget<'a> {
    /// The run's prefetcher: deferred windows are charged to its budget, which then
    /// holds back lookahead until the block ends.
    pub(super) prefetcher: Option<&'a PrefetchedChunkReader>,
    /// Without a prefetcher, the budget the block's window leaves.
    pub(super) serial_bytes_left: usize,
    /// The block's tile ([`TileDescriptor::tile_idx`]) and the cache holding its window's
    /// chunks.
    pub(super) main_tile: usize,
    pub(super) main_cache: &'a ChunkCache,
}

/// Windows and chunk caches for samples read outside a block's window, for the two
/// tiles used most recently: a cell straddling a file edge alternates between two.
/// They live for one block ([`Self::release`]) and draw on the decode budget the
/// block's window leaves; a window of the block's own tile shares the chunks that
/// window already decoded.
#[derive(Default)]
pub(super) struct OnDemandWindows {
    /// Least recently used first.
    tiles: Vec<OnDemandTile>,
    profile: Option<Arc<crate::run_profile::RunProfile>>,
}

struct OnDemandTile {
    tile_idx: usize,
    cache: ChunkCache,
    /// The last window read, reused while it covers the next request.
    window: Option<(Range<u32>, Range<u32>, RowWindow)>,
    /// Bytes this tile's window and cache hold, beyond chunks shared with the block's
    /// window; charged to the prefetcher's budget when there is one.
    bytes: usize,
}

impl OnDemandWindows {
    const TILES: usize = 2;

    pub(super) fn new(profile: Option<Arc<crate::run_profile::RunProfile>>) -> Self {
        Self {
            tiles: Vec::new(),
            profile,
        }
    }

    /// Drop every window, returning their bytes to `prefetcher`'s budget. Called at the
    /// end of each block, before the next window waits for prefetched chunks.
    pub(super) fn release(&mut self, prefetcher: Option<&PrefetchedChunkReader>) {
        let bytes: usize = self.tiles.drain(..).map(|t| t.bytes).sum();
        if let Some(pf) = prefetcher {
            pf.release(bytes);
        }
    }

    /// Bytes the deferred windows held now.
    #[cfg(test)]
    pub(super) fn held_bytes(&self) -> usize {
        self.tiles.iter().map(|t| t.bytes).sum()
    }

    /// Budget bytes a window of `tile_idx` may hold: what is left, plus what that tile's
    /// current window holds, since a new window replaces it.
    fn bytes_left(&self, tile_idx: usize, budget: &DeferredBudget<'_>) -> usize {
        let own = self
            .tiles
            .iter()
            .find(|t| t.tile_idx == tile_idx)
            .map_or(0, |t| t.bytes);
        let left = match budget.prefetcher {
            Some(pf) => pf
                .decode_budget_limit()
                .saturating_sub(pf.charged_decoded_bytes()),
            None => {
                let held: usize = self.tiles.iter().map(|t| t.bytes).sum();
                budget.serial_bytes_left.saturating_sub(held)
            }
        };
        left.saturating_add(own)
    }

    /// Most chunk rows a new window of `tile` may read within the decode budget left.
    /// Counted at the full raster width, as block windows are (`plan_tile`).
    pub(super) fn budget_chunk_rows(
        &self,
        tile: &TileDescriptor,
        band_count: usize,
        budget: &DeferredBudget<'_>,
    ) -> usize {
        let per_row = window_bytes_per_chunk_row(tile, band_count).max(1);
        self.bytes_left(tile.tile_idx, budget) / per_row
    }

    /// A window of `tile` covering `rows` and `cols`. Reads whole chunks where that stays
    /// within the value cap, so neighboring deferred cells usually reuse it; that reads
    /// no more chunk rows than `rows` does. Tiles are
    /// told apart by [`TileDescriptor::tile_idx`], their position among the mosaic's
    /// inputs, which also identifies files outside the bbox.
    pub(super) fn window(
        &mut self,
        tile: &TileDescriptor,
        bands: &[usize],
        selection: BandSelection,
        rows: Range<u32>,
        cols: Range<u32>,
        budget: &DeferredBudget<'_>,
    ) -> Result<&RowWindow> {
        let tile_idx = tile.tile_idx;
        let covered = self.tiles.iter().any(|t| {
            t.tile_idx == tile_idx
                && t.window.as_ref().is_some_and(|(r, c, _)| {
                    r.start <= rows.start
                        && rows.end <= r.end
                        && c.start <= cols.start
                        && cols.end <= c.end
                })
        });
        // Move this tile's slot last, evicting the least recently used one for a new tile.
        match self.tiles.iter().position(|t| t.tile_idx == tile_idx) {
            Some(pos) => {
                let entry = self.tiles.remove(pos);
                self.tiles.push(entry);
            }
            None => {
                if self.tiles.len() == Self::TILES {
                    let evicted = self.tiles.remove(0);
                    if let Some(pf) = budget.prefetcher {
                        pf.release(evicted.bytes);
                    }
                }
                self.tiles.push(OnDemandTile {
                    tile_idx,
                    cache: ChunkCache::default(),
                    window: None,
                    bytes: 0,
                });
            }
        }
        let cap =
            (!covered).then(|| on_demand_row_cap(tile.reader.metadata.width, bands.len()) as usize);
        let slot = self.tiles.last_mut().expect("selected above");
        if let Some(cap) = cap {
            // Files outside a mosaic's bbox were not checked when the scan started.
            let available = usize::from(tile.reader.metadata.samples_per_pixel.max(1));
            if let Some(&band) = bands.iter().find(|&&b| b == 0 || b > available) {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "band {band} does not exist in {:?}: the raster has {available} band(s), \
                     numbered from 1",
                    tile.file_path
                )));
            }
            let layout = tile.reader.chunk_layout;
            let meta = &tile.reader.metadata;
            let snap = |r: &Range<u32>, size: u32, limit: u32| {
                let size = size.max(1);
                (r.start / size * size)..r.end.div_ceil(size).saturating_mul(size).min(limit)
            };
            let snapped_rows = snap(&rows, layout.chunk_height, meta.height);
            let rows = if snapped_rows.len() <= cap.max(rows.len()) {
                snapped_rows
            } else {
                rows
            };
            let cols = snap(&cols, layout.chunk_width, meta.width);
            slot.window = None;
            // The block's window may already hold these chunks: share rather than decode.
            let main = (tile_idx == budget.main_tile).then_some(budget.main_cache);
            if let Some(main) = main {
                slot.cache
                    .share_from(main, &layout, meta.width, &rows, &cols);
            }
            let window = RowWindow::load_bands(
                tile,
                bands,
                selection,
                rows.clone(),
                cols.clone(),
                &mut slot.cache,
                None,
                self.profile.as_deref(),
            )?;
            let bytes = slot.cache.held_bytes_beyond(main) + window.dense_bytes();
            if let Some(pf) = budget.prefetcher {
                pf.release(slot.bytes);
                pf.charge(bytes);
            }
            slot.bytes = bytes;
            slot.window = Some((rows, cols, window));
        }
        let slot = self.tiles.last().expect("selected above");
        Ok(&slot.window.as_ref().expect("loaded above").2)
    }
}

/// A file a deferred sample is read from: one of the mosaic's tiles, or a file outside
/// its bbox, opened on demand.
#[derive(Clone)]
pub(super) enum TileRef<'a> {
    Retained(&'a TileDescriptor),
    Context(Arc<TileDescriptor>),
}

impl std::ops::Deref for TileRef<'_> {
    type Target = TileDescriptor;

    fn deref(&self) -> &TileDescriptor {
        match self {
            Self::Retained(tile) => tile,
            Self::Context(tile) => tile,
        }
    }
}

/// The file a sample at `(lon, lat)` is read from, and its pixel position there, under a
/// `First` or `Cutline` mosaic. Candidates are the mosaic's tiles and its files outside
/// the bbox (opened on first use) that hold a pixel at the point: footprints include
/// their right and bottom edges, pixels do not, so at an exact shared edge the next file
/// by the overlap rule takes the sample. `centre_px` is the sample's position in tile
/// `centre`, if it is on that tile's pixels, and is used as is.
pub(super) fn sample_owner(
    mosaic: &MosaicReader,
    centre: usize,
    centre_px: Option<(f64, f64)>,
    lon: f64,
    lat: f64,
) -> Result<Option<(TileRef<'_>, f64, f64)>> {
    let with_pixel = |tile: &TileDescriptor| {
        if !tile.contains(lon, lat) {
            return None;
        }
        to_pixel_in_tile(tile, lon, lat)
    };
    let mut candidates: Vec<(TileRef<'_>, f64, f64)> = Vec::new();
    for (idx, tile) in mosaic.tiles.iter().enumerate() {
        let px = if idx == centre {
            centre_px
        } else {
            with_pixel(tile)
        };
        if let Some((c, r)) = px {
            candidates.push((TileRef::Retained(tile), c, r));
        }
    }
    for (i, bounds) in mosaic.context_bounds() {
        if in_any_bounds(&[bounds], lon, lat) {
            let tile = mosaic.context_tile(i)?;
            if let Some((c, r)) = with_pixel(&tile) {
                candidates.push((TileRef::Context(tile), c, r));
            }
        }
    }
    let tiles: Vec<&TileDescriptor> = candidates.iter().map(|c| &*c.0).collect();
    let owner = mosaic.pick_owner(&tiles, lon, lat);
    Ok(owner.map(|i| candidates.swap_remove(i)))
}

/// Split samples sorted by row into runs whose kernel taps, from the first tap row to
/// the last, `fit` one on-demand window, so each run is read through one window. A
/// single sample always forms a run.
pub(super) fn row_bands(
    rows: &[f64],
    method: Interpolation,
    fits: impl Fn(i64, i64) -> bool,
) -> Vec<Range<usize>> {
    let mut bands = Vec::new();
    let mut start = 0;
    while start < rows.len() {
        let (r0, _) = tap_span(rows[start], method);
        let mut end = start + 1;
        while end < rows.len() && fits(r0, tap_span(rows[end], method).1) {
            end += 1;
        }
        bands.push(start..end);
        start = end;
    }
    bands
}

/// Whether taps from row `lo` to `hi` (clamped to a raster `height` rows tall) fit one
/// on-demand window: fewer than `row_cap` rows, in at most `chunk_cap` chunk rows of
/// `chunk_height`.
pub(super) fn run_fits(
    lo: i64,
    hi: i64,
    height: i64,
    chunk_height: i64,
    row_cap: i64,
    chunk_cap: usize,
) -> bool {
    let last = (height - 1).max(0);
    let (lo, hi) = (lo.clamp(0, last), hi.clamp(0, last));
    let chunk_height = chunk_height.max(1);
    let chunk_rows = (hi / chunk_height - lo / chunk_height + 1) as usize;
    hi - lo < row_cap && chunk_rows <= chunk_cap
}

/// Most rows an on-demand window holds by value count: the row budget of an ordinary
/// block window (see `interpolate_reach`).
fn on_demand_row_cap(width: u32, band_count: usize) -> i64 {
    let rows = MAX_WINDOW_VALUES / band_count.max(1) / (width.max(1) as usize) / 4;
    rows.max(16) as i64
}

/// Evaluate a cell [`interpolate_cell`] deferred: each sample is read from the tile that
/// owns it, through windows loaded on demand around that tile's samples. Samples the
/// block's window holds get the same values they would have there.
pub(super) fn resolve_deferred_cell<A: TransferAccumulator>(
    cell: u64,
    ctx: &InterpBlockCtx<'_>,
    on_demand: &mut OnDemandWindows,
    bands: &[usize],
    selection: BandSelection,
    budget: &DeferredBudget<'_>,
) -> Result<InterpOutcome<A>> {
    let Some((lat, lng)) = ctx.grid.center_lat_lng(cell) else {
        return Ok(InterpOutcome::Skip);
    };
    let Some(((col, row), turn)) = to_pixel_with_turn(ctx.tile, lng, lat) else {
        return Ok(InterpOutcome::Failed);
    };
    let Some(sampler) = build_cell_sampler(ctx, cell, lng, (col, row), turn) else {
        return Ok(InterpOutcome::Failed);
    };
    let meta = &ctx.tile.reader.metadata;
    let width = f64::from(meta.width);
    let height = f64::from(meta.height);
    let single_owner = single_owner_mosaic(ctx.mosaic);
    // The file and pixel position each sample is read at, or `None` off the data.
    let mut sources: Vec<Option<(TileRef<'_>, f64, f64)>> =
        Vec::with_capacity(ctx.sampling.points.len());
    for sp in &ctx.sampling.points {
        let (sc, sr) = sampler.sample(sp.dx, sp.dy);
        let sc = if ctx.tile_wraps {
            crate::transfer::interp::wrap_col(sc, width)
        } else {
            sc
        };
        let on_tile = sc >= 0.0 && sr >= 0.0 && sc < width && sr < height;
        let own = on_tile.then_some((TileRef::Retained(ctx.tile), sc, sr));
        // Under `average` a cell is deferred only for its own tile's data.
        let source = if !single_owner {
            own
        } else if let Some((lon, lat)) = pixel_lon_lat(ctx.tile, sc, sr) {
            sample_owner(
                ctx.mosaic,
                ctx.tile_idx,
                on_tile.then_some((sc, sr)),
                lon,
                lat,
            )?
        } else {
            own
        };
        sources.push(source);
    }
    let mut values = vec![None; sources.len()];
    let mut tiles: Vec<TileRef<'_>> = sources.iter().flatten().map(|s| s.0.clone()).collect();
    tiles.sort_unstable_by_key(|t| t.tile_idx);
    tiles.dedup_by_key(|t| t.tile_idx);
    for tile in tiles {
        let meta = &tile.reader.metadata;
        let (tw, th) = (i64::from(meta.width), i64::from(meta.height));
        // This file's samples by row, read in bands of at most `cap` rows, so a sparse
        // stencil never loads the rows between its distant samples.
        let mut here: Vec<(usize, f64, f64)> = sources
            .iter()
            .enumerate()
            .filter_map(|(i, s)| {
                s.as_ref()
                    .filter(|s| s.0.tile_idx == tile.tile_idx)
                    .map(|&(_, c, r)| (i, c, r))
            })
            .collect();
        here.sort_by(|a, b| a.2.total_cmp(&b.2));
        // A window reads every chunk row its taps touch: a run must stay within the value
        // cap in rows and within the decode budget left in chunk rows.
        let row_cap = on_demand_row_cap(meta.width, bands.len());
        let chunk_cap = on_demand.budget_chunk_rows(&tile, bands.len(), budget);
        let chunk_height = i64::from(tile.reader.chunk_layout.chunk_height);
        let fits = |lo, hi| run_fits(lo, hi, th, chunk_height, row_cap, chunk_cap);
        let sample_rows: Vec<f64> = here.iter().map(|s| s.2).collect();
        for range in row_bands(&sample_rows, ctx.method, fits) {
            let band = &here[range];
            let r0 = tap_span(band[0].2, ctx.method).0;
            let r1 = band
                .iter()
                .map(|s| tap_span(s.2, ctx.method).1)
                .max()
                .unwrap_or(r0);
            let (mut c0, mut c1) = (i64::MAX, i64::MIN);
            for &(_, c, _) in band {
                let (a, b) = tap_span(c, ctx.method);
                (c0, c1) = (c0.min(a), c1.max(b));
            }
            let wrap = wraps_longitude(&tile) && (c0 < 0 || c1 >= tw);
            let cols = if wrap {
                0..tw as u32
            } else {
                c0.clamp(0, tw - 1) as u32..(c1.clamp(0, tw - 1) + 1) as u32
            };
            let rows = r0.clamp(0, th - 1) as u32..(r1.clamp(0, th - 1) + 1) as u32;
            let window = on_demand.window(&tile, bands, selection, rows, cols, budget)?;
            for &(i, c, r) in band {
                values[i] = interpolate_wrapping(window, ctx.method, c, r, wrap);
            }
        }
    }
    // Accumulate in sample order, as `interpolate_cell` does.
    let mut acc = A::empty(ctx.track_quantiles);
    for (value, sp) in values.into_iter().zip(&ctx.sampling.points) {
        if let Some(value) =
            value.and_then(|v| TransferStream::<A>::mapped(ctx.histogram_bins, ctx.remapper, v))
        {
            acc.add(value, sp.weight);
        }
    }
    Ok(
        if (acc.has_samples() || ctx.emit_nodata) && acc.passes(&ctx.filters) {
            InterpOutcome::Emit(acc)
        } else {
            InterpOutcome::Skip
        },
    )
}

struct DirectState<A> {
    acc: A,
    touched: bool,
    coverage: Option<CellCoverage>,
}

pub(super) struct OverlayBlockCtx<'a> {
    pub(super) flat: Option<accumulators::FlatInput<'a>>,
    pub(super) grid: GridKind,
    pub(super) mosaic: &'a MosaicReader,
    pub(super) tile: &'a TileDescriptor,
    pub(super) tile_idx: usize,
    /// Whether another tile may own some of the block's pixels.
    pub(super) contested: bool,
    /// Per pixel of the block, whether it was found selected (2) or not (1), or 0 before the
    /// first cell asks: the cells sharing a pixel then decide it once.
    pub(super) selection: Option<Vec<AtomicU8>>,
    pub(super) window: &'a RowWindow,
    pub(super) longitude_bounds: Option<(f64, f64)>,
    pub(super) corners_always_suffice: bool,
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
    pub(super) skip_variance: bool,
    /// Ground-area overlay: the areas of the window's pixels.
    pub(super) ground_areas: Option<&'a ground_area::WindowAreas>,
}

impl OverlayBlockCtx<'_> {
    #[inline]
    fn is_pixel_selected(&self, col: i64, row: i64) -> bool {
        if self.bbox.is_none() && !self.contested {
            return true;
        }
        let entry = self.selection.as_ref().map(|selection| {
            let first_col = i64::from(self.cols.start);
            let offset =
                (row - self.rows.0) as usize * self.cols.len() + (col - first_col) as usize;
            &selection[offset]
        });
        // Concurrent misses compute the same value, so nothing else needs synchronizing.
        match entry.map(|e| e.load(Ordering::Relaxed)) {
            None | Some(0) => {}
            Some(known) => return known == 2,
        }
        let selected = self.select_pixel(col, row);
        if let Some(entry) = entry {
            entry.store(if selected { 2 } else { 1 }, Ordering::Relaxed);
        }
        selected
    }

    fn select_pixel(&self, col: i64, row: i64) -> bool {
        let gt = &self.tile.reader.metadata.geotransform;
        let (x, y) = gt.pixel_to_coord(col as f64 + 0.5, row as f64 + 0.5);
        self.tile
            .crs_transformer
            .transform_point(x, y)
            .is_ok_and(|(lon, lat)| {
                is_point_in_bbox(wrap_lon_180(lon), lat, self.bbox)
                    && (!self.contested || self.mosaic.is_point_owned_by(self.tile_idx, lon, lat))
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
    let filter_pixels = ctx.bbox.is_some() || ctx.contested;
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
    if A::GROUND_AREA {
        return ground_area::clip_and_accumulate_ground_cell(cell, ctx, scratch);
    }
    let view = CellView {
        grid: ctx.grid,
        tile: ctx.tile,
        window: ctx.window,
        longitude_bounds: ctx.longitude_bounds,
        corners_always_suffice: ctx.corners_always_suffice,
        rows: ctx.rows,
        cols: ctx.cols.clone(),
    };
    let check_data = !ctx.emit_nodata && !ctx.need_coverage && !A::NEEDS_COVER;
    let (copies, start_row, end_row, start_col, end_col, clipped_cols, clipped_rows) =
        match project_cell(&view, cell, check_data, &mut scratch.rings) {
            CellRings::Ready {
                copies,
                start_row,
                end_row,
                start_col,
                end_col,
                clipped_cols,
                clipped_rows,
            } => (
                copies,
                start_row,
                end_row,
                start_col,
                end_col,
                clipped_cols,
                clipped_rows,
            ),
            CellRings::NoData { end_row } => {
                return CellOutcome::Skipped {
                    end_row,
                    nodata_fast_path: true,
                }
            }
            CellRings::Empty { end_row } => {
                return CellOutcome::Skipped {
                    end_row,
                    nodata_fast_path: false,
                }
            }
            CellRings::Pole => return CellOutcome::Pole,
            CellRings::Failed => return CellOutcome::Failed,
        };

    let source = SpanSource::Clip {
        rings: &scratch.rings,
        copies,
        scratch: &mut scratch.clip,
        seam: &mut scratch.seam_runs,
    };
    let bounds = CellBounds {
        start_row,
        end_row,
        start_col,
        end_col,
        clipped_cols,
        clipped_rows,
    };
    accumulate_cell_spans(ctx, bounds, check_data, source)
}

/// The spans of one cell: clipped from its rings, or kept by an [`OverlapCache`].
enum SpanSource<'a> {
    Clip {
        rings: &'a ProjectedRings,
        copies: usize,
        scratch: &'a mut ClipScratch,
        seam: &'a mut Vec<SeamRun<f64>>,
    },
    Replay(&'a [OverlapRun]),
}

impl SpanSource<'_> {
    fn driver(&mut self, ctx: &OverlayBlockCtx<'_>) -> cell_clip::DirectSpanDriver<'_> {
        match self {
            Self::Clip {
                rings,
                copies,
                scratch,
                seam,
            } => cell_clip::DirectSpanDriver(cell_clip::SpanDriver::Clip {
                rows: ctx.rows,
                width: ctx.width,
                rings,
                copies: *copies,
                scratch,
                seam,
            }),
            Self::Replay(spans) => cell_clip::DirectSpanDriver(cell_clip::SpanDriver::Replay {
                runs: spans,
                first_row: ctx.rows.0,
                width: ctx.width,
                skip_variance: ctx.skip_variance,
            }),
        }
    }
}

/// Where a cell lies on the tile (see [`CellRings::Ready`]).
struct CellBounds {
    start_row: i64,
    end_row: i64,
    start_col: i64,
    end_col: i64,
    clipped_cols: Range<u32>,
    clipped_rows: Range<u32>,
}

/// Accumulates the window samples under the spans `driver` visits.
fn accumulate_cell_spans<A: TransferAccumulator>(
    ctx: &OverlayBlockCtx<'_>,
    bounds: CellBounds,
    check_data: bool,
    mut source: SpanSource<'_>,
) -> CellOutcome<A> {
    let CellBounds {
        start_row,
        end_row,
        start_col,
        end_col,
        clipped_cols,
        clipped_rows,
    } = bounds;
    let typed_chunk = (A::SUPPORTS_TYPED_FAST_PATH
        && ctx.band_count == 1
        && !ctx.need_coverage
        && !ctx.mean_filtered
        && !ctx.track_quantiles
        && ctx.bbox.is_none()
        && !ctx.contested
        && ctx.histogram_bins.is_none()
        && (!A::CATEGORICAL || ctx.remapper.is_none())
        && (!A::NEEDS_COVER || matches!(source, SpanSource::Replay(_))))
    .then(|| {
        ctx.window.single_native_chunk_for(
            clipped_cols.start,
            clipped_cols.end,
            clipped_rows.start,
            clipped_rows.end,
        )
    })
    .flatten();
    if let Some((chunk_bounds, row_stride, samples, nodata)) = typed_chunk {
        let mut acc = A::empty_bands(false, 1);
        let cols = i64::from(ctx.cols.start)..i64::from(ctx.cols.end);
        let chunk_row_offset = i64::from(chunk_bounds.row_offset);
        let chunk_col_offset = i64::from(chunk_bounds.col_offset);
        let fast = crate::dispatch_samples!(samples, nodata, |slice, nd| {
            acc.accumulate_typed_single_chunk(
                slice,
                nd,
                row_stride,
                chunk_row_offset,
                chunk_col_offset,
                cols,
                ctx.weighted,
                source.driver(ctx),
            )
        });
        // `None` leaves the cell to the general path below.
        if let Some((completed, touched)) = fast {
            if !completed {
                return CellOutcome::Failed;
            }
            if !touched || (check_data && !acc.has_samples()) {
                return CellOutcome::Skipped {
                    end_row,
                    nodata_fast_path: false,
                };
            }
            return CellOutcome::Accumulated {
                start_row,
                end_row,
                start_col,
                end_col,
                acc,
                touched,
                coverage: None,
            };
        }
    }

    let mut state = DirectState {
        acc: A::empty_bands(ctx.track_quantiles, ctx.band_count),
        touched: false,
        coverage: ctx.need_coverage.then(|| CellCoverage {
            valid_area: vec![0.0; ctx.band_count],
            covered_area: 0.0,
        }),
    };
    let completed = source.driver(ctx).drive(|r, c0, c1, area| {
        let weight = if ctx.weighted { area } else { 1.0 };
        accumulate_span_direct(ctx, r, c0, c1, area, weight, &mut state);
        true
    });
    if !completed {
        return CellOutcome::Failed;
    }

    if !state.touched || (check_data && !state.acc.has_samples()) {
        return CellOutcome::Skipped {
            end_row,
            nodata_fast_path: false,
        };
    }
    CellOutcome::Accumulated {
        start_row,
        end_row,
        start_col,
        end_col,
        acc: state.acc,
        touched: state.touched,
        coverage: state.coverage,
    }
}

/// Projects `cell` and clips it against the block, for an [`OverlapCache`]. Unlike
/// [`clip_and_accumulate_cell`] this ignores the window's data, so the result holds
/// for any samples.
pub(super) fn cell_geometry(
    cell: u64,
    ctx: &OverlayBlockCtx<'_>,
    scratch: &mut CellWorkerScratch,
    runs: &mut Vec<OverlapRun>,
) -> CellGeometry {
    let view = CellView {
        grid: ctx.grid,
        tile: ctx.tile,
        window: ctx.window,
        longitude_bounds: ctx.longitude_bounds,
        corners_always_suffice: ctx.corners_always_suffice,
        rows: ctx.rows,
        cols: ctx.cols.clone(),
    };
    match project_cell(&view, cell, false, &mut scratch.rings) {
        CellRings::Ready {
            copies,
            start_row,
            end_row,
            start_col,
            end_col,
            clipped_cols,
            clipped_rows,
        } => {
            let mut fits = true;
            let driver = cell_clip::DirectSpanDriver(cell_clip::SpanDriver::Clip {
                rows: ctx.rows,
                width: ctx.width,
                rings: &scratch.rings,
                copies,
                scratch: &mut scratch.clip,
                seam: &mut scratch.seam_runs,
            });
            let completed = driver.drive(|row, c0, c1, area| {
                // The block already fixes the column range. Clip once here and
                // make the pixel index relative to the first row of the window.
                let lo = c0.max(i64::from(ctx.cols.start));
                let hi = c1.min(i64::from(ctx.cols.end));
                if lo < hi {
                    let pixel = (row - ctx.rows.0) as u64 * ctx.width as u64 + lo as u64;
                    if let Ok(pixel) = u32::try_from(pixel) {
                        runs.push(OverlapRun {
                            pixel,
                            len: (hi - lo) as u32,
                            area,
                        });
                    } else {
                        fits = false;
                    }
                }
                true
            });
            if !completed {
                CellGeometry::Failed
            } else if !fits {
                CellGeometry::Clip
            } else {
                CellGeometry::Ready {
                    start_row,
                    end_row,
                    start_col,
                    end_col,
                    clipped_cols,
                    clipped_rows,
                }
            }
        }
        // Not reported without a data check.
        CellRings::NoData { .. } => CellGeometry::Clip,
        CellRings::Empty { end_row } => CellGeometry::Empty { end_row },
        CellRings::Pole => CellGeometry::Pole,
        CellRings::Failed => CellGeometry::Failed,
    }
}

/// [`clip_and_accumulate_cell`] for a cell whose overlaps an [`OverlapCache`] holds.
/// Equal to it, but for the `nodata_fast_path` flag of a skipped cell: the data check
/// here covers the cell's whole clipped extent, not each of its rings.
pub(super) fn accumulate_cell_geometry<A: TransferAccumulator>(
    cell: u64,
    geometry: &CellGeometry,
    spans: &[OverlapRun],
    ctx: &OverlayBlockCtx<'_>,
    scratch: &mut CellWorkerScratch,
) -> CellOutcome<A> {
    match geometry {
        CellGeometry::Ready {
            start_row,
            end_row,
            start_col,
            end_col,
            clipped_cols,
            clipped_rows,
        } => {
            let check_data = !ctx.emit_nodata && !ctx.need_coverage && !A::NEEDS_COVER;
            if let Some(acc) = ctx
                .flat
                .as_ref()
                .and_then(|input| input.apply::<A>(spans, ctx.band_count, ctx.skip_variance))
            {
                if spans.is_empty() || (check_data && !acc.has_samples()) {
                    return CellOutcome::Skipped {
                        end_row: *end_row,
                        nodata_fast_path: false,
                    };
                }
                return CellOutcome::Accumulated {
                    start_row: *start_row,
                    end_row: *end_row,
                    start_col: *start_col,
                    end_col: *end_col,
                    acc,
                    touched: true,
                    coverage: None,
                };
            }
            if check_data
                && !ctx.window.bbox_has_any_data(
                    f64::from(clipped_cols.start),
                    f64::from(clipped_cols.end),
                    f64::from(clipped_rows.start),
                    f64::from(clipped_rows.end),
                )
            {
                return CellOutcome::Skipped {
                    end_row: *end_row,
                    nodata_fast_path: true,
                };
            }
            let bounds = CellBounds {
                start_row: *start_row,
                end_row: *end_row,
                start_col: *start_col,
                end_col: *end_col,
                clipped_cols: clipped_cols.clone(),
                clipped_rows: clipped_rows.clone(),
            };
            accumulate_cell_spans(ctx, bounds, check_data, SpanSource::Replay(spans))
        }
        CellGeometry::Empty { end_row } => CellOutcome::Skipped {
            end_row: *end_row,
            nodata_fast_path: false,
        },
        CellGeometry::Pole => CellOutcome::Pole,
        CellGeometry::PoleRuns(runs) => {
            if let Some(acc) = ctx
                .flat
                .as_ref()
                .and_then(|input| input.apply::<A>(runs, ctx.band_count, ctx.skip_variance))
            {
                let check_data = !ctx.emit_nodata && !ctx.need_coverage && !A::NEEDS_COVER;
                if runs.is_empty() || (check_data && !acc.has_samples()) {
                    return CellOutcome::Skipped {
                        end_row: i64::from(ctx.tile.reader.metadata.height),
                        nodata_fast_path: false,
                    };
                }
                return CellOutcome::PoleAccumulated { acc, touched: true };
            }
            CellOutcome::PoleRuns(runs.to_vec())
        }
        CellGeometry::Failed => CellOutcome::Failed,
        CellGeometry::Clip => clip_and_accumulate_cell(cell, ctx, scratch),
    }
}

/// Geometry shared by workers processing different cells in one row window.
pub(super) struct OverlayGeometry<'a> {
    pub(super) grid: GridKind,
    pub(super) tile: &'a TileDescriptor,
    pub(super) longitude_bounds: Option<(f64, f64)>,
    pub(super) corners_always_suffice: bool,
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
        let mut rings = ProjectedRings::default();
        let geometry::ProjectedCell::Polygons { count } = geometry::project_cell_polygons_with_hint(
            self.grid,
            cell,
            self.tile,
            self.longitude_bounds,
            self.corners_always_suffice,
            &mut rings,
        ) else {
            return None;
        };
        let mut completed = true;
        for copy in 0..count {
            let polygon = rings.ring(copy);
            pieces += 1;
            for &(_, row) in polygon {
                last_row = last_row.max(row);
            }
            if !visit_overlap_spans_into(
                polygon,
                self.rows,
                self.width,
                scratch,
                |r, c0, c1, area| {
                    if area > 1e-12 {
                        if overlaps.len() == limit {
                            return false;
                        }
                        let pixel = (r - self.rows.0) as usize * self.width as usize + c0 as usize;
                        overlaps.push(OverlapRun {
                            pixel: pixel as u32,
                            len: (c1 - c0) as u32,
                            area,
                        });
                    }
                    true
                },
            ) {
                completed = false;
                break;
            }
        }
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
