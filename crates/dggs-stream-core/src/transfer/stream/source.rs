//! The raster reader of the `interpolate` and `overlay` transfer modes as a
//! [`ChunkSource`]: a mosaic's planned pixel blocks, in plan order, each with its
//! decoded window, and a certified latitude bound on the blocks not yet returned.
//!
//! A chunk of this source is one block of [`plan_tile`](super::planning::plan_tile) and
//! the window the transfer mode reads for it: the block itself for `overlay`, the block
//! padded by the interpolation kernel's margins for `interpolate`. The source owns the
//! prefetcher of each run of blocks on one tile and the chunk cache those windows are
//! read through; [`TransferStream`](super::TransferStream) reads its blocks, its windows
//! and its horizon from the source alone. Interpolation samples beyond a window are read
//! on demand through the same cache and prefetcher ([`TransferBlocks::cache`],
//! [`TransferBlocks::prefetcher`]).
//!
//! The bound after a block is the northernmost latitude any cell of a later block can
//! reach ([`EvictionKey::Latitude`]). Within one tile the stream completes cells by a
//! finer rule, the first row (per column band) the tile's remaining blocks start at
//! ([`TransferBlocks::completion`]), as [`RasterChunks`](crate::source::RasterChunks)
//! offers its latitude bound next to a bound in the mosaic's own eviction space.
//!
//! The latitude bound spans every unread block, on every tile. For compaction the source
//! also answers a spatial question ([`TransferBlocks::reaches`]): whether any unread block
//! can still emit a cell inside a lon/lat box. Tiles side by side are read one after the
//! other, so the bound stays at the next tile's northern edge while the first is read; the
//! spatial test lets the first tile's incomplete groups be decomposed as its own blocks
//! pass them.

use std::ops::Range;
use std::sync::Arc;

use super::planning::{
    interpolate_margins, interpolate_window_cols, pad_block_extent, plan_run_chunk_misses,
    spawn_run_prefetcher, widened_window_bytes, BlockLayout, BlockNeighbors, PrefetchSettings,
    WindowCols,
};
use super::{Block, Completion};
use crate::aggregator::multi_horizon::MultiResolutionConfig;
use crate::aggregator::sampling::SamplingPattern;
use crate::error::Result;
use crate::grid::GridKind;
use crate::raster::mosaic::{MosaicReader, TileDescriptor};
use crate::raster::prefetch::PrefetchedChunkReader;
use crate::source::{ChunkSource, EvictionKey};
use crate::transfer::window::{supports_native_tiled_window, BandSelection, ChunkCache, RowWindow};
use crate::transfer::TransferMode;

/// One planned block and its decoded window.
pub struct TransferChunk {
    /// The block's position in the plan.
    pub(super) index: usize,
    pub(super) block: Block,
    /// The window read for the block; `None` when no sample point of the block mapped
    /// to WGS84 (its extent is unknown), which the stream reports as a failure.
    pub(super) window: Option<RowWindow>,
    /// The columns of an `interpolate` window, with any gap and longitude wrap.
    pub(super) window_cols: Option<WindowCols>,
}

impl TransferChunk {
    /// The block's position in the plan.
    pub fn index(&self) -> usize {
        self.index
    }

    /// The mosaic tile the block belongs to.
    pub fn tile(&self) -> usize {
        self.block.tile
    }

    /// The block's pixel rows and columns in its tile (the window may be wider).
    pub fn pixels(&self) -> (Range<u32>, Range<u32>) {
        (self.block.rows.clone(), self.block.cols.clone())
    }

    /// Whether the block's window was read.
    pub fn has_window(&self) -> bool {
        self.window.is_some()
    }
}

/// A transfer scan's planned blocks as a [`ChunkSource`] (see the module docs).
pub struct TransferBlocks {
    mosaic: Arc<MosaicReader>,
    grid: GridKind,
    mode: TransferMode,
    /// The coarsest scanned resolution: the widest interpolation margins.
    coarsest_res: u8,
    sampling: SamplingPattern,
    bands: Vec<usize>,
    selection: BandSelection,
    pub(super) blocks: Vec<Block>,
    /// Neighbor and completion lookups over `blocks`, built on first use.
    layout: Option<BlockLayout>,
    /// `horizon[i]`: the northernmost latitude any cell of blocks `i..` can reach.
    horizon: Vec<f64>,
    /// Blocks returned so far.
    pub(super) next: usize,
    /// What each run of unread blocks on one tile can still reach, built on first use.
    reach: Option<ReachIndex>,
    decode_workers: usize,
    fetch_workers: usize,
    prefetch_chunks: usize,
    pub(super) decode_budget_bytes: usize,
    pub(super) prefetcher: Option<PrefetchedChunkReader>,
    /// The end of the run of blocks the current prefetcher reads for.
    prefetch_run_end: usize,
    pub(super) cache: ChunkCache,
    cache_tile: usize,
    profile: Option<Arc<crate::run_profile::RunProfile>>,
}

impl TransferBlocks {
    /// The planned `blocks` of `mosaic`, read with the bands, selection and budgets of
    /// the scan. `resolutions` and `overlay` set how far a block's cells reach north.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        mosaic: Arc<MosaicReader>,
        config: &MultiResolutionConfig,
        mode: TransferMode,
        sampling: SamplingPattern,
        bands: Vec<usize>,
        selection: BandSelection,
        resolutions: &[u8],
        blocks: Vec<Block>,
    ) -> Self {
        let grid = config.grid;
        let overlay = matches!(mode, TransferMode::Overlay { .. });
        // Everything a later block can still emit lies south of this latitude.
        let mut horizon = vec![f64::NEG_INFINITY; blocks.len() + 1];
        for i in (0..blocks.len()).rev() {
            let reach = match &blocks[i].extent {
                Some(extent) => resolutions
                    .iter()
                    .map(|&res| {
                        pad_block_extent(extent, grid, res, overlay)[3]
                            + grid.spec().max_cell_radius_deg(res)
                    })
                    .fold(f64::NEG_INFINITY, f64::max),
                None => f64::NEG_INFINITY,
            };
            horizon[i] = horizon[i + 1].max(reach);
        }
        Self {
            mosaic,
            grid,
            mode,
            coarsest_res: resolutions.iter().copied().min().unwrap_or(0),
            sampling,
            bands,
            selection,
            blocks,
            layout: None,
            horizon,
            next: 0,
            reach: None,
            decode_workers: config.decode_workers,
            fetch_workers: config.fetch_workers,
            prefetch_chunks: config.prefetch_chunks,
            decode_budget_bytes: config.decode_budget_bytes,
            prefetcher: None,
            prefetch_run_end: 0,
            cache: ChunkCache::default(),
            cache_tile: usize::MAX,
            profile: config.profile.clone(),
        }
    }

    /// Planned blocks.
    pub fn len(&self) -> usize {
        self.blocks.len()
    }

    /// Whether the plan has no blocks.
    pub fn is_empty(&self) -> bool {
        self.blocks.is_empty()
    }

    /// Blocks returned so far.
    pub fn returned(&self) -> usize {
        self.next
    }

    /// Whether every block has been returned.
    pub fn is_exhausted(&self) -> bool {
        self.next >= self.blocks.len()
    }

    /// The prefetcher of the current run of blocks, for reads beyond a window.
    pub(super) fn prefetcher(&self) -> Option<&PrefetchedChunkReader> {
        self.prefetcher.as_ref()
    }

    /// The chunk cache the windows are read through.
    pub(super) fn cache(&self) -> &ChunkCache {
        &self.cache
    }

    /// Decoded bytes held by the cache and the prefetcher.
    pub(super) fn decoded_bytes(&self) -> usize {
        self.cache.decoded_bytes(self.prefetcher.as_ref())
    }

    /// The plan's neighbor and completion lookups, built once on first use (after any
    /// test has finished editing `blocks`).
    fn layout(&mut self) -> &BlockLayout {
        if self
            .layout
            .as_ref()
            .is_none_or(|l| l.row_floor.len() != self.blocks.len())
        {
            self.layout = Some(BlockLayout::new(&self.blocks));
        }
        self.layout.as_ref().expect("built above")
    }

    /// Build the reach index, or rebuild it after a test edited `blocks`.
    pub(super) fn prepare_reach(&mut self) {
        if self
            .reach
            .as_ref()
            .is_none_or(|r| r.blocks != self.blocks.len())
        {
            let overlay = matches!(self.mode, TransferMode::Overlay { .. });
            self.reach = Some(ReachIndex::new(
                &self.blocks,
                self.grid,
                self.coarsest_res,
                overlay,
            ));
        }
    }

    /// The northernmost latitude a cell of the unread blocks of the current column band
    /// (the blocks of the next block's tile with its columns) can reach; `-inf` once
    /// exhausted.
    /// Requires [`Self::prepare_reach`].
    pub(super) fn current_run_bound(&self) -> f64 {
        self.reach
            .as_ref()
            .map_or_else(|| self.unread_bound(), |r| r.current_bound(self.next))
    }

    /// Whether a cell of an unread block can lie in `area`: `Some` with the number of
    /// blocks read after which to ask again (once a column band that reaches it has no
    /// block left that does), `None` when no unread block can. Without the index (see
    /// [`Self::prepare_reach`]), a latitude test alone.
    pub(super) fn reaches(&self, area: &ReachBox) -> Option<usize> {
        // No unread block reaches north of the global horizon: skip the index, which
        // would otherwise test every unread run of a mosaic read north to south.
        if area.south > self.unread_bound() {
            return None;
        }
        match &self.reach {
            Some(r) => r.reaches(area, self.next),
            None => (area.south <= self.unread_bound()).then_some(self.next + 1),
        }
    }

    /// The runs [`Self::reaches`] has tested in its index.
    #[cfg(test)]
    pub(super) fn reach_runs_tested(&self) -> usize {
        self.reach
            .as_ref()
            .map_or(0, |r| r.tested.load(std::sync::atomic::Ordering::Relaxed))
    }

    /// Which sides of block `index` other blocks of its tile extend past.
    pub(super) fn neighbors(&mut self, index: usize) -> BlockNeighbors {
        self.layout().neighbors[index]
    }

    /// Whether `block` (the last returned) was the plan's last, and where the blocks
    /// still to come on its tile begin: a cell of the tile whose rows end by then can
    /// receive no more pixels.
    pub(super) fn completion(&mut self, block: &Block) -> (bool, Completion) {
        let last_overall = self.is_exhausted();
        let next = self.next;
        let same_tile_next = self.blocks.get(next).is_some_and(|b| b.tile == block.tile);
        let (rows, cols) = if same_tile_next {
            let layout = self.layout();
            (i64::from(layout.row_floor[next]), layout.col_floor(next))
        } else {
            (i64::from(block.rows.end), None)
        };
        (last_overall, Completion { rows, cols })
    }

    /// Start a prefetcher for the run of blocks on `block`'s tile from `index`, unless
    /// the current one already reads for it.
    fn ensure_prefetcher(&mut self, index: usize, block: &Block) {
        if index < self.prefetch_run_end && self.cache_tile == block.tile {
            return;
        }
        self.cache.clear_and_recycle(self.prefetcher.as_ref());
        self.prefetcher = None;
        self.cache_tile = block.tile;
        let run_end = index
            + self.blocks[index..]
                .iter()
                .take_while(|b| b.tile == block.tile)
                .count();
        let tile = &self.mosaic.tiles[block.tile];
        let (misses, blocks_covered, max_window_chunks) = plan_run_chunk_misses(
            tile,
            &self.blocks[index..run_end],
            &self.bands,
            self.mode,
            self.grid,
            self.coarsest_res,
            &self.sampling,
        );
        self.prefetch_run_end = index + blocks_covered;
        let chunk_width = tile.reader.chunk_layout.chunk_width.max(1);
        let run_row_chunks = self.blocks[index..self.prefetch_run_end]
            .iter()
            .map(|b| (b.cols.end.div_ceil(chunk_width) - b.cols.start / chunk_width) as usize)
            .max()
            .unwrap_or(tile.reader.chunk_layout.chunks_across as usize);
        self.prefetcher = spawn_run_prefetcher(
            tile,
            misses,
            max_window_chunks,
            run_row_chunks,
            &PrefetchSettings {
                decode_budget_bytes: self.decode_budget_bytes,
                resident_bytes: widened_window_bytes(tile, self.bands.len(), max_window_chunks),
                decode_workers: self.decode_workers,
                fetch_workers: self.fetch_workers,
                prefetch_chunks: self.prefetch_chunks,
                profile: self.profile.as_ref(),
                skip_all_nodata: supports_native_tiled_window(tile, self.bands.len())
                    .then(|| self.selection.nodata.or(tile.reader.metadata.nodata)),
            },
        );
    }

    /// Read a window of `tile`, timed as decoding when no background prefetcher is running.
    fn load_window(
        &mut self,
        tile: &TileDescriptor,
        rows: Range<u32>,
        cols: Range<u32>,
        gap: Option<&Range<u32>>,
    ) -> Result<RowWindow> {
        use crate::run_profile::{Phase, PhaseTimer};
        let window_timer = self.profile.as_ref().map(|_| PhaseTimer::start());
        let decode_timer = self
            .prefetcher
            .is_none()
            .then(|| self.profile.as_ref().map(|_| PhaseTimer::start()))
            .flatten();
        let window = RowWindow::load_bands_skipping(
            tile,
            &self.bands,
            self.selection,
            rows,
            cols,
            gap,
            &mut self.cache,
            self.prefetcher.as_ref(),
            self.profile.as_deref(),
        )?;
        if let (Some(profile), Some(timer)) = (&self.profile, decode_timer) {
            timer.stop(profile, Phase::Decode);
        }
        if let (Some(profile), Some(timer)) = (&self.profile, window_timer) {
            timer.stop(profile, Phase::TransferWindowLoad);
        }
        Ok(window)
    }
}

impl ChunkSource for TransferBlocks {
    type Chunk = TransferChunk;

    fn eviction_key(&self) -> EvictionKey {
        EvictionKey::Latitude
    }

    /// The next block and its window. The block counts as returned even when reading
    /// its window fails, so a caller cannot resume past a lost block unnoticed.
    fn next_chunk(&mut self) -> Result<Option<TransferChunk>> {
        let index = self.next;
        let Some(block) = self.blocks.get(index).cloned() else {
            return Ok(None);
        };
        self.next += 1;
        self.ensure_prefetcher(index, &block);
        let mut chunk = TransferChunk {
            index,
            block,
            window: None,
            window_cols: None,
        };
        if chunk.block.extent.is_none() {
            return Ok(Some(chunk));
        }
        let mosaic = Arc::clone(&self.mosaic);
        let tile = &mosaic.tiles[chunk.block.tile];
        match self.mode {
            TransferMode::Interpolate(method) => {
                let (row_margin, col_margin) = interpolate_margins(
                    tile,
                    self.grid,
                    self.coarsest_res,
                    method,
                    &self.sampling,
                    self.bands.len(),
                );
                let rows = chunk.block.rows.start.saturating_sub(row_margin)
                    ..chunk.block.rows.end.saturating_add(row_margin);
                let cols = interpolate_window_cols(tile, &chunk.block.cols, col_margin);
                chunk.window =
                    Some(self.load_window(tile, rows, cols.cols.clone(), cols.gap.as_ref())?);
                chunk.window_cols = Some(cols);
            }
            TransferMode::Overlay { .. } => {
                let (rows, cols) = (chunk.block.rows.clone(), chunk.block.cols.clone());
                chunk.window = Some(self.load_window(tile, rows, cols, None)?);
            }
            TransferMode::AssignCenters | TransferMode::Auto => {}
        }
        Ok(Some(chunk))
    }

    fn unread_bound(&self) -> f64 {
        self.horizon[self.next.min(self.blocks.len())]
    }
}

/// A conservative lon/lat box: `lon` is `None` for every longitude, else `(west, east)`
/// with `west` in `[-180, 180)` and `west <= east < west + 360`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct ReachBox {
    pub south: f64,
    pub north: f64,
    pub lon: Option<(f64, f64)>,
}

/// Kilometers per degree of great-circle arc, rounded down: dividing a distance by it
/// over-estimates the angle.
const KM_PER_DEG_FLOOR: f64 = 111.0;

impl ReachBox {
    /// A box around everything within `radius_deg` of arc of `(lat, lon)`.
    pub(super) fn around(lat: f64, lon: f64, radius_deg: f64) -> Self {
        let south = (lat - radius_deg).max(-90.0);
        let north = (lat + radius_deg).min(90.0);
        let d_lon = radius_deg / cos_of(south, north);
        Self {
            south,
            north,
            lon: lon_interval(lon - d_lon, lon + d_lon, south, north),
        }
    }

    /// Whether the boxes' longitude ranges meet (on any branch).
    fn lon_overlaps(&self, other: &Self) -> bool {
        match (self.lon, other.lon) {
            (Some((w0, e0)), Some((w1, e1))) => [-360.0, 0.0, 360.0]
                .iter()
                .any(|shift| w0 <= e1 + shift && w1 + shift <= e0),
            _ => true,
        }
    }
}

/// The cosine of the latitude farthest from the equator in `[south, north]`, kept away
/// from zero near the poles.
fn cos_of(south: f64, north: f64) -> f64 {
    south.abs().max(north.abs()).min(89.9).to_radians().cos()
}

/// `(west, east)` normalized as in [`ReachBox`], or `None` when it spans every longitude
/// (or the box touches a pole).
fn lon_interval(west: f64, east: f64, south: f64, north: f64) -> Option<(f64, f64)> {
    if !(west.is_finite() && east.is_finite())
        || east - west >= 360.0
        || south <= -89.9
        || north >= 89.9
    {
        return None;
    }
    let shift = 360.0 * ((west + 180.0) / 360.0).floor();
    Some((west - shift, east - shift))
}

/// The blocks of one column band of one tile: those sharing a tile and a column range.
struct ReachRun {
    /// The union of the blocks' boxes.
    area: ReachBox,
    /// The blocks' plan indices, ascending.
    blocks: Vec<usize>,
    /// `north[i]`: the northernmost latitude a cell of `blocks[i..]` reaches.
    north: Vec<f64>,
}

impl ReachRun {
    fn last(&self) -> usize {
        *self.blocks.last().expect("a run has blocks")
    }

    /// The northernmost latitude a cell of the run's blocks from plan index `next` on
    /// reaches.
    fn unread_north(&self, next: usize) -> f64 {
        let i = self.blocks.partition_point(|&b| b < next);
        self.north.get(i).copied().unwrap_or(f64::NEG_INFINITY)
    }
}

/// Runs by ascending last block. Suffix latitude bounds let us skip all
/// remaining runs once they lie entirely north or south of a group.
#[derive(Default)]
struct RunList {
    runs: Vec<u32>,
    south: Vec<f64>,
    /// `north[k]`: the northernmost latitude a cell of `runs[k..]` reaches.
    north: Vec<f64>,
}

impl RunList {
    fn new(order: Vec<u32>, runs: &[ReachRun]) -> Self {
        let mut south: Vec<f64> = order.iter().map(|&i| runs[i as usize].area.south).collect();
        let mut north: Vec<f64> = order.iter().map(|&i| runs[i as usize].north[0]).collect();
        for k in (0..north.len().saturating_sub(1)).rev() {
            south[k] = south[k].min(south[k + 1]);
            north[k] = north[k].max(north[k + 1]);
        }
        Self {
            runs: order,
            north,
            south,
        }
    }

    /// The first run in the list, among those not finished before plan index `next` and
    /// short of the position past which none reaches `area`, for which `hit` answers.
    fn find_unread(
        &self,
        runs: &[ReachRun],
        next: usize,
        area: &ReachBox,
        hit: impl FnMut(&u32) -> Option<usize>,
    ) -> Option<usize> {
        let first = self
            .runs
            .partition_point(|&i| runs[i as usize].last() < next);
        let end = first + self.north[first..].partition_point(|&n| n >= area.south);
        let end = first + self.south[first..end].partition_point(|&s| s <= area.north);
        self.runs[first..end].iter().find_map(hit)
    }
}

/// The column bands of a plan, and for each degree of longitude the bands whose boxes
/// cover it.
struct ReachIndex {
    /// The number of planned blocks the index was built for.
    blocks: usize,
    runs: Vec<ReachRun>,
    /// The run of each block, `u32::MAX` for a block without an extent.
    run_of: Vec<u32>,
    /// Run indices by degree of longitude (`floor(lon) + 180`), by ascending last block.
    by_degree: Vec<RunList>,
    /// Runs covering every longitude, by ascending last block.
    everywhere: RunList,
    /// Every run, by ascending last block.
    all: RunList,
    /// The runs [`Self::reaches`] has tested, for tests of how much it searches.
    #[cfg(test)]
    tested: std::sync::atomic::AtomicUsize,
}

impl ReachIndex {
    fn new(blocks: &[Block], grid: GridKind, coarsest_res: u8, overlay: bool) -> Self {
        // A cell of a block lies within one cell diameter of the block's padded extent.
        let margin = grid.spec().max_cell_diameter_km(coarsest_res) / KM_PER_DEG_FLOOR;
        let block_box = |b: &Block| {
            let ext = b.extent.as_ref()?;
            let [west, south, east, north] = pad_block_extent(ext, grid, coarsest_res, overlay);
            let (south, north) = ((south - margin).max(-90.0), (north + margin).min(90.0));
            let full = west == -180.0 && east == 180.0;
            let east = if east < west { east + 360.0 } else { east };
            let d_lon = margin / cos_of(south, north);
            Some(ReachBox {
                south,
                north,
                lon: if full {
                    None
                } else {
                    lon_interval(west - d_lon, east + d_lon, south, north)
                },
            })
        };
        let mut keys = std::collections::HashMap::new();
        let mut runs: Vec<ReachRun> = Vec::new();
        let mut run_of = vec![u32::MAX; blocks.len()];
        let mut boxes = Vec::new();
        for (i, b) in blocks.iter().enumerate() {
            let Some(area) = block_box(b) else {
                continue;
            };
            let key = (b.tile, b.cols.start, b.cols.end);
            let run = *keys.entry(key).or_insert_with(|| {
                runs.push(ReachRun {
                    area,
                    blocks: Vec::new(),
                    north: Vec::new(),
                });
                runs.len() as u32 - 1
            });
            let r = &mut runs[run as usize];
            r.area = union(&r.area, &area);
            r.blocks.push(i);
            run_of[i] = run;
            boxes.push((run, area.north));
        }
        for (run, north) in boxes {
            runs[run as usize].north.push(north);
        }
        for r in &mut runs {
            for i in (0..r.north.len().saturating_sub(1)).rev() {
                r.north[i] = r.north[i].max(r.north[i + 1]);
            }
        }
        let mut all: Vec<u32> = (0..runs.len() as u32).collect();
        all.sort_by_key(|&i| runs[i as usize].last());
        let mut by_degree = vec![Vec::new(); 360];
        let mut everywhere = Vec::new();
        for &i in &all {
            match runs[i as usize].area.lon {
                Some((w, e)) if e - w < 359.0 => {
                    for degree in (w + 180.0).floor() as i64..=(e + 180.0).floor() as i64 {
                        by_degree[degree.rem_euclid(360) as usize].push(i);
                    }
                }
                _ => everywhere.push(i),
            }
        }
        let by_degree = by_degree
            .into_iter()
            .map(|list| RunList::new(list, &runs))
            .collect();
        let everywhere = RunList::new(everywhere, &runs);
        let all = RunList::new(all, &runs);
        Self {
            blocks: blocks.len(),
            runs,
            run_of,
            by_degree,
            everywhere,
            all,
            #[cfg(test)]
            tested: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// See [`TransferBlocks::current_run_bound`].
    fn current_bound(&self, next: usize) -> f64 {
        self.run_of
            .get(next..)
            .and_then(|rest| rest.iter().find(|&&r| r != u32::MAX))
            .map_or(f64::NEG_INFINITY, |&r| {
                self.runs[r as usize].unread_north(next)
            })
    }

    /// See [`TransferBlocks::reaches`].
    fn reaches(&self, area: &ReachBox, next: usize) -> Option<usize> {
        let hit = |&i: &u32| {
            #[cfg(test)]
            self.tested
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let run = &self.runs[i as usize];
            if run.unread_north(next) < area.south
                || run.area.south > area.north
                || !run.area.lon_overlaps(area)
            {
                return None;
            }
            // Ask again once the run's blocks still to come all lie south of the area.
            let reaching = run.north.partition_point(|&n| n >= area.south);
            Some(run.blocks[reaching - 1] + 1)
        };
        let unread = |list: &RunList| list.find_unread(&self.runs, next, area, hit);
        if let Some(at) = unread(&self.everywhere) {
            return Some(at);
        }
        match area.lon {
            Some((w, e)) if e - w < 359.0 => {
                let degrees = (w + 180.0).floor() as i64..=(e + 180.0).floor() as i64;
                degrees
                    .into_iter()
                    .find_map(|d| unread(&self.by_degree[d.rem_euclid(360) as usize]))
            }
            _ => unread(&self.all),
        }
    }
}

/// A box holding both boxes.
fn union(a: &ReachBox, b: &ReachBox) -> ReachBox {
    let (south, north) = (a.south.min(b.south), a.north.max(b.north));
    let lon = match (a.lon, b.lon) {
        (Some((w0, e0)), Some((w1, e1))) => {
            // Move b's range to the branch nearest a's before joining them.
            let shift = 360.0 * (((w0 + e0) - (w1 + e1)) / 720.0).round();
            lon_interval(w0.min(w1 + shift), e0.max(e1 + shift), south, north)
        }
        _ => None,
    };
    ReachBox { south, north, lon }
}
