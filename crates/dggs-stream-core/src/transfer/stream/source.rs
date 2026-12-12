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
