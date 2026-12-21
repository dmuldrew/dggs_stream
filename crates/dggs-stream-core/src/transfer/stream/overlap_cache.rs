//! Cell overlaps kept across scans of one raster geometry.
//!
//! Overlay spends most of its time projecting cells and clipping them against the
//! pixel grid. When the same grid is scanned again with other data (the time steps
//! of a Zarr cube), the overlaps are the same: an [`OverlapCache`] keeps each
//! block's cells and their pixel spans, so later scans only accumulate.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use super::workers::OverlapRun;

/// Bytes of overlaps a cache holds by default. Blocks past it are clipped again on
/// every scan.
pub const DEFAULT_OVERLAP_CACHE_BYTES: usize = 1 << 30;

/// Overlaps of cells with pixels, shared by the overlay streams of one raster
/// geometry. Share one only between scans of the same tiles, blocks, resolutions
/// and bbox: entries are found by block and resolution alone.
pub struct OverlapCache {
    blocks: Mutex<HashMap<BlockKey, Arc<BlockOverlaps>>>,
    bytes: AtomicUsize,
    budget: usize,
}

impl std::fmt::Debug for OverlapCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OverlapCache")
            .field("bytes", &self.bytes())
            .field("budget", &self.budget)
            .finish()
    }
}

impl OverlapCache {
    /// A cache holding at most `budget` bytes of overlaps.
    pub fn new(budget: usize) -> Self {
        Self {
            blocks: Mutex::new(HashMap::new()),
            bytes: AtomicUsize::new(0),
            budget,
        }
    }

    /// Bytes of overlaps held.
    pub fn bytes(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }

    /// Blocks whose overlaps are held.
    pub fn blocks(&self) -> usize {
        self.blocks.lock().map_or(0, |blocks| blocks.len())
    }

    pub(super) fn get(&self, key: &BlockKey) -> Option<Arc<BlockOverlaps>> {
        self.blocks.lock().ok()?.get(key).cloned()
    }

    /// Keeps `overlaps` if they fit in the budget.
    pub(super) fn insert(&self, key: BlockKey, overlaps: &Arc<BlockOverlaps>) {
        let size = overlaps.bytes();
        let fits = self
            .bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |held| {
                held.checked_add(size).filter(|&total| total <= self.budget)
            })
            .is_ok();
        if !fits {
            return;
        }
        let Ok(mut blocks) = self.blocks.lock() else {
            self.bytes.fetch_sub(size, Ordering::Relaxed);
            return;
        };
        if let Some(previous) = blocks.insert(key, Arc::clone(overlaps)) {
            self.bytes.fetch_sub(previous.bytes(), Ordering::Relaxed);
        }
    }
}

/// A block of one tile, at one resolution.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct BlockKey {
    pub(super) resolution: u8,
    pub(super) tile: usize,
    pub(super) rows: (u32, u32),
    pub(super) cols: (u32, u32),
}

/// The cells meeting a block, and how each overlaps its pixels.
pub(super) struct BlockOverlaps {
    pub(super) cells: Vec<u64>,
    pub(super) geometry: Vec<CellGeometry>,
}

impl BlockOverlaps {
    fn bytes(&self) -> usize {
        let spans: usize = self
            .geometry
            .iter()
            .map(|geometry| match geometry {
                CellGeometry::Ready { spans, .. } => spans.len() * size_of::<CachedSpan>(),
                CellGeometry::PoleRuns(runs) => runs.len() * size_of::<OverlapRun>(),
                _ => 0,
            })
            .sum();
        self.cells.len() * (size_of::<u64>() + size_of::<CellGeometry>()) + spans
    }
}

/// How one cell meets a block's pixels.
pub(super) enum CellGeometry {
    /// The cell's polygons span `start_row..end_row` and `start_col..end_col` on the
    /// tile, cover `spans` of the block, and lie within `clipped_cols x clipped_rows`.
    Ready {
        start_row: i64,
        end_row: i64,
        start_col: i64,
        end_col: i64,
        clipped_cols: Range<u32>,
        clipped_rows: Range<u32>,
        spans: Box<[CachedSpan]>,
    },
    /// No polygon reaches the block.
    Empty { end_row: i64 },
    /// The cell encloses a pole.
    Pole,
    /// The cell encloses a pole, and holds the centers of these pixels of the block.
    PoleRuns(Box<[OverlapRun]>),
    /// The cell could not be projected or clipped.
    Failed,
    /// Spans that do not fit a [`CachedSpan`]: the cell is clipped on every scan.
    Clip,
}

/// Pixels `c0..c1` of tile row `row`, each overlapped by `area` of a pixel.
#[derive(Clone, Copy)]
pub(super) struct CachedSpan {
    pub(super) row: i64,
    pub(super) c0: i32,
    pub(super) c1: i32,
    pub(super) area: f64,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(spans: usize) -> Arc<BlockOverlaps> {
        let span = CachedSpan {
            row: 0,
            c0: 0,
            c1: 1,
            area: 0.5,
        };
        Arc::new(BlockOverlaps {
            cells: vec![7],
            geometry: vec![CellGeometry::Ready {
                start_row: 0,
                end_row: 1,
                start_col: 0,
                end_col: 1,
                clipped_cols: 0..1,
                clipped_rows: 0..1,
                spans: vec![span; spans].into_boxed_slice(),
            }],
        })
    }

    fn key(resolution: u8) -> BlockKey {
        BlockKey {
            resolution,
            tile: 0,
            rows: (0, 1),
            cols: (0, 1),
        }
    }

    #[test]
    fn cache_keeps_blocks_within_its_budget() {
        let small = block(1);
        let large = block(1000);
        let cache = OverlapCache::new(small.bytes() * 2);
        cache.insert(key(1), &large);
        assert_eq!((cache.blocks(), cache.bytes()), (0, 0));
        cache.insert(key(1), &small);
        // Replacing a block releases its bytes.
        cache.insert(key(1), &small);
        assert_eq!((cache.blocks(), cache.bytes()), (1, small.bytes()));
        cache.insert(key(2), &small);
        cache.insert(key(3), &small);
        assert_eq!((cache.blocks(), cache.bytes()), (2, 2 * small.bytes()));
        assert!(cache.get(&key(2)).is_some() && cache.get(&key(3)).is_none());
    }
}
