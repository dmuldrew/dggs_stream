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
    #[cfg(test)]
    pub(crate) force_span_replay: bool,
    #[cfg(test)]
    pub(crate) flat_blocks: AtomicUsize,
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
            #[cfg(test)]
            force_span_replay: false,
            #[cfg(test)]
            flat_blocks: AtomicUsize::new(0),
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

    /// Keeps `overlaps` if they fit in the budget, replacing any held for `key`.
    pub(super) fn insert(&self, key: BlockKey, overlaps: &Arc<BlockOverlaps>) {
        let Ok(mut blocks) = self.blocks.lock() else {
            return;
        };
        // Only writers holding the lock change `bytes`.
        let replaced = blocks.get(&key).map_or(0, |previous| previous.bytes());
        let held = self.bytes.load(Ordering::Relaxed) - replaced;
        let Some(total) = held
            .checked_add(overlaps.bytes())
            .filter(|&total| total <= self.budget)
        else {
            return;
        };
        blocks.insert(key, Arc::clone(overlaps));
        self.bytes.store(total, Ordering::Relaxed);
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

/// A worker's geometry and exclusive run end for each consecutive cell.
pub(super) struct RowBatch {
    pub(super) rows: Vec<(CellGeometry, usize)>,
    pub(super) runs: Vec<OverlapRun>,
}

/// The cells meeting a block, and how each overlaps its pixels.
pub(super) struct BlockOverlaps {
    pub(super) cells: Vec<u64>,
    pub(super) geometry: Vec<CellGeometry>,
    // CSR rows in cell order. Each entry represents a horizontal run of
    // equal-weight pixels so a large interior never expands to one entry per pixel.
    offsets: Vec<usize>,
    runs: Vec<OverlapRun>,
}

impl BlockOverlaps {
    pub(super) fn new(cells: Vec<u64>, batches: Vec<RowBatch>) -> Self {
        let mut offsets = Vec::with_capacity(cells.len() + 1);
        let mut runs = Vec::with_capacity(batches.iter().map(|batch| batch.runs.len()).sum());
        let mut geometry = Vec::with_capacity(cells.len());
        offsets.push(0);
        for batch in batches {
            let base = runs.len();
            for (bounds, end) in batch.rows {
                geometry.push(bounds);
                offsets.push(base + end);
            }
            runs.extend(batch.runs);
        }
        debug_assert_eq!(geometry.len(), cells.len());
        debug_assert_eq!(offsets.last(), Some(&runs.len()));
        Self {
            cells,
            geometry,
            offsets,
            runs,
        }
    }

    #[inline]
    pub(super) fn row(&self, index: usize) -> &[OverlapRun] {
        &self.runs[self.offsets[index]..self.offsets[index + 1]]
    }

    fn bytes(&self) -> usize {
        let poles: usize = self
            .geometry
            .iter()
            .map(|geometry| match geometry {
                CellGeometry::PoleRuns(runs) => size_of_val(&**runs),
                _ => 0,
            })
            .sum();
        self.cells.capacity() * size_of::<u64>()
            + self.geometry.capacity() * size_of::<CellGeometry>()
            + self.offsets.capacity() * size_of::<usize>()
            + self.runs.capacity() * size_of::<OverlapRun>()
            + poles
    }
}

/// How one cell meets a block's pixels.
pub(super) enum CellGeometry {
    /// The cell's polygons span `start_row..end_row` and `start_col..end_col` on the
    /// tile, and lie within `clipped_cols x clipped_rows`.
    Ready {
        start_row: i64,
        end_row: i64,
        start_col: i64,
        end_col: i64,
        clipped_cols: Range<u32>,
        clipped_rows: Range<u32>,
    },
    /// No polygon reaches the block.
    Empty { end_row: i64 },
    /// The cell encloses a pole.
    Pole,
    /// The cell encloses a pole, and holds the centers of these pixels of the block.
    PoleRuns(Box<[OverlapRun]>),
    /// The cell could not be projected or clipped.
    Failed,
    /// Pixels outside the u32 window index range: the cell is clipped on every scan.
    Clip,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(spans: usize) -> Arc<BlockOverlaps> {
        let run = OverlapRun {
            pixel: 0,
            len: 1,
            area: 0.5,
        };
        Arc::new(BlockOverlaps::new(
            vec![7],
            vec![RowBatch {
                rows: vec![(
                    CellGeometry::Ready {
                        start_row: 0,
                        end_row: 1,
                        start_col: 0,
                        end_col: 1,
                        clipped_cols: 0..1,
                        clipped_rows: 0..1,
                    },
                    spans,
                )],
                runs: vec![run; spans],
            }],
        ))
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
