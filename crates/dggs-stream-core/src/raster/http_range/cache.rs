//! Thread-safe byte caching for remote raster reads.

use rustc_hash::FxHashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use crate::error::{DggsStreamError, Result};

use super::DEFAULT_MAX_CACHED_BLOCKS;

/// Thread-safe in-memory cache for remote bytes.
///
/// Explicitly distinguishes between:
/// - A completely downloaded response (e.g. from an HTTP 200 probe or small file),
///   where all byte slices can be served directly from memory without network access.
/// - A block-sparse cache, where chunks are fetched in aligned `block_size` pages. It holds
///   at most `max_blocks` blocks ([`DEFAULT_MAX_CACHED_BLOCKS`] unless changed with
///   [`Self::with_max_blocks`]) and drops the least recently used one past that, so reading
///   a large file through it does not keep the whole file in memory.
pub struct ByteCache {
    block_size: usize,
    max_blocks: usize,
    complete_file: RwLock<Option<Arc<Vec<u8>>>>,
    blocks: RwLock<FxHashMap<u64, CachedBlock>>,
    /// Use counter; a block's `last_used` is the counter value of its latest lookup.
    clock: AtomicU64,
}

struct CachedBlock {
    data: Arc<Vec<u8>>,
    last_used: AtomicU64,
}

impl ByteCache {
    /// Create a cache representing a completely downloaded file.
    pub fn new_with_complete(data: Vec<u8>, block_size: usize) -> Self {
        Self {
            block_size,
            max_blocks: DEFAULT_MAX_CACHED_BLOCKS,
            complete_file: RwLock::new(Some(Arc::new(data))),
            blocks: RwLock::new(FxHashMap::default()),
            clock: AtomicU64::new(0),
        }
    }

    /// Create a cache initialized with a single block (e.g. block 0 from a partial range probe).
    pub fn new_with_initial_block(data: Vec<u8>, block_size: usize) -> Self {
        let mut blocks = FxHashMap::default();
        blocks.insert(
            0,
            CachedBlock {
                data: Arc::new(data),
                last_used: AtomicU64::new(0),
            },
        );
        Self {
            block_size,
            max_blocks: DEFAULT_MAX_CACHED_BLOCKS,
            complete_file: RwLock::new(None),
            blocks: RwLock::new(blocks),
            clock: AtomicU64::new(0),
        }
    }

    /// Keep at most `max_blocks` blocks (at least one), dropping the least recently used.
    pub fn with_max_blocks(mut self, max_blocks: usize) -> Self {
        self.max_blocks = max_blocks.max(1);
        self
    }

    /// Number of blocks currently cached.
    pub fn cached_blocks(&self) -> usize {
        self.blocks.read().map_or(0, |guard| guard.len())
    }

    #[inline]
    fn tick(&self) -> u64 {
        self.clock.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Returns `true` if the cache holds the complete file payload.
    pub fn is_complete(&self) -> bool {
        self.complete_file
            .read()
            .map(|guard| guard.is_some())
            .unwrap_or(false)
    }

    /// Configured block size in bytes.
    pub fn block_size(&self) -> usize {
        self.block_size
    }

    /// Attempt to copy bytes from the complete file cache if available.
    ///
    /// Returns `Ok(Some(copied_bytes))` if the complete file is present, or `Ok(None)` otherwise.
    pub fn copy_from_complete(&self, offset: u64, out: &mut [u8]) -> Result<Option<usize>> {
        let guard = self.complete_file.read().map_err(|_| {
            DggsStreamError::InvalidParameter("Remote HTTP cache lock poisoned".to_string())
        })?;
        if let Some(ref full) = *guard {
            let offset = offset as usize;
            if offset >= full.len() || out.is_empty() {
                return Ok(Some(0));
            }
            let actual_len = out.len().min(full.len() - offset);
            out[..actual_len].copy_from_slice(&full[offset..offset + actual_len]);
            return Ok(Some(actual_len));
        }
        Ok(None)
    }

    /// Get a cached block by block index if present, marking it as recently used.
    pub fn get_block(&self, block_idx: u64) -> Result<Option<Arc<Vec<u8>>>> {
        let guard = self.blocks.read().map_err(|_| {
            DggsStreamError::InvalidParameter("Remote HTTP cache lock poisoned".to_string())
        })?;
        Ok(guard.get(&block_idx).map(|block| {
            block.last_used.store(self.tick(), Ordering::Relaxed);
            Arc::clone(&block.data)
        }))
    }

    /// Insert a block into the cache under write lock, returning the retained reference
    /// (retaining any existing block if a race occurred). Past `max_blocks`, the least
    /// recently used other blocks are dropped; readers holding them keep their `Arc`.
    pub fn insert_block(&self, block_idx: u64, data: Arc<Vec<u8>>) -> Result<Arc<Vec<u8>>> {
        let mut guard = self.blocks.write().map_err(|_| {
            DggsStreamError::InvalidParameter("Remote HTTP cache lock poisoned".to_string())
        })?;
        let now = self.tick();
        let kept = match guard.entry(block_idx) {
            std::collections::hash_map::Entry::Occupied(entry) => {
                entry.get().last_used.store(now, Ordering::Relaxed);
                Arc::clone(&entry.get().data)
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                let block = entry.insert(CachedBlock {
                    data,
                    last_used: AtomicU64::new(now),
                });
                Arc::clone(&block.data)
            }
        };
        while guard.len() > self.max_blocks {
            // A linear scan: at most `max_blocks + 1` entries, once per network fetch.
            let oldest = guard
                .iter()
                .filter(|(&idx, _)| idx != block_idx)
                .min_by_key(|(_, block)| block.last_used.load(Ordering::Relaxed))
                .map(|(&idx, _)| idx);
            match oldest {
                Some(idx) => guard.remove(&idx),
                None => break,
            };
        }
        Ok(kept)
    }
}
