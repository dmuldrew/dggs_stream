//! Remote prefetch configuration, chunk locations, and range coalescing.

/// Default configuration parameters for remote prefetching
pub const DEFAULT_PREFETCH_WORKERS: usize = 8;
pub const DEFAULT_MAX_COALESCE_GAP: u64 = 32768; // 32 KB
pub const DEFAULT_MAX_COALESCE_BYTES: u64 = 2 * 1024 * 1024; // 2 MB
pub const DEFAULT_PREFETCH_QUEUE_CAPACITY: usize = 64;
/// Default cap on response bytes held: requests in flight plus fetched
/// responses still referenced (enough for 8 workers × 2 MB ranges, twice).
pub const DEFAULT_PREFETCH_BUDGET_BYTES: u64 = 32 * 1024 * 1024;

/// Location of a chunk in its container file
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkLocation {
    pub tile_idx: usize,
    pub chunk_idx: u32,
    pub offset: u64,
    pub length: u64,
}

/// A coalesced byte range merging one or more nearby chunks into a single HTTP request
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoalescedRange {
    pub tile_idx: usize,
    pub start_offset: u64,
    pub end_offset: u64, // inclusive: start..=end
    /// Slices inside the fetched response: (chunk_idx, slice_start, slice_len)
    pub chunk_slices: Vec<(u32, usize, usize)>,
}

/// Configuration for the asynchronous remote prefetch queue
#[derive(Debug, Clone)]
pub struct RemotePrefetchConfig {
    pub num_workers: usize,
    pub max_gap_bytes: u64,
    pub max_range_bytes: u64,
    /// Fetched chunks that may wait to be taken (at least 16). Checked before
    /// each request, so one coalesced response can exceed it. Unrequested
    /// responses may be evicted to admit a blocking consumer request.
    pub queue_capacity: usize,
    /// Response bytes the queue may hold: requests in flight plus fetched
    /// responses still referenced by untaken chunks or by callers. A single
    /// range larger than this is still fetched, but only when nothing else is
    /// held.
    pub max_buffered_bytes: u64,
}

impl Default for RemotePrefetchConfig {
    fn default() -> Self {
        Self {
            num_workers: DEFAULT_PREFETCH_WORKERS,
            max_gap_bytes: DEFAULT_MAX_COALESCE_GAP,
            max_range_bytes: DEFAULT_MAX_COALESCE_BYTES,
            queue_capacity: DEFAULT_PREFETCH_QUEUE_CAPACITY,
            max_buffered_bytes: DEFAULT_PREFETCH_BUDGET_BYTES,
        }
    }
}

/// Group consecutive or near-consecutive chunk byte ranges into coalesced requests.
///
/// Chunks are coalesced when they belong to the same tile, `next_offset >= current_end + 1`,
/// the gap between them does not exceed `max_gap_bytes`, and the total merged byte length
/// does not exceed `max_range_bytes`.
pub fn coalesce_chunk_ranges(
    chunks: &[ChunkLocation],
    max_gap_bytes: u64,
    max_range_bytes: u64,
) -> Vec<CoalescedRange> {
    if chunks.is_empty() {
        return Vec::new();
    }

    let mut ranges: Vec<CoalescedRange> = Vec::new();
    let mut current_range: Option<CoalescedRange> = None;

    for chunk in chunks {
        if chunk.length == 0 {
            continue;
        }

        let chunk_end = chunk.offset + chunk.length - 1;

        if let Some(ref mut curr) = current_range {
            // Must belong to the same tile to coalesce
            let same_tile = curr.tile_idx == chunk.tile_idx;
            let monotonic_offset = chunk.offset > curr.end_offset;

            if same_tile && monotonic_offset {
                let gap = chunk.offset - (curr.end_offset + 1);
                let new_total_len = (chunk_end + 1) - curr.start_offset;

                if gap <= max_gap_bytes && new_total_len <= max_range_bytes {
                    let slice_start = (chunk.offset - curr.start_offset) as usize;
                    let slice_len = chunk.length as usize;
                    curr.end_offset = chunk_end;
                    curr.chunk_slices
                        .push((chunk.chunk_idx, slice_start, slice_len));
                    continue;
                }
            }

            // Finish current range and prepare to start new range
            ranges.push(curr.clone());
        }

        current_range = Some(CoalescedRange {
            tile_idx: chunk.tile_idx,
            start_offset: chunk.offset,
            end_offset: chunk_end,
            chunk_slices: vec![(chunk.chunk_idx, 0, chunk.length as usize)],
        });
    }

    if let Some(last) = current_range {
        ranges.push(last);
    }

    ranges
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_coalesce_adjacent_chunks() {
        let chunks = vec![
            ChunkLocation {
                tile_idx: 0,
                chunk_idx: 0,
                offset: 1000,
                length: 4000,
            },
            ChunkLocation {
                tile_idx: 0,
                chunk_idx: 1,
                offset: 5000,
                length: 4000,
            },
            ChunkLocation {
                tile_idx: 0,
                chunk_idx: 2,
                offset: 9000,
                length: 2000,
            },
        ];

        let ranges = coalesce_chunk_ranges(&chunks, 32768, 2 * 1024 * 1024);
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0].start_offset, 1000);
        assert_eq!(ranges[0].end_offset, 10999);
        assert_eq!(ranges[0].chunk_slices.len(), 3);
        assert_eq!(ranges[0].chunk_slices[0], (0, 0, 4000));
        assert_eq!(ranges[0].chunk_slices[1], (1, 4000, 4000));
        assert_eq!(ranges[0].chunk_slices[2], (2, 8000, 2000));
    }

    #[test]
    fn test_coalesce_with_gap() {
        let chunks = vec![
            ChunkLocation {
                tile_idx: 0,
                chunk_idx: 0,
                offset: 1000,
                length: 4000,
            }, // 1000..4999
            ChunkLocation {
                tile_idx: 0,
                chunk_idx: 1,
                offset: 6000,
                length: 4000,
            }, // gap = 1000 (<= 32KB)
            ChunkLocation {
                tile_idx: 0,
                chunk_idx: 2,
                offset: 50000,
                length: 4000,
            }, // gap = 40000 (> 32KB) -> split
        ];

        let ranges = coalesce_chunk_ranges(&chunks, 32768, 2 * 1024 * 1024);
        assert_eq!(ranges.len(), 2);

        // Range 0: chunks 0 and 1
        assert_eq!(ranges[0].start_offset, 1000);
        assert_eq!(ranges[0].end_offset, 9999);
        assert_eq!(ranges[0].chunk_slices.len(), 2);
        assert_eq!(ranges[0].chunk_slices[0], (0, 0, 4000));
        assert_eq!(ranges[0].chunk_slices[1], (1, 5000, 4000));

        // Range 1: chunk 2
        assert_eq!(ranges[1].start_offset, 50000);
        assert_eq!(ranges[1].end_offset, 53999);
        assert_eq!(ranges[1].chunk_slices.len(), 1);
        assert_eq!(ranges[1].chunk_slices[0], (2, 0, 4000));
    }

    #[test]
    fn test_coalesce_max_range_limit() {
        let chunks = vec![
            ChunkLocation {
                tile_idx: 0,
                chunk_idx: 0,
                offset: 0,
                length: 600,
            },
            ChunkLocation {
                tile_idx: 0,
                chunk_idx: 1,
                offset: 600,
                length: 600,
            }, // cumulative 1200 > max_range 1000 -> split
        ];

        let ranges = coalesce_chunk_ranges(&chunks, 1024, 1000);
        assert_eq!(ranges.len(), 2);
        assert_eq!(ranges[0].start_offset, 0);
        assert_eq!(ranges[0].end_offset, 599);
        assert_eq!(ranges[1].start_offset, 600);
        assert_eq!(ranges[1].end_offset, 1199);
    }

    #[test]
    fn test_coalesce_multi_tile_split() {
        let chunks = vec![
            ChunkLocation {
                tile_idx: 0,
                chunk_idx: 0,
                offset: 1000,
                length: 4000,
            },
            ChunkLocation {
                tile_idx: 1,
                chunk_idx: 0,
                offset: 5000,
                length: 4000,
            }, // different tile -> split
        ];

        let ranges = coalesce_chunk_ranges(&chunks, 32768, 2 * 1024 * 1024);
        assert_eq!(ranges.len(), 2);
        assert_eq!(ranges[0].tile_idx, 0);
        assert_eq!(ranges[1].tile_idx, 1);
    }

    #[test]
    fn test_coalesce_skips_zero_byte_chunks() {
        let chunks = vec![
            ChunkLocation {
                tile_idx: 0,
                chunk_idx: 0,
                offset: 1000,
                length: 0, // Sparse/empty chunk
            },
            ChunkLocation {
                tile_idx: 0,
                chunk_idx: 1,
                offset: 1000,
                length: 4000,
            },
            ChunkLocation {
                tile_idx: 0,
                chunk_idx: 2,
                offset: 5000,
                length: 0, // Trailing empty chunk
            },
        ];

        let ranges = coalesce_chunk_ranges(&chunks, 32768, 2 * 1024 * 1024);
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0].chunk_slices.len(), 1);
        assert_eq!(ranges[0].chunk_slices[0], (1, 0, 4000));
    }
}
