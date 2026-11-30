//! Parallel asynchronous chunk prefetching queue for remote COGs.
//!
//! Provides high-concurrency background network prefetching with HTTP Range request coalescing.
//! Merges consecutive/nearby chunk byte ranges to cut HTTP round-trips by 2x–5x and streams
//! compressed chunk payloads ahead of scanline processing.
//!
//! Memory is bounded by bytes: before each request a worker reserves the
//! range's size against [`RemotePrefetchConfig::max_buffered_bytes`], and the
//! reservation lasts until the last chunk sliced from that response is
//! dropped. Chunks share their response buffer instead of being copied.
//! Consumer requests take priority over speculative prefetches. Unrequested
//! responses may be evicted under pressure and fetched again on demand.

mod queue;
mod state;
mod types;

pub use queue::RemoteChunkPrefetchQueue;
pub use state::PrefetchedChunk;
pub use types::{
    coalesce_chunk_ranges, ChunkLocation, CoalescedRange, RemotePrefetchConfig,
    DEFAULT_MAX_COALESCE_BYTES, DEFAULT_MAX_COALESCE_GAP, DEFAULT_PREFETCH_BUDGET_BYTES,
    DEFAULT_PREFETCH_QUEUE_CAPACITY, DEFAULT_PREFETCH_WORKERS,
};
