//! Parallel raster decode prefetching and bounded delivery primitives.
//!
//! The queue, byte-budget, buffer-pool, and decoder-cache primitives live in focused
//! child modules; the readers compose them into background decode workers.

mod budget;
mod buffer_pool;
mod cache;
mod chunk_reader;
mod mosaic_reader;
mod ordered_queue;
mod worker;

pub use budget::{decoded_buffer_bytes, DecodeBudget};
pub use buffer_pool::DecodingBufferPool;
pub use cache::MAX_OPEN_DECODERS_PER_WORKER;
pub(crate) use chunk_reader::PrefetchedChunk;
pub use chunk_reader::{PrefetchItem, PrefetchedChunkReader};
pub use mosaic_reader::{MosaicPrefetchItem, PrefetchedMosaicReader};
pub use ordered_queue::OrderedPrefetchQueue;
