//! dggs-stream-cli integration tests, linked into a single test binary.

pub use dggs_stream_test_support as helpers;

mod binary;
#[cfg(feature = "kafka")]
mod kafka_live;
mod partitions;
