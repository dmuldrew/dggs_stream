//! dggs-stream-python integration tests, linked into a single test binary.

pub use dggs_stream_test_support as helpers;

mod batch_reader;
mod c_abi;
mod capsules;
mod exports;
mod grids;
mod partitions;
mod scalars;
mod transform_failures;
