//! Official Apache Arrow C Data Interface (`ArrowSchema`, `ArrowArray`) and
//! Apache Arrow C Stream Interface (`ArrowArrayStream`) implementation.
//!
//! Conforms to:
//! - <https://arrow.apache.org/docs/format/CDataInterface.html>
//! - <https://arrow.apache.org/docs/format/CStreamInterface.html>
//!
//! Enables zero-copy and ABI-stable columnar data exchange across Polars, DataFusion,
//! PyArrow (`__arrow_c_stream__` / `__arrow_c_schema__` PyCapsules), DuckDB, and C/C++ consumers.

mod array;
mod schema;
mod stream;

pub use array::ArrowArray;
pub use schema::{ArrowSchema, ARROW_FLAG_NULLABLE};
pub use stream::{ArrowArrayStream, ArrowStreamBatches};

#[cfg(test)]
mod tests;
