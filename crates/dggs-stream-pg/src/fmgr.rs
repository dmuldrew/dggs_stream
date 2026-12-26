//! Loadable-module glue for a real PostgreSQL server (`pg-extension` feature).
//!
//! Provides the `PG_MODULE_MAGIC` block, the `text`/`bytea` scalar functions and the
//! value-per-call set-returning functions declared in `sql/dggs_stream--0.10.0.sql`, for
//! H3 and, under `a5_` / `s2_` / `healpix_` names, the other grids. These call into the
//! server (`palloc`, `ereport`, `funcapi`), so they are only compiled when building the
//! extension library itself.
//!
//! PostgreSQL reports errors with `longjmp`. Every entry point therefore finishes all
//! Rust work (dropping owned values) before raising an error, and copies the message
//! into `palloc`'d memory first.

#[cfg(target_endian = "big")]
compile_error!("dggs-stream-pg varlena handling assumes a little-endian target");
#[cfg(not(target_pointer_width = "64"))]
compile_error!("dggs-stream-pg assumes 64-bit Datums (FLOAT8PASSBYVAL)");

mod abi;
mod magic;
mod scalars;
mod srf;

pub use abi::transform_failure_warning;
pub use magic::{Pg_magic_func, Pg_magic_struct};
pub use scalars::*;
pub use srf::*;
