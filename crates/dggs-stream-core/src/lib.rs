//! # `dggs-stream-core`
//!
//! Pure-Rust core engine for aggregating geospatial raster data (GeoTIFF, Cloud-Optimized GeoTIFFs)
//! into Discrete Global Grid System cells, emitting Arrow C Data/Stream (`ArrowArrayStream`),
//! columnar `RecordBatch`es, Parquet/GeoParquet, and PMTiles v3 vector tile pyramids.

/// Scanline accumulation and statistical aggregation of raster pixels into DGGS cells.
pub mod aggregator;
/// Adaptive-resolution k-anonymity rollups with capped distinct-entity tracking.
pub mod anonymize;
/// Rejoin polygon parts cut at the antimeridian before full-containment fills.
mod antimeridian;
/// Open cells per (time bin, resolution) under one memory budget, with spilling.
mod cells;
/// Columnar `RecordBatch` representation, streaming readers, Arrow C Data/Stream interface, and IPC.
pub mod columnar;
/// Cloud-Optimized Point Cloud (COPC 1.0) and LAS/LAZ streaming onto DGGS cells.
pub mod copc;
/// Coordinate reference system (CRS) detection, parsing, and reprojection.
pub mod crs;
/// Shared zero-allocation hexadecimal formatting and WKB geometry encoding utilities.
pub mod encoding;
/// Tagging points with the statistics of the cells they fall in.
pub mod enrich;
/// Environment variables under the `DGGS_STREAM_` prefix.
pub mod env;
/// Crate-wide error handling types and result alias.
pub mod error;
/// Position fixes in track and time order.
pub mod fixes;
/// Polygons to cells by area share, the footprint step of polygon aggregation.
pub mod geometries;
/// Configurable DGGS grid backends (H3, A5, S2 and HEALPix).
pub mod grid;
pub mod histogram;
/// Byte-range reads of local and remote inputs (HTTP, HTTPS, S3), shared by every reader.
pub mod io;
/// The `kind` option: continuous measurements or categorical class codes.
pub mod kind;
/// Native Parquet and GeoParquet streaming export.
pub mod parquet;
/// Direct PMTiles v3 vector tile export with MVT encoding.
pub mod pmtiles;
/// Aggregation of WGS84 point events onto DGGS cells (`points_to_cells`).
pub mod points;
/// Polygon fill for the nested grids (S2, HEALPix).
mod polygon_fill;
/// GeoTIFF file decoding, metadata extraction, and chunked raster I/O.
pub mod raster;
/// Resolution selection, including `auto` (cells matched to the pixel size).
pub mod resolution;
/// Opt-in runtime telemetry of a scan, by pipeline phase.
pub mod run_profile;
/// Engine-neutral grid scalar and utility operations (H3, A5, S2, HEALPix).
pub mod scalar_ops;
/// The names of the raster scan options shared by the DuckDB and Python bindings.
pub mod scan_options;
/// Inputs read as ordered chunks with certified bounds, so cells finish early.
pub mod source;
/// Stay-point detection: where tracks of fixes stopped.
pub mod stays;
/// Satellite swath ingestion (Sentinel-5P, MODIS, VIIRS) with scanline eviction and pixel footprints.
pub mod swath;
/// Track interpolation: the cells a track passes through between its fixes.
pub mod tracks;
/// Cross-format dataset transcoding pipelines (e.g. Parquet to PMTiles).
pub mod transcode;
/// Transfer modes: how pixels map onto cells (`assign_centers`, `interpolate`, `overlay`).
pub mod transfer;
/// Pure-Rust Zarr (v2, v3, Kerchunk v1) climate & weather cubes with a time axis.
pub mod zarr;

/// Compiles the example in the README, which is the crate's page on crates.io.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

pub use a5;
pub use grid::{GridBackend, GridKind, GridSpec, MAX_GRID_RESOLUTIONS};
pub use h3o;
pub use h3o::{CellIndex, LatLng, Resolution};
pub use healpix;
pub use resolution::ResolutionSpec;
pub use s2;
