//! Zarr (v2, v3, Kerchunk v1) climate & weather cube reader and streaming aggregator via [`zarrs`].
//!
//! Stores and decoded chunks/subchunks from [`zarrs`] (including Zarr v3 `sharding_indexed`,
//! Blosc1/2, Zstd, gzip/zlib, `bz2`, `crc32c`, `bitround`, `fixedscaleoffset`, transpose) are
//! adapted directly into [`GeoTiffStreamReader`](crate::raster::GeoTiffStreamReader) via
//! [`ExternalChunkSource`](crate::raster::ExternalChunkSource), reusing every DGGS grid, CRS
//! transform (including analytical [`RotatedPoleFast`](crate::crs::transformer::RotatedPoleFast)
//! for CORDEX regional climate grids), transfer mode (`assign_centers`, `interpolate`, `overlay`,
//! `mass_preserve`), and WGS84 `ground_area` kernel without Python `zarr`/`xarray` or
//! NetCDF/HDF5 dependencies.
//!
//! Multi-step cubes with a time axis support both **time-major** (one spatial pass per step,
//! cells close per step) and **space-major** (time steps grouped within chunks via
//! [`MultiBandStreamer`](crate::aggregator::multi_horizon::multiband::MultiBandStreamer)) traversal,
//! emitting either a long `(cell, resolution, time, ...)` table or folding across time via
//! `mean`, `min`, `max`, `sum`, or `pool`.

pub mod codecs;
mod decode_guard;
mod fold;
pub mod metadata;
mod pyramid;
mod rollup;
pub mod scan;
mod statistics;
pub mod store;

pub use metadata::{
    inspect_zarr_cube, TimeAxis, ZarrArrayMeta, ZarrCubeInfo, ZarrCubeMetadata, ZarrFormat,
    ZarrOpenOptions, ZarrVariableInfo,
};
pub use pyramid::{PyramidDtype, ZarrPyramidConfig, ZarrPyramidWriter};
pub use scan::{
    scan_zarr, Rollup, TimeAgg, ZarrBatchReader, ZarrChunkCounter, ZarrScanConfig, ZarrScanStats,
    ZarrTraversal,
};
pub use store::{open_zarr_store, FilesystemStore, HttpStore, KerchunkStore, ZarrStore};
