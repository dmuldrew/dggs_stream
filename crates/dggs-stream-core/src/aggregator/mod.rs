//! Core DGGS aggregation engines for raster data.
//!
//! This module implements the core DGGS aggregation engines. It uses a
//! "southernmost scan-line horizon eviction" architecture that maintains only
//! active accumulators under a configurable budget, spilling to disk as needed
//! for multi-gigabyte rasters.
//!
//! # Architecture & Key Submodules
//!
//! - [`accumulator`](crate::aggregator::accumulator): Welford online statistics accumulation (mean, variance, min, max, count, sum).
//! - [`categorical`](crate::aggregator::categorical): Class frequency tracking and mode computation for discrete rasters.
//! - [`h3_scanline`](crate::aggregator::h3_scanline): Exact H3 indexing of a WGS84 point.
//! - [`horizon_streamer`](crate::aggregator::horizon_streamer): Southernmost scan-line horizon eviction engine for single-resolution streaming.
//! - [`multi_horizon`](crate::aggregator::multi_horizon): Single-pass multi-resolution fusion and concurrent horizon streaming.
//! - [`nodata`](crate::aggregator::nodata): NoData detection, value casting, and dispatching.
//! - [`quantiles`](crate::aggregator::quantiles): Streaming percentile sketches for approximate quantiles.
//! - [`remap`](crate::aggregator::remap): Category remapping and value reclassification rules.
//! - [`sampling`](crate::aggregator::sampling): Quadrature sampling patterns (sub-pixel and sub-cell polygon).
//! - [`simd`](crate::aggregator::simd): Vectorized span accumulation using SIMD operations.

/// Online statistical accumulators using Welford's algorithm.
pub mod accumulator;
/// Ground-area-weighted continuous accumulator state.
pub mod area_accumulator;
/// Ground-area-weighted categorical statistics.
pub mod area_categorical;
/// Frequency tracking and summary metrics for categorical raster data.
pub mod categorical;
/// Hashing for maps keyed by raw grid cell indices.
pub mod cell_hash;
pub mod exact;
/// Exact H3 indexing of a WGS84 point.
pub mod h3_scanline;
/// Southernmost scan-line horizon eviction engine for single-resolution streaming.
pub mod horizon_streamer;
/// Single-pass multi-resolution fusion and horizon streaming engines.
pub mod multi_horizon;
/// NoData value detection, type casting, and chunk skipping utilities.
pub mod nodata;
/// NoData policy and decimal rounding applied when cells are serialized.
pub mod output_policy;
/// Streaming quantile and percentile sketches.
pub mod quantiles;
/// Category remapping rules and value reclassification.
pub mod remap;
/// Quadrature offsets for sub-pixel and sub-cell polygon sampling.
pub mod sampling;
/// Vectorized contiguous span accumulation using SIMD.
pub mod simd;

/// Online continuous accumulator maintaining Welford summary statistics for a grid cell.
pub use accumulator::ContinuousAccumulator;
/// Categorical accumulator tracking class frequencies and uniformity metrics for a grid cell.
pub use categorical::{CategoricalAccumulator, CategoricalUniformity};
/// Horizon eviction tracking structures and spatial bounding box helpers.
pub use horizon_streamer::{chunk_intersects_bbox, compute_h3_cell_south_lat, CellEvictionEntry};
/// Multi-resolution horizon streamers, output records, and configuration.
pub use multi_horizon::{
    MultiCategoricalHorizonStreamer, MultiCategoricalRecord, MultiContinuousRecord,
    MultiResolutionConfig, MultiScanHorizonStreamer, QuantileTarget, RecordStreamer,
};
/// NoData detection, chunk skipping checks, and sentinel value casting.
pub use nodata::{is_chunk_all_nodata, is_decoding_result_all_nodata, NodataCast};
pub use output_policy::{NodataPolicy, OutputPolicy};
/// Memory-efficient streaming sketch for calculating approximate percentiles.
pub use quantiles::QuantileSketch;
/// Category remapping engine, rules, and unmapped value handling policies.
pub use remap::{CategoryRemapper, RemapRule, UnmappedAction};
/// Sub-pixel and sub-cell quadrature sample points and polygon samplers.
pub use sampling::{CellPolygonSampler, SamplePoint, SamplingPattern};
/// SIMD-accelerated horizontal span accumulator.
pub use simd::SimdSpanAccumulate;
