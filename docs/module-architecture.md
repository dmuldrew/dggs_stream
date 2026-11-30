# Source Module Architecture & File Responsibilities

[← Back to README](../README.md)

This document details the responsibility of every source file in the engine crate
[`crates/dggs-stream-core/src/`](../crates/dggs-stream-core/src) and the DuckDB adapter
[`crates/dggs-stream-duckdb/src/`](../crates/dggs-stream-duckdb/src), organized by module.
The other engine adapters (DataFusion, Python/Polars, PostgreSQL, CLI) are covered in the
[engine deep dives](engines/README.md). Before the workspace split these modules lived
under the root `src/`.

---

### [`dggs-stream-duckdb/src/lib.rs`](../crates/dggs-stream-duckdb/src/lib.rs) — Crate Root & Extension Entry Points
Re-exports `dggs_stream_core::*` and declares the `ffi` and `functions` modules. Implements the DuckDB loadable extension entry points (`dggs_stream_init`, `dggs_stream_init_c_api`, `dggs_stream_version`, plus `raster_h3_*` aliases of all three) and coordinates registration of all table and scalar functions. The root crate's [`src/lib.rs`](../src/lib.rs) re-exports this crate, `dggs-stream-core` and `dggs-stream-cli` and builds the `libdggs_stream` shared library; the Python and PostgreSQL re-exports are behind its opt-in `python` and `pg` features (`full` enables both), so the shared library exports only the DuckDB entry points. The DataFusion adapter is the separate `dggs-stream-sedona` workspace.

### [`dggs-stream-core/src/lib.rs`](../crates/dggs-stream-core/src/lib.rs) — Engine Crate Root
Declares the engine modules below and re-exports `h3o` (`CellIndex`, `LatLng`, `Resolution`).

### [`dggs-stream-core/src/error.rs`](../crates/dggs-stream-core/src/error.rs) — Domain Error Types
Defines `DggsStreamError` via `thiserror`, unifying all recoverable error types across the pipeline (I/O, TIFF decoding, metadata parsing, CRS detection, PROJ4, H3, invalid parameters, DuckDB C-FFI, and streaming failures). Exports the crate-wide `Result<T>` alias.

---

### [`dggs-stream-core/src/crs/`](../crates/dggs-stream-core/src/crs) — Coordinate Reference System Detection & Reprojection

| File | Responsibility |
| :--- | :--- |
| [`mod.rs`](../crates/dggs-stream-core/src/crs/mod.rs) | CRS detection and parsing from the built-in EPSG codes (geographic, Web Mercator, Albers, UTM, polar, and European national grids with Helmert datum shifts; see crs-and-projection.md) or PROJ definition strings. Automatic UTM zone string synthesis. |
| [`transformer/`](../crates/dggs-stream-core/src/crs/transformer/mod.rs) | Three-tier coordinate reprojection pipeline: **Tier 1** `Wgs84Identity` (zero-cost passthrough for EPSG:4326/4269), **Tier 2** `WebMercatorFast` and `AlbersConicFast` (closed-form analytical transforms including 2-iteration Newton-Raphson inverse solver), **Tier 3** `Proj4` (general-purpose fallback via pure-Rust `proj4rs`). |

---

### [`dggs-stream-core/src/encoding/`](../crates/dggs-stream-core/src/encoding) — Zero-Allocation Hex & WKB Geometry Serialization

| File | Responsibility |
| :--- | :--- |
| [`mod.rs`](../crates/dggs-stream-core/src/encoding/mod.rs) | Module declarations and public re-exports (`fast_hex_u64`, `parse_hex_u64`, `cell_to_wkb`, `h3_index_to_wkb`). |
| [`fast_hex.rs`](../crates/dggs-stream-core/src/encoding/fast_hex.rs) | Zero-allocation hexadecimal formatting (`fast_hex_u64`) and parsing (`parse_hex_u64`) between 64-bit integer H3 cell IDs and lowercase hexadecimal ASCII strings using a 16-byte stack lookup table. |
| [`wkb.rs`](../crates/dggs-stream-core/src/encoding/wkb.rs) | Stack-allocated OGC 2D Polygon WKB serialization (`cell_to_wkb`, `h3_index_to_wkb`). Converts H3 cell boundaries directly into a 192-byte stack buffer (`WkbBuf`) in ~10–15 ns with zero heap allocations, accommodating 5-to-6 vertex Class II cells as well as Class III (odd) resolutions with up to 10 boundary vertices (189 bytes) and icosahedron-edge crossings (141–157 bytes). |

---

### [`dggs-stream-core/src/columnar/`](../crates/dggs-stream-core/src/columnar) — Columnar Batches & Arrow Interchange

| File | Responsibility |
| :--- | :--- |
| [`mod.rs`](../crates/dggs-stream-core/src/columnar/mod.rs) | Arrow-shaped columnar model (`ArrowDataType`, `ColumnField`, `ColumnSchema`, `ColumnArray`, `RecordBatch`) with canonical continuous / categorical wide / categorical long schemas, projection, and streaming `ContinuousBatchReader` / `CategoricalBatchReader` iterators with row limits. |
| [`arrow_c/`](../crates/dggs-stream-core/src/columnar/arrow_c) | Apache Arrow C Data (`ArrowSchema`, `ArrowArray`) and C Stream (`ArrowArrayStream`) interface: schema ownership in `schema.rs`, array buffers/import validation in `array.rs`, stream lifecycle in `stream.rs`, export from `RecordBatch` iterators with `release` callbacks, and import back via `collect_batches`. |
| [`ipc.rs`](../crates/dggs-stream-core/src/columnar/ipc.rs) | `RH3IPC01` binary columnar stream writer/reader and NDJSON (`JSONEachRow`) writer used by the CLI. |

### [`dggs-stream-core/src/scalar_ops.rs`](../crates/dggs-stream-core/src/scalar_ops.rs) — Engine-Neutral Cell Helpers
H3 scalar helpers (`h3_to_string`, `string_to_h3`, `h3_to_lat/lng`, `h3_get_resolution`, `h3_is_valid_*`, `h3_to_wkb_*`, `h3_cell_to_parent_*`), their grid-generic forms (`grid_lonlat_to_cell`, `grid_to_lat`, `grid_to_lng`, `grid_get_resolution`, `grid_is_valid_str`, `grid_to_wkb_u64`, `grid_cell_to_parent_u64`, `grid_polygon_to_cells_wkb_into`), resolution/bbox parsers and `estimate_raster_cardinality`, shared by the DuckDB, DataFusion, Python, PostgreSQL and CLI adapters.

---

### Grids — [`grid.rs`](../crates/dggs-stream-core/src/grid.rs), [`resolution.rs`](../crates/dggs-stream-core/src/resolution.rs), [`polygon_fill.rs`](../crates/dggs-stream-core/src/polygon_fill.rs)

Every stage of the pipeline works on any of the four grids. See [Grids](grids.md) for what they are and how each engine picks one.

| File | Responsibility |
| :--- | :--- |
| [`grid.rs`](../crates/dggs-stream-core/src/grid.rs) | `GridKind` (`H3`, `A5`, `S2`, `Healpix`) and its per-cell operations: `cell_at`, `center_lat_lng`, `boundary_lng_lat` (pole vertices spread along the pole), `parent`, `children_into`, `interior_pole`, `wgs84_bbox`, `base_cells_into`. `GridSpec` (`GridKind::spec()`) is one table of each grid's fixed properties: names and column names, resolution range, base cells, aperture, equal-area and sign-bit flags, edge model, pole model, row-space eviction support, PMTiles zoom model, cell-radius bound, polygon-fill engine and Parquet index annotation. Pipeline stages read the spec instead of matching on the grid. The per-sample indexing kernels are the `GridBackend` types (H3 through `h3o`'s `LatLngIndexer`, A5 with a guard near the poles, S2, and HEALPix indexed once at the deepest depth and shifted to coarser ones). |
| [`resolution.rs`](../crates/dggs-stream-core/src/resolution.rs) | `ResolutionSpec`: explicit resolutions, or `auto` / `auto±N`. `area_matched_resolution` picks the resolution whose mean cell area best matches the raster's ground pixel area, measured at the raster's centre through its geotransform and CRS. |
| [`polygon_fill.rs`](../crates/dggs-stream-core/src/polygon_fill.rs) | Polygon fill for S2 and HEALPix: descends the 4-ary hierarchy from the base cells, testing traced cell rings against the polygon in lon/lat for every containment mode, with a cell-count estimate that refuses oversized requests up front. H3 uses `h3o`'s tiler and A5 the `a5` crate. |

### Scan options — [`transfer/`](../crates/dggs-stream-core/src/transfer), [`histogram.rs`](../crates/dggs-stream-core/src/histogram.rs), [`run_profile.rs`](../crates/dggs-stream-core/src/run_profile.rs)

Grid-independent options a scan can add to the default pixel-centre kernel. See [Scan Options](scan-options.md).

| File | Responsibility |
| :--- | :--- |
| [`transfer/mod.rs`](../crates/dggs-stream-core/src/transfer/mod.rs) | `TransferMode` (`AssignCenters`, `Interpolate(Interpolation)`, `Overlay { weighted, mass_preserve }`) and its validation against other options. |
| [`transfer/stream.rs`](../crates/dggs-stream-core/src/transfer/stream.rs) | `TransferStream`: plans each tile into blocks of rows and cells, and runs `interpolate` and `overlay` over them. It holds the cells still open across a block edge, finishes them once no later pixel can reach them, honours bbox, mosaic ownership, alpha and `emit`, and normalises weights under `mass_preserve`. The continuous and categorical streamers hand off to it when `config.transfer` is not the default; the horizon kernel is then idle. |
| [`transfer/stream/edges.rs`](../crates/dggs-stream-core/src/transfer/stream/edges.rs) | Samples each side of a cell in its native geometry (great circle, HEALPix projection, A5 face) and subdivides it until the projected curve is within 1/64 pixel of its chord. Returns the corners unchanged, without allocating, when no side needs it. Sides that meet a pole stay straight. |
| [`transfer/window.rs`](../crates/dggs-stream-core/src/transfer/window.rs) | `RowWindow`: a band of rows of one band as `f64` (NoData and zero-alpha pixels as NaN), decoded through a chunk cache shared by consecutive windows. |
| [`transfer/interp.rs`](../crates/dggs-stream-core/src/transfer/interp.rs) | Nearest, bilinear, bicubic and Lanczos interpolation at a pixel position, with NoData-aware fallbacks. |
| [`transfer/clip.rs`](../crates/dggs-stream-core/src/transfer/clip.rs) | Overlap of a cell polygon (in pixel space) with each pixel it touches: an Edge-DDA walk of the polygon edges and a Green's-theorem prefix sum per row, reported as horizontal runs of equal coverage. Overlaps of at most `1e-14` of a pixel are skipped. Also merges runs that two seam pieces of one cell share. |
| [`histogram.rs`](../crates/dggs-stream-core/src/histogram.rs) | `HistogramSpec`: classes (`values`, `N:min:max`, explicit edges), weight (`count`, `area`), normalisation; turns a categorical accumulator into histogram entries and picks the transfer mode area weights need. |
| [`run_profile.rs`](../crates/dggs-stream-core/src/run_profile.rs) | `RunProfile` / `ProfileReport`: opt-in per-phase wall and CPU time and counters, timed per chunk, window and batch. |

---

### [`dggs-stream-duckdb/src/ffi/`](../crates/dggs-stream-duckdb/src/ffi) — DuckDB C-API Foreign Function Interface

| File | Responsibility |
| :--- | :--- |
| [`duckdb_c.rs`](../crates/dggs-stream-duckdb/src/ffi/duckdb_c.rs) | Low-level `extern "C"` declarations and type definitions for the DuckDB C API (database, connection, table functions, scalar functions, bind/init/function info, vectors, data chunks, logical types). Includes inline/pointer string layout handling (`duckdb_string_t`). |
| [`duckdb_c_v156.rs`](../crates/dggs-stream-duckdb/src/ffi/duckdb_c_v156.rs) | DuckDB 2.0 build only (`duckdb-api-v1_5_6`): wrappers for the v1.5.6 entries of `duckdb_ext_api_v1` (config options, copy functions, client contexts, file system, expression folding, scalar bind/init, error data), resolved by table index like `duckdb_c.rs`. |
| [`duckdb_fs.rs`](../crates/dggs-stream-duckdb/src/ffi/duckdb_fs.rs) | DuckDB 2.0 build only: RAII wrappers over DuckDB's file system (`DuckDbFileSystem`, `DuckDbFileHandle`, `ErrorData`), the `DuckDbFileTransport` raster byte source (a pool of file handles so range reads run in parallel), and the `DuckDbFileWriter` used by `COPY ... (FORMAT pmtiles)`. |
| [`spatial_detect.rs`](../crates/dggs-stream-duckdb/src/ffi/spatial_detect.rs) | Dynamic runtime detection via `dlsym` (POSIX) / `GetProcAddress` (Windows) of the host DuckDB library version and whether DuckDB ≥ v1.5 (built-in `GEOMETRY` type) or the `spatial` extension is loaded. Creates the `GEOMETRY` logical type (always native on the DuckDB 2.0 build). |

---

### [`dggs-stream-core/src/raster/`](../crates/dggs-stream-core/src/raster) — GeoTIFF I/O, Cloud Streaming & Mosaic Ingestion

| File | Responsibility |
| :--- | :--- |
| [`mod.rs`](../crates/dggs-stream-core/src/raster/mod.rs) | `RasterChunk` windowing and grid generation — partitions raster extents into processable strip/tile work units. |
| [`geotiff.rs`](../crates/dggs-stream-core/src/raster/geotiff.rs) | Streaming GeoTIFF reader with on-demand chunk decoding and buffer recycling. Reads strip and tile layouts, manages memory-mapped files (`memmap2`), and decodes chunks (DEFLATE, LZW, uncompressed) into reusable memory buffers. Supports both local files and remote cloud storage via `HttpRangeReader`. |
| [`geotransform.rs`](../crates/dggs-stream-core/src/raster/geotransform.rs) | Six-parameter affine geotransform representation (`pixel_to_coord`, `coord_to_pixel`). Supports GDAL-style arrays, tiepoint/pixel-scale tags, and 4×4 model transformation matrices. |
| [`metadata.rs`](../crates/dggs-stream-core/src/raster/metadata.rs) | GeoTIFF metadata and GeoKey directory extraction — parses TIFF tags and GeoKeys to resolve affine geotransforms, NoData values, WKT strings, and EPSG CRS codes. |
| [`predictor.rs`](../crates/dggs-stream-core/src/raster/predictor.rs) | TIFF Predictor 2 (horizontal differencing) with ARM NEON SIMD acceleration for `u8`, Predictor 3 (floating-point differencing), and byte-order-aware sample unpacking for all integer and float types. |
| [`mosaic.rs`](../crates/dggs-stream-core/src/raster/mosaic.rs) | Multi-file directory, globbing, and VRT mosaic ingestion. Resolves directory globs and file lists, orders chunks from multiple files north-to-south for scanline horizon streaming, and provides centroid Voronoi cutline ownership tests for overlap resolution (`cutline`, `first`, `average`). |
| [`prefetch.rs`](../crates/dggs-stream-core/src/raster/prefetch.rs) | Asynchronous local prefetching. `prefetch/ordered_queue.rs` is the bounded ring buffer connecting multi-threaded background decompression workers to the aggregator in strict sequence order with backpressure; `prefetch/budget.rs` accounts decoded bytes; `prefetch/buffer_pool.rs` retains reusable buffers; `prefetch/cache.rs` bounds per-worker mosaic decoders; `prefetch/chunk_reader.rs` and `prefetch/mosaic_reader.rs` compose those primitives into background workers. |
| [`remote_prefetch.rs`](../crates/dggs-stream-core/src/raster/remote_prefetch.rs) | Parallel asynchronous chunk prefetching for remote COGs. Coalesces consecutive or nearby chunk byte ranges into single HTTP range requests to cut round-trips by 2×–5×. Streams compressed payloads ahead of scanline processing with automated retry and exponential backoff, within a byte budget covering requests in flight and unconsumed responses; chunks (`PrefetchedChunk`) are slices of a shared response buffer. |
| [`http_range.rs`](../crates/dggs-stream-core/src/raster/http_range.rs) | Cloud-native HTTP/HTTPS/S3 range request transport. Implements URL normalization, `ByteCache` block caching (bounded, least recently used), exponential backoff retries, byte validation, and a standard `Read + Seek` adapter (`HttpRangeReader`) enabling remote COG files to be treated identically to local files. The `RemoteTransport` trait and `RemoteSourceFactory` let an engine supply its own byte source (the DuckDB 2.0 build reads through DuckDB's file system this way). |

---

### [`dggs-stream-core/src/aggregator/`](../crates/dggs-stream-core/src/aggregator) — Statistical Accumulation & Scanline Horizon Engine

#### Core Accumulation & Pixel Processing

| File | Responsibility |
| :--- | :--- |
| [`accumulator.rs`](../crates/dggs-stream-core/src/aggregator/accumulator.rs) | High-performance pixel accumulator (`ContinuousAccumulator`) for continuous cell statistics — single-pass Welford online mean/variance ($M_2$), running min/max, weighted count, sum, and optional streaming DDSketch quantile estimation. |
| [`categorical.rs`](../crates/dggs-stream-core/src/aggregator/categorical.rs) | Categorical class frequency accumulator (`CategoricalAccumulator`) per H3 cell. Uses an inline 16-slot array for zero-heap allocation in >99.99% of cells, with an optional boxed hash map spillover for complex multi-class boundaries. Tracks mode/majority class, class fractions, and Shannon entropy. |
| [`quantiles.rs`](../crates/dggs-stream-core/src/aggregator/quantiles.rs) | Streaming non-parametric quantile sketch (`QuantileSketch`) via DDSketch-style logarithmic buckets ($\alpha = 0.01$) with interpolation inside a bucket; relative error is bounded at about 2.02%. Memory grows with the number of distinct logarithmic buckets observed. Fully commutative and associative across multi-core Rayon threads. Estimates arbitrary percentiles (p01–p99, IQR). |
| [`nodata.rs`](../crates/dggs-stream-core/src/aggregator/nodata.rs) | NoData and decoding utilities for typed raster buffers. Provides safe casting between f64 metadata NoData values and native pixel types (`NodataCast`), fast chunk-level NoData validation, and zero-cost static dispatch over `DecodingResult`. Enforces floating-point NaN/epsilon checks vs exact discrete integer comparison. |
| [`remap.rs`](../crates/dggs-stream-core/src/aggregator/remap.rs) | Categorical class remapper (`CategoryRemapper`) with L1-cache direct array lookup table. Supports exact value and inclusive range rules with pass-through, drop, and default actions for unmapped categories. |
| [`sampling.rs`](../crates/dggs-stream-core/src/aggregator/sampling.rs) | `[0, 1]^2` quadrature definitions (`SamplingPattern`) — `center`, `rgss` 4-point, `5point`, `gaussian`, `hex`, `8rooks`, `9point`, and `16point` — plus `CellPolygonSampler` for constant-Jacobian sub-cell polygon mapping in `interpolate`. |
| [`transfer/`](../crates/dggs-stream-core/src/transfer/mod.rs) | Non-default transfer modes (`TransferMode`): `interpolate` (cell-centre or sub-cell quadrature interpolation: `Interpolation` nearest, bilinear, bicubic, Lanczos), `overlay` (exact pixel–cell overlap weights, optional mass preservation), and `auto`, streamed in bands of rows. See [Transfer Modes](transfer-modes.md). |
| [`simd.rs`](../crates/dggs-stream-core/src/aggregator/simd.rs) | Trait `SimdSpanAccumulate` and vectorized multi-lane scanline span accumulation for high-throughput pixel aggregation across native data types (`f32`, `f64`, `u8`–`u64`, `i8`–`i64`). |
| [`h3_scanline.rs`](../crates/dggs-stream-core/src/aggregator/h3_scanline.rs) | Exact H3 indexing of a WGS84 point (`cell_at`), rejecting latitudes outside [-90, 90]. |
| [`output_policy.rs`](../crates/dggs-stream-core/src/aggregator/output_policy.rs) | `OutputPolicy`: the NoData policy (`omit` / `emit`), the value of an all-NoData cell's statistics, and `decimals` rounding, applied wherever statistics are written (`continuous`, `categorical`, `derived`). |
| [`horizon_streamer.rs`](../crates/dggs-stream-core/src/aggregator/horizon_streamer.rs) | Priority queue entry (`HexEvictionEntry`) for streaming scanline horizon eviction, ordered by southernmost latitude. Provides `compute_cell_south_lat` for cell boundary calculation and `chunk_intersects_bbox` for spatial pruning. |

#### [`multi_horizon/`](../crates/dggs-stream-core/src/aggregator/multi_horizon) — Multi-Resolution Streaming Engine

| File | Responsibility |
| :--- | :--- |
| [`controller/`](../crates/dggs-stream-core/src/aggregator/multi_horizon/controller/mod.rs) | Central multi-resolution scanline horizon streamer controller (`MultiHorizonStreamer`). Orchestrates chunk prefetch dispatch, Rayon parallel chunk-row execution, 32-way sharded aggregation maps, horizon latitude progression, eviction & compaction delegation, and lifecycle state transitions. |
| [`config.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/config.rs) | Query-level configuration (`MultiResolutionConfig`) — resolution arrays, sub-pixel sampling patterns, spectral index formulas (`SpectralFormula` for NDVI/NDWI/NBR/EVI computation), streaming quantile targets (`QuantileTarget`), value filters, and category remapping settings. |
| [`lifecycle.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/lifecycle.rs) | Stream lifecycle state machine (`StreamLifecycle`) with latched three-state transitions (`Running` → `Finished` / `Failed`). Ensures stream failures are never mistaken for normal EOF. Includes `OutputBuffer` for record queue buffering. |
| [`sharded_map.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/sharded_map.rs) | 32-way partitioned lock-free hash map (`ShardedEvictionMap`) using `SplitMix64` on H3 cell indices to distribute accumulator entries across shards. Eliminates thread contention during concurrent row aggregation and horizon eviction. |
| [`compaction.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/compaction.rs) | Hierarchical aperture-7 child-to-parent compaction (`HierarchicalCompactor`). Merges 7 fine child cells at resolution R into a single coarse parent cell at resolution R−1 during horizon eviction, with state management for incomplete parents. |
| [`continuous.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/continuous.rs) | Continuous chunk payload processing (`MultiContinuousRecord`). Drives pixel-by-pixel H3 cell statistics accumulation across multiple resolution levels with strict tile ownership resolution for overlapping mosaic chunks. |
| [`continuous_streamer.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/continuous_streamer.rs) | Continuous raster horizon streamer (`ContinuousKernel`, `MultiScanHorizonStreamer`). Implements single-pass streaming aggregation across multiple H3 resolutions for raw raster bands and spectral index formulas. |
| [`categorical.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/categorical.rs) | Categorical chunk payload processing (`MultiCategoricalRecord`). Processes discrete integer chunk data into class histograms per H3 cell, enforcing mosaic tile ownership rules and class remappings. |
| [`categorical_streamer.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/categorical_streamer.rs) | Categorical raster horizon streamer (`CategoricalKernel`, `MultiCategoricalHorizonStreamer`). Drives single-pass multi-resolution class aggregation, remapping, and majority fraction filtering. |
| [`area_continuous.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/area_continuous.rs) | Window kernel and Rust streaming entry point for ground-area-weighted continuous WGS84 scans. |
| [`spectral.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/spectral.rs) | On-the-fly spectral index formulas (`SpectralFormula`) and physical reflectance evaluation for NDVI, NDWI, NBR, and EVI with singularity/zero-division protections. |


##### [`walker.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/walker.rs), [`coordinates.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/coordinates.rs) — Hot-Path Scanline Traversal

> **Architectural Note — Intentional Coupling for Cache Locality**
>
> These three files form the performance-critical inner loop of the scanline engine and are **intentionally tightly coupled**. They interleave affine coordinate math, CRS reprojection, H3 index lookups, sub-pixel sampling, and accumulator state updates within the same call chain to maximize L1/L2 cache locality and minimize pointer indirection during the per-pixel hot path.
>
> Separating these concerns into independent modules would introduce additional function call overhead, break spatial locality of data access patterns, and risk measurable throughput regression on the ~100M+ pixel/sec inner loop. This coupling is a deliberate performance trade-off, not an oversight.

| File | Responsibility |
| :--- | :--- |
| [`walker.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/walker.rs) | Single pixel walker for every kernel. Defines the `ScanlineEngine<T, Acc>` trait and `WalkContext`; `walk_direct` handles single-band windows and `walk_interleaved` handles band selection and spectral indices. Each valid pixel projects its samples once, filters them by bbox (antimeridian-aware) and mosaic tile ownership, and indexes them exactly at every resolution. Per-resolution runs merge into chunk maps on cell change; single-band center sampling batches contiguous pixels through the SIMD span kernels, and pixels wholly inside one cell combine their sample weights when the engine allows it. North-up WGS84/Web Mercator rows are pruned conservatively before projection. `WalkContext` carries the grid (indexing goes through its `GridBackend`), the alpha sample, the `emit` flag and the bins of a binned histogram; engines that ask for it (`needs_pixel_coordinates`) receive each sample's absolute pixel position. |
| [`coordinates.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/coordinates.rs) | Reference pixel-to-WGS84 transforms (`CoordinateTransformer`), antimeridian-aware bbox tests (`is_point_in_bbox`), and conservative per-chunk northern latitude bounds for eviction (`eviction_north_bound`). |

---

### [`dggs-stream-duckdb/src/functions/`](../crates/dggs-stream-duckdb/src/functions) — DuckDB SQL Function Bindings & Execution

#### Table Functions

| File | Responsibility |
| :--- | :--- |
| [`table_function.rs`](../crates/dggs-stream-duckdb/src/functions/table_function.rs) | Registers and executes `h3_raster_continuous_aggregate` (aliases `h3_raster_continuous`, `raster_h3`). Manages parameter binding (`ContinuousRasterBindData`), parallel scan initialization (`ContinuousRasterGlobalData`), thread-local scratch state (`TableFunctionLocalData`), and row output into DuckDB vector chunks. |
| [`categorical_table_function.rs`](../crates/dggs-stream-duckdb/src/functions/categorical_table_function.rs) | Registers and executes `h3_raster_categorical_aggregate` (alias `raster_h3_categorical`). Supports Wide and Long output format schemas (`CategoricalOutputFormat`) with majority fraction filtering and unnested long-row pivoting. |
| [`pmtiles_table_function.rs`](../crates/dggs-stream-duckdb/src/functions/pmtiles_table_function.rs) | Registers `h3_raster_to_pmtiles`. Invokes the PMTiles tiling engine and emits a 1-row summary result containing output path, tile count, and archive size. |
| [`copy_function.rs`](../crates/dggs-stream-duckdb/src/functions/copy_function.rs) | DuckDB 2.0 build only: the `pmtiles` COPY format (`COPY ... TO ... (FORMAT pmtiles)`). Bind parses `MIN_ZOOM`/`MAX_ZOOM`/`MEMORY_BUDGET_MB`; global init opens the destination through DuckDB's file system; sink validates cells, applies the zoom filter and feeds `ExternalFeatureExport`; finalize streams the archive to the destination. |
| [`config.rs`](../crates/dggs-stream-duckdb/src/functions/config.rs) | `SET raster_h3_*` session options (registered on the DuckDB 2.0 build), their `DGGS_STREAM_*` environment fallbacks applied at bind time, the DuckDB file-system `RemoteSourceFactory` for `dggs_stream_use_duckdb_fs`, and the `temp_directory` lookup used by COPY. On the default build the bind-time hooks are no-ops. |
| [`parquet_table_function.rs`](../crates/dggs-stream-duckdb/src/functions/parquet_table_function.rs) | Registers `h3_raster_to_parquet`. Invokes the Parquet streaming writer and emits a 1-row summary result containing output path, row count, and file size. |

#### Scalar Functions

| File | Responsibility |
| :--- | :--- |
| [`scalar.rs`](../crates/dggs-stream-duckdb/src/functions/scalar.rs) | Registers DuckDB scalar functions: `h3_to_string`, `string_to_h3`, `h3_to_lat`, `h3_to_lng`, `h3_get_resolution`, `h3_is_valid`, `h3_to_wkb`, `h3_cell_to_parent`, `h3_to_geometry` / `h3_cell_to_geometry` and `h3_polygon_to_cells`. Uses generic zero-cost unary scalar execution kernels. On the DuckDB 2.0 build, `h3_polygon_to_cells` has a bind callback that folds constant resolution/containment arguments and rejects invalid ones at plan time. |

#### Re-exported Encoding Utilities (implemented in `crate::encoding`)

| File | Responsibility |
| :--- | :--- |
| [`fast_hex`](../crates/dggs-stream-core/src/encoding/fast_hex.rs) | Re-exports zero-allocation hexadecimal formatting (`fast_hex_u64`) and parsing (`parse_hex_u64`) from `crate::encoding::fast_hex`. |
| [`wkb`](../crates/dggs-stream-core/src/encoding/wkb.rs) | Re-exports stack-allocated OGC 2D Polygon WKB serialization (`cell_to_wkb`, `h3_index_to_wkb`) from `crate::encoding::wkb`. |

#### [`bind_utils/`](../crates/dggs-stream-duckdb/src/functions/bind_utils) — Shared Table Function Infrastructure

| File | Responsibility |
| :--- | :--- |
| [`bind_helper.rs`](../crates/dggs-stream-duckdb/src/functions/bind_utils/bind_helper.rs) | Safe, ergonomic wrapper (`BindHelper`) around DuckDB's `duckdb_bind_info` C structure for extracting positional/named arguments with RAII parameter value lifecycle management (`OwnedValue`) and defining returned column types. |
| [`chunk_writer.rs`](../crates/dggs-stream-duckdb/src/functions/bind_utils/chunk_writer.rs) | Column- and row-bounds-checked wrapper (`ChunkWriter`) around DuckDB's `duckdb_data_chunk` for auto-vectorized writing into output columnar vectors. Validates row indices against vector capacity and column indices against chunk column count; callers uphold physical vector type invariants. |
| [`lifecycle.rs`](../crates/dggs-stream-duckdb/src/functions/bind_utils/lifecycle.rs) | Table function initialization lifecycle helpers. Provides cardinality estimation (`estimate_raster_cardinality`) based on raster bounds and H3 cell areas, column projection detection, thread-local scratch buffer allocation, and double-panic-contained memory deallocation (`delete_boxed`). |
| [`parsing.rs`](../crates/dggs-stream-duckdb/src/functions/bind_utils/parsing.rs) | Parses user-supplied SQL parameters — H3 resolution lists (comma/whitespace separated, sorted, deduplicated, ≤ 15) and bounding box coordinate strings `[min_lon, min_lat, max_lon, max_lat]`. |
| [`record_queue.rs`](../crates/dggs-stream-duckdb/src/functions/bind_utils/record_queue.rs) | Multi-threaded concurrent batch queue (`ConcurrentRecordQueue`) bridging the background multi-resolution horizon aggregator to DuckDB execution threads via `pop_or_refill`. |
| [`registration.rs`](../crates/dggs-stream-duckdb/src/functions/bind_utils/registration.rs) | Parameter registration helpers (`add_positional_parameter`, `add_named_parameter`, `register_common_raster_named_parameters`) with automated DuckDB logical type lifecycle management. |

#### FFI Safety, Panic Containment & Leak-Free Cancellation

- **Complete FFI Panic Containment**: All C-ABI callbacks (`dggs_stream_init`, `dggs_stream_init_c_api`, bind, init, scan, scalar, and `delete_boxed`) are enclosed in `catch_unwind` guards. Escaping panics across `extern "C"` boundaries are strictly forbidden.
- **Secondary Panic Containment**: Any secondary panic that arises during error reporting, payload string formatting, or payload destructor disposal is caught within nested panic guards. Secondary panic payloads are forgotten via `std::mem::forget(secondary)` to avoid triggering an immediate process abort, falling back to static C string error indicators.
- **Scalar Error Setter ABI Compliance**: Scalar functions invoke `duckdb_scalar_function_set_error` rather than table function error setters, maintaining strict C ABI compatibility with DuckDB's internal `ScalarFunctionData` structures.
- **Leak-Free Cancellation & Synchronous Worker Reaping**: When queries terminate early (e.g. `LIMIT` reached or client-side cancellation), DuckDB invokes registered state destructors. Dropping `PrefetchedMosaicReader` / `PrefetchedChunkReader` immediately closes prefetch queues, signals remote prefetch cancellation, and synchronously joins all background decode and HTTP worker threads before releasing mosaic buffers and memory.
- **Parameter Value Ownership**: All `duckdb_value` allocations returned by DuckDB parameter inspection APIs are managed by the `OwnedValue` RAII guard, ensuring immediate release via `duckdb_destroy_value`.

---

### [`dggs-stream-core/src/parquet/`](../crates/dggs-stream-core/src/parquet) — Native Streaming GeoParquet Writer

| File | Responsibility |
| :--- | :--- |
| [`mod.rs`](../crates/dggs-stream-core/src/parquet/mod.rs) | Module declarations and public re-exports (`build_geoparquet_metadata`, `run_parquet_streaming_pipeline`, `ParquetStreamer`, `ParquetRowGroupBuffer`, `ParquetWriter`, etc.). |
| [`geoparquet_metadata.rs`](../crates/dggs-stream-core/src/parquet/geoparquet_metadata.rs) | Specification-compliant OGC GeoParquet 1.1 JSON metadata builder (`build_geoparquet_metadata`) embedded in Parquet `FileMetaData`, including official PROJJSON `OGC:CRS84` datum ensemble definitions, planar edge definitions, and per-column bounding boxes. |
| [`pipeline.rs`](../crates/dggs-stream-core/src/parquet/pipeline.rs) | Double-buffered channel streaming pipeline (`run_parquet_streaming_pipeline`, `run_parquet_streaming_pipeline_with_progress`), streaming source abstraction (`ParquetStreamer`), row group buffer abstraction (`ParquetRowGroupBuffer`), in-memory spatial sorting by H3 index, and low-level typed column writers. |
| [`writer.rs`](../crates/dggs-stream-core/src/parquet/writer.rs) | Schema-specific columnar row group buffers (`ContinuousRowGroupBuffer`, `CategoricalRowGroupBuffer`), export configuration (`ParquetExportConfig`), and high-level export facade (`ParquetWriter`). |

---

### [`dggs-stream-core/src/pmtiles/`](../crates/dggs-stream-core/src/pmtiles) — PMTiles v3 & MVT Vector Tile Generation

| File | Responsibility |
| :--- | :--- |
| [`mod.rs`](../crates/dggs-stream-core/src/pmtiles/mod.rs) | Module declarations and public re-exports. |
| [`writer.rs`](../crates/dggs-stream-core/src/pmtiles/writer.rs) | PMTiles v3 single-file archive writer (`PmtilesWriter`). Implements the open PMTiles v3 specification with Hilbert curve tile ID indexing (`zxy_to_tile_id`), delta/varint compressed directory encoding, 127-byte header serialization, and `libdeflater` Gzip tile compression. Tiles spill to a temporary file (`new_in` picks its directory); `finish` writes the archive atomically to a path and `finish_into` streams it to any `io::Write`. |
| [`external_export.rs`](../crates/dggs-stream-core/src/pmtiles/external_export.rs) | `ExternalFeatureExport`: bounded-memory PMTiles export of grid cells in any order. Buffers features up to a byte budget, spills runs sorted by cell latitude to temporary files, then k-way merges them into `TilePyramidAccumulator`, evicting finished tiles as the merge moves south. Backs `PmtilesTiler::export_features` and DuckDB's `COPY ... (FORMAT pmtiles)`. |
| [`mvt.rs`](../crates/dggs-stream-core/src/pmtiles/mvt.rs) | Mapbox Vector Tile (MVT v2) protobuf encoder. Encodes H3 hexagonal geometry rings and cell attribute key-value pairs directly into MVT protocol buffer byte streams with varint encoding, zigzag tags, command integer sequences, tile coordinate quantization (extent 4096), and property dictionary compression. |
| [`pyramid.rs`](../crates/dggs-stream-core/src/pmtiles/pyramid.rs) | Web Mercator tile pyramid coordinate math. Implements `lon_lat_to_tile_xy`, `tile_xy_to_bbox`, bidirectional H3 resolution ↔ zoom level mapping (`h3_res_to_zoom`, `zoom_to_h3_res`), and cell boundary Mercator projection for tile intersection ranges. |
| [`features.rs`](../crates/dggs-stream-core/src/pmtiles/features.rs) | PMTiles feature definitions, per-resolution summary statistics (`TilePyramidAccumulator`), layer metadata JSON construction (`build_pmtiles_metadata`), and export summary metrics (`PmtilesExportSummary`). |
| [`tiler.rs`](../crates/dggs-stream-core/src/pmtiles/tiler.rs) | Multi-resolution H3-to-PMTiles v3 tiling engine (`stream_raster_to_pmtiles`, `stream_categorical_raster_to_pmtiles`). Orchestrates streaming raster aggregation into multi-zoom PMTiles archives, connecting multi-resolution horizon streamers to Rayon parallel MVT feature encoding with tile eviction when scanline horizons pass tile southern boundaries. |
| [`parquet_tiler`](../crates/dggs-stream-core/src/transcode/parquet_tiler.rs) | Re-exports `process_parquet_to_pmtiles` and `RowGroupExtent` from `crate::transcode::parquet_tiler`. |

---

### [`dggs-stream-core/src/transcode/`](../crates/dggs-stream-core/src/transcode) — Cross-Format Dataset Transcoding

| File | Responsibility |
| :--- | :--- |
| [`mod.rs`](../crates/dggs-stream-core/src/transcode/mod.rs) | Module declarations and public re-exports (`process_parquet_to_pmtiles`, `RowGroupExtent`, `scan_row_group_h3_extent`). |
| [`parquet_tiler.rs`](../crates/dggs-stream-core/src/transcode/parquet_tiler.rs) | Parquet-to-PMTiles v3 transcoding engine (`process_parquet_to_pmtiles`). Reads pre-aggregated H3 records from Parquet files, pre-scans row group extents, and transcodes them into multi-zoom PMTiles archives using streaming latitude eviction to bound memory. |
