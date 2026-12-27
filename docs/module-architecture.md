# Source Module Architecture & File Responsibilities

[← Back to README](../README.md)

This document details the responsibility of every source file in the engine crate
[`crates/dggs-stream-core/src/`](../crates/dggs-stream-core/src) and the DuckDB adapter
[`crates/dggs-stream-duckdb/src/`](../crates/dggs-stream-duckdb/src), organized by module.
The other engine adapters are thin layers over the core, covered in the
[engine deep dives](engines/README.md). Before the workspace split these modules lived
under the root `src/`.

| Crate | What it holds | Covered in |
| :--- | :--- | :--- |
| [`dggs-stream-core`](../crates/dggs-stream-core) | Decoding, reprojection, grids, aggregation, points, lines and polygons, and every exporter | This document |
| [`dggs-stream-duckdb`](../crates/dggs-stream-duckdb) | The DuckDB loadable extension: C-API bindings and SQL functions | This document |
| [`dggs-stream-python`](../crates/dggs-stream-python) | Python / Polars bindings (`ffi/`, the Polars IO source in `scanner.rs`), also used on Spark executors | [Python & Polars](engines/python-polars.md), [Spark](engines/spark.md) |
| [`dggs-stream-pg`](../crates/dggs-stream-pg) | The PostgreSQL extension (`fmgr/`: ABI, magic block, scalars and set-returning functions) | [PostgreSQL](engines/postgresql.md) |
| [`dggs-stream-sedona`](../crates/dggs-stream-sedona) | DataFusion / SedonaDB table providers, table functions and UDFs (a separate workspace; `python/` builds the SedonaDB Python bindings) | [DataFusion & SedonaDB](engines/datafusion.md) |
| [`dggs-stream-cli`](../crates/dggs-stream-cli) | The `dggs-stream-cli` program: argument parsing, exports, points and shapes, polyfill and partition merging | [CLI](engines/cli.md) |
| [`dggs-stream-test-support`](../crates/dggs-stream-test-support) | Test fixtures shared by the crates' test suites; not shipped | — |

---

### [`dggs-stream-duckdb/src/lib.rs`](../crates/dggs-stream-duckdb/src/lib.rs) — Crate Root & Extension Entry Points
Re-exports `dggs_stream_core::*` and declares the `ffi` and `functions` modules. Implements the DuckDB loadable extension entry points (`dggs_stream_init`, `dggs_stream_init_c_api`, `dggs_stream_version`) and coordinates registration of all table and scalar functions. The root crate's [`src/lib.rs`](../src/lib.rs) re-exports this crate, `dggs-stream-core` and `dggs-stream-cli` and builds the `libdggs_stream` shared library; the Python and PostgreSQL re-exports are behind its opt-in `python` and `pg` features (`full` enables both), so the shared library exports only the DuckDB entry points. The DataFusion adapter is the separate `dggs-stream-sedona` workspace.

### [`dggs-stream-core/src/lib.rs`](../crates/dggs-stream-core/src/lib.rs) — Engine Crate Root
Declares the engine modules below and re-exports `h3o` (`CellIndex`, `LatLng`, `Resolution`).

### [`dggs-stream-core/src/error.rs`](../crates/dggs-stream-core/src/error.rs) — Domain Error Types
Defines `DggsStreamError` via `thiserror`, unifying all recoverable error types across the pipeline (I/O, TIFF decoding, metadata parsing, CRS detection, PROJ4, H3, invalid parameters, DuckDB C-FFI, and streaming failures). Exports the crate-wide `Result<T>` alias.

### [`dggs-stream-core/src/env.rs`](../crates/dggs-stream-core/src/env.rs) — Environment Variables
Reads settings under the `DGGS_STREAM_` prefix (`env::var`, and `var_with` for tests that supply their own lookup).

---

### One Interface for Every Binding — [`kind.rs`](../crates/dggs-stream-core/src/kind.rs), [`scan_options.rs`](../crates/dggs-stream-core/src/scan_options.rs)

DuckDB's `raster_to_cells` and Python's `raster_to_cells` / `scan_raster` / `RasterArrowStream` take the same option names. These two modules hold what both bindings must agree on, so neither binding decides it alone.

| File | Responsibility |
| :--- | :--- |
| [`kind.rs`](../crates/dggs-stream-core/src/kind.rs) | What the pixel values hold. `RasterKind` (`Continuous`, `Categorical`) and `KindSpec`, the `kind` option as given (`'continuous'`, the default; `'categorical'`; `'auto'`). `KindSpec::resolve` opens the first raster for `auto`, and `infer_kind` decides from its header: float samples or a GDAL scale/offset mean continuous, a color palette means categorical, and any other integer raster is an error asking for one of the two. `CONTINUOUS_ONLY_OPTIONS` and `CATEGORICAL_ONLY_OPTIONS` list the options only one kind reads; `check_options_for` refuses an option the chosen kind would ignore, with the same message in every binding. |
| [`scan_options.rs`](../crates/dggs-stream-core/src/scan_options.rs) | The option catalog: `SHARED_SCAN_OPTIONS` (accepted by both bindings under exactly these names), and `DUCKDB_ONLY_SCAN_OPTIONS` / `PYTHON_ONLY_SCAN_OPTIONS`, each with the reason it has no counterpart. Both bindings' parity tests read it, so an option added to one binding fails until it is added to the other or listed here. No scan reads this module at run time. |

---

### [`dggs-stream-core/src/crs/`](../crates/dggs-stream-core/src/crs) — Coordinate Reference System Detection & Reprojection

| File | Responsibility |
| :--- | :--- |
| [`mod.rs`](../crates/dggs-stream-core/src/crs/mod.rs) | CRS detection and parsing from the built-in EPSG codes (geographic, Web Mercator, Albers, UTM, polar, and European national grids with Helmert datum shifts; see [CRS & Projection](crs-and-projection.md)) or PROJ definition strings. Automatic UTM zone string synthesis. |
| [`transformer/`](../crates/dggs-stream-core/src/crs/transformer/mod.rs) | Three-tier coordinate reprojection pipeline: **Tier 1** `Wgs84Identity` (zero-cost passthrough for EPSG:4326/4269), **Tier 2** `WebMercatorFast` and `AlbersConicFast` (closed-form analytical transforms; the inverse Albers uses Snyder's authalic series in [`albers.rs`](../crates/dggs-stream-core/src/crs/transformer/albers.rs)), **Tier 3** `Proj4` (general-purpose fallback via pure-Rust `proj4rs`). [`bounds.rs`](../crates/dggs-stream-core/src/crs/transformer/bounds.rs) gives the WGS84 bounds of a pixel rectangle and whether they are certified; [`tm.rs`](../crates/dggs-stream-core/src/crs/transformer/tm.rs) certifies them for ellipsoidal transverse Mercator; [`proj_tokens.rs`](../crates/dggs-stream-core/src/crs/transformer/proj_tokens.rs) tokenizes PROJ strings and holds the parameter checks the fast paths share. |
| [`ntv2.rs`](../crates/dggs-stream-core/src/crs/ntv2.rs) | Bounded reader for NTv2 horizontal shift files, with nested and multiple subgrids; CRS overrides apply it through `+nadgrids=<file>` ([Grid shifts](crs-and-projection.md#grid-shifts)). |

---

### [`dggs-stream-core/src/encoding/`](../crates/dggs-stream-core/src/encoding) — Zero-Allocation Hex & WKB Geometry Serialization

| File | Responsibility |
| :--- | :--- |
| [`mod.rs`](../crates/dggs-stream-core/src/encoding/mod.rs) | Module declarations and public re-exports (`fast_hex_u64`, `parse_hex_u64`, `cell_to_wkb`, `h3_index_to_wkb`). |
| [`fast_hex.rs`](../crates/dggs-stream-core/src/encoding/fast_hex.rs) | Zero-allocation hexadecimal formatting (`fast_hex_u64`) and parsing (`parse_hex_u64`) between 64-bit integer H3 cell IDs and lowercase hexadecimal ASCII strings using a 16-byte stack lookup table. |
| [`wkb.rs`](../crates/dggs-stream-core/src/encoding/wkb.rs) | Stack-allocated OGC 2D WKB serialization (`cell_to_wkb`, `h3_index_to_wkb`) into a fixed stack buffer (`WkbBuf`, `WKB_BUF_LEN` bytes) with no heap allocation. Ordinary cells are a `Polygon`; cells crossing the antimeridian are a `MultiPolygon` cut at ±180°, and the two pole cells are counter-clockwise polar caps, so planar GIS tools read every cell as valid. |
| [`wkb_reader.rs`](../crates/dggs-stream-core/src/encoding/wkb_reader.rs) | WKB reader for polygon fill and for line and polygon aggregation: `wkb_to_multipolygon`, `wkb_to_multilinestring`, `wkb_to_geometry` (either, as `WkbGeometry`) and `wkb_bbox`. Reads OGC/ISO 2D, Z, M and ZM type codes and PostGIS EWKB flags, in either byte order. Z and M are skipped. |

---

### [`dggs-stream-core/src/columnar/`](../crates/dggs-stream-core/src/columnar) — Columnar Batches & Arrow Interchange

| File | Responsibility |
| :--- | :--- |
| [`mod.rs`](../crates/dggs-stream-core/src/columnar/mod.rs) | Arrow-shaped columnar model (`ArrowDataType`, `ColumnField`, `ColumnSchema`, `ColumnArray`, `RecordBatch`) with canonical continuous / categorical wide / categorical long schemas, projection, and streaming `ContinuousBatchReader` / `CategoricalBatchReader` iterators with row limits. |
| [`arrow_c/`](../crates/dggs-stream-core/src/columnar/arrow_c) | Apache Arrow C Data (`ArrowSchema`, `ArrowArray`) and C Stream (`ArrowArrayStream`) interface: schema ownership in `schema.rs`, array buffers/import validation in `array.rs`, stream lifecycle in `stream.rs`, export from `RecordBatch` iterators with `release` callbacks, and import back via `collect_batches`. |
| [`ipc.rs`](../crates/dggs-stream-core/src/columnar/ipc.rs) | `DGGSIPC1` binary columnar stream writer/reader and NDJSON (`JSONEachRow`) writer used by the CLI. |
| [`json.rs`](../crates/dggs-stream-core/src/columnar/json.rs) | The scalar-to-JSON conversions shared by NDJSON rows and Python's column-oriented JSON export (invalid rows and non-finite floats as null, binary as lowercase hex, histograms as structured values). |
| [`multiband.rs`](../crates/dggs-stream-core/src/columnar/multiband.rs) | Wide continuous batches for `bands` scans: shared cell columns, then statistics prefixed by band. |
| [`ground_area.rs`](../crates/dggs-stream-core/src/columnar/ground_area.rs) | `GroundAreaBatchReader` (`open`, `open_categorical` and their mosaic forms) and the `ground_area_schema` / `categorical_ground_area_schema` used by SQL and CLI streams; class areas are written as JSON (`class_areas_json`). |
| [`partitioned.rs`](../crates/dggs-stream-core/src/columnar/partitioned.rs) | Output and merge for partitioned scans: `PartitionedBatchReader` appends the nullable `partial_state` column (null for final cells, set for this partition's share of a boundary cell), and `merge_partial_batches_for(PartialScanKind, ...)` merges every partition's partial rows into the single scan's rows. |

### [`dggs-stream-core/src/scalar_ops.rs`](../crates/dggs-stream-core/src/scalar_ops.rs) — Engine-Neutral Cell Helpers
H3 scalar helpers (`h3_to_string`, `string_to_h3`, `h3_to_lat/lng`, `h3_get_resolution`, `h3_is_valid_*`, `h3_to_wkb_*`, `h3_cell_to_parent_*`), their grid-generic forms (`grid_lonlat_to_cell`, `grid_to_lat`, `grid_to_lng`, `grid_get_resolution`, `grid_is_valid_str`, `grid_to_wkb_u64`, `grid_cell_to_parent_u64`, `grid_polygon_to_cells_wkb_into`), resolution/bbox parsers and `estimate_raster_cardinality`, shared by the DuckDB, DataFusion, Python, PostgreSQL and CLI adapters.

---

### Grids — [`grid.rs`](../crates/dggs-stream-core/src/grid.rs), [`resolution.rs`](../crates/dggs-stream-core/src/resolution.rs), [`polygon_fill.rs`](../crates/dggs-stream-core/src/polygon_fill.rs)

Every stage of the pipeline works on any of the four grids. See [Grids](grids.md) for what they are and how each engine picks one.

| File | Responsibility |
| :--- | :--- |
| [`grid.rs`](../crates/dggs-stream-core/src/grid.rs) | `GridKind` (`H3`, `A5`, `S2`, `Healpix`) and its per-cell operations: `cell_at`, `center_lat_lng`, `boundary_lng_lat` (pole vertices spread along the pole), `parent`, `children_into`, `interior_pole`, `wgs84_bbox`, `base_cells_into`. `GridSpec` (`GridKind::spec()`) is one table of each grid's fixed properties: names and column names, resolution range, base cells, aperture, equal-area and sign-bit flags, edge model, pole model, row-space eviction support, PMTiles zoom model, cell-radius bound, polygon-fill engine and Parquet index annotation. Pipeline stages read the spec instead of matching on the grid. The per-sample indexing kernels are the `GridBackend` types (H3 through `h3o`'s `LatLngIndexer`, A5 with a guard near the poles, S2, and HEALPix indexed once at the deepest depth and shifted to coarser ones). |
| [`resolution.rs`](../crates/dggs-stream-core/src/resolution.rs) | `ResolutionSpec`: explicit resolutions, or `auto` / `auto±N` / `auto-finer` / `auto-coarser`. `area_matched_resolution` picks the resolution whose mean cell area best matches the raster's ground pixel area, measured at the raster's center through its geotransform and CRS. |
| [`grid/backends.rs`](../crates/dggs-stream-core/src/grid/backends.rs) | The static per-grid indexing backends (`GridBackend`) the scanline walker calls for every sample. |
| [`polygon_fill.rs`](../crates/dggs-stream-core/src/polygon_fill.rs) | Polygon fill for S2 and HEALPix: descends the 4-ary hierarchy from the base cells, testing traced cell rings against the polygon in lon/lat for every containment mode, with a cell-count estimate that refuses oversized requests up front. H3 uses `h3o`'s tiler and A5 the `a5` crate. |
| [`antimeridian.rs`](../crates/dggs-stream-core/src/antimeridian.rs) | Rejoins polygon parts cut at the antimeridian before a full-containment fill, so a polygon split at ±180° is filled as the one shape it is. |

### Scan options — [`transfer/`](../crates/dggs-stream-core/src/transfer), [`histogram.rs`](../crates/dggs-stream-core/src/histogram.rs), [`run_profile.rs`](../crates/dggs-stream-core/src/run_profile.rs)

Grid-independent options a scan can add to the default pixel-center kernel. See [Scan Options](scan-options.md).

| File | Responsibility |
| :--- | :--- |
| [`transfer/mod.rs`](../crates/dggs-stream-core/src/transfer/mod.rs) | `TransferMode` (`AssignCenters`, `Interpolate(Interpolation)`, `Overlay { weighted, mass_preserve }`) and its validation against other options. |
| [`transfer/stream.rs`](../crates/dggs-stream-core/src/transfer/stream.rs) | `TransferStream`: plans each tile into blocks of rows and cells, and runs `interpolate` and `overlay` over them. It holds the cells still open across a block edge, finishes them once no later pixel can reach them, honors bbox, mosaic ownership, alpha and `emit`, and normalizes weights under `mass_preserve`. The continuous and categorical streamers hand off to it when `config.transfer` is not the default; the horizon kernel is then idle. Its submodules split the work: `planning.rs` (blocks), `source.rs` (`TransferBlocks`, the planned blocks and their windows as a `ChunkSource`, with the per-tile prefetcher and chunk cache), `workers.rs` (the interpolation and overlay cell workers), `accumulators.rs`, `geometry.rs`, and `ground_area.rs` (physical-area overlay for a north-up WGS84 raster). |
| [`transfer/stream/cell_clip.rs`](../crates/dggs-stream-core/src/transfer/stream/cell_clip.rs) | Clips one cell's polygons against a row window; shared by weighted overlay and ground-area overlay, which differ only in what a clipped span reports (planar overlap, or that plus its ellipsoidal area) and what they accumulate. |
| [`transfer/stream/compaction.rs`](../crates/dggs-stream-core/src/transfer/stream/compaction.rs) | Child-to-parent compaction of finished `interpolate` and `overlay` cells, with the same one-level rule as the center-assignment compactor. A group missing a child is decomposed into its children once no sibling can still arrive (or past the byte limit), so no parent duplicates a child. |
| [`transfer/partial.rs`](../crates/dggs-stream-core/src/transfer/partial.rs) | Mergeable state for continuous weighted overlay, whose count is valid area. |
| [`transfer/stream/edges.rs`](../crates/dggs-stream-core/src/transfer/stream/edges.rs) | Samples each side of a cell in its native geometry (great circle, HEALPix projection, A5 face) and subdivides it until the projected curve is within 1/64 pixel of its chord. Returns the corners unchanged, without allocating, when no side needs it. Sides that meet a pole stay straight. |
| [`transfer/window.rs`](../crates/dggs-stream-core/src/transfer/window.rs) | `RowWindow`: a band of rows of one band as `f64` (NoData and zero-alpha pixels as NaN), decoded through a chunk cache shared by consecutive windows. |
| [`transfer/interp.rs`](../crates/dggs-stream-core/src/transfer/interp.rs) | Nearest, bilinear, bicubic and Lanczos interpolation at a pixel position, with NoData-aware fallbacks. |
| [`transfer/clip.rs`](../crates/dggs-stream-core/src/transfer/clip.rs) | Overlap of a cell polygon (in pixel space) with each pixel it touches: an Edge-DDA walk of the polygon edges and a Green's-theorem prefix sum per row, reported as horizontal runs of equal coverage. Overlaps of at most `1e-14` of a pixel are skipped. Also merges runs that two seam pieces of one cell share. |
| [`histogram.rs`](../crates/dggs-stream-core/src/histogram.rs) | `HistogramSpec`: classes (`values`, `N:min:max`, explicit edges), weight (`count`, `area`), normalization; turns a categorical accumulator into histogram entries and picks the transfer mode area weights need. |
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
| [`geotiff.rs`](../crates/dggs-stream-core/src/raster/geotiff.rs) | Streaming GeoTIFF reader with on-demand chunk decoding and buffer recycling. Reads strip and tile layouts, manages memory-mapped files (`memmap2`), and decodes chunks (DEFLATE, LZW, uncompressed) into reusable memory buffers. Supports both local files and remote cloud storage via `HttpRangeReader`. Its submodules handle what sits beside the primary image: `overview.rs` selects a reduced image in a COG's IFD chain, `mask.rs` reads transparency masks (separate images with their own chunk grid), `planar.rs` maps spatial tiles to band-major chunk indices, and `jpeg.rs` defines RGB samples of JPEG/YCbCr imagery. |
| [`ground_area.rs`](../crates/dggs-stream-core/src/raster/ground_area.rs) | Ellipsoidal ground areas of pixels in any CRS (closed form for north-up WGS84, integrated outlines otherwise) and of clipped polygons, used by ground-area scans. |
| [`geotransform.rs`](../crates/dggs-stream-core/src/raster/geotransform.rs) | Six-parameter affine geotransform representation (`pixel_to_coord`, `coord_to_pixel`). Supports GDAL-style arrays, tiepoint/pixel-scale tags, and 4×4 model transformation matrices. |
| [`metadata.rs`](../crates/dggs-stream-core/src/raster/metadata.rs) | GeoTIFF metadata and GeoKey directory extraction — parses TIFF tags and GeoKeys to resolve affine geotransforms, NoData values, WKT strings, and EPSG CRS codes. |
| [`predictor.rs`](../crates/dggs-stream-core/src/raster/predictor.rs) | TIFF Predictor 2 (horizontal differencing) with ARM NEON SIMD acceleration for `u8`, Predictor 3 (floating-point differencing), and byte-order-aware sample unpacking for all integer and float types. |
| [`mosaic.rs`](../crates/dggs-stream-core/src/raster/mosaic.rs) | Multi-file directory, globbing, and VRT mosaic ingestion. Resolves directory globs and file lists, orders chunks from multiple files north-to-south for scanline horizon streaming, and provides centroid Voronoi cutline ownership tests for overlap resolution (`cutline`, `first`, `average`). |
| [`vrt.rs`](../crates/dggs-stream-core/src/raster/vrt.rs) | Reads the source files, bands and windows of a GDAL VRT mosaic. |
| [`prefetch.rs`](../crates/dggs-stream-core/src/raster/prefetch.rs) | Asynchronous local prefetching. `prefetch/ordered_queue.rs` is the bounded ring buffer connecting multi-threaded background decompression workers to the aggregator in strict sequence order with backpressure; `prefetch/budget.rs` accounts decoded bytes; `prefetch/buffer_pool.rs` retains reusable buffers; `prefetch/cache.rs` bounds per-worker mosaic decoders; `prefetch/chunk_reader.rs` and `prefetch/mosaic_reader.rs` compose those primitives into background workers; `prefetch/worker.rs` holds the panic containment the decode workers share. |
| [`remote_prefetch.rs`](../crates/dggs-stream-core/src/raster/remote_prefetch.rs) | Parallel asynchronous chunk prefetching for remote COGs. `remote_prefetch/types.rs` coalesces nearby chunk ranges into single HTTP requests; `remote_prefetch/state.rs` owns byte-budgeted shared response buffers; `remote_prefetch/queue.rs` schedules workers and consumer-priority retrieval over the retrying HTTP transport. Chunks (`PrefetchedChunk`) are slices of a shared response buffer. |

---

### [`dggs-stream-core/src/io/`](../crates/dggs-stream-core/src/io) — Byte-Range Input

Format-independent byte access shared by every reader: raster tiles today, and the NTv2 grid files of datum shifts. It sits outside `raster/` so that future readers (Zarr, COPC, GeoParquet) reuse it without depending on the raster engine; `raster::http_range` re-exports it for existing callers.

| File | Responsibility |
| :--- | :--- |
| [`http_range.rs`](../crates/dggs-stream-core/src/io/http_range.rs) | Cloud-native HTTP/HTTPS/S3 range request transport. Implements URL normalization, `ByteCache` block caching (bounded, least recently used), exponential backoff retries, byte validation, and a standard `Read + Seek` adapter (`HttpRangeReader`) enabling remote COG files to be treated identically to local files. The `RemoteTransport` trait and `RemoteSourceFactory` let an engine supply its own byte source (the DuckDB 2.0 build reads through DuckDB's file system this way). Split into `transport.rs` (HTTP, redirects, retries, ETag consistency), `auth.rs` (which hosts receive which credentials), `cache.rs`, `source.rs` and `reader.rs`. |

---

### Chunk Sources — [`source.rs`](../crates/dggs-stream-core/src/source.rs)

Every scan reads its input as an ordered list of chunks, each with a certified bound on everything still unread, so cells finish (and leave memory) before the input ends. See [Future Directions](future-directions.md) for the design and what is still to come.

| File | Responsibility |
| :--- | :--- |
| [`source.rs`](../crates/dggs-stream-core/src/source.rs) | The `ChunkSource` trait (`next_chunk`, `unread_bound`) and `EvictionKey`, the space bounds are measured in: `None`, `Latitude`, `RasterRows` (Albers reference rows), `ColumnBands` or `EventTime` (the negated watermark). Its point and shape sources: `PointBatches` (`PointOrder::NorthToSouth` checks the order as it reads, or unordered), `BoundedBatches` (GeoParquet lines and polygons in descending order of their row groups' north bounds) and `EventTimeBatches` with `EventTimeWindows` (`WindowKind`: tumbling, sliding or session) for live feeds. Re-exports the raster sources `RasterChunks` and `TransferBlocks`. |
| [`aggregator/multi_horizon/raster_source.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/raster_source.rs) | `RasterChunks`: a mosaic's decoded chunks as a `ChunkSource`, in `chunk_refs` order, batched so the horizon maps can absorb each batch, with the bound of every chunk still unread in the stream's `EvictionSpace`. The center-assignment controller reads its chunks and its horizon from it alone. |
| [`transfer/stream/source.rs`](../crates/dggs-stream-core/src/transfer/stream/source.rs) | `TransferBlocks`, the same for `interpolate` and `overlay` (see [Scan options](#scan-options--transfer-histogramrs-run_profilers)). |

---

### Points, Lines and Polygons — [`points.rs`](../crates/dggs-stream-core/src/points.rs), [`points/`](../crates/dggs-stream-core/src/points), [`cells.rs`](../crates/dggs-stream-core/src/cells.rs), [`geometries.rs`](../crates/dggs-stream-core/src/geometries.rs), [`stays.rs`](../crates/dggs-stream-core/src/stays.rs)

Points, the pings of live feeds, and lines and polygons, aggregated onto cells. They are read from a [chunk source](#chunk-sources--sourcers) (`PointBatches`, `EventTimeBatches` with a watermark, or `BoundedBatches`), indexed into weighted shares of cells, and added to a cell store.

| File | Responsibility |
| :--- | :--- |
| [`cells.rs`](../crates/dggs-stream-core/src/cells.rs) | `CellStore` (crate-private): the open cells of a scan in slots keyed by (time bin, resolution), each a `ShardedResolutionMap` with its own `SpillRuns`, under one memory budget. Above half the budget the largest slots spill to sorted runs. Windowed scans drain to a quarter of the budget and release spilled maps. Idle window runs retain paths in a private temporary directory and reopen only for merging or reading. Bin metadata and run paths still grow with the number of open windows. Cells leave by key (a south-latitude bound passing them, for sources sorted north to south) or by bin (every slot of the bins up to a limit, read out in cell-id order and merged from disk if spilled). A scan without time uses bin 0; meant for any source whose samples become weighted shares of cells. |
| [`points.rs`](../crates/dggs-stream-core/src/points.rs) | `PointsConfig`, `PointAggregator`: validation, indexing (with accuracy spreads) in parallel windows of shares, then updates in input order to the cell store; output batches (`partial_state` too). |
| [`points/windowed.rs`](../crates/dggs-stream-core/src/points/windowed.rs) | `WindowedPointAggregator`: tumbling and sliding event-time windows. One cell store holds every open window, binned by window start, so the open windows share the budget; windows whose end the watermark passes are read out in time order with `window_start` and `window_end`. |
| [`points/session.rs`](../crates/dggs-stream-core/src/points/session.rs) | Session windows per cell, in memory. |
| [`points/footprint.rs`](../crates/dggs-stream-core/src/points/footprint.rs) | The `exact` accuracy model: the share of an accuracy circle's area in each cell, intersected in a plane centered on the point. |
| [`points/compact.rs`](../crates/dggs-stream-core/src/points/compact.rs) | Compaction of completed point cells into their parents, by the raster scans' `CompactionRule`. |
| [`fixes.rs`](../crates/dggs-stream-core/src/fixes.rs), [`tracks.rs`](../crates/dggs-stream-core/src/tracks.rs) | Position fixes sorted by track and time, and `track_visits`: the cells a track passes through between them. |
| [`enrich.rs`](../crates/dggs-stream-core/src/enrich.rs) | How a spread point combines its cells' statistics (`MeanMix`, `ModeMix`, `HistogramMix`), and `CellLookup`. |
| [`points/geometry.rs`](../crates/dggs-stream-core/src/points/geometry.rs) | `GeometryAggregator`: polygons and lines (WKB or `geo_types`) as shares of the point aggregator, each feature's row a "point" whose weight is split over its cells by area or length fraction, area or length (`GeometryWeight`); same store, budget, spilling and output. Reads unordered input, or a `BoundedBatches` source sorted north to south, which completes cells as it goes. |
| [`geometries.rs`](../crates/dggs-stream-core/src/geometries.rs) | `polygon_shares` (and `polygon_shares_wkb`): a polygon's cells with their area and area fraction, measured in the equal-area plane (`x` = longitude, `y` = sine of latitude). Cells along the rings come from sampling them (and beside them) and are clipped by Sutherland–Hodgman against convex pieces of the cell; the rest come from the grid's `contains_centroid` fill and take their whole area. `line_shares` (and `line_shares_wkb`, `line_shares_into`): a `LineString` or `MultiLineString` clipped to the cells of any grid, with each cell's great-circle length in meters and its fraction of the line, the fractions summing to 1. WKB input is decoded by [`wkb_reader.rs`](../crates/dggs-stream-core/src/encoding/wkb_reader.rs). |
| [`stays.rs`](../crates/dggs-stream-core/src/stays.rs) | `find_stays`: stay-point detection (Li et al., 2008). A stay is a run of consecutive fixes of one track within a radius of the run's first fix that spans at least a minimum duration (`StayParams`, optionally with a maximum gap); distances are great-circle, compared as chords so small radii keep full precision. Returns `Stays`; Python's `stay_points` uses it, with `pending` runs for live batches. |

---

### [`dggs-stream-core/src/anonymize.rs`](../crates/dggs-stream-core/src/anonymize.rs) — k-Anonymous Rollups

`rollup_k_anonymous_stream`: adaptive-resolution k-anonymity over cells. Rather than dropping every cell with fewer than `k` distinct entities, or coarsening the whole map, it tracks distinct entities per cell with a capped set (`CappedEntitySet`) and rolls sparse cells up to their immediate parents (`GridKind::immediate_parent`) down to `min_resolution`, merging the exact partial states of the continuous and categorical accumulators. `RollupConfig` sets `k`, the resolutions and the `RollupMode`: `Collapse` (the default; no output cell is another's ancestor) or a mode that keeps dense children at fine resolution. `RollupStats` counts input, output, rolled-up and suppressed cells and suppressed or skipped points; `entity_partial_state_schema` is the schema of the two-stage partials that carry entity sets alongside the statistics. Python's `rollup_k_anonymous` binds it.

---

### [`dggs-stream-core/src/aggregator/`](../crates/dggs-stream-core/src/aggregator) — Statistical Accumulation & Scanline Horizon Engine

#### Core Accumulation & Pixel Processing

| File | Responsibility |
| :--- | :--- |
| [`accumulator.rs`](../crates/dggs-stream-core/src/aggregator/accumulator.rs) | High-performance pixel accumulator (`ContinuousAccumulator`) for continuous cell statistics — single-pass Welford online mean/variance ($M_2$), running min/max, weighted count, sum, and optional streaming DDSketch quantile estimation. |
| [`area_accumulator.rs`](../crates/dggs-stream-core/src/aggregator/area_accumulator.rs), [`area_categorical.rs`](../crates/dggs-stream-core/src/aggregator/area_categorical.rs) | Accumulators for opt-in ground-area scans: `AreaAccumulator` (area-weighted continuous statistics) and `CategoricalAreaAccumulator` (pixel count and m² per class). |
| [`cell_hash.rs`](../crates/dggs-stream-core/src/aggregator/cell_hash.rs) | `mix_cell_id` (a SplitMix64 finalizer) and `CellIdBuildHasher` for maps keyed by 64-bit cell ids, whose low bits are nearly constant at coarse H3 resolutions. |
| [`categorical.rs`](../crates/dggs-stream-core/src/aggregator/categorical.rs) | Categorical class frequency accumulator (`CategoricalAccumulator`) per H3 cell. Uses an inline 16-slot array for zero-heap allocation in >99.99% of cells, with an optional boxed hash map spillover for complex multi-class boundaries. Tracks mode/majority class, class fractions, and Shannon entropy. |
| [`quantiles.rs`](../crates/dggs-stream-core/src/aggregator/quantiles.rs) | Streaming non-parametric quantile sketch (`QuantileSketch`) via DDSketch-style logarithmic buckets ($\alpha = 0.01$) with interpolation inside a bucket; relative error is bounded at about 2.02%. Memory grows with the number of distinct logarithmic buckets observed. Fully commutative and associative across multi-core Rayon threads. Estimates arbitrary percentiles (p01–p99, IQR). |
| [`nodata.rs`](../crates/dggs-stream-core/src/aggregator/nodata.rs) | NoData and decoding utilities for typed raster buffers. Provides safe casting between f64 metadata NoData values and native pixel types (`NodataCast`), fast chunk-level NoData validation, and zero-cost static dispatch over `DecodingResult`. Compares samples with the marker exactly in the raster's own type; non-finite floats are always invalid. |
| [`remap.rs`](../crates/dggs-stream-core/src/aggregator/remap.rs) | Categorical class remapper (`CategoryRemapper`) with L1-cache direct array lookup table. Supports exact value and inclusive range rules with pass-through, drop, and default actions for unmapped categories. |
| [`sampling.rs`](../crates/dggs-stream-core/src/aggregator/sampling.rs) | `[0, 1]^2` quadrature definitions (`SamplingPattern`) — `center`, `rgss` 4-point, `5point`, `gaussian`, `hex`, `8rooks`, `9point`, and `16point` — plus `CellPolygonSampler` for constant-Jacobian sub-cell polygon mapping in `interpolate`. |
| [`transfer/`](../crates/dggs-stream-core/src/transfer/mod.rs) | Non-default transfer modes (`TransferMode`): `interpolate` (cell-center or sub-cell quadrature interpolation: `Interpolation` nearest, bilinear, bicubic, Lanczos), `overlay` (exact pixel–cell overlap weights, optional mass preservation), and `auto`, streamed in bands of rows. See [Transfer Modes](transfer-modes.md). |
| [`simd.rs`](../crates/dggs-stream-core/src/aggregator/simd.rs) | Trait `SimdSpanAccumulate` and vectorized multi-lane scanline span accumulation for high-throughput pixel aggregation across native data types (`f32`, `f64`, `u8`–`u64`, `i8`–`i64`). |
| [`h3_scanline.rs`](../crates/dggs-stream-core/src/aggregator/h3_scanline.rs) | Exact H3 indexing of a WGS84 point (`cell_at`), rejecting latitudes outside [-90, 90]. |
| [`output_policy.rs`](../crates/dggs-stream-core/src/aggregator/output_policy.rs) | `OutputPolicy`: the NoData policy (`omit` / `emit`), the value of an all-NoData cell's statistics, and `decimals` rounding, applied wherever statistics are written (`continuous`, `categorical`, `derived`). |
| [`horizon_streamer.rs`](../crates/dggs-stream-core/src/aggregator/horizon_streamer.rs) | Priority queue entry (`CellEvictionEntry`) for streaming scanline horizon eviction, ordered by southernmost latitude. Provides `compute_h3_cell_south_lat` for cell boundary calculation and `chunk_intersects_bbox` for spatial pruning. |

#### [`multi_horizon/`](../crates/dggs-stream-core/src/aggregator/multi_horizon) — Multi-Resolution Streaming Engine

| File | Responsibility |
| :--- | :--- |
| [`controller/`](../crates/dggs-stream-core/src/aggregator/multi_horizon/controller/mod.rs) | Central multi-resolution scanline horizon streamer controller (`MultiHorizonStreamer`). Orchestrates chunk prefetch dispatch, parallel kernel windows, 32-way sharded aggregation maps, horizon progression, eviction & compaction delegation, and lifecycle state transitions. `construct.rs` builds it over a mosaic; `batch.rs` processes one prefetched batch (windows, horizon merge, eviction, spill); `pipeline.rs` runs worker windows and merges their map sets strictly in window order; `advance.rs` sizes batches, finalizes at EOF and latches failures. |
| [`eviction_space.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/eviction_space.rs) | The ordered key space that decides when a held cell is complete: every chunk gets a bound and every cell a key, and a cell leaves once its key passes the largest bound of any unread chunk. `EvictionSpace::Latitude` for rasters whose rows follow parallels; `EvictionSpace::Rows` (rows of a reference grid) for single-projection Albers rasters, whose rows curve across parallels. |
| [`raster_source.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/raster_source.rs) | `RasterChunks`, the raster reader as a `ChunkSource` ([Chunk Sources](#chunk-sources--sourcers)). |
| [`spill.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/spill.rs) | Lossless accumulator runs written when a map exceeds its budget, merged two at a time with binary-carry levels so each spill does not rewrite the whole history. |
| [`partition.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/partition.rs), [`partial.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/partial.rs) | Partitioned scans. `plan_partitions` cuts a mosaic into `ScanPartition`s (rectangular blocks of the chunk grid) from metadata only; a worker sets `MultiResolutionConfig::partition` and streams only its chunks, classifying each finished cell as interior (final) or boundary (partial). `partial.rs` encodes partial states in the spill-run format and merges them, so merged cells equal a single scan's up to summation order. |
| [`streamer_facade.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/streamer_facade.rs) | The façade shared by the typed continuous and categorical streamers. |
| [`borrowed.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/borrowed.rs) | Typed views of decoded TIFF data that borrow the chunk buffer and keep its row stride, so kernels copy no pixels. |
| [`profile.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/profile.rs) | Per-worker counters and stage timers, compiled in only with the `stream-profile` feature; the transform-failure count is always kept. |
| [`config.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/config.rs) | Query-level configuration (`MultiResolutionConfig`) — resolution arrays, sub-pixel sampling patterns, spectral index formulas (`SpectralFormula` for NDVI/NDWI/NBR/EVI computation), streaming quantile targets (`QuantileTarget`), value filters, and category remapping settings. |
| [`lifecycle.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/lifecycle.rs) | Stream lifecycle state machine (`StreamLifecycle`) with latched three-state transitions (`Running` → `Finished` / `Failed`). Ensures stream failures are never mistaken for normal EOF. Includes `OutputBuffer` for record queue buffering. |
| [`sharded_map.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/sharded_map.rs) | 32-way partitioned lock-free hash map (`ShardedEvictionMap`) using `SplitMix64` on H3 cell indices to distribute accumulator entries across shards. Eliminates thread contention during concurrent row aggregation and horizon eviction. |
| [`compaction.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/compaction.rs) | Hierarchical aperture-7 child-to-parent compaction (`HierarchicalCompactor`). Merges 7 fine child cells at resolution R into a single coarse parent cell at resolution R−1 during horizon eviction, with state management for incomplete parents. |
| [`continuous.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/continuous.rs) | Continuous chunk payload processing (`MultiContinuousRecord`). Drives pixel-by-pixel H3 cell statistics accumulation across multiple resolution levels with strict tile ownership resolution for overlapping mosaic chunks. |
| [`continuous_streamer.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/continuous_streamer.rs) | Continuous raster horizon streamer (`ContinuousKernel`, `MultiScanHorizonStreamer`). Implements single-pass streaming aggregation across multiple H3 resolutions for raw raster bands and spectral index formulas. |
| [`categorical.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/categorical.rs) | Categorical chunk payload processing (`MultiCategoricalRecord`). Processes discrete integer chunk data into class histograms per H3 cell, enforcing mosaic tile ownership rules and class remappings. |
| [`categorical_streamer.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/categorical_streamer.rs) | Categorical raster horizon streamer (`CategoricalKernel`, `MultiCategoricalHorizonStreamer`). Drives single-pass multi-resolution class aggregation, remapping, and majority fraction filtering. |
| [`area_continuous.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/area_continuous.rs), [`area_categorical.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/area_categorical.rs) | Window kernels and Rust streaming entry points (`scan_ground_area`, `scan_ground_area_categorical`) for ground-area-weighted continuous and categorical WGS84 scans. |
| [`multiband.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/multiband.rs) | Single-pass continuous statistics for several selected bands (`bands`). |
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
| [`raster_table.rs`](../crates/dggs-stream-duckdb/src/functions/raster_table.rs) | The shared driver of every raster aggregation table function. The `RasterTable` trait holds only what differs between scans (names, named parameters, bind data, scan); the generic `extern "C"` `bind` / `init` / `init_local` / `scan` callbacks and `register` own the DuckDB lifecycle, null checks and error paths for all of them. |
| [`table_function.rs`](../crates/dggs-stream-duckdb/src/functions/table_function.rs) | The continuous scan as a `RasterTable` (`ContinuousTable`, and one table per non-H3 grid): `h3_raster_continuous_aggregate` (alias `h3_raster_continuous`) and the `{grid}_raster_continuous_aggregate` family. Binding (`ContinuousRasterBindData`, named parameters in `CONTINUOUS_PARAMS`), scan state (`ContinuousRasterGlobalData`) and row output into DuckDB vector chunks. |
| [`categorical_table_function.rs`](../crates/dggs-stream-duckdb/src/functions/categorical_table_function.rs) | The categorical scan as a `RasterTable` (`CategoricalTable`, and one table per non-H3 grid): `h3_raster_categorical_aggregate` (alias `h3_raster_categorical`) and its grid variants, with named parameters in `CATEGORICAL_PARAMS`. Wide and long output (`CategoricalOutputFormat`), majority-fraction filtering and long-row pivoting. |
| [`raster_to_cells.rs`](../crates/dggs-stream-duckdb/src/functions/raster_to_cells.rs) | `raster_to_cells(path, resolution := ..., grid := ..., kind := ...)`, one table function for every grid and both kinds, named like Python's `raster_to_cells`. It registers the union of `CONTINUOUS_PARAMS` and `CATEGORICAL_PARAMS` plus `kind`; at bind it resolves the kind (`BindHelper::parse_kind`, reading the raster header for `'auto'`), refuses options of the other kind (`dggs_stream_core::kind::check_options_for`) and delegates to `ContinuousTable` or `CategoricalTable`. Its rows equal the matching `{grid}_raster_{continuous,categorical}_aggregate` function. |
| [`partition_functions.rs`](../crates/dggs-stream-duckdb/src/functions/partition_functions.rs) | Partitioned scans: `h3_raster_plan_partitions` (one row per partition spec, from metadata only), the `partition := spec` path that appends `partial_state BLOB` to the scans, and the merge aggregates `h3_merge_partials`, `h3_merge_categorical_partials`, `h3_merge_ground_area_partials` and `h3_merge_categorical_ground_area_partials`. |
| [`pmtiles_table_function.rs`](../crates/dggs-stream-duckdb/src/functions/pmtiles_table_function.rs) | Registers `h3_raster_to_pmtiles` (and its grid variants) and `h3_parquet_to_pmtiles`. Takes `kind` like `raster_to_cells` (`categorical := true` is the older spelling), invokes the PMTiles tiling engine and emits a 1-row summary result containing output path, tile count, and archive size. |
| [`copy_function.rs`](../crates/dggs-stream-duckdb/src/functions/copy_function.rs) | DuckDB 2.0 build only: the `pmtiles` COPY format (`COPY ... TO ... (FORMAT pmtiles)`). Bind parses `MIN_ZOOM`/`MAX_ZOOM`/`MEMORY_BUDGET_MB`; global init opens the destination through DuckDB's file system; sink validates cells, applies the zoom filter and feeds `ExternalFeatureExport`; finalize streams the archive to the destination. |
| [`config.rs`](../crates/dggs-stream-duckdb/src/functions/config.rs) | `SET dggs_stream_*` session options (registered on the DuckDB 2.0 build), their `DGGS_STREAM_*` environment fallbacks applied at bind time, the DuckDB file-system `RemoteSourceFactory` for `dggs_stream_use_duckdb_fs`, and the `temp_directory` lookup used by COPY. On the default build the bind-time hooks are no-ops. |
| [`parquet_table_function.rs`](../crates/dggs-stream-duckdb/src/functions/parquet_table_function.rs) | Registers `h3_raster_to_parquet` and its grid variants. Takes `kind` like `raster_to_cells` (`categorical := true` is the older spelling), invokes the Parquet streaming writer and emits a 1-row summary result containing output path, row count, and file size. |

#### Scalar Functions

| File | Responsibility |
| :--- | :--- |
| [`scalar.rs`](../crates/dggs-stream-duckdb/src/functions/scalar.rs) | Registers every scalar function. The per-grid set (`{grid}_to_string`, `string_to_{grid}`, `{grid}_to_lat`, `{grid}_to_lng`, `{grid}_get_resolution`, `{grid}_is_valid`, `{grid}_to_wkb`, `{grid}_to_geometry` / `{grid}_cell_to_geometry`, `{grid}_cell_to_parent`, `{grid}_lonlat_to_cell`, `{grid}_polygon_to_cells`) is registered once per grid from const-generic kernels. It also registers the grid-generic names (`cell_to_string`, `string_to_cell`, `cell_to_lat`, `cell_to_lng`, `cell_resolution`, `cell_is_valid`, `cell_to_parent`, `cell_to_wkb`, `cell_to_geometry`, `lonlat_to_cell`, `polygon_to_cells`), each as an overload set: without a trailing grid argument it runs the H3 kernel, with one the `generic_scalar` kernel. On the DuckDB 2.0 build, `h3_polygon_to_cells` has a bind callback that folds constant resolution/containment arguments and rejects invalid ones at plan time. |
| [`point_functions.rs`](../crates/dggs-stream-duckdb/src/functions/point_functions.rs) | The SQL form of `points_to_cells`: `point_shares(lon, lat, resolution [, accuracy [, grid [, model, samples]]])` lists the cells a point falls in with its fraction in each (several for a point spread over its accuracy radius), and the aggregates `point_stats(value [, weight])` and `point_class_stats(class [, weight])` return a cell's continuous or categorical statistics, with the columns of `h3_merge_partials` and `h3_merge_categorical_partials`. A query unnests the shares and groups by cell, and by `time_bucket(...)` for windows. |
| [`generic_scalar.rs`](../crates/dggs-stream-duckdb/src/functions/generic_scalar.rs) | Kernels for the grid-generic scalars when the grid is given, with the Python helpers' names and argument order (`dggs_stream.cell_to_lat(cell, grid=...)`). The trailing `VARCHAR` names the grid and the call runs that grid's kernel, which reads its arguments by position and ignores the extra column. One call names one grid: non-NULL grid values must all agree, and a row whose grid is NULL returns NULL. |

#### Re-exported Encoding Utilities (implemented in `crate::encoding`)

| File | Responsibility |
| :--- | :--- |
| [`fast_hex`](../crates/dggs-stream-core/src/encoding/fast_hex.rs) | Re-exports zero-allocation hexadecimal formatting (`fast_hex_u64`) and parsing (`parse_hex_u64`) from `crate::encoding::fast_hex`. |
| [`wkb`](../crates/dggs-stream-core/src/encoding/wkb.rs) | Re-exports stack-allocated OGC 2D Polygon WKB serialization (`cell_to_wkb`, `h3_index_to_wkb`) from `crate::encoding::wkb`. |

#### [`bind_utils/`](../crates/dggs-stream-duckdb/src/functions/bind_utils) — Shared Table Function Infrastructure

| File | Responsibility |
| :--- | :--- |
| [`bind_helper.rs`](../crates/dggs-stream-duckdb/src/functions/bind_utils/bind_helper.rs) | Safe wrapper (`BindHelper`) around DuckDB's `duckdb_bind_info` for reading arguments with RAII parameter value lifecycle management (`OwnedValue`) and declaring returned columns. Parses the parameters every raster function shares (`CommonRasterParams`, execution options including `aggregation_budget_mb`, which requires the scan to run center assignment) and the `kind` option (`parse_kind`, with `categorical` as an alias that must not contradict it). The resolution is read from `resolution :=` / `resolutions :=` only: a table function registered through the C API cannot take an optional second positional parameter. `chunk_size` is still accepted and ignored. |
| [`chunk_writer.rs`](../crates/dggs-stream-duckdb/src/functions/bind_utils/chunk_writer.rs) | Column- and row-bounds-checked wrapper (`ChunkWriter`) around DuckDB's `duckdb_data_chunk` for auto-vectorized writing into output columnar vectors. Validates row indices against vector capacity and column indices against chunk column count; callers uphold physical vector type invariants. |
| [`lifecycle.rs`](../crates/dggs-stream-duckdb/src/functions/bind_utils/lifecycle.rs) | Table function initialization lifecycle helpers. Provides cardinality estimation (`estimate_raster_cardinality`) based on raster bounds and H3 cell areas, column projection detection, thread-local scratch buffer allocation, and double-panic-contained memory deallocation (`delete_boxed`). |
| [`parsing.rs`](../crates/dggs-stream-duckdb/src/functions/bind_utils/parsing.rs) | Parses user-supplied SQL parameters — H3 resolution lists (comma/whitespace separated, sorted, deduplicated, ≤ 15) and bounding box coordinate strings `[min_lon, min_lat, max_lon, max_lat]`. |
| [`record_queue.rs`](../crates/dggs-stream-duckdb/src/functions/bind_utils/record_queue.rs) | Multi-threaded concurrent batch queue (`ConcurrentRecordQueue`) bridging the background multi-resolution horizon aggregator to DuckDB execution threads via `pop_or_refill`. |
| [`registration.rs`](../crates/dggs-stream-duckdb/src/functions/bind_utils/registration.rs) | Parameter registration helpers (`add_positional_parameter`, `add_named_parameter`, `add_named_parameters` for a `(name, type)` table, `register_common_raster_named_parameters`) with automated DuckDB logical type lifecycle management. |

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
| [`multiband.rs`](../crates/dggs-stream-core/src/parquet/multiband.rs) | Writes wide (multiband) scan batches directly, keeping their field order and nulls. |
| [`parent.rs`](../crates/dggs-stream-core/src/parquet/parent.rs) | Hive-partitioned datasets by parent cell, grouping one bounded window at a time and closing each part before the next, whatever the number of parents. |
| [`column_order.rs`](../crates/dggs-stream-core/src/parquet/column_order.rs) | Footer fix-up that declares the type-defined column order for float columns (the `parquet` crate always writes `IEEE_754_TOTAL_ORDER`, which Polars' native reader rejects). |

---

### [`dggs-stream-core/src/pmtiles/`](../crates/dggs-stream-core/src/pmtiles) — PMTiles v3 & MVT Vector Tile Generation

| File | Responsibility |
| :--- | :--- |
| [`mod.rs`](../crates/dggs-stream-core/src/pmtiles/mod.rs) | Module declarations and public re-exports. |
| [`writer.rs`](../crates/dggs-stream-core/src/pmtiles/writer.rs) | PMTiles v3 single-file archive writer (`PmtilesWriter`). Implements the open PMTiles v3 specification with Hilbert curve tile ID indexing (`zxy_to_tile_id`), delta/varint compressed directory encoding, 127-byte header serialization, and `libdeflater` Gzip tile compression. Tiles spill to a temporary file (`new_in` picks its directory); `finish` writes the archive atomically to a path and `finish_into` streams it to any `io::Write`. |
| [`external_export.rs`](../crates/dggs-stream-core/src/pmtiles/external_export.rs) | `ExternalFeatureExport`: bounded-memory PMTiles export of grid cells in any order. Buffers features up to a byte budget, spills runs sorted by cell latitude to temporary files, then k-way merges them into `TilePyramidAccumulator`, evicting finished tiles as the merge moves south. Backs `PmtilesTiler::export_features` and DuckDB's `COPY ... (FORMAT pmtiles)`. |
| [`mvt.rs`](../crates/dggs-stream-core/src/pmtiles/mvt.rs) | Mapbox Vector Tile (MVT v2) protobuf encoder. Encodes H3 hexagonal geometry rings and cell attribute key-value pairs directly into MVT protocol buffer byte streams with varint encoding, zigzag tags, command integer sequences, tile coordinate quantization (extent 4096), and property dictionary compression. |
| [`pyramid.rs`](../crates/dggs-stream-core/src/pmtiles/pyramid.rs) | Web Mercator tile pyramid coordinate math. Implements `lon_lat_to_tile_xy`, `tile_xy_to_bbox`, bidirectional H3 resolution ↔ zoom level mapping (`h3_res_to_zoom`, `zoom_to_h3_res`), and cell boundary Mercator projection for tile intersection ranges. |
| [`overview.rs`](../crates/dggs-stream-core/src/pmtiles/overview.rs) | Overview zooms built from lossless, externally merged parent aggregates; both the parent accumulation and the tile grouping spill, and each overview tile is written once. |
| [`features.rs`](../crates/dggs-stream-core/src/pmtiles/features.rs) | PMTiles feature definitions, per-resolution summary statistics (`TilePyramidAccumulator`), layer metadata JSON construction (`build_pmtiles_metadata`), and export summary metrics (`PmtilesExportSummary`). |
| [`tiler.rs`](../crates/dggs-stream-core/src/pmtiles/tiler.rs) | Multi-resolution H3-to-PMTiles v3 tiling engine (`stream_raster_to_pmtiles`, `stream_categorical_raster_to_pmtiles`). Orchestrates streaming raster aggregation into multi-zoom PMTiles archives, connecting multi-resolution horizon streamers to Rayon parallel MVT feature encoding with tile eviction when scanline horizons pass tile southern boundaries. |
| [`parquet_tiler`](../crates/dggs-stream-core/src/transcode/parquet_tiler.rs) | Re-exports `process_parquet_to_pmtiles` and `RowGroupExtent` from `crate::transcode::parquet_tiler`. |

---

### [`dggs-stream-core/src/zarr/`](../crates/dggs-stream-core/src/zarr) — Zarr Climate Cubes In, HEALPix Zarr Pyramids Out

| File | Responsibility |
| :--- | :--- |
| [`mod.rs`](../crates/dggs-stream-core/src/zarr/mod.rs) | Module declarations and public re-exports (`scan_zarr`, `inspect_zarr_cube`, `ZarrPyramidWriter`, etc.). |
| [`store.rs`](../crates/dggs-stream-core/src/zarr/store.rs), [`metadata.rs`](../crates/dggs-stream-core/src/zarr/metadata.rs), [`codecs.rs`](../crates/dggs-stream-core/src/zarr/codecs.rs), [`decode_guard.rs`](../crates/dggs-stream-core/src/zarr/decode_guard.rs) | Reading: local, HTTP/S3 and Kerchunk stores, array and CF metadata (axes, time, CRS, NoData), and chunk decoding. |
| [`scan.rs`](../crates/dggs-stream-core/src/zarr/scan.rs), [`statistics.rs`](../crates/dggs-stream-core/src/zarr/statistics.rs), [`fold.rs`](../crates/dggs-stream-core/src/zarr/fold.rs), [`rollup.rs`](../crates/dggs-stream-core/src/zarr/rollup.rs) | `scan_zarr`: time steps onto cells as record batches, with chosen statistics, folding over time, and coarse levels merged from the finest. |
| [`pyramid.rs`](../crates/dggs-stream-core/src/zarr/pyramid.rs) | Writing: `ZarrPyramidWriter` scans each variable onto HEALPix and writes one Zarr v2 store per level, chunk by chunk, with coordinates, CF and xdggs attributes and consolidated metadata. It builds the pyramid under a temporary name, or in `<output>.partial` when it can be resumed. |

### [`dggs-stream-core/src/transcode/`](../crates/dggs-stream-core/src/transcode) — Cross-Format Dataset Transcoding

| File | Responsibility |
| :--- | :--- |
| [`mod.rs`](../crates/dggs-stream-core/src/transcode/mod.rs) | Module declarations and public re-exports (`process_parquet_to_pmtiles`, `RowGroupExtent`, `scan_row_group_h3_extent`). |
| [`parquet_tiler.rs`](../crates/dggs-stream-core/src/transcode/parquet_tiler.rs) | Parquet-to-PMTiles v3 transcoding engine (`process_parquet_to_pmtiles`). Reads pre-aggregated DGGS records from Parquet files, pre-scans row group extents, and transcodes them into multi-zoom PMTiles archives using streaming latitude eviction to bound memory. |

---

## Core Dependencies

Version requirements live in [Cargo.toml](../Cargo.toml); resolved versions live in [Cargo.lock](../Cargo.lock).

| Dependency | Purpose | Contribution |
| :--- | :--- | :--- |
| [`h3o`](https://crates.io/crates/h3o) | Pure-Rust H3 Engine | 100% Rust H3 DGGS — no C/C++ FFI overhead |
| [`memmap2`](https://crates.io/crates/memmap2) | Virtual Memory I/O | Zero-copy GeoTIFF mapping with sequential readahead |
| [`crossbeam-deque`](https://crates.io/crates/crossbeam-deque) | Lock-Free Buffer Pool | Concurrent work-stealing buffer recycling |
| [`libdeflater`](https://crates.io/crates/libdeflater) | SIMD Deflate | Hardware-accelerated decompression (AVX-512, NEON) |
| [`weezl`](https://crates.io/crates/weezl) | LZW Decoder | Fast streaming LZW for legacy GeoTIFFs |
| [`parquet`](https://crates.io/crates/parquet) | GeoParquet Engine | Streaming row-group writer with OGC GeoParquet 1.1 |
| [`tiff`](https://crates.io/crates/tiff) | GeoTIFF Decoder | Baseline TIFF, tiled TIFF, and BigTIFF support |
| [`proj4rs`](https://crates.io/crates/proj4rs) | Geodetic Reprojection | Pure-Rust PROJ.4 (UTM, Lambert, Albers → WGS84) |
| [`rustc-hash`](https://crates.io/crates/rustc-hash) | Fast Hasher | Maintained Fx hashing for numeric H3 cell keys (not a cryptographic hasher) |
| [`rayon`](https://crates.io/crates/rayon) | Work-Stealing Parallelism | Lock-free data parallelism across CPU cores |
| [`flate2`](https://crates.io/crates/flate2) | Tile Compression | Gzip for MVT payloads and PMTiles directories |
| [`thiserror`](https://crates.io/crates/thiserror) & [`serde`](https://crates.io/crates/serde) | Error & Serialization | Typed error propagation and JSON formatting |

---

<!-- page-nav: written by scripts/docs_nav.py; edit the page list there -->

[← Engineering Architecture](engineering.md) · [Back to README](../README.md) · [Architecture Comparison →](architecture-comparison.md)
