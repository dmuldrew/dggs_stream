# Future Directions

[← Back to README](../README.md) · [Architecture Evolution](architecture-evolution.md) · [Stream Processors](stream-processors.md)

## Beyond Rasters: Input Sources the Same Design Could Stream

The engine's central rule never mentions pixels: *a cell is sealed once its certified bound passes the bound of every chunk still unread* ([Lesson 29](architecture-evolution.md#lesson-29-key-eviction-by-the-scans-own-order-not-by-geography)). Any input that can say, before it is read, roughly where each of its pieces lies can stream the same way, with finished cells leaving memory early. This section records the input sources that fit that rule, what each would reuse, and what each would need.

### Prerequisite: One Source Trait, Several Eviction Keys

Most of what a new input needs is already independent of the input. After the sample stage, spans, run accumulation, spilling, compaction, partitioning and the three outputs (Arrow, GeoParquet, PMTiles) are shared. `v0.8.0` made the grid a table (`GridSpec`) and the pixel-to-cell rule a parameter (`transfer`). The next step in that direction puts every reader behind a trait that supplies three things:

* **An ordered list of chunks**, each with a certified bound in some eviction space.
* **A bound for the chunks still unread**, the suffix bound the horizon already uses.
* **The samples in each chunk:** a location *or* a footprint polygon, one or more values, and optionally a timestamp.

**Status (unreleased).** The trait exists as `dggs_stream_core::source::ChunkSource`, with an `EvictionKey`. Every raster scan and point scan reads through it:

* `PointBatches` reads point batches sorted north to south, checks the order as it reads, and bounds the unread batches by the southernmost latitude read so far. `PointAggregator` (Python `points_to_cells(order="north_to_south")`, lazily with `stream=True`) completes cells as that bound passes them, keeps open cells in the raster engine's horizon maps and spill runs within `aggregation_budget_bytes`, and treats a new cell above the bound as an error, so a source that breaks its bound fails instead of emitting a cell twice. `sort_points` sorts Parquet into that order out of core.
* `RasterChunks` wraps the prefetcher of the center-assignment controller and bounds the unread chunks in the mosaic's eviction space (`Latitude`, `RasterRows` for Albers reference rows, or `ColumnBands`). The controller reads its chunks and its horizon from the source alone.
* `TransferBlocks` does the same for the `interpolate` and `overlay` transfer modes (and ground-area overlay): it returns each planned pixel block with the window the mode reads for it, owns the per-tile prefetcher and chunk cache, and bounds the unread blocks by the northernmost latitude their cells can reach. `TransferStream` reads its blocks, windows and horizon from it, and completes cells within a tile by the finer row and column-band floors the source reports.

* `EventTimeBatches` reads a live feed in arrival order with an `EvictionKey::EventTime` bound: the negated watermark (latest time read minus the allowed lateness). It assigns each point to its tumbling or sliding windows and drops points whose windows had all closed. `WindowedPointAggregator` keeps one point aggregator per open window and emits a window's cells once the watermark passes its end; with session windows it keeps each cell's open sessions instead, joining two when a point falls within the gap of both, and emits a session once the watermark passes its last point plus the gap (Python `points_to_cells(time=..., window=..., slide=..., session_gap=...)`, CLI `--window`, `--slide`, `--session-gap`).

* `BoundedBatches` reads GeoParquet lines and polygons in descending order of the row groups' north bounds (from the GeoParquet 1.1 bbox covering), checks that order as it reads, and bounds the unread batches by the northernmost latitude still to come, so `geometries_to_cells(..., stream=True)` completes cells as it goes.

Still to do: compaction and partitioned output for points. Swath scans use `EvictionKey::Scanline` through `SwathBatchReader`.

| Source | Chunk | Certified bound from | Eviction key | Sample → cell | Status |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Sorted point Parquet | Row group / batch | Latitude order, checked while reading | Latitude | Point, accuracy spread | **Shipped** (Python, CLI) |
| Real-time feeds (AIS, GPS, IoT) | Batch of records | Event-time watermark | Event time | Point, track segment, stay | **Shipped** (Python, Spark Structured Streaming; CLI and DuckDB for point aggregation): tumbling, sliding and per-cell session windows in core |
| Climate/weather cubes (Zarr, NetCDF, GRIB) | Array chunk | Array metadata | Latitude (per time step) | `assign_centers`, `interpolate` or `overlay` | Strong fit, not started |
| Point clouds (COPC) | Octree node | Node cube in the hierarchy | Latitude | Point | Strong fit, not started |
| Spatially sorted GeoParquet lines and polygons | Row group | bbox covering-column statistics | Latitude | Line length, polygon area share, dasymetric | **Shipped** (Python, core, CLI `geometries`): exact line clipping (`length`), `sort_geometries`, footer order warning, bounded streaming eviction (`BoundedBatches`), and `dasymetric_weights`; not yet in DuckDB or SedonaDB |
| Satellite swaths (Sentinel-5P, MODIS, VIIRS) | Block of scanlines | 3D unit-sphere block bounds | Scanline index | Pixel-footprint `polygon` or `center` | **Implemented** (core, CLI, Python): scanline eviction, 4-corner antimeridian footprints, `qa_min`/bitmasks, `OverlapRule`, UTC composites |

### 1. Real-Time Feeds (AIS, GPS, IoT)

**Where it stands.** Once listed last, this is the path that moved first. Python's point functions cover the per-event work, and the [Stream Processors](stream-processors.md) guide shows how Flink, Spark Structured Streaming or a plain micro-batch Kafka consumer supply the windows:

* `points_to_cells` and `point_shares`: points (optionally spread over an accuracy radius) onto cells, with `partial=True` states that `merge_partials` combines across windows and backfill days.
* `enrich_points` / `CellLookup`: tag each live position with precomputed raster statistics for its cell (hazard, land cover, population), the distinctive feature the original plan called for ([wildfire worked example](stream-processors.md#worked-example-wildfire-hazard-alerts)).
* `track_cells`: great-circle interpolation between sparse pings, so time in cell and transits count the cells no fix lands in.
* `stay_points`: stay-point detection, with `pending=True` for runs a live batch cannot close yet ([port-call worked example](stream-processors.md#worked-example-port-calls-and-shipping-lanes)).

**In core now.** The eviction rule with an event-time key: cells are keyed by (cell, window) and close when the **watermark** passes the end of their window, with memory bounded by open windows × their cells. `points_to_cells(time=..., window=..., allowed_lateness=...)` runs tumbling windows, drops and counts late points, and streams each window out as it closes. `slide=` makes them sliding windows (each point counted in every window holding it), and `session_gap=` gives session windows per cell: runs of a cell's points closer than the gap, emitted once the watermark passes the last point plus the gap.

**In DuckDB and the CLI.** DuckDB has `point_shares` and the point aggregates (`point_stats`, `point_class_stats`, and `point_partial` / `point_class_partial` for `h3_merge_partials`), so windows are a `GROUP BY time_bucket(...)` and sliding windows a merge of partial states. The CLI's `points` reads Parquet, NDJSON files or NDJSON on stdin, runs tumbling, sliding (`--slide`) or per-cell session (`--session-gap`) windows with allowed lateness, and flushes each closed window; `point-shares` lists the shares.

**In Spark.** `dggs_stream.spark` runs points through Structured Streaming: `cell_udf`, SQL tumbling windows (`plain_windowed_points`), and a two-stage merge of partial states (`points_to_partials`, `merge_windowed_partials`) for batch jobs and `foreachBatch` sinks.

**Still to do.** A per-partition watermark for multi-partition topics (the [micro-batch consumer](stream-processors.md#a-micro-batch-kafka-consumer-without-flink) does this today); Arrow IPC on stdin for the CLI; and tracks, stay points and enrichment in DuckDB and the CLI, plus SedonaDB bindings. Kafka clients are C-backed, so native Kafka support belongs behind a feature flag.

### 2. Climate and Weather Cubes (Zarr, NetCDF, GRIB)

**Why it fits:** Zarr and NetCDF metadata give every chunk's extent before any data is read, which is what pruning and eviction need. Regular latitude/longitude grids take the identity fast path. Rotated-pole grids (common in regional climate models such as CORDEX) use PROJ's `ob_tran`; supporting them means confirming the CRS path (`proj4rs`) handles it and adding correctness and eviction tests of their own.

**Already in place:** climate pixels (0.25° ERA5 is about 28 km) are coarser than most useful cells, which the `interpolate` and `overlay` / `mass_preserve` transfer modes now cover, with `auto` resolution picking a starting resolution. Ground-area overlay (`ground_area`) removes the high-latitude bias of global means on lon/lat grids.

**The design question is time.** Two chunk layouts are common, and they need opposite traversal orders:
* **One time step over a large area**, such as `(time=1, y=720, x=1440)`. Traverse time-major: each step is one raster pass, cells close per step, and memory is one step's horizon.
* **Many time steps over a small area**, such as `(time=365, y=32, x=32)`. Traverse space-major with one accumulator per (cell, step). Memory grows with the number of steps. Offer `time_agg := 'mean' | 'max' | ...` to fold time away, or a long `({grid}_index, time, ...)` output emitted as each cell closes.

**Dependencies.** Zarr can be read in pure Rust. NetCDF4 and HDF5 normally link the C libraries, so they belong behind a feature flag; kerchunk / VirtualiZarr reference files present NetCDF chunks as a Zarr store and avoid the C dependency. GRIB2 reduced Gaussian grids (native ERA5) are not regular, so they belong with swaths.

### 3. Spatially Sorted GeoParquet (Lines and Polygons)

**Why it fits:** GeoParquet 1.1 bbox covering columns give each row group min/max statistics in the footer, so the reader can choose its own row-group order (descending north bound) before reading a row.

**Where it stands.** Shipped in core, Python and the CLI:

* `geometries_to_cells` and `geometry_shares` (CLI `geometries`): polygons onto cells by the share of their area in each cell (`polygon_shares`), and lines by their exactly clipped length in each cell, with `weight_by` choosing how totals are split.
* **Order detection.** `parquet_geometry_order` reads the row-group order from the footer, and a scan warns when row groups span the whole extent, where it falls back to spilling. `sort_geometries` is the geometry counterpart of `sort_points` and writes a file in north-to-south order.
* **Bounded memory.** With a sorted file, `stream=True` reads through `BoundedBatches` and emits cells as the bound passes them.
* **Dasymetric mapping.** `dasymetric_weights=` takes a raster scan's cell table and splits each polygon's total by those weights instead of by area, for example putting population only on built-up land-cover cells. It extends the [land cover and census tracts example](../README.md#raster-meets-table-a-worked-example) directly.

**Still to do.** DuckDB and SedonaDB bindings (DuckDB has `{grid}_polygon_to_cells` but not area shares, line lengths or dasymetric weights), and reading geometries from stdin in the CLI.

### 4. Point Clouds (COPC / LAZ)

**Why it fits:** every node of a COPC file has a known cube, and the hierarchy is in the header, so the whole read order can be planned from metadata, as partition plans are today.

**Ordering is the subtle part.** COPC stores a subsample at every depth, so a cell is complete only when every node covering it, at every depth, has been read. Sorting all nodes by north bound, descending, with coarse nodes first among ties keeps the suffix-bound rule unchanged; the cost is that coarse nodes scatter points into cells that stay open longer.

**Statistics people want:** point density and return-number statistics; ground elevation (min or mean z of class 2 points); top of canopy (max z, or a high quantile from the existing sketch); class fractions through the categorical kernel; and canopy height (top of canopy minus ground), as two accumulators in one pass or a join against a DEM aggregated to the same cells.

**Open issues:** point clouds usually come in UTM or state plane with a vertical datum, so the [datum caveats](crs-and-projection.md) extend to three dimensions. Run accumulation saves less, because points within a node are not in span order; sorting each node's points by cell first recovers most of it.

### 5. Satellite Swaths (Sentinel-5P, MODIS, VIIRS)

**Why it fits:** the data arrives in scanlines with per-pixel latitude/longitude arrays and optional pixel corner bounds, so each scanline block's 3D footprint can be bounded before pixels are gridded.

**Status (unreleased).** Implemented in `dggs-stream-core::swath`, `dggs-stream-cli swath`, and Python (`swath_to_cells`, `SwathCellsReader`):
* **`EvictionKey::Scanline` & `SwathScanlineSource`:** Keys each `(bin, res, cell)` by the negated index of the last scanline block whose 3D unit-sphere AABB intersects the cell's bounding sphere. Polar-turning orbits (`60°N -> 88°N -> 60°N`) evict finished cells mid-orbit without assuming monotonic latitude.
* **Footprints:** `footprint="polygon"` clips explicit 4-corner pixel bounds (or neighbor-synthesized quads respecting `detector_rows` scan breaks) against DGGS cells via `polygon_shares`, unwrapping longitudes continuously across ±180°, with `footprint_weight="area"` (area-weighted mean) or `"fraction"` (mass conservation).
* **Overlap, quality & composites:** Enforces `OverlapRule::{Average, First, Cutline}` (with `view_zenith` / across-track nadir cutlines for MODIS/VIIRS bow-tie overlap), `QualityFilter` (`qa_min`, `qa_max`, `qa_mask_zero`, `qa_mask_one`, `nodata`), and UTC `CompositePeriod` (`hourly`, `daily`, `monthly`, fixed durations). See [worked example 6](worked-examples.md#6-sentinel-5p-no2-composites-and-modis-bow-tie-overlap--python-and-cli-on-h3) and [`examples/streaming/swath_sentinel5p_no2.py`](../examples/streaming/swath_sentinel5p_no2.py).

## Beyond New Inputs

Directions that are not new sources, roughly in order of reach per unit of work:

* **Engine parity.** Transfer modes and histograms in PostgreSQL (it still assigns pixels by center only); ground-area scans in SedonaDB; partitioned weighted overlay finalized per worker on projected rasters, not only H3 and WGS84 tiles; tracks, stay points and enrichment outside Python; the line and polygon functions in DuckDB and SedonaDB.
* **Distribution.** Wheels on PyPI and the extension in DuckDB's community repository, so the first run needs no build. CI already builds the wheels and runs the community-extension build (`make release`); neither is published yet.
* **More codecs in pure Rust.** LERC (Esri elevation services), WebP and JPEG 2000 are the formats users most often have to convert with `gdal_translate` first.
* **Collections, not just files.** Scan a STAC search result as one mosaic per date, so the time-binned accumulators above serve Sentinel-2 and Landsat stacks as well as climate cubes; change detection then becomes a join of two cell tables.
* **Cells back to rasters.** The inverse transfer: write a cell table (or a join of several) to a COG at a chosen pixel size, so results reach tools that only read rasters.
* **Interoperable cell outputs.** Write [xdggs](https://github.com/xarray-contrib/xdggs)-compatible Zarr for xarray users, and serve cell tables through the OGC API – DGGS so other clients can request zones and data by cell.
* **Incremental PMTiles.** Rewrite only the tiles whose cells changed when a stream's window closes, so a live layer stays a single static file.
* **Cell neighborhoods.** Focal statistics on cell tables (k-ring smoothing, hot spots), which are cheap once the cells exist and are what many analyzes do next.

## Suggested Order

Done since this list was first written: the point aggregation functions in DuckDB and the CLI, tumbling, sliding and session windows in core, Python and the CLI, and GeoParquet lines and polygons with dasymetric weighting (formerly step 3).

1. **The rest of the point and geometry functions in DuckDB and the CLI** (tracks, stay points, enrichment; area shares, line lengths and dasymetric weights in DuckDB). The core functions exist; what is left is bindings.
2. **Zarr with a time axis.** The closest source to the raster path; pure Rust; reuses the transfer modes; serves a large climate audience.
3. **COPC.** Fits the eviction rule cleanly and makes a strong demonstration (canopy height per cell), but brings 3D datum work.
4. **Swaths.** Implemented in core, CLI and Python (unreleased) with `EvictionKey::Scanline`, 4-corner footprint clipping, quality masks, overlap rules, and UTC composites (`swath_to_cells`).
