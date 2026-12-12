# Architecture Evolution & Engineering Lessons Learned

[← Back to README](../README.md) · [Core Engineering](engineering.md) · [Architecture Comparison](architecture-comparison.md) · [Optimal Raster Format](optimal-raster-format.md)

This document traces the chronological evolution of `dggs_stream` from an initial single-threaded DuckDB prototype (`v0.1.0`) to a multi-engine geospatial workspace (`v0.4.0`) capable of aggregating 18+ billion pixels across the Continental United States (CONUS) into 74.4 million H3 hexagons in under 9 minutes on a single workstation. It then follows the hardening of that workspace for production (`v0.5.0`), its expansion to DuckDB 2.0 and SedonaDB (`v0.6.0`), its move to scans partitioned across independent workers (`v0.7.0`), and a grid-neutral engine (H3, A5, S2 and HEALPix in every engine) with explicit choices for how pixels map onto cells (`v0.8.0`). The unreleased work since `v0.8.0` gives DuckDB and Python one interface, checked by tests on both sides. The document closes with the input sources beyond rasters that the same streaming design could take on.

More importantly, it documents the **engineering hypotheses that failed**, the **subtle geodetic and concurrency bugs uncovered under continental-scale stress testing**, and the **systems lessons learned** along the way.

---

## Executive Timeline: The Nine Architectural Eras

```mermaid
flowchart LR
    P1["Phase 1 (v0.1.0)<br/>Scanline Horizon &<br/>In-Register Runs"] --> P2["Phase 2 (v0.2.0)<br/>Heuristic Lookahead,<br/>Binary Search & PMTiles"]
    P2 --> P3["Phase 3 (v0.3.0)<br/>Option 25 Lock-Free Pools,<br/>SIMD & Multi-Res Fusion"]
    P3 --> P4["Phase 4 (Oct 2026 Audit)<br/>Exact Indexing, Certified<br/>Eviction & Spill Budgets"]
    P4 --> P5["Phase 5 (v0.4.0)<br/>Multi-Engine Workspace &<br/>Zero-Copy Arrow Streams"]
    P5 --> P6["Phase 6 (v0.5.0)<br/>Correctness Contracts &<br/>Release Gates"]
    P6 --> P7["Phase 7 (v0.6.0)<br/>DuckDB 2.0 &<br/>SedonaDB Adapter"]
    P7 --> P8["Phase 8 (v0.7.0)<br/>Partitioned Scans &<br/>Merge Scaling"]
    P8 --> P9["Phase 9 (v0.8.0)<br/>Grid-Neutral Engine &<br/>Transfer Modes"]
```

| Era | Key Architectural Milestone | Primary Bottleneck Solved | Key Pivot / Lesson Learned |
| :--- | :--- | :--- | :--- |
| **Phase 1 (`v0.1.0`)** | Scanline horizon streaming + Welford online stats + In-register run accumulation | Python/GDAL memory explosion & per-pixel hash table lookups | 98% of consecutive pixels fall in the same H3 cell; CPU registers beat L1 cache. |
| **Phase 2 (`v0.2.0`)** | `H3ScanlineLookahead` (jump guessing + binary search) & PMTiles v3 pyramids | Spherical trigonometry cost & WebGL tile server dependencies | Heuristic jumping looked 2.6× faster on flat grids but had fatal geodetic re-entry flaws on curved projections. |
| **Phase 3 (`v0.3.0`)** | `DecodingBufferPool`, `OrderedPrefetchQueue`, SIMD predictors, 32-way sharding | OS `mmap`/`brk` allocator storms across 100k+ chunks & DuckDB lock contention | At 15B+ pixels, memory allocator churn and mutex contention eclipse raw trigonometric math. |
| **Phase 4 (`Oct 2026`)** | Stripped out lookahead for exact indexing; certified latitude bounds; external disk spilling | Geodetic boundary misassignment, rotated/conic eviction bugs, and unbounded RAM | Branchless sequential SIMD + exact indexing is **7–12% faster** than binary search lookahead and 100% mathematically sound. |
| **Phase 5 (`v0.4.0`)** | 6-crate workspace (`core`, `duckdb`, `python`, `cli`, `datafusion`, `pg`) + Arrow PyCapsule | Engine lock-in, Python ABI coupling, and WKB geometry serialization overhead | Pure C-ABI (`ctypes`) Arrow streams allow Polars & DuckDB to saturate hardware with zero intermediate copies. |
| **Phase 6 (`v0.5.0`)** | Snyder/Chebyshev Albers series, strict transform mode, GDAL scale/offset, release quality gates | Silent sample loss on failed transforms, uncalibrated values, and unverified releases | A dropped sample must be counted or fail the scan; a speedup that changes cell assignment is a bug, not an optimization. |
| **Phase 7 (`v0.6.0`)** | v1.5.6-API DuckDB build with signing, DataFusion 54 / SedonaDB adapter, cached multi-resolution H3 indexing | One DuckDB ABI for every release, no SedonaDB path, and per-resolution H3 projection cost | Pushdown is only allowed when it is a true superset: a pushed bbox must never change a straddling cell's statistics. |
| **Phase 8 (`v0.7.0`)** | Partitioned scans across every engine, parallel eviction keys, pixel-sized horizon batches, version-pinned remote reads | Single-process scan limits and a serial merge that dominated fine-resolution runs | Measure before parallelising: the serial merge was slow because of one ~584 ns key per cell, not because it was serial. |
| **Phase 9 (`v0.8.0`)** | Every grid (H3, A5, S2, HEALPix) in every engine via `GridSpec`, transfer modes, row-keyed Albers eviction, pipelined kernel windows, runtime FMA kernels | Grid-specific code paths, one fixed pixel-to-cell rule, CONUS spills under Albers, and idle workers between waves | Key eviction by the scan's own order, not by geography; and check what a portable build costs before tuning the math. |

---

## Phase 1: Foundations — Moving Scanner Front & Register Accumulation (`v0.1.0`)

### What We Built
Traditional geospatial pipelines (`rasterio` + `h3-py`, or `gdal_polygonize` + PostGIS) materialize entire 2D coordinate meshgrids in RAM or convert rasters into millions of vector polygons before intersecting them with H3 cells. On a 24 GB raster, this exhausts memory almost immediately.

Phase 1 introduced two foundational primitives that remain at the heart of dggs_stream:
1. **North-to-South Scanline Horizon Streaming:** Reading GeoTIFFs like a document scanner so completed hexagons north of the active scan front can be sealed and emitted immediately.
2. **In-Register Run Accumulation (Option 5):** Maintaining `run_cell`, `run_sum`, `run_min`, `run_max`, and `run_count` in local scalar variables (CPU registers) across contiguous horizontal pixels sharing the same H3 cell, flushing to the hash map only when a cell boundary is crossed.

### Lesson 1: Register Accumulation Eliminates ~98% of Hash Probes
At H3 Resolution 8 or 9 on a 30-meter raster, a single hexagon spans ~15 to 35 consecutive horizontal pixels. Updating a `HashMap<u64, ContinuousAccumulator>` on every pixel caused continuous L1/L2 cache misses and hash computation overhead. Accumulating contiguous runs in registers reduced hash table probes by **~98%** and replaced conditional min/max branches with branchless hardware instructions (`minsd`/`maxsd`).

---

## Phase 2: The Heuristic Shortcuts Era — Lookahead & Binary Search (`v0.2.0`)

### What We Tried
Profiling showed that converting $(lat, lon)$ to a 64-bit H3 index (`h3o::LatLng::to_cell`) was the largest remaining CPU cost.
* **Attempt 1 (`SpatialCoherenceCache`):** Cached the last cell's center coordinate and radius, assuming adjacent pixels within 2 meters shared the same cell.
* **Attempt 2 (`H3ScanlineLookahead` — Commit `14bd48d`):** Replaced the cache with an algorithmic jump-and-search cursor:
  1. **Jump Guess:** Remember `prev_hex_width` (in pixels) from the previous hexagon and jump ahead by that distance along the scanline.
  2. **Convexity Assumption:** If the pixel at the jump destination resolves to the same H3 cell, assume all intermediate pixels belong to that cell and skip H3 indexing for the entire span.
  3. **Binary Search (`O(log2 N)`):** If the jump overshoots into a neighbor cell, binary-search between the start and destination pixels to find the exact cell boundary.

In commit `d3531fa`, this was extended to sub-pixel super-sampling (`find_core_span`), using a local linear Jacobian to approximate sub-pixel offsets around boundary pixels while bulk-accumulating the interior core.

### What Went Wrong (Uncovered in Phase 4)
While commit `14bd48d` initially measured a **~2.6× speedup** on synthetic flat test grids, real-world testing on continental rasters (`BP_CONUS.tif` in Albers Equal-Area Conic `EPSG:5070`) and adversarial geodetic audits exposed three fundamental flaws:

1. **The Geodetic Convexity Fallacy (Cell Re-entry):**
   H3 hexagons are convex in icosahedral Face-IJK space, **not in projected raster $(x, y)$ pixel space**. Under conic (`EPSG:5070`), transverse Mercator, or polar projections, a straight horizontal pixel scanline maps to a **curved geodesic arc** on the sphere. Near hexagon vertices or pentagons, a scanline can graze a cell, exit into a neighbor for a few pixels, and re-enter the original cell.
   * *Proof:* Regression test `floating_point_reentry_is_not_skipped` (commit `ea82c10`) demonstrated a 70-pixel scanline at $\text{lat} = -46.87655^\circ$ where native indexing changed cell at column 65, re-entered at column 70, and caused endpoint lookahead to silently misassign columns 65–69.
2. **Incremental Coordinate Drift (`lon += delta_lon`):**
   Stepping longitude by repeated floating-point addition (`lon += delta_lon`) across 156,335 columns accumulated IEEE-754 rounding error, shifting boundary assignments on wide continental strips compared to evaluating the exact affine formula `gt.pixel_to_coord(col, row)`.
3. **Branch Mispredictions & Stateful Cursor Overhead:**
   The binary search loop (`search_prefix`) introduced unpredictable data-dependent branches at every hexagon boundary, stalling out-of-order CPU pipelines and preventing LLVM from auto-vectorizing the coordinate loop.

---

## Phase 3: Continental Scale & Hardware Saturation (`v0.3.0` / Options 15–25)

When testing scaled from 257-Megapixel regional rasters (Hawaii `CFL_HI.tif`, 59 MB) to 15.8–18.2 Billion-pixel continental rasters (`BP_CONUS.tif`, 24.4 GB, 101,538 chunks), new systems bottlenecks emerged that had nothing to do with H3 geometry.

### Lesson 2: At 100,000+ Chunks, Allocator Churn Eclipses Math (Option 25)
* **The Bottleneck:** Decompressing 101,538 strip chunks (each ~625 KB) or 69,866 tiles (each ~1 MB) caused worker threads to allocate and drop multi-megabyte `Vec<f32>` buffers tens of thousands of times per query. On macOS and Linux, buffers exceeding the thread-local allocator cache triggered continuous kernel `mmap`/`munmap`/`madvise` syscalls and page-table lock contention across cores.
* **The Fix (Commit `688d72c` & `2c9e179`):** Implemented `DecodingBufferPool` backed by a lock-free `crossbeam_deque::Injector<DecodingResult>` with bounded retention and retry-on-contention stealing. Buffers are allocated once and recycled across the lifetime of the scan.
* **Impact:** Delivered an immediate **+8.3% to +9.7% end-to-end speedup** and eliminated kernel system-time spikes.

### Lesson 3: Single-Hop Ring Buffers Beat Collector Threads
* **The Bottleneck:** Early async prefetching used worker threads feeding an intermediate OS collector thread via dual MPSC channels to reorder chunks by latitude. The collector thread became a scheduling bottleneck, causing context-switch jitter.
* **The Fix:** Replaced with `OrderedPrefetchQueue<T>`, a single-hop bounded ring buffer where background decompression workers deposit decoded chunks directly into their sequence slot and wake the consumer without an intermediate thread.

### Lesson 4: DuckDB Worker Starvation & Multi-Batch Refills
* **The Bottleneck:** In DuckDB's parallel table function (`init_local`), all DuckDB execution threads competed for a single `Mutex<MultiScanHorizonStreamer>` every 2,048 rows (one DuckDB `DataChunk`). On 8–16 cores, threads spent most of their time blocked on the mutex.
* **The Fix (Commit `83b1415`):** Added a `ready_batches: Mutex<VecDeque<Vec<Record>>>` queue with **8,192-row coordinated refills** and thread-local `[u8; 16]` hex formatting buffers (`RasterH3LocalData`). One thread refills four chunks at a time while peer threads format and emit DuckDB vectors in parallel without holding the streamer lock.

### Lesson 5: Custom SIMD Decompression & Byte-Plane Predictors
* Standard `flate2` (miniz_oxide) and generic LZW decoders became CPU bottlenecks on compressed COGs.
* **The Fix (Commits `0a9ca30`, `70c9c8a`, `c4e4208`):**
  - Integrated `libdeflater` for whole-chunk SIMD DEFLATE decompression.
  - Built a zero-allocation LZW decoder writing directly into pre-allocated slice memory.
  - Implemented explicit **ARM NEON (`aarch64`) and x86 SIMD vectorization** for **TIFF Predictor 2** (prefix-sum horizontal differencing) and **TIFF Predictor 3** (4-way byte-plane de-interleaving and prefix-sum reconstruction for IEEE-754 floats).

### Lesson 6: Single-Pass Multi-Resolution Fusion
* **The Fix (Commit `d299777`):** Instead of reading and decompressing a 24 GB raster three times to build H3 Resolutions 7, 8, and 9, `MultiScanHorizonStreamer` transforms each pixel coordinate **once** and steps across the minimum common sub-span ($\text{step\_end} = \min_i(\text{span\_ends}[i])$), updating all target resolution accumulators in a single pass (**1.31× faster** than separate passes).

---

## Phase 4: The Geodetic & Concurrency Audit (`Oct 2026`)

In October 2026, a comprehensive geodetic, concurrency, and resource audit tested every assumption in the engine against PROJ 9.5/9.8 reference points, rotated/sheared affine transforms, antimeridian crossings, and strict memory limits.

### Lesson 7: Stripping Out Lookahead Made the Engine Both Exact and Faster
In commit `d6a92d2` (*"Refactor exact H3 indexing and budgets"*), the binary-search lookahead cursor (`H3ScanlineLookahead`) and incremental longitude stepping were completely removed in favor of **stateless, exact per-pixel indexing from absolute affine coordinates** combined with sequential span discovery (`as_chunks` loops).

When re-benchmarked on the 257-Megapixel Hawaii dataset (`CFL_HI.tif`, Apple M1 Pro, release build, median of 3–8 runs — commit `3eff849`):

| Benchmark Case | With Lookahead (`02ff37c`) | Exact Sequential Indexing (`3eff849`) | Result |
| :--- | ---: | ---: | :---: |
| **Continuous, center, Res 8** | 3.44 s | **3.19 s** | **7% faster** |
| **Continuous, center, Res 6 + 8 + 10** | 11.78 s | **10.39 s** | **12% faster** |
| **Continuous, RGSS 4-point, Res 8** | 9.78 s | **9.53 s** | **3% faster** |
| **Categorical, center, Res 8** | 22.77 s | **21.81 s** | **4% faster** |

On CONUS (`BP_CONUS.tif`, Albers EPSG:5070), removing lookahead and pairing exact indexing with Option 25 buffer pooling cut runtime from the lookahead-era **35–40 minutes** down to **15.1–17.8 minutes (~2× faster)** while guaranteeing 100% exact per-pixel cell assignment.

### Lesson 8: The Myth of the "15 MB Flat Memory" vs. Certified Eviction & Spilling
* **The Flaw:** Early documentation claimed active memory was strictly `< 15 MB` because scanlines move North-to-South. On conic projections (like CONUS Albers `EPSG:5070` where lines of latitude curve deeply across a 4,500 km strip), rotated grids, or uncertified custom PROJ strings, a pixel on row $r + 500$ near the eastern/western edge can have a higher latitude than a pixel on row $r$ near the central meridian ($-96^\circ$). Evicting based solely on row latitude silently split hexagons into duplicate partial records!
* **The Fix (Commits `cb6abd2`, `d6a92d2`, `a05ae4b`, `b00a417`):**
  1. **Certified Latitude Envelopes:** A cell is evicted *only* when its certified south-latitude bound strictly exceeds the maximum certified north-latitude bound of all remaining chunks (`eviction_north_bound`). Analytical bounds are mathematically certified for WGS84, Web Mercator, Albers, Lambert Conformal Conic, Polar Stereographic, EASE-Grid 2.0, and Transverse Mercator/UTM (including cone-apex and pole containment checks).
  2. **Budgeted External Disk Spilling (`SpillRuns`):** When curved projections or huge continental horizons accumulate more active cells than `aggregation_budget_bytes` (default 64 MiB), the engine flushes sorted partial runs to temporary disk files and performs an external $k$-way merge at EOF.
  3. **Three Independent Memory Budgets (`a5757e0`):** Separated `aggregation_budget_bytes` (64 MiB), `decode_budget_bytes` (256 MiB across queued, in-flight, and pooled chunks), and `compaction_budget_bytes` (bounding pending parent/child trees in `HierarchicalCompactor`).

### Lesson 9: The H3 Low-Bit Sharding Trap (`SplitMix64`)
* **The Bug (Commits `5992406`, `791b4bd`):** To reduce lock contention, resolution maps were partitioned into 32 shards (`ShardedResolutionMap`). Initially, shard selection used `h3_index & 31` or standard `FxHash`. However, in the H3 bit layout, **every unused finer resolution slot (3 bits per resolution up to 15) is filled with `111_2`**. For any H3 resolution $\le 13$, the lowest 6+ bits are identical (`0b111111...`) across **every single hexagon on Earth**!
* **Impact:** All hexagons at Resolutions 0–13 collapsed into a single shard (Shard 31), leaving 31 of 32 shards completely empty and causing severe hash collisions.
* **The Fix:** Replaced the shard selector and map hasher with a `SplitMix64` finalizer (`CellIdBuildHasher`) that mixes all 64 bits (including base cell and high-order face/IJK digits) down to the low bits, restoring uniform 32-way distribution and $O(1)$ shard byte accounting (`067d742`).

### Lesson 10: Rayon `pool.install()` Reentrancy Trap
* **The Bug:** To avoid deadlocks when called inside an existing Rayon thread, the controller checked `if rayon::current_thread_index().is_some()` and fell back to serial iteration. Consequently, any user or benchmark invoking dggs_stream inside `pool.install(|| ...)` silently ran **single-threaded on 1 core** regardless of pool size!
* **The Fix (Commit `2caf9d0`):** Replaced global/caller pool reliance with `shared_aggregation_pool(threads)`—a dedicated, weak-referenced pool registry (`OnceLock<Mutex<HashMap<usize, Weak<ThreadPool>>>>`) that guarantees true multi-core execution without starving or deadlocking caller thread pools.

### Lesson 11: Geodetic Rigor — Units, Prime Meridians, Datums & Mosaic Footprints
* **CRS Fast-Path Validation (`1d38204`, `ddd55d9`, `b00a417`):** Fast analytical paths previously matched `+proj=aea` or `+proj=longlat` without checking unit overrides (`+units=us-ft`), prime meridians (`+pm=paris`), or datum shifts (`+towgs84`). The parser now tokenizes and validates every parameter, applies 7-parameter Helmert datum shifts (`+towgs84` and national grids like `EPSG:27700` OSGB36 and `EPSG:28992` Amersfoort), converts geographic degrees to radians before `proj4rs` fallback, and reads Transverse Mercator scale from GeoKey `3092` (`ProjScaleAtNatOriginGeoKey`) rather than `3076`.
* **Mosaic Footprint vs. Bounding Box (`2caf9d0`, `0aa8d13`):** In multi-file mosaics, a rotated or diamond-shaped tile's axis-aligned WGS84 bounding box is much larger than its actual valid pixel footprint. Using bounding boxes for `First` or `Cutline` ownership falsely suppressed valid pixels from neighboring tiles. Ownership now verifies actual inverse-affine footprint membership and handles antimeridian-crossing ($\pm 180^\circ$) bounding boxes consistently across SQL and native paths.

---

## Phase 5: Multi-Engine Workspace & Continental Benchmarks (`v0.4.0`)

In commit `0fd67df`, the monolithic repository was split into a modular 6-crate workspace:
* [`crates/dggs-stream-core`](../crates/dggs-stream-core): Pure-Rust streaming engine, CRS transformers, SIMD decoders, GeoParquet & PMTiles writers.
* [`crates/dggs-stream-duckdb`](../crates/dggs-stream-duckdb): Loadable DuckDB extension via stable C-API (`C_STRUCT` ABI).
* [`crates/dggs-stream-python`](../crates/dggs-stream-python): `ctypes` C-ABI library exposing zero-copy Arrow PyCapsule streams (`__arrow_c_stream__`) and Polars IO plugins (`register_io_source`).
* [`crates/dggs-stream-cli`](../crates/dggs-stream-cli): Standalone CLI for GeoParquet, PMTiles, Arrow IPC, and ClickHouse `JSONEachRow` streaming.
* [`crates/dggs-stream-sedona`](../crates/dggs-stream-sedona): Apache DataFusion / SedonaDB adapter (`TableProvider`s, table functions and scalar UDFs), with the engine-neutral `scan` layer that was the `dggs-stream-datafusion` crate.
* [`crates/dggs-stream-pg`](../crates/dggs-stream-pg): PostgreSQL C-ABI extension (`pg_tle` / native SRF).

### CONUS Level 9 Multi-Engine Benchmark (Measured October 2026)

To validate the culmination of Phases 1–5 at full continental scale, we benchmarked converting the two USFS CONUS Wildfire Burn Probability rasters into H3 Resolution 9 Parquet files (~74.44 million hexagons) across **CLI**, **Polars 2.0.0**, and **DuckDB v1.5.5** on macOS Apple Silicon (release profile, profiled via Darwin kernel `/usr/bin/time -l`):

1. **`data/BP_CONUS.tif` (24.4 GB):** Native NAD83 / Conus Albers (`EPSG:5070`), $156,335 \times 101,538$ pixels (**15.87 billion pixels**), $156,335 \times 1$ strip chunks (101,538 chunks).
2. **`data/BP_CONUS_wgs84_tiled.tif` (21.0 GB):** Reprojected WGS84 (`EPSG:4326`), $197,514 \times 92,269$ pixels (**18.22 billion pixels**), $512 \times 512$ tiled COG (69,866 chunks).

#### 1. Native Projected Raster: `BP_CONUS.tif` (Albers EPSG:5070, 24.4 GB, 15.87B pixels)

| Metric | CLI Engine (`dggs-stream parquet`) | Polars 2.0.0 (`scan_raster().sink_parquet()`) | DuckDB v1.5.5 (`COPY ... TO PARQUET`) |
| :--- | :--- | :--- | :--- |
| **Output Columns** | `h3_index`, `min_value`, `max_value`, `avg_value`, `sum_value`, `pixel_count`, `geometry` (WKB) | `h3_index`, `min`, `max`, `mean` | `h3_index`, `min`, `max`, `mean` |
| **H3 Row Count** | **74,440,878** | **74,440,878** | **74,440,878** |
| **Output File Size** | **6.2 GB** (GeoParquet 1.1) | **960 MB** (~12.9 B/row) | **1.4 GB** (~18.8 B/row) |
| **Wall-Clock Time** | **1,009.92 s** (~16.8 min) | **908.05 s** (~15.1 min) *(Fastest)* | **1,067.35 s** (~17.8 min) |
| **User / Sys CPU Time** | 4,399.34 s / 605.04 s | 4,333.14 s / 608.21 s | 5,557.49 s / 738.65 s |
| **Sustained Throughput** | 15.72 Mpix/s (~73,700 hex/s) | **17.48 Mpix/s** (~82,000 hex/s) | 14.87 Mpix/s (~69,700 hex/s) |
| **Peak RSS (Memory)** | **1,918.9 MB** (~1.87 GiB) | **2,458.6 MB** (~2.40 GiB) | **4,092.0 MB** (~4.00 GiB) |
| **Peak OS Footprint** | 94.2 MB | 122.0 MB | 98.4 MB |

#### 2. Tiled WGS84 Raster: `BP_CONUS_wgs84_tiled.tif` (WGS84 EPSG:4326, 21.0 GB, 18.22B pixels)

| Metric | CLI Engine (`dggs-stream parquet`) | Polars 2.0.0 (`scan_raster().sink_parquet()`) | DuckDB v1.5.5 (`COPY ... TO PARQUET`) |
| :--- | :--- | :--- | :--- |
| **Output Columns** | `h3_index`, `min_value`, `max_value`, `avg_value`, `sum_value`, `pixel_count`, `geometry` (WKB) | `h3_index`, `min`, `max`, `mean` | `h3_index`, `min`, `max`, `mean` |
| **H3 Row Count** | **74,441,152** | **74,441,152** | **74,441,152** |
| **Output File Size** | **6.2 GB** (GeoParquet 1.1) | **987 MB** (~13.3 B/row) | **1.5 GB** (~20.1 B/row) |
| **Wall-Clock Time** | **596.53 s** (~9.9 min) | **532.40 s** (~8.9 min) | **517.87 s** (~8.6 min) *(Fastest)* |
| **User / Sys CPU Time** | 2,803.40 s / 405.91 s | 2,794.64 s / 410.49 s | 2,739.90 s / 391.05 s |
| **Sustained Throughput** | 30.55 Mpix/s (~124,800 hex/s) | 34.23 Mpix/s (~139,800 hex/s) | **35.19 Mpix/s** (~143,750 hex/s) |
| **Peak RSS (Memory)** | **2,264.6 MB** (~2.21 GiB) | **4,239.8 MB** (~4.14 GiB) | **4,154.8 MB** (~4.06 GiB) |
| **Peak OS Footprint** | 110.9 MB | 156.5 MB | 133.9 MB |

#### 3. Cross-Engine Numerical Parity
All three engines produced bit-identical cell counts and identical floating-point aggregation statistics across the 74.44 million cells:
* **Albers (`BP_CONUS.tif`):** `rows = 74,440,878`, `min = 0.0`, `max = 0.1351630985736847`, `avg = 0.0030984747703537`
* **WGS84 (`BP_CONUS_wgs84_tiled.tif`):** `rows = 74,441,152`, `min = 0.0`, `max = 0.1351628750562668`, `avg = 0.0030984656577561`

---

## Phase 6: Correctness Contracts & Release Gates (`v0.5.0`, October 28, 2026)

`v0.5.0` shipped the corrected roadmap work from the post-`v0.4.0` plan below and turned several silent behaviours into explicit contracts.

### Lesson 12: A Faster Kernel That Moves Pixels Is Not an Optimization
The first `P0` + `P1` branch (`4a48ba6`) measured up to **2.5× faster** on Hawaii, but its endpoint stride probing assumed that a run with equal endpoints is one cell. Short scanlines can re-enter a cell (`A, A, B, A, A`), so the probing was removed in `c8aa1de`. The shipped version (`1daa33e`, PR #47) keeps the Snyder/Chebyshev authalic series and row-invariant hoisting, indexes every valid sample at every resolution, and still runs **1.19×–1.26× faster** on Albers. An independent reference test (`core/exact_cell_assignment.rs`) now indexes every sample directly with `h3o` and must match the engine cell for cell. The measurements are in *Measured Results* under the roadmap below.

### Lesson 13: Every Dropped Sample Must Be Counted
Before `v0.5.0`, a sample whose coordinate transform failed, or produced a latitude/longitude outside the valid range, was silently skipped. The streamers now count these (`transform_failures()`), every engine reports the count (a DuckDB summary column, a PostgreSQL `WARNING`, a Python `RuntimeWarning`, a CLI stderr line), and `strict_transforms` fails the scan on the first one (PRs #58, #61, #65).

### Lesson 14: Raster Metadata Is Part of the Value
GDAL band `SCALE`/`OFFSET` calibration (PR #55) now applies `stored * scale + offset` before statistics, quantiles and spectral indices, while NoData still matches stored values. Pixels with a zero `ExtraSamples` alpha are excluded. Both were previously ignored, so calibrated products such as reflectance or temperature were aggregated in raw counts.

### Lesson 15: Release Gates Belong in CI, Not in a Checklist
PRs #42 and #70 added CI gates for lint (strict Clippy and rustdoc), MSRV `1.94`, cargo-deny, package and version consistency (`scripts/check_versions.py`), wheel smoke tests, fuzzing (WKB/EWKB, GeoTIFF metadata, chunk predictors) and scoped Miri checks. Releases also ship SHA-256 checksums and build attestations. A tag can no longer produce a release that has not passed them.

---

## Phase 7: DuckDB 2.0 & the SedonaDB Adapter (`v0.6.0`, cut at `f922c78`, November 3, 2026)

**Release boundary:** `v0.6.0` is everything merged to `main` up to and including PR #72 (`f922c78`). From there, `main` moved to partitioned scans; every PR after that point belongs to `v0.7.0`.

| PR | Change |
| :--- | :--- |
| #73 | DataFusion `Bbox` pushdown made result-preserving |
| #71 | Memory benchmark suite (7 scenarios, each in its own process) |
| #75 | DuckDB 2.0 extension signing and custom repository manifests |
| #77 | Second DuckDB build on the stable v1.5.6 C extension API |
| #48 | Multi-resolution indexing through `h3o::LatLngIndexer` |
| #72 | `dggs-stream-sedona`: DataFusion 54 / SedonaDB adapter |

### Lesson 16: Ship Two ABIs Instead of Choosing One
The v1.2.0 C extension API still covers DuckDB 1.2 through 1.5, but features like native `GEOMETRY`, `COPY ... TO (FORMAT pmtiles)`, session settings (`dggs_stream_fetch_workers`, `dggs_stream_decode_budget_mb`, `dggs_stream_workers`) and reads through DuckDB's own file system (`dggs_stream_use_duckdb_fs`, so `CREATE SECRET` credentials work for `s3://`, `gs://`, `azure://`) need the v1.5.6 API. Release bundles now carry both trees (`v1.2.0/<platform>` and `v2.0.0/<platform>`). Signing (`package_extension --signing-key`) and a generated `.well-known/duckdb-extension-repo.json` let users install a signed build through `CREATE EXTENSION REPOSITORY` with signature checks on, and CI verifies that unsigned and wrong-key builds are rejected.

### Lesson 17: Pushdown Must Be a Superset, Never a Clip
DataFusion `Bbox` pushdown originally clipped pixels to the box, so a cell straddling the edge lost the pixels outside it and its `mean` changed depending on the query's `WHERE` clause (PR #73). The pushed box is now widened by more than the largest cell diameter at the coarsest resolution, so the scan returns an `Inexact` superset with unchanged statistics, and a box that misses every tile scans empty instead of failing. The same rule governs the SedonaDB adapter's `ST_Intersects` / `ST_DWithin` pushdown.

### Lesson 18: Match the Host's Dependency Pins Exactly
`dggs-stream-sedona` pins DataFusion `=54.1.0` and arrow `58` to match SedonaDB, so its `TableProvider`, table functions and UDFs register into a plain `SessionContext` or SedonaDB's `SedonaContext::ctx`. It is a separate workspace, so these pins add nothing to the root `Cargo.lock`. Geometry columns are `geoarrow.wkb` in `OGC:CRS84`, so Sedona's `ST_*` functions accept them without conversion. Python bindings implement SedonaDB's `__sedonadb_table_provider__` protocol and export the scalar UDFs as `sedonadb_scalar_kernel` capsules.

### Lesson 19: Share Work Across Resolutions Upstream
Multi-resolution scans indexed each sample once per resolution, repeating H3's resolution-independent face projection. PR #48 added `LatLngIndexer` to `h3o` upstream (released in `h3o 0.11.1`) and reuses the last cell per resolution while consecutive samples stay in the same face `IJK` cell. Cells are identical. The project temporarily depended on a git fork, then on upstream `master`, and dropped the patch once the release shipped, so `cargo package -p dggs-stream-core` verifies against crates.io again.

---

## Phase 8: Partitioned Scans & Merge Scaling (`v0.7.0`, November 3–6, 2026)

| PR | Change |
| :--- | :--- |
| #78 | Core and Python partitioned scans (`plan_partitions`, `PartialCell`, `PartialMerger`) |
| #79 | Spark demo with SedonaDB partitioned scans |
| #66 | `worker_scaling` benchmark and the decision not to parallelise the merge |
| #80 | Partitioned scans in DuckDB, DataFusion and SedonaDB SQL |
| #81 | E2E tests build each cdylib at most once per test process |
| #82 | Horizon eviction keys computed in the parallel workers |
| #84 | CLI `plan` / `ipc --partition` / `merge` |
| #85 | Horizon batches sized by pixels |
| #87 | Python scan options, quantiles, remap, filters and Polars predicate pushdown; SedonaDB `COPY ... TO '*.pmtiles'`; CLI and Python `parquet_to_pmtiles` |
| #89, #90 | WKT/GeoKey datum shifts rejected; calibration overflow filtered consistently |
| #91 | Reliability-weighted sample variance for fractional weights |
| #92 | Five audit fixes: MVT `h3_hex`, `remap` panics, deflate short fills, non-`Range` servers, planar TIFFs |
| #93, #95 | Compacted scans and residual filters no longer receive pushed predicates or premature limits |
| #94 (merge before tagging) | Remote HTTP reads pinned to a strong ETag (`If-Match`) |

### Lesson 20: Split Work at the Chunk Grid; Merge Only the Edges
A partition is a rectangle of the chunk grid plus a fingerprint of the mosaic (including CRS and bbox), built from metadata alone, so no chunk is read twice. Cells entirely inside a partition are final when it ends. Cells that another partition may also reach are emitted as unfiltered `PartialCell`s in the lossless spill format, and `PartialMerger` combines them and then applies the filters. Results match a single scan for tiled and striped rasters, geographic and projected CRSs, every mosaic overlap rule, quantiles, categorical data and spilling. The same protocol is exposed everywhere: Python (`plan_partitions`, `partition=`, `merge_partials`, including Spark-typed rows), DuckDB (`h3_raster_plan_partitions`, `partition :=`, `h3_merge_partials`), DataFusion/SedonaDB, and the CLI, whose `DGGSPRT1` headers let `merge` refuse an incomplete, repeated or mismatched set of partition files before writing anything.

### Lesson 21: The Serial Merge Was Slow Because of One Function
The `worker_scaling` benchmark (PR #66, [`docs/worker-scaling.md`](worker-scaling.md)) showed that at resolution 11 the serial merge took **72% of wall time** at 4 workers. Instead of parallelising the merge, profiling found its main cost was computing each new cell's eviction latitude (`compute_h3_cell_south_lat`, ~584 ns per cell). Moving that computation into the parallel workers (PR #82) cut the merge from **12.1 s to 2.0 s** and the stream from **18.0 s to 10.6 s**, with identical keys and output.

### Lesson 22: Size Batches by Pixels, Not Chunks
Horizon batches were `aggregation_workers × 2` chunks. With large strips or tiles, each extra worker added whole chunks of cells to the horizon map, so a three-resolution run spilled even with a 2 GiB budget, and adding workers increased peak memory. Sizing batches by pixels (about two waves of worker windows, at least one chunk; PR #85) removed that spill (**1.5× faster** at 4 workers) and kept resolution 9 with quantiles in memory under the 64 MiB default (**2.1× faster** at 4 workers). Peak horizon-map memory no longer grows with the worker count.

### Lesson 23: Distributed Reads Need a Snapshot
Long scans, and partitioned workers that read the same remote object over minutes, are exposed to object replacement: a same-size replacement of that object could mix cached metadata with another version's pixels. With PR #94, built-in HTTP reads pin the first strong ETag per URL and send `If-Match` on every later range request; a changed or missing validator, or HTTP 412, fails the read. Sources without strong ETags still work, without a snapshot guarantee.

### Lesson 24: Reject Metadata You Cannot Honour
Two more silent fallbacks became errors. A `band` the raster does not have was clamped to the last band, so `band := 5` on RGBA aggregated alpha; it now fails when the stream opens. A WKT `TOWGS84[...]` or GeoKey `2062` datum shift that the CRS parser could not carry was dropped; a nonzero shift now yields no CRS (all-zero shifts are still accepted). Calibrated or spectral values that overflow to non-finite numbers are excluded identically by the per-sample, span and quantile paths. A code audit (PR #92) found the same pattern in the decoders: a deflate chunk that decompressed short kept stale bytes from a recycled buffer, and planar multi-band TIFFs were decoded as interleaved. Both now fail when detected.

### Lesson 25: Fractional Weights Need a Weighted Estimator
Super-sampling and bbox clipping give samples fractional weights, but `stddev` divided `M2` by `W - 1`. Two pixels of 100 and 200 weighted 0.4 and 0.6 have `W = 1`, so the reported spread was 0. PR #91 switched to the reliability-weighted estimate `M2 / (W - sum(w_i^2) / W)`, which equals the old result when every weight is 1, and counts each pixel once per cell, so a pixel's influence no longer depends on how many sample points it has. The extra `sum_w2` state travels through spills and partial states (the partial-state encoding moved to version 2), so partitioned scans stay exact.

### Lesson 26: Compaction Changes Which Rows a Filter Sees
A compacted scan filters input cells, but a user's `WHERE resolution = 7` or `count >= 150` refers to the compacted parents. Treating those predicates as exact returned no rows where filtering the output returned 27. Compacted scans now leave predicates to the engine (PR #93), and no provider pushes a `LIMIT` below a filter it cannot evaluate exactly (PR #95), since the limit could stop the scan before enough rows pass the filter.

---

## Phase 9: A Grid-Neutral Engine & Explicit Transfer Modes (`v0.8.0`)

Released as `v0.8.0` on December 2, 2026. It changes what the engine is: the "H3" in `dggs_stream` now names the default grid, not the only one.

| PR | Change |
| :--- | :--- |
| #99 | Worker windows sized from the accumulator's bytes per sample |
| #100 | Row-keyed eviction for single-projection Albers rasters |
| #101 | Kernel windows pipelined with in-order merging instead of waves |
| #108, #134 | Credentials scoped per host; redirects followed with per-hop credentials |
| #117, #120 | Decoded partial states validated; remote block cache bounded |
| #143 | Hardware FMA kernels chosen at run time on x86-64 |
| #144 | `dggs-stream-datafusion` folded into `dggs-stream-sedona` |
| #148, #151 | A5, S2 and HEALPix grids |
| #153 | Every grid in every engine (`GridSpec`), auto resolution, NoData policy, transfer modes, histograms, runtime profile |

### Lesson 27: Describe Each Grid Once, and Let Every Stage Read the Description
H3, A5, S2 and HEALPix are now available in every engine: the CLI, DuckDB, Python/Polars, DataFusion/SedonaDB and PostgreSQL. The output columns are `{grid}_index` and `{grid}_hex` everywhere. Pipeline stages no longer match on grid variants. Each grid's properties and invariants live in one table, `GridSpec` (`GridKind::spec()`): resolution range, base cells, aperture, whether cells are equal-area, the edge model for latitude bounds, the pole model, row-space eviction support, PMTiles zoom model, cell-radius bound, polygon-fill engine and Parquet annotation. Adding a grid now means filling in a row, not finding every `match`. Two smaller lessons came with it:
* **A cell id's 64 bits do not always fit a signed column.** S2 ids on faces 4 and 5, and half of A5's, have the top bit set. PostgreSQL keeps them as `bigint`, the signed reading of the same bits, which is lossless; the hex text is always the unsigned id.
* **Grid libraries carry their own shortcuts.** The `a5` crate's last-cell shortcut returned whichever polar cell had been looked up previously for any point within about 1e-5° of a pole, sometimes a cell at the opposite pole. Within 0.001° of a pole, A5 cells are now indexed without it.

### Lesson 28: How Pixels Map onto Cells Is a Choice, Not a Constant
Every earlier phase assumed many pixels per cell, each pixel assigned to the cell containing its centre (or its sub-pixel samples). That assumption is wrong when cells are finer than pixels, and biased when a statistic must conserve a total. `transfer` now makes the rule explicit, independently of the grid:
* `assign_centers` (the default) is the existing single-pass kernel, unchanged.
* `interpolate` gives each cell whose centre lies on the raster the value interpolated there (`nearest`, `bilinear`, `bicubic`, `lanczos`), for cells finer than the pixels.
* `overlay` weights each pixel by the exact fraction of it that the cell overlaps; `mass_preserve` normalises those weights so `sum` adds up to the raster's total.

`overlay` and `interpolate` walk the raster in bands of rows and hold one band plus the cells open across band edges, so they keep a bounded-memory profile, though not the single-pass kernel's. `auto` resolution picks the resolution whose mean cell area is closest to the raster's ground pixel area, measured at the raster's centre. Per-cell histograms (`HistogramSpec`) stream through the categorical kernel with bin indices as classes, and `nodata_policy := 'emit'` returns cells that have no valid sample, which the default omits.

### Lesson 29: Key Eviction by the Scan's Own Order, Not by Geography
Latitude is the natural eviction key for north-up rasters, but Albers rows curve across parallels: on a CONUS raster in `EPSG:5070`, cells near the east and west edges waited thousands of rows under a latitude rule, overflowed the map budget and spilled. Spilling also stopped eviction for the rest of the scan. When every tile uses the same Albers projection, cells are now keyed by **raster row** (`multi_horizon::eviction_space`): a cell leaves once the scan passes a certified upper bound of the rows its points project to (derivation in [`engineering.md`](engineering.md#1-southernmost-scan-line-horizon-eviction)). On `BP_CONUS.tif` with 5-point sampling at resolution 9 and the default budget, nothing spills any more, and wall time drops from 39.0 to 36.6 minutes. A latitude bound is still tracked for each held cell, because the tilers and compaction need one. The general lesson, which the future inputs below rely on, is that the eviction rule only needs a monotone key in which chunk bounds can be certified. Latitude is one such key; raster rows, scanlines and event time are others.

### Lesson 30: Measure What the Portable Build Costs Before Tuning the Math
Two scheduling changes and one build change account for most of this phase's speed:
* **Pipelined windows instead of waves.** Each wave of kernel windows used to wait for its slowest window, and workers idled during the serial merge. Windows now go to long-lived workers that take the next job as soon as they finish. The calling thread merges finished map sets strictly in window order, so output does not depend on timing (a run matches the serial run of the same windows bit for bit). Eviction keys for new cells are extra worker jobs.
* **Worker windows sized from the accumulator.** Continuous streams without quantiles size windows by `inline_worker_bytes_per_sample::<ContinuousAccumulator>()` (260 B per sample and resolution) instead of a flat 1 KiB. With 5-point sampling at resolution 9 on `BP_CONUS.tif`, system CPU (Rayon workers sleeping and waking between tiny waves) drops by about 62%, and wall time from 39.0 to 36.0 minutes.
* **Hardware FMA chosen at run time.** h3o's indexing math calls `f64::mul_add`, which a portable x86-64 build compiles to a software routine. That routine cost 11–16% of all instructions in the streaming benchmarks. On CPUs with FMA, the continuous and categorical kernels now run a second copy compiled with hardware fused multiply-add. The output is unchanged bit for bit, because both forms are correctly rounded. On a 4-core Xeon, the criterion `streaming` benchmarks run 13–28% faster, and `worker_scaling` streams 16–28% faster at resolutions 7 and 9.

### Lesson 31: A URL from SQL Is Untrusted Input
Any URL passed to a scan, including one typed into SQL, used to receive `DGGS_STREAM_AUTH_TOKEN` and `AWS_SESSION_TOKEN` from the environment. And because the HTTP client stripped only `Authorization` and `Cookie` on redirects, an S3 session token could follow a redirect to another host, even over plain `http://`. Credentials are now scoped to each URL: `DGGS_STREAM_AUTH_TOKEN` goes only to hosts in `DGGS_STREAM_AUTH_HOSTS`, `AWS_SESSION_TOKEN` only to S3 endpoints, and neither over plain HTTP except to loopback. Redirects are followed by `dggs_stream` itself, so each hop gets only the credentials its own URL is entitled to. The remote block cache is now bounded (64 MiB, LRU), and decoding a partial state or spill run rejects states no accumulator could have produced.

---

## Since `v0.8.0`: One Interface for Every Binding (unreleased)

`v0.8.0` made every grid available in every engine, but each binding still spelled the same scan its own way: DuckDB picked the kind of raster by function name (`h3_raster_continuous_aggregate` or `h3_raster_categorical_aggregate`) and the grid by prefix, while Python took `categorical=True` and `grid=`. Several options had different names on the two sides (`formula` and `spectral_formula`), or existed on only one. This work, listed under `[Unreleased]` in the [changelog](../CHANGELOG.md), makes DuckDB and Python one interface.

| PR | Change |
| :--- | :--- |
| #328 | `raster_to_cells` in DuckDB and Python; `kind` (`'continuous'`, `'categorical'`, `'auto'`) in both; grid-generic DuckDB scalars named like the Python helpers |
| #329 | Shared scan-option catalogue (`dggs_stream_core::scan_options`) with parity tests on both sides |
| #330 | DuckDB examples use `resolution :=`; `chunk_size` deprecated |

### Lesson 32: Put the Shared Contract in Core, and Test Each Binding Against It
`raster_to_cells(path, resolution := ..., grid := ..., kind := ...)` now names one scan in DuckDB and in Python. The grid and the kind are options, not part of the function name, and the per-grid, per-kind functions stay as shorthands that return the same rows. The pieces both sides must agree on live in core, not in either binding:
* **`kind` is a decision core makes.** `dggs_stream_core::kind::infer_kind` reads `'auto'` from the raster header: float samples or a GDAL scale/offset mean measurements, a colour palette means class codes. A plain integer raster could be either, so `'auto'` refuses it and asks for a kind rather than guessing. With the kind known, `check_options_for` refuses options that only the other kind reads (`remap` on a continuous scan, `quantiles` on a categorical one). Before, such options were silently ignored, against golden rule 7.
* **The option names are a list in core.** `scan_options` lists every option both bindings take and, with a reason, the few that only one has (Python's `columns` and `limit`, for example, which DuckDB expresses with `SELECT` and `LIMIT`). A DuckDB registration test and a pytest check each compare their binding's options with this list. Adding an option to one binding fails both suites until the other binding has it or the list explains why not. Name drift between two hand-maintained bindings is now a test failure instead of something a user finds.
* **Thin dispatch, not a third scan.** `raster_to_cells` registers the union of the continuous and categorical parameters, resolves the kind at bind time and hands off to the existing table implementations. They now share one `RasterTable` driver (`raster_table.rs`) for the DuckDB lifecycle, so the generic function adds no new FFI paths.

### Lesson 33: A Documented Example Is an API Claim; Run It
The SQL reference, the DuckDB guide and the README showed `h3_raster_continuous_aggregate('dem.tif', 8)`. DuckDB never accepted that call, because a table function registered through its C API cannot take an optional second positional parameter. The bind code had a positional fallback that no query could reach. In the same audit, `chunk_size` turned out to be parsed and never read, while a tuning tip still recommended it. The examples now use `resolution := 8`, the unreachable path is gone, and `chunk_size` is accepted but documented as ignored. Real-SQL tests now cover both behaviours: the positional form fails, and `chunk_size` changes nothing. PostgreSQL, DataFusion and SedonaDB do take the resolution positionally, so their examples are unchanged. The lesson is that an example in the documentation is a promise about the API, and only a test against the real engine keeps it true.

---

## Summary of Golden Engineering Rules

1. **Favor Branchless Sequential Loops Over Heuristic Skipping:** On modern superscalar CPUs, exact coordinate evaluation with register-level span accumulation beats branch-heavy binary search lookahead in both speed and geodetic correctness.
2. **Recycle Every Large Buffer:** In streaming pipelines processing tens of thousands of tiles, OS virtual memory syscalls (`mmap`/`madvise`) will dominate system CPU time unless decompression buffers are pooled and recycled.
3. **Never Trust Raw H3 Low Bits for Hashing:** Because H3 pads unused child resolutions with `111_2` bits, always pass H3 indices through a 64-bit avalanche finalizer (`SplitMix64`) before modulo/bitmask sharding.
4. **Certify Eviction Envelopes Mathematically:** Never assume pixel row order equals latitude order on projected or rotated grids; evict early only when certified by rigorous analytical bounds, and spill to disk when uncertified horizons exceed memory budgets.
5. **Push Column Projections All the Way to the Scan Kernel:** Skipping WKB polygon generation when only scalar statistics (`h3_index`, `min`, `max`, `mean`) are needed reduces output Parquet file sizes by **84% (6.2 GB → 960 MB)** and cuts total runtime by **~10–15%**.
6. **Physical Raster Layout Multiplies Throughput by 2×:** Converting striped projected GeoTIFFs into $512 \times 512$ tiled WGS84 COGs doubles end-to-end throughput (from ~17 Mpix/s to ~35 Mpix/s) by keeping active hexagon accumulators resident in L1/L2 cache and eliminating transcendental projection math.
7. **Count or Fail, Never Drop Silently:** Failed transforms, out-of-range bands and unsupported datum shifts must surface as a count, a warning or an error. A plausible-looking wrong answer is worse than a failed scan.
8. **Pushdown and Partitioning Must Not Change Answers:** Every pushed filter is a superset of the rows it replaces, and every partitioned scan merges to exactly the single-scan result. Test both against an unpruned, unpartitioned reference.
9. **Profile the Serial Section Before Parallelising It:** A serial stage that dominates wall time often has one expensive call inside it. Moving that call to the workers can be simpler, and just as effective, as parallelising the stage.
10. **Key Eviction by the Scan's Own Order:** A cell may leave memory once nothing still to be read can reach it. Express that bound in whatever order the scan actually advances (latitude, raster row, and later scanline or event time), and certify it there.
11. **Scope Credentials to the URL, Not the Process:** A library that accepts URLs from queries must decide per URL, and per redirect hop, which credentials it may send.
12. **Make Parity Between Bindings a Test:** Keep the contract that several bindings share (option names, which options each kind accepts) in one list in core, and check every binding against it, so a mismatch fails CI instead of reaching a user.

---

## Performance Roadmap (Post-`v0.7.0`)

The original post-`v0.4.0` roadmap was ranked from the CONUS Resolution 9 telemetry (`518s–596s` on WGS84, `908s–1,067s` on Albers) and an instruction-level reading of the `v0.4.0` hot paths. `v0.5.0` shipped its two inner-loop items, and `v0.7.0` measurements with the `worker_scaling` benchmark ([`docs/worker-scaling.md`](worker-scaling.md)) found costs that the list did not have. This section records what happened to each item, then ranks the open work.

### Status of the Post-`v0.4.0` Items

| Item | Optimization | Status | Result |
| :---: | :--- | :--- | :--- |
| **P0** | Snyder authalic series + `rho_sq` + row-hoisted `y_p` in `AlbersConicFast` | **Shipped** in `v0.5.0` (PR #47) | **1.19×–1.26×** on Albers (Hawaii); −20.3% user CPU on CONUS |
| **P1** | Endpoint-only stride probing | **Withdrawn** | Misassigns pixels on short cell re-entries (Lesson 12) |
| **P2** | Row-latitude hoisting for `Wgs84Identity` + single-point loop | **Shipped** in `v0.5.0` (PR #47) | **1.01×–1.03×** on WGS84 |
| **P3** | Parallel column encoding + `BYTE_STREAM_SPLIT` in CLI Parquet | Open | — |
| **P4** | Row-shared trigonometry in H3 indexing | Open; now needs an `h3o` API change | — |
| **P5** | Projected SoA eviction slabs (skip AoS `OutputBuffer`) | Open | — |
| — | Eviction keys computed in the parallel workers | **Shipped** in `v0.7.0` (PR #82) | Resolution 11 merge 12.1 s → 2.0 s; **1.7×** wall at 4 workers |
| — | Horizon batches sized by pixels | **Shipped** in `v0.7.0` (PR #85) | **1.5×** (multi-resolution, 2 GiB) and **2.1×** (quantiles, 64 MiB) at 4 workers |
| — | Partitioned scans | **Shipped** in `v0.7.0` (PRs #78, #80, #84) | No measurable CPU overhead (0.97×–1.02× total CPU) |
| — | Row-keyed eviction for single-projection Albers rasters | **Shipped** in `v0.8.0` (PR #100) | No spill on `BP_CONUS.tif` (5-point, r9, 64 MiB); 39.0 → 36.6 min |
| — | Pipelined kernel windows + accumulator-sized worker windows | **Shipped** in `v0.8.0` (PRs #99, #101) | −62% system CPU; 39.0 → 36.0 min on the same workload |
| — | Runtime-selected hardware FMA kernels (x86-64) | **Shipped** in `v0.8.0` (PR #143) | 13–28% faster `streaming` benchmarks; output bit-identical |

### Open Work, Ranked

| Rank | Item | Target Workload | Evidence / Expected Gain | Effort |
| :---: | :--- | :--- | :--- | :---: |
| **R1** | **Re-run the CONUS benchmark at `v0.7.0` on 8+ cores** | All engines | The continental numbers above predate `v0.5.0`; every later gain was measured on Hawaii or the 4-vCPU `worker_scaling` fixture | Low |
| **R2** | **Per-resolution budget shares weighted by expected cell count** | Fine (res ≥ 10) and multi-resolution scans | Under the 64 MiB default, resolution 11 spends **12.5 s of 16.9 s** spilling, and `res 7, 9, 11` spends 14.2 s of 20.2 s. Equal shares give coarse resolutions memory they cannot use | Medium |
| **P3** | **Parallel column encoding + `BYTE_STREAM_SPLIT` in CLI Parquet** | CLI Parquet export | CLI was 65–100 s slower than Polars/DuckDB on CONUS; **+10–15%** expected, smaller files with the compact schema | Medium (~150 LOC) |
| **P5** | **Projected SoA eviction slabs** | DuckDB / Polars / DataFusion | ~6 GB of AoS → SoA copies on CONUS; **+5%** speed, **−25%** peak RSS expected | Medium (~200 LOC) |
| **R3** | **Parallel merge, sharded by cell hash** | Fine resolutions at 8+ workers | Remaining merge is ~110–130 ns per new cell, **18.5%** of wall time at resolution 11 with 4 workers. Do it only if R1 shows it above 20% | Medium–High |
| **P4** | **Row-shared trigonometry in H3 indexing** | North-up `EPSG:4326` / `EPSG:3857` | **+8–12%** on indexing math, but the projection now runs inside `h3o::LatLngIndexer` | Medium + upstream |

#### R1. Refresh the Continental Baseline
* **Why first:** Every decision below depends on where time goes at full scale, on a machine with more cores than the 4-vCPU runs. The CONUS tables above were measured at `v0.4.0` (and the P0 + P2 branch); since then indexing, eviction, batching and spill behaviour have all changed. The only newer continental figures are the 5-point resolution 9 runs in Phase 9 (36.0–36.6 min), which use a different sampling mode from the tables above and are not comparable to them.
* **Use the runtime profile:** the `run_profile` telemetry added in `v0.8.0` (CLI `--profile`, Python `profile_raster`, DuckDB `profile := true`) splits wall and CPU time into `fetch`, `tiff_decode`, `kernel` (`crs_transform`, `grid_index`, `accumulate`), `horizon`, `spill`, `stall` and `serialize`. Record it for every run, and include one non-H3 grid so that the A5, S2 and HEALPix indexing costs are on record too.
* **What to record:** wall, user/sys CPU and peak RSS for CLI, Polars and DuckDB on both `BP_CONUS` rasters at resolution 9; plus `StreamProfile` merge, spill and `eviction_key_fallbacks`, and `worker_scaling` at 1/2/4/8/16 workers on the same machine. Add a partitioned run (`dggs-stream-cli plan` / `ipc --partition` / `merge`) to confirm partitioning stays free at continental scale.

#### R2. Weight Budget Shares by Expected Cell Count
* **Where:** `map_budget = aggregation_budget_bytes / num_res / 4` in [`crates/dggs-stream-core/src/aggregator/multi_horizon/controller/construct.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/controller/construct.rs) and the horizon maps that enforce it.
* **The bottleneck:** Each resolution's horizon map gets a quarter of the aggregation budget divided by the number of resolutions ([`engineering.md`](engineering.md)). A batch of resolution-11 cells on a 4096-pixel-wide, 64-row-strip raster needs ~53 MiB, but gets 16 MiB alone or ~5 MiB in a three-resolution run, while resolution 7 in the same run holds a few thousand cells. The fine resolution spills on every batch.
* **The fix:** Size each resolution's share from its expected cells per batch (batch pixels divided by pixels per cell, capped at batch pixels), so coarse resolutions give up memory they cannot use. Keep the total budget unchanged, and keep spilling as the fallback so the result is always correct.
* **Validate with:** the `worker_scaling` `res 11` and `res 7, 9, 11` workloads at 64 MiB, and the memory benchmark suite, which must show peak memory still within the budget.
* **Still open after Phase 9:** row-keyed Albers eviction removed the CONUS spill at resolution 9, but it shortens how long cells are held, not how many cells a fine-resolution batch creates. With four grids, the expected cell count per batch should come from `GridSpec` (aperture and mean cell area), not from H3 constants.

#### R3. Parallelise the Merge Only If It Still Dominates
* **Where:** the serial horizon merge in [`crates/dggs-stream-core/src/aggregator/multi_horizon/controller/pipeline.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/controller/pipeline.rs).
* **Status:** After PR #82 the merge is a hash insert and an eviction-heap push per new cell. The horizon map already has 32 shards, so a sharded merge is possible, but merge order also feeds the eviction heap and spill runs, both of which must stay deterministic.
* **Gate:** the `worker_scaling` decision rule: proceed only if the merge exceeds 20% of wall time on a common workload in R1's 8+ core runs.

#### Notes on P3–P5
* **P3** is unchanged in substance: the CLI writer still permutes and compresses columns on one writer thread, and only `h3_index` sets a non-default encoding (`DELTA_BINARY_PACKED`). Much of the 6.2 GB vs 960 MB gap is the geometry and extra columns of the full GeoParquet schema, so compare against the compact schema when measuring.
* **P4:** since `v0.6.0` the lat/lng → face projection happens inside `h3o::LatLngIndexer` (PR #48), which also shares it across resolutions. Reusing a row's `sin(lat)`/`cos(lat)` therefore needs `h3o` to accept precomputed values, which is an upstream change like the one that added `LatLngIndexer`. Re-measure before starting: the runtime FMA kernels (Phase 9) removed the software `mul_add` cost from the same h3o code path, so what P4 can still save is smaller than the estimate in its row, which was made before that change.
* **P5** is unchanged. Partitioned scans add a second record type (`PartialCell`) to `OutputBuffer`, so a columnar eviction path must cover partial rows too.

---

### Original Post-`v0.4.0` Analysis

The sections below are the original analysis of `P0`–`P5`, kept for reference. `P0` and `P2` describe what shipped in `v0.5.0`.

### Tier 1: High-Impact Inner-Loop Optimizations

#### 1. Replace Newton-Raphson + `.ln()` in `AlbersConicFast` with Snyder's Authalic Series & Eliminate Redundant `sqrt()` (`P0`, shipped in `v0.5.0`)
* **Where:** [`crates/dggs-stream-core/src/crs/transformer/albers.rs`](../crates/dggs-stream-core/src/crs/transformer/albers.rs) (`AlbersConicFast::transform_point`)
* **The Bottleneck:** On CONUS Albers (`EPSG:5070`), coordinate reprojection accounts for the entire ~400–550 second gap versus native WGS84. Currently, `AlbersConicFast::transform_point` executes:
  1. `let rho = (x_p * x_p + y_p * y_p).sqrt();` followed immediately by `rho * rho` (`rho` is never used unsquared).
  2. Two iterations of Newton-Raphson, invoking **6 transcendental functions per pixel** (`2× sin`, `2× cos`, `2× ln`) in addition to `atan2` and `asin`.
* **The Fix:**
  - Compute `rho_sq = x_p * x_p + y_p * y_p` directly, eliminating the hardware `fsqrt` instruction per pixel.
  - Replace the 2-iteration Newton-Raphson solver with a **4-term authalic latitude series** using ellipsoid constants prepared once per walker from an immutable projection borrow, evaluated via ordinary multiply/add Chebyshev/angle-doubling polynomials in $\sin\beta = q / q_p$ and $\cos\beta = \sqrt{1 - \sin^2\beta}$.
  - This removes the iterative `sin`, `cos`, and `ln` calls. Independent PROJ 9.5.1 forward-reference points verify inverse errors below **0.01 m**, including both signs of latitude through **89.9999°**, northern/southern parallels and false offsets. This is a tested range, not a uniform accuracy guarantee arbitrarily close to the poles, where inversion is ill-conditioned in floating point.

#### 2. Endpoint-Only Stride Probing (`P1`, withdrawn)
* **Where:** [`crates/dggs-stream-core/src/aggregator/multi_horizon/walker.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/walker.rs)
* **Correctness finding:** Short probes have the same re-entry problem as the retired binary-search lookahead. A five-pixel scanline can index as `A, A, B, A, A`, including at resolution 9; equal endpoints do not certify intermediate assignments. Convexity in gnomonic face space does not make a projected raster row a straight line in that space.
* **Boundary finding:** Bisecting a three-column probe also cannot infer an unchecked pixel's cell from the midpoint and endpoint. For `A, A, A, A, A, B, A, C, C`, the midpoint is `A` and the next probe agrees with the `C` endpoint, but skipping the unchecked `B` still misassigns it to `A`.
* **Current implementation:** Index every valid sample at every requested resolution, then batch only verified same-cell spans. Keep the Albers authalic series, row-invariant projection hoisting, and single-point loop specialization. Any future skipping requires a conservative geometric certificate, not endpoint equality.

#### 3. Extend Row-Invariant Latitude Hoisting to `Wgs84Identity` & Specialize the Single-Point `walk` Loop (`P2`, shipped in `v0.5.0`)
* **Where:** [`crates/dggs-stream-core/src/aggregator/multi_horizon/walker.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/walker.rs) (`SampleProjector` and `walk`)
* **The Bottleneck:**
  1. Before these changes, `SampleProjector` hoisted row-constant latitudes **only** for `WebMercatorFast`, leaving `Wgs84Identity` (`EPSG:4326`) to recompute them per pixel.
  2. Inside `walk()`, even when `batch == true` (single-band center sampling, covering >95% of queries) and `resolutions.len() == 1`, every valid pixel clears and pushes to a heap-backed `positions: Vec<(LatLng, f64)>`, iterates over `ctx.sampling.points`, and loops over `cells: Vec<u64>`.
* **The Fix:**
  - Hoist row latitude (and Albers row $Y$ terms) whenever `gt.d == 0.0`, including horizontally sheared grids (`gt.b != 0.0`). A single row-cache enum selects WGS84, Mercator, prepared Albers, or the general fallback.
  - Use the specialized single-point loop when no bbox or mosaic-owner filter is needed, and share exact cell/run advancement with the general batch loop for one or many resolutions. Optimized projection and scan paths remain enabled under `stream-profile`; transform counters measure the per-sample cache path, excluding row setup.

---

### Tier 2: Engine, Serialization & Trigonometric Optimizations

#### 4. Parallel Column Encoding & `BYTE_STREAM_SPLIT` in the Native CLI Parquet Writer (`P3`)
* **Where:** [`crates/dggs-stream-core/src/parquet/pipeline.rs`](../crates/dggs-stream-core/src/parquet/pipeline.rs) and [`crates/dggs-stream-core/src/parquet/writer.rs`](../crates/dggs-stream-core/src/parquet/writer.rs)
* **The Bottleneck:**
  - In the CONUS benchmarks, the CLI engine was ~65–100s slower than Polars and DuckDB and produced **6.2 GB** files vs. Polars' **960 MB** files.
  - Currently, `pipeline.rs` sorts a single `perm: Vec<usize>` on one background thread, clones each column `Vec` sequentially in `reorder_by_perm`, and ZSTD-compresses 11 columns serially on that single thread. When a row group holds 1,000,000 rows, serial column encoding stalls the `sync_channel(1)` pipeline.
* **The Fix:**
  - Parallelize column permutation and Parquet column page compression across the shared Rayon pool (`par_iter_mut` over columns), and support column-projected / `--compact` schemas with `ZSTD(1)` + `BYTE_STREAM_SPLIT` encoding for floating-point statistics columns.

#### 5. Row-Shared Trigonometric Precomputation Inside H3 Indexing (`P4`)
* **Where:** [`crates/dggs-stream-core/src/aggregator/h3_scanline.rs`](../crates/dggs-stream-core/src/aggregator/h3_scanline.rs)
* **The Bottleneck:**
  - Inside `h3o::LatLng::to_cell`, converting `(lat, lon)` to a 3D unit sphere vector $(x, y, z)$ computes `lat.sin_cos()` and `lon.sin_cos()` on every pixel.
  - On north-up `EPSG:4326` and `EPSG:3857` rasters, `lat` is **identical for every pixel in a row**, causing `sin(lat)` and `cos(lat)` to be recomputed thousands of times per row for the same angle.
* **The Fix:**
  - Precompute `(sin_lat, cos_lat, z)` once per row on north-up geographic/Mercator grids, or evaluate `lon.sin_cos()` across 4-pixel vectors using portable SIMD (`f64x4` NEON/AVX2).

#### 6. Direct Projected SoA Eviction Slabs (Eliminating AoS `OutputBuffer` Transpose) (`P5`)
* **Where:** [`crates/dggs-stream-core/src/aggregator/multi_horizon/lifecycle.rs`](../crates/dggs-stream-core/src/aggregator/multi_horizon/lifecycle.rs) and [`crates/dggs-stream-core/src/columnar/mod.rs`](../crates/dggs-stream-core/src/columnar/mod.rs)
* **The Bottleneck:**
  - Evicted cells from `ShardedEvictionMap` are first materialized into an Array-of-Structs (`Vec<MultiContinuousRecord>`) inside `OutputBuffer`, and then transposed into Struct-of-Arrays (`ColumnArray` vectors for Polars/Arrow or `duckdb_data_chunk` vectors for DuckDB). Across 74.4M rows on CONUS, that AoS → SoA transpose copies ~6 GB of records through L3 cache.
* **The Fix:**
  - Evict from `ShardedEvictionMap` directly into columnar SoA slabs (`ColumnBatchSlab`) with column projection pushed down into eviction (e.g., when a query only selects `h3_index, min, max, mean`, never compute or copy `stddev`, `variance`, `sum`, `ValidCount`, or `Coverage`).

---

### Measured Results: Corrected `P0` + `P2` Implementation (`perf/p0-p1-snyder-stride` at `1daa33e`)

With endpoint stride probing (`P1`) removed so that every valid sample is indexed at every requested resolution, the branch retains **`P0`** (the 4-term Snyder/Chebyshev Horner series, `rho_sq` without `sqrt`, and precomputed reciprocals in `AlbersInverse`) and **`P2`** (row-invariant projection hoisting via `RowCache` whenever `gt.d == 0.0` plus the specialized single-point batch loop).

#### 1. Hawaii Continuous & Categorical Benchmark Suite (3-Run Interleaved Median, CLI)

| Workload | Baseline (`v0.4.0`) | Corrected `P0` + `P2` (`1daa33e`) | Speedup | Runtime Change | Cell & Value Parity (`1daa33e` vs. `v0.4.0`) |
| :--- | ---: | ---: | :---: | :---: | :--- |
| **CFL Albers (`EPSG:5070`), Res 8 [IPC]** | 3.010 s | **2.387 s** | **1.26×** | **-20.7%** | — |
| **CFL Albers (`EPSG:5070`), Res 9 [IPC]** | 3.515 s | **2.922 s** | **1.20×** | **-16.9%** | — |
| **CFL Albers (`EPSG:5070`), Res 6,8,10 [IPC]** | 10.945 s | **9.772 s** | **1.12×** | **-10.7%** | — |
| **CFL WGS84 (`EPSG:4326`), Res 8 [IPC]** | 2.104 s | **2.091 s** | **1.01×** | **-0.6%** | — |
| **CFL WGS84 (`EPSG:4326`), Res 9 [IPC]** | 2.686 s | **2.627 s** | **1.02×** | **-2.2%** | — |
| **CFL Albers (`EPSG:5070`), Res 8 [Parquet]** | 3.209 s | **2.625 s** | **1.22×** | **-18.2%** | 30,958 cells (1 px of 28,373,991 shifted across a cell edge by sub-nm Chebyshev vs. NR rounding) |
| **CFL Albers (`EPSG:5070`), Res 9 [Parquet]** | 3.733 s | **3.129 s** | **1.19×** | **-16.2%** | 212,029 cells (sub-nm Chebyshev vs. NR boundary rounding only) |
| **CFL WGS84 (`EPSG:4326`), Res 8 [Parquet]** | 2.055 s | **2.063 s** | **1.00×** | **+0.4%** | 30,959 cells (**100% bit-for-bit identical**) |
| **CFL WGS84 (`EPSG:4326`), Res 9 [Parquet]** | 2.739 s | **2.663 s** | **1.03×** | **-2.8%** | 212,042 cells (**100% bit-for-bit identical**) |
| **FBFM40 Categorical Albers, Res 8 [Parquet]** | 20.787 s | **16.876 s** | **1.23×** | **-18.8%** | 273,840 rows |
| **FBFM40 Categorical WGS84, Res 8 [Parquet]** | 17.955 s | **17.855 s** | **1.01×** | **-0.6%** | 273,840 rows (**100% bit-for-bit identical**) |

#### 2. Full CONUS Resolution 9 Benchmarks (Polars 2.0 IO Plugin, `/usr/bin/time -l` Hardware Counters)

| Dataset | Metric | Baseline (`v0.4.0`) | Corrected `P0` + `P2` (`1daa33e`) | Measured Improvement |
| :--- | :--- | ---: | ---: | :--- |
| **`BP_CONUS.tif`**<br/>*(Albers `EPSG:5070`, 24.4 GB, 15.87B px)* | **User CPU Time**<br/>**Sys CPU Time**<br/>**CPU Cycles Elapsed**<br/>**Instructions Retired**<br/>**Cycles per Pixel**<br/>**Wall-Clock Time**<br/>**Normalized Wall-Clock (at 5.44× cores)**<br/>**Albers / WGS84 Wall-Clock Ratio**<br/>**H3 Row Count** | 4,333.14 s<br/>608.21 s<br/>14.81 T<br/>31.10 T<br/>933.5 cyc/px<br/>908.05 s *(at 5.44× cores)*<br/>908.05 s<br/>1.71×<br/>74,440,878 | **3,454.04 s**<br/>**595.38 s**<br/>**12.09 T**<br/>**28.40 T**<br/>**762.0 cyc/px**<br/>**909.97 s** *(at 4.45× cores)*<br/>**~744.4 s**<br/>**1.44×**<br/>**74,440,878** | **-20.3% (-879.1 s / 1.25× less User CPU)**<br/>**-2.1% (-12.8 s)**<br/>**-18.4% (-2.72 T cycles / 1.23× fewer)**<br/>**-8.7% (-2.69 T instructions)**<br/>**-171.5 cyc/px (-41.1% Albers reprojection overhead)**<br/>+0.2% raw (lower thread scheduling concurrency)<br/>**~1.22× faster (-18.0% / -163.7 s)**<br/>**Albers gap cut from +71% to +44% over WGS84**<br/>Matching row count only |
| **`BP_CONUS_wgs84_tiled.tif`**<br/>*(WGS84 `EPSG:4326`, 21.0 GB, 18.22B px)* | **User CPU Time**<br/>**Sys CPU Time**<br/>**CPU Cycles Elapsed**<br/>**Instructions Retired**<br/>**Cycles per Pixel**<br/>**Wall-Clock Time**<br/>**Normalized Wall-Clock (at 6.02× cores)**<br/>**H3 Row Count** | 2,794.64 s<br/>410.49 s<br/>9.56 T<br/>23.67 T<br/>524.8 cyc/px<br/>532.40 s *(at 6.02× cores)*<br/>532.40 s<br/>74,441,152 | **2,780.77 s**<br/>**406.65 s**<br/>**9.50 T**<br/>**23.93 T**<br/>**521.2 cyc/px**<br/>**631.68 s** *(at 5.05× cores)*<br/>**~529.5 s**<br/>**74,441,152** | **-0.5% (-13.9 s User CPU)**<br/>**-0.9% (-3.8 s)**<br/>**-0.7% (-64.8 B cycles)**<br/>+1.1% (+261 B instructions)<br/>**-3.6 cyc/px (-0.7%)**<br/>+18.6% raw (5.05× vs. 6.02× core scheduling)<br/>**1.01× (-0.5% / -2.9 s)**<br/>Matching row count only |

---

### Historical Results: Original `P0` + `P1` Implementation (`4a48ba6`, With Endpoint Stride Probing)

These reported measurements used the original endpoint-probing implementation (`4a48ba6`), which was subsequently found to misassign pixels on short scanline re-entries and removed in `c8aa1de`. They are retained as historical data showing how much of the initial speedup came from skipping ~65–70% of `LatLng::to_cell` calls versus `P0` + `P2` alone.

#### 1. Full CONUS Resolution 9 Benchmarks (Polars 2.0, `/usr/bin/time -l`)

| Dataset | Metric | Baseline (`v0.4.0`) | P0 + P1 (`perf/p0-p1-snyder-stride`) | Measured Improvement |
| :--- | :--- | ---: | ---: | :--- |
| **`BP_CONUS.tif`**<br/>*(Albers `EPSG:5070`, 24.4 GB, 15.87B px)* | **Wall-Clock Time**<br/>**User CPU Time**<br/>**Sustained Throughput**<br/>**Peak RSS**<br/>**H3 Row Count** | 908.05 s (~15.1 min)<br/>4,333.14 s<br/>17.48 Mpix/s<br/>2,458.6 MB<br/>74,440,878 | **578.76 s (~9.6 min)**<br/>**1,983.15 s**<br/>**27.42 Mpix/s**<br/>**2,307.4 MB**<br/>**74,440,878** | **1.57× faster (-36.3% / -329.3 s)**<br/>**2.18× less User CPU (-54.2%)**<br/>**+56.9% throughput**<br/>**-6.2% (-151 MB)**<br/>**Matching row count only** |
| **`BP_CONUS_wgs84_tiled.tif`**<br/>*(WGS84 `EPSG:4326`, 21.0 GB, 18.22B px)* | **Wall-Clock Time**<br/>**User CPU Time**<br/>**Sustained Throughput**<br/>**Peak RSS**<br/>**H3 Row Count** | 532.40 s (~8.9 min)<br/>2,794.64 s<br/>34.23 Mpix/s<br/>4,239.8 MB<br/>74,441,152 | **421.11 s (~7.0 min)**<br/>**1,555.86 s**<br/>**43.27 Mpix/s**<br/>**2,193.9 MB**<br/>**74,441,152** | **1.26× faster (-20.9% / -111.3 s)**<br/>**1.80× less User CPU (-44.3%)**<br/>**+26.4% throughput**<br/>**-48.3% (-2.05 GB)**<br/>**Matching row count only** |

#### 2. Hawaii Continuous & Categorical Benchmark Suite (Median of 3 Runs)

| Workload | Baseline (`v0.4.0`) | P0 + P1 (`perf/p0-p1-snyder-stride`) | Speedup | Runtime Reduction | H3 Row Parity |
| :--- | ---: | ---: | :---: | :---: | :---: |
| **CFL Albers (`EPSG:5070`), Res 8 [IPC]** | 3.312 s | **1.554 s** | **2.13×** | **-53.1%** | — |
| **CFL Albers (`EPSG:5070`), Res 9 [IPC]** | 4.069 s | **2.073 s** | **1.96×** | **-49.1%** | — |
| **CFL Albers (`EPSG:5070`), Res 6,8,10 [IPC]** | 10.941 s | **9.194 s** | **1.19×** | **-16.0%** | — |
| **CFL WGS84 (`EPSG:4326`), Res 8 [IPC]** | 2.224 s | **1.300 s** | **1.71×** | **-41.5%** | — |
| **CFL WGS84 (`EPSG:4326`), Res 9 [IPC]** | 2.636 s | **1.944 s** | **1.36×** | **-26.3%** | — |
| **CFL Albers (`EPSG:5070`), Res 8 [Parquet]** | 3.176 s | **1.474 s** | **2.15×** | **-53.6%** | 30,958 (matching row count only) |
| **CFL Albers (`EPSG:5070`), Res 9 [Parquet]** | 3.738 s | **2.237 s** | **1.67×** | **-40.1%** | 212,029 (matching row count only) |
| **CFL WGS84 (`EPSG:4326`), Res 8 [Parquet]** | 2.337 s | **1.294 s** | **1.81×** | **-44.6%** | 30,959 (matching row count only) |
| **CFL WGS84 (`EPSG:4326`), Res 9 [Parquet]** | 2.642 s | **1.925 s** | **1.37×** | **-27.1%** | 212,042 (matching row count only) |
| **FBFM40 Categorical Albers, Res 8 [Parquet]** | 22.484 s | **8.848 s** | **2.54×** | **-60.6%** | 273,840 (matching row count only) |
| **FBFM40 Categorical WGS84, Res 8 [Parquet]** | 18.214 s | **10.053 s** | **1.81×** | **-44.8%** | 273,840 (matching row count only) |

---

## Beyond Rasters: Input Sources the Same Design Could Stream

Every phase above is about rasters, but the engine's central rule never mentions pixels: *a cell is sealed once its certified bound passes the bound of every chunk still unread* (Lesson 29). Any input that can say, before it is read, roughly where each of its pieces lies can stream the same way, with finished cells leaving memory early. This section records the input sources that fit that rule, what each would reuse, and what each would need. None of it is scheduled. It is here so that later design decisions keep these paths open.

### Prerequisite: One Source Trait, Several Eviction Keys

Most of what a new input needs is already independent of the input. After the sample stage, spans, run accumulation, spilling, compaction, partitioning and the three outputs (Arrow, GeoParquet, PMTiles) are shared. Phase 9 made the grid a table (`GridSpec`) and the pixel-to-cell rule a parameter (`transfer`). The next step in that direction is to put the raster reader behind a trait that supplies three things:

* **An ordered list of chunks**, each with a certified bound in some eviction space.
* **A bound for the chunks still unread**, the suffix bound the horizon already uses.
* **The samples in each chunk:** a location *or* a footprint polygon, one or more values, and optionally a timestamp.

`multi_horizon::eviction_space` already distinguishes latitude from raster row. It would gain **scanline index** (for swaths) and **event time** (for live feeds). With that refactor in place, each source below is mostly a reader plus its test suite, not a change to the engine.

**Status (unreleased):** the trait exists as `dggs_stream_core::source::ChunkSource`, with an `EvictionKey` of `None` or `Latitude`; a latitude cell key is `compute_cell_south_lat_for`, the same key as `EvictionSpace::Latitude`. Its first implementation is `PointBatches`, which reads point batches sorted north to south, checks the order as it reads, and bounds the unread batches by the southernmost latitude read so far. `PointAggregator::run` and `next_output` (Python `points_to_cells(order="north_to_south")`, lazily with `stream=True`) complete cells as that bound passes them, and treats a new cell above the bound as an error, so a source that breaks its bound fails instead of emitting a cell twice.

The raster reader is now behind the trait too: `RasterChunks` wraps the prefetcher of the center-assignment controller (`MultiHorizonStreamer`), returns decoded chunks in batches sized for the horizon maps, and bounds the unread chunks in the mosaic's eviction space (`EvictionKey::Latitude`, `RasterRows` for Albers reference rows, or `ColumnBands`). The controller reads its chunks and its horizon from the source alone. Points in turn keep their open cells in the controller's horizon maps (`ShardedResolutionMap`) and spill runs (`SpillRuns`), within `aggregation_budget_bytes`: past the budget the largest resolution is spilled as a sorted run and merged at the end, as raster resolutions are, rather than growing a separate hash map without bound. Still to do: the transfer-mode raster path (`TransferStream`, for `overlay` and `interpolate`) behind the trait, compaction and partitioned output for points, and the scanline and event-time keys (event time also needs time windows).

| Source | Chunk | Certified bound from | Eviction key | Sample → cell | Fit |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Climate/weather cubes (Zarr, NetCDF, GRIB) | Array chunk | Array metadata | Latitude (per time step) | `assign_centers`, `overlay` or `sample` | Strong |
| Point clouds (COPC) | Octree node | Node cube in the hierarchy | Latitude | Point | Strong |
| Spatially sorted GeoParquet | Row group | bbox covering-column statistics | Latitude | Point, line length, polygon `overlay` | Strong for lines and polygons |
| Satellite swaths (Sentinel-5P, MODIS, VIIRS) | Block of scanlines | Per-pixel geolocation arrays | Scanline index | Pixel-footprint `overlay` | Good, with new work |
| Real-time feeds (AIS, GPS, IoT) | Batch of records | Event-time watermark | Event time | Point, or track segment | Different eviction rule |

### 1. Climate and Weather Cubes (Zarr, NetCDF, GRIB)

**Why it fits:** Zarr and NetCDF metadata give every chunk's extent before any data is read, which is what pruning and eviction need. Regular latitude/longitude grids take the identity fast path. Rotated-pole grids (common in regional climate models such as CORDEX) are not covered yet: they use a rotated-pole CRS (PROJ's `ob_tran`), whereas the existing rotated-grid correctness tests exercise affine rotation and shear of an EPSG:4326 geotransform. Supporting them would mean confirming the CRS path (`proj4rs`) handles `ob_tran` and adding correctness and eviction tests of their own.

**Already in place:** the main obstacle was that climate pixels (0.25° ERA5 is about 28 km) are coarser than most useful cells. The `sample` and `overlay` / `mass_preserve` transfer modes (Lesson 28) now cover that case, and `auto` resolution picks a sensible starting resolution.

**The design question is time.** Two chunk layouts are common, and they need opposite traversal orders:
* **One time step over a large area**, such as `(time=1, y=720, x=1440)`. Traverse time-major: each step is one raster pass, cells close per step, and memory is one step's horizon.
* **Many time steps over a small area**, such as `(time=365, y=32, x=32)`, a layout chosen for time-series reads. Traverse space-major with one accumulator per (cell, step). Memory grows with the number of steps. Offer `time_agg := 'mean' | 'max' | ...` to fold time away, or a long `({grid}_index, time, ...)` output emitted as each cell closes.

**Open issues:**
* **Ground-area weighting.** On global latitude/longitude grids, pixel area shrinks with cos(latitude). `overlay` weights by the overlapped fraction of each pixel, not by the pixel's ground area, so a global mean is still biased toward high latitudes. A `weighting := 'area'` option should arrive with this source.
* **Dependencies.** Zarr can be read in pure Rust. NetCDF4 and HDF5 normally link the C libraries, which would break the pure-Rust claim, so they belong behind a feature flag. Reading NetCDF through kerchunk / VirtualiZarr reference files, which present its chunks as a Zarr store, avoids the C dependency. GRIB2 reduced Gaussian grids (native ERA5) are not regular, so they belong with swaths (section 4).

### 2. Point Clouds (COPC / LAZ)

**Why it fits:** every node of a COPC file has a known cube, and the hierarchy is in the header, so the whole read order can be planned from metadata, as partition plans are today.

**Ordering is the subtle part.** COPC stores a subsample at every depth, so the points for any location are spread across the root and every node beneath it. A cell is complete only when every node covering it, at every depth, has been read. Sorting all nodes by north bound, in descending order, with coarse nodes first among ties, reads the root and the northern coarse nodes first, and the suffix-bound rule then holds unchanged. The cost is that coarse nodes scatter points into cells that stay open longer. Coarse levels hold a small share of the points, but the memory budget documentation should state this.

**Statistics people want:** point density and return-number statistics; ground elevation (min or mean z of class 2 points); top of canopy (max z, or a high quantile from the existing sketch); class fractions (buildings, vegetation, water) through the categorical kernel; and canopy height (top of canopy minus ground), either as two accumulators in one pass or as a join against a DEM aggregated to the same cells.

**Open issues:** every point is transformed, not only pixel centres. Point clouds usually come in UTM or state plane with a vertical datum, so the datum caveats in [`crs-and-projection.md`](crs-and-projection.md) extend to three dimensions. Run accumulation saves less, because points within a node are not in span order; sorting each node's points by cell first recovers most of it.

### 3. Spatially Sorted GeoParquet (Points, Lines, Polygons)

**Why it fits:** GeoParquet 1.1 bbox covering columns give each row group min/max statistics. All of them sit in the footer, so the reader can choose its own row-group order (descending north bound) before reading a row. Polygon fill and exact-overlap weighting already exist (`{grid}_polygon_to_cells`, `overlay`).

**Effectiveness depends on how the file is sorted.** In Hilbert- or geohash-sorted files, row groups are compact and cells evict early. In an unsorted file every row group spans the whole extent, so nothing closes before the end and the scan falls back to spilling. The reader should detect this from the footer and warn, and a helper that sorts a file spatially would make the fast path easy to reach.

**Where the value is:**
* **Points alone add little.** `GROUP BY` on a cell id in DuckDB already does this, and it spills.
* **Lines and polygons with exact coverage are the edge.** Examples: road length per cell, or area-weighted sums such as splitting each census tract's population across cells by the fraction of the tract each covers.
* **Dasymetric mapping combines this source with the raster engine.** Each polygon's total is split using raster weights, for example putting population only on built-up land cover pixels. Few tools do this in bounded memory, and it extends the land cover and census tracts example in the README directly.

### 4. Satellite Swaths (Sentinel-5P, MODIS, VIIRS)

**Why it fits:** the data still arrives in scanlines, and per-pixel latitude/longitude arrays give exact geolocation, so chunk bounds are computed from the coordinates themselves rather than certified from a projection.

**New work:**
* **Eviction by scanline, not latitude.** An orbit file runs north, crosses near a pole and comes back south, so latitude is not monotone across a granule. Either split each granule into monotone segments at the turning latitude, or key cells by scanline block, the way Lesson 29 keys Albers cells by row.
* **Footprints.** Sentinel-5P pixels are several kilometres across and come with corner coordinates. Each pixel should be assigned by its footprint polygon, which is what `overlay` already does for regular pixels, not by its centre.
* **Overlap.** The bow-tie overlap between adjacent MODIS and VIIRS scans, and the overlap between successive orbits, go through the existing `OverlapRule`.
* **Quality masks.** A quality filter, such as Sentinel-5P's `qa_value` threshold, must be a first-class parameter. Without it, the output is misleading.
* **Composites.** Users mostly want a daily or monthly mean per cell across many orbits, so this source depends on the time-binned accumulators from section 1.
* **Dependencies.** The same HDF5 question as NetCDF.

### 5. Real-Time Feeds (AIS, GPS, IoT)

**Why it fits the word "stream":** this is what most readers picture first. The eviction rule is the same idea with a different key: cells close when the **event-time watermark** passes the end of their window, instead of when the latitude horizon passes them. The key becomes (cell, window), and memory is bounded by active windows × active cells.

**New work:** tumbling, sliding and session windows; an allowed-lateness setting, and a rule for records that arrive after their window has closed; flushing each window to Arrow, Parquet or NDJSON; and interpolating tracks. A ship that reports every few minutes crosses cells between fixes, so walking the grid path between consecutive positions is what makes "time in cell" or "vessel transits per cell" correct. The cheapest input is NDJSON or Arrow IPC on stdin, which mirrors the CLI's output side. Kafka clients are C-backed, so Kafka support belongs behind a feature flag.

**Positioning:** Flink, Arroyo and RisingWave can already window and group by a cell id. The distinctive feature would be **enrichment**: tagging each live position with precomputed raster statistics for its cell (bathymetry, land cover, protected-area fraction). That is a lookup against tables this engine already produces, and it is hard to get elsewhere.

**Status (unreleased):** `points_to_cells(partial=True)` and `point_shares` expose the spatial kernel (with optional accuracy radii and weighted statistics) over Arrow streams, alongside `CellLookup`/`enrich_points`, `track_cells`, and `stay_points`. [`examples/streaming`](../examples/streaming) and [`stream-processors.md`](stream-processors.md) demonstrate integration on top of Kafka (`kafka_microbatch.py`) and PyFlink (`pyflink_cells.py`, `pyflink_wildfire.py`) without pulling broker or Flink runtime dependencies into core.

### Suggested Order

1. **The source trait and eviction-space refactor.** It is small, and it makes everything below cheaper, in the same way `GridSpec` did for grids.
2. **Zarr with a time axis.** It is the closest source to the raster path, can stay pure Rust, reuses the Phase 9 transfer modes, and serves a large climate audience.
3. **GeoParquet lines and polygons, plus dasymetric weighting.** This reuses polygon fill and `overlay`, and it is the most distinctive capability on this list.
4. **COPC.** It fits the eviction rule cleanly and makes a strong demonstration (canopy height per cell), but it brings 3D datum work.
5. **Swaths.** They depend on the footprint and time-binning work from steps 2 and 3.
6. **Real-time feeds.** Last, and only if the project wants "stream" to mean live data. Until then, the README's first line should say that the engine streams files in one pass, so that readers do not expect a real-time system.
