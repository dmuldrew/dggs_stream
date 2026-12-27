# Core Engine Deep Dive: `dggs-stream-core`

[← Engines Overview](README.md) · [← Back to README](../../README.md)

> **Start here**
>
> - Scan a raster in Rust: the [Batch pipeline](#batch-pipeline) and [Batch readers](#batch-readers).
> - Read cloud files: [Remote COG prefetching](#remote-cog-prefetching) and [Remote credentials](#remote-credentials).
> - Split a scan across machines: [Partitioned scans](#partitioned-scans).
> - Points, lines and polygons: [Points, Lines and Polygons](#points-lines-and-polygons).
> - Pick features to compile: [Cargo Features](#cargo-features).

**Environment migration:** replace `RASTER_H3_AUTH_TOKEN`, `RASTER_H3_AUTH_HOSTS` and `RASTER_H3_MAX_FULL_BODY_BYTES` with `DGGS_STREAM_AUTH_TOKEN`, `DGGS_STREAM_AUTH_HOSTS` and `DGGS_STREAM_MAX_FULL_BODY_BYTES`, respectively. Preserve values and host scoping; update deployment configuration before restarting. The old names are ignored.


`dggs-stream-core` ([`crates/dggs-stream-core`](../../crates/dggs-stream-core)) is the
engine-neutral library every adapter builds on. It has no dependency on DuckDB,
PostgreSQL, Python or DataFusion. It holds the modules that used to live in the root
`src/` (raster I/O, CRS, aggregator, encoding, Parquet, PMTiles, transcode), the grids
(`grid`, `resolution`: H3, A5, S2 and HEALPix), the transfer modes (`transfer`), the
non-raster inputs ([below](#points-lines-and-polygons): `source`, `points`, `geometries`,
`stays`, `anonymize`), plus two modules added for the multi-engine split:

- [`columnar`](../../crates/dggs-stream-core/src/columnar/mod.rs): an Arrow-shaped
  `RecordBatch` model, streaming batch readers, the Arrow C Data / C Stream interface,
  and the `DGGSIPC1` / NDJSON serializers.
- [`scalar_ops`](../../crates/dggs-stream-core/src/scalar_ops.rs): the cell scalar helpers
  (every grid) and parameter parsers that all adapters share.

See [Module Architecture](../module-architecture.md) for a file-by-file map of the
aggregation internals and [Engineering Architecture](../engineering.md) for streaming,
eviction and memory budgets.

```toml
[dependencies]
dggs-stream-core = { path = "crates/dggs-stream-core" }
```

## Ground-area-weighted center scans

Use `scan_ground_area` for a single-band GeoTIFF, optionally with an alpha band, in any
supported CRS and orientation. Each valid
pixel contributes its ellipsoidal footprint to the grid cell containing its center.
The scan supports H3, A5, S2 and HEALPix. It uses the configured aggregation and
decode budgets. Stored NoData is omitted before calibration, and `min_count`
counts valid pixels. The mean filters apply to the area-weighted mean. With a
`sampling` pattern other than `gaussian`, each point carries an equal share of its pixel's
area, and `config.quantiles` are weighted by area. Weighted statistics that overflow f64,
within a window or once cells merge, fail the stream.

Partitioned center scans work as described in [Partitioned scans](#partitioned-scans):
set `config.partition`, drain with `drain_partitioned_into`, and merge boundary
cells with `GroundAreaKernel::partial_merger(&config)`. Finish it with
`finish()`, which applies `min_count` and the area-weighted mean filters to
merged states and fails if a merged cell overflows. `GroundAreaBatchReader`
accepts a partition too: its batches append the nullable `partial_state` column
(the projection must keep the cell index and `resolution`, and `limit` must be
`None`), and `columnar::merge_partial_batches_for(PartialScanKind::GroundArea, ...)`
merges the partial rows into `ground_area_schema` columns. The CLI, DuckDB and
Python adapters build on these. Ground-area overlay rejects partitions, and
`transfer = "auto"` resolves to center assignment for a partitioned scan.

For projected, column-batched output, `columnar::ground_area::GroundAreaBatchReader`
wraps the scan. `open` takes an opened reader. `open_mosaic` takes a single-raster
`MosaicReader` you have already prepared, so a caller that has indexed the raster's
chunks (as the DuckDB extension does at table initialization) does not index them
again. Build that mosaic with the same `bbox` and source CRS as the scan's
`MultiResolutionConfig`; results then match `open` exactly.

```rust
use dggs_stream_core::aggregator::multi_horizon::{
    area_continuous::scan_ground_area, MultiResolutionConfig,
};
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;

let reader = GeoTiffStreamReader::open("temperature.tif")?;
let mut stream = scan_ground_area(reader, &MultiResolutionConfig::single(5))?;
while !stream.is_finished() {
    for cell in stream.fetch_next_batch(1024)? {
        let stats = cell.accumulator;
        println!("{} {} {} {}", cell.cell_id, stats.pixel_count(),
                 stats.retained_area_m2(), stats.area_stats().mean());
    }
}
```

`area_weighted_sum()` is the integral in value × m². For a density expressed
per m², that integral has units of the underlying quantity.

### Categorical ground-area scans

`area_categorical::scan_ground_area_categorical` is the categorical counterpart: each
valid pixel's class (after the optional `remapper`) receives the pixel's ellipsoidal
area. Records carry a `CategoricalAreaAccumulator` with `pixel_count()`,
`retained_area_m2()`, the area of each class (`class_areas()`, a
`CategoricalAccumulator` whose weights are m²) and `majority()`, so class fractions
are shares of retained ground area rather than of pixels. `min_count` counts pixels
and `min_majority_fraction` applies to the majority class's area share; the mean
bounds, quantiles and histograms are refused. Partitions merge with
`GroundAreaCategoricalKernel::partial_merger(&config)`, or, for batches,
`merge_partial_batches_for(PartialScanKind::GroundAreaCategorical, ...)` (partial
state kind 4). `GroundAreaBatchReader::open_categorical` and `open_mosaic_categorical`
stream `categorical_ground_area_schema`, whose `class_areas_m2` column is a JSON object
of class areas. `transfer::scan_ground_area_categorical_overlay` measures class areas
on the traced cell polygons of weighted overlay, rounding stored values to classes.

## Ground-area-weighted overlay

Use the Rust core iterator to integrate a density across the cells that overlap
each pixel of one single-band raster in any supported CRS.

```rust
use dggs_stream_core::aggregator::multi_horizon::MultiResolutionConfig;
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
use dggs_stream_core::transfer::{scan_ground_area_overlay, TransferMode};

let mut config = MultiResolutionConfig::single(8);
config.transfer = TransferMode::OVERLAY;
let raster = GeoTiffStreamReader::open("population_per_km2.tif")?;
for row in scan_ground_area_overlay(raster, &config)? {
    let (_, cell, stats) = row?;
    let population = stats.area_weighted_sum() / 1_000_000.0;
    println!("{cell:x} {population}");
}
```

Each valid intersection contributes its planar fraction to `pixel_count()` and
its ellipsoidal area to `retained_area_m2()`. The integral weights the calibrated
pixel value by that area. Densities per m² need no unit conversion. A bbox selects
pixels by center. `valid_coverage_threshold` divides valid square meters by all
selected raster-overlap square meters for the completed cell, including masked
and NoData pixels in the denominator.

The geometry adaptively traces grid edges in raster pixel coordinates using a
sampled tolerance of 1/64 pixel. Partial-pixel integration accounts for the change
in ellipsoidal area with latitude along the resulting segments. See the
[overlay geometry](../transfer-modes.md#overlay-geometry). The scan returns an error for resolutions with a maximum
cell diameter above 500 km or a candidate cell enclosing a pole. It processes
row windows in order, clipping the cells of each window in parallel on the pool that
`aggregation_workers` selects (results are identical for any worker count), and supports
weighted overlay with omitted NoData.

With several resolutions, one pass serves them all and each cell is emitted as
soon as it completes, so rows of different resolutions interleave. The full row
set does not depend on this order, but a limited read (for example SQL `LIMIT n`
without `ORDER BY`, or `GroundAreaBatchReader` stopped after one batch) returns
whichever cells completed first, not the cells of the first resolution. Sort
explicitly when the subset matters.

## Pipeline

The sample-unpacking boundary checks TIFF chunk dimensions, arithmetic overflow, source
length and destination capacity. Invalid or truncated decoded chunks return `InvalidMetadata`
before indexing/copying, including the floating-point predictor path.

```mermaid
flowchart LR
    SRC["resolve_raster_sources(path | glob | list | VRT)"] --> MOSAIC["MosaicReader::open(paths, bbox, crs, overlap_rule)"]
    MOSAIC --> STREAMER["MultiScanHorizonStreamer / MultiCategoricalHorizonStreamer"]
    CFG["MultiResolutionConfig"] --> STREAMER
    STREAMER --> READER["ContinuousBatchReader / CategoricalBatchReader<br/>(Iterator&lt;Item = Result&lt;RecordBatch&gt;&gt;)"]
    READER --> ARROW["ArrowArrayStream (C Stream Interface)"]
    READER --> IPC["write_ipc_stream (DGGSIPC1)"]
    READER --> JSONL["write_jsonl_stream (NDJSON)"]
    STREAMER --> PQ["ParquetWriter"]
    CFG --> PMT["PmtilesTiler"]
```

Every adapter follows the same steps:

1. Build a `MultiResolutionConfig` from its own parameters (`resolutions`, `custom_crs`,
   `custom_nodata`, `apply_scale_offset`, `bbox`, `overlap_rule`, `sampling`, `quantiles`,
   filters, …). See [band calibration and validity](../sql-api-reference.md#band-calibration-and-validity).
   A5 uses 1.0 cell IDs. See [A5 index version](../grids.md#a5-index-version) before importing A5 0.x data.

   Grid-independent options set more fields: `with_grid(GridKind)` ([Grids](../grids.md));
   `ResolutionSpec::parse` and `ResolutionSpec::resolve` for `auto`; `transfer`;
   `set_histogram`; `nodata_policy`, `emit_nodata_value` and `decimals` (or
   `output_policy()` to read them back); and `profile`
   ([Scan Options](../scan-options.md)). Combinations that can't work are refused when the scan
   opens, such as `emit` with `min_count` (`validate()`) or interpolation with partitions
   (the transfer stream).
   For overlay, set `valid_coverage_threshold = Some(0.75)` to keep cells with valid data over at least 75% of their selected raster overlap. Mass-preserving scans retain all contributions.
2. Open a mosaic and a horizon streamer. With `transfer` set to `Sample` or `Overlay`, the
   streamer hands the scan to a `transfer::TransferStream`, which walks the raster in bands
   of rows; the draining API below is the same.
3. Drain completed cells with `drain_completed_into(max, |resolution, record| …)` until
   it returns `Ok(0)` (end of stream) or an error. Errors latch: a failed stream keeps
   returning the error instead of reporting a clean EOF.

### Custom transfer accumulators

`transfer::TransferAccumulator` is the trait `TransferStream` fills, and it is public so you
can aggregate overlay contributions your own way. `add` takes one weighted value. Overlay
also offers `add_band_unit_slice(slot, slice)` for a contiguous run of whole pixels
(weight 1.0), where `NaN` marks NoData; it returns how many finite values it consumed. The
default implementation calls `add_band` per value. Override it only when a vectorized
reduction applies. The stream calls it only for raw band samples, so a histogram or
category remapper never reaches it. Slice accumulation can differ from per-pixel updates in
the last bits of a variance, and the stream skips it when `min_mean` or `max_mean` is set.

### Spill diagnostics

Both streamers report spilling after or during a stream: `spill_run_count()` is the
number of partial sorted runs written to disk, `spill_run_counts()` the same per
configured resolution (in `resolutions` order), and `peak_active_bytes()` the peak
active-map allocation estimate. The budget is split evenly between
resolutions, so a fine resolution can spill while a coarse one stays in memory. Once any
resolution has spilled, the eviction horizon stops advancing: cells of in-memory
resolutions south of it are held until EOF and then emitted from memory, never from runs.

A horizon map holds at least one batch of cells, and a batch is never smaller than one
chunk, so fine resolutions over wide strips or large tiles can need more than the
64 MiB default. See [budget sizing](../engineering.md#1-southernmost-scan-line-horizon-eviction)
for an estimate.

### Transform-failure diagnostics

`transform_failures()` on both streamers and both batch readers counts valid sample points
(pixels, or sub-pixel points when super-sampling) that were dropped because the coordinate
transform failed, returned a non-finite coordinate or a latitude outside [-90, 90], or H3
rejected the point. Pixels outside `bbox` or owned by another mosaic tile are excluded on
purpose and are not counted. A non-zero count means valid data is missing from the output,
usually because of a wrong or out-of-domain source CRS. It is counted in every build, not
only with `stream-profile`, and is also available as `metrics().worker.transform_failures`.

For pipelines that own the streamer (`ParquetWriter`, `PmtilesTiler`), set
`MultiResolutionConfig::transform_failure_counter` to a shared `Arc<AtomicU64>`; every
stream built from that configuration adds its failures to it.

`MultiResolutionConfig::strict_transforms` (default `false`) turns the count into an error:
the stream fails with `DggsStreamError::TransformFailures(n)` after the first kernel wave that
drops a sample, and later reads return the latched `StreamFailed` error. `n` covers the work
done so far, not the whole raster. Records already emitted before that wave stay emitted,
so a strict consumer must treat the error as fatal to the whole result.

The engines surface the count, and strict mode, as follows:

| Engine | Where the count appears | Strict mode |
| :--- | :--- | :--- |
| DuckDB | `transform_failures` column of the `h3_raster_to_parquet` / `h3_raster_to_pmtiles` summary row. The streaming aggregate functions have no warnings channel and report nothing. | `strict_transforms := true` on every table function |
| PostgreSQL | One `WARNING` at the end of `h3_raster_continuous_aggregate` / `h3_raster_categorical_aggregate`. | — |
| Python | `RuntimeWarning` from `raster_to_parquet` / `raster_to_pmtiles`, and from `scan_raster` / `RasterArrowStream.iter_batches()` / `.to_dict()` once the scan completes. `to_polars()` / `read_raster()` / `__arrow_c_stream__` hand the stream to Arrow and report nothing. | `strict_transforms=True` on `scan_raster`, `read_raster` and `RasterArrowStream` |
| CLI | Warning on stderr from every subcommand. | — |
| DataFusion | `with_transform_failure_counter(Arc<AtomicU64>)` on either provider. | `with_strict_transforms(true)` |

`custom_crs` (every adapter's CRS override) is resolved by `CrsTransformer::from_epsg_code`
or `from_proj_string`. Besides geographic, Web Mercator, Albers, UTM and polar codes, it
accepts European national grids with Helmert datum shifts (`EPSG:27700`, `28992`,
`31466`–`31469`, `23028`–`23038`), any PROJ string with `+towgs84`, and PROJ strings
naming a local NTv2 grid file (`+nadgrids=<file>`, for example NAD27 to NAD83).
`+datum=NAD27` without a grid, optional or listed grids and other grid formats are
rejected. See [Datum Shifts](../crs-and-projection.md#datum-shifts) and
[Grid shifts](../crs-and-projection.md#grid-shifts).

Albers inverse constants are prepared once per walker under an immutable borrow;
public `AlbersConicFast` source fields retain their original struct-literal API.
Standalone inverse calls derive constants from current source fields, not stale caches.
`AlbersConicFast::row_yp` supplies shared row-invariant inverse terms. WGS84, Mercator,
and Albers hoist row terms whenever affine `d == 0`, including horizontal shear.
`stream-profile` retains these optimized paths and counts per-sample projection work
(including cache use, excluding row setup).

Bounds from `CrsTransformer::transform_rect_bounds` are certified only when
`bounds_certified()` is true: analytic for the fast paths and built-in EPSG:3413/3031 polar definitions, a Lipschitz enclosure
for transverse Mercator, a sampled estimate otherwise. Code that rejects data
from bounds (bbox pruning, overlap filtering) must pass them through
`rejection_bounds()`, which returns the whole globe for uncertified bounds.
TM certification follows proj4rs scale precedence (`k0`, then `k`) and fails
open for duplicate parameters or syntax it cannot interpret unambiguously. See
[Bounding boxes and pruning](../crs-and-projection.md#bounding-boxes-and-pruning).

### Profiling and wave dispatch

The streamers' `metrics()` method returns a `StreamProfile`. Dispatch counters are
collected even without `stream-profile`:

| Counter | Meaning |
| :--- | :--- |
| `waves` | Non-empty kernel dispatches, one per batch of chunks; each runs all of the batch's window jobs (`jobs` counts the individual jobs). |
| `bridged_waves` | Dispatches sent to a dedicated aggregation pool via a newly spawned helper OS thread because the caller is a worker of another Rayon pool. |
| `serial_waves` | Dispatches executed serially on the caller: it is already a worker of the dedicated pool, or is a Rayon worker with no dedicated pool. |
| `eviction_key_fallbacks` | Kept for compatibility; always 0 now that new cells' eviction keys are computed as pipeline jobs. |

Direct non-Rayon callers dispatch in parallel using the dedicated pool when
configured, otherwise the ambient global pool; neither subtype counter increases.
The subtype counters are disjoint subsets of `waves`. Serial execution and the
helper-thread bridge avoid Rayon work-stealing deadlocks when callers hold locks.
`stream-profile` additionally enables hot-path per-sample worker counters and timers.

### Multi-band continuous scans

Use `MultiBandStreamer` for center assignment or overlay on one interleaved or band-separated TIFF. `Bands::All` selects the bands in file order. An explicit selection uses one-based indices and preserves their order. For band-separated tiles or strips (`PlanarConfiguration=Separate`), the reader decodes each selected plane and any alpha sample once per spatial chunk. An internal transparency mask is read independently. Over HTTP, the reader reuses cached tiles and combines adjacent selected tile or strip payloads into bounded range requests. Gaps between selected payloads start a new request.

```rust
use dggs_stream_core::aggregator::multi_horizon::multiband::{Bands, MultiBandStreamer};
use dggs_stream_core::aggregator::multi_horizon::MultiResolutionConfig;
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;

let raster = GeoTiffStreamReader::open("imagery.tif")?;
let mut scan = MultiBandStreamer::new(raster, &MultiResolutionConfig::single(8), Bands::Selected(&[4, 1]))?;
loop {
    let batch = scan.fetch_next_batch(1024)?;
    if batch.is_empty() { break; }
    for row in batch {
        let band4 = &row.statistics[0];
        if band4.count > 0.0 { println!("{} {}", row.cell_id, band4.mean()); }
    }
}
```

The bands share decoding, projection, and cell indexing. Calibration and NoData apply to each band independently. A cell retained by one band can have a zero count in another.

### Histograms

`MultiResolutionConfig::set_histogram(HistogramSpec)` asks a categorical scan for a
structured per-cell histogram. `HistogramBins::Values` keeps one class per pixel value;
`HistogramBins::uniform(n, min, max)` and `HistogramBins::edges(...)` bin the calibrated
values of a continuous raster, and the scan's classes are then bin indices (so
`majority_class` is the fullest bin). A bin holds `lower <= v < upper`, the last one
also its upper edge; values outside the edges are not counted. `HistogramWeight::Area`
weights each pixel by the area of the cell it covers, in pixels, and runs the `overlay`
transfer mode; `HistogramNormalize` scales a cell's weights to fractions or densities.

```rust
let mut config = MultiResolutionConfig::single(8);
config.set_histogram(HistogramSpec {
    bins: HistogramBins::uniform(10, 0.0, 100.0)?,
    weight: HistogramWeight::Count,
    normalize: HistogramNormalize::Fraction,
})?;
let reader = CategoricalBatchReader::open(&paths, &config, CategoricalFormat::Wide, None, 8192, None)?;
// reader.schema(): `histogram` is `ArrowDataType::BinHistogram`,
// List<Struct<lower, upper, weight>>, exported as such through the Arrow C interface.
```

`HistogramSpec::entries(&record.accumulator)` gives the same entries from a streamer's
records. Occupied bins are counters in the horizon maps like classes are, so memory
stays bounded by the cells open at once; a spec takes at most 4096 bins. Histograms are
not combinable with partitions, or (when binned) with a category remap.

### Runtime profile

`MultiResolutionConfig::profile` takes an `Arc<run_profile::RunProfile>`; it needs no
Cargo feature and works in release builds. A scan given one records, per chunk, window
and batch (never per pixel), wall time summed over worker threads and thread CPU time
where the platform has per-thread clocks, for `fetch`, `tiff_decode`, `kernel`,
`horizon` (with `spill`), `stall` (the calling thread waiting for decoded chunks) and
`serialize` (Parquet / PMTiles writers), plus pixels read, samples indexed, cells,
chunks, spill runs, forced compaction flushes and peak bytes. A scan without a profile
reads no clocks for it.

```rust
let profile = RunProfile::new();
config.profile = Some(Arc::clone(&profile));
// ... run the stream to its end ...
let report = profile.report();          // also `report.to_json()`, `report.phase("kernel")`
eprintln!("{report}");
```

On the pixel-center path the kernel's time is split into `crs_transform`, `grid_index`
and `accumulate`. Without `stream-profile` the split is an upper estimate from a few
probed pixels per window, scaled by the share of pixels indexed; when the estimate
exceeds the kernel's measured time only the `crs_transform` : `grid_index` ratio is
reported. `interpolate` and `overlay` report the kernel whole.

The same report is available as `dggs-stream ... --profile` (stderr), Python
`dggs_stream.profile_raster(...)`, DuckDB `profile := true` (stderr, and
`run_profile::last_report()` for embedders) and `with_profile(...)` on the DataFusion /
Sedona table providers.

Prefer local profiling on stable hardware for performance comparisons. Run the
hotspot harness with:

```bash
cargo run --locked --release -p dggs-stream-core --example profile_hotspots -- --quick --json profile.json
```

Omit `--quick` for the full profile. Record the commit SHA, hardware, thread count,
and configuration alongside results, and keep those conditions consistent when
comparing changes. For an optional hosted run, use **Actions → Hotspot Profile →
Run workflow** and select the branch and optional `quick` input. The workflow is
manual-only; hosted timings are informational. Normal CI runs the harness's
ownership-sampling test without running the profiling experiments.

It reports mosaic planning, ownership calls sampled equally over each tile's full
pixel footprint (including non-overlap samples), end-to-end overlap rules, and the
four direct/nested × dedicated/ambient dispatch combinations. Allocation columns
for mosaic opening include file opening **and** planning. Allocator peaks are
approximate extra live bytes, not RSS, and can vary with scheduling. Full-stream
wall-time comparisons include decoding and scheduling; they do not isolate bridge
cost. The bare spawn/join measurement is only an isolated baseline.

### Batch pipeline

Each batch of decoded chunks is cut lazily into window jobs using chunk, row and
column cursors, and every job aggregates into its own map set. Pending jobs and
the completion ring are bounded by the map-set count, not the number of windows
in a tile, even when one tile exceeds the batch's pixel target.
`worker_tasks` long-lived workers take jobs as they become
free, so no worker waits for the slowest window of a group. The calling thread
merges finished map sets into the horizon maps **strictly in window order** while
later windows still run, and returns each set to a pool of `2 × worker_tasks`
sets (`StreamProfile::worker_map_sets`) for the next job. Output is therefore
independent of thread timing: a run matches the serial run of the same windows
bit for bit, including per-cell sums and record order. Cells new to a horizon map
need an eviction key (a cell-boundary computation); the merging thread collects
them, and the workers compute their keys as extra jobs of 256 cells. The keys are
queued in creation order at the end of the batch, before eviction can use them.

### Worker window sizing

Windows are sized so all map sets in flight fit a quarter of
`aggregation_budget_bytes` even in the worst case, where every sample of every
pixel lands in a new cell at each resolution:

```text
worker_pixels = (budget / 4 / map sets − fixed map slack)
                / (worker_bytes_per_sample × resolutions × sample points)
```

clamped to 1–16,384 pixels. The per-sample cost comes from the kernel's
`HorizonStreamKernel::worker_bytes_per_sample`:

| Kernel | Bytes per sample and resolution |
| :--- | :--- |
| Continuous, no quantiles | `inline_worker_bytes_per_sample::<ContinuousAccumulator>()` (260 B) |
| Categorical | `inline_worker_bytes_per_sample::<CategoricalAccumulator>() + OVERFLOW_BYTES_PER_CLASS` (460 B: the inline slot plus the most heap a new class can add) |
| Continuous with quantiles | 1 KiB (covers the sketch) |
| Custom kernels (default) | `max(1 KiB, 8 × size_of::<Accumulator>())` |

`inline_worker_bytes_per_sample::<A>()` is stated in the terms the budget check
measures: one table entry charged at two buckets per unit of capacity, with
reused map capacity under twice the entry count. A custom kernel whose accumulator owns
no heap memory can return it; a kernel that owns heap state per cell must
return at least that state's worst case on top, or worker maps can exceed the
budget. When memory allows, raising `aggregation_budget_bytes` widens windows
further.

### Worker scaling

The `worker_scaling` example measures how wall time splits between the parallel
kernel waves and the serial horizon merge as `aggregation_workers` grows:

```bash
cargo run --locked --release -p dggs-stream-core --example worker_scaling -- --workers 1,2,4,8 --json scaling.json
```

It streams synthetic rasters through six workloads: resolution 9, coarse (7), fine
(11), three resolutions, quantiles and categorical. For each worker count it reports
wall time, throughput, `kernel_wall_ns`, `merge_ns` and the merge's share of wall
time, plus parallel-stage efficiency, decode wait and spill time. `--quick` uses
1024² rasters and one run; `--side` and `--reps` override the size and repetitions.
Every worker count must produce the same cells and exact per-cell statistics
(count, sum, min, max, class counts; not quantiles), or the run aborts. These stage timers are always on, so a normal release build suffices.
Worker counts above the machine's cores oversubscribe it; the report prints the
available parallelism. Results and the resulting decision are recorded in
[Worker Scaling](../worker-scaling.md).

### Remote COG prefetching

`raster::remote_prefetch::RemoteChunkPrefetchQueue` fetches HTTP/S3 ranges ahead
of decoding for a single GeoTIFF or a mosaic. Its Rust configuration is separate
from aggregation and decoded-buffer budgets (it is not a total-process RAM cap):

```rust
use dggs_stream_core::raster::remote_prefetch::{RemoteChunkPrefetchQueue, RemotePrefetchConfig};

let config = RemotePrefetchConfig {
    max_buffered_bytes: 16 * 1024 * 1024, // default: 32 MiB
    ..Default::default()
};
// reader is an open remote GeoTiffStreamReader; chunk_indices selects its strips/tiles.
match RemoteChunkPrefetchQueue::spawn_single(&reader, &chunk_indices, Some(config)) {
    Some(queue) => {
        if let Some(payload) = queue.get_chunk_payload(0, chunk_indices[0])? {
            let compressed_bytes: &[u8] = &payload;
            // Decode compressed_bytes here, then drop payload before requesting more chunks.
        }
    }
    // Nothing to prefetch: read chunks from `reader` directly.
    None => {}
}
```

`spawn_single` returns `None` for a local reader, a reader without chunk offsets,
or a remote file whose server ignored `Range` and returned the whole body when the
reader opened: that file is already in memory, and range requests to such a server
would fail. `spawn_mosaic` likewise returns `None` when every tile is local or
already in memory, and skips in-memory tiles in a mixed mosaic.

`max_buffered_bytes` reserves each coalesced response's full byte length **before**
the HTTP request and counts requests in flight as well as retained responses.
If a range alone exceeds the budget (including a zero-byte budget), it is admitted
only when no other response is held. `queue_capacity` additionally throttles
untaken chunks (default 64, minimum 16); a coalesced response may exceed this count.
Defaults are 8 HTTP workers, a 32 KiB coalescing gap and a 2 MiB range target.

Blocking `get_chunk_payload` requests are prioritized over speculative prefetches
and may arrive in any order, including from concurrent decode workers. When a
requested range cannot fit, responses with no waiting consumers may be evicted.
An evicted, untaken chunk is fetched again on a later blocking request; chunks
already taken are not republished. `try_get_chunk_payload` only takes ready chunks
and does not trigger a fetch. In-order scans normally avoid refetching.

Both methods now return `PrefetchedChunk` instead of `Arc<Vec<u8>>`. It dereferences
to `[u8]`, implements `AsRef<[u8]>`, and clones cheaply without copying the response.
Every slice or clone keeps the **entire coalesced response** alive and charged until
the last reference is dropped. `response_len()` reports that full length, whereas
`len()` is the chunk's slice length. Eviction cannot release bytes held by callers:
drop payloads and their clones promptly after decoding, before blocking for another
range that needs the same budget. Handles remain valid after the queue is dropped.
`held_bytes()` / `peak_held_bytes()` report current / peak reserved response bytes.

All engine adapters use this core prefetcher; `RemotePrefetchConfig` is a Rust
queue-level API, not an additional SQL, Python or CLI option.

The built-in HTTP transport pins the first successful response's **strong ETag** per URL.
Subsequent range requests send `If-Match` and request `Accept-Encoding: identity`.
HTTP 412 is a terminal read error, not a transient retry. A successful range response
with a changed, missing, or downgraded-to-weak ETag also fails before its bytes enter
caches or decoders, including when a same-size replacement slips past range validation.
Transport clones, parallel reads, and retries share the original validator; they never
silently adopt a new version. Previously cached bytes remain from the original response.
Changing `HttpTransport.url` selects that URL's independent validator; returning to
a previously read URL retains its original pin, including across clones.

Servers supplying only weak ETags or no ETag remain supported with the existing size
and range checks, but those checks **cannot guarantee snapshot consistency**. Use an
immutable/versioned URL for those sources. Custom `RemoteTransport` implementations
are responsible for their own snapshot guarantees. See [HTTP conditional requests](https://www.rfc-editor.org/rfc/rfc9110.html#section-13.1.1).

A server that ignores `Range` returns the whole file, which is held in memory. The
built-in transport accepts such a body only up to 1 GiB
(`http_range::DEFAULT_MAX_FULL_BODY_BYTES`) and fails at open beyond that, before
reading past the limit; a larger announced `Content-Length` fails without reading.
Raise the limit with `DGGS_STREAM_MAX_FULL_BODY_BYTES` (bytes; invalid or zero values
keep the default) or `HttpTransport::with_max_full_body_bytes`.

Reads that do not come from the prefetch queue (the TIFF header, and chunks the
accelerated decoder hands to the generic one) go through a block cache of 128 KiB
blocks (`http_range::DEFAULT_BLOCK_SIZE`). It keeps at most 512 blocks, 64 MiB
(`http_range::DEFAULT_MAX_CACHED_BLOCKS`), and drops the least recently used block past
that, so reading a large file this way does not keep it all in memory. A read spanning
two blocks is fetched directly and not cached. `ByteCache::with_max_blocks` changes the
limit for a cache you build yourself.

Transient failures are retried up to four times, each after a random delay between
half and the full exponential backoff, so concurrent workers do not retry in
lockstep; a numeric `Retry-After` header of up to 30 s lengthens the delay (the
HTTP-date form is ignored). Retried failures include request errors, a connection
error while reading a response body or a body shorter than announced
(`Content-Range` or `Content-Length`). Header, ETag and over-length failures are not
retried. A truncated chunked response without `Content-Length` cannot be detected
and is accepted.

### Remote credentials

The built-in client reads credentials from the process environment. The URL is often
supplied by someone else (a SQL argument, a config file), so each credential is bound to
where it may go:

| Variable | Sent as | Sent to |
| :--- | :--- | :--- |
| `DGGS_STREAM_AUTH_TOKEN` | `Authorization: Bearer <token>` | Only hosts listed in `DGGS_STREAM_AUTH_HOSTS`, over `https://` (or to a loopback host). |
| `DGGS_STREAM_AUTH_HOSTS` | — | Comma-separated hosts allowed to receive the token. An entry is an exact host (`data.example.com`) or, with a leading `.` or `*.`, a domain and its subdomains (`.example.com`). Unset or empty sends the token nowhere. |
| `AWS_SESSION_TOKEN` | `x-amz-security-token` | Only AWS S3 data endpoints or an explicitly configured S3-compatible host (`AWS_ENDPOINT_URL` / `AWS_S3_ENDPOINT`, including virtual-hosted buckets on its configured scheme and port), over `https://` (or to a loopback host). Ignored when `DGGS_STREAM_AUTH_TOKEN` is set. |
| `AWS_REQUEST_PAYER=requester` | `x-amz-request-payer: requester` | Every request (not a credential). |

Requests are not signed, so `s3://` paths work for public objects and presigned URLs
only. When a server answers 401 or 403 and a configured token was not sent, the error
says why (`DGGS_STREAM_AUTH_TOKEN was not sent: ...`). The scope is resolved for each
request from the transport's current URL. `Authorization` is dropped on any redirect;
`x-amz-security-token` is not, so it can follow a redirect issued by an S3 endpoint.

### Custom byte sources

By default local paths are memory-mapped and remote URLs use the built-in HTTP/S3
client (`http(s)://` and `s3://`; any other `scheme://` path counts as remote but is
rejected by that client). An engine can supply its own byte source instead:

- Implement `io::http_range::RemoteTransport` (`fetch_range(start, end, expected_total)`
  returning exactly those bytes, and `probe(initial_len)` reporting the total size). It must
  be safe to call from several threads, because prefetch and decode workers share it.
- Wrap a closure that opens one in `RemoteSourceFactory::new(|path| ...)`, building the
  source with `RemoteHttpSource::from_transport(path, Box::new(transport))`.
- Set `MultiResolutionConfig::remote_source_factory`, or call
  `GeoTiffStreamReader::open_with_remote_source_factory` /
  `MosaicReader::open_with_remote_source_factory`.

When a factory is set it opens **every** path, local ones included, and the prefetcher,
cache and coalescing work on top of it unchanged. The DuckDB 2.0 build uses this to read
through DuckDB's file system (`SET dggs_stream_use_duckdb_fs = true`). A reader keeps the
factory it was opened through (`GeoTiffStreamReader::remote_source_factory`), and its CRS
reads a `+nadgrids` grid file through the same factory
(`CrsTransformer::from_crs_or_epsg_with` / `from_proj_string_with`).

### Mosaic decoder cache

`PrefetchedMosaicReader` keeps at most `MAX_OPEN_DECODERS_PER_WORKER` (16) TIFF
decoders per worker, dropping an evicted decoder before opening its replacement.
It evicts the cached tile whose next chunk is furthest away in the global job
order, preferring tiles with no remaining chunks. Unlike LRU, this avoids a miss
on every chunk when a latitude band repeatedly visits more than 16 tiles.
Each worker advances past predicted uses already assigned to other workers;
the predictions are exact for a single worker, not worker-specific scheduling.
Decoding and result delivery remain in their original order, so queue and byte
budget backpressure are unchanged.

For mosaics with more than 16 tiles, a shared index adds one `usize` per chunk
reference (8 bytes on 64-bit platforms), with a temporary `usize` per tile while
building it. Smaller mosaics do not allocate this index. Decoder state and this
metadata are separate from the decoded-buffer and aggregation budgets.

### Overlap ownership cost

Mosaic planning first compares each chunk's source-coordinate footprint with
the other tiles built from the same CRS definition. Because affine raster
footprints are comparable before any projection to WGS84, disjoint projected
tiles can be rejected even when the CRS has no certified WGS84 bounds;
longitude-periodic cylindrical rasters test integer branch translations. Mixed
or incomparable CRSs fall back to the conservative WGS84 rejection bounds.

With `OverlapRule::Cutline`, each sample in an overlapping chunk is compared
against every other tile's center. Center unit vectors are cached on each
`TileDescriptor`, so a comparison costs a few multiplies (about 1 ns), and the
exact containment test, which may inverse-project, runs only for tiles whose
center is nearer. Consecutive tiles built from the same CRS definition share one inverse
projection of the sample within an ownership check. `First` checks containment
against lower-index tiles. Both remain linear in tile count per overlapping
sample; only chunks flagged `has_overlap` pay it. The `profile_hotspots`
example measures this scaling.

### Calling from a Rayon pool

A streamer driven from a worker of another Rayon pool cannot run kernel waves
on that pool without risking deadlock (see `aggregation_workers`):

- `aggregation_workers: None` runs every batch **serially** on the calling
  thread, about 2.5× slower than a direct call with 4 workers in the
  `profile_hotspots` example, at every budget.
- `aggregation_workers: Some(n)` hands each batch to the dedicated pool through
  a short-lived helper thread, roughly one thread spawn (≈40 µs) per batch. That
  is a few percent at budgets of 16 MiB and above, but grows as small
  `aggregation_budget_bytes` shrink windows (3.4× slower at 256 KiB).

So when calling from inside a Rayon pool, set `aggregation_workers` and keep the
aggregation budget at its default or larger. Calls from ordinary threads,
including DuckDB's scan threads, are unaffected.

Overlay scans are the exception to the second bullet. Unless
`aggregation_workers` is `Some(1)`, an overlay scan also clips fine-resolution cells on the
shared pool ([Parallel overlap calculation](../transfer-modes.md#parallel-overlap-calculation)),
but only from an ordinary thread: called from a Rayon worker, its cell clipping
stays serial, because queuing it there could stall an unrelated query that waits
on the caller's engine lock. Output is identical either way.

Transfer scans (`interpolate` and `overlay`, including WGS84 ground-area overlay)
decode and fetch chunks asynchronously, as the horizon scans do. `decode_workers`
and `fetch_workers` size the pools, `prefetch_chunks` the lookahead, and
`decode_budget_bytes` bounds the decoded buffers being decoded, queued, held by the
current window and idle for reuse. Blocks are planned so that each window's chunk
rows fit the budget, at their decoded size: a single-band raster without an
internal mask keeps each row window in its native sample type, so interior spans
are summed without widening to `f64`, while masked or multi-band rasters count the
widened `f64` chunks and window. A window never reads less than one chunk row (plus
an interpolation margin), so a raster whose chunk row alone exceeds the budget holds
that much instead. Window chunks stay charged while the window is read, so a run of
blocks prefetches only when its largest window plus one chunk of lookahead fits the
budget; otherwise it reads serially, holding only the window's chunks. A widened
window's `f64` copies stay resident after the prefetcher recycles their raw buffers,
so they come out of the prefetcher's share of the budget. Interpolation samples
beyond a window's margin (sub-cell sampling, or a stencil reaching into a
neighboring file) are read through windows of their own for the rest of the block.
Those windows reuse chunks the block's window already decoded, span no more chunk
rows than the budget the block's window leaves, and are charged to the prefetcher's
budget, holding back its lookahead, until the block ends. Results match
the single-worker scan, and a smaller budget changes only the block sizes.

### Partitioned scans

![Left: a 12×8 TIFF tile grid split into four disjoint partitions (Tasks 0 to 3) overlaid with hexagons; 130 interior cells (84%) finalize locally with partial_state IS NULL while only 24 seam cells (16%) straddling partition borders emit partial states. Right: zoomed split hexagon sending lossless DGGP partial states from Task 0 and Task 1 into merge_partials() by cell_id before filters run, plus measured 4-partition shuffle shares on a 6144×6144 px raster dropping from 4.6% at H3 res 8 to 0.6% at H3 res 10.](../../assets/partitioned_shuffle.svg)

A mosaic can be split across independent workers (for example Spark tasks) that each
read a disjoint set of chunks, with results identical to a single scan up to
floating-point summation order:

1. **Plan** (driver, metadata only): `plan_partitions(&mosaic, target_chunks)` cuts each
   tile's chunk grid into rectangles of about `target_chunks` chunks, packing small tiles
   together. Each `ScanPartition` serializes with `to_json` / `from_json` and carries a
   fingerprint of the mosaic layout (dimensions, chunk layouts, geotransforms, overlap
   rule and the bbox-pruned chunk list, but not file paths).
2. **Scan** (each worker): reopen the mosaic with the same sources, bbox, CRS override and
   overlap rule (a different mosaic is refused), set `MultiResolutionConfig::partition`
   and drain with `drain_partitioned_into(max, on_record, on_partial)`. Only the
   partition's chunks are decoded; the rest of the pipeline is the single-node one.
3. **Merge**: a finalized cell that no chunk outside the partition can reach is
   *interior* and is emitted as a normal record. Any other cell is *boundary* and is
   emitted as an unfiltered `PartialCell`. Ship partials with `encode_partial_state` (the
   lossless spill format with a versioned `DGGP` header; version 2 adds the continuous sum of squared weights, and states from older releases are rejected, so every worker must run the same release), merge them with
   `PartialMerger::push_encoded` (built by the streamer's `partial_merger(&config)`, or
   `GroundAreaKernel::partial_merger(&config)` for `scan_ground_area`), and
   `finish()` applies the filters to the merged states. It returns a `Result` and fails
   with any error the kernel recorded, such as a ground-area cell overflowing.

For column batches, `columnar::PartitionedBatchReader` (continuous and categorical) and
`columnar::ground_area::GroundAreaBatchReader` (ground-area center scans) add a nullable
`partial_state` column: null for final rows, set for partial rows. Merge the partial rows
of every partition with `columnar::merge_partial_batches_for(kind, ...)`, where
`PartialScanKind` (`Continuous`, `Categorical` or `GroundArea`) names the scan that
produced them and selects the output schema, also for empty input. States of another
kind are rejected. `merge_partial_batches(batches, categorical, ...)` is the older
two-kind form.

Classification is conservative: a cell is interior only when its padded lat/lon box misses
the certified bounds of every outside chunk (`rejection_bounds`). Uncertified CRS bounds
and cells near a pole or across the antimeridian count as boundary, which is always
correct and only adds merge work. The test runs once per finalized cell, and an
ancestor-level cache settles most interior cells without computing their boundary.
Boundary cells are a perimeter effect and shrink as partitions grow. `partition_cell_counts()`
reports the split.

Partitioning adds no measurable CPU. The `partition_overhead` example scans a 6144 x 6144 px
f32 raster (576 tiles of 256 px) once, then as all partitions plus the merge, and compares
total process CPU time (median of 5 interleaved runs, 4 vCPUs):

| resolutions | 4 partitions (144 tiles each) | 16 partitions (36 tiles each) |
| :--- | :--- | :--- |
| 8 | 0.99x CPU, 4.6% boundary cells | 0.98x, 13.2% |
| 10 | 0.99x, 0.6% | 1.01x, 1.9% |
| 7, 8, 9 | 0.97x, 2.3% | 1.02x, 6.8% |

Ratios within a few percent of 1.0 are run-to-run noise on that machine. The merge takes
milliseconds (under 3 ms for about 35,000 boundary cells at resolution 10).

```bash
cargo run --release -p dggs-stream-core --example partition_overhead -- [--quick] [--json out.json]
```

Child compaction cannot be combined with a partition (sibling groups may span
partitions), and record-only reads (`drain_completed_into`, `fetch_next_batch`) are
refused so partials cannot be dropped silently.

## Points, Lines and Polygons

The same cells and output schemas for inputs that are not rasters. Every input, rasters
included, is read through a [`ChunkSource`](../../crates/dggs-stream-core/src/source.rs):
ordered chunks plus a bound on everything still unread (an `EvictionKey`: latitude, raster
rows, column bands or event time), so cells finish before the input ends. See
[Future Directions](../future-directions.md) for the design.

| API | What it does |
| :--- | :--- |
| `source::PointBatches`, `BoundedBatches`, `EventTimeBatches` | Point batches (unordered, or sorted north to south and checked as read), GeoParquet lines and polygons in row-group bbox order, and a live feed with a watermark and tumbling, sliding or session windows (`EventTimeWindows`) |
| `points::PointsConfig`, `PointAggregator` | Points onto cells at several resolutions, with values, weights, classes, accuracy spreads and quantiles, in a budgeted cell store that spills to disk; `run` or `next_output` over a `ChunkSource`; `partial` states merge across windows or workers |
| `points::WindowedPointAggregator` | The same per event-time window, emitting each window once the watermark passes it |
| `points::GeometryAggregator`, `GeometryWeight` | Lines and polygons as weighted shares of the point aggregator: by area or length fraction (`Fraction`, conserving totals), `Area` in m² or `Length` in meters; optional dasymetric weights from a cell table |
| `geometries::polygon_shares`, `line_shares` (and `_wkb` forms) | One feature's cells with each cell's area or length and fraction, summing to 1 |
| `stays::find_stays` | Stay-point detection on a track (radius, minimum duration, optional maximum gap) |
| `anonymize::rollup_k_anonymous_stream` | k-anonymous rollups: cells with fewer than `k` distinct entities roll up to their parents (`RollupConfig`, `RollupMode`, `RollupStats`) |

The Python functions (`points_to_cells`, `geometries_to_cells`, `stay_points`,
`rollup_k_anonymous`, ...), the CLI's `points` and `geometries` and DuckDB's point functions
are thin layers over these. The [Module Architecture](../module-architecture.md#chunk-sources--sourcers)
lists the files.

## Columnar Model

| Type | Role |
| :--- | :--- |
| `ArrowDataType` | `UInt64`, `Int64`, `UInt8`, `Float64`, `Boolean`, `Utf8`, `Binary`, with their Arrow C format strings (`L`, `l`, `C`, `g`, `b`, `u`, `z`). |
| `ColumnField`, `ColumnSchema` | Named, typed, nullable fields. `ColumnSchema::continuous(&quantiles)`, `categorical_wide()` and `categorical_long()` are the canonical schemas (listed in the [overview](README.md#output-schemas)). `project(&[usize])` and `index_of(name)` support projection. |
| `ColumnArray` | One typed column (`values` + optional `validity: Vec<bool>`), with `len`, `slice`, `null_count`. |
| `RecordBatch` | `schema` + `columns` + `num_rows`. `try_new` validates column count, types and lengths. `from_continuous_records` / `from_categorical_wide_records` build batches from streamer records, materializing only the projected columns (so `h3_hex` and `wkb` are not formatted when not selected). |

### Batch readers

```rust
use dggs_stream_core::aggregator::multi_horizon::MultiResolutionConfig;
use dggs_stream_core::columnar::{CategoricalBatchReader, CategoricalFormat, ContinuousBatchReader};
use dggs_stream_core::raster::mosaic::resolve_raster_sources;

let paths = resolve_raster_sources("dem.tif")?;
let mut config = MultiResolutionConfig::new(vec![7, 8]);
config.custom_crs = Some("EPSG:4326".into());

// projection = Some(vec![0, 2]) -> only h3_index and mean
let reader = ContinuousBatchReader::open(&paths, &config, Some(vec![0, 2]), 2048, Some(10_000))?;
for batch in reader {
    let batch = batch?;
    // batch.columns[0], batch.columns[1] ...
}

let cat = CategoricalBatchReader::open(&paths, &config, CategoricalFormat::Long, None, 2048, None)?;
```

- `batch_size` is clamped to at least 1 and counts output rows. Continuous and
  categorical wide readers emit one row per cell, so each `next()` drains up to
  `min(batch_size, remaining_limit)` completed cells.
- Categorical long readers emit one row per `(cell, category)`. Each `next()` fills
  up to `min(batch_size, remaining_limit)` rows by draining one completed cell at a
  time, resuming any partially emitted cell before draining another. Categories
  within a cell are sorted, contiguous, and may span batches; batches are full
  unless EOF or the limit is reached. Cells with `total_count <= 0` are skipped.
- `limit` counts output rows: cells for continuous/wide output, unnested category
  rows for long output. A long-format limit may stop mid-cell without expanding
  that cell's remaining rows or draining the next cell.
- `ContinuousBatchReader::open` builds per-cell quantile sketches only when the
  projection selects a quantile column (full-schema index 10 and up), or when
  `projection` is `None`. The schema still lists every configured quantile column;
  `tracks_quantiles()` reports whether sketches are being built, and the public
  `columnar::quantiles_projected(projection, n)` applies the same rule. DuckDB applies
  it to its own projection (which includes columns referenced by `WHERE`).
- `from_streamer(...)` accepts a streamer you built yourself (for example with custom
  sampling, spectral formulas or remapping). Its sketch tracking is whatever that
  streamer's config requested.

#### Public long-format cursor

`dggs_stream_core::aggregator::multi_horizon::{CategoricalLongCursor, CategoricalLongRow}`
provides the incremental expansion shared by the core and DuckDB long readers:

- `CategoricalLongCursor::new(with_entropy)` controls per-cell entropy computation.
- `load(&MultiCategoricalRecord)` replaces any unconsumed rows with one cell's
  categories, sorted by category, reusing the entry buffer across cells.
- `remaining()` reports the current cell's unconsumed category rows.
- `emit_into(max_rows, callback)` emits at most that many `CategoricalLongRow`s and
  returns the number emitted; subsequent calls resume the same cell.

For a cell with 300 categories and `batch_size = 32`, the reader drains that one
cell and returns its first 32 rows, retaining the remaining categories for later
batches. Pending expansion state is bounded by the largest single cell's category
count, separate from the output batch and the streamer's aggregation budget.
The core and DuckDB long readers compute entropy only when `shannon_entropy` or
`entropy` is projected (full-schema indices 7 and 8); a cursor constructed with
`with_entropy = false` puts `NaN` in `CategoricalLongRow::entropy`.

#### Batched quantile evaluation

`QuantileSketch::quantiles_batch(&targets, min, max)` answers several quantiles with
one sorted sweep of a sketch's bins, returning exactly what `quantile(q, min, max)`
returns for each target in input order. Targets may be unsorted or repeated; NaN
targets yield NaN, `q <= 0` yields `min` and `q >= 1` yields `max`.

Each nonzero normal value goes to a logarithmic bucket about 2% wide, and a quantile
is interpolated inside the bucket its rank falls in. That bounds the relative error at
about 2.02% (`gamma - 1` with `gamma = 1.01 / 0.99`) at any magnitude, including values
far below 1; estimates are also clamped to the cell's exact `min` and `max`. Only zero and
subnormal magnitudes (below `quantiles::ZERO_THRESHOLD`, which is `f64::MIN_POSITIVE`)
are counted in the exact zero bucket. Data spanning many orders of magnitude keeps
about 115 buckets per decade per sign. When `min == max` exactly, every quantile is
`min`. NaN, infinite and non-positive weights are ignored by `update`.

`dggs_stream_core::aggregator::multi_horizon::QuantilePlan` builds on it for
`QuantileTarget` lists: `QuantilePlan::new(&targets)` deduplicates the probabilities
(IQR shares p25/p75 with any explicit targets), and
`evaluate_into(&ContinuousAccumulator, &mut Vec<f64>)` writes one value per target, equal to
`ContinuousAccumulator::quantile` / `iqr` (NaN when the accumulator has no sketch). The core
continuous reader and the DuckDB scan evaluate all projected quantile columns of a
cell this way. Plans with just one distinct probability use the scalar sketch
query directly (including repeated projections of that probability), avoiding the
batch query's result and rank-vector allocations. Empty plans skip evaluation.
The `single_quantile` Criterion group compares scalar, batch and plan queries for
p50/p90 on small positive and larger mixed-sign sketches; these are query-only
microbenchmarks, not whole-raster throughput measurements.

### Arrow C Data / C Stream interface

[`columnar/arrow_c.rs`](../../crates/dggs-stream-core/src/columnar/arrow_c.rs) implements the
`#[repr(C)]` `ArrowSchema`, `ArrowArray` and `ArrowArrayStream` structs from the Arrow
[C Data](https://arrow.apache.org/docs/format/CDataInterface.html) and
[C Stream](https://arrow.apache.org/docs/format/CStreamInterface.html) specifications,
with `release` callbacks that free Rust-owned buffers.

- `ArrowSchema::from_column_schema(&schema)` exports a struct-typed schema.
- `ArrowArray::from_record_batch(batch)` moves a batch into C-owned buffers (validity is
  converted to Arrow bitmaps; UTF-8 and binary use 32-bit offsets).
- `ArrowArrayStream::from_iterator(schema, iter)` wraps any
  `Iterator<Item = Result<RecordBatch>> + Send + 'static`. Batches are produced lazily on
  each `get_next`; an iterator error is surfaced through `get_last_error`.
- `unsafe stream.collect_batches()` imports a stream back into Rust (used in tests and by
  in-process consumers).

This is the interface the Python bindings hand to PyArrow/Polars as PyCapsules and the
DataFusion adapter returns from `ExecutionPlan::execute_arrow_c_stream`.

### `DGGSIPC1` stream and NDJSON

[`columnar/ipc.rs`](../../crates/dggs-stream-core/src/columnar/ipc.rs) provides a small,
dependency-free binary format for piping batches between processes. **It is not the Apache
Arrow IPC format**; read it with `read_ipc_stream` (Rust) or a reader written against the
layout below.

```text
"DGGSIPC1"                      8-byte magic
u32 n_fields
  repeat n_fields: u32 name_len, name bytes, u8 type_tag, u8 nullable
repeat per non-empty batch:
  u8 1                          batch marker
  u32 num_rows
  repeat per column:
    u8 has_validity [u32 len, len × u8 (0|1)]
    values: u64/i64/f64 little-endian, u8 raw, bool as u8,
            utf8/binary as (u32 len, bytes) per row
u8 0                            end of stream
```

Type tags: `1` UInt64, `2` Int64, `3` UInt8, `4` Float64, `5` Boolean, `6` Utf8, `7` Binary.

`write_jsonl_stream` writes one JSON object per row (`JSONEachRow`). Null and non-finite
floats become `null`; binary columns (`wkb`) are lowercase hex strings.

## Shared Helpers: `scalar_ops`

| Function | Purpose |
| :--- | :--- |
| `parse_resolutions_str(s)` | Lenient: splits on commas/whitespace, drops invalid entries and values > 15, sorts, dedups. |
| `try_parse_resolutions_str(s)` | Strict: `None` if any entry is invalid or the list is empty (used by the CLI). |
| `parse_bbox_str(s)` | `"min_lon,min_lat,max_lon,max_lat"` → `[f64; 4]`; `None` unless exactly four numbers. |
| `estimate_raster_cardinality(paths, resolutions)` | Planner estimate of emitted cells from the first raster's extent and `H3_AREA_M2`. |
| `h3_to_string`, `string_to_h3`, `try_string_to_h3`, `h3_to_lat`, `h3_to_lng`, `h3_get_resolution`, `h3_is_valid_u64`, `h3_is_valid_str`, `h3_to_wkb_u64`, `h3_to_wkb_str`, `h3_cell_to_parent_u64`, `h3_cell_to_parent_str` | The scalar helpers every engine exposes. Invalid-input behavior is listed in the [overview](README.md#scalar-helpers). |
| `h3_polygon_to_cells_wkb(wkb, res, mode) -> Result<Vec<u64>, PolygonToCellsError>` | Polyfills a WKB `POLYGON`/`MULTIPOLYGON` with h3o (`h3o` `geo` feature) and returns the cells sorted and deduplicated. `PolygonToCellsError` is `InvalidResolution`, `InvalidGeometry` or `TooManyCells` (over `POLYGON_TO_CELLS_MAX_CELLS`). |
| `GridKind` (`H3`, `A5`, `S2`, `Healpix`), `grid_lonlat_to_cell`, `grid_to_lat`, `grid_to_lng`, `grid_get_resolution`, `grid_is_valid_str`, `grid_to_wkb_u64`, `grid_cell_to_parent_u64`, `grid_polygon_to_cells_wkb_into(grid, wkb, res, mode, out)` | The scalar helpers on any grid. Resolution ranges: H3 0–15, A5 and S2 0–30, HEALPix 0–29. S2 ids are 64-bit S2 cell ids; HEALPix ids are NUNIQ (`grid::healpix_encode(depth, pixel)` = `4 * 4^depth + pixel`, `healpix_decode`). S2 and HEALPix polygon fills test cells against the polygon in lon/lat degrees. A scan picks its grid with `MultiResolutionConfig::with_grid`. |
| `parse_containment_mode(s)`, `POLYGON_CONTAINMENT_MODES`, `ContainmentMode` | Mode names → h3o `ContainmentMode` (see the [mode table](../sql-api-reference.md#containment-modes)). |
| `encoding::cell_to_wkb(cell, &mut WkbBuf)`, `h3_index_to_wkb` | Cell geometry into a `WKB_BUF_LEN`-byte stack buffer: `Polygon`, or `MultiPolygon` cut at ±180°, or a polar cap ([cell geometry](../sql-api-reference.md#cell-geometry)). |
| `encoding::wkb_to_multipolygon(bytes)` | WKB/EWKB `POLYGON`/`MULTIPOLYGON` reader (either byte order; Z/M skipped) → `geo_types::MultiPolygon`. |

## File Exporters

| API | Output |
| :--- | :--- |
| `ParquetWriter::write_continuous_streamer_to_parquet(streamer, path, ParquetExportConfig)` / `write_categorical_streamer_to_parquet` | Parquet or OGC GeoParquet 1.1 (`config.geoparquet`); the file is published only after the stream completes successfully. |
| `PmtilesTiler::process_raster_source_to_pmtiles(source, path, config)` / `process_categorical_source_to_pmtiles` | PMTiles v3 archive with one zoom range per requested resolution. See [PMTiles & Multi-Resolution](../pmtiles.md). |
| `zarr::ZarrPyramidWriter::create(source, output, &ZarrOpenOptions, &ZarrPyramidConfig)` → `advance()` until it returns `true` | HEALPix [Zarr pyramid](../../README.md#climate-cubes-to-zarr-pyramids) of a Zarr or Kerchunk climate cube: a local directory with one Zarr v2 store per level, each variable over `(time, cell)`. `ZarrPyramidConfig::new(max_level)` writes levels 0 to `max_level` of the area mean. The directory gets its name only once complete; with `config.resume`, an unfinished one is kept and continued. Layout and options: [`write_zarr_pyramid`](../polars-api-reference.md#write_zarr_pyramid). |
| `transcode::process_parquet_to_pmtiles` / `process_parquet_to_pmtiles_for` | Pre-aggregated DGGS Parquet → PMTiles. An explicit `cell_column_name` that isn't in the schema returns `Err` listing available columns. `None` auto-detects a grid-specific column or `cell`/`hex`; ambiguous names require `process_parquet_to_pmtiles_for(..., Some(grid))`. |
| `PmtilesTiler::export_features(grid, features, path)` | PMTiles v3 from `CellFeature`s in any order, with bounded memory (external sort by latitude, 256 MiB buffer). Invalid cell IDs are counted in `PmtilesExportSummary::invalid_features_dropped`, and `(cell, zoom)` pairs skipped by the per-cell tile cap in `PmtilesExportSummary::capped_cells`. |
| `pmtiles::ExternalFeatureExport::new(budget_bytes, spill_dir)` → `push(feature)` → `finish(path)` / `finish_into(writer)` | The exporter behind `export_features`, with a custom buffer budget, spill directory (created only when a run is spilled) and output; `finish_into` streams the archive to any `std::io::Write`, such as a database file system. Each resolution present fills a band of zooms up to the next finer one (`pyramid::zoom_bands_for_resolutions`). See [zoom bands and the tile cap](../pmtiles.md#zoom-bands-for-h3-tables). |
| `ExternalFeatureExport::with_zoom_limits(min_zoom, max_zoom)` | Clips those bands to `min_zoom..=max_zoom` (either may be `None`); a resolution whose band lies wholly outside is not tiled. DuckDB `COPY ... (min_zoom, max_zoom)` and SedonaDB's export use it. |
| `pmtiles::pyramid::for_each_cell_tile_mercator(center, vertices, z, f)` | Calls `f(x, y)` for each tile a cell covers at zoom `z` and returns how many it emitted. A cell covering more than `MAX_TILE_OPS_PER_CELL_ZOOM` (65,536) tiles is skipped and `0` is returned; the tilers report such skips as `cells_over_tile_cap` in the archive metadata, and `PmtilesTiler::export_features`, `ExternalFeatureExport` and the Parquet transcoder also return the count as `PmtilesExportSummary::capped_cells`. See [Cell Geometry in Vector Tiles](../pmtiles.md#cell-geometry-in-vector-tiles). |
| `PmtilesWriter::new_in(..., spill_dir)` / `finish_into(writer)` | Low-level archive writer: tile spill file in a chosen directory, and the finished archive streamed to any writer (`finish(path)` writes atomically via a temporary file next to `path`). |

## Errors

All fallible APIs return `dggs_stream_core::error::Result<T>` with `DggsStreamError`
(`StreamFailed`, `Io`, `Tiff`, `InvalidMetadata`, `CrsNotDetected`, `CrsProjectionFailed`,
`CrsError`, `UnsupportedEpsg`, `Proj`, `H3Error`, `InvalidParameter`, `DuckDbError`).
`safe_panic_payload_to_string` turns a caught panic payload into a message without letting
a secondary panic escape; every adapter uses it at its FFI boundary.

## Cargo Features

| Feature | Effect |
| :--- | :--- |
| `stream-profile` | Enables per-sample worker instrumentation. Stream-level `StreamProfile` counters (including `waves`, `bridged_waves`, `serial_waves` and memory peaks) are always available. The root crate forwards the feature to core and DuckDB. |
| `test-hooks` | Exposes test-only synchronization hooks (for example `OrderedPrefetchQueue::wait_for_blocked_job`) to other workspace crates' tests. Not for release builds. |

### JPEG imagery

For standard full-range, three-sample 8-bit JPEG/YCbCr TIFFs, the chunk reader returns interleaved RGB. Band 1 is red, band 2 is green, and band 3 is blue. Subsampled images require centered chroma positioning. These semantics also apply to statistics and HTTP scans.

---

<!-- page-nav: written by scripts/docs_nav.py; edit the page list there -->

[← Command Line](cli.md) · [Back to README](../../README.md) · [Engineering Architecture →](../engineering.md)
