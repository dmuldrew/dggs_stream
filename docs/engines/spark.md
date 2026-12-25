# Apache Spark & Apache Sedona

[← Back to Engine Overview](README.md) · [Python & Polars](python-polars.md) · [Core Engine](core.md#partitioned-scans)

dggs_stream runs on Apache Spark through its Python package. There is no Spark plugin or JVM
code: each Spark task opens the raster with the `dggs_stream` native library and hands Arrow
batches to Spark. On Spark 4.0+, `dggs_stream.spark` registers a `dggs_stream` data source
(`spark.read.format("dggs_stream")`); on any Spark version the same steps can be written with
`mapInArrow`. A raster is split into **partitions** of TIFF tiles or
strips, so many executors read one raster in parallel without reading any pixel twice, and
the result is identical to a single scan (up to floating-point summation order).

Apache Sedona adds spatial SQL on top: the cells' WKB loads as Sedona geometry, and
Sedona's H3 functions (h3-java) use the same 64-bit cell ids as dggs_stream, so they join
directly onto the aggregated cells.

Apache Sedona on Spark is separate from **SedonaDB**, the single-node DataFusion engine,
which has its own native adapter (`dggs-stream-sedona`, see
[DataFusion & SedonaDB](datafusion.md#using-with-apache-datafusion-and-sedonadb)).

## How it works

```mermaid
flowchart LR
    D["Driver<br/>plan_partitions()<br/>(metadata only)"] --> T1["Task 1<br/>RasterArrowStream(partition=spec)"]
    D --> T2["Task 2"]
    D --> TN["Task N"]
    T1 & T2 & TN --> F["Final cells<br/>(partial_state IS NULL)"]
    T1 & T2 & TN --> P["Edge cells<br/>(partial_state set)"]
    P --> S["Shuffle by cell index<br/>merge_partials()"]
    F & S --> C["Cells"]
```

1. **Plan on the driver.** `dggs_stream.plan_partitions(path, target_chunks=N)` reads only
   the raster's metadata and returns one JSON spec per partition: a rectangle of the TIFF
   chunk grid plus a fingerprint of the raster layout.
2. **Scan one partition per task.** `RasterArrowStream(path, resolutions, partition=spec)`
   aggregates that partition's pixels and adds a nullable `partial_state` column.
3. **Keep final cells, merge edge cells.** Rows with a null `partial_state` are complete.
   The others are cells that another partition also reaches: shuffle them by cell index so
   every share of a cell meets in one task, and combine them with
   `dggs_stream.merge_partials`. Edge cells are typically a few percent of the output.

![Left: a 12×8 TIFF tile grid split into four disjoint partitions (Tasks 0 to 3) overlaid with hexagons; 130 interior cells (84%) finalize locally with partial_state IS NULL while only 24 seam cells (16%) straddling partition borders emit partial states. Right: zoomed split hexagon sending lossless DGGP partial states from Task 0 and Task 1 into merge_partials() by cell_id before filters run, plus measured 4-partition shuffle shares on a 6144×6144 px raster dropping from 4.6% at H3 res 8 to 0.6% at H3 res 10.](../../assets/partitioned_shuffle.svg)

### Partitioned weighted overlay

Use `dggs_stream.spark.read(spark, path, resolutions=[8], transfer="overlay",
valid_coverage_threshold=0.75)` for a continuous single-band scan. Each task reads
its assigned TIFF chunks. For H3 on WGS84 tiles, a worker can finalize a cell
when its padded footprint is clear of every other partition's chunks. The final
row has a null `partial_state`. Uncertain and projected footprints produce
partial rows and receive their coverage and value filters at the reducer.

A partial carries both valid pixel area (the weighted count) and total covered
pixel area, including NoData. The reducer applies the coverage threshold and
statistics filters after combining all contributions. In the example a cell
qualifies when valid pixels account for at least 75% of its covered area.

For a large overlay, caching the partitioned scan lets the DataFrame merge
shuffle only the remaining partial rows. Keep the cache through the action.

```python
dggs_stream.spark.register(spark)
parts = (spark.read.format("dggs_stream").option("resolutions", 11)
         .option("transfer", "overlay").option("target_chunks", 16).load(path).persist())
try:
    cells = dggs_stream.spark.merge_partials(parts)
    cells.write.parquet(output_path)
finally:
    parts.unpersist()
```

The [overlay shuffle benchmark](../../examples/sedona_spark/cluster/overlay-shuffle.md)
measures how this tradeoff varies with partition size and cell resolution.

## Setup

Every executor needs the `dggs_stream` Python package (with its native library) and
`pyarrow>=15`, and must be able to open the raster path: a file system that all executors
mount at the same path, or an `http(s)://` / `s3://` URL that dggs_stream reads directly
(see [Remote COG & S3 streaming](python-polars.md#remote-cog--s3-streaming)).

The quickest start is the `sedona` Docker image, Apache Sedona 1.9.1 (Spark standalone,
PySpark, Sedona and JupyterLab) with the locally built `dggs-stream` wheel:

```bash
docker compose up --build sedona     # JupyterLab on http://localhost:8888, Spark UI on :8090
docker compose exec sedona python3 /opt/dggs_stream/examples/dggs_stream_spark_demo.py --verify
```

`./data` is mounted at `/data`. `SEDONA_DRIVER_MEM` and `SEDONA_EXECUTOR_MEM` (default
`4g` each) size the JVMs. On your own cluster, install the wheel built from
`crates/dggs-stream-python` on every node, as [`Dockerfile.sedona`](../../Dockerfile.sedona)
does.

## The `dggs_stream` data source (Spark 4.0+)

`dggs_stream.spark` implements Spark's Python Data Source API, so a raster loads like any
other source, from Python or SQL:

```python
import dggs_stream.spark

dggs_stream.spark.register(spark)
df = (spark.read.format("dggs_stream")
      .option("resolutions", "8,9")
      .option("target_chunks", 256)
      .load("s3://bucket/dem.tif"))
cells = dggs_stream.spark.merge_partials(df)          # final cells, no partial_state

# Or both steps at once, with the options as Python values:
cells = dggs_stream.spark.read(spark, "dem.tif", resolutions=[8, 9], quantiles="p50")
```

```sql
CREATE TEMPORARY VIEW dem_parts USING dggs_stream
OPTIONS (path 'dem.tif', resolutions '8,9', target_chunks '256');

-- Final cells in SQL alone: dggs_stream_merge is registered by dggs_stream.spark.register
SELECT * FROM dggs_stream_merge(TABLE(dem_parts));
SELECT * FROM dggs_stream_merge(TABLE(dem_parts), 'quantiles=p50, min_count=20');
```

- **One Spark partition per raster partition.** The driver plans with `plan_partitions`
  (metadata only); each Spark task scans one spec, so `df.rdd.getNumPartitions()` is the
  number of planned partitions.
- **Schema.** The scan's columns with Spark's signed types (grid index as `bigint`,
  `resolution` as `smallint`) plus `partial_state` (`binary`). The grid index retains all
  64 bits, so some cell IDs appear as negative numbers in Spark.
- **`merge_partials(df, ...)`** infers the grid from its index column. It shuffles rows
  by that column, passes final rows through and merges the partial rows with
  `dggs_stream.merge_partials`. For an explicitly cached input DataFrame, only partial
  rows shuffle. The raster is scanned
  once. Pass the scan's `categorical`, `ground_area`, `columns`, `quantiles` and filters;
  `read` does this for you. Merge each raster's DataFrame on its own.
- **`dggs_stream_merge(TABLE(t) [, 'name=value, ...'])`** is the same merge as a SQL table
  function (a Python UDTF). It hashes rows into `buckets` groups by the grid's index column (default 64)
  and merges each group in one call. Options: `quantiles`, `min_count`, `min_mean`,
  `max_mean`, `min_majority_fraction`, `categorical` and `ground_area` (both recognized
  from the columns, or for a key-only projection from the partial states, when omitted)
  and `buckets`; the output columns are the input's without
  `partial_state`.
- **Options** have the names and meanings of `RasterArrowStream`: `grid` (default `h3`), `resolutions`,
  `target_chunks` (default 256), `categorical`, `ground_area`, `columns`, `crs`, `nodata`, `bbox`, `band`,
  `sampling`, `transfer`, `valid_coverage_threshold`, `overlap_rule`, `spectral_formula` and its `*_band` options, `quantiles`,
  `remap`, `min_count`, `min_mean`, `max_mean`, `min_majority_fraction`,
  `strict_transforms`. Unknown names and malformed values raise when the DataFrame is
  defined.
- **Filter pushdown (Spark 4.1+).** `register(spark, pushdown=True)` (or setting
  `spark.sql.python.filterPushdown.enabled` before `register`) pushes `resolution`
  comparisons (`=`, `IN`, `<`, `<=`, `>`, `>=`) and `partial_state IS [NOT] NULL` into the
  scan: only matching resolutions are indexed, and only final or only partial rows are
  produced. Both are exact for every row, so Spark drops them from its plan. Spark 4.1
  refuses a reader that implements pushdown while that setting is false, so it is opt-in.
  Spark 4.1.4 and 4.3.0 can apply a pushed filter to another query that reuses the same
  source DataFrame. For example, counting partial rows before merging the original
  DataFrame can silently drop its final rows. Use `register(spark, pushdown=False)`
  before loading a DataFrame you plan to reuse, or load a fresh DataFrame for each
  query when pushdown is enabled. The `dggs_stream.spark.read` helper follows the
  session setting, so set `spark.sql.python.filterPushdown.enabled` to `false` when
  using that helper to avoid pushdown. A scan-isolation fix is part of
  [Apache Spark's SPARK-58551](https://issues.apache.org/jira/browse/SPARK-58551).
- **What is not pushed.** Filters on statistics (`count`, `mean`, `majority_fraction`, ...)
  stay in Spark: before the merge they would see one partition's share of an edge cell, and
  Spark cannot push a filter written after the merge through it. Filter after the merge, and
  narrow the scan with the options (`min_count`, `min_mean`, ...) to do the work in the
  scan. `LIMIT` and column selection also apply after the scan; use `columns` to project.
  The long categorical format is not available with partitions.

The path is one `dggs_stream` source: a file, URL, VRT or glob mosaic (a mosaic is planned
and merged as one raster).

Set `grid` to `a5`, `s2` or `healpix` for another [grid](../grids.md). For projected scans,
keep the grid's index column and `resolution` so the merge can identify each cell.
Partitioned transfer supports single-band continuous weighted overlay.

## A partitioned scan with `mapInArrow`

On Spark 3, or to control each step, write the pipeline with `mapInArrow`. The complete
pipeline is
[`examples/sedona_spark/dggs_stream_spark_demo.py`](../../examples/sedona_spark/dggs_stream_spark_demo.py).
Its steps are importable (`plan`, `distributed_cells`, `register_cells`, `verify`); the
core of it is:

```python
import pyarrow as pa
import dggs_stream

COLUMNS = ["h3_index", "resolution", "mean", "stddev", "count", "min", "max", "wkb"]
SPARK_SCHEMA = ("path string, h3_index long, resolution short, mean double, stddev double, "
                "count double, min double, max double, wkb binary, partial_state binary")

def to_spark(cells, path):
    """Cast to Spark's signed types and add the path; merged rows get a null partial_state."""
    ...

def scan(batches):                           # mapInArrow: (path, spec) rows in, cells out
    import dggs_stream
    for batch in batches:
        for path, spec in zip(batch["path"].to_pylist(), batch["spec"].to_pylist()):
            stream = dggs_stream.RasterArrowStream(path, [8, 9], columns=COLUMNS, partition=spec)
            for cells in pa.RecordBatchReader.from_stream(stream):
                yield to_spark(cells, path)

def merge(batches):                          # mapInArrow after the shuffle
    import dggs_stream
    table = pa.Table.from_batches(list(batches))
    ...                                      # per path:
    yield from (to_spark(b, path) for b in dggs_stream.merge_partials(rows, columns=COLUMNS).to_batches())

tasks = [(p, s) for p in paths for s in dggs_stream.plan_partitions(p, target_chunks=256)]
scanned = (spark.createDataFrame(tasks, "path string, spec string")
           .repartition(len(tasks))
           .mapInArrow(scan, SPARK_SCHEMA).cache())
final = scanned.where("partial_state IS NULL")
merged = (scanned.where("partial_state IS NOT NULL")
          .repartition("path", "h3_index")
          .mapInArrow(merge, SPARK_SCHEMA))
cells = final.unionByName(merged).drop("partial_state")
```

Points that matter:

- **Signed types.** Spark has no unsigned integers. H3 cell ids never set the top bit, so
  `h3_index` casts losslessly to `long`; `resolution` fits in `short`. `merge_partials`
  accepts Spark's signed types (and `large_binary` states) as they come back.
- **Shuffle by path and cell.** Several rasters can reach the same cell ids, and their
  partial states must not mix: repartition by `("path", "h3_index")` and merge each path's
  rows separately. Two overlapping rasters are part of the test suite.
- **Keep the batches' own schema in the merge.** After `IS NOT NULL`, Spark marks
  `partial_state` non-nullable; build the table from the incoming batches rather than a
  fixed schema.
- **Same options on both sides.** Scan every partition with the same path, `crs`, `bbox`
  and `overlap_rule` used to plan it (a spec refuses another raster layout or bbox). Pass
  the scan's `categorical`, `ground_area`, `columns`, `quantiles` and filters (`min_count`,
  `min_mean`, `max_mean`, `min_majority_fraction`) to `merge_partials` too, so merged rows
  have the same columns and pass the same filters. With `ground_area`, `min_count` applies
  to the pixel count and the mean bounds to the area-weighted mean; ground-area overlay has
  no partial states, so `ground_area` partitions need center assignment. Pixel options (`band`, `sampling`, `remap`,
  spectral formulas) are already applied to the partial states.
- **Partition size.** Aim for a few hundred chunks per partition (`target_chunks`). Only
  tiled or striped rasters split; a COG is tiled. A raster smaller than one partition is
  scanned by one task and needs no merge.
- **Not with partitions:** `limit`, the long categorical format and child compaction. A
  projection must keep `h3_index` and `resolution`.

All partitions of one scan must run the same dggs_stream release: the partial-state
encoding is versioned, and a worker refuses states from another version.

## Spatial SQL with Sedona

Register the cells with a geometry column built from dggs_stream's WKB (cell boundaries in
lon/lat, WGS84):

```python
cells.selectExpr("*", "ST_GeomFromWKB(wkb) AS geom").drop("wkb").createOrReplaceTempView("cells")

sedona.sql("""
    SELECT path, resolution, count(*) AS cells, avg(mean) AS avg_mean
    FROM cells GROUP BY path, resolution
""").show()
```

Sedona's H3 functions produce the same ids, so they join without conversion:

```sql
-- Cells within ~2 km of the raster's center, found with Sedona's own H3 cover
WITH area AS (
  SELECT explode(ST_H3CellIDs(ST_Buffer(ST_Centroid(ST_Envelope_Aggr(geom)), 0.02), 9, true)) AS h3_index
  FROM cells WHERE resolution = 9
)
SELECT c.h3_index, c.mean, c.count
FROM cells c JOIN area a ON c.h3_index = a.h3_index
WHERE c.resolution = 9;
```

The test suite checks this agreement on every cell: `ST_H3CellIDs` of each cell's centroid
returns that cell, and `ST_H3ToGeom` gives a polygon whose centroid is within 1e-9° of
dggs_stream's.

## Performance

Partitioning adds no measurable CPU inside dggs_stream (0.97×–1.02× total CPU in the
`partition_overhead` benchmark, see [Partitioned scans](core.md#partitioned-scans)). What
Spark adds is per-job and per-task overhead: scheduling, a Python worker per task, Arrow
transfer to the JVM and the shuffle of the merge.

### Measured on a local multi-container cluster

The `spark-cluster` Compose profile (below) runs a standalone master, N workers with 2 CPUs
each and a driver container on one machine (Apple Silicon, Docker with 10 CPUs and 8 GB).
[`cluster/benchmark.py`](../../examples/sedona_spark/cluster/benchmark.py) timed
`dggs_stream.spark.read(...).count()` on a 6144 × 6144 float32 raster (37.7 M pixels, 576
tiles of 256 px, resolution 9, 135,293 cells, identical in every run); median of 3 after a
warm-up (November 2026):

| Setup | Partitions | Wall time | Speedup |
| :--- | ---: | ---: | ---: |
| dggs_stream alone, one process, 2 CPUs | — | 4.78 s | — |
| dggs_stream alone, one process, 10 CPUs | — | 2.15 s | — |
| Spark, 1 worker (2 cores) | 2 | 5.61 s | 1.00× |
| Spark, 2 workers (4 cores) | 4 | 3.39 s | 1.65× |
| Spark, 3 workers (6 cores) | 7 | 2.81 s | 2.00× |
| Spark, 4 workers (8 cores) | 9 | 2.63 s | 2.13× |
| Spark, 1 worker, 36 partitions of 16 tiles | 36 | 8.29 s | — |
| Spark, 4 workers, 36 partitions of 16 tiles | 36 | 3.19 s | — |

What this shows, and what it does not:

- **Partition size matters most.** On one worker, 36 small partitions (about 1 M pixels,
  ~0.1 s of work each) took 8.29 s; 2 partitions took 5.61 s. Each extra task costs on the
  order of 0.1 s, so give every partition several seconds of work: tens of millions of
  pixels, or a few hundred 256–512 px tiles (`target_chunks`).
- **Spark's fixed cost is about 0.8 s here** (1 worker with large partitions: 5.61 s against
  4.78 s for one process on the same 2 CPUs). On large rasters it is negligible.
- **Scaling is good from 1 to 2 workers (1.65×) and flattens by 4.** The fit
  `1.2 s + 4.4 s / workers` matches 1 and 2 workers; at 3 and 4 the planner's grid gave
  one more partition than slots (a second wave), and 8 worker CPUs plus the driver nearly
  fill Docker's 10.
- **On one machine, Spark does not beat dggs_stream alone** (2.63 s on 8 cores against
  2.15 s for one process on 10): all workers share one machine's CPUs, memory bandwidth and
  disk. The gain comes from more machines, each with its own CPUs and storage path; this
  cluster cannot measure that.
- `spark.task.cpus=2` (one task per worker, so each task's thread pools have the worker to
  themselves) made no difference at this size.

### Tuning

Each task also runs dggs_stream's own parallel decode and aggregation: aggregation uses
Rayon's thread count, capped at 8, and decoding sizes itself from the cores the container
or machine allows. With several tasks per executor on large machines, give each task more
cores (`spark.task.cpus`) or cap Rayon on the executors
(`spark.executorEnv.RAYON_NUM_THREADS`) if tasks oversubscribe the CPU. On x86-64 clusters,
a wheel built with `.cargo/fma.toml` (CPUs with FMA3) makes H3 indexing about 25–45%
faster; release wheels target the baseline CPU.

### A local multi-node cluster

```bash
docker compose build sedona
docker compose --profile spark-cluster up -d --no-build \
  spark-master spark-worker spark-client --scale spark-worker=3
docker compose exec spark-client sh /opt/dggs_stream/examples/cluster/run_tests.sh   # tests on the cluster
sh examples/sedona_spark/cluster/scaling.sh 4 --target-chunks 72                  # time 1..4 workers
docker compose --profile spark-cluster rm -sf spark-master spark-worker spark-client
```

Executors run in other containers than the driver, so rasters must be on the shared
`/shared` volume (the tests use `DGGS_STREAM_SHARED_DIR`), on `/data`, or at a URL. The
cluster UI is at http://localhost:8091. A standalone application takes every core by
default; `run_tests.sh` caps the test session so the end-to-end test's second application
can start.

## Testing

[`examples/sedona_spark/tests/`](../../examples/sedona_spark/tests) runs the data source,
the `dggs_stream_merge` table function and the demo's `mapInArrow` pipeline on local Spark
4.0 with Sedona,
[`crates/dggs-stream-python/tests/spark/`](../../crates/dggs-stream-python/tests/spark)
checks filter pushdown and grid-aware merges on Spark 4.1, and
[`crates/dggs-stream-python/tests/spark_streaming/`](../../crates/dggs-stream-python/tests/spark_streaming)
runs Structured Streaming point aggregation on plain PySpark 4.0, the latest 4.x and 3.5
(where `stream_points_to_cells` is checked to refuse with a clear error). Every result is compared with an
unpartitioned scan (`points_to_cells` for point streams).

## Structured Streaming for points

`dggs_stream.spark` also supports micro-batch Structured Streaming pipelines from Kafka,
Auto Loader, or file sources into Parquet, Delta Lake, or Apache Iceberg:

1. **Plain cells (`plain_windowed_points`):** Vectorized `cell_udf(resolution, grid="h3")`
   (`pandas_udf`) inside Spark SQL's watermarked tumbling windows.
2. **Batch / Lakehouse `foreachBatch` (`points_to_partials` + `merge_windowed_partials`):**
   Stage 1 calls `points_to_cells(partial=True)` per window slice inside `mapInArrow`,
   bit-casts cell IDs to signed `int64`, and assigns a SplitMix64 `merge_shard`; Stage 2
   repartitions by `(window_start, merge_shard)` and merges via `dggs_stream.merge_partials`.
3. **Stateful cross-trigger streaming (`stream_points_to_cells`):** Spark 4.0+
   end-to-end two-stage pipeline using `applyInPandasWithState`
   (`GroupStateTimeout.EventTimeTimeout`, optionally backed by RocksDB via
   `dggs_stream.spark.configure_streaming(spark)`). Stage 2 incrementally compacts
   incoming partials into a single compacted Arrow IPC state blob per
   `(window_start, merge_shard)` via `merge_partials(..., partial=True)` (keeping
   RocksDB state O(distinct cells) across triggers; the state keeps its earlier
   `batches: array<binary>` schema, now with one element, so queries resume from checkpoints
   written before compaction; PySpark 4.2 and later cannot read an array state, so there it
   is `batch: binary`, and a query needs a new checkpoint when it moves to them), then finalizes and applies filters
   and quantiles once the watermark passes `window_start + window_ms`, emitting in
   `append` mode. Keep `merge_shards` and `window_ms` when a query restarts from its
   checkpoint. State is saved per window start and shard, so another value would return cells
   of open windows in two partial rows. If they changed, the query stops with a `ValueError`
   on its first points, before it saves anything; restart it with the earlier values, or with
   a new checkpoint. A checkpoint from before this check records the values on its next run.

Because each PySpark Python worker is a separate OS process, set
`spark.executorEnv.RAYON_NUM_THREADS=1` (or `cores / tasks_per_executor`) so executors do
not oversubscribe CPU cores. See
[`examples/streaming/spark_streaming_cells.py`](../../examples/streaming/spark_streaming_cells.py)
and [`benchmarks/benchmark_spark_streaming.py`](../../benchmarks/benchmark_spark_streaming.py).
The `sedona-spark` CI job builds the `sedona` image and runs both suites in it (the second
with PySpark 4.1 installed beside the image's Spark 4.0). To run it
locally:

```bash
docker build -f Dockerfile.sedona -t dggs_stream-sedona .
docker run --rm -v "$PWD/examples/sedona_spark:/opt/dggs_stream/examples" dggs_stream-sedona sh -c \
  "pip3 install --break-system-packages pytest && python3 -m pytest -v /opt/dggs_stream/examples/tests"
```

See [Test Coverage](../testing.md#26-partitioned-scans) for what each test checks.

---

<!-- page-nav: written by scripts/docs_nav.py; edit the page list there -->

[← DataFusion & SedonaDB](datafusion.md) · [Back to README](../../README.md) · [Command Line →](cli.md)
