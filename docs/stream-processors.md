# Stream Processors: Kafka and Flink

> **Start here**
>
> - What dggs_stream does in a streaming stack, and what stays with Flink or Kafka: the table below.
> - Choose how much to hand over: [Three Levels of Integration](#three-levels-of-integration).
> - A complete example: [Wildfire Hazard Alerts](#worked-example-wildfire-hazard-alerts).
> - No Flink: [A Micro-Batch Kafka Consumer](#a-micro-batch-kafka-consumer-without-flink).
> - Privacy before sharing: [Privacy-Preserving Mobility and Signal Maps](#worked-example-privacy-preserving-mobility-and-signal-maps).

dggs_stream is not a stream processor. In a streaming stack it is the spatial kernel: it
says which cells a point falls in, with what weight, and how to aggregate and merge cell
statistics. Time, state and delivery stay with the stream processor:

| Concern | Owner |
| :--- | :--- |
| Event time, watermarks, late data, windows | Flink (or the consumer below) |
| Keyed state, checkpoints, exactly-once delivery, Kafka offsets | Flink (or the sink's transactions) |
| Point → cells, accuracy spread, cell ids, parents | dggs_stream (`lonlat_to_cell`, `point_shares`) |
| Mergeable cell statistics (sums, moments, quantile sketches, class counts) | dggs_stream (`points_to_cells(partial=True)`, `merge_partials`) |

For a single feed that needs no exactly-once delivery (a replay of a day's pings, a
socket, one Kafka partition), `points_to_cells(time=..., window=...)` does the windowing
itself: tumbling event-time windows, a watermark that trails the latest time by
`allowed_lateness`, late points dropped and counted, and each window emitted as soon as
the watermark passes it ([Event-time windows](polars-api-reference.md#event-time-windows)).
The rest of this guide is for when a stream processor or a transactional consumer owns
time and state.
[Performance Options](#performance-options) compares the ways to run it, with measured
throughput.

Both examples below live in [`examples/streaming`](../examples/streaming) and are tested
against a batch run over each window's points
([`test_streaming_examples.py`](../crates/dggs-stream-python/tests/pytest/test_streaming_examples.py),
[`test_pyflink_example.py`](../crates/dggs-stream-python/tests/pytest/test_pyflink_example.py)).

## What a Windowed Result Equals

A window's cells equal `points_to_cells` over the points whose event time falls in the
window, however the points were split across tasks or batches:

- `count`, `min`, `max`, quantiles (`p50`, ...) and categorical counts are equal exactly;
- `sum`, `mean` and `stddev` are equal up to floating-point summation order (about
  1e-15 relative).

Points that arrive after the watermark passed their window are not in the result. The
micro-batch consumer drops and counts them; in Flink, keep them with allowed lateness or
route them to a side output.

## Three Levels of Integration

Pick the lowest level that gives the statistics you need.

### 1. Plain Points: One Cell per Point

A scalar function maps each point to its cell, and the stream processor's own window
aggregation does the rest. This is all most dashboards (counts, averages per cell and
minute) need. In PyFlink:

```python
@udf(result_type=DataTypes.BIGINT())
def h3_cell(lon, lat, resolution):
    return dggs_stream.lonlat_to_cell(lon, lat, resolution)
```

```sql
SELECT window_start, cell, COUNT(*) AS points, AVG(speed) AS mean_speed
FROM TABLE(TUMBLE(TABLE celled, DESCRIPTOR(rowtime), INTERVAL '1' MINUTE))
WHERE cell IS NOT NULL AND speed IS NOT NULL
GROUP BY window_start, window_end, cell
```

where `celled` is `SELECT rowtime, speed, h3_cell(lon, lat, 9) AS cell FROM pings`
(`plain_sql` in [`pyflink_cells.py`](../examples/streaming/pyflink_cells.py)). The window
must be applied after the cell is computed, so that `rowtime` stays the time attribute and
Flink plans a window aggregation rather than an unbounded group-by.

### 2. Accuracy Spread: Fractions per Cell

A GPS fix with a 120 m accuracy radius may lie in several cells. `point_shares` returns
one row per point, resolution and cell, with the `fraction` of the point in the cell
(see [`point_shares`](polars-api-reference.md#point_shares)); a point without a radius
has one row with fraction 1. As a Flink table function:

```sql
CREATE TEMPORARY VIEW spread AS
SELECT p.rowtime, p.speed, s.resolution, s.cell, s.fraction
FROM pings AS p, LATERAL TABLE(cell_shares(p.lon, p.lat, p.acc))
    AS s(resolution, cell, fraction);

SELECT window_start, resolution, cell,
       SUM(fraction) AS points,
       SUM(fraction * speed) / SUM(fraction) AS mean_speed
FROM TABLE(TUMBLE(TABLE spread, DESCRIPTOR(rowtime), INTERVAL '1' MINUTE))
WHERE speed IS NOT NULL
GROUP BY window_start, window_end, resolution, cell
```

`SUM(fraction)` per cell equals `points_to_cells(accuracy=...)`'s `count`, and the
fraction-weighted mean its `mean`. The fractions of each point sum to 1 per resolution,
so totals are conserved.

> Note: `spread_sql` is a **low-rate reference example** (~3,000 pings/s) because PyFlink
> has no vectorized table function. For high-throughput accuracy spread, use
> [High-Throughput Flink: Native JVM Operators via JNI](#high-throughput-flink-native-jvm-operators-via-jni)
> or [`kafka_sharded.py`](../examples/streaming/kafka_sharded.py).

### 3. Sketch Statistics: Partial States

Flink cannot merge quantiles, standard deviations or class distributions itself, and a
single task should not hold a whole window. Instead, each task pre-aggregates its own
points in each window with `points_to_cells(partial=True)`, whose rows carry a mergeable
`partial_state`, and a second stage keyed by a hash of the cell merges them with
`merge_partials`:

```text
pings ─key by device shard─▶ tumbling window ─▶ points_to_cells(partial=True)
      ─key by (window, hash(cell) % merge shards)─▶ tumbling window ─▶ merge_partials ─▶ cells
```

`partial_quantiles` in [`pyflink_cells.py`](../examples/streaming/pyflink_cells.py)
implements this with two `ProcessWindowFunction`s as a **low-rate reference example**
(~1,200–2,000 pings/s; PyFlink DataStream does not scale across cores). For production
Flink throughput, use `DggsFlinkJobs.twoStageBatched` in
[High-Throughput Flink: Native JVM Operators via JNI](#high-throughput-flink-native-jvm-operators-via-jni).
A window's output records are stamped
with the window's last millisecond, so the second, identical tumbling window collects every
shard's partials of a cell. Pass `merge_partials` the same `quantiles` as the partial run.
Apply filters such as `min_count` (a k-anonymity threshold) only at the merge: a cell too
small in every shard can pass once merged.

Sizing the two stages:

- **Merge many cells per call.** `merge_partials` groups its input by (resolution, cell)
  itself, so key the merge by a shard of cells, not by cell: one Python call, Arrow table
  and native merge per cell costs far more than the merge. On 100k pings, keying by cell
  took 272 s at parallelism 1 and grew slower as parallelism rose. Hash the cell before
  taking it modulo the shard count (`merge_shard` uses the SplitMix64 finalizer): H3
  indexes below resolution 15 end in runs of 1 bits, so `cell % n` is one shard for all.
- **Keep device shards few.** Every device shard splits a cell's points over one more
  partial row. Partials save shuffle only where a shard sees many points per cell and
  window. On 5M pings over the San Francisco Bay Area (2,000 devices), stage 1 sent this
  share of the raw pings' bytes (48 per ping; a partial row is about 82 bytes of payload,
  125 to 800 with p50/p90 sketches):

  | Cells, window | 1 shard | 4 shards | 16 shards | 64 shards |
  | --- | --- | --- | --- | --- |
  | res 7, 1 min | 0.6% | 2.1% | 7.5% | 17% |
  | res 9, 15 min | 1.7% | 6.4% | 21% | 37% |
  | res 9, 1 min | 23% | 70% | 118% | 137% |
  | res 9, 1 min, p50/p90 | 55% | 122% | 189% | 216% |
  | res 11, 1 min | 157% | 167% | 169% | 170% |

  So use about one device shard per task. With cells this fine for the window, where most
  cells hold one point (resolution 11 here), skip stage 1: key the raw pings by cell
  shard and call `points_to_cells` once per (window, shard).

### High-Throughput Flink: Native JVM Operators via JNI

PyFlink DataStream jobs cross JVM ↔ Python Beam gRPC per record, which keeps CPUs idle
and prevents DataStream scaling across cores. When you need full Flink throughput without
Python workers, [`examples/flink-java`](../examples/flink-java/README.md) calls
`libdggs_stream_python`'s C ABI and Arrow C Data Interface (`dggs_stream_py_points_open`,
`dggs_stream_py_merge_partials_v2`, `dggs_stream_py_grid_lonlat_to_cell`,
`dggs_stream_py_stays`) directly from
Java 17/21 Flink operators via a small C11 JNI bridge
([`dggs_flink_jni.c`](../examples/flink-java/native/dggs_flink_jni.c)):

- `H3CellScalarFunction` runs `plain_sql` cell assignment directly inside Flink SQL's JVM
  operators.
- `DggsFlinkJobs.twoStageBatched` runs `points_to_cells(partial=True)` and
  `merge_partials` over primitive arrays, routing Stage-1 partials by SplitMix64
  `mergeShard` as packed `PackedPartial` POJOs.
- `DggsFlinkJobs.trackVisits` and `DggsFlinkJobs.deviceStays` run stateful per-device track
  interpolation and incremental stay detection in JVM `KeyedProcessFunction`s via batched
  `dggs_stream_py_grid_lonlat_to_cell` and `dggs_stream_py_stays` JNI calls.
- Leave `RAYON_NUM_THREADS` unset (or set to the TaskManager's CPU core quota); do
  not set `RAYON_NUM_THREADS=1` in a multi-slot JVM because all slots share one Rayon
  global thread pool.

## Enrichment

Stream processors can already group by a cell id; what they lack is what is *in* the
cell. Enrichment tags each live point with precomputed raster statistics for its cell
(land cover, population, elevation, protected-area fraction), so a stream of positions
becomes a stream of positions in context: "time spent in forest", "pings in protected
areas", "devices at high elevation".

1. **Build the lookup table once**, offline, with a raster scan: `raster_to_cells` (or
   DuckDB, Spark, the CLI) at the resolution you will look points up at, saved as
   Parquet. It is small: one row per cell.
2. **Look points up as they arrive.** For plain points, any engine can join on the cell
   id (a Flink lookup or broadcast join on `h3_cell(lon, lat, 9)`). For points with an
   accuracy radius, [`CellLookup`](polars-api-reference.md#celllookup) combines the
   statistics of every cell the point may lie in, weighted by its fraction in each:
   weighted means for continuous statistics, a weighted class mix (and its majority
   class) for categorical ones, and an optional coverage column for points that reach
   past the raster.

In Flink, `CellValue` in [`pyflink_cells.py`](../examples/streaming/pyflink_cells.py) is a
vectorized (pandas) UDF that loads the lookup once per worker in `open` and enriches each
Arrow batch:

```python
class CellValue(ScalarFunction):
    def open(self, function_context):
        self.lookup = dggs_stream.CellLookup(pq.read_table(self.cells_path), columns=[self.column])

    def eval(self, lon, lat, acc):
        points = pa.table({"lon": ..., "lat": ..., "acc": ...})  # from the pandas Series
        return self.lookup.enrich(points, accuracy="acc").column(self.column).to_pandas()
```

```sql
SELECT device, ts, cell_value(lon, lat, acc) AS elevation FROM pings
```

In a plain consumer, build the lookup at start-up and call `lookup.enrich(batch, ...)` on
each batch before writing it out or aggregating it. Enrichment is per point and has no
state, so it needs none of the windowing or offset handling below. The PyFlink test
checks the Flink job against `enrich_points` on the same pings. The
[worked example](#worked-example-wildfire-hazard-alerts) below follows one enrichment
from the rasters to alerts.

## Worked Example: Wildfire Hazard Alerts

**The question**: *which phones pinging right now are in high wildfire hazard, and how
many people are around them?* Phones report positions with an accuracy radius: a few
meters from GPS outdoors, hundreds of meters to kilometers from a cell-tower fix. An
alert service wants a stateless rule per ping and a per-minute count of exposure.

**Data**: the USFS [Wildfire Hazard Potential](https://www.firelab.org/project/wildfire-hazard-potential)
map, a 270 m raster of classes (1 very low, 2 low, 3 moderate, 4 high, 5 very high, 6
non-burnable, 7 water), and a [WorldPop](https://www.worldpop.org/) 100 m raster of
people per pixel. Pings arrive on Kafka with `device`, `ts`, `lon`, `lat` and `acc`.

The code is [`wildfire_lookup.py`](../examples/streaming/wildfire_lookup.py) (the lookup
table, and the per-batch lookup any consumer can call) and
[`pyflink_wildfire.py`](../examples/streaming/pyflink_wildfire.py) (the Flink job).
[`test_wildfire_example.py`](../crates/dggs-stream-python/tests/pytest/test_wildfire_example.py)
runs both on synthetic rasters shaped like these (it needs no download).

![Three panels. Left, offline: 270 m hazard pixels colored by class under resolution-9 H3 hexagons drawn to scale, about 1.4 pixels per hexagon; the hexagons where counting whole pixels by center would get no pixel or a high-hazard share off by more than 0.25 are outlined. Middle, live: hexagons shaded by their share of high and very high hazard, with three pings: A, an exact fix in a hexagon split by the hazard front, B, a 30 m fix deep in very high hazard, and C, a 400 m cell-tower fix straddling the front. Right: the enriched rows, A 0.38 class 3 no alert, B 1.00 class 5 alert, C 0.62 class 4 alert, and SUM(high_hazard * coverage) = 2.00, the expected number of pings in mapped high hazard.](../assets/example_stream_wildfire.svg)

**Why H3 resolution 9**: a resolution-9 hexagon covers about 0.105 km² and a hazard pixel
0.073 km², so the lookup keeps the raster's detail with about one row per pixel;
resolution 10 would hold seven times the rows and add no detail. H3 is also the id other
streams are most often keyed on, so the same cell ids can join a fleet's or a
dispatcher's tables.

**Why a categorical overlay for hazard**: with about 1.4 pixels per hexagon, counting
whole pixels by their centers leaves some hexagons with no pixel at all and gives others
the class of the one or two pixels whose centers they hold. `kind="categorical",
transfer="overlay"` gives every hexagon each class's exact area share instead, and the
lookup adds `high_hazard`, the share of classes 4 and 5, as a number.

**Why a mass-preserving overlay for population**: the raster holds counts, not a
density. `transfer="overlay", mass_preserve=True` splits each pixel's people between the
hexagons by area, so each hexagon's `sum` is the people in it and the hexagons add up
to the raster's total (the test checks this).

**Why alert on a share, not the majority class**: a ping's hexagons can be 30% high and
25% very high with moderate the largest single class; the share of the classes you care
about (here 55%) answers the question directly. The majority class is still useful for
grouping, so the job carries both.

### 1. Build the Lookup Once

```python
from wildfire_lookup import build_lookup

build_lookup("whp_classified.tif", "worldpop_100m.tif", "wildfire_cells.parquet")
```

`build_lookup` runs the two scans at resolution 9 and joins them on `h3_index`:

```python
hazard = dggs_stream.read_raster(hazard_path, 9, kind="categorical", transfer="overlay")
population = dggs_stream.read_raster(population_path, 9, transfer="overlay", mass_preserve=True)
# histogram is JSON text of class shares, such as {"3": 0.4455, "5": 0.5545}
hist = pl.col("histogram")
high = sum(hist.str.json_path_match(f'$["{c}"]').cast(pl.Float64).fill_null(0.0) for c in (4, 5))
cells = hazard.select("h3_index", "resolution", "histogram", "majority_class",
                      pl.when(hist.is_null()).then(None).otherwise(high).alias("high_hazard"))
cells = cells.join(population.select("h3_index", "resolution", pl.col("sum").alias("people")),
                   on=["h3_index", "resolution"], how="full", coalesce=True)
cells = cells.with_columns(hazard_mapped=hist.is_not_null().cast(pl.Float64))
```

The join keeps cells only the population raster reaches, so `people` is there for pings
off the hazard map; `hazard_mapped` (1 or 0) tells the lookup which cells have hazard
data, for `coverage` below.

### 2. Tag Each Ping as It Arrives

`HazardLookup` wraps a [`CellLookup`](polars-api-reference.md#celllookup) of the table.
For each ping it combines the statistics of every hexagon the accuracy radius may cover,
weighted by the ping's fraction in each: `high_hazard` and `people` by weighted mean, the
class histograms by a weighted mix whose majority is `hazard_class`. `coverage` is the
fraction of the ping on the hazard map: `CellLookup`'s own coverage counts any lookup row,
population-only cells included, so `HazardLookup` multiplies it by the weighted mean of
`hazard_mapped`. `high_hazard` is the share of the mapped part, so `high_hazard *
coverage` is the share of the whole ping. An exact fix gets its hexagon's values.

In Flink this is a vectorized UDF with a ROW result: it loads the lookup once per worker
in `open`, enriches each Arrow batch in one call, and returns one DataFrame column per
field. Flink calls it once per ping, not once per field read from the ROW. Workers unpickle
the UDF by importing its modules, so `enrich` ships `pyflink_wildfire.py` and
`wildfire_lookup.py` with `t_env.add_python_file`; a TaskManager has no
`examples/streaming` on its path.

```python
CONTEXT_TYPE = DataTypes.ROW([
    DataTypes.FIELD("high_hazard", DataTypes.DOUBLE()),
    DataTypes.FIELD("hazard_class", DataTypes.BIGINT()),
    DataTypes.FIELD("people", DataTypes.DOUBLE()),
    DataTypes.FIELD("coverage", DataTypes.DOUBLE()),
])

class HazardContext(ScalarFunction):
    def open(self, function_context):
        self.lookup = HazardLookup.from_parquet(self.lookup_path)

    def eval(self, lon, lat, acc):  # pandas Series of one Arrow batch each
        return self.lookup.context(lon, lat, acc).to_pandas()

t_env.create_temporary_function(
    "hazard_context", udf(HazardContext(path), result_type=CONTEXT_TYPE, func_type="pandas"))
```

```sql
CREATE TEMPORARY VIEW enriched AS
SELECT device, ts, rowtime, acc, c.high_hazard, c.hazard_class, c.people, c.coverage
FROM (SELECT *, hazard_context(lon, lat, acc) AS c FROM pings)
```

### 3. Alert and Count

Alerts are a filter, with no state. A ping mostly off the hazard map is left out rather
than judged on the part it can see:

```sql
SELECT device, ts, high_hazard, hazard_class, people
FROM enriched
WHERE high_hazard >= 0.5 AND coverage >= 0.9
```

Exposure per minute is an ordinary window aggregation. `SUM(high_hazard * coverage)` is
the expected number of pings in mapped high hazard: a 400 m fix that is 62% in high
hazard counts 0.62, rather than 0 or 1 by the hexagon its center happens to fall in, and
a fix half off the map counts only its mapped half.

```sql
SELECT window_start, hazard_class,
       COUNT(DISTINCT device) AS devices, COUNT(*) AS pings,
       SUM(high_hazard * coverage) AS high_hazard_pings
FROM TABLE(TUMBLE(TABLE enriched, DESCRIPTOR(rowtime), INTERVAL '1' MINUTE))
WHERE hazard_class IS NOT NULL
GROUP BY window_start, window_end, hazard_class
```

The test checks both queries against the same pings enriched in one batch with
`HazardLookup.context`, which itself equals `enrich_points`. Without Flink, a plain
consumer calls `HazardLookup.context` on each polled batch and applies the same filter.

**In production**:

- **Size the lookup to the area you serve.** At resolution 9 the contiguous US is about
  77 million hexagons, several GB in every worker. Scan each region with a `bbox` and
  route its pings to workers holding that region's table, or use resolution 8 (a seventh
  of the rows). Don't drop zero-hazard cells to save space: a missing cell counts as
  uncovered, so the pings' shares would be of the remaining cells only.
- **Tune `coverage` to the map's edges.** `high_hazard` is the share of the mapped part
  of a ping, so a ping half off the map reports the half it can see. The alert's
  `coverage >= 0.9` drops such pings; to alert on what is known instead, compare
  `high_hazard * coverage` with the threshold.
- **Refresh by replacing the file.** The lookup is read in `open`, so a new hazard map
  takes effect when the job restarts from a savepoint with the new path.

## Track Interpolation

Aggregating pings counts where devices *were seen*. When pings are sparse, such as AIS
every few minutes or a phone reporting every 30 s, a vessel crosses many cells between two
pings and is never seen in them. "Time in cell" and "transits per cell" then undercount the
cells in between and overcount the cells with pings.

[`track_cells`](polars-api-reference.md#track_cells) walks the great circle between
consecutive fixes and returns each cell the path passes through, with when it entered and
left. It is stateless: called on the pair [previous fix, new fix], it gives that segment's
pieces, and pieces of all segments add up to the whole track. A stream processor
therefore only keeps each device's previous fix in its keyed state.

`TrackVisits` in [`pyflink_cells.py`](../examples/streaming/pyflink_cells.py) is a
`KeyedProcessFunction` keyed by device. Pings wait in map state until the watermark passes
them, so they are joined in event-time order whatever order they arrive in:

```python
def process_element(self, value, ctx):
    ...  # drop a ping without a valid position, at/behind the watermark, or behind the last joined one
    self.pending.put(value.ts, waiting + [(value.ts, value.lon, value.lat)])
    ctx.timer_service().register_event_time_timer(value.ts)

def on_timer(self, timestamp, ctx):
    ...  # advance self.previous, maintain a single expiry timer (last_ts + max_gap + 1) to clear idle state
    fixes = [self.previous.value()] + [pings due by `timestamp`, in time order]
    self.previous.update(fixes[-1])
    for row in dggs_stream.track_cells(table_of(fixes), 9, time="ts", max_gap=...).to_pylist():
        yield Row(device, row["h3_index"], row["enter"], row["exit"], row["duration"], row["entered"])
```

Sum `duration` per cell (and window) for time in cell, and `entered` for transits. A
piece belongs to the window of its `enter` time. A piece that runs past a window's end
can be split at the boundary in proportion to its time. `max_gap` keeps a device that
went silent for hours from being drawn in a straight line across the gap. The PyFlink
test checks the job's per-cell sums against `track_cells` over each whole track.

## Stay Points

Footfall counts visits, not pings: a device that sat in a café for an hour should count
once, and one that drove past should not count. [`stay_points`](polars-api-reference.md#stay_points)
finds where each track stopped: runs of fixes within a radius of the run's first fix for
at least a minimum time. Each stay has its arrival and departure times, its center and,
with a resolution, the center's cell. Visits per cell (or per site, joined on the cell
id) are then a count of stays. Only the stays need to leave this stage: the raw traces,
which are sensitive personal data, can stay inside the keyed operator.

Unlike `track_cells`, a stay can span many pings, so the stream processor keeps more than
the previous fix: it keeps the fixes of the track's last run, which a later ping could
still extend. `stay_points(..., pending=True)` returns these alongside the stays it can
decide. Every decision before them depends only on fixes already seen, so the stays of
all calls add up to one call over the whole track.

`StayPoints` in [`pyflink_cells.py`](../examples/streaming/pyflink_cells.py) keeps them
in keyed state. The undecided fixes all lie within the radius of the first (the anchor),
so a new ping that is within the radius and the gap just extends the run, without
scanning it again. Only a ping that breaks the run sends it back through `stay_points`:

```python
def process_element(self, value, ctx):
    ...  # drop a ping without a valid position, or at or behind the watermark
    self.pending.put(value.ts, waiting + [(value.ts, value.lon, value.lat)])
    ctx.timer_service().register_event_time_timer(value.ts)

def on_timer(self, timestamp, ctx):
    due = [pings due by `timestamp`, in time order]
    k = self._extending(anchor, last, due)  # within the gap, and the radius of the anchor
    self.run.add_all(due[:k])               # list state: appending is cheap
    if due[k:]:                             # the run ended: decide what can be
        stays, rest = dggs_stream.stay_points(table_of(self.run + due[k:]), 40, 60_000,
                                              time="ts", max_gap=max_gap, resolution=9,
                                              pending=True)
        self.run.update(rest)
    if timestamp > newest + max_gap:        # no later ping can join: decide the rest and .clear() state
        stays += dggs_stream.stay_points(table_of(self.run), ...)
    else:                                   # keep a single expiry timer (newest + max_gap + 1), deleting any prior one
        ...
    ...  # emit stays
```

`_extending` tests the radius with `stay_points` itself, on two-fix tracks
[anchor, ping], so the operator and a batch run agree to the last bit. A ping at or behind
the watermark is dropped: the fixes before it are decided and their stays may already be
out, so a late ping inside a closed gap must not start a stay of its own.

The single expiry timer (updated as `last` advances and cleared with `.clear()` when the
run closes) matters: without it, a device's last stay would wait for its next ping,
possibly hours later, and finished devices would retain empty keys in Flink state. The
state per device is bounded by its longest stay plus the watermark delay. The PyFlink
test checks the job's stays against `stay_points` over each whole track.

## Worked Example: Port Calls and Shipping Lanes

**The questions**: *when did each vessel arrive at and leave which harbour, how long did
it wait at anchor first, and how much traffic does each stretch of sea carry?* A port
authority or a freight analyst asks the first. A lane-planning or wind-farm siting study
asks the second.

**Data**: AIS positions (`mmsi`, `time`, `lon`, `lat`) as a satellite or aggregator feed
delivers them: a fix every 10 minutes underway and every 15 minutes at berth or at
anchor. The harbours are polygons. The code is
[`vessel_traffic.py`](../examples/streaming/vessel_traffic.py).
`synthetic_ais` there makes a day of fixes for six ships sailing between two harbours
53 km apart, so `python vessel_traffic.py` runs without data.
[`test_vessel_traffic_example.py`](../crates/dggs-stream-python/tests/pytest/test_vessel_traffic_example.py)
tests every step on it.

**Why stays, not fixes in a polygon**: a ship passing the harbour mouth has fixes in the
polygon but makes no call, and a ship waiting at anchor outside it has a call coming
that a polygon test does not see. A stay, fixes within 300 m for at least an hour, is a
call wherever it is. Its center's cell says which harbour, if any.

**Why tracks, not fixes per cell**: at 12 knots a ship moves 3.7 km between fixes 10
minutes apart, about four resolution-8 cells. Counting fixes per cell credits only the
cells the fixes land in. In the synthetic day, 34 of the 123 cells the ships cross have
no fix at all.

### 1. Port Calls

Fill the harbour polygons with resolution-9 cells once, then look up each stay's center
cell:

```python
ports = port_cells({"North Harbour": north_wkb, "South Harbour": south_wkb})  # (h3_index, port)

stays = dggs_stream.stay_points(fixes, 300, 3_600, track="mmsi", max_gap=7_200, resolution=9)
calls = stays.join(ports, "h3_index", join_type="left outer")    # port is null at anchor
```

```text
  244000100  North Harbour  01 01:30 to 01 06:15   4.7 h   20 fixes
  244000100  at anchor      01 08:27 to 01 11:12   2.8 h   12 fixes
  244000100  South Harbour  01 11:46 to 01 15:46   4.0 h   17 fixes
```

`max_gap` (2 hours) ends a run at a silence, so a ship that switches its transponder off
in port is two calls, not one long one. The radius should cover a ship swinging on its
anchor chain, about the chain's length plus the ship's: 300 m suits the small ships of
the synthetic day, and large ships in deep anchorages need more.

### 2. Lane Traffic

```python
visits = dggs_stream.track_cells(fixes, 8, track="mmsi", max_gap=7_200)
traffic = visits.group_by("h3_index").aggregate(
    [("duration", "sum"), ("entered", "sum"), ("mmsi", "count_distinct")])
```

`duration` sums to vessel-hours per cell, `entered` counts transits, and the distinct
MMSIs count vessels. The same `max_gap` keeps a ship that went dark for three hours from
being drawn in a straight line across the gap. The test checks that each track's time
in cells equals the time between its joined fixes.

Two things to know when reading the result:

- **Berths and anchorages hold most of the hours.** Filter their cells out (the port
  cells, or the stays' cells) for traffic under way.
- **Transits count re-entries.** A ship swinging at anchor across a cell edge enters
  that cell again at almost every fix: the synthetic anchorage cell has 21 transits from
  six ships. For passages, count `entered` only where the visit moves, such as
  `distance / duration` above a few knots, on a run over whole tracks: cut at fixes or
  batches, a visit's pieces each have their own speed.

### 3. The Same on a Live Feed

`VesselStreams` runs both steps on one batch of fixes at a time, with no stream
processor. A Kafka consumer calls `update` per poll and writes what it returns:

```python
streams = VesselStreams(ports, lateness_s=60)
for batch in feed:
    visits, calls = streams.update(batch)  # visits up to the new fixes; calls now decided
    write(traffic_by_cell(visits), calls)
calls = streams.flush()                    # at the end of the feed
```

It holds two things per vessel: its last fix, joined to its next ones by `track_cells`,
and the fixes of its last run, from `stay_points(..., pending=True)`. A run is decided
once the feed's newest fix, less `lateness_s`, is `max_gap` past the run's last fix,
because no later fix could join it then. A fix at or behind that watermark, or not after
its vessel's last fix, is dropped and counted in `dropped`, as are fixes without a valid
position and repeats of a fix within a poll. The test streams the day in
7-, 30- and 180-minute batches: the calls equal the batch run's exactly, and the
per-cell transits, vessels and hours equal `lane_traffic`'s. The hours can differ in the
last bits, since the visits are summed in another order.

`TrackVisits` and `StayPoints` in [`pyflink_cells.py`](../examples/streaming/pyflink_cells.py)
are the same two steps as Flink keyed process functions ([Track
Interpolation](#track-interpolation) and [Stay Points](#stay-points) above).

**In production**:

- **Partition by MMSI.** All of a vessel's fixes must reach the same consumer, so key the
  Kafka topic by MMSI.
- **Clean the feed first.** AIS has spoofed and duplicated MMSIs and position jumps. Drop
  fixes that imply an impossible speed from the previous one before both steps.
- **Keep the raw traces inside.** For fleets of people rather than ships (delivery
  riders, phones), only stays and per-cell aggregates should leave this stage.

## Worked Example: Privacy-Preserving Mobility and Signal Maps

**The question**: *how do you publish cell-level cellular signal strength (RSRP) or footfall
from handset telemetry at city-block resolution in dense cores without exposing sparse
rural users or falling back to a single blurry coarse resolution everywhere?*

**Data**: device telemetry (`device_id`, `time`, `lon`, `lat`, `rsrp_dbm`) generated
across five density regimes by
[`anonymous_telemetry.py`](../examples/streaming/anonymous_telemetry.py) and tested in
[`test_anonymous_telemetry_example.py`](../crates/dggs-stream-python/tests/pytest/test_anonymous_telemetry_example.py).

**Why `min_count` fails**: `points_to_cells(..., min_count=10)` filters on *raw ping count*,
not *distinct devices*. A single stationary beacon emitting 200 pings into one empty S2
level-14 cell passes `min_count=10` untouched (`count = 200`, `distinct_devices = 1`).
At the same time, discarding sparse cells erases suburban and rural coverage altogether.

**Why `rollup_k_anonymous` on S2**:

- A capped distinct-entity set (`CappedEntitySet`) tracks up to `k` hashed device IDs per
  cell (constant $O(1)$ memory once a cell reaches `k`), then deduplicates overlapping
  devices when sibling cells roll up to their parent.
- Each parent merge combines exact `PartialState` accumulators (`mean`, `stddev`, `min`,
  `max`, `sum`, quantiles, categorical histograms) rather than averaging already-averaged
  cell means.
- On S2 (or HEALPix), four children tile their parent with zero overlap, so a `collapse`
  rollup produces a gapless, strictly disjoint mixed-resolution partition.

```python
safe = dggs_stream.rollup_k_anonymous(
    pings,
    k=10,
    min_resolution=11,
    resolution=14,
    grid="s2",
    entity="device_id",
    value="rsrp_dbm",
    quantiles=("p50", "p90"),
    mode="collapse",  # or "preserve_dense"
)
```

Running `python examples/streaming/anonymous_telemetry.py` on 1,081 synthetic pings from
140 devices contrasts all three behaviors:

```text
Input: 1081 pings from 140 devices (S2 target res 14, min_resolution 11, k=10)

Naive min_count=10: 15 cells emitted, PRIVACY LEAKS = 7 cell(s) with < 10 distinct devices (min distinct = 1)

rollup_k_anonymous(mode='collapse'): 8 cells, 843 pings kept, 4 suppressed (238 pings), min distinct devices = 15
  S2 level 11:  1 cell(s),  110 pings
  S2 level 12:  1 cell(s),  142 pings
  S2 level 14:  6 cell(s),  591 pings

rollup_k_anonymous(mode='preserve_dense'): 9 cells, 833 pings kept, 6 suppressed (248 pings), min distinct devices = 15
  S2 level 11:  1 cell(s),  110 pings
  S2 level 14:  8 cell(s),  723 pings
```

- **`mode="collapse"` (default):** whenever *any* non-empty child has fewer than `k`
  distinct devices, all siblings under that parent merge up one resolution, eliminating
  single-child differencing leaks and keeping rural/suburban mass (at level 11/12).
- **`mode="preserve_dense"`:** keeps every dense (`>= k`) level-14 downtown cell at fine
  resolution and suppresses sparse outliers sitting next to dense siblings, while still
  rolling up purely sparse rural parents down to `min_resolution`.
- **Two-stage streaming (`WindowedAnonymousRollup`):** edge workers or micro-batches run
  `rollup_k_anonymous(..., partial=True)` to emit compact `(partial_state, entity_state)`
  bytes per active cell, merge runs with equal batch counts (`partial=True`), and finalize
  at window close (`min_resolution=11`).
- **Safe release metadata:** the returned table's `schema.metadata` records only policy
  parameters (`k_anonymity`, `min_resolution`, `rollup_mode`), keeping `suppressed_cells`
  and `suppressed_points` out of published Parquet/Arrow files; pass `return_stats=True`
  when the pipeline operator wants those counters returned separately.

## A Micro-Batch Kafka Consumer without Flink

For a small deployment, [`kafka_microbatch.py`](../examples/streaming/kafka_microbatch.py)
is a plain consumer that gives exactly-once results through its sink:

1. Poll a batch of records and split it by tumbling event-time window.
2. Aggregate each window's records with `points_to_cells(partial=True)`.
3. In **one transaction**, write the partial rows, each partition's next offset and
   watermark (its latest event time minus the allowed lateness), and any quarantined
   records.
4. Close every window that all partitions' watermarks have passed: merge its partials with
   `merge_partials` into final rows keyed by window, resolution and cell, and delete the
   partials.

A crash rolls back the whole batch. On restart the consumer seeks each partition to the
offset stored with the results, and skips any record below it, so a redelivered record is
never counted twice. Kafka's own committed offsets are then only for lag monitoring. The
example uses SQLite; any transactional store works the same way.

Deciding what is late must not depend on how polls happen to split the stream, or a replay
after a crash could count differently. Each record is therefore judged in order against
its **own partition's** watermark, which depends only on the partition's order, which Kafka
keeps; a window closes only when the lowest watermark of the partitions passes it. Partitions
are registered when Kafka assigns them, so a window waits for partitions not read yet. A
partition that a rebalance revokes keeps holding windows open until its next owner has read
on from the stored offset, because its unread records are not late; the consumers of a group
must therefore share one store. If a partition will get no more records, `remove_partitions`
stops waiting for it, also after a restart, until a record of it arrives. For topics whose
partitions go quiet now and then, `idle_timeout_ms` does so by itself: a partition its own
consumer has polled that long without a record holds no window open until its next one. Only
its owner can call it idle and has to keep doing so, so one between owners counts again, and
one whose consumer died does within `idle_timeout_ms`. The SQLite store enables WAL mode and a busy timeout.

The remaining failure cases are handled explicitly:

- **Unusable records** (tombstones, invalid JSON, missing or non-numeric fields) go to a
  `quarantine` table with their offsets, in the same transaction, so they neither block
  the partition nor disappear.
- **Late records** are dropped and counted (`late_records`).
- **Offsets expired by retention.** The consumer sets `auto.offset.reset=error` and stops,
  rather than jumping to the end of the partition and also skipping records Kafka still
  holds. The operator decides how to account for the gap, then sets the partition's stored
  offset to the first retained one.
- **One store per stream.** A store records its topic and window settings and refuses to
  open under others, because offsets, windows and partial states mean nothing under
  another configuration.

The tests cover a crash mid-batch followed by a replay from older offsets, different poll
boundaries and partition interleavings (with late records), and quarantined records. In
each case the result must equal a batch run over the window's points.

Without a sink to keep offsets in, `points_to_cells(partition=..., idle_timeout=...)` and the
command line's [Kafka input](engines/cli.md#kafka-input) apply the same per-partition
watermark, but start over after a restart.

## Worked Example: Fingerprints of Places

[`site_fingerprints.py`](../examples/streaming/site_fingerprints.py) describes places by when
people come, how long they stay, from which district, and how often they return. Device
traces never leave the first step. Per window it keeps sums per cell: points per local hour
of the week, mergeable states of the stay durations, stays per origin cell, and visits with
how many of them were a device's first, which it tells from a salted hash it never writes
out. The second step adds up the windows and calls
[`cell_fingerprints`](polars-api-reference.md#cell_fingerprints), which leaves out places with
too few visitors and folds rare origins together. On the example's data, offices in Paris and
New York come out most alike, since each site's hours are in its own time zone.

## Worked Example: Where Requests Come From

[`request_origins.py`](../examples/streaming/request_origins.py) maps website requests by IP
geolocation. The address is looked up in a database you supply and dropped in the same step;
the position and accuracy radius it gives are what `points_to_cells(accuracy=...)` takes.
Positions that databases give addresses they cannot place, such as 37.751, -97.822 for the
United States, are filtered out, both known ones and any that many networks share with a wide
radius. A population raster joined on the cell id then gives requests per 1,000 residents.

Before publishing such a map:

- An address is not a person's position. VPNs and proxies place users at their exit, and
  mobile carriers send whole regions through a few gateways. Use coarse cells, and drop radii
  too wide to say anything.
- Publish only cells above a minimum number of requests and residents. Requests are not
  people: to promise anonymity, count distinct clients with
  [`rollup_k_anonymous`](polars-api-reference.md#rollup_k_anonymous) before the address is gone.
- Check the database's licence. [GeoLite2's](https://www.maxmind.com/en/geolite2/eula), for
  one, needs an account and asks for attribution where its data is shown.

## Windowing Inside DuckDB with Triggers (DuckDB 2.0)

When the feed already lands in a DuckDB database, DuckDB 2.0's triggers can do the
windowing in the database, with no consumer process holding state.
[`duckdb_triggers.py`](../examples/streaming/duckdb_triggers.py) chains statement-level
triggers that run inside the transaction of every insert into `pings`:

```text
pings ─fold_pings─▶ cell_minutes ─advance_clock─▶ stream_clock ─close_windows─▶ closed_windows
  └─live_counts─▶ cell_live                                    prune_state, prune_live ◀─┘
```

```sql
CREATE TRIGGER fold_pings AFTER INSERT ON pings
REFERENCING NEW TABLE AS batch FOR EACH STATEMENT
INSERT INTO cell_minutes
SELECT u.s.cell, time_bucket(INTERVAL 1 MINUTE, ts), point_partial(speed, u.s.fraction)
FROM batch, UNNEST(point_shares(lon, lat, 9, accuracy_m)) AS u(s)
WHERE time_bucket(INTERVAL 5 MINUTE, ts) >= (SELECT closed_through FROM stream_clock)
GROUP BY ALL;
```

`batch` holds every row that one `INSERT` or `con.append` added, so a trigger handles a whole
micro-batch at once. The watermark lives in a one-row `stream_clock` table: `advance_clock`
fires after every fold, also one that added no state, and sets it from the latest event
time of all stored pings (those without a usable position included) minus the allowed
lateness. `close_windows` fires on that update and closes every 5-minute window between the
old and the new watermark: it merges the window's minute states with `h3_merge_partials`
into one row per cell of `closed_windows`. Windows close in order and once each, so
`closed_windows` is an outbox that consumers read by sequence number. The pruning triggers
then delete closed windows' state, so the state stays bounded.

Keeping the watermark in its own table, not deriving it from the outbox or the cell states,
matters: a window can close with no rows after a gap in the feed, and a ping without a
position still moves event time. Either way a delayed ping must not reopen the window.

The insert and everything the triggers derive from it commit together: a rolled-back insert
leaves no partial states, clock movement, closed windows or pruning behind. The test checks
each closed window against `points_to_cells` over the pings that arrived before it closed,
with pings lacking a position or speed in the feed, and covers a gap followed by a delayed
ping.

The limits are DuckDB 2.0's own (checked on 2.0.1):

- **No timers.** A window closes only when a later insert moves the watermark, and the
  last window of a feed that stops stays open.
- **No push.** Consumers poll the outbox. A Python function called from a row trigger does
  run on every row, but its side effect survives a rollback, so it is not exactly-once.
- **One statement per trigger body.** There are no `BEFORE`, `WHEN` or `FOR EACH ROW`
  `UPDATE` triggers, and a table cannot have both row and statement triggers. A trigger
  with `REFERENCING NEW TABLE` cannot use `INSERT ... ON CONFLICT DO UPDATE`: the
  `CREATE TRIGGER` succeeds, then every insert into the table fails. Use `MERGE INTO` for
  running totals, as `live_counts` does.
- **Late data.** A ping for a window that has already closed is stored but adds no state and
  is not emitted. The example counts such pings.
- **Trigger order on one table is not documented.** When one step must see another's
  result, chain the triggers through tables, as the clock does.
- **One writer.** DuckDB has one writer process, so this suits one feed per database, not
  the scale-out of the next section.

The extension needs the build against the v1.5.6 C API that DuckDB 2.0 loads
(`cargo build --release -p dggs_stream --lib --features duckdb-api-v1_5_6`, then
`package_extension --duckdb-version v1.5.6`).

## Scaling Out Without Flink: Partitioned Workers and a Sharded Merge Tier

`kafka_microbatch.py` writes one topic's partitions into one SQLite database, which bounds
throughput to a single writer process. To scale horizontally across machines and cores
without Flink's JVM/Beam overhead, [`kafka_sharded.py`](../examples/streaming/kafka_sharded.py)
splits the pipeline into two Kafka consumer groups linked by an intermediate partials
topic (`pings.partials`, with `merge_shards` partitions):

```text
pings (K partitions) ─▶ Tier 1: IngestWorker group (points_to_cells partial=True)
                     ─▶ pings.partials (S merge shards, SplitMix64(cell) % S)
                     ─▶ Tier 2: MergeShardStore group (1 independent store per shard)
```

1. **Tier 1 (`IngestWorker`)**: each worker process consumes its assigned `pings`
   partitions, parses JSON batches with `pyarrow.json` (falling back per record when a
   batch contains invalid or quarantined payloads), computes `points_to_cells(partial=True)`
   per window, partitions the resulting Arrow table by SplitMix64 `merge_shard(cell, S)`,
   and serializes each shard slice into one binary Arrow IPC frame (`PartialEnvelope`).
   After emitting all `PartialEnvelope`s for a source partition batch, it emits one
   `WatermarkEnvelope` per merge shard. Using a transactional Kafka `Producer`
   (`send_offsets_to_transaction`) commits source offsets, watermarks (in offset metadata), and produced
   envelopes atomically. A worker restores both offset and watermark when assigned a partition.
   Give each concurrently running ingest worker its own stable `--transactional-id`.
   A shard slice larger than `max_record_bytes` (default 900 kB, under Kafka's 1 MB
   default record limit) is split into numbered pieces, each deduplicated on replay.
   If one cell state alone exceeds the limit, ingest fails before committing the batch.
   Pings that cannot be parsed go to a dead-letter topic (`--quarantine-topic`, default
   `pings.quarantine`) in the same transaction, keyed `topic:partition:offset`, with the
   source and the reason in record headers.
2. **Tier 2 (`MergeShardStore`)**: a second consumer group reads `pings.partials` with
   `isolation.level="read_committed"`, opening one independent SQLite store per assigned
   merge shard (zero cross-shard locks). Because Kafka preserves order within each
   `(source_partition, merge_shard)` stream, a `WatermarkEnvelope` only reaches shard `s`
   after all partials up to that source offset. A source with pending pieces stays active
   until its watermark arrives, even across restarts. Once the lowest active source
   watermark reaches a window's end, the shard streams its Arrow batches into the merger.
   For windows above 16 MiB of staged IPC, SQLite groups partials by resolution and cell.
   Each merge handles up to 8,192 distinct keys, keeping all contributions to a key together.
   Allow temporary disk space for the window and its index.
   A shard's database holds its finished windows and the partials offset it has merged,
   so it must follow the shard: keep each `shard-<s>.sqlite` on storage that moves with
   the shard (a persistent volume per shard), or pin shards to hosts. Replaying the
   partials topic rebuilds a shard only while the topic still holds its whole history; a
   merge worker refuses a shard whose database is missing or behind the start of the
   retained log, rather than serve it without its history.

Use [`kafka_microbatch.py`](../examples/streaming/kafka_microbatch.py) when a single node
easily handles your ingest rate, [`kafka_sharded.py`](../examples/streaming/kafka_sharded.py)
when you want multi-node scale-out without a JVM stream processor, and
[`pyflink_cells.py`](../examples/streaming/pyflink_cells.py) when you already operate a
Flink cluster that owns stateful joins, tracks, or stays.
[`benchmark_sharded_workers.py`](../benchmarks/benchmark_sharded_workers.py) measures how
the two-tier worker pool scales across independent processes.

## Performance Options

The same windowed cell statistics can run in one process, in Kafka consumers, in
Spark, or in Flink. Each row below was measured on one 10-CPU, 7.7 GiB Linux
container (Apple M1 Pro, aarch64) on 1,000,000 pings over an hour (unless the row says
otherwise), with 1-minute tumbling windows, and checked against a single
`points_to_cells` run on the same pings.
Two jobs:

- **plain**: one cell per ping at resolution 9; count and mean speed.
- **spread**: GPS accuracy (15 m or 120 m) spread over cells at resolutions 7 and 9,
  with p50 and p90 (the two-stage partial-state job).

| Option | plain | spread + p50/p90 | Scales across | Pros | Cons |
| --- | --- | --- | --- | --- | --- |
| `points_to_cells(time=, window=)`, in process | 0.27 s in memory (Rust); 0.41 s from Arrow; 0.49–0.53 s with the NDJSON read | 3.38–3.66 s | cores (10 Rayon threads) | Fastest; no services; ~418 MiB peak PSS with the 1M-ping JSON read | One process; no exactly-once delivery or restart state; the caller feeds it |
| `dggs-stream-cli points` (NDJSON file or stdin) | 0.63–0.69 s | 4.00 s | cores (10 Rayon threads) | Streams its input in 18–21 MiB peak PSS; tumbling, sliding (0.90 s) and session windows; no Python | Same limits as in process; a pipe, not a consumer |
| [`kafka_microbatch.py`](../examples/streaming/kafka_microbatch.py): one consumer, SQLite | 9.72 s | 14.73 s | cores, in one consumer | Exactly-once results (partials, offsets, watermarks and quarantine in one transaction); simple to run | One writer: throughput is bounded by one process and its SQLite store |
| [`kafka_sharded.py`](../examples/streaming/kafka_sharded.py): two consumer groups, sharded merge | 17.51 s on 1 worker, 5.37 s on 4, 3.46 s on 8 (3.78 s on 10) | 47.60 s on 1 worker, 12.68 s on 4, 7.76 s on 8, 7.71 s on 10 | processes and machines (5.1× plain on 8 workers; 6.2× spread on 10) | Scales out without a JVM; exactly-once ingest (Kafka transactions); dead-letter topic; per-shard stores need no locks | Two topics and two consumer groups to operate; each shard's SQLite database must move with its shard; per-ping Python parsing makes one worker slower than in process |
| PyFlink SQL + pandas UDF ([`plain_sql`](../examples/streaming/pyflink_cells.py)) | 7.77 s at `p=4` (scalar UDF: 9.68 s); 9.17 s at `p=10` (scalar: 11.06 s) | not available in SQL | Flink tasks (plateaus by `p=4`) | Flink owns time, state, checkpoints and joins; plain SQL | ~1.8 GiB peak PSS at `p=10` (1,038 MiB Python workers + 870 MiB JVM) against 418 MiB in process; 1–2 s job start-up; no quantiles |
| PyFlink table function ([`spread_sql`](../examples/streaming/pyflink_cells.py)) | — | spread without quantiles: 50k pings in 16.68 s at `p=10` | Flink tasks | Accuracy spread in SQL | Row at a time (PyFlink has no vectorized table function): ~3,000 pings/s; ~1.8 GiB peak PSS at `p=10` |
| PyFlink DataStream two-stage ([`partial_quantiles`](../examples/streaming/pyflink_cells.py)) | — | ~1,200–2,000 pings/s (20k pings: 10.00 s at `p=1`, 9.91 s at `p=4`, 16.77 s at `p=10`) | Flink tasks, in principle (regresses past `p=4`) | Quantiles and other sketches in Flink; merges whole shards of cells per call | Per-record Python transport dominates: no speed-up with parallelism on one machine, and adding workers past `p=4` slows it down |
| [Flink Java + JNI](#high-throughput-flink-native-jvm-operators-via-jni) ([`examples/flink-java`](../examples/flink-java/README.md)): SQL scalar UDF; two-stage DataStream job | 3.18 s on 1 task, 2.04 s on 2, 2.08 s on 4, 2.53 s on 10 | 8.81 s on 1 task, 5.55 s on 4, 5.19 s on 8, 4.74 s on 10 | Flink tasks (1.6× for SQL at `p=2`; 1.9× for two-stage at `p=10` with a shared 10-thread Rayon pool, or 4.9× from 28.44 s to 5.78 s with `RAYON_NUM_THREADS=p`) | No Python workers: 3.8× PyFlink SQL for plain cells, and quantiles at ~211,000 pings/s against ~2,000; Flink owns state, checkpoints and joins | A JVM project plus a native library to build and ship per platform; the bridge jar must sit in `$FLINK_HOME/lib` to share one TaskManager; one Rayon pool per JVM, so tasks on one machine contend for the same cores |
| [Spark Structured Streaming](engines/spark.md#structured-streaming-for-points) ([`spark_streaming_cells.py`](../examples/streaming/spark_streaming_cells.py)): `pandas_udf` SQL; `mapInArrow` `foreachBatch` / stateful `applyInPandasWithState` | 9.46 s at `p=4`, 5.87 s at `p=10` | `foreachBatch`: 12.43 s at `p=4`, 5.86 s at `p=10`; stateful: 18.42 s at `p=4`, 14.39 s at `p=10` | Spark executors & tasks (1.6× plain, 2.1× `foreachBatch` from `p=4` to `p=10`) | Pure Python + existing wheel (no JNI/C build); `mapInArrow` hits ~171k pings/s on spread + quantiles; Spark owns checkpoints, watermarks, and Delta/Iceberg/Parquet sinks | Micro-batch latency (seconds to minutes); heavier JVM + Python worker memory than standalone Rust/Kafka; set `spark.executorEnv.RAYON_NUM_THREADS=1` per Python worker |

Choosing:

- **Start in process.** If one machine keeps up with the feed and a replay after a crash
  is acceptable, use `points_to_cells` or the CLI. For plain cells they are ~5–15× faster
  than the distributed options on the same hardware. With accuracy spread and quantiles the
  cell math dominates and the gap narrows (3.4–3.7 s in process, 4.74 s on 10-task Flink
  Java + JNI, 5.86 s on 10-task Spark `mapInArrow` `foreachBatch`, 7.71 s on 10 sharded
  Kafka workers).
- **Exactly-once on one node:** `kafka_microbatch.py`.
- **When one node cannot keep up:** `kafka_sharded.py`, which keeps scaling across worker
  processes without a JVM.
- **Already on Spark / Databricks:** use `dggs_stream.spark` (`plain_windowed_points` for
  SQL windows, `points_to_partials` + `merge_windowed_partials` for `foreachBatch` Lakehouse
  merges, and `stream_points_to_cells` for stateful cross-trigger windows).
- **Already on Flink:** prefer the Java + JNI operators, which run the plain and
  quantile jobs within 1.3–8× of in process. With PyFlink, use the SQL jobs for plain
  cells and accuracy spread, and the two-stage DataStream job for quantiles only at low
  rates, since it does not scale with parallelism there.

Sources: all measured in the same 10-CPU, 7.7 GiB Linux `aarch64` container (Python
3.12.3, PyFlink 2.3.1, Spark 4.0.1, OpenJDK 17.0.19). The NDJSON-read, CLI (`plain` /
`sliding`), and
PyFlink SQL figures are from [`benchmark_pyflink.py`](../benchmarks/benchmark_pyflink.py)
at parallelism 10 with `--memory`, plus a `plain` run at parallelism 4 (job start-up
included); CLI `spread + p50/p90` was measured on 1,000,000 pings with
`dggs-stream-cli points -r 7,9 --value speed --accuracy acc --quantiles p50,p90 --window 60 --allowed-lateness 10`.
The sharded rows and in-memory `points_to_cells` Python figures (10 Rayon threads) are
from [`benchmark_sharded_workers.py`](../benchmarks/benchmark_sharded_workers.py)
`--points 1000000 --workers 1,2,4,8,10` (one Rayon thread per worker); the micro-batch row
from feeding `CellStore` batches of 10,000 records in process, so its time includes JSON
parsing and SQLite commits but not the broker. The PyFlink two-stage row (`partial_quantiles`)
was measured on 20,000 pings at `p=1,4,10` with `RAYON_NUM_THREADS=1`. The Flink Java row
and native Rust in-memory reference times are from `examples/flink-java`'s
`ScalingBenchmark --jobs sql,two-stage --points 1000000 --two-stage-points 1000000 --parallelism 1,2,4,8,10`
(Flink 2.2 local mini-cluster, OpenJDK 17; job start-up included), plus `RAYON_NUM_THREADS=p`
runs at `p=1,4,10` for `two-stage`. The Spark Structured Streaming row is from
[`benchmark_spark_streaming.py`](../benchmarks/benchmark_spark_streaming.py)
`--points 1000000 --parallelism 4,10` (Spark 4.0.1 `local[p]`,
`spark.executorEnv.RAYON_NUM_THREADS=1`, Parquet sink via `availableNow=True`). Single runs.

## Practical Notes

- **Event time in JSON.** The examples' records carry `ts` in epoch milliseconds. Flink's
  JSON format reads that as `BIGINT`, so the table derives its time attribute with
  `rowtime AS TO_TIMESTAMP_LTZ(ts, 3)`, and the job sets `table.local-time-zone` to UTC
  so windows are reported in UTC.
- **Cell ids as `BIGINT`.** H3 ids fit a signed 64-bit integer. Ids of other grids can
  use the top bit (S2 cells on faces 4 and 5 do): store them as their signed bit pattern,
  as the micro-batch example does; `merge_partials` reads signed 64-bit ids as unsigned.
- **Workers need the library.** Every Flink TaskManager's Python environment must import
  `dggs_stream` and find its native library (`DGGS_STREAM_PYTHON_LIB` or the installed
  wheel).
- **Per-row functions cost a call each.** `h3_cell` and `cell_shares` run once per point;
  level 3 calls `points_to_cells` once per key and window, on whole batches, which is far
  cheaper per point.
- **Partial batches are bounded.** A partial run splits its output so that no batch holds
  more than 1 GiB of states.
- **Testing.** `test_streaming_examples.py` runs in CI. `test_pyflink_example.py` runs the
  three Flink jobs on a local mini-cluster and is skipped unless `apache-flink` (and Java)
  are installed; it was last run with PyFlink 2.3.1 and Java 21. The `flink-java` job in
  [`.github/workflows/ci.yml`](../.github/workflows/ci.yml) compiles `dggs_flink_jni.c`
  against `libdggs_stream_python.so` and runs `examples/flink-java`'s Maven test suite
  whenever `examples/flink-java` or the Rust C ABI changes.

---

<!-- page-nav: written by scripts/docs_nav.py; edit the page list there -->

[← PMTiles & Multi-Resolution](pmtiles.md) · [Back to README](../README.md) · [SQL API Reference →](sql-api-reference.md)
