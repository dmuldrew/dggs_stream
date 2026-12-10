# Stream Processors: Kafka and Flink

dggs_stream is not a stream processor. In a streaming stack it is the spatial kernel: it
says which cells a point falls in, with what weight, and how to aggregate and merge cell
statistics. Time, state and delivery stay with the stream processor:

| Concern | Owner |
| :--- | :--- |
| Event time, watermarks, late data, windows | Flink (or the consumer below) |
| Keyed state, checkpoints, exactly-once delivery, Kafka offsets | Flink (or the sink's transactions) |
| Point → cells, accuracy spread, cell ids, parents | dggs_stream (`lonlat_to_cell`, `point_shares`) |
| Mergeable cell statistics (sums, moments, quantile sketches, class counts) | dggs_stream (`points_to_cells(partial=True)`, `merge_partials`) |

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
GROUP BY window_start, window_end, resolution, cell
```

`SUM(fraction)` per cell equals `points_to_cells(accuracy=...)`'s `count`, and the
fraction-weighted mean its `mean`. The fractions of each point sum to 1 per resolution,
so totals are conserved.

### 3. Sketch Statistics: Partial States

Flink cannot merge quantiles, standard deviations or class distributions itself, and a
single task should not hold a whole window. Instead, each task pre-aggregates its own
points in each window with `points_to_cells(partial=True)`, whose rows carry a mergeable
`partial_state`, and a second stage keyed by cell merges them with `merge_partials`:

```text
pings ─key by device shard─▶ tumbling window ─▶ points_to_cells(partial=True)
      ─key by (window, resolution, cell)─▶ tumbling window ─▶ merge_partials ─▶ cells
```

`partial_quantiles` in [`pyflink_cells.py`](../examples/streaming/pyflink_cells.py)
implements this with two `ProcessWindowFunction`s. A window's output records are stamped
with the window's last millisecond, so the second, identical tumbling window collects every
shard's partials of a cell. Pass `merge_partials` the same `quantiles` as the partial run.
Apply filters such as `min_count` (a k-anonymity threshold) only at the merge: a cell too
small in every shard can pass once merged.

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
checks the Flink job against `enrich_points` on the same pings.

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
    ...  # drop a ping without a valid position, or behind the last joined one
    self.pending.put(value.ts, waiting + [(value.ts, value.lon, value.lat)])
    ctx.timer_service().register_event_time_timer(value.ts)

def on_timer(self, timestamp, ctx):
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
at least a minimum time. Each stay has its arrival and departure times, its centre and,
with a resolution, the centre's cell. Visits per cell (or per site, joined on the cell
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
    # When this ping can no longer be extended, if it is still the newest.
    ctx.timer_service().register_event_time_timer(value.ts + max_gap + 1)

def on_timer(self, timestamp, ctx):
    due = [pings due by `timestamp`, in time order]
    k = self._extending(anchor, last, due)  # within the gap, and the radius of the anchor
    self.run.add_all(due[:k])               # list state: appending is cheap
    if due[k:]:                             # the run ended: decide what can be
        stays, rest = dggs_stream.stay_points(table_of(self.run + due[k:]), 40, 60_000,
                                              time="ts", max_gap=max_gap, resolution=9,
                                              pending=True)
        self.run.update(rest)
    if timestamp > newest + max_gap:        # no later ping can join: decide the rest too
        stays += dggs_stream.stay_points(table_of(self.run), ...)
    ...  # emit stays
```

`_extending` tests the radius with `stay_points` itself, on two-fix tracks
[anchor, ping], so the operator and a batch run agree to the last bit. A ping at or behind
the watermark is dropped: the fixes before it are decided and their stays may already be
out, so a late ping inside a closed gap must not start a stay of its own.

The second timer matters. Without it, a device's last stay would wait for its next ping,
possibly hours later. The state per device is bounded by its longest stay plus the
watermark delay. The PyFlink test checks the job's stays against `stay_points` over each
whole track.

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
keeps; a window closes only when the lowest partition watermark passes it. As in Flink
without an idleness timeout, an idle partition holds windows open. Partitions are
registered when Kafka assigns them, so a window waits for partitions not read yet.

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
  are installed; it was last run with PyFlink 2.3.1 and Java 21.
