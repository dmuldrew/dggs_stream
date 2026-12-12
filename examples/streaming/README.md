# Streaming Examples

Windowed DGGS cell statistics from a stream of points. The guide is
[Stream Processors: Kafka and Flink](../../docs/stream-processors.md).

| File | What it shows |
| :--- | :--- |
| `kafka_microbatch.py` | A plain Kafka consumer with exactly-once results: partial states, offsets, per-partition watermarks and quarantined records committed in one transaction per batch; partition assignment/revocation keeps stored offsets accurate and closes windows when active partition watermarks pass them. Needs `confluent-kafka` to run against a broker; the store logic needs only pyarrow. |
| `pyflink_cells.py` | PyFlink jobs: one cell per point (scalar UDF + window aggregation), accuracy spread (`point_shares` table function), quantiles through partial states merged per cell, enrichment from raster cell statistics (`CellLookup` in a vectorized UDF), track interpolation between each device's pings (`track_cells` in a keyed process function), and stay points (`stay_points` with the undecided fixes in keyed state). |
| `wildfire_lookup.py`, `pyflink_wildfire.py` | The guide's worked example: wildfire hazard classes and population from two rasters into one H3 lookup table, then a PyFlink job that tags each ping with its high-hazard share, hazard class and people (a ROW-typed vectorized UDF), raises alerts and counts exposure per minute. |

Both are tested against a batch run over each window's points:
`crates/dggs-stream-python/tests/pytest/test_streaming_examples.py` (in CI) and
`test_pyflink_example.py` (skipped unless `apache-flink` and Java are installed). The
wildfire example is tested in `test_wildfire_example.py`: the lookup and per-batch
context run in CI, the Flink job where PyFlink is installed.
