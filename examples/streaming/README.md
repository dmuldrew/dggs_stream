# Streaming Examples

Windowed DGGS cell statistics from a stream of points. The guide is
[Stream Processors: Kafka and Flink](../../docs/stream-processors.md).

| File | What it shows |
| :--- | :--- |
| `kafka_microbatch.py` | A plain Kafka consumer with exactly-once results: partial states, offsets, per-partition watermarks and quarantined records committed in one transaction per batch; partition assignment/revocation keeps stored offsets accurate and closes windows when active partition watermarks pass them. Needs `confluent-kafka` to run against a broker; the store logic needs only pyarrow. |
| `pyflink_cells.py` | PyFlink jobs: one cell per point (scalar UDF + window aggregation), accuracy spread (`point_shares` table function), quantiles through partial states merged per cell, enrichment from raster cell statistics (`CellLookup` in a vectorized UDF), track interpolation between each device's pings (`track_cells` in a keyed process function), and stay points (`stay_points` with the undecided fixes in keyed state). See also [`examples/flink-java`](../flink-java/README.md) for native JVM Flink operators calling the C ABI via JNI without Python workers. |
| `wildfire_lookup.py`, `pyflink_wildfire.py` | The guide's worked example: wildfire hazard classes and population from two rasters into one H3 lookup table, then a PyFlink job that tags each ping with its high-hazard share, hazard class and people (a ROW-typed vectorized UDF), raises alerts and counts exposure per minute. |

| `vessel_traffic.py` | The guide's second worked example: port calls and anchorage waits from AIS stays (`stay_points`, harbour polygons filled with `polygon_to_cells`), lane traffic from AIS tracks (`track_cells`: vessel-hours, transits and vessels per cell, including cells no fix lands in), and `VesselStreams`, which does both one batch at a time without a stream processor. Runs on its own synthetic AIS: `python vessel_traffic.py`. |

Both are tested against a batch run over each window's points:
`crates/dggs-stream-python/tests/pytest/test_streaming_examples.py` (in CI) and
`test_pyflink_example.py` (skipped unless `apache-flink` and Java are installed). The
wildfire example is tested in `test_wildfire_example.py`: the lookup and per-batch
context run in CI, the Flink job where PyFlink is installed. The vessel example is
tested in `test_vessel_traffic_example.py` (in CI), including streamed batches against
one batch run.
