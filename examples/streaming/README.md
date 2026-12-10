# Streaming Examples

Windowed DGGS cell statistics from a stream of points. The guide is
[Stream Processors: Kafka and Flink](../../docs/stream-processors.md).

| File | What it shows |
| :--- | :--- |
| `kafka_microbatch.py` | A plain Kafka consumer with exactly-once results: partial states, offsets, per-partition watermarks and quarantined records committed in one transaction per batch, windows merged when every partition's watermark passes them. Needs `confluent-kafka` to run against a broker; the store logic needs only pyarrow. |
| `pyflink_cells.py` | PyFlink jobs: one cell per point (scalar UDF + window aggregation), accuracy spread (`point_shares` table function), quantiles through partial states merged per cell, enrichment from raster cell statistics (`CellLookup` in a vectorized UDF), track interpolation between each device's pings (`track_cells` in a keyed process function), and stay points (`stay_points` with the undecided fixes in keyed state). |

Both are tested against a batch run over each window's points:
`crates/dggs-stream-python/tests/pytest/test_streaming_examples.py` (in CI) and
`test_pyflink_example.py` (skipped unless `apache-flink` and Java are installed).
