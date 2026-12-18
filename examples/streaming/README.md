# Streaming Examples

Windowed DGGS cell statistics from a stream of points. The guide is
[Stream Processors: Kafka and Flink](../../docs/stream-processors.md).

| File | What it shows |
| :--- | :--- |
| `kafka_microbatch.py` | A plain Kafka consumer with exactly-once results: partial states, offsets, per-partition watermarks and quarantined records committed in one transaction per batch; partition assignment/revocation keeps stored offsets accurate and closes windows when active partition watermarks pass them. Needs `confluent-kafka` to run against a broker; the store logic needs only pyarrow. |
| `kafka_sharded.py` | Multi-node scale-out without Flink: a Tier-1 `IngestWorker` consumer group aggregates batches with `points_to_cells(partial=True)`, packs SplitMix64-sharded Arrow IPC blobs (`PartialEnvelope`) plus per-partition `WatermarkEnvelope`s onto `pings.partials` using Kafka transactions, and a Tier-2 `MergeShardStore` consumer group merges each shard in its own lock-free SQLite store. Includes a local `demo` subcommand; live Kafka needs `confluent-kafka`. |
| `pyflink_cells.py` | PyFlink jobs: one cell per point (scalar UDF + window aggregation), accuracy spread (`point_shares` table function), quantiles through partial states merged per cell, enrichment from raster cell statistics (`CellLookup` in a vectorized UDF), track interpolation between each device's pings (`track_cells` in a keyed process function), and stay points (`stay_points` with the undecided fixes in keyed state). See also [`examples/flink-java`](../flink-java/README.md) for native JVM Flink operators calling the C ABI via JNI without Python workers. |
| `spark_streaming_cells.py` | Apache Spark Structured Streaming jobs (Spark 4.0+; all but `stream_points_to_cells` also run on 3.5) (`dggs_stream.spark`): vectorized `pandas_udf` windowed aggregation (`plain_windowed_points`), Stage-1 `mapInArrow` partials + `foreachBatch` Lakehouse merge (`points_to_partials` / `merge_windowed_partials`), and `applyInPandasWithState` two-stage quantile aggregation (`stream_points_to_cells`). Includes `--demo` mode. |
| `wildfire_lookup.py`, `pyflink_wildfire.py` | The guide's worked example: wildfire hazard classes and population from two rasters into one H3 lookup table, then a PyFlink job that tags each ping with its high-hazard share, hazard class and people (a ROW-typed vectorized UDF), raises alerts and counts exposure per minute. |
| `vessel_traffic.py` | The guide's second worked example: port calls and anchorage waits from AIS stays (`stay_points`, harbour polygons filled with `polygon_to_cells`), lane traffic from AIS tracks (`track_cells`: vessel-hours, transits and vessels per cell, including cells no fix lands in), and `VesselStreams`, which does both one batch at a time without a stream processor. Runs on its own synthetic AIS: `python vessel_traffic.py`. |
| `copc_canopy_height.py` | Point clouds onto DGGS cells (`copc_info`, `scan_copc`, `CopcCellsReader`): header/octree inspection, LOD preview via `target_spacing`, single-pass canopy height model (`mode="canopy"` with `canopy_quantile`) and ASPRS class breakdown (`mode="classification"`) with north-to-south early cell eviction. Runs on a bundled `.copc.laz` sample or any path/URL: `python copc_canopy_height.py`. |
| `swath_sentinel5p_no2.py` | Satellite swaths onto DGGS cells (`swath_to_cells`, `SwathCellsReader`): polar-turning Sentinel-5P orbits with `EvictionKey::Scanline` mid-orbit cell eviction, 4-corner footprint polygons crossing ±180°, `qa_min=0.75` screening, `composite='daily'`, and MODIS/VIIRS bow-tie overlap (`average`, `cutline`, `first`). |
| `zarr_climate_cube.py` | Zarr v2/v3 (`zarrs`-backed) and Kerchunk v1 climate cube example (`zarr_info`, `scan_zarr`, `ZarrCellsReader`): compares `time_major` vs. `space_major` chunk reads, folds steps via `time_agg="mean"`, matches a byte-range Kerchunk JSON store bit-for-bit, removes polar bias with `ground_area=True`, and maps a CORDEX rotated-pole cube onto WGS84 H3 cells. Runs standalone with `pyarrow` + `dggs_stream` (no `zarr`, `xarray`, or NetCDF/HDF5 deps). |
| `geoparquet_dasymetric.py` | Spatially sorted GeoParquet lines and polygons (`sort_geometries`, `parquet_geometry_order`) with north-to-south cell eviction (`geometries_to_cells`), exact road-network geodesic length (`weight_by="length"`), and dasymetric population disaggregation using built-up cell weights (`dasymetric_weights`). Runs standalone: `python geoparquet_dasymetric.py`. |
| `anonymous_telemetry.py` | The guide's third worked example: adaptive-resolution `k`-anonymity rollups (`rollup_k_anonymous`) on synthetic cellular signal telemetry — showing why naive `min_count` leaks a lone 200-ping device, comparing `mode="collapse"` vs `"preserve_dense"` on S2 (`res=14` down to `min_resolution=11`), auditing zero leaks/overlaps (`verify_k_anonymity`), and streaming partial `entity_state` batches via `WindowedAnonymousRollup`. Runs standalone: `python anonymous_telemetry.py`. |
| `duckdb_triggers.py` | Windowing inside DuckDB 2.0 with no stream processor: statement-level triggers (`REFERENCING NEW TABLE AS batch`) fold each inserted batch into per-minute `point_partial` states, keep live counts with `MERGE`, close 5-minute windows into a polled outbox table (`h3_merge_partials`) once the watermark passes them, and prune closed state, all in the inserting transaction. Needs `duckdb>=2.0` and the extension built with `--features duckdb-api-v1_5_6`: `python duckdb_triggers.py path/to/dggs_stream.duckdb_extension`. |

Both are tested against a batch run over each window's points:
`crates/dggs-stream-python/tests/pytest/test_streaming_examples.py` (in CI),
`test_sharded_kafka_example.py` (in CI), and
`test_pyflink_example.py` (skipped unless `apache-flink` and Java are installed). The
wildfire example is tested in `test_wildfire_example.py`: the lookup and per-batch
context run in CI, the Flink job where PyFlink is installed. The vessel example is
tested in `test_vessel_traffic_example.py` (in CI), including streamed batches against
one batch run. The GeoParquet dasymetric example is tested in
`test_geoparquet_dasymetric_example.py` (in CI).
one batch run. The anonymous telemetry example is tested in
`test_anonymous_telemetry_example.py` (in CI). The DuckDB trigger example is tested in
`test_duckdb_triggers_example.py` (in CI, where the pytest job builds the DuckDB 2.0 extension;
skipped elsewhere unless `DGGS_STREAM_DUCKDB_EXTENSION` names one).
