# Native-JVM Apache Flink Operators via JNI

`examples/flink-java` runs `dggs_stream` directly inside Apache Flink TaskManager JVMs (Java 17/21 LTS) with **zero Python UDF/Beam worker processes**. A small C11 JNI bridge (`native/dggs_flink_jni.c`) `dlopen`s `libdggs_stream_python` and exchanges columns through the Arrow C Data Interface (`ArrowArrayStream`):

- **`H3CellScalarFunction`**: Flink SQL `ScalarFunction` calling `dggs_stream_py_grid_lonlat_to_cell` in-process.
- **`DggsFlinkJobs.twoStageBatched`**: Stage 1 (`PartialWindowFunction`) calls `dggs_stream_py_points_open` / `points_next` with `partial=True` per `(device_shard, window)` and splits partials by SplitMix64 `mergeShard(cell, mergeShards)` into compact `PackedPartial` POJOs; Stage 2 (`MergeWindowFunction`) merges each `(window, merge_shard)` key in one `dggs_stream_py_merge_partials_v2` call.
- **`DggsFlinkJobs.trackVisits`**: Stateful `KeyedProcessFunction` (`TrackVisitsProcessFunction`) sorting out-of-order fixes per device by event-time watermark and interpolating great-circle paths into cell visits via batched `dggs_stream_py_grid_lonlat_to_cell` calls.
- **`DggsFlinkJobs.deviceStays`**: Stateful `KeyedProcessFunction` (`StayPointsProcessFunction`) detecting stay points per device incrementally via `dggs_stream_py_stays` (extending open runs in O(1) per fix and assigning spherical-centroid cell IDs).

## Several Jobs in One TaskManager

The JVM binds a JNI library to the first classloader that loads it, and Flink gives each
job its own user-code classloader. In a session cluster, a second job on the same
TaskManager would fail with `UnsatisfiedLinkError: ... already loaded in another
classloader`. Load the bridge once, from Flink's parent classloader:

1. Copy the example's jar (`mvn package`, `target/dggs-flink-java-*.jar`) into
   `$FLINK_HOME/lib` on every TaskManager.
2. In the Flink configuration, set
   `classloader.parent-first-patterns.additional: io.dggsstream.flink.` so jobs use the
   parent's copy of these classes even when their own jars bundle them.

Application clusters (one job per cluster) need neither step.

## Build & Test

1. Build the Rust shared library:

   ```bash
   cargo build --release -p dggs-stream-python --lib
   ```

2. Compile the JNI bridge (`libdggs_flink_jni.so` on Linux, `libdggs_flink_jni.dylib` on macOS):

   ```bash
   ./examples/flink-java/native/build.sh
   ```

3. Run tests and the scaling benchmark (do **not** set `RAYON_NUM_THREADS=1` inside a multi-slot TaskManager JVM — unlike PyFlink's separate Python worker processes, all TaskManager slots share one JVM process and one Rayon thread pool, so leave `RAYON_NUM_THREADS` unset or set it to the TaskManager's CPU core quota):

   ```bash
   cd examples/flink-java
   DGGS_STREAM_PYTHON_LIB="$PWD/../../target/release/libdggs_stream_python.so" \
   DGGS_FLINK_JNI_LIB="$PWD/native/libdggs_flink_jni.so" \
     mvn test

   DGGS_STREAM_PYTHON_LIB="$PWD/../../target/release/libdggs_stream_python.so" \
   DGGS_FLINK_JNI_LIB="$PWD/native/libdggs_flink_jni.so" \
     mvn -q compile exec:exec \
       -Dexec.executable=java \
       -Dexec.args="--add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED -Xmx4g -classpath %classpath io.dggsstream.flink.ScalingBenchmark --markdown --parallelism 1,2,4,8,10"
   ```
