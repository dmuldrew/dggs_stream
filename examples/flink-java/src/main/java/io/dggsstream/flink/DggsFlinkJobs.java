package io.dggsstream.flink;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.util.Collector;

/**
 * Native-JVM Apache Flink operators backed by {@link DggsNative} (JNI + Arrow C Data Interface).
 *
 * <p>No Python interpreter or Apache Beam worker processes are launched.
 */
public final class DggsFlinkJobs {
    public static final String[] STATS = {"count", "mean", "stddev", "min", "max", "p50", "p90"};

    private DggsFlinkJobs() {}

    /**
     * Level 1: per-window cell count and mean speed via an in-JVM scalar UDF. Pings without
     * a speed are left out, as in {@code pyflink_cells.plain_sql}, so {@code points} counts
     * the observations {@code mean_speed} averages.
     */
    public static Table plainSql(StreamTableEnvironment tEnv, int resolution) {
        return plainSql(tEnv, "pings", resolution);
    }

    public static Table plainSql(StreamTableEnvironment tEnv, String sourceView, int resolution) {
        tEnv.createTemporaryFunction("h3_cell", new H3CellScalarFunction("h3"));
        String celledView = sourceView + "_celled_" + System.nanoTime();
        tEnv.executeSql(
                "CREATE TEMPORARY VIEW " + celledView + " AS "
                        + "SELECT rowtime, speed, h3_cell(lon, lat, "
                        + resolution
                        + ") AS cell FROM "
                        + sourceView);
        return tEnv.sqlQuery(
                "SELECT window_start, cell, COUNT(*) AS points, AVG(speed) AS mean_speed "
                        + "FROM TABLE(TUMBLE(TABLE " + celledView + ", "
                        + "DESCRIPTOR(rowtime), INTERVAL '1' MINUTE)) "
                        + "WHERE cell IS NOT NULL AND speed IS NOT NULL "
                        + "GROUP BY window_start, window_end, cell");
    }

    /**
     * Read pre-split {@code part-*.ndjson} files with one watermarked source stream per file so
     * fast readers cannot steal later splits behind an already-advanced watermark.
     */
    public static DataStream<Ping> readSplitPings(
            StreamExecutionEnvironment env, Path splitDir, long latenessMs) throws Exception {
        List<Path> files;
        try (var stream = Files.list(splitDir)) {
            files = stream
                    .filter(p -> p.getFileName().toString().startsWith("part-")
                            && p.getFileName().toString().endsWith(".ndjson"))
                    .filter(p -> {
                        try {
                            return Files.size(p) > 0;
                        } catch (java.io.IOException e) {
                            throw new java.io.UncheckedIOException(e);
                        }
                    })
                    .sorted()
                    .toList();
        }
        if (files.isEmpty()) {
            throw new IllegalArgumentException("No non-empty part-*.ndjson files in " + splitDir);
        }
        List<DataStream<Ping>> branches = new ArrayList<>(files.size());
        for (int i = 0; i < files.size(); i++) {
            Path file = files.get(i);
            FileSource<String> src = FileSource.forRecordStreamFormat(
                    new TextLineInputFormat(),
                    new org.apache.flink.core.fs.Path(file.toUri()))
                    .build();
            WatermarkStrategy<Ping> wm = WatermarkStrategy
                    .<Ping>forBoundedOutOfOrderness(Duration.ofMillis(latenessMs))
                    .withTimestampAssigner((ping, ts) -> ping.ts);
            branches.add(env.fromSource(src, WatermarkStrategy.noWatermarks(), "pings-" + i)
                    .setParallelism(1)
                    .map(Ping::parseJson)
                    .setParallelism(1)
                    .assignTimestampsAndWatermarks(wm)
                    .setParallelism(1));
        }
        DataStream<Ping> union = branches.get(0);
        if (branches.size() > 1) {
            @SuppressWarnings("unchecked")
            DataStream<Ping>[] rest = branches.subList(1, branches.size()).toArray(new DataStream[0]);
            union = union.union(rest);
        }
        return union;
    }

    /**
     * Level 3: two-stage partial quantiles and accuracy spread without Python workers.
     *
     * <p>Stage 1 aggregates each {@code (device shard, 1-min window)} once in native Rust and
     * partitions the partials by SplitMix64 {@code mergeShard(cell, mergeShards)} into compact
     * {@link PackedPartial} POJOs. Stage 2 concatenates each {@code (window, mergeShard)} key
     * and calls {@code merge_partials} once.
     */
    public static DataStream<CellResult> twoStageBatched(
            DataStream<Ping> pings,
            int[] resolutions,
            int deviceShards,
            int mergeShards,
            String quantiles) {
        return twoStageBatched(pings, resolutions, deviceShards, mergeShards, quantiles, "h3");
    }

    public static DataStream<CellResult> twoStageBatched(
            DataStream<Ping> pings,
            int[] resolutions,
            int deviceShards,
            int mergeShards,
            String quantiles,
            String grid) {
        Duration window = Duration.ofMinutes(1);
        DataStream<PackedPartial> partials = pings
                .keyBy(p -> Math.floorMod(p.device, deviceShards))
                .window(TumblingEventTimeWindows.of(window))
                .process(new PartialWindowFunction(resolutions, mergeShards, quantiles, grid));

        return partials
                .keyBy(pp -> Tuple2.of(pp.windowStart, pp.mergeShard),
                        Types.TUPLE(Types.LONG, Types.INT))
                .window(TumblingEventTimeWindows.of(window))
                .process(new MergeWindowFunction(quantiles, grid));
    }

    /** The native output's index column: the grid name in lower case, then {@code _index}. */
    static String indexColumn(String grid) {
        return grid.trim().toLowerCase(java.util.Locale.ROOT) + "_index";
    }

    static String pointsOptionsJson(
            String grid, int[] resolutions, String quantiles, String indexCol, boolean partial) {
        String resArr = Arrays.stream(resolutions)
                .mapToObj(Integer::toString)
                .collect(Collectors.joining(","));
        StringBuilder sb = new StringBuilder();
        sb.append("{\"grid\":\"").append(grid).append("\",\"resolutions\":[").append(resArr).append(']');
        if (quantiles != null && !quantiles.isEmpty()) {
            sb.append(",\"quantiles\":\"").append(quantiles).append('"');
        }
        if (partial) {
            sb.append(",\"columns\":[\"resolution\",\"").append(indexCol).append("\"],\"partial\":true");
        }
        sb.append('}');
        return sb.toString();
    }

    static String mergeOptionsJson(String grid, String quantiles) {
        StringBuilder sb = new StringBuilder();
        sb.append("{\"grid\":\"").append(grid).append('"');
        if (quantiles != null && !quantiles.isEmpty()) {
            sb.append(",\"quantiles\":\"").append(quantiles).append('"');
        }
        sb.append('}');
        return sb.toString();
    }

    public static final class PartialWindowFunction
            extends ProcessWindowFunction<Ping, PackedPartial, Integer, TimeWindow> {
        private static final long serialVersionUID = 1L;

        private final int[] resolutions;
        private final int mergeShards;
        private final String quantiles;
        private final String grid;
        private final String indexCol;
        private final String optionsJson;

        public PartialWindowFunction(
                int[] resolutions, int mergeShards, String quantiles, String grid) {
            this.resolutions = resolutions.clone();
            this.mergeShards = mergeShards;
            this.quantiles = quantiles == null ? "" : quantiles;
            this.grid = grid;
            this.indexCol = indexColumn(grid);
            this.optionsJson = pointsOptionsJson(grid, resolutions, this.quantiles, indexCol, true);
        }

        @Override
        public void process(
                Integer key,
                Context context,
                Iterable<Ping> elements,
                Collector<PackedPartial> out) {
            List<Ping> rows = new ArrayList<>();
            for (Ping p : elements) {
                rows.add(p);
            }
            int n = rows.size();
            if (n == 0) {
                return;
            }
            double[] lons = new double[n];
            double[] lats = new double[n];
            double[] vals = new double[n];
            double[] accs = new double[n];
            boolean hasAcc = false;
            for (int i = 0; i < n; i++) {
                Ping p = rows.get(i);
                lons[i] = p.lon;
                lats[i] = p.lat;
                vals[i] = p.speed;
                accs[i] = p.acc;
                if (!Double.isNaN(p.acc)) {
                    hasAcc = true;
                }
            }
            PartialBatch batch = DggsNative.pointsToPartials(
                    lons, lats, vals, hasAcc ? accs : null, hasAcc, indexCol, optionsJson);
            long windowStart = context.window().getStart();
            for (PackedPartial packed : batch.partitionByShard(windowStart, mergeShards)) {
                out.collect(packed);
            }
        }
    }

    public static final class MergeWindowFunction
            extends ProcessWindowFunction<PackedPartial, CellResult, Tuple2<Long, Integer>, TimeWindow> {
        private static final long serialVersionUID = 1L;

        private final String indexCol;
        private final String optionsJson;

        public MergeWindowFunction(String quantiles, String grid) {
            String q = quantiles == null ? "" : quantiles;
            this.indexCol = indexColumn(grid);
            this.optionsJson = mergeOptionsJson(grid, q);
        }

        @Override
        public void process(
                Tuple2<Long, Integer> key,
                Context context,
                Iterable<PackedPartial> elements,
                Collector<CellResult> out) {
            PartialBatch combined = PartialBatch.concat(elements);
            if (combined.numRows() == 0) {
                return;
            }
            CellStatsBatch merged = DggsNative.mergePartials(
                    combined.resolutions,
                    combined.cells,
                    combined.stateOffsets,
                    combined.stateBytes,
                    indexCol,
                    STATS,
                    null, // native schema includes only the configured percentiles
                    optionsJson);
            long windowStart = key.f0;
            int n = merged.numRows();
            double[] cnt = merged.stats[0];
            double[] mean = merged.stats[1];
            double[] std = merged.stats[2];
            double[] min = merged.stats[3];
            double[] max = merged.stats[4];
            double[] p50 = merged.stats[5];
            double[] p90 = merged.stats[6];
            for (int i = 0; i < n; i++) {
                CellResult result = new CellResult(
                        windowStart,
                        Byte.toUnsignedInt(merged.resolutions[i]),
                        merged.cells[i],
                        cnt[i],
                        mean[i],
                        std[i],
                        min[i],
                        max[i],
                        p50 == null ? Double.NaN : p50[i],
                        p90 == null ? Double.NaN : p90[i]);
                result.indexColumn = indexCol;
                out.collect(result);
            }
        }
    }
}
