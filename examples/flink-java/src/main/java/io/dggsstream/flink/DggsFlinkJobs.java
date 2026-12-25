package io.dggsstream.flink;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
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
     * the observations {@code mean_speed} averages. A missing speed is NULL in a SQL table
     * and NaN in a {@link Ping}; neither passes the bound on {@code ABS(speed)}, nor does an
     * infinite speed, which the native operators leave out as well.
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
                        + "WHERE cell IS NOT NULL AND ABS(speed) <= 1.7976931348623157E308 "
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

    /**
     * Stateful per-device track interpolation ({@code track_cells} parity) without Python workers.
     */
    public static DataStream<VisitResult> trackVisits(
            DataStream<Ping> pings, int resolution, double maxGapMinutes) {
        return trackVisits(pings, resolution, maxGapMinutes, "h3", Double.NaN);
    }

    public static DataStream<VisitResult> trackVisits(
            DataStream<Ping> pings, int resolution, double maxGapMinutes, String grid) {
        return trackVisits(pings, resolution, maxGapMinutes, grid, Double.NaN);
    }

    public static DataStream<VisitResult> trackVisits(
            DataStream<Ping> pings,
            int resolution,
            double maxGapMinutes,
            String grid,
            double stepMeters) {
        return pings.keyBy(p -> p.device, Types.LONG)
                .process(
                        new TrackVisitsProcessFunction(
                                resolution, maxGapMinutes * 60_000.0, grid, stepMeters));
    }

    /**
     * Stateful per-device stay-point detection ({@code stay_points} parity) without Python workers.
     */
    public static DataStream<StayResult> deviceStays(
            DataStream<Ping> pings,
            double radiusM,
            double minMinutes,
            double maxGapMinutes,
            int resolution) {
        return deviceStays(pings, radiusM, minMinutes, maxGapMinutes, resolution, "h3");
    }

    public static DataStream<StayResult> deviceStays(
            DataStream<Ping> pings,
            double radiusM,
            double minMinutes,
            double maxGapMinutes,
            int resolution,
            String grid) {
        return pings.keyBy(p -> p.device, Types.LONG)
                .process(
                        new StayPointsProcessFunction(
                                radiusM,
                                minMinutes * 60_000.0,
                                maxGapMinutes * 60_000.0,
                                resolution,
                                grid));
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

    private static Long safeExpiryTimestamp(long baseTs, double maxGapMs) {
        if (!Double.isFinite(maxGapMs)) {
            return null;
        }
        double floorVal = Math.floor(maxGapMs);
        if (floorVal >= (double) Long.MAX_VALUE) {
            return null;
        }
        long floorGap = (long) floorVal;
        if (baseTs > Long.MAX_VALUE - floorGap - 1L) {
            return null;
        }
        return baseTs + floorGap + 1L;
    }

    /**
     * The fixes buffered at {@code timestamp}. Each buffered timestamp has its own timer, and
     * pings at or behind the watermark are dropped, so a timer finds every earlier key already
     * drained: a direct lookup replaces a scan of the whole buffer.
     */
    private static List<Fix> takeDue(MapState<Long, List<Fix>> pending, long timestamp)
            throws Exception {
        List<Fix> list = pending.get(timestamp);
        if (list == null) {
            return new ArrayList<>(0);
        }
        pending.remove(timestamp);
        return new ArrayList<>(list);
    }

    private static boolean isExpiredGap(long timestamp, long lastTs, double maxGapMs) {
        if (!Double.isFinite(maxGapMs) || timestamp <= lastTs) {
            return false;
        }
        return (double) (timestamp - lastTs) > maxGapMs;
    }

    /**
     * Stateful {@code KeyedProcessFunction} joining each device's consecutive valid fixes in
     * event-time order across out-of-order arrivals, matching {@code pyflink_cells.TrackVisits}.
     */
    public static class TrackVisitsProcessFunction
            extends KeyedProcessFunction<Long, Ping, VisitResult> {
        private static final long serialVersionUID = 1L;

        private final int resolution;
        private final double maxGapMs;
        private final String normGrid;
        private final double stepMeters;

        private transient int gridCode;
        private transient MapState<Long, List<Fix>> pending;
        private transient ValueState<Fix> previous;
        private transient ValueState<Long> expiry;

        public TrackVisitsProcessFunction(
                int resolution, double maxGapMs, String grid, double stepMeters) {
            if (Double.isNaN(maxGapMs) || maxGapMs < 0.0) {
                throw new IllegalArgumentException("maxGapMs must be non-negative, got " + maxGapMs);
            }
            if (!Double.isNaN(stepMeters) && (!Double.isFinite(stepMeters) || stepMeters <= 0.0)) {
                throw new IllegalArgumentException(
                        "stepMeters must be a positive finite number, got " + stepMeters);
            }
            this.resolution = resolution;
            this.maxGapMs = maxGapMs;
            this.normGrid = TrackInterpolator.normalizeGrid(grid);
            this.stepMeters = Double.isNaN(stepMeters)
                    ? TrackInterpolator.defaultStepMeters(this.normGrid, resolution)
                    : stepMeters;
        }

        @Override
        public void open(OpenContext openContext) {
            this.gridCode = DggsNative.gridCode(normGrid);
            DggsNative.checkResolution(gridCode, normGrid, resolution);
            this.pending = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>(
                            "pending", Types.LONG, Types.LIST(Types.POJO(Fix.class))));
            this.previous = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("previous", Types.POJO(Fix.class)));
            this.expiry = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("expiry", Types.LONG));
        }

        @Override
        public void processElement(
                Ping value, Context ctx, Collector<VisitResult> out) throws Exception {
            if (!Fix.isValidPosition(value.lon, value.lat)) {
                return;
            }
            if (value.ts <= ctx.timerService().currentWatermark()) {
                return;
            }
            Fix prev = previous.value();
            if (prev != null && value.ts < prev.ts) {
                return;
            }
            List<Fix> waiting = pending.get(value.ts);
            if (waiting == null) {
                waiting = new ArrayList<>(1);
            } else {
                waiting = new ArrayList<>(waiting);
            }
            waiting.add(new Fix(value.ts, value.lon, value.lat));
            pending.put(value.ts, waiting);
            ctx.timerService().registerEventTimeTimer(value.ts);
        }

        @Override
        public void onTimer(
                long timestamp, OnTimerContext ctx, Collector<VisitResult> out) throws Exception {
            List<Fix> due = takeDue(pending, timestamp);
            Fix prev = previous.value();
            if (due.isEmpty()) {
                if (prev != null && isExpiredGap(timestamp, prev.ts, maxGapMs)) {
                    previous.clear();
                    expiry.clear();
                }
                return;
            }
            List<Fix> fixes = new ArrayList<>(due.size() + (prev != null ? 1 : 0));
            if (prev != null) {
                fixes.add(prev);
            }
            fixes.addAll(due);
            Fix lastFix = fixes.get(fixes.size() - 1);
            previous.update(lastFix);

            Long exp = safeExpiryTimestamp(lastFix.ts, maxGapMs);
            if (exp != null) {
                Long old = expiry.value();
                if (!exp.equals(old)) {
                    // Flink keeps one timer per key and time: a buffered ping may share it.
                    if (old != null && !pending.contains(old)) {
                        ctx.timerService().deleteEventTimeTimer(old);
                    }
                    ctx.timerService().registerEventTimeTimer(exp);
                    expiry.update(exp);
                }
            }
            if (fixes.size() < 2) {
                return;
            }
            long device = ctx.getCurrentKey();
            for (VisitResult visit : TrackInterpolator.interpolate(
                    fixes, device, gridCode, normGrid, resolution, maxGapMs, stepMeters)) {
                out.collect(visit);
            }
        }
    }

    /**
     * Stateful {@code KeyedProcessFunction} for incremental stay-point detection, matching
     * {@code pyflink_cells.StayPoints}.
     */
    public static class StayPointsProcessFunction
            extends KeyedProcessFunction<Long, Ping, StayResult> {
        private static final long serialVersionUID = 1L;

        private final double radiusM;
        private final double minDurationMs;
        private final double maxGapMs;
        private final int resolution;
        private final String normGrid;
        private final String indexCol;

        private transient int gridCode;
        private transient MapState<Long, List<Fix>> pending;
        private transient ListState<Fix> run;
        private transient ValueState<Fix> anchor;
        private transient ValueState<Fix> last;
        private transient ValueState<Long> expiry;

        public StayPointsProcessFunction(
                double radiusM,
                double minDurationMs,
                double maxGapMs,
                int resolution,
                String grid) {
            if (!Double.isFinite(radiusM) || radiusM < 0.0) {
                throw new IllegalArgumentException(
                        "radiusM must be a non-negative finite number of metres, got " + radiusM);
            }
            if (!Double.isFinite(minDurationMs) || minDurationMs < 0.0) {
                throw new IllegalArgumentException(
                        "minDurationMs must be non-negative, got " + minDurationMs);
            }
            if (Double.isNaN(maxGapMs) || maxGapMs < 0.0) {
                throw new IllegalArgumentException("maxGapMs must be non-negative, got " + maxGapMs);
            }
            this.radiusM = radiusM;
            this.minDurationMs = minDurationMs;
            this.maxGapMs = maxGapMs;
            this.resolution = resolution;
            this.normGrid = TrackInterpolator.normalizeGrid(grid);
            this.indexCol = indexColumn(this.normGrid);
        }

        @Override
        public void open(OpenContext openContext) {
            this.gridCode = DggsNative.gridCode(normGrid);
            DggsNative.checkResolution(gridCode, normGrid, resolution);
            this.pending = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>(
                            "pending", Types.LONG, Types.LIST(Types.POJO(Fix.class))));
            this.run = getRuntimeContext().getListState(
                    new ListStateDescriptor<>("run", Types.POJO(Fix.class)));
            this.anchor = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("anchor", Types.POJO(Fix.class)));
            this.last = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("last", Types.POJO(Fix.class)));
            this.expiry = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("expiry", Types.LONG));
        }

        protected StayBatch invokeFindStays(
                double[] lons,
                double[] lats,
                long[] times,
                byte[] trackStarts,
                double radius,
                double minDuration,
                double maxGap,
                boolean keepPending) {
            return DggsNative.findStays(
                    lons, lats, times, trackStarts, radius, minDuration, maxGap, keepPending);
        }

        @Override
        public void processElement(
                Ping value, Context ctx, Collector<StayResult> out) throws Exception {
            if (!Fix.isValidPosition(value.lon, value.lat)) {
                return;
            }
            if (value.ts <= ctx.timerService().currentWatermark()) {
                return;
            }
            List<Fix> waiting = pending.get(value.ts);
            if (waiting == null) {
                waiting = new ArrayList<>(1);
            } else {
                waiting = new ArrayList<>(waiting);
            }
            waiting.add(new Fix(value.ts, value.lon, value.lat));
            pending.put(value.ts, waiting);
            ctx.timerService().registerEventTimeTimer(value.ts);
        }

        private int extendingPrefix(Fix anchorFix, Fix lastFix, List<Fix> due) {
            boolean infiniteGap = Double.isInfinite(maxGapMs);
            double floorVal = infiniteGap ? Double.POSITIVE_INFINITY : Math.floor(maxGapMs);
            long prevTs = lastFix.ts;
            int joined = 0;
            for (Fix f : due) {
                long dt = f.ts - prevTs;
                if (dt < 0L || (!infiniteGap && floorVal < (double) Long.MAX_VALUE && dt > (long) floorVal)) {
                    break;
                }
                prevTs = f.ts;
                joined++;
            }
            if (joined == 0) {
                return 0;
            }
            int pairRows = 2 * joined;
            double[] lons = new double[pairRows];
            double[] lats = new double[pairRows];
            long[] times = new long[pairRows];
            byte[] starts = new byte[pairRows];
            for (int i = 0; i < joined; i++) {
                Fix f = due.get(i);
                int base = 2 * i;
                lons[base] = anchorFix.lon;
                lats[base] = anchorFix.lat;
                times[base] = anchorFix.ts;
                starts[base] = 1;
                lons[base + 1] = f.lon;
                lats[base + 1] = f.lat;
                times[base + 1] = f.ts;
                starts[base + 1] = 0;
            }
            StayBatch check = invokeFindStays(lons, lats, times, starts, radiusM, 0.0, -1.0, true);
            int[] openPair = new int[joined];
            for (int p = 0; p < check.numPending(); p++) {
                int pf = check.pendingFirst[p];
                int pe = check.pendingEnd[p];
                if ((pf & 1) == 0 && pe - pf == 2) {
                    openPair[pf / 2] = 2;
                }
            }
            int extending = 0;
            while (extending < joined && openPair[extending] == 2) {
                extending++;
            }
            return extending;
        }

        private StayBatch runNativeStays(List<Fix> fixes, boolean keepPending) {
            int n = fixes.size();
            boolean sorted = true;
            for (int i = 1; i < n; i++) {
                if (fixes.get(i).ts < fixes.get(i - 1).ts) {
                    sorted = false;
                    break;
                }
            }
            if (!sorted) {
                fixes.sort(Comparator.comparingLong(f -> f.ts));
            }
            double[] lons = new double[n];
            double[] lats = new double[n];
            long[] times = new long[n];
            byte[] starts = new byte[n];
            for (int i = 0; i < n; i++) {
                Fix f = fixes.get(i);
                lons[i] = f.lon;
                lats[i] = f.lat;
                times[i] = f.ts;
                starts[i] = i == 0 ? (byte) 1 : (byte) 0;
            }
            double gapArg = Double.isInfinite(maxGapMs) ? -1.0 : maxGapMs;
            return invokeFindStays(
                    lons, lats, times, starts, radiusM, minDurationMs, gapArg, keepPending);
        }

        private void emitStays(
                long device, List<Fix> fixes, StayBatch batch, Collector<StayResult> out) {
            int n = batch.numStays();
            if (n == 0) {
                return;
            }
            double[] cLons = new double[n];
            double[] cLats = new double[n];
            for (int k = 0; k < n; k++) {
                double[] ll = TrackInterpolator.sphericalCentroid(fixes, batch.first[k], batch.last[k]);
                cLons[k] = ll[0];
                cLats[k] = ll[1];
            }
            long[] cells = DggsNative.lonlatToCells(gridCode, cLons, cLats, resolution);
            for (int k = 0; k < n; k++) {
                Fix fFirst = fixes.get(batch.first[k]);
                Fix fLast = fixes.get(batch.last[k]);
                out.collect(
                        new StayResult(
                                device,
                                fFirst.ts,
                                fLast.ts,
                                (double) (fLast.ts - fFirst.ts),
                                (long) (batch.last[k] - batch.first[k] + 1),
                                cLons[k],
                                cLats[k],
                                cells[k],
                                indexCol));
            }
        }

        private List<Fix> readRun() throws Exception {
            List<Fix> items = new ArrayList<>();
            Iterable<Fix> iter = run.get();
            if (iter != null) {
                for (Fix f : iter) {
                    items.add(f);
                }
            }
            return items;
        }

        @Override
        public void onTimer(
                long timestamp, OnTimerContext ctx, Collector<StayResult> out) throws Exception {
            List<Fix> due = takeDue(pending, timestamp);

            long device = ctx.getCurrentKey();
            Fix anchorFix = anchor.value();
            Fix lastFix = last.value();

            if (!due.isEmpty() && anchorFix != null && lastFix != null) {
                int k = extendingPrefix(anchorFix, lastFix, due);
                if (k > 0) {
                    run.addAll(due.subList(0, k));
                    lastFix = due.get(k - 1);
                    due = due.subList(k, due.size());
                }
            }
            if (!due.isEmpty()) {
                List<Fix> fixes = anchorFix != null ? readRun() : new ArrayList<>(due.size());
                fixes.addAll(due);
                StayBatch batch = runNativeStays(fixes, true);
                emitStays(device, fixes, batch, out);
                if (batch.numPending() > 0) {
                    int pStart = batch.pendingFirst[0];
                    int pEnd = batch.pendingEnd[0];
                    List<Fix> nextRun = new ArrayList<>(fixes.subList(pStart, pEnd));
                    run.update(nextRun);
                    anchorFix = nextRun.get(0);
                    lastFix = nextRun.get(nextRun.size() - 1);
                } else {
                    run.clear();
                    anchorFix = null;
                    lastFix = null;
                }
            }

            // The end of a bounded input advances the watermark to Long.MAX_VALUE: with no
            // finite gap expiry, that terminal timer closes the open run.
            boolean finished = timestamp == Long.MAX_VALUE;
            if (anchorFix != null
                    && lastFix != null
                    && (finished || isExpiredGap(timestamp, lastFix.ts, maxGapMs))) {
                List<Fix> fixes = readRun();
                if (!fixes.isEmpty()) {
                    StayBatch finalBatch = runNativeStays(fixes, false);
                    emitStays(device, fixes, finalBatch, out);
                }
                run.clear();
                anchor.clear();
                last.clear();
                expiry.clear();
            } else if (anchorFix != null && lastFix != null) {
                anchor.update(anchorFix);
                last.update(lastFix);
                Long gapExpiry = safeExpiryTimestamp(lastFix.ts, maxGapMs);
                // Without a finite gap expiry, the run waits for the end of the input.
                Long exp = gapExpiry != null ? gapExpiry : Long.MAX_VALUE;
                Long old = expiry.value();
                if (!exp.equals(old)) {
                    // Flink keeps one timer per key and time: a buffered ping may share it.
                    if (old != null && !pending.contains(old)) {
                        ctx.timerService().deleteEventTimeTimer(old);
                    }
                    ctx.timerService().registerEventTimeTimer(exp);
                    expiry.update(exp);
                }
            } else {
                anchor.clear();
                last.clear();
                expiry.clear();
            }
        }
    }
}
