package io.dggsstream.flink;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.TimeDomain;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DggsFlinkTest {

    @Test
    void pingUsesTopLevelEventTime() {
        Ping ping = Ping.parseJson("{\"metadata\":{\"ts\":1},\"ts\":9007199254740993}");
        assertEquals(9007199254740993L, ping.ts);
        assertThrows(IllegalArgumentException.class, () -> Ping.parseJson("{\"ts\":null}"));
    }

    @Test
    void optionalPercentilesFollowTheNativeSchema() {
        String spec = "p90";
        PartialBatch partial = DggsNative.pointsToPartials(
                new double[] {2.35}, new double[] {48.86}, new double[] {5.0},
                null, false, "h3_index",
                DggsFlinkJobs.pointsOptionsJson("h3", new int[] {9}, spec, "h3_index", true));
        CellStatsBatch merged = DggsNative.mergePartials(
                partial.resolutions, partial.cells, partial.stateOffsets, partial.stateBytes,
                "h3_index", DggsFlinkJobs.STATS, null, DggsFlinkJobs.mergeOptionsJson("h3", spec));
        assertEquals(1, merged.numRows());
        org.junit.jupiter.api.Assertions.assertNull(merged.stats[5]);
        assertTrue(Double.isFinite(merged.stats[6][0]));
        byte[] paddedState = java.util.Arrays.copyOf(partial.stateBytes, partial.stateBytes.length + 1);
        assertThrows(RuntimeException.class, () -> DggsNative.mergePartials(
                partial.resolutions, partial.cells, partial.stateOffsets, paddedState,
                "h3_index", DggsFlinkJobs.STATS, null, DggsFlinkJobs.mergeOptionsJson("h3", spec)));
        CellResult row = new CellResult();
        row.indexColumn = "s2_index";
        row.cell = Long.MIN_VALUE;
        assertTrue(row.toJsonLine().contains("\"s2_index\":9223372036854775808"));
        row.p50 = Double.NaN;
        assertTrue(row.toJsonLine().contains("\"p50\":null"));
    }

    @Test
    void plainSqlLeavesOutPingsWithoutSpeed(@TempDir Path tmp) throws Exception {
        List<Ping> pings = ScalingBenchmark.generatePings(600, 3.0, false, 6L);
        Path dir = Files.createDirectories(tmp.resolve("null-speed"));
        StringBuilder lines = new StringBuilder();
        Map<String, double[]> want = new HashMap<>();  // window:cell -> {count, sum}
        int h3 = DggsNative.gridCode("h3");
        for (int i = 0; i < pings.size(); i++) {
            Ping p = pings.get(i);
            boolean noSpeed = i % 5 == 0;
            lines.append("{\"device\":").append(p.device).append(",\"ts\":").append(p.ts)
                    .append(",\"lon\":").append(p.lon).append(",\"lat\":").append(p.lat)
                    .append(",\"speed\":").append(noSpeed ? "null" : Double.toString(p.speed))
                    .append(",\"acc\":null}\n");
            if (!noSpeed) {
                long w = p.ts - Math.floorMod(p.ts, 60_000L);
                double[] acc = want.computeIfAbsent(
                        w + ":" + DggsNative.lonlatToCell(h3, p.lon, p.lat, 9), k -> new double[2]);
                acc[0] += 1;
                acc[1] += p.speed;
            }
        }
        Files.writeString(dir.resolve("part-0.ndjson"), lines, StandardCharsets.UTF_8);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
        tEnv.getConfig().setLocalTimeZone(ZoneId.of("UTC"));
        tEnv.executeSql(String.format(
                "CREATE TABLE pings ("
                        + "device BIGINT, ts BIGINT, lon DOUBLE, lat DOUBLE, speed DOUBLE, acc DOUBLE,"
                        + "rowtime AS TO_TIMESTAMP_LTZ(ts, 3),"
                        + "WATERMARK FOR rowtime AS rowtime - INTERVAL '10' SECOND"
                        + ") WITH ('connector' = 'filesystem', 'path' = '%s', 'format' = 'json')",
                dir.toAbsolutePath()));
        Map<String, double[]> got = new HashMap<>();
        try (CloseableIterator<Row> it = DggsFlinkJobs.plainSql(tEnv, "pings", 9).execute().collect()) {
            while (it.hasNext()) {
                Row r = it.next();
                long winMs = r.<java.time.LocalDateTime>getFieldAs(0)
                        .atZone(ZoneId.of("UTC")).toInstant().toEpochMilli();
                long pts = r.getFieldAs(2);
                double mean = r.getFieldAs(3);
                got.put(winMs + ":" + r.<Long>getFieldAs(1), new double[] {pts, mean});
            }
        }
        assertEquals(want.size(), got.size());
        for (Map.Entry<String, double[]> e : want.entrySet()) {
            double[] g = got.get(e.getKey());
            assertEquals(e.getValue()[0], g[0], 0.0, e.getKey());
            assertEquals(e.getValue()[1] / e.getValue()[0], g[1], 1e-9, e.getKey());
        }
    }

    @Test
    void plainSqlLeavesOutPingsWithoutSpeedFromAStream() throws Exception {
        List<Ping> pings = new ArrayList<>();
        for (String speed : new String[] {"4", "null", "6"}) {
            pings.add(Ping.parseJson("{\"device\":1,\"ts\":1000,\"lon\":10,\"lat\":47,\"speed\":" + speed + "}"));
        }
        pings.add(new Ping(1L, 1_000L, 10.0, 47.0, Double.POSITIVE_INFINITY, Double.NaN));
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
        tEnv.createTemporaryView("pings",
                env.fromData(pings).assignTimestampsAndWatermarks(
                        WatermarkStrategy.<Ping>forMonotonousTimestamps()
                                .withTimestampAssigner((p, t) -> p.ts)),
                Schema.newBuilder()
                        .columnByMetadata("rowtime", "TIMESTAMP_LTZ(3)")
                        .watermark("rowtime", "SOURCE_WATERMARK()")
                        .build());
        try (CloseableIterator<Row> it = DggsFlinkJobs.plainSql(tEnv, 9).execute().collect()) {
            Row row = it.next();
            assertEquals(2L, row.<Long>getFieldAs("points"));
            assertEquals(5.0, row.<Double>getFieldAs("mean_speed"), 0.0);
            assertFalse(it.hasNext());
        }
    }

    @Test
    void mixedCaseGridNamesUseTheNativeIndexColumn() {
        assertEquals("h3_index", DggsFlinkJobs.indexColumn("H3"));
        assertEquals("healpix_index", DggsFlinkJobs.indexColumn(" HEALPix "));
        String col = DggsFlinkJobs.indexColumn("H3");
        PartialBatch partial = DggsNative.pointsToPartials(
                new double[] {2.35}, new double[] {48.86}, new double[] {5.0}, null, false, col,
                DggsFlinkJobs.pointsOptionsJson("H3", new int[] {9}, "", col, true));
        assertEquals(1, partial.numRows());
    }

    @Test
    void aSecondJobClassloaderIsToldToShareTheBridge() throws Exception {
        DggsNative.ensureLoaded();  // this classloader holds the bridge, as a first job would
        URL classes = DggsNative.class.getProtectionDomain().getCodeSource().getLocation();
        // A job classloader that loads its own copy of the classes (child-first) fails ...
        try (URLClassLoader job = new URLClassLoader(new URL[] {classes}, ClassLoader.getPlatformClassLoader())) {
            Class<?> copy = job.loadClass(DggsNative.class.getName());
            assertTrue(copy != DggsNative.class);
            java.lang.reflect.InvocationTargetException e = assertThrows(
                    java.lang.reflect.InvocationTargetException.class,
                    () -> copy.getMethod("ensureLoaded").invoke(null));
            assertTrue(e.getCause() instanceof UnsatisfiedLinkError);
            assertTrue(e.getCause().getMessage().contains("classloader.parent-first-patterns.additional"),
                    e.getCause().getMessage());
        }
        // ... while one that takes them from the parent, as with $FLINK_HOME/lib, shares it.
        try (URLClassLoader job = new URLClassLoader(new URL[] {classes}, DggsNative.class.getClassLoader())) {
            Class<?> shared = job.loadClass(DggsNative.class.getName());
            assertTrue(shared == DggsNative.class);
            shared.getMethod("ensureLoaded").invoke(null);
        }
    }

    @Test
    void nativeJniRoundtripAndSplitMix64Spread() {
        int h3 = DggsNative.gridCode("h3");
        assertTrue(h3 >= 0);
        long cell = DggsNative.lonlatToCell(h3, 2.35, 48.86, 9);
        assertTrue(cell != 0L);

        assertThrows(IllegalArgumentException.class, () -> DggsNative.gridCode("not-a-grid"));
        assertThrows(
                RuntimeException.class,
                () -> DggsNative.pointsToPartials(
                        new double[] {2.35},
                        new double[] {48.86},
                        new double[] {5.0},
                        null,
                        false,
                        "h3_index",
                        "{\"resolutions\":[9],\"unknown_option\":1}"));

        // Spread check on resolutions 7, 9, 11 (H3 low 1-bit runs would collapse without hashing).
        Random rng = new Random(3);
        for (int[] spec : new int[][] {{7, 16}, {9, 32}, {11, 32}}) {
            int res = spec[0];
            int shards = spec[1];
            Set<Long> cells = new HashSet<>();
            for (int i = 0; i < 2_000; i++) {
                cells.add(DggsNative.lonlatToCell(
                        h3, 2.25 + rng.nextDouble() * 0.2, 48.80 + rng.nextDouble() * 0.12, res));
            }
            Map<Integer, Integer> counts = new HashMap<>();
            for (long c : cells) {
                counts.merge(DggsNative.mergeShard(c, shards), 1, Integer::sum);
            }
            assertEquals(shards, counts.size());
        }
        // Unsigned high-bit cell ids must not produce negative shards.
        int s = DggsNative.mergeShard(-1L, 32);
        assertTrue(s >= 0 && s < 32);

        // Partial + merge roundtrip matches non-partial pointsToCells.
        List<Ping> pings = ScalingBenchmark.generatePings(400, 1.0, true, 9L);
        double[] lons = new double[pings.size()];
        double[] lats = new double[pings.size()];
        double[] vals = new double[pings.size()];
        double[] accs = new double[pings.size()];
        for (int i = 0; i < pings.size(); i++) {
            lons[i] = pings.get(i).lon;
            lats[i] = pings.get(i).lat;
            vals[i] = pings.get(i).speed;
            accs[i] = pings.get(i).acc;
        }
        PartialBatch partial = DggsNative.pointsToPartials(
                lons,
                lats,
                vals,
                accs,
                true,
                "h3_index",
                DggsFlinkJobs.pointsOptionsJson("h3", new int[] {7, 9}, "p50,p90", "h3_index", true));
        CellStatsBatch merged = DggsNative.mergePartials(
                partial.resolutions,
                partial.cells,
                partial.stateOffsets,
                partial.stateBytes,
                "h3_index",
                DggsFlinkJobs.STATS,
                "resolution,h3_index," + String.join(",", DggsFlinkJobs.STATS),
                DggsFlinkJobs.mergeOptionsJson("h3", "p50,p90"));
        CellStatsBatch direct = DggsNative.pointsToCells(
                lons,
                lats,
                vals,
                accs,
                true,
                "h3_index",
                DggsFlinkJobs.STATS,
                DggsFlinkJobs.pointsOptionsJson("h3", new int[] {7, 9}, "p50,p90", "h3_index", false));
        assertEquals(direct.numRows(), merged.numRows());
        for (int i = 0; i < direct.numRows(); i++) {
            assertEquals(direct.resolutions[i], merged.resolutions[i]);
            assertEquals(direct.cells[i], merged.cells[i]);
            assertEquals(direct.stats[0][i], merged.stats[0][i], 1e-12); // count
            assertEquals(direct.stats[1][i], merged.stats[1][i], 1e-9);  // mean
            assertEquals(direct.stats[5][i], merged.stats[5][i], 1e-12); // p50
            assertEquals(direct.stats[6][i], merged.stats[6][i], 1e-12); // p90
        }
    }

    @Test
    void plainSqlMatchesNativeBatch(@TempDir Path tmp) throws Exception {
        List<Ping> pings = ScalingBenchmark.generatePings(600, 3.0, false, 5L);
        Path splitDir = ScalingBenchmark.writeSplitPings(pings, 2, tmp.resolve("sql-split"));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
        tEnv.getConfig().setLocalTimeZone(ZoneId.of("UTC"));
        tEnv.executeSql(String.format(
                "CREATE TABLE pings ("
                        + "device BIGINT, ts BIGINT, lon DOUBLE, lat DOUBLE, speed DOUBLE, acc DOUBLE,"
                        + "rowtime AS TO_TIMESTAMP_LTZ(ts, 3),"
                        + "WATERMARK FOR rowtime AS rowtime - INTERVAL '10' SECOND"
                        + ") WITH ('connector' = 'filesystem', 'path' = '%s', 'format' = 'json')",
                splitDir.toAbsolutePath()));

        Table resTable = DggsFlinkJobs.plainSql(tEnv, "pings", 9);
        Map<String, double[]> got = new HashMap<>();
        try (CloseableIterator<Row> it = resTable.execute().collect()) {
            while (it.hasNext()) {
                Row r = it.next();
                long winMs = r.<java.time.LocalDateTime>getFieldAs(0)
                        .atZone(ZoneId.of("UTC")).toInstant().toEpochMilli();
                long cell = r.getFieldAs(1);
                long pts = r.getFieldAs(2);
                double mean = r.getFieldAs(3);
                got.put(winMs + ":" + cell, new double[] {(double) pts, mean});
            }
        }

        Map<String, double[]> want = nativeByWindow(pings, new int[] {9}, "");
        assertEquals(want.size(), got.size());
        for (Map.Entry<String, double[]> e : want.entrySet()) {
            double[] g = got.get(e.getKey());
            assertEquals(e.getValue()[0], g[0], 1e-12);
            assertEquals(e.getValue()[1], g[1], 1e-9);
        }
    }

    @Test
    void twoStageBatchedMatchesNativeBatchAtParallelism1And4(@TempDir Path tmp) throws Exception {
        List<Ping> pings = ScalingBenchmark.generatePings(800, 4.0, true, 12L);
        Map<String, double[]> want = nativeByWindow(pings, new int[] {7, 9}, "p50,p90");

        for (int p : new int[] {1, 4}) {
            Path splitDir = ScalingBenchmark.writeSplitPings(pings, 4, tmp.resolve("split-p" + p));
            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            env.setParallelism(p);
            DataStream<Ping> stream = DggsFlinkJobs.readSplitPings(env, splitDir, 10_000L);
            DataStream<CellResult> out = DggsFlinkJobs.twoStageBatched(
                    stream, new int[] {7, 9}, 4, 16, "p50,p90");

            Map<String, CellResult> got = new HashMap<>();
            try (CloseableIterator<CellResult> it = out.executeAndCollect()) {
                while (it.hasNext()) {
                    CellResult cr = it.next();
                    got.put(cr.windowStart + ":" + cr.resolution + ":" + cr.cell, cr);
                }
            }
            assertEquals(want.size(), got.size(), "row count mismatch at p=" + p);
            for (Map.Entry<String, double[]> e : want.entrySet()) {
                CellResult g = got.get(e.getKey());
                double[] w = e.getValue();
                assertEquals(w[0], g.count, 1e-12);
                assertEquals(w[1], g.mean, 1e-9);
                assertEquals(w[2], g.stddev, 1e-9);
                assertEquals(w[3], g.min, 1e-12);
                assertEquals(w[4], g.max, 1e-12);
                assertEquals(w[5], g.p50, 1e-12);
                assertEquals(w[6], g.p90, 1e-12);
            }
        }
    }

    private static Map<String, double[]> nativeByWindow(
            List<Ping> pings, int[] resolutions, String quantiles) {
        Map<Long, List<Ping>> byWin = new TreeMap<>();
        for (Ping p : pings) {
            long w = p.ts - Math.floorMod(p.ts, 60_000L);
            byWin.computeIfAbsent(w, ignored -> new ArrayList<>()).add(p);
        }
        String[] cols = quantiles.isEmpty() ? new String[] {"count", "mean"} : DggsFlinkJobs.STATS;
        String opts = DggsFlinkJobs.pointsOptionsJson("h3", resolutions, quantiles, "h3_index", false);
        Map<String, double[]> out = new HashMap<>();
        for (Map.Entry<Long, List<Ping>> entry : byWin.entrySet()) {
            long win = entry.getKey();
            List<Ping> grp = entry.getValue();
            int n = grp.size();
            double[] lons = new double[n];
            double[] lats = new double[n];
            double[] vals = new double[n];
            double[] accs = new double[n];
            boolean hasAcc = false;
            for (int i = 0; i < n; i++) {
                Ping p = grp.get(i);
                lons[i] = p.lon;
                lats[i] = p.lat;
                vals[i] = p.speed;
                accs[i] = p.acc;
                if (!Double.isNaN(p.acc)) {
                    hasAcc = true;
                }
            }
            CellStatsBatch batch = DggsNative.pointsToCells(
                    lons, lats, vals, hasAcc ? accs : null, hasAcc, "h3_index", cols, opts);
            for (int i = 0; i < batch.numRows(); i++) {
                String k = quantiles.isEmpty()
                        ? win + ":" + batch.cells[i]
                        : win + ":" + Byte.toUnsignedInt(batch.resolutions[i]) + ":" + batch.cells[i];
                double[] stats = new double[cols.length];
                for (int c = 0; c < cols.length; c++) {
                    stats[c] = batch.stats[c][i];
                }
                out.put(k, stats);
            }
        }
        return out;
    }

    @Test
    void nativeLonLatToCellsAndFindStaysRoundtrip() {
        double[] lons = {2.35, -122.41, 139.69, 0.0};
        double[] lats = {48.86, 37.77, 35.69, 0.0};
        for (String grid : new String[] {"h3", "a5", "s2", "healpix"}) {
            int code = DggsNative.gridCode(grid);
            int res = grid.equals("healpix") ? 8 : 9;
            long[] batch = DggsNative.lonlatToCells(code, lons, lats, res);
            assertEquals(lons.length, batch.length);
            for (int i = 0; i < lons.length; i++) {
                assertEquals(DggsNative.lonlatToCell(code, lons[i], lats[i], res), batch[i]);
            }
            assertEquals(0, DggsNative.lonlatToCells(code, new double[0], new double[0], res).length);
        }

        // Chunked keepPending=true + final keepPending=false matches whole-track findStays.
        List<Fix> fixes = new ArrayList<>();
        long t0 = 1_767_225_600_000L;
        for (int i = 0; i < 6; i++) {
            fixes.add(new Fix(t0 + i * 20_000L, 2.35, 48.86));
        }
        for (int i = 0; i < 5; i++) {
            fixes.add(new Fix(t0 + 120_000L + i * 20_000L, 2.38, 48.88));
        }
        int mid = 4;
        StayBatch whole = callStays(fixes, 40.0, 60_000.0, 40_000.0, false);
        StayBatch part1 = callStays(fixes.subList(0, mid), 40.0, 60_000.0, 40_000.0, true);
        assertEquals(0, part1.numStays());
        assertEquals(1, part1.numPending());
        List<Fix> rest = new ArrayList<>(fixes.subList(part1.pendingFirst[0], part1.pendingEnd[0]));
        rest.addAll(fixes.subList(mid, fixes.size()));
        StayBatch part2 = callStays(rest, 40.0, 60_000.0, 40_000.0, false);
        assertEquals(whole.numStays(), part2.numStays());
        assertEquals(fixes.get(whole.first[0]).ts, rest.get(part2.first[0]).ts);
        assertEquals(fixes.get(whole.last[0]).ts, rest.get(part2.last[0]).ts);
        assertEquals(fixes.get(whole.first[1]).ts, rest.get(part2.first[1]).ts);
        assertEquals(fixes.get(whole.last[1]).ts, rest.get(part2.last[1]).ts);

        // Parameter validation still runs for empty input.
        assertThrows(
                RuntimeException.class,
                () -> DggsNative.findStays(
                        new double[0], new double[0], new long[0], new byte[0],
                        -1.0, 1000.0, -1.0, false));
    }

    private static StayBatch callStays(
            List<Fix> fixes, double radiusM, double minDurMs, double maxGapMs, boolean keepPending) {
        int n = fixes.size();
        double[] lons = new double[n];
        double[] lats = new double[n];
        long[] times = new long[n];
        byte[] starts = new byte[n];
        for (int i = 0; i < n; i++) {
            lons[i] = fixes.get(i).lon;
            lats[i] = fixes.get(i).lat;
            times[i] = fixes.get(i).ts;
            starts[i] = i == 0 ? (byte) 1 : (byte) 0;
        }
        return DggsNative.findStays(lons, lats, times, starts, radiusM, minDurMs, maxGapMs, keepPending);
    }

    @Test
    void trackInterpolatorMatchesSegmentPairsAndHandlesEdgeCases() {
        long t0 = 1_767_225_600_000L;
        List<Fix> fixes = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            fixes.add(new Fix(t0 + i * 10_000L, 2.30 + i * 0.002, 48.85 + i * 0.001));
        }
        int h3 = DggsNative.gridCode("h3");
        List<VisitResult> whole = TrackInterpolator.interpolate(
                fixes, 7L, h3, "h3", 8, Double.POSITIVE_INFINITY, Double.NaN);
        assertTrue(whole.size() >= 2);
        double totalDuration = whole.stream().mapToDouble(v -> v.duration).sum();
        double totalDistance = whole.stream().mapToDouble(v -> v.distance).sum();
        assertEquals(110_000.0, totalDuration, 1e-6);
        assertEquals(2021.578246, totalDistance, 1e-6);

        Map<Long, double[]> wantByCell = new HashMap<>();
        for (VisitResult v : whole) {
            double[] acc = wantByCell.computeIfAbsent(v.cell, k -> new double[3]);
            acc[0] += v.duration;
            acc[1] += v.distance;
            acc[2] += v.entered ? 1.0 : 0.0;
        }

        // Overlapping consecutive pairs must sum to the same duration, distance, and entries.
        Map<Long, double[]> gotByCell = new HashMap<>();
        for (int i = 0; i + 1 < fixes.size(); i++) {
            for (VisitResult v : TrackInterpolator.interpolate(
                    fixes.subList(i, i + 2), 7L, h3, "h3", 8, Double.POSITIVE_INFINITY, Double.NaN)) {
                double[] acc = gotByCell.computeIfAbsent(v.cell, k -> new double[3]);
                acc[0] += v.duration;
                acc[1] += v.distance;
                acc[2] += v.entered ? 1.0 : 0.0;
            }
        }
        assertEquals(wantByCell.keySet(), gotByCell.keySet());
        for (Map.Entry<Long, double[]> e : wantByCell.entrySet()) {
            double[] g = gotByCell.get(e.getKey());
            assertEquals(e.getValue()[0], g[0], 1e-6);
            assertEquals(e.getValue()[1], g[1], 1e-6);
            assertEquals(e.getValue()[2], g[2], 1e-12);
        }

        // Antipodal + identical points + non-H3 unsigned JSON check.
        List<Fix> antipodal = List.of(
                new Fix(0L, 0.0, 0.0),
                new Fix(100_000L, 180.0, 0.0),
                new Fix(200_000L, 180.0, 0.0));
        int s2 = DggsNative.gridCode("s2");
        List<VisitResult> s2Visits = TrackInterpolator.interpolate(
                antipodal, 1L, s2, "s2", 2, 150_000.0, 500_000.0);
        assertTrue(!s2Visits.isEmpty());
        for (VisitResult v : s2Visits) {
            assertTrue(Double.isFinite(v.duration) && Double.isFinite(v.distance));
        }
        VisitResult highBit = new VisitResult(1L, Long.MIN_VALUE, "s2_index", 0.0, 1.0, 1.0, 1.0, false, false);
        assertTrue(highBit.toJsonLine().contains("\"s2_index\":9223372036854775808"));
    }

    @Test
    void trackVisitsMatchesBatchInterpolationAtParallelism1And2() throws Exception {
        long t0 = 1_767_225_600_000L;
        List<Ping> raw = ScalingBenchmark.generatePings(600, 3.0, false, 11L);
        Map<String, Ping> dedup = new TreeMap<>();
        for (Ping p : raw) {
            dedup.put(p.device + ":" + p.ts, p);
        }
        List<Ping> pings = new ArrayList<>(dedup.values());
        // Add invalid positions that must be skipped, not joined to.
        for (int i = 0; i < 6; i++) {
            pings.add(new Ping(
                    i % 3L,
                    t0 + 40_000L + i * 7_001L,
                    i % 2 == 0 ? Double.NaN : 2.31,
                    i % 2 == 0 ? 48.83 : 91.0,
                    1.0,
                    Double.NaN));
        }
        pings.sort(Comparator.comparingLong(p -> p.ts));

        // Reference per device using whole-track interpolation.
        Map<Long, List<Fix>> validByDev = new TreeMap<>();
        for (Ping p : pings) {
            if (Fix.isValidPosition(p.lon, p.lat)) {
                validByDev.computeIfAbsent(p.device, k -> new ArrayList<>())
                        .add(new Fix(p.ts, p.lon, p.lat));
            }
        }
        int h3 = DggsNative.gridCode("h3");
        double maxGapMs = 60_000.0;
        Map<String, double[]> want = new HashMap<>(); // device:cell -> {duration, entries}
        for (Map.Entry<Long, List<Fix>> e : validByDev.entrySet()) {
            e.getValue().sort(Comparator.comparingLong(f -> f.ts));
            for (VisitResult v : TrackInterpolator.interpolate(
                    e.getValue(), e.getKey(), h3, "h3", 9, maxGapMs, Double.NaN)) {
                double[] acc = want.computeIfAbsent(v.device + ":" + v.cell, k -> new double[2]);
                acc[0] += v.duration;
                acc[1] += v.entered ? 1.0 : 0.0;
            }
        }

        for (int p : new int[] {1, 2}) {
            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            env.setParallelism(p);
            DataStream<Ping> stream = env.fromData(pings).assignTimestampsAndWatermarks(
                    WatermarkStrategy.<Ping>forBoundedOutOfOrderness(Duration.ofSeconds(10))
                            .withTimestampAssigner((ping, ts) -> ping.ts));
            Map<String, double[]> got = new HashMap<>();
            try (CloseableIterator<VisitResult> it = DggsFlinkJobs.trackVisits(stream, 9, 1.0)
                    .executeAndCollect()) {
                while (it.hasNext()) {
                    VisitResult v = it.next();
                    double[] acc = got.computeIfAbsent(v.device + ":" + v.cell, k -> new double[2]);
                    acc[0] += v.duration;
                    acc[1] += v.entered ? 1.0 : 0.0;
                }
            }
            assertEquals(want.keySet(), got.keySet(), "p=" + p);
            for (Map.Entry<String, double[]> e : want.entrySet()) {
                double[] g = got.get(e.getKey());
                assertEquals(e.getValue()[0], g[0], 1e-6, e.getKey());
                assertEquals(e.getValue()[1], g[1], 1e-12, e.getKey());
            }
        }
    }

    @Test
    void deviceStaysMatchesBatchFindStaysAtParallelism1And2() throws Exception {
        long t0 = 1_767_225_600_000L;
        Random rng = new Random(21);
        Map<String, Ping> unique = new HashMap<>();
        for (long device = 0; device < 4; device++) {
            double lon = 2.30 + device * 0.01;
            double lat = 48.85;
            long ts = t0;
            while (ts < t0 + 30 * 60_000L) {
                double spotLon = lon;
                double spotLat = lat;
                int dwellCount = 2 + rng.nextInt(24);
                for (int i = 0; i < dwellCount; i++) {
                    ts += 1_000L + rng.nextInt(19_001);
                    unique.put(
                            device + ":" + ts,
                            new Ping(
                                    device,
                                    ts,
                                    spotLon + (rng.nextDouble() * 2e-4 - 1e-4),
                                    spotLat + (rng.nextDouble() * 1.4e-4 - 7e-5),
                                    0.0,
                                    Double.NaN));
                }
                if (rng.nextDouble() < 0.2) {
                    ts += 60_000L + rng.nextInt(140_001);
                }
                int travelCount = 1 + rng.nextInt(6);
                for (int i = 0; i < travelCount; i++) {
                    ts += 1_000L + rng.nextInt(19_001);
                    lon += rng.nextDouble() * 2e-3 - 1e-3;
                    lat += rng.nextDouble() * 2e-3 - 1e-3;
                    unique.put(device + ":" + ts, new Ping(device, ts, lon, lat, 5.0, Double.NaN));
                }
            }
        }
        for (int i = 0; i < 6; i++) {
            long device = i % 4;
            long ts = t0 + 7 + i * 60_001L;
            unique.put(
                    device + ":" + ts,
                    new Ping(
                            device,
                            ts,
                            i % 2 == 0 ? Double.NaN : 2.3,
                            i % 2 == 0 ? 48.85 : 91.0,
                            1.0,
                            Double.NaN));
        }
        List<Ping> pings = new ArrayList<>(unique.values());
        pings.sort(Comparator.comparingLong(p -> p.ts + rng.nextInt(10_001) - 5_000));

        // Reference stays computed whole-track per device.
        Map<Long, List<Fix>> validByDev = new TreeMap<>();
        for (Ping p : pings) {
            if (Fix.isValidPosition(p.lon, p.lat)) {
                validByDev.computeIfAbsent(p.device, k -> new ArrayList<>())
                        .add(new Fix(p.ts, p.lon, p.lat));
            }
        }
        int h3 = DggsNative.gridCode("h3");
        List<String> want = new ArrayList<>();
        for (Map.Entry<Long, List<Fix>> e : validByDev.entrySet()) {
            List<Fix> devFixes = e.getValue();
            devFixes.sort(Comparator.comparingLong(f -> f.ts));
            StayBatch batch = callStays(devFixes, 40.0, 60_000.0, 60_000.0, false);
            for (int k = 0; k < batch.numStays(); k++) {
                Fix a = devFixes.get(batch.first[k]);
                Fix b = devFixes.get(batch.last[k]);
                double[] ll = TrackInterpolator.sphericalCentroid(devFixes, batch.first[k], batch.last[k]);
                long cell = DggsNative.lonlatToCell(h3, ll[0], ll[1], 9);
                want.add(new StayResult(
                        e.getKey(),
                        a.ts,
                        b.ts,
                        (double) (b.ts - a.ts),
                        (long) (batch.last[k] - batch.first[k] + 1),
                        ll[0],
                        ll[1],
                        cell,
                        "h3_index").toJsonLine());
            }
        }
        Collections.sort(want);
        assertTrue(want.size() > 10);

        for (int p : new int[] {1, 2}) {
            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            env.setParallelism(p);
            DataStream<Ping> stream = env.fromData(pings).assignTimestampsAndWatermarks(
                    WatermarkStrategy.<Ping>forBoundedOutOfOrderness(Duration.ofSeconds(10))
                            .withTimestampAssigner((ping, ts) -> ping.ts));
            List<String> got = new ArrayList<>();
            try (CloseableIterator<StayResult> it = DggsFlinkJobs.deviceStays(
                    stream, 40.0, 1.0, 1.0, 9).executeAndCollect()) {
                while (it.hasNext()) {
                    got.add(it.next().toJsonLine());
                }
            }
            Collections.sort(got);
            assertEquals(want, got, "p=" + p);
        }
    }

    @Test
    void trackVisitsAndDeviceStaysOperatorEdgeCases() throws Exception {
        // 1. StayPoints drops pings behind watermark and clears state on expiry.
        DggsFlinkJobs.StayPointsProcessFunction staysFn = new DggsFlinkJobs.StayPointsProcessFunction(
                40.0, 30_000.0, 60_000.0, 9, "h3");
        OperatorHarness<Ping, StayResult> staysOp = new OperatorHarness<>(staysFn, 0L);
        staysOp.ping(0L, 2.3, 48.85);
        staysOp.ping(30_000L, 2.3, 48.85);
        staysOp.advance(95_000L);
        assertEquals(1, staysOp.out.size());
        assertEquals(0L, staysOp.out.get(0).arrive);
        assertEquals(30_000L, staysOp.out.get(0).depart);
        staysOp.ping(60_000L, 2.3, 48.85); // behind watermark: dropped
        staysOp.ping(110_000L, 2.3, 48.85);
        staysOp.advance(1_000_000_000_000L);
        assertEquals(1, staysOp.out.size());
        assertNull(staysOp.lastValueState("anchor"));
        assertNull(staysOp.lastValueState("last"));
        assertNull(staysOp.lastValueState("expiry"));

        // 2. Parked 3,000-ping stay extends O(N) without rescanning the full open run.
        AtomicLong scannedRows = new AtomicLong(0L);
        DggsFlinkJobs.StayPointsProcessFunction countingFn = new DggsFlinkJobs.StayPointsProcessFunction(
                40.0, 60_000.0, 60_000.0, 9, "h3") {
            @Override
            protected StayBatch invokeFindStays(
                    double[] lons, double[] lats, long[] times, byte[] trackStarts,
                    double radius, double minDuration, double maxGap, boolean keepPending) {
                scannedRows.addAndGet(lons.length);
                return super.invokeFindStays(
                        lons, lats, times, trackStarts, radius, minDuration, maxGap, keepPending);
            }
        };
        OperatorHarness<Ping, StayResult> parkedOp = new OperatorHarness<>(countingFn, 0L);
        int n = 3_000;
        for (int i = 0; i < n; i++) {
            parkedOp.ping(i * 1_000L, 2.3 + 1e-6 * (i % 7), 48.85);
            parkedOp.advance(i * 1_000L);
            assertTrue(parkedOp.timers.size() <= 1, "expected at most one active expiry timer");
        }
        parkedOp.advance(1_000_000_000_000L);
        assertEquals(1, parkedOp.out.size());
        assertEquals(n, parkedOp.out.get(0).fixes);
        assertTrue(scannedRows.get() < 4L * n, "scannedRows=" + scannedRows.get());

        // 3. TrackVisits drops pings behind watermark and clears state after maxGap.
        DggsFlinkJobs.TrackVisitsProcessFunction trackFn = new DggsFlinkJobs.TrackVisitsProcessFunction(
                9, 60_000.0, "h3", Double.NaN);
        OperatorHarness<Ping, VisitResult> trackOp = new OperatorHarness<>(trackFn, 0L);
        trackOp.ping(0L, 2.3, 48.85);
        trackOp.advance(10_000L);
        trackOp.ping(5_000L, 2.31, 48.86); // behind watermark: dropped
        assertEquals(0L, ((Fix) trackOp.lastValueState("previous")).ts);
        trackOp.advance(100_000L);
        assertNull(trackOp.lastValueState("previous"));
        assertNull(trackOp.lastValueState("expiry"));

        // 4. Updating expiry timer preserves a buffered ping scheduled at the exact old expiry.
        for (KeyedProcessFunction<Long, Ping, ?> fn : List.of(
                new DggsFlinkJobs.TrackVisitsProcessFunction(9, 100.0, "h3", Double.NaN),
                new DggsFlinkJobs.StayPointsProcessFunction(40.0, 60_000.0, 100.0, 9, "h3"))) {
            OperatorHarness<Ping, ?> op = new OperatorHarness<>(fn, 0L);
            op.ping(0L, 2.3, 48.85);
            op.advance(0L);
            assertTrue(op.timers.contains(101L));
            op.ping(50L, 2.3, 48.85);
            op.ping(101L, 2.3, 48.85); // shares expiry timer at 101
            op.advance(50L);
            assertArrayEquals(new Long[] {101L, 151L}, op.timers.toArray(new Long[0]));
        }
    }

    @Test
    void deviceStaysWithUnlimitedGapClosesTheOpenStayAtTheEndOfBoundedInput() throws Exception {
        // Operator level: the run waits on a timer at the terminal watermark.
        DggsFlinkJobs.StayPointsProcessFunction fn = new DggsFlinkJobs.StayPointsProcessFunction(
                40.0, 30_000.0, Double.POSITIVE_INFINITY, 9, "h3");
        OperatorHarness<Ping, StayResult> op = new OperatorHarness<>(fn, 0L);
        op.ping(0L, 2.3, 48.85);
        op.ping(30_000L, 2.3, 48.85);
        op.ping(60_000L, 2.3, 48.85);
        op.advance(1_000_000_000L);
        assertEquals(0, op.out.size());
        assertEquals(Set.of(Long.MAX_VALUE), op.timers);
        op.advance(Long.MAX_VALUE);
        assertEquals(1, op.out.size());
        assertEquals(0L, op.out.get(0).arrive);
        assertEquals(60_000L, op.out.get(0).depart);
        assertEquals(3L, op.out.get(0).fixes);
        assertNull(op.lastValueState("anchor"));
        assertNull(op.lastValueState("expiry"));

        // Job level: a bounded source ends with that watermark.
        long t0 = 1_767_225_600_000L;
        List<Ping> pings = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            pings.add(new Ping(3L, t0 + i * 30_000L, 2.3, 48.85, 1.0, Double.NaN));
        }
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        DataStream<Ping> stream = env.fromData(pings).assignTimestampsAndWatermarks(
                WatermarkStrategy.<Ping>forMonotonousTimestamps()
                        .withTimestampAssigner((ping, ts) -> ping.ts));
        List<StayResult> got = new ArrayList<>();
        try (CloseableIterator<StayResult> it = DggsFlinkJobs.deviceStays(
                stream, 40.0, 1.0, Double.POSITIVE_INFINITY, 9).executeAndCollect()) {
            it.forEachRemaining(got::add);
        }
        assertEquals(1, got.size());
        assertEquals(t0, got.get(0).arrive);
        assertEquals(t0 + 90_000L, got.get(0).depart);
    }

    @Test
    void operatorsRejectResolutionsTheGridDoesNotSupport() throws Exception {
        for (int res : new int[] {-1, 16}) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> new OperatorHarness<>(
                            new DggsFlinkJobs.TrackVisitsProcessFunction(res, 60_000.0, "h3", 10.0), 0L),
                    "trackVisits h3 res " + res);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> new OperatorHarness<>(
                            new DggsFlinkJobs.StayPointsProcessFunction(40.0, 1.0, 60_000.0, res, "h3"), 0L),
                    "deviceStays h3 res " + res);
        }
        assertThrows(
                IllegalArgumentException.class,
                () -> new OperatorHarness<>(
                        new DggsFlinkJobs.StayPointsProcessFunction(40.0, 1.0, 60_000.0, 31, "s2"), 0L));
        // The finest level of each grid is accepted.
        new OperatorHarness<>(new DggsFlinkJobs.TrackVisitsProcessFunction(15, 60_000.0, "h3", 10.0), 0L);
        new OperatorHarness<>(new DggsFlinkJobs.StayPointsProcessFunction(40.0, 1.0, 60_000.0, 15, "h3"), 0L);
        new OperatorHarness<>(new DggsFlinkJobs.StayPointsProcessFunction(40.0, 1.0, 60_000.0, 30, "s2"), 0L);
        int h3 = DggsNative.gridCode("h3");
        List<Fix> fixes = List.of(new Fix(0L, 2.3, 48.85), new Fix(1_000L, 2.31, 48.85));
        assertThrows(
                IllegalArgumentException.class,
                () -> TrackInterpolator.interpolate(fixes, 1L, h3, "h3", 16, 60_000.0, 10.0));
    }

    /** Minimal in-memory harness driving a {@link KeyedProcessFunction}'s state and timers. */
    private static final class OperatorHarness<IN, OUT> {
        final KeyedProcessFunction<Long, IN, OUT> fn;
        final Long key;
        final List<OUT> out = new ArrayList<>();
        final TreeSet<Long> timers = new TreeSet<>();
        final Map<String, Object> valueStates = new HashMap<>();
        long watermark = Long.MIN_VALUE;

        OperatorHarness(KeyedProcessFunction<Long, IN, OUT> fn, Long key) throws Exception {
            this.fn = fn;
            this.key = key;
            RuntimeContext rt = (RuntimeContext) java.lang.reflect.Proxy.newProxyInstance(
                    RuntimeContext.class.getClassLoader(),
                    new Class<?>[] {RuntimeContext.class},
                    (proxy, method, args) -> {
                        switch (method.getName()) {
                            case "getMapState":
                                return new InMemoryMapState<>();
                            case "getListState":
                                return new InMemoryListState<>();
                            case "getState": {
                                String name = ((ValueStateDescriptor<?>) args[0]).getName();
                                InMemoryValueState<Object> vs = new InMemoryValueState<>();
                                valueStates.put(name, vs);
                                return vs;
                            }
                            default:
                                throw new UnsupportedOperationException(method.getName());
                        }
                    });
            fn.setRuntimeContext(rt);
            fn.open((org.apache.flink.api.common.functions.OpenContext) null);
        }

        Object lastValueState(String name) {
            @SuppressWarnings("unchecked")
            InMemoryValueState<Object> vs = (InMemoryValueState<Object>) valueStates.get(name);
            return vs == null ? null : vs.value;
        }

        @SuppressWarnings("unchecked")
        void ping(long ts, double lon, double lat) throws Exception {
            fn.processElement((IN) new Ping(key, ts, lon, lat, 1.0, Double.NaN), elemCtx(), collector());
        }

        void advance(long newWatermark) throws Exception {
            this.watermark = newWatermark;
            while (!timers.isEmpty() && timers.first() <= newWatermark) {
                long t = timers.pollFirst();
                fn.onTimer(t, timerCtx(t), collector());
            }
        }

        private Collector<OUT> collector() {
            return new Collector<>() {
                @Override
                public void collect(OUT record) {
                    out.add(record);
                }

                @Override
                public void close() {}
            };
        }

        private TimerService timerService() {
            return new TimerService() {
                @Override
                public long currentProcessingTime() {
                    return 0L;
                }

                @Override
                public long currentWatermark() {
                    return watermark;
                }

                @Override
                public void registerProcessingTimeTimer(long time) {}

                @Override
                public void registerEventTimeTimer(long time) {
                    timers.add(time);
                }

                @Override
                public void deleteProcessingTimeTimer(long time) {}

                @Override
                public void deleteEventTimeTimer(long time) {
                    timers.remove(time);
                }
            };
        }

        private KeyedProcessFunction<Long, IN, OUT>.Context elemCtx() {
            return fn.new Context() {
                @Override
                public Long timestamp() {
                    return null;
                }

                @Override
                public TimerService timerService() {
                    return OperatorHarness.this.timerService();
                }

                @Override
                public <X> void output(OutputTag<X> outputTag, X value) {}

                @Override
                public Long getCurrentKey() {
                    return key;
                }
            };
        }

        private KeyedProcessFunction<Long, IN, OUT>.OnTimerContext timerCtx(long ts) {
            return fn.new OnTimerContext() {
                @Override
                public TimeDomain timeDomain() {
                    return TimeDomain.EVENT_TIME;
                }

                @Override
                public Long timestamp() {
                    return ts;
                }

                @Override
                public TimerService timerService() {
                    return OperatorHarness.this.timerService();
                }

                @Override
                public <X> void output(OutputTag<X> outputTag, X value) {}

                @Override
                public Long getCurrentKey() {
                    return key;
                }
            };
        }
    }

    private static final class InMemoryValueState<T> implements ValueState<T> {
        T value;

        @Override
        public T value() {
            return value;
        }

        @Override
        public void update(T v) {
            this.value = v;
        }

        @Override
        public void clear() {
            this.value = null;
        }
    }

    private static final class InMemoryListState<T> implements ListState<T> {
        final List<T> items = new ArrayList<>();

        @Override
        public Iterable<T> get() {
            return new ArrayList<>(items);
        }

        @Override
        public void add(T value) {
            items.add(value);
        }

        @Override
        public void update(List<T> values) {
            items.clear();
            if (values != null) {
                items.addAll(values);
            }
        }

        @Override
        public void addAll(List<T> values) {
            if (values != null) {
                items.addAll(values);
            }
        }

        @Override
        public void clear() {
            items.clear();
        }
    }

    private static final class InMemoryMapState<K, V> implements MapState<K, V> {
        final Map<K, V> map = new HashMap<>();

        @Override
        public V get(K key) {
            return map.get(key);
        }

        @Override
        public void put(K key, V value) {
            map.put(key, value);
        }

        @Override
        public void putAll(Map<K, V> values) {
            if (values != null) {
                map.putAll(values);
            }
        }

        @Override
        public void remove(K key) {
            map.remove(key);
        }

        @Override
        public boolean contains(K key) {
            return map.containsKey(key);
        }

        @Override
        public Iterable<Map.Entry<K, V>> entries() {
            return map.entrySet();
        }

        @Override
        public Iterable<K> keys() {
            return new ArrayList<>(map.keySet());
        }

        @Override
        public Iterable<V> values() {
            return new ArrayList<>(map.values());
        }

        @Override
        public java.util.Iterator<Map.Entry<K, V>> iterator() {
            return map.entrySet().iterator();
        }

        @Override
        public boolean isEmpty() {
            return map.isEmpty();
        }

        @Override
        public void clear() {
            map.clear();
        }
    }
}
