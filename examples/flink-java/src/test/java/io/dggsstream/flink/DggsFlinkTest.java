package io.dggsstream.flink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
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
}
