package io.dggsstream.flink;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

/**
 * Scaling benchmark for native-JVM Flink operators across parallelism {@code 1, 2, 4, ... CPUs}.
 *
 * <p>Uses the same synthetic Paris ping generator as {@code benchmarks/benchmark_pyflink.py}
 * and verifies every run against direct native {@link DggsNative#pointsToCells}.
 */
public final class ScalingBenchmark {
    static final long T0 = 1_767_225_600_000L;
    static final int LATENESS_S = 10;
    static final int JITTER_MS = 3_000;
    static final long WINDOW_MS = 60_000L;

    private ScalingBenchmark() {}

    static final class Reference {
        final int rows;
        final Map<Integer, Double> points;
        final double seconds;

        Reference(int rows, Map<Integer, Double> points, double seconds) {
            this.rows = rows;
            this.points = points;
            this.seconds = seconds;
        }
    }

    static final class RunResult {
        final String job;
        final int inputPoints;
        final int parallelism;
        final double seconds;
        final Double cpuBusy;
        final int rows;
        final String matches;

        RunResult(
                String job,
                int inputPoints,
                int parallelism,
                double seconds,
                Double cpuBusy,
                int rows,
                String matches) {
            this.job = job;
            this.inputPoints = inputPoints;
            this.parallelism = parallelism;
            this.seconds = seconds;
            this.cpuBusy = cpuBusy;
            this.rows = rows;
            this.matches = matches;
        }
    }

    static List<Ping> generatePings(int n, double minutes, boolean spread, long seed) {
        Random rng = new Random(seed);
        double span = minutes * 60_000.0;
        List<Ping> out = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            long ts = T0 + (long) (i * span / n) + (rng.nextInt(2 * JITTER_MS + 1) - JITTER_MS);
            long dev = rng.nextInt(500);
            double lon = 2.25 + rng.nextDouble() * 0.2;
            double lat = 48.80 + rng.nextDouble() * 0.12;
            double speed = 8.0 + rng.nextGaussian() * 3.0;
            double acc = spread ? (rng.nextBoolean() ? 15.0 : 120.0) : Double.NaN;
            out.add(new Ping(dev, ts, lon, lat, speed, acc));
        }
        return out;
    }

    static Path writeSplitPings(List<Ping> pings, int parts, Path dir) throws IOException {
        Files.createDirectories(dir);
        BufferedWriter[] writers = new BufferedWriter[parts];
        try {
            for (int i = 0; i < parts; i++) {
                writers[i] = Files.newBufferedWriter(dir.resolve("part-" + i + ".ndjson"), StandardCharsets.UTF_8);
            }
            for (Ping p : pings) {
                int slot = Math.floorMod(p.device, parts);
                String accStr = Double.isNaN(p.acc) ? "null" : Double.toString(p.acc);
                writers[slot].write(
                        "{\"device\":" + p.device
                                + ",\"ts\":" + p.ts
                                + ",\"lon\":" + p.lon
                                + ",\"lat\":" + p.lat
                                + ",\"speed\":" + p.speed
                                + ",\"acc\":" + accStr + "}\n");
            }
        } finally {
            for (BufferedWriter w : writers) {
                if (w != null) {
                    w.close();
                }
            }
        }
        return dir;
    }

    static Reference computeReference(List<Ping> pings, int[] resolutions, String quantiles) {
        Map<Long, List<Ping>> byWin = new TreeMap<>();
        for (Ping p : pings) {
            long w = p.ts - Math.floorMod(p.ts, WINDOW_MS);
            byWin.computeIfAbsent(w, ignored -> new ArrayList<>()).add(p);
        }
        String[] statCols = {"count"};
        String opts = DggsFlinkJobs.pointsOptionsJson("h3", resolutions, quantiles, "h3_index", false);
        long t0 = System.nanoTime();
        int totalRows = 0;
        Map<Integer, Double> points = new HashMap<>();
        for (List<Ping> group : byWin.values()) {
            int n = group.size();
            double[] lons = new double[n];
            double[] lats = new double[n];
            double[] vals = new double[n];
            double[] accs = new double[n];
            boolean hasAcc = false;
            for (int i = 0; i < n; i++) {
                Ping p = group.get(i);
                lons[i] = p.lon;
                lats[i] = p.lat;
                vals[i] = p.speed;
                accs[i] = p.acc;
                if (!Double.isNaN(p.acc)) {
                    hasAcc = true;
                }
            }
            CellStatsBatch res = DggsNative.pointsToCells(
                    lons, lats, vals, hasAcc ? accs : null, hasAcc, "h3_index", statCols, opts);
            totalRows += res.numRows();
            for (int i = 0; i < res.numRows(); i++) {
                int r = Byte.toUnsignedInt(res.resolutions[i]);
                points.merge(r, res.stats[0][i], Double::sum);
            }
        }
        double sec = (System.nanoTime() - t0) / 1e9;
        return new Reference(totalRows, points, sec);
    }

    static long[] cpuTicks() {
        try {
            List<String> lines = Files.readAllLines(Path.of("/proc/stat"));
            if (lines.isEmpty()) {
                return null;
            }
            String[] parts = lines.get(0).trim().split("\\s+");
            long total = 0;
            for (int i = 1; i < parts.length; i++) {
                total += Long.parseLong(parts[i]);
            }
            long idle = Long.parseLong(parts[4]) + (parts.length > 5 ? Long.parseLong(parts[5]) : 0);
            return new long[] {total - idle, total};
        } catch (Exception e) {
            return null;
        }
    }

    static RunResult runSqlJob(Path splitDir, int parallelism, int inputPoints, Path outDir, Reference ref)
            throws Exception {
        deleteTree(outDir);
        List<Path> files;
        try (var s = Files.list(splitDir)) {
            files = s.filter(p -> p.getFileName().toString().startsWith("part-"))
                    .filter(p -> {
                        try {
                            return Files.size(p) > 0;
                        } catch (IOException e) {
                            return false;
                        }
                    })
                    .sorted()
                    .toList();
        }
        long[] before = cpuTicks();
        long t0 = System.nanoTime();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
        tEnv.getConfig().setLocalTimeZone(ZoneId.of("UTC"));

        StringBuilder union = new StringBuilder();
        for (int i = 0; i < files.size(); i++) {
            tEnv.executeSql(String.format(
                    "CREATE TABLE pings_%d ("
                            + "device BIGINT, ts BIGINT, lon DOUBLE, lat DOUBLE, speed DOUBLE, acc DOUBLE,"
                            + "rowtime AS TO_TIMESTAMP_LTZ(ts, 3),"
                            + "WATERMARK FOR rowtime AS rowtime - INTERVAL '%d' SECOND"
                            + ") WITH ('connector' = 'filesystem', 'path' = '%s', 'format' = 'json')",
                    i, LATENESS_S, files.get(i).toAbsolutePath()));
            if (i > 0) {
                union.append(" UNION ALL ");
            }
            union.append("SELECT device, ts, lon, lat, speed, acc, rowtime FROM pings_").append(i);
        }
        tEnv.createTemporaryView("pings", tEnv.sqlQuery(union.toString()));
        Table result = DggsFlinkJobs.plainSql(tEnv, "pings", 9);

        tEnv.executeSql(String.format(
                "CREATE TABLE sink (window_start TIMESTAMP(3), cell BIGINT, points BIGINT, mean_speed DOUBLE) "
                        + "WITH ('connector' = 'filesystem', 'path' = '%s', 'format' = 'json')",
                outDir.toAbsolutePath()));
        result.executeInsert("sink").await();

        double sec = (System.nanoTime() - t0) / 1e9;
        Double cpuBusy = computeCpuBusy(before, cpuTicks());

        int rows = 0;
        double totalPts = 0.0;
        try (var walk = Files.walk(outDir)) {
            for (Path p : walk.filter(Files::isRegularFile).toList()) {
                if (p.getFileName().toString().startsWith(".")) {
                    continue;
                }
                try (BufferedReader br = Files.newBufferedReader(p)) {
                    String line;
                    while ((line = br.readLine()) != null) {
                        if (line.isBlank()) {
                            continue;
                        }
                        rows++;
                        int idx = line.indexOf("\"points\":");
                        if (idx >= 0) {
                            int start = idx + 9;
                            int end = start;
                            while (end < line.length() && Character.isDigit(line.charAt(end))) {
                                end++;
                            }
                            totalPts += Double.parseDouble(line.substring(start, end));
                        }
                    }
                }
            }
        }
        Map<Integer, Double> ptsMap = Map.of(9, totalPts);
        return new RunResult("sql", inputPoints, parallelism, sec, cpuBusy, rows, matches(rows, ptsMap, ref));
    }

    static RunResult runTwoStageJob(
            Path splitDir,
            int parallelism,
            int inputPoints,
            int deviceShards,
            int mergeShards,
            Path outDir,
            Reference ref) throws Exception {
        deleteTree(outDir);
        long[] before = cpuTicks();
        long t0 = System.nanoTime();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);

        DataStream<Ping> pings = DggsFlinkJobs.readSplitPings(env, splitDir, LATENESS_S * 1000L);
        DataStream<CellResult> cells = DggsFlinkJobs.twoStageBatched(
                pings, new int[] {7, 9}, deviceShards, mergeShards, "p50,p90");

        FileSink<String> sink = FileSink
                .forRowFormat(
                        new org.apache.flink.core.fs.Path(outDir.toUri()),
                        new SimpleStringEncoder<String>("UTF-8"))
                .build();
        cells.map(CellResult::toJsonLine).sinkTo(sink);
        env.execute("dggs-java-two-stage");

        double sec = (System.nanoTime() - t0) / 1e9;
        Double cpuBusy = computeCpuBusy(before, cpuTicks());

        int rows = 0;
        Map<Integer, Double> ptsMap = new HashMap<>();
        try (var walk = Files.walk(outDir)) {
            for (Path p : walk.filter(Files::isRegularFile).toList()) {
                if (p.getFileName().toString().startsWith(".")) {
                    continue;
                }
                try (BufferedReader br = Files.newBufferedReader(p)) {
                    String line;
                    while ((line = br.readLine()) != null) {
                        if (line.isBlank()) {
                            continue;
                        }
                        rows++;
                        int res = (int) extractNumber(line, "\"resolution\":");
                        double cnt = extractNumber(line, "\"count\":");
                        ptsMap.merge(res, cnt, Double::sum);
                    }
                }
            }
        }
        return new RunResult("two-stage", inputPoints, parallelism, sec, cpuBusy, rows, matches(rows, ptsMap, ref));
    }

    private static double extractNumber(String line, String key) {
        int idx = line.indexOf(key);
        int start = idx + key.length();
        int end = start;
        while (end < line.length() && line.charAt(end) != ',' && line.charAt(end) != '}') {
            end++;
        }
        return Double.parseDouble(line.substring(start, end));
    }

    private static Double computeCpuBusy(long[] before, long[] after) {
        if (before == null || after == null || after[1] <= before[1]) {
            return null;
        }
        return (double) (after[0] - before[0]) / (double) (after[1] - before[1]);
    }

    private static String matches(int rows, Map<Integer, Double> pts, Reference ref) {
        if (rows != ref.rows) {
            return "NO";
        }
        for (Map.Entry<Integer, Double> e : ref.points.entrySet()) {
            double got = pts.getOrDefault(e.getKey(), 0.0);
            double want = e.getValue();
            if (Math.abs(got - want) > Math.max(1e-6, 1e-9 * Math.abs(want))) {
                return "NO";
            }
        }
        return "yes";
    }

    private static void deleteTree(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (var walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                }
            });
        }
    }

    public static void main(String[] args) throws Exception {
        int points = 1_000_000;
        int twoStagePoints = 200_000;
        double minutes = 60.0;
        int shards = 16;
        Integer mergeShardsArg = null;
        int runs = 1;
        boolean markdown = false;
        String jobsArg = "sql,two-stage";
        List<Integer> parallelisms = null;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--points" -> points = Integer.parseInt(args[++i]);
                case "--two-stage-points" -> twoStagePoints = Integer.parseInt(args[++i]);
                case "--minutes" -> minutes = Double.parseDouble(args[++i]);
                case "--shards" -> shards = Integer.parseInt(args[++i]);
                case "--merge-shards" -> mergeShardsArg = Integer.parseInt(args[++i]);
                case "--runs" -> runs = Integer.parseInt(args[++i]);
                case "--jobs" -> jobsArg = args[++i];
                case "--parallelism" -> {
                    parallelisms = Arrays.stream(args[++i].split(","))
                            .map(String::trim)
                            .map(Integer::parseInt)
                            .toList();
                }
                case "--markdown" -> markdown = true;
                default -> throw new IllegalArgumentException("Unknown flag: " + args[i]);
            }
        }

        int cpus = Runtime.getRuntime().availableProcessors();
        if (parallelisms == null) {
            parallelisms = new ArrayList<>();
            for (int p = 1; p <= cpus; p <<= 1) {
                parallelisms.add(p);
            }
            if (parallelisms.get(parallelisms.size() - 1) != cpus) {
                parallelisms.add(cpus);
            }
        }
        List<String> jobs = Arrays.asList(jobsArg.split(","));

        DggsNative.ensureLoaded();
        Path workdir = Files.createTempDirectory("dggs-flink-java-bench-");
        try {
            List<Ping> plainPings = generatePings(points, minutes, false, 7L);
            List<Ping> spreadPings = generatePings(twoStagePoints, minutes, true, 7L);

            Map<String, Reference> refs = new HashMap<>();
            if (jobs.contains("sql")) {
                refs.put("sql", computeReference(plainPings, new int[] {9}, ""));
            }
            if (jobs.contains("two-stage")) {
                refs.put("two-stage", computeReference(spreadPings, new int[] {7, 9}, "p50,p90"));
            }

            // Warm-up mini-cluster & JNI path (untimed).
            Path warmDir = writeSplitPings(generatePings(1_000, 5.0, false, 1L), 1, workdir.resolve("warm"));
            runSqlJob(warmDir, 1, 1_000, workdir.resolve("warm-out"),
                    computeReference(generatePings(1_000, 5.0, false, 1L), new int[] {9}, ""));

            List<RunResult> results = new ArrayList<>();
            for (String job : jobs) {
                List<Ping> srcPings = job.equals("sql") ? plainPings : spreadPings;
                int inputPoints = srcPings.size();
                for (int p : parallelisms) {
                    int ms = mergeShardsArg != null ? mergeShardsArg : Math.max(32, 4 * p);
                    Path split = writeSplitPings(srcPings, p, workdir.resolve(job + "-split-x" + p));
                    RunResult best = null;
                    for (int r = 0; r < runs; r++) {
                        System.err.printf("flink-java: %s p=%d (run %d/%d) ...%n", job, p, r + 1, runs);
                        Path out = workdir.resolve("out-" + job + "-" + p + "-" + r);
                        RunResult cur = job.equals("sql")
                                ? runSqlJob(split, p, inputPoints, out, refs.get("sql"))
                                : runTwoStageJob(split, p, inputPoints, shards, ms, out, refs.get("two-stage"));
                        if (best == null || cur.seconds < best.seconds) {
                            best = cur;
                        }
                    }
                    results.add(best);
                }
            }

            System.out.println();
            System.out.printf(Locale.US, "%d CPUs; Flink Java + JNI; best of %d.%n%n", cpus, runs);
            if (markdown) {
                System.out.println("| Job | Pings | Parallelism | Seconds | Speed-up | Pings/s | CPU busy | Rows | Matches |");
                System.out.println("| --- | --- | --- | --- | --- | --- | --- | --- | --- |");
            }
            for (String job : jobs) {
                List<RunResult> group = results.stream().filter(r -> r.job.equals(job)).toList();
                double base = group.stream().filter(r -> r.parallelism == 1).findFirst().map(r -> r.seconds).orElse(0.0);
                for (RunResult r : group) {
                    String label = r.job.equals("sql")
                            ? "Flink Java SQL + JNI UDF (plain)"
                            : "Flink Java two-stage + JNI (packed)";
                    String speedUp = base > 0.0 ? String.format(Locale.US, "%.2fx", base / r.seconds) : "";
                    String cpuStr = r.cpuBusy == null ? "" : String.format(Locale.US, "%.0f%%", r.cpuBusy * 100.0);
                    String pps = String.format(Locale.US, "%,.0f", r.inputPoints / r.seconds);
                    if (markdown) {
                        System.out.printf(
                                Locale.US,
                                "| %s | %,d | %d | %.2f | %s | %s | %s | %,d | %s |%n",
                                label, r.inputPoints, r.parallelism, r.seconds, speedUp, pps, cpuStr, r.rows, r.matches);
                    } else {
                        System.out.printf(
                                Locale.US,
                                "%-35s pings=%,d p=%-2d sec=%6.2f speed=%-6s pps=%-10s cpu=%-4s rows=%,d match=%s%n",
                                label, r.inputPoints, r.parallelism, r.seconds, speedUp, pps, cpuStr, r.rows, r.matches);
                    }
                }
            }
            for (String job : jobs) {
                Reference ref = refs.get(job);
                System.out.printf(
                        Locale.US,
                        "%n%s native in-process reference: %.2f s (%,d rows).%n",
                        job, ref.seconds, ref.rows);
            }
        } finally {
            deleteTree(workdir);
        }
    }
}
