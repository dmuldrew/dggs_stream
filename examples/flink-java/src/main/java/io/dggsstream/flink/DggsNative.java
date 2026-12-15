package io.dggsstream.flink;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;

/**
 * JNI bridge to {@code libdggs_stream_python} and its Arrow C Data Interface entry points.
 *
 * <p>Configure via {@code DGGS_FLINK_JNI_LIB} (path to {@code libdggs_flink_jni.so/.dylib})
 * and {@code DGGS_STREAM_PYTHON_LIB} (path to {@code libdggs_stream_python.so/.dylib}).
 */
public final class DggsNative {
    private static volatile boolean initialized = false;
    private static final Object INIT_LOCK = new Object();

    private DggsNative() {}

    public static void ensureLoaded() {
        if (initialized) {
            return;
        }
        synchronized (INIT_LOCK) {
            if (initialized) {
                return;
            }
            try {
                loadBridge();
            } catch (UnsatisfiedLinkError e) {
                String msg = String.valueOf(e.getMessage());
                if (!msg.contains("already loaded in another classloader")) {
                    throw e;
                }
                UnsatisfiedLinkError shared = new UnsatisfiedLinkError(
                        "The JVM can bind the dggs JNI bridge to only one classloader, and another "
                                + "job's classloader already holds it. When several jobs share a "
                                + "TaskManager, load " + DggsNative.class.getName() + " from Flink's "
                                + "parent classloader: put this example's jar in $FLINK_HOME/lib and "
                                + "set classloader.parent-first-patterns.additional: io.dggsstream.flink. "
                                + "(see examples/flink-java/README.md). " + msg);
                shared.initCause(e);
                throw shared;
            }
            String coreLib = resolveCoreLibPath();
            nativeInit(coreLib);
            initialized = true;
        }
    }

    private static void loadBridge() {
        String jniPath = System.getenv("DGGS_FLINK_JNI_LIB");
        if (jniPath != null && !jniPath.isEmpty()) {
            System.load(jniPath);
            return;
        }
        Path localSo = Path.of("native/libdggs_flink_jni.so");
        Path localDylib = Path.of("native/libdggs_flink_jni.dylib");
        if (Files.exists(localSo)) {
            System.load(localSo.toAbsolutePath().toString());
        } else if (Files.exists(localDylib)) {
            System.load(localDylib.toAbsolutePath().toString());
        } else {
            System.loadLibrary("dggs_flink_jni");
        }
    }

    private static String resolveCoreLibPath() {
        String env = System.getenv("DGGS_STREAM_PYTHON_LIB");
        if (env != null && !env.isEmpty()) {
            return env;
        }
        String os = System.getProperty("os.name", "").toLowerCase();
        String name = os.contains("mac") ? "libdggs_stream_python.dylib" : "libdggs_stream_python.so";
        for (String candidate : new String[] {
                "../../target/release/" + name,
                "target/release/" + name,
                "/usr/local/lib/" + name
        }) {
            Path p = Path.of(candidate);
            if (Files.exists(p)) {
                return p.toAbsolutePath().toString();
            }
        }
        return name;
    }

    /** SplitMix64 finalizer matching {@code pyflink_cells.merge_shard} on unsigned 64-bit ids. */
    public static int mergeShard(long cell, int shards) {
        if (shards <= 0) {
            throw new IllegalArgumentException("shards must be >= 1, got " + shards);
        }
        long x = cell;
        x = (x ^ (x >>> 30)) * 0xBF58476D1CE4E5B9L;
        x = (x ^ (x >>> 27)) * 0x94D049BB133111EBL;
        x = x ^ (x >>> 31);
        return (int) Long.remainderUnsigned(x, Integer.toUnsignedLong(shards));
    }

    public static int gridCode(String gridName) {
        ensureLoaded();
        int code = nativeGridCode(gridName);
        if (code < 0) {
            throw new IllegalArgumentException("Unknown DGGS grid: " + gridName);
        }
        return code;
    }

    /**
     * Reject a resolution {@code gridName} does not support: the native lookup would label
     * every point with the cell {@code 0}. Libraries without the limit lookup skip the check.
     */
    public static void checkResolution(int gridCode, String gridName, int resolution) {
        ensureLoaded();
        int max = nativeGridMaxResolution(gridCode);
        if (max == -2) {
            return;
        }
        if (max < 0) {
            throw new IllegalArgumentException("Unknown DGGS grid: " + gridName);
        }
        if (resolution < 0 || resolution > max) {
            throw new IllegalArgumentException(
                    "resolution must be in 0.." + max + " for grid " + gridName + ", got " + resolution);
        }
    }

    public static long lonlatToCell(int gridCode, double lon, double lat, int resolution) {
        ensureLoaded();
        return nativeLonLatToCell(gridCode, lon, lat, resolution);
    }

    public static long[] lonlatToCells(int gridCode, double[] lons, double[] lats, int resolution) {
        ensureLoaded();
        Objects.requireNonNull(lons, "lons");
        Objects.requireNonNull(lats, "lats");
        return nativeLonLatToCells(gridCode, lons, lats, resolution);
    }

    public static StayBatch findStays(
            double[] lons,
            double[] lats,
            long[] times,
            byte[] trackStarts,
            double radiusM,
            double minDurationMs,
            double maxGapMs,
            boolean keepPending) {
        ensureLoaded();
        Objects.requireNonNull(lons, "lons");
        Objects.requireNonNull(lats, "lats");
        Objects.requireNonNull(times, "times");
        Objects.requireNonNull(trackStarts, "trackStarts");
        return nativeFindStays(lons, lats, times, trackStarts, radiusM, minDurationMs, maxGapMs, keepPending);
    }

    private static void checkPointColumns(double[] lons, double[] lats, double[] values,
                                          String gridIndexCol) {
        Objects.requireNonNull(lons, "lons");
        Objects.requireNonNull(lats, "lats");
        Objects.requireNonNull(values, "values");
        Objects.requireNonNull(gridIndexCol, "gridIndexCol");
    }

    private static void checkStats(String[] statCols) {
        for (String stat : statCols) Objects.requireNonNull(stat, "stat column");
    }

    public static PartialBatch pointsToPartials(
            double[] lons,
            double[] lats,
            double[] values,
            double[] accuracies,
            boolean hasAcc,
            String gridIndexCol,
            String optionsJson) {
        ensureLoaded();
        checkPointColumns(lons, lats, values, gridIndexCol);
        return nativePointsToPartials(lons, lats, values, accuracies, hasAcc, gridIndexCol, optionsJson);
    }

    public static CellStatsBatch pointsToCells(
            double[] lons,
            double[] lats,
            double[] values,
            double[] accuracies,
            boolean hasAcc,
            String gridIndexCol,
            String[] statCols,
            String optionsJson) {
        ensureLoaded();
        checkPointColumns(lons, lats, values, gridIndexCol);
        checkStats(statCols);
        return nativePointsToCells(
                lons, lats, values, accuracies, hasAcc, gridIndexCol, statCols, optionsJson);
    }

    public static CellStatsBatch mergePartials(
            byte[] resolutions,
            long[] cells,
            int[] stateOffsets,
            byte[] stateBytes,
            String gridIndexCol,
            String[] statCols,
            String columnsCsv,
            String optionsJson) {
        ensureLoaded();
        Objects.requireNonNull(resolutions, "resolutions");
        Objects.requireNonNull(cells, "cells");
        Objects.requireNonNull(stateOffsets, "stateOffsets");
        Objects.requireNonNull(stateBytes, "stateBytes");
        Objects.requireNonNull(gridIndexCol, "gridIndexCol");
        checkStats(statCols);
        return nativeMergePartials(
                resolutions, cells, stateOffsets, stateBytes, gridIndexCol, statCols, columnsCsv, optionsJson);
    }

    private static native void nativeInit(String libPath);
    private static native int nativeGridCode(String gridName);
    private static native int nativeGridMaxResolution(int gridCode);
    private static native long nativeLonLatToCell(int gridCode, double lon, double lat, int resolution);
    private static native long[] nativeLonLatToCells(
            int gridCode, double[] lons, double[] lats, int resolution);
    private static native StayBatch nativeFindStays(
            double[] lons,
            double[] lats,
            long[] times,
            byte[] trackStarts,
            double radiusM,
            double minDurationMs,
            double maxGapMs,
            boolean keepPending);
    private static native PartialBatch nativePointsToPartials(
            double[] lons,
            double[] lats,
            double[] values,
            double[] accuracies,
            boolean hasAcc,
            String gridIndexCol,
            String optionsJson);
    private static native CellStatsBatch nativePointsToCells(
            double[] lons,
            double[] lats,
            double[] values,
            double[] accuracies,
            boolean hasAcc,
            String gridIndexCol,
            String[] statCols,
            String optionsJson);
    private static native CellStatsBatch nativeMergePartials(
            byte[] resolutions,
            long[] cells,
            int[] stateOffsets,
            byte[] stateBytes,
            String gridIndexCol,
            String[] statCols,
            String columnsCsv,
            String optionsJson);
}
