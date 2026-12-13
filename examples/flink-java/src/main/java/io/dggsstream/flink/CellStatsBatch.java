package io.dggsstream.flink;

/** Columnar cell statistics returned by {@code DggsNative.pointsToCells} / {@code mergePartials}. */
public final class CellStatsBatch {
    public final byte[] resolutions;
    public final long[] cells;
    /** Requested columns in order. A merge without an explicit projection leaves an
     * unconfigured p50 or p90 column null when rows are returned. */
    public final double[][] stats;

    public CellStatsBatch(byte[] resolutions, long[] cells, double[][] stats) {
        this.resolutions = resolutions;
        this.cells = cells;
        this.stats = stats;
    }

    public int numRows() {
        return cells.length;
    }
}
