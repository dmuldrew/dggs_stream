package io.dggsstream.flink;

import java.io.Serializable;

/** Final merged cell statistics emitted by Stage 2. */
public final class CellResult implements Serializable {
    private static final long serialVersionUID = 1L;

    public long windowStart;
    public int resolution;
    public long cell;
    public double count;
    public double mean;
    public double stddev;
    public double min;
    public double max;
    public double p50;
    public double p90;

    public CellResult() {}

    public CellResult(
            long windowStart,
            int resolution,
            long cell,
            double count,
            double mean,
            double stddev,
            double min,
            double max,
            double p50,
            double p90) {
        this.windowStart = windowStart;
        this.resolution = resolution;
        this.cell = cell;
        this.count = count;
        this.mean = mean;
        this.stddev = stddev;
        this.min = min;
        this.max = max;
        this.p50 = p50;
        this.p90 = p90;
    }

    public String toJsonLine() {
        return "{\"window_start\":" + windowStart
                + ",\"resolution\":" + resolution
                + ",\"h3_index\":" + cell
                + ",\"count\":" + count
                + ",\"mean\":" + mean
                + ",\"stddev\":" + stddev
                + ",\"min\":" + min
                + ",\"max\":" + max
                + ",\"p50\":" + p50
                + ",\"p90\":" + p90 + "}";
    }
}
