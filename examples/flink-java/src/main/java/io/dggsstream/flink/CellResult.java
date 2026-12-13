package io.dggsstream.flink;

import java.io.Serializable;

/** Final merged cell statistics emitted by Stage 2. */
public final class CellResult implements Serializable {
    private static final long serialVersionUID = 1L;

    public long windowStart;
    public int resolution;
    public long cell;
    public String indexColumn = "h3_index";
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

    private static String number(double value) {
        return Double.isFinite(value) ? Double.toString(value) : "null";
    }

    public String toJsonLine() {
        return "{\"window_start\":" + windowStart
                + ",\"resolution\":" + resolution
                + ",\"" + indexColumn + "\":" + Long.toUnsignedString(cell)
                + ",\"count\":" + number(count)
                + ",\"mean\":" + number(mean)
                + ",\"stddev\":" + number(stddev)
                + ",\"min\":" + number(min)
                + ",\"max\":" + number(max)
                + ",\"p50\":" + number(p50)
                + ",\"p90\":" + number(p90) + "}";
    }
}
