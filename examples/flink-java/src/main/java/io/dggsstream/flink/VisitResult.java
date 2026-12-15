package io.dggsstream.flink;

import java.io.Serializable;

/** One track visit emitted by {@link DggsFlinkJobs#trackVisits}. */
public final class VisitResult implements Serializable {
    private static final long serialVersionUID = 1L;

    public long device;
    public long cell;
    public String indexColumn = "h3_index";
    public double enter;
    public double exit;
    public double duration;
    public double distance;
    public boolean entered;
    public boolean exited;

    public VisitResult() {}

    public VisitResult(
            long device,
            long cell,
            String indexColumn,
            double enter,
            double exit,
            double duration,
            double distance,
            boolean entered,
            boolean exited) {
        this.device = device;
        this.cell = cell;
        this.indexColumn = indexColumn;
        this.enter = enter;
        this.exit = exit;
        this.duration = duration;
        this.distance = distance;
        this.entered = entered;
        this.exited = exited;
    }

    public String toJsonLine() {
        return "{\"device\":" + device
                + ",\"" + indexColumn + "\":" + Long.toUnsignedString(cell)
                + ",\"enter\":" + enter
                + ",\"exit\":" + exit
                + ",\"duration\":" + duration
                + ",\"distance\":" + distance
                + ",\"entered\":" + entered
                + ",\"exited\":" + exited + "}";
    }
}
