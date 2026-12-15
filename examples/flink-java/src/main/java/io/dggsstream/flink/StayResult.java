package io.dggsstream.flink;

import java.io.Serializable;

/** One detected stay point emitted by {@link DggsFlinkJobs#deviceStays}. */
public final class StayResult implements Serializable {
    private static final long serialVersionUID = 1L;

    public long device;
    public long arrive;
    public long depart;
    public double duration;
    public long fixes;
    public double lon;
    public double lat;
    public long cell;
    public String indexColumn = "h3_index";

    public StayResult() {}

    public StayResult(
            long device,
            long arrive,
            long depart,
            double duration,
            long fixes,
            double lon,
            double lat,
            long cell,
            String indexColumn) {
        this.device = device;
        this.arrive = arrive;
        this.depart = depart;
        this.duration = duration;
        this.fixes = fixes;
        this.lon = lon;
        this.lat = lat;
        this.cell = cell;
        this.indexColumn = indexColumn;
    }

    public String toJsonLine() {
        return "{\"device\":" + device
                + ",\"arrive\":" + arrive
                + ",\"depart\":" + depart
                + ",\"duration\":" + duration
                + ",\"fixes\":" + fixes
                + ",\"lon\":" + lon
                + ",\"lat\":" + lat
                + ",\"" + indexColumn + "\":" + Long.toUnsignedString(cell) + "}";
    }
}
