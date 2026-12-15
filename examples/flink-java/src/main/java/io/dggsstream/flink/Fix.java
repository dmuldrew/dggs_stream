package io.dggsstream.flink;

import java.io.Serializable;

/** One validated GPS fix stored in Flink operator state. */
public final class Fix implements Serializable {
    private static final long serialVersionUID = 1L;

    public long ts;
    public double lon;
    public double lat;

    public Fix() {}

    public Fix(long ts, double lon, double lat) {
        this.ts = ts;
        this.lon = lon;
        this.lat = lat;
    }

    /** Matches {@code track_cells} / {@code stay_points} finite coordinate checks. */
    public static boolean isValidPosition(double lon, double lat) {
        return Double.isFinite(lon) && Double.isFinite(lat) && Math.abs(lat) <= 90.0;
    }
}
