package io.dggsstream.flink;

import java.io.Serializable;

/** Flink POJO representing one GPS ping event. */
public final class Ping implements Serializable {
    private static final long serialVersionUID = 1L;

    public long device;
    public long ts;
    public double lon;
    public double lat;
    public double speed;
    public double acc;

    public Ping() {}

    public Ping(long device, long ts, double lon, double lat, double speed, double acc) {
        this.device = device;
        this.ts = ts;
        this.lon = lon;
        this.lat = lat;
        this.speed = speed;
        this.acc = acc;
    }

    public static long extractTs(String line) {
        String raw = extractToken(line, "\"ts\"");
        return raw == null || raw.equals("null") ? Long.MIN_VALUE : Long.parseLong(raw);
    }

    public static Ping parseJson(String line) {
        long dev = parseLongField(line, "\"device\"", 0L);
        long ts = extractTs(line);
        double lon = parseDoubleField(line, "\"lon\"");
        double lat = parseDoubleField(line, "\"lat\"");
        double speed = parseDoubleField(line, "\"speed\"");
        double acc = parseDoubleField(line, "\"acc\"");
        return new Ping(dev, ts, lon, lat, speed, acc);
    }

    private static long parseLongField(String line, String key, long fallback) {
        String raw = extractToken(line, key);
        if (raw == null || raw.equals("null")) {
            return fallback;
        }
        return Long.parseLong(raw);
    }

    private static double parseDoubleField(String line, String key) {
        String raw = extractToken(line, key);
        if (raw == null || raw.equals("null")) {
            return Double.NaN;
        }
        return Double.parseDouble(raw);
    }

    private static String extractToken(String line, String key) {
        int idx = line.indexOf(key);
        if (idx < 0) {
            return null;
        }
        int colon = line.indexOf(':', idx + key.length());
        if (colon < 0) {
            return null;
        }
        int start = colon + 1;
        int n = line.length();
        while (start < n && (line.charAt(start) == ' ' || line.charAt(start) == '\t')) {
            start++;
        }
        int end = start;
        while (end < n) {
            char c = line.charAt(end);
            if (c == ',' || c == '}' || c == ' ' || c == '\t' || c == '\r' || c == '\n') {
                break;
            }
            end++;
        }
        return start < end ? line.substring(start, end) : null;
    }
}
