package io.dggsstream.flink;

import java.io.Serializable;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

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

    private static final ObjectMapper JSON = new ObjectMapper();

    public static long extractTs(String line) {
        return parseJson(line).ts;
    }

    public static Ping parseJson(String line) {
        final JsonNode ping;
        try {
            ping = JSON.readTree(line);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Invalid ping JSON", e);
        }
        if (ping == null || !ping.isObject()) {
            throw new IllegalArgumentException("Expected a ping object");
        }
        JsonNode device = ping.path("device");
        long id = device.isMissingNode() || device.isNull() ? 0L : integer(device, "device");
        return new Ping(id, integer(ping.path("ts"), "ts"),
                number(ping, "lon"), number(ping, "lat"), number(ping, "speed"), number(ping, "acc"));
    }

    private static long integer(JsonNode node, String name) {
        if (!node.isIntegralNumber() || !node.canConvertToLong()) {
            throw new IllegalArgumentException("Expected a 64-bit integer for " + name);
        }
        return node.longValue();
    }

    private static double number(JsonNode ping, String name) {
        JsonNode field = ping.path(name);
        if (field.isMissingNode() || field.isNull()) return Double.NaN;
        if (!field.isNumber()) throw new IllegalArgumentException("Expected a number for " + name);
        return field.doubleValue();
    }
}
