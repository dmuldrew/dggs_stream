package io.dggsstream.flink;

import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.ScalarFunction;

/**
 * In-JVM Flink SQL scalar UDF mapping {@code (lon, lat, resolution)} to a signed 64-bit
 * DGGS cell id via {@link DggsNative}, avoiding Python Beam UDF workers.
 */
public final class H3CellScalarFunction extends ScalarFunction {
    private static final long serialVersionUID = 1L;

    private final String grid;
    private transient int gridCode;

    public H3CellScalarFunction() {
        this("h3");
    }

    public H3CellScalarFunction(String grid) {
        this.grid = grid;
    }

    @Override
    public void open(FunctionContext context) {
        this.gridCode = DggsNative.gridCode(grid);
    }

    public Long eval(Double lon, Double lat, Integer resolution) {
        if (lon == null || lat == null || resolution == null) {
            return null;
        }
        long cell = DggsNative.lonlatToCell(gridCode, lon, lat, resolution);
        return cell == 0L ? null : cell;
    }
}
