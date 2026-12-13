package io.dggsstream.flink;

import java.io.Serializable;

/**
 * Packed Stage-1 partial states for one {@code (windowStart, mergeShard)}.
 *
 * <p>Shipping one POJO per {@code (stage1_shard, window, merge_shard)} instead of one
 * record per cell keeps Stage-1 -> Stage-2 shuffle and serialization overhead small.
 */
public final class PackedPartial implements Serializable {
    private static final long serialVersionUID = 1L;

    public long windowStart;
    public int mergeShard;
    public byte[] resolutions;
    public long[] cells;
    public int[] stateOffsets;
    public byte[] stateBytes;

    public PackedPartial() {}

    public PackedPartial(
            long windowStart,
            int mergeShard,
            byte[] resolutions,
            long[] cells,
            int[] stateOffsets,
            byte[] stateBytes) {
        this.windowStart = windowStart;
        this.mergeShard = mergeShard;
        this.resolutions = resolutions;
        this.cells = cells;
        this.stateOffsets = stateOffsets;
        this.stateBytes = stateBytes;
    }
}
