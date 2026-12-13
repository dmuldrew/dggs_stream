package io.dggsstream.flink;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** Columnar partial states returned by {@code DggsNative.pointsToPartials}. */
public final class PartialBatch {
    public final byte[] resolutions;
    public final long[] cells;
    public final int[] stateOffsets;
    public final byte[] stateBytes;

    public PartialBatch(byte[] resolutions, long[] cells, int[] stateOffsets, byte[] stateBytes) {
        this.resolutions = resolutions;
        this.cells = cells;
        this.stateOffsets = stateOffsets;
        this.stateBytes = stateBytes;
    }

    public int numRows() {
        return cells.length;
    }

    /** Partition this batch into {@code <= mergeShards} packed shard batches in one pass. */
    public List<PackedPartial> partitionByShard(long windowStart, int mergeShards) {
        int n = cells.length;
        if (n == 0) {
            return List.of();
        }
        int[] rowShards = new int[n];
        int[] counts = new int[mergeShards];
        for (int i = 0; i < n; i++) {
            int s = DggsNative.mergeShard(cells[i], mergeShards);
            rowShards[i] = s;
            counts[s]++;
        }

        byte[][] resBuckets = new byte[mergeShards][];
        long[][] cellBuckets = new long[mergeShards][];
        int[][] offBuckets = new int[mergeShards][];
        ByteArrayOutputStream[] byteBuckets = new ByteArrayOutputStream[mergeShards];
        int[] pos = new int[mergeShards];

        for (int s = 0; s < mergeShards; s++) {
            int cnt = counts[s];
            if (cnt > 0) {
                resBuckets[s] = new byte[cnt];
                cellBuckets[s] = new long[cnt];
                offBuckets[s] = new int[cnt + 1];
                byteBuckets[s] = new ByteArrayOutputStream(cnt * 64);
            }
        }

        for (int i = 0; i < n; i++) {
            int s = rowShards[i];
            int p = pos[s]++;
            resBuckets[s][p] = resolutions[i];
            cellBuckets[s][p] = cells[i];
            int start = stateOffsets[i];
            int len = stateOffsets[i + 1] - start;
            byteBuckets[s].write(stateBytes, start, len);
            offBuckets[s][p + 1] = offBuckets[s][p] + len;
        }

        List<PackedPartial> out = new ArrayList<>();
        for (int s = 0; s < mergeShards; s++) {
            if (counts[s] > 0) {
                out.add(new PackedPartial(
                        windowStart,
                        s,
                        resBuckets[s],
                        cellBuckets[s],
                        offBuckets[s],
                        byteBuckets[s].toByteArray()));
            }
        }
        return out;
    }

    /** Concatenate packed partials from multiple Stage-1 shards into one merge batch. */
    public static PartialBatch concat(Iterable<PackedPartial> parts) {
        int totalRows = 0;
        int totalBytes = 0;
        for (PackedPartial p : parts) {
            totalRows += p.cells.length;
            totalBytes += p.stateBytes.length;
        }
        byte[] res = new byte[totalRows];
        long[] cells = new long[totalRows];
        int[] offs = new int[totalRows + 1];
        byte[] bytes = new byte[totalBytes];

        int rowPos = 0;
        int bytePos = 0;
        for (PackedPartial p : parts) {
            int n = p.cells.length;
            if (n == 0) {
                continue;
            }
            System.arraycopy(p.resolutions, 0, res, rowPos, n);
            System.arraycopy(p.cells, 0, cells, rowPos, n);
            System.arraycopy(p.stateBytes, 0, bytes, bytePos, p.stateBytes.length);
            for (int i = 0; i < n; i++) {
                offs[rowPos + i + 1] = bytePos + p.stateOffsets[i + 1];
            }
            rowPos += n;
            bytePos += p.stateBytes.length;
        }
        return new PartialBatch(res, cells, offs, Arrays.copyOf(bytes, bytePos));
    }
}
