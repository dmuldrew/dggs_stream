package io.dggsstream.flink;

/** Inclusive stay ranges and pending open-run slices returned by {@link DggsNative#findStays}. */
public final class StayBatch {
    public final int[] first;
    public final int[] last;
    public final int[] pendingFirst;
    public final int[] pendingEnd;

    public StayBatch(int[] first, int[] last, int[] pendingFirst, int[] pendingEnd) {
        this.first = first;
        this.last = last;
        this.pendingFirst = pendingFirst;
        this.pendingEnd = pendingEnd;
    }

    public int numStays() {
        return first.length;
    }

    public int numPending() {
        return pendingFirst.length;
    }
}
