package io.dggsstream.flink;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/**
 * Great-circle track interpolation and spherical centroids matching
 * {@code dggs_stream.track_cells} and {@code dggs_stream.stay_points}.
 */
public final class TrackInterpolator {
    static final double EARTH_RADIUS_M = 6_371_008.8;
    private static final int CHUNK_SAMPLES = 1 << 20;
    private static final int PIECE_SAMPLES = 1 << 16;
    private static final double REFINE = 1.0 / 256.0;
    private static final double MAX_SEGMENT_SAMPLES = (double) (1L << 52);

    private TrackInterpolator() {}

    static String normalizeGrid(String grid) {
        if (grid == null || grid.trim().isEmpty()) {
            return "h3";
        }
        return grid.trim().toLowerCase(Locale.ROOT);
    }

    static double defaultStepMeters(String normGrid, int resolution) {
        double cellCount;
        switch (normGrid) {
            case "h3":
                cellCount = 2.0 + 120.0 * Math.pow(7.0, resolution);
                break;
            case "a5":
                cellCount = resolution == 0 ? 12.0 : 60.0 * Math.pow(4.0, resolution - 1);
                break;
            case "s2":
                cellCount = 6.0 * Math.pow(4.0, resolution);
                break;
            case "healpix":
                cellCount = 12.0 * Math.pow(4.0, resolution);
                break;
            default:
                throw new IllegalArgumentException("Unknown DGGS grid: " + normGrid);
        }
        double area = 4.0 * Math.PI * EARTH_RADIUS_M * EARTH_RADIUS_M / cellCount;
        return Math.sqrt(area) / 16.0;
    }

    /** Normalized vector centroid matching {@code stay_points} in {@code _stays.py}. */
    static double[] sphericalCentroid(List<Fix> fixes, int first, int last) {
        double sx = 0.0;
        double sy = 0.0;
        double sz = 0.0;
        double vx0 = 0.0;
        double vy0 = 0.0;
        double vz0 = 0.0;
        for (int i = first; i <= last; i++) {
            Fix f = fixes.get(i);
            double lam = Math.toRadians(f.lon);
            double phi = Math.toRadians(f.lat);
            double cphi = Math.cos(phi);
            double vx = cphi * Math.cos(lam);
            double vy = cphi * Math.sin(lam);
            double vz = Math.sin(phi);
            if (i == first) {
                vx0 = vx;
                vy0 = vy;
                vz0 = vz;
            }
            sx += vx;
            sy += vy;
            sz += vz;
        }
        double norm = Math.sqrt(sx * sx + sy * sy + sz * sz);
        if (norm < 1e-12) {
            sx = vx0;
            sy = vy0;
            sz = vz0;
        } else {
            sx /= norm;
            sy /= norm;
            sz /= norm;
        }
        double lon = Math.toDegrees(Math.atan2(sy, sx));
        double lat = Math.toDegrees(Math.atan2(sz, Math.hypot(sx, sy)));
        return new double[] {lon, lat};
    }

    private static final class Segment {
        final double ax, ay, az;
        final double bx, by, bz;
        final double angle;
        final double sinAngle;
        final double length;
        final boolean isShort;
        final boolean isAntipodal;
        final double ux, uy, uz; // perpendicular axis for antipodal slerp

        Segment(Fix fa, Fix fb) {
            double lamA = Math.toRadians(fa.lon);
            double phiA = Math.toRadians(fa.lat);
            double cphiA = Math.cos(phiA);
            this.ax = cphiA * Math.cos(lamA);
            this.ay = cphiA * Math.sin(lamA);
            this.az = Math.sin(phiA);

            double lamB = Math.toRadians(fb.lon);
            double phiB = Math.toRadians(fb.lat);
            double cphiB = Math.cos(phiB);
            this.bx = cphiB * Math.cos(lamB);
            this.by = cphiB * Math.sin(lamB);
            this.bz = Math.sin(phiB);

            double cx = ay * bz - az * by;
            double cy = az * bx - ax * bz;
            double cz = ax * by - ay * bx;
            double crossNorm = Math.sqrt(cx * cx + cy * cy + cz * cz);
            double dot = ax * bx + ay * by + az * bz;
            this.angle = Math.atan2(crossNorm, dot);
            this.sinAngle = Math.sin(this.angle);
            this.length = this.angle * EARTH_RADIUS_M;
            this.isShort = this.angle < 1e-7;
            this.isAntipodal = this.angle > Math.PI - 1e-7;
            if (this.isAntipodal) {
                double rx = Math.abs(this.az) < 0.9 ? 0.0 : 1.0;
                double ry = 0.0;
                double rz = Math.abs(this.az) < 0.9 ? 1.0 : 0.0;
                double uxx = this.ay * rz - this.az * ry;
                double uyy = this.az * rx - this.ax * rz;
                double uzz = this.ax * ry - this.ay * rx;
                double un = Math.sqrt(uxx * uxx + uyy * uyy + uzz * uzz);
                this.ux = uxx / un;
                this.uy = uyy / un;
                this.uz = uzz / un;
            } else {
                this.ux = 0.0;
                this.uy = 0.0;
                this.uz = 0.0;
            }
        }

        void positionAt(double f, double[] outLonLat, int idx) {
            double px;
            double py;
            double pz;
            if (isAntipodal) {
                double ang = f * Math.PI;
                double ca = Math.cos(ang);
                double sa = Math.sin(ang);
                px = ca * ax + sa * ux;
                py = ca * ay + sa * uy;
                pz = ca * az + sa * uz;
            } else if (isShort) {
                double wa = 1.0 - f;
                double wb = f;
                px = wa * ax + wb * bx;
                py = wa * ay + wb * by;
                pz = wa * az + wb * bz;
            } else {
                double wa = Math.sin((1.0 - f) * angle) / sinAngle;
                double wb = Math.sin(f * angle) / sinAngle;
                px = wa * ax + wb * bx;
                py = wa * ay + wb * by;
                pz = wa * az + wb * bz;
            }
            outLonLat[2 * idx] = Math.toDegrees(Math.atan2(py, px));
            outLonLat[2 * idx + 1] = Math.toDegrees(Math.atan2(pz, Math.hypot(px, py)));
        }
    }

    private static final class Piece {
        final int segIdx;
        final double lo;
        final double hi;
        final int n;

        Piece(int segIdx, double lo, double hi, int n) {
            this.segIdx = segIdx;
            this.lo = lo;
            this.hi = hi;
            this.n = n;
        }
    }

    private static final class RunList {
        int size = 0;
        int cap = 64;
        int[] seg = new int[cap];
        long[] cell = new long[cap];
        double[] start = new double[cap];
        double[] end = new double[cap];

        void add(int s, long c, double st, double en) {
            if (size == cap) {
                cap *= 2;
                seg = Arrays.copyOf(seg, cap);
                cell = Arrays.copyOf(cell, cap);
                start = Arrays.copyOf(start, cap);
                end = Arrays.copyOf(end, cap);
            }
            seg[size] = s;
            cell[size] = c;
            start[size] = st;
            end[size] = en;
            size++;
        }
    }

    private static final class PairQueue {
        int size = 0;
        int cap;
        int[] pieceIdx;
        double[] fLo;
        double[] fHi;
        long[] cLo;
        long[] cHi;

        PairQueue(int initCap) {
            this.cap = Math.max(16, initCap);
            this.pieceIdx = new int[cap];
            this.fLo = new double[cap];
            this.fHi = new double[cap];
            this.cLo = new long[cap];
            this.cHi = new long[cap];
        }

        void add(int p, double lo, double hi, long clo, long chi) {
            if (size == cap) {
                cap *= 2;
                pieceIdx = Arrays.copyOf(pieceIdx, cap);
                fLo = Arrays.copyOf(fLo, cap);
                fHi = Arrays.copyOf(fHi, cap);
                cLo = Arrays.copyOf(cLo, cap);
                cHi = Arrays.copyOf(cHi, cap);
            }
            pieceIdx[size] = p;
            fLo[size] = lo;
            fHi[size] = hi;
            cLo[size] = clo;
            cHi[size] = chi;
            size++;
        }
    }

    private static final class SampleList {
        int size = 0;
        int cap;
        int[] pieceIdx;
        double[] f;
        long[] cell;

        SampleList(int initCap) {
            this.cap = Math.max(16, initCap);
            this.pieceIdx = new int[cap];
            this.f = new double[cap];
            this.cell = new long[cap];
        }

        void appendBatch(int[] p, double[] fv, long[] cv, int count) {
            if (size + count > cap) {
                while (cap < size + count) {
                    cap *= 2;
                }
                pieceIdx = Arrays.copyOf(pieceIdx, cap);
                f = Arrays.copyOf(f, cap);
                cell = Arrays.copyOf(cell, cap);
            }
            System.arraycopy(p, 0, pieceIdx, size, count);
            System.arraycopy(fv, 0, f, size, count);
            System.arraycopy(cv, 0, cell, size, count);
            size += count;
        }
    }

    private static void appendBlockRuns(
            Segment[] segments,
            List<Piece> pieces,
            int blockStart,
            int blockEnd,
            int totalInitialSamples,
            int gridCode,
            int resolution,
            double step,
            RunList rawRuns) {
        int numPieces = blockEnd - blockStart;
        int[] initPiece = new int[totalInitialSamples];
        double[] initF = new double[totalInitialSamples];
        double[] lonLat = new double[2 * totalInitialSamples];
        int pos = 0;
        for (int pi = 0; pi < numPieces; pi++) {
            Piece pc = pieces.get(blockStart + pi);
            Segment seg = segments[pc.segIdx];
            double span = pc.hi - pc.lo;
            for (int k = 0; k <= pc.n; k++) {
                double frac = k >= pc.n ? pc.hi : pc.lo + ((double) k / (double) pc.n) * span;
                initPiece[pos] = pi;
                initF[pos] = frac;
                seg.positionAt(frac, lonLat, pos);
                pos++;
            }
        }
        double[] initLons = new double[totalInitialSamples];
        double[] initLats = new double[totalInitialSamples];
        for (int i = 0; i < totalInitialSamples; i++) {
            initLons[i] = lonLat[2 * i];
            initLats[i] = lonLat[2 * i + 1];
        }
        long[] initCells = DggsNative.lonlatToCells(gridCode, initLons, initLats, resolution);

        SampleList allSamples = new SampleList(totalInitialSamples + 64);
        allSamples.appendBatch(initPiece, initF, initCells, totalInitialSamples);

        PairQueue pairs = new PairQueue(128);
        for (int i = 0; i + 1 < totalInitialSamples; i++) {
            if (initPiece[i] == initPiece[i + 1] && initCells[i] != initCells[i + 1]) {
                pairs.add(initPiece[i], initF[i], initF[i + 1], initCells[i], initCells[i + 1]);
            }
        }

        double tolerance = step * REFINE;
        while (pairs.size > 0) {
            int activeCount = 0;
            double[] midF = new double[pairs.size];
            int[] activePiece = new int[pairs.size];
            double[] actLo = new double[pairs.size];
            double[] actHi = new double[pairs.size];
            long[] actCLo = new long[pairs.size];
            long[] actCHi = new long[pairs.size];
            double[] midLon = new double[pairs.size];
            double[] midLat = new double[pairs.size];
            double[] tmpLonLat = new double[2];

            for (int i = 0; i < pairs.size; i++) {
                int pi = pairs.pieceIdx[i];
                Segment seg = segments[pieces.get(blockStart + pi).segIdx];
                double flo = pairs.fLo[i];
                double fhi = pairs.fHi[i];
                if ((fhi - flo) * seg.length <= tolerance) {
                    continue;
                }
                double mid = 0.5 * (flo + fhi);
                if (!(mid > flo && mid < fhi)) {
                    continue;
                }
                seg.positionAt(mid, tmpLonLat, 0);
                activePiece[activeCount] = pi;
                midF[activeCount] = mid;
                actLo[activeCount] = flo;
                actHi[activeCount] = fhi;
                actCLo[activeCount] = pairs.cLo[i];
                actCHi[activeCount] = pairs.cHi[i];
                midLon[activeCount] = tmpLonLat[0];
                midLat[activeCount] = tmpLonLat[1];
                activeCount++;
            }
            if (activeCount == 0) {
                break;
            }
            double[] evalLons = activeCount == midLon.length ? midLon : Arrays.copyOf(midLon, activeCount);
            double[] evalLats = activeCount == midLat.length ? midLat : Arrays.copyOf(midLat, activeCount);
            long[] cMid = DggsNative.lonlatToCells(gridCode, evalLons, evalLats, resolution);

            allSamples.appendBatch(activePiece, midF, cMid, activeCount);

            PairQueue nextPairs = new PairQueue(activeCount);
            for (int i = 0; i < activeCount; i++) {
                long cm = cMid[i];
                if (actCLo[i] != cm) {
                    nextPairs.add(activePiece[i], actLo[i], midF[i], actCLo[i], cm);
                }
                if (cm != actCHi[i]) {
                    nextPairs.add(activePiece[i], midF[i], actHi[i], cm, actCHi[i]);
                }
            }
            pairs = nextPairs;
        }

        Integer[] order = new Integer[allSamples.size];
        for (int i = 0; i < allSamples.size; i++) {
            order[i] = i;
        }
        Arrays.sort(
                order,
                (a, b) -> {
                    int cmp = Integer.compare(allSamples.pieceIdx[a], allSamples.pieceIdx[b]);
                    return cmp != 0 ? cmp : Double.compare(allSamples.f[a], allSamples.f[b]);
                });

        int[] sPiece = new int[allSamples.size];
        double[] sF = new double[allSamples.size];
        long[] sCell = new long[allSamples.size];
        for (int i = 0; i < allSamples.size; i++) {
            int o = order[i];
            sPiece[i] = allSamples.pieceIdx[o];
            sF[i] = allSamples.f[o];
            sCell[i] = allSamples.cell[o];
        }

        int[] starts = new int[allSamples.size];
        int nRuns = 0;
        for (int i = 0; i < allSamples.size; i++) {
            if (i == 0 || sPiece[i] != sPiece[i - 1] || sCell[i] != sCell[i - 1]) {
                starts[nRuns++] = i;
            }
        }
        for (int r = 0; r < nRuns; r++) {
            int stIdx = starts[r];
            int pi = sPiece[stIdx];
            Piece pc = pieces.get(blockStart + pi);
            boolean firstOfPiece = (r == 0 || sPiece[starts[r - 1]] != pi);
            boolean lastOfPiece = (r + 1 == nRuns || sPiece[starts[r + 1]] != pi);
            double runStart = firstOfPiece ? pc.lo : 0.5 * (sF[stIdx - 1] + sF[stIdx]);
            double runEnd = lastOfPiece ? pc.hi : 0.5 * (sF[starts[r + 1] - 1] + sF[starts[r + 1]]);
            rawRuns.add(pc.segIdx, sCell[stIdx], runStart, runEnd);
        }
    }

    /**
     * Interpolate valid, time-ordered fixes of one device into per-cell visits matching
     * {@code dggs_stream.track_cells}. Passing {@code Double.NaN} for {@code stepMeters} selects
     * the grid default.
     */
    public static List<VisitResult> interpolate(
            List<Fix> fixes,
            long device,
            int gridCode,
            String normGrid,
            int resolution,
            double maxGapMs,
            double stepMeters) {
        if (Double.isNaN(maxGapMs) || maxGapMs < 0.0) {
            throw new IllegalArgumentException("maxGapMs must be non-negative, got " + maxGapMs);
        }
        double step = Double.isNaN(stepMeters)
                ? defaultStepMeters(normGrid, resolution)
                : stepMeters;
        if (!Double.isFinite(step) || step <= 0.0) {
            throw new IllegalArgumentException("stepMeters must be a positive finite number, got " + step);
        }
        DggsNative.checkResolution(gridCode, normGrid, resolution);
        String indexCol = normGrid + "_index";
        int n = fixes.size();
        if (n < 2) {
            return List.of();
        }

        int[] joinedFirst = new int[n - 1];
        int numJoined = 0;
        boolean unlimitedGap = Double.isInfinite(maxGapMs);
        double maxTicksFloor = unlimitedGap ? Double.POSITIVE_INFINITY : Math.floor(maxGapMs);
        for (int i = 0; i < n - 1; i++) {
            long dt = fixes.get(i + 1).ts - fixes.get(i).ts;
            if (dt < 0) {
                throw new IllegalArgumentException("fixes must be sorted by timestamp");
            }
            if (unlimitedGap || maxTicksFloor >= MAX_SEGMENT_SAMPLES || (double) dt <= maxTicksFloor) {
                joinedFirst[numJoined++] = i;
            }
        }
        if (numJoined == 0) {
            return List.of();
        }

        Segment[] segments = new Segment[numJoined];
        List<Piece> pieces = new ArrayList<>(numJoined);
        for (int s = 0; s < numJoined; s++) {
            int fIdx = joinedFirst[s];
            Segment seg = new Segment(fixes.get(fIdx), fixes.get(fIdx + 1));
            segments[s] = seg;
            double rawSamples = Math.max(1.0, Math.ceil(seg.length / step));
            if (rawSamples > MAX_SEGMENT_SAMPLES) {
                throw new IllegalArgumentException(
                        "step " + step + " m is too small for segment length " + seg.length + " m");
            }
            long totalSegSamples = (long) rawSamples;
            long numPieces = (totalSegSamples + PIECE_SAMPLES - 1L) / PIECE_SAMPLES;
            for (long k = 0; k < numPieces; k++) {
                int pieceN = (int) Math.min(PIECE_SAMPLES, totalSegSamples - k * PIECE_SAMPLES);
                double lo = (double) (k * PIECE_SAMPLES) / (double) totalSegSamples;
                double hi = (k == numPieces - 1L)
                        ? 1.0
                        : (double) (k * PIECE_SAMPLES + pieceN) / (double) totalSegSamples;
                pieces.add(new Piece(s, lo, hi, pieceN));
            }
        }

        RunList rawRuns = new RunList();
        int blockStart = 0;
        int blockSamples = 0;
        for (int i = 0; i <= pieces.size(); i++) {
            int pieceSamples = i < pieces.size() ? pieces.get(i).n + 1 : 0;
            if (i == pieces.size() || (blockSamples > 0 && blockSamples + pieceSamples > CHUNK_SAMPLES)) {
                appendBlockRuns(
                        segments,
                        pieces,
                        blockStart,
                        i,
                        blockSamples,
                        gridCode,
                        resolution,
                        step,
                        rawRuns);
                blockStart = i;
                blockSamples = 0;
            }
            blockSamples += pieceSamples;
        }

        // Coalesce runs split across piece boundaries inside the same segment.
        RunList segRuns = new RunList();
        for (int i = 0; i < rawRuns.size; i++) {
            if (segRuns.size > 0
                    && segRuns.seg[segRuns.size - 1] == rawRuns.seg[i]
                    && segRuns.cell[segRuns.size - 1] == rawRuns.cell[i]) {
                segRuns.end[segRuns.size - 1] = rawRuns.end[i];
            } else {
                segRuns.add(rawRuns.seg[i], rawRuns.cell[i], rawRuns.start[i], rawRuns.end[i]);
            }
        }

        // Join visits that cross a fix into the next continuous segment inside the same cell.
        List<VisitResult> visits = new ArrayList<>(segRuns.size);
        int i = 0;
        while (i < segRuns.size) {
            int j = i;
            double totalDist = (segRuns.end[i] - segRuns.start[i]) * segments[segRuns.seg[i]].length;
            while (j + 1 < segRuns.size) {
                boolean nextSegIsFirstRun = segRuns.seg[j + 1] != segRuns.seg[j];
                boolean continuousFix = joinedFirst[segRuns.seg[j + 1]] == joinedFirst[segRuns.seg[j]] + 1;
                boolean sameCell = segRuns.cell[j + 1] == segRuns.cell[j];
                if (nextSegIsFirstRun && continuousFix && sameCell) {
                    j++;
                    totalDist += (segRuns.end[j] - segRuns.start[j]) * segments[segRuns.seg[j]].length;
                } else {
                    break;
                }
            }
            int sStart = segRuns.seg[i];
            int sEnd = segRuns.seg[j];
            long t0Start = fixes.get(joinedFirst[sStart]).ts;
            double dtStart = (double) (fixes.get(joinedFirst[sStart] + 1).ts - t0Start);
            double enterOff = segRuns.start[i] * dtStart;

            long t0End = fixes.get(joinedFirst[sEnd]).ts;
            double dtEnd = (double) (fixes.get(joinedFirst[sEnd] + 1).ts - t0End);
            double leaveOff = segRuns.end[j] * dtEnd;

            double enter = (double) t0Start + enterOff;
            double exit = (double) t0End + leaveOff;
            double duration = (double) (t0End - t0Start) + (leaveOff - enterOff);
            boolean entered = segRuns.start[i] > 0.0;
            boolean exited = segRuns.end[j] < 1.0;

            visits.add(
                    new VisitResult(
                            device,
                            segRuns.cell[i],
                            indexCol,
                            enter,
                            exit,
                            duration,
                            totalDist,
                            entered,
                            exited));
            i = j + 1;
        }
        return visits;
    }
}
