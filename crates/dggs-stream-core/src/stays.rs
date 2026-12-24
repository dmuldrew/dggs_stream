//! Stay-point detection: where a track stopped.
//!
//! A stay is a run of consecutive fixes of one track that all lie within a radius of the
//! run's first fix (its anchor) and span at least a minimum duration (Li et al., 2008,
//! "Mining user similarity based on location history"). Each fix belongs to at most one
//! stay. The scan tries each fix in turn as an anchor and extends the run while the next
//! fix is within the radius and, with a maximum gap, not too long after the previous
//! fix. A run long enough is a stay and the scan resumes after it; otherwise the next
//! fix becomes the anchor.
//!
//! Distances are great-circle distances on a sphere of the mean Earth radius, compared
//! as chords, so a radius of a few meters keeps full precision.
//!
//! For streams, [`find_stays`](crate::stays::find_stays) can stop where a track's fixes run out while a run is
//! still open: the fixes from that anchor on are left *pending*, to be passed again with
//! the track's next fixes. Every decision before the pending fixes depends only on fixes
//! already seen, so the stays found call by call add up to those of one call over the
//! whole track.

use crate::error::{DggsStreamError, Result};

/// Mean Earth radius (IUGG), meters.
pub const EARTH_RADIUS_M: f64 = 6_371_008.8;

/// The fixes' times: integers (epoch ticks of a timestamp, or plain integers) or floats.
#[derive(Clone, Copy, Debug)]
pub enum Times<'a> {
    Int(&'a [i64]),
    Float(&'a [f64]),
}

impl Times<'_> {
    fn len(&self) -> usize {
        match self {
            Times::Int(t) => t.len(),
            Times::Float(t) => t.len(),
        }
    }

    fn is_finite(&self, i: usize) -> bool {
        match self {
            Times::Int(_) => true,
            Times::Float(t) => t[i].is_finite(),
        }
    }

    /// Whether `t[b] < t[a]` (out of order).
    fn is_earlier(&self, a: usize, b: usize) -> bool {
        match self {
            Times::Int(t) => t[b] < t[a],
            Times::Float(t) => t[b] < t[a],
        }
    }

    /// `t[b] - t[a] >= bound`. Integer times compare exactly: a whole number of ticks is
    /// at least `bound` when it is at least `bound`'s ceiling.
    fn spans(&self, a: usize, b: usize, bound: f64) -> bool {
        match self {
            Times::Int(t) => {
                let delta = i128::from(t[b]) - i128::from(t[a]);
                if bound <= 0.0 {
                    delta >= 0
                } else {
                    let ceil = bound.ceil();
                    if ceil >= (1u128 << 64) as f64 {
                        false
                    } else {
                        delta >= ceil as i128
                    }
                }
            }
            Times::Float(t) => t[b] - t[a] >= bound,
        }
    }

    /// `t[b] - t[a] <= bound`, exactly for integer times (against `bound`'s floor).
    fn within(&self, a: usize, b: usize, bound: f64) -> bool {
        match self {
            Times::Int(t) => {
                let delta = i128::from(t[b]) - i128::from(t[a]);
                if bound < 0.0 {
                    false
                } else {
                    let floor = bound.floor();
                    if floor >= (1u128 << 64) as f64 {
                        true
                    } else {
                        delta <= floor as i128
                    }
                }
            }
            Times::Float(t) => t[b] - t[a] <= bound,
        }
    }
}

/// What makes a stay. Durations and gaps are in the times' units; with integer times a
/// fractional bound is met by the whole numbers of ticks beyond it.
#[derive(Clone, Copy, Debug)]
pub struct StayParams {
    /// Meters: every fix of a stay lies within this great-circle distance of its first.
    pub radius_m: f64,
    /// A stay spans at least this long, from its first fix to its last.
    pub min_duration: f64,
    /// Consecutive fixes further apart in time than this end a run.
    pub max_gap: Option<f64>,
}

/// Stays found by [`find_stays`], as inclusive row ranges, and the pending fixes.
#[derive(Debug, Default, PartialEq)]
pub struct Stays {
    /// Each stay's first and last row, in row order.
    pub ranges: Vec<(usize, usize)>,
    /// With `keep_pending`: per track whose fixes ran out during an open run, the rows
    /// from that run's anchor to the end of the track, as a half-open range.
    pub pending: Vec<(usize, usize)>,
}

/// The center of each inclusive row range of `lon`/`lat` (degrees): the normalized sum of
/// the fixes' unit vectors, falling back to the range's first fix when they cancel out.
/// Each sum runs over its own rows in row order, so a center depends only on its fixes,
/// bit for bit, wherever they sit in the input.
pub fn stay_centers(
    lon: &[f64],
    lat: &[f64],
    ranges: &[(usize, usize)],
) -> Result<Vec<(f64, f64)>> {
    if lat.len() != lon.len() {
        return Err(DggsStreamError::InvalidParameter(
            "stays: lon and lat differ in length".into(),
        ));
    }
    let unit = |i: usize| {
        let (lam, phi) = (lon[i].to_radians(), lat[i].to_radians());
        [phi.cos() * lam.cos(), phi.cos() * lam.sin(), phi.sin()]
    };
    ranges
        .iter()
        .map(|&(first, last)| {
            if first > last || last >= lon.len() {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "stays: range {first}..={last} is outside {} fixes",
                    lon.len()
                )));
            }
            let mut sum = [0.0f64; 3];
            for i in first..=last {
                let u = unit(i);
                sum = [sum[0] + u[0], sum[1] + u[1], sum[2] + u[2]];
            }
            let norm = (sum[0] * sum[0] + sum[1] * sum[1] + sum[2] * sum[2]).sqrt();
            let c = if norm < 1e-12 {
                unit(first)
            } else {
                sum.map(|v| v / norm)
            };
            Ok((
                c[1].atan2(c[0]).to_degrees(),
                c[2].atan2(c[0].hypot(c[1])).to_degrees(),
            ))
        })
        .collect()
}

/// Find the stays of tracks laid out one after another: row `i` starts a new track where
/// `track_start[i]` is true (row 0 always does), and each track's rows are in time order.
///
/// With `keep_pending`, a track's last open run is not decided: its rows are returned in
/// [`Stays::pending`] instead, to be passed again with the track's next fixes. Without
/// it, the input is the whole of each track.
pub fn find_stays(
    lon: &[f64],
    lat: &[f64],
    time: Times<'_>,
    track_start: &[bool],
    params: StayParams,
    keep_pending: bool,
) -> Result<Stays> {
    let n = lon.len();
    if lat.len() != n || time.len() != n || track_start.len() != n {
        return Err(DggsStreamError::InvalidParameter(
            "stays: lon, lat, time and track_start differ in length".into(),
        ));
    }
    let StayParams {
        radius_m,
        min_duration,
        max_gap,
    } = params;
    if !(radius_m.is_finite() && radius_m >= 0.0) {
        return Err(DggsStreamError::InvalidParameter(format!(
            "stays: radius must be a non-negative number of meters, got {radius_m}"
        )));
    }
    if !(min_duration.is_finite() && min_duration >= 0.0) {
        return Err(DggsStreamError::InvalidParameter(format!(
            "stays: min_duration must be non-negative, got {min_duration}"
        )));
    }
    if let Some(gap) = max_gap {
        if gap.is_nan() || gap < 0.0 {
            return Err(DggsStreamError::InvalidParameter(format!(
                "stays: max_gap must be non-negative, got {gap}"
            )));
        }
    }
    let mut unit = Vec::with_capacity(n);
    for i in 0..n {
        if !(lon[i].is_finite() && lat[i].is_finite() && lat[i].abs() <= 90.0) {
            return Err(DggsStreamError::InvalidParameter(format!(
                "stays: fix {i} has no valid position ({}, {})",
                lon[i], lat[i]
            )));
        }
        let (lam, phi) = (lon[i].to_radians(), lat[i].to_radians());
        unit.push([phi.cos() * lam.cos(), phi.cos() * lam.sin(), phi.sin()]);
        if !time.is_finite(i) {
            return Err(DggsStreamError::InvalidParameter(format!(
                "stays: fix {i} has no valid time"
            )));
        }
        if i > 0 && !track_start[i] && time.is_earlier(i - 1, i) {
            return Err(DggsStreamError::InvalidParameter(format!(
                "stays: fix {i} is earlier than the fix before it in its track"
            )));
        }
    }
    // Within the radius ⟺ the chord is at most 2 sin(radius / 2R); beyond half the
    // circumference every point is within.
    let half_angle = radius_m / (2.0 * EARTH_RADIUS_M);
    let max_chord2 = if half_angle >= std::f64::consts::FRAC_PI_2 {
        f64::INFINITY
    } else {
        (2.0 * half_angle.sin()).powi(2)
    };
    let close = |a: usize, b: usize| {
        #[cfg(test)]
        tests::CHECKS.with(|c| c.set(c.get() + 1));
        let (p, q) = (unit[a], unit[b]);
        let d = [p[0] - q[0], p[1] - q[1], p[2] - q[2]];
        d[0] * d[0] + d[1] * d[1] + d[2] * d[2] <= max_chord2
    };
    let joined = |a: usize, b: usize| max_gap.is_none_or(|gap| time.within(a, b, gap));

    let mut out = Stays::default();
    let mut start = 0;
    while start < n {
        let end = (start + 1..n).find(|&i| track_start[i]).unwrap_or(n);
        let mut i = start;
        // The exclusive end of the run of fixes joined by gaps that holds `i`: no run
        // anchored at `i` reaches past it.
        let mut segment_end = start;
        while i < end {
            if segment_end <= i {
                segment_end = i + 1;
                while segment_end < end && joined(segment_end - 1, segment_end) {
                    segment_end += 1;
                }
            }
            // An anchor too close to the end of its segment for any run to last long
            // enough is skipped without scanning, unless later fixes could extend it;
            // no later anchor in this gap-joined segment can span `min_duration` either.
            let open = keep_pending && segment_end == end;
            if !open && !time.spans(i, segment_end - 1, min_duration) {
                i = segment_end;
                continue;
            }
            let mut j = i + 1;
            while j < segment_end && close(i, j) {
                j += 1;
            }
            if j == end && keep_pending {
                // The run may go on with the track's next fixes.
                out.pending.push((i, end));
                break;
            }
            if time.spans(i, j - 1, min_duration) {
                out.ranges.push((i, j - 1));
                i = j;
            } else {
                i += 1;
            }
        }
        start = end;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    thread_local! {
        /// Distance checks made on this thread.
        pub(super) static CHECKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }

    /// Meters north of (0, 0) as a latitude.
    fn north(m: f64) -> f64 {
        (m / EARTH_RADIUS_M).to_degrees()
    }

    fn params(radius_m: f64, min_duration: f64, max_gap: Option<f64>) -> StayParams {
        StayParams {
            radius_m,
            min_duration,
            max_gap,
        }
    }

    #[test]
    fn stay_centers_depend_only_on_their_own_fixes() {
        let lon = [4.1, 4.100_03, 4.099_98, 4.100_01, 4.100_02, -170.0];
        let lat = [52.0, 52.000_02, 51.999_99, 52.000_04, 51.999_97, -10.0];
        let whole = stay_centers(&lon, &lat, &[(0, 4), (5, 5)]).unwrap();
        for pad in 1..9 {
            let mut lon2 = vec![-33.0; pad];
            let mut lat2 = vec![17.0; pad];
            lon2.extend_from_slice(&lon[..5]);
            lat2.extend_from_slice(&lat[..5]);
            let alone = stay_centers(&lon2, &lat2, &[(pad, pad + 4)]).unwrap();
            assert_eq!(alone[0], whole[0], "pad {pad}");
        }
        assert!((whole[0].0 - 4.1).abs() < 1e-4 && (whole[0].1 - 52.0).abs() < 1e-4);
        assert!((whole[1].0 + 170.0).abs() < 1e-12 && (whole[1].1 + 10.0).abs() < 1e-12);
        // Antipodal fixes cancel out: the first fix is the center.
        let c = stay_centers(&[0.0, 180.0], &[0.0, 0.0], &[(0, 1)]).unwrap();
        assert_eq!(c[0], (0.0, 0.0));
        assert!(stay_centers(&lon, &lat, &[(4, 6)]).is_err());
        assert!(stay_centers(&lon, &lat, &[(3, 2)]).is_err());
    }

    fn run(lat_m: &[f64], t: &[i64], starts: &[usize], p: StayParams, pending: bool) -> Stays {
        let lon = vec![0.0; lat_m.len()];
        let lat: Vec<f64> = lat_m.iter().map(|&m| north(m)).collect();
        let mut track_start = vec![false; lat_m.len()];
        for &s in starts {
            track_start[s] = true;
        }
        find_stays(&lon, &lat, Times::Int(t), &track_start, p, pending).unwrap()
    }

    #[test]
    fn finds_runs_within_the_radius_long_enough() {
        // Moving, a stay of 4 fixes over 30 s, moving, a 2-fix pause too short.
        let lat = [
            0.0, 100.0, 200.0, 205.0, 210.0, 199.0, 300.0, 400.0, 401.0, 500.0,
        ];
        let t = [0, 10, 20, 30, 40, 50, 60, 70, 75, 90];
        let got = run(&lat, &t, &[0], params(20.0, 30.0, None), false);
        assert_eq!(got.ranges, vec![(2, 5)]);
        assert!(got.pending.is_empty());
    }

    #[test]
    fn the_radius_is_measured_from_the_anchor() {
        // Each step is 15 m, so neighbors are within 20 m but the run drifts out of it.
        let lat = [0.0, 15.0, 30.0, 45.0];
        let t = [0, 100, 200, 300];
        let got = run(&lat, &t, &[0], params(20.0, 100.0, None), false);
        assert_eq!(got.ranges, vec![(0, 1), (2, 3)]);
    }

    #[test]
    fn tracks_and_gaps_end_runs() {
        let lat = [0.0, 1.0, 2.0, 3.0, 4.0, 5.0];
        let t = [0, 10, 20, 0, 10, 100];
        let got = run(&lat, &t, &[0, 3], params(50.0, 20.0, Some(30.0)), false);
        // Track 2's last fix is 90 after the one before, beyond max_gap.
        assert_eq!(got.ranges, vec![(0, 2)]);
        let got = run(&lat, &t, &[0, 3], params(50.0, 20.0, None), false);
        assert_eq!(got.ranges, vec![(0, 2), (3, 5)]);
    }

    #[test]
    fn pending_fixes_add_up_to_one_pass() {
        // A pseudo-random walk with pauses, fed in pieces with the pending fixes carried.
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 11) as f64 / (1u64 << 53) as f64
        };
        let (mut lat, mut t) = (vec![0.0], vec![0i64]);
        for _ in 0..2_000 {
            let moving = next() < 0.3;
            lat.push(lat.last().unwrap() + if moving { 40.0 } else { 3.0 } * next());
            t.push(t.last().unwrap() + 1 + (next() * 20.0) as i64);
        }
        let p = params(25.0, 60.0, Some(15.0));
        let whole = run(&lat, &t, &[0], p, false);
        assert!(whole.ranges.len() > 10, "{} stays", whole.ranges.len());
        for piece in [1, 7, 50, 333] {
            let mut ranges = Vec::new();
            let mut carried: Vec<usize> = Vec::new();
            for chunk_start in (0..lat.len()).step_by(piece) {
                let last = chunk_start + piece >= lat.len();
                let rows: Vec<usize> = carried
                    .iter()
                    .copied()
                    .chain(chunk_start..(chunk_start + piece).min(lat.len()))
                    .collect();
                let sub_lat: Vec<f64> = rows.iter().map(|&r| lat[r]).collect();
                let sub_t: Vec<i64> = rows.iter().map(|&r| t[r]).collect();
                let got = run(&sub_lat, &sub_t, &[0], p, !last);
                ranges.extend(got.ranges.iter().map(|&(a, b)| (rows[a], rows[b])));
                carried = got
                    .pending
                    .iter()
                    .flat_map(|&(a, b)| rows[a..b].to_vec())
                    .collect();
            }
            assert_eq!(ranges, whole.ranges, "pieces of {piece}");
        }
    }

    #[test]
    fn integer_bounds_are_exact() {
        // Ticks exactly at a bound meet it; a fractional bound rounds the right way.
        let lat = [0.0, 0.0, 0.0];
        let t = [0, 1_000_000_000, 2_000_000_000];
        let ns = 1.0 / 1e-9; // 999999999.9999999: below the whole second
        assert!(ns < 1e9);
        let got = run(&lat, &t, &[0], params(5.0, 2e9, Some(1e9)), false);
        assert_eq!(got.ranges, vec![(0, 2)]);
        assert_eq!(
            run(&lat, &t, &[0], params(5.0, 2e9 + 0.5, None), false).ranges,
            vec![]
        );
        assert_eq!(
            run(&lat, &t, &[0], params(5.0, 2e9, Some(1e9 - 0.5)), false).ranges,
            vec![]
        );

        // Large signed `i64` timestamps crossing zero must not wrap around.
        let wide_lat = [0.0, 0.0];
        let wide_t = [-5_000_000_000_000_000_000i64, 5_000_000_000_000_000_000i64];
        let wide = run(&wide_lat, &wide_t, &[0], params(5.0, 1e18, None), false);
        assert_eq!(wide.ranges, vec![(0, 1)]);
        // Bound beyond the max possible `i64` difference (`2^64 - 1`) must not saturate to `i64::MAX`.
        assert!(
            run(&wide_lat, &wide_t, &[0], params(5.0, 2e19, None), false)
                .ranges
                .is_empty()
        );
        // Decreasing timestamps across signed half must be rejected as out of order.
        let bad = find_stays(
            &[0.0, 0.0],
            &wide_lat,
            Times::Int(&[5_000_000_000_000_000_000, -5_000_000_000_000_000_000]),
            &[true, false],
            params(5.0, 1.0, None),
            false,
        );
        assert!(bad.is_err());
    }

    #[test]
    fn a_track_too_short_to_stay_is_not_scanned_quadratically() {
        // An hour of a parked vehicle at 10 Hz, just short of a one-hour minimum: every
        // anchor's run would reach the end, 648 million distance checks in all.
        let n = 36_000;
        let lat = vec![0.0; n];
        let t: Vec<i64> = (0..n as i64).map(|i| i * 100).collect();
        CHECKS.with(|c| c.set(0));
        let got = run(&lat, &t, &[0], params(10.0, 3_600_000.0, None), false);
        assert!(got.ranges.is_empty());
        assert_eq!(CHECKS.with(|c| c.get()), 0);
        // The same with gaps: each gap-joined piece is too short, and none is scanned.
        let t: Vec<i64> = (0..n as i64)
            .map(|i| i * 100 + (i / 1_000) * 60_000)
            .collect();
        let got = run(
            &lat,
            &t,
            &[0],
            params(10.0, 200_000.0, Some(1_000.0)),
            false,
        );
        assert!(got.ranges.is_empty());
        // Pieces long enough are still found.
        let got = run(&lat, &t, &[0], params(10.0, 99_900.0, Some(1_000.0)), false);
        assert_eq!(got.ranges.len(), n / 1_000);
    }

    #[test]
    fn rejects_bad_input() {
        let p = params(10.0, 1.0, None);
        let bad = |lon: &[f64], lat: &[f64], t: &[i64], p: StayParams| {
            find_stays(lon, lat, Times::Int(t), &vec![false; lon.len()], p, false).is_err()
        };
        assert!(bad(&[0.0, 0.0], &[0.0, 0.0], &[5, 4], p));
        assert!(bad(&[0.0], &[91.0], &[0], p));
        assert!(bad(&[f64::NAN], &[0.0], &[0], p));
        assert!(bad(&[0.0], &[0.0], &[0], params(-1.0, 1.0, None)));
        assert!(find_stays(
            &[0.0, 0.0],
            &[0.0, 0.0],
            Times::Float(&[f64::NAN, 1.0]),
            &[true, false],
            p,
            false
        )
        .is_err());
        assert!(bad(&[0.0], &[0.0], &[0], params(1.0, f64::NAN, None)));
        assert!(bad(&[0.0], &[0.0], &[0], params(1.0, 1.0, Some(-1.0))));
        assert!(find_stays(&[0.0], &[0.0, 1.0], Times::Int(&[0]), &[true], p, false).is_err());
    }

    #[test]
    fn float_times_and_the_antimeridian() {
        let lon = [179.9999, -179.9999, 179.99995];
        let lat = [10.0, 10.0, 10.0];
        let t = [0.5, 1.0, 2.5];
        let got = find_stays(
            &lon,
            &lat,
            Times::Float(&t),
            &[true, false, false],
            params(50.0, 2.0, None),
            false,
        )
        .unwrap();
        assert_eq!(got.ranges, vec![(0, 2)]);
    }
}
