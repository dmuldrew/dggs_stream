//! Position fixes of moving things: the timed points [`crate::tracks`] and
//! [`crate::stays`] read, checked and put in track and time order.

use std::cmp::Ordering;

use crate::error::{DggsStreamError, Result};

/// The fixes' times: integers (epoch ticks of a timestamp, or plain integers) or floats.
#[derive(Clone, Copy, Debug)]
pub enum Times<'a> {
    Int(&'a [i64]),
    Float(&'a [f64]),
}

impl Times<'_> {
    pub(crate) fn len(&self) -> usize {
        match self {
            Times::Int(t) => t.len(),
            Times::Float(t) => t.len(),
        }
    }

    pub(crate) fn is_finite(&self, i: usize) -> bool {
        match self {
            Times::Int(_) => true,
            Times::Float(t) => t[i].is_finite(),
        }
    }

    /// Whether `t[b] < t[a]` (out of order).
    pub(crate) fn is_earlier(&self, a: usize, b: usize) -> bool {
        match self {
            Times::Int(t) => t[b] < t[a],
            Times::Float(t) => t[b] < t[a],
        }
    }

    /// `t[b] - t[a] >= bound`. Integer times compare exactly: a whole number of ticks is
    /// at least `bound` when it is at least `bound`'s ceiling.
    pub(crate) fn spans(&self, a: usize, b: usize, bound: f64) -> bool {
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
    pub(crate) fn within(&self, a: usize, b: usize, bound: f64) -> bool {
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

/// Check fixes laid out track after track, each in time order (`track_start[i]` starts a
/// track): equal lengths, valid positions and times, and no fix before its predecessor.
pub(crate) fn check_fixes(
    what: &str,
    lon: &[f64],
    lat: &[f64],
    time: Times<'_>,
    track_start: &[bool],
) -> Result<()> {
    let n = lon.len();
    let invalid = |message: String| Err(DggsStreamError::InvalidParameter(message));
    if lat.len() != n || time.len() != n || track_start.len() != n {
        return invalid(format!(
            "{what}: lon, lat, time and track_start differ in length"
        ));
    }
    for i in 0..n {
        if !is_position(lon[i], lat[i]) {
            return invalid(format!(
                "{what}: fix {i} has no valid position ({}, {})",
                lon[i], lat[i]
            ));
        }
        if !time.is_finite(i) {
            return invalid(format!("{what}: fix {i} has no valid time"));
        }
        if i > 0 && !track_start[i] && time.is_earlier(i - 1, i) {
            return invalid(format!(
                "{what}: fix {i} is earlier than the fix before it in its track"
            ));
        }
    }
    Ok(())
}

fn is_position(lon: f64, lat: f64) -> bool {
    lon.is_finite() && lat.is_finite() && lat.abs() <= 90.0
}

/// A duration in seconds as a whole number of clock ticks, `10^decimals` per second:
/// rounded up for a minimum, down for a maximum, so a span of exactly that many ticks meets
/// the bound. The decimal the number is written as counts, so 0.1 is a tenth of a second
/// and not its binary approximation.
pub fn seconds_to_ticks(seconds: f64, decimals: u32, minimum: bool) -> f64 {
    if !seconds.is_finite() || seconds == 0.0 {
        return seconds;
    }
    let text = format!("{:e}", seconds.abs());
    let (digits, exponent) = text.split_once('e').unwrap_or((&text, "0"));
    let places = digits.split_once('.').map_or(0, |(_, f)| f.len()) as i32;
    let mantissa: u128 = digits.replace('.', "").parse().unwrap_or(0);
    let shift = exponent.parse::<i32>().unwrap_or(0) - places + decimals as i32;
    if seconds < 0.0 {
        return seconds * 10f64.powi(decimals as i32);
    }
    if shift >= 0 {
        // The nearest float to the whole number of ticks; a product of floats can miss it,
        // as 8.2 * 1e6 does.
        return format!("{mantissa}e{shift}")
            .parse()
            .unwrap_or(f64::INFINITY);
    }
    // Beyond 10^38 the 17 digits are below one tick anyway.
    let divisor = 10u128.pow(shift.unsigned_abs().min(38));
    let ticks = if minimum {
        mantissa.div_ceil(divisor)
    } else {
        mantissa / divisor
    };
    ticks as f64
}

/// An owned column of [`Times`].
#[derive(Clone, Debug, PartialEq)]
pub enum TimeColumn {
    Int(Vec<i64>),
    Float(Vec<f64>),
}

impl TimeColumn {
    pub fn as_times(&self) -> Times<'_> {
        match self {
            Self::Int(t) => Times::Int(t),
            Self::Float(t) => Times::Float(t),
        }
    }
}

/// Fixes in the order [`crate::tracks::track_visits`] and [`crate::stays::find_stays`]
/// take them.
#[derive(Clone, Debug)]
pub struct Fixes {
    pub lon: Vec<f64>,
    pub lat: Vec<f64>,
    pub time: TimeColumn,
    /// Whether each fix starts a track.
    pub track_start: Vec<bool>,
    /// The input row of each fix.
    pub rows: Vec<usize>,
}

impl Fixes {
    /// Order fixes by track, then time, keeping the input order of equal times. Fixes for
    /// which `usable` is false (a null, say), whose position is not finite or beyond the
    /// poles, or whose time is not finite, are left out. `track` names each row's track;
    /// tracks come out in its order.
    pub fn sorted<K: Ord>(
        lon: &[f64],
        lat: &[f64],
        time: Times<'_>,
        track: impl Fn(usize) -> K,
        usable: impl Fn(usize) -> bool,
    ) -> Result<Self> {
        if lat.len() != lon.len() || time.len() != lon.len() {
            return Err(DggsStreamError::InvalidParameter(
                "fixes: lon, lat and time differ in length".into(),
            ));
        }
        let mut keyed: Vec<(K, usize)> = (0..lon.len())
            .filter(|&i| usable(i) && is_position(lon[i], lat[i]) && time.is_finite(i))
            .map(|i| (track(i), i))
            .collect();
        keyed.sort_by(|(a, i), (b, j)| {
            a.cmp(b).then_with(|| match time {
                Times::Int(t) => t[*i].cmp(&t[*j]),
                // Every time is finite here, and zeros of either sign are equal.
                Times::Float(t) => t[*i].partial_cmp(&t[*j]).unwrap_or(Ordering::Equal),
            })
        });
        let rows: Vec<usize> = keyed.iter().map(|k| k.1).collect();
        Ok(Self {
            lon: rows.iter().map(|&i| lon[i]).collect(),
            lat: rows.iter().map(|&i| lat[i]).collect(),
            time: match time {
                Times::Int(t) => TimeColumn::Int(rows.iter().map(|&i| t[i]).collect()),
                Times::Float(t) => TimeColumn::Float(rows.iter().map(|&i| t[i]).collect()),
            },
            track_start: (0..keyed.len())
                .map(|k| k == 0 || keyed[k].0 != keyed[k - 1].0)
                .collect(),
            rows,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seconds_become_whole_ticks_of_the_decimal() {
        assert_eq!(seconds_to_ticks(0.1, 9, true), 1e8);
        assert_eq!(seconds_to_ticks(0.3, 6, true), 3e5);
        assert_eq!(seconds_to_ticks(0.3, 6, false), 3e5);
        assert_eq!(seconds_to_ticks(1.5, 0, true), 2.0);
        assert_eq!(seconds_to_ticks(1.5, 0, false), 1.0);
        assert_eq!(seconds_to_ticks(1e-300, 6, true), 1.0);
        assert_eq!(seconds_to_ticks(1e-300, 6, false), 0.0);
        assert_eq!(seconds_to_ticks(3600.0, 6, false), 3.6e9);
        for (seconds, decimals, ticks) in [
            (8.2, 6, 8.2e6),
            (33.3, 6, 33.3e6),
            (64.1, 6, 64.1e6),
            (1.001, 6, 1_001_000.0),
            (16.1, 6, 16.1e6),
            (1.009, 3, 1009.0),
            (2.01, 3, 2010.0),
            (2.031, 3, 2031.0),
        ] {
            assert_eq!(seconds_to_ticks(seconds, decimals, true), ticks);
            assert_eq!(seconds_to_ticks(seconds, decimals, false), ticks);
        }
        for ticks in 1..200_000 {
            let seconds = f64::from(ticks) / 1e3;
            assert_eq!(seconds_to_ticks(seconds, 3, true), f64::from(ticks));
            assert_eq!(seconds_to_ticks(seconds, 6, false), f64::from(ticks) * 1e3);
        }
        assert_eq!(seconds_to_ticks(f64::INFINITY, 6, false), f64::INFINITY);
        assert!(seconds_to_ticks(-1.0, 6, false) < 0.0);
    }

    #[test]
    fn fixes_are_sorted_by_track_and_time_and_bad_ones_dropped() {
        let lon = [1.0, 2.0, 3.0, 4.0, f64::NAN, 6.0, 7.0];
        let lat = [0.0, 0.0, 0.0, 0.0, 0.0, 91.0, 0.0];
        let time = [5, 1, 3, 3, 0, 0, 0];
        let track = ["b", "b", "a", "b", "a", "a", "a"];
        let f = Fixes::sorted(&lon, &lat, Times::Int(&time), |i| track[i], |i| i != 6).unwrap();
        assert_eq!(f.rows, [2, 1, 3, 0]);
        assert_eq!(f.track_start, [true, true, false, false]);
        assert_eq!(f.time, TimeColumn::Int(vec![3, 1, 3, 5]));
        assert_eq!(f.lon, [3.0, 2.0, 4.0, 1.0]);
        // Zeros of either sign are one time, so their input order holds.
        let zeros = Fixes::sorted(
            &[1.0; 2],
            &[1.0; 2],
            Times::Float(&[0.0, -0.0]),
            |_| (),
            |_| true,
        );
        assert!(check_fixes(
            "t",
            &[1.0; 2],
            &[1.0; 2],
            Times::Float(&[0.0, -0.0]),
            &[true, false]
        )
        .is_ok());
        assert_eq!(zeros.unwrap().rows, [0, 1]);
        assert!(Fixes::sorted(&lon, &lat[1..], Times::Int(&time), |_| (), |_| true).is_err());
    }

    #[test]
    fn whole_ticks_compare_exactly_with_fractional_bounds() {
        let time = [0, 3, i64::MIN, i64::MAX];
        let t = Times::Int(&time);
        for (bound, spans, within) in [
            (2.5, true, false),
            (3.0, true, true),
            (3.5, false, true),
            (-1.0, true, false),
            (f64::INFINITY, false, true),
        ] {
            assert_eq!(t.spans(0, 1, bound), spans, "{bound}");
            assert_eq!(t.within(0, 1, bound), within, "{bound}");
        }
        assert!(t.spans(0, 0, 0.0) && t.within(0, 0, 0.0));
        assert!(!t.spans(1, 0, 0.0));
        // The whole range of the clock, which no Int64 difference holds.
        assert!(t.spans(2, 3, 1.8e19) && !t.within(2, 3, 1.8e19));
        assert!(!t.spans(2, 3, 2f64.powi(64)) && t.within(2, 3, 2f64.powi(64)));
        let time = [0.5, 3.0];
        let t = Times::Float(&time);
        assert!(t.spans(0, 1, 2.5) && t.within(0, 1, 2.5));
        assert!(!t.spans(0, 1, 2.75) && t.within(0, 1, 2.75));
        assert!(t.spans(0, 1, 2.25) && !t.within(0, 1, 2.25));
    }

    #[test]
    fn fixes_that_cannot_be_used_are_named() {
        let check = |lon: &[f64], lat: &[f64], time: Times<'_>, starts: &[bool]| {
            check_fixes("t", lon, lat, time, starts).map_err(|e| e.to_string())
        };
        let (two, int) = ([1.0, 2.0], [5, 5]);
        let int = Times::Int(&int);
        let starts = [true, false];
        assert_eq!(check(&two, &[90.0, -90.0], int, &starts), Ok(()));
        for error in [
            check(&two, &two[1..], int, &starts),
            check(&two, &two, Times::Int(&[5]), &starts),
            check(&two, &two, int, &starts[1..]),
        ] {
            assert!(error.unwrap_err().contains("differ in length"));
        }
        for (lon, lat) in [
            (1.0, 90.000_001),
            (1.0, -91.0),
            (1.0, f64::NAN),
            (f64::NAN, 1.0),
            (f64::INFINITY, 1.0),
        ] {
            let error = check(&[1.0, lon], &[1.0, lat], int, &starts).unwrap_err();
            assert!(error.contains("fix 1 has no valid position"), "{error}");
        }
        let nan = [1.0, f64::NAN];
        let error = check(&two, &two, Times::Float(&nan), &starts).unwrap_err();
        assert!(error.contains("fix 1 has no valid time"), "{error}");
        let back = Times::Int(&[5, 4]);
        let error = check(&two, &two, back, &starts).unwrap_err();
        assert!(error.contains("fix 1 is earlier"), "{error}");
        assert_eq!(check(&two, &two, back, &[true, true]), Ok(()));
    }
}
