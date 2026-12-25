//! Track interpolation: the cells a moving thing passes through between its fixes.
//!
//! Consecutive fixes of a track are joined by the great circle between them, traveled at
//! constant speed. The path is sampled every `step` meters, and where two neighboring
//! samples lie in different cells the change is located by bisection to 1/256 of a step;
//! every midpoint tried counts as a sample too, so a cell the path only clips between two
//! samples shows up if one of them lands in it. The result is one [`Visit`] per stay of the
//! track in a cell, joined across the fixes inside the cell.

use std::sync::Arc;

use rayon::prelude::*;

use crate::columnar::{ArrowDataType, ColumnArray, ColumnField, ColumnSchema, RecordBatch};
use crate::error::{DggsStreamError, Result};
use crate::fixes::check_fixes;
pub use crate::fixes::{Fixes, TimeColumn, Times};
use crate::grid::GridKind;
use crate::stays::EARTH_RADIUS_M;

/// A cell change is located to within this fraction of the sample step.
const REFINE: f64 = 1.0 / 256.0;

/// The most samples one segment may take: beyond this, fractions of the segment are no
/// longer distinct in `f64`.
const MAX_SEGMENT_SAMPLES: f64 = (1u64 << 52) as f64;

/// Fewer segments than this are walked on the calling thread.
const PARALLEL_MIN_SEGMENTS: usize = 64;

/// How [`track_visits`] walks a track.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TrackParams {
    pub grid: GridKind,
    pub resolution: u8,
    /// Fixes further apart in time than this, in the times' units, are not joined.
    pub max_gap: Option<f64>,
    /// Sample spacing along the path in meters; [`default_step`] when `None`.
    pub step: Option<f64>,
}

/// A position on a track: `fraction` of the way in time (and distance) from fix `fix` to
/// the next one.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TrackPosition {
    pub fix: usize,
    pub fraction: f64,
}

impl TrackPosition {
    /// The time here, as an integer rounded to the nearest tick (to even on a tie), or
    /// `None` for float times.
    pub fn tick(&self, time: Times<'_>) -> Option<i64> {
        let Times::Int(t) = time else {
            return None;
        };
        if self.fraction == 0.0 {
            return Some(t[self.fix]);
        }
        let next = t[self.fix + 1];
        if self.fraction == 1.0 {
            return Some(next);
        }
        let dt = (i128::from(next) - i128::from(t[self.fix])) as f64;
        let offset = (self.fraction * dt).round_ties_even() as i128;
        Some((i128::from(t[self.fix]) + offset).min(i128::from(next)) as i64)
    }

    /// The time here as a float.
    pub fn time(&self, time: Times<'_>) -> f64 {
        match time {
            Times::Int(t) => t[self.fix] as f64 + self.offset(time),
            Times::Float(t) => t[self.fix] + self.offset(time),
        }
    }

    /// The time since fix `fix`.
    fn offset(&self, time: Times<'_>) -> f64 {
        if self.fraction == 0.0 {
            return 0.0;
        }
        let (a, b) = (self.fix, self.fix + 1);
        self.fraction
            * match time {
                Times::Int(t) => (i128::from(t[b]) - i128::from(t[a])) as f64,
                Times::Float(t) => t[b] - t[a],
            }
    }

    /// The time from `earlier` to here, without the rounding of either time to a float.
    pub fn since(&self, earlier: &Self, time: Times<'_>) -> f64 {
        let base = match time {
            Times::Int(t) => (i128::from(t[self.fix]) - i128::from(t[earlier.fix])) as f64,
            Times::Float(t) => t[self.fix] - t[earlier.fix],
        };
        base + (self.offset(time) - earlier.offset(time))
    }
}

/// One stay of a track in a cell.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Visit {
    pub cell: u64,
    pub enter: TrackPosition,
    pub exit: TrackPosition,
    /// Meters along the path inside the cell.
    pub distance_m: f64,
    /// The visit began by crossing into the cell, not at the track's first fix.
    pub entered: bool,
    /// The visit ended by crossing out of the cell, not at the track's last fix.
    pub exited: bool,
}

impl Visit {
    /// The time in the cell, in the times' unit; with `ticks`, between the whole ticks
    /// [`TrackPosition::tick`] gives.
    pub fn duration(&self, time: Times<'_>, ticks: bool) -> f64 {
        match (ticks, self.enter.tick(time), self.exit.tick(time)) {
            (true, Some(enter), Some(exit)) => (i128::from(exit) - i128::from(enter)) as f64,
            _ => self.exit.since(&self.enter, time),
        }
    }
}

/// The columns [`visits_schema`] describes, for the visits of [`track_visits`] over fixes
/// with `time`. With `ticks`, integer times are a clock's ticks: `enter` and `exit` are
/// rounded to whole ones, and `duration` is their difference. Otherwise they are floats.
pub fn visits_batch(
    grid: GridKind,
    visits: &[Visit],
    time: Times<'_>,
    ticks: bool,
) -> Result<RecordBatch> {
    let ticks = ticks && matches!(time, Times::Int(_));
    let floats = |f: &dyn Fn(&Visit) -> f64| ColumnArray::Float64 {
        values: visits.iter().map(f).collect(),
        validity: None,
    };
    let flags = |f: fn(&Visit) -> bool| ColumnArray::Boolean {
        values: visits.iter().map(f).collect(),
        validity: None,
    };
    let uints = |f: fn(&Visit) -> u64| ColumnArray::UInt64 {
        values: visits.iter().map(f).collect(),
        validity: None,
    };
    let times = |at: fn(&Visit) -> TrackPosition| {
        if ticks {
            ColumnArray::Int64 {
                values: visits
                    .iter()
                    .map(|v| at(v).tick(time).unwrap_or_default())
                    .collect(),
                validity: None,
            }
        } else {
            floats(&|v| at(v).time(time))
        }
    };
    RecordBatch::try_new(
        visits_schema(grid, ticks),
        vec![
            uints(|v| v.enter.fix as u64),
            uints(|v| v.cell),
            times(|v| v.enter),
            times(|v| v.exit),
            floats(&|v| v.duration(time, ticks)),
            floats(&|v| v.distance_m),
            flags(|v| v.entered),
            flags(|v| v.exited),
        ],
    )
}

/// The schema of [`visits_batch`]: `fix` (UInt64, the row of the fix the visit starts at
/// or after), the grid's index column (UInt64), `enter` and `exit` (Int64 with `ticks`,
/// else Float64), `duration` (Float64, in the times' unit), `distance` (Float64, meters),
/// `entered` and `exited` (Boolean).
pub fn visits_schema(grid: GridKind, ticks: bool) -> Arc<ColumnSchema> {
    let time = if ticks {
        ArrowDataType::Int64
    } else {
        ArrowDataType::Float64
    };
    Arc::new(ColumnSchema::new(vec![
        ColumnField::new("fix", ArrowDataType::UInt64, false),
        ColumnField::new(grid.index_column_name(), ArrowDataType::UInt64, false),
        ColumnField::new("enter", time, false),
        ColumnField::new("exit", time, false),
        ColumnField::new("duration", ArrowDataType::Float64, false),
        ColumnField::new("distance", ArrowDataType::Float64, false),
        ColumnField::new("entered", ArrowDataType::Boolean, false),
        ColumnField::new("exited", ArrowDataType::Boolean, false),
    ]))
}

/// The default sample spacing at `resolution`, in meters: a sixteenth of the side of a
/// square with the area of a mean cell.
pub fn default_step(grid: GridKind, resolution: u8) -> f64 {
    let r = f64::from(resolution);
    let cells = match grid {
        GridKind::H3 => 2.0 + 120.0 * 7f64.powf(r),
        GridKind::A5 if resolution == 0 => 12.0,
        GridKind::A5 => 60.0 * 4f64.powf(r - 1.0),
        GridKind::S2 => 6.0 * 4f64.powf(r),
        GridKind::Healpix => 12.0 * 4f64.powf(r),
    };
    (4.0 * std::f64::consts::PI * EARTH_RADIUS_M * EARTH_RADIUS_M / cells).sqrt() / 16.0
}

type V3 = [f64; 3];

/// The great circle between two fixes.
struct Segment {
    a: V3,
    b: V3,
    angle: f64,
}

impl Segment {
    fn new(a: V3, b: V3) -> Self {
        let c = [
            a[1] * b[2] - a[2] * b[1],
            a[2] * b[0] - a[0] * b[2],
            a[0] * b[1] - a[1] * b[0],
        ];
        let cross = (c[0] * c[0] + c[1] * c[1] + c[2] * c[2]).sqrt();
        let dot = a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
        Self {
            a,
            b,
            angle: cross.atan2(dot),
        }
    }

    /// The (lat, lon) in degrees at fraction `f` of the way along.
    fn at(&self, f: f64) -> (f64, f64) {
        let Self { a, b, angle } = *self;
        let mix = |wa: f64, wb: f64| -> V3 { std::array::from_fn(|k| wa * a[k] + wb * b[k]) };
        let p = if angle > std::f64::consts::PI - 1e-7 {
            // Antipodal fixes: every direction is as short, so take a fixed one.
            let r: V3 = if a[2].abs() < 0.9 {
                [0.0, 0.0, 1.0]
            } else {
                [1.0, 0.0, 0.0]
            };
            let u = [
                a[1] * r[2] - a[2] * r[1],
                a[2] * r[0] - a[0] * r[2],
                a[0] * r[1] - a[1] * r[0],
            ];
            let norm = (u[0] * u[0] + u[1] * u[1] + u[2] * u[2]).sqrt();
            let (s, c) = (f * std::f64::consts::PI).sin_cos();
            std::array::from_fn(|k| c * a[k] + s * u[k] / norm)
        } else if angle < 1e-7 {
            mix(1.0 - f, f)
        } else {
            let sin = angle.sin();
            mix(((1.0 - f) * angle).sin() / sin, (f * angle).sin() / sin)
        };
        (
            p[2].atan2(p[0].hypot(p[1])).to_degrees(),
            p[1].atan2(p[0]).to_degrees(),
        )
    }
}

/// A run of samples in one cell: where the path enters and leaves it, as fractions of
/// the segment.
#[derive(Clone, Copy)]
struct Run {
    cell: u64,
    start: f64,
    end: f64,
}

/// Collects samples in order along a segment into runs.
struct Walk<'a> {
    segment: &'a Segment,
    grid: GridKind,
    res: u8,
    /// Changes of cell closer together than this fraction are not split further.
    tolerance: f64,
    runs: Vec<Run>,
    last: f64,
}

impl Walk<'_> {
    fn cell(&self, f: f64) -> Result<u64> {
        let (lat, lon) = self.segment.at(f);
        self.grid.cell_at(lat, lon, self.res).ok_or_else(|| {
            DggsStreamError::InvalidParameter("tracks: a sample position has no cell".into())
        })
    }

    /// The next sample in order: a new run starts halfway from the last sample.
    fn sample(&mut self, f: f64, cell: u64) {
        match self.runs.last_mut() {
            Some(run) if run.cell == cell => run.end = f,
            Some(run) => {
                let boundary = 0.5 * (self.last + f);
                run.end = boundary;
                self.runs.push(Run {
                    cell,
                    start: boundary,
                    end: f,
                });
            }
            None => self.runs.push(Run {
                cell,
                start: f,
                end: f,
            }),
        }
        self.last = f;
    }

    /// Add the samples strictly between `lo` and `hi`, whose cells differ, that bisection
    /// tries.
    fn refine(&mut self, (lo, c_lo): (f64, u64), (hi, c_hi): (f64, u64)) -> Result<()> {
        let mid = 0.5 * (lo + hi);
        if hi - lo <= self.tolerance || mid <= lo || mid >= hi {
            return Ok(());
        }
        let c_mid = self.cell(mid)?;
        if c_lo != c_mid {
            self.refine((lo, c_lo), (mid, c_mid))?;
        }
        self.sample(mid, c_mid);
        if c_mid != c_hi {
            self.refine((mid, c_mid), (hi, c_hi))?;
        }
        Ok(())
    }
}

/// The cells along `segment` in order.
fn segment_runs(segment: &Segment, params: &TrackParams, step: f64) -> Result<Vec<Run>> {
    let length = segment.angle * EARTH_RADIUS_M;
    let samples = (length / step).ceil().max(1.0);
    if samples.is_nan() || samples > MAX_SEGMENT_SAMPLES {
        return Err(DggsStreamError::InvalidParameter(format!(
            "step {step:?} m is too small for this track: a segment would need {samples:.3e} \
             samples (at most {MAX_SEGMENT_SAMPLES:.3e})"
        )));
    }
    let mut walk = Walk {
        segment,
        grid: params.grid,
        res: params.resolution,
        tolerance: step * REFINE / length,
        runs: Vec::new(),
        last: 0.0,
    };
    let mut from = (0.0, walk.cell(0.0)?);
    walk.sample(from.0, from.1);
    let n = samples as u64;
    for k in 1..=n {
        let f = if k == n { 1.0 } else { k as f64 / samples };
        let to = (f, walk.cell(f)?);
        if to.1 != from.1 {
            walk.refine(from, to)?;
        }
        walk.sample(to.0, to.1);
        from = to;
    }
    Ok(walk.runs)
}

/// The visits of every track, in track and time order. Fixes are laid out track after
/// track, each in time order; `track_start[i]` is true where a track begins (row 0 always
/// does). A fix joined to no other (a track of one fix, or one cut off by
/// [`TrackParams::max_gap`]) has no visits.
///
/// For a stream, keep each track's last fix and pass it again with the next ones: the
/// visits of every call add up to those of the whole track, with a visit that spans the
/// repeated fix in two pieces whose `entered` and `exited` are false there.
pub fn track_visits(
    lon: &[f64],
    lat: &[f64],
    time: Times<'_>,
    track_start: &[bool],
    params: &TrackParams,
) -> Result<Vec<Visit>> {
    check_fixes("tracks", lon, lat, time, track_start)?;
    let invalid = |message: String| Err(DggsStreamError::InvalidParameter(message));
    let (grid, res) = (params.grid, params.resolution);
    if res > grid.max_resolution() {
        return invalid(format!(
            "resolution {res} is outside {}'s range 0..={}",
            grid.label(),
            grid.max_resolution()
        ));
    }
    let step = params.step.unwrap_or_else(|| default_step(grid, res));
    if !(step.is_finite() && step > 0.0) {
        return invalid(format!(
            "step must be a positive number of meters, got {step}"
        ));
    }
    if let Some(gap) = params.max_gap.filter(|g| g.is_nan() || *g < 0.0) {
        return invalid(format!("max_gap must be non-negative, got {gap}"));
    }
    // The first fix of each segment.
    let firsts: Vec<usize> = (0..lon.len().saturating_sub(1))
        .filter(|&i| {
            !track_start[i + 1] && params.max_gap.is_none_or(|gap| time.within(i, i + 1, gap))
        })
        .collect();
    let unit = |i: usize| {
        let (lam, phi) = (lon[i].to_radians(), lat[i].to_radians());
        [phi.cos() * lam.cos(), phi.cos() * lam.sin(), phi.sin()]
    };
    let walk = |&fix: &usize| {
        let segment = Segment::new(unit(fix), unit(fix + 1));
        segment_runs(&segment, params, step).map(|runs| (segment.angle * EARTH_RADIUS_M, runs))
    };
    let parallel = firsts.len() >= PARALLEL_MIN_SEGMENTS && rayon::current_thread_index().is_none();
    let walked: Vec<(f64, Vec<Run>)> = if parallel {
        firsts.par_iter().map(walk).collect::<Result<_>>()?
    } else {
        firsts.iter().map(walk).collect::<Result<_>>()?
    };

    let mut visits: Vec<Visit> = Vec::new();
    let mut previous = None;
    for (&fix, (length, runs)) in firsts.iter().zip(&walked) {
        for (k, run) in runs.iter().enumerate() {
            let exit = TrackPosition {
                fix,
                fraction: run.end,
            };
            let distance_m = (run.end - run.start) * length;
            // A segment that starts at the fix the last one ended at, in the same cell,
            // continues its visit.
            if k == 0 && previous == fix.checked_sub(1) && previous.is_some() {
                if let Some(visit) = visits.last_mut().filter(|v| v.cell == run.cell) {
                    visit.exit = exit;
                    visit.exited = run.end < 1.0;
                    visit.distance_m += distance_m;
                    continue;
                }
            }
            visits.push(Visit {
                cell: run.cell,
                enter: TrackPosition {
                    fix,
                    fraction: run.start,
                },
                exit,
                distance_m,
                entered: run.start > 0.0,
                exited: run.end < 1.0,
            });
        }
        previous = Some(fix);
    }
    Ok(visits)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(resolution: u8) -> TrackParams {
        TrackParams {
            grid: GridKind::H3,
            resolution,
            max_gap: None,
            step: None,
        }
    }

    fn starts(n: usize) -> Vec<bool> {
        (0..n).map(|i| i == 0).collect()
    }

    #[test]
    fn a_path_is_covered_without_gaps_on_every_grid() {
        let (lon, lat) = ([179.9, -179.8, -179.7], [10.0, 10.1, 10.1]);
        let time = [0i64, 1000, 1900];
        for (grid, res) in [
            (GridKind::H3, 7),
            (GridKind::A5, 11),
            (GridKind::S2, 12),
            (GridKind::Healpix, 12),
        ] {
            let p = TrackParams {
                grid,
                ..params(res)
            };
            let t = Times::Int(&time);
            let visits = track_visits(&lon, &lat, t, &starts(3), &p).unwrap();
            assert!(visits.len() > 5, "{grid:?}: {}", visits.len());
            assert_eq!(visits[0].enter.tick(t), Some(0));
            assert_eq!(visits.last().unwrap().exit.tick(t), Some(1900));
            assert!(!visits[0].entered && !visits.last().unwrap().exited);
            let mut total = 0.0;
            for w in visits.windows(2) {
                assert!(w[0].exited && w[1].entered, "{grid:?}");
                assert_eq!(w[0].exit, w[1].enter);
                assert_ne!(w[0].cell, w[1].cell);
            }
            for v in &visits {
                total += v.exit.since(&v.enter, t);
            }
            assert!((total - 1900.0).abs() < 1e-6, "{grid:?}: {total}");
        }
    }

    #[test]
    fn a_visit_spans_the_fixes_inside_its_cell() {
        let (lon, lat) = ([8.5, 8.5001, 8.5], [47.3, 47.3, 47.3001]);
        let time = [1.5, 2.5, 4.0];
        let t = Times::Float(&time);
        let visits = track_visits(&lon, &lat, t, &starts(3), &params(5)).unwrap();
        assert_eq!(visits.len(), 1);
        let v = visits[0];
        assert_eq!((v.enter.time(t), v.exit.time(t)), (1.5, 4.0));
        assert_eq!(v.exit.since(&v.enter, t), 2.5);
        assert!(!v.entered && !v.exited);
        assert_eq!(v.enter.tick(t), None);
        // Cut by the gap and by a new track.
        let gap = TrackParams {
            max_gap: Some(1.0),
            ..params(5)
        };
        assert_eq!(
            track_visits(&lon, &lat, t, &starts(3), &gap).unwrap()[0]
                .exit
                .time(t),
            2.5
        );
        let two = track_visits(&lon, &lat, t, &[true, true, false], &params(5)).unwrap();
        assert_eq!((two.len(), two[0].enter.fix), (1, 1));
        assert!(track_visits(
            &lon[..1],
            &lat[..1],
            Times::Float(&time[..1]),
            &[true],
            &gap
        )
        .unwrap()
        .is_empty());
        assert!(track_visits(&[], &[], Times::Float(&[]), &[], &gap)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn bad_parameters_are_refused() {
        let (lon, lat, time) = ([8.5, 8.52], [47.3, 47.3], [0i64, 10]);
        let run = |p: TrackParams| {
            track_visits(&lon, &lat, Times::Int(&time), &starts(2), &p)
                .unwrap_err()
                .to_string()
        };
        let tiny = TrackParams {
            step: Some(1e-20),
            ..params(8)
        };
        assert!(run(tiny).contains("too small"));
        for step in [0.0, -1.0, f64::NAN] {
            assert!(run(TrackParams {
                step: Some(step),
                ..params(8)
            })
            .contains("step"));
        }
        assert!(run(TrackParams {
            max_gap: Some(-1.0),
            ..params(8)
        })
        .contains("max_gap"));
        assert!(run(params(16)).contains("outside"));
        let back = track_visits(&lon, &lat, Times::Int(&[5, 1]), &starts(2), &params(8));
        assert!(back.unwrap_err().to_string().contains("earlier"));
    }

    #[test]
    fn times_between_fixes_round_to_the_nearest_tick() {
        let time = [10, 20, 23];
        let t = Times::Int(&time);
        let at = |fix: usize, fraction: f64| TrackPosition { fix, fraction };
        for (position, tick, float) in [
            (at(0, 0.0), 10, 10.0),
            (at(0, 0.24), 12, 12.4),
            // A tie goes to the even offset from the fix.
            (at(0, 0.25), 12, 12.5),
            (at(0, 0.75), 18, 17.5),
            (at(0, 1.0), 20, 20.0),
            (at(1, 0.5), 22, 21.5),
            (at(1, 1.0), 23, 23.0),
        ] {
            assert_eq!(position.tick(t), Some(tick), "{position:?}");
            assert_eq!(position.time(t), float, "{position:?}");
        }
        assert_eq!(at(1, 0.5).since(&at(0, 0.5), t), 6.5);
        // Fixes further apart than an Int64 holds.
        let ends = [i64::MIN, i64::MAX];
        let t = Times::Int(&ends);
        assert_eq!(at(0, 0.5).tick(t), Some(0));
        assert_eq!(
            at(0, 1.0 - f64::EPSILON / 2.0).tick(t),
            Some(i64::MAX - 2047)
        );
        let floats = [1.0, 2.0];
        assert_eq!(at(0, 0.25).time(Times::Float(&floats)), 1.25);
    }

    #[test]
    fn antipodal_fixes_are_joined_by_half_a_great_circle() {
        let dot = |a: V3, b: V3| a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
        let unit = |(lat, lon): (f64, f64)| -> V3 {
            let (lat, lon) = (lat.to_radians(), lon.to_radians());
            [lat.cos() * lon.cos(), lat.cos() * lon.sin(), lat.sin()]
        };
        // At the equator, in between, and at a pole.
        for (lat, lon) in [(0.0, 20.0), (35.0, -70.0), (80.0, 10.0), (90.0, 0.0)] {
            let a = unit((lat, lon));
            let segment = Segment::new(a, a.map(|v| -v));
            assert!((segment.angle - std::f64::consts::PI).abs() < 1e-12);
            let middle = unit(segment.at(0.5));
            for k in 0..=16 {
                let f = f64::from(k) / 16.0;
                let p = unit(segment.at(f));
                let (sin, cos) = (f * std::f64::consts::PI).sin_cos();
                // On the circle through the fix and the middle, `f` of the way along.
                assert!((dot(p, a) - cos).abs() < 1e-12, "{lat} {f}");
                assert!((dot(p, middle) - sin).abs() < 1e-12, "{lat} {f}");
            }
        }
        let t = Times::Int(&[0, 1000]);
        let visits =
            track_visits(&[20.0, -160.0], &[35.0, -35.0], t, &starts(2), &params(1)).unwrap();
        let length: f64 = visits.iter().map(|v| v.distance_m).sum();
        assert!((length / (std::f64::consts::PI * EARTH_RADIUS_M) - 1.0).abs() < 1e-9);
        assert_eq!(visits[visits.len() - 1].exit.tick(t), Some(1000));
    }

    #[test]
    fn visits_begin_and_end_where_the_path_crosses_the_cell() {
        let (lon, lat) = ([8.0, 9.0], [47.0, 47.6]);
        let time = [0.0, 1.0];
        for (grid, res) in [
            (GridKind::H3, 7),
            (GridKind::A5, 11),
            (GridKind::S2, 12),
            (GridKind::Healpix, 12),
        ] {
            let p = TrackParams {
                grid,
                ..params(res)
            };
            // The default step is a sixteenth of the side of a cell.
            let step = default_step(grid, res);
            let side = grid.area_m2(res).sqrt();
            assert!((step * 16.0 / side - 1.0).abs() < 0.2, "{grid:?}: {step}");
            let visits = track_visits(&lon, &lat, Times::Float(&time), &starts(2), &p).unwrap();
            let unit = |i: usize| {
                let (lon, lat) = (lon[i].to_radians(), lat[i].to_radians());
                [lat.cos() * lon.cos(), lat.cos() * lon.sin(), lat.sin()]
            };
            let segment = Segment::new(unit(0), unit(1));
            let length = segment.angle * EARTH_RADIUS_M;
            let slack = step * REFINE / length;
            for v in &visits {
                let (enter, exit) = (v.enter.fraction, v.exit.fraction);
                assert!((v.distance_m - (exit - enter) * length).abs() < 1e-6);
                // A crossing is found to within a 256th of a step.
                for f in [enter + slack, exit - slack] {
                    if (enter..=exit).contains(&f) {
                        let (lat, lon) = segment.at(f);
                        assert_eq!(grid.cell_at(lat, lon, res), Some(v.cell), "{grid:?} {f}");
                    }
                }
            }
        }
        assert!(default_step(GridKind::A5, 0) > default_step(GridKind::A5, 1));
    }
}
