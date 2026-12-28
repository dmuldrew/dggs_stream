//! Track functions in SQL: the aggregates `track_cells` and `stay_points`.
//!
//! Both read the position fixes of a group, in any order, as one track:
//!
//! - `track_cells(lon, lat, time, resolution [, grid [, max_gap [, step]]])`: the cells the
//!   track passes through between its fixes (see [`dggs_stream_core::tracks`]), as a list
//!   of `STRUCT(cell, enter, exit, duration, distance, entered, exited)` in time order;
//! - `stay_points(lon, lat, time, radius, min_duration [, max_gap])`: where the track
//!   stopped (see [`dggs_stream_core::stays`]), as a list of `STRUCT(arrive, depart,
//!   duration, fixes, lon, lat)`.
//!
//! `time` is a TIMESTAMP, a TIMESTAMP WITH TIME ZONE or a DOUBLE in any unit; `max_gap`,
//! `min_duration` and `duration` are in seconds for timestamps, else in that unit.
//!
//! ```sql
//! SELECT vessel, UNNEST(track_cells(lon, lat, ts, 7), recursive := true)
//! FROM pings GROUP BY vessel;
//! ```
//!
//! A fix with a NULL or non-finite coordinate or time, or a latitude outside [-90, 90],
//! is skipped. The other arguments are one value per group.

use crate::error::{DggsStreamError, Result};
use crate::ffi::duckdb_c::*;
use crate::functions::partition_functions::put;
use crate::functions::row_aggregate::{
    append_structs, register, Column, Overload, ResultType, RowState,
};
use crate::grid::GridKind;
use dggs_stream_core::fixes::{seconds_to_ticks, Fixes, TimeColumn, Times};
use dggs_stream_core::stays::{find_stays, stay_centers, StayParams};
use dggs_stream_core::tracks::{track_visits, TrackParams};

/// DuckDB timestamps count microseconds.
const TICK_DECIMALS: u32 = 6;

fn invalid(message: String) -> DggsStreamError {
    DggsStreamError::InvalidParameter(message)
}

/// What a group's rows are read as besides their fixes.
trait TrackQuery: Copy + PartialEq {
    const NAME: &'static str;
    /// Read the arguments after `time`; `ticks` for timestamps.
    ///
    /// # Safety
    /// As for [`RowState::read`].
    unsafe fn read(columns: &[Column], row: usize, ticks: bool) -> Result<Self>;
    /// Write the group's list.
    ///
    /// # Safety
    /// As for [`RowState::write`].
    unsafe fn write(&self, fixes: &Fixes, result: duckdb_vector, row: idx_t) -> Result<()>;
}

/// One fix; the time is a tick count's bits when the state's `TICKS`, else a float's.
#[derive(Clone, Copy)]
struct Fix {
    lon: f64,
    lat: f64,
    time: u64,
}

/// A group's fixes and its other arguments.
#[derive(Clone)]
struct TrackState<Q, const TICKS: bool> {
    fixes: Vec<Fix>,
    query: Q,
}

/// An optional DOUBLE argument.
///
/// # Safety
/// As for [`RowState::read`].
unsafe fn optional(columns: &[Column], k: usize, row: usize) -> Option<f64> {
    // SAFETY: caller contract.
    unsafe {
        let column = columns.get(k).filter(|c| c.valid(row))?;
        Some(column.get(row))
    }
}

/// An optional `max_gap` argument, in the times' unit.
///
/// # Safety
/// As for [`RowState::read`].
unsafe fn read_gap(columns: &[Column], k: usize, row: usize, ticks: bool) -> Result<Option<f64>> {
    // SAFETY: caller contract.
    let gap = unsafe { optional(columns, k, row) };
    match gap {
        Some(gap) if gap.is_nan() || gap < 0.0 => {
            Err(invalid(format!("max_gap must be non-negative, got {gap}")))
        }
        Some(gap) if ticks => Ok(Some(seconds_to_ticks(gap, TICK_DECIMALS, false))),
        gap => Ok(gap),
    }
}

impl<Q: TrackQuery, const TICKS: bool> RowState for TrackState<Q, TICKS> {
    unsafe fn read(columns: &[Column], row: usize) -> Result<Option<Self>> {
        // SAFETY: caller contract: DOUBLE lon and lat, then a DOUBLE or a timestamp's
        // BIGINT, both read as 8 bytes.
        unsafe {
            if !columns[..3].iter().all(|c| c.valid(row)) {
                return Ok(None);
            }
            let fix = Fix {
                lon: columns[0].get(row),
                lat: columns[1].get(row),
                time: columns[2].get(row),
            };
            Ok(Some(Self {
                query: Q::read(columns, row, TICKS)?,
                fixes: vec![fix],
            }))
        }
    }

    fn merge(&mut self, other: Self) -> Result<()> {
        if self.query != other.query {
            return Err(invalid(format!(
                "{}: the arguments after time must be the same for every row of a group",
                Q::NAME
            )));
        }
        self.fixes.extend(other.fixes);
        Ok(())
    }

    unsafe fn write(&self, result: duckdb_vector, row: idx_t) -> Result<()> {
        let mut fixes = self.fixes.clone();
        // Fixes at one time are taken in the order of their position, since a group's rows
        // have none.
        fixes.sort_by(|a, b| a.lon.total_cmp(&b.lon).then(a.lat.total_cmp(&b.lat)));
        let lon: Vec<f64> = fixes.iter().map(|f| f.lon).collect();
        let lat: Vec<f64> = fixes.iter().map(|f| f.lat).collect();
        let time = if TICKS {
            TimeColumn::Int(fixes.iter().map(|f| f.time as i64).collect())
        } else {
            TimeColumn::Float(fixes.iter().map(|f| f64::from_bits(f.time)).collect())
        };
        // DuckDB's infinite timestamps have no place on a track.
        let usable = |i: usize| match &time {
            TimeColumn::Int(t) => t[i].unsigned_abs() != i64::MAX as u64,
            TimeColumn::Float(_) => true,
        };
        let sorted = Fixes::sorted(&lon, &lat, time.as_times(), |_| (), usable)?;
        // SAFETY: caller contract.
        unsafe { self.query.write(&sorted, result, row) }
    }
}

/// Write a time: a timestamp's ticks or a float.
///
/// # Safety
/// `v` must be a live vector of 8-byte values, typed as the time, with capacity above
/// `row`.
unsafe fn put_time(v: duckdb_vector, row: usize, time: Times<'_>, i: usize) {
    // SAFETY: caller contract.
    unsafe {
        match time {
            Times::Int(t) => put(v, row, t[i]),
            Times::Float(t) => put(v, row, t[i]),
        }
    }
}

/// Seconds per time unit: a tick's length, or 1 for float times.
fn unit(time: Times<'_>) -> f64 {
    match time {
        Times::Int(_) => 1e-6,
        Times::Float(_) => 1.0,
    }
}

impl TrackQuery for TrackParams {
    const NAME: &'static str = "track_cells";

    unsafe fn read(columns: &[Column], row: usize, ticks: bool) -> Result<Self> {
        // SAFETY: caller contract: BIGINT resolution, VARCHAR grid, DOUBLE max_gap and
        // step.
        unsafe {
            let grid = match columns.get(4) {
                Some(c) if c.valid(row) => {
                    let name = c.str(row);
                    GridKind::parse(name).ok_or_else(|| {
                        invalid(format!(
                            "unknown grid '{name}': expected 'h3', 'a5', 's2' or 'healpix'"
                        ))
                    })?
                }
                _ => GridKind::H3,
            };
            if !columns[3].valid(row) {
                return Err(invalid("resolution is NULL".into()));
            }
            let r: i64 = columns[3].get(row);
            let max = grid.max_resolution();
            if !(0..=i64::from(max)).contains(&r) {
                return Err(invalid(format!(
                    "resolution {r} is outside {}'s range 0..={max}",
                    grid.label()
                )));
            }
            Ok(Self {
                grid,
                resolution: r as u8,
                max_gap: read_gap(columns, 5, row, ticks)?,
                step: optional(columns, 6, row),
            })
        }
    }

    unsafe fn write(&self, fixes: &Fixes, result: duckdb_vector, row: idx_t) -> Result<()> {
        let time = fixes.time.as_times();
        let visits = track_visits(&fixes.lon, &fixes.lat, time, &fixes.track_start, self)?;
        // SAFETY: `result` is a list of `visit_fields` structs (caller contract), and every
        // row written is below the size it was grown to.
        unsafe {
            let (c, start) = append_structs(result, row, visits.len(), 7)?;
            for (k, visit) in visits.iter().enumerate() {
                let k = start + k;
                put(c[0], k, visit.cell);
                for (column, at) in [(c[1], visit.enter), (c[2], visit.exit)] {
                    match at.tick(time) {
                        Some(tick) => put(column, k, tick),
                        None => put(column, k, at.time(time)),
                    }
                }
                put(c[3], k, visit.duration(time, true) * unit(time));
                put(c[4], k, visit.distance_m);
                put(c[5], k, visit.entered);
                put(c[6], k, visit.exited);
            }
        }
        Ok(())
    }
}

fn visit_fields(time: duckdb_type) -> [(&'static str, duckdb_type); 7] {
    [
        ("cell", DuckDBType::UBigInt),
        ("enter", time),
        ("exit", time),
        ("duration", DuckDBType::Double),
        ("distance", DuckDBType::Double),
        ("entered", DuckDBType::Boolean),
        ("exited", DuckDBType::Boolean),
    ]
}

impl TrackQuery for StayParams {
    const NAME: &'static str = "stay_points";

    unsafe fn read(columns: &[Column], row: usize, ticks: bool) -> Result<Self> {
        // SAFETY: caller contract: DOUBLE radius, min_duration and max_gap.
        unsafe {
            let required = |k: usize, name: &str| match optional(columns, k, row) {
                Some(v) if v.is_finite() && v >= 0.0 => Ok(v),
                Some(v) => Err(invalid(format!("{name} must be non-negative, got {v}"))),
                None => Err(invalid(format!("{name} is NULL"))),
            };
            let min_duration = required(4, "min_duration")?;
            Ok(Self {
                radius_m: required(3, "radius")?,
                min_duration: if ticks {
                    seconds_to_ticks(min_duration, TICK_DECIMALS, true)
                } else {
                    min_duration
                },
                max_gap: read_gap(columns, 5, row, ticks)?,
            })
        }
    }

    unsafe fn write(&self, fixes: &Fixes, result: duckdb_vector, row: idx_t) -> Result<()> {
        let time = fixes.time.as_times();
        let (lon, lat) = (&fixes.lon, &fixes.lat);
        let stays = find_stays(lon, lat, time, &fixes.track_start, *self, false)?;
        let centers = stay_centers(lon, lat, &stays.ranges)?;
        // SAFETY: `result` is a list of `stay_fields` structs (caller contract), and every
        // row written is below the size it was grown to.
        unsafe {
            let (c, start) = append_structs(result, row, stays.ranges.len(), 6)?;
            for (k, (&(first, last), center)) in stays.ranges.iter().zip(&centers).enumerate() {
                let k = start + k;
                put_time(c[0], k, time, first);
                put_time(c[1], k, time, last);
                let length = match time {
                    Times::Int(t) => (i128::from(t[last]) - i128::from(t[first])) as f64,
                    Times::Float(t) => t[last] - t[first],
                };
                put(c[2], k, length * unit(time));
                put(c[3], k, (last - first + 1) as i64);
                put(c[4], k, center.0);
                put(c[5], k, center.1);
            }
        }
        Ok(())
    }
}

fn stay_fields(time: duckdb_type) -> [(&'static str, duckdb_type); 6] {
    [
        ("arrive", time),
        ("depart", time),
        ("duration", DuckDBType::Double),
        ("fixes", DuckDBType::BigInt),
        ("lon", DuckDBType::Double),
        ("lat", DuckDBType::Double),
    ]
}

/// The overloads of a track function for one time type: every length of `parameters` from
/// `required`.
fn overloads<Q: TrackQuery>(
    time: duckdb_type,
    parameters: &[duckdb_type],
    required: usize,
    result: &ResultType<'_>,
) -> Vec<Overload> {
    let mut all = vec![DuckDBType::Double, DuckDBType::Double, time];
    all.extend(parameters);
    (3 + required..=all.len())
        .map(|n| match time {
            DuckDBType::Double => Overload::new::<TrackState<Q, false>>(&all[..n], result),
            _ => Overload::new::<TrackState<Q, true>>(&all[..n], result),
        })
        .collect()
}

/// Register `track_cells` and `stay_points`.
///
/// # Safety
/// `con` must be a valid, open DuckDB connection.
pub unsafe fn register_track_functions(con: duckdb_connection) -> std::result::Result<(), String> {
    use DuckDBType::{BigInt, Double, Timestamp, TimestampTz, Varchar};
    let (mut tracks, mut stays) = (Vec::new(), Vec::new());
    for time in [Double, Timestamp, TimestampTz] {
        tracks.extend(overloads::<TrackParams>(
            time,
            &[BigInt, Varchar, Double, Double],
            1,
            &ResultType::StructList(&visit_fields(time)),
        ));
        stays.extend(overloads::<StayParams>(
            time,
            &[Double, Double, Double],
            2,
            &ResultType::StructList(&stay_fields(time)),
        ));
    }
    // SAFETY: forwards the caller's live connection.
    unsafe {
        register(con, "track_cells", &tracks)?;
        register(con, "stay_points", &stays)
    }
}
