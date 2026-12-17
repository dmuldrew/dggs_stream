//! `points` and `point-shares`: points from a Parquet file or NDJSON (a file, or stdin for
//! a live feed) to cells, as `points_to_cells` and `point_shares` do in Python.
//! `geometries`: polygons from a WKB column of a (Geo)Parquet file to cells, by area
//! share ([`GeometryAggregator`]).
//!
//! The input's columns are read by name (`--lon`, `--lat`, `--value`, `--weight`,
//! `--accuracy`, `--time`) and converted: coordinates, values, weights and radii to
//! Float64 (class codes stay Int64 for a categorical scan), times to epoch milliseconds.
//! A Parquet time column may be a TIMESTAMP (any unit), a DATE, or a plain number of
//! seconds; an NDJSON time is a number of seconds or an RFC 3339 string. Windows are
//! tumbling, `--window` seconds long; sliding, starting every `--slide` seconds; or
//! sessions per cell, closed by `--session-gap` seconds without a point. `window_start`
//! and `window_end` are epoch milliseconds.
//!
//! JSON Lines output is flushed after every batch, so the windows of a live feed are
//! written as they close. NDJSON input is read in batches of whatever has arrived (up to
//! [`BATCH_ROWS`] rows), so a slow feed is not held back to fill a batch.

use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::ops::Range;
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::QuantileTarget;
use dggs_stream_core::columnar::ipc::write_ipc_stream;
use dggs_stream_core::columnar::json::write_jsonl_batch;
use dggs_stream_core::columnar::{
    ArrowDataType, ColumnArray, ColumnField, ColumnSchema, RecordBatch,
};
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::points::{
    point_shares_batch, point_shares_schema, AccuracyModel, GeometryAggregator, GeometryWeight,
    PointAggregator, PointKind, PointsConfig, WindowedPointAggregator, ACCURACY_COLUMN,
    GEOMETRY_COLUMN, LAT_COLUMN, LON_COLUMN, MAX_ACCURACY_SAMPLES, TIME_COLUMN, VALUE_COLUMN,
    WEIGHT_COLUMN,
};
use dggs_stream_core::scalar_ops::try_parse_resolutions_str_for;
use dggs_stream_core::source::{
    EventTimeBatches, EventTimeWindows, PointBatches, PointOrder, DEFAULT_MAX_LATE_FRACTION,
    UNBOUNDED_LATENESS,
};
use parquet::basic::{ConvertedType, LogicalType, TimeUnit, Type as PhysicalType};
use parquet::column::reader::ColumnReader;
use parquet::file::reader::{FileReader, SerializedFileReader};
use rayon::prelude::*;
use serde::de::{DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::Deserialize;
use serde_json::Value;

use crate::StreamOutputFormat;

/// The most rows in one input batch.
pub const BATCH_ROWS: usize = 65_536;

/// Milliseconds per second: the tick of every time column.
const TICKS_PER_SECOND: i64 = 1000;

fn invalid(message: impl Into<String>) -> DggsStreamError {
    DggsStreamError::InvalidParameter(message.into())
}

fn parquet_error(e: parquet::errors::ParquetError) -> DggsStreamError {
    invalid(format!("cannot read Parquet input: {e}"))
}

/// Which subcommand: aggregate to cells, or list each point's shares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PointCommand {
    /// `points`: statistics per cell (and window).
    Cells,
    /// `point-shares`: the cells each point falls in, with its fraction in each.
    Shares,
    /// `geometries`: statistics per cell of the polygons overlapping it, by area share.
    Geometries,
}

/// The input columns, by name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputColumns {
    pub lon: String,
    pub lat: String,
    pub value: Option<String>,
    pub weight: Option<String>,
    pub accuracy: Option<String>,
    pub time: Option<String>,
    /// The WKB polygon column of `geometries` (default `geometry`).
    pub geometry: String,
}

impl Default for InputColumns {
    fn default() -> Self {
        Self {
            lon: LON_COLUMN.into(),
            lat: LAT_COLUMN.into(),
            value: None,
            weight: None,
            accuracy: None,
            time: None,
            geometry: GEOMETRY_COLUMN.into(),
        }
    }
}

/// Parsed `points` / `point-shares` arguments.
#[derive(Debug, Clone)]
pub struct Options {
    pub command: PointCommand,
    /// A Parquet or NDJSON file, or `-` for NDJSON on stdin.
    pub input: String,
    pub columns: InputColumns,
    pub config: PointsConfig,
    pub order: PointOrder,
    /// Event-time windows, in milliseconds.
    pub window: Option<EventTimeWindows>,
    /// Fail when more than this fraction of the timed points are late (windowed runs).
    pub max_late_fraction: f64,
    /// What a polygon adds to each cell (`geometries`).
    pub geometry_weight: GeometryWeight,
    pub format: StreamOutputFormat,
}

/// `inf` or `unbounded` (any case): an allowed lateness that keeps every window open until
/// the input ends.
fn is_unbounded(text: &str) -> bool {
    matches!(
        text.trim().to_ascii_lowercase().as_str(),
        "inf" | "infinity" | "unbounded"
    )
}

/// Seconds as whole milliseconds: exactly for the window (`exact`), rounded up for a
/// lateness.
fn seconds_to_ticks(flag: &str, text: &str, exact: bool) -> Result<i64> {
    let seconds: f64 = text
        .parse()
        .map_err(|_| invalid(format!("{flag} expects a number of seconds, got '{text}'")))?;
    let ticks = seconds * TICKS_PER_SECOND as f64;
    if !ticks.is_finite() || ticks.abs() > 9.0e15 {
        return Err(invalid(format!("{flag} is out of range: {text}")));
    }
    let rounded = ticks.round();
    if exact && (ticks - rounded).abs() > 1e-6 {
        return Err(invalid(format!(
            "{flag} must be a whole number of milliseconds, got {text} s"
        )));
    }
    Ok(if exact {
        rounded
    } else {
        (ticks - 1e-6).ceil()
    } as i64)
}

/// Parse the arguments after `points` or `point-shares`. Returns the options and the
/// output path, `None` for stdout.
pub fn parse_args(command: PointCommand, args: &[String]) -> Result<(Options, Option<String>)> {
    let name = match command {
        PointCommand::Cells => "points",
        PointCommand::Shares => "point-shares",
        PointCommand::Geometries => "geometries",
    };
    let mut input = None;
    let mut output = None;
    let mut grid = GridKind::H3;
    let mut resolutions = None;
    let mut columns = InputColumns::default();
    let mut kind = PointKind::Continuous;
    let mut quantiles = Vec::new();
    let mut min_count = None;
    let mut model = None;
    let mut samples = None;
    let mut max_accuracy = None;
    let mut partial = false;
    let mut budget_mb = None;
    let mut order = PointOrder::Unordered;
    let mut window = None;
    let mut slide = None;
    let mut gap = None;
    let mut lateness = None;
    let mut max_late_fraction = None;
    let mut format = StreamOutputFormat::Jsonl;
    let mut geometry_weight = None;
    let geometries = command == PointCommand::Geometries;
    let points_only = |flag: &str| -> Result<()> {
        if geometries {
            return Err(invalid(format!(
                "{flag} applies to points, not `geometries`"
            )));
        }
        Ok(())
    };
    let geometries_only = |flag: &str| -> Result<()> {
        if !geometries {
            return Err(invalid(format!("{flag} applies to `geometries`")));
        }
        Ok(())
    };
    let cells_only = |flag: &str| -> Result<()> {
        if command == PointCommand::Shares {
            return Err(invalid(format!(
                "{flag} applies to `points`, not `point-shares`"
            )));
        }
        Ok(())
    };
    let number = |flag: &str, text: &str| -> Result<f64> {
        text.parse()
            .map_err(|_| invalid(format!("{flag} expects a number, got '{text}'")))
    };
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        let mut value = || {
            iter.next()
                .ok_or_else(|| invalid(format!("missing value for {arg}")))
        };
        match arg.as_str() {
            "--grid" => {
                grid = GridKind::parse(value()?).ok_or_else(|| invalid(GridKind::EXPECTED))?
            }
            "-r" | "--resolutions" | "--resolution" => resolutions = Some(value()?.clone()),
            "--lon" => {
                points_only(arg)?;
                columns.lon = value()?.clone()
            }
            "--lat" => {
                points_only(arg)?;
                columns.lat = value()?.clone()
            }
            "--accuracy" => {
                points_only(arg)?;
                columns.accuracy = Some(value()?.clone())
            }
            "--geometry" => {
                geometries_only(arg)?;
                columns.geometry = value()?.clone()
            }
            "--weight-by" => {
                geometries_only(arg)?;
                let text = value()?;
                geometry_weight = Some(GeometryWeight::parse(text).ok_or_else(|| {
                    invalid(format!(
                        "--weight-by expects fraction, area or length, got '{text}'"
                    ))
                })?)
            }
            "--accuracy-model" => {
                points_only(arg)?;
                let text = value()?;
                model = Some(AccuracyModel::parse(text).ok_or_else(|| {
                    invalid(format!(
                        "--accuracy-model expects disk or gaussian, got '{text}'"
                    ))
                })?)
            }
            "--accuracy-samples" => {
                points_only(arg)?;
                let text = value()?;
                samples = Some(
                    text.parse::<u16>()
                        .ok()
                        .filter(|n| (1..=MAX_ACCURACY_SAMPLES).contains(n))
                        .ok_or_else(|| {
                            invalid(format!(
                                "--accuracy-samples expects 1..={MAX_ACCURACY_SAMPLES}, got '{text}'"
                            ))
                        })?,
                )
            }
            "--max-accuracy" => {
                points_only(arg)?;
                max_accuracy = Some(number(arg, value()?)?)
            }
            "--format" => {
                format = match value()?.as_str() {
                    "jsonl" | "ndjson" | "json" => StreamOutputFormat::Jsonl,
                    "ipc" => StreamOutputFormat::Ipc,
                    other => {
                        return Err(invalid(format!(
                            "--format expects jsonl or ipc, got '{other}'"
                        )))
                    }
                }
            }
            "-o" | "--output" => {
                let path = value()?;
                output = (path != "-").then(|| path.clone());
            }
            "--value" => {
                cells_only(arg)?;
                columns.value = Some(value()?.clone())
            }
            "--weight" => {
                cells_only(arg)?;
                columns.weight = Some(value()?.clone())
            }
            "--time" => {
                cells_only(arg)?;
                points_only(arg)?;
                columns.time = Some(value()?.clone())
            }
            "--kind" => {
                cells_only(arg)?;
                kind = match value()?.as_str() {
                    "continuous" => PointKind::Continuous,
                    "categorical" => PointKind::Categorical,
                    other => {
                        return Err(invalid(format!(
                            "--kind expects continuous or categorical, got '{other}'"
                        )))
                    }
                }
            }
            "--quantiles" => {
                cells_only(arg)?;
                quantiles = QuantileTarget::parse_list(value()?)?
            }
            "--min-count" => {
                cells_only(arg)?;
                min_count = Some(number(arg, value()?)?)
            }
            "--partial" => {
                cells_only(arg)?;
                partial = true
            }
            "--aggregation-budget-mb" => {
                cells_only(arg)?;
                let text = value()?;
                budget_mb = Some(
                    text.parse::<usize>()
                        .ok()
                        .filter(|&mb| mb > 0)
                        .and_then(|mb| mb.checked_mul(1024 * 1024))
                        .ok_or_else(|| {
                            invalid(format!(
                                "--aggregation-budget-mb expects a positive integer, got '{text}'"
                            ))
                        })?,
                )
            }
            "--order" => {
                cells_only(arg)?;
                points_only(arg)?;
                let text = value()?;
                order = PointOrder::parse(text).ok_or_else(|| {
                    invalid(format!(
                        "--order expects none or north_to_south, got '{text}'"
                    ))
                })?
            }
            "--window" => {
                cells_only(arg)?;
                points_only(arg)?;
                window = Some(seconds_to_ticks(arg, value()?, true)?)
            }
            "--slide" => {
                cells_only(arg)?;
                points_only(arg)?;
                slide = Some(seconds_to_ticks(arg, value()?, true)?)
            }
            "--session-gap" => {
                cells_only(arg)?;
                points_only(arg)?;
                gap = Some(seconds_to_ticks(arg, value()?, true)?)
            }
            "--allowed-lateness" => {
                cells_only(arg)?;
                points_only(arg)?;
                let text = value()?;
                lateness = Some(if is_unbounded(text) {
                    UNBOUNDED_LATENESS
                } else {
                    seconds_to_ticks(arg, text, false)?
                })
            }
            "--max-late-fraction" => {
                cells_only(arg)?;
                points_only(arg)?;
                let fraction = number(arg, value()?)?;
                if !(0.0..=1.0).contains(&fraction) {
                    return Err(invalid(format!(
                        "{arg} must be between 0 and 1, got {fraction}"
                    )));
                }
                max_late_fraction = Some(fraction)
            }
            path if (path == "-" || !path.starts_with('-')) && input.is_none() => {
                input = Some(arg.clone())
            }
            _ => return Err(invalid(format!("unexpected {name} argument {arg}"))),
        }
    }
    let input = input.ok_or_else(|| {
        invalid(if geometries {
            "geometries requires a (Geo)Parquet file".to_string()
        } else {
            format!("{name} requires a Parquet or NDJSON file, or - for NDJSON on stdin")
        })
    })?;
    if geometries && input == "-" {
        return Err(invalid(
            "geometries reads a (Geo)Parquet file, not stdin".to_string(),
        ));
    }
    let spec = resolutions.ok_or_else(|| invalid(format!("{name} requires -r/--resolutions")))?;
    let resolutions = try_parse_resolutions_str_for(grid, &spec).ok_or_else(|| {
        invalid(format!(
            "invalid resolutions '{spec}' for {} (range 0..={})",
            grid.label(),
            grid.max_resolution()
        ))
    })?;
    let mut config = PointsConfig::new(grid, resolutions);
    config.kind = kind;
    config.quantiles = quantiles;
    config.min_count = min_count;
    if let Some(model) = model {
        config.accuracy.model = model;
    }
    if let Some(samples) = samples {
        config.accuracy.samples = samples;
    }
    config.max_accuracy = max_accuracy;
    config.partial = partial;
    if let Some(bytes) = budget_mb {
        config.aggregation_budget_bytes = bytes;
    }
    if kind == PointKind::Categorical && columns.value.is_none() {
        return Err(invalid(
            "--kind categorical needs --value, the class column",
        ));
    }
    let lateness_given = lateness.is_some();
    let lateness = lateness.unwrap_or(0);
    let window =
        match (window, slide, gap) {
            (None, None, None) => {
                if lateness_given {
                    return Err(invalid(
                        "--allowed-lateness needs --window or --session-gap",
                    ));
                }
                if max_late_fraction.is_some() {
                    return Err(invalid(
                        "--max-late-fraction needs --window or --session-gap",
                    ));
                }
                None
            }
            (None, Some(_), _) => return Err(invalid("--slide needs --window")),
            (Some(_), _, Some(_)) => return Err(invalid(
                "--window and --session-gap cannot be combined: choose fixed windows or sessions",
            )),
            (Some(size), slide, None) => Some(EventTimeWindows::sliding(
                size,
                slide.unwrap_or(size),
                lateness,
            )?),
            (None, None, Some(gap)) => Some(EventTimeWindows::session(gap, lateness)?),
        };
    if window.is_some() {
        if columns.time.is_none() {
            return Err(invalid(
                "--window and --session-gap need --time, the event-time column",
            ));
        }
        if order != PointOrder::Unordered {
            return Err(invalid(
                "windows and --order cannot be combined: windows complete by time",
            ));
        }
    }
    if window.is_none() && columns.time.is_some() {
        return Err(invalid("--time needs --window or --session-gap"));
    }
    Ok((
        Options {
            command,
            input,
            columns,
            config,
            order,
            window,
            max_late_fraction: max_late_fraction.unwrap_or(DEFAULT_MAX_LATE_FRACTION),
            geometry_weight: geometry_weight.unwrap_or_default(),
            format,
        },
        output,
    ))
}

// -----------------------------------------------------------------------------------------
// Input
// -----------------------------------------------------------------------------------------

/// How an input column is converted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Target {
    /// Float64.
    Float,
    /// Int64 class codes: integers as they are, numbers rounded.
    Class,
    /// Int64 epoch milliseconds.
    Time,
    /// Binary WKB.
    Wkb,
}

/// The output column `name` and how the input column `source` converts to it.
#[derive(Debug, Clone)]
struct Wanted {
    source: String,
    name: &'static str,
    target: Target,
}

fn wanted(opts: &Options) -> Vec<Wanted> {
    let c = &opts.columns;
    let value_target = if opts.config.kind == PointKind::Categorical {
        Target::Class
    } else {
        Target::Float
    };
    let mut out = if opts.command == PointCommand::Geometries {
        vec![Wanted {
            source: c.geometry.clone(),
            name: GEOMETRY_COLUMN,
            target: Target::Wkb,
        }]
    } else {
        vec![
            Wanted {
                source: c.lon.clone(),
                name: LON_COLUMN,
                target: Target::Float,
            },
            Wanted {
                source: c.lat.clone(),
                name: LAT_COLUMN,
                target: Target::Float,
            },
        ]
    };
    let optional = [
        (&c.value, VALUE_COLUMN, value_target),
        (&c.weight, WEIGHT_COLUMN, Target::Float),
        (&c.accuracy, ACCURACY_COLUMN, Target::Float),
        (&c.time, TIME_COLUMN, Target::Time),
    ];
    for (source, name, target) in optional {
        if let Some(source) = source {
            out.push(Wanted {
                source: source.clone(),
                name,
                target,
            });
        }
    }
    out
}

/// A column being built: Float64, Int64 or Binary values with validity.
enum Builder {
    Float(Vec<f64>, Vec<bool>),
    Int(Vec<i64>, Vec<bool>),
    Bytes(Vec<Vec<u8>>, Vec<bool>),
}

impl Builder {
    fn new(target: Target, capacity: usize) -> Self {
        match target {
            Target::Float => {
                Self::Float(Vec::with_capacity(capacity), Vec::with_capacity(capacity))
            }
            Target::Class | Target::Time => {
                Self::Int(Vec::with_capacity(capacity), Vec::with_capacity(capacity))
            }
            Target::Wkb => Self::Bytes(Vec::with_capacity(capacity), Vec::with_capacity(capacity)),
        }
    }

    fn push_bytes(&mut self, value: Option<&[u8]>) {
        match self {
            Self::Bytes(values, valid) => {
                values.push(value.map(<[u8]>::to_vec).unwrap_or_default());
                valid.push(value.is_some());
            }
            _ => unreachable!("only a WKB column reads bytes"),
        }
    }

    fn push_float(&mut self, value: Option<f64>) {
        match self {
            Self::Float(values, valid) => {
                values.push(value.unwrap_or(f64::NAN));
                valid.push(value.is_some());
            }
            Self::Int(values, valid) => {
                let value = value.filter(|v| v.is_finite()).map(|v| v.round() as i64);
                values.push(value.unwrap_or(0));
                valid.push(value.is_some());
            }
            Self::Bytes(..) => unreachable!("a WKB column reads no numbers"),
        }
    }

    fn push_int(&mut self, value: Option<i64>) {
        match self {
            Self::Float(..) => self.push_float(value.map(|v| v as f64)),
            Self::Int(values, valid) => {
                values.push(value.unwrap_or(0));
                valid.push(value.is_some());
            }
            Self::Bytes(..) => unreachable!("a WKB column reads no numbers"),
        }
    }

    /// Add the values of `other`, a builder for the same target.
    fn append(&mut self, other: Self) {
        match (self, other) {
            (Self::Float(values, valid), Self::Float(more, more_valid)) => {
                values.extend(more);
                valid.extend(more_valid);
            }
            (Self::Int(values, valid), Self::Int(more, more_valid)) => {
                values.extend(more);
                valid.extend(more_valid);
            }
            (Self::Bytes(values, valid), Self::Bytes(more, more_valid)) => {
                values.extend(more);
                valid.extend(more_valid);
            }
            _ => unreachable!("builders for one column share a target"),
        }
    }

    fn finish(self) -> ColumnArray {
        let validity = |valid: Vec<bool>| (!valid.iter().all(|&v| v)).then_some(valid);
        match self {
            Self::Float(values, valid) => ColumnArray::Float64 {
                values,
                validity: validity(valid),
            },
            Self::Int(values, valid) => ColumnArray::Int64 {
                values,
                validity: validity(valid),
            },
            Self::Bytes(values, valid) => ColumnArray::Binary {
                values,
                validity: validity(valid),
            },
        }
    }
}

fn schema_of(wanted: &[Wanted]) -> Arc<ColumnSchema> {
    Arc::new(ColumnSchema::new(
        wanted
            .iter()
            .map(|w| {
                let data_type = match w.target {
                    Target::Float => ArrowDataType::Float64,
                    Target::Class | Target::Time => ArrowDataType::Int64,
                    Target::Wkb => ArrowDataType::Binary,
                };
                ColumnField::new(w.name, data_type, true)
            })
            .collect(),
    ))
}

fn batch_of(wanted: &[Wanted], builders: Vec<Builder>) -> Result<RecordBatch> {
    RecordBatch::try_new(
        schema_of(wanted),
        builders.into_iter().map(Builder::finish).collect(),
    )
}

/// Days from 1970-01-01 to the given civil date (proleptic Gregorian).
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// An RFC 3339 timestamp (`2024-05-01T12:00:00.250Z`, `2024-05-01 12:00:00+02:00`; no
/// offset means UTC) as epoch milliseconds.
pub fn parse_rfc3339_ms(text: &str) -> Option<i64> {
    let b = text.trim().as_bytes();
    let digits = |range: Range<usize>| -> Option<i64> {
        let part = b.get(range)?;
        if part.is_empty() || !part.iter().all(u8::is_ascii_digit) {
            return None;
        }
        std::str::from_utf8(part).ok()?.parse().ok()
    };
    if b.len() < 19 || b[4] != b'-' || b[7] != b'-' || !matches!(b[10], b'T' | b't' | b' ') {
        return None;
    }
    if b[13] != b':' || b[16] != b':' {
        return None;
    }
    let (year, month, day) = (digits(0..4)?, digits(5..7)?, digits(8..10)?);
    let (hour, minute, second) = (digits(11..13)?, digits(14..16)?, digits(17..19)?);
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let month_days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    if !(1..=month_days).contains(&day) || hour > 23 || minute > 59 {
        return None;
    }
    if second > 60 {
        return None;
    }
    let mut i = 19;
    let mut millis = 0;
    if b.get(i) == Some(&b'.') {
        let start = i + 1;
        let mut end = start;
        while b.get(end).is_some_and(u8::is_ascii_digit) {
            end += 1;
        }
        if end == start {
            return None;
        }
        // Milliseconds, truncating finer digits.
        let frac = &text.trim()[start..end];
        let padded: String = frac.chars().chain("00".chars()).take(3).collect();
        millis = padded.parse::<i64>().ok()?;
        i = end;
    }
    let offset_minutes = match b.get(i) {
        None => 0,
        Some(b'Z' | b'z') if i + 1 == b.len() => 0,
        Some(&sign @ (b'+' | b'-')) if b.len() == i + 6 && b[i + 3] == b':' => {
            let (hours, minutes) = (digits(i + 1..i + 3)?, digits(i + 4..i + 6)?);
            if hours > 23 || minutes > 59 {
                return None;
            }
            let minutes = hours * 60 + minutes;
            if sign == b'+' {
                minutes
            } else {
                -minutes
            }
        }
        _ => return None,
    };
    let seconds = days_from_civil(year, month, day) * 86_400 + hour * 3600 + minute * 60 + second
        - offset_minutes * 60;
    Some(seconds * TICKS_PER_SECOND + millis)
}

/// An NDJSON value read for a wanted column. A missing key and `null` are both
/// [`Field::Missing`], as a lookup that skips nulls finds them.
#[derive(Debug, Clone, Default)]
enum Field {
    #[default]
    Missing,
    Number(serde_json::Number),
    String(String),
    /// A boolean, array or object: never a valid point value.
    Other,
}

impl Field {
    fn of(value: Option<&Value>) -> Self {
        match value {
            None | Some(Value::Null) => Self::Missing,
            Some(Value::Number(n)) => Self::Number(n.clone()),
            Some(Value::String(s)) => Self::String(s.clone()),
            Some(_) => Self::Other,
        }
    }
}

impl<'de> Deserialize<'de> for Field {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct FieldVisitor;
        impl<'de> Visitor<'de> for FieldVisitor {
            type Value = Field;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON value")
            }
            fn visit_unit<E>(self) -> std::result::Result<Field, E> {
                Ok(Field::Missing)
            }
            fn visit_bool<E>(self, _: bool) -> std::result::Result<Field, E> {
                Ok(Field::Other)
            }
            fn visit_u64<E>(self, v: u64) -> std::result::Result<Field, E> {
                Ok(Field::Number(v.into()))
            }
            fn visit_i64<E>(self, v: i64) -> std::result::Result<Field, E> {
                Ok(Field::Number(v.into()))
            }
            fn visit_f64<E>(self, v: f64) -> std::result::Result<Field, E> {
                Ok(serde_json::Number::from_f64(v).map_or(Field::Other, Field::Number))
            }
            fn visit_str<E>(self, v: &str) -> std::result::Result<Field, E> {
                Ok(Field::String(v.to_owned()))
            }
            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Field, A::Error> {
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(Field::Other)
            }
            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Field, A::Error> {
                while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                Ok(Field::Other)
            }
        }
        deserializer.deserialize_any(FieldVisitor)
    }
}

/// Reads one NDJSON object into `fields`, one per wanted column, without building the
/// whole object: other keys are skipped unparsed. A key given twice keeps its last value,
/// as `serde_json` does. Anything but an object is an error.
struct RowSeed<'a> {
    wanted: &'a [Wanted],
    fields: &'a mut [Field],
}

/// Which wanted columns (a bit each) read a key.
struct KeySeed<'a>(&'a [Wanted]);

impl<'de> DeserializeSeed<'de> for KeySeed<'_> {
    type Value = u64;
    fn deserialize<D: Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<u64, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl<'de> Visitor<'de> for KeySeed<'_> {
    type Value = u64;
    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a key")
    }
    fn visit_str<E>(self, key: &str) -> std::result::Result<u64, E> {
        Ok(self
            .0
            .iter()
            .enumerate()
            .filter(|(_, w)| w.source == key)
            .fold(0, |mask, (i, _)| mask | 1 << i))
    }
}

impl<'de> DeserializeSeed<'de> for RowSeed<'_> {
    type Value = ();
    fn deserialize<D: Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<(), D::Error> {
        deserializer.deserialize_map(self)
    }
}

impl<'de> Visitor<'de> for RowSeed<'_> {
    type Value = ();
    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a JSON object")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<(), A::Error> {
        while let Some(mask) = map.next_key_seed(KeySeed(self.wanted))? {
            if mask == 0 {
                map.next_value::<IgnoredAny>()?;
                continue;
            }
            let field: Field = map.next_value()?;
            for (i, slot) in self.fields.iter_mut().enumerate() {
                if mask & 1 << i != 0 {
                    *slot = field.clone();
                }
            }
        }
        Ok(())
    }
}

/// NDJSON lines read into one batch, parsed a chunk at a time on several threads.
const NDJSON_CHUNK_LINES: usize = 4096;

/// NDJSON points, one object per line, read in batches of what has arrived.
struct NdjsonPoints {
    reader: BufReader<Box<dyn Read>>,
    wanted: Vec<Wanted>,
    /// The lines of the batch being read, end to end.
    text: Vec<u8>,
    /// Each non-blank line of the batch: where it is in `text` (trimmed), and its number.
    lines: Vec<(Range<usize>, u64)>,
    line_number: u64,
    done: bool,
}

/// Add one point's `fields` (from NDJSON line `line_number`) to `builders`.
fn push_fields(
    wanted: &[Wanted],
    builders: &mut [Builder],
    fields: &[Field],
    line_number: u64,
) -> Result<()> {
    for ((w, builder), field) in wanted.iter().zip(builders.iter_mut()).zip(fields) {
        let bad = || {
            invalid(format!(
                "NDJSON line {line_number}: '{}' must be {}",
                w.source,
                if w.target == Target::Time {
                    "a number of seconds or an RFC 3339 string"
                } else {
                    "a number"
                }
            ))
        };
        match (w.target, field) {
            (_, Field::Missing) => builder.push_float(None),
            (Target::Time, Field::String(s)) => {
                builder.push_int(Some(parse_rfc3339_ms(s).ok_or_else(bad)?))
            }
            (Target::Time, Field::Number(n)) => {
                let ms = match n.as_i64() {
                    Some(s) => s.checked_mul(TICKS_PER_SECOND),
                    None => n
                        .as_f64()
                        .map(|s| (s * TICKS_PER_SECOND as f64).floor())
                        .filter(|ms| ms.abs() < 9.0e15)
                        .map(|ms| ms as i64),
                };
                builder.push_int(Some(ms.ok_or_else(bad)?))
            }
            (Target::Class, Field::Number(n)) if n.as_i64().is_some() => {
                builder.push_int(n.as_i64())
            }
            (_, Field::Number(n)) => builder.push_float(n.as_f64()),
            (_, Field::String(_) | Field::Other) => return Err(bad()),
        }
    }
    Ok(())
}

/// Read NDJSON line `line_number` into `fields`, one per wanted column.
fn read_fields(
    wanted: &[Wanted],
    fields: &mut [Field],
    text: &str,
    line_number: u64,
) -> Result<()> {
    fields.fill(Field::Missing);
    let mut de = serde_json::Deserializer::from_str(text);
    let read = RowSeed { wanted, fields }
        .deserialize(&mut de)
        .and_then(|()| de.end());
    if read.is_ok() {
        return Ok(());
    }
    // Not an object of the expected shape: read it as any JSON value, for the same error
    // (or the same values) as reading the whole row would give.
    let row: Value = serde_json::from_str(text)
        .map_err(|e| invalid(format!("NDJSON line {line_number}: {e}")))?;
    let object = row
        .as_object()
        .ok_or_else(|| invalid(format!("NDJSON line {line_number} is not a JSON object")))?;
    for (w, field) in wanted.iter().zip(fields.iter_mut()) {
        *field = Field::of(object.get(&w.source));
    }
    Ok(())
}

/// Convert the NDJSON lines of `chunk`, in `text`, to columns.
fn parse_lines(
    wanted: &[Wanted],
    text: &[u8],
    chunk: &[(Range<usize>, u64)],
) -> Result<Vec<Builder>> {
    let mut builders: Vec<Builder> = wanted
        .iter()
        .map(|w| Builder::new(w.target, chunk.len()))
        .collect();
    let mut fields = vec![Field::Missing; wanted.len()];
    for (range, line_number) in chunk {
        // Every line was checked to be UTF-8 as it was read.
        let text = std::str::from_utf8(&text[range.clone()])
            .map_err(|e| invalid(format!("NDJSON line {line_number}: {e}")))?;
        read_fields(wanted, &mut fields, text, *line_number)?;
        push_fields(wanted, &mut builders, &fields, *line_number)?;
    }
    Ok(builders)
}

impl NdjsonPoints {
    /// Read the lines of the next batch into `text` and `lines`: up to [`BATCH_ROWS`]
    /// non-blank lines, or fewer once no complete line is buffered.
    fn read_lines(&mut self) -> Result<()> {
        self.text.clear();
        self.lines.clear();
        loop {
            let start = self.text.len();
            if self.reader.read_until(b'\n', &mut self.text)? == 0 {
                self.done = true;
                break;
            }
            self.line_number += 1;
            let line = std::str::from_utf8(&self.text[start..]).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "stream did not contain valid UTF-8",
                )
            })?;
            let trimmed = line.trim();
            if !trimmed.is_empty() {
                let offset = start + (trimmed.as_ptr() as usize - line.as_ptr() as usize);
                self.lines
                    .push((offset..offset + trimmed.len(), self.line_number));
            }
            // Hand over what has arrived rather than wait for more: once no complete line
            // is buffered, the next read may block (a partial line stays buffered).
            let rows = self.lines.len();
            if rows >= BATCH_ROWS || (rows > 0 && !self.reader.buffer().contains(&b'\n')) {
                break;
            }
        }
        Ok(())
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        if self.done {
            return Ok(None);
        }
        self.read_lines()?;
        if self.lines.is_empty() {
            return Ok(None);
        }
        // The first error in line order is the one reported.
        let mut chunks = self
            .lines
            .par_chunks(NDJSON_CHUNK_LINES)
            .map(|chunk| parse_lines(&self.wanted, &self.text, chunk))
            .collect::<Result<Vec<_>>>()?
            .into_iter();
        let mut builders = chunks.next().unwrap_or_default();
        for chunk in chunks {
            for (builder, part) in builders.iter_mut().zip(chunk) {
                builder.append(part);
            }
        }
        batch_of(&self.wanted, builders).map(Some)
    }
}

/// How a Parquet column's values convert.
#[derive(Debug, Clone, Copy)]
enum ParquetScale {
    /// Plain numbers (seconds, for a time).
    Plain,
    /// A timestamp in units of 1/`per_second` s.
    Timestamp { per_second: i64 },
    /// DATE: days.
    Days,
}

/// A Parquet leaf column read as a wanted column.
#[derive(Debug, Clone, Copy)]
struct Leaf {
    index: usize,
    scale: ParquetScale,
    /// An unsigned integer (`UINT_*`), stored in a signed physical type.
    unsigned: bool,
}

/// Parquet points, read row group by row group and cut into batches.
struct ParquetPoints {
    reader: SerializedFileReader<File>,
    wanted: Vec<Wanted>,
    /// Per wanted column: its leaf and conversion.
    leaves: Vec<Leaf>,
    next_group: usize,
    /// The current row group's columns, and the next row to hand out.
    pending: Option<(Vec<ColumnArray>, usize, usize)>,
}

impl ParquetPoints {
    fn open(path: &str, wanted: Vec<Wanted>) -> Result<Self> {
        let reader = SerializedFileReader::new(File::open(path)?)
            .map_err(|e| invalid(format!("cannot read Parquet file {path}: {e}")))?;
        let schema = reader.metadata().file_metadata().schema_descr_ptr();
        let mut leaves = Vec::new();
        for w in &wanted {
            let index = schema
                .columns()
                .iter()
                .position(|c| c.path().string() == w.source)
                .ok_or_else(|| invalid(format!("Parquet file has no column '{}'", w.source)))?;
            let column = schema.column(index);
            if column.max_rep_level() > 0 || column.max_def_level() > 1 {
                return Err(invalid(format!(
                    "Parquet column '{}' is nested; point columns must be top-level",
                    w.source
                )));
            }
            let physical = column.physical_type();
            let decimal = matches!(column.logical_type_ref(), Some(LogicalType::Decimal(_)))
                || column.converted_type() == ConvertedType::DECIMAL;
            if decimal {
                return Err(invalid(format!(
                    "Parquet column '{}' is DECIMAL; write it as DOUBLE",
                    w.source
                )));
            }
            if w.target == Target::Wkb {
                if physical != PhysicalType::BYTE_ARRAY {
                    return Err(invalid(format!(
                        "Parquet column '{}' must be binary WKB, got {physical}",
                        w.source
                    )));
                }
                leaves.push(Leaf {
                    index,
                    scale: ParquetScale::Plain,
                    unsigned: false,
                });
                continue;
            }
            // INT96 is the legacy timestamp encoding (Spark's default): times only.
            let int96_time = physical == PhysicalType::INT96 && w.target == Target::Time;
            if !int96_time
                && !matches!(
                    physical,
                    PhysicalType::INT32
                        | PhysicalType::INT64
                        | PhysicalType::FLOAT
                        | PhysicalType::DOUBLE
                )
            {
                return Err(invalid(format!(
                    "Parquet column '{}' must be numeric (or a timestamp), got {physical}",
                    w.source
                )));
            }
            let scale = match (column.logical_type_ref(), column.converted_type()) {
                (Some(LogicalType::Timestamp(t)), _) => ParquetScale::Timestamp {
                    per_second: match t.unit {
                        TimeUnit::MILLIS => 1_000,
                        TimeUnit::MICROS => 1_000_000,
                        TimeUnit::NANOS => 1_000_000_000,
                    },
                },
                (_, ConvertedType::TIMESTAMP_MILLIS) => {
                    ParquetScale::Timestamp { per_second: 1_000 }
                }
                (_, ConvertedType::TIMESTAMP_MICROS) => ParquetScale::Timestamp {
                    per_second: 1_000_000,
                },
                (Some(LogicalType::Date), _) | (_, ConvertedType::DATE) => ParquetScale::Days,
                _ if int96_time => ParquetScale::Timestamp {
                    per_second: 1_000_000_000,
                },
                _ => ParquetScale::Plain,
            };
            // Unsigned integers are stored in the signed physical types.
            let unsigned = matches!(
                column.logical_type_ref(),
                Some(LogicalType::Integer(t)) if !t.is_signed
            ) || matches!(
                column.converted_type(),
                ConvertedType::UINT_8
                    | ConvertedType::UINT_16
                    | ConvertedType::UINT_32
                    | ConvertedType::UINT_64
            );
            if w.target != Target::Time && !matches!(scale, ParquetScale::Plain) {
                return Err(invalid(format!(
                    "Parquet column '{}' is a date or timestamp; only --time may be one",
                    w.source
                )));
            }
            leaves.push(Leaf {
                index,
                scale,
                unsigned,
            });
        }
        Ok(Self {
            reader,
            wanted,
            leaves,
            next_group: 0,
            pending: None,
        })
    }

    /// Read leaf `index` of row group `group` into a builder for `target`.
    fn read_column(&self, group: usize, leaf: Leaf, w: &Wanted) -> Result<ColumnArray> {
        let Leaf {
            index,
            scale,
            unsigned,
        } = leaf;
        let target = w.target;
        let rg = self.reader.get_row_group(group).map_err(parquet_error)?;
        let rows = rg.metadata().num_rows() as usize;
        let nullable = rg.metadata().column(index).column_descr().max_def_level() > 0;
        let mut builder = Builder::new(target, rows);
        let mut defs: Vec<i16> = Vec::with_capacity(8192);
        // Push `vals` into the builder, spreading them over the definition levels.
        fn spread<T: Clone>(
            nullable: bool,
            defs: &[i16],
            vals: &[T],
            mut push: impl FnMut(Option<T>),
        ) {
            if !nullable {
                vals.iter().for_each(|v| push(Some(v.clone())));
                return;
            }
            let mut next = vals.iter();
            for &d in defs {
                push(if d > 0 { next.next().cloned() } else { None });
            }
        }
        let ticks = |v: i64| -> Option<i64> {
            match scale {
                ParquetScale::Plain => v.checked_mul(TICKS_PER_SECOND),
                ParquetScale::Timestamp { per_second } => Some(if per_second >= TICKS_PER_SECOND {
                    v.div_euclid(per_second / TICKS_PER_SECOND)
                } else {
                    v * (TICKS_PER_SECOND / per_second)
                }),
                ParquetScale::Days => v.checked_mul(86_400 * TICKS_PER_SECOND),
            }
        };
        let float_ticks = |v: f64| {
            let ms = (v * TICKS_PER_SECOND as f64).floor();
            (ms.is_finite() && ms.abs() < 9.0e15).then_some(ms as i64)
        };
        macro_rules! read_all {
            ($reader:expr, $push:expr) => {{
                let mut r = $reader;
                let mut vals = Vec::with_capacity(8192);
                loop {
                    vals.clear();
                    defs.clear();
                    let (read, _, _) = r
                        .read_records(8192, Some(&mut defs), None, &mut vals)
                        .map_err(parquet_error)?;
                    if read == 0 {
                        break;
                    }
                    spread(nullable, &defs, &vals, $push);
                }
            }};
        }
        let is_time = target == Target::Time;
        // An unsigned value beyond `i64` cannot be a class code or a time.
        let mut too_large = false;
        let push_integer = |v: Option<i64>, builder: &mut Builder| {
            if is_time {
                builder.push_int(v.and_then(ticks))
            } else {
                builder.push_int(v)
            }
        };
        match rg.get_column_reader(index).map_err(parquet_error)? {
            ColumnReader::Int32ColumnReader(r) => read_all!(r, |v: Option<i32>| {
                let v = v.map(|v| {
                    if unsigned {
                        i64::from(v as u32)
                    } else {
                        i64::from(v)
                    }
                });
                push_integer(v, &mut builder)
            }),
            ColumnReader::Int64ColumnReader(r) => read_all!(r, |v: Option<i64>| {
                match v {
                    Some(v) if unsigned && v < 0 => {
                        if target == Target::Float {
                            builder.push_float(Some(v as u64 as f64))
                        } else {
                            too_large = true;
                            builder.push_int(None)
                        }
                    }
                    v => push_integer(v, &mut builder),
                }
            }),
            ColumnReader::Int96ColumnReader(r) => {
                read_all!(r, |v: Option<parquet::data_type::Int96>| {
                    builder.push_int(v.map(|t| t.to_millis()))
                })
            }
            ColumnReader::FloatColumnReader(r) => read_all!(r, |v: Option<f32>| {
                let v = v.map(f64::from);
                if is_time {
                    builder.push_int(v.and_then(float_ticks))
                } else {
                    builder.push_float(v)
                }
            }),
            ColumnReader::DoubleColumnReader(r) => read_all!(r, |v: Option<f64>| {
                if is_time {
                    builder.push_int(v.and_then(float_ticks))
                } else {
                    builder.push_float(v)
                }
            }),
            ColumnReader::ByteArrayColumnReader(r) => {
                read_all!(r, |v: Option<parquet::data_type::ByteArray>| {
                    builder.push_bytes(v.as_ref().map(|b| b.data()))
                })
            }
            _ => unreachable!("checked when the file was opened"),
        }
        if too_large {
            return Err(invalid(format!(
                "Parquet column '{}' holds unsigned values above {}, which do not fit {}",
                w.source,
                i64::MAX,
                if is_time { "a time" } else { "a class code" }
            )));
        }
        Ok(builder.finish())
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if let Some((columns, start, rows)) = &mut self.pending {
                if *start < *rows {
                    let end = (*start + BATCH_ROWS).min(*rows);
                    let indices: Vec<usize> = (*start..end).collect();
                    let sliced: Vec<ColumnArray> = if *start == 0 && end == *rows {
                        std::mem::take(columns)
                    } else {
                        columns.iter().map(|c| c.take(&indices)).collect()
                    };
                    *start = end;
                    return RecordBatch::try_new(schema_of(&self.wanted), sliced).map(Some);
                }
                self.pending = None;
            }
            if self.next_group == self.reader.num_row_groups() {
                return Ok(None);
            }
            let group = self.next_group;
            self.next_group += 1;
            let columns = self
                .leaves
                .iter()
                .zip(&self.wanted)
                .map(|(&leaf, w)| self.read_column(group, leaf, w))
                .collect::<Result<Vec<_>>>()?;
            let rows = columns.first().map_or(0, ColumnArray::len);
            self.pending = Some((columns, 0, rows));
        }
    }
}

/// The input's batches, with the columns renamed to `lon`, `lat`, `value`, `weight`,
/// `accuracy` and `time`.
enum PointInput {
    Ndjson(NdjsonPoints),
    Parquet(Box<ParquetPoints>),
}

impl Iterator for PointInput {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Ndjson(p) => p.next_batch(),
            Self::Parquet(p) => p.next_batch(),
        }
        .transpose()
    }
}

fn open_input(opts: &Options) -> Result<PointInput> {
    let wanted = wanted(opts);
    let ndjson = |reader: BufReader<Box<dyn Read>>| {
        PointInput::Ndjson(NdjsonPoints {
            reader,
            wanted: wanted.clone(),
            text: Vec::new(),
            lines: Vec::new(),
            line_number: 0,
            done: false,
        })
    };
    if opts.input == "-" && opts.command != PointCommand::Geometries {
        return Ok(ndjson(BufReader::with_capacity(
            1 << 20,
            Box::new(io::stdin()),
        )));
    }
    let mut magic = [0u8; 4];
    let is_parquet = File::open(&opts.input)?.read(&mut magic)? == 4 && &magic == b"PAR1";
    if is_parquet {
        return Ok(PointInput::Parquet(Box::new(ParquetPoints::open(
            &opts.input,
            wanted,
        )?)));
    }
    if opts.command == PointCommand::Geometries {
        return Err(invalid(format!(
            "geometries reads a (Geo)Parquet file; {} is not one",
            opts.input
        )));
    }
    Ok(ndjson(BufReader::with_capacity(
        1 << 20,
        Box::new(File::open(&opts.input)?),
    )))
}

// -----------------------------------------------------------------------------------------
// Run
// -----------------------------------------------------------------------------------------

/// What a run did, for the summary on stderr.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PointSummary {
    pub rows: usize,
    pub points: u64,
    pub skipped: u64,
    /// Points dropped as late (windowed runs).
    pub late: u64,
    pub windows: u64,
}

/// Write the batches `next` returns as `format`: JSON Lines flushed after each batch, or
/// one IPC stream of `schema`.
fn write_batches(
    format: StreamOutputFormat,
    schema: &ColumnSchema,
    writer: &mut dyn Write,
    mut next: impl FnMut() -> Result<Option<RecordBatch>>,
) -> Result<usize> {
    match format {
        StreamOutputFormat::Ipc => {
            let mut writer = writer;
            write_ipc_stream(
                &mut writer,
                schema,
                std::iter::from_fn(|| next().transpose()),
            )
        }
        StreamOutputFormat::Jsonl => {
            let mut rows = 0;
            while let Some(batch) = next()? {
                write_jsonl_batch(writer, &batch)?;
                rows += batch.num_rows;
                writer.flush()?;
            }
            Ok(rows)
        }
    }
}

/// Run `points` or `point-shares`, writing to `writer`.
pub fn run(opts: &Options, writer: &mut dyn Write) -> Result<PointSummary> {
    let input = open_input(opts)?;
    let mut summary = PointSummary::default();
    match (opts.command, opts.window) {
        (PointCommand::Shares, _) => {
            let schema = point_shares_schema(opts.config.grid);
            let mut input = input;
            let mut offset = 0u64;
            let mut points = 0u64;
            let mut skipped = 0u64;
            summary.rows = write_batches(opts.format, &schema, writer, || {
                let Some(batch) = input.next().transpose()? else {
                    return Ok(None);
                };
                let shares = point_shares_batch(&opts.config, &batch)?;
                let rows = batch.num_rows as u64;
                let mut placed = std::collections::HashSet::new();
                placed.extend(shares.point.iter().copied());
                points += placed.len() as u64;
                skipped += rows - placed.len() as u64;
                let out = shares.into_batch(opts.config.grid, offset)?;
                offset += rows;
                Ok(Some(out))
            })?;
            summary.points = points;
            summary.skipped = skipped;
        }
        (PointCommand::Geometries, _) => {
            let mut aggregator =
                GeometryAggregator::new(opts.config.clone(), opts.geometry_weight)?;
            let schema = aggregator.output_schema(None)?;
            let mut source = PointBatches::new(input, PointOrder::Unordered);
            summary.rows = write_batches(opts.format, &schema, writer, || {
                aggregator.next_output(&mut source, None)
            })?;
            summary.points = aggregator.geometries();
            summary.skipped = aggregator.skipped();
        }
        (PointCommand::Cells, None) => {
            let mut aggregator = PointAggregator::new(opts.config.clone())?;
            let schema = aggregator.output_schema(None)?;
            let mut source = PointBatches::new(input, opts.order);
            summary.rows = write_batches(opts.format, &schema, writer, || {
                aggregator.next_output(&mut source, None)
            })?;
            summary.points = aggregator.points();
            summary.skipped = aggregator.skipped();
        }
        (PointCommand::Cells, Some(windows)) => {
            let mut aggregator = WindowedPointAggregator::new(opts.config.clone(), windows)?;
            let schema = aggregator.output_schema(None)?;
            let mut source = EventTimeBatches::new(input, windows)
                .with_max_late_fraction(opts.max_late_fraction)?;
            summary.rows = write_batches(opts.format, &schema, writer, || {
                aggregator.next_output(&mut source, None)
            })?;
            summary.points = aggregator.points();
            summary.skipped = aggregator.skipped() + source.untimed();
            summary.late = source.late();
            summary.windows = aggregator.windows_emitted();
        }
    }
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn parses_points_options() {
        let (opts, out) = parse_args(
            PointCommand::Cells,
            &args(&[
                "pings.parquet",
                "-r",
                "8,9",
                "--value",
                "speed",
                "--time",
                "ts",
                "--window",
                "300",
                "--allowed-lateness",
                "30.0004",
                "--accuracy",
                "acc",
                "--accuracy-model",
                "gaussian",
                "-o",
                "cells.jsonl",
            ]),
        )
        .unwrap();
        assert_eq!(out.as_deref(), Some("cells.jsonl"));
        assert_eq!(opts.config.resolutions, vec![8, 9]);
        assert_eq!(
            opts.window,
            Some(EventTimeWindows::new(300_000, 30_001).unwrap())
        );
        assert_eq!(opts.columns.value.as_deref(), Some("speed"));
        assert_eq!(opts.config.accuracy.model, AccuracyModel::Gaussian);
        assert_eq!(opts.format, StreamOutputFormat::Jsonl);
    }

    #[test]
    fn rejects_inconsistent_options() {
        for (command, list, expected) in [
            (PointCommand::Cells, &["-"][..], "requires -r"),
            (
                PointCommand::Cells,
                &["-", "-r", "9", "--window", "60"][..],
                "need --time",
            ),
            (
                PointCommand::Cells,
                &["-", "-r", "9", "--session-gap", "60"][..],
                "need --time",
            ),
            (
                PointCommand::Cells,
                &["-", "-r", "9", "--time", "t", "--slide", "60"][..],
                "--slide needs --window",
            ),
            (
                PointCommand::Cells,
                &[
                    "-", "-r", "9", "--time", "t", "--window", "60", "--slide", "90",
                ][..],
                "must not exceed",
            ),
            (
                PointCommand::Cells,
                &[
                    "-",
                    "-r",
                    "9",
                    "--time",
                    "t",
                    "--window",
                    "60",
                    "--session-gap",
                    "9",
                ][..],
                "cannot be combined",
            ),
            (
                PointCommand::Cells,
                &["-", "-r", "9", "--time", "t"][..],
                "needs --window",
            ),
            (
                PointCommand::Cells,
                &["-", "-r", "9", "--allowed-lateness", "5"][..],
                "needs --window",
            ),
            (
                PointCommand::Cells,
                &["-", "-r", "9", "--time", "t", "--window", "0.0005"][..],
                "whole number of milliseconds",
            ),
            (
                PointCommand::Cells,
                &[
                    "-",
                    "-r",
                    "9",
                    "--time",
                    "t",
                    "--window",
                    "60",
                    "--order",
                    "north_to_south",
                ][..],
                "cannot be combined",
            ),
            (
                PointCommand::Cells,
                &["-", "-r", "9", "--kind", "categorical"][..],
                "needs --value",
            ),
            (
                PointCommand::Shares,
                &["-", "-r", "9", "--value", "v"][..],
                "applies to `points`",
            ),
            (
                PointCommand::Cells,
                &["-", "-r", "16"][..],
                "invalid resolutions",
            ),
            (
                PointCommand::Cells,
                &["-", "-r", "9", "--format", "csv"][..],
                "--format",
            ),
        ] {
            let err = parse_args(command, &args(list)).unwrap_err().to_string();
            assert!(
                err.contains(expected),
                "{list:?}: expected {expected:?} in {err}"
            );
        }
    }

    #[test]
    fn parses_rfc3339_timestamps() {
        assert_eq!(parse_rfc3339_ms("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(parse_rfc3339_ms("1970-01-01T00:00:01.5Z"), Some(1500));
        assert_eq!(
            parse_rfc3339_ms("2024-02-29 12:00:00"),
            Some(1_709_208_000_000)
        );
        assert_eq!(
            parse_rfc3339_ms("2024-02-29T14:00:00.123456+02:00"),
            Some(1_709_208_000_123)
        );
        assert_eq!(parse_rfc3339_ms("1969-12-31T23:59:59Z"), Some(-1000));
        assert_eq!(
            parse_rfc3339_ms("2000-02-29T00:00:00Z"),
            Some(951_782_400_000)
        );
        for bad in [
            "2024-02-30T00:00:00Z",
            "2023-02-29T00:00:00Z",
            "2100-02-29T00:00:00Z",
            "2024-04-31T00:00:00Z",
            "2024-01-01T00:00:00+00:99",
            "2024-01-01T00:00:00+24:00",
            "2024-13-01T00:00:00Z",
            "2024-01-01",
            "2024-01-01T00:00:00+0200",
            "x",
        ] {
            assert_eq!(parse_rfc3339_ms(bad), None, "{bad}");
        }
    }

    fn run_ndjson(list: &[&str], input: &str) -> (Vec<Value>, PointSummary) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("points.ndjson");
        std::fs::write(&path, input).unwrap();
        let mut full = vec![path.to_str().unwrap()];
        full.extend_from_slice(list);
        let (opts, _) = parse_args(
            if list.contains(&"--shares") {
                PointCommand::Shares
            } else {
                PointCommand::Cells
            },
            &args(
                &full
                    .into_iter()
                    .filter(|a| *a != "--shares")
                    .collect::<Vec<_>>(),
            ),
        )
        .unwrap();
        let mut out = Vec::new();
        let summary = run(&opts, &mut out).unwrap();
        let rows = String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        (rows, summary)
    }

    #[test]
    fn aggregates_ndjson_points_into_windows() {
        let input = "\
{\"lon\": -122.4, \"lat\": 37.8, \"speed\": 10, \"t\": \"2024-05-01T00:00:10Z\"}
{\"lon\": -122.4, \"lat\": 37.8, \"speed\": 20, \"t\": 1714521620}

{\"lon\": -122.4, \"lat\": 37.8, \"speed\": 30, \"t\": \"2024-05-01T00:01:05Z\"}
{\"lon\": -122.4, \"lat\": 37.8, \"speed\": 99, \"t\": \"2024-05-01T00:00:30Z\"}
{\"lon\": null, \"lat\": 37.8, \"speed\": 1, \"t\": 1714521670}
{\"lon\": -122.4, \"lat\": 37.8, \"speed\": 40}
";
        let (rows, summary) = run_ndjson(
            &[
                "-r", "9", "--value", "speed", "--time", "t", "--window", "60",
            ],
            input,
        );
        assert_eq!(rows.len(), 2, "{rows:?}");
        let start = 1_714_521_600_000i64;
        assert_eq!(rows[0]["window_start"], start);
        assert_eq!(rows[0]["window_end"], start + 60_000);
        assert_eq!(rows[0]["mean"], 15.0);
        assert_eq!(rows[1]["window_start"], start + 60_000);
        assert_eq!(rows[1]["count"], 1.0);
        // 99 came after the first window closed; the null coordinate and the untimed
        // point are skipped.
        assert_eq!(summary.late, 1);
        assert_eq!(summary.skipped, 2);
        assert_eq!(summary.windows, 2);
    }

    #[test]
    fn unsorted_input_fails_unless_lateness_is_unbounded() {
        // Newest first: with no lateness, every point after the first is late.
        let input: String = (0..10)
            .rev()
            .map(|m| {
                format!(
                    "{{\"lon\": -122.4, \"lat\": 37.8, \"speed\": {m}, \"t\": {}}}\n",
                    m * 60
                )
            })
            .collect();
        let list = [
            "-r", "9", "--value", "speed", "--time", "t", "--window", "60",
        ];
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("points.ndjson");
        std::fs::write(&path, &input).unwrap();
        let mut full = vec![path.to_str().unwrap()];
        full.extend_from_slice(&list);
        let (opts, _) = parse_args(PointCommand::Cells, &args(&full)).unwrap();
        assert_eq!(opts.max_late_fraction, DEFAULT_MAX_LATE_FRACTION);
        let err = run(&opts, &mut Vec::new()).unwrap_err().to_string();
        assert!(err.contains("9 of 10 timed points"), "{err}");

        let (rows, summary) =
            run_ndjson(&[&list[..], &["--max-late-fraction", "1"]].concat(), &input);
        assert_eq!((rows.len(), summary.late), (1, 9));

        for unbounded in ["inf", "unbounded", "INF"] {
            let (rows, summary) = run_ndjson(
                &[&list[..], &["--allowed-lateness", unbounded]].concat(),
                &input,
            );
            assert_eq!((rows.len(), summary.late, summary.windows), (10, 0, 10));
            let starts: Vec<i64> = rows
                .iter()
                .map(|r| r["window_start"].as_i64().unwrap())
                .collect();
            assert!(starts.windows(2).all(|w| w[0] < w[1]), "{starts:?}");
        }
    }

    #[test]
    fn checks_the_late_options() {
        let parse = |list: &[&str]| parse_args(PointCommand::Cells, &args(list));
        let (opts, _) = parse(&[
            "-",
            "-r",
            "9",
            "--time",
            "t",
            "--window",
            "60",
            "--allowed-lateness",
            "inf",
            "--max-late-fraction",
            "0.25",
        ])
        .unwrap();
        assert_eq!(opts.window.unwrap().allowed_lateness, UNBOUNDED_LATENESS);
        assert_eq!(opts.max_late_fraction, 0.25);
        for (list, expected) in [
            (
                &[
                    "-",
                    "-r",
                    "9",
                    "--time",
                    "t",
                    "--window",
                    "60",
                    "--max-late-fraction",
                    "2",
                ][..],
                "between 0 and 1",
            ),
            (
                &["-", "-r", "9", "--max-late-fraction", "0.5"][..],
                "needs --window",
            ),
            (
                &[
                    "-",
                    "-r",
                    "9",
                    "--time",
                    "t",
                    "--window",
                    "60",
                    "--allowed-lateness",
                    "forever",
                ][..],
                "number of seconds",
            ),
        ] {
            let err = parse(list).unwrap_err().to_string();
            assert!(err.contains(expected), "{list:?}: {err}");
        }
        let err = parse_args(
            PointCommand::Shares,
            &args(&["-", "-r", "9", "--max-late-fraction", "1"]),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("not `point-shares`"), "{err}");
    }

    #[test]
    fn aggregates_ndjson_points_into_sliding_windows_and_sessions() {
        let input = "\
{\"lon\": -122.4, \"lat\": 37.8, \"speed\": 10, \"t\": 1714521610}
{\"lon\": -122.4, \"lat\": 37.8, \"speed\": 20, \"t\": 1714521620}
{\"lon\": -122.4, \"lat\": 37.8, \"speed\": 30, \"t\": 1714521665}
";
        let start = 1_714_521_600_000i64;
        let spans = |rows: &[Value]| -> Vec<(i64, i64, f64)> {
            rows.iter()
                .map(|r| {
                    let int = |k: &str| r[k].as_i64().unwrap() - start;
                    (
                        int("window_start"),
                        int("window_end"),
                        r["count"].as_f64().unwrap(),
                    )
                })
                .collect()
        };
        let base = ["-r", "9", "--value", "speed", "--time", "t"];
        let (rows, summary) = run_ndjson(
            &[&base[..], &["--window", "60", "--slide", "30"]].concat(),
            input,
        );
        assert_eq!(
            spans(&rows),
            [
                (-30_000, 30_000, 2.0),
                (0, 60_000, 2.0),
                (30_000, 90_000, 1.0),
                (60_000, 120_000, 1.0)
            ]
        );
        assert_eq!(summary.windows, 4);
        let (rows, summary) = run_ndjson(&[&base[..], &["--session-gap", "30"]].concat(), input);
        assert_eq!(spans(&rows), [(10_000, 50_000, 2.0), (65_000, 95_000, 1.0)]);
        assert_eq!(summary.windows, 2);
    }

    /// A Parquet file of two row groups: `x` (required DOUBLE), `y` (optional DOUBLE),
    /// `ts` (optional TIMESTAMP(MICROS)) and `cls` (optional INT32).
    fn write_points_parquet(path: &std::path::Path) {
        use parquet::data_type::{DoubleType, Int32Type, Int64Type};
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;
        let schema = parse_message_type(
            "message points { required double x; optional double y; \
             optional int64 ts (TIMESTAMP(MICROS,true)); optional int32 cls; }",
        )
        .unwrap();
        let mut writer = SerializedFileWriter::new(
            File::create(path).unwrap(),
            Arc::new(schema),
            Arc::new(WriterProperties::builder().build()),
        )
        .unwrap();
        // Group 1: three points in the first minute (one without a latitude); group 2:
        // two in the second minute.
        let base = 1_714_521_600_000_000i64;
        type Group<'a> = (&'a [f64], &'a [Option<f64>], &'a [i64], &'a [i32]);
        let groups: [Group<'_>; 2] = [
            (
                &[-122.4, -122.4, -122.4],
                &[Some(37.8), None, Some(37.8)],
                &[base + 1_000_000, base + 2_000_000, base + 3_000_000],
                &[1, 1, 2],
            ),
            (
                &[-122.4, -122.4],
                &[Some(37.8), Some(37.8)],
                &[base + 61_000_000, base + 62_000_000],
                &[2, 2],
            ),
        ];
        for (x, y, ts, cls) in groups {
            let all = vec![1i16; x.len()];
            let y_defs: Vec<i16> = y.iter().map(|v| i16::from(v.is_some())).collect();
            let y_vals: Vec<f64> = y.iter().flatten().copied().collect();
            let mut group = writer.next_row_group().unwrap();
            let mut col = group.next_column().unwrap().unwrap();
            col.typed::<DoubleType>()
                .write_batch(x, None, None)
                .unwrap();
            col.close().unwrap();
            let mut col = group.next_column().unwrap().unwrap();
            col.typed::<DoubleType>()
                .write_batch(&y_vals, Some(&y_defs), None)
                .unwrap();
            col.close().unwrap();
            let mut col = group.next_column().unwrap().unwrap();
            col.typed::<Int64Type>()
                .write_batch(ts, Some(&all), None)
                .unwrap();
            col.close().unwrap();
            let mut col = group.next_column().unwrap().unwrap();
            col.typed::<Int32Type>()
                .write_batch(cls, Some(&all), None)
                .unwrap();
            col.close().unwrap();
            group.close().unwrap();
        }
        writer.close().unwrap();
    }

    #[test]
    fn aggregates_parquet_classes_into_timestamp_windows() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("points.parquet");
        write_points_parquet(&path);
        let (opts, _) = parse_args(
            PointCommand::Cells,
            &args(&[
                path.to_str().unwrap(),
                "-r",
                "9",
                "--lon",
                "x",
                "--lat",
                "y",
                "--value",
                "cls",
                "--kind",
                "categorical",
                "--time",
                "ts",
                "--window",
                "60",
            ]),
        )
        .unwrap();
        let mut out = Vec::new();
        let summary = run(&opts, &mut out).unwrap();
        let rows: Vec<Value> = String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(rows.len(), 2, "{rows:?}");
        let start = 1_714_521_600_000i64;
        assert_eq!(rows[0]["window_start"], start);
        assert_eq!(rows[0]["total_count"], 2.0);
        assert_eq!(rows[1]["window_start"], start + 60_000);
        assert_eq!(rows[1]["majority_class"], 2);
        assert_eq!(summary.points, 4);
        assert_eq!(summary.skipped, 1);

        // The same file through point-shares: the point without a latitude has no row.
        let (opts, _) = parse_args(
            PointCommand::Shares,
            &args(&[
                path.to_str().unwrap(),
                "-r",
                "9",
                "--lon",
                "x",
                "--lat",
                "y",
            ]),
        )
        .unwrap();
        let mut out = Vec::new();
        let summary = run(&opts, &mut out).unwrap();
        let points: Vec<u64> = String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|l| {
                serde_json::from_str::<Value>(l).unwrap()["point"]
                    .as_u64()
                    .unwrap()
            })
            .collect();
        assert_eq!(points, vec![0, 2, 3, 4]);
        assert_eq!(summary.skipped, 1);
    }

    /// WKB of the lon/lat rectangle `[w, s, e, n]`.
    fn rect_wkb([w, s, e, n]: [f64; 4]) -> Vec<u8> {
        let mut out = vec![1u8, 3, 0, 0, 0, 1, 0, 0, 0, 5, 0, 0, 0];
        for (x, y) in [(w, s), (e, s), (e, n), (w, n), (w, s)] {
            out.extend(x.to_le_bytes());
            out.extend(y.to_le_bytes());
        }
        out
    }

    /// A GeoParquet-style file: a WKB `geom` column (one null) and a `pop` column.
    fn write_polygons_parquet(path: &std::path::Path, rects: &[Option<[f64; 4]>], pop: &[f64]) {
        use parquet::data_type::{ByteArray, ByteArrayType, DoubleType};
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;
        let schema =
            parse_message_type("message tracts { optional binary geom; required double pop; }")
                .unwrap();
        let mut writer = SerializedFileWriter::new(
            File::create(path).unwrap(),
            Arc::new(schema),
            Arc::new(WriterProperties::builder().build()),
        )
        .unwrap();
        let defs: Vec<i16> = rects.iter().map(|r| i16::from(r.is_some())).collect();
        let wkb: Vec<ByteArray> = rects
            .iter()
            .flatten()
            .map(|&r| ByteArray::from(rect_wkb(r)))
            .collect();
        let mut group = writer.next_row_group().unwrap();
        let mut col = group.next_column().unwrap().unwrap();
        col.typed::<ByteArrayType>()
            .write_batch(&wkb, Some(&defs), None)
            .unwrap();
        col.close().unwrap();
        let mut col = group.next_column().unwrap().unwrap();
        col.typed::<DoubleType>()
            .write_batch(pop, None, None)
            .unwrap();
        col.close().unwrap();
        group.close().unwrap();
        writer.close().unwrap();
    }

    #[test]
    fn aggregates_parquet_polygons_by_area_share() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tracts.parquet");
        let rects = [
            Some([2.0, 48.0, 2.4, 48.3]),
            None,
            Some([2.4, 48.0, 2.8, 48.3]),
        ];
        write_polygons_parquet(&path, &rects, &[1000.0, 7.0, 250.0]);
        let file = path.to_str().unwrap();
        let (opts, _) = parse_args(
            PointCommand::Geometries,
            &args(&[file, "-r", "7", "--geometry", "geom", "--value", "pop"]),
        )
        .unwrap();
        assert_eq!(opts.geometry_weight, GeometryWeight::Fraction);
        let mut out = Vec::new();
        let summary = run(&opts, &mut out).unwrap();
        let rows: Vec<Value> = String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!((summary.points, summary.skipped), (2, 1));
        assert_eq!(summary.rows, rows.len());
        let total: f64 = rows.iter().map(|r| r["sum"].as_f64().unwrap()).sum();
        assert!((total - 1250.0).abs() < 1e-9, "{total}");

        // By area: `count` is the covered area, about 1,980 km² for the two tracts.
        let (opts, _) = parse_args(
            PointCommand::Geometries,
            &args(&[file, "-r", "7", "--geometry", "geom", "--weight-by", "area"]),
        )
        .unwrap();
        let mut out = Vec::new();
        run(&opts, &mut out).unwrap();
        let area: f64 = String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|l| {
                serde_json::from_str::<Value>(l).unwrap()["count"]
                    .as_f64()
                    .unwrap()
            })
            .sum();
        assert!((area / 1e6 - 1980.0).abs() < 1.0, "{area}");
    }

    #[test]
    fn geometries_take_their_own_options() {
        for (list, message) in [
            (
                &["t.parquet", "-r", "7", "--lon", "x"][..],
                "applies to points",
            ),
            (
                &["t.parquet", "-r", "7", "--window", "60"],
                "applies to points",
            ),
            (
                &["t.parquet", "-r", "7", "--order", "north_to_south"],
                "applies to points",
            ),
            (
                &["t.parquet", "-r", "7", "--weight-by", "volume"],
                "fraction, area or length",
            ),
            (&["-", "-r", "7"], "not stdin"),
        ] {
            let err = parse_args(PointCommand::Geometries, &args(list)).unwrap_err();
            assert!(err.to_string().contains(message), "{list:?}: {err}");
        }
        let err = parse_args(
            PointCommand::Cells,
            &args(&["p.parquet", "-r", "7", "--geometry", "g"]),
        )
        .unwrap_err();
        assert!(err.to_string().contains("applies to `geometries`"), "{err}");
        // NDJSON is not read for polygons.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tracts.ndjson");
        std::fs::write(&path, "{}\n").unwrap();
        let (opts, _) = parse_args(
            PointCommand::Geometries,
            &args(&[path.to_str().unwrap(), "-r", "7"]),
        )
        .unwrap();
        let err = run(&opts, &mut Vec::new()).unwrap_err();
        assert!(err.to_string().contains("(Geo)Parquet"), "{err}");
    }

    #[test]
    fn rejects_unusable_parquet_columns() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("points.parquet");
        write_points_parquet(&path);
        for (list, expected) in [
            (&["--lon", "nope"][..], "no column 'nope'"),
            (
                &["--lon", "x", "--lat", "y", "--value", "ts"][..],
                "only --time may be one",
            ),
        ] {
            let mut full = vec![path.to_str().unwrap(), "-r", "9"];
            full.extend_from_slice(list);
            let (opts, _) = parse_args(PointCommand::Cells, &args(&full)).unwrap();
            let err = run(&opts, &mut Vec::new()).unwrap_err().to_string();
            assert!(err.contains(expected), "expected {expected:?} in {err}");
        }
    }

    /// Reads `chunks` one per call, then fails as a blocked pipe would.
    struct Chunks(Vec<&'static [u8]>);

    impl Read for Chunks {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.0.is_empty() {
                return Err(io::Error::other("the feed has no more bytes yet"));
            }
            let chunk = self.0.remove(0);
            buf[..chunk.len()].copy_from_slice(chunk);
            Ok(chunk.len())
        }
    }

    #[test]
    fn hands_over_complete_lines_before_a_partial_one() {
        let wanted = vec![
            Wanted {
                source: "lon".into(),
                name: LON_COLUMN,
                target: Target::Float,
            },
            Wanted {
                source: "lat".into(),
                name: LAT_COLUMN,
                target: Target::Float,
            },
        ];
        let mut points = NdjsonPoints {
            reader: BufReader::new(Box::new(Chunks(vec![
                b"{\"lon\": 1, \"lat\": 2}\n{\"lon\": 3, \"lat\": 4}\n{\"lon\": 5,",
            ]))),
            wanted,
            text: Vec::new(),
            lines: Vec::new(),
            line_number: 0,
            done: false,
        };
        // Two complete lines come out without reading again for the rest of the third.
        assert_eq!(points.next_batch().unwrap().unwrap().num_rows, 2);
        assert!(points.next_batch().is_err());
    }

    /// Every batch of `input`, read as NDJSON points with `wanted` columns.
    fn read_ndjson(wanted: &[Wanted], input: &str) -> Result<Vec<RecordBatch>> {
        let mut points = NdjsonPoints {
            reader: BufReader::new(Box::new(io::Cursor::new(input.as_bytes().to_vec()))),
            wanted: wanted.to_vec(),
            text: Vec::new(),
            lines: Vec::new(),
            line_number: 0,
            done: false,
        };
        std::iter::from_fn(|| points.next_batch().transpose()).collect()
    }

    /// `input` read line by line through whole `serde_json` values.
    fn read_ndjson_values(wanted: &[Wanted], input: &str) -> Result<RecordBatch> {
        let mut builders: Vec<Builder> = wanted.iter().map(|w| Builder::new(w.target, 0)).collect();
        for (index, line) in input.lines().enumerate() {
            let line_number = index as u64 + 1;
            if line.trim().is_empty() {
                continue;
            }
            let row: Value = serde_json::from_str(line)
                .map_err(|e| invalid(format!("NDJSON line {line_number}: {e}")))?;
            let object = row.as_object().ok_or_else(|| {
                invalid(format!("NDJSON line {line_number} is not a JSON object"))
            })?;
            let fields: Vec<Field> = wanted
                .iter()
                .map(|w| Field::of(object.get(&w.source)))
                .collect();
            push_fields(wanted, &mut builders, &fields, line_number)?;
        }
        batch_of(wanted, builders)
    }

    #[test]
    fn ndjson_reads_only_the_wanted_keys_as_whole_values_would() {
        let wanted = |source: [&str; 5]| -> Vec<Wanted> {
            [
                LON_COLUMN,
                LAT_COLUMN,
                VALUE_COLUMN,
                WEIGHT_COLUMN,
                TIME_COLUMN,
            ]
            .into_iter()
            .zip(source)
            .zip([
                Target::Float,
                Target::Float,
                Target::Class,
                Target::Float,
                Target::Time,
            ])
            .map(|((name, source), target)| Wanted {
                source: source.into(),
                name,
                target,
            })
            .collect()
        };
        // The value and the weight read the same key.
        let wanted = wanted(["lon", "lat", "v", "v", "t"]);
        let line = |i: usize| {
            match i % 9 {
            0 => format!(r#"{{"lon": {i}.5, "lat": -{i}, "v": {i}, "t": {i}.25}}"#),
            1 => format!(
                r#"{{"l\u006fn": 1e-3, "lat": 2, "v": 2.6, "t": "2024-05-01T12:00:0{}Z"}}"#,
                i % 10
            ),
            2 => format!(r#"{{"lon": 1, "lon": {i}, "lat": null, "v": null, "t": {i}}}"#),
            3 => format!(
                r#"{{"extra": {{"lon": [1, {{"v": 9}}], "s": "x\"y"}}, "lon": 3, "lat": 4, "t": -{i}}}"#
            ),
            4 => r#"  {"lat": 18446744073709551615, "v": -9223372036854775808, "lon": -0, "t": 1.7e9}  "#.into(),
            5 => "   ".into(),
            6 => format!(r#"{{"lon": 5, "lat": 6, "v": 7, "lon": null, "t": {i}000}}"#),
            7 => "{}".into(),
            _ => r#"{"t": 0, "v": 1, "flag": true, "list": [], "lon": 1.0000000000000002, "lat": 2}"#.into(),
        }
        };
        // Enough lines for several batches, each parsed in several chunks.
        let input: String = (0..2 * BATCH_ROWS + 1234).map(|i| line(i) + "\n").collect();
        let batches = read_ndjson(&wanted, &input).unwrap();
        assert!(batches.len() >= 2);
        let expected = read_ndjson_values(&wanted, &input).unwrap();
        let mut start = 0;
        for batch in &batches {
            let part = expected.slice(start, batch.num_rows);
            for (got, want) in batch.columns.iter().zip(&part.columns) {
                assert_eq!(format!("{got:?}"), format!("{want:?}"));
            }
            start += batch.num_rows;
        }
        assert_eq!(start, expected.num_rows);
    }

    #[test]
    fn ndjson_reports_the_first_bad_line() {
        let wanted = vec![
            Wanted {
                source: "lon".into(),
                name: LON_COLUMN,
                target: Target::Float,
            },
            Wanted {
                source: "lat".into(),
                name: LAT_COLUMN,
                target: Target::Float,
            },
        ];
        let good = r#"{"lon": 1, "lat": 2}"#;
        for (bad, message) in [
            ("[1, 2]", "NDJSON line 10001 is not a JSON object"),
            ("{\"lon\": 1,", "NDJSON line 10001: EOF while parsing"),
            (r#"{"lon": 1} 2"#, "NDJSON line 10001: trailing characters"),
            (
                r#"{"lon": true, "lat": 2}"#,
                "NDJSON line 10001: 'lon' must be a number",
            ),
            (
                r#"{"lon": "1", "lat": 2}"#,
                "NDJSON line 10001: 'lon' must be a number",
            ),
        ] {
            // Bad lines in two chunks: the earlier one is reported.
            let input: String = (1..=20_000)
                .map(|n| {
                    if n == 10_001 || n == 15_000 {
                        bad
                    } else {
                        good
                    }
                })
                .map(|l| format!("{l}\n"))
                .collect();
            let error = read_ndjson(&wanted, &input).unwrap_err().to_string();
            assert!(error.contains(message), "{error}");
            let error = read_ndjson_values(&wanted, &input).unwrap_err().to_string();
            assert!(error.contains(message), "{error}");
        }
    }

    /// A Parquet file with `lon`, `lat` (DOUBLE), `class` (UINT_32, INT32), `big` (UINT_64,
    /// INT64) and `t` (INT96).
    fn write_unsigned_parquet(path: &std::path::Path, big: &[i64]) {
        use parquet::data_type::{DoubleType, Int32Type, Int64Type, Int96, Int96Type};
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;
        let schema = parse_message_type(
            "message points { required double lon; required double lat; \
             required int32 class (INTEGER(32,false)); required int64 big (INTEGER(64,false)); \
             required int96 t; }",
        )
        .unwrap();
        let mut writer = SerializedFileWriter::new(
            File::create(path).unwrap(),
            Arc::new(schema),
            Arc::new(WriterProperties::builder().build()),
        )
        .unwrap();
        let n = big.len();
        let mut group = writer.next_row_group().unwrap();
        for k in 0..2 {
            let mut col = group.next_column().unwrap().unwrap();
            let v = if k == 0 { -122.4 } else { 37.8 };
            col.typed::<DoubleType>()
                .write_batch(&vec![v; n], None, None)
                .unwrap();
            col.close().unwrap();
        }
        // 3,000,000,000 as a UINT_32 is stored as a negative INT32.
        let mut col = group.next_column().unwrap().unwrap();
        col.typed::<Int32Type>()
            .write_batch(&vec![3_000_000_000u32 as i32; n], None, None)
            .unwrap();
        col.close().unwrap();
        let mut col = group.next_column().unwrap().unwrap();
        col.typed::<Int64Type>()
            .write_batch(big, None, None)
            .unwrap();
        col.close().unwrap();
        // 2024-05-01T00:00:10Z: Julian day 2460432, 10 s of nanoseconds.
        let nanos = 10_000_000_000u64;
        let mut t = Int96::new();
        t.set_data(nanos as u32, (nanos >> 32) as u32, 2_460_432);
        let mut col = group.next_column().unwrap().unwrap();
        col.typed::<Int96Type>()
            .write_batch(&vec![t; n], None, None)
            .unwrap();
        col.close().unwrap();
        group.close().unwrap();
        writer.close().unwrap();
    }

    #[test]
    fn reads_unsigned_integers_and_int96_times() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("unsigned.parquet");
        write_unsigned_parquet(&path, &[5, 7]);
        let file = path.to_str().unwrap();
        let cli = |extra: &[&str]| {
            let mut list = vec![file, "-r", "9", "--time", "t", "--window", "60"];
            list.extend_from_slice(extra);
            let (opts, _) = parse_args(PointCommand::Cells, &args(&list)).unwrap();
            let mut out = Vec::new();
            run(&opts, &mut out).map(|_| {
                String::from_utf8(out)
                    .unwrap()
                    .lines()
                    .map(|l| serde_json::from_str::<Value>(l).unwrap())
                    .collect::<Vec<_>>()
            })
        };
        let rows = cli(&["--value", "class", "--kind", "categorical"]).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["majority_class"], 3_000_000_000i64);
        assert_eq!(rows[0]["window_start"], 1_714_521_600_000i64);
        // A UINT_64 above i64::MAX is a large weight, not a negative one, but no class.
        write_unsigned_parquet(&path, &[5, u64::MAX as i64]);
        let rows = cli(&["--weight", "big"]).unwrap();
        assert_eq!(rows[0]["count"], 5.0 + u64::MAX as f64);
        let err = cli(&["--value", "big", "--kind", "categorical"])
            .unwrap_err()
            .to_string();
        assert!(err.contains("unsigned values above"), "{err}");
    }

    #[test]
    fn lists_point_shares_with_global_point_indices() {
        let input = "{\"x\": -122.4, \"y\": 37.8, \"acc\": 300}\n{\"x\": -122.4, \"y\": 99}\n{\"x\": 2.35, \"y\": 48.85}\n";
        let (rows, summary) = run_ndjson(
            &[
                "--shares",
                "-r",
                "9",
                "--lon",
                "x",
                "--lat",
                "y",
                "--accuracy",
                "acc",
            ],
            input,
        );
        let total: f64 = rows
            .iter()
            .filter(|r| r["point"] == 0)
            .map(|r| r["fraction"].as_f64().unwrap())
            .sum();
        assert!((total - 1.0).abs() < 1e-12);
        assert!(rows.iter().filter(|r| r["point"] == 0).count() > 1);
        assert_eq!(rows.last().unwrap()["point"], 2);
        assert_eq!(rows.last().unwrap()["fraction"], 1.0);
        assert_eq!(summary.points, 2);
        assert_eq!(summary.skipped, 1);
    }
}
