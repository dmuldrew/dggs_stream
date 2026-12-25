//! `tracks`: the cells moving things pass through between their fixes, as `track_cells`
//! gives them in Python. `stays`: where they stopped, as `stay_points` does.
//!
//! Fixes are read by column name from any input of `points` and sorted by track and time,
//! so all of them are held in memory. Times are epoch milliseconds, durations seconds.

use std::io::Write;

use dggs_stream_core::columnar::{ColumnArray, ColumnField, ColumnSchema, RecordBatch};
use dggs_stream_core::error::Result;
use dggs_stream_core::fixes::{seconds_to_ticks, Fixes, Times};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::points::{LAT_COLUMN, LON_COLUMN, TIME_COLUMN};
use dggs_stream_core::stays::{find_stays, stay_centers, StayParams};
use dggs_stream_core::tracks::{track_visits, visits_batch, TrackParams};
use serde_json::Value;

use crate::input::{self, invalid, Target, Wanted, TICKS_PER_SECOND};
use crate::points::write_batches;
use crate::StreamOutputFormat;

/// Times are read as milliseconds.
const TICK_DECIMALS: u32 = 3;

/// The most rows in one output batch.
const OUTPUT_ROWS: usize = 65_536;

/// Which subcommand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrackCommand {
    /// `tracks`: a row per stay of a track in a cell.
    Cells,
    /// `stays`: a row per stop of a track.
    Stays,
}

/// What to compute; durations in milliseconds.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Query {
    Cells(TrackParams),
    /// With the grid and resolution of the centers' cells, if asked for.
    Stays(StayParams, Option<(GridKind, u8)>),
}

/// Parsed `tracks` / `stays` arguments.
#[derive(Debug, Clone)]
pub struct Options {
    /// A Parquet, Arrow IPC or NDJSON file, or `-` for Arrow IPC or NDJSON on stdin.
    pub input: String,
    pub lon: String,
    pub lat: String,
    pub time: String,
    /// The column naming each fix's track; `None` for one track.
    pub track: Option<String>,
    pub format: StreamOutputFormat,
    query: Query,
}

/// What a run did, for the summary on stderr.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TrackSummary {
    pub rows: usize,
    pub fixes: usize,
    /// Fixes without a valid position or time.
    pub skipped: usize,
}

/// Parse the arguments after `tracks` or `stays`. Returns the options and the output path,
/// `None` for stdout.
pub fn parse_args(command: TrackCommand, args: &[String]) -> Result<(Options, Option<String>)> {
    let name = match command {
        TrackCommand::Cells => "tracks",
        TrackCommand::Stays => "stays",
    };
    let only = |wanted: TrackCommand, flag: &str| {
        if command == wanted {
            return Ok(());
        }
        Err(invalid(format!("{flag} does not apply to `{name}`")))
    };
    let number = |flag: &str, text: &str| -> Result<f64> {
        text.parse::<f64>()
            .ok()
            .filter(|v| *v >= 0.0)
            .ok_or_else(|| {
                invalid(format!(
                    "{flag} expects a non-negative number, got '{text}'"
                ))
            })
    };
    let (mut input, mut output, mut track) = (None, None, None);
    let mut lon = LON_COLUMN.to_owned();
    let mut lat = LAT_COLUMN.to_owned();
    let mut time = TIME_COLUMN.to_owned();
    let mut grid = None;
    let mut resolution = None;
    let (mut max_gap, mut step, mut radius, mut min_duration) = (None, None, None, None);
    let mut format = StreamOutputFormat::Jsonl;
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        let mut value = || {
            iter.next()
                .ok_or_else(|| invalid(format!("missing value for {arg}")))
        };
        match arg.as_str() {
            "--grid" => {
                let parsed = GridKind::parse(value()?);
                grid = Some(parsed.ok_or_else(|| invalid(GridKind::EXPECTED))?)
            }
            "-r" | "--resolution" => {
                let text = value()?;
                let r = text.parse::<u8>();
                resolution =
                    Some(r.map_err(|_| {
                        invalid(format!("{arg} expects one resolution, got '{text}'"))
                    })?)
            }
            "--lon" => lon = value()?.clone(),
            "--lat" => lat = value()?.clone(),
            "--time" => time = value()?.clone(),
            "--track" => track = Some(value()?.clone()),
            "--max-gap" => {
                max_gap = Some(seconds_to_ticks(
                    number(arg, value()?)?,
                    TICK_DECIMALS,
                    false,
                ))
            }
            "--step" => {
                only(TrackCommand::Cells, arg)?;
                step = Some(number(arg, value()?)?)
            }
            "--radius" => {
                only(TrackCommand::Stays, arg)?;
                radius = Some(number(arg, value()?)?)
            }
            "--min-duration" => {
                only(TrackCommand::Stays, arg)?;
                min_duration = Some(seconds_to_ticks(
                    number(arg, value()?)?,
                    TICK_DECIMALS,
                    true,
                ))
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
            path if (path == "-" || !path.starts_with('-')) && input.is_none() => {
                input = Some(arg.clone())
            }
            _ => return Err(invalid(format!("unexpected {name} argument {arg}"))),
        }
    }
    let input = input.ok_or_else(|| {
        invalid(format!(
            "{name} requires a Parquet, Arrow IPC or NDJSON file, or - for Arrow IPC or NDJSON \
             on stdin"
        ))
    })?;
    if grid.is_some() && resolution.is_none() {
        return Err(invalid("--grid needs -r/--resolution"));
    }
    let grid = grid.unwrap_or(GridKind::H3);
    if resolution.is_some_and(|r| r > grid.max_resolution()) {
        return Err(invalid(format!(
            "resolution is outside {}'s range 0..={}",
            grid.label(),
            grid.max_resolution()
        )));
    }
    let query = match command {
        TrackCommand::Cells => Query::Cells(TrackParams {
            grid,
            resolution: resolution.ok_or_else(|| invalid("tracks requires -r/--resolution"))?,
            max_gap,
            step,
        }),
        TrackCommand::Stays => Query::Stays(
            StayParams {
                radius_m: radius.ok_or_else(|| invalid("stays requires --radius, in meters"))?,
                min_duration: min_duration
                    .ok_or_else(|| invalid("stays requires --min-duration, in seconds"))?,
                max_gap,
            },
            resolution.map(|r| (grid, r)),
        ),
    };
    Ok((
        Options {
            input,
            lon,
            lat,
            time,
            track,
            format,
            query,
        },
        output,
    ))
}

/// A track's name as read: numbers before text, a missing one last.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Name {
    Number(i64),
    Text(String),
    Missing,
}

impl Name {
    /// From a name column's JSON text.
    fn parse(json: Option<&str>) -> Self {
        match json.map(serde_json::from_str) {
            Some(Ok(Value::String(text))) => Self::Text(text),
            Some(Ok(Value::Number(n))) => match n.as_i64() {
                Some(n) => Self::Number(n),
                None => Self::Text(n.to_string()),
            },
            _ => Self::Missing,
        }
    }
}

/// Every fix of the input, by column.
#[derive(Default)]
struct Rows {
    lon: Vec<f64>,
    lat: Vec<f64>,
    time: Vec<i64>,
    timed: Vec<bool>,
    track: Vec<Name>,
}

fn read(opts: &Options) -> Result<Rows> {
    let column = |source: &str, name, target| Wanted {
        source: source.to_owned(),
        name,
        target,
    };
    let mut wanted = vec![
        column(&opts.lon, LON_COLUMN, Target::Float),
        column(&opts.lat, LAT_COLUMN, Target::Float),
        column(&opts.time, TIME_COLUMN, Target::Time),
    ];
    if let Some(track) = &opts.track {
        wanted.push(column(track, "track", Target::Key));
    }
    let mut rows = Rows::default();
    for batch in input::open(&opts.input, wanted)? {
        let batch = batch?;
        let n = batch.num_rows;
        let mut columns = batch.columns.into_iter();
        for to in [&mut rows.lon, &mut rows.lat] {
            if let Some(ColumnArray::Float64 { values, .. }) = columns.next() {
                to.extend(values);
            }
        }
        if let Some(ColumnArray::Int64 { values, validity }) = columns.next() {
            rows.time.extend(values);
            rows.timed.extend(validity.unwrap_or_else(|| vec![true; n]));
        }
        if let Some(ColumnArray::Utf8 { values, validity }) = columns.next() {
            let known = |i: usize| validity.as_ref().is_none_or(|v| v[i]);
            let names = values.iter().enumerate();
            rows.track
                .extend(names.map(|(i, v)| Name::parse(known(i).then_some(v.as_str()))));
        }
    }
    Ok(rows)
}

/// The names of the tracks of `rows`: integers when each is one, else text.
fn name_column(names: &[Name], rows: impl Iterator<Item = usize>) -> ColumnArray {
    let rows: Vec<usize> = rows.collect();
    let valid: Vec<bool> = rows.iter().map(|&i| names[i] != Name::Missing).collect();
    let validity = (!valid.iter().all(|&v| v)).then_some(valid);
    // Decided over the whole input, so every batch has one type.
    if names.iter().any(|n| matches!(n, Name::Text(_))) {
        return ColumnArray::Utf8 {
            values: rows
                .iter()
                .map(|&i| match &names[i] {
                    Name::Number(n) => n.to_string(),
                    Name::Text(text) => text.clone(),
                    Name::Missing => String::new(),
                })
                .collect(),
            validity,
        };
    }
    ColumnArray::Int64 {
        values: rows
            .iter()
            .map(|&i| match names[i] {
                Name::Number(n) => n,
                _ => 0,
            })
            .collect(),
        validity,
    }
}

/// The stays as columns `arrive`, `depart`, `duration`, `fixes`, `lon`, `lat` and, with
/// `cells`, the center's cell. Returns the first fix of each, too.
fn stays_batch(
    fixes: &Fixes,
    params: StayParams,
    cells: Option<(GridKind, u8)>,
) -> Result<(RecordBatch, Vec<usize>)> {
    let time = fixes.time.as_times();
    let stays = find_stays(
        &fixes.lon,
        &fixes.lat,
        time,
        &fixes.track_start,
        params,
        false,
    )?
    .ranges;
    let centers = stay_centers(&fixes.lon, &fixes.lat, &stays)?;
    let tick = |i: usize| match time {
        Times::Int(t) => t[i],
        Times::Float(t) => t[i] as i64,
    };
    let ints = |values: Vec<i64>| ColumnArray::Int64 {
        values,
        validity: None,
    };
    let floats = |values: Vec<f64>| ColumnArray::Float64 {
        values,
        validity: None,
    };
    let mut columns = vec![
        ("arrive", ints(stays.iter().map(|s| tick(s.0)).collect())),
        ("depart", ints(stays.iter().map(|s| tick(s.1)).collect())),
        (
            "duration",
            floats(
                stays
                    .iter()
                    .map(|s| (tick(s.1) - tick(s.0)) as f64 / TICKS_PER_SECOND as f64)
                    .collect(),
            ),
        ),
        (
            "fixes",
            ints(stays.iter().map(|s| (s.1 - s.0 + 1) as i64).collect()),
        ),
        ("lon", floats(centers.iter().map(|c| c.0).collect())),
        ("lat", floats(centers.iter().map(|c| c.1).collect())),
    ];
    if let Some((grid, resolution)) = cells {
        let ids = centers
            .iter()
            .map(|&(lon, lat)| grid.cell_at(lat, lon, resolution))
            .collect::<Option<Vec<u64>>>()
            .ok_or_else(|| invalid("a stay's center has no cell"))?;
        let ids = ColumnArray::UInt64 {
            values: ids,
            validity: None,
        };
        columns.push((grid.index_column_name(), ids));
    }
    let schema = ColumnSchema::new(
        columns
            .iter()
            .map(|(name, c)| ColumnField::new(*name, c.data_type(), false))
            .collect(),
    );
    let columns = columns.into_iter().map(|c| c.1).collect();
    let batch = RecordBatch::try_new(schema.into(), columns)?;
    Ok((batch, stays.into_iter().map(|s| s.0).collect()))
}

/// Run `tracks` or `stays`, writing to `writer`.
pub fn run(opts: &Options, writer: &mut dyn Write) -> Result<TrackSummary> {
    let rows = read(opts)?;
    let names = &rows.track;
    let fixes = Fixes::sorted(
        &rows.lon,
        &rows.lat,
        Times::Int(&rows.time),
        |i| names.get(i),
        |i| rows.timed[i],
    )?;
    let (batch, firsts) = match opts.query {
        Query::Cells(params) => {
            let time = fixes.time.as_times();
            let visits = track_visits(&fixes.lon, &fixes.lat, time, &fixes.track_start, &params)?;
            let firsts = visits.iter().map(|v| v.enter.fix).collect();
            let batch = visits_batch(params.grid, &visits, time, true)?;
            // Milliseconds to seconds; the first column is the fix, which the track names.
            let mut fields = batch.schema.fields.clone();
            let mut columns = batch.columns;
            for (field, column) in fields.iter().zip(&mut columns) {
                if let ("duration", ColumnArray::Float64 { values, .. }) = (&*field.name, column) {
                    values
                        .iter_mut()
                        .for_each(|v| *v /= TICKS_PER_SECOND as f64);
                }
            }
            fields.remove(0);
            columns.remove(0);
            let schema = ColumnSchema::new(fields).into();
            (RecordBatch::try_new(schema, columns)?, firsts)
        }
        Query::Stays(params, cells) => stays_batch(&fixes, params, cells)?,
    };
    let batch = match &opts.track {
        None => batch,
        Some(name) => {
            if batch.schema.index_of(name).is_some() {
                return Err(invalid(format!(
                    "the track column '{name}' has the name of an output column"
                )));
            }
            let track = name_column(names, firsts.iter().map(|&fix| fixes.rows[fix]));
            let mut fields = batch.schema.fields.clone();
            let mut columns = batch.columns;
            fields.insert(0, ColumnField::new(name, track.data_type(), true));
            columns.insert(0, track);
            RecordBatch::try_new(ColumnSchema::new(fields).into(), columns)?
        }
    };
    let schema = batch.schema.clone();
    let mut from = 0;
    let rows_written = write_batches(opts.format, &schema, writer, || {
        // One batch at least, so an empty result still has a schema.
        if from >= batch.num_rows.max(1) {
            return Ok(None);
        }
        let to = (from + OUTPUT_ROWS).min(batch.num_rows);
        let indices: Vec<usize> = (from..to).collect();
        from += OUTPUT_ROWS;
        let columns = batch.columns.iter().map(|c| c.take(&indices)).collect();
        RecordBatch::try_new(schema.clone(), columns).map(Some)
    })?;
    Ok(TrackSummary {
        rows: rows_written,
        fixes: rows.lon.len(),
        skipped: rows.lon.len() - fixes.rows.len(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    fn run_text(command: TrackCommand, input: &str, list: &[&str]) -> (Vec<Value>, TrackSummary) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fixes.ndjson");
        std::fs::write(&path, input).unwrap();
        let mut full = vec![path.to_str().unwrap()];
        full.extend(list);
        let (opts, _) = parse_args(command, &args(&full)).unwrap();
        let mut out = Vec::new();
        let summary = run(&opts, &mut out).unwrap();
        let text = String::from_utf8(out).unwrap();
        let rows = text.lines().map(|l| serde_json::from_str(l).unwrap());
        (rows.collect(), summary)
    }

    /// Two vessels, out of order, and a fix without a time.
    const FIXES: &str = r#"
        {"id": "b", "lon": 0.05, "lat": 0.0, "ts": "2026-01-01T00:10:00Z"}
        {"id": "b", "lon": 0.0, "lat": 0.0, "ts": "2026-01-01T00:00:00Z"}
        {"id": 7, "lon": 1.0, "lat": 1.0, "ts": 100}
        {"id": 7, "lon": 1.0, "lat": 1.0001, "ts": 400.5}
        {"id": "b", "lon": 0.0, "lat": 0.0}
    "#;

    #[test]
    fn tracks_match_the_core_visits() {
        let (rows, summary) = run_text(
            TrackCommand::Cells,
            FIXES,
            &["--time", "ts", "--track", "id", "-r", "7"],
        );
        assert_eq!((summary.fixes, summary.skipped), (5, 1));
        assert_eq!(rows[0]["id"], "7");
        assert_eq!(rows[0]["enter"], 100_000);
        assert_eq!(rows[0]["exit"], 400_500);
        assert_eq!(rows[0]["duration"], 300.5);
        let b: Vec<_> = rows.iter().filter(|r| r["id"] == "b").collect();
        assert!(b.len() > 2);
        let total: f64 = b.iter().map(|r| r["duration"].as_f64().unwrap()).sum();
        assert!((total - 600.0).abs() < 1e-9);
        assert_eq!(b[0]["enter"], 1_767_225_600_000i64);
        assert_eq!(
            (&b[0]["entered"], &b[0]["exited"]),
            (&false.into(), &true.into())
        );
        for pair in b.windows(2) {
            assert_eq!(pair[0]["exit"], pair[1]["enter"]);
        }
        // A gap shorter than the time between the fixes separates them.
        let (rows, _) = run_text(
            TrackCommand::Cells,
            FIXES,
            &[
                "--time",
                "ts",
                "--track",
                "id",
                "-r",
                "7",
                "--max-gap",
                "300.499",
            ],
        );
        assert!(rows.is_empty());
    }

    #[test]
    fn stays_have_their_center_and_cell() {
        let (rows, _) = run_text(
            TrackCommand::Stays,
            FIXES,
            &[
                "--time",
                "ts",
                "--track",
                "id",
                "--radius",
                "50",
                "--min-duration",
                "300.5",
                "-r",
                "9",
            ],
        );
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["id"], "7");
        assert_eq!(rows[0]["arrive"], 100_000);
        assert_eq!(rows[0]["fixes"], 2);
        let lat = rows[0]["lat"].as_f64().unwrap();
        assert!((lat - 1.00005).abs() < 1e-9);
        let cell = GridKind::H3.cell_at(lat, rows[0]["lon"].as_f64().unwrap(), 9);
        assert_eq!(rows[0]["h3_index"].as_u64(), cell);
    }

    #[test]
    fn whole_number_names_stay_numbers() {
        let input = "{\"v\": 2, \"lon\": 0, \"lat\": 0, \"time\": 0}\n\
                     {\"v\": 2, \"lon\": 0, \"lat\": 0, \"time\": 9}\n";
        let list = ["--track", "v", "--radius", "1", "--min-duration", "1"];
        let (rows, _) = run_text(TrackCommand::Stays, input, &list);
        assert_eq!(rows[0]["v"], 2);
        assert!(rows[0].get("h3_index").is_none());
        let (rows, summary) = run_text(TrackCommand::Stays, "", &list);
        assert!(rows.is_empty());
        assert_eq!(summary, TrackSummary::default());
    }

    #[test]
    fn bad_arguments_are_refused() {
        use TrackCommand::{Cells, Stays};
        for (command, list, message) in [
            (Cells, &["a"][..], "requires -r"),
            (Cells, &["-r", "5"], "requires a Parquet"),
            (Cells, &["a", "-r", "16"], "0..=15"),
            (Cells, &["a", "-r", "5,6"], "one resolution"),
            (Cells, &["a", "-r", "5", "--radius", "4"], "does not apply"),
            (Cells, &["a", "-r", "5", "--max-gap", "-1"], "non-negative"),
            (Stays, &["a", "--radius", "4"], "--min-duration"),
            (Stays, &["a", "--min-duration", "4"], "--radius"),
            (Stays, &["a", "--step", "4"], "does not apply"),
            (Stays, &["a", "--grid", "s2"], "needs -r"),
            (Stays, &["a", "b"], "unexpected stays argument b"),
        ] {
            let error = parse_args(command, &args(list)).unwrap_err().to_string();
            assert!(error.contains(message), "{list:?}: {error}");
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.ndjson");
        std::fs::write(
            &path,
            "{\"enter\": 1, \"lon\": 0, \"lat\": 0, \"time\": 0}\n",
        )
        .unwrap();
        let list = [path.to_str().unwrap(), "-r", "5", "--track", "enter"];
        let (opts, _) = parse_args(Cells, &args(&list)).unwrap();
        let error = run(&opts, &mut Vec::new()).unwrap_err().to_string();
        assert!(error.contains("name of an output column"), "{error}");
    }

    #[test]
    fn a_long_result_keeps_every_visit_in_order() {
        // Back and forth between two cells, so every fix enters one of them.
        let fixes = OUTPUT_ROWS + 1000;
        let input: String = (0..fixes)
            .map(|i| {
                format!(
                    "{{\"lon\": {}, \"lat\": 0, \"time\": {i}}}\n",
                    (i % 2) as f64 * 0.2
                )
            })
            .collect();
        let (rows, summary) = run_text(TrackCommand::Cells, &input, &["-r", "4"]);
        assert_eq!((summary.fixes, summary.skipped), (fixes, 0));
        assert_eq!(rows.len(), summary.rows);
        assert!(rows.len() >= fixes, "{} visits", rows.len());
        assert_eq!(rows[0]["enter"], 0);
        assert_eq!(rows[rows.len() - 1]["exit"], (fixes as i64 - 1) * 1000);
        for pair in rows.windows(2) {
            assert_eq!(pair[0]["exit"], pair[1]["enter"]);
            assert_ne!(pair[0]["h3_index"], pair[1]["h3_index"]);
        }
    }

    #[test]
    fn a_track_without_a_name_has_a_null_one() {
        let input = r#"
            {"v": 2, "lon": 0, "lat": 0, "time": 0}
            {"lon": 1, "lat": 0, "time": 0}
            {"v": 2, "lon": 0, "lat": 0, "time": 9}
            {"v": null, "lon": 1, "lat": 0, "time": 9}
        "#;
        let list = ["--track", "v", "--radius", "1", "--min-duration", "0"];
        for (input, name) in [
            (input.to_owned(), Value::from(2)),
            (input.replace("2", "\"a\""), Value::from("a")),
        ] {
            let (rows, _) = run_text(TrackCommand::Stays, &input, &list);
            let mut found: Vec<_> = rows
                .iter()
                .map(|r| (r["lon"].as_f64().unwrap(), r["v"].clone()))
                .collect();
            found.sort_by(|a, b| a.0.total_cmp(&b.0));
            assert_eq!(found, [(0.0, name), (1.0, Value::Null)]);
        }
    }
}
