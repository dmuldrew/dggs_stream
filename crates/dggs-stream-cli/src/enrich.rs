//! `enrich`: tag points with the statistics of the cells they fall in, such as the land
//! cover or population a raster scan found there, as `enrich_points` does in Python.
//!
//! The cells come from a Parquet file or NDJSON, such as `points`, `jsonl` and `parquet`
//! write; the points from Parquet or NDJSON (stdin for a live feed). Each point is written
//! as one JSON object: its own fields, then the statistics. How a point spread over an
//! accuracy radius combines its cells is in [`dggs_stream_core::enrich`].

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::File;
use std::io::{BufRead, BufReader, Write};

use dggs_stream_core::enrich::{CellLookup, StatColumn, StatKind, HISTOGRAM_COLUMN, NOT_FINITE};
use dggs_stream_core::error::Result;
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::points::{
    point_shares_batch, AccuracyModel, PointsConfig, ACCURACY_COLUMN, LAT_COLUMN, LON_COLUMN,
    MAX_ACCURACY_SAMPLES,
};
use parquet::basic::Type as PhysicalType;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::{reader::RowIter, Field};
use serde::de::IgnoredAny;
use serde_json::{Map, Value};

use crate::input::{self, invalid, PointInput, Target, Wanted};

/// Columns a scan writes that are not statistics of a cell.
const NOT_STATISTICS: [&str; 5] = [
    "resolution",
    "wkb",
    "partial_state",
    "window_start",
    "window_end",
];

/// Parsed `enrich` arguments.
#[derive(Debug, Clone)]
pub struct Options {
    /// A Parquet, Arrow IPC or NDJSON file, or `-` for NDJSON on stdin.
    pub input: String,
    /// The cells: a Parquet file or NDJSON.
    pub cells: String,
    pub grid: Option<GridKind>,
    pub resolution: Option<u8>,
    /// The statistics to add; every number and the histogram by default.
    pub columns: Option<Vec<String>>,
    pub prefix: String,
    /// The name of a field for the fraction of the point in known cells.
    pub coverage: Option<String>,
    pub lon: String,
    pub lat: String,
    pub accuracy: Option<String>,
    config: PointsConfig,
}

/// What a run did, for the summary on stderr.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EnrichSummary {
    pub points: u64,
    /// Points in none of the cells.
    pub unmatched: u64,
}

/// Parse the arguments after `enrich`. Returns the options and the output path, `None` for
/// stdout.
pub fn parse_args(args: &[String]) -> Result<(Options, Option<String>)> {
    let (mut input, mut output, mut cells) = (None, None, None);
    let (mut grid, mut resolution, mut columns) = (None, None, None);
    let (mut prefix, mut coverage) = (String::new(), None);
    let mut lon = LON_COLUMN.to_owned();
    let mut lat = LAT_COLUMN.to_owned();
    let mut accuracy = None;
    let mut config = PointsConfig::new(GridKind::H3, Vec::new());
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        let mut value = || {
            iter.next()
                .ok_or_else(|| invalid(format!("missing value for {arg}")))
        };
        match arg.as_str() {
            "--cells" => cells = Some(value()?.clone()),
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
            "--columns" => {
                columns = Some(
                    value()?
                        .split(',')
                        .map(|c| c.trim().to_owned())
                        .collect::<Vec<_>>(),
                )
            }
            "--prefix" => prefix = value()?.clone(),
            "--coverage" => coverage = Some(value()?.clone()),
            "--lon" => lon = value()?.clone(),
            "--lat" => lat = value()?.clone(),
            "--accuracy" => accuracy = Some(value()?.clone()),
            "--accuracy-model" => {
                let text = value()?;
                config.accuracy.model = AccuracyModel::parse(text).ok_or_else(|| {
                    invalid(format!(
                        "{arg} expects {}, got '{text}'",
                        AccuracyModel::EXPECTED
                    ))
                })?
            }
            "--accuracy-samples" => {
                let text = value()?;
                config.accuracy.samples = text
                    .parse()
                    .ok()
                    .filter(|n| (1..=MAX_ACCURACY_SAMPLES).contains(n))
                    .ok_or_else(|| {
                        invalid(format!(
                            "{arg} expects 1..={MAX_ACCURACY_SAMPLES}, got '{text}'"
                        ))
                    })?
            }
            "--max-accuracy" => {
                let text = value()?;
                let limit = text.parse::<f64>();
                config.max_accuracy = Some(
                    limit.map_err(|_| invalid(format!("{arg} expects a number, got '{text}'")))?,
                )
            }
            "-o" | "--output" => {
                let path = value()?;
                output = (path != "-").then(|| path.clone());
            }
            path if (path == "-" || !path.starts_with('-')) && input.is_none() => {
                input = Some(arg.clone())
            }
            _ => return Err(invalid(format!("unexpected enrich argument {arg}"))),
        }
    }
    let input = input.ok_or_else(|| {
        invalid("enrich requires a Parquet or NDJSON file of points, or - for NDJSON on stdin")
    })?;
    let cells = cells.ok_or_else(|| {
        invalid("enrich requires --cells, a Parquet or NDJSON file of cell statistics")
    })?;
    if accuracy.is_none() && config.max_accuracy.is_some() {
        return Err(invalid("--max-accuracy needs --accuracy"));
    }
    Ok((
        Options {
            input,
            cells,
            grid,
            resolution,
            columns,
            prefix,
            coverage,
            lon,
            lat,
            accuracy,
            config,
        },
        output,
    ))
}

/// The rows of a Parquet file as JSON objects, with fields converted by `value`.
fn parquet_rows(
    path: &str,
    value: impl Fn(&Field) -> Value,
) -> Result<impl Iterator<Item = Result<Map<String, Value>>>> {
    let reader = SerializedFileReader::new(File::open(path)?)
        .map_err(|e| invalid(format!("cannot read Parquet file {path}: {e}")))?;
    Ok(RowIter::from_file_into(Box::new(reader)).map(move |row| {
        let row = row.map_err(|e| invalid(format!("cannot read Parquet input: {e}")))?;
        Ok(row
            .into_columns()
            .into_iter()
            .map(|(name, field)| {
                let value = value(&field);
                (name, value)
            })
            .collect())
    }))
}

/// The rows of a cell table, and its columns of floating point numbers in Parquet.
type CellRows = (Vec<Map<String, Value>>, BTreeMap<String, StatKind>);

/// The cells table: its rows, with [`NOT_FINITE`] for floats that JSON cannot hold, and how
/// its floating point columns combine, where the file gives their type.
fn read_cells(path: &str) -> Result<CellRows> {
    if input::is_parquet(path)? {
        let reader = SerializedFileReader::new(File::open(path)?)
            .map_err(|e| invalid(format!("cannot read Parquet file {path}: {e}")))?;
        let schema = reader.metadata().file_metadata().schema_descr();
        let floats = schema.columns().iter().filter_map(|c| {
            let kind = match c.physical_type() {
                PhysicalType::FLOAT => StatKind::MeanF32,
                PhysicalType::DOUBLE => StatKind::Mean,
                _ => return None,
            };
            Some((c.path().string(), kind))
        });
        let rows = parquet_rows(path, |field| match field {
            Field::Float(v) if !v.is_finite() => NOT_FINITE.into(),
            Field::Double(v) if !v.is_finite() => NOT_FINITE.into(),
            _ => field.to_json_value(),
        })?;
        return Ok((rows.collect::<Result<_>>()?, floats.collect()));
    }
    let mut rows = Vec::new();
    for (index, line) in BufReader::new(File::open(path)?).lines().enumerate() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        rows.push(
            serde_json::from_str(&line)
                .map_err(|e| invalid(format!("{path}: line {}: {e}", index + 1)))?,
        );
    }
    Ok((rows, BTreeMap::new()))
}

/// A cell id: a number (a signed one by its bits) or hexadecimal text.
fn cell_id(value: &Value) -> Option<u64> {
    match value {
        Value::Number(n) => n.as_u64().or_else(|| n.as_i64().map(|v| v as u64)),
        Value::String(text) => {
            let hex = text.trim();
            u64::from_str_radix(hex.strip_prefix("0x").unwrap_or(hex), 16).ok()
        }
        _ => None,
    }
}

/// Index the cells file as `opts` asks.
fn load_cells(opts: &Options) -> Result<CellLookup> {
    let path = &opts.cells;
    let (mut rows, floats) = read_cells(path)?;
    if rows.is_empty() {
        return Err(invalid(format!("{path} holds no cells")));
    }
    let names: BTreeSet<String> = rows.iter().flat_map(|r| r.keys().cloned()).collect();
    let grid = match opts.grid {
        Some(grid) => grid,
        None => {
            let grids = [GridKind::H3, GridKind::A5, GridKind::S2, GridKind::Healpix];
            let mut found = grids
                .into_iter()
                .filter(|g| names.contains(g.index_column_name()));
            match (found.next(), found.next()) {
                (Some(grid), None) => grid,
                _ => {
                    return Err(invalid(format!(
                        "{path} must have one grid index column (h3_index, a5_index, ...); \
                         choose with --grid"
                    )))
                }
            }
        }
    };
    let index = grid.index_column_name();
    if !names.contains(index) {
        return Err(invalid(format!("{path} has no {index} column")));
    }
    let resolution = if names.contains("resolution") {
        let of = |r: &Map<String, Value>| r.get("resolution").and_then(Value::as_u64);
        let present: BTreeSet<u64> = rows.iter().filter_map(of).collect();
        let chosen = match (opts.resolution, present.len()) {
            (Some(r), _) => u64::from(r),
            (None, 1) => present.first().copied().unwrap_or_default(),
            (None, _) => {
                return Err(invalid(format!(
                    "{path} holds resolutions {present:?}: choose one with -r"
                )))
            }
        };
        if !present.contains(&chosen) {
            return Err(invalid(format!(
                "{path} holds resolutions {present:?}, not {chosen}"
            )));
        }
        rows.retain(|r| of(r) == Some(chosen));
        u8::try_from(chosen).unwrap_or(u8::MAX)
    } else {
        opts.resolution
            .ok_or_else(|| invalid(format!("{path} has no resolution column: pass -r")))?
    };
    if resolution > grid.max_resolution() {
        return Err(invalid(format!(
            "resolution {resolution} is outside {}'s range 0..={}",
            grid.label(),
            grid.max_resolution()
        )));
    }
    let ids = rows
        .iter()
        .map(|r| r.get(index).and_then(cell_id))
        .collect::<Option<Vec<u64>>>()
        .ok_or_else(|| invalid(format!("{path}: {index} must hold a cell id in every row")))?;
    let values = |name: &str| -> Vec<Value> {
        rows.iter()
            .map(|r| r.get(name).cloned().unwrap_or(Value::Null))
            .collect()
    };
    let is_number = |v: &Value| v.is_number() || v.is_null();
    let is_scalar = |v: &Value| !v.is_array() && !v.is_object();
    let chosen: Vec<String> = match &opts.columns {
        Some(columns) => columns.clone(),
        None => names
            .iter()
            .filter(|n| *n != index && !NOT_STATISTICS.contains(&n.as_str()))
            .filter(|n| {
                *n == HISTOGRAM_COLUMN || floats.contains_key(*n) || values(n).iter().all(is_number)
            })
            .cloned()
            .collect(),
    };
    let mut columns = Vec::with_capacity(chosen.len());
    for name in chosen {
        if !names.contains(&name) {
            return Err(invalid(format!("{path} has no column '{name}'")));
        }
        if name == index || NOT_STATISTICS.contains(&name.as_str()) {
            return Err(invalid(format!("'{name}' is not a cell statistic")));
        }
        if columns.iter().any(|c: &StatColumn| c.name == name) {
            return Err(invalid(format!("--columns repeats '{name}'")));
        }
        let values = values(&name);
        if name != HISTOGRAM_COLUMN && !values.iter().all(is_scalar) {
            return Err(invalid(format!(
                "column '{name}' holds lists or objects, which cannot be combined"
            )));
        }
        let kind = if let Some(&kind) = floats.get(&name) {
            kind
        } else if values.iter().any(Value::is_f64) {
            StatKind::Mean
        } else {
            StatKind::Mode
        };
        columns.push(StatColumn { name, kind, values });
    }
    let histogram = names
        .contains(HISTOGRAM_COLUMN)
        .then(|| values(HISTOGRAM_COLUMN));
    CellLookup::new(grid, resolution, &ids, columns, histogram)
}

/// Append `row`, a JSON object's text, to `out` as a line with `fields` added at its end.
fn push_row(out: &mut String, row: &str, names: &[String], fields: &[Value]) -> Result<()> {
    let present: HashMap<String, IgnoredAny> =
        serde_json::from_str(row).map_err(|e| invalid(format!("a point is no object: {e}")))?;
    if let Some(name) = names.iter().find(|n| present.contains_key(*n)) {
        return Err(invalid(format!(
            "a point already has a field '{name}': pass --prefix"
        )));
    }
    // An object's text ends with its closing brace.
    let row = row.trim_end();
    out.push_str(row[..row.len() - 1].trim_end());
    for (k, (name, value)) in names.iter().zip(fields).enumerate() {
        if k > 0 || !present.is_empty() {
            out.push(',');
        }
        out.push_str(&format!("{}:{value}", Value::from(name.as_str())));
    }
    out.push_str("}\n");
    Ok(())
}

/// Run `enrich`, writing to `writer`, flushed after each batch of points.
pub fn run(opts: &Options, writer: &mut dyn Write) -> Result<EnrichSummary> {
    let lookup = load_cells(opts)?;
    let mut names: Vec<String> = lookup
        .names()
        .map(|n| format!("{}{n}", opts.prefix))
        .collect();
    names.extend(opts.coverage.clone());
    if names.iter().collect::<BTreeSet<_>>().len() != names.len() {
        return Err(invalid(format!("added fields repeat: {names:?}")));
    }
    let mut config = opts.config.clone();
    config.grid = lookup.grid();
    config.resolutions = vec![lookup.resolution()];
    let mut wanted = vec![
        (opts.lon.clone(), LON_COLUMN),
        (opts.lat.clone(), LAT_COLUMN),
    ];
    wanted.extend(opts.accuracy.clone().map(|a| (a, ACCURACY_COLUMN)));
    let wanted = wanted
        .into_iter()
        .map(|(source, name)| Wanted {
            source,
            name,
            target: Target::Float,
        })
        .collect();

    let mut points = input::open(&opts.input, wanted)?;
    let mut whole = match points {
        PointInput::Parquet(_) => Some(parquet_rows(&opts.input, Field::to_json_value)?),
        PointInput::Ndjson(_) => None,
        _ => {
            return Err(invalid(
                "enrich reads points from Parquet or NDJSON, whose rows it writes back",
            ))
        }
    };
    let mut summary = EnrichSummary::default();
    let mut add = |out: &mut String, row: &str, shares: &[(u64, f64)]| -> Result<()> {
        let (mut fields, coverage) = lookup.enrich(shares)?;
        summary.points += 1;
        summary.unmatched += u64::from(coverage.is_none_or(|c| c <= 0.0));
        if opts.coverage.is_some() {
            fields.push(Value::from(coverage));
        }
        push_row(out, row, &names, &fields)
    };
    while let Some(batch) = points.next().transpose()? {
        let shares = point_shares_batch(&config, &batch)?;
        let mut out = String::new();
        let mut next = 0;
        let mut of_point = |i: usize| {
            let from = next;
            while next < shares.point.len() && shares.point[next] == i as u64 {
                next += 1;
            }
            (from..next)
                .map(|k| (shares.cell[k], shares.fraction[k]))
                .collect::<Vec<_>>()
        };
        match (&points, &mut whole) {
            (PointInput::Ndjson(lines), _) => {
                for (i, row) in lines.rows().enumerate() {
                    add(&mut out, row, &of_point(i))?;
                }
            }
            (_, Some(rows)) => {
                for (i, row) in rows.take(batch.num_rows).enumerate() {
                    add(&mut out, &Value::Object(row?).to_string(), &of_point(i))?;
                }
            }
            _ => unreachable!("a file of rows was opened"),
        }
        writer.write_all(out.as_bytes())?;
        writer.flush()?;
    }
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    fn enrich(points: &str, cells: &str, list: &[&str]) -> Result<Vec<String>> {
        let dir = tempfile::tempdir().unwrap();
        let (p, c) = (dir.path().join("p.ndjson"), dir.path().join("c.ndjson"));
        std::fs::write(&p, points).unwrap();
        std::fs::write(&c, cells).unwrap();
        let files = [p.to_str().unwrap(), "--cells", c.to_str().unwrap()];
        let (opts, _) = parse_args(&args(&[&files[..], list].concat()))?;
        let mut out = Vec::new();
        run(&opts, &mut out)?;
        let text = String::from_utf8(out).unwrap();
        Ok(text.lines().map(str::to_owned).collect())
    }

    /// The shared example: what `enrich_points` gives in Python, which its tests check.
    #[test]
    fn matches_python_on_the_shared_example() {
        let text = include_str!("../../dggs-stream-core/tests/fixtures/enrich_parity.json");
        let example: Value = serde_json::from_str(text).unwrap();
        let lines = |key: &str| -> String {
            let rows = example[key].as_array().unwrap();
            rows.iter().map(|r| format!("{r}\n")).collect()
        };
        for case in example["cases"].as_array().unwrap() {
            let options: Vec<&str> = case["cli"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect();
            let got = enrich(&lines("points"), &lines("cells"), &options).unwrap();
            let expected = case["expected"].as_array().unwrap();
            assert_eq!(got.len(), expected.len());
            for (got, want) in got.iter().zip(expected) {
                let got: Value = serde_json::from_str(got).unwrap();
                for (name, want) in want.as_object().unwrap() {
                    let got = &got[name];
                    let close = match (got.as_f64(), want.as_f64()) {
                        (Some(a), Some(b)) => (a - b).abs() <= 1e-12 * b.abs().max(1.0),
                        _ => got == want,
                    };
                    assert!(close, "{options:?} {name}: {got} is not {want}");
                }
            }
        }
    }

    /// As in Python and DuckDB, a NaN cell makes the mean of a point spread over it NaN (null
    /// in JSON), and a cell without a value does not.
    #[test]
    fn a_nan_cell_from_parquet_is_not_left_out() {
        use parquet::data_type::{DoubleType, Int64Type};
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        let dir = tempfile::tempdir().unwrap();
        let (p, c) = (dir.path().join("p.ndjson"), dir.path().join("c.parquet"));
        std::fs::write(&p, "{\"lon\": 0, \"lat\": 0, \"acc\": 3000}\n").unwrap();
        let schema = "message cells { REQUIRED INT64 h3_index; OPTIONAL DOUBLE mean; }";
        let write = |cells: &[(u64, Option<f64>)]| {
            let schema = parse_message_type(schema).unwrap().into();
            let file = File::create(&c).unwrap();
            let mut writer = SerializedFileWriter::new(file, schema, Default::default()).unwrap();
            let mut group = writer.next_row_group().unwrap();
            let ids: Vec<i64> = cells.iter().map(|c| c.0 as i64).collect();
            let mut column = group.next_column().unwrap().unwrap();
            let typed = column.typed::<Int64Type>();
            typed.write_batch(&ids, None, None).unwrap();
            column.close().unwrap();
            let values: Vec<f64> = cells.iter().filter_map(|c| c.1).collect();
            let levels: Vec<i16> = cells.iter().map(|c| c.1.is_some().into()).collect();
            let mut column = group.next_column().unwrap().unwrap();
            let typed = column.typed::<DoubleType>();
            typed.write_batch(&values, Some(&levels), None).unwrap();
            column.close().unwrap();
            group.close().unwrap();
            writer.close().unwrap();
        };
        let mean = || {
            let files = [p.to_str().unwrap(), "--cells", c.to_str().unwrap()];
            let flags = ["-r", "7", "--accuracy", "acc"];
            let (opts, _) = parse_args(&args(&[&files[..], &flags].concat())).unwrap();
            let mut out = Vec::new();
            run(&opts, &mut out).unwrap();
            serde_json::from_slice::<Value>(&out).unwrap()["mean"].clone()
        };
        let here = GridKind::H3.cell_at(0.0, 0.0, 7).unwrap();
        let near = GridKind::H3.cell_at(0.02, 0.02, 7).unwrap();
        assert_ne!(here, near);
        write(&[(here, Some(3.0)), (near, None)]);
        assert_eq!(mean(), 3.0);
        write(&[(here, Some(3.0)), (near, Some(f64::NAN))]);
        assert_eq!(mean(), Value::Null);
        write(&[(near, Some(f64::NAN))]);
        assert_eq!(mean(), Value::Null);
    }

    #[test]
    fn rows_keep_their_own_text() {
        let cell = GridKind::H3.cell_at(0.0, 0.0, 5).unwrap();
        let cells = format!("{{\"h3_index\": \"{cell:x}\", \"n\": 3, \"name\": \"sea\"}}\n");
        let points = "{\"z\": {\"a\": \"}\"}, \"lon\": 0, \"lat\": 0.0 }\n{}\n";
        let rows = enrich(points, &cells, &["-r", "5", "--coverage", "part"]).unwrap();
        assert_eq!(
            rows,
            [
                r#"{"z": {"a": "}"}, "lon": 0, "lat": 0.0,"n":3,"part":1.0}"#,
                r#"{"n":null,"part":null}"#
            ]
        );
        let list = ["-r", "5", "--columns", "name", "--prefix", "c_"];
        let rows = enrich(points, &cells, &list).unwrap();
        assert!(rows[0].ends_with(r#","c_name":"sea"}"#), "{}", rows[0]);
    }

    #[test]
    fn unusable_cells_and_options_are_refused() {
        let point = "{\"lon\": 0, \"lat\": 0, \"n\": 1}\n";
        let one = "{\"h3_index\": 1, \"resolution\": 5, \"n\": 3, \"l\": [1]}\n";
        let two = one.replace('5', "6");
        for (cells, list, message) in [
            (one.to_owned(), &[][..], "already has a field 'n'"),
            (format!("{one}{two}"), &[], "choose one with -r"),
            (one.to_owned(), &["-r", "7"], "not 7"),
            (one.to_owned(), &["--columns", "x"], "no column 'x'"),
            (one.to_owned(), &["--columns", "resolution"], "not a cell"),
            (one.to_owned(), &["--columns", "l"], "cannot be combined"),
            (one.to_owned(), &["--columns", "n,n"], "repeats 'n'"),
            (
                format!("{one}{one}"),
                &["--prefix", "c_"],
                "each cell may appear once",
            ),
            ("{\"h3_index\": 1, \"n\": 3}".into(), &[], "pass -r"),
            ("{\"n\": 3}".into(), &[], "one grid index column"),
            (String::new(), &[], "holds no cells"),
            (one.to_owned(), &["--max-accuracy", "5"], "needs --accuracy"),
        ] {
            let error = enrich(point, &cells, list).unwrap_err().to_string();
            assert!(error.contains(message), "{list:?}: {error}");
        }
    }

    #[test]
    fn points_in_no_cell_are_counted() {
        let dir = tempfile::tempdir().unwrap();
        let (p, c) = (dir.path().join("p.ndjson"), dir.path().join("c.ndjson"));
        let cell = GridKind::H3.cell_at(0.0, 0.0, 5).unwrap();
        std::fs::write(&c, format!("{{\"h3_index\": {cell}, \"n\": 3}}\n")).unwrap();
        // Two in the cell, one far from it and two without a position.
        let points = "{\"lon\": 0, \"lat\": 0}\n{\"lon\": 9, \"lat\": 9}\n\
                      {\"lon\": 0, \"lat\": 0}\n{\"lat\": 0}\n{}\n";
        std::fs::write(&p, points).unwrap();
        let files = [p.to_str().unwrap(), "--cells", c.to_str().unwrap()];
        let (opts, _) = parse_args(&args(&[&files[..], &["-r", "5"]].concat())).unwrap();
        let summary = run(&opts, &mut Vec::new()).unwrap();
        assert_eq!((summary.points, summary.unmatched), (5, 3));
    }

    #[test]
    fn single_precision_cells_give_single_precision_means() {
        use parquet::data_type::{FloatType, Int64Type};
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        let dir = tempfile::tempdir().unwrap();
        let (p, c) = (dir.path().join("p.ndjson"), dir.path().join("c.parquet"));
        std::fs::write(&p, "{\"lon\": 0, \"lat\": 0, \"acc\": 3000}\n").unwrap();
        let here = GridKind::H3.cell_at(0.0, 0.0, 7).unwrap();
        let near = GridKind::H3.cell_at(0.02, 0.02, 7).unwrap();
        let schema = "message cells { REQUIRED INT64 h3_index; REQUIRED FLOAT mean; }";
        let schema = parse_message_type(schema).unwrap().into();
        let file = File::create(&c).unwrap();
        let mut writer = SerializedFileWriter::new(file, schema, Default::default()).unwrap();
        let mut group = writer.next_row_group().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        let typed = column.typed::<Int64Type>();
        typed
            .write_batch(&[here as i64, near as i64], None, None)
            .unwrap();
        column.close().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        let typed = column.typed::<FloatType>();
        typed.write_batch(&[0.1, 0.7], None, None).unwrap();
        column.close().unwrap();
        group.close().unwrap();
        writer.close().unwrap();

        let files = [p.to_str().unwrap(), "--cells", c.to_str().unwrap()];
        let flags = ["-r", "7", "--accuracy", "acc", "-o", "-"];
        let (opts, out) = parse_args(&args(&[&files[..], &flags].concat())).unwrap();
        assert_eq!(out, None, "- is stdout");
        let mut out = Vec::new();
        run(&opts, &mut out).unwrap();
        let mean = serde_json::from_slice::<Value>(&out).unwrap()["mean"]
            .as_f64()
            .unwrap();
        assert!(mean > 0.1 && mean < 0.7, "a mean of both cells: {mean}");
        assert_eq!(mean, f64::from(mean as f32));
    }
}
