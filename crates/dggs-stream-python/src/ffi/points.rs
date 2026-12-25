//! `points_to_cells`: aggregate a stream of WGS84 points onto DGGS cells.

use std::ffi::c_char;
use std::ptr;
use std::sync::Arc;
use std::time::Duration;

use dggs_stream_core::aggregator::multi_horizon::{CompactionRule, QuantileTarget};
use dggs_stream_core::columnar::{ArrowArrayStream, ArrowStreamBatches, ColumnSchema, RecordBatch};
use dggs_stream_core::error::{catch_unwind_or, DggsStreamError, Result};
use dggs_stream_core::points::{
    point_shares_batch, point_shares_schema, AccuracyModel, PointAggregator, PointKind,
    PointsConfig, WindowedPointAggregator, MAX_ACCURACY_SAMPLES,
};
use dggs_stream_core::scalar_ops::try_parse_resolutions_str_for;
use dggs_stream_core::source::{
    EventTimeBatches, EventTimeWindows, PartitionWatermarks, PointBatches, PointOrder,
    DEFAULT_MAX_LATE_FRACTION, UNBOUNDED_LATENESS,
};
use dggs_stream_core::GridKind;
use serde_json::Value;

use crate::ffi::{ffi_call, opt_cstr, set_c_err};

fn invalid(msg: impl Into<String>) -> DggsStreamError {
    DggsStreamError::InvalidParameter(msg.into())
}

/// Options of a point scan, from a JSON object.
struct PointOptions {
    config: PointsConfig,
    order: PointOrder,
    columns: Option<Vec<String>>,
    /// Event-time windows (tumbling, sliding or sessions), read from an Int64 `time`
    /// column.
    windows: Option<EventTimeWindows>,
    /// With windows: a watermark per feed partition, read from an Int64 `partition` column.
    watermarks: Option<PartitionWatermarks>,
    /// With windows: fail when more than this fraction of the timed points are late.
    max_late_fraction: f64,
}

/// Options `points_to_cells` takes.
const SCAN_OPTIONS: &[&str] = &[
    "grid",
    "resolutions",
    "kind",
    "quantiles",
    "min_count",
    "columns",
    "accuracy_model",
    "accuracy_samples",
    "max_accuracy",
    "order",
    "partial",
    "aggregation_budget_mb",
    "window",
    "allowed_lateness",
    "max_late_fraction",
    "slide",
    "session_gap",
    "partitioned",
    "partitions",
    "idle_timeout",
    "compact",
    "compaction_tolerance",
];

/// Options `point_shares` takes.
const SHARE_OPTIONS: &[&str] = &[
    "grid",
    "resolutions",
    "accuracy_model",
    "accuracy_samples",
    "max_accuracy",
];

fn parse_options(json: Option<&str>) -> Result<PointOptions> {
    parse_options_for(json, SCAN_OPTIONS, "points_to_cells")
}

fn parse_options_for(json: Option<&str>, known: &[&str], what: &str) -> Result<PointOptions> {
    let value: Value = match json {
        Some(s) => serde_json::from_str(s).map_err(|e| invalid(format!("invalid options: {e}")))?,
        None => Value::Object(Default::default()),
    };
    let obj = value
        .as_object()
        .ok_or_else(|| invalid("options must be a JSON object"))?;
    if let Some(key) = obj.keys().find(|k| !known.contains(&k.as_str())) {
        return Err(invalid(format!("unknown {what} option '{key}'")));
    }
    let text = |key: &str| -> Result<Option<String>> {
        match obj.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(s)) => Ok(Some(s.clone())),
            Some(Value::Number(n)) => Ok(Some(n.to_string())),
            Some(Value::Array(items)) => items
                .iter()
                .map(|item| match item {
                    Value::String(s) => Ok(s.clone()),
                    Value::Number(n) => Ok(n.to_string()),
                    _ => Err(invalid(format!(
                        "'{key}' entries must be strings or numbers"
                    ))),
                })
                .collect::<Result<Vec<_>>>()
                .map(|parts| Some(parts.join(","))),
            Some(_) => Err(invalid(format!("'{key}' must be a string, number or list"))),
        }
    };

    let grid_name = text("grid")?.unwrap_or_else(|| "h3".into());
    let grid = GridKind::parse(&grid_name)
        .ok_or_else(|| invalid(format!("unknown grid '{grid_name}'")))?;
    let res_spec = text("resolutions")?.ok_or_else(|| invalid("'resolutions' is required"))?;
    let resolutions = try_parse_resolutions_str_for(grid, &res_spec).ok_or_else(|| {
        invalid(format!(
            "invalid resolutions '{res_spec}' for {} (range 0..={})",
            grid.label(),
            grid.max_resolution()
        ))
    })?;
    let mut config = PointsConfig::new(grid, resolutions);
    config.kind = match text("kind")?.as_deref() {
        None | Some("continuous") => PointKind::Continuous,
        Some("categorical") => PointKind::Categorical,
        Some(other) => {
            return Err(invalid(format!(
                "kind must be 'continuous' or 'categorical', got '{other}'"
            )))
        }
    };
    if let Some(spec) = text("quantiles")? {
        config.quantiles = QuantileTarget::parse_list(&spec)?;
    }
    config.min_count = match obj.get("min_count") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            v.as_f64()
                .ok_or_else(|| invalid("'min_count' must be a number"))?,
        ),
    };
    if let Some(model) = text("accuracy_model")? {
        config.accuracy.model = AccuracyModel::parse(&model).ok_or_else(|| {
            invalid(format!(
                "accuracy_model must be {}, got '{model}'",
                AccuracyModel::EXPECTED
            ))
        })?;
    }
    match obj.get("accuracy_samples") {
        None | Some(Value::Null) => {}
        Some(v) => {
            config.accuracy.samples = v
                .as_u64()
                .and_then(|n| u16::try_from(n).ok())
                .filter(|n| (1..=MAX_ACCURACY_SAMPLES).contains(n))
                .ok_or_else(|| {
                    invalid(format!(
                        "accuracy_samples must be an integer in 1..={MAX_ACCURACY_SAMPLES}"
                    ))
                })?;
        }
    }
    config.max_accuracy = match obj.get("max_accuracy") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            v.as_f64()
                .ok_or_else(|| invalid("'max_accuracy' must be a number"))?,
        ),
    };
    match obj.get("aggregation_budget_mb") {
        None | Some(Value::Null) => {}
        Some(v) => {
            config.aggregation_budget_bytes = v
                .as_u64()
                .filter(|&mb| mb > 0)
                .and_then(|mb| usize::try_from(mb).ok())
                .and_then(|mb| mb.checked_mul(1024 * 1024))
                .ok_or_else(|| invalid("'aggregation_budget_mb' must be a positive integer"))?;
        }
    }
    config.partial = match obj.get("partial") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(invalid("'partial' must be true or false")),
    };
    config.compact = match text("compact")? {
        None => None,
        Some(rule) => CompactionRule::parse(&rule).ok_or_else(|| {
            invalid(format!(
                "compact must be {}, got '{rule}'",
                CompactionRule::EXPECTED
            ))
        })?,
    };
    if let Some(v) = obj.get("compaction_tolerance").filter(|v| !v.is_null()) {
        config.compaction_tolerance = v
            .as_f64()
            .ok_or_else(|| invalid("'compaction_tolerance' must be a number"))?;
    }
    let order = match text("order")? {
        None => PointOrder::Unordered,
        Some(spec) => PointOrder::parse(&spec).ok_or_else(|| {
            invalid(format!(
                "order must be 'none' or 'north_to_south', got '{spec}'"
            ))
        })?,
    };
    let ticks = |key: &str| -> Result<Option<i64>> {
        match obj.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(v) => v
                .as_i64()
                .map(Some)
                .ok_or_else(|| invalid(format!("'{key}' must be an integer number of time units"))),
        }
    };
    // An integer number of time units, or "unbounded": every window open until the end.
    let lateness = match obj.get("allowed_lateness") {
        Some(Value::String(s)) if s.eq_ignore_ascii_case("unbounded") => Some(UNBOUNDED_LATENESS),
        _ => ticks("allowed_lateness")?,
    };
    let max_late_fraction = match obj.get("max_late_fraction") {
        None | Some(Value::Null) => None,
        Some(v) => match v.as_f64() {
            Some(f) if (0.0..=1.0).contains(&f) => Some(f),
            _ => {
                return Err(invalid(
                    "'max_late_fraction' must be a number between 0 and 1",
                ))
            }
        },
    };
    let windows = match (ticks("window")?, ticks("slide")?, ticks("session_gap")?) {
        (None, None, None) => {
            if lateness.is_some() {
                return Err(invalid(
                    "'allowed_lateness' needs 'window' or 'session_gap'",
                ));
            }
            if max_late_fraction.is_some() {
                return Err(invalid(
                    "'max_late_fraction' needs 'window' or 'session_gap'",
                ));
            }
            None
        }
        (None, Some(_), _) => return Err(invalid("'slide' needs 'window'")),
        (Some(_), _, Some(_)) => {
            return Err(invalid("pass 'window' or 'session_gap', not both"));
        }
        (Some(size), slide, None) => Some(EventTimeWindows::sliding(
            size,
            slide.unwrap_or(size),
            lateness.unwrap_or(0),
        )?),
        (None, None, Some(gap)) => Some(EventTimeWindows::session(gap, lateness.unwrap_or(0))?),
    };
    if windows.is_some() && order != PointOrder::Unordered {
        return Err(invalid(
            "windowed points are read in arrival order: leave 'order' unset",
        ));
    }
    let watermarks = match obj.get("partitioned") {
        None | Some(Value::Null) | Some(Value::Bool(false)) => None,
        Some(Value::Bool(true)) => Some(PartitionWatermarks {
            expected: ticks("partitions")?
                .map(|n| usize::try_from(n).map_err(|_| invalid("'partitions' must be positive")))
                .transpose()?,
            idle_timeout: match obj.get("idle_timeout") {
                None | Some(Value::Null) => None,
                Some(v) => Some(
                    v.as_f64()
                        .and_then(|s| Duration::try_from_secs_f64(s).ok())
                        .ok_or_else(|| invalid("'idle_timeout' must be a number of seconds"))?,
                ),
            },
        }),
        Some(_) => return Err(invalid("'partitioned' must be true or false")),
    };
    if watermarks.is_some() && windows.is_none() {
        return Err(invalid("'partitioned' needs 'window' or 'session_gap'"));
    }
    let columns = text("columns")?.map(|s| {
        s.split(',')
            .map(|c| c.trim().to_string())
            .filter(|c| !c.is_empty())
            .collect()
    });
    Ok(PointOptions {
        config,
        order,
        columns,
        windows,
        watermarks,
        max_late_fraction: max_late_fraction.unwrap_or(DEFAULT_MAX_LATE_FRACTION),
    })
}

/// A point scan read one output batch at a time: the input stream, the aggregator and the
/// output projection.
pub struct PyPointsReader {
    scan: Scan,
    projection: Option<Vec<usize>>,
    schema: Arc<ColumnSchema>,
}

/// A point scan over all the input, or per event-time window.
enum Scan {
    Whole {
        aggregator: PointAggregator,
        source: PointBatches<ArrowStreamBatches>,
    },
    Windowed {
        aggregator: WindowedPointAggregator,
        source: EventTimeBatches<ArrowStreamBatches>,
    },
}

impl Scan {
    fn next(&mut self, projection: Option<&[usize]>) -> Result<Option<RecordBatch>> {
        match self {
            Scan::Whole { aggregator, source } => aggregator.next_output(source, projection),
            Scan::Windowed { aggregator, source } => aggregator.next_output(source, projection),
        }
    }

    /// Points skipped: invalid coordinate, value or weight, radius above `max_accuracy`,
    /// or a null time.
    fn skipped(&self) -> u64 {
        match self {
            Scan::Whole { aggregator, .. } => aggregator.skipped(),
            Scan::Windowed { aggregator, source } => aggregator.skipped() + source.untimed(),
        }
    }

    fn peak_cells(&self) -> usize {
        match self {
            Scan::Whole { aggregator, .. } => aggregator.peak_cell_count(),
            Scan::Windowed { aggregator, .. } => aggregator.peak_cell_count(),
        }
    }

    fn spills(&self) -> (u64, u64) {
        match self {
            Scan::Whole { aggregator, .. } => (
                aggregator.spill_run_count(),
                aggregator.spill_bytes_written(),
            ),
            Scan::Windowed { aggregator, .. } => (
                aggregator.spill_run_count(),
                aggregator.spill_bytes_written(),
            ),
        }
    }
}

/// Open a lazy point scan.
///
/// `input` is an `ArrowArrayStream` of Float64 columns `lon` and `lat` (degrees, WGS84) and
/// optionally `value` (Float64, or Int64 class codes), `weight` and `accuracy` (radius in
/// meters). It is moved: on return the caller's struct is marked released, whatever the
/// outcome. `options` is a JSON object with `resolutions` (required), `grid`, `kind`
/// (`continuous` or `categorical`), `quantiles`, `min_count`, `columns`, `accuracy_model`
/// (`disk`, `gaussian` or `exact`), `accuracy_samples`, `max_accuracy` (meters), `order` (`none`
/// or `north_to_south`), `partial`, `aggregation_budget_mb`, and `window`, `slide`,
/// `session_gap` and `allowed_lateness` (integer time units): with `window` or
/// `session_gap`, `input` also has an Int64 `time` column, read in arrival order, and cells
/// are emitted per tumbling window (sliding with `slide`, or per session of each cell with
/// `session_gap`) with `window_start` and `window_end` columns. With `partitioned` true, an
/// Int64 `partition` column gives each point's feed partition: the watermark follows the
/// slowest of the `partitions` expected, leaving out those that sent nothing for
/// `idle_timeout` seconds. `compact` (`true` or `identical`) and `compaction_tolerance`
/// merge complete sets of cells into their parent. Nothing is read from `input` until the first
/// `dggs_stream_py_points_next`. Free the reader with `dggs_stream_py_points_free`.
///
/// # Safety
/// `input` must be null or point to a valid `ArrowArrayStream`; `options` must be NULL or
/// NUL-terminated.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_points_open(
    input: *mut ArrowArrayStream,
    options: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut PyPointsReader {
    // SAFETY: `out_err` meets `set_c_err`'s contract and `options` is null or NUL-terminated
    // (caller contract). Non-null `input` is a valid stream that we take over with move
    // semantics: the struct is copied out and the caller's copy loses its `release`, so it
    // is released exactly once, by `owned` (or the reader that takes it).
    unsafe {
        if input.is_null() {
            set_c_err(out_err, "input stream is NULL");
            return ptr::null_mut();
        }
        if (*input).release.is_none() {
            set_c_err(out_err, "input stream is already released");
            return ptr::null_mut();
        }
        let owned = ptr::read(input);
        (*input).release = None;
        let options = opt_cstr(options);
        ffi_call("points_open", out_err, move || {
            let PointOptions {
                config,
                order,
                columns,
                windows,
                watermarks,
                max_late_fraction,
            } = parse_options(options.as_deref())?;
            let windowed = match windows {
                Some(windows) => Some((
                    WindowedPointAggregator::new(config.clone(), windows)?,
                    windows,
                )),
                None => None,
            };
            let aggregator = PointAggregator::new(config)?;
            let full = match &windowed {
                Some((windowed, _)) => windowed.schema()?,
                None => aggregator.schema(),
            };
            let projection = match columns {
                None => None,
                Some(names) => Some(
                    names
                        .iter()
                        .map(|name| {
                            full.index_of(name)
                                .ok_or_else(|| invalid(format!("unknown output column '{name}'")))
                        })
                        .collect::<Result<Vec<_>>>()?,
                ),
            };
            let (scan, schema) = match windowed {
                Some((aggregator, windows)) => {
                    let schema = aggregator.output_schema(projection.as_deref())?;
                    let mut source = EventTimeBatches::new(owned.into_batches()?, windows)
                        .with_max_late_fraction(max_late_fraction)?;
                    if let Some(watermarks) = watermarks {
                        source = source.with_partitions(watermarks)?;
                    }
                    (Scan::Windowed { aggregator, source }, schema)
                }
                None => {
                    let schema = aggregator.output_schema(projection.as_deref())?;
                    let source = PointBatches::new(owned.into_batches()?, order);
                    (Scan::Whole { aggregator, source }, schema)
                }
            };
            Ok(Box::into_raw(Box::new(PyPointsReader {
                scan,
                projection,
                schema: Arc::new(schema),
            })))
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// The output schema of a point scan, as a stream with no batches (free with
/// `dggs_stream_py_free_arrow_stream`).
///
/// # Safety
/// `reader` must be null or a live reader from `dggs_stream_py_points_open`.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_points_schema(
    reader: *const PyPointsReader,
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: non-null `reader` is live and not used concurrently (caller contract);
    // `out_err` meets `set_c_err`'s contract.
    unsafe {
        let Some(reader) = reader.as_ref() else {
            set_c_err(out_err, "points reader is NULL");
            return ptr::null_mut();
        };
        let stream =
            ArrowArrayStream::from_iterator(Arc::clone(&reader.schema), std::iter::empty());
        Box::into_raw(Box::new(stream))
    }
}

/// The next batch of completed cells, as a stream of one batch (free with
/// `dggs_stream_py_free_arrow_stream`), reading as much input as it takes. NULL at the end
/// of the scan, or on error, when `out_err` is set; the scan then ends.
///
/// With `order` `north_to_south`, each batch holds the cells completed since the last,
/// sorted by resolution and cell id; otherwise every cell completes at the end of the
/// input, in one batch so sorted.
///
/// # Safety
/// `reader` must be null or a live reader from `dggs_stream_py_points_open`, not used
/// concurrently.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_points_next(
    reader: *mut PyPointsReader,
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: non-null `reader` is live and not used concurrently (caller contract), so a
    // unique borrow is valid for this call; `out_err` meets `set_c_err`'s contract.
    unsafe {
        let Some(reader) = reader.as_mut() else {
            set_c_err(out_err, "points reader is NULL");
            return ptr::null_mut();
        };
        ffi_call("points_next", out_err, || {
            let next = reader.scan.next(reader.projection.as_deref())?;
            Ok(next.map_or(ptr::null_mut(), |batch| {
                Box::into_raw(Box::new(ArrowArrayStream::from_iterator(
                    Arc::clone(&reader.schema),
                    std::iter::once(Ok(batch)),
                )))
            }))
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// Counters of a point scan so far: points skipped (invalid coordinate, value or weight,
/// or an accuracy above `max_accuracy`) and the most cells held open at once. Final once
/// `dggs_stream_py_points_next` has returned NULL.
///
/// # Safety
/// `reader` must be null or a live reader from `dggs_stream_py_points_open`;
/// `out_skipped` and `out_peak_cells` must be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_points_stats(
    reader: *const PyPointsReader,
    out_skipped: *mut u64,
    out_peak_cells: *mut u64,
) {
    // SAFETY: as the caller contract states.
    unsafe {
        let Some(reader) = reader.as_ref() else {
            return;
        };
        if let Some(out) = out_skipped.as_mut() {
            *out = reader.scan.skipped();
        }
        if let Some(out) = out_peak_cells.as_mut() {
            *out = reader.scan.peak_cells() as u64;
        }
    }
}

/// Spill counters of a point scan so far: sorted runs written to disk because its open
/// cells outgrew `aggregation_budget_mb`, and the bytes written (merges included).
///
/// # Safety
/// `reader` must be null or a live reader from `dggs_stream_py_points_open`;
/// `out_runs` and `out_bytes` must be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_points_spill_stats(
    reader: *const PyPointsReader,
    out_runs: *mut u64,
    out_bytes: *mut u64,
) {
    // SAFETY: as the caller contract states.
    unsafe {
        let Some(reader) = reader.as_ref() else {
            return;
        };
        let (runs, bytes) = reader.scan.spills();
        if let Some(out) = out_runs.as_mut() {
            *out = runs;
        }
        if let Some(out) = out_bytes.as_mut() {
            *out = bytes;
        }
    }
}

/// Window counters of a windowed point scan so far: points dropped as late (their window
/// had closed when they arrived) and windows emitted. Zero for a scan without windows.
///
/// # Safety
/// `reader` must be null or a live reader from `dggs_stream_py_points_open`;
/// `out_late` and `out_windows` must be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_points_window_stats(
    reader: *const PyPointsReader,
    out_late: *mut u64,
    out_windows: *mut u64,
) {
    // SAFETY: as the caller contract states.
    unsafe {
        let Some(reader) = reader.as_ref() else {
            return;
        };
        let (late, windows) = match &reader.scan {
            Scan::Whole { .. } => (0, 0),
            Scan::Windowed { aggregator, source } => (source.late(), aggregator.windows_emitted()),
        };
        if let Some(out) = out_late.as_mut() {
            *out = late;
        }
        if let Some(out) = out_windows.as_mut() {
            *out = windows;
        }
    }
}

/// Free a reader from `dggs_stream_py_points_open`, releasing its input stream.
///
/// # Safety
/// `reader` must be null or returned by `dggs_stream_py_points_open`, and freed once.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_points_free(reader: *mut PyPointsReader) {
    // SAFETY: non-null `reader` came from `Box::into_raw` in `dggs_stream_py_points_open`
    // and is freed once (caller contract).
    unsafe {
        if !reader.is_null() {
            let reader = Box::from_raw(reader);
            catch_unwind_or((), || drop(reader));
        }
    }
}

/// The cells each point of `input` falls in: one row per (point, resolution, cell) with the
/// fraction of the point in the cell, before any aggregation (`point_shares`).
///
/// `input` is an `ArrowArrayStream` of Float64 columns `lon` and `lat` and optionally
/// `accuracy` (meters). It is moved: on return the caller's struct is marked released,
/// whatever the outcome. `options` is a JSON object with `resolutions` (required), `grid`,
/// `accuracy_model`, `accuracy_samples` and `max_accuracy`. Returns a stream (free with
/// `dggs_stream_py_free_arrow_stream`) of one batch per input batch, with columns `point`
/// (the row's index in the whole input), `resolution`, the grid's index column and
/// `fraction`, in point, resolution and cell order. Points with an invalid coordinate or a
/// radius above `max_accuracy` have no rows.
///
/// # Safety
/// `input` must be null or point to a valid `ArrowArrayStream`; `options` must be NULL or
/// NUL-terminated.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_point_shares(
    input: *mut ArrowArrayStream,
    options: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: as for `dggs_stream_py_points_open`: the stream is moved out of `input` and
    // released once, by the iterator that takes it.
    unsafe {
        if input.is_null() {
            set_c_err(out_err, "input stream is NULL");
            return ptr::null_mut();
        }
        if (*input).release.is_none() {
            set_c_err(out_err, "input stream is already released");
            return ptr::null_mut();
        }
        let owned = ptr::read(input);
        (*input).release = None;
        let options = opt_cstr(options);
        ffi_call("point_shares", out_err, move || {
            let PointOptions { config, .. } =
                parse_options_for(options.as_deref(), SHARE_OPTIONS, "point_shares")?;
            config.validate()?;
            let schema = point_shares_schema(config.grid);
            let mut offset = 0u64;
            let mut out = Vec::new();
            for batch in owned.into_batches()? {
                let batch = batch?;
                let rows = batch.num_rows as u64;
                out.push(point_shares_batch(&config, &batch)?.into_batch(config.grid, offset)?);
                offset += rows;
            }
            Ok(Box::into_raw(Box::new(ArrowArrayStream::from_iterator(
                schema,
                out.into_iter().map(Ok),
            ))))
        })
        .unwrap_or(ptr::null_mut())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options_parse_and_reject_unknown_keys() {
        let opts = parse_options(Some(
            r#"{"grid":"s2","resolutions":[8,10],"kind":"categorical","min_count":2,"columns":["s2_index","total_count"]}"#,
        ))
        .unwrap();
        assert_eq!(opts.config.grid, GridKind::S2);
        assert_eq!(opts.config.resolutions, vec![8, 10]);
        assert_eq!(opts.config.kind, PointKind::Categorical);
        assert_eq!(opts.config.min_count, Some(2.0));
        assert_eq!(opts.columns.unwrap(), ["s2_index", "total_count"]);

        let spread = parse_options(Some(
            r#"{"resolutions":"5","accuracy_model":"gaussian","accuracy_samples":64}"#,
        ))
        .unwrap();
        assert_eq!(spread.config.accuracy.model, AccuracyModel::Gaussian);
        assert_eq!(spread.config.accuracy.samples, 64);
        assert_eq!(spread.order, PointOrder::Unordered);
        let ordered = parse_options(Some(
            r#"{"resolutions":"5","order":"north_to_south","max_accuracy":250}"#,
        ))
        .unwrap();
        assert_eq!(ordered.order, PointOrder::NorthToSouth);
        assert_eq!(ordered.config.max_accuracy, Some(250.0));
        assert!(parse_options(Some(r#"{"resolutions":"5","order":"south"}"#)).is_err());
        assert!(
            parse_options(Some(r#"{"resolutions":"5","partial":true}"#))
                .unwrap()
                .config
                .partial
        );
        assert!(parse_options(Some(r#"{"resolutions":"5","partial":1}"#)).is_err());
        let shares = r#"{"resolutions":"5","kind":"categorical"}"#;
        assert!(parse_options_for(Some(shares), SHARE_OPTIONS, "point_shares").is_err());
        assert!(parse_options(Some(r#"{"resolutions":"5","accuracy_samples":0}"#)).is_err());
        assert!(parse_options(Some(r#"{"resolutions":"5","accuracy_model":"box"}"#)).is_err());
        assert!(parse_options(Some(r#"{"resolutions":"5","bogus":1}"#)).is_err());
        let windowed = parse_options(Some(
            r#"{"resolutions":"5","window":60,"allowed_lateness":5}"#,
        ))
        .unwrap();
        assert_eq!(
            windowed.windows,
            Some(EventTimeWindows::new(60, 5).unwrap())
        );
        assert!(parse_options(Some(r#"{"resolutions":"5"}"#))
            .unwrap()
            .windows
            .is_none());
        assert!(parse_options(Some(r#"{"resolutions":"5","allowed_lateness":5}"#)).is_err());
        assert!(parse_options(Some(r#"{"resolutions":"5","window":0}"#)).is_err());
        let sliding = parse_options(Some(r#"{"resolutions":"5","window":60,"slide":20}"#))
            .unwrap()
            .windows
            .unwrap();
        assert_eq!(sliding, EventTimeWindows::sliding(60, 20, 0).unwrap());
        let session = parse_options(Some(r#"{"resolutions":"5","session_gap":30}"#))
            .unwrap()
            .windows
            .unwrap();
        assert!(session.is_session());
        assert!(parse_options(Some(r#"{"resolutions":"5","slide":20}"#)).is_err());
        assert!(
            parse_options(Some(r#"{"resolutions":"5","window":60,"session_gap":20}"#)).is_err()
        );
        assert!(parse_options(Some(r#"{"resolutions":"5","window":60,"slide":90}"#)).is_err());
        assert!(parse_options(Some(r#"{"resolutions":"5","window":1.5}"#)).is_err());
        assert!(parse_options(Some(
            r#"{"resolutions":"5","window":60,"order":"north_to_south"}"#
        ))
        .is_err());
        let partitioned = r#"{"resolutions":"5","window":60,"partitioned":true,"partitions":4,"idle_timeout":1.5}"#;
        assert_eq!(
            parse_options(Some(partitioned)).unwrap().watermarks,
            Some(PartitionWatermarks {
                expected: Some(4),
                idle_timeout: Some(Duration::from_millis(1500)),
            })
        );
        assert!(parse_options(Some(r#"{"resolutions":"5","partitioned":true}"#)).is_err());
        let compact = r#"{"resolutions":"5","compact":"identical","compaction_tolerance":2}"#;
        let compact = parse_options(Some(compact)).unwrap().config;
        assert_eq!(compact.compact, Some(CompactionRule::Identical));
        assert_eq!(compact.compaction_tolerance, 2.0);
        assert!(parse_options(Some(r#"{"resolutions":"5","compact":"some"}"#)).is_err());
        assert!(parse_options(Some(r#"{"grid":"h3"}"#)).is_err());
        assert!(parse_options(Some(r#"{"resolutions":"5","kind":"auto"}"#)).is_err());
    }

    #[test]
    fn released_stream_and_empty_shares_options_are_checked() {
        use std::ffi::{CStr, CString};

        let schema = Arc::new(ColumnSchema::new(vec![]));
        let mut released = ArrowArrayStream::from_iterator(Arc::clone(&schema), std::iter::empty());
        if let Some(rel) = released.release {
            // SAFETY: `rel` is `released`'s own release callback on a live stream.
            unsafe { rel(&mut released) };
        }
        let mut err: *mut c_char = ptr::null_mut();
        // SAFETY: valid test pointers (`&mut released`, `&mut err`); released stream returns error.
        let res = unsafe { dggs_stream_py_points_open(&mut released, ptr::null(), &mut err) };
        assert!(res.is_null());
        assert!(!err.is_null());
        // SAFETY: `err` is an NUL-terminated error string allocated by `dggs_stream_py_points_open`.
        let msg = unsafe { CStr::from_ptr(err) }
            .to_string_lossy()
            .into_owned();
        // SAFETY: `err` was allocated by our FFI error helper and has not been freed yet.
        unsafe { crate::dggs_stream_py_free_string(err) };
        assert!(msg.contains("released"), "{msg}");

        let mut empty_stream = ArrowArrayStream::from_iterator(schema, std::iter::empty());
        let bad_opts = CString::new(r#"{"resolutions":[5],"max_accuracy":-1.0}"#).unwrap();
        let mut err2: *mut c_char = ptr::null_mut();
        // SAFETY: valid live empty stream, valid C string options, and non-null `err2` out-ptr.
        let shares =
            unsafe { dggs_stream_py_point_shares(&mut empty_stream, bad_opts.as_ptr(), &mut err2) };
        assert!(shares.is_null());
        assert!(!err2.is_null());
        // SAFETY: `err2` was allocated by `dggs_stream_py_point_shares` and is freed once.
        unsafe { crate::dggs_stream_py_free_string(err2) };
    }
}
