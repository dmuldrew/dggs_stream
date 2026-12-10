//! `points_to_cells`: aggregate a stream of WGS84 points onto DGGS cells.

use std::ffi::c_char;
use std::ptr;
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::QuantileTarget;
use dggs_stream_core::columnar::{ArrowArrayStream, ArrowStreamBatches, ColumnSchema};
use dggs_stream_core::error::{catch_unwind_or, DggsStreamError, Result};
use dggs_stream_core::points::{
    AccuracyModel, PointAggregator, PointKind, PointsConfig, MAX_ACCURACY_SAMPLES,
};
use dggs_stream_core::scalar_ops::try_parse_resolutions_str_for;
use dggs_stream_core::source::{PointBatches, PointOrder};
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
}

fn parse_options(json: Option<&str>) -> Result<PointOptions> {
    let value: Value = match json {
        Some(s) => serde_json::from_str(s).map_err(|e| invalid(format!("invalid options: {e}")))?,
        None => Value::Object(Default::default()),
    };
    let obj = value
        .as_object()
        .ok_or_else(|| invalid("options must be a JSON object"))?;
    const KNOWN: [&str; 10] = [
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
    ];
    if let Some(key) = obj.keys().find(|k| !KNOWN.contains(&k.as_str())) {
        return Err(invalid(format!("unknown points_to_cells option '{key}'")));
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
                "accuracy_model must be 'disk' or 'gaussian', got '{model}'"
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
    let order = match text("order")? {
        None => PointOrder::Unordered,
        Some(spec) => PointOrder::parse(&spec).ok_or_else(|| {
            invalid(format!(
                "order must be 'none' or 'north_to_south', got '{spec}'"
            ))
        })?,
    };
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
    })
}

/// A point scan read one output batch at a time: the input stream, the aggregator and the
/// output projection.
pub struct PyPointsReader {
    aggregator: PointAggregator,
    source: PointBatches<ArrowStreamBatches>,
    projection: Option<Vec<usize>>,
    schema: Arc<ColumnSchema>,
}

/// Open a lazy point scan.
///
/// `input` is an `ArrowArrayStream` of Float64 columns `lon` and `lat` (degrees, WGS84) and
/// optionally `value` (Float64, or Int64 class codes), `weight` and `accuracy` (radius in
/// metres). It is moved: on return the caller's struct is marked released, whatever the
/// outcome. `options` is a JSON object with `resolutions` (required), `grid`, `kind`
/// (`continuous` or `categorical`), `quantiles`, `min_count`, `columns`, `accuracy_model`
/// (`disk` or `gaussian`), `accuracy_samples`, `max_accuracy` (metres) and `order` (`none`
/// or `north_to_south`). Nothing is read from `input` until the first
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
        let owned = ptr::read(input);
        (*input).release = None;
        let options = opt_cstr(options);
        ffi_call("points_open", out_err, move || {
            let PointOptions {
                config,
                order,
                columns,
            } = parse_options(options.as_deref())?;
            let aggregator = PointAggregator::new(config)?;
            let full = aggregator.schema();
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
            let schema = Arc::new(match &projection {
                None => full,
                Some(indices) => full.project(indices)?,
            });
            let source = PointBatches::new(owned.into_batches()?, order);
            Ok(Box::into_raw(Box::new(PyPointsReader {
                aggregator,
                source,
                projection,
                schema,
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
            let next = reader
                .aggregator
                .next_output(&mut reader.source, reader.projection.as_deref())?;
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
            *out = reader.aggregator.skipped();
        }
        if let Some(out) = out_peak_cells.as_mut() {
            *out = reader.aggregator.peak_cell_count() as u64;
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
        assert!(parse_options(Some(r#"{"resolutions":"5","accuracy_samples":0}"#)).is_err());
        assert!(parse_options(Some(r#"{"resolutions":"5","accuracy_model":"box"}"#)).is_err());
        assert!(parse_options(Some(r#"{"resolutions":"5","bogus":1}"#)).is_err());
        assert!(parse_options(Some(r#"{"grid":"h3"}"#)).is_err());
        assert!(parse_options(Some(r#"{"resolutions":"5","kind":"auto"}"#)).is_err());
    }
}
