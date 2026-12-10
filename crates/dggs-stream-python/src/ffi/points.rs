//! `points_to_cells`: aggregate a stream of WGS84 points onto DGGS cells.

use std::ffi::c_char;
use std::ptr;
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::QuantileTarget;
use dggs_stream_core::columnar::ArrowArrayStream;
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::points::{
    AccuracyModel, PointAggregator, PointKind, PointsConfig, MAX_ACCURACY_SAMPLES,
};
use dggs_stream_core::scalar_ops::try_parse_resolutions_str_for;
use dggs_stream_core::GridKind;
use serde_json::Value;

use crate::ffi::{ffi_call, opt_cstr, set_c_err};

fn invalid(msg: impl Into<String>) -> DggsStreamError {
    DggsStreamError::InvalidParameter(msg.into())
}

/// Options of a point scan, from a JSON object.
struct PointOptions {
    config: PointsConfig,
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
    const KNOWN: [&str; 8] = [
        "grid",
        "resolutions",
        "kind",
        "quantiles",
        "min_count",
        "columns",
        "accuracy_model",
        "accuracy_samples",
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
    let columns = text("columns")?.map(|s| {
        s.split(',')
            .map(|c| c.trim().to_string())
            .filter(|c| !c.is_empty())
            .collect()
    });
    Ok(PointOptions { config, columns })
}

/// Aggregate points onto cells.
///
/// `input` is an `ArrowArrayStream` of Float64 columns `lon` and `lat` (degrees, WGS84) and
/// optionally `value`, `weight` and `accuracy` (radius in metres). It is moved: on return
/// the caller's struct is marked released, whatever the outcome. `options` is a JSON object
/// with `resolutions` (required), `grid`, `kind` (`continuous` or `categorical`),
/// `quantiles`, `min_count`, `columns`, `accuracy_model` (`disk` or `gaussian`) and
/// `accuracy_samples`. The input is read one batch at a time. Returns a stream of the cell
/// rows, in the raster scans' schema, sorted by resolution and cell ID (free with
/// `dggs_stream_py_free_arrow_stream`). `out_skipped`, if not NULL, receives the number of
/// points skipped (invalid coordinate, value or weight).
///
/// # Safety
/// `input` must be null or point to a valid `ArrowArrayStream`; `options` must be NULL or
/// NUL-terminated; `out_skipped` must be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_points_to_cells(
    input: *mut ArrowArrayStream,
    options: *const c_char,
    out_skipped: *mut u64,
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: `out_err` meets `set_c_err`'s contract and `options` is null or NUL-terminated
    // (caller contract). Non-null `input` is a valid stream that we take over with move
    // semantics: the struct is copied out and the caller's copy loses its `release`, so it
    // is released exactly once, by `owned`'s `Drop`.
    unsafe {
        if input.is_null() {
            set_c_err(out_err, "input stream is NULL");
            return ptr::null_mut();
        }
        let mut owned = ptr::read(input);
        (*input).release = None;
        let options = opt_cstr(options);
        ffi_call("points_to_cells", out_err, move || {
            let PointOptions { config, columns } = parse_options(options.as_deref())?;
            let mut aggregator = PointAggregator::new(config)?;
            owned.for_each_batch(|batch| aggregator.push_batch(&batch))?;
            drop(owned);
            if !out_skipped.is_null() {
                *out_skipped = aggregator.skipped();
            }
            let projection = match columns {
                None => None,
                Some(names) => {
                    let schema = aggregator.schema();
                    Some(
                        names
                            .iter()
                            .map(|name| {
                                schema.index_of(name).ok_or_else(|| {
                                    invalid(format!("unknown output column '{name}'"))
                                })
                            })
                            .collect::<Result<Vec<_>>>()?,
                    )
                }
            };
            let batch = aggregator.finish(projection.as_deref())?;
            let schema = Arc::clone(&batch.schema);
            let stream = ArrowArrayStream::from_iterator(schema, std::iter::once(Ok(batch)));
            Ok(Box::into_raw(Box::new(stream)))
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
        assert!(parse_options(Some(r#"{"resolutions":"5","accuracy_samples":0}"#)).is_err());
        assert!(parse_options(Some(r#"{"resolutions":"5","accuracy_model":"box"}"#)).is_err());
        assert!(parse_options(Some(r#"{"resolutions":"5","bogus":1}"#)).is_err());
        assert!(parse_options(Some(r#"{"grid":"h3"}"#)).is_err());
        assert!(parse_options(Some(r#"{"resolutions":"5","kind":"auto"}"#)).is_err());
    }
}
