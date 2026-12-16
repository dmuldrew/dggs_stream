//! `rollup_k_anonymous`: adaptive-resolution k-anonymity rollups over DGGS cells.

use std::ffi::{c_char, CString};
use std::ptr;

use dggs_stream_core::aggregator::multi_horizon::QuantileTarget;
use dggs_stream_core::anonymize::{
    rollup_k_anonymous_stream, RollupConfig, RollupMode, RollupStats,
};
use dggs_stream_core::columnar::ArrowArrayStream;
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::points::PointKind;
use dggs_stream_core::GridKind;
use serde_json::{json, Value};

use crate::ffi::{ffi_call, opt_cstr, set_c_err};

fn invalid(msg: impl Into<String>) -> DggsStreamError {
    DggsStreamError::InvalidParameter(msg.into())
}

const ROLLUP_OPTIONS: &[&str] = &[
    "grid",
    "k",
    "min_resolution",
    "resolution",
    "kind",
    "quantiles",
    "mode",
    "partial",
    "aggregation_budget_mb",
    "batch_size",
];

fn parse_rollup_options(json_str: Option<&str>) -> Result<RollupConfig> {
    let value: Value = match json_str {
        Some(s) => serde_json::from_str(s).map_err(|e| invalid(format!("invalid options: {e}")))?,
        None => Value::Object(Default::default()),
    };
    let obj = value
        .as_object()
        .ok_or_else(|| invalid("options must be a JSON object"))?;
    if let Some(key) = obj.keys().find(|k| !ROLLUP_OPTIONS.contains(&k.as_str())) {
        return Err(invalid(format!(
            "unknown rollup_k_anonymous option '{key}'"
        )));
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

    let k_u64 = obj
        .get("k")
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid("'k' is required and must be a positive integer"))?;
    let k =
        u32::try_from(k_u64).map_err(|_| invalid("'k' must fit in a 32-bit unsigned integer"))?;

    let mut cfg = RollupConfig::new(grid, k);

    let opt_u8 = |key: &str| -> Result<Option<u8>> {
        match obj.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(v) => v
                .as_u64()
                .and_then(|n| u8::try_from(n).ok())
                .map(Some)
                .ok_or_else(|| invalid(format!("'{key}' must be a non-negative integer"))),
        }
    };
    cfg.min_resolution = opt_u8("min_resolution")?;
    cfg.resolution = opt_u8("resolution")?;

    cfg.kind = match text("kind")?.as_deref() {
        None => None,
        Some("continuous") => Some(PointKind::Continuous),
        Some("categorical") => Some(PointKind::Categorical),
        Some(other) => {
            return Err(invalid(format!(
                "kind must be 'continuous' or 'categorical', got '{other}'"
            )))
        }
    };

    if let Some(spec) = text("quantiles")? {
        cfg.quantiles = QuantileTarget::parse_list(&spec)?;
    }

    if let Some(mode_str) = text("mode")? {
        cfg.mode = RollupMode::parse(&mode_str).ok_or_else(|| {
            invalid(format!(
                "mode must be 'collapse' or 'preserve_dense', got '{mode_str}'"
            ))
        })?;
    }

    cfg.partial = match obj.get("partial") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(invalid("'partial' must be true or false")),
    };

    match obj.get("aggregation_budget_mb") {
        None | Some(Value::Null) => {}
        Some(v) => {
            cfg.aggregation_budget_bytes = v
                .as_u64()
                .filter(|&mb| mb > 0)
                .and_then(|mb| usize::try_from(mb).ok())
                .and_then(|mb| mb.checked_mul(1024 * 1024))
                .ok_or_else(|| invalid("'aggregation_budget_mb' must be a positive integer"))?;
        }
    }

    match obj.get("batch_size") {
        None | Some(Value::Null) => {}
        Some(v) => {
            cfg.batch_size = v
                .as_u64()
                .filter(|&n| n > 0)
                .and_then(|n| usize::try_from(n).ok())
                .ok_or_else(|| invalid("'batch_size' must be a positive integer"))?;
        }
    }

    cfg.validate()?;
    Ok(cfg)
}

fn stats_json(cfg: &RollupConfig, stats: &RollupStats) -> Value {
    json!({
        "k_anonymity": cfg.k,
        "min_resolution": cfg.min_resolution,
        "rollup_mode": cfg.mode.as_str(),
        "input_cells": stats.input_cells,
        "output_cells": stats.output_cells,
        "rolled_up_cells": stats.rolled_up_cells,
        "suppressed_cells": stats.suppressed_cells,
        "suppressed_points": stats.suppressed_points,
        "skipped_points": stats.skipped_points,
    })
}

/// Run an adaptive-resolution k-anonymity rollup over `input`, taking ownership via C Stream
/// move semantics.
///
/// When `out_stats` is non-null, writes a JSON object of summary metrics to `*out_stats`
/// (caller frees with `dggs_stream_py_free_string`). Returns an `ArrowArrayStream` (free
/// with `dggs_stream_py_free_arrow_stream`).
///
/// # Safety
/// `input` must be null or point to a live `ArrowArrayStream`; `options` must be null or
/// a NUL-terminated C string; `out_stats` and `out_err` must be null or writable pointers.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_rollup_k_anonymous(
    input: *mut ArrowArrayStream,
    options: *const c_char,
    out_stats: *mut *mut c_char,
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: `out_stats` and `out_err` meet the writable pointer contracts; `input` is a
    // live stream we take with move semantics so it is released once by `owned`'s `Drop`.
    unsafe {
        if !out_stats.is_null() {
            *out_stats = ptr::null_mut();
        }
        if input.is_null() {
            set_c_err(out_err, "input stream is NULL");
            return ptr::null_mut();
        }
        let owned = ptr::read(input);
        (*input).release = None;
        ffi_call("rollup_k_anonymous", out_err, move || {
            let opt_str = opt_cstr(options);
            let cfg = parse_rollup_options(opt_str.as_deref())?;
            let batches = owned.into_batches()?;
            let (schema, out_batches, stats) = rollup_k_anonymous_stream(batches, &cfg)?;
            if !out_stats.is_null() {
                let c = CString::new(stats_json(&cfg, &stats).to_string()).unwrap_or_default();
                *out_stats = c.into_raw();
            }
            let stream = ArrowArrayStream::from_iterator(schema, out_batches.into_iter().map(Ok));
            Ok(Box::into_raw(Box::new(stream)))
        })
        .unwrap_or(ptr::null_mut())
    }
}
