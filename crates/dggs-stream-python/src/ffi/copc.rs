//! C-ABI entry points for `copc_info` and `scan_copc`.

use std::ffi::{c_char, CString};
use std::ptr;
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::QuantileTarget;
use dggs_stream_core::columnar::{ArrowArrayStream, ColumnSchema};
use dggs_stream_core::copc::{
    inspect_copc, scan_copc, CanopyConfig, CopcAttribute, CopcBatchReader, CopcPointFilter,
    CopcScanConfig, CopcScanMode, ReturnFilter,
};
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::points::PointKind;
use dggs_stream_core::scalar_ops::try_parse_resolutions_str_for;
use serde_json::Value;

use crate::ffi::{ffi_call, opt_cstr, set_c_err};

fn invalid(msg: impl Into<String>) -> DggsStreamError {
    DggsStreamError::InvalidParameter(msg.into())
}

const COPC_OPTIONS: &[&str] = &[
    "grid",
    "resolutions",
    "mode",
    "kind",
    "quantiles",
    "canopy_quantile",
    "classes",
    "exclude_classes",
    "ground_classes",
    "canopy_classes",
    "returns",
    "exclude_withheld",
    "exclude_synthetic",
    "exclude_overlap",
    "min_z",
    "max_z",
    "crs",
    "bbox",
    "max_depth",
    "target_spacing",
    "min_count",
    "partial",
    "aggregation_budget_mb",
    "columns",
];

fn parse_u8_array(obj: &serde_json::Map<String, Value>, key: &str) -> Result<Option<Vec<u8>>> {
    let Some(val) = obj.get(key) else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(None);
    }
    let arr = val
        .as_array()
        .ok_or_else(|| invalid(format!("'{key}' must be a list of integers in 0..=255")))?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let code = item
            .as_u64()
            .and_then(|n| u8::try_from(n).ok())
            .ok_or_else(|| invalid(format!("'{key}' items must be integers in 0..=255")))?;
        if !out.contains(&code) {
            out.push(code);
        }
    }
    Ok(Some(out))
}

fn parse_opt_f64(obj: &serde_json::Map<String, Value>, key: &str) -> Result<Option<f64>> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_f64()
            .map(Some)
            .ok_or_else(|| invalid(format!("'{key}' must be a number"))),
    }
}

fn parse_opt_bool(obj: &serde_json::Map<String, Value>, key: &str) -> Result<Option<bool>> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_bool()
            .map(Some)
            .ok_or_else(|| invalid(format!("'{key}' must be a boolean"))),
    }
}

fn parse_copc_options(json: Option<&str>) -> Result<CopcScanConfig> {
    let val: Value = match json {
        Some(s) => serde_json::from_str(s).map_err(|e| invalid(format!("invalid options: {e}")))?,
        None => Value::Object(Default::default()),
    };
    let obj = val
        .as_object()
        .ok_or_else(|| invalid("options must be a JSON object"))?;
    if let Some(unknown) = obj.keys().find(|k| !COPC_OPTIONS.contains(&k.as_str())) {
        return Err(invalid(format!("unknown scan_copc option '{unknown}'")));
    }

    let text = |key: &str| -> Result<Option<String>> {
        match obj.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(s)) => Ok(Some(s.clone())),
            Some(Value::Number(n)) => Ok(Some(n.to_string())),
            Some(Value::Array(items)) => items
                .iter()
                .map(|it| match it {
                    Value::String(s) => Ok(s.clone()),
                    Value::Number(n) => Ok(n.to_string()),
                    _ => Err(invalid(format!(
                        "'{key}' entries must be strings or numbers"
                    ))),
                })
                .collect::<Result<Vec<_>>>()
                .map(|parts| Some(parts.join(","))),
            Some(_) => Err(invalid(format!(
                "'{key}' must be a string, number, or list"
            ))),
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

    let mut cfg = CopcScanConfig::new(grid, resolutions);

    let mode_name = text("mode")?
        .unwrap_or_else(|| "z".into())
        .to_ascii_lowercase();
    let canopy_quantile = parse_opt_f64(obj, "canopy_quantile")?;
    let ground_classes = parse_u8_array(obj, "ground_classes")?;
    let canopy_classes = parse_u8_array(obj, "canopy_classes")?;

    let kind_override = match text("kind")?.as_deref() {
        None => None,
        Some("continuous") => Some(PointKind::Continuous),
        Some("categorical") => Some(PointKind::Categorical),
        Some(other) => {
            return Err(invalid(format!(
                "kind must be 'continuous' or 'categorical', got '{other}'"
            )))
        }
    };

    if matches!(mode_name.as_str(), "canopy" | "canopy_height") {
        let mut ccfg = CanopyConfig::default();
        if let Some(gc) = ground_classes {
            ccfg.ground_classes = gc;
        }
        ccfg.canopy_classes = canopy_classes;
        ccfg.canopy_quantile = canopy_quantile;
        cfg.mode = CopcScanMode::CanopyHeight(ccfg);
        cfg.kind = kind_override.unwrap_or(PointKind::Continuous);
    } else {
        if canopy_quantile.is_some() || ground_classes.is_some() || canopy_classes.is_some() {
            return Err(invalid(
                "'canopy_quantile', 'ground_classes', and 'canopy_classes' only apply when mode='canopy'",
            ));
        }
        let attr = CopcAttribute::parse(&mode_name).ok_or_else(|| {
            invalid(format!(
                "mode must be 'z', 'intensity', 'classification', 'return_number', \
                 'number_of_returns', 'density', or 'canopy'; got '{mode_name}'"
            ))
        })?;
        cfg.mode = CopcScanMode::Attribute(attr);
        cfg.kind = kind_override.unwrap_or(if attr == CopcAttribute::Classification {
            PointKind::Categorical
        } else {
            PointKind::Continuous
        });
    }

    if let Some(spec) = text("quantiles")? {
        cfg.quantiles = QuantileTarget::parse_list(&spec)?;
    }
    cfg.min_count = parse_opt_f64(obj, "min_count")?;
    cfg.partial = parse_opt_bool(obj, "partial")?.unwrap_or(false);

    let mut filter = CopcPointFilter {
        classes: parse_u8_array(obj, "classes")?,
        ..Default::default()
    };
    if let Some(ex) = parse_u8_array(obj, "exclude_classes")? {
        filter.exclude_classes = ex;
    }
    if let Some(ret) = text("returns")? {
        filter.returns = ReturnFilter::parse(&ret).ok_or_else(|| {
            invalid(format!(
                "returns must be 'all', 'first', 'last', 'only', or 'multi'; got '{ret}'"
            ))
        })?;
    }
    if let Some(v) = parse_opt_bool(obj, "exclude_withheld")? {
        filter.exclude_withheld = v;
    }
    if let Some(v) = parse_opt_bool(obj, "exclude_synthetic")? {
        filter.exclude_synthetic = v;
    }
    if let Some(v) = parse_opt_bool(obj, "exclude_overlap")? {
        filter.exclude_overlap = v;
    }
    filter.min_z = parse_opt_f64(obj, "min_z")?;
    filter.max_z = parse_opt_f64(obj, "max_z")?;
    cfg.filter = filter;

    cfg.crs = text("crs")?;
    if let Some(bbox_val) = obj.get("bbox").filter(|v| !v.is_null()) {
        let arr = bbox_val
            .as_array()
            .filter(|a| a.len() == 4)
            .ok_or_else(|| invalid("'bbox' must be [west, south, east, north]"))?;
        let vals: Vec<f64> = arr
            .iter()
            .map(|v| {
                v.as_f64()
                    .ok_or_else(|| invalid("'bbox' entries must be numbers"))
            })
            .collect::<Result<Vec<_>>>()?;
        cfg.bbox = Some([vals[0], vals[1], vals[2], vals[3]]);
    }
    if let Some(md) = obj.get("max_depth").filter(|v| !v.is_null()) {
        let d = md
            .as_i64()
            .and_then(|n| i32::try_from(n).ok())
            .ok_or_else(|| invalid("'max_depth' must be an integer"))?;
        cfg.max_depth = Some(d);
    }
    cfg.target_spacing = parse_opt_f64(obj, "target_spacing")?;
    if let Some(mb) = obj.get("aggregation_budget_mb").filter(|v| !v.is_null()) {
        let bytes = mb
            .as_u64()
            .filter(|&v| v > 0)
            .and_then(|v| usize::try_from(v).ok())
            .and_then(|v| v.checked_mul(1024 * 1024))
            .ok_or_else(|| invalid("'aggregation_budget_mb' must be a positive integer"))?;
        cfg.aggregation_budget_bytes = Some(bytes);
    }
    if let Some(cols_val) = obj.get("columns").filter(|v| !v.is_null()) {
        let arr = cols_val
            .as_array()
            .ok_or_else(|| invalid("'columns' must be a list of strings"))?;
        cfg.columns = Some(
            arr.iter()
                .map(|c| {
                    c.as_str()
                        .map(str::to_string)
                        .ok_or_else(|| invalid("'columns' entries must be strings"))
                })
                .collect::<Result<Vec<_>>>()?,
        );
    }
    Ok(cfg)
}

/// Handle owning a streaming [`CopcBatchReader`] across C-ABI calls.
pub struct PyCopcReader {
    inner: CopcBatchReader,
    schema: Arc<ColumnSchema>,
}

/// Inspect a LAS/LAZ/COPC file or URL and return its metadata as a JSON C string
/// (free with `dggs_stream_py_free_string`).
///
/// # Safety
/// `path` must be a valid NUL-terminated C string; `crs` and `out_err` may be NULL or valid.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_copc_info(
    path: *const c_char,
    crs: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    // SAFETY: `path` / `crs` / `out_err` satisfy the C-ABI caller contracts checked for NULL.
    unsafe {
        let Some(path) = opt_cstr(path) else {
            set_c_err(out_err, "path is NULL or empty");
            return ptr::null_mut();
        };
        let crs = opt_cstr(crs);
        ffi_call("copc_info", out_err, move || {
            let summary = inspect_copc(&path, crs.as_deref(), None)?;
            let json = serde_json::to_string(&summary)
                .map_err(|e| invalid(format!("cannot serialize COPC info: {e}")))?;
            CString::new(json)
                .map(CString::into_raw)
                .map_err(|_| invalid("COPC info JSON contains an unexpected NUL byte"))
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// Open a streaming COPC/LAZ/LAS scan over `path` using JSON `options`.
///
/// # Safety
/// `path` must be a non-null NUL-terminated C string; `options` and `out_err` may be NULL or valid.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_copc_open(
    path: *const c_char,
    options: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut PyCopcReader {
    // SAFETY: `path`, `options`, and `out_err` meet C-ABI caller contracts.
    unsafe {
        let Some(path) = opt_cstr(path) else {
            set_c_err(out_err, "path is NULL or empty");
            return ptr::null_mut();
        };
        let opts_str = opt_cstr(options);
        ffi_call("copc_open", out_err, move || {
            let cfg = parse_copc_options(opts_str.as_deref())?;
            let inner = scan_copc(&path, cfg, None)?;
            let schema = Arc::new(inner.schema().clone());
            Ok(Box::into_raw(Box::new(PyCopcReader { inner, schema })))
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// Output schema of a `PyCopcReader` as an empty `ArrowArrayStream`.
///
/// # Safety
/// `reader` must be null or a live pointer from `dggs_stream_py_copc_open`.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_copc_schema(
    reader: *const PyCopcReader,
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: non-null `reader` is live and read-only for its `schema`; `out_err` is writable or NULL.
    unsafe {
        let Some(reader) = reader.as_ref() else {
            set_c_err(out_err, "copc reader is NULL");
            return ptr::null_mut();
        };
        let stream =
            ArrowArrayStream::from_iterator(Arc::clone(&reader.schema), std::iter::empty());
        Box::into_raw(Box::new(stream))
    }
}

/// Pull the next completed cell `RecordBatch` as a 1-batch `ArrowArrayStream` (NULL at EOF).
///
/// # Safety
/// `reader` must be null or a live, exclusively accessed pointer from `dggs_stream_py_copc_open`.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_copc_next(
    reader: *mut PyCopcReader,
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: caller guarantees exclusive access to live `reader`; `out_err` is writable or NULL.
    unsafe {
        let Some(reader) = reader.as_mut() else {
            set_c_err(out_err, "copc reader is NULL");
            return ptr::null_mut();
        };
        ffi_call("copc_next", out_err, || {
            let next = reader.inner.next_batch()?;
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

/// Snapshot telemetry counters (`nodes_planned`, `nodes_read`, `points_decoded`, `points_used`,
/// `peak_cells`, `bytes_read`, `range_requests`, `evicting`, ...) as a JSON C string.
///
/// # Safety
/// `reader` must be null or live; `out_err` may be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_copc_stats(
    reader: *const PyCopcReader,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    // SAFETY: non-null `reader` is live; `out_err` is writable or NULL.
    unsafe {
        let Some(reader) = reader.as_ref() else {
            set_c_err(out_err, "copc reader is NULL");
            return ptr::null_mut();
        };
        ffi_call("copc_stats", out_err, || {
            let json = serde_json::to_string(&reader.inner.stats())
                .map_err(|e| invalid(format!("cannot serialize COPC stats: {e}")))?;
            CString::new(json)
                .map(CString::into_raw)
                .map_err(|_| invalid("COPC stats JSON contains an unexpected NUL byte"))
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// Release a `PyCopcReader` created by `dggs_stream_py_copc_open`.
///
/// # Safety
/// `reader` must be null or returned by `dggs_stream_py_copc_open` and freed once.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_copc_free(reader: *mut PyCopcReader) {
    // SAFETY: non-null `reader` came from `Box::into_raw` and is freed at most once.
    unsafe {
        if !reader.is_null() {
            drop(Box::from_raw(reader));
        }
    }
}
