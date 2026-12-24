//! C-ABI entry points for `swath_to_cells`.

use std::ffi::{c_char, CString};
use std::ptr;
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::QuantileTarget;
use dggs_stream_core::columnar::{ArrowArrayStream, ColumnArray, ColumnSchema, RecordBatch};
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::points::PointKind;
use dggs_stream_core::raster::mosaic::OverlapRule;
use dggs_stream_core::scalar_ops::try_parse_resolutions_str_for;
use dggs_stream_core::swath::{
    CompositePeriod, FootprintMode, FootprintWeight, QualityFilter, SwathBatchReader, SwathConfig,
    SwathPixel, SwathSpool,
};
use serde_json::Value;

use crate::ffi::{ffi_call, opt_cstr, set_c_err};

fn invalid(msg: impl Into<String>) -> DggsStreamError {
    DggsStreamError::InvalidParameter(msg.into())
}

const SWATH_OPTIONS: &[&str] = &[
    "grid",
    "resolutions",
    "kind",
    "quantiles",
    "footprint",
    "footprint_weight",
    "overlap_rule",
    "qa_min",
    "qa_max",
    "qa_mask_zero",
    "qa_mask_one",
    "nodata",
    "composite",
    "bbox",
    "min_count",
    "block_scanlines",
    "detector_rows",
    "aggregation_budget_mb",
    "columns",
];

struct SwathOptions {
    config: SwathConfig,
    detector_rows: Option<usize>,
}

fn parse_swath_options(json: Option<&str>) -> Result<SwathOptions> {
    let val: Value = match json {
        Some(s) => serde_json::from_str(s).map_err(|e| invalid(format!("invalid options: {e}")))?,
        None => Value::Object(Default::default()),
    };
    let obj = val
        .as_object()
        .ok_or_else(|| invalid("options must be a JSON object"))?;
    if let Some(unknown) = obj.keys().find(|k| !SWATH_OPTIONS.contains(&k.as_str())) {
        return Err(invalid(format!(
            "unknown swath_to_cells option '{unknown}'"
        )));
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
    let opt_f64 = |key: &str| -> Result<Option<f64>> {
        match obj.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(v) => v
                .as_f64()
                .map(Some)
                .ok_or_else(|| invalid(format!("'{key}' must be a number"))),
        }
    };
    let opt_u64 = |key: &str| -> Result<Option<u64>> {
        match obj.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(v) => v
                .as_u64()
                .map(Some)
                .ok_or_else(|| invalid(format!("'{key}' must be a non-negative integer"))),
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

    let mut config = SwathConfig::new(grid, resolutions);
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
    if let Some(fp) = text("footprint")? {
        config.footprint = FootprintMode::parse(&fp).ok_or_else(|| {
            invalid(format!(
                "footprint must be 'auto', 'polygon', or 'center', got '{fp}'"
            ))
        })?;
    }
    if let Some(fw) = text("footprint_weight")? {
        config.footprint_weight = FootprintWeight::parse(&fw).ok_or_else(|| {
            invalid(format!(
                "footprint_weight must be 'area' or 'fraction', got '{fw}'"
            ))
        })?;
    }
    if let Some(orule) = text("overlap_rule")? {
        config.overlap_rule = OverlapRule::parse(&orule)?;
    }
    config.quality = QualityFilter {
        qa_min: opt_f64("qa_min")?,
        qa_max: opt_f64("qa_max")?,
        qa_mask_zero: opt_u64("qa_mask_zero")?,
        qa_mask_one: opt_u64("qa_mask_one")?,
        nodata: opt_f64("nodata")?,
    };
    if let Some(comp) = text("composite")? {
        config.composite = CompositePeriod::parse(&comp)?;
    }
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
        config.bbox = Some([vals[0], vals[1], vals[2], vals[3]]);
    }
    config.min_count = opt_f64("min_count")?;
    if let Some(bs) = obj.get("block_scanlines").filter(|v| !v.is_null()) {
        config.block_scanlines = bs
            .as_u64()
            .filter(|&v| v > 0)
            .and_then(|v| usize::try_from(v).ok())
            .ok_or_else(|| invalid("'block_scanlines' must be a positive integer"))?;
    }
    let detector_rows = match obj.get("detector_rows").filter(|v| !v.is_null()) {
        None => None,
        Some(v) => Some(
            v.as_u64()
                .filter(|&n| n > 0)
                .and_then(|n| usize::try_from(n).ok())
                .ok_or_else(|| invalid("'detector_rows' must be a positive integer"))?,
        ),
    };
    if let Some(mb) = obj.get("aggregation_budget_mb").filter(|v| !v.is_null()) {
        let bytes = mb
            .as_u64()
            .filter(|&v| v > 0)
            .and_then(|v| usize::try_from(v).ok())
            .and_then(|v| v.checked_mul(1024 * 1024))
            .ok_or_else(|| invalid("'aggregation_budget_mb' must be a positive integer"))?;
        config.aggregation_budget_bytes = Some(bytes);
    }
    if let Some(cols_val) = obj.get("columns").filter(|v| !v.is_null()) {
        let arr = cols_val
            .as_array()
            .ok_or_else(|| invalid("'columns' must be a list of strings"))?;
        config.columns = Some(
            arr.iter()
                .map(|c| {
                    c.as_str()
                        .map(str::to_string)
                        .ok_or_else(|| invalid("'columns' entries must be strings"))
                })
                .collect::<Result<Vec<_>>>()?,
        );
    }
    config.validate()?;
    Ok(SwathOptions {
        config,
        detector_rows,
    })
}

fn col_f64(batch: &RecordBatch, name: &str, row: usize) -> Option<f64> {
    match batch.column_by_name(name)? {
        ColumnArray::Float64 { values, validity } => validity
            .as_ref()
            .is_none_or(|v| v[row])
            .then_some(values[row]),
        ColumnArray::Int64 { values, validity } => validity
            .as_ref()
            .is_none_or(|v| v[row])
            .then_some(values[row] as f64),
        ColumnArray::UInt64 { values, validity } => validity
            .as_ref()
            .is_none_or(|v| v[row])
            .then_some(values[row] as f64),
        ColumnArray::UInt8 { values, validity } => validity
            .as_ref()
            .is_none_or(|v| v[row])
            .then_some(f64::from(values[row])),
        _ => None,
    }
}

fn col_i64(batch: &RecordBatch, name: &str, row: usize) -> Option<i64> {
    match batch.column_by_name(name)? {
        ColumnArray::Int64 { values, validity } => validity
            .as_ref()
            .is_none_or(|v| v[row])
            .then_some(values[row]),
        ColumnArray::UInt64 { values, validity } => validity
            .as_ref()
            .is_none_or(|v| v[row])
            .then(|| i64::try_from(values[row]).ok())
            .flatten(),
        ColumnArray::UInt8 { values, validity } => validity
            .as_ref()
            .is_none_or(|v| v[row])
            .then_some(i64::from(values[row])),
        _ => None,
    }
}

fn col_u64(batch: &RecordBatch, name: &str, row: usize) -> Option<u64> {
    match batch.column_by_name(name)? {
        ColumnArray::UInt64 { values, validity } => validity
            .as_ref()
            .is_none_or(|v| v[row])
            .then_some(values[row]),
        ColumnArray::Int64 { values, validity } => validity
            .as_ref()
            .is_none_or(|v| v[row])
            .then(|| u64::try_from(values[row]).ok())
            .flatten(),
        ColumnArray::UInt8 { values, validity } => validity
            .as_ref()
            .is_none_or(|v| v[row])
            .then_some(u64::from(values[row])),
        _ => None,
    }
}

fn stage_stream(
    stream: ArrowArrayStream,
    detector_rows: Option<usize>,
    config: SwathConfig,
) -> Result<SwathBatchReader> {
    let mut spool = SwathSpool::new(&config, detector_rows)?;
    // SAFETY: `stream` is a valid owned `ArrowArrayStream` handed to `dggs_stream_py_swath_open`.
    let batches = unsafe { stream.into_batches()? };
    for batch_res in batches {
        let batch = batch_res?;
        for name in ["lon", "lat", "value", "scanline", "pixel"] {
            if batch.column_by_name(name).is_none() {
                return Err(invalid(format!("missing required swath column {name}")));
            }
        }
        if batch.num_rows == 0 {
            continue;
        }
        let has_bounds = [
            "lon0", "lon1", "lon2", "lon3", "lat0", "lat1", "lat2", "lat3",
        ]
        .iter()
        .all(|n| batch.column_by_name(n).is_some());
        for i in 0..batch.num_rows {
            let gid = if batch.column_by_name("granule_id").is_some() {
                col_i64(&batch, "granule_id", i)
                    .and_then(|v| u32::try_from(v).ok())
                    .ok_or_else(|| invalid("invalid granule_id"))?
            } else {
                0
            };
            let row = col_i64(&batch, "scanline", i)
                .and_then(|v| usize::try_from(v).ok())
                .ok_or_else(|| invalid("swath input is missing valid integer 'scanline'"))?;
            let col = col_i64(&batch, "pixel", i)
                .and_then(|v| usize::try_from(v).ok())
                .ok_or_else(|| invalid("swath input is missing valid integer 'pixel'"))?;
            let lon = col_f64(&batch, "lon", i).unwrap_or(f64::NAN);
            let lat = col_f64(&batch, "lat", i).unwrap_or(f64::NAN);
            let val = col_f64(&batch, "value", i).unwrap_or(f64::NAN);
            let has_bounds = has_bounds
                && (0..4).any(|k| {
                    col_f64(&batch, ["lon0", "lon1", "lon2", "lon3"][k], i).is_some()
                        || col_f64(&batch, ["lat0", "lat1", "lat2", "lat3"][k], i).is_some()
                });
            let lb = has_bounds.then(|| {
                [
                    col_f64(&batch, "lon0", i).unwrap_or(f64::NAN),
                    col_f64(&batch, "lon1", i).unwrap_or(f64::NAN),
                    col_f64(&batch, "lon2", i).unwrap_or(f64::NAN),
                    col_f64(&batch, "lon3", i).unwrap_or(f64::NAN),
                ]
            });
            let latb = has_bounds.then(|| {
                [
                    col_f64(&batch, "lat0", i).unwrap_or(f64::NAN),
                    col_f64(&batch, "lat1", i).unwrap_or(f64::NAN),
                    col_f64(&batch, "lat2", i).unwrap_or(f64::NAN),
                    col_f64(&batch, "lat3", i).unwrap_or(f64::NAN),
                ]
            });
            spool.push_source(
                gid,
                col_i64(&batch, "_implicit_granule", i) == Some(1),
                SwathPixel {
                    row,
                    col,
                    lon,
                    lat,
                    val,
                    lb,
                    latb,
                    qa: col_f64(&batch, "qa", i),
                    qf: col_u64(&batch, "qa_flags", i),
                    time: col_i64(&batch, "time", i),
                    vz: col_f64(&batch, "view_zenith", i),
                },
            )?;
        }
    }
    spool.finish(config)
}

/// Handle owning a streaming [`SwathBatchReader`] across C-ABI calls.
pub struct PySwathReader {
    inner: SwathBatchReader,
    schema: Arc<ColumnSchema>,
}

/// Open a streaming swath scan over an `ArrowArrayStream` of pixel rows.
///
/// # Safety
/// `input` must be null or point to a valid `ArrowArrayStream`; `options` and `out_err` may
/// be NULL or valid C pointers.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_swath_open(
    input: *mut ArrowArrayStream,
    options: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut PySwathReader {
    // SAFETY: `input` is checked for null and moved with `ptr::read` before clearing `release`;
    // `options` and `out_err` meet caller contracts.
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
        let opts_str = opt_cstr(options);
        ffi_call("swath_open", out_err, move || {
            let SwathOptions {
                config,
                detector_rows,
            } = parse_swath_options(opts_str.as_deref())?;
            let inner = stage_stream(owned, detector_rows, config)?;
            let schema = Arc::new(inner.schema().clone());
            Ok(Box::into_raw(Box::new(PySwathReader { inner, schema })))
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// Output schema of a `PySwathReader` as an empty `ArrowArrayStream`.
///
/// # Safety
/// `reader` must be null or live; `out_err` may be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_swath_schema(
    reader: *const PySwathReader,
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: non-null `reader` is live; `out_err` meets caller contract.
    unsafe {
        let Some(reader) = reader.as_ref() else {
            set_c_err(out_err, "swath reader is NULL");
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
/// `reader` must be null or a live, exclusively accessed pointer; `out_err` may be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_swath_next(
    reader: *mut PySwathReader,
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: caller guarantees exclusive access to live `reader`; `out_err` meets caller contract.
    unsafe {
        let Some(reader) = reader.as_mut() else {
            set_c_err(out_err, "swath reader is NULL");
            return ptr::null_mut();
        };
        ffi_call("swath_next", out_err, || {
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

/// Return current `SwathStats` as a JSON C string (free with `dggs_stream_py_free_string`).
///
/// # Safety
/// `reader` must be null or live; `out_err` may be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_swath_stats(
    reader: *const PySwathReader,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    // SAFETY: non-null `reader` is live; `out_err` meets caller contract.
    unsafe {
        let Some(reader) = reader.as_ref() else {
            set_c_err(out_err, "swath reader is NULL");
            return ptr::null_mut();
        };
        ffi_call("swath_stats", out_err, || {
            let json = serde_json::to_string(&reader.inner.stats())
                .map_err(|e| invalid(format!("cannot serialize swath stats: {e}")))?;
            CString::new(json)
                .map(CString::into_raw)
                .map_err(|_| invalid("swath stats JSON contains an unexpected NUL byte"))
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// Free a `PySwathReader`.
///
/// # Safety
/// `reader` must be null or returned by `dggs_stream_py_swath_open` and freed once.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_swath_free(reader: *mut PySwathReader) {
    // SAFETY: non-null `reader` came from `Box::into_raw` and is freed at most once.
    unsafe {
        if !reader.is_null() {
            drop(Box::from_raw(reader));
        }
    }
}
