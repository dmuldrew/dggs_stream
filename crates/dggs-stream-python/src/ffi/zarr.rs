//! C-ABI entrypoints for Zarr / Kerchunk inspection and streaming aggregation (`scan_zarr`, `zarr_info`).

use std::collections::BTreeMap;
use std::ffi::{c_char, CString};
use std::ptr;
use std::sync::Arc;

use dggs_stream_core::aggregator::output_policy::NodataPolicy;
use dggs_stream_core::columnar::{ArrowArrayStream, ColumnSchema};
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::kind::KindSpec;
use dggs_stream_core::resolution::ResolutionSpec;
use dggs_stream_core::scalar_ops::parse_bbox_str;
use dggs_stream_core::transfer::TransferMode;
use dggs_stream_core::zarr::{
    inspect_zarr_cube, scan_zarr, Rollup, TimeAgg, ZarrBatchReader, ZarrOpenOptions,
    ZarrScanConfig, ZarrTraversal,
};
use serde_json::{json, Value};

use crate::ffi::{ffi_call, opt_cstr, set_c_err};

fn invalid(msg: impl Into<String>) -> DggsStreamError {
    DggsStreamError::InvalidParameter(msg.into())
}

const KNOWN_OPTIONS: &[&str] = &[
    "variable",
    "x_dim",
    "y_dim",
    "time_dim",
    "sel",
    "crs",
    "nodata",
    "scale_offset",
    "grid",
    "resolutions",
    "kind",
    "transfer",
    "interpolation",
    "overlay_weighted",
    "mass_preserve",
    "ground_area",
    "bbox",
    "statistics",
    "rollup",
    "time_agg",
    "time_slice",
    "traversal",
    "batch_size",
    "min_count",
    "min_mean",
    "max_mean",
    "nodata_policy",
    "emit_nodata_value",
    "decimals",
];

fn parse_open_and_scan_options(json: Option<&str>) -> Result<(ZarrOpenOptions, ZarrScanConfig)> {
    let val: Value = match json {
        Some(s) => serde_json::from_str(s).map_err(|e| invalid(format!("invalid options: {e}")))?,
        None => Value::Object(Default::default()),
    };
    let obj = val
        .as_object()
        .ok_or_else(|| invalid("options must be a JSON object"))?;
    if let Some(bad) = obj.keys().find(|k| !KNOWN_OPTIONS.contains(&k.as_str())) {
        return Err(invalid(format!("unknown scan_zarr option '{bad}'")));
    }

    let opt_str = |k: &str| -> Result<Option<String>> {
        match obj.get(k) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(s)) => Ok(Some(s.clone())),
            Some(Value::Number(n)) => Ok(Some(n.to_string())),
            Some(Value::Array(items)) => items
                .iter()
                .map(|x| match x {
                    Value::String(s) => Ok(s.clone()),
                    Value::Number(n) => Ok(n.to_string()),
                    _ => Err(invalid(format!(
                        "'{k}' list entries must be strings or ints"
                    ))),
                })
                .collect::<Result<Vec<_>>>()
                .map(|parts| Some(parts.join(","))),
            Some(_) => Err(invalid(format!("'{k}' must be a string, number, or list"))),
        }
    };
    let opt_bool = |k: &str| -> Result<Option<bool>> {
        match obj.get(k) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::Bool(b)) => Ok(Some(*b)),
            Some(_) => Err(invalid(format!("'{k}' must be a boolean"))),
        }
    };
    let opt_f64 = |k: &str| -> Result<Option<f64>> {
        match obj.get(k) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::Number(n)) => Ok(n.as_f64()),
            Some(Value::String(s)) => match s.as_str() {
                "NaN" | "nan" => Ok(Some(f64::NAN)),
                "Infinity" | "inf" => Ok(Some(f64::INFINITY)),
                "-Infinity" | "-inf" => Ok(Some(f64::NEG_INFINITY)),
                other => other
                    .parse::<f64>()
                    .map(Some)
                    .map_err(|_| invalid(format!("'{k}' must be a number, got '{other}'"))),
            },
            Some(_) => Err(invalid(format!("'{k}' must be a number"))),
        }
    };

    let mut sel = BTreeMap::new();
    if let Some(sel_val) = obj.get("sel") {
        if !sel_val.is_null() {
            let map = sel_val
                .as_object()
                .ok_or_else(|| invalid("'sel' must be a dict mapping dim name to index"))?;
            for (k, v) in map {
                let idx = v
                    .as_u64()
                    .ok_or_else(|| invalid(format!("sel['{k}'] must be a non-negative integer")))?
                    as usize;
                sel.insert(k.clone(), idx);
            }
        }
    }

    let nodata = opt_f64("nodata")?;
    let crs = opt_str("crs")?;
    let scale_offset = opt_bool("scale_offset")?.unwrap_or(true);
    let open_opts = ZarrOpenOptions {
        variable: opt_str("variable")?,
        x_dim: opt_str("x_dim")?,
        y_dim: opt_str("y_dim")?,
        time_dim: opt_str("time_dim")?,
        sel,
        crs: crs.clone(),
        nodata,
        scale_offset,
    };

    let mut cfg = ZarrScanConfig::default();
    if let Some(names) = obj.get("statistics") {
        cfg.statistics = Some(
            serde_json::from_value(names.clone())
                .map_err(|_| invalid("statistics must be a list of names"))?,
        );
    }
    if let Some(rollup) = opt_str("rollup")? {
        cfg.rollup = Rollup::parse(&rollup)?;
    }
    let grid_name = opt_str("grid")?.unwrap_or_else(|| "h3".into());
    cfg.raster.grid = GridKind::parse(&grid_name)
        .ok_or_else(|| invalid(format!("unknown grid '{grid_name}'")))?;

    if let Some(res_str) = opt_str("resolutions")? {
        cfg.res_spec = Some(ResolutionSpec::parse(cfg.raster.grid, &res_str)?);
    }

    if let Some(kind_str) = opt_str("kind")? {
        cfg.kind = KindSpec::parse(&kind_str)?;
    }

    cfg.raster.transfer = TransferMode::from_options(
        opt_str("transfer")?.as_deref(),
        opt_str("interpolation")?.as_deref(),
        opt_bool("overlay_weighted")?,
        opt_bool("mass_preserve")?,
    )?;
    cfg.ground_area = opt_bool("ground_area")?.unwrap_or(false);
    cfg.raster.custom_crs = crs;
    cfg.raster.custom_nodata = nodata;
    cfg.raster.apply_scale_offset = scale_offset;

    if let Some(bbox_val) = obj.get("bbox") {
        if !bbox_val.is_null() {
            cfg.raster.bbox = Some(match bbox_val {
                Value::String(s) => {
                    parse_bbox_str(s).ok_or_else(|| invalid(format!("invalid bbox '{s}'")))?
                }
                Value::Array(arr) if arr.len() == 4 => {
                    let nums: Result<Vec<f64>> = arr
                        .iter()
                        .map(|v| {
                            v.as_f64()
                                .ok_or_else(|| invalid("bbox values must be numbers"))
                        })
                        .collect();
                    let v = nums?;
                    [v[0], v[1], v[2], v[3]]
                }
                _ => return Err(invalid("bbox must be [west, south, east, north]")),
            });
        }
    }

    if let Some(ta) = opt_str("time_agg")? {
        cfg.time_agg = TimeAgg::parse(&ta)?;
    }
    if let Some(tr) = opt_str("traversal")? {
        cfg.traversal = ZarrTraversal::parse(&tr)?;
    }
    if let Some(ts_val) = obj.get("time_slice") {
        if !ts_val.is_null() {
            let arr = ts_val
                .as_array()
                .filter(|a| a.len() == 2)
                .ok_or_else(|| invalid("time_slice must be a 2-element [start, end] array"))?;
            let start = arr[0]
                .as_u64()
                .ok_or_else(|| invalid("time_slice[0] must be a non-negative integer"))?
                as usize;
            let end = arr[1]
                .as_u64()
                .ok_or_else(|| invalid("time_slice[1] must be a non-negative integer"))?
                as usize;
            cfg.time_range = Some((start, end));
        }
    }
    if let Some(v) = obj.get("batch_size") {
        if !v.is_null() {
            let bs = v
                .as_u64()
                .ok_or_else(|| invalid("batch_size must be a positive integer"))?
                as usize;
            cfg.batch_size = bs.max(1);
        }
    }
    cfg.raster.min_count = opt_f64("min_count")?;
    cfg.raster.min_mean = opt_f64("min_mean")?;
    cfg.raster.max_mean = opt_f64("max_mean")?;
    if let Some(np) = opt_str("nodata_policy")? {
        cfg.raster.nodata_policy = NodataPolicy::parse(&np)
            .ok_or_else(|| invalid(format!("invalid nodata_policy '{np}'")))?;
    }
    cfg.raster.emit_nodata_value = opt_f64("emit_nodata_value")?;
    if let Some(d) = obj.get("decimals") {
        if !d.is_null() {
            let dv = d
                .as_u64()
                .and_then(|v| u8::try_from(v).ok())
                .ok_or_else(|| invalid("decimals must be a small integer"))?;
            cfg.raster.decimals = Some(dv);
        }
    }

    Ok((open_opts, cfg))
}

/// Opaque handle backing Python `ZarrCellsReader`.
pub struct PyZarrReader {
    reader: ZarrBatchReader,
    schema: Arc<ColumnSchema>,
}

/// Inspect Zarr metadata and return a newly allocated JSON string (`dggs_stream_py_free_string`).
///
/// # Safety
/// `path_ptr` must be a valid NUL-terminated UTF-8 string; `options_json` may be null; `out_err`
/// must be null or writable.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_zarr_inspect(
    path_ptr: *const c_char,
    options_json: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    // SAFETY: `path_ptr`, `options_json`, and `out_err` satisfy the C-ABI pointer contracts above.
    unsafe {
        ffi_call("zarr_inspect", out_err, || {
            let path = opt_cstr(path_ptr).ok_or_else(|| invalid("zarr path is NULL"))?;
            let opt_str = opt_cstr(options_json);
            let (open_opts, _) = parse_open_and_scan_options(opt_str.as_deref())?;
            let (_meta, info) = inspect_zarr_cube(&path, &open_opts)?;
            let vars: Vec<Value> = info
                .variables
                .into_iter()
                .map(|v| {
                    json!({
                        "name": v.name,
                        "shape": v.shape,
                        "chunks": v.chunks,
                        "dtype": v.dtype,
                        "dims": v.dims,
                        "units": v.units,
                        "long_name": v.long_name,
                        "is_coordinate": v.is_coordinate,
                    })
                })
                .collect();
            let payload = json!({
                "format": info.format.as_str(),
                "variables": vars,
                "selected_variable": info.selected_variable,
                "width": info.width,
                "height": info.height,
                "time_steps": info.time_steps,
                "crs": info.crs,
                "bounds_wgs84": info.bounds_wgs84,
                "time_units": info.time_units,
                "is_utc_timestamp": info.is_utc_timestamp,
            });
            let cstr = CString::new(payload.to_string()).unwrap_or_default();
            Ok(cstr.into_raw())
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// Open a streaming Zarr cube scan reader (`dggs_stream_py_zarr_free`).
///
/// # Safety
/// `path_ptr` must be valid NUL-terminated UTF-8; `options_json` may be null; `out_err` must be
/// null or writable.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_zarr_open(
    path_ptr: *const c_char,
    options_json: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut PyZarrReader {
    // SAFETY: `path_ptr`, `options_json`, and `out_err` satisfy the C-ABI pointer contracts above.
    unsafe {
        ffi_call("zarr_open", out_err, || {
            let path = opt_cstr(path_ptr).ok_or_else(|| invalid("zarr path is NULL"))?;
            let opt_str = opt_cstr(options_json);
            let (open_opts, cfg) = parse_open_and_scan_options(opt_str.as_deref())?;
            let reader = scan_zarr(&path, &open_opts, &cfg)?;
            let schema = reader.schema();
            Ok(Box::into_raw(Box::new(PyZarrReader { reader, schema })))
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// Return an empty `ArrowArrayStream` carrying the Zarr scan schema.
///
/// # Safety
/// `reader` must be null or returned by `dggs_stream_py_zarr_open`.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_zarr_schema(
    reader: *const PyZarrReader,
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: `reader` is non-null or handled cleanly; `out_err` is writable per caller contract.
    unsafe {
        let Some(reader) = reader.as_ref() else {
            set_c_err(out_err, "zarr reader is NULL");
            return ptr::null_mut();
        };
        let stream =
            ArrowArrayStream::from_iterator(Arc::clone(&reader.schema), std::iter::empty());
        Box::into_raw(Box::new(stream))
    }
}

/// Yield the next batch from `reader` as an `ArrowArrayStream`, or NULL at end of scan.
///
/// # Safety
/// `reader` must be null or returned by `dggs_stream_py_zarr_open` and used exclusively by one caller.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_zarr_next(
    reader: *mut PyZarrReader,
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: `reader` is non-null or handled cleanly and uniquely borrowed for this call.
    unsafe {
        let Some(reader) = reader.as_mut() else {
            set_c_err(out_err, "zarr reader is NULL");
            return ptr::null_mut();
        };
        ffi_call("zarr_next", out_err, || {
            let next = reader.reader.next().transpose()?;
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

/// Return current scan stats as a JSON string (`dggs_stream_py_free_string`).
///
/// # Safety
/// `reader` must be null or returned by `dggs_stream_py_zarr_open`.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_zarr_stats(
    reader: *const PyZarrReader,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    // SAFETY: `reader` is non-null or handled cleanly; `out_err` is writable per caller contract.
    unsafe {
        let Some(reader) = reader.as_ref() else {
            set_c_err(out_err, "zarr reader is NULL");
            return ptr::null_mut();
        };
        ffi_call("zarr_stats", out_err, || {
            let st = reader.reader.stats();
            let payload = json!({
                "chunks_read": st.chunks_read,
                "time_steps": st.time_steps,
                "traversal_used": st.traversal_used.as_str(),
                "resolved_transfer": st.resolved_transfer,
                "is_utc_timestamp": st.is_utc_timestamp,
                "resolutions": st.resolutions,
            });
            let cstr = CString::new(payload.to_string()).unwrap_or_default();
            Ok(cstr.into_raw())
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// Free a reader returned by `dggs_stream_py_zarr_open`.
///
/// # Safety
/// `reader` must be null or returned by `dggs_stream_py_zarr_open` and freed once.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_zarr_free(reader: *mut PyZarrReader) {
    // SAFETY: non-null `reader` originated from `Box::into_raw` in `dggs_stream_py_zarr_open`.
    unsafe {
        if !reader.is_null() {
            drop(Box::from_raw(reader));
        }
    }
}
