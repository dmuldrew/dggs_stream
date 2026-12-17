//! `geometries_to_cells`, `geometry_shares`, and `wkb_bboxes`: aggregate polygons and lines onto
//! DGGS cells, optionally streaming north-to-south by `unread_bound` and with dasymetric weights.

use std::ffi::c_char;
use std::ptr;
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::QuantileTarget;
use dggs_stream_core::columnar::{
    ArrowArrayStream, ArrowDataType, ArrowStreamBatches, ColumnArray, ColumnField, ColumnSchema,
    RecordBatch,
};
use dggs_stream_core::encoding::wkb_reader::{wkb_bbox, wkb_to_geometry, WkbGeometry};
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::geometries::{line_shares, polygon_shares};
use dggs_stream_core::points::{
    CellWeights, DasymetricFallback, GeometryAggregator, GeometryWeight, PointKind, PointsConfig,
    GEOMETRY_COLUMN,
};
use dggs_stream_core::scalar_ops::{try_parse_resolutions_str_for, PolygonToCellsError};
use dggs_stream_core::source::{BoundedBatches, PointBatches, PointOrder};
use dggs_stream_core::GridKind;
use serde_json::Value;

use crate::ffi::{ffi_call, opt_cstr, set_c_err};

const UNREAD_BOUND_COLUMN: &str = "__unread_bound";

fn invalid(msg: impl Into<String>) -> DggsStreamError {
    DggsStreamError::InvalidParameter(msg.into())
}

const GEOMETRY_OPTIONS: &[&str] = &[
    "grid",
    "resolutions",
    "kind",
    "quantiles",
    "min_count",
    "columns",
    "weight_by",
    "partial",
    "aggregation_budget_mb",
    "ordered",
    "dasymetric_fallback",
];

const SHARE_OPTIONS: &[&str] = &["grid", "resolutions"];

struct GeometryOptions {
    config: PointsConfig,
    weight_by: GeometryWeight,
    columns: Option<Vec<String>>,
    ordered: bool,
    fallback: DasymetricFallback,
}

fn parse_options(json: Option<&str>, known: &[&str], what: &str) -> Result<GeometryOptions> {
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
    let weight_by = match text("weight_by")? {
        None => GeometryWeight::Fraction,
        Some(spec) => GeometryWeight::parse(&spec).ok_or_else(|| {
            invalid(format!(
                "weight_by must be 'fraction', 'area' or 'length', got '{spec}'"
            ))
        })?,
    };
    config.partial = match obj.get("partial") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(invalid("'partial' must be true or false")),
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
    let ordered = match obj.get("ordered") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return Err(invalid("'ordered' must be true or false")),
    };
    let fallback = match text("dasymetric_fallback")? {
        None => DasymetricFallback::Area,
        Some(spec) => DasymetricFallback::parse(&spec).ok_or_else(|| {
            invalid(format!(
                "dasymetric_fallback must be 'area' or 'drop', got '{spec}'"
            ))
        })?,
    };
    let columns = text("columns")?.map(|s| {
        s.split(',')
            .map(|c| c.trim().to_string())
            .filter(|c| !c.is_empty())
            .collect()
    });
    Ok(GeometryOptions {
        config,
        weight_by,
        columns,
        ordered,
        fallback,
    })
}

fn bound_iter(batches: ArrowStreamBatches) -> impl Iterator<Item = Result<(RecordBatch, f64)>> {
    batches
        .filter(|b| !matches!(b, Ok(batch) if batch.num_rows == 0))
        .map(|b| {
            let batch = b?;
            let bound = match batch.column_by_name(UNREAD_BOUND_COLUMN) {
                Some(ColumnArray::Float64 { values, validity }) => {
                    if validity.as_ref().is_some_and(|v| !v[0]) {
                        return Err(invalid(format!(
                            "null '{UNREAD_BOUND_COLUMN}' in ordered geometry batch"
                        )));
                    }
                    values[0]
                }
                _ => {
                    return Err(invalid(format!(
                        "ordered geometry stream requires a Float64 '{UNREAD_BOUND_COLUMN}' column"
                    )));
                }
            };
            Ok((batch, bound))
        })
}

type BoundIter = Box<dyn Iterator<Item = Result<(RecordBatch, f64)>> + Send>;

enum GeometrySource {
    Unordered(PointBatches<ArrowStreamBatches>),
    Bounded(BoundedBatches<BoundIter>),
}

/// Streaming reader of geometries (`POLYGON`, `MULTIPOLYGON`, `LINESTRING`, `MULTILINESTRING`)
/// aggregated onto DGGS cells.
pub struct PyGeometriesReader {
    aggregator: GeometryAggregator,
    source: GeometrySource,
    projection: Option<Vec<usize>>,
    schema: Arc<ColumnSchema>,
}

/// Open a lazy geometry aggregation scan (`geometries_to_cells`).
///
/// # Safety
/// `input` must be null or point to a valid `ArrowArrayStream`; `weights` may be null or a
/// valid `ArrowArrayStream`; `options` must be null or a NUL-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_geometries_open(
    input: *mut ArrowArrayStream,
    options: *const c_char,
    weights: *mut ArrowArrayStream,
    out_err: *mut *mut c_char,
) -> *mut PyGeometriesReader {
    // SAFETY: streams passed via non-null pointers are moved into `owned` / `owned_weights` so
    // each is released once; `options` is null or NUL-terminated.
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

        let owned_weights = if weights.is_null() {
            None
        } else {
            if (*weights).release.is_none() {
                set_c_err(out_err, "dasymetric weights stream is already released");
                return ptr::null_mut();
            }
            let w = ptr::read(weights);
            (*weights).release = None;
            Some(w)
        };

        let options = opt_cstr(options);
        ffi_call("geometries_open", out_err, move || {
            let GeometryOptions {
                config,
                weight_by,
                columns,
                ordered,
                fallback,
            } = parse_options(options.as_deref(), GEOMETRY_OPTIONS, "geometries_to_cells")?;
            let grid = config.grid;
            let mut aggregator = GeometryAggregator::new(config, weight_by)?;
            if let Some(w_stream) = owned_weights {
                let cw =
                    CellWeights::from_batches(grid, w_stream.into_batches()?, "weight", fallback)?;
                aggregator = aggregator.with_dasymetric(cw)?;
            }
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
            let schema = Arc::new(aggregator.output_schema(projection.as_deref())?);
            let source = if ordered {
                GeometrySource::Bounded(BoundedBatches::new(Box::new(bound_iter(
                    owned.into_batches()?,
                ))))
            } else {
                GeometrySource::Unordered(PointBatches::new(
                    owned.into_batches()?,
                    PointOrder::Unordered,
                ))
            };
            Ok(Box::into_raw(Box::new(PyGeometriesReader {
                aggregator,
                source,
                projection,
                schema,
            })))
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// Output schema of a geometry scan as an empty `ArrowArrayStream`.
///
/// # Safety
/// `reader` must be null or live from `dggs_stream_py_geometries_open`.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_geometries_schema(
    reader: *const PyGeometriesReader,
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: valid reader borrow per caller contract.
    unsafe {
        let Some(reader) = reader.as_ref() else {
            set_c_err(out_err, "geometries reader is NULL");
            return ptr::null_mut();
        };
        let stream =
            ArrowArrayStream::from_iterator(Arc::clone(&reader.schema), std::iter::empty());
        Box::into_raw(Box::new(stream))
    }
}

/// Next completed cell batch from a geometry scan, or NULL on EOF/error.
///
/// # Safety
/// `reader` must be null or live from `dggs_stream_py_geometries_open`.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_geometries_next(
    reader: *mut PyGeometriesReader,
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: unique reader borrow per caller contract.
    unsafe {
        let Some(reader) = reader.as_mut() else {
            set_c_err(out_err, "geometries reader is NULL");
            return ptr::null_mut();
        };
        ffi_call("geometries_next", out_err, || {
            let proj = reader.projection.as_deref();
            let next = match &mut reader.source {
                GeometrySource::Unordered(src) => reader.aggregator.next_output(src, proj)?,
                GeometrySource::Bounded(src) => reader.aggregator.next_output(src, proj)?,
            };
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

/// Read counters of a geometry scan (`geometries`, `skipped`, `peak_cells`, `spill_runs`,
/// `dasymetric_fallbacks`, `dasymetric_dropped`).
///
/// # Safety
/// Pointer arguments must be null or writable `u64` pointers.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_geometries_stats(
    reader: *const PyGeometriesReader,
    out_geometries: *mut u64,
    out_skipped: *mut u64,
    out_peak_cells: *mut u64,
    out_spill_runs: *mut u64,
    out_fallbacks: *mut u64,
    out_dropped: *mut u64,
) {
    // SAFETY: caller contract guarantees writable pointers where non-null.
    unsafe {
        let Some(reader) = reader.as_ref() else {
            return;
        };
        if let Some(o) = out_geometries.as_mut() {
            *o = reader.aggregator.geometries();
        }
        if let Some(o) = out_skipped.as_mut() {
            *o = reader.aggregator.skipped();
        }
        if let Some(o) = out_peak_cells.as_mut() {
            *o = reader.aggregator.peak_cell_count() as u64;
        }
        if let Some(o) = out_spill_runs.as_mut() {
            *o = reader.aggregator.spill_run_count();
        }
        if let Some(o) = out_fallbacks.as_mut() {
            *o = reader.aggregator.dasymetric_fallbacks();
        }
        if let Some(o) = out_dropped.as_mut() {
            *o = reader.aggregator.dasymetric_dropped();
        }
    }
}

/// Free a [`PyGeometriesReader`].
///
/// # Safety
/// `reader` must be null or returned by `dggs_stream_py_geometries_open` and freed once.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_geometries_free(reader: *mut PyGeometriesReader) {
    // SAFETY: caller passes ownership once.
    unsafe {
        if !reader.is_null() {
            drop(Box::from_raw(reader));
        }
    }
}

/// Compute per-feature geometry shares (`feature`, `resolution`, `<grid>_index`, `fraction`,
/// `measure` where `measure` is `area_m2` for polygons and `length_m` for lines).
///
/// # Safety
/// `input` must be null or a live `ArrowArrayStream`; `options` null or NUL-terminated.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_geometry_shares(
    input: *mut ArrowArrayStream,
    options: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: ownership transferred from non-null `input`.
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
        ffi_call("geometry_shares", out_err, move || {
            let GeometryOptions { config, .. } =
                parse_options(options.as_deref(), SHARE_OPTIONS, "geometry_shares")?;
            config.validate()?;
            let schema = Arc::new(ColumnSchema::new(vec![
                ColumnField::new("feature", ArrowDataType::UInt64, false),
                ColumnField::new("resolution", ArrowDataType::UInt8, false),
                ColumnField::new(
                    config.grid.index_column_name(),
                    ArrowDataType::UInt64,
                    false,
                ),
                ColumnField::new("fraction", ArrowDataType::Float64, false),
                ColumnField::new("measure", ArrowDataType::Float64, false),
            ]));
            let mut offset = 0u64;
            let mut out = Vec::new();
            for batch in owned.into_batches()? {
                let batch = batch?;
                let (wkb, validity) = match batch.column_by_name(GEOMETRY_COLUMN) {
                    Some(ColumnArray::Binary { values, validity }) => (values, validity.as_deref()),
                    _ => {
                        return Err(invalid(format!(
                            "geometry_shares needs Binary '{GEOMETRY_COLUMN}' column"
                        )));
                    }
                };
                let mut f_idx = Vec::new();
                let mut res_col = Vec::new();
                let mut cell_col = Vec::new();
                let mut frac_col = Vec::new();
                let mut meas_col = Vec::new();
                for (i, bytes) in wkb.iter().enumerate() {
                    if validity.is_some_and(|v| !v[i]) {
                        continue;
                    }
                    let Ok(geom) = wkb_to_geometry(bytes) else {
                        continue;
                    };
                    let feat = offset + i as u64;
                    // Invalid geometries are skipped; any other clipping failure (such as
                    // a polygon exceeding the cell-fill limit) is an error, so the table
                    // never silently lacks a feature's contribution.
                    let clip_err = |kind: &str, res: u8, err: PolygonToCellsError| {
                        invalid(format!("{kind} {feat} at resolution {res}: {err}"))
                    };
                    for &res in &config.resolutions {
                        match &geom {
                            WkbGeometry::MultiPolygon(poly) => {
                                match polygon_shares(config.grid, res, poly) {
                                    Ok(shares) => {
                                        for s in shares {
                                            f_idx.push(feat);
                                            res_col.push(res);
                                            cell_col.push(s.cell);
                                            frac_col.push(s.fraction);
                                            meas_col.push(s.area_m2);
                                        }
                                    }
                                    Err(PolygonToCellsError::InvalidGeometry(_)) => {}
                                    Err(err) => return Err(clip_err("polygon", res, err)),
                                }
                            }
                            WkbGeometry::MultiLineString(lines) => {
                                match line_shares(config.grid, res, lines) {
                                    Ok(shares) => {
                                        for s in shares {
                                            f_idx.push(feat);
                                            res_col.push(res);
                                            cell_col.push(s.cell);
                                            frac_col.push(s.fraction);
                                            meas_col.push(s.length_m);
                                        }
                                    }
                                    Err(PolygonToCellsError::InvalidGeometry(_)) => {}
                                    Err(err) => return Err(clip_err("line", res, err)),
                                }
                            }
                        }
                    }
                }
                offset += batch.num_rows as u64;
                out.push(RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        ColumnArray::UInt64 {
                            values: f_idx,
                            validity: None,
                        },
                        ColumnArray::UInt8 {
                            values: res_col,
                            validity: None,
                        },
                        ColumnArray::UInt64 {
                            values: cell_col,
                            validity: None,
                        },
                        ColumnArray::Float64 {
                            values: frac_col,
                            validity: None,
                        },
                        ColumnArray::Float64 {
                            values: meas_col,
                            validity: None,
                        },
                    ],
                )?);
            }
            Ok(Box::into_raw(Box::new(ArrowArrayStream::from_iterator(
                schema,
                out.into_iter().map(Ok),
            ))))
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// Compute WGS84 bounding boxes `(xmin, ymin, xmax, ymax)` for a stream of WKB `geometry` rows.
/// Null or empty geometries yield nulls; malformed WKB returns an error.
///
/// # Safety
/// `input` must be null or a live `ArrowArrayStream`; `out_err` null or writable.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_wkb_bboxes(
    input: *mut ArrowArrayStream,
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: ownership transferred from non-null `input`.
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
        ffi_call("wkb_bboxes", out_err, move || {
            let schema = Arc::new(ColumnSchema::new(vec![
                ColumnField::new("xmin", ArrowDataType::Float64, true),
                ColumnField::new("ymin", ArrowDataType::Float64, true),
                ColumnField::new("xmax", ArrowDataType::Float64, true),
                ColumnField::new("ymax", ArrowDataType::Float64, true),
            ]));
            let mut out = Vec::new();
            for batch in owned.into_batches()? {
                let batch = batch?;
                let (wkb, validity) = match batch.column_by_name(GEOMETRY_COLUMN) {
                    Some(ColumnArray::Binary { values, validity }) => (values, validity.as_deref()),
                    _ => {
                        return Err(invalid(format!(
                            "wkb_bboxes needs Binary '{GEOMETRY_COLUMN}' column"
                        )));
                    }
                };
                let n = wkb.len();
                let mut xmin = Vec::with_capacity(n);
                let mut ymin = Vec::with_capacity(n);
                let mut xmax = Vec::with_capacity(n);
                let mut ymax = Vec::with_capacity(n);
                let mut out_valid = Vec::with_capacity(n);
                let mut any_null = false;
                for (i, bytes) in wkb.iter().enumerate() {
                    if validity.is_some_and(|v| !v[i]) {
                        xmin.push(0.0);
                        ymin.push(0.0);
                        xmax.push(0.0);
                        ymax.push(0.0);
                        out_valid.push(false);
                        any_null = true;
                        continue;
                    }
                    match wkb_bbox(bytes).map_err(invalid)? {
                        Some([x0, y0, x1, y1]) => {
                            xmin.push(x0);
                            ymin.push(y0);
                            xmax.push(x1);
                            ymax.push(y1);
                            out_valid.push(true);
                        }
                        None => {
                            xmin.push(0.0);
                            ymin.push(0.0);
                            xmax.push(0.0);
                            ymax.push(0.0);
                            out_valid.push(false);
                            any_null = true;
                        }
                    }
                }
                let val_opt = if any_null { Some(out_valid) } else { None };
                out.push(RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        ColumnArray::Float64 {
                            values: xmin,
                            validity: val_opt.clone(),
                        },
                        ColumnArray::Float64 {
                            values: ymin,
                            validity: val_opt.clone(),
                        },
                        ColumnArray::Float64 {
                            values: xmax,
                            validity: val_opt.clone(),
                        },
                        ColumnArray::Float64 {
                            values: ymax,
                            validity: val_opt,
                        },
                    ],
                )?);
            }
            Ok(Box::into_raw(Box::new(ArrowArrayStream::from_iterator(
                schema,
                out.into_iter().map(Ok),
            ))))
        })
        .unwrap_or(ptr::null_mut())
    }
}

#[allow(dead_code)]
fn _assert_send() {
    fn is_send<T: Send>() {}
    is_send::<PyGeometriesReader>();
}
