// -----------------------------------------------------------------------------
// `_v2` scan entry points: the positional arguments plus an `options` JSON object
// -----------------------------------------------------------------------------

use std::ffi::{c_char, c_int, CString};
use std::ptr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::{plan_partitions, QuantileTarget};
use dggs_stream_core::columnar::{ArrowArrayStream, ArrowSchema};
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::raster::mosaic::{resolve_raster_sources, MosaicReader};

use crate::config::PyScanConfig;
use crate::ffi::args::{
    build_py_scan_config, build_py_scan_config_v2, parse_c_opt_partition, parse_c_partition,
    parse_overlap_rule_strict, parse_quantiles, placeholder_partition, PyScanOptions,
};
use crate::ffi::{ffi_call, opt_cstr};
use crate::scanner::{PyBatchReader, PyRasterScanner};

/// Whether the C entry point accepts NULL as an unpartitioned scan.
#[derive(Clone, Copy)]
pub(crate) enum PartitionRequirement {
    Optional,
    Required,
}

/// Build the shared scan configuration and pass it to `run`.
///
/// # Safety
/// Every C string argument must be null or a valid NUL-terminated string.
#[allow(clippy::too_many_arguments)]
pub(crate) unsafe fn with_scan_config<T>(
    path: *const c_char,
    resolutions: *const c_char,
    categorical: c_int,
    format: *const c_char,
    crs: *const c_char,
    has_nodata: c_int,
    nodata: f64,
    bbox: *const c_char,
    columns: *const c_char,
    limit: i64,
    strict_transforms: c_int,
    partition: *const c_char,
    partition_requirement: PartitionRequirement,
    options: *const c_char,
    run: impl FnOnce(PyScanConfig) -> Result<T>,
) -> Result<T> {
    // SAFETY: every C string argument is null or NUL-terminated (caller contract).
    let mut cfg = unsafe {
        build_py_scan_config_v2(
            path,
            resolutions,
            categorical,
            format,
            crs,
            has_nodata,
            nodata,
            bbox,
            columns,
            limit,
            options,
        )
    }?;
    cfg.strict_transforms = strict_transforms != 0;
    // SAFETY: `partition` is null or NUL-terminated (caller contract).
    cfg.partition = match partition_requirement {
        // SAFETY: as above.
        PartitionRequirement::Optional => unsafe { parse_c_opt_partition(partition)? },
        // SAFETY: as above.
        PartitionRequirement::Required => Some(unsafe { parse_c_partition(partition)? }),
    };
    run(cfg)
}

/// Open the pull-based batch reader shared by the `_ex`, `_partitioned` and `_v2` ABI shapes.
pub(crate) fn batch_reader_from_config(
    mut cfg: PyScanConfig,
    batch_size: i64,
) -> Result<PyBatchReader> {
    if batch_size > 0 {
        cfg.batch_size = batch_size as usize;
    }
    let transform_failures = Arc::new(AtomicU64::new(0));
    cfg.transform_failure_counter = Some(Arc::clone(&transform_failures));
    let (schema, iter) = PyRasterScanner::new(cfg).batch_iter()?;
    Ok(PyBatchReader {
        schema,
        iter,
        transform_failures,
    })
}

/// [`dggs_stream_py_create_arrow_stream_ex`](crate::dggs_stream_py_create_arrow_stream_ex) that also takes `partition` (NULL for a whole
/// scan, else a JSON object from `dggs_stream_py_plan_partitions_v2`) and `options`, a JSON
/// object of further scan options (NULL for none): `band`, `sampling`, `overlap_rule`,
/// `min_majority_fraction`, `spectral_formula` and `nir_band` / `red_band` /
/// `green_band` / `blue_band` / `swir_band`.
///
/// # Safety
/// Pointer arguments must be valid NUL-terminated C strings or NULL; `out_err` must be
/// NULL or a writable `char **`.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_create_arrow_stream_v2(
    path: *const c_char,
    resolutions: *const c_char,
    categorical: c_int,
    format: *const c_char,
    crs: *const c_char,
    has_nodata: c_int,
    nodata: f64,
    bbox: *const c_char,
    columns: *const c_char,
    limit: i64,
    strict_transforms: c_int,
    partition: *const c_char,
    options: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: the C string arguments are null or NUL-terminated and `out_err` is null or a
    // writable `char **` (caller contract). The returned box is freed by
    // `dggs_stream_py_free_arrow_stream`.
    unsafe {
        ffi_call("create_arrow_stream_v2", out_err, || {
            let stream = with_scan_config(
                path,
                resolutions,
                categorical,
                format,
                crs,
                has_nodata,
                nodata,
                bbox,
                columns,
                limit,
                strict_transforms,
                partition,
                PartitionRequirement::Optional,
                options,
                |cfg| PyRasterScanner::new(cfg).to_arrow_c_stream(),
            )?;
            Ok(Box::into_raw(Box::new(stream)))
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// [`dggs_stream_py_open_batch_reader_ex`](crate::dggs_stream_py_open_batch_reader_ex) with the `partition` and `options` arguments of
/// [`dggs_stream_py_create_arrow_stream_v2`].
///
/// # Safety
/// Pointer arguments must be valid NUL-terminated C strings or NULL; `out_err` must be
/// NULL or a writable `char **`.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_open_batch_reader_v2(
    path: *const c_char,
    resolutions: *const c_char,
    categorical: c_int,
    format: *const c_char,
    crs: *const c_char,
    has_nodata: c_int,
    nodata: f64,
    bbox: *const c_char,
    columns: *const c_char,
    limit: i64,
    batch_size: i64,
    strict_transforms: c_int,
    partition: *const c_char,
    options: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut PyBatchReader {
    // SAFETY: as for `dggs_stream_py_create_arrow_stream_v2`; the returned box is freed by
    // `dggs_stream_py_free_batch_reader`.
    unsafe {
        ffi_call("open_batch_reader_v2", out_err, || {
            let reader = with_scan_config(
                path,
                resolutions,
                categorical,
                format,
                crs,
                has_nodata,
                nodata,
                bbox,
                columns,
                limit,
                strict_transforms,
                partition,
                PartitionRequirement::Optional,
                options,
                |cfg| batch_reader_from_config(cfg, batch_size),
            )?;
            Ok(Box::into_raw(Box::new(reader)))
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// [`dggs_stream_py_scan_json_ex`](crate::dggs_stream_py_scan_json_ex) with the `options` argument of
/// [`dggs_stream_py_create_arrow_stream_v2`].
///
/// # Safety
/// Pointer arguments must be valid NUL-terminated C strings or NULL;
/// `out_transform_failures` must be NULL or point to a writable `u64`; `out_err` must be
/// NULL or a writable `char **`.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_scan_json_v2(
    path: *const c_char,
    resolutions: *const c_char,
    categorical: c_int,
    format: *const c_char,
    crs: *const c_char,
    has_nodata: c_int,
    nodata: f64,
    bbox: *const c_char,
    columns: *const c_char,
    limit: i64,
    strict_transforms: c_int,
    options: *const c_char,
    out_transform_failures: *mut u64,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    // SAFETY: as for `dggs_stream_py_scan_json_ex`; the returned JSON string is freed with
    // `dggs_stream_py_free_string`.
    unsafe {
        let failures = Arc::new(AtomicU64::new(0));
        let out = ffi_call("scan_json_v2", out_err, || {
            let json = with_scan_config(
                path,
                resolutions,
                categorical,
                format,
                crs,
                has_nodata,
                nodata,
                bbox,
                columns,
                limit,
                strict_transforms,
                ptr::null(),
                PartitionRequirement::Optional,
                options,
                |mut cfg| {
                    cfg.transform_failure_counter = Some(Arc::clone(&failures));
                    PyRasterScanner::new(cfg).to_columnar_json()
                },
            )?;
            Ok(CString::new(json).unwrap_or_default().into_raw())
        });
        if !out_transform_failures.is_null() {
            *out_transform_failures = failures.load(Ordering::Relaxed);
        }
        out.unwrap_or(ptr::null_mut())
    }
}

/// The transfer mode the scan of [`dggs_stream_py_scan_json_v2`] would run with, as a
/// string: `transfer` as given, or what `"auto"` (also when omitted) resolves to for this
/// raster, resolutions and options (`"assign_centers"`, `"interpolate"` or `"overlay"`).
/// Reads only the raster's header. Engines that push resolution predicates into a scan
/// use it to check that narrowing the resolutions keeps the mode. Free the string with
/// `dggs_stream_py_free_string`.
///
/// # Safety
/// Pointer arguments must be valid NUL-terminated C strings or NULL; `out_err` must be
/// NULL or a writable `char **`.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_resolve_transfer_v2(
    path: *const c_char,
    resolutions: *const c_char,
    categorical: c_int,
    format: *const c_char,
    crs: *const c_char,
    has_nodata: c_int,
    nodata: f64,
    bbox: *const c_char,
    columns: *const c_char,
    limit: i64,
    strict_transforms: c_int,
    options: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    // SAFETY: as for `dggs_stream_py_scan_json_v2`; the returned string is freed with
    // `dggs_stream_py_free_string`.
    unsafe {
        ffi_call("resolve_transfer_v2", out_err, || {
            let mode = with_scan_config(
                path,
                resolutions,
                categorical,
                format,
                crs,
                has_nodata,
                nodata,
                bbox,
                columns,
                limit,
                strict_transforms,
                ptr::null(),
                PartitionRequirement::Optional,
                options,
                |cfg| PyRasterScanner::new(cfg).resolved_transfer(),
            )?;
            Ok(CString::new(mode).unwrap_or_default().into_raw())
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// [`dggs_stream_py_plan_partitions`](crate::dggs_stream_py_plan_partitions) with an `options` JSON object (NULL for none). Only
/// `overlap_rule` affects the plan, but the object must match the scans' so the partition
/// fingerprints agree; the other options are validated and otherwise ignored.
///
/// # Safety
/// Pointer arguments must be valid NUL-terminated C strings or NULL; `out_err` must be
/// NULL or a writable `char **`.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_plan_partitions_v2(
    path: *const c_char,
    crs: *const c_char,
    bbox: *const c_char,
    target_chunks: i64,
    options: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    // SAFETY: the C string arguments are null or NUL-terminated and `out_err` is null or a
    // writable `char **` (caller contract), as `build_py_scan_config` and `ffi_call` require.
    unsafe {
        ffi_call("plan_partitions", out_err, || {
            let mut cfg = build_py_scan_config(
                GridKind::H3,
                path,
                ptr::null(),
                0,
                ptr::null(),
                crs,
                0,
                0.0,
                bbox,
                ptr::null(),
                -1,
            )?;
            // Category- or value-specific options are checked against the scan, not here.
            // A plan depends only on the files, bbox, CRS and overlap rule, so options such
            // as `ground_area` are accepted and do not change it: one plan serves
            // continuous, categorical and ground-area scans alike.
            if let Some(json) = opt_cstr(options) {
                let opts: PyScanOptions = serde_json::from_str(&json).map_err(|e| {
                    DggsStreamError::InvalidParameter(format!("Invalid scan options: {e}"))
                })?;
                if opts.bands.is_some() {
                    return Err(DggsStreamError::InvalidParameter(
                        "bands cannot be combined with partitions".into(),
                    ));
                }
                if let Some(name) = &opts.overlap_rule {
                    cfg.overlap_rule = parse_overlap_rule_strict(name)?;
                }
            }
            let target = usize::try_from(target_chunks)
                .ok()
                .filter(|&n| n > 0)
                .ok_or_else(|| {
                    DggsStreamError::InvalidParameter("target_chunks must be at least 1".into())
                })?;
            // Open the mosaic exactly as the scans do, so the fingerprints match.
            let paths = resolve_raster_sources(&cfg.path)?;
            let mosaic =
                MosaicReader::open(&paths, cfg.bbox, cfg.crs.as_deref(), cfg.overlap_rule)?;
            let plan = plan_partitions(&mosaic, target)?;
            let json = serde_json::to_string(&plan)
                .map_err(|e| DggsStreamError::StreamFailed(e.to_string()))?;
            Ok(CString::new(json).unwrap_or_default().into_raw())
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// [`dggs_stream_py_create_arrow_schema`](crate::dggs_stream_py_create_arrow_schema) honouring the `options` JSON object (quantile
/// columns change the schema); `partitioned` non-zero adds the `partial_state` column.
///
/// # Safety
/// Pointer arguments must be valid NUL-terminated C strings or NULL; `out_err` must be
/// NULL or a writable `char **`. Free the result with `dggs_stream_py_free_arrow_schema`.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_create_arrow_schema_v2(
    categorical: c_int,
    format: *const c_char,
    columns: *const c_char,
    partitioned: c_int,
    options: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut ArrowSchema {
    // SAFETY: the C string arguments are null or NUL-terminated and `out_err` is null or a
    // writable `char **` (caller contract).
    unsafe {
        ffi_call("create_arrow_schema_v2", out_err, || {
            let mut cfg = build_py_scan_config_v2(
                c"schema".as_ptr(),
                ptr::null(),
                categorical,
                format,
                ptr::null(),
                0,
                0.0,
                ptr::null(),
                columns,
                -1,
                options,
            )?;
            if partitioned != 0 {
                // The schema does not depend on which partition is scanned.
                cfg.partition = Some(placeholder_partition());
            }
            Ok(Box::into_raw(Box::new(ArrowSchema::from_column_schema(
                &*PyRasterScanner::new(cfg).schema()?,
            ))))
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// The output column names of a `quantiles` specification, as a JSON array of strings, in
/// output order. Free the string with `dggs_stream_py_free_string`.
///
/// # Safety
/// `spec` must be NULL or NUL-terminated; `out_err` must be NULL or a writable `char **`.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_quantile_columns(
    spec: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    // SAFETY: `spec` is null or NUL-terminated and `out_err` null or writable (caller contract).
    unsafe {
        ffi_call("quantile_columns", out_err, || {
            let targets = match opt_cstr(spec) {
                Some(spec) => parse_quantiles(&spec)?,
                None => Vec::new(),
            };
            let names: Vec<&str> = targets.iter().map(QuantileTarget::column_name).collect();
            let json = serde_json::to_string(&names)
                .map_err(|e| DggsStreamError::StreamFailed(e.to_string()))?;
            Ok(CString::new(json).unwrap_or_default().into_raw())
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// Run the scan of [`dggs_stream_py_scan_json_v2`] to completion, discarding its rows, and
/// return where the time went: a JSON object with `rows` and `profile` (the fields of
/// `dggs_stream_core::run_profile::ProfileReport`: per-phase wall and CPU time, pixels read
/// and indexed, cells, stalls, spill and compaction counters, peak bytes). Free the
/// string with `dggs_stream_py_free_string`.
///
/// # Safety
/// Pointer arguments must be valid NUL-terminated C strings or NULL; `out_err` must be
/// NULL or a writable `char **`.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_profile_scan_v2(
    path: *const c_char,
    resolutions: *const c_char,
    categorical: c_int,
    format: *const c_char,
    crs: *const c_char,
    has_nodata: c_int,
    nodata: f64,
    bbox: *const c_char,
    columns: *const c_char,
    limit: i64,
    options: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    // SAFETY: as for `dggs_stream_py_scan_json_v2`.
    unsafe {
        ffi_call("profile_scan_v2", out_err, || {
            let json = with_scan_config(
                path,
                resolutions,
                categorical,
                format,
                crs,
                has_nodata,
                nodata,
                bbox,
                columns,
                limit,
                0,
                ptr::null(),
                PartitionRequirement::Optional,
                options,
                |mut cfg| {
                    let profile = dggs_stream_core::run_profile::RunProfile::new();
                    cfg.profile = Some(Arc::clone(&profile));
                    let (_, batches) = PyRasterScanner::new(cfg).batch_iter()?;
                    let mut rows = 0usize;
                    for batch in batches {
                        rows += batch?.num_rows;
                    }
                    // The iterator (and its stream) is dropped here, publishing the totals.
                    Ok(serde_json::json!({ "rows": rows, "profile": profile.report() }))
                },
            )?;
            Ok(CString::new(json.to_string())
                .unwrap_or_default()
                .into_raw())
        })
        .unwrap_or(ptr::null_mut())
    }
}
