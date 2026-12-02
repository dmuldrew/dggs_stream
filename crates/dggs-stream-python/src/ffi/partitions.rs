// -----------------------------------------------------------------------------
// Partitioned scans
// -----------------------------------------------------------------------------

use std::ffi::{c_char, c_int};
use std::ptr;

use dggs_stream_core::aggregator::multi_horizon::MultiResolutionConfig;
use dggs_stream_core::columnar::{
    merge_partial_batches_for, ArrowArrayStream, ArrowSchema, PartialScanKind,
};

use crate::config::PyScanConfig;
use crate::ffi::args::{build_py_scan_config_v2, placeholder_partition};
use crate::ffi::v2::{
    batch_reader_from_config, dggs_stream_py_create_arrow_schema_v2,
    dggs_stream_py_plan_partitions_v2, with_scan_config, PartitionRequirement,
};
use crate::ffi::{ffi_call, set_c_err};
use crate::scanner::{PyBatchReader, PyRasterScanner};

/// Plan the partitions of a raster scan: a JSON array of partition objects, each of which
/// can be passed (re-serialized) to the `_partitioned` scan entry points. `crs` and `bbox`
/// must match the scans'. Free the string with `dggs_stream_py_free_string`.
///
/// # Safety
/// Pointer arguments must be valid NUL-terminated C strings or NULL; `out_err` must be
/// NULL or a writable `char **`.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_plan_partitions(
    path: *const c_char,
    crs: *const c_char,
    bbox: *const c_char,
    target_chunks: i64,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    // SAFETY: forwards the caller's arguments, which meet the `_v2` contract, with no options.
    unsafe {
        dggs_stream_py_plan_partitions_v2(path, crs, bbox, target_chunks, ptr::null(), out_err)
    }
}

/// [`dggs_stream_py_create_arrow_schema`](crate::dggs_stream_py_create_arrow_schema) for a partitioned scan: the projected columns plus
/// `partial_state`.
///
/// # Safety
/// Pointer arguments must be valid NUL-terminated C strings or NULL.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_create_arrow_schema_partitioned(
    categorical: c_int,
    format: *const c_char,
    columns: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut ArrowSchema {
    // SAFETY: forwards the caller's arguments, which meet the `_v2` contract, with a
    // partitioned schema and no options.
    unsafe {
        dggs_stream_py_create_arrow_schema_v2(categorical, format, columns, 1, ptr::null(), out_err)
    }
}

/// [`dggs_stream_py_create_arrow_stream_ex`](crate::dggs_stream_py_create_arrow_stream_ex) scanning one partition (`partition`: a JSON
/// object from `dggs_stream_py_plan_partitions`). `limit` must be negative (none).
///
/// # Safety
/// Pointer arguments must be valid NUL-terminated C strings or NULL.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_create_arrow_stream_partitioned(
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
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: as for `dggs_stream_py_create_arrow_stream_v2`, except that this legacy ABI
    // requires a partition. The returned box is freed by `dggs_stream_py_free_arrow_stream`.
    unsafe {
        ffi_call("create_arrow_stream_partitioned", out_err, || {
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
                PartitionRequirement::Required,
                ptr::null(),
                |cfg| PyRasterScanner::new(cfg).to_arrow_c_stream(),
            )?;
            Ok(Box::into_raw(Box::new(stream)))
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// [`dggs_stream_py_open_batch_reader_ex`](crate::dggs_stream_py_open_batch_reader_ex) scanning one partition; see
/// [`dggs_stream_py_create_arrow_stream_partitioned`].
///
/// # Safety
/// Pointer arguments must be valid NUL-terminated C strings or NULL.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_open_batch_reader_partitioned(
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
    out_err: *mut *mut c_char,
) -> *mut PyBatchReader {
    // SAFETY: as for `dggs_stream_py_open_batch_reader_v2`, except that this legacy ABI
    // requires a partition. The returned box is freed by `dggs_stream_py_free_batch_reader`.
    unsafe {
        ffi_call("open_batch_reader_partitioned", out_err, || {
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
                PartitionRequirement::Required,
                ptr::null(),
                |cfg| batch_reader_from_config(cfg, batch_size),
            )?;
            Ok(Box::into_raw(Box::new(reader)))
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// Merge the partial rows of all partitions of a scan into final rows.
///
/// `input` is an `ArrowArrayStream` of `resolution` (UInt8), `h3_index` (UInt64) and
/// `partial_state` (Binary, no nulls) columns. It is moved: on return the caller's struct is
/// marked released, whatever the outcome. `categorical` and `columns` must match the scans'.
/// Returns a stream of the merged, filtered rows (free with `dggs_stream_py_free_arrow_stream`).
///
/// # Safety
/// `input` must be null or point to a valid `ArrowArrayStream`; the other pointer arguments
/// must be valid NUL-terminated C strings or NULL.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_merge_partials(
    input: *mut ArrowArrayStream,
    categorical: c_int,
    columns: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: forwards the caller's arguments, which meet the `_v2` contract, with no options.
    unsafe { dggs_stream_py_merge_partials_v2(input, categorical, columns, ptr::null(), out_err) }
}

/// [`dggs_stream_py_merge_partials`] with the scans' `options` JSON object (NULL for none), so
/// merged cells get the same filters (`min_count`, `min_mean`, `max_mean`,
/// `min_majority_fraction`) and quantile columns as the scans' final rows. With
/// `"ground_area": true`, the partials come from ground-area center scans and merge into
/// their columns. Options that only affect reading pixels are validated and otherwise
/// ignored.
///
/// # Safety
/// As for [`dggs_stream_py_merge_partials`]; `options` must be NULL or NUL-terminated.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_merge_partials_v2(
    input: *mut ArrowArrayStream,
    categorical: c_int,
    columns: *const c_char,
    options: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: `out_err` meets `set_c_err`'s contract and `columns` / `options` are null or
    // NUL-terminated (caller contract). Non-null `input` is a valid stream that we take over
    // with move semantics: the struct is copied out and the caller's copy loses its
    // `release`, so it is released exactly once, by `owned`'s `Drop`.
    unsafe {
        if input.is_null() {
            set_c_err(out_err, "input stream is NULL");
            return ptr::null_mut();
        }
        let mut owned = ptr::read(input);
        (*input).release = None;
        ffi_call("merge_partials", out_err, move || {
            let (_, batches) = owned.collect_batches()?;
            drop(owned);
            let cfg = build_py_scan_config_v2(
                c"merge".as_ptr(),
                ptr::null(),
                categorical,
                ptr::null(),
                ptr::null(),
                0,
                0.0,
                ptr::null(),
                columns,
                -1,
                options,
            )?;
            // Resolve `columns` as the partitioned scans did, so a listed `partial_state`
            // (always appended by those scans) is accepted rather than unknown.
            let projection = PyRasterScanner::new(PyScanConfig {
                partition: Some(placeholder_partition()),
                ..cfg.clone()
            })
            .resolve_projection()?;
            let mut config = MultiResolutionConfig::new(cfg.resolutions.clone());
            cfg.apply_cell_options(&mut config);
            // `ground_area` in `options` selects ground-area partials (rejected with
            // `categorical` by `resolve_projection`).
            let kind = if cfg.ground_area {
                PartialScanKind::GroundArea
            } else if cfg.categorical {
                PartialScanKind::Categorical
            } else {
                PartialScanKind::Continuous
            };
            let (schema, merged) = merge_partial_batches_for(
                kind,
                &batches,
                &config,
                projection.as_deref(),
                cfg.batch_size,
            )?;
            let stream = ArrowArrayStream::from_iterator(schema, merged.into_iter().map(Ok));
            Ok(Box::into_raw(Box::new(stream)))
        })
        .unwrap_or(ptr::null_mut())
    }
}

/// The kind of scan that encoded one `partial_state` value: 1 continuous (including weighted
/// overlay), 2 categorical, 3 ground area. Only the state's header is validated (the merge
/// validates the rest). Returns 0 and sets `out_err` for a malformed header or unknown kind.
///
/// # Safety
/// `state` must be valid for reads of `len` bytes (it may be NULL when `len` is 0);
/// `out_err` must be NULL or a writable `char **`.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_partial_state_kind(
    state: *const u8,
    len: usize,
    out_err: *mut *mut c_char,
) -> c_int {
    // SAFETY: `state` is valid for `len` bytes (caller contract); an empty slice needs no
    // pointer. `out_err` meets `ffi_call`'s contract.
    unsafe {
        let bytes: &[u8] = if len == 0 {
            &[]
        } else if state.is_null() {
            set_c_err(out_err, "state is NULL");
            return 0;
        } else {
            std::slice::from_raw_parts(state, len)
        };
        ffi_call("partial_state_kind", out_err, || {
            Ok(match PartialScanKind::of_state(bytes)? {
                PartialScanKind::Continuous => 1,
                PartialScanKind::Categorical => 2,
                PartialScanKind::GroundArea => 3,
            })
        })
        .unwrap_or(0)
    }
}
