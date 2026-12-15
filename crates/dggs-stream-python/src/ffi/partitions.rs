// -----------------------------------------------------------------------------
// Partitioned scans
// -----------------------------------------------------------------------------

use std::ffi::{c_char, c_int};
use std::ptr;

use dggs_stream_core::aggregator::multi_horizon::MultiResolutionConfig;
use dggs_stream_core::aggregator::OutputPolicy;
use dggs_stream_core::columnar::{
    compact_partial_stream, merge_partial_stream, ArrowArrayStream, ArrowSchema, PartialScanKind,
};

use crate::config::PyScanConfig;
use crate::ffi::args::{build_merge_config, kind_options, placeholder_partition};
use crate::ffi::v2::{
    batch_reader_from_config, dggs_stream_py_create_arrow_schema_v2,
    dggs_stream_py_plan_partitions_v2, with_scan_config, PartitionRequirement,
};
use crate::ffi::{ffi_call, opt_cstr, set_c_err};
use crate::scanner::{PyBatchReader, PyRasterScanner};
use dggs_stream_core::error::DggsStreamError;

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
/// their columns. Without `categorical` or `"ground_area"`, the kind is read from the
/// states' headers. With `"partial": true`, partial states are compacted back into
/// `(resolution, <grid>_index, partial_state)` without finalizing or applying filters.
/// Options that only affect reading pixels are validated and otherwise ignored.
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
        let owned = ptr::read(input);
        (*input).release = None;
        ffi_call("merge_partials", out_err, move || {
            let mut batches = owned
                .into_batches()?
                .filter(|batch| !matches!(batch, Ok(batch) if batch.num_rows == 0));
            let first = batches.next().transpose()?;
            // `categorical` and `ground_area` are each true, false or not given: the C
            // argument's 1 gives `categorical = true`, and `options` can give either flag
            // either way. A flag not given is read from the states' headers (so key-only
            // projections need neither), before the options are parsed, so kind-specific
            // options are checked against it. A flag given is authoritative: states of
            // another kind are refused by the merge.
            let options_str = opt_cstr(options);
            let (options_categorical, given_ground_area) = kind_options(options_str.as_deref());
            let given_categorical = match (categorical != 0, options_categorical) {
                (true, Some(false)) => {
                    return Err(DggsStreamError::InvalidParameter(
                        "categorical is given twice with different values".into(),
                    ))
                }
                (true, _) => Some(true),
                (false, given) => given,
            };
            let inferred = if given_categorical.is_none() || given_ground_area.is_none() {
                PartialScanKind::of_batches(first.as_slice())?
            } else {
                None
            };
            let (inferred_categorical, inferred_ground_area) = match inferred {
                Some(PartialScanKind::Categorical) => (true, false),
                Some(PartialScanKind::GroundArea) => (false, true),
                Some(PartialScanKind::GroundAreaCategorical) => (true, true),
                Some(PartialScanKind::Continuous) | None => (false, false),
            };
            let merge_categorical = given_categorical.unwrap_or(inferred_categorical);
            let merge_ground_area = given_ground_area.unwrap_or(inferred_ground_area);
            let mut cfg = build_merge_config(merge_categorical, columns, options)?;
            cfg.ground_area = merge_ground_area;
            let mut config = MultiResolutionConfig::new(cfg.resolutions.clone());
            cfg.apply_cell_options(&mut config);
            let kind = if cfg.ground_area && cfg.categorical {
                PartialScanKind::GroundAreaCategorical
            } else if cfg.ground_area {
                PartialScanKind::GroundArea
            } else if cfg.categorical {
                PartialScanKind::Categorical
            } else {
                PartialScanKind::Continuous
            };
            let batches = batches.map(|batch| {
                let batch = batch?;
                if let Some(expected) = inferred {
                    if let Some(found) = PartialScanKind::of_batches(std::slice::from_ref(&batch))? {
                        if found != expected {
                            return Err(DggsStreamError::InvalidParameter(format!(
                                "partial states of different scan kinds ({expected:?} and {found:?}) cannot be merged together"
                            )));
                        }
                    }
                }
                Ok(batch)
            });
            let (schema, merged) = if cfg.partial {
                if cfg.columns.as_ref().is_some_and(|c| !c.is_empty()) {
                    return Err(DggsStreamError::InvalidParameter(
                        "columns cannot be combined with partial=True; partial merges always \
                         output (resolution, <grid>_index, partial_state)"
                            .into(),
                    ));
                }
                if cfg.min_count.is_some()
                    || cfg.min_mean.is_some()
                    || cfg.max_mean.is_some()
                    || cfg.min_majority_fraction.is_some()
                {
                    return Err(DggsStreamError::InvalidParameter(
                        "partial merge cannot apply filters (min_count, min_mean, max_mean, \
                         min_majority_fraction); apply them on the final merge"
                            .into(),
                    ));
                }
                if cfg.output != OutputPolicy::default() {
                    return Err(DggsStreamError::InvalidParameter(
                        "nodata_policy, emit_nodata_value and decimals apply to final merges \
                         only, not partial=True"
                            .into(),
                    ));
                }
                compact_partial_stream(
                    kind,
                    first.into_iter().map(Ok).chain(batches),
                    &config,
                    cfg.batch_size,
                )?
            } else {
                // Resolve `columns` as the partitioned scans did, so a listed `partial_state`
                // (always appended by those scans) is accepted rather than unknown.
                let projection = PyScanConfig {
                    partition: Some(placeholder_partition()),
                    ..cfg.clone()
                }
                .resolve_projection()?;
                merge_partial_stream(
                    kind,
                    first.into_iter().map(Ok).chain(batches),
                    &config,
                    projection.as_deref(),
                    cfg.batch_size,
                )?
            };
            let stream = ArrowArrayStream::from_iterator(schema, merged.into_iter().map(Ok));
            Ok(Box::into_raw(Box::new(stream)))
        })
        .unwrap_or(ptr::null_mut())
    }
}
