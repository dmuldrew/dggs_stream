//! Columnar JSON scan entry points.
//!
//! The legacy ABI shape is a compatibility shim over the canonical options-driven
//! implementation in [`crate::ffi::v2`].

use std::ffi::{c_char, c_int};
use std::ptr;

use crate::ffi::v2::dggs_stream_py_scan_json_v2;

/// Execute a scan and return a NUL-terminated JSON string containing columnar arrays.
/// Free the returned string with `dggs_stream_py_free_string`.
///
/// # Safety
/// Pointer arguments must be valid NUL-terminated C strings or NULL.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_scan_json(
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
    out_err: *mut *mut c_char,
) -> *mut c_char {
    // SAFETY: forwards the caller's arguments, which meet the `_ex` contract.
    unsafe {
        dggs_stream_py_scan_json_ex(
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
            ptr::null_mut(),
            out_err,
        )
    }
}

/// [`dggs_stream_py_scan_json`] with `strict_transforms` (non-zero fails the scan as
/// soon as a valid sample point cannot be transformed to WGS84) and
/// `out_transform_failures`, which receives the number of such points dropped.
///
/// # Safety
/// Pointer arguments must be valid NUL-terminated C strings or NULL;
/// `out_transform_failures` must be NULL or point to a writable `u64`.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_scan_json_ex(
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
    out_transform_failures: *mut u64,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    // SAFETY: forwards the caller's arguments, which meet the `_v2` contract, with no
    // options.
    unsafe {
        dggs_stream_py_scan_json_v2(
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
            out_transform_failures,
            out_err,
        )
    }
}
