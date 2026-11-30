//! Arrow C Data Interface schema and stream entry points.
//!
//! The pre-`v2` and `_ex` functions are compatibility shims over the canonical
//! options-driven entry points in [`crate::ffi::v2`].

use std::ffi::{c_char, c_int};
use std::ptr;

use dggs_stream_core::columnar::{ArrowArrayStream, ArrowSchema};

use crate::ffi::v2::{
    dggs_stream_py_create_arrow_schema_v2, dggs_stream_py_create_arrow_stream_v2,
};

/// Allocate a heap-boxed `ArrowSchema` for Python `__arrow_c_schema__`.
///
/// # Safety
/// Pointer arguments must be valid NUL-terminated C strings or NULL.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_create_arrow_schema(
    categorical: c_int,
    format: *const c_char,
    columns: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut ArrowSchema {
    // SAFETY: forwards the caller's arguments, which meet the `_v2` contract, with no
    // partition or options.
    unsafe {
        dggs_stream_py_create_arrow_schema_v2(categorical, format, columns, 0, ptr::null(), out_err)
    }
}

/// Free a heap-boxed `ArrowSchema` allocated by `dggs_stream_py_create_arrow_schema`.
///
/// # Safety
/// `ptr` must be null or returned by `dggs_stream_py_create_arrow_schema`.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_free_arrow_schema(ptr: *mut ArrowSchema) {
    // SAFETY: non-null `ptr` came from `Box::into_raw` in
    // `dggs_stream_py_create_arrow_schema` and is freed once (caller contract); dropping it
    // runs the schema's own release callback.
    unsafe {
        if !ptr.is_null() {
            drop(Box::from_raw(ptr));
        }
    }
}

/// Allocate a heap-boxed `ArrowArrayStream` for Python `__arrow_c_stream__`.
///
/// # Safety
/// Pointer arguments must be valid NUL-terminated C strings or NULL.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_create_arrow_stream(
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
) -> *mut ArrowArrayStream {
    // SAFETY: forwards the caller's arguments, which meet the `_ex` contract.
    unsafe {
        dggs_stream_py_create_arrow_stream_ex(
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
            out_err,
        )
    }
}

/// [`dggs_stream_py_create_arrow_stream`] with `strict_transforms`: when non-zero, the
/// stream fails as soon as a valid sample point cannot be transformed to WGS84.
///
/// # Safety
/// Pointer arguments must be valid NUL-terminated C strings or NULL.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_create_arrow_stream_ex(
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
    out_err: *mut *mut c_char,
) -> *mut ArrowArrayStream {
    // SAFETY: forwards the caller's arguments, which meet the `_v2` contract, with no
    // partition or options.
    unsafe {
        dggs_stream_py_create_arrow_stream_v2(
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
            ptr::null(),
            out_err,
        )
    }
}

/// Free a heap-boxed `ArrowArrayStream` allocated by `dggs_stream_py_create_arrow_stream`.
///
/// # Safety
/// `ptr` must be null or returned by `dggs_stream_py_create_arrow_stream`.
#[no_mangle]
pub unsafe extern "C" fn dggs_stream_py_free_arrow_stream(ptr: *mut ArrowArrayStream) {
    // SAFETY: non-null `ptr` came from `Box::into_raw` in
    // `dggs_stream_py_create_arrow_stream` and is freed once (caller contract); dropping it
    // releases the stream unless a consumer already moved it out.
    unsafe {
        if !ptr.is_null() {
            drop(Box::from_raw(ptr));
        }
    }
}
