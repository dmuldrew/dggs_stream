//! DuckDB's C API: the bindings generated from DuckDB's own `duckdb_extension.h`
//! (`libduckdb-sys`), re-exported with the few helpers the extension adds.
//!
//! Linux DuckDB binaries do not export the C API symbols, so every call goes through the
//! `duckdb_ext_api_v1` function table that DuckDB hands over at load time
//! ([`install_api_table`]). Calling a function before that, or one that the requested API
//! version does not have, panics.
#![allow(non_snake_case)]

use std::ffi::c_void;
use std::mem::{offset_of, size_of};
use std::sync::atomic::{AtomicBool, Ordering};

pub use libduckdb_sys::*;

/// Minimum C extension API version requested from DuckDB's `get_api`.
#[cfg(not(feature = "duckdb-api-v1_5_6"))]
pub const DUCKDB_C_API_VERSION: &str = "v1.2.0";
/// Minimum C extension API version requested from DuckDB's `get_api`.
#[cfg(feature = "duckdb-api-v1_5_6")]
pub const DUCKDB_C_API_VERSION: &str = "v1.5.6";

/// Number of leading `duckdb_ext_api_v1` slots that every DuckDB accepting
/// [`DUCKDB_C_API_VERSION`] provides, named by the last function stable in that version.
#[cfg(not(feature = "duckdb-api-v1_5_6"))]
pub const API_TABLE_LEN: usize =
    offset_of!(duckdb_ext_api_v1, duckdb_append_null) / size_of::<usize>() + 1;
/// Number of leading `duckdb_ext_api_v1` slots that every DuckDB accepting
/// [`DUCKDB_C_API_VERSION`] provides, named by the last function stable in that version.
#[cfg(feature = "duckdb-api-v1_5_6")]
pub const API_TABLE_LEN: usize =
    offset_of!(duckdb_ext_api_v1, duckdb_get_timestamp_tz_ns) / size_of::<usize>() + 1;

/// Slots in the generated table, which follows the newest DuckDB the bindings know.
const GENERATED_TABLE_LEN: usize = size_of::<duckdb_ext_api_v1>() / size_of::<usize>();

// A stable API version never gains, loses or moves slots. If a `libduckdb-sys` update trips
// this, its table no longer matches the version requested above.
#[cfg(not(feature = "duckdb-api-v1_5_6"))]
const _: () = assert!(API_TABLE_LEN == 357);
#[cfg(feature = "duckdb-api-v1_5_6")]
const _: () = assert!(API_TABLE_LEN == 548);

static API_TABLE_INSTALLED: AtomicBool = AtomicBool::new(false);

/// Whether DuckDB's function table has been installed, so C API calls can be made.
pub fn is_api_installed() -> bool {
    API_TABLE_INSTALLED.load(Ordering::Acquire)
}

/// Installs the `duckdb_ext_api_v1` table returned by `access->get_api`, which DuckDB only
/// keeps alive during extension init. Reinstalling overwrites the previous functions.
///
/// # Safety
/// `table` must point to a `duckdb_ext_api_v1` of at least [`DUCKDB_C_API_VERSION`], i.e.
/// [`API_TABLE_LEN`] function pointers.
pub unsafe fn install_api_table(table: *const c_void) {
    /// Hands the generated initializer the table passed as `info`.
    unsafe extern "C" fn table_from_info(
        info: duckdb_extension_info,
        _version: *const std::ffi::c_char,
    ) -> *const c_void {
        info as *const c_void
    }

    // The generated initializer reads every slot it knows, past the end of the table of an
    // older DuckDB. Give it a full-size copy whose slots beyond the requested version are null.
    let mut full: [*const c_void; GENERATED_TABLE_LEN] = [std::ptr::null(); GENERATED_TABLE_LEN];
    let access = duckdb_extension_access {
        set_error: None,
        get_database: None,
        get_api: Some(table_from_info),
    };
    // SAFETY: `table` holds `API_TABLE_LEN` pointer-sized slots (caller contract) and `full` at
    // least as many. A `duckdb_ext_api_v1` is only nullable function pointers, so `full` is a
    // valid one; the initializer copies its slots out before returning.
    let installed = unsafe {
        std::ptr::copy_nonoverlapping(table.cast(), full.as_mut_ptr(), API_TABLE_LEN);
        duckdb_rs_extension_api_init(full.as_mut_ptr().cast(), &access, DUCKDB_C_API_VERSION)
    };
    debug_assert_eq!(installed, Ok(true));
    API_TABLE_INSTALLED.store(true, Ordering::Release);
}

/// Short names for the generated `duckdb_type` constants.
pub mod DuckDBType {
    pub use libduckdb_sys::{
        DUCKDB_TYPE_DUCKDB_TYPE_ARRAY as Array, DUCKDB_TYPE_DUCKDB_TYPE_BIGINT as BigInt,
        DUCKDB_TYPE_DUCKDB_TYPE_BIT as Bit, DUCKDB_TYPE_DUCKDB_TYPE_BLOB as Blob,
        DUCKDB_TYPE_DUCKDB_TYPE_BOOLEAN as Boolean, DUCKDB_TYPE_DUCKDB_TYPE_DATE as Date,
        DUCKDB_TYPE_DUCKDB_TYPE_DECIMAL as Decimal, DUCKDB_TYPE_DUCKDB_TYPE_DOUBLE as Double,
        DUCKDB_TYPE_DUCKDB_TYPE_ENUM as Enum, DUCKDB_TYPE_DUCKDB_TYPE_FLOAT as Float,
        DUCKDB_TYPE_DUCKDB_TYPE_GEOMETRY as Geometry, DUCKDB_TYPE_DUCKDB_TYPE_HUGEINT as HugeInt,
        DUCKDB_TYPE_DUCKDB_TYPE_INTEGER as Integer, DUCKDB_TYPE_DUCKDB_TYPE_INTERVAL as Interval,
        DUCKDB_TYPE_DUCKDB_TYPE_INVALID as Invalid, DUCKDB_TYPE_DUCKDB_TYPE_LIST as List,
        DUCKDB_TYPE_DUCKDB_TYPE_MAP as Map, DUCKDB_TYPE_DUCKDB_TYPE_SMALLINT as SmallInt,
        DUCKDB_TYPE_DUCKDB_TYPE_STRUCT as Struct, DUCKDB_TYPE_DUCKDB_TYPE_TIME as Time,
        DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP as Timestamp,
        DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_MS as TimestampMs,
        DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_NS as TimestampNs,
        DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_S as TimestampS,
        DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_TZ as TimestampTz,
        DUCKDB_TYPE_DUCKDB_TYPE_TIME_TZ as TimeTz, DUCKDB_TYPE_DUCKDB_TYPE_TINYINT as TinyInt,
        DUCKDB_TYPE_DUCKDB_TYPE_UBIGINT as UBigInt, DUCKDB_TYPE_DUCKDB_TYPE_UHUGEINT as UHugeInt,
        DUCKDB_TYPE_DUCKDB_TYPE_UINTEGER as UInteger, DUCKDB_TYPE_DUCKDB_TYPE_UNION as Union,
        DUCKDB_TYPE_DUCKDB_TYPE_USMALLINT as USmallInt,
        DUCKDB_TYPE_DUCKDB_TYPE_UTINYINT as UTinyInt, DUCKDB_TYPE_DUCKDB_TYPE_UUID as Uuid,
        DUCKDB_TYPE_DUCKDB_TYPE_VARCHAR as Varchar,
    };
}

/// Short names for the generated `duckdb_state` constants.
pub mod DuckDBState {
    pub use libduckdb_sys::{
        duckdb_state_DuckDBError as Error, duckdb_state_DuckDBSuccess as Success,
    };
}

/// Short names for the generated `duckdb_file_flag` constants the extension uses.
pub mod DuckDBFileFlag {
    pub use libduckdb_sys::{
        duckdb_file_flag_DUCKDB_FILE_FLAG_CREATE as Create,
        duckdb_file_flag_DUCKDB_FILE_FLAG_CREATE_NEW as CreateNew,
        duckdb_file_flag_DUCKDB_FILE_FLAG_READ as Read,
        duckdb_file_flag_DUCKDB_FILE_FLAG_WRITE as Write,
    };
}

/// Short names for the generated `duckdb_config_option_scope` constants the extension uses.
pub mod DuckDBConfigOptionScope {
    pub use libduckdb_sys::{
        duckdb_config_option_scope_DUCKDB_CONFIG_OPTION_SCOPE_GLOBAL as Global,
        duckdb_config_option_scope_DUCKDB_CONFIG_OPTION_SCOPE_INVALID as Invalid,
        duckdb_config_option_scope_DUCKDB_CONFIG_OPTION_SCOPE_SESSION as Session,
    };
}

/// Reads the inline or out-of-line payload of a `duckdb_string_t`.
pub trait DuckDbString {
    /// Borrows the raw bytes (VARCHAR or BLOB payload).
    ///
    /// # Safety
    /// `self` must be initialized by DuckDB, and the vector that owns it must stay live and
    /// unchanged for the duration of the returned borrow.
    unsafe fn as_bytes(&self) -> &[u8];

    /// Borrows the string data as a Rust string slice (`""` if not UTF-8).
    ///
    /// # Safety
    /// Same as [`Self::as_bytes`].
    #[inline(always)]
    unsafe fn as_str(&self) -> &str {
        // SAFETY: same contract as `as_bytes`, forwarded from our caller.
        std::str::from_utf8(unsafe { self.as_bytes() }).unwrap_or("")
    }
}

impl DuckDbString for duckdb_string_t {
    #[inline(always)]
    unsafe fn as_bytes(&self) -> &[u8] {
        // SAFETY: both union variants start with the `u32` length, so it can be read through
        // either. DuckDB stores at most 12 bytes inline and longer strings behind a pointer to
        // `length` initialized bytes, valid for the borrow (caller contract).
        unsafe {
            let len = self.value.inlined.length as usize;
            let data = if len <= 12 {
                self.value.inlined.inlined.as_ptr()
            } else {
                self.value.pointer.ptr
            };
            if data.is_null() {
                &[]
            } else {
                std::slice::from_raw_parts(data.cast(), len)
            }
        }
    }
}

/// Builds the `duckdb_string_t` DuckDB would store for `bytes`. Longer strings point into
/// `bytes`, which must outlive every read of the result. Used by tests.
#[doc(hidden)]
pub fn duckdb_string_from(bytes: &[u8]) -> duckdb_string_t {
    let length = u32::try_from(bytes.len()).expect("DuckDB strings are at most 4 GiB");
    let mut value = duckdb_string_t__bindgen_ty_1 {
        inlined: duckdb_string_t__bindgen_ty_1__bindgen_ty_2 {
            length,
            inlined: [0; 12],
        },
    };
    if bytes.len() <= 12 {
        // SAFETY: `value` was just built with this variant, whose buffer holds 12 bytes.
        let inlined = unsafe { &mut value.inlined.inlined };
        for (to, from) in inlined.iter_mut().zip(bytes) {
            *to = *from as std::ffi::c_char;
        }
    } else {
        value.pointer = duckdb_string_t__bindgen_ty_1__bindgen_ty_1 {
            length,
            prefix: std::array::from_fn(|i| bytes[i] as std::ffi::c_char),
            ptr: bytes.as_ptr() as *mut std::ffi::c_char,
        };
    }
    duckdb_string_t { value }
}

/// An empty `duckdb_result` for DuckDB to fill in.
pub fn empty_result() -> duckdb_result {
    // SAFETY: `duckdb_result` is integers and nullable pointers, for which zero is valid.
    unsafe { std::mem::zeroed() }
}

/// Check if a specific row in a validity mask is valid.
/// If `validity` is NULL, all rows in DuckDB are considered valid.
///
/// # Safety
/// `validity` must be null or the validity mask of a live vector, and
/// `row` must be below that vector's capacity.
#[inline(always)]
pub unsafe fn duckdb_validity_is_valid(validity: *mut u64, row: idx_t) -> bool {
    if validity.is_null() {
        true
    } else {
        // SAFETY: non-null mask of a live vector with `row` below its capacity
        // (caller contract), so the bit DuckDB reads is in bounds.
        unsafe { duckdb_validity_row_is_valid(validity, row) }
    }
}

/// Mark a specific row in a vector as invalid (NULL).
///
/// # Safety
/// `vector` must be null or a live, writable vector, and `row` must be
/// below its capacity.
#[inline(always)]
pub unsafe fn duckdb_vector_set_row_invalid(vector: duckdb_vector, row: idx_t) {
    if vector.is_null() {
        return;
    }
    // SAFETY: `vector` is a live, writable vector and `row` is below its
    // capacity (caller contract). `ensure_validity_writable` allocates the mask
    // if needed, and the mask returned afterwards covers the full capacity.
    unsafe {
        duckdb_vector_ensure_validity_writable(vector);
        let validity = duckdb_vector_get_validity(vector);
        if !validity.is_null() {
            duckdb_validity_set_row_invalid(validity, row);
        }
    }
}

/// Rows per vector, or DuckDB's default of 2048 when no table is installed (unit tests).
pub fn get_vector_size() -> usize {
    if is_api_installed() {
        // SAFETY: the table is installed and the call has no preconditions.
        let size = unsafe { duckdb_vector_size() } as usize;
        if size > 0 {
            return size;
        }
    }
    2048
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    #[test]
    fn test_duckdb_validity_null_pointer_is_valid() {
        // If validity is NULL, all rows are treated as valid
        // SAFETY: a null mask is never dereferenced.
        assert!(unsafe { duckdb_validity_is_valid(std::ptr::null_mut(), 0) });
        // SAFETY: as above.
        assert!(unsafe { duckdb_validity_is_valid(std::ptr::null_mut(), 100) });
    }

    #[test]
    fn test_get_vector_size_fallback() {
        let sz = get_vector_size();
        assert!(sz > 0);
    }

    #[test]
    fn test_duckdb_string_t_reads_inline_and_pointer_payloads() {
        assert_eq!(size_of::<duckdb_string_t>(), 16);
        let raw = b"this_is_a_longer_32_byte_string!";
        // 12 bytes is the longest inline string; an H3 hex string (15) is out of line.
        for len in [0, 1, 4, 11, 12, 13, 15, 32] {
            let s = duckdb_string_from(&raw[..len]);
            // SAFETY: `raw` outlives `s`.
            unsafe {
                assert_eq!(s.value.inlined.length as usize, len);
                assert_eq!(s.as_bytes(), &raw[..len]);
                assert_eq!(s.as_str().as_bytes(), &raw[..len]);
            }
        }
    }

    #[test]
    fn test_duckdb_string_t_null_and_invalid_utf8_safety() {
        let mut null = duckdb_string_from(b"longer than twelve");
        null.value.pointer.ptr = std::ptr::null_mut();
        // SAFETY: a null pointer is never dereferenced.
        assert_eq!(unsafe { null.as_bytes() }, b"");
        let invalid = duckdb_string_from(&[0xFF, 0xFE, 0xFD]);
        // SAFETY: the inline payload is initialized.
        assert_eq!(unsafe { invalid.as_str() }, "");
    }

    /// A table as short as the requested version allows, as an older DuckDB hands over: Miri
    /// reports any read past its end, and functions beyond it stay unavailable.
    #[test]
    fn test_install_api_table_reads_only_the_requested_version() {
        unsafe extern "C" fn vector_size() -> idx_t {
            2048
        }
        unsafe extern "C" fn library_version() -> *const std::ffi::c_char {
            c"v1.2.0".as_ptr()
        }
        let mut table = vec![std::ptr::null::<c_void>(); API_TABLE_LEN];
        // Every function other tests of this process may reach once a table is installed.
        for (offset, function) in [
            (
                offset_of!(duckdb_ext_api_v1, duckdb_vector_size),
                vector_size as *const c_void,
            ),
            (
                offset_of!(duckdb_ext_api_v1, duckdb_library_version),
                library_version as *const c_void,
            ),
        ] {
            table[offset / size_of::<usize>()] = function;
        }
        // SAFETY: `table` has `API_TABLE_LEN` slots, and its functions have the right signatures.
        unsafe { install_api_table(table.as_ptr().cast()) };
        drop(table);
        assert!(is_api_installed());
        // SAFETY: the table is installed; an uninstalled function would panic.
        assert_eq!(unsafe { duckdb_vector_size() }, 2048);
    }

    #[test]
    fn test_delete_boxed_lifecycle_and_null_safety() {
        struct DropTracker {
            dropped: Arc<AtomicBool>,
        }

        impl Drop for DropTracker {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::SeqCst);
            }
        }

        // 1. Verify delete_boxed deallocates and invokes Drop
        let flag = Arc::new(AtomicBool::new(false));
        let tracker = Box::new(DropTracker {
            dropped: Arc::clone(&flag),
        });
        let raw_ptr = Box::into_raw(tracker) as *mut c_void;
        assert!(!flag.load(Ordering::SeqCst));

        // SAFETY: `raw_ptr` came from `Box::into_raw(Box<DropTracker>)` and is
        // freed exactly once here.
        unsafe {
            crate::functions::bind_utils::delete_boxed::<DropTracker>(raw_ptr);
        }
        assert!(
            flag.load(Ordering::SeqCst),
            "delete_boxed must invoke Drop and reclaim memory"
        );

        // 2. Verify delete_boxed handles null pointer safely without panic
        // SAFETY: null is explicitly allowed and ignored.
        unsafe {
            crate::functions::bind_utils::delete_boxed::<DropTracker>(std::ptr::null_mut());
        }
    }
}
