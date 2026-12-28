use crate::ffi::duckdb_c::*;
use crate::ffi::to_c_string;
use std::sync::atomic::{AtomicBool, Ordering};

static SPATIAL_LOADED: AtomicBool = AtomicBool::new(false);

/// Sets the global flag indicating whether spatial extension or GEOMETRY type is active
pub fn set_spatial_loaded(loaded: bool) {
    SPATIAL_LOADED.store(loaded, Ordering::Release);
}

/// Parses a DuckDB version string (e.g. "v1.2.0", "v1.5.0") and checks if it is at least (req_major, req_minor)
pub fn parse_version_string(ver_str: &str, req_major: u32, req_minor: u32) -> bool {
    let s = ver_str.strip_prefix('v').unwrap_or(ver_str);
    let mut parts = s.split('.');
    if let (Some(maj_s), Some(min_s)) = (parts.next(), parts.next()) {
        if let (Ok(maj), Ok(min)) = (maj_s.parse::<u32>(), min_s.parse::<u32>()) {
            if maj > req_major || (maj == req_major && min >= req_minor) {
                return true;
            }
        }
    }
    false
}

/// Checks if the runtime DuckDB library version is at least (req_major, req_minor)
pub fn is_duckdb_version_at_least(req_major: u32, req_minor: u32) -> bool {
    if !is_api_installed() {
        return false;
    }
    // SAFETY: the table is installed; the call has no preconditions and returns a static
    // NUL-terminated string (or null, which is checked).
    unsafe {
        let version = duckdb_library_version();
        !version.is_null()
            && parse_version_string(
                &std::ffi::CStr::from_ptr(version).to_string_lossy(),
                req_major,
                req_minor,
            )
    }
}

/// Checks if DuckDB has spatial capabilities or native GEOMETRY type available
pub fn is_geometry_available() -> bool {
    // 1. In DuckDB >= 1.5, GEOMETRY is a built-in native type in core DuckDB
    if is_duckdb_version_at_least(1, 5) {
        return true;
    }
    // 2. Otherwise check if spatial was detected at init or runtime
    SPATIAL_LOADED.load(Ordering::Acquire)
}

/// Probes the DuckDB database to check if spatial extension is loaded or GEOMETRY type is registered
///
/// # Safety
/// `con` must be a valid, open DuckDB connection.
pub unsafe fn is_spatial_loaded_query(con: duckdb_connection) -> bool {
    let mut result = empty_result();
    let query = to_c_string(
        "SELECT 1 FROM duckdb_extensions() WHERE extension_name = 'spatial' AND loaded = true \
         UNION SELECT 1 FROM duckdb_types() WHERE type_name = 'GEOMETRY' LIMIT 1;",
    );
    // SAFETY: `con` is a valid open connection (caller contract), `query` is a
    // NUL-terminated string outliving the call, and `result` is a local the
    // query fills in. A non-null fetched chunk is owned by us and destroyed
    // once; `result` is destroyed once on every path, which DuckDB requires
    // even when the query fails.
    unsafe {
        let state = duckdb_query(con, query.as_ptr(), &mut result);
        let is_loaded = if state == DuckDBState::Success {
            let mut chunk = duckdb_fetch_chunk(result);
            if chunk.is_null() {
                false
            } else {
                let has_rows = duckdb_data_chunk_get_size(chunk) > 0;
                duckdb_destroy_data_chunk(&mut chunk);
                has_rows
            }
        } else {
            false
        };
        duckdb_destroy_result(&mut result);
        is_loaded
    }
}

/// Creates a DuckDB GEOMETRY logical type using the native storage type
/// (guaranteed by the v1.5.6 API).
///
/// # Safety
/// The DuckDB C API must be initialized. The caller owns the returned
/// type and must release it with `duckdb_destroy_logical_type`.
#[cfg(feature = "duckdb-api-v1_5_6")]
pub unsafe fn create_geometry_logical_type() -> duckdb_logical_type {
    // SAFETY: type ids are DuckDB-owned; we create our own handle.
    unsafe { duckdb_create_logical_type(DuckDBType::Geometry) }
}

/// Creates a DuckDB GEOMETRY logical type using the appropriate strategy:
/// 1. If DuckDB >= 1.5, attempts to create native DuckDBType::Geometry (40).
/// 2. Fallback: Creates DuckDBType::Blob and aliases it as "GEOMETRY",
///    which is the universal DuckDB spatial convention.
///
/// # Safety
/// The DuckDB C API must be initialized. The caller owns the returned
/// type and must release it with `duckdb_destroy_logical_type`.
#[cfg(not(feature = "duckdb-api-v1_5_6"))]
pub unsafe fn create_geometry_logical_type() -> duckdb_logical_type {
    // SAFETY: the C API is initialized (caller contract). `Geometry` (40) is only
    // requested from DuckDB >= 1.5, which defines it; ownership of the returned
    // type passes to the caller. `set_alias` copies the NUL-terminated alias.
    unsafe {
        if is_duckdb_version_at_least(1, 5) {
            let geom_type = duckdb_create_logical_type(DuckDBType::Geometry);
            if !geom_type.is_null() {
                return geom_type;
            }
        }
        let blob_type = duckdb_create_logical_type(DuckDBType::Blob);
        let alias = to_c_string("GEOMETRY");
        duckdb_logical_type_set_alias(blob_type, alias.as_ptr());
        blob_type
    }
}
