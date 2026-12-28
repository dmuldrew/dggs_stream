use crate::ffi::{
    duckdb_create_logical_type, duckdb_destroy_logical_type, duckdb_table_function,
    duckdb_table_function_add_named_parameter, duckdb_table_function_add_parameter, duckdb_type,
    to_c_string, DuckDBType,
};

/// Add a positional parameter with automated logical type lifecycle management
///
/// # Safety
/// `func` must be a valid table function handle that has not yet been
/// registered.
pub unsafe fn add_positional_parameter(func: duckdb_table_function, duckdb_type: duckdb_type) {
    // SAFETY: `func` is a live, unregistered table function (caller contract).
    // DuckDB copies the logical type when adding the parameter, so destroying
    // our handle right after is the required single release.
    unsafe {
        let mut logical_type = duckdb_create_logical_type(duckdb_type);
        duckdb_table_function_add_parameter(func, logical_type);
        duckdb_destroy_logical_type(&mut logical_type);
    }
}

/// Add a named parameter with automated logical type lifecycle management
///
/// # Safety
/// `func` must be a valid table function handle that has not yet been
/// registered.
pub unsafe fn add_named_parameter(
    func: duckdb_table_function,
    name: &str,
    duckdb_type: duckdb_type,
) {
    let param_name = to_c_string(name);
    // SAFETY: `func` is a live, unregistered table function (caller contract);
    // DuckDB copies both the NUL-terminated name and the logical type, so the
    // type is destroyed once here and `param_name` only needs to outlive the call.
    unsafe {
        let mut logical_type = duckdb_create_logical_type(duckdb_type);
        duckdb_table_function_add_named_parameter(func, param_name.as_ptr(), logical_type);
        duckdb_destroy_logical_type(&mut logical_type);
    }
}

/// Register each `(name, type)` of `params` as a named parameter.
///
/// # Safety
/// `func` must be a valid table function handle that has not yet been registered.
pub unsafe fn add_named_parameters(func: duckdb_table_function, params: &[(&str, duckdb_type)]) {
    for &(name, duckdb_type) in params {
        // SAFETY: forwarded with the same contract.
        unsafe { add_named_parameter(func, name, duckdb_type) };
    }
}

/// Register standard named parameters shared across all raster aggregation functions
///
/// # Safety
/// `func` must be a valid table function handle that has not yet been
/// registered.
pub unsafe fn register_common_raster_named_parameters(func: duckdb_table_function) {
    // SAFETY: forwards the caller's live, unregistered `func` to
    // `add_named_parameter`, which has the same contract.
    unsafe {
        add_named_parameter(func, "grid", DuckDBType::Varchar);
        add_named_parameter(func, "resolution", DuckDBType::BigInt);
        add_named_parameter(func, "resolutions", DuckDBType::Varchar);
        add_named_parameter(func, "min_resolution", DuckDBType::BigInt);
        add_named_parameter(func, "max_resolution", DuckDBType::BigInt);
        add_named_parameter(func, "sampling", DuckDBType::Varchar);
        add_named_parameter(func, "band", DuckDBType::BigInt);
        add_named_parameter(func, "nodata", DuckDBType::Double);
        add_named_parameter(func, "scale_offset", DuckDBType::Boolean);
        add_named_parameter(func, "source_crs", DuckDBType::Varchar);
        add_named_parameter(func, "crs", DuckDBType::Varchar);
        add_named_parameter(func, "min_lon", DuckDBType::Double);
        add_named_parameter(func, "min_lat", DuckDBType::Double);
        add_named_parameter(func, "max_lon", DuckDBType::Double);
        add_named_parameter(func, "max_lat", DuckDBType::Double);
        add_named_parameter(func, "bbox", DuckDBType::Varchar);
        add_named_parameter(func, "h3_cell", DuckDBType::BigInt);
        add_named_parameter(func, "h3_hex", DuckDBType::Varchar);
        // A5 ids use all 64 bits, so BIGINT would reject about half of them.
        add_named_parameter(func, "a5_cell", DuckDBType::UBigInt);
        add_named_parameter(func, "a5_hex", DuckDBType::Varchar);
        // S2 ids use all 64 bits too (the face is the top three).
        add_named_parameter(func, "s2_cell", DuckDBType::UBigInt);
        add_named_parameter(func, "s2_hex", DuckDBType::Varchar);
        add_named_parameter(func, "healpix_cell", DuckDBType::UBigInt);
        add_named_parameter(func, "healpix_hex", DuckDBType::Varchar);
        // VARCHAR, so it takes `true`, `false` or `'identical'`; DuckDB casts boolean
        // literals to 'true' / 'false'.
        add_named_parameter(func, "compact", DuckDBType::Varchar);
        add_named_parameter(func, "overlap_rule", DuckDBType::Varchar);
        add_named_parameter(func, "workers", DuckDBType::BigInt);
        add_named_parameter(func, "threads", DuckDBType::BigInt);
        add_named_parameter(func, "decode_workers", DuckDBType::BigInt);
        add_named_parameter(func, "fetch_workers", DuckDBType::BigInt);
        add_named_parameter(func, "decode_budget_mb", DuckDBType::BigInt);
        add_named_parameter(func, "aggregation_budget_mb", DuckDBType::BigInt);
        add_named_parameter(func, "compaction_budget_mb", DuckDBType::BigInt);
        add_named_parameter(func, "compaction_tolerance", DuckDBType::Double);
        add_named_parameter(func, "strict_transforms", DuckDBType::Boolean);
        // What all-NoData cells and output precision look like.
        add_named_parameter(func, "nodata_policy", DuckDBType::Varchar);
        add_named_parameter(func, "emit_nodata_value", DuckDBType::Double);
        add_named_parameter(func, "decimals", DuckDBType::BigInt);
        // How pixels map onto cells.
        add_named_parameter(func, "transfer", DuckDBType::Varchar);
        add_named_parameter(func, "interpolation", DuckDBType::Varchar);
        add_named_parameter(func, "overlay_weighted", DuckDBType::Boolean);
        add_named_parameter(func, "mass_preserve", DuckDBType::Boolean);
        add_named_parameter(func, "valid_coverage_threshold", DuckDBType::Double);
        // Runtime telemetry of the scan, reported on stderr when it ends.
        add_named_parameter(func, "profile", DuckDBType::Boolean);
    }
}
