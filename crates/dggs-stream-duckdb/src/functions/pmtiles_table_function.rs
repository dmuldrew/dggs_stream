//! DuckDB Table Function for Direct GeoTIFF-to-PMTiles v3 Generation
//!
//! Exposes:
//!   SELECT * FROM h3_raster_to_pmtiles('california_dem.tif', 'california_elevation.pmtiles', resolution := 8);

use std::ffi::c_void;
use std::fs::File;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use crate::ffi::duckdb_c::*;
use crate::ffi::{ffi_bind_guard, ffi_init_guard, ffi_scan_guard, to_c_string};
use crate::functions::bind_utils::lifecycle::set_table_function_init_data;
use crate::functions::bind_utils::{
    add_named_parameter, add_positional_parameter, delete_boxed,
    register_common_raster_named_parameters, BindHelper, ChunkWriter, CommonRasterParams,
};
use crate::grid::GridKind;
use crate::pmtiles::mvt::PropertyFilter;
use crate::pmtiles::tiler::{grid_res_to_zoom, PmtilesTiler};
use parquet::file::reader::{FileReader, SerializedFileReader};

/// Bind data parsed during SQL query planning
pub struct PmtilesBindData {
    pub common: CommonRasterParams,
    pub output_pmtiles: String,
    pub is_categorical: bool,
    pub properties: Option<String>,
}

/// Global execution state for the single-row generator
pub struct PmtilesGlobalData {
    pub executed: AtomicBool,
}

/// Declare output columns matching the PMTiles summary schema
fn add_pmtiles_summary_columns(bind: &BindHelper) {
    bind.add_result_column("total_cells", DuckDBType::BigInt);
    bind.add_result_column("pmtiles_size_bytes", DuckDBType::BigInt);
    bind.add_result_column("min_zoom", DuckDBType::BigInt);
    bind.add_result_column("max_zoom", DuckDBType::BigInt);
    bind.add_result_column("elapsed_ms", DuckDBType::Double);
    bind.add_result_column("output_path", DuckDBType::Varchar);
    bind.add_result_column("status", DuckDBType::Varchar);
    // Valid samples dropped by failed coordinate transforms (0 for Parquet input).
    bind.add_result_column("transform_failures", DuckDBType::BigInt);
    // SAFETY: a `BindHelper` always wraps the live bind handle of the current
    // bind callback (its construction contract).
    unsafe { duckdb_bind_set_cardinality(bind.info(), 1, true) };
}

/// Bind callback: parses input arguments and defines output table schema
///
/// # Safety
/// `info` must be the valid bind info DuckDB passes to this callback.
pub unsafe extern "C" fn pmtiles_bind(info: duckdb_bind_info) {
    // SAFETY: forwarded with `GridKind::H3` as default.
    unsafe { pmtiles_bind_for::<{ GridKind::H3 as u8 }>(info) }
}

/// Bind callback for `a5_raster_to_pmtiles` (defaulting `grid` to `GridKind::A5`).
///
/// # Safety
/// `info` must be the valid bind info DuckDB passes to this callback.
pub unsafe extern "C" fn a5_pmtiles_bind(info: duckdb_bind_info) {
    // SAFETY: forwarded with `GridKind::A5` as default.
    unsafe { pmtiles_bind_for::<{ GridKind::A5 as u8 }>(info) }
}

/// Bind callback for `<grid>_raster_to_pmtiles`, defaulting `grid` to the grid whose
/// discriminant is `GRID`.
///
/// # Safety
/// `info` must be the valid bind info DuckDB passes to this callback.
pub unsafe extern "C" fn grid_pmtiles_bind<const GRID: u8>(info: duckdb_bind_info) {
    // SAFETY: forwarded with the same contract.
    unsafe { pmtiles_bind_for::<GRID>(info) }
}

unsafe fn pmtiles_bind_for<const GRID: u8>(info: duckdb_bind_info) {
    // SAFETY: DuckDB passes this bind callback a live `info` (contract above), and the
    // `BindHelper` wrapping it is only used inside this callback. Logical types we create
    // are destroyed once after DuckDB copies them. The boxed `PmtilesBindData` is handed to
    // DuckDB together with `delete_boxed::<PmtilesBindData>`, its matching destructor,
    // which DuckDB calls exactly once.
    unsafe {
        ffi_bind_guard(info, || {
            let bind = BindHelper::new(info);
            let default_grid = GridKind::from_index(GRID);
            let func_name = format!("{default_grid}_raster_to_pmtiles");

            if bind.parameter_count() < 2 {
                bind.set_error(&format!(
                    "{func_name} requires at least 2 arguments: file_path and output_pmtiles",
                ));
                return;
            }

            // 0: file_path (VARCHAR)
            if bind.get_string_param(0).is_none() {
                bind.set_error("Invalid file_path parameter");
                return;
            }

            // 1: output_pmtiles (VARCHAR)
            let output_pmtiles = match bind.get_string_param(1) {
                Some(s) => s,
                None => {
                    bind.set_error("Invalid output_pmtiles parameter");
                    return;
                }
            };

            let Some(common) = bind.parse_common_raster_params_for(&func_name, default_grid, false)
            else {
                return;
            };
            let Some(values) = bind.parse_kind(&common) else {
                return;
            };
            let is_categorical = values == dggs_stream_core::kind::RasterKind::Categorical;
            let properties = bind.get_named_string("properties");
            if let Err(e) = PropertyFilter::for_raster(properties.as_deref(), is_categorical) {
                bind.set_error(&e.to_string());
                return;
            }

            add_pmtiles_summary_columns(&bind);

            let bind_data = Box::new(PmtilesBindData {
                common,
                output_pmtiles,
                is_categorical,
                properties,
            });
            duckdb_bind_set_bind_data(
                info,
                Box::into_raw(bind_data) as *mut c_void,
                Some(delete_boxed::<PmtilesBindData>),
            );
        });
    }
}

/// Init callback
///
/// # Safety
/// `info` must be the valid init info DuckDB passes to this callback.
pub unsafe extern "C" fn pmtiles_init(info: duckdb_init_info) {
    // SAFETY: DuckDB passes this init callback a live `info`; the `PmtilesGlobalData`
    // handed over is `Send + Sync` (only an atomic flag).
    unsafe {
        ffi_init_guard(info, || {
            set_table_function_init_data(
                info,
                PmtilesGlobalData {
                    executed: AtomicBool::new(false),
                },
            );
        });
    }
}

/// Scan callback: runs GeoTIFF-to-PMTiles conversion and streams the single summary row
///
/// # Safety
/// `info` and `output` must be the handles DuckDB passes to this scan
/// callback, with `output` laid out as the columns declared at bind time.
pub unsafe extern "C" fn pmtiles_scan(info: duckdb_function_info, output: duckdb_data_chunk) {
    // SAFETY: DuckDB passes this scan callback live `info`/`output` handles. The bind/init
    // pointers are the `Box<PmtilesBindData>`/`Box<PmtilesGlobalData>` installed earlier
    // (null-checked), alive until the query ends and only borrowed immutably;
    // `PmtilesGlobalData` synchronizes its own mutable state. `output` has the summary
    // columns declared at bind, and the single row's values match their declared types
    // (BIGINT `i64`, DOUBLE `f64`, VARCHAR strings).
    unsafe {
        ffi_scan_guard(info, output, || {
            let bind_data_ptr = duckdb_function_get_bind_data(info) as *const PmtilesBindData;
            let global_data_ptr = duckdb_function_get_init_data(info) as *const PmtilesGlobalData;
            if bind_data_ptr.is_null() || global_data_ptr.is_null() {
                duckdb_data_chunk_set_size(output, 0);
                return;
            }
            let bind_data = &*bind_data_ptr;
            let global_data = &*global_data_ptr;

            if global_data.executed.swap(true, Ordering::SeqCst) {
                duckdb_data_chunk_set_size(output, 0);
                return;
            }

            let mut config = bind_data.common.scan_config();
            config.properties = bind_data.properties.clone();
            let failures = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
            config.transform_failure_counter = Some(std::sync::Arc::clone(&failures));

            let start = Instant::now();
            let result = if bind_data.is_categorical {
                PmtilesTiler::process_categorical_geotiff_to_pmtiles(
                    &bind_data.common.file_path,
                    &bind_data.output_pmtiles,
                    config,
                )
            } else {
                PmtilesTiler::process_geotiff_to_pmtiles(
                    &bind_data.common.file_path,
                    &bind_data.output_pmtiles,
                    config,
                )
            };
            let elapsed = start.elapsed();

            let (total_cells, size_bytes, status) = match result {
                Ok(count) => {
                    let sz = File::open(&bind_data.output_pmtiles)
                        .and_then(|f| f.metadata())
                        .map(|m| m.len() as i64)
                        .unwrap_or(0);
                    (count as i64, sz, "SUCCESS".to_string())
                }
                Err(e) => (0i64, 0i64, format!("ERROR: {}", e)),
            };

            let mut min_z = 255u8;
            let mut max_z = 0u8;
            for &r in &bind_data.common.resolutions {
                let z = grid_res_to_zoom(bind_data.common.grid, r);
                if z < min_z {
                    min_z = z;
                }
                if z > max_z {
                    max_z = z;
                }
            }

            // Populate the 1 output summary row
            let writer = ChunkWriter::new(output);
            writer.set_int64(0, 0, total_cells);
            writer.set_int64(1, 0, size_bytes);
            writer.set_int64(2, 0, min_z as i64);
            writer.set_int64(3, 0, max_z as i64);
            writer.set_double(4, 0, elapsed.as_secs_f64() * 1000.0);
            writer.set_string(5, 0, &bind_data.output_pmtiles);
            writer.set_string(6, 0, &status);
            writer.set_int64(7, 0, failures.load(Ordering::Relaxed) as i64);
            writer.set_size(1);
        });
    }
}

/// Bind data parsed during SQL query planning for Parquet to PMTiles
pub struct ParquetPmtilesBindData {
    pub parquet_path: String,
    pub output_pmtiles: String,
    pub h3_column: Option<String>,
}

/// Global execution state for the single-row generator
pub struct ParquetPmtilesGlobalData {
    pub executed: AtomicBool,
}

// `h3_parquet_to_pmtiles` historically defaults to column 0 when no recognized
// cell name is present. Core auto-detection intentionally rejects that case, so
// this H3-only compatibility entry point names the first column explicitly.
fn h3_column_or_legacy_first(parquet_path: &str, h3_column: Option<&str>) -> Option<String> {
    if h3_column.is_some() {
        return h3_column.map(str::to_owned);
    }
    let file = File::open(parquet_path).ok()?;
    let reader = SerializedFileReader::new(file).ok()?;
    let fields = reader.metadata().file_metadata().schema_descr().columns();
    let recognized = fields.iter().any(|field| {
        GridKind::from_cell_column_name(field.name()) == Some(GridKind::H3)
            || matches!(field.name().to_ascii_lowercase().as_str(), "cell" | "hex")
    });
    if recognized {
        None
    } else {
        fields.first().map(|field| field.name().to_owned())
    }
}

/// Bind callback: parses input arguments for `h3_parquet_to_pmtiles`
///
/// # Safety
/// `info` must be the valid bind info DuckDB passes to this callback.
pub unsafe extern "C" fn parquet_pmtiles_bind(info: duckdb_bind_info) {
    // SAFETY: DuckDB passes this bind callback a live `info` (contract above), and the
    // `BindHelper` wrapping it is only used inside this callback. Logical types we create
    // are destroyed once after DuckDB copies them. The boxed `ParquetPmtilesBindData` is
    // handed to DuckDB together with `delete_boxed::<ParquetPmtilesBindData>`, its matching
    // destructor, which DuckDB calls exactly once.
    unsafe {
        ffi_bind_guard(info, || {
            let bind = BindHelper::new(info);

            if bind.parameter_count() < 2 {
                bind.set_error(
                    "h3_parquet_to_pmtiles requires at least 2 arguments: parquet_path and output_pmtiles",
                );
                return;
            }

            // 0: parquet_path (VARCHAR)
            let parquet_path = match bind.get_string_param(0) {
                Some(s) => s,
                None => {
                    bind.set_error("Invalid parquet_path parameter");
                    return;
                }
            };

            // 1: output_pmtiles (VARCHAR)
            let output_pmtiles = match bind.get_string_param(1) {
                Some(s) => s,
                None => {
                    bind.set_error("Invalid output_pmtiles parameter");
                    return;
                }
            };

            let h3_column = bind
                .get_named_string("h3_column")
                .or_else(|| bind.get_named_string("h3_col"));

            add_pmtiles_summary_columns(&bind);

            let bind_data = Box::new(ParquetPmtilesBindData {
                parquet_path,
                output_pmtiles,
                h3_column,
            });
            duckdb_bind_set_bind_data(
                info,
                Box::into_raw(bind_data) as *mut c_void,
                Some(delete_boxed::<ParquetPmtilesBindData>),
            );
        });
    }
}

/// Init callback for `h3_parquet_to_pmtiles`
///
/// # Safety
/// `info` must be the valid init info DuckDB passes to this callback.
pub unsafe extern "C" fn parquet_pmtiles_init(info: duckdb_init_info) {
    // SAFETY: DuckDB passes this init callback a live `info`; the
    // `ParquetPmtilesGlobalData` handed over is `Send + Sync` (only an atomic flag).
    unsafe {
        ffi_init_guard(info, || {
            set_table_function_init_data(
                info,
                ParquetPmtilesGlobalData {
                    executed: AtomicBool::new(false),
                },
            );
        });
    }
}

/// Scan callback: runs Parquet-to-PMTiles conversion and streams the single summary row
///
/// # Safety
/// `info` and `output` must be the handles DuckDB passes to this scan
/// callback, with `output` laid out as the columns declared at bind time.
pub unsafe extern "C" fn parquet_pmtiles_scan(
    info: duckdb_function_info,
    output: duckdb_data_chunk,
) {
    // SAFETY: DuckDB passes this scan callback live `info`/`output` handles. The bind/init
    // pointers are the `Box<ParquetPmtilesBindData>`/`Box<ParquetPmtilesGlobalData>`
    // installed earlier (null-checked), alive until the query ends and only borrowed
    // immutably; `ParquetPmtilesGlobalData` synchronizes its own mutable state. `output`
    // has the summary columns declared at bind, and the single row's values match their
    // declared types (BIGINT `i64`, DOUBLE `f64`, VARCHAR strings).
    unsafe {
        ffi_scan_guard(info, output, || {
            let bind_data_ptr =
                duckdb_function_get_bind_data(info) as *const ParquetPmtilesBindData;
            let global_data_ptr =
                duckdb_function_get_init_data(info) as *const ParquetPmtilesGlobalData;
            if bind_data_ptr.is_null() || global_data_ptr.is_null() {
                duckdb_data_chunk_set_size(output, 0);
                return;
            }
            let bind_data = &*bind_data_ptr;
            let global_data = &*global_data_ptr;

            if global_data.executed.swap(true, Ordering::SeqCst) {
                duckdb_data_chunk_set_size(output, 0);
                return;
            }

            let start = Instant::now();
            let cell_column =
                h3_column_or_legacy_first(&bind_data.parquet_path, bind_data.h3_column.as_deref());
            let result = PmtilesTiler::process_parquet_to_pmtiles_for(
                &bind_data.parquet_path,
                &bind_data.output_pmtiles,
                cell_column.as_deref(),
                Some(GridKind::H3),
            );
            let elapsed = start.elapsed();

            let (total_cells, min_z, max_z, size_bytes, status) = match result {
                Ok(summary) => {
                    let sz = File::open(&bind_data.output_pmtiles)
                        .and_then(|f| f.metadata())
                        .map(|m| m.len() as i64)
                        .unwrap_or(0);
                    (
                        summary.valid_features as i64,
                        summary.min_zoom as i64,
                        summary.max_zoom as i64,
                        sz,
                        "SUCCESS".to_string(),
                    )
                }
                Err(e) => (0i64, 0i64, 0i64, 0i64, format!("ERROR: {}", e)),
            };

            // Populate the 1 output summary row
            let writer = ChunkWriter::new(output);
            writer.set_int64(0, 0, total_cells);
            writer.set_int64(1, 0, size_bytes);
            writer.set_int64(2, 0, min_z);
            writer.set_int64(3, 0, max_z);
            writer.set_double(4, 0, elapsed.as_secs_f64() * 1000.0);
            writer.set_string(5, 0, &bind_data.output_pmtiles);
            writer.set_string(6, 0, &status);
            writer.set_int64(7, 0, 0);
            writer.set_size(1);
        });
    }
}

/// Register `h3_raster_to_pmtiles` and `h3_parquet_to_pmtiles` Table Functions with DuckDB
///
/// # Safety
/// `con` must be a valid, open DuckDB connection.
pub unsafe fn register_pmtiles_table_function(con: duckdb_connection) -> Result<(), String> {
    // SAFETY: `con` is a live connection (caller contract). Each table function created
    // here is configured with NUL-terminated names that outlive the calls, parameter types
    // that DuckDB copies, and callbacks with the C ABI DuckDB expects (bind/init/scan for
    // both functions). It is destroyed exactly once after `duckdb_register_table_function`
    // has copied it into the catalog.
    unsafe {
        // 1. Register h3_raster_to_pmtiles and a5_raster_to_pmtiles
        for (name, bind_fn) in [
            (
                "h3_raster_to_pmtiles",
                pmtiles_bind as duckdb_table_function_bind_t,
            ),
            (
                "a5_raster_to_pmtiles",
                a5_pmtiles_bind as duckdb_table_function_bind_t,
            ),
            (
                "s2_raster_to_pmtiles",
                grid_pmtiles_bind::<{ GridKind::S2 as u8 }> as duckdb_table_function_bind_t,
            ),
            (
                "healpix_raster_to_pmtiles",
                grid_pmtiles_bind::<{ GridKind::Healpix as u8 }> as duckdb_table_function_bind_t,
            ),
        ] {
            let fn_name = to_c_string(name);
            let tf = duckdb_create_table_function();
            duckdb_table_function_set_name(tf, fn_name.as_ptr());

            // Positional parameters:
            add_positional_parameter(tf, DuckDBType::Varchar);
            add_positional_parameter(tf, DuckDBType::Varchar);

            // Named parameters:
            register_common_raster_named_parameters(tf);
            add_named_parameter(tf, "categorical", DuckDBType::Boolean);
            add_named_parameter(tf, "kind", DuckDBType::Varchar);
            add_named_parameter(tf, "properties", DuckDBType::Varchar);

            // Set callbacks
            duckdb_table_function_set_bind(tf, bind_fn);
            duckdb_table_function_set_init(tf, pmtiles_init);
            duckdb_table_function_set_function(tf, pmtiles_scan);

            let state = duckdb_register_table_function(con, tf);

            let mut tf_mut = tf;
            duckdb_destroy_table_function(&mut tf_mut);

            if state != DuckDBState::Success {
                return Err(format!("Failed to register {name} table function"));
            }
        }

        // 2. Register h3_parquet_to_pmtiles
        let fn_parquet_name = to_c_string("h3_parquet_to_pmtiles");
        let tf_parquet = duckdb_create_table_function();
        duckdb_table_function_set_name(tf_parquet, fn_parquet_name.as_ptr());

        // Positional parameters:
        add_positional_parameter(tf_parquet, DuckDBType::Varchar);
        add_positional_parameter(tf_parquet, DuckDBType::Varchar);

        // Named parameters:
        add_named_parameter(tf_parquet, "h3_column", DuckDBType::Varchar);
        add_named_parameter(tf_parquet, "h3_col", DuckDBType::Varchar);
        add_named_parameter(tf_parquet, "properties", DuckDBType::Varchar);

        // Set callbacks
        duckdb_table_function_set_bind(tf_parquet, parquet_pmtiles_bind);
        duckdb_table_function_set_init(tf_parquet, parquet_pmtiles_init);
        duckdb_table_function_set_function(tf_parquet, parquet_pmtiles_scan);

        let state2 = duckdb_register_table_function(con, tf_parquet);

        let mut tf_parquet_mut = tf_parquet;
        duckdb_destroy_table_function(&mut tf_parquet_mut);

        if state2 != DuckDBState::Success {
            return Err("Failed to register h3_parquet_to_pmtiles table function".to_string());
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    //! Legacy H3 Parquet-export fallback coverage.

    use super::h3_column_or_legacy_first;
    use parquet::data_type::Int64Type;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    #[test]
    fn legacy_fallback_names_a_custom_first_column() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("custom.parquet");
        let schema = parse_message_type("message cells { REQUIRED INT64 id; }").unwrap();
        let mut writer = SerializedFileWriter::new(
            std::fs::File::create(&path).unwrap(),
            schema.into(),
            Default::default(),
        )
        .unwrap();
        let mut group = writer.next_row_group().unwrap();
        let mut col = group.next_column().unwrap().unwrap();
        col.typed::<Int64Type>()
            .write_batch(&[42], None, None)
            .unwrap();
        col.close().unwrap();
        group.close().unwrap();
        writer.close().unwrap();

        assert_eq!(
            h3_column_or_legacy_first(path.to_str().unwrap(), None),
            Some("id".to_string())
        );
    }
}
