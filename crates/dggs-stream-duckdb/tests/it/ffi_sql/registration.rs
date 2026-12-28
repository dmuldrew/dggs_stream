// =============================================================================
// 1. Extension Initialization & Function Registration Tests
// =============================================================================

use std::ffi::{c_char, c_void, CStr};

use dggs_stream_duckdb::ffi::duckdb_c::*;
use dggs_stream_duckdb::functions::scalar::*;

use super::mock_api::{install_mock_api, mock_api_table};
use super::MockConnection;

#[test]
fn test_extension_init_and_registration_completeness() {
    install_mock_api();
    // SAFETY: `dggs_stream_version` returns a static NUL-terminated literal.
    let ver =
        unsafe { CStr::from_ptr(dggs_stream_duckdb::dggs_stream_version()).to_string_lossy() };
    assert_eq!(ver, "v0.0.1");

    let mut dummy_db = 1usize;
    let db_ptr = &mut dummy_db as *mut usize as duckdb_database;
    // SAFETY: the mock C API is installed, and the mock `duckdb_connect` only needs a non-
    // null database handle.
    assert!(unsafe { dggs_stream_duckdb::dggs_stream_init(db_ptr) });

    // Also test C API entrypoint
    unsafe extern "C" fn get_db(info: duckdb_extension_info) -> *mut duckdb_database {
        info as *mut duckdb_database
    }
    unsafe extern "C" fn get_api(
        _info: duckdb_extension_info,
        version: *const c_char,
    ) -> *const c_void {
        // SAFETY: the entrypoint passes a NUL-terminated version.
        let version = unsafe { CStr::from_ptr(version) };
        assert_eq!(version.to_str(), Ok(DUCKDB_C_API_VERSION));
        Box::leak(Box::new(mock_api_table())) as *const duckdb_ext_api_v1 as *const c_void
    }
    let mut db_handle = db_ptr;
    let mut access = duckdb_extension_access {
        set_error: None,
        get_database: Some(get_db),
        get_api: Some(get_api),
    };
    // SAFETY: `access` is a fully initialized table on the stack and `get_db` returns the
    // extension-info pointer, which points to `db_handle`, a valid `duckdb_database`.
    assert!(unsafe {
        dggs_stream_duckdb::dggs_stream_init_c_api(
            &mut db_handle as *mut duckdb_database as duckdb_extension_info,
            &access,
        )
    });

    // Without DuckDB's function table nothing can be called, so the load is refused.
    access.get_api = None;
    // SAFETY: as above.
    assert!(!unsafe {
        dggs_stream_duckdb::dggs_stream_init_c_api(
            &mut db_handle as *mut duckdb_database as duckdb_extension_info,
            &access,
        )
    });

    // Inspect registered functions on a connection
    let mut con = MockConnection::default();
    let con_ptr = &mut con as *mut MockConnection as duckdb_connection;
    // SAFETY: `con_ptr` points to a live `MockConnection`, which is what the installed mock
    // C API expects as a connection.
    unsafe {
        dggs_stream_duckdb::functions::register_table_function(con_ptr).unwrap();
        dggs_stream_duckdb::functions::register_categorical_table_function(con_ptr).unwrap();
        register_scalar_functions(con_ptr).unwrap();
        dggs_stream_duckdb::functions::register_pmtiles_table_function(con_ptr).unwrap();
        dggs_stream_duckdb::functions::register_parquet_table_function(con_ptr).unwrap();
        dggs_stream_duckdb::functions::register_plan_partitions_function(con_ptr).unwrap();
        dggs_stream_duckdb::functions::register_merge_functions(con_ptr).unwrap();
    }

    // Partitioned scans: the planner, the `partition` parameter and the merge aggregates.
    assert!(con
        .table_functions
        .iter()
        .any(|f| f.name == "h3_raster_plan_partitions"
            && f.named_params.get("target_chunks") == Some(&DuckDBType::BigInt)));
    for name in [
        "h3_raster_continuous_aggregate",
        "h3_raster_categorical_aggregate",
    ] {
        let tf = con.table_functions.iter().find(|f| f.name == name).unwrap();
        assert_eq!(
            tf.named_params.get("partition"),
            Some(&DuckDBType::Varchar),
            "{name}"
        );
    }
    let merges: Vec<&str> = con
        .aggregate_functions
        .iter()
        .map(|f| f.name.as_str())
        .collect();
    // Each merge has a plain overload and one taking the scan's `decimals`.
    assert_eq!(
        merges,
        [
            "h3_merge_partials",
            "h3_merge_partials",
            "h3_merge_categorical_partials",
            "h3_merge_categorical_partials",
            "h3_merge_ground_area_partials",
            "h3_merge_ground_area_partials",
            "h3_merge_categorical_ground_area_partials",
            "h3_merge_categorical_ground_area_partials"
        ]
    );
    for pair in con.aggregate_functions.chunks(2) {
        assert_eq!(pair[0].params, [DuckDBType::Blob], "{}", pair[0].name);
        assert_eq!(
            pair[1].params,
            [DuckDBType::Blob, DuckDBType::BigInt],
            "{}",
            pair[1].name
        );
    }
    for f in &con.aggregate_functions {
        assert_eq!(f.ret, DuckDBType::Struct);
        assert!(f.has_functions && f.has_destructor, "{}", f.name);
    }

    // The mock reports DuckDB v1.2.0, so <grid>_polygon_to_cells register only their BLOB overloads.
    // 18 H3 scalar overloads (no `is_valid_cell` alias) + 20 each for A5, S2 and HEALPix
    // + 31 grid-generic ones = 109 total.
    assert_eq!(con.scalar_functions.len(), 109);
    // The grid-generic names take the grid as an optional trailing VARCHAR (H3 without).
    for (name, overloads) in [
        ("cell_to_string", 2),
        ("string_to_cell", 2),
        ("cell_to_lat", 2),
        ("cell_to_lng", 2),
        ("cell_resolution", 2),
        ("cell_is_valid", 4),
        ("cell_to_parent", 4),
        ("lonlat_to_cell", 2),
        ("cell_to_wkb", 4),
        ("cell_to_geometry", 4),
        ("polygon_to_cells", 3),
    ] {
        let fns: Vec<_> = con
            .scalar_functions
            .iter()
            .filter(|f| f.name == name)
            .collect();
        assert_eq!(fns.len(), overloads, "{name}");
        let arity = fns.iter().map(|f| f.params.len()).max().unwrap();
        let widest = fns.iter().find(|f| f.params.len() == arity).unwrap();
        assert_eq!(widest.params.last(), Some(&DuckDBType::Varchar), "{name}");
    }
    for grid in ["a5", "s2", "healpix"] {
        let overloads = con
            .scalar_functions
            .iter()
            .filter(|f| {
                f.name.starts_with(&format!("{grid}_")) || f.name == format!("string_to_{grid}")
            })
            .count();
        assert_eq!(overloads, 20, "{grid}");
    }
    for poly_name in [
        "h3_polygon_to_cells",
        "a5_polygon_to_cells",
        "s2_polygon_to_cells",
        "healpix_polygon_to_cells",
    ] {
        let polygon_fns: Vec<_> = con
            .scalar_functions
            .iter()
            .filter(|f| f.name == poly_name)
            .collect();
        assert_eq!(polygon_fns.len(), 2, "{poly_name}");
        for sf in &polygon_fns {
            assert_eq!(sf.params[..2], [DuckDBType::Blob, DuckDBType::BigInt]);
            assert_eq!(sf.ret, DuckDBType::List);
        }
        assert_eq!(polygon_fns[1].params.get(2), Some(&DuckDBType::Varchar));
    }
    for lonlat_name in [
        "h3_lonlat_to_cell",
        "a5_lonlat_to_cell",
        "s2_lonlat_to_cell",
        "healpix_lonlat_to_cell",
    ] {
        let lonlat: Vec<_> = con
            .scalar_functions
            .iter()
            .filter(|f| f.name == lonlat_name)
            .collect();
        assert_eq!(lonlat.len(), 1, "{lonlat_name}");
        assert_eq!(
            lonlat[0].params,
            [DuckDBType::Double, DuckDBType::Double, DuckDBType::BigInt]
        );
        assert_eq!(lonlat[0].ret, DuckDBType::UBigInt);
    }
    for geom_name in [
        "h3_cell_to_geometry",
        "a5_cell_to_geometry",
        "s2_cell_to_geometry",
        "healpix_cell_to_geometry",
    ] {
        let geometry_aliases: Vec<_> = con
            .scalar_functions
            .iter()
            .filter(|f| f.name == geom_name)
            .collect();
        assert_eq!(geometry_aliases.len(), 2, "{geom_name}");
        assert!(geometry_aliases
            .iter()
            .any(|f| f.params == [DuckDBType::UBigInt]));
        assert!(geometry_aliases
            .iter()
            .any(|f| f.params == [DuckDBType::Varchar]));
        assert!(geometry_aliases
            .iter()
            .all(|f| f.ret != DuckDBType::Invalid));
    }
    for sf in &con.scalar_functions {
        assert!(!sf.name.is_empty());
        assert!(!sf.params.is_empty());
        assert_ne!(sf.ret, DuckDBType::Invalid);
    }
    let tf_names: Vec<&str> = con
        .table_functions
        .iter()
        .map(|f| f.name.as_str())
        .collect();
    // The former-name alias of the continuous H3 scan was removed.
    assert!(!tf_names.contains(&"raster_h3"));
    for expected in [
        "raster_to_cells",
        "h3_raster_continuous_aggregate",
        "h3_raster_continuous",
        "a5_raster_continuous_aggregate",
        "a5_raster_continuous",
        "raster_a5",
        "h3_raster_categorical_aggregate",
        "h3_raster_categorical",
        "a5_raster_categorical_aggregate",
        "a5_raster_categorical",
        "h3_raster_to_pmtiles",
        "a5_raster_to_pmtiles",
        "h3_parquet_to_pmtiles",
        "h3_raster_to_parquet",
        "a5_raster_to_parquet",
        "s2_raster_continuous_aggregate",
        "s2_raster_continuous",
        "read_raster_s2",
        "raster_to_s2",
        "raster_s2",
        "s2_raster_categorical_aggregate",
        "raster_s2_categorical",
        "s2_raster_to_parquet",
        "s2_raster_to_pmtiles",
        "healpix_raster_continuous_aggregate",
        "healpix_raster_continuous",
        "read_raster_healpix",
        "raster_to_healpix",
        "raster_healpix",
        "healpix_raster_categorical_aggregate",
        "raster_healpix_categorical",
        "healpix_raster_to_parquet",
        "healpix_raster_to_pmtiles",
    ] {
        let tf = con
            .table_functions
            .iter()
            .find(|f| f.name == expected)
            .unwrap_or_else(|| panic!("Missing table function {expected}"));
        assert!(!tf.positional_params.is_empty());
        if expected.contains("aggregate")
            || ["raster_a5", "raster_s2", "raster_healpix"].contains(&expected)
        {
            assert!(tf.projection_pushdown);
        }
        assert!(tf_names.contains(&expected));
        if expected == "h3_parquet_to_pmtiles" {
            continue; // reads Parquet: no raster cell filters
        }
        // Cell filters: H3 ids fit BIGINT, the other grids need all 64 bits.
        assert_eq!(tf.named_params.get("h3_cell"), Some(&DuckDBType::BigInt));
        for grid in ["a5", "s2", "healpix"] {
            assert_eq!(
                tf.named_params.get(&format!("{grid}_cell")),
                Some(&DuckDBType::UBigInt),
                "{expected} {grid}_cell"
            );
            assert_eq!(
                tf.named_params.get(&format!("{grid}_hex")),
                Some(&DuckDBType::Varchar)
            );
        }
    }

    // Verify export functions register source_crs/crs, grid, and overlap_rule
    for export_fn in [
        "h3_raster_to_parquet",
        "a5_raster_to_parquet",
        "h3_raster_to_pmtiles",
        "a5_raster_to_pmtiles",
        "s2_raster_to_parquet",
        "s2_raster_to_pmtiles",
        "healpix_raster_to_parquet",
        "healpix_raster_to_pmtiles",
    ] {
        let tf = con
            .table_functions
            .iter()
            .find(|f| f.name == export_fn)
            .unwrap();
        for param in [
            "grid",
            "source_crs",
            "crs",
            "overlap_rule",
            "workers",
            "decode_workers",
            "fetch_workers",
            "decode_budget_mb",
        ] {
            assert!(
                tf.named_params.contains_key(param),
                "{export_fn} missing registered named parameter '{param}'"
            );
        }
    }
}

/// `raster_to_cells` takes exactly the shared scan options plus the DuckDB-only ones, so an
/// option added to DuckDB but not Python (or the other way round) fails here or in
/// `test_option_parity.py` until it is added to both or listed with a reason.
#[test]
fn raster_to_cells_options_match_the_shared_catalogue() {
    use dggs_stream_core::scan_options::{DUCKDB_ONLY_SCAN_OPTIONS, SHARED_SCAN_OPTIONS};
    use std::collections::BTreeSet;

    install_mock_api();
    let mut con = MockConnection::default();
    let con_ptr = &mut con as *mut MockConnection as duckdb_connection;
    // SAFETY: `con_ptr` points to a live `MockConnection`, as the mock C API expects.
    unsafe { dggs_stream_duckdb::functions::register_table_function(con_ptr).unwrap() };
    let tf = con
        .table_functions
        .iter()
        .find(|f| f.name == "raster_to_cells")
        .unwrap();
    let registered: BTreeSet<&str> = tf.named_params.keys().map(String::as_str).collect();
    let expected: BTreeSet<&str> = SHARED_SCAN_OPTIONS
        .iter()
        .copied()
        .chain(DUCKDB_ONLY_SCAN_OPTIONS.iter().map(|(name, _)| *name))
        .collect();
    assert_eq!(
        registered.difference(&expected).collect::<Vec<_>>(),
        Vec::<&&str>::new(),
        "registered but not in dggs_stream_core::scan_options"
    );
    assert_eq!(
        expected.difference(&registered).collect::<Vec<_>>(),
        Vec::<&&str>::new(),
        "in dggs_stream_core::scan_options but not registered"
    );
}
