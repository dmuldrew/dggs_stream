//! Tests OGC GeoParquet 1.1 encoding and metadata specification compliance.
//!
//! Validates WKB polygon geometry generation for H3 cells, PROJJSON and spherical CRS metadata,
//! compact and standard formats, column projection, and continuous/categorical parquet schemas.

use crate::helpers;

use std::fs::File;
use tempfile::NamedTempFile;

use dggs_stream_core::aggregator::multi_horizon::{
    MultiCategoricalHorizonStreamer, MultiResolutionConfig, MultiScanHorizonStreamer,
};
use dggs_stream_core::parquet::{ParquetExportConfig, ParquetWriter};
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
use dggs_stream_core::transfer::TransferMode;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::RowAccessor;

fn create_test_geotiff(width: usize, height: usize) -> NamedTempFile {
    helpers::create_wave_test_geotiff_with_scale(width, height, 0.001)
}

/// Helper to validate a 125-byte WKB 2D Polygon
fn validate_wkb_hexagon(bytes: &[u8]) {
    assert_eq!(
        bytes.len(),
        125,
        "WKB hexagon polygon must be exactly 125 bytes"
    );

    // Byte order: 1 = Little Endian
    assert_eq!(bytes[0], 0x01, "Byte order must be Little Endian (1)");

    // Type: 3 = WKB Polygon (2D)
    let geom_type = u32::from_le_bytes(bytes[1..5].try_into().unwrap());
    assert_eq!(geom_type, 3, "WKB geometry type must be 3 (Polygon)");

    // Number of rings: 1 (exterior ring)
    let num_rings = u32::from_le_bytes(bytes[5..9].try_into().unwrap());
    assert_eq!(num_rings, 1, "Polygon must have 1 exterior ring");

    // Number of points: 7 (6 vertices + closed first point)
    let num_points = u32::from_le_bytes(bytes[9..13].try_into().unwrap());
    assert_eq!(num_points, 7, "Hexagon ring must have 7 vertices (closed)");

    // Parse coordinates
    let mut coords = Vec::with_capacity(7);
    for p in 0..7 {
        let offset = 13 + p * 16;
        let lon = f64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap());
        let lat = f64::from_le_bytes(bytes[offset + 8..offset + 16].try_into().unwrap());
        coords.push((lon, lat));
    }

    // Check closed ring: first vertex equals last vertex
    let (first_lon, first_lat) = coords[0];
    let (last_lon, last_lat) = coords[6];
    assert!(
        (first_lon - last_lon).abs() < 1e-9,
        "First and last lon must match"
    );
    assert!(
        (first_lat - last_lat).abs() < 1e-9,
        "First and last lat must match"
    );

    // Check bounds roughly around SF Bay
    for (lon, lat) in coords {
        assert!(
            (-123.0..=-122.0).contains(&lon),
            "Longitude {} out of expected range",
            lon
        );
        assert!(
            (37.5..=38.0).contains(&lat),
            "Latitude {} out of expected range",
            lat
        );
    }
}

#[test]
fn test_geoparquet_continuous_metadata_and_wkb() {
    let tiff_file = create_test_geotiff(60, 60);
    let tiff_path = tiff_file.path().to_str().unwrap();

    let parquet_file = NamedTempFile::new().unwrap().into_temp_path();
    let parquet_path = parquet_file.to_path_buf();

    let config = MultiResolutionConfig::new(vec![8, 9]);
    let reader = GeoTiffStreamReader::open(tiff_path).unwrap();
    let streamer = MultiScanHorizonStreamer::new(reader, &config).unwrap();

    let parquet_config = ParquetExportConfig {
        compact: false,
        row_group_size: 50,
        geoparquet: true,
        ..Default::default()
    };

    let total_written = ParquetWriter::write_continuous_streamer_to_parquet(
        streamer,
        &parquet_path,
        parquet_config,
    )
    .unwrap();
    assert!(total_written > 0, "Should have written rows");

    // Inspect Parquet file
    let file = File::open(&parquet_path).unwrap();
    let reader = SerializedFileReader::new(file).unwrap();
    let meta = reader.metadata();

    // 1. Verify FileMetaData contains "geo" key
    let kv_meta = meta
        .file_metadata()
        .key_value_metadata()
        .expect("Should have key-value metadata");
    let geo_kv = kv_meta
        .iter()
        .find(|kv| kv.key == "geo")
        .expect("Should have 'geo' metadata key");
    let geo_val = geo_kv
        .value
        .as_ref()
        .expect("geo metadata must have a value");

    // Parse JSON
    let geo_json: serde_json::Value =
        serde_json::from_str(geo_val).expect("geo metadata must be valid JSON");
    assert_eq!(
        geo_json["version"], "1.1.0",
        "GeoParquet specification version must be 1.1.0"
    );
    assert_eq!(geo_json["primary_column"], "geometry");

    let col = &geo_json["columns"]["geometry"];
    assert_eq!(col["encoding"], "WKB");
    assert_eq!(col["geometry_types"][0], "Polygon");
    assert_eq!(col["crs"]["type"], "GeographicCRS");

    let bbox = col["bbox"].as_array().expect("bbox must be an array");
    assert_eq!(bbox.len(), 4);
    let min_lon = bbox[0].as_f64().unwrap();
    let min_lat = bbox[1].as_f64().unwrap();
    let max_lon = bbox[2].as_f64().unwrap();
    let max_lat = bbox[3].as_f64().unwrap();
    assert!(min_lon < max_lon, "min_lon < max_lon");
    assert!(min_lat < max_lat, "min_lat < max_lat");

    // 2. Verify Schema contains geometry column
    let schema = meta.file_metadata().schema_descr();
    let geom_idx = schema
        .columns()
        .iter()
        .position(|c| c.name() == "geometry")
        .expect("Schema must contain 'geometry' column");

    // 3. Verify WKB contents
    let mut rows_checked = 0usize;
    for row in reader.get_row_iter(None).unwrap() {
        let row = row.unwrap();
        let geom_bytes = row.get_bytes(geom_idx).unwrap();
        validate_wkb_hexagon(geom_bytes.data());
        rows_checked += 1;
    }
    assert_eq!(rows_checked, total_written);
}

#[test]
fn test_geoparquet_compact_continuous() {
    let tiff_file = create_test_geotiff(40, 40);
    let tiff_path = tiff_file.path().to_str().unwrap();

    let parquet_file = NamedTempFile::new().unwrap().into_temp_path();
    let parquet_path = parquet_file.to_path_buf();

    let config = MultiResolutionConfig::new(vec![9]);
    let reader = GeoTiffStreamReader::open(tiff_path).unwrap();
    let streamer = MultiScanHorizonStreamer::new(reader, &config).unwrap();

    let parquet_config = ParquetExportConfig {
        compact: true,
        row_group_size: 100,
        geoparquet: true,
        ..Default::default()
    };

    let total_written = ParquetWriter::write_continuous_streamer_to_parquet(
        streamer,
        &parquet_path,
        parquet_config,
    )
    .unwrap();
    assert!(total_written > 0);

    let file = File::open(&parquet_path).unwrap();
    let reader = SerializedFileReader::new(file).unwrap();
    let meta = reader.metadata();

    // Compact columns: [h3_index, geometry, min_value, max_value, sum_value, avg_value, pixel_count]
    let schema = meta.file_metadata().schema_descr();
    assert_eq!(
        schema.num_columns(),
        7,
        "Compact GeoParquet should have 7 columns"
    );
    let geom_idx = schema
        .columns()
        .iter()
        .position(|c| c.name() == "geometry")
        .expect("Compact GeoParquet must have 'geometry' column");
    assert_eq!(geom_idx, 1);

    for row in reader.get_row_iter(None).unwrap() {
        let row = row.unwrap();
        let geom_bytes = row.get_bytes(geom_idx).unwrap();
        validate_wkb_hexagon(geom_bytes.data());
    }
}

#[test]
fn test_geoparquet_categorical() {
    let tiff_file = create_test_geotiff(40, 40);
    let tiff_path = tiff_file.path().to_str().unwrap();

    let parquet_file = NamedTempFile::new().unwrap().into_temp_path();
    let parquet_path = parquet_file.to_path_buf();

    let config = MultiResolutionConfig::new(vec![8]);
    let reader = GeoTiffStreamReader::open(tiff_path).unwrap();
    let streamer = MultiCategoricalHorizonStreamer::new(reader, &config).unwrap();

    let parquet_config = ParquetExportConfig {
        compact: true,
        is_categorical: true,
        geoparquet: true,
        ..Default::default()
    };

    let total_written = ParquetWriter::write_categorical_streamer_to_parquet(
        streamer,
        &parquet_path,
        parquet_config,
    )
    .unwrap();
    assert!(total_written > 0);

    let file = File::open(&parquet_path).unwrap();
    let reader = SerializedFileReader::new(file).unwrap();
    let meta = reader.metadata();

    // Verify "geo" key in file metadata
    let kv_meta = meta
        .file_metadata()
        .key_value_metadata()
        .expect("Should have key-value metadata");
    let has_geo = kv_meta.iter().any(|kv| kv.key == "geo");
    assert!(
        has_geo,
        "Categorical GeoParquet must have 'geo' metadata key"
    );

    // Compact categorical columns: [h3_index, geometry, majority, majority_fraction, pixel_count, distinct_classes, entropy]
    let schema = meta.file_metadata().schema_descr();
    assert_eq!(
        schema.num_columns(),
        7,
        "Compact categorical GeoParquet should have 7 columns"
    );
    let geom_idx = schema
        .columns()
        .iter()
        .position(|c| c.name() == "geometry")
        .expect("Categorical GeoParquet must have 'geometry' column");
    assert_eq!(geom_idx, 1);

    for row in reader.get_row_iter(None).unwrap() {
        let row = row.unwrap();
        let geom_bytes = row.get_bytes(geom_idx).unwrap();
        validate_wkb_hexagon(geom_bytes.data());
    }
}

#[test]
fn test_geoparquet_disabled_by_default() {
    let tiff_file = create_test_geotiff(30, 30);
    let tiff_path = tiff_file.path().to_str().unwrap();

    let parquet_file = NamedTempFile::new().unwrap().into_temp_path();
    let parquet_path = parquet_file.to_path_buf();

    let config = MultiResolutionConfig::new(vec![8]);
    let reader = GeoTiffStreamReader::open(tiff_path).unwrap();
    let streamer = MultiScanHorizonStreamer::new(reader, &config).unwrap();

    // Default configuration: geoparquet is false
    let parquet_config = ParquetExportConfig {
        compact: true,
        ..Default::default()
    };
    assert!(!parquet_config.geoparquet);

    ParquetWriter::write_continuous_streamer_to_parquet(streamer, &parquet_path, parquet_config)
        .unwrap();

    let file = File::open(&parquet_path).unwrap();
    let reader = SerializedFileReader::new(file).unwrap();
    let meta = reader.metadata();

    // Ensure NO "geo" key in file metadata
    if let Some(kv_meta) = meta.file_metadata().key_value_metadata() {
        assert!(
            !kv_meta.iter().any(|kv| kv.key == "geo"),
            "Non-geoparquet must NOT have 'geo' metadata"
        );
    }

    // Ensure NO geometry column in schema
    let schema = meta.file_metadata().schema_descr();
    assert_eq!(
        schema.num_columns(),
        6,
        "Standard compact should have 6 columns"
    );
    assert!(
        !schema.columns().iter().any(|c| c.name() == "geometry"),
        "Should not contain 'geometry' column"
    );
}

#[test]
fn test_geoparquet_raster_source_end_to_end() {
    let tiff_file = create_test_geotiff(40, 40);
    let tiff_path = tiff_file.path().to_str().unwrap();

    let parquet_file = NamedTempFile::new().unwrap().into_temp_path();
    let parquet_path = parquet_file.to_str().unwrap();

    let config = MultiResolutionConfig::new(vec![8]);
    let parquet_config = ParquetExportConfig {
        geoparquet: true,
        compact: true,
        ..Default::default()
    };

    let written = ParquetWriter::process_raster_source_to_parquet(
        tiff_path,
        parquet_path,
        config,
        parquet_config,
    )
    .unwrap();
    assert!(written > 0);

    let file = File::open(parquet_path).unwrap();
    let reader = SerializedFileReader::new(file).unwrap();
    let meta = reader.metadata();

    let kv_meta = meta.file_metadata().key_value_metadata().unwrap();
    let geo_kv = kv_meta
        .iter()
        .find(|kv| kv.key == "geo")
        .expect("Must have geo metadata");
    let geo_json: serde_json::Value = serde_json::from_str(geo_kv.value.as_ref().unwrap()).unwrap();

    assert_eq!(geo_json["version"], "1.1.0");
    assert_eq!(geo_json["columns"]["geometry"]["encoding"], "WKB");
}

#[test]
fn test_geoparquet_ogc_1_1_specification_deep_validation() {
    let tiff_file = create_test_geotiff(50, 50);
    let tiff_path = tiff_file.path().to_str().unwrap();

    let parquet_file = NamedTempFile::new().unwrap().into_temp_path();
    let parquet_path = parquet_file.to_path_buf();

    let config = MultiResolutionConfig::new(vec![8]);
    let reader = GeoTiffStreamReader::open(tiff_path).unwrap();
    let streamer = MultiScanHorizonStreamer::new(reader, &config).unwrap();

    let parquet_config = ParquetExportConfig {
        geoparquet: true,
        compact: true,
        ..Default::default()
    };

    let total = ParquetWriter::write_continuous_streamer_to_parquet(
        streamer,
        &parquet_path,
        parquet_config,
    )
    .unwrap();
    assert!(total > 0);

    let file = File::open(&parquet_path).unwrap();
    let reader = SerializedFileReader::new(file).unwrap();
    let meta = reader.metadata();

    // 1. Inspect GeoParquet 1.1 JSON Metadata in Parquet KeyValue Store
    let kv_meta = meta
        .file_metadata()
        .key_value_metadata()
        .expect("Missing kv_metadata");
    let geo_kv = kv_meta
        .iter()
        .find(|kv| kv.key == "geo")
        .expect("Missing 'geo' key");
    let geo_str = geo_kv.value.as_ref().expect("Missing 'geo' value string");
    let geo: serde_json::Value = serde_json::from_str(geo_str).expect("Valid JSON");

    // Spec check 1: Root attributes
    assert_eq!(
        geo["version"], "1.1.0",
        "OGC GeoParquet version must be 1.1.0"
    );
    assert_eq!(
        geo["primary_column"], "geometry",
        "Primary column must be 'geometry'"
    );

    // Spec check 2: Columns object
    let col = &geo["columns"]["geometry"];
    assert!(col.is_object(), "columns.geometry must be an object");
    assert_eq!(col["encoding"], "WKB", "Encoding must be WKB");
    assert_eq!(col["edges"], "planar", "Edges must be planar");

    let geom_types = col["geometry_types"]
        .as_array()
        .expect("geometry_types array");
    assert_eq!(geom_types, &["Polygon", "MultiPolygon"]);

    // Spec check 3: Bounding box
    let bbox = col["bbox"].as_array().expect("bbox array");
    assert_eq!(bbox.len(), 4);
    let min_lon = bbox[0].as_f64().unwrap();
    let min_lat = bbox[1].as_f64().unwrap();
    let max_lon = bbox[2].as_f64().unwrap();
    let max_lat = bbox[3].as_f64().unwrap();
    assert!(min_lon <= max_lon, "min_lon <= max_lon");
    assert!(min_lat <= max_lat, "min_lat <= max_lat");
    assert!(min_lon >= -180.0 && max_lon <= 180.0);
    assert!(min_lat >= -90.0 && max_lat <= 90.0);

    // Spec check 4: PROJJSON CRS
    let crs = &col["crs"];
    assert_eq!(
        crs["$schema"],
        "https://proj.org/schemas/v0.7/projjson.schema.json"
    );
    assert_eq!(crs["type"], "GeographicCRS");
    assert_eq!(crs["name"], "WGS 84 (CRS84)");
    assert_eq!(crs["id"]["authority"], "OGC");
    assert_eq!(crs["id"]["code"], "CRS84");

    let ensemble = &crs["datum_ensemble"];
    assert_eq!(ensemble["name"], "World Geodetic System 1984 ensemble");
    assert_eq!(ensemble["members"].as_array().unwrap().len(), 7);
    assert_eq!(ensemble["ellipsoid"]["name"], "WGS 84");
    assert!((ensemble["ellipsoid"]["semi_major_axis"].as_f64().unwrap() - 6378137.0).abs() < 1e-6);

    let coord_sys = &crs["coordinate_system"];
    assert_eq!(coord_sys["subtype"], "ellipsoidal");
    let axes = coord_sys["axis"].as_array().unwrap();
    assert_eq!(axes.len(), 2);
    assert_eq!(axes[0]["direction"], "east");
    assert_eq!(axes[1]["direction"], "north");
}

#[test]
fn test_geoparquet_non_compact_categorical_metadata_and_columns() {
    let tiff_file = create_test_geotiff(30, 30);
    let tiff_path = tiff_file.path().to_str().unwrap();

    let parquet_file = NamedTempFile::new().unwrap().into_temp_path();
    let parquet_path = parquet_file.to_path_buf();

    let config = MultiResolutionConfig::new(vec![8]);
    let reader = GeoTiffStreamReader::open(tiff_path).unwrap();
    let streamer = MultiCategoricalHorizonStreamer::new(reader, &config).unwrap();

    let parquet_config = ParquetExportConfig {
        compact: false,
        is_categorical: true,
        geoparquet: true,
        ..Default::default()
    };

    let total = ParquetWriter::write_categorical_streamer_to_parquet(
        streamer,
        &parquet_path,
        parquet_config,
    )
    .unwrap();
    assert!(total > 0);

    let file = File::open(&parquet_path).unwrap();
    let reader = SerializedFileReader::new(file).unwrap();
    let meta = reader.metadata();

    // Standard non-compact categorical GeoParquet schema must have 10 columns:
    // [h3_index, h3_hex, geometry, majority, majority_fraction, pixel_count, distinct_classes, entropy, lat, lng]
    let schema = meta.file_metadata().schema_descr();
    assert_eq!(
        schema.num_columns(),
        10,
        "Non-compact categorical GeoParquet must have 10 columns"
    );

    assert_eq!(schema.column(0).name(), "h3_index");
    assert_eq!(schema.column(1).name(), "h3_hex");
    assert_eq!(schema.column(2).name(), "geometry");
    assert_eq!(schema.column(3).name(), "majority");
    assert_eq!(schema.column(4).name(), "majority_fraction");
    assert_eq!(schema.column(5).name(), "pixel_count");
    assert_eq!(schema.column(6).name(), "distinct_classes");
    assert_eq!(schema.column(7).name(), "entropy");
    assert_eq!(schema.column(8).name(), "lat");
    assert_eq!(schema.column(9).name(), "lng");

    for row in reader.get_row_iter(None).unwrap() {
        let row = row.unwrap();
        let geom_bytes = row.get_bytes(2).unwrap();
        validate_wkb_hexagon(geom_bytes.data());

        let lat = row.get_double(8).unwrap();
        let lng = row.get_double(9).unwrap();
        assert!((37.0..=38.5).contains(&lat));
        assert!((-123.0..=-122.0).contains(&lng));
    }
}

#[test]
fn test_geoparquet_column_projection_and_filtering() {
    let tiff_file = create_test_geotiff(40, 40);
    let tiff_path = tiff_file.path().to_str().unwrap();

    let parquet_file = NamedTempFile::new().unwrap().into_temp_path();
    let parquet_path = parquet_file.to_path_buf();

    let config = MultiResolutionConfig::new(vec![9]);
    let reader = GeoTiffStreamReader::open(tiff_path).unwrap();
    let streamer = MultiScanHorizonStreamer::new(reader, &config).unwrap();

    let parquet_config = ParquetExportConfig {
        compact: true,
        geoparquet: true,
        ..Default::default()
    };

    let total_written = ParquetWriter::write_continuous_streamer_to_parquet(
        streamer,
        &parquet_path,
        parquet_config,
    )
    .unwrap();

    let file = File::open(&parquet_path).unwrap();
    let reader = SerializedFileReader::new(file).unwrap();
    let meta = reader.metadata();

    let schema = meta.file_metadata().schema_descr();
    let h3_idx = schema
        .columns()
        .iter()
        .position(|c| c.name() == "h3_index")
        .unwrap();
    let geom_idx = schema
        .columns()
        .iter()
        .position(|c| c.name() == "geometry")
        .unwrap();
    let avg_idx = schema
        .columns()
        .iter()
        .position(|c| c.name() == "avg_value")
        .unwrap();

    // Verify per-column projection across rows
    let mut rows_checked = 0;
    for row in reader.get_row_iter(None).unwrap() {
        let row = row.unwrap();
        let h3 = row.get_long(h3_idx).unwrap();
        assert!(h3 > 0, "Valid H3 index");

        let geom = row.get_bytes(geom_idx).unwrap();
        assert_eq!(geom.len(), 125, "Valid 125-byte WKB");

        let avg = row.get_double(avg_idx).unwrap();
        assert!(avg > 0.0, "Valid avg value");
        rows_checked += 1;
    }
    assert_eq!(rows_checked, total_written);
}

/// (bbox from the `geo` metadata, every geometry coordinate) of a GeoParquet file.
fn bbox_and_coords(path: &std::path::Path) -> ([f64; 4], Vec<(f64, f64)>) {
    let reader = SerializedFileReader::new(File::open(path).unwrap()).unwrap();
    let meta = reader.metadata();
    let geo = meta
        .file_metadata()
        .key_value_metadata()
        .unwrap()
        .iter()
        .find(|kv| kv.key == "geo")
        .and_then(|kv| kv.value.clone())
        .unwrap();
    let geo: serde_json::Value = serde_json::from_str(&geo).unwrap();
    let b: Vec<f64> = geo["columns"]["geometry"]["bbox"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_f64().unwrap())
        .collect();
    let idx = meta
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .position(|c| c.name() == "geometry")
        .unwrap();
    let mut coords = Vec::new();
    for row in reader.get_row_iter(None).unwrap() {
        let row = row.unwrap();
        let geometry =
            dggs_stream_core::encoding::wkb_to_multipolygon(row.get_bytes(idx).unwrap().data())
                .unwrap();
        for polygon in geometry.0 {
            coords.extend(polygon.exterior().0.iter().map(|c| (c.x, c.y)));
        }
    }
    ([b[0], b[1], b[2], b[3]], coords)
}

fn export(tiff: &std::path::Path, out: &std::path::Path, res: u8) {
    let config = MultiResolutionConfig::new(vec![res]);
    let streamer =
        MultiScanHorizonStreamer::new(GeoTiffStreamReader::open(tiff).unwrap(), &config).unwrap();
    let pq = ParquetExportConfig {
        geoparquet: true,
        row_group_size: 7,
        ..Default::default()
    };
    ParquetWriter::write_continuous_streamer_to_parquet(streamer, out, pq).unwrap();
}

#[test]
fn geoparquet_bbox_covers_every_cell_geometry() {
    // A small raster at a coarse resolution: cells reach well past the raster.
    let tiff = create_test_geotiff(20, 20); // 0.02° square at (-122.45, 37.80)
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("coarse.parquet");
    export(tiff.path(), &out, 5);
    let (bbox, coords) = bbox_and_coords(&out);
    assert!(!coords.is_empty());
    let (mut lo_x, mut lo_y, mut hi_x, mut hi_y) = (f64::MAX, f64::MAX, f64::MIN, f64::MIN);
    for (x, y) in coords {
        (lo_x, lo_y, hi_x, hi_y) = (lo_x.min(x), lo_y.min(y), hi_x.max(x), hi_y.max(y));
    }
    // Exactly the cells' extent, which is wider than the raster's 0.02°. (The
    // test's JSON parse may be 1 ulp off, so compare to 1e-9°.)
    for (got, want) in bbox.iter().zip([lo_x, lo_y, hi_x, hi_y]) {
        assert!((got - want).abs() < 1e-9, "{bbox:?}");
    }
    assert!(bbox[2] - bbox[0] > 0.1, "{bbox:?}");
}

#[test]
fn geoparquet_bbox_spans_split_antimeridian_cells() {
    let dir = tempfile::tempdir().unwrap();
    let tiff = dir.path().join("dateline.tif");
    // 0.5° x 0.5° just west of 180°, at a resolution whose cells cross it.
    helpers::create_constant_f32_geotiff(&tiff, 50, 50, 179.5, -16.0, 0.01, 1.0);
    let out = dir.path().join("dateline.parquet");
    export(&tiff, &out, 3);
    let (bbox, coords) = bbox_and_coords(&out);
    assert!(
        coords.iter().any(|&(x, _)| x == -180.0),
        "expected a split cell"
    );
    assert_eq!((bbox[0], bbox[2]), (-180.0, 180.0), "{bbox:?}");
    assert!(coords.iter().all(|&(x, y)| x >= bbox[0] - 1e-9
        && x <= bbox[2] + 1e-9
        && y >= bbox[1] - 1e-9
        && y <= bbox[3] + 1e-9));
}

/// Every leaf must carry the type-defined column order. parquet-rs 60 writes
/// `IEEE_754_TOTAL_ORDER` for FLOAT/DOUBLE leaves instead, which Polars' native reader rejects
/// ("Invalid thrift: bad data") and PyArrow answers by ignoring those columns' min/max.
#[test]
fn test_parquet_column_orders_readable_by_polars() {
    use parquet::basic::{ColumnOrder, Type};

    let tiff_file = create_test_geotiff(40, 40);
    let tiff_path = tiff_file.path().to_str().unwrap();
    let config = MultiResolutionConfig::new(vec![9]);

    for geoparquet in [false, true] {
        let parquet_file = NamedTempFile::new().unwrap().into_temp_path();
        let reader = GeoTiffStreamReader::open(tiff_path).unwrap();
        let streamer = MultiScanHorizonStreamer::new(reader, &config).unwrap();
        let parquet_config = ParquetExportConfig {
            geoparquet,
            ..Default::default()
        };
        ParquetWriter::write_continuous_streamer_to_parquet(
            streamer,
            &parquet_file,
            parquet_config,
        )
        .unwrap();

        let reader = SerializedFileReader::new(File::open(&parquet_file).unwrap()).unwrap();
        let meta = reader.metadata();
        let schema = meta.file_metadata().schema_descr();
        let orders = meta
            .file_metadata()
            .column_orders()
            .expect("column orders are written");
        assert_eq!(orders.len(), schema.num_columns());
        for (col, order) in schema.columns().iter().zip(orders) {
            assert!(
                matches!(order, ColumnOrder::TYPE_DEFINED_ORDER(_)),
                "{} (geoparquet={geoparquet}) has column order {order:?}",
                col.name()
            );
        }
        let double = schema
            .columns()
            .iter()
            .position(|c| c.physical_type() == Type::DOUBLE)
            .expect("schema has a DOUBLE column");
        let stats = meta.row_group(0).column(double).statistics().unwrap();
        assert!(stats.min_bytes_opt().is_some() && stats.max_bytes_opt().is_some());
    }
}

#[test]
fn a5_unsigned_ids_round_trip_all_parquet_layouts() {
    use dggs_stream_core::grid::GridKind;
    let tif = NamedTempFile::new().unwrap();
    helpers::TestGeoTiffBuilder::new(8, 8)
        .origin(140., -40.)
        .pixel_size(0.00001)
        .write_fn::<f32, _, _>(tif.path(), |_, _| 7.)
        .unwrap();
    let config = MultiResolutionConfig::single(10).with_grid(GridKind::A5);
    let expected = GridKind::A5.cell_at(-40.00004, 140.00004, 10).unwrap();
    assert!(expected > i64::MAX as u64);
    for categorical in [false, true] {
        for compact in [false, true] {
            for geoparquet in [false, true] {
                let output_dir = tempfile::tempdir().unwrap();
                let output = output_dir.path().join("output.parquet");
                let options = ParquetExportConfig {
                    compact,
                    geoparquet,
                    ..Default::default()
                };
                let raster = GeoTiffStreamReader::open(tif.path().to_str().unwrap()).unwrap();
                if categorical {
                    ParquetWriter::write_categorical_streamer_to_parquet(
                        MultiCategoricalHorizonStreamer::new(raster, &config).unwrap(),
                        &output,
                        options,
                    )
                    .unwrap();
                } else {
                    ParquetWriter::write_continuous_streamer_to_parquet(
                        MultiScanHorizonStreamer::new(raster, &config).unwrap(),
                        &output,
                        options,
                    )
                    .unwrap();
                }
                let reader = SerializedFileReader::new(File::open(&output).unwrap()).unwrap();
                let rows: Vec<_> = reader
                    .get_row_iter(None)
                    .unwrap()
                    .map(Result::unwrap)
                    .collect();
                assert_eq!(rows.len(), 1);
                assert_eq!(
                    rows[0].get_ulong(0).unwrap(),
                    expected,
                    "categorical={categorical}, compact={compact}, geo={geoparquet}"
                );
            }
        }
    }
}

#[test]
fn parquet_writer_preserves_each_grids_index_schema_and_cell_id() {
    use dggs_stream_core::grid::GridKind;
    use parquet::basic::{ConvertedType, Type};

    let dir = tempfile::tempdir().unwrap();
    let tif = dir.path().join("one_pixel.tif");
    // The centre lies on S2's south face, where IDs have their high bit set.
    helpers::TestGeoTiffBuilder::new(1, 1)
        .origin(140.0, -40.0)
        .pixel_size(0.001)
        .write_fn::<f32, _, _>(&tif, |_, _| 7.0)
        .unwrap();
    for grid in GridKind::ALL {
        let expected = grid.cell_at(-40.0005, 140.0005, 10).unwrap();
        if grid == GridKind::S2 {
            assert!(expected > i64::MAX as u64);
        }
        let output = dir.path().join(format!("{grid}.parquet"));
        let rows = ParquetWriter::process_raster_source_to_parquet(
            &tif,
            &output,
            MultiResolutionConfig::single(10)
                .with_grid(grid)
                .with_transfer(TransferMode::AssignCenters),
            Default::default(),
        )
        .unwrap();
        assert_eq!(rows, 1, "{grid}");
        let reader = SerializedFileReader::new(File::open(output).unwrap()).unwrap();
        let column = reader.metadata().file_metadata().schema_descr().column(0);
        assert_eq!(column.name(), format!("{grid}_index"));
        assert_eq!(column.physical_type(), Type::INT64);
        let row = reader.get_row_iter(None).unwrap().next().unwrap().unwrap();
        if grid == GridKind::H3 {
            assert_eq!(column.converted_type(), ConvertedType::NONE);
            assert!(column.logical_type_ref().is_none());
            assert_eq!(row.get_long(0).unwrap(), i64::try_from(expected).unwrap());
        } else {
            assert_eq!(column.converted_type(), ConvertedType::UINT_64);
            assert_eq!(row.get_ulong(0).unwrap(), expected, "{grid}");
        }
    }
}

fn open_multiband_fixture(
    projection: Option<&[usize]>,
) -> dggs_stream_core::columnar::multiband::MultiBandBatchReader {
    use dggs_stream_core::columnar::multiband::MultiBandBatchReader;
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/multiband-12-interleaved.tif");
    let raster = GeoTiffStreamReader::open(&path).unwrap();
    MultiBandBatchReader::open(
        raster,
        &MultiResolutionConfig::single(12),
        &[3, 1],
        projection,
        64,
        None,
    )
    .unwrap()
}

#[test]
fn multiband_parquet_coalesces_batches_and_keeps_scan_schema() {
    use dggs_stream_core::parquet::write_multiband_parquet;
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("wide.parquet");
    let mut reader = open_multiband_fixture(None);
    let names: Vec<String> = reader
        .schema()
        .fields
        .iter()
        .map(|f| f.name.clone())
        .collect();
    let rows = write_multiband_parquet(&mut reader, &out, true, 1000).unwrap();
    // 64-row scan batches coalesce until a group holds at least 1,000 rows.
    assert!(rows > 3000, "{rows}");

    let file = SerializedFileReader::new(File::open(&out).unwrap()).unwrap();
    let meta = file.metadata();
    assert_eq!(meta.file_metadata().num_rows() as usize, rows);
    let groups: Vec<i64> = meta.row_groups().iter().map(|g| g.num_rows()).collect();
    assert_eq!(groups.len(), rows.div_ceil(1024), "{groups:?}");
    assert!(
        groups[..groups.len() - 1].iter().all(|&n| n == 1024),
        "{groups:?}"
    );
    let written: Vec<&str> = meta
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .map(|c| c.name())
        .collect();
    assert_eq!(written, names);
    let geo = meta
        .file_metadata()
        .key_value_metadata()
        .and_then(|kv| kv.iter().find(|k| k.key == "geo"))
        .and_then(|k| k.value.clone())
        .expect("geo metadata");
    let geo: serde_json::Value = serde_json::from_str(&geo).unwrap();
    assert_eq!(geo["primary_column"], "wkb");
    let bbox = geo["columns"]["wkb"]["bbox"].as_array().unwrap();
    assert!(bbox[0].as_f64().unwrap() < bbox[2].as_f64().unwrap());
}

#[test]
fn multiband_parquet_refuses_duplicate_columns_without_publishing() {
    use dggs_stream_core::parquet::write_multiband_parquet;
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("dup.parquet");
    let probe = open_multiband_fixture(None);
    let schema = probe.schema();
    let wkb = schema.index_of("wkb").unwrap();
    let mean = schema.index_of("band_3_mean").unwrap();
    drop(probe);
    let mut reader = open_multiband_fixture(Some(&[wkb, mean, mean]));
    let err = write_multiband_parquet(&mut reader, &out, true, 1000).unwrap_err();
    assert!(err.to_string().contains("duplicate"), "{err}");
    assert!(!out.exists());
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}
