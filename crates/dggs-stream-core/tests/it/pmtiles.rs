//! Tests PMTiles v3 archive generation and Mapbox Vector Tile (MVT) encoding.
//!
//! Validates Hilbert curve tile ID addressing, directory structures, MVT protobuf serialization,
//! selective property filtering, parent zoom aggregation, and GeoTIFF/Parquet-to-PMTiles pipelines.

use dggs_stream_core::aggregator::multi_horizon::MultiResolutionConfig;
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::pmtiles::mvt::{
    FeatureProperties, MercatorPoint, MvtLayer, MvtValue, PropertyFilter,
};
use dggs_stream_core::pmtiles::tiler::PmtilesTiler;
use dggs_stream_core::pmtiles::writer::{zxy_to_tile_id, PmtilesWriter};
use dggs_stream_core::transfer::TransferMode;
use flate2::read::GzDecoder;
use std::fs::File;
use std::io::Read;
use tempfile::NamedTempFile;

use crate::helpers;
#[path = "support/mvt.rs"]
pub(crate) mod mvt_decode;
use helpers::create_temp_geotiff;

#[test]
fn test_mvt_protobuf_encoding() {
    let mut layer = MvtLayer::new("dggs_cells");

    let v1 = h3o::LatLng::new(37.7749, -122.4194).unwrap();
    let cell = v1.to_cell(h3o::Resolution::Seven);
    let vertices: Vec<h3o::LatLng> = cell.boundary().iter().copied().collect();

    let properties = vec![
        ("h3_index".into(), MvtValue::UInt(cell.into())),
        (
            "h3_hex".into(),
            MvtValue::String("8728308281fffff".to_string()),
        ),
        ("mean".into(), MvtValue::Double(123.45)),
        ("count".into(), MvtValue::Double(42.0)),
    ];

    layer.add_cell(
        cell.into(),
        &vertices,
        -123.0,
        -122.0,
        37.0,
        38.0,
        properties,
    );

    let mvt_bytes = layer.encode();
    assert!(!mvt_bytes.is_empty(), "Encoded MVT bytes must not be empty");
    assert!(
        mvt_bytes.len() > 20,
        "MVT bytes should contain layer headers and features"
    );
}

#[test]
fn test_pmtiles_v3_header_and_archive_validation() {
    let bbox = [-122.5, 37.7, -122.3, 37.9];
    let metadata_json = r#"{"name":"test_archive","vector_layers":[{"id":"dggs_cells"}]}"#;
    let mut writer = PmtilesWriter::new(10, 12, bbox, metadata_json.to_string()).unwrap();

    let uncompressed_mvt = b"mock_mvt_tile_payload_bytes_for_testing";
    writer.add_tile(10, 163, 395, uncompressed_mvt).unwrap();
    writer.add_tile(11, 327, 791, uncompressed_mvt).unwrap();

    let tmp_file = NamedTempFile::new().unwrap().into_temp_path();
    let pmtiles_path = tmp_file.to_str().unwrap().to_string();

    writer.finish(&pmtiles_path).unwrap();

    // Read back and validate PMTiles v3 binary specification
    let mut file = File::open(&pmtiles_path).unwrap();
    let mut header = [0u8; 127];
    file.read_exact(&mut header).unwrap();

    // 1. Magic bytes
    assert_eq!(
        &header[0..7],
        b"PMTiles",
        "Header must start with PMTiles magic bytes"
    );
    // 2. Version 3
    assert_eq!(header[7], 3, "PMTiles version must be 3");

    // 3. Offsets & Counts
    let root_dir_offset = u64::from_le_bytes(header[8..16].try_into().unwrap());
    let root_dir_len = u64::from_le_bytes(header[16..24].try_into().unwrap());
    let json_metadata_offset = u64::from_le_bytes(header[24..32].try_into().unwrap());
    let json_metadata_len = u64::from_le_bytes(header[32..40].try_into().unwrap());
    let tile_data_offset = u64::from_le_bytes(header[56..64].try_into().unwrap());
    let tile_data_len = u64::from_le_bytes(header[64..72].try_into().unwrap());
    let addressed_tiles = u64::from_le_bytes(header[72..80].try_into().unwrap());

    assert_eq!(
        root_dir_offset, 127,
        "Root directory must start immediately after header"
    );
    assert!(root_dir_len > 0, "Root directory length must be positive");
    assert_eq!(json_metadata_offset, root_dir_offset + root_dir_len);
    assert!(
        json_metadata_len > 0,
        "JSON metadata length must be positive"
    );
    assert_eq!(tile_data_offset, json_metadata_offset + json_metadata_len);
    assert!(tile_data_len > 0, "Tile data length must be positive");
    assert_eq!(
        addressed_tiles, 2,
        "Should contain exactly 2 addressed tiles"
    );

    // 4. Validate JSON metadata decompression
    let mut full_file = Vec::new();
    let mut file_read = File::open(&pmtiles_path).unwrap();
    file_read.read_to_end(&mut full_file).unwrap();

    let meta_slice = &full_file
        [(json_metadata_offset as usize)..((json_metadata_offset + json_metadata_len) as usize)];
    let mut gz = GzDecoder::new(meta_slice);
    let mut decompressed_json = String::new();
    gz.read_to_string(&mut decompressed_json).unwrap();
    assert!(
        decompressed_json.contains("dggs_cells"),
        "Metadata must contain vector layer definition"
    );
}

#[test]
fn test_geotiff_to_pmtiles_end_to_end() {
    let tiff_tmp = NamedTempFile::new().unwrap();
    let tiff_path = tiff_tmp.path().to_str().unwrap().to_string();
    create_temp_geotiff(&tiff_path, 256, 256, tiff::tags::CompressionMethod::None).unwrap();

    let pmtiles_tmp = NamedTempFile::new().unwrap().into_temp_path();
    let pmtiles_path = pmtiles_tmp.to_str().unwrap().to_string();

    let config = MultiResolutionConfig::new(vec![7, 8]);
    let total_cells =
        PmtilesTiler::process_geotiff_to_pmtiles(&tiff_path, &pmtiles_path, config).unwrap();

    assert!(
        total_cells > 0,
        "Should have generated H3 hexagons across resolutions 7 and 8"
    );

    // Verify PMTiles file size and header
    let file = File::open(&pmtiles_path).unwrap();
    let metadata = file.metadata().unwrap();
    assert!(
        metadata.len() > 127,
        "PMTiles file must be larger than the 127-byte header"
    );

    let mut header = [0u8; 127];
    let mut f = File::open(&pmtiles_path).unwrap();
    f.read_exact(&mut header).unwrap();
    assert_eq!(&header[0..7], b"PMTiles");
    assert_eq!(header[7], 3);
}

#[test]
fn test_hilbert_zxy_tile_id_ordering() {
    use dggs_stream_core::pmtiles::writer::tile_id_to_zxy;

    assert_eq!(zxy_to_tile_id(0, 0, 0), 0);
    assert_eq!(zxy_to_tile_id(1, 0, 0), 1);
    assert_eq!(zxy_to_tile_id(1, 0, 1), 2);
    assert_eq!(zxy_to_tile_id(1, 1, 1), 3);
    assert_eq!(zxy_to_tile_id(1, 1, 0), 4);
    assert_eq!(zxy_to_tile_id(2, 0, 0), 5);

    // Test roundtrip conversion for all tiles up to zoom 7
    for z in 0..=7 {
        for x in 0..(1 << z) {
            for y in 0..(1 << z) {
                let id = zxy_to_tile_id(z, x, y);
                let (rz, rx, ry) = tile_id_to_zxy(id);
                assert_eq!((rz, rx, ry), (z, x, y));
            }
        }
    }
}

#[test]
fn test_export_generic_h3_features_with_validation() {
    use dggs_stream_core::pmtiles::mvt::MvtValue;
    use dggs_stream_core::pmtiles::tiler::CellFeature;

    let pmtiles_tmp = NamedTempFile::new().unwrap().into_temp_path();
    let pmtiles_path = pmtiles_tmp.to_str().unwrap().to_string();

    let valid_cell_1 = 0x8828308281fffffu64; // SF Res 8
    let valid_cell_2 = 0x8828308283fffffu64; // SF Res 8 neighbor
    let invalid_cell_1 = 0u64;
    let invalid_cell_2 = 0xFFFFFFFFFFFFFFFFu64;

    let features = vec![
        CellFeature::new(
            valid_cell_1,
            vec![
                ("population".to_string(), MvtValue::Double(1420.0)),
                (
                    "category".to_string(),
                    MvtValue::String("Urban".to_string()),
                ),
            ],
        ),
        CellFeature::new(
            invalid_cell_1,
            vec![("population".to_string(), MvtValue::Double(0.0))],
        ),
        CellFeature::new(
            valid_cell_2,
            vec![
                ("population".to_string(), MvtValue::Double(980.0)),
                (
                    "category".to_string(),
                    MvtValue::String("Suburban".to_string()),
                ),
            ],
        ),
        CellFeature::new(
            invalid_cell_2,
            vec![("population".to_string(), MvtValue::Double(12.0))],
        ),
    ];

    let summary = PmtilesTiler::export_features(GridKind::H3, features, &pmtiles_path).unwrap();

    assert_eq!(summary.total_features, 4);
    assert_eq!(summary.valid_features, 2);
    assert_eq!(summary.invalid_features_dropped, 2);
    assert!(summary.total_tiles > 0);

    // Verify PMTiles v3 archive
    let mut header = [0u8; 127];
    let mut f = File::open(&pmtiles_path).unwrap();
    f.read_exact(&mut header).unwrap();
    assert_eq!(&header[0..7], b"PMTiles");
    assert_eq!(header[7], 3);
}

#[test]
fn test_h3_res_to_zoom_monotonicity_all_levels() {
    use dggs_stream_core::pmtiles::tiler::h3_res_to_zoom;

    let mut prev_zoom = 0u8;
    for res in 0..=15 {
        let zoom = h3_res_to_zoom(res);
        assert!(
            zoom >= prev_zoom,
            "Zoom must be monotonically non-decreasing with H3 resolution (res: {}, zoom: {})",
            res,
            zoom
        );
        prev_zoom = zoom;
    }

    assert_eq!(h3_res_to_zoom(0), 0);
    assert_eq!(h3_res_to_zoom(8), 13);
    assert_eq!(h3_res_to_zoom(10), 16);
    assert_eq!(h3_res_to_zoom(15), 23);
}

#[test]
fn test_parquet_to_pmtiles_end_to_end() {
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;
    use std::sync::Arc;

    let parquet_tmp = NamedTempFile::new().unwrap().into_temp_path();
    let parquet_path = parquet_tmp.to_str().unwrap().to_string();

    let message_type = "
        message schema {
            REQUIRED INT64 h3_index;
            REQUIRED DOUBLE population;
            REQUIRED BYTE_ARRAY city (UTF8);
        }
    ";
    let schema = Arc::new(parse_message_type(message_type).unwrap());
    let props = Arc::new(WriterProperties::builder().build());
    let file = File::create(&parquet_path).unwrap();
    let mut writer = SerializedFileWriter::new(file, schema, props).unwrap();
    let mut row_group = writer.next_row_group().unwrap();

    // Write column 0 (h3_index)
    let mut col_writer = row_group.next_column().unwrap().unwrap();
    col_writer
        .typed::<parquet::data_type::Int64Type>()
        .write_batch(&[0x8828308281fffff, 0x8828308283fffff], None, None)
        .unwrap();
    col_writer.close().unwrap();

    // Write column 1 (population)
    let mut col_writer = row_group.next_column().unwrap().unwrap();
    col_writer
        .typed::<parquet::data_type::DoubleType>()
        .write_batch(&[850000.0, 120000.0], None, None)
        .unwrap();
    col_writer.close().unwrap();

    // Write column 2 (city)
    let mut col_writer = row_group.next_column().unwrap().unwrap();
    let val1 = parquet::data_type::ByteArray::from("San Francisco");
    let val2 = parquet::data_type::ByteArray::from("Oakland");
    col_writer
        .typed::<parquet::data_type::ByteArrayType>()
        .write_batch(&[val1, val2], None, None)
        .unwrap();
    col_writer.close().unwrap();

    row_group.close().unwrap();
    writer.close().unwrap();

    // Test process_parquet_to_pmtiles
    let invalid_output_dir = tempfile::tempdir().unwrap();
    let invalid_pmtiles_path = invalid_output_dir.path().join("missing-column.pmtiles");
    let error = PmtilesTiler::process_parquet_to_pmtiles(
        &parquet_path,
        &invalid_pmtiles_path,
        Some("missing_h3_column"),
    )
    .err()
    .unwrap();
    let error_message = error.to_string();
    assert!(
        error_message.contains("missing_h3_column"),
        "{error_message}"
    );
    assert!(error_message.contains("h3_index"), "{error_message}");
    assert!(!invalid_pmtiles_path.exists());

    let pmtiles_tmp = NamedTempFile::new().unwrap().into_temp_path();
    let pmtiles_path = pmtiles_tmp.to_str().unwrap().to_string();

    let summary =
        PmtilesTiler::process_parquet_to_pmtiles(&parquet_path, &pmtiles_path, None).unwrap();
    assert_eq!(summary.total_features, 2);
    assert_eq!(summary.valid_features, 2);
    assert_eq!(summary.invalid_features_dropped, 0);
    assert!(summary.total_tiles > 0);

    // Verify PMTiles v3 archive header
    let mut header = [0u8; 127];
    let mut f = File::open(&pmtiles_path).unwrap();
    f.read_exact(&mut header).unwrap();
    assert_eq!(&header[0..7], b"PMTiles");
    assert_eq!(header[7], 3);

    let case_insensitive_output_dir = tempfile::tempdir().unwrap();
    let case_insensitive_pmtiles_path = case_insensitive_output_dir
        .path()
        .join("case-insensitive.pmtiles");
    let case_insensitive_summary = PmtilesTiler::process_parquet_to_pmtiles(
        &parquet_path,
        &case_insensitive_pmtiles_path,
        Some("H3_INDEX"),
    )
    .unwrap();
    assert_eq!(case_insensitive_summary.total_features, 2);
    assert!(case_insensitive_pmtiles_path.exists());
}

#[test]
fn test_parquet_to_pmtiles_custom_col_and_hex_string() {
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;
    use std::sync::Arc;

    let parquet_tmp = NamedTempFile::new().unwrap().into_temp_path();
    let parquet_path = parquet_tmp.to_str().unwrap().to_string();

    let message_type = "
        message schema {
            REQUIRED BYTE_ARRAY custom_hex_id (UTF8);
            REQUIRED DOUBLE metric;
        }
    ";
    let schema = Arc::new(parse_message_type(message_type).unwrap());
    let props = Arc::new(WriterProperties::builder().build());
    let file = File::create(&parquet_path).unwrap();
    let mut writer = SerializedFileWriter::new(file, schema, props).unwrap();
    let mut row_group = writer.next_row_group().unwrap();

    // Write column 0 (custom_hex_id as hex string)
    let mut col_writer = row_group.next_column().unwrap().unwrap();
    let val1 = parquet::data_type::ByteArray::from("8828308281fffff");
    let val2 = parquet::data_type::ByteArray::from("8828308283fffff");
    col_writer
        .typed::<parquet::data_type::ByteArrayType>()
        .write_batch(&[val1, val2], None, None)
        .unwrap();
    col_writer.close().unwrap();

    // Write column 1 (metric)
    let mut col_writer = row_group.next_column().unwrap().unwrap();
    col_writer
        .typed::<parquet::data_type::DoubleType>()
        .write_batch(&[99.5, 42.1], None, None)
        .unwrap();
    col_writer.close().unwrap();

    row_group.close().unwrap();
    writer.close().unwrap();

    let pmtiles_tmp = NamedTempFile::new().unwrap().into_temp_path();
    let pmtiles_path = pmtiles_tmp.to_str().unwrap().to_string();

    let ambiguous = PmtilesTiler::process_parquet_to_pmtiles(
        &parquet_path,
        &pmtiles_path,
        Some("custom_hex_id"),
    )
    .unwrap_err();
    assert!(
        ambiguous.to_string().contains("does not identify its grid"),
        "{ambiguous}"
    );
    let summary = PmtilesTiler::process_parquet_to_pmtiles_for(
        &parquet_path,
        &pmtiles_path,
        Some("custom_hex_id"),
        Some(GridKind::H3),
    )
    .unwrap();
    assert_eq!(summary.total_features, 2);
    assert_eq!(summary.valid_features, 2);
    assert_eq!(summary.invalid_features_dropped, 0);
    assert!(summary.total_tiles > 0);
}

#[test]
fn explicit_grid_transcodes_a_generic_cell_column() {
    use parquet::{
        data_type::Int64Type, file::writer::SerializedFileWriter,
        schema::parser::parse_message_type,
    };

    let cell = 0x1000_0000_0000_0001_i64;
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("cells.parquet");
    let output = dir.path().join("cells.pmtiles");
    let schema = parse_message_type("message cells { REQUIRED INT64 cell; }").unwrap();
    let mut writer = SerializedFileWriter::new(
        File::create(&input).unwrap(),
        schema.into(),
        Default::default(),
    )
    .unwrap();
    let mut group = writer.next_row_group().unwrap();
    let mut col = group.next_column().unwrap().unwrap();
    col.typed::<Int64Type>()
        .write_batch(&[cell], None, None)
        .unwrap();
    col.close().unwrap();
    group.close().unwrap();
    writer.close().unwrap();

    let ambiguous = PmtilesTiler::process_parquet_to_pmtiles(&input, &output, None).unwrap_err();
    assert!(
        ambiguous.to_string().contains("does not identify its grid"),
        "{ambiguous}"
    );
    let summary =
        PmtilesTiler::process_parquet_to_pmtiles_for(&input, &output, None, Some(GridKind::S2))
            .unwrap();
    assert_eq!(summary.valid_features, 1);
    assert_eq!(
        read_pmtiles_metadata(output.to_str().unwrap())["grid"],
        "s2"
    );
    let features = archive_features(&std::fs::read(&output).unwrap());
    assert!(features
        .iter()
        .any(|f| f.properties.get("s2_hex") == Some(&MvtValue::String(format!("{cell:x}")))));
}

#[test]
fn explicit_grid_does_not_read_an_unrelated_property_as_cells() {
    use parquet::{
        data_type::Int64Type, file::writer::SerializedFileWriter,
        schema::parser::parse_message_type,
    };

    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("properties.parquet");
    let output = dir.path().join("properties.pmtiles");
    let schema = parse_message_type("message cells { REQUIRED INT64 value; }").unwrap();
    let mut writer = SerializedFileWriter::new(
        File::create(&input).unwrap(),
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

    let error =
        PmtilesTiler::process_parquet_to_pmtiles_for(&input, &output, None, Some(GridKind::S2))
            .unwrap_err();
    assert!(
        error.to_string().contains("No identifiable cell column"),
        "{error}"
    );
}

#[test]
fn explicit_grid_skips_a_foreign_named_cell_column() {
    use parquet::{
        data_type::Int64Type, file::writer::SerializedFileWriter,
        schema::parser::parse_message_type,
    };

    let h3_cell = 0x0882_8308_281f_ffff_u64;
    let s2_cell = 0x1000_0000_0000_0001_i64;
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("cells.parquet");
    let output = dir.path().join("cells.pmtiles");
    let schema =
        parse_message_type("message cells { REQUIRED INT64 cell; REQUIRED INT64 h3_index; }")
            .unwrap();
    let mut writer = SerializedFileWriter::new(
        File::create(&input).unwrap(),
        schema.into(),
        Default::default(),
    )
    .unwrap();
    let mut group = writer.next_row_group().unwrap();
    let mut col = group.next_column().unwrap().unwrap();
    col.typed::<Int64Type>()
        .write_batch(&[s2_cell], None, None)
        .unwrap();
    col.close().unwrap();
    let mut col = group.next_column().unwrap().unwrap();
    col.typed::<Int64Type>()
        .write_batch(&[h3_cell as i64], None, None)
        .unwrap();
    col.close().unwrap();
    group.close().unwrap();
    writer.close().unwrap();

    let summary =
        PmtilesTiler::process_parquet_to_pmtiles_for(&input, &output, None, Some(GridKind::S2))
            .unwrap();
    assert_eq!(summary.valid_features, 1);
    let features = archive_features(&std::fs::read(&output).unwrap());
    assert!(features
        .iter()
        .any(|f| f.properties.get("s2_hex") == Some(&MvtValue::String(format!("{s2_cell:x}")))));
    assert!(!features
        .iter()
        .any(|f| f.properties.get("s2_hex") == Some(&MvtValue::String(format!("{h3_cell:x}")))));

    // Without an override, the grid-specific column still wins over the
    // ambiguous generic column even when the generic one appears first.
    let inferred_output = dir.path().join("inferred.pmtiles");
    PmtilesTiler::process_parquet_to_pmtiles(&input, &inferred_output, None).unwrap();
    assert_eq!(
        read_pmtiles_metadata(inferred_output.to_str().unwrap())["grid"],
        "h3"
    );
}

#[test]
fn test_parquet_to_pmtiles_multi_row_group_eviction() {
    use h3o::{LatLng, Resolution};
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;
    use std::sync::Arc;

    let parquet_tmp = NamedTempFile::new().unwrap().into_temp_path();
    let parquet_path = parquet_tmp.to_str().unwrap().to_string();

    let message_type = "
        message schema {
            REQUIRED INT64 h3_index;
            REQUIRED DOUBLE val;
        }
    ";
    let schema = Arc::new(parse_message_type(message_type).unwrap());
    let props = Arc::new(WriterProperties::builder().build());
    let file = File::create(&parquet_path).unwrap();
    let mut writer = SerializedFileWriter::new(file, schema, props).unwrap();

    // RG 0: Los Angeles (South, lat ~34.0)
    let la_cell = LatLng::new(34.0522, -118.2437)
        .unwrap()
        .to_cell(Resolution::Eight);
    let mut rg0 = writer.next_row_group().unwrap();
    let mut c0 = rg0.next_column().unwrap().unwrap();
    c0.typed::<parquet::data_type::Int64Type>()
        .write_batch(&[u64::from(la_cell) as i64], None, None)
        .unwrap();
    c0.close().unwrap();
    let mut c1 = rg0.next_column().unwrap().unwrap();
    c1.typed::<parquet::data_type::DoubleType>()
        .write_batch(&[10.0], None, None)
        .unwrap();
    c1.close().unwrap();
    rg0.close().unwrap();

    // RG 1: Seattle (North, lat ~47.6)
    let sea_cell = LatLng::new(47.6062, -122.3321)
        .unwrap()
        .to_cell(Resolution::Eight);
    let mut rg1 = writer.next_row_group().unwrap();
    let mut c0 = rg1.next_column().unwrap().unwrap();
    c0.typed::<parquet::data_type::Int64Type>()
        .write_batch(&[u64::from(sea_cell) as i64], None, None)
        .unwrap();
    c0.close().unwrap();
    let mut c1 = rg1.next_column().unwrap().unwrap();
    c1.typed::<parquet::data_type::DoubleType>()
        .write_batch(&[20.0], None, None)
        .unwrap();
    c1.close().unwrap();
    rg1.close().unwrap();

    // RG 2: San Francisco (Mid, lat ~37.7)
    let sf_cell = LatLng::new(37.7749, -122.4194)
        .unwrap()
        .to_cell(Resolution::Eight);
    let mut rg2 = writer.next_row_group().unwrap();
    let mut c0 = rg2.next_column().unwrap().unwrap();
    c0.typed::<parquet::data_type::Int64Type>()
        .write_batch(&[u64::from(sf_cell) as i64], None, None)
        .unwrap();
    c0.close().unwrap();
    let mut c1 = rg2.next_column().unwrap().unwrap();
    c1.typed::<parquet::data_type::DoubleType>()
        .write_batch(&[30.0], None, None)
        .unwrap();
    c1.close().unwrap();
    rg2.close().unwrap();

    writer.close().unwrap();

    let pmtiles_tmp = NamedTempFile::new().unwrap().into_temp_path();
    let pmtiles_path = pmtiles_tmp.to_str().unwrap().to_string();

    let summary =
        PmtilesTiler::process_parquet_to_pmtiles(&parquet_path, &pmtiles_path, None).unwrap();
    assert_eq!(summary.total_features, 3);
    assert_eq!(summary.valid_features, 3);
    assert_eq!(summary.invalid_features_dropped, 0);
    assert!(summary.total_tiles >= 3);

    // Verify PMTiles v3 archive header
    let mut header = [0u8; 127];
    let mut f = File::open(&pmtiles_path).unwrap();
    f.read_exact(&mut header).unwrap();
    assert_eq!(&header[0..7], b"PMTiles");
    assert_eq!(header[7], 3);
}

#[test]
fn test_coarse_zoom_parent_mapping() {
    use dggs_stream_core::pmtiles::tiler::h3_res_for_zoom;

    // Verify natural H3 resolution assignment per zoom level
    assert_eq!(h3_res_for_zoom(0), 0);
    assert_eq!(h3_res_for_zoom(1), 0);
    assert_eq!(h3_res_for_zoom(2), 1);
    assert_eq!(h3_res_for_zoom(3), 1);
    assert_eq!(h3_res_for_zoom(4), 2);
    assert_eq!(h3_res_for_zoom(5), 3);
    assert_eq!(h3_res_for_zoom(6), 4);
    assert_eq!(h3_res_for_zoom(7), 4);
    assert_eq!(h3_res_for_zoom(8), 5);
    assert_eq!(h3_res_for_zoom(9), 5);
    assert_eq!(h3_res_for_zoom(10), 6);
    assert_eq!(h3_res_for_zoom(11), 7);
    assert_eq!(h3_res_for_zoom(12), 7);
    assert_eq!(h3_res_for_zoom(13), 8);
    assert_eq!(h3_res_for_zoom(14), 9);
}

#[test]
fn test_pmtiles_coarse_zoom_parent_aggregation_content() {
    let tiff_tmp = NamedTempFile::new().unwrap();
    let tiff_path = tiff_tmp.path().to_str().unwrap().to_string();
    create_temp_geotiff(&tiff_path, 64, 64, tiff::tags::CompressionMethod::None).unwrap();

    let pmtiles_tmp = NamedTempFile::new().unwrap().into_temp_path();
    let pmtiles_path = pmtiles_tmp.to_str().unwrap().to_string();

    // Export fine resolutions 7 and 8
    let config = MultiResolutionConfig::new(vec![7, 8]);
    let total_cells =
        PmtilesTiler::process_geotiff_to_pmtiles(&tiff_path, &pmtiles_path, config).unwrap();

    assert!(total_cells > 0);

    // Read header and inspect tile count and archive structure
    let mut file = File::open(&pmtiles_path).unwrap();
    let mut header = [0u8; 127];
    file.read_exact(&mut header).unwrap();

    assert_eq!(&header[0..7], b"PMTiles");
    assert_eq!(header[7], 3);

    let addressed_tiles = u64::from_le_bytes(header[72..80].try_into().unwrap());
    assert!(
        addressed_tiles > 0,
        "Archive should contain multiple pyramid zoom tiles"
    );

    let min_zoom = header[100];
    let max_zoom = header[101];
    assert_eq!(
        min_zoom, 0,
        "Min zoom should cover coarse zooms starting at 0"
    );
    assert!(
        max_zoom >= 13,
        "Max zoom should reach fine resolution zoom >= 13"
    );
}

#[test]
fn test_all_nodata_geotiff_to_pmtiles_export() {
    let tiff_tmp = NamedTempFile::new().unwrap();
    let tiff_path = tiff_tmp.path().to_str().unwrap().to_string();

    // Create a 64x64 GeoTIFF where all values are NoData (-9999.0)
    let width = 64;
    let height = 64;
    let nodata_val = -9999.0f32;
    let data = vec![nodata_val; width * height];

    {
        use std::io::BufWriter;
        use tiff::encoder::colortype::Gray32Float;
        use tiff::encoder::TiffEncoder;
        use tiff::tags::Tag;

        let file = File::create(&tiff_path).unwrap();
        let writer = BufWriter::new(file);
        let mut encoder = TiffEncoder::new(writer).unwrap();
        let mut image = encoder
            .new_image::<Gray32Float>(width as u32, height as u32)
            .unwrap();

        image
            .encoder()
            .write_tag(
                Tag::Unknown(33922),
                &[-0.0f64, 0.0, 0.0, -122.50, 37.80, 0.0][..],
            )
            .unwrap();
        image
            .encoder()
            .write_tag(Tag::Unknown(33550), &[0.001f64, 0.001, 0.0][..])
            .unwrap();
        image
            .encoder()
            .write_tag(Tag::Unknown(42113), "-9999")
            .unwrap();

        let geokeys: [u16; 12] = [1, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326];
        image
            .encoder()
            .write_tag(Tag::Unknown(34735), &geokeys[..])
            .unwrap();
        image.write_data(&data).unwrap();
    }

    let pmtiles_tmp = NamedTempFile::new().unwrap().into_temp_path();
    let pmtiles_path = pmtiles_tmp.to_str().unwrap().to_string();

    let config = MultiResolutionConfig::new(vec![7, 8]);
    let total_cells =
        PmtilesTiler::process_geotiff_to_pmtiles(&tiff_path, &pmtiles_path, config).unwrap();

    // Should complete cleanly with 0 hexagons emitted
    assert_eq!(total_cells, 0);

    // Archive should be a valid PMTiles v3 archive with 0 addressed tiles
    let mut file = File::open(&pmtiles_path).unwrap();
    let mut header = [0u8; 127];
    file.read_exact(&mut header).unwrap();

    assert_eq!(&header[0..7], b"PMTiles");
    assert_eq!(header[7], 3);
    let addressed_tiles = u64::from_le_bytes(header[72..80].try_into().unwrap());
    assert_eq!(addressed_tiles, 0);
}

#[test]
fn test_hilbert_zxy_tile_id_bijective_roundtrip() {
    use dggs_stream_core::pmtiles::writer::{tile_id_to_zxy, zxy_to_tile_id};

    // 1. Base case: Zoom 0 root tile
    assert_eq!(zxy_to_tile_id(0, 0, 0), 0);
    assert_eq!(tile_id_to_zxy(0), (0, 0, 0));

    // 2. Comprehensive bijection across zoom levels 0 through 14
    for z in 0..=14 {
        let max_coord = 1u32 << z;
        let test_coords = [
            (0, 0),
            (0, max_coord - 1),
            (max_coord - 1, 0),
            (max_coord - 1, max_coord - 1),
            (max_coord / 2, max_coord / 2),
            (max_coord / 3, (2 * max_coord) / 3),
            ((3 * max_coord) / 4, max_coord / 4),
        ];

        for &(x, y) in &test_coords {
            if x < max_coord && y < max_coord {
                let tile_id = zxy_to_tile_id(z, x, y);
                let (dec_z, dec_x, dec_y) = tile_id_to_zxy(tile_id);
                assert_eq!(
                    (dec_z, dec_x, dec_y),
                    (z, x, y),
                    "Hilbert mapping failed round-trip for ({}, {}, {}) -> ID {} -> ({}, {}, {})",
                    z,
                    x,
                    y,
                    tile_id,
                    dec_z,
                    dec_x,
                    dec_y
                );
            }
        }
    }

    // 3. Monotonicity: Tile IDs for zoom level Z are strictly less than Tile IDs for zoom level Z+1
    let max_id_z4 = zxy_to_tile_id(4, 15, 15);
    let min_id_z5 = zxy_to_tile_id(5, 0, 0);
    assert!(
        max_id_z4 < min_id_z5,
        "Hilbert IDs across zoom levels must be strictly monotonic"
    );
}

#[test]
fn test_property_filter_and_mvt_encoding() {
    let filter = PropertyFilter::parse("mean,count");
    assert!(filter.is_custom);
    assert!(filter.has_continuous(dggs_stream_core::pmtiles::mvt::PROP_MEAN));
    assert!(filter.has_continuous(dggs_stream_core::pmtiles::mvt::PROP_COUNT));
    assert!(!filter.has_continuous(dggs_stream_core::pmtiles::mvt::PROP_STDDEV));
    assert!(!filter.needs_stddev());

    let mut layer = MvtLayer::with_filter("dggs_cells", filter);
    let cell_idx: u64 = 0x8828308281fffff;
    let vertices = [
        MercatorPoint { x: 0.1, y: 0.1 },
        MercatorPoint { x: 0.2, y: 0.1 },
        MercatorPoint { x: 0.2, y: 0.2 },
    ];
    let props = FeatureProperties::Continuous {
        cell_id: cell_idx,
        resolution: 8,
        mean: 42.5,
        sum: 850.0,
        stddev: 1.2,
        count: 20.0,
        min: 40.0,
        max: 45.0,
    };
    layer.add_cell_mercator(cell_idx, &vertices, 8, 10, 20, props);

    let mvt_bytes = layer.encode();
    assert!(!mvt_bytes.is_empty());

    // Protobuf inspection: keys "mean" and "count" should be encoded, while "stddev", "min", "max" should not
    let mvt_str = String::from_utf8_lossy(&mvt_bytes);
    assert!(mvt_str.contains("mean"), "Should contain key 'mean'");
    assert!(mvt_str.contains("count"), "Should contain key 'count'");
    assert!(
        !mvt_str.contains("stddev"),
        "Should NOT contain key 'stddev'"
    );
    assert!(!mvt_str.contains("sum"), "Should NOT contain key 'sum'");
    assert!(!mvt_str.contains("min"), "Should NOT contain key 'min'");
    assert!(!mvt_str.contains("max"), "Should NOT contain key 'max'");
}

#[test]
fn test_geotiff_to_pmtiles_selective_properties() {
    let tiff_tmp = NamedTempFile::new().unwrap();
    let tiff_path = tiff_tmp.path().to_str().unwrap().to_string();
    create_temp_geotiff(&tiff_path, 256, 256, tiff::tags::CompressionMethod::None).unwrap();

    // 1. Generate full archive with all properties
    let pmtiles_all_tmp = NamedTempFile::new().unwrap().into_temp_path();
    let pmtiles_all_path = pmtiles_all_tmp.to_str().unwrap().to_string();
    let config_all = MultiResolutionConfig::new(vec![7, 8]);
    let hex_all =
        PmtilesTiler::process_geotiff_to_pmtiles(&tiff_path, &pmtiles_all_path, config_all)
            .unwrap();
    let size_all = File::open(&pmtiles_all_path)
        .unwrap()
        .metadata()
        .unwrap()
        .len();

    // 2. Generate selective archive with only "mean,count"
    let pmtiles_sel_tmp = NamedTempFile::new().unwrap().into_temp_path();
    let pmtiles_sel_path = pmtiles_sel_tmp.to_str().unwrap().to_string();
    let mut config_sel = MultiResolutionConfig::new(vec![7, 8]);
    config_sel.properties = Some("mean,count".to_string());
    let hex_sel =
        PmtilesTiler::process_geotiff_to_pmtiles(&tiff_path, &pmtiles_sel_path, config_sel)
            .unwrap();
    let size_sel = File::open(&pmtiles_sel_path)
        .unwrap()
        .metadata()
        .unwrap()
        .len();

    assert_eq!(hex_all, hex_sel, "Hexagon count should be identical");
    assert!(
        size_sel < size_all,
        "Selective properties archive ({}) should be smaller than full archive ({})",
        size_sel,
        size_all
    );

    // Read and validate JSON metadata fields in selective archive
    let mut f = File::open(&pmtiles_sel_path).unwrap();
    let mut header = [0u8; 127];
    f.read_exact(&mut header).unwrap();
    let json_metadata_offset = u64::from_le_bytes(header[24..32].try_into().unwrap());
    let json_metadata_len = u64::from_le_bytes(header[32..40].try_into().unwrap());

    let mut full_file = Vec::new();
    let mut file_read = File::open(&pmtiles_sel_path).unwrap();
    file_read.read_to_end(&mut full_file).unwrap();
    let meta_slice = &full_file
        [(json_metadata_offset as usize)..((json_metadata_offset + json_metadata_len) as usize)];
    let mut gz = GzDecoder::new(meta_slice);
    let mut decompressed_json = String::new();
    gz.read_to_string(&mut decompressed_json).unwrap();

    let v: serde_json::Value = serde_json::from_str(&decompressed_json).unwrap();
    let fields = &v["vector_layers"][0]["fields"];
    assert!(
        fields.get("mean").is_some(),
        "Metadata fields must contain 'mean'"
    );
    assert!(
        fields.get("count").is_some(),
        "Metadata fields must contain 'count'"
    );
    assert!(
        fields.get("stddev").is_none(),
        "Metadata fields must NOT contain 'stddev'"
    );
    assert!(
        fields.get("sum").is_none(),
        "Metadata fields must NOT contain 'sum'"
    );
    assert!(
        fields.get("min").is_none(),
        "Metadata fields must NOT contain 'min'"
    );
    assert!(
        fields.get("max").is_none(),
        "Metadata fields must NOT contain 'max'"
    );
    assert!(
        fields.get("h3_hex").is_none(),
        "Metadata fields must NOT contain 'h3_hex'"
    );
}

#[test]
fn test_cell_to_tile_coordinate_mapping() {
    use dggs_stream_core::pmtiles::tiler::lon_lat_to_tile_xy;
    use h3o::{CellIndex, LatLng};

    let cell_u64 = 0x83464efffffffffu64;
    let cell = CellIndex::try_from(cell_u64).expect("valid cell index");
    let center: LatLng = cell.into();

    let (tx5, ty5) = lon_lat_to_tile_xy(center.lng(), center.lat(), 5);
    let (tx7, ty7) = lon_lat_to_tile_xy(center.lng(), center.lat(), 7);

    // Zoom 7 coordinates should be consistent with Zoom 5 parent tile (4x4 sub-tiles)
    assert_eq!(tx7 >> 2, tx5, "Z7 tile x shifted by 2 must match Z5 tile x");
    assert_eq!(ty7 >> 2, ty5, "Z7 tile y shifted by 2 must match Z5 tile y");
}

#[test]
fn test_pmtiles_writer_finish_with_bare_filename() {
    use dggs_stream_core::pmtiles::writer::PmtilesWriter;
    use std::fs;
    use std::path::Path;

    let bare_filename = "test_bare_output_archive.pmtiles";
    let _ = fs::remove_file(bare_filename);

    let mut writer =
        PmtilesWriter::new(0, 1, [-180.0, -90.0, 180.0, 90.0], "{}".to_string()).unwrap();
    writer.add_tile(0, 0, 0, b"fake_mvt_payload").unwrap();

    let finish_res = writer.finish(Path::new(bare_filename));
    assert!(
        finish_res.is_ok(),
        "finish with bare filename must succeed: {:?}",
        finish_res.err()
    );

    let path = Path::new(bare_filename);
    assert!(path.exists(), "PMTiles archive must exist at bare path");
    assert!(path.metadata().unwrap().len() > 127);

    // Clean up
    let _ = fs::remove_file(bare_filename);
}

#[test]
fn pmtiles_writer_rejects_duplicate_tile_ids() {
    use dggs_stream_core::pmtiles::writer::PmtilesWriter;

    let mut writer =
        PmtilesWriter::new(0, 5, [-180.0, -85.0, 180.0, 85.0], "{}".to_string()).unwrap();
    writer.add_tile(5, 3, 3, b"first").unwrap();
    writer.add_tile(5, 3, 3, b"second").unwrap();

    let err = writer
        .finish_into(&mut Vec::new())
        .expect_err("duplicate tile ids must be rejected");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert!(
        err.to_string().contains("5/3/3"),
        "error must name the duplicated tile: {err}"
    );
}

#[test]
fn pmtiles_writer_accepts_distinct_tile_ids() {
    use dggs_stream_core::pmtiles::writer::PmtilesWriter;

    let mut writer =
        PmtilesWriter::new(0, 5, [-180.0, -85.0, 180.0, 85.0], "{}".to_string()).unwrap();
    writer.add_tile(5, 3, 3, b"first").unwrap();
    writer.add_tile(5, 3, 4, b"second").unwrap();

    writer
        .finish_into(&mut Vec::new())
        .expect("distinct tile ids must finish");
}

#[test]
fn test_mvt_class_iii_pentagon_10_vertices_preserved() {
    use dggs_stream_core::pmtiles::pyramid::cell_boundary_mercator;
    use h3o::CellIndex;

    // Resolution 7 pentagon has 10 vertices due to Class III icosahedron face crossings
    let pentagon_res7 = CellIndex::try_from(0x870800000ffffffu64).unwrap();
    assert!(pentagon_res7.is_pentagon());
    let (v_merc, v_count) = cell_boundary_mercator(pentagon_res7);
    assert_eq!(v_count, 10);

    let center: h3o::LatLng = pentagon_res7.into();
    let (tx, ty) =
        dggs_stream_core::pmtiles::tiler::lon_lat_to_tile_xy(center.lng(), center.lat(), 11);
    let props = FeatureProperties::Continuous {
        cell_id: pentagon_res7.into(),
        resolution: 7,
        mean: 10.0,
        sum: 100.0,
        stddev: 1.0,
        count: 10.0,
        min: 9.0,
        max: 11.0,
    };

    let feat = dggs_stream_core::pmtiles::mvt::MvtFeature::from_mercator(
        pentagon_res7.into(),
        &v_merc[..v_count],
        11,
        tx,
        ty,
        4096,
        props,
    );
    assert_eq!(
        feat.num_points, 10,
        "Class III pentagon must retain all 10 vertices in MvtFeature"
    );

    let mut layer = MvtLayer::new("dggs_cells");
    layer.add_feature(feat);
    let encoded = layer.encode();
    let decoded = mvt_decode::decode(&encoded);
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].id, u64::from(pentagon_res7));
    assert_eq!(decoded[0].rings.len(), 1);
    assert_eq!(decoded[0].rings[0].len(), 10);
}

#[test]
fn test_pmtiles_antimeridian_straddling_cell_tile_range_and_unwrap() {
    use dggs_stream_core::pmtiles::mvt::{MercatorPoint, MvtFeature};
    use dggs_stream_core::pmtiles::pyramid::{cell_boundary_mercator, for_each_cell_tile_mercator};
    use h3o::{LatLng, Resolution};

    let cell = LatLng::new(-18.0, 180.0).unwrap().to_cell(Resolution::Five);
    let center: LatLng = cell.into();
    let center_merc = MercatorPoint::from_lat_lng(center.lat(), center.lng());
    let (v_merc, v_count) = cell_boundary_mercator(cell);
    let vertices_merc = &v_merc[..v_count];

    let z = 8u8;
    let n = 1u32 << z; // 256 tiles across
    let mut touched_tiles = Vec::new();
    for_each_cell_tile_mercator(center_merc, vertices_merc, z, |tx, ty| {
        touched_tiles.push((tx, ty));
    });

    // Must only touch tiles immediately adjacent to the antimeridian (tx == 0 or tx == 255),
    // never all 256 tiles across the world!
    assert!(
        touched_tiles.len() <= 4,
        "Antimeridian cell should touch at most 4 tiles at z=8, got {}",
        touched_tiles.len()
    );
    assert!(touched_tiles.iter().any(|&(x, _)| x == 0));
    assert!(touched_tiles.iter().any(|&(x, _)| x == n - 1));
    assert_eq!(
        touched_tiles
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len(),
        touched_tiles.len()
    );
    for &(tx, _ty) in &touched_tiles {
        assert!(
            tx == 0 || tx == n - 1,
            "Unexpected tile x={tx} for antimeridian cell at z=8"
        );
    }

    // Verify local MVT coordinates are continuous and not stretched across 256 * 4096 units
    for &(tx, ty) in &touched_tiles {
        let feat =
            MvtFeature::from_mercator(cell.into(), vertices_merc, z, tx, ty, 4096, Vec::new());
        let xs = &feat.polygon_x[..feat.num_points as usize];
        let min_x = *xs.iter().min().unwrap();
        let max_x = *xs.iter().max().unwrap();
        assert!(
            max_x - min_x < 4096,
            "Tile (z={z}, tx={tx}) polygon x span {} should be < 4096",
            max_x - min_x
        );
    }
}

#[test]
fn test_pmtiles_coarse_zoom_parent_aggregates_all_children() {
    use dggs_stream_core::aggregator::accumulator::ContinuousAccumulator;
    use dggs_stream_core::aggregator::categorical::CategoricalAccumulator;
    use dggs_stream_core::aggregator::multi_horizon::{
        MultiCategoricalRecord, MultiContinuousRecord, RecordStreamer,
    };
    use h3o::{CellIndex, LatLng, Resolution};

    struct VecStreamer<R> {
        records: std::vec::IntoIter<R>,
        resolutions: Vec<u8>,
    }

    impl<R> RecordStreamer for VecStreamer<R> {
        type Record = R;
        fn drain_completed_into<F>(
            &mut self,
            max_rows: usize,
            mut consumer: F,
        ) -> dggs_stream_core::error::Result<usize>
        where
            F: FnMut(usize, Self::Record),
        {
            let mut n = 0;
            while n < max_rows.min(2) {
                let Some(rec) = self.records.next() else {
                    break;
                };
                consumer(n, rec);
                n += 1;
            }
            Ok(n)
        }
        fn current_lat_horizon(&self) -> f64 {
            if self.is_finished() {
                f64::NEG_INFINITY
            } else {
                f64::INFINITY
            }
        }
        fn is_finished(&self) -> bool {
            self.records.len() == 0
        }
        fn resolution_u8s(&self) -> &[u8] {
            &self.resolutions
        }
    }

    // Take a Res 5 parent cell and all 7 of its Res 6 children
    let parent = LatLng::new(37.7749, -122.4194)
        .unwrap()
        .to_cell(Resolution::Five);
    let children: Vec<CellIndex> = parent.children(Resolution::Six).collect();
    assert_eq!(children.len(), 7);

    // 1. Continuous: give each child a distinct value (10, 20, ..., 70) with count = 2.0
    // Total count = 14.0, total sum = 560.0, mean = 40.0, min = 10.0, max = 70.0
    let cont_records: Vec<MultiContinuousRecord> = children
        .iter()
        .enumerate()
        .map(|(i, &c)| {
            let val = ((i + 1) * 10) as f64;
            // Two unit-weight pixels per child, so the sample variance has 13 degrees of freedom.
            let mut accumulator = ContinuousAccumulator::new(val);
            accumulator.update(val);
            MultiContinuousRecord {
                resolution: 6,
                cell_id: c.into(),
                accumulator,
            }
        })
        .collect();

    let cont_tmp = NamedTempFile::new().unwrap().into_temp_path();
    let cont_path = cont_tmp.to_str().unwrap().to_string();
    let count = PmtilesTiler::generate_from_continuous_streamer(
        VecStreamer {
            records: cont_records.into_iter(),
            resolutions: vec![6],
        },
        &cont_path,
    )
    .unwrap();
    assert_eq!(count, 7);

    // Read the first tile in the archive (zoom 0, tile_id 0, right at tile_data_offset)
    let mut full = Vec::new();
    File::open(&cont_path)
        .unwrap()
        .read_to_end(&mut full)
        .unwrap();
    let tile_data_offset = u64::from_le_bytes(full[56..64].try_into().unwrap()) as usize;
    let mut gz = GzDecoder::new(&full[tile_data_offset..]);
    let mut mvt_z0 = Vec::new();
    gz.read_to_end(&mut mvt_z0).unwrap();

    let decoded = mvt_decode::decode(&mvt_z0);
    let expected_parent = parent.parent(Resolution::Zero).unwrap();
    assert_eq!(decoded.len(), 1, "one complete parent, without duplicates");
    let feature = &decoded[0];
    assert_eq!(feature.id, u64::from(expected_parent));
    for (key, expected) in [
        ("sum", 560.0),
        ("mean", 40.0),
        ("count", 14.0),
        ("min", 10.0),
        ("max", 70.0),
    ] {
        assert_eq!(feature.properties[key], MvtValue::Double(expected), "{key}");
    }
    let MvtValue::Double(stddev) = feature.properties["stddev"] else {
        panic!("stddev must be a double")
    };
    assert!((stddev - (5600.0_f64 / 13.0).sqrt()).abs() < 1e-10);

    // The header bounds cover the overview parent polygon, so map clients that
    // skip tiles outside them still load every overview tile. `data_bounds` and
    // the header center describe the detail cells only.
    let check_bounds = |archive: &[u8], label: &str| {
        let deg =
            |off: usize| i32::from_le_bytes(archive[off..off + 4].try_into().unwrap()) as f64 / 1e7;
        let header = [deg(102), deg(106), deg(110), deg(114)];
        let within = |b: &[f64], lng: f64, lat: f64| {
            lng >= b[0] - 1e-6 && lng <= b[2] + 1e-6 && lat >= b[1] - 1e-6 && lat <= b[3] + 1e-6
        };
        for v in expected_parent.boundary().iter() {
            assert!(
                within(&header, v.lng(), v.lat()),
                "{label}: overview vertex ({}, {}) outside header bbox {header:?}",
                v.lng(),
                v.lat()
            );
        }
        let data: Vec<f64> =
            serde_json::from_value(archive_metadata(archive)["data_bounds"].clone())
                .expect("data_bounds metadata");
        for c in &children {
            for v in c.boundary().iter() {
                assert!(
                    within(&data, v.lng(), v.lat()),
                    "{label}: detail vertex ({}, {}) outside data_bounds {data:?}",
                    v.lng(),
                    v.lat()
                );
            }
        }
        assert!(
            expected_parent
                .boundary()
                .iter()
                .any(|v| !within(&data, v.lng(), v.lat())),
            "{label}: data_bounds {data:?} must not grow to the overview parent"
        );
        let center = (deg(119), deg(123));
        assert!(
            within(&data, center.0, center.1),
            "{label}: header center {center:?} outside data_bounds {data:?}"
        );
    };
    check_bounds(&full, "continuous");

    // 2. Categorical: child 0 has class 1 (count 1), children 1..7 have class 2 (count 10 each -> 60 total)
    // If only child 0 were used, majority would be 1 and count would be 1.0; merged parent has majority 2 and count 61.0!
    let cat_records: Vec<MultiCategoricalRecord> = children
        .iter()
        .enumerate()
        .map(|(i, &c)| {
            let mut acc = CategoricalAccumulator::new();
            if i == 0 {
                acc.update_weighted(1, 1.0);
            } else {
                acc.update_weighted(2, 10.0);
            }
            MultiCategoricalRecord {
                resolution: 6,
                cell_id: c.into(),
                accumulator: acc,
            }
        })
        .collect();

    let cat_tmp = NamedTempFile::new().unwrap().into_temp_path();
    let cat_path = cat_tmp.to_str().unwrap().to_string();
    PmtilesTiler::generate_from_categorical_streamer(
        VecStreamer {
            records: cat_records.into_iter(),
            resolutions: vec![6],
        },
        &cat_path,
    )
    .unwrap();

    let mut cat_full = Vec::new();
    File::open(&cat_path)
        .unwrap()
        .read_to_end(&mut cat_full)
        .unwrap();
    let cat_tile_offset = u64::from_le_bytes(cat_full[56..64].try_into().unwrap()) as usize;
    let mut cat_gz = GzDecoder::new(&cat_full[cat_tile_offset..]);
    let mut cat_mvt_z0 = Vec::new();
    cat_gz.read_to_end(&mut cat_mvt_z0).unwrap();
    let decoded = mvt_decode::decode(&cat_mvt_z0);
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].id, u64::from(expected_parent));
    let props = &decoded[0].properties;
    assert_eq!(props["count"], MvtValue::Double(61.0));
    assert_eq!(props["majority"], MvtValue::Int(2));
    assert_eq!(props["majority_fraction"], MvtValue::Double(60.0 / 61.0));

    // The categorical tiler shares the overview code: same bounds rules.
    check_bounds(&cat_full, "categorical");
}

#[test]
fn world_tile_encodes_both_antimeridian_pieces_in_one_feature() {
    use dggs_stream_core::pmtiles::pyramid::cell_boundary_mercator;
    for lat in [-18.0, 52.0] {
        let cell = h3o::LatLng::new(lat, 180.0)
            .unwrap()
            .to_cell(h3o::Resolution::Zero);
        let (vertices, count) = cell_boundary_mercator(cell);
        let mut layer = MvtLayer::new("dggs_cells");
        layer.add_cell_mercator(u64::from(cell), &vertices[..count], 0, 0, 0, Vec::new());
        let decoded = mvt_decode::decode(&layer.encode());
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].id, u64::from(cell));
        let rings = &decoded[0].rings;
        assert_eq!(rings.len(), 2);
        assert_eq!(rings[0].len(), count);
        assert_eq!(rings[1].len(), count);
        let crosses = |ring: &Vec<(i32, i32)>, edge: i32| {
            ring.iter().any(|p| p.0 < edge) && ring.iter().any(|p| p.0 > edge)
        };
        assert!(rings.iter().any(|r| crosses(r, 0)));
        assert!(rings.iter().any(|r| crosses(r, 4096)));
        let shift = rings[1][0].0 - rings[0][0].0;
        assert_eq!(shift.abs(), 4096);
        for (a, b) in rings[0].iter().zip(&rings[1]) {
            assert_eq!((b.0 - a.0, b.1 - a.1), (shift, 0));
        }
    }
}

#[test]
fn test_pmtiles_header_bounds_include_cell_vertices_and_antimeridian_center() {
    use dggs_stream_core::pmtiles::tiler::CellFeature;

    // 1. Single cell in SF: header bbox must reflect cell vertex extent (not a zero-area point)
    let sf_cell = 0x85283083fffffffu64; // Res 5 SF
    let sf_tmp = NamedTempFile::new().unwrap().into_temp_path();
    let sf_path = sf_tmp.to_str().unwrap().to_string();
    PmtilesTiler::export_features(
        GridKind::H3,
        [CellFeature::new::<&str>(sf_cell, Vec::new())],
        &sf_path,
    )
    .unwrap();

    let mut header = [0u8; 127];
    File::open(&sf_path)
        .unwrap()
        .read_exact(&mut header)
        .unwrap();
    let min_lon_e7 = i32::from_le_bytes(header[102..106].try_into().unwrap());
    let min_lat_e7 = i32::from_le_bytes(header[106..110].try_into().unwrap());
    let max_lon_e7 = i32::from_le_bytes(header[110..114].try_into().unwrap());
    let max_lat_e7 = i32::from_le_bytes(header[114..118].try_into().unwrap());
    assert!(
        max_lon_e7 > min_lon_e7 && max_lat_e7 > min_lat_e7,
        "Single-cell PMTiles header bbox must have positive width and height: [{min_lon_e7}, {min_lat_e7}, {max_lon_e7}, {max_lat_e7}]"
    );

    // 2. Antimeridian-crossing cells in Fiji: header center_lon must lie near ±180° (Pacific), not 0° (Atlantic)
    let fiji_cell = h3o::LatLng::new(-18.0, 180.0)
        .unwrap()
        .to_cell(h3o::Resolution::Five);
    let fiji_tmp = NamedTempFile::new().unwrap().into_temp_path();
    let fiji_path = fiji_tmp.to_str().unwrap().to_string();
    PmtilesTiler::export_features(
        GridKind::H3,
        [CellFeature::new::<&str>(fiji_cell.into(), Vec::new())],
        &fiji_path,
    )
    .unwrap();

    File::open(&fiji_path)
        .unwrap()
        .read_exact(&mut header)
        .unwrap();
    let fiji_min_lon = i32::from_le_bytes(header[102..106].try_into().unwrap()) as f64 / 1e7;
    let fiji_max_lon = i32::from_le_bytes(header[110..114].try_into().unwrap()) as f64 / 1e7;
    let fiji_center_lon = i32::from_le_bytes(header[119..123].try_into().unwrap()) as f64 / 1e7;
    assert!(
        fiji_min_lon == -180.0 && fiji_max_lon == 180.0,
        "Antimeridian archive bounds must be ordered and cover both pieces, got [{fiji_min_lon}, {fiji_max_lon}]"
    );
    assert!(
        fiji_center_lon.abs() > 179.0,
        "Antimeridian center_lon must be near ±180° in the Pacific, got {fiji_center_lon}"
    );
}

#[test]
fn legacy_world_tile_preserves_both_antimeridian_pieces() {
    for lat in [-18.0, 52.0] {
        let cell = h3o::LatLng::new(lat, 180.0)
            .unwrap()
            .to_cell(h3o::Resolution::Zero);
        let boundary = cell.boundary();
        let mut layer = MvtLayer::new("dggs_cells");
        layer.add_cell(
            cell.into(),
            &boundary,
            -180.0,
            180.0,
            -85.05112878,
            85.05112878,
            Vec::new(),
        );
        let decoded = mvt_decode::decode(&layer.encode());
        assert_eq!(decoded.len(), 1);
        let rings = &decoded[0].rings;
        assert_eq!(rings.len(), 2);
        for edge in [0, 4096] {
            assert!(rings
                .iter()
                .any(|r| r.iter().any(|p| p.0 < edge) && r.iter().any(|p| p.0 > edge)));
        }
        let shift = rings[1][0].0 - rings[0][0].0;
        assert_eq!(shift.abs(), 4096);
        for (a, b) in rings[0].iter().zip(&rings[1]) {
            assert_eq!((b.0 - a.0, b.1 - a.1), (shift, 0));
        }
    }
}

#[test]
fn wrapped_writer_bounds_preserve_center_after_metadata_update() {
    for update_metadata in [false, true] {
        let bbox = [170.0, -25.0, -178.0, -15.0];
        let mut writer = PmtilesWriter::new(0, 0, bbox, "{}".into()).unwrap();
        if update_metadata {
            writer.set_metadata([175.0, -25.0, -177.0, -15.0], "{}".into());
        }
        writer.add_tile(0, 0, 0, b"test").unwrap();
        let tmp = NamedTempFile::new().unwrap().into_temp_path();
        writer.finish(&tmp).unwrap();
        let mut header = [0u8; 127];
        File::open(&tmp).unwrap().read_exact(&mut header).unwrap();
        let coord = |offset| {
            i32::from_le_bytes(header[offset..offset + 4].try_into().unwrap()) as f64 / 1e7
        };
        assert_eq!(coord(102), -180.0);
        assert_eq!(coord(110), 180.0);
        assert_eq!(coord(106), -25.0);
        assert_eq!(coord(114), -15.0);
        assert_eq!(coord(119), if update_metadata { 179.0 } else { 176.0 });
        assert_eq!(coord(123), -20.0);
    }
}

/// Polars, PyArrow and DuckDB write nullable (OPTIONAL) columns by default. The row-group
/// pre-scan used to read them without a definition-level buffer, which fails; the error
/// was swallowed and an empty archive written.
#[test]
fn test_parquet_to_pmtiles_nullable_h3_column() {
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let parquet_path = dir.path().join("nullable.parquet");
    let message_type = "
        message schema {
            OPTIONAL INT64 h3_index;
            OPTIONAL DOUBLE value;
        }
    ";
    let schema = Arc::new(parse_message_type(message_type).unwrap());
    let props = Arc::new(WriterProperties::builder().build());
    let file = File::create(&parquet_path).unwrap();
    let mut writer = SerializedFileWriter::new(file, schema, props).unwrap();
    let mut row_group = writer.next_row_group().unwrap();

    // Three rows: two cells and a null H3 index.
    let def_levels = [1i16, 0, 1];
    let mut col_writer = row_group.next_column().unwrap().unwrap();
    col_writer
        .typed::<parquet::data_type::Int64Type>()
        .write_batch(
            &[0x8828308281fffff, 0x8828308283fffff],
            Some(&def_levels),
            None,
        )
        .unwrap();
    col_writer.close().unwrap();
    let mut col_writer = row_group.next_column().unwrap().unwrap();
    col_writer
        .typed::<parquet::data_type::DoubleType>()
        .write_batch(&[1.5, 2.5, 3.5], Some(&[1, 1, 1]), None)
        .unwrap();
    col_writer.close().unwrap();
    row_group.close().unwrap();
    writer.close().unwrap();

    let pmtiles_path = dir.path().join("nullable.pmtiles");
    let summary =
        PmtilesTiler::process_parquet_to_pmtiles(&parquet_path, &pmtiles_path, None).unwrap();
    assert_eq!(summary.total_features, 3);
    assert_eq!(summary.valid_features, 2);
    assert_eq!(summary.invalid_features_dropped, 1);
    assert!(summary.total_tiles > 0);
}

#[test]
fn s2_parquet_archive_preserves_grid_and_exact_hex_id() {
    use parquet::{
        data_type::Int64Type, file::writer::SerializedFileWriter,
        schema::parser::parse_message_type,
    };

    // A level-30 S2 cell whose low bit is lost by conversion to a JavaScript Number.
    let cell = 0x1000_0000_0000_0001_i64;
    let dir = tempfile::tempdir().unwrap();
    for empty in [true, false] {
        let input = dir.path().join("cells.parquet");
        let output = dir.path().join("cells.pmtiles");
        let schema = parse_message_type("message cells { REQUIRED INT64 s2_index; }").unwrap();
        let mut writer = SerializedFileWriter::new(
            File::create(&input).unwrap(),
            schema.into(),
            Default::default(),
        )
        .unwrap();
        if !empty {
            let mut group = writer.next_row_group().unwrap();
            let mut col = group.next_column().unwrap().unwrap();
            col.typed::<Int64Type>()
                .write_batch(&[cell], None, None)
                .unwrap();
            col.close().unwrap();
            group.close().unwrap();
        }
        writer.close().unwrap();
        let summary = PmtilesTiler::process_parquet_to_pmtiles(&input, &output, None).unwrap();
        assert_eq!(summary.valid_features, usize::from(!empty));
        let metadata = read_pmtiles_metadata(output.to_str().unwrap());
        assert_eq!(metadata["grid"], "s2");
        assert_eq!(metadata["name"], "dggs_stream_pmtiles_export");
        assert!(metadata["description"].as_str().unwrap().contains("s2"));
        if !empty {
            let features = archive_features(&std::fs::read(&output).unwrap());
            assert!(features.iter().any(
                |f| f.properties.get("s2_hex") == Some(&MvtValue::String(format!("{cell:x}")))
            ));
        }
    }
}

/// Every feature in every tile of an archive. PMTiles tile data is a run of gzip
/// members, and concatenated MVT tiles decode as one tile holding all their layers.
pub(crate) fn archive_features(archive: &[u8]) -> Vec<mvt_decode::Feature> {
    let offset = u64::from_le_bytes(archive[56..64].try_into().unwrap()) as usize;
    let len = u64::from_le_bytes(archive[64..72].try_into().unwrap()) as usize;
    let mut tiles = Vec::new();
    flate2::read::MultiGzDecoder::new(&archive[offset..offset + len])
        .read_to_end(&mut tiles)
        .unwrap();
    mvt_decode::decode(&tiles)
}

#[test]
fn raster_tiles_preserve_cell_ids_for_every_grid() {
    use dggs_stream_core::GridKind;

    let dir = tempfile::tempdir().unwrap();
    let tif = dir.path().join("pixel.tif");
    helpers::TestGeoTiffBuilder::new(1, 1)
        .origin(140.0, -40.0)
        .pixel_size(0.001)
        .write_fn::<u8, _, _>(&tif, |_, _| 7)
        .unwrap();
    for grid in GridKind::ALL {
        let cell_id = grid.cell_at(-40.0005, 140.0005, 10).unwrap();
        if grid == GridKind::S2 {
            assert!(cell_id > i64::MAX as u64);
        }
        for categorical in [false, true] {
            let output = dir.path().join("pixel.pmtiles");
            let config = MultiResolutionConfig::single(10)
                .with_grid(grid)
                .with_transfer(TransferMode::AssignCenters);
            let count = if categorical {
                PmtilesTiler::process_categorical_geotiff_to_pmtiles(&tif, &output, config)
            } else {
                PmtilesTiler::process_geotiff_to_pmtiles(&tif, &output, config)
            }
            .unwrap();
            assert_eq!(count, 1);
            let features = archive_features(&std::fs::read(output).unwrap());
            // Lower zooms can contain overview parents with their own IDs.
            let mut native = features
                .iter()
                .filter(|f| f.properties.get("resolution") == Some(&MvtValue::UInt(10)))
                .peekable();
            assert!(native.peek().is_some(), "{grid}, categorical={categorical}");
            for feature in native {
                assert_eq!(feature.id, cell_id);
                assert_eq!(
                    feature.properties[grid.index_column_name()],
                    MvtValue::UInt(cell_id)
                );
                assert_eq!(
                    feature.properties[grid.hex_column_name()],
                    MvtValue::String(format!("{cell_id:x}"))
                );
            }
        }
    }
}

// Regression: the exporter's default `h3_hex` property was written with a leading
// NUL and its last digit dropped, because the hex digits sat right-aligned in a
// buffer that is read from the front.
#[test]
fn test_export_writes_full_h3_hex_property() {
    use dggs_stream_core::pmtiles::{CellFeature, ExternalFeatureExport};

    let cells: Vec<u64> = [(37.7749, -122.4194), (-33.86, 151.21)]
        .into_iter()
        .flat_map(|(lat, lng)| {
            let ll = h3o::LatLng::new(lat, lng).unwrap();
            [h3o::Resolution::Two, h3o::Resolution::Eight].map(|r| u64::from(ll.to_cell(r)))
        })
        .collect();

    let mut exporter = ExternalFeatureExport::new(1 << 20, None);
    for &cell in &cells {
        exporter
            .push(CellFeature::new(
                cell,
                vec![("mean", MvtValue::Double(1.0))],
            ))
            .unwrap();
    }
    let mut archive = Vec::new();
    exporter.finish_into(&mut archive).unwrap();

    let features = archive_features(&archive);
    for &cell in &cells {
        let expected = format!("{cell:x}");
        let hexes: Vec<_> = features
            .iter()
            .filter(|f| f.properties.get("h3_index") == Some(&MvtValue::UInt(cell)))
            .map(|f| f.properties.get("h3_hex").cloned())
            .collect();
        assert!(
            !hexes.is_empty(),
            "cell {expected} missing from the archive"
        );
        for hex in hexes {
            assert_eq!(
                hex,
                Some(MvtValue::String(expected.clone())),
                "cell {expected}"
            );
        }
    }
}

/// Root directory limit of PMTiles v3: the 16 KiB initial fetch minus the header.
const MAX_ROOT_DIR_BYTES: usize = 16_384 - 127;

#[test]
fn public_feature_export_uses_the_selected_grid() {
    use dggs_stream_core::{grid::GridKind, pmtiles::CellFeature};

    for grid in GridKind::ALL {
        let cell = grid.cell_at(37.7749, -122.4194, 6).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cells.pmtiles");
        let summary =
            PmtilesTiler::export_features(grid, [CellFeature::new::<&str>(cell, vec![])], &path)
                .unwrap();
        assert_eq!(summary.valid_features, 1, "{grid}");
        assert_eq!(
            read_pmtiles_metadata(path.to_str().unwrap())["grid"],
            grid.as_str()
        );
        let features = archive_features(&std::fs::read(path).unwrap());
        assert!(!features.is_empty(), "{grid}");
        for feature in features {
            assert_eq!(
                feature.properties[grid.hex_column_name()],
                MvtValue::String(format!("{cell:x}")),
                "{grid}"
            );
        }
    }
}

/// Directory entries with irregular tile-ID gaps and lengths, so varint
/// compression cannot shrink the directories to a trivial size.
fn irregular_entries(count: usize) -> Vec<dggs_stream_core::pmtiles::writer::Entry> {
    let mut entries = Vec::with_capacity(count);
    let mut state = 0x9e3779b97f4a7c15u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let (mut tile_id, mut offset) = (0u64, 0u64);
    for _ in 0..count {
        tile_id += 1 + next() % 17;
        let length = 1 + (next() % 4096) as u32;
        entries.push(dggs_stream_core::pmtiles::writer::Entry {
            tile_id,
            offset,
            length,
            run_length: 1,
        });
        offset += length as u64;
    }
    entries
}

#[test]
fn test_pmtiles_small_archive_uses_root_only_directory() {
    use dggs_stream_core::pmtiles::writer::build_directories;
    let (root, leaves) = build_directories(&irregular_entries(100), MAX_ROOT_DIR_BYTES).unwrap();
    assert!(!root.is_empty());
    assert!(leaves.is_empty());
}

/// The root of leaf pointers used to go unchecked once leaves were in use;
/// leaves now grow until the root fits. A limit one byte below the default
/// leaf layout's root forces the growth path without a 30-million-tile archive.
#[test]
fn test_pmtiles_leaf_size_grows_until_root_fits() {
    use dggs_stream_core::pmtiles::writer::{build_directories, build_leaf_directories};
    let entries = irregular_entries(200_000);
    let (default_root, _) = build_leaf_directories(&entries, 4096).unwrap();
    let (root, leaves) = build_directories(&entries, default_root.len() - 1).unwrap();
    assert!(root.len() < default_root.len());
    assert!(!leaves.is_empty());
}

#[test]
fn test_pmtiles_impossible_root_limit_is_an_error() {
    use dggs_stream_core::pmtiles::writer::build_directories;
    let err = build_directories(&irregular_entries(5_000), 1).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
}

/// Gzip-decoded JSON metadata of a PMTiles v3 archive.
fn read_pmtiles_metadata(path: &str) -> serde_json::Value {
    let mut bytes = Vec::new();
    File::open(path).unwrap().read_to_end(&mut bytes).unwrap();
    let offset = u64::from_le_bytes(bytes[24..32].try_into().unwrap()) as usize;
    let len = u64::from_le_bytes(bytes[32..40].try_into().unwrap()) as usize;
    let mut json = String::new();
    GzDecoder::new(&bytes[offset..offset + len])
        .read_to_string(&mut json)
        .unwrap();
    serde_json::from_str(&json).unwrap()
}

#[test]
fn s2_detail_and_overview_layers_match_archive_metadata() {
    use dggs_stream_core::grid::GridKind;

    let tif = NamedTempFile::new().unwrap();
    create_temp_geotiff(tif.path(), 8, 8, tiff::tags::CompressionMethod::None).unwrap();
    let output = NamedTempFile::new().unwrap().into_temp_path();
    let resolution = 12;
    PmtilesTiler::process_geotiff_to_pmtiles(
        tif.path(),
        &output,
        MultiResolutionConfig::new(vec![resolution]).with_grid(GridKind::S2),
    )
    .unwrap();
    let metadata = read_pmtiles_metadata(output.to_str().unwrap());
    assert_eq!(metadata["grid"], "s2");
    let layer = metadata["vector_layers"][0]["id"].as_str().unwrap();
    assert_eq!(layer, "dggs_cells");

    let archive = std::fs::read(&output).unwrap();
    let (mut detail, mut overview) = (false, false);
    for feature in archive_features(&archive) {
        assert_eq!(feature.layer_name, layer);
        let MvtValue::UInt(res) = feature.properties["resolution"] else {
            panic!("expected unsigned cell resolution");
        };
        detail |= res == u64::from(resolution);
        overview |= res < u64::from(resolution);
    }
    assert!(
        detail && overview,
        "expected both S2 detail and overview features"
    );
}

/// A pole cell spans every longitude, so at fine zooms it would be enumerated
/// into every tile column. Tiling skips it there and reports each skipped
/// `(cell, zoom)` pair, overview parents included, in the archive metadata.
#[test]
fn test_polar_cells_over_tile_cap_reported_in_metadata() {
    let tiff_tmp = NamedTempFile::new().unwrap();
    // Four rows within 0.00004° of the north pole: every pixel falls in the
    // resolution-12 pole cell (edge about 0.00008°).
    helpers::TestGeoTiffBuilder::new(4, 4)
        .origin(-2.0, 90.0)
        .pixel_size_xy(1.0, 0.00001)
        .write_gray8_fn(tiff_tmp.path(), |_, _| 7)
        .unwrap();
    let pmtiles_tmp = NamedTempFile::new().unwrap().into_temp_path();
    let pmtiles_path = pmtiles_tmp.to_str().unwrap();

    let total = PmtilesTiler::process_geotiff_to_pmtiles(
        tiff_tmp.path(),
        pmtiles_path,
        MultiResolutionConfig::new(vec![12]),
    )
    .unwrap();
    assert_eq!(total, 1, "all pixels fall in the pole cell");

    // The pole cell's tile range is one row of 2^z columns. Skipped: the
    // resolution-12 cell at zooms 18 and 19, and its resolution-11 overview
    // parent at zoom 17. The resolution-10 parent at zoom 16 covers exactly
    // 65,536 tiles, which is within the cap.
    let metadata = read_pmtiles_metadata(pmtiles_path);
    assert_eq!(metadata["cells_over_tile_cap"], 3, "{metadata}");
}

/// Archives without pole cells carry no skip count.
#[test]
fn test_tile_cap_metadata_absent_without_polar_cells() {
    let tiff_tmp = NamedTempFile::new().unwrap();
    create_temp_geotiff(tiff_tmp.path(), 32, 32, tiff::tags::CompressionMethod::None).unwrap();
    let pmtiles_tmp = NamedTempFile::new().unwrap().into_temp_path();
    let pmtiles_path = pmtiles_tmp.to_str().unwrap();
    PmtilesTiler::process_geotiff_to_pmtiles(
        tiff_tmp.path(),
        pmtiles_path,
        MultiResolutionConfig::new(vec![9]),
    )
    .unwrap();
    let metadata = read_pmtiles_metadata(pmtiles_path);
    assert!(metadata.get("cells_over_tile_cap").is_none(), "{metadata}");
}

/// Tiles per zoom in a PMTiles archive whose entries all sit in the root directory.
fn tiles_per_zoom(archive: &[u8]) -> std::collections::BTreeMap<u8, usize> {
    use dggs_stream_core::pmtiles::writer::tile_id_to_zxy;
    let field = |at: usize| u64::from_le_bytes(archive[at..at + 8].try_into().unwrap()) as usize;
    let (offset, len) = (field(8), field(16));
    let mut dir = Vec::new();
    GzDecoder::new(&archive[offset..offset + len])
        .read_to_end(&mut dir)
        .unwrap();
    let mut pos = 0;
    let mut varint = || {
        let (mut value, mut shift) = (0u64, 0);
        loop {
            let byte = dir[pos];
            pos += 1;
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return value;
            }
            shift += 7;
        }
    };
    let n = varint() as usize;
    let mut ids = Vec::with_capacity(n);
    let mut id = 0;
    for _ in 0..n {
        id += varint();
        ids.push(id);
    }
    let mut zooms = std::collections::BTreeMap::new();
    for id in ids {
        let run = varint();
        assert!(
            run > 0,
            "a leaf directory: the archive is larger than expected"
        );
        for i in 0..run {
            *zooms.entry(tile_id_to_zxy(id + i).0).or_insert(0) += 1;
        }
    }
    zooms
}

#[test]
fn preindexed_export_fills_every_zoom_between_resolutions() {
    use dggs_stream_core::pmtiles::mvt::MvtValue;
    use dggs_stream_core::pmtiles::tiler::CellFeature;
    use dggs_stream_core::pmtiles::ExternalFeatureExport;

    // One cell at each of resolutions 0..=5, all ancestors of one res-8 cell.
    let leaf = h3o::CellIndex::try_from(0x8828308281fffff_u64).unwrap();
    let chain = |resolutions: std::ops::RangeInclusive<u8>| {
        resolutions
            .map(|r| {
                let res = h3o::Resolution::try_from(r).unwrap();
                CellFeature::new(
                    u64::from(leaf.parent(res).unwrap()),
                    vec![("r", MvtValue::UInt(u64::from(r)))],
                )
            })
            .collect::<Vec<_>>()
    };

    let mut exporter = ExternalFeatureExport::new(1 << 20, None);
    for f in chain(0..=5) {
        exporter.push(f).unwrap();
    }
    let mut archive = Vec::new();
    let summary = exporter.finish_into(&mut archive).unwrap();
    assert_eq!((summary.min_zoom, summary.max_zoom), (0, 9));
    let zooms = tiles_per_zoom(&archive);
    assert_eq!(
        zooms.keys().copied().collect::<Vec<_>>(),
        (0..=9).collect::<Vec<_>>(),
        "every zoom of the bands holds a tile: {zooms:?}"
    );
    assert_eq!(zooms.values().sum::<usize>(), summary.total_tiles);

    // Zoom limits clip the bands: nothing outside 7..=8, and both zooms filled.
    let mut clipped = ExternalFeatureExport::new(1 << 20, None).with_zoom_limits(Some(7), Some(8));
    for f in chain(3..=5) {
        clipped.push(f).unwrap();
    }
    let mut archive = Vec::new();
    let summary = clipped.finish_into(&mut archive).unwrap();
    assert_eq!((summary.min_zoom, summary.max_zoom), (7, 8));
    let zooms = tiles_per_zoom(&archive);
    assert_eq!(zooms.keys().copied().collect::<Vec<_>>(), vec![7, 8]);
}

#[test]
fn parquet_zoom_bands_span_row_groups_with_32_bit_indexes() {
    use dggs_stream_core::grid::healpix_encode;
    use parquet::data_type::Int32Type;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let parquet_path = dir.path().join("cells.parquet");
    let pmtiles_path = dir.path().join("cells.pmtiles");

    for (annotation, coarse, fine) in [("", 2, 5), (" (UINT_32)", 12, 14)] {
        let schema = Arc::new(
            parse_message_type(&format!(
                "message schema {{ REQUIRED INT32 healpix_index{annotation}; }}"
            ))
            .unwrap(),
        );
        let mut writer = SerializedFileWriter::new(
            File::create(&parquet_path).unwrap(),
            schema,
            Default::default(),
        )
        .unwrap();

        for depth in [fine, coarse] {
            // Equatorial base pixel 6. At depth 14 this exercises the sign bit
            // of the physical INT32 backing the unsigned Parquet column.
            let cell = healpix_encode(depth, 6 << (2 * depth));
            let mut row_group = writer.next_row_group().unwrap();
            let mut column = row_group.next_column().unwrap().unwrap();
            column
                .typed::<Int32Type>()
                .write_batch(&[cell as i32], None, None)
                .unwrap();
            column.close().unwrap();
            row_group.close().unwrap();
        }
        writer.close().unwrap();

        let summary =
            PmtilesTiler::process_parquet_to_pmtiles(&parquet_path, &pmtiles_path, None).unwrap();
        assert_eq!(summary.total_features, 2);
        assert_eq!(summary.valid_features, 2);
        assert_eq!((summary.min_zoom, summary.max_zoom), (coarse, fine));
        let zooms = tiles_per_zoom(&std::fs::read(&pmtiles_path).unwrap());
        assert_eq!(
            zooms.keys().copied().collect::<Vec<_>>(),
            (coarse..=fine).collect::<Vec<_>>()
        );
    }
}

#[test]
fn preindexed_export_reports_capped_cells_in_sparse_bands() {
    use dggs_stream_core::pmtiles::{CellFeature, ExternalFeatureExport};

    let point = h3o::LatLng::new(0.0, 0.0).unwrap();
    let mut exporter =
        ExternalFeatureExport::new(1 << 20, None).with_zoom_limits(Some(22), Some(23));
    for res in [h3o::Resolution::Zero, h3o::Resolution::Fifteen] {
        exporter
            .push(CellFeature::new(
                point.to_cell(res).into(),
                Vec::<(&str, MvtValue)>::new(),
            ))
            .unwrap();
    }
    let path = NamedTempFile::new().unwrap().into_temp_path();
    let summary = exporter.finish(&path).unwrap();
    assert_eq!(summary.capped_cells, 1);
    let metadata = read_pmtiles_metadata(path.to_str().unwrap());
    assert_eq!(metadata["cells_over_tile_cap"], 1);
}

/// A raster across the antimeridian: `data_bounds` wraps (`west > east`) around the
/// cells' few hundredths of a degree on either side of 180°, rather than spanning the
/// globe, and the header center lies on the data, at the zoom of its cells (#373).
#[test]
fn data_bounds_wrap_across_the_antimeridian() {
    let (origin_lon, origin_lat, pixel, size) = (179.95, -16.70, 0.0004, 256u32);
    let (_tiff, tiff_path) = helpers::TestGeoTiffBuilder::new(size, size)
        .origin(origin_lon, origin_lat)
        .pixel_size(pixel)
        .create_f32_tempfile(|col, row| (row + col) as f32);
    let pmtiles_tmp = NamedTempFile::new().unwrap().into_temp_path();
    let config = MultiResolutionConfig::new(vec![7, 8, 9]);
    let total = PmtilesTiler::process_geotiff_to_pmtiles(&tiff_path, &pmtiles_tmp, config).unwrap();
    assert!(total > 0);

    let bytes = std::fs::read(&pmtiles_tmp).unwrap();
    let e7 = |at: usize| f64::from(i32::from_le_bytes(bytes[at..at + 4].try_into().unwrap())) / 1e7;
    let meta = archive_metadata(&bytes);
    let data: Vec<f64> = serde_json::from_value(meta["data_bounds"].clone()).unwrap();
    let east_edge = origin_lon + pixel * f64::from(size) - 360.0;
    assert!(data[0] > data[2], "data_bounds {data:?} must wrap");
    assert!((data[0] - origin_lon).abs() < 0.05, "west edge of {data:?}");
    assert!((data[2] - east_edge).abs() < 0.05, "east edge of {data:?}");
    let (center_lon, center_lat) = (e7(119), e7(123));
    assert!(center_lon.abs() > 179.9, "header center lon {center_lon}");
    let mid_lat = origin_lat - pixel * f64::from(size) / 2.0;
    assert!(
        (center_lat - mid_lat).abs() < 0.05,
        "header center lat {center_lat}"
    );
    let first_res7_zoom = meta["resolution_stats"]["7"]["zooms"][0].as_u64().unwrap();
    assert_eq!(u64::from(bytes[118]), first_res7_zoom, "header center zoom");
}

/// `data_bounds` and the header center describe the requested-resolution cells:
/// the viewer fits its camera to them, so a small archive opens at the data
/// rather than at the continent-sized coarse overview parents of the low zooms
/// (a res-0 parent spans tens of degrees). The header bounds still cover those
/// parents, so clients that skip tiles outside the bounds load every overview tile.
#[test]
fn data_bounds_and_center_follow_requested_cells_not_overview_parents() {
    // About 0.1 x 0.1 degrees near San Francisco.
    let (origin_lon, origin_lat, pixel, size) = (-122.45, 37.80, 0.0004, 256u32);
    let (_tiff, tiff_path) = helpers::TestGeoTiffBuilder::new(size, size)
        .origin(origin_lon, origin_lat)
        .pixel_size(pixel)
        .create_f32_tempfile(|col, row| (row * size + col) as f32);
    let footprint = [
        origin_lon,
        origin_lat - pixel * f64::from(size),
        origin_lon + pixel * f64::from(size),
        origin_lat,
    ];

    let pmtiles_tmp = NamedTempFile::new().unwrap().into_temp_path();
    let config = MultiResolutionConfig::new(vec![7, 8, 9]);
    let total = PmtilesTiler::process_geotiff_to_pmtiles(&tiff_path, &pmtiles_tmp, config).unwrap();
    assert!(total > 0);

    let bytes = std::fs::read(&pmtiles_tmp).unwrap();
    let e7 = |at: usize| f64::from(i32::from_le_bytes(bytes[at..at + 4].try_into().unwrap())) / 1e7;
    let header = [e7(102), e7(106), e7(110), e7(114)];
    let center = (e7(119), e7(123));
    let meta = archive_metadata(&bytes);
    let data: Vec<f64> = serde_json::from_value(meta["data_bounds"].clone()).unwrap();

    // Edge cells overhang the footprint by at most about one res-7 cell
    // (~2.8 km across, ~0.032 degrees of longitude here).
    let margin = 0.05;
    for (i, (&b, &f)) in data.iter().zip(&footprint).enumerate() {
        assert!(
            (b - f).abs() < margin,
            "data_bounds {data:?} must lie within {margin} deg of the raster footprint \
             {footprint:?} (edge {i})"
        );
    }
    let mid = (
        (footprint[0] + footprint[2]) / 2.0,
        (footprint[1] + footprint[3]) / 2.0,
    );
    assert!(
        (center.0 - mid.0).abs() < margin && (center.1 - mid.1).abs() < margin,
        "header center {center:?} must lie near the footprint's middle {mid:?}"
    );
    // The header opens at the coarsest zoom holding res-7 cells themselves, not
    // the middle of the zoom range, whose low half holds overview parents.
    let first_res7_zoom = meta["resolution_stats"]["7"]["zooms"][0].as_u64().unwrap();
    assert_eq!(u64::from(bytes[118]), first_res7_zoom, "header center zoom");
    assert!(bytes[118] > (bytes[100] + bytes[101]) / 2);
    // The header bounds hold the res-0 overview parent, tens of degrees wide.
    assert!(
        header[0] < data[0] && header[1] < data[1] && header[2] > data[2] && header[3] > data[3],
        "header bounds {header:?} must contain data_bounds {data:?}"
    );
    assert!(
        header[2] - header[0] > 10.0,
        "header bounds {header:?} must cover the overview parents"
    );
    // The low-zoom overviews are still written.
    assert_eq!(bytes[100], 0, "min zoom keeps the overview zooms");

    // `resolution_stats.zooms` lists only the zooms that hold that resolution's
    // own cells, not the overview zooms below it.
    let zooms = |res: &str| meta["resolution_stats"][res]["zooms"].clone();
    assert_eq!(zooms("7"), serde_json::json!([11, 12]));
    assert_eq!(zooms("8"), serde_json::json!([13]));
    assert_eq!(zooms("9"), serde_json::json!([14]));
}

/// The gzipped JSON metadata of a PMTiles v3 archive.
pub(crate) fn archive_metadata(archive: &[u8]) -> serde_json::Value {
    let off = u64::from_le_bytes(archive[24..32].try_into().unwrap()) as usize;
    let len = u64::from_le_bytes(archive[32..40].try_into().unwrap()) as usize;
    let mut json = String::new();
    GzDecoder::new(&archive[off..off + len])
        .read_to_string(&mut json)
        .unwrap();
    serde_json::from_str(&json).unwrap()
}

#[test]
fn raster_exports_fill_every_zoom_between_resolutions() {
    for (grid, resolutions, pixel_size, max_zoom, served) in [
        // Resolution 5 starts at zoom 8 and stretches up to 8's, below zoom 13.
        (
            GridKind::H3,
            vec![5, 8],
            0.0016,
            13,
            [("5", vec![8, 9, 10, 11, 12]), ("8", vec![13])],
        ),
        // Without a gap the bands are the standard ones.
        (
            GridKind::H3,
            vec![6, 7],
            0.0016,
            12,
            [("6", vec![10]), ("7", vec![11, 12])],
        ),
        (
            GridKind::S2,
            vec![9, 12],
            0.0016,
            12,
            [("9", vec![9, 10, 11]), ("12", vec![12])],
        ),
        // Zoom 24 is the last one, and its tiles hold no cells finer than level 24.
        (
            GridKind::S2,
            vec![23, 25],
            0.000_001,
            24,
            [("23", vec![23, 24]), ("25", vec![])],
        ),
    ] {
        let (_tiff, tiff_path) = helpers::TestGeoTiffBuilder::new(64, 64)
            .origin(-122.45, 37.80)
            .pixel_size(pixel_size)
            .create_f32_tempfile(|col, row| (row * 64 + col) as f32);
        for categorical in [false, true] {
            let out = NamedTempFile::new().unwrap().into_temp_path();
            let mut config = MultiResolutionConfig::new(resolutions.clone());
            config.grid = grid;
            if categorical {
                PmtilesTiler::process_categorical_geotiff_to_pmtiles(&tiff_path, &out, config)
            } else {
                PmtilesTiler::process_geotiff_to_pmtiles(&tiff_path, &out, config)
            }
            .unwrap();
            let archive = std::fs::read(&out).unwrap();
            assert_eq!((archive[100], archive[101]), (0, max_zoom), "{grid}");
            assert_eq!(
                tiles_per_zoom(&archive).into_keys().collect::<Vec<_>>(),
                (0..=max_zoom).collect::<Vec<_>>(),
                "{grid} {resolutions:?}: every zoom holds a tile"
            );
            let meta = archive_metadata(&archive);
            for (res, zooms) in &served {
                assert_eq!(
                    meta["resolution_stats"][res]["zooms"],
                    serde_json::json!(zooms),
                    "{grid} {res}"
                );
            }
        }
    }
}

#[test]
fn resolution_stats_average_only_cells_with_data() {
    use dggs_stream_core::aggregator::NodataPolicy;

    // The western half is 10 or 30 by row, the eastern half NoData.
    let (_tiff, tiff_path) = helpers::TestGeoTiffBuilder::new(64, 64)
        .origin(-122.45, 37.80)
        .pixel_size(0.0016)
        .create_f32_tempfile(|col, row| match (col < 32, row % 2) {
            (false, _) => -9999.0,
            (true, 0) => 10.0,
            (true, _) => 30.0,
        });
    for categorical in [false, true] {
        let stats = |policy| {
            let out = NamedTempFile::new().unwrap().into_temp_path();
            let mut config = MultiResolutionConfig::single(7);
            config.nodata_policy = policy;
            config.custom_nodata = Some(-9999.0);
            if categorical {
                PmtilesTiler::process_categorical_geotiff_to_pmtiles(&tiff_path, &out, config)
            } else {
                PmtilesTiler::process_geotiff_to_pmtiles(&tiff_path, &out, config)
            }
            .unwrap();
            archive_metadata(&std::fs::read(&out).unwrap())["resolution_stats"]["7"].clone()
        };
        let (omit, emit) = (stats(NodataPolicy::Omit), stats(NodataPolicy::Emit));
        let cells = |s: &serde_json::Value| s["cell_count"].as_u64().unwrap();
        assert!(cells(&emit) > cells(&omit), "the fixture has empty cells");
        let close = |key: &str, field: &str| {
            let at = |s: &serde_json::Value| s[key][field].as_f64().unwrap();
            assert!(
                (at(&emit) - at(&omit)).abs() < 1e-9 * at(&omit).abs().max(1.0),
                "{key}.{field}: {} with empty cells, {} without",
                at(&emit),
                at(&omit)
            );
        };
        if categorical {
            assert!(omit["avg_purity"].as_f64().unwrap() > 0.0);
            assert_eq!(
                (emit["avg_purity"].as_f64(), emit["entropy"]["avg"].as_f64()),
                (omit["avg_purity"].as_f64(), omit["entropy"]["avg"].as_f64())
            );
        } else {
            for key in ["mean", "stddev"] {
                for field in ["min", "max", "avg"] {
                    close(key, field);
                }
            }
        }
    }
}

#[test]
fn unknown_raster_tile_properties_are_errors() {
    for (names, categorical, ok) in [
        ("mean,count", false, true),
        (" Mean , COUNT ", false, true),
        ("majority,entropy", true, true),
        // One list may serve both kinds, but must give these tiles something.
        ("mean,majority", false, true),
        ("mean,majority", true, true),
        ("mean", true, false),
        ("entropy", false, false),
        ("mean,typo", false, false),
        ("typo", true, false),
    ] {
        let filter = PropertyFilter::for_raster(Some(names), categorical);
        assert_eq!(filter.is_ok(), ok, "{names:?}, categorical: {categorical}");
        if let Err(e) = filter {
            assert!(e.to_string().contains("expected some of"), "{e}");
        }
    }
    assert!(!PropertyFilter::for_raster(None, false).unwrap().is_custom);

    // The export itself refuses them, and writes nothing.
    let (_tiff, tiff_path) =
        helpers::TestGeoTiffBuilder::new(8, 8).create_f32_tempfile(|col, _| col as f32);
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.pmtiles");
    let mut config = MultiResolutionConfig::single(5);
    config.properties = Some("mean,typo".into());
    let err = PmtilesTiler::process_geotiff_to_pmtiles(&tiff_path, &out, config).unwrap_err();
    assert!(err.to_string().contains("typo"), "{err}");
    assert!(!out.exists());
}
