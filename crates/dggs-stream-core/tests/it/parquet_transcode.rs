//! Parquet to PMTiles: every column keeps its own name and value, and a file whose cells
//! cannot be read is an error rather than an archive with cells missing.

use std::collections::HashMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dggs_stream_core::pmtiles::mvt::MvtValue;
use dggs_stream_core::pmtiles::tiler::PmtilesTiler;
use dggs_stream_core::pmtiles::PmtilesExportSummary;
use parquet::basic::Compression;
use parquet::data_type::{
    BoolType, ByteArray, ByteArrayType, DoubleType, FixedLenByteArray, FixedLenByteArrayType,
    Int32Type, Int64Type, Int96, Int96Type,
};
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;

use crate::pmtiles::{archive_features, archive_metadata};

/// Three neighbouring resolution-8 cells.
const CELLS: [i64; 3] = [
    0x0882_8308_281f_ffff,
    0x0882_8308_283f_ffff,
    0x0882_8308_285f_ffff,
];

/// The leaf values of one column. Definition levels are full, so every value is present.
enum Leaf {
    I32(Vec<i32>),
    I64(Vec<i64>),
    F64(Vec<f64>),
    Bool(Vec<bool>),
    Bytes(Vec<ByteArray>),
    Fixed(Vec<Vec<u8>>),
    /// Nanoseconds of the day and Julian day; `None` is a null.
    Int96(Vec<Option<(u64, u32)>>),
    /// A nullable column without a single value.
    Nulls(usize),
    /// One list element per row.
    List(Vec<i64>),
}

/// Write `row_groups` copies of `leaves` under `fields`.
fn write_parquet(path: &Path, fields: &str, leaves: &[Leaf], row_groups: usize) {
    let schema = parse_message_type(&format!("message schema {{ {fields} }}")).unwrap();
    let properties = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_dictionary_enabled(false)
        .build();
    let mut writer = SerializedFileWriter::new(
        File::create(path).unwrap(),
        schema.into(),
        Arc::new(properties),
    )
    .unwrap();
    for _ in 0..row_groups {
        let mut group = writer.next_row_group().unwrap();
        for leaf in leaves {
            let mut column = group.next_column().unwrap().unwrap();
            match leaf {
                Leaf::I32(v) => column.typed::<Int32Type>().write_batch(v, None, None),
                Leaf::I64(v) => column.typed::<Int64Type>().write_batch(v, None, None),
                Leaf::F64(v) => column.typed::<DoubleType>().write_batch(v, None, None),
                Leaf::Bool(v) => column.typed::<BoolType>().write_batch(v, None, None),
                Leaf::Bytes(v) => column.typed::<ByteArrayType>().write_batch(v, None, None),
                Leaf::Fixed(v) => {
                    let v: Vec<FixedLenByteArray> = v
                        .iter()
                        .map(|b| ByteArray::from(b.clone()).into())
                        .collect();
                    column
                        .typed::<FixedLenByteArrayType>()
                        .write_batch(&v, None, None)
                }
                Leaf::Int96(v) => {
                    let levels: Vec<i16> = v.iter().map(|t| i16::from(t.is_some())).collect();
                    let v: Vec<Int96> = v
                        .iter()
                        .flatten()
                        .map(|&(ns, day)| vec![ns as u32, (ns >> 32) as u32, day].into())
                        .collect();
                    column
                        .typed::<Int96Type>()
                        .write_batch(&v, Some(&levels), None)
                }
                Leaf::Nulls(n) => {
                    column
                        .typed::<Int64Type>()
                        .write_batch(&[], Some(&vec![0; *n]), None)
                }
                Leaf::List(v) => column.typed::<Int64Type>().write_batch(
                    v,
                    Some(&vec![1; v.len()]),
                    Some(&vec![0; v.len()]),
                ),
            }
            .unwrap();
            column.close().unwrap();
        }
        group.close().unwrap();
    }
    writer.close().unwrap();
}

struct Archive {
    summary: PmtilesExportSummary,
    cells: HashMap<u64, HashMap<String, MvtValue>>,
    metadata: serde_json::Value,
}

fn transcode(input: &Path) -> Result<Archive, String> {
    let output: PathBuf = input.with_extension("pmtiles");
    let summary = PmtilesTiler::process_parquet_to_pmtiles(input, &output, None).map_err(|e| {
        assert!(!output.exists(), "a failed transcode must leave no archive");
        e.to_string()
    })?;
    let archive = std::fs::read(&output).unwrap();
    let cells = archive_features(&archive)
        .into_iter()
        .map(|f| match f.properties["h3_index"] {
            MvtValue::UInt(cell) => (cell, f.properties),
            ref other => panic!("h3_index is {other:?}"),
        })
        .collect();
    Ok(Archive {
        summary,
        cells,
        metadata: archive_metadata(&archive),
    })
}

fn text(value: &str) -> MvtValue {
    MvtValue::String(value.into())
}

#[test]
fn nested_columns_do_not_shift_the_columns_after_them() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("nested.parquet");
    let bbox = "REQUIRED GROUP bbox { REQUIRED DOUBLE h3_index; REQUIRED DOUBLE ymin; }";
    let tags = "REQUIRED GROUP tags (LIST) { REPEATED GROUP list { REQUIRED INT64 element; } }";
    let cell = "REQUIRED INT64 h3_index;";
    let pop = "REQUIRED INT64 pop;";
    let temp = "REQUIRED DOUBLE temp;";
    let leaf_bbox = || [Leaf::F64(vec![1.0; 3]), Leaf::F64(vec![2.0; 3])];
    let leaf_cell = || Leaf::I64(CELLS.to_vec());
    let leaf_pop = || Leaf::I64(vec![10, 20, 30]);
    let leaf_temp = || Leaf::F64(vec![0.5, 1.5, 2.5]);
    let leaf_tags = || Leaf::List(vec![7, 8, 9]);

    // The struct after the cell column, before it, and a list between the properties. The
    // struct has a member named like the cell column, which must not be taken for it.
    let [b0, b1] = leaf_bbox();
    let [b2, b3] = leaf_bbox();
    for (fields, leaves) in [
        (
            format!("{cell} {bbox} {pop} {tags} {temp}"),
            vec![leaf_cell(), b0, b1, leaf_pop(), leaf_tags(), leaf_temp()],
        ),
        (
            format!("{bbox} {tags} {pop} {cell} {temp}"),
            vec![b2, b3, leaf_tags(), leaf_pop(), leaf_cell(), leaf_temp()],
        ),
    ] {
        write_parquet(&input, &fields, &leaves, 1);
        let archive = transcode(&input).unwrap();
        assert_eq!(archive.summary.valid_features, 3, "{fields}");
        assert_eq!(archive.summary.omitted_columns.len(), 2);
        for (i, &cell) in CELLS.iter().enumerate() {
            let properties = &archive.cells[&(cell as u64)];
            assert_eq!(properties["pop"], MvtValue::Int(10 * (i as i64 + 1)));
            assert_eq!(properties["temp"], MvtValue::Double(i as f64 + 0.5));
            assert_eq!(properties.len(), 5, "{properties:?}");
        }
        // The metadata lists what the tiles hold, and names what they do not.
        let listed = archive.metadata["vector_layers"][0]["fields"]
            .as_object()
            .unwrap();
        assert_eq!(listed.len(), 5, "{listed:?}");
        let omitted = archive.metadata["omitted_columns"].as_array().unwrap();
        assert!(omitted.contains(&"bbox".into()) && omitted.contains(&"tags".into()));
    }
}

#[test]
fn decimal_time_and_half_float_columns_reach_the_tiles() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("types.parquet");
    write_parquet(
        &input,
        "REQUIRED INT64 h3_index;
         REQUIRED INT32 price (DECIMAL(9,2));
         REQUIRED FIXED_LEN_BYTE_ARRAY(2) half (FLOAT16);
         REQUIRED INT32 day (DATE);
         REQUIRED INT64 utc (TIMESTAMP(MILLIS,true));
         REQUIRED INT64 local (TIMESTAMP(MICROS,false));
         REQUIRED INT64 nanos (TIMESTAMP(NANOS,true));
         REQUIRED INT32 clock (TIME(MILLIS,true));
         REQUIRED BOOLEAN flag;
         REQUIRED BYTE_ARRAY name (UTF8);
         REQUIRED BYTE_ARRAY raw;
         REQUIRED BYTE_ARRAY wkb;",
        &[
            Leaf::I64(CELLS.to_vec()),
            Leaf::I32(vec![-150; 3]),
            Leaf::Fixed(vec![vec![0x00, 0x3e]; 3]), // 1.5
            Leaf::I32(vec![-1; 3]),
            Leaf::I64(vec![1_577_934_245_006; 3]),
            Leaf::I64(vec![1_577_934_245_000_000; 3]),
            Leaf::I64(vec![1_577_934_245_000_000_007; 3]),
            Leaf::I32(vec![45_296_500; 3]),
            Leaf::Bool(vec![true; 3]),
            Leaf::Bytes(vec!["a".into(); 3]),
            Leaf::Bytes(vec!["b".into(); 3]),
            Leaf::Bytes(vec!["c".into(); 3]),
        ],
        1,
    );
    let archive = transcode(&input).unwrap();
    let properties = &archive.cells[&(CELLS[0] as u64)];
    for (name, value) in [
        ("price", MvtValue::Double(-1.5)),
        ("half", MvtValue::Float(1.5)),
        ("day", text("1969-12-31")),
        ("utc", text("2020-01-02T03:04:05.006Z")),
        ("local", text("2020-01-02T03:04:05")),
        ("nanos", text("2020-01-02T03:04:05.000000007Z")),
        ("clock", text("12:34:56.5")),
        ("flag", MvtValue::Bool(true)),
        ("name", text("a")),
    ] {
        assert_eq!(properties[name], value, "{name}");
    }
    // Only the raw bytes are reported: a tile already draws the cell that `wkb` holds.
    assert_eq!(archive.summary.omitted_columns, ["raw"]);
    let listed = archive.metadata["vector_layers"][0]["fields"]
        .as_object()
        .unwrap();
    assert_eq!(listed.len(), properties.len());
    assert!(properties.keys().all(|name| listed.contains_key(name)));
}

#[test]
fn hex_cells_may_have_a_0x_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("hex.parquet");
    let hex = |prefix: &str| {
        let values = CELLS
            .iter()
            .map(|c| format!("{prefix}{c:X}").into_bytes().into());
        Leaf::Bytes(values.collect())
    };
    for prefix in ["", "0x", "0X"] {
        write_parquet(
            &input,
            "REQUIRED BYTE_ARRAY h3_hex (UTF8);",
            &[hex(prefix)],
            1,
        );
        assert_eq!(transcode(&input).unwrap().cells.len(), 3, "{prefix:?}");
    }
}

#[test]
fn unusable_cell_columns_are_errors() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("bad.parquet");
    let doubles = CELLS.iter().map(|&c| c as f64).collect();
    for (field, leaf, message) in [
        (
            "REQUIRED DOUBLE h3_index;",
            Leaf::F64(doubles),
            "'h3_index' is DOUBLE",
        ),
        (
            "REQUIRED INT64 h3_index (DECIMAL(18,0));",
            Leaf::I64(CELLS.to_vec()),
            "'h3_index' is DECIMAL",
        ),
        (
            "REQUIRED INT64 h3_index (TIMESTAMP(NANOS,true));",
            Leaf::I64(CELLS.to_vec()),
            "'h3_index' is",
        ),
        (
            "REQUIRED BYTE_ARRAY h3_index (UTF8);",
            Leaf::Bytes(vec!["x".into(); 3]),
            "None of the 3 rows",
        ),
        (
            "REQUIRED GROUP nested { REQUIRED INT64 h3_index; }",
            Leaf::I64(CELLS.to_vec()),
            "No identifiable cell column",
        ),
    ] {
        write_parquet(&input, field, &[leaf], 1);
        let error = transcode(&input).err().expect(field);
        assert!(error.contains(message), "{field}: {error}");
    }

    write_parquet(&input, "OPTIONAL INT64 h3_index;", &[Leaf::Nulls(3)], 1);
    let error = transcode(&input).err().unwrap();
    assert!(error.contains("None of the 3 rows"), "{error}");

    // A file without rows is not damaged: it gives an empty archive.
    write_parquet(&input, "REQUIRED INT64 h3_index;", &[], 0);
    let output = dir.path().join("empty.pmtiles");
    let summary = PmtilesTiler::process_parquet_to_pmtiles(&input, &output, None).unwrap();
    assert_eq!((summary.total_features, summary.total_tiles), (0, 0));
}

#[test]
fn damaged_row_groups_are_errors() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("damaged.parquet");
    for column in 0..2 {
        write_parquet(
            &input,
            "REQUIRED INT64 h3_index; REQUIRED DOUBLE value;",
            &[Leaf::I64(CELLS.to_vec()), Leaf::F64(vec![1.0, 2.0, 3.0])],
            3,
        );
        assert_eq!(transcode(&input).unwrap().summary.valid_features, 9);
        std::fs::remove_file(input.with_extension("pmtiles")).unwrap();

        let reader = SerializedFileReader::new(File::open(&input).unwrap()).unwrap();
        let (start, len) = reader.metadata().row_group(1).column(column).byte_range();
        let mut bytes = std::fs::read(&input).unwrap();
        bytes[start as usize..(start + len) as usize].fill(0xff);
        std::fs::write(&input, bytes).unwrap();
        assert!(transcode(&input).is_err(), "column {column}");
    }
}

/// Spark writes `INT96` timestamps by default, usually with microseconds.
#[test]
fn int96_timestamps_keep_their_nanoseconds_and_nulls() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("int96.parquet");
    // 2020-01-01 is Julian day 2458850.
    let noon = 12 * 3600 * 1_000_000_000_u64;
    let times = vec![
        Some((noon + 123_456_000, 2_458_850)),
        None,
        Some((noon + 123_789_001, 2_458_850)),
    ];
    write_parquet(
        &input,
        "REQUIRED INT64 h3_index; OPTIONAL INT96 seen; REQUIRED INT64 pop;",
        &[
            Leaf::I64(CELLS.to_vec()),
            Leaf::Int96(times),
            Leaf::I64(vec![1, 2, 3]),
        ],
        1,
    );
    let archive = transcode(&input).unwrap();
    let seen: Vec<_> = CELLS
        .iter()
        .map(|&cell| archive.cells[&(cell as u64)].get("seen").cloned())
        .collect();
    assert_eq!(
        seen,
        [
            Some(text("2020-01-01T12:00:00.123456")),
            None,
            Some(text("2020-01-01T12:00:00.123789001")),
        ]
    );
    assert_eq!(archive.cells[&(CELLS[2] as u64)]["pop"], MvtValue::Int(3));
}

#[test]
fn a_nested_column_with_a_cell_name_does_not_hide_the_cell_column() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("hidden.parquet");
    let hex = CELLS.iter().map(|c| format!("{c:x}").into_bytes().into());
    write_parquet(
        &input,
        "REQUIRED GROUP h3_index { REQUIRED INT64 value; }
         REQUIRED BYTE_ARRAY h3_hex (UTF8);",
        &[Leaf::I64(vec![1, 2, 3]), Leaf::Bytes(hex.collect())],
        1,
    );
    assert_eq!(transcode(&input).unwrap().cells.len(), 3);
}

/// Row groups without a valid cell are not read twice, but their rows are still counted.
#[test]
fn rows_of_groups_without_cells_are_reported_as_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("groups.parquet");
    let schema = parse_message_type("message schema { REQUIRED INT64 h3_index; }").unwrap();
    let mut writer = SerializedFileWriter::new(
        File::create(&input).unwrap(),
        schema.into(),
        Default::default(),
    )
    .unwrap();
    for cells in [&CELLS[..], &[1, 2]] {
        let mut group = writer.next_row_group().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        column
            .typed::<Int64Type>()
            .write_batch(cells, None, None)
            .unwrap();
        column.close().unwrap();
        group.close().unwrap();
    }
    writer.close().unwrap();
    let summary = transcode(&input).unwrap().summary;
    assert_eq!(summary.total_features, 5);
    assert_eq!(summary.valid_features, 3);
    assert_eq!(summary.invalid_features_dropped, 2);
}
