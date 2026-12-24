//! Parquet exports sort each row group by cell. Every column must follow its cell there.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::{
    MultiCategoricalHorizonStreamer, MultiResolutionConfig, MultiScanHorizonStreamer,
};
use dggs_stream_core::encoding::wkb::{cell_to_wkb, WkbBuf, WKB_BUF_LEN};
use dggs_stream_core::parquet::{ParquetExportConfig, ParquetWriter};
use dggs_stream_core::raster::mosaic::{resolve_raster_sources, MosaicReader, OverlapRule};
use dggs_stream_core::transfer::TransferMode;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::Field;

use crate::helpers::TestGeoTiffBuilder;

/// Every row as `column name -> value`, asserting that each row group is sorted by cell.
fn read_rows(path: &Path) -> Vec<BTreeMap<String, Field>> {
    let reader = SerializedFileReader::new(std::fs::File::open(path).unwrap()).unwrap();
    let mut rows = Vec::new();
    for group in 0..reader.num_row_groups() {
        let start = rows.len();
        for row in reader
            .get_row_group(group)
            .unwrap()
            .get_row_iter(None)
            .unwrap()
        {
            let row = row.unwrap();
            rows.push(
                row.get_column_iter()
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect::<BTreeMap<_, _>>(),
            );
        }
        assert!(
            rows[start..].windows(2).all(|w| cell(&w[0]) < cell(&w[1])),
            "row group {group} is not sorted by cell"
        );
    }
    rows
}

fn cell(row: &BTreeMap<String, Field>) -> u64 {
    match row["h3_index"] {
        Field::Long(v) => v as u64,
        Field::ULong(v) => v,
        ref other => panic!("unexpected cell column {other:?}"),
    }
}

fn double(row: &BTreeMap<String, Field>, column: &str) -> f64 {
    match row[column] {
        Field::Double(v) => v,
        ref other => panic!("{column} is {other:?}"),
    }
}

fn long(row: &BTreeMap<String, Field>, column: &str) -> i64 {
    match row[column] {
        Field::Long(v) => v,
        ref other => panic!("{column} is {other:?}"),
    }
}

/// The columns that depend on the cell alone.
fn check_cell_columns(row: &BTreeMap<String, Field>) {
    let cell = h3o::CellIndex::try_from(cell(row)).unwrap();
    assert_eq!(row["h3_hex"], Field::Str(cell.to_string()));
    let center = h3o::LatLng::from(cell);
    assert!((double(row, "lat") - center.lat()).abs() < 1e-9);
    assert!((double(row, "lng") - center.lng()).abs() < 1e-9);
    let mut buf: WkbBuf = [0; WKB_BUF_LEN];
    let len = cell_to_wkb(cell, &mut buf);
    match &row["geometry"] {
        Field::Bytes(wkb) => assert_eq!(wkb.data(), &buf[..len]),
        other => panic!("geometry is {other:?}"),
    }
}

#[test]
fn every_column_follows_its_cell_when_a_row_group_is_sorted() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cells.tif");
    // Values differ from cell to cell and within one, so that no two rows look alike.
    TestGeoTiffBuilder::new(96, 96)
        .origin(-122.45, 37.80)
        .pixel_size(0.002)
        .write_fn(&path, |c, r| {
            (((c / 5) * 7 + (r / 6) * 11) % 23 + c % 2) as u8
        })
        .unwrap();
    let paths = resolve_raster_sources(path.to_str().unwrap()).unwrap();
    let mosaic = Arc::new(MosaicReader::open(&paths, None, None, OverlapRule::Cutline).unwrap());
    let config = MultiResolutionConfig::single(7).with_transfer(TransferMode::AssignCenters);
    let export = |is_categorical| ParquetExportConfig {
        omit_redundant_columns: false,
        compact: false,
        is_categorical,
        geoparquet: true,
        row_group_size: 64,
        ..Default::default()
    };
    let out = dir.path().join("out.parquet");

    let mut expected = BTreeMap::new();
    let mut order = Vec::new();
    let mut streamer = MultiScanHorizonStreamer::new_mosaic(Arc::clone(&mosaic), &config).unwrap();
    while !streamer.is_finished() {
        for record in streamer.fetch_next_batch(100).unwrap() {
            order.push(record.cell_id);
            expected.insert(record.cell_id, record.accumulator);
        }
    }
    assert!(
        order.windows(2).any(|w| w[0] > w[1]),
        "the scan yields sorted cells, so the export has nothing to sort"
    );
    let streamer = MultiScanHorizonStreamer::new_mosaic(Arc::clone(&mosaic), &config).unwrap();
    ParquetWriter::write_continuous_streamer_to_parquet(streamer, &out, export(false)).unwrap();
    let rows = read_rows(&out);
    assert_eq!(rows.len(), expected.len());
    for row in &rows {
        let acc = &expected[&cell(row)];
        check_cell_columns(row);
        for (column, value) in [
            ("min", acc.min),
            ("max", acc.max),
            ("sum", acc.sum),
            ("mean", acc.mean()),
            ("count", acc.count),
        ] {
            assert_eq!(double(row, column), value, "{column}");
        }
    }

    let mut expected = BTreeMap::new();
    let mut streamer =
        MultiCategoricalHorizonStreamer::new_mosaic(Arc::clone(&mosaic), &config).unwrap();
    while !streamer.is_finished() {
        for record in streamer.fetch_next_batch(100).unwrap() {
            expected.insert(record.cell_id, record.accumulator);
        }
    }
    let streamer =
        MultiCategoricalHorizonStreamer::new_mosaic(Arc::clone(&mosaic), &config).unwrap();
    ParquetWriter::write_categorical_streamer_to_parquet(streamer, &out, export(true)).unwrap();
    let rows = read_rows(&out);
    assert_eq!(rows.len(), expected.len());
    for row in &rows {
        let acc = &expected[&cell(row)];
        check_cell_columns(row);
        let (majority, _, fraction) = acc.majority();
        assert_eq!(long(row, "majority_class"), majority);
        assert_eq!(long(row, "distinct_classes"), acc.unique_classes() as i64);
        assert_eq!(double(row, "majority_fraction"), fraction);
        assert_eq!(double(row, "total_count"), acc.total_count);
        assert_eq!(double(row, "entropy"), acc.shannon_entropy());
    }
}
