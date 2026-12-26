//! Ground-area rows against the core reader on every grid, and the refused inputs.

use std::path::Path;
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::MultiResolutionConfig;
use dggs_stream_core::columnar::ground_area::GroundAreaBatchReader;
use dggs_stream_core::columnar::ColumnArray;
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::raster::mosaic::{MosaicReader, OverlapRule};
use dggs_stream_core::transfer::TransferMode;
use dggs_stream_pg::{PgGroundAreaOptions, PgGroundAreaSrf, PgValue};

use crate::grids::res_of;
use crate::srf::{classes_tif, f, gradient_tif};

/// Geodesic area of the fixtures' footprints (32 and 48 pixels of 0.001° from -122.45,
/// 37.80) by GeographicLib, with densified parallels.
const GRADIENT_M2: f64 = 10_011_913.609_265_7;
const CLASSES_M2: f64 = 22_529_202.507_236_6;

fn text(value: &PgValue) -> String {
    match value {
        PgValue::Int(v) => v.to_string(),
        PgValue::Float(v) => f(*v),
        PgValue::Text(v) => v.clone(),
        PgValue::Bytes(v) => format!("{v:?}"),
    }
}

pub fn rows(srf: PgGroundAreaSrf) -> Vec<Vec<String>> {
    let mut rows: Vec<Vec<String>> = srf
        .map(|row| row.unwrap().iter().map(text).collect())
        .collect();
    rows.sort();
    rows
}

fn core_rows(path: &Path, config: &MultiResolutionConfig, categorical: bool) -> Vec<Vec<String>> {
    let mosaic = Arc::new(
        MosaicReader::open(
            &[path.to_path_buf()],
            config.bbox,
            None,
            OverlapRule::Cutline,
        )
        .unwrap(),
    );
    let reader = if categorical {
        GroundAreaBatchReader::open_mosaic_categorical(mosaic, config, (0..11).collect(), 7, None)
    } else {
        GroundAreaBatchReader::open_mosaic(mosaic, config, (0..8).collect(), 7, None)
    }
    .unwrap();
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch.unwrap();
        for i in 0..batch.num_rows {
            let cell = |c: &ColumnArray| match c {
                ColumnArray::UInt64 { values, .. } => (values[i] as i64).to_string(),
                ColumnArray::Int64 { values, .. } => values[i].to_string(),
                ColumnArray::UInt8 { values, .. } => values[i].to_string(),
                ColumnArray::Float64 { values, .. } => f(values[i]),
                ColumnArray::Utf8 { values, .. } => values[i].clone(),
                ColumnArray::Binary { values, .. } => format!("{:?}", values[i]),
                other => panic!("{:?}", other.data_type()),
            };
            rows.push(batch.columns.iter().map(cell).collect());
        }
    }
    rows.sort();
    rows
}

#[test]
#[cfg_attr(
    miri,
    ignore = "reads a memory-mapped raster, which Miri cannot follow"
)]
fn ground_area_rows_match_core_and_cover_the_raster() {
    let (_values, values) = gradient_tif();
    let (_classes, classes) = classes_tif();
    for (categorical, path, footprint) in
        [(false, &values, GRADIENT_M2), (true, &classes, CLASSES_M2)]
    {
        for grid in GridKind::ALL {
            let res = res_of(grid);
            for transfer in [
                TransferMode::Auto,
                TransferMode::AssignCenters,
                TransferMode::OVERLAY,
            ] {
                let options = PgGroundAreaOptions {
                    transfer,
                    decimals: Some(6),
                    ..Default::default()
                };
                let got = rows(
                    PgGroundAreaSrf::open(
                        grid,
                        categorical,
                        path.to_str().unwrap(),
                        vec![res],
                        options,
                    )
                    .unwrap(),
                );
                let mut config = MultiResolutionConfig::new(vec![res])
                    .with_grid(grid)
                    .with_transfer(transfer);
                config.decimals = Some(6);
                assert_eq!(got, core_rows(path, &config, categorical), "{grid}");
                let total: f64 = got.iter().map(|r| r[4].parse::<f64>().unwrap()).sum();
                assert!(
                    (total / footprint - 1.0).abs() < 1e-6,
                    "{grid}: {total} m2, expected {footprint}"
                );
            }
        }
    }
}

#[test]
#[cfg_attr(
    miri,
    ignore = "reads a memory-mapped raster, which Miri cannot follow"
)]
fn ground_area_options_reach_the_scan() {
    let (_tmp, path) = gradient_tif();
    let bbox = [-122.44, 37.78, -122.43, 37.79];
    let options = PgGroundAreaOptions {
        nodata: Some(5.0),
        bbox: Some(bbox),
        transfer: TransferMode::OVERLAY,
        valid_coverage_threshold: Some(0.9),
        ..Default::default()
    };
    let open = |options| {
        rows(
            PgGroundAreaSrf::open(
                GridKind::H3,
                false,
                path.to_str().unwrap(),
                vec![9],
                options,
            )
            .unwrap(),
        )
    };
    let got = open(options.clone());
    let mut config = MultiResolutionConfig::new(vec![9]).with_transfer(TransferMode::OVERLAY);
    config.custom_nodata = Some(5.0);
    config.bbox = Some(bbox);
    config.valid_coverage_threshold = Some(0.9);
    assert_eq!(got, core_rows(&path, &config, false));
    let without = open(PgGroundAreaOptions {
        valid_coverage_threshold: None,
        ..options
    });
    assert!(!got.is_empty() && got.len() < without.len());

    let error = |path: &str, options| {
        PgGroundAreaSrf::open(GridKind::H3, false, path, vec![9], options)
            .err()
            .expect("refused")
            .to_string()
    };
    let threshold = PgGroundAreaOptions {
        transfer: TransferMode::AssignCenters,
        valid_coverage_threshold: Some(0.5),
        ..Default::default()
    };
    assert!(error(path.to_str().unwrap(), threshold).contains("requires overlay"));
    let dir = tempfile::tempdir().unwrap();
    for name in ["a.tif", "b.tif"] {
        std::fs::copy(&path, dir.path().join(name)).unwrap();
    }
    let glob = format!("{}/*.tif", dir.path().display());
    assert!(error(&glob, Default::default()).contains("one raster"));
}

/// A database upgraded from 0.8.0 or 0.9.0 must get the functions a fresh installation has.
#[test]
fn the_upgrade_script_declares_the_ground_area_functions() {
    let marker = "CREATE OR REPLACE FUNCTION h3_raster_ground_area(";
    let install = include_str!("../../sql/dggs_stream--0.10.0.sql");
    let upgrade = include_str!("../../sql/dggs_stream--0.9.0--0.10.0.sql");
    let tail = |script: &'static str| &script[script.find(marker).unwrap()..];
    assert_eq!(tail(upgrade), tail(install));
}
