//! Ground-area weighting through SQL: `'ground_area=true'` on every grid's table functions,
//! its filter pushdown, partitioned scans merged with the ground-area aggregates, and the
//! refused combinations. Rows are compared with the core reader's and total areas with
//! GeographicLib's.

pub use dggs_stream_test_support as helpers;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::datatypes::{Float64Type, Int64Type, UInt64Type, UInt8Type};
use datafusion::catalog::TableProvider;
use datafusion::datasource::MemTable;
use datafusion::logical_expr::TableProviderFilterPushDown;
use datafusion::prelude::{col, lit, SessionContext};
use dggs_stream_core::aggregator::multi_horizon::MultiResolutionConfig;
use dggs_stream_core::columnar::ground_area::GroundAreaBatchReader;
use dggs_stream_core::columnar::ColumnArray;
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
use dggs_stream_core::raster::mosaic::MosaicReader;
use dggs_stream_core::transfer::TransferMode;
use dggs_stream_sedona::scan::{
    CategoricalFormat, CategoricalRasterTableProvider, ContinuousRasterTableProvider,
};
use dggs_stream_sedona::{register_all, RasterTable};

use helpers::{write_geotiff, Crs, Layout};

const SF: Crs = Crs::Geographic {
    lon: -122.45,
    lat: 37.80,
    pixel_deg: 0.0005,
};
/// The footprint of the 160 x 120 pixel rasters below, from GeographicLib
/// (`Geod(ellps='WGS84').polygon_area_perimeter` on an outline with densified parallels).
const FOOTPRINT_M2: f64 = 46_939_582.880_389;

fn context() -> SessionContext {
    let ctx = SessionContext::new();
    register_all(&ctx);
    ctx
}

async fn collect(ctx: &SessionContext, sql: &str) -> Vec<RecordBatch> {
    ctx.sql(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .collect()
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

async fn error(ctx: &SessionContext, sql: &str) -> String {
    match ctx.sql(sql).await {
        Err(e) => e.to_string(),
        Ok(frame) => frame.collect().await.expect_err(sql).to_string(),
    }
}

fn values(dir: &Path) -> String {
    let path = dir.join("values.tif");
    write_geotiff(
        &path,
        (160, 120),
        Layout::Tiles(32, 32),
        SF,
        "-9999",
        |c, r| ((c * 7 + r * 3) % 50) as f32 + 1.0,
    );
    path.to_string_lossy().into_owned()
}

fn classes(dir: &Path) -> String {
    let path = dir.join("classes.tif");
    write_geotiff(&path, (160, 120), Layout::Strips(8), SF, "0", |c, r| {
        ((c / 5 + r / 7) % 4 + 1) as u8
    });
    path.to_string_lossy().into_owned()
}

/// Resolutions of each grid whose cells hold from a few to hundreds of pixels.
fn resolutions(grid: GridKind) -> [u8; 2] {
    match grid {
        GridKind::H3 => [8, 9],
        GridKind::A5 | GridKind::Healpix => [13, 14],
        GridKind::S2 => [14, 15],
    }
}

const CONTINUOUS: [&str; 4] = [
    "pixel_count",
    "retained_area_m2",
    "area_weighted_sum",
    "area_weighted_mean",
];
const CATEGORICAL: [&str; 7] = [
    "pixel_count",
    "retained_area_m2",
    "majority_class",
    "majority_area_m2",
    "majority_fraction",
    "unique_classes",
    "class_areas_m2",
];

#[derive(Debug, Clone, PartialEq)]
enum Value {
    Number(f64),
    Classes(BTreeMap<String, f64>),
}

/// `(resolution, cell)` -> the statistics columns.
type Rows = BTreeMap<(u8, u64), Vec<Value>>;

fn class_areas(json: &str) -> Value {
    Value::Classes(serde_json::from_str(json).unwrap())
}

fn assert_close(actual: &Rows, expected: &Rows, what: &str) {
    assert_eq!(actual.len(), expected.len(), "{what}");
    let near = |a: f64, b: f64| (a - b).abs() <= 1e-11 * b.abs().max(1.0);
    for (key, row) in expected {
        let other = &actual[key];
        assert_eq!(other.len(), row.len());
        for (a, b) in other.iter().zip(row) {
            let ok = match (a, b) {
                (Value::Number(a), Value::Number(b)) => near(*a, *b),
                (Value::Classes(a), Value::Classes(b)) => {
                    a.len() == b.len()
                        && a.iter()
                            .zip(b)
                            .all(|((ka, va), (kb, vb))| ka == kb && near(*va, *vb))
                }
                _ => false,
            };
            assert!(ok, "{what} {key:?}: {a:?} != {b:?}");
        }
    }
}

/// Rows of batches whose first two columns are `resolution` and the cell index.
fn add_rows(rows: &mut Rows, batches: &[RecordBatch]) {
    for b in batches {
        let res = b.column(0).as_primitive::<UInt8Type>();
        let cell = b.column(1).as_primitive::<UInt64Type>();
        for i in 0..b.num_rows() {
            let row = (2..b.num_columns())
                .map(|c| {
                    let column = b.column(c);
                    assert!(!column.is_null(i));
                    if let Some(a) = column.as_primitive_opt::<Float64Type>() {
                        Value::Number(a.value(i))
                    } else if let Some(a) = column.as_primitive_opt::<Int64Type>() {
                        Value::Number(a.value(i) as f64)
                    } else {
                        class_areas(column.as_string::<i32>().value(i))
                    }
                })
                .collect();
            assert!(
                rows.insert((res.value(i), cell.value(i)), row).is_none(),
                "cell emitted twice"
            );
        }
    }
}

fn total_area(rows: &Rows, resolution: u8) -> f64 {
    rows.iter()
        .filter(|((res, _), _)| *res == resolution)
        .map(|(_, row)| match row[1] {
            Value::Number(area) => area,
            Value::Classes(_) => unreachable!(),
        })
        .sum()
}

/// The core reader's rows for the same scan.
fn core_rows(src: &str, grid: GridKind, categorical: bool, transfer: TransferMode) -> Rows {
    let config = MultiResolutionConfig::new(resolutions(grid).to_vec())
        .with_grid(grid)
        .with_transfer(transfer);
    let reader = GeoTiffStreamReader::open(src).unwrap();
    let mosaic = Arc::new(MosaicReader::from_single_reader(reader, None, None).unwrap());
    let batches = if categorical {
        GroundAreaBatchReader::open_mosaic_categorical(
            mosaic,
            &config,
            (0..10).collect(),
            512,
            None,
        )
    } else {
        GroundAreaBatchReader::open_mosaic(mosaic, &config, (0..7).collect(), 512, None)
    }
    .unwrap();
    let mut rows = Rows::new();
    for batch in batches {
        let batch = batch.unwrap();
        let (ColumnArray::UInt64 { values: cells, .. }, ColumnArray::UInt8 { values: res, .. }) =
            (&batch.columns[0], &batch.columns[2])
        else {
            panic!("unexpected key columns");
        };
        for i in 0..batch.num_rows {
            let row = batch.columns[3..]
                .iter()
                .map(|c| match c {
                    ColumnArray::Float64 { values, .. } => Value::Number(values[i]),
                    ColumnArray::Int64 { values, .. } => Value::Number(values[i] as f64),
                    ColumnArray::Utf8 { values, .. } => class_areas(&values[i]),
                    _ => panic!("unexpected column"),
                })
                .collect();
            rows.insert((res[i], cells[i]), row);
        }
    }
    rows
}

fn function(grid: GridKind, categorical: bool) -> String {
    let kind = if categorical {
        "categorical"
    } else {
        "continuous"
    };
    format!("{grid}_raster_{kind}_aggregate")
}

#[tokio::test(flavor = "multi_thread")]
async fn every_grid_weighs_pixels_by_ground_area() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = context();
    for (categorical, src) in [(false, values(dir.path())), (true, classes(dir.path()))] {
        for grid in GridKind::ALL {
            let [coarse, fine] = resolutions(grid);
            let name = function(grid, categorical);
            let columns = if categorical {
                CATEGORICAL.join(", ")
            } else {
                CONTINUOUS.join(", ")
            };
            for (option, transfer) in [
                ("", TransferMode::Auto),
                (", 'transfer=assign_centers'", TransferMode::AssignCenters),
                (", 'transfer=overlay'", TransferMode::OVERLAY),
            ] {
                let sql = format!(
                    "SELECT resolution, {grid}_index, {columns} \
                     FROM {name}('{src}', {coarse}, {fine}, 'ground_area=true'{option})"
                );
                let mut rows = Rows::new();
                add_rows(&mut rows, &collect(&ctx, &sql).await);
                assert_close(&rows, &core_rows(&src, grid, categorical, transfer), &sql);
                // Every pixel is retained once per resolution.
                for res in [coarse, fine] {
                    let total = total_area(&rows, res);
                    assert!(
                        (total / FOOTPRINT_M2 - 1.0).abs() < 1e-6,
                        "{sql}: {total} m2 at {res}"
                    );
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn ground_area_partitions_merge_in_sql_to_the_single_scan() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = context();
    for (categorical, src) in [(false, values(dir.path())), (true, classes(dir.path()))] {
        let specs = collect(
            &ctx,
            &format!("SELECT spec FROM h3_raster_plan_partitions('{src}', 4)"),
        )
        .await;
        let specs: Vec<String> = specs
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_string::<i32>()
                    .iter()
                    .flatten()
                    .map(str::to_owned)
            })
            .collect();
        assert!(specs.len() > 1);
        let (columns, merge) = if categorical {
            (
                &CATEGORICAL[..],
                "h3_merge_categorical_ground_area_partials",
            )
        } else {
            (&CONTINUOUS[..], "h3_merge_ground_area_partials")
        };
        for grid in GridKind::ALL {
            let [coarse, fine] = resolutions(grid);
            let name = function(grid, categorical);
            let mut rows = Rows::new();
            let mut partials = Vec::new();
            for spec in &specs {
                let table =
                    format!("{name}('{src}', {coarse}, {fine}, 'ground_area=true', '{spec}')");
                add_rows(
                    &mut rows,
                    &collect(
                        &ctx,
                        &format!(
                            "SELECT resolution, {grid}_index, {} FROM {table} \
                             WHERE partial_state IS NULL",
                            columns.join(", ")
                        ),
                    )
                    .await,
                );
                partials.extend(
                    collect(
                        &ctx,
                        &format!(
                            "SELECT resolution, {grid}_index AS cell, partial_state FROM {table} \
                             WHERE partial_state IS NOT NULL"
                        ),
                    )
                    .await,
                );
            }
            assert!(!partials.is_empty());
            let table = MemTable::try_new(partials[0].schema(), vec![partials]).unwrap();
            ctx.deregister_table("partials").unwrap();
            ctx.register_table("partials", Arc::new(table)).unwrap();
            let fields: Vec<_> = columns.iter().map(|c| format!("merged.{c}")).collect();
            add_rows(
                &mut rows,
                &collect(
                    &ctx,
                    &format!(
                        "SELECT resolution, cell, {} FROM (
                           SELECT resolution, cell, {merge}(partial_state) AS merged
                           FROM partials GROUP BY resolution, cell)",
                        fields.join(", ")
                    ),
                )
                .await,
            );
            assert_close(
                &rows,
                &core_rows(&src, grid, categorical, TransferMode::AssignCenters),
                &name,
            );
        }
    }
    // No partial rows merge to null, as for any SQL aggregate.
    let empty = collect(
        &ctx,
        "SELECT h3_merge_ground_area_partials(partial_state) FROM partials WHERE cell = 0",
    )
    .await;
    assert!(empty[0].column(0).is_null(0));
}

#[tokio::test(flavor = "multi_thread")]
async fn ground_area_filters_projections_and_limits_match_the_full_table() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = context();
    let src = values(dir.path());
    let table = |options: &str| {
        format!("h3_raster_continuous_aggregate('{src}', 8, 9, 'ground_area=true'{options})")
    };
    for options in [
        "",
        ", 'transfer=assign_centers'",
        ", 'transfer=overlay'",
        ", 'transfer=assign_centers', 'decimals=1'",
    ] {
        let table = table(options);
        collect(&ctx, &format!("CREATE TABLE full AS SELECT * FROM {table}")).await;
        for predicate in [
            "pixel_count >= 100",
            "area_weighted_mean > 25.5",
            "area_weighted_mean BETWEEN 25 AND 25.7 AND pixel_count > 5",
            "resolution = 9 AND retained_area_m2 > 50000",
        ] {
            let count = |from: &str| {
                format!(
                    "SELECT COUNT(*), SUM(h3_index % 1000003), SUM(area_weighted_mean) \
                     FROM {from} WHERE {predicate}"
                )
            };
            let scanned = collect(&ctx, &count(&table)).await;
            let expected = collect(&ctx, &count("full")).await;
            let n = |b: &[RecordBatch]| b[0].column(0).as_primitive::<Int64Type>().value(0);
            assert!(n(&expected) > 0, "{predicate}");
            assert_eq!(n(&scanned), n(&expected), "{options} {predicate}");
            assert_eq!(
                scanned[0].column(1),
                expected[0].column(1),
                "{options} {predicate}"
            );
        }
        let limited = collect(
            &ctx,
            &format!("SELECT wkb, area_weighted_mean FROM {table} LIMIT 3"),
        )
        .await;
        assert_eq!(limited.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        assert!(limited[0].column(0).as_binary::<i32>().value(0).len() > 100);
        collect(&ctx, "DROP TABLE full").await;
    }
    // Thresholds on the ground-area columns reach the scan.
    let provider = ContinuousRasterTableProvider::try_new(&src, vec![9])
        .unwrap()
        .with_transfer(TransferMode::AssignCenters)
        .with_ground_area(true);
    let filters = [
        col("pixel_count").gt_eq(lit(4.0)),
        col("area_weighted_mean").lt_eq(lit(30.0)),
        col("retained_area_m2").gt_eq(lit(1.0)),
    ];
    assert_eq!(
        RasterTable::continuous(provider)
            .supports_filters_pushdown(&filters.iter().collect::<Vec<_>>())
            .unwrap(),
        [
            TableProviderFilterPushDown::Exact,
            TableProviderFilterPushDown::Exact,
            TableProviderFilterPushDown::Unsupported,
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn ground_area_quantiles_follow_the_geometry_column() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = context();
    let src = values(dir.path());
    let median =
        dggs_stream_core::aggregator::multi_horizon::QuantileTarget::Percentile(0.5, "p50".into());
    let provider = ContinuousRasterTableProvider::try_new(&src, vec![8])
        .unwrap()
        .with_quantiles(vec![median])
        .with_ground_area(true);
    ctx.register_table("medians", Arc::new(RasterTable::continuous(provider)))
        .unwrap();
    let batches = collect(&ctx, "SELECT * FROM medians WHERE pixel_count > 100").await;
    let schema = batches[0].schema();
    assert_eq!(schema.field(7).name(), "wkb");
    assert_eq!(schema.fields().len(), 9);
    let medians = batches[0].column(8).as_primitive::<Float64Type>();
    // Values cycle evenly through 1..=50.
    assert!(medians.iter().all(|m| (m.unwrap() - 25.5).abs() < 2.0));
}

#[tokio::test(flavor = "multi_thread")]
async fn ground_area_refuses_options_without_an_area_meaning() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = context();
    let (values, classes) = (values(dir.path()), classes(dir.path()));
    let continuous = |options: &str| {
        format!("SELECT * FROM h3_raster_continuous_aggregate('{values}', 8, 'ground_area=true', {options})")
    };
    for (options, expected) in [
        ("'bands=1'", "cannot be combined with bands"),
        ("'transfer=interpolate'", "ground-area scans require"),
        ("'nodata_policy=emit'", "omitted NoData"),
        ("'ground_area=maybe'", "must be true or false"),
    ] {
        let message = error(&ctx, &continuous(options)).await;
        assert!(message.contains(expected), "{options}: {message}");
    }
    let message = error(
        &ctx,
        &format!("SELECT * FROM h3_raster_categorical_aggregate('{classes}', 8, 'ground_area=true', 'histogram=values')"),
    )
    .await;
    assert!(
        message.contains("cannot be combined with histogram"),
        "{message}"
    );
    let glob = format!("{}/*.tif", dir.path().display());
    let message = error(
        &ctx,
        &format!("SELECT * FROM h3_raster_continuous_aggregate('{glob}', 8, 'ground_area=true')"),
    )
    .await;
    assert!(message.contains("one raster"), "{message}");
    let long = CategoricalRasterTableProvider::try_new(&classes, vec![8])
        .unwrap()
        .with_ground_area(true)
        .with_format(CategoricalFormat::Long);
    ctx.register_table("long", Arc::new(RasterTable::categorical(long)))
        .unwrap();
    let message = error(&ctx, "SELECT * FROM long").await;
    assert!(message.contains("wide categorical format"), "{message}");
}
