//! `point_shares` and the point aggregates against the core point aggregator.

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;

use common::{collect, rows};
use datafusion::arrow::array::{ArrayRef, AsArray, Float64Array, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{Float64Type, Int64Type, UInt64Type};
use datafusion::datasource::MemTable;
use datafusion::prelude::{SessionConfig, SessionContext};
use dggs_stream_core::columnar::{ColumnArray, RecordBatch as CoreBatch};
use dggs_stream_core::points::{
    input_schema, AccuracyModel, PointAggregator, PointKind, PointsConfig,
};
use dggs_stream_core::source::{PointBatches, PointOrder};
use dggs_stream_sedona::{register_all, GridKind};

struct Points {
    lon: Vec<f64>,
    lat: Vec<f64>,
    acc: Vec<f64>,
    weight: Vec<f64>,
    value: Vec<f64>,
    class: Vec<i64>,
}

fn points() -> Points {
    let of = |f: &dyn Fn(usize) -> f64| (0..3000).map(f).collect::<Vec<f64>>();
    Points {
        lon: of(&|i| -122.45 + 0.0007 * ((i * 37) % 101) as f64),
        lat: of(&|i| 37.70 + 0.0007 * ((i * 53) % 103) as f64),
        acc: of(&|i| (i % 7) as f64 * 40.0),
        weight: of(&|i| 1.0 + (i % 3) as f64),
        value: of(&|i| ((i * i) % 97) as f64 * 0.25),
        class: (0..3000).map(|i| (i % 5) as i64).collect(),
    }
}

/// A context with the points as table `p`, in several partitions so that aggregation runs
/// in two phases.
fn context() -> SessionContext {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
    register_all(&ctx);
    let p = points();
    let batches: Vec<Vec<RecordBatch>> = (0..4)
        .map(|part| {
            let float = |v: &[f64]| -> ArrayRef {
                Arc::new(
                    v.iter()
                        .skip(part)
                        .step_by(4)
                        .copied()
                        .collect::<Float64Array>(),
                )
            };
            let class: Int64Array = p.class.iter().skip(part).step_by(4).copied().collect();
            let batch = RecordBatch::try_from_iter([
                ("lon", float(&p.lon)),
                ("lat", float(&p.lat)),
                ("acc", float(&p.acc)),
                ("w", float(&p.weight)),
                ("v", float(&p.value)),
                ("cls", Arc::new(class) as ArrayRef),
            ]);
            vec![batch.unwrap()]
        })
        .collect();
    let table = MemTable::try_new(batches[0][0].schema(), batches).unwrap();
    ctx.register_table("p", Arc::new(table)).unwrap();
    ctx
}

/// Per cell, two columns of the core's aggregation of the same points.
fn expected(
    grid: GridKind,
    resolution: u8,
    model: AccuracyModel,
    kind: PointKind,
    names: [&str; 2],
) -> BTreeMap<u64, [f64; 2]> {
    let p = points();
    let mut config = PointsConfig::new(grid, vec![resolution]);
    config.kind = kind;
    config.accuracy.model = model;
    let floats = |values: Vec<f64>| ColumnArray::Float64 {
        values,
        validity: None,
    };
    let schema = input_schema(true, true, true);
    let columns = schema
        .fields
        .iter()
        .map(|f| match (f.name.as_str(), kind) {
            ("lon", _) => floats(p.lon.clone()),
            ("lat", _) => floats(p.lat.clone()),
            ("accuracy", _) => floats(p.acc.clone()),
            ("weight", _) => floats(p.weight.clone()),
            ("value", PointKind::Categorical) => {
                floats(p.class.iter().map(|&c| c as f64).collect())
            }
            _ => floats(p.value.clone()),
        })
        .collect();
    let batch = CoreBatch::try_new(schema, columns).unwrap();
    let mut out = BTreeMap::new();
    let mut aggregator = PointAggregator::new(config).unwrap();
    let mut source = PointBatches::new(std::iter::once(Ok(batch)), PointOrder::Unordered);
    aggregator
        .run(&mut source, None, |b| {
            let cells = match b.column_by_name(grid.index_column_name()) {
                Some(ColumnArray::UInt64 { values, .. }) => values.clone(),
                other => panic!("{other:?}"),
            };
            let number = |name: &str, i: usize| {
                dggs_stream_core::columnar::json::column_json_value(
                    b.column_by_name(name).unwrap(),
                    i,
                )
                .as_f64()
                .unwrap()
            };
            for (i, cell) in cells.iter().enumerate() {
                out.insert(*cell, names.map(|n| number(n, i)));
            }
            Ok(())
        })
        .unwrap();
    out
}

fn assert_same(batches: &[RecordBatch], want: &BTreeMap<u64, [f64; 2]>) {
    assert!(want.len() > 50);
    assert_eq!(rows(batches), want.len());
    for b in batches {
        let cells = b.column(0).as_primitive::<UInt64Type>();
        for i in 0..b.num_rows() {
            let want = want[&cells.value(i)];
            for (k, want) in want.iter().enumerate() {
                let column = b.column(k + 1);
                let got = match column.as_primitive_opt::<Float64Type>() {
                    Some(c) => c.value(i),
                    None => column.as_primitive::<Int64Type>().value(i) as f64,
                };
                assert!(
                    (got - want).abs() <= 1e-9 * want.abs().max(1.0),
                    "{got} {want}"
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn point_aggregates_match_the_core() {
    let ctx = context();
    let shares = |grid: &str, resolution: u8, model: &str| {
        format!(
            "(SELECT v, cls, w, s['cell'] AS cell, s['fraction'] AS f FROM (SELECT *, \
             UNNEST(point_shares(lon, lat, {resolution}, acc, '{grid}', '{model}', 32)) AS s \
             FROM p))"
        )
    };
    for (grid, kind, resolution, model, spread) in [
        ("h3", GridKind::H3, 9, "disk", AccuracyModel::Disk),
        ("s2", GridKind::S2, 14, "exact", AccuracyModel::Exact),
    ] {
        let from = shares(grid, resolution, model);
        let sql = format!(
            "SELECT cell, st['count'], st['mean'] FROM (SELECT cell, point_stats(v, w * f) AS st \
             FROM {from} GROUP BY cell)"
        );
        let want = expected(
            kind,
            resolution,
            spread,
            PointKind::Continuous,
            ["count", "mean"],
        );
        assert_same(&collect(&ctx, &sql).await, &want);

        // Partial states of groups merge into the same cells.
        let sql = format!(
            "SELECT cell, st['count'], st['mean'] FROM (SELECT cell, h3_merge_partials(ps) AS st \
             FROM (SELECT cell, cls, point_partial(v, w * f) AS ps FROM {from} \
             GROUP BY cell, cls) GROUP BY cell)"
        );
        assert_same(&collect(&ctx, &sql).await, &want);

        let names = ["majority_class", "total_count"];
        let want = expected(kind, resolution, spread, PointKind::Categorical, names);
        for aggregate in [
            format!("point_class_stats(cls, w * f) AS st FROM {from}"),
            format!(
                "h3_merge_categorical_partials(ps) AS st FROM (SELECT cell, \
                 point_class_partial(cls, w * f) AS ps FROM {from} GROUP BY cell, v)"
            ),
        ] {
            let sql = format!(
                "SELECT cell, st['majority_class'], st['total_count'] FROM (SELECT cell, \
                 {aggregate} GROUP BY cell)"
            );
            assert_same(&collect(&ctx, &sql).await, &want);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn nulls_and_bad_arguments_follow_the_duckdb_functions() {
    let ctx = context();
    for (expression, want) in [
        ("cardinality(point_shares(-122.4, 37.8, 9)) = 1", true),
        ("point_shares(-122.4, 37.8, 9)[1]['fraction'] = 1.0", true),
        (
            "cardinality(point_shares(-122.4, 37.8, 9, 400.0)) > 1",
            true,
        ),
        (
            "point_shares(-122.4, 37.8, 9, NULL)[1]['fraction'] = 1.0",
            true,
        ),
        ("point_shares(NULL, 37.8, 9) IS NULL", true),
        ("point_shares(-122.4, 37.8, 9, 5, NULL) IS NULL", true),
        ("point_shares(-122.4, 95, 9) IS NULL", false),
    ] {
        let batches = collect(&ctx, &format!("SELECT {expression}")).await;
        assert_eq!(
            batches[0].column(0).as_boolean().value(0),
            want,
            "{expression}"
        );
    }
    let sql = "SELECT point_stats(x) IS NULL, point_partial(x, y) IS NULL, \
               point_stats(y, x + 1)['count'] IS NULL, point_class_stats(z, y)['total_count'] \
               FROM (VALUES (CAST(NULL AS DOUBLE), 2, 1), (NULL, 3, 1), (NULL, -3, 1)) t(x, y, z)";
    let batches = collect(&ctx, sql).await;
    for k in 0..3 {
        assert!(batches[0].column(k).as_boolean().value(0), "column {k}");
    }
    let total = batches[0].column(3).as_primitive::<Float64Type>().value(0);
    assert_eq!(total, 5.0);

    for (expression, message) in [
        ("point_shares(0, 0)", "point_shares expects"),
        ("point_shares(0, 0, 'a')", "for argument 3"),
        (
            "point_shares(0, 0, 16)",
            "resolution 16 is outside H3's range",
        ),
        ("point_shares(0, 0, 5, 10.0, 'hex')", "unknown grid 'hex'"),
        (
            "point_shares(0, 0, 5, 1, 'h3', 'box', 8)",
            "unknown accuracy model 'box'",
        ),
        (
            "point_shares(0, 0, 5, 1, 'h3', 'disk', 0)",
            "samples must be",
        ),
        ("point_class_stats(1.5)", "integer class"),
        ("point_stats('a')", "point_stats expects"),
    ] {
        let error = match ctx.sql(&format!("SELECT {expression}")).await {
            Ok(frame) => frame.collect().await.unwrap_err().to_string(),
            Err(e) => e.to_string(),
        };
        assert!(error.contains(message), "{expression}: {error}");
    }
}
