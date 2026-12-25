//! Ground-area scans with sub-pixel sampling and quantiles, against references computed
//! here from the ellipsoid's surface element.

use std::collections::HashMap;
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::{
    plan_partitions, MultiResolutionConfig, QuantileTarget,
};
use dggs_stream_core::aggregator::sampling::{SamplePoint, SamplingPattern};
use dggs_stream_core::columnar::ground_area::{
    ground_area_schema_with_quantiles, GroundAreaBatchReader,
};
use dggs_stream_core::columnar::{
    merge_partial_batches_for, ColumnArray, PartialScanKind, RecordBatch, PARTIAL_STATE_COLUMN,
};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
use dggs_stream_core::raster::mosaic::{MosaicReader, OverlapRule};
use dggs_stream_core::transfer::TransferMode;
use tempfile::TempDir;

use crate::helpers::{write_tiled, Crs, TestGeoTiffBuilder};

/// Ellipsoidal area per square degree at latitude `lat`.
fn density(lat: f64) -> f64 {
    let (a, f) = (6_378_137.0f64, 1.0 / 298.257223563);
    let e2 = f * (2.0 - f);
    let phi = lat.to_radians();
    a * a * (1.0 - e2) * phi.cos() / (1.0 - e2 * phi.sin().powi(2)).powi(2)
        * 1f64.to_radians().powi(2)
}

/// An `n` by `n` uniform sampling pattern.
fn uniform(n: u32) -> SamplingPattern {
    let step = 1.0 / f64::from(n);
    SamplingPattern {
        points: (0..n * n)
            .map(|i| SamplePoint {
                dx: (f64::from(i % n) + 0.5) * step,
                dy: (f64::from(i / n) + 0.5) * step,
                weight: step * step,
            })
            .collect(),
    }
}

/// `(resolution, cell)` to the requested Float64 columns of a ground-area scan.
type Rows = HashMap<(u8, u64), Vec<Option<f64>>>;

fn float(batch: &RecordBatch, name: &str, row: usize) -> Option<f64> {
    match batch.column_by_name(name) {
        Some(ColumnArray::Float64 { values, validity }) => validity
            .as_ref()
            .is_none_or(|v| v[row])
            .then(|| values[row]),
        other => panic!("{name}: {other:?}"),
    }
}

fn collect(rows: &mut Rows, batch: &RecordBatch, names: &[&str], keep: impl Fn(usize) -> bool) {
    let (
        Some(ColumnArray::UInt64 { values: ids, .. }),
        Some(ColumnArray::UInt8 { values: res, .. }),
    ) = (batch.columns.first(), batch.column_by_name("resolution"))
    else {
        panic!("unexpected key columns");
    };
    for i in (0..batch.num_rows).filter(|&i| keep(i)) {
        let values = names.iter().map(|n| float(batch, n, i)).collect();
        assert!(rows.insert((res[i], ids[i]), values).is_none(), "repeated");
    }
}

fn scan(path: &std::path::Path, config: &MultiResolutionConfig, names: &[&str]) -> Rows {
    let columns = ground_area_schema_with_quantiles(config.grid, &config.quantiles)
        .fields
        .len();
    let reader = GroundAreaBatchReader::open(
        GeoTiffStreamReader::open(path).unwrap(),
        config,
        (0..columns).collect(),
        256,
        None,
    )
    .unwrap();
    let mut rows = Rows::new();
    for batch in reader {
        collect(&mut rows, &batch.unwrap(), names, |_| true);
    }
    rows
}

#[test]
fn sampled_ground_areas_converge_to_independent_integration() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("coarse.tif");
    // Pixels about as large as the cells, at 60°N where area falls quickly with latitude.
    let (west, north, step) = (10.0, 61.0, 0.05);
    let (width, height) = (16u32, 12u32);
    TestGeoTiffBuilder::new(width, height)
        .origin(west, north)
        .pixel_size(step)
        .epsg(4326)
        .write_fn(&path, |c, r| (1 + c % 3 + r % 4) as f32)
        .unwrap();
    // Every cell's exact share, from a 64 by 64 subdivision of each pixel.
    let sub = 64u32;
    for (grid, res) in [
        (GridKind::H3, 7),
        (GridKind::S2, 12),
        (GridKind::Healpix, 11),
        (GridKind::A5, 11),
    ] {
        let mut expected = HashMap::<u64, f64>::new();
        let mut total = 0.0;
        let d = step / f64::from(sub);
        for y in 0..height * sub {
            let lat = north - (f64::from(y) + 0.5) * d;
            let area = density(lat) * d * d;
            for x in 0..width * sub {
                let id = grid
                    .cell_at(lat, west + (f64::from(x) + 0.5) * d, res)
                    .unwrap();
                *expected.entry(id).or_default() += area;
                total += area;
            }
        }
        let mut errors = Vec::new();
        for n in [1, 4, 16] {
            let mut config = MultiResolutionConfig::single(res).with_grid(grid);
            config.transfer = TransferMode::AssignCenters;
            config.sampling = uniform(n);
            let rows = scan(&path, &config, &["pixel_count", "retained_area_m2"]);
            let pixels: f64 = rows.values().map(|r| r[0].unwrap()).sum();
            let area: f64 = rows.values().map(|r| r[1].unwrap()).sum();
            // Any uniform pattern keeps the raster's whole count and area.
            assert!((pixels - f64::from(width * height)).abs() < 1e-9);
            assert!((area / total - 1.0).abs() < 1e-7, "{grid:?}: {area}");
            let off: f64 = expected
                .iter()
                .map(|(id, want)| {
                    let got = rows.get(&(res, *id)).map_or(0.0, |r| r[1].unwrap());
                    (got - want).abs()
                })
                .sum();
            errors.push(off / total);
        }
        assert!(
            errors[1] < errors[0] / 2.0 && errors[2] < errors[1] / 2.0 && errors[2] < 0.02,
            "{grid:?}: {errors:?}"
        );
    }
}

#[test]
fn ground_area_scans_refuse_unequal_sample_weights() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("flat.tif");
    TestGeoTiffBuilder::new(4, 4)
        .origin(0.0, 1.0)
        .pixel_size(0.1)
        .epsg(4326)
        .write_constant(&path, 1.0f32)
        .unwrap();
    let mut config = MultiResolutionConfig::single(5);
    config.transfer = TransferMode::AssignCenters;
    for (sampling, transfer) in [
        (
            SamplingPattern::gaussian_five_point(),
            TransferMode::AssignCenters,
        ),
        (SamplingPattern::rgss(), TransferMode::OVERLAY),
    ] {
        config.sampling = sampling;
        config.transfer = transfer;
        for categorical in [false, true] {
            let open = if categorical {
                GroundAreaBatchReader::open_categorical
            } else {
                GroundAreaBatchReader::open
            };
            let mosaic_open = if categorical {
                GroundAreaBatchReader::open_mosaic_categorical
            } else {
                GroundAreaBatchReader::open_mosaic
            };
            let reader = GeoTiffStreamReader::open(&path).unwrap();
            let result = if transfer == TransferMode::OVERLAY {
                let mosaic = MosaicReader::from_single_reader(reader, None, None).unwrap();
                mosaic_open(Arc::new(mosaic), &config, vec![0], 64, None)
            } else {
                open(reader, &config, vec![0], 64, None)
            };
            let err = result.err().expect("unequal shares").to_string();
            assert!(err.contains("sampl"), "{err}");
        }
    }
}

/// Values growing about 5% per row, so area weights move quantiles.
fn latitude_value(c: u32, r: u32) -> f32 {
    (0.05 * f64::from(r) + 0.007 * f64::from((c * 13 + r * 5) % 7)).exp() as f32
}

/// 160 rows of [`latitude_value`] southwards from `lat`, with a sprinkling of NoData.
fn latitude_raster(dir: &TempDir, lat: f64, pixel_deg: f64) -> std::path::PathBuf {
    let path = dir.path().join("latitudes.tif");
    let crs = Crs::Geographic {
        lon: 0.0,
        lat,
        pixel_deg,
    };
    write_tiled(&path, (64, 160), (16, 16), crs, "-1", |c, r| {
        if (c * 7 + r * 3).is_multiple_of(41) {
            -1.0f32
        } else {
            latitude_value(c, r)
        }
    });
    path
}

#[test]
fn ground_area_quantiles_are_weighted_by_area() {
    let dir = TempDir::new().unwrap();
    let path = latitude_raster(&dir, 90.0, 0.5);
    let names = ["p10", "p50", "p90"];
    for grid in GridKind::ALL {
        // Exact weighted distribution of every coarse cell.
        let mut values = HashMap::<u64, Vec<(f64, f64)>>::new();
        for r in 0..160u32 {
            for c in 0..64u32 {
                if (c * 7 + r * 3).is_multiple_of(41) {
                    continue;
                }
                let (lon, lat) = (f64::from(c) * 0.5 + 0.25, 90.0 - f64::from(r) * 0.5 - 0.25);
                let id = grid.cell_at(lat, lon, 0).unwrap();
                let value = f64::from(latitude_value(c, r));
                values.entry(id).or_default().push((value, density(lat)));
            }
        }
        let mut config = MultiResolutionConfig::single(0).with_grid(grid);
        config.transfer = TransferMode::AssignCenters;
        config.quantiles = QuantileTarget::parse_list("p10,p50,p90").unwrap();
        let rows = scan(&path, &config, &names);
        assert_eq!(rows.len(), values.len(), "{grid:?}");
        let mut moved = 0;
        for (id, mut cell) in values {
            // Gaps between the values of a cell the raster barely touches are wide.
            if cell.len() < 200 {
                continue;
            }
            cell.sort_by(|a, b| a.0.total_cmp(&b.0));
            let exact = |q: f64, weight: &dyn Fn(f64) -> f64| {
                let total: f64 = cell.iter().map(|v| weight(v.1)).sum();
                let mut below = 0.0;
                cell.iter()
                    .find(|v| {
                        below += weight(v.1);
                        below >= q * total
                    })
                    .unwrap()
                    .0
            };
            for (got, q) in rows[&(0, id)].iter().zip([0.1, 0.5, 0.9]) {
                let (got, want) = (got.unwrap(), exact(q, &|w| w));
                // One sketch bucket (2.02%) plus the gap between neighboring values.
                assert!((got - want).abs() <= 0.05 * want, "{got} vs {want}");
                moved += usize::from((exact(q, &|_| 1.0) - want).abs() > 0.1 * want);
            }
        }
        assert!(moved > 0, "{grid:?}: area weights never mattered");
    }
}

#[test]
fn ground_area_quantiles_of_a_constant_are_that_constant() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("constant.tif");
    TestGeoTiffBuilder::new(24, 24)
        .origin(5.0, 45.0)
        .pixel_size(0.01)
        .epsg(4326)
        .write_constant(&path, 7.25f32)
        .unwrap();
    for (transfer, sampling) in [
        (TransferMode::AssignCenters, SamplingPattern::center()),
        (TransferMode::AssignCenters, SamplingPattern::rgss()),
        (TransferMode::OVERLAY, SamplingPattern::center()),
    ] {
        let mut config = MultiResolutionConfig::new(vec![6, 7]);
        config.transfer = transfer;
        config.sampling = sampling;
        config.quantiles = QuantileTarget::parse_list("p05,p50,p95,iqr").unwrap();
        let names = ["p05", "p50", "p95", "iqr"];
        let rows = if transfer == TransferMode::OVERLAY {
            overlay(&path, &config, &names)
        } else {
            scan(&path, &config, &names)
        };
        assert!(rows.len() > 2);
        for row in rows.values() {
            assert_eq!(row, &[7.25, 7.25, 7.25, 0.0].map(Some));
        }
    }
}

fn overlay(path: &std::path::Path, config: &MultiResolutionConfig, names: &[&str]) -> Rows {
    let mosaic =
        MosaicReader::from_single_reader(GeoTiffStreamReader::open(path).unwrap(), None, None)
            .unwrap();
    let columns = ground_area_schema_with_quantiles(config.grid, &config.quantiles)
        .fields
        .len();
    let mut rows = Rows::new();
    for batch in GroundAreaBatchReader::open_mosaic(
        Arc::new(mosaic),
        config,
        (0..columns).collect(),
        256,
        None,
    )
    .unwrap()
    {
        collect(&mut rows, &batch.unwrap(), names, |_| true);
    }
    rows
}

#[test]
fn overlay_ground_area_quantiles_agree_with_dense_sampling() {
    let dir = TempDir::new().unwrap();
    let path = latitude_raster(&dir, 70.0, 0.1);
    let names = ["p10", "p50", "p90", "area_weighted_mean"];
    let mut config = MultiResolutionConfig::single(3);
    config.quantiles = QuantileTarget::parse_list("p10,p50,p90").unwrap();
    config.transfer = TransferMode::OVERLAY;
    let clipped = overlay(&path, &config, &names);
    config.transfer = TransferMode::AssignCenters;
    config.sampling = uniform(12);
    config.min_count = Some(20.0);
    let sampled = scan(&path, &config, &names);
    assert!(sampled.len() > 10);
    for (key, want) in &sampled {
        for (got, want) in clipped[key].iter().zip(want) {
            let (got, want) = (got.unwrap(), want.unwrap());
            assert!((got - want).abs() < 0.08 * want, "{got} vs {want}");
        }
    }
}

#[test]
fn partitioned_ground_area_quantiles_and_samples_merge_to_the_single_scan() {
    let dir = TempDir::new().unwrap();
    let path = latitude_raster(&dir, 80.0, 0.5);
    let names = [
        "pixel_count",
        "retained_area_m2",
        "area_weighted_mean",
        "p25",
        "p75",
    ];
    let spill = TempDir::new().unwrap();
    for budget in [None, Some(2 * 64 * 1024)] {
        let mut config = MultiResolutionConfig::new(vec![2, 3]);
        config.transfer = TransferMode::AssignCenters;
        config.sampling = SamplingPattern::nine_point();
        config.quantiles = QuantileTarget::parse_list("p25,p75").unwrap();
        config.min_count = Some(3.0);
        if let Some(bytes) = budget {
            config.aggregation_budget_bytes = bytes;
            config.spill_directory = Some(spill.path().to_path_buf());
        }
        let single = scan(&path, &config, &names);
        let mosaic = Arc::new(
            MosaicReader::open(
                std::slice::from_ref(&path),
                None,
                None,
                OverlapRule::Cutline,
            )
            .unwrap(),
        );
        let plan = plan_partitions(&mosaic, 6).unwrap();
        assert!(plan.len() > 1);
        let mut rows = Rows::new();
        let mut partials = Vec::new();
        for partition in plan {
            let mut part = config.clone();
            part.partition = Some(partition);
            let reader = GroundAreaBatchReader::open_mosaic(
                Arc::clone(&mosaic),
                &part,
                (0..10).collect(),
                128,
                None,
            )
            .unwrap();
            for batch in reader {
                let batch = batch.unwrap();
                let Some(ColumnArray::Binary { values, validity }) =
                    batch.column_by_name(PARTIAL_STATE_COLUMN)
                else {
                    panic!("no partial states");
                };
                let is_final = |i: usize| validity.as_ref().is_some_and(|v| !v[i]);
                collect(&mut rows, &batch, &names, is_final);
                for (i, state) in values.iter().enumerate() {
                    if !is_final(i) {
                        partials.push(one_partial(&batch, i, state));
                    }
                }
            }
        }
        assert!(!partials.is_empty() && !rows.is_empty());
        let (_, merged) =
            merge_partial_batches_for(PartialScanKind::GroundArea, &partials, &config, None, 64)
                .unwrap();
        for batch in &merged {
            collect(&mut rows, batch, &names, |_| true);
        }
        assert_eq!(rows.len(), single.len());
        for (key, want) in &single {
            for ((got, want), name) in rows[key].iter().zip(want).zip(names) {
                let (got, want) = (got.unwrap(), want.unwrap());
                assert!(
                    (got - want).abs() <= 1e-9 * want.abs(),
                    "{key:?} {name}: {got} vs {want}"
                );
            }
        }
    }
}

/// Row `i` of `batch` as its own batch of merge keys and partial state.
fn one_partial(batch: &RecordBatch, i: usize, state: &[u8]) -> RecordBatch {
    let (
        Some(ColumnArray::UInt64 { values: ids, .. }),
        Some(ColumnArray::UInt8 { values: res, .. }),
    ) = (batch.columns.first(), batch.column_by_name("resolution"))
    else {
        panic!("unexpected key columns");
    };
    RecordBatch::try_new(
        Arc::new(dggs_stream_core::columnar::partial_state_schema(
            GridKind::H3,
        )),
        vec![
            ColumnArray::UInt8 {
                values: vec![res[i]],
                validity: None,
            },
            ColumnArray::UInt64 {
                values: vec![ids[i]],
                validity: None,
            },
            ColumnArray::Binary {
                values: vec![state.to_vec()],
                validity: None,
            },
        ],
    )
    .unwrap()
}
