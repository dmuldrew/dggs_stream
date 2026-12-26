//! Ground-area scans with sub-pixel sampling and quantiles, and of projected and rotated
//! rasters, against references computed here or by PROJ and GeographicLib.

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
use dggs_stream_core::crs::transformer::CrsTransformer;
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
use dggs_stream_core::raster::geotransform::GeoTransform;
use dggs_stream_core::raster::ground_area::PixelAreas;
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
            scan_mosaic(&path, &config, &names)
        } else {
            scan(&path, &config, &names)
        };
        assert!(rows.len() > 2);
        for row in rows.values() {
            assert_eq!(row, &[7.25, 7.25, 7.25, 0.0].map(Some));
        }
    }
}

fn scan_mosaic(path: &std::path::Path, config: &MultiResolutionConfig, names: &[&str]) -> Rows {
    let mosaic = MosaicReader::from_single_reader(
        GeoTiffStreamReader::open(path).unwrap(),
        config.bbox,
        config.custom_crs.as_deref(),
    )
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
    let clipped = scan_mosaic(&path, &config, &names);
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
        assert_same(
            &scan_partitioned(&path, &config, 6, &names),
            &single,
            &names,
        );
        // The states of a projection without quantile columns still merge into quantiles.
        let boundary = merge_boundary_cells(&path, &config, 6, 8, &names, &mut Rows::new());
        assert!(!boundary.is_empty());
        for (key, values) in &boundary {
            let want = Rows::from([(*key, single[key].clone())]);
            assert_same(&Rows::from([(*key, values.clone())]), &want, &names);
        }
    }
}

/// Scan `path` in partitions of `target_chunks` and merge their boundary cells.
fn scan_partitioned(
    path: &std::path::Path,
    config: &MultiResolutionConfig,
    target_chunks: usize,
    names: &[&str],
) -> Rows {
    let columns = ground_area_schema_with_quantiles(config.grid, &config.quantiles)
        .fields
        .len();
    let mut rows = Rows::new();
    let boundary = merge_boundary_cells(path, config, target_chunks, columns, names, &mut rows);
    assert!(!rows.is_empty());
    rows.extend(boundary);
    rows
}

/// Scan `path` in partitions, projecting the first `columns` columns, and return its merged
/// boundary cells. The cells a partition completes go to `complete` when their `names` are
/// among the columns.
fn merge_boundary_cells(
    path: &std::path::Path,
    config: &MultiResolutionConfig,
    target_chunks: usize,
    columns: usize,
    names: &[&str],
    complete: &mut Rows,
) -> Rows {
    let mosaic = Arc::new(
        MosaicReader::open(&[path.to_path_buf()], None, None, OverlapRule::Cutline).unwrap(),
    );
    let plan = plan_partitions(&mosaic, target_chunks).unwrap();
    assert!(plan.len() > 1);
    let mut partials = Vec::new();
    for partition in plan {
        let mut part = config.clone();
        part.partition = Some(partition);
        let reader = GroundAreaBatchReader::open_mosaic(
            Arc::clone(&mosaic),
            &part,
            (0..columns).collect(),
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
            if names
                .iter()
                .all(|name| batch.column_by_name(name).is_some())
            {
                collect(complete, &batch, names, is_final);
            }
            for (i, state) in values.iter().enumerate() {
                if !is_final(i) {
                    partials.push(one_partial(&batch, i, state));
                }
            }
        }
    }
    assert!(!partials.is_empty());
    let mut rows = Rows::new();
    let (_, merged) =
        merge_partial_batches_for(PartialScanKind::GroundArea, &partials, config, None, 64)
            .unwrap();
    for batch in &merged {
        collect(&mut rows, batch, names, |_| true);
    }
    rows
}

fn assert_same(got: &Rows, want: &Rows, names: &[&str]) {
    assert_eq!(got.len(), want.len());
    for (key, want) in want {
        for ((got, want), name) in got[key].iter().zip(want).zip(names) {
            let (got, want) = (got.unwrap(), want.unwrap());
            assert!(
                (got - want).abs() <= 1e-9 * want.abs(),
                "{key:?} {name}: {got} vs {want}"
            );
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

// ---------------------------------------------------------------------------------------
// Projected, rotated and sheared rasters
// ---------------------------------------------------------------------------------------

#[test]
fn pixel_areas_match_geodesic_polygons() {
    // PROJ 9 takes 1,000 points on each edge of the pixel to WGS84 and GeographicLib
    // measures the geodesic polygon through them, extrapolated from 250 and 1,000 points.
    #[rustfmt::skip]
    let cases = [
        ("UTM 32N", "EPSG:32632", [300000.0, 1000.0, 0.0, 5900000.0, 0.0, -1000.0], (150, 70), 1.0007402585e+06),
        ("UTM 33S fine", "EPSG:32733", [500000.0, 2.0, 0.0, 6400000.0, 0.0, -2.0], (1000, 3000), 4.0032009038e+00),
        ("CONUS Albers", "EPSG:5070", [-2356000.0, 30000.0, 0.0, 3172000.0, 0.0, -30000.0], (20, 60), 9.0000000001e+08),
        ("Alaska Albers across 180", "EPSG:3338", [-2200000.0, 2000.0, 0.0, 500000.0, 0.0, -2000.0], (75, 20), 4.0000000002e+06),
        ("Arctic stereo holding the pole", "EPSG:3413", [-37500.0, 25000.0, 0.0, 37500.0, 0.0, -25000.0], (1, 1), 6.6445099294e+08),
        ("Antarctic stereo corner at the pole", "EPSG:3031", [-50000.0, 25000.0, 0.0, 50000.0, 0.0, -25000.0], (2, 2), 6.6047780341e+08),
        ("Antarctic stereo across 180", "EPSG:3031", [-12500.0, 25000.0, 0.0, -3000000.0, 0.0, 25000.0], (0, 10), 6.0093742355e+08),
        ("rotated and sheared UTM", "EPSG:32632", [400000.0, 800.0, 300.0, 6000000.0, -250.0, -900.0], (40, 55), 6.4547516736e+05),
        ("rotated lon/lat", "EPSG:4326", [178.0, 0.4, 0.15, 72.0, 0.1, -0.3], (4, 5), 5.5306943242e+08),
        ("coarse sheared lon/lat", "EPSG:4326", [-20.0, 5.0, 1.0, 60.0, 0.5, -4.0], (3, 14), 2.5175956167e+11),
        ("Web Mercator", "EPSG:3857", [0.0, 10000.0, 0.0, 8400000.0, 0.0, -10000.0], (7, 3), 2.5320648160e+07),
    ];
    for (name, crs, gt, (col, row), want) in cases {
        let gt = GeoTransform::from_gdal_array(gt);
        let crs = CrsTransformer::from_crs_or_epsg(None, Some(crs)).unwrap();
        let areas = PixelAreas::new(&gt, &crs);
        let got = areas.pixel_area(col, row).unwrap();
        // PROJ's own nanometers matter for the 2 m pixel.
        let tolerance = if want < 10.0 { 1e-6 } else { 2e-9 };
        assert!(
            (got / want - 1.0).abs() < tolerance,
            "{name}: {got} vs {want}"
        );
        // Areas read along a row, mostly interpolated, equal those measured alone.
        for c in (0..200).step_by(23) {
            let Ok(along) = areas.pixel_area(c, row) else {
                continue;
            };
            let moved = GeoTransform {
                c0: gt.c0 + c as f64 * gt.a,
                f0: gt.f0 + c as f64 * gt.d,
                ..gt
            };
            let alone = PixelAreas::new(&moved, &crs).pixel_area(0, row).unwrap();
            assert!(
                (along / alone - 1.0).abs() < tolerance.max(1e-8),
                "{name} column {c}: {along} vs {alone}"
            );
        }
    }
}

/// Write `value(col, row)` with a full affine geotransform and no CRS.
fn write_affine(
    path: &std::path::Path,
    (width, height): (u32, u32),
    gt: [f64; 6],
    value: impl Fn(u32, u32) -> f32,
) {
    use tiff::encoder::{colortype, TiffEncoder};
    let mut encoder = TiffEncoder::new(std::fs::File::create(path).unwrap()).unwrap();
    let mut image = encoder
        .new_image::<colortype::Gray32Float>(width, height)
        .unwrap();
    let mut matrix = [0.0; 16];
    (matrix[0], matrix[1], matrix[3]) = (gt[1], gt[2], gt[0]);
    (matrix[4], matrix[5], matrix[7]) = (gt[4], gt[5], gt[3]);
    matrix[15] = 1.0;
    image
        .encoder()
        .write_tag(tiff::tags::Tag::ModelTransformationTag, &matrix[..])
        .unwrap();
    let data: Vec<f32> = (0..width * height)
        .map(|i| value(i % width, i / width))
        .collect();
    image.write_data(&data).unwrap();
}

/// Rasters of 60 by 50 pixels, with an H3 resolution of similar cells.
#[rustfmt::skip]
const RASTERS: [(&str, &str, [f64; 6], u8); 7] = [
    ("UTM 32N", "EPSG:32632", [300e3, 1000.0, 0.0, 5900e3, 0.0, -1000.0], 7),
    ("CONUS Albers", "EPSG:5070", [-2000e3, 9000.0, 0.0, 2900e3, 0.0, -9000.0], 5),
    ("Alaska Albers across 180", "EPSG:3338", [-2200e3, 2000.0, 0.0, 500e3, 0.0, -2000.0], 6),
    ("Antarctic stereo across 180", "EPSG:3031", [-90e3, 3000.0, 0.0, -2500e3, 0.0, 3000.0], 6),
    ("rotated and sheared UTM", "EPSG:32632", [400e3, 800.0, 300.0, 6000e3, -250.0, -900.0], 7),
    ("rotated lon/lat across 180", "EPSG:4326", [175.0, 0.2, 0.05, 72.0, 0.04, -0.1], 4),
    ("south-up lon/lat", "EPSG:4326", [5.0, 0.1, 0.0, 60.0, 0.0, 0.1], 5),
];

fn sum(rows: &Rows, column: usize) -> f64 {
    rows.values().map(|r| r[column].unwrap()).sum()
}

#[test]
fn scans_of_any_raster_keep_its_footprint_area() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("affine.tif");
    let (width, height) = (60u32, 50u32);
    let value = |c: u32, r: u32| (1 + c % 5 + r % 3) as f32;
    let names = ["pixel_count", "retained_area_m2", "area_weighted_sum"];
    for (name, code, gt, res) in RASTERS {
        write_affine(&path, (width, height), gt, value);
        let transform = GeoTransform::from_gdal_array(gt);
        let crs = CrsTransformer::from_crs_or_epsg(None, Some(code)).unwrap();
        let areas = PixelAreas::new(&transform, &crs);
        let (mut footprint, mut integral) = (0.0, 0.0);
        for r in 0..height {
            for c in 0..width {
                let area = areas.pixel_area(c as usize, r as usize).unwrap();
                footprint += area;
                integral += area * f64::from(value(c, r));
            }
        }
        for grid in GridKind::ALL {
            let res = match grid {
                GridKind::H3 => res,
                GridKind::S2 => res + 5,
                _ => res + 4,
            };
            let mut config = MultiResolutionConfig::single(res).with_grid(grid);
            config.custom_crs = Some(code.into());
            for (transfer, sampling) in [
                (TransferMode::AssignCenters, SamplingPattern::center()),
                (TransferMode::AssignCenters, SamplingPattern::rgss()),
                (TransferMode::OVERLAY, SamplingPattern::center()),
            ] {
                config.transfer = transfer;
                config.sampling = sampling;
                let rows = scan_mosaic(&path, &config, &names);
                assert!(rows.len() > 20, "{name} {grid:?}: {}", rows.len());
                for (got, want) in [
                    (sum(&rows, 0), f64::from(width * height)),
                    (sum(&rows, 1), footprint),
                    (sum(&rows, 2), integral),
                ] {
                    assert!(
                        (got / want - 1.0).abs() < 1e-8,
                        "{name} {grid:?} {transfer:?}: {got} vs {want}"
                    );
                }
            }
        }
    }
}

#[test]
fn overlay_of_projected_rasters_measures_whole_cells() {
    let dir = TempDir::new().unwrap();
    let (projected, geographic) = (dir.path().join("p.tif"), dir.path().join("g.tif"));
    // The same ground in lon/lat, where each overlap's area is exact.
    for (raster, west, north, step) in [
        (RASTERS[0], 5.8, 53.4, 0.01),
        (RASTERS[4], 7.4, 54.3, 0.01),
        (RASTERS[6], 4.9, 65.1, 0.05),
    ] {
        let (name, code, gt, res) = raster;
        TestGeoTiffBuilder::new(140, 120)
            .origin(west, north)
            .pixel_size(step)
            .epsg(4326)
            .write_constant(&geographic, 1.0f32)
            .unwrap();
        let mut config = MultiResolutionConfig::single(res);
        config.transfer = TransferMode::OVERLAY;
        let area = |path: &std::path::Path, config: &MultiResolutionConfig| -> HashMap<_, f64> {
            scan_mosaic(path, config, &["retained_area_m2"])
                .into_iter()
                .map(|(key, row)| (key, row[0].unwrap()))
                .collect()
        };
        let exact = area(&geographic, &config);
        config.custom_crs = Some(code.into());
        write_affine(&projected, (60, 50), gt, |_, _| 1.0);
        let cells = area(&projected, &config);
        // A cell is whole when four more pixels on every side add nothing to it.
        let mut wider = gt;
        wider[0] -= 4.0 * (gt[1] + gt[2]);
        wider[3] -= 4.0 * (gt[4] + gt[5]);
        write_affine(&projected, (68, 58), wider, |_, _| 1.0);
        let wide = area(&projected, &config);
        let mut whole = 0;
        for (key, got) in &cells {
            if (wide[key] / got - 1.0).abs() < 1e-9 {
                let want = exact[key];
                assert!((got / want - 1.0).abs() < 1e-6, "{name}: {got} vs {want}");
                whole += 1;
            }
        }
        assert!(whole > 15, "{name}: {whole} whole cells of {}", cells.len());
    }
}

#[test]
fn projected_ground_area_scans_select_a_bbox_and_merge_partitions() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("utm.tif");
    let crs = Crs::Utm10n {
        easting: 540_000.0,
        northing: 4_190_000.0,
        pixel_m: 100.0,
    };
    write_tiled(&path, (96, 80), (16, 16), crs, "-9999", |c, r| {
        (1 + (c * 3 + r) % 11) as f32
    });
    let gt = GeoTransform::from_gdal_array([540e3, 100.0, 0.0, 4190e3, 0.0, -100.0]);
    let utm = CrsTransformer::from_epsg_code(32610).unwrap();
    let areas = PixelAreas::new(&gt, &utm);
    let names = ["pixel_count", "retained_area_m2", "area_weighted_mean"];
    let mut config = MultiResolutionConfig::single(8);

    // A box takes the pixels whose centers it holds, whole.
    let bbox = [-122.51, 37.80, -122.47, 37.83];
    let (mut pixels, mut area) = (0.0, 0.0);
    for r in 0..80 {
        for c in 0..96 {
            let (x, y) = gt.pixel_center_to_coord(c, r);
            let (lon, lat) = utm.transform_point(x, y).unwrap();
            if (bbox[0]..=bbox[2]).contains(&lon) && (bbox[1]..=bbox[3]).contains(&lat) {
                pixels += 1.0;
                area += areas.pixel_area(c, r).unwrap();
            }
        }
    }
    assert!(pixels > 100.0);
    config.bbox = Some(bbox);
    for transfer in [TransferMode::AssignCenters, TransferMode::OVERLAY] {
        config.transfer = transfer;
        let rows = scan_mosaic(&path, &config, &names);
        assert!((sum(&rows, 0) - pixels).abs() < 1e-6, "{transfer:?}");
        assert!((sum(&rows, 1) / area - 1.0).abs() < 1e-8, "{transfer:?}");
    }

    config.bbox = None;
    config.transfer = TransferMode::AssignCenters;
    let single = scan(&path, &config, &names);
    assert_same(
        &scan_partitioned(&path, &config, 5, &names),
        &single,
        &names,
    );
}

#[test]
fn ground_area_scans_refuse_rasters_without_a_crs() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("nowhere.tif");
    write_affine(&path, (4, 4), [0.0, 1.0, 0.0, 4.0, 0.0, -1.0], |_, _| 1.0);
    let config = MultiResolutionConfig::single(3).with_transfer(TransferMode::AssignCenters);
    let err = GroundAreaBatchReader::open(
        GeoTiffStreamReader::open(&path).unwrap(),
        &config,
        vec![0],
        64,
        None,
    )
    .err()
    .unwrap()
    .to_string();
    assert!(err.contains("CRS"), "{err}");
}

#[test]
fn cells_across_the_antimeridian_keep_their_area_in_any_row_order() {
    // Pixels all the way round the globe, so a cell across the antimeridian reaches the same
    // pixel from both sides. Listed north to south the overlaps are exact; south to north
    // they go the way of projected rasters, by the moments of each part.
    let dir = TempDir::new().unwrap();
    let (down, up) = (dir.path().join("down.tif"), dir.path().join("up.tif"));
    let (rows, step) = (120u32, 1.0);
    let value = |r: u32| (1 + r % 7) as f32;
    let north_up = [-180.0, 360.0, 0.0, 60.0, 0.0, -step];
    write_affine(&down, (1, rows), north_up, |_, r| value(r));
    let south_up = [-180.0, 360.0, 0.0, -60.0, 0.0, step];
    write_affine(&up, (1, rows), south_up, |_, r| value(rows - 1 - r));
    let gt = GeoTransform::from_gdal_array(north_up);
    let areas = PixelAreas::new(&gt, &CrsTransformer::Wgs84Identity);
    let band: f64 = (0..rows as usize)
        .map(|r| areas.pixel_area(0, r).unwrap())
        .sum();
    let names = ["retained_area_m2", "area_weighted_sum"];
    for grid in GridKind::ALL {
        let res = if grid == GridKind::H3 { 3 } else { 6 };
        let mut config = MultiResolutionConfig::single(res).with_grid(grid);
        config.custom_crs = Some("EPSG:4326".into());
        config.transfer = TransferMode::OVERLAY;
        let up = scan_mosaic(&up, &config, &names);
        let down = scan_mosaic(&down, &config, &names);
        for rows in [&up, &down] {
            let total = sum(rows, 0);
            assert!((total / band - 1.0).abs() < 1e-6, "{grid:?}: {total}");
        }
        assert_eq!(up.len(), down.len());
        for (key, want) in &down {
            for (got, want) in up[key].iter().zip(want) {
                let (got, want) = (got.unwrap(), want.unwrap());
                assert!(
                    (got / want - 1.0).abs() < 1e-3,
                    "{grid:?} {key:?}: {got} vs {want}"
                );
            }
        }
    }
}

#[test]
fn ground_area_overlays_refuse_the_options_of_the_other_kind() {
    use dggs_stream_core::aggregator::remap::CategoryRemapper;
    use dggs_stream_core::transfer::{
        scan_ground_area_categorical_overlay, scan_ground_area_overlay,
    };

    let dir = TempDir::new().unwrap();
    let path = latitude_raster(&dir, 10.0, 0.1);
    let mut plain = MultiResolutionConfig::single(3);
    plain.transfer = TransferMode::OVERLAY;
    let with = |change: &dyn Fn(&mut MultiResolutionConfig)| {
        let mut config = plain.clone();
        change(&mut config);
        config
    };
    let open = || GeoTiffStreamReader::open(&path).unwrap();
    assert!(scan_ground_area_overlay(open(), &plain).is_ok());
    assert!(scan_ground_area_categorical_overlay(open(), &plain).is_ok());
    // Each is refused alone, not only together with the others.
    for config in [
        with(&|c| c.min_mean = Some(1.0)),
        with(&|c| c.max_mean = Some(1.0)),
        with(&|c| c.quantiles = QuantileTarget::parse_list("p50").unwrap()),
    ] {
        let error = scan_ground_area_categorical_overlay(open(), &config);
        let error = error.err().unwrap().to_string();
        assert!(error.contains("continuous scans only"), "{error}");
        assert!(scan_ground_area_overlay(open(), &config).is_ok());
    }
    for config in [
        with(&|c| c.min_majority_fraction = Some(0.5)),
        with(&|c| c.remapper = Some(Arc::new(CategoryRemapper::parse("1:2").unwrap()))),
    ] {
        let error = scan_ground_area_overlay(open(), &config);
        let error = error.err().unwrap().to_string();
        assert!(error.contains("categorical"), "{error}");
        assert!(scan_ground_area_categorical_overlay(open(), &config).is_ok());
    }
}
