//! Partitioned scans (`MultiResolutionConfig::partition`) must reproduce a single scan.
//!
//! Each case scans a raster or mosaic once as a whole and once as every partition of a
//! plan, merging the partitions' partial cells, and requires the same cells with the same
//! statistics (up to floating-point summation order). Cases cover tiled and striped
//! layouts, geographic and projected CRSs, mosaics under every overlap rule, quantiles,
//! categorical data, filters and spilling.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dggs_stream_core::aggregator::accumulator::ContinuousAccumulator;
use dggs_stream_core::aggregator::area_accumulator::AreaAccumulator;
use dggs_stream_core::aggregator::categorical::CategoricalAccumulator;
use dggs_stream_core::aggregator::multi_horizon::area_continuous::{
    scan_ground_area, GroundAreaKernel,
};
use dggs_stream_core::aggregator::multi_horizon::{
    decode_partial_state, encode_partial_state, plan_partitions, MultiCategoricalHorizonStreamer,
    MultiResolutionConfig, MultiScanHorizonStreamer, QuantileTarget, ScanPartition,
};
use dggs_stream_core::aggregator::sampling::SamplingPattern;
use dggs_stream_core::columnar::ground_area::{ground_area_schema, GroundAreaBatchReader};
use dggs_stream_core::columnar::{
    merge_partial_batches, merge_partial_batches_for, ColumnArray, PartialScanKind,
    PartitionedBatchReader, RecordBatch, PARTIAL_STATE_COLUMN,
};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
use dggs_stream_core::raster::mosaic::{MosaicReader, OverlapRule};
use dggs_stream_core::transfer::TransferMode;

use crate::helpers::{write_geotiff, write_tiled, Crs, Layout};

/// Generous bound for decoded partial states in these tests.
const STATE_LIMIT: usize = 64 << 20;

// -----------------------------------------------------------------------------------------
// Fixture values
// -----------------------------------------------------------------------------------------

/// Smooth surface with texture, and a sprinkling of NoData (-9999).
fn surface(x: u32, y: u32) -> f32 {
    if (x * 7 + y * 3).is_multiple_of(101) {
        return -9999.0;
    }
    let (fx, fy) = (x as f32, y as f32);
    100.0 + 50.0 * (fx / 17.0).sin() * (fy / 23.0).cos() + ((x * 31 + y * 17) % 13) as f32
}

/// Patchy land-cover classes 1..=5, with NoData (0).
fn classes(x: u32, y: u32) -> u8 {
    if (x * 5 + y * 11).is_multiple_of(89) {
        return 0;
    }
    (((x / 9) + (y / 13) + (x * y / 400)) % 5 + 1) as u8
}

const SF: Crs = Crs::Geographic {
    lon: -122.45,
    lat: 37.80,
    pixel_deg: 0.0005,
};

fn open(paths: &[PathBuf], rule: OverlapRule) -> MosaicReader {
    MosaicReader::open(paths, None, None, rule).unwrap()
}

// -----------------------------------------------------------------------------------------
// Single vs partitioned scans
// -----------------------------------------------------------------------------------------

type Cells<A> = BTreeMap<(u8, u64), A>;

/// Aggregation results of one run plus the partition statistics.
struct Run<A> {
    cells: Cells<A>,
    partitions: usize,
    interior: u64,
    boundary: u64,
}

fn insert_unique<A>(cells: &mut Cells<A>, key: (u8, u64), acc: A, what: &str) {
    assert!(
        cells.insert(key, acc).is_none(),
        "cell {key:?} emitted twice ({what})"
    );
}

fn single_continuous(
    paths: &[PathBuf],
    rule: OverlapRule,
    config: &MultiResolutionConfig,
) -> Cells<ContinuousAccumulator> {
    let cfg = config.clone().with_transfer(TransferMode::AssignCenters);
    let mut s = MultiScanHorizonStreamer::new_mosaic(Arc::new(open(paths, rule)), &cfg).unwrap();
    let mut cells = Cells::new();
    while s
        .drain_completed_into(1024, |_, r| {
            insert_unique(
                &mut cells,
                (r.resolution, r.cell_id),
                r.accumulator,
                "single scan",
            )
        })
        .unwrap()
        > 0
    {}
    cells
}

/// Scan every partition of a plan, pass each partial state through its byte encoding
/// (as a distributed engine would), merge the partials and combine with interior cells.
fn partitioned_continuous(
    paths: &[PathBuf],
    rule: OverlapRule,
    config: &MultiResolutionConfig,
    target_chunks: usize,
) -> Run<ContinuousAccumulator> {
    let plan = plan_partitions(&open(paths, rule), target_chunks).unwrap();
    let mut merger = MultiScanHorizonStreamer::partial_merger(config);
    let mut cells = Cells::new();
    let (mut interior, mut boundary) = (0, 0);
    for partition in &plan {
        // Ship the partition as JSON and reopen the mosaic, like a remote worker.
        let partition = ScanPartition::from_json(&partition.to_json()).unwrap();
        let mut cfg = config.clone();
        cfg.partition = Some(partition);
        let mut s =
            MultiScanHorizonStreamer::new_mosaic(Arc::new(open(paths, rule)), &cfg).unwrap();
        let mut partials = Vec::new();
        while s
            .drain_partitioned_into(
                512,
                |_, r| {
                    insert_unique(
                        &mut cells,
                        (r.resolution, r.cell_id),
                        r.accumulator,
                        "interior",
                    )
                },
                |p| {
                    partials.push((
                        p.resolution,
                        p.cell_id,
                        encode_partial_state(&p.accumulator),
                    ))
                },
            )
            .unwrap()
            > 0
        {}
        let (i, b) = s.partition_cell_counts().unwrap();
        assert_eq!(b as usize, partials.len());
        (interior, boundary) = (interior + i, boundary + b);
        for (res, h3, state) in partials {
            merger.push_encoded(res, h3, &state, STATE_LIMIT).unwrap();
        }
    }
    for r in merger.finish().unwrap() {
        insert_unique(
            &mut cells,
            (r.resolution, r.cell_id),
            r.accumulator,
            "interior and merged",
        );
    }
    Run {
        cells,
        partitions: plan.len(),
        interior,
        boundary,
    }
}

fn single_categorical(
    paths: &[PathBuf],
    config: &MultiResolutionConfig,
) -> Cells<CategoricalAccumulator> {
    let mosaic = Arc::new(open(paths, OverlapRule::Cutline));
    let cfg = config.clone().with_transfer(TransferMode::AssignCenters);
    let mut s = MultiCategoricalHorizonStreamer::new_mosaic(mosaic, &cfg).unwrap();
    let mut cells = Cells::new();
    while s
        .drain_completed_into(1024, |_, r| {
            insert_unique(
                &mut cells,
                (r.resolution, r.cell_id),
                r.accumulator,
                "single scan",
            )
        })
        .unwrap()
        > 0
    {}
    cells
}

fn partitioned_categorical(
    paths: &[PathBuf],
    config: &MultiResolutionConfig,
    target_chunks: usize,
) -> Run<CategoricalAccumulator> {
    let plan = plan_partitions(&open(paths, OverlapRule::Cutline), target_chunks).unwrap();
    let mut merger = MultiCategoricalHorizonStreamer::partial_merger(config);
    let mut cells = Cells::new();
    let (mut interior, mut boundary) = (0, 0);
    for partition in &plan {
        let mut cfg = config.clone();
        cfg.partition = Some(partition.clone());
        let mosaic = Arc::new(open(paths, OverlapRule::Cutline));
        let mut s = MultiCategoricalHorizonStreamer::new_mosaic(mosaic, &cfg).unwrap();
        let mut partials = Vec::new();
        while s
            .drain_partitioned_into(
                512,
                |_, r| {
                    insert_unique(
                        &mut cells,
                        (r.resolution, r.cell_id),
                        r.accumulator,
                        "interior",
                    )
                },
                |p| {
                    partials.push((
                        p.resolution,
                        p.cell_id,
                        encode_partial_state(&p.accumulator),
                    ))
                },
            )
            .unwrap()
            > 0
        {}
        let (i, b) = s.partition_cell_counts().unwrap();
        (interior, boundary) = (interior + i, boundary + b);
        for (res, h3, state) in partials {
            merger.push_encoded(res, h3, &state, STATE_LIMIT).unwrap();
        }
    }
    for r in merger.finish().unwrap() {
        insert_unique(
            &mut cells,
            (r.resolution, r.cell_id),
            r.accumulator,
            "interior and merged",
        );
    }
    Run {
        cells,
        partitions: plan.len(),
        interior,
        boundary,
    }
}

/// Equal up to floating-point summation order.
fn close(a: f64, b: f64, what: &str, key: (u8, u64)) {
    let tol = 1e-9 * a.abs().max(b.abs()).max(1.0);
    assert!(
        (a - b).abs() <= tol || (a.is_nan() && b.is_nan()),
        "{what} differs for cell {key:?}: single {a}, partitioned {b}"
    );
}

fn assert_same_continuous(
    single: &Cells<ContinuousAccumulator>,
    run: &Run<ContinuousAccumulator>,
    quantiles: &[f64],
) {
    assert!(!single.is_empty());
    let missing: Vec<_> = single
        .keys()
        .filter(|k| !run.cells.contains_key(k))
        .take(5)
        .collect();
    let extra: Vec<_> = run
        .cells
        .keys()
        .filter(|k| !single.contains_key(k))
        .take(5)
        .collect();
    assert!(
        missing.is_empty() && extra.is_empty(),
        "cell sets differ: missing {missing:?}, extra {extra:?} ({} vs {})",
        single.len(),
        run.cells.len()
    );
    for (key, a) in single {
        let b = &run.cells[key];
        close(a.count, b.count, "count", *key);
        close(a.sum, b.sum, "sum", *key);
        close(a.min, b.min, "min", *key);
        close(a.max, b.max, "max", *key);
        close(a.mean(), b.mean(), "mean", *key);
        close(a.sum_w2, b.sum_w2, "sum_w2", *key);
        close(a.variance(), b.variance(), "variance", *key);
        assert_eq!(
            a.quantiles.is_some(),
            b.quantiles.is_some(),
            "sketch presence for {key:?}"
        );
        for &q in quantiles {
            close(a.quantile(q), b.quantile(q), &format!("p{q}"), *key);
        }
    }
}

fn assert_same_categorical(
    single: &Cells<CategoricalAccumulator>,
    run: &Run<CategoricalAccumulator>,
) {
    assert!(!single.is_empty());
    assert_eq!(
        single.keys().collect::<Vec<_>>(),
        run.cells.keys().collect::<Vec<_>>(),
        "cell sets differ"
    );
    for (key, a) in single {
        let b = &run.cells[key];
        close(a.total_count, b.total_count, "total_count", *key);
        let mut classes_a = Vec::new();
        a.for_each_class(|k, v| classes_a.push((k, v)));
        classes_a.sort_by_key(|&(k, _)| k);
        for (k, v) in classes_a {
            close(v, b.get_class_count(k), &format!("class {k}"), *key);
        }
        assert_eq!(
            a.unique_classes(),
            b.unique_classes(),
            "unique classes for {key:?}"
        );
        assert_eq!(a.majority().0, b.majority().0, "majority class for {key:?}");
        close(a.shannon_entropy(), b.shannon_entropy(), "entropy", *key);
    }
}

fn quantile_config(resolutions: Vec<u8>) -> MultiResolutionConfig {
    let mut config = MultiResolutionConfig::new(resolutions);
    config.quantiles = vec![
        QuantileTarget::Percentile(0.5, "p50".into()),
        QuantileTarget::Percentile(0.9, "p90".into()),
    ];
    config
}

#[test]
fn tiled_geographic_continuous_matches_single_scan() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sf.tif");
    // 10 x 7 tiles with partial edge tiles.
    write_tiled(&path, (300, 220), (32, 32), SF, "-9999", surface);
    let paths = vec![path];
    let config = quantile_config(vec![7, 8, 9]);
    let single = single_continuous(&paths, OverlapRule::Cutline, &config);

    let mut prev_partitions = 0;
    for target in [10_000, 20, 7, 3, 1] {
        let run = partitioned_continuous(&paths, OverlapRule::Cutline, &config, target);
        assert_same_continuous(&single, &run, &[0.5, 0.9]);
        assert!(
            run.partitions > prev_partitions,
            "target {target}: {} partitions",
            run.partitions
        );
        prev_partitions = run.partitions;
        if run.partitions == 1 {
            assert_eq!(run.boundary, 0, "a single partition has no boundary cells");
        } else {
            assert!(run.boundary > 0, "target {target}: no boundary cells");
        }
    }
}

#[test]
fn tiled_geographic_continuous_matches_single_scan_on_all_grids() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sf.tif");
    write_tiled(&path, (300, 220), (32, 32), SF, "-9999", surface);
    let paths = vec![path];
    // Resolutions are chosen so every grid has several cells inside each raster
    // partition while still crossing partition boundaries.
    for (grid, res) in [
        (GridKind::H3, 8),
        (GridKind::A5, 11),
        (GridKind::S2, 13),
        (GridKind::Healpix, 12),
    ] {
        let mut config = MultiResolutionConfig::new(vec![res]);
        config.grid = grid;
        let single = single_continuous(&paths, OverlapRule::Cutline, &config);
        let run = partitioned_continuous(&paths, OverlapRule::Cutline, &config, 3);
        assert!(run.partitions > 1, "{grid:?} used one partition");
        assert_same_continuous(&single, &run, &[]);
    }
}

#[test]
fn boundary_cells_stay_a_small_fraction_for_large_partitions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("big.tif");
    // 32 x 24 tiles of 16 px; res 9 cells span a few pixels.
    write_tiled(&path, (512, 384), (16, 16), SF, "-9999", surface);
    let paths = vec![path];
    let config = MultiResolutionConfig::new(vec![9]);
    let single = single_continuous(&paths, OverlapRule::Cutline, &config);
    // A handful of partitions of ~192 chunks (224 x 224 px) each.
    let run = partitioned_continuous(&paths, OverlapRule::Cutline, &config, 192);
    assert_same_continuous(&single, &run, &[]);
    assert!(run.partitions > 1);
    let fraction = run.boundary as f64 / (run.interior + run.boundary) as f64;
    eprintln!(
        "{} partitions, boundary fraction {fraction:.3}",
        run.partitions
    );
    assert!(fraction < 0.25, "boundary fraction {fraction:.3}");
}

#[test]
fn tiled_projected_continuous_matches_single_scan() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("utm.tif");
    let crs = Crs::Utm10n {
        easting: 550_000.0,
        northing: 4_180_000.0,
        pixel_m: 30.0,
    };
    write_tiled(&path, (320, 256), (64, 32), crs, "-9999", surface);
    let paths = vec![path];
    let config = MultiResolutionConfig::new(vec![8, 9]);
    let single = single_continuous(&paths, OverlapRule::Cutline, &config);
    for target in [2, 9] {
        let run = partitioned_continuous(&paths, OverlapRule::Cutline, &config, target);
        assert!(run.partitions > 1);
        assert_same_continuous(&single, &run, &[]);
    }
}

#[test]
fn striped_raster_partitions_by_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("striped.tif");
    write_geotiff(&path, (240, 181), Layout::Strips(8), SF, "-9999", surface);
    let paths = vec![path];
    let config = MultiResolutionConfig::new(vec![8, 9]);
    let single = single_continuous(&paths, OverlapRule::Cutline, &config);
    assert_eq!(open(&paths, OverlapRule::Cutline).chunk_refs.len(), 23);
    let run = partitioned_continuous(&paths, OverlapRule::Cutline, &config, 5);
    assert!(run.partitions > 2);
    assert_same_continuous(&single, &run, &[]);
}

#[test]
fn mosaics_match_single_scan_under_every_overlap_rule() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a.tif");
    let b = dir.path().join("b.tif");
    write_tiled(&a, (200, 160), (32, 32), SF, "-9999", surface);
    // Overlaps the first tile by 100 x 100 pixels, with a different tile size.
    let b_crs = Crs::Geographic {
        lon: -122.40,
        lat: 37.77,
        pixel_deg: 0.0005,
    };
    write_tiled(&b, (200, 160), (48, 40), b_crs, "-9999", |x, y| {
        surface(x + 100, y + 60) + 3.0
    });
    let paths = vec![a, b];
    let config = quantile_config(vec![8, 9]);
    for rule in [
        OverlapRule::Cutline,
        OverlapRule::First,
        OverlapRule::Average,
    ] {
        let single = single_continuous(&paths, rule, &config);
        for target in [4, 13, 1_000] {
            let run = partitioned_continuous(&paths, rule, &config, target);
            assert_same_continuous(&single, &run, &[0.5, 0.9]);
        }
    }
}

#[test]
fn filters_apply_to_merged_cells() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sf.tif");
    write_tiled(&path, (300, 220), (32, 32), SF, "-9999", surface);
    let paths = vec![path];
    let mut config = MultiResolutionConfig::new(vec![8, 9]);
    // Boundary cells split between partitions hold fewer samples each than in total, so
    // filtering partials would drop cells a single scan keeps.
    config.min_count = Some(12.0);
    config.min_mean = Some(95.0);
    config.max_mean = Some(140.0);
    let single = single_continuous(&paths, OverlapRule::Cutline, &config);
    let unfiltered = single_continuous(
        &paths,
        OverlapRule::Cutline,
        &MultiResolutionConfig::new(vec![8, 9]),
    );
    assert!(
        single.len() < unfiltered.len(),
        "filters must remove some cells"
    );
    for target in [3, 8] {
        let run = partitioned_continuous(&paths, OverlapRule::Cutline, &config, target);
        assert_same_continuous(&single, &run, &[]);
    }
}

#[test]
fn categorical_matches_single_scan() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("classes.tif");
    write_tiled(&path, (300, 220), (32, 32), SF, "0", classes);
    let paths = vec![path];
    let config = MultiResolutionConfig::new(vec![8, 9]);
    let single = single_categorical(&paths, &config);
    for target in [2, 6, 25] {
        let run = partitioned_categorical(&paths, &config, target);
        assert!(run.partitions > 1);
        assert_same_categorical(&single, &run);
    }

    let mut filtered = config.clone();
    filtered.min_count = Some(10.0);
    filtered.min_majority_fraction = Some(0.6);
    let single = single_categorical(&paths, &filtered);
    let run = partitioned_categorical(&paths, &filtered, 6);
    assert_same_categorical(&single, &run);
}

#[test]
fn spilling_partitions_match_single_scan() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sf.tif");
    write_tiled(&path, (300, 220), (32, 32), SF, "-9999", surface);
    let spill = tempfile::tempdir().unwrap();
    let paths = vec![path];
    let mut config = MultiResolutionConfig::new(vec![10]);
    config.aggregation_budget_bytes = 64 * 1024;
    config.spill_directory = Some(spill.path().to_path_buf());
    let single = single_continuous(&paths, OverlapRule::Cutline, &config);
    let run = partitioned_continuous(&paths, OverlapRule::Cutline, &config, 12);
    assert!(run.partitions > 1);
    assert_same_continuous(&single, &run, &[]);

    // The budget is small enough that a partition does spill.
    let mut cfg = config.clone();
    cfg.partition =
        Some(plan_partitions(&open(&paths, OverlapRule::Cutline), 12).unwrap()[0].clone());
    let mut s =
        MultiScanHorizonStreamer::new_mosaic(Arc::new(open(&paths, OverlapRule::Cutline)), &cfg)
            .unwrap();
    while s.drain_partitioned_into(512, |_, _| {}, |_| {}).unwrap() > 0 {}
    assert!(s.spill_run_count() > 0, "partition did not spill");
}

#[test]
fn fractional_sampling_variance_survives_spills_and_partitions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sf.tif");
    write_tiled(&path, (300, 220), (32, 32), SF, "-9999", surface);
    let spill = tempfile::tempdir().unwrap();
    let paths = vec![path];
    let mut config = MultiResolutionConfig::new(vec![9, 10]);
    config.sampling = SamplingPattern::rgss();
    config.aggregation_budget_bytes = 2 * 64 * 1024;
    config.spill_directory = Some(spill.path().to_path_buf());
    let single = single_continuous(&paths, OverlapRule::Cutline, &config);
    let run = partitioned_continuous(&paths, OverlapRule::Cutline, &config, 12);
    assert!(run.partitions > 1);
    assert_same_continuous(&single, &run, &[]);

    // Interior pixels contribute one unit observation, boundary pixels a fraction
    // of one, so sum(w^2) <= count with equality only for wholly interior cells.
    let mut unspilled = config.clone();
    unspilled.aggregation_budget_bytes = 1 << 30;
    unspilled.spill_directory = None;
    let reference = single_continuous(&paths, OverlapRule::Cutline, &unspilled);
    assert_eq!(reference.len(), single.len());
    let mut boundary = 0;
    for (key, a) in &reference {
        let b = &single[key];
        close(a.sum_w2, b.sum_w2, "spilled sum_w2", *key);
        close(a.variance(), b.variance(), "spilled variance", *key);
        assert!(a.sum_w2 <= a.count * (1.0 + 1e-12), "{key:?}");
        boundary += usize::from(a.sum_w2 < a.count);
    }
    assert!(boundary > 0, "some pixels straddle cells");
}

// -----------------------------------------------------------------------------------------
// Ground-area-weighted scans
// -----------------------------------------------------------------------------------------

fn single_ground_area(path: &Path, config: &MultiResolutionConfig) -> Cells<AreaAccumulator> {
    let cfg = config.clone().with_transfer(TransferMode::AssignCenters);
    let mut s = scan_ground_area(GeoTiffStreamReader::open(path).unwrap(), &cfg).unwrap();
    let mut cells = Cells::new();
    while !s.is_finished() {
        for r in s.fetch_next_batch(1024).unwrap() {
            insert_unique(
                &mut cells,
                (r.resolution, r.cell_id),
                r.accumulator,
                "single scan",
            );
        }
    }
    cells
}

/// Partition one raster, ship partial states as bytes and merge them with the
/// ground-area merger.
fn partitioned_ground_area(
    path: &Path,
    config: &MultiResolutionConfig,
    target_chunks: usize,
) -> (Run<AreaAccumulator>, u64) {
    let paths = [path.to_path_buf()];
    let plan = plan_partitions(&open(&paths, OverlapRule::Cutline), target_chunks).unwrap();
    let mut merger = GroundAreaKernel::partial_merger(config);
    let mut cells = Cells::new();
    let (mut interior, mut boundary, mut spills) = (0, 0, 0);
    for partition in &plan {
        let mut cfg = config.clone();
        cfg.partition = Some(ScanPartition::from_json(&partition.to_json()).unwrap());
        let mut s = scan_ground_area(GeoTiffStreamReader::open(path).unwrap(), &cfg).unwrap();
        let mut partials = Vec::new();
        while s
            .drain_partitioned_into(
                512,
                |_, r| {
                    insert_unique(
                        &mut cells,
                        (r.resolution, r.cell_id),
                        r.accumulator,
                        "interior",
                    )
                },
                |p| {
                    partials.push((
                        p.resolution,
                        p.cell_id,
                        encode_partial_state(&p.accumulator),
                    ))
                },
            )
            .unwrap()
            > 0
        {}
        let (i, b) = s.partition_cell_counts().unwrap();
        assert_eq!(b as usize, partials.len());
        (interior, boundary) = (interior + i, boundary + b);
        spills += s.spill_run_count() as u64;
        for (res, id, state) in partials {
            merger.push_encoded(res, id, &state, STATE_LIMIT).unwrap();
        }
    }
    for r in merger.finish().unwrap() {
        insert_unique(
            &mut cells,
            (r.resolution, r.cell_id),
            r.accumulator,
            "interior and merged",
        );
    }
    let run = Run {
        cells,
        partitions: plan.len(),
        interior,
        boundary,
    };
    (run, spills)
}

fn assert_same_ground_area(single: &Cells<AreaAccumulator>, run: &Run<AreaAccumulator>) {
    assert!(!single.is_empty());
    assert_eq!(
        single.keys().collect::<Vec<_>>(),
        run.cells.keys().collect::<Vec<_>>(),
        "cell sets differ"
    );
    for (key, a) in single {
        let b = &run.cells[key];
        close(a.pixel_count(), b.pixel_count(), "pixel_count", *key);
        close(a.retained_area_m2(), b.retained_area_m2(), "area", *key);
        close(a.area_weighted_sum(), b.area_weighted_sum(), "sum", *key);
        let (sa, sb) = (a.area_stats(), b.area_stats());
        close(sa.mean(), sb.mean(), "mean", *key);
        close(sa.min, sb.min, "min", *key);
        close(sa.max, sb.max, "max", *key);
        close(sa.sum_w2, sb.sum_w2, "sum_w2", *key);
        close(sa.variance(), sb.variance(), "variance", *key);
    }
}

#[test]
fn ground_area_partitions_match_single_scan() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sf.tif");
    write_tiled(&path, (300, 220), (32, 32), SF, "-9999", surface);
    for grid in [GridKind::H3, GridKind::S2, GridKind::Healpix, GridKind::A5] {
        let resolutions = match grid {
            GridKind::H3 => vec![7, 8, 9],
            GridKind::S2 => vec![13, 14],
            _ => vec![12, 13],
        };
        let config = MultiResolutionConfig::new(resolutions).with_grid(grid);
        let single = single_ground_area(&path, &config);
        for target in [10_000, 7, 1] {
            let (run, _) = partitioned_ground_area(&path, &config, target);
            assert_same_ground_area(&single, &run);
            if run.partitions == 1 {
                assert_eq!(run.boundary, 0, "{grid:?}: single partition");
            } else {
                assert!(run.boundary > 0, "{grid:?} target {target}: no boundary");
            }
        }
    }
}

#[test]
fn ground_area_partitions_filter_merged_states_and_spill() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sf.tif");
    write_tiled(&path, (300, 220), (32, 32), SF, "-9999", surface);
    let spill = tempfile::tempdir().unwrap();
    let mut config = MultiResolutionConfig::new(vec![8, 10]);
    config.aggregation_budget_bytes = 2 * 64 * 1024;
    config.spill_directory = Some(spill.path().to_path_buf());
    let unfiltered = single_ground_area(&path, &config);
    // Thresholds a boundary cell's share alone could fail or pass.
    config.min_count = Some(4.0);
    config.min_mean = Some(110.0);
    config.max_mean = Some(150.0);
    let single = single_ground_area(&path, &config);
    assert!(!single.is_empty() && single.len() < unfiltered.len());
    let (run, spills) = partitioned_ground_area(&path, &config, 12);
    assert!(run.partitions > 1 && run.boundary > 0);
    assert!(spills > 0, "no partition spilled");
    assert_same_ground_area(&single, &run);
}

#[test]
fn ground_area_merger_fails_on_overflowing_merged_state() {
    // Each share is valid on its own; their merged sum overflows f64.
    let mut big = AreaAccumulator::default();
    big.update_pixel(f64::MAX / 4.0, 1.0, 3.0).unwrap();
    let config = MultiResolutionConfig::single(5);
    let mut merger = GroundAreaKernel::partial_merger(&config);
    for _ in 0..2 {
        merger
            .push_encoded(
                5,
                0x85283473fffffff,
                &encode_partial_state(&big),
                STATE_LIMIT,
            )
            .unwrap();
    }
    let error = merger.finish().err().unwrap();
    assert!(error.to_string().contains("overflow"), "{error}");
}

// -----------------------------------------------------------------------------------------
// Plans, encoding and misuse
// -----------------------------------------------------------------------------------------

#[test]
fn plans_cover_every_chunk_once() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a.tif");
    let b = dir.path().join("b.tif");
    let c = dir.path().join("c.tif");
    write_tiled(&a, (300, 220), (32, 32), SF, "-9999", surface);
    write_tiled(&b, (64, 64), (32, 32), SF, "-9999", surface); // 4 chunks
    write_tiled(&c, (40, 40), (32, 32), SF, "-9999", surface); // 4 chunks
    let mosaic = open(&[a, b, c], OverlapRule::Cutline);
    for target in [1, 2, 5, 16, 70, 1_000] {
        let plan = plan_partitions(&mosaic, target).unwrap();
        let mut owners = vec![0u32; mosaic.chunk_refs.len()];
        for p in &plan {
            assert_eq!(p.count as usize, plan.len());
            for (i, chunk) in mosaic.chunk_refs.iter().enumerate() {
                if p.contains_chunk(&mosaic, chunk) {
                    owners[i] += 1;
                }
            }
            // Blocks are rounded to whole chunk rows and columns.
            assert!(
                p.chunk_count(&mosaic) <= 2 * target,
                "partition far over target"
            );
        }
        assert!(
            owners.iter().all(|&n| n == 1),
            "target {target}: chunk owners {owners:?}"
        );
    }
    // The two small tiles (8 chunks) share one partition when they fit.
    let plan = plan_partitions(&mosaic, 70).unwrap();
    assert!(plan
        .iter()
        .any(|p| p.blocks.iter().any(|b| b.tile_idx == 1)
            && p.blocks.iter().any(|b| b.tile_idx == 2)));
    assert!(plan_partitions(&mosaic, 0).is_err());
}

#[test]
fn partial_states_round_trip_and_reject_corruption() {
    let mut acc = ContinuousAccumulator::with_quantiles();
    for v in [1.0, 2.5, 7.0, -3.0, 0.0] {
        acc.update(v);
    }
    let bytes = encode_partial_state(&acc);
    assert_eq!(&bytes[..4], b"DGGP");
    let mut legacy = bytes.clone();
    legacy[..4].copy_from_slice(b"RH3P");
    assert!(decode_partial_state::<ContinuousAccumulator>(&legacy, STATE_LIMIT).is_err());
    let back: ContinuousAccumulator = decode_partial_state(&bytes, STATE_LIMIT).unwrap();
    assert_eq!(
        (back.count, back.sum, back.min, back.max),
        (acc.count, acc.sum, acc.min, acc.max)
    );
    assert_eq!(back.quantile(0.5), acc.quantile(0.5));

    // Fractional weights keep their sum of squares, and so the weighted variance.
    let mut weighted = ContinuousAccumulator::new_weighted(100.0, 0.4);
    weighted.update_weighted(200.0, 0.6);
    let back: ContinuousAccumulator =
        decode_partial_state(&encode_partial_state(&weighted), STATE_LIMIT).unwrap();
    assert_eq!(back, weighted);
    assert!((back.variance() - 5000.0).abs() < 1e-8);

    // Version 1 states lack sum(w^2) and are refused rather than misread.
    let mut v1 = bytes.clone();
    v1[4] = 1;
    assert!(decode_partial_state::<ContinuousAccumulator>(&v1, STATE_LIMIT).is_err());

    assert!(
        decode_partial_state::<ContinuousAccumulator>(&bytes[..bytes.len() - 1], STATE_LIMIT)
            .is_err()
    );
    assert!(decode_partial_state::<ContinuousAccumulator>(b"nope", STATE_LIMIT).is_err());
    let mut extra = bytes.clone();
    extra.push(0);
    assert!(decode_partial_state::<ContinuousAccumulator>(&extra, STATE_LIMIT).is_err());
    // A continuous state is not a categorical one.
    assert!(decode_partial_state::<CategoricalAccumulator>(&bytes, STATE_LIMIT).is_err());

    let mut cat = CategoricalAccumulator::new();
    cat.update(3);
    cat.update(3);
    cat.update(9);
    let back: CategoricalAccumulator =
        decode_partial_state(&encode_partial_state(&cat), STATE_LIMIT).unwrap();
    assert_eq!(back.get_class_count(3), 2.0);
    assert_eq!(back.total_count, 3.0);
}

#[test]
fn partitions_refuse_another_crs_or_bbox_with_the_same_chunks() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a.tif");
    write_tiled(&a, (300, 220), (32, 32), SF, "-9999", surface);
    let paths = std::slice::from_ref(&a);
    let opened = |bbox: Option<[f64; 4]>, crs: Option<&str>| {
        Arc::new(MosaicReader::open(paths, bbox, crs, OverlapRule::Cutline).unwrap())
    };
    let scan = |mosaic: Arc<MosaicReader>, partition: &ScanPartition| {
        let mut config = MultiResolutionConfig::new(vec![8]);
        config.partition = Some(partition.clone());
        MultiScanHorizonStreamer::new_mosaic(mosaic, &config).map(|_| ())
    };

    // A CRS override changes where every sample lands but not the chunk list.
    let planned = opened(None, Some("EPSG:4326"));
    let spec = plan_partitions(&planned, 8).unwrap().remove(0);
    let other_crs = opened(None, Some("+proj=longlat +datum=WGS84 +pm=1 +no_defs"));
    assert_eq!(other_crs.chunk_refs.len(), planned.chunk_refs.len());
    assert!(scan(Arc::clone(&other_crs), &spec).is_err());
    assert!(
        scan(opened(None, None), &spec).is_err(),
        "file CRS vs override"
    );
    assert!(scan(opened(None, Some("EPSG:4326")), &spec).is_ok());

    // Both boxes keep every chunk (the raster spans -122.45..-122.30, 37.69..37.80), but the
    // second clips the first pixel column, so their samples differ.
    let wide = [-123.0, 37.0, -122.0, 38.0];
    let clipped = [-122.4499, 37.0, -122.0, 38.0];
    let spec = plan_partitions(&opened(Some(wide), None), 8)
        .unwrap()
        .remove(0);
    let narrower = opened(Some(clipped), None);
    assert_eq!(
        narrower.chunk_refs.len(),
        opened(Some(wide), None).chunk_refs.len()
    );
    let err = scan(narrower, &spec).unwrap_err();
    assert!(err.to_string().contains("different mosaic"), "{err}");
    assert!(scan(opened(Some(wide), None), &spec).is_ok());
}

#[test]
fn partitions_refuse_other_mosaics_and_misuse() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a.tif");
    let b = dir.path().join("b.tif");
    write_tiled(&a, (300, 220), (32, 32), SF, "-9999", surface);
    write_tiled(&b, (300, 221), (32, 32), SF, "-9999", surface);
    let plan = plan_partitions(&open(std::slice::from_ref(&a), OverlapRule::Cutline), 8).unwrap();
    let mut config = MultiResolutionConfig::new(vec![8]);
    config.partition = Some(plan[0].clone());

    // Another raster, or the same one with another bbox, is a different mosaic.
    let other = Arc::new(open(&[b], OverlapRule::Cutline));
    assert!(MultiScanHorizonStreamer::new_mosaic(other, &config).is_err());
    let narrowed = MosaicReader::open(
        std::slice::from_ref(&a),
        Some([-122.45, 37.72, -122.40, 37.80]),
        None,
        OverlapRule::Cutline,
    )
    .unwrap();
    assert!(MultiScanHorizonStreamer::new_mosaic(Arc::new(narrowed), &config).is_err());

    // Compaction would need sibling groups that span partitions.
    let mut compact = config.clone();
    compact.compact_children = true;
    let mosaic = Arc::new(open(std::slice::from_ref(&a), OverlapRule::Cutline));
    assert!(MultiScanHorizonStreamer::new_mosaic(Arc::clone(&mosaic), &compact).is_err());

    // Record-only reads would drop partial cells.
    let mut s = MultiScanHorizonStreamer::new_mosaic(mosaic, &config).unwrap();
    assert!(s.drain_completed_into(16, |_, _| {}).is_err());

    // Tampered blocks are rejected.
    let mut bad = plan[0].clone();
    bad.blocks[0].col_end = 1_000;
    let mut cfg = MultiResolutionConfig::new(vec![8]);
    cfg.partition = Some(bad);
    let mosaic = Arc::new(open(&[a], OverlapRule::Cutline));
    assert!(MultiScanHorizonStreamer::new_mosaic(mosaic, &cfg).is_err());
    assert!(ScanPartition::from_json("{").is_err());
}

/// `(resolution, cell) -> [pixel_count, retained_area_m2, area_weighted_sum,
/// area_weighted_mean]` of ground-area batches' rows.
fn ground_area_rows(grid: GridKind, batches: &[RecordBatch]) -> BTreeMap<(u8, u64), [f64; 4]> {
    let mut rows = BTreeMap::new();
    for batch in batches {
        let at = |name: &str| batch.schema.index_of(name).unwrap();
        let ColumnArray::UInt64 { values: ids, .. } = &batch.columns[at(grid.index_column_name())]
        else {
            panic!("cell ids");
        };
        let ColumnArray::UInt8 {
            values: resolutions,
            ..
        } = &batch.columns[at("resolution")]
        else {
            panic!("resolutions");
        };
        let float = |name: &str| match &batch.columns[at(name)] {
            ColumnArray::Float64 { values, .. } => values.clone(),
            _ => panic!("statistic"),
        };
        let stats = [
            "pixel_count",
            "retained_area_m2",
            "area_weighted_sum",
            "area_weighted_mean",
        ]
        .map(float);
        for row in 0..batch.num_rows {
            let key = (resolutions[row], ids[row]);
            let values = stats.each_ref().map(|column| column[row]);
            assert!(rows.insert(key, values).is_none(), "cell {key:?} twice");
        }
    }
    rows
}

/// Split partitioned batches into their final rows (without `partial_state`) and
/// partial rows.
fn split_partial_rows(batches: impl IntoIterator<Item = RecordBatch>) -> [Vec<RecordBatch>; 2] {
    let (mut finals, mut partials) = (Vec::new(), Vec::new());
    for batch in batches {
        let state = batch.schema.index_of(PARTIAL_STATE_COLUMN).unwrap();
        let ColumnArray::Binary { validity, .. } = &batch.columns[state] else {
            panic!("partial states");
        };
        let partial = validity
            .clone()
            .unwrap_or_else(|| vec![true; batch.num_rows]);
        for (row, &is_partial) in partial.iter().enumerate() {
            let one = batch.slice(row, 1);
            if is_partial {
                partials.push(one);
            } else {
                let keep: Vec<usize> = (0..one.columns.len()).filter(|&i| i != state).collect();
                finals.push(one.project(&keep).unwrap());
            }
        }
    }
    [finals, partials]
}

#[test]
fn ground_area_batch_readers_partition_and_merge_like_a_single_scan() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sf.tif");
    write_tiled(&path, (300, 220), (32, 32), SF, "-9999", surface);
    let paths = vec![path.clone()];
    for (grid, resolutions) in [(GridKind::H3, vec![8, 9]), (GridKind::S2, vec![13])] {
        let mut config = MultiResolutionConfig::new(resolutions)
            .with_grid(grid)
            .with_transfer(TransferMode::AssignCenters);
        config.min_count = Some(3.0);
        config.min_mean = Some(105.0);
        config.apply_output_policy(dggs_stream_core::aggregator::output_policy::OutputPolicy {
            decimals: Some(3),
            ..Default::default()
        });
        // Index, resolution, statistics and WKB, in another order than the schema.
        let projection = vec![6, 0, 2, 3, 7, 4, 5];
        let single: Vec<_> = GroundAreaBatchReader::open(
            GeoTiffStreamReader::open(&path).unwrap(),
            &config,
            projection.clone(),
            97,
            None,
        )
        .unwrap()
        .map(Result::unwrap)
        .collect();
        let expected = ground_area_rows(grid, &single);
        assert!(expected.len() > 20, "{} cells", expected.len());
        for target in [10_000, 7, 2] {
            let plan = plan_partitions(&open(&paths, OverlapRule::Cutline), target).unwrap();
            let (mut finals, mut partials) = (Vec::new(), Vec::new());
            for partition in &plan {
                let mut cfg = config.clone();
                cfg.partition = Some(ScanPartition::from_json(&partition.to_json()).unwrap());
                let reader = GroundAreaBatchReader::open(
                    GeoTiffStreamReader::open(&path).unwrap(),
                    &cfg,
                    projection.clone(),
                    61,
                    None,
                )
                .unwrap();
                let schema = reader.schema();
                assert_eq!(schema.fields.last().unwrap().name, PARTIAL_STATE_COLUMN);
                let [f, p] = split_partial_rows(reader.map(Result::unwrap));
                finals.extend(f);
                partials.extend(p);
            }
            if plan.len() > 1 {
                assert!(
                    !partials.is_empty(),
                    "{grid:?} target {target}: no boundary"
                );
            }
            let (schema, merged) = merge_partial_batches_for(
                PartialScanKind::GroundArea,
                &partials,
                &config,
                Some(&projection),
                53,
            )
            .unwrap();
            assert_eq!(*schema, *single[0].schema, "merged schema");
            assert!(merged.iter().all(|b| b.num_rows <= 53));
            let mut cells = ground_area_rows(grid, &finals);
            for (key, values) in ground_area_rows(grid, &merged) {
                assert!(
                    cells.insert(key, values).is_none(),
                    "{key:?} final and merged"
                );
            }
            assert!(
                cells.keys().eq(expected.keys()),
                "{grid:?} target {target}: cell sets"
            );
            for (key, values) in &cells {
                for (a, b) in expected[key].iter().zip(values) {
                    close(*a, *b, "ground-area statistic", *key);
                }
            }
        }
    }
}

/// A categorical ground-area row: its float columns, its integer columns and its class
/// areas as JSON.
type CategoricalAreaRow = (Vec<f64>, Vec<i64>, String);

/// Every column of categorical ground-area batches by `(resolution, cell)`.
fn categorical_ground_area_rows(
    grid: GridKind,
    batches: &[RecordBatch],
) -> BTreeMap<(u8, u64), CategoricalAreaRow> {
    let mut rows = BTreeMap::new();
    for batch in batches {
        let at = |name: &str| batch.schema.index_of(name).unwrap();
        let ColumnArray::UInt64 { values: ids, .. } = &batch.columns[at(grid.index_column_name())]
        else {
            panic!("cell ids");
        };
        let ColumnArray::UInt8 {
            values: resolutions,
            ..
        } = &batch.columns[at("resolution")]
        else {
            panic!("resolutions");
        };
        let float = |name: &str| match &batch.columns[at(name)] {
            ColumnArray::Float64 { values, .. } => values.clone(),
            _ => panic!("{name}"),
        };
        let int = |name: &str| match &batch.columns[at(name)] {
            ColumnArray::Int64 { values, .. } => values.clone(),
            _ => panic!("{name}"),
        };
        let floats = [
            "pixel_count",
            "retained_area_m2",
            "majority_area_m2",
            "majority_fraction",
        ]
        .map(float);
        let ints = ["majority_class", "unique_classes"].map(int);
        let ColumnArray::Utf8 { values: json, .. } = &batch.columns[at("class_areas_m2")] else {
            panic!("class areas");
        };
        for row in 0..batch.num_rows {
            let key = (resolutions[row], ids[row]);
            let value = (
                floats.iter().map(|c| c[row]).collect(),
                ints.iter().map(|c| c[row]).collect(),
                json[row].clone(),
            );
            assert!(rows.insert(key, value).is_none(), "{key:?} twice");
        }
    }
    rows
}

#[test]
fn categorical_ground_area_batch_readers_partition_and_merge_like_a_single_scan() {
    use dggs_stream_core::columnar::ground_area::categorical_ground_area_schema;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("classes.tif");
    // Patches of classes 1-5 with scattered NoData (0).
    write_tiled(&path, (300, 220), (32, 32), SF, "0", |x, y| -> u8 {
        if (x * 7 + y * 3).is_multiple_of(101) {
            0
        } else {
            1 + ((x / 9 + y / 13) % 5) as u8
        }
    });
    let paths = vec![path.clone()];
    for (grid, resolutions) in [(GridKind::H3, vec![8, 9]), (GridKind::S2, vec![13])] {
        let mut config = MultiResolutionConfig::new(resolutions)
            .with_grid(grid)
            .with_transfer(TransferMode::AssignCenters);
        config.min_count = Some(3.0);
        config.min_majority_fraction = Some(0.4);
        config.apply_output_policy(dggs_stream_core::aggregator::output_policy::OutputPolicy {
            decimals: Some(3),
            ..Default::default()
        });
        // Every column, WKB included, in another order than the schema.
        let projection = vec![9, 0, 2, 5, 3, 10, 4, 6, 7, 8, 1];
        let single: Vec<_> = GroundAreaBatchReader::open_categorical(
            GeoTiffStreamReader::open(&path).unwrap(),
            &config,
            projection.clone(),
            97,
            None,
        )
        .unwrap()
        .map(Result::unwrap)
        .collect();
        assert_eq!(
            *single[0].schema,
            categorical_ground_area_schema(grid, true)
                .project(&projection)
                .unwrap()
        );
        let expected = categorical_ground_area_rows(grid, &single);
        assert!(expected.len() > 20, "{} cells", expected.len());
        assert!(
            expected.values().any(|(_, ints, _)| ints[1] > 1),
            "no mixed cell"
        );
        for target in [10_000, 7, 2] {
            let plan = plan_partitions(&open(&paths, OverlapRule::Cutline), target).unwrap();
            let (mut finals, mut partials) = (Vec::new(), Vec::new());
            for partition in &plan {
                let mut cfg = config.clone();
                cfg.partition = Some(ScanPartition::from_json(&partition.to_json()).unwrap());
                let reader = GroundAreaBatchReader::open_categorical(
                    GeoTiffStreamReader::open(&path).unwrap(),
                    &cfg,
                    projection.clone(),
                    61,
                    None,
                )
                .unwrap();
                assert_eq!(
                    reader.schema().fields.last().unwrap().name,
                    PARTIAL_STATE_COLUMN
                );
                let [f, p] = split_partial_rows(reader.map(Result::unwrap));
                finals.extend(f);
                partials.extend(p);
            }
            if plan.len() > 1 {
                assert!(
                    !partials.is_empty(),
                    "{grid:?} target {target}: no boundary"
                );
                assert_eq!(
                    PartialScanKind::of_batches(&partials).unwrap(),
                    Some(PartialScanKind::GroundAreaCategorical)
                );
            }
            let (schema, merged) = merge_partial_batches_for(
                PartialScanKind::GroundAreaCategorical,
                &partials,
                &config,
                Some(&projection),
                53,
            )
            .unwrap();
            assert_eq!(*schema, *single[0].schema, "merged schema");
            let mut cells = categorical_ground_area_rows(grid, &finals);
            for (key, values) in categorical_ground_area_rows(grid, &merged) {
                assert!(
                    cells.insert(key, values).is_none(),
                    "{key:?} final and merged"
                );
            }
            assert!(
                cells.keys().eq(expected.keys()),
                "{grid:?} target {target}: cell sets"
            );
            for (key, (floats, ints, json)) in &cells {
                let (want_floats, want_ints, want_json) = &expected[key];
                for (a, b) in want_floats.iter().zip(floats) {
                    close(*a, *b, "categorical ground-area statistic", *key);
                }
                assert_eq!(want_ints, ints, "{key:?}");
                // Rounded to 3 decimals, so summation order rarely shows; compare values.
                let parse = |j: &str| -> Vec<(i64, f64)> {
                    serde_json::from_str::<BTreeMap<String, f64>>(j)
                        .unwrap()
                        .into_iter()
                        .map(|(k, v)| (k.parse().unwrap(), v))
                        .collect()
                };
                let (want, got) = (parse(want_json), parse(json));
                assert_eq!(want.len(), got.len(), "{key:?}");
                for ((wk, wv), (gk, gv)) in want.iter().zip(&got) {
                    assert_eq!(wk, gk, "{key:?}");
                    assert!((wv - gv).abs() <= 2e-3, "{key:?}: {wv} vs {gv}");
                }
            }
        }
    }
    // Empty input still yields the categorical ground-area schema.
    let (schema, merged) = merge_partial_batches_for(
        PartialScanKind::GroundAreaCategorical,
        &[],
        &MultiResolutionConfig::single(8),
        None,
        8,
    )
    .unwrap();
    assert!(merged.is_empty());
    assert_eq!(*schema, categorical_ground_area_schema(GridKind::H3, true));
}

#[test]
fn ground_area_partial_merges_keep_their_schema_and_reject_misuse() {
    let config = MultiResolutionConfig::single(8);
    // Empty input still yields the ground-area schema, projected.
    let (schema, merged) = merge_partial_batches_for(
        PartialScanKind::GroundArea,
        &[],
        &config,
        Some(&[0, 2, 6]),
        8,
    )
    .unwrap();
    assert!(merged.is_empty());
    assert_eq!(
        *schema,
        ground_area_schema(GridKind::H3, true)
            .project(&[0, 2, 6])
            .unwrap()
    );
    let (schema, _) =
        merge_partial_batches_for(PartialScanKind::GroundArea, &[], &config, None, 8).unwrap();
    assert_eq!(*schema, ground_area_schema(GridKind::H3, true));

    // A continuous state is not a ground-area state, and vice versa.
    let mut acc = ContinuousAccumulator::default();
    acc.update(1.0);
    let rows = |state: Vec<u8>| {
        let schema = Arc::new(dggs_stream_core::columnar::ColumnSchema::new(vec![
            dggs_stream_core::columnar::ColumnField::new(
                "resolution",
                dggs_stream_core::columnar::ArrowDataType::UInt8,
                false,
            ),
            dggs_stream_core::columnar::ColumnField::new(
                "h3_index",
                dggs_stream_core::columnar::ArrowDataType::UInt64,
                false,
            ),
            dggs_stream_core::columnar::ColumnField::new(
                PARTIAL_STATE_COLUMN,
                dggs_stream_core::columnar::ArrowDataType::Binary,
                true,
            ),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                ColumnArray::UInt8 {
                    values: vec![8],
                    validity: None,
                },
                ColumnArray::UInt64 {
                    values: vec![0x8828308281fffff],
                    validity: None,
                },
                ColumnArray::Binary {
                    values: vec![state],
                    validity: None,
                },
            ],
        )
        .unwrap()
    };
    let continuous = rows(encode_partial_state(&acc));
    assert!(merge_partial_batches_for(
        PartialScanKind::GroundArea,
        std::slice::from_ref(&continuous),
        &config,
        None,
        8
    )
    .is_err());
    let mut area = AreaAccumulator::default();
    area.update_pixel(2.0, 1.0, 10.0).unwrap();
    let ground = rows(encode_partial_state(&area));
    assert!(merge_partial_batches(std::slice::from_ref(&ground), false, &config, None, 8).is_err());
    let (_, merged) = merge_partial_batches_for(
        PartialScanKind::GroundArea,
        std::slice::from_ref(&ground),
        &config,
        None,
        8,
    )
    .unwrap();
    assert_eq!(merged.len(), 1);
    assert_eq!(merged[0].num_rows, 1);
}

#[test]
fn partitioned_ground_area_batch_readers_reject_misuse() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sf.tif");
    write_tiled(&path, (300, 220), (32, 32), SF, "-9999", surface);
    let plan =
        plan_partitions(&open(std::slice::from_ref(&path), OverlapRule::Cutline), 7).unwrap();
    let mut config = MultiResolutionConfig::single(8);
    config.partition = Some(plan[0].clone());
    let reader = || GeoTiffStreamReader::open(&path).unwrap();
    let message = |r: dggs_stream_core::error::Result<GroundAreaBatchReader>| {
        r.err().expect("rejected").to_string()
    };
    // Partial rows are merged by cell index and resolution.
    let e = message(GroundAreaBatchReader::open(
        reader(),
        &config,
        vec![0, 3],
        64,
        None,
    ));
    assert!(e.contains("resolution"), "{e}");
    let e = message(GroundAreaBatchReader::open(
        reader(),
        &config,
        vec![0, 2],
        64,
        Some(5),
    ));
    assert!(e.contains("limit"), "{e}");
    config.transfer = TransferMode::OVERLAY;
    let mosaic = Arc::new(open(std::slice::from_ref(&path), OverlapRule::Cutline));
    let e = message(GroundAreaBatchReader::open_mosaic(
        mosaic,
        &config,
        vec![0, 2],
        64,
        None,
    ));
    assert!(e.contains("partitioned"), "{e}");
    // `auto` resolves to center assignment for a partitioned scan.
    config.transfer = TransferMode::Auto;
    let batches: Vec<_> = GroundAreaBatchReader::open(reader(), &config, vec![0, 2], 64, None)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert!(batches.iter().any(|b| b.num_rows > 0));
}

// -----------------------------------------------------------------------------------------
// Weighted overlay
// -----------------------------------------------------------------------------------------

/// Weighted-overlay statistics of one cell: (valid area, weighted sum, mean).
type OverlayStats = (f64, f64, f64);

fn overlay_config(resolution: u8, coverage: Option<f64>) -> MultiResolutionConfig {
    let mut config = MultiResolutionConfig::single(resolution);
    config.transfer = TransferMode::Overlay {
        weighted: true,
        mass_preserve: false,
    };
    config.valid_coverage_threshold = coverage;
    config
}

/// `(resolution, cell) -> stats` of the batches' rows.
fn overlay_rows(batches: &[RecordBatch]) -> BTreeMap<(u8, u64), OverlayStats> {
    let mut rows = BTreeMap::new();
    for batch in batches {
        let at = |name: &str| batch.schema.index_of(name).unwrap();
        let (id, res) = (at("h3_index"), at("resolution"));
        let (count, sum, mean) = (at("count"), at("sum"), at("mean"));
        let ColumnArray::UInt64 { values: ids, .. } = &batch.columns[id] else {
            panic!("cell ids");
        };
        let ColumnArray::UInt8 {
            values: resolutions,
            ..
        } = &batch.columns[res]
        else {
            panic!("resolutions");
        };
        let float = |i: usize| match &batch.columns[i] {
            ColumnArray::Float64 { values, .. } => values.clone(),
            _ => panic!("statistic"),
        };
        let (count, sum, mean) = (float(count), float(sum), float(mean));
        for row in 0..batch.num_rows {
            let key = (resolutions[row], ids[row]);
            let stats = (count[row], sum[row], mean[row]);
            assert!(rows.insert(key, stats).is_none(), "cell {key:?} twice");
        }
    }
    rows
}

/// Every partition of a plan scanned through the shipped JSON spec. Rows without a
/// `partial_state` are final (an interior H3 cell finished on its worker); the rest
/// are merged. Returns the cells, the number of partitions and of final rows.
fn partitioned_overlay(
    paths: &[PathBuf],
    config: &MultiResolutionConfig,
    target_chunks: usize,
) -> (BTreeMap<(u8, u64), OverlayStats>, usize, usize) {
    let plan = plan_partitions(&open(paths, OverlapRule::Cutline), target_chunks).unwrap();
    let (mut finals, mut partials) = (Vec::new(), Vec::new());
    for partition in &plan {
        let mut cfg = config.clone();
        cfg.partition = Some(ScanPartition::from_json(&partition.to_json()).unwrap());
        let reader = PartitionedBatchReader::open_continuous(paths, &cfg, None, 512).unwrap();
        for batch in reader {
            let batch = batch.unwrap();
            let state = batch.schema.index_of(PARTIAL_STATE_COLUMN).unwrap();
            let ColumnArray::Binary { validity, .. } = &batch.columns[state] else {
                panic!("partial states");
            };
            // Split into runs of final (null state) and partial rows.
            let partial: Vec<bool> = validity
                .clone()
                .unwrap_or_else(|| vec![true; batch.num_rows]);
            let mut start = 0;
            while start < partial.len() {
                let end = (start..partial.len())
                    .find(|&i| partial[i] != partial[start])
                    .unwrap_or(partial.len());
                let run = batch.slice(start, end - start);
                if partial[start] {
                    partials.push(run);
                } else {
                    finals.push(run);
                }
                start = end;
            }
        }
    }
    let final_rows = overlay_rows(&finals);
    let mut cells = final_rows.clone();
    if !partials.is_empty() {
        let (_, merged) = merge_partial_batches(&partials, false, config, None, 512).unwrap();
        for (key, stats) in overlay_rows(&merged) {
            assert!(
                cells.insert(key, stats).is_none(),
                "cell {key:?} both final and merged"
            );
        }
    }
    (cells, plan.len(), final_rows.len())
}

#[test]
fn weighted_overlay_partitions_match_single_scan() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sf.tif");
    // NoData pixels (-9999) make some cells partly invalid, and with a coverage
    // threshold some of them drop out; both must agree with a single scan.
    write_tiled(&path, (300, 220), (32, 32), SF, "-9999", surface);
    let paths = vec![path];
    let mut kept = Vec::new();
    for coverage in [None, Some(0.97)] {
        let config = overlay_config(9, coverage);
        let mut single = MultiScanHorizonStreamer::new_mosaic(
            Arc::new(open(&paths, OverlapRule::Cutline)),
            &config,
        )
        .unwrap();
        let mut cells = BTreeMap::new();
        while single
            .drain_completed_into(1024, |_, r| {
                let a = r.accumulator;
                assert!(cells
                    .insert((r.resolution, r.cell_id), (a.count, a.sum, a.mean()))
                    .is_none());
            })
            .unwrap()
            > 0
        {}
        assert!(cells.len() > 50, "{} cells", cells.len());
        kept.push(cells.len());

        let mut prev = 0;
        for target in [20, 7, 3] {
            let (merged, partitions, finals) = partitioned_overlay(&paths, &config, target);
            if target == 3 {
                // Large partitions have interior cells, finished on their workers.
                assert!(finals > 0, "no cell was finalized on a worker");
            }
            assert!(
                partitions > prev,
                "target {target}: {partitions} partitions"
            );
            prev = partitions;
            assert!(
                merged.keys().eq(cells.keys()),
                "coverage {coverage:?} target {target}: {} vs {} cells",
                merged.len(),
                cells.len()
            );
            for (key, &(count, sum, mean)) in &merged {
                let (c, s, m) = cells[key];
                close(count, c, "valid area", *key);
                close(sum, s, "weighted sum", *key);
                close(mean, m, "mean", *key);
            }
        }
    }
    // The threshold must actually drop partly invalid cells for this to test it.
    assert!(kept[1] < kept[0], "coverage kept {kept:?} cells");
}

#[test]
fn partial_scan_kind_is_read_from_state_headers() {
    use dggs_stream_core::columnar::PartialScanKind;

    let continuous = encode_partial_state(&ContinuousAccumulator::default());
    let categorical = encode_partial_state(&CategoricalAccumulator::default());
    let ground_area = encode_partial_state(&AreaAccumulator::default());
    assert_eq!(
        PartialScanKind::of_state(&continuous).unwrap(),
        PartialScanKind::Continuous
    );
    assert_eq!(
        PartialScanKind::of_state(&categorical).unwrap(),
        PartialScanKind::Categorical
    );
    assert_eq!(
        PartialScanKind::of_state(&ground_area).unwrap(),
        PartialScanKind::GroundArea
    );
    // Weighted overlay partials have their own envelope and merge as continuous.
    assert_eq!(
        PartialScanKind::of_state(b"DGOV\x01").unwrap(),
        PartialScanKind::Continuous
    );
    // Malformed or unknown headers are errors, not guesses.
    for bad in [
        &b""[..],
        b"DGGP",
        b"XXXX\x02\x01",
        b"DGGP\x01\x01",
        b"DGGP\x02\x09",
    ] {
        assert!(PartialScanKind::of_state(bad).is_err(), "{bad:?}");
    }
}

#[test]
fn compact_partial_batches_round_trip_all_kinds_and_reject_filters() {
    use dggs_stream_core::aggregator::area_categorical::CategoricalAreaAccumulator;
    use dggs_stream_core::columnar::{
        compact_partial_batches_for, partial_state_schema, ArrowDataType, ColumnField, ColumnSchema,
    };

    let build_batch = |grid: GridKind, rows: Vec<(u8, u64, Vec<u8>)>| {
        let schema = Arc::new(ColumnSchema::new(vec![
            ColumnField::new("resolution", ArrowDataType::UInt8, false),
            ColumnField::new(grid.index_column_name(), ArrowDataType::UInt64, false),
            ColumnField::new(PARTIAL_STATE_COLUMN, ArrowDataType::Binary, false),
        ]));
        let mut res = Vec::with_capacity(rows.len());
        let mut ids = Vec::with_capacity(rows.len());
        let mut states = Vec::with_capacity(rows.len());
        for (r, id, s) in rows {
            res.push(r);
            ids.push(id);
            states.push(s);
        }
        RecordBatch::try_new(
            schema,
            vec![
                ColumnArray::UInt8 {
                    values: res,
                    validity: None,
                },
                ColumnArray::UInt64 {
                    values: ids,
                    validity: None,
                },
                ColumnArray::Binary {
                    values: states,
                    validity: None,
                },
            ],
        )
        .unwrap()
    };

    let cell_a = 0x8828308281fffff_u64;
    let cell_b = 0x8828308283fffff_u64;
    let cell_c = 0x8828308285fffff_u64;

    // 1. Continuous with weights and quantiles (p50, p90).
    let mut c1 = ContinuousAccumulator::with_quantiles();
    for (v, w) in [(10.0, 2.0), (20.0, 1.0)] {
        c1.update_weighted(v, w);
    }
    let mut c2 = ContinuousAccumulator::with_quantiles();
    for (v, w) in [(30.0, 3.0), (40.0, 1.5)] {
        c2.update_weighted(v, w);
    }
    let mut c3 = ContinuousAccumulator::with_quantiles();
    c3.update_weighted(50.0, 0.5);
    let b1 = build_batch(
        GridKind::H3,
        vec![
            (8, cell_b, encode_partial_state(&c1)),
            (8, cell_a, encode_partial_state(&c3)),
        ],
    );
    let b2 = build_batch(GridKind::H3, vec![(8, cell_b, encode_partial_state(&c2))]);
    let b3 = build_batch(GridKind::H3, vec![(8, cell_b, encode_partial_state(&c3))]);
    let mut cfg = MultiResolutionConfig::single(8);
    cfg.quantiles = QuantileTarget::parse_list("p50,p90").unwrap();
    let compact_cfg = MultiResolutionConfig::single(8);
    let (compact_schema, compacted) = compact_partial_batches_for(
        PartialScanKind::Continuous,
        &[b1.clone(), b2.clone()],
        &compact_cfg,
        1,
    )
    .unwrap();
    assert_eq!(*compact_schema, partial_state_schema(GridKind::H3));
    assert_eq!(compacted.len(), 2);
    let two_stage_in: Vec<_> = compacted
        .into_iter()
        .chain(std::iter::once(b3.clone()))
        .collect();
    let (_, merged_two) =
        merge_partial_batches_for(PartialScanKind::Continuous, &two_stage_in, &cfg, None, 16)
            .unwrap();
    let (_, merged_one) =
        merge_partial_batches_for(PartialScanKind::Continuous, &[b1, b2, b3], &cfg, None, 16)
            .unwrap();
    assert_eq!(merged_two.len(), 1);
    assert_eq!(merged_one.len(), 1);
    assert_eq!(merged_two[0].columns, merged_one[0].columns);

    // 2. Categorical.
    let mut cat1 = CategoricalAccumulator::default();
    cat1.update(1);
    cat1.update(2);
    let mut cat2 = CategoricalAccumulator::default();
    cat2.update(2);
    cat2.update(2);
    let mut cat3 = CategoricalAccumulator::default();
    cat3.update(3);
    let cb1 = build_batch(
        GridKind::H3,
        vec![
            (8, cell_b, encode_partial_state(&cat1)),
            (8, cell_a, encode_partial_state(&cat3)),
        ],
    );
    let cb2 = build_batch(GridKind::H3, vec![(8, cell_b, encode_partial_state(&cat2))]);
    let cb3 = build_batch(GridKind::H3, vec![(8, cell_b, encode_partial_state(&cat3))]);
    let (_, cat_compacted) = compact_partial_batches_for(
        PartialScanKind::Categorical,
        &[cb1.clone(), cb2.clone()],
        &compact_cfg,
        8,
    )
    .unwrap();
    let (_, cat_two) = merge_partial_batches_for(
        PartialScanKind::Categorical,
        &[cat_compacted[0].clone(), cb3.clone()],
        &compact_cfg,
        None,
        16,
    )
    .unwrap();
    let (_, cat_one) = merge_partial_batches_for(
        PartialScanKind::Categorical,
        &[cb1, cb2, cb3],
        &compact_cfg,
        None,
        16,
    )
    .unwrap();
    assert_eq!(cat_two[0].columns, cat_one[0].columns);

    // 3. GroundArea.
    let mut ga1 = AreaAccumulator::default();
    ga1.update_pixel(4.0, 0.5, 50.0).unwrap();
    let mut ga2 = AreaAccumulator::default();
    ga2.update_pixel(8.0, 1.0, 25.0).unwrap();
    let mut ga3 = AreaAccumulator::default();
    ga3.update_pixel(12.0, 0.75, 25.0).unwrap();
    let gb1 = build_batch(GridKind::H3, vec![(8, cell_c, encode_partial_state(&ga1))]);
    let gb2 = build_batch(GridKind::H3, vec![(8, cell_c, encode_partial_state(&ga2))]);
    let gb3 = build_batch(GridKind::H3, vec![(8, cell_c, encode_partial_state(&ga3))]);
    let (_, ga_compacted) = compact_partial_batches_for(
        PartialScanKind::GroundArea,
        &[gb1.clone(), gb2.clone()],
        &compact_cfg,
        8,
    )
    .unwrap();
    let (_, ga_two) = merge_partial_batches_for(
        PartialScanKind::GroundArea,
        &[ga_compacted[0].clone(), gb3.clone()],
        &compact_cfg,
        None,
        16,
    )
    .unwrap();
    let (_, ga_one) = merge_partial_batches_for(
        PartialScanKind::GroundArea,
        &[gb1, gb2, gb3],
        &compact_cfg,
        None,
        16,
    )
    .unwrap();
    assert_eq!(ga_two[0].columns, ga_one[0].columns);

    // 4. GroundAreaCategorical.
    let mut gac1 = CategoricalAreaAccumulator::default();
    gac1.update_pixel(7, 1.0, 30.0).unwrap();
    let mut gac2 = CategoricalAreaAccumulator::default();
    gac2.update_pixel(9, 1.0, 40.0).unwrap();
    let mut gac3 = CategoricalAreaAccumulator::default();
    gac3.update_pixel(7, 1.0, 20.0).unwrap();
    let gcb1 = build_batch(GridKind::H3, vec![(8, cell_a, encode_partial_state(&gac1))]);
    let gcb2 = build_batch(GridKind::H3, vec![(8, cell_a, encode_partial_state(&gac2))]);
    let gcb3 = build_batch(GridKind::H3, vec![(8, cell_a, encode_partial_state(&gac3))]);
    let (_, gac_compacted) = compact_partial_batches_for(
        PartialScanKind::GroundAreaCategorical,
        &[gcb1.clone(), gcb2.clone()],
        &compact_cfg,
        8,
    )
    .unwrap();
    let (_, gac_two) = merge_partial_batches_for(
        PartialScanKind::GroundAreaCategorical,
        &[gac_compacted[0].clone(), gcb3.clone()],
        &compact_cfg,
        None,
        16,
    )
    .unwrap();
    let (_, gac_one) = merge_partial_batches_for(
        PartialScanKind::GroundAreaCategorical,
        &[gcb1, gcb2, gcb3],
        &compact_cfg,
        None,
        16,
    )
    .unwrap();
    assert_eq!(gac_two[0].columns, gac_one[0].columns);

    // 5. Weighted overlay preserves valid_coverage_threshold across compaction and rejects
    // mismatched thresholds.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sf_compact_overlay.tif");
    write_tiled(&path, (300, 220), (32, 32), SF, "-9999", surface);
    let paths = vec![path];
    let ov_cfg = overlay_config(9, Some(0.97));
    let plan = plan_partitions(&open(&paths, OverlapRule::Cutline), 7).unwrap();
    let mut ov_partials = Vec::new();
    for partition in &plan {
        let mut pcfg = ov_cfg.clone();
        pcfg.partition = Some(ScanPartition::from_json(&partition.to_json()).unwrap());
        let reader = PartitionedBatchReader::open_continuous(&paths, &pcfg, None, 512).unwrap();
        let [_, p] = split_partial_rows(reader.map(Result::unwrap));
        ov_partials.extend(p);
    }
    assert!(ov_partials.len() >= 2);
    let mid = ov_partials.len() / 2;
    let (_, ov_compacted) = compact_partial_batches_for(
        PartialScanKind::Continuous,
        &ov_partials[..mid],
        &ov_cfg,
        128,
    )
    .unwrap();
    let combined_ov: Vec<_> = ov_compacted
        .into_iter()
        .chain(ov_partials[mid..].iter().cloned())
        .collect();
    let (_, ov_two) = merge_partial_batches(&combined_ov, false, &ov_cfg, None, 512).unwrap();
    let (_, ov_one) = merge_partial_batches(&ov_partials, false, &ov_cfg, None, 512).unwrap();
    assert_eq!(overlay_rows(&ov_two), overlay_rows(&ov_one));

    // 6. Empty input on non-default grid emits partial_state_schema(grid) with zero batches.
    let mut s2_cfg = MultiResolutionConfig::single(8);
    s2_cfg.grid = GridKind::S2;
    let (empty_schema, empty_batches) =
        compact_partial_batches_for(PartialScanKind::Continuous, &[], &s2_cfg, 16).unwrap();
    assert!(empty_batches.is_empty());
    assert_eq!(*empty_schema, partial_state_schema(GridKind::S2));

    // 7. Filters cannot be combined with partial compaction.
    for filter_cfg in [
        {
            let mut c = compact_cfg.clone();
            c.min_count = Some(2.0);
            c
        },
        {
            let mut c = compact_cfg.clone();
            c.min_mean = Some(1.0);
            c
        },
        {
            let mut c = compact_cfg.clone();
            c.max_mean = Some(10.0);
            c
        },
        {
            let mut c = compact_cfg.clone();
            c.min_majority_fraction = Some(0.5);
            c
        },
    ] {
        let err = compact_partial_batches_for(PartialScanKind::Continuous, &[], &filter_cfg, 8)
            .unwrap_err()
            .to_string();
        assert!(err.contains("partial merge cannot apply filters"), "{err}");
    }
}

#[test]
fn compaction_refuses_a_merged_state_the_budget_cannot_decode() {
    use dggs_stream_core::columnar::{
        compact_partial_batches_for, ArrowDataType, ColumnField, ColumnSchema,
    };

    let cell = 0x8828308281fffff_u64;
    let batch = |classes: std::ops::Range<i64>| {
        let mut acc = CategoricalAccumulator::default();
        for class in classes {
            acc.update(class);
        }
        let schema = Arc::new(ColumnSchema::new(vec![
            ColumnField::new("resolution", ArrowDataType::UInt8, false),
            ColumnField::new(
                GridKind::H3.index_column_name(),
                ArrowDataType::UInt64,
                false,
            ),
            ColumnField::new(PARTIAL_STATE_COLUMN, ArrowDataType::Binary, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                ColumnArray::UInt8 {
                    values: vec![8],
                    validity: None,
                },
                ColumnArray::UInt64 {
                    values: vec![cell],
                    validity: None,
                },
                ColumnArray::Binary {
                    values: vec![encode_partial_state(&acc)],
                    validity: None,
                },
            ],
        )
        .unwrap()
    };
    // Two states of 64 classes each fit a 2 KiB budget; their union of 128 does not.
    let mut cfg = MultiResolutionConfig::single(8);
    cfg.aggregation_budget_bytes = 2 * 1024;
    let (a, b) = (batch(0..64), batch(64..128));
    for one in [&a, &b] {
        compact_partial_batches_for(
            PartialScanKind::Categorical,
            std::slice::from_ref(one),
            &cfg,
            8,
        )
        .unwrap();
    }
    let err = compact_partial_batches_for(
        PartialScanKind::Categorical,
        &[a.clone(), b.clone()],
        &cfg,
        8,
    )
    .unwrap_err();
    assert!(err.to_string().contains("aggregation budget"), "{err}");
    // With room for the union, it compacts, and merges again under the same budget.
    cfg.aggregation_budget_bytes = 64 * 1024;
    let (_, compacted) =
        compact_partial_batches_for(PartialScanKind::Categorical, &[a, b], &cfg, 8).unwrap();
    merge_partial_batches_for(PartialScanKind::Categorical, &compacted, &cfg, None, 8).unwrap();
}
