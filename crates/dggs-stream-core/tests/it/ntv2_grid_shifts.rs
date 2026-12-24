//! NTv2 grid shifts (`+nadgrids=<file>`) in CRS overrides, against PROJ.
//!
//! The grid is synthetic: two roots and a nested child on Clarke 1866 to
//! GRS80 axes, byte-identical to `crs::ntv2::fixture::nested` and to the grid
//! `scripts/generate_ntv2_proj_golden.py` hands PROJ 9.8.1 for the golden
//! coordinates in `ntv2_chain_golden.in`. Nothing here needs network access.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::{
    encode_partial_state, plan_partitions, MultiResolutionConfig, MultiScanHorizonStreamer,
    ScanPartition,
};
use dggs_stream_core::crs::transformer::CrsTransformer;
use dggs_stream_core::error::DggsStreamError;
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
use dggs_stream_core::raster::mosaic::{MosaicReader, OverlapRule};
use dggs_stream_core::transfer::TransferMode;
use h3o::{LatLng, Resolution};

use crate::helpers::{create_constant_f32_geotiff, write_tiled, Crs, TestGeoTiffBuilder};

/// Kept in sync with `CHAIN_DEFINITIONS` in the golden script.
const CHAIN_DEFINITIONS: [&str; 3] = [
    "+proj=longlat +ellps=clrk66 +nadgrids={grid} +no_defs",
    "+proj=tmerc +lat_0=0 +lon_0=-1 +k=0.9996 +x_0=500000 +y_0=0 +ellps=clrk66 \
     +nadgrids={grid} +units=m +no_defs",
    "+proj=tmerc +lat_0=0 +lon_0=-1 +k=0.9996 +x_0=500000 +y_0=0 +datum=NAD27 \
     +nadgrids={grid} +units=m +no_defs",
];

/// (definition index, x, y, PROJ lon, PROJ lat).
const CHAIN_GOLDEN: &[(usize, f64, f64, f64, f64)] = &include!("ntv2_chain_golden.in");

const CLRK66_TO_GRS80: [f64; 4] = [6378206.4, 6356583.8, 6378137.0, 6356752.314140356];

/// (name, parent, [S, N, E, W, lat step, lon step] arc-seconds positive west, nodes).
type Sub<'a> = (&'a str, &'a str, [f64; 6], Vec<(f32, f32)>);

fn push(data: &mut Vec<u8>, key: &str, value: [u8; 8]) {
    let mut name = [b' '; 8];
    name[..key.len()].copy_from_slice(key.as_bytes());
    data.extend_from_slice(&name);
    data.extend_from_slice(&value);
}

fn text(s: &str) -> [u8; 8] {
    let mut b = [b' '; 8];
    b[..s.len()].copy_from_slice(s.as_bytes());
    b
}

fn int(v: u32) -> [u8; 8] {
    let mut b = [0u8; 8];
    b[..4].copy_from_slice(&v.to_le_bytes());
    b
}

/// Little-endian NTv2 bytes, laid out as the reader's test fixture writes them.
fn ntv2_bytes(axes: [f64; 4], subgrids: &[Sub<'_>]) -> Vec<u8> {
    let mut data = Vec::new();
    push(&mut data, "NUM_OREC", int(11));
    push(&mut data, "NUM_SREC", int(11));
    push(&mut data, "NUM_FILE", int(subgrids.len() as u32));
    push(&mut data, "GS_TYPE", text("SECONDS"));
    push(&mut data, "VERSION", text("TEST"));
    push(&mut data, "SYSTEM_F", text("SRC"));
    push(&mut data, "SYSTEM_T", text("DST"));
    for (key, value) in ["MAJOR_F", "MINOR_F", "MAJOR_T", "MINOR_T"]
        .iter()
        .zip(axes)
    {
        push(&mut data, key, value.to_le_bytes());
    }
    for (name, parent, extent, nodes) in subgrids {
        push(&mut data, "SUB_NAME", text(name));
        push(&mut data, "PARENT", text(parent));
        push(&mut data, "CREATED", text("20261203"));
        push(&mut data, "UPDATED", text("20261203"));
        for (key, value) in ["S_LAT", "N_LAT", "E_LONG", "W_LONG", "LAT_INC", "LONG_INC"]
            .iter()
            .zip(extent)
        {
            push(&mut data, key, value.to_le_bytes());
        }
        push(&mut data, "GS_COUNT", int(nodes.len() as u32));
        for &(lat, lon) in nodes {
            data.extend_from_slice(&lat.to_le_bytes());
            data.extend_from_slice(&lon.to_le_bytes());
            data.extend_from_slice(&[0u8; 8]);
        }
    }
    push(&mut data, "END", [0u8; 8]);
    data
}

fn shifts(rows: usize, cols: usize, lat0: f32, lon0: f32, scale: f32) -> Vec<(f32, f32)> {
    (0..rows)
        .flat_map(|r| {
            (0..cols).map(move |c| {
                (
                    scale * (lat0 + 0.25 * r as f32 + 0.125 * c as f32),
                    scale * (lon0 - 0.5 * r as f32 + 0.375 * c as f32),
                )
            })
        })
        .collect()
}

/// The nested grid with every shift multiplied by `scale` (1 is the golden grid).
fn nested_bytes(scale: f32, axes: [f64; 4]) -> Vec<u8> {
    ntv2_bytes(
        axes,
        &[
            (
                "ROOT",
                "NONE",
                [0.0, 7200.0, 0.0, 7200.0, 3600.0, 3600.0],
                shifts(3, 3, 1.0, 2.0, scale),
            ),
            (
                "EAST",
                "NONE",
                [0.0, 3600.0, -3600.0, 0.0, 3600.0, 3600.0],
                shifts(2, 2, -1.0, -2.0, scale),
            ),
            (
                "CHILD",
                "ROOT",
                [1800.0, 5400.0, 1800.0, 5400.0, 1800.0, 1800.0],
                shifts(3, 3, 4.0, -3.0, scale),
            ),
        ],
    )
}

fn write_grid(dir: &Path, name: &str, bytes: &[u8]) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, bytes).unwrap();
    path
}

fn definition(index: usize, grid: &Path) -> String {
    CHAIN_DEFINITIONS[index].replace("{grid}", grid.to_str().unwrap())
}

/// Ground distance in meters (equirectangular; fine at these separations).
fn ground_m(a: (f64, f64), b: (f64, f64)) -> f64 {
    let r = 6_378_137.0_f64;
    let lat = ((a.1 + b.1) / 2.0).to_radians();
    let dx = (a.0 - b.0).to_radians() * lat.cos() * r;
    let dy = (a.1 - b.1).to_radians() * r;
    dx.hypot(dy)
}

#[test]
fn grid_shifted_definitions_match_proj_both_ways() {
    let dir = tempfile::tempdir().unwrap();
    let grid = write_grid(
        dir.path(),
        "nested.gsb",
        &nested_bytes(1.0, CLRK66_TO_GRS80),
    );
    for &(index, x, y, lon, lat) in CHAIN_GOLDEN {
        let tf = CrsTransformer::from_proj_string(&definition(index, &grid)).unwrap();
        assert!(tf.datum_grid().is_some());
        let got = tf.transform_point(x, y).unwrap();
        let error = ground_m(got, (lon, lat));
        assert!(
            error < 1e-3,
            "definition {index} ({x}, {y}): {error} m from PROJ"
        );
        let (bx, by) = tf.wgs84_to_source(lon, lat).unwrap();
        if index == 0 {
            assert!(
                ground_m((bx, by), (x, y)) < 1e-3,
                "inverse {index} ({x}, {y})"
            );
        } else {
            assert!(
                (bx - x).hypot(by - y) < 1e-3,
                "inverse {index} ({x}, {y}): ({bx}, {by})"
            );
        }
    }
}

#[test]
fn the_grid_shift_is_applied_on_top_of_the_projection() {
    let dir = tempfile::tempdir().unwrap();
    let grid = write_grid(
        dir.path(),
        "nested.gsb",
        &nested_bytes(1.0, CLRK66_TO_GRS80),
    );
    let shifted = CrsTransformer::from_proj_string(&definition(1, &grid)).unwrap();
    let unshifted = CrsTransformer::from_proj_string(
        "+proj=tmerc +lat_0=0 +lon_0=-1 +k=0.9996 +x_0=500000 +y_0=0 +ellps=clrk66 +units=m",
    )
    .unwrap();
    let (x, y) = (500000.0, 110000.0);
    let (lon, lat) = unshifted.transform_point(x, y).unwrap();
    // Child shifts near (-1, 1): about 4.6 arc-seconds of latitude.
    let (expected_west, expected_north) = (-3.125, 4.375);
    let got = shifted.transform_point(x, y).unwrap();
    assert!((got.0 - (lon - expected_west / 3600.0)).abs() < 2e-4);
    assert!((got.1 - (lat + expected_north / 3600.0)).abs() < 2e-4);
    assert!(ground_m(got, (lon, lat)) > 100.0);
}

#[test]
fn grid_definitions_are_validated_before_scanning() {
    let dir = tempfile::tempdir().unwrap();
    let grid = write_grid(
        dir.path(),
        "nested.gsb",
        &nested_bytes(1.0, CLRK66_TO_GRS80),
    );
    let g = grid.to_str().unwrap();
    let wrong_source = write_grid(
        dir.path(),
        "bessel.gsb",
        &nested_bytes(1.0, [6377397.155, 6356078.963, 6378137.0, 6356752.314]),
    );
    let wrong_target = write_grid(
        dir.path(),
        "to_intl.gsb",
        &nested_bytes(1.0, [6378206.4, 6356583.8, 6378388.0, 6356911.946]),
    );
    let not_ntv2 = write_grid(dir.path(), "grid.tif", b"II*\0 this is not a grid");
    let missing = dir.path().join("missing.gsb");
    let cases = [
        (
            format!("+proj=longlat +ellps=clrk66 +nadgrids=@{g}"),
            "optional",
        ),
        (
            format!("+proj=longlat +ellps=clrk66 +nadgrids={g},{g}"),
            "exactly one",
        ),
        (
            format!(
                "+proj=longlat +ellps=clrk66 +nadgrids={}",
                missing.display()
            ),
            "could not be read",
        ),
        (
            "+proj=longlat +ellps=clrk66 +nadgrids=conus".to_string(),
            "could not be read",
        ),
        (
            format!(
                "+proj=longlat +ellps=clrk66 +nadgrids={}",
                dir.path().display()
            ),
            "not a file",
        ),
        (
            format!(
                "+proj=longlat +ellps=clrk66 +nadgrids={}",
                not_ntv2.display()
            ),
            "NTv2",
        ),
        (
            format!("+proj=longlat +ellps=clrk66 +towgs84=1,2,3 +nadgrids={g}"),
            "towgs84",
        ),
        (
            format!("+proj=longlat +datum=OSGB36 +nadgrids={g}"),
            "datum=osgb36",
        ),
        (
            format!("+proj=longlat +ellps=WGS84 +nadgrids={g}"),
            "source datum",
        ),
        (
            format!(
                "+proj=longlat +ellps=clrk66 +nadgrids={}",
                wrong_source.display()
            ),
            "source datum",
        ),
        (
            format!(
                "+proj=longlat +ellps=clrk66 +nadgrids={}",
                wrong_target.display()
            ),
            "target datum",
        ),
        // Without a grid, NAD27 still names the missing piece.
        ("+proj=longlat +datum=NAD27".to_string(), "+nadgrids=<file>"),
    ];
    for (def, expected) in cases {
        match CrsTransformer::from_proj_string(&def) {
            Err(DggsStreamError::CrsError(msg)) => {
                assert!(msg.contains(expected), "{def}: {msg}")
            }
            other => panic!("{def}: expected CrsError, got {:?}", other.map(|_| ())),
        }
    }
    // A shape token overrides the datum's ellipsoid values but keeps the
    // ellipsoid, so a Clarke 1866 grid still matches.
    assert!(CrsTransformer::from_proj_string(&format!(
        "+proj=longlat +datum=NAD27 +rf=294.978698214 +nadgrids={g}"
    ))
    .is_ok());
    // The bessel grid is fine for a Bessel definition, and `@null` stays identity.
    assert!(CrsTransformer::from_proj_string(&format!(
        "+proj=longlat +ellps=bessel +nadgrids={}",
        wrong_source.display()
    ))
    .is_ok());
    assert!(matches!(
        CrsTransformer::from_proj_string("+proj=longlat +ellps=WGS84 +nadgrids=@null").unwrap(),
        CrsTransformer::Wgs84Identity
    ));
}

#[test]
fn grid_bounds_are_uncertified_so_pruning_fails_open() {
    let dir = tempfile::tempdir().unwrap();
    let grid = write_grid(
        dir.path(),
        "nested.gsb",
        &nested_bytes(1.0, CLRK66_TO_GRS80),
    );
    for index in 0..CHAIN_DEFINITIONS.len() {
        let tf = CrsTransformer::from_proj_string(&definition(index, &grid)).unwrap();
        // Transverse Mercator alone is certified; with a grid it is not.
        assert!(!tf.bounds_certified(), "definition {index}");
        assert_eq!(
            tf.rejection_bounds([-1.0, 0.0, 0.0, 1.0]),
            [-180.0, -90.0, 180.0, 90.0]
        );
    }
    let plain = CrsTransformer::from_proj_string(
        "+proj=tmerc +lat_0=0 +lon_0=-1 +k=0.9996 +x_0=500000 +y_0=0 +ellps=clrk66 +units=m",
    )
    .unwrap();
    assert!(plain.bounds_certified());
}

#[test]
fn transformers_share_one_loaded_grid_per_file() {
    let dir = tempfile::tempdir().unwrap();
    let grid = write_grid(
        dir.path(),
        "nested.gsb",
        &nested_bytes(1.0, CLRK66_TO_GRS80),
    );
    let a = CrsTransformer::from_proj_string(&definition(0, &grid)).unwrap();
    let b = CrsTransformer::from_proj_string(&definition(1, &grid)).unwrap();
    let (ga, gb) = (a.datum_grid().unwrap(), b.datum_grid().unwrap());
    assert!(std::ptr::eq(ga.grid(), gb.grid()));
    assert_eq!(ga.path(), grid.as_path());
}

#[test]
fn concurrent_transformers_keep_their_own_grids() {
    let dir = tempfile::tempdir().unwrap();
    let grids: Vec<PathBuf> = [1.0_f32, 3.0, -2.0]
        .iter()
        .enumerate()
        .map(|(i, &scale)| {
            write_grid(
                dir.path(),
                &format!("grid{i}.gsb"),
                &nested_bytes(scale, CLRK66_TO_GRS80),
            )
        })
        .collect();
    let points: Vec<(f64, f64)> = (0..400)
        .map(|i| {
            (
                -1.95 + 2.9 * (i % 20) as f64 / 19.0,
                0.05 + 0.9 * (i / 20) as f64 / 19.0,
            )
        })
        .collect();
    let expected: Vec<Vec<(f64, f64)>> = grids
        .iter()
        .map(|g| {
            let tf = CrsTransformer::from_proj_string(&definition(0, g)).unwrap();
            points
                .iter()
                .map(|&(x, y)| tf.transform_point(x, y).unwrap())
                .collect()
        })
        .collect();
    // Different grids give different results.
    assert_ne!(expected[0], expected[1]);
    std::thread::scope(|scope| {
        for round in 0..4 {
            for (g, want) in grids.iter().zip(&expected) {
                let points = &points;
                scope.spawn(move || {
                    let tf = CrsTransformer::from_proj_string(&definition(0, g)).unwrap();
                    for _ in 0..=round {
                        for (&(x, y), &w) in points.iter().zip(want) {
                            assert_eq!(tf.transform_point(x, y).unwrap(), w);
                        }
                    }
                });
            }
        }
    });
}

/// (count, sum) per (resolution, cell).
type CountSums = BTreeMap<(u8, u64), (f64, f64)>;

fn scan(path: &Path, cfg: &MultiResolutionConfig) -> (CountSums, u64) {
    let reader = GeoTiffStreamReader::open(path).unwrap();
    let mut stream = MultiScanHorizonStreamer::new(reader, cfg).unwrap();
    let mut cells = BTreeMap::new();
    loop {
        let batch = stream.fetch_next_batch(256).unwrap();
        if batch.is_empty() {
            return (cells, stream.transform_failures());
        }
        for r in batch {
            let old = cells.insert(
                (r.resolution, r.cell_id),
                (r.accumulator.count, r.accumulator.sum),
            );
            assert!(old.is_none());
        }
    }
}

#[test]
fn raster_cells_follow_proj_grid_shifted_coordinates() {
    let dir = tempfile::tempdir().unwrap();
    let grid = write_grid(
        dir.path(),
        "nested.gsb",
        &nested_bytes(1.0, CLRK66_TO_GRS80),
    );
    for &(index, x, y, lon, lat) in CHAIN_GOLDEN {
        // The sole pixel's center is the golden source point; the expected
        // cell comes from PROJ's coordinates, not the production transformer.
        let size = if index == 0 { 1e-4 } else { 1.0 };
        let (_file, path) = TestGeoTiffBuilder::new(1, 1)
            .origin(x - size / 2.0, y + size / 2.0)
            .pixel_size(size)
            .create_f32_tempfile(|_, _| 7.0);
        let cfg = MultiResolutionConfig {
            resolutions: vec![5, 9, 12],
            strict_transforms: true,
            custom_crs: Some(definition(index, &grid)),
            ..Default::default()
        };
        let (cells, failures) = scan(&path, &cfg);
        assert_eq!(failures, 0);
        assert_eq!(cells.len(), 3);
        for res in cfg.resolutions {
            let expected = LatLng::new(lat, lon)
                .unwrap()
                .to_cell(Resolution::try_from(res).unwrap());
            assert_eq!(
                cells.get(&(res, u64::from(expected))),
                Some(&(1.0, 7.0)),
                "definition {index} ({x}, {y}) res {res}"
            );
        }
    }
}

#[test]
fn pixels_outside_grid_coverage_follow_the_transform_failure_policy() {
    let dir = tempfile::tempdir().unwrap();
    let grid = write_grid(
        dir.path(),
        "nested.gsb",
        &nested_bytes(1.0, CLRK66_TO_GRS80),
    );
    let path = dir.path().join("half_covered.tif");
    // 10 x 5 pixels of 0.1 degree from 0.52 E, 0.95 N: centers at 0.57..1.47 E.
    // The grid ends at 1 E, so the eastern five columns are outside it.
    create_constant_f32_geotiff(&path, 10, 5, 0.52, 0.95, 0.1, 2.0);
    let mut cfg = MultiResolutionConfig {
        resolutions: vec![4],
        custom_crs: Some(definition(0, &grid)),
        transfer: TransferMode::AssignCenters,
        ..Default::default()
    };
    let (cells, failures) = scan(&path, &cfg);
    assert_eq!(failures, 25);
    assert_eq!(cells.values().map(|c| c.0).sum::<f64>(), 25.0);

    cfg.strict_transforms = true;
    let reader = GeoTiffStreamReader::open(&path).unwrap();
    let mut stream = MultiScanHorizonStreamer::new(reader, &cfg).unwrap();
    let error = loop {
        match stream.fetch_next_batch(256) {
            Ok(batch) if batch.is_empty() => panic!("strict scan finished without an error"),
            Ok(_) => continue,
            Err(e) => break e,
        }
    };
    assert!(
        matches!(error, DggsStreamError::TransformFailures(n) if n > 0),
        "{error}"
    );
}

/// A tiled raster in the test transverse Mercator, inside the child and root subgrids.
fn tiled_raster(dir: &Path) -> PathBuf {
    let path = dir.join("tmerc.tif");
    let crs = Crs::Utm10n {
        easting: 450_000.0,
        northing: 120_000.0,
        pixel_m: 100.0,
    };
    write_tiled(&path, (320, 256), (64, 32), crs, "-9999", |x, y| {
        100.0 + ((x * 31 + y * 17) % 13) as f32 + (x as f32 / 17.0).sin()
    });
    path
}

#[test]
fn partitioned_and_spilled_grid_scans_match_the_single_scan() {
    let dir = tempfile::tempdir().unwrap();
    let grid = write_grid(
        dir.path(),
        "nested.gsb",
        &nested_bytes(1.0, CLRK66_TO_GRS80),
    );
    let def = definition(1, &grid);
    let paths = vec![tiled_raster(dir.path())];
    let open = || MosaicReader::open(&paths, None, Some(&def), OverlapRule::Cutline).unwrap();
    assert!(open().tiles[0].crs_identity().contains(";ntv2="));

    let config = MultiResolutionConfig::new(vec![7, 9]).with_transfer(TransferMode::AssignCenters);
    let mut single = BTreeMap::new();
    let mut s = MultiScanHorizonStreamer::new_mosaic(Arc::new(open()), &config).unwrap();
    while s
        .drain_completed_into(1024, |_, r| {
            assert!(single
                .insert((r.resolution, r.cell_id), r.accumulator)
                .is_none());
        })
        .unwrap()
        > 0
    {}
    assert_eq!(s.transform_failures(), 0);
    assert!(!single.is_empty());

    let spill = tempfile::tempdir().unwrap();
    let mut spilling = config.clone();
    spilling.aggregation_budget_bytes = 128 << 10;
    spilling.spill_directory = Some(spill.path().to_path_buf());
    for cfg in [&config, &spilling] {
        let plan = plan_partitions(&open(), 6).unwrap();
        assert!(plan.len() > 1);
        let mut merger = MultiScanHorizonStreamer::partial_merger(cfg);
        let mut cells = BTreeMap::new();
        let mut spills = 0;
        for partition in &plan {
            let mut part_cfg = cfg.clone();
            part_cfg.partition = Some(ScanPartition::from_json(&partition.to_json()).unwrap());
            let mut s = MultiScanHorizonStreamer::new_mosaic(Arc::new(open()), &part_cfg).unwrap();
            let mut partials = Vec::new();
            while s
                .drain_partitioned_into(
                    512,
                    |_, r| {
                        assert!(cells
                            .insert((r.resolution, r.cell_id), r.accumulator)
                            .is_none())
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
            spills += s.spill_run_count();
            for (res, cell, state) in partials {
                merger.push_encoded(res, cell, &state, 64 << 20).unwrap();
            }
        }
        for r in merger.finish().unwrap() {
            assert!(cells
                .insert((r.resolution, r.cell_id), r.accumulator)
                .is_none());
        }
        assert_eq!(
            spills > 0,
            cfg.spill_directory.is_some(),
            "spill runs: {spills}"
        );
        assert_eq!(cells.len(), single.len());
        for (key, a) in &single {
            let b = &cells[key];
            assert_eq!(a.count, b.count, "{key:?}");
            assert!(
                (a.sum - b.sum).abs() <= 1e-9 * a.sum.abs().max(1.0),
                "{key:?}"
            );
            assert_eq!((a.min, a.max), (b.min, b.max), "{key:?}");
        }
    }
}

#[test]
fn a_partition_plan_does_not_cross_to_a_different_grid_file() {
    let dir = tempfile::tempdir().unwrap();
    let grid = write_grid(
        dir.path(),
        "nested.gsb",
        &nested_bytes(1.0, CLRK66_TO_GRS80),
    );
    let def = definition(1, &grid);
    let paths = vec![tiled_raster(dir.path())];
    let plan = {
        let mosaic = MosaicReader::open(&paths, None, Some(&def), OverlapRule::Cutline).unwrap();
        plan_partitions(&mosaic, 6).unwrap()
    };
    // Another worker has different grid content under the same path.
    std::fs::write(&grid, nested_bytes(2.0, CLRK66_TO_GRS80)).unwrap();
    let mosaic = MosaicReader::open(&paths, None, Some(&def), OverlapRule::Cutline).unwrap();
    let mut cfg = MultiResolutionConfig::new(vec![7]);
    cfg.partition = Some(plan[0].clone());
    let error = MultiScanHorizonStreamer::new_mosaic(Arc::new(mosaic), &cfg)
        .err()
        .expect("a plan for other grid content must be refused");
    assert!(error.to_string().contains("different mosaic"), "{error}");
}

#[test]
fn transfer_scans_keep_a_covered_strip_between_block_probes() {
    use dggs_stream_core::transfer::{Interpolation, TransferMode};
    let dir = tempfile::tempdir().unwrap();
    let grid = write_grid(
        dir.path(),
        "nested.gsb",
        &nested_bytes(1.0, CLRK66_TO_GRS80),
    );
    let path = dir.path().join("wide.tif");
    // 400 x 4 pixels of 0.1 degree from 22.5 W: block boundary probes fall
    // at multiples of 5 degrees from 22.5 W, all outside the grid (2 W..1 E).
    create_constant_f32_geotiff(&path, 400, 4, -22.5, 0.7, 0.1, 5.0);
    for transfer in [
        TransferMode::Interpolate(Interpolation::Nearest),
        TransferMode::Overlay {
            weighted: true,
            mass_preserve: false,
        },
    ] {
        let cfg = MultiResolutionConfig {
            resolutions: vec![6],
            transfer,
            custom_crs: Some(definition(0, &grid)),
            ..Default::default()
        };
        let (cells, _) = scan(&path, &cfg);
        assert!(
            !cells.is_empty(),
            "{transfer:?}: the covered strip was dropped"
        );
        for &(res, cell) in cells.keys() {
            let center = LatLng::from(h3o::CellIndex::try_from(cell).unwrap());
            assert_eq!(res, 6);
            assert!(
                (-2.2..=1.2).contains(&center.lng()),
                "{transfer:?}: {center:?}"
            );
        }
    }
}

#[test]
fn mosaic_tiles_one_turn_apart_are_owned_once_with_a_grid() {
    let dir = tempfile::tempdir().unwrap();
    // One root from 179 W to 181 W (across the antimeridian), 0..1 N.
    let seam = ntv2_bytes(
        CLRK66_TO_GRS80,
        &[(
            "SEAM",
            "NONE",
            [0.0, 3600.0, 644_400.0, 651_600.0, 3600.0, 3600.0],
            vec![(1.0, 0.5); 6],
        )],
    );
    let grid = write_grid(dir.path(), "seam.gsb", &seam);
    let def = definition(0, &grid);
    // The same ground, 179.2..179.8 E, stored on two longitude branches.
    let east = dir.path().join("east.tif");
    let west = dir.path().join("west.tif");
    create_constant_f32_geotiff(&east, 6, 6, 179.2, 0.8, 0.1, 1.0);
    create_constant_f32_geotiff(&west, 6, 6, -180.8, 0.8, 0.1, 1.0);
    let cfg = MultiResolutionConfig::new(vec![5]).with_transfer(TransferMode::AssignCenters);
    for rule in [OverlapRule::First, OverlapRule::Cutline] {
        let mosaic =
            MosaicReader::open(&[east.clone(), west.clone()], None, Some(&def), rule).unwrap();
        let mut s = MultiScanHorizonStreamer::new_mosaic(Arc::new(mosaic), &cfg).unwrap();
        let mut count = 0.0;
        while s
            .drain_completed_into(1024, |_, r| count += r.accumulator.count)
            .unwrap()
            > 0
        {}
        assert_eq!(s.transform_failures(), 0);
        assert_eq!(count, 36.0, "{rule:?}: overlapping pixels counted twice");
    }
}

/// A file system serving fixed files by name and counting each open, standing
/// in for an engine's own (DuckDB's): nothing else is reachable through it.
pub(crate) fn served_files(
    files: Vec<(String, Vec<u8>)>,
) -> (
    dggs_stream_core::io::http_range::RemoteSourceFactory,
    Arc<std::sync::Mutex<Vec<String>>>,
) {
    use dggs_stream_core::io::http_range::{
        ProbeResult, RemoteHttpSource, RemoteSourceFactory, RemoteTransport,
    };
    struct Bytes(Vec<u8>);
    impl RemoteTransport for Bytes {
        fn probe(&self, len: usize) -> dggs_stream_core::error::Result<ProbeResult> {
            let total_size = self.0.len() as u64;
            Ok(if len >= self.0.len() {
                ProbeResult::Complete {
                    data: self.0.clone(),
                    total_size,
                }
            } else {
                ProbeResult::Partial {
                    data: self.0[..len].to_vec(),
                    total_size,
                }
            })
        }
        fn fetch_range(
            &self,
            start: u64,
            end: u64,
            _: Option<u64>,
        ) -> dggs_stream_core::error::Result<Vec<u8>> {
            Ok(self.0[start as usize..=end as usize].to_vec())
        }
    }
    let opened = Arc::new(std::sync::Mutex::new(Vec::new()));
    let log = Arc::clone(&opened);
    let factory = RemoteSourceFactory::new(move |path| {
        log.lock().unwrap().push(path.to_owned());
        let (_, bytes) = files.iter().find(|(name, _)| name == path).ok_or_else(|| {
            DggsStreamError::InvalidParameter(format!("{path}: permission denied"))
        })?;
        Ok(Arc::new(RemoteHttpSource::from_transport(
            path.to_owned(),
            Box::new(Bytes(bytes.clone())),
        )?))
    });
    (factory, opened)
}

#[test]
fn grids_are_read_through_the_file_system_the_raster_was_read_through() {
    let dir = tempfile::tempdir().unwrap();
    let local_grid = write_grid(
        dir.path(),
        "nested.gsb",
        &nested_bytes(1.0, CLRK66_TO_GRS80),
    );
    let served_grid = "engine://grids/nested.gsb";
    let bytes = std::fs::read(&local_grid).unwrap();
    // A projected definition, 4 km of pixels inside the grid.
    let (index, x, y, ..) = CHAIN_GOLDEN[5];
    assert_eq!(index, 1);
    let (_file, raster) = TestGeoTiffBuilder::new(4, 4)
        .origin(x - 2000.0, y + 2000.0)
        .pixel_size(1000.0)
        .create_f32_tempfile(|_, _| 7.0);
    let served_raster = "engine://rasters/dem.tif";
    let (factory, opened) = served_files(vec![
        (served_grid.into(), bytes),
        (served_raster.into(), std::fs::read(&raster).unwrap()),
    ]);
    let cfg = |grid: &str| MultiResolutionConfig {
        resolutions: vec![9, 13],
        strict_transforms: true,
        custom_crs: Some(definition(index, Path::new(grid))),
        ..Default::default()
    };

    // The served grid gives the cells the local file gives.
    let expected = scan(&raster, &cfg(local_grid.to_str().unwrap()));
    let reader =
        GeoTiffStreamReader::open_with_remote_source_factory(served_raster, Some(&factory))
            .unwrap();
    assert_eq!(reader.remote_source_factory().unwrap().id(), factory.id());
    let mut stream = MultiScanHorizonStreamer::new(reader, &cfg(served_grid)).unwrap();
    let mut cells = BTreeMap::new();
    loop {
        let batch = stream.fetch_next_batch(256).unwrap();
        if batch.is_empty() {
            break;
        }
        for r in batch {
            cells.insert(
                (r.resolution, r.cell_id),
                (r.accumulator.count, r.accumulator.sum),
            );
        }
    }
    assert_eq!((cells, stream.transform_failures()), expected);
    assert!(opened.lock().unwrap().iter().any(|p| p == served_grid));

    // Transformers of one factory share its grid, read once while in use.
    drop(stream);
    opened.lock().unwrap().clear();
    let def = definition(1, Path::new(served_grid));
    let a = CrsTransformer::from_proj_string_with(&def, Some(&factory)).unwrap();
    let b = CrsTransformer::from_proj_string_with(&def, Some(&factory.clone())).unwrap();
    assert!(std::ptr::eq(
        a.datum_grid().unwrap().grid(),
        b.datum_grid().unwrap().grid()
    ));
    assert_eq!(*opened.lock().unwrap(), vec![served_grid.to_owned()]);
    assert_eq!(
        a.datum_grid().unwrap().grid().digest(),
        CrsTransformer::from_proj_string(&definition(1, &local_grid))
            .unwrap()
            .datum_grid()
            .unwrap()
            .grid()
            .digest()
    );

    // Another factory reads the path for itself: its file system may serve
    // other content, or refuse it.
    let (other, _) = served_files(vec![(
        served_grid.into(),
        nested_bytes(3.0, CLRK66_TO_GRS80),
    )]);
    let c = CrsTransformer::from_proj_string_with(&def, Some(&other)).unwrap();
    assert_ne!(
        c.datum_grid().unwrap().grid().digest(),
        a.datum_grid().unwrap().grid().digest()
    );
}

#[test]
fn a_grid_the_rasters_file_system_refuses_is_not_read_locally() {
    let dir = tempfile::tempdir().unwrap();
    let local_grid = write_grid(
        dir.path(),
        "nested.gsb",
        &nested_bytes(1.0, CLRK66_TO_GRS80),
    );
    let (index, x, y, ..) = CHAIN_GOLDEN[5];
    let (_file, raster) = TestGeoTiffBuilder::new(2, 2)
        .origin(x - 1000.0, y + 1000.0)
        .pixel_size(1000.0)
        .create_f32_tempfile(|_, _| 7.0);
    let served_raster = "engine://rasters/dem.tif";
    // The file system serves the raster only, as under DuckDB's
    // allowed_directories; the grid exists locally but must not be read.
    let (factory, opened) = served_files(vec![(
        served_raster.into(),
        std::fs::read(&raster).unwrap(),
    )]);
    let def = definition(index, &local_grid);
    let err = CrsTransformer::from_proj_string_with(&def, Some(&factory))
        .err()
        .unwrap();
    assert!(
        matches!(&err, DggsStreamError::CrsError(m)
            if m.contains("through the raster's file system") && m.contains("permission denied")),
        "{err}"
    );
    assert_eq!(
        *opened.lock().unwrap(),
        vec![local_grid.to_str().unwrap().to_owned()]
    );

    let reader =
        GeoTiffStreamReader::open_with_remote_source_factory(served_raster, Some(&factory))
            .unwrap();
    let cfg = MultiResolutionConfig {
        resolutions: vec![9],
        custom_crs: Some(def),
        ..Default::default()
    };
    let err = MultiScanHorizonStreamer::new(reader, &cfg).err().unwrap();
    assert!(err.to_string().contains("permission denied"), "{err}");

    // Opened without a factory, the same definition reads the local file.
    assert!(CrsTransformer::from_proj_string(&definition(index, &local_grid)).is_ok());
}
