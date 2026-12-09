//! Hierarchical compaction streams with early eviction: output matches EOF
//! grouping of the uncompacted cells, and no record is emitted north of a
//! previously published horizon.

use std::collections::HashMap;
use tiff::encoder::{colortype, TiffEncoder};
use tiff::tags::Tag;

use dggs_stream_core::aggregator::horizon_streamer::compute_cell_south_lat_for;
use dggs_stream_core::aggregator::multi_horizon::{
    MultiCategoricalHorizonStreamer, MultiResolutionConfig, MultiScanHorizonStreamer,
};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::pmtiles::tiler::PmtilesTiler;
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
use dggs_stream_core::transfer::TransferMode;

const NODATA: f32 = -9999.0;

/// North-up WGS84 strips with a nodata band so some sibling groups are incomplete.
fn fixture() -> tempfile::NamedTempFile {
    fixture_sized(300, 1200)
}

fn fixture_sized(width: u32, height: u32) -> tempfile::NamedTempFile {
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut encoder = TiffEncoder::new(std::fs::File::create(file.path()).unwrap()).unwrap();
    let mut image = encoder
        .new_image::<colortype::Gray32Float>(width, height)
        .unwrap();
    image.rows_per_strip(16).unwrap();
    let enc = image.encoder();
    enc.write_tag(Tag::ModelPixelScaleTag, &[0.0005, 0.0005, 0.0][..])
        .unwrap();
    enc.write_tag(
        Tag::ModelTiepointTag,
        &[0.0, 0.0, 0.0, -120.0, 45.0, 0.0][..],
    )
    .unwrap();
    let geokeys: [u16; 12] = [1, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326];
    enc.write_tag(Tag::GeoKeyDirectoryTag, &geokeys[..])
        .unwrap();
    enc.write_tag(Tag::Unknown(42113), "-9999").unwrap();
    let data: Vec<f32> = (0..height)
        .flat_map(|r| {
            (0..width).map(move |c| {
                if (c + r / 3) % 97 < 9 {
                    NODATA
                } else {
                    1.0 + (c % 5) as f32
                }
            })
        })
        .collect();
    image.write_data(&data).unwrap();
    file
}

fn config(resolutions: &[u8], compact: bool) -> MultiResolutionConfig {
    grid_config(GridKind::H3, resolutions, compact)
}

fn grid_config(grid: GridKind, resolutions: &[u8], compact: bool) -> MultiResolutionConfig {
    let mut config = MultiResolutionConfig::new(resolutions.to_vec())
        .with_grid(grid)
        .with_transfer(TransferMode::AssignCenters);
    config.compact_children = compact;
    config
}

/// EOF grouping of uncompacted output: complete sibling groups become parents.
fn expected_compaction_for(
    grid: GridKind,
    cells: &HashMap<(u8, u64), f64>,
) -> HashMap<(u8, u64), f64> {
    let mut groups: HashMap<u64, Vec<(u8, u64, f64)>> = HashMap::new();
    for (&(res, cell), &count) in cells {
        let Some((_, parent)) = grid.immediate_parent(cell) else {
            continue;
        };
        groups.entry(parent).or_default().push((res, cell, count));
    }
    let mut out = HashMap::new();
    for (parent, children) in groups {
        let parent_res = grid.resolution(parent).unwrap();
        let siblings = grid.expected_immediate_children(parent, parent_res);
        if children.len() == siblings {
            let total = children.iter().map(|c| c.2).sum();
            out.insert((parent_res, parent), total);
        } else {
            for (res, cell, count) in children {
                out.insert((res, cell), count);
            }
        }
    }
    out
}

/// H3 EOF grouping used by the original streaming-horizon test.
fn expected_compaction(cells: &HashMap<(u8, u64), f64>) -> HashMap<(u8, u64), f64> {
    expected_compaction_for(GridKind::H3, cells)
}

fn stream(
    path: &std::path::Path,
    config: &MultiResolutionConfig,
) -> (HashMap<(u8, u64), f64>, bool, bool) {
    let reader = GeoTiffStreamReader::open(path).unwrap();
    let mut streamer = MultiScanHorizonStreamer::new(reader, config).unwrap();
    let total_chunks = streamer.mosaic().chunk_refs.len();
    let mut out = HashMap::new();
    let mut strictest_horizon = f64::INFINITY;
    let mut emitted_before_eof = false;
    let mut emitted_compacted_before_eof = false;
    loop {
        // Single-row batches let the controller publish a horizon between
        // nearly every record, so held sibling groups are actually tested.
        let batch = streamer.fetch_next_batch(1).unwrap();
        if batch.is_empty() {
            break;
        }
        if streamer.processed_chunk_count() < total_chunks {
            emitted_before_eof = true;
        }
        for rec in batch {
            if streamer.processed_chunk_count() < total_chunks
                && config.compact_children
                && !config.resolutions.contains(&rec.resolution)
            {
                emitted_compacted_before_eof = true;
            }
            let south = compute_cell_south_lat_for(config.grid, rec.cell_id);
            assert!(
                south <= strictest_horizon,
                "record {:x} (south {south}) emitted north of published horizon {strictest_horizon}",
                rec.cell_id
            );
            let previous = out.insert((rec.resolution, rec.cell_id), rec.accumulator.count);
            assert!(previous.is_none(), "duplicate record {:x}", rec.cell_id);
        }
        strictest_horizon = strictest_horizon.min(streamer.current_lat_horizon());
    }
    (out, emitted_before_eof, emitted_compacted_before_eof)
}

#[test]
fn compaction_streams_early_and_matches_eof_grouping() {
    let file = fixture();
    for resolutions in [vec![8u8], vec![6, 8]] {
        let (plain, _, _) = stream(file.path(), &config(&resolutions, false));
        let (compacted, early, early_parent) = stream(file.path(), &config(&resolutions, true));
        assert!(
            early,
            "{resolutions:?}: compaction must not defer all output to EOF"
        );
        assert!(
            early_parent,
            "{resolutions:?}: a compacted parent must emit before EOF"
        );

        let expected = expected_compaction(&plain);
        let parents = expected
            .keys()
            .filter(|(res, _)| !resolutions.contains(res))
            .count();
        assert!(
            parents > 0,
            "{resolutions:?}: fixture must form complete groups"
        );
        assert!(
            expected.len() > parents,
            "{resolutions:?}: fixture must leave incomplete groups"
        );
        assert_eq!(compacted.len(), expected.len(), "{resolutions:?}");
        for (key, count) in &expected {
            let actual = compacted.get(key).unwrap_or_else(|| {
                panic!(
                    "{resolutions:?}: missing record res {} cell {:x}",
                    key.0, key.1
                )
            });
            assert!((actual - count).abs() < 1e-9, "{resolutions:?}: {key:?}");
        }
    }
}

#[test]
fn compaction_matches_eof_grouping_on_all_grids() {
    let file = fixture();
    // Resolutions are fine enough that the raster contains complete sibling
    // groups, while the NoData bands leave incomplete groups un-compacted.
    for (grid, res) in [
        (GridKind::H3, 8),
        (GridKind::A5, 12),
        (GridKind::S2, 13),
        (GridKind::Healpix, 13),
    ] {
        let resolutions = vec![res];
        let (plain, _, _) = stream(file.path(), &grid_config(grid, &resolutions, false));
        let (compacted, early, early_parent) =
            stream(file.path(), &grid_config(grid, &resolutions, true));
        assert!(early, "{grid}: compaction must not defer all output to EOF");
        assert!(
            early_parent,
            "{grid}: a compacted parent must emit before EOF"
        );
        let expected = expected_compaction_for(grid, &plain);
        let parents = expected
            .keys()
            .filter(|(res, _)| !resolutions.contains(res))
            .count();
        assert!(parents > 0, "{grid}: fixture must form complete groups");
        assert!(
            expected.len() > parents,
            "{grid}: fixture must leave incomplete groups"
        );
        assert_eq!(compacted.len(), expected.len(), "{grid}");
        for (key, count) in &expected {
            let actual = compacted
                .get(key)
                .unwrap_or_else(|| panic!("{grid}: missing record {key:?}"));
            assert!((actual - count).abs() < 1e-9, "{grid}: {key:?}");
        }
    }
}

#[test]
fn mixed_resolution_compaction_matches_eof_grouping_on_all_grids() {
    let file = fixture_sized(200, 500);
    // Non-adjacent resolutions avoid collisions with requested parent rows;
    // compaction still forms the intermediate parent resolution.
    for (grid, res) in [
        (GridKind::H3, 8),
        (GridKind::A5, 12),
        (GridKind::S2, 13),
        (GridKind::Healpix, 13),
    ] {
        let resolutions = vec![res - 2, res];
        let (plain, _, _) = stream(file.path(), &grid_config(grid, &resolutions, false));
        let (compacted, early, early_parent) =
            stream(file.path(), &grid_config(grid, &resolutions, true));
        assert!(early, "{grid}: compaction must not defer all output to EOF");
        assert!(
            early_parent,
            "{grid}: a compacted parent must emit before EOF"
        );
        let expected = expected_compaction_for(grid, &plain);
        let intermediate = expected
            .keys()
            .filter(|(parent_res, _)| *parent_res == res - 1)
            .count();
        assert!(
            intermediate > 0,
            "{grid}: fixture must form intermediate-resolution parents"
        );
        assert_eq!(compacted.len(), expected.len(), "{grid}");
        for (key, count) in &expected {
            let actual = compacted
                .get(key)
                .unwrap_or_else(|| panic!("{grid}: missing record {key:?}"));
            assert!((actual - count).abs() < 1e-9, "{grid}: {key:?}");
        }
    }
}

#[test]
fn pmtiles_rejects_compacting_streamers_before_writing() {
    let file = fixture();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out.pmtiles");
    let compacting = config(&[8], true);
    let open = || GeoTiffStreamReader::open(file.path()).unwrap();

    let continuous = MultiScanHorizonStreamer::new(open(), &compacting).unwrap();
    let err = PmtilesTiler::generate_from_continuous_streamer(continuous, &out).unwrap_err();
    assert!(err.to_string().contains("compaction"), "{err}");
    let categorical = MultiCategoricalHorizonStreamer::new(open(), &compacting).unwrap();
    assert!(PmtilesTiler::generate_from_categorical_streamer(categorical, &out).is_err());
    assert!(!out.exists(), "a rejected stream must not create output");

    // Without compaction the same input tiles normally.
    let plain = MultiScanHorizonStreamer::new(open(), &config(&[8], false)).unwrap();
    assert!(PmtilesTiler::generate_from_continuous_streamer(plain, &out).unwrap() > 0);
}
