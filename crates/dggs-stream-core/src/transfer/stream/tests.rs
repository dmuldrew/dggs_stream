use super::planning::{
    interpolate_margins, interpolate_window_cols, plan_run_chunk_misses, spawn_run_prefetcher,
    widened_window_bytes, window_bytes_per_chunk_row, BlockLayout, PrefetchSettings,
};
use super::workers::{row_bands, run_fits, sample_owner, DeferredBudget};
use super::*;
use crate::aggregator::accumulator::ContinuousAccumulator;
use crate::aggregator::categorical::CategoricalAccumulator;
use crate::aggregator::multi_horizon::borrowed::BorrowedSamples;
use crate::raster::metadata::BandScaling;

/// Native samples reduced as a span and then calibrated must agree with
/// calibrating each sample first, even when the offset cancels the raw
/// magnitude: the raw sum of these four values cannot represent the +2.
#[test]
fn native_span_calibration_keeps_differences_the_offset_exposes() {
    let samples = tiff::decoder::DecodingResult::F64(vec![1e16, 1e16, 1e16, 1e16 + 2.0]);
    let scaling = BandScaling {
        scale: 1.0,
        offset: -1e16,
    };
    let mut native = ContinuousAccumulator::empty(false);
    let valid =
        native.add_band_native_unit_slice(0, BorrowedSamples::from(&samples), None, scaling);
    let mut per_sample = ContinuousAccumulator::empty(false);
    for raw in [1e16, 1e16, 1e16, 1e16 + 2.0] {
        per_sample.update(scaling.apply(raw));
    }
    assert_eq!(valid, 4);
    assert_eq!(per_sample.sum, 2.0, "the per-sample reference is exact");
    assert_eq!(native.count, per_sample.count);
    assert_eq!(native.sum, per_sample.sum);
    assert_eq!((native.min, native.max), (per_sample.min, per_sample.max));
    assert!((native.m2 - per_sample.m2).abs() <= 1e-12 * per_sample.m2.max(1.0));
}
use crate::raster::mosaic::OverlapRule;
use crate::raster::GeoTiffStreamReader;
use std::collections::BTreeMap;

#[test]
fn projected_final_tile_finishes_cells_at_their_last_row() {
    use tiff::encoder::{colortype, TiffEncoder};
    use tiff::tags::Tag;
    let make_tile = |start: u32| {
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut encoder = TiffEncoder::new(file.as_file()).unwrap();
        let mut image = encoder.new_image::<colortype::Gray32Float>(16, 64).unwrap();
        let tags = image.encoder();
        tags.write_tag(
            Tag::GeoKeyDirectoryTag,
            &[1u16, 1, 0, 1, 3072, 0, 1, 2154][..],
        )
        .unwrap();
        tags.write_tag(Tag::ModelPixelScaleTag, &[100.0f64, 100.0, 0.0][..])
            .unwrap();
        tags.write_tag(
            Tag::ModelTiepointTag,
            &[
                0.0f64,
                0.0,
                0.0,
                700_000.0 + 100.0 * f64::from(start),
                6_600_000.0,
                0.0,
            ][..],
        )
        .unwrap();
        let pixels: Vec<_> = (0..64)
            .flat_map(|r| (0..16).map(move |c| (start + c + r) as f32))
            .collect();
        image.write_data(&pixels).unwrap();
        file
    };
    let left = make_tile(0);
    let right = make_tile(16);
    let paths = [left.path().to_owned(), right.path().to_owned()];
    let mosaic = Arc::new(MosaicReader::open(&paths, None, None, OverlapRule::First).unwrap());
    let mut config = MultiResolutionConfig::single(9);
    config.transfer = TransferMode::OVERLAY;
    let scan = || TransferStream::<ContinuousAccumulator>::new(mosaic.clone(), &config).unwrap();
    let drain = |mut s: TransferStream<ContinuousAccumulator>| {
        let mut cells = BTreeMap::new();
        while s
            .drain_into(128, |_, _, id, a| {
                assert!(cells.insert(id, a).is_none());
            })
            .unwrap()
            > 0
        {}
        cells
    };
    let reference = drain(scan());
    let mut split = scan();
    let last = split.source.blocks.pop().unwrap();
    assert_eq!((last.tile, last.rows.clone()), (1, 0..64));
    // Split the final tile explicitly so this small regression is independent
    // of the production planner's target block size.
    for rows in [0..32, 32..64] {
        split.source.blocks.push(Block {
            extent: raw_block_extent(&mosaic.tiles[1], &rows, &last.cols),
            last_of_tile: rows.end == 64,
            rows,
            ..last.clone()
        });
    }
    split.advance_until_completed(1).unwrap();
    assert_eq!(split.source.next, 2);
    assert!(!split.output.is_empty());
    assert!(split.pending[0]
        .values()
        .any(|p| p.end_row.is_some_and(|r| r > 32) && p.touched));
    let actual = drain(split);
    assert!(reference.keys().eq(actual.keys()));
    for (id, a) in actual {
        let want = &reference[&id];
        assert!((a.count - want.count).abs() < 1e-8);
        assert!((a.sum - want.sum).abs() < 1e-7);
    }
}

/// A geographic (EPSG:4326) float raster with square-or-not pixels.
fn geographic_raster(
    width: u32,
    height: u32,
    origin: (f64, f64),
    pixel: (f64, f64),
    value: impl Fn(u32, u32) -> f32,
) -> tempfile::NamedTempFile {
    use tiff::encoder::{colortype, TiffEncoder};
    use tiff::tags::Tag;
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut encoder = TiffEncoder::new(file.as_file()).unwrap();
    let mut image = encoder
        .new_image::<colortype::Gray32Float>(width, height)
        .unwrap();
    let tags = image.encoder();
    tags.write_tag(
        Tag::GeoKeyDirectoryTag,
        &[1u16, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326][..],
    )
    .unwrap();
    tags.write_tag(Tag::ModelPixelScaleTag, &[pixel.0, pixel.1, 0.0][..])
        .unwrap();
    tags.write_tag(
        Tag::ModelTiepointTag,
        &[0.0f64, 0.0, 0.0, origin.0, origin.1, 0.0][..],
    )
    .unwrap();
    let pixels: Vec<_> = (0..height)
        .flat_map(|r| (0..width).map(move |c| (r, c)))
        .map(|(r, c)| value(c, r))
        .collect();
    image.write_data(&pixels).unwrap();
    file
}

/// Cells, plus the worker batches run and cells retried serially.
fn overlay_scan(
    file: &tempfile::NamedTempFile,
    grid: GridKind,
    resolution: u8,
    workers: Option<usize>,
    mass_preserve: bool,
) -> (BTreeMap<u64, ContinuousAccumulator>, usize, usize) {
    overlay_scan_in(file, grid, resolution, workers, None, mass_preserve)
}

fn overlay_scan_in(
    file: &tempfile::NamedTempFile,
    grid: GridKind,
    resolution: u8,
    workers: Option<usize>,
    bbox: Option<[f64; 4]>,
    mass_preserve: bool,
) -> (BTreeMap<u64, ContinuousAccumulator>, usize, usize) {
    let (cells, stream) = overlay_scan_stream(file, grid, resolution, workers, bbox, mass_preserve);
    (cells, stream.overlap_batches, stream.overlap_retries)
}

fn overlay_scan_stream(
    file: &tempfile::NamedTempFile,
    grid: GridKind,
    resolution: u8,
    workers: Option<usize>,
    bbox: Option<[f64; 4]>,
    mass_preserve: bool,
) -> (
    BTreeMap<u64, ContinuousAccumulator>,
    TransferStream<ContinuousAccumulator>,
) {
    let mosaic = Arc::new(
        MosaicReader::open(&[file.path().to_owned()], None, None, OverlapRule::First).unwrap(),
    );
    let mut config = MultiResolutionConfig::single(resolution).with_grid(grid);
    config.bbox = bbox;
    config.transfer = TransferMode::Overlay {
        weighted: mass_preserve,
        mass_preserve,
    };
    config.aggregation_workers = workers;
    let mut stream = TransferStream::<ContinuousAccumulator>::new(mosaic, &config).unwrap();
    let mut cells = BTreeMap::new();
    while stream
        .drain_into(128, |_, _, id, a| {
            assert!(cells.insert(id, a).is_none());
        })
        .unwrap()
        > 0
    {}
    (cells, stream)
}

#[test]
fn overlay_workers_clip_cell_batches_and_hand_oversized_cells_back() {
    // Fine cells: pixels a few times smaller than a cell, so every batch
    // of cells is handled in parallel with zero retries.
    let fine = geographic_raster(60, 48, (-122.45, 37.80), (0.001, 0.001), |c, r| {
        (1 + (3 * c + r) % 23) as f32
    });
    let (serial, serial_batches, _) = overlay_scan(&fine, GridKind::H3, 10, Some(1), false);
    let (parallel, batches, retries) = overlay_scan(&fine, GridKind::H3, 10, Some(4), false);
    let (ambient, ambient_batches, _) = overlay_scan(&fine, GridKind::H3, 10, None, false);
    assert!(serial.len() > 128);
    assert_eq!(serial_batches, 0, "one worker must run serially");
    assert!(batches > 0, "four workers never ran a direct batch");
    assert!(ambient_batches > 0, "ambient default never ran in parallel");
    assert_eq!(retries, 0);
    assert_eq!(parallel, serial);
    assert_eq!(ambient, serial);

    // Narrow columns and tall rows: direct parallel overlay handles oversized cells
    // natively with zero retries, while mass_preserve prepared overlaps still retry.
    let narrow = geographic_raster(2048, 8, (-122.45, 37.80), (0.000002, 0.25), |c, r| {
        (1 + (c + 3 * r) % 31) as f32
    });
    let (serial_direct, _, _) = overlay_scan(&narrow, GridKind::H3, 8, Some(1), false);
    let (par_direct, batches_direct, retries_direct) =
        overlay_scan(&narrow, GridKind::H3, 8, Some(4), false);
    assert!(serial_direct
        .values()
        .any(|a| a.count > MAX_PREPARED_OVERLAPS as f64));
    assert!(batches_direct > 0);
    assert_eq!(retries_direct, 0);
    assert_eq!(par_direct, serial_direct);

    let (serial_mp, _, _) = overlay_scan(&narrow, GridKind::H3, 8, Some(1), true);
    let (par_mp, batches_mp, retries_mp) = overlay_scan(&narrow, GridKind::H3, 8, Some(4), true);
    assert!(batches_mp > 0, "four workers never prepared a batch");
    assert!(retries_mp > 0, "no oversized cell was handed back");
    assert_eq!(par_mp, serial_mp);
}

#[test]
fn parallel_direct_overlay_matches_serial_with_large_cells_and_all_nodata_tiles() {
    use tiff::encoder::{colortype, TiffEncoder};
    use tiff::tags::Tag;

    // Strips: strips 0..4 are all NoData, strips 4..12 mix valid and NoData, at res 6
    // where each H3 cell covers > 512 pixels (previously excluded from parallel overlay).
    let (w, h, rps) = (128u32, 96u32, 8u32);
    let nodata = -9999.0f32;
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut encoder = TiffEncoder::new(file.as_file()).unwrap();
    let mut image = encoder.new_image::<colortype::Gray32Float>(w, h).unwrap();
    image.rows_per_strip(rps).unwrap();
    let tags = image.encoder();
    tags.write_tag(
        Tag::GeoKeyDirectoryTag,
        &[1u16, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326][..],
    )
    .unwrap();
    tags.write_tag(Tag::ModelPixelScaleTag, &[0.002f64, 0.002, 0.0][..])
        .unwrap();
    tags.write_tag(
        Tag::ModelTiepointTag,
        &[0.0f64, 0.0, 0.0, -122.5, 37.9, 0.0][..],
    )
    .unwrap();
    tags.write_tag(Tag::Unknown(42113), "-9999").unwrap();
    let pixels: Vec<f32> = (0..h)
        .flat_map(|r| {
            (0..w).map(move |c| {
                if r < 32 || (r + c) % 7 == 0 {
                    nodata
                } else {
                    ((r * 5 + c) % 13 + 1) as f32
                }
            })
        })
        .collect();
    image.write_data(&pixels).unwrap();

    let mosaic = Arc::new(
        MosaicReader::open(&[file.path().to_owned()], None, None, OverlapRule::First).unwrap(),
    );

    let drain_cont = |workers: Option<usize>, emit: bool, cov: Option<f64>, quantiles: bool| {
        let mut cfg = MultiResolutionConfig::new(vec![6, 7]);
        cfg.transfer = TransferMode::OVERLAY;
        cfg.aggregation_workers = workers;
        cfg.valid_coverage_threshold = cov;
        if emit {
            cfg.nodata_policy = NodataPolicy::Emit;
        }
        if quantiles {
            cfg.quantiles = vec![
                crate::aggregator::multi_horizon::QuantileTarget::Percentile(0.5, "p50".into()),
            ];
        }
        let mut stream =
            TransferStream::<ContinuousAccumulator>::new(mosaic.clone(), &cfg).unwrap();
        let mut out = BTreeMap::new();
        while stream
            .drain_into(128, |_, res, id, acc| {
                assert!(out.insert((res, id), acc).is_none());
            })
            .unwrap()
            > 0
        {}
        (out, stream.overlap_batches, stream.overlap_retries)
    };

    for (emit, cov, quantiles) in [
        (false, None, false),
        (false, Some(0.5), false),
        (true, None, false),
        (false, None, true),
    ] {
        let (s1, b1, _) = drain_cont(Some(1), emit, cov, quantiles);
        let (s4, b4, r4) = drain_cont(Some(4), emit, cov, quantiles);
        let (sa, ba, _) = drain_cont(None, emit, cov, quantiles);
        assert!(!s1.is_empty());
        assert_eq!(b1, 0);
        assert!(b4 > 0, "emit={emit} cov={cov:?} quantiles={quantiles}");
        assert!(ba > 0);
        assert_eq!(r4, 0);
        assert_eq!(s4, s1, "emit={emit} cov={cov:?} quantiles={quantiles}");
        assert_eq!(sa, s1, "emit={emit} cov={cov:?} quantiles={quantiles}");
    }

    // Categorical + OverlayPartial (checks NEEDS_COVER retains cover over AllNoData strips).
    let drain_part = |workers: Option<usize>| {
        let mut cfg = MultiResolutionConfig::new(vec![6, 7]);
        cfg.transfer = TransferMode::OVERLAY;
        cfg.aggregation_workers = workers;
        let mut stream =
            TransferStream::<super::super::OverlayPartial>::new(mosaic.clone(), &cfg).unwrap();
        let mut out = BTreeMap::new();
        while stream
            .drain_into(128, |_, res, id, part| {
                assert!(out.insert((res, id), (part.covered, part.stats)).is_none());
            })
            .unwrap()
            > 0
        {}
        (out, stream.overlap_batches)
    };
    let (p1, pb1) = drain_part(Some(1));
    let (p4, pb4) = drain_part(Some(4));
    assert_eq!(pb1, 0);
    assert!(pb4 > 0);
    assert!(p1.values().any(|(cov, st)| *cov > 0.0 && st.count == 0.0));
    assert_eq!(p4, p1);

    let drain_cat = |workers: Option<usize>| {
        let mut cfg = MultiResolutionConfig::new(vec![6, 7]);
        cfg.transfer = TransferMode::Overlay {
            weighted: false,
            mass_preserve: false,
        };
        cfg.aggregation_workers = workers;
        let mut stream =
            TransferStream::<CategoricalAccumulator>::new(mosaic.clone(), &cfg).unwrap();
        let mut out = BTreeMap::new();
        while stream
            .drain_into(128, |_, res, id, acc| {
                assert!(out.insert((res, id), acc).is_none());
            })
            .unwrap()
            > 0
        {}
        (out, stream.overlap_batches)
    };
    let (c1, cb1) = drain_cat(Some(1));
    let (c4, cb4) = drain_cat(Some(4));
    assert_eq!(cb1, 0);
    assert!(cb4 > 0);
    assert_eq!(c4, c1);
}

fn geographic_multi_strip_raster(
    width: u32,
    height: u32,
    rows_per_strip: u32,
    nodata: f32,
    sparse_strips: &[usize],
) -> tempfile::NamedTempFile {
    use tiff::encoder::{colortype, TiffEncoder};
    use tiff::tags::Tag;

    let file = tempfile::NamedTempFile::new().unwrap();
    let mut encoder = TiffEncoder::new(file.as_file()).unwrap();
    let mut image = encoder
        .new_image::<colortype::Gray32Float>(width, height)
        .unwrap();
    image.rows_per_strip(rows_per_strip).unwrap();
    let tags = image.encoder();
    tags.write_tag(
        Tag::GeoKeyDirectoryTag,
        &[1u16, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326][..],
    )
    .unwrap();
    tags.write_tag(Tag::ModelPixelScaleTag, &[0.002f64, 0.002, 0.0][..])
        .unwrap();
    tags.write_tag(
        Tag::ModelTiepointTag,
        &[0.0f64, 0.0, 0.0, -122.5, 37.85, 0.0][..],
    )
    .unwrap();
    tags.write_tag(Tag::Unknown(42113), &format!("{nodata}")[..])
        .unwrap();
    let pixels: Vec<f32> = (0..height)
        .flat_map(|r| {
            let strip = (r / rows_per_strip) as usize;
            let is_sparse = sparse_strips.contains(&strip);
            (0..width).map(move |c| {
                if is_sparse || (r + c) % 19 == 0 {
                    nodata
                } else {
                    ((r * 3 + c) % 17 + 1) as f32
                }
            })
        })
        .collect();
    image.write_data(&pixels).unwrap();
    file
}

#[test]
fn mass_preserve_accumulation_runs_in_parallel_batches() {
    // Conservation across workers is covered by the transfer_modes integration
    // suite; this only checks that the second pass really used worker batches.
    let empty_strips = [3, 11];
    let raster = geographic_multi_strip_raster(128, 96, 4, -9999.0, &empty_strips);
    let bbox = Some([-122.468, 37.674, -122.276, 37.834]);
    for (grid, res) in [
        (GridKind::H3, 8),
        (GridKind::S2, 12),
        (GridKind::Healpix, 12),
    ] {
        let (serial, serial_stream) = overlay_scan_stream(&raster, grid, res, Some(1), bbox, true);
        let (parallel, stream) = overlay_scan_stream(&raster, grid, res, Some(4), bbox, true);
        assert_eq!(serial_stream.accumulate_batches, 0, "{grid}");
        assert!(stream.accumulate_batches > 0, "{grid}");
        assert_eq!(parallel, serial, "{grid}");
    }
}

#[test]
fn plan_run_chunk_misses_skips_sparse_and_deduplicates_overlaps() {
    let file = geographic_multi_strip_raster(16, 24, 2, -9999.0, &[1, 4]);
    let mut reader = GeoTiffStreamReader::open(file.path()).unwrap();
    let info = Arc::make_mut(reader.chunk_info.as_mut().unwrap());
    for s in [1usize, 4] {
        Arc::make_mut(&mut info.chunk_offsets)[s] = 0;
        Arc::make_mut(&mut info.chunk_bytes)[s] = 0;
    }
    let tile = TileDescriptor::new(0, reader, None).unwrap();
    let extent = Some(RawBlockExtent {
        centre_lon: -122.45,
        west: -0.05,
        east: 0.05,
        south: 37.8,
        north: 37.85,
        full_lon: false,
    });

    // Adjacent overlay blocks within strip 0 (0..1, 1..2) followed by strip 1 (sparse),
    // strip 2 (4..6), plus None extent block.
    let blocks = vec![
        Block {
            tile: 0,
            rows: 0..1,
            cols: 0..16,
            extent: extent.clone(),
            last_of_tile: false,
        },
        Block {
            tile: 0,
            rows: 1..2,
            cols: 0..16,
            extent: extent.clone(),
            last_of_tile: false,
        },
        Block {
            tile: 0,
            rows: 2..4,
            cols: 0..16,
            extent: extent.clone(),
            last_of_tile: false,
        },
        Block {
            tile: 0,
            rows: 4..6,
            cols: 0..16,
            extent: None,
            last_of_tile: false,
        },
        Block {
            tile: 0,
            rows: 6..10,
            cols: 0..16,
            extent,
            last_of_tile: true,
        },
    ];
    let plan = |blocks: &[Block]| {
        plan_run_chunk_misses(
            &tile,
            blocks,
            &[1],
            TransferMode::OVERLAY,
            GridKind::H3,
            8,
            &SamplingPattern::center(),
        )
    };
    let (misses, covered, max_window_chunks) = plan(&blocks);
    assert_eq!(covered, 5);
    // Strip 0 missed once on block 0, hit on block 1; strip 1 sparse; strip 2 skipped (bbox None);
    // strips 3 and 4 missed on block 4, with strip 4 sparse -> [0, 3].
    assert_eq!(misses, vec![0, 3]);
    // Every window holds one stored strip (sparse strips are never decoded).
    assert_eq!(max_window_chunks, 1);

    // One window over strips 0..=3 holds strips 0, 2 and 3; strip 1 is sparse.
    let tall = [Block {
        rows: 0..8,
        ..blocks[0].clone()
    }];
    assert_eq!(plan(&tall), (vec![0, 2, 3], 1, 3));
}

#[test]
fn prefetched_overlay_and_interpolate_match_single_worker() {
    let file = geographic_multi_strip_raster(48, 64, 2, -9999.0, &[3, 11]);
    let mut reader = GeoTiffStreamReader::open(file.path()).unwrap();
    let info = Arc::make_mut(reader.chunk_info.as_mut().unwrap());
    for s in [3usize, 11] {
        Arc::make_mut(&mut info.chunk_offsets)[s] = 0;
        Arc::make_mut(&mut info.chunk_bytes)[s] = 0;
    }
    let mosaic = Arc::new(MosaicReader::from_single_reader(reader, None, None).unwrap());

    for mode in [
        TransferMode::OVERLAY,
        TransferMode::Overlay {
            weighted: true,
            mass_preserve: true,
        },
        TransferMode::Interpolate(Interpolation::Bilinear),
    ] {
        let mut single_cfg = MultiResolutionConfig::new(vec![6, 7]);
        single_cfg.transfer = mode;
        single_cfg.decode_workers = 1;

        let mut multi_cfg = single_cfg.clone();
        multi_cfg.decode_workers = 4;

        let drain_cont = |cfg: &MultiResolutionConfig| {
            let mut stream =
                TransferStream::<ContinuousAccumulator>::new(mosaic.clone(), cfg).unwrap();
            let mut out = BTreeMap::new();
            while stream
                .drain_into(128, |_, res, id, acc| {
                    assert!(out.insert((res, id), acc).is_none());
                })
                .unwrap()
                > 0
            {}
            out
        };
        let single = drain_cont(&single_cfg);
        let multi = drain_cont(&multi_cfg);
        assert!(!single.is_empty());
        assert_eq!(
            single.keys().collect::<Vec<_>>(),
            multi.keys().collect::<Vec<_>>()
        );
        for (k, a) in single {
            let b = &multi[&k];
            assert!((a.count - b.count).abs() < 1e-12, "{mode:?} {k:?}");
            assert!((a.sum - b.sum).abs() < 1e-12, "{mode:?} {k:?}");
            assert!((a.m2 - b.m2).abs() < 1e-12, "{mode:?} {k:?}");
        }
    }

    // Categorical overlay across multiple chunks and resolutions.
    let mut cat_single = MultiResolutionConfig::new(vec![6, 7]);
    cat_single.transfer = TransferMode::Overlay {
        weighted: false,
        mass_preserve: false,
    };
    cat_single.decode_workers = 1;
    let mut cat_multi = cat_single.clone();
    cat_multi.decode_workers = 4;
    let drain_cat = |cfg: &MultiResolutionConfig| {
        let mut stream =
            TransferStream::<CategoricalAccumulator>::new(mosaic.clone(), cfg).unwrap();
        let mut out = BTreeMap::new();
        while stream
            .drain_into(128, |_, res, id, acc| {
                assert!(out.insert((res, id), acc).is_none());
            })
            .unwrap()
            > 0
        {}
        out
    };
    let cat1 = drain_cat(&cat_single);
    let cat4 = drain_cat(&cat_multi);
    assert!(!cat1.is_empty());
    assert_eq!(cat1, cat4);
}

#[test]
fn parallel_interpolate_matches_serial() {
    let file = geographic_multi_strip_raster(64, 64, 16, -9999.0, &[]);
    let reader = GeoTiffStreamReader::open(file.path()).unwrap();
    let mosaic = Arc::new(MosaicReader::from_single_reader(reader, None, None).unwrap());

    for method in [Interpolation::Bilinear, Interpolation::Bicubic] {
        let drain_cont = |workers: Option<usize>| {
            let mut cfg = MultiResolutionConfig::new(vec![9]);
            cfg.transfer = TransferMode::Interpolate(method);
            cfg.aggregation_workers = workers;
            let mut stream =
                TransferStream::<ContinuousAccumulator>::new(mosaic.clone(), &cfg).unwrap();
            let mut out = BTreeMap::new();
            while stream
                .drain_into(256, |_, res, id, acc| {
                    assert!(out.insert((res, id), acc).is_none());
                })
                .unwrap()
                > 0
            {}
            (out, stream.overlap_batches)
        };
        let (s1, b1) = drain_cont(Some(1));
        let (s4, b4) = drain_cont(Some(4));
        let (s_amb, b_amb) = drain_cont(None);
        assert_eq!(b1, 0);
        assert!(b4 > 0, "{method:?}");
        assert!(b_amb > 0, "{method:?}");
        assert!(!s1.is_empty());
        assert_eq!(s4, s1, "{method:?} dedicated parallel != serial");
        assert_eq!(s_amb, s1, "{method:?} ambient parallel != serial");
    }

    let drain_cat = |workers: Option<usize>| {
        let mut cfg = MultiResolutionConfig::new(vec![9]);
        cfg.transfer = TransferMode::Interpolate(Interpolation::Nearest);
        cfg.aggregation_workers = workers;
        let mut stream =
            TransferStream::<CategoricalAccumulator>::new(mosaic.clone(), &cfg).unwrap();
        let mut out = BTreeMap::new();
        while stream
            .drain_into(256, |_, res, id, acc| {
                assert!(out.insert((res, id), acc).is_none());
            })
            .unwrap()
            > 0
        {}
        (out, stream.overlap_batches)
    };
    let (c1, cb1) = drain_cat(Some(1));
    let (c4, cb4) = drain_cat(Some(4));
    let (camb, cb_amb) = drain_cat(None);
    assert_eq!(cb1, 0);
    assert!(cb4 > 0);
    assert!(cb_amb > 0);
    assert!(!c1.is_empty());
    assert_eq!(c4, c1);
    assert_eq!(camb, c1);
}

#[test]
fn a5_cells_in_bbox_handles_metre_scale_strips_at_fine_resolutions() {
    // About 4 km wide and 5 m tall at the equator. The fill guard's spherical cap
    // is far larger than the strip, so the slices must be narrower than 0.05 degrees.
    let res = 24;
    let bbox = [0.0, 0.0, 0.036, 0.000_045];
    let cells = cells_in_bbox(GridKind::A5, bbox, res, ContainmentMode::ContainsCentroid)
        .expect("a strip that fits the cell budget must not be rejected");
    let area_m2 = 0.036_f64.to_radians() * 6_371_007.2 * 0.000_045_f64.to_radians() * 6_371_007.2;
    let expected = area_m2 / GridKind::A5.area_m2(res);
    let ratio = cells.len() as f64 / expected;
    assert!(
        (0.8..1.2).contains(&ratio),
        "{} cells, expected about {expected:.0}",
        cells.len()
    );
}

#[test]
fn a5_cells_in_bbox_covers_wide_thin_strip() {
    let res = 10;
    for bbox in [
        [-125.0, 39.8, -67.0, 40.0],
        [-125.0, -40.0, -67.0, -39.8],
        [175.0, 39.8, -175.0, 40.0],
    ] {
        let covered = cells_in_bbox(GridKind::A5, bbox, res, ContainmentMode::Covers).unwrap();
        let set: FxHashSet<u64> = covered.iter().copied().collect();
        assert!(!set.is_empty(), "empty cover for {bbox:?}");

        let [west, south, east, north] = bbox;
        let spans = if west <= east {
            vec![(west, east)]
        } else {
            vec![(west, 180.0), (-180.0, east)]
        };
        let mut sampled = 0usize;
        for (sw, se) in spans {
            for i in 0..=200 {
                let lon = sw + (se - sw) * f64::from(i) / 200.0;
                for j in 0..=10 {
                    let lat = south + (north - south) * f64::from(j) / 10.0;
                    let cell = GridKind::A5.cell_at(lat, lon, res).unwrap();
                    assert!(
                        set.contains(&cell),
                        "missing A5 cell {cell:#x} at ({lon}, {lat}) for bbox {bbox:?}"
                    );
                    sampled += 1;
                }
            }
        }
        assert!(sampled > 2000);
    }

    // ContainsCentroid must also retain cells along the full width of a thin strip,
    // without bowing past the strip's southern chord.
    let wide_strip = [-125.0, 39.8, -67.0, 40.0];
    let centered = cells_in_bbox(
        GridKind::A5,
        wide_strip,
        res,
        ContainmentMode::ContainsCentroid,
    )
    .unwrap();
    let center_set: FxHashSet<u64> = centered.iter().copied().collect();
    let cover_all = cells_in_bbox(GridKind::A5, wide_strip, res, ContainmentMode::Covers).unwrap();
    let mut checked_in = 0usize;
    for cell in cover_all {
        if let Some((lat, lon)) = GridKind::A5.center_lat_lng(cell) {
            let lon = wrap_lon_180(lon);
            if (wide_strip[0]..=wide_strip[2]).contains(&lon)
                && (wide_strip[1]..=wide_strip[3]).contains(&lat)
            {
                assert!(
                    center_set.contains(&cell),
                    "ContainsCentroid missed interior cell {cell:#x} at ({lon}, {lat})"
                );
                checked_in += 1;
            }
        }
    }
    assert!(
        checked_in > 50,
        "expected >50 interior CONUS cells, got {checked_in}"
    );
}

#[test]
fn polar_cells_honour_the_bbox_in_direct_overlay() {
    // The cell holding the pole is assigned whole pixels by center. A bbox must
    // still drop the pixels outside it, as it does for every other cell.
    let (west, north, step) = (-10.0, 90.0, 0.05);
    let value = |c: u32, r: u32| (1 + (7 * c + 3 * r) % 41) as f32;
    let raster = geographic_raster(400, 300, (west, north), (step, step), value);
    let cut = [west - 1.0, 70.0, 0.0, 90.0];
    let (clipped, _, _) = overlay_scan_in(&raster, GridKind::H3, 3, None, Some(cut), false);
    let masked = geographic_raster(400, 300, (west, north), (step, step), |c, r| {
        if c < 200 {
            value(c, r)
        } else {
            f32::NAN
        }
    });
    let (expected, _, _) = overlay_scan(&masked, GridKind::H3, 3, None, false);
    let pole = GridKind::H3.cell_at(89.99, -5.0, 3).unwrap();
    assert!(GridKind::H3.interior_pole(pole).is_some(), "pole cell");
    let (got, want) = (&clipped[&pole], &expected[&pole]);
    assert_eq!(got.count, want.count);
    assert_eq!(got.sum, want.sum);
}

#[test]
fn nested_rollup_clips_once_for_categorical_and_per_resolution_for_continuous() {
    // Class codes stored as floats: the categorical scan rolls the finest S2 level up
    // into the coarser one, while variance-carrying continuous scans clip each level.
    let raster = geographic_raster(64, 48, (-122.45, 37.80), (0.002, 0.002), |c, r| {
        (1 + (3 * c + r) % 5) as f32
    });
    let mosaic = || {
        Arc::new(
            MosaicReader::open(&[raster.path().to_owned()], None, None, OverlapRule::First)
                .unwrap(),
        )
    };
    let config = |resolutions: Vec<u8>| {
        let mut config = MultiResolutionConfig::new(resolutions).with_grid(GridKind::S2);
        config.transfer = TransferMode::OVERLAY;
        config.aggregation_workers = Some(1);
        config
    };

    let mut categorical =
        TransferStream::<CategoricalAccumulator>::new(mosaic(), &config(vec![12, 14])).unwrap();
    while categorical.drain_into(256, |_, _, _, _| {}).unwrap() > 0 {}
    assert_eq!(categorical.overlay_passes, categorical.source.blocks.len());

    let drain = |resolutions: Vec<u8>| {
        let mut stream =
            TransferStream::<ContinuousAccumulator>::new(mosaic(), &config(resolutions)).unwrap();
        let mut cells = BTreeMap::new();
        while stream
            .drain_into(256, |_, res, id, acc| {
                cells.insert((res, id), acc);
            })
            .unwrap()
            > 0
        {}
        (cells, stream.overlay_passes, stream.source.blocks.len())
    };
    let (multi, passes, blocks) = drain(vec![12, 14]);
    assert_eq!(passes, 2 * blocks, "continuous scans clip every resolution");
    let (coarse, _, _) = drain(vec![12]);
    let multi_coarse: BTreeMap<_, _> = multi
        .into_iter()
        .filter(|((res, _), _)| *res == 12)
        .collect();
    assert!(!coarse.is_empty());
    assert_eq!(multi_coarse.len(), coarse.len());
    for (key, acc) in &coarse {
        let got = &multi_coarse[key];
        assert_eq!(
            got.variance().to_bits(),
            acc.variance().to_bits(),
            "{key:?}"
        );
        assert_eq!(got.sum.to_bits(), acc.sum.to_bits(), "{key:?}");
    }
}

#[test]
fn bbox_selection_keeps_interior_runs_on_the_slice_path() {
    // About 50 pixels across an H3 res-8 cell, so interiors form long runs.
    let (west, north, step) = (-122.45, 37.80, 0.0002);
    let value = |c: u32, r: u32| (1 + (7 * c + 3 * r) % 41) as f32;
    let raster = geographic_raster(240, 160, (west, north), (step, step), value);
    let (unbounded, _, _) = overlay_scan(&raster, GridKind::H3, 8, Some(1), false);
    assert!(!unbounded.is_empty());

    // A bbox enclosing the raster selects every pixel: identical results.
    let all = [west - 1.0, north - 1.0, west + 1.0, north + 1.0];
    let (enclosed, _, _) = overlay_scan_in(&raster, GridKind::H3, 8, Some(1), Some(all), false);
    assert_eq!(enclosed, unbounded);

    // A bbox cutting through cells must match NoData outside it.
    let cut_col = 101;
    let cut = [
        west - 1.0,
        north - 1.0,
        west + cut_col as f64 * step,
        north + 1.0,
    ];
    let (clipped, _, _) = overlay_scan_in(&raster, GridKind::H3, 8, Some(1), Some(cut), false);
    let masked = geographic_raster(240, 160, (west, north), (step, step), |c, r| {
        if c < cut_col {
            value(c, r)
        } else {
            f32::NAN
        }
    });
    let (expected, _, _) = overlay_scan(&masked, GridKind::H3, 8, Some(1), false);
    let mut compared = 0;
    for (id, got) in &clipped {
        let Some(want) = expected.get(id) else {
            continue;
        };
        compared += 1;
        assert_eq!(got.count, want.count, "cell {id:x}");
        assert_eq!((got.min, got.max), (want.min, want.max), "cell {id:x}");
        assert!(
            (got.sum - want.sum).abs() <= 1e-9 * want.sum.abs(),
            "cell {id:x}"
        );
        assert!(
            (got.m2 - want.m2).abs() <= 1e-9 * want.m2.abs().max(1.0),
            "cell {id:x}"
        );
    }
    assert!(compared > 10, "only {compared} cells compared");
}

/// A WGS84 raster spanning `degrees` of longitude from 180° W, in one strip.
fn longitude_span_raster(width: u32, degrees: f64) -> tempfile::NamedTempFile {
    use tiff::encoder::{colortype, TiffEncoder};
    use tiff::tags::Tag;

    let file = tempfile::NamedTempFile::new().unwrap();
    let mut encoder = TiffEncoder::new(file.as_file()).unwrap();
    let mut image = encoder
        .new_image::<colortype::Gray32Float>(width, 4)
        .unwrap();
    let tags = image.encoder();
    tags.write_tag(
        Tag::GeoKeyDirectoryTag,
        &[1u16, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326][..],
    )
    .unwrap();
    let pixel = degrees / f64::from(width);
    tags.write_tag(Tag::ModelPixelScaleTag, &[pixel, 1.0, 0.0][..])
        .unwrap();
    tags.write_tag(
        Tag::ModelTiepointTag,
        &[0.0f64, 0.0, 0.0, -180.0, 2.0, 0.0][..],
    )
    .unwrap();
    image.write_data(&vec![1.0f32; width as usize * 4]).unwrap();
    file
}

#[test]
fn seam_windows_of_global_rasters_read_both_edges_and_skip_the_middle() {
    let open = |degrees| {
        let file = longitude_span_raster(100, degrees);
        let reader = GeoTiffStreamReader::open(file.path()).unwrap();
        (file, TileDescriptor::new(0, reader, None).unwrap())
    };
    let (_global_file, global) = open(360.0);
    let (_partial_file, partial) = open(350.0);
    assert!(wraps_longitude(&global));
    assert!(!wraps_longitude(&partial));
    assert!(periodic_longitude_bounds(&partial).is_some());

    let window = |tile: &TileDescriptor, cols: Range<u32>, margin| {
        let w = interpolate_window_cols(tile, &cols, margin);
        (w.cols, w.gap, w.wraps)
    };
    // Away from the edges, the block reads its margins only.
    assert_eq!(window(&global, 40..50, 5), (35..55, None, false));
    // At the west edge, it also reads the overhang at the east edge.
    assert_eq!(window(&global, 2..10, 5), (0..100, Some(15..97), true));
    // At the east edge, the overhang at the west edge.
    assert_eq!(window(&global, 90..98, 5), (0..100, Some(3..85), true));
    // A margin reaching both edges, or wider than the gap between them, reads it all.
    assert_eq!(window(&global, 2..98, 5), (0..100, None, true));
    assert_eq!(window(&global, 0..60, 45), (0..100, None, true));
    // A raster short of 360° clamps at its edges, as before.
    assert_eq!(window(&partial, 2..10, 5), (0..15, None, false));

    // Chunks wholly inside the gap are skipped; partly inside ones are read.
    let gap = Some(15..97);
    assert!(!chunk_col_in_gap(0, 10, 100, gap.as_ref()));
    assert!(!chunk_col_in_gap(1, 10, 100, gap.as_ref()));
    assert!(chunk_col_in_gap(2, 10, 100, gap.as_ref()));
    assert!(chunk_col_in_gap(8, 10, 100, gap.as_ref()));
    assert!(!chunk_col_in_gap(9, 10, 100, gap.as_ref()));
    assert!(!chunk_col_in_gap(5, 10, 100, None));
}

#[test]
fn deferred_samples_at_a_shared_file_edge_come_from_the_file_with_a_pixel_there() {
    // Two 4-column files meeting at 1°E. Footprints include their east edge, pixels do
    // not: under `First` the west file wins the edge point but has no pixel there.
    let west = geographic_raster(4, 4, (0.0, 1.0), (0.25, 0.25), |_, _| 10.0);
    let east = geographic_raster(4, 4, (1.0, 1.0), (0.25, 0.25), |_, _| 50.0);
    for rule in [OverlapRule::First, OverlapRule::Cutline] {
        let mosaic = MosaicReader::open(
            &[west.path().to_owned(), east.path().to_owned()],
            None,
            None,
            rule,
        )
        .unwrap();
        let owner = |centre, px, lon| {
            sample_owner(&mosaic, centre, px, lon, 0.5)
                .unwrap()
                .map(|(tile, c, r)| (tile.tile_idx, c, r))
        };
        // The edge point is column 0 of the east file, from either center tile.
        let (idx, col, row) = owner(0, None, 1.0).unwrap();
        assert_eq!((idx, col), (1, 0.0), "{rule:?}");
        assert!((row - 2.0).abs() < 1e-9);
        assert_eq!(
            owner(1, Some((0.0, 2.0)), 1.0),
            Some((1, 0.0, 2.0)),
            "{rule:?}"
        );
        // Inside a file, the file itself; off both, nothing.
        assert_eq!(owner(1, None, 0.5).map(|s| s.0), Some(0));
        assert_eq!(owner(0, None, 3.0), None);
    }
}

#[test]
fn row_bands_keep_each_on_demand_window_within_the_row_budget() {
    let rows = [0.5, 3.2, 40.0, 41.7, 300.1, 300.9, 301.4];
    for (method, cap) in [(Interpolation::Nearest, 8), (Interpolation::Lanczos, 16)] {
        let bands = row_bands(&rows, method, |lo, hi| hi - lo < cap);
        // Distant samples never share a window.
        assert_eq!(bands, vec![0..2, 2..4, 4..7], "{method:?}");
        for band in bands {
            let lo = rows[band.start].floor() as i64 - i64::from(method.margin()) - 1;
            let hi = rows[band.end - 1].floor() as i64 + i64::from(method.margin()) + 1;
            assert!(hi - lo < cap, "{method:?}: {band:?}");
        }
    }
    // A cap narrower than one sample's taps still reads each sample once.
    assert_eq!(
        row_bands(&rows[..2], Interpolation::Lanczos, |lo, hi| hi - lo < 1),
        vec![0..1, 1..2]
    );
    assert!(row_bands(&[], Interpolation::Nearest, |_, _| true).is_empty());
}

#[test]
fn deferred_windows_share_the_block_windows_chunks() {
    // One strip: the block's window, rows 0-1, decodes all eight rows.
    let raster = geographic_raster(8, 8, (0.0, 2.0), (0.25, 0.25), |c, r| (r * 8 + c) as f32);
    let mosaic =
        MosaicReader::open(&[raster.path().to_owned()], None, None, OverlapRule::First).unwrap();
    let tile = &mosaic.tiles[0];
    let sel = BandSelection {
        band: 1,
        nodata: None,
        apply_scale_offset: false,
    };
    let mut main = ChunkCache::default();
    RowWindow::load(tile, sel, 0..2, &mut main).unwrap();
    let budget = |main_tile| DeferredBudget {
        prefetcher: None,
        serial_bytes_left: usize::MAX,
        main_tile,
        main_cache: &main,
    };

    // Rows 6-7 lie outside that window but inside its strip: no second decode.
    let profile = crate::run_profile::RunProfile::new();
    let mut on_demand = OnDemandWindows::new(Some(Arc::clone(&profile)));
    let window = on_demand
        .window(tile, &[1], sel, 6..8, 0..8, &budget(tile.tile_idx))
        .unwrap();
    assert_eq!(window.get(3, 7), Some(59.0));
    assert_eq!(profile.report().decoded_bytes, 0);
    assert_eq!(on_demand.held_bytes(), 0, "the shared strip is the block's");
    on_demand.release(None);

    // Without the block's chunks, the strip is decoded again and counted.
    let window = on_demand
        .window(tile, &[1], sel, 6..8, 0..8, &budget(usize::MAX))
        .unwrap();
    assert_eq!(window.get(3, 7), Some(59.0));
    assert!(profile.report().decoded_bytes > 0);
    assert!(on_demand.held_bytes() > 0);
    on_demand.release(None);
    assert_eq!(on_demand.held_bytes(), 0);
}

#[test]
fn deferred_runs_read_no_more_chunk_rows_than_the_budget_left() {
    let raster = geographic_raster(8, 128, (0.0, 32.0), (0.25, 0.25), |_, _| 1.0);
    let mosaic =
        MosaicReader::open(&[raster.path().to_owned()], None, None, OverlapRule::First).unwrap();
    let tile = &mosaic.tiles[0];
    let main = ChunkCache::default();
    let on_demand = OnDemandWindows::new(None);
    let chunk_rows = |bytes_left| {
        on_demand.budget_chunk_rows(
            tile,
            1,
            &DeferredBudget {
                prefetcher: None,
                serial_bytes_left: bytes_left,
                main_tile: usize::MAX,
                main_cache: &main,
            },
        )
    };
    let per_row = window_bytes_per_chunk_row(tile, 1);
    assert_eq!(chunk_rows(0), 0);
    assert_eq!(chunk_rows(per_row), 1);
    assert_eq!(chunk_rows(2 * per_row + 1), 2);

    // Two samples a row apart on either side of a 64-row strip boundary: with room for
    // one strip they are read through separate windows, each holding one strip.
    let rows = [63.2, 64.2];
    let fits = |chunk_cap| move |lo, hi| run_fits(lo, hi, 128, 64, 1 << 20, chunk_cap);
    assert_eq!(
        row_bands(&rows, Interpolation::Nearest, fits(1)),
        vec![0..1, 1..2]
    );
    assert_eq!(
        row_bands(&rows, Interpolation::Nearest, fits(2)),
        vec![0..2]
    );
    // Within one strip they share a window; taps past the raster edge are clamped.
    assert_eq!(
        row_bands(&[1.2, 60.5], Interpolation::Nearest, fits(1)),
        vec![0..2]
    );
    assert!(run_fits(-3, 2, 128, 64, 1 << 20, 1));
    assert!(run_fits(126, 130, 128, 64, 1 << 20, 1));
    // The value cap in rows still applies.
    assert!(!run_fits(0, 40, 128, 64, 40, 1));
}

#[test]
fn files_outside_the_bbox_are_opened_on_demand_and_few_stay_open() {
    // Seven files in a row; the bbox keeps only the last.
    let files: Vec<_> = (0..7)
        .map(|i| geographic_raster(4, 4, (f64::from(i), 1.0), (0.25, 0.25), |_, _| 1.0))
        .collect();
    let paths: Vec<_> = files.iter().map(|f| f.path().to_owned()).collect();
    let mosaic =
        MosaicReader::open(&paths, Some([6.1, 0.1, 6.9, 0.9]), None, OverlapRule::First).unwrap();
    assert_eq!(mosaic.tiles.len(), 1);
    let context: Vec<_> = mosaic.context_bounds().collect();
    assert_eq!(context.len(), 6);
    assert_eq!(mosaic.open_context_tiles(), 0, "nothing opens up front");
    for &(i, _) in &context {
        let tile = mosaic.context_tile(i).unwrap();
        // Each keeps its input index, so on-demand windows tell the files apart.
        assert_eq!(tile.tile_idx, i);
        assert!(mosaic.open_context_tiles() <= 4);
    }
    assert_eq!(mosaic.open_context_tiles(), 4);
    // A file still open is reused rather than reopened.
    let again = mosaic.context_tile(context[5].0).unwrap();
    assert_eq!(again.tile_idx, 5);
    assert_eq!(mosaic.open_context_tiles(), 4);
}

#[test]
fn equal_area_tiles_wrap_only_when_global() {
    use tiff::encoder::{colortype, TiffEncoder};
    use tiff::tags::Tag;

    // EPSG:6933 (cylindrical equal-area): one longitude period along x.
    let ease = CrsTransformer::from_epsg_code(6933).unwrap();
    let half = ease.wgs84_to_source(180.0, 0.0).unwrap().0;
    let write = |width: u32, span: f64| {
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut encoder = TiffEncoder::new(file.as_file()).unwrap();
        let mut image = encoder
            .new_image::<colortype::Gray32Float>(width, 4)
            .unwrap();
        let tags = image.encoder();
        tags.write_tag(
            Tag::GeoKeyDirectoryTag,
            &[1u16, 1, 0, 2, 1024, 0, 1, 1, 3072, 0, 1, 6933][..],
        )
        .unwrap();
        let pixel = span / f64::from(width);
        tags.write_tag(Tag::ModelPixelScaleTag, &[pixel, pixel, 0.0][..])
            .unwrap();
        tags.write_tag(
            Tag::ModelTiepointTag,
            &[0.0f64, 0.0, 0.0, -half, 1_000_000.0, 0.0][..],
        )
        .unwrap();
        image.write_data(&vec![1.0f32; width as usize * 4]).unwrap();
        let reader = GeoTiffStreamReader::open(file.path()).unwrap();
        let tile = TileDescriptor::new(0, reader, None).unwrap();
        (file, tile)
    };
    let (_global, global) = write(360, 2.0 * half);
    let (_partial, partial) = write(350, 2.0 * half * 350.0 / 360.0);
    assert!(periodic_longitude_bounds(&global).is_none());
    assert!(wraps_longitude(&global));
    assert!(!wraps_longitude(&partial));
    // A point off the global tile's columns wraps back into them.
    let ((col, _), turn) = to_pixel_with_turn(&global, 179.9, 0.0).unwrap();
    assert!((0.0..360.0).contains(&col) && turn == 0.0);
}

#[test]
fn prefetched_windows_stay_within_the_decode_budget() {
    // Queued, decoding, window-held and idle prefetch buffers share `decode_budget_bytes`.
    // Resolution 13 cells (~900 per pixel) split the 64 strips into windows of about 20
    // strips. A budget below a window plus one chunk of lookahead reads serially; larger
    // budgets prefetch, peaking within the budget. Both match the single-worker scan and
    // neither deadlocks.
    let file = geographic_multi_strip_raster(4, 128, 2, -9999.0, &[3, 11]);
    let reader = GeoTiffStreamReader::open(file.path()).unwrap();
    let chunk_bytes = reader.decoded_chunk_bytes();
    let mosaic = Arc::new(MosaicReader::from_single_reader(reader, None, None).unwrap());

    for mode in [
        TransferMode::OVERLAY,
        TransferMode::Interpolate(Interpolation::Bilinear),
    ] {
        let drain = |workers: usize, budget: usize| {
            let mut cfg = MultiResolutionConfig::new(vec![13]);
            cfg.transfer = mode;
            cfg.decode_workers = workers;
            cfg.decode_budget_bytes = budget;
            let profile = crate::run_profile::RunProfile::new();
            cfg.profile = Some(Arc::clone(&profile));
            let mut stream =
                TransferStream::<ContinuousAccumulator>::new(mosaic.clone(), &cfg).unwrap();
            let mut out = BTreeMap::new();
            while stream
                .drain_into(128, |_, res, id, acc| {
                    assert!(out.insert((res, id), acc).is_none());
                })
                .unwrap()
                > 0
            {}
            (out, profile.report().peak_decoded_bytes as usize)
        };
        let (single, _) = drain(1, usize::MAX);
        let (_, unbounded_peak) = drain(4, usize::MAX);
        assert!(
            unbounded_peak > 4 * chunk_bytes,
            "{mode:?}: the unbounded prefetcher should run ahead ({unbounded_peak} bytes)"
        );
        let mut bounded_prefetch = false;
        for chunks in [8, 24, 32] {
            let budget = chunks * chunk_bytes;
            let (multi, peak) = drain(4, budget);
            assert!(peak <= budget, "{mode:?}: peak {peak} over budget {budget}");
            bounded_prefetch |= peak > 0 && peak < unbounded_peak;
            assert_eq!(
                single.keys().collect::<Vec<_>>(),
                multi.keys().collect::<Vec<_>>(),
                "{mode:?} budget {budget}"
            );
            for (k, a) in &single {
                let b = &multi[k];
                assert!((a.count - b.count).abs() < 1e-12, "{mode:?} {k:?}");
                assert!((a.sum - b.sum).abs() < 1e-12, "{mode:?} {k:?}");
                assert!((a.m2 - b.m2).abs() < 1e-12, "{mode:?} {k:?}");
            }
        }
        assert!(
            bounded_prefetch,
            "{mode:?}: no budget prefetched below the unbounded peak"
        );
    }
}

/// A global WGS84 raster (360° x 22.5°) of `tiles_across` 16x16 float tiles, all data.
fn global_tiled_raster(tiles_across: u32) -> tempfile::NamedTempFile {
    use std::io::Write;
    use tiff::encoder::TiffEncoder;
    use tiff::tags::Tag;

    let (tile, width) = (16u32, 16 * tiles_across);
    let mut file = tempfile::NamedTempFile::new().unwrap();
    let mut encoder = TiffEncoder::new(file.as_file_mut()).unwrap();
    let mut ifd = encoder.image_directory().unwrap();
    let mut offsets = Vec::new();
    let mut counts = Vec::new();
    for t in 0..tiles_across {
        let payload: Vec<u8> = (0..tile * tile)
            .flat_map(|i| ((t * 7 + i % 5 + 1) as f32).to_le_bytes())
            .collect();
        offsets.push(u32::try_from(ifd.write_data(payload.as_slice()).unwrap()).unwrap());
        counts.push(u32::try_from(payload.len()).unwrap());
    }
    ifd.write_tag(Tag::ImageWidth, width).unwrap();
    ifd.write_tag(Tag::ImageLength, tile).unwrap();
    ifd.write_tag(Tag::BitsPerSample, 32u16).unwrap();
    ifd.write_tag(Tag::SampleFormat, 3u16).unwrap();
    ifd.write_tag(Tag::Compression, 1u16).unwrap();
    ifd.write_tag(Tag::PhotometricInterpretation, 1u16).unwrap();
    ifd.write_tag(Tag::SamplesPerPixel, 1u16).unwrap();
    ifd.write_tag(Tag::TileWidth, tile).unwrap();
    ifd.write_tag(Tag::TileLength, tile).unwrap();
    ifd.write_tag(Tag::TileOffsets, offsets.as_slice()).unwrap();
    ifd.write_tag(Tag::TileByteCounts, counts.as_slice())
        .unwrap();
    ifd.write_tag(
        Tag::GeoKeyDirectoryTag,
        &[1u16, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326][..],
    )
    .unwrap();
    let pixel = 360.0 / f64::from(width);
    ifd.write_tag(Tag::ModelPixelScaleTag, &[pixel, pixel, 0.0][..])
        .unwrap();
    ifd.write_tag(
        Tag::ModelTiepointTag,
        &[0.0f64, 0.0, 0.0, -180.0, 11.25, 0.0][..],
    )
    .unwrap();
    ifd.finish().unwrap();
    file.flush().unwrap();
    file
}

#[test]
fn wrapped_windows_hold_only_the_chunks_the_planner_counts() {
    // Two seam windows of one run, at the west and the east edge of a 16-tile global
    // raster. The east window spans the full row width but skips the middle: west-edge
    // chunks the first window read and the second skips must be evicted, as the planner
    // assumes, or they stay charged to the decode budget while the second window waits
    // for its own chunks.
    let file = global_tiled_raster(16);
    let tile =
        TileDescriptor::new(0, GeoTiffStreamReader::open(file.path()).unwrap(), None).unwrap();
    assert!(wraps_longitude(&tile));
    let width = tile.reader.metadata.width;
    let method = Interpolation::Bilinear;
    let (res, sampling) = (3, SamplingPattern::center());
    let (_, col_margin) = interpolate_margins(&tile, GridKind::H3, res, method, &sampling, 1);
    assert!((1..16).contains(&col_margin), "margin {col_margin}");
    let extent = Some(RawBlockExtent {
        centre_lon: 0.0,
        west: -1.0,
        east: 1.0,
        south: -1.0,
        north: 1.0,
        full_lon: false,
    });
    let blocks = [0..32, width - 32..width].map(|cols| Block {
        tile: 0,
        rows: 0..16,
        cols,
        extent: extent.clone(),
        last_of_tile: false,
    });
    let (misses, covered, max_window_chunks) = plan_run_chunk_misses(
        &tile,
        &blocks,
        &[1],
        TransferMode::Interpolate(method),
        GridKind::H3,
        res,
        &sampling,
    );
    assert_eq!(covered, 2);
    // West window: chunks 0-2 and 15. East window: 0 and 13-15, of which 13 and 14 miss.
    assert_eq!(misses, vec![0, 1, 2, 15, 13, 14]);
    assert_eq!(max_window_chunks, 4);

    let sel = BandSelection {
        band: 1,
        nodata: None,
        apply_scale_offset: false,
    };
    let mut cache = ChunkCache::default();
    let mut held = Vec::new();
    for block in &blocks {
        let window = interpolate_window_cols(&tile, &block.cols, col_margin);
        assert!(window.wraps);
        RowWindow::load_bands_skipping(
            &tile,
            &[1],
            sel,
            block.rows.clone(),
            window.cols,
            window.gap.as_ref(),
            &mut cache,
            None,
            None,
        )
        .unwrap();
        held.push(cache.cached_indices());
    }
    assert_eq!(held, vec![vec![0, 1, 2, 15], vec![0, 13, 14, 15]]);
    assert!(held.iter().all(|h| h.len() <= max_window_chunks));
}

/// A small `decode_budget_bytes` caps the chunk rows every window reads (native windows
/// at their sample size, several bands at the widened `f64` size), and the scan's
/// cells match the default budget's.
/// With no interpolation margin and one chunk row in the decode budget, nearest-
/// neighbor blocks stop at chunk-row boundaries as overlay blocks do: a block across
/// one would hold two chunk rows and fall back from prefetch.
#[test]
fn nearest_blocks_stay_within_one_chunk_row_on_a_one_row_budget() {
    use crate::transfer::Interpolation;

    let raster = geographic_multi_strip_raster(128, 96, 32, -9999.0, &[]);
    let mosaic = Arc::new(
        MosaicReader::from_single_reader(
            GeoTiffStreamReader::open(raster.path()).unwrap(),
            None,
            None,
        )
        .unwrap(),
    );
    let tile = &mosaic.tiles[0];
    let chunk_height = tile.reader.chunk_layout.chunk_height;
    let budget = window_bytes_per_chunk_row(tile, 1) + tile.reader.decoded_chunk_bytes();
    let mut straddlers_possible = false;
    for res in [10u8, 12] {
        let mut config = MultiResolutionConfig::single(res);
        config.transfer = TransferMode::Interpolate(Interpolation::Nearest);
        config.decode_budget_bytes = budget;
        let stream = TransferStream::<Vec<ContinuousAccumulator>>::new_bands(
            mosaic.clone(),
            &config,
            vec![1],
        )
        .unwrap();
        for block in &stream.source.blocks {
            let rows = block.rows.len() as u32;
            straddlers_possible |= rows > 1 && !chunk_height.is_multiple_of(rows);
            assert_eq!(
                block.rows.start / chunk_height,
                (block.rows.end - 1) / chunk_height,
                "res {res}: rows {:?} cross a chunk row",
                block.rows
            );
        }
    }
    assert!(straddlers_possible, "no block height leaves a remainder");
}

#[test]
fn windows_are_planned_within_the_decode_budget() {
    use crate::transfer::Interpolation;

    let raster = geographic_multi_strip_raster(128, 96, 4, -9999.0, &[]);
    let mosaic = Arc::new(
        MosaicReader::from_single_reader(
            GeoTiffStreamReader::open(raster.path()).unwrap(),
            None,
            None,
        )
        .unwrap(),
    );
    let tile = &mosaic.tiles[0];
    let chunk_height = tile.reader.chunk_layout.chunk_height;
    for (mode, res) in [
        (TransferMode::OVERLAY, 9u8),
        (TransferMode::Interpolate(Interpolation::Bilinear), 10),
    ] {
        for bands in [vec![1], vec![1, 1]] {
            let per_row = window_bytes_per_chunk_row(tile, bands.len());
            let chunk_bytes = tile.reader.decoded_chunk_bytes();
            let budget = 3 * per_row + chunk_bytes;
            let mut config = MultiResolutionConfig::single(res);
            config.transfer = mode;
            let open = |budget: Option<usize>| {
                let mut config = config.clone();
                if let Some(budget) = budget {
                    config.decode_budget_bytes = budget;
                }
                TransferStream::<Vec<ContinuousAccumulator>>::new_bands(
                    mosaic.clone(),
                    &config,
                    bands.clone(),
                )
                .unwrap()
            };
            let reference = open(None);
            let bounded = open(Some(budget));
            assert!(
                bounded.source.blocks.len() > reference.source.blocks.len(),
                "{mode:?}"
            );
            let row_margin = match mode {
                TransferMode::Interpolate(method) => {
                    interpolate_margins(
                        tile,
                        config.grid,
                        res,
                        method,
                        &config.sampling,
                        bands.len(),
                    )
                    .0
                }
                _ => 0,
            };
            for block in &bounded.source.blocks {
                let rows = block.rows.start.saturating_sub(row_margin)
                    ..(block.rows.end + row_margin).min(tile.reader.metadata.height);
                let chunk_rows = rows.end.div_ceil(chunk_height) - rows.start / chunk_height;
                assert!(
                    chunk_rows as usize * per_row + chunk_bytes <= budget,
                    "{mode:?} {} bands: rows {:?} read {chunk_rows} chunk rows",
                    bands.len(),
                    block.rows
                );
            }
            let drain = |mut stream: TransferStream<Vec<ContinuousAccumulator>>| {
                let mut cells = BTreeMap::new();
                while stream
                    .drain_into(256, |_, _, id, acc| {
                        assert!(cells.insert(id, acc).is_none());
                    })
                    .unwrap()
                    > 0
                {}
                cells
            };
            let (want, got) = (drain(reference), drain(bounded));
            assert!(!want.is_empty());
            assert!(want.keys().eq(got.keys()), "{mode:?}");
            for (id, a) in &got {
                for (a, b) in a.iter().zip(&want[id]) {
                    assert!((a.count - b.count).abs() < 1e-9, "{id:x}");
                    assert!(
                        (a.sum - b.sum).abs() < 1e-7 * b.sum.abs().max(1.0),
                        "{id:x}"
                    );
                }
            }
        }
    }
}

/// A widened window's `f64` copies stay resident while the prefetcher recycles their
/// raw buffers, so they come out of its budget: a run whose raw window and lookahead
/// fit the whole budget reads serially when the rest does not hold them.
#[test]
fn widened_windows_leave_the_prefetcher_only_the_rest_of_the_budget() {
    let raster = geographic_multi_strip_raster(128, 96, 4, -9999.0, &[]);
    let tile =
        TileDescriptor::new(0, GeoTiffStreamReader::open(raster.path()).unwrap(), None).unwrap();
    let chunk = tile.reader.decoded_chunk_bytes();
    let window_chunks = 2;
    assert_eq!(widened_window_bytes(&tile, 1, window_chunks), 0);
    let resident = widened_window_bytes(&tile, 2, window_chunks);
    assert_eq!(resident, 2 * window_bytes_per_chunk_row(&tile, 2));
    let spawn = |budget: usize, resident_bytes: usize| {
        spawn_run_prefetcher(
            &tile,
            (0..24).collect(),
            window_chunks,
            1,
            &PrefetchSettings {
                decode_budget_bytes: budget,
                resident_bytes,
                decode_workers: 4,
                fetch_workers: 1,
                prefetch_chunks: 0,
                profile: None,
                skip_all_nodata: None,
            },
        )
        .is_some()
    };
    // The raw window and one chunk of lookahead: three chunks.
    assert!(spawn(3 * chunk, 0));
    assert!(spawn(resident + 3 * chunk, resident));
    assert!(!spawn(resident + 2 * chunk, resident));
}

fn reference_h3_tiler_bbox(bbox: [f64; 4], resolution: u8, mode: ContainmentMode) -> Vec<u64> {
    let [west, south, east, north] = bbox;
    let spans: Vec<(f64, f64)> = if west <= east {
        vec![(west, east)]
    } else {
        vec![(west, 180.0), (-180.0, east)]
    };
    let mut cells = Vec::new();
    let mut part = Vec::new();
    for (span_west, span_east) in spans {
        let slices = ((span_east - span_west) / MAX_FILL_LON_SPAN)
            .ceil()
            .max(1.0) as u32;
        for slice in 0..slices {
            let w = span_west + (span_east - span_west) * f64::from(slice) / f64::from(slices);
            let e = span_west + (span_east - span_west) * f64::from(slice + 1) / f64::from(slices);
            if e - w < 1e-12 || north - south < 1e-12 {
                continue;
            }
            if mode == ContainmentMode::Covers {
                for (lon, lat) in [(w, south), (e, south), (e, north), (w, north)] {
                    cells.extend(GridKind::H3.cell_at(lat, lon, resolution));
                }
            }
            let wkb = geometry::densified_rectangle_wkb(w, south, e, north, 1);
            grid_polygon_to_cells_wkb_into(
                GridKind::H3,
                &wkb,
                i64::from(resolution),
                mode,
                &mut part,
            )
            .unwrap();
            cells.extend_from_slice(&part);
        }
    }
    cells.sort_unstable();
    cells.dedup();
    cells
}

#[test]
fn h3_fill_rect_matches_h3o_tiler() {
    // Pick a pentagon at res 2 and res 5 so pentagon neighborhoods are tested too.
    let pent = h3o::CellIndex::base_cells()
        .find(|c| c.is_pentagon())
        .unwrap();
    let pent_ll = h3o::LatLng::from(pent);

    let cases: &[(u8, [f64; 4], &str)] = &[
        (2, [-110.0, 25.0, -70.0, 48.0], "res2_conus"),
        (
            2,
            [
                pent_ll.lng() - 3.0,
                (pent_ll.lat() - 3.0).max(-80.0),
                pent_ll.lng() + 3.0,
                (pent_ll.lat() + 3.0).min(80.0),
            ],
            "res2_pent",
        ),
        (5, [-105.5, 39.2, -104.2, 40.3], "res5_colorado"),
        (8, [-125.0, 39.8, -67.0, 40.0], "res8_wide_thin_conus_strip"),
        (8, [-100.0001, 40.0001, -100.0000, 40.0002], "res8_subcell"),
        (8, [179.5, 20.0, -179.5, 20.5], "res8_antimeridian"),
        (8, [-10.0, 79.5, -9.0, 80.2], "res8_high_lat"),
        (9, [-105.12, 39.68, -104.92, 39.82], "res9_tile"),
        (11, [-105.02, 39.73, -104.99, 39.75], "res11_fine"),
    ];

    for &(res, bbox, label) in cases {
        for mode in [ContainmentMode::ContainsCentroid, ContainmentMode::Covers] {
            let got = cells_in_bbox(GridKind::H3, bbox, res, mode).unwrap();
            let want = reference_h3_tiler_bbox(bbox, res, mode);
            if got != want {
                let extra: Vec<u64> = got.iter().filter(|c| !want.contains(c)).copied().collect();
                let missing: Vec<u64> = want.iter().filter(|c| !got.contains(c)).copied().collect();
                panic!(
                    "mismatch for {label} res={res} mode={mode:?}: \
                     got={} want={} missing={} ({:?}) extra={} ({:?})",
                    got.len(),
                    want.len(),
                    missing.len(),
                    &missing[..missing.len().min(5)],
                    extra.len(),
                    &extra[..extra.len().min(5)]
                );
            }
        }
    }
}

#[test]
fn h3_centroids_on_rectangle_edges_match_tiler() {
    let cell = h3o::LatLng::new(40.0, -105.0)
        .unwrap()
        .to_cell(h3o::Resolution::Nine);
    let centre = h3o::LatLng::from(cell);
    let (x, y) = (centre.lng(), centre.lat());
    for bbox in [
        [x - 0.01, y - 0.01, x + 0.01, y],
        [x - 0.01, y, x + 0.01, y + 0.01],
        [x, y - 0.01, x + 0.01, y + 0.01],
        [x - 0.01, y - 0.01, x, y + 0.01],
    ] {
        let mode = ContainmentMode::ContainsCentroid;
        assert_eq!(
            cells_in_bbox(GridKind::H3, bbox, 9, mode).unwrap(),
            reference_h3_tiler_bbox(bbox, 9, mode),
            "{bbox:?}"
        );
    }
}

#[test]
fn long_thin_transfer_box_is_checked_before_subdivision() {
    for parallelism in [
        OverlapParallelism::Serial,
        OverlapParallelism::from_workers(Some(2)).unwrap(),
    ] {
        let result = cells_in_bboxes(
            GridKind::H3,
            &[[-90.0, 0.0, 90.0, 1e-9]],
            15,
            ContainmentMode::Covers,
            &parallelism,
        );
        assert!(
            matches!(result, Err(DggsStreamError::InvalidParameter(message)) if message.contains("limit"))
        );
    }
}

#[test]
fn h3_hierarchical_rect_matches_h3o_tiler_and_is_sorted() {
    let mid_pent = h3o::CellIndex::base_cells()
        .filter(|c| c.is_pentagon())
        .map(|c| (c, h3o::LatLng::from(c)))
        .find(|(_, ll)| ll.lat().abs() < 75.0)
        .map(|(_, ll)| ll)
        .unwrap();
    let touch_cell = h3o::LatLng::new(38.0, -110.0)
        .unwrap()
        .to_cell(h3o::Resolution::Nine);
    let touch_ll = h3o::LatLng::from(touch_cell);

    let cases: &[(u8, [f64; 4], &str)] = &[
        (9, [-115.0, 35.0, -105.0, 35.066], "res9_conus_block"),
        (7, [-115.0, 35.0, -105.0, 36.5], "res7_conus_band"),
        (8, [-112.0, 36.0, -108.0, 37.5], "res8_medium_box"),
        (9, [-106.0, 39.2, -105.0, 39.8], "res9_medium_box"),
        (8, [-125.0, 39.8, -115.0, 40.0], "res8_thin_strip"),
        (9, [-115.0, 39.8, -105.0, 39.815], "res9_very_thin_strip"),
        (8, [-10.0, 79.5, -8.5, 80.5], "res8_high_lat"),
        (
            6,
            [
                mid_pent.lng() - 0.8,
                mid_pent.lat() - 0.6,
                mid_pent.lng() + 0.8,
                mid_pent.lat() + 0.6,
            ],
            "res6_mid_pentagon",
        ),
        (
            9,
            [
                touch_ll.lng() - 0.15,
                touch_ll.lat() - 0.15,
                touch_ll.lng(),
                touch_ll.lat(),
            ],
            "res9_boundary_ne_corner",
        ),
        (
            9,
            [
                touch_ll.lng(),
                touch_ll.lat(),
                touch_ll.lng() + 0.15,
                touch_ll.lat() + 0.15,
            ],
            "res9_boundary_sw_corner",
        ),
    ];

    for &(res, bbox, label) in cases {
        for mode in [ContainmentMode::ContainsCentroid, ContainmentMode::Covers] {
            let got = cells_in_bbox(GridKind::H3, bbox, res, mode).unwrap();
            assert!(
                got.windows(2).all(|w| w[0] < w[1]),
                "{label} res={res} mode={mode:?} not strictly sorted and unique"
            );
            let want = reference_h3_tiler_bbox(bbox, res, mode);
            if got != want {
                let extra: Vec<u64> = got.iter().filter(|c| !want.contains(c)).copied().collect();
                let missing: Vec<u64> = want.iter().filter(|c| !got.contains(c)).copied().collect();
                panic!(
                    "hierarchical mismatch for {label} res={res} mode={mode:?}: \
                     got={} want={} missing={} ({:?}) extra={} ({:?})",
                    got.len(),
                    want.len(),
                    missing.len(),
                    &missing[..missing.len().min(5)],
                    extra.len(),
                    &extra[..extra.len().min(5)]
                );
            }
        }
    }
}

#[test]
fn cells_in_bboxes_parallel_matches_serial() {
    let pool = OverlapParallelism::from_workers(Some(4)).unwrap();
    let cases: &[(GridKind, u8, &[[f64; 4]])] = &[
        (
            GridKind::H3,
            8,
            &[[-125.0, 38.0, -100.0, 39.0], [-95.0, 38.0, -70.0, 39.0]],
        ),
        (GridKind::H3, 9, &[[-115.0, 35.0, -105.0, 35.1]]),
        (GridKind::S2, 12, &[[-106.0, 39.0, -103.0, 40.5]]),
        (GridKind::S2, 15, &[[-115.0, 35.0, -105.0, 35.05]]),
        (GridKind::Healpix, 12, &[[-106.0, 39.0, -103.0, 40.5]]),
        (GridKind::Healpix, 14, &[[-115.0, 35.0, -105.0, 35.08]]),
        (GridKind::A5, 10, &[[-125.0, 39.8, -67.0, 40.0]]),
        (GridKind::A5, 14, &[[-115.0, 35.0, -105.0, 35.06]]),
    ];

    for &(grid, res, bboxes) in cases {
        for mode in [ContainmentMode::ContainsCentroid, ContainmentMode::Covers] {
            let serial =
                cells_in_bboxes(grid, bboxes, res, mode, &OverlapParallelism::Serial).unwrap();
            let ambient =
                cells_in_bboxes(grid, bboxes, res, mode, &OverlapParallelism::Ambient).unwrap();
            let dedicated = cells_in_bboxes(grid, bboxes, res, mode, &pool).unwrap();
            assert!(!serial.is_empty(), "{grid} {res} {mode:?}");
            assert!(
                serial.windows(2).all(|w| w[0] < w[1]),
                "{grid} {res} {mode:?} not strictly sorted and unique"
            );
            assert_eq!(ambient, serial, "ambient mismatch {grid} {res} {mode:?}");
            assert_eq!(
                dedicated, serial,
                "dedicated mismatch {grid} {res} {mode:?}"
            );
        }
    }
}

#[test]
fn overlay_skips_nodata_chunks_with_identical_results() {
    use std::io::Write;
    use tiff::encoder::TiffEncoder;
    use tiff::tags::Tag;

    // 4 chunk cols x 3 chunk rows (128x96 pixels, 32x32 tiles):
    // - chunk row 0: completely absent/NoData (sparse + all-NoData)
    // - chunk row 1: cols 0 and 3 are data; col 1 is sparse absent, col 2 is AllNoData
    // - chunk row 2: col 0 is AllNoData, cols 1..=2 are data, col 3 is absent
    let tile = 32u32;
    let width = 128u32;
    let height = 96u32;
    let nodata = -9999.0f32;
    let mut file = tempfile::NamedTempFile::new().unwrap();
    let mut encoder = TiffEncoder::new(file.as_file_mut()).unwrap();
    let mut ifd = encoder.image_directory().unwrap();
    let mut offsets = Vec::new();
    let mut counts = Vec::new();
    for cr in 0..3u32 {
        for cc in 0..4u32 {
            let is_sparse_absent =
                (cr == 0 && cc < 2) || (cr == 1 && cc == 1) || (cr == 2 && cc == 3);
            let is_all_nodata =
                (cr == 0 && cc >= 2) || (cr == 1 && cc == 2) || (cr == 2 && cc == 0);
            if is_sparse_absent {
                offsets.push(0u32);
                counts.push(0u32);
            } else {
                let mut payload = Vec::with_capacity((tile * tile * 4) as usize);
                for lr in 0..tile {
                    for lc in 0..tile {
                        let v = if is_all_nodata || (cr == 2 && cc == 2 && lr % 5 == 0) {
                            nodata
                        } else {
                            ((cr * 32 + lr) * 3 + (cc * 32 + lc) + 1) as f32
                        };
                        payload.extend_from_slice(&v.to_le_bytes());
                    }
                }
                offsets.push(u32::try_from(ifd.write_data(payload.as_slice()).unwrap()).unwrap());
                counts.push(u32::try_from(payload.len()).unwrap());
            }
        }
    }
    ifd.write_tag(Tag::ImageWidth, width).unwrap();
    ifd.write_tag(Tag::ImageLength, height).unwrap();
    ifd.write_tag(Tag::BitsPerSample, 32u16).unwrap();
    ifd.write_tag(Tag::SampleFormat, 3u16).unwrap();
    ifd.write_tag(Tag::Compression, 1u16).unwrap();
    ifd.write_tag(Tag::PhotometricInterpretation, 1u16).unwrap();
    ifd.write_tag(Tag::SamplesPerPixel, 1u16).unwrap();
    ifd.write_tag(Tag::TileWidth, tile).unwrap();
    ifd.write_tag(Tag::TileLength, tile).unwrap();
    ifd.write_tag(Tag::TileOffsets, offsets.as_slice()).unwrap();
    ifd.write_tag(Tag::TileByteCounts, counts.as_slice())
        .unwrap();
    ifd.write_tag(
        Tag::GeoKeyDirectoryTag,
        &[1u16, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326][..],
    )
    .unwrap();
    ifd.write_tag(Tag::ModelPixelScaleTag, &[0.002f64, 0.002, 0.0][..])
        .unwrap();
    ifd.write_tag(
        Tag::ModelTiepointTag,
        &[0.0f64, 0.0, 0.0, -122.5, 37.85, 0.0][..],
    )
    .unwrap();
    ifd.write_tag(Tag::Unknown(42113), "-9999").unwrap();
    ifd.finish().unwrap();
    file.flush().unwrap();

    let mosaic = Arc::new(
        MosaicReader::open(&[file.path().to_path_buf()], None, None, OverlapRule::First).unwrap(),
    );
    let mut cfg = MultiResolutionConfig::single(9);
    cfg.transfer = TransferMode::OVERLAY;

    let mut pruned_stream =
        TransferStream::<ContinuousAccumulator>::new(mosaic.clone(), &cfg).unwrap();
    let mut pruned = BTreeMap::new();
    while pruned_stream
        .drain_into(256, |_, _, id, acc| {
            assert!(pruned.insert(id, acc).is_none());
        })
        .unwrap()
        > 0
    {}

    // Compare against forcing DenseF64 cache so chunk-run pruning is disabled.
    let mut dense_stream = TransferStream::<ContinuousAccumulator>::new(mosaic, &cfg).unwrap();
    dense_stream.source.cache = ChunkCache::dense_only();
    let mut dense = BTreeMap::new();
    while dense_stream
        .drain_into(256, |_, _, id, acc| {
            assert!(dense.insert(id, acc).is_none());
        })
        .unwrap()
        > 0
    {}

    assert!(!pruned.is_empty());
    assert!(pruned.keys().eq(dense.keys()));
    for (id, a) in &pruned {
        let b = &dense[id];
        assert!(
            (a.count - b.count).abs() < 1e-10,
            "{id:x}: {} vs {}",
            a.count,
            b.count
        );
        assert!(
            (a.sum - b.sum).abs() < 1e-8 * b.sum.abs().max(1.0),
            "{id:x}: {} vs {}",
            a.sum,
            b.sum
        );
    }
}

#[test]
fn direct_overlay_bypasses_pending_for_block_interior_cells() {
    use crate::run_profile::RunProfile;

    let raster = geographic_multi_strip_raster(128, 96, 16, -9999.0, &[]);
    let mosaic = Arc::new(
        MosaicReader::open(
            &[raster.path().to_path_buf()],
            None,
            None,
            OverlapRule::First,
        )
        .unwrap(),
    );
    let drain = |mut stream: TransferStream<ContinuousAccumulator>| {
        let mut cells = BTreeMap::new();
        while stream
            .drain_into(256, |_, _, id, acc| {
                assert!(cells.insert(id, acc).is_none());
            })
            .unwrap()
            > 0
        {}
        cells
    };

    for (emit_nodata, min_count, min_mean) in [
        (false, None, None),
        (true, None, None),
        (false, Some(0.2), Some(5.0)),
    ] {
        let mut single_cfg = MultiResolutionConfig::single(10);
        single_cfg.transfer = TransferMode::OVERLAY;
        single_cfg.nodata_policy = if emit_nodata {
            NodataPolicy::Emit
        } else {
            NodataPolicy::default()
        };
        single_cfg.min_count = min_count;
        single_cfg.min_mean = min_mean;
        let single_profile = RunProfile::new();
        single_cfg.profile = Some(single_profile.clone());
        let single_stream =
            TransferStream::<ContinuousAccumulator>::new(mosaic.clone(), &single_cfg).unwrap();
        assert_eq!(single_stream.source.blocks.len(), 1);
        let single = drain(single_stream);
        assert!(!single.is_empty());
        assert_eq!(
            single_profile.report().peak_active_bytes,
            0,
            "single-block direct overlay must bypass pending"
        );

        let mut multi_cfg = single_cfg.clone();
        multi_cfg.decode_budget_bytes = 128 * 16 * 4;
        let multi_profile = RunProfile::new();
        multi_cfg.profile = Some(multi_profile.clone());
        let mut multi_stream =
            TransferStream::<ContinuousAccumulator>::new(mosaic.clone(), &multi_cfg).unwrap();
        assert!(multi_stream.source.blocks.len() > 1);
        // Process the first block and confirm only seam cells entered `pending`.
        multi_stream.advance_until_completed(1).unwrap();
        let pending_after_first = multi_stream.pending[0].len();
        let emitted_after_first = multi_stream.output.len();
        assert!(pending_after_first > 0, "seam cells must remain pending");
        assert!(
            emitted_after_first > 0,
            "block-interior cells must emit directly without waiting in pending"
        );
        let mut multi = BTreeMap::new();
        while multi_stream
            .drain_into(256, |_, _, id, acc| {
                assert!(multi.insert(id, acc).is_none());
            })
            .unwrap()
            > 0
        {}
        assert!(multi_profile.report().peak_active_bytes > 0);
        assert!(single.keys().eq(multi.keys()));
        for (id, a) in &single {
            let b = &multi[id];
            assert!((a.count - b.count).abs() < 1e-9, "{id:x}");
            assert!(
                (a.sum - b.sum).abs() < 1e-7 * b.sum.abs().max(1.0),
                "{id:x}"
            );
        }
    }
}

#[test]
fn direct_overlay_emits_interior_and_seam_cells_in_block_order() {
    let raster = geographic_multi_strip_raster(32, 64, 8, -9999.0, &[]);
    let mosaic = Arc::new(
        MosaicReader::open(
            &[raster.path().to_path_buf()],
            None,
            None,
            OverlapRule::First,
        )
        .unwrap(),
    );
    let mut cfg = MultiResolutionConfig::new(vec![10, 9]);
    cfg.transfer = TransferMode::OVERLAY;
    cfg.decode_budget_bytes = 32 * 8 * 4;
    let mut stream = TransferStream::<ContinuousAccumulator>::new(mosaic, &cfg).unwrap();
    assert!(stream.source.blocks.len() > 1);
    for _ in 0..stream.source.blocks.len() {
        let queued = stream.output.len();
        stream.process_next().unwrap();
        assert!(stream
            .output
            .iter()
            .skip(queued)
            .map(|(res, id, _)| { (cfg.resolutions.iter().position(|r| r == res).unwrap(), id) })
            .is_sorted());
    }
}

fn pre_349_cells_in_bbox(
    grid: GridKind,
    bbox: [f64; 4],
    resolution: u8,
    mode: ContainmentMode,
) -> Result<Vec<u64>> {
    let [west, south, east, north] = bbox;
    let spans: Vec<(f64, f64)> = if west <= east {
        vec![(west, east)]
    } else {
        vec![(west, 180.0), (-180.0, east)]
    };
    let a5_native = grid.spec().polygon_fill == PolygonFill::A5Native;
    let max_lon_span = if a5_native {
        geometry::a5_fill_lon_span(grid, south, north, resolution)
    } else {
        MAX_FILL_LON_SPAN
    };
    let max_lat_span = if a5_native {
        geometry::a5_fill_lat_span(grid, resolution)
    } else {
        f64::INFINITY
    };
    let lat_slices = ((north - south) / max_lat_span).ceil().max(1.0) as u64;
    if a5_native {
        let lon_total: f64 = spans.iter().map(|(w, e)| e - w).sum();
        let total = ((lon_total / max_lon_span).ceil().max(1.0) as u64).saturating_mul(lat_slices);
        if total > geometry::MAX_A5_FILL_SLICES {
            return Err(DggsStreamError::InvalidParameter(format!(
                "transfer: a block of the raster needs {total} A5 fill slices at \
                 resolution {resolution} (limit {}); use a coarser resolution",
                geometry::MAX_A5_FILL_SLICES
            )));
        }
    }
    let max_seg_deg = if a5_native {
        let tol = (0.05 * (north - south))
            .min(0.05 * grid.spec().max_cell_radius_deg(resolution))
            .max(1e-5);
        (tol / geometry::A5_CHORD_SAGITTA_COEFF).sqrt()
    } else {
        0.0
    };
    let mut cells = Vec::new();
    let mut part = Vec::new();
    for (span_west, span_east) in spans {
        let slices = ((span_east - span_west) / max_lon_span).ceil().max(1.0) as u32;
        for (slice, lat_slice) in (0..slices).flat_map(|i| (0..lat_slices).map(move |j| (i, j))) {
            let w = span_west + (span_east - span_west) * f64::from(slice) / f64::from(slices);
            let e = span_west + (span_east - span_west) * f64::from(slice + 1) / f64::from(slices);
            let (south, north) = (
                south + (north - south) * lat_slice as f64 / lat_slices as f64,
                south + (north - south) * (lat_slice + 1) as f64 / lat_slices as f64,
            );
            if e - w < 1e-12 || north - south < 1e-12 {
                continue;
            }
            // A cell that holds the whole rectangle has neither its center nor an edge
            // crossing in it, so the fill can miss it; the rectangle's corners are in it.
            if mode == ContainmentMode::Covers {
                for (lon, lat) in [(w, south), (e, south), (e, north), (w, north)] {
                    cells.extend(grid.cell_at(lat, lon, resolution));
                }
            }
            // A5 connects polygon vertices along great-circle arcs rather than parallels.
            // Densify and slightly pad north/south by the residual chord sagitta so wide,
            // thin strips do not bow inside the target parallel band.
            let (wkb_south, wkb_north, lon_segments) = if a5_native {
                let lon_segments = ((e - w) / max_seg_deg).ceil().clamp(1.0, 256.0) as usize;
                let actual_seg_deg = (e - w) / (lon_segments as f64);
                let sagitta = geometry::A5_CHORD_SAGITTA_COEFF * actual_seg_deg * actual_seg_deg;
                (
                    (south - sagitta).max(-90.0),
                    (north + sagitta).min(90.0),
                    lon_segments,
                )
            } else {
                (south, north, 1)
            };
            let fill_result = if grid.spec().polygon_fill == PolygonFill::NestedDescent {
                crate::polygon_fill::fill_nested_grid_rect(
                    grid,
                    [w, wkb_south, e, wkb_north],
                    resolution,
                    mode,
                    &mut part,
                )
            } else {
                let wkb =
                    geometry::densified_rectangle_wkb(w, wkb_south, e, wkb_north, lon_segments);
                grid_polygon_to_cells_wkb_into(grid, &wkb, i64::from(resolution), mode, &mut part)
            };
            match fill_result {
                Ok(()) => cells.extend_from_slice(&part),
                Err(PolygonToCellsError::TooManyCells { estimate, limit }) => {
                    return Err(DggsStreamError::InvalidParameter(format!(
                        "transfer: a block of the raster holds about {estimate} cells at \
                         resolution {resolution} (limit {limit}); use a coarser resolution"
                    )))
                }
                Err(e) => {
                    return Err(DggsStreamError::StreamFailed(format!(
                        "transfer: listing cells of [{w}, {south}, {e}, {north}] failed: {e}"
                    )))
                }
            }
        }
    }
    cells.sort_unstable();
    cells.dedup();
    Ok(cells)
}

/// The candidate cells of #349's sliced, parallel fill equal the pre-#349 fill on
/// random boxes for every grid and both modes, including antimeridian boxes, H3's
/// +-85 deg switch-over and boxes whose slice seams fall on HEALPix cell centers.
#[test]
fn sliced_parallel_cell_fill_matches_pre_349_fill() {
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
    let mut rnd = move || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed >> 11) as f64 / (1u64 << 53) as f64
    };
    let parallel = OverlapParallelism::Dedicated(
        crate::aggregator::multi_horizon::controller::shared_aggregation_pool(4).unwrap(),
    );
    let mut compared = 0;
    for grid in GridKind::ALL {
        for _ in 0..40 {
            // Cells a few hundred meters to tens of km across; boxes 1..~60k cells.
            let res = (0..=grid.max_resolution())
                .find(|&r| grid.spec().max_cell_diameter_km(r) <= 2.0 + 40.0 * rnd())
                .unwrap();
            let cell_deg = grid.spec().max_cell_radius_deg(res) * 2.0;
            let target = 1.0 + 60_000.0 * rnd().powi(3);
            let aspect = 0.05 + 20.0 * rnd();
            let h = (target / aspect).sqrt() * cell_deg;
            let w = (target * aspect).sqrt() * cell_deg;
            let lat = -86.0 + 172.0 * rnd();
            let (south, north) = ((lat - h / 2.0).max(-89.0), (lat + h / 2.0).min(89.0));
            let mut west = -180.0 + 360.0 * rnd();
            if rnd() < 0.2 {
                west = 180.0 - w * rnd(); // straddle the antimeridian
            }
            let w = w.min(300.0);
            let east = west + w;
            let east = if east > 180.0 { east - 360.0 } else { east };
            if (north - south) < 1e-9 || w < 1e-9 {
                continue;
            }
            let bbox = [west, south, east, north];
            for mode in [ContainmentMode::ContainsCentroid, ContainmentMode::Covers] {
                let want = pre_349_cells_in_bbox(grid, bbox, res, mode);
                let got = cells_in_bboxes(grid, &[bbox], res, mode, &parallel);
                match (want, got) {
                    (Ok(want), Ok(got)) => {
                        // A5 fills densify the box into great-circle chords, whose bulge
                        // depends on how the box is sliced. Within that chord tolerance
                        // of an edge (plus the cell's own reach, for Covers), a cell may
                        // be decided either way; nowhere else.
                        let radius = grid.spec().max_cell_radius_deg(res);
                        let chord_tol = match (grid, mode) {
                            (GridKind::A5, ContainmentMode::Covers) => 1.1 * radius,
                            (GridKind::A5, _) => 0.1 * radius,
                            _ => -1.0,
                        };
                        let near_edge = |c: &&u64| {
                            let (lat, lng) = grid.center_lat_lng(**c).unwrap();
                            let lon_gap = |a: f64| {
                                let d = (lng - a).rem_euclid(360.0);
                                d.min(360.0 - d)
                            };
                            (lat - south).abs() <= chord_tol
                                || (lat - north).abs() <= chord_tol
                                || lon_gap(west) <= chord_tol
                                || lon_gap(east) <= chord_tol
                        };
                        let missing: Vec<_> = want
                            .iter()
                            .filter(|c| got.binary_search(c).is_err())
                            .filter(|c| !near_edge(c))
                            .collect();
                        let extra: Vec<_> = got
                            .iter()
                            .filter(|c| want.binary_search(c).is_err())
                            .filter(|c| !near_edge(c))
                            .collect();
                        assert!(
                            missing.is_empty() && extra.is_empty(),
                            "{grid:?} res {res} {mode:?} {bbox:?}: want {} got {}; missing {} {:?}; extra {} {:?}",
                            want.len(), got.len(), missing.len(), &missing[..missing.len().min(4)],
                            extra.len(), &extra[..extra.len().min(4)]
                        );
                        compared += 1;
                    }
                    (Err(_), Err(_)) => {}
                    (w, g) => panic!(
                        "{grid:?} res {res} {mode:?} {bbox:?}: want {:?} got {:?}",
                        w.map(|v| v.len()),
                        g.map(|v| v.len())
                    ),
                }
            }
        }
        // HEALPix/S2 centers on 11.25 deg meridians: a whole-world-wide band sliced 32 ways.
        for res in [3u8, 5] {
            let bbox = [
                -180.0,
                10.0,
                180.0,
                10.0 + 4.0 * grid.spec().max_cell_radius_deg(res),
            ];
            for mode in [ContainmentMode::ContainsCentroid, ContainmentMode::Covers] {
                if let (Ok(want), Ok(got)) = (
                    pre_349_cells_in_bbox(grid, bbox, res, mode),
                    cells_in_bboxes(grid, &[bbox], res, mode, &parallel),
                ) {
                    assert_eq!(want, got, "{grid:?} res {res} {mode:?} world band");
                    compared += 1;
                }
            }
        }
    }
    eprintln!("compared {compared} fills");
    assert!(compared > 200, "{compared}");
}

#[test]
fn wide_tiled_overlay_splits_column_bands_keeps_prefetch_active_and_matches_full_width() {
    // 128x64 f32 tiled as 16x16 (8 chunks across x 4 chunk rows = 32 chunks, 1 KiB/chunk).
    // One full chunk row is 8 KiB; a 4 KiB budget forces horizontal column bands so parallel
    // prefetch stays enabled, peak decoded bytes stay within budget, every chunk is decoded
    // once, and cells straddling vertical/horizontal seams match full-width output exactly.
    let (width, height, tile_dim) = (128u32, 64u32, 16u32);
    let file = tiled_f32_geotiff(width, height, tile_dim, (-122.5, 37.85), |r, c| {
        if r / tile_dim == 0 && c / tile_dim == 3 {
            -9999.0
        } else {
            ((r * 7 + c * 3) % 29 + 1) as f32
        }
    });

    let reader = GeoTiffStreamReader::open(file.path()).unwrap();
    let chunk_bytes = reader.decoded_chunk_bytes();
    assert_eq!(chunk_bytes, (tile_dim * tile_dim * 4) as usize);
    let mosaic = Arc::new(MosaicReader::from_single_reader(reader, None, None).unwrap());

    let mut base_cfg = MultiResolutionConfig::new(vec![10, 9]);
    base_cfg.transfer = TransferMode::OVERLAY;
    base_cfg.decode_workers = 4;
    base_cfg.decode_budget_bytes = usize::MAX;

    let mut tight_cfg = base_cfg.clone();
    // Smaller than a full 8-chunk row (8 * chunk_bytes), forcing horizontal column bands.
    tight_cfg.decode_budget_bytes = 4 * chunk_bytes;
    let profile = crate::run_profile::RunProfile::new();
    tight_cfg.profile = Some(profile.clone());

    let base_stream =
        TransferStream::<ContinuousAccumulator>::new(mosaic.clone(), &base_cfg).unwrap();
    let mut tight_stream =
        TransferStream::<ContinuousAccumulator>::new(mosaic.clone(), &tight_cfg).unwrap();
    assert!(
        tight_stream
            .source
            .blocks
            .iter()
            .any(|b| b.cols.len() < width as usize),
        "tight budget must split wide tiled overlay into column bands"
    );

    // Every chunk must be scheduled once in a single prefetch run, keeping the prefetcher active.
    let tile = &mosaic.tiles[0];
    let (misses, covered, max_window_chunks) = plan_run_chunk_misses(
        tile,
        &tight_stream.source.blocks,
        &[1],
        TransferMode::OVERLAY,
        tight_cfg.grid,
        9,
        &SamplingPattern::default(),
    );
    assert_eq!(covered, tight_stream.source.blocks.len());
    assert_eq!(misses.len(), 32);
    assert!(
        (max_window_chunks + 1) * chunk_bytes <= tight_cfg.decode_budget_bytes,
        "column-banded window ({max_window_chunks} chunks) must fit budget with lookahead"
    );

    let drain_cont = |mut s: TransferStream<ContinuousAccumulator>| {
        let mut out = BTreeMap::new();
        while s
            .drain_into(256, |_, res, id, acc| {
                assert!(
                    out.insert((res, id), acc).is_none(),
                    "duplicate cell {id:x}"
                );
            })
            .unwrap()
            > 0
        {}
        out
    };
    let expected = drain_cont(base_stream);
    // Step the first block and confirm the parallel prefetcher actually spawned.
    tight_stream.process_next().unwrap();
    assert!(
        tight_stream.source.prefetcher.is_some(),
        "parallel prefetcher must stay active on column-banded wide tiles"
    );
    let actual = drain_cont(tight_stream);
    let report = profile.report();
    assert_eq!(report.chunks, 32, "each chunk must be decoded exactly once");
    assert!(
        report.peak_decoded_bytes as usize <= tight_cfg.decode_budget_bytes,
        "peak decoded bytes {} exceeded budget {}",
        report.peak_decoded_bytes,
        tight_cfg.decode_budget_bytes
    );
    assert!(expected.keys().eq(actual.keys()));
    for (key, want) in &expected {
        let got = &actual[key];
        assert!((got.count - want.count).abs() < 1e-9, "{key:?}");
        assert!(
            (got.sum - want.sum).abs() < 1e-7 * want.sum.abs().max(1.0),
            "{key:?}"
        );
        assert_eq!((got.min, got.max), (want.min, want.max), "{key:?}");
        assert!(
            (got.m2 - want.m2).abs() < 1e-6 * want.m2.abs().max(1.0),
            "{key:?}"
        );
    }

    // Inclusive mean bounds depend on reduction order: they keep full-width blocks.
    for tweak in [
        (|c: &mut MultiResolutionConfig| c.min_mean = Some(1.0)) as fn(&mut MultiResolutionConfig),
        |c| c.max_mean = Some(100.0),
    ] {
        let mut cfg = tight_cfg.clone();
        cfg.profile = None;
        tweak(&mut cfg);
        let stream = TransferStream::<ContinuousAccumulator>::new(mosaic.clone(), &cfg).unwrap();
        assert!(
            stream
                .source
                .blocks
                .iter()
                .all(|b| b.cols.len() == width as usize),
            "mean-filtered scans must not split column bands"
        );
    }

    // A coverage filter keeps every cell pending, yet column bands still finish cells
    // band by band: output matches the full-width plan and the pending set stays small.
    let run = |cfg: &MultiResolutionConfig| {
        let mut s = TransferStream::<ContinuousAccumulator>::new(mosaic.clone(), cfg).unwrap();
        let (mut out, mut peak) = (BTreeMap::new(), 0usize);
        while s.source.next < s.source.blocks.len() {
            s.process_next().unwrap();
            peak = peak.max(s.pending.iter().map(HashMap::len).sum());
            while let Some((res, id, acc)) = s.output.pop_front() {
                assert!(out.insert((res, id), acc).is_none());
            }
        }
        assert!(s.pending.iter().all(HashMap::is_empty));
        let banded = s
            .source
            .blocks
            .iter()
            .any(|b| b.cols.len() < width as usize);
        (out, peak, banded)
    };
    let mut cov_base = base_cfg.clone();
    cov_base.valid_coverage_threshold = Some(0.5);
    let mut cov_tight = tight_cfg.clone();
    cov_tight.profile = None;
    cov_tight.valid_coverage_threshold = Some(0.5);
    let (want, _, _) = run(&cov_base);
    let (got, peak, banded) = run(&cov_tight);
    assert!(
        banded,
        "a coverage filter no longer forces full-width blocks"
    );
    assert!(want.keys().eq(got.keys()));
    for (key, w) in &want {
        let g = &got[key];
        assert!((g.count - w.count).abs() < 1e-9, "{key:?}");
        assert!(
            (g.sum - w.sum).abs() < 1e-7 * w.sum.abs().max(1.0),
            "{key:?}"
        );
    }
    eprintln!(
        "coverage-filtered banded scan: peak pending {peak} of {} cells",
        got.len()
    );
    // Row-only completion peaks above 4,700 here; column-aware completion near 340.
    assert!(
        peak * 10 < got.len(),
        "peak pending {peak} of {}",
        got.len()
    );

    // The precomputed block layout matches a direct scan of the plan.
    let banded = TransferStream::<ContinuousAccumulator>::new(mosaic.clone(), &tight_cfg).unwrap();
    let layout = BlockLayout::new(&banded.source.blocks);
    for (i, block) in banded.source.blocks.iter().enumerate() {
        let mut want = BlockNeighbors::default();
        for (j, other) in banded.source.blocks.iter().enumerate() {
            if i == j || other.tile != block.tile {
                continue;
            }
            want.overlaps |= other.rows.start < block.rows.end
                && other.rows.end > block.rows.start
                && other.cols.start < block.cols.end
                && other.cols.end > block.cols.start;
            want.above |= other.rows.start < block.rows.start;
            want.below |= other.rows.end > block.rows.end;
            want.left |= other.cols.start < block.cols.start;
            want.right |= other.cols.end > block.cols.end;
        }
        assert_eq!(layout.neighbors[i], want, "block {i}");
        let floor = banded.source.blocks[i..]
            .iter()
            .take_while(|b| b.tile == block.tile)
            .map(|b| b.rows.start)
            .min()
            .unwrap();
        assert_eq!(layout.row_floor[i], floor, "block {i}");
    }

    // Also verify categorical overlay parity under column-band splitting.
    let base_cat_stream =
        TransferStream::<CategoricalAccumulator>::new(mosaic.clone(), &base_cfg).unwrap();
    let tight_cat_stream =
        TransferStream::<CategoricalAccumulator>::new(mosaic, &tight_cfg).unwrap();
    let drain_cat = |mut s: TransferStream<CategoricalAccumulator>| {
        let mut out = BTreeMap::new();
        while s
            .drain_into(256, |_, res, id, acc| {
                assert!(out.insert((res, id), acc).is_none());
            })
            .unwrap()
            > 0
        {}
        out
    };
    let exp_cat = drain_cat(base_cat_stream);
    let got_cat = drain_cat(tight_cat_stream);
    assert!(exp_cat.keys().eq(got_cat.keys()));
    for (key, want) in &exp_cat {
        let got = &got_cat[key];
        assert!((got.total_count - want.total_count).abs() < 1e-9, "{key:?}");
        assert_eq!(got.majority().0, want.majority().0, "{key:?}");
    }
}

#[test]
fn wide_tiled_interpolate_splits_column_bands_keeps_prefetch_active_and_matches_full_width() {
    use tiff::encoder::TiffEncoder;
    use tiff::tags::Tag;

    // 128x64 f32 tiled as 16x16 (8 chunks across x 4 chunk rows = 32 chunks, 1 KiB/chunk).
    // Include an isolated NoData chunk (0, 3) and a mostly-NoData chunk row (row 2) to test
    // all-NoData pruning across seam boundaries under column-band splitting.
    let (width, height, tile_dim) = (128u32, 64u32, 16u32);
    let mut file = tempfile::NamedTempFile::new().unwrap();
    let mut encoder = TiffEncoder::new(file.as_file_mut()).unwrap();
    let mut ifd = encoder.image_directory().unwrap();
    let mut offsets = Vec::new();
    let mut counts = Vec::new();
    for cr in 0..(height / tile_dim) {
        for cc in 0..(width / tile_dim) {
            let mut payload = Vec::with_capacity((tile_dim * tile_dim * 4) as usize);
            for lr in 0..tile_dim {
                for lc in 0..tile_dim {
                    let r = cr * tile_dim + lr;
                    let c = cc * tile_dim + lc;
                    let is_nodata = (cr == 0 && cc == 3) || (cr == 2 && cc != 7);
                    let v = if is_nodata {
                        -9999.0f32
                    } else {
                        ((r * 7 + c * 3) % 29 + 1) as f32
                    };
                    payload.extend_from_slice(&v.to_le_bytes());
                }
            }
            offsets.push(u32::try_from(ifd.write_data(payload.as_slice()).unwrap()).unwrap());
            counts.push(u32::try_from(payload.len()).unwrap());
        }
    }
    ifd.write_tag(Tag::ImageWidth, width).unwrap();
    ifd.write_tag(Tag::ImageLength, height).unwrap();
    ifd.write_tag(Tag::BitsPerSample, 32u16).unwrap();
    ifd.write_tag(Tag::SampleFormat, 3u16).unwrap();
    ifd.write_tag(Tag::Compression, 1u16).unwrap();
    ifd.write_tag(Tag::PhotometricInterpretation, 1u16).unwrap();
    ifd.write_tag(Tag::SamplesPerPixel, 1u16).unwrap();
    ifd.write_tag(Tag::TileWidth, tile_dim).unwrap();
    ifd.write_tag(Tag::TileLength, tile_dim).unwrap();
    ifd.write_tag(Tag::TileOffsets, offsets.as_slice()).unwrap();
    ifd.write_tag(Tag::TileByteCounts, counts.as_slice())
        .unwrap();
    ifd.write_tag(
        Tag::GeoKeyDirectoryTag,
        &[1u16, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326][..],
    )
    .unwrap();
    ifd.write_tag(Tag::ModelPixelScaleTag, &[0.002f64, 0.002, 0.0][..])
        .unwrap();
    ifd.write_tag(
        Tag::ModelTiepointTag,
        &[0.0f64, 0.0, 0.0, -122.5, 37.85, 0.0][..],
    )
    .unwrap();
    ifd.write_tag(Tag::Unknown(42113), "-9999").unwrap();
    ifd.finish().unwrap();

    let drain_cont = |mut s: TransferStream<ContinuousAccumulator>| {
        let mut out = BTreeMap::new();
        while s
            .drain_into(256, |_, res, id, acc| {
                assert!(
                    out.insert((res, id), acc).is_none(),
                    "duplicate cell {id:x}"
                );
            })
            .unwrap()
            > 0
        {}
        out
    };
    let drain_cat = |mut s: TransferStream<CategoricalAccumulator>| {
        let mut out = BTreeMap::new();
        while s
            .drain_into(256, |_, res, id, acc| {
                assert!(out.insert((res, id), acc).is_none());
            })
            .unwrap()
            > 0
        {}
        out
    };

    let cases = [
        (
            "bilinear-center-full",
            Interpolation::Bilinear,
            SamplingPattern::center(),
            None,
        ),
        (
            "bicubic-center-full",
            Interpolation::Bicubic,
            SamplingPattern::center(),
            None,
        ),
        (
            "nearest-center-full",
            Interpolation::Nearest,
            SamplingPattern::center(),
            None,
        ),
        (
            "bilinear-5point-full",
            Interpolation::Bilinear,
            SamplingPattern::five_point(),
            None,
        ),
        (
            "bicubic-center-subbbox",
            Interpolation::Bicubic,
            SamplingPattern::center(),
            Some([-122.48, 37.74, -122.26, 37.84]),
        ),
    ];

    for (label, method, sampling, bbox) in cases {
        let reader = GeoTiffStreamReader::open(file.path()).unwrap();
        let chunk_bytes = reader.decoded_chunk_bytes();
        let mosaic = Arc::new(MosaicReader::from_single_reader(reader, bbox, None).unwrap());

        let mut base_cfg = MultiResolutionConfig::new(vec![10, 9]);
        base_cfg.transfer = TransferMode::Interpolate(method);
        base_cfg.sampling = sampling;
        base_cfg.decode_workers = 4;
        base_cfg.decode_budget_bytes = usize::MAX;

        let mut tight_cfg = base_cfg.clone();
        tight_cfg.decode_budget_bytes = 8 * chunk_bytes;
        let profile = crate::run_profile::RunProfile::new();
        tight_cfg.profile = Some(profile.clone());

        let base_stream =
            TransferStream::<ContinuousAccumulator>::new(mosaic.clone(), &base_cfg).unwrap();
        let mut tight_stream =
            TransferStream::<ContinuousAccumulator>::new(mosaic.clone(), &tight_cfg).unwrap();
        assert!(
            tight_stream
                .source
                .blocks
                .iter()
                .any(|b| b.cols.len() < width as usize),
            "{label}: tight budget must split wide tiled interpolate into column bands"
        );

        let expected = drain_cont(base_stream);
        tight_stream.process_next().unwrap();
        assert!(
            tight_stream.source.prefetcher.is_some(),
            "{label}: parallel prefetcher must stay active on column-banded wide tiles"
        );
        let actual = drain_cont(tight_stream);
        let report = profile.report();
        assert!(
            report.peak_decoded_bytes as usize <= tight_cfg.decode_budget_bytes,
            "{label}: peak decoded bytes {} exceeded budget {}",
            report.peak_decoded_bytes,
            tight_cfg.decode_budget_bytes
        );
        assert!(
            expected.keys().eq(actual.keys()),
            "{label}: cell key mismatch"
        );
        for (key, want) in &expected {
            let got = &actual[key];
            assert!((got.count - want.count).abs() < 1e-9, "{label} {key:?}");
            assert!(
                (got.sum - want.sum).abs() < 1e-7 * want.sum.abs().max(1.0),
                "{label} {key:?}"
            );
            assert_eq!((got.min, got.max), (want.min, want.max), "{label} {key:?}");
            assert!(
                (got.m2 - want.m2).abs() < 1e-6 * want.m2.abs().max(1.0),
                "{label} {key:?}"
            );
        }

        if bbox.is_none() && matches!(method, Interpolation::Nearest) {
            let exp_cat = drain_cat(
                TransferStream::<CategoricalAccumulator>::new(mosaic.clone(), &base_cfg).unwrap(),
            );
            let got_cat = drain_cat(
                TransferStream::<CategoricalAccumulator>::new(mosaic, &tight_cfg).unwrap(),
            );
            assert!(
                exp_cat.keys().eq(got_cat.keys()),
                "{label}: categorical key mismatch"
            );
            for (key, want) in &exp_cat {
                let got = &got_cat[key];
                assert!(
                    (got.total_count - want.total_count).abs() < 1e-9,
                    "{label} {key:?}"
                );
                assert_eq!(got.majority().0, want.majority().0, "{label} {key:?}");
            }
        }
    }
}

#[test]
fn run_serialize_honours_aggregation_workers() {
    let raster = geographic_raster(8, 8, (-122.45, 37.80), (0.001, 0.001), |c, r| {
        (c + r) as f32
    });
    let reader = GeoTiffStreamReader::open(raster.path()).unwrap();
    let mosaic = Arc::new(MosaicReader::from_single_reader(reader, None, None).unwrap());
    let stream = |workers: Option<usize>| {
        let mut config = MultiResolutionConfig::single(9);
        config.transfer = TransferMode::OVERLAY;
        config.aggregation_workers = workers;
        TransferStream::<ContinuousAccumulator>::new(mosaic.clone(), &config).unwrap()
    };
    let probe = |s: &TransferStream<ContinuousAccumulator>| {
        s.run_serialize(|parallel| (parallel, rayon::current_thread_index().is_some()))
    };
    assert_eq!(probe(&stream(Some(1))), (false, false));
    assert_eq!(probe(&stream(None)), (true, false));
    // A dedicated pool runs the step on one of its own workers.
    assert_eq!(probe(&stream(Some(2))), (true, true));
    // Already inside Rayon: never nest.
    let nested = stream(None);
    rayon::scope(|_| assert_eq!(probe(&nested), (false, true)));
}

/// An oversized single block fails the size preflight before H3's hierarchical fill
/// lists any cell (its coarse seed check alone would pass this strip), instead of
/// materializing ~10^8 cells first.
#[test]
fn single_h3_block_beyond_the_cell_limit_fails_before_listing() {
    use crate::polygon_fill::estimate_cells;
    let strip = [0.0, 0.0, 7.0, 0.001];
    assert!(estimate_cells(GridKind::H3, 15, &strip) > POLYGON_TO_CELLS_MAX_CELLS * 5 / 4);
    for parallelism in [
        OverlapParallelism::Serial,
        OverlapParallelism::Dedicated(
            crate::aggregator::multi_horizon::controller::shared_aggregation_pool(4).unwrap(),
        ),
    ] {
        let err = cells_in_bboxes(
            GridKind::H3,
            &[strip],
            15,
            ContainmentMode::ContainsCentroid,
            &parallelism,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("limit"), "{err}");
    }
}

/// A nested-grid block whose whole-rectangle estimate exceeds the frontier planner's
/// budget, but not the preflight, is listed by the sliced path and checked on its
/// actual size rather than rejected on the estimate.
#[test]
fn nested_block_above_the_planner_estimate_but_within_the_limit_is_listed() {
    use crate::polygon_fill::estimate_cells;
    let row = [16.0, 20.0, 34.5, 20.0036];
    let estimate = estimate_cells(GridKind::S2, 20, &row);
    assert!(
        estimate > POLYGON_TO_CELLS_MAX_CELLS && estimate <= POLYGON_TO_CELLS_MAX_CELLS * 5 / 4,
        "{estimate}"
    );
    let cells = cells_in_bboxes(
        GridKind::S2,
        &[row],
        20,
        ContainmentMode::ContainsCentroid,
        &OverlapParallelism::Dedicated(
            crate::aggregator::multi_horizon::controller::shared_aggregation_pool(4).unwrap(),
        ),
    )
    .unwrap();
    assert!(!cells.is_empty() && cells.len() <= POLYGON_TO_CELLS_MAX_CELLS);
    assert!(cells.windows(2).all(|w| w[0] < w[1]));
}

/// An uncompressed EPSG:4326 float GeoTIFF tiled as `tile_dim` squares, with 0.002 deg
/// pixels from `origin` (west, north) and GDAL NoData -9999.
fn tiled_f32_geotiff(
    width: u32,
    height: u32,
    tile_dim: u32,
    origin: (f64, f64),
    value: impl Fn(u32, u32) -> f32,
) -> tempfile::NamedTempFile {
    use tiff::encoder::TiffEncoder;
    use tiff::tags::Tag;
    let mut file = tempfile::NamedTempFile::new().unwrap();
    let mut encoder = TiffEncoder::new(file.as_file_mut()).unwrap();
    let mut ifd = encoder.image_directory().unwrap();
    let mut offsets = Vec::new();
    let mut counts = Vec::new();
    for cr in 0..(height / tile_dim) {
        for cc in 0..(width / tile_dim) {
            let mut payload = Vec::with_capacity((tile_dim * tile_dim * 4) as usize);
            for lr in 0..tile_dim {
                for lc in 0..tile_dim {
                    let v = value(cr * tile_dim + lr, cc * tile_dim + lc);
                    payload.extend_from_slice(&v.to_le_bytes());
                }
            }
            offsets.push(u32::try_from(ifd.write_data(payload.as_slice()).unwrap()).unwrap());
            counts.push(u32::try_from(payload.len()).unwrap());
        }
    }
    ifd.write_tag(Tag::ImageWidth, width).unwrap();
    ifd.write_tag(Tag::ImageLength, height).unwrap();
    ifd.write_tag(Tag::BitsPerSample, 32u16).unwrap();
    ifd.write_tag(Tag::SampleFormat, 3u16).unwrap();
    ifd.write_tag(Tag::Compression, 1u16).unwrap();
    ifd.write_tag(Tag::PhotometricInterpretation, 1u16).unwrap();
    ifd.write_tag(Tag::SamplesPerPixel, 1u16).unwrap();
    ifd.write_tag(Tag::TileWidth, tile_dim).unwrap();
    ifd.write_tag(Tag::TileLength, tile_dim).unwrap();
    ifd.write_tag(Tag::TileOffsets, offsets.as_slice()).unwrap();
    ifd.write_tag(Tag::TileByteCounts, counts.as_slice())
        .unwrap();
    ifd.write_tag(
        Tag::GeoKeyDirectoryTag,
        &[1u16, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326][..],
    )
    .unwrap();
    ifd.write_tag(Tag::ModelPixelScaleTag, &[0.002f64, 0.002, 0.0][..])
        .unwrap();
    ifd.write_tag(
        Tag::ModelTiepointTag,
        &[0.0f64, 0.0, 0.0, origin.0, origin.1, 0.0][..],
    )
    .unwrap();
    ifd.write_tag(Tag::Unknown(42113), "-9999").unwrap();
    ifd.finish().unwrap();
    file
}

/// Column bands finish cells by their own columns, so scans that cannot emit directly
/// (coverage filter, nested rollup of S2/HEALPix classes, several tiles) may split too
/// and still match the full-width plan cell for cell.
#[test]
fn column_banded_overlays_match_full_width_without_direct_emission() {
    let (width, height, tile_dim) = (128u32, 48u32, 16u32);
    let value = |r: u32, c: u32| ((r * 5 + c * 11) % 7 + 1) as f32;
    let west = tiled_f32_geotiff(width, height, tile_dim, (-122.5, 37.85), value);
    let east = tiled_f32_geotiff(width, height, tile_dim, (-122.244, 37.85), value);
    let single = Arc::new(
        MosaicReader::from_single_reader(
            GeoTiffStreamReader::open(west.path()).unwrap(),
            None,
            None,
        )
        .unwrap(),
    );
    let paths = [west.path().to_owned(), east.path().to_owned()];
    let pair = Arc::new(MosaicReader::open(&paths, None, None, OverlapRule::First).unwrap());
    let chunk_bytes = (tile_dim * tile_dim * 4) as usize;

    fn drain<A: TransferAccumulator>(
        mosaic: &Arc<MosaicReader>,
        cfg: &MultiResolutionConfig,
    ) -> (BTreeMap<(u8, u64), A>, bool) {
        let mut s = TransferStream::<A>::new(mosaic.clone(), cfg).unwrap();
        let banded = s
            .source
            .blocks
            .iter()
            .any(|b| b.cols.len() < s.mosaic.tiles[b.tile].reader.metadata.width as usize);
        let mut out = BTreeMap::new();
        while s
            .drain_into(256, |_, res, id, acc| {
                assert!(out.insert((res, id), acc).is_none(), "duplicate {id:x}");
            })
            .unwrap()
            > 0
        {}
        (out, banded)
    }

    for grid in GridKind::ALL {
        let fine = (0..=grid.max_resolution())
            .find(|&r| grid.spec().max_cell_diameter_km(r) <= 0.6)
            .unwrap();
        let mut base = MultiResolutionConfig::new(vec![fine, fine - 1]);
        base.grid = grid;
        base.transfer = TransferMode::OVERLAY;
        base.decode_budget_bytes = usize::MAX;
        let mut tight = base.clone();
        tight.decode_budget_bytes = 4 * chunk_bytes;
        for mosaic in [&single, &pair] {
            for coverage in [None, Some(0.5)] {
                let (mut b, mut t) = (base.clone(), tight.clone());
                b.valid_coverage_threshold = coverage;
                t.valid_coverage_threshold = coverage;
                let (want, _) = drain::<ContinuousAccumulator>(mosaic, &b);
                let (got, banded) = drain::<ContinuousAccumulator>(mosaic, &t);
                assert!(banded, "{grid:?} {coverage:?} tiles={}", mosaic.tiles.len());
                assert!(want.keys().eq(got.keys()), "{grid:?} {coverage:?}");
                for (key, w) in &want {
                    let g = &got[key];
                    assert!((g.count - w.count).abs() < 1e-9, "{grid:?} {key:?}");
                    assert!((g.sum - w.sum).abs() < 1e-7 * w.sum.abs().max(1.0));
                }
            }
            let (want, _) = drain::<CategoricalAccumulator>(mosaic, &base);
            let (got, banded) = drain::<CategoricalAccumulator>(mosaic, &tight);
            assert!(banded, "{grid:?} categorical");
            assert!(want.keys().eq(got.keys()), "{grid:?} categorical");
            for (key, w) in &want {
                let g = &got[key];
                assert!(
                    (g.total_count - w.total_count).abs() < 1e-9,
                    "{grid:?} {key:?}"
                );
                assert_eq!(g.majority().0, w.majority().0, "{grid:?} {key:?}");
            }
        }
    }
}

/// Tiles side by side are read one after the other, so the latitude bound of the unread
/// blocks stays at the second tile's northern edge while the first is read. Compaction
/// still decomposes the first tile's incomplete groups once its own blocks pass them and
/// no other block can reach them (#424); groups along a shared edge wait for the tile
/// that completes them. Either way no cell is lost or duplicated, and next to each other
/// the tiles compact like one file over the same area.
#[test]
fn side_by_side_tiles_release_incomplete_groups_while_the_first_is_read() {
    let (width, height, tile_dim) = (128u32, 512u32, 16u32);
    let value = |r: u32, c: u32| ((r * 3 + c * 7) % 11) as f32;
    let tile_lon = 0.002 * f64::from(width);
    let whole = tiled_f32_geotiff(2 * width, height, tile_dim, (-122.5, 37.85), value);
    let single = Arc::new(
        MosaicReader::from_single_reader(
            GeoTiffStreamReader::open(whole.path()).unwrap(),
            None,
            None,
        )
        .unwrap(),
    );

    type Cells = BTreeMap<(u8, u64), ContinuousAccumulator>;
    // Read block by block: the cells, and the groups pending after each block.
    fn drain(mosaic: &Arc<MosaicReader>, cfg: &MultiResolutionConfig) -> (Cells, Vec<usize>) {
        let mut s = TransferStream::<ContinuousAccumulator>::new(mosaic.clone(), cfg).unwrap();
        let (mut out, mut pending) = (BTreeMap::new(), Vec::new());
        loop {
            s.compact_finished();
            pending.push(s.compactor.as_ref().map_or(0, |c| c.pending_groups()));
            while let Some((res, id, acc)) = s.pop_ready() {
                assert!(out.insert((res, id), acc).is_none(), "duplicate {id:x}");
            }
            if s.source.is_exhausted() {
                break;
            }
            s.process_next().unwrap();
        }
        assert!(s.is_finished());
        (out, pending)
    }
    let same = |a: &ContinuousAccumulator, b: &ContinuousAccumulator| {
        (a.count - b.count).abs() < 1e-9 && (a.sum - b.sum).abs() < 1e-7 * b.sum.abs().max(1.0)
    };

    for gap in [0.0, 0.2] {
        let west = tiled_f32_geotiff(width, height, tile_dim, (-122.5, 37.85), value);
        let east = tiled_f32_geotiff(
            width,
            height,
            tile_dim,
            (-122.5 + tile_lon + gap, 37.85),
            |r, c| value(r, c + width),
        );
        let paths = [west.path().to_owned(), east.path().to_owned()];
        let pair = Arc::new(MosaicReader::open(&paths, None, None, OverlapRule::First).unwrap());
        for grid in GridKind::ALL {
            let fine = (0..=grid.max_resolution())
                .find(|&r| grid.spec().max_cell_diameter_km(r) <= 0.8)
                .unwrap();
            for transfer in [
                TransferMode::OVERLAY,
                TransferMode::Interpolate(Default::default()),
            ] {
                let label = format!("gap {gap} {grid:?} {transfer:?}");
                let mut plain = MultiResolutionConfig::new(vec![fine]);
                plain.grid = grid;
                plain.transfer = transfer;
                plain.decode_budget_bytes = 8 * (tile_dim * tile_dim * 4) as usize;
                let mut cfg = plain.clone();
                cfg.compact_children = true;
                let (got, pending) = drain(&pair, &cfg);
                assert!(pending.len() > 16, "{label}: {} blocks", pending.len());

                // Every uncompacted cell, either itself or merged into its parent.
                let (cells, _) = drain(&pair, &plain);
                let mut covered = 0;
                let mut children = Vec::new();
                for (&(res, id), acc) in &got {
                    if res == fine {
                        assert!(same(acc, &cells[&(res, id)]), "{label} {id:x}");
                        covered += 1;
                        continue;
                    }
                    grid.children_into(id, fine, &mut children);
                    let mut merged = cells[&(fine, children[0])].clone();
                    for child in &children[1..] {
                        merged.merge_from(&cells[&(fine, *child)]);
                    }
                    covered += children.len();
                    assert!(same(acc, &merged), "{label} parent {id:x}");
                }
                assert_eq!(covered, cells.len(), "{label}");
                assert!(got.len() * 2 < cells.len(), "{label}: groups compact");

                let overlay = matches!(transfer, TransferMode::Overlay { .. });
                if gap == 0.0 && overlay {
                    let (want, _) = drain(&single, &cfg);
                    assert!(want.keys().eq(got.keys()), "{label}");
                    assert!(want.iter().all(|(k, w)| same(&got[k], w)), "{label}");
                }
                if gap > 0.0 && overlay {
                    // Away from the second tile, the first holds about one band of
                    // groups: not its whole west and east edges.
                    let first_tile = pending.len() / 2;
                    let early = *pending[..first_tile / 4].iter().max().unwrap();
                    let late = *pending[..first_tile].iter().max().unwrap();
                    assert!(
                        late <= 2 * early,
                        "{label}: {early} groups early, {late} late"
                    );
                }
            }
        }
    }
}

/// The transfer reader as a `ChunkSource`: blocks in plan order, each with the window its
/// mode reads, and a bound that never rises and no cell of a later block crosses.
#[test]
fn transfer_blocks_return_planned_windows_under_falling_bounds() {
    use crate::aggregator::horizon_streamer::compute_cell_south_lat_for;
    use crate::source::EvictionKey;
    use crate::transfer::Interpolation;

    let raster = geographic_multi_strip_raster(32, 64, 8, -9999.0, &[]);
    let mosaic = Arc::new(
        MosaicReader::open(
            &[raster.path().to_path_buf()],
            None,
            None,
            OverlapRule::First,
        )
        .unwrap(),
    );
    for mode in [
        TransferMode::OVERLAY,
        TransferMode::Interpolate(Interpolation::Bilinear),
    ] {
        let mut cfg = MultiResolutionConfig::new(vec![10, 9]);
        cfg.transfer = mode;
        cfg.decode_budget_bytes = 32 * 8 * 4;
        let mut stream =
            TransferStream::<ContinuousAccumulator>::new(mosaic.clone(), &cfg).unwrap();
        let planned = stream.source.blocks.clone();
        assert!(planned.len() > 1, "{mode:?}");
        assert_eq!(stream.source().eviction_key(), EvictionKey::Latitude);
        assert_eq!(stream.source().len(), planned.len());

        // Read the source directly: every block once, in order, with its window.
        let mut reader =
            TransferStream::<ContinuousAccumulator>::new(mosaic.clone(), &cfg).unwrap();
        let mut bound = reader.source.unread_bound();
        let mut seen = 0;
        while let Some(chunk) = reader.source.next_chunk().unwrap() {
            assert_eq!(chunk.index(), seen, "{mode:?}");
            assert_eq!(chunk.tile(), planned[seen].tile);
            let (rows, cols) = chunk.pixels();
            assert_eq!(
                (rows.clone(), cols),
                (planned[seen].rows.clone(), planned[seen].cols.clone())
            );
            assert!(chunk.has_window(), "{mode:?}: block {seen} has no window");
            let window = chunk.window.as_ref().unwrap().rows();
            assert!(
                window.start <= rows.start && rows.end <= window.end,
                "{mode:?}"
            );
            assert_eq!(
                chunk.window_cols.is_some(),
                matches!(mode, TransferMode::Interpolate(_)),
                "{mode:?}"
            );
            seen += 1;
            assert_eq!(reader.source().returned(), seen);
            let next = reader.source.unread_bound();
            assert!(next <= bound, "{mode:?}: bound rose from {bound} to {next}");
            bound = next;
        }
        assert_eq!(seen, planned.len());
        assert!(reader.source().is_exhausted());
        assert_eq!(reader.source.unread_bound(), f64::NEG_INFINITY);

        // Drive the stream: the cells a block touches all start south of the bound
        // that held before the block was read.
        while !stream.source.is_exhausted() {
            let before = stream.source.unread_bound();
            let queued = stream.output.len();
            stream.process_next().unwrap();
            let touched = stream
                .output
                .iter()
                .skip(queued)
                .map(|&(_, id, _)| id)
                .chain(stream.pending.iter().flat_map(|m| m.keys().copied()));
            for cell in touched {
                let south = compute_cell_south_lat_for(cfg.grid, cell);
                assert!(
                    south <= before,
                    "{mode:?}: cell {cell:x} starts at {south} > {before}"
                );
            }
        }
        assert!(stream.is_finished() || !stream.output.is_empty());
    }
}

/// A block that fails counts as read, and the stream stays failed.
#[test]
fn a_failed_block_is_not_read_again() {
    let raster = geographic_multi_strip_raster(32, 64, 8, -9999.0, &[]);
    let mosaic = Arc::new(
        MosaicReader::open(
            &[raster.path().to_path_buf()],
            None,
            None,
            OverlapRule::First,
        )
        .unwrap(),
    );
    let mut cfg = MultiResolutionConfig::single(9);
    cfg.transfer = TransferMode::OVERLAY;
    cfg.decode_budget_bytes = 32 * 8 * 4;
    cfg.strict_transforms = true;
    let mut stream = TransferStream::<ContinuousAccumulator>::new(mosaic, &cfg).unwrap();
    // A block none of whose samples map is a transform failure, fatal when strict.
    stream.source.blocks[1].extent = None;
    let ok = stream.source.next_chunk().unwrap().unwrap();
    assert!(ok.has_window());
    let lost = stream.source.next_chunk().unwrap().unwrap();
    assert!(
        !lost.has_window(),
        "no window is read for a block without an extent"
    );
    let mut stream =
        TransferStream::<ContinuousAccumulator>::new(stream.mosaic.clone(), &cfg).unwrap();
    stream.source.blocks[1].extent = None;
    stream.process_next().unwrap();
    assert!(stream.process_next().is_err());
    assert_eq!(stream.source().returned(), 2);
    let err = stream
        .advance_until_completed(usize::MAX)
        .unwrap_err()
        .to_string();
    assert_eq!(stream.source().returned(), 2, "{err}");
}

/// Stacked tiles should require roughly linear work whether the unread tiles
/// lie north or south of the current group. Check coverage in both orders.
#[test]
fn stacked_tiles_skip_the_reach_search_once_the_horizon_passes() {
    let (width, height, tile_dim) = (64u32, 64u32, 16u32);
    let tile_lat = 0.002 * f64::from(height);
    let tested = |tiles: usize, direction: f64| {
        let files: Vec<_> = (0..tiles)
            .map(|t| {
                tiled_f32_geotiff(
                    width,
                    height,
                    tile_dim,
                    (-122.5, 37.85 + direction * tile_lat * t as f64),
                    |r, c| ((r * 3 + c * 7 + t as u32) % 11) as f32,
                )
            })
            .collect();
        let paths: Vec<_> = files.iter().map(|f| f.path().to_owned()).collect();
        let mosaic = Arc::new(MosaicReader::open(&paths, None, None, OverlapRule::First).unwrap());
        let grid = GridKind::H3;
        let fine = (0..=grid.max_resolution())
            .find(|&r| grid.spec().max_cell_diameter_km(r) <= 0.8)
            .unwrap();
        let mut cfg = MultiResolutionConfig::new(vec![fine]);
        cfg.grid = grid;
        cfg.transfer = TransferMode::OVERLAY;
        cfg.decode_budget_bytes = 4 * (tile_dim * tile_dim * 4) as usize;
        let mut plain = cfg.clone();
        cfg.compact_children = true;
        let count = |cfg: &MultiResolutionConfig| {
            let mut s = TransferStream::<ContinuousAccumulator>::new(mosaic.clone(), cfg).unwrap();
            let mut covered = 0usize;
            let mut seen = std::collections::HashSet::new();
            let mut children = Vec::new();
            loop {
                s.compact_finished();
                while let Some((res, id, _)) = s.pop_ready() {
                    assert!(seen.insert((res, id)), "duplicate {id:x}");
                    if res == fine {
                        covered += 1;
                    } else {
                        grid.children_into(id, fine, &mut children);
                        covered += children.len();
                    }
                }
                if s.source.is_exhausted() {
                    break;
                }
                s.process_next().unwrap();
            }
            (covered, s.source.reach_runs_tested())
        };
        plain.compact_children = false;
        let (want, _) = count(&plain);
        let (got, tested) = count(&cfg);
        assert_eq!(got, want, "{tiles} tiles");
        tested
    };
    for direction in [-1.0, 1.0] {
        let (few, many) = (tested(4, direction), tested(16, direction));
        // Four times the tiles, about four times the runs tested (not sixteen).
        assert!(
            many <= 5 * few,
            "direction {direction}: {few} runs tested for 4 tiles, {many} for 16"
        );
    }
}

/// A mosaic of one float raster on the equator with 0.001 degree pixels, whose header claims
/// `width` x `height` pixels in tiles of 256, for tests that only plan.
fn planned_mosaic(
    width: u32,
    height: u32,
    bbox: Option<[f64; 4]>,
    edit: impl Fn(&mut GeoTiffStreamReader),
) -> MosaicReader {
    use tiff::encoder::{colortype, TiffEncoder};
    use tiff::tags::Tag;
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut encoder = TiffEncoder::new(file.as_file()).unwrap();
    let mut image = encoder.new_image::<colortype::Gray32Float>(8, 8).unwrap();
    let tags = image.encoder();
    let keys = [1u16, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326];
    tags.write_tag(Tag::GeoKeyDirectoryTag, &keys[..]).unwrap();
    tags.write_tag(Tag::ModelPixelScaleTag, &[0.001f64, 0.001, 0.0][..])
        .unwrap();
    tags.write_tag(Tag::ModelTiepointTag, &[0.0f64; 6][..])
        .unwrap();
    image.write_data(&[1.0f32; 64]).unwrap();
    let mut reader = GeoTiffStreamReader::open(file.path()).unwrap();
    reader.metadata.width = width;
    reader.metadata.height = height;
    reader.chunk_layout = crate::raster::geotiff::ChunkLayout::new_tiled(width, height, 256, 256);
    edit(&mut reader);
    MosaicReader::from_single_reader(reader, bbox, None).unwrap()
}

const BILINEAR: TransferMode = TransferMode::Interpolate(Interpolation::Bilinear);

/// A pixel can be a block of its own, so checking the cells of a large raster's blocks must
/// not list every block.
#[test]
fn checking_cell_lists_samples_the_plan_of_a_large_raster() {
    // About 650,000 cells per pixel at 26, and 170 million at 30.
    for bbox in [None, Some([9.0, -9.0, 9.3, -8.7])] {
        let mosaic = planned_mosaic(20_000, 20_000, bbox, |_| {});
        for (res, fits) in [(26, true), (30, false)] {
            let mut config = MultiResolutionConfig::single(res).with_grid(GridKind::S2);
            config.bbox = bbox;
            let sample = planning::plan(&mosaic, &config, BILINEAR, 1, true, false, true);
            assert!((1..10_000).contains(&sample.len()), "{}", sample.len());
            assert!(sample
                .iter()
                .any(|b| b.rows.len() == 1 && b.cols.len() == 1));
            assert_eq!(
                cell_lists_fit(&mosaic, &config, BILINEAR, 1, false),
                fits,
                "{res} {bbox:?}"
            );
        }
    }
}

/// The cells of a rotated row are listed for the box around it, which is far larger.
#[test]
fn checking_cell_lists_measures_the_box_around_rotated_rows() {
    let config = MultiResolutionConfig::single(19).with_grid(GridKind::Healpix);
    let north_up = planned_mosaic(4096, 4, None, |_| {});
    assert!(cell_lists_fit(&north_up, &config, BILINEAR, 1, false));
    let rotated = planned_mosaic(4096, 4, None, |reader| {
        let gt = &mut reader.metadata.geotransform;
        (gt.a, gt.b, gt.d, gt.e) = (0.0007, 0.0007, 0.0007, -0.0007);
    });
    assert!(!cell_lists_fit(&rotated, &config, BILINEAR, 1, false));
}

/// Mean bounds filter finished cells: they must not change the mode, and a row that fits only
/// in column bands is still split.
#[test]
fn mean_bounds_keep_the_mode_and_split_rows_that_would_not_fit() {
    let mosaic = planned_mosaic(2048, 512, None, |_| {});
    let mut config = MultiResolutionConfig::new(vec![5, 23]).with_grid(GridKind::Healpix);
    config.decode_budget_bytes = 512 << 10;
    let widest = |config: &MultiResolutionConfig| {
        plan_blocks(&mosaic, config, TransferMode::OVERLAY, 1, true, false)
            .iter()
            .map(|block| block.cols.len())
            .max()
    };
    assert_eq!(widest(&config), Some(256));
    assert!(cell_lists_fit(
        &mosaic,
        &config,
        TransferMode::OVERLAY,
        1,
        false
    ));
    config.min_mean = Some(0.0);
    assert_eq!(widest(&config), Some(256));
    assert!(cell_lists_fit(
        &mosaic,
        &config,
        TransferMode::OVERLAY,
        1,
        false
    ));
    // Rows that fit stay whole, so sums do not depend on the bands.
    config.resolutions = vec![5, 15];
    assert_eq!(widest(&config), Some(2048));
}
