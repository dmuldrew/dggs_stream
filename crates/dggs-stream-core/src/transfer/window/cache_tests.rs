use super::*;
use crate::raster::geotiff::GeoTiffStreamReader;

#[test]
fn dense_single_band_window_matches_native() {
    use tiff::encoder::TiffEncoder;
    use tiff::tags::Tag;

    let file = tempfile::NamedTempFile::new().unwrap();
    let mut encoder = TiffEncoder::new(file.as_file()).unwrap();
    let mut image = encoder
        .new_image::<tiff::encoder::colortype::Gray32Float>(8, 8)
        .unwrap();
    image.rows_per_strip(2).unwrap();
    image
        .encoder()
        .write_tag(Tag::ModelPixelScaleTag, &[0.01f64, 0.01, 0.0][..])
        .unwrap();
    image
        .encoder()
        .write_tag(
            Tag::ModelTiepointTag,
            &[0.0f64, 0.0, 0.0, -122.0, 38.0, 0.0][..],
        )
        .unwrap();
    let data: Vec<f32> = (0..64).map(|i| (i + 1) as f32).collect();
    image.write_data(&data).unwrap();

    let tile = TileDescriptor::new(
        0,
        GeoTiffStreamReader::open(file.path()).unwrap(),
        Some("EPSG:4326"),
    )
    .unwrap();
    let selection = BandSelection {
        band: 1,
        nodata: None,
        apply_scale_offset: false,
    };
    let mut native = ChunkCache::default();
    let expected = RowWindow::load(&tile, selection, 0..8, &mut native).unwrap();
    assert!(matches!(expected.storage, WindowStorage::TiledNative(_)));
    assert_eq!(native.chunks.len(), 4);

    let mut dense = ChunkCache::dense_only();
    let actual = RowWindow::load(&tile, selection, 0..8, &mut dense).unwrap();
    assert!(matches!(actual.storage, WindowStorage::DenseF64 { .. }));
    assert_eq!(dense.chunks.len(), 4);
    for r in 0..8i64 {
        for c in 0..8i64 {
            assert_eq!(actual.get(c, r), expected.get(c, r), "({c}, {r})");
        }
    }
}

fn write_raw_tiled_tiff(
    (width, height): (u32, u32),
    (tile_w, tile_h): (u32, u32),
    (sample_format, bits): (u16, u16),
    nodata: Option<&str>,
    gdal_meta: Option<&str>,
    tiles: &[Vec<u8>],
) -> tempfile::NamedTempFile {
    use std::io::Write;
    use tiff::encoder::TiffEncoder;
    use tiff::tags::Tag;

    let mut file = tempfile::NamedTempFile::new().unwrap();
    let mut encoder = TiffEncoder::new(file.as_file_mut()).unwrap();
    let mut ifd = encoder.image_directory().unwrap();
    let mut offsets = Vec::with_capacity(tiles.len());
    let mut counts = Vec::with_capacity(tiles.len());
    for payload in tiles {
        if payload.is_empty() {
            offsets.push(0u32);
            counts.push(0u32);
        } else {
            offsets.push(u32::try_from(ifd.write_data(payload.as_slice()).unwrap()).unwrap());
            counts.push(u32::try_from(payload.len()).unwrap());
        }
    }
    ifd.write_tag(Tag::ImageWidth, width).unwrap();
    ifd.write_tag(Tag::ImageLength, height).unwrap();
    ifd.write_tag(Tag::BitsPerSample, bits).unwrap();
    ifd.write_tag(Tag::SampleFormat, sample_format).unwrap();
    ifd.write_tag(Tag::Compression, 1u16).unwrap();
    ifd.write_tag(Tag::PhotometricInterpretation, 1u16).unwrap();
    ifd.write_tag(Tag::SamplesPerPixel, 1u16).unwrap();
    ifd.write_tag(Tag::TileWidth, tile_w).unwrap();
    ifd.write_tag(Tag::TileLength, tile_h).unwrap();
    ifd.write_tag(Tag::TileOffsets, offsets.as_slice()).unwrap();
    ifd.write_tag(Tag::TileByteCounts, counts.as_slice())
        .unwrap();
    ifd.write_tag(Tag::ModelPixelScaleTag, &[0.001f64, 0.001, 0.0][..])
        .unwrap();
    ifd.write_tag(
        Tag::ModelTiepointTag,
        &[0.0f64, 0.0, 0.0, -122.0, 38.0, 0.0][..],
    )
    .unwrap();
    if let Some(nd) = nodata {
        ifd.write_tag(Tag::GdalNodata, nd).unwrap();
    }
    if let Some(meta) = gdal_meta {
        ifd.write_tag(Tag::Unknown(42112), meta).unwrap();
    }
    ifd.finish().unwrap();
    file.flush().unwrap();
    file
}

#[test]
fn native_window_matches_dense_across_types_nodata_and_scaling() {
    use crate::aggregator::accumulator::ContinuousAccumulator;
    use crate::aggregator::categorical::CategoricalAccumulator;
    use crate::transfer::OverlayPartial;

    // 24x6 image tiled as 16x6 across 2 tiles (right tile is edge-cropped to 8 cols,
    // left tile has sparse/nodata/extreme values).
    let (w, h, tw, th) = (24u32, 6u32, 16u32, 6u32);
    let row = 1usize;

    // Case 1: u8 with scaling + nodata + uniform span + mixed span.
    let mut tile0_u8 = vec![0u8; (tw * th) as usize];
    for r in 0..th as usize {
        for c in 0..tw as usize {
            tile0_u8[r * tw as usize + c] = if c == 3 { 255 } else { ((r + c) % 5 + 1) as u8 };
        }
    }
    let tile1_u8 = vec![7u8; (tw * th) as usize];
    let gdal_neg_scale = r#"<GDALMetadata><Item name="SCALE" sample="0">-2.5</Item><Item name="OFFSET" sample="0">10.0</Item></GDALMetadata>"#;
    let f_u8 = write_raw_tiled_tiff(
        (w, h),
        (tw, th),
        (1, 8),
        Some("255"),
        Some(gdal_neg_scale),
        &[tile0_u8, tile1_u8],
    );
    let t_u8 = TileDescriptor::new(
        0,
        GeoTiffStreamReader::open(f_u8.path()).unwrap(),
        Some("EPSG:4326"),
    )
    .unwrap();
    let sel = BandSelection {
        band: 1,
        nodata: None,
        apply_scale_offset: true,
    };
    let mut native_cache = ChunkCache::default();
    let native_win = RowWindow::load(&t_u8, sel, 0..h, &mut native_cache).unwrap();
    let mut dense_cache = ChunkCache::dense_only();
    let dense_win = RowWindow::load(&t_u8, sel, 0..h, &mut dense_cache).unwrap();
    assert!(matches!(native_win.storage, WindowStorage::TiledNative(_)));
    assert!(matches!(dense_win.storage, WindowStorage::DenseF64 { .. }));

    let mut nat_cont = ContinuousAccumulator::default();
    let mut den_cont = ContinuousAccumulator::default();
    let mut nat_quant = ContinuousAccumulator::with_quantiles();
    let mut den_quant = ContinuousAccumulator::with_quantiles();
    let mut nat_part = OverlayPartial::default();
    let mut den_part = OverlayPartial::default();
    assert_eq!(
        native_win.accumulate_unit_span(0, row, 2, 22, &mut nat_cont),
        dense_win.accumulate_unit_span(0, row, 2, 22, &mut den_cont)
    );
    assert_eq!(
        native_win.accumulate_unit_span(0, row, 2, 22, &mut nat_quant),
        dense_win.accumulate_unit_span(0, row, 2, 22, &mut den_quant)
    );
    assert_eq!(
        native_win.accumulate_unit_span(0, row, 2, 22, &mut nat_part),
        dense_win.accumulate_unit_span(0, row, 2, 22, &mut den_part)
    );
    assert_eq!(nat_cont.count, den_cont.count);
    assert!((nat_cont.sum - den_cont.sum).abs() < 1e-12);
    assert!((nat_cont.min - den_cont.min).abs() < 1e-12);
    assert!((nat_cont.max - den_cont.max).abs() < 1e-12);
    assert!((nat_cont.m2 - den_cont.m2).abs() < 1e-12);
    assert!((nat_quant.quantile(0.5) - den_quant.quantile(0.5)).abs() < 1e-12);
    assert!((nat_part.stats.sum - den_part.stats.sum).abs() < 1e-12);

    // Categorical (identity scaling, u8): mixed across tile0 + uniform across tile1.
    let sel_cat = BandSelection {
        band: 1,
        nodata: None,
        apply_scale_offset: false,
    };
    let nat_win_cat = RowWindow::load(&t_u8, sel_cat, 0..h, &mut ChunkCache::default()).unwrap();
    let den_win_cat = RowWindow::load(&t_u8, sel_cat, 0..h, &mut ChunkCache::dense_only()).unwrap();
    let mut nat_cat = CategoricalAccumulator::default();
    let mut den_cat = CategoricalAccumulator::default();
    assert_eq!(
        nat_win_cat.accumulate_unit_span(0, row, 2, 22, &mut nat_cat),
        den_win_cat.accumulate_unit_span(0, row, 2, 22, &mut den_cat)
    );
    assert_eq!(nat_cat, den_cat);

    // Case 2: i16 with sparse second tile, and f32 with NaN/Inf/NoData.
    let mut tile0_i16 = Vec::with_capacity((tw * th) as usize * 2);
    for r in 0..th as usize {
        for c in 0..tw as usize {
            let v: i16 = if c == 4 {
                -999
            } else {
                (c as i16) - 10 + r as i16
            };
            tile0_i16.extend_from_slice(&v.to_le_bytes());
        }
    }
    let f_i16 = write_raw_tiled_tiff(
        (w, h),
        (tw, th),
        (2, 16),
        Some("-999"),
        None,
        &[tile0_i16, Vec::new()],
    );
    let t_i16 = TileDescriptor::new(
        0,
        GeoTiffStreamReader::open(f_i16.path()).unwrap(),
        Some("EPSG:4326"),
    )
    .unwrap();
    let nat_i16 = RowWindow::load(&t_i16, sel_cat, 0..h, &mut ChunkCache::default()).unwrap();
    let den_i16 = RowWindow::load(&t_i16, sel_cat, 0..h, &mut ChunkCache::dense_only()).unwrap();
    let (mut a1, mut a2) = (
        ContinuousAccumulator::default(),
        ContinuousAccumulator::default(),
    );
    assert_eq!(
        nat_i16.accumulate_unit_span(0, row, 0, w as usize, &mut a1),
        den_i16.accumulate_unit_span(0, row, 0, w as usize, &mut a2)
    );
    assert_eq!(a1.count, a2.count);
    assert!((a1.sum - a2.sum).abs() < 1e-12);
    assert!((a1.m2 - a2.m2).abs() < 1e-12);

    let mut tile0_f32 = Vec::with_capacity((tw * th) as usize * 4);
    let mut tile1_f32 = Vec::with_capacity((tw * th) as usize * 4);
    for _ in 0..th {
        for c in 0..tw {
            let v: f32 = match c {
                1 => f32::NAN,
                2 => -9999.0,
                3 => f32::INFINITY,
                _ => (c + 1) as f32 * 0.5,
            };
            tile0_f32.extend_from_slice(&v.to_le_bytes());
        }
        for c in 0..tw {
            tile1_f32.extend_from_slice(&((c as f32) + 2.25).to_le_bytes());
        }
    }
    let f_f32 = write_raw_tiled_tiff(
        (w, h),
        (tw, th),
        (3, 32),
        Some("-9999"),
        None,
        &[tile0_f32, tile1_f32],
    );
    let t_f32 = TileDescriptor::new(
        0,
        GeoTiffStreamReader::open(f_f32.path()).unwrap(),
        Some("EPSG:4326"),
    )
    .unwrap();
    let nat_f32 = RowWindow::load(&t_f32, sel_cat, 0..h, &mut ChunkCache::default()).unwrap();
    let den_f32 = RowWindow::load(&t_f32, sel_cat, 0..h, &mut ChunkCache::dense_only()).unwrap();
    let (mut f1, mut f2) = (
        ContinuousAccumulator::default(),
        ContinuousAccumulator::default(),
    );
    assert_eq!(
        nat_f32.accumulate_unit_span(0, row, 0, w as usize, &mut f1),
        den_f32.accumulate_unit_span(0, row, 0, w as usize, &mut f2)
    );
    assert_eq!(f1.count, f2.count);
    assert!((f1.sum - f2.sum).abs() < 1e-12);
    assert!((f1.m2 - f2.m2).abs() < 1e-12);

    // Case 3: f64 with scaling overflowing on `1e308` -> filtered per pixel identically to DenseF64.
    let mut tile0_f64 = Vec::with_capacity((tw * th) as usize * 8);
    let mut tile1_f64 = Vec::with_capacity((tw * th) as usize * 8);
    for _ in 0..th {
        for c in 0..tw {
            let v: f64 = match c {
                1 => f64::NAN,
                2 => -9999.0,
                5 => 1e308,
                _ => (c + 1) as f64,
            };
            tile0_f64.extend_from_slice(&v.to_le_bytes());
        }
        for c in 0..tw {
            tile1_f64.extend_from_slice(&((c + 10) as f64).to_le_bytes());
        }
    }
    let gdal_big_scale = r#"<GDALMetadata><Item name="SCALE" sample="0">10.0</Item><Item name="OFFSET" sample="0">1.0</Item></GDALMetadata>"#;
    let f_f64 = write_raw_tiled_tiff(
        (w, h),
        (tw, th),
        (3, 64),
        Some("-9999"),
        Some(gdal_big_scale),
        &[tile0_f64, tile1_f64],
    );
    let t_f64 = TileDescriptor::new(
        0,
        GeoTiffStreamReader::open(f_f64.path()).unwrap(),
        Some("EPSG:4326"),
    )
    .unwrap();
    let nat_f64 = RowWindow::load(&t_f64, sel, 0..h, &mut ChunkCache::default()).unwrap();
    let den_f64 = RowWindow::load(&t_f64, sel, 0..h, &mut ChunkCache::dense_only()).unwrap();
    let (mut s1, mut s2) = (
        ContinuousAccumulator::default(),
        ContinuousAccumulator::default(),
    );
    assert_eq!(
        nat_f64.accumulate_unit_span(0, row, 0, w as usize, &mut s1),
        den_f64.accumulate_unit_span(0, row, 0, w as usize, &mut s2)
    );
    assert_eq!(s1.count, s2.count);
    assert!((s1.sum - s2.sum).abs() < 1e-12);
    assert!((s1.m2 - s2.m2).abs() < 1e-12);
}

#[test]
fn all_nodata_native_chunks_are_skipped_recycled_and_match_dense() {
    use crate::aggregator::accumulator::ContinuousAccumulator;

    // 32x8 tiled as 16x8: left tile all NoData, right tile mixed valid/NoData.
    let (w, h, tw, th) = (32u32, 8u32, 16u32, 8u32);
    let tile0_f32: Vec<u8> = (0..tw * th)
        .flat_map(|i| {
            let v = if i % 2 == 0 { -9999.0f32 } else { f32::NAN };
            v.to_le_bytes()
        })
        .collect();
    let tile1_f32: Vec<u8> = (0..tw * th)
        .flat_map(|i| {
            let v = if i % 5 == 0 {
                -9999.0f32
            } else {
                (i % 11 + 1) as f32
            };
            v.to_le_bytes()
        })
        .collect();
    let f_f32 = write_raw_tiled_tiff(
        (w, h),
        (tw, th),
        (3, 32),
        Some("-9999"),
        None,
        &[tile0_f32, tile1_f32.clone()],
    );
    let t_f32 = TileDescriptor::new(
        0,
        GeoTiffStreamReader::open(f_f32.path()).unwrap(),
        Some("EPSG:4326"),
    )
    .unwrap();
    let sel = BandSelection {
        band: 1,
        nodata: None,
        apply_scale_offset: false,
    };
    let pf = PrefetchedChunkReader::spawn_with_workers(t_f32.reader.clone(), vec![0, 1], 16, 2);
    let mut cache = ChunkCache::default();
    let native_win =
        RowWindow::load_bands(&t_f32, &[1], sel, 0..h, 0..w, &mut cache, Some(&pf), None).unwrap();
    assert!(matches!(native_win.storage, WindowStorage::TiledNative(_)));
    assert!(matches!(
        cache.chunks.get(&0),
        Some(CachedChunk::AllNoData { .. })
    ));
    assert_eq!(cache.chunks[&0].byte_size(), 0);
    assert!(matches!(
        cache.chunks.get(&1),
        Some(CachedChunk::NativeSingleBand { .. })
    ));

    // Bbox entirely inside tile 0 reports false; crossing into tile 1 reports true.
    assert!(!native_win.bbox_has_any_data(0.5, 15.5, 1.0, 7.0));
    assert!(native_win.bbox_has_any_data(15.5, 16.5, 1.0, 7.0));
    assert!(native_win.bbox_has_any_data(16.0, 32.0, 0.0, 8.0));
    assert!(!native_win.bbox_has_any_data(32.0, 40.0, 0.0, 8.0));
    assert!(!native_win.bbox_has_any_data(f64::NAN, 10.0, 0.0, 4.0));

    let mut dense_cache = ChunkCache::dense_only();
    let dense_win = RowWindow::load(&t_f32, sel, 0..h, &mut dense_cache).unwrap();
    assert!(matches!(dense_win.storage, WindowStorage::DenseF64 { .. }));
    // A window of the right tile's columns allocates those alone; the rest read as missing.
    let part = RowWindow::load_bands(
        &t_f32,
        &[1],
        sel,
        0..h,
        18..20,
        &mut dense_cache,
        None,
        None,
    )
    .unwrap();
    assert_eq!(part.dense_bytes() * 2, dense_win.dense_bytes());
    assert!(part.dense_planes().is_none() && dense_win.dense_planes().is_some());
    for r in 0..h as usize {
        for c in 0..w as usize {
            let expected = dense_win
                .band_value_at(0, r, c)
                .filter(|_| c >= tw as usize);
            assert_eq!(part.get(c as i64, r as i64), expected);
            assert_eq!(part.band_value_at(0, r, c), expected);
        }
        let mut part_sum = crate::aggregator::accumulator::ContinuousAccumulator::default();
        let mut full_sum = part_sum.clone();
        let from_part = part.accumulate_unit_span(0, r, 3, w as usize, &mut part_sum);
        let from_full =
            dense_win.accumulate_unit_span(0, r, tw as usize, w as usize, &mut full_sum);
        assert_eq!((from_part, part_sum.sum), (from_full, full_sum.sum));
    }
    for r in 0..h as usize {
        for c in 0..w as i64 {
            assert_eq!(native_win.get(c, r as i64), dense_win.get(c, r as i64));
        }
        let (mut a1, mut a2) = (
            ContinuousAccumulator::default(),
            ContinuousAccumulator::default(),
        );
        assert_eq!(
            native_win.accumulate_unit_span(0, r, 0, w as usize, &mut a1),
            dense_win.accumulate_unit_span(0, r, 0, w as usize, &mut a2)
        );
        assert_eq!(a1.count, a2.count);
        assert!((a1.sum - a2.sum).abs() < 1e-12);
        assert!((a1.m2 - a2.m2).abs() < 1e-12);
    }

    // Also check unsigned integer nodata (u8) all-nodata chunk detection.
    let tile0_u8 = vec![255u8; (tw * th) as usize];
    let tile1_u8 = vec![9u8; (tw * th) as usize];
    let f_u8 = write_raw_tiled_tiff(
        (w, h),
        (tw, th),
        (1, 8),
        Some("255"),
        None,
        &[tile0_u8, tile1_u8],
    );
    let t_u8 = TileDescriptor::new(
        0,
        GeoTiffStreamReader::open(f_u8.path()).unwrap(),
        Some("EPSG:4326"),
    )
    .unwrap();
    let mut cache_u8 = ChunkCache::default();
    let nat_u8 = RowWindow::load(&t_u8, sel, 0..h, &mut cache_u8).unwrap();
    assert!(matches!(
        cache_u8.chunks.get(&0),
        Some(CachedChunk::AllNoData { .. })
    ));
    assert!(!nat_u8.bbox_has_any_data(0.0, 16.0, 0.0, 8.0));
    assert!(nat_u8.bbox_has_any_data(16.0, 32.0, 0.0, 8.0));
    assert_eq!(nat_u8.get(4, 2), None);
    assert_eq!(nat_u8.get(20, 2), Some(9.0));
}

#[test]
fn evicted_prefetch_buffers_are_returned_to_the_decode_budget() {
    // Two 16x8 data tiles, prefetched under a budget of both. Evicting the cache while
    // a window still shares the buffers uncharges them (they are freed with the window);
    // evicting it afterwards recycles them, idle but still charged.
    let (w, h, tw, th) = (32u32, 8u32, 16u32, 8u32);
    let data: Vec<u8> = (0..tw * th)
        .flat_map(|i| ((i % 7 + 1) as f32).to_le_bytes())
        .collect();
    let file = write_raw_tiled_tiff(
        (w, h),
        (tw, th),
        (3, 32),
        Some("-9999"),
        None,
        &[data.clone(), data],
    );
    let tile = TileDescriptor::new(
        0,
        GeoTiffStreamReader::open(file.path()).unwrap(),
        Some("EPSG:4326"),
    )
    .unwrap();
    let sel = BandSelection {
        band: 1,
        nodata: None,
        apply_scale_offset: false,
    };
    let chunk_bytes = tile.reader.decoded_chunk_bytes();
    let load = |cache: &mut ChunkCache, pf: &PrefetchedChunkReader| {
        RowWindow::load_bands(&tile, &[1], sel, 0..h, 0..w, cache, Some(pf), None).unwrap()
    };

    let pf = PrefetchedChunkReader::spawn_with_budget(
        tile.reader.clone(),
        vec![0, 1],
        16,
        2,
        1,
        2 * chunk_bytes,
        None,
    );
    let mut cache = ChunkCache::default();
    let window = load(&mut cache, &pf);
    assert!(matches!(window.storage, WindowStorage::TiledNative(_)));
    assert_eq!(pf.charged_decoded_bytes(), 2 * chunk_bytes);
    cache.clear_and_recycle(Some(&pf));
    assert_eq!(pf.charged_decoded_bytes(), 0, "shared buffers stay charged");
    drop(window);

    let pf = PrefetchedChunkReader::spawn_with_budget(
        tile.reader.clone(),
        vec![0, 1],
        16,
        2,
        1,
        2 * chunk_bytes,
        None,
    );
    let mut cache = ChunkCache::default();
    drop(load(&mut cache, &pf));
    cache.clear_and_recycle(Some(&pf));
    assert_eq!(pf.charged_decoded_bytes(), 2 * chunk_bytes);
    assert!(pf.peak_decoded_bytes() <= 2 * chunk_bytes);
}

#[test]
fn prefetcher_worker_skips_and_recycles_all_nodata_chunks_under_tight_budget() {
    use crate::aggregator::accumulator::ContinuousAccumulator;

    // 64x8 tiled as four 16x8 tiles: tiles 0, 1, 2 are all-NoData (-9999 / NaN),
    // tile 3 has valid f32 values. With worker-side all-NoData skipping enabled and a
    // budget of 2 chunks, all 4 tiles stream cleanly without holding all-NoData buffers.
    let (w, h, tw, th) = (64u32, 8u32, 16u32, 8u32);
    let empty_tile: Vec<u8> = (0..tw * th)
        .flat_map(|i| {
            let v = if i % 3 == 0 { f32::NAN } else { -9999.0f32 };
            v.to_le_bytes()
        })
        .collect();
    let valid_tile: Vec<u8> = (0..tw * th)
        .flat_map(|i| {
            let v = if i % 7 == 0 {
                -9999.0f32
            } else {
                (i % 13 + 1) as f32
            };
            v.to_le_bytes()
        })
        .collect();
    let file = write_raw_tiled_tiff(
        (w, h),
        (tw, th),
        (3, 32),
        Some("-9999"),
        None,
        &[
            empty_tile.clone(),
            empty_tile.clone(),
            empty_tile,
            valid_tile,
        ],
    );
    let tile = TileDescriptor::new(
        0,
        GeoTiffStreamReader::open(file.path()).unwrap(),
        Some("EPSG:4326"),
    )
    .unwrap();
    let sel = BandSelection {
        band: 1,
        nodata: None,
        apply_scale_offset: false,
    };
    let nodata = sel.nodata.or(tile.reader.metadata.nodata);
    let chunk_bytes = tile.reader.decoded_chunk_bytes();
    let pf = PrefetchedChunkReader::spawn_with_budget_and_nodata(
        tile.reader.clone(),
        vec![0, 1, 2, 3],
        16,
        2,
        1,
        2 * chunk_bytes,
        None,
        Some(nodata),
    );
    let mut cache = ChunkCache::default();
    let native_win =
        RowWindow::load_bands(&tile, &[1], sel, 0..h, 0..w, &mut cache, Some(&pf), None).unwrap();
    assert!(matches!(native_win.storage, WindowStorage::TiledNative(_)));
    for idx in 0..3 {
        assert!(matches!(
            cache.chunks.get(&idx),
            Some(CachedChunk::AllNoData { .. })
        ));
    }
    assert!(matches!(
        cache.chunks.get(&3),
        Some(CachedChunk::NativeSingleBand { .. })
    ));
    assert!(pf.peak_decoded_bytes() <= 2 * chunk_bytes);

    let mut dense_cache = ChunkCache::dense_only();
    let dense_win = RowWindow::load(&tile, sel, 0..h, &mut dense_cache).unwrap();
    for r in 0..h as usize {
        for c in 0..w as i64 {
            assert_eq!(native_win.get(c, r as i64), dense_win.get(c, r as i64));
        }
        let (mut a1, mut a2) = (
            ContinuousAccumulator::default(),
            ContinuousAccumulator::default(),
        );
        assert_eq!(
            native_win.accumulate_unit_span(0, r, 0, w as usize, &mut a1),
            dense_win.accumulate_unit_span(0, r, 0, w as usize, &mut a2)
        );
        assert_eq!(a1.count, a2.count);
        assert!((a1.sum - a2.sum).abs() < 1e-12);
    }

    // Also verify NaN-only f32 chunks with nodata=None and explicit nodata override.
    let nan_tile: Vec<u8> = (0..tw * th).flat_map(|_| f32::NAN.to_le_bytes()).collect();
    let val_tile: Vec<u8> = (0..tw * th)
        .flat_map(|i| ((i % 5 + 2) as f32).to_le_bytes())
        .collect();
    let f_nan = write_raw_tiled_tiff(
        (32, h),
        (tw, th),
        (3, 32),
        None,
        None,
        &[nan_tile, val_tile],
    );
    let t_nan = TileDescriptor::new(
        0,
        GeoTiffStreamReader::open(f_nan.path()).unwrap(),
        Some("EPSG:4326"),
    )
    .unwrap();
    let pf_nan = PrefetchedChunkReader::spawn_with_budget_and_nodata(
        t_nan.reader.clone(),
        vec![0, 1],
        16,
        2,
        1,
        2 * chunk_bytes,
        None,
        Some(None),
    );
    let mut cache_nan = ChunkCache::default();
    let win_nan = RowWindow::load_bands(
        &t_nan,
        &[1],
        sel,
        0..h,
        0..32,
        &mut cache_nan,
        Some(&pf_nan),
        None,
    )
    .unwrap();
    assert!(matches!(
        cache_nan.chunks.get(&0),
        Some(CachedChunk::AllNoData { nodata_bits: None })
    ));
    assert!(matches!(
        cache_nan.chunks.get(&1),
        Some(CachedChunk::NativeSingleBand { .. })
    ));
    assert!(!win_nan.bbox_has_any_data(0.0, 16.0, 0.0, 8.0));
    assert!(win_nan.bbox_has_any_data(16.0, 32.0, 0.0, 8.0));
}
