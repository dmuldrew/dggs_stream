//! Constant GeoTIFF fixture validation.

use std::fs::File;

use dggs_stream_test_support::{
    corrupt_strip_geotiff, write_geotiff, write_test_tif_at, write_tiled, Crs, Layout,
    TestGeoTiffBuilder,
};
use tempfile::NamedTempFile;
use tiff::decoder::{ChunkType, Decoder, DecodingResult};
use tiff::tags::Tag;

#[test]
fn writes_a_readable_constant_geotiff() {
    let tif = write_test_tif_at(3, 2, 7.5, 10.0, 20.0, 0.25);
    let mut decoder = Decoder::new(File::open(tif.path()).unwrap()).unwrap();
    assert_eq!(decoder.dimensions().unwrap(), (3, 2));
    assert_eq!(
        decoder.get_tag_f64_vec(Tag::Unknown(33550)).unwrap(),
        vec![0.25, 0.25, 0.0]
    );
    assert_eq!(
        decoder.get_tag_f64_vec(Tag::Unknown(33922)).unwrap(),
        vec![0.0, 0.0, 0.0, 10.0, 20.0, 0.0]
    );
    let DecodingResult::F32(samples) = decoder.read_image().unwrap() else {
        panic!("constant fixture must decode as f32");
    };
    assert_eq!(samples, vec![7.5; 6]);
}

#[test]
fn builder_writes_geokeys_and_constant_pixels() {
    let (_tmp, path) = TestGeoTiffBuilder::new(3, 2)
        .origin(10.0, 20.0)
        .pixel_size_xy(0.25, 0.5)
        .create_constant_tempfile(3.5_f32);

    let mut decoder = Decoder::new(File::open(path).unwrap()).unwrap();
    assert_eq!(decoder.dimensions().unwrap(), (3, 2));
    assert_eq!(
        decoder.get_tag_f64_vec(Tag::ModelPixelScaleTag).unwrap(),
        vec![0.25, 0.5, 0.0]
    );
    assert_eq!(
        decoder.get_tag_f64_vec(Tag::ModelTiepointTag).unwrap(),
        vec![0.0, 0.0, 0.0, 10.0, 20.0, 0.0]
    );
    assert_eq!(
        decoder.get_tag_u16_vec(Tag::GeoKeyDirectoryTag).unwrap(),
        vec![1, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326]
    );
    let DecodingResult::F32(samples) = decoder.read_image().unwrap() else {
        panic!("builder fixture must decode as f32");
    };
    assert_eq!(samples, vec![3.5; 6]);
}

#[test]
fn corrupt_strip_fixture_has_one_bad_payload() {
    let tif = corrupt_strip_geotiff();
    let mut decoder = Decoder::new(File::open(tif.path()).unwrap()).unwrap();
    assert_eq!(decoder.dimensions().unwrap(), (32, 32));
    assert_eq!(decoder.strip_count().unwrap(), 4);
    assert!(decoder.read_chunk(0).is_ok());
    assert!(decoder.read_chunk(2).is_err());
}

#[test]
fn writes_tiled_and_multi_strip_layouts() {
    let crs = Crs::Geographic {
        lon: -122.45,
        lat: 37.8,
        pixel_deg: 0.001,
    };

    let tiled = NamedTempFile::new().unwrap();
    write_tiled(tiled.path(), (5, 4), (4, 3), crs, "-9999", |c, r| {
        (c + r) as f32
    });
    let mut decoder = Decoder::new(File::open(tiled.path()).unwrap()).unwrap();
    assert_eq!(decoder.dimensions().unwrap(), (5, 4));
    assert_eq!(decoder.get_chunk_type(), ChunkType::Tile);
    assert_eq!(decoder.tile_count().unwrap(), 4);
    assert_eq!(decoder.get_tag_u32(Tag::TileWidth).unwrap(), 4);
    assert_eq!(decoder.get_tag_u32(Tag::TileLength).unwrap(), 3);

    let strips = NamedTempFile::new().unwrap();
    write_geotiff(
        strips.path(),
        (5, 7),
        Layout::Strips(3),
        crs,
        "0",
        |c, r| (c + r) as u8,
    );
    let mut decoder = Decoder::new(File::open(strips.path()).unwrap()).unwrap();
    assert_eq!(decoder.dimensions().unwrap(), (5, 7));
    assert_eq!(decoder.get_chunk_type(), ChunkType::Strip);
    assert_eq!(decoder.strip_count().unwrap(), 3);
}
