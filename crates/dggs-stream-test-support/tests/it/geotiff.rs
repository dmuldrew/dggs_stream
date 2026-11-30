//! Constant GeoTIFF fixture validation.

use std::fs::File;

use dggs_stream_test_support::write_test_tif_at;
use tiff::decoder::{Decoder, DecodingResult};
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
