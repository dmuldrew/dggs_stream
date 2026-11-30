//! Shared test fixtures for `dggs_stream` engine and adapter test suites.
//!
//! The crate is dev-dependency-only across the workspace; nothing here is part of a runtime or
//! public adapter API.

use std::fs::File;
use std::io::BufWriter;

use tempfile::NamedTempFile;
use tiff::encoder::colortype::Gray32Float;
use tiff::encoder::TiffEncoder;

/// Create a constant-value floating-point GeoTIFF at the standard SF Bay test location
/// (`-122.45, 37.80`) with `0.001` degree pixels.
///
/// The fixture carries the TIFF model pixel-scale and tiepoint tags used by the readers, but no
/// GeoKey directory; callers that exercise CRS defaults pass `EPSG:4326` explicitly.
pub fn write_test_tif(width: u32, height: u32, val: f32) -> NamedTempFile {
    write_test_tif_at(width, height, val, -122.45, 37.80, 0.001)
}

/// Create a constant-value floating-point GeoTIFF with a custom upper-left origin and square
/// pixel size.
pub fn write_test_tif_at(
    width: u32,
    height: u32,
    val: f32,
    west: f64,
    north: f64,
    pixel: f64,
) -> NamedTempFile {
    let tmp = NamedTempFile::new().unwrap();
    let file = BufWriter::new(File::create(tmp.path()).unwrap());
    let mut encoder = TiffEncoder::new(file).unwrap();
    let mut img = encoder.new_image::<Gray32Float>(width, height).unwrap();
    img.encoder()
        .write_tag(tiff::tags::Tag::Unknown(33550), &[pixel, pixel, 0.0][..])
        .unwrap();
    img.encoder()
        .write_tag(
            tiff::tags::Tag::Unknown(33922),
            &[0.0f64, 0.0f64, 0.0f64, west, north, 0.0f64][..],
        )
        .unwrap();
    let data = vec![val; (width * height) as usize];
    img.write_data(&data).unwrap();
    tmp
}

#[cfg(test)]
mod tests {
    use super::*;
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
}
