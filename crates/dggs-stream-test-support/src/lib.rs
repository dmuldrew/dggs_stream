//! Shared test fixtures for `dggs_stream` engine and adapter test suites.
//!
//! The crate is dev-dependency-only across the workspace; nothing here is part of a runtime or
//! public adapter API. The GeoTIFF fixture implementation is owned by `dggs-stream-core`'s
//! test fixtures so the publishable core source archive stays self-contained; this crate
//! reuses that module as the adapter-facing fixture API.

use std::fs::File;
use std::io::BufWriter;

use tempfile::NamedTempFile;
use tiff::encoder::colortype::Gray32Float;
use tiff::encoder::TiffEncoder;

#[path = "../../dggs-stream-core/tests/fixtures/geotiff.rs"]
pub mod geotiff;

pub use geotiff::*;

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
