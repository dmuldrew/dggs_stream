//! `kind = 'auto'`: telling measurements from class codes by the raster header.

use std::fs::File;
use std::io::BufWriter;
use std::path::Path;

use dggs_stream_core::kind::{infer_kind, KindSpec, RasterKind};
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
use tiff::encoder::{colortype, TiffEncoder};
use tiff::tags::Tag;

/// Write an 8x8 single-band GeoTIFF of `C` samples, then let `extra` add tags.
fn write<C: colortype::ColorType>(
    path: &Path,
    data: &[C::Inner],
    extra: impl FnOnce(
        &mut tiff::encoder::DirectoryEncoder<'_, BufWriter<File>, tiff::encoder::TiffKindStandard>,
    ),
) where
    [C::Inner]: tiff::encoder::TiffValue,
{
    let file = BufWriter::new(File::create(path).unwrap());
    let mut encoder = TiffEncoder::new(file).unwrap();
    let mut img = encoder.new_image::<C>(8, 8).unwrap();
    img.encoder()
        .write_tag(Tag::Unknown(33550), &[0.001f64, 0.001, 0.0][..])
        .unwrap();
    img.encoder()
        .write_tag(
            Tag::Unknown(33922),
            &[0.0f64, 0.0, 0.0, -122.45, 37.80, 0.0][..],
        )
        .unwrap();
    extra(img.encoder());
    img.write_data(data).unwrap();
}

fn infer(path: &Path) -> dggs_stream_core::error::Result<RasterKind> {
    infer_kind(&GeoTiffStreamReader::open(path).unwrap(), 1)
}

#[test]
fn float_samples_are_continuous() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dem.tif");
    write::<colortype::Gray32Float>(&path, &[12.5f32; 64], |_| {});
    assert_eq!(infer(&path).unwrap(), RasterKind::Continuous);
}

#[test]
fn a_colour_palette_marks_class_codes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("landcover.tif");
    write::<colortype::Gray8>(&path, &[11u8; 64], |enc| {
        // Overrides the BlackIsZero written by `new_image`.
        enc.write_tag(Tag::PhotometricInterpretation, 3u16).unwrap();
        enc.write_tag(Tag::ColorMap, &vec![0u16; 3 * 256][..])
            .unwrap();
    });
    assert_eq!(infer(&path).unwrap(), RasterKind::Categorical);
    // The palette index is still read as the class code.
    let kind = KindSpec::Auto
        .resolve(std::slice::from_ref(&path), 1, None)
        .unwrap();
    assert_eq!(kind, RasterKind::Categorical);
}

#[test]
fn scale_and_offset_mark_measurements() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reflectance.tif");
    let xml = "<GDALMetadata>\
        <Item name=\"SCALE\" sample=\"0\" role=\"scale\">0.0001</Item>\
        <Item name=\"OFFSET\" sample=\"0\" role=\"offset\">0</Item>\
        </GDALMetadata>";
    write::<colortype::Gray16>(&path, &[1200u16; 64], |enc| {
        enc.write_tag(Tag::Unknown(42112), xml).unwrap();
    });
    assert_eq!(infer(&path).unwrap(), RasterKind::Continuous);
}

#[test]
fn plain_integers_are_ambiguous() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ints.tif");
    write::<colortype::Gray16>(&path, &[300u16; 64], |_| {});
    let err = infer(&path).unwrap_err().to_string();
    assert!(
        err.contains("kind = 'continuous' or kind = 'categorical'"),
        "{err}"
    );
    // Fixed kinds never open the raster.
    assert_eq!(
        KindSpec::Categorical.resolve(&[], 1, None).unwrap(),
        RasterKind::Categorical
    );
}
