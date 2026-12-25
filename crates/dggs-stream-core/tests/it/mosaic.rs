//! Tests multi-file raster mosaic ingestion and overlap resolution rules.
//!
//! Evaluates glob pattern expansion, GDAL VRT XML source resolution, cutline, first,
//! and average overlap handling, and multi-worker concurrent prefetched mosaic reading.

use crate::helpers;
use dggs_stream_core::aggregator::multi_horizon::{
    MultiCategoricalHorizonStreamer, MultiResolutionConfig, MultiScanHorizonStreamer,
};
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
use dggs_stream_core::raster::mosaic::{
    check_vrt_bands, glob_match, resolve_raster_sources, resolve_raster_sources_with, vrt_bands,
    MosaicReader, OverlapRule,
};
use dggs_stream_core::raster::prefetch::{PrefetchedMosaicReader, MAX_OPEN_DECODERS_PER_WORKER};
use dggs_stream_core::transfer::TransferMode;
use helpers::{create_constant_gray8_geotiff as create_test_geotiff, TestGeoTiffBuilder};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tiff::decoder::DecodingResult;
use tiff::encoder::{colortype, TiffEncoder};
use tiff::tags::Tag;

#[test]
fn test_glob_match_patterns() {
    assert!(glob_match("*.tif", "hawaii_dem.tif"));
    assert!(glob_match("data/*.tif", "data/tile_01.tif"));
    assert!(glob_match("data/*/*.tif", "data/sub/tile_01.tif"));
    assert!(glob_match("tile_??.tif", "tile_01.tif"));
    assert!(glob_match("tile_??.tif", "tile_AB.tif"));
    assert!(!glob_match("tile_??.tif", "tile_001.tif"));
    assert!(!glob_match("*.tif", "hawaii_dem.png"));
    assert!(glob_match("*", "anything"));
    assert!(glob_match("exact_match.tif", "exact_match.tif"));
    assert!(!glob_match("exact_match.tif", "other.tif"));
}

#[test]
fn test_resolve_sources_comma_separated() {
    let temp_dir = std::env::temp_dir().join("dggs_stream_test_comma");
    let _ = std::fs::create_dir_all(&temp_dir);

    let f1 = temp_dir.join("t1.tif");
    let f2 = temp_dir.join("t2.tif");
    create_test_geotiff(&f1, 10, 10, -122.45, 37.80, 0.001, 1);
    create_test_geotiff(&f2, 10, 10, -122.40, 37.80, 0.001, 2);

    let input = format!("{},{}", f1.display(), f2.display());
    let resolved = resolve_raster_sources(&input).expect("resolve comma sources");
    assert_eq!(resolved.len(), 2);
    assert_eq!(resolved[0], f1);
    assert_eq!(resolved[1], f2);

    let _ = std::fs::remove_dir_all(&temp_dir);
}

#[test]
fn test_resolve_sources_glob() {
    let temp_dir = std::env::temp_dir().join("dggs_stream_test_glob");
    let _ = std::fs::create_dir_all(&temp_dir);

    let f1 = temp_dir.join("alpha_01.tif");
    let f2 = temp_dir.join("alpha_02.tif");
    let f3 = temp_dir.join("beta_01.tif");
    create_test_geotiff(&f1, 10, 10, -122.45, 37.80, 0.001, 1);
    create_test_geotiff(&f2, 10, 10, -122.40, 37.80, 0.001, 2);
    create_test_geotiff(&f3, 10, 10, -122.35, 37.80, 0.001, 3);

    let glob_pat = format!("{}/alpha_*.tif", temp_dir.display());
    let resolved = resolve_raster_sources(&glob_pat).expect("resolve glob");
    assert_eq!(resolved.len(), 2);
    assert!(resolved
        .iter()
        .all(|p| p.to_string_lossy().contains("alpha_")));

    let _ = std::fs::remove_dir_all(&temp_dir);
}

#[test]
fn globs_and_directories_leave_subdirectories_out() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    let resolve = |path: &Path| resolve_raster_sources(path.to_str().unwrap());
    std::fs::create_dir_all(at("old/deeper")).unwrap();
    std::fs::create_dir_all(at("folder.tif")).unwrap();
    for name in [
        "b.tif",
        "a.TIFF",
        "notes.txt",
        ".hidden.tif",
        "old/a.tif",
        "old/deeper/c.tif",
    ] {
        std::fs::write(at(name), b"").unwrap();
    }

    assert_eq!(resolve(&at("?.tif")).unwrap(), [at("b.tif")]);
    assert_eq!(resolve(&at("old/*.tif")).unwrap(), [at("old/a.tif")]);
    assert_eq!(resolve(dir.path()).unwrap(), [at("a.TIFF"), at("b.tif")]);

    // A comma in its name does not make a directory a list.
    std::fs::create_dir(at("Washington, DC")).unwrap();
    std::fs::write(at("Washington, DC/dc.tif"), b"").unwrap();
    assert_eq!(
        resolve(&at("Washington, DC")).unwrap(),
        [at("Washington, DC/dc.tif")]
    );

    // Names that are not UTF-8 are read too, where the file system allows them.
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::ffi::OsStrExt;
        let latin1 = at("old").join(std::ffi::OsStr::from_bytes(b"est\xe9.tif"));
        std::fs::write(&latin1, b"").unwrap();
        assert_eq!(resolve(&at("old")).unwrap(), [at("old/a.tif"), latin1]);
    }

    // Only a subdirectory holds a match, or there is nothing to read.
    assert!(resolve(&at("c*.tif")).is_err());
    let empty = resolve(&at("folder.tif")).unwrap_err().to_string();
    assert!(empty.contains("No .tif or .tiff files"), "{empty}");
    let missing = resolve(&at("absent/*.tif")).unwrap_err().to_string();
    assert!(missing.contains("Failed to read directory"), "{missing}");
}

#[test]
fn test_resolve_sources_vrt_xml() {
    let temp_dir = std::env::temp_dir().join("dggs_stream_test_vrt");
    let _ = std::fs::create_dir_all(&temp_dir);

    let f1 = temp_dir.join("part1.tif");
    let f2 = temp_dir.join("part2.tif");
    create_test_geotiff(&f1, 10, 10, -122.45, 37.80, 0.001, 1);
    create_test_geotiff(&f2, 10, 10, -122.40, 37.80, 0.001, 2);

    let vrt_path = temp_dir.join("mosaic.vrt");
    let vrt_content = r#"<VRTDataset rasterXSize="20" rasterYSize="10">
  <VRTRasterBand dataType="Byte" band="1">
    <SimpleSource>
      <SourceFilename relativeToVRT="1">part1.tif</SourceFilename>
    </SimpleSource>
    <SimpleSource>
      <SourceFilename relativeToVRT="1">part2.tif</SourceFilename>
    </SimpleSource>
  </VRTRasterBand>
</VRTDataset>"#
        .to_string();
    let mut vrt_file = File::create(&vrt_path).expect("create vrt");
    vrt_file
        .write_all(vrt_content.as_bytes())
        .expect("write vrt");

    let resolved = resolve_raster_sources(&vrt_path.to_string_lossy()).expect("resolve vrt");
    assert_eq!(resolved.len(), 2);
    assert_eq!(resolved[0], f1);
    assert_eq!(resolved[1], f2);

    let _ = std::fs::remove_dir_all(&temp_dir);
}

#[test]
fn vrt_accepts_whole_sources_and_refuses_windows_and_band_changes() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = (dir.path().join("a.tif"), dir.path().join("b & c.tif"));
    for (path, lon) in [(&a, -122.45), (&b, -122.44)] {
        TestGeoTiffBuilder::new(10, 10)
            .origin(lon, 37.80)
            .pixel_size(0.001)
            .gdal_nodata("0")
            .write_gray8_constant(path, 1)
            .unwrap();
    }
    let source = |file: &str, band: &str, size: &str, src: [f64; 4], dst: [f64; 4]| {
        format!(
            r#"<ComplexSource>
<SourceFilename relativeToVRT="1">{file}</SourceFilename><SourceBand>{band}</SourceBand>{size}
<SrcRect xOff="{}" yOff="{}" xSize="{}" ySize="{}" />
<DstRect xOff="{}" yOff="{}" xSize="{}" ySize="{}" /><NODATA>0</NODATA></ComplexSource>"#,
            src[0], src[1], src[2], src[3], dst[0], dst[1], dst[2], dst[3]
        )
    };
    let resolve = |bands: &[String]| {
        let bands: String = bands
            .iter()
            .enumerate()
            .map(|(i, sources)| {
                format!(
                    r#"<VRTRasterBand band="{}">{sources}</VRTRasterBand>"#,
                    i + 1
                )
            })
            .collect();
        let path = dir.path().join("m.vrt");
        let xml = format!(r#"<VRTDataset rasterXSize="20" rasterYSize="10">{bands}</VRTDataset>"#);
        std::fs::write(&path, xml).unwrap();
        resolve_raster_sources(path.to_str().unwrap())
    };
    let size = r#"<SourceProperties RasterXSize="10" RasterYSize="10" />"#;
    let whole = [0.0, 0.0, 10.0, 10.0];
    let east = [10.0, 0.0, 10.0, 10.0];
    let mosaic = |band: &str, size: &str| {
        source("a.tif", band, size, whole, whole)
            + &source("b &amp; c.tif", band, size, whole, east)
    };

    // As gdalbuildvrt writes a mosaic: each file once, however many bands list it. The size
    // is read from the file when the VRT does not give it.
    let both = vec![a.clone(), b.clone()];
    assert_eq!(resolve(&[mosaic("1", size)]).unwrap(), both);
    assert_eq!(resolve(&[mosaic("1", "")]).unwrap(), both);
    assert_eq!(
        resolve(&[mosaic("1", size), mosaic("2", size)]).unwrap(),
        both
    );
    // A source at another resolution, reaching past the rounded size of the mosaic.
    let coarse = source("a.tif", "1", size, whole, [0.0, 0.0, 20.4, 10.4]);
    assert_eq!(
        resolve(&[coarse]).unwrap().as_slice(),
        std::slice::from_ref(&a)
    );
    // GDAL trims the source instead when it writes the window.
    let trimmed = source(
        "a.tif",
        "1",
        size,
        [0.0, 0.0, 9.8, 9.6],
        [0.0, 0.0, 20.0, 10.0],
    );
    assert_eq!(resolve(&[trimmed]).unwrap(), [a]);

    let one = |band: &str, size: &str, src, dst| source("a.tif", band, size, src, dst);
    for (bands, reason) in [
        (vec![one("1", size, [5.0, 0.0, 5.0, 10.0], whole)], "window"),
        (vec![one("1", "", [0.0, 0.0, 10.0, 6.0], whole)], "window"),
        // Trimmed by more than the rounding, or away from the end of the mosaic.
        (
            vec![one(
                "1",
                size,
                [0.0, 0.0, 10.0, 9.4],
                [0.0, 0.0, 20.0, 10.0],
            )],
            "window",
        ),
        (vec![one("1", size, [0.0, 0.0, 9.6, 10.0], whole)], "window"),
        (
            vec![one("1", size, whole, [15.0, 0.0, 10.0, 10.0])],
            "cut off",
        ),
        // One column off either side.
        (
            vec![one("1", size, whole, [-1.0, 0.0, 10.0, 10.0])],
            "cut off",
        ),
        (
            vec![one("1", size, whole, [11.0, 0.0, 10.0, 10.0])],
            "cut off",
        ),
        (vec![one("2", size, whole, whole)], "band 1 reads band 2"),
        (vec![one("mask,1", size, whole, whole)], "mask,1"),
        // gdalbuildvrt -separate
        (
            vec![
                one("1", size, whole, whole),
                source("b &amp; c.tif", "1", size, whole, whole),
            ],
            "band 2 reads band 1",
        ),
        (
            vec![mosaic("1", size), one("2", size, whole, whole)],
            "different files",
        ),
    ] {
        let error = resolve(&bands).unwrap_err().to_string();
        assert!(error.contains(reason) && error.contains("m.vrt"), "{error}");
    }
}

/// As GDAL 3.8 writes them.
const WGS84_WKT: &str = r#"GEOGCS["WGS 84",DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563,AUTHORITY["EPSG","7030"]],AUTHORITY["EPSG","6326"]],PRIMEM["Greenwich",0,AUTHORITY["EPSG","8901"]],UNIT["degree",0.0174532925199433,AUTHORITY["EPSG","9122"]],AXIS["Latitude",NORTH],AXIS["Longitude",EAST],AUTHORITY["EPSG","4326"]]"#;
const UTM_WKT: &str = r#"PROJCS["unknown",GEOGCS["WGS 84",DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563,AUTHORITY["EPSG","7030"]],AUTHORITY["EPSG","6326"]],PRIMEM["Greenwich",0],UNIT["degree",0.0174532925199433,AUTHORITY["EPSG","9122"]],AUTHORITY["EPSG","4326"]],PROJECTION["Transverse_Mercator"],PARAMETER["latitude_of_origin",0],PARAMETER["central_meridian",-123],PARAMETER["scale_factor",0.9996],PARAMETER["false_easting",500000],PARAMETER["false_northing",0],UNIT["metre",1,AUTHORITY["EPSG","9001"]],AXIS["Easting",EAST],AXIS["Northing",NORTH]]"#;

/// Resolve a VRT of 10x10 pixel files, with `srs`, one band with `attributes` and `settings`,
/// and one source of type `kind` with extra `elements` per file.
fn resolve_vrt(
    dir: &Path,
    srs: &str,
    (attributes, settings): (&str, &str),
    sources: &[(&str, &str, &str)],
) -> Result<Vec<PathBuf>, String> {
    let sources: String = sources
        .iter()
        .map(|(kind, file, elements)| {
            format!(
                r#"<{kind}><SourceFilename relativeToVRT="1">{file}</SourceFilename>
<SourceBand>1</SourceBand>{elements}</{kind}>"#
            )
        })
        .collect();
    let path = dir.join("m.vrt");
    let srs = srs.replace('"', "&quot;");
    let xml = format!(
        r#"<VRTDataset rasterXSize="20" rasterYSize="10"><SRS dataAxisToSRSAxisMapping="2,1">{srs}</SRS>
<VRTRasterBand band="1" {attributes}>{settings}{sources}</VRTRasterBand></VRTDataset>"#
    );
    std::fs::write(&path, xml).unwrap();
    resolve_raster_sources(path.to_str().unwrap()).map_err(|e| e.to_string())
}

/// Assert that a VRT is refused with an error that has the VRT, `file` and `reason`.
fn assert_refused(result: Result<Vec<PathBuf>, String>, file: &str, reason: &str) {
    let error = result.expect_err(reason);
    for part in ["Unsupported VRT", "m.vrt", file, reason, "gdal_translate"] {
        assert!(error.contains(part), "no {part:?} in: {error}");
    }
}

#[test]
fn vrt_scaling_and_pixel_functions_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    TestGeoTiffBuilder::new(10, 10)
        .write_gray8_constant(dir.join("a.tif"), 1)
        .unwrap();
    let plain = ("", "");

    // Settings that leave the values as they are.
    let identity = "<ScaleOffset>0</ScaleOffset><ScaleRatio>1.0</ScaleRatio>";
    for (settings, elements) in [
        ("", identity),
        ("<Offset>0</Offset><Scale>1</Scale>", ""),
        (
            "<ColorInterp>Gray</ColorInterp>",
            "<UseMaskBand>true</UseMaskBand>",
        ),
    ] {
        let sources = [("ComplexSource", "a.tif", elements)];
        resolve_vrt(dir, "", ("", settings), &sources).unwrap();
    }

    for elements in [
        "<ScaleOffset>5</ScaleOffset><ScaleRatio>1</ScaleRatio>",
        "<ScaleOffset>0</ScaleOffset><ScaleRatio>2</ScaleRatio>",
        "<Exponent>2</Exponent><SrcMin>0</SrcMin><SrcMax>10</SrcMax>",
        "<LUT>0:0,10:20</LUT>",
        "<ColorTableComponent>1</ColorTableComponent>",
    ] {
        let sources = [("ComplexSource", "a.tif", elements)];
        assert_refused(resolve_vrt(dir, "", plain, &sources), "a.tif", "scaling");
    }
    let sources = [("KernelFilteredSource", "a.tif", "")];
    assert_refused(
        resolve_vrt(dir, "", plain, &sources),
        "a.tif",
        "KernelFilteredSource",
    );

    let sources = [("SimpleSource", "a.tif", "")];
    for settings in [
        "<Scale>2</Scale>",
        "<Offset>-1</Offset>",
        "<Scale>x</Scale>",
    ] {
        assert_refused(
            resolve_vrt(dir, "", ("", settings), &sources),
            "a.tif",
            "has scale",
        );
    }
    let derived = r#"subClass="VRTDerivedRasterBand""#;
    let function = "<PixelFunctionType>sqrt</PixelFunctionType>";
    for band in [(derived, function), (derived, ""), ("", function)] {
        assert_refused(
            resolve_vrt(dir, "", band, &sources),
            "band 1",
            "pixel function",
        );
    }
}

#[test]
fn vrt_scale_and_offset_of_its_files_are_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let file = File::create(dir.join("a.tif")).unwrap();
    let mut encoder = TiffEncoder::new(BufWriter::new(file)).unwrap();
    let mut image = encoder.new_image::<colortype::Gray8>(10, 10).unwrap();
    let tags = image.encoder();
    tags.write_tag(Tag::ModelPixelScaleTag, &[0.001, 0.001, 0.0][..])
        .unwrap();
    tags.write_tag(
        Tag::ModelTiepointTag,
        &[0.0, 0.0, 0.0, -122.45, 37.8, 0.0][..],
    )
    .unwrap();
    tags.write_tag(
        Tag::Unknown(42112),
        r#"<GDALMetadata><Item name="OFFSET" sample="0" role="offset">5</Item><Item name="SCALE" sample="0" role="scale">0.1</Item></GDALMetadata>"#,
    )
    .unwrap();
    image.write_data(&[1u8; 100]).unwrap();
    drop(encoder);

    let sources = [("SimpleSource", "a.tif", "")];
    let resolve = |settings: &str| resolve_vrt(dir, "", ("", settings), &sources);
    for settings in [
        "<Offset>5</Offset><Scale>0.1</Scale>",
        "<Offset>5</Offset><Scale>1.00000000000000E-01</Scale>",
        "",
    ] {
        resolve(settings).unwrap();
    }
    for settings in ["<Offset>5</Offset><Scale>0.2</Scale>", "<Scale>0.1</Scale>"] {
        assert_refused(resolve(settings), "a.tif", "scale 0.1 and offset 5");
    }
}

#[test]
fn quoted_sources_are_literal() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let names = ["a,b.tif", "c.tif", "d?.tif", "de.tif", "f\"g.tif", "h.tif "];
    // Windows does not allow all of these in a file name.
    let names = if cfg!(windows) {
        &names[..2]
    } else {
        &names[..]
    };
    for name in names {
        TestGeoTiffBuilder::new(4, 4)
            .write_gray8_constant(dir.join(name), 1)
            .unwrap();
    }
    let at = |name: &str| dir.join(name).to_str().unwrap().to_string();
    let quote = |name: &str| format!("\"{}\"", at(name).replace('"', "\"\""));
    let resolve = |input: &str| -> Vec<String> {
        resolve_raster_sources(input)
            .unwrap_or_else(|e| panic!("{input}: {e}"))
            .iter()
            .map(|p| p.to_str().unwrap().to_string())
            .collect()
    };
    for name in names {
        assert_eq!(resolve(&quote(name)), [at(name)]);
        assert_eq!(resolve(&format!(" {} ", quote(name))), [at(name)]);
        let list = format!("{} , {},", at("c.tif"), quote(name));
        assert_eq!(resolve(&list), [at("c.tif"), at(name)]);
        let list = format!("{},{}", quote(name), at("c.tif"));
        assert_eq!(resolve(&list), [at(name), at("c.tif")]);
    }
    // An existing local file needs no quotes.
    assert_eq!(resolve(&at("a,b.tif")), [at("a,b.tif")]);

    let (comma, space) = ("s3://bucket/east,west.tif", "s3://bucket/a.tif ");
    assert_eq!(resolve(&format!("\"{comma}\"")), [comma]);
    assert_eq!(resolve(&format!("\"{space}\"")), [space]);
    assert_eq!(
        resolve(&format!("\"{comma}\", s3://bucket/b.tif , \"{space}\"")),
        [comma, "s3://bucket/b.tif", space]
    );
    assert_eq!(resolve("s3://b/east,s3://b/west.tif ").len(), 2);

    for (input, reason) in [
        ("\"s3://bucket/a.tif", "closing double quote"),
        ("s3://b/a.tif,\"s3://b/c.tif", "closing double quote"),
        ("\"s3://b/a.tif\"x,s3://b/c.tif", "Expected a comma"),
        ("\"no/such,file.tif\"", "does not exist"),
        (" , ", "does not exist"),
    ] {
        let error = resolve_raster_sources(input).unwrap_err().to_string();
        assert!(error.contains(reason), "{input}: {error}");
    }

    // A quoted VRT is still a VRT, for its files and for its bands.
    let vrt = dir.join("x,y.vrt");
    std::fs::write(
        &vrt,
        r#"<VRTDataset><VRTRasterBand band="1"><SimpleSource><SourceFilename relativeToVRT="1">c.tif</SourceFilename><SourceBand>1</SourceBand></SimpleSource></VRTRasterBand></VRTDataset>"#,
    )
    .unwrap();
    assert_eq!(resolve(&quote("x,y.vrt")), [at("c.tif")]);
    assert_eq!(vrt_bands(&quote("x,y.vrt")).unwrap(), Some(vec![1]));
}

#[test]
fn vrt_nodata_must_be_that_of_its_files() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let builder = |nodata: Option<&str>| TestGeoTiffBuilder {
        gdal_nodata: nodata.map(String::from),
        ..TestGeoTiffBuilder::new(10, 10)
    };
    for (name, nodata) in [
        ("zero.tif", Some("0")),
        ("max.tif", Some("255")),
        ("none.tif", None),
    ] {
        builder(nodata)
            .write_gray8_constant(dir.join(name), 7)
            .unwrap();
    }
    for (name, nodata) in [
        ("lowest.tif", Some("-3.4028234663852886e+38")),
        ("nan.tif", Some("nan")),
        ("minus.tif", Some("-9999")),
        ("tenth.tif", Some("0.1")),
        ("float.tif", None),
    ] {
        builder(nodata)
            .write_f32_constant(dir.join(name), 7.0)
            .unwrap();
    }
    builder(Some("0.1"))
        .write_constant(dir.join("double.tif"), 7.0f64)
        .unwrap();
    let band = |nodata: &str| format!("<NoDataValue>{nodata}</NoDataValue>");
    let own = |nodata: &str| format!("<NODATA>{nodata}</NODATA>");
    let resolve = |nodata: &str, sources: &[(&str, &str)]| {
        let settings = if nodata.is_empty() {
            String::new()
        } else {
            band(nodata)
        };
        let elements: Vec<String> = sources
            .iter()
            .map(|(_, nodata)| {
                if nodata.is_empty() {
                    String::new()
                } else {
                    own(nodata)
                }
            })
            .collect();
        let sources: Vec<_> = sources
            .iter()
            .zip(&elements)
            .map(|((file, _), elements)| ("ComplexSource", *file, elements.as_str()))
            .collect();
        resolve_vrt(dir, "", ("", &settings), &sources)
    };

    for (nodata, sources) in [
        // As gdalbuildvrt and gdal_translate write them.
        ("0", vec![("zero.tif", "0")]),
        ("0", vec![("zero.tif", "")]),
        ("", vec![("none.tif", ""), ("zero.tif", "0")]),
        // Equal once stored in a pixel, or never found in one.
        ("-3.40282346638529E+38", vec![("lowest.tif", "")]),
        ("0.10000000149011612", vec![("tenth.tif", "0.1")]),
        ("nan", vec![("nan.tif", "nan"), ("float.tif", "")]),
        ("-9999", vec![("none.tif", "")]),
        // The second file cannot hold the value of the first.
        ("-9999", vec![("minus.tif", "-9999"), ("max.tif", "255")]),
        ("nan", vec![("nan.tif", "nan"), ("tenth.tif", "0.1")]),
    ] {
        let resolved = resolve(nodata, &sources).unwrap();
        assert_eq!(resolved.len(), sources.len());
    }

    for (nodata, sources, file) in [
        // gdal_translate -a_nodata
        ("7", vec![("zero.tif", "")], "zero.tif"),
        ("7", vec![("none.tif", "")], "none.tif"),
        // gdalbuildvrt -srcnodata and -vrtnodata
        ("7", vec![("zero.tif", "7")], "zero.tif"),
        ("", vec![("zero.tif", "7")], "zero.tif"),
        ("5", vec![("zero.tif", "0"), ("max.tif", "255")], "zero.tif"),
        // The VRT also masks the zeros of the second file, whether or not that has a value of
        // its own. gdalbuildvrt writes these for files with different NoData values.
        ("0", vec![("zero.tif", "0"), ("max.tif", "255")], "max.tif"),
        (
            "255",
            vec![("max.tif", "255"), ("zero.tif", "0")],
            "zero.tif",
        ),
        (
            "-9999",
            vec![("minus.tif", "-9999"), ("tenth.tif", "0.1")],
            "tenth.tif",
        ),
        ("0", vec![("zero.tif", "0"), ("none.tif", "")], "none.tif"),
        ("-9999", vec![("lowest.tif", "")], "lowest.tif"),
        ("none", vec![("zero.tif", "")], "zero.tif"),
        // The same 32-bit float, but not the same 64-bit one.
        ("0.100000001", vec![("double.tif", "")], "double.tif"),
        // gdalbuildvrt -srcnodata None -vrtnodata None
        ("", vec![("zero.tif", "")], "zero.tif"),
    ] {
        assert_refused(resolve(nodata, &sources), file, "NoData value");
    }
}

#[test]
fn vrt_crs_must_be_that_of_its_files() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let utm = TestGeoTiffBuilder::new(10, 10)
        .origin(550_000.0, 4_180_000.0)
        .pixel_size(30.0);
    TestGeoTiffBuilder::new(10, 10)
        .write_gray8_constant(dir.join("wgs84.tif"), 1)
        .unwrap();
    TestGeoTiffBuilder::new(10, 10)
        .with_geokeys(false)
        .write_gray8_constant(dir.join("no_crs.tif"), 1)
        .unwrap();
    // The builder writes geographic keys only.
    let utm_keys: [u16; 12] = [1, 1, 0, 2, 1024, 0, 1, 1, 3072, 0, 1, 32610];
    write_gray8_with_geokeys(&dir.join("utm.tif"), &utm, &utm_keys);
    let resolve = |srs: &str, files: &[&str]| {
        let sources: Vec<_> = files.iter().map(|f| ("SimpleSource", *f, "")).collect();
        resolve_vrt(dir, srs, ("", ""), &sources)
    };

    for (srs, file) in [
        ("", "wgs84.tif"),
        (WGS84_WKT, "wgs84.tif"),
        ("EPSG:4326", "wgs84.tif"),
        ("EPSG:32610", "utm.tif"),
        // The same CRS without its code.
        (UTM_WKT, "utm.tif"),
        ("+proj=utm +zone=10 +datum=WGS84 +units=m", "utm.tif"),
        // A scan of this file asks for the CRS.
        (WGS84_WKT, "no_crs.tif"),
    ] {
        resolve(srs, &[file]).unwrap_or_else(|e| panic!("{srs}: {e}"));
    }

    for (srs, files, reason) in [
        // gdal_translate -a_srs
        ("EPSG:3857", vec!["wgs84.tif"], "(EPSG:3857) is not that of"),
        ("EPSG:32611", vec!["utm.tif"], "(EPSG:32610)"),
        (WGS84_WKT, vec!["wgs84.tif", "utm.tif"], "(EPSG:32610)"),
        (r#"LOCAL_CS["x"]"#, vec!["wgs84.tif"], "could not be read"),
    ] {
        assert_refused(resolve(srs, &files), files[files.len() - 1], reason);
    }
}

#[test]
fn vrt_headers_are_read_through_the_file_system_of_the_scan() {
    let dir = tempfile::tempdir().unwrap();
    let local = dir.path().join("a.tif");
    create_test_geotiff(&local, 10, 10, -122.45, 37.80, 0.001, 1);
    // Nothing listens on port 1, so only the factory can read this file.
    let url = "http://127.0.0.1:1/private/a.tif";
    let (factory, opened) =
        super::ntv2_grid_shifts::served_files(vec![(url.into(), std::fs::read(&local).unwrap())]);
    let vrt = dir.path().join("m.vrt");
    let resolve = |srs: &str| {
        let xml = format!(
            r#"<VRTDataset rasterXSize="10" rasterYSize="10"><SRS>{srs}</SRS><VRTRasterBand band="1">
<SimpleSource><SourceFilename relativeToVRT="0">{url}</SourceFilename></SimpleSource>
</VRTRasterBand></VRTDataset>"#
        );
        std::fs::write(&vrt, xml).unwrap();
        resolve_raster_sources_with(vrt.to_str().unwrap(), Some(&factory))
    };
    assert_eq!(resolve("EPSG:4326").unwrap(), [PathBuf::from(url)]);
    assert_eq!(*opened.lock().unwrap(), [url]);
    let error = resolve("EPSG:3857").unwrap_err().to_string();
    assert!(
        error.contains(url) && error.contains("EPSG:3857"),
        "{error}"
    );
}

fn write_gray8_with_geokeys(path: &Path, raster: &TestGeoTiffBuilder, geokeys: &[u16]) {
    let mut encoder = TiffEncoder::new(BufWriter::new(File::create(path).unwrap())).unwrap();
    let (width, height) = (raster.width, raster.height);
    let mut image = encoder
        .new_image::<colortype::Gray8>(width, height)
        .unwrap();
    let tiepoint = [0.0, 0.0, 0.0, raster.origin_lon, raster.origin_lat, 0.0];
    let scale = [raster.pixel_size_x, raster.pixel_size_y, 0.0];
    let tags = image.encoder();
    tags.write_tag(Tag::ModelTiepointTag, &tiepoint[..])
        .unwrap();
    tags.write_tag(Tag::ModelPixelScaleTag, &scale[..]).unwrap();
    tags.write_tag(Tag::Unknown(34735), geokeys).unwrap();
    image
        .write_data(&vec![1u8; (width * height) as usize])
        .unwrap();
}

/// Whether a VRT moves its files (`gdal_translate -a_ullr`) or stores them as a type that
/// changes values (`-ot`).
#[test]
fn vrt_moving_files_or_narrowing_values_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let grid = TestGeoTiffBuilder::new(10, 10)
        .origin(10.0, 50.0)
        .pixel_size(0.01);
    let east = TestGeoTiffBuilder::new(10, 10)
        .origin(10.1, 50.0)
        .pixel_size(0.01);
    let file = |name: &str| dir.path().join(name);
    grid.write_constant(file("u16.tif"), 1u16).unwrap();
    east.write_constant(file("east.tif"), 1u16).unwrap();
    grid.write_constant(file("f32.tif"), 1f32).unwrap();
    grid.write_constant(file("f64.tif"), 1f64).unwrap();
    let path = file("m.vrt");
    // Sources as `(file, xOff, xSize)`.
    let resolve = |size: (u32, u32), transform: &str, kind: &str, sources: &[(&str, f64, f64)]| {
        let (width, height) = size;
        let sources: String = sources
            .iter()
            .map(|(file, x, w)| {
                format!(
                    r#"<SimpleSource><SourceFilename relativeToVRT="1">{file}</SourceFilename><SourceBand>1</SourceBand>
<DstRect xOff="{x}" yOff="0" xSize="{w}" ySize="{height}"/></SimpleSource>"#
                )
            })
            .collect();
        let xml = format!(
            r#"<VRTDataset rasterXSize="{width}" rasterYSize="{height}"><GeoTransform>{transform}</GeoTransform>
<VRTRasterBand dataType="{kind}" band="1">{sources}</VRTRasterBand></VRTDataset>"#
        );
        std::fs::write(&path, xml).unwrap();
        resolve_raster_sources(path.to_str().unwrap())
    };
    let here = "10, 0.01, 0, 50, 0, -0.01";
    let one = [("u16.tif", 0.0, 10.0)];

    let two = [("u16.tif", 0.0, 10.0), ("east.tif", 10.0, 10.0)];
    assert_eq!(resolve((20, 10), here, "UInt16", &two).unwrap().len(), 2);
    // Other resolutions, with offsets that are not whole pixels or rounded to some.
    let coarse = "10, 0.04, 0, 50, 0, -0.04";
    let exact = [("u16.tif", 0.0, 2.5), ("east.tif", 2.5, 2.5)];
    resolve((5, 3), coarse, "UInt16", &exact[..1]).unwrap();
    let height = "10, 0.04, 0, 50, 0, -0.05";
    resolve((5, 2), height, "UInt16", &exact).unwrap();
    let rounded = [("u16.tif", 0.0, 3.0), ("east.tif", 3.0, 2.0)];
    resolve((5, 2), height, "UInt16", &rounded).unwrap();
    for transform in [
        "20, 0.01, 0, 50, 0, -0.01",
        "10, 0.01, 0, 49, 0, -0.01",
        "10, 0.02, 0, 50, 0, -0.01",
        "10, 0.01, 0, 49.9, 0, 0.01",
        "10.01, 0.01, 0, 50, 0, -0.01",
    ] {
        let error = resolve((10, 10), transform, "UInt16", &one).unwrap_err();
        assert!(error.to_string().contains("elsewhere"), "{error}");
    }
    let swapped = [("u16.tif", 10.0, 10.0), ("east.tif", 0.0, 10.0)];
    let error = resolve((20, 10), here, "UInt16", &swapped).unwrap_err();
    assert!(error.to_string().contains("elsewhere"), "{error}");

    for (file, kind, holds) in [
        ("u16.tif", "Int32", true),
        ("u16.tif", "Float32", true),
        ("u16.tif", "Byte", false),
        ("u16.tif", "Int16", false),
        ("f32.tif", "Float64", true),
        ("f32.tif", "Int32", false),
        ("f64.tif", "Float64", true),
        ("f64.tif", "Float32", false),
    ] {
        match resolve((10, 10), here, kind, &[(file, 0.0, 10.0)]) {
            Ok(_) => assert!(holds, "{file} as {kind}"),
            Err(e) => assert!(!holds && e.to_string().contains(kind), "{file}: {e}"),
        }
    }
}

/// The files behind a VRT are read by their own band numbers, so a band that the VRT leaves
/// out must be refused rather than read from the file.
#[test]
fn bands_a_vrt_leaves_out_are_refused() {
    use dggs_stream_core::parquet::{ParquetExportConfig, ParquetWriter};
    use dggs_stream_core::pmtiles::PmtilesTiler;
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/multiband-rgb.tif"
    );
    let dir = tempfile::tempdir().unwrap();
    let vrt = dir.path().join("one.vrt");
    let xml = format!(
        r#"<VRTDataset><VRTRasterBand band="1"><NoDataValue>255</NoDataValue><SimpleSource><SourceFilename>{fixture}</SourceFilename><SourceBand>1</SourceBand></SimpleSource></VRTRasterBand></VRTDataset>"#
    );
    std::fs::write(&vrt, xml).unwrap();
    let input = vrt.to_str().unwrap();
    assert_eq!(vrt_bands(input).unwrap(), Some(vec![1]));
    assert_eq!(vrt_bands(fixture).unwrap(), None);
    check_vrt_bands(input, &[1]).unwrap();
    check_vrt_bands(fixture, &[3]).unwrap();

    let out = dir.path().join("out");
    let export = |band: usize, pmtiles: bool, is_categorical: bool| {
        let mut config = MultiResolutionConfig::new(vec![8]);
        config.band = band;
        let parquet = ParquetExportConfig {
            is_categorical,
            ..Default::default()
        };
        match (pmtiles, is_categorical) {
            (false, _) => {
                ParquetWriter::process_raster_source_to_parquet(input, &out, config, parquet)
            }
            (true, false) => PmtilesTiler::process_raster_source_to_pmtiles(input, &out, config),
            (true, true) => {
                PmtilesTiler::process_categorical_source_to_pmtiles(input, &out, config)
            }
        }
    };
    for (pmtiles, categorical) in [(false, false), (false, true), (true, false), (true, true)] {
        export(1, pmtiles, categorical).unwrap();
        let error = export(2, pmtiles, categorical).unwrap_err().to_string();
        assert!(error.contains("no band 2: its bands are [1]"), "{error}");
    }
}

#[test]
fn unknown_overlap_rules_are_errors() {
    assert_eq!(OverlapRule::parse(" Painter ").unwrap(), OverlapRule::First);
    assert_eq!(OverlapRule::parse("mean").unwrap(), OverlapRule::Average);
    let error = OverlapRule::parse("avrage").unwrap_err().to_string();
    assert!(
        error.contains("'avrage': expected one of cutline, first, average"),
        "{error}"
    );
}

#[test]
fn test_mosaic_adjacent_tiles_conservation() {
    let temp_dir = std::env::temp_dir().join("dggs_stream_test_adjacent");
    let _ = std::fs::create_dir_all(&temp_dir);

    // Two adjacent 50x50 tiles:
    // Tile 1: [-122.45, 37.85] to [-122.40, 37.80] (dx = 0.001)
    // Tile 2: [-122.40, 37.85] to [-122.35, 37.80] (dx = 0.001)
    let f1 = temp_dir.join("tile_west.tif");
    let f2 = temp_dir.join("tile_east.tif");
    create_test_geotiff(&f1, 50, 50, -122.45, 37.85, 0.001, 42);
    create_test_geotiff(&f2, 50, 50, -122.40, 37.85, 0.001, 42);

    let paths = vec![f1, f2];
    let mosaic = Arc::new(
        MosaicReader::open(&paths, None, None, OverlapRule::Cutline).expect("open mosaic"),
    );

    let config = MultiResolutionConfig::new(vec![8, 9]).with_transfer(TransferMode::AssignCenters);
    let mut streamer =
        MultiScanHorizonStreamer::new_mosaic(mosaic, &config).expect("init streamer");

    let records = streamer.fetch_next_batch(100_000).unwrap();
    assert!(!records.is_empty(), "Should produce records from mosaic");

    // All pixels are 42, so mean must be 42 across all hexagons
    for r in &records {
        assert!((r.accumulator.mean() - 42.0).abs() < 1e-6);
    }

    let total_pixels_res8: f64 = records
        .iter()
        .filter(|r| r.resolution == 8)
        .map(|r| r.accumulator.count)
        .sum();
    // 50*50 + 50*50 = 5000 total pixels
    assert_eq!(total_pixels_res8 as u64, 5000);

    let _ = std::fs::remove_dir_all(&temp_dir);
}

#[test]
fn projected_same_crs_source_bounds_prune_disjoint_overlap_candidates() {
    let temp_dir = tempfile::tempdir().unwrap();
    let write_tile = |path: &Path, x: f64| {
        TestGeoTiffBuilder::new(64, 64)
            .origin(x, 6_600_000.0)
            .pixel_size(1_000.0)
            .epsg(2154)
            .write_fn(path, |_, _| 1u8)
            .unwrap();
    };
    let first = temp_dir.path().join("first.tif");
    let disjoint = temp_dir.path().join("disjoint.tif");
    let overlapping = temp_dir.path().join("overlapping.tif");
    write_tile(&first, 700_000.0);
    write_tile(&disjoint, 800_000.0);
    write_tile(&overlapping, 750_000.0);

    let disjoint_mosaic =
        MosaicReader::open(&[first.clone(), disjoint], None, None, OverlapRule::First).unwrap();
    assert!(
        disjoint_mosaic.chunk_refs.iter().all(|c| !c.has_overlap),
        "disjoint Lambert-93 tiles must not pay ownership checks"
    );

    let overlapping_mosaic =
        MosaicReader::open(&[first, overlapping], None, None, OverlapRule::First).unwrap();
    assert!(
        overlapping_mosaic.chunk_refs.iter().any(|c| c.has_overlap),
        "intersecting source footprints must remain overlap candidates"
    );
}

#[test]
fn cylindrical_datum_shift_period_preserves_branch_overlap() {
    const CRS: &str =
        "+proj=eqc +ellps=intl +towgs84=1000,2000,3000,30,20,10,100 +units=m +no_defs";
    const A: f64 = 6_378_388.0;
    let circumference = 2.0 * std::f64::consts::PI * A;
    let pixel = 10_000.0;
    let branch_origin = circumference * 355.0 / 360.0;

    let dir = tempfile::tempdir().unwrap();
    let greenwich = dir.path().join("greenwich.tif");
    let branch = dir.path().join("branch.tif");
    for (path, x) in [(&greenwich, 0.0), (&branch, branch_origin)] {
        TestGeoTiffBuilder::new(64, 64)
            .origin(x, 0.0)
            .pixel_size(pixel)
            .write_constant(path, 1.0f32)
            .unwrap();
    }

    // The tile starting at +355 degrees of longitude overlaps the Greenwich
    // tile after wrapping through +360. Datum-shift nonlinearity must not
    // hide that shared longitude period or reject the candidate.
    for paths in [
        vec![greenwich.clone(), branch.clone()],
        vec![branch.clone(), greenwich.clone()],
    ] {
        let mosaic = MosaicReader::open(&paths, None, Some(CRS), OverlapRule::First).unwrap();
        assert!(
            mosaic.chunk_refs.iter().any(|c| c.has_overlap),
            "wrapped cylindrical branches must remain overlap candidates"
        );

        let mosaic = Arc::new(mosaic);
        let mut config =
            MultiResolutionConfig::new(vec![9]).with_transfer(TransferMode::AssignCenters);
        config.overlap_rule = OverlapRule::First;
        let count = total_count(MultiScanHorizonStreamer::new_mosaic(mosaic, &config).unwrap());
        assert!(
            (64.0 * 64.0) < count && count < (64.0 * 64.0 * 2.0),
            "branch overlap must neither drop a tile nor count overlap twice (count={count})"
        );
    }
}

#[test]
fn test_mosaic_overlap_cutline_vs_first_vs_average() {
    let temp_dir = std::env::temp_dir().join("dggs_stream_test_overlap");
    let _ = std::fs::create_dir_all(&temp_dir);

    // Two 40x40 tiles overlapping horizontally:
    // Tile 1: origin [-122.45, 37.85], pixel_size 0.001 -> bounds [-122.45, -122.41]
    // Tile 2: origin [-122.43, 37.85], pixel_size 0.001 -> bounds [-122.43, -122.39]
    // Overlap zone is [-122.43, -122.41] (20 pixels wide)
    let f1 = temp_dir.join("ov_west.tif");
    let f2 = temp_dir.join("ov_east.tif");
    create_test_geotiff(&f1, 40, 40, -122.45, 37.85, 0.001, 10);
    create_test_geotiff(&f2, 40, 40, -122.43, 37.85, 0.001, 20);

    let paths = vec![f1, f2];

    // 1. Cutline (Voronoi bisector)
    {
        let mosaic = Arc::new(
            MosaicReader::open(&paths, None, None, OverlapRule::Cutline).expect("open cutline"),
        );
        let mut config = MultiResolutionConfig::new(vec![9]);
        config.overlap_rule = OverlapRule::Cutline;
        let mut streamer =
            MultiScanHorizonStreamer::new_mosaic(mosaic, &config).expect("init cutline");
        let records = streamer.fetch_next_batch(100_000).unwrap();

        let total_pixels: f64 = records.iter().map(|r| r.accumulator.count).sum();
        // Combined span: [-122.45, -122.39] = 60 pixels wide by 40 tall = 2400 unique ground pixels
        assert_eq!(
            total_pixels as u64, 2400,
            "Cutline must not double-count pixels"
        );
    }

    // 2. First (Painter's algorithm: Tile 1 takes precedence in overlap)
    {
        let mosaic = Arc::new(
            MosaicReader::open(&paths, None, None, OverlapRule::First).expect("open first"),
        );
        let mut config = MultiResolutionConfig::new(vec![9]);
        config.overlap_rule = OverlapRule::First;
        let mut streamer =
            MultiScanHorizonStreamer::new_mosaic(mosaic, &config).expect("init first");
        let records = streamer.fetch_next_batch(100_000).unwrap();

        let total_pixels: f64 = records.iter().map(|r| r.accumulator.count).sum();
        assert_eq!(
            total_pixels as u64, 2400,
            "First must not double-count pixels"
        );
    }

    // 3. Average (Accumulate all overlapping observations)
    {
        let mosaic = Arc::new(
            MosaicReader::open(&paths, None, None, OverlapRule::Average).expect("open avg"),
        );
        let mut config = MultiResolutionConfig::new(vec![9]);
        config.overlap_rule = OverlapRule::Average;
        let mut streamer = MultiScanHorizonStreamer::new_mosaic(mosaic, &config).expect("init avg");
        let records = streamer.fetch_next_batch(100_000).unwrap();

        let total_pixels: f64 = records.iter().map(|r| r.accumulator.count).sum();
        // 40*40 + 40*40 = 3200 accumulated observations
        assert_eq!(
            total_pixels as u64, 3200,
            "Average must accumulate both observations in overlap"
        );
    }

    let _ = std::fs::remove_dir_all(&temp_dir);
}

#[test]
fn test_categorical_mosaic_with_overlap() {
    let temp_dir = std::env::temp_dir().join("dggs_stream_test_cat_mosaic");
    let _ = std::fs::create_dir_all(&temp_dir);

    let f1 = temp_dir.join("cat_1.tif");
    let f2 = temp_dir.join("cat_2.tif");
    create_test_geotiff(&f1, 30, 30, -122.45, 37.85, 0.001, 1);
    create_test_geotiff(&f2, 30, 30, -122.43, 37.85, 0.001, 2);

    let paths = vec![f1, f2];
    let mosaic = Arc::new(
        MosaicReader::open(&paths, None, None, OverlapRule::Cutline).expect("open cat mosaic"),
    );

    let mut config = MultiResolutionConfig::new(vec![8]);
    config.overlap_rule = OverlapRule::Cutline;
    let mut streamer =
        MultiCategoricalHorizonStreamer::new_mosaic(mosaic, &config).expect("init cat streamer");

    let records = streamer.fetch_next_batch(10_000).unwrap();
    assert!(
        !records.is_empty(),
        "Categorical mosaic should yield records"
    );

    let total_count: f64 = records.iter().map(|r| r.accumulator.total_count).sum();
    // 50 x 30 = 1500 unique pixels. Transfer "auto" overlays, summing fractional pixel
    // weights, so allow rounding error.
    assert!(
        (total_count - 1500.0).abs() <= 1e-12 * 1500.0,
        "expected 1500 pixels, got {total_count}"
    );

    let _ = std::fs::remove_dir_all(&temp_dir);
}

#[test]
fn test_prefetched_mosaic_reader_multi_worker_concurrency() {
    let temp_dir = std::env::temp_dir().join("dggs_stream_test_mosaic_prefetch");
    let _ = std::fs::create_dir_all(&temp_dir);

    // Create 3 tiles with different fill values
    let f1 = temp_dir.join("tile_0.tif");
    let f2 = temp_dir.join("tile_1.tif");
    let f3 = temp_dir.join("tile_2.tif");
    create_test_geotiff(&f1, 40, 40, -122.50, 37.85, 0.001, 10);
    create_test_geotiff(&f2, 40, 40, -122.45, 37.85, 0.001, 20);
    create_test_geotiff(&f3, 40, 40, -122.40, 37.85, 0.001, 30);

    let paths = vec![f1, f2, f3];
    let mosaic = Arc::new(
        MosaicReader::open(&paths, None, None, OverlapRule::Cutline).expect("open mosaic"),
    );

    let total_jobs = mosaic.chunk_refs.len();
    assert!(total_jobs >= 3, "Mosaic should have at least 3 chunks");

    // Spawn PrefetchedMosaicReader with 4 worker threads
    let prefetcher = PrefetchedMosaicReader::spawn_with_workers(Arc::clone(&mosaic), 16, 4);

    let mut received_chunks = 0;
    for (job_id, &expected_ref) in mosaic.chunk_refs[..total_jobs].iter().enumerate() {
        let item = prefetcher
            .next_chunk()
            .expect("Expected chunk from prefetcher");
        let (tile_idx, chunk_idx, bounds, data, has_overlap) = item.expect("Chunk decoding failed");

        // Verify sequential job ordering invariants
        assert_eq!(
            tile_idx, expected_ref.tile_idx,
            "tile_idx mismatch at job {}",
            job_id
        );
        assert_eq!(
            chunk_idx, expected_ref.chunk_idx,
            "chunk_idx mismatch at job {}",
            job_id
        );
        assert_eq!(
            has_overlap, expected_ref.has_overlap,
            "has_overlap mismatch at job {}",
            job_id
        );
        assert!(bounds.width > 0 && bounds.height > 0);

        // Verify pixel data content matches tile fill value
        let expected_fill = match tile_idx {
            0 => 10u8,
            1 => 20u8,
            2 => 30u8,
            _ => unreachable!(),
        };

        match data {
            DecodingResult::U8(ref pixels) => {
                assert_eq!(pixels.len(), (bounds.width * bounds.height) as usize);
                assert!(
                    pixels.iter().all(|&p| p == expected_fill),
                    "Pixel value corrupted"
                );
            }
            _ => panic!("Expected U8 decoding result"),
        }

        // Test buffer recycling back to worker pool
        prefetcher.recycle_batch(std::iter::once(data));
        received_chunks += 1;
    }

    assert_eq!(received_chunks, total_jobs);
    assert!(
        prefetcher.next_chunk().is_none(),
        "Queue should be empty after all chunks pulled"
    );

    let _ = std::fs::remove_dir_all(&temp_dir);
}

#[test]
fn test_prefetched_wide_mosaic_decoder_eviction_and_reopening() {
    const WIDTH: u32 = 8;
    const HEIGHT: u32 = 39;
    const STRIP_ROWS: u32 = 4;
    let tile_count = MAX_OPEN_DECODERS_PER_WORKER + 1;
    for compression in [
        tiff::encoder::Compression::Deflate(Default::default()),
        tiff::encoder::Compression::Packbits,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let paths: Vec<_> = (0..tile_count)
            .map(|tile| {
                let path = dir.path().join(format!("tile_{tile}.tif"));
                let mut encoder = TiffEncoder::new(File::create(&path).unwrap())
                    .unwrap()
                    .with_compression(compression);
                let mut image = encoder
                    .new_image::<colortype::Gray8>(WIDTH, HEIGHT)
                    .unwrap();
                image.rows_per_strip(STRIP_ROWS).unwrap();
                image
                    .encoder()
                    .write_tag(Tag::ModelPixelScaleTag, &[0.001, 0.001, 0.0][..])
                    .unwrap();
                image
                    .encoder()
                    .write_tag(
                        Tag::ModelTiepointTag,
                        &[0.0, 0.0, 0.0, -122.5 + tile as f64 * 0.01, 37.85, 0.0][..],
                    )
                    .unwrap();
                image
                    .encoder()
                    .write_tag(
                        Tag::GeoKeyDirectoryTag,
                        &[1u16, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326][..],
                    )
                    .unwrap();
                let pixels: Vec<_> = (0..HEIGHT)
                    .flat_map(|row| (0..WIDTH).map(move |col| (tile as u32 * 10 + row + col) as u8))
                    .collect();
                image.write_data(&pixels).unwrap();
                path
            })
            .collect();
        let mosaic = Arc::new(MosaicReader::open(&paths, None, None, OverlapRule::First).unwrap());
        let chunk_rows = HEIGHT.div_ceil(STRIP_ROWS) as usize;
        assert_eq!(mosaic.chunk_refs.len(), tile_count * chunk_rows);
        for (job, chunk_ref) in mosaic.chunk_refs.iter().enumerate() {
            assert_eq!(chunk_ref.tile_idx, job % tile_count);
            assert_eq!(chunk_ref.chunk_idx as usize, job / tile_count);
        }

        for workers in [1, 4] {
            let budget = (WIDTH * STRIP_ROWS * 2) as usize;
            let prefetcher = PrefetchedMosaicReader::spawn_with_budget(
                Arc::clone(&mosaic),
                16,
                workers,
                1,
                budget,
            );
            for expected in &mosaic.chunk_refs {
                let (tile, chunk, bounds, data, overlap) =
                    prefetcher.next_chunk().unwrap().unwrap();
                assert_eq!(
                    (tile, chunk, overlap),
                    (expected.tile_idx, expected.chunk_idx, expected.has_overlap)
                );
                assert_eq!(bounds.row_offset, chunk * STRIP_ROWS);
                assert_eq!(bounds.height, STRIP_ROWS.min(HEIGHT - bounds.row_offset));
                let DecodingResult::U8(ref pixels) = data else {
                    panic!("expected U8")
                };
                assert_eq!(pixels.len(), (bounds.width * bounds.height) as usize);
                for (i, &pixel) in pixels.iter().enumerate() {
                    let row = bounds.row_offset + i as u32 / WIDTH;
                    let col = i as u32 % WIDTH;
                    assert_eq!(pixel, (tile as u32 * 10 + row + col) as u8);
                }
                prefetcher.recycle_batch([data]);
            }
            assert!(prefetcher.next_chunk().is_none());
            assert!(prefetcher.peak_decoded_bytes() <= budget);
            #[cfg(feature = "test-hooks")]
            if workers == 1 {
                let opens = prefetcher.decoder_open_count();
                assert!(opens > tile_count, "must reopen evicted TIFF decoders");
                assert!(
                    opens <= tile_count * 2,
                    "opened {opens} decoders for {} chunks",
                    mosaic.chunk_refs.len()
                );
            }
        }
    }
}

#[test]
fn test_prefetched_mosaic_reader_early_drop() {
    let temp_dir = std::env::temp_dir().join("dggs_stream_test_mosaic_early_drop");
    let _ = std::fs::create_dir_all(&temp_dir);

    let f1 = temp_dir.join("ed_0.tif");
    let f2 = temp_dir.join("ed_1.tif");
    create_test_geotiff(&f1, 50, 50, -122.50, 37.85, 0.001, 10);
    create_test_geotiff(&f2, 50, 50, -122.45, 37.85, 0.001, 20);

    let paths = vec![f1, f2];
    let mosaic = Arc::new(
        MosaicReader::open(&paths, None, None, OverlapRule::Cutline).expect("open mosaic"),
    );

    let prefetcher = PrefetchedMosaicReader::spawn_with_workers(Arc::clone(&mosaic), 16, 4);

    // Pull only 1 chunk then immediately drop prefetcher
    let first = prefetcher.next_chunk();
    assert!(first.is_some(), "Should receive first chunk");

    // Dropping prefetcher must close queue and terminate worker threads promptly without deadlock
    drop(prefetcher);

    let _ = std::fs::remove_dir_all(&temp_dir);
}

#[test]
fn test_vrt_mixed_paths_error_handling_and_export_pipelines() {
    use dggs_stream_core::parquet::{ParquetExportConfig, ParquetWriter};
    use dggs_stream_core::pmtiles::tiler::PmtilesTiler;

    let temp_dir = tempfile::tempdir().unwrap();
    let sub_dir = temp_dir.path().join("sub");
    std::fs::create_dir_all(&sub_dir).unwrap();

    let f_rel = sub_dir.join("rel_tile.tif");
    let f_abs = temp_dir.path().join("abs_tile.tif");
    create_test_geotiff(&f_rel, 20, 20, -122.45, 37.85, 0.001, 15);
    create_test_geotiff(&f_abs, 20, 20, -122.43, 37.85, 0.001, 25);

    // 1. VRT combining a relative subdirectory path and an absolute path
    let vrt_path = temp_dir.path().join("combined.vrt");
    let vrt_xml = format!(
        r#"<VRTDataset rasterXSize="40" rasterYSize="20">
  <VRTRasterBand dataType="Byte" band="1">
    <SimpleSource>
      <SourceFilename relativeToVRT="1">sub/rel_tile.tif</SourceFilename>
    </SimpleSource>
    <SimpleSource>
      <SourceFilename relativeToVRT="0">{}</SourceFilename>
    </SimpleSource>
  </VRTRasterBand>
</VRTDataset>"#,
        f_abs.display()
    );
    File::create(&vrt_path)
        .unwrap()
        .write_all(vrt_xml.as_bytes())
        .unwrap();

    let resolved = resolve_raster_sources(&vrt_path.to_string_lossy()).unwrap();
    assert_eq!(resolved, vec![f_rel.clone(), f_abs.clone()]);

    // 2. Empty VRT without <SourceFilename> returns an error
    let empty_vrt = temp_dir.path().join("empty.vrt");
    File::create(&empty_vrt)
        .unwrap()
        .write_all(b"<VRTDataset></VRTDataset>")
        .unwrap();
    assert!(resolve_raster_sources(&empty_vrt.to_string_lossy()).is_err());

    // 3. Stream VRT directly through ParquetWriter and PmtilesTiler
    let out_pq = temp_dir.path().join("vrt_out.parquet");
    let out_pm = temp_dir.path().join("vrt_out.pmtiles");
    let pq_count = ParquetWriter::process_raster_source_to_parquet(
        &vrt_path,
        &out_pq,
        MultiResolutionConfig::new(vec![8]),
        ParquetExportConfig::default(),
    )
    .unwrap();
    let pm_count = PmtilesTiler::process_raster_source_to_pmtiles(
        &vrt_path,
        &out_pm,
        MultiResolutionConfig::new(vec![8]),
    )
    .unwrap();
    assert!(pq_count > 0);
    assert_eq!(pq_count, pm_count);
}

// Mosaic initialization (the path SQL uses even for a single file) must
// filter tiles with antimeridian-aware bbox logic, and overlap rules must
// test tile footprints rather than WGS84 bounding rectangles.

fn total_count(mut streamer: MultiScanHorizonStreamer) -> f64 {
    let mut total = 0.0;
    loop {
        let batch = streamer.fetch_next_batch(10_000).unwrap();
        if batch.is_empty() {
            return total;
        }
        total += batch.iter().map(|r| r.accumulator.count).sum::<f64>();
    }
}

fn mosaic_count(paths: &[PathBuf], bbox: Option<[f64; 4]>, rule: OverlapRule) -> f64 {
    let mosaic = Arc::new(MosaicReader::open(paths, bbox, None, rule).unwrap());
    let mut config = MultiResolutionConfig::new(vec![9]).with_transfer(TransferMode::AssignCenters);
    config.bbox = bbox;
    config.overlap_rule = rule;
    total_count(MultiScanHorizonStreamer::new_mosaic(mosaic, &config).unwrap())
}

#[test]
fn antimeridian_bbox_keeps_tile_through_mosaic_open() {
    let (_tmp, path) = TestGeoTiffBuilder::new(10, 10)
        .origin(178.0, -16.0)
        .pixel_size(0.1)
        .create_constant_tempfile(1.0f32);
    let fiji = [178.0, -20.0, -178.0, -15.0];

    let mut config = MultiResolutionConfig::new(vec![9]).with_transfer(TransferMode::AssignCenters);
    config.bbox = Some(fiji);
    let single =
        MultiScanHorizonStreamer::new(GeoTiffStreamReader::open(&path).unwrap(), &config).unwrap();
    assert_eq!(total_count(single), 100.0);

    for rule in [
        OverlapRule::Cutline,
        OverlapRule::First,
        OverlapRule::Average,
    ] {
        assert_eq!(
            mosaic_count(std::slice::from_ref(&path), Some(fiji), rule),
            100.0,
            "{rule:?}"
        );
    }
    // East of the antimeridian only: still rejected.
    assert!(MosaicReader::open(
        &[path],
        Some([-179.0, -20.0, -178.0, -15.0]),
        None,
        OverlapRule::First
    )
    .is_err());
}

/// Write a 10x10 EPSG:4326 Float32 GeoTIFF with an affine
/// ModelTransformationTag (`x = c0 + a*col + b*row`, `y = f0 + d*col + e*row`).
fn write_affine_tiff(path: &Path, gt: [f64; 6]) {
    let [c0, a, b, f0, d, e] = gt;
    let matrix = [
        a, b, 0.0, c0, d, e, 0.0, f0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0,
    ];
    let geokeys: [u16; 12] = [1, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326];
    let mut encoder = TiffEncoder::new(BufWriter::new(File::create(path).unwrap())).unwrap();
    let mut image = encoder.new_image::<colortype::Gray32Float>(10, 10).unwrap();
    image
        .encoder()
        .write_tag(Tag::Unknown(34264), &matrix[..])
        .unwrap();
    image
        .encoder()
        .write_tag(Tag::Unknown(34735), &geokeys[..])
        .unwrap();
    image.write_data(&[1.0f32; 100]).unwrap();
}

#[test]
fn overlap_rules_use_footprints_not_bounding_rectangles() {
    let dir = tempfile::tempdir().unwrap();
    // Diamond with corners (0,1), (1,2), (2,1), (1,0): its bbox [0,2]x[0,2]
    // covers the square below, but its footprint does not.
    let diamond = dir.path().join("diamond.tif");
    write_affine_tiff(&diamond, [0.0, 0.1, 0.1, 1.0, 0.1, -0.1]);
    let square = dir.path().join("square.tif");
    write_affine_tiff(&square, [0.1, 0.01, 0.0, 0.2, 0.0, -0.01]);
    let paths = vec![diamond, square];

    for rule in [
        OverlapRule::First,
        OverlapRule::Cutline,
        OverlapRule::Average,
    ] {
        assert_eq!(mosaic_count(&paths, None, rule), 200.0, "{rule:?}");
    }
}

#[test]
fn first_rule_still_suppresses_true_overlap_inside_rotated_footprint() {
    let dir = tempfile::tempdir().unwrap();
    let diamond = dir.path().join("diamond.tif");
    write_affine_tiff(&diamond, [0.0, 0.1, 0.1, 1.0, 0.1, -0.1]);
    // 10x10 square [0.95,1.05]^2 at the diamond's center: wholly inside it.
    let inner = dir.path().join("inner.tif");
    write_affine_tiff(&inner, [0.95, 0.01, 0.0, 1.05, 0.0, -0.01]);
    let paths = vec![diamond, inner];

    assert_eq!(mosaic_count(&paths, None, OverlapRule::First), 100.0);
    assert_eq!(mosaic_count(&paths, None, OverlapRule::Average), 200.0);
}

/// Identical footprints stored on different longitude branches must be
/// recognized as the same place, including for projected cylindrical CRSs.
#[test]
fn first_rule_handles_mixed_longitude_branches() {
    const A: f64 = 6378137.0;
    let deg = |d: f64| A * d.to_radians();
    let dir = tempfile::tempdir().unwrap();
    let cases: [(u16, f64, f64, f64); 2] = [
        // (EPSG, unwrapped origin x, wrapped origin x, pixel size)
        (3857, deg(181.0), deg(-179.0), deg(0.1)),
        (4326, 181.0, -179.0, 0.1),
    ];
    for (epsg, unwrapped, wrapped, px) in cases {
        let origin_y = if epsg == 3857 { deg(1.0) } else { 1.0 };
        let a = dir.path().join(format!("{epsg}_unwrapped.tif"));
        let b = dir.path().join(format!("{epsg}_wrapped.tif"));
        for (path, x) in [(&a, unwrapped), (&b, wrapped)] {
            TestGeoTiffBuilder::new(10, 10)
                .epsg(epsg)
                .origin(x, origin_y)
                .pixel_size(px)
                .write_constant(path, 1.0f32)
                .unwrap();
        }
        for paths in [vec![a.clone(), b.clone()], vec![b.clone(), a.clone()]] {
            assert_eq!(
                mosaic_count(&paths, None, OverlapRule::First),
                100.0,
                "EPSG:{epsg}"
            );
            assert_eq!(
                mosaic_count(&paths, None, OverlapRule::Cutline),
                100.0,
                "EPSG:{epsg}"
            );
            assert_eq!(
                mosaic_count(&paths, None, OverlapRule::Average),
                200.0,
                "EPSG:{epsg}"
            );
        }
    }
}

/// `ParquetWriter::process_raster_source_to_parquet` must open mosaics with
/// the config's overlap rule (and remote factory), for both value kinds.
#[test]
fn parquet_source_export_honours_the_overlap_rule() {
    use dggs_stream_core::parquet::{ParquetExportConfig, ParquetWriter};
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::record::RowAccessor;

    let dir = tempfile::tempdir().unwrap();
    let low = dir.path().join("low.tif");
    let high = dir.path().join("high.tif");
    for (path, value) in [(&low, 1.0f32), (&high, 3.0f32)] {
        TestGeoTiffBuilder::new(10, 10)
            .origin(10.0, 10.0)
            .pixel_size(0.01)
            .write_constant(path, value)
            .unwrap();
    }
    let sources = format!("{},{}", low.display(), high.display());
    let out = dir.path().join("out.parquet");
    // Identical footprints: First keeps only `low` (100 x 1), Average keeps
    // both (100 x 1 + 100 x 3).
    for (rule, expected_sum) in [(OverlapRule::First, 100.0), (OverlapRule::Average, 400.0)] {
        let mut cfg = MultiResolutionConfig::single(7).with_transfer(TransferMode::AssignCenters);
        cfg.overlap_rule = rule;
        let rows = ParquetWriter::process_raster_source_to_parquet(
            &sources,
            &out,
            cfg,
            ParquetExportConfig {
                omit_redundant_columns: false,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(rows > 0);
        let reader = SerializedFileReader::new(File::open(&out).unwrap()).unwrap();
        let schema = reader.metadata().file_metadata().schema_descr();
        let sum_col = schema
            .columns()
            .iter()
            .position(|c| c.name() == "sum")
            .expect("sum column");
        let sum: f64 = reader
            .get_row_iter(None)
            .unwrap()
            .map(|row| row.unwrap().get_double(sum_col).unwrap())
            .sum();
        assert!((sum - expected_sum).abs() < 1e-9, "{rule:?}: {sum}");
    }
}
