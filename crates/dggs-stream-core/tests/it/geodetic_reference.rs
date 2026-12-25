//! Geodetic reference tests for the raster → H3 pipeline.
//!
//! 1. Golden points for CRS fast paths and Proj4 fallbacks against PROJ 9.5.1, ≤ 0.01 m.
//! 2. Affine round-trip `coord_to_pixel(pixel_to_coord(p)) == p` for rotated/sheared grids.
//! 3. Coverage / duplicate property tests on synthetic rasters that exercise the streaming
//!    eviction horizon: the res 2–4 under-reach band, a 0–360° longitude raster, and a
//!    polar-stereographic raster containing the pole.
//! 4. WKB buffer capacity across every resolution for pentagons and icosahedron-edge cells.

use std::collections::HashMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use h3o::{CellIndex, LatLng, Resolution};
use tempfile::TempDir;
use tiff::encoder::{colortype, TiffEncoder};
use tiff::tags::Tag;

use dggs_stream_core::aggregator::multi_horizon::{
    MultiResolutionConfig, MultiScanHorizonStreamer,
};
use dggs_stream_core::aggregator::sampling::SamplingPattern;
use dggs_stream_core::crs::transformer::CrsTransformer;
use dggs_stream_core::encoding::{cell_to_wkb, WkbBuf, WKB_BUF_LEN};
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
use dggs_stream_core::raster::geotransform::GeoTransform;
use dggs_stream_core::raster::mosaic::{MosaicReader, OverlapRule};
use dggs_stream_core::transfer::TransferMode;

// ---------------------------------------------------------------------------------------------
// 1. Golden points vs PROJ
// ---------------------------------------------------------------------------------------------

const WGS84_A: f64 = 6_378_137.0;
const MAX_ERR_M: f64 = 0.01;

fn wrap_lon(lon: f64) -> f64 {
    (lon + 180.0).rem_euclid(360.0) - 180.0
}

/// Ground distance (m) between two lon/lat pairs; conservative (uses the semi-major axis).
fn ground_error_m(lon: f64, lat: f64, ref_lon: f64, ref_lat: f64) -> f64 {
    let d_lat = (lat - ref_lat).to_radians() * WGS84_A;
    let d_lon = wrap_lon(lon - ref_lon).to_radians() * WGS84_A * ref_lat.to_radians().cos();
    (d_lat * d_lat + d_lon * d_lon).sqrt()
}

/// Golden values generated with PROJ 9.5.1:
///   `printf "x y\n" | cs2cs -f "%.10f" <src> +to +proj=longlat <ellps/datum of src> +no_defs`
/// The reference target uses the *same* ellipsoid as the source so that only the projection
/// inverse is compared (no datum shift is applied by the engine either).
/// ((x, y) in the source CRS, (lon, lat) from cs2cs)
type GoldenCase = ((f64, f64), (f64, f64));

fn assert_golden(tf: &CrsTransformer, name: &str, cases: &[GoldenCase]) {
    for &((x, y), (ref_lon, ref_lat)) in cases {
        let (lon, lat) = tf
            .transform_point(x, y)
            .unwrap_or_else(|e| panic!("{name}: transform_point({x}, {y}) failed: {e:?}"));
        let err = ground_error_m(lon, lat, ref_lon, ref_lat);
        assert!(
            err <= MAX_ERR_M,
            "{name}: ({x}, {y}) -> ({lon:.10}, {lat:.10}) vs PROJ ({ref_lon:.10}, {ref_lat:.10}); error {err:.5} m > {MAX_ERR_M} m"
        );
    }
}

fn assert_golden_inverse(tf: &CrsTransformer, name: &str, cases: &[GoldenCase]) {
    for &((lon, lat), (ref_x, ref_y)) in cases {
        let (x, y) = tf
            .wgs84_to_source(lon, lat)
            .unwrap_or_else(|e| panic!("{name}: wgs84_to_source({lon}, {lat}) failed: {e:?}"));
        let err = (x - ref_x).hypot(y - ref_y);
        assert!(
            err <= 0.01,
            "{name}: ({lon}, {lat}) -> ({x:.4}, {y:.4}) vs PROJ ({ref_x:.4}, {ref_y:.4}); error {err:.5} m > 0.01 m"
        );
    }
}

#[test]
fn golden_web_mercator_fast_path() {
    let tf = CrsTransformer::from_crs_or_epsg(Some(3857), None).unwrap();
    assert!(matches!(tf, CrsTransformer::WebMercatorFast));
    // cs2cs EPSG:3857 EPSG:4326
    assert_golden(
        &tf,
        "EPSG:3857",
        &[
            (
                (-13_627_665.27, 4_547_675.35),
                (-122.4193999891, 37.7748999692),
            ),
            (
                (1_113_194.907_9, 6_800_125.454_4),
                (9.9999999997, 52.0000000000),
            ),
            (
                (-19_000_000.0, -15_000_000.0),
                (-170.6799039827, -79.1237548351),
            ),
        ],
    );
}

#[test]
fn golden_albers_conus_epsg5070_fast_path() {
    let tf = CrsTransformer::from_crs_or_epsg(Some(5070), None).unwrap();
    assert!(matches!(tf, CrsTransformer::AlbersConic(_)));
    // +proj=aea +lat_1=29.5 +lat_2=45.5 +lat_0=23 +lon_0=-96 +ellps=GRS80  ->  +proj=longlat +ellps=GRS80
    assert_golden(
        &tf,
        "EPSG:5070",
        &[
            ((1_580_000.0, 1_940_000.0), (-77.4444087567, 39.0923210270)),
            (
                (-2_000_000.0, 3_200_000.0),
                (-123.4558374341, 49.1898470907),
            ),
            ((0.0, 3_200_000.0), (-96.0000000000, 51.8579839641)),
            ((2_200_000.0, 500_000.0), (-74.2161711577, 25.2614512591)),
        ],
    );
}

#[test]
fn golden_albers_alaska_epsg3338_fast_path() {
    let tf = CrsTransformer::from_crs_or_epsg(Some(3338), None).unwrap();
    assert!(matches!(tf, CrsTransformer::AlbersConic(_)));
    // +proj=aea +lat_1=55 +lat_2=65 +lat_0=50 +lon_0=-154 +ellps=GRS80  ->  +proj=longlat +ellps=GRS80
    // First point lies west of the antimeridian (Aleutians): compared after longitude wrapping.
    assert_golden(
        &tf,
        "EPSG:3338",
        &[
            ((-1_500_000.0, 1_500_000.0), (177.6977496854, 60.5646922135)),
            ((0.0, 1_000_000.0), (-154.0000000000, 58.9957342384)),
            ((800_000.0, 2_200_000.0), (-134.2052735687, 68.6828332938)),
            ((200_000.0, 300_000.0), (-151.0529753538, 52.6730336838)),
        ],
    );
}

#[test]
fn albers_high_latitude_matches_proj_forward_reference() {
    // PROJ 9.5.1 forward reference: pyproj.Proj(definition)(lon, lat).
    // Use forward values: PROJ's Albers inverse snaps to the pole near 89.99 degrees.
    let cases: &[(&str, &[GoldenCase])] = &[
        ("+proj=aea +lat_1=29.5 +lat_2=45.5 +lat_0=23 +lon_0=-96 +ellps=GRS80", &[
            ((450676.4133990391, 5661834.18950936), (-86.0, 80.0)),
            ((424938.2796071812, 5905528.467452709), (-86.0, 89.0)),
            ((424669.6312847701, 5908072.088504652), (-86.0, 89.99)),
            ((424669.6044107033, 5908072.34295419), (-86.0, 89.9999)),
            ((1768724.9560328182, -6817737.58088181), (-86.0, -80.0)),
            ((1775084.408756948, -6877950.269659265), (-86.0, -89.0)),
            ((1775148.6991100132, -6878558.984778073), (-86.0, -89.99)),
            ((1775148.7055391085, -6878559.04565015), (-86.0, -89.9999)),
        ]),
        ("+proj=aea +lat_1=55 +lat_2=65 +lat_0=50 +lon_0=-154 +ellps=GRS80", &[
            ((231095.40223585846, 3280919.2226488106), (-144.0, 80.0)),
            ((145876.79036578114, 3842581.2003995725), (-144.0, 89.0)),
            ((144757.32731902576, 3849959.398836061), (-144.0, 89.99)),
            ((144757.2149367369, 3849960.139529405), (-144.0, 89.9999)),
            ((2055057.1466931035, -8740515.276841084), (-144.0, -80.0)),
            ((2062858.435070504, -8791932.296702133), (-144.0, -89.0)),
            ((2062937.2935929014, -8792452.040367046), (-144.0, -89.99)),
            ((2062937.3014788192, -8792452.092341846), (-144.0, -89.9999)),
        ]),
        ("+proj=aea +lat_1=-18 +lat_2=-36 +lat_0=-25 +lon_0=132 +x_0=100000 +y_0=200000 +ellps=GRS80", &[
            ((1696786.7662591464, 7808604.0560388155), (142.0, 80.0)),
            ((1702036.1835690036, 7875531.370081568), (142.0, 89.0)),
            ((1702089.2603257413, 7876208.07085746), (142.0, 89.99)),
            ((1702089.2656334748, 7876208.138528275), (142.0, 89.9999)),
            ((708374.5798623847, -4793132.2697139485), (142.0, -80.0)),
            ((694413.7219636991, -4971125.876573341), (142.0, -89.0)),
            ((694270.6523731373, -4972949.9387220135), (142.0, -89.99)),
            ((694270.6380640635, -4972950.121155191), (142.0, -89.9999)),
        ]),
    ];
    for (definition, points) in cases {
        let tf = CrsTransformer::from_proj_string(definition).unwrap();
        let CrsTransformer::AlbersConic(albers) = &tf else {
            panic!("expected Albers fast path");
        };
        assert_golden(&tf, definition, points);
        for &((x, y), (ref_lon, ref_lat)) in *points {
            let (y_p, y_p_sq) = albers.row_yp(y);
            let (lon, lat) = albers.transform_with_yp(x, y_p, y_p_sq);
            assert!(ground_error_m(lon, lat, ref_lon, ref_lat) <= MAX_ERR_M);
            assert!(
                lat.abs() < 90.0,
                "valid high latitude collapsed to the pole"
            );
        }
    }
}

#[test]
fn golden_utm_zone_32n_proj4() {
    let tf = CrsTransformer::from_crs_or_epsg(Some(32632), None).unwrap();
    assert!(matches!(tf, CrsTransformer::Proj4 { .. }));
    // +proj=utm +zone=32 +datum=WGS84  ->  +proj=longlat +datum=WGS84
    assert_golden(
        &tf,
        "EPSG:32632",
        &[
            ((500_000.0, 4_500_000.0), (9.0000000000, 40.6508565156)),
            ((300_000.0, 5_500_000.0), (6.2309422528, 49.6194171919)),
            ((700_000.0, 6_000_000.0), (12.0595936834, 54.1092064476)),
        ],
    );
}

#[test]
fn golden_polar_stereographic_epsg3413_proj4() {
    let tf = CrsTransformer::from_crs_or_epsg(Some(3413), None).unwrap();
    assert!(matches!(tf, CrsTransformer::Proj4 { .. }));
    // +proj=stere +lat_0=90 +lat_ts=70 +lon_0=-45 +k=1 +datum=WGS84  ->  +proj=longlat +datum=WGS84
    assert_golden(
        &tf,
        "EPSG:3413",
        &[
            ((100_000.0, -100_000.0), (0.0000000000, 88.6945538352)),
            (
                (-2_000_000.0, 1_000_000.0),
                (-161.5650511771, 69.5687657566),
            ),
            ((500_000.0, -3_000_000.0), (-35.5376777920, 62.4462975282)),
        ],
    );
}

#[test]
fn golden_lambert_conformal_proj4_fallback() {
    let proj = "+proj=lcc +lat_1=49 +lat_2=77 +lat_0=49 +lon_0=-95 +x_0=0 +y_0=0 +datum=WGS84 +units=m +no_defs";
    let tf = CrsTransformer::from_proj_string(proj).unwrap();
    assert!(matches!(tf, CrsTransformer::Proj4 { .. }));
    assert_golden(
        &tf,
        "LCC Canada",
        &[
            ((600_000.0, 300_000.0), (-86.2900057091, 51.3372285094)),
            ((-400_000.0, -200_000.0), (-100.2295396065, 47.0609005688)),
        ],
    );
}

#[test]
fn golden_polar_stereographic_epsg3031_proj4() {
    let tf = CrsTransformer::from_crs_or_epsg(Some(3031), None).unwrap();
    assert!(matches!(tf, CrsTransformer::Proj4 { .. }));
    // +proj=stere +lat_0=-90 +lat_ts=-71 +lon_0=0 +datum=WGS84 -> +proj=longlat +datum=WGS84
    assert_golden(
        &tf,
        "EPSG:3031",
        &[
            ((100_000.0, 100_000.0), (45.0000000000, -88.6984598067)),
            (
                (-2_000_000.0, 1_000_000.0),
                (-63.4349488229, -69.6286693858),
            ),
            (
                (1_500_000.0, -2_500_000.0),
                (149.0362434679, -63.6240217956),
            ),
            ((0.0, -1_300_000.0), (180.0000000000, -78.0767201432)),
        ],
    );
}

#[test]
fn golden_ease_grid2_epsg6933_proj4() {
    let tf = CrsTransformer::from_crs_or_epsg(Some(6933), None).unwrap();
    assert!(matches!(tf, CrsTransformer::Proj4 { .. }));
    // +proj=cea +lat_ts=30 +lon_0=0 +datum=WGS84 -> +proj=longlat +datum=WGS84
    assert_golden(
        &tf,
        "EPSG:6933",
        &[
            ((1_000_000.0, 2_000_000.0), (10.3641678112, 15.8743405482)),
            (
                (-12_000_000.0, -5_000_000.0),
                (-124.3700137346, -43.0491934997),
            ),
            ((17_000_000.0, 6_000_000.0), (176.1908527906, 54.9252751940)),
        ],
    );
}

#[test]
fn golden_mga56_epsg7856_proj4() {
    let tf = CrsTransformer::from_crs_or_epsg(Some(7856), None).unwrap();
    assert!(matches!(tf, CrsTransformer::Proj4 { .. }));
    // +proj=utm +zone=56 +south +ellps=GRS80 -> +proj=longlat +ellps=GRS80
    assert_golden(
        &tf,
        "EPSG:7856",
        &[
            ((334_000.0, 6_252_000.0), (151.2055146869, -33.8592617054)),
            ((500_000.0, 7_000_000.0), (153.0000000000, -27.1224696423)),
            ((700_000.0, 6_000_000.0), (155.2223913855, -36.1240958331)),
        ],
    );
}

#[test]
fn golden_utm_south_wgs84_proj4() {
    for (epsg, cases) in [
        (
            32756,
            &[
                ((334_000.0, 6_252_000.0), (151.2055146869, -33.8592617045)),
                ((600_000.0, 8_000_000.0), (153.9450469497, -18.0863946381)),
            ][..],
        ),
        (
            32719,
            &[((350_000.0, 6_300_000.0), (-70.6134912095, -33.4288982059))][..],
        ),
    ] {
        let tf = CrsTransformer::from_crs_or_epsg(Some(epsg), None).unwrap();
        assert!(matches!(tf, CrsTransformer::Proj4 { .. }));
        // +proj=utm +south +datum=WGS84 -> +proj=longlat +datum=WGS84
        assert_golden(&tf, &format!("EPSG:{epsg}"), cases);
    }
}

#[test]
fn epsg_aliases_match_their_canonical_codes() {
    let canonical = CrsTransformer::from_crs_or_epsg(Some(3857), None).unwrap();
    let aliases = [
        CrsTransformer::from_crs_or_epsg(Some(900913), None).unwrap(),
        CrsTransformer::from_crs_or_epsg(Some(3785), None).unwrap(),
    ];
    for &(x, y) in &[
        (-13_627_665.27, 4_547_675.35),
        (1_113_194.907_9, 6_800_125.454_4),
        (-19_000_000.0, -15_000_000.0),
    ] {
        let expected = canonical.transform_point(x, y).unwrap();
        let expected_inverse = canonical.wgs84_to_source(expected.0, expected.1).unwrap();
        for alias in &aliases {
            let actual = alias.transform_point(x, y).unwrap();
            assert_eq!(actual.0.to_bits(), expected.0.to_bits());
            assert_eq!(actual.1.to_bits(), expected.1.to_bits());
            let actual_inverse = alias.wgs84_to_source(expected.0, expected.1).unwrap();
            assert_eq!(actual_inverse.0.to_bits(), expected_inverse.0.to_bits());
            assert_eq!(actual_inverse.1.to_bits(), expected_inverse.1.to_bits());
        }
    }

    assert!(matches!(
        CrsTransformer::from_crs_or_epsg(Some(4269), None).unwrap(),
        CrsTransformer::Wgs84Identity
    ));
}

#[test]
// Golden values keep PROJ's printed form: grouped integer part, ungrouped fraction.
#[allow(clippy::inconsistent_digit_grouping)]
fn golden_inverse_wgs84_to_source_all_projections() {
    let cases: &[(u32, &[GoldenCase])] = &[
        (
            3857,
            &[
                ((-122.4194, 37.7749), (-13_627_665.2712, 4_547_675.3543)),
                ((151.2093, -33.8688), (16_832_542.2792, -4_011_198.6473)),
                ((10.0, 80.0), (1_113_194.9079, 15_538_711.0963)),
            ],
        ),
        (
            5070,
            &[
                ((-77.0369, 38.9072), (1_618_355.2979, 1_926_511.4991)),
                ((-122.4194, 37.7749), (-2_275_431.9147, 1_955_935.4171)),
                ((-96.0, 30.0), (0.0, 769_374.7268)),
                ((-68.0, 47.0), (2_108_589.8319, 2_980_588.5339)),
            ],
        ),
        (
            3338,
            &[
                ((-149.9003, 61.2181), (219_349.5792, 1_255_301.5397)),
                ((177.5, 52.0), (-1_906_977.4118, 636_568.1543)),
                ((-141.0, 69.5), (512_343.2267, 2_220_220.3169)),
            ],
        ),
        (
            32632,
            &[
                ((9.19, 45.4642), (514_853.4959, 5_034_536.7962)),
                ((6.5, 50.0), (320_842.1358, 5_541_625.7498)),
                ((11.5, 54.0), (663_857.8167, 5_986_414.5332)),
            ],
        ),
        (
            3413,
            &[
                ((-51.7, 64.2), (-331_477.8122, -2_821_736.1290)),
                ((100.0, 75.0), (937_154.7796, 1_338_395.7305)),
                ((-170.0, 85.0), (-443_953.1307, 310_859.3288)),
            ],
        ),
        (
            3031,
            &[
                ((166.67, -77.85), (305_467.1627, -1_289_201.5377)),
                ((-60.0, -65.0), (-2_388_932.7669, 1_379_250.9760)),
                ((110.0, -89.0), (102_102.3853, -37_162.2291)),
            ],
        ),
        (
            6933,
            &[
                ((-122.4194, 37.7749), (-11_811_792.5365, 4_484_974.0501)),
                ((151.2093, -33.8688), (14_589_622.8963, -4_079_140.6887)),
            ],
        ),
    ];

    for &(epsg, cases) in cases {
        let tf = CrsTransformer::from_crs_or_epsg(Some(epsg), None).unwrap();
        assert_golden_inverse(&tf, &format!("EPSG:{epsg}"), cases);
    }

    let proj = "+proj=lcc +lat_1=49 +lat_2=77 +lat_0=49 +lon_0=-95 +x_0=0 +y_0=0 +datum=WGS84 +units=m +no_defs";
    let tf = CrsTransformer::from_proj_string(proj).unwrap();
    assert_golden_inverse(
        &tf,
        "LCC Canada",
        &[
            ((-79.3832, 43.6532), (1_277_388.2040, -443_572.4616)),
            ((-114.0719, 51.0447), (-1_307_786.2864, 424_115.9589)),
        ],
    );
}

// ---------------------------------------------------------------------------------------------
// 2. Affine round trip on rotated / sheared grids
// ---------------------------------------------------------------------------------------------

#[test]
fn geotransform_round_trip_rotated_and_sheared() {
    let rotations_deg: [f64; 8] = [0.0, 7.5, 30.0, 45.0, 90.0, 137.0, -22.5, 180.0];
    let mut grids = Vec::new();
    for &deg in &rotations_deg {
        let (s, c) = deg.to_radians().sin_cos();
        // Pure rotation, non-square pixels
        grids.push(GeoTransform {
            c0: -2_362_395.0,
            a: 30.0 * c,
            b: -45.0 * s,
            f0: 3_267_405.0,
            d: 30.0 * s,
            e: 45.0 * c,
        });
        // Rotation + shear
        grids.push(GeoTransform {
            c0: 123_456.789,
            a: 10.0 * c + 2.0,
            b: -10.0 * s + 1.5,
            f0: -98_765.432_1,
            d: 10.0 * s - 0.75,
            e: -10.0 * c,
        });
    }
    // Degenerate north-up grid too (what most rasters look like)
    grids.push(GeoTransform {
        c0: -180.0,
        a: 0.008333333333333333,
        b: 0.0,
        f0: 90.0,
        d: 0.0,
        e: -0.008333333333333333,
    });

    let samples = [
        (0.0, 0.0),
        (0.5, 0.5),
        (17.25, 3.75),
        (1023.0, 511.0),
        (99_999.5, 49_999.5),
        (-3.0, 7.0),
    ];

    for gt in &grids {
        for &(col, row) in &samples {
            let (x, y) = gt.pixel_to_coord(col, row);
            let (col2, row2) = gt
                .coord_to_pixel(x, y)
                .unwrap_or_else(|| panic!("singular geotransform {gt:?}"));
            // 1e-6 px on a 1e5-pixel grid ≈ 1e-11 relative; well below any sample-placement effect.
            assert!(
                (col2 - col).abs() < 1e-6 && (row2 - row).abs() < 1e-6,
                "round trip failed for {gt:?}: ({col}, {row}) -> ({x}, {y}) -> ({col2}, {row2})"
            );
        }
        // Center convention must be the same through both directions
        let (cx, cy) = gt.pixel_center_to_coord(10, 20);
        let (c, r) = gt.coord_to_pixel(cx, cy).unwrap();
        assert!((c - 10.5).abs() < 1e-6 && (r - 20.5).abs() < 1e-6);
    }
}

// ---------------------------------------------------------------------------------------------
// 3. Coverage / duplicate property tests through the streaming engine
// ---------------------------------------------------------------------------------------------

/// Write a Gray32Float GeoTIFF with one row per strip so every raster row is its own chunk
/// and the streaming horizon is advanced (and eviction exercised) many times.
fn write_geotiff(path: &Path, width: u32, height: u32, gt: &GeoTransform, geokeys: &[u16]) {
    assert_eq!(gt.b, 0.0);
    assert_eq!(gt.d, 0.0);
    let file = File::create(path).expect("create tif");
    let mut encoder = TiffEncoder::new(file).expect("encoder");
    let mut image = encoder
        .new_image::<colortype::Gray32Float>(width, height)
        .expect("image");
    image.rows_per_strip(1).expect("rows_per_strip");

    let tiepoint = [0.0, 0.0, 0.0, gt.c0, gt.f0, 0.0];
    let scale = [gt.a, -gt.e, 0.0];
    image
        .encoder()
        .write_tag(Tag::ModelTiepointTag, &tiepoint[..])
        .unwrap();
    image
        .encoder()
        .write_tag(Tag::ModelPixelScaleTag, &scale[..])
        .unwrap();
    image
        .encoder()
        .write_tag(Tag::Unknown(34735), geokeys)
        .unwrap();

    // Non-constant values so mean/sum conservation is meaningful.
    let data: Vec<f32> = (0..(width * height))
        .map(|i| 1.0 + (i % 97) as f32)
        .collect();
    image.write_data(&data).expect("write data");
}

/// Write a Gray32Float GeoTIFF with constant fill value.
fn write_geotiff_constant(
    path: &Path,
    width: u32,
    height: u32,
    gt: &GeoTransform,
    geokeys: &[u16],
    fill: f32,
) {
    assert_eq!(gt.b, 0.0);
    assert_eq!(gt.d, 0.0);
    let file = File::create(path).expect("create tif");
    let mut encoder = TiffEncoder::new(file).expect("encoder");
    let mut image = encoder
        .new_image::<colortype::Gray32Float>(width, height)
        .expect("image");
    image.rows_per_strip(1).expect("rows_per_strip");

    let tiepoint = [0.0, 0.0, 0.0, gt.c0, gt.f0, 0.0];
    let scale = [gt.a, -gt.e, 0.0];
    image
        .encoder()
        .write_tag(Tag::ModelTiepointTag, &tiepoint[..])
        .unwrap();
    image
        .encoder()
        .write_tag(Tag::ModelPixelScaleTag, &scale[..])
        .unwrap();
    image
        .encoder()
        .write_tag(Tag::Unknown(34735), geokeys)
        .unwrap();

    let data: Vec<f32> = vec![fill; (width * height) as usize];
    image.write_data(&data).expect("write data");
}

/// Brute-force reference with sub-pixel sampling: places each sub-sample at
/// `(col + sp.dx, row + sp.dy)` through `gt.pixel_to_coord` and accumulates `sp.weight`.
fn reference_counts_with_sampling(
    tf: &CrsTransformer,
    gt: &GeoTransform,
    width: u32,
    height: u32,
    resolutions: &[u8],
    sampling: &SamplingPattern,
) -> HashMap<(u8, u64), f64> {
    let mut out: HashMap<(u8, u64), f64> = HashMap::new();
    for row in 0..height as usize {
        for col in 0..width as usize {
            for sp in &sampling.points {
                let (x, y) = gt.pixel_to_coord(col as f64 + sp.dx, row as f64 + sp.dy);
                let (lon, lat) = tf.transform_point(x, y).expect("reference transform");
                let ll = LatLng::new(lat, lon).expect("finite lat/lon");
                for &r in resolutions {
                    let cell: u64 = ll.to_cell(Resolution::try_from(r).unwrap()).into();
                    *out.entry((r, cell)).or_insert(0.0) += sp.weight;
                }
            }
        }
    }
    out
}

/// Brute-force reference: every pixel center → CRS → WGS84 → H3, counted per (res, cell).
fn reference_counts(
    tf: &CrsTransformer,
    gt: &GeoTransform,
    width: u32,
    height: u32,
    resolutions: &[u8],
) -> HashMap<(u8, u64), f64> {
    reference_counts_with_sampling(
        tf,
        gt,
        width,
        height,
        resolutions,
        &SamplingPattern::center(),
    )
}

/// Stream the raster with a specified sampling pattern and assert:
///  * no (resolution, h3_index) is emitted twice,
///  * total weight per resolution == width × height (tolerance 1e-6),
///  * the emitted (cell → count) map equals the brute-force reference to 1e-9 per cell.
fn assert_coverage_and_no_duplicates_with_sampling(
    tif: &Path,
    crs: &str,
    gt: &GeoTransform,
    width: u32,
    height: u32,
    resolutions: &[u8],
    sampling: &SamplingPattern,
) {
    let tf = CrsTransformer::from_crs_or_epsg(None, Some(crs)).unwrap();
    let expected = reference_counts_with_sampling(&tf, gt, width, height, resolutions, sampling);

    let reader = GeoTiffStreamReader::open(tif).unwrap();
    let mut config =
        MultiResolutionConfig::new(resolutions.to_vec()).with_transfer(TransferMode::AssignCenters);
    config.custom_crs = Some(crs.to_string());
    config.sampling = sampling.clone();
    let mut streamer = MultiScanHorizonStreamer::new(reader, &config).unwrap();

    let mut emitted: HashMap<(u8, u64), f64> = HashMap::new();
    let mut batches = 0usize;
    while !streamer.is_finished() {
        let batch = streamer.fetch_next_batch(512).unwrap();
        if batch.is_empty() && streamer.is_finished() {
            break;
        }
        batches += 1;
        for rec in batch {
            let key = (rec.resolution, rec.cell_id);
            assert!(
                emitted.insert(key, rec.accumulator.count).is_none(),
                "{crs}: duplicate emission of res {} cell {:x}",
                rec.resolution,
                rec.cell_id
            );
        }
    }
    assert!(batches > 0, "{crs}: nothing emitted");

    let n_pixels = (width as f64) * (height as f64);
    for &r in resolutions {
        let total: f64 = emitted
            .iter()
            .filter(|((res, _), _)| *res == r)
            .map(|(_, c)| *c)
            .sum();
        assert!(
            (total - n_pixels).abs() < 1e-6,
            "{crs}: res {r} total weight {total} != {n_pixels}"
        );
    }

    assert_eq!(
        emitted.len(),
        expected.len(),
        "{crs}: emitted {} distinct cells, reference has {}",
        emitted.len(),
        expected.len()
    );
    for (key, ref_count) in &expected {
        let got = emitted.get(key).unwrap_or_else(|| {
            panic!(
                "{crs}: reference cell res {} {:x} missing from output",
                key.0, key.1
            )
        });
        assert!(
            (got - ref_count).abs() < 1e-9,
            "{crs}: res {} cell {:x} count {got} != reference {ref_count}",
            key.0,
            key.1
        );
    }
}

/// Stream the raster and assert:
///  * no (resolution, h3_index) is emitted twice,
///  * total count per resolution == width × height,
///  * the emitted (cell → count) map equals the brute-force reference exactly.
fn assert_coverage_and_no_duplicates(
    tif: &Path,
    crs: &str,
    gt: &GeoTransform,
    width: u32,
    height: u32,
    resolutions: &[u8],
) {
    assert_coverage_and_no_duplicates_with_sampling(
        tif,
        crs,
        gt,
        width,
        height,
        resolutions,
        &SamplingPattern::center(),
    );
}

/// Reference southern extent of a cell: H3 edges are gnomonic (great-circle) arcs, so sample
/// each edge by normalized linear interpolation of the unit vectors.
fn independent_true_south_lat(cell: CellIndex) -> f64 {
    fn xyz(ll: LatLng) -> [f64; 3] {
        let (la, lo) = (ll.lat_radians(), ll.lng_radians());
        [la.cos() * lo.cos(), la.cos() * lo.sin(), la.sin()]
    }
    let b = cell.boundary();
    let n = b.len();
    let mut min = f64::INFINITY;
    for i in 0..n {
        let (p, q) = (xyz(b[i]), xyz(b[(i + 1) % n]));
        for k in 0..=64 {
            let t = k as f64 / 64.0;
            let v = [
                p[0] * (1.0 - t) + q[0] * t,
                p[1] * (1.0 - t) + q[1] * t,
                p[2] * (1.0 - t) + q[2] * t,
            ];
            let norm = (v[0] * v[0] + v[1] * v[1] + v[2] * v[2]).sqrt();
            min = min.min((v[2] / norm).asin().to_degrees());
        }
    }
    min
}

/// GeoKeyDirectory for a geographic CRS (GTModelTypeGeoKey=2, GeographicTypeGeoKey=code).
fn geographic_geokeys(code: u16) -> [u16; 12] {
    [1, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, code]
}

/// GeoKeyDirectory for a projected CRS (GTModelTypeGeoKey=1, ProjectedCSTypeGeoKey=code).
fn projected_geokeys(code: u16) -> [u16; 12] {
    [1, 1, 0, 2, 1024, 0, 1, 1, 3072, 0, 1, code]
}

#[test]
fn coverage_res2_to_4_under_reach_band_wgs84() {
    // The audit's worst-case cells and the radii the old eviction table assumed for them.
    // Each cell's true southern extent lies `band` degrees south of `center_lat - old_radius`:
    // res 2: 0.1045° (11.6 km), res 3: 0.032° (3.6 km), res 4: 0.0079° (875 m).
    let cases: [(u8, u64, f64); 3] = [
        (2, 0x820407fffffffff, 1.7),
        (3, 0x833201fffffffff, 0.65),
        (4, 0x8404001ffffffff, 0.25),
    ];

    for (res, cell_u64, old_radius) in cases {
        let cell = CellIndex::try_from(cell_u64).unwrap();
        let center = LatLng::from(cell);
        // Independent of the engine: densify each great-circle edge and take the minimum.
        let true_south = independent_true_south_lat(cell);
        let engine_south =
            dggs_stream_core::aggregator::horizon_streamer::compute_h3_cell_south_lat(cell_u64);
        assert!(
            engine_south <= true_south + 1e-9,
            "res {res}: compute_h3_cell_south_lat ({engine_south}) is north of the true extent ({true_south})"
        );
        let old_south = center.lat() - old_radius;
        let band = old_south - true_south;
        assert!(band > 0.0, "res {res}: audit cell no longer under-reaches");

        // Longitude of the southernmost boundary vertex: the raster is centered on it so that
        // scanlines inside the band actually intersect the cell's southern tip.
        let south_vertex = cell
            .boundary()
            .iter()
            .copied()
            .min_by(|a, b| a.lat().partial_cmp(&b.lat()).unwrap())
            .unwrap();

        // Rows are laid out so the under-reach band spans rows [300, 900) of 1200. Streaming
        // batches are at most 256 chunks (one row per chunk here), so at least one batch
        // boundary — and therefore one eviction pass — must fall inside the band. With the old
        // radii that pass evicts the cell while rows below still belong to it -> duplicate row.
        let (width, height) = (300u32, 1200u32);
        let dy = band / 600.0;
        let f0 = old_south + 300.0 * dy;
        let half_lon = 5.0 * band / center.lat().to_radians().cos();
        let gt = GeoTransform {
            c0: south_vertex.lng() - half_lon,
            a: 2.0 * half_lon / width as f64,
            b: 0.0,
            f0,
            d: 0.0,
            e: -dy,
        };

        let temp = TempDir::new().unwrap();
        let tif = temp.path().join(format!("band_res{res}_4326.tif"));
        write_geotiff(&tif, width, height, &gt, &geographic_geokeys(4326));

        // Sanity: the raster really does put pixels of this cell inside the band.
        let tf = CrsTransformer::Wgs84Identity;
        let in_band = reference_counts(&tf, &gt, width, height, &[res])
            .get(&(res, cell_u64))
            .copied()
            .unwrap_or(0.0);
        assert!(
            in_band > 0.0,
            "res {res}: raster does not touch cell {cell_u64:x}"
        );

        assert_coverage_and_no_duplicates(&tif, "EPSG:4326", &gt, width, height, &[res]);
    }
}

#[test]
fn coverage_0_to_360_longitude_raster_wgs84() {
    // Longitudes 170° → 190° (unnormalised, straddling the antimeridian).
    let temp = TempDir::new().unwrap();
    let tif = temp.path().join("lon360_4326.tif");
    let (width, height) = (400u32, 600u32);
    let gt = GeoTransform {
        c0: 170.0,
        a: 0.05,
        b: 0.0,
        f0: 0.0,
        d: 0.0,
        e: -0.05,
    };
    write_geotiff(&tif, width, height, &gt, &geographic_geokeys(4326));
    assert_coverage_and_no_duplicates(&tif, "EPSG:4326", &gt, width, height, &[4, 6]);

    // Every emitted cell must be the same cell that the wrapped longitude produces.
    let tf = CrsTransformer::Wgs84Identity;
    for row in (0..height as usize).step_by(37) {
        for col in (0..width as usize).step_by(29) {
            let (lon, lat) = gt.pixel_center_to_coord(col, row);
            let (lon2, lat2) = tf.transform_point(lon, lat).unwrap();
            let raw = LatLng::new(lat2, lon2).unwrap().to_cell(Resolution::Six);
            let wrapped = LatLng::new(lat2, wrap_lon(lon2))
                .unwrap()
                .to_cell(Resolution::Six);
            assert_eq!(raw, wrapped, "H3 assignment must be 360°-periodic");
        }
    }
}

#[test]
fn coverage_polar_stereographic_raster_containing_pole() {
    // EPSG:3413, pole at projected (0, 0) strictly inside the raster.
    let temp = TempDir::new().unwrap();
    let tif = temp.path().join("polar_3413.tif");
    let (width, height) = (200u32, 300u32);
    let gt = GeoTransform {
        c0: -60_000.0,
        a: 600.0,
        b: 0.0,
        f0: 90_000.0,
        d: 0.0,
        e: -600.0,
    };
    write_geotiff(&tif, width, height, &gt, &projected_geokeys(3413));

    // The chunk containing the pole must report max_lat == 90 so it sorts first.
    let tf = CrsTransformer::from_crs_or_epsg(Some(3413), None).unwrap();
    let pole_row = gt.f0 / -gt.e; // row index whose top edge is y = 0
    let b = tf.transform_rect_bounds(&gt, 0.0, pole_row - 1.0, width as f64, 2.0);
    assert_eq!(b[3], 90.0, "pole chunk must report max_lat = 90");

    assert_coverage_and_no_duplicates(&tif, "EPSG:3413", &gt, width, height, &[3, 4, 5]);
}

#[test]
fn coverage_polar_stereographic_raster_containing_south_pole() {
    let temp = TempDir::new().unwrap();
    let tif = temp.path().join("polar_3031.tif");
    let (width, height) = (200u32, 300u32);
    let gt = GeoTransform {
        c0: -60_000.0,
        a: 600.0,
        b: 0.0,
        f0: 90_000.0,
        d: 0.0,
        e: -600.0,
    };
    write_geotiff(&tif, width, height, &gt, &projected_geokeys(3031));

    let tf = CrsTransformer::from_crs_or_epsg(Some(3031), None).unwrap();
    let pole_row = gt.f0 / -gt.e;
    let b = tf.transform_rect_bounds(&gt, 0.0, pole_row - 1.0, width as f64, 2.0);
    assert_eq!(b[1], -90.0, "pole chunk must report min_lat = -90");

    assert_coverage_and_no_duplicates(&tif, "EPSG:3031", &gt, width, height, &[3, 4, 5]);
}

#[test]
fn coverage_albers_alaska_raster_crossing_antimeridian() {
    let temp = TempDir::new().unwrap();
    let tif = temp.path().join("alaska_3338_antimeridian.tif");
    let (width, height) = (700u32, 400u32);
    let gt = GeoTransform {
        c0: -1_700_000.0,
        a: 1000.0,
        b: 0.0,
        f0: 900_000.0,
        d: 0.0,
        e: -1000.0,
    };
    let tf = CrsTransformer::from_crs_or_epsg(Some(3338), None).unwrap();
    let (west_lon, west_lat) = tf.transform_point(gt.c0, gt.f0).unwrap();
    let (east_lon, east_lat) = tf
        .transform_point(gt.c0 + gt.a * width as f64, gt.f0)
        .unwrap();
    let west_lon = west_lon.rem_euclid(360.0);
    let east_lon = (east_lon + 180.0).rem_euclid(360.0) - 180.0;
    assert!(
        west_lon > 170.0 && west_lon < 180.0,
        "western raster corner should be east of the antimeridian: {west_lon}, {west_lat}"
    );
    assert!(
        east_lon < -170.0 && east_lon > -180.0,
        "eastern raster corner should be west of the antimeridian: {east_lon}, {east_lat}"
    );

    write_geotiff(&tif, width, height, &gt, &projected_geokeys(3338));
    assert_coverage_and_no_duplicates(&tif, "EPSG:3338", &gt, width, height, &[4, 5]);
}

#[test]
fn coverage_utm_south_raster() {
    let temp = TempDir::new().unwrap();
    let tif = temp.path().join("sydney_32756.tif");
    let (width, height) = (128u32, 128u32);
    let gt = GeoTransform {
        c0: 318_000.0,
        a: 250.0,
        b: 0.0,
        f0: 6_268_000.0,
        d: 0.0,
        e: -250.0,
    };
    write_geotiff(&tif, width, height, &gt, &projected_geokeys(32756));
    assert_coverage_and_no_duplicates(&tif, "EPSG:32756", &gt, width, height, &[7, 8]);
}

#[test]
fn coverage_supersampling_wgs84() {
    let temp = TempDir::new().unwrap();
    let tif = temp.path().join("supersample_4326.tif");
    let (width, height) = (60u32, 60u32);
    let gt = GeoTransform {
        c0: -122.5,
        a: 0.01,
        b: 0.0,
        f0: 38.0,
        d: 0.0,
        e: -0.01,
    };
    write_geotiff(&tif, width, height, &gt, &geographic_geokeys(4326));

    // RGSS (4-point)
    assert_coverage_and_no_duplicates_with_sampling(
        &tif,
        "EPSG:4326",
        &gt,
        width,
        height,
        &[7, 8],
        &SamplingPattern::rgss(),
    );

    // 16-point grid
    assert_coverage_and_no_duplicates_with_sampling(
        &tif,
        "EPSG:4326",
        &gt,
        width,
        height,
        &[7, 8],
        &SamplingPattern::sixteen_point(),
    );
}

#[test]
fn coverage_supersampling_polar_stereographic_epsg3413() {
    let temp = TempDir::new().unwrap();
    let tif = temp.path().join("supersample_3413.tif");
    let (width, height) = (50u32, 50u32);
    let gt = GeoTransform {
        c0: -30_000.0,
        a: 1000.0,
        b: 0.0,
        f0: 30_000.0,
        d: 0.0,
        e: -1000.0,
    };
    write_geotiff(&tif, width, height, &gt, &projected_geokeys(3413));

    // RGSS (4-point)
    assert_coverage_and_no_duplicates_with_sampling(
        &tif,
        "EPSG:3413",
        &gt,
        width,
        height,
        &[3, 4],
        &SamplingPattern::rgss(),
    );

    // 16-point grid
    assert_coverage_and_no_duplicates_with_sampling(
        &tif,
        "EPSG:3413",
        &gt,
        width,
        height,
        &[3, 4],
        &SamplingPattern::sixteen_point(),
    );
}

#[test]
fn coverage_supersampling_polar_stereographic_epsg3031() {
    let temp = TempDir::new().unwrap();
    let tif = temp.path().join("supersample_3031.tif");
    let (width, height) = (50u32, 50u32);
    let gt = GeoTransform {
        c0: -30_000.0,
        a: 1000.0,
        b: 0.0,
        f0: 30_000.0,
        d: 0.0,
        e: -1000.0,
    };
    write_geotiff(&tif, width, height, &gt, &projected_geokeys(3031));

    assert_coverage_and_no_duplicates_with_sampling(
        &tif,
        "EPSG:3031",
        &gt,
        width,
        height,
        &[3, 4],
        &SamplingPattern::rgss(),
    );
    assert_coverage_and_no_duplicates_with_sampling(
        &tif,
        "EPSG:3031",
        &gt,
        width,
        height,
        &[3, 4],
        &SamplingPattern::sixteen_point(),
    );
}

#[test]
fn coverage_mosaic_overlap_wgs84() {
    let temp = TempDir::new().unwrap();
    let p1 = temp.path().join("tile1_4326.tif");
    let p2 = temp.path().join("tile2_4326.tif");

    // Two WGS84 tiles overlapping by 20% in latitude (10 of 50 px) and 20% in longitude (10 of 50 px).
    // Using a dyadic pixel step (1/64 = 0.015625) guarantees exact IEEE-754 floating-point representation
    // with zero round-off discrepancy across adjacent tile coordinate offsets.
    let (width, height) = (50u32, 50u32);
    let step = 1.0 / 64.0;
    let gt1 = GeoTransform {
        c0: 10.0,
        a: step,
        b: 0.0,
        f0: 50.0,
        d: 0.0,
        e: -step,
    };
    let gt2 = GeoTransform {
        c0: 10.0 + 40.0 * step, // offset 40 px in X -> overlap is 10 px = 20%
        a: step,
        b: 0.0,
        f0: 50.0 - 40.0 * step, // offset 40 px in Y -> overlap is 10 px = 20%
        d: 0.0,
        e: -step,
    };

    write_geotiff_constant(&p1, width, height, &gt1, &geographic_geokeys(4326), 10.0);
    write_geotiff_constant(&p2, width, height, &gt2, &geographic_geokeys(4326), 30.0);

    let paths = vec![p1, p2];
    // |union| = 50*50 + 50*50 - 10*10 = 4900 pixels
    let union_pixels = 4900.0;

    // 1. Cutline (Voronoi bisector)
    {
        let mosaic =
            Arc::new(MosaicReader::open(&paths, None, None, OverlapRule::Cutline).unwrap());
        let mut config =
            MultiResolutionConfig::new(vec![8]).with_transfer(TransferMode::AssignCenters);
        config.overlap_rule = OverlapRule::Cutline;
        let mut streamer = MultiScanHorizonStreamer::new_mosaic(mosaic, &config).unwrap();

        let mut emitted: HashMap<u64, f64> = HashMap::new();
        while !streamer.is_finished() {
            let batch = streamer.fetch_next_batch(512).unwrap();
            if batch.is_empty() && streamer.is_finished() {
                break;
            }
            for rec in batch {
                assert!(
                    emitted.insert(rec.cell_id, rec.accumulator.count).is_none(),
                    "Cutline: duplicate cell emission {:x}",
                    rec.cell_id
                );
            }
        }
        let total: f64 = emitted.values().sum();
        assert!(
            (total - union_pixels).abs() < 1e-6,
            "Cutline must count every pixel in union exactly once: got {total}, expected {union_pixels}"
        );
    }

    // 2. First (Tile 1 takes precedence in overlap)
    {
        let mosaic = Arc::new(MosaicReader::open(&paths, None, None, OverlapRule::First).unwrap());
        let mut config =
            MultiResolutionConfig::new(vec![8]).with_transfer(TransferMode::AssignCenters);
        config.overlap_rule = OverlapRule::First;
        let mut streamer = MultiScanHorizonStreamer::new_mosaic(mosaic, &config).unwrap();

        let mut emitted: HashMap<u64, (f64, f64)> = HashMap::new();
        while !streamer.is_finished() {
            let batch = streamer.fetch_next_batch(512).unwrap();
            if batch.is_empty() && streamer.is_finished() {
                break;
            }
            for rec in batch {
                assert!(
                    emitted
                        .insert(rec.cell_id, (rec.accumulator.count, rec.accumulator.mean()))
                        .is_none(),
                    "First: duplicate cell emission {:x}",
                    rec.cell_id
                );
            }
        }
        let total: f64 = emitted.values().map(|(c, _)| *c).sum();
        assert!(
            (total - union_pixels).abs() < 1e-6,
            "First must count every pixel in union exactly once: got {total}, expected {union_pixels}"
        );

        // In overlap region (cols 40..50, rows 40..50 of Tile 1), Tile 1 takes precedence -> mean = 10.0
        let (ov_lon, ov_lat) = gt1.pixel_center_to_coord(45, 45);
        let overlap_cell: u64 = LatLng::new(ov_lat, ov_lon)
            .unwrap()
            .to_cell(Resolution::Eight)
            .into();
        let (_, mean) = emitted
            .get(&overlap_cell)
            .expect("overlap cell must be present");
        assert!(
            (mean - 10.0).abs() < 1e-6,
            "First: overlap region cell should have Tile 1 value (10.0), got {mean}"
        );
    }

    // 3. Average (Accumulate all observations across tiles into target H3 cell)
    {
        let mosaic =
            Arc::new(MosaicReader::open(&paths, None, None, OverlapRule::Average).unwrap());
        let mut config =
            MultiResolutionConfig::new(vec![8]).with_transfer(TransferMode::AssignCenters);
        config.overlap_rule = OverlapRule::Average;
        let mut streamer = MultiScanHorizonStreamer::new_mosaic(mosaic, &config).unwrap();

        let mut emitted: HashMap<u64, (f64, f64)> = HashMap::new();
        while !streamer.is_finished() {
            let batch = streamer.fetch_next_batch(512).unwrap();
            if batch.is_empty() && streamer.is_finished() {
                break;
            }
            for rec in batch {
                assert!(
                    emitted
                        .insert(rec.cell_id, (rec.accumulator.count, rec.accumulator.mean()))
                        .is_none(),
                    "Average: duplicate cell emission {:x}",
                    rec.cell_id
                );
            }
        }

        // Semantics note:
        // As defined in `src/raster/mosaic.rs` (line 464) and tested in `tests/it/mosaic.rs`,
        // `OverlapRule::Average` does not discard duplicate coverage pixels at chunk level; it accumulates
        // all observations from both tiles into the H3 cell accumulators.
        // Thus, total accumulated observations across both tiles equals 50*50 + 50*50 = 5000.
        let total_accumulated: f64 = emitted.values().map(|(c, _)| *c).sum();
        let expected_accumulated = (width * height * 2) as f64;
        assert!(
            (total_accumulated - expected_accumulated).abs() < 1e-6,
            "Average must accumulate all tile observations: got {total_accumulated}, expected {expected_accumulated}"
        );

        // A cell strictly in the interior of the overlap region receives equal contributions
        // from Tile 1 (10.0) and Tile 2 (30.0) -> mean = 20.0
        let (ov_lon, ov_lat) = gt1.pixel_center_to_coord(45, 45);
        let overlap_cell: u64 = LatLng::new(ov_lat, ov_lon)
            .unwrap()
            .to_cell(Resolution::Eight)
            .into();
        let (_, mean) = emitted
            .get(&overlap_cell)
            .expect("overlap cell must be present");
        assert!(
            (mean - 20.0).abs() < 1e-6,
            "Average: overlap cell should have averaged value (20.0), got {mean}"
        );

        // A cell strictly in Tile 1 non-overlap -> mean = 10.0
        let (t1_lon, t1_lat) = gt1.pixel_center_to_coord(15, 15);
        let tile1_cell: u64 = LatLng::new(t1_lat, t1_lon)
            .unwrap()
            .to_cell(Resolution::Eight)
            .into();
        let (_, mean1) = emitted
            .get(&tile1_cell)
            .expect("tile 1 non-overlap cell must be present");
        assert!(
            (mean1 - 10.0).abs() < 1e-6,
            "Average: tile 1 non-overlap cell should have value 10.0, got {mean1}"
        );

        // A cell strictly in Tile 2 non-overlap -> mean = 30.0
        let (t2_lon, t2_lat) = gt2.pixel_center_to_coord(35, 35);
        let tile2_cell: u64 = LatLng::new(t2_lat, t2_lon)
            .unwrap()
            .to_cell(Resolution::Eight)
            .into();
        let (_, mean2) = emitted
            .get(&tile2_cell)
            .expect("tile 2 non-overlap cell must be present");
        assert!(
            (mean2 - 30.0).abs() < 1e-6,
            "Average: tile 2 non-overlap cell should have value 30.0, got {mean2}"
        );
    }
}

// ---------------------------------------------------------------------------------------------
// 4. WKB capacity across every resolution
// ---------------------------------------------------------------------------------------------

#[test]
fn wkb_buffer_capacity_all_resolutions_pentagons_and_icosahedron_edges() {
    let mut buf: WkbBuf = [0u8; WKB_BUF_LEN];
    let mut max_len_seen = 0usize;
    let mut max_verts_seen = 0usize;

    for r in 0..=15u8 {
        let res = Resolution::try_from(r).unwrap();
        // The 12 icosahedron vertices are the pentagon base-cell centers.
        for base in CellIndex::base_cells().filter(|b| b.is_pentagon()) {
            let pent = base.center_child(res).expect("pentagon child");
            assert!(pent.is_pentagon());
            // grid_disk(2) around the icosahedron vertex covers the pentagon and the
            // distorted hexagons whose edges cross icosahedron edges.
            for cell in pent.grid_disk::<Vec<_>>(2) {
                let n = cell.boundary().len();
                let need = 13 + 16 * (n + 1);
                assert!(
                    n <= 10,
                    "res {r} cell {cell}: {n} boundary vertices exceeds h3o MAX_BNDRY_VERTS"
                );
                assert!(
                    need <= WKB_BUF_LEN,
                    "res {r} cell {cell}: WKB needs {need} bytes > WKB_BUF_LEN {WKB_BUF_LEN}"
                );
                let len = cell_to_wkb(cell, &mut buf);
                assert!(len <= WKB_BUF_LEN);
                let lngs = cell.boundary().iter().map(|v| v.lng()).collect::<Vec<_>>();
                let span = lngs.iter().cloned().fold(f64::NEG_INFINITY, f64::max)
                    - lngs.iter().cloned().fold(f64::INFINITY, f64::min);
                if span > 180.0 {
                    // Antimeridian cells are split into a MultiPolygon (6); the
                    // res-0 pole cells in these disks are polar-cap Polygons (3).
                    let kind = u32::from_le_bytes(buf[1..5].try_into().unwrap());
                    assert!(
                        kind == 6 || (kind == 3 && r == 0),
                        "res {r} cell {cell}: type {kind}"
                    );
                    continue;
                }
                assert_eq!(len, need, "res {r} cell {cell}: unexpected WKB length");

                // Structural checks: point count, closed ring.
                let num_points = u32::from_le_bytes(buf[9..13].try_into().unwrap()) as usize;
                assert_eq!(num_points, n + 1);
                let first = &buf[13..29];
                let last = &buf[len - 16..len];
                assert_eq!(first, last, "ring must be closed");

                max_len_seen = max_len_seen.max(len);
                max_verts_seen = max_verts_seen.max(n);
            }
        }
    }

    // Class III pentagons really do reach 10 vertices / 189 bytes; make sure the test saw them.
    assert_eq!(max_verts_seen, 10);
    assert_eq!(max_len_seen, 189);
    assert!(max_len_seen <= WKB_BUF_LEN);
}

#[test]
fn ground_area_scan_matches_independent_integration_after_spill() {
    use dggs_stream_core::aggregator::multi_horizon::area_continuous::scan_ground_area;
    use dggs_stream_core::grid::GridKind;

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("two-latitudes.tif");
    let gt = GeoTransform::from_gdal_array([-110.0, 0.2, 0.0, 60.0, 0.0, -0.1]);
    let width = 1024;
    crate::helpers::TestGeoTiffBuilder::new(width, 2)
        .origin(gt.c0, gt.f0)
        .pixel_size_xy(gt.a, -gt.e)
        .epsg(4326)
        .gdal_nodata("1")
        .write_fn(&path, |col, row| 1.0 + ((row * width + col) % 97) as f32)
        .unwrap();

    // Midpoint quadrature of the ellipsoid surface element, independent of
    // the production rectangle antiderivative.
    let row_area = |row: u32| {
        let f = 1.0 / 298.257223563;
        let e2 = f * (2.0 - f);
        let dlat = -gt.e / 1000.0;
        (0..1000)
            .map(|i| {
                let lat =
                    (gt.f0 + f64::from(row) * gt.e - (f64::from(i) + 0.5) * dlat).to_radians();
                WGS84_A.powi(2) * (1.0 - e2) * lat.cos() / (1.0 - e2 * lat.sin().powi(2)).powi(2)
                    * dlat.to_radians()
                    * gt.a.to_radians()
            })
            .sum::<f64>()
    };
    for (grid, resolution) in [
        (GridKind::H3, 4),
        (GridKind::S2, 8),
        (GridKind::Healpix, 8),
        (GridKind::A5, 8),
    ] {
        let mut config = MultiResolutionConfig::single(resolution).with_grid(grid);
        config.aggregation_budget_bytes = 64 * 1024;
        config.min_count = Some(2.0);
        let mut expected = HashMap::<u64, (usize, f64, f64)>::new();
        for row in 0..2 {
            let area = row_area(row);
            for col in 0..width {
                let value = 1.0 + f64::from((row * width + col) % 97);
                if value == 1.0 {
                    continue;
                }
                let (lon, lat) = gt.pixel_center_to_coord(col as usize, row as usize);
                let id = grid.cell_at(lat, lon, resolution).unwrap();
                let entry = expected.entry(id).or_default();
                entry.0 += 1;
                entry.1 += area;
                entry.2 += value * area;
            }
        }
        assert!(expected.values().any(|entry| entry.0 == 1));
        expected.retain(|_, entry| entry.0 >= 2);
        let mut stream =
            scan_ground_area(GeoTiffStreamReader::open(&path).unwrap(), &config).unwrap();
        while !stream.is_finished() {
            for record in stream.fetch_next_batch(64).unwrap() {
                let (count, area, sum) = expected.remove(&record.cell_id).unwrap();
                let acc = record.accumulator;
                assert_eq!(acc.pixel_count(), count as f64);
                assert!((acc.retained_area_m2() - area).abs() < area * 1e-10);
                assert!((acc.area_weighted_sum() - sum).abs() < sum * 1e-10);
                assert!((acc.area_stats().mean() - sum / area).abs() < 1e-8);
            }
        }
        assert!(expected.is_empty(), "{grid:?}");
        assert!(stream.spill_run_count() > 0, "{grid:?}");
    }
}

#[test]
fn categorical_ground_area_scan_matches_independent_integration_after_spill() {
    use dggs_stream_core::aggregator::multi_horizon::area_categorical::scan_ground_area_categorical;
    use dggs_stream_core::aggregator::remap::CategoryRemapper;
    use dggs_stream_core::grid::GridKind;
    use std::collections::BTreeMap;

    // Classes 1-6 over two rows 10° apart; class 0 is NoData and the remap merges 6
    // into 5 and drops 4.
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("two-latitude-classes.tif");
    let gt = GeoTransform::from_gdal_array([-110.0, 0.2, 0.0, 60.0, 0.0, -10.0]);
    let width = 1024;
    let class_of = |col: u32, row: u32| ((row * width + col) * 7 % 13 % 7) as u8;
    crate::helpers::TestGeoTiffBuilder::new(width, 2)
        .origin(gt.c0, gt.f0)
        .pixel_size_xy(gt.a, -gt.e)
        .epsg(4326)
        .gdal_nodata("0")
        .write_fn(&path, class_of)
        .unwrap();
    let remap = |class: i64| match class {
        6 => Some(5),
        4 => None,
        c => Some(c),
    };

    // Midpoint quadrature of the ellipsoid surface element, independent of the
    // production rectangle antiderivative (fine enough for 10° rows).
    let row_area = |row: u32| {
        let f = 1.0 / 298.257223563;
        let e2 = f * (2.0 - f);
        let dlat = -gt.e / 20000.0;
        (0..20000)
            .map(|i| {
                let lat =
                    (gt.f0 + f64::from(row) * gt.e - (f64::from(i) + 0.5) * dlat).to_radians();
                WGS84_A.powi(2) * (1.0 - e2) * lat.cos() / (1.0 - e2 * lat.sin().powi(2)).powi(2)
                    * dlat.to_radians()
                    * gt.a.to_radians()
            })
            .sum::<f64>()
    };
    for (grid, resolution) in [(GridKind::H3, 2), (GridKind::S2, 6), (GridKind::Healpix, 6)] {
        let mut config = MultiResolutionConfig::single(resolution).with_grid(grid);
        config.aggregation_budget_bytes = 64 * 1024;
        config.min_count = Some(2.0);
        config.remapper = Some(CategoryRemapper::parse("6: 5, 4: null").unwrap().into_arc());
        let mut expected = HashMap::<u64, (f64, BTreeMap<i64, f64>)>::new();
        for row in 0..2 {
            let area = row_area(row);
            for col in 0..width {
                let class = class_of(col, row);
                let Some(class) = (class != 0).then_some(i64::from(class)).and_then(remap) else {
                    continue;
                };
                let (lon, lat) = gt.pixel_center_to_coord(col as usize, row as usize);
                let id = grid.cell_at(lat, lon, resolution).unwrap();
                let entry = expected.entry(id).or_default();
                entry.0 += 1.0;
                *entry.1.entry(class).or_default() += area;
            }
        }
        // Both rows reach some cells: their pixels count alike but weigh differently.
        assert!(expected.values().any(|(count, _)| *count < 2.0));
        expected.retain(|_, (count, _)| *count >= 2.0);
        let mut stream =
            scan_ground_area_categorical(GeoTiffStreamReader::open(&path).unwrap(), &config)
                .unwrap();
        while !stream.is_finished() {
            for record in stream.fetch_next_batch(64).unwrap() {
                let (count, areas) = expected.remove(&record.cell_id).unwrap();
                let acc = record.accumulator;
                assert_eq!(acc.pixel_count(), count);
                let total: f64 = areas.values().sum();
                assert!((acc.retained_area_m2() - total).abs() < total * 1e-10);
                let mut got = BTreeMap::new();
                acc.class_areas().for_each_class(|class, area| {
                    got.insert(class, area);
                });
                assert_eq!(
                    got.keys().collect::<Vec<_>>(),
                    areas.keys().collect::<Vec<_>>()
                );
                for (class, area) in &areas {
                    assert!((got[class] - area).abs() < area * 1e-10, "{grid:?} {class}");
                }
                let (majority, area, fraction) = acc.majority();
                let want = areas.values().copied().fold(0.0, f64::max);
                assert!((area - want).abs() < want * 1e-10);
                assert!((fraction - want / total).abs() < 1e-10);
                assert!((areas[&majority] - want).abs() < want * 1e-10);
            }
        }
        assert!(expected.is_empty(), "{grid:?}");
        assert!(stream.spill_run_count() > 0, "{grid:?}");
    }
}

#[test]
fn categorical_ground_area_overlay_matches_continuous_overlay_of_class_indicators() {
    use dggs_stream_core::aggregator::area_accumulator::AreaAccumulator;
    use dggs_stream_core::aggregator::area_categorical::CategoricalAreaAccumulator;
    use dggs_stream_core::aggregator::remap::CategoryRemapper;
    use dggs_stream_core::transfer::{
        scan_ground_area_categorical_overlay, scan_ground_area_overlay, TransferMode,
    };
    use std::collections::BTreeMap;

    // Classes 1-3 in irregular patches at 50°N (NoData 9), and an indicator raster of
    // class 2 with the same NoData pixels. Each cell's class areas must be what the
    // continuous overlay measures on the same traced polygons.
    let dir = TempDir::new().unwrap();
    let classes = dir.path().join("classes.tif");
    let indicator = dir.path().join("indicator.tif");
    let (width, height) = (96, 64);
    let class_of = |col: u32, row: u32| -> u8 {
        if (col + 2 * row).is_multiple_of(11) {
            9
        } else {
            1 + ((col / 5 + row / 3) % 3) as u8
        }
    };
    for (path, value) in [
        (
            &classes,
            &(|c, r| class_of(c, r)) as &dyn Fn(u32, u32) -> u8,
        ),
        (
            &indicator,
            &(|c, r| match class_of(c, r) {
                9 => 9,
                2 => 1,
                _ => 0,
            }),
        ),
    ] {
        crate::helpers::TestGeoTiffBuilder::new(width, height)
            .origin(10.0, 50.0)
            .pixel_size_xy(0.01, 0.01)
            .epsg(4326)
            .gdal_nodata("9")
            .write_fn(path, value)
            .unwrap();
    }
    let mut config = MultiResolutionConfig::single(7);
    config.transfer = TransferMode::OVERLAY;
    let continuous = |path: &Path| -> BTreeMap<u64, AreaAccumulator> {
        scan_ground_area_overlay(GeoTiffStreamReader::open(path).unwrap(), &config)
            .unwrap()
            .map(|row| {
                let (_, id, acc) = row.unwrap();
                (id, acc)
            })
            .collect()
    };
    let categorical =
        |config: &MultiResolutionConfig| -> BTreeMap<u64, CategoricalAreaAccumulator> {
            scan_ground_area_categorical_overlay(
                GeoTiffStreamReader::open(&classes).unwrap(),
                config,
            )
            .unwrap()
            .map(|row| {
                let (_, id, acc) = row.unwrap();
                (id, acc)
            })
            .collect()
        };
    let values = continuous(&classes);
    let class_2 = continuous(&indicator);
    let cells = categorical(&config);
    assert!(cells.len() > 20, "{} cells", cells.len());
    assert_eq!(
        cells.keys().collect::<Vec<_>>(),
        values.keys().collect::<Vec<_>>()
    );
    let close = |a: f64, b: f64| (a - b).abs() <= 1e-9 * b.abs().max(1.0);
    let mut mixed = 0;
    for (id, acc) in &cells {
        let value = &values[id];
        assert!(close(acc.pixel_count(), value.pixel_count()), "{id:x}");
        assert!(
            close(acc.retained_area_m2(), value.retained_area_m2()),
            "{id:x}"
        );
        let mut weighted = 0.0;
        acc.class_areas()
            .for_each_class(|class, area| weighted += class as f64 * area);
        assert!(close(weighted, value.area_weighted_sum()), "{id:x}");
        let area_2 = acc.class_areas().get_class_count(2);
        assert!(close(area_2, class_2[id].area_weighted_sum()), "{id:x}");
        mixed += usize::from(acc.class_areas().unique_classes() > 1);
    }
    assert!(mixed > 5, "only {mixed} cells hold several classes");

    // Remapping 3 to 2 adds class 3's area to class 2's.
    let mut remapped = config.clone();
    remapped.remapper = Some(CategoryRemapper::parse("3: 2").unwrap().into_arc());
    for (id, acc) in categorical(&remapped) {
        let before = cells[&id].class_areas();
        let want = before.get_class_count(2) + before.get_class_count(3);
        assert!(close(acc.class_areas().get_class_count(2), want), "{id:x}");
        assert_eq!(acc.class_areas().get_class_count(3), 0.0);
        assert!(close(acc.retained_area_m2(), cells[&id].retained_area_m2()));
    }
}

#[test]
fn categorical_ground_area_overlay_keeps_fully_valid_cells_at_full_coverage() {
    use dggs_stream_core::transfer::{scan_ground_area_categorical_overlay, TransferMode};
    use std::collections::BTreeSet;

    // Several classes and no NoData: every cell's retained area is its covered area, so a
    // coverage threshold of 1 keeps every cell, however the class areas were summed. With
    // NoData pixels, the cells they reach are dropped.
    let dir = TempDir::new().unwrap();
    for (name, nodata_every) in [("full.tif", None), ("holes.tif", Some(37u32))] {
        let path = dir.path().join(name);
        crate::helpers::TestGeoTiffBuilder::new(96, 64)
            .origin(0.1, 0.17)
            .pixel_size_xy(0.0001, 0.0001)
            .epsg(4326)
            .gdal_nodata("0")
            .write_fn(&path, |c: u32, r: u32| -> u8 {
                if nodata_every.is_some_and(|n| (c * 64 + r).is_multiple_of(n)) {
                    0
                } else {
                    1 + ((c / 3 + r / 2) % 4) as u8
                }
            })
            .unwrap();
        let cells = |threshold: Option<f64>| -> BTreeSet<u64> {
            let mut config = MultiResolutionConfig::new(vec![10, 11]);
            config.transfer = TransferMode::OVERLAY;
            config.valid_coverage_threshold = threshold;
            scan_ground_area_categorical_overlay(GeoTiffStreamReader::open(&path).unwrap(), &config)
                .unwrap()
                .map(|row| row.unwrap().1)
                .collect()
        };
        let all = cells(None);
        let full = cells(Some(1.0));
        assert!(all.len() > 20, "{name}: {} cells", all.len());
        if nodata_every.is_none() {
            assert_eq!(
                full, all,
                "{name}: fully valid cells dropped at full coverage"
            );
        } else {
            assert!(full.is_subset(&all) && full.len() < all.len(), "{name}");
            assert!(!full.is_empty(), "{name}: every cell dropped");
        }
    }
}

#[test]
fn ground_area_scan_latches_weight_overflow() {
    use dggs_stream_core::aggregator::multi_horizon::area_continuous::scan_ground_area;

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("overflow.tif");
    crate::helpers::TestGeoTiffBuilder::new(1, 1)
        .origin(0.0, 1.0)
        .pixel_size(1.0)
        .epsg(4326)
        .write_constant(&path, f64::MAX)
        .unwrap();
    let mut stream = scan_ground_area(
        GeoTiffStreamReader::open(&path).unwrap(),
        &MultiResolutionConfig::single(5),
    )
    .unwrap();
    for _ in 0..2 {
        let error = stream.fetch_next_batch(1).unwrap_err();
        assert!(
            error.to_string().contains("overflowing area-weighted"),
            "{error}"
        );
    }
}

#[test]
fn ground_area_scan_rejects_sums_that_overflow_across_windows() {
    use dggs_stream_core::aggregator::multi_horizon::area_continuous::scan_ground_area;
    use dggs_stream_core::grid::GridKind;

    // One valid 0.125° pixel per row, one row per strip (and so per window),
    // both in the same S2 face cell. Each weighted sum (~1e308) fits in f64;
    // only the merged cell overflows.
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("cross-window-overflow.tif");
    let width = 2048;
    crate::helpers::TestGeoTiffBuilder::new(width, 2)
        .origin(-128.0, 0.125)
        .pixel_size(0.125)
        .epsg(4326)
        .gdal_nodata("0")
        .write_fn(&path, |col, _| if col == 1024 { 5e299f64 } else { 0.0 })
        .unwrap();
    let config = MultiResolutionConfig::single(0).with_grid(GridKind::S2);
    let mut stream = scan_ground_area(GeoTiffStreamReader::open(&path).unwrap(), &config).unwrap();
    let mut outcome = Ok(Vec::new());
    while !stream.is_finished() {
        match stream.fetch_next_batch(64) {
            Ok(records) => outcome.as_mut().unwrap().extend(records),
            Err(error) => {
                outcome = Err(error);
                break;
            }
        }
    }
    match outcome {
        Ok(records) => panic!(
            "expected an overflow error, got means {:?}",
            records
                .iter()
                .map(|r| r.accumulator.area_stats().mean())
                .collect::<Vec<_>>()
        ),
        Err(error) => assert!(error.to_string().contains("overflow"), "{error}"),
    }
    // The failure is latched for later reads.
    assert!(stream.fetch_next_batch(64).is_err());
}

#[test]
fn ground_area_scan_reads_a_last_row_that_rounds_past_the_pole() {
    use dggs_stream_core::aggregator::multi_horizon::area_continuous::scan_ground_area;
    use dggs_stream_core::raster::ground_area::wgs84_rectangle_area;

    // 0.15° rows ending nominally at 90°S: stepping from the last row's
    // northern edge gives a southern edge of -90.00000000000001.
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("south-pole.tif");
    let (step, rows, cols) = (0.15, 2u32, 8u32);
    let north = -90.0 + f64::from(rows) * step;
    crate::helpers::TestGeoTiffBuilder::new(cols, rows)
        .origin(0.0, north)
        .pixel_size(step)
        .epsg(4326)
        .write_constant(&path, 2.0f32)
        .unwrap();
    let mut stream = scan_ground_area(
        GeoTiffStreamReader::open(&path).unwrap(),
        &MultiResolutionConfig::single(2),
    )
    .unwrap();
    let (mut pixels, mut area) = (0.0, 0.0);
    while !stream.is_finished() {
        for record in stream.fetch_next_batch(64).unwrap() {
            pixels += record.accumulator.pixel_count();
            area += record.accumulator.retained_area_m2();
            assert_eq!(record.accumulator.area_stats().mean(), 2.0);
        }
    }
    assert_eq!(pixels, f64::from(rows * cols));
    let expected = wgs84_rectangle_area(0.0, -90.0, f64::from(cols) * step, north).unwrap();
    assert!(
        (area - expected).abs() < expected * 1e-9,
        "{area} vs {expected}"
    );
}

#[test]
fn ground_area_scan_reads_crs_overrides_like_the_resolver() {
    use dggs_stream_core::aggregator::multi_horizon::area_continuous::scan_ground_area;
    use dggs_stream_core::aggregator::multi_horizon::plan_partitions;

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("no-crs.tif");
    crate::helpers::TestGeoTiffBuilder::new(4, 4)
        .origin(10.0, 10.0)
        .pixel_size(0.1)
        .with_geokeys(false)
        .write_constant(&path, 1.0f32)
        .unwrap();
    let open = || GeoTiffStreamReader::open(&path).unwrap();
    for crs in [
        "EPSG:4326",
        "EPSG: 4326",
        "epsg:4326",
        " 4326 ",
        "EPSG:04326",
    ] {
        let mut config = MultiResolutionConfig::single(3);
        config.custom_crs = Some(crs.into());
        assert!(scan_ground_area(open(), &config).is_ok(), "{crs}");
    }
    // Any other CRS the resolver reads weighs its pixels too; without one there is none.
    for crs in ["EPSG:4269", "+proj=longlat +datum=WGS84", "EPSG:32632"] {
        let mut config = MultiResolutionConfig::single(3);
        config.custom_crs = Some(crs.into());
        assert!(scan_ground_area(open(), &config).is_ok(), "{crs}");
    }
    assert!(scan_ground_area(open(), &MultiResolutionConfig::single(3)).is_err());

    // Partitioned center scans open (boundary cells merge with
    // `GroundAreaKernel::partial_merger`), also through the batch reader, which then
    // needs the merge keys. Overlay has no partial-state output and refuses partitions.
    let mut config = MultiResolutionConfig::single(3);
    config.custom_crs = Some("EPSG:4326".into());
    let mosaic = MosaicReader::open(
        std::slice::from_ref(&path),
        None,
        Some("EPSG:4326"),
        OverlapRule::Cutline,
    )
    .unwrap();
    config.partition = Some(plan_partitions(&mosaic, 1).unwrap()[0].clone());
    assert!(scan_ground_area(open(), &config).is_ok());
    let batch_reader = |projection| {
        dggs_stream_core::columnar::ground_area::GroundAreaBatchReader::open(
            open(),
            &config,
            projection,
            64,
            None,
        )
    };
    assert!(batch_reader(vec![0, 2]).is_ok());
    let error = batch_reader(vec![0]).err().unwrap();
    assert!(error.to_string().contains("'resolution'"), "{error}");
    config.transfer = TransferMode::OVERLAY;
    let error = dggs_stream_core::transfer::scan_ground_area_overlay(open(), &config)
        .err()
        .unwrap();
    assert!(error.to_string().contains("partitioned"), "{error}");
}

/// Every row of a ground-area reader as (cell id, pixel count, area, sum, mean).
fn ground_area_rows(
    reader: dggs_stream_core::columnar::ground_area::GroundAreaBatchReader,
) -> Vec<(u64, f64, f64, f64, f64)> {
    use dggs_stream_core::columnar::ColumnArray;
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch.unwrap();
        let [ColumnArray::UInt64 { values: ids, .. }, ColumnArray::Float64 { values: n, .. }, ColumnArray::Float64 { values: area, .. }, ColumnArray::Float64 { values: sum, .. }, ColumnArray::Float64 { values: mean, .. }] =
            batch.columns.as_slice()
        else {
            panic!("unexpected projected columns");
        };
        for i in 0..batch.num_rows {
            rows.push((ids[i], n[i], area[i], sum[i], mean[i]));
        }
    }
    rows
}

#[test]
fn ground_area_batch_reader_reusing_a_prepared_mosaic_matches_a_direct_open() {
    use dggs_stream_core::columnar::ground_area::GroundAreaBatchReader;
    use dggs_stream_core::grid::GridKind;

    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/internal-mask.tif");
    let metadata = GeoTiffStreamReader::open(&path).unwrap().metadata;
    let gt = &metadata.geotransform;
    let (west, north) = gt.pixel_to_coord(0.0, 0.0);
    let (east, south) = gt.pixel_to_coord(f64::from(metadata.width), f64::from(metadata.height));
    let (min_lon, max_lon) = (west.min(east), west.max(east));
    let (min_lat, max_lat) = (south.min(north), south.max(north));
    // The whole raster, then its western half.
    let half = [min_lon, min_lat, (min_lon + max_lon) / 2.0, max_lat];
    let mut seen_rows = Vec::new();
    for grid in GridKind::ALL {
        for bbox in [None, Some(half)] {
            let mut config = MultiResolutionConfig::single(match grid {
                GridKind::H3 => 10,
                GridKind::A5 => 16,
                GridKind::S2 => 16,
                GridKind::Healpix => 15,
            })
            .with_grid(grid);
            config.bbox = bbox;
            let projection = vec![0, 3, 4, 5, 6];
            let direct = ground_area_rows(
                GroundAreaBatchReader::open(
                    GeoTiffStreamReader::open(&path).unwrap(),
                    &config,
                    projection.clone(),
                    64,
                    None,
                )
                .unwrap(),
            );
            let mosaic = Arc::new(
                MosaicReader::from_single_reader(
                    GeoTiffStreamReader::open(&path).unwrap(),
                    bbox,
                    None,
                )
                .unwrap(),
            );
            let reused = ground_area_rows(
                GroundAreaBatchReader::open_mosaic(mosaic, &config, projection, 64, None).unwrap(),
            );
            assert!(!direct.is_empty(), "{grid:?} {bbox:?}");
            assert_eq!(direct, reused, "{grid:?} {bbox:?}");
            seen_rows.push((grid, bbox.is_some(), direct.len()));
        }
    }
    // The western half keeps fewer cells than the whole raster on every grid.
    for pair in seen_rows.chunks(2) {
        assert!(pair[1].2 < pair[0].2, "{pair:?}");
    }
}

#[test]
fn stereographic_inverse_rejects_only_the_opposite_pole() {
    for (code, sign) in [(3413, 1.0), (3031, -1.0)] {
        let tf = CrsTransformer::from_crs_or_epsg(Some(code), None).unwrap();
        let (x, y) = tf.wgs84_to_source(0.0, 90.0 * sign).unwrap();
        assert!(x.hypot(y) < 1e-6);
        assert!(tf.wgs84_to_source(0.0, -90.0 * sign).is_err());
        assert!(tf.wgs84_to_source(0.0, -89.0 * sign).is_ok());
    }
    // Projections that show both poles keep both.
    let utm = CrsTransformer::from_crs_or_epsg(Some(32633), None).unwrap();
    for lat in [90.0, -90.0] {
        assert!(utm.wgs84_to_source(15.0, lat).unwrap().1 * lat > 0.0);
    }
}
