//! GeoTIFF Metadata, GeoKey Directory, and CRS Extraction
//!
//! Parses TIFF tags and GeoTIFF directory keys to extract affine geotransforms,
//! NoData values, and coordinate reference systems (EPSG codes and PROJ projection strings).

use std::collections::HashMap;
use std::io::{Read, Seek};
use tiff::decoder::Decoder;
use tiff::tags::Tag;

use crate::copc::header::extract_horizontal_epsg_from_wkt;
use crate::crs::transformer::parse_epsg_code;
use crate::error::{DggsStreamError, Result};
use crate::raster::geotransform::GeoTransform;

/// Helper: GeoKey 1025 GTRasterTypeGeoKey: 1 = RasterPixelIsArea (default), 2 = RasterPixelIsPoint
#[inline]
fn raster_type_is_point(keys: &[u16]) -> bool {
    keys.as_chunks::<4>()
        .0
        .iter()
        .skip(1)
        .any(|k| k[0] == 1025 && k[1] == 0 && k[3] == 2)
}

/// Extract affine geotransform from TIFF ModelTransformationTag or ModelTiepointTag / ModelPixelScaleTag.
/// If GeoKey 1025 (`GTRasterTypeGeoKey`) indicates `RasterPixelIsPoint` (2), the origin is shifted
/// by `-0.5 * (a + b)` and `-0.5 * (d + e)` to conform to GDAL's `PixelIsArea` convention.
pub fn extract_geotransform<R: Read + Seek>(decoder: &mut Decoder<R>) -> Result<GeoTransform> {
    let matrix_res = decoder
        .get_tag_f64_vec(Tag::ModelTransformationTag)
        .or_else(|_| decoder.get_tag_f64_vec(Tag::Unknown(34264)));
    let mut gt = if let Ok(matrix) = matrix_res {
        if let Some(gt) = GeoTransform::from_model_transformation(&matrix) {
            gt
        } else {
            return Err(DggsStreamError::InvalidParameter(
                "GeoTIFF has no georeferencing tags (ModelTransformationTag or ModelTiepointTag+ModelPixelScaleTag); cannot map pixels to coordinates".into(),
            ));
        }
    } else {
        let tiepoint_res = decoder
            .get_tag_f64_vec(Tag::ModelTiepointTag)
            .or_else(|_| decoder.get_tag_f64_vec(Tag::Unknown(33922)));
        let scale_res = decoder
            .get_tag_f64_vec(Tag::ModelPixelScaleTag)
            .or_else(|_| decoder.get_tag_f64_vec(Tag::Unknown(33550)));

        if let (Ok(tiepoint), Ok(scale)) = (tiepoint_res, scale_res) {
            if let Some(gt) = GeoTransform::from_tiepoint_and_scale(&tiepoint, &scale) {
                gt
            } else {
                return Err(DggsStreamError::InvalidParameter(
                    "GeoTIFF has no georeferencing tags (ModelTransformationTag or ModelTiepointTag+ModelPixelScaleTag); cannot map pixels to coordinates".into(),
                ));
            }
        } else {
            return Err(DggsStreamError::InvalidParameter(
                "GeoTIFF has no georeferencing tags (ModelTransformationTag or ModelTiepointTag+ModelPixelScaleTag); cannot map pixels to coordinates".into(),
            ));
        }
    };

    // GeoKey 1025 GTRasterTypeGeoKey: 1 = PixelIsArea (default), 2 = PixelIsPoint
    let keys_res = decoder
        .get_tag_u16_vec(Tag::GeoKeyDirectoryTag)
        .or_else(|_| decoder.get_tag_u16_vec(Tag::Unknown(34735)));
    if let Ok(keys) = keys_res {
        if raster_type_is_point(&keys) {
            // Tiepoint refers to the pixel center: move the origin to the pixel corner.
            gt.c0 -= 0.5 * (gt.a + gt.b);
            gt.f0 -= 0.5 * (gt.d + gt.e);
        }
    }

    // A non-finite or singular affine would surface later as whole-globe
    // bounds or an empty footprint; reject it here with a clear message.
    if !gt.is_valid() {
        return Err(DggsStreamError::InvalidParameter(format!(
            "GeoTIFF georeferencing is not a finite, invertible affine transform: {gt:?}"
        )));
    }

    Ok(gt)
}

/// Extract NoData value from tag 42113 / GdalNodata
pub fn extract_nodata<R: Read + Seek>(decoder: &mut Decoder<R>) -> Option<f64> {
    let s_res = decoder
        .get_tag_ascii_string(Tag::GdalNodata)
        .or_else(|_| decoder.get_tag_ascii_string(Tag::Unknown(42113)));
    if let Ok(s) = s_res {
        if let Ok(val) = s.trim().parse::<f64>() {
            return Some(val);
        }
    }
    None
}

/// Linear calibration from a stored sample to its physical value:
/// `physical = stored * scale + offset` (GDAL band `SCALE`/`OFFSET`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BandScaling {
    /// Multiplier applied to the stored value.
    pub scale: f64,
    /// Constant added after scaling.
    pub offset: f64,
}

impl BandScaling {
    /// The calibration that leaves stored values unchanged.
    pub const IDENTITY: Self = Self {
        scale: 1.0,
        offset: 0.0,
    };

    /// Whether this calibration leaves stored values unchanged.
    #[inline(always)]
    pub fn is_identity(self) -> bool {
        self == Self::IDENTITY
    }

    /// Convert a stored value to its physical value.
    #[inline(always)]
    pub fn apply(self, stored: f64) -> f64 {
        stored * self.scale + self.offset
    }
}

/// Read the value of `attr="..."` from the attribute text of one XML tag.
fn xml_attr<'a>(attrs: &'a str, attr: &str) -> Option<&'a str> {
    let mut rest = attrs;
    while let Some(i) = rest.find(attr) {
        let before_ok = i == 0 || rest.as_bytes()[i - 1].is_ascii_whitespace();
        let after = rest[i + attr.len()..].trim_start();
        if before_ok {
            if let Some(after_eq) = after.strip_prefix('=') {
                let after_eq = after_eq.trim_start();
                let quote = after_eq.chars().next()?;
                if quote == '"' || quote == '\'' {
                    let body = &after_eq[1..];
                    return body.find(quote).map(|end| &body[..end]);
                }
            }
        }
        rest = &rest[i + attr.len()..];
    }
    None
}

/// Parse per-band `SCALE`/`OFFSET` items from a GDAL_METADATA XML document
/// (TIFF tag 42112). Returns one entry per band, or an empty vector when every
/// band is uncalibrated. Items without a `sample` attribute describe the whole
/// dataset and are ignored; items for samples beyond `samples_per_pixel` are
/// rejected, as are values that are not finite numbers or a zero scale.
pub fn parse_gdal_band_scaling(xml: &str, samples_per_pixel: u16) -> Result<Vec<BandScaling>> {
    let mut bands = vec![BandScaling::IDENTITY; samples_per_pixel.max(1) as usize];
    let mut rest = xml;
    while let Some(start) = rest.find("<Item") {
        rest = &rest[start + "<Item".len()..];
        let Some(tag_end) = rest.find('>') else { break };
        let attrs = &rest[..tag_end];
        rest = &rest[tag_end + 1..];
        if attrs.ends_with('/') {
            continue;
        }
        let Some(close) = rest.find("</Item>") else {
            break;
        };
        let text = rest[..close].trim();
        rest = &rest[close..];

        let role = xml_attr(attrs, "role").or_else(|| xml_attr(attrs, "name"));
        let is_scale = role.is_some_and(|r| r.eq_ignore_ascii_case("scale"));
        let is_offset = role.is_some_and(|r| r.eq_ignore_ascii_case("offset"));
        if !is_scale && !is_offset {
            continue;
        }
        let Some(sample) = xml_attr(attrs, "sample") else {
            continue;
        };
        let band = sample
            .trim()
            .parse::<usize>()
            .ok()
            .filter(|&b| b < bands.len())
            .ok_or_else(|| {
                DggsStreamError::InvalidMetadata(format!(
                    "GDAL_METADATA {} for sample {sample:?} does not name one of the {} bands",
                    if is_scale { "SCALE" } else { "OFFSET" },
                    bands.len()
                ))
            })?;
        let value = text
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite())
            .ok_or_else(|| {
                DggsStreamError::InvalidMetadata(format!(
                    "GDAL_METADATA band {} {} is not a finite number: {text:?}",
                    band + 1,
                    if is_scale { "SCALE" } else { "OFFSET" }
                ))
            })?;
        if is_scale {
            if value == 0.0 {
                return Err(DggsStreamError::InvalidMetadata(format!(
                    "GDAL_METADATA band {} SCALE is zero",
                    band + 1
                )));
            }
            bands[band].scale = value;
        } else {
            bands[band].offset = value;
        }
    }
    if bands.iter().all(|b| b.is_identity()) {
        bands.clear();
    }
    Ok(bands)
}

/// Extract per-band scale/offset from the GDAL_METADATA tag (42112).
/// Returns an empty vector when the tag is absent or no band is calibrated.
pub fn extract_band_scaling<R: Read + Seek>(
    decoder: &mut Decoder<R>,
    samples_per_pixel: u16,
) -> Result<Vec<BandScaling>> {
    match decoder.get_tag_ascii_string(Tag::Unknown(42112)) {
        Ok(xml) => parse_gdal_band_scaling(&xml, samples_per_pixel),
        Err(_) => Ok(Vec::new()),
    }
}

/// Zero-based index of the alpha sample declared by the TIFF `ExtraSamples`
/// tag (338): the first extra sample marked associated (1) or unassociated
/// (2) alpha. Extra samples are the last `ExtraSamples.len()` samples of each
/// pixel; unspecified extra samples (0), such as a fourth NIR band, are data.
pub fn extract_alpha_sample<R: Read + Seek>(
    decoder: &mut Decoder<R>,
    samples_per_pixel: u16,
) -> Option<u16> {
    let extra = decoder.get_tag_u32_vec(Tag::ExtraSamples).ok()?;
    let first_extra = (samples_per_pixel as usize).checked_sub(extra.len())?;
    extra
        .iter()
        .position(|&kind| kind == 1 || kind == 2)
        .map(|i| (first_extra + i) as u16)
}

// GeoKey IDs (OGC GeoTIFF 1.1, 19-008r4).
const KEY_GEODETIC_CRS: u16 = 2048;
const KEY_GEODETIC_DATUM: u16 = 2050;
const KEY_PRIME_MERIDIAN: u16 = 2051;
const KEY_GEOG_ANGULAR_UNITS: u16 = 2054;
const KEY_ELLIPSOID: u16 = 2056;
/// libgeotiff/GDAL extension: Helmert datum shift to WGS84 (3 or 7 doubles).
const KEY_GEOG_TOWGS84: u16 = 2062;
const KEY_PROJECTED_CRS: u16 = 3072;
const KEY_PROJ_METHOD: u16 = 3075;
const KEY_PROJ_LINEAR_UNITS: u16 = 3076;
const KEY_PROJ_LINEAR_UNIT_SIZE: u16 = 3077;
const KEY_STD_PARALLEL_1: u16 = 3078;
const KEY_STD_PARALLEL_2: u16 = 3079;
const KEY_NAT_ORIGIN_LONG: u16 = 3080;
const KEY_NAT_ORIGIN_LAT: u16 = 3081;
const KEY_FALSE_EASTING: u16 = 3082;
const KEY_FALSE_NORTHING: u16 = 3083;
const KEY_FALSE_ORIGIN_LONG: u16 = 3084;
const KEY_FALSE_ORIGIN_LAT: u16 = 3085;
const KEY_FALSE_ORIGIN_EASTING: u16 = 3086;
const KEY_FALSE_ORIGIN_NORTHING: u16 = 3087;
const KEY_SCALE_AT_NAT_ORIGIN: u16 = 3092;
const USER_DEFINED: u16 = 32767;

/// Projected linear unit, rendered as PROJ `+units`/`+to_meter`.
#[derive(Debug, Clone, Copy, PartialEq)]
enum LinearUnit {
    Metre,
    Foot,
    UsSurveyFoot,
    /// Meters per unit.
    Custom(f64),
}

impl LinearUnit {
    fn to_meter(self) -> f64 {
        match self {
            Self::Metre => 1.0,
            Self::Foot => 0.3048,
            Self::UsSurveyFoot => 1200.0 / 3937.0,
            Self::Custom(m) => m,
        }
    }

    fn from_factor(m: f64) -> Option<Self> {
        if !(m.is_finite() && m > 0.0) {
            return None;
        }
        Some(if (m - 1.0).abs() < 1e-12 {
            Self::Metre
        } else if (m - 0.3048).abs() < 1e-12 {
            Self::Foot
        } else if (m - 1200.0 / 3937.0).abs() < 1e-12 {
            Self::UsSurveyFoot
        } else {
            Self::Custom(m)
        })
    }

    fn proj(self) -> String {
        match self {
            Self::Metre => "+units=m".into(),
            Self::Foot => "+units=ft".into(),
            Self::UsSurveyFoot => "+units=us-ft".into(),
            Self::Custom(m) => format!("+to_meter={}", m),
        }
    }
}

/// Build a projected PROJ string. `false_en` is in `unit`s, as GeoTIFF and
/// WKT store it; PROJ expects `+x_0`/`+y_0` in meters.
fn projected_proj_string(
    proj: &str,
    params: &[(&str, f64)],
    false_en: (f64, f64),
    datum: &str,
    unit: LinearUnit,
) -> String {
    let mut out = format!("+proj={}", proj);
    for (k, v) in params {
        out.push_str(&format!(" +{}={}", k, v));
    }
    let m = unit.to_meter();
    out.push_str(&format!(
        " +x_0={} +y_0={} {} {} +no_defs",
        false_en.0 * m,
        false_en.1 * m,
        datum,
        unit.proj()
    ));
    out
}

/// Extract CRS from raw GeoKey arrays (`GeoKeyDirectoryTag` 34735, optional
/// `GeoDoubleParamsTag` 34736, optional `GeoAsciiParamsTag` 34737). Returns
/// (`Option<epsg>`, `Option<proj_string>`).
pub(crate) fn extract_crs_from_geokeys(
    keys: Option<&[u16]>,
    doubles: Option<&[f64]>,
    ascii: Option<&str>,
) -> (Option<u32>, Option<String>) {
    let mut short_keys: HashMap<u16, u16> = HashMap::new();
    let mut double_param_keys = HashMap::new();
    let mut towgs84_count = 0usize;

    if let Some(keys) = keys {
        if keys.len() >= 4 {
            let num_keys = keys[3] as usize;
            for i in 0..num_keys {
                let offset = 4 + i * 4;
                if offset + 3 < keys.len() {
                    let key_id = keys[offset];
                    let tiff_tag_loc = keys[offset + 1];
                    let val_or_offset = keys[offset + 3];

                    if tiff_tag_loc == 0 {
                        short_keys.insert(key_id, val_or_offset);
                    } else if tiff_tag_loc == 34736 {
                        // Index into GeoDoubleParamsTag
                        double_param_keys.insert(key_id, val_or_offset as usize);
                        if key_id == KEY_GEOG_TOWGS84 {
                            towgs84_count = keys[offset + 2] as usize;
                        }
                    }
                }
            }
        }
    }

    let code = |key: u16| {
        short_keys
            .get(&key)
            .copied()
            .filter(|&v| v > 0 && v != USER_DEFINED)
    };
    // GTModelTypeGeoKey distinguishes geographic coordinates from the base
    // geodetic CRS of projected or geocentric coordinates.
    let model = code(1024);
    if model == Some(3) {
        return (None, None);
    }
    if let Some(epsg) = code(KEY_PROJECTED_CRS) {
        return (Some(epsg as u32), None);
    }
    let geo_epsg = code(KEY_GEODETIC_CRS).map(u32::from);
    let is_projected = model == Some(1)
        || short_keys.contains_key(&KEY_PROJECTED_CRS)
        || short_keys.contains_key(&KEY_PROJ_METHOD);

    if is_projected {
        let doubles = doubles.unwrap_or(&[]);
        let get_double = |key: u16| -> Option<f64> {
            double_param_keys
                .get(&key)
                .and_then(|&idx| doubles.get(idx).copied())
        };
        // `+datum=` implies a zero shift; a nonzero GeoKey shift cannot be
        // represented, and the WKT fallback below must not drop it either.
        if towgs84_count > 0 {
            let shift = double_param_keys
                .get(&KEY_GEOG_TOWGS84)
                .and_then(|&idx| doubles.get(idx..idx + towgs84_count));
            if !shift.is_some_and(|v| v.iter().all(|&x| x == 0.0)) {
                return (None, None);
            }
        }
        if let Some(p) = user_defined_geokeys_to_proj(&short_keys, get_double) {
            return (None, Some(p));
        }
    }

    // Fall back to a WKT / ESRI PE definition in GeoAsciiParamsTag (34737).
    if let Some(ascii_str) = ascii {
        if let Some(proj_str) = parse_wkt_or_ascii_to_proj(ascii_str) {
            return (None, Some(proj_str));
        }
    }

    if is_projected {
        // Never treat projected coordinates as geographic.
        (None, None)
    } else {
        (geo_epsg, None)
    }
}

/// Extract CRS from GeoKeyDirectoryTag: returns (`Option<epsg>`, `Option<proj_string>`).
///
/// User-defined projections are reconstructed only for a narrow, fully
/// specified subset: Transverse Mercator, Lambert Conformal Conic (2SP) and
/// Albers Equal Area on a WGS84 or NAD83 geodetic CRS, Greenwich meridian,
/// degree angular units and a known linear unit. Anything incomplete or
/// outside that subset yields `(None, None)` so the caller must supply the
/// CRS explicitly rather than receive a silently wrong definition.
pub fn extract_crs<R: Read + Seek>(decoder: &mut Decoder<R>) -> (Option<u32>, Option<String>) {
    let keys = decoder
        .get_tag_u16_vec(Tag::GeoKeyDirectoryTag)
        .or_else(|_| decoder.get_tag_u16_vec(Tag::Unknown(34735)))
        .ok();
    let doubles = decoder
        .get_tag_f64_vec(Tag::GeoDoubleParamsTag)
        .or_else(|_| decoder.get_tag_f64_vec(Tag::Unknown(34736)))
        .ok();
    let ascii = decoder
        .get_tag_ascii_string(Tag::GeoAsciiParamsTag)
        .or_else(|_| decoder.get_tag_ascii_string(Tag::Unknown(34737)))
        .ok();
    extract_crs_from_geokeys(keys.as_deref(), doubles.as_deref(), ascii.as_deref())
}

/// Reconstruct a user-defined projected CRS from GeoKeys, or None when the
/// definition is incomplete or unsupported (see [`extract_crs`]).
fn user_defined_geokeys_to_proj(
    short_keys: &HashMap<u16, u16>,
    get_double: impl Fn(u16) -> Option<f64>,
) -> Option<String> {
    let short = |key: u16| short_keys.get(&key).copied();

    // Geodetic datum: an EPSG geodetic CRS, datum or ellipsoid we can name.
    let datum = match (
        short(KEY_GEODETIC_CRS),
        short(KEY_GEODETIC_DATUM),
        short(KEY_ELLIPSOID),
    ) {
        (Some(4326), _, _) | (None | Some(USER_DEFINED), Some(6326), _) => "+datum=WGS84",
        (Some(4269), _, _) | (None | Some(USER_DEFINED), Some(6269), _) => "+datum=NAD83",
        _ => return None,
    };
    if short(KEY_PRIME_MERIDIAN).is_some_and(|pm| pm != 8901) {
        return None;
    }
    if short(KEY_GEOG_ANGULAR_UNITS).is_some_and(|u| u != 9102) {
        return None;
    }
    let unit = match short(KEY_PROJ_LINEAR_UNITS) {
        None | Some(9001) => LinearUnit::Metre,
        Some(9002) => LinearUnit::Foot,
        Some(9003) => LinearUnit::UsSurveyFoot,
        Some(USER_DEFINED) => LinearUnit::from_factor(get_double(KEY_PROJ_LINEAR_UNIT_SIZE)?)?,
        Some(_) => return None,
    };

    let fe = |primary: u16, legacy: u16| {
        get_double(primary)
            .or_else(|| get_double(legacy))
            .unwrap_or(0.0)
    };
    match short(KEY_PROJ_METHOD)? {
        // CT_TransverseMercator
        1 => Some(projected_proj_string(
            "tmerc",
            &[
                ("lat_0", get_double(KEY_NAT_ORIGIN_LAT)?),
                ("lon_0", get_double(KEY_NAT_ORIGIN_LONG)?),
                ("k", get_double(KEY_SCALE_AT_NAT_ORIGIN)?),
            ],
            (
                get_double(KEY_FALSE_EASTING).unwrap_or(0.0),
                get_double(KEY_FALSE_NORTHING).unwrap_or(0.0),
            ),
            datum,
            unit,
        )),
        // CT_LambertConfConic_2SP and CT_AlbersEqualArea define their origin
        // with the FalseOrigin keys; older writers use the NatOrigin keys.
        method @ (8 | 11) => Some(projected_proj_string(
            if method == 8 { "lcc" } else { "aea" },
            &[
                ("lat_1", get_double(KEY_STD_PARALLEL_1)?),
                ("lat_2", get_double(KEY_STD_PARALLEL_2)?),
                (
                    "lat_0",
                    get_double(KEY_FALSE_ORIGIN_LAT).or_else(|| get_double(KEY_NAT_ORIGIN_LAT))?,
                ),
                (
                    "lon_0",
                    get_double(KEY_FALSE_ORIGIN_LONG)
                        .or_else(|| get_double(KEY_NAT_ORIGIN_LONG))?,
                ),
            ],
            (
                fe(KEY_FALSE_ORIGIN_EASTING, KEY_FALSE_EASTING),
                fe(KEY_FALSE_ORIGIN_NORTHING, KEY_FALSE_NORTHING),
            ),
            datum,
            unit,
        )),
        _ => None,
    }
}

/// Parse a WKT1 / ESRI PE `PROJCS[...]` string (as found in GeoAsciiParamsTag)
/// into a PROJ string.
///
/// This is deliberately a narrow parser, not a general WKT implementation:
/// it accepts only Albers, Lambert Conformal Conic and Transverse Mercator on
/// a WGS 1984 or NAD83 datum with a Greenwich prime meridian, degree angular
/// units and all defining parameters present. Anything else returns None.
pub fn parse_wkt_or_ascii_to_proj(s: &str) -> Option<String> {
    let upper = extract_projcs(&s.to_uppercase())?;

    if has_datum_shift(&upper) {
        return None;
    }

    // Datum by name only; ellipsoid names (e.g. GRS 1980) are shared by
    // several datums and do not identify one.
    let datum_name = section_name(&upper, "DATUM[")?;
    let datum = match datum_name.replace([' ', '-'], "_").as_str() {
        "WGS_1984" | "D_WGS_1984" | "WGS84" => "+datum=WGS84",
        "NORTH_AMERICAN_DATUM_1983" | "D_NORTH_AMERICAN_1983" | "NAD83" => "+datum=NAD83",
        _ => return None,
    };

    if let Some(pm) = section_value(&upper, "PRIMEM[") {
        if pm != 0.0 {
            return None;
        }
    }

    // UNIT[...] inside GEOGCS is angular; the last UNIT is the projected one.
    let angular = section_value(&upper, "UNIT[")?;
    if (angular - std::f64::consts::PI / 180.0).abs() > 1e-10 {
        return None;
    }
    let linear = upper
        .rfind("UNIT[")
        .and_then(|i| section_value(&upper[i..], "UNIT["))
        .and_then(LinearUnit::from_factor)?;

    let param = |name: &str| -> Option<f64> {
        let pattern = format!("PARAMETER[\"{}\",", name);
        let start = upper.find(&pattern)? + pattern.len();
        let sub = &upper[start..];
        sub[..sub.find(']')?].trim().parse::<f64>().ok()
    };
    let either = |a: &str, b: &str| param(a).or_else(|| param(b));
    let false_en = (param("FALSE_EASTING")?, param("FALSE_NORTHING")?);

    let projection = section_name(&upper, "PROJECTION[")?;
    let (proj, params) = match projection.as_str() {
        "ALBERS" | "ALBERS_CONIC_EQUAL_AREA" | "ALBERS_EQUAL_AREA_CONIC" => (
            "aea",
            vec![
                ("lat_1", param("STANDARD_PARALLEL_1")?),
                ("lat_2", param("STANDARD_PARALLEL_2")?),
                ("lat_0", either("LATITUDE_OF_ORIGIN", "LATITUDE_OF_CENTER")?),
                ("lon_0", either("CENTRAL_MERIDIAN", "LONGITUDE_OF_CENTER")?),
            ],
        ),
        "LAMBERT_CONFORMAL_CONIC" | "LAMBERT_CONFORMAL_CONIC_2SP" => (
            "lcc",
            vec![
                ("lat_1", param("STANDARD_PARALLEL_1")?),
                ("lat_2", param("STANDARD_PARALLEL_2")?),
                ("lat_0", either("LATITUDE_OF_ORIGIN", "LATITUDE_OF_CENTER")?),
                ("lon_0", either("CENTRAL_MERIDIAN", "LONGITUDE_OF_CENTER")?),
            ],
        ),
        "TRANSVERSE_MERCATOR" => (
            "tmerc",
            vec![
                ("lat_0", param("LATITUDE_OF_ORIGIN")?),
                ("lon_0", param("CENTRAL_MERIDIAN")?),
                ("k", param("SCALE_FACTOR")?),
            ],
        ),
        _ => return None,
    };

    Some(projected_proj_string(
        proj, &params, false_en, datum, linear,
    ))
}

/// The CRS that `text`, the `<SRS>` of a GDAL VRT, names, as `EPSG:<code>` or a PROJ string, or
/// `None` if it is not one we can read. WKT without an EPSG code is read as narrowly as by
/// [`parse_wkt_or_ascii_to_proj`].
pub(crate) fn srs_definition(text: &str) -> Option<String> {
    let code = |code: u32| format!("EPSG:{code}");
    if let Some(epsg) = parse_epsg_code(&text.to_uppercase()) {
        return Some(code(epsg));
    }
    // WKT may hold a PROJ string too: GDAL adds one to EPSG:3857.
    if text.starts_with('+') {
        return Some(text.to_string());
    }
    if let Some(epsg) = extract_horizontal_epsg_from_wkt(text) {
        return Some(code(epsg));
    }
    let upper = text.to_uppercase();
    if !upper.starts_with("GEOGCS[") {
        return parse_wkt_or_ascii_to_proj(text);
    }
    let degrees = section_value(&upper, "UNIT[")
        .is_some_and(|unit| (unit - std::f64::consts::PI / 180.0).abs() < 1e-10);
    let greenwich = section_value(&upper, "PRIMEM[").is_none_or(|pm| pm == 0.0);
    if !degrees || !greenwich || has_datum_shift(&upper) {
        return None;
    }
    match section_name(&upper, "DATUM[")?.as_str() {
        "WGS_1984" | "D_WGS_1984" => Some(code(4326)),
        "NORTH_AMERICAN_DATUM_1983" | "D_NORTH_AMERICAN_1983" => Some(code(4269)),
        _ => None,
    }
}

/// The bracket-balanced `PROJCS[...]` inside a GeoAsciiParamsTag citation,
/// which GDAL may wrap, e.g. `ESRI PE String = PROJCS[...]|`.
fn extract_projcs(upper: &str) -> Option<String> {
    let start = upper.find("PROJCS[")?;
    let mut depth = 0usize;
    let mut quoted = false;
    for (i, c) in upper[start..].char_indices() {
        match c {
            '"' => quoted = !quoted,
            '[' if !quoted => depth += 1,
            ']' if !quoted => {
                depth -= 1;
                if depth == 0 {
                    return Some(upper[start..=start + i].to_string());
                }
            }
            _ => {}
        }
    }
    None
}

/// Whether the WKT carries a `TOWGS84[...]` datum shift that `+datum=WGS84`
/// or `+datum=NAD83` cannot represent: any value other than all zeros (which
/// GDAL commonly writes and those datums already imply), or one that does
/// not parse. Quoted names are ignored, so a CRS named "... TOWGS84[...]"
/// is not mistaken for a shift.
fn has_datum_shift(upper: &str) -> bool {
    const TAG: &str = "TOWGS84";
    // Drop quoted text so only WKT elements can match.
    let mut quoted = false;
    let unquoted: String = upper
        .chars()
        .filter(|&c| {
            if c == '"' {
                quoted = !quoted;
            }
            !quoted && c != '"'
        })
        .collect();
    unquoted.match_indices(TAG).any(|(i, _)| {
        let Some(rest) = unquoted[i + TAG.len()..].trim_start().strip_prefix('[') else {
            return false;
        };
        let Some(end) = rest.find(']') else {
            return true;
        };
        !rest[..end]
            .split(',')
            .all(|v| v.trim().parse::<f64>() == Ok(0.0))
    })
}

/// The quoted name of the first `tag` section, e.g. `DATUM["WGS_1984",...`.
fn section_name(upper: &str, tag: &str) -> Option<String> {
    let rest = &upper[upper.find(tag)? + tag.len()..];
    let rest = rest.strip_prefix('"')?;
    Some(rest[..rest.find('"')?].to_string())
}

/// The first numeric value of the first `tag` section, e.g. `UNIT["metre",1]`.
fn section_value(upper: &str, tag: &str) -> Option<f64> {
    let rest = &upper[upper.find(tag)? + tag.len()..];
    let rest = rest.strip_prefix('"')?;
    let rest = &rest[rest.find('"')? + 1..];
    let rest = rest.strip_prefix(',')?;
    let end = rest.find([',', ']'])?;
    rest[..end].trim().parse::<f64>().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn srs_definitions_of_codes_wkt_and_proj_strings() {
        let geographic = |datum: &str, more: &str| {
            format!(
                r#"GEOGCS["x",DATUM["{datum}",SPHEROID["y",6378137,298.257223563]{more}],PRIMEM["Greenwich",0],UNIT["degree",0.0174532925199433]]"#
            )
        };
        let compound = r#"COMPD_CS["x",PROJCS["y",GEOGCS["z",AUTHORITY["EPSG","4269"]],AUTHORITY["EPSG","5070"]],VERT_CS["v",AUTHORITY["EPSG","5703"]],AUTHORITY["EPSG","1"]]"#;
        let web_mercator = r#"PROJCS["x",EXTENSION["PROJ4","+proj=merc +a=6378137 +b=6378137"],AUTHORITY["EPSG","3857"]]"#;
        let bound = r#"BOUNDCRS[SOURCECRS[PROJCRS["y",BASEGEOGCRS["z",ID["EPSG",4277]],ID["EPSG",27700]]],TARGETCRS[GEOGCRS["w",ID["EPSG",4326]]]]"#;
        for (text, expected) in [
            ("epsg:4326".to_string(), Some("EPSG:4326")),
            (compound.into(), Some("EPSG:5070")),
            (web_mercator.into(), Some("EPSG:3857")),
            (bound.into(), Some("EPSG:27700")),
            (geographic("WGS_1984", ""), Some("EPSG:4326")),
            (geographic("D_North_American_1983", ""), Some("EPSG:4269")),
            (geographic("WGS_1984", ",TOWGS84[1,2,3,0,0,0,0]"), None),
            (geographic("European_Datum_1950", ""), None),
            ("+proj=utm +zone=10".into(), Some("+proj=utm +zone=10")),
            (r#"LOCAL_CS["x"]"#.into(), None),
        ] {
            assert_eq!(srs_definition(&text).as_deref(), expected, "{text}");
        }
    }

    #[test]
    fn gdal_band_scaling_reads_per_sample_scale_and_offset() {
        // As written by GDAL: dataset items have no sample attribute.
        let xml = r#"<GDALMetadata>
  <Item name="AREA_OR_POINT">Area</Item>
  <Item name="OFFSET" sample="0" role="offset">-0.2</Item>
  <Item name="SCALE" sample="0" role="scale">2.75e-05</Item>
  <Item name='SCALE' sample='2' role='scale'>0.5</Item>
  <Item name="DESCRIPTION" sample="1" role="description">NIR</Item>
  <Item name="SCALE">7</Item>
</GDALMetadata>"#;
        let bands = parse_gdal_band_scaling(xml, 3).unwrap();
        assert_eq!(
            bands,
            vec![
                BandScaling {
                    scale: 2.75e-05,
                    offset: -0.2
                },
                BandScaling::IDENTITY,
                BandScaling {
                    scale: 0.5,
                    offset: 0.0
                },
            ]
        );
        assert_eq!(bands[0].apply(10_000.0), 10_000.0 * 2.75e-05 - 0.2);
    }

    #[test]
    fn gdal_band_scaling_is_empty_when_uncalibrated() {
        let identity = r#"<GDALMetadata><Item name="SCALE" sample="0" role="scale">1</Item>
<Item name="OFFSET" sample="0" role="offset">0</Item></GDALMetadata>"#;
        assert!(parse_gdal_band_scaling(identity, 1).unwrap().is_empty());
        assert!(parse_gdal_band_scaling("", 4).unwrap().is_empty());
        assert!(parse_gdal_band_scaling("<GDALMetadata/>", 1)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn gdal_band_scaling_rejects_malformed_values() {
        for xml in [
            r#"<Item sample="0" role="scale">abc</Item>"#,
            r#"<Item sample="0" role="scale">inf</Item>"#,
            r#"<Item sample="0" role="scale">0</Item>"#,
            r#"<Item sample="1" role="offset">1</Item>"#,
            r#"<Item sample="-1" role="offset">1</Item>"#,
        ] {
            assert!(parse_gdal_band_scaling(xml, 1).is_err(), "{xml}");
        }
    }

    #[test]
    fn test_parse_wkt_albers() {
        let wkt = r#"PROJCS["Albers_Conic_Equal_Area",GEOGCS["GCS_North_American_1983",DATUM["D_North_American_1983",SPHEROID["GRS_1980",6378137.0,298.257222101]],PRIMEM["Greenwich",0.0],UNIT["Degree",0.0174532925199433]],PROJECTION["Albers"],PARAMETER["False_Easting",0.0],PARAMETER["False_Northing",0.0],PARAMETER["Central_Meridian",-96.0],PARAMETER["Standard_Parallel_1",29.5],PARAMETER["Standard_Parallel_2",45.5],PARAMETER["Latitude_Of_Origin",23.0],UNIT["Meter",1.0]]"#;
        let proj = parse_wkt_or_ascii_to_proj(wkt).expect("Failed to parse Albers WKT");
        assert!(proj.contains("+proj=aea"));
        assert!(proj.contains("+lat_1=29.5"));
        assert!(proj.contains("+lat_2=45.5"));
        assert!(proj.contains("+lon_0=-96"));
        assert!(proj.contains("+datum=NAD83"));
    }

    #[test]
    fn test_parse_wkt_utm() {
        let wkt = r#"PROJCS["WGS 84 / UTM zone 10N",GEOGCS["WGS 84",DATUM["WGS_1984"],PRIMEM["Greenwich",0],UNIT["degree",0.0174532925199433]],PROJECTION["Transverse_Mercator"],PARAMETER["latitude_of_origin",0],PARAMETER["central_meridian",-123],PARAMETER["scale_factor",0.9996],PARAMETER["false_easting",500000],PARAMETER["false_northing",0],UNIT["metre",1]]"#;
        let proj = parse_wkt_or_ascii_to_proj(wkt).expect("Failed to parse UTM WKT");
        assert!(proj.contains("+proj=tmerc"));
        assert!(proj.contains("+lon_0=-123"));
        assert!(proj.contains("+k=0.9996"));
        assert!(proj.contains("+x_0=500000"));
        assert!(proj.contains("+datum=WGS84"));
    }

    #[test]
    fn test_raster_type_is_point_detection() {
        // Standard header + key 1025 = 2 (RasterPixelIsPoint)
        let keys_point = [1, 1, 0, 1, 1025, 0, 1, 2];
        assert!(raster_type_is_point(&keys_point));

        // Key 1025 = 1 (RasterPixelIsArea)
        let keys_area = [1, 1, 0, 1, 1025, 0, 1, 1];
        assert!(!raster_type_is_point(&keys_area));

        // Different key
        let keys_other = [1, 1, 0, 1, 1024, 0, 1, 1];
        assert!(!raster_type_is_point(&keys_other));
    }

    #[test]
    fn test_extract_geotransform_pixel_is_point() {
        use std::io::Cursor;
        use tiff::encoder::{colortype, TiffEncoder};

        let mut buffer = Vec::new();
        {
            let mut encoder = TiffEncoder::new(Cursor::new(&mut buffer)).unwrap();
            let mut image = encoder.new_image::<colortype::Gray32Float>(2, 2).unwrap();

            // Tiepoint: I=0, J=0, K=0, X=100.0, Y=200.0, Z=0.0
            let tiepoint = [0.0, 0.0, 0.0, 100.0, 200.0, 0.0];
            let pixel_scale = [10.0, 10.0, 0.0];

            // GTRasterTypeGeoKey (1025) = 2 (RasterPixelIsPoint)
            let geokeys: [u16; 8] = [1, 1, 0, 1, 1025, 0, 1, 2];

            image
                .encoder()
                .write_tag(Tag::ModelTiepointTag, &tiepoint[..])
                .unwrap();
            image
                .encoder()
                .write_tag(Tag::ModelPixelScaleTag, &pixel_scale[..])
                .unwrap();
            image
                .encoder()
                .write_tag(Tag::Unknown(34735), &geokeys[..])
                .unwrap();

            let data = vec![1.0f32; 4];
            image.write_data(&data).unwrap();
        }

        let mut decoder = Decoder::new(Cursor::new(buffer)).unwrap();
        let gt = extract_geotransform(&mut decoder).unwrap();

        // Scale: a = 10.0, e = -10.0
        assert_eq!(gt.a, 10.0);
        assert_eq!(gt.e, -10.0);

        // In PixelIsPoint: original tiepoint (100, 200) was at pixel center (0.5, 0.5)
        // With origin shifted by -0.5*(a+b) and -0.5*(d+e):
        // c0 = 100.0 - 0.5*10.0 = 95.0
        // f0 = 200.0 - 0.5*(-10.0) = 205.0
        assert_eq!(gt.c0, 95.0);
        assert_eq!(gt.f0, 205.0);

        // Crucial invariant: pixel_center_to_coord(0, 0) MUST map to the tiepoint (100.0, 200.0)!
        let (cx, cy) = gt.pixel_center_to_coord(0, 0);
        assert_eq!(cx, 100.0);
        assert_eq!(cy, 200.0);
    }

    #[test]
    fn test_extract_geotransform_missing_tags_error() {
        use std::io::Cursor;
        use tiff::encoder::{colortype, TiffEncoder};

        let mut buffer = Vec::new();
        {
            let mut encoder = TiffEncoder::new(Cursor::new(&mut buffer)).unwrap();
            let image = encoder.new_image::<colortype::Gray32Float>(2, 2).unwrap();
            let data = vec![1.0f32; 4];
            image.write_data(&data).unwrap();
        }

        let mut decoder = Decoder::new(Cursor::new(buffer)).unwrap();
        let res = extract_geotransform(&mut decoder);
        assert!(
            res.is_err(),
            "Expected error when georeferencing tags are missing"
        );
        match res.err().unwrap() {
            DggsStreamError::InvalidParameter(msg) => {
                assert!(
                    msg.contains("no georeferencing tags"),
                    "Expected 'no georeferencing tags', got: {}",
                    msg
                );
            }
            other => panic!("Expected InvalidParameter, got {:?}", other),
        }
    }

    #[test]
    fn test_extract_geotransform_degenerate_zero_scale_error() {
        use std::io::Cursor;
        use tiff::encoder::{colortype, TiffEncoder};

        let mut buffer = Vec::new();
        {
            let mut encoder = TiffEncoder::new(Cursor::new(&mut buffer)).unwrap();
            let mut image = encoder.new_image::<colortype::Gray32Float>(2, 2).unwrap();

            let tiepoint = [0.0, 0.0, 0.0, 100.0, 200.0, 0.0];
            let pixel_scale = [0.0, 0.0, 0.0]; // degenerate scale == 0

            image
                .encoder()
                .write_tag(Tag::ModelTiepointTag, &tiepoint[..])
                .unwrap();
            image
                .encoder()
                .write_tag(Tag::ModelPixelScaleTag, &pixel_scale[..])
                .unwrap();

            let data = vec![1.0f32; 4];
            image.write_data(&data).unwrap();
        }

        let mut decoder = Decoder::new(Cursor::new(buffer)).unwrap();
        let res = extract_geotransform(&mut decoder);
        assert!(res.is_err(), "Expected error when scale is zero");
    }

    /// Encode a 1x1 GeoTIFF with the given short GeoKeys and double GeoKeys.
    fn decoder_with_geokeys(
        shorts: &[(u16, u16)],
        doubles: &[(u16, f64)],
    ) -> Decoder<std::io::Cursor<Vec<u8>>> {
        let mut dir: Vec<u16> = vec![1, 1, 0, (shorts.len() + doubles.len()) as u16];
        for &(k, v) in shorts {
            dir.extend([k, 0, 1, v]);
        }
        for (i, &(k, _)) in doubles.iter().enumerate() {
            dir.extend([k, 34736, 1, i as u16]);
        }
        let values: Vec<f64> = doubles.iter().map(|d| d.1).collect();
        decoder_with_geokey_dir(&dir, &values)
    }

    /// Encode a 1x1 GeoTIFF with a raw GeoKeyDirectoryTag and GeoDoubleParamsTag.
    fn decoder_with_geokey_dir(dir: &[u16], values: &[f64]) -> Decoder<std::io::Cursor<Vec<u8>>> {
        use std::io::Cursor;
        use tiff::encoder::{colortype, TiffEncoder};

        let mut buffer = Vec::new();
        {
            let mut encoder = TiffEncoder::new(Cursor::new(&mut buffer)).unwrap();
            let mut image = encoder.new_image::<colortype::Gray32Float>(1, 1).unwrap();
            image.encoder().write_tag(Tag::Unknown(34735), dir).unwrap();
            if !values.is_empty() {
                image
                    .encoder()
                    .write_tag(Tag::Unknown(34736), values)
                    .unwrap();
            }
            image.write_data(&[0.0f32]).unwrap();
        }
        Decoder::new(Cursor::new(buffer)).unwrap()
    }

    #[test]
    fn base_geographic_code_requires_geographic_model() {
        for (model, expected) in [(1, None), (2, Some(4326)), (3, None)] {
            let mut dec = decoder_with_geokeys(&[(1024, model), (2048, 4326)], &[]);
            assert_eq!(extract_crs(&mut dec), (expected, None));
        }
    }

    #[test]
    fn test_user_defined_tm_reads_scale_from_key_3092() {
        // Audit probe: key 3092 = 0.9 must not be replaced by 0.9996, and
        // key 3076 (linear units) must not be read as the scale.
        let mut dec = decoder_with_geokeys(
            &[(3072, 32767), (2048, 4326), (3075, 1), (3076, 9001)],
            &[
                (3080, 9.0),
                (3081, 0.0),
                (3092, 0.9),
                (3082, 500000.0),
                (3083, 0.0),
            ],
        );
        let (epsg, proj) = extract_crs(&mut dec);
        assert_eq!(epsg, None);
        let proj = proj.unwrap();
        assert!(proj.contains("+k=0.9 "), "{proj}");
        assert!(proj.contains("+units=m"), "{proj}");
    }

    #[test]
    fn test_user_defined_feet_converts_false_origin_to_metres() {
        let mut dec = decoder_with_geokeys(
            &[(3072, 32767), (2048, 4269), (3075, 1), (3076, 9003)],
            &[
                (3080, -120.0),
                (3081, 0.0),
                (3092, 1.0),
                (3082, 1_000_000.0),
                (3083, 0.0),
            ],
        );
        let proj = extract_crs(&mut dec).1.unwrap();
        assert!(proj.contains("+units=us-ft"), "{proj}");
        assert!(proj.contains("+datum=NAD83"), "{proj}");
        let x0: f64 = proj
            .split("+x_0=")
            .nth(1)
            .unwrap()
            .split(' ')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        assert!((x0 - 1_000_000.0 * 1200.0 / 3937.0).abs() < 1e-6, "{proj}");
    }

    #[test]
    fn test_user_defined_incomplete_or_unknown_datum_is_rejected() {
        // Missing scale factor.
        let mut dec = decoder_with_geokeys(
            &[(3072, 32767), (2048, 4326), (3075, 1)],
            &[(3080, 9.0), (3081, 0.0)],
        );
        assert_eq!(extract_crs(&mut dec), (None, None));
        // NAD27 geodetic CRS: datum shift unsupported, so no CRS is guessed.
        let mut dec = decoder_with_geokeys(
            &[(3072, 32767), (2048, 4267), (3075, 1)],
            &[(3080, 9.0), (3081, 0.0), (3092, 0.9996)],
        );
        assert_eq!(extract_crs(&mut dec), (None, None));
        // Unsupported method must not fall back to the geographic code.
        let mut dec = decoder_with_geokeys(&[(3072, 32767), (2048, 4326), (3075, 7)], &[]);
        assert_eq!(extract_crs(&mut dec), (None, None));
    }

    #[test]
    fn test_parse_wkt_preserves_feet_and_rejects_unknown_datums() {
        let wkt = r#"PROJCS["NAD83 / custom ft",GEOGCS["NAD83",DATUM["North_American_Datum_1983",SPHEROID["GRS 1980",6378137,298.257222101]],PRIMEM["Greenwich",0],UNIT["degree",0.0174532925199433]],PROJECTION["Transverse_Mercator"],PARAMETER["latitude_of_origin",31],PARAMETER["central_meridian",-110.1666666666667],PARAMETER["scale_factor",0.9999],PARAMETER["false_easting",700000],PARAMETER["false_northing",0],UNIT["US survey foot",0.3048006096012192]]"#;
        let proj = parse_wkt_or_ascii_to_proj(wkt).unwrap();
        assert!(proj.contains("+units=us-ft"), "{proj}");
        assert!(proj.contains("+x_0=213360.42"), "{proj}");

        let osgb = wkt.replace("North_American_Datum_1983", "OSGB_1936");
        assert_eq!(parse_wkt_or_ascii_to_proj(&osgb), None);
        let paris = wkt.replace(r#"PRIMEM["Greenwich",0]"#, r#"PRIMEM["Paris",2.33722917]"#);
        assert_eq!(parse_wkt_or_ascii_to_proj(&paris), None);
        let no_scale = wkt.replace(r#"PARAMETER["scale_factor",0.9999],"#, "");
        assert_eq!(parse_wkt_or_ascii_to_proj(&no_scale), None);
    }

    #[test]
    fn test_parse_wkt_datum_shift_is_rejected_unless_zero() {
        let wkt = r#"PROJCS["NAD83 / custom ft",GEOGCS["NAD83",DATUM["North_American_Datum_1983",SPHEROID["GRS 1980",6378137,298.257222101]],PRIMEM["Greenwich",0],UNIT["degree",0.0174532925199433]],PROJECTION["Transverse_Mercator"],PARAMETER["latitude_of_origin",31],PARAMETER["central_meridian",-110.1666666666667],PARAMETER["scale_factor",0.9999],PARAMETER["false_easting",700000],PARAMETER["false_northing",0],UNIT["US survey foot",0.3048006096012192]]"#;
        let spheroid = r#"SPHEROID["GRS 1980",6378137,298.257222101]"#;
        let with = |towgs84: &str| wkt.replace(spheroid, &format!("{spheroid},{towgs84}"));
        let expected = parse_wkt_or_ascii_to_proj(wkt).unwrap();

        // GDAL writes an explicit zero shift for NAD83/WGS84; +datum implies it.
        for zero in [
            "TOWGS84[0,0,0,0,0,0,0]",
            "TOWGS84[0,0,0]",
            "TOWGS84 [0, 0, 0]",
        ] {
            assert_eq!(
                parse_wkt_or_ascii_to_proj(&with(zero)),
                Some(expected.clone())
            );
        }
        for shift in [
            "TOWGS84[1,2,3]",
            "TOWGS84[0,0,0,0,0,0,1]",
            "TOWGS84 [1,2,3]",
            "TOWGS84[0,0,X]",
        ] {
            assert_eq!(parse_wkt_or_ascii_to_proj(&with(shift)), None, "{shift}");
        }

        // The text inside a quoted name is not a WKT element.
        let named = wkt.replace("NAD83 / custom ft", "NAD83 TOWGS84[1,2,3]");
        assert_eq!(parse_wkt_or_ascii_to_proj(&named), Some(expected));
    }

    #[test]
    fn test_user_defined_geokey_datum_shift_is_rejected_unless_zero() {
        // NAD83 datum, user-defined Transverse Mercator; the doubles are
        // 3080, 3081, 3092 followed by GeogTOWGS84GeoKey's 3 values.
        let with_shift = |shift: [f64; 3]| {
            let dir: Vec<u16> = vec![
                1, 1, 0, 7, //
                2050, 0, 1, 6269, //
                2062, 34736, 3, 3, //
                3072, 0, 1, 32767, //
                3075, 0, 1, 1, //
                3080, 34736, 1, 0, //
                3081, 34736, 1, 1, //
                3092, 34736, 1, 2,
            ];
            let mut values = vec![-120.0, 0.0, 0.9996];
            values.extend(shift);
            extract_crs(&mut decoder_with_geokey_dir(&dir, &values))
        };
        let (epsg, proj) = with_shift([0.0; 3]);
        assert_eq!(epsg, None);
        assert!(proj.unwrap().contains("+datum=NAD83"));
        assert_eq!(with_shift([1.0, 2.0, 3.0]), (None, None));
    }

    #[test]
    fn test_parse_wkt_inside_esri_pe_citation() {
        let wkt = r#"PROJCS["Albers_Conic_Equal_Area",GEOGCS["GCS_North_American_1983",DATUM["D_North_American_1983",SPHEROID["GRS_1980",6378137.0,298.257222101]],PRIMEM["Greenwich",0.0],UNIT["Degree",0.0174532925199433]],PROJECTION["Albers"],PARAMETER["False_Easting",0.0],PARAMETER["False_Northing",0.0],PARAMETER["Central_Meridian",-96.0],PARAMETER["Standard_Parallel_1",29.5],PARAMETER["Standard_Parallel_2",45.5],PARAMETER["Latitude_Of_Origin",23.0],UNIT["Meter",1.0]]"#;
        let bare = parse_wkt_or_ascii_to_proj(wkt).unwrap();
        for wrapped in [
            format!("ESRI PE String = {wkt}|"),
            format!("NAD83 / Conus Albers|ESRI PE String = {wkt}|"),
        ] {
            assert_eq!(
                parse_wkt_or_ascii_to_proj(&wrapped).as_deref(),
                Some(bare.as_str())
            );
        }
        // Unbalanced or absent definitions are not guessed.
        assert_eq!(
            parse_wkt_or_ascii_to_proj("ESRI PE String = PROJCS[\"x\""),
            None
        );
        assert_eq!(
            parse_wkt_or_ascii_to_proj("WGS 84 / UTM zone 10N|WGS 84|"),
            None
        );
    }
}
