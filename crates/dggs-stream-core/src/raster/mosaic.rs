//! Multi-File Directory, Globbing, and VRT Mosaic Ingestion
//!
//! Provides seamless streaming aggregation across collections of GeoTIFF tiles
//! with deterministic scanline horizon interleaving and configurable overlap resolution.

use crate::aggregator::multi_horizon::MultiResolutionConfig;
use crate::transfer::TransferMode;
use std::borrow::Cow;
use std::collections::hash_map::{Entry, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::aggregator::horizon_streamer::bounds_intersect_bbox;
use crate::aggregator::multi_horizon::coordinates::{is_point_in_bbox, rect_intersects_bbox};
use crate::aggregator::nodata::{round_to_f16, NodataCast};
use crate::crs::transformer::CrsTransformer;
use crate::error::{DggsStreamError, Result};
use crate::io::http_range::{is_remote_url, RemoteSourceFactory};
use crate::raster::geotiff::{GeoTiffMetadata, GeoTiffStreamReader};
use crate::raster::geotransform::GeoTransform;
use crate::raster::metadata::srs_definition;
use crate::raster::vrt::{parse_vrt, Vrt, VrtBand, VrtSource};
use tiff::tags::SampleFormat;

/// Overlap resolution strategy for overlapping tiles
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OverlapRule {
    /// Each point belongs to the tile, among those whose footprint contains
    /// it, with the nearest center pixel by great-circle distance (Default)
    #[default]
    Cutline,
    /// Priority ordering: the first file in the input list whose footprint
    /// contains the point takes precedence. A nodata pixel in that tile is
    /// not filled from lower-priority tiles.
    First,
    /// Accumulate all overlapping observations into target H3 cell
    Average,
}

impl OverlapRule {
    /// Parse an overlap resolution strategy from a string slice.
    ///
    /// Supported string values (case-insensitive):
    /// - `"cutline"`, `"voronoi"`, `"nearest"` -> [`OverlapRule::Cutline`]
    /// - `"first"`, `"priority"`, `"painter"` -> [`OverlapRule::First`]
    /// - `"average"`, `"mean"`, `"all"`, `"multi_temporal"` -> [`OverlapRule::Average`]
    ///
    /// Any other value is an error.
    pub fn parse(s: &str) -> Result<Self> {
        Ok(match s.trim().to_lowercase().as_str() {
            "cutline" | "voronoi" | "nearest" => Self::Cutline,
            "first" | "priority" | "painter" => Self::First,
            "average" | "mean" | "all" | "multi_temporal" => Self::Average,
            _ => {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "Invalid overlap_rule '{s}': expected one of cutline, first, average"
                )))
            }
        })
    }
}

/// Classical linear wildcard matching supporting `*` and `?`
pub fn glob_match(pattern: &str, s: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let s: Vec<char> = s.chars().collect();
    let (mut pi, mut si) = (0, 0);
    let (mut star_idx, mut match_idx) = (None, 0);

    while si < s.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == s[si]) {
            pi += 1;
            si += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_idx = Some(pi);
            pi += 1;
            match_idx = si;
        } else if let Some(star) = star_idx {
            pi = star + 1;
            match_idx += 1;
            si = match_idx;
        } else {
            return false;
        }
    }

    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }

    pi == p.len()
}

/// The files directly in `dir` whose name `matches`, sorted by path. Subdirectories are not
/// searched, as in a shell: they often hold older or unrelated versions of the tiles.
fn matching_files(dir: &Path, matches: impl Fn(&Path) -> bool) -> Result<Vec<PathBuf>> {
    let unreadable = |e: std::io::Error| {
        DggsStreamError::InvalidParameter(format!("Failed to read directory {dir:?}: {e}"))
    };
    let mut files = Vec::new();
    for entry in fs::read_dir(dir).map_err(unreadable)? {
        let entry = entry.map_err(unreadable)?;
        let path = entry.path();
        if matches(Path::new(&entry.file_name())) && !path.is_dir() {
            files.push(path);
        }
    }
    files.sort();
    Ok(files)
}

/// The GeoTIFFs (`.tif` or `.tiff`, in any case) directly in `dir`, without hidden files.
fn tiffs_in_directory(dir: &Path) -> Result<Vec<PathBuf>> {
    let files = matching_files(dir, |name| {
        // Names need not be UTF-8.
        let hidden = name.as_os_str().as_encoded_bytes().starts_with(b".");
        !hidden
            && name
                .extension()
                .is_some_and(|e| e.eq_ignore_ascii_case("tif") || e.eq_ignore_ascii_case("tiff"))
    })?;
    if files.is_empty() {
        return Err(DggsStreamError::InvalidParameter(format!(
            "No .tif or .tiff files in directory {dir:?} (subdirectories are not searched)"
        )));
    }
    Ok(files)
}

/// Resolve the path of a VRT source: a URL, a path relative to the VRT, or a path
/// relative to the working directory.
fn vrt_source_path(vrt_path: &Path, name: &str) -> PathBuf {
    let direct = PathBuf::from(name);
    if is_remote_url(name) {
        return direct;
    }
    let beside = vrt_path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(name);
    if !beside.exists() && direct.exists() {
        direct
    } else {
        beside
    }
}

/// Whether the span `offset..offset + size` covers `0..len`, but for rounding errors and
/// `slack` at its end.
fn spans_whole(offset: f64, size: f64, len: f64, slack: f64) -> bool {
    const EPS: f64 = 1e-3;
    offset <= EPS && offset + size >= len - slack - EPS
}

fn read_vrt(vrt_path: &Path) -> Result<Vrt> {
    let content = fs::read_to_string(vrt_path).map_err(|e| {
        DggsStreamError::InvalidParameter(format!("Failed to read VRT file {vrt_path:?}: {e}"))
    })?;
    parse_vrt(&content).ok_or_else(|| {
        DggsStreamError::InvalidParameter(format!("Malformed XML in VRT file {vrt_path:?}"))
    })
}

/// The name inside `input` if it starts with a double quote, and the rest of the text after the
/// closing one. Two double quotes stand for one in the name.
fn quoted_source(input: &str) -> Option<Result<(String, &str)>> {
    let text = input.strip_prefix('"')?;
    let mut name = String::new();
    let mut rest = text;
    while let Some((part, after)) = rest.split_once('"') {
        name.push_str(part);
        match after.strip_prefix('"') {
            Some(after) => {
                name.push('"');
                rest = after;
            }
            None => return Some(Ok((name, after))),
        }
    }
    Some(Err(DggsStreamError::InvalidParameter(format!(
        "Missing closing double quote in raster input: {input}"
    ))))
}

/// The only source that `input` names, and whether it is quoted, or `None` for a list. The name
/// of an existing local file or folder is taken as it is.
fn single_source(input: &str) -> Result<Option<(Cow<'_, str>, bool)>> {
    let trimmed = input.trim();
    if Path::new(trimmed).exists() {
        return Ok(Some((trimmed.into(), false)));
    }
    if let Some(quoted) = quoted_source(trimmed) {
        let (name, rest) = quoted?;
        return Ok(rest.is_empty().then(|| (name.into(), true)));
    }
    Ok((!trimmed.contains(',')).then(|| (trimmed.into(), false)))
}

/// The entries of a comma-separated list, without blank ones. A quoted entry is kept as it is,
/// with its commas and spaces.
fn listed_sources(input: &str) -> Result<Vec<String>> {
    let mut sources = Vec::new();
    let mut rest = input;
    loop {
        rest = rest.trim_start();
        let after = if let Some(quoted) = quoted_source(rest) {
            let (name, after) = quoted?;
            let after = after.trim_start();
            if !(after.is_empty() || after.starts_with(',')) {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "Expected a comma after the quoted name {name:?} in raster input: {input}"
                )));
            }
            sources.push(name);
            after
        } else {
            let end = rest.find(',').unwrap_or(rest.len());
            sources.push(rest[..end].trim().to_string());
            &rest[end..]
        };
        match after.strip_prefix(',') {
            Some(after) => rest = after,
            None => break,
        }
    }
    sources.retain(|source| !source.is_empty());
    Ok(sources)
}

fn is_vrt(input: &str) -> bool {
    (input.ends_with(".vrt") || input.ends_with(".VRT")) && Path::new(input).is_file()
}

/// The bands that `input` shows of its source files if it is a VRT, else `None`: any band
/// of a file can then be read.
pub fn vrt_bands(input: &str) -> Result<Option<Vec<usize>>> {
    let Some((source, _)) = single_source(input)?.filter(|(source, _)| is_vrt(source)) else {
        return Ok(None);
    };
    let bands = read_vrt(Path::new(&*source))?.bands;
    let numbers = bands.iter().enumerate();
    Ok(Some(
        numbers.map(|(i, b)| b.number.unwrap_or(i + 1)).collect(),
    ))
}

/// Refuse a band that is not among `exposed`, the result of [`vrt_bands`]. The files behind
/// a VRT are read by their own band numbers, so they would return a band it hides.
pub fn check_exposed_bands(exposed: Option<&[usize]>, bands: &[usize]) -> Result<()> {
    let Some(exposed) = exposed else {
        return Ok(());
    };
    match bands.iter().find(|band| !exposed.contains(band)) {
        None => Ok(()),
        Some(band) => Err(DggsStreamError::InvalidParameter(format!(
            "The VRT has no band {band}: its bands are {exposed:?}"
        ))),
    }
}

/// [`check_exposed_bands`] for the raster `input`.
pub fn check_vrt_bands(input: &str, bands: &[usize]) -> Result<()> {
    check_exposed_bands(vrt_bands(input)?.as_deref(), bands)
}

/// Whether the GDAL type `name` holds every value of a file's samples. A type that is not
/// known here is taken to.
fn holds_samples(name: &str, format: SampleFormat, bits: u8) -> bool {
    // The bits of whole numbers that a type holds, and whether it has a sign.
    let (digits, signed, float) = match name {
        "Byte" | "UInt8" => (8, false, false),
        "Int8" => (7, true, false),
        "UInt16" => (16, false, false),
        "Int16" => (15, true, false),
        "UInt32" => (32, false, false),
        "Int32" => (31, true, false),
        "UInt64" => (64, false, false),
        "Int64" => (63, true, false),
        "Float16" => (11, true, true),
        "Float32" => (24, true, true),
        "Float64" => (53, true, true),
        _ => return true,
    };
    match format {
        SampleFormat::Uint => digits >= bits,
        SampleFormat::Int => signed && digits >= bits - 1,
        SampleFormat::IEEEFP => {
            let mantissa = match bits {
                16 => 11,
                32 => 24,
                _ => 53,
            };
            float && digits >= mantissa
        }
        _ => true,
    }
}

/// The headers of the files a VRT names, each read once.
struct SourceHeaders<'a> {
    remote: Option<&'a RemoteSourceFactory>,
    files: HashMap<PathBuf, SourceHeader>,
}

struct SourceHeader {
    metadata: GeoTiffMetadata,
    sample: Option<(SampleFormat, u8)>,
}

impl SourceHeaders<'_> {
    fn get(&mut self, path: &Path) -> Result<&SourceHeader> {
        Ok(match self.files.entry(path.to_path_buf()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let remote = self
                    .remote
                    .filter(|_| is_remote_url(&path.to_string_lossy()));
                let reader = GeoTiffStreamReader::open_with_remote_source_factory(path, remote)?;
                entry.insert(SourceHeader {
                    sample: reader.sample_format_and_bits(),
                    metadata: reader.metadata,
                })
            }
        })
    }
}

impl SourceHeader {
    /// The sample value that `nodata` marks in this file, or `None` if it marks none, such as
    /// -9999 among unsigned samples, or NaN, which is always missing.
    fn marker(&self, nodata: Option<f64>) -> Option<f64> {
        use SampleFormat::{Int, Uint, IEEEFP};
        match self.sample {
            Some((Uint, ..=8)) => u8::from_nodata_f64(nodata).map(f64::from),
            Some((Uint, 16)) => u16::from_nodata_f64(nodata).map(f64::from),
            Some((Uint, 32)) => u32::from_nodata_f64(nodata).map(f64::from),
            Some((Uint, _)) => u64::from_nodata_f64(nodata).map(|v| v as f64),
            Some((Int, ..=8)) => i8::from_nodata_f64(nodata).map(f64::from),
            Some((Int, 16)) => i16::from_nodata_f64(nodata).map(f64::from),
            Some((Int, 32)) => i32::from_nodata_f64(nodata).map(f64::from),
            Some((Int, _)) => i64::from_nodata_f64(nodata).map(|v| v as f64),
            Some((IEEEFP, 16)) => nodata.map(round_to_f16),
            Some((IEEEFP, 32)) => f32::from_nodata_f64(nodata).map(f64::from),
            _ => nodata,
        }
        .filter(|v| v.is_finite())
    }

    /// Whether the NoData value `text` of a VRT marks the same samples as this file's own.
    fn has_nodata(&self, text: &str) -> bool {
        text.parse()
            .is_ok_and(|v| self.marker(Some(v)) == self.marker(self.metadata.nodata))
    }

    /// Whether the `<Scale>` and `<Offset>` of a VRT band are those of this file, if it has any.
    /// GDAL may write them with 15 digits.
    fn has_scaling_of(&self, band: &VrtBand, number: usize) -> bool {
        if band.scale.is_none() && band.offset.is_none() {
            return true;
        }
        let file = self.metadata.band_scaling(number);
        let same = |a: f64, b: f64| a == b || (a - b).abs() <= 1e-12 * b.abs();
        same(band.scale.unwrap_or(1.0), file.scale) && same(band.offset.unwrap_or(0.0), file.offset)
    }

    /// Whether `srs`, a definition by [`srs_definition`], places this file's corners and center
    /// where its own CRS does. A file without a CRS we can read agrees with any: a scan of it
    /// fails unless the caller gives the CRS.
    fn has_crs(&self, srs: Option<&str>) -> bool {
        // About 6 cm on the ground, squared, in earth radii.
        const TOLERANCE: f64 = 1e-16;
        let md = &self.metadata;
        let Ok(own) = CrsTransformer::from_crs_or_epsg(md.epsg, md.proj_string.as_deref()) else {
            return true;
        };
        let Some(Ok(other)) = srs.map(|srs| CrsTransformer::from_crs_or_epsg(None, Some(srs)))
        else {
            return false;
        };
        let (w, h) = (f64::from(md.width), f64::from(md.height));
        [(0.0, 0.0), (w, 0.0), (0.0, h), (w, h), (w / 2.0, h / 2.0)]
            .into_iter()
            .all(|(col, row)| {
                let (x, y) = md.geotransform.pixel_to_coord(col, row);
                match (own.transform_point(x, y), other.transform_point(x, y)) {
                    (Ok(a), Ok(b)) => chord_sq(unit_vector(a), unit_vector(b)) <= TOLERANCE,
                    (Err(_), Err(_)) => true,
                    _ => false,
                }
            })
    }

    /// Whether `vrt` places this file, its `source`, where the file's own georeferencing does.
    fn is_placed_by(&self, vrt: &Vrt, source: &VrtSource) -> bool {
        let file = &self.metadata;
        let place = source
            .dst_rect
            .filter(|r| r[2] >= 0.0 && r[3] >= 0.0)
            .or_else(|| vrt.size.map(|(w, h)| [0.0, 0.0, w, h]));
        let (Some(transform), Some([x, y, w, h])) = (vrt.geotransform, place) else {
            return true;
        };
        let transform = GeoTransform::from_gdal_array(transform);
        let (width, height) = (f64::from(file.width), f64::from(file.height));
        [
            ((0.0, 0.0), (x, y)),
            ((width, 0.0), (x + w, y)),
            ((0.0, height), (x, y + h)),
        ]
        .into_iter()
        .all(|((col, row), (vx, vy))| {
            let (px, py) = file.geotransform.pixel_to_coord(col, row);
            // Offsets may be rounded to whole pixels of the VRT.
            transform
                .coord_to_pixel(px, py)
                .is_some_and(|(px, py)| (px - vx).abs() < 0.501 && (py - vy).abs() < 0.501)
        })
    }

    fn crs_name(&self) -> String {
        match (self.metadata.epsg, &self.metadata.proj_string) {
            (Some(code), _) => format!("EPSG:{code}"),
            (None, Some(proj)) => proj.clone(),
            (None, None) => "none".into(),
        }
    }
}

/// Source files of a VRT mosaic. The files are scanned themselves, whole, by their own band
/// numbers and with their own NoData, scaling, type, position and CRS, so a VRT that sets any
/// of these differently, or computes its values, is refused.
fn parse_vrt_sources(
    vrt_path: &Path,
    remote_source_factory: Option<&RemoteSourceFactory>,
) -> Result<Vec<PathBuf>> {
    let vrt = read_vrt(vrt_path)?;
    let unsupported = |what: String| {
        DggsStreamError::InvalidParameter(format!(
            "Unsupported VRT {vrt_path:?}: {what}. Convert it to a GeoTIFF first, for example \
             with gdal_translate"
        ))
    };

    let mut headers = SourceHeaders {
        remote: remote_source_factory,
        files: HashMap::new(),
    };
    let srs = vrt.srs.as_deref().map(srs_definition);

    // The files of the first band; every other band must list the same ones.
    let mut files: Option<Vec<PathBuf>> = None;
    for (index, band) in vrt.bands.iter().enumerate() {
        let number = band.number.unwrap_or(index + 1);
        if band.derived {
            return Err(unsupported(format!(
                "its band {number} is computed by a pixel function, and pixel functions are not \
                 supported"
            )));
        }
        let mut band_files = Vec::with_capacity(band.sources.len());
        // Whether the band's NoData value is that of one of its files.
        let mut nodata_of_a_file = false;
        for source in &band.sources {
            let path = vrt_source_path(vrt_path, &source.file);
            let source_band = source.band.as_deref().unwrap_or("1");
            if source_band.parse() != Ok(number) {
                return Err(unsupported(format!(
                    "its band {number} reads band {source_band} of {path:?}, and selecting \
                     or reordering bands is not supported"
                )));
            }
            // GDAL writes negative sizes for a window that is not set.
            if let Some([x, y, w, h]) = source.src_rect.filter(|r| r[2] >= 0.0 && r[3] >= 0.0) {
                let (width, height) = match source.size {
                    Some(size) => size,
                    None => {
                        let metadata = &headers.get(&path)?.metadata;
                        (f64::from(metadata.width), f64::from(metadata.height))
                    }
                };
                // The size of a mosaic is rounded, which trims up to half of its pixels from the
                // sources that end with it.
                let slack = |axis: usize, size: f64| {
                    let (Some(dst), Some(whole)) = (source.dst_rect, vrt.size) else {
                        return 0.0;
                    };
                    let whole = [whole.0, whole.1][axis];
                    let ends_mosaic = (dst[axis] + dst[axis + 2] - whole).abs() < 1e-3;
                    if ends_mosaic && dst[axis + 2] > 0.0 {
                        0.5 * size / dst[axis + 2]
                    } else {
                        0.0
                    }
                };
                if !(spans_whole(x, w, width, slack(0, w))
                    && spans_whole(y, h, height, slack(1, h)))
                {
                    return Err(unsupported(format!(
                        "it reads only the window {w}x{h} at ({x}, {y}) of the {width}x{height} \
                         pixels of {path:?}, and source windows are not supported"
                    )));
                }
            }
            if let (Some([x, y, w, h]), Some((width, height))) = (
                source.dst_rect.filter(|r| r[2] >= 0.0 && r[3] >= 0.0),
                vrt.size,
            ) {
                // The size of a mosaic is rounded, so its last source may reach half a pixel
                // past it.
                if !(spans_whole(-x, width, w, 0.5) && spans_whole(-y, height, h, 0.5)) {
                    return Err(unsupported(format!(
                        "its {width}x{height} pixels cut off part of {path:?}, and source \
                         windows are not supported"
                    )));
                }
            }
            if let Some(element) = &source.changed_by {
                return Err(unsupported(format!(
                    "its band {number} changes the values of {path:?} with <{element}>, and \
                     scaling and other changes of values are not supported"
                )));
            }
            if band.scale.is_some() || band.offset.is_some() {
                let header = headers.get(&path)?;
                if !header.has_scaling_of(band, number) {
                    let file = header.metadata.band_scaling(number);
                    return Err(unsupported(format!(
                        "its band {number} has scale {} and offset {}, but {path:?} has scale {} \
                         and offset {}, and setting them in a VRT is not supported",
                        band.scale.unwrap_or(1.0),
                        band.offset.unwrap_or(0.0),
                        file.scale,
                        file.offset
                    )));
                }
            }
            // A source without a value of its own is masked by the band's.
            let header = headers.get(&path)?;
            if let Some(nodata) = source.nodata.as_ref().or(band.nodata.as_ref()) {
                if !header.has_nodata(nodata) {
                    let file = header.metadata.nodata;
                    return Err(unsupported(format!(
                        "its band {number} has NoData value {nodata} for {path:?}, whose own is \
                         {}, and setting NoData in a VRT is not supported",
                        file.map_or("not set".into(), |v| v.to_string())
                    )));
                }
                // GDAL drops each file's own missing pixels, then hides those equal to the band's
                // value. That hides nothing more in a file that cannot hold the value.
                if let Some(value) = band.nodata.as_ref().filter(|v| !header.has_nodata(v)) {
                    let hidden = value.parse().ok().and_then(|v| header.marker(Some(v)));
                    if let Some(hidden) = hidden {
                        return Err(DggsStreamError::InvalidParameter(format!(
                            "Unsupported VRT {vrt_path:?}: its band {number} has NoData value \
                             {value}, which also hides the pixels of {path:?} that equal \
                             {hidden}, a valid value there (its own NoData value is {}). Pass \
                             the files as a list, folder or glob to mask each by its own value \
                             only, or convert the VRT with gdal_translate to hide those pixels \
                             too",
                            header
                                .metadata
                                .nodata
                                .map_or("not set".into(), |v| v.to_string())
                        )));
                    }
                }
                nodata_of_a_file |= band.nodata.as_ref().is_some_and(|v| header.has_nodata(v));
            } else if let Some(nodata) = header.marker(header.metadata.nodata) {
                return Err(unsupported(format!(
                    "its band {number} has no NoData value for {path:?}, whose own is {nodata}, \
                     and removing NoData in a VRT is not supported"
                )));
            }
            if let Some(srs) = &srs {
                if !header.has_crs(srs.as_deref()) {
                    return Err(unsupported(format!(
                        "its CRS ({}) is not that of {path:?} ({}), and setting a CRS in a VRT is \
                         not supported",
                        srs.as_deref().unwrap_or("which could not be read"),
                        header.crs_name()
                    )));
                }
            }
            if !header.is_placed_by(&vrt, source) {
                return Err(unsupported(format!(
                    "it places {path:?} elsewhere than the georeferencing of the file, and moving \
                     files in a VRT is not supported"
                )));
            }
            if let (Some(name), Some((format, bits))) = (&band.data_type, header.sample) {
                if !holds_samples(name, format, bits) {
                    return Err(unsupported(format!(
                        "its band {number} has type {name}, which does not hold every value of \
                         the {bits}-bit {} samples of {path:?}",
                        match format {
                            SampleFormat::Uint => "unsigned",
                            SampleFormat::Int => "signed",
                            _ => "float",
                        }
                    )));
                }
            }
            band_files.push(path);
        }
        // gdalbuildvrt gives files with different NoData values that of the first one.
        if let Some(nodata) = band.nodata.as_ref().filter(|_| !band_files.is_empty()) {
            if !nodata_of_a_file {
                return Err(unsupported(format!(
                    "its band {number} has NoData value {nodata}, which is not that of any of its \
                     files, such as {:?}, and setting NoData in a VRT is not supported",
                    band_files[0]
                )));
            }
        }
        match &files {
            None => files = Some(band_files),
            Some(first) if *first != band_files => {
                return Err(unsupported(
                    "its bands are made of different files, which is not supported".into(),
                ));
            }
            Some(_) => {}
        }
    }

    files.filter(|files| !files.is_empty()).ok_or_else(|| {
        DggsStreamError::InvalidParameter(format!(
            "No valid <SourceFilename> entries found in VRT: {vrt_path:?}"
        ))
    })
}

/// Resolve input string to a sorted list of GeoTIFF file paths or remote URLs.
///
/// `input` is a file, URL, folder, glob pattern, VRT, or comma-separated list of files and URLs.
/// Spaces around each are dropped. A name in double quotes is taken literally, with its commas,
/// spaces and wildcard characters: `"s3://bucket/east,west.tif"`. Write a double quote in such a
/// name twice.
pub fn resolve_raster_sources(input: &str) -> Result<Vec<PathBuf>> {
    resolve_raster_sources_with(input, None)
}

/// [`resolve_raster_sources`], reading the headers of remote files a VRT names through
/// `remote_source_factory` when set, as the scan itself does.
pub fn resolve_raster_sources_with(
    input: &str,
    remote_source_factory: Option<&RemoteSourceFactory>,
) -> Result<Vec<PathBuf>> {
    // 1. Comma-separated list (can contain local paths or remote URLs)
    let Some((source, quoted)) = single_source(input)? else {
        let mut paths = Vec::new();
        for source in listed_sources(input)? {
            let path = PathBuf::from(&source);
            if !is_remote_url(&source) && !path.exists() {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "Source file does not exist: {path:?}"
                )));
            }
            paths.push(path);
        }
        if paths.is_empty() {
            return Err(DggsStreamError::InvalidParameter(format!(
                "Input file path does not exist: {input}"
            )));
        }
        return Ok(paths);
    };
    let trimmed = &*source;

    // 2. GDAL VRT file
    let path = Path::new(trimmed);
    if is_vrt(trimmed) {
        return parse_vrt_sources(path, remote_source_factory);
    }

    // 3. Directory: every GeoTIFF in it. Its name may hold a comma or a wildcard character.
    if path.is_dir() {
        return tiffs_in_directory(path);
    }

    // 4. Check for single remote URL (http://, https://, s3://)
    if is_remote_url(trimmed) {
        return Ok(vec![PathBuf::from(trimmed)]);
    }

    // 5. Check for glob wildcard pattern (* or ?) in the file name
    if !quoted && (trimmed.contains('*') || trimmed.contains('?')) {
        let path_obj = Path::new(trimmed);

        let (base_dir, file_pattern) = if let Some(parent) = path_obj.parent() {
            if parent.as_os_str().is_empty() {
                (
                    Path::new("."),
                    path_obj
                        .file_name()
                        .and_then(|f| f.to_str())
                        .unwrap_or(trimmed),
                )
            } else {
                (
                    parent,
                    path_obj.file_name().and_then(|f| f.to_str()).unwrap_or("*"),
                )
            }
        } else {
            (Path::new("."), trimmed)
        };

        let results = matching_files(base_dir, |name| {
            name.to_str()
                .is_some_and(|name| glob_match(file_pattern, name))
        })?;
        if results.is_empty() {
            return Err(DggsStreamError::InvalidParameter(format!(
                "No files matched glob pattern: {} (wildcards match file names, not directories, \
                 and subdirectories are not searched)",
                trimmed
            )));
        }
        return Ok(results);
    }

    // 6. Single file
    if path.exists() {
        Ok(vec![path.to_path_buf()])
    } else {
        Err(DggsStreamError::InvalidParameter(format!(
            "Input file path does not exist: {}",
            trimmed
        )))
    }
}

/// Metadata and spatial bounds for a single tile in a mosaic
#[derive(Clone)]
pub struct TileDescriptor {
    /// 0-based index of this tile in the mosaic's tile array.
    pub tile_idx: usize,
    /// Path or remote URL to the GeoTIFF file.
    pub file_path: PathBuf,
    /// Streaming GeoTIFF reader for this tile.
    pub reader: GeoTiffStreamReader,
    /// Spatial bounding box in WGS 84 coordinates: `[min_lon, min_lat, max_lon, max_lat]`.
    pub bounds_wgs84: [f64; 4],
    /// WGS 84 position of the raster's center pixel: `(lon, lat)`.
    ///
    /// `Cutline` ownership uses a unit vector derived from this value when the
    /// descriptor is created; changing it afterwards does not affect ownership.
    pub centroid_wgs84: (f64, f64),
    /// CRS transformer for projecting raster coordinates to WGS 84.
    ///
    /// Replacing this after construction invalidates the descriptor's cached
    /// spatial state and mosaic ownership checks.
    pub crs_transformer: CrsTransformer,
    /// Source-coordinate offset equivalent to 360 degrees of longitude, for
    /// cylindrical CRSs (geographic, Mercator, ...) whose rasters may use
    /// unwrapped coordinates; None for other projections.
    lon_period: Option<(f64, f64)>,
    /// Unit vector of `centroid_wgs84`, cached so `Cutline` ownership does no
    /// trigonometry per tile.
    centroid_unit: UnitVector,
    /// The CRS input `crs_transformer` was built from (the override, or the file's EPSG
    /// code / PROJ string), identifying the effective CRS for partition fingerprints.
    crs_identity: String,
}

impl TileDescriptor {
    pub fn new(
        tile_idx: usize,
        reader: GeoTiffStreamReader,
        custom_crs: Option<&str>,
    ) -> Result<Self> {
        let (epsg_to_use, proj_to_use) = if let Some(custom) = custom_crs {
            (None, Some(custom))
        } else {
            (reader.metadata.epsg, reader.metadata.proj_string.as_deref())
        };

        // A grid file the CRS names is read the way the raster was.
        let grid_source = reader.remote_source_factory();
        let crs_transformer = CrsTransformer::from_crs_or_epsg_with(
            epsg_to_use,
            proj_to_use,
            grid_source,
        )
        .map_err(|e| match e {
            DggsStreamError::CrsNotDetected(msg) => DggsStreamError::CrsNotDetected(format!(
                "Tile {} ({:?}): {}",
                tile_idx, reader.file_path, msg
            )),
            DggsStreamError::CrsError(msg) => DggsStreamError::CrsError(format!(
                "Tile {} ({:?}): {}",
                tile_idx, reader.file_path, msg
            )),
            DggsStreamError::UnsupportedEpsg { code, detail } => DggsStreamError::UnsupportedEpsg {
                code,
                detail: format!("Tile {} ({:?}): {}", tile_idx, reader.file_path, detail),
            },
            other => other,
        })?;

        let w = reader.metadata.width as f64;
        let h = reader.metadata.height as f64;
        let gt = &reader.metadata.geotransform;

        let bounds_wgs84 = crs_transformer.transform_rect_bounds(gt, 0.0, 0.0, w, h);
        let (cx, cy) = gt.pixel_to_coord(w * 0.5, h * 0.5);
        let centroid_wgs84 = crs_transformer.transform_point(cx, cy).unwrap_or((
            (bounds_wgs84[0] + bounds_wgs84[2]) * 0.5,
            (bounds_wgs84[1] + bounds_wgs84[3]) * 0.5,
        ));

        let lon_period = source_longitude_period(&crs_transformer, centroid_wgs84);
        let mut crs_identity = match custom_crs {
            Some(custom) => format!("override:{}", custom.trim()),
            None => format!(
                "file:epsg={:?};proj={:?}",
                reader.metadata.epsg, reader.metadata.proj_string
            ),
        };
        // A grid file is named by path; its content identifies the CRS, so
        // workers holding different files under one path never match.
        if let Some(grid) = crs_transformer.datum_grid() {
            crs_identity.push_str(&format!(";ntv2={:016x}", grid.grid().digest()));
        }

        Ok(Self {
            tile_idx,
            file_path: reader.file_path.clone(),
            reader,
            bounds_wgs84,
            centroid_wgs84,
            crs_transformer,
            lon_period,
            centroid_unit: unit_vector(centroid_wgs84),
            crs_identity,
        })
    }

    /// The source-coordinate offset of 360 degrees of longitude, for cylindrical CRSs
    /// (geographic, Mercator, equal-area, ...); `None` for other projections.
    pub(crate) fn longitude_period(&self) -> Option<(f64, f64)> {
        self.lon_period
    }

    /// The CRS input this tile's transformer was built from: the CRS override when one was
    /// given, otherwise the file's EPSG code and PROJ string.
    pub fn crs_identity(&self) -> &str {
        &self.crs_identity
    }

    pub(crate) fn select_overview(&mut self, config: &MultiResolutionConfig) -> Result<bool> {
        // The probe projects the tile's center pixel, which can lie outside the
        // projection's domain while other pixels are valid. Keep the native image
        // for such a tile, as a native scan would still assign its in-domain pixels.
        let Ok(native_area) =
            crate::resolution::tile_pixel_ground_area_m2_in_bbox(self, config.bbox)
        else {
            eprintln!(
                "dggs-stream: --overview auto tile {} kept native image (pixel area unavailable)",
                self.tile_idx
            );
            return Ok(false);
        };
        let target = config
            .resolutions
            .iter()
            .map(|&r| config.grid.area_m2(r))
            .reduce(f64::min)
            .ok_or_else(|| {
                DggsStreamError::InvalidParameter(
                    "overview selection needs a target resolution".into(),
                )
            })?;
        let index = self.reader.select_overview(target / native_area)?;
        let md = &self.reader.metadata;
        eprintln!(
            "dggs-stream: --overview auto tile {} selected IFD {index} ({}x{}, IFD 0 is native)",
            self.tile_idx, md.width, md.height
        );
        Ok(index != 0)
    }

    /// Whether WGS84 `(lon, lat)` lies inside this raster's pixel grid,
    /// tested exactly by inverse-projecting into pixel space. A bounding
    /// rectangle is only a candidate filter: rotated and projected rasters do
    /// not fill their WGS84 bbox.
    pub fn contains(&self, lon: f64, lat: f64) -> bool {
        if !self.contains_rejection(lon, lat) {
            return false;
        }
        let Ok((x, y)) = self.crs_transformer.wgs84_to_source(lon, lat) else {
            return false;
        };
        self.contains_source(x, y)
    }

    /// Cheap bounding-rectangle rejection for [`Self::contains`].
    #[inline(always)]
    fn contains_rejection(&self, lon: f64, lat: f64) -> bool {
        let candidate = self.crs_transformer.rejection_bounds(self.bounds_wgs84);
        is_point_in_bbox(lon, lat, Some(candidate))
    }

    /// Whether inverse-projected source `(x, y)` lies inside this raster's pixel grid.
    #[inline(always)]
    fn contains_source(&self, x: f64, y: f64) -> bool {
        let md = &self.reader.metadata;
        let (w, h) = (md.width as f64, md.height as f64);
        let inside = |x: f64, y: f64| {
            md.geotransform
                .coord_to_pixel(x, y)
                .is_some_and(|(c, r)| (0.0..=w).contains(&c) && (0.0..=h).contains(&r))
        };
        // The inverse returns one longitude branch; a raster stored on an
        // adjacent branch (e.g. 181..182 rather than -179..-178) is the same
        // place one period away in source coordinates.
        inside(x, y)
            || (self.crs_transformer.is_longitude_periodic()
                && self
                    .lon_period
                    .is_some_and(|(px, py)| inside(x + px, y + py) || inside(x - px, y - py)))
    }
}

/// Axis-aligned source-coordinate bounds of a pixel rectangle. The affine
/// geotransform maps it to a parallelogram, so the corner bounds enclose it
/// exactly (and conservatively for ownership pruning).
fn source_rect_bounds(
    gt: &GeoTransform,
    col: f64,
    row: f64,
    width: f64,
    height: f64,
) -> Option<[f64; 4]> {
    let corners = [
        gt.pixel_to_coord(col, row),
        gt.pixel_to_coord(col + width, row),
        gt.pixel_to_coord(col, row + height),
        gt.pixel_to_coord(col + width, row + height),
    ];
    if corners.iter().any(|p| !p.0.is_finite() || !p.1.is_finite()) {
        return None;
    }
    let mut min_x = f64::INFINITY;
    let mut min_y = f64::INFINITY;
    let mut max_x = f64::NEG_INFINITY;
    let mut max_y = f64::NEG_INFINITY;
    for (x, y) in corners {
        min_x = min_x.min(x);
        min_y = min_y.min(y);
        max_x = max_x.max(x);
        max_y = max_y.max(y);
    }
    Some([min_x, min_y, max_x, max_y])
}

#[inline(always)]
fn source_bbox_intersects(a: [f64; 4], b: [f64; 4]) -> bool {
    a[0] <= b[2] && b[0] <= a[2] && a[1] <= b[3] && b[1] <= a[3]
}

/// Real-valued translation multipliers for which two intervals can intersect.
/// `None` means no translation can make them intersect when `period` is zero;
/// a nonzero period scales the intersection inequalities into a closed interval
/// of candidate multipliers. Non-finite arithmetic cannot reject, so it returns
/// the unbounded interval.
fn translation_interval(
    a_min: f64,
    a_max: f64,
    b_min: f64,
    b_max: f64,
    period: f64,
) -> Option<(f64, f64)> {
    if period == 0.0 {
        return (a_min <= b_max && b_min <= a_max).then_some((f64::NEG_INFINITY, f64::INFINITY));
    }
    let lo = (a_min - b_max) / period;
    let hi = (a_max - b_min) / period;
    if !lo.is_finite() || !hi.is_finite() {
        return Some((f64::NEG_INFINITY, f64::INFINITY));
    }
    Some((lo.min(hi), lo.max(hi)))
}

/// Conservative overlap test in a shared source CRS. Cylindrical rasters may
/// store the same longitude any number of periods apart; test whether one
/// integer period translation can make the two bounding rectangles intersect.
fn source_bboxes_overlap(a: [f64; 4], b: [f64; 4], lon_period: Option<(f64, f64)>) -> bool {
    let Some((px, py)) = lon_period else {
        return source_bbox_intersects(a, b);
    };
    let Some((mut lo, mut hi)) = translation_interval(a[0], a[2], b[0], b[2], px) else {
        return false;
    };
    let Some((ylo, yhi)) = translation_interval(a[1], a[3], b[1], b[3], py) else {
        return false;
    };
    lo = lo.max(ylo);
    hi = hi.min(yhi);
    if lo > hi {
        return false;
    }
    // Roundoff in the probe-derived period can move an exact integer solution
    // by a tiny amount. Prefer a cheap false-positive overlap over rejecting a
    // boundary-touching pair.
    let tolerance = 1e-9 * lo.abs().max(hi.abs()).max(1.0);
    (lo - tolerance).ceil() <= (hi + tolerance).floor()
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum SourceOverlapMode {
    /// Source coordinates uniquely identify a location, so direct bbox comparison is safe.
    Direct,
    /// Source coordinates repeat by this vector every 360 degrees of longitude.
    Periodic((f64, f64)),
    /// The CRS is longitude-periodic but its period could not be established.
    Unknown,
}

fn periods_compatible(a: (f64, f64), b: (f64, f64)) -> bool {
    let scale =
        a.0.abs()
            .max(a.1.abs())
            .max(b.0.abs())
            .max(b.1.abs())
            .max(1.0);
    let tolerance = 1e-9 * scale;
    let direct = (a.0 - b.0).abs() <= tolerance && (a.1 - b.1).abs() <= tolerance;
    let opposite = (a.0 + b.0).abs() <= tolerance && (a.1 + b.1).abs() <= tolerance;
    direct || opposite
}

fn select_source_overlap_mode(
    periodic_crs: bool,
    tile_period: Option<(f64, f64)>,
    other_period: Option<(f64, f64)>,
) -> SourceOverlapMode {
    if !periodic_crs {
        return SourceOverlapMode::Direct;
    }
    match (tile_period, other_period) {
        (Some(a), Some(b)) if periods_compatible(a, b) => SourceOverlapMode::Periodic(a),
        (Some(a), None) => SourceOverlapMode::Periodic(a),
        (None, Some(b)) => SourceOverlapMode::Periodic(b),
        _ => SourceOverlapMode::Unknown,
    }
}

fn source_overlap_mode(tile: &TileDescriptor, other: &TileDescriptor) -> SourceOverlapMode {
    select_source_overlap_mode(
        tile.crs_transformer.is_longitude_periodic(),
        tile.lon_period,
        other.lon_period,
    )
}

fn period_repeats_in_forward_projection(
    crs: &CrsTransformer,
    vector: (f64, f64),
    lat: f64,
) -> bool {
    for probe_lon in [0.0, 37.0, -73.0] {
        for probe_lat in [
            lat,
            (lat - 10.0).clamp(-60.0, 60.0),
            (lat + 10.0).clamp(-60.0, 60.0),
        ] {
            let Ok(p) = crs.wgs84_to_source(probe_lon, probe_lat) else {
                return false;
            };
            let Ok(unshifted) = crs.transform_point(p.0, p.1) else {
                return false;
            };
            let Ok(shifted_wgs) = crs.transform_point(p.0 + vector.0, p.1 + vector.1) else {
                return false;
            };
            if chord_sq(unit_vector(unshifted), unit_vector(shifted_wgs)) > 1e-20 {
                return false;
            }
        }
    }
    true
}

/// The source-coordinate offset of 360 degrees of longitude when the CRS is
/// cylindrical. Local inverse probes estimate which source axis represents
/// longitude and the period's magnitude; a bounded minimization then refines
/// the period in the forward direction. This avoids treating datum-shift
/// nonlinearity over a few degrees as the rate of a full rotation.
fn source_longitude_period(crs: &CrsTransformer, (_lon, lat): (f64, f64)) -> Option<(f64, f64)> {
    if !crs.is_longitude_periodic() {
        return None;
    }
    if let Some(period) = crs.exact_source_period() {
        return Some(period);
    }
    let lat = lat.clamp(-60.0, 60.0);
    // Longitude zero keeps the estimator away from the inverse-projection
    // branch cut; the period is a CRS property and does not depend on the
    // longitude at which it is measured.
    let p0 = crs.wgs84_to_source(0.0, lat).ok()?;
    let p10 = crs.wgs84_to_source(10.0, lat).ok()?;
    let d = (p10.0 - p0.0, p10.1 - p0.1);
    if !d.0.is_finite() || !d.1.is_finite() {
        return None;
    }
    let longitude_in_x = d.0.abs() >= d.1.abs();
    let component = if longitude_in_x { d.0 } else { d.1 };
    let estimate = component.abs() * 36.0;
    if !(estimate.is_finite() && estimate > 0.0) {
        return None;
    }

    let shifted = |point: (f64, f64), period: f64| {
        if longitude_in_x {
            (point.0 + period, point.1)
        } else {
            (point.0, point.1 + period)
        }
    };
    let base_wgs = crs.transform_point(p0.0, p0.1).ok()?;
    let base_unit = unit_vector(base_wgs);
    let displacement = |period: f64| {
        let q = shifted(p0, period);
        crs.transform_point(q.0, q.1)
            .map(|wgs| chord_sq(base_unit, unit_vector(wgs)))
            .unwrap_or(f64::INFINITY)
    };

    // The true period makes the forward projection repeat exactly. Near that
    // period the squared chord displacement is unimodal; the initial inverse
    // slope only needs to place it inside this broad bracket. Golden-section
    // refinement removes the error caused by nonlinear datum transformations.
    let mut lo = estimate * 0.95;
    let mut hi = estimate * 1.05;
    let inv_phi = (5.0_f64.sqrt() - 1.0) * 0.5;
    let mut c = hi - inv_phi * (hi - lo);
    let mut d2 = lo + inv_phi * (hi - lo);
    let mut fc = displacement(c);
    let mut fd = displacement(d2);
    let mut best = if fc <= fd { (fc, c) } else { (fd, d2) };
    for _ in 0..70 {
        if fc < fd {
            hi = d2;
            d2 = c;
            fd = fc;
            c = hi - inv_phi * (hi - lo);
            fc = displacement(c);
            if fc < best.0 {
                best = (fc, c);
            }
        } else {
            lo = c;
            c = d2;
            fc = fd;
            d2 = lo + inv_phi * (hi - lo);
            fd = displacement(d2);
            if fd < best.0 {
                best = (fd, d2);
            }
        }
    }
    let period = best.1;
    if !period.is_finite() || period <= 0.0 {
        return None;
    }
    let vector = if longitude_in_x {
        (period, 0.0)
    } else {
        (0.0, period)
    };

    // A minimum at the probe point is necessary but not sufficient: with a
    // nonlinear datum shift a wrong period can accidentally repeat there.
    // Verify the same vector at several longitudes and nearby latitudes.
    if !period_repeats_in_forward_projection(crs, vector, lat) {
        return None;
    }

    // Every whole number of turns also repeats, but ownership needs the
    // fundamental period: using 2P would miss tiles stored an odd number of
    // branches away. Reduce accidental multiples introduced at a projection
    // seam. The divisor loop is bounded so a degenerate projection cannot
    // halve forever.
    let mut fundamental = vector;
    'reduce: for _ in 0..8 {
        // Prime divisors cover every integer turn multiple that a 10-degree
        // inverse probe can produce near a seam (at most about 37 turns).
        for divisor in [
            2.0, 3.0, 5.0, 7.0, 11.0, 13.0, 17.0, 19.0, 23.0, 29.0, 31.0, 37.0,
        ] {
            let reduced = (fundamental.0 / divisor, fundamental.1 / divisor);
            if reduced.0.hypot(reduced.1) > 0.0
                && period_repeats_in_forward_projection(crs, reduced, lat)
            {
                fundamental = reduced;
                continue 'reduce;
            }
        }
        break;
    }
    Some(fundamental)
}

/// Squared chord length between two WGS84 points on the unit sphere; a
/// monotone, wrap-safe proxy for great-circle distance.
type UnitVector = (f64, f64, f64);

/// Point on the unit sphere for WGS84 `(lon, lat)` in degrees.
fn unit_vector((lon, lat): (f64, f64)) -> UnitVector {
    let (lon, lat) = (lon.to_radians(), lat.to_radians());
    (lat.cos() * lon.cos(), lat.cos() * lon.sin(), lat.sin())
}

/// Squared chord length between two unit vectors (monotone in great-circle distance).
fn chord_sq(p: UnitVector, q: UnitVector) -> f64 {
    (p.0 - q.0).powi(2) + (p.1 - q.1).powi(2) + (p.2 - q.2).powi(2)
}

/// Global chunk reference across all tiles in a mosaic, sorted by latitude
#[derive(Debug, Clone, Copy)]
pub struct MosaicChunkRef {
    /// Index of the parent tile within the mosaic's tile array.
    pub tile_idx: usize,
    /// 0-based chunk index within the parent tile's chunk layout.
    pub chunk_idx: u32,
    /// Northernmost (maximum) latitude bound of this chunk in WGS 84 coordinates.
    pub north_lat: f64,
    /// Southernmost (minimum) latitude bound of this chunk in WGS 84 coordinates.
    pub south_lat: f64,
    /// Whether this chunk spatially overlaps with another tile in the mosaic.
    pub has_overlap: bool,
}

/// A tile's bounds, as tests for overlap with other tiles use them.
struct TileFootprint {
    /// WGS 84 bounds no point of the tile lies outside.
    rejection: [f64; 4],
    /// Bounds in the tile's own CRS; `None` when not finite.
    source: Option<[f64; 4]>,
}

impl TileFootprint {
    fn new(tile: &TileDescriptor) -> Self {
        let md = &tile.reader.metadata;
        Self {
            rejection: tile.crs_transformer.rejection_bounds(tile.bounds_wgs84),
            source: source_rect_bounds(
                &md.geotransform,
                0.0,
                0.0,
                md.width as f64,
                md.height as f64,
            ),
        }
    }
}

/// Whether the pixel rectangle `[col, row, width, height]` of tile `tile_idx`, whose WGS 84
/// bounds are `bounds`, may meet another tile. Bounding rectangles decide, so it can claim an
/// overlap that is not there but never misses one.
fn rect_meets_other_tile(
    tiles: &[TileDescriptor],
    footprints: &[TileFootprint],
    tile_idx: usize,
    [col, row, width, height]: [f64; 4],
    bounds: [f64; 4],
) -> bool {
    if tiles.len() <= 1 {
        return false;
    }
    let tile = &tiles[tile_idx];
    let rejection = tile.crs_transformer.rejection_bounds(bounds);
    let source = source_rect_bounds(&tile.reader.metadata.geotransform, col, row, width, height);
    tiles
        .iter()
        .zip(footprints)
        .enumerate()
        .any(|(other_idx, (other, footprint))| {
            if other_idx == tile_idx {
                return false;
            }
            let mode = source_overlap_mode(tile, other);
            let shared_source_space = other.crs_identity == tile.crs_identity
                && mode != SourceOverlapMode::Unknown
                // `+over` permits unwrapped longitude branches even
                // in projections this probe cannot model periodically.
                && !tile.crs_identity.contains("+over");
            if !shared_source_space {
                return rect_intersects_bbox(&rejection, &footprint.rejection);
            }
            match (source, footprint.source) {
                (Some(a), Some(b)) => match mode {
                    SourceOverlapMode::Direct => source_bbox_intersects(a, b),
                    SourceOverlapMode::Periodic(period) => {
                        source_bboxes_overlap(a, b, Some(period))
                    }
                    SourceOverlapMode::Unknown => unreachable!(),
                },
                // Missing or non-finite source bounds cannot reject.
                _ => true,
            }
        })
}

/// One inverse-projected point, reusable for tiles built from the same CRS definition.
struct InverseCache<'a> {
    crs_identity: Option<&'a str>,
    source: Option<(f64, f64)>,
}

impl<'a> InverseCache<'a> {
    fn new() -> Self {
        Self {
            crs_identity: None,
            source: None,
        }
    }

    #[inline(always)]
    fn source_for(&mut self, tile: &'a TileDescriptor, lon: f64, lat: f64) -> Option<(f64, f64)> {
        if self.crs_identity != Some(tile.crs_identity()) {
            self.source = tile.crs_transformer.wgs84_to_source(lon, lat).ok();
            self.crs_identity = Some(tile.crs_identity());
        }
        self.source
    }

    #[inline(always)]
    fn contains(&mut self, tile: &'a TileDescriptor, lon: f64, lat: f64) -> bool {
        tile.contains_rejection(lon, lat)
            && self
                .source_for(tile, lon, lat)
                .is_some_and(|source| tile.contains_source(source.0, source.1))
    }
}

/// Multi-file mosaic reader managing tile descriptors and globally interleaved chunk prefetching
pub struct MosaicReader {
    /// Descriptors for all constituent GeoTIFF tiles in the mosaic.
    pub tiles: Vec<TileDescriptor>,
    /// Global spatial bounding box encompassing all tiles in WGS 84 coordinates: `[min_lon, min_lat, max_lon, max_lat]`.
    pub mosaic_bounds_wgs84: [f64; 4],
    /// Strategy used to resolve pixel ownership in overlapping tile regions.
    pub overlap_rule: OverlapRule,
    /// Globally interleaved chunk references across all tiles, sorted North-to-South by latitude.
    pub chunk_refs: Vec<MosaicChunkRef>,
    /// Maximum number of samples (bands) per pixel across all tiles in the mosaic.
    pub max_samples_per_pixel: u16,
    /// The WGS 84 bounding box the mosaic was opened with (it pruned `chunk_refs`, and scans
    /// clip samples to it), recorded for partition fingerprints.
    pub bbox: Option<[f64; 4]>,
    /// Files that miss `bbox`, kept for interpolation stencils near its edge.
    pub(crate) context: Arc<ContextTiles>,
}

/// The files of a mosaic that miss its bbox. Interpolation stencils of cells near the
/// bbox edge can reach them, so each is kept by path and bounds and opened when a stencil
/// reaches it. At most four stay open, least recently used first out: keeping
/// every reader would hold each file's chunk index, or a remote file's whole body when
/// its server ignores range requests, for a small bbox over a large mosaic.
#[derive(Default)]
pub(crate) struct ContextTiles {
    tiles: Vec<ContextTile>,
    custom_crs: Option<String>,
    remote_source_factory: Option<RemoteSourceFactory>,
    /// Open files by position in `tiles`, least recently used first.
    open: Mutex<Vec<(usize, Arc<TileDescriptor>)>>,
}

impl ContextTiles {
    const OPEN: usize = 4;
}

struct ContextTile {
    /// Index of the file among the mosaic's inputs, as [`TileDescriptor::tile_idx`].
    tile_idx: usize,
    path: PathBuf,
    rejection_bounds: [f64; 4],
}

/// The [`DggsStreamError::InvalidParameter`] message [`MosaicReader::open`] returns when
/// the configured bbox misses every tile. Callers for which the bbox only narrows a scan
/// (filter pushdown) match it to return an empty result instead.
pub const NO_TILES_IN_BBOX: &str = "No mosaic tiles intersect the requested bounding box";

impl MosaicReader {
    /// Create a 1-tile MosaicReader from an existing single GeoTiffStreamReader
    pub fn from_single_reader(
        reader: GeoTiffStreamReader,
        bbox: Option<[f64; 4]>,
        custom_crs: Option<&str>,
    ) -> Result<Self> {
        let desc = TileDescriptor::new(0, reader, custom_crs)?;
        let m_bounds = desc.bounds_wgs84;
        let max_spp = desc.reader.metadata.samples_per_pixel;
        let tiles = vec![desc];

        let mut chunk_refs = Vec::new();
        let tile = &tiles[0];
        let total_chunks = tile.reader.chunk_layout.total_chunks;
        let gt = &tile.reader.metadata.geotransform;
        let crs_trans = &tile.crs_transformer;

        for chunk_idx in 0..total_chunks {
            let chunk_bounds = tile.reader.chunk_layout.get_chunk_bounds(
                chunk_idx,
                tile.reader.metadata.width,
                tile.reader.metadata.height,
            );

            let bounds = crs_trans.transform_rect_bounds(
                gt,
                chunk_bounds.col_offset as f64,
                chunk_bounds.row_offset as f64,
                chunk_bounds.width as f64,
                chunk_bounds.height as f64,
            );

            if let Some(ref b) = bbox {
                if !bounds_intersect_bbox(crs_trans, bounds, b) {
                    continue;
                }
            }

            chunk_refs.push(MosaicChunkRef {
                tile_idx: 0,
                chunk_idx,
                north_lat: bounds[3],
                south_lat: bounds[1],
                has_overlap: false,
            });
        }

        chunk_refs.sort_by(|a, b| {
            b.north_lat
                .partial_cmp(&a.north_lat)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.chunk_idx.cmp(&b.chunk_idx))
        });

        Ok(Self {
            tiles,
            mosaic_bounds_wgs84: m_bounds,
            overlap_rule: OverlapRule::Cutline,
            chunk_refs,
            max_samples_per_pixel: max_spp,
            bbox,
            context: Arc::default(),
        })
    }

    /// Open a collection of GeoTIFF tiles as a unified mosaic
    pub fn open(
        paths: &[PathBuf],
        bbox: Option<[f64; 4]>,
        custom_crs: Option<&str>,
        overlap_rule: OverlapRule,
    ) -> Result<Self> {
        Self::open_with_remote_source_factory(paths, bbox, custom_crs, overlap_rule, None)
    }

    /// Open a mosaic, resolving tile byte sources through
    /// remote_source_factory when set.
    pub fn open_with_remote_source_factory(
        paths: &[PathBuf],
        bbox: Option<[f64; 4]>,
        custom_crs: Option<&str>,
        overlap_rule: OverlapRule,
        remote_source_factory: Option<&RemoteSourceFactory>,
    ) -> Result<Self> {
        if paths.is_empty() {
            return Err(DggsStreamError::InvalidParameter(
                "Mosaic paths list cannot be empty".to_string(),
            ));
        }

        let mut tiles = Vec::with_capacity(paths.len());
        let mut context = ContextTiles {
            custom_crs: custom_crs.map(str::to_owned),
            remote_source_factory: remote_source_factory.cloned(),
            ..ContextTiles::default()
        };
        let mut m_min_lon = f64::INFINITY;
        let mut m_min_lat = f64::INFINITY;
        let mut m_max_lon = f64::NEG_INFINITY;
        let mut m_max_lat = f64::NEG_INFINITY;
        let mut max_spp = 1u16;

        for (idx, p) in paths.iter().enumerate() {
            let reader =
                GeoTiffStreamReader::open_with_remote_source_factory(p, remote_source_factory)?;
            max_spp = max_spp.max(reader.metadata.samples_per_pixel);
            let desc = TileDescriptor::new(idx, reader, custom_crs)?;

            // Tiles that miss the bbox stream no chunks; keep them by path only, for
            // interpolation stencils that reach past the bbox's edge.
            if let Some(ref b) = bbox {
                let tb = desc.crs_transformer.rejection_bounds(desc.bounds_wgs84);
                if !rect_intersects_bbox(&tb, b) {
                    context.tiles.push(ContextTile {
                        tile_idx: idx,
                        path: p.clone(),
                        rejection_bounds: tb,
                    });
                    continue;
                }
            }

            m_min_lon = m_min_lon.min(desc.bounds_wgs84[0]);
            m_min_lat = m_min_lat.min(desc.bounds_wgs84[1]);
            m_max_lon = m_max_lon.max(desc.bounds_wgs84[2]);
            m_max_lat = m_max_lat.max(desc.bounds_wgs84[3]);

            tiles.push(desc);
        }

        if tiles.is_empty() {
            return Err(DggsStreamError::InvalidParameter(
                NO_TILES_IN_BBOX.to_string(),
            ));
        }

        let mut mosaic = Self::from_tiles(
            tiles,
            [m_min_lon, m_min_lat, m_max_lon, m_max_lat],
            overlap_rule,
            max_spp,
            bbox,
        );
        mosaic.context = Arc::new(context);
        Ok(mosaic)
    }

    fn from_tiles(
        tiles: Vec<TileDescriptor>,
        bounds: [f64; 4],
        overlap_rule: OverlapRule,
        max_spp: u16,
        bbox: Option<[f64; 4]>,
    ) -> Self {
        // Build globally latitude-sorted chunk list across all tiles
        let footprints: Vec<_> = tiles.iter().map(TileFootprint::new).collect();
        let mut chunk_refs = Vec::new();
        for (tile_idx, tile) in tiles.iter().enumerate() {
            let total_chunks = tile.reader.chunk_layout.total_chunks;
            let gt = &tile.reader.metadata.geotransform;
            let crs_trans = &tile.crs_transformer;

            for chunk_idx in 0..total_chunks {
                let chunk_bounds = tile.reader.chunk_layout.get_chunk_bounds(
                    chunk_idx,
                    tile.reader.metadata.width,
                    tile.reader.metadata.height,
                );

                let bounds = crs_trans.transform_rect_bounds(
                    gt,
                    chunk_bounds.col_offset as f64,
                    chunk_bounds.row_offset as f64,
                    chunk_bounds.width as f64,
                    chunk_bounds.height as f64,
                );

                if let Some(ref b) = bbox {
                    if !bounds_intersect_bbox(crs_trans, bounds, b) {
                        continue;
                    }
                }

                let c_min_lat = bounds[1];
                let c_max_lat = bounds[3];

                let has_overlap = overlap_rule != OverlapRule::Average
                    && rect_meets_other_tile(
                        &tiles,
                        &footprints,
                        tile_idx,
                        [
                            chunk_bounds.col_offset as f64,
                            chunk_bounds.row_offset as f64,
                            chunk_bounds.width as f64,
                            chunk_bounds.height as f64,
                        ],
                        bounds,
                    );

                chunk_refs.push(MosaicChunkRef {
                    tile_idx,
                    chunk_idx,
                    north_lat: c_max_lat,
                    south_lat: c_min_lat,
                    has_overlap,
                });
            }
        }

        // Sort all chunks from all tiles globally in North-to-South order
        chunk_refs.sort_by(|a, b| {
            b.north_lat
                .partial_cmp(&a.north_lat)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.tile_idx.cmp(&b.tile_idx))
                .then_with(|| a.chunk_idx.cmp(&b.chunk_idx))
        });

        Self {
            tiles,
            mosaic_bounds_wgs84: bounds,
            overlap_rule,
            chunk_refs,
            max_samples_per_pixel: max_spp,
            bbox,
            context: Arc::default(),
        }
    }

    /// Return a shallow clone sharing the tile readers and context while replacing `chunk_refs`.
    pub(crate) fn with_chunk_refs(&self, chunk_refs: Vec<MosaicChunkRef>) -> Self {
        Self {
            tiles: self.tiles.clone(),
            mosaic_bounds_wgs84: self.mosaic_bounds_wgs84,
            overlap_rule: self.overlap_rule,
            chunk_refs,
            max_samples_per_pixel: self.max_samples_per_pixel,
            bbox: self.bbox,
            context: Arc::clone(&self.context),
        }
    }

    /// Select preview images after resolving auto transfer against the native raster.
    pub(crate) fn for_overview_scan(
        self: Arc<Self>,
        config: &MultiResolutionConfig,
        transfer: TransferMode,
    ) -> Result<Arc<Self>> {
        if !config.auto_overview {
            return Ok(self);
        }
        config.validate()?;
        if matches!(transfer, TransferMode::Overlay { .. }) {
            eprintln!("dggs-stream: --overview auto selected native images for overlay");
            return Ok(self);
        }
        let mut tiles = self.tiles.clone();
        let mut changed = false;
        for tile in &mut tiles {
            changed |= tile.select_overview(config)?;
        }
        if !changed {
            return Ok(self);
        }
        Ok(Arc::new(Self::from_tiles(
            tiles,
            self.mosaic_bounds_wgs84,
            self.overlap_rule,
            self.max_samples_per_pixel,
            self.bbox,
        )))
    }

    /// Whether files that miss the bbox are kept for interpolation stencils.
    pub(crate) fn has_context(&self) -> bool {
        !self.context.tiles.is_empty()
    }

    /// Rejection bounds of each file that misses the bbox, by its position for
    /// [`Self::context_tile`]. Each contains every point the file contains.
    pub(crate) fn context_bounds(&self) -> impl Iterator<Item = (usize, [f64; 4])> + '_ {
        self.context
            .tiles
            .iter()
            .enumerate()
            .map(|(i, t)| (i, t.rejection_bounds))
    }

    /// The file at position `i` of [`Self::context_bounds`], opened with the mosaic's CRS
    /// override and remote source factory unless it is among the few kept open.
    pub(crate) fn context_tile(&self, i: usize) -> Result<Arc<TileDescriptor>> {
        let mut open = self
            .context
            .open
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(pos) = open.iter().position(|(idx, _)| *idx == i) {
            let entry = open.remove(pos);
            let tile = Arc::clone(&entry.1);
            open.push(entry);
            return Ok(tile);
        }
        let entry = &self.context.tiles[i];
        let tile = GeoTiffStreamReader::open_with_remote_source_factory(
            &entry.path,
            self.context.remote_source_factory.as_ref(),
        )
        .and_then(|reader| {
            TileDescriptor::new(entry.tile_idx, reader, self.context.custom_crs.as_deref())
        })
        .map_err(|e| {
            DggsStreamError::StreamFailed(format!(
                "opening {:?} for samples outside the bbox: {e}",
                entry.path
            ))
        })?;
        let tile = Arc::new(tile);
        if open.len() == ContextTiles::OPEN {
            open.remove(0);
        }
        open.push((i, Arc::clone(&tile)));
        Ok(tile)
    }

    /// How many files outside the bbox are open, for tests.
    #[cfg(test)]
    pub(crate) fn open_context_tiles(&self) -> usize {
        self.context.open.lock().map_or(0, |open| open.len())
    }

    /// Among `candidates`, files that all contain `(lon, lat)`, the one the overlap rule
    /// gives the point to: the earliest input under `First`, the nearest center under
    /// `Cutline` (ties to the earlier input), the earliest under `Average`. Works across
    /// [`Self::tiles`] and [`Self::context_tile`]s, by input order.
    pub(crate) fn pick_owner(
        &self,
        candidates: &[&TileDescriptor],
        lon: f64,
        lat: f64,
    ) -> Option<usize> {
        let by_input = |&(_, t): &(usize, &&TileDescriptor)| t.tile_idx;
        match self.overlap_rule {
            OverlapRule::First | OverlapRule::Average => candidates
                .iter()
                .enumerate()
                .min_by_key(by_input)
                .map(|(i, _)| i),
            OverlapRule::Cutline => {
                let p = unit_vector((lon, lat));
                candidates
                    .iter()
                    .enumerate()
                    .min_by(|a, b| {
                        chord_sq(p, a.1.centroid_unit)
                            .total_cmp(&chord_sq(p, b.1.centroid_unit))
                            .then(by_input(a).cmp(&by_input(b)))
                    })
                    .map(|(i, _)| i)
            }
        }
    }

    /// Whether another tile may own some pixel of the block `cols` x `rows` of tile
    /// `tile_idx`, going by their centers. `false` means
    /// [`is_point_owned_by`](Self::is_point_owned_by) holds for each of them.
    pub(crate) fn block_is_contested(
        &self,
        tile_idx: usize,
        cols: &std::ops::Range<u32>,
        rows: &std::ops::Range<u32>,
    ) -> bool {
        if self.tiles.len() <= 1 || self.overlap_rule == OverlapRule::Average {
            return false;
        }
        // A quarter pixel inside the block's edge, so tiles that only touch do not meet.
        let rect = [
            f64::from(cols.start) + 0.25,
            f64::from(rows.start) + 0.25,
            cols.len() as f64 - 0.5,
            rows.len() as f64 - 0.5,
        ];
        let tile = &self.tiles[tile_idx];
        let bounds = tile.crs_transformer.transform_rect_bounds(
            &tile.reader.metadata.geotransform,
            rect[0],
            rect[1],
            rect[2],
            rect[3],
        );
        let footprints: Vec<_> = self.tiles.iter().map(TileFootprint::new).collect();
        rect_meets_other_tile(&self.tiles, &footprints, tile_idx, rect, bounds)
    }

    /// Check if point is owned by tile_idx under current overlap rule
    #[inline(always)]
    pub fn is_point_owned_by(&self, tile_idx: usize, lon: f64, lat: f64) -> bool {
        if self.tiles.len() <= 1 || self.overlap_rule == OverlapRule::Average {
            return true;
        }

        let mut inverse = InverseCache::new();
        match self.overlap_rule {
            OverlapRule::Average => true,
            OverlapRule::First => !self.tiles[..tile_idx]
                .iter()
                .any(|t| inverse.contains(t, lon, lat)),
            OverlapRule::Cutline => {
                // The point's vector is computed once and centroid vectors are
                // cached, so each other tile costs a few multiplies; the exact
                // containment test still runs only for tiles whose center is nearer.
                // Inverse projection is shared when those tiles use the same CRS.
                let p = unit_vector((lon, lat));
                let own = chord_sq(p, self.tiles[tile_idx].centroid_unit);
                // Ties go to the lower tile index.
                !self.tiles.iter().enumerate().any(|(idx, t)| {
                    if idx == tile_idx {
                        return false;
                    }
                    let d = chord_sq(p, t.centroid_unit);
                    (d < own || (d == own && idx < tile_idx)) && inverse.contains(t, lon, lat)
                })
            }
        }
    }

    /// Total pixel count across all tiles in the mosaic
    pub fn total_pixels(&self) -> u64 {
        self.tiles
            .iter()
            .map(|t| (t.reader.metadata.width as u64) * (t.reader.metadata.height as u64))
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signed_samples_need_a_signed_type_of_their_size() {
        for (name, bits, holds) in [
            ("Int16", 16, true),
            ("Float32", 16, true),
            ("Float32", 32, false),
            ("Float64", 32, true),
            ("UInt32", 16, false),
            ("Int8", 16, false),
            ("Byte", 8, false),
        ] {
            assert_eq!(
                holds_samples(name, SampleFormat::Int, bits),
                holds,
                "{name} {bits}"
            );
        }
    }

    #[test]
    fn source_bbox_overlap_tracks_periodic_longitude_branches() {
        let disjoint = source_bboxes_overlap([0.0, 0.0, 10.0, 10.0], [20.0, 0.0, 30.0, 10.0], None);
        assert!(!disjoint);
        assert!(source_bboxes_overlap(
            [0.0, 0.0, 10.0, 10.0],
            [5.0, 0.0, 15.0, 10.0],
            None,
        ));

        let period = Some((360.0, 0.0));
        assert!(source_bboxes_overlap(
            [350.0, 0.0, 360.0, 10.0],
            [0.0, 0.0, 10.0, 10.0],
            period,
        ));
        assert!(source_bboxes_overlap(
            [710.0, 0.0, 720.0, 10.0],
            [0.0, 0.0, 10.0, 10.0],
            period,
        ));
        assert!(!source_bboxes_overlap(
            [0.0, 0.0, 10.0, 10.0],
            [100.0, 0.0, 110.0, 10.0],
            period,
        ));
    }

    #[test]
    fn longitude_periods_compare_up_to_direction_and_probe_roundoff() {
        assert!(periods_compatible((360.0, 0.0), (-360.0, 0.0)));
        assert!(periods_compatible(
            (40_075_016.0, 0.0),
            (-40_075_016.000001, 0.0),
        ));
        assert!(!periods_compatible((360.0, 0.0), (359.0, 0.0)));
    }

    #[test]
    fn cylindrical_period_probe_is_forward_validated() {
        let simple =
            CrsTransformer::from_proj_string("+proj=eqc +ellps=WGS84 +units=m +no_defs").unwrap();
        assert!(simple.is_longitude_periodic());
        assert!(source_longitude_period(&simple, (0.0, 0.0)).is_some());

        // Datum rotations make the inverse longitude relation nonlinear, but
        // forward refinement still recovers the exact full-cycle period rather
        // than extrapolating a local slope.
        let shifted = CrsTransformer::from_proj_string(
            "+proj=eqc +ellps=intl +towgs84=1000,2000,3000,30,20,10,100 +units=m +no_defs",
        )
        .unwrap();
        assert!(shifted.is_longitude_periodic());
        let period = source_longitude_period(&shifted, (0.0, 0.0)).unwrap();
        let expected = 2.0 * std::f64::consts::PI * 6_378_388.0;
        assert!((period.0 - expected).abs() < 1e-3);
        assert_eq!(period.1, 0.0);

        let swapped =
            CrsTransformer::from_proj_string("+proj=longlat +datum=WGS84 +axis=neu +no_defs")
                .unwrap();
        let period = source_longitude_period(&swapped, (0.0, 0.0)).unwrap();
        assert_eq!(period.0, 0.0);
        assert!((period.1 - 360.0).abs() < 1e-6);

        // lon_0=-175 puts the projection seam near input longitude 5, between
        // the two inverse probes. The estimate must still reduce to one turn,
        // not a whole multiple accepted by repeatability alone.
        let seamed = CrsTransformer::from_proj_string(
            "+proj=eqc +lon_0=-175 +ellps=WGS84 +units=m +no_defs",
        )
        .unwrap();
        let period = source_longitude_period(&seamed, (0.0, 0.0)).unwrap();
        let expected = 2.0 * std::f64::consts::PI * 6_378_137.0;
        assert!((period.0 - expected).abs() < 1e-3);
        assert_eq!(period.1, 0.0);
    }

    #[test]
    fn failed_period_probe_is_unknown_not_directly_comparable() {
        // Non-cylindrical projected CRSs are directly comparable even though
        // they have no longitude period. Period-probe failure in a cylindrical
        // CRS is instead unknown, because adjacent longitude branches may be
        // the same ground and cannot be rejected by direct source ordering.
        assert_eq!(
            select_source_overlap_mode(false, None, None),
            SourceOverlapMode::Direct
        );
        assert_eq!(
            select_source_overlap_mode(true, None, None),
            SourceOverlapMode::Unknown
        );
        assert_eq!(
            select_source_overlap_mode(true, Some((360.0, 0.0)), Some((-360.0, 0.0))),
            SourceOverlapMode::Periodic((360.0, 0.0))
        );
    }

    #[test]
    fn periodic_source_overlap_requires_one_shared_translation() {
        // X could meet after one translation and Y after ten, but no single
        // longitude translation satisfies both axes.
        assert!(!source_bboxes_overlap(
            [350.0, 100.0, 360.0, 110.0],
            [0.0, 0.0, 10.0, 10.0],
            Some((360.0, 10.0)),
        ));
    }
}
