//! LAS 1.0–1.4 header, VLR/EVLR metadata, CRS resolution, and COPC 1.0 octree hierarchy.

use std::collections::HashSet;

use laz::LazVlr;

use crate::crs::CrsTransformer;
use crate::error::{DggsStreamError, Result};
use crate::io::http_range::RemoteSourceFactory;
use crate::raster::metadata::{extract_crs_from_geokeys, parse_wkt_or_ascii_to_proj};

use super::io::CopcByteSource;

const LAS_SIGNATURE: &[u8; 4] = b"LASF";
const MIN_HEADER_SIZE: u16 = 227;
const VLR_HEADER_SIZE: usize = 54;
const EVLR_HEADER_SIZE: usize = 60;
const COPC_INFO_SIZE: usize = 160;
const HIERARCHY_ENTRY_SIZE: usize = 32;
const MAX_HIERARCHY_DEPTH: i32 = 32;
const MAX_HIERARCHY_NODES: usize = 10_000_000;
const MAX_VLR_COUNT: usize = 100_000;

/// Public LAS header fields relevant for point decoding and spatial planning.
#[derive(Debug, Clone)]
pub struct LasHeader {
    pub version_major: u8,
    pub version_minor: u8,
    pub header_size: u16,
    pub offset_to_point_data: u64,
    pub number_of_vlrs: u32,
    pub is_compressed: bool,
    pub point_format: u8,
    pub point_record_length: u16,
    pub point_count: u64,
    pub scale: [f64; 3],
    pub offset: [f64; 3],
    pub min: [f64; 3],
    pub max: [f64; 3],
    pub start_of_first_evlr: u64,
    pub number_of_evlrs: u32,
}

/// COPC 1.0 Info VLR payload (`user_id = "copc"`, `record_id = 1`).
#[derive(Debug, Clone, Copy)]
pub struct CopcInfo {
    pub center: [f64; 3],
    pub halfsize: f64,
    pub spacing: f64,
    pub root_hier_offset: u64,
    pub root_hier_size: u64,
    pub gpstime_min: f64,
    pub gpstime_max: f64,
}

/// One non-empty COPC octree voxel entry carrying compressed points.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CopcHierarchyNode {
    pub level: i32,
    pub x: i32,
    pub y: i32,
    pub z: i32,
    pub offset: u64,
    pub byte_size: i32,
    pub point_count: i32,
    /// `[min_x, min_y, max_x, max_y]` in source CRS coordinates, clamped to LAS XY bounds.
    pub bounds_xy: [f64; 4],
}

/// Resolved CRS metadata from LAS VLRs/EVLRs.
#[derive(Debug, Clone, Default)]
pub struct LasCrsMetadata {
    pub epsg: Option<u32>,
    pub proj_str: Option<String>,
    pub wkt: Option<String>,
    /// Advisory vertical CRS / datum name (e.g. from `VERT_CS[...]` / `VERTCRS[...]`).
    /// Elevations (`z`) remain in the file's vertical datum.
    pub vertical_crs: Option<String>,
}

/// Parsed LAS/COPC file metadata before reading point chunks.
pub struct ParsedLasMetadata {
    pub header: LasHeader,
    pub copc_info: Option<CopcInfo>,
    pub laz_vlr: Option<LazVlr>,
    pub crs: LasCrsMetadata,
    pub hierarchy: Vec<CopcHierarchyNode>,
}

impl ParsedLasMetadata {
    /// Load LAS header, VLR/EVLR CRS + LAZ/COPC metadata, and COPC octree hierarchy (if present).
    pub fn read(source: &mut CopcByteSource) -> Result<Self> {
        let mut meta = Self::read_header(source)?;
        meta.load_hierarchy(source, None, |_| true)?;
        Ok(meta)
    }

    pub(super) fn read_header(source: &mut CopcByteSource) -> Result<Self> {
        let header = parse_las_header(source)?;
        let records = collect_vlr_headers(source, &header)?;

        let mut copc_info: Option<CopcInfo> = None;
        let mut laz_vlr: Option<LazVlr> = None;
        let mut wkt_bytes: Option<Vec<u8>> = None;
        let mut geokeys: Option<Vec<u16>> = None;
        let mut geodoubles: Option<Vec<f64>> = None;
        let mut geoascii: Option<Vec<u8>> = None;

        for rec in &records {
            let uid = rec.user_id.as_str();
            if uid == "copc" && rec.record_id == 1 && copc_info.is_none() {
                let data = source.read_range(rec.data_offset, rec.data_len as usize)?;
                copc_info = Some(parse_copc_info(&data)?);
            } else if uid == LazVlr::USER_ID && rec.record_id == LazVlr::RECORD_ID {
                let data = source.read_range(rec.data_offset, rec.data_len as usize)?;
                let vlr = LazVlr::from_buffer(&data).map_err(|e| {
                    DggsStreamError::InvalidMetadata(format!("invalid LASzip VLR: {e}"))
                })?;
                laz_vlr = Some(vlr);
            } else if uid == "LASF_Projection" {
                match rec.record_id {
                    2112 if wkt_bytes.is_none() => {
                        wkt_bytes =
                            Some(source.read_range(rec.data_offset, rec.data_len as usize)?);
                    }
                    34735 if geokeys.is_none() => {
                        let raw = source.read_range(rec.data_offset, rec.data_len as usize)?;
                        geokeys = Some(decode_u16_le(&raw)?);
                    }
                    34736 if geodoubles.is_none() => {
                        let raw = source.read_range(rec.data_offset, rec.data_len as usize)?;
                        geodoubles = Some(decode_f64_le(&raw)?);
                    }
                    34737 if geoascii.is_none() => {
                        geoascii = Some(source.read_range(rec.data_offset, rec.data_len as usize)?);
                    }
                    _ => {}
                }
            }
        }

        if header.is_compressed && laz_vlr.is_none() {
            return Err(DggsStreamError::InvalidMetadata(
                "compressed LAZ/COPC file is missing the LASzip VLR (record id 22204)".into(),
            ));
        }
        if copc_info.is_some() && !header.is_compressed {
            return Err(DggsStreamError::InvalidMetadata(
                "COPC files must use LAZ compression".into(),
            ));
        }

        let crs = build_crs_metadata(
            wkt_bytes.as_deref(),
            geokeys.as_deref(),
            geodoubles.as_deref(),
            geoascii.as_deref(),
        );

        Ok(Self {
            header,
            copc_info,
            laz_vlr,
            crs,
            hierarchy: Vec::new(),
        })
    }

    pub(super) fn load_hierarchy(
        &mut self,
        source: &mut CopcByteSource,
        max_depth: Option<i32>,
        intersects_page: impl Fn([f64; 4]) -> bool,
    ) -> Result<()> {
        if let Some(info) = &self.copc_info {
            self.hierarchy =
                load_copc_hierarchy(source, &self.header, info, max_depth, intersects_page)?;
        }
        Ok(())
    }

    /// Build a [`CrsTransformer`] using an explicit `crs_override` or the file's VLRs.
    pub fn build_transformer(
        &self,
        crs_override: Option<&str>,
        remote_factory: Option<&RemoteSourceFactory>,
    ) -> Result<CrsTransformer> {
        if let Some(crs) = crs_override {
            return CrsTransformer::from_crs_or_epsg_with(None, Some(crs), remote_factory);
        }
        if self.crs.epsg.is_none() && self.crs.proj_str.is_none() {
            return Err(DggsStreamError::CrsNotDetected(
                "No supported CRS detected in LAS/COPC VLRs (checked WKT 2112 and GeoKeys \
                 34735). Pass an explicit `crs` (e.g. 'EPSG:32610' or PROJ string)."
                    .into(),
            ));
        }
        self.crs.transformer(remote_factory)
    }
}

impl LasCrsMetadata {
    /// Build a transformer from the detected EPSG / PROJ definition. An EPSG authority
    /// outside the built-in list (e.g. State Plane EPSG:2227) can still carry a complete
    /// WKT1 projection, so fall back to its parsed parameters on `UnsupportedEpsg`.
    pub(crate) fn transformer(
        &self,
        remote_factory: Option<&RemoteSourceFactory>,
    ) -> Result<CrsTransformer> {
        match CrsTransformer::from_crs_or_epsg_with(
            self.epsg,
            self.proj_str.as_deref(),
            remote_factory,
        ) {
            Err(err @ DggsStreamError::UnsupportedEpsg { .. }) => {
                match self.wkt.as_deref().and_then(parse_wkt_or_ascii_to_proj) {
                    Some(proj) => CrsTransformer::from_proj_string_with(&proj, remote_factory),
                    None => Err(err),
                }
            }
            other => other,
        }
    }
}

struct VlrRecord {
    user_id: String,
    record_id: u16,
    data_offset: u64,
    data_len: u64,
}

#[inline]
fn le_u16(b: &[u8], off: usize) -> u16 {
    u16::from_le_bytes(b[off..off + 2].try_into().unwrap())
}

#[inline]
fn le_u32(b: &[u8], off: usize) -> u32 {
    u32::from_le_bytes(b[off..off + 4].try_into().unwrap())
}

#[inline]
fn le_u64(b: &[u8], off: usize) -> u64 {
    u64::from_le_bytes(b[off..off + 8].try_into().unwrap())
}

#[inline]
fn le_i32(b: &[u8], off: usize) -> i32 {
    i32::from_le_bytes(b[off..off + 4].try_into().unwrap())
}

#[inline]
fn le_f64(b: &[u8], off: usize) -> f64 {
    f64::from_le_bytes(b[off..off + 8].try_into().unwrap())
}

fn cstr_trim(bytes: &[u8]) -> String {
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    String::from_utf8_lossy(&bytes[..end]).trim().to_string()
}

fn decode_u16_le(bytes: &[u8]) -> Result<Vec<u16>> {
    if !bytes.len().is_multiple_of(2) {
        return Err(DggsStreamError::InvalidMetadata(
            "GeoKeyDirectoryTag VLR byte length is not a multiple of 2".into(),
        ));
    }
    Ok(bytes
        .as_chunks::<2>()
        .0
        .iter()
        .map(|&c| u16::from_le_bytes(c))
        .collect())
}

fn decode_f64_le(bytes: &[u8]) -> Result<Vec<f64>> {
    if !bytes.len().is_multiple_of(8) {
        return Err(DggsStreamError::InvalidMetadata(
            "GeoDoubleParamsTag VLR byte length is not a multiple of 8".into(),
        ));
    }
    Ok(bytes
        .as_chunks::<8>()
        .0
        .iter()
        .map(|&c| f64::from_le_bytes(c))
        .collect())
}

fn min_record_length(point_format: u8) -> Result<u16> {
    match point_format {
        0 => Ok(20),
        1 => Ok(28),
        2 => Ok(26),
        3 => Ok(34),
        4 => Ok(57),
        5 => Ok(63),
        6 => Ok(30),
        7 => Ok(36),
        8 => Ok(38),
        9 => Ok(59),
        10 => Ok(67),
        other => Err(DggsStreamError::InvalidMetadata(format!(
            "unsupported LAS point data record format {other}"
        ))),
    }
}

fn parse_las_header(source: &mut CopcByteSource) -> Result<LasHeader> {
    let prefix = source.read_range(0, MIN_HEADER_SIZE as usize)?;
    if &prefix[0..4] != LAS_SIGNATURE {
        return Err(DggsStreamError::InvalidMetadata(
            "file does not start with LASF signature".into(),
        ));
    }
    let version_major = prefix[24];
    let version_minor = prefix[25];
    if version_major != 1 || version_minor > 4 {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "unsupported LAS version {version_major}.{version_minor}"
        )));
    }
    let header_size = le_u16(&prefix, 94);
    if header_size < MIN_HEADER_SIZE || (version_minor == 4 && header_size < 375) {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "invalid LAS {version_major}.{version_minor} header size {header_size}"
        )));
    }
    let full = if header_size > MIN_HEADER_SIZE {
        let mut h = prefix;
        h.extend_from_slice(&source.read_range(
            MIN_HEADER_SIZE as u64,
            (header_size - MIN_HEADER_SIZE) as usize,
        )?);
        h
    } else {
        prefix
    };

    let offset_to_point_data = le_u32(&full, 96) as u64;
    let number_of_vlrs = le_u32(&full, 100);
    let raw_format = full[104];
    let is_compressed = (raw_format & 0x80) != 0;
    let point_format = raw_format & 0x7F;
    let point_record_length = le_u16(&full, 105);
    let min_len = min_record_length(point_format)?;
    if point_record_length < min_len {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "LAS point format {point_format} requires at least {min_len} bytes/record, got {point_record_length}"
        )));
    }
    let legacy_count = le_u32(&full, 107) as u64;
    let scale = [le_f64(&full, 131), le_f64(&full, 139), le_f64(&full, 147)];
    let offset = [le_f64(&full, 155), le_f64(&full, 163), le_f64(&full, 171)];
    for (axis, s) in ['X', 'Y', 'Z'].iter().zip(scale) {
        if !s.is_finite() || s <= 0.0 {
            return Err(DggsStreamError::InvalidMetadata(format!(
                "invalid LAS {axis} scale factor {s}"
            )));
        }
    }
    for (axis, o) in ['X', 'Y', 'Z'].iter().zip(offset) {
        if !o.is_finite() {
            return Err(DggsStreamError::InvalidMetadata(format!(
                "invalid LAS {axis} offset {o}"
            )));
        }
    }
    // Header min/max in LAS 1.0..1.4 sit at offsets 179..227 interleaved as
    // [max_x, min_x, max_y, min_y, max_z, min_z].
    let max_x = le_f64(&full, 179);
    let min_x = le_f64(&full, 187);
    let max_y = le_f64(&full, 195);
    let min_y = le_f64(&full, 203);
    let max_z = le_f64(&full, 211);
    let min_z = le_f64(&full, 219);

    let (start_of_first_evlr, number_of_evlrs, ext_count) =
        if version_minor >= 4 && full.len() >= 375 {
            (le_u64(&full, 235), le_u32(&full, 243), le_u64(&full, 247))
        } else {
            (0, 0, 0)
        };
    let point_count = if ext_count > 0 {
        ext_count
    } else {
        legacy_count
    };

    Ok(LasHeader {
        version_major,
        version_minor,
        header_size,
        offset_to_point_data,
        number_of_vlrs,
        is_compressed,
        point_format,
        point_record_length,
        point_count,
        scale,
        offset,
        min: [min_x, min_y, min_z],
        max: [max_x, max_y, max_z],
        start_of_first_evlr,
        number_of_evlrs,
    })
}

fn collect_vlr_headers(source: &mut CopcByteSource, header: &LasHeader) -> Result<Vec<VlrRecord>> {
    if header.number_of_vlrs as usize > MAX_VLR_COUNT
        || header.number_of_evlrs as usize > MAX_VLR_COUNT
    {
        return Err(DggsStreamError::InvalidMetadata(
            "LAS header declares an excessive number of VLRs/EVLRs".into(),
        ));
    }
    let mut out = Vec::with_capacity((header.number_of_vlrs + header.number_of_evlrs) as usize);

    let mut pos = header.header_size as u64;
    for _ in 0..header.number_of_vlrs {
        if pos + VLR_HEADER_SIZE as u64 > header.offset_to_point_data {
            return Err(DggsStreamError::InvalidMetadata(
                "LAS VLR table extends past offset_to_point_data".into(),
            ));
        }
        let hdr = source.read_range(pos, VLR_HEADER_SIZE)?;
        let user_id = cstr_trim(&hdr[2..18]);
        let record_id = le_u16(&hdr, 18);
        let data_len = le_u16(&hdr, 20) as u64;
        let data_offset = pos + VLR_HEADER_SIZE as u64;
        pos = data_offset + data_len;
        out.push(VlrRecord {
            user_id,
            record_id,
            data_offset,
            data_len,
        });
    }

    if header.number_of_evlrs > 0 && header.start_of_first_evlr > 0 {
        let mut evlr_pos = header.start_of_first_evlr;
        for _ in 0..header.number_of_evlrs {
            let hdr = source.read_range(evlr_pos, EVLR_HEADER_SIZE)?;
            let user_id = cstr_trim(&hdr[2..18]);
            let record_id = le_u16(&hdr, 18);
            let data_len = le_u64(&hdr, 20);
            let data_offset = evlr_pos + EVLR_HEADER_SIZE as u64;
            evlr_pos = data_offset.checked_add(data_len).ok_or_else(|| {
                DggsStreamError::InvalidMetadata("LAS EVLR offset overflow".into())
            })?;
            out.push(VlrRecord {
                user_id,
                record_id,
                data_offset,
                data_len,
            });
        }
    }

    Ok(out)
}

fn parse_copc_info(data: &[u8]) -> Result<CopcInfo> {
    if data.len() < COPC_INFO_SIZE {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "COPC Info VLR expected at least {COPC_INFO_SIZE} bytes, got {}",
            data.len()
        )));
    }
    let center = [le_f64(data, 0), le_f64(data, 8), le_f64(data, 16)];
    let halfsize = le_f64(data, 24);
    let spacing = le_f64(data, 32);
    if !center.iter().all(|v| v.is_finite()) || !halfsize.is_finite() || halfsize <= 0.0 {
        return Err(DggsStreamError::InvalidMetadata(
            "invalid COPC octree center/halfsize in Info VLR".into(),
        ));
    }
    Ok(CopcInfo {
        center,
        halfsize,
        spacing,
        root_hier_offset: le_u64(data, 40),
        root_hier_size: le_u64(data, 48),
        gpstime_min: le_f64(data, 56),
        gpstime_max: le_f64(data, 64),
    })
}

fn load_copc_hierarchy(
    source: &mut CopcByteSource,
    header: &LasHeader,
    info: &CopcInfo,
    max_depth: Option<i32>,
    intersects_page: impl Fn([f64; 4]) -> bool,
) -> Result<Vec<CopcHierarchyNode>> {
    if info.root_hier_size == 0 {
        return Ok(Vec::new());
    }
    let root_min = [
        info.center[0] - info.halfsize,
        info.center[1] - info.halfsize,
    ];
    let root_span = info.halfsize * 2.0;

    let mut nodes = Vec::new();
    let mut stack = vec![(info.root_hier_offset, info.root_hier_size)];
    let mut visited_pages = HashSet::new();

    while let Some((page_offset, page_size)) = stack.pop() {
        if !visited_pages.insert(page_offset) {
            return Err(DggsStreamError::InvalidMetadata(format!(
                "cycle detected in COPC hierarchy pages at offset {page_offset}"
            )));
        }
        if !page_size.is_multiple_of(HIERARCHY_ENTRY_SIZE as u64) {
            return Err(DggsStreamError::InvalidMetadata(format!(
                "COPC hierarchy page size {page_size} is not a multiple of {HIERARCHY_ENTRY_SIZE}"
            )));
        }
        let len = usize::try_from(page_size).map_err(|_| {
            DggsStreamError::InvalidMetadata("COPC hierarchy page too large".into())
        })?;
        let buf = source.read_range(page_offset, len)?;
        for entry in buf.as_chunks::<HIERARCHY_ENTRY_SIZE>().0 {
            let level = le_i32(entry, 0);
            let x = le_i32(entry, 4);
            let y = le_i32(entry, 8);
            let z = le_i32(entry, 12);
            let offset = le_u64(entry, 16);
            let byte_size = le_i32(entry, 24);
            let point_count = le_i32(entry, 28);

            if point_count == 0
                || point_count < -1
                || byte_size <= 0
                || level < 0
                || max_depth.is_some_and(|d| level > d)
            {
                continue;
            }
            if level > MAX_HIERARCHY_DEPTH {
                return Err(DggsStreamError::InvalidMetadata(format!(
                    "COPC hierarchy node depth {level} exceeds limit {MAX_HIERARCHY_DEPTH}"
                )));
            }
            if nodes.len() >= MAX_HIERARCHY_NODES {
                return Err(DggsStreamError::InvalidMetadata(format!(
                    "COPC hierarchy exceeds {MAX_HIERARCHY_NODES} nodes"
                )));
            }

            let step = root_span / (1u64 << (level as u32)) as f64;
            let raw_min_x = root_min[0] + (x as f64) * step;
            let raw_max_x = raw_min_x + step;
            let raw_min_y = root_min[1] + (y as f64) * step;
            let raw_max_y = raw_min_y + step;
            // Clamp octree padding cube to the LAS header XY extent so coarse
            // nodes do not claim empty latitudes beyond the point cloud.
            let min_x = clamp_finite(raw_min_x, header.min[0], header.max[0]);
            let max_x = clamp_finite_hi(raw_max_x, header.min[0], header.max[0], min_x);
            let min_y = clamp_finite(raw_min_y, header.min[1], header.max[1]);
            let max_y = clamp_finite_hi(raw_max_y, header.min[1], header.max[1], min_y);

            let bounds_xy = [min_x, min_y, max_x, max_y];
            if point_count == -1 {
                // The referenced page contains this voxel and its descendants.
                if intersects_page(bounds_xy) {
                    stack.push((offset, byte_size as u64));
                }
                continue;
            }
            nodes.push(CopcHierarchyNode {
                level,
                x,
                y,
                z,
                offset,
                byte_size,
                point_count,
                bounds_xy,
            });
        }
    }

    Ok(nodes)
}

#[inline]
fn clamp_finite(val: f64, lo: f64, hi: f64) -> f64 {
    if lo.is_finite() && hi.is_finite() && lo <= hi {
        val.clamp(lo, hi)
    } else {
        val
    }
}

#[inline]
fn clamp_finite_hi(val: f64, lo: f64, hi: f64, floor: f64) -> f64 {
    clamp_finite(val, lo, hi).max(floor)
}

fn build_crs_metadata(
    wkt_bytes: Option<&[u8]>,
    geokeys: Option<&[u16]>,
    geodoubles: Option<&[f64]>,
    geoascii: Option<&[u8]>,
) -> LasCrsMetadata {
    let wkt = wkt_bytes.map(cstr_trim).filter(|s| !s.is_empty());
    let vertical_crs = wkt.as_deref().and_then(extract_vertical_crs_name);

    let (mut epsg, mut proj_str) = (None, None);
    if let Some(ref wkt_str) = wkt {
        epsg = extract_horizontal_epsg_from_wkt(wkt_str);
        if epsg.is_none() {
            proj_str = parse_wkt_or_ascii_to_proj(wkt_str);
        }
    }

    if epsg.is_none() && proj_str.is_none() {
        let ascii_str = geoascii.map(cstr_trim);
        let (gk_epsg, gk_proj) =
            extract_crs_from_geokeys(geokeys, geodoubles, ascii_str.as_deref());
        epsg = gk_epsg;
        proj_str = gk_proj;
    }

    LasCrsMetadata {
        epsg,
        proj_str,
        wkt,
        vertical_crs,
    }
}

/// Byte offset of the first WKT node named `kw` (case-insensitive): outside quoted
/// strings, not the tail of a longer keyword (`BASEGEOGCRS`), and followed by optional
/// whitespace and an opening `[`.
fn find_wkt_keyword(wkt: &str, kw: &str) -> Option<usize> {
    let bytes = wkt.as_bytes();
    let kw = kw.as_bytes();
    let mut quoted = false;
    let mut i = 0;
    while i < bytes.len() {
        let ch = bytes[i];
        if ch == b'"' {
            quoted = !quoted;
        } else if !quoted
            && bytes.len() - i >= kw.len()
            && bytes[i..i + kw.len()].eq_ignore_ascii_case(kw)
            && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_'))
        {
            let rest = &bytes[i + kw.len()..];
            if rest.iter().find(|b| !b.is_ascii_whitespace()) == Some(&b'[') {
                return Some(i);
            }
        }
        i += 1;
    }
    None
}

/// Extract a bracket-balanced block starting with one of the WKT node `keywords`
/// (case-insensitive, whitespace allowed before the `[`).
fn extract_wkt_block<'a>(wkt: &'a str, keywords: &[&str]) -> Option<&'a str> {
    let start = keywords
        .iter()
        .filter_map(|kw| find_wkt_keyword(wkt, kw))
        .min()?;
    let mut depth = 0usize;
    let mut quoted = false;
    for (i, ch) in wkt[start..].char_indices() {
        match ch {
            '"' => quoted = !quoted,
            '[' if !quoted => depth += 1,
            ']' if !quoted => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Some(&wkt[start..=start + i]);
                }
            }
            _ => {}
        }
    }
    None
}

/// Extract a trailing top-level EPSG code (`AUTHORITY["EPSG","32610"]` in WKT1 or
/// `ID["EPSG",32610]` in WKT2) from the **horizontal** CRS component, ignoring nested
/// `VERT_CS` / `VERTCRS` blocks in compound 3D CRSs.
pub(crate) fn extract_horizontal_epsg_from_wkt(wkt: &str) -> Option<u32> {
    let horiz = extract_wkt_block(wkt, &["PROJCS", "PROJCRS", "GEOGCS", "GEOGCRS"]).unwrap_or(wkt);
    extract_top_level_epsg(horiz)
}

fn extract_top_level_epsg(block: &str) -> Option<u32> {
    // Only consider AUTHORITY/ID nodes at depth 1 inside `block` (direct children of
    // PROJCS/GEOGCS/PROJCRS/GEOGCRS), so inner DATUM/UNIT/SPHEROID authorities do not match.
    let mut depth = 0usize;
    let mut quoted = false;
    let bytes = block.as_bytes();
    let mut i = 0;
    let mut candidate: Option<u32> = None;

    while i < bytes.len() {
        let ch = bytes[i];
        if ch == b'"' {
            quoted = !quoted;
            i += 1;
            continue;
        }
        if !quoted {
            if ch == b'[' {
                if depth == 1 {
                    let prefix = block[..i].trim_end();
                    let is_auth = has_trailing_keyword(prefix, "AUTHORITY")
                        || has_trailing_keyword(prefix, "ID");
                    if is_auth {
                        if let Some(close) = find_matching_bracket(&block[i..]) {
                            let inner = &block[i + 1..i + close];
                            if let Some(code) = parse_epsg_args(inner) {
                                candidate = Some(code);
                            }
                        }
                    }
                }
                depth += 1;
            } else if ch == b']' {
                depth = depth.saturating_sub(1);
            }
        }
        i += 1;
    }
    candidate
}

fn find_matching_bracket(s: &str) -> Option<usize> {
    let mut depth = 0usize;
    let mut quoted = false;
    for (idx, ch) in s.char_indices() {
        match ch {
            '"' => quoted = !quoted,
            '[' if !quoted => depth += 1,
            ']' if !quoted => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Some(idx);
                }
            }
            _ => {}
        }
    }
    None
}

fn parse_epsg_args(inner: &str) -> Option<u32> {
    let mut parts = inner.split(',');
    let auth = parts.next()?.trim().trim_matches('"');
    if !auth.eq_ignore_ascii_case("EPSG") {
        return None;
    }
    let code_str = parts.next()?.trim().trim_matches('"');
    code_str.parse::<u32>().ok().filter(|&c| c > 0)
}

fn extract_vertical_crs_name(wkt: &str) -> Option<String> {
    let block = extract_wkt_block(wkt, &["VERT_CS", "VERTCRS"])?;
    let first_quote = block.find('"')? + 1;
    let end_quote = first_quote + block[first_quote..].find('"')?;
    let name = block[first_quote..end_quote].trim();
    if name.is_empty() {
        None
    } else {
        Some(name.to_string())
    }
}

fn has_trailing_keyword(s: &str, kw: &str) -> bool {
    if s.len() < kw.len() {
        return false;
    }
    let split = s.len() - kw.len();
    if !s[split..].eq_ignore_ascii_case(kw) {
        return false;
    }
    split == 0 || !s.as_bytes()[split - 1].is_ascii_alphanumeric()
}

pub(crate) fn validate_laz_vlr(vlr: &LazVlr, header: &LasHeader) -> Result<()> {
    let expected = header.point_record_length as u64;
    if vlr.items_size() != expected {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "LASzip VLR item size ({}) does not match LAS point_record_length ({expected})",
            vlr.items_size()
        )));
    }
    Ok(())
}

#[cfg(test)]
mod wkt_tests {
    use super::*;

    const UTM10N_GEOG: &str = r#"GEOGCS["WGS 84",DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563]],PRIMEM["Greenwich",0],UNIT["degree",0.0174532925199433],AUTHORITY["EPSG","4326"]]"#;

    #[test]
    fn projected_epsg_wins_with_whitespace_before_bracket() {
        let compact = format!(
            r#"PROJCS["WGS 84 / UTM zone 10N",{UTM10N_GEOG},PROJECTION["Transverse_Mercator"],AUTHORITY["EPSG","32610"]]"#
        );
        let spaced = format!(
            "PROJCS [\"WGS 84 / UTM zone 10N\",\n  {UTM10N_GEOG},\n  PROJECTION [\"Transverse_Mercator\"],\n  AUTHORITY [\"EPSG\",\"32610\"]]"
        );
        assert_eq!(extract_horizontal_epsg_from_wkt(&compact), Some(32610));
        assert_eq!(extract_horizontal_epsg_from_wkt(&spaced), Some(32610));
        // WKT2 BASEGEOGCRS must not be mistaken for a top-level GEOGCRS node.
        let wkt2 = r#"PROJCRS["UTM 10N",BASEGEOGCRS["WGS 84",ID["EPSG",4326]],ID["EPSG",32610]]"#;
        assert_eq!(extract_horizontal_epsg_from_wkt(wkt2), Some(32610));
    }

    #[test]
    fn unsupported_epsg_falls_back_to_wkt1_projection() {
        let wkt = r#"PROJCS["NAD83 / California zone 3 (ftUS)",GEOGCS["NAD83",DATUM["North_American_Datum_1983",SPHEROID["GRS 1980",6378137,298.257222101,AUTHORITY["EPSG","7019"]],AUTHORITY["EPSG","6269"]],PRIMEM["Greenwich",0],UNIT["degree",0.0174532925199433],AUTHORITY["EPSG","4269"]],PROJECTION["Lambert_Conformal_Conic_2SP"],PARAMETER["standard_parallel_1",38.43333333333333],PARAMETER["standard_parallel_2",37.06666666666667],PARAMETER["latitude_of_origin",36.5],PARAMETER["central_meridian",-120.5],PARAMETER["false_easting",6561666.667],PARAMETER["false_northing",1640416.667],UNIT["US survey foot",0.3048006096012192],AUTHORITY["EPSG","2227"]]"#;
        let meta = build_crs_metadata(Some(wkt.as_bytes()), None, None, None);
        assert_eq!(meta.epsg, Some(2227));
        let direct = CrsTransformer::from_crs_or_epsg_with(Some(2227), None, None);
        if direct.is_ok() {
            return; // EPSG:2227 became a built-in code; nothing to fall back from.
        }
        let t = meta.transformer(None).expect("WKT1 fallback");
        let (lon, lat) = t
            .transform_point(6_061_000.0, 2_120_000.0)
            .expect("transform");
        assert!((-123.0..-121.0).contains(&lon), "lon {lon}");
        assert!((37.0..38.5).contains(&lat), "lat {lat}");
    }

    #[test]
    fn extract_top_level_epsg_ignores_deeper_nested_authority() {
        // The spheroid (7019), datum (6269) and GEOGCS (4269) codes are all nested. The
        // last match wins, so the projection's own code comes first here: a nested code
        // that wrongly matched would replace it.
        let geogcs = r#"GEOGCS["NAD83",DATUM["NAD83",SPHEROID["GRS 1980",6378137,298.257222101,AUTHORITY["EPSG","7019"]],AUTHORITY["EPSG","6269"]],AUTHORITY["EPSG","4269"]]"#;
        let own_code = format!(r#"PROJCS["zone 3",AUTHORITY["EPSG","2227"],{geogcs}]"#);
        assert_eq!(extract_top_level_epsg(&own_code), Some(2227));
        // Without a code of its own, the projection must not take a nested one.
        let nested_only = format!(r#"PROJCS["zone 3",{geogcs}]"#);
        assert_eq!(extract_top_level_epsg(&nested_only), None);
    }

    #[test]
    fn extract_top_level_epsg_rejects_non_epsg_and_bad_codes() {
        // Non-EPSG authority (e.g. ESRS) must yield None even if well-formed.
        let esri = r#"PROJCS["x",AUTHORITY["ESRI",12345]]"#;
        assert_eq!(extract_top_level_epsg(esri), None);
        // Zero / negative codes are filtered out by parse_epsg_args (> 0 check).
        let zero = r#"PROJCS["x",AUTHORITY["EPSG","0"]]"#;
        assert_eq!(extract_top_level_epsg(zero), None);
        // No bracketed authority at all -> None.
        let bare = r#"PROJCS["plain name",PARAMETER["a",1]]"#;
        assert_eq!(extract_top_level_epsg(bare), None);
    }
}
