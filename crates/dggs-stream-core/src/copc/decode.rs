//! LAS 1.0–1.4 & COPC 1.0 point record decompression, unpacking, and filtering.

use std::io::{Cursor, Read, Seek, SeekFrom};

use laz::record::{
    LayeredPointRecordDecompressor, RecordDecompressor, SequentialPointRecordDecompressor,
};
use laz::{LasZipDecompressor, LazVlr};

use crate::error::{DggsStreamError, Result};

use super::header::{validate_laz_vlr, LasHeader};
use super::io::CopcByteSource;

/// Normalized bit masks for [`DecodedPoint::flags`].
pub const FLAG_SYNTHETIC: u8 = 0b0001;
pub const FLAG_KEYPOINT: u8 = 0b0010;
pub const FLAG_WITHHELD: u8 = 0b0100;
pub const FLAG_OVERLAP: u8 = 0b1000;

/// One unpacked LAS/LAZ/COPC point sample.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DecodedPoint {
    pub x: f64,
    pub y: f64,
    pub z: f64,
    pub intensity: u16,
    pub return_number: u8,
    pub number_of_returns: u8,
    pub classification: u8,
    pub flags: u8,
}

impl DecodedPoint {
    #[inline]
    pub fn is_synthetic(self) -> bool {
        (self.flags & FLAG_SYNTHETIC) != 0
    }

    #[inline]
    pub fn is_keypoint(self) -> bool {
        (self.flags & FLAG_KEYPOINT) != 0
    }

    #[inline]
    pub fn is_withheld(self) -> bool {
        (self.flags & FLAG_WITHHELD) != 0
    }

    #[inline]
    pub fn is_overlap(self) -> bool {
        (self.flags & FLAG_OVERLAP) != 0
    }

    #[inline]
    pub fn is_first_return(self) -> bool {
        self.return_number == 1
    }

    #[inline]
    pub fn is_last_return(self) -> bool {
        self.number_of_returns > 0 && self.return_number == self.number_of_returns
    }

    #[inline]
    pub fn is_only_return(self) -> bool {
        self.return_number == 1 && self.number_of_returns == 1
    }
}

/// Which LiDAR return pulses to keep.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReturnFilter {
    #[default]
    All,
    /// `return_number == 1`
    First,
    /// `return_number == number_of_returns && number_of_returns > 0`
    Last,
    /// `return_number == 1 && number_of_returns == 1`
    Only,
    /// `number_of_returns > 1`
    Multi,
}

impl ReturnFilter {
    /// Parse from a case-insensitive string (`all`, `first`, `last`, `only`, `multi`).
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "all" | "" => Some(Self::All),
            "first" => Some(Self::First),
            "last" => Some(Self::Last),
            "only" | "single" => Some(Self::Only),
            "multi" | "multiple" => Some(Self::Multi),
            _ => None,
        }
    }

    /// Canonical lowercase label.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::First => "first",
            Self::Last => "last",
            Self::Only => "only",
            Self::Multi => "multi",
        }
    }

    #[inline]
    pub fn matches(self, pt: DecodedPoint) -> bool {
        match self {
            Self::All => true,
            Self::First => pt.is_first_return(),
            Self::Last => pt.is_last_return(),
            Self::Only => pt.is_only_return(),
            Self::Multi => pt.number_of_returns > 1,
        }
    }
}

/// Filter predicates applied to decoded LAS/COPC points before projection/aggregation.
#[derive(Debug, Clone, PartialEq)]
pub struct CopcPointFilter {
    /// Allowlist of ASPRS classification codes (empty/`None` = allow all classes).
    pub classes: Option<Vec<u8>>,
    /// Blocklist of ASPRS classification codes (checked even when `classes` is `None`).
    pub exclude_classes: Vec<u8>,
    pub returns: ReturnFilter,
    /// Exclude points with the ASPRS Withheld bit set (default `true`).
    pub exclude_withheld: bool,
    pub exclude_synthetic: bool,
    pub exclude_overlap: bool,
    pub min_z: Option<f64>,
    pub max_z: Option<f64>,
}

impl Default for CopcPointFilter {
    fn default() -> Self {
        Self {
            classes: None,
            exclude_classes: Vec::new(),
            returns: ReturnFilter::All,
            exclude_withheld: true,
            exclude_synthetic: false,
            exclude_overlap: false,
            min_z: None,
            max_z: None,
        }
    }
}

impl CopcPointFilter {
    #[inline]
    pub fn matches(&self, pt: DecodedPoint) -> bool {
        if self.exclude_withheld && pt.is_withheld() {
            return false;
        }
        if self.exclude_synthetic && pt.is_synthetic() {
            return false;
        }
        if self.exclude_overlap && pt.is_overlap() {
            return false;
        }
        if !self.returns.matches(pt) {
            return false;
        }
        if let Some(ref allow) = self.classes {
            if !allow.contains(&pt.classification) {
                return false;
            }
        }
        if self.exclude_classes.contains(&pt.classification) {
            return false;
        }
        if let Some(min_z) = self.min_z {
            if pt.z < min_z {
                return false;
            }
        }
        if let Some(max_z) = self.max_z {
            if pt.z > max_z {
                return false;
            }
        }
        true
    }
}

/// Decode one uncompressed raw LAS point record into [`DecodedPoint`].
#[inline]
pub fn unpack_point_record(buf: &[u8], header: &LasHeader) -> DecodedPoint {
    let raw_x = i32::from_le_bytes(buf[0..4].try_into().unwrap()) as f64;
    let raw_y = i32::from_le_bytes(buf[4..8].try_into().unwrap()) as f64;
    let raw_z = i32::from_le_bytes(buf[8..12].try_into().unwrap()) as f64;
    let intensity = u16::from_le_bytes([buf[12], buf[13]]);

    let (return_number, number_of_returns, classification, flags) = if header.point_format >= 6 {
        let ret = buf[14];
        let flag_byte = buf[15];
        // PDRF 6..=10 flag byte: bits 0..3 = synthetic, keypoint, withheld, overlap.
        (ret & 0x0F, ret >> 4, buf[16], flag_byte & 0x0F)
    } else {
        let ret = buf[14];
        let cls_byte = buf[15];
        let class = cls_byte & 0x1F;
        let mut flags = cls_byte >> 5;
        // Legacy formats encode overlap as class 12, not a separate flag.
        if class == 12 {
            flags |= FLAG_OVERLAP;
        }
        // PDRF 0..=5: bits 5..7 = synthetic, keypoint, withheld.
        (ret & 0x07, (ret >> 3) & 0x07, class, flags)
    };

    DecodedPoint {
        x: raw_x * header.scale[0] + header.offset[0],
        y: raw_y * header.scale[1] + header.offset[1],
        z: raw_z * header.scale[2] + header.offset[2],
        intensity,
        return_number,
        number_of_returns,
        classification,
        flags,
    }
}

/// Decompress a single standalone COPC octree node chunk into [`DecodedPoint`]s.
pub fn decode_copc_node_chunk(
    chunk_bytes: &[u8],
    point_count: usize,
    header: &LasHeader,
    vlr: &LazVlr,
) -> Result<Vec<DecodedPoint>> {
    if point_count == 0 {
        return Ok(Vec::new());
    }
    validate_laz_vlr(vlr, header)?;
    let items = vlr.items();
    let first_version = items
        .first()
        .ok_or_else(|| DggsStreamError::InvalidMetadata("LASzip VLR contains no items".into()))?
        .version();

    let cursor = Cursor::new(chunk_bytes);
    let mut decompressor: Box<dyn RecordDecompressor<Cursor<&[u8]>>> = match first_version {
        1 | 2 => {
            let mut d = SequentialPointRecordDecompressor::new(cursor);
            d.set_fields_from(items).map_err(|e| {
                DggsStreamError::InvalidMetadata(format!("LASzip item setup failed: {e}"))
            })?;
            Box::new(d)
        }
        3 | 4 => {
            let mut d = LayeredPointRecordDecompressor::new(cursor);
            d.set_fields_from(items).map_err(|e| {
                DggsStreamError::InvalidMetadata(format!("LASzip item setup failed: {e}"))
            })?;
            Box::new(d)
        }
        v => {
            return Err(DggsStreamError::InvalidMetadata(format!(
                "unsupported LASzip item version {v}"
            )));
        }
    };

    let rec_len = decompressor.record_size();
    let mut rec = vec![0u8; rec_len];
    // `point_count` comes from the (unverified) hierarchy page: grow on demand past a
    // bounded pre-allocation so a corrupt count cannot reserve unbounded memory before
    // decompression rejects the node.
    const MAX_PREALLOC_POINTS: usize = 1 << 16;
    let mut out = Vec::with_capacity(point_count.min(MAX_PREALLOC_POINTS));
    for idx in 0..point_count {
        decompressor.decompress_next(&mut rec).map_err(|e| {
            DggsStreamError::InvalidMetadata(format!(
                "failed to decompress COPC node point {idx}/{point_count}: {e}"
            ))
        })?;
        out.push(unpack_point_record(&rec, header));
    }
    Ok(out)
}

/// Sequential batch reader for non-COPC `.las` and standard `.laz` files.
pub struct SequentialLasReader {
    header: LasHeader,
    remaining: u64,
    input: SequentialInput,
}

enum SequentialInput {
    Las {
        source: CopcByteSource,
        offset: u64,
    },
    Laz {
        decoder: Box<LasZipDecompressor<'static, RangeStream>>,
        scratch: Vec<u8>,
    },
}

// LASzip seeks to absolute file offsets, including the chunk table. Keep
// positions in file coordinates and coalesce the decoder's small reads.
struct RangeStream {
    source: CopcByteSource,
    pos: u64,
    start: u64,
    buffer: Vec<u8>,
}

impl Read for RangeStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        const WINDOW: u64 = 256 * 1024;
        if buf.is_empty() || self.pos >= self.source.len() {
            return Ok(0);
        }
        if self.pos < self.start || self.pos - self.start >= self.buffer.len() as u64 {
            let len = WINDOW.min(self.source.len() - self.pos);
            self.buffer = self
                .source
                .read_range(self.pos, len as usize)
                .map_err(std::io::Error::other)?;
            self.start = self.pos;
        }
        let offset = (self.pos - self.start) as usize;
        let n = buf.len().min(self.buffer.len() - offset);
        buf[..n].copy_from_slice(&self.buffer[offset..offset + n]);
        self.pos += n as u64;
        Ok(n)
    }
}

impl Seek for RangeStream {
    fn seek(&mut self, style: SeekFrom) -> std::io::Result<u64> {
        self.pos = match style {
            SeekFrom::Start(p) => Some(p),
            SeekFrom::Current(d) => self.pos.checked_add_signed(d),
            SeekFrom::End(d) => self.source.len().checked_add_signed(d),
        }
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "invalid LAS seek"))?;
        Ok(self.pos)
    }
}

impl SequentialLasReader {
    /// Open a plain `.las` or standard `.laz` point stream starting at `offset_to_point_data`.
    pub fn new(header: LasHeader, laz_vlr: Option<LazVlr>, source: CopcByteSource) -> Result<Self> {
        let rec_len = header.point_record_length as usize;
        let remaining = header.point_count;
        let start = header.offset_to_point_data;

        let input = if header.is_compressed {
            let vlr = laz_vlr.ok_or_else(|| {
                DggsStreamError::InvalidMetadata(
                    "missing LASzip VLR for compressed .laz file".into(),
                )
            })?;
            validate_laz_vlr(&vlr, &header)?;
            if start > source.len() {
                return Err(DggsStreamError::InvalidMetadata(
                    "LAS offset_to_point_data exceeds file length".into(),
                ));
            }
            let stream = RangeStream {
                source,
                pos: start,
                start,
                buffer: Vec::new(),
            };
            let decompressor = LasZipDecompressor::new(stream, vlr).map_err(|e| {
                DggsStreamError::InvalidMetadata(format!("cannot open LAZ decompressor: {e}"))
            })?;
            SequentialInput::Laz {
                decoder: Box::new(decompressor),
                scratch: vec![0u8; rec_len],
            }
        } else {
            SequentialInput::Las {
                source,
                offset: start,
            }
        };
        Ok(Self {
            header,
            remaining,
            input,
        })
    }

    /// Borrow underlying byte source telemetry.
    pub fn source(&self) -> &CopcByteSource {
        match &self.input {
            SequentialInput::Las { source, .. } => source,
            SequentialInput::Laz { decoder, .. } => &decoder.get().source,
        }
    }

    /// Decode up to `max_points` points (`Ok(None)` when exhausted).
    pub fn next_batch(&mut self, max_points: usize) -> Result<Option<Vec<DecodedPoint>>> {
        if self.remaining == 0 || max_points == 0 {
            return Ok(None);
        }
        let take = self.remaining.min(max_points as u64) as usize;
        let mut out = Vec::with_capacity(take);
        match &mut self.input {
            SequentialInput::Laz { decoder, scratch } => {
                for idx in 0..take {
                    decoder.decompress_one(scratch).map_err(|e| {
                        DggsStreamError::InvalidMetadata(format!(
                            "LAZ decompression failed at remaining point {}: {e}",
                            self.remaining - idx as u64
                        ))
                    })?;
                    out.push(unpack_point_record(scratch, &self.header));
                }
            }
            SequentialInput::Las { source, offset } => {
                let rec_len = self.header.point_record_length as usize;
                let byte_len = take.checked_mul(rec_len).ok_or_else(|| {
                    DggsStreamError::InvalidMetadata("LAS batch size overflow".into())
                })?;
                let bytes = source.read_range(*offset, byte_len)?;
                *offset += byte_len as u64;
                for rec in bytes.chunks_exact(rec_len) {
                    out.push(unpack_point_record(rec, &self.header));
                }
            }
        }
        self.remaining -= take as u64;
        Ok(Some(out))
    }
}
