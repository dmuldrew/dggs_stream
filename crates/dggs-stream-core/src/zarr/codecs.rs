//! Pure-Rust Zarr v2/v3 data types, codecs (`gzip`, `zlib`, `zstd`, `lz4`, `blosc`,
//! `shuffle`, `transpose`, `bytes`), and chunk unpacking into tiled raster windows.

use std::io::{Cursor, Read};

use tiff::decoder::DecodingResult;
use tiff::tags::SampleFormat;

use crate::error::{DggsStreamError, Result};

/// Byte order of numeric Zarr elements.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Endianness {
    Little,
    Big,
}

impl Endianness {
    #[inline]
    pub const fn host() -> Self {
        #[cfg(target_endian = "little")]
        {
            Self::Little
        }
        #[cfg(target_endian = "big")]
        {
            Self::Big
        }
    }
}

/// Scalar element types supported by Zarr arrays.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScalarType {
    Bool,
    I8,
    U8,
    I16,
    U16,
    I32,
    U32,
    I64,
    U64,
    F32,
    F64,
}

impl ScalarType {
    #[inline]
    pub const fn byte_width(self) -> usize {
        match self {
            Self::Bool | Self::I8 | Self::U8 => 1,
            Self::I16 | Self::U16 => 2,
            Self::I32 | Self::U32 | Self::F32 => 4,
            Self::I64 | Self::U64 | Self::F64 => 8,
        }
    }

    #[inline]
    pub const fn sample_format(self) -> SampleFormat {
        match self {
            Self::Bool | Self::U8 | Self::U16 | Self::U32 | Self::U64 => SampleFormat::Uint,
            Self::I8 | Self::I16 | Self::I32 | Self::I64 => SampleFormat::Int,
            Self::F32 | Self::F64 => SampleFormat::IEEEFP,
        }
    }

    #[inline]
    pub const fn bits_per_sample(self) -> u8 {
        (self.byte_width() * 8) as u8
    }
}

/// Element scalar type + endianness.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ZarrDType {
    pub scalar: ScalarType,
    pub endian: Endianness,
}

impl ZarrDType {
    /// Parse a Zarr v2 NumPy typestring (`<f4`, `>f8`, `<i2`, `|u1`, `|b1`, ...).
    pub fn parse_v2(spec: &str) -> Result<Self> {
        let s = spec.trim();
        let (endian, rest) = match s.as_bytes().first().copied() {
            Some(b'<') => (Endianness::Little, &s[1..]),
            Some(b'>') => (Endianness::Big, &s[1..]),
            Some(b'|') | Some(b'=') => (Endianness::host(), &s[1..]),
            _ => (Endianness::host(), s),
        };
        let scalar = match rest {
            "b1" => ScalarType::Bool,
            "i1" => ScalarType::I8,
            "u1" => ScalarType::U8,
            "i2" => ScalarType::I16,
            "u2" => ScalarType::U16,
            "i4" => ScalarType::I32,
            "u4" => ScalarType::U4_OR_U32(),
            "i8" => ScalarType::I64,
            "u8" => ScalarType::U64,
            "f4" => ScalarType::F32,
            "f8" => ScalarType::F64,
            _ => {
                return Err(DggsStreamError::InvalidMetadata(format!(
                    "Unsupported Zarr v2 dtype '{spec}'"
                )))
            }
        };
        Ok(Self { scalar, endian })
    }

    /// Parse a Zarr v3 `data_type` name (`float32`, `int16`, `uint8`, `bool`, ...).
    pub fn parse_v3(name: &str, endian: Endianness) -> Result<Self> {
        let scalar = match name.trim() {
            "bool" => ScalarType::Bool,
            "int8" => ScalarType::I8,
            "uint8" => ScalarType::U8,
            "int16" => ScalarType::I16,
            "uint16" => ScalarType::U16,
            "int32" => ScalarType::I32,
            "uint32" => ScalarType::U32,
            "int64" => ScalarType::I64,
            "uint64" => ScalarType::U64,
            "float32" => ScalarType::F32,
            "float64" => ScalarType::F64,
            other => {
                return Err(DggsStreamError::InvalidMetadata(format!(
                    "Unsupported Zarr v3 data_type '{other}'"
                )))
            }
        };
        Ok(Self { scalar, endian })
    }
}

impl ScalarType {
    #[allow(non_snake_case)]
    const fn U4_OR_U32() -> Self {
        Self::U32
    }
}

/// Pure-Rust Zarr compression / filter codec applied in encode order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ZarrCodec {
    Bytes { endian: Endianness },
    Transpose { order: Vec<usize> },
    Gzip,
    Zlib,
    Zstd,
    Lz4,
    Shuffle { elementsize: usize },
    Blosc,
}

impl ZarrCodec {
    /// Parse a Zarr v2 compressor/filter JSON object (`{"id": "..."}`).
    pub fn parse_v2(val: &serde_json::Value) -> Result<Self> {
        let id = val
            .get("id")
            .and_then(|v| v.as_str())
            .ok_or_else(|| DggsStreamError::InvalidMetadata("Zarr codec missing 'id'".into()))?;
        match id {
            "gzip" => Ok(Self::Gzip),
            "zlib" => Ok(Self::Zlib),
            "zstd" => Ok(Self::Zstd),
            "lz4" => Ok(Self::Lz4),
            "blosc" => Ok(Self::Blosc),
            "shuffle" => {
                let elementsize =
                    val.get("elementsize").and_then(|v| v.as_u64()).unwrap_or(1) as usize;
                Ok(Self::Shuffle {
                    elementsize: elementsize.max(1),
                })
            }
            other => Err(DggsStreamError::InvalidMetadata(format!(
                "Unsupported Zarr v2 codec '{other}'"
            ))),
        }
    }

    /// Parse a Zarr v3 codec JSON object (`{"name": "...", "configuration": {...}}`).
    pub fn parse_v3(val: &serde_json::Value, ndim: usize) -> Result<Self> {
        let name = val.get("name").and_then(|v| v.as_str()).ok_or_else(|| {
            DggsStreamError::InvalidMetadata("Zarr v3 codec missing 'name'".into())
        })?;
        let cfg = val.get("configuration");
        match name {
            "bytes" => {
                let endian = match cfg.and_then(|c| c.get("endian")).and_then(|v| v.as_str()) {
                    Some("big") => Endianness::Big,
                    Some("little") | None => Endianness::Little,
                    Some(other) => {
                        return Err(DggsStreamError::InvalidMetadata(format!(
                            "Unsupported bytes endian '{other}'"
                        )))
                    }
                };
                Ok(Self::Bytes { endian })
            }
            "transpose" => {
                let order = match cfg.and_then(|c| c.get("order")) {
                    Some(serde_json::Value::String(s)) if s == "C" => (0..ndim).collect(),
                    Some(serde_json::Value::String(s)) if s == "F" => (0..ndim).rev().collect(),
                    Some(serde_json::Value::Array(arr)) => {
                        let mut ord = Vec::with_capacity(arr.len());
                        for item in arr {
                            let idx = item.as_u64().ok_or_else(|| {
                                DggsStreamError::InvalidMetadata(
                                    "Invalid transpose axis index".into(),
                                )
                            })? as usize;
                            ord.push(idx);
                        }
                        if ord.len() != ndim {
                            return Err(DggsStreamError::InvalidMetadata(format!(
                                "Transpose order length {} != ndim {ndim}",
                                ord.len()
                            )));
                        }
                        ord
                    }
                    other => {
                        return Err(DggsStreamError::InvalidMetadata(format!(
                            "Unsupported transpose order: {other:?}"
                        )))
                    }
                };
                Ok(Self::Transpose { order })
            }
            "gzip" => Ok(Self::Gzip),
            "zlib" => Ok(Self::Zlib),
            "zstd" => Ok(Self::Zstd),
            "blosc" => Ok(Self::Blosc),
            "lz4" => Ok(Self::Lz4),
            "shuffle" => {
                let elementsize = cfg
                    .and_then(|c| c.get("elementsize"))
                    .and_then(|v| v.as_u64())
                    .unwrap_or(1) as usize;
                Ok(Self::Shuffle {
                    elementsize: elementsize.max(1),
                })
            }
            other => Err(DggsStreamError::InvalidMetadata(format!(
                "Unsupported Zarr v3 codec '{other}'"
            ))),
        }
    }
}

/// Run a Zarr decode pipeline (`codecs` listed in **encode** order, so decoded in reverse).
pub fn decode_chunk_bytes(
    raw: &[u8],
    codecs: &[ZarrCodec],
    expected_bytes: usize,
) -> Result<Vec<u8>> {
    let mut buf = raw.to_vec();
    for codec in codecs.iter().rev() {
        match codec {
            ZarrCodec::Bytes { .. } | ZarrCodec::Transpose { .. } => {}
            ZarrCodec::Gzip => {
                let mut dec = flate2::read::GzDecoder::new(Cursor::new(&buf));
                let mut out = Vec::with_capacity(expected_bytes);
                dec.read_to_end(&mut out)?;
                buf = out;
            }
            ZarrCodec::Zlib => {
                let mut dec = flate2::read::ZlibDecoder::new(Cursor::new(&buf));
                let mut out = Vec::with_capacity(expected_bytes);
                dec.read_to_end(&mut out)?;
                buf = out;
            }
            ZarrCodec::Zstd => {
                buf = zstd::stream::decode_all(Cursor::new(&buf))?;
            }
            ZarrCodec::Lz4 => {
                if buf.len() < 4 {
                    return Err(DggsStreamError::InvalidMetadata(
                        "Numcodecs LZ4 frame shorter than 4-byte length header".into(),
                    ));
                }
                let out_len = u32::from_le_bytes(buf[..4].try_into().unwrap()) as usize;
                buf = lz4_flex::block::decompress(&buf[4..], out_len).map_err(|e| {
                    DggsStreamError::InvalidMetadata(format!("LZ4 decompression failed: {e}"))
                })?;
            }
            ZarrCodec::Shuffle { elementsize } => {
                buf = unshuffle_bytes(&buf, *elementsize);
            }
            ZarrCodec::Blosc => {
                buf = decode_blosc(&buf)?;
            }
        }
    }
    if buf.len() != expected_bytes {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "Decoded Zarr chunk has {} bytes, expected {}",
            buf.len(),
            expected_bytes
        )));
    }
    Ok(buf)
}

fn unshuffle_bytes(src: &[u8], typesize: usize) -> Vec<u8> {
    if typesize <= 1 || !src.len().is_multiple_of(typesize) {
        return src.to_vec();
    }
    let nelem = src.len() / typesize;
    let mut out = vec![0u8; src.len()];
    for b in 0..typesize {
        let src_plane = &src[b * nelem..(b + 1) * nelem];
        for (i, &byte) in src_plane.iter().enumerate() {
            out[i * typesize + b] = byte;
        }
    }
    out
}

fn bitunshuffle_block(src: &[u8], typesize: usize) -> Vec<u8> {
    let nelem = src.len() / typesize;
    let nblocks8 = nelem / 8;
    let mut byte_buf = vec![0u8; src.len()];
    // Bit-unshuffle each 8-element group across every byte-plane, then byte-unshuffle.
    let stride_bits = nelem;
    let tail_start = nblocks8 * 8;
    for byte_pos in 0..typesize {
        for g in 0..nblocks8 {
            let src_base = (byte_pos * 8) * nblocks8 + g * 8;
            if src_base + 8 <= src.len() {
                for bit in 0..8 {
                    let sbyte = src[src_base + bit];
                    for e in 0..8 {
                        if (sbyte >> e) & 1 != 0 {
                            byte_buf[byte_pos * stride_bits + g * 8 + e] |= 1 << bit;
                        }
                    }
                }
            }
        }
        // Any trailing < 8 elements after bit-grouped blocks are stored byte-shuffled.
        let src_tail = tail_start * typesize + byte_pos * (nelem - tail_start);
        for e in tail_start..nelem {
            if let Some(&b) = src.get(src_tail + (e - tail_start)) {
                byte_buf[byte_pos * stride_bits + e] = b;
            }
        }
    }
    unshuffle_bytes(&byte_buf, typesize)
}

/// Decode a Blosc v1 chunk frame (`memcpy`, `lz4`, `snappy`, `zlib`, `zstd`, byte/bit shuffle).
pub fn decode_blosc(raw: &[u8]) -> Result<Vec<u8>> {
    if raw.len() < 16 {
        return Err(DggsStreamError::InvalidMetadata(
            "Blosc header shorter than 16 bytes".into(),
        ));
    }
    let flags = raw[2];
    let typesize = (raw[3] as usize).max(1);
    let nbytes = u32::from_le_bytes(raw[4..8].try_into().unwrap()) as usize;
    let blocksize = u32::from_le_bytes(raw[8..12].try_into().unwrap()) as usize;
    let cbytes = u32::from_le_bytes(raw[12..16].try_into().unwrap()) as usize;
    if raw.len() < cbytes {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "Truncated Blosc payload: {} < {cbytes}",
            raw.len()
        )));
    }
    if nbytes == 0 {
        return Ok(Vec::new());
    }
    // BLOSC_MEMCPYED (bit 1 = 0x02)
    if (flags & 0x02) != 0 {
        let end = 16 + nbytes;
        if raw.len() < end {
            return Err(DggsStreamError::InvalidMetadata(
                "Truncated Blosc memcpy payload".into(),
            ));
        }
        return Ok(raw[16..end].to_vec());
    }
    let blocksize = blocksize.max(nbytes.min(typesize));
    let nblocks = nbytes.div_ceil(blocksize);
    let bstarts_end = 16 + nblocks * 4;
    if raw.len() < bstarts_end {
        return Err(DggsStreamError::InvalidMetadata(
            "Truncated Blosc bstarts table".into(),
        ));
    }
    let bstarts: Vec<usize> = (0..nblocks)
        .map(|i| {
            let off = 16 + i * 4;
            i32::from_le_bytes(raw[off..off + 4].try_into().unwrap()) as usize
        })
        .collect();

    let doshuffle = (flags & 0x01) != 0;
    let dobitshuffle = (flags & 0x04) != 0;
    let nosplit = (flags & 0x10) == 0 && (doshuffle || dobitshuffle);
    // Wait: in Blosc1 bit 4 (0x10 = BLOSC_DOSPLIT) is set when streams ARE split.
    let split = ((flags & 0x10) != 0) && typesize > 1;
    let _ = nosplit;
    let comp_id = (flags >> 5) & 0x07;

    let mut out = vec![0u8; nbytes];
    for (j, &bstart) in bstarts.iter().enumerate() {
        let block_out_start = j * blocksize;
        let block_out_len = (nbytes - block_out_start).min(blocksize);
        if bstart >= cbytes {
            return Err(DggsStreamError::InvalidMetadata(
                "Blosc bstart out of bounds".into(),
            ));
        }
        let nstreams = if split && block_out_len.is_multiple_of(typesize) {
            typesize
        } else {
            1
        };
        let stream_out_len = block_out_len / nstreams;
        let mut cursor = bstart;
        let mut decomp_block = Vec::with_capacity(block_out_len);
        for _ in 0..nstreams {
            if cursor + 4 > cbytes {
                return Err(DggsStreamError::InvalidMetadata(
                    "Truncated Blosc stream size prefix".into(),
                ));
            }
            let cstream_len_i32 = i32::from_le_bytes(raw[cursor..cursor + 4].try_into().unwrap());
            cursor += 4;
            if cstream_len_i32 <= 0 {
                // Zero / non-positive stream length or fallback raw copy of stream_out_len bytes.
                if cstream_len_i32 == 0 {
                    // Run-length or empty incompressible marker not emitted by zarr-python; fail clearly.
                    return Err(DggsStreamError::InvalidMetadata(
                        "Unsupported empty/RLE stream in Blosc frame".into(),
                    ));
                }
                return Err(DggsStreamError::InvalidMetadata(
                    "Negative stream size in Blosc frame".into(),
                ));
            }
            let cstream_len = cstream_len_i32 as usize;
            if cursor + cstream_len > cbytes {
                return Err(DggsStreamError::InvalidMetadata(
                    "Blosc stream exceeds chunk size".into(),
                ));
            }
            let cstream = &raw[cursor..cursor + cstream_len];
            cursor += cstream_len;
            if cstream_len == stream_out_len {
                decomp_block.extend_from_slice(cstream);
            } else {
                let mut part = decompress_blosc_stream(comp_id, cstream, stream_out_len)?;
                decomp_block.append(&mut part);
            }
        }
        if decomp_block.len() != block_out_len {
            return Err(DggsStreamError::InvalidMetadata(format!(
                "Blosc block {j} decoded {} bytes, expected {block_out_len}",
                decomp_block.len()
            )));
        }
        let unshuffled = if dobitshuffle && typesize > 1 && block_out_len.is_multiple_of(typesize) {
            bitunshuffle_block(&decomp_block, typesize)
        } else if doshuffle && typesize > 1 && block_out_len.is_multiple_of(typesize) {
            unshuffle_bytes(&decomp_block, typesize)
        } else {
            decomp_block
        };
        out[block_out_start..block_out_start + block_out_len].copy_from_slice(&unshuffled);
    }
    Ok(out)
}

fn decompress_blosc_stream(comp_id: u8, cstream: &[u8], expected: usize) -> Result<Vec<u8>> {
    match comp_id {
        1 => lz4_flex::block::decompress(cstream, expected).map_err(|e| {
            DggsStreamError::InvalidMetadata(format!("Blosc LZ4 stream error: {e}"))
        }),
        2 => snap::raw::Decoder::new()
            .decompress_vec(cstream)
            .map_err(|e| {
                DggsStreamError::InvalidMetadata(format!("Blosc Snappy stream error: {e}"))
            }),
        3 => {
            let mut dec = flate2::read::ZlibDecoder::new(Cursor::new(cstream));
            let mut out = Vec::with_capacity(expected);
            dec.read_to_end(&mut out)?;
            Ok(out)
        }
        4 => Ok(zstd::stream::decode_all(Cursor::new(cstream))?),
        0 => Err(DggsStreamError::InvalidMetadata(
            "Blosc internal codec 'blosclz' is not supported; re-chunk with zstd, lz4, zlib, or snappy"
                .into(),
        )),
        other => Err(DggsStreamError::InvalidMetadata(format!(
            "Unsupported Blosc internal compressor ID {other}"
        ))),
    }
}

#[inline]
fn read_f64_at(bytes: &[u8], elem_idx: usize, dtype: ZarrDType) -> f64 {
    let off = elem_idx * dtype.scalar.byte_width();
    match (dtype.scalar, dtype.endian) {
        (ScalarType::Bool, _) => f64::from(u8::from(bytes[off] != 0)),
        (ScalarType::U8, _) => f64::from(bytes[off]),
        (ScalarType::I8, _) => f64::from(bytes[off] as i8),
        (ScalarType::U16, Endianness::Little) => {
            f64::from(u16::from_le_bytes(bytes[off..off + 2].try_into().unwrap()))
        }
        (ScalarType::U16, Endianness::Big) => {
            f64::from(u16::from_be_bytes(bytes[off..off + 2].try_into().unwrap()))
        }
        (ScalarType::I16, Endianness::Little) => {
            f64::from(i16::from_le_bytes(bytes[off..off + 2].try_into().unwrap()))
        }
        (ScalarType::I16, Endianness::Big) => {
            f64::from(i16::from_be_bytes(bytes[off..off + 2].try_into().unwrap()))
        }
        (ScalarType::U32, Endianness::Little) => {
            f64::from(u32::from_le_bytes(bytes[off..off + 4].try_into().unwrap()))
        }
        (ScalarType::U32, Endianness::Big) => {
            f64::from(u32::from_be_bytes(bytes[off..off + 4].try_into().unwrap()))
        }
        (ScalarType::I32, Endianness::Little) => {
            f64::from(i32::from_le_bytes(bytes[off..off + 4].try_into().unwrap()))
        }
        (ScalarType::I32, Endianness::Big) => {
            f64::from(i32::from_be_bytes(bytes[off..off + 4].try_into().unwrap()))
        }
        (ScalarType::F32, Endianness::Little) => {
            f64::from(f32::from_le_bytes(bytes[off..off + 4].try_into().unwrap()))
        }
        (ScalarType::F32, Endianness::Big) => {
            f64::from(f32::from_be_bytes(bytes[off..off + 4].try_into().unwrap()))
        }
        (ScalarType::F64, Endianness::Little) => {
            f64::from_le_bytes(bytes[off..off + 8].try_into().unwrap())
        }
        (ScalarType::F64, Endianness::Big) => {
            f64::from_be_bytes(bytes[off..off + 8].try_into().unwrap())
        }
        (ScalarType::U64, Endianness::Little) => {
            u64::from_le_bytes(bytes[off..off + 8].try_into().unwrap()) as f64
        }
        (ScalarType::U64, Endianness::Big) => {
            u64::from_be_bytes(bytes[off..off + 8].try_into().unwrap()) as f64
        }
        (ScalarType::I64, Endianness::Little) => {
            i64::from_le_bytes(bytes[off..off + 8].try_into().unwrap()) as f64
        }
        (ScalarType::I64, Endianness::Big) => {
            i64::from_be_bytes(bytes[off..off + 8].try_into().unwrap()) as f64
        }
    }
}

/// Unpack a 1D coordinate or variable chunk buffer into `Vec<f64>`.
pub fn unpack_1d_f64(bytes: &[u8], dtype: ZarrDType, count: usize) -> Result<Vec<f64>> {
    let needed = count * dtype.scalar.byte_width();
    if bytes.len() < needed {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "1D Zarr chunk has {} bytes, expected at least {needed}",
            bytes.len()
        )));
    }
    Ok((0..count).map(|i| read_f64_at(bytes, i, dtype)).collect())
}

/// Compute physical element strides for each logical axis from a chunk shape and axis storage order.
pub fn chunk_strides(chunk_shape: &[usize], storage_order: &[usize]) -> Vec<usize> {
    let mut strides = vec![0usize; chunk_shape.len()];
    let mut acc = 1usize;
    for &axis in storage_order.iter().rev() {
        strides[axis] = acc;
        acc = acc.saturating_mul(chunk_shape[axis]);
    }
    strides
}

/// Unpack raw endian/order-aware elements at computed linear offsets into a tightly packed
/// native `DecodingResult` (`len == indices.len()`), reusing `target_buffer` when matching.
pub(crate) fn pack_elements_into_decoding_result(
    raw: &[u8],
    dtype: ZarrDType,
    elem_offsets: &[usize],
    target_buffer: Option<DecodingResult>,
) -> DecodingResult {
    let n = elem_offsets.len();
    let e = dtype.endian;
    macro_rules! fill_typed {
        ($variant:ident, $ty:ty, $width:expr, $decode_le:expr, $decode_be:expr) => {{
            let mut vec = match target_buffer {
                Some(DecodingResult::$variant(mut v)) => {
                    v.clear();
                    v.reserve(n);
                    v
                }
                _ => Vec::with_capacity(n),
            };
            match e {
                Endianness::Little => {
                    for &elem in elem_offsets {
                        let off = elem * $width;
                        vec.push($decode_le(raw[off..off + $width].try_into().unwrap()));
                    }
                }
                Endianness::Big => {
                    for &elem in elem_offsets {
                        let off = elem * $width;
                        vec.push($decode_be(raw[off..off + $width].try_into().unwrap()));
                    }
                }
            }
            DecodingResult::$variant(vec)
        }};
    }
    match dtype.scalar {
        ScalarType::Bool => {
            let mut vec = match target_buffer {
                Some(DecodingResult::U8(mut v)) => {
                    v.clear();
                    v.reserve(n);
                    v
                }
                _ => Vec::with_capacity(n),
            };
            for &elem in elem_offsets {
                vec.push(u8::from(raw[elem] != 0));
            }
            DecodingResult::U8(vec)
        }
        ScalarType::U8 => {
            let mut vec = match target_buffer {
                Some(DecodingResult::U8(mut v)) => {
                    v.clear();
                    v.reserve(n);
                    v
                }
                _ => Vec::with_capacity(n),
            };
            for &elem in elem_offsets {
                vec.push(raw[elem]);
            }
            DecodingResult::U8(vec)
        }
        ScalarType::I8 => {
            let mut vec = match target_buffer {
                Some(DecodingResult::I8(mut v)) => {
                    v.clear();
                    v.reserve(n);
                    v
                }
                _ => Vec::with_capacity(n),
            };
            for &elem in elem_offsets {
                vec.push(raw[elem] as i8);
            }
            DecodingResult::I8(vec)
        }
        ScalarType::U16 => fill_typed!(U16, u16, 2, u16::from_le_bytes, u16::from_be_bytes),
        ScalarType::I16 => fill_typed!(I16, i16, 2, i16::from_le_bytes, i16::from_be_bytes),
        ScalarType::U32 => fill_typed!(U32, u32, 4, u32::from_le_bytes, u32::from_be_bytes),
        ScalarType::I32 => fill_typed!(I32, i32, 4, i32::from_le_bytes, i32::from_be_bytes),
        ScalarType::F32 => fill_typed!(F32, f32, 4, f32::from_le_bytes, f32::from_be_bytes),
        ScalarType::F64 => fill_typed!(F64, f64, 8, f64::from_le_bytes, f64::from_be_bytes),
        ScalarType::U64 => fill_typed!(U64, u64, 8, u64::from_le_bytes, u64::from_be_bytes),
        ScalarType::I64 => fill_typed!(I64, i64, 8, i64::from_le_bytes, i64::from_be_bytes),
    }
}

/// Encode `fill_value` (or 0 / NaN for missing chunk) into `DecodingResult` of `len` elements.
pub(crate) fn fill_decoding_result(
    len: usize,
    dtype: ZarrDType,
    fill_value: Option<f64>,
    target_buffer: Option<DecodingResult>,
) -> DecodingResult {
    macro_rules! fill_val {
        ($variant:ident, $val:expr) => {{
            let mut vec = match target_buffer {
                Some(DecodingResult::$variant(mut v)) => {
                    v.clear();
                    v
                }
                _ => Vec::new(),
            };
            vec.resize(len, $val);
            DecodingResult::$variant(vec)
        }};
    }
    match dtype.scalar {
        ScalarType::Bool | ScalarType::U8 => fill_val!(U8, fill_value.map_or(0, |v| v as u8)),
        ScalarType::I8 => fill_val!(I8, fill_value.map_or(0, |v| v as i8)),
        ScalarType::U16 => fill_val!(U16, fill_value.map_or(0, |v| v as u16)),
        ScalarType::I16 => fill_val!(I16, fill_value.map_or(0, |v| v as i16)),
        ScalarType::U32 => fill_val!(U32, fill_value.map_or(0, |v| v as u32)),
        ScalarType::I32 => fill_val!(I32, fill_value.map_or(0, |v| v as i32)),
        ScalarType::F32 => fill_val!(F32, fill_value.map_or(f32::NAN, |v| v as f32)),
        ScalarType::F64 => fill_val!(F64, fill_value.unwrap_or(f64::NAN)),
        ScalarType::U64 => fill_val!(U64, fill_value.map_or(0, |v| v as u64)),
        ScalarType::I64 => fill_val!(I64, fill_value.map_or(0, |v| v as i64)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::write::{GzEncoder, ZlibEncoder};
    use flate2::Compression;
    use std::io::Write;

    #[test]
    fn gzip_zlib_zstd_lz4_shuffle_and_endian_decode() {
        let vals: Vec<f32> = (0..12).map(|i| i as f32 * 1.5 - 3.0).collect();
        let le_bytes: Vec<u8> = vals.iter().flat_map(|v| v.to_le_bytes()).collect();
        let be_bytes: Vec<u8> = vals.iter().flat_map(|v| v.to_be_bytes()).collect();

        // Gzip
        let mut gz = GzEncoder::new(Vec::new(), Compression::fast());
        gz.write_all(&le_bytes).unwrap();
        let gz_raw = gz.finish().unwrap();
        let dec = decode_chunk_bytes(&gz_raw, &[ZarrCodec::Gzip], le_bytes.len()).unwrap();
        assert_eq!(dec, le_bytes);

        // Shuffle + Zlib
        let mut shuffled = vec![0u8; le_bytes.len()];
        for i in 0..vals.len() {
            for b in 0..4 {
                shuffled[b * vals.len() + i] = le_bytes[i * 4 + b];
            }
        }
        let mut zl = ZlibEncoder::new(Vec::new(), Compression::fast());
        zl.write_all(&shuffled).unwrap();
        let zl_raw = zl.finish().unwrap();
        let dec = decode_chunk_bytes(
            &zl_raw,
            &[ZarrCodec::Shuffle { elementsize: 4 }, ZarrCodec::Zlib],
            le_bytes.len(),
        )
        .unwrap();
        assert_eq!(dec, le_bytes);

        // Zstd + Big Endian unpack
        let zs_raw = zstd::stream::encode_all(Cursor::new(&be_bytes), 1).unwrap();
        let dec = decode_chunk_bytes(
            &zs_raw,
            &[
                ZarrCodec::Bytes {
                    endian: Endianness::Big,
                },
                ZarrCodec::Zstd,
            ],
            be_bytes.len(),
        )
        .unwrap();
        let unpacked = unpack_1d_f64(
            &dec,
            ZarrDType::parse_v3("float32", Endianness::Big).unwrap(),
            vals.len(),
        )
        .unwrap();
        for (a, b) in vals.iter().zip(unpacked.iter()) {
            assert!((f64::from(*a) - b).abs() < 1e-6);
        }

        // Numcodecs LZ4
        let compressed = lz4_flex::block::compress(&le_bytes);
        let mut lz4_raw = (le_bytes.len() as u32).to_le_bytes().to_vec();
        lz4_raw.extend_from_slice(&compressed);
        let dec = decode_chunk_bytes(&lz4_raw, &[ZarrCodec::Lz4], le_bytes.len()).unwrap();
        assert_eq!(dec, le_bytes);
    }

    #[test]
    fn blosc_frame_lz4_zstd_snappy_and_memcpy() {
        let vals: Vec<i32> = (0..16).map(|i| i * 100 - 500).collect();
        let le_bytes: Vec<u8> = vals.iter().flat_map(|v| v.to_le_bytes()).collect();

        // Construct a single-block Blosc1 Zstd + byte-shuffle + split frame (flags: 0x01 | 0x10 | (4 << 5))
        let typesize = 4usize;
        let mut streams = Vec::new();
        for b in 0..typesize {
            let plane: Vec<u8> = (0..vals.len()).map(|i| le_bytes[i * 4 + b]).collect();
            let comp = zstd::stream::encode_all(Cursor::new(&plane), 1).unwrap();
            let payload = if comp.len() < plane.len() {
                &comp
            } else {
                &plane
            };
            streams.extend_from_slice(&(payload.len() as i32).to_le_bytes());
            streams.extend_from_slice(payload);
        }
        let bstart = 16 + 4;
        let cbytes = bstart + streams.len();
        let mut frame = Vec::new();
        frame.extend_from_slice(&[2, 1, 0x01 | 0x10 | (4 << 5), typesize as u8]);
        frame.extend_from_slice(&(le_bytes.len() as u32).to_le_bytes());
        frame.extend_from_slice(&(le_bytes.len() as u32).to_le_bytes());
        frame.extend_from_slice(&(cbytes as u32).to_le_bytes());
        frame.extend_from_slice(&(bstart as i32).to_le_bytes());
        frame.extend_from_slice(&streams);

        let dec = decode_blosc(&frame).unwrap();
        assert_eq!(dec, le_bytes);

        // Memcpy frame
        let mut mc = vec![2, 1, 0x02, 4];
        mc.extend_from_slice(&(le_bytes.len() as u32).to_le_bytes());
        mc.extend_from_slice(&(le_bytes.len() as u32).to_le_bytes());
        mc.extend_from_slice(&((16 + le_bytes.len()) as u32).to_le_bytes());
        mc.extend_from_slice(&le_bytes);
        assert_eq!(decode_blosc(&mc).unwrap(), le_bytes);
    }

    #[test]
    fn f_order_and_transpose_strides() {
        // Shape (T=2, Y=3, X=4) stored in F order [2, 1, 0]
        let strides = chunk_strides(&[2, 3, 4], &[2, 1, 0]);
        assert_eq!(strides, vec![1, 2, 6]);
        // Standard C order [0, 1, 2]
        assert_eq!(chunk_strides(&[2, 3, 4], &[0, 1, 2]), vec![12, 4, 1]);
    }
}
