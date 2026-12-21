//! Native-endian Zarr scalar element mapping and chunk unpacking helpers on top of `zarrs`.

use tiff::decoder::DecodingResult;
use tiff::tags::SampleFormat;
use zarrs::array::data_type::{
    BoolDataType, Float16DataType, Float32DataType, Float64DataType, Int16DataType, Int32DataType,
    Int64DataType, Int8DataType, UInt16DataType, UInt32DataType, UInt64DataType, UInt8DataType,
};
use zarrs::array::DataType;

use crate::error::{DggsStreamError, Result};

/// Scalar element types supported by the DGGS Zarr streaming engine.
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
    F16,
    F32,
    F64,
}

impl ScalarType {
    /// Map a resolved `zarrs` [`DataType`] into [`ScalarType`].
    pub fn from_zarrs(dt: &DataType) -> Result<Self> {
        if dt.is::<BoolDataType>() {
            Ok(Self::Bool)
        } else if dt.is::<Int8DataType>() {
            Ok(Self::I8)
        } else if dt.is::<UInt8DataType>() {
            Ok(Self::U8)
        } else if dt.is::<Int16DataType>() {
            Ok(Self::I16)
        } else if dt.is::<UInt16DataType>() {
            Ok(Self::U16)
        } else if dt.is::<Int32DataType>() {
            Ok(Self::I32)
        } else if dt.is::<UInt32DataType>() {
            Ok(Self::U32)
        } else if dt.is::<Int64DataType>() {
            Ok(Self::I64)
        } else if dt.is::<UInt64DataType>() {
            Ok(Self::U64)
        } else if dt.is::<Float16DataType>() {
            Ok(Self::F16)
        } else if dt.is::<Float32DataType>() {
            Ok(Self::F32)
        } else if dt.is::<Float64DataType>() {
            Ok(Self::F64)
        } else {
            Err(DggsStreamError::InvalidParameter(format!(
                "Unsupported Zarr data type '{dt}'"
            )))
        }
    }

    /// Raw element byte width inside decoded `zarrs` [`ArrayBytes`](zarrs::array::ArrayBytes).
    #[inline]
    pub const fn byte_width(self) -> usize {
        match self {
            Self::Bool | Self::I8 | Self::U8 => 1,
            Self::I16 | Self::U16 | Self::F16 => 2,
            Self::I32 | Self::U32 | Self::F32 => 4,
            Self::I64 | Self::U64 | Self::F64 => 8,
        }
    }

    /// Output [`SampleFormat`] exposed to `GeoTiffStreamReader` (note `F16` widens to `F32`).
    #[inline]
    pub const fn sample_format(self) -> SampleFormat {
        match self {
            Self::Bool | Self::U8 | Self::U16 | Self::U32 | Self::U64 => SampleFormat::Uint,
            Self::I8 | Self::I16 | Self::I32 | Self::I64 => SampleFormat::Int,
            Self::F16 | Self::F32 | Self::F64 => SampleFormat::IEEEFP,
        }
    }

    /// Output bit width exposed to `GeoTiffStreamReader` (`F16` widens to `F32` at decode time).
    #[inline]
    pub const fn bits_per_sample(self) -> u8 {
        match self {
            Self::F16 => 32,
            _ => (self.byte_width() * 8) as u8,
        }
    }
}

#[inline]
fn f16_bits_to_f32(bits: u16) -> f32 {
    let sign = u32::from(bits & 0x8000) << 16;
    let exp = (bits >> 10) & 0x1F;
    let frac = bits & 0x03FF;
    match exp {
        0 => {
            if frac == 0 {
                f32::from_bits(sign)
            } else {
                let mut m = frac;
                let mut e = 127u32 - 14;
                while (m & 0x0400) == 0 {
                    m <<= 1;
                    e -= 1;
                }
                f32::from_bits(sign | (e << 23) | (u32::from(m & 0x03FF) << 13))
            }
        }
        31 => {
            if frac == 0 {
                f32::from_bits(sign | 0x7F80_0000)
            } else {
                f32::from_bits(sign | 0x7FC0_0000 | (u32::from(frac) << 13))
            }
        }
        _ => {
            let e = u32::from(exp) + (127 - 15);
            f32::from_bits(sign | (e << 23) | (u32::from(frac) << 13))
        }
    }
}

#[inline]
fn f32_to_f16_bits(val: f32) -> u16 {
    let bits = val.to_bits();
    let sign = ((bits >> 16) & 0x8000) as u16;
    let exp = ((bits >> 23) & 0xFF) as i32;
    let mant = bits & 0x007F_FFFF;
    if exp == 255 {
        return sign | 0x7C00 | if mant != 0 { 0x0200 } else { 0 };
    }
    let exp16 = exp - 127 + 15;
    if exp16 >= 31 {
        return sign | 0x7C00;
    }
    if exp16 <= 0 {
        if exp16 < -10 {
            return sign;
        }
        let m = (mant | 0x0080_0000) >> (14 - exp16);
        return sign | (m as u16);
    }
    sign | ((exp16 as u16) << 10) | ((mant >> 13) as u16)
}

#[inline]
fn read_native_f64_at(bytes: &[u8], elem_idx: usize, scalar: ScalarType) -> f64 {
    let off = elem_idx * scalar.byte_width();
    match scalar {
        ScalarType::Bool => f64::from(u8::from(bytes[off] != 0)),
        ScalarType::U8 => f64::from(bytes[off]),
        ScalarType::I8 => f64::from(bytes[off] as i8),
        ScalarType::U16 => f64::from(u16::from_ne_bytes(bytes[off..off + 2].try_into().unwrap())),
        ScalarType::I16 => f64::from(i16::from_ne_bytes(bytes[off..off + 2].try_into().unwrap())),
        ScalarType::U32 => f64::from(u32::from_ne_bytes(bytes[off..off + 4].try_into().unwrap())),
        ScalarType::I32 => f64::from(i32::from_ne_bytes(bytes[off..off + 4].try_into().unwrap())),
        ScalarType::F16 => {
            let bits = u16::from_ne_bytes(bytes[off..off + 2].try_into().unwrap());
            f64::from(f16_bits_to_f32(bits))
        }
        ScalarType::F32 => f64::from(f32::from_ne_bytes(bytes[off..off + 4].try_into().unwrap())),
        ScalarType::F64 => f64::from_ne_bytes(bytes[off..off + 8].try_into().unwrap()),
        ScalarType::U64 => u64::from_ne_bytes(bytes[off..off + 8].try_into().unwrap()) as f64,
        ScalarType::I64 => i64::from_ne_bytes(bytes[off..off + 8].try_into().unwrap()) as f64,
    }
}

/// Unpack a 1D native-endian decoded `zarrs` coordinate/variable buffer into `Vec<f64>`.
pub fn unpack_native_to_f64(bytes: &[u8], scalar: ScalarType, count: usize) -> Result<Vec<f64>> {
    let needed = count * scalar.byte_width();
    if bytes.len() < needed {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "1D Zarr buffer has {} bytes, expected at least {needed}",
            bytes.len()
        )));
    }
    Ok((0..count)
        .map(|i| read_native_f64_at(bytes, i, scalar))
        .collect())
}

/// Compute physical C-order element strides for a logical chunk shape.
#[inline]
pub fn c_order_strides(chunk_shape: &[usize]) -> Vec<usize> {
    let mut strides = vec![0usize; chunk_shape.len()];
    let mut acc = 1usize;
    for axis in (0..chunk_shape.len()).rev() {
        strides[axis] = acc;
        acc = acc.saturating_mul(chunk_shape[axis]);
    }
    strides
}

/// Unpack native-endian elements at `elem_offsets` from `zarrs`-decoded bytes into a
/// tightly packed [`DecodingResult`], reusing `target_buffer` when matching.
pub(crate) fn pack_native_elements_into_decoding_result(
    raw: &[u8],
    scalar: ScalarType,
    elem_offsets: &[usize],
    target_buffer: Option<DecodingResult>,
) -> DecodingResult {
    pack_native_with(
        raw,
        scalar,
        elem_offsets.len(),
        |i| elem_offsets[i],
        target_buffer,
    )
}

/// Unpack every native-endian element of `raw`, in order, into a [`DecodingResult`].
pub(crate) fn pack_native_contiguous_into_decoding_result(
    raw: &[u8],
    scalar: ScalarType,
    target_buffer: Option<DecodingResult>,
) -> DecodingResult {
    let n = raw.len() / scalar.byte_width().max(1);
    pack_native_with(raw, scalar, n, |i| i, target_buffer)
}

/// Unpack `n` elements, the `i`-th at element offset `offset(i)` of `raw`.
fn pack_native_with(
    raw: &[u8],
    scalar: ScalarType,
    n: usize,
    offset: impl Fn(usize) -> usize,
    target_buffer: Option<DecodingResult>,
) -> DecodingResult {
    macro_rules! fill_typed {
        ($variant:ident, $width:expr, $from_ne:expr) => {{
            let mut vec = match target_buffer {
                Some(DecodingResult::$variant(mut v)) => {
                    v.clear();
                    v.reserve(n);
                    v
                }
                _ => Vec::with_capacity(n),
            };
            for elem in (0..n).map(&offset) {
                let off = elem * $width;
                vec.push($from_ne(raw[off..off + $width].try_into().unwrap()));
            }
            DecodingResult::$variant(vec)
        }};
    }
    match scalar {
        ScalarType::Bool => {
            let mut vec = match target_buffer {
                Some(DecodingResult::U8(mut v)) => {
                    v.clear();
                    v.reserve(n);
                    v
                }
                _ => Vec::with_capacity(n),
            };
            for elem in (0..n).map(&offset) {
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
            for elem in (0..n).map(&offset) {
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
            for elem in (0..n).map(&offset) {
                vec.push(raw[elem] as i8);
            }
            DecodingResult::I8(vec)
        }
        ScalarType::U16 => fill_typed!(U16, 2, u16::from_ne_bytes),
        ScalarType::I16 => fill_typed!(I16, 2, i16::from_ne_bytes),
        ScalarType::U32 => fill_typed!(U32, 4, u32::from_ne_bytes),
        ScalarType::I32 => fill_typed!(I32, 4, i32::from_ne_bytes),
        ScalarType::F16 => {
            let mut vec = match target_buffer {
                Some(DecodingResult::F32(mut v)) => {
                    v.clear();
                    v.reserve(n);
                    v
                }
                _ => Vec::with_capacity(n),
            };
            for elem in (0..n).map(&offset) {
                let off = elem * 2;
                let bits = u16::from_ne_bytes(raw[off..off + 2].try_into().unwrap());
                vec.push(f16_bits_to_f32(bits));
            }
            DecodingResult::F32(vec)
        }
        ScalarType::F32 => fill_typed!(F32, 4, f32::from_ne_bytes),
        ScalarType::F64 => fill_typed!(F64, 8, f64::from_ne_bytes),
        ScalarType::U64 => fill_typed!(U64, 8, u64::from_ne_bytes),
        ScalarType::I64 => fill_typed!(I64, 8, i64::from_ne_bytes),
    }
}

/// Encode `fill_value` (or `0` / `NaN` for missing chunk) into a [`DecodingResult`] of `len` elements.
pub(crate) fn fill_decoding_result(
    len: usize,
    scalar: ScalarType,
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
    match scalar {
        ScalarType::Bool | ScalarType::U8 => fill_val!(U8, fill_value.map_or(0, |v| v as u8)),
        ScalarType::I8 => fill_val!(I8, fill_value.map_or(0, |v| v as i8)),
        ScalarType::U16 => fill_val!(U16, fill_value.map_or(0, |v| v as u16)),
        ScalarType::I16 => fill_val!(I16, fill_value.map_or(0, |v| v as i16)),
        ScalarType::U32 => fill_val!(U32, fill_value.map_or(0, |v| v as u32)),
        ScalarType::I32 => fill_val!(I32, fill_value.map_or(0, |v| v as i32)),
        ScalarType::F16 | ScalarType::F32 => {
            fill_val!(F32, fill_value.map_or(f32::NAN, |v| v as f32))
        }
        ScalarType::F64 => fill_val!(F64, fill_value.unwrap_or(f64::NAN)),
        ScalarType::U64 => fill_val!(U64, fill_value.map_or(0, |v| v as u64)),
        ScalarType::I64 => fill_val!(I64, fill_value.map_or(0, |v| v as i64)),
    }
}

/// Native-endian raw Zarr element byte representation for `fill_value` (or `0` / `NaN`).
pub(crate) fn raw_native_fill_bytes(scalar: ScalarType, fill_value: Option<f64>) -> Vec<u8> {
    match scalar {
        ScalarType::Bool | ScalarType::U8 => vec![fill_value.map_or(0, |v| v as u8)],
        ScalarType::I8 => vec![fill_value.map_or(0i8, |v| v as i8) as u8],
        ScalarType::U16 => fill_value.map_or(0, |v| v as u16).to_ne_bytes().to_vec(),
        ScalarType::I16 => fill_value.map_or(0, |v| v as i16).to_ne_bytes().to_vec(),
        ScalarType::U32 => fill_value.map_or(0, |v| v as u32).to_ne_bytes().to_vec(),
        ScalarType::I32 => fill_value.map_or(0, |v| v as i32).to_ne_bytes().to_vec(),
        ScalarType::F16 => {
            let bits = f32_to_f16_bits(fill_value.map_or(f32::NAN, |v| v as f32));
            bits.to_ne_bytes().to_vec()
        }
        ScalarType::F32 => fill_value
            .map_or(f32::NAN, |v| v as f32)
            .to_ne_bytes()
            .to_vec(),
        ScalarType::F64 => fill_value.unwrap_or(f64::NAN).to_ne_bytes().to_vec(),
        ScalarType::U64 => fill_value.map_or(0, |v| v as u64).to_ne_bytes().to_vec(),
        ScalarType::I64 => fill_value.map_or(0, |v| v as i64).to_ne_bytes().to_vec(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use zarrs::array::codec::{
        BitroundCodec, BloscCodec, BytesCodec, Bz2Codec, Crc32cCodec, FixedScaleOffsetCodec,
        GzipCodec, TransposeCodec, ZlibCodec, ZstdCodec,
    };
    use zarrs::array::{
        data_type, Array, ArrayBuilder, ArrayBytes, ArraySubset, CodecOptions, Endianness,
    };
    use zarrs::metadata_ext::codec::blosc::{
        BloscCompressionLevel, BloscCompressor, BloscShuffleMode,
    };
    use zarrs::metadata_ext::codec::bz2::Bz2CompressionLevel;
    use zarrs::metadata_ext::codec::fixedscaleoffset::{
        FixedScaleOffsetCodecConfiguration, FixedScaleOffsetCodecConfigurationNumcodecs,
    };
    use zarrs::metadata_ext::codec::transpose::TransposeOrder;
    use zarrs::metadata_ext::codec::zlib::ZlibCompressionLevel;
    use zarrs::storage::store::MemoryStore;

    #[test]
    fn zarrs_decodes_blosc_gzip_zlib_bz2_crc32c_filters_endian_and_fortran() {
        let store = Arc::new(MemoryStore::new());
        let data: Vec<f32> = (0..12).map(|i| i as f32 * 1.5 - 3.0).collect();

        // 1. Gzip + Transpose (F-order) + Big-Endian BytesCodec + CRC32C
        {
            let array = ArrayBuilder::new(vec![3, 4], vec![3, 4], data_type::float32(), f32::NAN)
                .array_to_array_codecs(vec![Arc::new(TransposeCodec::new(
                    TransposeOrder::new(&[1, 0]).unwrap(),
                ))])
                .array_to_bytes_codec(Arc::new(BytesCodec::new(Some(Endianness::Big))))
                .bytes_to_bytes_codecs(vec![
                    Arc::new(GzipCodec::new(1).unwrap()),
                    Arc::new(Crc32cCodec::new()),
                ])
                .build(store.clone(), "/gz_be_f")
                .unwrap();
            array.store_metadata().unwrap();
            array
                .store_array_subset(&ArraySubset::new_with_shape(vec![3, 4]), data.as_slice())
                .unwrap();
            let opened = Array::open(store.clone(), "/gz_be_f").unwrap();
            assert_eq!(
                ScalarType::from_zarrs(opened.data_type()).unwrap(),
                ScalarType::F32
            );
            let ab = opened
                .retrieve_chunk_if_exists_opt::<ArrayBytes<'_>>(
                    &[0, 0],
                    &CodecOptions::default().with_concurrent_target(1),
                )
                .unwrap()
                .unwrap();
            let raw = ab.into_fixed().unwrap();
            let unpacked = unpack_native_to_f64(&raw, ScalarType::F32, 12).unwrap();
            for (a, b) in data.iter().zip(unpacked.iter()) {
                assert!((f64::from(*a) - b).abs() < 1e-6);
            }
        }

        // 2. Blosc (blosclz + bitshuffle) + Bitround
        {
            let array = ArrayBuilder::new(vec![12], vec![12], data_type::float32(), f32::NAN)
                .array_to_array_codecs(vec![Arc::new(BitroundCodec::new(12))])
                .bytes_to_bytes_codecs(vec![Arc::new(
                    BloscCodec::new(
                        BloscCompressor::BloscLZ,
                        BloscCompressionLevel::try_from(1).unwrap(),
                        None,
                        BloscShuffleMode::BitShuffle,
                        Some(4),
                    )
                    .unwrap(),
                )])
                .build(store.clone(), "/blosc_bitround")
                .unwrap();
            array.store_metadata().unwrap();
            array
                .store_array_subset(&ArraySubset::new_with_shape(vec![12]), data.as_slice())
                .unwrap();
            let opened = Array::open(store.clone(), "/blosc_bitround").unwrap();
            let ab = opened
                .retrieve_chunk_if_exists_opt::<ArrayBytes<'_>>(
                    &[0],
                    &CodecOptions::default().with_concurrent_target(1),
                )
                .unwrap()
                .unwrap();
            let raw = ab.into_fixed().unwrap();
            let unpacked = unpack_native_to_f64(&raw, ScalarType::F32, 12).unwrap();
            for (a, b) in data.iter().zip(unpacked.iter()) {
                assert!((f64::from(*a) - b).abs() < 0.05);
            }
        }

        // 3. Blosc Zstd + FixedScaleOffset + Zlib + BZ2 + Zstd chain
        {
            let temps: Vec<f64> = (0..8).map(|i| 273.15 + i as f64 * 0.25).collect();
            let fso = FixedScaleOffsetCodec::new_with_configuration(
                &FixedScaleOffsetCodecConfiguration::Numcodecs(
                    FixedScaleOffsetCodecConfigurationNumcodecs {
                        offset: 273.15,
                        scale: 100.0,
                        dtype: "<f8".to_string(),
                        astype: Some("<i4".to_string()),
                    },
                ),
            )
            .unwrap();
            let array = ArrayBuilder::new(vec![8], vec![8], data_type::float64(), f64::NAN)
                .array_to_array_codecs(vec![Arc::new(fso)])
                .bytes_to_bytes_codecs(vec![
                    Arc::new(
                        BloscCodec::new(
                            BloscCompressor::Zstd,
                            BloscCompressionLevel::try_from(1).unwrap(),
                            None,
                            BloscShuffleMode::Shuffle,
                            Some(4),
                        )
                        .unwrap(),
                    ),
                    Arc::new(ZlibCodec::new(
                        ZlibCompressionLevel::try_from(1u32).unwrap(),
                    )),
                    Arc::new(Bz2Codec::new(Bz2CompressionLevel::try_from(1u32).unwrap())),
                    Arc::new(ZstdCodec::new(1, false)),
                ])
                .build(store.clone(), "/fso_chain")
                .unwrap();
            array.store_metadata().unwrap();
            array
                .store_array_subset(&ArraySubset::new_with_shape(vec![8]), temps.as_slice())
                .unwrap();
            let opened = Array::open(store, "/fso_chain").unwrap();
            let ab = opened
                .retrieve_chunk_if_exists_opt::<ArrayBytes<'_>>(
                    &[0],
                    &CodecOptions::default().with_concurrent_target(1),
                )
                .unwrap()
                .unwrap();
            let raw = ab.into_fixed().unwrap();
            let unpacked = unpack_native_to_f64(&raw, ScalarType::F64, 8).unwrap();
            for (a, b) in temps.iter().zip(unpacked.iter()) {
                assert!((a - b).abs() < 1e-2);
            }
        }

        // 4. F16 widening round-trip check
        let f16_pair = [f32_to_f16_bits(2.5), f32_to_f16_bits(-1.25)];
        let raw16: Vec<u8> = f16_pair.iter().flat_map(|b| b.to_ne_bytes()).collect();
        let dr = pack_native_elements_into_decoding_result(&raw16, ScalarType::F16, &[0, 1], None);
        match dr {
            DecodingResult::F32(v) => assert_eq!(v, vec![2.5, -1.25]),
            other => panic!("Expected F32 widened result, got {other:?}"),
        }
    }

    #[test]
    fn c_order_strides_match_row_major_layout() {
        assert_eq!(c_order_strides(&[2, 3, 4]), vec![12, 4, 1]);
    }
}
