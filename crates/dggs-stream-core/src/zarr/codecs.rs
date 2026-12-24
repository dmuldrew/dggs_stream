//! Native-endian Zarr scalar element mapping and chunk unpacking helpers on top of `zarrs`.

use tiff::decoder::DecodingResult;
use tiff::tags::SampleFormat;
use zarrs::array::data_type::{
    BoolDataType, Float16DataType, Float32DataType, Float64DataType, Int16DataType, Int32DataType,
    Int64DataType, Int8DataType, UInt16DataType, UInt32DataType, UInt64DataType, UInt8DataType,
};
use zarrs::array::DataType;

use crate::aggregator::nodata::{round_to_f16, NativeNoData, NodataCast};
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

    /// The same-width integer type with the requested signedness, for the netCDF
    /// `_Unsigned` convention. Other types are returned unchanged.
    pub(crate) fn with_signedness(self, unsigned: bool) -> Self {
        match (self, unsigned) {
            (Self::I8, true) => Self::U8,
            (Self::I16, true) => Self::U16,
            (Self::I32, true) => Self::U32,
            (Self::I64, true) => Self::U64,
            (Self::U8, false) => Self::I8,
            (Self::U16, false) => Self::I16,
            (Self::U32, false) => Self::I32,
            (Self::U64, false) => Self::I64,
            (other, _) => other,
        }
    }

    /// `value`, written for the other signedness of this integer type, as the value
    /// with the same bits: an unsigned byte's fill of `-1` is `255`.
    pub(crate) fn reinterpret(self, value: f64) -> f64 {
        let modulus = 2.0_f64.powi(8 * self.byte_width() as i32);
        match self.sample_format() {
            SampleFormat::Uint if value < 0.0 && value >= -modulus / 2.0 => value + modulus,
            SampleFormat::Int if value >= modulus / 2.0 && value < modulus => value - modulus,
            _ => value,
        }
    }

    /// `value` as a floating-point sample of this type stores it.
    pub(crate) fn round(self, value: f64) -> f64 {
        match self {
            Self::F16 => round_to_f16(value),
            _ => value,
        }
    }

    /// The value of a 64-bit integer sample with these bits, or `None` if `f64` cannot
    /// represent it exactly.
    pub(crate) fn exact_f64(self, bits: u64) -> Option<f64> {
        let value = match self {
            Self::U64 => bits as f64,
            Self::I64 => bits as i64 as f64,
            _ => return None,
        };
        let back = match self {
            Self::U64 => u64::from_nodata_f64(Some(value)),
            _ => i64::from_nodata_f64(Some(value)).map(|v| v as u64),
        };
        (back == Some(bits)).then_some(value)
    }

    /// Whether a sample of this type can equal `value`, so it can mark missing data.
    pub(crate) fn holds(self, value: f64) -> bool {
        let modulus = 2.0_f64.powi(8 * self.byte_width() as i32);
        match self.sample_format() {
            SampleFormat::Uint => value.fract() == 0.0 && value >= 0.0 && value < modulus,
            SampleFormat::Int => {
                value.fract() == 0.0 && value >= -modulus / 2.0 && value < modulus / 2.0
            }
            _ => true,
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
    pack_native_with(raw, scalar, Some(elem_offsets), target_buffer)
}

/// Unpack every native-endian element of `raw`, in order, into a [`DecodingResult`].
pub(crate) fn pack_native_contiguous_into_decoding_result(
    raw: &[u8],
    scalar: ScalarType,
    target_buffer: Option<DecodingResult>,
) -> DecodingResult {
    pack_native_with(raw, scalar, None, target_buffer)
}

fn pack_native_with(
    raw: &[u8],
    scalar: ScalarType,
    offsets: Option<&[usize]>,
    target_buffer: Option<DecodingResult>,
) -> DecodingResult {
    let n = offsets.map_or_else(|| raw.len() / scalar.byte_width(), <[usize]>::len);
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
            if let Some(offsets) = offsets {
                for &elem in offsets {
                    let off = elem * $width;
                    vec.push(($from_ne)(raw[off..off + $width].try_into().unwrap()));
                }
            } else {
                vec.extend(raw.as_chunks::<$width>().0.iter().copied().map($from_ne));
            }
            DecodingResult::$variant(vec)
        }};
    }
    match scalar {
        ScalarType::Bool => fill_typed!(U8, 1, |[v]: [u8; 1]| u8::from(v != 0)),
        ScalarType::U8 => fill_typed!(U8, 1, u8::from_ne_bytes),
        ScalarType::I8 => fill_typed!(I8, 1, i8::from_ne_bytes),
        ScalarType::U16 => fill_typed!(U16, 2, u16::from_ne_bytes),
        ScalarType::I16 => fill_typed!(I16, 2, i16::from_ne_bytes),
        ScalarType::U32 => fill_typed!(U32, 4, u32::from_ne_bytes),
        ScalarType::I32 => fill_typed!(I32, 4, i32::from_ne_bytes),
        ScalarType::F16 => fill_typed!(F32, 2, |bytes| f16_bits_to_f32(u16::from_ne_bytes(bytes))),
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

/// Missing-value markers of a variable besides its `nodata`.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct ExtraMarkers {
    pub values: Vec<f64>,
    /// Bits of 64-bit integer markers that `f64` cannot represent, such as the largest `u64`.
    pub wide: Vec<u64>,
    /// `nodata` only stands in for `wide` markers and does not itself mark missing samples.
    pub stand_in: bool,
    /// The one of the `wide` markers that absent chunks hold.
    pub wide_fill: Option<u64>,
}

impl ExtraMarkers {
    /// The largest value of a 64-bit integer type that `f64` represents.
    pub(crate) fn stand_in_value(scalar: ScalarType) -> f64 {
        match scalar {
            ScalarType::I64 => 2.0_f64.powi(63) - 1024.0,
            _ => 2.0_f64.powi(64) - 2048.0,
        }
    }

    /// Replace `wide` markers by `nodata`. A valid sample equal to a stand-in moves to a
    /// neighbor that is the same number once aggregated as `f64`.
    fn unify_wide(&self, v: &mut u64, nodata: u64) {
        if self.wide.contains(v) {
            *v = nodata;
        } else if self.stand_in && *v == nodata {
            while *v == nodata || self.wide.contains(v) {
                *v += 1;
            }
        }
    }
}

/// Replace every sample equal to one of `extra` by `nodata`, so a variable with several
/// missing-value markers reaches the kernels with one.
pub(crate) fn unify_markers(data: &mut DecodingResult, extra: &ExtraMarkers, nodata: Option<f64>) {
    fn replace<T: NodataCast + NativeNoData>(data: &mut [T], markers: &[f64], nodata: Option<f64>) {
        let Some(nodata) = T::from_nodata_f64(nodata) else {
            return;
        };
        for &marker in markers {
            let marker = T::from_nodata_f64(Some(marker));
            if marker.is_some() {
                for v in data.iter_mut().filter(|v| !v.is_valid_pixel(marker)) {
                    *v = nodata;
                }
            }
        }
    }
    if !extra.wide.is_empty() {
        match data {
            DecodingResult::U64(v) => {
                if let Some(nodata) = u64::from_nodata_f64(nodata) {
                    v.iter_mut().for_each(|v| extra.unify_wide(v, nodata));
                }
            }
            DecodingResult::I64(v) => {
                if let Some(nodata) = i64::from_nodata_f64(nodata) {
                    for v in v {
                        let mut bits = *v as u64;
                        extra.unify_wide(&mut bits, nodata as u64);
                        *v = bits as i64;
                    }
                }
            }
            _ => {}
        }
    }
    let markers = extra.values.as_slice();
    if markers.is_empty() {
        return;
    }
    match data {
        DecodingResult::U8(v) => replace(v, markers, nodata),
        DecodingResult::U16(v) => replace(v, markers, nodata),
        DecodingResult::U32(v) => replace(v, markers, nodata),
        DecodingResult::U64(v) => replace(v, markers, nodata),
        DecodingResult::I8(v) => replace(v, markers, nodata),
        DecodingResult::I16(v) => replace(v, markers, nodata),
        DecodingResult::I32(v) => replace(v, markers, nodata),
        DecodingResult::I64(v) => replace(v, markers, nodata),
        DecodingResult::F32(v) => replace(v, markers, nodata),
        DecodingResult::F64(v) => replace(v, markers, nodata),
        // `pack_native_with` widens half floats, so no reader produces them.
        DecodingResult::F16(_) => {}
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
            let bits = f32_to_f16_bits(fill_value.map_or(f32::NAN, |v| round_to_f16(v) as f32));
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
    fn wide_markers_leave_adjacent_values_valid() {
        let max = u64::MAX;
        let stand_in = ExtraMarkers::stand_in_value(ScalarType::U64);
        let extra = ExtraMarkers {
            wide: vec![max],
            stand_in: true,
            ..Default::default()
        };
        let mut data = DecodingResult::U64(vec![max, max - 1, stand_in as u64, 5]);
        unify_markers(&mut data, &extra, Some(stand_in));
        let DecodingResult::U64(got) = data else {
            panic!()
        };
        // The marker takes the stand-in; a valid sample there keeps its value as `f64`.
        assert_eq!(got, [stand_in as u64, max - 1, stand_in as u64 + 1, 5]);
        assert_eq!(got[2] as f64, stand_in);

        let min = i64::MIN + 1;
        let extra = ExtraMarkers {
            wide: vec![min as u64],
            ..Default::default()
        };
        let mut data = DecodingResult::I64(vec![min, i64::MIN, 0, 7]);
        unify_markers(&mut data, &extra, Some(0.0));
        let DecodingResult::I64(got) = data else {
            panic!()
        };
        assert_eq!(got, [0, i64::MIN, 0, 7]);
    }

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
    fn contiguous_packing_normalizes_bool_and_widens_half() {
        let result = pack_native_contiguous_into_decoding_result(
            &[0, 1, 255],
            ScalarType::Bool,
            Some(DecodingResult::U8(vec![42])),
        );
        assert!(matches!(result, DecodingResult::U8(v) if v == [0, 1, 1]));
        let raw = f32_to_f16_bits(-1.25).to_ne_bytes();
        let result = pack_native_contiguous_into_decoding_result(&raw, ScalarType::F16, None);
        assert!(matches!(result, DecodingResult::F32(v) if v == [-1.25]));
    }

    #[test]
    fn c_order_strides_match_row_major_layout() {
        assert_eq!(c_order_strides(&[2, 3, 4]), vec![12, 4, 1]);
    }
}
