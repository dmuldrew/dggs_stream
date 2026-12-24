//! Zarr v2 / v3 / Kerchunk metadata parsing, CF coordinate/CRS discovery, and CF time decoding.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use serde_json::{Map, Value};
use tiff::decoder::DecodingResult;
use zarrs::array::{
    Array as ZarrsArray, ArrayMetadata, ArrayShardedExt, ArraySubset, CodecOptions,
};
use zarrs::metadata::v2::ArrayMetadataV2;
use zarrs::metadata::FillValueMetadata;

use super::codecs::{
    fill_decoding_result, raw_native_fill_bytes, unpack_native_to_f64, ExtraMarkers, ScalarType,
};
use super::store::{decode_base64, open_zarr_store, ZarrStore, ZarrsStoreAdapter};
use crate::crs::transformer::{wrap_lon, CrsTransformer};
use crate::error::{DggsStreamError, Result};
use crate::raster::metadata::{parse_wkt_or_ascii_to_proj, BandScaling};
use crate::raster::GeoTransform;

/// Zarr container specification version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ZarrFormat {
    V2,
    V3,
}

impl ZarrFormat {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::V2 => "v2",
            Self::V3 => "v3",
        }
    }
}

/// Options controlling which variable and slice of a Zarr cube are opened.
#[derive(Debug, Clone, Default)]
pub struct ZarrOpenOptions {
    /// Target data variable name (`None` selects the single non-coordinate variable).
    pub variable: Option<String>,
    /// Override for the horizontal (longitude / x) dimension name.
    pub x_dim: Option<String>,
    /// Override for the vertical (latitude / y) dimension name.
    pub y_dim: Option<String>,
    /// Override for the time dimension name.
    pub time_dim: Option<String>,
    /// Index selections for non-(time, y, x) dimensions (e.g. `{"level": 0}`).
    pub sel: BTreeMap<String, usize>,
    /// Explicit CRS override (EPSG code or PROJ string).
    pub crs: Option<String>,
    /// Explicit NoData override (`None` keeps Zarr `fill_value` / `_FillValue`).
    pub nodata: Option<f64>,
    /// Whether to apply CF `scale_factor` / `add_offset` (default `true`).
    pub scale_offset: bool,
}

impl ZarrOpenOptions {
    pub fn new() -> Self {
        Self {
            scale_offset: true,
            ..Self::default()
        }
    }
}

/// Decoded metadata and open `zarrs` handle for one Zarr array node.
#[derive(Clone, Debug)]
pub struct ZarrArrayMeta {
    pub path: String,
    pub format: ZarrFormat,
    pub shape: Vec<usize>,
    /// Effective read chunk shape (for sharded v3 arrays, the effective subchunk shape).
    pub chunks: Vec<usize>,
    pub is_sharded: bool,
    pub scalar: ScalarType,
    /// Storage value for absent chunks.
    pub fill_value: Option<f64>,
    pub nodata: Option<f64>,
    /// Missing-value markers besides `nodata`.
    pub(crate) extra_nodata: ExtraMarkers,
    pub dims: Vec<String>,
    pub attrs: Map<String, Value>,
    pub(crate) handle: Arc<ZarrsArray<ZarrsStoreAdapter>>,
}

impl ZarrArrayMeta {
    /// Number of bytes in a full nominal decoded chunk buffer.
    pub fn chunk_raw_byte_len(&self) -> usize {
        self.chunks
            .iter()
            .copied()
            .fold(1usize, |a, b| a.saturating_mul(b))
            .saturating_mul(self.scalar.byte_width())
    }
}

/// Decoded time axis for a multi-step cube.
#[derive(Debug, Clone)]
pub struct TimeAxis {
    /// Time coordinate per step: Unix epoch microseconds if `is_utc_timestamp`, else integer ticks. Fractional numeric axes use raw_values instead.
    pub values: Option<Vec<i64>>,
    /// Whether `values` are CF-parsed UTC Unix timestamps in microseconds.
    pub is_utc_timestamp: bool,
    pub units: Option<String>,
    pub calendar: Option<String>,
    pub raw_values: Vec<f64>,
}

/// Axis index layout mapping `(dim0, dim1, ...)` into `(y, x, time, fixed extra dims)`.
#[derive(Debug, Clone)]
pub struct AxisLayout {
    pub y_axis: usize,
    pub x_axis: usize,
    pub time_axis: Option<usize>,
    pub fixed_axes: Vec<(usize, usize)>,
}

/// Summary metadata for one variable returned by [`inspect_zarr_cube`].
#[derive(Debug, Clone)]
pub struct ZarrVariableInfo {
    pub name: String,
    pub shape: Vec<usize>,
    pub chunks: Vec<usize>,
    pub dtype: String,
    pub dims: Vec<String>,
    pub units: Option<String>,
    pub long_name: Option<String>,
    pub is_coordinate: bool,
}

/// Dataset inspection summary returned by [`inspect_zarr_cube`].
#[derive(Debug, Clone)]
pub struct ZarrCubeInfo {
    pub format: ZarrFormat,
    pub variables: Vec<ZarrVariableInfo>,
    pub selected_variable: String,
    pub width: u32,
    pub height: u32,
    pub time_steps: usize,
    pub crs: String,
    pub bounds_wgs84: [f64; 4],
    pub time_units: Option<String>,
    pub is_utc_timestamp: bool,
}

/// Opened, validated Zarr cube ready for chunk reading and DGGS aggregation.
#[derive(Clone)]
pub struct ZarrCubeMetadata {
    pub store: Arc<dyn ZarrStore>,
    pub format: ZarrFormat,
    pub variable_name: String,
    pub array: ZarrArrayMeta,
    pub axes: AxisLayout,
    pub width: u32,
    pub height: u32,
    pub flip_y: bool,
    pub geotransform: GeoTransform,
    pub crs_label: String,
    pub epsg: Option<u32>,
    pub proj_string: Option<String>,
    pub nodata: Option<f64>,
    /// Missing-value markers besides `nodata`, which chunk readers replace by it.
    pub(crate) extra_nodata: ExtraMarkers,
    pub scaling: BandScaling,
    pub time: Option<TimeAxis>,
}

impl ZarrCubeMetadata {
    /// `len` samples of an absent chunk.
    pub(crate) fn absent_samples(
        &self,
        len: usize,
        target_buffer: Option<DecodingResult>,
    ) -> DecodingResult {
        let fill = self.array.fill_value.or(self.nodata);
        let mut data = fill_decoding_result(len, self.array.scalar, fill, target_buffer);
        if let Some(bits) = self.extra_nodata.wide_fill {
            match &mut data {
                DecodingResult::U64(v) => v.fill(bits),
                DecodingResult::I64(v) => v.fill(bits as i64),
                _ => {}
            }
        }
        data
    }

    /// The native-endian bytes of one sample of an absent chunk.
    pub(crate) fn absent_bytes(&self) -> Vec<u8> {
        match self.extra_nodata.wide_fill {
            Some(bits) => bits.to_ne_bytes().to_vec(),
            None => raw_native_fill_bytes(self.array.scalar, self.array.fill_value.or(self.nodata)),
        }
    }
}

struct MetadataCache {
    format: ZarrFormat,
    consolidated: HashMap<String, Value>,
    adapter: Arc<ZarrsStoreAdapter>,
    root_children: Vec<String>,
}

impl MetadataCache {
    fn open(store: Arc<dyn ZarrStore>) -> Result<Self> {
        if let Some(bytes) = store.get(".zmetadata")? {
            let doc: Value = serde_json::from_slice(&bytes).map_err(|e| {
                DggsStreamError::InvalidMetadata(format!("Invalid .zmetadata JSON: {e}"))
            })?;
            let meta_obj = doc
                .get("metadata")
                .and_then(|v| v.as_object())
                .ok_or_else(|| {
                    DggsStreamError::InvalidMetadata(".zmetadata missing 'metadata' map".into())
                })?;
            let mut consolidated = HashMap::with_capacity(meta_obj.len());
            let mut consolidated_raw = HashMap::with_capacity(meta_obj.len());
            let mut children = HashSet::new();
            for (k, v) in meta_obj {
                let norm = k.trim_matches('/').to_string();
                if let Some((first, _)) = norm.split_once('/') {
                    if !first.starts_with('.') {
                        children.insert(first.to_string());
                    }
                }
                if let Ok(raw) = serde_json::to_vec(v) {
                    consolidated_raw.insert(norm.clone(), raw);
                }
                consolidated.insert(norm, v.clone());
            }
            let mut root_children: Vec<String> = children.into_iter().collect();
            root_children.sort();
            let adapter = Arc::new(ZarrsStoreAdapter::new(store, consolidated_raw));
            return Ok(Self {
                format: ZarrFormat::V2,
                consolidated,
                adapter,
                root_children,
            });
        }

        if let Some(bytes) = store.get("zarr.json")? {
            let doc: Value = serde_json::from_slice(&bytes).map_err(|e| {
                DggsStreamError::InvalidMetadata(format!("Invalid root zarr.json: {e}"))
            })?;
            let mut consolidated = HashMap::new();
            let mut consolidated_raw = HashMap::new();
            let mut children = HashSet::new();
            consolidated.insert("zarr.json".to_string(), doc.clone());
            consolidated_raw.insert("zarr.json".to_string(), bytes);
            if let Some(cons) = doc
                .get("consolidated_metadata")
                .and_then(|c| c.get("metadata"))
                .and_then(|m| m.as_object())
            {
                for (name, val) in cons {
                    let clean = name.trim_matches('/');
                    if !clean.is_empty() {
                        if let Some((first, _)) = clean.split_once('/') {
                            children.insert(first.to_string());
                        } else {
                            children.insert(clean.to_string());
                        }
                        let meta_key = format!("{clean}/zarr.json");
                        if let Ok(raw) = serde_json::to_vec(val) {
                            consolidated_raw.insert(meta_key.clone(), raw);
                        }
                        consolidated.insert(meta_key, val.clone());
                    }
                }
            }
            for listed in store.list_children("")? {
                children.insert(listed);
            }
            let mut root_children: Vec<String> = children.into_iter().collect();
            root_children.sort();
            let adapter = Arc::new(ZarrsStoreAdapter::new(store, consolidated_raw));
            return Ok(Self {
                format: ZarrFormat::V3,
                consolidated,
                adapter,
                root_children,
            });
        }

        if let Some(zgroup_bytes) = store.get(".zgroup")? {
            let mut consolidated_raw = HashMap::new();
            consolidated_raw.insert(".zgroup".to_string(), zgroup_bytes);
            let root_children = store.list_children("")?;
            let adapter = Arc::new(ZarrsStoreAdapter::new(store, consolidated_raw));
            return Ok(Self {
                format: ZarrFormat::V2,
                consolidated: HashMap::new(),
                adapter,
                root_children,
            });
        }

        if let Some(zarray_bytes) = store.get(".zarray")? {
            let mut consolidated_raw = HashMap::new();
            consolidated_raw.insert(".zarray".to_string(), zarray_bytes);
            let root_children = store.list_children("")?;
            let adapter = Arc::new(ZarrsStoreAdapter::new(store, consolidated_raw));
            return Ok(Self {
                format: ZarrFormat::V2,
                consolidated: HashMap::new(),
                adapter,
                root_children,
            });
        }

        Err(DggsStreamError::InvalidMetadata(format!(
            "No Zarr v2 (.zmetadata/.zgroup/.zarray) or v3 (zarr.json) metadata found at '{}'",
            store.label()
        )))
    }

    fn get_json(&self, store: &dyn ZarrStore, key: &str) -> Result<Option<Value>> {
        let norm = key.trim_matches('/');
        if let Some(v) = self.consolidated.get(norm) {
            return Ok(Some(v.clone()));
        }
        let Some(bytes) = store.get(norm)? else {
            return Ok(None);
        };
        let val = serde_json::from_slice(&bytes).map_err(|e| {
            DggsStreamError::InvalidMetadata(format!("Invalid JSON at Zarr key '{norm}': {e}"))
        })?;
        Ok(Some(val))
    }

    fn read_array(&self, store: &dyn ZarrStore, path: &str) -> Result<Option<ZarrArrayMeta>> {
        let norm = path.trim_matches('/');
        let node_path = if norm.is_empty() {
            "/".to_string()
        } else {
            format!("/{norm}")
        };
        match self.format {
            ZarrFormat::V2 => {
                let zarr_key = if norm.is_empty() {
                    ".zarray".to_string()
                } else {
                    format!("{norm}/.zarray")
                };
                let Some(mut doc) = self.get_json(store, &zarr_key)? else {
                    return Ok(None);
                };
                normalize_v2_codec_defaults(&mut doc);
                let mut meta_v2: ArrayMetadataV2 = serde_json::from_value(doc).map_err(|e| {
                    DggsStreamError::InvalidMetadata(format!("Invalid Zarr v2 array '{norm}': {e}"))
                })?;
                let attrs_key = if norm.is_empty() {
                    ".zattrs".to_string()
                } else {
                    format!("{norm}/.zattrs")
                };
                if let Some(attrs) = self
                    .get_json(store, &attrs_key)?
                    .and_then(|v| v.as_object().cloned())
                {
                    meta_v2.attributes = attrs;
                }
                let arr = ZarrsArray::new_with_metadata(
                    Arc::clone(&self.adapter),
                    &node_path,
                    ArrayMetadata::V2(meta_v2),
                )
                .map_err(|e| {
                    DggsStreamError::InvalidMetadata(format!(
                        "Failed to open Zarr v2 array '{norm}': {e}"
                    ))
                })?;
                register_chunk_limit(&self.adapter, &arr);
                Ok(Some(array_meta_from_zarrs(norm, Arc::new(arr))?))
            }
            ZarrFormat::V3 => {
                let key = if norm.is_empty() {
                    "zarr.json".to_string()
                } else {
                    format!("{norm}/zarr.json")
                };
                let Some(mut doc) = self.get_json(store, &key)? else {
                    return Ok(None);
                };
                if doc.get("node_type").and_then(|v| v.as_str()) != Some("array") {
                    return Ok(None);
                }
                let omitted_fill = normalize_v3_defaults(&mut doc);
                let meta_v3: zarrs::metadata::v3::ArrayMetadataV3 = serde_json::from_value(doc)
                    .map_err(|e| {
                        DggsStreamError::InvalidMetadata(format!(
                            "Invalid Zarr v3 array '{norm}': {e}"
                        ))
                    })?;
                let arr = ZarrsArray::new_with_metadata(
                    Arc::clone(&self.adapter),
                    &node_path,
                    ArrayMetadata::V3(meta_v3),
                )
                .map_err(|e| {
                    DggsStreamError::InvalidMetadata(format!(
                        "Failed to open Zarr v3 array '{norm}': {e}"
                    ))
                })?;
                register_chunk_limit(&self.adapter, &arr);
                let mut meta = array_meta_from_zarrs(norm, Arc::new(arr))?;
                if omitted_fill {
                    meta.fill_value = None;
                }
                Ok(Some(meta))
            }
        }
    }

    fn read_group_attrs(&self, store: &dyn ZarrStore) -> Result<Map<String, Value>> {
        match self.format {
            ZarrFormat::V2 => Ok(self
                .get_json(store, ".zattrs")?
                .and_then(|v| v.as_object().cloned())
                .unwrap_or_default()),
            ZarrFormat::V3 => Ok(self
                .get_json(store, "zarr.json")?
                .and_then(|d| d.get("attributes").and_then(|a| a.as_object()).cloned())
                .unwrap_or_default()),
        }
    }
}

fn normalize_v3_defaults(doc: &mut Value) -> bool {
    let Some(obj) = doc.as_object_mut() else {
        return false;
    };
    if !obj.contains_key("codecs") {
        obj.insert("codecs".into(), Value::Array(Vec::new()));
    }
    let missing_fill = match obj.get("fill_value") {
        None => true,
        Some(v) => v.is_null(),
    };
    if missing_fill {
        let dt = obj.get("data_type").and_then(|v| v.as_str()).unwrap_or("");
        let default_fv = if dt.starts_with("float") || dt == "bfloat16" {
            Value::String("NaN".into())
        } else if dt == "bool" {
            Value::Bool(false)
        } else {
            Value::from(0)
        };
        obj.insert("fill_value".into(), default_fv);
    }
    missing_fill
}

fn fill_default_codec_level(codec: &mut Value) {
    let Some(obj) = codec.as_object_mut() else {
        return;
    };
    let id = obj.get("id").and_then(|v| v.as_str()).unwrap_or("");
    if matches!(id, "zlib" | "gzip" | "bz2" | "zstd") && !obj.contains_key("level") {
        obj.insert("level".into(), Value::from(1));
    }
}

fn normalize_v2_codec_defaults(doc: &mut Value) {
    let Some(obj) = doc.as_object_mut() else {
        return;
    };
    if let Some(comp) = obj.get_mut("compressor") {
        fill_default_codec_level(comp);
    }
    if let Some(filters) = obj.get_mut("filters").and_then(|v| v.as_array_mut()) {
        for f in filters {
            fill_default_codec_level(f);
        }
    }
}

fn parse_fill_value_json(val: Option<&Value>) -> Option<f64> {
    let v = val?;
    if v.is_null() {
        return None;
    }
    if let Some(n) = v.as_f64() {
        return Some(n);
    }
    if let Some(b) = v.as_bool() {
        return Some(if b { 1.0 } else { 0.0 });
    }
    if let Some(s) = v.as_str() {
        return match s {
            "NaN" | "nan" => Some(f64::NAN),
            "Infinity" | "inf" | "+inf" => Some(f64::INFINITY),
            "-Infinity" | "-inf" => Some(f64::NEG_INFINITY),
            other => other.parse::<f64>().ok(),
        };
    }
    None
}

/// The `_FillValue` attribute. xarray writes the one of a Zarr v3 float array as the base64
/// of a little-endian `f64`.
fn parse_fill_value_attr(val: Option<&Value>, scalar: ScalarType) -> Option<f64> {
    parse_fill_value_json(val).or_else(|| {
        if !matches!(scalar, ScalarType::F16 | ScalarType::F32 | ScalarType::F64) {
            return None;
        }
        let bytes = decode_base64(val?.as_str()?).ok()?;
        Some(f64::from_le_bytes(bytes.try_into().ok()?))
    })
}

/// The netCDF `_Unsigned` attribute, which gives the signedness of integers stored in a
/// format without unsigned types.
fn unsigned_attr(attrs: &Map<String, Value>) -> Option<bool> {
    let value = attrs.get("_Unsigned")?;
    value.as_bool().or_else(|| match value.as_str()? {
        s if s.eq_ignore_ascii_case("true") => Some(true),
        s if s.eq_ignore_ascii_case("false") => Some(false),
        _ => None,
    })
}

/// The bits of an integer missing-value attribute, which `f64` may not represent.
fn integer_bits(val: &Value) -> Option<u64> {
    val.as_u64().or_else(|| val.as_i64().map(|v| v as u64))
}

fn parse_fill_value_meta(fv: &FillValueMetadata) -> Option<f64> {
    match fv {
        FillValueMetadata::Null => None,
        FillValueMetadata::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
        FillValueMetadata::Number(n) => n.as_f64(),
        FillValueMetadata::String(s) => match s.as_str() {
            "NaN" | "nan" => Some(f64::NAN),
            "Infinity" | "inf" | "+inf" => Some(f64::INFINITY),
            "-Infinity" | "-inf" => Some(f64::NEG_INFINITY),
            other => other.parse::<f64>().ok(),
        },
        FillValueMetadata::Array(_) | FillValueMetadata::Object(_) => None,
    }
}

fn parse_dims_list(attrs: &Map<String, Value>, ndim: usize) -> Vec<String> {
    if let Some(arr) = attrs.get("_ARRAY_DIMENSIONS").and_then(|v| v.as_array()) {
        if arr.len() == ndim && arr.iter().all(|v| v.is_string()) {
            return arr
                .iter()
                .map(|v| v.as_str().unwrap_or("").to_string())
                .collect();
        }
    }
    (0..ndim).map(|i| format!("dim_{i}")).collect()
}

/// Let the store adapter bound chunk decompression by this array's decoded chunk size
/// (the outer chunk, which covers a whole shard for sharded arrays).
fn register_chunk_limit(adapter: &ZarrsStoreAdapter, arr: &ZarrsArray<ZarrsStoreAdapter>) {
    let origin = vec![0u64; arr.dimensionality()];
    let (Ok(shape), Ok(scalar)) = (
        arr.chunk_shape_usize(&origin),
        ScalarType::from_zarrs(arr.data_type()),
    ) else {
        return;
    };
    let bytes = shape
        .iter()
        .try_fold(scalar.byte_width() as u64, |acc, &d| {
            acc.checked_mul(d as u64)
        })
        .unwrap_or(u64::MAX);
    adapter.register_chunk_bytes(bytes);
}

fn array_meta_from_zarrs(
    path: &str,
    handle: Arc<ZarrsArray<ZarrsStoreAdapter>>,
) -> Result<ZarrArrayMeta> {
    let shape: Vec<usize> = handle
        .shape()
        .iter()
        .map(|&d| {
            usize::try_from(d).map_err(|_| {
                DggsStreamError::InvalidMetadata(format!(
                    "Zarr array '{path}' dimension {d} overflows usize"
                ))
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let ndim = shape.len();
    let attrs = handle.attributes().clone();
    let stored = ScalarType::from_zarrs(handle.data_type())?;
    let scalar = unsigned_attr(&attrs).map_or(stored, |u| stored.with_signedness(u));

    let (format, is_sharded, chunks) = {
        let fmt = match handle.metadata() {
            ArrayMetadata::V2(_) => ZarrFormat::V2,
            ArrayMetadata::V3(_) => ZarrFormat::V3,
        };
        let sharded = handle.is_sharded();
        let effective_sub = if sharded {
            handle
                .effective_subchunk_shape()
                .or_else(|| handle.subchunk_shape())
        } else {
            None
        };
        if let Some(sub) = effective_sub {
            let cs = sub
                .iter()
                .map(|d| {
                    usize::try_from(d.get()).map_err(|_| {
                        DggsStreamError::InvalidMetadata("subchunk overflows usize".into())
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            (fmt, true, cs)
        } else {
            let zero_idx = vec![0u64; ndim];
            let cs = handle.chunk_shape_usize(&zero_idx).map_err(|e| {
                DggsStreamError::InvalidMetadata(format!(
                    "Zarr array '{path}' invalid chunk grid: {e}"
                ))
            })?;
            (fmt, false, cs)
        }
    };

    // Preserve Zarr v2 `fill_value: null` as None (zarrs converts null -> 0.0 internally).
    let raw_fill = match handle.metadata() {
        ArrayMetadata::V2(v2) => parse_fill_value_meta(&v2.fill_value),
        ArrayMetadata::V3(v3) => parse_fill_value_meta(&v3.fill_value).or_else(|| {
            unpack_native_to_f64(handle.fill_value().as_ne_bytes(), scalar, 1)
                .ok()
                .and_then(|v| v.first().copied())
        }),
    }
    .map(|v| scalar.round(scalar.reinterpret(v)));
    // 64-bit integer fills are compared as they are stored.
    let fill_bits = |_| {
        Some(u64::from_ne_bytes(
            handle.fill_value().as_ne_bytes().try_into().ok()?,
        ))
    };
    let raw_fill_bits = raw_fill.and_then(fill_bits);
    // Samples equal to `_FillValue` or to any `missing_value` are missing. xarray keeps
    // the `_FillValue` of a v2 array in its storage fill value.
    let fill_attr = attrs.get("_FillValue");
    let fill = parse_fill_value_attr(fill_attr, scalar)
        .map(|v| (v, fill_attr.and_then(integer_bits)))
        .or(match format {
            ZarrFormat::V2 => raw_fill.map(|v| (v, raw_fill_bits)),
            ZarrFormat::V3 => None,
        });
    let missing = attrs.get("missing_value").map_or(&[][..], |v| {
        v.as_array().map_or(std::slice::from_ref(v), Vec::as_slice)
    });
    let missing = missing
        .iter()
        .filter_map(|v| Some((parse_fill_value_json(Some(v))?, integer_bits(v))));
    let mut markers: Vec<f64> = Vec::new();
    let mut extra_nodata = ExtraMarkers::default();
    for (value, bits) in fill.into_iter().chain(missing) {
        let marker = match (scalar, bits) {
            (ScalarType::U64 | ScalarType::I64, Some(bits)) => match scalar.exact_f64(bits) {
                Some(value) => value,
                None => {
                    extra_nodata.wide.push(bits);
                    continue;
                }
            },
            _ => scalar.round(scalar.reinterpret(value)),
        };
        if scalar.holds(marker) && !markers.iter().any(|m| m.total_cmp(&marker).is_eq()) {
            markers.push(marker);
        }
    }
    extra_nodata.wide_fill = raw_fill_bits.filter(|bits| extra_nodata.wide.contains(bits));
    if markers.is_empty() && !extra_nodata.wide.is_empty() {
        markers.push(ExtraMarkers::stand_in_value(scalar));
        extra_nodata.stand_in = true;
    }
    let mut markers = markers.into_iter();
    let nodata = markers.next();
    extra_nodata.values = markers.collect();
    let attr_dims = parse_dims_list(&attrs, ndim);
    let dims = match handle.dimension_names() {
        Some(names) if names.len() == ndim => names
            .iter()
            .enumerate()
            .map(|(i, opt)| opt.clone().unwrap_or_else(|| attr_dims[i].clone()))
            .collect(),
        _ => attr_dims,
    };

    Ok(ZarrArrayMeta {
        path: path.to_string(),
        format,
        shape,
        chunks,
        is_sharded,
        scalar,
        fill_value: raw_fill,
        nodata,
        extra_nodata,
        dims,
        attrs,
        handle,
    })
}

fn read_1d_f64_array(meta: &ZarrArrayMeta) -> Result<Vec<f64>> {
    if meta.shape.len() != 1 || meta.chunks.len() != 1 {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "Expected 1D coordinate array at '{}', got shape {:?}",
            meta.path, meta.shape
        )));
    }
    let len = meta.shape[0];
    if len == 0 {
        return Ok(Vec::new());
    }
    let subset = ArraySubset::new_with_shape(vec![len as u64]);
    let opts = CodecOptions::default().with_concurrent_target(1);
    let ab = meta
        .handle
        .retrieve_array_subset_opt::<zarrs::array::ArrayBytes<'_>>(&subset, &opts)
        .map_err(|e| {
            DggsStreamError::InvalidMetadata(format!(
                "Failed to read 1D coordinate array '{}': {e}",
                meta.path
            ))
        })?;
    let raw = ab.into_fixed().map_err(|_| {
        DggsStreamError::InvalidMetadata(format!(
            "Coordinate array '{}' is not fixed-length numeric data",
            meta.path
        ))
    })?;
    let mut values = unpack_native_to_f64(&raw, meta.scalar, len)?;
    // Coordinates always locate physical samples, even for raw measurement scans.
    let packing = cf_packing(meta)?;
    if !packing.is_identity() {
        for value in &mut values {
            *value = packing.apply(*value);
        }
    }
    Ok(values)
}

fn is_coordinate_name(name: &str, array: &ZarrArrayMeta) -> bool {
    array.shape.len() <= 1
        && (matches!(array.dims.first(), Some(d) if d == name)
            || array.attrs.contains_key("grid_mapping_name"))
}

fn resolve_target_variable(
    store: &dyn ZarrStore,
    cache: &MetadataCache,
    requested: Option<&str>,
) -> Result<(String, ZarrArrayMeta)> {
    if let Some(req) = requested {
        // A named scan only needs the selected array and its dependencies.
        if let Some(meta) = cache.read_array(store, req)? {
            return Ok((req.to_string(), meta));
        }
        if let Some(root) = cache.read_array(store, "")? {
            return Ok((req.to_string(), root));
        }
        return Err(DggsStreamError::InvalidParameter(format!(
            "Zarr variable '{req}' not found; available variables: {:?}",
            cache.root_children
        )));
    }

    // Discover candidates by rank without constructing sibling decoders.
    let mut names = Vec::new();
    for name in &cache.root_children {
        let key = match cache.format {
            ZarrFormat::V2 => format!("{name}/.zarray"),
            ZarrFormat::V3 => format!("{name}/zarr.json"),
        };
        if let Some(doc) = cache.get_json(store, &key)? {
            if doc
                .get("shape")
                .and_then(Value::as_array)
                .is_some_and(|shape| shape.len() >= 2)
            {
                names.push(name);
            }
        }
    }
    if let [name] = names.as_slice() {
        let meta = cache.read_array(store, name)?.ok_or_else(|| {
            DggsStreamError::InvalidMetadata(format!("Missing Zarr array '{name}'"))
        })?;
        return Ok((name.to_string(), meta));
    }
    if names.is_empty() {
        if let Some(root) = cache.read_array(store, "")? {
            return Ok(("value".into(), root));
        }
        return Err(DggsStreamError::InvalidMetadata(format!(
            "No >=2D data variable found in Zarr store '{}'; pass `variable=...` explicitly",
            store.label()
        )));
    }
    Err(DggsStreamError::InvalidParameter(format!(
        "Zarr store '{}' contains multiple data variables {names:?}; specify `variable=...`",
        store.label()
    )))
}

fn find_axis(dims: &[String], explicit: Option<&str>, aliases: &[&str]) -> Result<Option<usize>> {
    if let Some(name) = explicit {
        let idx = dims.iter().position(|d| d == name).ok_or_else(|| {
            DggsStreamError::InvalidParameter(format!(
                "Requested dimension '{name}' not found in variable dims {dims:?}"
            ))
        })?;
        return Ok(Some(idx));
    }
    for alias in aliases {
        if let Some(idx) = dims.iter().position(|d| d.eq_ignore_ascii_case(alias)) {
            return Ok(Some(idx));
        }
    }
    Ok(None)
}

fn resolve_axes(dims: &[String], shape: &[usize], opts: &ZarrOpenOptions) -> Result<AxisLayout> {
    let y_axis = find_axis(
        dims,
        opts.y_dim.as_deref(),
        &[
            "lat",
            "latitude",
            "y",
            "rlat",
            "projection_y_coordinate",
            "northing",
        ],
    )?
    .ok_or_else(|| {
        DggsStreamError::InvalidParameter(format!(
            "Could not identify y/latitude dimension among {dims:?}; pass `y_dim=...`"
        ))
    })?;
    let x_axis = find_axis(
        dims,
        opts.x_dim.as_deref(),
        &[
            "lon",
            "longitude",
            "x",
            "rlon",
            "projection_x_coordinate",
            "easting",
        ],
    )?
    .ok_or_else(|| {
        DggsStreamError::InvalidParameter(format!(
            "Could not identify x/longitude dimension among {dims:?}; pass `x_dim=...`"
        ))
    })?;
    if y_axis == x_axis {
        return Err(DggsStreamError::InvalidParameter(
            "x_dim and y_dim must refer to distinct dimensions".into(),
        ));
    }
    let time_axis = find_axis(
        dims,
        opts.time_dim.as_deref(),
        &["time", "t", "valid_time", "step", "date"],
    )?;
    if time_axis.is_some_and(|t| t == x_axis || t == y_axis) {
        return Err(DggsStreamError::InvalidParameter(
            "time_dim must differ from x_dim and y_dim".into(),
        ));
    }
    let mut fixed_axes = Vec::new();
    for (idx, dim) in dims.iter().enumerate() {
        if idx == y_axis || idx == x_axis || time_axis == Some(idx) {
            continue;
        }
        if let Some(&sel_idx) = opts.sel.get(dim) {
            if sel_idx >= shape[idx] {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "sel['{dim}'] = {sel_idx} out of bounds for axis length {}",
                    shape[idx]
                )));
            }
            fixed_axes.push((idx, sel_idx));
        } else if shape[idx] == 1 {
            fixed_axes.push((idx, 0));
        } else {
            return Err(DggsStreamError::InvalidParameter(format!(
                "Variable has extra dimension '{dim}' of length {}; select an index via sel={{'{dim}': 0}}",
                shape[idx]
            )));
        }
    }
    for dim in opts.sel.keys() {
        if !fixed_axes.iter().any(|&(i, _)| &dims[i] == dim) {
            return Err(DggsStreamError::InvalidParameter(format!(
                "sel key '{dim}' must name an extra dimension"
            )));
        }
    }
    Ok(AxisLayout {
        y_axis,
        x_axis,
        time_axis,
        fixed_axes,
    })
}

fn check_uniform_spacing(coords: &[f64], axis_name: &str) -> Result<f64> {
    if coords.len() < 2 {
        return Err(DggsStreamError::InvalidParameter(format!(
            "Zarr coordinate axis '{axis_name}' needs at least 2 points, got {}",
            coords.len()
        )));
    }
    if coords.iter().any(|v| !v.is_finite()) {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "Zarr coordinate axis '{axis_name}' contains non-finite values"
        )));
    }
    let d0 = coords[1] - coords[0];
    if d0 == 0.0 {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "Zarr coordinate axis '{axis_name}' has duplicate coordinates"
        )));
    }
    let total = coords[coords.len() - 1] - coords[0];
    let step = total / (coords.len() - 1) as f64;
    let tol = 1e-4 * step.abs().max(1e-12);
    for w in coords.windows(2) {
        let d = w[1] - w[0];
        if (d - step).abs() > tol || d * step <= 0.0 {
            return Err(DggsStreamError::InvalidParameter(format!(
                "Zarr coordinate axis '{axis_name}' is not uniformly spaced (step {d} vs mean {step})"
            )));
        }
    }
    Ok(step)
}

fn attr_f64(attrs: &Map<String, Value>, key: &str) -> Option<f64> {
    attrs.get(key).and_then(|v| {
        v.as_f64().or_else(|| {
            v.as_array()
                .and_then(|a| a.first())
                .and_then(|x| x.as_f64())
        })
    })
}

fn cf_packing(array: &ZarrArrayMeta) -> Result<BandScaling> {
    let number = |key, default| {
        if !array.attrs.contains_key(key) {
            return Ok(default);
        }
        attr_f64(&array.attrs, key)
            .filter(|v| v.is_finite())
            .ok_or_else(|| {
                DggsStreamError::InvalidMetadata(format!("Invalid {key} on '{}'", array.path))
            })
    };
    let scale = number("scale_factor", 1.0)?;
    let offset = number("add_offset", 0.0)?;
    if scale == 0.0 {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "Zero scale_factor on '{}'",
            array.path
        )));
    }
    Ok(BandScaling { scale, offset })
}

fn attr_f64_pair(attrs: &Map<String, Value>, key: &str) -> Option<(f64, f64)> {
    let v = attrs.get(key)?;
    if let Some(arr) = v.as_array() {
        let a = arr.first()?.as_f64()?;
        let b = arr.get(1).and_then(|x| x.as_f64()).unwrap_or(a);
        return Some((a, b));
    }
    v.as_f64().map(|a| (a, a))
}

// The CF geographic transforms operate on Greenwich-relative degrees. Only
// fall back from geographic WKT2 when no extra datum or unit conversion is needed.
// Projected CRSs still require a supported WKT parser or an explicit override.
fn supports_geographic_fallback(attrs: &Map<String, Value>, wkt: &str) -> bool {
    let name = attrs.get("grid_mapping_name").and_then(Value::as_str);
    if !matches!(
        name,
        Some("rotated_latitude_longitude" | "latitude_longitude")
    ) {
        return false;
    }
    let wkt: String = wkt
        .to_ascii_uppercase()
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect();
    if !wkt.starts_with("GEOGCRS[")
        || !wkt.ends_with(']')
        || wkt.contains("TOWGS84[")
        || wkt.contains("DYNAMIC[")
    {
        return false;
    }
    let is_wgs84 = |name: &str| {
        matches!(
            name.to_ascii_uppercase().replace([' ', '_'], "").as_str(),
            "WGS84" | "WGS1984" | "WORLDGEODETICSYSTEM1984" | "WORLDGEODETICSYSTEM1984ENSEMBLE"
        )
    };
    for token in ["DATUM[", "ENSEMBLE["] {
        for tail in wkt.split(token).skip(1) {
            if !tail.split('"').nth(1).is_some_and(is_wgs84) {
                return false;
            }
        }
    }
    if attrs
        .get("horizontal_datum_name")
        .is_some_and(|v| !v.as_str().is_some_and(is_wgs84))
    {
        return false;
    }
    for (key, expected) in [
        ("longitude_of_prime_meridian", 0.),
        ("semi_major_axis", 6378137.),
        ("semi_minor_axis", 6356752.314245179),
        ("inverse_flattening", 298.257223563),
    ] {
        if attrs.contains_key(key)
            && !attr_f64(attrs, key).is_some_and(|v| (v - expected).abs() <= 1e-10 * expected.abs())
        {
            return false;
        }
    }
    for tail in wkt.split("ELLIPSOID[").skip(1) {
        let mut parts = tail.split([',', ']']).skip(1);
        if parts.next().and_then(|v| v.parse::<f64>().ok()) != Some(6378137.)
            || parts.next().and_then(|v| v.parse::<f64>().ok()) != Some(298.257223563)
        {
            return false;
        }
    }
    for (token, expected) in [("PRIMEM[", 0.), ("ANGLEUNIT[", std::f64::consts::PI / 180.)] {
        for tail in wkt.split(token).skip(1) {
            let value = tail
                .split([',', ']'])
                .nth(1)
                .and_then(|v| v.parse::<f64>().ok());
            if !value.is_some_and(|v| (v - expected).abs() < 1e-12) {
                return false;
            }
        }
    }
    !attrs.contains_key("earth_radius")
        && (!attrs.contains_key("north_pole_grid_longitude")
            || attr_f64(attrs, "north_pole_grid_longitude").is_some())
}

/// Meters per unit of a projected coordinate's `units` attribute, such as `km` or `1000 m`.
/// `None` for angles, unknown units and a missing attribute.
fn length_unit_m(attrs: &Map<String, Value>) -> Result<Option<f64>> {
    let Some(units) = attrs.get("units").and_then(Value::as_str) else {
        return Ok(None);
    };
    let units = units.trim();
    let (count, name) = match units.split_once(char::is_whitespace) {
        Some((count, name)) if count.parse::<f64>().is_ok() => {
            (count.parse::<f64>().unwrap_or(1.0), name.trim())
        }
        _ => (1.0, units),
    };
    let meters = match name.to_ascii_lowercase().replace([' ', '-'], "_").as_str() {
        "m" | "metre" | "metres" | "meter" | "meters" => 1.0,
        "km" | "kilometre" | "kilometres" | "kilometer" | "kilometers" => 1000.0,
        "ft" | "foot" | "feet" | "international_foot" | "international_feet" => 0.3048,
        "us_ft" | "us_survey_foot" | "us_survey_feet" => 1200.0 / 3937.0,
        _ => return Ok(None),
    };
    if !(count.is_finite() && count > 0.0) {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "Invalid projected coordinate units '{units}'"
        )));
    }
    Ok(Some(count * meters))
}

/// Meters per coordinate unit of a CRS: meters unless its PROJ string says otherwise.
/// `None` for a unit this reader does not know.
fn crs_unit_m(crs: &str) -> Option<f64> {
    let value = |key: &str| crs.split_whitespace().find_map(|t| t.strip_prefix(key));
    if let Some(factor) = value("+to_meter=") {
        return factor
            .parse()
            .ok()
            .filter(|f: &f64| f.is_finite() && *f > 0.0);
    }
    match value("+units=") {
        None | Some("m") => Some(1.0),
        Some("km") => Some(1000.0),
        Some("ft") => Some(0.3048),
        Some("us-ft") => Some(1200.0 / 3937.0),
        Some(_) => None,
    }
}

/// The PROJ datum or ellipsoid of a CF grid mapping: WGS84 when it names none. Weather
/// models often use a sphere (`earth_radius`), whose latitudes are taken as they are.
fn cf_ellipsoid(gm_attrs: &Map<String, Value>) -> Result<String> {
    let number = |key: &str| {
        if !gm_attrs.contains_key(key) {
            return Ok(None);
        }
        attr_f64(gm_attrs, key)
            .filter(|v| v.is_finite() && *v >= 0.0)
            .map(Some)
            .ok_or_else(|| {
                DggsStreamError::InvalidMetadata(format!("Invalid CF grid mapping {key}"))
            })
    };
    let radius = number("earth_radius")?;
    let major = number("semi_major_axis")?;
    let minor = number("semi_minor_axis")?;
    let inverse = number("inverse_flattening")?;
    if [radius, major, minor].contains(&Some(0.0)) {
        return Err(DggsStreamError::InvalidMetadata(
            "CF grid mapping has an ellipsoid axis of zero length".into(),
        ));
    }
    let a = match (major, radius) {
        (Some(a), _) | (None, Some(a)) => a,
        (None, None) if minor.is_none() && inverse.is_none() => {
            return Ok("+datum=WGS84".to_string())
        }
        (None, None) => 6_378_137.0,
    };
    // Zero inverse flattening means a sphere.
    let rf = match (inverse, minor) {
        (Some(rf), _) => rf,
        (None, Some(b)) if b != a => a / (a - b),
        _ => 0.0,
    };
    Ok(if rf == 0.0 {
        format!("+R={a}")
    } else if (a - 6_378_137.0).abs() < 1e-3 && (rf - 298.257_223_563).abs() < 1e-6 {
        "+datum=WGS84".to_string()
    } else if (a - 6_378_137.0).abs() < 1e-3 && (rf - 298.257_222_101).abs() < 1e-6 {
        "+ellps=GRS80".to_string()
    } else {
        format!("+a={a} +rf={rf}")
    })
}

/// The CRS of a CF grid mapping. `units` are the meters per unit of the x and y
/// coordinates, in which CF gives the false easting and northing.
fn crs_from_cf_grid_mapping(
    gm_attrs: &Map<String, Value>,
    units: (f64, f64),
) -> Result<Option<String>> {
    if let Some(code) = gm_attrs.get("epsg_code").and_then(|v| v.as_u64()) {
        return Ok(Some(format!("EPSG:{code}")));
    }
    if let Some(p4) = gm_attrs.get("proj4_params").and_then(|v| v.as_str()) {
        return Ok(Some(p4.to_string()));
    }
    if let Some(wkt) = gm_attrs
        .get("crs_wkt")
        .or_else(|| gm_attrs.get("spatial_ref"))
        .and_then(|v| v.as_str())
    {
        if let Some(parsed) = parse_wkt_or_ascii_to_proj(wkt) {
            return Ok(Some(parsed));
        }
        if !supports_geographic_fallback(gm_attrs, wkt) {
            return Err(DggsStreamError::CrsError(format!(
                "Cannot represent CF crs_wkt/spatial_ref: '{wkt}'; pass explicit crs"
            )));
        }
    }
    let Some(name) = gm_attrs.get("grid_mapping_name").and_then(|v| v.as_str()) else {
        return Ok(None);
    };
    // Read only where a projection needs it.
    let ellipsoid = || cf_ellipsoid(gm_attrs);
    let x_0 = attr_f64(gm_attrs, "false_easting").unwrap_or(0.0) * units.0;
    let y_0 = attr_f64(gm_attrs, "false_northing").unwrap_or(0.0) * units.1;
    let crs = match name {
        "latitude_longitude" => "EPSG:4326".to_string(),
        "rotated_latitude_longitude" => {
            let np_lat = attr_f64(gm_attrs, "grid_north_pole_latitude").ok_or_else(|| {
                DggsStreamError::InvalidMetadata(
                    "CF rotated_latitude_longitude missing grid_north_pole_latitude".into(),
                )
            })?;
            let np_lon = attr_f64(gm_attrs, "grid_north_pole_longitude").ok_or_else(|| {
                DggsStreamError::InvalidMetadata(
                    "CF rotated_latitude_longitude missing grid_north_pole_longitude".into(),
                )
            })?;
            let o_lon_p = attr_f64(gm_attrs, "north_pole_grid_longitude").unwrap_or(0.0);
            let lon_0 = wrap_lon(np_lon + 180.0);
            format!(
                "+proj=ob_tran +o_proj=longlat +o_lat_p={np_lat} +o_lon_p={o_lon_p} +lon_0={lon_0} +no_defs"
            )
        }
        "albers_conical_equal_area" => {
            let (sp1, sp2) = attr_f64_pair(gm_attrs, "standard_parallel").unwrap_or((29.5, 45.5));
            let lat_0 = attr_f64(gm_attrs, "latitude_of_projection_origin").unwrap_or(0.0);
            let lon_0 = attr_f64(gm_attrs, "longitude_of_central_meridian").unwrap_or(0.0);
            format!(
                "+proj=aea +lat_0={lat_0} +lon_0={lon_0} +lat_1={sp1} +lat_2={sp2} +x_0={x_0} +y_0={y_0} {} +units=m +no_defs",
                ellipsoid()?
            )
        }
        "lambert_conformal_conic" => {
            let (sp1, sp2) = attr_f64_pair(gm_attrs, "standard_parallel").unwrap_or((33.0, 45.0));
            let lat_0 = attr_f64(gm_attrs, "latitude_of_projection_origin").unwrap_or(0.0);
            let lon_0 = attr_f64(gm_attrs, "longitude_of_central_meridian").unwrap_or(0.0);
            format!(
                "+proj=lcc +lat_0={lat_0} +lon_0={lon_0} +lat_1={sp1} +lat_2={sp2} +x_0={x_0} +y_0={y_0} {} +units=m +no_defs",
                ellipsoid()?
            )
        }
        "polar_stereographic" => {
            let lat_0 = attr_f64(gm_attrs, "latitude_of_projection_origin").unwrap_or(90.0);
            let lon_0 = attr_f64(gm_attrs, "straight_vertical_longitude_from_pole").unwrap_or(0.0);
            let lat_ts = attr_f64(gm_attrs, "standard_parallel").unwrap_or(lat_0);
            let k = attr_f64(gm_attrs, "scale_factor_at_projection_origin").unwrap_or(1.0);
            format!(
                "+proj=stere +lat_0={lat_0} +lat_ts={lat_ts} +lon_0={lon_0} +k={k} +x_0={x_0} +y_0={y_0} {} +units=m +no_defs",
                ellipsoid()?
            )
        }
        "mercator" => {
            let lon_0 = attr_f64(gm_attrs, "longitude_of_projection_origin").unwrap_or(0.0);
            // PROJ ignores `+k` beside `+lat_ts`.
            let scale = match attr_f64(gm_attrs, "standard_parallel") {
                Some(lat_ts) => format!("+lat_ts={lat_ts}"),
                None => {
                    let k = attr_f64(gm_attrs, "scale_factor_at_projection_origin").unwrap_or(1.0);
                    format!("+k={k}")
                }
            };
            format!(
                "+proj=merc +lon_0={lon_0} {scale} +x_0={x_0} +y_0={y_0} {} +units=m +no_defs",
                ellipsoid()?
            )
        }
        "transverse_mercator" => {
            let lat_0 = attr_f64(gm_attrs, "latitude_of_projection_origin").unwrap_or(0.0);
            let lon_0 = attr_f64(gm_attrs, "longitude_of_central_meridian").unwrap_or(0.0);
            let k = attr_f64(gm_attrs, "scale_factor_at_central_meridian").unwrap_or(1.0);
            format!(
                "+proj=tmerc +lat_0={lat_0} +lon_0={lon_0} +k={k} +x_0={x_0} +y_0={y_0} {} +units=m +no_defs",
                ellipsoid()?
            )
        }
        other => {
            return Err(DggsStreamError::InvalidParameter(format!(
                "Unsupported CF grid_mapping_name '{other}'; pass explicit `crs=...`"
            )))
        }
    };
    Ok(Some(crs))
}

/// Convert civil `(year, month 1..=12, day 1..=31)` to days since `1970-01-01`
/// (Howard Hinnant's proleptic Gregorian algorithm).
#[inline]
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = y - i64::from(m <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * (m as i64 + if m > 2 { -3 } else { 9 }) + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Days from `1970-01-01` to a date of the Julian calendar.
fn days_from_julian(y: i64, m: u32, d: u32) -> i64 {
    // Count years from March, so a leap day ends its year.
    let y = y - i64::from(m <= 2);
    let doy = (153 * (m as i64 + if m > 2 { -3 } else { 9 }) + 2) / 5 + d as i64 - 1;
    y * 365 + y.div_euclid(4) + doy - 719_470
}

/// Parse CF time units. In the `mixed` (`standard`) calendar, dates before 1582-10-15 are
/// Julian; otherwise every date is Gregorian.
fn parse_cf_time_units(units: &str, mixed: bool) -> Option<(i128, i128)> {
    // Returns (unit_microseconds, epoch_offset_microseconds).
    let lower = units.trim().to_ascii_lowercase();
    let (unit_str, since_rest) = lower.split_once(" since ")?;
    let unit_us: i128 = match unit_str.trim() {
        "microsecond" | "microseconds" | "us" | "usec" => 1,
        "millisecond" | "milliseconds" | "ms" | "msec" => 1_000,
        "second" | "seconds" | "sec" | "secs" | "s" => 1_000_000,
        "minute" | "minutes" | "min" | "mins" => 60 * 1_000_000,
        "hour" | "hours" | "hr" | "hrs" | "h" => 3_600 * 1_000_000,
        "day" | "days" | "d" => 86_400 * 1_000_000,
        _ => return None,
    };

    let s = since_rest.trim().trim_end_matches(['z', 'Z']);
    // CF reference times use local time plus a signed offset from UTC.
    let (s, offset_minutes) = if let Some(pos) = s
        .rfind(['+', '-'])
        .filter(|&p| s[..p].matches('-').count() == 2)
    {
        let zone = s[pos + 1..].trim();
        let (hours, minutes) = if let Some(pair) = zone.split_once(':') {
            pair
        } else if zone.len() > 2 {
            zone.split_at_checked(zone.len() - 2)?
        } else {
            (zone, "0")
        };
        let h: i64 = hours.parse().ok()?;
        let m: i64 = minutes.parse().ok()?;
        if !(0..24).contains(&h) || !(0..60).contains(&m) {
            return None;
        }
        let sign = if s.as_bytes()[pos] == b'-' { -1 } else { 1 };
        (s[..pos].trim(), sign * (60 * h + m))
    } else {
        (s, 0)
    };
    let (date_str, time_str) = match s.find(['T', 't', ' ']) {
        Some(pos) => (&s[..pos], s[pos + 1..].trim()),
        None => (s, "00:00:00"),
    };
    let mut dparts = date_str.split('-');
    let year: i64 = dparts.next()?.parse().ok()?;
    let month: u32 = dparts.next()?.parse().ok()?;
    let day: u32 = dparts.next()?.parse().ok()?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }

    let mut tparts = time_str.split(':');
    let hh: i64 = tparts.next().unwrap_or("0").parse().ok()?;
    let mm: i64 = tparts.next().unwrap_or("0").parse().ok()?;
    let sec_raw = tparts.next().unwrap_or("0");
    let (ss_str, frac_str) = sec_raw.split_once('.').unwrap_or((sec_raw, ""));
    let ss: i64 = ss_str.parse().ok()?;
    let mut frac_us: i128 = 0;
    if !frac_str.is_empty() {
        let mut mul = 100_000i128;
        for b in frac_str.bytes().take(6) {
            if !b.is_ascii_digit() {
                return None;
            }
            frac_us += i128::from(b - b'0') * mul;
            mul /= 10;
        }
    }

    let julian = mixed && (year, month, day) < (1582, 10, 15);
    if julian && (year, month, day) > (1582, 10, 4) {
        return None; // The ten days the reform skipped.
    }
    let leap = year % 4 == 0 && (julian || year % 100 != 0 || year % 400 == 0);
    let last_day = match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    };
    if day > last_day
        || !(0..24).contains(&hh)
        || !(0..60).contains(&mm)
        || !(0..60).contains(&ss)
        || tparts.next().is_some()
        || dparts.next().is_some()
        || year > 999999
    {
        return None;
    }
    let days = if julian {
        days_from_julian(year, month, day)
    } else {
        days_from_civil(year, month, day)
    } as i128;
    let total_secs = days * 86_400
        + i128::from(hh) * 3_600
        + i128::from(mm - offset_minutes) * 60
        + i128::from(ss);
    Some((unit_us, total_secs * 1_000_000 + frac_us))
}

fn build_time_axis(
    store: &dyn ZarrStore,
    cache: &MetadataCache,
    time_name: &str,
    expected_len: usize,
) -> Result<TimeAxis> {
    let Some(t_meta) = cache.read_array(store, time_name)? else {
        return Ok(TimeAxis {
            values: Some((0..expected_len as i64).collect()),
            is_utc_timestamp: false,
            units: None,
            calendar: None,
            raw_values: (0..expected_len).map(|i| i as f64).collect(),
        });
    };
    let raw_values = read_1d_f64_array(&t_meta)?;
    if raw_values.len() != expected_len {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "Time coordinate '{time_name}' length {} != axis length {expected_len}",
            raw_values.len()
        )));
    }
    let units = t_meta
        .attrs
        .get("units")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let calendar = t_meta
        .attrs
        .get("calendar")
        .and_then(|v| v.as_str())
        .map(str::to_string);

    // Whether the calendar is the mixed Julian/Gregorian one; `None` for calendars whose
    // dates are not UTC timestamps.
    let mixed = match calendar.as_deref().map(str::to_ascii_lowercase).as_deref() {
        None | Some("standard") | Some("gregorian") => Some(true),
        Some("proleptic_gregorian") => Some(false),
        Some(_) => None,
    };
    if let Some(mixed) = mixed {
        if let Some((unit_us, epoch_us)) =
            units.as_deref().and_then(|u| parse_cf_time_units(u, mixed))
        {
            let mut values = Vec::with_capacity(raw_values.len());
            let mut ok = true;
            for &rv in &raw_values {
                if !rv.is_finite() {
                    ok = false;
                    break;
                }
                let us = (rv * (unit_us as f64)).round() as i128 + epoch_us;
                if let Ok(v) = i64::try_from(us) {
                    values.push(v);
                } else {
                    ok = false;
                    break;
                }
            }
            if ok {
                return Ok(TimeAxis {
                    values: Some(values),
                    is_utc_timestamp: true,
                    units,
                    calendar,
                    raw_values,
                });
            }
        }
    }

    let values = raw_values
        .iter()
        .map(|&v| {
            (v.fract() == 0.0 && v >= i64::MIN as f64 && v < -(i64::MIN as f64)).then_some(v as i64)
        })
        .collect();
    Ok(TimeAxis {
        values,
        is_utc_timestamp: false,
        units,
        calendar,
        raw_values,
    })
}

/// Inspect a Zarr directory, remote URL, or Kerchunk v1 JSON file without decoding data chunks.
pub fn inspect_zarr_cube(
    path_or_url: &str,
    opts: &ZarrOpenOptions,
) -> Result<(ZarrCubeMetadata, ZarrCubeInfo)> {
    let store = open_zarr_store(path_or_url)?;
    let cache = MetadataCache::open(Arc::clone(&store))?;
    let cube = ZarrCubeMetadata::open_with_cache(store, &cache, opts)?;
    let store_ref = cube.store.as_ref();
    let mut variables = Vec::new();
    for name in &cache.root_children {
        // The selected array and all required coordinates were validated above.
        // Report readable arrays without making unrelated codecs mandatory.
        let arr = if name == &cube.variable_name {
            cube.array.clone()
        } else {
            match cache.read_array(store_ref, name) {
                Ok(Some(arr)) => arr,
                Ok(None)
                | Err(DggsStreamError::InvalidMetadata(_) | DggsStreamError::InvalidParameter(_)) => {
                    continue
                }
                Err(err) => return Err(err),
            }
        };
        variables.push(ZarrVariableInfo {
            name: name.clone(),
            shape: arr.shape.clone(),
            chunks: arr.chunks.clone(),
            dtype: format!("{:?}", arr.scalar),
            dims: arr.dims.clone(),
            units: arr
                .attrs
                .get("units")
                .and_then(|v| v.as_str())
                .map(str::to_string),
            long_name: arr
                .attrs
                .get("long_name")
                .and_then(|v| v.as_str())
                .map(str::to_string),
            is_coordinate: is_coordinate_name(name, &arr),
        });
    }
    let transformer = CrsTransformer::from_crs_or_epsg(cube.epsg, cube.proj_string.as_deref())?;
    let bounds_wgs84 = transformer.transform_rect_bounds(
        &cube.geotransform,
        0.0,
        0.0,
        f64::from(cube.width),
        f64::from(cube.height),
    );
    let info = ZarrCubeInfo {
        format: cube.format,
        variables,
        selected_variable: cube.variable_name.clone(),
        width: cube.width,
        height: cube.height,
        time_steps: cube.time.as_ref().map_or(0, |t| t.raw_values.len()),
        crs: cube.crs_label.clone(),
        bounds_wgs84,
        time_units: cube.time.as_ref().and_then(|t| t.units.clone()),
        is_utc_timestamp: cube.time.as_ref().is_some_and(|t| t.is_utc_timestamp),
    };
    Ok((cube, info))
}

impl ZarrCubeMetadata {
    /// Open and validate a Zarr v2 / v3 / Kerchunk v1 cube from `path_or_url`.
    pub fn open(path_or_url: &str, opts: &ZarrOpenOptions) -> Result<Self> {
        let store = open_zarr_store(path_or_url)?;
        Self::open_store(store, opts)
    }

    /// Open and validate a Zarr cube from an already opened [`ZarrStore`].
    pub fn open_store(store: Arc<dyn ZarrStore>, opts: &ZarrOpenOptions) -> Result<Self> {
        let cache = MetadataCache::open(Arc::clone(&store))?;
        Self::open_with_cache(store, &cache, opts)
    }

    fn open_with_cache(
        store: Arc<dyn ZarrStore>,
        cache: &MetadataCache,
        opts: &ZarrOpenOptions,
    ) -> Result<Self> {
        let root_attrs = cache.read_group_attrs(store.as_ref())?;
        let (variable_name, array) =
            resolve_target_variable(store.as_ref(), cache, opts.variable.as_deref())?;
        let axes = resolve_axes(&array.dims, &array.shape, opts)?;

        let height_usize = array.shape[axes.y_axis];
        let width_usize = array.shape[axes.x_axis];
        let height = u32::try_from(height_usize).map_err(|_| {
            DggsStreamError::InvalidMetadata(format!("Zarr y length {height_usize} exceeds u32"))
        })?;
        let width = u32::try_from(width_usize).map_err(|_| {
            DggsStreamError::InvalidMetadata(format!("Zarr x length {width_usize} exceeds u32"))
        })?;

        let y_name = &array.dims[axes.y_axis];
        let x_name = &array.dims[axes.x_axis];
        let y_meta = cache.read_array(store.as_ref(), y_name)?.ok_or_else(|| {
            DggsStreamError::InvalidMetadata(format!(
                "Missing coordinate array '{y_name}' for variable '{variable_name}'"
            ))
        })?;
        let x_meta = cache.read_array(store.as_ref(), x_name)?.ok_or_else(|| {
            DggsStreamError::InvalidMetadata(format!(
                "Missing coordinate array '{x_name}' for variable '{variable_name}'"
            ))
        })?;

        let y_coords = read_1d_f64_array(&y_meta)?;
        let x_coords = read_1d_f64_array(&x_meta)?;
        if y_coords.len() != height_usize {
            return Err(DggsStreamError::InvalidMetadata(format!(
                "Coordinate '{y_name}' length {} != variable axis length {height_usize}",
                y_coords.len()
            )));
        }
        if x_coords.len() != width_usize {
            return Err(DggsStreamError::InvalidMetadata(format!(
                "Coordinate '{x_name}' length {} != variable axis length {width_usize}",
                x_coords.len()
            )));
        }

        let dy = check_uniform_spacing(&y_coords, y_name)?;
        let dx = check_uniform_spacing(&x_coords, x_name)?;
        if dx <= 0.0 {
            return Err(DggsStreamError::InvalidParameter(format!(
                "Zarr x coordinate '{x_name}' must increase west-to-east (step={dx})"
            )));
        }
        let flip_y = dy > 0.0;
        let y_north = if flip_y {
            *y_coords.last().unwrap()
        } else {
            y_coords[0]
        };
        let abs_dy = dy.abs();

        // Determine CRS: explicit override -> grid_mapping variable -> group/var crs -> WGS84 default for geographic axes.
        let x_unit = length_unit_m(&x_meta.attrs)?;
        let y_unit = length_unit_m(&y_meta.attrs)?;
        let units = (x_unit.unwrap_or(1.0), y_unit.unwrap_or(1.0));
        let mut crs_str = opts.crs.clone();
        if crs_str.is_none() {
            if let Some(gm_name) = array
                .attrs
                .get("grid_mapping")
                .or_else(|| root_attrs.get("grid_mapping"))
                .and_then(|v| v.as_str())
            {
                if let Some(gm_arr) = cache.read_array(store.as_ref(), gm_name)? {
                    crs_str = crs_from_cf_grid_mapping(&gm_arr.attrs, units)?;
                } else if let Some(gm_zattrs) =
                    cache.get_json(store.as_ref(), &format!("{gm_name}/.zattrs"))?
                {
                    if let Some(obj) = gm_zattrs.as_object() {
                        crs_str = crs_from_cf_grid_mapping(obj, units)?;
                    }
                } else if let Some(gm_v3) =
                    cache.get_json(store.as_ref(), &format!("{gm_name}/zarr.json"))?
                {
                    if let Some(obj) = gm_v3.get("attributes").and_then(|a| a.as_object()) {
                        crs_str = crs_from_cf_grid_mapping(obj, units)?;
                    }
                }
            }
        }
        if crs_str.is_none() {
            let y_units = y_meta
                .attrs
                .get("units")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_ascii_lowercase();
            let x_units = x_meta
                .attrs
                .get("units")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_ascii_lowercase();
            let looks_geographic = y_units.contains("degree")
                || x_units.contains("degree")
                || matches!(y_name.to_ascii_lowercase().as_str(), "lat" | "latitude")
                    && matches!(x_name.to_ascii_lowercase().as_str(), "lon" | "longitude");
            if looks_geographic {
                crs_str = Some("EPSG:4326".to_string());
            }
        }
        let crs_label = crs_str.ok_or_else(|| {
            DggsStreamError::CrsNotDetected(format!(
                "Could not infer CRS for Zarr variable '{variable_name}'; pass `crs=...`"
            ))
        })?;
        // Coordinates may be stored in another length unit than the CRS's, such as km.
        let crs_unit = crs_unit_m(&crs_label);
        let to_crs = |unit: Option<f64>| unit.zip(crs_unit).map_or(1.0, |(u, crs)| u / crs);
        let (sx, sy) = (to_crs(x_unit), to_crs(y_unit));
        let geotransform = GeoTransform {
            c0: (x_coords[0] - 0.5 * dx) * sx,
            a: dx * sx,
            b: 0.0,
            f0: (y_north + 0.5 * abs_dy) * sy,
            d: 0.0,
            e: -abs_dy * sy,
        };
        // Validate CRS immediately so invalid proj/epsg strings fail at open time.
        let _ = CrsTransformer::from_crs_or_epsg(None, Some(&crs_label))?;
        let epsg = crate::crs::transformer::parse_epsg_code(&crs_label);
        let proj_string = if epsg.is_some() {
            None
        } else {
            Some(crs_label.clone())
        };

        let (nodata, extra_nodata) = match opts.nodata {
            Some(nodata) => (Some(array.scalar.round(nodata)), ExtraMarkers::default()),
            None => (array.nodata, array.extra_nodata.clone()),
        };
        let scaling = if opts.scale_offset {
            cf_packing(&array)?
        } else {
            BandScaling::IDENTITY
        };

        let time = match axes.time_axis {
            Some(t_idx) => {
                let t_name = &array.dims[t_idx];
                Some(build_time_axis(
                    store.as_ref(),
                    cache,
                    t_name,
                    array.shape[t_idx],
                )?)
            }
            None => None,
        };

        Ok(Self {
            store,
            format: cache.format,
            variable_name,
            array,
            axes,
            width,
            height,
            flip_y,
            geotransform,
            crs_label,
            epsg,
            proj_string,
            nodata,
            extra_nodata,
            scaling,
            time,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    fn write_f64_raw_chunk(path: &std::path::Path, vals: &[f64]) {
        let bytes: Vec<u8> = vals.iter().flat_map(|v| v.to_le_bytes()).collect();
        fs::write(path, bytes).unwrap();
    }

    #[test]
    fn validates_axes_and_selections() {
        let dims = ["time", "lat", "lon", "height"].map(String::from);
        let mut opts = ZarrOpenOptions::new();
        let shape = [3, 2, 2, 1];
        opts.time_dim = Some("lon".into());
        assert!(resolve_axes(&dims, &shape, &opts).is_err());
        opts.time_dim = None;
        for name in ["time", "lat", "unknown"] {
            opts.sel.clear();
            opts.sel.insert(name.into(), 0);
            assert!(resolve_axes(&dims, &shape, &opts).is_err());
        }
        opts.sel.clear();
        opts.sel.insert("height".into(), 0);
        assert!(resolve_axes(&dims, &shape, &opts).is_ok());
    }

    #[test]
    fn parses_cf_time_units_and_days_from_civil() {
        for (zone, minutes) in [("+02:00", -120), ("-05:00", 300), ("+0530", -330), ("Z", 0)] {
            let units = format!("hours since 1970-01-01 00:00:00.125 {zone}");
            assert_eq!(
                parse_cf_time_units(&units, true).unwrap().1,
                minutes * 60_000_000 + 125_000
            );
        }
        assert!(parse_cf_time_units("days since 2025-02-29", true).is_none());
        assert!(parse_cf_time_units("days since 2024-02-29", true).is_some());
        let (unit_us, epoch_us) =
            parse_cf_time_units("days since 1970-01-01 00:00:00", true).unwrap();
        assert_eq!(unit_us, 86_400 * 1_000_000);
        assert_eq!(epoch_us, 0);

        let (h_us, h_epoch) =
            parse_cf_time_units("hours since 2025-01-01T12:30:00Z", true).unwrap();
        assert_eq!(h_us, 3_600 * 1_000_000);
        let exp_days = days_from_civil(2025, 1, 1) as i128;
        assert_eq!(
            h_epoch,
            (exp_days * 86_400 + 12 * 3_600 + 30 * 60) * 1_000_000
        );
    }

    #[test]
    fn wkt2_requires_a_compatible_and_complete_mapping() {
        let mut gm = serde_json::json!({
            "grid_mapping_name":"rotated_latitude_longitude",
            "grid_north_pole_latitude":39.25,
            "grid_north_pole_longitude":-162.0
        });
        let expected = crs_from_cf_grid_mapping(gm.as_object().unwrap(), (1.0, 1.0)).unwrap();
        gm["crs_wkt"] = serde_json::json!(
            r#"GEOGCRS["Rotated",BASEGEOGCRS["WGS 84",DATUM["World Geodetic System 1984",ELLIPSOID["WGS 84",6378137,298.257223563]],PRIMEM["Greenwich",0]],CS[ellipsoidal,2],ANGLEUNIT["degree",0.0174532925199433]]"#
        );
        assert_eq!(
            crs_from_cf_grid_mapping(gm.as_object().unwrap(), (1.0, 1.0)).unwrap(),
            expected
        );
        let mut incomplete = gm.clone();
        incomplete
            .as_object_mut()
            .unwrap()
            .remove("grid_north_pole_longitude");
        assert!(crs_from_cf_grid_mapping(incomplete.as_object().unwrap(), (1.0, 1.0)).is_err());
        for wkt in [
            r#"GEOGCRS["x",DATUM["NAD27"]]"#,
            r#"GEOGCRS["x",PRIMEM["Paris",2.337]]"#,
            r#"GEOGCRS["x",ANGLEUNIT["radian",1]]"#,
            "garbage",
        ] {
            gm["crs_wkt"] = serde_json::json!(wkt);
            assert!(crs_from_cf_grid_mapping(gm.as_object().unwrap(), (1.0, 1.0)).is_err());
        }
    }

    #[test]
    fn standard_calendar_dates_before_the_reform_are_julian() {
        // Days to 1970-01-01, from cftime 1.6 `date2num` with calendar="standard".
        for (date, days) in [
            ("0001-01-01", 719_164),
            ("1500-02-29", 171_596),
            ("1582-10-04", 141_428),
            ("1582-10-15", 141_427),
        ] {
            let (_, epoch) = parse_cf_time_units(&format!("days since {date}"), true).unwrap();
            assert_eq!(epoch, -days * 86_400_000_000, "{date}");
        }
        assert!(parse_cf_time_units("days since 1582-10-10", true).is_none());
        // Every proleptic Gregorian date is Gregorian: 1500 is not a leap year.
        let (_, epoch) = parse_cf_time_units("days since 0001-01-01", false).unwrap();
        assert_eq!(epoch, -719_162 * 86_400_000_000);
        assert!(parse_cf_time_units("days since 1500-02-29", false).is_none());
    }

    #[test]
    fn grid_mapping_ellipsoids_match_proj() {
        // (700000, 1500000) with a false origin of (1000, 2000), from PROJ 9 to
        // longitude/latitude on the same ellipsoid.
        let bessel = serde_json::json!({
            "semi_major_axis":6377397.155,"inverse_flattening":299.1528128
        });
        let sphere = serde_json::json!({"earth_radius":6371229.0});
        for (projection, ellipsoid, expected) in [
            (
                serde_json::json!({
                    "grid_mapping_name":"lambert_conformal_conic","standard_parallel":38.5,
                    "latitude_of_projection_origin":38.5,"longitude_of_central_meridian":-97.5
                }),
                &sphere,
                (-87.657_762_408_009_48, 51.515_619_207_239_126),
            ),
            (
                serde_json::json!({
                    "grid_mapping_name":"polar_stereographic","standard_parallel":60.0,
                    "latitude_of_projection_origin":90.0,
                    "straight_vertical_longitude_from_pole":-105.0
                }),
                &sphere,
                (49.985_200_436_291_21, 74.168_402_147_403_97),
            ),
            (
                serde_json::json!({
                    "grid_mapping_name":"mercator","longitude_of_projection_origin":0.0,
                    "scale_factor_at_projection_origin":0.9
                }),
                &bessel,
                (6.977_724_768_733_482, 14.881_716_704_016_396),
            ),
            (
                serde_json::json!({
                    "grid_mapping_name":"mercator","longitude_of_projection_origin":0.0,
                    "standard_parallel":30.0
                }),
                &bessel,
                (7.245_411_895_116_668, 15.438_885_243_998_113),
            ),
            (
                serde_json::json!({
                    "grid_mapping_name":"polar_stereographic",
                    "scale_factor_at_projection_origin":0.994,
                    "latitude_of_projection_origin":90.0,
                    "straight_vertical_longitude_from_pole":-105.0
                }),
                &bessel,
                (49.985_200_436_291_21, 75.188_604_416_522_82),
            ),
            (
                serde_json::json!({
                    "grid_mapping_name":"transverse_mercator","latitude_of_projection_origin":0.0,
                    "longitude_of_central_meridian":9.0,"scale_factor_at_central_meridian":0.9996
                }),
                &bessel,
                (15.446_724_096_274_574, 13.468_586_738_708_156),
            ),
            (
                serde_json::json!({
                    "grid_mapping_name":"albers_conical_equal_area",
                    "standard_parallel":[29.5,45.5],"latitude_of_projection_origin":23.0,
                    "longitude_of_central_meridian":-96.0
                }),
                &serde_json::json!({
                    "semi_major_axis":6378206.4,"semi_minor_axis":6356583.8
                }),
                (-88.139_019_795_901_87, 36.271_346_680_936_75),
            ),
        ] {
            let mut gm = projection.as_object().unwrap().clone();
            gm.extend(ellipsoid.as_object().unwrap().clone());
            // CF gives the false origin in the coordinates' unit, here km.
            gm.insert("false_easting".into(), serde_json::json!(1.0));
            gm.insert("false_northing".into(), serde_json::json!(2.0));
            let crs = crs_from_cf_grid_mapping(&gm, (1000.0, 1000.0))
                .unwrap()
                .unwrap();
            let (lon, lat) = CrsTransformer::from_proj_string(&crs)
                .unwrap()
                .transform_point(700_000.0, 1_500_000.0)
                .unwrap();
            assert!(
                (lon - expected.0).abs() < 1e-7 && (lat - expected.1).abs() < 1e-7,
                "{crs}: ({lon}, {lat}) vs {expected:?}"
            );
        }
    }

    #[test]
    fn cf_ellipsoid_names_the_datum_only_when_it_matches() {
        let ellipsoid = |v: Value| cf_ellipsoid(v.as_object().unwrap());
        for (attrs, expected) in [
            (serde_json::json!({}), "+datum=WGS84"),
            (
                serde_json::json!({"semi_major_axis":6378137.0,"inverse_flattening":298.257223563}),
                "+datum=WGS84",
            ),
            (
                serde_json::json!({"semi_major_axis":6378137.0,"semi_minor_axis":6356752.314245179}),
                "+datum=WGS84",
            ),
            (
                serde_json::json!({"semi_major_axis":6378137.0,"inverse_flattening":298.257222101}),
                "+ellps=GRS80",
            ),
            (
                serde_json::json!({"semi_major_axis":6370000.0,"inverse_flattening":0.0}),
                "+R=6370000",
            ),
            (
                serde_json::json!({"semi_major_axis":6370000.0}),
                "+R=6370000",
            ),
        ] {
            assert_eq!(ellipsoid(attrs.clone()).unwrap(), expected, "{attrs}");
        }
        for attrs in [
            serde_json::json!({"earth_radius":0.0}),
            serde_json::json!({"semi_major_axis":"big"}),
        ] {
            assert!(ellipsoid(attrs).is_err());
        }
    }

    #[test]
    fn projected_coordinates_convert_to_the_crs_unit() {
        let dir = rotated_cube();
        let root = dir.path();
        let set = |name: &str, attrs: Value| {
            fs::write(
                root.join(name).join(".zattrs"),
                serde_json::to_vec(&attrs).unwrap(),
            )
            .unwrap();
        };
        set(
            "rotated_pole",
            serde_json::json!({
                "grid_mapping_name":"lambert_conformal_conic","standard_parallel":38.5,
                "latitude_of_projection_origin":38.5,"longitude_of_central_meridian":-97.5
            }),
        );
        let open = |x_unit: Option<&str>, y_unit: Option<&str>, crs: Option<&str>| {
            for (name, unit) in [("rlon", x_unit), ("rlat", y_unit)] {
                let mut attrs = serde_json::json!({"_ARRAY_DIMENSIONS":[name]});
                if let Some(unit) = unit {
                    attrs["units"] = serde_json::json!(unit);
                }
                set(name, attrs);
            }
            let mut opts = ZarrOpenOptions::new();
            opts.crs = crs.map(String::from);
            let gt = ZarrCubeMetadata::open(root.to_str().unwrap(), &opts)
                .unwrap()
                .geotransform;
            [gt.c0, gt.a, gt.f0, gt.e]
        };
        // rlon steps by 2 from -4, rlat by 1 up to 1.
        let km = [-5000.0, 2000.0, 1500.0, -1000.0];
        let plain = [-5.0, 2.0, 1.5, -1.0];
        assert_eq!(open(Some("km"), Some("kilometers"), None), km);
        assert_eq!(open(Some("1000 m"), Some("km"), None), km);
        assert_eq!(open(Some("km"), Some("km"), Some("EPSG:3413")), km);
        assert_eq!(open(Some("m"), None, None), plain);
        // A CRS already in km takes the coordinates as they are.
        assert_eq!(
            open(
                Some("km"),
                Some("km"),
                Some("+proj=lcc +lat_1=38.5 +lat_0=38.5 +lon_0=-97.5 +units=km")
            ),
            plain
        );
    }

    #[test]
    fn missing_value_markers_and_signedness_follow_the_attributes() {
        let dir = rotated_cube();
        let root = dir.path();
        let file = root.join("tas/.zattrs");
        let base: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
        let open = |extra: Value, nodata: Option<f64>| {
            let mut attrs = base.as_object().unwrap().clone();
            attrs.extend(extra.as_object().unwrap().clone());
            fs::write(&file, serde_json::to_vec(&attrs).unwrap()).unwrap();
            let mut opts = ZarrOpenOptions::new();
            opts.nodata = nodata;
            let cube = ZarrCubeMetadata::open(root.to_str().unwrap(), &opts).unwrap();
            (cube.array.scalar, cube.nodata, cube.extra_nodata.values)
        };
        let i16 = ScalarType::I16;
        // The storage fill value of the v2 array is -9999.
        assert_eq!(
            open(serde_json::json!({"missing_value":[-999, -9999, 5]}), None),
            (i16, Some(-9999.0), vec![-999.0, 5.0])
        );
        assert_eq!(
            open(
                serde_json::json!({"_FillValue":-1,"missing_value":-2}),
                None
            ),
            (i16, Some(-1.0), vec![-2.0])
        );
        assert_eq!(
            open(serde_json::json!({"missing_value":-2}), Some(7.0)),
            (i16, Some(7.0), vec![])
        );
        assert_eq!(
            open(
                serde_json::json!({"_Unsigned":"true","_FillValue":-1}),
                None
            ),
            (ScalarType::U16, Some(65_535.0), vec![])
        );
        assert_eq!(open(serde_json::json!({"_Unsigned":"false"}), None).0, i16);
        // Markers no sample can equal give way to those one can.
        assert_eq!(
            open(
                serde_json::json!({"_FillValue":"NaN","missing_value":[1e9, -2]}),
                None
            ),
            (i16, Some(-2.0), vec![])
        );
        assert_eq!(ScalarType::U8.with_signedness(false), ScalarType::I8);
        assert_eq!(ScalarType::I8.reinterpret(255.0), -1.0);
    }

    fn rotated_cube() -> TempDir {
        // Zarr v2 south-up CORDEX-style rotated-pole store
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        fs::write(root.join(".zgroup"), br#"{"zarr_format":2}"#).unwrap();
        for name in ["rlat", "rlon", "time", "tas", "rotated_pole"] {
            fs::create_dir_all(root.join(name)).unwrap();
        }
        fs::write(
            root.join("rlat/.zarray"),
            br#"{"zarr_format":2,"shape":[4],"chunks":[4],"dtype":"<f8","compressor":null,"fill_value":null,"filters":null,"order":"C"}"#,
        )
        .unwrap();
        fs::write(
            root.join("rlat/.zattrs"),
            br#"{"_ARRAY_DIMENSIONS":["rlat"]}"#,
        )
        .unwrap();
        write_f64_raw_chunk(&root.join("rlat/0"), &[-2.0, -1.0, 0.0, 1.0]);

        fs::write(
            root.join("rlon/.zarray"),
            br#"{"zarr_format":2,"shape":[5],"chunks":[5],"dtype":"<f8","compressor":null,"fill_value":null,"filters":null,"order":"C"}"#,
        )
        .unwrap();
        fs::write(
            root.join("rlon/.zattrs"),
            br#"{"_ARRAY_DIMENSIONS":["rlon"]}"#,
        )
        .unwrap();
        write_f64_raw_chunk(&root.join("rlon/0"), &[-4.0, -2.0, 0.0, 2.0, 4.0]);

        fs::write(
            root.join("time/.zarray"),
            br#"{"zarr_format":2,"shape":[2],"chunks":[2],"dtype":"<f8","compressor":null,"fill_value":null,"filters":null,"order":"C"}"#,
        )
        .unwrap();
        fs::write(
            root.join("time/.zattrs"),
            br#"{"_ARRAY_DIMENSIONS":["time"],"units":"days since 2025-01-01","calendar":"proleptic_gregorian"}"#,
        )
        .unwrap();
        write_f64_raw_chunk(&root.join("time/0"), &[0.0, 1.0]);

        fs::write(
            root.join("rotated_pole/.zarray"),
            br#"{"zarr_format":2,"shape":[1],"chunks":[1],"dtype":"|u1","compressor":null,"fill_value":0,"filters":null,"order":"C"}"#,
        )
        .unwrap();
        fs::write(
            root.join("rotated_pole/.zattrs"),
            br#"{"grid_mapping_name":"rotated_latitude_longitude","grid_north_pole_latitude":39.25,"grid_north_pole_longitude":-162.0,"north_pole_grid_longitude":0.0}"#,
        )
        .unwrap();

        fs::write(
            root.join("tas/.zarray"),
            br#"{"zarr_format":2,"shape":[2,4,5],"chunks":[2,2,5],"dtype":"<i2","compressor":null,"fill_value":-9999,"filters":null,"order":"C"}"#,
        )
        .unwrap();
        fs::write(
            root.join("tas/.zattrs"),
            br#"{"_ARRAY_DIMENSIONS":["time","rlat","rlon"],"grid_mapping":"rotated_pole","scale_factor":0.01,"add_offset":273.15}"#,
        )
        .unwrap();

        dir
    }

    #[test]
    fn opens_rotated_pole_cube_with_south_up_coords() {
        let dir = rotated_cube();
        let root = dir.path();
        let (meta, info) =
            inspect_zarr_cube(root.to_str().unwrap(), &ZarrOpenOptions::new()).unwrap();
        assert_eq!(meta.format, ZarrFormat::V2);
        assert_eq!(meta.variable_name, "tas");
        assert!(meta.flip_y);
        assert_eq!(info.time_steps, 2);
        assert!(info.is_utc_timestamp);
        assert!(info.crs.contains("+proj=ob_tran"));
        assert!((meta.scaling.scale - 0.01).abs() < 1e-12);
        assert!((meta.scaling.offset - 273.15).abs() < 1e-12);
        assert_eq!(meta.nodata, Some(-9999.0));
        assert!((meta.geotransform.f0 - 1.5).abs() < 1e-12);
        assert!((meta.geotransform.e - (-1.0)).abs() < 1e-12);
    }

    #[test]
    fn selected_variable_ignores_unsupported_siblings() {
        let dir = rotated_cube();
        let root = dir.path();
        // An unrelated string array must not require a numeric decoder.
        fs::create_dir(root.join("station_name")).unwrap();
        fs::write(root.join("station_name/.zarray"),br#"{"zarr_format":2,"shape":[2],"chunks":[2],"dtype":"|S8","compressor":null,"fill_value":null,"filters":null,"order":"C"}"#).unwrap();
        let path = root.to_str().unwrap();
        let mut opts = ZarrOpenOptions::new();
        assert_eq!(
            ZarrCubeMetadata::open(path, &opts).unwrap().variable_name,
            "tas"
        );
        opts.variable = Some("station_name".into());
        assert!(ZarrCubeMetadata::open(path, &opts).is_err());
        opts.variable = Some("tas".into());
        let (_, info) = inspect_zarr_cube(path, &opts).unwrap();
        assert_eq!(info.selected_variable, "tas");
    }

    #[test]
    fn raw_measurements_still_use_unpacked_coordinates() {
        let dir = rotated_cube();
        let root = dir.path();
        let path = root.to_str().unwrap();
        let mut opts = ZarrOpenOptions::new();
        opts.scale_offset = false;
        for (name, scale, offset) in [
            ("rlat", 0.01, 0.0),
            ("rlon", -0.5, 10.0),
            ("time", 0.25, 1.0),
        ] {
            let file = root.join(name).join(".zattrs");
            let mut attrs: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
            attrs["scale_factor"] = serde_json::json!(scale);
            attrs["add_offset"] = serde_json::json!(offset);
            fs::write(file, serde_json::to_vec(&attrs).unwrap()).unwrap();
        }
        write_f64_raw_chunk(&root.join("rlat/0"), &[5000., 5001., 5002., 5003.]);
        write_f64_raw_chunk(&root.join("rlon/0"), &[4., 2., 0., -2., -4.]);
        let (packed, info) = inspect_zarr_cube(path, &opts).unwrap();
        assert_eq!(info.selected_variable, "tas");
        assert_eq!(packed.scaling, BandScaling::IDENTITY);
        assert!((packed.geotransform.f0 - 50.035).abs() < 1e-10);
        assert!((packed.geotransform.e + 0.01).abs() < 1e-10);
        assert_eq!(packed.geotransform.c0, 7.5);
        assert_eq!(packed.geotransform.a, 1.);
        let time = packed.time.unwrap();
        assert_eq!(time.raw_values, [1., 1.25]);
        let timestamps = time.values.unwrap();
        assert_eq!(timestamps[1] - timestamps[0], 21_600_000_000);
    }
}
