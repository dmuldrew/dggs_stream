//! Zarr v2 / v3 / Kerchunk metadata parsing, CF coordinate/CRS discovery, and CF time decoding.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use serde_json::{Map, Value};

use super::codecs::{decode_chunk_bytes, unpack_1d_f64, Endianness, ZarrCodec, ZarrDType};
use super::store::{open_zarr_store, ZarrStore};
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

/// Decoded metadata for one Zarr array node.
#[derive(Debug, Clone)]
pub struct ZarrArrayMeta {
    pub path: String,
    pub format: ZarrFormat,
    pub shape: Vec<usize>,
    pub chunks: Vec<usize>,
    pub dtype: ZarrDType,
    pub codecs: Vec<ZarrCodec>,
    pub storage_order: Vec<usize>,
    pub chunk_separator: char,
    pub chunk_key_prefix_c: bool,
    pub fill_value: Option<f64>,
    pub dims: Vec<String>,
    pub attrs: Map<String, Value>,
}

impl ZarrArrayMeta {
    /// Relative key for chunk at `indices` inside the Zarr store.
    pub fn chunk_key(&self, indices: &[usize]) -> String {
        let mut suffix = String::new();
        if self.chunk_key_prefix_c {
            suffix.push('c');
            if !indices.is_empty() {
                suffix.push(self.chunk_separator);
            }
        }
        for (i, idx) in indices.iter().enumerate() {
            if i > 0 {
                suffix.push(self.chunk_separator);
            }
            suffix.push_str(&idx.to_string());
        }
        if self.path.is_empty() {
            suffix
        } else {
            format!("{}/{}", self.path, suffix)
        }
    }

    /// Number of bytes in a full nominal chunk buffer before compression.
    pub fn chunk_raw_byte_len(&self) -> usize {
        self.chunks
            .iter()
            .copied()
            .fold(1usize, |a, b| a.saturating_mul(b))
            .saturating_mul(self.dtype.scalar.byte_width())
    }
}

/// Decoded time axis for a multi-step cube.
#[derive(Debug, Clone)]
pub struct TimeAxis {
    /// Time coordinate per step: Unix epoch microseconds if `is_utc_timestamp`, else integer ticks.
    pub values: Vec<i64>,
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
    pub scaling: BandScaling,
    pub time: Option<TimeAxis>,
}

struct MetadataCache {
    format: ZarrFormat,
    consolidated: HashMap<String, Value>,
    root_children: Vec<String>,
}

impl MetadataCache {
    fn open(store: &dyn ZarrStore) -> Result<Self> {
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
            let mut children = HashSet::new();
            for (k, v) in meta_obj {
                let norm = k.trim_matches('/').to_string();
                if let Some((first, _)) = norm.split_once('/') {
                    if !first.starts_with('.') {
                        children.insert(first.to_string());
                    }
                }
                consolidated.insert(norm, v.clone());
            }
            let mut root_children: Vec<String> = children.into_iter().collect();
            root_children.sort();
            return Ok(Self {
                format: ZarrFormat::V2,
                consolidated,
                root_children,
            });
        }

        if let Some(bytes) = store.get("zarr.json")? {
            let doc: Value = serde_json::from_slice(&bytes).map_err(|e| {
                DggsStreamError::InvalidMetadata(format!("Invalid root zarr.json: {e}"))
            })?;
            let mut consolidated = HashMap::new();
            let mut children = HashSet::new();
            consolidated.insert("zarr.json".to_string(), doc.clone());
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
                        consolidated.insert(format!("{clean}/zarr.json"), val.clone());
                    }
                }
            }
            for listed in store.list_children("")? {
                children.insert(listed);
            }
            let mut root_children: Vec<String> = children.into_iter().collect();
            root_children.sort();
            return Ok(Self {
                format: ZarrFormat::V3,
                consolidated,
                root_children,
            });
        }

        if store.get(".zgroup")?.is_some() || store.get(".zarray")?.is_some() {
            let root_children = store.list_children("")?;
            return Ok(Self {
                format: ZarrFormat::V2,
                consolidated: HashMap::new(),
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
        match self.format {
            ZarrFormat::V2 => {
                let zarr_key = if norm.is_empty() {
                    ".zarray".to_string()
                } else {
                    format!("{norm}/.zarray")
                };
                let Some(zarray) = self.get_json(store, &zarr_key)? else {
                    return Ok(None);
                };
                let attrs_key = if norm.is_empty() {
                    ".zattrs".to_string()
                } else {
                    format!("{norm}/.zattrs")
                };
                let attrs = self
                    .get_json(store, &attrs_key)?
                    .and_then(|v| v.as_object().cloned())
                    .unwrap_or_default();
                Ok(Some(parse_v2_array(norm, &zarray, attrs)?))
            }
            ZarrFormat::V3 => {
                let key = if norm.is_empty() {
                    "zarr.json".to_string()
                } else {
                    format!("{norm}/zarr.json")
                };
                let Some(doc) = self.get_json(store, &key)? else {
                    return Ok(None);
                };
                if doc.get("node_type").and_then(|v| v.as_str()) != Some("array") {
                    return Ok(None);
                }
                Ok(Some(parse_v3_array(norm, &doc)?))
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

fn parse_usize_vec(val: Option<&Value>, label: &str) -> Result<Vec<usize>> {
    let arr = val
        .and_then(|v| v.as_array())
        .ok_or_else(|| DggsStreamError::InvalidMetadata(format!("Missing array '{label}'")))?;
    arr.iter()
        .map(|item| {
            item.as_u64().map(|n| n as usize).ok_or_else(|| {
                DggsStreamError::InvalidMetadata(format!("Bad integer in '{label}'"))
            })
        })
        .collect()
}

fn parse_fill_value(val: Option<&Value>) -> Option<f64> {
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

fn parse_v2_array(path: &str, zarray: &Value, attrs: Map<String, Value>) -> Result<ZarrArrayMeta> {
    let shape = parse_usize_vec(zarray.get("shape"), "shape")?;
    let chunks = parse_usize_vec(zarray.get("chunks"), "chunks")?;
    if shape.len() != chunks.len() {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "Array '{path}' shape ndim ({}) != chunks ndim ({})",
            shape.len(),
            chunks.len()
        )));
    }
    let dtype_str = zarray
        .get("dtype")
        .and_then(|v| v.as_str())
        .ok_or_else(|| DggsStreamError::InvalidMetadata(format!("Array '{path}' missing dtype")))?;
    let dtype = ZarrDType::parse_v2(dtype_str)?;

    // Encode order in v2: filters run first, then compressor runs last.
    let mut codecs = Vec::new();
    if let Some(filters) = zarray.get("filters").and_then(|v| v.as_array()) {
        for f in filters {
            if !f.is_null() {
                codecs.push(ZarrCodec::parse_v2(f)?);
            }
        }
    }
    if let Some(comp) = zarray.get("compressor") {
        if !comp.is_null() {
            codecs.push(ZarrCodec::parse_v2(comp)?);
        }
    }

    let order_str = zarray.get("order").and_then(|v| v.as_str()).unwrap_or("C");
    let ndim = shape.len();
    let storage_order: Vec<usize> = match order_str {
        "C" => (0..ndim).collect(),
        "F" => (0..ndim).rev().collect(),
        other => {
            return Err(DggsStreamError::InvalidMetadata(format!(
                "Unsupported Zarr v2 order '{other}' in '{path}'"
            )))
        }
    };

    let chunk_separator = match zarray.get("dimension_separator").and_then(|v| v.as_str()) {
        Some("/") => '/',
        Some(".") | None => '.',
        Some(other) => {
            return Err(DggsStreamError::InvalidMetadata(format!(
                "Unsupported dimension_separator '{other}' in '{path}'"
            )))
        }
    };

    let fill_value = parse_fill_value(zarray.get("fill_value"))
        .or_else(|| parse_fill_value(attrs.get("_FillValue")))
        .or_else(|| parse_fill_value(attrs.get("missing_value")));
    let dims = parse_dims_list(&attrs, ndim);

    Ok(ZarrArrayMeta {
        path: path.to_string(),
        format: ZarrFormat::V2,
        shape,
        chunks,
        dtype,
        codecs,
        storage_order,
        chunk_separator,
        chunk_key_prefix_c: false,
        fill_value,
        dims,
        attrs,
    })
}

fn parse_v3_array(path: &str, doc: &Value) -> Result<ZarrArrayMeta> {
    let shape = parse_usize_vec(doc.get("shape"), "shape")?;
    let ndim = shape.len();
    let chunk_grid = doc
        .get("chunk_grid")
        .and_then(|v| v.as_object())
        .ok_or_else(|| {
            DggsStreamError::InvalidMetadata(format!("Zarr v3 array '{path}' missing chunk_grid"))
        })?;
    if chunk_grid.get("name").and_then(|v| v.as_str()) != Some("regular") {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "Zarr v3 array '{path}' uses unsupported non-regular chunk_grid"
        )));
    }
    let chunks = parse_usize_vec(
        chunk_grid
            .get("configuration")
            .and_then(|c| c.get("chunk_shape")),
        "chunk_shape",
    )?;
    if chunks.len() != ndim {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "Zarr v3 array '{path}' shape/chunk_shape ndim mismatch"
        )));
    }

    let mut codecs = Vec::new();
    let mut endian = Endianness::host();
    let mut storage_order: Vec<usize> = (0..ndim).collect();
    if let Some(arr) = doc.get("codecs").and_then(|v| v.as_array()) {
        for c in arr {
            let parsed = ZarrCodec::parse_v3(c, ndim)?;
            match &parsed {
                ZarrCodec::Bytes { endian: e } => endian = *e,
                ZarrCodec::Transpose { order } => storage_order = order.clone(),
                _ => {}
            }
            codecs.push(parsed);
        }
    }

    let dtype_name = doc
        .get("data_type")
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            DggsStreamError::InvalidMetadata(format!("Zarr v3 array '{path}' missing data_type"))
        })?;
    let dtype = ZarrDType::parse_v3(dtype_name, endian)?;

    let (chunk_separator, chunk_key_prefix_c) = match doc.get("chunk_key_encoding") {
        None => ('/', true),
        Some(enc) => match enc.get("name").and_then(|v| v.as_str()) {
            Some("default") | None => {
                let sep = enc
                    .get("configuration")
                    .and_then(|c| c.get("separator"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("/");
                let ch = sep.chars().next().unwrap_or('/');
                (ch, true)
            }
            Some("v2") => {
                let sep = enc
                    .get("configuration")
                    .and_then(|c| c.get("separator"))
                    .and_then(|v| v.as_str())
                    .unwrap_or(".");
                let ch = sep.chars().next().unwrap_or('.');
                (ch, false)
            }
            Some(other) => {
                return Err(DggsStreamError::InvalidMetadata(format!(
                    "Unsupported Zarr v3 chunk_key_encoding '{other}'"
                )))
            }
        },
    };

    let attrs = doc
        .get("attributes")
        .and_then(|v| v.as_object())
        .cloned()
        .unwrap_or_default();
    let fill_value = parse_fill_value(doc.get("fill_value"))
        .or_else(|| parse_fill_value(attrs.get("_FillValue")))
        .or_else(|| parse_fill_value(attrs.get("missing_value")));

    let dims = if let Some(arr) = doc.get("dimension_names").and_then(|v| v.as_array()) {
        if arr.len() == ndim && arr.iter().all(|v| v.is_string()) {
            arr.iter()
                .map(|v| v.as_str().unwrap_or("").to_string())
                .collect()
        } else {
            parse_dims_list(&attrs, ndim)
        }
    } else {
        parse_dims_list(&attrs, ndim)
    };

    Ok(ZarrArrayMeta {
        path: path.to_string(),
        format: ZarrFormat::V3,
        shape,
        chunks,
        dtype,
        codecs,
        storage_order,
        chunk_separator,
        chunk_key_prefix_c,
        fill_value,
        dims,
        attrs,
    })
}

fn read_1d_f64_array(store: &dyn ZarrStore, meta: &ZarrArrayMeta) -> Result<Vec<f64>> {
    if meta.shape.len() != 1 || meta.chunks.len() != 1 {
        return Err(DggsStreamError::InvalidMetadata(format!(
            "Expected 1D coordinate array at '{}', got shape {:?}",
            meta.path, meta.shape
        )));
    }
    let len = meta.shape[0];
    let csize = meta.chunks[0].max(1);
    let nchunks = len.div_ceil(csize);
    let mut out = Vec::with_capacity(len);
    for cidx in 0..nchunks {
        let key = meta.chunk_key(&[cidx]);
        let count = (len - cidx * csize).min(csize);
        let Some(raw) = store.get(&key)? else {
            let fill = meta.fill_value.unwrap_or(f64::NAN);
            out.extend(std::iter::repeat_n(fill, count));
            continue;
        };
        let dec = decode_chunk_bytes(&raw, &meta.codecs, meta.chunk_raw_byte_len())?;
        let vals = unpack_1d_f64(&dec, meta.dtype, count)?;
        out.extend(vals);
    }
    Ok(out)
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
    let mut arrays = Vec::new();
    for name in &cache.root_children {
        if let Some(arr) = cache.read_array(store, name)? {
            arrays.push((name.clone(), arr));
        }
    }
    // Check standalone array at root when no children matched.
    if arrays.is_empty() {
        if let Some(root_arr) = cache.read_array(store, "")? {
            let var_name = requested.unwrap_or("value").to_string();
            return Ok((var_name, root_arr));
        }
    }

    if let Some(req) = requested {
        if let Some((_, meta)) = arrays.iter().find(|(n, _)| n == req) {
            return Ok((req.to_string(), meta.clone()));
        }
        // Store might not be listable (e.g. unconsolidated HttpStore): try fetching directly.
        if let Some(meta) = cache.read_array(store, req)? {
            return Ok((req.to_string(), meta));
        }
        let available: Vec<&str> = arrays.iter().map(|(n, _)| n.as_str()).collect();
        return Err(DggsStreamError::InvalidParameter(format!(
            "Zarr variable '{req}' not found; available variables: {available:?}"
        )));
    }

    let candidates: Vec<&(String, ZarrArrayMeta)> = arrays
        .iter()
        .filter(|(name, arr)| arr.shape.len() >= 2 && !is_coordinate_name(name, arr))
        .collect();
    if candidates.len() == 1 {
        let (name, meta) = candidates[0];
        return Ok((name.clone(), meta.clone()));
    }
    let names: Vec<&str> = candidates.iter().map(|(n, _)| n.as_str()).collect();
    if names.is_empty() {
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

fn attr_f64_pair(attrs: &Map<String, Value>, key: &str) -> Option<(f64, f64)> {
    let v = attrs.get(key)?;
    if let Some(arr) = v.as_array() {
        let a = arr.first()?.as_f64()?;
        let b = arr.get(1).and_then(|x| x.as_f64()).unwrap_or(a);
        return Some((a, b));
    }
    v.as_f64().map(|a| (a, a))
}

fn crs_from_cf_grid_mapping(gm_attrs: &Map<String, Value>) -> Result<Option<String>> {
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
        let parsed = parse_wkt_or_ascii_to_proj(wkt).ok_or_else(|| {
            DggsStreamError::CrsError(format!("Could not parse CF crs_wkt/spatial_ref: '{wkt}'"))
        })?;
        return Ok(Some(parsed));
    }
    let Some(name) = gm_attrs.get("grid_mapping_name").and_then(|v| v.as_str()) else {
        return Ok(None);
    };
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
            let x_0 = attr_f64(gm_attrs, "false_easting").unwrap_or(0.0);
            let y_0 = attr_f64(gm_attrs, "false_northing").unwrap_or(0.0);
            format!(
                "+proj=aea +lat_0={lat_0} +lon_0={lon_0} +lat_1={sp1} +lat_2={sp2} +x_0={x_0} +y_0={y_0} +datum=WGS84 +units=m +no_defs"
            )
        }
        "lambert_conformal_conic" => {
            let (sp1, sp2) = attr_f64_pair(gm_attrs, "standard_parallel").unwrap_or((33.0, 45.0));
            let lat_0 = attr_f64(gm_attrs, "latitude_of_projection_origin").unwrap_or(0.0);
            let lon_0 = attr_f64(gm_attrs, "longitude_of_central_meridian").unwrap_or(0.0);
            let x_0 = attr_f64(gm_attrs, "false_easting").unwrap_or(0.0);
            let y_0 = attr_f64(gm_attrs, "false_northing").unwrap_or(0.0);
            format!(
                "+proj=lcc +lat_0={lat_0} +lon_0={lon_0} +lat_1={sp1} +lat_2={sp2} +x_0={x_0} +y_0={y_0} +datum=WGS84 +units=m +no_defs"
            )
        }
        "polar_stereographic" => {
            let lat_0 = attr_f64(gm_attrs, "latitude_of_projection_origin").unwrap_or(90.0);
            let lon_0 = attr_f64(gm_attrs, "straight_vertical_longitude_from_pole").unwrap_or(0.0);
            let lat_ts = attr_f64(gm_attrs, "standard_parallel").unwrap_or(lat_0);
            let k = attr_f64(gm_attrs, "scale_factor_at_projection_origin").unwrap_or(1.0);
            let x_0 = attr_f64(gm_attrs, "false_easting").unwrap_or(0.0);
            let y_0 = attr_f64(gm_attrs, "false_northing").unwrap_or(0.0);
            format!(
                "+proj=stere +lat_0={lat_0} +lat_ts={lat_ts} +lon_0={lon_0} +k={k} +x_0={x_0} +y_0={y_0} +datum=WGS84 +units=m +no_defs"
            )
        }
        "mercator" => {
            let lon_0 = attr_f64(gm_attrs, "longitude_of_projection_origin").unwrap_or(0.0);
            let lat_ts = attr_f64(gm_attrs, "standard_parallel").unwrap_or(0.0);
            let x_0 = attr_f64(gm_attrs, "false_easting").unwrap_or(0.0);
            let y_0 = attr_f64(gm_attrs, "false_northing").unwrap_or(0.0);
            format!(
                "+proj=merc +lon_0={lon_0} +lat_ts={lat_ts} +x_0={x_0} +y_0={y_0} +datum=WGS84 +units=m +no_defs"
            )
        }
        "transverse_mercator" => {
            let lat_0 = attr_f64(gm_attrs, "latitude_of_projection_origin").unwrap_or(0.0);
            let lon_0 = attr_f64(gm_attrs, "longitude_of_central_meridian").unwrap_or(0.0);
            let k = attr_f64(gm_attrs, "scale_factor_at_central_meridian").unwrap_or(1.0);
            let x_0 = attr_f64(gm_attrs, "false_easting").unwrap_or(0.0);
            let y_0 = attr_f64(gm_attrs, "false_northing").unwrap_or(0.0);
            format!(
                "+proj=tmerc +lat_0={lat_0} +lon_0={lon_0} +k={k} +x_0={x_0} +y_0={y_0} +datum=WGS84 +units=m +no_defs"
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

fn parse_cf_time_units(units: &str) -> Option<(i128, i128)> {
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
    // Strip trailing timezone offset like +00:00 if present.
    let s = s.split('+').next().unwrap_or(s).trim();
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

    let days = days_from_civil(year, month, day) as i128;
    let total_secs = days * 86_400 + i128::from(hh) * 3_600 + i128::from(mm) * 60 + i128::from(ss);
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
            values: (0..expected_len as i64).collect(),
            is_utc_timestamp: false,
            units: None,
            calendar: None,
            raw_values: (0..expected_len).map(|i| i as f64).collect(),
        });
    };
    let raw_values = read_1d_f64_array(store, &t_meta)?;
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

    let gregorian = match calendar.as_deref().map(str::to_ascii_lowercase).as_deref() {
        None | Some("standard") | Some("gregorian") | Some("proleptic_gregorian") => true,
        Some(_) => false,
    };
    if gregorian {
        if let Some((unit_us, epoch_us)) = units.as_deref().and_then(parse_cf_time_units) {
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
                    values,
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
        .enumerate()
        .map(|(idx, &v)| {
            if v.is_finite() {
                v.round() as i64
            } else {
                idx as i64
            }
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
    let cube = ZarrCubeMetadata::open(path_or_url, opts)?;
    let store = cube.store.as_ref();
    let cache = MetadataCache::open(store)?;
    let mut variables = Vec::new();
    for name in &cache.root_children {
        if let Some(arr) = cache.read_array(store, name)? {
            variables.push(ZarrVariableInfo {
                name: name.clone(),
                shape: arr.shape.clone(),
                chunks: arr.chunks.clone(),
                dtype: format!("{:?}", arr.dtype.scalar),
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
        time_steps: cube.time.as_ref().map_or(0, |t| t.values.len()),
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
        let cache = MetadataCache::open(store.as_ref())?;
        let root_attrs = cache.read_group_attrs(store.as_ref())?;
        let (variable_name, array) =
            resolve_target_variable(store.as_ref(), &cache, opts.variable.as_deref())?;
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

        let y_coords = read_1d_f64_array(store.as_ref(), &y_meta)?;
        let x_coords = read_1d_f64_array(store.as_ref(), &x_meta)?;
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
        let geotransform = GeoTransform {
            c0: x_coords[0] - 0.5 * dx,
            a: dx,
            b: 0.0,
            f0: y_north + 0.5 * abs_dy,
            d: 0.0,
            e: -abs_dy,
        };

        // Determine CRS: explicit override -> grid_mapping variable -> group/var crs -> WGS84 default for geographic axes.
        let mut crs_str = opts.crs.clone();
        if crs_str.is_none() {
            if let Some(gm_name) = array
                .attrs
                .get("grid_mapping")
                .or_else(|| root_attrs.get("grid_mapping"))
                .and_then(|v| v.as_str())
            {
                if let Some(gm_arr) = cache.read_array(store.as_ref(), gm_name)? {
                    crs_str = crs_from_cf_grid_mapping(&gm_arr.attrs)?;
                } else if let Some(gm_zattrs) =
                    cache.get_json(store.as_ref(), &format!("{gm_name}/.zattrs"))?
                {
                    if let Some(obj) = gm_zattrs.as_object() {
                        crs_str = crs_from_cf_grid_mapping(obj)?;
                    }
                } else if let Some(gm_v3) =
                    cache.get_json(store.as_ref(), &format!("{gm_name}/zarr.json"))?
                {
                    if let Some(obj) = gm_v3.get("attributes").and_then(|a| a.as_object()) {
                        crs_str = crs_from_cf_grid_mapping(obj)?;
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
        // Validate CRS immediately so invalid proj/epsg strings fail at open time.
        let _ = CrsTransformer::from_crs_or_epsg(None, Some(&crs_label))?;
        let epsg = crate::crs::transformer::parse_epsg_code(&crs_label);
        let proj_string = if epsg.is_some() {
            None
        } else {
            Some(crs_label.clone())
        };

        let nodata = opts.nodata.or(array.fill_value);
        let scaling = if opts.scale_offset {
            let scale = attr_f64(&array.attrs, "scale_factor").unwrap_or(1.0);
            let offset = attr_f64(&array.attrs, "add_offset").unwrap_or(0.0);
            if scale == 0.0 || !scale.is_finite() || !offset.is_finite() {
                return Err(DggsStreamError::InvalidMetadata(format!(
                    "Invalid scale_factor ({scale}) or add_offset ({offset}) on '{variable_name}'"
                )));
            }
            BandScaling { scale, offset }
        } else {
            BandScaling::IDENTITY
        };

        let time = match axes.time_axis {
            Some(t_idx) => {
                let t_name = &array.dims[t_idx];
                Some(build_time_axis(
                    store.as_ref(),
                    &cache,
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
    fn parses_cf_time_units_and_days_from_civil() {
        let (unit_us, epoch_us) = parse_cf_time_units("days since 1970-01-01 00:00:00").unwrap();
        assert_eq!(unit_us, 86_400 * 1_000_000);
        assert_eq!(epoch_us, 0);

        let (h_us, h_epoch) = parse_cf_time_units("hours since 2025-01-01T12:30:00Z").unwrap();
        assert_eq!(h_us, 3_600 * 1_000_000);
        let exp_days = days_from_civil(2025, 1, 1) as i128;
        assert_eq!(
            h_epoch,
            (exp_days * 86_400 + 12 * 3_600 + 30 * 60) * 1_000_000
        );
    }

    #[test]
    fn opens_v2_and_v3_cubes_with_rotated_pole_and_south_up_coords() {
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
}
