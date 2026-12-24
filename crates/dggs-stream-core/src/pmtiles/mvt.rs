//! Mapbox Vector Tile (MVT v2) Protobuf Encoder
//!
//! Encodes DGGS cell geometries and statistical properties directly into
//! standard MVT protocol buffer byte streams without intermediate GIS allocations.

use crate::aggregator::cell_hash::CellIdBuildHasher;
use crate::grid::GridKind;
use h3o::LatLng;
use std::borrow::Cow;
use std::collections::HashSet;

/// Normalized Web Mercator point with coordinates in [0.0, 1.0]
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MercatorPoint {
    pub x: f64,
    pub y: f64,
}

impl MercatorPoint {
    #[inline(always)]
    pub fn from_lat_lng(lat: f64, lng: f64) -> Self {
        let x = (lng + 180.0) / 360.0;
        let lat_clamped = lat.clamp(-85.05112878, 85.05112878);
        let lat_rad = lat_clamped.to_radians();
        let y = (1.0 - (lat_rad.tan() + 1.0 / lat_rad.cos()).ln() / std::f64::consts::PI) / 2.0;
        Self {
            x: x.clamp(0.0, 1.0),
            y: y.clamp(0.0, 1.0),
        }
    }
}

/// Command integers in Mapbox Vector Tile specification
const CMD_MOVE_TO: u32 = 1;
const CMD_LINE_TO: u32 = 2;
const CMD_CLOSE_PATH: u32 = 7;

/// ZigZag encoding for signed 32-bit integers into unsigned integers
#[inline(always)]
fn zigzag_encode(val: i32) -> u32 {
    ((val << 1) ^ (val >> 31)) as u32
}

/// Encode a Protobuf varint into a byte buffer
#[inline(always)]
fn write_varint(buf: &mut Vec<u8>, mut val: u64) {
    if val < 0x80 {
        buf.push(val as u8);
        return;
    }
    while val >= 0x80 {
        buf.push(((val & 0x7F) | 0x80) as u8);
        val >>= 7;
    }
    buf.push((val & 0x7F) as u8);
}

/// Write a protobuf tag: (field_number << 3) | wire_type
#[inline(always)]
fn write_tag(buf: &mut Vec<u8>, field_number: u32, wire_type: u32) {
    write_varint(buf, ((field_number << 3) | wire_type) as u64);
}

/// Write a string field (wire type 2 - length delimited)
fn write_string_field(buf: &mut Vec<u8>, field_number: u32, s: &str) {
    write_tag(buf, field_number, 2);
    write_varint(buf, s.len() as u64);
    buf.extend_from_slice(s.as_bytes());
}

/// Property value in an MVT feature
#[derive(Debug, Clone)]
pub enum MvtValue {
    String(String),
    HexStr([u8; 16], u8),
    Float(f32),
    Double(f64),
    Int(i64),
    UInt(u64),
    Bool(bool),
}

impl PartialEq for MvtValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (MvtValue::String(a), MvtValue::String(b)) => a == b,
            (MvtValue::HexStr(a, len_a), MvtValue::HexStr(b, len_b)) => {
                len_a == len_b && a[..*len_a as usize] == b[..*len_b as usize]
            }
            (MvtValue::String(a), MvtValue::HexStr(b, len_b)) => {
                a.as_bytes() == &b[..*len_b as usize]
            }
            (MvtValue::HexStr(a, len_a), MvtValue::String(b)) => {
                &a[..*len_a as usize] == b.as_bytes()
            }
            (MvtValue::Float(a), MvtValue::Float(b)) => a.to_bits() == b.to_bits(),
            (MvtValue::Double(a), MvtValue::Double(b)) => a.to_bits() == b.to_bits(),
            (MvtValue::Int(a), MvtValue::Int(b)) => a == b,
            (MvtValue::UInt(a), MvtValue::UInt(b)) => a == b,
            (MvtValue::Bool(a), MvtValue::Bool(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for MvtValue {}

impl std::hash::Hash for MvtValue {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        match self {
            MvtValue::String(s) => {
                0u8.hash(state);
                s.hash(state);
            }
            MvtValue::HexStr(bytes, len) => {
                0u8.hash(state);
                if let Ok(s) = std::str::from_utf8(&bytes[..*len as usize]) {
                    s.hash(state);
                } else {
                    bytes[..*len as usize].hash(state);
                }
            }
            MvtValue::Float(f) => {
                1u8.hash(state);
                f.to_bits().hash(state);
            }
            MvtValue::Double(d) => {
                2u8.hash(state);
                d.to_bits().hash(state);
            }
            MvtValue::Int(i) => {
                3u8.hash(state);
                i.hash(state);
            }
            MvtValue::UInt(u) => {
                4u8.hash(state);
                u.hash(state);
            }
            MvtValue::Bool(b) => {
                5u8.hash(state);
                b.hash(state);
            }
        }
    }
}

impl MvtValue {
    /// Construct a zero-allocation hex string MvtValue directly from a grid cell integer
    #[inline(always)]
    pub fn from_hex_u64(cell_id: u64) -> Self {
        let mut buf = [0u8; 16];
        // fast_hex_u64 writes the digits right-aligned; HexStr consumers read
        // buf[..len], so shift the digits back to the front of the buffer.
        let len = crate::encoding::fast_hex_u64(cell_id, &mut buf).len();
        buf.copy_within(16 - len.., 0);
        MvtValue::HexStr(buf, len as u8)
    }

    /// Serialize an MVT Value message into protobuf bytes
    fn write_to(&self, buf: &mut Vec<u8>) {
        match self {
            MvtValue::String(s) => write_string_field(buf, 1, s),
            MvtValue::HexStr(bytes, len) => {
                if let Ok(s) = std::str::from_utf8(&bytes[..*len as usize]) {
                    write_string_field(buf, 1, s);
                }
            }
            MvtValue::Float(f) => {
                write_tag(buf, 2, 5); // 32-bit fixed
                buf.extend_from_slice(&f.to_le_bytes());
            }
            MvtValue::Double(d) => {
                write_tag(buf, 3, 1); // 64-bit fixed
                buf.extend_from_slice(&d.to_le_bytes());
            }
            MvtValue::Int(i) => {
                write_tag(buf, 4, 0); // varint
                write_varint(buf, *i as u64);
            }
            MvtValue::UInt(u) => {
                write_tag(buf, 5, 0); // varint
                write_varint(buf, *u);
            }
            MvtValue::Bool(b) => {
                write_tag(buf, 7, 0); // varint
                write_varint(buf, if *b { 1 } else { 0 });
            }
        }
    }
}

/// Bitmask flags for continuous raster properties
pub const PROP_CELL_INDEX: u16 = 1 << 0;
pub const PROP_CELL_HEX: u16 = 1 << 1;
pub const PROP_RESOLUTION: u16 = 1 << 2;
pub const PROP_MEAN: u16 = 1 << 3;
pub const PROP_SUM: u16 = 1 << 4;
pub const PROP_STDDEV: u16 = 1 << 5;
pub const PROP_COUNT: u16 = 1 << 6;
pub const PROP_MIN: u16 = 1 << 7;
pub const PROP_MAX: u16 = 1 << 8;
pub const PROP_ALL_CONTINUOUS: u16 = (1 << 9) - 1;

/// Bitmask flags for categorical raster properties
pub const PROP_CAT_CELL_INDEX: u16 = 1 << 0;
pub const PROP_CAT_CELL_HEX: u16 = 1 << 1;
pub const PROP_CAT_RESOLUTION: u16 = 1 << 2;
pub const PROP_CAT_MAJORITY: u16 = 1 << 3;
pub const PROP_CAT_MAJORITY_FRACTION: u16 = 1 << 4;
pub const PROP_CAT_DISTINCT_CLASSES: u16 = 1 << 5;
pub const PROP_CAT_ENTROPY: u16 = 1 << 6;
pub const PROP_CAT_COUNT: u16 = 1 << 7;
pub const PROP_ALL_CATEGORICAL: u16 = (1 << 8) - 1;

/// Filter determining which properties are encoded into Mapbox Vector Tile (MVT) protobufs
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PropertyFilter {
    pub grid: GridKind,
    pub continuous_mask: u16,
    pub categorical_mask: u16,
    pub generic_whitelist: Option<rustc_hash::FxHashSet<String>>,
    pub is_custom: bool,
}

impl Default for PropertyFilter {
    fn default() -> Self {
        Self::all()
    }
}

impl PropertyFilter {
    /// Allow all properties (default backwards-compatible behavior)
    pub fn all() -> Self {
        Self {
            grid: GridKind::H3,
            continuous_mask: PROP_ALL_CONTINUOUS,
            categorical_mask: PROP_ALL_CATEGORICAL,
            generic_whitelist: None,
            is_custom: false,
        }
    }

    /// Set the spatial grid system used for cell index/hex property names
    pub fn with_grid(mut self, grid: GridKind) -> Self {
        self.grid = grid;
        self
    }

    /// Parse a comma-delimited whitelist string (e.g. "mean,count" or "majority,entropy")
    pub fn parse(s: &str) -> Self {
        let trimmed = s.trim();
        if trimmed.is_empty() || trimmed == "*" || trimmed.eq_ignore_ascii_case("all") {
            return Self::all();
        }

        let mut cont_mask = 0u16;
        let mut cat_mask = 0u16;
        let mut generic_set = rustc_hash::FxHashSet::default();

        for part in trimmed.split(',') {
            let token = part.trim().to_ascii_lowercase();
            if token.is_empty() {
                continue;
            }
            generic_set.insert(token.clone());

            match token.as_str() {
                "h3_index" | "a5_index" | "s2_index" | "healpix_index" | "index" | "h3" | "a5"
                | "s2" | "healpix" => {
                    cont_mask |= PROP_CELL_INDEX;
                    cat_mask |= PROP_CAT_CELL_INDEX;
                }
                "h3_hex" | "a5_hex" | "s2_hex" | "healpix_hex" | "hex" => {
                    cont_mask |= PROP_CELL_HEX;
                    cat_mask |= PROP_CAT_CELL_HEX;
                }
                "resolution" | "res" => {
                    cont_mask |= PROP_RESOLUTION;
                    cat_mask |= PROP_CAT_RESOLUTION;
                }
                "mean" | "avg" => cont_mask |= PROP_MEAN,
                "sum" | "total" => cont_mask |= PROP_SUM,
                "stddev" | "std" | "variance" => cont_mask |= PROP_STDDEV,
                "count" | "pixel_count" | "pixels" => {
                    cont_mask |= PROP_COUNT;
                    cat_mask |= PROP_CAT_COUNT;
                }
                "min" | "minimum" => cont_mask |= PROP_MIN,
                "max" | "maximum" => cont_mask |= PROP_MAX,
                "majority" | "mode" => cat_mask |= PROP_CAT_MAJORITY,
                "majority_fraction" | "fraction" | "purity" => {
                    cat_mask |= PROP_CAT_MAJORITY_FRACTION
                }
                "distinct_classes" | "unique_classes" | "num_classes" => {
                    cat_mask |= PROP_CAT_DISTINCT_CLASSES
                }
                "entropy" | "shannon_entropy" => cat_mask |= PROP_CAT_ENTROPY,
                _ => {}
            }
        }

        Self {
            grid: GridKind::H3,
            continuous_mask: cont_mask,
            categorical_mask: cat_mask,
            generic_whitelist: Some(generic_set),
            is_custom: true,
        }
    }

    /// [`Self::parse`] for the tiles of a raster, or [`Self::all`] without a list. A name that
    /// raster tiles never have is an error, and so is a list without any name that the
    /// tiles of this kind have: a list may serve both kinds.
    pub fn for_raster(names: Option<&str>, categorical: bool) -> crate::error::Result<Self> {
        let Some(names) = names else {
            return Ok(Self::all());
        };
        let filter = Self::parse(names);
        if !filter.is_custom {
            return Ok(filter);
        }
        let available = if categorical {
            "index, hex, resolution, majority, majority_fraction, distinct_classes, entropy, count"
        } else {
            "index, hex, resolution, mean, sum, stddev, count, min, max"
        };
        let unknown = names.split(',').map(str::trim).find(|name| {
            let one = Self::parse(name);
            !name.is_empty() && one.continuous_mask == 0 && one.categorical_mask == 0
        });
        if let Some(name) = unknown {
            return Err(crate::error::DggsStreamError::InvalidParameter(format!(
                "unknown PMTiles property '{name}': expected some of {available}"
            )));
        }
        let mask = if categorical {
            filter.categorical_mask
        } else {
            filter.continuous_mask
        };
        if mask == 0 {
            return Err(crate::error::DggsStreamError::InvalidParameter(format!(
                "these tiles have none of the properties '{names}': expected some of {available}"
            )));
        }
        Ok(filter)
    }

    #[inline(always)]
    pub fn has_continuous(&self, flag: u16) -> bool {
        (self.continuous_mask & flag) != 0
    }

    #[inline(always)]
    pub fn has_categorical(&self, flag: u16) -> bool {
        (self.categorical_mask & flag) != 0
    }

    #[inline(always)]
    pub fn allows_generic(&self, name: &str) -> bool {
        match &self.generic_whitelist {
            Some(set) => set.contains(&name.to_ascii_lowercase()),
            None => true,
        }
    }

    /// Check if continuous stddev is needed
    #[inline(always)]
    pub fn needs_stddev(&self) -> bool {
        !self.is_custom || self.has_continuous(PROP_STDDEV)
    }

    /// Check if categorical entropy is needed
    #[inline(always)]
    pub fn needs_entropy(&self) -> bool {
        !self.is_custom || self.has_categorical(PROP_CAT_ENTROPY)
    }
}

/// Zero-allocation feature properties supporting fixed continuous/categorical schemas on the stack
#[derive(Debug, Clone)]
pub enum FeatureProperties {
    Continuous {
        cell_id: u64,
        resolution: u8,
        mean: f64,
        sum: f64,
        stddev: f64,
        count: f64,
        min: f64,
        max: f64,
    },
    Categorical {
        cell_id: u64,
        resolution: u8,
        majority: i64,
        majority_fraction: f64,
        distinct_classes: u32,
        entropy: f64,
        count: f64,
    },
    Generic(Vec<(Cow<'static, str>, MvtValue)>),
}

impl Default for FeatureProperties {
    fn default() -> Self {
        FeatureProperties::Generic(Vec::new())
    }
}

impl FeatureProperties {
    #[inline(always)]
    pub fn for_each<F>(&self, f: F)
    where
        F: FnMut(&str, &MvtValue),
    {
        self.for_each_filtered(&PropertyFilter::all(), f);
    }

    #[inline(always)]
    pub fn for_each_filtered<F>(&self, filter: &PropertyFilter, mut f: F)
    where
        F: FnMut(&str, &MvtValue),
    {
        match self {
            FeatureProperties::Continuous {
                cell_id,
                resolution,
                mean,
                sum,
                stddev,
                count,
                min,
                max,
            } => {
                if filter.has_continuous(PROP_CELL_INDEX) {
                    f(filter.grid.index_column_name(), &MvtValue::UInt(*cell_id));
                }
                if filter.has_continuous(PROP_CELL_HEX) {
                    f(
                        filter.grid.hex_column_name(),
                        &MvtValue::from_hex_u64(*cell_id),
                    );
                }
                if filter.has_continuous(PROP_RESOLUTION) {
                    f("resolution", &MvtValue::UInt(*resolution as u64));
                }
                if filter.has_continuous(PROP_MEAN) {
                    f("mean", &MvtValue::Double(*mean));
                }
                if filter.has_continuous(PROP_SUM) {
                    f("sum", &MvtValue::Double(*sum));
                }
                if filter.has_continuous(PROP_STDDEV) {
                    f("stddev", &MvtValue::Double(*stddev));
                }
                if filter.has_continuous(PROP_COUNT) {
                    f("count", &MvtValue::Double(*count));
                }
                if filter.has_continuous(PROP_MIN) {
                    f("min", &MvtValue::Double(*min));
                }
                if filter.has_continuous(PROP_MAX) {
                    f("max", &MvtValue::Double(*max));
                }
            }
            FeatureProperties::Categorical {
                cell_id,
                resolution,
                majority,
                majority_fraction,
                distinct_classes,
                entropy,
                count,
            } => {
                if filter.has_categorical(PROP_CAT_CELL_INDEX) {
                    f(filter.grid.index_column_name(), &MvtValue::UInt(*cell_id));
                }
                if filter.has_categorical(PROP_CAT_CELL_HEX) {
                    f(
                        filter.grid.hex_column_name(),
                        &MvtValue::from_hex_u64(*cell_id),
                    );
                }
                if filter.has_categorical(PROP_CAT_RESOLUTION) {
                    f("resolution", &MvtValue::UInt(*resolution as u64));
                }
                if filter.has_categorical(PROP_CAT_MAJORITY) {
                    f("majority", &MvtValue::Int(*majority));
                }
                if filter.has_categorical(PROP_CAT_MAJORITY_FRACTION) {
                    f("majority_fraction", &MvtValue::Double(*majority_fraction));
                }
                if filter.has_categorical(PROP_CAT_DISTINCT_CLASSES) {
                    f(
                        "distinct_classes",
                        &MvtValue::UInt(*distinct_classes as u64),
                    );
                }
                if filter.has_categorical(PROP_CAT_ENTROPY) {
                    f("entropy", &MvtValue::Double(*entropy));
                }
                if filter.has_categorical(PROP_CAT_COUNT) {
                    f("count", &MvtValue::Double(*count));
                }
            }
            FeatureProperties::Generic(props) => {
                for (k, v) in props {
                    if filter.allows_generic(k.as_ref()) {
                        f(k.as_ref(), v);
                    }
                }
            }
        }
    }
}

impl From<Vec<(Cow<'static, str>, MvtValue)>> for FeatureProperties {
    #[inline(always)]
    fn from(v: Vec<(Cow<'static, str>, MvtValue)>) -> Self {
        FeatureProperties::Generic(v)
    }
}

/// Most points in a feature ring: an H3 boundary (at most 10 vertices) plus a
/// polar cap's two seam crossings and two corners on the map edge.
pub const MAX_FEATURE_POINTS: usize = 14;

/// Planar ring for a cell that encircles a pole, in a space where `x` wraps with
/// `period` over `[x0, x0 + period]` and the pole lies on the line `y = edge_y`:
/// the ring unrolled eastward from `x0` to `x0 + period`, closed along both seam
/// edges and `edge_y`. Returns the points and their count.
fn polar_cap(
    xs: &[f64],
    ys: &[f64],
    x0: f64,
    period: f64,
    edge_y: f64,
) -> ([(f64, f64); MAX_FEATURE_POINTS], usize) {
    let n = xs.len();
    let half = period / 2.0;
    let wrap = |d: f64| {
        if d > half {
            d - period
        } else if d <= -half {
            d + period
        } else {
            d
        }
    };
    // Visit vertices eastward (increasing x).
    let turn: f64 = (0..n).map(|i| wrap(xs[(i + 1) % n] - xs[i])).sum();
    let order = |i: usize| if turn >= 0.0 { i } else { n - 1 - i };
    let x1 = x0 + period;
    // The eastward edge that crosses the seam starts at `k`.
    let k = (0..n)
        .find(|&i| {
            let a = xs[order(i)];
            a + wrap(xs[order((i + 1) % n)] - a) > x1
        })
        .unwrap_or(n - 1);
    let (a, b) = (order(k), order((k + 1) % n));
    let b_x = xs[a] + wrap(xs[b] - xs[a]);
    let t = (x1 - xs[a]) / (b_x - xs[a]);
    let cross_y = ys[a] + t * (ys[b] - ys[a]);

    let mut pts = [(0.0, 0.0); MAX_FEATURE_POINTS];
    let mut len = 0;
    let mut push = |p: (f64, f64)| {
        if len == 0 || pts[len - 1] != p {
            pts[len] = p;
            len += 1;
        }
    };
    push((x0, cross_y));
    for step in 1..=n {
        let i = order((k + step) % n);
        // Vertices exactly on the seam sit on the cap's seam edges.
        let x = match xs[i] {
            v if step == 1 && v == x1 => x0,
            v if step == n && v == x0 => x1,
            v => v,
        };
        push((x, ys[i]));
    }
    push((x1, cross_y));
    push((x1, edge_y));
    push((x0, edge_y));
    (pts, len)
}

/// Reverse `n` tile points in place when their surveyor's-formula area is negative:
/// MVT 2.1 requires exterior rings to have positive area in tile coordinates.
fn orient_exterior(
    px: &mut [i32; MAX_FEATURE_POINTS],
    py: &mut [i32; MAX_FEATURE_POINTS],
    n: usize,
) {
    let area: i64 = (0..n)
        .map(|i| {
            let j = (i + 1) % n;
            px[i] as i64 * py[j] as i64 - px[j] as i64 * py[i] as i64
        })
        .sum();
    if area < 0 {
        px[..n].reverse();
        py[..n].reverse();
    }
}

/// A single feature inside an MVT layer with stack-allocated polygon geometry
#[derive(Debug, Clone)]
pub struct MvtFeature {
    pub id: u64,
    /// Properties
    pub properties: FeatureProperties,
    /// Exterior ring in tile-local [0, 4096] integer coordinates, positive area (MVT 2.1):
    /// up to 10 H3 vertices, or [`MAX_FEATURE_POINTS`] for a polar cap.
    pub polygon_x: [i32; MAX_FEATURE_POINTS],
    pub polygon_y: [i32; MAX_FEATURE_POINTS],
    pub num_points: u8,
    /// Translation of a second exterior ring for a seam-crossing world tile.
    pub wrapped_x_offset: i32,
}

impl MvtFeature {
    /// Construct an MVT feature from normalized Mercator coordinates projected to tile space
    #[inline(always)]
    pub fn from_mercator<P: Into<FeatureProperties>>(
        id: u64,
        vertices: &[MercatorPoint],
        z: u8,
        tx: u32,
        ty: u32,
        extent: u32,
        properties: P,
    ) -> Self {
        let n = (1u32 << z) as f64;
        let extent_f = extent as f64;
        let tile_x_min = (tx as f64) / n;
        let tile_y_min = (ty as f64) / n;
        let tile_span = 1.0 / n;

        let count = vertices.len().min(10);
        let mut ux = [0.0f64; 10];
        let mut encircles_pole = false;
        let mut min_raw_x = f64::INFINITY;
        let mut max_raw_x = f64::NEG_INFINITY;
        for (i, v) in vertices.iter().take(count).enumerate() {
            ux[i] = v.x;
            min_raw_x = min_raw_x.min(v.x);
            max_raw_x = max_raw_x.max(v.x);
        }

        // Antimeridian unwrapping: if vertex Mercator x jumps across 0.0 / 1.0
        // (and does not encircle a pole), unwrap consecutive vertices and align
        // the ring to the target tile's branch.
        if count > 0 && max_raw_x - min_raw_x > 0.5 {
            let mut min_ux = ux[0];
            let mut max_ux = ux[0];
            for i in 1..count {
                let mut x = ux[i];
                while x - ux[i - 1] > 0.5 {
                    x -= 1.0;
                }
                while x - ux[i - 1] < -0.5 {
                    x += 1.0;
                }
                ux[i] = x;
                min_ux = min_ux.min(x);
                max_ux = max_ux.max(x);
            }
            if max_ux - min_ux < 0.5 {
                let mid_ux = 0.5 * (min_ux + max_ux);
                let tile_center_x = tile_x_min + 0.5 * tile_span;
                let shift = if mid_ux - tile_center_x > 0.5 {
                    -1.0
                } else if mid_ux - tile_center_x < -0.5 {
                    1.0
                } else {
                    0.0
                };
                for x in &mut ux[..count] {
                    *x += shift;
                }
            } else {
                encircles_pole = true;
            }
        }

        let mut px = [0i32; MAX_FEATURE_POINTS];
        let mut py = [0i32; MAX_FEATURE_POINTS];
        let to_tile = |x: f64, y: f64| {
            (
                ((x - tile_x_min) / tile_span * extent_f).round() as i32,
                ((y - tile_y_min) / tile_span * extent_f).round() as i32,
            )
        };
        if encircles_pole {
            // The ring circles a pole: close it along the map's top or bottom edge.
            let (mut xs, mut ys) = ([0.0f64; 10], [0.0f64; 10]);
            for (i, v) in vertices.iter().take(count).enumerate() {
                (xs[i], ys[i]) = (v.x, v.y);
            }
            let north = ys[..count].iter().sum::<f64>() < 0.5 * (count as f64);
            let edge_y = if north { 0.0 } else { 1.0 };
            let (pts, n) = polar_cap(&xs[..count], &ys[..count], 0.0, 1.0, edge_y);
            for (i, &(x, y)) in pts[..n].iter().enumerate() {
                (px[i], py[i]) = to_tile(x, y);
            }
            orient_exterior(&mut px, &mut py, n);
            return Self {
                id,
                properties: properties.into(),
                polygon_x: px,
                polygon_y: py,
                num_points: n as u8,
                wrapped_x_offset: 0,
            };
        }

        let wrapped_x_offset = if z == 0 && max_raw_x - min_raw_x > 0.5 {
            let lo = ux[..count].iter().copied().fold(f64::INFINITY, f64::min);
            let hi = ux[..count]
                .iter()
                .copied()
                .fold(f64::NEG_INFINITY, f64::max);
            if hi - lo < 0.5 && lo < 0.0 {
                extent as i32
            } else if hi - lo < 0.5 && hi > 1.0 {
                -(extent as i32)
            } else {
                0
            }
        } else {
            0
        };

        for (i, v) in vertices.iter().take(count).enumerate() {
            (px[i], py[i]) = to_tile(ux[i], v.y);
        }
        orient_exterior(&mut px, &mut py, count);

        Self {
            id,
            properties: properties.into(),
            polygon_x: px,
            polygon_y: py,
            num_points: count as u8,
            wrapped_x_offset,
        }
    }
}

///// Mapbox Vector Tile layer builder
pub struct MvtLayer {
    pub name: String,
    pub extent: u32,
    pub features: Vec<MvtFeature>,
    pub property_filter: PropertyFilter,
    pub seen_ids: HashSet<u64, CellIdBuildHasher>,
}

impl MvtLayer {
    /// Create a new MVT layer with extent 4096 (standard vector tile grid)
    pub fn new(name: &str) -> Self {
        Self {
            name: name.to_string(),
            extent: 4096,
            features: Vec::new(),
            property_filter: PropertyFilter::all(),
            seen_ids: HashSet::default(),
        }
    }

    /// Create a new MVT layer with a custom property whitelist filter
    pub fn with_filter(name: &str, filter: PropertyFilter) -> Self {
        Self {
            name: name.to_string(),
            extent: 4096,
            features: Vec::new(),
            property_filter: filter,
            seen_ids: HashSet::default(),
        }
    }

    /// Add an MVT feature and record its ID in seen_ids
    #[inline(always)]
    pub fn add_feature(&mut self, feature: MvtFeature) {
        self.seen_ids.insert(feature.id);
        self.features.push(feature);
    }

    /// Add an MVT feature if not already present in this layer in O(1) time
    #[inline(always)]
    pub fn add_or_merge_feature(&mut self, feature: MvtFeature) {
        if !self.seen_ids.insert(feature.id) {
            return;
        }
        self.features.push(feature);
    }

    /// Add a grid cell feature with precalculated normalized Mercator coordinates
    pub fn add_cell_mercator<P: Into<FeatureProperties>>(
        &mut self,
        id: u64,
        vertices: &[MercatorPoint],
        z: u8,
        tx: u32,
        ty: u32,
        properties: P,
    ) {
        if vertices.len() < 3 {
            return;
        }

        self.seen_ids.insert(id);
        self.features.push(MvtFeature::from_mercator(
            id,
            vertices,
            z,
            tx,
            ty,
            self.extent,
            properties,
        ));
    }

    /// Add a parent grid cell feature in the layer if not already present, avoiding duplicate polygons
    pub fn add_or_merge_cell_mercator<P: Into<FeatureProperties>>(
        &mut self,
        id: u64,
        vertices: &[MercatorPoint],
        z: u8,
        tx: u32,
        ty: u32,
        properties: P,
    ) {
        if !self.seen_ids.insert(id) {
            return;
        }
        if vertices.len() < 3 {
            return;
        }
        self.features.push(MvtFeature::from_mercator(
            id,
            vertices,
            z,
            tx,
            ty,
            self.extent,
            properties,
        ));
    }

    /// Add a grid cell feature with its boundary vertices converted to tile [0, 4096] coordinates
    #[allow(clippy::too_many_arguments)]
    pub fn add_cell(
        &mut self,
        id: u64,
        vertices: &[LatLng],
        tile_min_lon: f64,
        tile_max_lon: f64,
        tile_min_lat: f64,
        tile_max_lat: f64,
        properties: Vec<(Cow<'static, str>, MvtValue)>,
    ) {
        if vertices.len() < 3 {
            return;
        }

        let extent_f = self.extent as f64;
        let lon_span = tile_max_lon - tile_min_lon;
        let lat_span = tile_max_lat - tile_min_lat;

        if lon_span <= 0.0 || lat_span <= 0.0 {
            return;
        }

        let max_lat_rad = tile_max_lat.to_radians();
        let min_lat_rad = tile_min_lat.to_radians();
        let y_merc_top =
            (1.0 - (max_lat_rad.tan() + 1.0 / max_lat_rad.cos()).ln() / std::f64::consts::PI) / 2.0;
        let y_merc_bottom =
            (1.0 - (min_lat_rad.tan() + 1.0 / min_lat_rad.cos()).ln() / std::f64::consts::PI) / 2.0;
        let merc_span = y_merc_bottom - y_merc_top;

        let count = vertices.len().min(10);
        let mut ulng = [0.0f64; 10];
        let mut min_raw_lng = f64::INFINITY;
        let mut max_raw_lng = f64::NEG_INFINITY;
        for (i, v) in vertices.iter().take(count).enumerate() {
            let lng = v.lng();
            ulng[i] = lng;
            min_raw_lng = min_raw_lng.min(lng);
            max_raw_lng = max_raw_lng.max(lng);
        }

        if count > 0 && max_raw_lng - min_raw_lng > 180.0 {
            let mut min_u = ulng[0];
            let mut max_u = ulng[0];
            for i in 1..count {
                let mut l = ulng[i];
                while l - ulng[i - 1] > 180.0 {
                    l -= 360.0;
                }
                while l - ulng[i - 1] < -180.0 {
                    l += 360.0;
                }
                ulng[i] = l;
                min_u = min_u.min(l);
                max_u = max_u.max(l);
            }
            if max_u - min_u < 180.0 {
                let mid_u = 0.5 * (min_u + max_u);
                let tile_center_lon = 0.5 * (tile_min_lon + tile_max_lon);
                let shift = if mid_u - tile_center_lon > 180.0 {
                    -360.0
                } else if mid_u - tile_center_lon < -180.0 {
                    360.0
                } else {
                    0.0
                };
                for l in &mut ulng[..count] {
                    *l += shift;
                }
            } else {
                // The ring circles a pole; it becomes a polar cap below.
                for (i, v) in vertices.iter().take(count).enumerate() {
                    ulng[i] = v.lng();
                }
            }
        }

        let to_px = |lng: f64| ((lng - tile_min_lon) / lon_span * extent_f).round() as i32;
        let to_py = |lat: f64| {
            let lat_clamped = lat.clamp(-85.05112878, 85.05112878);
            let lat_rad = lat_clamped.to_radians();
            let y_merc =
                (1.0 - (lat_rad.tan() + 1.0 / lat_rad.cos()).ln() / std::f64::consts::PI) / 2.0;
            if merc_span > 0.0 {
                ((y_merc - y_merc_top) / merc_span * extent_f).round() as i32
            } else {
                ((tile_max_lat - lat) / lat_span * extent_f).round() as i32
            }
        };
        let mut px = [0i32; MAX_FEATURE_POINTS];
        let mut py = [0i32; MAX_FEATURE_POINTS];

        let encircles_pole = count > 0 && {
            let lo = ulng[..count].iter().copied().fold(f64::INFINITY, f64::min);
            let hi = ulng[..count]
                .iter()
                .copied()
                .fold(f64::NEG_INFINITY, f64::max);
            hi - lo > 180.0
        };
        if encircles_pole {
            let mut lats = [0.0f64; 10];
            for (i, v) in vertices.iter().take(count).enumerate() {
                lats[i] = v.lat();
            }
            let north = lats[..count].iter().sum::<f64>() > 0.0;
            let edge = if north { 90.0 } else { -90.0 };
            let (pts, n) = polar_cap(&ulng[..count], &lats[..count], -180.0, 360.0, edge);
            for (i, &(lng, lat)) in pts[..n].iter().enumerate() {
                (px[i], py[i]) = (to_px(lng), to_py(lat));
            }
            orient_exterior(&mut px, &mut py, n);
            self.seen_ids.insert(id);
            self.features.push(MvtFeature {
                id,
                properties: properties.into(),
                polygon_x: px,
                polygon_y: py,
                num_points: n as u8,
                wrapped_x_offset: 0,
            });
            return;
        }

        for (i, v) in vertices.iter().take(count).enumerate() {
            (px[i], py[i]) = (to_px(ulng[i]), to_py(v.lat()));
        }
        orient_exterior(&mut px, &mut py, count);

        // A world tile needs the ring on both sides of the dateline, just as
        // in MvtFeature::from_mercator. Smaller tiles use only their own branch.
        let wrapped_x_offset = if (lon_span - 360.0).abs() < 1e-9 {
            let lo = ulng[..count].iter().copied().fold(f64::INFINITY, f64::min);
            let hi = ulng[..count]
                .iter()
                .copied()
                .fold(f64::NEG_INFINITY, f64::max);
            if hi - lo < 180.0 && lo < tile_min_lon {
                self.extent as i32
            } else if hi - lo < 180.0 && hi > tile_max_lon {
                -(self.extent as i32)
            } else {
                0
            }
        } else {
            0
        };

        self.seen_ids.insert(id);
        self.features.push(MvtFeature {
            id,
            properties: properties.into(),
            polygon_x: px,
            polygon_y: py,
            num_points: count as u8,
            wrapped_x_offset,
        });
    }

    /// Encode this layer and its features into MVT Protobuf binary bytes
    pub fn encode(&self) -> Vec<u8> {
        let mut key_map: rustc_hash::FxHashMap<Cow<'static, str>, u32> =
            rustc_hash::FxHashMap::default();
        let mut val_map: rustc_hash::FxHashMap<MvtValue, u32> = rustc_hash::FxHashMap::default();
        let mut keys: Vec<String> = Vec::new();
        let mut values: Vec<MvtValue> = Vec::new();

        // Reusable scratch buffers across features
        let mut tag_bytes: Vec<u8> = Vec::with_capacity(64);
        let mut geom_bytes: Vec<u8> = Vec::with_capacity(128);
        let mut feat_buf: Vec<u8> = Vec::with_capacity(256);
        let mut all_features_buf: Vec<u8> = Vec::with_capacity(self.features.len() * 128);

        for feat in &self.features {
            tag_bytes.clear();
            feat.properties
                .for_each_filtered(&self.property_filter, |k, v| {
                    let key_idx = match key_map.get(k) {
                        Some(&idx) => idx,
                        None => {
                            let idx = keys.len() as u32;
                            keys.push(k.to_string());
                            key_map.insert(Cow::Owned(k.to_string()), idx);
                            idx
                        }
                    };
                    let val_idx = if GridKind::from_cell_column_name(k).is_some() {
                        let idx = values.len() as u32;
                        values.push(v.clone());
                        idx
                    } else {
                        match val_map.get(v) {
                            Some(&idx) => idx,
                            None => {
                                let idx = values.len() as u32;
                                values.push(v.clone());
                                val_map.insert(v.clone(), idx);
                                idx
                            }
                        }
                    };
                    write_varint(&mut tag_bytes, key_idx as u64);
                    write_varint(&mut tag_bytes, val_idx as u64);
                });

            // Encode geometry commands: MoveTo(1) -> LineTo(N-1) -> ClosePath(1) directly to geom_bytes
            geom_bytes.clear();
            if feat.num_points >= 3 {
                // MVT's cursor persists across rings, including ClosePath.
                let mut prev_x = 0;
                let mut prev_y = 0;
                let offsets = [0, feat.wrapped_x_offset];
                let ring_count = if feat.wrapped_x_offset == 0 { 1 } else { 2 };
                for &offset in &offsets[..ring_count] {
                    let p0_x = feat.polygon_x[0] + offset;
                    let p0_y = feat.polygon_y[0];
                    write_varint(&mut geom_bytes, ((CMD_MOVE_TO & 0x7) | (1 << 3)) as u64);
                    write_varint(&mut geom_bytes, zigzag_encode(p0_x - prev_x) as u64);
                    write_varint(&mut geom_bytes, zigzag_encode(p0_y - prev_y) as u64);
                    write_varint(
                        &mut geom_bytes,
                        ((CMD_LINE_TO & 0x7) | (((feat.num_points - 1) as u32) << 3)) as u64,
                    );
                    prev_x = p0_x;
                    prev_y = p0_y;
                    for i in 1..feat.num_points as usize {
                        let px = feat.polygon_x[i] + offset;
                        let py = feat.polygon_y[i];
                        write_varint(&mut geom_bytes, zigzag_encode(px - prev_x) as u64);
                        write_varint(&mut geom_bytes, zigzag_encode(py - prev_y) as u64);
                        prev_x = px;
                        prev_y = py;
                    }
                    write_varint(&mut geom_bytes, ((CMD_CLOSE_PATH & 0x7) | (1 << 3)) as u64);
                }
            }

            // Serialize feature protobuf into feat_buf
            feat_buf.clear();
            if feat.id != 0 {
                write_tag(&mut feat_buf, 1, 0);
                write_varint(&mut feat_buf, feat.id);
            }
            // Tags (field 2)
            if !tag_bytes.is_empty() {
                write_tag(&mut feat_buf, 2, 2);
                write_varint(&mut feat_buf, tag_bytes.len() as u64);
                feat_buf.extend_from_slice(&tag_bytes);
            }
            // Geom type = 3 (POLYGON)
            write_tag(&mut feat_buf, 3, 0);
            write_varint(&mut feat_buf, 3);
            // Geometry command sequence (field 4)
            if !geom_bytes.is_empty() {
                write_tag(&mut feat_buf, 4, 2);
                write_varint(&mut feat_buf, geom_bytes.len() as u64);
                feat_buf.extend_from_slice(&geom_bytes);
            }

            // Append feature to all_features_buf with layer field 2 tag
            write_tag(&mut all_features_buf, 2, 2);
            write_varint(&mut all_features_buf, feat_buf.len() as u64);
            all_features_buf.extend_from_slice(&feat_buf);
        }

        // 2. Build Layer Message
        let mut layer_buf = Vec::with_capacity(all_features_buf.len() + 1024);
        // Version 2
        write_tag(&mut layer_buf, 15, 0);
        write_varint(&mut layer_buf, 2);
        // Name (field 1)
        write_string_field(&mut layer_buf, 1, &self.name);
        // Features (field 2)
        layer_buf.extend_from_slice(&all_features_buf);
        // Keys (field 3)
        for k in keys {
            write_string_field(&mut layer_buf, 3, &k);
        }
        // Values (field 4)
        let mut val_bytes = Vec::with_capacity(32);
        for v in values {
            val_bytes.clear();
            v.write_to(&mut val_bytes);
            write_tag(&mut layer_buf, 4, 2);
            write_varint(&mut layer_buf, val_bytes.len() as u64);
            layer_buf.extend_from_slice(&val_bytes);
        }
        // Extent (field 5)
        write_tag(&mut layer_buf, 5, 0);
        write_varint(&mut layer_buf, self.extent as u64);

        // 3. Wrap in Tile Message (field 3 = layers)
        let mut tile_buf = Vec::with_capacity(layer_buf.len() + 16);
        write_tag(&mut tile_buf, 3, 2);
        write_varint(&mut tile_buf, layer_buf.len() as u64);
        tile_buf.extend_from_slice(&layer_buf);

        tile_buf
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Regression test: fast_hex_u64 writes digits right-aligned, but HexStr
    // consumers read buf[..len] — a leading NUL and a dropped last digit was
    // previously written into every h3_hex property.
    #[test]
    fn hex_value_contains_full_left_aligned_index() {
        let v = MvtValue::from_hex_u64(0x8828308281fffff);
        assert_eq!(v, MvtValue::String("8828308281fffff".to_string()));

        let mut buf = Vec::new();
        v.write_to(&mut buf);
        // tag (0x0A) + length (15) + the 15 ASCII digits, no NUL padding.
        assert_eq!(buf[0], 0x0A);
        assert_eq!(buf[1], 15);
        assert_eq!(&buf[2..], b"8828308281fffff");
    }

    #[test]
    fn polar_cap_crosses_the_seam_between_its_two_vertices() {
        // The edge from 110 E to 160 W meets the seam 70 of its 90 degrees along.
        let cross_y = 82.0 + 2.0 * 70.0 / 90.0;
        let expected = [
            (-180.0, cross_y),
            (-160.0, 84.0),
            (-70.0, 86.0),
            (20.0, 80.0),
            (110.0, 82.0),
            (180.0, cross_y),
            (180.0, 90.0),
            (-180.0, 90.0),
        ];
        let mut xs = [20.0, 110.0, -160.0, -70.0];
        let mut ys = [80.0, 82.0, 84.0, 86.0];
        for _winding in 0..2 {
            let (points, len) = polar_cap(&xs, &ys, -180.0, 360.0, 90.0);
            assert_eq!(len, expected.len());
            for (got, want) in points.iter().zip(expected) {
                assert!(
                    (got.0 - want.0).abs() < 1e-9 && (got.1 - want.1).abs() < 1e-9,
                    "{got:?} instead of {want:?}"
                );
            }
            xs.reverse();
            ys.reverse();
        }
    }

    #[test]
    fn hex_value_handles_zero_and_max_indices() {
        assert_eq!(MvtValue::from_hex_u64(0), MvtValue::String("0".into()));
        assert_eq!(
            MvtValue::from_hex_u64(u64::MAX),
            MvtValue::String("ffffffffffffffff".into())
        );
    }
}
