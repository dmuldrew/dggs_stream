//! Adaptive-resolution k-anonymity rollups over DGGS cells.
//!
//! Instead of dropping every sparse cell below `k` or coarsening an entire map to one low
//! resolution, [`rollup_k_anonymous_stream`](crate::anonymize::rollup_k_anonymous_stream)
//! tracks distinct entities per cell with a compact monoid
//! ([`CappedEntitySet`](crate::anonymize::CappedEntitySet)) and iteratively rolls sparse cells
//! up to their immediate DGGS parents ([`GridKind::immediate_parent`](crate::grid::GridKind::immediate_parent))
//! down to `min_resolution`, merging exact partial states
//! ([`ContinuousAccumulator`](crate::aggregator::ContinuousAccumulator) /
//! [`CategoricalAccumulator`](crate::aggregator::CategoricalAccumulator)).

use std::borrow::Borrow;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};

use crate::aggregator::multi_horizon::{
    decode_partial_state, encode_partial_state, spill::table_bytes, AccumulatorMerge,
    MultiCategoricalRecord, MultiContinuousRecord, PartialState, QuantileTarget,
};
use crate::aggregator::{CategoricalAccumulator, ContinuousAccumulator, OutputPolicy};
use crate::columnar::{
    ArrowDataType, ColumnArray, ColumnField, ColumnSchema, PartialScanKind, RecordBatch,
    PARTIAL_STATE_COLUMN,
};
use crate::error::{DggsStreamError, Result};
use crate::grid::GridKind;
use crate::points::{
    PointKind, DEFAULT_AGGREGATION_BUDGET_BYTES, LAT_COLUMN, LON_COLUMN, VALUE_COLUMN,
    WEIGHT_COLUMN,
};

/// Default column name holding the serialized [`CappedEntitySet`] in partial batches.
pub const ENTITY_STATE_COLUMN: &str = "entity_state";

/// Default column name holding the entity identifier in point or pre-indexed cell batches.
pub const ENTITY_COLUMN: &str = "entity";

const ENTITY_MAGIC: &[u8; 4] = b"DGGE";
const ENTITY_VERSION: u8 = 2;
const ENTITY_HEADER_LEN: usize = 15;
const FNV1A_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV1A_PRIME: u64 = 0x0000_0100_0000_01b3;

type F64Col<'a> = (&'a [f64], Option<&'a [bool]>);
type CellMap<A> = FxHashMap<(u8, u64), (A, CappedEntitySet)>;

#[inline]
fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[inline]
fn hash_entity_str(s: &str) -> u64 {
    let mut h = FNV1A_OFFSET_BASIS;
    for &b in s.as_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(FNV1A_PRIME);
    }
    splitmix64(h)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum EntityKind {
    Hashed = 0,
    Integer = 1,
    Text = 2,
}

fn check_kind(seen: &mut Option<EntityKind>, kind: EntityKind) -> Result<()> {
    if seen.replace(kind).is_some_and(|previous| previous != kind) {
        return Err(DggsStreamError::InvalidParameter(
            "incompatible entity types across workers or batches".into(),
        ));
    }
    Ok(())
}

// Keep small counters compact. Promote once to avoid quadratic shifts at large k.
const SMALL_LIMIT: usize = 128;
#[derive(Debug, Clone, PartialEq, Eq)]
enum Hashes {
    Small(Vec<u64>),
    Large(Box<FxHashSet<u64>>),
}

impl Hashes {
    fn len(&self) -> usize {
        match self {
            Self::Small(v) => v.len(),
            Self::Large(h) => h.len(),
        }
    }
    fn iter(&self) -> impl Iterator<Item = &u64> {
        let (small, large) = match self {
            Self::Small(v) => (Some(v), None),
            Self::Large(h) => (None, Some(h.as_ref())),
        };
        small
            .into_iter()
            .flatten()
            .chain(large.into_iter().flatten())
    }
}

/// Deterministic, mergeable distinct-entity counter. Saturated cells release their hashes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CappedEntitySet {
    limit: u32,
    kind: EntityKind,
    hashes: Hashes,
    saturated: bool,
}

impl CappedEntitySet {
    /// Construct an empty entity set with saturation cap `limit` (`>= 1`).
    pub fn new(limit: u32) -> Result<Self> {
        if limit == 0 {
            return Err(DggsStreamError::InvalidParameter(
                "entity set limit k must be at least 1".into(),
            ));
        }
        Ok(Self {
            limit,
            kind: EntityKind::Hashed,
            hashes: Hashes::Small(Vec::new()),
            saturated: false,
        })
    }

    /// Mark the set dense and release its hash buffer: a saturated set never reads it.
    fn saturate(&mut self) {
        self.saturated = true;
        self.hashes = Hashes::Small(Vec::new());
    }

    /// Estimated heap storage owned by the set.
    pub fn heap_bytes(&self) -> usize {
        match &self.hashes {
            Hashes::Small(v) => v.capacity() * size_of::<u64>(),
            Hashes::Large(h) => size_of::<FxHashSet<u64>>() + table_bytes::<u64, ()>(h.capacity()),
        }
    }

    /// Configured saturation cap.
    pub fn limit(&self) -> u32 {
        self.limit
    }

    /// Insert one hashed entity identifier.
    pub fn insert(&mut self, hash: u64) {
        if self.saturated {
            return;
        }
        match &mut self.hashes {
            Hashes::Small(v) => {
                let Err(pos) = v.binary_search(&hash) else {
                    return;
                };
                v.insert(pos, hash);
                if v.len() > SMALL_LIMIT {
                    self.hashes = Hashes::Large(Box::new(v.iter().copied().collect()));
                }
            }
            Hashes::Large(h) => {
                h.insert(hash);
            }
        }
        if self.hashes.len() >= self.limit as usize {
            self.saturate();
        }
    }

    /// Whether at least `k` distinct entities have been observed.
    ///
    /// Fails if `k == 0` or if this set was capped below `k` (`limit < k`).
    pub fn meets(&self, k: u32) -> Result<bool> {
        if k == 0 {
            return Err(DggsStreamError::InvalidParameter(
                "k-anonymity threshold k must be at least 1".into(),
            ));
        }
        if self.limit < k {
            return Err(DggsStreamError::InvalidParameter(format!(
                "entity_state was built with cap limit {} < requested k {}",
                self.limit, k
            )));
        }
        Ok(self.saturated || self.hashes.len() >= k as usize)
    }

    /// Approximate lower bound on distinct entities tracked (`hashes.len()`, or `limit` if
    /// saturated).
    pub fn distinct_at_least(&self) -> u32 {
        if self.saturated {
            self.limit
        } else {
            self.hashes.len() as u32
        }
    }

    /// Merge `other` into `self` under `target_limit`.
    pub fn merge(&mut self, other: &Self, target_limit: u32) -> Result<()> {
        if target_limit == 0 {
            return Err(DggsStreamError::InvalidParameter(
                "target k-anonymity limit must be at least 1".into(),
            ));
        }
        if self.limit < target_limit || other.limit < target_limit {
            return Err(DggsStreamError::InvalidParameter(format!(
                "cannot merge entity_state built with limit {} and {} under target k {}",
                self.limit, other.limit, target_limit
            )));
        }
        if self.distinct_at_least() == 0 {
            self.kind = other.kind;
        } else if other.distinct_at_least() > 0 && self.kind != other.kind {
            return Err(DggsStreamError::InvalidParameter(
                "incompatible entity types".into(),
            ));
        }
        self.limit = target_limit;
        if self.distinct_at_least() >= target_limit || other.distinct_at_least() >= target_limit {
            self.saturate();
        } else {
            for &hash in other.hashes.iter() {
                self.insert(hash);
                if self.saturated {
                    break;
                }
            }
        }
        Ok(())
    }

    /// Encode this entity set into compact bytes (`DGGE` format).
    pub fn encode(&self) -> Vec<u8> {
        let count = if self.saturated {
            0u32
        } else {
            self.hashes.len() as u32
        };
        let mut out = Vec::with_capacity(ENTITY_HEADER_LEN + 8 * count as usize);
        out.extend_from_slice(ENTITY_MAGIC);
        out.push(ENTITY_VERSION);
        out.push(self.kind as u8);
        out.extend_from_slice(&self.limit.to_le_bytes());
        out.push(u8::from(self.saturated));
        out.extend_from_slice(&count.to_le_bytes());
        if !self.saturated {
            let mut sorted;
            let values = match &self.hashes {
                Hashes::Small(v) => v,
                Hashes::Large(h) => {
                    sorted = h.iter().copied().collect::<Vec<_>>();
                    sorted.sort_unstable();
                    &sorted
                }
            };
            for &h in values {
                out.extend_from_slice(&h.to_le_bytes());
            }
        }
        out
    }

    /// Decode and validate a [`CappedEntitySet`] serialized with [`Self::encode`].
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let invalid =
            |why: &str| DggsStreamError::InvalidParameter(format!("invalid entity_state: {why}"));
        let Some(rest) = bytes.strip_prefix(ENTITY_MAGIC.as_slice()) else {
            return Err(invalid("missing DGGE prefix"));
        };
        if rest.len() < ENTITY_HEADER_LEN - ENTITY_MAGIC.len() {
            return Err(invalid("truncated header"));
        }
        let version = rest[0];
        if version != ENTITY_VERSION {
            return Err(invalid(&format!("unsupported version {version}")));
        }
        let kind = match rest[1] {
            0 => EntityKind::Hashed,
            1 => EntityKind::Integer,
            2 => EntityKind::Text,
            _ => return Err(invalid("unknown entity type")),
        };
        let rest = &rest[1..];
        let limit = u32::from_le_bytes(rest[1..5].try_into().expect("4-byte slice"));
        if limit == 0 {
            return Err(invalid("limit must be at least 1"));
        }
        let sat_byte = rest[5];
        if sat_byte > 1 {
            return Err(invalid(&format!("invalid saturated flag {sat_byte}")));
        }
        let saturated = sat_byte == 1;
        let count = u32::from_le_bytes(rest[6..10].try_into().expect("4-byte slice"));
        let body = &rest[10..];
        let expected_body = (count as usize)
            .checked_mul(8)
            .ok_or_else(|| invalid("count overflow"))?;
        if body.len() != expected_body {
            return Err(invalid(&format!(
                "expected {expected_body} hash bytes for count {count}, got {}",
                body.len()
            )));
        }
        if saturated && count != 0 {
            return Err(invalid("saturated entity_state must have count 0"));
        }
        if !saturated && count >= limit {
            return Err(invalid(&format!(
                "unsaturated count {count} must be strictly less than limit {limit}"
            )));
        }
        let mut hashes = Vec::with_capacity(count as usize);
        let mut prev: Option<u64> = None;
        for &chunk in body.as_chunks::<8>().0 {
            let h = u64::from_le_bytes(chunk);
            if let Some(p) = prev {
                if h <= p {
                    return Err(invalid("entity hashes are not strictly increasing"));
                }
            }
            prev = Some(h);
            hashes.push(h);
        }
        Ok(Self {
            limit,
            kind,
            hashes: if hashes.len() > SMALL_LIMIT {
                Hashes::Large(Box::new(hashes.into_iter().collect()))
            } else {
                Hashes::Small(hashes)
            },
            saturated,
        })
    }
}

/// How mixed-resolution siblings are handled when rolling sparse cells up to their parent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RollupMode {
    /// Strict non-overlapping partition: if any non-empty child has `< k` distinct entities
    /// (or points were directly recorded at the parent), collapse all children into the parent.
    /// Guarantees zero differencing leakage and an index-disjoint output (no emitted cell is
    /// another's ancestor). On S2 and HEALPix, whose children tile their parent, the
    /// polygons are disjoint too; on H3 and A5, whose children cross the parent boundary, a
    /// fine cell kept beside a coarse cell from another branch can overlap it geometrically.
    #[default]
    Collapse,
    /// Keep dense (`>= k`) children at fine resolution. If *any* sparse sibling is present,
    /// roll all sparse siblings only if none is isolated: in practice, drop sparse siblings
    /// when a dense sibling already emits separately, while still rolling up parents whose
    /// non-empty children are all sparse. Index-disjoint (see [`RollupMode::Collapse`] for
    /// polygon overlap on H3 and A5) and no single-child differencing leak.
    PreserveDense,
}

impl RollupMode {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "collapse" | "disjoint" => Some(Self::Collapse),
            "preserve_dense" => Some(Self::PreserveDense),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Collapse => "collapse",
            Self::PreserveDense => "preserve_dense",
        }
    }
}

/// Configuration for [`rollup_k_anonymous_stream`].
#[derive(Debug, Clone)]
pub struct RollupConfig {
    pub grid: GridKind,
    /// Minimum distinct entities required per emitted cell (`>= 1`).
    pub k: u32,
    /// Coarsest resolution allowed during rollup (required unless `partial == true`).
    pub min_resolution: Option<u8>,
    /// Target fine resolution when ingesting raw `(lon, lat)` point rows.
    pub resolution: Option<u8>,
    /// Aggregation kind (`Continuous` or `Categorical`). `None` infers from partial states
    /// or defaults to `Continuous` for raw/pre-indexed inputs.
    pub kind: Option<PointKind>,
    /// Quantile columns for finalized continuous output.
    pub quantiles: Vec<QuantileTarget>,
    /// Rollup policy when a parent has both dense and sparse children.
    pub mode: RollupMode,
    /// Emit `(resolution, <grid>_index, partial_state, entity_state)` without rolling up.
    pub partial: bool,
    /// Estimated live input aggregation budget and maximum serialized partial row size.
    pub aggregation_budget_bytes: usize,
    /// Maximum rows per output [`RecordBatch`].
    pub batch_size: usize,
}

impl RollupConfig {
    pub fn new(grid: GridKind, k: u32) -> Self {
        Self {
            grid,
            k,
            min_resolution: None,
            resolution: None,
            kind: None,
            quantiles: Vec::new(),
            mode: RollupMode::default(),
            partial: false,
            aggregation_budget_bytes: DEFAULT_AGGREGATION_BUDGET_BYTES,
            batch_size: 8192,
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.k == 0 {
            return Err(DggsStreamError::InvalidParameter(
                "k must be at least 1".into(),
            ));
        }
        let max = self.grid.max_resolution();
        if self.partial {
            if self.min_resolution.is_some() {
                return Err(DggsStreamError::InvalidParameter(
                    "min_resolution cannot be combined with partial=True; roll up on the final call"
                        .into(),
                ));
            }
        } else {
            let min_res = self.min_resolution.ok_or_else(|| {
                DggsStreamError::InvalidParameter(
                    "min_resolution is required unless partial=True".into(),
                )
            })?;
            if min_res > max {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "min_resolution {min_res} is outside {}'s range 0..={max}",
                    self.grid.label()
                )));
            }
        }
        if let Some(res) = self.resolution {
            if res > max {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "resolution {res} is outside {}'s range 0..={max}",
                    self.grid.label()
                )));
            }
            if let Some(min_res) = self.min_resolution {
                if res < min_res {
                    return Err(DggsStreamError::InvalidParameter(format!(
                        "resolution ({res}) must be >= min_resolution ({min_res})"
                    )));
                }
            }
        }
        if self.kind == Some(PointKind::Categorical) && !self.quantiles.is_empty() {
            return Err(DggsStreamError::InvalidParameter(
                "quantiles apply to continuous rollups only".into(),
            ));
        }
        if self.batch_size == 0 {
            return Err(DggsStreamError::InvalidParameter(
                "batch_size must be positive".into(),
            ));
        }
        Ok(())
    }
}

/// Summary statistics recorded by [`rollup_k_anonymous_stream`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RollupStats {
    pub input_cells: u64,
    pub output_cells: u64,
    pub rolled_up_cells: u64,
    pub suppressed_cells: u64,
    pub suppressed_points: f64,
    pub skipped_points: u64,
}

/// Output schema for two-stage entity-tracked partials:
/// `(resolution: UInt8, <grid>_index: UInt64, partial_state: Binary, entity_state: Binary)`.
pub fn entity_partial_state_schema(grid: GridKind) -> ColumnSchema {
    ColumnSchema::new(vec![
        ColumnField::new("resolution", ArrowDataType::UInt8, false),
        ColumnField::new(grid.index_column_name(), ArrowDataType::UInt64, false),
        ColumnField::new(PARTIAL_STATE_COLUMN, ArrowDataType::Binary, false),
        ColumnField::new(ENTITY_STATE_COLUMN, ArrowDataType::Binary, false),
    ])
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InputShape {
    Partial,
    PreIndexed,
    RawPoints,
}

fn classify_batch(batch: &RecordBatch, grid: GridKind) -> Result<InputShape> {
    let has_partial = batch.column_by_name(PARTIAL_STATE_COLUMN).is_some();
    let has_entity_state = batch.column_by_name(ENTITY_STATE_COLUMN).is_some();
    if has_partial || has_entity_state {
        if !(has_partial && has_entity_state) {
            return Err(DggsStreamError::InvalidParameter(format!(
                "partial rollup input must have both '{PARTIAL_STATE_COLUMN}' and \
                 '{ENTITY_STATE_COLUMN}' columns"
            )));
        }
        return Ok(InputShape::Partial);
    }
    let idx_col = grid.index_column_name();
    if batch.column_by_name(idx_col).is_some() {
        return Ok(InputShape::PreIndexed);
    }
    if batch.column_by_name(LON_COLUMN).is_some() && batch.column_by_name(LAT_COLUMN).is_some() {
        return Ok(InputShape::RawPoints);
    }
    Err(DggsStreamError::InvalidParameter(format!(
        "rollup_k_anonymous input must contain either ('{PARTIAL_STATE_COLUMN}', \
         '{ENTITY_STATE_COLUMN}', '{idx_col}', 'resolution'), ('{idx_col}', '{ENTITY_COLUMN}'), \
         or ('{LON_COLUMN}', '{LAT_COLUMN}', '{ENTITY_COLUMN}')"
    )))
}

trait RollupAcc: PartialState + AccumulatorMerge {
    type Record;

    fn fresh(quantiles: &[QuantileTarget]) -> Self;
    fn merge_acc(&mut self, other: &Self);
    fn count(&self) -> f64;
    /// Whether the state carries a quantile sketch (`None` for kinds without sketches).
    fn has_sketch(&self) -> Option<bool> {
        None
    }
    fn to_record(resolution: u8, cell_id: u64, acc: Self) -> Self::Record;
    fn to_batches(
        config: &RollupConfig,
        records: &[Self::Record],
        schema: &Arc<ColumnSchema>,
    ) -> Result<Vec<RecordBatch>>;
}

impl RollupAcc for ContinuousAccumulator {
    type Record = MultiContinuousRecord;

    fn fresh(quantiles: &[QuantileTarget]) -> Self {
        if quantiles.is_empty() {
            Self::default()
        } else {
            Self::with_quantiles()
        }
    }

    fn merge_acc(&mut self, other: &Self) {
        self.merge(other);
    }

    fn count(&self) -> f64 {
        self.count
    }

    fn has_sketch(&self) -> Option<bool> {
        Some(self.quantiles.is_some())
    }

    fn to_record(resolution: u8, cell_id: u64, acc: Self) -> Self::Record {
        MultiContinuousRecord {
            resolution,
            cell_id,
            accumulator: acc,
        }
    }

    fn to_batches(
        config: &RollupConfig,
        records: &[Self::Record],
        schema: &Arc<ColumnSchema>,
    ) -> Result<Vec<RecordBatch>> {
        if records.is_empty() {
            let _ = schema;
            return Ok(Vec::new());
        }
        records
            .chunks(config.batch_size)
            .map(|chunk| {
                RecordBatch::from_continuous_records_with(
                    config.grid,
                    &OutputPolicy::default(),
                    chunk,
                    &config.quantiles,
                    None,
                )
            })
            .collect()
    }
}

impl RollupAcc for CategoricalAccumulator {
    type Record = MultiCategoricalRecord;

    fn fresh(_quantiles: &[QuantileTarget]) -> Self {
        Self::default()
    }

    fn merge_acc(&mut self, other: &Self) {
        self.merge(other);
    }

    fn count(&self) -> f64 {
        self.total_count
    }

    fn to_record(resolution: u8, cell_id: u64, acc: Self) -> Self::Record {
        MultiCategoricalRecord {
            resolution,
            cell_id,
            accumulator: acc,
        }
    }

    fn to_batches(
        config: &RollupConfig,
        records: &[Self::Record],
        schema: &Arc<ColumnSchema>,
    ) -> Result<Vec<RecordBatch>> {
        if records.is_empty() {
            let _ = schema;
            return Ok(Vec::new());
        }
        records
            .chunks(config.batch_size)
            .map(|chunk| {
                RecordBatch::from_categorical_wide_records_with(
                    config.grid,
                    &OutputPolicy::default(),
                    chunk,
                    None,
                )
            })
            .collect()
    }
}

enum EntityCol<'a> {
    Int64(&'a [i64], Option<&'a [bool]>),
    UInt64(&'a [u64], Option<&'a [bool]>),
    Utf8(&'a [String], Option<&'a [bool]>),
}

impl<'a> EntityCol<'a> {
    fn from_batch(batch: &'a RecordBatch) -> Result<Self> {
        match batch.column_by_name(ENTITY_COLUMN) {
            Some(ColumnArray::Int64 { values, validity }) => {
                Ok(Self::Int64(values.as_slice(), validity.as_deref()))
            }
            Some(ColumnArray::UInt64 { values, validity }) => {
                Ok(Self::UInt64(values.as_slice(), validity.as_deref()))
            }
            Some(ColumnArray::Utf8 { values, validity }) => {
                Ok(Self::Utf8(values.as_slice(), validity.as_deref()))
            }
            Some(other) => Err(DggsStreamError::InvalidParameter(format!(
                "column '{ENTITY_COLUMN}' must be Int64, UInt64, or Utf8, got {:?}",
                other.data_type()
            ))),
            None => Err(DggsStreamError::InvalidParameter(format!(
                "rollup_k_anonymous input needs an '{ENTITY_COLUMN}' column"
            ))),
        }
    }

    #[inline]
    fn get_hash(&self, i: usize) -> Option<u64> {
        let valid = |v: Option<&[bool]>| v.is_none_or(|bits| bits[i]);
        match *self {
            Self::Int64(vals, val) => valid(val).then(|| splitmix64(vals[i] as u64)),
            Self::UInt64(vals, val) => valid(val).then(|| splitmix64(vals[i])),
            Self::Utf8(vals, val) => valid(val).then(|| hash_entity_str(&vals[i])),
        }
    }
}

enum CellIdCol<'a> {
    UInt64(&'a [u64], Option<&'a [bool]>),
    Int64(&'a [i64], Option<&'a [bool]>),
}

impl<'a> CellIdCol<'a> {
    fn from_batch(batch: &'a RecordBatch, col_name: &str) -> Result<Self> {
        match batch.column_by_name(col_name) {
            Some(ColumnArray::UInt64 { values, validity }) => {
                Ok(Self::UInt64(values.as_slice(), validity.as_deref()))
            }
            Some(ColumnArray::Int64 { values, validity }) => {
                Ok(Self::Int64(values.as_slice(), validity.as_deref()))
            }
            Some(other) => Err(DggsStreamError::InvalidParameter(format!(
                "cell index column '{col_name}' must be UInt64 or Int64, got {:?}",
                other.data_type()
            ))),
            None => Err(DggsStreamError::InvalidParameter(format!(
                "rollup_k_anonymous input has no '{col_name}' column"
            ))),
        }
    }

    #[inline]
    fn get(&self, i: usize) -> Option<u64> {
        let valid = |v: Option<&[bool]>| v.is_none_or(|bits| bits[i]);
        match *self {
            Self::UInt64(vals, val) => valid(val).then(|| vals[i]),
            Self::Int64(vals, val) => valid(val).then(|| vals[i] as u64),
        }
    }
}

enum ValueCol<'a> {
    Float64(&'a [f64], Option<&'a [bool]>),
    Int64(&'a [i64], Option<&'a [bool]>),
}

impl<'a> ValueCol<'a> {
    fn from_batch(batch: &'a RecordBatch) -> Result<Option<Self>> {
        match batch.column_by_name(VALUE_COLUMN) {
            None => Ok(None),
            Some(ColumnArray::Float64 { values, validity }) => {
                Ok(Some(Self::Float64(values.as_slice(), validity.as_deref())))
            }
            Some(ColumnArray::Int64 { values, validity }) => {
                Ok(Some(Self::Int64(values.as_slice(), validity.as_deref())))
            }
            Some(other) => Err(DggsStreamError::InvalidParameter(format!(
                "column '{VALUE_COLUMN}' must be Float64 or Int64, got {:?}",
                other.data_type()
            ))),
        }
    }

    #[inline]
    fn as_f64(&self, i: usize) -> Option<f64> {
        let valid = |v: Option<&[bool]>| v.is_none_or(|bits| bits[i]);
        match *self {
            Self::Float64(vals, val) => (valid(val) && vals[i].is_finite()).then(|| vals[i]),
            Self::Int64(vals, val) => valid(val).then(|| vals[i] as f64),
        }
    }

    #[inline]
    fn as_class(&self, i: usize) -> Option<i64> {
        let valid = |v: Option<&[bool]>| v.is_none_or(|bits| bits[i]);
        match *self {
            Self::Int64(vals, val) => valid(val).then(|| vals[i]),
            Self::Float64(vals, val) => {
                (valid(val) && vals[i].is_finite()).then(|| vals[i].round() as i64)
            }
        }
    }
}

fn f64_col<'a>(batch: &'a RecordBatch, name: &str) -> Result<Option<F64Col<'a>>> {
    match batch.column_by_name(name) {
        None => Ok(None),
        Some(ColumnArray::Float64 { values, validity }) => {
            Ok(Some((values.as_slice(), validity.as_deref())))
        }
        Some(other) => Err(DggsStreamError::InvalidParameter(format!(
            "column '{name}' must be Float64, got {:?}",
            other.data_type()
        ))),
    }
}

trait SampleTarget: RollupAcc {
    fn apply_row(&mut self, values: Option<&ValueCol<'_>>, i: usize, weight: f64) -> bool;
}

impl SampleTarget for ContinuousAccumulator {
    #[inline]
    fn apply_row(&mut self, values: Option<&ValueCol<'_>>, i: usize, weight: f64) -> bool {
        let val = match values {
            None => 1.0,
            Some(col) => match col.as_f64(i) {
                Some(v) => v,
                None => return false,
            },
        };
        self.update_weighted(val, weight);
        true
    }
}

impl SampleTarget for CategoricalAccumulator {
    #[inline]
    fn apply_row(&mut self, values: Option<&ValueCol<'_>>, i: usize, weight: f64) -> bool {
        let Some(col) = values else {
            return false;
        };
        let Some(class) = col.as_class(i) else {
            return false;
        };
        self.update_weighted(class, weight);
        true
    }
}

fn empty_result(
    config: &RollupConfig,
    kind: PointKind,
) -> (Arc<ColumnSchema>, Vec<RecordBatch>, RollupStats) {
    let schema = if config.partial {
        Arc::new(entity_partial_state_schema(config.grid))
    } else {
        match kind {
            PointKind::Continuous => {
                Arc::new(ColumnSchema::continuous_for(config.grid, &config.quantiles))
            }
            PointKind::Categorical => Arc::new(ColumnSchema::categorical_wide_for(config.grid)),
        }
    };
    (schema, Vec::new(), RollupStats::default())
}

fn detect_partial_kind(batch: &RecordBatch) -> Result<Option<PointKind>> {
    let Some(ColumnArray::Binary { values, validity }) = batch.column_by_name(PARTIAL_STATE_COLUMN)
    else {
        return Err(DggsStreamError::InvalidParameter(format!(
            "partial rollup input must have Binary column '{PARTIAL_STATE_COLUMN}'"
        )));
    };
    let mut found = None;
    for (i, state) in values.iter().enumerate() {
        if validity.as_ref().is_some_and(|v| !v[i]) {
            return Err(DggsStreamError::InvalidParameter(format!(
                "null '{PARTIAL_STATE_COLUMN}' in rollup_k_anonymous input"
            )));
        }
        let kind = match PartialScanKind::of_state(state)? {
            PartialScanKind::Continuous => PointKind::Continuous,
            PartialScanKind::Categorical => PointKind::Categorical,
            other => {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "rollup_k_anonymous does not support {other:?} partial states"
                )));
            }
        };
        match found {
            None => found = Some(kind),
            Some(prev) if prev != kind => {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "partial states of different scan kinds ({prev:?} and {kind:?}) cannot be \
                     merged together"
                )));
            }
            Some(_) => {}
        }
    }
    Ok(found)
}

// Account for map storage and owned buffers incrementally, including buffer release
// on saturation. Arrow buffers and hierarchy/output construction are separate.
fn check_budget<A>(cells: &CellMap<A>, heap: usize, limit: usize) -> Result<()> {
    let used =
        table_bytes::<(u8, u64), (A, CappedEntitySet)>(cells.capacity()).saturating_add(heap);
    if used > limit {
        return Err(DggsStreamError::InvalidParameter(format!("rollup aggregation budget exceeded ({used} > {limit} bytes); increase aggregation_budget_mb or reduce the window")));
    }
    Ok(())
}

fn state_bytes<A: RollupAcc>((acc, entities): &(A, CappedEntitySet)) -> usize {
    acc.heap_bytes() + entities.heap_bytes()
}

fn accumulate_partials<A: RollupAcc, B: Borrow<RecordBatch>>(
    batches: impl Iterator<Item = Result<B>>,
    config: &RollupConfig,
) -> Result<(CellMap<A>, RollupStats)> {
    let mut cells: CellMap<A> = FxHashMap::default();
    let mut seen_kind = None;
    let mut heap = 0usize;
    let idx_col = config.grid.index_column_name();
    let limit = config.aggregation_budget_bytes;
    // A sketched state that absorbs an unsketched one counts both sides' samples but only
    // describes one side's distribution. Percentiles requested now, or from these partials
    // later, would come from part of the input, so such a mix is refused.
    let sketches_matter = !config.quantiles.is_empty() || config.partial;
    let mut seen_sketch: Option<bool> = None;

    for batch in batches {
        let batch = batch?;
        let batch = batch.borrow();
        let res_col = match batch.column_by_name("resolution") {
            Some(ColumnArray::UInt8 {
                values,
                validity: None,
            }) => values.as_slice(),
            Some(ColumnArray::UInt8 {
                values,
                validity: Some(v),
            }) if v.iter().all(|&b| b) => values.as_slice(),
            _ => {
                return Err(DggsStreamError::InvalidParameter(
                    "partial rollup input requires a non-null UInt8 'resolution' column".into(),
                ));
            }
        };
        let cell_ids = CellIdCol::from_batch(batch, idx_col)?;
        let (states, state_val) = match batch.column_by_name(PARTIAL_STATE_COLUMN) {
            Some(ColumnArray::Binary { values, validity }) => {
                (values.as_slice(), validity.as_deref())
            }
            _ => {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "partial rollup input requires a Binary '{PARTIAL_STATE_COLUMN}' column"
                )));
            }
        };
        let (ent_states, ent_val) = match batch.column_by_name(ENTITY_STATE_COLUMN) {
            Some(ColumnArray::Binary { values, validity }) => {
                (values.as_slice(), validity.as_deref())
            }
            _ => {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "partial rollup input requires a Binary '{ENTITY_STATE_COLUMN}' column"
                )));
            }
        };

        for i in 0..batch.num_rows {
            if state_val.is_some_and(|v| !v[i]) {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "null '{PARTIAL_STATE_COLUMN}' row in rollup_k_anonymous"
                )));
            }
            if ent_val.is_some_and(|v| !v[i]) {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "null '{ENTITY_STATE_COLUMN}' row in rollup_k_anonymous"
                )));
            }
            let res = res_col[i];
            let cell_id = cell_ids.get(i).ok_or_else(|| {
                DggsStreamError::InvalidParameter(format!(
                    "null '{idx_col}' row in rollup_k_anonymous"
                ))
            })?;
            if !config.grid.is_valid(cell_id) || config.grid.resolution(cell_id) != Some(res) {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "cell {cell_id} is not valid at {} resolution {res}",
                    config.grid.label()
                )));
            }
            if states[i].len().saturating_add(ent_states[i].len()) > limit {
                return Err(DggsStreamError::InvalidParameter(
                    "partial row exceeds aggregation budget".into(),
                ));
            }
            let acc: A = decode_partial_state(&states[i], limit)?;
            if let (true, Some(sketched)) = (sketches_matter && acc.count() > 0.0, acc.has_sketch())
            {
                if !config.quantiles.is_empty() && !sketched {
                    return Err(DggsStreamError::InvalidParameter(
                        "quantiles were requested, but a partial_state carries no quantile \
                         sketch: build every partial with the same quantiles"
                            .into(),
                    ));
                }
                match seen_sketch {
                    Some(prev) if prev != sketched => {
                        return Err(DggsStreamError::InvalidParameter(
                            "partial states mix workers with and without quantile sketches: \
                             merged percentiles would describe only part of the samples"
                                .into(),
                        ));
                    }
                    _ => seen_sketch = Some(sketched),
                }
            }
            let ent = CappedEntitySet::decode(&ent_states[i])?;
            check_kind(&mut seen_kind, ent.kind)?;
            if ent.limit() < config.k {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "entity_state was built with cap limit {} < requested k {}",
                    ent.limit(),
                    config.k
                )));
            }
            match cells.entry((res, cell_id)) {
                std::collections::hash_map::Entry::Occupied(mut e) => {
                    heap -= state_bytes(e.get());
                    let (existing_acc, existing_ent) = e.get_mut();
                    existing_acc.merge_acc(&acc);
                    existing_ent.merge(&ent, config.k)?;
                    heap += state_bytes(e.get());
                }
                std::collections::hash_map::Entry::Vacant(e) => {
                    let mut normalized_ent = CappedEntitySet::new(config.k)?;
                    normalized_ent.merge(&ent, config.k)?;
                    heap += state_bytes(e.insert((acc, normalized_ent)));
                }
            }
            check_budget(&cells, heap, limit)?;
        }
    }
    Ok((cells, RollupStats::default()))
}

fn accumulate_rows<A: SampleTarget, B: Borrow<RecordBatch>>(
    batches: impl Iterator<Item = Result<B>>,
    config: &RollupConfig,
    shape: InputShape,
    kind: PointKind,
) -> Result<(CellMap<A>, RollupStats)> {
    let mut cells: CellMap<A> = FxHashMap::default();
    let mut seen_kind = None;
    let mut heap = 0usize;
    let mut stats = RollupStats::default();
    let idx_col = config.grid.index_column_name();

    if shape == InputShape::RawPoints && config.resolution.is_none() {
        return Err(DggsStreamError::InvalidParameter(
            "resolution is required when aggregating raw (lon, lat) point inputs".into(),
        ));
    }

    for batch in batches {
        let batch = batch?;
        let batch = batch.borrow();
        let n = batch.num_rows;
        let entities = EntityCol::from_batch(batch)?;
        let entity_kind = match entities {
            EntityCol::Utf8(..) => EntityKind::Text,
            _ => EntityKind::Integer,
        };
        check_kind(&mut seen_kind, entity_kind)?;
        let values = ValueCol::from_batch(batch)?;
        if kind == PointKind::Categorical && values.is_none() {
            return Err(DggsStreamError::InvalidParameter(
                "categorical rollup needs a 'value' column of class codes".into(),
            ));
        }
        let weights = f64_col(batch, WEIGHT_COLUMN)?;

        let add_row = |cells: &mut CellMap<A>,
                       heap: &mut usize,
                       key: (u8, u64),
                       entity_hash: u64,
                       i: usize,
                       weight: f64|
         -> Result<bool> {
            let entry = match cells.entry(key) {
                std::collections::hash_map::Entry::Occupied(e) => {
                    *heap -= state_bytes(e.get());
                    e.into_mut()
                }
                std::collections::hash_map::Entry::Vacant(e) => {
                    let mut set = CappedEntitySet::new(config.k)?;
                    set.kind = entity_kind;
                    e.insert((A::fresh(&config.quantiles), set))
                }
            };
            let accepted = entry.0.apply_row(values.as_ref(), i, weight);
            if accepted {
                entry.1.insert(entity_hash);
            } else if entry.1.distinct_at_least() == 0 {
                cells.remove(&key);
                return Ok(false);
            }
            *heap += state_bytes(entry);
            check_budget(cells, *heap, config.aggregation_budget_bytes)?;
            Ok(accepted)
        };
        match shape {
            InputShape::RawPoints => {
                let target_res = config.resolution.expect("checked above");
                let lons = f64_col(batch, LON_COLUMN)?.ok_or_else(|| {
                    DggsStreamError::InvalidParameter(format!("missing '{LON_COLUMN}' column"))
                })?;
                let lats = f64_col(batch, LAT_COLUMN)?.ok_or_else(|| {
                    DggsStreamError::InvalidParameter(format!("missing '{LAT_COLUMN}' column"))
                })?;
                for i in 0..n {
                    let lon_valid = lons.1.is_none_or(|v| v[i]);
                    let lat_valid = lats.1.is_none_or(|v| v[i]);
                    let lon = lons.0[i];
                    let lat = lats.0[i];
                    let weight = match weights {
                        None => 1.0,
                        Some((w, val)) => {
                            if val.is_some_and(|v| !v[i]) {
                                stats.skipped_points += 1;
                                continue;
                            }
                            w[i]
                        }
                    };
                    let Some(entity_hash) = entities.get_hash(i) else {
                        stats.skipped_points += 1;
                        continue;
                    };
                    if !lon_valid
                        || !lat_valid
                        || !lon.is_finite()
                        || !(-90.0..=90.0).contains(&lat)
                        || !weight.is_finite()
                        || weight <= 0.0
                    {
                        stats.skipped_points += 1;
                        continue;
                    }
                    let Some(cell_id) = config.grid.cell_at(lat, lon, target_res) else {
                        stats.skipped_points += 1;
                        continue;
                    };
                    if !add_row(
                        &mut cells,
                        &mut heap,
                        (target_res, cell_id),
                        entity_hash,
                        i,
                        weight,
                    )? {
                        stats.skipped_points += 1;
                    }
                }
            }
            InputShape::PreIndexed => {
                let cell_ids = CellIdCol::from_batch(batch, idx_col)?;
                let res_col = match batch.column_by_name("resolution") {
                    None => None,
                    Some(ColumnArray::UInt8 { values, validity }) => {
                        Some((values.as_slice(), validity.as_deref()))
                    }
                    Some(other) => {
                        return Err(DggsStreamError::InvalidParameter(format!(
                            "column 'resolution' must be UInt8, got {:?}",
                            other.data_type()
                        )));
                    }
                };
                for i in 0..n {
                    let Some(cell_id) = cell_ids.get(i) else {
                        stats.skipped_points += 1;
                        continue;
                    };
                    if !config.grid.is_valid(cell_id) {
                        stats.skipped_points += 1;
                        continue;
                    }
                    let Some(cell_res) = config.grid.resolution(cell_id) else {
                        stats.skipped_points += 1;
                        continue;
                    };
                    if let Some((r_vals, r_val)) = res_col {
                        if r_val.is_some_and(|v| !v[i]) || r_vals[i] != cell_res {
                            return Err(DggsStreamError::InvalidParameter(format!(
                                "cell {cell_id} resolution {cell_res} disagrees with 'resolution' column"
                            )));
                        }
                    }
                    let weight = match weights {
                        None => 1.0,
                        Some((w, val)) => {
                            if val.is_some_and(|v| !v[i]) {
                                stats.skipped_points += 1;
                                continue;
                            }
                            w[i]
                        }
                    };
                    let Some(entity_hash) = entities.get_hash(i) else {
                        stats.skipped_points += 1;
                        continue;
                    };
                    if !weight.is_finite() || weight <= 0.0 {
                        stats.skipped_points += 1;
                        continue;
                    }
                    if !add_row(
                        &mut cells,
                        &mut heap,
                        (cell_res, cell_id),
                        entity_hash,
                        i,
                        weight,
                    )? {
                        stats.skipped_points += 1;
                    }
                }
            }
            InputShape::Partial => unreachable!("handled by accumulate_partials"),
        }
    }
    Ok((cells, stats))
}

struct CellEntry<A> {
    res: u8,
    cell_id: u64,
    acc: A,
    entities: CappedEntitySet,
    rolled_up: bool,
}

enum Subtree<A> {
    Unresolved { acc: A, entities: CappedEntitySet },
    Resolved(Vec<CellEntry<A>>),
}

fn fold_entries<A: RollupAcc>(
    entries: Vec<CellEntry<A>>,
    k: u32,
    quantiles: &[QuantileTarget],
) -> Result<(A, CappedEntitySet)> {
    let mut acc = A::fresh(quantiles);
    let mut ent = CappedEntitySet::new(k)?;
    for entry in entries {
        acc.merge_acc(&entry.acc);
        ent.merge(&entry.entities, k)?;
    }
    Ok((acc, ent))
}

fn rollup_cells<A: RollupAcc>(
    cells: CellMap<A>,
    mut stats: RollupStats,
    config: &RollupConfig,
) -> Result<(Arc<ColumnSchema>, Vec<RecordBatch>, RollupStats)> {
    stats.input_cells = cells.len() as u64;

    if config.partial {
        let schema = Arc::new(entity_partial_state_schema(config.grid));
        let mut sorted: Vec<_> = cells.into_iter().collect();
        sorted.sort_unstable_by_key(|((res, id), _)| (*res, *id));
        stats.output_cells = sorted.len() as u64;
        let out = sorted
            .chunks(config.batch_size)
            .map(|chunk| {
                let mut res_col = Vec::with_capacity(chunk.len());
                let mut id_col = Vec::with_capacity(chunk.len());
                let mut p_col = Vec::with_capacity(chunk.len());
                let mut e_col = Vec::with_capacity(chunk.len());
                for ((res, cell_id), (acc, ent)) in chunk {
                    res_col.push(*res);
                    id_col.push(*cell_id);
                    p_col.push(encode_partial_state(acc));
                    e_col.push(ent.encode());
                }
                RecordBatch {
                    schema: Arc::clone(&schema),
                    columns: vec![
                        ColumnArray::UInt8 {
                            values: res_col,
                            validity: None,
                        },
                        ColumnArray::UInt64 {
                            values: id_col,
                            validity: None,
                        },
                        ColumnArray::Binary {
                            values: p_col,
                            validity: None,
                        },
                        ColumnArray::Binary {
                            values: e_col,
                            validity: None,
                        },
                    ],
                    num_rows: chunk.len(),
                }
            })
            .collect();
        return Ok((schema, out, stats));
    }

    let min_res = config.min_resolution.expect("validated");
    if cells.is_empty() {
        let dummy = RollupConfig {
            partial: false,
            ..config.clone()
        };
        let schema = Arc::new(
            if std::any::TypeId::of::<A>() == std::any::TypeId::of::<CategoricalAccumulator>() {
                ColumnSchema::categorical_wide_for(dummy.grid)
            } else {
                ColumnSchema::continuous_for(dummy.grid, &dummy.quantiles)
            },
        );
        return Ok((schema, Vec::new(), stats));
    }

    // A single dense level is already disjoint. Skip parent maps and subtree moves.
    let first_res = cells.keys().next().expect("nonempty").0;
    if first_res >= min_res
        && cells
            .iter()
            .all(|(&(res, _), (_, ent))| res == first_res && ent.saturated)
    {
        let emitted = cells
            .into_iter()
            .map(|((res, cell_id), (acc, entities))| CellEntry {
                res,
                cell_id,
                acc,
                entities,
                rolled_up: false,
            })
            .collect();
        return finish(emitted, stats, config);
    }
    let mut direct_inputs: BTreeMap<u8, FxHashMap<u64, (A, CappedEntitySet)>> = BTreeMap::new();
    let mut max_res = 0u8;
    for ((res, cell_id), state) in cells {
        if res < min_res {
            return Err(DggsStreamError::InvalidParameter(format!(
                "input cell {cell_id} at resolution {res} is coarser than min_resolution {min_res}"
            )));
        }
        max_res = max_res.max(res);
        direct_inputs.entry(res).or_default().insert(cell_id, state);
    }

    let mut current: HashMap<u64, Subtree<A>> = direct_inputs
        .remove(&max_res)
        .unwrap_or_default()
        .into_iter()
        .map(|(cell_id, (acc, entities))| {
            let sub = if entities.meets(config.k)? {
                Subtree::Resolved(vec![CellEntry {
                    res: max_res,
                    cell_id,
                    acc,
                    entities,
                    rolled_up: false,
                }])
            } else {
                Subtree::Unresolved { acc, entities }
            };
            Ok((cell_id, sub))
        })
        .collect::<Result<_>>()?;

    for r in (min_res + 1..=max_res).rev() {
        // Once all subtrees resolve, only direct input at a coarser level
        // could force further merges.
        if direct_inputs.is_empty() && current.values().all(|s| matches!(s, Subtree::Resolved(_))) {
            break;
        }
        let mut by_parent: HashMap<u64, Vec<(u64, Subtree<A>)>> = HashMap::new();
        for (cell_id, sub) in current {
            let (_, parent_id) = config.grid.immediate_parent(cell_id).ok_or_else(|| {
                DggsStreamError::InvalidParameter(format!(
                    "cell {cell_id} at resolution {r} has no parent on {}",
                    config.grid.label()
                ))
            })?;
            by_parent.entry(parent_id).or_default().push((cell_id, sub));
        }
        let mut direct_at_parent = direct_inputs.remove(&(r - 1)).unwrap_or_default();
        for &parent_id in direct_at_parent.keys() {
            by_parent.entry(parent_id).or_default();
        }

        // Only sibling order affects floating-point merges. Sort output once in finish.
        let mut next = HashMap::with_capacity(by_parent.len());
        for (parent_id, mut children) in by_parent {
            let direct = direct_at_parent.remove(&parent_id);
            if direct.is_none() && children.len() == 1 {
                let (_, child) = children.pop().expect("one child");
                next.insert(parent_id, child);
                continue;
            }
            children.sort_unstable_by_key(|(cid, _)| *cid);

            let has_resolved_child = children
                .iter()
                .any(|(_, s)| matches!(s, Subtree::Resolved(_)));
            let all_resolved_children = !children.is_empty()
                && children
                    .iter()
                    .all(|(_, s)| matches!(s, Subtree::Resolved(_)));

            let sub = if direct.is_none() && all_resolved_children {
                let mut combined = Vec::new();
                for (_, s) in children {
                    if let Subtree::Resolved(entries) = s {
                        combined.extend(entries);
                    }
                }
                Subtree::Resolved(combined)
            } else if config.mode == RollupMode::PreserveDense
                && direct.is_none()
                && has_resolved_child
            {
                let mut combined = Vec::new();
                for (_, s) in children {
                    match s {
                        Subtree::Resolved(entries) => combined.extend(entries),
                        Subtree::Unresolved { acc, .. } => {
                            stats.suppressed_cells += 1;
                            stats.suppressed_points += acc.count();
                        }
                    }
                }
                Subtree::Resolved(combined)
            } else {
                let rolled_up = !children.is_empty();
                let mut entries = Vec::new();
                if let Some((acc, entities)) = direct {
                    entries.push(CellEntry {
                        res: r - 1,
                        cell_id: parent_id,
                        acc,
                        entities,
                        rolled_up: false,
                    });
                }
                for (child_id, s) in children {
                    match s {
                        Subtree::Unresolved { acc, entities } => {
                            entries.push(CellEntry {
                                res: r,
                                cell_id: child_id,
                                acc,
                                entities,
                                rolled_up: false,
                            });
                        }
                        Subtree::Resolved(sub_entries) => {
                            entries.extend(sub_entries);
                        }
                    }
                }
                entries.sort_unstable_by_key(|e| (e.res, e.cell_id));
                let (merged_acc, merged_ent) = fold_entries(entries, config.k, &config.quantiles)?;
                if merged_ent.meets(config.k)? {
                    Subtree::Resolved(vec![CellEntry {
                        res: r - 1,
                        cell_id: parent_id,
                        acc: merged_acc,
                        entities: merged_ent,
                        rolled_up,
                    }])
                } else {
                    Subtree::Unresolved {
                        acc: merged_acc,
                        entities: merged_ent,
                    }
                }
            };
            next.insert(parent_id, sub);
        }
        current = next;
    }

    let mut emitted = Vec::new();
    for (_, sub) in current {
        match sub {
            Subtree::Resolved(entries) => emitted.extend(entries),
            Subtree::Unresolved { acc, .. } => {
                stats.suppressed_cells += 1;
                stats.suppressed_points += acc.count();
            }
        }
    }
    finish(emitted, stats, config)
}

fn finish<A: RollupAcc>(
    mut emitted: Vec<CellEntry<A>>,
    mut stats: RollupStats,
    config: &RollupConfig,
) -> Result<(Arc<ColumnSchema>, Vec<RecordBatch>, RollupStats)> {
    emitted.sort_unstable_by_key(|e| (e.res, e.cell_id));
    stats.output_cells = emitted.len() as u64;
    stats.rolled_up_cells = emitted.iter().filter(|e| e.rolled_up).count() as u64;

    let records: Vec<A::Record> = emitted
        .into_iter()
        .map(|e| A::to_record(e.res, e.cell_id, e.acc))
        .collect();
    let schema = Arc::new(
        if std::any::TypeId::of::<A>() == std::any::TypeId::of::<CategoricalAccumulator>() {
            ColumnSchema::categorical_wide_for(config.grid)
        } else {
            ColumnSchema::continuous_for(config.grid, &config.quantiles)
        },
    );
    let out = A::to_batches(config, &records, &schema)?;
    Ok((schema, out, stats))
}

/// Stream batches of raw points, pre-indexed entity cells, or partial entity states into a
/// mixed-resolution $k$-anonymous DGGS table (or compacted `(partial_state, entity_state)`
/// partials when `config.partial == true`).
pub fn rollup_k_anonymous_stream<B: Borrow<RecordBatch>>(
    batches: impl Iterator<Item = Result<B>>,
    config: &RollupConfig,
) -> Result<(Arc<ColumnSchema>, Vec<RecordBatch>, RollupStats)> {
    config.validate()?;
    let mut batches = batches.filter(|b| !matches!(b, Ok(batch) if batch.borrow().num_rows == 0));
    let Some(first) = batches.next().transpose()? else {
        return Ok(empty_result(
            config,
            config.kind.unwrap_or(PointKind::Continuous),
        ));
    };

    let shape = classify_batch(first.borrow(), config.grid)?;
    let kind = match shape {
        InputShape::Partial => {
            // Every row carries its kind, so the first nonempty batch decides it; later
            // batches are checked as they stream through instead of being buffered.
            let kind = detect_partial_kind(first.borrow())?.unwrap_or(PointKind::Continuous);
            if let Some(explicit) = config.kind {
                if explicit != kind {
                    return Err(DggsStreamError::InvalidParameter(format!(
                        "partial states are {kind:?}, which conflicts with requested kind {explicit:?}"
                    )));
                }
            }
            let rest = batches.map(move |b| {
                let b = b?;
                if let Some(other) = detect_partial_kind(b.borrow())? {
                    if other != kind {
                        return Err(DggsStreamError::InvalidParameter(format!(
                            "partial states of different scan kinds ({kind:?} and {other:?}) \
                             cannot be merged together"
                        )));
                    }
                }
                Ok(b)
            });
            let all = std::iter::once(Ok(first)).chain(rest);
            return match kind {
                PointKind::Continuous => {
                    let (cells, stats) =
                        accumulate_partials::<ContinuousAccumulator, _>(all, config)?;
                    rollup_cells(cells, stats, config)
                }
                PointKind::Categorical => {
                    if !config.quantiles.is_empty() {
                        return Err(DggsStreamError::InvalidParameter(
                            "quantiles apply to continuous rollups only".into(),
                        ));
                    }
                    let (cells, stats) =
                        accumulate_partials::<CategoricalAccumulator, _>(all, config)?;
                    rollup_cells(cells, stats, config)
                }
            };
        }
        InputShape::PreIndexed | InputShape::RawPoints => {
            config.kind.unwrap_or(PointKind::Continuous)
        }
    };

    let all = std::iter::once(Ok(first)).chain(batches);
    match kind {
        PointKind::Continuous => {
            let (cells, stats) =
                accumulate_rows::<ContinuousAccumulator, _>(all, config, shape, kind)?;
            rollup_cells(cells, stats, config)
        }
        PointKind::Categorical => {
            if !config.quantiles.is_empty() {
                return Err(DggsStreamError::InvalidParameter(
                    "quantiles apply to continuous rollups only".into(),
                ));
            }
            let (cells, stats) =
                accumulate_rows::<CategoricalAccumulator, _>(all, config, shape, kind)?;
            rollup_cells(cells, stats, config)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn idx(batch: &RecordBatch, grid: GridKind) -> &[u64] {
        match batch.column_by_name(grid.index_column_name()).unwrap() {
            ColumnArray::UInt64 { values, .. } => values,
            _ => unreachable!(),
        }
    }

    fn res_col(batch: &RecordBatch) -> &[u8] {
        match batch.column_by_name("resolution").unwrap() {
            ColumnArray::UInt8 { values, .. } => values,
            _ => unreachable!(),
        }
    }

    fn f64_vals<'a>(batch: &'a RecordBatch, name: &str) -> &'a [f64] {
        match batch.column_by_name(name).unwrap() {
            ColumnArray::Float64 { values, .. } => values,
            _ => unreachable!(),
        }
    }

    fn point_batch(
        grid: GridKind,
        cells: &[u64],
        entities: &[&str],
        values: &[f64],
    ) -> RecordBatch {
        let schema = Arc::new(ColumnSchema::new(vec![
            ColumnField::new(grid.index_column_name(), ArrowDataType::UInt64, false),
            ColumnField::new(ENTITY_COLUMN, ArrowDataType::Utf8, false),
            ColumnField::new(VALUE_COLUMN, ArrowDataType::Float64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                ColumnArray::UInt64 {
                    values: cells.to_vec(),
                    validity: None,
                },
                ColumnArray::Utf8 {
                    values: entities.iter().map(|s| (*s).to_owned()).collect(),
                    validity: None,
                },
                ColumnArray::Float64 {
                    values: values.to_vec(),
                    validity: None,
                },
            ],
        )
        .unwrap()
    }

    fn assert_disjoint(grid: GridKind, rows: &[(u8, u64)]) {
        let set: HashSet<u64> = rows.iter().map(|&(_, id)| id).collect();
        assert_eq!(set.len(), rows.len(), "duplicate cell IDs emitted");
        for &(r, mut id) in rows {
            for pr in (0..r).rev() {
                if let Some((_, p)) = grid.immediate_parent(id) {
                    assert!(
                        !set.contains(&p),
                        "disjointness violated on {grid:?}: cell at r={r} shares ancestor {p} at r={pr}"
                    );
                    id = p;
                }
            }
        }
    }

    #[test]
    fn capped_entity_set_round_trip_saturation_and_validation() {
        let mut s = CappedEntitySet::new(4).unwrap();
        s.insert(splitmix64(10));
        s.insert(splitmix64(10));
        s.insert(splitmix64(20));
        assert!(!s.meets(3).unwrap());
        assert!(s.meets(2).unwrap());

        let bytes = s.encode();
        let decoded = CappedEntitySet::decode(&bytes).unwrap();
        assert_eq!(s, decoded);

        let mut s2 = CappedEntitySet::new(4).unwrap();
        s2.insert(splitmix64(20));
        s2.insert(splitmix64(30));
        s2.insert(splitmix64(40));
        s.merge(&s2, 4).unwrap();
        assert!(s.meets(4).unwrap());
        assert_eq!(CappedEntitySet::decode(&s.encode()).unwrap(), s);

        // Reject cap < target k.
        assert!(s.meets(5).is_err());
        assert!(s.merge(&s2, 5).is_err());

        // Reject truncated / corrupted payloads.
        assert!(CappedEntitySet::decode(&bytes[..bytes.len() - 1]).is_err());
        let mut bad = bytes.clone();
        bad[0] = b'X';
        assert!(CappedEntitySet::decode(&bad).is_err());
    }

    #[test]
    fn collapse_three_level_tree_guarantees_disjointness_and_exact_stats() {
        // S2 grandparent at res 10, 4 res-11 parents, 16 res-12 children.
        let gp = GridKind::S2.cell_at(37.77, -122.41, 10).unwrap();
        let mut p11 = Vec::new();
        GridKind::S2.children_into(gp, 11, &mut p11);
        assert_eq!(p11.len(), 4);

        let mut c12_by_p: Vec<Vec<u64>> = Vec::new();
        for &p in &p11 {
            let mut ch = Vec::new();
            GridKind::S2.children_into(p, 12, &mut ch);
            c12_by_p.push(ch);
        }

        // Branch 0: child 0 has 5 entities (dense for k=4), child 1 has 5 entities,
        //           child 2 & 3 empty -> both children stay at r=12!
        // Branch 1: child 0 has 3 entities, child 1 has 2 entities -> collapses into p11[1] (5 entities >= 4).
        // Branch 2: child 0 has 1 entity -> even p11[2] only has 1 entity < 4, forcing gp collapse?
        // First test Branches 0 & 1 without Branch 2 (so Branch 0 stays at r=12, Branch 1 rolls up to r=11):
        let mut cells = Vec::new();
        let mut ents = Vec::new();
        let mut vals = Vec::new();

        for i in 0..5 {
            cells.push(c12_by_p[0][0]);
            ents.push(format!("b0c0_{i}"));
            vals.push(10.0 + i as f64);

            cells.push(c12_by_p[0][1]);
            ents.push(format!("b0c1_{i}"));
            vals.push(20.0 + i as f64);
        }
        for i in 0..3 {
            cells.push(c12_by_p[1][0]);
            ents.push(format!("b1c0_{i}"));
            vals.push(30.0);
        }
        for i in 0..2 {
            cells.push(c12_by_p[1][1]);
            ents.push(format!("b1c1_{i}"));
            vals.push(40.0);
        }

        let ent_refs: Vec<&str> = ents.iter().map(String::as_str).collect();
        let batch = point_batch(GridKind::S2, &cells, &ent_refs, &vals);
        let mut cfg = RollupConfig::new(GridKind::S2, 4);
        cfg.min_resolution = Some(10);
        cfg.quantiles = QuantileTarget::parse_list("p50").unwrap();

        let (_schema, out, stats) =
            rollup_k_anonymous_stream([Ok(&batch)].into_iter(), &cfg).unwrap();
        let emitted: Vec<(u8, u64)> = out
            .iter()
            .flat_map(|b| {
                res_col(b)
                    .iter()
                    .copied()
                    .zip(idx(b, GridKind::S2).iter().copied())
            })
            .collect();
        assert_disjoint(GridKind::S2, &emitted);
        assert_eq!(emitted.len(), 3);
        assert!(emitted.contains(&(12, c12_by_p[0][0])));
        assert!(emitted.contains(&(12, c12_by_p[0][1])));
        assert!(emitted.contains(&(11, p11[1])));
        assert_eq!(stats.suppressed_cells, 0);
        assert_eq!(stats.rolled_up_cells, 1);

        let total_sum: f64 = out.iter().flat_map(|b| f64_vals(b, "sum")).sum();
        let expected_sum: f64 = vals.iter().sum();
        assert!((total_sum - expected_sum).abs() < 1e-9);

        // Now add 1 sparse entity in Branch 2: p11[2] only has 1 < 4, so grandparent gp MUST collapse all!
        cells.push(c12_by_p[2][0]);
        ents.push("b2_lone".into());
        vals.push(100.0);
        let ent_refs2: Vec<&str> = ents.iter().map(String::as_str).collect();
        let batch2 = point_batch(GridKind::S2, &cells, &ent_refs2, &vals);
        let (_schema2, out2, stats2) =
            rollup_k_anonymous_stream([Ok(&batch2)].into_iter(), &cfg).unwrap();
        let emitted2: Vec<(u8, u64)> = out2
            .iter()
            .flat_map(|b| {
                res_col(b)
                    .iter()
                    .copied()
                    .zip(idx(b, GridKind::S2).iter().copied())
            })
            .collect();
        assert_disjoint(GridKind::S2, &emitted2);
        assert_eq!(emitted2, vec![(10, gp)]);
        assert_eq!(stats2.suppressed_cells, 0);

        // Contrast with PreserveDense: keeps the 3 resolved subtrees and suppresses only the lone outlier.
        cfg.mode = RollupMode::PreserveDense;
        let (_schema3, out3, stats3) =
            rollup_k_anonymous_stream([Ok(&batch2)].into_iter(), &cfg).unwrap();
        let emitted3: Vec<(u8, u64)> = out3
            .iter()
            .flat_map(|b| {
                res_col(b)
                    .iter()
                    .copied()
                    .zip(idx(b, GridKind::S2).iter().copied())
            })
            .collect();
        assert_disjoint(GridKind::S2, &emitted3);
        assert_eq!(emitted3.len(), 3);
        assert_eq!(stats3.suppressed_cells, 1);
        assert_eq!(stats3.suppressed_points, 1.0);
    }

    #[test]
    fn single_prolific_entity_is_suppressed_not_passed_through() {
        let cell = GridKind::H3.cell_at(48.85, 2.35, 9).unwrap();
        let cells = vec![cell; 200];
        let ents = vec!["lone_device"; 200];
        let vals = vec![5.0; 200];
        let batch = point_batch(GridKind::H3, &cells, &ents, &vals);

        let mut cfg = RollupConfig::new(GridKind::H3, 2);
        cfg.min_resolution = Some(6);
        let (_schema, out, stats) =
            rollup_k_anonymous_stream([Ok(&batch)].into_iter(), &cfg).unwrap();
        assert!(out.is_empty());
        assert_eq!(stats.suppressed_cells, 1);
        assert_eq!(stats.suppressed_points, 200.0);
    }

    #[test]
    fn two_stage_partial_rollup_matches_one_shot_across_all_grids() {
        for grid in GridKind::ALL {
            let fine = match grid {
                GridKind::H3 => 9,
                GridKind::A5 | GridKind::S2 | GridKind::Healpix => 12,
            };
            let min_res = fine - 2;
            let base_lon = -122.41;
            let base_lat = 37.77;

            let mut cells = Vec::new();
            let mut ents = Vec::new();
            let mut vals = Vec::new();
            for i in 0..60 {
                let lon = base_lon + ((i % 6) as f64) * 0.002;
                let lat = base_lat + ((i / 6) as f64) * 0.002;
                cells.push(grid.cell_at(lat, lon, fine).unwrap());
                // Deliberately reuse entities across nearby cells & batches.
                ents.push(format!("dev_{}", i % 18));
                vals.push((i % 7) as f64 + 1.0);
            }
            let ent_refs: Vec<&str> = ents.iter().map(String::as_str).collect();
            let full_batch = point_batch(grid, &cells, &ent_refs, &vals);
            let b1 = point_batch(grid, &cells[..25], &ent_refs[..25], &vals[..25]);
            let b2 = point_batch(grid, &cells[25..], &ent_refs[25..], &vals[25..]);

            let mut one_shot_cfg = RollupConfig::new(grid, 4);
            one_shot_cfg.min_resolution = Some(min_res);
            let (_s0, expected, expected_stats) =
                rollup_k_anonymous_stream([Ok(&full_batch)].into_iter(), &one_shot_cfg).unwrap();

            let mut partial_cfg = RollupConfig::new(grid, 4);
            partial_cfg.partial = true;
            let (_sp1, p1, _) =
                rollup_k_anonymous_stream([Ok(&b1)].into_iter(), &partial_cfg).unwrap();
            let (_sp2, p2, _) =
                rollup_k_anonymous_stream([Ok(&b2)].into_iter(), &partial_cfg).unwrap();

            let (_sf, actual, actual_stats) =
                rollup_k_anonymous_stream(p1.iter().chain(p2.iter()).map(Ok), &one_shot_cfg)
                    .unwrap();

            assert_eq!(actual_stats.output_cells, expected_stats.output_cells);
            assert_eq!(
                actual_stats.suppressed_points,
                expected_stats.suppressed_points
            );

            let exp_pairs: Vec<(u8, u64, f64, f64)> = expected
                .iter()
                .flat_map(|b| {
                    let r = res_col(b);
                    let id = idx(b, grid);
                    let cnt = f64_vals(b, "count");
                    let mean = f64_vals(b, "mean");
                    (0..b.num_rows).map(move |i| (r[i], id[i], cnt[i], mean[i]))
                })
                .collect();
            let act_pairs: Vec<(u8, u64, f64, f64)> = actual
                .iter()
                .flat_map(|b| {
                    let r = res_col(b);
                    let id = idx(b, grid);
                    let cnt = f64_vals(b, "count");
                    let mean = f64_vals(b, "mean");
                    (0..b.num_rows).map(move |i| (r[i], id[i], cnt[i], mean[i]))
                })
                .collect();
            assert_eq!(act_pairs.len(), exp_pairs.len(), "grid={grid:?}");
            for (a, e) in act_pairs.iter().zip(exp_pairs.iter()) {
                assert_eq!((a.0, a.1), (e.0, e.1), "grid={grid:?}");
                assert!((a.2 - e.2).abs() < 1e-12, "count mismatch {grid:?}");
                assert!((a.3 - e.3).abs() < 1e-12, "mean mismatch {grid:?}");
            }
            let emitted: Vec<(u8, u64)> = act_pairs.iter().map(|&(r, id, _, _)| (r, id)).collect();
            assert_disjoint(grid, &emitted);
        }
    }

    #[test]
    fn large_sets_roundtrip_and_saturate_after_merge() {
        let mut a = CappedEntitySet::new(1024).unwrap();
        let mut b = CappedEntitySet::new(1024).unwrap();
        for hash in (0..600).rev() {
            a.insert(hash);
            a.insert(hash);
            b.insert(hash + 424);
        }
        assert_eq!(a.distinct_at_least(), 600);
        assert_eq!(CappedEntitySet::decode(&a.encode()).unwrap(), a);
        let mut legacy = a.encode();
        legacy[4] = 1;
        assert!(CappedEntitySet::decode(&legacy).is_err());
        a.merge(&b, 1024).unwrap();
        assert!(a.meets(1024).unwrap());
        assert_eq!(a.heap_bytes(), 0);
    }

    #[test]
    fn saturation_releases_the_hash_buffer() {
        let mut set = CappedEntitySet::new(64).unwrap();
        for h in 0..63u64 {
            set.insert(h);
        }
        assert!(set.heap_bytes() > 0);
        set.insert(1_000);
        assert!(set.meets(64).unwrap());
        assert_eq!(set.heap_bytes(), 0, "insert saturation keeps no buffer");

        let (mut a, mut b) = (
            CappedEntitySet::new(64).unwrap(),
            CappedEntitySet::new(64).unwrap(),
        );
        for h in 0..40u64 {
            a.insert(h);
            b.insert(h + 100);
        }
        assert!(a.heap_bytes() > 0);
        a.merge(&b, 64).unwrap();
        assert!(a.meets(64).unwrap());
        assert_eq!(a.heap_bytes(), 0, "merge saturation keeps no buffer");
    }

    #[test]
    fn partials_mixing_sketched_and_unsketched_workers_are_refused() {
        let grid = GridKind::H3;
        let cell = grid.cell_at(37.77, -122.41, 9).unwrap();
        let sketched_in = point_batch(grid, &[cell, cell], &["a", "b"], &[10.0, 10.0]);
        let plain_in = point_batch(grid, &[cell; 4], &["c", "d", "e", "f"], &[90.0; 4]);
        let mut sketched_cfg = RollupConfig::new(grid, 4);
        sketched_cfg.partial = true;
        sketched_cfg.quantiles = QuantileTarget::parse_list("p50").unwrap();
        let mut plain_cfg = RollupConfig::new(grid, 4);
        plain_cfg.partial = true;
        let (_, sketched, _) =
            rollup_k_anonymous_stream([Ok(&sketched_in)].into_iter(), &sketched_cfg).unwrap();
        let (_, plain, _) =
            rollup_k_anonymous_stream([Ok(&plain_in)].into_iter(), &plain_cfg).unwrap();

        let mut final_p50 = RollupConfig::new(grid, 4);
        final_p50.min_resolution = Some(7);
        final_p50.quantiles = QuantileTarget::parse_list("p50").unwrap();
        let mut final_plain = final_p50.clone();
        final_plain.quantiles = Vec::new();
        let compact = plain_cfg.clone();
        let orders: [Vec<&RecordBatch>; 2] = [
            sketched.iter().chain(plain.iter()).collect(),
            plain.iter().chain(sketched.iter()).collect(),
        ];
        for order in &orders {
            for (cfg, what) in [(&final_p50, "percentiles"), (&compact, "compaction")] {
                let err = rollup_k_anonymous_stream(order.iter().copied().map(Ok), cfg)
                    .expect_err(what)
                    .to_string();
                assert!(err.contains("quantile sketch"), "{what}: {err}");
            }
            // Without percentiles now or later, the sketches are never read.
            rollup_k_anonymous_stream(order.iter().copied().map(Ok), &final_plain).unwrap();
        }
        // Sketched partials alone still give percentiles.
        rollup_k_anonymous_stream(sketched.iter().map(Ok), &final_p50).unwrap();
    }
}
