//! Columnar `RecordBatch` representation, streaming batch readers,
//! Apache Arrow C Data / Stream Interface (`ArrowSchema`, `ArrowArray`, `ArrowArrayStream`),
//! and streaming IPC serialization for `dggs-stream-core`.

pub mod arrow_c;
pub mod ground_area;
pub mod ipc;
#[doc(hidden)]
pub mod json;
pub mod multiband;
pub mod partitioned;

use std::path::PathBuf;
use std::sync::Arc;

use rayon::prelude::*;

use crate::aggregator::multi_horizon::{
    CategoricalLongCursor, CategoricalLongRow, MultiCategoricalHorizonStreamer,
    MultiCategoricalRecord, MultiContinuousRecord, MultiResolutionConfig, MultiScanHorizonStreamer,
    QuantilePlan, QuantileTarget, RecordStreamer,
};
use crate::aggregator::output_policy::{CategoricalStats, ContinuousStats, OutputPolicy};
use crate::encoding::{cell_index_to_wkb, fast_hex_string, WkbBuf, WKB_BUF_LEN};
use crate::error::{DggsStreamError, Result};
use crate::grid::GridKind;
use crate::raster::mosaic::MosaicReader;

pub use arrow_c::{ArrowArray, ArrowArrayStream, ArrowSchema, ArrowStreamBatches};
pub use partitioned::{
    compact_partial_batches_for, compact_partial_stream, merge_partial_batches,
    merge_partial_batches_for, merge_partial_stream, partial_state_schema,
    partitioned_output_schema, with_partial_state_field, PartialScanKind, PartitionedBatchReader,
    PARTIAL_STATE_COLUMN,
};

/// Columnar data types corresponding to Apache Arrow physical types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArrowDataType {
    UInt64,
    Int64,
    UInt8,
    Float64,
    Boolean,
    Utf8,
    Binary,
    /// A histogram of pixel values: `List<Struct<class: Int64, weight: Float64>>`.
    ValueHistogram,
    /// A binned histogram: `List<Struct<lower: Float64, upper: Float64, weight:
    /// Float64>>`.
    BinHistogram,
}

impl ArrowDataType {
    /// Whether this is one of the nested histogram types.
    #[inline]
    pub const fn is_histogram(self) -> bool {
        matches!(
            self,
            ArrowDataType::ValueHistogram | ArrowDataType::BinHistogram
        )
    }

    /// Official Apache Arrow C Data Interface format string.
    #[inline]
    pub const fn arrow_format_str(self) -> &'static str {
        match self {
            ArrowDataType::UInt64 => "L",
            ArrowDataType::Int64 => "l",
            ArrowDataType::UInt8 => "C",
            ArrowDataType::Float64 => "g",
            ArrowDataType::Boolean => "b",
            ArrowDataType::Utf8 => "u",
            ArrowDataType::Binary => "z",
            ArrowDataType::ValueHistogram | ArrowDataType::BinHistogram => "+l",
        }
    }
}

/// Metadata for a single column in a [`ColumnSchema`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnField {
    pub name: String,
    pub data_type: ArrowDataType,
    pub nullable: bool,
}

impl ColumnField {
    pub fn new(name: impl Into<String>, data_type: ArrowDataType, nullable: bool) -> Self {
        Self {
            name: name.into(),
            data_type,
            nullable,
        }
    }
}

/// Semantic source of a standard aggregation output column.
///
/// Adapters can use these roles instead of synchronizing hard-coded ordinals when
/// consuming or reordering an output schema. Alias columns share one role: `entropy`
/// and `shannon_entropy` are both [`OutputColumn::Entropy`], and `unique_classes` /
/// `distinct_classes` are both [`OutputColumn::DistinctClassCount`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputColumn {
    CellIndex,
    CellHex,
    Mean,
    Stddev,
    SampleCount,
    Min,
    Max,
    Sum,
    Resolution,
    Wkb,
    /// The zero-based index into the configured quantile targets.
    Quantile(usize),
    MajorityClass,
    MajorityFraction,
    MajorityCount,
    DistinctClassCount,
    TotalCount,
    Histogram,
    Entropy,
    Category,
    CategoryCount,
    Fraction,
}

/// One canonical output-column descriptor: its semantic role plus its physical field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputColumnSpec {
    pub role: OutputColumn,
    pub field: ColumnField,
}

impl OutputColumnSpec {
    fn new(
        role: OutputColumn,
        name: impl Into<String>,
        data_type: ArrowDataType,
        nullable: bool,
    ) -> Self {
        Self {
            role,
            field: ColumnField::new(name, data_type, nullable),
        }
    }
}

fn output_column(
    role: OutputColumn,
    name: impl Into<String>,
    data_type: ArrowDataType,
    nullable: bool,
) -> OutputColumnSpec {
    OutputColumnSpec::new(role, name, data_type, nullable)
}

/// Canonical descriptors for continuous raster aggregation output, in schema order.
pub fn continuous_output_columns(
    grid: GridKind,
    quantiles: &[QuantileTarget],
) -> Vec<OutputColumnSpec> {
    use ArrowDataType::*;
    use OutputColumn::*;

    let col = output_column;
    let mut columns = vec![
        col(CellIndex, grid.index_column_name(), UInt64, false),
        col(CellHex, grid.hex_column_name(), Utf8, false),
        col(Mean, "mean", Float64, false),
        col(Stddev, "stddev", Float64, true),
        col(SampleCount, "count", Float64, false),
        col(Min, "min", Float64, false),
        col(Max, "max", Float64, false),
        col(Sum, "sum", Float64, false),
        col(Resolution, "resolution", UInt8, false),
        col(Wkb, "wkb", Binary, false),
    ];
    columns.extend(
        quantiles
            .iter()
            .enumerate()
            .map(|(i, q)| col(Quantile(i), q.column_name(), Float64, true)),
    );
    columns
}

/// Canonical descriptors for wide-format categorical aggregation output, in schema order.
pub fn categorical_wide_output_columns(grid: GridKind) -> Vec<OutputColumnSpec> {
    use ArrowDataType::*;
    use OutputColumn::*;

    let col = output_column;
    vec![
        col(CellIndex, grid.index_column_name(), UInt64, false),
        col(CellHex, grid.hex_column_name(), Utf8, false),
        col(MajorityClass, "majority_class", Int64, false),
        col(MajorityFraction, "majority_fraction", Float64, false),
        col(MajorityCount, "majority_count", Float64, false),
        col(DistinctClassCount, "unique_classes", Int64, false),
        col(TotalCount, "total_count", Float64, false),
        col(Histogram, "histogram", Utf8, false),
        col(Resolution, "resolution", UInt8, false),
        col(Entropy, "shannon_entropy", Float64, false),
        col(Entropy, "entropy", Float64, false),
        col(DistinctClassCount, "distinct_classes", Int64, false),
        col(Wkb, "wkb", Binary, false),
    ]
}

/// Canonical descriptors for long-format categorical aggregation output, in schema order.
pub fn categorical_long_output_columns(grid: GridKind) -> Vec<OutputColumnSpec> {
    use ArrowDataType::*;
    use OutputColumn::*;

    let col = output_column;
    vec![
        col(CellIndex, grid.index_column_name(), UInt64, false),
        col(CellHex, grid.hex_column_name(), Utf8, false),
        col(Category, "category", Int64, false),
        col(CategoryCount, "count", Float64, false),
        col(Fraction, "fraction", Float64, false),
        col(TotalCount, "total_count", Float64, false),
        col(Resolution, "resolution", UInt8, false),
        col(Entropy, "shannon_entropy", Float64, false),
        col(Entropy, "entropy", Float64, false),
        col(DistinctClassCount, "distinct_classes", Int64, false),
        col(DistinctClassCount, "unique_classes", Int64, false),
        col(Wkb, "wkb", Binary, false),
    ]
}

fn schema_from_output_columns(columns: &[OutputColumnSpec]) -> ColumnSchema {
    ColumnSchema::new(columns.iter().map(|column| column.field.clone()).collect())
}

/// Schema describing the columns of a [`RecordBatch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnSchema {
    pub fields: Vec<ColumnField>,
}

impl ColumnSchema {
    pub fn new(fields: Vec<ColumnField>) -> Self {
        Self { fields }
    }

    /// Standard schema for `h3_raster_continuous_aggregate`.
    pub fn continuous(quantiles: &[QuantileTarget]) -> Self {
        Self::continuous_for(GridKind::H3, quantiles)
    }

    /// Standard schema for continuous raster aggregation on `grid`.
    pub fn continuous_for(grid: GridKind, quantiles: &[QuantileTarget]) -> Self {
        schema_from_output_columns(&continuous_output_columns(grid, quantiles))
    }

    /// Standard wide-format schema for `h3_raster_categorical_aggregate`.
    pub fn categorical_wide() -> Self {
        Self::categorical_wide_for(GridKind::H3)
    }

    /// Standard wide-format schema for categorical raster aggregation on `grid`.
    pub fn categorical_wide_for(grid: GridKind) -> Self {
        schema_from_output_columns(&categorical_wide_output_columns(grid))
    }

    /// Standard long-format schema for `h3_raster_categorical_aggregate`.
    pub fn categorical_long() -> Self {
        Self::categorical_long_for(GridKind::H3)
    }

    /// Standard long-format schema for categorical raster aggregation on `grid`.
    pub fn categorical_long_for(grid: GridKind) -> Self {
        schema_from_output_columns(&categorical_long_output_columns(grid))
    }

    /// This (wide categorical) schema with its `histogram` column structured as `spec`
    /// asks, instead of the default JSON text.
    pub fn with_histogram(mut self, spec: Option<&crate::histogram::HistogramSpec>) -> Self {
        if let Some(spec) = spec {
            for field in &mut self.fields {
                if field.name == "histogram" {
                    field.data_type = if spec.is_binned() {
                        ArrowDataType::BinHistogram
                    } else {
                        ArrowDataType::ValueHistogram
                    };
                }
            }
        }
        self
    }

    /// This schema under `policy`: when all-NoData cells are output without a NoData
    /// value, the statistics that are then NULL (`mean`, `min`, `max`, the majority
    /// class or category) become nullable.
    pub fn with_output_policy(mut self, policy: &OutputPolicy) -> Self {
        if !policy.emits_nodata() {
            return self;
        }
        for field in &mut self.fields {
            let nullable = match field.name.as_str() {
                "mean" | "min" | "max" => policy.nodata_stat().is_none(),
                "majority_class" | "category" => policy.nodata_class().is_none(),
                _ => false,
            };
            field.nullable |= nullable;
        }
        self
    }

    /// Project a subset of columns by index.
    pub fn project(&self, indices: &[usize]) -> Result<Self> {
        let mut projected = Vec::with_capacity(indices.len());
        for &idx in indices {
            let field = self.fields.get(idx).ok_or_else(|| {
                DggsStreamError::InvalidParameter(format!(
                    "Projected column index {} out of bounds (schema has {} fields)",
                    idx,
                    self.fields.len()
                ))
            })?;
            projected.push(field.clone());
        }
        Ok(Self { fields: projected })
    }

    /// Lookup column index by name (case-insensitive).
    pub fn index_of(&self, name: &str) -> Option<usize> {
        self.fields
            .iter()
            .position(|f| f.name.eq_ignore_ascii_case(name))
    }
}

/// Typed columnar array storage with optional validity bitmap (`true` = valid, `false` = null).
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnArray {
    UInt64 {
        values: Vec<u64>,
        validity: Option<Vec<bool>>,
    },
    Int64 {
        values: Vec<i64>,
        validity: Option<Vec<bool>>,
    },
    UInt8 {
        values: Vec<u8>,
        validity: Option<Vec<bool>>,
    },
    Float64 {
        values: Vec<f64>,
        validity: Option<Vec<bool>>,
    },
    Boolean {
        values: Vec<bool>,
        validity: Option<Vec<bool>>,
    },
    Utf8 {
        values: Vec<String>,
        validity: Option<Vec<bool>>,
    },
    Binary {
        values: Vec<Vec<u8>>,
        validity: Option<Vec<bool>>,
    },
    /// A [`ArrowDataType::Utf8`] column of cell ids in lowercase hexadecimal, kept as the
    /// ids and written as text only on output; never null. Zarr time series use it.
    CellHex(Vec<u64>),
    /// One histogram per row (see [`HistogramColumn`]); never null.
    Histogram(HistogramColumn),
}

/// A column of per-cell histograms, stored as an Arrow list of structs: row `i` owns
/// entries `offsets[i]..offsets[i + 1]` of the entry vectors.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct HistogramColumn {
    /// Binned ([`ArrowDataType::BinHistogram`], entries are `lower`, `upper`, `weight`)
    /// or by value ([`ArrowDataType::ValueHistogram`], entries are `class`, `weight`).
    pub binned: bool,
    /// `rows + 1` ascending entry offsets, starting at 0.
    pub offsets: Vec<i32>,
    /// Pixel values; empty when binned.
    pub classes: Vec<i64>,
    /// Bin edges; empty unless binned.
    pub lower: Vec<f64>,
    pub upper: Vec<f64>,
    pub weights: Vec<f64>,
}

impl HistogramColumn {
    pub fn new(binned: bool) -> Self {
        Self {
            binned,
            offsets: vec![0],
            ..Default::default()
        }
    }

    pub fn len(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Append one row.
    pub fn push(&mut self, entries: &[crate::histogram::HistogramEntry]) {
        for entry in entries {
            if self.binned {
                self.lower.push(entry.lower);
                self.upper.push(entry.upper);
            } else {
                self.classes.push(entry.class);
            }
            self.weights.push(entry.weight);
        }
        self.offsets.push(self.weights.len() as i32);
    }

    /// The entries of row `row`.
    pub fn row(&self, row: usize) -> Vec<crate::histogram::HistogramEntry> {
        (self.offsets[row] as usize..self.offsets[row + 1] as usize)
            .map(|i| {
                let (class, lower, upper) = if self.binned {
                    (
                        i as i64 - i64::from(self.offsets[row]),
                        self.lower[i],
                        self.upper[i],
                    )
                } else {
                    (
                        self.classes[i],
                        self.classes[i] as f64,
                        self.classes[i] as f64,
                    )
                };
                crate::histogram::HistogramEntry {
                    class,
                    lower,
                    upper,
                    weight: self.weights[i],
                }
            })
            .collect()
    }

    /// Row `row` as JSON: `{"class": weight, ...}` or `[[lower, upper, weight], ...]`.
    pub fn row_json(&self, row: usize) -> String {
        use std::fmt::Write;
        let mut out = String::from(if self.binned { "[" } else { "{" });
        for (i, e) in self.row(row).iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            let _ = if self.binned {
                write!(out, "[{},{},{}]", e.lower, e.upper, e.weight)
            } else {
                write!(out, "\"{}\":{}", e.class, e.weight)
            };
        }
        out.push(if self.binned { ']' } else { '}' });
        out
    }

    fn slice(&self, start: usize, end: usize) -> Self {
        let (first, last) = (self.offsets[start] as usize, self.offsets[end] as usize);
        let cut = |v: &Vec<f64>| {
            if v.is_empty() {
                Vec::new()
            } else {
                v[first..last].to_vec()
            }
        };
        Self {
            binned: self.binned,
            offsets: self.offsets[start..=end]
                .iter()
                .map(|o| o - first as i32)
                .collect(),
            classes: if self.classes.is_empty() {
                Vec::new()
            } else {
                self.classes[first..last].to_vec()
            },
            lower: cut(&self.lower),
            upper: cut(&self.upper),
            weights: cut(&self.weights),
        }
    }
}

impl ColumnArray {
    #[inline]
    pub fn len(&self) -> usize {
        match self {
            ColumnArray::UInt64 { values, .. } => values.len(),
            ColumnArray::Int64 { values, .. } => values.len(),
            ColumnArray::UInt8 { values, .. } => values.len(),
            ColumnArray::Float64 { values, .. } => values.len(),
            ColumnArray::Boolean { values, .. } => values.len(),
            ColumnArray::Utf8 { values, .. } => values.len(),
            ColumnArray::Binary { values, .. } => values.len(),
            ColumnArray::CellHex(cells) => cells.len(),
            ColumnArray::Histogram(column) => column.len(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn data_type(&self) -> ArrowDataType {
        match self {
            ColumnArray::UInt64 { .. } => ArrowDataType::UInt64,
            ColumnArray::Int64 { .. } => ArrowDataType::Int64,
            ColumnArray::UInt8 { .. } => ArrowDataType::UInt8,
            ColumnArray::Float64 { .. } => ArrowDataType::Float64,
            ColumnArray::Boolean { .. } => ArrowDataType::Boolean,
            ColumnArray::Utf8 { .. } | ColumnArray::CellHex(_) => ArrowDataType::Utf8,
            ColumnArray::Binary { .. } => ArrowDataType::Binary,
            ColumnArray::Histogram(column) if column.binned => ArrowDataType::BinHistogram,
            ColumnArray::Histogram(_) => ArrowDataType::ValueHistogram,
        }
    }

    #[inline]
    pub fn validity(&self) -> Option<&[bool]> {
        match self {
            ColumnArray::UInt64 { validity, .. }
            | ColumnArray::Int64 { validity, .. }
            | ColumnArray::UInt8 { validity, .. }
            | ColumnArray::Float64 { validity, .. }
            | ColumnArray::Boolean { validity, .. }
            | ColumnArray::Utf8 { validity, .. }
            | ColumnArray::Binary { validity, .. } => validity.as_deref(),
            ColumnArray::CellHex(_) | ColumnArray::Histogram(_) => None,
        }
    }

    #[inline]
    pub fn null_count(&self) -> usize {
        match self.validity() {
            Some(v) => v.iter().filter(|&&b| !b).count(),
            None => 0,
        }
    }

    /// The rows at `indices`, in that order.
    pub fn take(&self, indices: &[usize]) -> Self {
        fn pick<T: Clone>(values: &[T], indices: &[usize]) -> Vec<T> {
            indices.iter().map(|&i| values[i].clone()).collect()
        }
        let valid = |v: &Option<Vec<bool>>| v.as_ref().map(|b| pick(b, indices));
        match self {
            ColumnArray::UInt64 { values, validity } => ColumnArray::UInt64 {
                values: pick(values, indices),
                validity: valid(validity),
            },
            ColumnArray::Int64 { values, validity } => ColumnArray::Int64 {
                values: pick(values, indices),
                validity: valid(validity),
            },
            ColumnArray::UInt8 { values, validity } => ColumnArray::UInt8 {
                values: pick(values, indices),
                validity: valid(validity),
            },
            ColumnArray::Float64 { values, validity } => ColumnArray::Float64 {
                values: pick(values, indices),
                validity: valid(validity),
            },
            ColumnArray::Boolean { values, validity } => ColumnArray::Boolean {
                values: pick(values, indices),
                validity: valid(validity),
            },
            ColumnArray::Utf8 { values, validity } => ColumnArray::Utf8 {
                values: pick(values, indices),
                validity: valid(validity),
            },
            ColumnArray::Binary { values, validity } => ColumnArray::Binary {
                values: pick(values, indices),
                validity: valid(validity),
            },
            ColumnArray::CellHex(cells) => ColumnArray::CellHex(pick(cells, indices)),
            ColumnArray::Histogram(column) => {
                let mut out = HistogramColumn {
                    binned: column.binned,
                    offsets: vec![0],
                    ..HistogramColumn::default()
                };
                for &i in indices {
                    let row = column.slice(i, i + 1);
                    out.classes.extend(row.classes);
                    out.lower.extend(row.lower);
                    out.upper.extend(row.upper);
                    out.weights.extend(row.weights);
                    let last = *out.offsets.last().expect("starts with 0");
                    out.offsets.push(last + row.offsets[1]);
                }
                ColumnArray::Histogram(out)
            }
        }
    }

    /// Slice the array to `[offset..offset + length]`.
    pub fn slice(&self, offset: usize, length: usize) -> Self {
        let end = (offset + length).min(self.len());
        let start = offset.min(end);
        let slice_val = |v: &Option<Vec<bool>>| v.as_ref().map(|b| b[start..end].to_vec());
        match self {
            ColumnArray::UInt64 { values, validity } => ColumnArray::UInt64 {
                values: values[start..end].to_vec(),
                validity: slice_val(validity),
            },
            ColumnArray::Int64 { values, validity } => ColumnArray::Int64 {
                values: values[start..end].to_vec(),
                validity: slice_val(validity),
            },
            ColumnArray::UInt8 { values, validity } => ColumnArray::UInt8 {
                values: values[start..end].to_vec(),
                validity: slice_val(validity),
            },
            ColumnArray::Float64 { values, validity } => ColumnArray::Float64 {
                values: values[start..end].to_vec(),
                validity: slice_val(validity),
            },
            ColumnArray::Boolean { values, validity } => ColumnArray::Boolean {
                values: values[start..end].to_vec(),
                validity: slice_val(validity),
            },
            ColumnArray::Utf8 { values, validity } => ColumnArray::Utf8 {
                values: values[start..end].to_vec(),
                validity: slice_val(validity),
            },
            ColumnArray::Binary { values, validity } => ColumnArray::Binary {
                values: values[start..end].to_vec(),
                validity: slice_val(validity),
            },
            ColumnArray::CellHex(cells) => ColumnArray::CellHex(cells[start..end].to_vec()),
            ColumnArray::Histogram(column) => ColumnArray::Histogram(column.slice(start, end)),
        }
    }
}

/// A batch of columnar arrays conforming to a [`ColumnSchema`].
#[derive(Debug, Clone, PartialEq)]
pub struct RecordBatch {
    pub schema: Arc<ColumnSchema>,
    pub columns: Vec<ColumnArray>,
    pub num_rows: usize,
}

impl RecordBatch {
    pub fn try_new(schema: Arc<ColumnSchema>, columns: Vec<ColumnArray>) -> Result<Self> {
        if schema.fields.len() != columns.len() {
            return Err(DggsStreamError::InvalidParameter(format!(
                "Schema field count ({}) does not match column count ({})",
                schema.fields.len(),
                columns.len()
            )));
        }
        let num_rows = columns.first().map(|c| c.len()).unwrap_or(0);
        for (i, col) in columns.iter().enumerate() {
            if col.len() != num_rows {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "Column {} length ({}) does not match batch row count ({})",
                    i,
                    col.len(),
                    num_rows
                )));
            }
            if col.data_type() != schema.fields[i].data_type {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "Column '{}' type {:?} does not match schema type {:?}",
                    schema.fields[i].name,
                    col.data_type(),
                    schema.fields[i].data_type
                )));
            }
        }
        Ok(Self {
            schema,
            columns,
            num_rows,
        })
    }

    /// Project a subset of columns by index.
    pub fn project(&self, indices: &[usize]) -> Result<Self> {
        let proj_schema = Arc::new(self.schema.project(indices)?);
        let mut proj_cols = Vec::with_capacity(indices.len());
        for &idx in indices {
            proj_cols.push(self.columns[idx].clone());
        }
        Ok(Self {
            schema: proj_schema,
            columns: proj_cols,
            num_rows: self.num_rows,
        })
    }

    /// Return a row-sliced `RecordBatch`.
    pub fn slice(&self, offset: usize, length: usize) -> Self {
        let end = (offset + length).min(self.num_rows);
        let start = offset.min(end);
        let num_rows = end - start;
        let columns = self
            .columns
            .iter()
            .map(|c| c.slice(start, num_rows))
            .collect();
        Self {
            schema: Arc::clone(&self.schema),
            columns,
            num_rows,
        }
    }

    /// Lookup column by name (case-insensitive).
    pub fn column_by_name(&self, name: &str) -> Option<&ColumnArray> {
        let idx = self.schema.index_of(name)?;
        self.columns.get(idx)
    }

    /// Convert a slice of [`MultiContinuousRecord`] into a columnar [`RecordBatch`].
    /// Supports optional column projection indices (`projection`) so expensive encodings
    /// (`h3_hex`, `wkb`, `quantiles`) are only computed if requested.
    pub fn from_continuous_records(
        records: &[MultiContinuousRecord],
        quantiles: &[QuantileTarget],
        projection: Option<&[usize]>,
    ) -> Result<Self> {
        Self::from_continuous_records_for(GridKind::H3, records, quantiles, projection)
    }

    /// Convert a slice of [`MultiContinuousRecord`] into a columnar [`RecordBatch`] for `grid`.
    pub fn from_continuous_records_for(
        grid: GridKind,
        records: &[MultiContinuousRecord],
        quantiles: &[QuantileTarget],
        projection: Option<&[usize]>,
    ) -> Result<Self> {
        Self::from_continuous_records_with(
            grid,
            &OutputPolicy::default(),
            records,
            quantiles,
            projection,
        )
    }

    /// [`Self::from_continuous_records_for`] under an [`OutputPolicy`]: statistics are
    /// rounded to its decimals, and a cell without samples takes its NoData value (NULL
    /// without one).
    pub fn from_continuous_records_with(
        grid: GridKind,
        policy: &OutputPolicy,
        records: &[MultiContinuousRecord],
        quantiles: &[QuantileTarget],
        projection: Option<&[usize]>,
    ) -> Result<Self> {
        Self::from_continuous_records_with_parallel(
            grid,
            policy,
            records,
            quantiles,
            projection,
            rayon::current_thread_index().is_none(),
        )
    }

    fn from_continuous_records_with_parallel(
        grid: GridKind,
        policy: &OutputPolicy,
        records: &[MultiContinuousRecord],
        quantiles: &[QuantileTarget],
        projection: Option<&[usize]>,
        parallel: bool,
    ) -> Result<Self> {
        let output_columns = continuous_output_columns(grid, quantiles);
        let full_schema = schema_from_output_columns(&output_columns).with_output_policy(policy);
        let output_role = |idx: usize| output_columns[idx].role;
        let active_indices: Vec<usize> = match projection {
            Some(indices) => indices.to_vec(),
            None => (0..full_schema.fields.len()).collect(),
        };
        let schema = Arc::new(full_schema.project(&active_indices)?);
        let n = records.len();
        let needs_stats = active_indices.iter().any(|&i| {
            matches!(
                output_role(i),
                OutputColumn::Mean
                    | OutputColumn::Stddev
                    | OutputColumn::Min
                    | OutputColumn::Max
                    | OutputColumn::Sum
            )
        });
        let stats: Vec<ContinuousStats> = if needs_stats {
            if parallel && n >= PARALLEL_STATS_MIN_ROWS {
                records
                    .par_iter()
                    .with_min_len(512)
                    .map(|r| policy.continuous(&r.accumulator))
                    .collect()
            } else {
                records
                    .iter()
                    .map(|r| policy.continuous(&r.accumulator))
                    .collect()
            }
        } else {
            Vec::new()
        };

        // Evaluate every projected quantile column with one sketch sweep per
        // record, rather than one sweep per (record, column).
        let mut q_targets: Vec<usize> = active_indices
            .iter()
            .filter_map(|&c| match output_role(c) {
                OutputColumn::Quantile(target) => Some(target),
                _ => None,
            })
            .collect();
        q_targets.sort_unstable();
        q_targets.dedup();
        let q_values: Vec<Vec<f64>> = if q_targets.is_empty() {
            Vec::new()
        } else {
            let plan = QuantilePlan::new(q_targets.iter().map(|&i| &quantiles[i]));
            let mut columns: Vec<Vec<f64>> =
                (0..plan.len()).map(|_| Vec::with_capacity(n)).collect();
            let mut row = Vec::with_capacity(plan.len());
            for r in records {
                plan.evaluate_into(&r.accumulator, &mut row);
                for (column, &v) in columns.iter_mut().zip(&row) {
                    column.push(v);
                }
            }
            columns
        };

        let mut columns = Vec::with_capacity(active_indices.len());
        for &col_idx in &active_indices {
            let col = match output_role(col_idx) {
                OutputColumn::CellIndex => ColumnArray::UInt64 {
                    values: records.iter().map(|r| r.cell_id).collect(),
                    validity: None,
                },
                OutputColumn::CellHex => {
                    let values = encode_hex_column(records, |r| r.cell_id, parallel);
                    ColumnArray::Utf8 {
                        values,
                        validity: None,
                    }
                }
                OutputColumn::Mean => optional_f64_column(stats.iter().map(|s| s.mean)),
                OutputColumn::Stddev => optional_f64_column(stats.iter().map(|s| s.stddev)),
                OutputColumn::SampleCount => ColumnArray::Float64 {
                    values: records.iter().map(|r| r.accumulator.count).collect(),
                    validity: None,
                },
                OutputColumn::Min => optional_f64_column(stats.iter().map(|s| s.min)),
                OutputColumn::Max => optional_f64_column(stats.iter().map(|s| s.max)),
                OutputColumn::Sum => ColumnArray::Float64 {
                    values: stats.iter().map(|s| s.sum).collect(),
                    validity: None,
                },
                OutputColumn::Resolution => ColumnArray::UInt8 {
                    values: records.iter().map(|r| r.resolution).collect(),
                    validity: None,
                },
                OutputColumn::Wkb => {
                    let values = encode_wkb_column(grid, records, |r| r.cell_id, parallel);
                    ColumnArray::Binary {
                        values,
                        validity: None,
                    }
                }
                OutputColumn::Quantile(target) => {
                    // `project` above rejected out-of-range columns, so every
                    // projected quantile column is in `q_targets`.
                    let slot = q_targets.binary_search(&target).map_err(|_| {
                        DggsStreamError::InvalidParameter(format!(
                            "Quantile target {target} is not configured"
                        ))
                    })?;
                    optional_f64_column(
                        records
                            .iter()
                            .zip(&q_values[slot])
                            .map(|(r, &val)| policy.derived(r.accumulator.count, val)),
                    )
                }
                _ => unreachable!(),
            };
            columns.push(col);
        }

        Ok(Self {
            schema,
            columns,
            num_rows: n,
        })
    }

    /// Convert a slice of [`MultiCategoricalRecord`] into a Wide-format [`RecordBatch`].
    pub fn from_categorical_wide_records(
        records: &[MultiCategoricalRecord],
        projection: Option<&[usize]>,
    ) -> Result<Self> {
        Self::from_categorical_wide_records_for(GridKind::H3, records, projection)
    }

    /// Convert a slice of [`MultiCategoricalRecord`] into a Wide-format [`RecordBatch`] for `grid`.
    pub fn from_categorical_wide_records_for(
        grid: GridKind,
        records: &[MultiCategoricalRecord],
        projection: Option<&[usize]>,
    ) -> Result<Self> {
        Self::from_categorical_wide_records_with(
            grid,
            &OutputPolicy::default(),
            records,
            projection,
        )
    }

    /// [`Self::from_categorical_wide_records_for`] under an [`OutputPolicy`]: fractions
    /// and entropy are rounded to its decimals, and a cell without samples takes its
    /// NoData value as class (NULL without an integral one).
    pub fn from_categorical_wide_records_with(
        grid: GridKind,
        policy: &OutputPolicy,
        records: &[MultiCategoricalRecord],
        projection: Option<&[usize]>,
    ) -> Result<Self> {
        Self::from_categorical_wide_records_hist(grid, policy, None, records, projection)
    }

    /// [`Self::from_categorical_wide_records_with`] with the `histogram` column built as
    /// `histogram` asks (a list of structs) instead of JSON text.
    pub fn from_categorical_wide_records_hist(
        grid: GridKind,
        policy: &OutputPolicy,
        histogram: Option<&crate::histogram::HistogramSpec>,
        records: &[MultiCategoricalRecord],
        projection: Option<&[usize]>,
    ) -> Result<Self> {
        Self::from_categorical_wide_records_hist_parallel(
            grid,
            policy,
            histogram,
            records,
            projection,
            rayon::current_thread_index().is_none(),
        )
    }

    fn from_categorical_wide_records_hist_parallel(
        grid: GridKind,
        policy: &OutputPolicy,
        histogram: Option<&crate::histogram::HistogramSpec>,
        records: &[MultiCategoricalRecord],
        projection: Option<&[usize]>,
        parallel: bool,
    ) -> Result<Self> {
        let output_columns = categorical_wide_output_columns(grid);
        let full_schema = schema_from_output_columns(&output_columns)
            .with_output_policy(policy)
            .with_histogram(histogram);
        let output_role = |idx: usize| output_columns[idx].role;
        let active_indices: Vec<usize> = match projection {
            Some(indices) => indices.to_vec(),
            None => (0..full_schema.fields.len()).collect(),
        };
        let schema = Arc::new(full_schema.project(&active_indices)?);
        let n = records.len();

        // Majority and entropy are computed once per record, and only if projected.
        let needs_stats = active_indices.iter().any(|&i| {
            matches!(
                output_role(i),
                OutputColumn::MajorityClass
                    | OutputColumn::MajorityFraction
                    | OutputColumn::MajorityCount
                    | OutputColumn::Entropy
            )
        });
        let stats: Vec<CategoricalStats> = if needs_stats {
            if parallel && n >= PARALLEL_STATS_MIN_ROWS {
                records
                    .par_iter()
                    .with_min_len(512)
                    .map(|r| policy.categorical(&r.accumulator))
                    .collect()
            } else {
                records
                    .iter()
                    .map(|r| policy.categorical(&r.accumulator))
                    .collect()
            }
        } else {
            Vec::new()
        };

        let mut columns = Vec::with_capacity(active_indices.len());
        for &col_idx in &active_indices {
            let col = match output_role(col_idx) {
                OutputColumn::CellIndex => ColumnArray::UInt64 {
                    values: records.iter().map(|r| r.cell_id).collect(),
                    validity: None,
                },
                OutputColumn::CellHex => ColumnArray::Utf8 {
                    values: encode_hex_column(records, |r| r.cell_id, parallel),
                    validity: None,
                },
                OutputColumn::MajorityClass => {
                    optional_i64_column(stats.iter().map(|s| s.majority_class))
                }
                OutputColumn::MajorityFraction => ColumnArray::Float64 {
                    values: stats.iter().map(|s| s.majority_fraction).collect(),
                    validity: None,
                },
                OutputColumn::MajorityCount => ColumnArray::Float64 {
                    values: stats.iter().map(|s| s.majority_count).collect(),
                    validity: None,
                },
                OutputColumn::DistinctClassCount => ColumnArray::Int64 {
                    values: records
                        .iter()
                        .map(|r| r.accumulator.unique_classes() as i64)
                        .collect(),
                    validity: None,
                },
                OutputColumn::TotalCount => ColumnArray::Float64 {
                    values: records.iter().map(|r| r.accumulator.total_count).collect(),
                    validity: None,
                },
                OutputColumn::Histogram => match histogram {
                    Some(spec) => {
                        let mut column = HistogramColumn::new(spec.is_binned());
                        let mut entries = Vec::new();
                        for r in records {
                            spec.entries_into(&r.accumulator, &mut entries);
                            if let Some(decimals) = policy.decimals {
                                for e in &mut entries {
                                    e.weight = crate::aggregator::output_policy::round_decimals(
                                        e.weight, decimals,
                                    );
                                }
                            }
                            column.push(&entries);
                        }
                        ColumnArray::Histogram(column)
                    }
                    None => ColumnArray::Utf8 {
                        values: if parallel && n >= PARALLEL_HIST_MIN_ROWS {
                            records
                                .par_iter()
                                .with_min_len(128)
                                .map(|r| r.accumulator.histogram_json())
                                .collect()
                        } else {
                            records
                                .iter()
                                .map(|r| r.accumulator.histogram_json())
                                .collect()
                        },
                        validity: None,
                    },
                },
                OutputColumn::Resolution => ColumnArray::UInt8 {
                    values: records.iter().map(|r| r.resolution).collect(),
                    validity: None,
                },
                OutputColumn::Entropy => ColumnArray::Float64 {
                    values: stats.iter().map(|s| s.shannon_entropy).collect(),
                    validity: None,
                },
                OutputColumn::Wkb => ColumnArray::Binary {
                    values: encode_wkb_column(grid, records, |r| r.cell_id, parallel),
                    validity: None,
                },
                _ => unreachable!(),
            };
            columns.push(col);
        }

        Ok(Self {
            schema,
            columns,
            num_rows: n,
        })
    }
}

const PARALLEL_WKB_MIN_ROWS: usize = 128;
const PARALLEL_HEX_MIN_ROWS: usize = 512;
const PARALLEL_HIST_MIN_ROWS: usize = 256;
const PARALLEL_STATS_MIN_ROWS: usize = 2048;

fn encode_wkb_column<T: Sync>(
    grid: GridKind,
    records: &[T],
    cell_id: impl Fn(&T) -> u64 + Sync,
    parallel: bool,
) -> Vec<Vec<u8>> {
    if parallel && records.len() >= PARALLEL_WKB_MIN_ROWS {
        records
            .par_iter()
            .with_min_len(64)
            .map_init(
                || [0u8; WKB_BUF_LEN],
                |wkb_buf, r| match cell_index_to_wkb(grid, cell_id(r), wkb_buf) {
                    Some(len) => wkb_buf[..len].to_vec(),
                    None => Vec::new(),
                },
            )
            .collect()
    } else {
        let mut wkb_buf: WkbBuf = [0u8; WKB_BUF_LEN];
        let mut values = Vec::with_capacity(records.len());
        for r in records {
            if let Some(len) = cell_index_to_wkb(grid, cell_id(r), &mut wkb_buf) {
                values.push(wkb_buf[..len].to_vec());
            } else {
                values.push(Vec::new());
            }
        }
        values
    }
}

fn encode_hex_column<T: Sync>(
    records: &[T],
    cell_id: impl Fn(&T) -> u64 + Sync,
    parallel: bool,
) -> Vec<String> {
    if parallel && records.len() >= PARALLEL_HEX_MIN_ROWS {
        records
            .par_iter()
            .with_min_len(256)
            .map(|r| fast_hex_string(cell_id(r)))
            .collect()
    } else {
        records
            .iter()
            .map(|r| fast_hex_string(cell_id(r)))
            .collect()
    }
}

/// A `Float64` column from optional values, with a validity bitmap only if one is `None`.
fn optional_f64_column(values: impl Iterator<Item = Option<f64>>) -> ColumnArray {
    let cap = values.size_hint().0;
    let mut out = Vec::with_capacity(cap);
    let mut validity: Option<Vec<bool>> = None;
    for value in values {
        match value {
            Some(v) => {
                if let Some(valid) = &mut validity {
                    valid.push(true);
                }
                out.push(v);
            }
            None => {
                let valid = validity.get_or_insert_with(|| {
                    let mut v = Vec::with_capacity(cap.max(out.len() + 1));
                    v.resize(out.len(), true);
                    v
                });
                valid.push(false);
                out.push(0.0);
            }
        }
    }
    ColumnArray::Float64 {
        values: out,
        validity,
    }
}

/// An `Int64` column from optional values, with a validity bitmap only if one is `None`.
fn optional_i64_column(values: impl Iterator<Item = Option<i64>>) -> ColumnArray {
    let cap = values.size_hint().0;
    let mut out = Vec::with_capacity(cap);
    let mut validity: Option<Vec<bool>> = None;
    for value in values {
        match value {
            Some(v) => {
                if let Some(valid) = &mut validity {
                    valid.push(true);
                }
                out.push(v);
            }
            None => {
                let valid = validity.get_or_insert_with(|| {
                    let mut v = Vec::with_capacity(cap.max(out.len() + 1));
                    v.resize(out.len(), true);
                    v
                });
                valid.push(false);
                out.push(0);
            }
        }
    }
    ColumnArray::Int64 {
        values: out,
        validity,
    }
}

/// Categorical output layout mode (`Wide` vs `Long`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CategoricalFormat {
    Wide,
    Long,
}

/// Whether a continuous-schema projection selects any of the `num_quantiles`
/// quantile columns (indices 10 and up). `None` selects every column.
pub fn quantiles_projected(projection: Option<&[usize]>, num_quantiles: usize) -> bool {
    num_quantiles > 0
        && projection.is_none_or(|cols| cols.iter().any(|&c| (10..10 + num_quantiles).contains(&c)))
}

fn open_mosaic(paths: &[PathBuf], config: &MultiResolutionConfig) -> Result<Arc<MosaicReader>> {
    Ok(Arc::new(MosaicReader::open(
        paths,
        config.bbox,
        config.custom_crs.as_deref(),
        config.overlap_rule,
    )?))
}

/// Streaming state shared by continuous and categorical batch readers.
struct BatchReaderState<S: RecordStreamer> {
    streamer: S,
    projection: Option<Vec<usize>>,
    schema: Arc<ColumnSchema>,
    batch_size: usize,
    remaining_limit: Option<usize>,
    finished: bool,
}

impl<S: RecordStreamer> BatchReaderState<S> {
    fn new(
        streamer: S,
        full_schema: ColumnSchema,
        projection: Option<Vec<usize>>,
        batch_size: usize,
        limit: Option<usize>,
    ) -> Result<Self> {
        let schema = match &projection {
            Some(indices) => Arc::new(full_schema.project(indices)?),
            None => Arc::new(full_schema),
        };
        Ok(Self {
            streamer,
            projection,
            schema,
            batch_size: batch_size.max(1),
            remaining_limit: limit,
            finished: false,
        })
    }

    fn schema(&self) -> Arc<ColumnSchema> {
        Arc::clone(&self.schema)
    }

    fn batch_target(&mut self) -> Option<usize> {
        if self.remaining_limit == Some(0) {
            self.finished = true;
            return None;
        }
        Some(match self.remaining_limit {
            Some(rem) => self.batch_size.min(rem),
            None => self.batch_size,
        })
    }

    fn account_rows(&mut self, count: usize) {
        if let Some(rem) = &mut self.remaining_limit {
            *rem = rem.saturating_sub(count);
        }
    }

    /// Drain one cell-record batch and serialize it with the reader-specific conversion.
    fn next_record_batch(
        &mut self,
        build: impl FnOnce(&S, &[S::Record], Option<&[usize]>) -> Result<RecordBatch>,
    ) -> Option<Result<RecordBatch>> {
        if self.finished {
            return None;
        }
        let target = self.batch_target()?;
        let mut records = Vec::with_capacity(target);
        match self.streamer.drain_completed_into(target, |_, rec| {
            records.push(rec);
        }) {
            Ok(0) => {
                self.finished = true;
                None
            }
            Ok(count) => {
                self.account_rows(count);
                Some(build(&self.streamer, &records, self.projection.as_deref()))
            }
            Err(e) => {
                self.finished = true;
                Some(Err(e))
            }
        }
    }
}

/// Streaming iterator yielding [`RecordBatch`]es for continuous H3 raster aggregation.
pub struct ContinuousBatchReader {
    core: BatchReaderState<MultiScanHorizonStreamer>,
    quantiles: Vec<QuantileTarget>,
}

impl ContinuousBatchReader {
    pub fn open(
        paths: &[PathBuf],
        config: &MultiResolutionConfig,
        projection: Option<Vec<usize>>,
        batch_size: usize,
        limit: Option<usize>,
    ) -> Result<Self> {
        let mosaic = open_mosaic(paths, config)?;
        // A quantile sketch is a boxed, growing bin map per cell; build them
        // only when a quantile column is actually projected.
        let streamer = if quantiles_projected(projection.as_deref(), config.quantiles.len()) {
            MultiScanHorizonStreamer::new_mosaic(mosaic, config)?
        } else {
            let mut config = config.clone();
            config.quantiles.clear();
            MultiScanHorizonStreamer::new_mosaic(mosaic, &config)?
        };
        Self::from_streamer(
            streamer,
            config.quantiles.clone(),
            projection,
            batch_size,
            limit,
        )
    }

    pub fn from_streamer(
        streamer: MultiScanHorizonStreamer,
        quantiles: Vec<QuantileTarget>,
        projection: Option<Vec<usize>>,
        batch_size: usize,
        limit: Option<usize>,
    ) -> Result<Self> {
        let full_schema = ColumnSchema::continuous_for(streamer.grid(), &quantiles)
            .with_output_policy(&streamer.output_policy());
        Ok(Self {
            core: BatchReaderState::new(streamer, full_schema, projection, batch_size, limit)?,
            quantiles,
        })
    }

    pub fn schema(&self) -> Arc<ColumnSchema> {
        self.core.schema()
    }

    /// Whether the underlying streamer builds per-cell quantile sketches.
    pub fn tracks_quantiles(&self) -> bool {
        self.core.streamer.track_quantiles()
    }

    /// Valid sample points dropped by failed or out-of-domain coordinate
    /// transforms so far (see `transform_failures` on the streamers).
    pub fn transform_failures(&self) -> u64 {
        self.core.streamer.transform_failures()
    }
}

impl Iterator for ContinuousBatchReader {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.core
            .next_record_batch(|streamer, records, projection| {
                let grid = streamer.grid();
                let policy = streamer.output_policy();
                let quantiles = &self.quantiles;
                let build = || {
                    streamer.run_serialize(|parallel| {
                        RecordBatch::from_continuous_records_with_parallel(
                            grid, &policy, records, quantiles, projection, parallel,
                        )
                    })
                };
                match streamer.run_profile() {
                    Some(profile) => {
                        profile.count(
                            crate::run_profile::Counter::RowsSerialized,
                            records.len() as u64,
                        );
                        profile.time(crate::run_profile::Phase::Serialize, build)
                    }
                    None => build(),
                }
            })
    }
}

/// Streaming iterator yielding [`RecordBatch`]es for categorical H3 raster aggregation.
pub struct CategoricalBatchReader {
    core: BatchReaderState<MultiCategoricalHorizonStreamer>,
    format: CategoricalFormat,
    long_cursor: CategoricalLongCursor,
}

impl CategoricalBatchReader {
    pub fn open(
        paths: &[PathBuf],
        config: &MultiResolutionConfig,
        format: CategoricalFormat,
        projection: Option<Vec<usize>>,
        batch_size: usize,
        limit: Option<usize>,
    ) -> Result<Self> {
        let mosaic = open_mosaic(paths, config)?;
        let streamer = MultiCategoricalHorizonStreamer::new_mosaic(mosaic, config)?;
        Self::from_streamer(streamer, format, projection, batch_size, limit)
    }

    pub fn from_streamer(
        streamer: MultiCategoricalHorizonStreamer,
        format: CategoricalFormat,
        projection: Option<Vec<usize>>,
        batch_size: usize,
        limit: Option<usize>,
    ) -> Result<Self> {
        let full_schema = match format {
            CategoricalFormat::Wide => ColumnSchema::categorical_wide_for(streamer.grid()),
            CategoricalFormat::Long => ColumnSchema::categorical_long_for(streamer.grid()),
        }
        .with_output_policy(&streamer.output_policy())
        .with_histogram(streamer.histogram());
        // Long-format columns 7/8 are the entropy aliases; skip the per-cell
        // log pass when neither is projected.
        let with_entropy = projection
            .as_ref()
            .is_none_or(|cols| cols.iter().any(|&c| c == 7 || c == 8));
        Ok(Self {
            core: BatchReaderState::new(streamer, full_schema, projection, batch_size, limit)?,
            format,
            long_cursor: CategoricalLongCursor::new(with_entropy),
        })
    }

    pub fn schema(&self) -> Arc<ColumnSchema> {
        self.core.schema()
    }

    /// Valid sample points dropped by failed or out-of-domain coordinate
    /// transforms so far (see `transform_failures` on the streamers).
    pub fn transform_failures(&self) -> u64 {
        self.core.streamer.transform_failures()
    }

    fn next_long_batch(&mut self, target: usize) -> Option<Result<RecordBatch>> {
        // Expand one cell at a time and only as far as this batch needs, so a
        // high-cardinality cell never materializes more rows than requested.
        let policy = self.core.streamer.output_policy();
        let mut rows: Vec<CategoricalLongRow> = Vec::with_capacity(target);
        while rows.len() < target {
            if self.long_cursor.remaining() > 0 {
                self.long_cursor
                    .emit_into(target - rows.len(), |row| rows.push(row));
                continue;
            }
            if self.core.finished {
                break;
            }
            let cursor = &mut self.long_cursor;
            let mut empty_cell = None;
            match self.core.streamer.drain_completed_into(1, |_, rec| {
                if rec.accumulator.total_count > 0.0 {
                    cursor.load(&rec);
                } else {
                    // Only `NodataPolicy::Emit` streams hold such cells: one row with
                    // no samples stands for the cell.
                    empty_cell = Some((rec.cell_id, rec.resolution));
                }
            }) {
                Ok(0) => self.core.finished = true,
                Ok(_) => {}
                Err(e) => {
                    self.core.finished = true;
                    return Some(Err(e));
                }
            }
            if let Some((cell_u64, resolution)) = empty_cell {
                rows.push(CategoricalLongRow {
                    cell_u64,
                    resolution,
                    category: policy.nodata_class().unwrap_or(0),
                    count: 0.0,
                    fraction: 0.0,
                    total_count: 0.0,
                    entropy: 0.0,
                    distinct_classes: 0,
                });
            }
        }

        if rows.is_empty() {
            self.core.finished = true;
            return None;
        }

        let n = rows.len();
        self.core.account_rows(n);

        let grid = self.core.streamer.grid();
        let schema = Arc::clone(&self.core.schema);
        let projection = self.core.projection.as_deref();
        let build = || {
            self.core.streamer.run_serialize(|parallel| {
                let output_columns = categorical_long_output_columns(grid);
                let full_schema =
                    schema_from_output_columns(&output_columns).with_output_policy(&policy);
                let output_role = |idx: usize| output_columns[idx].role;
                let null_class = policy.nodata_class().is_none();
                let active_indices: Vec<usize> = match projection {
                    Some(indices) => indices.to_vec(),
                    None => (0..full_schema.fields.len()).collect(),
                };

                let mut columns = Vec::with_capacity(active_indices.len());
                for &col_idx in &active_indices {
                    let col = match output_role(col_idx) {
                        OutputColumn::CellIndex => ColumnArray::UInt64 {
                            values: rows.iter().map(|r| r.cell_u64).collect(),
                            validity: None,
                        },
                        OutputColumn::CellHex => ColumnArray::Utf8 {
                            values: encode_hex_column(&rows, |r| r.cell_u64, parallel),
                            validity: None,
                        },
                        OutputColumn::Category => optional_i64_column(rows.iter().map(|r| {
                            // A row without samples carries the NoData class, or NULL.
                            (r.total_count > 0.0 || !null_class).then_some(r.category)
                        })),
                        OutputColumn::CategoryCount => ColumnArray::Float64 {
                            values: rows.iter().map(|r| r.count).collect(),
                            validity: None,
                        },
                        OutputColumn::Fraction => ColumnArray::Float64 {
                            values: rows.iter().map(|r| policy.round(r.fraction)).collect(),
                            validity: None,
                        },
                        OutputColumn::TotalCount => ColumnArray::Float64 {
                            values: rows.iter().map(|r| r.total_count).collect(),
                            validity: None,
                        },
                        OutputColumn::Resolution => ColumnArray::UInt8 {
                            values: rows.iter().map(|r| r.resolution).collect(),
                            validity: None,
                        },
                        OutputColumn::Entropy => ColumnArray::Float64 {
                            values: rows.iter().map(|r| policy.round(r.entropy)).collect(),
                            validity: None,
                        },
                        OutputColumn::DistinctClassCount => ColumnArray::Int64 {
                            values: rows.iter().map(|r| r.distinct_classes).collect(),
                            validity: None,
                        },
                        OutputColumn::Wkb => ColumnArray::Binary {
                            values: encode_wkb_column(grid, &rows, |r| r.cell_u64, parallel),
                            validity: None,
                        },
                        _ => unreachable!(),
                    };
                    columns.push(col);
                }

                Ok(RecordBatch {
                    schema,
                    columns,
                    num_rows: n,
                })
            })
        };
        let batch = match self.core.streamer.run_profile() {
            Some(profile) => {
                profile.count(crate::run_profile::Counter::RowsSerialized, n as u64);
                profile.time(crate::run_profile::Phase::Serialize, build)
            }
            None => build(),
        };
        Some(batch)
    }
}

impl Iterator for CategoricalBatchReader {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.format {
            CategoricalFormat::Wide => {
                self.core
                    .next_record_batch(|streamer, records, projection| {
                        let grid = streamer.grid();
                        let policy = streamer.output_policy();
                        let histogram = streamer.histogram();
                        let build = || {
                            streamer.run_serialize(|parallel| {
                                RecordBatch::from_categorical_wide_records_hist_parallel(
                                    grid, &policy, histogram, records, projection, parallel,
                                )
                            })
                        };
                        match streamer.run_profile() {
                            Some(profile) => {
                                profile.count(
                                    crate::run_profile::Counter::RowsSerialized,
                                    records.len() as u64,
                                );
                                profile.time(crate::run_profile::Phase::Serialize, build)
                            }
                            None => build(),
                        }
                    })
            }
            CategoricalFormat::Long => {
                let target = self.core.batch_target()?;
                self.next_long_batch(target)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregator::accumulator::ContinuousAccumulator;
    use crate::aggregator::categorical::CategoricalAccumulator;

    #[test]
    fn optional_f64_column_validity_bitmap() {
        // No None values: validity must be None (no bitmap).
        let col = optional_f64_column(vec![Some(1.0), Some(2.0), Some(3.0)].into_iter());
        match &col {
            ColumnArray::Float64 { values, validity } => {
                assert_eq!(values, &[1.0, 2.0, 3.0]);
                assert!(
                    validity.is_none(),
                    "no None values means no validity bitmap"
                );
            }
            _ => panic!("expected Float64 column"),
        }

        // First value is None: validity must start with false, not true.
        let col = optional_f64_column(vec![None, Some(1.0), Some(2.0)].into_iter());
        match &col {
            ColumnArray::Float64 { values, validity } => {
                assert_eq!(values, &[0.0, 1.0, 2.0]);
                assert_eq!(validity.as_deref(), Some(&[false, true, true][..]));
            }
            _ => panic!("expected Float64 column"),
        }

        // Last value is None: validity ends with false.
        let col = optional_f64_column(vec![Some(1.0), Some(2.0), None].into_iter());
        match &col {
            ColumnArray::Float64 { values, validity } => {
                assert_eq!(values, &[1.0, 2.0, 0.0]);
                assert_eq!(validity.as_deref(), Some(&[true, true, false][..]));
            }
            _ => panic!("expected Float64 column"),
        }

        // Single None value: validity = [false], values = [0.0].
        let col = optional_f64_column(vec![None].into_iter());
        match &col {
            ColumnArray::Float64 { values, validity } => {
                assert_eq!(values, &[0.0]);
                assert_eq!(validity.as_deref(), Some(&[false][..]));
            }
            _ => panic!("expected Float64 column"),
        }

        // All None: every position invalid.
        let col = optional_f64_column(vec![None, None, None].into_iter());
        match &col {
            ColumnArray::Float64 { values, validity } => {
                assert_eq!(values, &[0.0, 0.0, 0.0]);
                assert_eq!(validity.as_deref(), Some(&[false, false, false][..]));
            }
            _ => panic!("expected Float64 column"),
        }
    }

    #[test]
    fn optional_i64_column_validity_bitmap() {
        // No None values: validity must be None (no bitmap).
        let col = optional_i64_column(vec![Some(1), Some(2), Some(3)].into_iter());
        match &col {
            ColumnArray::Int64 { values, validity } => {
                assert_eq!(values, &[1, 2, 3]);
                assert!(
                    validity.is_none(),
                    "no None values means no validity bitmap"
                );
            }
            _ => panic!("expected Int64 column"),
        }

        // First value is None: validity must start with false.
        let col = optional_i64_column(vec![None, Some(1), Some(2)].into_iter());
        match &col {
            ColumnArray::Int64 { values, validity } => {
                assert_eq!(values, &[0, 1, 2]);
                assert_eq!(validity.as_deref(), Some(&[false, true, true][..]));
            }
            _ => panic!("expected Int64 column"),
        }

        // Mixed: None in the middle.
        let col = optional_i64_column(vec![Some(1), None, Some(3)].into_iter());
        match &col {
            ColumnArray::Int64 { values, validity } => {
                assert_eq!(values, &[1, 0, 3]);
                assert_eq!(validity.as_deref(), Some(&[true, false, true][..]));
            }
            _ => panic!("expected Int64 column"),
        }

        // Empty input: no values, no validity.
        let col = optional_i64_column(Vec::<Option<i64>>::new().into_iter());
        match &col {
            ColumnArray::Int64 { values, validity } => {
                assert!(values.is_empty());
                assert!(validity.is_none());
            }
            _ => panic!("expected Int64 column"),
        }
    }

    #[test]
    // Under Miri this takes ~30 minutes and trips crossbeam-epoch's Stacked Borrows issue in
    // rayon; the unsafe byte views it reaches are covered by the serial IPC tests.
    #[cfg_attr(miri, ignore)]
    fn parallel_record_batch_matches_serial_across_all_grids() {
        let policy = OutputPolicy::default();
        for grid in GridKind::ALL {
            let res = 4u8;
            let mut cont_records = Vec::with_capacity(2100);
            let mut cat_records = Vec::with_capacity(2100);
            for i in 0..2100usize {
                let lat = -60.0 + (i % 120) as f64;
                let lon = -170.0 + ((i / 120) * 18) as f64;
                let cell_id = grid.cell_at(lat, lon, res).unwrap();

                let mut acc = ContinuousAccumulator::default();
                acc.update(i as f64);
                if i % 3 != 0 {
                    acc.update((i as f64) * 2.0 + 1.0);
                }
                cont_records.push(MultiContinuousRecord {
                    resolution: res,
                    cell_id,
                    accumulator: acc,
                });

                let mut cacc = CategoricalAccumulator::default();
                cacc.update(if i == 0 { i64::MIN } else { -(i as i64) });
                cacc.update(if i == 1 { i64::MAX } else { (i % 5) as i64 });
                cat_records.push(MultiCategoricalRecord {
                    resolution: res,
                    cell_id,
                    accumulator: cacc,
                });
            }

            let serial_cont = RecordBatch::from_continuous_records_with_parallel(
                grid,
                &policy,
                &cont_records,
                &[],
                None,
                false,
            )
            .unwrap();
            let parallel_cont = RecordBatch::from_continuous_records_with_parallel(
                grid,
                &policy,
                &cont_records,
                &[],
                None,
                true,
            )
            .unwrap();
            assert_eq!(serial_cont, parallel_cont, "continuous parity for {grid:?}");

            let serial_cat = RecordBatch::from_categorical_wide_records_hist_parallel(
                grid,
                &policy,
                None,
                &cat_records,
                None,
                false,
            )
            .unwrap();
            let parallel_cat = RecordBatch::from_categorical_wide_records_hist_parallel(
                grid,
                &policy,
                None,
                &cat_records,
                None,
                true,
            )
            .unwrap();
            assert_eq!(serial_cat, parallel_cat, "categorical parity for {grid:?}");
        }
    }
}
