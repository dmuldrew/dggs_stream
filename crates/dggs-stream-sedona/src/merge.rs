//! Aggregates that merge the partial cells of partitioned scans:
//! `h3_merge_partials(partial_state)` (continuous) and
//! `h3_merge_categorical_partials(partial_state)` (categorical). For partitioned scans with
//! `'ground_area=true'`, use `h3_merge_ground_area_partials(partial_state)` and
//! `h3_merge_categorical_ground_area_partials(partial_state)`. A state holds no cell, so the
//! aggregates merge the partial rows of every grid.
//!
//! Group the partial rows of every partition by cell and aggregate their `partial_state`:
//!
//! ```sql
//! SELECT h3_index, resolution, h3_merge_partials(partial_state) AS cell
//! FROM partial_rows
//! GROUP BY h3_index, resolution
//! ```
//!
//! Each returns a struct with the statistics columns a scan outputs (for example `mean`,
//! `stddev`, `count`, `min`, `max`, `sum`), computed exactly as the scan computes them.
//! Null states are skipped, like any SQL aggregate. Thresholds such as `count >= 4` belong
//! in a filter on the merged result. The intermediate aggregation state is the encoded
//! partial state itself, so DataFusion's multi-phase aggregation can spread the merge across
//! threads.

use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, StructArray};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion::common::{exec_err, ScalarValue};
use datafusion::error::Result;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Signature, TypeSignature, Volatility,
};
use dggs_stream_core::aggregator::accumulator::ContinuousAccumulator;
use dggs_stream_core::aggregator::area_accumulator::AreaAccumulator;
use dggs_stream_core::aggregator::area_categorical::CategoricalAreaAccumulator;
use dggs_stream_core::aggregator::categorical::CategoricalAccumulator;
use dggs_stream_core::aggregator::multi_horizon::{
    decode_partial_state, encode_partial_state, AccumulatorMerge, MultiCategoricalRecord,
    MultiContinuousRecord,
};
use dggs_stream_core::aggregator::OutputPolicy;
use dggs_stream_core::columnar::ground_area::{
    categorical_ground_area_schema, class_areas_json, ground_area_schema,
};
use dggs_stream_core::columnar::{ColumnArray, ColumnSchema, RecordBatch};
use dggs_stream_core::grid::GridKind;

use crate::convert::{from_column_array, to_arrow_type, to_df_error};

/// Upper bound on one decoded partial state, guarding against corrupt input.
const STATE_LIMIT: usize = 64 << 20;

/// Statistics columns of a continuous scan returned by `h3_merge_partials`.
const CONTINUOUS_COLUMNS: &[&str] = &["mean", "stddev", "count", "min", "max", "sum"];

/// Statistics columns of a wide categorical scan returned by `h3_merge_categorical_partials`.
const CATEGORICAL_COLUMNS: &[&str] = &[
    "majority_class",
    "majority_fraction",
    "majority_count",
    "unique_classes",
    "total_count",
    "histogram",
    "shannon_entropy",
    "entropy",
    "distinct_classes",
];

/// Statistics columns returned by `h3_merge_ground_area_partials`.
const GROUND_AREA_COLUMNS: &[&str] = &[
    "pixel_count",
    "retained_area_m2",
    "area_weighted_sum",
    "area_weighted_mean",
];

/// Statistics columns returned by `h3_merge_categorical_ground_area_partials`.
const CATEGORICAL_GROUND_AREA_COLUMNS: &[&str] = &[
    "pixel_count",
    "retained_area_m2",
    "majority_class",
    "majority_area_m2",
    "majority_fraction",
    "unique_classes",
    "class_areas_m2",
];

/// The merge aggregates, ready for `SessionContext::register_udaf`.
pub fn merge_udafs() -> Vec<AggregateUDF> {
    vec![
        AggregateUDF::new_from_impl(MergePartials::new(Kind::Continuous)),
        AggregateUDF::new_from_impl(MergePartials::new(Kind::Categorical)),
        AggregateUDF::new_from_impl(MergePartials::new(Kind::GroundArea)),
        AggregateUDF::new_from_impl(MergePartials::new(Kind::CategoricalGroundArea)),
    ]
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Kind {
    Continuous,
    Categorical,
    GroundArea,
    CategoricalGroundArea,
}

impl Kind {
    fn schema(self) -> ColumnSchema {
        match self {
            Kind::Continuous => ColumnSchema::continuous(&[]),
            Kind::Categorical => ColumnSchema::categorical_wide(),
            Kind::GroundArea => ground_area_schema(GridKind::H3, false),
            Kind::CategoricalGroundArea => categorical_ground_area_schema(GridKind::H3, false),
        }
    }

    fn columns(self) -> &'static [&'static str] {
        match self {
            Kind::Continuous => CONTINUOUS_COLUMNS,
            Kind::Categorical => CATEGORICAL_COLUMNS,
            Kind::GroundArea => GROUND_AREA_COLUMNS,
            Kind::CategoricalGroundArea => CATEGORICAL_GROUND_AREA_COLUMNS,
        }
    }

    /// Indices of the returned columns in the scan schema.
    fn projection(self) -> Vec<usize> {
        let schema = self.schema();
        self.columns()
            .iter()
            .map(|c| {
                schema
                    .index_of(c)
                    .expect("statistics column in scan schema")
            })
            .collect()
    }

    pub(crate) fn struct_fields(self) -> Fields {
        let schema = self.schema();
        self.projection()
            .into_iter()
            .map(|i| {
                let f = &schema.fields[i];
                Field::new(&f.name, to_arrow_type(f.data_type), true)
            })
            .collect()
    }
}

/// `h3_merge_partials`, `h3_merge_categorical_partials` and their ground-area counterparts.
#[derive(Debug)]
pub struct MergePartials {
    kind: Kind,
    signature: Signature,
}

impl MergePartials {
    fn new(kind: Kind) -> Self {
        let binary = [
            DataType::Binary,
            DataType::LargeBinary,
            DataType::BinaryView,
        ]
        .into_iter()
        .map(|t| TypeSignature::Exact(vec![t]))
        .collect();
        Self {
            kind,
            signature: Signature::one_of(binary, Volatility::Immutable),
        }
    }
}

impl PartialEq for MergePartials {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind
    }
}

impl Eq for MergePartials {}

impl Hash for MergePartials {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.kind.hash(state);
    }
}

impl AggregateUDFImpl for MergePartials {
    fn name(&self) -> &str {
        match self.kind {
            Kind::Continuous => "h3_merge_partials",
            Kind::Categorical => "h3_merge_categorical_partials",
            Kind::GroundArea => "h3_merge_ground_area_partials",
            Kind::CategoricalGroundArea => "h3_merge_categorical_ground_area_partials",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Struct(self.kind.struct_fields()))
    }

    fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(MergeAccumulator::new(self.kind)))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![partial_state_field(args.name)])
    }
}

#[derive(Debug)]
enum State {
    Empty,
    Continuous(ContinuousAccumulator),
    Categorical(Box<CategoricalAccumulator>),
    GroundArea(Box<AreaAccumulator>),
    CategoricalGroundArea(Box<CategoricalAreaAccumulator>),
}

#[derive(Debug)]
pub(crate) struct MergeAccumulator {
    kind: Kind,
    state: State,
}

/// The intermediate state of the aggregates here: one encoded partial state.
pub(crate) fn partial_state_field(name: &str) -> FieldRef {
    Arc::new(Field::new(
        format!("{name}[partial_state]"),
        DataType::Binary,
        true,
    ))
}

impl MergeAccumulator {
    pub(crate) fn new(kind: Kind) -> Self {
        Self {
            kind,
            state: State::Empty,
        }
    }

    /// The state of a continuous aggregate, to add values to.
    pub(crate) fn continuous(&mut self) -> &mut ContinuousAccumulator {
        if !matches!(self.state, State::Continuous(_)) {
            self.state = State::Continuous(ContinuousAccumulator::default());
        }
        match &mut self.state {
            State::Continuous(acc) => acc,
            _ => unreachable!("set above"),
        }
    }

    /// The state of a categorical aggregate, to add classes to.
    pub(crate) fn categorical(&mut self) -> &mut CategoricalAccumulator {
        if !matches!(self.state, State::Categorical(_)) {
            self.state = State::Categorical(Box::default());
        }
        match &mut self.state {
            State::Categorical(acc) => acc,
            _ => unreachable!("set above"),
        }
    }

    /// The encoded state, NULL when nothing was merged.
    pub(crate) fn encoded(&self) -> ScalarValue {
        ScalarValue::Binary(match &self.state {
            State::Empty => None,
            State::Continuous(acc) => Some(encode_partial_state(acc)),
            State::Categorical(acc) => Some(encode_partial_state(acc.as_ref())),
            State::GroundArea(acc) => Some(encode_partial_state(acc.as_ref())),
            State::CategoricalGroundArea(acc) => Some(encode_partial_state(acc.as_ref())),
        })
    }

    /// Merge every non-null encoded state of `array` (any binary type).
    fn merge_states(&mut self, array: &ArrayRef) -> Result<()> {
        let array = cast(array, &DataType::Binary)?;
        let states = array.as_binary::<i32>();
        for i in 0..states.len() {
            if states.is_null(i) {
                continue;
            }
            let bytes = states.value(i);
            match (self.kind, &mut self.state) {
                (Kind::GroundArea, State::GroundArea(acc)) => {
                    let other: AreaAccumulator =
                        decode_partial_state(bytes, STATE_LIMIT).map_err(to_df_error)?;
                    acc.merge(&other);
                }
                (Kind::GroundArea, state) => {
                    *state = State::GroundArea(Box::new(
                        decode_partial_state(bytes, STATE_LIMIT).map_err(to_df_error)?,
                    ));
                }
                (Kind::CategoricalGroundArea, State::CategoricalGroundArea(acc)) => {
                    let other: CategoricalAreaAccumulator =
                        decode_partial_state(bytes, STATE_LIMIT).map_err(to_df_error)?;
                    acc.merge(&other);
                }
                (Kind::CategoricalGroundArea, state) => {
                    *state = State::CategoricalGroundArea(Box::new(
                        decode_partial_state(bytes, STATE_LIMIT).map_err(to_df_error)?,
                    ));
                }
                (Kind::Continuous, State::Continuous(acc)) => {
                    let other: ContinuousAccumulator =
                        decode_partial_state(bytes, STATE_LIMIT).map_err(to_df_error)?;
                    acc.merge(&other);
                }
                (Kind::Continuous, state) => {
                    *state = State::Continuous(
                        decode_partial_state(bytes, STATE_LIMIT).map_err(to_df_error)?,
                    );
                }
                (Kind::Categorical, State::Categorical(acc)) => {
                    let other: CategoricalAccumulator =
                        decode_partial_state(bytes, STATE_LIMIT).map_err(to_df_error)?;
                    acc.merge(&other);
                }
                (Kind::Categorical, state) => {
                    *state = State::Categorical(Box::new(
                        decode_partial_state(bytes, STATE_LIMIT).map_err(to_df_error)?,
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Partial states are finite, but their sums may overflow. A scan fails in that case too.
fn check_finite(finite: bool) -> Result<()> {
    if finite {
        Ok(())
    } else {
        exec_err!("overflowing area-weighted statistics after merging partial states")
    }
}

fn float(value: f64) -> ColumnArray {
    ColumnArray::Float64 {
        values: vec![value],
        validity: None,
    }
}

fn int(value: i64) -> ColumnArray {
    ColumnArray::Int64 {
        values: vec![value],
        validity: None,
    }
}

/// The one-row [`GROUND_AREA_COLUMNS`] of a merged state.
fn ground_area_columns(acc: &AreaAccumulator) -> Vec<ColumnArray> {
    vec![
        float(acc.pixel_count()),
        float(acc.retained_area_m2()),
        float(acc.area_weighted_sum()),
        float(acc.area_stats().mean()),
    ]
}

/// The one-row [`CATEGORICAL_GROUND_AREA_COLUMNS`] of a merged state.
fn categorical_ground_area_columns(acc: &CategoricalAreaAccumulator) -> Vec<ColumnArray> {
    let (class, area_m2, fraction) = acc.majority();
    vec![
        float(acc.pixel_count()),
        float(acc.retained_area_m2()),
        int(class),
        float(area_m2),
        float(fraction),
        int(acc.class_areas().unique_classes() as i64),
        ColumnArray::Utf8 {
            values: vec![class_areas_json(acc, &OutputPolicy::default())],
            validity: None,
        },
    ]
}

impl Accumulator for MergeAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        match values.first() {
            Some(array) => self.merge_states(array),
            None => exec_err!("partial-state merge takes one argument"),
        }
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.update_batch(states)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.encoded()])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let fields = self.kind.struct_fields();
        let projection = self.kind.projection();
        // Build the scan's own output row for the merged state, so every statistic is
        // computed exactly as a scan computes it. The cell id does not affect them.
        let columns = match std::mem::replace(&mut self.state, State::Empty) {
            State::Empty => {
                return ScalarValue::try_from(&DataType::Struct(fields));
            }
            State::Continuous(accumulator) => RecordBatch::from_continuous_records(
                &[MultiContinuousRecord {
                    resolution: 0,
                    cell_id: 0,
                    accumulator,
                }],
                &[],
                Some(&projection),
            )
            .map(|batch| batch.columns),
            State::Categorical(accumulator) => RecordBatch::from_categorical_wide_records(
                &[MultiCategoricalRecord {
                    resolution: 0,
                    cell_id: 0,
                    accumulator: *accumulator,
                }],
                Some(&projection),
            )
            .map(|batch| batch.columns),
            State::GroundArea(acc) => {
                check_finite(acc.is_finite())?;
                Ok(ground_area_columns(&acc))
            }
            State::CategoricalGroundArea(acc) => {
                check_finite(acc.is_finite())?;
                Ok(categorical_ground_area_columns(&acc))
            }
        }
        .map_err(to_df_error)?;
        let columns: Vec<ArrayRef> = columns.into_iter().map(from_column_array).collect();
        // The struct's fields are all nullable; columns may be declared non-null.
        let columns = columns
            .into_iter()
            .zip(fields.iter())
            .map(|(c, f)| cast(&c, f.data_type()))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(ScalarValue::Struct(Arc::new(StructArray::try_new(
            fields, columns, None,
        )?)))
    }

    fn size(&self) -> usize {
        size_of::<Self>()
            + match &self.state {
                State::Empty => 0,
                State::Continuous(acc) => acc.heap_bytes(),
                State::Categorical(acc) => acc.heap_bytes(),
                State::GroundArea(acc) => acc.heap_bytes(),
                State::CategoricalGroundArea(acc) => acc.heap_bytes(),
            }
    }
}
