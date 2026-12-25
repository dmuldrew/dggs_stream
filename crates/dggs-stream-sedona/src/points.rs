//! Point functions in SQL, the form of `points_to_cells` for a query engine: the scalar
//! `point_shares` and the aggregates `point_stats`, `point_class_stats`, `point_partial`
//! and `point_class_partial`. Their names, arguments and results are those of the DuckDB
//! extension, and the partial states are the ones every engine merges.
//!
//! ```sql
//! SELECT s['cell'] AS cell, point_stats(speed, s['fraction']) AS stats
//! FROM (SELECT speed, UNNEST(point_shares(lon, lat, 9, accuracy)) AS s FROM pings)
//! GROUP BY s['cell'];
//! ```

use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Float64Array, ListArray, StructArray, UInt64Array};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, Field, FieldRef, Fields, Float64Type, Int64Type};
use datafusion::common::{exec_err, plan_err, ScalarValue};
use datafusion::error::Result;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl,
    Signature, Volatility,
};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::points::{
    point_shares, AccuracyModel, AccuracySpread, PointsConfig, MAX_ACCURACY_SAMPLES,
};

use crate::convert::to_df_error;
use crate::merge::{partial_state_field, Kind, MergeAccumulator};

/// `point_shares(lon, lat, resolution [, accuracy [, grid [, model, samples]]])`: the cells
/// a WGS84 point falls in, as a list of `{cell, fraction}` in cell order. One cell of
/// fraction 1 for a point at its coordinate; the cells within `accuracy` meters, with
/// fractions summing to 1, for a point spread over its accuracy radius.
///
/// NULL for a NULL coordinate, resolution, grid, model or sample count; an empty list for an
/// invalid coordinate. A NULL accuracy places the point at its coordinate.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct PointSharesUdf {
    signature: Signature,
}

impl Default for PointSharesUdf {
    fn default() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

fn share_fields() -> Fields {
    Fields::from(vec![
        Field::new("cell", DataType::UInt64, false),
        Field::new("fraction", DataType::Float64, false),
    ])
}

fn share_item() -> FieldRef {
    Arc::new(Field::new("item", DataType::Struct(share_fields()), true))
}

const POINT_SHARES_USAGE: &str =
    "point_shares expects (lon, lat, resolution [, accuracy [, grid [, model, samples]]])";

impl ScalarUDFImpl for PointSharesUdf {
    fn name(&self) -> &str {
        "point_shares"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if !matches!(arg_types.len(), 3 | 4 | 5 | 7) {
            return plan_err!("{POINT_SHARES_USAGE}");
        }
        arg_types
            .iter()
            .enumerate()
            .map(|(i, t)| match i {
                0 | 1 | 3 if t.is_numeric() || t.is_null() => Ok(DataType::Float64),
                2 | 6 if t.is_integer() || t.is_null() => Ok(DataType::Int64),
                4 | 5 if t.is_string() || t.is_null() => Ok(DataType::Utf8),
                _ => plan_err!("{POINT_SHARES_USAGE}, got {t} for argument {}", i + 1),
            })
            .collect()
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::List(share_item()))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let all_scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let columns = ColumnarValue::values_to_arrays(&args.args)?;
        let out: ArrayRef = Arc::new(shares_column(&columns)?);
        if all_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?))
        } else {
            Ok(ColumnarValue::Array(out))
        }
    }
}

/// The spread one row asks for besides its accuracy radius. Rows sharing it are indexed
/// together.
type Spread = (GridKind, u8, AccuracyModel, u16);

/// The spread of `row`, whose arguments are not NULL.
fn spread_of(columns: &[ArrayRef], row: usize) -> Result<Spread> {
    let int = |k: usize| columns[k].as_primitive::<Int64Type>().value(row);
    let text = |k: usize| {
        columns
            .get(k)
            .map(|c| c.as_string::<i32>().value(row).to_owned())
    };
    let grid = match text(4) {
        None => GridKind::H3,
        Some(name) => match GridKind::parse(&name) {
            Some(grid) => grid,
            None => {
                return exec_err!(
                    "point_shares: unknown grid '{name}': expected 'h3', 'a5', 's2' or 'healpix'"
                )
            }
        },
    };
    let resolution = int(2);
    let max = grid.max_resolution();
    if !(0..=i64::from(max)).contains(&resolution) {
        return exec_err!(
            "point_shares: resolution {resolution} is outside {}'s range 0..={max}",
            grid.label()
        );
    }
    let defaults = AccuracySpread::default();
    let model = match text(5) {
        None => defaults.model,
        Some(name) => match AccuracyModel::parse(&name) {
            Some(model) => model,
            None => {
                return exec_err!(
                    "point_shares: unknown accuracy model '{name}': expected {}",
                    AccuracyModel::EXPECTED
                )
            }
        },
    };
    let samples = match columns.get(6) {
        None => defaults.samples,
        Some(_) => {
            let n = int(6);
            if !(1..=i64::from(MAX_ACCURACY_SAMPLES)).contains(&n) {
                return exec_err!(
                    "point_shares: samples must be 1..={MAX_ACCURACY_SAMPLES}, got {n}"
                );
            }
            n as u16
        }
    };
    Ok((grid, resolution as u8, model, samples))
}

fn shares_column(columns: &[ArrayRef]) -> Result<ListArray> {
    let rows = columns[0].len();
    // Every argument but the accuracy makes the result NULL.
    let valid: Vec<bool> = (0..rows)
        .map(|row| {
            let mut required = columns.iter().enumerate().filter(|(k, _)| *k != 3);
            required.all(|(_, c)| c.is_valid(row))
        })
        .collect();
    // Almost always one, or a few resolutions.
    let mut groups: Vec<(Spread, Vec<usize>)> = Vec::new();
    for row in (0..rows).filter(|&row| valid[row]) {
        let spread = spread_of(columns, row)?;
        match groups.iter_mut().rev().find(|(s, _)| *s == spread) {
            Some((_, members)) => members.push(row),
            None => groups.push((spread, vec![row])),
        }
    }

    let (lon, lat) = (
        columns[0].as_primitive::<Float64Type>(),
        columns[1].as_primitive::<Float64Type>(),
    );
    let accuracy = columns.get(3).map(|c| c.as_primitive::<Float64Type>());
    // (row, cell, fraction), each group's in row order.
    let mut shares: Vec<(usize, u64, f64)> = Vec::new();
    for ((grid, resolution, model, samples), members) in groups {
        let mut config = PointsConfig::new(grid, vec![resolution]);
        config.accuracy = AccuracySpread { model, samples };
        let lons: Vec<f64> = members.iter().map(|&i| lon.value(i)).collect();
        let lats: Vec<f64> = members.iter().map(|&i| lat.value(i)).collect();
        let radii: Option<Vec<f64>> = accuracy.map(|a| {
            let radius = |&i: &usize| if a.is_valid(i) { a.value(i) } else { f64::NAN };
            members.iter().map(radius).collect()
        });
        let found = point_shares(&config, &lons, &lats, radii.as_deref()).map_err(to_df_error)?;
        shares.extend((0..found.len()).map(|k| {
            (
                members[found.point[k] as usize],
                found.cell[k],
                found.fraction[k],
            )
        }));
    }
    shares.sort_by_key(|s| s.0);

    let mut lengths = vec![0usize; rows];
    for share in &shares {
        lengths[share.0] += 1;
    }
    let cells: UInt64Array = shares.iter().map(|s| s.1).collect::<Vec<_>>().into();
    let fractions: Float64Array = shares.iter().map(|s| s.2).collect::<Vec<_>>().into();
    let entries = StructArray::try_new(
        share_fields(),
        vec![Arc::new(cells), Arc::new(fractions)],
        None,
    )?;
    Ok(ListArray::try_new(
        share_item(),
        OffsetBuffer::from_lengths(lengths),
        Arc::new(entries),
        Some(NullBuffer::from(valid)),
    )?)
}

/// The four point aggregates, ready for `SessionContext::register_udaf`.
pub fn point_udafs() -> Vec<AggregateUDF> {
    [
        (Kind::Continuous, false),
        (Kind::Categorical, false),
        (Kind::Continuous, true),
        (Kind::Categorical, true),
    ]
    .into_iter()
    .map(|(kind, partial)| AggregateUDF::new_from_impl(PointAggregate::new(kind, partial)))
    .collect()
}

/// `point_stats(value [, weight])` and `point_class_stats(class [, weight])`: the
/// statistics of a group of points, as the struct `h3_merge_partials` (or its categorical
/// form) returns; `point_partial` and `point_class_partial`: their mergeable partial state.
///
/// A row with a NULL or non-finite value, or a weight that is NULL or not positive, adds
/// nothing; a group with nothing added is NULL.
#[derive(Debug)]
pub struct PointAggregate {
    kind: Kind,
    partial: bool,
    signature: Signature,
}

impl PointAggregate {
    fn new(kind: Kind, partial: bool) -> Self {
        Self {
            kind,
            partial,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl PartialEq for PointAggregate {
    fn eq(&self, other: &Self) -> bool {
        (self.kind, self.partial) == (other.kind, other.partial)
    }
}

impl Eq for PointAggregate {}

impl Hash for PointAggregate {
    fn hash<H: Hasher>(&self, state: &mut H) {
        (self.kind, self.partial).hash(state);
    }
}

impl AggregateUDFImpl for PointAggregate {
    fn name(&self) -> &str {
        match (self.kind, self.partial) {
            (Kind::Continuous, false) => "point_stats",
            (Kind::Categorical, false) => "point_class_stats",
            (Kind::Continuous, true) => "point_partial",
            (Kind::Categorical, true) => "point_class_partial",
            (Kind::GroundArea | Kind::CategoricalGroundArea, _) => {
                unreachable!("points have no ground area")
            }
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let name = self.name();
        let (value, expected) = match self.kind {
            Kind::Continuous => (DataType::Float64, "(value [, weight])"),
            Kind::Categorical => (DataType::Int64, "(class [, weight]) with an integer class"),
            Kind::GroundArea | Kind::CategoricalGroundArea => {
                unreachable!("points have no ground area")
            }
        };
        let ok = |i: usize, t: &DataType| match (i, self.kind) {
            _ if t.is_null() => true,
            (0, Kind::Categorical) => t.is_integer(),
            _ => t.is_numeric(),
        };
        if !matches!(arg_types.len(), 1 | 2) || !arg_types.iter().enumerate().all(|(i, t)| ok(i, t))
        {
            return plan_err!("{name} expects {expected}, got {arg_types:?}");
        }
        let types = [value, DataType::Float64];
        Ok(types.into_iter().take(arg_types.len()).collect())
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(if self.partial {
            DataType::Binary
        } else {
            DataType::Struct(self.kind.struct_fields())
        })
    }

    fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(PointAccumulator {
            merged: MergeAccumulator::new(self.kind),
            kind: self.kind,
            partial: self.partial,
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![partial_state_field(args.name)])
    }
}

#[derive(Debug)]
struct PointAccumulator {
    merged: MergeAccumulator,
    kind: Kind,
    partial: bool,
}

impl Accumulator for PointAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let Some(value) = values.first() else {
            return exec_err!("a point aggregate takes a value");
        };
        let weights = values.get(1).map(|w| w.as_primitive::<Float64Type>());
        let weight = |row: usize| match weights {
            None => Some(1.0),
            Some(w) => (w.is_valid(row))
                .then(|| w.value(row))
                .filter(|w| w.is_finite() && *w > 0.0),
        };
        for row in (0..value.len()).filter(|&row| value.is_valid(row)) {
            let Some(weight) = weight(row) else {
                continue;
            };
            match self.kind {
                Kind::Continuous => {
                    let value = value.as_primitive::<Float64Type>().value(row);
                    if value.is_finite() {
                        self.merged.continuous().update_weighted(value, weight);
                    }
                }
                Kind::Categorical => {
                    let class = value.as_primitive::<Int64Type>().value(row);
                    self.merged.categorical().update_weighted(class, weight);
                }
                Kind::GroundArea | Kind::CategoricalGroundArea => {
                    unreachable!("points have no ground area")
                }
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.merged.merge_batch(states)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.merged.state()
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.partial {
            return Ok(self.merged.encoded());
        }
        self.merged.evaluate()
    }

    fn size(&self) -> usize {
        size_of::<Self>() - size_of::<MergeAccumulator>() + self.merged.size()
    }
}
