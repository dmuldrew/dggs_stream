//! Aggregation of WGS84 point events (GPS fixes, geolocated requests, ...) onto DGGS
//! cells, producing the same output schema as the raster scans.
//!
//! A [`PointAggregator`] takes batches of points as longitude/latitude columns, with an
//! optional value and weight per point, and assigns each point to the cell holding it at
//! every requested resolution ([`GridKind::cell_at`]). Points arrive in any order, so cells
//! cannot be evicted while the stream runs: memory grows with the number of distinct
//! cells, not with the number of points.
//!
//! Each resolution is indexed from the point itself rather than rolled up from a finer
//! cell, since a point's H3 parent at a coarse resolution is not always the coarse cell
//! holding the point.

use std::sync::Arc;

use rayon::prelude::*;
use rustc_hash::FxHashMap;

use crate::aggregator::multi_horizon::{
    MultiCategoricalRecord, MultiContinuousRecord, QuantileTarget,
};
use crate::aggregator::{CategoricalAccumulator, ContinuousAccumulator, OutputPolicy};
use crate::columnar::{
    categorical_wide_output_columns, continuous_output_columns, ArrowDataType, ColumnArray,
    ColumnField, ColumnSchema, RecordBatch,
};
use crate::error::{DggsStreamError, Result};
use crate::grid::GridKind;

/// Batches of at least this many points are indexed in parallel.
const PARALLEL_MIN_POINTS: usize = 4096;

/// Column names a point batch is read from.
pub const LON_COLUMN: &str = "lon";
pub const LAT_COLUMN: &str = "lat";
pub const VALUE_COLUMN: &str = "value";
pub const WEIGHT_COLUMN: &str = "weight";

/// What a point scan aggregates per cell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PointKind {
    /// Statistics of a numeric value (or of the weight alone when no value is given).
    Continuous,
    /// Counts of class codes: the value, rounded to an integer.
    Categorical,
}

/// Configuration of a [`PointAggregator`].
#[derive(Debug, Clone)]
pub struct PointsConfig {
    pub grid: GridKind,
    /// Resolutions to emit, each valid for `grid`.
    pub resolutions: Vec<u8>,
    pub kind: PointKind,
    /// Quantile columns (continuous only).
    pub quantiles: Vec<QuantileTarget>,
    /// Drop cells whose (weighted) point count is below this.
    pub min_count: Option<f64>,
}

impl PointsConfig {
    pub fn new(grid: GridKind, resolutions: Vec<u8>) -> Self {
        Self {
            grid,
            resolutions,
            kind: PointKind::Continuous,
            quantiles: Vec::new(),
            min_count: None,
        }
    }

    fn validate(&self) -> Result<()> {
        if self.resolutions.is_empty() {
            return Err(DggsStreamError::InvalidParameter(
                "points_to_cells needs at least one resolution".into(),
            ));
        }
        let max = self.grid.max_resolution();
        if let Some(&res) = self.resolutions.iter().find(|&&r| r > max) {
            return Err(DggsStreamError::InvalidParameter(format!(
                "resolution {res} is outside {}'s range 0..={max}",
                self.grid.label()
            )));
        }
        if self.kind == PointKind::Categorical && !self.quantiles.is_empty() {
            return Err(DggsStreamError::InvalidParameter(
                "quantiles apply to continuous point scans only".into(),
            ));
        }
        if let Some(min) = self.min_count {
            if !min.is_finite() || min < 0.0 {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "min_count must be a non-negative number, got {min}"
                )));
            }
        }
        Ok(())
    }
}

/// A Float64 column's values and validity (`None` when it has no nulls).
type NullableF64<'a> = (&'a [f64], Option<&'a [bool]>);

enum Cells {
    Continuous(Vec<FxHashMap<u64, ContinuousAccumulator>>),
    Categorical(Vec<FxHashMap<u64, CategoricalAccumulator>>),
}

/// Streaming aggregation of points into cells at one or more resolutions.
pub struct PointAggregator {
    config: PointsConfig,
    /// Resolutions sorted and deduplicated; `cells[i]` holds `resolutions[i]`.
    resolutions: Vec<u8>,
    cells: Cells,
    points: u64,
    skipped: u64,
}

impl PointAggregator {
    pub fn new(config: PointsConfig) -> Result<Self> {
        config.validate()?;
        let mut resolutions = config.resolutions.clone();
        resolutions.sort_unstable();
        resolutions.dedup();
        let n = resolutions.len();
        let cells = match config.kind {
            PointKind::Continuous => {
                Cells::Continuous((0..n).map(|_| FxHashMap::default()).collect())
            }
            PointKind::Categorical => {
                Cells::Categorical((0..n).map(|_| FxHashMap::default()).collect())
            }
        };
        Ok(Self {
            config,
            resolutions,
            cells,
            points: 0,
            skipped: 0,
        })
    }

    /// Points aggregated so far.
    pub fn points(&self) -> u64 {
        self.points
    }

    /// Points skipped: a coordinate outside WGS84 or not finite, a missing or non-finite
    /// value (when values are given), or a weight that is not positive and finite.
    pub fn skipped(&self) -> u64 {
        self.skipped
    }

    /// Distinct cells held, over all resolutions.
    pub fn cell_count(&self) -> usize {
        match &self.cells {
            Cells::Continuous(maps) => maps.iter().map(|m| m.len()).sum(),
            Cells::Categorical(maps) => maps.iter().map(|m| m.len()).sum(),
        }
    }

    /// Add points. `lons` and `lats` are degrees; `values` and `weights`, when given, have
    /// the same length. Without values, a continuous scan aggregates the value 1 per
    /// point, so `count` and `sum` are the (weighted) number of points; a categorical scan
    /// needs values.
    pub fn push(
        &mut self,
        lons: &[f64],
        lats: &[f64],
        values: Option<&[f64]>,
        weights: Option<&[f64]>,
    ) -> Result<()> {
        let n = lons.len();
        if lats.len() != n
            || values.is_some_and(|v| v.len() != n)
            || weights.is_some_and(|w| w.len() != n)
        {
            return Err(DggsStreamError::InvalidParameter(
                "point columns have different lengths".into(),
            ));
        }
        if self.config.kind == PointKind::Categorical && values.is_none() {
            return Err(DggsStreamError::InvalidParameter(
                "a categorical point scan needs a value (class) column".into(),
            ));
        }
        let grid = self.config.grid;
        let resolutions = &self.resolutions;
        let r = resolutions.len();
        let valid = |i: usize| {
            let value = values.map_or(1.0, |v| v[i]);
            let weight = weights.map_or(1.0, |w| w[i]);
            lons[i].is_finite()
                && (-90.0..=90.0).contains(&lats[i])
                && value.is_finite()
                && (weight.is_finite() && weight > 0.0)
        };
        // Indexing dominates, so it runs in parallel; the cell maps are then updated in
        // input order, which keeps every sum's order (and result) independent of threads.
        let index = |i: usize, out: &mut [Option<u64>]| {
            if valid(i) {
                for (slot, &res) in out.iter_mut().zip(resolutions) {
                    *slot = grid.cell_at(lats[i], lons[i], res);
                }
            }
        };
        let mut cells = vec![None; n * r];
        if n >= PARALLEL_MIN_POINTS && rayon::current_thread_index().is_none() {
            cells
                .par_chunks_mut(r)
                .with_min_len(1024)
                .enumerate()
                .for_each(|(i, out)| index(i, out));
        } else {
            for (i, out) in cells.chunks_mut(r).enumerate() {
                index(i, out);
            }
        }
        let quantiles = !self.config.quantiles.is_empty();
        for (i, point_cells) in cells.chunks(r).enumerate() {
            if point_cells.iter().all(Option::is_none) {
                self.skipped += 1;
                continue;
            }
            self.points += 1;
            let value = values.map_or(1.0, |v| v[i]);
            let weight = weights.map_or(1.0, |w| w[i]);
            for (slot, cell) in point_cells.iter().enumerate() {
                let Some(cell) = *cell else { continue };
                match &mut self.cells {
                    Cells::Continuous(maps) => maps[slot]
                        .entry(cell)
                        .or_insert_with(|| {
                            if quantiles {
                                ContinuousAccumulator::with_quantiles()
                            } else {
                                ContinuousAccumulator::default()
                            }
                        })
                        .update_weighted(value, weight),
                    Cells::Categorical(maps) => maps[slot]
                        .entry(cell)
                        .or_default()
                        .update_weighted(value.round() as i64, weight),
                }
            }
        }
        Ok(())
    }

    /// Add one batch read by name: `lon` and `lat` (Float64), and optionally `value` and
    /// `weight` (Float64). Null entries count as skipped points.
    pub fn push_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        let column = |name: &str| -> Result<Option<NullableF64<'_>>> {
            match batch.column_by_name(name) {
                None => Ok(None),
                Some(ColumnArray::Float64 { values, validity }) => {
                    Ok(Some((values.as_slice(), validity.as_deref())))
                }
                Some(other) => Err(DggsStreamError::InvalidParameter(format!(
                    "point column '{name}' must be Float64, got {:?}",
                    other.data_type()
                ))),
            }
        };
        let required = |name: &str| {
            column(name)?.ok_or_else(|| {
                DggsStreamError::InvalidParameter(format!("point batch has no '{name}' column"))
            })
        };
        let lon = required(LON_COLUMN)?;
        let lat = required(LAT_COLUMN)?;
        let value = column(VALUE_COLUMN)?;
        let weight = column(WEIGHT_COLUMN)?;
        let columns = [Some(lon), Some(lat), value, weight];
        if columns
            .iter()
            .flatten()
            .all(|(_, validity)| validity.is_none())
        {
            return self.push(lon.0, lat.0, value.map(|v| v.0), weight.map(|w| w.0));
        }
        // Nulls become NaN, which `push` skips.
        let with_nulls = |(values, validity): NullableF64<'_>| -> Vec<f64> {
            match validity {
                None => values.to_vec(),
                Some(valid) => values
                    .iter()
                    .zip(valid)
                    .map(|(&v, &ok)| if ok { v } else { f64::NAN })
                    .collect(),
            }
        };
        let lons = with_nulls(lon);
        let lats = with_nulls(lat);
        let values = value.map(with_nulls);
        let weights = weight.map(with_nulls);
        self.push(&lons, &lats, values.as_deref(), weights.as_deref())
    }

    /// The output schema: the raster scans' continuous or wide categorical schema.
    pub fn schema(&self) -> ColumnSchema {
        let columns = match self.config.kind {
            PointKind::Continuous => {
                continuous_output_columns(self.config.grid, &self.config.quantiles)
            }
            PointKind::Categorical => categorical_wide_output_columns(self.config.grid),
        };
        ColumnSchema::new(columns.into_iter().map(|c| c.field).collect())
    }

    /// Finish into one batch, sorted by resolution then cell id. `projection` selects
    /// columns of [`Self::schema`] by index.
    pub fn finish(self, projection: Option<&[usize]>) -> Result<RecordBatch> {
        let grid = self.config.grid;
        let min_count = self.config.min_count.unwrap_or(0.0);
        let policy = OutputPolicy::default();
        match self.cells {
            Cells::Continuous(maps) => {
                let mut records = Vec::new();
                for (map, &resolution) in maps.into_iter().zip(&self.resolutions) {
                    let start = records.len();
                    records.extend(
                        map.into_iter()
                            .filter(|(_, acc)| acc.count >= min_count)
                            .map(|(cell_id, accumulator)| MultiContinuousRecord {
                                resolution,
                                cell_id,
                                accumulator,
                            }),
                    );
                    records[start..].sort_unstable_by_key(|r| r.cell_id);
                }
                RecordBatch::from_continuous_records_with(
                    grid,
                    &policy,
                    &records,
                    &self.config.quantiles,
                    projection,
                )
            }
            Cells::Categorical(maps) => {
                let mut records = Vec::new();
                for (map, &resolution) in maps.into_iter().zip(&self.resolutions) {
                    let start = records.len();
                    records.extend(
                        map.into_iter()
                            .filter(|(_, acc)| acc.total_count >= min_count)
                            .map(|(cell_id, accumulator)| MultiCategoricalRecord {
                                resolution,
                                cell_id,
                                accumulator,
                            }),
                    );
                    records[start..].sort_unstable_by_key(|r| r.cell_id);
                }
                RecordBatch::from_categorical_wide_records_with(grid, &policy, &records, projection)
            }
        }
    }
}

/// The input schema [`PointAggregator::push_batch`] reads, with the optional columns asked
/// for.
pub fn input_schema(with_value: bool, with_weight: bool) -> Arc<ColumnSchema> {
    let mut fields = vec![
        ColumnField::new(LON_COLUMN, ArrowDataType::Float64, true),
        ColumnField::new(LAT_COLUMN, ArrowDataType::Float64, true),
    ];
    if with_value {
        fields.push(ColumnField::new(VALUE_COLUMN, ArrowDataType::Float64, true));
    }
    if with_weight {
        fields.push(ColumnField::new(
            WEIGHT_COLUMN,
            ArrowDataType::Float64,
            true,
        ));
    }
    Arc::new(ColumnSchema::new(fields))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column<'a>(batch: &'a RecordBatch, name: &str) -> &'a ColumnArray {
        batch.column_by_name(name).unwrap()
    }

    fn f64s(batch: &RecordBatch, name: &str) -> Vec<f64> {
        match column(batch, name) {
            ColumnArray::Float64 { values, .. } => values.clone(),
            other => panic!("{name}: {other:?}"),
        }
    }

    fn u64s(batch: &RecordBatch, name: &str) -> Vec<u64> {
        match column(batch, name) {
            ColumnArray::UInt64 { values, .. } => values.clone(),
            other => panic!("{name}: {other:?}"),
        }
    }

    #[test]
    fn counts_points_per_cell_at_every_resolution() {
        let grid = GridKind::H3;
        let mut agg = PointAggregator::new(PointsConfig::new(grid, vec![9, 5])).unwrap();
        // Two points in one res-9 cell, one far away.
        let lons = [-122.4194, -122.41941, 2.3522];
        let lats = [37.7749, 37.77491, 48.8566];
        agg.push(&lons, &lats, None, None).unwrap();
        assert_eq!(agg.points(), 3);
        let batch = agg.finish(None).unwrap();

        let res: Vec<u8> = match column(&batch, "resolution") {
            ColumnArray::UInt8 { values, .. } => values.clone(),
            other => panic!("{other:?}"),
        };
        assert_eq!(res, [5, 5, 9, 9]);
        let cells = u64s(&batch, "h3_index");
        let counts = f64s(&batch, "count");
        for (i, (&cell, &count)) in cells.iter().zip(&counts).enumerate() {
            let expected = (0..3)
                .filter(|&p| grid.cell_at(lats[p], lons[p], res[i]) == Some(cell))
                .count() as f64;
            assert_eq!(count, expected, "cell {cell:x}");
        }
        assert_eq!(counts.iter().sum::<f64>(), 6.0);
        // Sorted by cell id within each resolution.
        assert!(cells[0] < cells[1] && cells[2] < cells[3]);
    }

    #[test]
    fn weighted_values_and_skipped_points() {
        for grid in [GridKind::H3, GridKind::A5, GridKind::S2, GridKind::Healpix] {
            let mut config = PointsConfig::new(grid, vec![4]);
            config.quantiles = QuantileTarget::parse_list("p50").unwrap();
            let mut agg = PointAggregator::new(config).unwrap();
            let lons = [10.0, 10.0001, 10.0, f64::NAN, 10.0, 10.0];
            let lats = [50.0, 50.0001, 95.0, 50.0, 50.0, 50.0];
            let values = [1.0, 3.0, 5.0, 5.0, f64::NAN, 7.0];
            let weights = [1.0, 3.0, 1.0, 1.0, 1.0, 0.0];
            agg.push(&lons, &lats, Some(&values), Some(&weights))
                .unwrap();
            assert_eq!((agg.points(), agg.skipped()), (2, 4), "{grid:?}");
            let batch = agg.finish(None).unwrap();
            assert_eq!(batch.num_rows, 1, "{grid:?}");
            assert_eq!(f64s(&batch, "count"), [4.0]);
            assert_eq!(f64s(&batch, "sum"), [10.0]);
            assert_eq!(f64s(&batch, "mean"), [2.5]);
            assert_eq!(
                (f64s(&batch, "min"), f64s(&batch, "max")),
                (vec![1.0], vec![3.0])
            );
            assert!(batch.column_by_name("p50").is_some());
        }
    }

    #[test]
    fn categorical_counts_classes_and_min_count_filters() {
        let mut config = PointsConfig::new(GridKind::H3, vec![3]);
        config.kind = PointKind::Categorical;
        config.min_count = Some(2.0);
        let mut agg = PointAggregator::new(config).unwrap();
        let lons = [10.0, 10.001, 10.002, -70.0];
        let lats = [50.0, 50.001, 50.002, -30.0];
        agg.push(&lons, &lats, Some(&[1.0, 2.0, 2.2, 4.0]), None)
            .unwrap();
        let batch = agg.finish(None).unwrap();
        assert_eq!(batch.num_rows, 1);
        assert_eq!(f64s(&batch, "total_count"), [3.0]);
        match column(&batch, "majority_class") {
            ColumnArray::Int64 { values, .. } => assert_eq!(values, &[2]),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn push_batch_reads_columns_and_nulls() {
        let mut agg = PointAggregator::new(PointsConfig::new(GridKind::S2, vec![10])).unwrap();
        let batch = RecordBatch::try_new(
            input_schema(false, true),
            vec![
                ColumnArray::Float64 {
                    values: vec![1.0, 1.0, 1.0],
                    validity: Some(vec![true, false, true]),
                },
                ColumnArray::Float64 {
                    values: vec![2.0, 2.0, 2.0],
                    validity: None,
                },
                ColumnArray::Float64 {
                    values: vec![2.0, 2.0, 0.5],
                    validity: None,
                },
            ],
        )
        .unwrap();
        agg.push_batch(&batch).unwrap();
        assert_eq!((agg.points(), agg.skipped()), (2, 1));
        let out = agg.finish(None).unwrap();
        assert_eq!(f64s(&out, "count"), [2.5]);
        assert_eq!(f64s(&out, "mean"), [1.0]);
    }

    #[test]
    fn parallel_indexing_matches_small_batches() {
        let n = 3 * PARALLEL_MIN_POINTS;
        let lons: Vec<f64> = (0..n).map(|i| -3.0 + (i % 997) as f64 * 1e-3).collect();
        let lats: Vec<f64> = (0..n).map(|i| 51.0 + (i % 991) as f64 * 1e-3).collect();
        let values: Vec<f64> = (0..n).map(|i| (i % 13) as f64).collect();
        let run = |chunk: usize| {
            let mut agg =
                PointAggregator::new(PointsConfig::new(GridKind::H3, vec![6, 9])).unwrap();
            for start in (0..n).step_by(chunk) {
                let end = (start + chunk).min(n);
                agg.push(
                    &lons[start..end],
                    &lats[start..end],
                    Some(&values[start..end]),
                    None,
                )
                .unwrap();
            }
            agg.finish(None).unwrap()
        };
        let (whole, small) = (run(n), run(100));
        assert_eq!(whole, small);
        assert!(whole.num_rows > 100);
    }

    #[test]
    fn rejects_bad_configs() {
        assert!(PointAggregator::new(PointsConfig::new(GridKind::H3, vec![])).is_err());
        assert!(PointAggregator::new(PointsConfig::new(GridKind::H3, vec![16])).is_err());
        let mut categorical = PointsConfig::new(GridKind::H3, vec![5]);
        categorical.kind = PointKind::Categorical;
        let mut agg = PointAggregator::new(categorical).unwrap();
        assert!(agg.push(&[0.0], &[0.0], None, None).is_err());
    }
}
