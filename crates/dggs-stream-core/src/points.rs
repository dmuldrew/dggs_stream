//! Aggregation of WGS84 point events (GPS fixes, geolocated requests, ...) onto DGGS
//! cells, producing the same output schema as the raster scans.
//!
//! A [`PointAggregator`] takes batches of points as
//! longitude/latitude columns, with an optional value, weight and accuracy radius per
//! point, and assigns each point to the cell holding it at every requested resolution
//! ([`GridKind::cell_at`]), or spreads it over the cells its accuracy radius reaches.
//!
//! Open cells live in the raster engine's horizon maps
//! ([`ShardedResolutionMap`](crate::aggregator::multi_horizon::ShardedResolutionMap)), one per resolution. Points from a source sorted north to
//! south complete cells as the source's bound passes them, as raster chunks do. Within
//! [`PointsConfig::aggregation_budget_bytes`], the largest map is written to a sorted
//! spill run ([`SpillRuns`](crate::aggregator::multi_horizon::spill::SpillRuns)) whenever the maps outgrow their share, and its cells are
//! merged from disk at the end, so memory stays bounded however many distinct cells the
//! points reach.
//!
//! Each resolution is indexed from the point itself rather than rolled up from a finer
//! cell, since a point's H3 parent at a coarse resolution is not always the coarse cell
//! holding the point.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;

use rayon::prelude::*;

use crate::aggregator::horizon_streamer::compute_cell_south_lat_for;
use crate::aggregator::multi_horizon::eviction_space::CellKeys;
use crate::aggregator::multi_horizon::spill::SpillAccumulator;
use crate::aggregator::multi_horizon::{
    encode_partial_state, CompactionRule, MultiCategoricalRecord, MultiContinuousRecord,
    QuantileTarget,
};
use crate::aggregator::{CategoricalAccumulator, ContinuousAccumulator, OutputPolicy};
use crate::cells::{Bin, CellStore};
use crate::columnar::partitioned::partitioned_output_schema;
use crate::columnar::{
    categorical_wide_output_columns, continuous_output_columns, with_partial_state_field,
    ArrowDataType, ColumnArray, ColumnField, ColumnSchema, RecordBatch,
};
use crate::error::{DggsStreamError, Result};
use crate::grid::GridKind;
use crate::source::{ChunkSource, EvictionKey};

mod compact;
mod footprint;
mod geometry;
mod session;
mod windowed;
use compact::Compactor;
use footprint::{disk_shares, FootprintScratch};
pub use geometry::{
    CellWeights, DasymetricFallback, GeometryAggregator, GeometryValues, GeometryWeight,
    GEOMETRY_COLUMN,
};
pub use windowed::WindowedPointAggregator;

/// Batches of at least this many points are indexed in parallel.
const PARALLEL_MIN_POINTS: usize = 4096;

/// About this many cell shares are indexed before they are applied, bounding the memory
/// a batch takes however many points, resolutions and samples it has.
const WINDOW_SHARES: usize = 1 << 20;

/// Shares applied between checks of the cell maps' memory, so a window of many distinct
/// cells spills as it goes rather than after it.
const BUDGET_CHECK_SHARES: usize = 1024;

/// Most encoded state bytes in one batch of partial output: half of what Arrow's `i32`
/// offsets can address.
const PARTIAL_BATCH_BYTES: usize = 1 << 30;

/// [`PointAggregator::run`] emits completed cells once at least this many are waiting.
const EMIT_ROWS: usize = 8192;

/// The default [`PointsConfig::aggregation_budget_bytes`], as for raster scans.
pub const DEFAULT_AGGREGATION_BUDGET_BYTES: usize = 64 * 1024 * 1024;

/// Column names a point batch is read from.
pub const LON_COLUMN: &str = "lon";
pub const LAT_COLUMN: &str = "lat";
pub const VALUE_COLUMN: &str = "value";
pub const WEIGHT_COLUMN: &str = "weight";
pub const ACCURACY_COLUMN: &str = "accuracy";
/// Event times of a windowed scan: Int64 ticks of any unit ([`crate::source::EventTimeBatches`]).
pub const TIME_COLUMN: &str = "time";
/// The feed partition of each point (Int64), for a watermark per partition
/// ([`crate::source::EventTimeBatches::with_partitions`]).
pub const PARTITION_COLUMN: &str = "partition";
/// The start of each point's (and output cell's) event-time window.
pub const WINDOW_COLUMN: &str = "window_start";
/// The end (exclusive) of each output cell's event-time window.
pub const WINDOW_END_COLUMN: &str = "window_end";

/// Mean Earth radius (IUGG), in meters, for offsetting samples within an accuracy radius.
const EARTH_RADIUS_M: f64 = 6_371_008.8;

/// The most samples an accuracy radius may be split into.
pub const MAX_ACCURACY_SAMPLES: u16 = 1024;

/// What a point scan aggregates per cell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PointKind {
    /// Statistics of a numeric value (or of the weight alone when no value is given).
    Continuous,
    /// Counts of class codes: the value, rounded to an integer.
    Categorical,
}

/// How a point's position error is spread around it, given its accuracy radius `R` in
/// meters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccuracyModel {
    /// Uniform over the disk of radius `R`, so each cell gets the share of the disk's area
    /// inside it.
    Disk,
    /// A circular normal distribution with 68% of its mass within `R`, the convention of
    /// the horizontal accuracy that Android and iOS report (sigma = R / 1.5096).
    Gaussian,
    /// Uniform over the disk of radius `R`, like [`Self::Disk`], with each cell's share of
    /// the disk's area computed exactly instead of sampled: a cell the disk only grazes
    /// gets its sliver. [`AccuracySpread::samples`] does not apply. A disk that reaches
    /// more than a million cells at a resolution is an error, and one with a radius near
    /// the size of the globe is sampled at [`MAX_ACCURACY_SAMPLES`] points.
    Exact,
}

impl AccuracyModel {
    /// The accepted names, for error messages.
    pub const EXPECTED: &'static str = "'disk', 'gaussian' or 'exact'";

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "disk" => Some(Self::Disk),
            "gaussian" | "normal" => Some(Self::Gaussian),
            "exact" => Some(Self::Exact),
            _ => None,
        }
    }
}

/// Spreading of each point over its accuracy radius.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AccuracySpread {
    pub model: AccuracyModel,
    /// Samples a point is split into, each carrying an equal share of its weight (not
    /// used by [`AccuracyModel::Exact`]).
    pub samples: u16,
}

impl Default for AccuracySpread {
    fn default() -> Self {
        Self {
            model: AccuracyModel::Disk,
            samples: 32,
        }
    }
}

impl AccuracySpread {
    /// The sample offsets as (distance as a fraction of `R`, bearing in radians): a
    /// sunflower pattern whose `samples` rings each hold an equal share of the model's
    /// mass, so every sample carries the same weight.
    ///
    /// For [`AccuracyModel::Exact`], the densest disk: it stands in where a radius is too
    /// large to intersect with cells.
    fn pattern(&self) -> Vec<(f64, f64)> {
        let samples = match self.model {
            AccuracyModel::Exact => MAX_ACCURACY_SAMPLES,
            _ => self.samples,
        };
        let n = f64::from(samples);
        // 1 / sqrt(2 ln(1 / 0.32)): the sigma of a circular normal with 68% within 1.
        let sigma = 1.0 / (2.0 * (1.0f64 / 0.32).ln()).sqrt();
        let golden_angle = std::f64::consts::PI * (3.0 - 5.0f64.sqrt());
        (0..samples)
            .map(|k| {
                let q = (f64::from(k) + 0.5) / n;
                let distance = match self.model {
                    AccuracyModel::Disk | AccuracyModel::Exact => q.sqrt(),
                    // The Rayleigh quantile: the radius within which a share `q` lies.
                    AccuracyModel::Gaussian => sigma * (-2.0 * (1.0 - q).ln()).sqrt(),
                };
                (distance, f64::from(k) * golden_angle)
            })
            .collect()
    }
}

/// The point `delta` radians from (`lat`, `lon`) along `bearing` (radians from north)
/// on a sphere, as (lat, lon) in degrees. Valid across the poles and the antimeridian.
fn destination_radians(lat: f64, lon: f64, delta: f64, bearing: f64) -> (f64, f64) {
    // Rotate the point's unit vector p towards the tangent direction of the bearing,
    // built from the local north (n) and east (e) vectors. At the exact poles `lon` still
    // fixes the basis, so bearings fan out rather than collapse onto one meridian.
    let (sin_phi, cos_phi) = lat.to_radians().sin_cos();
    let (sin_lambda, cos_lambda) = lon.to_radians().sin_cos();
    let (sin_d, cos_d) = delta.sin_cos();
    let (sin_b, cos_b) = bearing.sin_cos();
    let p = [cos_phi * cos_lambda, cos_phi * sin_lambda, sin_phi];
    let north = [-sin_phi * cos_lambda, -sin_phi * sin_lambda, cos_phi];
    let east = [-sin_lambda, cos_lambda, 0.0];
    let d: [f64; 3] =
        std::array::from_fn(|k| cos_d * p[k] + sin_d * (cos_b * north[k] + sin_b * east[k]));
    let lat2 = d[2].atan2(d[0].hypot(d[1])).to_degrees();
    let lon2 = d[1].atan2(d[0]).to_degrees();
    (lat2, if lon2 == -180.0 { 180.0 } else { lon2 })
}

/// One batch of points, as columns of equal length.
#[derive(Debug, Clone, Copy, Default)]
pub struct Points<'a> {
    /// Longitudes, degrees.
    pub lons: &'a [f64],
    /// Latitudes, degrees.
    pub lats: &'a [f64],
    /// The value aggregated per cell; without it, each point counts as 1. A categorical
    /// scan rounds it to a class code unless `classes` is given.
    pub values: Option<&'a [f64]>,
    /// Integer class codes for a categorical scan, used in place of `values` so codes
    /// beyond 2^53 stay exact.
    pub classes: Option<&'a [i64]>,
    /// Positive point weights.
    pub weights: Option<&'a [f64]>,
    /// Accuracy radii in meters: a point is spread over its radius as
    /// [`PointsConfig::accuracy`] says. A missing, non-finite or non-positive radius
    /// places the point at its coordinate.
    pub accuracy: Option<&'a [f64]>,
}

impl<'a> Points<'a> {
    /// These points checked for equal lengths and, for a categorical scan, a class column;
    /// a categorical scan's `classes`, when given, take the place of its `values`.
    fn checked(self, kind: PointKind) -> Result<Self> {
        let n = self.lons.len();
        if self.lats.len() != n
            || self.values.is_some_and(|v| v.len() != n)
            || self.classes.is_some_and(|c| c.len() != n)
            || self.weights.is_some_and(|w| w.len() != n)
            || self.accuracy.is_some_and(|a| a.len() != n)
        {
            return Err(DggsStreamError::InvalidParameter(
                "point columns have different lengths".into(),
            ));
        }
        let categorical = kind == PointKind::Categorical;
        if categorical && self.values.is_none() && self.classes.is_none() {
            return Err(DggsStreamError::InvalidParameter(
                "a categorical point scan needs a value (class) column".into(),
            ));
        }
        Ok(Self {
            values: if categorical && self.classes.is_some() {
                None
            } else {
                self.values
            },
            ..self
        })
    }

    /// Whether point `i` is aggregated: a coordinate in WGS84, a finite value, a positive
    /// finite weight, and an accuracy within `max_accuracy`.
    fn is_valid(&self, i: usize, max_accuracy: f64) -> bool {
        let value = self.values.map_or(1.0, |v| v[i]);
        let weight = self.weight(i);
        self.lons[i].is_finite()
            && (-90.0..=90.0).contains(&self.lats[i])
            && value.is_finite()
            && (weight.is_finite() && weight > 0.0)
            && self
                .accuracy
                .is_none_or(|a| !a[i].is_finite() || a[i] <= max_accuracy)
    }

    fn value(&self, i: usize) -> f64 {
        self.values.map_or(1.0, |v| v[i])
    }

    fn class(&self, i: usize) -> i64 {
        self.classes
            .map_or_else(|| self.values.map_or(0, |v| v[i].round() as i64), |c| c[i])
    }

    fn weight(&self, i: usize) -> f64 {
        self.weights.map_or(1.0, |w| w[i])
    }
}

/// What the point aggregators need of a cell's accumulator.
trait PointAcc: SpillAccumulator + Sized {
    type Record;

    /// An empty accumulator for `config`.
    fn fresh(config: &PointsConfig) -> Self;
    /// Add point `i` of `points` with `weight`.
    fn add(&mut self, points: &Points<'_>, i: usize, weight: f64);
    /// The weighted point count `min_count` is checked against.
    fn count(&self) -> f64;
    fn record(resolution: u8, cell_id: u64, accumulator: Self) -> Self::Record;
    fn state(record: &Self::Record) -> Vec<u8>;
    fn build(
        config: &PointsConfig,
        records: &[Self::Record],
        projection: Option<&[usize]>,
    ) -> Result<RecordBatch>;
}

impl PointAcc for ContinuousAccumulator {
    type Record = MultiContinuousRecord;

    fn fresh(config: &PointsConfig) -> Self {
        if config.quantiles.is_empty() {
            Self::default()
        } else {
            Self::with_quantiles()
        }
    }

    fn add(&mut self, points: &Points<'_>, i: usize, weight: f64) {
        self.update_weighted(points.value(i), weight);
    }

    fn count(&self) -> f64 {
        self.count
    }

    fn record(resolution: u8, cell_id: u64, accumulator: Self) -> Self::Record {
        MultiContinuousRecord {
            resolution,
            cell_id,
            accumulator,
        }
    }

    fn state(record: &Self::Record) -> Vec<u8> {
        encode_partial_state(&record.accumulator)
    }

    fn build(
        config: &PointsConfig,
        records: &[Self::Record],
        projection: Option<&[usize]>,
    ) -> Result<RecordBatch> {
        RecordBatch::from_continuous_records_with(
            config.grid,
            &OutputPolicy::default(),
            records,
            &config.quantiles,
            projection,
        )
    }
}

impl PointAcc for CategoricalAccumulator {
    type Record = MultiCategoricalRecord;

    fn fresh(_: &PointsConfig) -> Self {
        Self::default()
    }

    fn add(&mut self, points: &Points<'_>, i: usize, weight: f64) {
        self.update_weighted(points.class(i), weight);
    }

    fn count(&self) -> f64 {
        self.total_count
    }

    fn record(resolution: u8, cell_id: u64, accumulator: Self) -> Self::Record {
        MultiCategoricalRecord {
            resolution,
            cell_id,
            accumulator,
        }
    }

    fn state(record: &Self::Record) -> Vec<u8> {
        encode_partial_state(&record.accumulator)
    }

    fn build(
        config: &PointsConfig,
        records: &[Self::Record],
        projection: Option<&[usize]>,
    ) -> Result<RecordBatch> {
        RecordBatch::from_categorical_wide_records_with(
            config.grid,
            &OutputPolicy::default(),
            records,
            projection,
        )
    }
}

/// `cells` (slot, cell id, accumulator), already filtered and in output order, as batches:
/// split by partial-state bytes with [`PointsConfig::partial`], else one batch.
fn cell_batches<A: PointAcc>(
    config: &PointsConfig,
    resolutions: &[u8],
    cells: Vec<(usize, u64, A)>,
    projection: Option<&[usize]>,
    partial_batch_bytes: usize,
) -> Result<VecDeque<RecordBatch>> {
    let records: Vec<_> = cells
        .into_iter()
        .map(|(slot, cell, acc)| A::record(resolutions[slot], cell, acc))
        .collect();
    split_batches(
        &records,
        config.partial.then_some(partial_batch_bytes),
        A::state,
        |chunk| A::build(config, chunk, projection),
    )
}

/// Read a point batch by name (see [`PointAggregator::push_batch`]) and pass its points to
/// `f`, with the batch row of each point when rows with a null coordinate, value or weight
/// were dropped. Returns `f`'s result and the number of rows dropped.
fn read_batch<R>(
    batch: &RecordBatch,
    kind: PointKind,
    f: impl FnOnce(Points<'_>, Option<&[usize]>) -> Result<R>,
) -> Result<(R, u64)> {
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
    let weight = column(WEIGHT_COLUMN)?;
    let accuracy = column(ACCURACY_COLUMN)?;
    // An Int64 value column holds class codes; it is read as floats by a continuous
    // scan.
    let (value, class) = match batch.column_by_name(VALUE_COLUMN) {
        Some(ColumnArray::Int64 { values, validity }) => {
            (None, Some((values.as_slice(), validity.as_deref())))
        }
        _ => (column(VALUE_COLUMN)?, None),
    };
    let class_floats;
    let (value, class) = match (class, kind) {
        (Some((codes, validity)), PointKind::Continuous) => {
            class_floats = codes.iter().map(|&c| c as f64).collect::<Vec<_>>();
            (Some((class_floats.as_slice(), validity)), None)
        }
        (class, _) => (value, class),
    };
    let skipping = [Some(lon), Some(lat), value, weight];
    let has_nulls = skipping.iter().flatten().any(|(_, v)| v.is_some())
        || class.is_some_and(|(_, v)| v.is_some())
        || accuracy.is_some_and(|(_, v)| v.is_some());
    if !has_nulls {
        let points = Points {
            lons: lon.0,
            lats: lat.0,
            values: value.map(|v| v.0),
            classes: class.map(|c| c.0),
            weights: weight.map(|w| w.0),
            accuracy: accuracy.map(|a| a.0),
        };
        return Ok((f(points, None)?, 0));
    }
    // Rows with a null coordinate, value or weight are dropped and counted as skipped;
    // a null accuracy becomes NaN, which `push` does not spread.
    let valid = |validity: Option<&[bool]>, i: usize| validity.is_none_or(|v| v[i]);
    let keep: Vec<usize> = (0..lon.0.len())
        .filter(|&i| {
            skipping.iter().flatten().all(|&(_, v)| valid(v, i))
                && class.is_none_or(|(_, v)| valid(v, i))
        })
        .collect();
    let take = |(values, _): NullableF64<'_>| keep.iter().map(|&i| values[i]).collect();
    let lons: Vec<f64> = take(lon);
    let lats: Vec<f64> = take(lat);
    let values: Option<Vec<f64>> = value.map(take);
    let weights: Option<Vec<f64>> = weight.map(take);
    let classes: Option<Vec<i64>> =
        class.map(|(codes, _)| keep.iter().map(|&i| codes[i]).collect());
    let accuracy: Option<Vec<f64>> = accuracy.map(|(radii, validity)| {
        keep.iter()
            .map(|&i| {
                if valid(validity, i) {
                    radii[i]
                } else {
                    f64::NAN
                }
            })
            .collect()
    });
    let dropped = (lon.0.len() - keep.len()) as u64;
    let points = Points {
        lons: &lons,
        lats: &lats,
        values: values.as_deref(),
        classes: classes.as_deref(),
        weights: weights.as_deref(),
        accuracy: accuracy.as_deref(),
    };
    Ok((f(points, Some(&keep))?, dropped))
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
    /// How points with an accuracy radius are spread.
    pub accuracy: AccuracySpread,
    /// The largest accuracy radius, in meters, spread as given; points with a larger one
    /// are skipped. Needed to spread points from a source with an order, whose bounds
    /// must then cover each point's spread.
    pub max_accuracy: Option<f64>,
    /// Emit each cell's mergeable partial state in a `partial_state` column (the format of
    /// partitioned raster scans), for merging with other runs' partials
    /// ([`merge_partial_batches_for`](crate::columnar::partitioned::merge_partial_batches_for)).
    /// `min_count` then applies at the merge, not here.
    pub partial: bool,
    /// Merge complete sets of sibling cells into their parent, one level up, as raster scans
    /// do: every complete set, or only those whose cells hold one value. Not with adjacent
    /// resolutions, partial output or event-time windows.
    pub compact: Option<CompactionRule>,
    /// With [`CompactionRule::Identical`], how far apart the values of a set may lie.
    pub compaction_tolerance: f64,
    /// Bytes the open cells may take. Half goes to the cell maps: past it, the largest
    /// resolution's cells are written to a sorted spill run and merged back at the end
    /// (that resolution then completes no cell before the end). Default
    /// [`DEFAULT_AGGREGATION_BUDGET_BYTES`].
    pub aggregation_budget_bytes: usize,
    /// Directory for spill runs; the system temporary directory when `None`.
    pub spill_directory: Option<PathBuf>,
}

impl PointsConfig {
    pub fn new(grid: GridKind, resolutions: Vec<u8>) -> Self {
        Self {
            grid,
            resolutions,
            kind: PointKind::Continuous,
            quantiles: Vec::new(),
            min_count: None,
            accuracy: AccuracySpread::default(),
            max_accuracy: None,
            partial: false,
            compact: None,
            compaction_tolerance: 0.0,
            aggregation_budget_bytes: DEFAULT_AGGREGATION_BUDGET_BYTES,
            spill_directory: None,
        }
    }

    pub fn validate(&self) -> Result<()> {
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
        let floor = self.resolutions.len() * 64 * 1024;
        if self.aggregation_budget_bytes < floor {
            return Err(DggsStreamError::InvalidParameter(format!(
                "aggregation_budget_bytes must be at least 64 KiB per resolution ({floor})"
            )));
        }
        if self.kind == PointKind::Categorical && !self.quantiles.is_empty() {
            return Err(DggsStreamError::InvalidParameter(
                "quantiles apply to continuous point scans only".into(),
            ));
        }
        if !(1..=MAX_ACCURACY_SAMPLES).contains(&self.accuracy.samples) {
            return Err(DggsStreamError::InvalidParameter(format!(
                "accuracy_samples must be 1..={MAX_ACCURACY_SAMPLES}, got {}",
                self.accuracy.samples
            )));
        }
        if self.partial && self.min_count.is_some() {
            return Err(DggsStreamError::InvalidParameter(
                "min_count applies when partial states are merged, not to partial output".into(),
            ));
        }
        compact::validate(self)?;
        if let Some(max) = self.max_accuracy {
            if !max.is_finite() || max <= 0.0 {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "max_accuracy must be a positive number of meters, got {max}"
                )));
            }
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
    Continuous(CellStore<ContinuousAccumulator>),
    Categorical(CellStore<CategoricalAccumulator>),
}

enum Compactors {
    Continuous(Compactor<ContinuousAccumulator>),
    Categorical(Compactor<CategoricalAccumulator>),
}

/// Run `$body` with `$c` bound to the cell store, whichever kind it holds.
macro_rules! with_cells {
    ($cells:expr, $c:ident => $body:expr) => {
        match $cells {
            Cells::Continuous($c) => $body,
            Cells::Categorical($c) => $body,
        }
    };
}

/// Streaming aggregation of points into cells at one or more resolutions.
pub struct PointAggregator {
    config: PointsConfig,
    /// Resolutions sorted and deduplicated; `cells[i]` holds `resolutions[i]`.
    resolutions: Vec<u8>,
    cells: Cells,
    /// The sibling sets waiting for a cell, with [`PointsConfig::compact`].
    compactor: Option<Compactors>,
    /// [`AccuracySpread::pattern`] of the configured spread.
    pattern: Vec<(f64, f64)>,
    points: u64,
    skipped: u64,
    /// Shares indexed per window ([`WINDOW_SHARES`]; smaller in tests).
    window_shares: usize,
    /// Whether cells are keyed by latitude and completed as the horizon passes them.
    evicting: bool,
    /// Upper bound of the latitude of every sample still to come; cells with a key above
    /// it are complete. Never increases.
    horizon: f64,
    /// Degrees a sample can lie north of its point: the largest spread.
    margin_deg: f64,
    /// Most cells open at once.
    peak_open: usize,
    /// [`Self::next_output`]: whether it has started, has returned a batch, and has
    /// ended (or failed).
    started: bool,
    emitted: bool,
    finished: bool,
    /// Whether the source has ended and the remaining cells are being read out.
    ending: bool,
    /// Batches of completed cells not yet returned by [`Self::next_output`].
    queued: VecDeque<RecordBatch>,
    /// Most encoded state bytes in one batch of partial output, under Arrow's 2 GiB
    /// offset limit (smaller in tests).
    partial_batch_bytes: usize,
    /// How polygon shares are weighted, for a [`GeometryAggregator`]: its batches hold
    /// polygons or lines rather than points.
    geometry: Option<GeometryWeight>,
    /// Optional per-cell ancillary weights for dasymetric areal interpolation.
    dasymetric: Option<Arc<CellWeights>>,
}

/// A point's share of a cell, from indexing.
struct Share {
    /// The point's index within its batch.
    point: usize,
    /// The resolution's slot in the aggregator's sorted resolutions.
    slot: usize,
    cell: u64,
    /// The fraction of the point's weight in `cell`.
    fraction: f64,
}

impl PointAggregator {
    pub fn new(config: PointsConfig) -> Result<Self> {
        config.validate()?;
        let mut resolutions = config.resolutions.clone();
        resolutions.sort_unstable();
        resolutions.dedup();
        let n = resolutions.len();
        let (budget, directory) = (
            config.aggregation_budget_bytes,
            config.spill_directory.as_deref(),
        );
        let cells = match config.kind {
            PointKind::Continuous => Cells::Continuous(CellStore::new(n, budget, directory)),
            PointKind::Categorical => Cells::Categorical(CellStore::new(n, budget, directory)),
        };
        let compactor = config.compact.map(|_| match config.kind {
            PointKind::Continuous => Compactors::Continuous(Compactor::new(&resolutions)),
            PointKind::Categorical => Compactors::Categorical(Compactor::new(&resolutions)),
        });
        let pattern = config.accuracy.pattern();
        // The farthest sample, in degrees of arc, padded for rounding in `destination_radians`.
        let nearest = match config.accuracy.model {
            AccuracyModel::Exact => 1.0,
            _ => 0.0,
        };
        let farthest = pattern.iter().map(|&(d, _)| d).fold(nearest, f64::max);
        let margin_deg = config.max_accuracy.map_or(0.0, |r| {
            (((r / EARTH_RADIUS_M) * farthest).to_degrees() * (1.0 + 1e-9) + 1e-9).min(360.0)
        });
        let window_shares = (budget / 128).clamp(1024, WINDOW_SHARES);
        Ok(Self {
            config,
            resolutions,
            cells,
            compactor,
            pattern,
            points: 0,
            skipped: 0,
            window_shares,
            evicting: false,
            horizon: f64::INFINITY,
            margin_deg,
            peak_open: 0,
            started: false,
            emitted: false,
            finished: false,
            ending: false,
            queued: VecDeque::new(),
            partial_batch_bytes: PARTIAL_BATCH_BYTES,
            geometry: None,
            dasymetric: None,
        })
    }

    /// Points aggregated so far.
    pub fn points(&self) -> u64 {
        self.points
    }

    /// Points skipped: a coordinate outside WGS84 or not finite, a missing or non-finite
    /// value (when values are given), a weight that is not positive and finite, or an
    /// accuracy above [`PointsConfig::max_accuracy`].
    pub fn skipped(&self) -> u64 {
        self.skipped
    }

    /// Open cells, over all resolutions: cells that can still receive points, and with
    /// [`PointsConfig::compact`] those waiting for a sibling.
    pub fn cell_count(&self) -> usize {
        let held = match &self.compactor {
            None => 0,
            Some(Compactors::Continuous(c)) => c.held(),
            Some(Compactors::Categorical(c)) => c.held(),
        };
        with_cells!(&self.cells, c => c.open()) + held
    }

    /// The resolutions completed cells are emitted at, which their slots index.
    fn emitted_resolutions(&self) -> &[u8] {
        match &self.compactor {
            None => &self.resolutions,
            Some(Compactors::Continuous(c)) => c.resolutions(),
            Some(Compactors::Categorical(c)) => c.resolutions(),
        }
    }

    /// Merge complete sibling sets among the completed cells, with
    /// [`PointsConfig::compact`]. `all`: every cell has completed.
    fn compact_completed(&mut self, ending: bool, all: bool) {
        let (config, resolutions, horizon) = (&self.config, &self.resolutions, self.horizon);
        match (&mut self.compactor, &mut self.cells) {
            (Some(Compactors::Continuous(c)), Cells::Continuous(cells)) => {
                c.compact(config, resolutions, cells, horizon, ending, all);
            }
            (Some(Compactors::Categorical(c)), Cells::Categorical(cells)) => {
                c.compact(config, resolutions, cells, horizon, ending, all);
            }
            _ => {}
        }
    }

    /// Sorted runs of cells written to disk because the open cells outgrew
    /// [`PointsConfig::aggregation_budget_bytes`] (merge outputs not counted).
    pub fn spill_run_count(&self) -> u64 {
        with_cells!(&self.cells, c => c.spill_runs())
    }

    /// Bytes written to spill runs, merges included.
    pub fn spill_bytes_written(&self) -> u64 {
        with_cells!(&self.cells, c => c.spill_bytes())
    }

    /// The most bytes the open cells' maps were seen to take (checked every
    /// [`BUDGET_CHECK_SHARES`] shares and after each window).
    #[cfg(test)]
    fn peak_map_bytes(&self) -> usize {
        with_cells!(&self.cells, c => c.peak_map_bytes)
    }

    fn enable_windows(&mut self) {
        with_cells!(&mut self.cells, c => c.enable_windows());
    }

    /// Bins with open cells (windows, for [`WindowedPointAggregator`]).
    fn open_bins(&self) -> usize {
        with_cells!(&self.cells, c => c.open_bins())
    }

    fn close_while(
        &mut self,
        closed: impl Fn(Bin) -> bool,
        rows: usize,
    ) -> Result<(bool, Option<Bin>)> {
        with_cells!(&mut self.cells, c => c.close_while(closed, rows))
    }

    /// The most cells open at once so far.
    pub fn peak_cell_count(&self) -> usize {
        self.peak_open
    }

    /// Add points. Without values, a continuous scan aggregates the value 1 per point, so
    /// `count` and `sum` are the (weighted) number of points; a categorical scan needs
    /// values. A point with an accuracy radius adds a fraction of its weight to each cell
    /// its spread reaches, so `count` holds expected numbers of points.
    pub fn push(&mut self, points: Points<'_>) -> Result<()> {
        let points = points.checked(self.config.kind)?;
        let Points {
            lons,
            lats,
            accuracy,
            ..
        } = points;
        let n = lons.len();
        if self.evicting && accuracy.is_some() && self.config.max_accuracy.is_none() {
            return Err(DggsStreamError::InvalidParameter(
                "spreading points from an ordered source needs max_accuracy, so that the \
                 source's bounds cover every spread"
                    .into(),
            ));
        }
        let max_accuracy = self.config.max_accuracy.unwrap_or(f64::INFINITY);
        let valid = |i: usize| points.is_valid(i, max_accuracy);
        // Points are taken in windows of about `window_shares` shares, so memory stays
        // bounded. Within a window indexing runs in parallel, since it dominates; the cell
        // maps are then updated in input order, which keeps every sum's order (and result)
        // independent of threads and of the window size.
        let parallel = rayon::current_thread_index().is_none();
        let mut placed = 0u64;
        let mut start = 0;
        while start < n {
            let indexer = self.indexer();
            let end = indexer.window_end(start, n, accuracy, self.window_shares, &valid);
            let chunks = indexer.shares_in(lons, lats, accuracy, start..end, &valid, parallel)?;
            placed += placed_points(&points, &chunks);
            self.apply_shares(&points, chunks.iter().flatten())?;
            start = end;
        }
        self.points += placed;
        self.skipped += n as u64 - placed;
        self.peak_open = self.peak_open.max(self.cell_count());
        Ok(())
    }

    fn indexer(&self) -> Indexer<'_> {
        Indexer {
            grid: self.config.grid,
            resolutions: &self.resolutions,
            pattern: &self.pattern,
            exact: self.config.accuracy.model == AccuracyModel::Exact,
        }
    }

    /// Add indexed `shares` of `points` (checked) to their cells, in order, spilling past
    /// the budget: [`Self::push`] after indexing. Counts no points: the caller does.
    fn apply_shares<'s>(
        &mut self,
        points: &Points<'_>,
        shares: impl IntoIterator<Item = &'s Share>,
    ) -> Result<()> {
        self.apply_shares_in(0, points, shares)
    }

    /// [`Self::apply_shares`] into the cells of time `bin` (a window's start), which share
    /// the budget with every other bin.
    fn apply_shares_in<'s>(
        &mut self,
        bin: Bin,
        points: &Points<'_>,
        shares: impl IntoIterator<Item = &'s Share>,
    ) -> Result<()> {
        let grid = self.config.grid;
        let parallel = rayon::current_thread_index().is_none();
        let config = &self.config;
        // Only a scan completing cells by latitude keys them.
        let keyed = self.evicting;
        // Cells created since they were last keyed.
        let mut new_cells: Vec<(usize, u64)> = Vec::new();
        let mut shares = shares
            .into_iter()
            .filter(|s| share_adds(points, s))
            .peekable();
        while shares.peek().is_some() {
            let run = shares.by_ref().take(BUDGET_CHECK_SHARES);
            with_cells!(&mut self.cells, c => {
                let mut w = c.writer(bin);
                for share in run {
                    let i = share.point;
                    let weight = points.weight(i) * share.fraction;
                    let is_new = w.update(
                        share.slot,
                        share.cell,
                        || PointAcc::fresh(config),
                        |acc| acc.add(points, i, weight),
                    );
                    if is_new && keyed {
                        new_cells.push((share.slot, share.cell));
                    }
                }
            });
            // The final run is keyed and checked unconditionally below.
            if shares.peek().is_none() {
                break;
            }
            let horizon = self.horizon;
            with_cells!(&mut self.cells, c => {
                if c.over_budget() {
                    // Key the new cells first: a spill takes a map's keys too.
                    key_new_cells(grid, horizon, bin, c, &mut new_cells, parallel)?;
                    c.spill_over_budget()?;
                }
            });
        }
        let horizon = self.horizon;
        with_cells!(&mut self.cells, c => {
            key_new_cells(grid, horizon, bin, c, &mut new_cells, parallel)?;
            c.spill_over_budget()?;
        });
        Ok(())
    }

    /// Add one batch read by name: `lon` and `lat` (Float64), and optionally `value`
    /// (Float64, or Int64 class codes), `weight` and `accuracy` (Float64). A null
    /// coordinate, value or weight skips its point; a null accuracy places the point at
    /// its coordinate.
    pub fn push_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        if self.geometry.is_some() {
            return self.push_geometry_batch(batch);
        }
        let kind = self.config.kind;
        let ((), dropped) = read_batch(batch, kind, |points, _| self.push(points))?;
        self.skipped += dropped;
        Ok(())
    }

    /// The output schema: the raster scans' continuous or wide categorical schema, without
    /// the `partial_state` column that [`PointsConfig::partial`] output adds (see
    /// [`Self::output_schema`]).
    pub fn schema(&self) -> ColumnSchema {
        let columns = match self.config.kind {
            PointKind::Continuous => {
                continuous_output_columns(self.config.grid, &self.config.quantiles)
            }
            PointKind::Categorical => categorical_wide_output_columns(self.config.grid),
        };
        ColumnSchema::new(columns.into_iter().map(|c| c.field).collect())
    }

    /// The schema of the batches this aggregator emits for `projection` (indices into
    /// [`Self::schema`]): with [`PointsConfig::partial`], the projection must keep the
    /// index and `resolution` columns that partials are merged by, and `partial_state` is
    /// appended.
    pub fn output_schema(&self, projection: Option<&[usize]>) -> Result<ColumnSchema> {
        if self.config.partial {
            partitioned_output_schema(self.schema(), projection)
        } else {
            match projection {
                None => Ok(self.schema()),
                Some(indices) => self.schema().project(indices),
            }
        }
    }

    /// Aggregate every chunk of `source`, passing completed cells to `emit` as batches of
    /// [`Self::schema`] (or its `projection`, by column index): [`Self::next_output`] until
    /// it returns `None`.
    pub fn run<S: ChunkSource<Chunk = RecordBatch>>(
        &mut self,
        source: &mut S,
        projection: Option<&[usize]>,
        mut emit: impl FnMut(RecordBatch) -> Result<()>,
    ) -> Result<()> {
        while let Some(batch) = self.next_output(source, projection)? {
            emit(batch)?;
        }
        Ok(())
    }

    /// Read chunks of `source` until a batch of completed cells is ready, and return it
    /// (of [`Self::schema`], or its `projection` by column index); `None` once the source
    /// and its cells are exhausted. Pass the same source and projection on every call.
    ///
    /// A source with an order lets cells complete, and leave memory, while it is read:
    /// each batch then holds the cells completed since the last, sorted by resolution and
    /// cell id. An unordered source completes every cell at its end. The cells still
    /// open at the end (and those of a resolution that spilled) come out in batches of
    /// about 8,192 cells, resolution by resolution in cell-id order. At least one batch
    /// is returned, empty if no cell was found. After an error, returns `None`.
    pub fn next_output<S: ChunkSource<Chunk = RecordBatch>>(
        &mut self,
        source: &mut S,
        projection: Option<&[usize]>,
    ) -> Result<Option<RecordBatch>> {
        if let Some(batch) = self.queued.pop_front() {
            return Ok(Some(batch));
        }
        if self.finished {
            return Ok(None);
        }
        if let Err(err) = self.output_schema(projection) {
            self.finished = true;
            return Err(err);
        }
        let result = self.step(source, projection);
        if result.is_err() {
            self.finished = true;
        }
        result
    }

    /// The first batch of the completed cells, queueing the rest.
    fn emit_completed(&mut self, projection: Option<&[usize]>) -> Result<Option<RecordBatch>> {
        let mut batches = self.take_completed(projection)?;
        let first = batches.pop_front();
        self.queued.extend(batches);
        Ok(first)
    }

    fn step<S: ChunkSource<Chunk = RecordBatch>>(
        &mut self,
        source: &mut S,
        projection: Option<&[usize]>,
    ) -> Result<Option<RecordBatch>> {
        if !std::mem::replace(&mut self.started, true) {
            self.evicting = match source.eviction_key() {
                EvictionKey::None => false,
                EvictionKey::Latitude => true,
                key @ (EvictionKey::RasterRows | EvictionKey::ColumnBands) => {
                    return Err(DggsStreamError::InvalidParameter(format!(
                        "point cells cannot be keyed in a raster's eviction space ({key:?})"
                    )));
                }
                EvictionKey::EventTime => {
                    return Err(DggsStreamError::InvalidParameter(
                        "an event-time source needs a WindowedPointAggregator".into(),
                    ));
                }
                EvictionKey::Scanline => {
                    return Err(DggsStreamError::InvalidParameter(
                        "a scanline-keyed swath source needs a SwathBatchReader".into(),
                    ));
                }
            };
            if self.evicting {
                with_cells!(&mut self.cells, c => c.track_completion());
            }
        }
        if !self.ending {
            while let Some(batch) = source.next_chunk()? {
                self.push_batch(&batch)?;
                if self.evicting {
                    self.advance(source.unread_bound());
                    self.retain_completed();
                    self.compact_completed(false, false);
                    if self.completed_len() >= EMIT_ROWS {
                        self.emitted = true;
                        return self.emit_completed(projection);
                    }
                }
            }
            self.ending = true;
            self.horizon = f64::NEG_INFINITY;
        }
        loop {
            let all = with_cells!(&mut self.cells, c => c.close_all(EMIT_ROWS)?);
            self.retain_completed();
            self.compact_completed(true, all);
            if all {
                self.finished = true;
            }
            if self.completed_len() > 0 || (all && !self.emitted) {
                self.emitted = true;
                return self.emit_completed(projection);
            }
            if all {
                return Ok(None);
            }
        }
    }

    /// Complete the cells that no sample at or south of `bound` (plus the spread margin)
    /// can reach.
    fn advance(&mut self, bound: f64) {
        self.horizon = self.horizon.min(bound + self.margin_deg);
        let horizon = self.horizon;
        with_cells!(&mut self.cells, c => c.complete_above(horizon));
    }

    fn retain_completed(&mut self) {
        let min_count = self.config.min_count.unwrap_or(0.0);
        with_cells!(&mut self.cells, c => {
            c.done.retain(|(_, _, _, acc)| acc.count() > 0.0 && acc.count() >= min_count)
        });
    }

    fn completed_len(&self) -> usize {
        match &self.compactor {
            None => with_cells!(&self.cells, c => c.done.len()),
            Some(Compactors::Continuous(c)) => c.ready_len(),
            Some(Compactors::Categorical(c)) => c.ready_len(),
        }
    }

    /// The completed cells as batches, sorted by resolution then cell id, after the
    /// `min_count` filter. Every completed cell must be of one bin.
    fn take_completed(&mut self, projection: Option<&[usize]>) -> Result<VecDeque<RecordBatch>> {
        let mut bins = self.take_completed_bins(projection)?;
        debug_assert!(bins.len() <= 1, "completed cells of several bins");
        if let Some((_, batches)) = bins.pop() {
            return Ok(batches);
        }
        let (config, resolutions) = (&self.config, self.emitted_resolutions());
        let budget = self.partial_batch_bytes;
        with_cells!(&self.cells, c => {
            cell_batches(config, resolutions, no_cells(c), projection, budget)
        })
    }

    /// The completed cells per bin, in bin order: each bin's as batches sorted by
    /// resolution then cell id, after the `min_count` filter. Empty without completed
    /// cells.
    fn take_completed_bins(
        &mut self,
        projection: Option<&[usize]>,
    ) -> Result<Vec<(Bin, VecDeque<RecordBatch>)>> {
        self.output_schema(projection)?;
        match (&mut self.compactor, &mut self.cells) {
            (Some(Compactors::Continuous(c)), Cells::Continuous(cells)) => {
                cells.done.append(c.ready());
            }
            (Some(Compactors::Categorical(c)), Cells::Categorical(cells)) => {
                cells.done.append(c.ready());
            }
            _ => {}
        }
        self.retain_completed();
        let config = &self.config;
        let resolutions = &self.emitted_resolutions().to_vec();
        let budget = self.partial_batch_bytes;
        with_cells!(&mut self.cells, c => {
            let mut done = std::mem::take(&mut c.done);
            // close_while drains in key order. Only latitude eviction can mix in
            // cells completed out of order before the final drain, or compaction parents.
            let key = |&(bin, slot, cell, _): &(_, _, _, _)| (bin, slot, cell);
            if self.evicting || config.compact.is_some() {
                done.sort_unstable_by_key(key);
            } else {
                debug_assert!(done.is_sorted_by_key(key));
            }
            let mut out = Vec::new();
            let mut rest = done.into_iter().peekable();
            while let Some(&(bin, ..)) = rest.peek() {
                let cells: Vec<_> = std::iter::from_fn(|| rest.next_if(|c| c.0 == bin))
                    .map(|(_, slot, cell, acc)| (slot, cell, acc))
                    .collect();
                out.push((bin, cell_batches(config, resolutions, cells, projection, budget)?));
            }
            Ok(out)
        })
    }

    /// Finish into one batch of every cell not yet emitted, sorted by resolution then cell
    /// id. `projection` selects columns of [`Self::schema`] by index. Partial output too
    /// large for one batch fails here; read it with [`Self::run`] or [`Self::next_output`],
    /// which split it.
    pub fn finish(mut self, projection: Option<&[usize]>) -> Result<RecordBatch> {
        self.output_schema(projection)?;
        self.horizon = f64::NEG_INFINITY;
        with_cells!(&mut self.cells, c => while !c.close_all(usize::MAX)? {});
        self.retain_completed();
        self.compact_completed(true, true);
        let mut batches = self.take_completed(projection)?;
        match (batches.pop_front(), batches.is_empty()) {
            (Some(batch), true) => Ok(batch),
            _ => Err(DggsStreamError::InvalidParameter(
                "partial output too large for one batch: read it with run or next_output".into(),
            )),
        }
    }
}

/// No cells, of the store's accumulator type.
fn no_cells<A: SpillAccumulator>(_: &CellStore<A>) -> Vec<(usize, u64, A)> {
    Vec::new()
}

/// `records` as batches built by `build`, in order. With a `budget` (partial output), each
/// batch also gets a `partial_state` column of `encode`d states holding at most `budget`
/// bytes, so its Arrow offsets fit; a single state above it is an error. Returns at least
/// one batch, empty when `records` is.
fn split_batches<R>(
    records: &[R],
    budget: Option<usize>,
    encode: impl Fn(&R) -> Vec<u8>,
    build: impl Fn(&[R]) -> Result<RecordBatch>,
) -> Result<VecDeque<RecordBatch>> {
    let Some(budget) = budget else {
        return Ok(VecDeque::from([build(records)?]));
    };
    let mut out = VecDeque::new();
    let mut start = 0;
    loop {
        let mut states = Vec::new();
        let mut bytes = 0usize;
        let mut end = start;
        while end < records.len() {
            let state = encode(&records[end]);
            if state.len() > budget {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "a cell's partial state ({} bytes) exceeds the {budget}-byte batch limit",
                    state.len()
                )));
            }
            if bytes + state.len() > budget {
                break;
            }
            bytes += state.len();
            states.push(state);
            end += 1;
        }
        let batch = build(&records[start..end])?;
        let schema = Arc::new(with_partial_state_field(&batch.schema));
        let mut columns = batch.columns;
        columns.push(ColumnArray::Binary {
            values: states,
            validity: None,
        });
        out.push_back(RecordBatch::try_new(schema, columns)?);
        start = end;
        if start >= records.len() {
            return Ok(out);
        }
    }
}

/// Key the cells `new_cells` lists (in parallel when there are many) for completion by
/// latitude. A new cell's key must not be above the horizon: if it were, the cell would
/// already have been completed, so the source broke its bound.
fn key_new_cells<A: SpillAccumulator>(
    grid: GridKind,
    horizon: f64,
    bin: Bin,
    cells: &mut CellStore<A>,
    new_cells: &mut Vec<(usize, u64)>,
    parallel: bool,
) -> Result<()> {
    let key = |&(slot, cell): &(usize, u64)| (slot, cell, compute_cell_south_lat_for(grid, cell));
    let keyed: Vec<(usize, u64, f64)> = if parallel && new_cells.len() >= PARALLEL_MIN_POINTS {
        new_cells.par_iter().map(key).collect()
    } else {
        new_cells.iter().map(key).collect()
    };
    new_cells.clear();
    if let Some(&(_, _, south)) = keyed.iter().find(|&&(_, _, south)| south > horizon) {
        return Err(DggsStreamError::InvalidParameter(format!(
            "a point reached a cell south of latitude {south}, which was complete: the points \
             are not in the declared order"
        )));
    }
    for (slot, cell, south) in keyed {
        cells.push_key(
            bin,
            slot,
            cell,
            CellKeys {
                key: south,
                south_lat_upper: south,
            },
        );
    }
    Ok(())
}

/// The number of points with at least one share in `chunks` (shares come in point order).
/// Whether `share` adds weight: a subnormal weight times a small fraction can underflow
/// to zero, and such a share must neither open an empty cell nor count as placed.
fn share_adds(points: &Points<'_>, share: &Share) -> bool {
    let weight = points.weight(share.point) * share.fraction;
    weight > 0.0 && weight.is_finite()
}

fn placed_points(points: &Points<'_>, chunks: &[Vec<Share>]) -> u64 {
    let mut last = None;
    let mut placed = 0;
    for share in chunks.iter().flatten() {
        if !share_adds(points, share) {
            continue;
        }
        if last != Some(share.point) {
            last = Some(share.point);
            placed += 1;
        }
    }
    placed
}

/// What indexing a point needs: the grid, the sorted resolutions and the spread pattern.
struct Indexer<'a> {
    grid: GridKind,
    resolutions: &'a [u8],
    pattern: &'a [(f64, f64)],
    /// Intersect each disk with the cells ([`AccuracyModel::Exact`]) rather than sample it.
    exact: bool,
}

impl Indexer<'_> {
    /// The end of the window of points from `start` (of `n`) that holds about
    /// `window_shares` shares, and at least one point.
    fn window_end(
        &self,
        start: usize,
        n: usize,
        accuracy: Option<&[f64]>,
        window_shares: usize,
        valid: &impl Fn(usize) -> bool,
    ) -> usize {
        let Some(accuracy) = accuracy.filter(|_| self.exact) else {
            let samples = accuracy.map_or(1, |_| self.pattern.len());
            let window = window_shares / (self.resolutions.len() * samples).max(1);
            return start.saturating_add(window.max(1)).min(n);
        };
        let mut held = 0.0;
        for (point, &radius) in accuracy.iter().enumerate().take(n).skip(start) {
            for &res in self.resolutions.iter().filter(|_| valid(point)) {
                held += if radius.is_finite() && radius > 0.0 {
                    footprint::estimated_cells(self.grid, res, radius)
                } else {
                    1.0
                };
            }
            if held > window_shares as f64 {
                return point.max(start + 1);
            }
        }
        n
    }

    /// The shares of points `range` passing `valid`, in point then resolution order, in
    /// chunks indexed in parallel when `parallel` and the window is large.
    fn shares_in(
        &self,
        lons: &[f64],
        lats: &[f64],
        accuracy: Option<&[f64]>,
        range: std::ops::Range<usize>,
        valid: &(impl Fn(usize) -> bool + Sync),
        parallel: bool,
    ) -> Result<Vec<Vec<Share>>> {
        let (start, end) = (range.start, range.end);
        let work = (end - start)
            * if accuracy.is_some() {
                self.pattern.len()
            } else {
                1
            };
        if parallel && work >= PARALLEL_MIN_POINTS {
            let chunk = if accuracy.is_some() { 64 } else { 1024 };
            (start..end)
                .step_by(chunk)
                .collect::<Vec<_>>()
                .into_par_iter()
                .map(|c| self.shares(lons, lats, accuracy, c..(c + chunk).min(end), valid))
                .collect()
        } else {
            Ok(vec![self.shares(
                lons,
                lats,
                accuracy,
                start..end,
                valid,
            )?])
        }
    }

    /// The shares of points `range` passing `valid`, in point then resolution order.
    fn shares(
        &self,
        lons: &[f64],
        lats: &[f64],
        accuracy: Option<&[f64]>,
        range: std::ops::Range<usize>,
        valid: &impl Fn(usize) -> bool,
    ) -> Result<Vec<Share>> {
        let Self {
            grid,
            resolutions,
            pattern,
            exact,
        } = *self;
        let mut footprint = FootprintScratch::default();
        let mut found: Vec<(u64, f64)> = Vec::new();
        let mut shares = Vec::with_capacity(range.len() * resolutions.len());
        let mut samples: Vec<(f64, f64)> = Vec::new();
        let mut sample_cells: Vec<u64> = Vec::new();
        for point in range {
            if !valid(point) {
                continue;
            }
            let (lat, lon) = (lats[point], lons[point]);
            let radius = accuracy
                .map(|a| a[point])
                .filter(|r| r.is_finite() && *r > 0.0);
            let Some(radius) = radius else {
                for (slot, &res) in resolutions.iter().enumerate() {
                    if let Some(cell) = grid.cell_at(lat, lon, res) {
                        shares.push(Share {
                            point,
                            slot,
                            cell,
                            fraction: 1.0,
                        });
                    }
                }
                continue;
            };
            let delta_unit = radius / EARTH_RADIUS_M;
            samples.clear();
            samples.extend(
                pattern
                    .iter()
                    .map(|&(d, bearing)| destination_radians(lat, lon, d * delta_unit, bearing)),
            );
            let total = samples.len() as f64;
            for (slot, &res) in resolutions.iter().enumerate() {
                if exact && disk_shares(grid, res, (lat, lon), radius, &mut footprint, &mut found)?
                {
                    shares.extend(found.iter().map(|&(cell, fraction)| Share {
                        point,
                        slot,
                        cell,
                        fraction,
                    }));
                    continue;
                }
                sample_cells.clear();
                sample_cells.extend(
                    samples
                        .iter()
                        .filter_map(|&(s_lat, s_lon)| grid.cell_at(s_lat, s_lon, res)),
                );
                sample_cells.sort_unstable();
                for run in sample_cells.chunk_by(|a, b| a == b) {
                    shares.push(Share {
                        point,
                        slot,
                        cell: run[0],
                        // A division, not a sum of 1/total steps, so a cell holding every
                        // sample gets exactly the point's whole weight.
                        fraction: run.len() as f64 / total,
                    });
                }
            }
        }
        Ok(shares)
    }
}

/// The cells each point falls in, one row per (point, resolution, cell): the shares a
/// [`PointAggregator`] would add, before any aggregation. See [`point_shares`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PointShares {
    /// The point's index in the input.
    pub point: Vec<u64>,
    pub resolution: Vec<u8>,
    pub cell: Vec<u64>,
    /// The fraction of the point in the cell: 1 for a point placed at its coordinate, and
    /// summing to 1 per point and resolution for a spread point.
    pub fraction: Vec<f64>,
}

impl PointShares {
    pub fn len(&self) -> usize {
        self.point.len()
    }

    pub fn is_empty(&self) -> bool {
        self.point.is_empty()
    }

    /// The shares as a batch of [`point_shares_schema`]`(grid)`, with `offset` added to
    /// every point index (e.g. the rows of earlier batches).
    pub fn into_batch(self, grid: GridKind, offset: u64) -> Result<RecordBatch> {
        let point = if offset == 0 {
            self.point
        } else {
            self.point.into_iter().map(|p| p + offset).collect()
        };
        RecordBatch::try_new(
            point_shares_schema(grid),
            vec![
                ColumnArray::UInt64 {
                    values: point,
                    validity: None,
                },
                ColumnArray::UInt8 {
                    values: self.resolution,
                    validity: None,
                },
                ColumnArray::UInt64 {
                    values: self.cell,
                    validity: None,
                },
                ColumnArray::Float64 {
                    values: self.fraction,
                    validity: None,
                },
            ],
        )
    }
}

/// The schema of [`PointShares::into_batch`]: `point` (UInt64), `resolution` (UInt8), the
/// grid's index column (UInt64) and `fraction` (Float64).
pub fn point_shares_schema(grid: GridKind) -> Arc<ColumnSchema> {
    Arc::new(ColumnSchema::new(vec![
        ColumnField::new("point", ArrowDataType::UInt64, false),
        ColumnField::new("resolution", ArrowDataType::UInt8, false),
        ColumnField::new(grid.index_column_name(), ArrowDataType::UInt64, false),
        ColumnField::new("fraction", ArrowDataType::Float64, false),
    ]))
}

/// The shares of each point of `lons`/`lats` (and optional `accuracy` radii, in meters) at
/// every resolution of `config`, spread as `config.accuracy` says: what a
/// [`PointAggregator`] would add, as rows, so an engine with its own state (a stream
/// processor's windows, say) can sum `fraction` per cell itself. Of `config`, only the
/// grid, resolutions, accuracy spread and `max_accuracy` apply. Points the aggregator
/// would skip (invalid coordinate, or a radius above `max_accuracy`) have no rows. Rows
/// come in point order, then resolution (ascending), then cell.
pub fn point_shares(
    config: &PointsConfig,
    lons: &[f64],
    lats: &[f64],
    accuracy: Option<&[f64]>,
) -> Result<PointShares> {
    config.validate()?;
    let n = lons.len();
    if lats.len() != n || accuracy.is_some_and(|a| a.len() != n) {
        return Err(DggsStreamError::InvalidParameter(
            "point columns have different lengths".into(),
        ));
    }
    let mut resolutions = config.resolutions.clone();
    resolutions.sort_unstable();
    resolutions.dedup();
    let pattern = config.accuracy.pattern();
    let max_accuracy = config.max_accuracy.unwrap_or(f64::INFINITY);
    let valid = |i: usize| {
        lons[i].is_finite()
            && (-90.0..=90.0).contains(&lats[i])
            && accuracy.is_none_or(|a| !a[i].is_finite() || a[i] <= max_accuracy)
    };
    let indexer = Indexer {
        grid: config.grid,
        resolutions: &resolutions,
        pattern: &pattern,
        exact: config.accuracy.model == AccuracyModel::Exact,
    };
    let chunk = if accuracy.is_some() { 64 } else { 1024 };
    let work = n * if accuracy.is_some() { pattern.len() } else { 1 };
    let chunks: Vec<Vec<Share>> =
        if work >= PARALLEL_MIN_POINTS && rayon::current_thread_index().is_none() {
            (0..n)
                .step_by(chunk)
                .collect::<Vec<_>>()
                .into_par_iter()
                .map(|c| indexer.shares(lons, lats, accuracy, c..(c + chunk).min(n), &valid))
                .collect::<Result<_>>()?
        } else {
            vec![indexer.shares(lons, lats, accuracy, 0..n, &valid)?]
        };
    let total = chunks.iter().map(Vec::len).sum();
    let mut out = PointShares {
        point: Vec::with_capacity(total),
        resolution: Vec::with_capacity(total),
        cell: Vec::with_capacity(total),
        fraction: Vec::with_capacity(total),
    };
    for share in chunks.into_iter().flatten() {
        out.point.push(share.point as u64);
        out.resolution.push(resolutions[share.slot]);
        out.cell.push(share.cell);
        out.fraction.push(share.fraction);
    }
    Ok(out)
}

/// [`point_shares`] of one batch read by name: `lon` and `lat` (Float64), and optionally
/// `accuracy` (Float64). A null coordinate gives no rows; a null accuracy places the point
/// at its coordinate. Point indices are the batch's row numbers.
pub fn point_shares_batch(config: &PointsConfig, batch: &RecordBatch) -> Result<PointShares> {
    let column = |name: &str| -> Result<Option<Cow<'_, [f64]>>> {
        match batch.column_by_name(name) {
            None => Ok(None),
            Some(ColumnArray::Float64 { values, validity }) => Ok(Some(match validity {
                None => Cow::Borrowed(values.as_slice()),
                Some(valid) => Cow::Owned(
                    values
                        .iter()
                        .zip(valid)
                        .map(|(&v, &ok)| if ok { v } else { f64::NAN })
                        .collect(),
                ),
            })),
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
    let lons = required(LON_COLUMN)?;
    let lats = required(LAT_COLUMN)?;
    let accuracy = column(ACCURACY_COLUMN)?;
    point_shares(config, &lons, &lats, accuracy.as_deref())
}

/// The input schema [`PointAggregator::push_batch`] reads, with the optional columns asked
/// for.
pub fn input_schema(with_value: bool, with_weight: bool, with_accuracy: bool) -> Arc<ColumnSchema> {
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
    if with_accuracy {
        fields.push(ColumnField::new(
            ACCURACY_COLUMN,
            ArrowDataType::Float64,
            true,
        ));
    }
    Arc::new(ColumnSchema::new(fields))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::{PointBatches, PointOrder};

    fn pts<'a>(
        lons: &'a [f64],
        lats: &'a [f64],
        values: Option<&'a [f64]>,
        weights: Option<&'a [f64]>,
    ) -> Points<'a> {
        Points {
            lons,
            lats,
            values,
            weights,
            ..Points::default()
        }
    }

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
        agg.push(pts(&lons, &lats, None, None)).unwrap();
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
            agg.push(pts(&lons, &lats, Some(&values), Some(&weights)))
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
        agg.push(pts(&lons, &lats, Some(&[1.0, 2.0, 2.2, 4.0]), None))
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
            input_schema(false, true, false),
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
        // Every other point spread over 300 m.
        let accuracy: Vec<f64> = (0..n).map(|i| (i % 2) as f64 * 300.0).collect();
        let run = |chunk: usize| {
            let mut agg =
                PointAggregator::new(PointsConfig::new(GridKind::H3, vec![6, 9])).unwrap();
            for start in (0..n).step_by(chunk) {
                let end = (start + chunk).min(n);
                agg.push(Points {
                    accuracy: Some(&accuracy[start..end]),
                    ..pts(
                        &lons[start..end],
                        &lats[start..end],
                        Some(&values[start..end]),
                        None,
                    )
                })
                .unwrap();
            }
            agg.finish(None).unwrap()
        };
        let (whole, small) = (run(n), run(100));
        assert_eq!(whole, small);
        assert!(whole.num_rows > 100);
    }

    #[test]
    fn sample_patterns_hold_the_models_mass() {
        let disk = AccuracySpread {
            model: AccuracyModel::Disk,
            samples: 400,
        }
        .pattern();
        assert!(disk.iter().all(|&(d, _)| d > 0.0 && d < 1.0));
        // Equal-area rings: half the samples within 1/sqrt(2) of the radius.
        let inner = disk.iter().filter(|&&(d, _)| d < 0.5f64.sqrt()).count();
        assert_eq!(inner, 200);
        let gaussian = AccuracySpread {
            model: AccuracyModel::Gaussian,
            samples: 1000,
        }
        .pattern();
        let within = gaussian.iter().filter(|&&(d, _)| d <= 1.0).count();
        assert_eq!(within, 680);
        // The bearings are spread around the circle: the mean offset is near the center.
        let (sx, sy) = disk.iter().fold((0.0, 0.0), |(x, y), &(d, b)| {
            (x + d * b.sin(), y + d * b.cos())
        });
        assert!(sx.abs() / 400.0 < 0.01 && sy.abs() / 400.0 < 0.01);
    }

    #[test]
    fn destination_moves_along_the_sphere() {
        fn destination(lat_deg: f64, lon_deg: f64, dist_m: f64, bearing: f64) -> (f64, f64) {
            destination_radians(lat_deg, lon_deg, dist_m / EARTH_RADIUS_M, bearing)
        }
        // 111.2 km north of the equator is about 1 degree.
        let (lat, lon) = destination(0.0, 10.0, 111_195.0, 0.0);
        assert!((lat - 1.0).abs() < 1e-3 && (lon - 10.0).abs() < 1e-9);
        // East across the antimeridian wraps the longitude.
        let (_, lon) = destination(0.0, 179.999, 1_000.0, std::f64::consts::FRAC_PI_2);
        assert!(lon < -179.99, "{lon}");
        // Over the North Pole comes down the other side.
        let (lat, lon) = destination(89.999, 0.0, 1_000.0, 0.0);
        assert!(
            lat < 89.999 && lat > 89.99 && (lon.abs() - 180.0).abs() < 1e-6,
            "{lat} {lon}"
        );
    }

    #[test]
    fn destination_fans_out_from_the_poles() {
        use std::f64::consts::FRAC_PI_2;
        fn destination(lat_deg: f64, lon_deg: f64, dist_m: f64, bearing: f64) -> (f64, f64) {
            destination_radians(lat_deg, lon_deg, dist_m / EARTH_RADIUS_M, bearing)
        }
        for pole in [90.0, -90.0] {
            let lons: Vec<f64> = (0..4)
                .map(|k| {
                    let (lat, lon) = destination(pole, 0.0, 111_195.0, f64::from(k) * FRAC_PI_2);
                    assert!((lat.abs() - 89.0).abs() < 1e-3, "{pole} {k}: {lat}");
                    lon
                })
                .collect();
            // Four bearings reach four meridians a quarter-turn apart.
            for (k, lon) in lons.iter().enumerate() {
                for other in &lons[k + 1..] {
                    let quarters = (lon - other).rem_euclid(360.0) / 90.0;
                    assert!(
                        (quarters - quarters.round()).abs() < 1e-9
                            && quarters.round() as i64 % 4 != 0,
                        "{lons:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_point_wholly_inside_one_cell_counts_exactly_once() {
        let mut config = PointsConfig::new(GridKind::H3, vec![5]);
        config.accuracy.samples = 49;
        config.min_count = Some(1.0);
        let mut agg = PointAggregator::new(config).unwrap();
        agg.push(Points {
            accuracy: Some(&[0.01]),
            ..pts(&[10.0], &[50.0], None, None)
        })
        .unwrap();
        let batch = agg.finish(None).unwrap();
        assert_eq!(f64s(&batch, "count"), [1.0]);
    }

    #[test]
    fn windows_match_one_pass() {
        let n = 3000;
        let lons: Vec<f64> = (0..n).map(|i| 10.0 + (i % 97) as f64 * 0.003).collect();
        let lats: Vec<f64> = (0..n).map(|i| 50.0 + (i % 89) as f64 * 0.003).collect();
        let values: Vec<f64> = (0..n).map(|i| i as f64).collect();
        let accuracy: Vec<f64> = (0..n).map(|i| (i % 3) as f64 * 200.0).collect();
        let run = |window_shares: usize| {
            let mut agg =
                PointAggregator::new(PointsConfig::new(GridKind::H3, vec![7, 9])).unwrap();
            agg.window_shares = window_shares;
            agg.push(Points {
                accuracy: Some(&accuracy),
                ..pts(&lons, &lats, Some(&values), None)
            })
            .unwrap();
            agg.finish(None).unwrap()
        };
        assert_eq!(run(WINDOW_SHARES), run(1000));
        assert_eq!(run(WINDOW_SHARES), run(1));
    }

    #[test]
    fn int64_class_codes_stay_exact() {
        let mut config = PointsConfig::new(GridKind::H3, vec![3]);
        config.kind = PointKind::Categorical;
        let mut agg = PointAggregator::new(config).unwrap();
        let big = 1i64 << 60;
        let floats = |values: Vec<f64>| ColumnArray::Float64 {
            values,
            validity: None,
        };
        let schema = Arc::new(ColumnSchema {
            fields: vec![
                ColumnField::new(LON_COLUMN, ArrowDataType::Float64, false),
                ColumnField::new(LAT_COLUMN, ArrowDataType::Float64, false),
                ColumnField::new(VALUE_COLUMN, ArrowDataType::Int64, true),
            ],
        });
        let batch = RecordBatch::try_new(
            schema,
            vec![
                floats(vec![10.0; 5]),
                floats(vec![50.0; 5]),
                ColumnArray::Int64 {
                    values: vec![big, big + 1, big + 1, big + 1, 0],
                    validity: Some(vec![true, true, true, true, false]),
                },
            ],
        )
        .unwrap();
        agg.push_batch(&batch).unwrap();
        assert_eq!((agg.points(), agg.skipped()), (4, 1));
        let out = agg.finish(None).unwrap();
        assert_eq!(f64s(&out, "total_count"), [4.0]);
        match column(&out, "majority_class") {
            ColumnArray::Int64 { values, .. } => assert_eq!(values, &[big + 1]),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn accuracy_spreads_a_point_by_area_share() {
        let grid = GridKind::H3;
        let res = 9; // cells about 0.17 km across
        let (lon, lat) = (-122.4194, 37.7749);
        let centre = grid.cell_at(lat, lon, res).unwrap();
        let mut config = PointsConfig::new(grid, vec![res, 5]);
        config.accuracy.samples = 256;
        let mut agg = PointAggregator::new(config).unwrap();
        agg.push(Points {
            accuracy: Some(&[500.0, 0.0, f64::NAN]),
            ..pts(
                &[lon; 3],
                &[lat; 3],
                Some(&[2.0, 4.0, 6.0]),
                Some(&[1.0, 1.0, 2.0]),
            )
        })
        .unwrap();
        assert_eq!((agg.points(), agg.skipped()), (3, 0));
        let batch = agg.finish(None).unwrap();
        let res_col = match column(&batch, "resolution") {
            ColumnArray::UInt8 { values, .. } => values.clone(),
            other => panic!("{other:?}"),
        };
        let cells = u64s(&batch, "h3_index");
        let counts = f64s(&batch, "count");
        let sums = f64s(&batch, "sum");
        let res_col = &res_col;
        let at = |r: u8| (0..cells.len()).filter(move |&i| res_col[i] == r);
        // Every resolution holds the whole weight (1 + 1 + 2).
        for r in [5, res] {
            let total: f64 = at(r).map(|i| counts[i]).sum();
            assert!((total - 4.0).abs() < 1e-9, "res {r}: {total}");
        }
        // The 500 m disk covers dozens of res-9 cells; the unspread points sit in the center.
        assert!(at(res).count() > 8);
        // The center cell gets about its share of the disk's area.
        let c = at(res).find(|&i| cells[i] == centre).unwrap();
        let share = counts[c] - 3.0;
        let expected = grid.area_m2(res) / (std::f64::consts::PI * 500.0 * 500.0);
        assert!((share - expected).abs() < 0.03, "{share} vs {expected}");
        assert!((sums[c] - (4.0 + 12.0 + 2.0 * counts[c] - 6.0)).abs() < 1e-9);
        // Each sample's cell gets its share: the disk's cells sum to 1.
        let spread: f64 = at(res).map(|i| counts[i]).sum::<f64>() - 3.0;
        assert!((spread - 1.0).abs() < 1e-9);
    }

    /// Points along a meridian band from 60°N to 20°S, sorted north to south, in batches.
    fn sorted_batches(n: usize, per_batch: usize, accuracy: bool) -> Vec<RecordBatch> {
        let lats: Vec<f64> = (0..n).map(|i| 60.0 - 80.0 * i as f64 / n as f64).collect();
        let lons: Vec<f64> = (0..n).map(|i| 5.0 + (i % 13) as f64 * 0.01).collect();
        lats.chunks(per_batch)
            .zip(lons.chunks(per_batch))
            .map(|(lat, lon)| {
                let floats = |values: &[f64]| ColumnArray::Float64 {
                    values: values.to_vec(),
                    validity: None,
                };
                let mut columns = vec![floats(lon), floats(lat), floats(lat)];
                if accuracy {
                    columns.push(floats(&vec![400.0; lat.len()]));
                }
                RecordBatch::try_new(input_schema(true, false, accuracy), columns).unwrap()
            })
            .collect()
    }

    /// (resolution, cell) -> (count, sum) over `batches`.
    fn cell_stats(batches: &[RecordBatch]) -> std::collections::BTreeMap<(u8, u64), (f64, f64)> {
        let mut stats = std::collections::BTreeMap::new();
        for batch in batches {
            let res = match column(batch, "resolution") {
                ColumnArray::UInt8 { values, .. } => values.clone(),
                other => panic!("{other:?}"),
            };
            let cells = u64s(batch, "h3_index");
            for (i, (count, sum)) in f64s(batch, "count")
                .into_iter()
                .zip(f64s(batch, "sum"))
                .enumerate()
            {
                assert!(
                    stats.insert((res[i], cells[i]), (count, sum)).is_none(),
                    "emitted twice"
                );
            }
        }
        stats
    }

    fn run_source(
        config: PointsConfig,
        batches: Vec<RecordBatch>,
        order: PointOrder,
    ) -> Result<(Vec<RecordBatch>, PointAggregator)> {
        let mut agg = PointAggregator::new(config)?;
        let mut source = PointBatches::new(batches.into_iter().map(Ok), order);
        let mut out = Vec::new();
        agg.run(&mut source, None, |batch| {
            out.push(batch);
            Ok(())
        })?;
        Ok((out, agg))
    }

    #[test]
    fn a_window_of_exact_circles_ends_with_the_share_budget() {
        let indexer = |exact| Indexer {
            grid: GridKind::H3,
            resolutions: &[5, 7],
            pattern: &[(0.0, 0.0); 4],
            exact,
        };
        let all = |_: usize| true;
        // Without a radius a point has one share a resolution.
        let none = [0.0; 100];
        let end = |exact, start, accuracy: Option<&[f64]>, budget| {
            indexer(exact).window_end(start, 100, accuracy, budget, &all)
        };
        assert_eq!(end(true, 0, Some(&none), 20), 10);
        assert_eq!(end(true, 95, Some(&none), 20), 100);
        assert_eq!(end(true, 0, Some(&none), 200), 100);
        assert_eq!(end(true, 0, None, 20), 10);
        assert_eq!(end(false, 0, Some(&none), 80), 10);
        // Circles wider than the budget still go one point at a time.
        let wide = [50_000.0; 100];
        for start in [0, 7, 99] {
            assert_eq!(end(true, start, Some(&wide), 20), start + 1);
        }
        // Points left out take no share.
        let odd = |i: usize| i % 2 == 1;
        let end = indexer(true).window_end(0, 100, Some(&none), 20, &odd);
        assert_eq!(end, 21);
    }

    #[test]
    fn sorted_points_complete_cells_while_streaming() {
        let config = PointsConfig::new(GridKind::H3, vec![4, 8]);
        let batches = sorted_batches(40_000, 500, false);
        let (unordered, all) =
            run_source(config.clone(), batches.clone(), PointOrder::Unordered).unwrap();
        let (sorted, streamed) = run_source(config, batches, PointOrder::NorthToSouth).unwrap();
        assert!(sorted.len() > 1, "cells were emitted before the end");
        assert_eq!(cell_stats(&sorted), cell_stats(&unordered));
        assert_eq!((streamed.points(), streamed.cell_count()), (40_000, 0));
        // The unordered scan holds every cell; the sorted one a band of them.
        assert!(
            streamed.peak_cell_count() * 10 < all.peak_cell_count(),
            "{} vs {}",
            streamed.peak_cell_count(),
            all.peak_cell_count()
        );
        // Each emitted batch is sorted by resolution, then cell.
        for batch in &sorted {
            let keys: Vec<_> = cell_stats(std::slice::from_ref(batch))
                .into_keys()
                .collect();
            let res = match column(batch, "resolution") {
                ColumnArray::UInt8 { values, .. } => values.clone(),
                other => panic!("{other:?}"),
            };
            let in_order: Vec<_> = res.into_iter().zip(u64s(batch, "h3_index")).collect();
            assert_eq!(in_order, keys);
        }
    }

    /// `cells` with every complete sibling set `accept` takes replaced by its parent.
    fn rolled_up(
        cells: &std::collections::BTreeMap<(u8, u64), (f64, f64)>,
        accept: impl Fn(&[(f64, f64)]) -> bool,
    ) -> std::collections::BTreeMap<(u8, u64), (f64, f64)> {
        let mut sets: std::collections::BTreeMap<_, Vec<_>> = Default::default();
        for (&(res, cell), &stats) in cells {
            let (_, parent) = GridKind::H3.immediate_parent(cell).unwrap();
            sets.entry((res, parent)).or_default().push((cell, stats));
        }
        let mut out = std::collections::BTreeMap::new();
        for ((res, parent), set) in sets {
            let stats: Vec<_> = set.iter().map(|c| c.1).collect();
            if set.len() == GridKind::H3.expected_immediate_children(parent, res - 1)
                && accept(&stats)
            {
                let sum = |f: fn(&(f64, f64)) -> f64| stats.iter().map(f).sum::<f64>();
                out.insert((res - 1, parent), (sum(|s| s.0), sum(|s| s.1)));
            } else {
                out.extend(set.into_iter().map(|(cell, stats)| ((res, cell), stats)));
            }
        }
        out
    }

    #[test]
    fn compaction_merges_complete_sibling_sets_in_any_order_and_budget() {
        // A dense patch, with values that are equal in its north and vary in its south.
        let n = 60_000;
        let mut rows: Vec<(f64, f64)> = (0..n)
            .map(|i| {
                let (x, y) = ((i * 7919 % n) as f64 / n as f64, i as f64 / n as f64);
                (10.0 + 1.2 * x, 50.0 - 0.4 * y)
            })
            .collect();
        rows.sort_by(|a, b| b.1.total_cmp(&a.1));
        let floats = |values: Vec<f64>| ColumnArray::Float64 {
            values,
            validity: None,
        };
        let batches = |per_batch: usize| -> Vec<RecordBatch> {
            let batch = |rows: &[(f64, f64)]| {
                let value = |lat: f64| if lat > 49.8 { 3.0 } else { lat };
                let columns = vec![
                    floats(rows.iter().map(|r| r.0).collect()),
                    floats(rows.iter().map(|r| r.1).collect()),
                    floats(rows.iter().map(|r| value(r.1)).collect()),
                ];
                RecordBatch::try_new(input_schema(true, false, false), columns).unwrap()
            };
            rows.chunks(per_batch).map(batch).collect()
        };
        let mut config = PointsConfig::new(GridKind::H3, vec![5, 7]);
        config.min_count = Some(2.0);
        let (plain, _) = run_source(config.clone(), batches(1000), PointOrder::Unordered).unwrap();
        let plain = cell_stats(&plain);
        let close = |a: &std::collections::BTreeMap<(u8, u64), (f64, f64)>, b: &_| {
            let b: &std::collections::BTreeMap<(u8, u64), (f64, f64)> = b;
            assert!(a.keys().eq(b.keys()), "{} vs {} cells", a.len(), b.len());
            for (x, y) in a.values().zip(b.values()) {
                assert_eq!(x.0, y.0);
                assert!((x.1 - y.1).abs() < 1e-6 * y.1.abs(), "{x:?} {y:?}");
            }
        };
        let merged = rolled_up(&plain, |_| true);
        let identical = rolled_up(&plain, |s| s.iter().all(|s| s.1 == 3.0 * s.0));
        assert!(merged.len() < identical.len() && identical.len() < plain.len());
        for (rule, want) in [
            (CompactionRule::Merge, &merged),
            (CompactionRule::Identical, &identical),
        ] {
            config.compact = Some(rule);
            for order in [PointOrder::Unordered, PointOrder::NorthToSouth] {
                for budget in [DEFAULT_AGGREGATION_BUDGET_BYTES, 128 * 1024] {
                    let mut config = config.clone();
                    config.aggregation_budget_bytes = budget;
                    // Batches wide enough that the ordered scan spills too.
                    let small = budget < DEFAULT_AGGREGATION_BUDGET_BYTES;
                    let per_batch = if small { 20_000 } else { 1000 };
                    let (out, agg) = run_source(config, batches(per_batch), order).unwrap();
                    close(&cell_stats(&out), want);
                    assert_eq!(agg.cell_count(), 0);
                    assert_eq!(agg.spill_run_count() > 0, small, "{order:?}");
                }
            }
            let mut agg = PointAggregator::new(config.clone()).unwrap();
            for batch in batches(1000) {
                agg.push_batch(&batch).unwrap();
            }
            close(&cell_stats(&[agg.finish(None).unwrap()]), want);
        }
        // A tolerance takes sets whose values lie close together too.
        config.compaction_tolerance = 100.0;
        let (out, _) = run_source(config.clone(), batches(1000), PointOrder::Unordered).unwrap();
        close(&cell_stats(&out), &merged);

        let refused = |change: &dyn Fn(&mut PointsConfig)| {
            let mut config = config.clone();
            change(&mut config);
            PointAggregator::new(config).is_err()
        };
        assert!(refused(&|c| c.compact = None));
        assert!(refused(&|c| c.compact = Some(CompactionRule::Merge)));
        assert!(refused(&|c| c.compaction_tolerance = f64::NAN));
        assert!(refused(&|c| c.resolutions = vec![6, 7]));
        assert!(refused(&|c| c.resolutions = vec![0, 1]));
        assert!(!refused(&|c| c.resolutions = vec![0, 2, 5]));
        assert!(refused(&|c| (c.partial, c.min_count) = (true, None)));
        let windows = crate::source::EventTimeWindows::new(60, 0).unwrap();
        assert!(WindowedPointAggregator::new(config, windows).is_err());
    }

    /// Every output column of `batches`, keyed by (resolution, cell).
    fn rows(batches: &[RecordBatch]) -> std::collections::BTreeMap<(u8, u64), Vec<(String, f64)>> {
        let mut out = std::collections::BTreeMap::new();
        for batch in batches {
            let res = match column(batch, "resolution") {
                ColumnArray::UInt8 { values, .. } => values.clone(),
                other => panic!("{other:?}"),
            };
            let cells = u64s(batch, "h3_index");
            let names: Vec<String> = batch
                .schema
                .fields
                .iter()
                .map(|f| f.name.clone())
                .filter(|n| n != "resolution" && n != "h3_index")
                .collect();
            let columns: Vec<Vec<f64>> = names
                .iter()
                .map(|n| match column(batch, n) {
                    ColumnArray::Float64 { values, .. } => values.clone(),
                    ColumnArray::UInt64 { values, .. } => {
                        values.iter().map(|&v| v as f64).collect()
                    }
                    ColumnArray::Int64 { values, .. } => values.iter().map(|&v| v as f64).collect(),
                    _ => Vec::new(), // text columns (h3_hex) follow the cell id
                })
                .collect();
            for i in 0..cells.len() {
                let row = names
                    .iter()
                    .zip(&columns)
                    .filter(|(_, c)| !c.is_empty())
                    .map(|(n, c)| (n.clone(), c[i]))
                    .collect();
                assert!(
                    out.insert((res[i], cells[i]), row).is_none(),
                    "emitted twice"
                );
            }
        }
        out
    }

    /// Scattered points, so cells do not complete early, in batches.
    fn scattered_batches(n: usize, per_batch: usize) -> Vec<RecordBatch> {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 11) as f64 / (1u64 << 53) as f64
        };
        let points: Vec<(f64, f64, f64)> = (0..n)
            .map(|_| (-10.0 + 20.0 * next(), 40.0 + 15.0 * next(), 100.0 * next()))
            .collect();
        points
            .chunks(per_batch)
            .map(|chunk| {
                let floats = |f: fn(&(f64, f64, f64)) -> f64| ColumnArray::Float64 {
                    values: chunk.iter().map(f).collect(),
                    validity: None,
                };
                RecordBatch::try_new(
                    input_schema(true, false, false),
                    vec![floats(|p| p.0), floats(|p| p.1), floats(|p| p.2)],
                )
                .unwrap()
            })
            .collect()
    }

    fn assert_same_rows(
        got: &std::collections::BTreeMap<(u8, u64), Vec<(String, f64)>>,
        want: &std::collections::BTreeMap<(u8, u64), Vec<(String, f64)>>,
    ) {
        assert_eq!(got.len(), want.len());
        for (key, row) in want {
            for ((name, a), (_, b)) in got[key].iter().zip(row) {
                // Spilled states are merged, which groups floating-point sums differently.
                let exact = ["count", "min", "max", "p50", "p90"].contains(&name.as_str());
                if exact {
                    assert_eq!(a.to_bits(), b.to_bits(), "{name} of {key:?}");
                } else {
                    assert!(
                        (a - b).abs() <= 1e-9 * b.abs().max(1.0),
                        "{name} of {key:?}: {a} vs {b}"
                    );
                }
            }
        }
    }

    #[test]
    fn spilled_cells_merge_to_the_in_memory_result() {
        let mut config = PointsConfig::new(GridKind::H3, vec![5, 9]);
        config.quantiles = QuantileTarget::parse_list("p50,p90").unwrap();
        let batches = scattered_batches(60_000, 2_000);
        config.aggregation_budget_bytes = 1 << 30;
        let (memory, all) =
            run_source(config.clone(), batches.clone(), PointOrder::Unordered).unwrap();
        assert_eq!(all.spill_run_count(), 0);
        config.aggregation_budget_bytes = 2 * 64 * 1024;
        let (spilled, agg) = run_source(config, batches, PointOrder::Unordered).unwrap();
        assert!(agg.spill_run_count() > 1, "{} runs", agg.spill_run_count());
        assert!(agg.spill_bytes_written() > 0);
        assert!(
            spilled.len() > 1,
            "the remaining cells come out in bounded batches"
        );
        // Check the emitted order across batch boundaries before rows() sorts by key.
        for output in [&memory, &spilled] {
            let keys = output.iter().flat_map(|batch| {
                let ColumnArray::UInt8 { values, .. } = column(batch, "resolution") else {
                    panic!("expected UInt8 resolutions");
                };
                values.iter().copied().zip(u64s(batch, "h3_index"))
            });
            assert!(keys.is_sorted());
        }
        assert_same_rows(&rows(&spilled), &rows(&memory));
        assert_eq!(agg.cell_count(), 0);
    }

    #[test]
    fn one_large_batch_of_distinct_cells_stays_within_the_budget() {
        // 200,000 scattered points at H3 resolution 12 are nearly all distinct cells: far
        // more than the 512 KiB the maps may take, in one batch and one window.
        let mut config = PointsConfig::new(GridKind::H3, vec![12]);
        config.aggregation_budget_bytes = 1 << 30;
        let batches = scattered_batches(200_000, 200_000);
        assert_eq!(batches.len(), 1);
        let (want, _) = run_source(config.clone(), batches.clone(), PointOrder::Unordered).unwrap();
        config.aggregation_budget_bytes = 1 << 20;
        let (got, agg) = run_source(config, batches, PointOrder::Unordered).unwrap();
        let budget = 1 << 19;
        let peak = agg.peak_map_bytes();
        assert!(agg.spill_run_count() > 1, "{} runs", agg.spill_run_count());
        // Within a check interval's cells and a hash table's growth of the budget.
        assert!(
            peak < 2 * budget,
            "peak {peak} bytes for a {budget} byte budget"
        );
        assert_same_rows(&rows(&got), &rows(&want));
    }

    #[test]
    fn spilling_stops_early_completion_of_that_resolution_only() {
        let mut config = PointsConfig::new(GridKind::H3, vec![3, 10]);
        config.aggregation_budget_bytes = 1 << 30;
        let batches = sorted_batches(80_000, 1_000, false);
        let (want, _) = run_source(config.clone(), batches.clone(), PointOrder::Unordered).unwrap();
        let mut small = config;
        small.aggregation_budget_bytes = 2 * 64 * 1024;
        let (got, agg) = run_source(small, batches, PointOrder::NorthToSouth).unwrap();
        assert!(agg.spill_run_count() > 0);
        assert!(got.len() > 1);
        // The coarse resolution, which never spills, still completes cells as it goes.
        let first = rows(&got[..1]);
        assert!(
            first.keys().any(|&(res, _)| res == 3),
            "{:?}",
            first.keys().next()
        );
        assert_same_rows(&rows(&got), &rows(&want));
    }

    #[test]
    fn next_output_returns_cells_before_the_source_ends() {
        let batches = sorted_batches(40_000, 500, false);
        let total = batches.len();
        let read = std::cell::Cell::new(0);
        let counted = batches.into_iter().map(|b| {
            read.set(read.get() + 1);
            Ok(b)
        });
        let mut source = PointBatches::new(counted, PointOrder::NorthToSouth);
        let mut agg = PointAggregator::new(PointsConfig::new(GridKind::H3, vec![8])).unwrap();
        let first = agg.next_output(&mut source, None).unwrap().unwrap();
        assert!(first.num_rows >= EMIT_ROWS);
        assert!(read.get() < total, "{} of {total} batches read", read.get());
        let mut rows = first.num_rows;
        while let Some(batch) = agg.next_output(&mut source, None).unwrap() {
            rows += batch.num_rows;
        }
        assert_eq!(read.get(), total);
        assert!(agg.next_output(&mut source, None).unwrap().is_none());
        let (all, _) = run_source(
            PointsConfig::new(GridKind::H3, vec![8]),
            sorted_batches(40_000, 500, false),
            PointOrder::Unordered,
        )
        .unwrap();
        assert_eq!(rows, all.iter().map(|b| b.num_rows).sum::<usize>());
    }

    #[test]
    fn sorted_spread_points_need_and_honour_max_accuracy() {
        let mut config = PointsConfig::new(GridKind::H3, vec![7]);
        config.accuracy.samples = 16;
        let batches = sorted_batches(6_000, 200, true);
        let err = run_source(config.clone(), batches.clone(), PointOrder::NorthToSouth)
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("max_accuracy"), "{err}");

        config.max_accuracy = Some(500.0);
        let (unordered, all) =
            run_source(config.clone(), batches.clone(), PointOrder::Unordered).unwrap();
        let (sorted, agg) =
            run_source(config.clone(), batches.clone(), PointOrder::NorthToSouth).unwrap();
        assert!(agg.peak_cell_count() * 10 < all.peak_cell_count());
        let (a, b) = (cell_stats(&sorted), cell_stats(&unordered));
        assert_eq!(a.keys().collect::<Vec<_>>(), b.keys().collect::<Vec<_>>());
        for (key, (count, sum)) in &a {
            let (c, s) = b[key];
            assert!((count - c).abs() < 1e-9 && (sum - s).abs() < 1e-6 * s.abs().max(1.0));
        }
        assert_eq!(agg.skipped(), 0);

        // Radii above max_accuracy are skipped.
        config.max_accuracy = Some(300.0);
        let (_, agg) = run_source(config, batches, PointOrder::NorthToSouth).unwrap();
        assert_eq!((agg.points(), agg.skipped()), (0, 6_000));
    }

    #[test]
    fn a_point_in_a_completed_cell_is_an_error() {
        // The source's bound is wrong (it claims 10°N after a batch at 50°N), so a later
        // point lands in a cell that was already emitted.
        struct Lying(Vec<RecordBatch>, f64);
        impl ChunkSource for Lying {
            type Chunk = RecordBatch;
            fn eviction_key(&self) -> EvictionKey {
                EvictionKey::Latitude
            }
            fn next_chunk(&mut self) -> Result<Option<RecordBatch>> {
                Ok(self.0.pop())
            }
            fn unread_bound(&self) -> f64 {
                self.1
            }
        }
        let batch = |lat: f64| {
            RecordBatch::try_new(
                input_schema(false, false, false),
                vec![
                    ColumnArray::Float64 {
                        values: vec![5.0],
                        validity: None,
                    },
                    ColumnArray::Float64 {
                        values: vec![lat],
                        validity: None,
                    },
                ],
            )
            .unwrap()
        };
        let mut agg = PointAggregator::new(PointsConfig::new(GridKind::H3, vec![5])).unwrap();
        let mut source = Lying(vec![batch(50.0), batch(50.0)], 10.0);
        let err = agg
            .run(&mut source, None, |_| Ok(()))
            .unwrap_err()
            .to_string();
        assert!(err.contains("not in the declared order"), "{err}");
    }

    #[test]
    fn point_shares_are_what_the_aggregator_adds() {
        let mut config = PointsConfig::new(GridKind::H3, vec![9, 6]);
        config.accuracy.samples = 64;
        config.max_accuracy = Some(1000.0);
        let lons = [-122.42, -122.4205, f64::NAN, -122.41, 2.35];
        let lats = [37.77, 37.7705, 37.0, 37.76, 48.86];
        let accuracy = [400.0, f64::NAN, 10.0, 0.0, 5000.0];
        let shares = point_shares(&config, &lons, &lats, Some(&accuracy)).unwrap();
        // The NaN coordinate and the radius above max_accuracy give no rows.
        let points: std::collections::BTreeSet<u64> = shares.point.iter().copied().collect();
        assert_eq!(points.into_iter().collect::<Vec<_>>(), [0, 1, 3]);
        // Fractions sum to 1 per point and resolution; unspread points have one row each.
        let mut sums = std::collections::BTreeMap::new();
        for i in 0..shares.len() {
            *sums
                .entry((shares.point[i], shares.resolution[i]))
                .or_insert(0.0) += shares.fraction[i];
        }
        assert!(sums.values().all(|s| (s - 1.0).abs() < 1e-12), "{sums:?}");
        for (p, res) in [(1u64, 9u8), (3, 6)] {
            let rows: Vec<usize> = (0..shares.len())
                .filter(|&i| shares.point[i] == p && shares.resolution[i] == res)
                .collect();
            assert_eq!(rows.len(), 1);
            let (lat, lon) = (lats[p as usize], lons[p as usize]);
            assert_eq!(
                shares.cell[rows[0]],
                GridKind::H3.cell_at(lat, lon, res).unwrap()
            );
            assert_eq!(shares.fraction[rows[0]], 1.0);
        }
        // Rows are ordered by point, then resolution (ascending), then cell.
        let keys: Vec<_> = (0..shares.len())
            .map(|i| (shares.point[i], shares.resolution[i], shares.cell[i]))
            .collect();
        assert!(keys.windows(2).all(|w| w[0] < w[1]));

        // Summed per cell, the shares are the aggregator's counts.
        let mut per_cell = std::collections::BTreeMap::new();
        for i in 0..shares.len() {
            *per_cell
                .entry((shares.resolution[i], shares.cell[i]))
                .or_insert(0.0) += shares.fraction[i];
        }
        let mut agg = PointAggregator::new(config.clone()).unwrap();
        agg.push(Points {
            accuracy: Some(&accuracy),
            ..pts(&lons, &lats, None, None)
        })
        .unwrap();
        let batch = agg.finish(None).unwrap();
        let counted = cell_stats(std::slice::from_ref(&batch));
        assert_eq!(counted.len(), per_cell.len());
        for (key, (count, _)) in counted {
            assert!((count - per_cell[&key]).abs() < 1e-12);
        }

        let batch = shares.clone().into_batch(GridKind::H3, 100).unwrap();
        assert_eq!(batch.schema, point_shares_schema(GridKind::H3));
        assert_eq!(u64s(&batch, "point")[0], 100);
    }

    #[test]
    fn point_shares_batch_reads_nulls_and_runs_in_parallel() {
        let config = PointsConfig::new(GridKind::S2, vec![12]);
        let batch = RecordBatch::try_new(
            input_schema(false, false, true),
            vec![
                ColumnArray::Float64 {
                    values: vec![1.0, 2.0, 3.0],
                    validity: Some(vec![true, false, true]),
                },
                ColumnArray::Float64 {
                    values: vec![1.0, 2.0, 3.0],
                    validity: None,
                },
                ColumnArray::Float64 {
                    values: vec![0.0, 0.0, 9.0],
                    validity: Some(vec![true, true, false]),
                },
            ],
        )
        .unwrap();
        let shares = point_shares_batch(&config, &batch).unwrap();
        assert_eq!(
            (shares.point, shares.fraction),
            (vec![0, 2], vec![1.0, 1.0])
        );

        let n = 3 * PARALLEL_MIN_POINTS;
        let lons: Vec<f64> = (0..n).map(|i| (i % 360) as f64 - 179.5).collect();
        let lats: Vec<f64> = (0..n).map(|i| (i % 170) as f64 - 85.0).collect();
        let whole = point_shares(&config, &lons, &lats, None).unwrap();
        assert_eq!(whole.len(), n);
        assert!(whole.point.iter().enumerate().all(|(i, &p)| p == i as u64));
    }

    #[test]
    fn partial_output_merges_to_a_single_run() {
        use crate::aggregator::multi_horizon::decode_partial_state;

        let mut config = PointsConfig::new(GridKind::H3, vec![5, 8]);
        config.quantiles = QuantileTarget::parse_list("p50").unwrap();
        let batches = sorted_batches(6_000, 1_000, false);
        let (single, _) =
            run_source(config.clone(), batches.clone(), PointOrder::Unordered).unwrap();

        let mut partial = config.clone();
        partial.partial = true;
        let mut merged: std::collections::BTreeMap<(u8, u64), ContinuousAccumulator> =
            Default::default();
        // Three runs over interleaved thirds of the points, as three workers would.
        for part in 0..3 {
            let mine: Vec<RecordBatch> = batches
                .iter()
                .enumerate()
                .filter(|(i, _)| i % 3 == part)
                .map(|(_, b)| b.clone())
                .collect();
            let (out, agg) = run_source(partial.clone(), mine, PointOrder::Unordered).unwrap();
            let schema = agg.output_schema(None).unwrap();
            for batch in out {
                assert_eq!(*batch.schema, schema);
                let res = match column(&batch, "resolution") {
                    ColumnArray::UInt8 { values, .. } => values.clone(),
                    other => panic!("{other:?}"),
                };
                let cells = u64s(&batch, "h3_index");
                let ColumnArray::Binary { values: states, .. } = column(&batch, "partial_state")
                else {
                    panic!("no partial_state");
                };
                for i in 0..batch.num_rows {
                    let acc: ContinuousAccumulator =
                        decode_partial_state(&states[i], usize::MAX).unwrap();
                    match merged.entry((res[i], cells[i])) {
                        std::collections::btree_map::Entry::Occupied(mut e) => {
                            e.get_mut().merge(&acc)
                        }
                        std::collections::btree_map::Entry::Vacant(e) => {
                            e.insert(acc);
                        }
                    }
                }
            }
        }
        let expected = cell_stats(&single);
        assert_eq!(merged.len(), expected.len());
        for (key, acc) in &merged {
            let (count, sum) = expected[key];
            assert_eq!(acc.count, count);
            assert!((acc.sum - sum).abs() <= 1e-9 * sum.abs().max(1.0));
        }

        // min_count belongs to the merge, and partials must keep their merge keys.
        partial.min_count = Some(2.0);
        assert!(PointAggregator::new(partial.clone()).is_err());
        partial.min_count = None;
        let agg = PointAggregator::new(partial).unwrap();
        assert!(agg.output_schema(Some(&[2, 3])).is_err());
    }

    #[test]
    fn partial_output_splits_batches_by_state_bytes() {
        let mut config = PointsConfig::new(GridKind::H3, vec![5, 8]);
        config.partial = true;
        let batches = sorted_batches(6_000, 1_000, false);
        let collect = |budget: usize| -> Result<Vec<RecordBatch>> {
            let mut agg = PointAggregator::new(config.clone())?;
            agg.partial_batch_bytes = budget;
            let mut source =
                PointBatches::new(batches.clone().into_iter().map(Ok), PointOrder::Unordered);
            let mut out = Vec::new();
            agg.run(&mut source, None, |batch| {
                out.push(batch);
                Ok(())
            })?;
            Ok(out)
        };
        let whole = collect(PARTIAL_BATCH_BYTES).unwrap();
        assert_eq!(whole.len(), 1);
        let states = |batches: &[RecordBatch]| -> Vec<Vec<u8>> {
            batches
                .iter()
                .flat_map(|b| match column(b, "partial_state") {
                    ColumnArray::Binary { values, .. } => values.clone(),
                    other => panic!("{other:?}"),
                })
                .collect()
        };
        let all = states(&whole);
        let largest = all.iter().map(Vec::len).max().unwrap();
        let budget = largest * 10;
        let split = collect(budget).unwrap();
        assert!(split.len() > 1);
        for batch in &split {
            assert!(
                states(std::slice::from_ref(batch))
                    .iter()
                    .map(Vec::len)
                    .sum::<usize>()
                    <= budget
            );
        }
        // Same rows, same order.
        assert_eq!(states(&split), all);
        let cells = |batches: &[RecordBatch]| -> Vec<u64> {
            batches.iter().flat_map(|b| u64s(b, "h3_index")).collect()
        };
        assert_eq!(cells(&split), cells(&whole));
        // A state over the budget is an error, and finish will not split.
        assert!(collect(largest - 1).is_err());
        let mut agg = PointAggregator::new(config.clone()).unwrap();
        agg.partial_batch_bytes = budget;
        for batch in &batches {
            agg.push_batch(batch).unwrap();
        }
        assert!(agg.finish(None).is_err());
    }

    #[test]
    fn rejects_too_small_a_budget() {
        let mut config = PointsConfig::new(GridKind::H3, vec![5, 9]);
        config.aggregation_budget_bytes = 64 * 1024;
        let err = PointAggregator::new(config).err().unwrap().to_string();
        assert!(err.contains("aggregation_budget_bytes"), "{err}");
    }

    #[test]
    fn rejects_bad_configs() {
        assert!(PointAggregator::new(PointsConfig::new(GridKind::H3, vec![])).is_err());
        assert!(PointAggregator::new(PointsConfig::new(GridKind::H3, vec![16])).is_err());
        let mut categorical = PointsConfig::new(GridKind::H3, vec![5]);
        categorical.kind = PointKind::Categorical;
        let mut agg = PointAggregator::new(categorical).unwrap();
        assert!(agg.push(pts(&[0.0], &[0.0], None, None)).is_err());
    }

    #[test]
    fn regression_fixes_for_partial_projection_underflow_accuracy_and_empty_batches() {
        // 1. finish() and run() validate partial projection upfront.
        let mut partial = PointsConfig::new(GridKind::H3, vec![5]);
        partial.partial = true;
        let agg_finish = PointAggregator::new(partial.clone()).unwrap();
        assert!(agg_finish.finish(Some(&[2, 3])).is_err());
        let mut agg_run = PointAggregator::new(partial).unwrap();
        let mut src = PointBatches::new(std::iter::empty(), PointOrder::Unordered);
        assert!(agg_run.next_output(&mut src, Some(&[2, 3])).is_err());

        // 2. Subnormal weight underflowing to 0.0 after accuracy split (`1e-323 / 32.0 == 0.0`)
        // is skipped without emitting a 0-count cell.
        let mut agg = PointAggregator::new(PointsConfig::new(GridKind::H3, vec![10])).unwrap();
        agg.push(Points {
            lons: &[-122.4],
            lats: &[37.7],
            weights: Some(&[1e-323]),
            accuracy: Some(&[5000.0]),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(agg.points(), 0);
        assert_eq!(agg.skipped(), 1);
        let batch = agg.finish(None).unwrap();
        assert_eq!(batch.num_rows, 0);

        // 3. `min_count` suppresses empty mid-stream batches under north-to-south eviction.
        let mut min_cfg = PointsConfig::new(GridKind::H3, vec![8]);
        min_cfg.min_count = Some(100_000.0);
        let batches = sorted_batches(EMIT_ROWS + 500, 1000, false);
        let mut agg_min = PointAggregator::new(min_cfg).unwrap();
        let mut src_min = PointBatches::new(batches.into_iter().map(Ok), PointOrder::NorthToSouth);
        let mut emitted = Vec::new();
        agg_min
            .run(&mut src_min, None, |b| {
                emitted.push(b);
                Ok(())
            })
            .unwrap();
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0].num_rows, 0);

        // 4. Failing push_batch with nulls does not inflate skipped count.
        let cat_cfg = PointsConfig {
            kind: PointKind::Categorical,
            ..PointsConfig::new(GridKind::H3, vec![5])
        };
        let mut cat_agg = PointAggregator::new(cat_cfg).unwrap();
        let bad_batch = RecordBatch::try_new(
            input_schema(false, false, false),
            vec![
                ColumnArray::Float64 {
                    values: vec![0.0, 0.0],
                    validity: Some(vec![true, false]),
                },
                ColumnArray::Float64 {
                    values: vec![0.0, 0.0],
                    validity: Some(vec![true, false]),
                },
            ],
        )
        .unwrap();
        assert!(cat_agg.push_batch(&bad_batch).is_err());
        assert_eq!(cat_agg.skipped(), 0);

        // 5. `+inf` accuracy with `max_accuracy` falls back to point coordinate like `NaN`, and
        // huge finite Gaussian radius does not overflow `d * radius` to `inf`.
        let mut spread_cfg = PointsConfig::new(GridKind::H3, vec![5]);
        spread_cfg.max_accuracy = Some(1000.0);
        let shares_inf =
            point_shares(&spread_cfg, &[-122.4], &[37.7], Some(&[f64::INFINITY])).unwrap();
        assert_eq!(shares_inf.fraction, vec![1.0]);

        let mut gauss_cfg = PointsConfig::new(GridKind::H3, vec![3]);
        gauss_cfg.accuracy.model = AccuracyModel::Gaussian;
        let shares_huge = point_shares(&gauss_cfg, &[-122.4], &[37.7], Some(&[1e308])).unwrap();
        let sum_huge: f64 = shares_huge.fraction.iter().sum();
        assert!((sum_huge - 1.0).abs() < 1e-12, "sum={sum_huge}");
    }
}
