//! Columnar output and merging for partitioned scans
//! ([`MultiResolutionConfig::partition`], see
//! [`partition`](crate::aggregator::multi_horizon::partition)).
//!
//! A partitioned scan's batches have the normal output schema plus a nullable
//! [`PARTIAL_STATE_COLUMN`] (`Binary`):
//!
//! - rows where it is null are final (interior) cells, already filtered;
//! - rows where it is set are this partition's share of a boundary cell. Their statistics
//!   columns describe only that share, and they are not filtered.
//!
//! Collect the partial rows of every partition (grouped by `h3_index`, in any order) and
//! pass their `resolution`, `h3_index` and `partial_state` columns to
//! [`merge_partial_batches_for`] (or [`merge_partial_batches`]) for the final rows of
//! those cells.
//!
//! Ground-area center scans ([`GroundAreaBatchReader`](super::ground_area::GroundAreaBatchReader))
//! produce the same layout over [`ground_area_schema_with_quantiles`] (merge them with
//! [`PartialScanKind::GroundArea`]) or, categorical, over
//! [`categorical_ground_area_schema`] (merge with [`PartialScanKind::GroundAreaCategorical`]).

use std::borrow::Borrow;
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;

use crate::aggregator::multi_horizon::area_categorical::{
    GroundAreaCategoricalKernel, GroundAreaCategoricalRecord,
};
use crate::aggregator::multi_horizon::area_continuous::{GroundAreaKernel, GroundAreaRecord};
use crate::aggregator::multi_horizon::partition::BoundaryClassifier;
use crate::aggregator::multi_horizon::{
    encode_partial_state, MultiCategoricalHorizonStreamer, MultiCategoricalRecord,
    MultiContinuousRecord, MultiResolutionConfig, MultiScanHorizonStreamer, QuantileTarget,
};
use crate::aggregator::output_policy::{NodataPolicy, OutputPolicy};
use crate::error::{DggsStreamError, Result};
use crate::grid::GridKind;
use crate::raster::mosaic::MosaicReader;
use crate::transfer::{Filters, OverlayPartial, TransferAccumulator, TransferMode, TransferStream};

use super::ground_area::{
    categorical_ground_area_columns, categorical_ground_area_schema, ground_area_columns,
    ground_area_schema_with_quantiles,
};
use super::{
    quantiles_projected, ArrowDataType, ColumnArray, ColumnField, ColumnSchema, RecordBatch,
};

/// Name of the column holding a boundary cell's encoded partial state (null for final rows).
pub const PARTIAL_STATE_COLUMN: &str = "partial_state";

/// `schema` with the nullable [`PARTIAL_STATE_COLUMN`] appended.
pub fn with_partial_state_field(schema: &ColumnSchema) -> ColumnSchema {
    let mut fields = schema.fields.clone();
    fields.push(ColumnField::new(
        PARTIAL_STATE_COLUMN,
        ArrowDataType::Binary,
        true,
    ));
    ColumnSchema::new(fields)
}

/// Output schema of a partitioned scan: the scan's full base schema projected by
/// `projection`, plus [`PARTIAL_STATE_COLUMN`]. Fails when the projection drops a column
/// that partial rows are merged by (`h3_index`, `resolution`).
pub fn partitioned_output_schema(
    full: ColumnSchema,
    projection: Option<&[usize]>,
) -> Result<ColumnSchema> {
    let index_col = full
        .fields
        .first()
        .map(|f| f.name.as_str())
        .unwrap_or("h3_index");
    let schema = match projection {
        Some(indices) => full.project(indices)?,
        None => full.clone(),
    };
    for key in [index_col, "resolution"] {
        if schema.index_of(key).is_none() {
            return Err(DggsStreamError::InvalidParameter(format!(
                "partitioned scans must output the '{key}' column: partial rows are merged by \
                 resolution and {index_col}"
            )));
        }
    }
    Ok(with_partial_state_field(&schema))
}

enum Streamer {
    Overlay {
        streamer: TransferStream<OverlayPartial>,
        grid: GridKind,
        policy: OutputPolicy,
        minimum: f64,
        quantiles: Vec<QuantileTarget>,
        classifier: Option<Box<BoundaryClassifier>>,
        filters: Filters,
        counts: (u64, u64),
    },
    Continuous {
        streamer: MultiScanHorizonStreamer,
        quantiles: Vec<QuantileTarget>,
    },
    Categorical(MultiCategoricalHorizonStreamer),
}

/// Streaming reader of a partitioned scan: final rows and partial rows, see the
/// [module documentation](self). Categorical output uses the wide format.
pub struct PartitionedBatchReader {
    streamer: Streamer,
    projection: Option<Vec<usize>>,
    schema: Arc<ColumnSchema>,
    batch_size: usize,
    pending: VecDeque<RecordBatch>,
    finished: bool,
}

impl PartitionedBatchReader {
    /// Open a continuous partitioned scan of the mosaic `paths` (`config.partition` names
    /// the partition; without one, the whole mosaic is a single partition and every row is
    /// final).
    pub fn open_continuous(
        paths: &[PathBuf],
        config: &MultiResolutionConfig,
        projection: Option<Vec<usize>>,
        batch_size: usize,
    ) -> Result<Self> {
        let full = ColumnSchema::continuous_for(config.grid, &config.quantiles)
            .with_output_policy(&config.output_policy());
        let schema = partitioned_output_schema(full, projection.as_deref())?;
        // Sketches are only built when a quantile column is output, exactly as the
        // unpartitioned reader does, so merged results match it.
        let mut config = config.clone();
        if !quantiles_projected(projection.as_deref(), config.quantiles.len()) {
            config.quantiles.clear();
        }
        let mosaic = open_mosaic(paths, &config)?;
        if config.transfer.is_auto() {
            config.transfer = config.transfer.resolve_for_mosaic(&mosaic, &config, false);
        }
        if let Some(partition) = config
            .partition
            .as_ref()
            .filter(|_| config.transfer == TransferMode::OVERLAY)
        {
            // On WGS84 tiles the linear pixel-space clipping polygon stays inside
            // the classifier's padded geographic envelope. Projected chords need
            // a separate containment proof.
            let classifier = (config.grid == GridKind::H3
                && mosaic.tiles.iter().all(|tile| {
                    matches!(
                        tile.crs_transformer,
                        crate::crs::transformer::CrsTransformer::Wgs84Identity
                    )
                }))
            .then(|| {
                Box::new(BoundaryClassifier::with_grid(
                    &mosaic,
                    partition,
                    config.grid,
                ))
            });
            let filters = overlay_filters(&config);
            let streamer = TransferStream::partitioned_overlay(mosaic, &config)?;
            return Ok(Self::new(
                Streamer::Overlay {
                    streamer,
                    grid: config.grid,
                    policy: config.output_policy(),
                    minimum: config.valid_coverage_threshold.unwrap_or(0.0),
                    quantiles: config.quantiles,
                    classifier,
                    filters,
                    counts: (0, 0),
                },
                projection,
                schema,
                batch_size,
            ));
        }
        let streamer = MultiScanHorizonStreamer::new_mosaic(mosaic, &config)?;
        Ok(Self::new(
            Streamer::Continuous {
                streamer,
                quantiles: config.quantiles,
            },
            projection,
            schema,
            batch_size,
        ))
    }

    /// Open a categorical (wide format) partitioned scan; see [`Self::open_continuous`].
    pub fn open_categorical(
        paths: &[PathBuf],
        config: &MultiResolutionConfig,
        projection: Option<Vec<usize>>,
        batch_size: usize,
    ) -> Result<Self> {
        let schema = partitioned_output_schema(
            ColumnSchema::categorical_wide_for(config.grid)
                .with_output_policy(&config.output_policy()),
            projection.as_deref(),
        )?;
        let streamer =
            MultiCategoricalHorizonStreamer::new_mosaic(open_mosaic(paths, config)?, config)?;
        Ok(Self::new(
            Streamer::Categorical(streamer),
            projection,
            schema,
            batch_size,
        ))
    }

    fn new(
        streamer: Streamer,
        projection: Option<Vec<usize>>,
        schema: ColumnSchema,
        batch_size: usize,
    ) -> Self {
        Self {
            streamer,
            projection,
            schema: Arc::new(schema),
            batch_size: batch_size.max(1),
            pending: VecDeque::new(),
            finished: false,
        }
    }

    /// Output schema: the projected columns plus [`PARTIAL_STATE_COLUMN`].
    pub fn schema(&self) -> Arc<ColumnSchema> {
        Arc::clone(&self.schema)
    }

    /// Valid sample points dropped by failed coordinate transforms so far.
    pub fn transform_failures(&self) -> u64 {
        match &self.streamer {
            Streamer::Overlay { streamer, .. } => streamer.transform_failures(),
            Streamer::Continuous { streamer, .. } => streamer.transform_failures(),
            Streamer::Categorical(streamer) => streamer.transform_failures(),
        }
    }

    /// `(interior, boundary)` cells so far; `None` for a scan without a partition.
    pub fn partition_cell_counts(&self) -> Option<(u64, u64)> {
        match &self.streamer {
            Streamer::Overlay { counts, .. } => Some(*counts),
            Streamer::Continuous { streamer, .. } => streamer.partition_cell_counts(),
            Streamer::Categorical(streamer) => streamer.partition_cell_counts(),
        }
    }

    /// Drain up to one batch of records and partials, queueing their batches.
    fn fill(&mut self) -> Result<()> {
        let projection = self.projection.as_deref();
        let schema = Arc::clone(&self.schema);
        let (finals, partials) = match &mut self.streamer {
            Streamer::Overlay {
                streamer,
                grid,
                policy,
                minimum,
                quantiles,
                classifier,
                filters,
                counts,
            } => {
                let mut records = Vec::new();
                let mut states = Vec::new();
                let mut validity = Vec::new();
                let n =
                    streamer.drain_into(self.batch_size, |_, resolution, cell_id, partial| {
                        let interior = classifier.as_mut().is_some_and(|c| c.is_interior(cell_id));
                        if interior {
                            counts.0 += 1;
                            if !keep_overlay(&partial, *minimum, policy.nodata, filters) {
                                return;
                            }
                            states.push(Vec::new());
                        } else {
                            counts.1 += 1;
                            states.push(partial.encode(*minimum));
                        }
                        validity.push(!interior);
                        records.push(MultiContinuousRecord {
                            resolution,
                            cell_id,
                            accumulator: partial.stats,
                        });
                    })?;
                self.finished = n == 0;
                if !records.is_empty() {
                    let batch = streamer.run_serialize(|parallel| {
                        RecordBatch::from_continuous_records_with_parallel(
                            *grid, policy, &records, quantiles, projection, parallel,
                        )
                    })?;
                    let states = ColumnArray::Binary {
                        values: states,
                        validity: Some(validity),
                    };
                    self.pending
                        .push_back(append_column(batch, states, &schema)?);
                }
                return Ok(());
            }
            Streamer::Continuous {
                streamer,
                quantiles,
            } => {
                let (mut records, mut partials, mut states) = (Vec::new(), Vec::new(), Vec::new());
                let n = streamer.drain_partitioned_into(
                    self.batch_size,
                    |_, r| records.push(r),
                    |p| {
                        states.push(encode_partial_state(&p.accumulator));
                        partials.push(MultiContinuousRecord {
                            resolution: p.resolution,
                            cell_id: p.cell_id,
                            accumulator: p.accumulator,
                        });
                    },
                )?;
                if n == 0 {
                    self.finished = true;
                    return Ok(());
                }
                let grid = streamer.grid();
                let policy = streamer.output_policy();
                let finals = (!records.is_empty())
                    .then(|| {
                        streamer.run_serialize(|parallel| {
                            RecordBatch::from_continuous_records_with_parallel(
                                grid, &policy, &records, quantiles, projection, parallel,
                            )
                        })
                    })
                    .transpose()?;
                let partials = (!partials.is_empty())
                    .then(|| {
                        streamer
                            .run_serialize(|parallel| {
                                RecordBatch::from_continuous_records_with_parallel(
                                    grid, &policy, &partials, quantiles, projection, parallel,
                                )
                            })
                            .map(|b| (b, states))
                    })
                    .transpose()?;
                (finals, partials)
            }
            Streamer::Categorical(streamer) => {
                let (mut records, mut partials, mut states) = (Vec::new(), Vec::new(), Vec::new());
                let n = streamer.drain_partitioned_into(
                    self.batch_size,
                    |_, r| records.push(r),
                    |p| {
                        states.push(encode_partial_state(&p.accumulator));
                        partials.push(MultiCategoricalRecord {
                            resolution: p.resolution,
                            cell_id: p.cell_id,
                            accumulator: p.accumulator,
                        });
                    },
                )?;
                if n == 0 {
                    self.finished = true;
                    return Ok(());
                }
                let grid = streamer.grid();
                let policy = streamer.output_policy();
                let finals = (!records.is_empty())
                    .then(|| {
                        streamer.run_serialize(|parallel| {
                            RecordBatch::from_categorical_wide_records_hist_parallel(
                                grid, &policy, None, &records, projection, parallel,
                            )
                        })
                    })
                    .transpose()?;
                let partials = (!partials.is_empty())
                    .then(|| {
                        streamer
                            .run_serialize(|parallel| {
                                RecordBatch::from_categorical_wide_records_hist_parallel(
                                    grid, &policy, None, &partials, projection, parallel,
                                )
                            })
                            .map(|b| (b, states))
                    })
                    .transpose()?;
                (finals, partials)
            }
        };
        if let Some(batch) = finals {
            let nulls = ColumnArray::Binary {
                values: vec![Vec::new(); batch.num_rows],
                validity: Some(vec![false; batch.num_rows]),
            };
            self.pending
                .push_back(append_column(batch, nulls, &schema)?);
        }
        if let Some((batch, states)) = partials {
            let states = ColumnArray::Binary {
                values: states,
                validity: None,
            };
            self.pending
                .push_back(append_column(batch, states, &schema)?);
        }
        Ok(())
    }
}

fn open_mosaic(paths: &[PathBuf], config: &MultiResolutionConfig) -> Result<Arc<MosaicReader>> {
    Ok(Arc::new(MosaicReader::open(
        paths,
        config.bbox,
        config.custom_crs.as_deref(),
        config.overlap_rule,
    )?))
}

fn append_column(
    batch: RecordBatch,
    column: ColumnArray,
    schema: &Arc<ColumnSchema>,
) -> Result<RecordBatch> {
    let mut columns = batch.columns;
    columns.push(column);
    RecordBatch::try_new(Arc::clone(schema), columns)
}

impl Iterator for PartitionedBatchReader {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(batch) = self.pending.pop_front() {
                return Some(Ok(batch));
            }
            if self.finished {
                return None;
            }
            if let Err(e) = self.fill() {
                self.finished = true;
                return Some(Err(e));
            }
        }
    }
}

/// Typed key columns of a batch of partial rows.
struct PartialColumns<'a> {
    resolution: &'a [u8],
    h3_index: &'a [u64],
    states: &'a [Vec<u8>],
    validity: Option<&'a [bool]>,
}

fn partial_columns(batch: &RecordBatch) -> Result<PartialColumns<'_>> {
    let missing = |name: &str| {
        DggsStreamError::InvalidParameter(format!(
            "partial rows need a '{name}' column (resolution: UInt8, h3_index: UInt64, {PARTIAL_STATE_COLUMN}: Binary)"
        ))
    };
    let resolution = match batch.column_by_name("resolution") {
        Some(ColumnArray::UInt8 {
            values,
            validity: None,
        }) => values.as_slice(),
        Some(ColumnArray::UInt8 {
            values,
            validity: Some(v),
        }) if v.iter().all(|&b| b) => values.as_slice(),
        _ => return Err(missing("resolution")),
    };
    let h3 = match GridKind::ALL
        .into_iter()
        .find_map(|grid| batch.column_by_name(grid.index_column_name()))
    {
        Some(ColumnArray::UInt64 {
            values,
            validity: None,
        }) => values.as_slice(),
        Some(ColumnArray::UInt64 {
            values,
            validity: Some(v),
        }) if v.iter().all(|&b| b) => values.as_slice(),
        _ => return Err(missing("h3_index")),
    };
    let (states, validity) = match batch.column_by_name(PARTIAL_STATE_COLUMN) {
        Some(ColumnArray::Binary { values, validity }) => (values.as_slice(), validity.as_deref()),
        _ => return Err(missing(PARTIAL_STATE_COLUMN)),
    };
    Ok(PartialColumns {
        resolution,
        h3_index: h3,
        states,
        validity,
    })
}

/// The kind of scan that produced partial rows, which selects how
/// [`merge_partial_batches_for`] decodes their states and which base schema its
/// `projection` and output refer to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartialScanKind {
    /// [`PartitionedBatchReader::open_continuous`], including weighted overlay; base schema
    /// [`ColumnSchema::continuous_for`].
    Continuous,
    /// [`PartitionedBatchReader::open_categorical`]; base schema
    /// [`ColumnSchema::categorical_wide_for`].
    Categorical,
    /// A partitioned ground-area center scan
    /// ([`GroundAreaBatchReader`](super::ground_area::GroundAreaBatchReader)); base schema
    /// [`ground_area_schema_with_quantiles`]`(grid, &config.quantiles)`, whose index 7 is
    /// WKB.
    GroundArea,
    /// A partitioned categorical ground-area center scan
    /// ([`GroundAreaBatchReader::open_categorical`](super::ground_area::GroundAreaBatchReader::open_categorical));
    /// base schema [`categorical_ground_area_schema`]`(grid, true)`, whose index 10 is WKB.
    GroundAreaCategorical,
}

impl PartialScanKind {
    /// The kind of scan that wrote an encoded partial state, from its header. Weighted
    /// overlay partials are continuous.
    pub fn of_state(bytes: &[u8]) -> Result<Self> {
        use crate::aggregator::accumulator::ContinuousAccumulator;
        use crate::aggregator::area_accumulator::AreaAccumulator;
        use crate::aggregator::categorical::CategoricalAccumulator;
        use crate::aggregator::multi_horizon::{partial_state_kind, PartialState};
        if OverlayPartial::is_encoded(bytes) {
            return Ok(Self::Continuous);
        }
        match partial_state_kind(bytes)? {
            ContinuousAccumulator::KIND => Ok(Self::Continuous),
            CategoricalAccumulator::KIND => Ok(Self::Categorical),
            AreaAccumulator::KIND => Ok(Self::GroundArea),
            crate::aggregator::area_categorical::CategoricalAreaAccumulator::KIND => {
                Ok(Self::GroundAreaCategorical)
            }
            kind => Err(DggsStreamError::InvalidParameter(format!(
                "invalid partial state: unknown state kind {kind}"
            ))),
        }
    }

    /// The kind of every non-null state in the [`PARTIAL_STATE_COLUMN`] of `batches`, or
    /// `None` when there is none. States of different kinds are refused: they cannot be
    /// merged together.
    pub fn of_batches(batches: &[RecordBatch]) -> Result<Option<Self>> {
        let mut found = None;
        for batch in batches {
            let Some(ColumnArray::Binary { values, validity }) =
                batch.column_by_name(PARTIAL_STATE_COLUMN)
            else {
                continue;
            };
            for (i, state) in values.iter().enumerate() {
                if validity.as_ref().is_some_and(|v| !v[i]) {
                    continue;
                }
                let kind = Self::of_state(state)?;
                match found {
                    None => found = Some(kind),
                    Some(seen) if seen != kind => {
                        return Err(DggsStreamError::InvalidParameter(format!(
                            "partial states of different scan kinds ({seen:?} and {kind:?}) \
                             cannot be merged together"
                        )));
                    }
                    Some(_) => {}
                }
            }
        }
        Ok(found)
    }
}

/// Merge the partial rows of all partitions of a scan into final rows.
///
/// Equivalent to [`merge_partial_batches_for`] with [`PartialScanKind::Categorical`] when
/// `categorical` is set and [`PartialScanKind::Continuous`] otherwise.
pub fn merge_partial_batches(
    batches: &[RecordBatch],
    categorical: bool,
    config: &MultiResolutionConfig,
    projection: Option<&[usize]>,
    batch_size: usize,
) -> Result<(Arc<ColumnSchema>, Vec<RecordBatch>)> {
    let kind = if categorical {
        PartialScanKind::Categorical
    } else {
        PartialScanKind::Continuous
    };
    merge_partial_batches_for(kind, batches, config, projection, batch_size)
}

/// Merge the partial rows of all partitions of a scan of `kind` into final rows.
///
/// `batches` hold `resolution` (UInt8), `h3_index` (UInt64) and [`PARTIAL_STATE_COLUMN`]
/// (Binary, never null) columns; other columns are ignored. Every partial row of a cell
/// must be in `batches`. `config` must match the scan's (for its filters and, for
/// continuous scans, its quantiles), and `projection` selects the output columns of the
/// kind's base schema, like the scan's own projection. Returns the output schema (also
/// for empty input) and batches of up to `batch_size` rows, sorted by
/// `(resolution, h3_index)`.
///
/// States of another kind of scan are rejected. A ground-area merge fails, as a single
/// scan would, when a merged cell's statistics overflow `f64`.
pub fn merge_partial_batches_for(
    kind: PartialScanKind,
    batches: &[RecordBatch],
    config: &MultiResolutionConfig,
    projection: Option<&[usize]>,
    batch_size: usize,
) -> Result<(Arc<ColumnSchema>, Vec<RecordBatch>)> {
    merge_partial_stream(kind, batches.iter().map(Ok), config, projection, batch_size)
}

/// Merge a fallible batch stream, retaining accumulators only for distinct cells.
/// Callers can bound that set by sending complete groups of cell keys together.
pub fn merge_partial_stream<B: Borrow<RecordBatch>>(
    kind: PartialScanKind,
    batches: impl Iterator<Item = Result<B>>,
    config: &MultiResolutionConfig,
    projection: Option<&[usize]>,
    batch_size: usize,
) -> Result<(Arc<ColumnSchema>, Vec<RecordBatch>)> {
    let mut batches = batches.filter(|b| !matches!(b, Ok(batch) if batch.borrow().num_rows == 0));
    let limit = config.aggregation_budget_bytes;
    let batch_size = batch_size.max(1);
    let null_state = || {
        DggsStreamError::InvalidParameter(format!(
            "null {PARTIAL_STATE_COLUMN}: pass only partial rows; rows without a state are already final"
        ))
    };
    macro_rules! merge_all {
        ($merger:expr, $input:expr) => {{
            let mut merger = $merger;
            for batch in $input {
                let batch = batch?;
                let batch = batch.borrow();
                let cols = partial_columns(batch)?;
                for i in 0..batch.num_rows {
                    if cols.validity.is_some_and(|v| !v[i]) {
                        return Err(null_state());
                    }
                    merger.push_encoded(
                        cols.resolution[i],
                        cols.h3_index[i],
                        &cols.states[i],
                        limit,
                    )?;
                }
            }
            merger.finish()?
        }};
    }
    let (schema, out) = if kind == PartialScanKind::GroundAreaCategorical {
        let full = categorical_ground_area_schema(config.grid, true);
        let projection: Vec<usize> = match projection {
            Some(p) => p.to_vec(),
            None => (0..full.fields.len()).collect(),
        };
        let schema = Arc::new(full.project(&projection)?);
        let records: Vec<GroundAreaCategoricalRecord> =
            merge_all!(GroundAreaCategoricalKernel::partial_merger(config), batches);
        let policy = config.output_policy();
        let out = records
            .chunks(batch_size)
            .map(|chunk| RecordBatch {
                schema: Arc::clone(&schema),
                columns: categorical_ground_area_columns(config.grid, &policy, &projection, chunk),
                num_rows: chunk.len(),
            })
            .collect();
        (schema, out)
    } else if kind == PartialScanKind::GroundArea {
        let full = ground_area_schema_with_quantiles(config.grid, &config.quantiles);
        let projection: Vec<usize> = match projection {
            Some(p) => p.to_vec(),
            None => (0..full.fields.len()).collect(),
        };
        let schema = Arc::new(full.project(&projection)?);
        let records: Vec<GroundAreaRecord> =
            merge_all!(GroundAreaKernel::partial_merger(config), batches);
        let policy = config.output_policy();
        let out = records
            .chunks(batch_size)
            // Built directly so that an empty projection still carries row counts.
            .map(|chunk| RecordBatch {
                schema: Arc::clone(&schema),
                columns: ground_area_columns(
                    config.grid,
                    &policy,
                    &config.quantiles,
                    &projection,
                    chunk,
                ),
                num_rows: chunk.len(),
            })
            .collect();
        (schema, out)
    } else if kind == PartialScanKind::Categorical {
        let full = ColumnSchema::categorical_wide_for(config.grid)
            .with_output_policy(&config.output_policy());
        let schema = Arc::new(match projection {
            Some(p) => full.project(p)?,
            None => full,
        });
        let records = merge_all!(
            MultiCategoricalHorizonStreamer::partial_merger(config),
            batches
        );
        let out = records
            .chunks(batch_size)
            .map(|chunk| {
                RecordBatch::from_categorical_wide_records_with(
                    config.grid,
                    &config.output_policy(),
                    chunk,
                    projection,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        (schema, out)
    } else {
        let full = ColumnSchema::continuous_for(config.grid, &config.quantiles)
            .with_output_policy(&config.output_policy());
        let schema = Arc::new(match projection {
            Some(p) => full.project(p)?,
            None => full,
        });
        let mut config = config.clone();
        if !quantiles_projected(projection, config.quantiles.len()) {
            config.quantiles.clear();
        }
        let first_batch = batches.next().transpose()?;
        let overlay = first_batch
            .as_ref()
            .map(|batch| partial_columns(batch.borrow()))
            .transpose()?
            .is_some_and(|cols| OverlayPartial::is_encoded(&cols.states[0]));
        let batches = first_batch.into_iter().map(Ok).chain(batches);
        let records = if overlay {
            merge_overlay(batches, &config)?
        } else {
            merge_all!(MultiScanHorizonStreamer::partial_merger(&config), batches)
        };
        let out = records
            .chunks(batch_size)
            .map(|chunk| {
                RecordBatch::from_continuous_records_with(
                    config.grid,
                    &config.output_policy(),
                    chunk,
                    &config.quantiles,
                    projection,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        (schema, out)
    };
    Ok((schema, out))
}

/// Schema emitted by [`compact_partial_stream`] and [`compact_partial_batches_for`]:
/// `(resolution: UInt8, <grid>_index: UInt64, partial_state: Binary)`, all non-null.
pub fn partial_state_schema(grid: GridKind) -> ColumnSchema {
    ColumnSchema::new(vec![
        ColumnField::new("resolution", ArrowDataType::UInt8, false),
        ColumnField::new(grid.index_column_name(), ArrowDataType::UInt64, false),
        ColumnField::new(PARTIAL_STATE_COLUMN, ArrowDataType::Binary, false),
    ])
}

/// Merge partial rows of `kind` into compacted partial rows without finalizing statistics.
///
/// Equivalent to [`compact_partial_stream`] over a slice of batches.
pub fn compact_partial_batches_for(
    kind: PartialScanKind,
    batches: &[RecordBatch],
    config: &MultiResolutionConfig,
    batch_size: usize,
) -> Result<(Arc<ColumnSchema>, Vec<RecordBatch>)> {
    compact_partial_stream(kind, batches.iter().map(Ok), config, batch_size)
}

/// Merge a fallible stream of partial rows into compacted `(resolution, <grid>_index,
/// partial_state)` batches, sorted by `(resolution, <grid>_index)` with one row per distinct
/// cell.
///
/// Post-merge threshold filters (`min_count`, `min_mean`, `max_mean`, `min_majority_fraction`)
/// are rejected because dropping below-threshold cells during an intermediate merge would
/// corrupt subsequent merges. Any quantile sketches or overlay coverage thresholds in the
/// input partial states are preserved in the re-encoded states.
pub fn compact_partial_stream<B: Borrow<RecordBatch>>(
    kind: PartialScanKind,
    batches: impl Iterator<Item = Result<B>>,
    config: &MultiResolutionConfig,
    batch_size: usize,
) -> Result<(Arc<ColumnSchema>, Vec<RecordBatch>)> {
    if config.min_count.is_some()
        || config.min_mean.is_some()
        || config.max_mean.is_some()
        || config.min_majority_fraction.is_some()
    {
        return Err(DggsStreamError::InvalidParameter(
            "partial merge cannot apply filters (min_count, min_mean, max_mean, \
             min_majority_fraction); apply them on the final merge"
                .into(),
        ));
    }
    let mut batches = batches.filter(|b| !matches!(b, Ok(batch) if batch.borrow().num_rows == 0));
    let limit = config.aggregation_budget_bytes;
    let batch_size = batch_size.max(1);
    let schema = Arc::new(partial_state_schema(config.grid));
    let null_state = || {
        DggsStreamError::InvalidParameter(format!(
            "null {PARTIAL_STATE_COLUMN}: pass only partial rows; rows without a state are already final"
        ))
    };
    macro_rules! compact_all {
        ($merger:expr, $input:expr) => {{
            let mut merger = $merger;
            for batch in $input {
                let batch = batch?;
                let batch = batch.borrow();
                let cols = partial_columns(batch)?;
                for i in 0..batch.num_rows {
                    if cols.validity.is_some_and(|v| !v[i]) {
                        return Err(null_state());
                    }
                    merger.push_encoded(
                        cols.resolution[i],
                        cols.h3_index[i],
                        &cols.states[i],
                        limit,
                    )?;
                }
            }
            merger.finish_partial(limit)?
        }};
    }
    let rows: Vec<(u8, u64, Vec<u8>)> = match kind {
        PartialScanKind::GroundAreaCategorical => {
            compact_all!(GroundAreaCategoricalKernel::partial_merger(config), batches)
        }
        PartialScanKind::GroundArea => {
            compact_all!(GroundAreaKernel::partial_merger(config), batches)
        }
        PartialScanKind::Categorical => {
            compact_all!(
                MultiCategoricalHorizonStreamer::partial_merger(config),
                batches
            )
        }
        PartialScanKind::Continuous => {
            let first_batch = batches.next().transpose()?;
            let overlay = first_batch
                .as_ref()
                .map(|batch| partial_columns(batch.borrow()))
                .transpose()?
                .is_some_and(|cols| OverlayPartial::is_encoded(&cols.states[0]));
            let batches = first_batch.into_iter().map(Ok).chain(batches);
            if overlay {
                compact_overlay(batches, config)?
            } else {
                compact_all!(MultiScanHorizonStreamer::partial_merger(config), batches)
            }
        }
    };
    let out = rows
        .chunks(batch_size)
        .map(|chunk| {
            let mut resolutions = Vec::with_capacity(chunk.len());
            let mut cell_ids = Vec::with_capacity(chunk.len());
            let mut states = Vec::with_capacity(chunk.len());
            for (res, id, state) in chunk {
                resolutions.push(*res);
                cell_ids.push(*id);
                states.push(state.clone());
            }
            RecordBatch {
                schema: Arc::clone(&schema),
                columns: vec![
                    ColumnArray::UInt8 {
                        values: resolutions,
                        validity: None,
                    },
                    ColumnArray::UInt64 {
                        values: cell_ids,
                        validity: None,
                    },
                    ColumnArray::Binary {
                        values: states,
                        validity: None,
                    },
                ],
                num_rows: chunk.len(),
            }
        })
        .collect();
    Ok((schema, out))
}

type OverlayCells = std::collections::BTreeMap<(u8, u64), OverlayPartial>;

fn accumulate_overlay<B: Borrow<RecordBatch>>(
    batches: impl Iterator<Item = Result<B>>,
    config: &MultiResolutionConfig,
) -> Result<(OverlayCells, f64)> {
    let mut cells = OverlayCells::new();
    let mut minimum = None;
    for batch in batches {
        let batch = batch?;
        let batch = batch.borrow();
        let cols = partial_columns(batch)?;
        for i in 0..batch.num_rows {
            if cols.validity.is_some_and(|v| !v[i]) {
                return Err(DggsStreamError::InvalidParameter(
                    "null partial_state in weighted overlay merge".into(),
                ));
            }
            let (partial, threshold) =
                OverlayPartial::decode(&cols.states[i], config.aggregation_budget_bytes)?;
            if minimum
                .replace(threshold)
                .is_some_and(|prev| prev != threshold)
            {
                return Err(DggsStreamError::InvalidParameter(
                    "weighted overlay partials have different valid coverage thresholds".into(),
                ));
            }
            let cell = cells
                .entry((cols.resolution[i], cols.h3_index[i]))
                .or_default();
            cell.covered += partial.covered;
            cell.stats.merge(&partial.stats);
        }
    }
    Ok((cells, minimum.unwrap_or(0.0)))
}

fn compact_overlay<B: Borrow<RecordBatch>>(
    batches: impl Iterator<Item = Result<B>>,
    config: &MultiResolutionConfig,
) -> Result<Vec<(u8, u64, Vec<u8>)>> {
    let (cells, minimum) = accumulate_overlay(batches, config)?;
    Ok(cells
        .into_iter()
        .map(|((resolution, cell_id), p)| (resolution, cell_id, p.encode(minimum)))
        .collect())
}

fn merge_overlay<B: Borrow<RecordBatch>>(
    batches: impl Iterator<Item = Result<B>>,
    config: &MultiResolutionConfig,
) -> Result<Vec<MultiContinuousRecord>> {
    let (cells, minimum) = accumulate_overlay(batches, config)?;
    let filters = overlay_filters(config);
    Ok(cells
        .into_iter()
        .filter(|(_, p)| keep_overlay(p, minimum, config.nodata_policy, &filters))
        .map(|((resolution, cell_id), p)| MultiContinuousRecord {
            resolution,
            cell_id,
            accumulator: p.stats,
        })
        .collect())
}

fn overlay_filters(config: &MultiResolutionConfig) -> Filters {
    Filters {
        min_count: config.min_count,
        min_mean: config.min_mean,
        max_mean: config.max_mean,
        ..Filters::default()
    }
}

fn keep_overlay(p: &OverlayPartial, minimum: f64, policy: NodataPolicy, filters: &Filters) -> bool {
    (p.stats.has_samples() || policy == NodataPolicy::Emit)
        && p.stats.count >= minimum * p.covered
        && p.stats.passes(filters)
}
