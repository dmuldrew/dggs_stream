//! Projected ground-area batches shared by SQL and CLI streams.
use super::partitioned::partitioned_output_schema;
use super::{
    optional_f64_column, ArrowDataType, ColumnArray, ColumnField, ColumnSchema, RecordBatch,
};
use crate::aggregator::area_categorical::CategoricalAreaAccumulator;
use crate::aggregator::multi_horizon::area_categorical::{
    scan_ground_area_categorical, GroundAreaCategoricalKernel, GroundAreaCategoricalRecord,
};
use crate::aggregator::multi_horizon::area_continuous::{
    scan_ground_area, GroundAreaKernel, GroundAreaRecord,
};
use crate::aggregator::multi_horizon::{
    encode_partial_state, MultiHorizonStreamer, MultiResolutionConfig, QuantilePlan, QuantileTarget,
};
use crate::aggregator::output_policy::OutputPolicy;
use crate::encoding::{cell_index_to_wkb, WKB_BUF_LEN};
use crate::error::{DggsStreamError, Result};
use crate::grid::GridKind;
use crate::raster::geotiff::GeoTiffStreamReader;
use crate::raster::mosaic::MosaicReader;
use crate::run_profile::{Counter, Phase, RunProfile};
use std::sync::Arc;

/// Cell identifiers and four physical-area statistics, optionally followed by WKB.
pub fn ground_area_schema(grid: GridKind, with_wkb: bool) -> ColumnSchema {
    let mut fields = vec![
        ColumnField::new(grid.index_column_name(), ArrowDataType::UInt64, false),
        ColumnField::new(grid.hex_column_name(), ArrowDataType::Utf8, false),
        ColumnField::new("resolution", ArrowDataType::UInt8, false),
        ColumnField::new("pixel_count", ArrowDataType::Float64, false),
        ColumnField::new("retained_area_m2", ArrowDataType::Float64, false),
        ColumnField::new("area_weighted_sum", ArrowDataType::Float64, false),
        ColumnField::new("area_weighted_mean", ArrowDataType::Float64, false),
    ];
    if with_wkb {
        fields.push(ColumnField::new("wkb", ArrowDataType::Binary, true));
    }
    ColumnSchema::new(fields)
}

/// Index of the first quantile column in [`ground_area_schema_with_quantiles`].
pub const GROUND_AREA_QUANTILE_OFFSET: usize = 8;

/// [`ground_area_schema`] with WKB (index 7), followed by one nullable, area-weighted
/// column per quantile target from index [`GROUND_AREA_QUANTILE_OFFSET`].
pub fn ground_area_schema_with_quantiles(
    grid: GridKind,
    quantiles: &[QuantileTarget],
) -> ColumnSchema {
    let mut fields = ground_area_schema(grid, true).fields;
    debug_assert_eq!(fields.len(), GROUND_AREA_QUANTILE_OFFSET);
    fields.extend(
        quantiles
            .iter()
            .map(|q| ColumnField::new(q.column_name(), ArrowDataType::Float64, true)),
    );
    ColumnSchema::new(fields)
}

/// Description of the ground-area columns among `columns`, for the metadata of files that
/// hold a scan's rows: the weighting and each area column's unit. `None` without a
/// `retained_area_m2` column, which every ground-area scan has.
///
/// ```json
/// {"weighting": "ground_area", "units": {"retained_area_m2": "m2", "area_weighted_sum": "value*m2"}}
/// ```
pub fn ground_area_metadata<'a>(
    columns: impl IntoIterator<Item = &'a str>,
) -> Option<serde_json::Value> {
    let mut units = serde_json::Map::new();
    for column in columns {
        let unit = match column {
            "retained_area_m2" | "majority_area_m2" | "class_areas_m2" => "m2",
            "area_weighted_sum" => "value*m2",
            _ => continue,
        };
        units.insert(column.into(), unit.into());
    }
    units
        .contains_key("retained_area_m2")
        .then(|| serde_json::json!({ "weighting": "ground_area", "units": units }))
}

/// Whether `projection` selects a quantile column of [`ground_area_schema_with_quantiles`].
fn projects_quantiles(projection: &[usize]) -> bool {
    projection.iter().any(|&c| c >= GROUND_AREA_QUANTILE_OFFSET)
}

/// Cell identifiers, pixel count, retained area and the majority and per-class areas of
/// a categorical ground-area scan, optionally followed by WKB. Class areas are in m²;
/// `majority_fraction` is the majority class's share of retained area, and
/// `class_areas_m2` maps every class to its area as a JSON object.
pub fn categorical_ground_area_schema(grid: GridKind, with_wkb: bool) -> ColumnSchema {
    let mut fields = vec![
        ColumnField::new(grid.index_column_name(), ArrowDataType::UInt64, false),
        ColumnField::new(grid.hex_column_name(), ArrowDataType::Utf8, false),
        ColumnField::new("resolution", ArrowDataType::UInt8, false),
        ColumnField::new("pixel_count", ArrowDataType::Float64, false),
        ColumnField::new("retained_area_m2", ArrowDataType::Float64, false),
        ColumnField::new("majority_class", ArrowDataType::Int64, false),
        ColumnField::new("majority_area_m2", ArrowDataType::Float64, false),
        ColumnField::new("majority_fraction", ArrowDataType::Float64, false),
        ColumnField::new("unique_classes", ArrowDataType::Int64, false),
        ColumnField::new("class_areas_m2", ArrowDataType::Utf8, false),
    ];
    if with_wkb {
        fields.push(ColumnField::new("wkb", ArrowDataType::Binary, true));
    }
    ColumnSchema::new(fields)
}

/// Completed cells of a ground-area scan, continuous or categorical.
pub(crate) enum GroundAreaRows {
    Continuous(Vec<GroundAreaRecord>),
    Categorical(Vec<GroundAreaCategoricalRecord>),
}

impl GroundAreaRows {
    fn len(&self) -> usize {
        match self {
            Self::Continuous(rows) => rows.len(),
            Self::Categorical(rows) => rows.len(),
        }
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Pixel count of the rows at `resolution`, for run profiles.
    fn pixels_at(&self, resolution: Option<u8>) -> f64 {
        match self {
            Self::Continuous(rows) => rows
                .iter()
                .filter(|r| Some(r.resolution) == resolution)
                .map(|r| r.accumulator.pixel_count())
                .sum(),
            Self::Categorical(rows) => rows
                .iter()
                .filter(|r| Some(r.resolution) == resolution)
                .map(|r| r.accumulator.pixel_count())
                .sum(),
        }
    }
}

enum GroundAreaScan {
    Center(Box<MultiHorizonStreamer<GroundAreaKernel>>),
    Overlay(Box<dyn Iterator<Item = Result<GroundAreaRecord>> + Send>),
    CategoricalCenter(Box<MultiHorizonStreamer<GroundAreaCategoricalKernel>>),
    CategoricalOverlay(Box<dyn Iterator<Item = Result<GroundAreaCategoricalRecord>> + Send>),
}

/// Drain up to `limit` rows of a partitioned center scan: completed records, then
/// boundary cells with their encoded partial states.
macro_rules! drain_partitioned {
    ($scan:expr, $limit:expr, $record:ident) => {{
        let (mut records, mut partials, mut states) = (Vec::new(), Vec::new(), Vec::new());
        $scan.drain_partitioned_into(
            $limit,
            |_, r| records.push(r),
            |p| {
                states.push(encode_partial_state(&p.accumulator));
                partials.push($record {
                    resolution: p.resolution,
                    cell_id: p.cell_id,
                    accumulator: p.accumulator,
                });
            },
        )?;
        records.append(&mut partials);
        (records, states)
    }};
}

impl GroundAreaScan {
    /// Up to `limit` rows: completed records, then (for a partitioned center scan)
    /// boundary cells with their encoded partial states. An empty result ends the scan.
    fn fetch_next_batch(
        &mut self,
        limit: usize,
        partitioned: bool,
    ) -> Result<(GroundAreaRows, Vec<Vec<u8>>)> {
        use GroundAreaRows::{Categorical, Continuous};
        Ok(match self {
            Self::Center(scan) if partitioned => {
                let (rows, states) = drain_partitioned!(scan, limit, GroundAreaRecord);
                (Continuous(rows), states)
            }
            Self::Center(scan) => (Continuous(scan.fetch_next_batch(limit)?), Vec::new()),
            Self::Overlay(rows) => (
                Continuous(rows.take(limit).collect::<Result<_>>()?),
                Vec::new(),
            ),
            Self::CategoricalCenter(scan) if partitioned => {
                let (rows, states) = drain_partitioned!(scan, limit, GroundAreaCategoricalRecord);
                (Categorical(rows), states)
            }
            Self::CategoricalCenter(scan) => {
                (Categorical(scan.fetch_next_batch(limit)?), Vec::new())
            }
            Self::CategoricalOverlay(rows) => (
                Categorical(rows.take(limit).collect::<Result<_>>()?),
                Vec::new(),
            ),
        })
    }
}

/// Bounded batches of completed, area-weighted cells in projection order: continuous
/// ([`Self::open`], [`ground_area_schema`]) or categorical ([`Self::open_categorical`],
/// [`categorical_ground_area_schema`]).
///
/// For a partitioned center scan ([`MultiResolutionConfig::partition`]), every batch
/// also carries the nullable [`PARTIAL_STATE_COLUMN`](super::PARTIAL_STATE_COLUMN): null
/// for final (interior) cells, already filtered, and set for this partition's unfiltered
/// share of a boundary cell. Merge the partial rows of every partition with
/// [`merge_partial_batches_for`](super::merge_partial_batches_for) and
/// [`PartialScanKind::GroundArea`](super::PartialScanKind::GroundArea) (or
/// [`PartialScanKind::GroundAreaCategorical`](super::PartialScanKind::GroundAreaCategorical)).
pub struct GroundAreaBatchReader {
    scan: GroundAreaScan,
    grid: GridKind,
    projection: Vec<usize>,
    schema: Arc<ColumnSchema>,
    policy: OutputPolicy,
    quantiles: Vec<QuantileTarget>,
    profile: Option<Arc<RunProfile>>,
    first_resolution: Option<u8>,
    remaining: usize,
    batch_size: usize,
    partitioned: bool,
}
impl GroundAreaBatchReader {
    /// Start a ground-area scan of `reader` (see [`scan_ground_area`] for the
    /// supported rasters and options).
    ///
    /// `projection` lists indices into
    /// [`ground_area_schema_with_quantiles`]`(config.grid, &config.quantiles)` in output
    /// order; index 7 is WKB and later ones are quantiles. An empty projection yields batches with no
    /// columns that still report `num_rows`, for row counts. Each batch holds at
    /// most `batch_size` rows, and at most `limit` rows are returned in total.
    ///
    /// With [`MultiResolutionConfig::partition`] set (center assignment only), the
    /// projection must keep the cell index (0) and `resolution` (2) columns, by which
    /// partial rows are merged, `limit` must be `None`, and [`Self::schema`] appends
    /// [`PARTIAL_STATE_COLUMN`](super::PARTIAL_STATE_COLUMN).
    pub fn open(
        reader: GeoTiffStreamReader,
        config: &MultiResolutionConfig,
        projection: Vec<usize>,
        batch_size: usize,
        limit: Option<usize>,
    ) -> Result<Self> {
        if config.transfer.is_auto() {
            let mosaic = Arc::new(MosaicReader::from_single_reader(
                reader,
                config.bbox,
                config.custom_crs.as_deref(),
            )?);
            return Self::open_mosaic(mosaic, config, projection, batch_size, limit);
        }
        Self::open_with(
            false,
            |config| {
                Ok(GroundAreaScan::Center(Box::new(scan_ground_area(
                    reader, config,
                )?)))
            },
            config,
            projection,
            batch_size,
            limit,
        )
    }

    /// [`Self::open`] for a categorical raster (see [`scan_ground_area_categorical`]):
    /// `projection` indexes [`categorical_ground_area_schema`]`(config.grid, true)`,
    /// whose index 10 is WKB.
    pub fn open_categorical(
        reader: GeoTiffStreamReader,
        config: &MultiResolutionConfig,
        projection: Vec<usize>,
        batch_size: usize,
        limit: Option<usize>,
    ) -> Result<Self> {
        if config.transfer.is_auto() {
            let mosaic = Arc::new(MosaicReader::from_single_reader(
                reader,
                config.bbox,
                config.custom_crs.as_deref(),
            )?);
            return Self::open_mosaic_categorical(mosaic, config, projection, batch_size, limit);
        }
        Self::open_with(
            true,
            |config| {
                Ok(GroundAreaScan::CategoricalCenter(Box::new(
                    scan_ground_area_categorical(reader, config)?,
                )))
            },
            config,
            projection,
            batch_size,
            limit,
        )
    }

    /// [`Self::open_mosaic`] for a categorical raster (see [`Self::open_categorical`]).
    pub fn open_mosaic_categorical(
        mosaic: Arc<MosaicReader>,
        config: &MultiResolutionConfig,
        projection: Vec<usize>,
        batch_size: usize,
        limit: Option<usize>,
    ) -> Result<Self> {
        Self::open_mosaic_kind(true, mosaic, config, projection, batch_size, limit)
    }

    /// Use a single-raster mosaic prepared with this scan's bbox and source CRS.
    /// Supports center assignment, weighted ground-area overlay, and `transfer = "auto"`
    /// (which resolves to center assignment for a partitioned scan). Partitions are
    /// handled as in [`Self::open`]; weighted overlay rejects them.
    pub fn open_mosaic(
        mosaic: Arc<MosaicReader>,
        config: &MultiResolutionConfig,
        projection: Vec<usize>,
        batch_size: usize,
        limit: Option<usize>,
    ) -> Result<Self> {
        Self::open_mosaic_kind(false, mosaic, config, projection, batch_size, limit)
    }

    fn open_mosaic_kind(
        categorical: bool,
        mosaic: Arc<MosaicReader>,
        config: &MultiResolutionConfig,
        projection: Vec<usize>,
        batch_size: usize,
        limit: Option<usize>,
    ) -> Result<Self> {
        Self::open_with(
            categorical,
            |config| {
                let resolved = if categorical {
                    config
                        .transfer
                        .resolve_for_ground_area_categorical(&mosaic, config)
                } else {
                    config.transfer.resolve_for_ground_area(&mosaic, config)
                };
                let mosaic = mosaic.for_overview_scan(config, resolved)?;
                let [tile] = mosaic.tiles.as_slice() else {
                    return Err(DggsStreamError::InvalidParameter(
                        "ground_area requires one raster".into(),
                    ));
                };
                let mut resolved_cfg;
                let cfg = if resolved == config.transfer {
                    config
                } else {
                    resolved_cfg = config.clone();
                    resolved_cfg.transfer = resolved;
                    &resolved_cfg
                };
                let overlay = matches!(cfg.transfer, crate::transfer::TransferMode::Overlay { .. });
                Ok(match (categorical, overlay) {
                    (false, true) => {
                        let rows = crate::transfer::ground_area_overlay(Arc::clone(&mosaic), cfg)?
                            .map(|row| {
                                row.map(|(resolution, cell_id, accumulator)| GroundAreaRecord {
                                    resolution,
                                    cell_id,
                                    accumulator,
                                })
                            });
                        GroundAreaScan::Overlay(Box::new(rows))
                    }
                    (true, true) => {
                        let rows = crate::transfer::ground_area_overlay::<
                            CategoricalAreaAccumulator,
                        >(Arc::clone(&mosaic), cfg)?
                        .map(|row| {
                            row.map(|(resolution, cell_id, accumulator)| {
                                GroundAreaCategoricalRecord {
                                    resolution,
                                    cell_id,
                                    accumulator,
                                }
                            })
                        });
                        GroundAreaScan::CategoricalOverlay(Box::new(rows))
                    }
                    (false, false) => {
                        let kernel = GroundAreaKernel::for_reader(&tile.reader, cfg)?;
                        GroundAreaScan::Center(Box::new(MultiHorizonStreamer::new_mosaic(
                            mosaic, cfg, kernel,
                        )?))
                    }
                    (true, false) => {
                        let kernel = GroundAreaCategoricalKernel::for_reader(&tile.reader, cfg)?;
                        GroundAreaScan::CategoricalCenter(Box::new(
                            MultiHorizonStreamer::new_mosaic(mosaic, cfg, kernel)?,
                        ))
                    }
                })
            },
            config,
            projection,
            batch_size,
            limit,
        )
    }

    fn open_with(
        categorical: bool,
        open_scan: impl FnOnce(&MultiResolutionConfig) -> Result<GroundAreaScan>,
        config: &MultiResolutionConfig,
        projection: Vec<usize>,
        batch_size: usize,
        limit: Option<usize>,
    ) -> Result<Self> {
        let partitioned = config.partition.is_some();
        let full = if categorical {
            categorical_ground_area_schema(config.grid, true)
        } else {
            ground_area_schema_with_quantiles(config.grid, &config.quantiles)
        };
        let schema = if partitioned {
            if limit.is_some() {
                return Err(DggsStreamError::InvalidParameter(
                    "a partitioned ground-area scan cannot be limited: a partition holds parts \
                     of cells"
                        .into(),
                ));
            }
            partitioned_output_schema(full, Some(&projection))?
        } else {
            full.project(&projection)?
        };
        // A sketch per cell is costly; keep one only for a projected quantile, or in the
        // partial states of a partition, whose merge may ask for quantiles.
        let without_sketches;
        let scan_config = if !partitioned
            && !categorical
            && config.track_quantiles()
            && !projects_quantiles(&projection)
        {
            without_sketches = MultiResolutionConfig {
                quantiles: Vec::new(),
                ..config.clone()
            };
            &without_sketches
        } else {
            config
        };
        Ok(Self {
            scan: open_scan(scan_config)?,
            quantiles: config.quantiles.clone(),
            grid: config.grid,
            schema: Arc::new(schema),
            projection,
            policy: config.output_policy(),
            profile: config.profile.clone(),
            first_resolution: config.resolutions.first().copied(),
            remaining: limit.unwrap_or(usize::MAX),
            batch_size: batch_size.max(1),
            partitioned,
        })
    }
    /// The projected schema of every batch, in projection order (plus
    /// [`PARTIAL_STATE_COLUMN`](super::PARTIAL_STATE_COLUMN) for a partitioned scan).
    pub fn schema(&self) -> Arc<ColumnSchema> {
        self.schema.clone()
    }
    /// Valid sample points dropped so far because their coordinate transform
    /// failed or left the valid latitude/longitude domain.
    pub fn transform_failures(&self) -> u64 {
        match &self.scan {
            GroundAreaScan::Center(scan) => scan.transform_failures(),
            GroundAreaScan::CategoricalCenter(scan) => scan.transform_failures(),
            GroundAreaScan::Overlay(_) | GroundAreaScan::CategoricalOverlay(_) => 0,
        }
    }

    /// `(interior, boundary)` cells so far; `None` for a scan without a partition.
    pub fn partition_cell_counts(&self) -> Option<(u64, u64)> {
        match &self.scan {
            GroundAreaScan::Center(scan) => scan.partition_cell_counts(),
            GroundAreaScan::CategoricalCenter(scan) => scan.partition_cell_counts(),
            GroundAreaScan::Overlay(_) | GroundAreaScan::CategoricalOverlay(_) => None,
        }
    }
}

/// Columns of `rows` for indices `projection` into their kind's schema with WKB.
pub(crate) fn ground_area_rows_columns(
    grid: GridKind,
    policy: &OutputPolicy,
    quantiles: &[QuantileTarget],
    projection: &[usize],
    rows: &GroundAreaRows,
) -> Vec<ColumnArray> {
    match rows {
        GroundAreaRows::Continuous(rows) => {
            ground_area_columns(grid, policy, quantiles, projection, rows)
        }
        GroundAreaRows::Categorical(rows) => {
            categorical_ground_area_columns(grid, policy, projection, rows)
        }
    }
}

/// The cell-identity and WKB columns both ground-area schemas share, or `None` for a
/// statistic column.
fn ground_area_key_column(
    grid: GridKind,
    col: usize,
    wkb: usize,
    keys: &[(u8, u64)],
) -> Option<ColumnArray> {
    Some(match col {
        0 => ColumnArray::UInt64 {
            values: keys.iter().map(|k| k.1).collect(),
            validity: None,
        },
        1 => ColumnArray::Utf8 {
            values: keys.iter().map(|k| format!("{:x}", k.1)).collect(),
            validity: None,
        },
        2 => ColumnArray::UInt8 {
            values: keys.iter().map(|k| k.0).collect(),
            validity: None,
        },
        c if c == wkb => {
            let mut buf = [0; WKB_BUF_LEN];
            let values: Vec<_> = keys
                .iter()
                .map(|k| {
                    cell_index_to_wkb(grid, k.1, &mut buf)
                        .map(|len| buf[..len].to_vec())
                        .unwrap_or_default()
                })
                .collect();
            let validity = values
                .iter()
                .any(Vec::is_empty)
                .then(|| values.iter().map(|v| !v.is_empty()).collect());
            ColumnArray::Binary { values, validity }
        }
        _ => return None,
    })
}

/// Each class's retained area in m² as a JSON object keyed by class, in class order and
/// rounded by `policy`: the `class_areas_m2` column of [`categorical_ground_area_schema`].
pub fn class_areas_json(acc: &CategoricalAreaAccumulator, policy: &OutputPolicy) -> String {
    use std::fmt::Write;
    let mut classes = Vec::with_capacity(acc.class_areas().unique_classes());
    acc.class_areas()
        .for_each_class(|class, area| classes.push((class, area)));
    classes.sort_unstable_by_key(|&(class, _)| class);
    let mut json = String::from("{");
    for (i, (class, area)) in classes.into_iter().enumerate() {
        if i > 0 {
            json.push_str(", ");
        }
        let _ = write!(json, "\"{class}\": {}", policy.round(area));
    }
    json.push('}');
    json
}

/// Columns of `rows` for indices `projection` into
/// [`categorical_ground_area_schema`]`(grid, true)`.
pub(crate) fn categorical_ground_area_columns(
    grid: GridKind,
    policy: &OutputPolicy,
    projection: &[usize],
    rows: &[GroundAreaCategoricalRecord],
) -> Vec<ColumnArray> {
    let keys: Vec<_> = rows.iter().map(|r| (r.resolution, r.cell_id)).collect();
    projection
        .iter()
        .map(|&col| {
            if let Some(column) = ground_area_key_column(grid, col, 10, &keys) {
                return column;
            }
            let accs = rows.iter().map(|r| &r.accumulator);
            match col {
                5 => ColumnArray::Int64 {
                    values: accs.map(|a| a.majority().0).collect(),
                    validity: None,
                },
                8 => ColumnArray::Int64 {
                    values: accs
                        .map(|a| a.class_areas().unique_classes() as i64)
                        .collect(),
                    validity: None,
                },
                9 => ColumnArray::Utf8 {
                    values: accs.map(|a| class_areas_json(a, policy)).collect(),
                    validity: None,
                },
                _ => ColumnArray::Float64 {
                    values: accs
                        .map(|a| match col {
                            3 => a.pixel_count(),
                            4 => policy.round(a.retained_area_m2()),
                            6 => policy.round(a.majority().1),
                            7 => policy.round(a.majority().2),
                            _ => {
                                unreachable!("indices belong to the categorical ground-area schema")
                            }
                        })
                        .collect(),
                    validity: None,
                },
            }
        })
        .collect()
}

/// Columns of `rows` for indices `projection` into
/// [`ground_area_schema_with_quantiles`]`(grid, quantiles)`.
pub(crate) fn ground_area_columns(
    grid: GridKind,
    policy: &OutputPolicy,
    quantiles: &[QuantileTarget],
    projection: &[usize],
    rows: &[GroundAreaRecord],
) -> Vec<ColumnArray> {
    let keys: Vec<_> = rows.iter().map(|r| (r.resolution, r.cell_id)).collect();
    let quantile_values = projects_quantiles(projection).then(|| {
        let plan = QuantilePlan::new(quantiles);
        let mut row = Vec::with_capacity(plan.len());
        let mut columns = vec![Vec::with_capacity(rows.len()); plan.len()];
        for r in rows {
            plan.evaluate_into(r.accumulator.area_stats(), &mut row);
            for (column, &value) in columns.iter_mut().zip(&row) {
                column.push(policy.derived(r.accumulator.pixel_count(), value));
            }
        }
        columns
    });
    projection
        .iter()
        .map(|&col| match ground_area_key_column(grid, col, 7, &keys) {
            Some(column) => column,
            None if col >= GROUND_AREA_QUANTILE_OFFSET => optional_f64_column(
                quantile_values
                    .as_ref()
                    .expect("a projected quantile was evaluated")
                    [col - GROUND_AREA_QUANTILE_OFFSET]
                    .iter()
                    .copied(),
            ),
            None => ColumnArray::Float64 {
                values: rows
                    .iter()
                    .map(|r| {
                        let a = &r.accumulator;
                        match col {
                            3 => a.pixel_count(),
                            4 => policy.round(a.retained_area_m2()),
                            5 => policy.round(a.area_weighted_sum()),
                            6 => policy.round(a.area_stats().mean()),
                            _ => unreachable!("indices belong to the ground-area schema"),
                        }
                    })
                    .collect(),
                validity: None,
            },
        })
        .collect()
}
impl Iterator for GroundAreaBatchReader {
    type Item = Result<RecordBatch>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let (rows, states) = match self
            .scan
            .fetch_next_batch(self.remaining.min(self.batch_size), self.partitioned)
        {
            Ok((rows, _)) if rows.is_empty() => {
                self.remaining = 0;
                return None;
            }
            Err(e) => {
                self.remaining = 0;
                return Some(Err(e));
            }
            Ok(rows) => rows,
        };
        self.remaining -= rows.len();
        let build = || {
            let mut columns = ground_area_rows_columns(
                self.grid,
                &self.policy,
                &self.quantiles,
                &self.projection,
                &rows,
            );
            if self.partitioned {
                // Final rows come first, then the partial rows with their states.
                let finals = rows.len() - states.len();
                let mut values = vec![Vec::new(); finals];
                values.extend(states);
                let mut validity = vec![false; finals];
                validity.resize(rows.len(), true);
                columns.push(ColumnArray::Binary {
                    values,
                    validity: Some(validity),
                });
            }
            // An empty projection (SQL COUNT(*)) still carries its row count.
            Ok(RecordBatch {
                schema: self.schema.clone(),
                columns,
                num_rows: rows.len(),
            })
        };
        Some(match &self.profile {
            Some(profile) => {
                let samples = rows.pixels_at(self.first_resolution);
                profile.count(Counter::Cells, rows.len() as u64);
                profile.count(Counter::SamplesIndexed, samples.round() as u64);
                profile.count(Counter::RowsSerialized, rows.len() as u64);
                profile.time(Phase::Serialize, build)
            }
            None => build(),
        })
    }
}
impl Drop for GroundAreaBatchReader {
    fn drop(&mut self) {
        match &mut self.scan {
            GroundAreaScan::Center(scan) => scan.publish_profile(),
            GroundAreaScan::CategoricalCenter(scan) => scan.publish_profile(),
            GroundAreaScan::Overlay(_) | GroundAreaScan::CategoricalOverlay(_) => {}
        }
        if let Some(p) = &self.profile {
            p.stream_finished();
        }
    }
}
