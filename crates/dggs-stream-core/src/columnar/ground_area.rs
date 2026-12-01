//! Projected ground-area batches shared by SQL and CLI streams.
use super::partitioned::partitioned_output_schema;
use super::{ArrowDataType, ColumnArray, ColumnField, ColumnSchema, RecordBatch};
use crate::aggregator::multi_horizon::area_continuous::{
    scan_ground_area, GroundAreaKernel, GroundAreaRecord,
};
use crate::aggregator::multi_horizon::{
    encode_partial_state, MultiHorizonStreamer, MultiResolutionConfig,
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

enum GroundAreaScan {
    Center(Box<MultiHorizonStreamer<GroundAreaKernel>>),
    Overlay(Box<dyn Iterator<Item = Result<GroundAreaRecord>> + Send>),
}

impl GroundAreaScan {
    /// Up to `limit` rows: completed records, then (for a partitioned center scan)
    /// boundary cells with their encoded partial states. An empty result ends the scan.
    fn fetch_next_batch(
        &mut self,
        limit: usize,
        partitioned: bool,
    ) -> Result<(Vec<GroundAreaRecord>, Vec<Vec<u8>>)> {
        match self {
            Self::Center(scan) if partitioned => {
                let (mut records, mut partials, mut states) = (Vec::new(), Vec::new(), Vec::new());
                scan.drain_partitioned_into(
                    limit,
                    |_, r| records.push(r),
                    |p| {
                        states.push(encode_partial_state(&p.accumulator));
                        partials.push(GroundAreaRecord {
                            resolution: p.resolution,
                            cell_id: p.cell_id,
                            accumulator: p.accumulator,
                        });
                    },
                )?;
                records.append(&mut partials);
                Ok((records, states))
            }
            Self::Center(scan) => Ok((scan.fetch_next_batch(limit)?, Vec::new())),
            Self::Overlay(rows) => Ok((rows.take(limit).collect::<Result<_>>()?, Vec::new())),
        }
    }
}

/// Bounded batches of completed, area-weighted cells in projection order.
///
/// For a partitioned center scan ([`MultiResolutionConfig::partition`]), every batch
/// also carries the nullable [`PARTIAL_STATE_COLUMN`](super::PARTIAL_STATE_COLUMN): null
/// for final (interior) cells, already filtered, and set for this partition's unfiltered
/// share of a boundary cell. Merge the partial rows of every partition with
/// [`merge_partial_batches_for`](super::merge_partial_batches_for) and
/// [`PartialScanKind::GroundArea`](super::PartialScanKind::GroundArea).
pub struct GroundAreaBatchReader {
    scan: GroundAreaScan,
    grid: GridKind,
    projection: Vec<usize>,
    schema: Arc<ColumnSchema>,
    policy: OutputPolicy,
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
    /// `projection` lists indices into [`ground_area_schema`]`(config.grid, true)`
    /// in output order; index 7 is WKB. An empty projection yields batches with no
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
            || {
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
        Self::open_with(
            || {
                let resolved = config.transfer.resolve_for_ground_area(&mosaic, config);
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
                if matches!(cfg.transfer, crate::transfer::TransferMode::Overlay { .. }) {
                    let rows =
                        crate::transfer::ground_area_overlay_tile(tile.clone(), cfg)?.map(|row| {
                            row.map(|(resolution, cell_id, accumulator)| GroundAreaRecord {
                                resolution,
                                cell_id,
                                accumulator,
                            })
                        });
                    return Ok(GroundAreaScan::Overlay(Box::new(rows)));
                }
                let kernel = GroundAreaKernel::for_reader(&tile.reader, cfg)?;
                Ok(GroundAreaScan::Center(Box::new(
                    MultiHorizonStreamer::new_mosaic(mosaic, cfg, kernel)?,
                )))
            },
            config,
            projection,
            batch_size,
            limit,
        )
    }

    fn open_with(
        open_scan: impl FnOnce() -> Result<GroundAreaScan>,
        config: &MultiResolutionConfig,
        projection: Vec<usize>,
        batch_size: usize,
        limit: Option<usize>,
    ) -> Result<Self> {
        let partitioned = config.partition.is_some();
        let full = ground_area_schema(config.grid, true);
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
        Ok(Self {
            scan: open_scan()?,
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
            GroundAreaScan::Overlay(_) => 0,
        }
    }

    /// `(interior, boundary)` cells so far; `None` for a scan without a partition.
    pub fn partition_cell_counts(&self) -> Option<(u64, u64)> {
        match &self.scan {
            GroundAreaScan::Center(scan) => scan.partition_cell_counts(),
            GroundAreaScan::Overlay(_) => None,
        }
    }
}

/// Columns of `rows` for indices `projection` into [`ground_area_schema`]`(grid, true)`.
pub(crate) fn ground_area_columns(
    grid: GridKind,
    policy: &OutputPolicy,
    projection: &[usize],
    rows: &[GroundAreaRecord],
) -> Vec<ColumnArray> {
    projection
        .iter()
        .map(|&col| match col {
            0 => ColumnArray::UInt64 {
                values: rows.iter().map(|r| r.cell_id).collect(),
                validity: None,
            },
            1 => ColumnArray::Utf8 {
                values: rows.iter().map(|r| format!("{:x}", r.cell_id)).collect(),
                validity: None,
            },
            2 => ColumnArray::UInt8 {
                values: rows.iter().map(|r| r.resolution).collect(),
                validity: None,
            },
            7 => {
                let mut buf = [0; WKB_BUF_LEN];
                let values: Vec<_> = rows
                    .iter()
                    .map(|r| {
                        cell_index_to_wkb(grid, r.cell_id, &mut buf)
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
            _ => ColumnArray::Float64 {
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
            let mut columns = ground_area_columns(self.grid, &self.policy, &self.projection, &rows);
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
                let samples: f64 = rows
                    .iter()
                    .filter(|r| Some(r.resolution) == self.first_resolution)
                    .map(|r| r.accumulator.pixel_count())
                    .sum();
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
        if let GroundAreaScan::Center(scan) = &mut self.scan {
            scan.publish_profile();
        }
        if let Some(p) = &self.profile {
            p.stream_finished();
        }
    }
}
