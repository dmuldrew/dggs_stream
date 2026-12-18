//! Single-pass LiDAR ground elevation, canopy top height, and density aggregator.

use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::sync::Arc;

use rayon::prelude::*;

use crate::aggregator::accumulator::ContinuousAccumulator;
use crate::aggregator::horizon_streamer::compute_cell_south_lat_for;
use crate::aggregator::multi_horizon::eviction_space::CellKeys;
use crate::aggregator::multi_horizon::sharded_map::AccumulatorMerge;
use crate::aggregator::multi_horizon::spill::SpillAccumulator;
use crate::cells::CellStore;
use crate::columnar::{ArrowDataType, ColumnArray, ColumnField, ColumnSchema, RecordBatch};
use crate::error::{DggsStreamError, Result};
use crate::grid::GridKind;
use crate::points::DEFAULT_AGGREGATION_BUDGET_BYTES;
use crate::source::EvictionKey;

use super::decode::DecodedPoint;
use super::source::CopcChunkSource;

const EMIT_ROWS: usize = 8192;
const PARALLEL_INDEX_MIN: usize = 4096;

/// ASPRS noise classes excluded from canopy calculations by default (`Low Point` & `High Noise`).
const DEFAULT_CANOPY_NOISE_CLASSES: [u8; 2] = [7, 18];

/// Configuration for single-pass LiDAR canopy height & ground surface aggregation.
#[derive(Debug, Clone, PartialEq)]
pub struct CanopyConfig {
    /// ASPRS classes treated as bare-earth ground (default: `[2]`).
    pub ground_classes: Vec<u8>,
    /// Optional explicit ASPRS classes treated as canopy (e.g. `Some(vec![3, 4, 5])`).
    /// When `None`, every non-noise class (excluding `7` and `18`) contributes to canopy.
    pub canopy_classes: Option<Vec<u8>>,
    /// Optional high quantile `0.0..=1.0` (e.g. `0.95` or `0.98`) used for `canopy_top`.
    /// The logarithmic sketch measures elevations relative to the file minimum.
    /// When `None`, `canopy_top` equals exact `canopy_max`.
    pub canopy_quantile: Option<f64>,
}

impl Default for CanopyConfig {
    fn default() -> Self {
        Self {
            ground_classes: vec![2],
            canopy_classes: None,
            canopy_quantile: None,
        }
    }
}

impl CanopyConfig {
    pub fn validate(&self) -> Result<()> {
        if self.ground_classes.is_empty() {
            return Err(DggsStreamError::InvalidParameter(
                "canopy mode requires at least one ground class (e.g. class 2)".into(),
            ));
        }
        if let Some(q) = self.canopy_quantile {
            if !q.is_finite() || !(0.0..=1.0).contains(&q) {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "canopy_quantile must be in 0.0..=1.0, got {q}"
                )));
            }
        }
        Ok(())
    }

    #[inline]
    fn is_ground(&self, class: u8) -> bool {
        self.ground_classes.contains(&class)
    }

    #[inline]
    fn is_canopy(&self, class: u8) -> bool {
        match &self.canopy_classes {
            Some(allow) => allow.contains(&class),
            None => !DEFAULT_CANOPY_NOISE_CLASSES.contains(&class),
        }
    }
}

/// Dual ground + canopy accumulator with return/density counters per DGGS cell.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CanopyAccumulator {
    pub ground: ContinuousAccumulator,
    pub canopy: ContinuousAccumulator,
    pub point_count: u64,
    pub first_return_count: u64,
}

impl CanopyAccumulator {
    fn new(use_quantile: bool) -> Self {
        Self {
            ground: ContinuousAccumulator::default(),
            canopy: if use_quantile {
                ContinuousAccumulator::with_quantiles()
            } else {
                ContinuousAccumulator::default()
            },
            point_count: 0,
            first_return_count: 0,
        }
    }

    #[inline]
    fn add(&mut self, pt: DecodedPoint, cfg: &CanopyConfig) {
        self.point_count += 1;
        if pt.is_first_return() {
            self.first_return_count += 1;
        }
        if cfg.is_ground(pt.classification) {
            self.ground.update(pt.z);
        }
        if cfg.is_canopy(pt.classification) {
            self.canopy.update(pt.z);
        }
    }
}

impl AccumulatorMerge for CanopyAccumulator {
    fn merge(&mut self, other: &Self) {
        self.ground.merge(&other.ground);
        self.canopy.merge(&other.canopy);
        self.point_count += other.point_count;
        self.first_return_count += other.first_return_count;
    }

    fn heap_bytes(&self) -> usize {
        self.ground.heap_bytes() + self.canopy.heap_bytes()
    }
}

impl SpillAccumulator for CanopyAccumulator {
    fn write_state(&self, out: &mut impl Write) -> io::Result<()> {
        out.write_all(&self.point_count.to_le_bytes())?;
        out.write_all(&self.first_return_count.to_le_bytes())?;
        self.ground.write_state(out)?;
        self.canopy.write_state(out)?;
        Ok(())
    }

    fn read_state(input: &mut impl Read, limit: usize) -> io::Result<Self> {
        let mut buf = [0u8; 8];
        input.read_exact(&mut buf)?;
        let point_count = u64::from_le_bytes(buf);
        input.read_exact(&mut buf)?;
        let first_return_count = u64::from_le_bytes(buf);
        let ground = ContinuousAccumulator::read_state(input, limit)?;
        let canopy = ContinuousAccumulator::read_state(input, limit)?;
        Ok(Self {
            ground,
            canopy,
            point_count,
            first_return_count,
        })
    }
}

/// Output Arrow schema for single-pass [`CanopyAggregator`].
pub fn canopy_output_schema(grid: GridKind) -> ColumnSchema {
    let index_col = grid.spec().index_column;
    ColumnSchema::new(vec![
        ColumnField::new(index_col, ArrowDataType::UInt64, false),
        ColumnField::new("resolution", ArrowDataType::UInt8, false),
        ColumnField::new("point_count", ArrowDataType::UInt64, false),
        ColumnField::new("first_return_count", ArrowDataType::UInt64, false),
        ColumnField::new("ground_count", ArrowDataType::UInt64, false),
        ColumnField::new("ground_min", ArrowDataType::Float64, true),
        ColumnField::new("ground_mean", ArrowDataType::Float64, true),
        ColumnField::new("canopy_count", ArrowDataType::UInt64, false),
        ColumnField::new("canopy_max", ArrowDataType::Float64, true),
        ColumnField::new("canopy_mean", ArrowDataType::Float64, true),
        ColumnField::new("canopy_top", ArrowDataType::Float64, true),
        ColumnField::new("canopy_height", ArrowDataType::Float64, true),
    ])
}

/// Streaming canopy-height aggregator backed by `CellStore` with north-to-south eviction
/// and out-of-core spilling.
pub struct CanopyAggregator {
    grid: GridKind,
    resolutions: Vec<u8>,
    canopy: CanopyConfig,
    min_count: Option<f64>,
    cells: CellStore<CanopyAccumulator>,
    z_origin: f64,
    evicting: bool,
    horizon: f64,
    peak_open: usize,
    started: bool,
    emitted: bool,
    finished: bool,
    ending: bool,
    queued: VecDeque<RecordBatch>,
}

impl CanopyAggregator {
    pub fn new(
        grid: GridKind,
        resolutions: Vec<u8>,
        canopy: CanopyConfig,
        min_count: Option<f64>,
        aggregation_budget_bytes: Option<usize>,
        spill_directory: Option<PathBuf>,
    ) -> Result<Self> {
        if resolutions.is_empty() {
            return Err(DggsStreamError::InvalidParameter(
                "canopy scan needs at least one resolution".into(),
            ));
        }
        let max_res = grid.max_resolution();
        if let Some(&r) = resolutions.iter().find(|&&r| r > max_res) {
            return Err(DggsStreamError::InvalidParameter(format!(
                "resolution {r} is outside {}'s range 0..={max_res}",
                grid.label()
            )));
        }
        canopy.validate()?;
        if let Some(m) = min_count {
            if !m.is_finite() || m < 0.0 {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "min_count must be non-negative, got {m}"
                )));
            }
        }
        let mut sorted_res = resolutions;
        sorted_res.sort_unstable();
        sorted_res.dedup();
        let budget = aggregation_budget_bytes.unwrap_or(DEFAULT_AGGREGATION_BUDGET_BYTES);
        let floor = sorted_res.len() * 64 * 1024;
        if budget < floor {
            return Err(DggsStreamError::InvalidParameter(format!(
                "aggregation_budget_bytes must be at least {floor}"
            )));
        }
        let cells = CellStore::new(sorted_res.len(), budget, spill_directory.as_deref());
        Ok(Self {
            grid,
            resolutions: sorted_res,
            canopy,
            min_count,
            cells,
            z_origin: 0.0,
            evicting: false,
            horizon: f64::INFINITY,
            peak_open: 0,
            started: false,
            emitted: false,
            finished: false,
            ending: false,
            queued: VecDeque::new(),
        })
    }

    pub fn schema(&self) -> ColumnSchema {
        canopy_output_schema(self.grid)
    }

    pub fn output_schema(&self, projection: Option<&[usize]>) -> Result<ColumnSchema> {
        match projection {
            None => Ok(self.schema()),
            Some(indices) => self.schema().project(indices),
        }
    }

    pub fn peak_cell_count(&self) -> usize {
        self.peak_open
    }

    pub fn spill_run_count(&self) -> u64 {
        self.cells.spill_runs()
    }

    pub fn next_output(
        &mut self,
        source: &mut CopcChunkSource,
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
        let res = self.step(source, projection);
        if res.is_err() {
            self.finished = true;
        }
        res
    }

    fn step(
        &mut self,
        source: &mut CopcChunkSource,
        projection: Option<&[usize]>,
    ) -> Result<Option<RecordBatch>> {
        if !std::mem::replace(&mut self.started, true) {
            // One reference for every chunk and spill run keeps logarithmic
            // bins independent of vertical datum. Restore it only for elevations.
            if self.canopy.canopy_quantile.is_some() && source.min_z().is_finite() {
                self.z_origin = source.min_z();
            }
            self.evicting = source.current_unread_bound().is_finite() || {
                use crate::source::ChunkSource;
                source.eviction_key() == EvictionKey::Latitude
            };
            if self.evicting {
                self.cells.track_completion();
            }
        }

        if !self.ending {
            while let Some(chunk) = source.next_decoded_chunk()? {
                self.push_decoded(&chunk.points, &chunk.lons, &chunk.lats)?;
                if self.evicting {
                    let bound = source.current_unread_bound();
                    self.horizon = self.horizon.min(bound);
                    self.cells.complete_above(self.horizon);
                    self.retain_completed();
                    if self.cells.done.len() >= EMIT_ROWS {
                        self.emitted = true;
                        return self.emit_completed(projection);
                    }
                }
            }
            self.ending = true;
            self.horizon = f64::NEG_INFINITY;
        }

        loop {
            let all = self.cells.close_all(EMIT_ROWS)?;
            self.retain_completed();
            if all {
                self.finished = true;
            }
            if !self.cells.done.is_empty() || (all && !self.emitted) {
                self.emitted = true;
                return self.emit_completed(projection);
            }
            if all {
                return Ok(None);
            }
        }
    }

    fn push_decoded(&mut self, points: &[DecodedPoint], lons: &[f64], lats: &[f64]) -> Result<()> {
        let grid = self.grid;
        let resolutions = &self.resolutions;
        let parallel =
            points.len() >= PARALLEL_INDEX_MIN && rayon::current_thread_index().is_none();

        let indexed: Vec<Vec<(usize, usize, u64)>> = if parallel {
            (0..points.len())
                .collect::<Vec<_>>()
                .chunks(1024)
                .map(|c| c.to_vec())
                .collect::<Vec<_>>()
                .into_par_iter()
                .map(|chunk| {
                    let mut out = Vec::with_capacity(chunk.len() * resolutions.len());
                    for idx in chunk {
                        let (lat, lon) = (lats[idx], lons[idx]);
                        for (slot, &res) in resolutions.iter().enumerate() {
                            if let Some(cell) = grid.cell_at(lat, lon, res) {
                                out.push((idx, slot, cell));
                            }
                        }
                    }
                    out
                })
                .collect()
        } else {
            let mut out = Vec::with_capacity(points.len() * resolutions.len());
            for idx in 0..points.len() {
                let (lat, lon) = (lats[idx], lons[idx]);
                for (slot, &res) in resolutions.iter().enumerate() {
                    if let Some(cell) = grid.cell_at(lat, lon, res) {
                        out.push((idx, slot, cell));
                    }
                }
            }
            vec![out]
        };

        let use_q = self.canopy.canopy_quantile.is_some();
        let cfg = &self.canopy;
        let keyed = self.evicting;
        let mut new_cells = Vec::new();
        {
            let mut w = self.cells.writer(0);
            for (pt_idx, slot, cell) in indexed.into_iter().flatten() {
                let mut pt = points[pt_idx];
                pt.z -= self.z_origin;
                let is_new = w.update(
                    slot,
                    cell,
                    || CanopyAccumulator::new(use_q),
                    |acc| acc.add(pt, cfg),
                );
                if is_new && keyed {
                    new_cells.push((slot, cell));
                }
            }
        }
        if keyed && !new_cells.is_empty() {
            let horizon = self.horizon;
            let keyed_cells: Vec<(usize, u64, f64)> =
                if parallel && new_cells.len() >= PARALLEL_INDEX_MIN {
                    new_cells
                        .par_iter()
                        .map(|&(slot, cell)| (slot, cell, compute_cell_south_lat_for(grid, cell)))
                        .collect()
                } else {
                    new_cells
                        .iter()
                        .map(|&(slot, cell)| (slot, cell, compute_cell_south_lat_for(grid, cell)))
                        .collect()
                };
            if let Some(&(_, _, south)) = keyed_cells.iter().find(|&&(_, _, s)| s > horizon) {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "COPC point reached a cell south of latitude {south}, which was already \
                     evicted; check octree bounds/CRS"
                )));
            }
            for (slot, cell, south) in keyed_cells {
                self.cells.push_key(
                    0,
                    slot,
                    cell,
                    CellKeys {
                        key: south,
                        south_lat_upper: south,
                    },
                );
            }
        }
        self.cells.over_budget();
        self.cells.spill_over_budget()?;
        self.peak_open = self.peak_open.max(self.cells.open());
        Ok(())
    }

    fn retain_completed(&mut self) {
        if let Some(min_count) = self.min_count {
            self.cells
                .done
                .retain(|(_, _, _, acc)| (acc.point_count as f64) >= min_count);
        }
    }

    fn emit_completed(&mut self, projection: Option<&[usize]>) -> Result<Option<RecordBatch>> {
        let mut done = std::mem::take(&mut self.cells.done);
        let schema = Arc::new(self.output_schema(projection)?);
        let n = done.len();
        // With no columns the row count cannot be inferred from an array.
        if schema.fields.is_empty() {
            return Ok(Some(RecordBatch {
                schema,
                columns: Vec::new(),
                num_rows: n,
            }));
        }
        done.sort_unstable_by_key(|&(bin, slot, cell, _)| (bin, slot, cell));
        let mut cell_ids = Vec::with_capacity(n);
        let mut res_col = Vec::with_capacity(n);
        let mut pt_cnt = Vec::with_capacity(n);
        let mut first_cnt = Vec::with_capacity(n);
        let mut ground_cnt = Vec::with_capacity(n);
        let mut ground_min = Vec::with_capacity(n);
        let mut ground_min_val = Vec::with_capacity(n);
        let mut ground_mean = Vec::with_capacity(n);
        let mut ground_mean_val = Vec::with_capacity(n);
        let mut canopy_cnt = Vec::with_capacity(n);
        let mut canopy_max = Vec::with_capacity(n);
        let mut canopy_max_val = Vec::with_capacity(n);
        let mut canopy_mean = Vec::with_capacity(n);
        let mut canopy_mean_val = Vec::with_capacity(n);
        let mut canopy_top = Vec::with_capacity(n);
        let mut canopy_top_val = Vec::with_capacity(n);
        let mut canopy_height = Vec::with_capacity(n);
        let mut canopy_height_val = Vec::with_capacity(n);

        let quant = self.canopy.canopy_quantile;
        for (_, slot, cell, acc) in done {
            cell_ids.push(cell);
            res_col.push(self.resolutions[slot]);
            pt_cnt.push(acc.point_count);
            first_cnt.push(acc.first_return_count);

            let gc = acc.ground.count as u64;
            ground_cnt.push(gc);
            let has_g = gc > 0;
            let g_mean = if has_g {
                acc.ground.sum / acc.ground.count
            } else {
                0.0
            };
            ground_min.push(if has_g {
                acc.ground.min + self.z_origin
            } else {
                0.0
            });
            ground_min_val.push(has_g);
            ground_mean.push(if has_g { g_mean + self.z_origin } else { 0.0 });
            ground_mean_val.push(has_g);

            let cc = acc.canopy.count as u64;
            canopy_cnt.push(cc);
            let has_c = cc > 0;
            let c_top = if has_c {
                match quant {
                    Some(q) => acc
                        .canopy
                        .quantiles
                        .as_ref()
                        .map(|sk| sk.quantile(q, acc.canopy.min, acc.canopy.max))
                        .unwrap_or(acc.canopy.max),
                    None => acc.canopy.max,
                }
            } else {
                0.0
            };
            canopy_max.push(if has_c {
                acc.canopy.max + self.z_origin
            } else {
                0.0
            });
            canopy_max_val.push(has_c);
            canopy_mean.push(if has_c {
                acc.canopy.sum / acc.canopy.count + self.z_origin
            } else {
                0.0
            });
            canopy_mean_val.push(has_c);
            canopy_top.push(if has_c { c_top + self.z_origin } else { 0.0 });
            canopy_top_val.push(has_c);

            let has_ch = has_g && has_c;
            canopy_height.push(if has_ch {
                (c_top - g_mean).max(0.0)
            } else {
                0.0
            });
            canopy_height_val.push(has_ch);
        }

        let all_cols = [
            ColumnArray::UInt64 {
                values: cell_ids,
                validity: None,
            },
            ColumnArray::UInt8 {
                values: res_col,
                validity: None,
            },
            ColumnArray::UInt64 {
                values: pt_cnt,
                validity: None,
            },
            ColumnArray::UInt64 {
                values: first_cnt,
                validity: None,
            },
            ColumnArray::UInt64 {
                values: ground_cnt,
                validity: None,
            },
            ColumnArray::Float64 {
                values: ground_min,
                validity: Some(ground_min_val),
            },
            ColumnArray::Float64 {
                values: ground_mean,
                validity: Some(ground_mean_val),
            },
            ColumnArray::UInt64 {
                values: canopy_cnt,
                validity: None,
            },
            ColumnArray::Float64 {
                values: canopy_max,
                validity: Some(canopy_max_val),
            },
            ColumnArray::Float64 {
                values: canopy_mean,
                validity: Some(canopy_mean_val),
            },
            ColumnArray::Float64 {
                values: canopy_top,
                validity: Some(canopy_top_val),
            },
            ColumnArray::Float64 {
                values: canopy_height,
                validity: Some(canopy_height_val),
            },
        ];

        let cols = match projection {
            None => all_cols.into_iter().collect(),
            Some(indices) => {
                // output_schema validated the indices. Move each array on its
                // last use and only clone columns requested more than once.
                let mut remaining = all_cols.each_ref().map(|_| 0usize);
                for &i in indices {
                    remaining[i] += 1;
                }
                let mut arrays = all_cols.map(Some);
                indices
                    .iter()
                    .map(|&i| {
                        remaining[i] -= 1;
                        if remaining[i] == 0 {
                            arrays[i].take().unwrap()
                        } else {
                            arrays[i].as_ref().unwrap().clone()
                        }
                    })
                    .collect()
            }
        };

        Ok(Some(RecordBatch::try_new(schema, cols)?))
    }
}
