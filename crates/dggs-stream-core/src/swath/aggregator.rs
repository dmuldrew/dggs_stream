//! Streaming swath aggregator with scanline-block eviction and time-binned compositing.

use std::collections::VecDeque;
use std::sync::Arc;

use rayon::prelude::*;

use crate::aggregator::multi_horizon::eviction_space::CellKeys;
use crate::aggregator::multi_horizon::{
    coordinates::is_point_in_bbox, MultiCategoricalRecord, MultiContinuousRecord,
};
use crate::cells::{Bin, CellStore};
use crate::columnar::{
    categorical_wide_output_columns, continuous_output_columns, ArrowDataType, ColumnArray,
    ColumnField, ColumnSchema, RecordBatch,
};
use crate::crs::transformer::wrap_lon;
use crate::error::{DggsStreamError, Result};
use crate::geometries::{polygon_shares_into, CellShare, Scratch};
use crate::points::{PointKind, DEFAULT_AGGREGATION_BUDGET_BYTES};
use crate::raster::mosaic::OverlapRule;
use crate::source::ChunkSource;

use super::accumulator::{resolve, Candidate, SwathCategoricalAcc, SwathContinuousAcc};
use super::footprint::{cell_bounding_sphere, footprint_at};
use super::source::{SwathBlock, SwathScanlineSource};
use super::types::{
    CompositePeriod, FootprintMode, FootprintWeight, QualityVerdict, SwathConfig, SwathGranule,
    SwathStats,
};

const EMIT_ROWS: usize = 8192;
const PARALLEL_PIXELS_MIN: usize = 256;
pub const TIME_BIN_START_COLUMN: &str = "time_bin_start";
pub const TIME_BIN_END_COLUMN: &str = "time_bin_end";

struct PixelSample {
    corners: Option<[(f64, f64); 4]>,
    bin: Bin,
    slot: usize,
    cell: u64,
    value: f64,
    weight: f64,
    sweep_key: (u32, u32),
    nadir_dist: f64,
}

impl PixelSample {
    fn candidate(&self, rule: OverlapRule) -> Option<Candidate> {
        if rule == OverlapRule::Average {
            return None;
        }
        Some(Candidate {
            corners: self.corners?,
            value: self.value,
            weight: self.weight,
            sweep: self.sweep_key,
            nadir: self.nadir_dist,
        })
    }
}

enum SwathCells {
    Continuous(CellStore<SwathContinuousAcc>),
    Categorical(CellStore<SwathCategoricalAcc>),
}

macro_rules! with_swath_cells {
    ($cells:expr, $c:ident => $body:expr) => {
        match $cells {
            SwathCells::Continuous($c) => $body,
            SwathCells::Categorical($c) => $body,
        }
    };
}

/// Output schema of a swath scan before projection.
pub fn swath_output_schema(config: &SwathConfig) -> ColumnSchema {
    let mut fields = Vec::new();
    if config.composite.is_binned() {
        fields.push(ColumnField::new(
            TIME_BIN_START_COLUMN,
            ArrowDataType::Int64,
            false,
        ));
        fields.push(ColumnField::new(
            TIME_BIN_END_COLUMN,
            ArrowDataType::Int64,
            false,
        ));
    }
    let cols = match config.kind {
        PointKind::Continuous => continuous_output_columns(config.grid, &config.quantiles),
        PointKind::Categorical => categorical_wide_output_columns(config.grid),
    };
    fields.extend(cols.into_iter().map(|c| c.field));
    ColumnSchema::new(fields)
}

/// Streaming swath reader produced by [`scan_swaths`](super::scan_swaths).
pub struct SwathBatchReader {
    source: SwathScanlineSource,
    config: SwathConfig,
    resolutions: Vec<u8>,

    cells: SwathCells,
    projection: Option<Vec<usize>>,
    schema: ColumnSchema,
    started: bool,
    ending: bool,
    emitted: bool,
    finished: bool,
    queued: VecDeque<RecordBatch>,
    blocks_read: usize,
    pixels_total: u64,
    pixels_used: u64,
    pixels_qa_filtered: u64,
    pixels_nodata: u64,
    pixels_bbox_filtered: u64,
    peak_open: usize,
    area_units: Option<bool>,
}

impl SwathBatchReader {
    pub(crate) fn new(granules: Vec<SwathGranule>, config: SwathConfig) -> Result<Self> {
        config.validate()?;
        if config.composite.is_binned() && granules.iter().any(|g| g.times_ms.is_none()) {
            return Err(DggsStreamError::InvalidParameter(
                "composite scans require 'times_ms' / 'time' on every swath granule".into(),
            ));
        }

        let source = SwathScanlineSource::from_memory(granules, &config)?;
        Self::from_source(source, config)
    }
    pub(super) fn from_source(source: SwathScanlineSource, config: SwathConfig) -> Result<Self> {
        config.validate()?;
        let mut resolutions = config.resolutions.clone();
        resolutions.sort_unstable();
        resolutions.dedup();
        let full_schema = swath_output_schema(&config);
        let projection = match config.columns.as_deref() {
            None => None,
            Some(cols) => {
                let avail: Vec<&str> = full_schema.fields.iter().map(|f| f.name.as_str()).collect();
                let mut idx = Vec::with_capacity(cols.len());
                for name in cols {
                    let pos = full_schema.index_of(name).ok_or_else(|| {
                        DggsStreamError::InvalidParameter(format!(
                            "unknown swath output column '{name}'; available: {avail:?}"
                        ))
                    })?;
                    idx.push(pos);
                }
                Some(idx)
            }
        };
        let schema = match projection.as_deref() {
            None => full_schema,
            Some(idx) => full_schema.project(idx)?,
        };

        let budget = config
            .aggregation_budget_bytes
            .unwrap_or(DEFAULT_AGGREGATION_BUDGET_BYTES);
        let dir = config.spill_directory.as_deref();
        let mut cells = match config.kind {
            PointKind::Continuous => {
                SwathCells::Continuous(CellStore::new(resolutions.len(), budget, dir))
            }
            PointKind::Categorical => {
                SwathCells::Categorical(CellStore::new(resolutions.len(), budget, dir))
            }
        };
        if config.composite.is_binned() {
            with_swath_cells!(&mut cells, c => c.enable_windows());
        }

        Ok(Self {
            source,
            config,
            resolutions,

            cells,
            projection,
            schema,
            started: false,
            ending: false,
            emitted: false,
            finished: false,
            queued: VecDeque::new(),
            blocks_read: 0,
            pixels_total: 0,
            pixels_used: 0,
            pixels_qa_filtered: 0,
            pixels_nodata: 0,
            pixels_bbox_filtered: 0,
            peak_open: 0,
            area_units: None,
        })
    }

    pub fn schema(&self) -> &ColumnSchema {
        &self.schema
    }

    pub fn stats(&self) -> SwathStats {
        let spill_runs = with_swath_cells!(&self.cells, c => c.spill_runs());
        SwathStats {
            granules_read: self.source.num_granules(),
            blocks_read: self.blocks_read,
            pixels_total: self.pixels_total,
            pixels_used: self.pixels_used,
            pixels_qa_filtered: self.pixels_qa_filtered,
            pixels_nodata: self.pixels_nodata,
            pixels_bbox_filtered: self.pixels_bbox_filtered,
            peak_cells: self.peak_open,
            spill_runs,
            evicting: true,
            eviction_key: "scanline".into(),
        }
    }

    pub fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        if let Some(batch) = self.queued.pop_front() {
            return Ok(Some(batch));
        }
        if self.finished {
            return Ok(None);
        }
        let res = self.step();
        if res.is_err() {
            self.finished = true;
        }
        res
    }

    pub fn collect_all(&mut self) -> Result<Vec<RecordBatch>> {
        let mut out = Vec::new();
        while let Some(b) = self.next_batch()? {
            if b.num_rows > 0 || out.is_empty() {
                out.push(b);
            }
        }
        Ok(out)
    }

    fn step(&mut self) -> Result<Option<RecordBatch>> {
        if !std::mem::replace(&mut self.started, true) {
            with_swath_cells!(&mut self.cells, c => c.track_completion());
        }

        if !self.ending {
            while let Some(block) = self.source.next_chunk()? {
                self.blocks_read += 1;
                self.process_block(block)?;
                let bound = self.source.unread_bound();
                with_swath_cells!(&mut self.cells, c => c.complete_above(bound));
                self.retain_completed();
                if self.completed_len() >= EMIT_ROWS {
                    self.emitted = true;
                    return self.emit_completed();
                }
            }
            self.ending = true;
        }

        loop {
            let all =
                with_swath_cells!(&mut self.cells, c => c.close_while(|_| true, EMIT_ROWS)?.0);
            self.retain_completed();
            if all {
                self.finished = true;
            }
            if self.completed_len() > 0 || (all && !self.emitted) {
                self.emitted = true;
                return self.emit_completed();
            }
            if all {
                return Ok(None);
            }
        }
    }

    fn completed_len(&self) -> usize {
        with_swath_cells!(&self.cells, c => c.done.len())
    }

    fn retain_completed(&mut self) {
        let min_count = self.config.min_count.unwrap_or(0.0);
        match &mut self.cells {
            SwathCells::Continuous(c) => {
                for (_, _, cell, acc) in &mut c.done {
                    if !acc.candidates.is_empty() {
                        resolve(
                            std::mem::take(&mut acc.candidates),
                            acc.rule,
                            self.config.grid,
                            *cell,
                            |v, w| acc.inner.update_weighted(v, w),
                        );
                    }
                }
                c.done
                    .retain(|(_, _, _, acc)| acc.inner.count > 0.0 && acc.inner.count >= min_count);
            }
            SwathCells::Categorical(c) => {
                for (_, _, cell, acc) in &mut c.done {
                    if !acc.candidates.is_empty() {
                        resolve(
                            std::mem::take(&mut acc.candidates),
                            acc.rule,
                            self.config.grid,
                            *cell,
                            |v, w| acc.inner.update_weighted(v.round() as i64, w),
                        );
                    }
                }
                c.done.retain(|(_, _, _, acc)| {
                    acc.inner.total_count > 0.0 && acc.inner.total_count >= min_count
                });
            }
        }
    }

    fn process_block(&mut self, block: SwathBlock) -> Result<()> {
        let (data, offset, fp_mode) = self.source.data(block)?;
        let granule = &*data;
        let across = granule.across_track;
        let rows = block.row_end - block.row_start;
        let total_px = (rows * across) as u64;
        self.pixels_total += total_px;

        struct ValidPx {
            row: usize,
            col: usize,
            lon: f64,
            lat: f64,
            value: f64,
            bin: Bin,
            sweep_key: (u32, u32),
            nadir_dist: f64,
        }

        let mut valid_px = Vec::with_capacity(rows * across);
        for row in block.row_start - offset..block.row_end - offset {
            let sweep_key = (granule.granule_id, granule.scan_index(row + offset));
            for col in 0..across {
                let idx = row * across + col;
                let lon = granule.lons[idx];
                let lat = granule.lats[idx];
                let val = granule.values[idx];
                if !lon.is_finite() || !lat.is_finite() || !(-90.0..=90.0).contains(&lat) {
                    self.pixels_nodata += 1;
                    continue;
                }
                let qa = granule.qa.as_ref().map(|q| q[idx]);
                let qf = granule.qa_flags.as_ref().and_then(|f| f[idx]);
                match self.config.quality.check(val, qa, qf) {
                    QualityVerdict::Keep => {}
                    QualityVerdict::Nodata => {
                        self.pixels_nodata += 1;
                        continue;
                    }
                    QualityVerdict::Filtered => {
                        self.pixels_qa_filtered += 1;
                        continue;
                    }
                }
                if !is_point_in_bbox(wrap_lon(lon), lat, self.config.bbox) {
                    self.pixels_bbox_filtered += 1;
                    continue;
                }
                let bin = if self.config.composite.is_binned() {
                    let Some(t) = granule.pixel_time_ms(row, col) else {
                        self.pixels_nodata += 1;
                        continue;
                    };
                    self.config.composite.bin_start(t)
                } else {
                    0
                };
                valid_px.push(ValidPx {
                    row,
                    col,
                    lon: wrap_lon(lon),
                    lat,
                    value: val,
                    bin,
                    sweep_key,
                    nadir_dist: granule.nadir_distance(row, col),
                });
            }
        }
        self.pixels_used += valid_px.len() as u64;
        if valid_px.is_empty() {
            return Ok(());
        }

        let grid = self.config.grid;
        let resolutions = &self.resolutions;

        let fp_weight = self.config.footprint_weight;
        let parallel =
            valid_px.len() >= PARALLEL_PIXELS_MIN && rayon::current_thread_index().is_none();

        let map_slice = |pxs: &[ValidPx]| -> Result<Vec<PixelSample>> {
            let mut out = Vec::with_capacity(pxs.len() * resolutions.len());
            let mut scratch = Scratch::default();
            let mut shares: Vec<CellShare> = Vec::new();
            for px in pxs {
                match fp_mode {
                    FootprintMode::Center | FootprintMode::Auto => {
                        for (slot, &res) in resolutions.iter().enumerate() {
                            if let Some(cell) = grid.cell_at(px.lat, px.lon, res) {
                                out.push(PixelSample {
                                    corners: None,
                                    bin: px.bin,
                                    slot,
                                    cell,
                                    value: px.value,
                                    weight: 1.0,
                                    sweep_key: px.sweep_key,
                                    nadir_dist: px.nadir_dist,
                                });
                            }
                        }
                    }
                    FootprintMode::Polygon => {
                        let Some(poly) = footprint_at(granule, px.row, px.col, offset) else {
                            // Degenerate or boundary pixel falls back cleanly to single cell center.
                            for (slot, &res) in resolutions.iter().enumerate() {
                                if let Some(cell) = grid.cell_at(px.lat, px.lon, res) {
                                    out.push(PixelSample {
                                        corners: None,
                                        bin: px.bin,
                                        slot,
                                        cell,
                                        value: px.value,
                                        weight: 1.0,
                                        sweep_key: px.sweep_key,
                                        nadir_dist: px.nadir_dist,
                                    });
                                }
                            }
                            continue;
                        };
                        for (slot, &res) in resolutions.iter().enumerate() {
                            polygon_shares_into(grid, res, &poly, &mut scratch, &mut shares)
                                .map_err(|e| {
                                    DggsStreamError::InvalidParameter(format!(
                                        "footprint share error at ({}, {}): {e}",
                                        px.row, px.col
                                    ))
                                })?;
                            for s in &shares {
                                let w = match fp_weight {
                                    FootprintWeight::Area => s.area_m2,
                                    FootprintWeight::Fraction => s.fraction,
                                };
                                if w > 0.0 && w.is_finite() {
                                    out.push(PixelSample {
                                        corners: Some(std::array::from_fn(|i| {
                                            let p = poly.0[0].exterior().0[i];
                                            (p.x, p.y)
                                        })),
                                        bin: px.bin,
                                        slot,
                                        cell: s.cell,
                                        value: px.value,
                                        weight: w,
                                        sweep_key: px.sweep_key,
                                        nadir_dist: px.nadir_dist,
                                    });
                                }
                            }
                        }
                    }
                }
            }
            Ok(out)
        };

        let sample_chunks: Vec<Vec<PixelSample>> = if parallel {
            valid_px
                .par_chunks(64)
                .map(map_slice)
                .collect::<Result<Vec<_>>>()?
        } else {
            vec![map_slice(&valid_px)?]
        };

        let rule = self.config.overlap_rule;
        if fp_weight == FootprintWeight::Area {
            for sample in sample_chunks.iter().flatten() {
                let area = sample.corners.is_some();
                if self.area_units.is_some_and(|previous| previous != area) {
                    return Err(DggsStreamError::InvalidParameter(
                        "cannot mix square metres and unit-weighted centers in one scan; use footprint_weight='fraction' or footprint='center'".into()
                    ));
                }
                self.area_units = Some(area);
            }
        }
        let use_q = !self.config.quantiles.is_empty();
        let mut new_cells: Vec<(Bin, usize, u64)> = Vec::new();

        match &mut self.cells {
            SwathCells::Continuous(store) => {
                for s in sample_chunks.iter().flatten() {
                    let is_new = store.writer(s.bin).update(
                        s.slot,
                        s.cell,
                        || SwathContinuousAcc::empty(rule, use_q),
                        |acc| {
                            if let Some(candidate) = s.candidate(rule) {
                                acc.candidates.push(candidate);
                            } else {
                                acc.add(s.value, s.weight, s.sweep_key, s.nadir_dist, use_q)
                            }
                        },
                    );
                    if is_new {
                        new_cells.push((s.bin, s.slot, s.cell));
                    }
                }
            }
            SwathCells::Categorical(store) => {
                for s in sample_chunks.iter().flatten() {
                    let cls = s.value.round() as i64;
                    let is_new = store.writer(s.bin).update(
                        s.slot,
                        s.cell,
                        || SwathCategoricalAcc::empty(rule),
                        |acc| {
                            if let Some(candidate) = s.candidate(rule) {
                                acc.candidates.push(candidate);
                            } else {
                                acc.add(cls, s.weight, s.sweep_key, s.nadir_dist)
                            }
                        },
                    );
                    if is_new {
                        new_cells.push((s.bin, s.slot, s.cell));
                    }
                }
            }
        }

        if !new_cells.is_empty() {
            let source = &self.source;
            let keyed: Vec<(Bin, usize, u64, f64)> = if parallel && new_cells.len() >= 1024 {
                new_cells
                    .par_iter()
                    .map(|&(bin, slot, cell)| {
                        let (pc, cr2) = cell_bounding_sphere(grid, cell);
                        let last = source.last_possible_block(pc, cr2, bin);
                        (bin, slot, cell, -(last as f64))
                    })
                    .collect()
            } else {
                new_cells
                    .iter()
                    .map(|&(bin, slot, cell)| {
                        let (pc, cr2) = cell_bounding_sphere(grid, cell);
                        let last = source.last_possible_block(pc, cr2, bin);
                        (bin, slot, cell, -(last as f64))
                    })
                    .collect()
            };

            with_swath_cells!(&mut self.cells, store => {
                for (bin, slot, cell, key) in keyed {
                    store.push_key(bin, slot, cell, CellKeys { key, south_lat_upper: 0.0 });
                }
            });
        }

        with_swath_cells!(&mut self.cells, store => {
            store.spill_over_budget()?;
            self.peak_open = self.peak_open.max(store.open());
        });
        Ok(())
    }

    fn emit_completed(&mut self) -> Result<Option<RecordBatch>> {
        let mut batches = match &mut self.cells {
            SwathCells::Continuous(c) => {
                let done = std::mem::take(&mut c.done);
                build_continuous_batches(
                    &self.config,
                    &self.resolutions,
                    done,
                    self.projection.as_deref(),
                )?
            }
            SwathCells::Categorical(c) => {
                let done = std::mem::take(&mut c.done);
                build_categorical_batches(
                    &self.config,
                    &self.resolutions,
                    done,
                    self.projection.as_deref(),
                )?
            }
        };
        let first = batches.pop_front();
        self.queued.extend(batches);
        Ok(first)
    }
}

fn prepend_time_bins_and_project(
    batch: RecordBatch,
    bins: &[Bin],
    composite: CompositePeriod,
    full_schema: &ColumnSchema,
    projection: Option<&[usize]>,
) -> Result<RecordBatch> {
    if !composite.is_binned() {
        return Ok(batch);
    }
    let starts: Vec<i64> = bins.to_vec();
    let ends: Vec<i64> = bins.iter().map(|&s| composite.bin_end(s)).collect();
    let mut all_cols = Vec::with_capacity(2 + batch.columns.len());
    all_cols.push(ColumnArray::Int64 {
        values: starts,
        validity: None,
    });
    all_cols.push(ColumnArray::Int64 {
        values: ends,
        validity: None,
    });
    all_cols.extend(batch.columns);

    let (schema, columns) = match projection {
        None => (Arc::new(full_schema.clone()), all_cols),
        Some(indices) => {
            let mut opts: Vec<Option<ColumnArray>> = all_cols.into_iter().map(Some).collect();
            let cols = indices
                .iter()
                .map(|&i| {
                    opts.get_mut(i).and_then(Option::take).ok_or_else(|| {
                        DggsStreamError::InvalidParameter(format!(
                            "duplicate or out-of-bounds projected column index {i}"
                        ))
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            (Arc::new(full_schema.project(indices)?), cols)
        }
    };
    RecordBatch::try_new(schema, columns)
}

fn build_continuous_batches(
    config: &SwathConfig,
    resolutions: &[u8],
    mut done: Vec<(Bin, usize, u64, SwathContinuousAcc)>,
    projection: Option<&[usize]>,
) -> Result<VecDeque<RecordBatch>> {
    done.sort_unstable_by_key(|&(bin, slot, cell, _)| (bin, slot, cell));
    if done.is_empty() {
        let full = swath_output_schema(config);
        let schema = match projection {
            None => full,
            Some(idx) => full.project(idx)?,
        };
        let empty = RecordBatch::from_continuous_records_with(
            config.grid,
            &Default::default(),
            &[],
            &config.quantiles,
            if config.composite.is_binned() {
                None
            } else {
                projection
            },
        )?;
        let out = if config.composite.is_binned() {
            prepend_time_bins_and_project(
                empty,
                &[],
                config.composite,
                &swath_output_schema(config),
                projection,
            )?
        } else {
            empty
        };
        let _ = schema;
        return Ok(VecDeque::from([out]));
    }

    let full = swath_output_schema(config);
    let inner_proj = if config.composite.is_binned() {
        None
    } else {
        projection
    };
    let mut out = VecDeque::new();
    for chunk in done.chunks(EMIT_ROWS) {
        let bins: Vec<Bin> = chunk.iter().map(|&(b, ..)| b).collect();
        let records: Vec<MultiContinuousRecord> = chunk
            .iter()
            .map(|&(_, slot, cell, ref acc)| MultiContinuousRecord {
                cell_id: cell,
                resolution: resolutions[slot],
                accumulator: acc.inner.clone(),
            })
            .collect();
        let batch = RecordBatch::from_continuous_records_with(
            config.grid,
            &Default::default(),
            &records,
            &config.quantiles,
            inner_proj,
        )?;
        out.push_back(prepend_time_bins_and_project(
            batch,
            &bins,
            config.composite,
            &full,
            projection,
        )?);
    }
    Ok(out)
}

fn build_categorical_batches(
    config: &SwathConfig,
    resolutions: &[u8],
    mut done: Vec<(Bin, usize, u64, SwathCategoricalAcc)>,
    projection: Option<&[usize]>,
) -> Result<VecDeque<RecordBatch>> {
    done.sort_unstable_by_key(|&(bin, slot, cell, _)| (bin, slot, cell));
    if done.is_empty() {
        let empty = RecordBatch::from_categorical_wide_records_for(
            config.grid,
            &[],
            if config.composite.is_binned() {
                None
            } else {
                projection
            },
        )?;
        let out = if config.composite.is_binned() {
            prepend_time_bins_and_project(
                empty,
                &[],
                config.composite,
                &swath_output_schema(config),
                projection,
            )?
        } else {
            empty
        };
        return Ok(VecDeque::from([out]));
    }

    let full = swath_output_schema(config);
    let inner_proj = if config.composite.is_binned() {
        None
    } else {
        projection
    };
    let mut out = VecDeque::new();
    for chunk in done.chunks(EMIT_ROWS) {
        let bins: Vec<Bin> = chunk.iter().map(|&(b, ..)| b).collect();
        let records: Vec<MultiCategoricalRecord> = chunk
            .iter()
            .map(|&(_, slot, cell, ref acc)| MultiCategoricalRecord {
                cell_id: cell,
                resolution: resolutions[slot],
                accumulator: acc.inner.clone(),
            })
            .collect();
        let batch =
            RecordBatch::from_categorical_wide_records_for(config.grid, &records, inner_proj)?;
        out.push_back(prepend_time_bins_and_project(
            batch,
            &bins,
            config.composite,
            &full,
            projection,
        )?);
    }
    Ok(out)
}
