use std::sync::{Arc, Mutex};

use crate::aggregator::multi_horizon::{
    MultiContinuousRecord, MultiResolutionConfig, MultiScanHorizonStreamer, QuantilePlan,
    QuantileTarget, ScanPartition, SpectralFormula,
};
use crate::ffi::duckdb_c::*;
use crate::functions::bind_utils::{
    add_named_parameters, pad_cell_bbox_for_overlay, BindHelper, CommonRasterParams,
    ConcurrentRecordQueue, TableFunctionLocalData,
};
use crate::functions::partition_functions::{
    drain_continuous, parse_partition_param, write_partial_state_column, ScanRow,
    PARTIAL_STATE_COLUMN,
};
use crate::functions::raster_table::{self, add_geom_column, RasterTable, ScanContext};
use crate::grid::GridKind;
use crate::raster::mosaic::MosaicReader;
use dggs_stream_core::aggregator::output_policy::{ContinuousStats, OutputPolicy};

use dggs_stream_core::columnar::ground_area::{ground_area_schema, GroundAreaBatchReader};
use dggs_stream_core::columnar::multiband::{resolve_bands, wide_schema, MultiBandBatchReader};
use dggs_stream_core::columnar::{
    continuous_output_columns, ArrowDataType, ColumnArray, OutputColumn,
};
use dggs_stream_core::raster::mosaic::check_vrt_bands;

/// User-data bound during table function query compilation
pub struct ContinuousRasterBindData {
    pub common: CommonRasterParams,
    pub bands: Option<Vec<usize>>,
    pub ground_area: bool,
    pub spectral_formula: Option<SpectralFormula>,
    pub min_count: Option<f64>,
    pub min_mean: Option<f64>,
    pub max_mean: Option<f64>,
    pub quantiles: Vec<QuantileTarget>,
    /// `partition`: scan one partition of a plan, adding a `partial_state` column.
    pub partition: Option<ScanPartition>,
}

/// Global scan state holding the streaming multi-core horizon aggregator and concurrent batch queue
pub enum ContinuousRasterGlobalData {
    Single(Box<SingleBandGlobal>),
    Wide(Box<Mutex<MultiBandBatchReader>>),
    GroundArea(Box<GroundAreaGlobal>),
}

/// A ground-area scan and, for a partitioned one, the reader's batch column behind each
/// output column (the reader also outputs the merge keys and appends `partial_state`).
pub struct GroundAreaGlobal {
    pub reader: Mutex<GroundAreaBatchReader>,
    pub columns: Option<Vec<usize>>,
}

pub struct SingleBandGlobal {
    pub grid: GridKind,
    pub streamer: Mutex<MultiScanHorizonStreamer>,
    pub record_queue: ConcurrentRecordQueue<ScanRow<MultiContinuousRecord>>,
    pub projected_columns: Vec<usize>,
    pub quantiles: Vec<QuantileTarget>,
    pub emit_geom: bool,
    /// Column index of `partial_state` for a partitioned scan.
    pub partial_state_column: Option<usize>,
    /// NoData policy and value, and decimal rounding, of the values written.
    pub policy: OutputPolicy,
}

/// Thread-local state for parallel DuckDB execution threads (scratch buffers for hex string and WKB encoding)
pub type ContinuousRasterLocalData = TableFunctionLocalData;

/// Write one statistic of every row; a cell without samples and without a NoData value
/// is NULL.
///
/// # Safety
/// `writer` wraps a live output chunk whose column `out_idx` is DOUBLE, with room for
/// `stats.len()` rows, and nothing else accesses that vector meanwhile.
unsafe fn fill_optional<T>(
    writer: &mut crate::functions::ChunkWriter,
    out_idx: usize,
    stats: &[T],
    value: impl Fn(&T) -> Option<f64>,
) {
    // SAFETY: forwards this function's contract to `fill_column` and `set_null`.
    unsafe {
        writer.fill_column(
            out_idx,
            stats.len(),
            stats.iter().map(|s| value(s).unwrap_or(0.0)),
        );
        for (row, s) in stats.iter().enumerate() {
            if value(s).is_none() {
                writer.set_null(out_idx, row);
            }
        }
    }
}

pub(crate) fn add_batch_columns(
    bind: &BindHelper,
    schema: dggs_stream_core::columnar::ColumnSchema,
    emit_geom: bool,
) {
    for field in schema.fields {
        let ty = match field.data_type {
            ArrowDataType::UInt64 => DuckDBType::UBigInt,
            ArrowDataType::UInt8 => DuckDBType::UTinyInt,
            ArrowDataType::Utf8 => DuckDBType::Varchar,
            ArrowDataType::Binary => DuckDBType::Blob,
            ArrowDataType::Float64 => DuckDBType::Double,
            ArrowDataType::Int64 => DuckDBType::BigInt,
            _ => unreachable!("ground-area or wide schema"),
        };
        bind.add_result_column(&field.name, ty);
    }
    if emit_geom {
        // SAFETY: the bind callback owns the live bind info.
        unsafe { add_geom_column(bind) };
    }
}

/// First quantile column: right after `wkb`, or after `geom` when emitted.
fn quantile_start_column(emit_geom: bool) -> usize {
    if emit_geom {
        11
    } else {
        10
    }
}

/// Named parameters of the continuous scans beyond the common raster parameters.
pub(crate) const CONTINUOUS_PARAMS: &[(&str, duckdb_type)] = &[
    ("ground_area", DuckDBType::Boolean),
    ("bands", DuckDBType::Varchar),
    // Accepted and ignored: older queries pass it, and the scan sizes its own windows.
    ("chunk_size", DuckDBType::BigInt),
    ("formula", DuckDBType::Varchar),
    ("nir_band", DuckDBType::BigInt),
    ("red_band", DuckDBType::BigInt),
    ("green_band", DuckDBType::BigInt),
    ("blue_band", DuckDBType::BigInt),
    ("swir_band", DuckDBType::BigInt),
    ("min_count", DuckDBType::Double),
    ("min_mean", DuckDBType::Double),
    ("max_mean", DuckDBType::Double),
    ("geom", DuckDBType::Boolean),
    ("quantiles", DuckDBType::Varchar),
    ("percentiles", DuckDBType::Varchar),
    ("partition", DuckDBType::Varchar),
];

/// `h3_raster_continuous_aggregate`: per-cell mean/stddev/count/min/max/sum
/// and optional quantiles over a continuous raster.
pub(crate) struct ContinuousTable;

impl RasterTable for ContinuousTable {
    type Bind = ContinuousRasterBindData;
    type Global = ContinuousRasterGlobalData;

    const NAMES: &'static [&'static str] =
        &["h3_raster_continuous_aggregate", "h3_raster_continuous"];
    const FUNCTION: &'static str = "h3_raster_continuous_aggregate";
    const MISSING_BIND_DATA: &'static str = "Missing bind data in init";

    unsafe fn register_named_parameters(tf: duckdb_table_function) {
        // SAFETY: `tf` is a live, unregistered table function (caller contract).
        unsafe { add_named_parameters(tf, CONTINUOUS_PARAMS) }
    }

    unsafe fn bind(
        bind: &BindHelper,
        common: CommonRasterParams,
    ) -> Option<ContinuousRasterBindData> {
        let (nir, red, green, blue, swir) = (
            bind.parse_band("nir_band", 4)?,
            bind.parse_band("red_band", 3)?,
            bind.parse_band("green_band", 2)?,
            bind.parse_band("blue_band", 1)?,
            bind.parse_band("swir_band", 6)?,
        );
        let spectral_formula = match bind.get_named_string("formula") {
            None => None,
            Some(name) => {
                let formula = SpectralFormula::parse(&name, nir, red, green, blue, swir);
                if formula.is_none() {
                    bind.set_error(&format!(
                        "Invalid formula '{name}': expected ndvi, ndwi, nbr or evi"
                    ));
                    return None;
                }
                formula
            }
        };
        if let Some(formula) = spectral_formula {
            if let Err(e) = check_vrt_bands(&common.file_path, &formula.bands()) {
                bind.set_error(&e.to_string());
                return None;
            }
        }

        let min_count = bind.get_named_double("min_count");
        let min_mean = bind.get_named_double("min_mean");
        let max_mean = bind.get_named_double("max_mean");

        let mut quantiles = Vec::new();
        let q_param_val = bind
            .get_named_string("quantiles")
            .or_else(|| bind.get_named_string("percentiles"));
        if let Some(s) = q_param_val {
            match QuantileTarget::parse_list(&s) {
                Ok(q_targets) => quantiles = q_targets,
                Err(e) => {
                    bind.set_error(&format!("Invalid quantiles parameter: {}", e));
                    return None;
                }
            }
        }

        let partition = match parse_partition_param(bind) {
            Ok(p) => p,
            Err(e) => {
                bind.set_error(&format!("Invalid partition parameter: {e}"));
                return None;
            }
        };
        if partition.is_some() && !quantiles.is_empty() {
            bind.set_error(
                "partition cannot be combined with quantiles: merged cells carry no sketches",
            );
            return None;
        }

        let ground_area = bind.get_named_bool("ground_area").unwrap_or(false);
        let bands = if ground_area {
            use dggs_stream_core::transfer::TransferMode;
            if !matches!(
                common.execution.transfer,
                TransferMode::AssignCenters | TransferMode::OVERLAY | TransferMode::Auto
            ) {
                bind.set_error("ground_area requires center assignment or weighted overlay without mass_preserve");
                return None;
            }
            if common.resolved_paths.len() != 1
                || bind.get_named_string("bands").is_some()
                || bind.get_named_string("formula").is_some()
            {
                bind.set_error(
                    "ground_area requires one single-band raster without bands or formulas",
                );
                return None;
            }
            if partition.is_some()
                && !matches!(
                    common.execution.transfer,
                    TransferMode::AssignCenters | TransferMode::Auto
                )
            {
                bind.set_error("ground_area partitions require center assignment: ground-area overlay has no partial states");
                return None;
            }
            add_batch_columns(
                bind,
                ground_area_schema(common.grid, true),
                common.emit_geom,
            );
            for target in &quantiles {
                bind.add_result_column(target.column_name(), DuckDBType::Double);
            }
            if partition.is_some() {
                bind.add_result_column(PARTIAL_STATE_COLUMN, DuckDBType::Blob);
            }
            None
        } else if let Some(selector) = bind.get_named_string("bands") {
            if bind.get_named_int("band").is_some()
                || bind.get_named_string("formula").is_some()
                || partition.is_some()
                || min_count.is_some()
                || min_mean.is_some()
                || max_mean.is_some()
                || matches!(
                    common.execution.transfer,
                    dggs_stream_core::transfer::TransferMode::Interpolate(_)
                )
            {
                bind.set_error("bands requires center assignment or overlay and cannot be combined with band, formula, partition or single-band filters");
                return None;
            }
            let bands = match resolve_bands(
                &common.resolved_paths,
                &selector,
                common.remote_source_factory.as_ref(),
            )
            .and_then(|bands| check_vrt_bands(&common.file_path, &bands).map(|()| bands))
            {
                Ok(bands) => bands,
                Err(e) => {
                    bind.set_error(&e.to_string());
                    return None;
                }
            };
            add_batch_columns(
                bind,
                wide_schema(common.grid, &bands, &quantiles),
                common.emit_geom,
            );
            Some(bands)
        } else {
            bind.add_result_column(common.grid.index_column_name(), DuckDBType::UBigInt);
            bind.add_result_column(common.grid.hex_column_name(), DuckDBType::Varchar);
            bind.add_result_column("mean", DuckDBType::Double);
            bind.add_result_column("stddev", DuckDBType::Double);
            bind.add_result_column("count", DuckDBType::Double);
            bind.add_result_column("min", DuckDBType::Double);
            bind.add_result_column("max", DuckDBType::Double);
            bind.add_result_column("sum", DuckDBType::Double);
            bind.add_result_column("resolution", DuckDBType::UTinyInt);
            bind.add_result_column("wkb", DuckDBType::Blob);
            if common.emit_geom {
                // SAFETY: `bind` wraps the live bind info (caller contract).
                unsafe { add_geom_column(bind) };
            }
            for target in &quantiles {
                bind.add_result_column(target.column_name(), DuckDBType::Double);
            }
            if partition.is_some() {
                bind.add_result_column(PARTIAL_STATE_COLUMN, DuckDBType::Blob);
            }

            None
        };
        Some(ContinuousRasterBindData {
            ground_area,
            bands,
            common,
            spectral_formula,
            min_count,
            min_mean,
            max_mean,
            quantiles,
            partition,
        })
    }

    fn common(bind: &ContinuousRasterBindData) -> &CommonRasterParams {
        &bind.common
    }

    fn init(
        bind: &ContinuousRasterBindData,
        mosaic: Arc<MosaicReader>,
        projected_columns: Vec<usize>,
        mut config: MultiResolutionConfig,
    ) -> Result<ContinuousRasterGlobalData, String> {
        config.apply_scale_offset = bind.common.scale_offset;
        config.spectral_formula = bind.spectral_formula;
        config.min_count = bind.min_count;
        config.min_mean = bind.min_mean;
        config.max_mean = bind.max_mean;
        if bind.ground_area {
            config.quantiles = bind.quantiles.clone();
            if bind.partition.is_some() {
                config.partition = bind.partition.clone();
            }
            if bind.common.bbox_from_cell {
                let mode = config.transfer.resolve_for_ground_area(&mosaic, &config);
                pad_cell_bbox_for_overlay(&mosaic, &mut config, mode);
            }
            let (projection, columns) = ground_area_projection(
                projected_columns,
                7,
                bind.common.emit_geom,
                bind.partition.is_some(),
            );
            let reader = GroundAreaBatchReader::open_mosaic(
                mosaic,
                &config,
                projection,
                get_vector_size(),
                None,
            )
            .map_err(|e| e.to_string())?;
            return Ok(ContinuousRasterGlobalData::GroundArea(Box::new(
                GroundAreaGlobal {
                    reader: Mutex::new(reader),
                    columns,
                },
            )));
        }
        if let Some(bands) = &bind.bands {
            config.quantiles = bind.quantiles.clone();
            if bind.common.bbox_from_cell {
                let mode = config.transfer.resolve_for_multiband(&mosaic, &config);
                pad_cell_bbox_for_overlay(&mosaic, &mut config, mode);
            }
            let [tile] = mosaic.tiles.as_slice() else {
                return Err("bands requires one input raster".into());
            };
            let mut projection = without_row_id(projected_columns);
            if bind.common.emit_geom {
                let geom = wide_schema(config.grid, bands, &config.quantiles)
                    .fields
                    .len();
                for col in &mut projection {
                    if *col == geom {
                        *col = 3;
                    }
                } // geom uses WKB bytes.
            }
            let reader = MultiBandBatchReader::open(
                tile.reader.clone(),
                &config,
                bands,
                Some(&projection),
                get_vector_size(),
                None,
            )
            .map_err(|e| e.to_string())?;
            return Ok(ContinuousRasterGlobalData::Wide(Box::new(Mutex::new(
                reader,
            ))));
        }
        // Build per-cell sketches only if the query selects a quantile column;
        // DuckDB includes filter columns in the projection, so WHERE clauses on
        // quantiles still get them.
        let q_start_col = quantile_start_column(bind.common.emit_geom);
        let q_end_col = q_start_col + bind.quantiles.len();
        if projected_columns
            .iter()
            .any(|c| (q_start_col..q_end_col).contains(c))
        {
            config.quantiles = bind.quantiles.clone();
        }
        config.partition = bind.partition.clone();
        if bind.common.bbox_from_cell {
            let mode = config.transfer.resolve_for_mosaic(&mosaic, &config, false);
            pad_cell_bbox_for_overlay(&mosaic, &mut config, mode);
        }
        let policy = config.output_policy();

        let streamer = MultiScanHorizonStreamer::new_mosaic(mosaic, &config)
            .map_err(|e| format!("Failed to initialize multi-streamer: {}", e))?;

        Ok(ContinuousRasterGlobalData::Single(Box::new(
            SingleBandGlobal {
                policy,
                grid: bind.common.grid,
                streamer: Mutex::new(streamer),
                record_queue: ConcurrentRecordQueue::new(),
                projected_columns,
                quantiles: bind.quantiles.clone(),
                emit_geom: bind.common.emit_geom,
                partial_state_column: bind.partition.as_ref().map(|_| q_end_col),
            },
        )))
    }

    unsafe fn scan(global: &ContinuousRasterGlobalData, ctx: &mut ScanContext<'_>) {
        // SAFETY: `ctx` carries the live scan handles (caller contract). `writer` wraps
        // the output chunk, whose columns follow `projected_columns` in order, and each
        // arm writes values of exactly the physical type that column was declared with
        // at bind time (see the column map).
        unsafe {
            let global = match global {
                ContinuousRasterGlobalData::Wide(reader) => {
                    scan_columns(reader, None, ctx);
                    return;
                }
                ContinuousRasterGlobalData::GroundArea(global) => {
                    scan_columns(&global.reader, global.columns.as_deref(), ctx);
                    return;
                }
                ContinuousRasterGlobalData::Single(single) => single,
            };
            let proj_cols = &global.projected_columns;
            let Some((batch, mut writer)) = ctx.next_batch(
                &global.record_queue,
                &global.streamer,
                proj_cols,
                |s, max_rows, f| {
                    drain_continuous(s, max_rows, global.partial_state_column.is_some(), f)
                },
            ) else {
                return;
            };

            let batch_len = batch.len();
            let q_start_col = quantile_start_column(global.emit_geom);
            let output_columns = continuous_output_columns(global.grid, &global.quantiles);
            let base_columns = output_columns.len() - global.quantiles.len();
            let geom_column = base_columns;
            let role_at = |col: usize| {
                if col < base_columns {
                    output_columns.get(col).map(|column| column.role)
                } else if col >= q_start_col {
                    let target = col - q_start_col;
                    if target < global.quantiles.len() {
                        output_columns
                            .get(base_columns + target)
                            .map(|column| column.role)
                    } else {
                        None
                    }
                } else {
                    None
                }
            };
            let mut out_idx_wkb: Option<usize> = None;
            let mut out_idx_geom: Option<usize> = None;
            let mut out_idx_state: Option<usize> = None;

            // Evaluate every projected quantile column with one sketch sweep
            // per cell, rather than one sweep per (cell, column).
            let mut q_targets: Vec<usize> = proj_cols
                .iter()
                .filter_map(|&c| match role_at(c) {
                    Some(OutputColumn::Quantile(target)) => Some(target),
                    _ => None,
                })
                .collect();
            q_targets.sort_unstable();
            q_targets.dedup();
            let q_values: Vec<Vec<f64>> = if q_targets.is_empty() {
                Vec::new()
            } else {
                let plan = QuantilePlan::new(q_targets.iter().map(|&i| &global.quantiles[i]));
                let mut columns: Vec<Vec<f64>> = (0..plan.len())
                    .map(|_| Vec::with_capacity(batch_len))
                    .collect();
                let mut row = Vec::with_capacity(plan.len());
                for r in batch.iter() {
                    plan.evaluate_into(&r.accumulator, &mut row);
                    for (column, &v) in columns.iter_mut().zip(&row) {
                        column.push(v);
                    }
                }
                columns
            };

            let policy = global.policy;
            let stats: Vec<ContinuousStats> = batch
                .iter()
                .map(|r| policy.continuous(&r.accumulator))
                .collect();
            for (out_idx, &orig_col) in proj_cols.iter().enumerate() {
                if Some(orig_col) == global.partial_state_column {
                    out_idx_state = Some(out_idx);
                    continue;
                }
                if global.emit_geom && orig_col == geom_column {
                    out_idx_geom = Some(out_idx);
                    continue;
                }
                match role_at(orig_col) {
                    Some(OutputColumn::CellIndex) => {
                        writer.fill_column(out_idx, batch_len, batch.iter().map(|r| r.cell_id))
                    }
                    Some(OutputColumn::CellHex) => writer.write_hex_column(
                        out_idx,
                        batch.iter().map(|r| &r.cell_id),
                        ctx.hex_buf,
                    ),
                    Some(OutputColumn::Mean) => {
                        fill_optional(&mut writer, out_idx, &stats, |s| s.mean)
                    }
                    Some(OutputColumn::Stddev) => {
                        fill_optional(&mut writer, out_idx, &stats, |s| s.stddev)
                    }
                    Some(OutputColumn::SampleCount) => writer.fill_column(
                        out_idx,
                        batch_len,
                        batch.iter().map(|r| r.accumulator.count),
                    ),
                    Some(OutputColumn::Min) => {
                        fill_optional(&mut writer, out_idx, &stats, |s| s.min)
                    }
                    Some(OutputColumn::Max) => {
                        fill_optional(&mut writer, out_idx, &stats, |s| s.max)
                    }
                    Some(OutputColumn::Sum) => {
                        writer.fill_column(out_idx, batch_len, stats.iter().map(|s| s.sum))
                    }
                    Some(OutputColumn::Resolution) => {
                        writer.fill_column(out_idx, batch_len, batch.iter().map(|r| r.resolution))
                    }
                    Some(OutputColumn::Wkb) => out_idx_wkb = Some(out_idx),
                    Some(OutputColumn::Quantile(target)) => {
                        if let Ok(slot) = q_targets.binary_search(&target) {
                            let values: Vec<Option<f64>> = batch
                                .iter()
                                .zip(&q_values[slot])
                                .map(|(r, &q)| policy.derived(r.accumulator.count, q))
                                .collect();
                            fill_optional(&mut writer, out_idx, &values, |v| *v);
                        }
                    }
                    _ => {}
                }
            }

            writer.write_wkb_and_geom_columns_for(
                global.grid,
                out_idx_wkb,
                out_idx_geom,
                batch.iter().map(|r| &r.cell_id),
                ctx.wkb_buf,
            );
            if let Some(col) = out_idx_state {
                write_partial_state_column(&writer, col, &batch);
            }

            writer.set_size(batch_len);
        }
    }
}

/// Write a projected wide batch to the matching bound DuckDB vectors.
///
/// # Safety
/// The callback owns the live output chunk with the schema declared at bind.
/// DuckDB 1.2.0 asks for only its synthetic row-ID column (`u64::MAX`) when a
/// query needs no data columns, as in `COUNT(*)`. Batch readers validate indices
/// against their schema, so drop it: an empty projection still yields batches
/// that carry their row counts.
/// The reader projection of a ground-area scan's bound columns and, for a partitioned
/// scan, the reader's batch column behind each output column.
///
/// The bound columns are the schema with WKB at `wkb`, then the optional DuckDB geometry
/// (the same bytes as WKB), then any quantiles or `partial_state` for a partition (the two
/// are never combined). The reader has no geometry column, so quantiles sit one lower
/// there. It needs the
/// merge keys (index 0 and resolution 2) and appends `partial_state` itself.
pub(crate) fn ground_area_projection(
    projected_columns: Vec<usize>,
    wkb: usize,
    emit_geom: bool,
    partitioned: bool,
) -> (Vec<usize>, Option<Vec<usize>>) {
    let mut projection = without_row_id(projected_columns);
    let geom = emit_geom.then_some(wkb + 1);
    let state = partitioned.then_some(wkb + 1 + usize::from(emit_geom));
    let mut columns = None;
    if state.is_some() {
        let mut order = Vec::with_capacity(projection.len());
        let mut read = Vec::with_capacity(projection.len() + 2);
        let mut state_outputs = Vec::new();
        for (out, &col) in projection.iter().enumerate() {
            if Some(col) == state {
                state_outputs.push(out);
                order.push(usize::MAX);
            } else {
                order.push(read.len());
                read.push(col);
            }
        }
        for key in [0, 2] {
            if !read.contains(&key) {
                read.push(key);
            }
        }
        for out in state_outputs {
            order[out] = read.len();
        }
        projection = read;
        columns = Some(order);
    }
    for col in &mut projection {
        match geom {
            Some(geom) if *col == geom => *col = wkb,
            Some(geom) if *col > geom => *col -= 1,
            _ => {}
        }
    }
    (projection, columns)
}

fn without_row_id(projected_columns: Vec<usize>) -> Vec<usize> {
    projected_columns
        .into_iter()
        .filter(|&col| col != u64::MAX as usize)
        .collect()
}

/// Output column `i` is batch column `columns[i]` when `columns` is set, else batch
/// column `i`.
pub(crate) unsafe fn scan_columns<I>(
    reader: &Mutex<I>,
    columns: Option<&[usize]>,
    ctx: &ScanContext<'_>,
) where
    I: Iterator<Item = crate::error::Result<dggs_stream_core::columnar::RecordBatch>>,
{
    // SAFETY: types and order follow the bound projection and the reader caps rows at DuckDB's vector size.
    unsafe {
        let batch = match reader.lock().unwrap_or_else(|e| e.into_inner()).next() {
            None => {
                duckdb_data_chunk_set_size(ctx.output, 0);
                return;
            }
            Some(Err(e)) => {
                ctx.fail(&e.to_string());
                return;
            }
            Some(Ok(batch)) => batch,
        };
        let mut writer = crate::functions::ChunkWriter::new(ctx.output);
        let batch_columns = match columns {
            None => batch.columns,
            Some(order) => {
                let mut taken: Vec<_> = batch.columns.into_iter().map(Some).collect();
                order
                    .iter()
                    .map(|&c| taken[c].take().expect("each batch column is output once"))
                    .collect()
            }
        };
        for (i, col) in batch_columns.into_iter().enumerate() {
            match col {
                ColumnArray::Float64 { values, validity } => {
                    writer.fill_column(i, batch.num_rows, values);
                    if let Some(valid) = validity {
                        for (r, ok) in valid.into_iter().enumerate() {
                            if !ok {
                                writer.set_null(i, r);
                            }
                        }
                    }
                }
                ColumnArray::UInt64 { values, .. } => writer.fill_column(i, batch.num_rows, values),
                ColumnArray::Int64 { values, .. } => writer.fill_column(i, batch.num_rows, values),
                ColumnArray::UInt8 { values, .. } => writer.fill_column(i, batch.num_rows, values),
                ColumnArray::Utf8 { values, .. } => {
                    for (r, s) in values.iter().enumerate() {
                        writer.set_string(i, r, s);
                    }
                }
                ColumnArray::Binary { values, .. } => {
                    for (r, b) in values.iter().enumerate() {
                        if b.is_empty() {
                            writer.set_null(i, r);
                        } else {
                            writer.set_string_bytes(i, r, b);
                        }
                    }
                }
                _ => unreachable!("ground-area or wide schema"),
            }
        }
        writer.set_size(batch.num_rows);
    }
}

/// `a5_raster_continuous_aggregate`: per-cell statistics over an A5 pentagon grid.
pub(crate) struct A5ContinuousTable;

impl RasterTable for A5ContinuousTable {
    type Bind = ContinuousRasterBindData;
    type Global = ContinuousRasterGlobalData;

    const NAMES: &'static [&'static str] = &[
        "a5_raster_continuous_aggregate",
        "a5_raster_continuous",
        "read_raster_a5",
        "raster_to_a5",
        "raster_a5",
    ];
    const FUNCTION: &'static str = "a5_raster_continuous_aggregate";
    const MISSING_BIND_DATA: &'static str = "Missing bind data in init";
    const DEFAULT_GRID: GridKind = GridKind::A5;

    unsafe fn register_named_parameters(tf: duckdb_table_function) {
        // SAFETY: forwarded with the same contract.
        unsafe { ContinuousTable::register_named_parameters(tf) }
    }

    unsafe fn bind(
        bind: &BindHelper,
        common: CommonRasterParams,
    ) -> Option<ContinuousRasterBindData> {
        // SAFETY: forwarded with the same contract.
        unsafe { ContinuousTable::bind(bind, common) }
    }

    fn common(bind: &ContinuousRasterBindData) -> &CommonRasterParams {
        ContinuousTable::common(bind)
    }

    fn init(
        bind: &ContinuousRasterBindData,
        mosaic: Arc<MosaicReader>,
        projected_columns: Vec<usize>,
        config: MultiResolutionConfig,
    ) -> Result<ContinuousRasterGlobalData, String> {
        ContinuousTable::init(bind, mosaic, projected_columns, config)
    }

    unsafe fn scan(global: &ContinuousRasterGlobalData, ctx: &mut ScanContext<'_>) {
        // SAFETY: forwarded with the same contract.
        unsafe { ContinuousTable::scan(global, ctx) }
    }
}

/// Declare a [`RasterTable`] that is [`ContinuousTable`] with another default grid.
macro_rules! grid_continuous_table {
    ($(#[$doc:meta])* $table:ident, $grid:expr, $function:literal, [$($alias:literal),+ $(,)?]) => {
        $(#[$doc])*
        pub(crate) struct $table;

        impl RasterTable for $table {
            type Bind = ContinuousRasterBindData;
            type Global = ContinuousRasterGlobalData;

            const NAMES: &'static [&'static str] = &[$function, $($alias),+];
            const FUNCTION: &'static str = $function;
            const MISSING_BIND_DATA: &'static str = "Missing bind data in init";
            const DEFAULT_GRID: GridKind = $grid;

            unsafe fn register_named_parameters(tf: duckdb_table_function) {
                // SAFETY: forwarded with the same contract.
                unsafe { ContinuousTable::register_named_parameters(tf) }
            }

            unsafe fn bind(bind: &BindHelper, common: CommonRasterParams) -> Option<ContinuousRasterBindData> {
                // SAFETY: forwarded with the same contract.
                unsafe { ContinuousTable::bind(bind, common) }
            }

            fn common(bind: &ContinuousRasterBindData) -> &CommonRasterParams {
                ContinuousTable::common(bind)
            }

            fn init(
                bind: &ContinuousRasterBindData,
                mosaic: Arc<MosaicReader>,
                projected_columns: Vec<usize>,
                config: MultiResolutionConfig,
            ) -> Result<ContinuousRasterGlobalData, String> {
                ContinuousTable::init(bind, mosaic, projected_columns, config)
            }

            unsafe fn scan(global: &ContinuousRasterGlobalData, ctx: &mut ScanContext<'_>) {
                // SAFETY: forwarded with the same contract.
                unsafe { ContinuousTable::scan(global, ctx) }
            }
        }
    };
}

grid_continuous_table!(
    /// `s2_raster_continuous_aggregate`: the continuous aggregation over Google S2 cells.
    S2ContinuousTable,
    GridKind::S2,
    "s2_raster_continuous_aggregate",
    [
        "s2_raster_continuous",
        "read_raster_s2",
        "raster_to_s2",
        "raster_s2",
    ]
);
grid_continuous_table!(
    /// `healpix_raster_continuous_aggregate`: the continuous aggregation over HEALPix cells.
    HealpixContinuousTable,
    GridKind::Healpix,
    "healpix_raster_continuous_aggregate",
    [
        "healpix_raster_continuous",
        "read_raster_healpix",
        "raster_to_healpix",
        "raster_healpix",
    ]
);

/// Bind callback: parses input arguments, defines output columns, and returns bind data
///
/// # Safety
/// `info` must be the valid bind info DuckDB passes to this callback.
pub unsafe extern "C" fn h3_continuous_bind(info: duckdb_bind_info) {
    // SAFETY: forwarded with the same contract.
    unsafe { raster_table::bind::<ContinuousTable>(info) }
}

/// Global init callback: opens the raster mosaic and starts the streaming horizon aggregator
///
/// # Safety
/// `info` must be the valid init info DuckDB passes to this callback.
pub unsafe extern "C" fn h3_continuous_init(info: duckdb_init_info) {
    // SAFETY: forwarded with the same contract.
    unsafe { raster_table::init::<ContinuousTable>(info) }
}

/// Thread-local init callback for multi-threaded parallel DuckDB execution
///
/// # Safety
/// `info` must be the valid init info DuckDB passes to this callback.
pub unsafe extern "C" fn h3_continuous_init_local(info: duckdb_init_info) {
    // SAFETY: forwarded with the same contract.
    unsafe { raster_table::init_local(info) }
}

/// Scan callback: streaming vector emission with projection pushdown
///
/// # Safety
/// `info` and `output` must be the handles DuckDB passes to this scan
/// callback, with `output` laid out as the columns declared at bind time.
pub unsafe extern "C" fn h3_continuous_scan(info: duckdb_function_info, output: duckdb_data_chunk) {
    // SAFETY: forwarded with the same contract.
    unsafe { raster_table::scan::<ContinuousTable>(info, output) }
}

/// Register `h3_raster_continuous_aggregate` and `h3_raster_continuous` table functions
///
/// # Safety
/// `con` must be a valid, open DuckDB connection.
pub unsafe fn register_table_function(con: duckdb_connection) -> Result<(), String> {
    // SAFETY: forwarded with the same contract.
    unsafe {
        raster_table::register::<ContinuousTable>(con)?;
        raster_table::register::<A5ContinuousTable>(con)?;
        raster_table::register::<S2ContinuousTable>(con)?;
        raster_table::register::<HealpixContinuousTable>(con)?;
        raster_table::register::<crate::functions::raster_to_cells::RasterToCellsTable>(con)
    }
}
