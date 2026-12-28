use std::sync::{Arc, Mutex};

use crate::aggregator::multi_horizon::{
    CategoricalLongCursor, CategoricalLongRow, MultiCategoricalHorizonStreamer,
    MultiCategoricalRecord, MultiResolutionConfig, ScanPartition,
};
use crate::aggregator::remap::CategoryRemapper;
use crate::ffi::duckdb_c::*;
use crate::ffi::get_vector_size;
use crate::functions::bind_utils::{
    add_named_parameters, pad_cell_bbox_for_overlay, BindHelper, ChunkWriter, CommonRasterParams,
    ConcurrentRecordQueue, TableFunctionLocalData,
};
use crate::functions::partition_functions::{
    drain_categorical, parse_partition_param, write_partial_state_column, ScanRow,
    PARTIAL_STATE_COLUMN,
};
use crate::functions::raster_table::{self, add_geom_column, RasterTable, ScanContext};
use crate::functions::table_function::{
    add_batch_columns, ground_area_projection, scan_columns, GroundAreaGlobal,
};
use crate::grid::GridKind;
use crate::raster::mosaic::MosaicReader;
use dggs_stream_core::aggregator::output_policy::OutputPolicy;
use dggs_stream_core::columnar::ground_area::{
    categorical_ground_area_schema, GroundAreaBatchReader,
};
use dggs_stream_core::columnar::{
    categorical_long_output_columns, categorical_wide_output_columns, OutputColumn,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CategoricalOutputFormat {
    Wide,
    Long,
}

pub struct CategoricalRasterBindData {
    pub common: CommonRasterParams,
    pub format: CategoricalOutputFormat,
    pub min_count: Option<f64>,
    pub min_majority_fraction: Option<f64>,
    pub remapper: Option<Arc<CategoryRemapper>>,
    /// `histogram`, `histogram_weight` and `histogram_normalize`: what the `histogram`
    /// column holds (see `dggs_stream_core::histogram`).
    pub histogram: Option<dggs_stream_core::histogram::HistogramSpec>,
    /// `partition`: scan one partition of a plan (wide format), adding `partial_state`.
    pub partition: Option<ScanPartition>,
    /// `ground_area`: weigh classes by WGS84 pixel area (`categorical_ground_area_schema`).
    pub ground_area: bool,
}

/// Global scan state: the categorical horizon scan, or a categorical ground-area scan.
pub enum CategoricalRasterGlobalData {
    Horizon(Box<CategoricalHorizonGlobal>),
    GroundArea(Box<GroundAreaGlobal>),
}

pub struct CategoricalHorizonGlobal {
    pub grid: GridKind,
    pub streamer: Mutex<MultiCategoricalHorizonStreamer>,
    pub record_queue: ConcurrentRecordQueue<ScanRow<MultiCategoricalRecord>>,
    pub format: CategoricalOutputFormat,
    pub projected_columns: Vec<usize>,
    /// Long format: the one cell currently being expanded into rows.
    pub long_cursor: Mutex<CategoricalLongCursor>,
    pub emit_geom: bool,
    /// Column index of `partial_state` for a partitioned scan.
    pub partial_state_column: Option<usize>,
    /// NoData policy and value, and decimal rounding, of the values written.
    pub policy: OutputPolicy,
    /// The histogram asked for; `None` writes the default JSON of class fractions.
    pub histogram: Option<dggs_stream_core::histogram::HistogramSpec>,
}

pub type CategoricalRasterLocalData = TableFunctionLocalData;

/// Named parameters of the categorical scans beyond the common raster parameters.
pub(crate) const CATEGORICAL_PARAMS: &[(&str, duckdb_type)] = &[
    // Accepted and ignored, as for the continuous scans.
    ("chunk_size", DuckDBType::BigInt),
    ("format", DuckDBType::Varchar),
    ("min_count", DuckDBType::Double),
    ("min_majority_fraction", DuckDBType::Double),
    ("geom", DuckDBType::Boolean),
    ("remap", DuckDBType::Varchar),
    // The `histogram` column as a histogram spec asks: `values`, `N:min:max` or bin
    // edges; `count` or `area` weights; `none`, `fraction` or `density`.
    ("histogram", DuckDBType::Varchar),
    ("histogram_weight", DuckDBType::Varchar),
    ("histogram_normalize", DuckDBType::Varchar),
    ("partition", DuckDBType::Varchar),
    ("ground_area", DuckDBType::Boolean),
];

/// `h3_raster_categorical_aggregate`: per-cell class histograms, majority and
/// entropy over a categorical raster, in wide or long format.
pub(crate) struct CategoricalTable;

impl RasterTable for CategoricalTable {
    type Bind = CategoricalRasterBindData;
    type Global = CategoricalRasterGlobalData;

    const NAMES: &'static [&'static str] =
        &["h3_raster_categorical_aggregate", "h3_raster_categorical"];
    const FUNCTION: &'static str = "h3_raster_categorical_aggregate";
    const MISSING_BIND_DATA: &'static str = "Missing bind data in categorical init";

    unsafe fn register_named_parameters(tf: duckdb_table_function) {
        // SAFETY: `tf` is a live, unregistered table function (caller contract).
        unsafe { add_named_parameters(tf, CATEGORICAL_PARAMS) }
    }

    unsafe fn bind(
        bind: &BindHelper,
        common: CommonRasterParams,
    ) -> Option<CategoricalRasterBindData> {
        let format = match bind.get_named_string("format") {
            None => CategoricalOutputFormat::Wide,
            Some(s) if s.trim().eq_ignore_ascii_case("wide") => CategoricalOutputFormat::Wide,
            Some(s) if s.trim().eq_ignore_ascii_case("long") => CategoricalOutputFormat::Long,
            Some(s) => {
                bind.set_error(&format!("Invalid format '{s}': expected wide or long"));
                return None;
            }
        };

        let min_count = bind.get_named_double("min_count");
        let min_majority_fraction = bind.get_named_double("min_majority_fraction");

        let remapper = match bind.get_named_string("remap") {
            Some(s) => match CategoryRemapper::parse(&s) {
                Ok(rem) => Some(rem.into_arc()),
                Err(e) => {
                    bind.set_error(&format!("Failed to parse remap parameter: {}", e));
                    return None;
                }
            },
            None => None,
        };

        let histogram = match dggs_stream_core::histogram::HistogramSpec::from_options(
            bind.get_named_string("histogram").as_deref(),
            bind.get_named_string("histogram_weight").as_deref(),
            bind.get_named_string("histogram_normalize").as_deref(),
        ) {
            Ok(histogram) => histogram,
            Err(e) => {
                bind.set_error(&e.to_string());
                return None;
            }
        };

        let partition = match parse_partition_param(bind) {
            Ok(p) => p,
            Err(e) => {
                bind.set_error(&format!("Invalid partition parameter: {e}"));
                return None;
            }
        };
        if partition.is_some() && format == CategoricalOutputFormat::Long {
            bind.set_error(
                "partition supports the wide categorical format only; reshape the merged \
                 result to long format afterwards",
            );
            return None;
        }

        let ground_area = bind.get_named_bool("ground_area").unwrap_or(false);
        if ground_area {
            use dggs_stream_core::transfer::TransferMode;
            if format != CategoricalOutputFormat::Wide || histogram.is_some() {
                bind.set_error(
                    "ground_area requires the wide categorical format without a histogram",
                );
                return None;
            }
            if common.resolved_paths.len() != 1 {
                bind.set_error("ground_area requires one single-band raster");
                return None;
            }
            if !matches!(
                common.execution.transfer,
                TransferMode::AssignCenters | TransferMode::OVERLAY | TransferMode::Auto
            ) {
                bind.set_error("ground_area requires center assignment or weighted overlay without mass_preserve");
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
                categorical_ground_area_schema(common.grid, true),
                common.emit_geom,
            );
            if partition.is_some() {
                bind.add_result_column(PARTIAL_STATE_COLUMN, DuckDBType::Blob);
            }
            return Some(CategoricalRasterBindData {
                common,
                format,
                min_count,
                min_majority_fraction,
                remapper,
                histogram,
                partition,
                ground_area,
            });
        }

        bind.add_result_column(common.grid.index_column_name(), DuckDBType::UBigInt);
        bind.add_result_column(common.grid.hex_column_name(), DuckDBType::Varchar);
        match format {
            CategoricalOutputFormat::Wide => {
                bind.add_result_column("majority_class", DuckDBType::BigInt);
                bind.add_result_column("majority_fraction", DuckDBType::Double);
                bind.add_result_column("majority_count", DuckDBType::Double);
                bind.add_result_column("unique_classes", DuckDBType::BigInt);
                bind.add_result_column("total_count", DuckDBType::Double);
                bind.add_result_column("histogram", DuckDBType::Varchar);
                bind.add_result_column("resolution", DuckDBType::UTinyInt);
                bind.add_result_column("shannon_entropy", DuckDBType::Double);
                bind.add_result_column("entropy", DuckDBType::Double);
                bind.add_result_column("distinct_classes", DuckDBType::BigInt);
                bind.add_result_column("wkb", DuckDBType::Blob);
            }
            CategoricalOutputFormat::Long => {
                bind.add_result_column("category", DuckDBType::BigInt);
                bind.add_result_column("count", DuckDBType::Double);
                bind.add_result_column("fraction", DuckDBType::Double);
                bind.add_result_column("total_count", DuckDBType::Double);
                bind.add_result_column("resolution", DuckDBType::UTinyInt);
                bind.add_result_column("shannon_entropy", DuckDBType::Double);
                bind.add_result_column("entropy", DuckDBType::Double);
                bind.add_result_column("distinct_classes", DuckDBType::BigInt);
                bind.add_result_column("unique_classes", DuckDBType::BigInt);
                bind.add_result_column("wkb", DuckDBType::Blob);
            }
        }
        if common.emit_geom {
            // SAFETY: `bind` wraps the live bind info (caller contract).
            unsafe { add_geom_column(bind) };
        }
        if partition.is_some() {
            // Wide format only (checked above).
            bind.add_result_column(PARTIAL_STATE_COLUMN, DuckDBType::Blob);
        }

        Some(CategoricalRasterBindData {
            common,
            format,
            min_count,
            min_majority_fraction,
            remapper,
            histogram,
            partition,
            ground_area,
        })
    }

    fn common(bind: &CategoricalRasterBindData) -> &CommonRasterParams {
        &bind.common
    }

    fn init(
        bind: &CategoricalRasterBindData,
        mosaic: Arc<MosaicReader>,
        projected_columns: Vec<usize>,
        mut config: MultiResolutionConfig,
    ) -> Result<CategoricalRasterGlobalData, String> {
        config.min_count = bind.min_count;
        config.min_majority_fraction = bind.min_majority_fraction;
        config.remapper = bind.remapper.clone();
        config.partition = bind.partition.clone();
        if bind.ground_area {
            if bind.common.bbox_from_cell {
                let mode = config
                    .transfer
                    .resolve_for_ground_area_categorical(&mosaic, &config);
                pad_cell_bbox_for_overlay(&mosaic, &mut config, mode);
            }
            let (projection, columns) = ground_area_projection(
                projected_columns,
                10,
                bind.common.emit_geom,
                bind.partition.is_some(),
            );
            let reader = GroundAreaBatchReader::open_mosaic_categorical(
                mosaic,
                &config,
                projection,
                get_vector_size(),
                None,
            )
            .map_err(|e| e.to_string())?;
            return Ok(CategoricalRasterGlobalData::GroundArea(Box::new(
                GroundAreaGlobal {
                    reader: Mutex::new(reader),
                    columns,
                },
            )));
        }
        if let Some(histogram) = &bind.histogram {
            config
                .set_histogram(histogram.clone())
                .map_err(|e| e.to_string())?;
        }
        if bind.common.bbox_from_cell {
            let mode = config.transfer.resolve_for_mosaic(&mosaic, &config, true);
            pad_cell_bbox_for_overlay(&mosaic, &mut config, mode);
        }
        let policy = config.output_policy();

        let streamer = MultiCategoricalHorizonStreamer::new_mosaic(mosaic, &config)
            .map_err(|e| format!("Failed to initialize categorical streamer: {}", e))?;

        // Long-format columns 7/8 are the entropy aliases.
        let with_entropy = projected_columns.iter().any(|&c| c == 7 || c == 8);
        Ok(CategoricalRasterGlobalData::Horizon(Box::new(
            CategoricalHorizonGlobal {
                policy,
                histogram: bind.histogram.clone(),
                grid: bind.common.grid,
                streamer: Mutex::new(streamer),
                record_queue: ConcurrentRecordQueue::new(),
                format: bind.format,
                projected_columns,
                long_cursor: Mutex::new(CategoricalLongCursor::new(with_entropy)),
                emit_geom: bind.common.emit_geom,
                // Wide columns: 0..=12, then `geom` when emitted, then `partial_state`.
                partial_state_column: bind
                    .partition
                    .as_ref()
                    .map(|_| 13 + usize::from(bind.common.emit_geom)),
            },
        )))
    }

    unsafe fn scan(global: &CategoricalRasterGlobalData, ctx: &mut ScanContext<'_>) {
        // SAFETY: `ctx` carries the live scan handles (caller contract); a ground-area
        // scan's batches follow its bound projection.
        unsafe {
            match global {
                CategoricalRasterGlobalData::GroundArea(global) => {
                    scan_columns(&global.reader, global.columns.as_deref(), ctx)
                }
                CategoricalRasterGlobalData::Horizon(global) => match global.format {
                    CategoricalOutputFormat::Wide => scan_wide(global, ctx),
                    CategoricalOutputFormat::Long => scan_long(global, ctx),
                },
            }
        }
    }
}

/// Wide format: one row per cell.
///
/// # Safety
/// `ctx` must carry the live scan handles, with `output` laid out as the wide
/// columns declared at bind time.
unsafe fn scan_wide(global: &CategoricalHorizonGlobal, ctx: &mut ScanContext<'_>) {
    // SAFETY: `ctx` carries the live scan handles (caller contract). `writer` wraps the
    // output chunk, whose columns follow `projected_columns` in order, and each arm
    // writes values of exactly the physical type that column was declared with at bind
    // time (see the column map).
    unsafe {
        let proj_cols = &global.projected_columns;
        let Some((batch, mut writer)) = ctx.next_batch(
            &global.record_queue,
            &global.streamer,
            proj_cols,
            |s, max_rows, f| {
                drain_categorical(s, max_rows, global.partial_state_column.is_some(), f)
            },
        ) else {
            return;
        };

        let batch_len = batch.len();

        let mut out_maj_cls: Option<usize> = None;
        let mut out_maj_frac: Option<usize> = None;
        let mut out_maj_cnt: Option<usize> = None;
        let mut out_idx_wkb: Option<usize> = None;
        let mut out_idx_geom: Option<usize> = None;
        let mut out_idx_state: Option<usize> = None;

        let output_columns = categorical_wide_output_columns(global.grid);
        let geom_column = output_columns.len();
        let mut distinct_cols = Vec::new();
        let mut entropy_cols = Vec::new();
        for (out_idx, &orig_col) in proj_cols.iter().enumerate() {
            let role = output_columns.get(orig_col).map(|column| column.role);
            match role {
                Some(OutputColumn::CellIndex) => {
                    writer.fill_column(out_idx, batch_len, batch.iter().map(|r| r.cell_id))
                }
                Some(OutputColumn::CellHex) => {
                    writer.write_hex_column(out_idx, batch.iter().map(|r| &r.cell_id), ctx.hex_buf)
                }
                Some(OutputColumn::MajorityClass) => out_maj_cls = Some(out_idx),
                Some(OutputColumn::MajorityFraction) => out_maj_frac = Some(out_idx),
                Some(OutputColumn::MajorityCount) => out_maj_cnt = Some(out_idx),
                Some(OutputColumn::DistinctClassCount) => distinct_cols.push(out_idx),
                Some(OutputColumn::TotalCount) => writer.fill_column(
                    out_idx,
                    batch_len,
                    batch.iter().map(|r| r.accumulator.total_count),
                ),
                Some(OutputColumn::Histogram) => {
                    let mut hist_buf = String::with_capacity(256);
                    let mut entries = Vec::new();
                    for (i, rec) in batch.iter().enumerate() {
                        match &global.histogram {
                            Some(spec) => {
                                spec.json_into(&rec.accumulator, &mut entries, &mut hist_buf)
                            }
                            None => rec.accumulator.histogram_json_into(&mut hist_buf),
                        }
                        writer.set_string_bytes(out_idx, i, hist_buf.as_bytes());
                    }
                }
                Some(OutputColumn::Resolution) => {
                    writer.fill_column(out_idx, batch_len, batch.iter().map(|r| r.resolution))
                }
                Some(OutputColumn::Entropy) => entropy_cols.push(out_idx),
                Some(OutputColumn::Wkb) => out_idx_wkb = Some(out_idx),
                None if Some(orig_col) == global.partial_state_column => {
                    out_idx_state = Some(out_idx)
                }
                None if global.emit_geom && orig_col == geom_column => out_idx_geom = Some(out_idx),
                _ => {}
            }
        }

        if out_maj_cls.is_some() || out_maj_frac.is_some() || out_maj_cnt.is_some() {
            for (i, rec) in batch.iter().enumerate() {
                let stats = global.policy.categorical(&rec.accumulator);
                if let Some(col) = out_maj_cls {
                    // A cell without samples: the NoData class, or NULL.
                    match stats.majority_class {
                        Some(class) => writer.set_int64(col, i, class),
                        None => {
                            writer.set_int64(col, i, 0);
                            writer.set_null(col, i);
                        }
                    }
                }
                if let Some(col) = out_maj_frac {
                    writer.set_double(col, i, stats.majority_fraction);
                }
                if let Some(col) = out_maj_cnt {
                    writer.set_double(col, i, stats.majority_count);
                }
            }
        }

        if !distinct_cols.is_empty() {
            for (i, rec) in batch.iter().enumerate() {
                let distinct = rec.accumulator.unique_classes() as i64;
                for &col in &distinct_cols {
                    writer.set_int64(col, i, distinct);
                }
            }
        }

        if !entropy_cols.is_empty() {
            for (i, rec) in batch.iter().enumerate() {
                let entropy = global.policy.round(rec.accumulator.shannon_entropy());
                for &col in &entropy_cols {
                    writer.set_double(col, i, entropy);
                }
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

/// Long format: one row per (cell, class), expanded only as far as each chunk needs.
///
/// # Safety
/// `ctx` must carry the live scan handles, with `output` laid out as the long
/// columns declared at bind time.
unsafe fn scan_long(global: &CategoricalHorizonGlobal, ctx: &mut ScanContext<'_>) {
    // SAFETY: as for `scan_wide`, with the long-format column map.
    unsafe {
        let proj_cols = &global.projected_columns;
        let vector_size = get_vector_size();
        // Expand one cell at a time and only as far as this chunk
        // needs, so high-cardinality cells never queue more rows
        // than a single output vector.
        let rows: Vec<CategoricalLongRow> = {
            let mut cursor = match global.long_cursor.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            let mut streamer_guard = None;
            let mut exhausted = false;
            let mut rows = Vec::with_capacity(vector_size);

            while rows.len() < vector_size {
                if cursor.remaining() > 0 {
                    cursor.emit_into(vector_size - rows.len(), |row| rows.push(row));
                    continue;
                }
                if exhausted {
                    break;
                }
                let streamer = streamer_guard.get_or_insert_with(|| match global.streamer.lock() {
                    Ok(guard) => guard,
                    Err(poisoned) => poisoned.into_inner(),
                });
                let cursor_ref = &mut *cursor;
                match streamer.drain_completed_into(1, |_i, rec| cursor_ref.load(&rec)) {
                    Ok(0) => exhausted = true,
                    Ok(_) => {}
                    Err(error) => {
                        ctx.fail(&error.to_string());
                        return;
                    }
                }
            }
            rows
        };

        let num_taken = rows.len();
        if num_taken == 0 {
            duckdb_data_chunk_set_size(ctx.output, 0);
            return;
        }

        let mut writer = ChunkWriter::new(ctx.output);

        if proj_cols.is_empty() {
            writer.set_size(num_taken);
            return;
        }

        let mut out_idx_wkb: Option<usize> = None;
        let mut out_idx_geom: Option<usize> = None;

        let output_columns = categorical_long_output_columns(global.grid);
        let geom_column = output_columns.len();
        for (out_idx, &orig_col) in proj_cols.iter().enumerate() {
            match output_columns.get(orig_col).map(|column| column.role) {
                Some(OutputColumn::CellIndex) => {
                    writer.fill_column(out_idx, num_taken, rows.iter().map(|r| r.cell_u64))
                }
                Some(OutputColumn::CellHex) => {
                    writer.write_hex_column(out_idx, rows.iter().map(|r| &r.cell_u64), ctx.hex_buf)
                }
                Some(OutputColumn::Category) => {
                    writer.fill_column(out_idx, num_taken, rows.iter().map(|r| r.category))
                }
                Some(OutputColumn::CategoryCount) => {
                    writer.fill_column(out_idx, num_taken, rows.iter().map(|r| r.count))
                }
                Some(OutputColumn::Fraction) => writer.fill_column(
                    out_idx,
                    num_taken,
                    rows.iter().map(|r| global.policy.round(r.fraction)),
                ),
                Some(OutputColumn::TotalCount) => {
                    writer.fill_column(out_idx, num_taken, rows.iter().map(|r| r.total_count))
                }
                Some(OutputColumn::Resolution) => {
                    writer.fill_column(out_idx, num_taken, rows.iter().map(|r| r.resolution))
                }
                Some(OutputColumn::Entropy) => writer.fill_column(
                    out_idx,
                    num_taken,
                    rows.iter().map(|r| global.policy.round(r.entropy)),
                ),
                Some(OutputColumn::DistinctClassCount) => {
                    writer.fill_column(out_idx, num_taken, rows.iter().map(|r| r.distinct_classes))
                }
                Some(OutputColumn::Wkb) => out_idx_wkb = Some(out_idx),
                None if global.emit_geom && orig_col == geom_column => out_idx_geom = Some(out_idx),
                _ => {}
            }
        }

        writer.write_wkb_and_geom_columns_for(
            global.grid,
            out_idx_wkb,
            out_idx_geom,
            rows.iter().map(|r| &r.cell_u64),
            ctx.wkb_buf,
        );

        writer.set_size(num_taken);
    }
}

/// `a5_raster_categorical_aggregate`: per-cell class histograms over an A5 pentagon grid.
pub(crate) struct A5CategoricalTable;

impl RasterTable for A5CategoricalTable {
    type Bind = CategoricalRasterBindData;
    type Global = CategoricalRasterGlobalData;

    const NAMES: &'static [&'static str] = &[
        "a5_raster_categorical_aggregate",
        "a5_raster_categorical",
        "read_raster_a5_categorical",
        "raster_to_a5_categorical",
        "raster_a5_categorical",
    ];
    const FUNCTION: &'static str = "a5_raster_categorical_aggregate";
    const MISSING_BIND_DATA: &'static str = "Missing bind data in categorical init";
    const DEFAULT_GRID: GridKind = GridKind::A5;

    unsafe fn register_named_parameters(tf: duckdb_table_function) {
        // SAFETY: forwarded with the same contract.
        unsafe { CategoricalTable::register_named_parameters(tf) }
    }

    unsafe fn bind(
        bind: &BindHelper,
        common: CommonRasterParams,
    ) -> Option<CategoricalRasterBindData> {
        // SAFETY: forwarded with the same contract.
        unsafe { CategoricalTable::bind(bind, common) }
    }

    fn common(bind: &CategoricalRasterBindData) -> &CommonRasterParams {
        CategoricalTable::common(bind)
    }

    fn init(
        bind: &CategoricalRasterBindData,
        mosaic: Arc<MosaicReader>,
        projected_columns: Vec<usize>,
        config: MultiResolutionConfig,
    ) -> Result<CategoricalRasterGlobalData, String> {
        CategoricalTable::init(bind, mosaic, projected_columns, config)
    }

    unsafe fn scan(global: &CategoricalRasterGlobalData, ctx: &mut ScanContext<'_>) {
        // SAFETY: forwarded with the same contract.
        unsafe { CategoricalTable::scan(global, ctx) }
    }
}

/// Declare a [`RasterTable`] that is [`CategoricalTable`] with another default grid.
macro_rules! grid_categorical_table {
    ($(#[$doc:meta])* $table:ident, $grid:expr, $function:literal, [$($alias:literal),+ $(,)?]) => {
        $(#[$doc])*
        pub(crate) struct $table;

        impl RasterTable for $table {
            type Bind = CategoricalRasterBindData;
            type Global = CategoricalRasterGlobalData;

            const NAMES: &'static [&'static str] = &[$function, $($alias),+];
            const FUNCTION: &'static str = $function;
            const MISSING_BIND_DATA: &'static str = "Missing bind data in categorical init";
            const DEFAULT_GRID: GridKind = $grid;

            unsafe fn register_named_parameters(tf: duckdb_table_function) {
                // SAFETY: forwarded with the same contract.
                unsafe { CategoricalTable::register_named_parameters(tf) }
            }

            unsafe fn bind(bind: &BindHelper, common: CommonRasterParams) -> Option<CategoricalRasterBindData> {
                // SAFETY: forwarded with the same contract.
                unsafe { CategoricalTable::bind(bind, common) }
            }

            fn common(bind: &CategoricalRasterBindData) -> &CommonRasterParams {
                CategoricalTable::common(bind)
            }

            fn init(
                bind: &CategoricalRasterBindData,
                mosaic: Arc<MosaicReader>,
                projected_columns: Vec<usize>,
                config: MultiResolutionConfig,
            ) -> Result<CategoricalRasterGlobalData, String> {
                CategoricalTable::init(bind, mosaic, projected_columns, config)
            }

            unsafe fn scan(global: &CategoricalRasterGlobalData, ctx: &mut ScanContext<'_>) {
                // SAFETY: forwarded with the same contract.
                unsafe { CategoricalTable::scan(global, ctx) }
            }
        }
    };
}

grid_categorical_table!(
    /// `s2_raster_categorical_aggregate`: the categorical aggregation over Google S2 cells.
    S2CategoricalTable,
    GridKind::S2,
    "s2_raster_categorical_aggregate",
    [
        "s2_raster_categorical",
        "read_raster_s2_categorical",
        "raster_to_s2_categorical",
        "raster_s2_categorical",
    ]
);
grid_categorical_table!(
    /// `healpix_raster_categorical_aggregate`: the categorical aggregation over HEALPix cells.
    HealpixCategoricalTable,
    GridKind::Healpix,
    "healpix_raster_categorical_aggregate",
    [
        "healpix_raster_categorical",
        "read_raster_healpix_categorical",
        "raster_to_healpix_categorical",
        "raster_healpix_categorical",
    ]
);

/// Bind callback for categorical aggregation table function
///
/// # Safety
/// `info` must be the valid bind info DuckDB passes to this callback.
pub unsafe extern "C" fn h3_categorical_bind(info: duckdb_bind_info) {
    // SAFETY: forwarded with the same contract.
    unsafe { raster_table::bind::<CategoricalTable>(info) }
}

/// Global init callback for categorical aggregation
///
/// # Safety
/// `info` must be the valid init info DuckDB passes to this callback.
pub unsafe extern "C" fn h3_categorical_init(info: duckdb_init_info) {
    // SAFETY: forwarded with the same contract.
    unsafe { raster_table::init::<CategoricalTable>(info) }
}

/// Thread-local init callback for categorical aggregation
///
/// # Safety
/// `info` must be the valid init info DuckDB passes to this callback.
pub unsafe extern "C" fn h3_categorical_init_local(info: duckdb_init_info) {
    // SAFETY: forwarded with the same contract.
    unsafe { raster_table::init_local(info) }
}

/// Scan callback for categorical aggregation
///
/// # Safety
/// `info` and `output` must be the handles DuckDB passes to this scan
/// callback, with `output` laid out as the columns declared at bind time.
pub unsafe extern "C" fn h3_categorical_scan(
    info: duckdb_function_info,
    output: duckdb_data_chunk,
) {
    // SAFETY: forwarded with the same contract.
    unsafe { raster_table::scan::<CategoricalTable>(info, output) }
}

/// Register `h3_raster_categorical_aggregate` and `h3_raster_categorical` table functions
///
/// # Safety
/// `con` must be a valid, open DuckDB connection.
pub unsafe fn register_categorical_table_function(con: duckdb_connection) -> Result<(), String> {
    // SAFETY: forwarded with the same contract.
    unsafe {
        raster_table::register::<CategoricalTable>(con)?;
        raster_table::register::<A5CategoricalTable>(con)?;
        raster_table::register::<S2CategoricalTable>(con)?;
        raster_table::register::<HealpixCategoricalTable>(con)
    }
}
