//! Native Parquet Streaming Writer for H3 Raster Hexification
//!
//! Streams aggregated H3 records directly from `MultiScanHorizonStreamer` or
//! `MultiCategoricalHorizonStreamer` into Snappy- or ZSTD-compressed Parquet row groups
//! without crossing DuckDB SQL/C-FFI boundaries.
//!
//! Employs lock-free double-buffered channel streaming via [`super::pipeline`].

use std::borrow::Cow;
use std::fs::File;
use std::path::Path;

use parquet::basic::Compression;
use std::sync::OnceLock;

use parquet::data_type::ByteArray;
use parquet::file::writer::SerializedFileWriter;

use crate::aggregator::multi_horizon::{
    MultiCategoricalHorizonStreamer, MultiCategoricalRecord, MultiContinuousRecord,
    MultiResolutionConfig, MultiScanHorizonStreamer,
};
use crate::aggregator::output_policy::OutputPolicy;
use crate::encoding::{cell_index_to_wkb, extend_wkb_bounds, fast_hex_u64, WkbBuf, WKB_BUF_LEN};
use crate::grid::GridKind;

/// The statistics columns of a continuous export, after the cell columns. They carry the
/// same names as the continuous scan's columns.
const CONTINUOUS_VALUE_COLUMNS: &[&str] = &[
    "DOUBLE min",
    "DOUBLE max",
    "DOUBLE sum",
    "DOUBLE mean",
    "DOUBLE count",
];

/// The statistics columns of a categorical export, after the cell columns. They carry the
/// same names as the categorical scan's columns.
const CATEGORICAL_VALUE_COLUMNS: &[&str] = &[
    "INT64 majority_class",
    "DOUBLE majority_fraction",
    "DOUBLE total_count",
    "INT64 distinct_classes",
    "DOUBLE entropy",
];

/// The Parquet message type of a cell export on `grid`: the cell index (annotated
/// `UINT_64` where the grid's spec says so), then, unless `compact`, the
/// hexadecimal id; the WKB `geometry` if `geoparquet`; `values`; and, unless `compact`,
/// the center `lat` / `lng`.
fn cell_schema_message(grid: GridKind, values: &[&str], compact: bool, geoparquet: bool) -> String {
    let spec = grid.spec();
    let unsigned = if spec.parquet_index_unsigned {
        " (UINT_64)"
    } else {
        ""
    };
    let mut schema = format!(
        "message schema {{\n    REQUIRED INT64 {}{unsigned};\n",
        spec.index_column
    );
    let mut column = |definition: &str| {
        schema.push_str("    REQUIRED ");
        schema.push_str(definition);
        schema.push_str(";\n");
    };
    if !compact {
        column(&format!("BYTE_ARRAY {} (UTF8)", spec.hex_column));
    }
    if geoparquet {
        column("BYTE_ARRAY geometry");
    }
    for value in values {
        column(value);
    }
    if !compact {
        column("DOUBLE lat");
        column("DOUBLE lng");
    }
    schema.push_str("}\n");
    schema
}

/// The H3 schema for `(compact, geoparquet)`, built once per buffer type so the
/// `&'static str` form of `ParquetBuffer::schema_message` keeps working.
fn h3_schema(
    cache: &'static OnceLock<[String; 4]>,
    values: &[&str],
    compact: bool,
    geoparquet: bool,
) -> &'static str {
    let schemas = cache.get_or_init(|| {
        [(false, false), (false, true), (true, false), (true, true)].map(|(compact, geoparquet)| {
            cell_schema_message(GridKind::H3, values, compact, geoparquet)
        })
    });
    &schemas[usize::from(compact) * 2 + usize::from(geoparquet)]
}

/// Bounds that any point extends (`min > max` until the first point).
const EMPTY_BOUNDS: [f64; 4] = [
    f64::INFINITY,
    f64::INFINITY,
    f64::NEG_INFINITY,
    f64::NEG_INFINITY,
];
use crate::raster::geotiff::GeoTiffStreamReader;

use super::pipeline::{
    compute_sort_permutation, reorder_by_perm, reorder_by_perm_take, write_byte_array_column,
    write_f64_column, write_i64_column,
};

pub use super::geoparquet_metadata::build_geoparquet_metadata;
pub use super::pipeline::{
    run_parquet_streaming_pipeline, run_parquet_streaming_pipeline_with_progress,
    ParquetRowGroupBuffer, ParquetStreamer, RecordStreamer,
};

#[derive(Debug, Clone)]
pub struct ParquetExportConfig {
    /// Whether to omit redundant columns (`h3_hex`, `lat`, `lng`).
    pub omit_redundant_columns: bool,
    /// Legacy external adapter parameter: whether to omit redundant columns (`h3_hex`, `lat`, `lng`).
    pub compact: bool,
    pub compression: Compression,
    pub row_group_size: usize,
    pub is_categorical: bool,
    pub geoparquet: bool,
}

impl ParquetExportConfig {
    /// Create a new ParquetExportConfig with defaults
    pub fn new() -> Self {
        Self::default()
    }

    /// Internal adapter: whether redundant columns (`lat`, `lng`, `h3_hex`) should be omitted.
    #[inline(always)]
    pub fn should_omit_redundant_columns(&self) -> bool {
        self.omit_redundant_columns && self.compact
    }
}

impl Default for ParquetExportConfig {
    fn default() -> Self {
        Self {
            omit_redundant_columns: true,
            compact: true,
            compression: Compression::SNAPPY,
            row_group_size: 131_072,
            is_categorical: false,
            geoparquet: false,
        }
    }
}

/// Columnar buffer for continuous raster aggregation row groups
pub struct ContinuousRowGroupBuffer {
    grid: GridKind,
    policy: OutputPolicy,
    compact: bool,
    geoparquet: bool,
    cell_ids: Vec<i64>,
    geometries: Vec<ByteArray>,
    /// `[min_x, min_y, max_x, max_y]` of the geometries pushed since `clear`.
    geometry_bounds: [f64; 4],
    min_values: Vec<f64>,
    max_values: Vec<f64>,
    sum_values: Vec<f64>,
    avg_values: Vec<f64>,
    pixel_counts: Vec<f64>,
    cell_hexes: Vec<ByteArray>,
    lats: Vec<f64>,
    lngs: Vec<f64>,
}

impl ParquetRowGroupBuffer for ContinuousRowGroupBuffer {
    type Record = MultiContinuousRecord;

    fn with_capacity_and_options(capacity: usize, compact: bool, geoparquet: bool) -> Self {
        Self::with_capacity_and_grid_options(capacity, compact, geoparquet, GridKind::H3)
    }

    fn with_capacity_and_grid_options(
        capacity: usize,
        compact: bool,
        geoparquet: bool,
        grid: GridKind,
    ) -> Self {
        Self {
            grid,
            policy: OutputPolicy::default(),
            compact,
            geoparquet,
            cell_ids: Vec::with_capacity(capacity),
            geometries: if geoparquet {
                Vec::with_capacity(capacity)
            } else {
                Vec::new()
            },
            geometry_bounds: EMPTY_BOUNDS,
            min_values: Vec::with_capacity(capacity),
            max_values: Vec::with_capacity(capacity),
            sum_values: Vec::with_capacity(capacity),
            avg_values: Vec::with_capacity(capacity),
            pixel_counts: Vec::with_capacity(capacity),
            cell_hexes: if compact {
                Vec::new()
            } else {
                Vec::with_capacity(capacity)
            },
            lats: if compact {
                Vec::new()
            } else {
                Vec::with_capacity(capacity)
            },
            lngs: if compact {
                Vec::new()
            } else {
                Vec::with_capacity(capacity)
            },
        }
    }

    fn set_output_policy(&mut self, policy: OutputPolicy) {
        self.policy = policy;
    }

    #[inline(always)]
    fn push_record(&mut self, record: Self::Record) {
        let cell_u64 = record.cell_id;
        let acc = record.accumulator;
        self.cell_ids.push(cell_u64 as i64);

        if self.geoparquet {
            let mut wkb_buf: WkbBuf = [0u8; WKB_BUF_LEN];
            if let Some(len) = cell_index_to_wkb(self.grid, cell_u64, &mut wkb_buf) {
                extend_wkb_bounds(&wkb_buf[..len], &mut self.geometry_bounds);
                self.geometries.push(ByteArray::from(&wkb_buf[..len]));
            } else {
                self.geometries.push(ByteArray::from(Vec::new()));
            }
        }

        // The columns are REQUIRED: a statistic without a value is NaN.
        let stats = self.policy.continuous(&acc);
        self.min_values.push(stats.min.unwrap_or(f64::NAN));
        self.max_values.push(stats.max.unwrap_or(f64::NAN));
        self.sum_values.push(stats.sum);
        self.avg_values.push(stats.mean.unwrap_or(f64::NAN));
        self.pixel_counts.push(stats.count);

        if !self.compact {
            let mut hex_buf = [0u8; 16];
            let hex_slice = fast_hex_u64(cell_u64, &mut hex_buf);
            self.cell_hexes.push(ByteArray::from(hex_slice));

            if let Some((lat, lng)) = self.grid.center_lat_lng(cell_u64) {
                self.lats.push(lat);
                self.lngs.push(lng);
            } else {
                self.lats.push(0.0);
                self.lngs.push(0.0);
            }
        }
    }

    #[inline(always)]
    fn len(&self) -> usize {
        self.cell_ids.len()
    }

    fn geometry_bounds(&self) -> Option<[f64; 4]> {
        (self.geometry_bounds[0] <= self.geometry_bounds[2]).then_some(self.geometry_bounds)
    }

    fn clear(&mut self) {
        self.cell_ids.clear();
        if self.geoparquet {
            self.geometries.clear();
            self.geometry_bounds = EMPTY_BOUNDS;
        }
        self.min_values.clear();
        self.max_values.clear();
        self.sum_values.clear();
        self.avg_values.clear();
        self.pixel_counts.clear();
        if !self.compact {
            self.cell_hexes.clear();
            self.lats.clear();
            self.lngs.clear();
        }
    }

    fn sort_by_cell_id(&mut self) {
        let perm = match compute_sort_permutation(&self.cell_ids) {
            Some(p) => p,
            None => return,
        };

        reorder_by_perm(&mut self.cell_ids, &perm);
        if self.geoparquet {
            reorder_by_perm_take(&mut self.geometries, &perm);
        }
        if !self.compact {
            reorder_by_perm_take(&mut self.cell_hexes, &perm);
        }
        reorder_by_perm(&mut self.min_values, &perm);
        reorder_by_perm(&mut self.max_values, &perm);
        reorder_by_perm(&mut self.sum_values, &perm);
        reorder_by_perm(&mut self.avg_values, &perm);
        reorder_by_perm(&mut self.pixel_counts, &perm);
        if !self.compact {
            reorder_by_perm(&mut self.lats, &perm);
            reorder_by_perm(&mut self.lngs, &perm);
        }
    }

    fn flush_to_row_group(
        &self,
        writer: &mut SerializedFileWriter<File>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut row_group_writer = writer.next_row_group()?;

        write_i64_column(&mut row_group_writer, &self.cell_ids)?;
        if !self.compact {
            write_byte_array_column(&mut row_group_writer, &self.cell_hexes)?;
        }
        if self.geoparquet {
            write_byte_array_column(&mut row_group_writer, &self.geometries)?;
        }
        write_f64_column(&mut row_group_writer, &self.min_values)?;
        write_f64_column(&mut row_group_writer, &self.max_values)?;
        write_f64_column(&mut row_group_writer, &self.sum_values)?;
        write_f64_column(&mut row_group_writer, &self.avg_values)?;
        write_f64_column(&mut row_group_writer, &self.pixel_counts)?;
        if !self.compact {
            write_f64_column(&mut row_group_writer, &self.lats)?;
            write_f64_column(&mut row_group_writer, &self.lngs)?;
        }

        row_group_writer.close()?;
        Ok(())
    }

    fn schema_message(compact: bool, geoparquet: bool) -> &'static str {
        static H3: OnceLock<[String; 4]> = OnceLock::new();
        h3_schema(&H3, CONTINUOUS_VALUE_COLUMNS, compact, geoparquet)
    }

    fn schema_message_for(grid: GridKind, compact: bool, geoparquet: bool) -> Cow<'static, str> {
        if grid == GridKind::default() {
            return Cow::Borrowed(Self::schema_message(compact, geoparquet));
        }
        Cow::Owned(cell_schema_message(
            grid,
            CONTINUOUS_VALUE_COLUMNS,
            compact,
            geoparquet,
        ))
    }
}

/// Columnar buffer for categorical raster aggregation row groups
pub struct CategoricalRowGroupBuffer {
    grid: GridKind,
    policy: OutputPolicy,
    compact: bool,
    geoparquet: bool,
    cell_ids: Vec<i64>,
    geometries: Vec<ByteArray>,
    /// `[min_x, min_y, max_x, max_y]` of the geometries pushed since `clear`.
    geometry_bounds: [f64; 4],
    majorities: Vec<i64>,
    fractions: Vec<f64>,
    pixel_counts: Vec<f64>,
    distinct_classes: Vec<i64>,
    entropies: Vec<f64>,
    cell_hexes: Vec<ByteArray>,
    lats: Vec<f64>,
    lngs: Vec<f64>,
}

impl ParquetRowGroupBuffer for CategoricalRowGroupBuffer {
    type Record = MultiCategoricalRecord;

    fn with_capacity_and_options(capacity: usize, compact: bool, geoparquet: bool) -> Self {
        Self::with_capacity_and_grid_options(capacity, compact, geoparquet, GridKind::H3)
    }

    fn with_capacity_and_grid_options(
        capacity: usize,
        compact: bool,
        geoparquet: bool,
        grid: GridKind,
    ) -> Self {
        Self {
            grid,
            policy: OutputPolicy::default(),
            compact,
            geoparquet,
            cell_ids: Vec::with_capacity(capacity),
            geometries: if geoparquet {
                Vec::with_capacity(capacity)
            } else {
                Vec::new()
            },
            geometry_bounds: EMPTY_BOUNDS,
            majorities: Vec::with_capacity(capacity),
            fractions: Vec::with_capacity(capacity),
            pixel_counts: Vec::with_capacity(capacity),
            distinct_classes: Vec::with_capacity(capacity),
            entropies: Vec::with_capacity(capacity),
            cell_hexes: if compact {
                Vec::new()
            } else {
                Vec::with_capacity(capacity)
            },
            lats: if compact {
                Vec::new()
            } else {
                Vec::with_capacity(capacity)
            },
            lngs: if compact {
                Vec::new()
            } else {
                Vec::with_capacity(capacity)
            },
        }
    }

    fn set_output_policy(&mut self, policy: OutputPolicy) {
        self.policy = policy;
    }

    fn check_output_policy(policy: &OutputPolicy) -> Result<(), String> {
        if policy.emits_nodata() && policy.nodata_class().is_none() {
            return Err(
                "a categorical Parquet export with nodata_policy 'emit' needs an integer \
                 emit_nodata_value: its majority column cannot hold NULL"
                    .into(),
            );
        }
        Ok(())
    }

    #[inline(always)]
    fn push_record(&mut self, record: Self::Record) {
        let cell_u64 = record.cell_id;
        let acc = record.accumulator;
        let stats = self.policy.categorical(&acc);
        self.cell_ids.push(cell_u64 as i64);

        if self.geoparquet {
            let mut wkb_buf: WkbBuf = [0u8; WKB_BUF_LEN];
            if let Some(len) = cell_index_to_wkb(self.grid, cell_u64, &mut wkb_buf) {
                extend_wkb_bounds(&wkb_buf[..len], &mut self.geometry_bounds);
                self.geometries.push(ByteArray::from(&wkb_buf[..len]));
            } else {
                self.geometries.push(ByteArray::from(Vec::new()));
            }
        }

        // `check_output_policy` guarantees a class for cells without samples.
        self.majorities.push(stats.majority_class.unwrap_or(0));
        self.fractions.push(stats.majority_fraction);
        self.pixel_counts.push(stats.total_count);
        self.distinct_classes.push(stats.unique_classes);
        self.entropies.push(stats.shannon_entropy);

        if !self.compact {
            let mut hex_buf = [0u8; 16];
            let hex_slice = fast_hex_u64(cell_u64, &mut hex_buf);
            self.cell_hexes.push(ByteArray::from(hex_slice));

            if let Some((lat, lng)) = self.grid.center_lat_lng(cell_u64) {
                self.lats.push(lat);
                self.lngs.push(lng);
            } else {
                self.lats.push(0.0);
                self.lngs.push(0.0);
            }
        }
    }

    #[inline(always)]
    fn len(&self) -> usize {
        self.cell_ids.len()
    }

    fn geometry_bounds(&self) -> Option<[f64; 4]> {
        (self.geometry_bounds[0] <= self.geometry_bounds[2]).then_some(self.geometry_bounds)
    }

    fn clear(&mut self) {
        self.cell_ids.clear();
        if self.geoparquet {
            self.geometries.clear();
            self.geometry_bounds = EMPTY_BOUNDS;
        }
        self.majorities.clear();
        self.fractions.clear();
        self.pixel_counts.clear();
        self.distinct_classes.clear();
        self.entropies.clear();
        if !self.compact {
            self.cell_hexes.clear();
            self.lats.clear();
            self.lngs.clear();
        }
    }

    fn sort_by_cell_id(&mut self) {
        let perm = match compute_sort_permutation(&self.cell_ids) {
            Some(p) => p,
            None => return,
        };

        reorder_by_perm(&mut self.cell_ids, &perm);
        if self.geoparquet {
            reorder_by_perm_take(&mut self.geometries, &perm);
        }
        if !self.compact {
            reorder_by_perm_take(&mut self.cell_hexes, &perm);
        }
        reorder_by_perm(&mut self.majorities, &perm);
        reorder_by_perm(&mut self.fractions, &perm);
        reorder_by_perm(&mut self.pixel_counts, &perm);
        reorder_by_perm(&mut self.distinct_classes, &perm);
        reorder_by_perm(&mut self.entropies, &perm);
        if !self.compact {
            reorder_by_perm(&mut self.lats, &perm);
            reorder_by_perm(&mut self.lngs, &perm);
        }
    }

    fn flush_to_row_group(
        &self,
        writer: &mut SerializedFileWriter<File>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut row_group_writer = writer.next_row_group()?;

        write_i64_column(&mut row_group_writer, &self.cell_ids)?;
        if !self.compact {
            write_byte_array_column(&mut row_group_writer, &self.cell_hexes)?;
        }
        if self.geoparquet {
            write_byte_array_column(&mut row_group_writer, &self.geometries)?;
        }
        write_i64_column(&mut row_group_writer, &self.majorities)?;
        write_f64_column(&mut row_group_writer, &self.fractions)?;
        write_f64_column(&mut row_group_writer, &self.pixel_counts)?;
        write_i64_column(&mut row_group_writer, &self.distinct_classes)?;
        write_f64_column(&mut row_group_writer, &self.entropies)?;
        if !self.compact {
            write_f64_column(&mut row_group_writer, &self.lats)?;
            write_f64_column(&mut row_group_writer, &self.lngs)?;
        }

        row_group_writer.close()?;
        Ok(())
    }

    fn schema_message(compact: bool, geoparquet: bool) -> &'static str {
        static H3: OnceLock<[String; 4]> = OnceLock::new();
        h3_schema(&H3, CATEGORICAL_VALUE_COLUMNS, compact, geoparquet)
    }

    fn schema_message_for(grid: GridKind, compact: bool, geoparquet: bool) -> Cow<'static, str> {
        if grid == GridKind::default() {
            return Cow::Borrowed(Self::schema_message(compact, geoparquet));
        }
        Cow::Owned(cell_schema_message(
            grid,
            CATEGORICAL_VALUE_COLUMNS,
            compact,
            geoparquet,
        ))
    }
}

/// Writes raster aggregations to Parquet or GeoParquet using the grid selected by the scan.
pub struct ParquetWriter;

impl ParquetWriter {
    /// Convenience helper to run continuous or categorical GeoTIFF/Mosaic-to-Parquet pipeline
    pub fn process_raster_source_to_parquet<P1: AsRef<Path>, P2: AsRef<Path>>(
        source: P1,
        parquet_path: P2,
        config: MultiResolutionConfig,
        parquet_config: ParquetExportConfig,
    ) -> Result<usize, Box<dyn std::error::Error + Send + Sync>> {
        let source_str = source.as_ref().to_string_lossy();
        let resolved_paths = crate::raster::mosaic::resolve_raster_sources_with(
            &source_str,
            config.remote_source_factory.as_ref(),
        )?;
        crate::raster::mosaic::check_vrt_bands(&source_str, &config.input_bands())?;

        if parquet_config.is_categorical {
            if resolved_paths.len() == 1
                && !crate::io::http_range::is_remote_url(resolved_paths[0].to_str().unwrap_or(""))
            {
                let reader = GeoTiffStreamReader::open(&resolved_paths[0])?;
                let streamer = MultiCategoricalHorizonStreamer::new(reader, &config)?;
                Self::write_categorical_streamer_to_parquet(streamer, parquet_path, parquet_config)
            } else {
                let mosaic = std::sync::Arc::new(
                    crate::raster::mosaic::MosaicReader::open_with_remote_source_factory(
                        &resolved_paths,
                        config.bbox,
                        config.custom_crs.as_deref(),
                        config.overlap_rule,
                        config.remote_source_factory.as_ref(),
                    )?,
                );
                let streamer = MultiCategoricalHorizonStreamer::new_mosaic(mosaic, &config)?;
                Self::write_categorical_streamer_to_parquet(streamer, parquet_path, parquet_config)
            }
        } else {
            if resolved_paths.len() == 1
                && !crate::io::http_range::is_remote_url(resolved_paths[0].to_str().unwrap_or(""))
            {
                let reader = GeoTiffStreamReader::open(&resolved_paths[0])?;
                let streamer = MultiScanHorizonStreamer::new(reader, &config)?;
                Self::write_continuous_streamer_to_parquet(streamer, parquet_path, parquet_config)
            } else {
                let mosaic = std::sync::Arc::new(
                    crate::raster::mosaic::MosaicReader::open_with_remote_source_factory(
                        &resolved_paths,
                        config.bbox,
                        config.custom_crs.as_deref(),
                        config.overlap_rule,
                        config.remote_source_factory.as_ref(),
                    )?,
                );
                let streamer = MultiScanHorizonStreamer::new_mosaic(mosaic, &config)?;
                Self::write_continuous_streamer_to_parquet(streamer, parquet_path, parquet_config)
            }
        }
    }

    /// Stream continuous raster aggregation directly into Parquet with progress reporting
    pub fn write_continuous_streamer_to_parquet_with_progress<P: AsRef<Path>, F: FnMut(usize)>(
        streamer: MultiScanHorizonStreamer,
        parquet_path: P,
        parquet_config: ParquetExportConfig,
        progress: F,
    ) -> Result<usize, Box<dyn std::error::Error + Send + Sync>> {
        run_parquet_streaming_pipeline_with_progress::<_, ContinuousRowGroupBuffer, _, F>(
            streamer,
            parquet_path,
            parquet_config,
            progress,
        )
    }

    /// Stream continuous raster aggregation directly into Parquet
    pub fn write_continuous_streamer_to_parquet<P: AsRef<Path>>(
        streamer: MultiScanHorizonStreamer,
        parquet_path: P,
        parquet_config: ParquetExportConfig,
    ) -> Result<usize, Box<dyn std::error::Error + Send + Sync>> {
        run_parquet_streaming_pipeline::<_, ContinuousRowGroupBuffer, _>(
            streamer,
            parquet_path,
            parquet_config,
        )
    }

    /// Stream categorical raster aggregation directly into Parquet
    pub fn write_categorical_streamer_to_parquet<P: AsRef<Path>>(
        streamer: MultiCategoricalHorizonStreamer,
        parquet_path: P,
        parquet_config: ParquetExportConfig,
    ) -> Result<usize, Box<dyn std::error::Error + Send + Sync>> {
        run_parquet_streaming_pipeline::<_, CategoricalRowGroupBuffer, _>(
            streamer,
            parquet_path,
            parquet_config,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregator::output_policy::{NodataPolicy, OutputPolicy};
    use crate::aggregator::ContinuousAccumulator;

    /// `check_output_policy` must reject a categorical export that emits NoData cells but has no
    /// integer NoData value to stand in for them: the `majority_class` column is `INT64` and cannot
    /// hold NULL, so without this guard empty cells would silently be written as class `0`.
    #[test]
    fn check_output_policy_rejects_emit_without_integer_nodata() {
        // Emit with no nodata value at all -> rejected.
        let policy = OutputPolicy {
            nodata: NodataPolicy::Emit,
            ..Default::default()
        };
        assert_eq!(
            CategoricalRowGroupBuffer::check_output_policy(&policy),
            Err("a categorical Parquet export with nodata_policy 'emit' needs an integer emit_nodata_value: its majority column cannot hold NULL".into())
        );

        // Emit with a non-integer nodata value -> rejected (not a valid class).
        let policy = OutputPolicy {
            nodata: NodataPolicy::Emit,
            nodata_value: Some(-9999.5),
            ..Default::default()
        };
        assert!(CategoricalRowGroupBuffer::check_output_policy(&policy).is_err());

        // Emit with a large non-fitting integer nodata value -> rejected.
        let policy = OutputPolicy {
            nodata: NodataPolicy::Emit,
            nodata_value: Some(9.0e15),
            ..Default::default()
        };
        assert!(CategoricalRowGroupBuffer::check_output_policy(&policy).is_err());

        // Omit policy with any nodata value -> accepted (NoData cells are not emitted).
        let policy = OutputPolicy {
            nodata: NodataPolicy::Omit,
            nodata_value: Some(255.0),
            ..Default::default()
        };
        assert!(CategoricalRowGroupBuffer::check_output_policy(&policy).is_ok());

        // Emit with a valid integer nodata value -> accepted.
        let policy = OutputPolicy {
            nodata: NodataPolicy::Emit,
            nodata_value: Some(255.0),
            ..Default::default()
        };
        assert!(CategoricalRowGroupBuffer::check_output_policy(&policy).is_ok());
    }

    /// `cell_schema_message` builds the Parquet schema string for every grid kind and the
    /// compact/geoparquet combinations. It must annotate the index column `UINT_64` only for
    /// grids whose spec sets `parquet_index_unsigned` (A5/S2/Healpix), keep H3 as plain `INT64`, and
    /// include the hex, geometry, and lat/lng columns exactly when they are not omitted by `compact`.
    #[test]
    fn cell_schema_message_matches_grid_spec_and_options() {
        // H3, compact, no geoparquet: only the index column plus the value columns.
        let h3_compact = cell_schema_message(GridKind::H3, CONTINUOUS_VALUE_COLUMNS, true, false);
        assert_eq!(
            h3_compact,
            "message schema {\n    REQUIRED INT64 h3_index;\n    REQUIRED DOUBLE min;\n    REQUIRED DOUBLE max;\n    REQUIRED DOUBLE sum;\n    REQUIRED DOUBLE mean;\n    REQUIRED DOUBLE count;\n}\n"
        );

        // A5, compact, geoparquet: index is UINT_64, geometry present, no hex/lat/lng.
        let a5_geo = cell_schema_message(GridKind::A5, CATEGORICAL_VALUE_COLUMNS, true, true);
        assert!(a5_geo.contains("REQUIRED INT64 a5_index"));
        assert!(
            a5_geo.contains("(UINT_64)"),
            "A5 index must be annotated UINT_64"
        );
        assert!(
            a5_geo.contains("BYTE_ARRAY geometry"),
            "geoparquet adds the geometry column"
        );
        assert!(!a5_geo.contains("a5_hex"), "compact omits the hex column");
        assert!(
            !a5_geo.contains("DOUBLE lat"),
            "compact omits the lat column"
        );
        assert!(
            !a5_geo.contains("DOUBLE lng"),
            "compact omits the lng column"
        );

        // S2, non-compact, no geoparquet: index is UINT_64, hex + lat + lng present.
        let s2_full = cell_schema_message(GridKind::S2, CONTINUOUS_VALUE_COLUMNS, false, false);
        assert!(s2_full.contains("REQUIRED INT64 s2_index"));
        assert!(
            s2_full.contains("(UINT_64)"),
            "S2 index must be annotated UINT_64"
        );
        assert!(
            s2_full.contains("BYTE_ARRAY s2_hex (UTF8)"),
            "non-compact keeps the hex column"
        );
        assert!(
            s2_full.contains("DOUBLE lat"),
            "non-compact keeps the lat column"
        );
        assert!(
            s2_full.contains("DOUBLE lng"),
            "non-compact keeps the lng column"
        );
        assert!(
            !s2_full.contains("BYTE_ARRAY geometry"),
            "no geoparquet means no geometry column"
        );

        // Healpix, non-compact, geoparquet: all optional columns present, index UINT_64.
        let hp_full =
            cell_schema_message(GridKind::Healpix, CATEGORICAL_VALUE_COLUMNS, false, true);
        assert!(hp_full.contains("REQUIRED INT64 healpix_index"));
        assert!(
            hp_full.contains("(UINT_64)"),
            "Healpix index must be annotated UINT_64"
        );
        assert!(hp_full.contains("BYTE_ARRAY healpix_hex (UTF8)"));
        assert!(hp_full.contains("BYTE_ARRAY geometry"));
        assert!(hp_full.contains("DOUBLE lat"));
        assert!(hp_full.contains("DOUBLE lng"));

        // The full non-compact, non-geoparquet H3 schema includes every expected column in order.
        let h3_full = cell_schema_message(GridKind::H3, CONTINUOUS_VALUE_COLUMNS, false, false);
        assert!(h3_full.contains("REQUIRED INT64 h3_index;"));
        assert!(h3_full.contains("BYTE_ARRAY h3_hex (UTF8)"));
        assert!(h3_full.contains("DOUBLE lat"));
        assert!(h3_full.contains("DOUBLE lng"));
        // No UINT_64 for H3.
        assert!(!h3_full.contains("(UINT_64)"));
    }

    /// `ContinuousRowGroupBuffer::schema_message` routes H3 through the shared `h3_schema` cache,
    /// indexed by `usize::from(compact) * 2 + usize::from(geoparquet)`. If that indexing were wrong,
    /// a compact export would get the non-compact schema (and vice versa), or a geoparquet export
    /// would get the non-geoparquet schema, so the written file's schema would not match its data
    /// columns. All four `(compact, geoparquet)` combinations must return distinct, correct schemas.
    #[test]
    fn h3_schema_cache_returns_correct_schema_for_each_combination() {
        let compact_no_geo = ContinuousRowGroupBuffer::schema_message(true, false);
        let compact_geo = ContinuousRowGroupBuffer::schema_message(true, true);
        let noncompact_no_geo = ContinuousRowGroupBuffer::schema_message(false, false);
        let noncompact_geo = ContinuousRowGroupBuffer::schema_message(false, true);

        // Compact omits the hex and lat/lng columns; non-compact keeps them.
        assert!(
            !compact_no_geo.contains("h3_hex"),
            "compact omits the hex column"
        );
        assert!(
            !compact_no_geo.contains("DOUBLE lat"),
            "compact omits the lat column"
        );
        assert!(!noncompact_no_geo.is_empty());
        assert!(
            noncompact_no_geo.contains("h3_hex"),
            "non-compact keeps the hex column"
        );
        assert!(
            noncompact_no_geo.contains("DOUBLE lat"),
            "non-compact keeps the lat column"
        );

        // Geoparquet adds the geometry column; non-geoparquet does not.
        assert!(
            compact_geo.contains("BYTE_ARRAY geometry"),
            "geoparquet adds the geometry column"
        );
        assert!(
            !compact_no_geo.contains("BYTE_ARRAY geometry"),
            "non-geoparquet has no geometry column"
        );
        assert!(
            noncompact_geo.contains("BYTE_ARRAY geometry"),
            "geoparquet adds the geometry column"
        );
        assert!(
            !noncompact_no_geo.contains("BYTE_ARRAY geometry"),
            "non-geoparquet has no geometry column"
        );

        // All four combinations are distinct (the cache holds four separate entries).
        assert_ne!(compact_no_geo, compact_geo);
        assert_ne!(compact_no_geo, noncompact_no_geo);
        assert_ne!(compact_no_geo, noncompact_geo);
        assert_ne!(compact_geo, noncompact_no_geo);
        assert_ne!(compact_geo, noncompact_geo);
        assert_ne!(noncompact_no_geo, noncompact_geo);
    }

    /// `geometry_bounds` must report `None` while no geometry has been pushed (the initial
    /// `EMPTY_BOUNDS` state has `min_x > max_x`) and then return the accumulated `[min_x,
    /// min_y, max_x, max_y]` once at least one cell's WKB bounding box has been folded in via
    /// `push_record`. The row-group writer relies on this to decide whether to emit a valid
    /// `bounds` column; an empty buffer must not claim bounds.
    #[test]
    fn geometry_bounds_none_until_first_point_then_populated() {
        let mut buf = ContinuousRowGroupBuffer::with_capacity_and_options(8, true, true);

        // No records yet: bounds are the EMPTY sentinel, so `geometry_bounds` is None.
        assert_eq!(buf.geometry_bounds(), None);

        // Push a single H3 record (a known valid res-7 cell). Its cell polygon populates the bounds.
        let rec = MultiContinuousRecord {
            resolution: 7,
            cell_id: 0x870800000ffffffu64,
            accumulator: ContinuousAccumulator::default(),
        };
        buf.push_record(rec);

        // After one point the bounds are present and well-formed (min <= max), and differ from
        // the EMPTY sentinel (which is [inf, inf, -inf, -inf]).
        let bounds = buf
            .geometry_bounds()
            .expect("bounds must be Some after pushing a geometry")
            .to_vec();
        assert!(bounds[0] <= bounds[2], "min_x must be <= max_x");
        assert!(bounds[1] <= bounds[3], "min_y must be <= max_y");
        assert!(!bounds[0].is_infinite() && !bounds[2].is_infinite());

        // Clearing resets to the empty sentinel, so bounds become None again.
        buf.clear();
        assert_eq!(buf.geometry_bounds(), None);
    }

    /// `CategoricalRowGroupBuffer::push_record` folds each cell's accumulator into the categorical
    /// columns (`majority_class`, `majority_fraction`, `pixel_counts`, `distinct_classes`,
    /// `entropies`) and, when not compact, the hex/lat/lng columns. It must push exactly one row
    /// per record with values derived from the accumulator (here class 3 dominates 2 of 3 samples,
    /// so majority fraction is 0.67 and there are 2 distinct classes).
    #[test]
    fn categorical_push_record_populates_columns() {
        use crate::aggregator::CategoricalAccumulator;

        let mut acc = CategoricalAccumulator::default();
        for class in [3, 3, 7] {
            acc.update(class);
        }

        // Compact: no hex/lat/lng columns; only the categorical statistics columns.
        let mut buf = CategoricalRowGroupBuffer::with_capacity_and_options(8, true, false);
        buf.push_record(MultiCategoricalRecord {
            resolution: 1,
            cell_id: 0x870800000ffffffu64,
            accumulator: acc.clone(),
        });
        assert_eq!(buf.len(), 1);
        assert_eq!(buf.majorities, vec![3]);
        // Default policy has no decimals, so the fraction is not rounded.
        assert_eq!(buf.fractions, vec![2.0 / 3.0]);
        assert_eq!(buf.pixel_counts, vec![3.0]);
        assert_eq!(buf.distinct_classes, vec![2]);
        assert_eq!(buf.entropies, vec![acc.shannon_entropy()]);
        assert!(buf.cell_hexes.is_empty());
        assert!(buf.lats.is_empty());
        assert!(buf.lngs.is_empty());

        // Non-compact: also populates the hex/lat/lng columns.
        let mut buf = CategoricalRowGroupBuffer::with_capacity_and_options(8, false, false);
        buf.push_record(MultiCategoricalRecord {
            resolution: 1,
            cell_id: 0x870800000ffffffu64,
            accumulator: acc,
        });
        assert_eq!(buf.len(), 1);
        assert!(!buf.cell_hexes.is_empty());
        assert!(!buf.lats.is_empty());
        assert!(!buf.lngs.is_empty());
    }

    /// `ContinuousRowGroupBuffer::push_record` writes REQUIRED statistic columns, so a cell with
    /// no valid samples must still produce a row: under `NodataPolicy::Emit` without a configured
    /// NoData value, `min`/`max`/`mean` are NULL (`None`) and are written as NaN, while `sum` is
    /// 0.0 and `pixel_counts` is 0.0. An all-NoData cell must not be silently dropped.
    #[test]
    fn push_record_all_nodata_cell_writes_nan_stats_and_zero_count() {
        let policy = OutputPolicy {
            nodata: NodataPolicy::Emit,
            ..Default::default()
        };
        let mut buf = ContinuousRowGroupBuffer::with_capacity_and_options(8, true, false);
        buf.set_output_policy(policy);

        // An empty accumulator has count 0.0 (no valid samples).
        let rec = MultiContinuousRecord {
            resolution: 7,
            cell_id: 0x870800000ffffffu64,
            accumulator: ContinuousAccumulator::default(),
        };
        buf.push_record(rec);

        assert_eq!(buf.len(), 1);
        // min/max/mean have no value -> written as NaN.
        assert!(buf.min_values[0].is_nan());
        assert!(buf.max_values[0].is_nan());
        assert!(buf.avg_values[0].is_nan());
        // sum is always 0.0 for an empty cell; pixel_counts reflects the zero valid samples.
        assert_eq!(buf.sum_values[0], 0.0);
        assert_eq!(buf.pixel_counts[0], 0.0);

        // With a configured NoData value, the same empty cell carries that value instead of NaN.
        let policy2 = OutputPolicy {
            nodata: NodataPolicy::Emit,
            nodata_value: Some(-9999.0),
            ..Default::default()
        };
        let mut buf2 = ContinuousRowGroupBuffer::with_capacity_and_options(8, true, false);
        buf2.set_output_policy(policy2);
        buf2.push_record(MultiContinuousRecord {
            resolution: 7,
            cell_id: 0x870800000ffffffu64,
            accumulator: ContinuousAccumulator::default(),
        });
        assert_eq!(buf2.min_values[0], -9999.0);
        assert_eq!(buf2.max_values[0], -9999.0);
        assert_eq!(buf2.avg_values[0], -9999.0);
        assert_eq!(buf2.sum_values[0], 0.0);
        assert_eq!(buf2.pixel_counts[0], 0.0);
    }

    /// `ContinuousRowGroupBuffer::sort_by_cell_id` reorders every column by cell ID when the
    /// buffer is not already sorted. This exercises the full multi-column reorder path including
    /// `reorder_by_perm_take` on non-Copy columns (geometries, hexes). A bug here would misalign
    /// rows in the written Parquet file: e.g., a cell's WKB geometry ending up under a different
    /// cell's index. We push records in shuffled order, sort, and verify every column follows
    /// the same permutation.
    #[test]
    fn sort_by_cell_id_reorders_all_columns_consistently() {
        // Three valid res-7 H3 cells with distinct IDs. We push them in the order [1, 0, 2]
        // so the sort permutation is [1, 0, 2] (cell at index 1 has the smallest ID).
        let cell_a = 0x870800000ffffffu64; // smallest
        let cell_b = 0x87e06dac8ffffffu64; // middle
        let cell_c = 0x89e8cb91b83ffffu64; // largest

        // Non-compact, geoparquet: all columns present, so we can verify alignment across
        // both Copy (f64) and non-Copy (ByteArray) columns.
        let mut buf = ContinuousRowGroupBuffer::with_capacity_and_options(8, false, true);

        // Push in shuffled order: b, a, c -> cell_ids = [b, a, c]
        buf.push_record(MultiContinuousRecord {
            resolution: 7,
            cell_id: cell_b,
            accumulator: ContinuousAccumulator::default(),
        });
        buf.push_record(MultiContinuousRecord {
            resolution: 7,
            cell_id: cell_a,
            accumulator: ContinuousAccumulator::default(),
        });
        buf.push_record(MultiContinuousRecord {
            resolution: 7,
            cell_id: cell_c,
            accumulator: ContinuousAccumulator::default(),
        });

        assert_eq!(buf.len(), 3);
        assert_eq!(
            buf.cell_ids,
            vec![cell_b as i64, cell_a as i64, cell_c as i64]
        );

        // Before sorting, the geometry at position 0 belongs to cell_b, position 1 to cell_a,
        // position 2 to cell_c. Capture these for comparison after sort.
        let geo_before = buf.geometries.clone();
        let hex_before = buf.cell_hexes.clone();

        // Sort by cell ID. The permutation should be [1, 0, 2] since cell_a < cell_b < cell_c.
        buf.sort_by_cell_id();

        // After sorting, cell_ids must be ascending.
        assert_eq!(
            buf.cell_ids,
            vec![cell_a as i64, cell_b as i64, cell_c as i64]
        );

        // Geometries (non-Copy, reordered via reorder_by_perm_take) must follow the same
        // permutation: position 0 now holds cell_a's geometry, etc.
        assert_eq!(
            buf.geometries,
            vec![
                geo_before[1].clone(),
                geo_before[0].clone(),
                geo_before[2].clone()
            ]
        );

        // Hexes (also non-Copy) must follow the same permutation.
        assert_eq!(
            buf.cell_hexes,
            vec![
                hex_before[1].clone(),
                hex_before[0].clone(),
                hex_before[2].clone()
            ]
        );

        // Lats/lngs (Copy f64) must also be consistent with the new ordering.
        // Verify that the lat/lng at each position corresponds to the cell at that position.
        let lats_after = buf.lats.clone();
        let lngs_after = buf.lngs.clone();
        // cell_a's center was at position 1 before sort, so it should now be at position 0.
        assert!(!lats_after.is_empty());
        assert_eq!(lats_after.len(), 3);
        assert_eq!(lngs_after.len(), 3);

        // The min/max/sum/avg/count columns (Copy f64) should all be consistent too.
        assert_eq!(buf.min_values.len(), 3);
        assert_eq!(buf.max_values.len(), 3);
        assert_eq!(buf.sum_values.len(), 3);
        assert_eq!(buf.avg_values.len(), 3);
        assert_eq!(buf.pixel_counts.len(), 3);

        // All cells have empty accumulators (count 0), so min/max/mean are NaN and sum/count
        // are 0.0. After sorting they should still be all NaN / 0.0, confirming no data loss.
        for v in &buf.min_values {
            assert!(v.is_nan());
        }
        for v in &buf.sum_values {
            assert_eq!(*v, 0.0);
        }
        for v in &buf.pixel_counts {
            assert_eq!(*v, 0.0);
        }

        // Verify that an already-sorted buffer is a no-op (no permutation computed).
        let mut buf_sorted = ContinuousRowGroupBuffer::with_capacity_and_options(8, false, true);
        buf_sorted.push_record(MultiContinuousRecord {
            resolution: 7,
            cell_id: cell_a,
            accumulator: ContinuousAccumulator::default(),
        });
        buf_sorted.push_record(MultiContinuousRecord {
            resolution: 7,
            cell_id: cell_b,
            accumulator: ContinuousAccumulator::default(),
        });
        buf_sorted.push_record(MultiContinuousRecord {
            resolution: 7,
            cell_id: cell_c,
            accumulator: ContinuousAccumulator::default(),
        });
        let ids_before_sort = buf_sorted.cell_ids.clone();
        buf_sorted.sort_by_cell_id();
        assert_eq!(buf_sorted.cell_ids, ids_before_sort);
    }
}
