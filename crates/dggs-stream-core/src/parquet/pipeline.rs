//! Double-buffered streaming pipeline and row-group buffer abstractions for Parquet export.
//!
//! Provides lock-free double-buffered channel streaming: the aggregation stream drains
//! into the current buffer while a background thread sorts and flushes the previous buffer
//! to disk with zero pipeline stalls.

use std::fs::File;
use std::path::Path;
use std::sync::mpsc::sync_channel;
use std::sync::Arc;
use std::thread;

use parquet::basic::Encoding;
use parquet::column::writer::ColumnWriter;
use parquet::data_type::ByteArray;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{WriterProperties, WriterVersion};
use parquet::file::writer::{SerializedFileWriter, SerializedRowGroupWriter};
use parquet::schema::parser::parse_message_type;
use parquet::schema::types::ColumnPath;

pub use crate::aggregator::multi_horizon::RecordStreamer;
use crate::aggregator::output_policy::OutputPolicy;
use crate::grid::GridKind;
use crate::parquet::column_order::restore_type_defined_float_orders;
use crate::parquet::geoparquet_metadata::build_geoparquet_metadata;
use crate::parquet::writer::ParquetExportConfig;

/// Streaming source abstraction for Parquet serialization.
///
/// Implemented by streaming raster aggregators producing completed records
/// for row-group batching.
pub trait ParquetStreamer {
    type Record;

    /// Drain up to `max_rows` completed records directly into a consumer closure
    fn drain_completed_into<F>(
        &mut self,
        max_rows: usize,
        consumer: F,
    ) -> crate::error::Result<usize>
    where
        F: FnMut(usize, Self::Record);

    /// Optional spatial bounding box in WGS84 [min_lon, min_lat, max_lon, max_lat]
    fn bounds_wgs84(&self) -> Option<[f64; 4]> {
        None
    }

    /// Spatial grid system used by this streamer
    fn grid(&self) -> GridKind {
        GridKind::H3
    }

    /// NoData policy and decimal rounding of the values written.
    fn output_policy(&self) -> OutputPolicy {
        OutputPolicy::default()
    }

    /// The runtime profile to report row-group writing into, if any.
    fn run_profile(&self) -> Option<Arc<crate::run_profile::RunProfile>> {
        None
    }
}

impl<T: RecordStreamer> ParquetStreamer for T {
    type Record = T::Record;

    #[inline(always)]
    fn drain_completed_into<F>(
        &mut self,
        max_rows: usize,
        consumer: F,
    ) -> crate::error::Result<usize>
    where
        F: FnMut(usize, Self::Record),
    {
        RecordStreamer::drain_completed_into(self, max_rows, consumer)
    }

    #[inline]
    fn bounds_wgs84(&self) -> Option<[f64; 4]> {
        RecordStreamer::bounds_wgs84(self)
    }

    #[inline]
    fn grid(&self) -> GridKind {
        RecordStreamer::grid(self)
    }

    #[inline]
    fn output_policy(&self) -> OutputPolicy {
        RecordStreamer::output_policy(self)
    }

    fn run_profile(&self) -> Option<Arc<crate::run_profile::RunProfile>> {
        RecordStreamer::run_profile(self)
    }
}

#[inline]
pub(crate) fn compute_sort_permutation(cell_indices: &[i64]) -> Option<Vec<usize>> {
    let n = cell_indices.len();
    if n <= 1 {
        return None;
    }
    let mut already_sorted = true;
    for i in 1..n {
        if cell_indices[i] < cell_indices[i - 1] {
            already_sorted = false;
            break;
        }
    }
    if already_sorted {
        return None;
    }
    let mut perm: Vec<usize> = (0..n).collect();
    perm.sort_unstable_by_key(|&i| cell_indices[i]);
    Some(perm)
}

#[inline]
pub(crate) fn reorder_by_perm<T: Copy>(vec: &mut Vec<T>, perm: &[usize]) {
    let mut reordered = Vec::with_capacity(perm.len());
    for &i in perm {
        reordered.push(vec[i]);
    }
    *vec = reordered;
}

#[inline]
pub(crate) fn reorder_by_perm_take<T: Default>(vec: &mut Vec<T>, perm: &[usize]) {
    let mut reordered = Vec::with_capacity(perm.len());
    for &i in perm {
        reordered.push(std::mem::take(&mut vec[i]));
    }
    *vec = reordered;
}

#[inline(always)]
pub(crate) fn write_i64_column(
    row_group_writer: &mut SerializedRowGroupWriter<'_, File>,
    values: &[i64],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if let Some(mut col_writer) = row_group_writer.next_column()? {
        if let ColumnWriter::Int64ColumnWriter(ref mut typed) = col_writer.untyped() {
            typed.write_batch(values, None, None)?;
        }
        col_writer.close()?;
    }
    Ok(())
}

#[inline(always)]
pub(crate) fn write_f64_column(
    row_group_writer: &mut SerializedRowGroupWriter<'_, File>,
    values: &[f64],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if let Some(mut col_writer) = row_group_writer.next_column()? {
        if let ColumnWriter::DoubleColumnWriter(ref mut typed) = col_writer.untyped() {
            typed.write_batch(values, None, None)?;
        }
        col_writer.close()?;
    }
    Ok(())
}

#[inline(always)]
pub(crate) fn write_byte_array_column(
    row_group_writer: &mut SerializedRowGroupWriter<'_, File>,
    values: &[ByteArray],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if let Some(mut col_writer) = row_group_writer.next_column()? {
        if let ColumnWriter::ByteArrayColumnWriter(ref mut typed) = col_writer.untyped() {
            typed.write_batch(values, None, None)?;
        }
        col_writer.close()?;
    }
    Ok(())
}

/// Common trait for Parquet row group column buffers (continuous and categorical)
pub trait ParquetRowGroupBuffer: Sized + Send + 'static {
    type Record;

    /// Allocate a new buffer with target row group capacity and options
    fn with_capacity_and_options(capacity: usize, compact: bool, geoparquet: bool) -> Self;

    /// Allocate a new buffer with target row group capacity, options, and grid kind
    fn with_capacity_and_grid_options(
        capacity: usize,
        compact: bool,
        geoparquet: bool,
        _grid: GridKind,
    ) -> Self {
        Self::with_capacity_and_options(capacity, compact, geoparquet)
    }

    /// Allocate a new buffer with target row group capacity (default geoparquet: false)
    fn with_capacity(capacity: usize, compact: bool) -> Self {
        Self::with_capacity_and_options(capacity, compact, false)
    }

    /// Use `policy` for the values of records pushed from now on. The columns are
    /// `REQUIRED`, so a statistic the policy leaves NULL is written as NaN.
    fn set_output_policy(&mut self, _policy: OutputPolicy) {}

    /// Whether this buffer type can write every cell `policy` produces.
    fn check_output_policy(_policy: &OutputPolicy) -> Result<(), String> {
        Ok(())
    }

    /// Push a single stream record into column vectors
    fn push_record(&mut self, record: Self::Record);

    /// Current number of rows in the buffer
    fn len(&self) -> usize;

    /// `[min_lon, min_lat, max_lon, max_lat]` of the geometries buffered since
    /// the last `clear`, or `None` without geometries.
    fn geometry_bounds(&self) -> Option<[f64; 4]> {
        None
    }

    /// Check if the buffer is empty
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Clear all column vectors for buffer recycling
    fn clear(&mut self);

    /// Sort all columns by cell ID in-place (if not already sorted)
    fn sort_by_cell_id(&mut self);

    /// Write all columns as a new row group in the Parquet file
    fn flush_to_row_group(
        &self,
        writer: &mut SerializedFileWriter<File>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;

    /// Return schema definition string for this buffer type
    fn schema_message(compact: bool, geoparquet: bool) -> &'static str;

    /// Return schema definition string for this buffer type and grid kind
    fn schema_message_for(
        _grid: GridKind,
        compact: bool,
        geoparquet: bool,
    ) -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed(Self::schema_message(compact, geoparquet))
    }
}

pub(super) fn open_writer<B: ParquetRowGroupBuffer>(
    file: File,
    grid: GridKind,
    config: &ParquetExportConfig,
) -> Result<SerializedFileWriter<File>, Box<dyn std::error::Error + Send + Sync>> {
    let message_type = B::schema_message_for(
        grid,
        config.should_omit_redundant_columns(),
        config.geoparquet,
    );
    let schema = Arc::new(parse_message_type(&message_type)?);

    let props_builder = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_column_encoding(
            ColumnPath::from(grid.index_column_name()),
            Encoding::DELTA_BINARY_PACKED,
        )
        .set_compression(config.compression);

    Ok(SerializedFileWriter::new(
        file,
        schema,
        Arc::new(props_builder.build()),
    )?)
}

pub(super) fn close_writer(
    mut writer: SerializedFileWriter<File>,
    file: &mut File,
    bbox: Option<[f64; 4]>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if let Some(bounds) = bbox {
        writer.append_key_value_metadata(KeyValue::new(
            "geo".to_string(),
            build_geoparquet_metadata("geometry", bounds),
        ));
    }
    let metadata = writer.close()?;
    restore_type_defined_float_orders(file, metadata.file_metadata().column_orders())?;
    Ok(())
}

/// Generic double-buffered streaming pipeline from any horizon streamer to Parquet with progress reporting
pub fn run_parquet_streaming_pipeline_with_progress<S, B, P, F>(
    mut streamer: S,
    parquet_path: P,
    parquet_config: ParquetExportConfig,
    mut progress_callback: F,
) -> Result<usize, Box<dyn std::error::Error + Send + Sync>>
where
    S: ParquetStreamer,
    B: ParquetRowGroupBuffer<Record = S::Record>,
    P: AsRef<Path>,
    F: FnMut(usize),
{
    let compact = parquet_config.should_omit_redundant_columns();
    let geoparquet = parquet_config.geoparquet;
    let row_group_size = parquet_config.row_group_size.max(1);
    let grid = streamer.grid();
    let policy = streamer.output_policy();
    B::check_output_policy(&policy)?;
    let run_profile = streamer.run_profile();

    // The GeoParquet `geo` metadata is appended once every row is written, so its
    // bbox covers the cell geometries themselves (which extend past the raster).
    let fallback_bbox = streamer
        .bounds_wgs84()
        .unwrap_or([-180.0, -90.0, 180.0, 90.0]);

    if let Some(parent) = parquet_path.as_ref().parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }

    // Publish only a complete export. Failed streams must not replace an existing file
    // with a valid-looking, partial Parquet dataset.
    let parent = parquet_path
        .as_ref()
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let output_file = tempfile::NamedTempFile::new_in(parent)?;
    let file = output_file.reopen()?;
    let mut footer_file = output_file.reopen()?;
    let mut writer = open_writer::<B>(file, grid, &parquet_config)?;

    let (writer_tx, writer_rx) = sync_channel::<B>(2);
    let (recycle_tx, recycle_rx) = sync_channel::<B>(2);

    let new_buffer = move || {
        let mut buffer =
            B::with_capacity_and_grid_options(row_group_size, compact, geoparquet, grid);
        buffer.set_output_policy(policy);
        buffer
    };
    let buf1 = new_buffer();
    let buf2 = new_buffer();
    let _ = recycle_tx.send(buf2);

    let writer_handle = thread::spawn(
        move || -> Result<usize, Box<dyn std::error::Error + Send + Sync>> {
            let mut total_rows = 0usize;
            let mut bbox: Option<[f64; 4]> = None;
            // Sorting and writing row groups is this exporter's serialization time.
            let mut clock = crate::run_profile::SerializeClock::start(run_profile);
            while let Ok(mut buf) = clock.wait(|| writer_rx.recv()) {
                if !buf.is_empty() {
                    buf.sort_by_cell_id();
                    let count = buf.len();
                    buf.flush_to_row_group(&mut writer)?;
                    total_rows += count;
                    clock.rows(count);
                    if let Some(b) = buf.geometry_bounds() {
                        bbox = Some(bbox.map_or(b, |a| {
                            [
                                a[0].min(b[0]),
                                a[1].min(b[1]),
                                a[2].max(b[2]),
                                a[3].max(b[3]),
                            ]
                        }));
                    }
                    buf.clear();
                    let _ = recycle_tx.send(buf);
                }
            }
            close_writer(
                writer,
                &mut footer_file,
                geoparquet.then_some(bbox.unwrap_or(fallback_bbox)),
            )?;
            Ok(total_rows)
        },
    );

    let mut current_buf = buf1;
    let mut total_drained = 0usize;

    loop {
        let space_left = row_group_size.saturating_sub(current_buf.len()).max(1);
        let drained = match streamer.drain_completed_into(space_left, |_, record| {
            current_buf.push_record(record);
        }) {
            Ok(n) => n,
            Err(error) => {
                // Unblock the writer and join it before returning the stream failure.
                drop(writer_tx);
                drop(recycle_rx);
                let _ = writer_handle.join();
                return Err(error.into());
            }
        };
        total_drained += drained;
        if drained > 0 {
            progress_callback(total_drained);
        }

        if current_buf.len() >= row_group_size {
            if writer_tx.send(current_buf).is_err() {
                break;
            }
            current_buf = match recycle_rx.recv() {
                Ok(b) => b,
                Err(_) => new_buffer(),
            };
        }

        if drained == 0 {
            if !current_buf.is_empty() {
                let _ = writer_tx.send(current_buf);
            }
            break;
        }
    }

    drop(writer_tx);
    let total_cells = match writer_handle.join() {
        Ok(res) => res?,
        Err(_) => return Err("Background Parquet writer thread panicked".into()),
    };
    output_file.persist(&parquet_path)?;
    Ok(total_cells)
}

/// Generic double-buffered streaming pipeline from any horizon streamer to Parquet
pub fn run_parquet_streaming_pipeline<S, B, P>(
    streamer: S,
    parquet_path: P,
    parquet_config: ParquetExportConfig,
) -> Result<usize, Box<dyn std::error::Error + Send + Sync>>
where
    S: ParquetStreamer,
    B: ParquetRowGroupBuffer<Record = S::Record>,
    P: AsRef<Path>,
{
    run_parquet_streaming_pipeline_with_progress::<S, B, P, _>(
        streamer,
        parquet_path,
        parquet_config,
        |_| {},
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `compute_sort_permutation` returns the index permutation that sorts `cell_indices` in
    /// ascending order, and `None` when no reordering is needed (already sorted, or a single
    /// element). A wrong permutation would reorder row-group columns inconsistently, misaligning
    /// rows in the written Parquet file.
    #[test]
    fn compute_sort_permutation_sorts_and_detects_sorted() {
        // Empty input -> no permutation needed.
        assert_eq!(compute_sort_permutation(&[]), None);

        // Single element -> no permutation needed.
        assert_eq!(compute_sort_permutation(&[42]), None);

        // Already sorted -> no permutation needed.
        assert_eq!(compute_sort_permutation(&[1, 2, 3, 4]), None);

        // Unsorted -> permutation that maps positions to sorted order.
        // [3, 1, 2] sorted is [1, 2, 3]; the values live at indices 1, 2, 0 respectively.
        assert_eq!(compute_sort_permutation(&[3, 1, 2]), Some(vec![1, 2, 0]));

        // Reverse-ordered -> permutation reverses.
        assert_eq!(compute_sort_permutation(&[3, 2, 1]), Some(vec![2, 1, 0]));

        // Duplicates preserve relative stability of first-occurrence ordering (sort_unstable_by_key
        // is not stable, so we only check the resulting multiset is correct).
        let perm = compute_sort_permutation(&[5, 5, 1]).unwrap();
        assert_eq!(perm.len(), 3);
        // The smallest value (index 2) must come first.
        assert_eq!(perm[0], 2);

        // Larger unsorted case: verify applying the permutation yields sorted output.
        let indices = vec![7, 2, 9, 1, 5];
        let perm = compute_sort_permutation(&indices).expect("unsorted input needs a permutation");
        let mut reordered = Vec::with_capacity(indices.len());
        for &i in &perm {
            reordered.push(indices[i]);
        }
        assert_eq!(reordered, vec![1, 2, 5, 7, 9]);
    }

    /// `reorder_by_perm_take` moves values out of their original positions (leaving
    /// `Default::default()` behind) and reorders them into the new vector according to the
    /// permutation. This is the variant used for non-`Copy` columns such as WKB geometries
    /// and hex strings during `sort_by_cell_id`. A bug here would either leave stale
    /// defaults mixed into the sorted column or fail to move every element, corrupting the
    /// written Parquet file.
    #[test]
    fn reorder_by_perm_take_moves_values_and_leaves_defaults_behind() {
        // Empty vec -> stays empty.
        let mut empty: Vec<i64> = Vec::new();
        reorder_by_perm_take(&mut empty, &[]);
        assert!(empty.is_empty());

        // Single element with identity permutation -> unchanged.
        let mut single = vec![42i64];
        reorder_by_perm_take(&mut single, &[0]);
        assert_eq!(single, vec![42]);

        // Unsorted permutation: elements are moved to their new positions and old positions
        // get Default::default(). For [3, 1, 2] the sort permutation is [1, 2, 0], so the
        // result should be [1, 2, 3].
        let mut v = vec![3i64, 1, 2];
        reorder_by_perm_take(&mut v, &[1, 2, 0]);
        assert_eq!(v, vec![1, 2, 3]);

        // Identity permutation on a multi-element vec: each element is taken from its own
        // position and placed back in that same position, so the vec is unchanged. This is
        // consistent with `reorder_by_perm` (the Copy variant) for the identity case.
        let mut identity = vec![10i64, 20, 30];
        reorder_by_perm_take(&mut identity, &[0, 1, 2]);
        assert_eq!(identity, vec![10, 20, 30]);

        // Non-Copy type (String): verifies the take semantics work for heap types too.
        let mut strs = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        reorder_by_perm_take(&mut strs, &[2, 0, 1]);
        assert_eq!(
            strs,
            vec!["c".to_string(), "a".to_string(), "b".to_string()]
        );
    }
}
