//! Streaming merge of partitioned CLI scan outputs.
//!
//! This module owns partition-set validation, final/partial row separation, per-cell
//! partial-state merging, column concatenation, and IPC/JSONL merge output.

use std::collections::VecDeque;
use std::fs::File;
use std::io::{BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::{ChunkBlock, MultiResolutionConfig};
use dggs_stream_core::aggregator::output_policy::OutputPolicy;
use dggs_stream_core::columnar::ground_area::{categorical_ground_area_schema, ground_area_schema};
use dggs_stream_core::columnar::ipc::{write_ipc_stream, write_jsonl_stream, IpcStreamReader};
use dggs_stream_core::columnar::partitioned::{
    merge_partial_batches_for, PartialScanKind, PARTIAL_STATE_COLUMN,
};
use dggs_stream_core::columnar::{ColumnArray, ColumnSchema, RecordBatch};
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::grid::GridKind;

use crate::partition::{header_output_policy, read_partition_header, PartitionHeader};
use crate::stream::StreamOutputFormat;

/// Options for [`merge_partition_files`].
#[derive(Debug, Clone)]
pub struct CliMergeOptions {
    /// Partition files written by `ipc --partition`: every partition of one plan, once,
    /// scanned from the same input with the same options and columns.
    pub inputs: Vec<PathBuf>,
    /// Categorical partitions (also inferred from categorical-only columns). Ground-area
    /// partitions (`--ground-area --partition`), and whether they are categorical, are
    /// recognized from their headers.
    pub categorical: bool,
    pub output_format: StreamOutputFormat,
    pub batch_size: usize,
}

/// Combine the partition files of a scan into its final rows: every file's final rows are
/// passed through (without `partial_state`), then the partial rows of all files are merged
/// per cell. The result equals an unpartitioned scan's rows, in another order.
///
/// Before writing anything, the files' headers are checked to be every partition of one
/// plan exactly once, scanned from the same input with the same options. Files are then
/// streamed one batch at a time; only partial rows are held in memory. Returns the number
/// of rows written.
pub fn merge_partition_files<W: Write>(opts: &CliMergeOptions, writer: &mut W) -> Result<usize> {
    if opts.inputs.is_empty() {
        return Err(DggsStreamError::InvalidParameter(
            "merge needs at least one partition file".into(),
        ));
    }
    let mut headers = Vec::with_capacity(opts.inputs.len());
    let mut schema: Option<Arc<ColumnSchema>> = None;
    for path in &opts.inputs {
        let (header, stream) = open_partition_file(path)?;
        match &schema {
            None => schema = Some(stream.schema()),
            Some(first) if **first != *stream.schema() => {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "'{}' has other columns than '{}'; merge the partitions of one scan",
                    path.display(),
                    opts.inputs[0].display()
                )))
            }
            Some(_) => {}
        }
        headers.push(header);
    }
    check_partition_set(&opts.inputs, &headers)?;

    let mut files: VecDeque<PathBuf> = opts.inputs.iter().cloned().collect();
    let first_path = files.pop_front().expect("inputs are not empty");
    let (_, first) = open_partition_file(&first_path)?;
    let input_schema = first.schema();
    let state_idx = input_schema.index_of(PARTIAL_STATE_COLUMN).ok_or_else(|| {
        DggsStreamError::InvalidParameter(format!(
            "'{}' has no {PARTIAL_STATE_COLUMN} column",
            first_path.display()
        ))
    })?;
    let keep: Vec<usize> = (0..input_schema.fields.len())
        .filter(|&i| i != state_idx)
        .collect();
    let names: Vec<&str> = keep
        .iter()
        .map(|&i| input_schema.fields[i].name.as_str())
        .collect();

    // The partitions' own header names the grid; older files only show it in the
    // index column's name.
    let grid = headers[0]
        .scan
        .get("grid")
        .and_then(|v| v.as_str())
        .and_then(GridKind::parse)
        .or_else(|| {
            GridKind::ALL.into_iter().find(|grid| {
                input_schema.index_of(grid.index_column_name()).is_some()
                    || input_schema.index_of(grid.hex_column_name()).is_some()
            })
        })
        .unwrap_or(GridKind::H3);
    let ground_area = headers[0]
        .scan
        .get("ground_area")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let continuous = ColumnSchema::continuous_for(grid, &[]);
    let categorical_only = names.iter().any(|n| continuous.index_of(n).is_none());
    let header_categorical = headers[0]
        .scan
        .get("categorical")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let (kind, base, what) = if ground_area && (header_categorical || opts.categorical) {
        (
            PartialScanKind::GroundAreaCategorical,
            categorical_ground_area_schema(grid, false),
            "categorical ground-area",
        )
    } else if ground_area {
        (
            PartialScanKind::GroundArea,
            ground_area_schema(grid, false),
            "ground-area",
        )
    } else if opts.categorical || categorical_only {
        (
            PartialScanKind::Categorical,
            ColumnSchema::categorical_wide_for(grid),
            "categorical",
        )
    } else {
        (PartialScanKind::Continuous, continuous, "continuous")
    };
    let projection = names
        .iter()
        .map(|n| {
            base.index_of(n).ok_or_else(|| {
                DggsStreamError::InvalidParameter(format!(
                    "column '{n}' is not a {what} scan column"
                ))
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let output_schema = Arc::new(input_schema.project(&keep)?);

    let mut merger = PartitionMerge {
        files,
        input_schema: Arc::clone(&input_schema),
        state_idx,
        keep,
        current: Some(first),
        partials: Vec::new(),
        merged: VecDeque::new(),
        merge: Some(MergeSpec {
            grid,
            kind,
            projection,
            batch_size: opts.batch_size,
            output: header_output_policy(&headers[0].scan),
        }),
    };
    let rows = match opts.output_format {
        StreamOutputFormat::Ipc => write_ipc_stream(writer, &output_schema, &mut merger),
        StreamOutputFormat::Jsonl => write_jsonl_stream(writer, &mut merger),
    }?;
    Ok(rows)
}

type PartitionStream = IpcStreamReader<BufReader<File>>;

/// Open a partition file: its header, and a reader positioned at its first batch.
fn open_partition_file(path: &Path) -> Result<(PartitionHeader, PartitionStream)> {
    let context = |e: DggsStreamError| {
        DggsStreamError::InvalidParameter(format!(
            "'{}' is not a partition file written by `ipc --partition`: {e}",
            path.display()
        ))
    };
    let file = File::open(path).map_err(|e| {
        DggsStreamError::InvalidParameter(format!("cannot open '{}': {e}", path.display()))
    })?;
    let mut reader = BufReader::new(file);
    let header = read_partition_header(&mut reader).map_err(context)?;
    let stream = IpcStreamReader::new(reader).map_err(context)?;
    Ok((header, stream))
}

/// Check that `headers` are every partition of one plan exactly once, from one scan.
fn check_partition_set(paths: &[PathBuf], headers: &[PartitionHeader]) -> Result<()> {
    let invalid = |msg: String| Err(DggsStreamError::InvalidParameter(msg));
    let first = &headers[0];
    let name = |i: usize| paths[i].display().to_string();
    for (i, h) in headers.iter().enumerate().skip(1) {
        if h.scan != first.scan {
            return invalid(format!(
                "'{}' was scanned with other options than '{}' ({} vs {}); merge the partitions of one scan",
                name(i),
                name(0),
                h.scan,
                first.scan
            ));
        }
        if h.partition.count != first.partition.count
            || h.partition.mosaic_fingerprint != first.partition.mosaic_fingerprint
        {
            return invalid(format!(
                "'{}' belongs to another plan than '{}'",
                name(i),
                name(0)
            ));
        }
    }
    let count = first.partition.count as usize;
    let mut seen: Vec<Option<usize>> = vec![None; count];
    for (i, h) in headers.iter().enumerate() {
        let index = h.partition.index as usize;
        match seen.get_mut(index) {
            None => {
                return invalid(format!(
                    "'{}' has partition index {index} of {count}",
                    name(i)
                ))
            }
            Some(Some(j)) => {
                return invalid(format!(
                    "partition {index} is given twice ('{}' and '{}')",
                    name(*j),
                    name(i)
                ))
            }
            Some(slot) => *slot = Some(i),
        }
    }
    let missing: Vec<String> = seen
        .iter()
        .enumerate()
        .filter(|(_, s)| s.is_none())
        .map(|(k, _)| k.to_string())
        .collect();
    if !missing.is_empty() {
        return invalid(format!(
            "missing partition(s) {} of {count}: merge needs every partition of the plan",
            missing.join(", ")
        ));
    }
    // Plans with the same partition count for one layout could still differ; their
    // partitions would then overlap.
    let blocks: Vec<(usize, &ChunkBlock)> = headers
        .iter()
        .enumerate()
        .flat_map(|(i, h)| h.partition.blocks.iter().map(move |b| (i, b)))
        .collect();
    for (a, (i, x)) in blocks.iter().enumerate() {
        for (j, y) in &blocks[a + 1..] {
            let overlap = x.tile_idx == y.tile_idx
                && x.col_start < y.col_end
                && y.col_start < x.col_end
                && x.row_start < y.row_end
                && y.row_start < x.row_end;
            if overlap {
                return invalid(format!(
                    "'{}' and '{}' cover the same chunks: they come from different plans",
                    name(*i),
                    name(*j)
                ));
            }
        }
    }
    Ok(())
}

struct MergeSpec {
    grid: GridKind,
    kind: PartialScanKind,
    projection: Vec<usize>,
    batch_size: usize,
    /// NoData policy, NoData value and decimals of the scan, so merged boundary cells
    /// are written as the interior ones were.
    output: OutputPolicy,
}

/// Yields every file's final rows, streaming the files one batch at a time and keeping
/// their partial rows, then the merged partial rows.
struct PartitionMerge {
    files: VecDeque<PathBuf>,
    input_schema: Arc<ColumnSchema>,
    state_idx: usize,
    keep: Vec<usize>,
    /// The file being read.
    current: Option<PartitionStream>,
    partials: Vec<RecordBatch>,
    /// Merged output batches.
    merged: VecDeque<RecordBatch>,
    /// Taken when the merged rows are queued.
    merge: Option<MergeSpec>,
}

impl PartitionMerge {
    /// The next output batch; `Ok(None)` when done.
    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if let Some(batch) = self.merged.pop_front() {
                return Ok(Some(batch));
            }
            if let Some(stream) = &mut self.current {
                match stream.next().transpose()? {
                    Some(batch) => {
                        if let Some(finals) = self.split(batch)? {
                            return Ok(Some(finals));
                        }
                    }
                    None => self.current = None,
                }
                continue;
            }
            if let Some(path) = self.files.pop_front() {
                let (_, stream) = open_partition_file(&path)?;
                if *stream.schema() != *self.input_schema {
                    return Err(DggsStreamError::InvalidParameter(format!(
                        "'{}' changed while merging",
                        path.display()
                    )));
                }
                self.current = Some(stream);
                continue;
            }
            let Some(spec) = self.merge.take() else {
                return Ok(None);
            };
            // The CLI's scans have no value filters or quantiles, so the default merge
            // settings match them apart from the output policy; the resolutions come from
            // the partial rows.
            let mut config = MultiResolutionConfig::new(vec![8]).with_grid(spec.grid);
            config.apply_output_policy(spec.output);
            let (_, merged) = merge_partial_batches_for(
                spec.kind,
                &std::mem::take(&mut self.partials),
                &config,
                Some(&spec.projection),
                spec.batch_size,
            )?;
            self.merged = merged.into();
        }
    }

    /// Keep the partial rows of an input batch; return its final rows without
    /// `partial_state` (`None` when it has none). Rows are split into contiguous runs.
    fn split(&mut self, batch: RecordBatch) -> Result<Option<RecordBatch>> {
        let is_partial: Vec<bool> = match &batch.columns[self.state_idx] {
            ColumnArray::Binary { validity, .. } => match validity {
                Some(v) => v.clone(),
                None => vec![true; batch.num_rows],
            },
            _ => {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "{PARTIAL_STATE_COLUMN} must be a Binary column"
                )))
            }
        };
        let mut finals: Vec<RecordBatch> = Vec::new();
        let mut start = 0;
        while start < batch.num_rows {
            let partial = is_partial[start];
            let len = is_partial[start..]
                .iter()
                .take_while(|&&p| p == partial)
                .count();
            let run = batch.slice(start, len);
            if partial {
                self.partials.push(run);
            } else {
                finals.push(run.project(&self.keep)?);
            }
            start += len;
        }
        Ok(match finals.len() {
            0 => None,
            1 => finals.pop(),
            _ => Some(concat_batches(finals)?),
        })
    }
}

impl Iterator for PartitionMerge {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_batch().transpose()
    }
}

/// Concatenate batches of one schema.
fn concat_batches(batches: Vec<RecordBatch>) -> Result<RecordBatch> {
    let schema = Arc::clone(&batches[0].schema);
    let columns = (0..schema.fields.len())
        .map(|c| {
            let mut parts = batches.iter().map(|b| b.columns[c].clone());
            let mut acc = parts.next().expect("at least one batch");
            for part in parts {
                append_column(&mut acc, part);
            }
            acc
        })
        .collect();
    RecordBatch::try_new(schema, columns)
}

fn append_column(acc: &mut ColumnArray, part: ColumnArray) {
    let (acc_len, part_len) = (acc.len(), part.len());
    fn join(a: &mut Option<Vec<bool>>, b: Option<Vec<bool>>, a_len: usize, b_len: usize) {
        if a.is_none() && b.is_none() {
            return;
        }
        let mut v = a.take().unwrap_or_else(|| vec![true; a_len]);
        v.extend(b.unwrap_or_else(|| vec![true; b_len]));
        *a = Some(v);
    }
    macro_rules! extend {
        ($($variant:ident),*) => {
            match (acc, part) {
                $((
                    ColumnArray::$variant { values, validity },
                    ColumnArray::$variant { values: more, validity: more_validity },
                ) => {
                    values.extend(more);
                    join(validity, more_validity, acc_len, part_len);
                })*
                _ => unreachable!("batches of one schema have equal column types"),
            }
        };
    }
    extend!(UInt64, Int64, UInt8, Float64, Boolean, Utf8, Binary);
}
