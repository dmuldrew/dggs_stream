//! Stream the core's area-weighted records through the CLI's IPC and JSONL writers:
//! continuous, or with `--categorical` the retained area of each class.
//!
//! With `--partition`, one partition of a center scan is written as a partition file
//! (header, then IPC with `partial_state`) for `merge`, like ordinary partitioned scans.
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::MultiResolutionConfig;
use dggs_stream_core::columnar::ground_area::{
    categorical_ground_area_schema, ground_area_schema, GroundAreaBatchReader,
};
use dggs_stream_core::columnar::ipc::{write_ipc_stream, write_jsonl_stream};
use dggs_stream_core::columnar::CategoricalFormat;
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
use dggs_stream_core::raster::mosaic::MosaicReader;

use crate::partition::{scan_identity, write_partition_header, PartitionHeader};
use crate::stream::{
    check_partition_output, columns_without_partial_state, resolve_projection_indices,
    CliStreamOptions, StreamOutputFormat,
};
use crate::warn_transform_failures;

pub(super) fn stream<W: Write>(
    opts: &CliStreamOptions,
    paths: &[PathBuf],
    config: &MultiResolutionConfig,
    writer: &mut W,
) -> Result<usize> {
    let [path] = paths else {
        return Err(DggsStreamError::InvalidParameter(
            "--ground-area requires one raster".into(),
        ));
    };
    if opts.bands.is_some() || opts.histogram.is_some() {
        return Err(DggsStreamError::InvalidParameter(
            "--ground-area requires a single-band scan without a histogram".into(),
        ));
    }
    if opts.categorical && opts.categorical_format == CategoricalFormat::Long {
        return Err(DggsStreamError::InvalidParameter(
            "--ground-area needs the wide categorical format: its class areas are one \
             column per cell"
                .into(),
        ));
    }
    let mut config = config.clone();
    config.partition = opts.partition.clone();
    if config.partition.is_some() {
        check_partition_output(opts, &config)?;
    }
    let schema = if opts.categorical {
        categorical_ground_area_schema(config.grid, false)
    } else {
        ground_area_schema(config.grid, false)
    };
    // Only a partition scan appends `partial_state`; elsewhere asking for it is an error
    // rather than a silently dropped (or, if alone, everything-selecting) column.
    let partition_columns;
    let columns = if config.partition.is_some() {
        partition_columns = columns_without_partial_state(opts);
        &partition_columns
    } else {
        &opts.columns
    };
    let projection = resolve_projection_indices(&schema, columns)?
        .unwrap_or_else(|| (0..schema.fields.len()).collect());
    let mosaic = Arc::new(MosaicReader::from_single_reader(
        GeoTiffStreamReader::open(path)?,
        config.bbox,
        config.custom_crs.as_deref(),
    )?);
    let open = if opts.categorical {
        GroundAreaBatchReader::open_mosaic_categorical
    } else {
        GroundAreaBatchReader::open_mosaic
    };
    let mut reader = open(mosaic, &config, projection, opts.batch_size, opts.limit)?;
    if let Some(partition) = &config.partition {
        let header = PartitionHeader {
            partition: partition.clone(),
            scan: scan_identity(opts),
        };
        write_partition_header(writer, &header)?;
    }
    let count = match opts.output_format {
        StreamOutputFormat::Ipc => write_ipc_stream(writer, &reader.schema(), &mut reader),
        StreamOutputFormat::Jsonl => write_jsonl_stream(writer, &mut reader),
    };
    warn_transform_failures(reader.transform_failures());
    count
}
