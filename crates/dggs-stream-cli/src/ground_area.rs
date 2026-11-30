//! Stream the core's area-weighted records through the CLI's IPC and JSONL writers.
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::MultiResolutionConfig;
use dggs_stream_core::columnar::ground_area::{ground_area_schema, GroundAreaBatchReader};
use dggs_stream_core::columnar::ipc::{write_ipc_stream, write_jsonl_stream};
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
use dggs_stream_core::raster::mosaic::MosaicReader;

use crate::stream::{resolve_projection_indices, CliStreamOptions, StreamOutputFormat};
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
    if opts.bands.is_some()
        || opts.categorical
        || opts.histogram.is_some()
        || opts.partition.is_some()
    {
        return Err(DggsStreamError::InvalidParameter(
            "--ground-area requires an unpartitioned single-band continuous scan".into(),
        ));
    }
    let schema = ground_area_schema(config.grid, false);
    let projection = resolve_projection_indices(&schema, &opts.columns)?
        .unwrap_or_else(|| (0..schema.fields.len()).collect());
    let mosaic = Arc::new(MosaicReader::from_single_reader(
        GeoTiffStreamReader::open(path)?,
        config.bbox,
        config.custom_crs.as_deref(),
    )?);
    let mut reader = GroundAreaBatchReader::open_mosaic(
        mosaic,
        config,
        projection,
        opts.batch_size,
        opts.limit,
    )?;
    let count = match opts.output_format {
        StreamOutputFormat::Ipc => write_ipc_stream(writer, &reader.schema(), &mut reader),
        StreamOutputFormat::Jsonl => write_jsonl_stream(writer, &mut reader),
    };
    warn_transform_failures(reader.transform_failures());
    count
}
