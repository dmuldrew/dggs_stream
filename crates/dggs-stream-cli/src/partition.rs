//! Partition planning and partition-file header handling.
//!
//! This module owns scan partition metadata, plan serialization, partition-spec parsing,
//! and the compatibility header that lets merge validate a complete partition set.

use std::io::{Read, Write};

use dggs_stream_core::aggregator::multi_horizon::{plan_partitions, ScanPartition};
use dggs_stream_core::aggregator::output_policy::{NodataPolicy, OutputPolicy};
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::raster::mosaic::{resolve_raster_sources, MosaicReader, OverlapRule};

use crate::stream::CliStreamOptions;

/// Magic prefix of a partition file: the header below, then an `RH3IPC01` stream.
const PARTITION_MAGIC: &[u8; 8] = b"RH3PART1";

/// What a partition file was scanned from, so `merge` can check that its inputs are the
/// complete set of partitions of one scan.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct PartitionHeader {
    pub(crate) partition: ScanPartition,
    /// The scan's input and the options that change its values (columns are checked
    /// through the stream schema).
    pub(crate) scan: serde_json::Value,
}

pub(crate) fn scan_identity(opts: &CliStreamOptions) -> serde_json::Value {
    let mut scan = serde_json::json!({
        "input": opts.input_path,
        "grid": opts.grid.as_str(),
        "resolutions": opts.resolutions,
        "categorical": opts.categorical,
        "crs": opts.source_crs,
        "nodata": opts.nodata,
        "apply_scale_offset": opts.apply_scale_offset,
        "bbox": opts.bbox,
        "nodata_policy": opts.output.nodata.as_str(),
        "emit_nodata_value": opts.output.nodata_value,
        "decimals": opts.output.decimals,
    });
    // Recorded only when set, so ordinary partitions match headers written before the
    // field existed and a mixed-version partition set still validates.
    if opts.ground_area {
        scan["ground_area"] = serde_json::Value::Bool(true);
    }
    scan
}

/// The output policy a partition file's header records (the default for files written
/// before it was recorded).
pub(crate) fn header_output_policy(scan: &serde_json::Value) -> OutputPolicy {
    OutputPolicy {
        nodata: scan
            .get("nodata_policy")
            .and_then(|v| v.as_str())
            .and_then(NodataPolicy::parse)
            .unwrap_or_default(),
        nodata_value: scan.get("emit_nodata_value").and_then(|v| v.as_f64()),
        decimals: scan
            .get("decimals")
            .and_then(|v| v.as_u64())
            .and_then(|d| u8::try_from(d).ok()),
    }
}

pub(crate) fn write_partition_header<W: Write>(
    writer: &mut W,
    header: &PartitionHeader,
) -> Result<()> {
    let json =
        serde_json::to_vec(header).map_err(|e| DggsStreamError::StreamFailed(e.to_string()))?;
    writer.write_all(PARTITION_MAGIC)?;
    writer.write_all(&(json.len() as u32).to_le_bytes())?;
    writer.write_all(&json)?;
    Ok(())
}

/// Largest header accepted, guarding against reading a huge length from a corrupt file.
const MAX_PARTITION_HEADER: usize = 64 << 20;

pub(crate) fn read_partition_header<R: Read>(reader: &mut R) -> Result<PartitionHeader> {
    let mut magic = [0u8; 8];
    reader.read_exact(&mut magic)?;
    if &magic != PARTITION_MAGIC {
        return Err(DggsStreamError::InvalidParameter(
            "not a partition file (missing RH3PART1 header)".into(),
        ));
    }
    let mut len = [0u8; 4];
    reader.read_exact(&mut len)?;
    let len = u32::from_le_bytes(len) as usize;
    if len > MAX_PARTITION_HEADER {
        return Err(DggsStreamError::InvalidParameter(format!(
            "partition header of {len} bytes is too large"
        )));
    }
    let mut json = vec![0u8; len];
    reader.read_exact(&mut json)?;
    serde_json::from_slice(&json)
        .map_err(|e| DggsStreamError::InvalidParameter(format!("invalid partition header: {e}")))
}

/// Split a raster or mosaic scan into partitions of about `target_chunks` TIFF tiles or
/// strips each, reading only metadata. `source_crs` and `bbox` must be the ones the
/// partitions will be scanned with (a scan with another layout refuses the partition).
pub fn plan_raster_partitions(
    input_path: &str,
    target_chunks: usize,
    source_crs: Option<&str>,
    bbox: Option<[f64; 4]>,
) -> Result<Vec<ScanPartition>> {
    if target_chunks == 0 {
        return Err(DggsStreamError::InvalidParameter(
            "--target-chunks must be at least 1".into(),
        ));
    }
    let paths = resolve_raster_sources(input_path)?;
    // Open the mosaic exactly as the scans do, so the fingerprints match.
    let mosaic = MosaicReader::open(&paths, bbox, source_crs, OverlapRule::Cutline)?;
    plan_partitions(&mosaic, target_chunks)
}

/// Write a plan as JSON Lines, one partition spec per line (line `k` is partition `k`).
pub fn write_plan<W: Write>(plan: &[ScanPartition], writer: &mut W) -> Result<()> {
    for partition in plan {
        writeln!(writer, "{}", partition.to_json())?;
    }
    writer.flush()?;
    Ok(())
}

/// Read a partition spec: a JSON object, or `@FILE` holding one spec or a plan written by
/// [`write_plan`], from which `index` picks a line (required when it has several).
pub fn read_partition_spec(spec: &str, index: Option<usize>) -> Result<ScanPartition> {
    let Some(path) = spec.strip_prefix('@') else {
        if index.is_some() {
            return Err(DggsStreamError::InvalidParameter(
                "--partition-index needs --partition @PLAN_FILE".into(),
            ));
        }
        return ScanPartition::from_json(spec);
    };
    let text = std::fs::read_to_string(path).map_err(|e| {
        DggsStreamError::InvalidParameter(format!("cannot read partition file '{path}': {e}"))
    })?;
    let lines: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
    let line = match (index, lines.as_slice()) {
        (None, [only]) => *only,
        (None, _) => {
            return Err(DggsStreamError::InvalidParameter(format!(
                "'{path}' holds {} partition specs: pick one with --partition-index",
                lines.len()
            )))
        }
        (Some(i), _) => *lines.get(i).ok_or_else(|| {
            DggsStreamError::InvalidParameter(format!(
                "--partition-index {i} is out of range: '{path}' holds {} partition specs",
                lines.len()
            ))
        })?,
    };
    ScanPartition::from_json(line)
}
