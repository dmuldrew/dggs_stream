//! CLI subcommand argument parsing.
//!
//! This module owns strict parsing for stream/export, partition planning, merge, and
//! Parquet-to-PMTiles arguments, including auto-resolution and auto-transfer resolution.

use std::path::PathBuf;

use dggs_stream_core::aggregator::output_policy::{NodataPolicy, MAX_DECIMALS};
use dggs_stream_core::aggregator::sampling::SamplingPattern;
use dggs_stream_core::columnar::CategoricalFormat;
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::histogram::HistogramSpec;
use dggs_stream_core::raster::mosaic::{resolve_raster_sources, MosaicReader, OverlapRule};
use dggs_stream_core::resolution::ResolutionSpec;
use dggs_stream_core::run_profile::RunProfile;
use dggs_stream_core::scalar_ops::{parse_bbox_str, try_parse_resolutions_str_for};
use dggs_stream_core::transfer::TransferMode;
use parquet::basic::Compression;

use crate::merge::CliMergeOptions;
use crate::partition::read_partition_spec;
use crate::stream::{CliStreamOptions, StreamOutputFormat};

/// Arguments of the `parquet-to-pmtiles` subcommand.
#[derive(Debug, Clone, PartialEq)]
pub struct CliTranscodeArgs {
    pub input_path: String,
    pub output_path: String,
    pub cell_column: Option<String>,
    pub grid: Option<GridKind>,
}

/// Parse `parquet-to-pmtiles <input.parquet> -o <out.pmtiles> [--cell-column NAME] [--grid GRID]`. The
/// archive needs a seekable file, so `-o` is required and cannot be stdout.
pub fn parse_parquet_to_pmtiles_args(args: &[String]) -> Result<CliTranscodeArgs> {
    let mut input_path: Option<String> = None;
    let mut output_path: Option<String> = None;
    let mut cell_column: Option<String> = None;
    let mut grid: Option<GridKind> = None;
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        let flag = arg.as_str();
        let mut value = || {
            iter.next().cloned().ok_or_else(|| {
                DggsStreamError::InvalidParameter(format!("Missing value for {flag}"))
            })
        };
        match flag {
            "-i" | "--input" => input_path = Some(value()?),
            "-o" | "--output" => {
                let v = value()?;
                if v == "-" {
                    return Err(DggsStreamError::InvalidParameter(
                        "parquet-to-pmtiles cannot write to stdout: pass a file with -o".into(),
                    ));
                }
                output_path = Some(v);
            }
            "--cell-column" | "--h3-column" | "--h3-col" => cell_column = Some(value()?),
            "--grid" => {
                let v = value()?;
                grid = Some(GridKind::parse(&v).ok_or_else(|| {
                    DggsStreamError::InvalidParameter(format!(
                        "Invalid grid system '{v}': expected {}",
                        GridKind::EXPECTED
                    ))
                })?);
            }
            _ if flag.starts_with('-') && flag != "-" => {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "Unknown option '{flag}' for parquet-to-pmtiles"
                )));
            }
            _ if input_path.is_none() => input_path = Some(flag.to_string()),
            _ => {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "Unexpected argument '{flag}' (input path already set to '{}')",
                    input_path.unwrap_or_default()
                )));
            }
        }
    }
    let input_path = input_path.ok_or_else(|| {
        DggsStreamError::InvalidParameter("Missing required input Parquet path".into())
    })?;
    let output_path = output_path.ok_or_else(|| {
        DggsStreamError::InvalidParameter(
            "Missing -o / --output path for parquet-to-pmtiles".into(),
        )
    })?;
    Ok(CliTranscodeArgs {
        input_path,
        output_path,
        cell_column,
        grid,
    })
}

/// Parse CLI arguments into [`CliStreamOptions`] and an optional output file path (`None` = stdout).
///
/// Unknown flags, missing flag values, malformed numbers/lists and extra positional
/// arguments are rejected rather than silently falling back to defaults.
pub fn parse_stream_args(
    args: &[String],
    default_format: StreamOutputFormat,
) -> Result<(CliStreamOptions, Option<String>)> {
    parse_export_args(args, default_format, false)
}

/// Parse the Parquet subcommand, including its dataset layout option.
pub fn parse_parquet_args(args: &[String]) -> Result<(CliStreamOptions, Option<String>)> {
    parse_export_args(args, StreamOutputFormat::Ipc, true)
}

fn parse_export_args(
    args: &[String],
    default_format: StreamOutputFormat,
    parquet: bool,
) -> Result<(CliStreamOptions, Option<String>)> {
    let mut opts = CliStreamOptions {
        output_format: default_format,
        ..Default::default()
    };
    let mut output_file: Option<String> = None;
    let mut partition_spec: Option<String> = None;
    let mut partition_index: Option<usize> = None;
    let mut raw_resolutions: Option<(String, String)> = None;
    let (mut transfer, mut interpolation) = (None::<String>, None::<String>);
    let (mut overlay_weighted, mut mass_preserve) = (None::<bool>, None::<bool>);
    let mut histogram = [None::<String>, None, None];

    let invalid = |flag: &str, value: &str, expected: &str| {
        DggsStreamError::InvalidParameter(format!(
            "Invalid value '{value}' for {flag}: expected {expected}"
        ))
    };

    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        let flag = arg.as_str();
        let mut value = || {
            iter.next().map(String::as_str).ok_or_else(|| {
                DggsStreamError::InvalidParameter(format!("Missing value for {flag}"))
            })
        };
        match flag {
            "-i" | "--input" => opts.input_path = value()?.to_string(),
            "-o" | "--output" => {
                let v = value()?;
                output_file = (v != "-").then(|| v.to_string());
            }
            "--overview" => {
                opts.auto_overview = match value()? {
                    "native" => false,
                    "auto" => true,
                    other => return Err(invalid(flag, other, "native or auto")),
                };
            }
            "--grid" => {
                let v = value()?;
                opts.grid =
                    GridKind::parse(v).ok_or_else(|| invalid(flag, v, GridKind::EXPECTED))?;
            }
            "-r" | "--resolution" | "--resolutions" => {
                let v = value()?;
                raw_resolutions = Some((flag.to_string(), v.to_string()));
            }
            "-c" | "--categorical" => opts.categorical = true,
            "--format" => {
                let v = value()?;
                opts.categorical_format = if v.eq_ignore_ascii_case("long") {
                    CategoricalFormat::Long
                } else if v.eq_ignore_ascii_case("wide") {
                    CategoricalFormat::Wide
                } else {
                    return Err(invalid(flag, v, "'wide' or 'long'"));
                };
            }
            "--crs" | "--source-crs" => opts.source_crs = Some(value()?.to_string()),
            "--nodata" => {
                let v = value()?;
                opts.nodata = Some(v.parse().map_err(|_| invalid(flag, v, "a number"))?);
            }
            "--raw-values" => opts.apply_scale_offset = false,
            "--bbox" => {
                let v = value()?;
                opts.bbox = Some(
                    parse_bbox_str(v)
                        .ok_or_else(|| invalid(flag, v, "min_lon,min_lat,max_lon,max_lat"))?,
                );
            }
            "--columns" => {
                let v = value()?;
                let cols: Vec<String> = v
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
                if cols.is_empty() {
                    return Err(invalid(flag, v, "a comma-separated column list"));
                }
                opts.columns = Some(cols);
            }
            "--transfer" => transfer = Some(value()?.to_string()),
            "--interpolation" => interpolation = Some(value()?.to_string()),
            "--sampling" => opts.sampling = SamplingPattern::parse(value()?)?,
            "--overlay-weighted" => {
                let v = value()?;
                overlay_weighted = Some(match v.to_ascii_lowercase().as_str() {
                    "true" | "1" | "yes" => true,
                    "false" | "0" | "no" => false,
                    _ => return Err(invalid(flag, v, "true or false")),
                });
            }
            "--valid-coverage-threshold" => {
                let v = value()?;
                opts.valid_coverage_threshold = Some(
                    v.parse()
                        .map_err(|_| invalid(flag, v, "a fraction in [0, 1]"))?,
                );
            }
            "--mass-preserve" => mass_preserve = Some(true),
            "--histogram" => histogram[0] = Some(value()?.to_string()),
            "--histogram-weight" => histogram[1] = Some(value()?.to_string()),
            "--histogram-normalize" => histogram[2] = Some(value()?.to_string()),
            "--compression" if parquet => {
                let v = value()?;
                opts.compression = match v {
                    "snappy" => Compression::SNAPPY,
                    "zstd" => Compression::ZSTD(Default::default()),
                    "lz4" => Compression::LZ4_RAW,
                    "gzip" => Compression::GZIP(Default::default()),
                    "brotli" => Compression::BROTLI(Default::default()),
                    "none" => Compression::UNCOMPRESSED,
                    _ => return Err(invalid(flag, v, "snappy, zstd, lz4, gzip, brotli or none")),
                };
            }
            "--partition-by-parent-res" if parquet => {
                let v = value()?;
                opts.partition_by_parent_res = Some(
                    v.parse()
                        .map_err(|_| invalid(flag, v, "H3 resolution 0..=15"))?,
                );
            }
            "--ground-area" => opts.ground_area = true,
            "--bands" => opts.bands = Some(value()?.to_string()),
            "--profile" => opts.profile = Some(RunProfile::new()),
            "--decode-workers" => {
                let v = value()?;
                opts.decode_workers = Some(
                    v.parse()
                        .ok()
                        .filter(|&n: &usize| n >= 1)
                        .ok_or_else(|| invalid(flag, v, "a positive integer (>= 1)"))?,
                );
            }
            "--aggregation-workers" => {
                let v = value()?;
                opts.aggregation_workers = Some(
                    v.parse()
                        .ok()
                        .filter(|&n: &usize| n >= 1)
                        .ok_or_else(|| invalid(flag, v, "a positive integer (>= 1)"))?,
                );
            }
            "--nodata-policy" => {
                let v = value()?;
                opts.output.nodata = NodataPolicy::parse(v)
                    .ok_or_else(|| invalid(flag, v, NodataPolicy::EXPECTED))?;
            }
            "--emit-nodata-value" => {
                let v = value()?;
                opts.output.nodata_value = Some(
                    v.parse::<f64>()
                        .ok()
                        .filter(|x| x.is_finite())
                        .ok_or_else(|| invalid(flag, v, "a finite number"))?,
                );
            }
            "--decimals" => {
                let v = value()?;
                opts.output.decimals = Some(
                    v.parse::<u8>()
                        .ok()
                        .filter(|d| *d <= MAX_DECIMALS)
                        .ok_or_else(|| invalid(flag, v, "an integer between 0 and 15"))?,
                );
            }
            "--limit" => {
                let v = value()?;
                opts.limit = Some(
                    v.parse()
                        .map_err(|_| invalid(flag, v, "a non-negative integer"))?,
                );
            }
            "--partition" => partition_spec = Some(value()?.to_string()),
            "--partition-index" => {
                let v = value()?;
                partition_index = Some(
                    v.parse()
                        .map_err(|_| invalid(flag, v, "a non-negative integer"))?,
                );
            }
            _ if flag.starts_with('-') && flag != "-" => {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "Unknown option '{flag}'"
                )));
            }
            _ if opts.input_path.is_empty() => opts.input_path = flag.to_string(),
            _ => {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "Unexpected argument '{flag}' (input path already set to '{}')",
                    opts.input_path
                )));
            }
        }
    }

    let mut auto = None;
    if let Some((flag, v)) = raw_resolutions {
        let expected = format!(
            "'auto', 'auto-finer', 'auto-coarser', 'auto+N', 'auto-N' or {} resolutions between 0 and {}, e.g. 7,8",
            opts.grid.label(),
            opts.grid.max_resolution()
        );
        match ResolutionSpec::parse_auto(&v) {
            Some(spec) => auto = Some(spec.map_err(|_| invalid(&flag, &v, &expected))?),
            None => {
                opts.resolutions = try_parse_resolutions_str_for(opts.grid, &v)
                    .ok_or_else(|| invalid(&flag, &v, &expected))?
            }
        }
    }

    let explicit_auto = transfer
        .as_deref()
        .is_some_and(|t| t.trim().eq_ignore_ascii_case("auto"));
    opts.transfer = TransferMode::from_options(
        transfer.as_deref(),
        interpolation.as_deref(),
        overlay_weighted,
        mass_preserve,
    )?;
    opts.histogram = HistogramSpec::from_options(
        histogram[0].as_deref(),
        histogram[1].as_deref(),
        histogram[2].as_deref(),
    )?;
    if let Some(spec) = &opts.histogram {
        // A histogram is a categorical aggregation; area weights run `overlay`.
        opts.categorical = true;
        opts.transfer = spec.transfer_mode(opts.transfer)?;
    }
    if opts.output.nodata_value.is_some() && !opts.output.emits_nodata() {
        return Err(DggsStreamError::InvalidParameter(
            "--emit-nodata-value needs --nodata-policy emit".into(),
        ));
    }
    if opts.input_path.is_empty() {
        return Err(DggsStreamError::InvalidParameter(
            "Missing required input raster path".into(),
        ));
    }
    match (partition_spec, partition_index) {
        (Some(spec), index) => opts.partition = Some(read_partition_spec(&spec, index)?),
        (None, Some(_)) => {
            return Err(DggsStreamError::InvalidParameter(
                "--partition-index needs --partition @PLAN_FILE".into(),
            ))
        }
        (None, None) => {}
    }
    // `auto` resolution and transfer are measured on the raster, once path and CRS are known.
    if auto.is_some() || opts.transfer.is_auto() {
        let resolved_paths = if auto.is_some() {
            Some(resolve_raster_sources(&opts.input_path)?)
        } else {
            resolve_raster_sources(&opts.input_path).ok()
        };
        if let Some(spec) = auto {
            let paths = resolved_paths
                .as_deref()
                .expect("auto resolution already checked input paths");
            // The resolution is measured on every tile, as before `--transfer auto`:
            // a bbox must not move it to a coarser grid.
            let mosaic = MosaicReader::open(
                paths,
                None,
                opts.source_crs.as_deref(),
                OverlapRule::default(),
            )?;
            opts.resolutions = spec.resolve(opts.grid, &mosaic)?;
            eprintln!(
                "dggs-stream: -r {spec} selected {} resolution {}",
                opts.grid.label(),
                opts.resolutions[0]
            );
        }
        if opts.transfer.is_auto() {
            if let Some(paths) = resolved_paths.as_deref() {
                // The transfer mode is measured where the scan will read.
                let mosaic = MosaicReader::open(
                    paths,
                    opts.bbox,
                    opts.source_crs.as_deref(),
                    OverlapRule::default(),
                );
                let mut cfg = opts.scan_config();
                cfg.partition = opts.partition.clone();
                cfg.histogram = opts.histogram.clone();
                opts.transfer = match &mosaic {
                    Ok(mosaic) if opts.ground_area && opts.categorical => opts
                        .transfer
                        .resolve_for_ground_area_categorical(mosaic, &cfg),
                    Ok(mosaic) if opts.ground_area => {
                        opts.transfer.resolve_for_ground_area(mosaic, &cfg)
                    }
                    Ok(mosaic) if opts.bands.is_some() => {
                        opts.transfer.resolve_for_multiband(mosaic, &cfg)
                    }
                    Ok(mosaic) => opts
                        .transfer
                        .resolve_for_mosaic(mosaic, &cfg, opts.categorical),
                    // No tile meets the bbox (or the source cannot be opened): the scan
                    // reports its own error or returns no rows, so just pick the fallback.
                    Err(_) => TransferMode::AssignCenters,
                };
                if explicit_auto {
                    eprintln!(
                        "dggs-stream: --transfer auto selected {}",
                        opts.transfer.as_str()
                    );
                }
            }
        }
    }

    Ok((opts, output_file))
}

/// Arguments of the `plan` subcommand.
#[derive(Debug, Clone, PartialEq)]
pub struct CliPlanArgs {
    pub input_path: String,
    pub target_chunks: usize,
    pub source_crs: Option<String>,
    pub bbox: Option<[f64; 4]>,
    /// `None` = stdout.
    pub output: Option<String>,
}

/// Parse `plan <input> [--target-chunks N] [--crs CRS] [--bbox ...] [-o FILE]`.
pub fn parse_plan_args(args: &[String]) -> Result<CliPlanArgs> {
    let mut out = CliPlanArgs {
        input_path: String::new(),
        target_chunks: 256,
        source_crs: None,
        bbox: None,
        output: None,
    };
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        let flag = arg.as_str();
        let mut value = || {
            iter.next().map(String::as_str).ok_or_else(|| {
                DggsStreamError::InvalidParameter(format!("Missing value for {flag}"))
            })
        };
        let invalid = |v: &str, expected: &str| {
            DggsStreamError::InvalidParameter(format!(
                "Invalid value '{v}' for {flag}: expected {expected}"
            ))
        };
        match flag {
            "-i" | "--input" => out.input_path = value()?.to_string(),
            "-o" | "--output" => {
                let v = value()?;
                out.output = (v != "-").then(|| v.to_string());
            }
            "--target-chunks" => {
                let v = value()?;
                out.target_chunks = v
                    .parse()
                    .ok()
                    .filter(|&n: &usize| n > 0)
                    .ok_or_else(|| invalid(v, "a positive integer"))?;
            }
            "--crs" | "--source-crs" => out.source_crs = Some(value()?.to_string()),
            "--bbox" => {
                let v = value()?;
                out.bbox = Some(
                    parse_bbox_str(v)
                        .ok_or_else(|| invalid(v, "min_lon,min_lat,max_lon,max_lat"))?,
                );
            }
            _ if flag.starts_with('-') && flag != "-" => {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "Unknown option '{flag}' for plan"
                )));
            }
            _ if out.input_path.is_empty() => out.input_path = flag.to_string(),
            _ => {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "Unexpected argument '{flag}' (input path already set to '{}')",
                    out.input_path
                )));
            }
        }
    }
    if out.input_path.is_empty() {
        return Err(DggsStreamError::InvalidParameter(
            "Missing required input raster path".into(),
        ));
    }
    Ok(out)
}

/// Parse `merge <part>... [-c] [--jsonl] [-o FILE]` into options and an output path
/// (`None` = stdout).
pub fn parse_merge_args(args: &[String]) -> Result<(CliMergeOptions, Option<String>)> {
    let mut opts = CliMergeOptions {
        inputs: Vec::new(),
        categorical: false,
        output_format: StreamOutputFormat::Ipc,
        batch_size: 8192,
    };
    let mut output = None;
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "-o" | "--output" => {
                let v = iter.next().ok_or_else(|| {
                    DggsStreamError::InvalidParameter(format!("Missing value for {arg}"))
                })?;
                output = (v != "-").then(|| v.clone());
            }
            "-c" | "--categorical" => opts.categorical = true,
            "--jsonl" => opts.output_format = StreamOutputFormat::Jsonl,
            flag if flag.starts_with('-') => {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "Unknown option '{flag}' for merge"
                )));
            }
            path => opts.inputs.push(PathBuf::from(path)),
        }
    }
    if opts.inputs.is_empty() {
        return Err(DggsStreamError::InvalidParameter(
            "merge needs at least one partition file".into(),
        ));
    }
    Ok((opts, output))
}
