//! `swath`: stream satellite swath Parquet files (Sentinel-5P, MODIS, VIIRS) onto DGGS cells
//! with scanline-block eviction, pixel footprint polygons, quality masks, overlap rules,
//! and hourly/daily/monthly UTC composites.

use std::fs::File;
use std::io::Write;

use dggs_stream_core::aggregator::multi_horizon::QuantileTarget;
use dggs_stream_core::columnar::ipc::write_ipc_stream;
use dggs_stream_core::columnar::json::write_jsonl_batch;
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::points::PointKind;
use dggs_stream_core::raster::mosaic::OverlapRule;
use dggs_stream_core::scalar_ops::try_parse_resolutions_str_for;
use dggs_stream_core::swath::{
    CompositePeriod, FootprintMode, FootprintWeight, QualityFilter, SwathConfig, SwathPixel,
    SwathSpool, SwathStats,
};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::Field;

use crate::StreamOutputFormat;

fn invalid(msg: impl Into<String>) -> DggsStreamError {
    DggsStreamError::InvalidParameter(msg.into())
}

/// Parsed CLI options for `dggs-stream-cli swath`.
#[derive(Debug, Clone)]
pub struct Options {
    pub inputs: Vec<String>,
    pub detector_rows: Option<usize>,
    pub config: SwathConfig,
    pub format: StreamOutputFormat,
}

/// Summary returned by [`run`].
#[derive(Debug, Clone, Default)]
pub struct Summary {
    pub rows: usize,
    pub stats: SwathStats,
}

/// Parse arguments after `dggs-stream-cli swath`.
pub fn parse_args(args: &[String]) -> Result<(Options, Option<String>)> {
    let mut inputs = Vec::new();
    let mut output: Option<String> = None;
    let mut grid = GridKind::H3;
    let mut res_spec: Option<String> = None;
    let mut kind = PointKind::Continuous;
    let mut quantiles = Vec::new();
    let mut footprint = FootprintMode::Auto;
    let mut footprint_weight = FootprintWeight::Area;
    let mut overlap_rule = OverlapRule::Average;
    let mut quality = QualityFilter::default();
    let mut composite = CompositePeriod::None;
    let mut bbox = None;
    let mut min_count = None;
    let mut block_scanlines = 64usize;
    let mut budget_mb: Option<usize> = None;
    let mut columns = None;
    let mut detector_rows = None;
    let mut format = StreamOutputFormat::Jsonl;

    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        let mut value = || {
            iter.next()
                .ok_or_else(|| invalid(format!("missing value for {arg}")))
        };
        let parse_f64 = |flag: &str, s: &str| -> Result<f64> {
            s.parse::<f64>()
                .map_err(|_| invalid(format!("{flag} expects a number, got '{s}'")))
        };
        let parse_u64 = |flag: &str, s: &str| -> Result<u64> {
            if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
                u64::from_str_radix(hex, 16)
            } else {
                s.parse::<u64>()
            }
            .map_err(|_| invalid(format!("{flag} expects an integer/hex bitmask, got '{s}'")))
        };

        match arg.as_str() {
            "--grid" => {
                grid = GridKind::parse(value()?).ok_or_else(|| invalid(GridKind::EXPECTED))?
            }
            "-r" | "--resolutions" | "--resolution" => res_spec = Some(value()?.clone()),
            "--kind" => {
                kind = match value()?.to_ascii_lowercase().as_str() {
                    "continuous" => PointKind::Continuous,
                    "categorical" => PointKind::Categorical,
                    other => {
                        return Err(invalid(format!(
                            "--kind expects continuous or categorical, got '{other}'"
                        )))
                    }
                }
            }
            "--quantiles" => quantiles = QuantileTarget::parse_list(value()?)?,
            "--footprint" => {
                let s = value()?;
                footprint = FootprintMode::parse(s).ok_or_else(|| {
                    invalid(format!(
                        "--footprint expects auto, polygon, or center, got '{s}'"
                    ))
                })?;
            }
            "--footprint-weight" => {
                let s = value()?;
                footprint_weight = FootprintWeight::parse(s).ok_or_else(|| {
                    invalid(format!(
                        "--footprint-weight expects area or fraction, got '{s}'"
                    ))
                })?;
            }
            "--overlap-rule" => overlap_rule = OverlapRule::parse(value()?)?,
            "--qa-min" => quality.qa_min = Some(parse_f64(arg, value()?)?),
            "--qa-max" => quality.qa_max = Some(parse_f64(arg, value()?)?),
            "--qa-mask-zero" => quality.qa_mask_zero = Some(parse_u64(arg, value()?)?),
            "--qa-mask-one" => quality.qa_mask_one = Some(parse_u64(arg, value()?)?),
            "--nodata" => quality.nodata = Some(parse_f64(arg, value()?)?),
            "--composite" => composite = CompositePeriod::parse(value()?)?,
            "--bbox" => {
                let text = value()?;
                let parts: Vec<&str> = text.split(',').map(str::trim).collect();
                if parts.len() != 4 {
                    return Err(invalid("--bbox expects west,south,east,north"));
                }
                let vals: Vec<f64> = parts
                    .iter()
                    .map(|p| parse_f64("--bbox", p))
                    .collect::<Result<Vec<_>>>()?;
                bbox = Some([vals[0], vals[1], vals[2], vals[3]]);
            }
            "--min-count" => min_count = Some(parse_f64(arg, value()?)?),
            "--block-scanlines" => {
                let text = value()?;
                block_scanlines =
                    text.parse::<usize>()
                        .ok()
                        .filter(|&n| n > 0)
                        .ok_or_else(|| {
                            invalid(format!(
                                "--block-scanlines expects positive int, got '{text}'"
                            ))
                        })?;
            }
            "--detector-rows" => {
                let text = value()?;
                detector_rows = Some(text.parse::<usize>().ok().filter(|&n| n > 0).ok_or_else(
                    || {
                        invalid(format!(
                            "--detector-rows expects positive int, got '{text}'"
                        ))
                    },
                )?);
            }
            "--aggregation-budget-mb" | "--budget-mb" => {
                let text = value()?;
                budget_mb = Some(
                    text.parse::<usize>()
                        .ok()
                        .filter(|&n| n > 0)
                        .ok_or_else(|| {
                            invalid(format!("{arg} expects positive MB, got '{text}'"))
                        })?,
                );
            }
            "--columns" => {
                columns = Some(
                    value()?
                        .split(',')
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect(),
                );
            }
            "--format" => {
                format = match value()?.to_ascii_lowercase().as_str() {
                    "jsonl" | "ndjson" | "json" => StreamOutputFormat::Jsonl,
                    "ipc" => StreamOutputFormat::Ipc,
                    other => {
                        return Err(invalid(format!(
                            "--format expects jsonl or ipc, got '{other}'"
                        )))
                    }
                }
            }
            "-o" | "--output" => {
                let p = value()?;
                output = (p != "-").then(|| p.clone());
            }
            flag if flag.starts_with('-') => {
                return Err(invalid(format!("unknown swath option '{flag}'")));
            }
            positional => inputs.push(positional.to_string()),
        }
    }

    if inputs.is_empty() {
        return Err(invalid(
            "swath requires one or more Parquet swath input paths",
        ));
    }
    let spec = res_spec.ok_or_else(|| invalid("swath requires -r / --resolutions"))?;
    let resolutions = try_parse_resolutions_str_for(grid, &spec).ok_or_else(|| {
        invalid(format!(
            "invalid resolutions '{spec}' for {} (range 0..={})",
            grid.label(),
            grid.max_resolution()
        ))
    })?;

    let mut config = SwathConfig::new(grid, resolutions);
    config.kind = kind;
    config.quantiles = quantiles;
    config.footprint = footprint;
    config.footprint_weight = footprint_weight;
    config.overlap_rule = overlap_rule;
    config.quality = quality;
    config.composite = composite;
    config.bbox = bbox;
    config.min_count = min_count;
    config.block_scanlines = block_scanlines;
    config.aggregation_budget_bytes = budget_mb.and_then(|mb| mb.checked_mul(1024 * 1024));
    config.columns = columns;
    config.validate()?;

    Ok((
        Options {
            inputs,
            detector_rows,
            config,
            format,
        },
        output,
    ))
}

fn field_f64(f: &Field) -> Option<f64> {
    match f {
        Field::Double(v) => Some(*v),
        Field::Float(v) => Some(f64::from(*v)),
        Field::Int(v) => Some(f64::from(*v)),
        Field::Long(v) => Some(*v as f64),
        Field::UInt(v) => Some(f64::from(*v)),
        Field::ULong(v) => Some(*v as f64),
        Field::Byte(v) => Some(f64::from(*v)),
        Field::Short(v) => Some(f64::from(*v)),
        Field::UByte(v) => Some(f64::from(*v)),
        Field::UShort(v) => Some(f64::from(*v)),
        _ => None,
    }
}

fn field_i64(f: &Field) -> Option<i64> {
    match f {
        Field::Long(v) => Some(*v),
        Field::Int(v) => Some(i64::from(*v)),
        Field::Short(v) => Some(i64::from(*v)),
        Field::Byte(v) => Some(i64::from(*v)),
        Field::UInt(v) => Some(i64::from(*v)),
        Field::ULong(v) => i64::try_from(*v).ok(),
        Field::UByte(v) => Some(i64::from(*v)),
        Field::UShort(v) => Some(i64::from(*v)),
        Field::TimestampMillis(v) => Some(*v),
        Field::TimestampMicros(v) => Some(v.div_euclid(1_000)),
        Field::Double(v) if v.is_finite() => Some(v.round() as i64),
        _ => None,
    }
}

fn field_u64(f: &Field) -> Option<u64> {
    match f {
        Field::ULong(v) => Some(*v),
        Field::UInt(v) => Some(u64::from(*v)),
        Field::UShort(v) => Some(u64::from(*v)),
        Field::UByte(v) => Some(u64::from(*v)),
        Field::Long(v) if *v >= 0 => Some(*v as u64),
        Field::Int(v) if *v >= 0 => Some(*v as u64),
        Field::Short(v) if *v >= 0 => Some(*v as u64),
        Field::Byte(v) if *v >= 0 => Some(*v as u64),
        _ => None,
    }
}

/// Stage scanline blocks from Parquet swath tables (`scanline`, `pixel`, `lon`, `lat`, `value`, ...).
pub fn read_swath_parquet(
    paths: &[String],
    detector_rows: Option<usize>,
    config: SwathConfig,
) -> Result<dggs_stream_core::swath::SwathBatchReader> {
    let mut spool = SwathSpool::new(&config, detector_rows)?;
    for (file_idx, path) in paths.iter().enumerate() {
        let reader = SerializedFileReader::new(File::open(path)?)
            .map_err(|e| invalid(format!("cannot read Parquet swath '{path}': {e}")))?;
        let iter = reader
            .get_row_iter(None)
            .map_err(|e| invalid(format!("cannot iterate Parquet swath '{path}': {e}")))?;

        for row_res in iter {
            let row = row_res.map_err(|e| invalid(format!("bad Parquet row in '{path}': {e}")))?;
            let mut gid = None;
            let mut scanline: Option<usize> = None;
            let mut pixel: Option<usize> = None;
            let mut lon = f64::NAN;
            let mut lat = f64::NAN;
            let mut val = f64::NAN;
            let mut lons_c = [f64::NAN; 4];
            let mut lats_c = [f64::NAN; 4];
            let mut has_bounds = false;
            let mut qa = None;
            let mut qf = None;
            let mut time = None;
            let mut vz = None;

            let mut required = [false; 3];
            for (name, field) in row.get_column_iter() {
                match name.as_str() {
                    "lon" | "longitude" => required[0] = true,
                    "lat" | "latitude" => required[1] = true,
                    "value" | "val" => required[2] = true,
                    _ => {}
                }
                match name.as_str() {
                    "granule" | "granule_id" => {
                        gid = Some(
                            field_i64(field)
                                .and_then(|v| u32::try_from(v).ok())
                                .ok_or_else(|| invalid("invalid granule_id"))?,
                        );
                    }
                    "scanline" | "row" => {
                        scanline = field_i64(field).and_then(|v| usize::try_from(v).ok());
                    }
                    "pixel" | "col" => {
                        pixel = field_i64(field).and_then(|v| usize::try_from(v).ok());
                    }
                    "lon" | "longitude" => lon = field_f64(field).unwrap_or(f64::NAN),
                    "lat" | "latitude" => lat = field_f64(field).unwrap_or(f64::NAN),
                    "value" | "val" => val = field_f64(field).unwrap_or(f64::NAN),
                    "lon0" => {
                        has_bounds = true;
                        lons_c[0] = field_f64(field).unwrap_or(f64::NAN);
                    }
                    "lon1" => {
                        has_bounds = true;
                        lons_c[1] = field_f64(field).unwrap_or(f64::NAN);
                    }
                    "lon2" => {
                        has_bounds = true;
                        lons_c[2] = field_f64(field).unwrap_or(f64::NAN);
                    }
                    "lon3" => {
                        has_bounds = true;
                        lons_c[3] = field_f64(field).unwrap_or(f64::NAN);
                    }
                    "lat0" => {
                        has_bounds = true;
                        lats_c[0] = field_f64(field).unwrap_or(f64::NAN);
                    }
                    "lat1" => {
                        has_bounds = true;
                        lats_c[1] = field_f64(field).unwrap_or(f64::NAN);
                    }
                    "lat2" => {
                        has_bounds = true;
                        lats_c[2] = field_f64(field).unwrap_or(f64::NAN);
                    }
                    "lat3" => {
                        has_bounds = true;
                        lats_c[3] = field_f64(field).unwrap_or(f64::NAN);
                    }
                    "qa" | "qa_value" => qa = field_f64(field),
                    "qa_flags" => qf = field_u64(field),
                    "time" | "time_ms" => time = field_i64(field),
                    "view_zenith" => vz = field_f64(field),
                    _ => {}
                }
            }
            if !required.into_iter().all(|x| x) {
                return Err(invalid("swath requires lon, lat and value columns"));
            }
            let r = scanline.ok_or_else(|| {
                invalid(format!("Parquet swath '{path}' missing 'scanline' column"))
            })?;
            let c = pixel
                .ok_or_else(|| invalid(format!("Parquet swath '{path}' missing 'pixel' column")))?;
            spool.push_source(
                gid.unwrap_or(file_idx as u32),
                gid.is_none(),
                SwathPixel {
                    row: r,
                    col: c,
                    lon,
                    lat,
                    val,
                    lb: has_bounds.then_some(lons_c),
                    latb: has_bounds.then_some(lats_c),
                    qa,
                    qf,
                    time,
                    vz,
                },
            )?;
        }
    }
    spool.finish(config)
}

/// Run the `swath` CLI command and stream JSONL or Arrow IPC output to `writer`.
pub fn run(opts: &Options, writer: &mut dyn Write) -> Result<Summary> {
    let mut reader = read_swath_parquet(&opts.inputs, opts.detector_rows, opts.config.clone())?;
    let schema = reader.schema().clone();
    let rows = match opts.format {
        StreamOutputFormat::Jsonl => {
            let mut count = 0usize;
            while let Some(batch) = reader.next_batch()? {
                if batch.num_rows > 0 {
                    write_jsonl_batch(&mut *writer, &batch)?;
                    count += batch.num_rows;
                }
            }
            count
        }
        StreamOutputFormat::Ipc => {
            let mut iter = std::iter::from_fn(|| reader.next_batch().transpose());
            write_ipc_stream(&mut { writer }, &schema, &mut iter)?
        }
    };
    Ok(Summary {
        rows,
        stats: reader.stats(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    use std::sync::Arc;

    use dggs_stream_core::columnar::ipc::read_ipc_stream;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;
    use tempfile::NamedTempFile;

    #[test]
    fn field_u64_accepts_nonnegative_signed_flags() {
        assert_eq!(field_u64(&Field::Short(5)), Some(5));
        assert_eq!(field_u64(&Field::Byte(3)), Some(3));
        assert_eq!(field_u64(&Field::Short(-1)), None);
        assert_eq!(field_u64(&Field::Byte(-2)), None);
    }

    fn write_test_swath_parquet() -> NamedTempFile {
        let schema = Arc::new(
            parse_message_type(
                "message swath {
                    REQUIRED INT64 scanline;
                    REQUIRED INT64 pixel;
                    REQUIRED DOUBLE lon;
                    REQUIRED DOUBLE lat;
                    REQUIRED DOUBLE value;
                    REQUIRED DOUBLE qa;
                    REQUIRED INT64 time;
                }",
            )
            .unwrap(),
        );
        let file = NamedTempFile::new().unwrap();
        let mut writer = SerializedFileWriter::new(
            file.reopen().unwrap(),
            schema,
            Arc::new(WriterProperties::builder().build()),
        )
        .unwrap();

        let n = 16usize;
        let scanline: Vec<i64> = (0..8).flat_map(|r| [r, r]).collect();
        let pixel: Vec<i64> = (0..8).flat_map(|_| [0, 1]).collect();
        let lats: Vec<f64> = (0..8)
            .flat_map(|r| {
                let la = 65.0 + (r as f64) * 3.0;
                [la, la]
            })
            .collect();
        let lons: Vec<f64> = (0..8).flat_map(|_| [-10.0, -9.6]).collect();
        let values = vec![10.0; n];
        let qa: Vec<f64> = (0..n).map(|i| if i == 0 { 0.1 } else { 0.9 }).collect();
        let time = vec![1_700_000_000_000_i64; n];

        let mut rg = writer.next_row_group().unwrap();
        for col in 0..7 {
            let mut cw = rg.next_column().unwrap().unwrap();
            match col {
                0 => cw
                    .typed::<parquet::data_type::Int64Type>()
                    .write_batch(&scanline, None, None)
                    .unwrap(),
                1 => cw
                    .typed::<parquet::data_type::Int64Type>()
                    .write_batch(&pixel, None, None)
                    .unwrap(),
                2 => cw
                    .typed::<parquet::data_type::DoubleType>()
                    .write_batch(&lons, None, None)
                    .unwrap(),
                3 => cw
                    .typed::<parquet::data_type::DoubleType>()
                    .write_batch(&lats, None, None)
                    .unwrap(),
                4 => cw
                    .typed::<parquet::data_type::DoubleType>()
                    .write_batch(&values, None, None)
                    .unwrap(),
                5 => cw
                    .typed::<parquet::data_type::DoubleType>()
                    .write_batch(&qa, None, None)
                    .unwrap(),
                _ => cw
                    .typed::<parquet::data_type::Int64Type>()
                    .write_batch(&time, None, None)
                    .unwrap(),
            };
            cw.close().unwrap();
        }
        rg.close().unwrap();
        writer.close().unwrap();
        file
    }

    #[test]
    fn cli_swath_rejects_an_unknown_overlap_rule() {
        let args = |rule: &str| ["a.parquet", "-r", "4", "--overlap-rule", rule].map(String::from);
        assert_eq!(
            parse_args(&args("first")).unwrap().0.config.overlap_rule,
            OverlapRule::First
        );
        let error = parse_args(&args("avrage")).err().unwrap().to_string();
        assert!(error.contains("Invalid overlap_rule 'avrage'"), "{error}");
    }

    #[test]
    fn cli_swath_jsonl_and_daily_composite_ipc() {
        let tmp = write_test_swath_parquet();
        let path = tmp.path().to_str().unwrap().to_string();

        let (opts, _) = parse_args(&[
            path.clone(),
            "-r".into(),
            "4".into(),
            "--footprint".into(),
            "center".into(),
            "--qa-min".into(),
            "0.5".into(),
        ])
        .unwrap();
        let mut jsonl = Vec::new();
        let sum = run(&opts, &mut jsonl).unwrap();
        assert!(sum.rows > 0);
        assert_eq!(sum.stats.pixels_qa_filtered, 1);

        let (opts_ipc, _) = parse_args(&[
            path,
            "-r".into(),
            "4".into(),
            "--footprint".into(),
            "center".into(),
            "--composite".into(),
            "daily".into(),
            "--format".into(),
            "ipc".into(),
        ])
        .unwrap();
        let mut ipc = Vec::new();
        let _ = run(&opts_ipc, &mut ipc).unwrap();
        let (_, batches) = read_ipc_stream(&mut Cursor::new(ipc)).unwrap();
        assert!(!batches.is_empty());
        assert!(batches[0].column_by_name("time_bin_start").is_some());
    }
}
