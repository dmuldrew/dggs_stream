//! `copc`: stream COPC 1.0, LAZ, and LAS point clouds onto DGGS cells (`--info`,
//! continuous/categorical attributes, or single-pass LiDAR canopy height).

use std::io::Write;

use dggs_stream_core::aggregator::multi_horizon::QuantileTarget;
use dggs_stream_core::columnar::ipc::write_ipc_stream;
use dggs_stream_core::columnar::json::write_jsonl_batch;
use dggs_stream_core::copc::{
    inspect_copc, scan_copc, CanopyConfig, CopcAttribute, CopcPointFilter, CopcScanConfig,
    CopcScanMode, CopcScanStats, ReturnFilter,
};
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::points::PointKind;
use dggs_stream_core::scalar_ops::try_parse_resolutions_str_for;

use crate::StreamOutputFormat;

fn invalid(message: impl Into<String>) -> DggsStreamError {
    DggsStreamError::InvalidParameter(message.into())
}

/// Parsed `dggs-stream-cli copc` options.
#[derive(Debug, Clone)]
pub struct Options {
    pub input: String,
    pub info_only: bool,
    pub crs: Option<String>,
    pub grid: GridKind,
    pub resolutions: Vec<u8>,
    pub mode: CopcScanMode,
    pub kind: PointKind,
    pub quantiles: Vec<QuantileTarget>,
    pub min_count: Option<f64>,
    pub partial: bool,
    pub filter: CopcPointFilter,
    pub bbox: Option<[f64; 4]>,
    pub max_depth: Option<i32>,
    pub target_spacing: Option<f64>,
    pub budget_mb: Option<usize>,
    pub columns: Option<Vec<String>>,
    pub format: StreamOutputFormat,
}

/// Summary returned by [`run`].
#[derive(Debug, Clone, Default)]
pub struct Summary {
    pub rows: usize,
    pub stats: CopcScanStats,
}

fn parse_u8_list(flag: &str, text: &str) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    for tok in text.split([',', ' ']) {
        let trimmed = tok.trim();
        if trimmed.is_empty() {
            continue;
        }
        let val = trimmed.parse::<u8>().map_err(|_| {
            invalid(format!(
                "{flag} expects integers in 0..=255, got '{trimmed}'"
            ))
        })?;
        if !out.contains(&val) {
            out.push(val);
        }
    }
    if out.is_empty() {
        return Err(invalid(format!("{flag} expects at least one class code")));
    }
    Ok(out)
}

fn parse_bbox(text: &str) -> Result<[f64; 4]> {
    let parts: Vec<&str> = text.split(',').map(str::trim).collect();
    if parts.len() != 4 {
        return Err(invalid(format!(
            "--bbox expects west,south,east,north; got '{text}'"
        )));
    }
    let vals: Vec<f64> = parts
        .iter()
        .map(|p| {
            p.parse::<f64>()
                .map_err(|_| invalid(format!("invalid --bbox coordinate '{p}'")))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok([vals[0], vals[1], vals[2], vals[3]])
}

/// Parse arguments after `dggs-stream-cli copc`.
pub fn parse_args(args: &[String]) -> Result<(Options, Option<String>)> {
    let mut input: Option<String> = None;
    let mut output: Option<String> = None;
    let mut info_only = false;
    let mut grid = GridKind::H3;
    let mut res_spec: Option<String> = None;
    let mut mode_name = String::from("z");
    let mut kind: Option<PointKind> = None;
    let mut quantiles = Vec::new();
    let mut canopy_quantile: Option<f64> = None;
    let mut ground_classes: Option<Vec<u8>> = None;
    let mut canopy_classes: Option<Vec<u8>> = None;
    let mut filter = CopcPointFilter::default();
    let mut crs: Option<String> = None;
    let mut bbox: Option<[f64; 4]> = None;
    let mut max_depth: Option<i32> = None;
    let mut target_spacing: Option<f64> = None;
    let mut min_count: Option<f64> = None;
    let mut partial = false;
    let mut budget_mb: Option<usize> = None;
    let mut columns: Option<Vec<String>> = None;
    let mut format = StreamOutputFormat::Jsonl;

    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        let mut value = || {
            iter.next()
                .ok_or_else(|| invalid(format!("missing value for {arg}")))
        };
        match arg.as_str() {
            "--info" => info_only = true,
            "--grid" => {
                grid = GridKind::parse(value()?).ok_or_else(|| invalid(GridKind::EXPECTED))?
            }
            "-r" | "--resolutions" | "--resolution" => res_spec = Some(value()?.clone()),
            "--mode" => mode_name = value()?.to_ascii_lowercase(),
            "--kind" => {
                kind = Some(match value()?.to_ascii_lowercase().as_str() {
                    "continuous" => PointKind::Continuous,
                    "categorical" => PointKind::Categorical,
                    other => {
                        return Err(invalid(format!(
                            "--kind expects continuous or categorical, got '{other}'"
                        )))
                    }
                })
            }
            "--quantiles" => quantiles = QuantileTarget::parse_list(value()?)?,
            "--canopy-quantile" => {
                let text = value()?;
                let q = text.parse::<f64>().map_err(|_| {
                    invalid(format!("--canopy-quantile expects a float, got '{text}'"))
                })?;
                canopy_quantile = Some(q);
            }
            "--classes" => filter.classes = Some(parse_u8_list(arg, value()?)?),
            "--exclude-classes" => filter.exclude_classes = parse_u8_list(arg, value()?)?,
            "--ground-classes" => ground_classes = Some(parse_u8_list(arg, value()?)?),
            "--canopy-classes" => canopy_classes = Some(parse_u8_list(arg, value()?)?),
            "--returns" => {
                let text = value()?;
                filter.returns = ReturnFilter::parse(text).ok_or_else(|| {
                    invalid(format!(
                        "--returns expects all, first, last, only, or multi, got '{text}'"
                    ))
                })?;
            }
            "--include-withheld" => filter.exclude_withheld = false,
            "--exclude-synthetic" => filter.exclude_synthetic = true,
            "--exclude-overlap" => filter.exclude_overlap = true,
            "--min-z" => {
                let text = value()?;
                filter.min_z = Some(
                    text.parse::<f64>()
                        .map_err(|_| invalid(format!("--min-z expects a number, got '{text}'")))?,
                );
            }
            "--max-z" => {
                let text = value()?;
                filter.max_z = Some(
                    text.parse::<f64>()
                        .map_err(|_| invalid(format!("--max-z expects a number, got '{text}'")))?,
                );
            }
            "--crs" => crs = Some(value()?.clone()),
            "--bbox" => bbox = Some(parse_bbox(value()?)?),
            "--max-depth" => {
                let text = value()?;
                max_depth = Some(text.parse::<i32>().map_err(|_| {
                    invalid(format!("--max-depth expects an integer, got '{text}'"))
                })?);
            }
            "--target-spacing" => {
                let text = value()?;
                target_spacing = Some(text.parse::<f64>().map_err(|_| {
                    invalid(format!("--target-spacing expects a float, got '{text}'"))
                })?);
            }
            "--min-count" => {
                let text = value()?;
                min_count =
                    Some(text.parse::<f64>().map_err(|_| {
                        invalid(format!("--min-count expects a number, got '{text}'"))
                    })?);
            }
            "--partial" => partial = true,
            "--aggregation-budget-mb" | "--budget-mb" => {
                let text = value()?;
                budget_mb = Some(text.parse::<usize>().ok().filter(|&mb| mb > 0).ok_or_else(
                    || {
                        invalid(format!(
                            "{arg} expects a positive integer megabytes, got '{text}'"
                        ))
                    },
                )?);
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
                let path = value()?;
                output = (path != "-").then(|| path.clone());
            }
            flag if flag.starts_with('-') => {
                return Err(invalid(format!("unknown copc option '{flag}'")));
            }
            positional => {
                if input.is_some() {
                    return Err(invalid(format!("unexpected argument '{positional}'")));
                }
                input = Some(positional.to_string());
            }
        }
    }

    let input = input.ok_or_else(|| invalid("copc requires an input path or URL"))?;
    let (resolutions, mode, effective_kind) = if info_only {
        (Vec::new(), CopcScanMode::default(), PointKind::Continuous)
    } else {
        let spec = res_spec
            .ok_or_else(|| invalid("copc requires -r / --resolutions (unless --info is passed)"))?;
        let resolutions = try_parse_resolutions_str_for(grid, &spec).ok_or_else(|| {
            invalid(format!(
                "invalid resolutions '{spec}' for {} (range 0..={})",
                grid.label(),
                grid.max_resolution()
            ))
        })?;
        let (mode, effective_kind) = if matches!(mode_name.as_str(), "canopy" | "canopy_height") {
            let mut ccfg = CanopyConfig::default();
            if let Some(gc) = ground_classes {
                ccfg.ground_classes = gc;
            }
            ccfg.canopy_classes = canopy_classes;
            ccfg.canopy_quantile = canopy_quantile;
            (
                CopcScanMode::CanopyHeight(ccfg),
                kind.unwrap_or(PointKind::Continuous),
            )
        } else {
            if ground_classes.is_some() || canopy_classes.is_some() || canopy_quantile.is_some() {
                return Err(invalid(
                    "--ground-classes, --canopy-classes and --canopy-quantile require --mode canopy",
                ));
            }
            let attr = CopcAttribute::parse(&mode_name).ok_or_else(|| {
                invalid(format!(
                    "--mode expects z, intensity, classification, return-number, number-of-returns, \
                     density, or canopy; got '{mode_name}'"
                ))
            })?;
            let k = kind.unwrap_or(if attr == CopcAttribute::Classification {
                PointKind::Categorical
            } else {
                PointKind::Continuous
            });
            (CopcScanMode::Attribute(attr), k)
        };
        (resolutions, mode, effective_kind)
    };

    Ok((
        Options {
            input,
            info_only,
            crs,
            grid,
            resolutions,
            mode,
            kind: effective_kind,
            quantiles,
            min_count,
            partial,
            filter,
            bbox,
            max_depth,
            target_spacing,
            budget_mb,
            columns,
            format,
        },
        output,
    ))
}

/// Execute a parsed `copc` CLI command, writing JSONL, IPC, or `--info` JSON to `writer`.
pub fn run(opts: &Options, writer: &mut dyn Write) -> Result<Summary> {
    if opts.info_only {
        let info = inspect_copc(&opts.input, opts.crs.as_deref(), None)?;
        serde_json::to_writer(&mut *writer, &info)
            .map_err(|e| invalid(format!("cannot serialize COPC info: {e}")))?;
        writer.write_all(b"\n")?;
        return Ok(Summary {
            rows: 1,
            stats: CopcScanStats::default(),
        });
    }

    let mut cfg = CopcScanConfig::new(opts.grid, opts.resolutions.clone());
    cfg.mode = opts.mode.clone();
    cfg.kind = opts.kind;
    cfg.quantiles = opts.quantiles.clone();
    cfg.min_count = opts.min_count;
    cfg.partial = opts.partial;
    cfg.filter = opts.filter.clone();
    cfg.crs = opts.crs.clone();
    cfg.bbox = opts.bbox;
    cfg.max_depth = opts.max_depth;
    cfg.target_spacing = opts.target_spacing;
    cfg.aggregation_budget_bytes = opts
        .budget_mb
        .map(|mb| {
            mb.checked_mul(1024 * 1024)
                .ok_or_else(|| invalid("aggregation budget exceeds addressable memory"))
        })
        .transpose()?;
    cfg.columns = opts.columns.clone();

    let mut reader = scan_copc(&opts.input, cfg, None)?;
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
            let mut batch_iter = std::iter::from_fn(|| reader.next_batch().transpose());
            write_ipc_stream(&mut { writer }, &schema, &mut batch_iter)?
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

    use dggs_stream_core::columnar::ipc::read_ipc_stream;
    use laz::las::Point6;
    use laz::record::{LayeredPointRecordCompressor, RecordCompressor};
    use laz::{LazItemRecordBuilder, LazVlr, LazVlrBuilder};
    use tempfile::NamedTempFile;

    const WKT: &str = concat!(
        "PROJCS[\"WGS 84 / UTM zone 10N\",",
        "GEOGCS[\"WGS 84\",DATUM[\"WGS_1984\",SPHEROID[\"WGS 84\",6378137,298.257223563]],",
        "PRIMEM[\"Greenwich\",0],UNIT[\"degree\",0.0174532925199433]],",
        "PROJECTION[\"Transverse_Mercator\"],",
        "PARAMETER[\"latitude_of_origin\",0],PARAMETER[\"central_meridian\",-123],",
        "PARAMETER[\"scale_factor\",0.9996],PARAMETER[\"false_easting\",500000],PARAMETER[\"false_northing\",0],",
        "UNIT[\"metre\",1],AUTHORITY[\"EPSG\",\"32610\"]]"
    );

    fn write_sample_copc() -> NamedTempFile {
        let scale = [0.001_f64, 0.001, 0.001];
        let offset = [500_000.0_f64, 4_200_000.0, 0.0];
        let pts = [
            (505_000.0_f64, 4_250_000.0_f64, 100.0_f64, 2_u8, 1_u8, 2_u8),
            (505_002.0, 4_250_002.0, 118.0, 1, 2, 5),
            (505_002.0, 4_250_002.0, 100.5, 2, 2, 2),
        ];

        let items = LazItemRecordBuilder::default_version_of::<Point6>(0);
        let laz_vlr = LazVlrBuilder::new(items).build();
        let mut laz_payload = Vec::new();
        laz_vlr.write_to(&mut laz_payload).unwrap();

        let make_vlr = |uid: &str, id: u16, data: &[u8]| {
            let mut v = vec![0u8; 54 + data.len()];
            let u = uid.as_bytes();
            v[2..2 + u.len().min(16)].copy_from_slice(&u[..u.len().min(16)]);
            v[18..20].copy_from_slice(&id.to_le_bytes());
            v[20..22].copy_from_slice(&(data.len() as u16).to_le_bytes());
            v[54..].copy_from_slice(data);
            v
        };

        let mut wkt_bytes = WKT.as_bytes().to_vec();
        wkt_bytes.push(0);
        let vlr0 = make_vlr("copc", 1, &[0u8; 160]);
        let vlr1 = make_vlr(LazVlr::USER_ID, LazVlr::RECORD_ID, &laz_payload);
        let vlr2 = make_vlr("LASF_Projection", 2112, &wkt_bytes);

        let header_size = 375usize;
        let off_pts = header_size + vlr0.len() + vlr1.len() + vlr2.len();
        let mut buf = vec![0u8; off_pts];
        buf[0..4].copy_from_slice(b"LASF");
        buf[24] = 1;
        buf[25] = 4;
        buf[94..96].copy_from_slice(&(header_size as u16).to_le_bytes());
        buf[96..100].copy_from_slice(&(off_pts as u32).to_le_bytes());
        buf[100..104].copy_from_slice(&3u32.to_le_bytes());
        buf[104] = 6 | 0x80;
        buf[105..107].copy_from_slice(&30u16.to_le_bytes());
        for (i, s) in scale.iter().enumerate() {
            buf[131 + i * 8..139 + i * 8].copy_from_slice(&s.to_le_bytes());
        }
        for (i, o) in offset.iter().enumerate() {
            buf[155 + i * 8..163 + i * 8].copy_from_slice(&o.to_le_bytes());
        }
        buf[179..187].copy_from_slice(&505_002.0_f64.to_le_bytes());
        buf[187..195].copy_from_slice(&505_000.0_f64.to_le_bytes());
        buf[195..203].copy_from_slice(&4_250_002.0_f64.to_le_bytes());
        buf[203..211].copy_from_slice(&4_250_000.0_f64.to_le_bytes());
        buf[211..219].copy_from_slice(&118.0_f64.to_le_bytes());
        buf[219..227].copy_from_slice(&100.0_f64.to_le_bytes());
        buf[247..255].copy_from_slice(&(pts.len() as u64).to_le_bytes());
        buf[header_size..header_size + vlr0.len()].copy_from_slice(&vlr0);
        buf[header_size + vlr0.len()..header_size + vlr0.len() + vlr1.len()].copy_from_slice(&vlr1);
        buf[header_size + vlr0.len() + vlr1.len()..off_pts].copy_from_slice(&vlr2);

        let mut comp = LayeredPointRecordCompressor::new(Vec::new());
        comp.set_fields_from(laz_vlr.items()).unwrap();
        for &(x, y, z, ret, nret, class) in &pts {
            let mut rec = [0u8; 30];
            rec[0..4].copy_from_slice(&(((x - offset[0]) / scale[0]).round() as i32).to_le_bytes());
            rec[4..8].copy_from_slice(&(((y - offset[1]) / scale[1]).round() as i32).to_le_bytes());
            rec[8..12]
                .copy_from_slice(&(((z - offset[2]) / scale[2]).round() as i32).to_le_bytes());
            rec[12..14].copy_from_slice(&200_u16.to_le_bytes());
            rec[14] = (ret & 0x0F) | ((nret & 0x0F) << 4);
            rec[16] = class;
            comp.compress_next(&rec).unwrap();
        }
        comp.done().unwrap();
        let chunk = comp.into_inner();
        let chunk_off = buf.len() as u64;
        buf.extend_from_slice(&chunk);

        let hier_off = buf.len() as u64;
        let mut entry = [0u8; 32];
        entry[16..24].copy_from_slice(&chunk_off.to_le_bytes());
        entry[24..28].copy_from_slice(&(chunk.len() as i32).to_le_bytes());
        entry[28..32].copy_from_slice(&(pts.len() as i32).to_le_bytes());
        buf.extend_from_slice(&entry);

        let ci = header_size + 54;
        buf[ci..ci + 8].copy_from_slice(&505_001.0_f64.to_le_bytes());
        buf[ci + 8..ci + 16].copy_from_slice(&4_250_001.0_f64.to_le_bytes());
        buf[ci + 16..ci + 24].copy_from_slice(&109.0_f64.to_le_bytes());
        buf[ci + 24..ci + 32].copy_from_slice(&1_000.0_f64.to_le_bytes());
        buf[ci + 32..ci + 40].copy_from_slice(&10.0_f64.to_le_bytes());
        buf[ci + 40..ci + 48].copy_from_slice(&hier_off.to_le_bytes());
        buf[ci + 48..ci + 56].copy_from_slice(&32_u64.to_le_bytes());

        let mut tmp = NamedTempFile::new().unwrap();
        tmp.write_all(&buf).unwrap();
        tmp.flush().unwrap();
        tmp
    }

    #[test]
    fn reject_ignored_or_invalid_scan_options() {
        for (flag, value) in [
            ("--ground-classes", "2"),
            ("--canopy-classes", "5"),
            ("--canopy-quantile", "0.95"),
        ] {
            let err = parse_args(&[
                "file.laz".into(),
                "-r".into(),
                "7".into(),
                flag.into(),
                value.into(),
            ])
            .unwrap_err();
            assert!(err.to_string().contains("--mode canopy"));
        }
        let tmp = write_sample_copc();
        let (mut opts, _) =
            parse_args(&[tmp.path().display().to_string(), "-r".into(), "7".into()]).unwrap();
        opts.budget_mb = Some(usize::MAX);
        assert!(run(&opts, &mut Vec::new())
            .unwrap_err()
            .to_string()
            .contains("budget"));
        opts.budget_mb = None;
        for bounds in [
            (Some(f64::NAN), None),
            (Some(10.), Some(5.)),
            (None, Some(f64::INFINITY)),
        ] {
            (opts.filter.min_z, opts.filter.max_z) = bounds;
            assert!(run(&opts, &mut Vec::new())
                .unwrap_err()
                .to_string()
                .contains("min_z"));
        }
    }

    #[test]
    fn cli_copc_info_jsonl_and_ipc_canopy() {
        let tmp = write_sample_copc();
        let path = tmp.path().to_str().unwrap().to_string();

        // --info
        let (opts, _) = parse_args(&[path.clone(), "--info".into()]).unwrap();
        let mut out = Vec::new();
        run(&opts, &mut out).unwrap();
        let info: serde_json::Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(info["is_copc"], true);
        assert_eq!(info["epsg"], 32610);

        // --mode z JSONL
        let (opts, _) = parse_args(&[path.clone(), "-r".into(), "7".into()]).unwrap();
        let mut jsonl = Vec::new();
        let s = run(&opts, &mut jsonl).unwrap();
        assert_eq!(s.rows, 1);
        let row: serde_json::Value = serde_json::from_slice(&jsonl).unwrap();
        assert_eq!(row["count"], 3.0);

        // --mode canopy --format ipc
        let (opts, _) = parse_args(&[
            path,
            "-r".into(),
            "7".into(),
            "--mode".into(),
            "canopy".into(),
            "--format".into(),
            "ipc".into(),
        ])
        .unwrap();
        let mut ipc = Vec::new();
        let cs = run(&opts, &mut ipc).unwrap();
        assert_eq!(cs.rows, 1);
        let (_, batches) = read_ipc_stream(&mut Cursor::new(ipc)).unwrap();
        assert_eq!(batches.len(), 1);
        assert!(batches[0].column_by_name("canopy_height").is_some());
    }
}
