//! `zarr`: aggregate Zarr v2/v3 climate & weather cubes (and Kerchunk v1 references)
//! onto DGGS cells as JSONL or binary Columnar IPC.

use std::collections::BTreeMap;
use std::io::Write;

use dggs_stream_core::columnar::ipc::{write_ipc_stream, write_jsonl_stream};
use dggs_stream_core::error::{DggsStreamError, Result};
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::kind::KindSpec;
use dggs_stream_core::resolution::ResolutionSpec;
use dggs_stream_core::scalar_ops::parse_bbox_str;
use dggs_stream_core::transfer::TransferMode;
use dggs_stream_core::zarr::{scan_zarr, TimeAgg, ZarrOpenOptions, ZarrScanConfig, ZarrTraversal};

use crate::StreamOutputFormat;

fn invalid(msg: impl Into<String>) -> DggsStreamError {
    DggsStreamError::InvalidParameter(msg.into())
}

/// Parsed `dggs-stream-cli zarr` options.
#[derive(Clone)]
pub struct CliZarrOptions {
    pub input: String,
    pub open: ZarrOpenOptions,
    pub config: ZarrScanConfig,
    pub format: StreamOutputFormat,
}

fn next_arg<'a>(args: &'a [String], i: &mut usize, flag: &str) -> Result<&'a str> {
    *i += 1;
    args.get(*i)
        .map(|s| s.as_str())
        .ok_or_else(|| invalid(format!("{flag} requires a value")))
}

/// Parse `dggs-stream-cli zarr <store_or_kerchunk.json> [options]`.
pub fn parse_args(args: &[String]) -> Result<(CliZarrOptions, Option<String>)> {
    if args.is_empty() {
        return Err(invalid(
            "zarr requires a Zarr directory, URL, or Kerchunk JSON path",
        ));
    }
    let mut input: Option<String> = None;
    let mut output: Option<String> = None;
    let mut open = ZarrOpenOptions::new();
    let mut config = ZarrScanConfig::default();
    let mut format = StreamOutputFormat::Jsonl;

    let mut transfer: Option<String> = None;
    let mut interpolation: Option<String> = None;
    let mut overlay_weighted: Option<bool> = None;
    let mut mass_preserve: Option<bool> = None;
    let mut res_raw: Option<String> = None;
    let mut sel: BTreeMap<String, usize> = BTreeMap::new();

    let mut i = 0;
    while i < args.len() {
        let arg = args[i].as_str();
        match arg {
            "-v" | "--variable" => open.variable = Some(next_arg(args, &mut i, arg)?.into()),
            "-r" | "--resolutions" => res_raw = Some(next_arg(args, &mut i, arg)?.into()),
            "--grid" => {
                let name = next_arg(args, &mut i, arg)?;
                config.raster.grid = GridKind::parse(name).ok_or_else(|| {
                    invalid(format!(
                        "Invalid --grid '{name}': expected {}",
                        GridKind::EXPECTED
                    ))
                })?;
            }
            "--kind" => {
                let k = next_arg(args, &mut i, arg)?;
                config.kind = KindSpec::parse(k)?;
            }
            "--transfer" => transfer = Some(next_arg(args, &mut i, arg)?.into()),
            "--interpolation" => interpolation = Some(next_arg(args, &mut i, arg)?.into()),
            "--overlay-weighted" => {
                let v = next_arg(args, &mut i, arg)?;
                overlay_weighted = Some(match v.trim().to_ascii_lowercase().as_str() {
                    "true" | "1" | "yes" => true,
                    "false" | "0" | "no" => false,
                    _ => {
                        return Err(invalid(format!(
                            "--overlay-weighted expected bool, got '{v}'"
                        )))
                    }
                });
            }
            "--mass-preserve" => mass_preserve = Some(true),
            "--ground-area" => config.ground_area = true,
            "--time-agg" => config.time_agg = TimeAgg::parse(next_arg(args, &mut i, arg)?)?,
            "--traversal" => config.traversal = ZarrTraversal::parse(next_arg(args, &mut i, arg)?)?,
            "--crs" => {
                let c = next_arg(args, &mut i, arg)?;
                open.crs = Some(c.into());
                config.raster.custom_crs = Some(c.into());
            }
            "--nodata" => {
                let s = next_arg(args, &mut i, arg)?;
                let v: f64 = s
                    .parse()
                    .map_err(|_| invalid(format!("--nodata expects a float, got '{s}'")))?;
                open.nodata = Some(v);
                config.raster.custom_nodata = Some(v);
            }
            "--raw-values" => open.scale_offset = false,
            "--bbox" => {
                let s = next_arg(args, &mut i, arg)?;
                config.raster.bbox = Some(
                    parse_bbox_str(s).ok_or_else(|| invalid(format!("Invalid --bbox '{s}'")))?,
                );
            }
            "--x-dim" => open.x_dim = Some(next_arg(args, &mut i, arg)?.into()),
            "--y-dim" => open.y_dim = Some(next_arg(args, &mut i, arg)?.into()),
            "--time-dim" => open.time_dim = Some(next_arg(args, &mut i, arg)?.into()),
            "--sel" => {
                let pair = next_arg(args, &mut i, arg)?;
                let (k, v) = pair
                    .split_once('=')
                    .ok_or_else(|| invalid("--sel expects DIM=INDEX"))?;
                let idx: usize = v
                    .trim()
                    .parse()
                    .map_err(|_| invalid(format!("--sel index must be integer, got '{v}'")))?;
                sel.insert(k.trim().to_string(), idx);
            }
            "--time-slice" => {
                let slice_str = next_arg(args, &mut i, arg)?;
                let (a, b) = slice_str
                    .split_once(':')
                    .or_else(|| slice_str.split_once(','))
                    .ok_or_else(|| invalid("--time-slice expects START:END"))?;
                let s: usize = a.trim().parse().map_err(|_| {
                    invalid(format!("--time-slice start must be integer, got '{a}'"))
                })?;
                let e: usize = b
                    .trim()
                    .parse()
                    .map_err(|_| invalid(format!("--time-slice end must be integer, got '{b}'")))?;
                config.time_range = Some((s, e));
            }
            "--format" => {
                let f = next_arg(args, &mut i, arg)?;
                format = match f.trim().to_ascii_lowercase().as_str() {
                    "ipc" => StreamOutputFormat::Ipc,
                    "jsonl" | "ndjson" => StreamOutputFormat::Jsonl,
                    _ => return Err(invalid(format!("--format expects ipc or jsonl, got '{f}'"))),
                };
            }
            "-o" | "--output" => output = Some(next_arg(args, &mut i, arg)?.into()),
            other if other.starts_with('-') => {
                return Err(invalid(format!("Unknown zarr option '{other}'")));
            }
            pos => {
                if input.is_none() {
                    input = Some(pos.to_string());
                } else {
                    return Err(invalid(format!("Unexpected positional argument '{pos}'")));
                }
            }
        }
        i += 1;
    }

    let input = input.ok_or_else(|| invalid("zarr requires an input path or URL"))?;
    open.sel = sel;
    config.res_spec = Some(match res_raw {
        Some(spec) => ResolutionSpec::parse(config.raster.grid, &spec)?,
        None => ResolutionSpec::AUTO,
    });
    config.raster.transfer = TransferMode::from_options(
        transfer.as_deref(),
        interpolation.as_deref(),
        overlay_weighted,
        mass_preserve,
    )?;

    Ok((
        CliZarrOptions {
            input,
            open,
            config,
            format,
        },
        output,
    ))
}

/// Stream a Zarr scan to `writer` in IPC or JSONL format, returning rows written.
pub fn run(opts: &CliZarrOptions, mut writer: &mut dyn Write) -> Result<usize> {
    let mut reader = scan_zarr(&opts.input, &opts.open, &opts.config)?;
    let schema = reader.schema();
    match opts.format {
        StreamOutputFormat::Ipc => write_ipc_stream(&mut writer, &schema, &mut reader),
        StreamOutputFormat::Jsonl => write_jsonl_stream(&mut writer, &mut reader),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::write::ZlibEncoder;
    use flate2::Compression;
    use std::fs;
    use tempfile::TempDir;

    #[test]
    fn cli_zarr_parses_options_and_streams_jsonl() {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        fs::write(root.join(".zgroup"), br#"{"zarr_format":2}"#).unwrap();
        for name in ["time", "lat", "lon", "t2m"] {
            fs::create_dir_all(root.join(name)).unwrap();
        }
        let w = |p: &str, vals: &[f64]| {
            let b: Vec<u8> = vals.iter().flat_map(|v| v.to_le_bytes()).collect();
            fs::write(root.join(p), b).unwrap();
        };
        fs::write(root.join("time/.zarray"), br#"{"zarr_format":2,"shape":[2],"chunks":[2],"dtype":"<f8","compressor":null,"fill_value":null,"filters":null,"order":"C"}"#).unwrap();
        fs::write(
            root.join("time/.zattrs"),
            br#"{"_ARRAY_DIMENSIONS":["time"],"units":"days since 2025-01-01"}"#,
        )
        .unwrap();
        w("time/0", &[0.0, 1.0]);
        fs::write(root.join("lat/.zarray"), br#"{"zarr_format":2,"shape":[3],"chunks":[3],"dtype":"<f8","compressor":null,"fill_value":null,"filters":null,"order":"C"}"#).unwrap();
        fs::write(
            root.join("lat/.zattrs"),
            br#"{"_ARRAY_DIMENSIONS":["lat"]}"#,
        )
        .unwrap();
        w("lat/0", &[50.0, 51.0, 52.0]);
        fs::write(root.join("lon/.zarray"), br#"{"zarr_format":2,"shape":[3],"chunks":[3],"dtype":"<f8","compressor":null,"fill_value":null,"filters":null,"order":"C"}"#).unwrap();
        fs::write(
            root.join("lon/.zattrs"),
            br#"{"_ARRAY_DIMENSIONS":["lon"]}"#,
        )
        .unwrap();
        w("lon/0", &[0.0, 1.0, 2.0]);
        fs::write(root.join("t2m/.zarray"), br#"{"zarr_format":2,"shape":[2,3,3],"chunks":[2,3,3],"dtype":"<f4","compressor":{"id":"zlib"},"fill_value":"NaN","filters":null,"order":"C"}"#).unwrap();
        fs::write(
            root.join("t2m/.zattrs"),
            br#"{"_ARRAY_DIMENSIONS":["time","lat","lon"]}"#,
        )
        .unwrap();
        let data: Vec<u8> = (0..18)
            .flat_map(|i| (280.0f32 + i as f32).to_le_bytes())
            .collect();
        let mut enc = ZlibEncoder::new(Vec::new(), Compression::fast());
        enc.write_all(&data).unwrap();
        fs::write(root.join("t2m/0.0.0"), enc.finish().unwrap()).unwrap();

        let args: Vec<String> = vec![
            root.to_str().unwrap().into(),
            "-v".into(),
            "t2m".into(),
            "-r".into(),
            "4".into(),
            "--time-agg".into(),
            "mean".into(),
            "--format".into(),
            "jsonl".into(),
        ];
        let (opts, out) = parse_args(&args).unwrap();
        assert!(out.is_none());
        let mut buf = Vec::new();
        let rows = run(&opts, &mut buf).unwrap();
        assert!(rows > 0);
        let text = String::from_utf8(buf).unwrap();
        let first: serde_json::Value = serde_json::from_str(text.lines().next().unwrap()).unwrap();
        assert_eq!(first["time_count"], 2);
    }
}
