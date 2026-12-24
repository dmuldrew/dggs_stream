//! Unit and integration-style tests for CLI streaming, export, partition, merge, and parsing.

use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use dggs_stream_core::aggregator::multi_horizon::MultiResolutionConfig;
use dggs_stream_core::columnar::ColumnArray;
use dggs_stream_core::error::Result;
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::raster::mosaic::{MosaicReader, OverlapRule};
use dggs_stream_core::transfer::TransferMode;
use dggs_stream_test_support::{write_test_tif, write_test_tif_at};

use super::*;
use dggs_stream_core::columnar::ipc::read_ipc_stream;
use std::fs::File;
use tempfile::NamedTempFile;
use tiff::encoder::colortype::Gray32Float;
use tiff::encoder::TiffEncoder;

#[test]
fn parquet_export_honors_remote_factory_and_overlap_rule() {
    use dggs_stream_core::io::http_range::{
        ProbeResult, RemoteHttpSource, RemoteSourceFactory, RemoteTransport,
    };
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::record::RowAccessor;

    struct Bytes(Vec<u8>);
    impl RemoteTransport for Bytes {
        fn probe(&self, _: usize) -> Result<ProbeResult> {
            Ok(ProbeResult::Complete {
                data: self.0.clone(),
                total_size: self.0.len() as u64,
            })
        }
        fn fetch_range(&self, start: u64, end: u64, _: Option<u64>) -> Result<Vec<u8>> {
            Ok(self.0[start as usize..=end as usize].to_vec())
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let first = write_test_tif(16, 16, 10.0);
    let second = write_test_tif(16, 16, 20.0);
    let first_bytes = std::fs::read(first.path()).unwrap();
    let second_bytes = std::fs::read(second.path()).unwrap();
    let first_url = "https://fixture.invalid/first.tif";
    let second_url = "https://fixture.invalid/second.tif";
    let factory = RemoteSourceFactory::new(move |path| {
        let bytes = match path {
            p if p == first_url => &first_bytes,
            p if p == second_url => &second_bytes,
            other => panic!("unexpected fixture URL {other}"),
        };
        Ok(Arc::new(RemoteHttpSource::from_transport(
            path.to_owned(),
            Box::new(Bytes(bytes.clone())),
        )?))
    });
    let sources = format!("{first_url},{second_url}");
    let out = dir.path().join("mosaic.parquet");
    for (rule, expected_sum) in [(OverlapRule::First, 2560.0), (OverlapRule::Average, 7680.0)] {
        let mut cfg = MultiResolutionConfig::single(7);
        cfg.custom_crs = Some("EPSG:4326".into());
        cfg.remote_source_factory = Some(factory.clone());
        cfg.overlap_rule = rule;
        export_raster_to_parquet_with_config(&sources, &out, false, false, cfg).unwrap();
        let reader = SerializedFileReader::new(File::open(&out).unwrap()).unwrap();
        let schema = reader.metadata().file_metadata().schema_descr();
        let sum_col = schema
            .columns()
            .iter()
            .position(|c| c.name() == "sum")
            .unwrap();
        let sum: f64 = reader
            .get_row_iter(None)
            .unwrap()
            .map(|row| row.unwrap().get_double(sum_col).unwrap())
            .sum();
        assert_eq!(sum, expected_sum, "{rule:?}");
    }
}

#[test]
fn configured_exports_increment_the_callers_transform_failure_counter() {
    let tif = write_test_tif_at(10, 20, 3.0, 0.0, 95.0, 1.0);
    let input = tif.path().to_str().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let failures = Arc::new(std::sync::atomic::AtomicU64::new(7));
    let mut cfg = MultiResolutionConfig::single(3).with_transfer(TransferMode::AssignCenters);
    cfg.custom_crs = Some("EPSG:4326".into());
    cfg.transform_failure_counter = Some(Arc::clone(&failures));
    export_raster_to_parquet_with_options(
        input,
        &dir.path().join("out.parquet"),
        false,
        RasterExportOptions::new(cfg.clone(), false),
    )
    .unwrap();
    assert_eq!(failures.load(Ordering::Relaxed), 57);
    export_raster_to_pmtiles_with_options(
        input,
        &dir.path().join("out.pmtiles"),
        RasterExportOptions::new(cfg, false),
    )
    .unwrap();
    assert_eq!(failures.load(Ordering::Relaxed), 107);
}

#[test]
fn bands_a_vrt_leaves_out_are_refused() {
    let input = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../dggs-stream-core/tests/fixtures/multiband-rgb.tif"
    );
    let dir = tempfile::tempdir().unwrap();
    let vrt = dir.path().join("one.vrt");
    let xml = format!(
        r#"<VRTDataset><VRTRasterBand band="1"><NoDataValue>255</NoDataValue><SimpleSource><SourceFilename>{input}</SourceFilename><SourceBand>1</SourceBand></SimpleSource></VRTRasterBand></VRTDataset>"#
    );
    std::fs::write(&vrt, xml).unwrap();
    let vrt = vrt.to_str().unwrap();
    for (bands, readable) in [("1", true), ("2", false), ("all", false)] {
        let args = [vrt, "-r", "12", "--bands", bands].map(str::to_owned);
        let (opts, _) = parse_stream_args(&args, StreamOutputFormat::Jsonl).unwrap();
        let streamed = stream_raster_to_writer(&opts, &mut Vec::new());
        let exported = export_parquet(&opts, &dir.path().join("out.parquet"));
        for result in [streamed, exported] {
            match result {
                Ok(_) => assert!(readable, "{bands}"),
                Err(e) => assert!(!readable && e.to_string().contains("no band 2"), "{e}"),
            }
        }
    }
}

#[test]
fn wide_bands_preserve_projection_order_and_independent_nodata() {
    let input = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../dggs-stream-core/tests/fixtures/multiband-rgb.tif"
    );
    let args = [
        input,
        "-r",
        "12",
        "--bands",
        "3,1",
        "--transfer",
        "assign_centers",
        "--columns",
        "band_1_mean,band_3_mean,band_1_count",
    ]
    .map(str::to_owned);
    let (opts, _) = parse_stream_args(&args, StreamOutputFormat::Ipc).unwrap();
    let mut bytes = Vec::new();
    assert_eq!(stream_raster_to_writer(&opts, &mut bytes).unwrap(), 2);
    let (schema, _) = read_ipc_stream(&mut bytes.as_slice()).unwrap();
    assert_eq!(schema.fields[0].name, "band_1_mean");
    assert!(schema.fields[0].nullable);
    let mut json = Vec::new();
    let mut opts = opts;
    opts.output_format = StreamOutputFormat::Jsonl;
    stream_raster_to_writer(&opts, &mut json).unwrap();
    let mut rows: Vec<serde_json::Value> = std::str::from_utf8(&json)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    rows.sort_by_key(|v| v["band_3_mean"].as_f64().unwrap() as u8);
    assert_eq!(rows[0]["band_1_mean"], 2.0);
    assert_eq!(rows[1]["band_3_mean"], 12.0);
    assert!(rows[1]["band_1_mean"].is_null());
    assert_eq!(rows[1]["band_1_count"], 0.0);
}

#[test]
fn test_cli_ipc_and_jsonl_streaming_with_projection() {
    let tif = write_test_tif(16, 16, 42.0);
    let args = vec![
        tif.path().to_string_lossy().to_string(),
        "--resolution".to_string(),
        "8".to_string(),
        "--crs".to_string(),
        "EPSG:4326".to_string(),
        "--columns".to_string(),
        "h3_index,h3_hex,mean,count".to_string(),
    ];
    let (opts, out_file) = parse_stream_args(&args, StreamOutputFormat::Ipc).unwrap();
    assert!(out_file.is_none());

    let mut ipc_buf = Vec::new();
    let rows = stream_raster_to_writer(&opts, &mut ipc_buf).unwrap();
    assert!(rows > 0);

    let mut cursor = std::io::Cursor::new(ipc_buf);
    let (schema, batches) = read_ipc_stream(&mut cursor).unwrap();
    assert_eq!(schema.fields.len(), 4);
    assert_eq!(schema.fields[0].name, "h3_index");
    assert_eq!(schema.fields[1].name, "h3_hex");
    assert_eq!(schema.fields[2].name, "mean");
    assert_eq!(schema.fields[3].name, "count");
    let total_decoded: usize = batches.iter().map(|b| b.num_rows).sum();
    assert_eq!(total_decoded, rows);

    // Also test JSONL mode (for ClickHouse executable table functions)
    let mut jsonl_opts = opts;
    jsonl_opts.output_format = StreamOutputFormat::Jsonl;
    jsonl_opts.limit = Some(2);
    let mut jsonl_buf = Vec::new();
    let jrows = stream_raster_to_writer(&jsonl_opts, &mut jsonl_buf).unwrap();
    assert!(jrows <= 2 && jrows > 0);
    let text = String::from_utf8(jsonl_buf).unwrap();
    assert_eq!(text.lines().count(), jrows);
    assert!(text.contains("\"mean\":42.0"));
}

#[test]
fn test_cli_rejects_invalid_arguments() {
    let parse = |extra: &[&str]| {
        let mut args = vec!["in.tif".to_string()];
        args.extend(extra.iter().map(|s| s.to_string()));
        parse_stream_args(&args, StreamOutputFormat::Ipc)
    };

    let (opts, out) =
        parse(&["-r", "7,8", "--bbox", "1,2,3,4", "--limit", "5", "-o", "x"]).unwrap();
    assert_eq!(opts.resolutions, vec![7, 8]);
    assert_eq!(opts.bbox, Some([1.0, 2.0, 3.0, 4.0]));
    assert_eq!(opts.limit, Some(5));
    assert_eq!(out.as_deref(), Some("x"));
    assert!(opts.apply_scale_offset);
    assert!(!parse(&["--raw-values"]).unwrap().0.apply_scale_offset);

    for bad in [
        &["--bbox", "10,20,30"][..],
        &["-r", "16"],
        &["--grid", "a5", "-r", "31"],
        &["--grid", "healpix", "-r", "30"],
        &["--grid", "s9"],
        &["-r", "8,abc"],
        &["--nodata", "abc"],
        &["--limit", "-1"],
        &["--format", "tall"],
        &["--limt", "10"],
        &["--bbox"],
        &["second.tif"],
    ] {
        assert!(parse(bad).is_err(), "{bad:?} should be rejected");
    }
    assert_eq!(
        parse(&["-r", "20", "--grid", "a5"]).unwrap().0.resolutions,
        vec![20]
    );
    assert!(parse_stream_args(&[], StreamOutputFormat::Ipc).is_err());
}

#[test]
fn transcode_args_accept_explicit_grid_and_cell_column() {
    let args = parse_parquet_to_pmtiles_args(&[
        "in.parquet".to_string(),
        "-o".to_string(),
        "out.pmtiles".to_string(),
        "--cell-column".to_string(),
        "cell".to_string(),
        "--grid".to_string(),
        "s2".to_string(),
    ])
    .unwrap();
    assert_eq!(args.cell_column.as_deref(), Some("cell"));
    assert_eq!(args.grid, Some(GridKind::S2));
    assert!(parse_parquet_to_pmtiles_args(&[
        "in.parquet".to_string(),
        "-o".to_string(),
        "out.pmtiles".to_string(),
        "--grid".to_string(),
        "s9".to_string(),
    ])
    .is_err());
}

#[test]
fn test_cli_a5_ipc_and_jsonl_streaming() {
    let tif = write_test_tif(16, 16, 42.0);
    let args = vec![
        tif.path().to_string_lossy().to_string(),
        "--grid".to_string(),
        "a5".to_string(),
        "--resolution".to_string(),
        "10".to_string(),
        "--crs".to_string(),
        "EPSG:4326".to_string(),
        "--columns".to_string(),
        "a5_index,a5_hex,mean,count".to_string(),
    ];
    let (opts, _) = parse_stream_args(&args, StreamOutputFormat::Ipc).unwrap();
    assert_eq!(opts.grid, GridKind::A5);

    let mut ipc_buf = Vec::new();
    let rows = stream_raster_to_writer(&opts, &mut ipc_buf).unwrap();
    assert!(rows > 0);

    let mut cursor = std::io::Cursor::new(ipc_buf);
    let (schema, batches) = read_ipc_stream(&mut cursor).unwrap();
    assert_eq!(schema.fields[0].name, "a5_index");
    assert_eq!(schema.fields[1].name, "a5_hex");
    assert_eq!(schema.fields[2].name, "mean");
    assert_eq!(schema.fields[3].name, "count");
    let total_decoded: usize = batches.iter().map(|b| b.num_rows).sum();
    assert_eq!(total_decoded, rows);
    let (json_opts, _) = parse_stream_args(&args, StreamOutputFormat::Jsonl).unwrap();
    let mut json = Vec::new();
    assert_eq!(
        stream_raster_to_writer(&json_opts, &mut json).unwrap(),
        rows
    );
    let decoded: Vec<serde_json::Value> = String::from_utf8(json)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(decoded.len(), rows);
    assert!(decoded
        .iter()
        .all(|row| row["mean"] == 42.0 && row["a5_index"].is_u64() && row["a5_hex"].is_string()));
}

#[test]
fn test_cli_s2_and_healpix_streaming_and_partition_merge() {
    let tif = write_test_tif(16, 16, 42.0);
    for grid in [GridKind::S2, GridKind::Healpix] {
        let name = grid.as_str();
        let args = |extra: &[&str]| -> Vec<String> {
            [
                tif.path().to_str().unwrap(),
                "--grid",
                name,
                "--resolution",
                "10",
                "--crs",
                "EPSG:4326",
            ]
            .iter()
            .chain(extra)
            .map(|s| s.to_string())
            .collect()
        };
        let columns = format!("{name}_index,{name}_hex,resolution,mean,count");
        let (opts, _) =
            parse_stream_args(&args(&["--columns", &columns]), StreamOutputFormat::Jsonl).unwrap();
        assert_eq!(opts.grid, grid);
        let mut json = Vec::new();
        let rows = stream_raster_to_writer(&opts, &mut json).unwrap();
        assert!(rows > 0);
        let whole: Vec<serde_json::Value> = String::from_utf8(json)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        for row in &whole {
            let cell = row[format!("{name}_index")].as_u64().unwrap();
            assert_eq!(grid.resolution(cell), Some(10));
            assert_eq!(row["mean"], 42.0);
            assert!(row[format!("{name}_hex")].is_string());
        }

        // The same scan split in two partitions and merged gives the same cells.
        let plan = plan_raster_partitions(tif.path().to_str().unwrap(), 1, Some("EPSG:4326"), None)
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut parts = Vec::new();
        for (i, partition) in plan.iter().enumerate() {
            let spec = partition.to_json();
            let (opts, _) = parse_stream_args(
                &args(&["--columns", &columns, "--partition", &spec]),
                StreamOutputFormat::Ipc,
            )
            .unwrap();
            let path = dir.path().join(format!("part{i}.dggs"));
            let mut file = File::create(&path).unwrap();
            stream_raster_to_writer(&opts, &mut file).unwrap();
            parts.push(path.to_string_lossy().to_string());
        }
        let (merge, _) = parse_merge_args(&parts).unwrap();
        let mut merged = Vec::new();
        merge_partition_files(&merge, &mut merged).unwrap();
        let (schema, batches) = read_ipc_stream(&mut std::io::Cursor::new(merged)).unwrap();
        assert_eq!(schema.fields[0].name, format!("{name}_index"));
        let total: usize = batches.iter().map(|b| b.num_rows).sum();
        assert_eq!(total, whole.len(), "{grid}");
    }
}

#[test]
fn test_cli_partition_merge_keeps_the_output_policy() {
    // Strips of 4 rows, so the plan has several partitions.
    let tif = NamedTempFile::new().unwrap();
    {
        let mut encoder = TiffEncoder::new(File::create(tif.path()).unwrap()).unwrap();
        let mut img = encoder.new_image::<Gray32Float>(32, 32).unwrap();
        img.rows_per_strip(4).unwrap();
        img.encoder()
            .write_tag(tiff::tags::Tag::Unknown(33550), &[0.001f64, 0.001, 0.0][..])
            .unwrap();
        img.encoder()
            .write_tag(
                tiff::tags::Tag::Unknown(33922),
                &[0.0f64, 0.0, 0.0, -122.45, 37.80, 0.0][..],
            )
            .unwrap();
        img.write_data(&[1.23456f32; 32 * 32]).unwrap();
    }
    let input = tif.path().to_str().unwrap();
    let plan = plan_raster_partitions(input, 1, Some("EPSG:4326"), None).unwrap();
    assert!(plan.len() > 1);
    let dir = tempfile::tempdir().unwrap();
    let write_parts = |extra: &[&str], tag: &str| -> Vec<String> {
        let mut parts = Vec::new();
        for (i, partition) in plan.iter().enumerate() {
            let spec = partition.to_json();
            let mut args: Vec<String> = [
                input,
                "--crs",
                "EPSG:4326",
                "-r",
                "9",
                "--columns",
                "h3_index,resolution,mean",
                "--partition",
                &spec,
            ]
            .iter()
            .chain(extra)
            .map(|s| s.to_string())
            .collect();
            args.dedup();
            let (opts, _) = parse_stream_args(&args, StreamOutputFormat::Ipc).unwrap();
            let path = dir.path().join(format!("{tag}{i}.dggs"));
            let mut file = File::create(&path).unwrap();
            stream_raster_to_writer(&opts, &mut file).unwrap();
            parts.push(path.to_string_lossy().to_string());
        }
        parts
    };
    let rounded = write_parts(&["--decimals", "2"], "rounded");
    let (merge, _) = parse_merge_args(&rounded).unwrap();
    let mut out = Vec::new();
    merge_partition_files(&merge, &mut out).unwrap();
    let (_, batches) = read_ipc_stream(&mut std::io::Cursor::new(out)).unwrap();
    let mut means = Vec::new();
    for batch in &batches {
        let ColumnArray::Float64 { values, .. } = &batch.columns[2] else {
            panic!("mean is Float64");
        };
        means.extend_from_slice(values);
    }
    assert!(means.len() > 1);
    assert!(means.iter().all(|&m| m == 1.23), "{means:?}");

    // Partitions of scans with other output settings do not merge together.
    let plain = write_parts(&[], "plain");
    let mixed = vec![rounded[0].clone(), plain[1].clone()];
    let (merge, _) = parse_merge_args(&mixed).unwrap();
    assert!(merge_partition_files(&merge, &mut Vec::new()).is_err());
}

#[test]
fn test_cli_nodata_policy_and_decimals() {
    let tif = write_test_tif(24, 24, 1.23456);
    let input = tif.path().to_str().unwrap();
    let run = |extra: &[&str]| -> Result<Vec<serde_json::Value>> {
        // Fine enough for several cells on every grid; a later `-r` wins.
        let mut args: Vec<String> = [input, "--crs", "EPSG:4326"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        args.extend(extra.iter().map(|s| s.to_string()));
        let (opts, _) = parse_stream_args(&args, StreamOutputFormat::Jsonl)?;
        let mut out = Vec::new();
        stream_raster_to_writer(&opts, &mut out)?;
        Ok(String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect())
    };
    for grid in GridKind::ALL {
        let res = if grid == GridKind::H3 { "9" } else { "14" };
        let g = ["--grid", grid.as_str(), "-r", res];
        let plain = run(&g).unwrap();
        assert!(plain.len() > 1);
        assert!(plain[0]["mean"].as_f64().unwrap() != 1.23);

        // Rounded statistics; counts untouched.
        let rounded = run(&[g[0], g[1], g[2], g[3], "--decimals", "2"]).unwrap();
        assert_eq!(rounded.len(), plain.len());
        for row in &rounded {
            assert_eq!(row["mean"], 1.23, "{grid}");
            assert_eq!(row["min"], 1.23);
            assert!(row["count"].as_f64().unwrap() > 0.0);
        }

        // Every pixel is NoData: `omit` has no rows, `emit` has them all, empty.
        let nodata = ["--grid", grid.as_str(), "-r", res, "--nodata", "1.23456"];
        assert!(run(&nodata).unwrap().is_empty(), "{grid}");
        let mut emit = nodata.to_vec();
        emit.extend(["--nodata-policy", "emit"]);
        let rows = run(&emit).unwrap();
        assert_eq!(rows.len(), plain.len(), "{grid}");
        for row in &rows {
            assert_eq!(row["count"], 0.0);
            assert!(row["mean"].is_null() && row["min"].is_null() && row["max"].is_null());
        }
        emit.extend(["--emit-nodata-value", "-9999"]);
        for row in run(&emit).unwrap() {
            assert_eq!(
                (&row["mean"], &row["max"]),
                (&serde_json::json!(-9999.0), &serde_json::json!(-9999.0))
            );
        }
    }
    for bad in [
        &["--nodata-policy", "drop"][..],
        &["--decimals", "16"],
        &["--decimals", "-1"],
        &["--emit-nodata-value", "nan"],
        &["--emit-nodata-value", "0"],
    ] {
        assert!(run(bad).is_err(), "{bad:?}");
    }
}

#[test]
fn test_cli_histograms() {
    // 24 x 24 pixels, all 2.5.
    let tif = write_test_tif(24, 24, 2.5);
    let input = tif.path().to_str().unwrap();
    let run = |extra: &[&str]| -> Result<Vec<serde_json::Value>> {
        let mut args: Vec<String> = [input, "--crs", "EPSG:4326"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        args.extend(extra.iter().map(|s| s.to_string()));
        let (opts, _) = parse_stream_args(&args, StreamOutputFormat::Jsonl)?;
        assert!(opts.categorical);
        let mut out = Vec::new();
        stream_raster_to_writer(&opts, &mut out)?;
        Ok(String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect())
    };
    // The weight of bin `bin` over all cells, and that of the other bins.
    let totals = |rows: &[serde_json::Value], bin: usize| -> (f64, f64) {
        let mut totals = (0.0, 0.0);
        for row in rows {
            let bins = row["histogram"].as_array().unwrap();
            assert_eq!(bins.len(), 4);
            for (i, entry) in bins.iter().enumerate() {
                assert_eq!(entry[0].as_f64().unwrap(), i as f64);
                assert_eq!(entry[1].as_f64().unwrap(), i as f64 + 1.0);
                let weight = entry[2].as_f64().unwrap();
                if i == bin {
                    totals.0 += weight;
                } else {
                    totals.1 += weight;
                }
            }
        }
        totals
    };
    for grid in GridKind::ALL {
        let base = [
            "--grid",
            grid.as_str(),
            "-r",
            "auto-1",
            "--histogram",
            "4:0:4",
        ];
        let with = |extra: &[&str]| run(&[&base[..], extra].concat()).unwrap();
        // 2.5 is in bin 2 of [0, 1, 2, 3, 4].
        let counts = with(&[]);
        assert_eq!(totals(&counts, 2), (576.0, 0.0), "{grid}");
        let area = with(&["--histogram-weight", "area"]);
        assert!(area.len() >= counts.len(), "{grid}");
        let (in_bin, outside) = totals(&area, 2);
        assert!(
            (in_bin / 576.0 - 1.0).abs() < 1e-6 && outside == 0.0,
            "{grid}"
        );
        let fractions = with(&["--histogram-normalize", "fraction"]);
        assert_eq!(
            totals(&fractions, 2),
            (fractions.len() as f64, 0.0),
            "{grid}"
        );

        // By value: 2.5 rounds to class 3 (ties away from zero).
        let values = run(&[
            "--grid",
            grid.as_str(),
            "-r",
            "auto-1",
            "--histogram",
            "values",
        ])
        .unwrap();
        let total: f64 = values
            .iter()
            .map(|row| {
                let object = row["histogram"].as_object().unwrap();
                assert_eq!(object.len(), 1);
                object["3"].as_f64().unwrap()
            })
            .sum();
        assert_eq!(total, 576.0, "{grid}");
    }
    for bad in [
        &["--histogram", "0:0:1"][..],
        &["--histogram", "values", "--histogram-normalize", "density"],
        &["--histogram-weight", "mass"],
        &["--histogram-weight", "area", "--transfer", "interpolate"],
    ] {
        assert!(run(bad).is_err(), "{bad:?}");
    }
}

#[test]
fn ground_area_outputs_match_the_core_on_every_grid() {
    use dggs_stream_core::aggregator::multi_horizon::area_continuous::scan_ground_area;
    use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;

    let input = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../dggs-stream-core/tests/fixtures/internal-mask.tif");
    for grid in [GridKind::H3, GridKind::A5, GridKind::S2, GridKind::Healpix] {
        let args = [
            input.to_str().unwrap(),
            "--ground-area",
            "--transfer",
            "assign_centers",
            "--grid",
            grid.label(),
            "-r",
            "8",
        ]
        .map(str::to_owned);
        let (mut opts, _) = parse_stream_args(&args, StreamOutputFormat::Jsonl).unwrap();
        opts.batch_size = 2;
        let mut core = scan_ground_area(
            GeoTiffStreamReader::open(&input).unwrap(),
            &opts.scan_config(),
        )
        .unwrap();
        let mut expected = std::collections::HashMap::new();
        loop {
            let rows = core.fetch_next_batch(8).unwrap();
            if rows.is_empty() {
                break;
            }
            for r in rows {
                expected.insert(r.cell_id, r.accumulator);
            }
        }
        assert!(!expected.is_empty());
        let mut json = Vec::new();
        assert_eq!(
            stream_raster_to_writer(&opts, &mut json).unwrap(),
            expected.len()
        );
        for line in std::str::from_utf8(&json).unwrap().lines() {
            let r: serde_json::Value = serde_json::from_str(line).unwrap();
            let id = r[grid.index_column_name()].as_u64().unwrap();
            let a = expected.remove(&id).unwrap();
            assert_eq!(r[grid.hex_column_name()], format!("{id:x}"));
            assert_eq!(r["resolution"], 8);
            for (field, value) in [
                ("pixel_count", a.pixel_count()),
                ("retained_area_m2", a.retained_area_m2()),
                ("area_weighted_sum", a.area_weighted_sum()),
                ("area_weighted_mean", a.area_stats().mean()),
            ] {
                assert!((r[field].as_f64().unwrap() - value).abs() <= value.abs() * 1e-12);
            }
        }
        assert!(expected.is_empty());
        opts.output_format = StreamOutputFormat::Ipc;
        opts.columns = Some(vec!["area_weighted_mean".into(), "pixel_count".into()]);
        opts.limit = Some(1);
        let mut ipc = Vec::new();
        assert_eq!(stream_raster_to_writer(&opts, &mut ipc).unwrap(), 1);
        let (schema, batches) = read_ipc_stream(&mut ipc.as_slice()).unwrap();
        assert_eq!(schema.fields[0].name, "area_weighted_mean");
        assert_eq!(schema.fields[1].name, "pixel_count");
        assert_eq!(batches[0].num_rows, 1);
    }
}

/// `cell -> [pixel_count, retained_area_m2, area_weighted_sum, area_weighted_mean]` of
/// ground-area IPC output.
fn ground_area_ipc_rows(grid: GridKind, ipc: &[u8]) -> std::collections::BTreeMap<u64, [f64; 4]> {
    let (schema, batches) = read_ipc_stream(&mut std::io::Cursor::new(ipc)).unwrap();
    assert!(schema.index_of("partial_state").is_none());
    let mut rows = std::collections::BTreeMap::new();
    for batch in &batches {
        let at = |name: &str| batch.schema.index_of(name).unwrap();
        let ColumnArray::UInt64 { values: ids, .. } = &batch.columns[at(grid.index_column_name())]
        else {
            panic!("cell ids");
        };
        let float = |name: &str| match &batch.columns[at(name)] {
            ColumnArray::Float64 { values, .. } => values.clone(),
            _ => panic!("statistic"),
        };
        let stats = [
            "pixel_count",
            "retained_area_m2",
            "area_weighted_sum",
            "area_weighted_mean",
        ]
        .map(float);
        for (row, &id) in ids.iter().enumerate() {
            let values = stats.each_ref().map(|column| column[row]);
            assert!(rows.insert(id, values).is_none(), "cell {id:x} twice");
        }
    }
    rows
}

#[test]
fn ground_area_partitions_merge_to_the_single_scan() {
    // Strips of 4 rows, so the plan has several partitions.
    let tif = NamedTempFile::new().unwrap();
    {
        let mut encoder = TiffEncoder::new(File::create(tif.path()).unwrap()).unwrap();
        let mut img = encoder.new_image::<Gray32Float>(64, 48).unwrap();
        img.rows_per_strip(4).unwrap();
        img.encoder()
            .write_tag(tiff::tags::Tag::Unknown(33550), &[0.002f64, 0.002, 0.0][..])
            .unwrap();
        img.encoder()
            .write_tag(
                tiff::tags::Tag::Unknown(33922),
                &[0.0f64, 0.0, 0.0, -122.45, 37.80, 0.0][..],
            )
            .unwrap();
        let data: Vec<f32> = (0..64 * 48).map(|i| (i % 97) as f32 + 0.5).collect();
        img.write_data(&data).unwrap();
    }
    let input = tif.path().to_str().unwrap();
    let plan = plan_raster_partitions(input, 1, Some("EPSG:4326"), None).unwrap();
    assert!(plan.len() > 1);
    let dir = tempfile::tempdir().unwrap();
    for (grid, resolution) in [(GridKind::H3, "9"), (GridKind::S2, "15")] {
        let columns = format!(
            "{},resolution,pixel_count,retained_area_m2,area_weighted_sum,area_weighted_mean",
            grid.index_column_name()
        );
        let args = |extra: &[&str]| -> Vec<String> {
            [
                input,
                "--ground-area",
                "--transfer",
                "assign_centers",
                "--crs",
                "EPSG:4326",
                "--grid",
                grid.label(),
                "-r",
                resolution,
                "--columns",
                &columns,
            ]
            .iter()
            .chain(extra)
            .map(|s| s.to_string())
            .collect()
        };
        let (opts, _) = parse_stream_args(&args(&[]), StreamOutputFormat::Ipc).unwrap();
        let mut single = Vec::new();
        stream_raster_to_writer(&opts, &mut single).unwrap();
        let expected = ground_area_ipc_rows(grid, &single);
        assert!(expected.len() > 10, "{} cells", expected.len());

        let mut parts = Vec::new();
        for (i, partition) in plan.iter().enumerate() {
            let spec = partition.to_json();
            let (opts, _) =
                parse_stream_args(&args(&["--partition", &spec]), StreamOutputFormat::Ipc).unwrap();
            let path = dir.path().join(format!("{}-{i}.dggs", grid.label()));
            let mut file = File::create(&path).unwrap();
            stream_raster_to_writer(&opts, &mut file).unwrap();
            parts.push(path.to_string_lossy().to_string());
        }
        let (merge, _) = parse_merge_args(&parts).unwrap();
        let mut merged = Vec::new();
        merge_partition_files(&merge, &mut merged).unwrap();
        let rows = ground_area_ipc_rows(grid, &merged);
        assert!(
            rows.keys().eq(expected.keys()),
            "{grid:?}: cell sets differ"
        );
        for (id, values) in &rows {
            for (a, b) in expected[id].iter().zip(values) {
                assert!(
                    (a - b).abs() <= 1e-9 * a.abs().max(1.0),
                    "{grid:?} cell {id:x}: {a} vs {b}"
                );
            }
        }

        // Ordinary partitions of the same raster are not ground-area partitions.
        let plain_columns = format!("{},resolution,mean", grid.index_column_name());
        let spec = plan[1].to_json();
        let plain_args: Vec<String> = [
            input,
            "--crs",
            "EPSG:4326",
            "--grid",
            grid.label(),
            "-r",
            resolution,
            "--columns",
            &plain_columns,
            "--partition",
            &spec,
        ]
        .map(str::to_owned)
        .to_vec();
        let (opts, _) = parse_stream_args(&plain_args, StreamOutputFormat::Ipc).unwrap();
        let path = dir.path().join(format!("{}-plain.dggs", grid.label()));
        stream_raster_to_writer(&opts, &mut File::create(&path).unwrap()).unwrap();
        let mixed = vec![parts[0].clone(), path.to_string_lossy().to_string()];
        let (merge, _) = parse_merge_args(&mixed).unwrap();
        assert!(merge_partition_files(&merge, &mut Vec::new()).is_err());
    }

    // Partition files need IPC, no limit and center assignment.
    let spec = plan[0].to_json();
    for (format, extra) in [
        (StreamOutputFormat::Jsonl, vec![]),
        (StreamOutputFormat::Ipc, vec!["--limit", "3"]),
        (StreamOutputFormat::Ipc, vec!["--transfer", "overlay"]),
    ] {
        let mut args: Vec<String> = [
            input,
            "--ground-area",
            "--crs",
            "EPSG:4326",
            "-r",
            "9",
            "--partition",
            &spec,
        ]
        .map(str::to_owned)
        .to_vec();
        args.extend(extra.iter().map(|s| s.to_string()));
        let (opts, _) = parse_stream_args(&args, format).unwrap();
        let e = stream_raster_to_writer(&opts, &mut Vec::new()).unwrap_err();
        assert!(e.to_string().contains("--partition"), "{extra:?}: {e}");
    }
}

#[test]
fn ground_area_overlay_outputs_match_the_core() {
    use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
    use dggs_stream_core::transfer::scan_ground_area_overlay;

    let input = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../dggs-stream-core/tests/fixtures/internal-mask.tif");
    let args = [
        input.to_str().unwrap(),
        "--ground-area",
        "--transfer",
        "overlay",
        "-r",
        "8",
    ]
    .map(str::to_owned);
    let (mut opts, _) = parse_stream_args(&args, StreamOutputFormat::Jsonl).unwrap();
    opts.batch_size = 2;
    let mut expected = std::collections::HashMap::new();
    for row in scan_ground_area_overlay(
        GeoTiffStreamReader::open(&input).unwrap(),
        &opts.scan_config(),
    )
    .unwrap()
    {
        let (_res, id, acc) = row.unwrap();
        expected.insert(id, acc);
    }
    assert!(!expected.is_empty());
    let mut json = Vec::new();
    assert_eq!(
        stream_raster_to_writer(&opts, &mut json).unwrap(),
        expected.len()
    );
    for line in std::str::from_utf8(&json).unwrap().lines() {
        let r: serde_json::Value = serde_json::from_str(line).unwrap();
        let id = r["h3_index"].as_u64().unwrap();
        let a = expected.remove(&id).unwrap();
        assert_eq!(r["resolution"], 8);
        for (field, value) in [
            ("pixel_count", a.pixel_count()),
            ("retained_area_m2", a.retained_area_m2()),
            ("area_weighted_sum", a.area_weighted_sum()),
            ("area_weighted_mean", a.area_stats().mean()),
        ] {
            assert!((r[field].as_f64().unwrap() - value).abs() <= value.abs() * 1e-12);
        }
    }
    assert!(expected.is_empty());
}

#[test]
fn test_cli_transfer_modes() {
    let tif = write_test_tif(24, 24, 2.5);
    let input = tif.path().to_str().unwrap();
    let run = |extra: &[&str]| -> Result<Vec<serde_json::Value>> {
        let mut args: Vec<String> = [input, "--crs", "EPSG:4326"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        args.extend(extra.iter().map(|s| s.to_string()));
        let (opts, _) = parse_stream_args(&args, StreamOutputFormat::Jsonl)?;
        let mut out = Vec::new();
        stream_raster_to_writer(&opts, &mut out)?;
        Ok(String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect())
    };
    let sum = |rows: &[serde_json::Value], column: &str| -> f64 {
        rows.iter().map(|r| r[column].as_f64().unwrap()).sum()
    };
    for grid in GridKind::ALL {
        let g = grid.as_str();
        let centres = run(&["--grid", g, "-r", "auto", "--transfer", "assign_centers"]).unwrap();
        assert_eq!(sum(&centres, "count"), 576.0);

        let overlay = run(&["--grid", g, "-r", "auto-1", "--transfer", "overlay"]).unwrap();
        assert!(
            (sum(&overlay, "count") / 576.0 - 1.0).abs() < 1e-6,
            "{grid}"
        );
        assert!((sum(&overlay, "sum") / 1440.0 - 1.0).abs() < 1e-6, "{grid}");
        let preserved = run(&[
            "--grid",
            g,
            "-r",
            "auto-1",
            "--transfer",
            "overlay",
            "--mass-preserve",
        ])
        .unwrap();
        assert!((sum(&preserved, "sum") - 1440.0).abs() < 1e-6, "{grid}");
        let touched = run(&[
            "--grid",
            g,
            "-r",
            "auto-1",
            "--transfer",
            "overlay",
            "--overlay-weighted",
            "false",
        ])
        .unwrap();
        assert!(sum(&touched, "count") > 576.0, "{grid}");

        // Sampling finer than the pixels returns one value per cell on the raster.
        let fine = run(&["--grid", g, "-r", "auto+2", "--transfer", "assign_centers"]).unwrap();
        for method in ["nearest", "bilinear", "bicubic", "lanczos"] {
            let sampled = run(&[
                "--grid",
                g,
                "-r",
                "auto+2",
                "--transfer",
                "interpolate",
                "--interpolation",
                method,
            ])
            .unwrap();
            assert!(sampled.len() > 3 * fine.len(), "{grid} {method}");
            for row in &sampled {
                assert_eq!(row["count"], 1.0);
                assert!(
                    (row["mean"].as_f64().unwrap() - 2.5).abs() < 1e-9,
                    "{grid} {method}"
                );
            }
        }
    }
    for bad in [
        &["--transfer", "smear"][..],
        &["--transfer", "auto", "--interpolation", "bilinear"],
        &["--transfer", "auto", "--mass-preserve"],
        &["--interpolation", "bilinear"],
        &["--mass-preserve"],
        &["--transfer", "overlay", "--overlay-weighted", "maybe"],
        &["--transfer", "interpolate", "--interpolation", "cubic9"],
        &["--sampling", "unknown_preset"],
        &["--transfer", "overlay", "--sampling", "rgss"],
    ] {
        assert!(run(bad).is_err(), "{bad:?}");
    }
    assert!(run(&["--sampling", "rgss"]).is_ok());
    let interp_rgss = run(&[
        "-r",
        "auto+2",
        "--transfer",
        "interpolate",
        "--sampling",
        "rgss",
    ])
    .unwrap();
    assert!(!interp_rgss.is_empty());
    assert!(interp_rgss.iter().all(|row| {
        let c = row["count"].as_f64().unwrap();
        c > 0.0 && c <= 1.0 + 1e-12 && (row["mean"].as_f64().unwrap() - 2.5).abs() < 1e-9
    }));
    assert!(interp_rgss
        .iter()
        .any(|row| (row["count"].as_f64().unwrap() - 1.0).abs() < 1e-12));
    assert!(run(&["-r", "auto+2", "--transfer", "auto", "--sampling", "rgss"]).is_ok());
}

#[test]
fn test_cli_transfer_auto_picks_mode_by_scale() {
    let tif = write_test_tif(24, 24, 2.5);
    let input = tif.path().to_str().unwrap();
    let mosaic = MosaicReader::open(
        &[tif.path().to_path_buf()],
        None,
        Some("EPSG:4326"),
        OverlapRule::default(),
    )
    .unwrap();
    let pixel_m2 = dggs_stream_core::resolution::mosaic_pixel_ground_area_m2(&mosaic).unwrap();

    for grid in GridKind::ALL {
        let fine_res = (0..=grid.max_resolution())
            .find(|&r| grid.area_m2(r) < pixel_m2)
            .unwrap();
        let near_res = (0..=grid.max_resolution())
            .rev()
            .find(|&r| grid.area_m2(r) >= pixel_m2)
            .unwrap();
        let overlay_res = (0..=grid.max_resolution())
            .rev()
            .find(|&r| grid.area_m2(r) >= 16.0 * pixel_m2)
            .unwrap();

        let parse = |extra: &[&str]| {
            let mut args: Vec<String> = [input, "--crs", "EPSG:4326", "--grid", grid.as_str()]
                .iter()
                .map(|s| s.to_string())
                .collect();
            args.extend(extra.iter().map(|s| s.to_string()));
            parse_stream_args(&args, StreamOutputFormat::Jsonl)
                .unwrap()
                .0
                .transfer
        };

        let r_fine = fine_res.to_string();
        let r_near = near_res.to_string();
        let r_over = overlay_res.to_string();
        assert_eq!(
            parse(&["-r", &r_fine, "--transfer", "auto"]),
            TransferMode::Interpolate(dggs_stream_core::transfer::Interpolation::Bilinear)
        );
        // Categorical scans overlay even below 1:1.
        assert_eq!(
            parse(&["-r", &r_fine, "-c", "--transfer", "auto"]),
            TransferMode::OVERLAY
        );
        // From 1:1 up, continuous scans overlay too.
        assert_eq!(
            parse(&["-r", &r_near, "--transfer", "auto"]),
            TransferMode::OVERLAY
        );
        assert_eq!(
            parse(&["-r", &r_over, "--transfer", "auto"]),
            TransferMode::OVERLAY
        );
        assert_eq!(
            parse(&[
                "-r",
                &r_near,
                "--transfer",
                "auto",
                "--valid-coverage-threshold",
                "0.5",
            ]),
            TransferMode::OVERLAY
        );
        assert_eq!(
            parse(&["-r", &r_over, "--transfer", "auto", "--ground-area"]),
            TransferMode::OVERLAY
        );
        // Ground area cannot interpolate, so below 1:1 it overlays as well.
        assert_eq!(
            parse(&["-r", &r_fine, "--transfer", "auto", "--ground-area"]),
            TransferMode::OVERLAY
        );
    }
}

#[test]
fn test_cli_auto_resolution_on_every_grid() {
    use dggs_stream_core::raster::mosaic::{MosaicReader, OverlapRule};
    use dggs_stream_core::resolution::auto_resolution;
    let tif = write_test_tif(32, 32, 5.0);
    let input = tif.path().to_str().unwrap();
    let mosaic = MosaicReader::open(
        &[tif.path().to_path_buf()],
        None,
        Some("EPSG:4326"),
        OverlapRule::default(),
    )
    .unwrap();
    for grid in GridKind::ALL {
        let matched = auto_resolution(grid, &mosaic, 0).unwrap();
        for (arg, offset) in [
            ("auto", 0),
            ("AUTO+1", 1),
            ("AUTO-FINER", 1),
            ("auto-coarser", -1),
            ("auto-2", -2),
            ("auto+64", 64),
        ] {
            let args: Vec<String> = [
                input,
                "--crs",
                "EPSG:4326",
                "--grid",
                grid.as_str(),
                "-r",
                arg,
            ]
            .iter()
            .map(|s| s.to_string())
            .collect();
            let (opts, _) = parse_stream_args(&args, StreamOutputFormat::Jsonl).unwrap();
            assert_eq!(
                opts.resolutions,
                vec![auto_resolution(grid, &mosaic, offset).unwrap()],
                "{grid} {arg}"
            );
        }
        // The scan runs at the selected resolution.
        let args: Vec<String> = [
            input,
            "--crs",
            "EPSG:4326",
            "--grid",
            grid.as_str(),
            "-r",
            "auto",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let (opts, _) = parse_stream_args(&args, StreamOutputFormat::Jsonl).unwrap();
        let mut out = Vec::new();
        let rows = stream_raster_to_writer(&opts, &mut out).unwrap();
        assert!(rows > 0);
        let first: serde_json::Value =
            serde_json::from_str(String::from_utf8(out).unwrap().lines().next().unwrap()).unwrap();
        assert_eq!(first["resolution"], u64::from(matched), "{grid}");
    }
    for bad in ["auto+", "auto1", "auto+1.5", "automatic"] {
        let args: Vec<String> = [input, "-r", bad].iter().map(|s| s.to_string()).collect();
        let err = parse_stream_args(&args, StreamOutputFormat::Jsonl).unwrap_err();
        assert!(err.to_string().contains("auto"), "{bad}: {err}");
    }
    // `auto` needs a raster to measure.
    let args: Vec<String> = ["/nonexistent.tif", "-r", "auto"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    assert!(parse_stream_args(&args, StreamOutputFormat::Jsonl).is_err());
}

#[test]
fn test_cli_s2_and_healpix_parquet_and_pmtiles_exports() {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::record::RowAccessor;
    let tif = write_test_tif(16, 16, 42.0);
    let input = tif.path().to_str().unwrap();
    let dir = tempfile::tempdir().unwrap();
    for grid in [GridKind::S2, GridKind::Healpix] {
        for categorical in [false, true] {
            for geoparquet in [false, true] {
                let parquet = dir
                    .path()
                    .join(format!("{grid}-{categorical}-{geoparquet}.parquet"));
                let rows = export_raster_to_parquet_with_grid(
                    grid,
                    input,
                    &parquet,
                    vec![10],
                    categorical,
                    Some("EPSG:4326".into()),
                    None,
                    None,
                    geoparquet,
                    false,
                )
                .unwrap();
                assert!(rows > 0);
                let reader = SerializedFileReader::new(File::open(&parquet).unwrap()).unwrap();
                let schema = reader.metadata().file_metadata().schema_descr();
                assert_eq!(schema.column(0).name(), grid.index_column_name());
                let cells: Vec<u64> = reader
                    .get_row_iter(None)
                    .unwrap()
                    .map(|row| row.unwrap().get_ulong(0).unwrap())
                    .collect();
                assert_eq!(cells.len(), rows);
                assert!(cells.iter().all(|&c| grid.resolution(c) == Some(10)));

                // The Parquet file transcodes to tiles on the grid its column names.
                let tiles = dir.path().join("from-parquet.pmtiles");
                let summary = transcode_parquet_to_pmtiles(&parquet, &tiles, None).unwrap();
                assert_eq!(summary.valid_features, rows, "{grid}");
                assert_eq!(summary.invalid_features_dropped, 0);
                assert_eq!(summary.max_zoom, 10);
            }
            let tiles = dir.path().join(format!("{grid}-{categorical}.pmtiles"));
            let written = export_raster_to_pmtiles_with_grid(
                grid,
                input,
                &tiles,
                vec![10],
                categorical,
                Some("EPSG:4326".into()),
                None,
                None,
                false,
            )
            .unwrap();
            assert!(written > 0, "{grid}");
            assert!(std::fs::metadata(&tiles).unwrap().len() > 127);
        }
    }
}

#[test]
fn test_cli_worker_flags_override_config() {
    let tif = write_test_tif(8, 8, 1.0);
    let input = tif.path().to_str().unwrap();
    let args: Vec<String> = [input, "--decode-workers", "6", "--aggregation-workers", "3"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    let (opts, _) = parse_stream_args(&args, StreamOutputFormat::Ipc).unwrap();
    assert_eq!(opts.decode_workers, Some(6));
    assert_eq!(opts.aggregation_workers, Some(3));
    let cfg = opts.scan_config();
    assert_eq!(cfg.decode_workers, 6);
    assert_eq!(cfg.aggregation_workers, Some(3));

    for flag in ["--decode-workers", "--aggregation-workers"] {
        for bad in ["0", "abc"] {
            let bad_args = vec![input.to_string(), flag.to_string(), bad.to_string()];
            assert!(
                parse_stream_args(&bad_args, StreamOutputFormat::Ipc).is_err(),
                "{flag} {bad} should be rejected"
            );
        }
    }
}

/// A 64x48 EPSG:4326 class raster (classes 1-4 in patches, NoData 0) in strips of 4 rows.
fn class_raster() -> NamedTempFile {
    use tiff::encoder::colortype::Gray8;
    let tif = NamedTempFile::new().unwrap();
    let mut encoder = TiffEncoder::new(File::create(tif.path()).unwrap()).unwrap();
    let mut img = encoder.new_image::<Gray8>(64, 48).unwrap();
    img.rows_per_strip(4).unwrap();
    img.encoder()
        .write_tag(tiff::tags::Tag::Unknown(33550), &[0.002f64, 0.002, 0.0][..])
        .unwrap();
    img.encoder()
        .write_tag(
            tiff::tags::Tag::Unknown(33922),
            &[0.0f64, 0.0, 0.0, -122.45, 37.80, 0.0][..],
        )
        .unwrap();
    img.encoder()
        .write_tag(tiff::tags::Tag::Unknown(42113), "0")
        .unwrap();
    let data: Vec<u8> = (0..64u32 * 48)
        .map(|i| {
            let (x, y) = (i % 64, i / 64);
            if (x * 7 + y * 3) % 29 == 0 {
                0
            } else {
                1 + ((x / 6 + y / 5) % 4) as u8
            }
        })
        .collect();
    img.write_data(&data).unwrap();
    tif
}

#[test]
fn categorical_ground_area_outputs_match_the_core_and_partitions_merge() {
    use dggs_stream_core::aggregator::multi_horizon::area_categorical::scan_ground_area_categorical;
    use dggs_stream_core::raster::geotiff::GeoTiffStreamReader;
    use dggs_stream_core::transfer::scan_ground_area_categorical_overlay;

    let tif = class_raster();
    let input = tif.path().to_str().unwrap();
    let args = |extra: &[&str]| -> Vec<String> {
        [
            input,
            "--ground-area",
            "--categorical",
            "--crs",
            "EPSG:4326",
            "-r",
            "9",
        ]
        .iter()
        .chain(extra)
        .map(|s| s.to_string())
        .collect()
    };
    let classes = |json: &serde_json::Value| -> std::collections::BTreeMap<i64, f64> {
        let parsed: serde_json::Value = serde_json::from_str(json.as_str().unwrap()).unwrap();
        parsed
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.parse().unwrap(), v.as_f64().unwrap()))
            .collect()
    };

    // Center assignment and weighted overlay, through JSONL, against the core scans.
    for transfer in ["assign_centers", "overlay"] {
        let (mut opts, _) =
            parse_stream_args(&args(&["--transfer", transfer]), StreamOutputFormat::Jsonl).unwrap();
        opts.batch_size = 3;
        let config = opts.scan_config();
        let reader = GeoTiffStreamReader::open(tif.path()).unwrap();
        let mut expected = std::collections::HashMap::new();
        if transfer == "overlay" {
            for row in scan_ground_area_categorical_overlay(reader, &config).unwrap() {
                let (_, id, acc) = row.unwrap();
                expected.insert(id, acc);
            }
        } else {
            let mut core = scan_ground_area_categorical(reader, &config).unwrap();
            while !core.is_finished() {
                for r in core.fetch_next_batch(8).unwrap() {
                    expected.insert(r.cell_id, r.accumulator);
                }
            }
        }
        assert!(expected.len() > 10, "{transfer}: {} cells", expected.len());
        let mut json = Vec::new();
        assert_eq!(
            stream_raster_to_writer(&opts, &mut json).unwrap(),
            expected.len()
        );
        let mut mixed = 0;
        for line in std::str::from_utf8(&json).unwrap().lines() {
            let r: serde_json::Value = serde_json::from_str(line).unwrap();
            let id = r["h3_index"].as_u64().unwrap();
            let a = expected.remove(&id).unwrap();
            let (class, area, fraction) = a.majority();
            assert_eq!(r["majority_class"], class);
            assert_eq!(r["unique_classes"], a.class_areas().unique_classes());
            for (field, value) in [
                ("pixel_count", a.pixel_count()),
                ("retained_area_m2", a.retained_area_m2()),
                ("majority_area_m2", area),
                ("majority_fraction", fraction),
            ] {
                let got = r[field].as_f64().unwrap();
                assert!((got - value).abs() <= value.abs() * 1e-12, "{field}");
            }
            let areas = classes(&r["class_areas_m2"]);
            assert_eq!(areas.len(), a.class_areas().unique_classes());
            for (class, area) in areas {
                let want = a.class_areas().get_class_count(class);
                assert!(
                    (area - want).abs() <= want * 1e-12,
                    "{class}: {area} vs {want}"
                );
            }
            mixed += usize::from(a.class_areas().unique_classes() > 1);
        }
        assert!(expected.is_empty());
        assert!(mixed > 0, "{transfer}: no mixed cell");
    }

    // Partition files merge to the single scan, recognized as categorical ground area
    // from their headers alone.
    let columns = "h3_index,resolution,pixel_count,retained_area_m2,majority_class,\
                   majority_fraction,class_areas_m2";
    let rows = |ipc: &[u8]| {
        let (_, batches) = read_ipc_stream(&mut std::io::Cursor::new(ipc)).unwrap();
        let mut rows = std::collections::BTreeMap::new();
        for batch in &batches {
            for row in 0..batch.num_rows {
                let ColumnArray::UInt64 { values, .. } = &batch.columns[0] else {
                    panic!("ids");
                };
                let fields: Vec<String> = (1..batch.columns.len())
                    .map(|c| match &batch.columns[c] {
                        ColumnArray::Float64 { values, .. } => format!("{:.6}", values[row]),
                        ColumnArray::Int64 { values, .. } => values[row].to_string(),
                        ColumnArray::UInt8 { values, .. } => values[row].to_string(),
                        ColumnArray::Utf8 { values, .. } => values[row].clone(),
                        other => panic!("{other:?}"),
                    })
                    .collect();
                rows.insert(values[row], fields);
            }
        }
        rows
    };
    let (opts, _) = parse_stream_args(
        &args(&[
            "--transfer",
            "assign_centers",
            "--decimals",
            "3",
            "--columns",
            columns,
        ]),
        StreamOutputFormat::Ipc,
    )
    .unwrap();
    let mut single = Vec::new();
    stream_raster_to_writer(&opts, &mut single).unwrap();
    let expected = rows(&single);
    let plan = plan_raster_partitions(input, 1, Some("EPSG:4326"), None).unwrap();
    assert!(plan.len() > 1);
    let dir = tempfile::tempdir().unwrap();
    let mut parts = Vec::new();
    for (i, partition) in plan.iter().enumerate() {
        let spec = partition.to_json();
        let (opts, _) = parse_stream_args(
            &args(&[
                "--decimals",
                "3",
                "--columns",
                columns,
                "--partition",
                &spec,
            ]),
            StreamOutputFormat::Ipc,
        )
        .unwrap();
        let path = dir.path().join(format!("classes-{i}.dggs"));
        stream_raster_to_writer(&opts, &mut File::create(&path).unwrap()).unwrap();
        parts.push(path.to_string_lossy().to_string());
    }
    let (merge, _) = parse_merge_args(&parts).unwrap();
    let mut merged = Vec::new();
    merge_partition_files(&merge, &mut merged).unwrap();
    assert_eq!(rows(&merged), expected);

    // The long format has no ground-area form: refused, partitioned or not.
    let spec = plan[0].to_json();
    for extra in [
        vec!["--format", "long"],
        vec!["--format", "long", "--partition", &spec],
    ] {
        let (opts, _) = parse_stream_args(&args(&extra), StreamOutputFormat::Ipc).unwrap();
        let e = stream_raster_to_writer(&opts, &mut Vec::new()).unwrap_err();
        assert!(
            e.to_string().contains("wide categorical format"),
            "{extra:?}: {e}"
        );
    }
}
