//! Unified `dggs-stream-cli` executable supporting `ipc` (Arrow/Columnar IPC to stdout or file),
//! `jsonl` (`JSONEachRow` to stdout for ClickHouse executable table functions),
//! `parquet`, and `pmtiles` exports, `parquet-to-pmtiles` transcoding, plus `plan` / `merge`
//! for partitioned scans.

use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::Path;

use dggs_stream_cli::{
    export_parquet, export_raster_to_pmtiles_with_options, merge_partition_files, parse_merge_args,
    parse_parquet_args, parse_parquet_to_pmtiles_args, parse_plan_args, parse_stream_args,
    plan_raster_partitions, stream_raster_to_writer, transcode_parquet_to_pmtiles_for, write_plan,
    RasterExportOptions, StreamOutputFormat,
};
use dggs_stream_core::error::Result;
use dggs_stream_core::io::output::{link_target, OutputFile};

/// Run `f` on a buffered writer for `path`, or stdout when `None`.
fn with_output<T>(path: Option<String>, f: impl FnOnce(&mut dyn Write) -> Result<T>) -> Result<T> {
    let buffered = |out: &mut dyn Write| {
        let mut writer = BufWriter::with_capacity(256 * 1024, out);
        let value = f(&mut writer)?;
        writer.flush()?;
        Ok(value)
    };
    let Some(path) = path else {
        return buffered(&mut io::stdout().lock());
    };
    let target = link_target(Path::new(&path))?;
    if fs::metadata(&target).is_ok_and(|m| !m.is_file()) {
        return buffered(&mut File::options().write(true).open(target)?);
    }
    let mut file = OutputFile::create(&target)?;
    let value = buffered(file.as_file_mut())?;
    file.publish()?;
    Ok(value)
}

fn print_help() {
    eprintln!(
        "dggs-stream-cli: High-performance GeoTIFF/COG to H3 CLI\n\n\
        Usage:\n  \
          dggs-stream-cli ipc <input.tif> [options]        Stream binary Columnar IPC to stdout or -o <file>\n  \
          dggs-stream-cli jsonl <input.tif> [options]      Stream JSONEachRow (NDJSON) to stdout or -o <file>\n  \
          dggs-stream-cli polyfill <input.geojson|-> [--grid GRID] [-r R] [--containment MODE] [-o cells.jsonl]\n  \
          dggs-stream-cli points <in.parquet|in.ndjson|-> -r <LIST> [options]  Points to cell statistics\n  \
          dggs-stream-cli point-shares <in.parquet|in.ndjson|-> -r <LIST> [options]  Each point's cells and fractions\n  \
          dggs-stream-cli tracks <in.parquet|in.ndjson|-> -r <R> [options]  Cells a track passes through between fixes\n  \
          dggs-stream-cli stays <in.parquet|in.ndjson|-> --radius <M> --min-duration <S> [options]  Where tracks stopped\n  \
          dggs-stream-cli enrich <in.parquet|in.ndjson|-> --cells <cells.parquet|cells.ndjson> [options]  Tag points with cell statistics\n  \
          dggs-stream-cli geometries <in.parquet> -r <LIST> [options]  Polygons to cell statistics by area share\n  \
          dggs-stream-cli swath <in.parquet>... -r <LIST> [options]  Satellite swaths (Sentinel-5P/MODIS/VIIRS) to cells\n  \
          dggs-stream-cli copc <in.copc.laz|in.laz|in.las|URL> [--info | -r <LIST>] [options]  Point clouds to DGGS cells / canopy height\n  \
          dggs-stream-cli zarr <store|kerchunk.json> [options]  Aggregate Zarr climate/weather cubes\n  \
          dggs-stream-cli parquet <input.tif> -o <out>     Export directly to Parquet / GeoParquet\n  \
          dggs-stream-cli pmtiles <input.tif> -o <out>     Export directly to PMTiles v3 archive\n  \
          dggs-stream-cli parquet-to-pmtiles <in.parquet> -o <out>  Transcode H3-indexed Parquet to PMTiles v3\n  \
          dggs-stream-cli plan <input.tif> [options]       Print partition specs (JSON Lines) for parallel scans\n  \
          dggs-stream-cli merge <part.dggs>... [-o <out>]   Combine partitioned `ipc` outputs into final cells\n\n\
        Options:\n  \
          --grid <h3|a5|s2|healpix>  Discrete global grid system (default: h3)\n  \
          -r, --resolutions <LIST>   Grid resolutions (H3: 0..=15, A5 and S2: 0..=30,\n                                     \
                                     HEALPix: 0..=29; default: 8), or `auto` for the\n                                     \
                                     resolution whose cells match the pixel size\n                                     \
                                     (`auto+1` the closest finer than a pixel,\n                                     \
                                     `auto-1` the closest at least pixel-sized);\n                                     \
                                     `auto-finer` the largest cells at most a pixel,\n                                     \
                                     `auto-coarser` the smallest at least a pixel\n  \
          -c, --categorical          Enable categorical aggregation\n  \
          --format <wide|long>       Categorical output format (default: wide)\n  \
          --crs <CRS>                Override source CRS (e.g. EPSG:4326)\n  \
          --nodata <FLOAT>           Override nodata value\n  \
          --nodata-policy <omit|emit> omit (default): skip NoData and drop cells without\n                                     \
                                     a valid sample; emit: output every cell a pixel\n                                     \
                                     falls in (count 0 where all samples are NoData)\n  \
          --emit-nodata-value <NUM>  Value of an all-NoData cell's statistics under\n                                     \
                                     `--nodata-policy emit` (default: null)\n  \
          --decimals <N>             Round output statistics to N decimals (0..=15)\n  \
          --ground-area              Weight center or overlay stats by pixel area in square meters; with -c, class areas (ipc/jsonl)\n  \
          --bands <LIST|all>         Wide continuous IPC/JSONL/Parquet statistics, e.g. --bands 3,1\n  \
          --transfer <MODE>          How pixels map onto cells: auto (default, pick from\n                                     \
                                     cell-to-pixel area ratio and options), assign_centers\n                                     \
                                     (each pixel into the cell holding its center),\n                                     \
                                     interpolate (each cell takes the value interpolated\n                                     \
                                     at its center; for cells finer than pixels), or\n                                     \
                                     overlay (each cell aggregates the pixels it\n                                     \
                                     overlaps, weighted by overlap area)\n  \
          --interpolation <M>        nearest, bilinear (default), bicubic or lanczos\n  \
          --sampling <PRESET>        Quadrature preset for assign_centers (sub-pixel) or\n                                     \
                                     interpolate (sub-cell): center (default), rgss,\n                                     \
                                     5point, gaussian, hex, 8rooks, 9point or 16point\n  \
          --valid-coverage-threshold <F>  Overlay: minimum valid overlap fraction (0..1)\n  \
          --overlay-weighted <BOOL>  false counts every touched pixel once (default true)\n  \
          --mass-preserve            Overlay: normalize each pixel's weights so `sum` is\n                                     \
                                     conserved exactly\n  \
          --histogram <SPEC>         Structured per-cell histogram (implies -c): `values`\n                                     \
                                     (a weight per pixel value), `N:min:max` (N equal\n                                     \
                                     bins) or `e0,e1,...` (bin edges). `ipc` and `jsonl`\n                                     \
                                     only\n  \
          --histogram-weight <W>     count (default) or area (overlap area, in pixels;\n                                     \
                                     runs --transfer overlay)\n  \
          --histogram-normalize <N>  none (default), fraction or density (bins only)\n  \
          --profile                  Print where the time went (decode, kernel, horizon,\n                                     \
                                     serialization; pixels, cells, stalls) on stderr\n  \
          --decode-workers <N>       Background TIFF decode threads (>=1)\n  \
          --aggregation-workers <N>  Aggregation/overlay worker threads (>=1)\n  \
          --overview <native|auto>   Read native pixels (default) or use a COG overview for approximate center scans\n  \
          --raw-values               Skip GDAL band scale/offset calibration\n  \
          --bbox <minx,miny,maxx,maxy> WGS84 bounding box filter\n  \
          --columns <col1,col2,...>  Column projection pushdown (ipc, jsonl, and parquet with --bands)\n  \
          --limit <N>                Maximum number of rows to emit (as --columns)\n  \
          -o, --output <PATH|->      Output file path (default: '-' for stdout on ipc/jsonl/plan/merge)\n  \
          --compression <CODEC>      parquet: snappy (default), zstd, lz4, gzip, brotli or none\n  \
          --partition-by-parent-res <R>  parquet: write a new Hive dataset by H3 parent at resolution R\n  \
          --cell-column <NAME>        parquet-to-pmtiles: cell column, integer or hex (default: grid-specific index,\n  \
          \x20                          h3_hex, h3, cell or hex, whichever comes first)\n\n\
        Points (`points`, `point-shares`; Parquet, Arrow IPC or NDJSON; the last two on stdin with -):\n  \
          --lon, --lat <COL>         Coordinate columns, degrees (default: lon, lat)\n  \
          --value <COL>              Value to aggregate (categorical: class codes); without it,\n                                     \
                                     each point counts 1\n  \
          --weight <COL>             Positive point weights\n  \
          --accuracy <COL>           Accuracy radius in meters: spread the point over it\n  \
          --accuracy-model <M>       disk (default), gaussian (68% within the radius) or\n                                     \
                                     exact (disk, by area rather than samples)\n  \
          --accuracy-samples <N>     Samples a spread point is split into (default: 32)\n  \
          --max-accuracy <M>         Skip points with a larger radius\n  \
          --kind <K>                 continuous (default) or categorical\n  \
          --quantiles <LIST>         Quantile columns (continuous), e.g. p50,p90\n  \
          --min-count <N>            Drop cells with fewer (weighted) points\n  \
          --time <COL>               Event time: TIMESTAMP/DATE, seconds, or RFC 3339 text\n  \
          --window <SECONDS>         Tumbling event-time windows (needs --time); window_start\n                                     \
                                     and window_end are epoch milliseconds\n  \
          --slide <SECONDS>          Sliding windows: one starting this often (at most --window)\n  \
          --session-gap <SECONDS>    Session windows per cell, closed by this long without a\n                                     \
                                     point; window_end is the last point plus the gap\n  \
          --allowed-lateness <SECONDS|inf>  Keep windows open this long for late points;\n                                     \
                                     later points are dropped and counted (default: 0).\n                                     \
                                     `inf` keeps every window open until the input ends,\n                                     \
                                     for input in no time order (a historical file)\n  \
          --max-late-fraction <F>    Fail if more than this fraction of points are late\n                                     \
                                     (default: 0.5; 1 accepts any)\n  \
          --partition-column <COL>   The feed partition of each point (an integer): keep a watermark\n                                     \
                                     per partition and follow the slowest\n  \
          --partitions <N>           Close no window until N partitions have sent a point\n  \
          --idle-timeout <SECONDS>   Leave a partition silent this long out of the watermark\n  \
          --order <none|north_to_south>  Input sorted by latitude: emit cells as they complete\n  \
          --partial                  Add a mergeable partial_state column (hex in jsonl;\n                                     \
                                     DuckDB: h3_merge_partials(unhex(partial_state)))\n  \
          --compact <true|identical>  Merge complete sets of cells into their parent: all of them, or\n                                     \
                                     those whose points hold one value\n  \
          --compaction-tolerance <F>  With identical: how far apart the values may lie (default: 0)\n  \
          --aggregation-budget-mb <N>  Memory for open cells before spilling (default: 64)\n  \
          --format <jsonl|ipc>       Output format (default: jsonl, flushed per batch)\n\n  \
          tail -f pings.ndjson | dggs-stream-cli points - -r 9 --value speed --time ts --window 300\n\n\
        Kafka (`points kafka://broker:9092,.../topic`; builds with the `kafka` feature; one JSON object per message):\n  \
          --kafka-from <earliest|latest>  Where to start reading (default: latest); no offsets are\n                                     \
                                     committed, so a restart starts there again\n  \
          --kafka-partitions <LIST>  Read these partitions only (default: all)\n  \
          --kafka-until-end          Stop at the end of the partitions instead of waiting for more\n  \
          --kafka-config <FILE>      librdkafka settings, one key=value per line (security.protocol, ...)\n\n\
        Tracks (`tracks`, `stays`; the inputs of `points`; times out are epoch milliseconds):\n  \
          --track <COL>              Column naming each fix's track (default: all one track)\n  \
          --time, --lon, --lat <COL> Columns of the fixes (default: time, lon, lat)\n  \
          --max-gap <SECONDS>        Do not join fixes further apart in time than this\n  \
          --step <M>                 tracks: sample spacing along the path (default: from the cell size)\n  \
          --radius <M>, --min-duration <SECONDS>  stays: what counts as a stop\n  \
          -r <R>                     tracks: the cells' resolution; stays: add each stop's cell\n  \
          --format <jsonl|ipc>       Output format (default: jsonl)\n\n\
        Enrichment (`enrich`; writes each point's fields and its cells' statistics as JSON lines):\n  \
          --cells <FILE>             Cell statistics (Parquet or NDJSON), such as a raster scan's\n  \
          --columns <LIST>           Statistics to add (default: every number, and the histogram)\n  \
          --prefix <TEXT>            Put this before the added names\n  \
          --coverage <NAME>          Add the fraction of the point in known cells\n  \
          --lon, --lat, --accuracy, --accuracy-model, --accuracy-samples, --max-accuracy,\n  \
          --grid, -r                 As for points\n\n\
        Geometries (`geometries`; a (Geo)Parquet file with a WKB column, WGS84 degrees):\n  \
          --geometry <COL>           WKB geometry column (default: geometry)\n  \
          --weight-by <fraction|area|length>  What a geometry adds to each cell: its area/length\n                                     \
                                     fraction (default; sum splits totals such as population),\n                                     \
                                     polygon area in m², or line length in m\n  \
          --value, --weight, --kind, --quantiles, --min-count, --partial,\n  \
          --aggregation-budget-mb, --format, --grid, -o  As for points\n\n  \
          dggs-stream-cli geometries tracts.parquet -r 8 --value population\n\n\
        Satellite swaths (`swath`; Parquet columns scanline, pixel, lon, lat, value, ...):\n  \
          --footprint <M>            auto (default), polygon (4-corner shares), or center\n  \
          --footprint-weight <W>     area (m², default) or fraction (mass-preserving sum)\n  \
          --overlap-rule <R>         average (default), first (sweep order), or cutline (nadir)\n  \
          --qa-min, --qa-max <F>     Continuous quality bounds (e.g. Sentinel-5P qa_value)\n  \
          --qa-mask-zero, --qa-mask-one <MASK>  Integer quality flag bitmasks (dec or 0x..)\n  \
          --composite <P>            none (default), hourly, daily, monthly, or e.g. 6h/3d\n  \
          --detector-rows <N>        Scan-mirror detector lines per sweep (bow-tie handling)\n  \
          --block-scanlines <N>      Scanlines per eviction block (default: 64)\n  \
          --bbox, --nodata, --grid, -r, --kind, --quantiles, --min-count, --columns, --format, -o\n\n\
        Point clouds (`copc`; local `.copc.laz`/`.laz`/`.las` or `http(s)://`/`s3://` URL):\n  \
          --info                     Print header, octree, and CRS metadata as JSON\n  \
          --mode <M>                 z (default), intensity, classification, return-number,\n                                     \
                                     number-of-returns, density, or canopy (ground + CHM)\n  \
          --canopy-quantile <Q>      Canopy top quantile in 0..=1 (e.g. 0.95) for --mode canopy\n  \
          --classes, --ground-classes, --canopy-classes <LIST>  ASPRS classification filters\n  \
          --returns <all|first|last|only|multi>  LiDAR return filter\n  \
          --max-depth <N>, --target-spacing <M>  COPC octree LOD cutoff\n  \
          --bbox, --crs, --grid, -r, --kind, --quantiles, --min-count, --partial, --format, -o\n\n\
        Zarr & Kerchunk climate cubes (`zarr`):\n  \
          -v, --variable <NAME>      Variable to scan (default: auto if single >=2D array)\n  \
          --time-agg <none|mean|min|max|sum|pool>  Fold across time or emit long rows\n  \
          --traversal <auto|time_major|space_major>  Chunk traversal strategy\n  \
          --time-slice <START:END>   Select 0-based time steps [START, END)\n  \
          --sel <DIM=IDX>            Select index on an extra dimension (e.g. level=0)\n  \
          --ground-area, --mass-preserve, --transfer, --interpolation, --crs, --bbox,\n  \
          -r, --grid, --format, -o   As for raster scans (auto resolution supported)\n\n  \
          dggs-stream-cli zarr era5.zarr -v t2m -r auto --time-agg mean\n\n\
        Partitioned scans (shell fan-out; plan and scan with the same --crs and --bbox):\n  \
          plan --target-chunks <N>       TIFF tiles/strips per partition (default: 256)\n  \
          ipc --partition <SPEC|@FILE>   Scan one partition (adds a partial_state column)\n  \
          ipc --partition-index <K>      Line K of the plan file given as --partition @FILE\n  \
          merge -c                       Categorical partitions (else inferred from columns)\n  \
          merge --jsonl                  Write JSONEachRow instead of IPC\n\n  \
          dggs-stream-cli plan dem.tif -o plan.jsonl\n  \
          seq 0 $(( $(wc -l < plan.jsonl) - 1 )) | xargs -P 8 -I{{}} \\\n      \
            dggs-stream-cli ipc dem.tif -r 8 --partition @plan.jsonl --partition-index {{}} -o part-{{}}.dggs\n  \
          dggs-stream-cli merge part-*.dggs -o dem.dggs"
    );
}

fn reject_partition(opts: &dggs_stream_cli::CliStreamOptions, subcmd: &str) -> Result<()> {
    if opts.partition.is_some() {
        return Err(dggs_stream_core::error::DggsStreamError::InvalidParameter(format!(
            "{subcmd} does not take --partition: scan partitions with `ipc` and combine them with `merge`"
        )));
    }
    Ok(())
}

fn reject_stream_only_options(
    opts: &dggs_stream_cli::CliStreamOptions,
    subcmd: &str,
) -> Result<()> {
    if opts.ground_area {
        return Err(dggs_stream_core::error::DggsStreamError::InvalidParameter(
            format!("--ground-area supports ipc and jsonl output; got {subcmd}"),
        ));
    }
    if opts.bands.is_some() && subcmd != "parquet" {
        return Err(dggs_stream_core::error::DggsStreamError::InvalidParameter(
            format!("--bands supports ipc, jsonl and parquet, not {subcmd}"),
        ));
    }
    if opts.histogram.is_some() {
        return Err(dggs_stream_core::error::DggsStreamError::InvalidParameter(format!(
            "{subcmd} does not take --histogram: its files have no histogram column; use `ipc` or `jsonl`"
        )));
    }
    // Wide Parquet exports (`--bands`) support both.
    for (given, flag) in [
        (opts.columns.is_some(), "--columns"),
        (opts.limit.is_some(), "--limit"),
    ] {
        if given && opts.bands.is_none() {
            return Err(dggs_stream_core::error::DggsStreamError::InvalidParameter(
                format!(
                    "{subcmd} does not take {flag}{}; use `ipc` or `jsonl`",
                    if subcmd == "parquet" {
                        " without --bands"
                    } else {
                        ""
                    }
                ),
            ));
        }
    }
    Ok(())
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 || args.iter().any(|a| a == "-h" || a == "--help") {
        print_help();
        if args.len() < 2 {
            std::process::exit(1);
        }
        return;
    }

    let subcmd = args[1].as_str();
    let rest = &args[2..];

    let result = match subcmd {
        "ipc" => parse_stream_args(rest, StreamOutputFormat::Ipc).and_then(|(opts, out)| {
            with_output(out, |mut w| stream_raster_to_writer(&opts, &mut w))
        }),
        "jsonl" => parse_stream_args(rest, StreamOutputFormat::Jsonl).and_then(|(opts, out)| {
            with_output(out, |mut w| stream_raster_to_writer(&opts, &mut w))
        }),
        "polyfill" => dggs_stream_cli::polyfill::parse_args(rest)
            .and_then(|(opts, out)| with_output(out, |w| dggs_stream_cli::polyfill::run(&opts, w))),
        "zarr" => dggs_stream_cli::zarr::parse_args(rest)
            .and_then(|(opts, out)| with_output(out, |w| dggs_stream_cli::zarr::run(&opts, w))),
        "tracks" | "stays" => {
            use dggs_stream_cli::tracks::{parse_args, run, TrackCommand};
            let command = match subcmd {
                "tracks" => TrackCommand::Cells,
                _ => TrackCommand::Stays,
            };
            parse_args(command, rest).and_then(|(opts, out)| {
                let summary = with_output(out, |w| run(&opts, w))?;
                if summary.skipped > 0 {
                    eprintln!(
                        "dggs-stream-cli {subcmd}: skipped {} of {} fixes without a valid \
                         position or time",
                        summary.skipped, summary.fixes
                    );
                }
                Ok(summary.rows)
            })
        }
        "enrich" => dggs_stream_cli::enrich::parse_args(rest).and_then(|(opts, out)| {
            use dggs_stream_cli::enrich::run;
            let summary = match out {
                // As for `points`: a live feed never ends.
                Some(path) if opts.input == "-" => {
                    let mut writer = BufWriter::new(File::create(path)?);
                    let summary = run(&opts, &mut writer)?;
                    writer.flush()?;
                    summary
                }
                out => with_output(out, |w| run(&opts, w))?,
            };
            if summary.unmatched > 0 {
                eprintln!(
                    "dggs-stream-cli enrich: {} of {} points are in none of the cells",
                    summary.unmatched, summary.points
                );
            }
            Ok(summary.points as usize)
        }),
        "points" | "point-shares" | "geometries" => {
            use dggs_stream_cli::points::{parse_args, run, PointCommand};
            let command = match subcmd {
                "points" => PointCommand::Cells,
                "point-shares" => PointCommand::Shares,
                _ => PointCommand::Geometries,
            };
            parse_args(command, rest).and_then(|(opts, out)| {
                let summary = match out {
                    // A live feed never ends, so write the file in place as windows close
                    // rather than publishing a temporary file at the end.
                    Some(path)
                        if (opts.input == "-" || opts.input.starts_with("kafka://"))
                            && command != PointCommand::Geometries =>
                    {
                        let mut writer = BufWriter::new(File::create(path)?);
                        let summary = run(&opts, &mut writer)?;
                        writer.flush()?;
                        summary
                    }
                    out => with_output(out, |w| run(&opts, w))?,
                };
                let mut notes = Vec::new();
                if summary.skipped > 0 {
                    notes.push(format!("skipped {} invalid", summary.skipped));
                }
                if summary.late > 0 {
                    notes.push(format!("dropped {} late", summary.late));
                }
                if !notes.is_empty() {
                    eprintln!(
                        "dggs-stream-cli {subcmd}: {} of {} points: {}",
                        notes.join(", "),
                        summary.points + summary.skipped + summary.late,
                        if summary.windows > 0 {
                            format!("{} windows written", summary.windows)
                        } else {
                            format!("{} rows written", summary.rows)
                        }
                    );
                }
                Ok(summary.rows)
            })
        }
        "swath" => dggs_stream_cli::swath::parse_args(rest).and_then(|(opts, out)| {
            let summary = with_output(out, |w| dggs_stream_cli::swath::run(&opts, w))?;
            Ok(summary.rows)
        }),
        "copc" => dggs_stream_cli::copc::parse_args(rest).and_then(|(opts, out)| {
            let summary = with_output(out, |w| dggs_stream_cli::copc::run(&opts, w))?;
            dggs_stream_cli::warn_transform_failures(summary.stats.transform_failures);
            Ok(summary.rows)
        }),
        "plan" => parse_plan_args(rest).and_then(|args| {
            let plan = plan_raster_partitions(
                &args.input_path,
                args.target_chunks,
                args.source_crs.as_deref(),
                args.bbox,
            )?;
            with_output(args.output, |mut w| write_plan(&plan, &mut w))?;
            Ok(plan.len())
        }),
        "merge" => parse_merge_args(rest)
            .and_then(|(opts, out)| with_output(out, |mut w| merge_partition_files(&opts, &mut w))),
        "parquet" => parse_parquet_args(rest).and_then(|(opts, out)| {
            reject_partition(&opts, "parquet")?;
            reject_stream_only_options(&opts, "parquet")?;
            let out_path = out.ok_or_else(|| {
                dggs_stream_core::error::DggsStreamError::InvalidParameter(
                    "Missing -o / --output path for parquet export".into(),
                )
            })?;
            export_parquet(&opts, Path::new(&out_path))
        }),
        "pmtiles" => parse_stream_args(rest, StreamOutputFormat::Ipc).and_then(|(opts, out)| {
            reject_partition(&opts, "pmtiles")?;
            reject_stream_only_options(&opts, "pmtiles")?;
            let out_path = out.ok_or_else(|| {
                dggs_stream_core::error::DggsStreamError::InvalidParameter(
                    "Missing -o / --output path for pmtiles export".into(),
                )
            })?;
            export_raster_to_pmtiles_with_options(
                &opts.input_path,
                Path::new(&out_path),
                RasterExportOptions::new(opts.scan_config(), opts.categorical),
            )
        }),
        "parquet-to-pmtiles" => parse_parquet_to_pmtiles_args(rest).and_then(|args| {
            let summary = transcode_parquet_to_pmtiles_for(
                Path::new(&args.input_path),
                Path::new(&args.output_path),
                args.cell_column.as_deref(),
                args.grid,
            )?;
            if summary.invalid_features_dropped > 0 {
                eprintln!(
                    "dggs-stream-cli: skipped {} of {} rows whose cell value was null or invalid",
                    summary.invalid_features_dropped, summary.total_features
                );
            }
            if !summary.omitted_columns.is_empty() {
                eprintln!(
                    "dggs-stream-cli: left out column(s) that tiles cannot hold (nested or \
                     binary): {}",
                    summary.omitted_columns.join(", ")
                );
            }
            Ok(summary.valid_features)
        }),
        other => {
            eprintln!("Unknown subcommand: '{}'", other);
            print_help();
            std::process::exit(1);
        }
    };

    if let Err(e) = result {
        eprintln!("Error: {}", e);
        std::process::exit(1);
    }
}
