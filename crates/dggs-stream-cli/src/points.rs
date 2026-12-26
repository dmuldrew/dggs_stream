//! `points` and `point-shares`: points from Parquet, Arrow IPC, NDJSON (files, or stdin for
//! a live feed) or a Kafka topic to cells, as `points_to_cells` and `point_shares` do in Python.
//! `geometries`: polygons from a WKB column of a (Geo)Parquet file to cells, by area
//! share ([`GeometryAggregator`]).
//!
//! The input's columns are read by name (`--lon`, `--lat`, `--value`, `--weight`,
//! `--accuracy`, `--time`) and converted: coordinates, values, weights and radii to
//! Float64 (class codes stay Int64 for a categorical scan), times to epoch milliseconds.
//! A Parquet time column may be a TIMESTAMP (any unit), a DATE, or a plain number of
//! seconds; an NDJSON time is a number of seconds or an RFC 3339 string. Windows are
//! tumbling, `--window` seconds long; sliding, starting every `--slide` seconds; or
//! sessions per cell, closed by `--session-gap` seconds without a point. `window_start`
//! and `window_end` are epoch milliseconds.
//!
//! JSON Lines output is flushed after every batch, so the windows of a live feed are
//! written as they close. NDJSON input is read in batches of whatever has arrived (up to
//! [`BATCH_ROWS`] rows), so a slow feed is not held back to fill a batch.

use std::io::Write;
use std::time::Duration;

use crate::input::{self, invalid, PointInput, Target, Wanted, TICKS_PER_SECOND};
pub use crate::input::{parse_rfc3339_ms, BATCH_ROWS};
#[cfg(feature = "kafka")]
use crate::kafka::{read_settings, KafkaPoints, KafkaSource, Start};
use crate::StreamOutputFormat;
use dggs_stream_core::aggregator::multi_horizon::{CompactionRule, QuantileTarget};
use dggs_stream_core::columnar::ipc::write_ipc_stream;
use dggs_stream_core::columnar::json::write_jsonl_batch;
use dggs_stream_core::columnar::{ColumnSchema, RecordBatch};
use dggs_stream_core::error::Result;
use dggs_stream_core::grid::GridKind;
use dggs_stream_core::points::{
    point_shares_batch, point_shares_schema, AccuracyModel, GeometryAggregator, GeometryWeight,
    PointAggregator, PointKind, PointsConfig, WindowedPointAggregator, ACCURACY_COLUMN,
    GEOMETRY_COLUMN, LAT_COLUMN, LON_COLUMN, MAX_ACCURACY_SAMPLES, PARTITION_COLUMN, TIME_COLUMN,
    VALUE_COLUMN, WEIGHT_COLUMN,
};
use dggs_stream_core::scalar_ops::try_parse_resolutions_str_for;
use dggs_stream_core::source::{
    EventTimeBatches, EventTimeWindows, PartitionWatermarks, PointBatches, PointOrder,
    DEFAULT_MAX_LATE_FRACTION, UNBOUNDED_LATENESS,
};

/// Which subcommand: aggregate to cells, or list each point's shares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PointCommand {
    /// `points`: statistics per cell (and window).
    Cells,
    /// `point-shares`: the cells each point falls in, with its fraction in each.
    Shares,
    /// `geometries`: statistics per cell of the polygons overlapping it, by area share.
    Geometries,
}

/// The input columns, by name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputColumns {
    pub lon: String,
    pub lat: String,
    pub value: Option<String>,
    pub weight: Option<String>,
    pub accuracy: Option<String>,
    pub time: Option<String>,
    /// The feed partition of each point, for a watermark per partition.
    pub partition: Option<String>,
    /// The WKB polygon column of `geometries` (default `geometry`).
    pub geometry: String,
}

impl Default for InputColumns {
    fn default() -> Self {
        Self {
            lon: LON_COLUMN.into(),
            lat: LAT_COLUMN.into(),
            value: None,
            weight: None,
            accuracy: None,
            time: None,
            partition: None,
            geometry: GEOMETRY_COLUMN.into(),
        }
    }
}

/// Parsed `points` / `point-shares` arguments.
#[derive(Debug, Clone)]
pub struct Options {
    pub command: PointCommand,
    /// A Parquet, Arrow IPC or NDJSON file; `-` for Arrow IPC or NDJSON on stdin; or
    /// `kafka://broker,.../topic` (feature `kafka`).
    pub input: String,
    pub columns: InputColumns,
    pub config: PointsConfig,
    pub order: PointOrder,
    /// Event-time windows, in milliseconds.
    pub window: Option<EventTimeWindows>,
    /// Fail when more than this fraction of the timed points are late (windowed runs).
    pub max_late_fraction: f64,
    /// How the watermark follows the feed's partitions (windowed runs).
    pub watermarks: PartitionWatermarks,
    /// The topic to read, for an input `kafka://brokers/topic`.
    #[cfg(feature = "kafka")]
    pub kafka: Option<KafkaSource>,
    /// What a polygon adds to each cell (`geometries`).
    pub geometry_weight: GeometryWeight,
    pub format: StreamOutputFormat,
}

impl Options {
    /// Whether the input may never end: stdin, or a topic not read to its end only.
    pub fn is_live(&self) -> bool {
        #[cfg(feature = "kafka")]
        if let Some(kafka) = &self.kafka {
            return !kafka.until_end;
        }
        self.input == "-" && self.command != PointCommand::Geometries
    }
}

/// What the input of a topic starts with.
const KAFKA_SCHEME: &str = "kafka://";

#[cfg(not(feature = "kafka"))]
const NO_KAFKA: &str = "this build reads no Kafka topics: build dggs-stream-cli with \
                        `--features kafka`, or pipe a consumer's messages to stdin";

/// `inf` or `unbounded` (any case): an allowed lateness that keeps every window open until
/// the input ends.
fn is_unbounded(text: &str) -> bool {
    matches!(
        text.trim().to_ascii_lowercase().as_str(),
        "inf" | "infinity" | "unbounded"
    )
}

/// Seconds as whole milliseconds: exactly for the window (`exact`), rounded up for a
/// lateness.
fn seconds_to_ticks(flag: &str, text: &str, exact: bool) -> Result<i64> {
    let seconds: f64 = text
        .parse()
        .map_err(|_| invalid(format!("{flag} expects a number of seconds, got '{text}'")))?;
    let ticks = seconds * TICKS_PER_SECOND as f64;
    if !ticks.is_finite() || ticks.abs() > 9.0e15 {
        return Err(invalid(format!("{flag} is out of range: {text}")));
    }
    let rounded = ticks.round();
    if exact && (ticks - rounded).abs() > 1e-6 {
        return Err(invalid(format!(
            "{flag} must be a whole number of milliseconds, got {text} s"
        )));
    }
    Ok(if exact {
        rounded
    } else {
        (ticks - 1e-6).ceil()
    } as i64)
}

/// Parse the arguments after `points` or `point-shares`. Returns the options and the
/// output path, `None` for stdout.
pub fn parse_args(command: PointCommand, args: &[String]) -> Result<(Options, Option<String>)> {
    let name = match command {
        PointCommand::Cells => "points",
        PointCommand::Shares => "point-shares",
        PointCommand::Geometries => "geometries",
    };
    let mut input = None;
    let mut output = None;
    let mut grid = GridKind::H3;
    let mut resolutions = None;
    let mut columns = InputColumns::default();
    let mut kind = PointKind::Continuous;
    let mut quantiles = Vec::new();
    let mut min_count = None;
    let mut model = None;
    let mut samples = None;
    let mut max_accuracy = None;
    let mut partial = false;
    let mut compact = None;
    let mut compaction_tolerance = 0.0;
    let mut budget_mb = None;
    let mut order = PointOrder::Unordered;
    let mut window = None;
    let mut slide = None;
    let mut gap = None;
    let mut lateness = None;
    let mut max_late_fraction = None;
    let mut format = StreamOutputFormat::Jsonl;
    let mut geometry_weight = None;
    let mut watermarks = PartitionWatermarks::default();
    #[cfg(feature = "kafka")]
    let mut kafka = KafkaSource::default();
    // The last `--kafka-*` flag given.
    #[cfg(feature = "kafka")]
    let mut kafka_flag: Option<String> = None;
    let geometries = command == PointCommand::Geometries;
    let points_only = |flag: &str| -> Result<()> {
        if geometries {
            return Err(invalid(format!(
                "{flag} applies to points, not `geometries`"
            )));
        }
        Ok(())
    };
    let geometries_only = |flag: &str| -> Result<()> {
        if !geometries {
            return Err(invalid(format!("{flag} applies to `geometries`")));
        }
        Ok(())
    };
    let cells_only = |flag: &str| -> Result<()> {
        if command == PointCommand::Shares {
            return Err(invalid(format!(
                "{flag} applies to `points`, not `point-shares`"
            )));
        }
        Ok(())
    };
    let number = |flag: &str, text: &str| -> Result<f64> {
        text.parse()
            .map_err(|_| invalid(format!("{flag} expects a number, got '{text}'")))
    };
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        let mut value = || {
            iter.next()
                .ok_or_else(|| invalid(format!("missing value for {arg}")))
        };
        match arg.as_str() {
            "--grid" => {
                grid = GridKind::parse(value()?).ok_or_else(|| invalid(GridKind::EXPECTED))?
            }
            "-r" | "--resolutions" | "--resolution" => resolutions = Some(value()?.clone()),
            "--lon" => {
                points_only(arg)?;
                columns.lon = value()?.clone()
            }
            "--lat" => {
                points_only(arg)?;
                columns.lat = value()?.clone()
            }
            "--accuracy" => {
                points_only(arg)?;
                columns.accuracy = Some(value()?.clone())
            }
            "--geometry" => {
                geometries_only(arg)?;
                columns.geometry = value()?.clone()
            }
            "--weight-by" => {
                geometries_only(arg)?;
                let text = value()?;
                geometry_weight = Some(GeometryWeight::parse(text).ok_or_else(|| {
                    invalid(format!(
                        "--weight-by expects fraction, area or length, got '{text}'"
                    ))
                })?)
            }
            "--accuracy-model" => {
                points_only(arg)?;
                let text = value()?;
                model = Some(AccuracyModel::parse(text).ok_or_else(|| {
                    invalid(format!(
                        "--accuracy-model expects disk, gaussian or exact, got '{text}'"
                    ))
                })?)
            }
            "--accuracy-samples" => {
                points_only(arg)?;
                let text = value()?;
                samples = Some(
                    text.parse::<u16>()
                        .ok()
                        .filter(|n| (1..=MAX_ACCURACY_SAMPLES).contains(n))
                        .ok_or_else(|| {
                            invalid(format!(
                                "--accuracy-samples expects 1..={MAX_ACCURACY_SAMPLES}, got '{text}'"
                            ))
                        })?,
                )
            }
            "--max-accuracy" => {
                points_only(arg)?;
                max_accuracy = Some(number(arg, value()?)?)
            }
            "--format" => {
                format = match value()?.as_str() {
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
            "--value" => {
                cells_only(arg)?;
                columns.value = Some(value()?.clone())
            }
            "--weight" => {
                cells_only(arg)?;
                columns.weight = Some(value()?.clone())
            }
            "--time" => {
                cells_only(arg)?;
                points_only(arg)?;
                columns.time = Some(value()?.clone())
            }
            "--kind" => {
                cells_only(arg)?;
                kind = match value()?.as_str() {
                    "continuous" => PointKind::Continuous,
                    "categorical" => PointKind::Categorical,
                    other => {
                        return Err(invalid(format!(
                            "--kind expects continuous or categorical, got '{other}'"
                        )))
                    }
                }
            }
            "--quantiles" => {
                cells_only(arg)?;
                quantiles = QuantileTarget::parse_list(value()?)?
            }
            "--min-count" => {
                cells_only(arg)?;
                min_count = Some(number(arg, value()?)?)
            }
            "--partial" => {
                cells_only(arg)?;
                partial = true
            }
            "--compact" => {
                cells_only(arg)?;
                let text = value()?;
                compact = CompactionRule::parse(text).ok_or_else(|| {
                    invalid(format!(
                        "--compact must be {}, got '{text}'",
                        CompactionRule::EXPECTED
                    ))
                })?
            }
            "--compaction-tolerance" => {
                cells_only(arg)?;
                compaction_tolerance = number(arg, value()?)?
            }
            "--aggregation-budget-mb" => {
                cells_only(arg)?;
                let text = value()?;
                budget_mb = Some(
                    text.parse::<usize>()
                        .ok()
                        .filter(|&mb| mb > 0)
                        .and_then(|mb| mb.checked_mul(1024 * 1024))
                        .ok_or_else(|| {
                            invalid(format!(
                                "--aggregation-budget-mb expects a positive integer, got '{text}'"
                            ))
                        })?,
                )
            }
            "--order" => {
                cells_only(arg)?;
                points_only(arg)?;
                let text = value()?;
                order = PointOrder::parse(text).ok_or_else(|| {
                    invalid(format!(
                        "--order expects none or north_to_south, got '{text}'"
                    ))
                })?
            }
            "--window" => {
                cells_only(arg)?;
                points_only(arg)?;
                window = Some(seconds_to_ticks(arg, value()?, true)?)
            }
            "--slide" => {
                cells_only(arg)?;
                points_only(arg)?;
                slide = Some(seconds_to_ticks(arg, value()?, true)?)
            }
            "--session-gap" => {
                cells_only(arg)?;
                points_only(arg)?;
                gap = Some(seconds_to_ticks(arg, value()?, true)?)
            }
            "--allowed-lateness" => {
                cells_only(arg)?;
                points_only(arg)?;
                let text = value()?;
                lateness = Some(if is_unbounded(text) {
                    UNBOUNDED_LATENESS
                } else {
                    seconds_to_ticks(arg, text, false)?
                })
            }
            "--partition-column" => {
                cells_only(arg)?;
                points_only(arg)?;
                columns.partition = Some(value()?.clone())
            }
            "--partitions" => {
                cells_only(arg)?;
                points_only(arg)?;
                let text = value()?;
                let count = text.parse::<usize>().ok().filter(|&n| n > 0);
                watermarks.expected = Some(count.ok_or_else(|| {
                    invalid(format!("{arg} expects a positive integer, got '{text}'"))
                })?)
            }
            "--idle-timeout" => {
                cells_only(arg)?;
                points_only(arg)?;
                let seconds = number(arg, value()?)?;
                let timeout = Duration::try_from_secs_f64(seconds)
                    .ok()
                    .filter(|t| !t.is_zero())
                    .ok_or_else(|| {
                        invalid(format!(
                            "{arg} expects a positive number of seconds, got {seconds}"
                        ))
                    })?;
                watermarks.idle_timeout = Some(timeout)
            }
            #[cfg(feature = "kafka")]
            "--kafka-from" => {
                kafka_flag = Some(arg.clone());
                kafka.start = match value()?.as_str() {
                    "earliest" => Start::Earliest,
                    "latest" => Start::Latest,
                    other => {
                        return Err(invalid(format!(
                            "{arg} expects earliest or latest, got '{other}'"
                        )))
                    }
                }
            }
            #[cfg(feature = "kafka")]
            "--kafka-partitions" => {
                kafka_flag = Some(arg.clone());
                let text = value()?;
                kafka.partitions = text
                    .split(',')
                    .map(|p| p.trim().parse::<i32>().ok().filter(|&p| p >= 0))
                    .collect::<Option<Vec<_>>>()
                    .ok_or_else(|| {
                        invalid(format!("{arg} expects partition numbers, got '{text}'"))
                    })?;
                kafka.partitions.sort_unstable();
                kafka.partitions.dedup();
            }
            #[cfg(feature = "kafka")]
            "--kafka-until-end" => {
                kafka_flag = Some(arg.clone());
                kafka.until_end = true
            }
            #[cfg(feature = "kafka")]
            "--kafka-config" => {
                kafka_flag = Some(arg.clone());
                kafka.settings = read_settings(value()?)?
            }
            #[cfg(not(feature = "kafka"))]
            flag if flag.starts_with("--kafka-") => return Err(invalid(NO_KAFKA)),
            "--max-late-fraction" => {
                cells_only(arg)?;
                points_only(arg)?;
                let fraction = number(arg, value()?)?;
                if !(0.0..=1.0).contains(&fraction) {
                    return Err(invalid(format!(
                        "{arg} must be between 0 and 1, got {fraction}"
                    )));
                }
                max_late_fraction = Some(fraction)
            }
            path if (path == "-" || !path.starts_with('-')) && input.is_none() => {
                input = Some(arg.clone())
            }
            _ => return Err(invalid(format!("unexpected {name} argument {arg}"))),
        }
    }
    let input = input.ok_or_else(|| {
        invalid(if geometries {
            "geometries requires a (Geo)Parquet file".to_string()
        } else {
            format!(
                "{name} requires a Parquet, Arrow IPC or NDJSON file, or - for Arrow IPC or \
                 NDJSON on stdin"
            )
        })
    })?;
    let topic = input.strip_prefix(KAFKA_SCHEME);
    #[cfg(feature = "kafka")]
    if let (None, Some(flag)) = (topic, &kafka_flag) {
        return Err(invalid(format!(
            "{flag} needs a kafka://brokers/topic input"
        )));
    }
    #[cfg(not(feature = "kafka"))]
    if topic.is_some() {
        return Err(invalid(NO_KAFKA));
    }
    #[cfg(feature = "kafka")]
    let kafka = match topic {
        None => None,
        Some(_) if geometries => {
            return Err(invalid("geometries reads a (Geo)Parquet file, not a topic"))
        }
        Some(address) => {
            (kafka.brokers, kafka.topic) = address
                .split_once('/')
                .filter(|(brokers, topic)| !brokers.is_empty() && !topic.is_empty())
                .map(|(brokers, topic)| (brokers.to_owned(), topic.to_owned()))
                .ok_or_else(|| {
                    invalid(format!(
                        "expected kafka://broker[:port][,...]/topic, got '{input}'"
                    ))
                })?;
            if columns.partition.is_some() || watermarks.expected.is_some() {
                return Err(invalid(
                    "--partition-column and --partitions are for other inputs: a topic's \
                     partitions are known",
                ));
            }
            Some(kafka)
        }
    };
    if geometries && input == "-" {
        return Err(invalid(
            "geometries reads a (Geo)Parquet file, not stdin".to_string(),
        ));
    }
    let spec = resolutions.ok_or_else(|| invalid(format!("{name} requires -r/--resolutions")))?;
    let resolutions = try_parse_resolutions_str_for(grid, &spec).ok_or_else(|| {
        invalid(format!(
            "invalid resolutions '{spec}' for {} (range 0..={})",
            grid.label(),
            grid.max_resolution()
        ))
    })?;
    let mut config = PointsConfig::new(grid, resolutions);
    config.kind = kind;
    config.quantiles = quantiles;
    config.min_count = min_count;
    config.compact = compact;
    config.compaction_tolerance = compaction_tolerance;
    if let Some(model) = model {
        config.accuracy.model = model;
    }
    if let Some(samples) = samples {
        config.accuracy.samples = samples;
    }
    config.max_accuracy = max_accuracy;
    config.partial = partial;
    if let Some(bytes) = budget_mb {
        config.aggregation_budget_bytes = bytes;
    }
    if kind == PointKind::Categorical && columns.value.is_none() {
        return Err(invalid(
            "--kind categorical needs --value, the class column",
        ));
    }
    let lateness_given = lateness.is_some();
    let lateness = lateness.unwrap_or(0);
    let window =
        match (window, slide, gap) {
            (None, None, None) => {
                if lateness_given {
                    return Err(invalid(
                        "--allowed-lateness needs --window or --session-gap",
                    ));
                }
                if max_late_fraction.is_some() {
                    return Err(invalid(
                        "--max-late-fraction needs --window or --session-gap",
                    ));
                }
                None
            }
            (None, Some(_), _) => return Err(invalid("--slide needs --window")),
            (Some(_), _, Some(_)) => return Err(invalid(
                "--window and --session-gap cannot be combined: choose fixed windows or sessions",
            )),
            (Some(size), slide, None) => Some(EventTimeWindows::sliding(
                size,
                slide.unwrap_or(size),
                lateness,
            )?),
            (None, None, Some(gap)) => Some(EventTimeWindows::session(gap, lateness)?),
        };
    if window.is_some() {
        if columns.time.is_none() {
            return Err(invalid(
                "--window and --session-gap need --time, the event-time column",
            ));
        }
        let one_partition = columns.partition.is_none() && topic.is_none();
        if one_partition && watermarks != PartitionWatermarks::default() {
            return Err(invalid(
                "--partitions and --idle-timeout need --partition-column, the feed partition \
                 of each point",
            ));
        }
        if order != PointOrder::Unordered {
            return Err(invalid(
                "windows and --order cannot be combined: windows complete by time",
            ));
        }
    }
    if window.is_none() && columns.time.is_some() {
        return Err(invalid("--time needs --window or --session-gap"));
    }
    if window.is_none()
        && (columns.partition.is_some() || watermarks != PartitionWatermarks::default())
    {
        return Err(invalid(
            "--partition-column, --partitions and --idle-timeout need --window or --session-gap",
        ));
    }
    Ok((
        Options {
            command,
            input,
            columns,
            config,
            order,
            window,
            max_late_fraction: max_late_fraction.unwrap_or(DEFAULT_MAX_LATE_FRACTION),
            watermarks,
            #[cfg(feature = "kafka")]
            kafka,
            geometry_weight: geometry_weight.unwrap_or_default(),
            format,
        },
        output,
    ))
}

/// The input columns `opts` reads.
fn wanted(opts: &Options) -> Vec<Wanted> {
    let c = &opts.columns;
    let value_target = if opts.config.kind == PointKind::Categorical {
        Target::Class
    } else {
        Target::Float
    };
    let mut out = if opts.command == PointCommand::Geometries {
        vec![Wanted {
            source: c.geometry.clone(),
            name: GEOMETRY_COLUMN,
            target: Target::Wkb,
        }]
    } else {
        vec![
            Wanted {
                source: c.lon.clone(),
                name: LON_COLUMN,
                target: Target::Float,
            },
            Wanted {
                source: c.lat.clone(),
                name: LAT_COLUMN,
                target: Target::Float,
            },
        ]
    };
    let optional = [
        (&c.value, VALUE_COLUMN, value_target),
        (&c.weight, WEIGHT_COLUMN, Target::Float),
        (&c.accuracy, ACCURACY_COLUMN, Target::Float),
        (&c.time, TIME_COLUMN, Target::Time),
        (&c.partition, PARTITION_COLUMN, Target::Class),
    ];
    for (source, name, target) in optional {
        if let Some(source) = source {
            out.push(Wanted {
                source: source.clone(),
                name,
                target,
            });
        }
    }
    out
}

// -----------------------------------------------------------------------------------------
// Run
// -----------------------------------------------------------------------------------------

/// What a run did, for the summary on stderr.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PointSummary {
    pub rows: usize,
    pub points: u64,
    pub skipped: u64,
    /// Points dropped as late (windowed runs).
    pub late: u64,
    pub windows: u64,
}

fn open_input(opts: &Options) -> Result<PointInput> {
    let wanted = wanted(opts);
    if opts.command == PointCommand::Geometries && !input::is_parquet(&opts.input)? {
        return Err(invalid(format!(
            "geometries reads a (Geo)Parquet file; {} is not one",
            opts.input
        )));
    }
    #[cfg(feature = "kafka")]
    if let Some(source) = &opts.kafka {
        let points = KafkaPoints::open(source, wanted)?;
        return Ok(PointInput::Kafka(Box::new(points)));
    }
    input::open(&opts.input, wanted)
}

/// Write the batches `next` returns as `format`: JSON Lines flushed after each batch, or
/// one IPC stream of `schema`.
pub(crate) fn write_batches(
    format: StreamOutputFormat,
    schema: &ColumnSchema,
    writer: &mut dyn Write,
    mut next: impl FnMut() -> Result<Option<RecordBatch>>,
) -> Result<usize> {
    match format {
        StreamOutputFormat::Ipc => {
            let mut writer = writer;
            write_ipc_stream(
                &mut writer,
                schema,
                std::iter::from_fn(|| next().transpose()),
            )
        }
        StreamOutputFormat::Jsonl => {
            let mut rows = 0;
            while let Some(batch) = next()? {
                write_jsonl_batch(writer, &batch)?;
                rows += batch.num_rows;
                writer.flush()?;
            }
            Ok(rows)
        }
    }
}

/// Run `points` or `point-shares`, writing to `writer`.
pub fn run(opts: &Options, writer: &mut dyn Write) -> Result<PointSummary> {
    let input = open_input(opts)?;
    let mut summary = PointSummary::default();
    match (opts.command, opts.window) {
        (PointCommand::Shares, _) => {
            let schema = point_shares_schema(opts.config.grid);
            let mut input = input;
            let mut offset = 0u64;
            let mut points = 0u64;
            let mut skipped = 0u64;
            summary.rows = write_batches(opts.format, &schema, writer, || {
                let Some(batch) = input.next().transpose()? else {
                    return Ok(None);
                };
                let shares = point_shares_batch(&opts.config, &batch)?;
                let rows = batch.num_rows as u64;
                let mut placed = std::collections::HashSet::new();
                placed.extend(shares.point.iter().copied());
                points += placed.len() as u64;
                skipped += rows - placed.len() as u64;
                let out = shares.into_batch(opts.config.grid, offset)?;
                offset += rows;
                Ok(Some(out))
            })?;
            summary.points = points;
            summary.skipped = skipped;
        }
        (PointCommand::Geometries, _) => {
            let mut aggregator =
                GeometryAggregator::new(opts.config.clone(), opts.geometry_weight)?;
            let schema = aggregator.output_schema(None)?;
            let mut source = PointBatches::new(input, PointOrder::Unordered);
            summary.rows = write_batches(opts.format, &schema, writer, || {
                aggregator.next_output(&mut source, None)
            })?;
            summary.points = aggregator.geometries();
            summary.skipped = aggregator.skipped();
        }
        (PointCommand::Cells, None) => {
            let mut aggregator = PointAggregator::new(opts.config.clone())?;
            let schema = aggregator.output_schema(None)?;
            let mut source = PointBatches::new(input, opts.order);
            summary.rows = write_batches(opts.format, &schema, writer, || {
                aggregator.next_output(&mut source, None)
            })?;
            summary.points = aggregator.points();
            summary.skipped = aggregator.skipped();
        }
        (PointCommand::Cells, Some(windows)) => {
            let mut aggregator = WindowedPointAggregator::new(opts.config.clone(), windows)?;
            let schema = aggregator.output_schema(None)?;
            #[cfg_attr(not(feature = "kafka"), allow(unused_mut))]
            let mut watermarks = opts.watermarks;
            #[cfg_attr(not(feature = "kafka"), allow(unused_mut))]
            let mut partitioned = opts.columns.partition.is_some();
            #[cfg(feature = "kafka")]
            if let PointInput::Kafka(points) = &input {
                watermarks.expected = Some(points.partitions());
                partitioned = true;
            }
            let mut source = EventTimeBatches::new(input, windows)
                .with_max_late_fraction(opts.max_late_fraction)?;
            if partitioned {
                source = source.with_partitions(watermarks)?;
            }
            summary.rows = write_batches(opts.format, &schema, writer, || {
                aggregator.next_output(&mut source, None)
            })?;
            summary.points = aggregator.points();
            summary.skipped = aggregator.skipped() + source.untimed();
            summary.late = source.late();
            summary.windows = aggregator.windows_emitted();
        }
    }
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
    use std::fs::File;
    use std::sync::Arc;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn parses_points_options() {
        let (opts, out) = parse_args(
            PointCommand::Cells,
            &args(&[
                "pings.parquet",
                "-r",
                "8,9",
                "--value",
                "speed",
                "--time",
                "ts",
                "--window",
                "300",
                "--allowed-lateness",
                "30.0004",
                "--accuracy",
                "acc",
                "--accuracy-model",
                "gaussian",
                "-o",
                "cells.jsonl",
            ]),
        )
        .unwrap();
        assert_eq!(out.as_deref(), Some("cells.jsonl"));
        assert_eq!(opts.config.resolutions, vec![8, 9]);
        assert_eq!(
            opts.window,
            Some(EventTimeWindows::new(300_000, 30_001).unwrap())
        );
        assert_eq!(opts.columns.value.as_deref(), Some("speed"));
        assert_eq!(opts.config.accuracy.model, AccuracyModel::Gaussian);
        assert_eq!(opts.format, StreamOutputFormat::Jsonl);
        assert!(!opts.is_live(), "a file ends");
        // Stdin may never end.
        for (command, input, output, live) in [
            (PointCommand::Cells, "-", "-", true),
            (PointCommand::Shares, "-", "out", true),
            (PointCommand::Geometries, "a.parquet", "-", false),
        ] {
            let (opts, out) =
                parse_args(command, &args(&[input, "-r", "8", "-o", output])).unwrap();
            assert_eq!(opts.is_live(), live, "{command:?} {input}");
            assert_eq!(out.as_deref(), (output != "-").then_some(output));
        }
    }

    #[test]
    fn rejects_inconsistent_options() {
        for (command, list, expected) in [
            (PointCommand::Cells, &["-"][..], "requires -r"),
            (
                PointCommand::Cells,
                &["-", "-r", "9", "--window", "60"][..],
                "need --time",
            ),
            (
                PointCommand::Cells,
                &["-", "-r", "9", "--session-gap", "60"][..],
                "need --time",
            ),
            (
                PointCommand::Cells,
                &["-", "-r", "9", "--time", "t", "--slide", "60"][..],
                "--slide needs --window",
            ),
            (
                PointCommand::Cells,
                &[
                    "-", "-r", "9", "--time", "t", "--window", "60", "--slide", "90",
                ][..],
                "must not exceed",
            ),
            (
                PointCommand::Cells,
                &[
                    "-",
                    "-r",
                    "9",
                    "--time",
                    "t",
                    "--window",
                    "60",
                    "--session-gap",
                    "9",
                ][..],
                "cannot be combined",
            ),
            (
                PointCommand::Cells,
                &["-", "-r", "9", "--time", "t"][..],
                "needs --window",
            ),
            (
                PointCommand::Cells,
                &["-", "-r", "9", "--allowed-lateness", "5"][..],
                "needs --window",
            ),
            (
                PointCommand::Cells,
                &["-", "-r", "9", "--time", "t", "--window", "0.0005"][..],
                "whole number of milliseconds",
            ),
            (
                PointCommand::Cells,
                &[
                    "-",
                    "-r",
                    "9",
                    "--time",
                    "t",
                    "--window",
                    "60",
                    "--order",
                    "north_to_south",
                ][..],
                "cannot be combined",
            ),
            (
                PointCommand::Cells,
                &["-", "-r", "9", "--kind", "categorical"][..],
                "needs --value",
            ),
            (
                PointCommand::Shares,
                &["-", "-r", "9", "--value", "v"][..],
                "applies to `points`",
            ),
            (
                PointCommand::Cells,
                &["-", "-r", "16"][..],
                "invalid resolutions",
            ),
            (
                PointCommand::Cells,
                &["-", "-r", "9", "--format", "csv"][..],
                "--format",
            ),
        ] {
            let err = parse_args(command, &args(list)).unwrap_err().to_string();
            assert!(
                err.contains(expected),
                "{list:?}: expected {expected:?} in {err}"
            );
        }
    }

    #[test]
    fn parses_rfc3339_timestamps() {
        assert_eq!(parse_rfc3339_ms("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(parse_rfc3339_ms("1970-01-01T00:00:01.5Z"), Some(1500));
        assert_eq!(
            parse_rfc3339_ms("2024-02-29 12:00:00"),
            Some(1_709_208_000_000)
        );
        assert_eq!(
            parse_rfc3339_ms("2024-02-29T14:00:00.123456+02:00"),
            Some(1_709_208_000_123)
        );
        assert_eq!(parse_rfc3339_ms("1969-12-31T23:59:59Z"), Some(-1000));
        assert_eq!(
            parse_rfc3339_ms("2000-02-29T00:00:00Z"),
            Some(951_782_400_000)
        );
        // Offsets on both sides of UTC, with minutes, up to the largest one.
        for (text, ms) in [
            ("1970-01-01T05:30:00+05:30", 0),
            ("1969-12-31T18:30:00-05:30", 0),
            ("1970-01-01T00:00:00-00:01", 60_000),
            ("1970-01-01T23:59:00+23:59", 0),
            ("1970-01-01T23:59:60z", 86_400_000),
            ("1970-01-01t00:00:00.007", 7),
        ] {
            assert_eq!(parse_rfc3339_ms(text), Some(ms), "{text}");
        }
        for bad in [
            "2024-01-01T24:00:00Z",
            "2024-01-01T00:60:00Z",
            "2024-01-01T00:00:61Z",
            "2024-01-00T00:00:00Z",
            "2024/01-01T00:00:00Z",
            "2024-01/01T00:00:00Z",
            "2024-01-01_00:00:00Z",
            "2024-01-01T00.00:00Z",
            "2024-01-01T00:00.00Z",
            "2024-01-01T00:00:00.Z",
            "2024-01-01T00:00:00+02.00",
            "2024-01-01T00:00:00Zulu",
            "2024-01-01T00:00:00+02:00Z",
            "2024-02-30T00:00:00Z",
            "2023-02-29T00:00:00Z",
            "2100-02-29T00:00:00Z",
            "2024-04-31T00:00:00Z",
            "2024-01-01T00:00:00+00:99",
            "2024-01-01T00:00:00+24:00",
            "2024-13-01T00:00:00Z",
            "2024-01-01",
            "2024-01-01T00:00:00+0200",
            "x",
        ] {
            assert_eq!(parse_rfc3339_ms(bad), None, "{bad}");
        }
    }

    fn run_ndjson(list: &[&str], input: &str) -> (Vec<Value>, PointSummary) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("points.ndjson");
        std::fs::write(&path, input).unwrap();
        let mut full = vec![path.to_str().unwrap()];
        full.extend_from_slice(list);
        let (opts, _) = parse_args(
            if list.contains(&"--shares") {
                PointCommand::Shares
            } else {
                PointCommand::Cells
            },
            &args(
                &full
                    .into_iter()
                    .filter(|a| *a != "--shares")
                    .collect::<Vec<_>>(),
            ),
        )
        .unwrap();
        let mut out = Vec::new();
        let summary = run(&opts, &mut out).unwrap();
        let rows = String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        (rows, summary)
    }

    #[test]
    fn aggregates_ndjson_points_into_windows() {
        let input = "\
{\"lon\": -122.4, \"lat\": 37.8, \"speed\": 10, \"t\": \"2024-05-01T00:00:10Z\"}
{\"lon\": -122.4, \"lat\": 37.8, \"speed\": 20, \"t\": 1714521620}

{\"lon\": -122.4, \"lat\": 37.8, \"speed\": 30, \"t\": \"2024-05-01T00:01:05Z\"}
{\"lon\": -122.4, \"lat\": 37.8, \"speed\": 99, \"t\": \"2024-05-01T00:00:30Z\"}
{\"lon\": null, \"lat\": 37.8, \"speed\": 1, \"t\": 1714521670}
{\"lon\": -122.4, \"lat\": 37.8, \"speed\": 40}
";
        let (rows, summary) = run_ndjson(
            &[
                "-r", "9", "--value", "speed", "--time", "t", "--window", "60",
            ],
            input,
        );
        assert_eq!(rows.len(), 2, "{rows:?}");
        let start = 1_714_521_600_000i64;
        assert_eq!(rows[0]["window_start"], start);
        assert_eq!(rows[0]["window_end"], start + 60_000);
        assert_eq!(rows[0]["mean"], 15.0);
        assert_eq!(rows[1]["window_start"], start + 60_000);
        assert_eq!(rows[1]["count"], 1.0);
        // 99 came after the first window closed; the null coordinate and the untimed
        // point are skipped.
        assert_eq!(summary.late, 1);
        assert_eq!(summary.skipped, 2);
        assert_eq!(summary.windows, 2);
    }

    #[test]
    fn unsorted_input_fails_unless_lateness_is_unbounded() {
        // Newest first: with no lateness, every point after the first is late.
        let input: String = (0..10)
            .rev()
            .map(|m| {
                format!(
                    "{{\"lon\": -122.4, \"lat\": 37.8, \"speed\": {m}, \"t\": {}}}\n",
                    m * 60
                )
            })
            .collect();
        let list = [
            "-r", "9", "--value", "speed", "--time", "t", "--window", "60",
        ];
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("points.ndjson");
        std::fs::write(&path, &input).unwrap();
        let mut full = vec![path.to_str().unwrap()];
        full.extend_from_slice(&list);
        let (opts, _) = parse_args(PointCommand::Cells, &args(&full)).unwrap();
        assert_eq!(opts.max_late_fraction, DEFAULT_MAX_LATE_FRACTION);
        let err = run(&opts, &mut Vec::new()).unwrap_err().to_string();
        assert!(err.contains("9 of 10 timed points"), "{err}");

        let (rows, summary) =
            run_ndjson(&[&list[..], &["--max-late-fraction", "1"]].concat(), &input);
        assert_eq!((rows.len(), summary.late), (1, 9));

        for unbounded in ["inf", "unbounded", "INF"] {
            let (rows, summary) = run_ndjson(
                &[&list[..], &["--allowed-lateness", unbounded]].concat(),
                &input,
            );
            assert_eq!((rows.len(), summary.late, summary.windows), (10, 0, 10));
            let starts: Vec<i64> = rows
                .iter()
                .map(|r| r["window_start"].as_i64().unwrap())
                .collect();
            assert!(starts.windows(2).all(|w| w[0] < w[1]), "{starts:?}");
        }
    }

    #[test]
    fn checks_the_late_options() {
        let parse = |list: &[&str]| parse_args(PointCommand::Cells, &args(list));
        let (opts, _) = parse(&[
            "-",
            "-r",
            "9",
            "--time",
            "t",
            "--window",
            "60",
            "--allowed-lateness",
            "inf",
            "--max-late-fraction",
            "0.25",
        ])
        .unwrap();
        assert_eq!(opts.window.unwrap().allowed_lateness, UNBOUNDED_LATENESS);
        assert_eq!(opts.max_late_fraction, 0.25);
        for (list, expected) in [
            (
                &[
                    "-",
                    "-r",
                    "9",
                    "--time",
                    "t",
                    "--window",
                    "60",
                    "--max-late-fraction",
                    "2",
                ][..],
                "between 0 and 1",
            ),
            (
                &["-", "-r", "9", "--max-late-fraction", "0.5"][..],
                "needs --window",
            ),
            (
                &[
                    "-",
                    "-r",
                    "9",
                    "--time",
                    "t",
                    "--window",
                    "60",
                    "--allowed-lateness",
                    "forever",
                ][..],
                "number of seconds",
            ),
        ] {
            let err = parse(list).unwrap_err().to_string();
            assert!(err.contains(expected), "{list:?}: {err}");
        }
        let err = parse_args(
            PointCommand::Shares,
            &args(&["-", "-r", "9", "--max-late-fraction", "1"]),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("not `point-shares`"), "{err}");
    }

    #[test]
    fn aggregates_ndjson_points_into_sliding_windows_and_sessions() {
        let input = "\
{\"lon\": -122.4, \"lat\": 37.8, \"speed\": 10, \"t\": 1714521610}
{\"lon\": -122.4, \"lat\": 37.8, \"speed\": 20, \"t\": 1714521620}
{\"lon\": -122.4, \"lat\": 37.8, \"speed\": 30, \"t\": 1714521665}
";
        let start = 1_714_521_600_000i64;
        let spans = |rows: &[Value]| -> Vec<(i64, i64, f64)> {
            rows.iter()
                .map(|r| {
                    let int = |k: &str| r[k].as_i64().unwrap() - start;
                    (
                        int("window_start"),
                        int("window_end"),
                        r["count"].as_f64().unwrap(),
                    )
                })
                .collect()
        };
        let base = ["-r", "9", "--value", "speed", "--time", "t"];
        let (rows, summary) = run_ndjson(
            &[&base[..], &["--window", "60", "--slide", "30"]].concat(),
            input,
        );
        assert_eq!(
            spans(&rows),
            [
                (-30_000, 30_000, 2.0),
                (0, 60_000, 2.0),
                (30_000, 90_000, 1.0),
                (60_000, 120_000, 1.0)
            ]
        );
        assert_eq!(summary.windows, 4);
        let (rows, summary) = run_ndjson(&[&base[..], &["--session-gap", "30"]].concat(), input);
        assert_eq!(spans(&rows), [(10_000, 50_000, 2.0), (65_000, 95_000, 1.0)]);
        assert_eq!(summary.windows, 2);
    }

    /// A Parquet file of two row groups: `x` (required DOUBLE), `y` (optional DOUBLE),
    /// `ts` (optional TIMESTAMP(MICROS)) and `cls` (optional INT32).
    fn write_points_parquet(path: &std::path::Path) {
        use parquet::data_type::{DoubleType, Int32Type, Int64Type};
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;
        let schema = parse_message_type(
            "message points { required double x; optional double y; \
             optional int64 ts (TIMESTAMP(MICROS,true)); optional int32 cls; }",
        )
        .unwrap();
        let mut writer = SerializedFileWriter::new(
            File::create(path).unwrap(),
            Arc::new(schema),
            Arc::new(WriterProperties::builder().build()),
        )
        .unwrap();
        // Group 1: three points in the first minute (one without a latitude); group 2:
        // two in the second minute.
        let base = 1_714_521_600_000_000i64;
        type Group<'a> = (&'a [f64], &'a [Option<f64>], &'a [i64], &'a [i32]);
        let groups: [Group<'_>; 2] = [
            (
                &[-122.4, -122.4, -122.4],
                &[Some(37.8), None, Some(37.8)],
                &[base + 1_000_000, base + 2_000_000, base + 3_000_000],
                &[1, 1, 2],
            ),
            (
                &[-122.4, -122.4],
                &[Some(37.8), Some(37.8)],
                &[base + 61_000_000, base + 62_000_000],
                &[2, 2],
            ),
        ];
        for (x, y, ts, cls) in groups {
            let all = vec![1i16; x.len()];
            let y_defs: Vec<i16> = y.iter().map(|v| i16::from(v.is_some())).collect();
            let y_vals: Vec<f64> = y.iter().flatten().copied().collect();
            let mut group = writer.next_row_group().unwrap();
            let mut col = group.next_column().unwrap().unwrap();
            col.typed::<DoubleType>()
                .write_batch(x, None, None)
                .unwrap();
            col.close().unwrap();
            let mut col = group.next_column().unwrap().unwrap();
            col.typed::<DoubleType>()
                .write_batch(&y_vals, Some(&y_defs), None)
                .unwrap();
            col.close().unwrap();
            let mut col = group.next_column().unwrap().unwrap();
            col.typed::<Int64Type>()
                .write_batch(ts, Some(&all), None)
                .unwrap();
            col.close().unwrap();
            let mut col = group.next_column().unwrap().unwrap();
            col.typed::<Int32Type>()
                .write_batch(cls, Some(&all), None)
                .unwrap();
            col.close().unwrap();
            group.close().unwrap();
        }
        writer.close().unwrap();
    }

    #[test]
    fn aggregates_parquet_classes_into_timestamp_windows() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("points.parquet");
        write_points_parquet(&path);
        let (opts, _) = parse_args(
            PointCommand::Cells,
            &args(&[
                path.to_str().unwrap(),
                "-r",
                "9",
                "--lon",
                "x",
                "--lat",
                "y",
                "--value",
                "cls",
                "--kind",
                "categorical",
                "--time",
                "ts",
                "--window",
                "60",
            ]),
        )
        .unwrap();
        let mut out = Vec::new();
        let summary = run(&opts, &mut out).unwrap();
        let rows: Vec<Value> = String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(rows.len(), 2, "{rows:?}");
        let start = 1_714_521_600_000i64;
        assert_eq!(rows[0]["window_start"], start);
        assert_eq!(rows[0]["total_count"], 2.0);
        assert_eq!(rows[1]["window_start"], start + 60_000);
        assert_eq!(rows[1]["majority_class"], 2);
        assert_eq!(summary.points, 4);
        assert_eq!(summary.skipped, 1);

        // The same file through point-shares: the point without a latitude has no row.
        let (opts, _) = parse_args(
            PointCommand::Shares,
            &args(&[
                path.to_str().unwrap(),
                "-r",
                "9",
                "--lon",
                "x",
                "--lat",
                "y",
            ]),
        )
        .unwrap();
        let mut out = Vec::new();
        let summary = run(&opts, &mut out).unwrap();
        let points: Vec<u64> = String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|l| {
                serde_json::from_str::<Value>(l).unwrap()["point"]
                    .as_u64()
                    .unwrap()
            })
            .collect();
        assert_eq!(points, vec![0, 2, 3, 4]);
        assert_eq!(summary.skipped, 1);
    }

    /// WKB of the lon/lat rectangle `[w, s, e, n]`.
    fn rect_wkb([w, s, e, n]: [f64; 4]) -> Vec<u8> {
        let mut out = vec![1u8, 3, 0, 0, 0, 1, 0, 0, 0, 5, 0, 0, 0];
        for (x, y) in [(w, s), (e, s), (e, n), (w, n), (w, s)] {
            out.extend(x.to_le_bytes());
            out.extend(y.to_le_bytes());
        }
        out
    }

    /// A GeoParquet-style file: a WKB `geom` column (one null) and a `pop` column.
    fn write_polygons_parquet(path: &std::path::Path, rects: &[Option<[f64; 4]>], pop: &[f64]) {
        use parquet::data_type::{ByteArray, ByteArrayType, DoubleType};
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;
        let schema =
            parse_message_type("message tracts { optional binary geom; required double pop; }")
                .unwrap();
        let mut writer = SerializedFileWriter::new(
            File::create(path).unwrap(),
            Arc::new(schema),
            Arc::new(WriterProperties::builder().build()),
        )
        .unwrap();
        let defs: Vec<i16> = rects.iter().map(|r| i16::from(r.is_some())).collect();
        let wkb: Vec<ByteArray> = rects
            .iter()
            .flatten()
            .map(|&r| ByteArray::from(rect_wkb(r)))
            .collect();
        let mut group = writer.next_row_group().unwrap();
        let mut col = group.next_column().unwrap().unwrap();
        col.typed::<ByteArrayType>()
            .write_batch(&wkb, Some(&defs), None)
            .unwrap();
        col.close().unwrap();
        let mut col = group.next_column().unwrap().unwrap();
        col.typed::<DoubleType>()
            .write_batch(pop, None, None)
            .unwrap();
        col.close().unwrap();
        group.close().unwrap();
        writer.close().unwrap();
    }

    #[test]
    fn aggregates_parquet_polygons_by_area_share() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tracts.parquet");
        let rects = [
            Some([2.0, 48.0, 2.4, 48.3]),
            None,
            Some([2.4, 48.0, 2.8, 48.3]),
        ];
        write_polygons_parquet(&path, &rects, &[1000.0, 7.0, 250.0]);
        let file = path.to_str().unwrap();
        let (opts, _) = parse_args(
            PointCommand::Geometries,
            &args(&[file, "-r", "7", "--geometry", "geom", "--value", "pop"]),
        )
        .unwrap();
        assert_eq!(opts.geometry_weight, GeometryWeight::Fraction);
        let mut out = Vec::new();
        let summary = run(&opts, &mut out).unwrap();
        let rows: Vec<Value> = String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!((summary.points, summary.skipped), (2, 1));
        assert_eq!(summary.rows, rows.len());
        let total: f64 = rows.iter().map(|r| r["sum"].as_f64().unwrap()).sum();
        assert!((total - 1250.0).abs() < 1e-9, "{total}");

        // By area: `count` is the covered area, about 1,980 km² for the two tracts.
        let (opts, _) = parse_args(
            PointCommand::Geometries,
            &args(&[file, "-r", "7", "--geometry", "geom", "--weight-by", "area"]),
        )
        .unwrap();
        let mut out = Vec::new();
        run(&opts, &mut out).unwrap();
        let area: f64 = String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|l| {
                serde_json::from_str::<Value>(l).unwrap()["count"]
                    .as_f64()
                    .unwrap()
            })
            .sum();
        assert!((area / 1e6 - 1980.0).abs() < 1.0, "{area}");
    }

    #[test]
    fn geometries_take_their_own_options() {
        for (list, message) in [
            (
                &["t.parquet", "-r", "7", "--lon", "x"][..],
                "applies to points",
            ),
            (
                &["t.parquet", "-r", "7", "--window", "60"],
                "applies to points",
            ),
            (
                &["t.parquet", "-r", "7", "--order", "north_to_south"],
                "applies to points",
            ),
            (
                &["t.parquet", "-r", "7", "--weight-by", "volume"],
                "fraction, area or length",
            ),
            (&["-", "-r", "7"], "not stdin"),
        ] {
            let err = parse_args(PointCommand::Geometries, &args(list)).unwrap_err();
            assert!(err.to_string().contains(message), "{list:?}: {err}");
        }
        let err = parse_args(
            PointCommand::Cells,
            &args(&["p.parquet", "-r", "7", "--geometry", "g"]),
        )
        .unwrap_err();
        assert!(err.to_string().contains("applies to `geometries`"), "{err}");
        // NDJSON is not read for polygons.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tracts.ndjson");
        std::fs::write(&path, "{}\n").unwrap();
        let (opts, _) = parse_args(
            PointCommand::Geometries,
            &args(&[path.to_str().unwrap(), "-r", "7"]),
        )
        .unwrap();
        let err = run(&opts, &mut Vec::new()).unwrap_err();
        assert!(err.to_string().contains("(Geo)Parquet"), "{err}");
    }

    #[test]
    fn rejects_unusable_parquet_columns() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("points.parquet");
        write_points_parquet(&path);
        for (list, expected) in [
            (&["--lon", "nope"][..], "no column 'nope'"),
            (
                &["--lon", "x", "--lat", "y", "--value", "ts"][..],
                "only --time may be one",
            ),
        ] {
            let mut full = vec![path.to_str().unwrap(), "-r", "9"];
            full.extend_from_slice(list);
            let (opts, _) = parse_args(PointCommand::Cells, &args(&full)).unwrap();
            let err = run(&opts, &mut Vec::new()).unwrap_err().to_string();
            assert!(err.contains(expected), "expected {expected:?} in {err}");
        }
    }

    /// A Parquet file with `lon`, `lat` (DOUBLE), `class` (UINT_32, INT32), `big` (UINT_64,
    /// INT64) and `t` (INT96).
    fn write_unsigned_parquet(path: &std::path::Path, big: &[i64]) {
        use parquet::data_type::{DoubleType, Int32Type, Int64Type, Int96, Int96Type};
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;
        let schema = parse_message_type(
            "message points { required double lon; required double lat; \
             required int32 class (INTEGER(32,false)); required int64 big (INTEGER(64,false)); \
             required int96 t; }",
        )
        .unwrap();
        let mut writer = SerializedFileWriter::new(
            File::create(path).unwrap(),
            Arc::new(schema),
            Arc::new(WriterProperties::builder().build()),
        )
        .unwrap();
        let n = big.len();
        let mut group = writer.next_row_group().unwrap();
        for k in 0..2 {
            let mut col = group.next_column().unwrap().unwrap();
            let v = if k == 0 { -122.4 } else { 37.8 };
            col.typed::<DoubleType>()
                .write_batch(&vec![v; n], None, None)
                .unwrap();
            col.close().unwrap();
        }
        // 3,000,000,000 as a UINT_32 is stored as a negative INT32.
        let mut col = group.next_column().unwrap().unwrap();
        col.typed::<Int32Type>()
            .write_batch(&vec![3_000_000_000u32 as i32; n], None, None)
            .unwrap();
        col.close().unwrap();
        let mut col = group.next_column().unwrap().unwrap();
        col.typed::<Int64Type>()
            .write_batch(big, None, None)
            .unwrap();
        col.close().unwrap();
        // 2024-05-01T00:00:10Z: Julian day 2460432, 10 s of nanoseconds.
        let nanos = 10_000_000_000u64;
        let mut t = Int96::new();
        t.set_data(nanos as u32, (nanos >> 32) as u32, 2_460_432);
        let mut col = group.next_column().unwrap().unwrap();
        col.typed::<Int96Type>()
            .write_batch(&vec![t; n], None, None)
            .unwrap();
        col.close().unwrap();
        group.close().unwrap();
        writer.close().unwrap();
    }

    #[test]
    fn reads_unsigned_integers_and_int96_times() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("unsigned.parquet");
        write_unsigned_parquet(&path, &[5, 7]);
        let file = path.to_str().unwrap();
        let cli = |extra: &[&str]| {
            let mut list = vec![file, "-r", "9", "--time", "t", "--window", "60"];
            list.extend_from_slice(extra);
            let (opts, _) = parse_args(PointCommand::Cells, &args(&list)).unwrap();
            let mut out = Vec::new();
            run(&opts, &mut out).map(|_| {
                String::from_utf8(out)
                    .unwrap()
                    .lines()
                    .map(|l| serde_json::from_str::<Value>(l).unwrap())
                    .collect::<Vec<_>>()
            })
        };
        let rows = cli(&["--value", "class", "--kind", "categorical"]).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["majority_class"], 3_000_000_000i64);
        assert_eq!(rows[0]["window_start"], 1_714_521_600_000i64);
        // A UINT_64 above i64::MAX is a large weight, not a negative one, but no class.
        write_unsigned_parquet(&path, &[5, u64::MAX as i64]);
        let rows = cli(&["--weight", "big"]).unwrap();
        assert_eq!(rows[0]["count"], 5.0 + u64::MAX as f64);
        let err = cli(&["--value", "big", "--kind", "categorical"])
            .unwrap_err()
            .to_string();
        assert!(err.contains("unsigned values above"), "{err}");
    }

    #[test]
    fn lists_point_shares_with_global_point_indices() {
        let input = "{\"x\": -122.4, \"y\": 37.8, \"acc\": 300}\n{\"x\": -122.4, \"y\": 99}\n{\"x\": 2.35, \"y\": 48.85}\n";
        let (rows, summary) = run_ndjson(
            &[
                "--shares",
                "-r",
                "9",
                "--lon",
                "x",
                "--lat",
                "y",
                "--accuracy",
                "acc",
            ],
            input,
        );
        let total: f64 = rows
            .iter()
            .filter(|r| r["point"] == 0)
            .map(|r| r["fraction"].as_f64().unwrap())
            .sum();
        assert!((total - 1.0).abs() < 1e-12);
        assert!(rows.iter().filter(|r| r["point"] == 0).count() > 1);
        assert_eq!(rows.last().unwrap()["point"], 2);
        assert_eq!(rows.last().unwrap()["fraction"], 1.0);
        assert_eq!(summary.points, 2);
        assert_eq!(summary.skipped, 1);
    }

    #[test]
    fn follows_the_slowest_partition_of_a_feed() {
        // Partition 1 is read after partition 0 is far ahead.
        let input = r#"
            {"p": 0, "lon": 0, "lat": 0, "t": 5}
            {"p": 0, "lon": 0, "lat": 0, "t": 95}
            {"p": 1, "lon": 0, "lat": 0, "t": 3}
            {"p": 1, "lon": 0, "lat": 0, "t": 99}
        "#;
        let base = ["-r", "5", "--time", "t", "--window", "10"];
        let partitioned = [&base[..], &["--partition-column", "p", "--partitions", "2"]].concat();
        let (rows, summary) = run_ndjson(&base, input);
        assert_eq!((rows.len(), summary.late), (2, 1));
        assert_eq!(rows[0]["count"], 1.0);
        let (rows, summary) = run_ndjson(&partitioned, input);
        assert_eq!((rows.len(), summary.late), (2, 0));
        assert_eq!(rows[0]["count"], 2.0);

        for (list, message) in [
            (&["--partitions", "2"][..], "need --partition-column"),
            (&["--idle-timeout", "2"], "need --partition-column"),
            (&["--idle-timeout", "0"], "positive number of seconds"),
            (&["--partitions", "0"], "positive integer"),
        ] {
            let list = [&["p.ndjson"], &base[..], list].concat();
            let error = parse_args(PointCommand::Cells, &args(&list)).unwrap_err();
            assert!(error.to_string().contains(message), "{error}");
        }
        let list = ["p.ndjson", "-r", "5", "--partition-column", "p"];
        let error = parse_args(PointCommand::Cells, &args(&list)).unwrap_err();
        assert!(error.to_string().contains("need --window"), "{error}");
    }

    #[test]
    fn compact_merges_complete_sets_of_cells() {
        // Every child of one resolution-5 cell, and one cell elsewhere.
        let parent = GridKind::H3.cell_at(2.35, 48.85, 5).unwrap();
        let mut children = Vec::new();
        GridKind::H3.children_into(parent, 6, &mut children);
        let mut input = String::from("{\"lon\": 20, \"lat\": 0, \"v\": 4}\n");
        for (i, &cell) in children.iter().enumerate() {
            let (lat, lon) = GridKind::H3.center_lat_lng(cell).unwrap();
            input += &format!("{{\"lon\": {lon}, \"lat\": {lat}, \"v\": {i}}}\n");
        }
        let base = ["-r", "6", "--value", "v"];
        let (rows, _) = run_ndjson(&base, &input);
        assert_eq!(rows.len(), 8);
        let (rows, _) = run_ndjson(&[&base[..], &["--compact", "true"]].concat(), &input);
        assert_eq!(rows.len(), 2);
        let merged = rows.iter().find(|r| r["resolution"] == 5).unwrap();
        assert_eq!(
            (&merged["count"], &merged["mean"]),
            (&7.0.into(), &3.0.into())
        );
        let identical = [&base[..], &["--compact", "identical"]].concat();
        assert_eq!(run_ndjson(&identical, &input).0.len(), 8);
        let near = [&identical[..], &["--compaction-tolerance", "6"]].concat();
        assert_eq!(run_ndjson(&near, &input).0.len(), 2);
    }

    #[cfg(not(feature = "kafka"))]
    #[test]
    fn a_build_without_kafka_says_so() {
        for list in [
            &["kafka://localhost/pings", "-r", "5"][..],
            &["pings", "-r", "5", "--kafka-until-end"],
        ] {
            let error = parse_args(PointCommand::Cells, &args(list)).unwrap_err();
            assert!(error.to_string().contains("--features kafka"), "{error}");
        }
    }
}
