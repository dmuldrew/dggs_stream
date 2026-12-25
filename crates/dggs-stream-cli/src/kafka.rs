//! Points from a Kafka topic (feature `kafka`, which builds the C library librdkafka).
//!
//! Every partition of the topic is read, or the ones asked for, and each message's value is
//! one JSON object. The reader joins no consumer group and commits no offsets: a restart
//! reads from [`Start`] again, so what it wrote is written again. For results that survive
//! a restart exactly once, keep the offsets with the output (see
//! `examples/streaming/kafka_microbatch.py`).

use std::fs;
use std::ops::Range;
use std::time::{Duration, Instant};

use dggs_stream_core::columnar::RecordBatch;
use dggs_stream_core::error::{DggsStreamError, Result};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::{Message, Offset, TopicPartitionList};

use crate::input::{append_partitions, invalid, parse_batch, At, Wanted, BATCH_ROWS};

/// How long a read waits for a message before it hands over an empty batch, which lets
/// windows close when partitions fall idle.
const IDLE_POLL: Duration = Duration::from_millis(500);

/// A batch is handed over this long after its first message, full or not.
const MAX_BATCH_WAIT: Duration = Duration::from_millis(500);

const METADATA_TIMEOUT: Duration = Duration::from_secs(30);

fn kafka_error(e: impl std::fmt::Display) -> DggsStreamError {
    invalid(format!("Kafka: {e}"))
}

/// Where reading starts in each partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Start {
    /// The first message kept.
    Earliest,
    /// After the last message there is.
    #[default]
    Latest,
}

/// What to read, from `kafka://broker[:port][,broker...]/topic` and the `--kafka-*` flags.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct KafkaSource {
    pub brokers: String,
    pub topic: String,
    /// The partitions to read; empty for all.
    pub partitions: Vec<i32>,
    pub start: Start,
    /// Stop at the end of every partition instead of waiting for more.
    pub until_end: bool,
    /// librdkafka settings, from a file of `key=value` lines.
    pub settings: Vec<(String, String)>,
}

/// Read librdkafka settings: `key=value` lines; blank lines and `#` comments are skipped.
pub fn read_settings(path: &str) -> Result<Vec<(String, String)>> {
    let text = fs::read_to_string(path)?;
    let mut settings = Vec::new();
    for (index, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (key, value) = line.split_once('=').ok_or_else(|| {
            // Not the line itself: it may hold a password.
            invalid(format!("{path}: line {} is not key=value", index + 1))
        })?;
        settings.push((key.trim().to_owned(), value.trim().to_owned()));
    }
    Ok(settings)
}

/// Messages of a topic as points.
pub(crate) struct KafkaPoints {
    consumer: BaseConsumer,
    wanted: Vec<Wanted>,
    /// Partitions not yet at their end, when reading stops there.
    unfinished: Option<Vec<i32>>,
    partitions: usize,
}

impl KafkaPoints {
    pub(crate) fn open(source: &KafkaSource, wanted: Vec<Wanted>) -> Result<Self> {
        let mut config = ClientConfig::new();
        // Required by the client, though no group is joined.
        config.set("group.id", "dggs-stream-cli");
        for (key, value) in &source.settings {
            config.set(key, value);
        }
        config
            .set("bootstrap.servers", &source.brokers)
            .set("enable.auto.commit", "false")
            .set("enable.partition.eof", source.until_end.to_string());
        let consumer: BaseConsumer = config.create().map_err(kafka_error)?;
        let metadata = consumer
            .fetch_metadata(Some(&source.topic), METADATA_TIMEOUT)
            .map_err(kafka_error)?;
        let present: Vec<i32> = metadata
            .topics()
            .iter()
            .filter(|t| t.name() == source.topic && t.error().is_none())
            .flat_map(|t| t.partitions().iter().map(|p| p.id()))
            .collect();
        if present.is_empty() {
            return Err(invalid(format!(
                "Kafka: no topic '{}' at {}",
                source.topic, source.brokers
            )));
        }
        let partitions = if source.partitions.is_empty() {
            present
        } else {
            if let Some(p) = source.partitions.iter().find(|p| !present.contains(p)) {
                return Err(invalid(format!(
                    "Kafka: topic '{}' has no partition {p}; it has {}",
                    source.topic,
                    present.len()
                )));
            }
            source.partitions.clone()
        };
        let offset = match source.start {
            Start::Earliest => Offset::Beginning,
            Start::Latest => Offset::End,
        };
        let mut assignment = TopicPartitionList::with_capacity(partitions.len());
        for &p in &partitions {
            assignment
                .add_partition_offset(&source.topic, p, offset)
                .map_err(kafka_error)?;
        }
        consumer.assign(&assignment).map_err(kafka_error)?;
        Ok(Self {
            consumer,
            wanted,
            partitions: partitions.len(),
            unfinished: source.until_end.then_some(partitions),
        })
    }

    /// How many partitions are read.
    pub(crate) fn partitions(&self) -> usize {
        self.partitions
    }

    /// The messages that have arrived, up to [`BATCH_ROWS`]; an empty batch when none came
    /// for a while, and `None` at the end when reading stops there.
    pub(crate) fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        let mut text: Vec<u8> = Vec::new();
        let mut rows: Vec<(Range<usize>, At)> = Vec::new();
        let mut partitions: Vec<i64> = Vec::new();
        let mut deadline = Instant::now() + IDLE_POLL;
        while rows.len() < BATCH_ROWS {
            if self.unfinished.as_ref().is_some_and(Vec::is_empty) {
                break;
            }
            let wait = deadline.saturating_duration_since(Instant::now());
            match self.consumer.poll(wait) {
                None => break,
                Some(Ok(message)) => {
                    // A message without a value (a tombstone) is no point.
                    let Some(payload) = message.payload() else {
                        continue;
                    };
                    if rows.is_empty() {
                        deadline = Instant::now() + MAX_BATCH_WAIT;
                    }
                    let start = text.len();
                    text.extend_from_slice(payload);
                    let (partition, offset) = (message.partition(), message.offset());
                    rows.push((start..text.len(), At::Message { partition, offset }));
                    partitions.push(i64::from(partition));
                    if let Some(unfinished) = &mut self.unfinished {
                        // More came after an end was reported.
                        if !unfinished.contains(&partition) {
                            unfinished.push(partition);
                        }
                    }
                }
                Some(Err(KafkaError::PartitionEOF(partition))) => {
                    if let Some(unfinished) = &mut self.unfinished {
                        unfinished.retain(|&p| p != partition);
                    }
                }
                Some(Err(e)) if is_transient(&e) => eprintln!("dggs-stream-cli: Kafka: {e}"),
                Some(Err(e)) => return Err(kafka_error(e)),
            }
        }
        if rows.is_empty() && self.unfinished.as_ref().is_some_and(Vec::is_empty) {
            return Ok(None);
        }
        let batch = parse_batch(&self.wanted, &text, &rows)?;
        append_partitions(batch, partitions).map(Some)
    }
}

/// An error the client recovers from by itself.
fn is_transient(e: &KafkaError) -> bool {
    matches!(
        e.rdkafka_error_code(),
        Some(
            RDKafkaErrorCode::BrokerTransportFailure
                | RDKafkaErrorCode::AllBrokersDown
                | RDKafkaErrorCode::OperationTimedOut
                | RDKafkaErrorCode::Resolve
        )
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::points::{parse_args, run, PointCommand};
    use rdkafka::mocking::MockCluster;
    use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
    use serde_json::Value;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    /// Runs `points` to the end of topic `pings`, of a broker that librdkafka mocks.
    fn run_topic(brokers: &str, list: &[&str]) -> Result<(Vec<Value>, u64)> {
        let topic = format!("kafka://{brokers}/pings");
        let list = [&[topic.as_str(), "--kafka-until-end"], list].concat();
        let (opts, _) = parse_args(PointCommand::Cells, &args(&list))?;
        let mut out = Vec::new();
        let summary = run(&opts, &mut out)?;
        let rows = String::from_utf8(out).unwrap();
        let rows = rows.lines().map(|l| serde_json::from_str(l).unwrap());
        Ok((rows.collect(), summary.late))
    }

    #[test]
    fn reads_every_partition_of_a_topic_to_its_end() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("pings", 3, 1).unwrap();
        let brokers = cluster.bootstrap_servers();
        let producer: BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .create()
            .unwrap();
        let send = |partition: i32, payload: Option<&str>| {
            let mut record = BaseRecord::<(), str>::to("pings").partition(partition);
            if let Some(payload) = payload {
                record = record.payload(payload);
            }
            producer.send(record).map_err(|e| e.0).unwrap();
        };
        // Each partition covers the same 300 seconds, so reading one before another would
        // make points late without a watermark per partition. The third is empty.
        for i in 0..300 {
            for p in 0..2 {
                let ping = format!("{{\"lon\": 0, \"lat\": 0, \"t\": {i}}}");
                send(p, Some(&ping));
            }
        }
        send(0, None);
        producer.flush(Duration::from_secs(20)).unwrap();

        let windows = ["-r", "5", "--time", "t", "--window", "60"];
        let earliest = [&windows[..], &["--kafka-from", "earliest"]].concat();
        let (rows, late) = run_topic(&brokers, &earliest).unwrap();
        assert_eq!((rows.len(), late), (5, 0));
        assert!(rows.iter().all(|r| r["count"] == 120.0), "{rows:?}");
        // One partition, and only what comes after the end.
        let one = [&earliest[..], &["--kafka-partitions", "1"]].concat();
        let (rows, _) = run_topic(&brokers, &one).unwrap();
        assert!(rows.len() == 5 && rows.iter().all(|r| r["count"] == 60.0));
        let (rows, _) = run_topic(&brokers, &windows).unwrap();
        assert!(rows.is_empty());

        // Bad messages and requests are named.
        let missing = [&earliest[..], &["--kafka-partitions", "7"]].concat();
        let error = run_topic(&brokers, &missing).unwrap_err().to_string();
        assert!(error.contains("no partition 7"), "{error}");
        send(1, Some("{\"lon\": 0"));
        producer.flush(Duration::from_secs(20)).unwrap();
        let error = run_topic(&brokers, &one).unwrap_err().to_string();
        assert!(
            error.contains("Kafka message 300 of partition 1"),
            "{error}"
        );
    }

    #[test]
    fn reads_every_compression() {
        for codec in ["none", "gzip", "snappy", "lz4", "zstd"] {
            let cluster = MockCluster::new(1).unwrap();
            cluster.create_topic("pings", 1, 1).unwrap();
            let brokers = cluster.bootstrap_servers();
            let producer: BaseProducer = ClientConfig::new()
                .set("bootstrap.servers", &brokers)
                .set("compression.type", codec)
                .set("linger.ms", "100")
                .create()
                .unwrap();
            for _ in 0..200 {
                let ping = BaseRecord::<(), str>::to("pings").payload(r#"{"lon": 0, "lat": 0}"#);
                producer.send(ping).map_err(|e| e.0).unwrap();
            }
            producer.flush(Duration::from_secs(20)).unwrap();
            let args = ["-r", "5", "--kafka-from", "earliest"];
            let (rows, _) = run_topic(&brokers, &args).unwrap();
            assert_eq!(rows.len(), 1, "{codec}");
            assert_eq!(rows[0]["count"], 200.0, "{codec}");
        }
    }

    #[test]
    fn addresses_and_settings_are_checked() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("client.properties");
        fs::write(
            &path,
            "# comment\n\nsecurity.protocol = plaintext\nsecret\n",
        )
        .unwrap();
        let error = read_settings(path.to_str().unwrap()).unwrap_err();
        let error = error.to_string();
        assert!(error.contains("line 4 is not key=value"), "{error}");
        assert!(!error.contains("secret"), "{error}");
        fs::write(&path, "# comment\n\nsecurity.protocol = plaintext\n").unwrap();
        assert_eq!(
            read_settings(path.to_str().unwrap()).unwrap(),
            [("security.protocol".to_owned(), "plaintext".to_owned())]
        );
        for (list, message) in [
            (&["kafka://b:9092", "-r", "5"][..], "kafka://broker"),
            (&["kafka:///pings", "-r", "5"], "kafka://broker"),
            (
                &["p.ndjson", "-r", "5", "--kafka-until-end"],
                "needs a kafka://",
            ),
            (
                &["kafka://b/t", "-r", "5", "--kafka-partitions", "a"],
                "partition numbers",
            ),
            (
                &["kafka://b/t", "-r", "5", "--partitions", "4"],
                "partitions are known",
            ),
        ] {
            let error = parse_args(PointCommand::Cells, &args(list)).unwrap_err();
            assert!(error.to_string().contains(message), "{list:?}: {error}");
        }
    }
}
