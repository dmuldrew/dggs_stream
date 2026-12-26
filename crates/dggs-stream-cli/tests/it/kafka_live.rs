//! `dggs-stream-cli points kafka://...` against a real broker, which librdkafka's mock cannot
//! stand in for: compressed batches, transactions, retention and a broker that restarts.
//!
//! Set `DGGS_TEST_KAFKA_BOOTSTRAP` to a broker's address, and `DGGS_TEST_KAFKA_CONTAINER` to
//! its Docker container for the restart (see docs/testing.md).

use std::io::{BufRead, BufReader};
use std::process::{Child, ChildStdout, Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver};
use std::time::{Duration, Instant};

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use rdkafka::{Offset, TopicPartitionList};
use serde_json::Value;

const WAIT: Duration = Duration::from_secs(30);

/// Drives one future of the admin client, whose own thread wakes it.
fn block_on<F: std::future::Future>(future: F) -> F::Output {
    struct Unpark(std::thread::Thread);
    impl std::task::Wake for Unpark {
        fn wake(self: std::sync::Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = std::sync::Arc::new(Unpark(std::thread::current())).into();
    let mut context = std::task::Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    loop {
        match future.as_mut().poll(&mut context) {
            std::task::Poll::Ready(output) => return output,
            std::task::Poll::Pending => std::thread::park_timeout(Duration::from_millis(100)),
        }
    }
}

/// A topic of one test, deleted at its end.
struct Topic {
    brokers: String,
    name: String,
    admin: AdminClient<DefaultClientContext>,
}

impl Topic {
    fn new(partitions: i32) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let brokers = std::env::var("DGGS_TEST_KAFKA_BOOTSTRAP")
            .expect("set DGGS_TEST_KAFKA_BOOTSTRAP to a Kafka broker");
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
        let name = format!("dggs-cli-test-{now}-{id}");
        let admin: AdminClient<_> = ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .create()
            .unwrap();
        let topic = NewTopic::new(&name, partitions, TopicReplication::Fixed(1));
        let created = block_on(admin.create_topics([&topic], &AdminOptions::new())).unwrap();
        assert!(created.iter().all(Result::is_ok), "{created:?}");
        Self {
            brokers,
            name,
            admin,
        }
    }

    fn producer(&self, settings: &[(&str, &str)]) -> BaseProducer {
        let mut config = ClientConfig::new();
        config.set("bootstrap.servers", &self.brokers);
        // Keeps a partition's order when a batch is retried: points out of order would be late.
        config.set("enable.idempotence", "true");
        for (key, value) in settings {
            config.set(*key, *value);
        }
        config.create().unwrap()
    }

    /// Sends a point at each of `seconds` to every one of `partitions`.
    fn send(
        &self,
        producer: &BaseProducer,
        partitions: std::ops::Range<i32>,
        seconds: std::ops::Range<i64>,
    ) {
        for t in seconds {
            for p in partitions.clone() {
                let point = format!("{{\"lon\": 0, \"lat\": 0, \"t\": {t}}}");
                let record = BaseRecord::<(), str>::to(&self.name).partition(p);
                producer
                    .send(record.payload(&point))
                    .map_err(|e| e.0)
                    .unwrap();
            }
        }
        producer.flush(WAIT).unwrap();
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_dggs-stream-cli"));
        command
            .arg("points")
            .arg(format!("kafka://{}/{}", self.brokers, self.name))
            .args(["-r", "5", "--time", "t", "--window", "60"])
            .args(args);
        command
    }

    /// Reads the topic from its first message to its end.
    fn replay(&self) -> Output {
        self.command(&["--kafka-from", "earliest", "--kafka-until-end"])
            .output()
            .unwrap()
    }

    /// `(window start in seconds, count)` of a replay's rows.
    fn replayed(&self) -> Vec<(i64, f64)> {
        let out = self.replay();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{stderr}");
        let text = String::from_utf8(out.stdout).unwrap();
        text.lines().map(window).collect()
    }
}

impl Drop for Topic {
    fn drop(&mut self) {
        let _ = block_on(
            self.admin
                .delete_topics(&[&self.name], &AdminOptions::new()),
        );
    }
}

fn window(line: &str) -> (i64, f64) {
    let row: Value = serde_json::from_str(line).unwrap();
    (
        row["window_start"].as_i64().unwrap() / 1000,
        row["count"].as_f64().unwrap(),
    )
}

/// A live `points` run, killed at the end of its test.
struct Live {
    child: Child,
    lines: Receiver<String>,
}

impl Live {
    fn start(mut command: Command) -> Self {
        let mut child = command.stdout(Stdio::piped()).spawn().unwrap();
        let out: ChildStdout = child.stdout.take().unwrap();
        let (send, lines) = channel();
        std::thread::spawn(move || {
            for line in BufReader::new(out).lines() {
                if send.send(line.unwrap()).is_err() {
                    break;
                }
            }
        });
        Self { child, lines }
    }

    /// The next `count` windows written, each of one cell.
    fn windows(&self, count: usize) -> Vec<(i64, f64)> {
        let line = || self.lines.recv_timeout(WAIT).expect("a closed window");
        (0..count).map(|_| window(&line())).collect()
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
#[ignore = "requires a Kafka broker (DGGS_TEST_KAFKA_BOOTSTRAP)"]
fn replays_compressed_topics() {
    for codec in ["gzip", "snappy", "lz4", "zstd"] {
        let topic = Topic::new(2);
        let settings = [("compression.type", codec), ("linger.ms", "50")];
        topic.send(&topic.producer(&settings), 0..2, 0..120);
        assert_eq!(topic.replayed(), [(0, 120.0), (60, 120.0)], "{codec}");
    }
}

/// Transactions end in a marker that takes an offset and is no message, so a replay has to
/// stop at an end it never reads a message of.
#[test]
#[ignore = "requires a Kafka broker (DGGS_TEST_KAFKA_BOOTSTRAP)"]
fn replays_committed_transactions_only() {
    let topic = Topic::new(2);
    let producer = topic.producer(&[("transactional.id", &topic.name)]);
    producer.init_transactions(WAIT).unwrap();
    for (seconds, commit) in [
        (0..60, true),
        (0..60, false),
        (60..120, true),
        (0..60, false),
    ] {
        producer.begin_transaction().unwrap();
        topic.send(&producer, 0..2, seconds);
        if commit {
            producer.commit_transaction(WAIT).unwrap();
        } else {
            producer.abort_transaction(WAIT).unwrap();
        }
    }
    assert_eq!(topic.replayed(), [(0, 120.0), (60, 120.0)]);
}

#[test]
#[ignore = "requires a Kafka broker (DGGS_TEST_KAFKA_BOOTSTRAP)"]
fn replays_from_the_first_message_kept() {
    let topic = Topic::new(2);
    topic.send(&topic.producer(&[]), 0..2, 0..120);
    // Partition 0 keeps its second minute, partition 1 nothing.
    let mut expired = TopicPartitionList::new();
    for (partition, offset) in [(0, 60), (1, 120)] {
        expired
            .add_partition_offset(&topic.name, partition, Offset::Offset(offset))
            .unwrap();
    }
    block_on(topic.admin.delete_records(&expired, &AdminOptions::new())).unwrap();
    assert_eq!(topic.replayed(), [(60, 60.0)]);
}

/// A live reader starts after the messages there are, and writes a window once every
/// partition has passed it.
#[test]
#[ignore = "requires a Kafka broker (DGGS_TEST_KAFKA_BOOTSTRAP)"]
fn follows_a_topic_from_its_end() {
    let topic = Topic::new(2);
    let producer = topic.producer(&[]);
    topic.send(&producer, 0..2, 0..60);
    let live = Live::start(topic.command(&[]));
    // Until the reader is at the end of both partitions, what is sent may precede it: send
    // whole windows until one comes back.
    let started = Instant::now();
    let mut minute = 1;
    let first = loop {
        topic.send(&producer, 0..2, minute * 60..(minute + 1) * 60);
        minute += 1;
        if let Ok(line) = live.lines.recv_timeout(Duration::from_secs(1)) {
            break window(&line);
        }
        assert!(started.elapsed() < WAIT, "no window was written");
    };
    assert!(
        first.0 >= 60,
        "read a message from before the start: {first:?}"
    );
    // From then on, every window is written once, and whole.
    let mut next = first.0 / 60 + 1;
    while next < minute - 1 {
        assert_eq!(live.windows(1), [(next * 60, 120.0)]);
        next += 1;
    }
    // Partition 0 alone closes nothing.
    topic.send(&producer, 0..1, minute * 60..(minute + 3) * 60);
    let early = live.lines.recv_timeout(Duration::from_secs(2));
    assert!(early.is_err(), "{early:?}");
    topic.send(&producer, 1..2, minute * 60..(minute + 3) * 60);
    let expected: Vec<_> = (next..minute + 2).map(|m| (m * 60, 120.0)).collect();
    assert_eq!(live.windows(expected.len()), expected);
}

#[test]
#[ignore = "requires a Kafka broker in Docker (DGGS_TEST_KAFKA_CONTAINER)"]
fn reads_on_after_the_broker_restarts() {
    let container = std::env::var("DGGS_TEST_KAFKA_CONTAINER")
        .expect("set DGGS_TEST_KAFKA_CONTAINER to the broker's container");
    let topic = Topic::new(2);
    let producer = topic.producer(&[]);
    topic.send(&producer, 0..2, 0..90);
    let live = Live::start(topic.command(&["--kafka-from", "earliest"]));
    assert_eq!(live.windows(1), [(0, 120.0)]);
    // The second minute is half read: it must be neither lost nor counted twice.
    let restarted = Command::new("docker")
        .args(["restart", &container])
        .stdout(Stdio::null())
        .status()
        .unwrap();
    assert!(restarted.success());
    topic.send(&producer, 0..2, 90..180);
    assert_eq!(live.windows(1), [(60, 120.0)]);
}
