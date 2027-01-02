// SPDX-License-Identifier: Apache-2.0
//! RabbitMQ in a container: `tests/scripts/rabbitmq_server.sh` starts it and runs these tests.
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::io::Write as _;
use std::ops::Range;
use std::process::{Command, Stdio};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::{RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_rabbitmq::{RabbitmqQueueSource, RabbitmqSink, RabbitmqStreamSource};
use krishiv_exec::testing::standalone_task_context;
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, SystemClock, TreePool};
use krishiv_store::egress::{EgressPolicy, EgressScope, PrivateAddresses, ProviderEndpoints};
use krishiv_stream::checkpoint_file::WriterId;
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::context::StreamTaskContext;
use krishiv_stream::inbox::source::InboxSource;
use krishiv_stream::sink::StreamSink;
use krishiv_stream::source::{ReadLimit, SplitEvent, StreamSource};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, QueryId, SinkId, SourceId, SourceOffset, SplitId, TaskId};
use object_store::memory::InMemory;
use object_store::path::Path;
use tokio::task::JoinHandle;

type Offsets = BTreeMap<SplitId, SourceOffset>;

fn variable(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is set by rabbitmq_server.sh"))
}

/// Runs a command in the container, with `input` as its standard input.
fn broker(args: &[&str], input: &str) {
    let container = variable("KRISHIV_TEST_RABBITMQ_CONTAINER");
    let mut command = Command::new("docker");
    command.args(["exec", "-i", &container]).args(args);
    command.stdin(Stdio::piped()).stderr(Stdio::piped());
    let mut child = command.stdout(Stdio::null()).spawn().unwrap();
    let mut pipe = child.stdin.take().unwrap();
    pipe.write_all(input.as_bytes()).unwrap();
    drop(pipe);
    let done = child.wait_with_output().unwrap();
    let text = String::from_utf8_lossy(&done.stderr);
    assert!(done.status.success(), "{args:?}: {text}");
}

/// Declares a queue of the type `kind`: `classic`, `quorum` or `stream`. The connector declares none.
fn declare(name: &str, kind: &str) {
    let queue = format!(
        r#"{{"queues":[{{"name":"{name}","vhost":"/","durable":true,"auto_delete":false,"arguments":{{"x-queue-type":"{kind}"}}}}]}}"#
    );
    broker(&["rabbitmqctl", "import_definitions"], &queue);
}

fn delete(name: &str) {
    broker(&["rabbitmqctl", "delete_queue", name], "");
}

/// Restarts the broker; its queues and streams are durable.
fn restart() {
    let container = variable("KRISHIV_TEST_RABBITMQ_CONTAINER");
    let done = Command::new("docker")
        .args(["restart", &container])
        .output();
    assert!(done.unwrap().status.success(), "docker restart");
}

/// The options of a connection over AMQP, for a queue or a write.
fn options(more: &[(&str, &str)]) -> BTreeMap<String, String> {
    connection("amqp", "KRISHIV_TEST_RABBITMQ_PORT", more)
}

/// The options of a connection over the stream protocol.
fn stream_options(more: &[(&str, &str)]) -> BTreeMap<String, String> {
    // The broker advertises its own name and port, which are not those Docker publishes.
    let all = [&[("advertisedAddresses", "false")], more].concat();
    connection("rabbitmq-stream", "KRISHIV_TEST_RABBITMQ_STREAM_PORT", &all)
}

fn connection(scheme: &str, port: &str, more: &[(&str, &str)]) -> BTreeMap<String, String> {
    let url = format!("{scheme}://127.0.0.1:{}", variable(port));
    let common = [
        ("url", url.as_str()),
        ("tls", "false"),
        ("username", "guest"),
        ("password", "guest"),
    ];
    let all = common.iter().chain(more);
    all.map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn scope() -> EgressScope {
    let endpoints = ProviderEndpoints::default();
    let policy = EgressPolicy::new(PrivateAddresses::Allow, Vec::new(), endpoints);
    Arc::new(policy).scope(Vec::<String>::new())
}

/// The context of the one sink task. Static, as its runtimes must not be dropped in a test's own.
static TASK: LazyLock<StreamTaskContext> = LazyLock::new(|| StreamTaskContext {
    query: QueryId(1),
    task: TaskId {
        fragment: 0,
        partition: 0,
    },
    generation: 0,
    writer: WriterId([1; 16]),
    conf: Arc::default(),
    key_groups: 0..1,
    released: krishiv_stream::ReleasedThrough::default(),
    first_epoch: krishiv_types::stream::EpochId(0),
    exec: standalone_task_context().unwrap(),
});

fn numbered(numbers: Range<usize>) -> Vec<String> {
    numbers.map(|n| format!("v{n:05}")).collect()
}

fn rows(values: Vec<String>) -> Batch {
    let schema = Schema::new(vec![Field::new("value", DataType::Utf8, false)]);
    let column = Arc::new(StringArray::from(values));
    Batch::new(RecordBatch::try_new(Arc::new(schema), vec![column]).unwrap())
}

/// Sends through the default exchange, so to the queue or stream named `key`.
async fn write(key: &str, values: Vec<String>) {
    let all = [("routingKey", key)];
    let sink = RabbitmqSink::try_new(SinkId::parse("s").unwrap(), &options(&all), scope()).unwrap();
    let mut writer = sink.writer(&TASK).unwrap();
    writer.write(&rows(values)).await.unwrap();
    writer.prepare(EpochId(0)).await.unwrap();
}

/// One run of a query. Dropping it is a crash.
struct Run {
    source: InboxSource,
    lanes: Vec<JoinHandle<KrishivError>>,
}

impl Drop for Run {
    fn drop(&mut self) {
        for lane in &self.lanes {
            lane.abort();
        }
    }
}

async fn run(root: &CheckpointRoot, more: &[(&str, &str)]) -> Run {
    let source = RabbitmqQueueSource {
        id: SourceId(1),
        root: root.clone(),
        generation: 1,
        writer: WriterId([1; 16]),
        clock: Arc::new(SystemClock::new()),
    };
    let all = [&[("inboxMaxDelay", "50")], more].concat();
    let opened = source.open(&options(&all), scope(), &Offsets::new()).await;
    let (source, lanes) = opened.unwrap();
    let lanes = lanes.into_iter().map(|lane| {
        let config = MemoryConfig {
            limit: Some(256 << 20),
            ..MemoryConfig::default()
        };
        let pool: Arc<dyn MemoryPool> = TreePool::new(&config);
        let query = pool.child("q", None);
        let id = query.register("receiver", None);
        tokio::spawn(lane.run(Reservation::new(query, id)))
    });
    let lanes = lanes.collect();
    Run { source, lanes }
}

fn checkpoint() -> CheckpointRoot {
    CheckpointRoot::new(Arc::new(InMemory::new()), Path::from("ckpt"))
}

/// The payloads of `source` from `start` to the end of now, in the order read, and that end.
async fn read<S: StreamSource>(source: &S, start: &Offsets) -> (Vec<String>, Offsets) {
    let end = source.latest_offset(start, &ReadLimit::All).await.unwrap();
    let mut found = Vec::new();
    for (split, to) in &end {
        let from = start[split].clone();
        let units = source.read_units(split.clone(), from, Some(to.clone()));
        for unit in units.await.unwrap() {
            let mut reader = source.reader(unit).await.unwrap();
            loop {
                match reader.next().await.unwrap() {
                    SplitEvent::Data(batch) => {
                        let values = batch.data().column(0).as_binary_view().iter();
                        let texts = values.map(|v| String::from_utf8(v.unwrap().to_vec()));
                        found.extend(texts.map(Result::unwrap));
                    }
                    SplitEvent::End => break,
                    _ => {}
                }
            }
        }
    }
    (found, end)
}

async fn starts<S: StreamSource>(source: &S) -> Offsets {
    let mut start = Offsets::new();
    for split in source.splits().await.unwrap() {
        let offset = source.initial_offset(split.clone(), true).await;
        start.insert(split, offset.unwrap());
    }
    start
}

impl Run {
    /// Waits until the inbox has each of `wanted`.
    async fn holds(&self, wanted: &[String]) {
        let wanted: BTreeSet<&String> = wanted.iter().collect();
        let mut count = 0;
        for _ in 0..600 {
            let (mut found, _) = read(&self.source, &starts(&self.source).await).await;
            found.sort();
            // A message may come twice; one that was not published may not come at all.
            if found.iter().collect::<BTreeSet<_>>() == wanted {
                return;
            }
            count = found.len();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("{count} messages came, not the {} published", wanted.len());
    }
}

/// One at a time: the tests restart the broker.
#[tokio::test]
#[ignore = "needs RabbitMQ in Docker: tests/scripts/rabbitmq_server.sh"]
async fn messages_of_a_queue_survive_restarts() {
    for (name, kind, receivers) in [("one", "classic", "1"), ("two", "quorum", "3")] {
        declare(name, kind);
        let reading = [("queue", name), ("receivers", receivers)];
        let root = checkpoint();

        let first = run(&root, &reading).await;
        write(name, numbered(0..500)).await;
        first.holds(&numbered(0..500)).await;
        drop(first);

        // Sent while the query is away, over a restart of the broker.
        write(name, numbered(500..1000)).await;
        restart();
        let second = run(&root, &reading).await;
        second.holds(&numbered(0..1000)).await;

        // A restart of the broker under a running query.
        restart();
        write(name, numbered(1000..1500)).await;
        second.holds(&numbered(0..1500)).await;
    }
}

#[tokio::test]
#[ignore = "needs RabbitMQ in Docker: tests/scripts/rabbitmq_server.sh"]
async fn a_message_without_a_queue_fails_the_write() {
    let options = options(&[("routingKey", "nowhere")]);
    let sink = RabbitmqSink::try_new(SinkId::parse("s").unwrap(), &options, scope()).unwrap();
    let mut writer = sink.writer(&TASK).unwrap();
    let written = writer.write(&rows(numbered(0..10))).await;
    let error = match written {
        Ok(()) => writer.prepare(EpochId(0)).await.unwrap_err(),
        Err(error) => error,
    };
    let class = error.error_class();
    assert_eq!(class, ErrorClass::KrishivRabbitmqClientError);
}

#[tokio::test]
#[ignore = "needs RabbitMQ in Docker: tests/scripts/rabbitmq_server.sh"]
async fn a_stream_is_read_once_in_order_over_restarts() {
    declare("events", "stream");
    let options = stream_options(&[("stream", "events"), ("startingOffsets", "earliest")]);
    let open = || RabbitmqStreamSource::try_new(SourceId(1), &options, scope()).unwrap();
    let first = open();
    let start = starts(&first).await;
    write("events", numbered(0..5_000)).await;
    let (found, position) = read(&first, &start).await;
    assert_eq!(found, numbered(0..5_000));

    // A new process goes on where the checkpoint of the old one ends.
    write("events", numbered(5_000..6_000)).await;
    restart();
    let second = open();
    let (found, position) = read(&second, &position).await;
    assert_eq!(found, numbered(5_000..6_000));

    // The source's connection breaks.
    restart();
    write("events", numbered(6_000..7_000)).await;
    let (found, position) = read(&second, &position).await;
    assert_eq!(found, numbered(6_000..7_000));
    let (found, _) = read(&second, &position).await;
    assert!(found.is_empty(), "{} rows", found.len());

    delete("events");
    declare("events", "stream");
    // A replica gets the reconnect time to catch up before the loss is reported.
    let short = [("stream", "events"), ("reconnectTimeoutMs", "3000")];
    let third =
        RabbitmqStreamSource::try_new(SourceId(1), &stream_options(&short), scope()).unwrap();
    let error = third.latest_offset(&position, &ReadLimit::All).await;
    let class = error.unwrap_err().error_class();
    assert_eq!(class, ErrorClass::KrishivStreamSourceDataLoss);
}

#[tokio::test]
#[ignore = "needs RabbitMQ in Docker: tests/scripts/rabbitmq_server.sh"]
async fn a_super_stream_is_one_split_per_partition() {
    let add = ["rabbitmq-streams", "add_super_stream", "clicks"];
    broker(&[&add[..], &["--partitions", "3"]].concat(), "");
    let reading = [("superStream", "clicks"), ("startingOffsets", "earliest")];
    let source =
        RabbitmqStreamSource::try_new(SourceId(1), &stream_options(&reading), scope()).unwrap();
    let start = starts(&source).await;
    assert_eq!(start.len(), 3);
    for n in 0..3 {
        write(&format!("clicks-{n}"), numbered(n * 100..n * 100 + 100)).await;
    }
    let (mut found, _) = read(&source, &start).await;
    found.sort();
    assert_eq!(found, numbered(0..300));
}
