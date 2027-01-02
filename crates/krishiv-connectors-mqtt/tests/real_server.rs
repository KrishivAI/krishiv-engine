// SPDX-License-Identifier: Apache-2.0
//! Mosquitto in a container: `tests/scripts/mqtt_server.sh` starts it and runs these tests.
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::collections::BTreeMap;
use std::ops::Range;
use std::process::Command;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::{RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_mqtt::{MqttSink, MqttSource};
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
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is set by mqtt_server.sh"))
}

fn docker(args: &[&str]) {
    let done = Command::new("docker").args(args).output().unwrap();
    let text = String::from_utf8_lossy(&done.stderr);
    assert!(done.status.success(), "docker {args:?}: {text}");
}

/// Restarts the broker; it stores its sessions.
fn restart() {
    docker(&["restart", &variable("KRISHIV_TEST_MQTT_CONTAINER")]);
}

/// Connects with a client id and a clean start, which deletes its session.
fn forget(client: &str) {
    let container = variable("KRISHIV_TEST_MQTT_CONTAINER");
    let port = variable("KRISHIV_TEST_MQTT_PORT");
    let args = [
        "mosquitto_sub",
        "-p",
        &port,
        "-i",
        client,
        "-t",
        "none",
        "-E",
    ];
    docker(&[&["exec", container.as_str()], &args[..]].concat());
}

fn options(more: &[(&str, &str)]) -> BTreeMap<String, String> {
    let url = format!("mqtt://127.0.0.1:{}", variable("KRISHIV_TEST_MQTT_PORT"));
    let common = [("url", url.as_str()), ("tls", "false")];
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
    writer: krishiv_stream::checkpoint_file::WriterId([1; 16]),
    conf: Arc::default(),
    key_groups: 0..1,
    released: krishiv_stream::ReleasedThrough::default(),
    first_epoch: krishiv_types::stream::EpochId(0),
    exec: standalone_task_context().unwrap(),
});

fn numbered(numbers: Range<usize>) -> Vec<String> {
    numbers.map(|n| format!("v{n:05}")).collect()
}

async fn write(topic: &str, more: &[(&str, &str)], values: Vec<String>) {
    let all = [&[("topic", topic)], more].concat();
    let sink = MqttSink::try_new(SinkId::parse("s").unwrap(), &options(&all), scope()).unwrap();
    let schema = Schema::new(vec![Field::new("value", DataType::Utf8, false)]);
    let column = Arc::new(StringArray::from(values));
    let rows = Batch::new(RecordBatch::try_new(Arc::new(schema), vec![column]).unwrap());
    let mut writer = sink.writer(&TASK).unwrap();
    writer.write(&rows).await.unwrap();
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

async fn run(query: &str, root: &CheckpointRoot, more: &[(&str, &str)]) -> Run {
    let source = MqttSource {
        id: SourceId(1),
        query: query.to_owned(),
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

impl Run {
    /// The payloads in the inbox, sorted.
    async fn payloads(&self) -> Vec<String> {
        let mut start = Offsets::new();
        for split in self.source.splits().await.unwrap() {
            let offset = self.source.initial_offset(split.clone(), true).await;
            start.insert(split, offset.unwrap());
        }
        let end = self.source.latest_offset(&start, &ReadLimit::All).await;
        let mut found = Vec::new();
        for (split, to) in end.unwrap() {
            let from = start[&split].clone();
            let units = self.source.read_units(split, from, Some(to)).await;
            for unit in units.unwrap() {
                let mut reader = self.source.reader(unit).await.unwrap();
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
        found.sort();
        found
    }

    /// Waits until the inbox has each of `wanted`; returns all it has, with repeats.
    async fn holds(&self, wanted: &[String]) -> Vec<String> {
        for _ in 0..600 {
            let found = self.payloads().await;
            if wanted.iter().all(|v| found.binary_search(v).is_ok()) {
                return found;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let found = self.payloads().await.len();
        panic!("{found} messages came, not the {} published", wanted.len());
    }

    /// Publishes until a message arrives, so that the subscription exists.
    async fn subscribed(&self, topic: &str) {
        for _ in 0..100 {
            write(topic, &[], vec!["probe".to_owned()]).await;
            tokio::time::sleep(Duration::from_millis(200)).await;
            if !self.payloads().await.is_empty() {
                return;
            }
        }
        panic!("no message came");
    }
}

/// One test, as its steps share the broker and restart it.
#[tokio::test]
#[ignore = "needs Mosquitto in Docker: tests/scripts/mqtt_server.sh"]
async fn messages_survive_restarts_and_a_lost_session_is_reported() {
    for (name, version, qos) in [("a", "5", "1"), ("b", "5", "2"), ("c", "3.1.1", "1")] {
        let topic = format!("{name}/1");
        let filter = format!("{name}/+");
        let link = [("protocolVersion", version), ("qos", qos)];
        let reading = [&[("topics", filter.as_str())], &link[..]].concat();
        let root = checkpoint();

        let first = run(name, &root, &reading).await;
        first.subscribed(&topic).await;
        write(&topic, &link, numbered(0..500)).await;
        first.holds(&numbered(0..500)).await;
        drop(first);

        // Published while the query is away, over a restart of the broker.
        write(&topic, &link, numbered(500..1000)).await;
        restart();
        let second = run(name, &root, &reading).await;
        second.holds(&numbered(0..1000)).await;

        // A restart of the broker under a running query.
        restart();
        write(&topic, &link, numbered(1000..1500)).await;
        second.holds(&numbered(0..1500)).await;
        drop(second);

        tokio::time::sleep(Duration::from_millis(500)).await;
        forget(&format!("krishiv-{name}-1-0"));
        let mut third = run(name, &root, &reading).await;
        let lane = third.lanes.remove(0);
        let error = tokio::time::timeout(Duration::from_secs(30), lane).await;
        let class = error.unwrap().unwrap().error_class();
        assert_eq!(class, ErrorClass::KrishivStreamSourceDataLoss, "{name}");
    }
}

#[tokio::test]
#[ignore = "needs Mosquitto in Docker: tests/scripts/mqtt_server.sh"]
async fn receivers_share_the_messages() {
    let root = checkpoint();
    let reading = [("topics", "shared/#"), ("receivers", "3")];
    let first = run("shared", &root, &reading).await;
    first.subscribed("shared/1").await;
    write("shared/1", &[], numbered(0..600)).await;
    first.holds(&numbered(0..600)).await;
    drop(first);
    write("shared/1", &[], numbered(600..900)).await;
    // Fewer receivers: the sessions of the others still hold messages.
    let second = run("shared", &root, &[("topics", "shared/#")]).await;
    second.holds(&numbered(0..900)).await;
}

/// The promise of QoS 0: a message goes to one of two processes that overlap at a restart.
#[tokio::test]
#[ignore = "needs Mosquitto in Docker: tests/scripts/mqtt_server.sh"]
async fn qos_0_never_gives_a_message_twice() {
    for (name, receivers) in [("one", "1"), ("three", "3")] {
        // A checkpoint keeps the topics of its source.
        let root = checkpoint();
        let topic = format!("{name}/1");
        let reading = [
            ("topics", topic.as_str()),
            ("qos", "0"),
            ("receivers", receivers),
        ];
        let old = run(name, &root, &reading).await;
        old.subscribed(&topic).await;
        let publish = tokio::spawn({
            let topic = topic.clone();
            async move {
                for n in 0..40 {
                    write(&topic, &[], numbered(n * 10..n * 10 + 10)).await;
                }
            }
        });
        let new = run(name, &root, &reading).await;
        publish.await.unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        let mut found = new.payloads().await;
        found.retain(|v| v != "probe");
        let count = found.len();
        found.dedup();
        assert_eq!(count, found.len(), "{name}: a message came twice");
        assert!(count > 0, "{name}");
        drop(old);
    }
}
