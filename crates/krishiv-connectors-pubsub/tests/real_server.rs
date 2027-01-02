// SPDX-License-Identifier: Apache-2.0
//! Google's Pub/Sub emulator in a container: `tests/scripts/pubsub_server.sh` starts it, makes the topics and
//! subscriptions and runs these tests.
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_pubsub::{PubsubSink, PubsubSource};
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

fn options(more: &[(&str, &str)]) -> BTreeMap<String, String> {
    let port = std::env::var("KRISHIV_TEST_PUBSUB_PORT");
    let port = port.unwrap_or_else(|_| panic!("the port is set by pubsub_server.sh"));
    let endpoint = format!("http://127.0.0.1:{port}");
    let common = [
        ("endpoint", endpoint.as_str()),
        ("projectId", "krishiv-test"),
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

/// Writes one message per value, all with the ordering key if there is one.
async fn write(topic: &str, key: Option<&str>, values: &[String]) {
    let options = options(&[("topic", topic)]);
    let sink = PubsubSink::try_new(SinkId::parse("s").unwrap(), &options, scope()).unwrap();
    let keys = StringArray::from(vec![key; values.len()]);
    let columns: [(&str, ArrayRef, bool); 2] = [
        ("value", Arc::new(StringArray::from(values.to_vec())), false),
        ("orderingKey", Arc::new(keys), true),
    ];
    let rows = Batch::new(RecordBatch::try_from_iter_with_nullable(columns).unwrap());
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

async fn run(root: &CheckpointRoot, more: &[(&str, &str)]) -> Run {
    let source = PubsubSource {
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

/// The payloads, in the order of the rows.
fn payloads(batches: &[RecordBatch]) -> Vec<String> {
    let values = batches.iter().flat_map(|b| b.column(0).as_binary_view());
    values
        .map(|v| String::from_utf8(v.unwrap().to_vec()).unwrap())
        .collect()
}

impl Run {
    /// All rows in the inbox, in its order.
    async fn rows(&self) -> Vec<RecordBatch> {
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
                        SplitEvent::Data(batch) => found.push(batch.data().clone()),
                        SplitEvent::End => break,
                        _ => {}
                    }
                }
            }
        }
        found
    }

    /// Waits until the inbox has each of `wanted`; returns all its rows.
    async fn holds(&self, wanted: &[String]) -> Vec<RecordBatch> {
        for _ in 0..600 {
            let rows = self.rows().await;
            let found = BTreeSet::from_iter(payloads(&rows));
            if wanted.iter().all(|v| found.contains(v)) {
                return rows;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let found = payloads(&self.rows().await).len();
        panic!("{found} messages came, not the {} published", wanted.len());
    }
}

#[tokio::test]
#[ignore = "needs the Pub/Sub emulator in Docker: tests/scripts/pubsub_server.sh"]
async fn messages_survive_a_crash_and_a_restart() {
    for (topic, subscription, receivers) in [("one", "one-sub", "1"), ("many", "many-sub", "3")] {
        let reading = [("subscription", subscription), ("receivers", receivers)];
        let root = checkpoint();
        let first = run(&root, &reading).await;
        write(topic, None, &numbered(0..1500)).await;
        first.holds(&numbered(0..100)).await;
        // Some messages are in the inbox, some with the client, some still with the server.
        drop(first);

        write(topic, None, &numbered(1500..2000)).await;
        let second = run(&root, &reading).await;
        let rows = second.holds(&numbered(0..2000)).await;
        let found = BTreeSet::from_iter(payloads(&rows));
        assert_eq!(found, BTreeSet::from_iter(numbered(0..2000)));
    }
}

#[tokio::test]
#[ignore = "needs the Pub/Sub emulator in Docker: tests/scripts/pubsub_server.sh"]
async fn one_receiver_keeps_the_order_of_a_key() {
    let run = run(&checkpoint(), &[("subscription", "ordered-sub")]).await;
    for start in [0, 500, 1000] {
        write("ordered", Some("k"), &numbered(start..start + 500)).await;
    }
    let rows = run.holds(&numbered(0..1500)).await;
    let keys = rows.iter().flat_map(|b| {
        let column = b.column_by_name("orderingKey").unwrap();
        let text = arrow_cast::cast(column, &arrow_schema::DataType::Utf8).unwrap();
        text.as_string::<i32>()
            .iter()
            .map(|k| k.map(str::to_owned))
            .collect::<Vec<_>>()
    });
    assert!(keys.into_iter().all(|k| k.as_deref() == Some("k")));
    // A message that came again may follow later ones; the first copies are in order.
    let mut seen = BTreeSet::new();
    let mut firsts = payloads(&rows);
    firsts.retain(|v| seen.insert(v.clone()));
    assert_eq!(firsts, numbered(0..1500));
}

#[tokio::test]
#[ignore = "needs the Pub/Sub emulator in Docker: tests/scripts/pubsub_server.sh"]
async fn a_missing_subscription_ends_the_query() {
    let mut run = run(&checkpoint(), &[("subscription", "absent")]).await;
    let lane = run.lanes.pop().unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(60), lane).await;
    let error = ended.unwrap().unwrap();
    assert_eq!(error.error_class(), ErrorClass::KrishivPubsubClientError);
}
