// SPDX-License-Identifier: Apache-2.0
//! A Pulsar broker in a container: `tests/scripts/pulsar_server.sh` starts it and runs these tests.
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::collections::BTreeMap;
use std::ops::Range;
use std::process::Command;
use std::sync::{Arc, LazyLock};

use arrow_array::cast::AsArray;
use arrow_array::{RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use krishiv_connectors_pulsar::{PulsarSink, PulsarSource};
use krishiv_exec::testing::standalone_task_context;
use krishiv_store::egress::{EgressPolicy, EgressScope, PrivateAddresses, ProviderEndpoints};
use krishiv_stream::WriterId;
use krishiv_stream::context::StreamTaskContext;
use krishiv_stream::sink::{StreamSink, StreamSinkWriter};
use krishiv_stream::source::{ReadLimit, SplitEvent, StreamSource};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, QueryId, SinkId, SourceId, SourceOffset, SplitId, TaskId};

type Offsets = BTreeMap<SplitId, SourceOffset>;

fn variable(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is set by pulsar_server.sh"))
}

fn docker(args: &[&str]) {
    let done = Command::new("docker").args(args).output().unwrap();
    let text = String::from_utf8_lossy(&done.stderr);
    assert!(done.status.success(), "docker {args:?}: {text}");
}

/// Restarts the broker; its data stays.
fn restart() {
    docker(&["restart", &variable("KRISHIV_TEST_PULSAR_CONTAINER")]);
}

fn admin(args: &[&str]) {
    let container = variable("KRISHIV_TEST_PULSAR_CONTAINER");
    let mut all = vec!["exec", &container, "bin/pulsar-admin"];
    all.extend(args);
    docker(&all);
}

fn options(topic: &str, more: &[(&str, &str)]) -> BTreeMap<String, String> {
    let url = variable("KRISHIV_TEST_PULSAR_URL");
    let common = [
        ("serviceUrl", url.as_str()),
        ("tls", "false"),
        ("topic", topic),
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

fn source(topic: &str) -> PulsarSource {
    let options = options(topic, &[("startingOffsets", "earliest")]);
    PulsarSource::try_new(SourceId(1), "q", &options, scope()).unwrap()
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
    exec: standalone_task_context().unwrap(),
});

fn writer(topic: &str, more: &[(&str, &str)]) -> Box<dyn StreamSinkWriter> {
    let id = SinkId::parse("s").unwrap();
    let sink = PulsarSink::try_new(id, &options(topic, more), scope()).unwrap();
    sink.writer(&TASK).unwrap()
}

fn numbered(numbers: Range<usize>) -> Vec<String> {
    numbers.map(|n| format!("v{n:05}")).collect()
}

fn rows(values: Vec<String>) -> Batch {
    let schema = Schema::new(vec![Field::new("value", DataType::Utf8, false)]);
    let column = Arc::new(StringArray::from(values));
    Batch::new(RecordBatch::try_new(Arc::new(schema), vec![column]).unwrap())
}

async fn write(topic: &str, more: &[(&str, &str)], values: Vec<String>) {
    let mut writer = writer(topic, more);
    writer.write(&rows(values)).await.unwrap();
    writer.prepare(EpochId(0)).await.unwrap();
}

async fn starts(source: &PulsarSource) -> Offsets {
    let mut offsets = Offsets::new();
    for split in source.splits().await.unwrap() {
        let start = source.initial_offset(split.clone(), true).await.unwrap();
        offsets.insert(split, start);
    }
    offsets
}

async fn cut(source: &PulsarSource, start: &Offsets) -> Offsets {
    source.latest_offset(start, &ReadLimit::All).await.unwrap()
}

/// The values between two cuts, split by split. `between` runs once, after the first batch.
async fn read(
    source: &PulsarSource,
    from: &Offsets,
    to: &Offsets,
    between: fn(),
) -> krishiv_exec::Result<Vec<String>> {
    let mut found = Vec::new();
    for (split, start) in from {
        let end = Some(to[split].clone());
        for unit in source.read_units(split.clone(), start.clone(), end).await? {
            let mut reader = source.reader(unit).await?;
            loop {
                match reader.next().await? {
                    SplitEvent::Data(batch) => {
                        let first = found.is_empty();
                        let column = batch.data().column(1).as_binary_view();
                        let texts = column.iter().map(|v| v.unwrap().to_vec());
                        found.extend(texts.map(|v| String::from_utf8(v).unwrap()));
                        if first {
                            between();
                        }
                    }
                    SplitEvent::Idle => {}
                    SplitEvent::End => break,
                    other => panic!("{other:?}"),
                }
            }
        }
    }
    Ok(found)
}

async fn everything(topic: &str) -> Vec<String> {
    let source = source(topic);
    let start = starts(&source).await;
    let end = cut(&source, &start).await;
    read(&source, &start, &end, || {}).await.unwrap()
}

/// One test, as its steps share the broker and restart it.
#[tokio::test]
#[ignore = "needs a Pulsar broker in Docker: tests/scripts/pulsar_server.sh"]
async fn rows_survive_restarts_and_a_loss_is_reported() {
    write("orders", &[], numbered(0..3000)).await;
    let query = source("orders");
    let begin = starts(&query).await;
    let middle = cut(&query, &begin).await;
    let first = read(&query, &begin, &middle, || {}).await.unwrap();
    assert_eq!(first, numbered(0..3000));
    query.committed(&middle).await.unwrap();
    // Nothing new: the cut stays.
    assert_eq!(cut(&query, &middle).await, middle);

    // The broker restarts while a writer and the source hold connections. A message whose receipt was lost may be
    // there twice, so only the set of the values is certain.
    let mut writer = writer("orders", &[]);
    writer.write(&rows(numbered(3000..5500))).await.unwrap();
    restart();
    writer.write(&rows(numbered(5500..6000))).await.unwrap();
    writer.prepare(EpochId(1)).await.unwrap();
    let end = cut(&query, &middle).await;
    let mut second = read(&query, &middle, &end, restart).await.unwrap();
    second.sort();
    second.dedup();
    assert_eq!(second, numbered(3000..6000));

    // A new process reads the same epoch from the checkpoint, though this one has not committed it.
    let again = source("orders");
    let mut third = read(&again, &middle, &end, || {}).await.unwrap();
    third.sort();
    third.dedup();
    assert_eq!(third, numbered(3000..6000));

    // The epoch is read again after its messages are gone.
    admin(&["topics", "truncate", "persistent://public/default/orders"]);
    let lost = read(&source("orders"), &middle, &end, || {}).await;
    let error = lost.unwrap_err();
    let class = error.error_class();
    assert_eq!(class.name(), "KRISHIV_STREAM_SOURCE_DATA_LOSS", "{error}");

    // Every codec, and a message above the broker's 5 MiB, are read back as they were written.
    for codec in ["none", "lz4", "zlib", "zstd", "snappy"] {
        let topic = format!("codec-{codec}");
        write(&topic, &[("compression", codec)], numbered(0..50)).await;
        assert_eq!(everything(&topic).await, numbered(0..50), "{codec}");
    }
    let large = vec!["x".repeat(12 << 20)];
    write("large", &[("chunking", "true")], large.clone()).await;
    assert!(everything("large").await == large);

    // Partitions, and one that is added while the query runs.
    let topic = "persistent://public/default/parts";
    admin(&["topics", "create-partitioned-topic", "-p", "2", topic]);
    let parts = source("parts");
    let start = starts(&parts).await;
    assert_eq!(start.len(), 2);
    write("parts", &[], numbered(0..100)).await;
    let end = cut(&parts, &start).await;
    let mut found = read(&parts, &start, &end, || {}).await.unwrap();
    found.sort();
    assert_eq!(found, numbered(0..100));
    admin(&["topics", "update-partitioned-topic", "-p", "3", topic]);
    // The source of one query holds its subscription alone: the next one starts when this one is gone.
    drop(parts);
    assert_eq!(starts(&source("parts")).await.len(), 3);
}
