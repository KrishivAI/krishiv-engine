// SPDX-License-Identifier: Apache-2.0
//! A Redis server in a container: `tests/scripts/queue_servers.sh` starts it and runs these tests.
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::collections::BTreeMap;
use std::process::Command;
use std::sync::{Arc, LazyLock};

use arrow_array::cast::AsArray;
use arrow_array::{RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use krishiv_connectors_redis::{RedisSink, RedisSource};
use krishiv_exec::testing::standalone_task_context;
use krishiv_store::egress::{EgressPolicy, EgressScope, PrivateAddresses, ProviderEndpoints};
use krishiv_stream::WriterId;
use krishiv_stream::context::StreamTaskContext;
use krishiv_stream::sink::{StreamSink, StreamSinkWriter};
use krishiv_stream::source::{ReadLimit, SplitEvent, StreamSource};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, QueryId, SinkId, SourceId, SourceOffset, SplitId, TaskId};

const PASSWORD: &str = "hunter2";
const STREAM: &str = "orders";

fn address() -> String {
    std::env::var("KRISHIV_TEST_REDIS_ADDRESS")
        .expect("KRISHIV_TEST_REDIS_ADDRESS is the server's host:port")
}

/// Restarts the server; its data stays.
fn restart() {
    let name = std::env::var("KRISHIV_TEST_REDIS_CONTAINER")
        .expect("KRISHIV_TEST_REDIS_CONTAINER is the server's container");
    let done = Command::new("docker").args(["restart", &name]).output();
    assert!(done.unwrap().status.success());
}

fn options(more: &[(&str, &str)]) -> BTreeMap<String, String> {
    let address = address();
    let common = [
        ("servers", address.as_str()),
        ("password", PASSWORD),
        ("tls", "false"),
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

fn source() -> RedisSource {
    let more = [
        ("streamKey", STREAM),
        ("startingOffsets", "earliest"),
        ("maxRecordsPerFetch", "100"),
    ];
    RedisSource::try_new(SourceId(1), &options(&more), scope()).unwrap()
}

fn sink() -> RedisSink {
    let id = SinkId::parse("s").unwrap();
    RedisSink::try_new(id, &options(&[("streamKey", "orders")]), scope()).unwrap()
}

fn numbered(numbers: std::ops::Range<usize>) -> Vec<String> {
    numbers.map(|n| format!("v{n}")).collect()
}

fn rows(numbers: std::ops::Range<usize>) -> Batch {
    let schema = Schema::new(vec![Field::new("value", DataType::Utf8, false)]);
    let column = Arc::new(StringArray::from(numbered(numbers)));
    Batch::new(RecordBatch::try_new(Arc::new(schema), vec![column]).unwrap())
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

fn writer() -> Box<dyn StreamSinkWriter> {
    sink().writer(&TASK).unwrap()
}

async fn write(numbers: std::ops::Range<usize>) {
    let mut writer = writer();
    writer.write(&rows(numbers)).await.unwrap();
    writer.prepare(EpochId(0)).await.unwrap();
}

async fn cut(source: &RedisSource, from: &SourceOffset) -> SourceOffset {
    let start = BTreeMap::from([(SplitId::new(STREAM), from.clone())]);
    let end = source.latest_offset(&start, &ReadLimit::All).await;
    end.unwrap().remove(&SplitId::new(STREAM)).unwrap()
}

/// The values between two positions. `between` runs after the first page.
async fn read(from: &SourceOffset, to: &SourceOffset, between: fn()) -> Vec<String> {
    let source = source();
    let split = SplitId::new(STREAM);
    let units = source.read_units(split, from.clone(), Some(to.clone()));
    let mut found = Vec::new();
    for unit in units.await.unwrap() {
        let mut reader = source.reader(unit).await.unwrap();
        loop {
            match reader.next().await.unwrap() {
                SplitEvent::Data(batch) => {
                    let first = found.is_empty();
                    let column = batch.data().column(0).as_binary_view();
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
    found
}

/// One test, as its steps share the server and restart it.
#[tokio::test]
#[ignore = "needs a Redis server in Docker: tests/scripts/queue_servers.sh"]
async fn rows_survive_restarts_and_a_loss_is_reported() {
    let admin = connect().await;
    // More than one flush of the writer.
    write(0..3000).await;
    let source = source();
    let begin = source.initial_offset(SplitId::new(STREAM), true).await;
    let begin = begin.unwrap();
    let middle = cut(&source, &begin).await;
    assert_eq!(read(&begin, &middle, || {}).await, numbered(0..3000));

    // The server restarts while a writer and the source hold connections.
    let mut writer = writer();
    writer.write(&rows(3000..5500)).await.unwrap();
    restart();
    writer.write(&rows(5500..6000)).await.unwrap();
    writer.prepare(EpochId(1)).await.unwrap();
    let end = cut(&source, &middle).await;
    assert_eq!(read(&middle, &end, restart).await, numbered(3000..6000));
    assert_eq!(cut(&source, &end).await, end);

    // The epoch is read again after its first messages are gone.
    trim(&admin).await;
    let start = BTreeMap::from([(SplitId::new(STREAM), begin)]);
    let lost = source.latest_offset(&start, &ReadLimit::All).await;
    let error = lost.unwrap_err();
    let class = error.error_class();
    assert_eq!(class.name(), "KRISHIV_STREAM_SOURCE_DATA_LOSS", "{error}");
    assert!(!error.to_string().contains(PASSWORD));
}

/// A client to delete entries with.
async fn connect() -> redis::Client {
    redis::Client::open(format!("redis://:{PASSWORD}@{}", address())).unwrap()
}

/// Deletes the first 1,000 entries.
async fn trim(admin: &redis::Client) {
    let mut connection = admin.get_multiplexed_async_connection().await.unwrap();
    let mut command = redis::cmd("XTRIM");
    command.arg(STREAM).arg("MAXLEN").arg("=").arg(5000);
    let gone: u64 = command.query_async(&mut connection).await.unwrap();
    assert_eq!(gone, 1000);
}
