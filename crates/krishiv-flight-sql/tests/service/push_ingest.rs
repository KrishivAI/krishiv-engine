// SPDX-License-Identifier: Apache-2.0
//! `DoPut(krishiv.ingest.v1.OpenStream)` end to end on a Delta table. The messages are declared here
//! again, as a client has them.

use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::{FlightData, PutResult};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::channel::mpsc::{UnboundedSender, unbounded};
use krishiv_flight_sql::PushLimits;
use tonic::Streaming;

use super::*;

const NEW: i32 = 1;
const RESUME: i32 = 2;

#[derive(Clone, PartialEq, prost::Message)]
struct Any {
    #[prost(string, tag = "1")]
    type_url: String,
    #[prost(bytes = "vec", tag = "2")]
    value: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct OpenStream {
    #[prost(string, tag = "3")]
    table: String,
    #[prost(string, tag = "4")]
    stream_id: String,
    #[prost(int32, tag = "5")]
    start: i32,
    #[prost(uint32, optional, tag = "6")]
    linger_ms: Option<u32>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct BatchOffsets {
    #[prost(int64, optional, tag = "1")]
    prev: Option<i64>,
    #[prost(int64, tag = "2")]
    last: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct StreamAnswer {
    #[prost(message, optional, tag = "1")]
    opened: Option<Opened>,
    #[prost(message, optional, tag = "2")]
    committed: Option<Committed>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Opened {
    #[prost(int64, optional, tag = "1")]
    committed: Option<i64>,
    #[prost(uint32, tag = "2")]
    linger_ms: u32,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Committed {
    #[prost(int64, tag = "1")]
    offset: i64,
    #[prost(uint64, tag = "2")]
    rows: u64,
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]))
}

/// The encoder's messages: the schema (with `command`), then the batch of `rows` rows if any.
async fn encode(command: Vec<u8>, rows: i64) -> Vec<FlightData> {
    let n: Int64Array = (0..rows).map(Some).collect();
    let batch = RecordBatch::try_new(schema(), vec![Arc::new(n)]).expect("batch");
    FlightDataEncoderBuilder::new()
        .with_schema(schema())
        .with_flight_descriptor(Some(FlightDescriptor::new_cmd(command)))
        .build(futures::stream::iter((rows > 0).then_some(Ok(batch))))
        .try_collect()
        .await
        .expect("encode")
}

/// The client's side of an open stream.
struct Push {
    /// `None` once closed.
    data: Option<UnboundedSender<FlightData>>,
    answers: Streaming<PutResult>,
    opened: Opened,
    cookie: Option<String>,
}

impl Push {
    async fn open(
        h: &mut Harness,
        cookie: Option<&str>,
        start: i32,
        linger_ms: Option<u32>,
    ) -> Result<Self, Status> {
        Self::open_as(h, cookie, "s", start, linger_ms, false).await
    }

    async fn open_as(
        h: &mut Harness,
        cookie: Option<&str>,
        stream_id: &str,
        start: i32,
        linger_ms: Option<u32>,
        read_only: bool,
    ) -> Result<Self, Status> {
        let command = Any {
            type_url: "type.googleapis.com/krishiv.ingest.v1.OpenStream".to_owned(),
            value: OpenStream {
                table: "t".to_owned(),
                stream_id: stream_id.to_owned(),
                start,
                linger_ms,
            }
            .encode_to_vec(),
        };
        let (data, sent) = unbounded();
        for message in encode(command.encode_to_vec(), 0).await {
            data.unbounded_send(message).expect("send");
        }
        let mut request = authed(sent, OPS, cookie);
        if read_only {
            let on = "true".parse().expect("header");
            request.metadata_mut().insert("x-krishiv-read-only", on);
        }
        let response = h.client.do_put(request).await?;
        let cookie = set_cookie(response.metadata());
        let mut answers = response.into_inner();
        let first = answers.message().await?.expect("an answer");
        let first = StreamAnswer::decode(first.app_metadata).expect("answer");
        Ok(Self {
            data: Some(data),
            answers,
            opened: first.opened.expect("opened comes first"),
            cookie,
        })
    }

    async fn send(&self, prev: Option<i64>, last: i64, rows: i64) {
        let mut message = encode(Vec::new(), rows).await.pop().expect("batch");
        message.app_metadata = BatchOffsets { prev, last }.encode_to_vec().into();
        let data = self.data.as_ref().expect("open");
        data.unbounded_send(message).expect("send");
    }

    /// The next commit as `(offset, rows)`; `None` at the end of the call.
    async fn committed(&mut self) -> Result<Option<(i64, u64)>, Status> {
        let next = timeout(Duration::from_secs(60), self.answers.message())
            .await
            .expect("no answer came");
        Ok(next?.map(|m| {
            let answer = StreamAnswer::decode(m.app_metadata).expect("answer");
            let committed = answer.committed.expect("committed");
            (committed.offset, committed.rows)
        }))
    }

    /// Closes the client's side and returns every commit that was still to come.
    async fn close(mut self) -> Result<Vec<(i64, u64)>, Status> {
        self.data = None;
        let mut all = Vec::new();
        while let Some(committed) = self.committed().await? {
            all.push(committed);
        }
        Ok(all)
    }
}

/// A server with the Delta table `t (n BIGINT)`, and the cookie of the session that made it.
pub(super) async fn with_table(push: PushLimits) -> (Harness, String, tempfile::TempDir) {
    let warehouse = tempfile::tempdir().expect("tempdir");
    let base = Session::builder()
        .config(
            "spark.sql.warehouse.dir",
            warehouse.path().to_str().expect("utf-8"),
        )
        .build()
        .expect("session");
    let config = FlightSqlConfig {
        push,
        ..FlightSqlConfig::default()
    };
    // One catalog for every caller, who may create the table; the manager makes a session read-only
    // when its caller asks for that.
    let server_base = base.clone();
    let factory: Box<krishiv_connect_server::manager::SessionFactory> =
        Box::new(move |caller, _transport, _profile| {
            let all = Arc::new(krishiv_session::AllowAll);
            Ok(base.new_session_as(caller.principal.clone(), all))
        });
    let setup = Setup {
        factory: Some(factory),
        base: Some(server_base),
        ..Setup::default()
    };
    let mut h = start_with(config, setup).await;
    let (created, cookie) = info(&mut h, OPS, None, "CREATE TABLE t (n BIGINT) USING delta")
        .await
        .expect("create");
    let cookie = cookie.expect("cookie");
    fetch(&mut h, OPS, Some(&cookie), ticket(&created))
        .await
        .expect("created");
    (h, cookie, warehouse)
}

pub(super) async fn count(h: &mut Harness, cookie: &str) -> usize {
    values(h, cookie, "SELECT n FROM t").await.len()
}

/// The BIGINT column `sql` answers, sorted.
pub(super) async fn values(h: &mut Harness, cookie: &str, sql: &str) -> Vec<i64> {
    use arrow_array::cast::AsArray as _;
    let (info, _) = info(h, OPS, Some(cookie), sql).await.expect("select");
    let read = fetch(h, OPS, Some(cookie), ticket(&info)).await;
    let mut values: Vec<i64> = read
        .expect("rows")
        .iter()
        .flat_map(|b| {
            let n = b.column(0).as_primitive::<arrow_array::types::Int64Type>();
            n.values().to_vec()
        })
        .collect();
    values.sort_unstable();
    values
}

fn class(status: &Status) -> Option<&str> {
    status
        .metadata()
        .get("x-krishiv-error-class")
        .and_then(|v| v.to_str().ok())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_opened_again_sends_no_row_twice() {
    let (mut h, cookie, _dir) = with_table(PushLimits::default()).await;
    let push = Push::open(&mut h, Some(&cookie), NEW, None)
        .await
        .expect("open");
    assert_eq!(push.opened.committed, None);
    push.send(None, 3, 4).await;
    push.send(Some(3), 9, 6).await;
    assert_eq!(push.close().await.expect("commit"), [(9, 10)]);

    let push = Push::open(&mut h, Some(&cookie), RESUME, None)
        .await
        .expect("open again");
    assert_eq!(push.opened.committed, Some(9));
    // The table holds this one.
    push.send(Some(3), 9, 6).await;
    push.send(Some(9), 14, 5).await;
    assert_eq!(push.close().await.expect("commit"), [(14, 5)]);
    assert_eq!(count(&mut h, &cookie).await, 15);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_is_committed_after_the_linger_while_the_call_is_open() {
    let (mut h, cookie, _dir) = with_table(PushLimits::default()).await;
    let mut push = Push::open(&mut h, Some(&cookie), NEW, Some(1_000))
        .await
        .expect("open");
    assert_eq!(push.opened.linger_ms, 1_000);
    push.send(None, 1, 2).await;
    assert_eq!(push.committed().await.expect("commit"), Some((1, 2)));
    assert_eq!(count(&mut h, &cookie).await, 2);
    push.send(Some(1), 4, 3).await;
    assert_eq!(push.close().await.expect("commit"), [(4, 3)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_full_group_is_committed_without_waiting() {
    let (mut h, cookie, _dir) = with_table(PushLimits {
        commit_bytes: 1,
        ..PushLimits::default()
    })
    .await;
    let push = Push::open(&mut h, Some(&cookie), NEW, None)
        .await
        .expect("open");
    push.send(None, 0, 1).await;
    push.send(Some(0), 2, 2).await;
    assert_eq!(push.close().await.expect("commit"), [(0, 1), (2, 2)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_gap_in_the_offsets_writes_nothing_of_the_group() {
    let (mut h, cookie, _dir) = with_table(PushLimits::default()).await;
    let push = Push::open(&mut h, Some(&cookie), NEW, None)
        .await
        .expect("open");
    push.send(None, 0, 1).await;
    push.send(Some(5), 7, 2).await;
    let e = push.close().await.expect_err("a gap");
    assert_eq!(class(&e), Some("KRISHIV_INGEST_OFFSET"), "{e:?}");
    assert_eq!(count(&mut h, &cookie).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_resume_needs_the_tables_offset() {
    let (mut h, cookie, _dir) = with_table(PushLimits::default()).await;
    let Err(e) = Push::open(&mut h, Some(&cookie), RESUME, None).await else {
        panic!("the table holds no offset of the stream");
    };
    assert_eq!(class(&e), Some("KRISHIV_INGEST_MARK_LOST"), "{e:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_has_a_limit_of_open_streams() {
    let (mut h, cookie, _dir) = with_table(PushLimits {
        streams_per_session: 1,
        ..PushLimits::default()
    })
    .await;
    let first = Push::open(&mut h, Some(&cookie), NEW, None)
        .await
        .expect("open");
    let Err(e) = Push::open(&mut h, Some(&cookie), NEW, None).await else {
        panic!("a second stream was opened");
    };
    assert_eq!(class(&e), Some("KRISHIV_INGEST_LIMIT"), "{e:?}");
    assert_eq!(first.close().await.expect("close"), []);
    // The slot comes back when the server has dropped the call.
    let deadline = Instant::now() + Duration::from_secs(30);
    while let Err(e) = Push::open(&mut h, Some(&cookie), NEW, None).await {
        assert_eq!(class(&e), Some("KRISHIV_INGEST_LIMIT"), "{e:?}");
        assert!(Instant::now() < deadline, "the slot is still taken");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_without_batches_is_ended() {
    let (mut h, cookie, _dir) = with_table(PushLimits {
        idle_timeout: Duration::from_millis(500),
        ..PushLimits::default()
    })
    .await;
    let mut push = Push::open(&mut h, Some(&cookie), NEW, None)
        .await
        .expect("open");
    let e = push.committed().await.expect_err("idle");
    assert_eq!(e.code(), Code::DeadlineExceeded, "{e:?}");
    assert_eq!(class(&e), Some("KRISHIV_INGEST_IDLE"), "{e:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_the_server_cannot_take_is_named_in_the_listing() {
    let (mut h, cookie, _dir) = with_table(PushLimits::default()).await;
    // At the start of a group, then within one.
    for staged in [false, true] {
        for second_schema in [false, true] {
            let mut push = Push::open(&mut h, Some(&cookie), NEW, Some(60_000))
                .await
                .expect("open");
            if staged {
                push.send(None, 2, 1).await;
            }
            let mut messages = encode(Vec::new(), 1).await;
            let mut bad = messages.pop().expect("batch");
            bad.app_metadata = vec![0xff].into();
            if second_schema {
                bad = messages.pop().expect("schema");
            }
            let data = push.data.as_ref().expect("open");
            data.unbounded_send(bad).expect("send");
            let e = push.committed().await.expect_err("a bad message");
            assert_eq!(e.code(), Code::InvalidArgument, "{e:?}");
        }
    }
    let named = "SELECT count(*) FROM system.ingest_streams \
                 WHERE error_class = 'KRISHIV_INGEST_INVALID_MESSAGE' \
                 AND (error_message LIKE '%BatchOffsets%' OR error_message LIKE '%second Arrow schema%')";
    assert_eq!(values(&mut h, &cookie, named).await, [4]);
    assert_eq!(count(&mut h, &cookie).await, 0);
}

/// Both drain flags are set, as `krishiv server` does. Whether the batch was read before the drain
/// is a matter of time, so the test compares the answers with the table.
#[tokio::test(flavor = "multi_thread")]
async fn a_drain_commits_and_answers_the_open_group() {
    use std::sync::atomic::Ordering::Release;

    let (mut h, cookie, _dir) = with_table(PushLimits::default()).await;
    let mut push = Push::open(&mut h, Some(&cookie), NEW, Some(60_000))
        .await
        .expect("open");
    push.send(None, 2, 3).await;
    // The server has the rows once the listing shows an uncommitted group.
    let staged = "SELECT count(*) FROM system.ingest_streams \
                  WHERE oldest_uncommitted_at IS NOT NULL";
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while values(&mut h, &cookie, staged).await != [1] {
        assert!(std::time::Instant::now() < deadline, "nothing was staged");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    h.runtime.set_draining(true);
    h.draining.store(true, Release);
    let mut answered = 0;
    let e = loop {
        match push.committed().await {
            Ok(Some((offset, rows))) => {
                assert_eq!((offset, rows), (2, 3));
                answered += 3;
            }
            Ok(None) => panic!("the call ended without a status"),
            Err(e) => break e,
        }
    };
    assert_eq!(e.code(), Code::FailedPrecondition, "{e:?}");
    assert_eq!(class(&e), Some("KRISHIV_SERVER_DRAINING"), "{e:?}");
    h.runtime.set_draining(false);
    h.draining.store(false, Release);
    assert_eq!(answered, 3, "the staged group was committed and answered");
    assert_eq!(count(&mut h, &cookie).await, 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_without_a_cookie_leaves_no_session() {
    let (mut h, cookie, _dir) = with_table(PushLimits::default()).await;
    let sessions = h.flight.session_count();
    let push = Push::open(&mut h, None, NEW, None).await.expect("open");
    assert_eq!(push.cookie, None);
    push.send(None, 0, 1).await;
    assert_eq!(push.close().await.expect("commit"), [(0, 1)]);
    wait_sessions(&h, sessions).await;
    assert_eq!(count(&mut h, &cookie).await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_only_session_opens_no_stream() {
    let (mut h, cookie, _dir) = with_table(PushLimits::default()).await;
    let Err(e) = Push::open_as(&mut h, None, "s", NEW, None, true).await else {
        panic!("a read-only session opened a stream");
    };
    assert_eq!(
        class(&e),
        Some("KRISHIV_MCP_STATEMENT_NOT_ALLOWED"),
        "{e:?}"
    );
    assert_eq!(count(&mut h, &cookie).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn streams_of_one_table_share_a_commit() {
    let (mut h, cookie, dir) = with_table(PushLimits::default()).await;
    let linger = Some(5_000);
    let mut a = Push::open_as(&mut h, Some(&cookie), "a", NEW, linger, false)
        .await
        .expect("open a");
    let mut b = Push::open_as(&mut h, Some(&cookie), "b", NEW, linger, false)
        .await
        .expect("open b");
    a.send(None, 1, 2).await;
    b.send(None, 6, 3).await;
    assert_eq!(a.committed().await.expect("a"), Some((1, 2)));
    assert_eq!(b.committed().await.expect("b"), Some((6, 3)));
    assert_eq!(count(&mut h, &cookie).await, 5);
    // The table's creation and one commit for both streams.
    let commits = std::fs::read_dir(dir.path().join("t/_delta_log"))
        .expect("the table's log")
        .filter(|f| {
            let path = f.as_ref().expect("a log entry").path();
            path.extension().is_some_and(|e| e == "json")
        })
        .count();
    assert_eq!(commits, 2);

    // Each stream has its own offset in the table.
    drop((a, b));
    for (id, offset) in [("a", 1), ("b", 6)] {
        let again = Push::open_as(&mut h, Some(&cookie), id, RESUME, None, false)
            .await
            .expect("open again");
        assert_eq!(again.opened.committed, Some(offset), "{id}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_newer_call_of_the_same_id_ends_an_idle_one() {
    let (mut h, cookie, _dir) = with_table(PushLimits::default()).await;
    let mut old = Push::open(&mut h, Some(&cookie), NEW, None)
        .await
        .expect("open");
    let new = Push::open(&mut h, Some(&cookie), NEW, None)
        .await
        .expect("open again");
    let e = old.committed().await.expect_err("ended");
    assert_eq!(class(&e), Some("KRISHIV_INGEST_FENCED"), "{e:?}");
    new.send(None, 1, 2).await;
    assert_eq!(new.close().await.expect("commit"), [(1, 2)]);
    assert_eq!(count(&mut h, &cookie).await, 2);
}
