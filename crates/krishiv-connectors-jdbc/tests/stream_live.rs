// SPDX-License-Identifier: Apache-2.0
//! The streaming sink against a running PostgreSQL. Run it against an empty server that is thrown
//! away afterwards, as a superuser; each test makes its own tables:
//!
//! ```text
//! docker run --rm -d --name krishiv-stream-pg-test -e POSTGRES_PASSWORD=krishiv \
//!     -p 127.0.0.1:35432:5432 postgres:16
//! KRISHIV_TEST_STREAM_PG_URL='jdbc:postgresql://127.0.0.1:35432/postgres?user=postgres&password=krishiv' \
//!     cargo nextest run -p krishiv-connectors-jdbc --test stream_live --run-ignored only
//! ```
//!
//! The URL of a PgBouncer in transaction mode in front of that server must pass as well.
#![cfg(all(test, feature = "postgres"))]
#![expect(clippy::unwrap_used, reason = "test code")]

use std::collections::BTreeSet;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array,
    RecordBatch, StringArray, TimestampMicrosecondArray,
};
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_connectors_jdbc::dialect::ColumnType;
use krishiv_connectors_jdbc::stream::group::{Limits, Texts, Transactions};
use krishiv_connectors_jdbc::stream::mark::Lineage;
use krishiv_connectors_jdbc::stream::options::SinkOptions;
use krishiv_connectors_jdbc::stream::retry::{Open, OpenError};
use krishiv_connectors_jdbc::stream::server::Server;
use krishiv_connectors_jdbc::stream::sink::{PostgresSink, Start};
use krishiv_connectors_jdbc::url::{Properties, resolve};
use krishiv_connectors_jdbc::write::columns::{Field, Names};
use krishiv_connectors_jdbc::write::connection;
use krishiv_connectors_jdbc::write::encode::Parameter;
use krishiv_connectors_jdbc::write::session::{CommitError, ServerError};
use krishiv_kernels::datetime::resolve_zone;
use krishiv_memory::{ConsumerHandle, MemoryConfig, MemoryPool as _, TreePool};
use krishiv_stream::checkpoint_file::WriterId;
use krishiv_stream::context::StreamTaskContext;
use krishiv_stream::sink::{
    PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome, StreamSink as _,
};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, QueryId, SinkId, TaskId};
use object_store::memory::InMemory;
use object_store::path::Path;
use tokio_postgres::types::Type;

const LIMITS: Limits = Limits {
    lock: std::time::Duration::from_secs(20),
    statement: None,
    idle: std::time::Duration::from_secs(20),
    zone: String::new(),
};

fn url() -> String {
    std::env::var("KRISHIV_TEST_STREAM_PG_URL").unwrap()
}

/// The server, signed in as `user` where one is given.
fn server(user: Option<(&str, &str)>) -> Arc<dyn Open> {
    let mut url = url();
    if let Some((name, password)) = user {
        let base = url.split('?').next().unwrap().to_owned();
        url = format!("{base}?user={name}&password={password}");
    }
    let props = resolve(&url, &Properties::default(), "nobody").unwrap();
    let pool = TreePool::new(&MemoryConfig::default()).child("live", None);
    Arc::new(Server {
        target: Arc::new(connection::target(&props, Vec::new()).unwrap()),
        allowed: Arc::new(|address| address.is_loopback()),
        memory: ConsumerHandle::register(pool, "jdbc", None),
    })
}

/// Runs the statements and gives the last one's rows, all as text.
async fn sql(statements: &[&str]) -> Texts {
    let mut session = server(None).open().await.unwrap();
    let limits = Limits {
        zone: "UTC".into(),
        ..LIMITS
    };
    session.begin(&limits).await.unwrap();
    let mut rows = Vec::new();
    for statement in statements {
        rows = session.ask(statement, &[]).await.unwrap();
    }
    assert!(session.commit().await.is_ok());
    rows
}

fn texts(rows: &[&[Option<&str>]]) -> Texts {
    rows.iter()
        .map(|row| row.iter().map(|value| value.map(str::to_owned)).collect())
        .collect()
}

/// Commits that get no answer: 1 is stored by the server, 2 is not.
struct Cut {
    server: Arc<dyn Open>,
    next: Arc<AtomicU8>,
}

impl Open for Cut {
    fn open(&self) -> BoxFuture<'_, Result<Box<dyn Transactions>, OpenError>> {
        Box::pin(async {
            let session = self.server.open().await?;
            let next = Arc::clone(&self.next);
            Ok(Box::new(CutSession { session, next }) as Box<dyn Transactions>)
        })
    }
}

struct CutSession {
    session: Box<dyn Transactions>,
    next: Arc<AtomicU8>,
}

impl Transactions for CutSession {
    fn begin<'a>(&'a mut self, limits: &'a Limits) -> BoxFuture<'a, Result<(), ServerError>> {
        self.session.begin(limits)
    }

    fn ask<'a>(
        &'a mut self,
        text: &'a str,
        values: &'a [Option<&'a str>],
    ) -> BoxFuture<'a, Result<Texts, ServerError>> {
        self.session.ask(text, values)
    }

    fn apply<'a>(
        &'a mut self,
        text: &'a str,
        types: &'a [Type],
        values: &'a [Parameter<'a>],
    ) -> BoxFuture<'a, Result<u64, ServerError>> {
        self.session.apply(text, types, values)
    }

    fn commit(&mut self) -> BoxFuture<'_, Result<(), CommitError>> {
        Box::pin(async {
            match self.next.swap(0, Ordering::SeqCst) {
                0 => return self.session.commit().await,
                1 => self.session.commit().await?,
                _ => {}
            }
            let reset = io::Error::from(io::ErrorKind::ConnectionReset);
            Err(CommitError::Unknown(ServerError::new(
                "connection reset".into(),
                None,
                None,
                reset,
            )))
        })
    }

    fn rollback(&mut self) -> BoxFuture<'_, Result<(), ServerError>> {
        self.session.rollback()
    }
}

/// The committing run, which came after the run `first`.
struct FromFirst(String);

impl Lineage for FromFirst {
    fn follows(&self, stored: &str) -> bool {
        stored == "first" || stored == self.0
    }
}

const QUERY: QueryId = QueryId(7);

fn field(name: &str, column_type: ColumnType) -> Field {
    Field {
        name: name.into(),
        column_type: Some(column_type),
        nullable: true,
    }
}

/// `(id, name)`, and `gone` where the sink deletes.
fn fields(deletes: bool) -> Vec<Field> {
    let mut fields = vec![
        field("id", ColumnType::Long),
        field("name", ColumnType::String),
    ];
    if deletes {
        fields.push(field("gone", ColumnType::Boolean));
    }
    fields
}

/// The id of the sink into `table`: its name, without the dot an id may not hold.
fn sink_id(table: &str) -> SinkId {
    SinkId::parse(&table.replace('.', "_")).unwrap()
}

/// A sink into `table`, whose name is its id too, so that tests share the mark table.
fn start(table: &str, writer: &str, open: Arc<dyn Open>, more: &[(&str, &str)]) -> Start {
    let url = url();
    let base = [("url", url.as_str()), ("dbtable", table)];
    Start {
        id: sink_id(table),
        query: QUERY,
        scope: None,
        options: SinkOptions::parse(base.into_iter().chain(more.iter().copied())).unwrap(),
        fields: fields(more.iter().any(|(name, _)| *name == "deleteColumn")),
        unique: vec![vec![0]],
        update: false,
        names: Names {
            case_sensitive: false,
        },
        zone: resolve_zone("UTC").unwrap(),
        zone_name: "UTC".into(),
        writer: writer.into(),
        token: None,
        lineage: Arc::new(FromFirst(writer.into())),
        store: Arc::new(InMemory::new()),
        root: Path::from("root/q"),
        place: "postgresql://127.0.0.1/postgres".into(),
        open,
    }
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> Batch {
    Batch::new(RecordBatch::try_from_iter(columns).unwrap())
}

fn named(rows: &[(i64, &str)]) -> Batch {
    let ids: Int64Array = rows.iter().map(|row| Some(row.0)).collect();
    let names: StringArray = rows.iter().map(|row| Some(row.1)).collect();
    batch(vec![("id", Arc::new(ids)), ("name", Arc::new(names))])
}

fn changes(rows: &[(i64, Option<&str>, bool)]) -> Batch {
    let ids: Int64Array = rows.iter().map(|row| Some(row.0)).collect();
    let names: StringArray = rows.iter().map(|row| row.1).collect();
    let gone: BooleanArray = rows.iter().map(|row| Some(row.2)).collect();
    batch(vec![
        ("id", Arc::new(ids)),
        ("name", Arc::new(names)),
        ("gone", Arc::new(gone)),
    ])
}

async fn stage(sink: &PostgresSink, epoch: u64, batch: &Batch) -> PreparedTxn {
    let context = StreamTaskContext {
        query: QUERY,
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
        exec: krishiv_exec::testing::standalone_task_context().unwrap(),
    };
    let mut writer = sink.writer(&context).unwrap();
    writer.write(batch).await.unwrap();
    writer.prepare(EpochId(epoch)).await.unwrap()
}

async fn commit(
    sink: &PostgresSink,
    table: &str,
    epoch: u64,
    through: Option<u64>,
    txns: Vec<PreparedTxn>,
) -> Result<StreamCommitOutcome, KrishivError> {
    let group = StreamCommit {
        query_id: QUERY,
        sink_id: sink_id(table),
        c: EpochId(epoch),
        committed_through: through.map(EpochId),
        recovered: false,
        recovered_set_has_files: false,
    };
    sink.commit(group, txns).await
}

fn told(error: &KrishivError) -> String {
    format!("{:?} {error}", error.error_class())
}

#[tokio::test]
#[ignore = "needs KRISHIV_TEST_STREAM_PG_URL"]
async fn upserts_and_deletes_and_a_repeated_group() {
    let table = "live_upsert";
    sql(&["CREATE TABLE live_upsert (id bigint PRIMARY KEY, name text)"]).await;
    let key = [("upsertKey", "id"), ("deleteColumn", "gone")];
    let sink = PostgresSink::start(start(table, "first", server(None), &key))
        .await
        .unwrap();
    // Two epochs in one group: the later change of a key wins.
    let one = stage(
        &sink,
        1,
        &changes(&[
            (1, Some("a"), false),
            (2, Some("b"), false),
            (3, None, false),
        ]),
    )
    .await;
    let two = stage(
        &sink,
        2,
        &changes(&[(1, Some("c"), false), (2, None, true)]),
    )
    .await;
    let txns = vec![one, two];
    let done = commit(&sink, table, 2, None, txns.clone()).await.unwrap();
    assert_eq!(done, StreamCommitOutcome::Committed);
    let read = "SELECT id::text, name FROM live_upsert ORDER BY id";
    let expected = texts(&[&[Some("1"), Some("c")], &[Some("3"), None]]);
    assert_eq!(sql(&[read]).await, expected);
    let done = commit(&sink, table, 2, None, txns).await.unwrap();
    assert_eq!(done, StreamCommitOutcome::NoOp);
    assert_eq!(sql(&[read]).await, expected);
}

#[tokio::test]
#[ignore = "needs KRISHIV_TEST_STREAM_PG_URL"]
async fn a_commit_without_an_answer_stores_its_rows_once() {
    for (table, cut) in [("live_cut_after", 1), ("live_cut_before", 2)] {
        // No key, so that a second insert would show.
        sql(&[&format!("CREATE TABLE {table} (id bigint, name text)")]).await;
        let next = Arc::new(AtomicU8::new(0));
        let open = Arc::new(Cut {
            server: server(None),
            next: Arc::clone(&next),
        });
        let options = [("retryBackoff", "0 seconds")];
        let sink = PostgresSink::start(start(table, "first", open, &options))
            .await
            .unwrap();
        for epoch in 1..=2 {
            let id = i64::try_from(epoch).unwrap();
            let txn = stage(&sink, epoch, &named(&[(id, "x")])).await;
            next.store(cut, Ordering::SeqCst);
            let through = (epoch > 1).then(|| epoch - 1);
            commit(&sink, table, epoch, through, vec![txn])
                .await
                .unwrap_or_else(|error| panic!("{table}: {error}"));
            assert_eq!(next.load(Ordering::SeqCst), 0, "{table}: the cut was used");
        }
        let read = format!("SELECT id::text FROM {table} ORDER BY id");
        let stored = sql(&[&read]).await;
        assert_eq!(stored, texts(&[&[Some("1")], &[Some("2")]]), "{table}");
    }
}

#[tokio::test]
#[ignore = "needs KRISHIV_TEST_STREAM_PG_URL"]
async fn a_new_run_fences_the_old_one_off() {
    let table = "live_fence";
    sql(&["CREATE TABLE live_fence (id bigint, name text)"]).await;
    let first = PostgresSink::start(start(table, "first", server(None), &[]))
        .await
        .unwrap();
    let txn = stage(&first, 1, &named(&[(1, "x")])).await;
    commit(&first, table, 1, None, vec![txn]).await.unwrap();

    let second = PostgresSink::start(start(table, "second", server(None), &[]))
        .await
        .unwrap();
    let id = sink_id(table);
    let writers = BTreeSet::from([WriterId([1; 16])]);
    let cleanup = StagedCleanup {
        generation: 1,
        writer: WriterId([2; 16]),
        committed_through: Some(EpochId(1)),
        closed_through: Some(EpochId(1)),
        floor: None,
        keep: &[],
        writers: &writers,
    };
    second.recover(QUERY, &id, cleanup).await.unwrap();
    let late = stage(&first, 2, &named(&[(2, "late")])).await;
    let error = commit(&first, table, 2, Some(1), vec![late])
        .await
        .unwrap_err();
    assert!(
        told(&error).contains("KRISHIV_SINK_WRITER_CONFLICT"),
        "{}",
        told(&error)
    );
    let txn = stage(&second, 2, &named(&[(2, "y")])).await;
    commit(&second, table, 2, Some(1), vec![txn]).await.unwrap();
    let stored = sql(&["SELECT name FROM live_fence ORDER BY id"]).await;
    assert_eq!(stored, texts(&[&[Some("x")], &[Some("y")]]));
}

#[tokio::test]
#[ignore = "needs KRISHIV_TEST_STREAM_PG_URL"]
async fn the_types_are_stored_with_their_values() {
    let table = "live_types";
    sql(&[
        "CREATE TABLE live_types (id bigint PRIMARY KEY, amount numeric(12, 2), ratio double precision, \
         day date, moment timestamptz, local timestamp, raw bytea, tag uuid)",
    ])
    .await;
    let mut asked = start(table, "first", server(None), &[("upsertKey", "id")]);
    asked.fields = vec![
        field("id", ColumnType::Long),
        field("amount", ColumnType::Decimal(12, 2)),
        field("ratio", ColumnType::Double),
        field("day", ColumnType::Date),
        field("moment", ColumnType::Timestamp),
        field("local", ColumnType::TimestampNtz),
        field("raw", ColumnType::Binary),
        field("tag", ColumnType::String),
    ];
    let sink = PostgresSink::start(asked).await.unwrap();
    // 2024-02-29 12:34:56.789012 UTC, and a time before 1970.
    let moments = vec![Some(1_709_210_096_789_012), Some(-1), None];
    let amounts = Decimal128Array::from(vec![Some(-123_456), Some(5), None])
        .with_precision_and_scale(12, 2)
        .unwrap();
    let tag = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
    let rows = batch(vec![
        ("id", Arc::new(Int64Array::from(vec![i64::MIN, 0, 1]))),
        ("amount", Arc::new(amounts)),
        (
            "ratio",
            Arc::new(Float64Array::from(vec![Some(0.1), Some(f64::NAN), None])),
        ),
        (
            "day",
            Arc::new(Date32Array::from(vec![Some(19_782), Some(-1), None])),
        ),
        (
            "moment",
            Arc::new(TimestampMicrosecondArray::from(moments.clone()).with_timezone("UTC")),
        ),
        ("local", Arc::new(TimestampMicrosecondArray::from(moments))),
        (
            "raw",
            Arc::new(BinaryArray::from(vec![
                Some([0_u8, 255].as_slice()),
                Some(&[]),
                None,
            ])),
        ),
        (
            "tag",
            Arc::new(StringArray::from(vec![Some(tag), Some(tag), None])),
        ),
    ]);
    let txn = stage(&sink, 1, &rows).await;
    commit(&sink, table, 1, None, vec![txn]).await.unwrap();
    let stored = sql(&[
        "SELECT id::text, amount::text, ratio::text, day::text, (moment AT TIME ZONE 'UTC')::text, \
         local::text, raw::text, tag::text FROM live_types ORDER BY live_types.id",
    ])
    .await;
    let null = None;
    assert_eq!(
        stored,
        texts(&[
            &[
                Some("-9223372036854775808"),
                Some("-1234.56"),
                Some("0.1"),
                Some("2024-02-29"),
                Some("2024-02-29 12:34:56.789012"),
                Some("2024-02-29 12:34:56.789012"),
                Some("\\x00ff"),
                Some(tag),
            ],
            &[
                Some("0"),
                Some("0.05"),
                Some("NaN"),
                Some("1969-12-31"),
                Some("1969-12-31 23:59:59.999999"),
                Some("1969-12-31 23:59:59.999999"),
                Some("\\x"),
                Some(tag),
            ],
            &[Some("1"), null, null, null, null, null, null, null],
        ])
    );
}

#[tokio::test]
#[ignore = "needs KRISHIV_TEST_STREAM_PG_URL"]
async fn a_user_who_cannot_create_the_mark_table_is_told_the_statements() {
    let table = "live_app.events";
    sql(&[
        "CREATE ROLE live_app LOGIN PASSWORD 'live'",
        "CREATE SCHEMA live_app",
        "CREATE TABLE live_app.events (id bigint, name text)",
        "GRANT USAGE ON SCHEMA live_app TO live_app",
        "GRANT INSERT ON live_app.events TO live_app",
    ])
    .await;
    let open = server(Some(("live_app", "live")));
    let error = PostgresSink::start(start(table, "first", Arc::clone(&open), &[]))
        .await
        .unwrap_err();
    let told = told(&error);
    assert!(told.contains("KRISHIV_STREAM_SINK_MARK_TABLE"), "{told}");
    // The statements of the message, run by an administrator, are all it needs.
    let create = told.find("CREATE TABLE").unwrap();
    let grant = told.find("GRANT ").unwrap();
    assert!(create < grant, "{told}");
    let end = |from: usize| {
        let rest = &told[from..];
        let rest = rest.split(" SQLSTATE: ").next().unwrap();
        rest.find([';', '\n']).map_or(rest, |end| &rest[..end])
    };
    sql(&[end(create), end(grant)]).await;
    let sink = PostgresSink::start(start(table, "first", open, &[]))
        .await
        .unwrap();
    let txn = stage(&sink, 1, &named(&[(1, "x")])).await;
    let outcome = commit(&sink, table, 1, None, vec![txn]).await.unwrap();
    assert_eq!(outcome, StreamCommitOutcome::Committed);
    let read = format!("SELECT id::text, name FROM {table}");
    assert_eq!(sql(&[&read]).await, texts(&[&[Some("1"), Some("x")]]));
}
