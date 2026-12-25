// SPDX-License-Identifier: Apache-2.0
//! Tests of the sink over a fake server: a catalog, one mark row, and a log of what was applied.

use std::sync::{Mutex, PoisonError};

use arrow_array::{Int64Array, StringArray};
use futures::FutureExt as _;
use krishiv_kernels::datetime::resolve_zone;
use krishiv_types::stream::TaskId;
use object_store::memory::InMemory;
use tokio_postgres::types::Type;

use super::super::checks::tests::{Catalog, fields};
use super::super::group::Texts;
use super::*;
use crate::write::encode::Parameter;
use crate::write::session::CommitError;

/// The mark row's columns that a commit reads and changes.
#[derive(Debug, Clone, Default, PartialEq)]
struct Row {
    query: String,
    oid: String,
    epoch: Option<String>,
    writer: Option<String>,
}

#[derive(Default)]
struct Database {
    catalog: Catalog,
    mark: Option<Row>,
    /// The statements with rows, of committed transactions.
    applied: Vec<String>,
    opened: usize,
    /// The next sessions that cannot be opened.
    refuse: usize,
}

#[derive(Clone, Default)]
struct Server(Arc<Mutex<Database>>);

impl Server {
    fn new() -> Self {
        let server = Self::default();
        server.with(|database| database.catalog = Catalog::new());
        server
    }

    fn with<T>(&self, run: impl FnOnce(&mut Database) -> T) -> T {
        run(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

impl Open for Server {
    fn open(&self) -> BoxFuture<'_, Result<Box<dyn Transactions>, OpenError>> {
        let opened = self.with(|database| {
            database.opened += 1;
            if database.refuse == 0 {
                return Ok(());
            }
            database.refuse -= 1;
            Err(OpenError::Server(ServerError::new(
                "the server is starting up".into(),
                Some("57P03".into()),
                None,
                "refused",
            )))
        });
        let session = opened.map(|()| {
            Box::new(Connection {
                server: self.clone(),
                mark: None,
                applied: Vec::new(),
            }) as Box<dyn Transactions>
        });
        Box::pin(async { session })
    }
}

/// One session, with what its transaction has changed so far.
struct Connection {
    server: Server,
    mark: Option<Row>,
    applied: Vec<String>,
}

impl Transactions for Connection {
    fn begin<'a>(&'a mut self, _: &'a Limits) -> BoxFuture<'a, Result<(), ServerError>> {
        self.mark = self.server.with(|database| database.mark.clone());
        self.applied.clear();
        Box::pin(async { Ok(()) })
    }

    fn ask<'a>(
        &'a mut self,
        text: &'a str,
        values: &'a [Option<&'a str>],
    ) -> BoxFuture<'a, Result<Texts, ServerError>> {
        let value = |number: usize| values.get(number - 1).copied().flatten().map(str::to_owned);
        let answer = if text.starts_with("INSERT INTO") {
            self.mark.get_or_insert_with(|| Row {
                query: value(4).unwrap(),
                oid: value(5).unwrap(),
                epoch: None,
                writer: value(7),
            });
            Ok(Vec::new())
        } else if text.starts_with("SELECT format::text") {
            let row = self.mark.clone().unwrap();
            Ok(vec![vec![
                Some("1".to_owned()),
                Some(row.query),
                Some(row.oid),
                row.epoch,
                row.writer,
                None,
            ]])
        } else if text.starts_with("UPDATE") {
            let row = self.mark.as_mut().unwrap();
            if text.contains("CASE") {
                if Some(&row.query) != value(3).as_ref() {
                    row.epoch = None;
                }
                row.query = value(3).unwrap();
                row.writer = value(4);
            } else {
                row.epoch = value(3);
                row.query = value(4).unwrap();
                row.writer = value(7);
            }
            Ok(vec![vec![value(1)]])
        } else {
            self.server
                .with(|database| database.catalog.ask(text, values).now_or_never().unwrap())
        };
        Box::pin(async { answer })
    }

    fn apply<'a>(
        &'a mut self,
        text: &'a str,
        types: &'a [Type],
        values: &'a [Parameter<'a>],
    ) -> BoxFuture<'a, Result<u64, ServerError>> {
        let changed = if text.starts_with("CREATE") {
            self.server.with(|database| {
                database
                    .catalog
                    .apply(text, types, values)
                    .now_or_never()
                    .unwrap()
            })
        } else {
            self.applied.push(text.to_owned());
            Ok(1)
        };
        Box::pin(async { changed })
    }

    fn commit(&mut self) -> BoxFuture<'_, Result<(), CommitError>> {
        let (mark, applied) = (self.mark.take(), std::mem::take(&mut self.applied));
        self.server.with(|database| {
            database.mark = mark;
            database.applied.extend(applied);
        });
        Box::pin(async { Ok(()) })
    }

    fn rollback(&mut self) -> BoxFuture<'_, Result<(), ServerError>> {
        self.applied.clear();
        Box::pin(async { Ok(()) })
    }
}

/// The run `first` came before every run.
struct FromFirst;

impl Lineage for FromFirst {
    fn follows(&self, stored: &str) -> bool {
        stored == "first"
    }
}

const QUERY: QueryId = QueryId(7);
const BASE: [(&str, &str); 4] = [
    ("url", "jdbc:postgresql://db/app"),
    ("dbtable", "events"),
    ("retryBackoff", "0 seconds"),
    ("maxRetries", "2"),
];
const KEYED: [(&str, &str); 2] = [("upsertKey", "id"), ("deleteColumn", "gone")];

fn sink_id() -> SinkId {
    SinkId::parse("sink-0").unwrap()
}

fn start(server: &Server, more: &[(&'static str, &'static str)]) -> Start {
    let keyed = more.iter().any(|(name, _)| *name == "upsertKey");
    let mut fields = fields();
    if !keyed {
        fields.truncate(2);
    }
    Start {
        id: sink_id(),
        query: QUERY,
        scope: QUERY.to_string(),
        options: SinkOptions::parse(BASE.into_iter().chain(more.iter().copied())).unwrap(),
        fields,
        unique: vec![vec![0]],
        update: false,
        names: Names {
            case_sensitive: false,
        },
        zone: resolve_zone("UTC").unwrap(),
        zone_name: "UTC".into(),
        writer: "first".into(),
        token: None,
        lineage: Arc::new(FromFirst),
        store: Arc::new(InMemory::new()),
        root: Path::from("root/q"),
        place: "postgresql://db:5432/app".into(),
        open: Arc::new(server.clone()),
    }
}

fn context(generation: u32) -> StreamTaskContext {
    StreamTaskContext {
        query: QUERY,
        task: TaskId {
            fragment: 0,
            partition: 0,
        },
        generation,
        conf: Arc::default(),
        key_groups: 0..1,
        exec: krishiv_exec::testing::standalone_task_context().unwrap(),
    }
}

/// Rows of `(id, name, gone)`.
fn rows(rows: &[(i64, Option<&str>, Option<bool>)]) -> Batch {
    let ids: Int64Array = rows.iter().map(|row| Some(row.0)).collect();
    let names: StringArray = rows.iter().map(|row| row.1).collect();
    let gone: BooleanArray = rows.iter().map(|row| row.2).collect();
    Batch::new(
        RecordBatch::try_from_iter([
            ("ID", Arc::new(ids) as ArrayRef),
            ("name", Arc::new(names) as ArrayRef),
            ("gone", Arc::new(gone) as ArrayRef),
        ])
        .unwrap(),
    )
}

async fn stage(sink: &PostgresSink, epoch: u64, batch: Option<Batch>) -> PreparedTxn {
    let mut writer = sink.writer(&context(0)).unwrap();
    if let Some(batch) = batch {
        writer.write(&batch).await.unwrap();
    }
    writer.prepare(EpochId(epoch)).await.unwrap()
}

fn group(epoch: u64, through: Option<u64>) -> StreamCommit {
    StreamCommit {
        query_id: QUERY,
        sink_id: sink_id(),
        c: EpochId(epoch),
        committed_through: through.map(EpochId),
        recovered: false,
        recovered_set_has_files: false,
    }
}

/// The error's class and message.
fn told(error: &KrishivError) -> String {
    format!("{:?} {error}", error.error_class())
}

#[tokio::test]
async fn other_deliveries_and_an_update_without_a_key_are_refused_before_a_connection() {
    let server = Server::new();
    let asked = start(&server, &[KEYED[0], KEYED[1], ("delivery", "idempotent")]);
    let error = PostgresSink::start(asked).await.unwrap_err();
    assert!(told(&error).contains("exactly_once"), "{error}");
    let mut asked = start(&server, &[]);
    asked.update = true;
    let error = PostgresSink::start(asked).await.unwrap_err();
    assert!(told(&error).contains("upsertKey"), "{error}");
    assert_eq!(server.with(|database| database.opened), 0);
}

#[tokio::test]
async fn a_key_without_its_unique_index_is_refused_with_the_statement_that_creates_it() {
    let server = Server::new();
    let asked = start(&server, &[("upsertKey", "name"), KEYED[1]]);
    let told = told(&PostgresSink::start(asked).await.unwrap_err());
    assert!(
        told.contains("KRISHIV_STREAM_SINK_KEY_NOT_UNIQUE"),
        "{told}"
    );
    assert!(told.contains("CREATE UNIQUE INDEX"), "{told}");
    assert_eq!(server.with(|database| database.mark.clone()), None);
}

#[tokio::test]
async fn a_key_the_query_is_not_unique_by_is_refused_unless_allowed() {
    let server = Server::new();
    let mut asked = start(&server, &KEYED);
    asked.unique = vec![vec![1]];
    let told = told(&PostgresSink::start(asked).await.unwrap_err());
    assert!(told.contains("KRISHIV_STREAM_SINK_KEY_UNPROVEN"), "{told}");
    assert!(told.contains("unique by (name)"), "{told}");

    let mut asked = start(&server, &[KEYED[0], KEYED[1], ("allowUnprovenKey", "true")]);
    asked.unique = vec![vec![1]];
    PostgresSink::start(asked).await.unwrap();
}

#[tokio::test]
async fn a_group_is_applied_once_with_its_mark() {
    let server = Server::new();
    let sink = PostgresSink::start(start(&server, &KEYED)).await.unwrap();
    let txn = stage(
        &sink,
        3,
        Some(rows(&[
            (1, Some("one"), Some(false)),
            (2, None, Some(true)),
        ])),
    )
    .await;
    assert!(txn.has_file_actions);

    let done = sink
        .commit(group(3, None), vec![txn.clone()])
        .await
        .unwrap();
    assert_eq!(done, StreamCommitOutcome::Committed);
    let applied = server.with(|database| database.applied.clone());
    assert_eq!(applied.len(), 2, "{applied:?}");
    assert!(applied.iter().any(|text| text.starts_with("DELETE")));
    assert!(applied.iter().any(|text| text.contains("ON CONFLICT")));
    let mark = server.with(|database| database.mark.clone()).unwrap();
    assert_eq!(mark.epoch.as_deref(), Some("3"));
    assert_eq!(mark.query, QUERY.to_string());

    // Asked again, as after a lost answer.
    let done = sink.commit(group(3, None), vec![txn]).await.unwrap();
    assert_eq!(done, StreamCommitOutcome::NoOp);
    assert_eq!(server.with(|database| database.applied.len()), 2);
    // The start's connection served both.
    assert_eq!(server.with(|database| database.opened), 1);
}

#[tokio::test]
async fn an_empty_group_touches_nothing() {
    let server = Server::new();
    let sink = PostgresSink::start(start(&server, &KEYED)).await.unwrap();
    let txn = stage(&sink, 1, None).await;
    assert!(!txn.has_file_actions);
    let done = sink.commit(group(1, None), vec![txn]).await.unwrap();
    assert_eq!(done, StreamCommitOutcome::SkippedEmpty);
    assert_eq!(server.with(|database| database.mark.clone()), None);
}

#[tokio::test]
async fn an_older_mark_than_the_checkpoint_is_a_lost_mark() {
    let server = Server::new();
    let sink = PostgresSink::start(start(&server, &KEYED)).await.unwrap();
    let txn = stage(&sink, 6, Some(rows(&[(1, None, None)]))).await;
    // Only a recovered group can be lost: an earlier run may have stored a part of it.
    let recovered = StreamCommit {
        recovered: true,
        recovered_set_has_files: true,
        ..group(6, Some(5))
    };
    let error = sink.commit(recovered, vec![txn]).await.unwrap_err();
    assert!(
        told(&error).contains("KRISHIV_STREAM_COMMIT_MARK_LOST"),
        "{}",
        told(&error)
    );
    assert!(server.with(|database| database.applied.is_empty()));
}

#[tokio::test]
async fn another_run_s_mark_is_a_writer_conflict() {
    let server = Server::new();
    let sink = PostgresSink::start(start(&server, &KEYED)).await.unwrap();
    server.with(|database| {
        database.mark = Some(Row {
            query: QUERY.to_string(),
            oid: "100".into(),
            epoch: Some("9".into()),
            writer: Some("second".into()),
        });
    });
    let txn = stage(&sink, 10, Some(rows(&[(1, None, None)]))).await;
    let error = sink
        .commit(group(10, Some(9)), vec![txn])
        .await
        .unwrap_err();
    assert!(
        told(&error).contains("KRISHIV_SINK_WRITER_CONFLICT"),
        "{}",
        told(&error)
    );
    assert!(server.with(|database| database.applied.is_empty()));
}

#[tokio::test]
async fn a_recovery_claims_the_mark_and_tries_a_busy_server_again() {
    let server = Server::new();
    let first = PostgresSink::start(start(&server, &KEYED)).await.unwrap();
    let txn = stage(&first, 1, Some(rows(&[(1, None, None)]))).await;
    first.commit(group(1, None), vec![txn]).await.unwrap();

    let mut asked = start(&server, &KEYED);
    asked.writer = "second".into();
    let second = PostgresSink::start(asked).await.unwrap();
    drop(second.shared.take().await);
    server.with(|database| database.refuse = 2);
    second
        .recover(QUERY, &sink_id(), 1, Some(EpochId(1)), None, &[])
        .await
        .unwrap();
    let mark = server.with(|database| database.mark.clone()).unwrap();
    assert_eq!(mark.writer.as_deref(), Some("second"));
    assert_eq!(mark.epoch.as_deref(), Some("1"));

    // The first run is fenced off.
    let txn = stage(&first, 2, Some(rows(&[(2, None, None)]))).await;
    let error = first
        .commit(group(2, Some(1)), vec![txn])
        .await
        .unwrap_err();
    assert!(
        told(&error).contains("KRISHIV_SINK_WRITER_CONFLICT"),
        "{}",
        told(&error)
    );

    // One refusal more than the retries allow.
    drop(second.shared.take().await);
    server.with(|database| database.refuse = 3);
    second
        .recover(QUERY, &sink_id(), 1, Some(EpochId(1)), None, &[])
        .await
        .unwrap_err();
}

#[tokio::test]
async fn another_query_s_transactions_are_refused() {
    let server = Server::new();
    let sink = PostgresSink::start(start(&server, &KEYED)).await.unwrap();
    let mut key = group(1, None);
    key.query_id = QueryId(8);
    sink.commit(key, Vec::new()).await.unwrap_err();
    sink.abort(QUERY, &SinkId::parse("sink-1").unwrap(), Vec::new())
        .await
        .unwrap_err();
}

#[tokio::test]
async fn a_value_the_table_cannot_hold_fails_the_task() {
    let server = Server::new();
    let sink = PostgresSink::start(start(&server, &KEYED)).await.unwrap();
    let mut writer = sink.writer(&context(0)).unwrap();
    let error = writer
        .write(&rows(&[(1, Some("a\0b"), None)]))
        .await
        .unwrap_err();
    assert!(told(&error).contains("name"), "{error}");
    // A deleted row needs only its key.
    writer
        .write(&rows(&[(1, Some("a\0b"), Some(true))]))
        .await
        .unwrap();
}
