// SPDX-License-Identifier: Apache-2.0
//! Tests of the sink over a fake server: a catalog, one mark row, and a log of what was applied.

use std::collections::BTreeSet;
use std::sync::{Mutex, PoisonError};

use arrow_array::{Int64Array, StringArray};
use futures::{FutureExt as _, TryStreamExt as _};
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
    token: Option<String>,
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
            let made = self.mark.is_none();
            self.mark.get_or_insert_with(|| Row {
                query: value(4).unwrap(),
                oid: value(5).unwrap(),
                epoch: None,
                writer: value(7),
                token: value(8),
            });
            Ok(made.then(|| vec![value(1)]).into_iter().collect())
        } else if text.starts_with("SELECT format::text") {
            let row = self.mark.clone().unwrap();
            Ok(vec![vec![
                Some("1".to_owned()),
                Some(row.query),
                Some(row.oid),
                row.epoch,
                row.writer,
                row.token,
                self.server
                    .with(|database| database.catalog.mark_oid(&value(3).unwrap())),
            ]])
        } else if text.starts_with("UPDATE") {
            let row = self.mark.as_mut().unwrap();
            if text.contains("CASE") {
                if Some(&row.query) != value(3).as_ref() {
                    row.epoch = None;
                }
                row.query = value(3).unwrap();
                row.writer = value(4);
                row.token = value(5);
            } else if text.contains("query_id = $3") {
                row.query = value(3).unwrap();
                row.writer = value(4);
                row.token = value(5);
                row.epoch = value(6);
                row.oid = value(7).unwrap();
            } else {
                row.epoch = value(3);
                row.query = value(4).unwrap();
                row.writer = value(7);
                row.token = value(8);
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

/// Restarts in a row: a run follows each run before it, and itself.
struct Restarts;

impl Lineage for Restarts {
    fn follows(&self, _: &str) -> bool {
        true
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
    let deletes = more.iter().any(|(name, _)| *name == "deleteColumn");
    let mut fields = fields();
    if !deletes {
        fields.truncate(2);
    }
    Start {
        id: sink_id(),
        query: QUERY,
        scope: None,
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

fn cleanup(writers: &BTreeSet<WriterId>) -> StagedCleanup<'_> {
    StagedCleanup {
        generation: 1,
        writer: WriterId([2; 16]),
        committed_through: Some(EpochId(1)),
        closed_through: Some(EpochId(1)),
        floor: None,
        keep: &[],
        writers,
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
        released: krishiv_stream::ReleasedThrough::default(),
        first_epoch: krishiv_types::stream::EpochId(0),
        writer: WriterId([1; 16]),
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
    stage_in(sink, 0, epoch, batch).await
}

async fn stage_in(
    sink: &PostgresSink,
    generation: u32,
    epoch: u64,
    batch: Option<Batch>,
) -> PreparedTxn {
    let mut writer = sink.writer(&context(generation)).unwrap();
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
            token: None,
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
        .recover(QUERY, &sink_id(), cleanup(&BTreeSet::new()))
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
        .recover(QUERY, &sink_id(), cleanup(&BTreeSet::new()))
        .await
        .unwrap_err();
}

#[tokio::test]
async fn a_higher_token_fences_the_older_deployment() {
    let server = Server::new();
    let with_token = |writer: &str, token| {
        let mut asked = start(&server, &KEYED);
        asked.writer = writer.into();
        asked.token = token;
        asked.scope = Some("pipeline".into());
        asked
    };
    let old = PostgresSink::start(with_token("first", Some(1)))
        .await
        .unwrap();
    let txn = stage(&old, 1, Some(rows(&[(1, None, None)]))).await;
    old.commit(group(1, None), vec![txn]).await.unwrap();
    let mut asked = with_token("other", Some(2));
    asked.query = QueryId(8);
    let new = PostgresSink::start(asked).await.unwrap();
    new.recover(QueryId(8), &sink_id(), cleanup(&BTreeSet::new()))
        .await
        .unwrap();

    let txn = stage(&old, 2, Some(rows(&[(2, None, None)]))).await;
    let error = old.commit(group(2, Some(1)), vec![txn]).await.unwrap_err();
    let text = told(&error);
    assert!(
        text.contains("KRISHIV_SINK_WRITER_FENCED.LOWER_TOKEN"),
        "{text}"
    );

    // Nor may a run without a token, or another query with the same one, take the row.
    for (token, class) in [
        (None, "KRISHIV_SINK_WRITER_FENCED.TOKEN_REQUIRED"),
        (Some(2), "KRISHIV_SINK_WRITER_CONFLICT"),
    ] {
        let mut asked = with_token("third", token);
        asked.query = QueryId(9);
        let third = PostgresSink::start(asked).await.unwrap();
        let error = third
            .recover(QueryId(9), &sink_id(), cleanup(&BTreeSet::new()))
            .await
            .unwrap_err();
        let text = told(&error);
        assert!(text.contains(class), "{text}");
    }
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

/// One row too large to travel in its transaction, so that it is staged in a file.
fn large(id: i64) -> Batch {
    rows(&[(
        id,
        Some(&"x".repeat(super::super::stage::INLINE_BYTES + 1)),
        None,
    )])
}

/// The staged files under the root of `start`, without their names: `g<generation>/e<epoch>`.
async fn staged(store: &Arc<dyn ObjectStore>) -> Vec<String> {
    let place = Path::from("root/q/sinks/sink-0");
    let files: Vec<_> = store.list(Some(&place)).try_collect().await.unwrap();
    let mut files: Vec<String> = files
        .iter()
        .map(|file| {
            let path = file.location.to_string();
            let path = path.strip_prefix("root/q/sinks/sink-0/rows/").unwrap();
            path.rsplit_once('/').unwrap().0.to_owned()
        })
        .collect();
    files.sort();
    files.dedup();
    files
}

/// A run of the query over `store`, started as `writer`.
async fn run(server: &Server, store: &Arc<dyn ObjectStore>, writer: &str) -> PostgresSink {
    let mut asked = start(server, &KEYED);
    asked.store = Arc::clone(store);
    asked.writer = writer.into();
    asked.lineage = Arc::new(Restarts);
    PostgresSink::start(asked).await.unwrap()
}

#[tokio::test]
async fn the_files_of_a_group_go_at_the_next_commit_and_not_before() {
    let server = Server::new();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let sink = run(&server, &store, "first").await;
    let first = stage(&sink, 1, Some(large(1))).await;
    sink.commit(group(1, None), vec![first.clone()])
        .await
        .unwrap();
    assert_eq!(staged(&store).await, ["g0/e1"]);
    // Asked again because the commit was not recorded: the files are still there.
    let again = sink.commit(group(1, None), vec![first]).await.unwrap();
    assert_eq!(again, StreamCommitOutcome::NoOp);
    assert_eq!(staged(&store).await, ["g0/e1"]);

    let second = stage(&sink, 2, Some(large(2))).await;
    sink.commit(group(2, Some(1)), vec![second]).await.unwrap();
    assert_eq!(staged(&store).await, ["g0/e2"]);
    // A group without rows cleans up too.
    sink.commit(group(3, Some(2)), Vec::new()).await.unwrap();
    assert!(staged(&store).await.is_empty());
}

#[tokio::test]
async fn a_restart_leaves_only_the_files_that_are_named_or_in_the_floor() {
    let server = Server::new();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let ours = BTreeSet::from([WriterId([1; 16])]);
    // Three runs that each stopped after a commit, so none deleted its own files.
    for (epoch, before) in [(1, None), (2, Some(1)), (3, Some(2))] {
        let sink = run(&server, &store, &format!("run-{epoch}")).await;
        let run_cleanup = StagedCleanup {
            generation: 0,
            committed_through: before.map(EpochId),
            ..cleanup(&ours)
        };
        sink.recover(QUERY, &sink_id(), run_cleanup).await.unwrap();
        let txn = stage(&sink, epoch, Some(large(1))).await;
        sink.commit(group(epoch, before), vec![txn]).await.unwrap();
    }
    let sink = run(&server, &store, "last").await;
    let named = stage(&sink, 4, Some(large(4))).await;
    stage(&sink, 5, Some(large(5))).await;
    assert_eq!(
        staged(&store).await,
        ["g0/e1", "g0/e2", "g0/e3", "g0/e4", "g0/e5"]
    );
    let floor = Some((0, EpochId(1)));
    let keep = [named];
    let last_cleanup = StagedCleanup {
        committed_through: Some(EpochId(3)),
        floor,
        keep: &keep,
        ..cleanup(&ours)
    };
    sink.recover(QUERY, &sink_id(), last_cleanup).await.unwrap();
    assert_eq!(staged(&store).await, ["g0/e1", "g0/e4"]);
}

#[tokio::test]
async fn a_restart_applies_a_prepared_group_from_its_files() {
    let server = Server::new();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let first = run(&server, &store, "first").await;
    let done = stage(&first, 1, Some(large(1))).await;
    first.commit(group(1, None), vec![done]).await.unwrap();
    let prepared = stage(&first, 2, Some(large(2))).await;
    drop(first);
    let before = server.with(|database| database.applied.clone());

    let second = run(&server, &store, "second").await;
    let keep = [prepared.clone()];
    let ours = BTreeSet::from([WriterId([1; 16])]);
    let second_cleanup = StagedCleanup {
        keep: &keep,
        ..cleanup(&ours)
    };
    second
        .recover(QUERY, &sink_id(), second_cleanup)
        .await
        .unwrap();
    assert_eq!(staged(&store).await, ["g0/e2"]);
    let mut key = group(2, Some(1));
    key.recovered = true;
    key.recovered_set_has_files = true;
    let outcome = second.commit(key, vec![prepared]).await.unwrap();
    assert_eq!(outcome, StreamCommitOutcome::Committed);
    let added = server.with(|database| database.applied[before.len()..].to_vec());
    assert_eq!(added, before, "the statements of one such group, once");
    let epoch = server.with(|database| database.mark.clone().unwrap().epoch);
    assert_eq!(epoch.as_deref(), Some("2"));

    let next = stage_in(&second, 1, 3, Some(large(3))).await;
    second.commit(group(3, Some(2)), vec![next]).await.unwrap();
    assert_eq!(staged(&store).await, ["g1/e3"]);
}

/// The old mark alone says whether the group is stored, so a restart that looks elsewhere may not
/// apply it.
#[tokio::test]
async fn a_restart_that_writes_elsewhere_is_refused_while_rows_wait() {
    let server = Server::new();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let first = run(&server, &store, "first").await;
    let prepared = stage(&first, 2, Some(large(2))).await;
    let empty = stage(&first, 2, None).await;
    drop(first);
    let ours = BTreeSet::from([WriterId([1; 16])]);
    let restart = async |more: &[(&'static str, &'static str)],
                         place: &str,
                         through: Option<u64>,
                         keep: &PreparedTxn| {
        let options = [&KEYED[..], more].concat();
        let mut asked = start(&server, &options);
        asked.store = Arc::clone(&store);
        asked.writer = "second".into();
        asked.lineage = Arc::new(Restarts);
        asked.place = place.into();
        let sink = PostgresSink::start(asked).await.unwrap();
        let keep = [keep.clone()];
        let asked = StagedCleanup {
            committed_through: through.map(EpochId),
            keep: &keep,
            ..cleanup(&ours)
        };
        sink.recover(QUERY, &sink_id(), asked).await
    };
    let same = "postgresql://db:5432/app";
    let other = "postgresql://other:5432/app";
    let marks = ("markTable", "other_marks");
    let skip = ("onLostCommitMark", "skip");
    let commit = ("onLostCommitMark", "commit");

    let before = server.with(|database| database.mark.clone().map(|mark| mark.epoch));
    for (more, place, through) in [
        (&[marks][..], same, Some(1)),
        (&[], other, Some(1)),
        (&[], other, None),
    ] {
        let error = restart(more, place, through, &prepared).await.unwrap_err();
        let text = told(&error);
        assert!(text.contains("KRISHIV_STREAM_SINK_CHANGED"), "{text}");
        assert!(text.contains("epoch 2") && text.contains(place), "{text}");
    }
    let after = server.with(|database| database.mark.clone().map(|mark| mark.epoch));
    assert_eq!(after, before, "a refused start claims no mark");
    assert_eq!(staged(&store).await, ["g0/e2"]);

    restart(&[marks], same, Some(1), &empty).await.unwrap();
    restart(&[marks], same, Some(2), &prepared).await.unwrap();
    restart(&[marks, skip], same, Some(1), &prepared)
        .await
        .unwrap();
    restart(&[marks, skip], same, None, &prepared)
        .await
        .unwrap();
    restart(&[commit], other, None, &prepared).await.unwrap();
}

/// A start commits the groups of a finished checkpoint before it recovers the others.
#[tokio::test]
async fn a_recovered_commit_checks_where_its_rows_were_to_go() {
    let server = Server::new();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let first = run(&server, &store, "first").await;
    let prepared = stage(&first, 2, Some(large(2))).await;
    drop(first);
    let commit = async |more: &[(&'static str, &'static str)], place: &str, through| {
        let mut asked = start(&server, &[&KEYED[..], more].concat());
        asked.store = Arc::clone(&store);
        asked.writer = "second".into();
        asked.lineage = Arc::new(Restarts);
        asked.place = place.into();
        let sink = PostgresSink::start(asked).await.unwrap();
        let mut key = group(2, through);
        key.recovered = true;
        key.recovered_set_has_files = true;
        sink.commit(key, vec![prepared.clone()]).await
    };
    let same = "postgresql://db:5432/app";
    let other = "postgresql://other:5432/app";
    for (more, place) in [(&[("markTable", "other_marks")][..], same), (&[], other)] {
        let text = told(&commit(more, place, None).await.unwrap_err());
        assert!(text.contains("KRISHIV_STREAM_SINK_CHANGED"), "{text}");
    }
    // The mark table of the same name is another one now, and empty.
    server.with(|database| database.catalog.recreate_marks());
    let text = told(&commit(&[], same, None).await.unwrap_err());
    assert!(text.contains("KRISHIV_STREAM_SINK_CHANGED"), "{text}");
    assert!(server.with(|database| database.applied.is_empty() && database.mark.is_none()));

    // Left out whether or not an earlier epoch is known, and whatever the mark there holds.
    let skip = [("onLostCommitMark", "skip")];
    let stored = |epoch: Option<&str>| {
        Some(Row {
            query: QUERY.to_string(),
            oid: "100".into(),
            epoch: epoch.map(str::to_owned),
            writer: Some("first".into()),
            token: None,
        })
    };
    for (through, mark) in [
        (Some(1), None),
        (None, None),
        (None, stored(None)),
        (Some(1), stored(Some("1"))),
    ] {
        server.with(|database| database.mark = mark);
        commit(&skip, other, through).await.unwrap();
        let (applied, mark) =
            server.with(|database| (database.applied.len(), database.mark.clone()));
        assert_eq!(applied, 0, "{through:?}");
        assert_eq!(mark.unwrap().epoch.as_deref(), Some("2"), "{through:?}");
    }
    server.with(|database| database.mark = None);
    let accept = [("onLostCommitMark", "commit")];
    let done = commit(&accept, other, None).await.unwrap();
    assert_eq!(done, StreamCommitOutcome::Committed);
    assert!(server.with(|database| !database.applied.is_empty()));
}

/// `txn` as an engine before format 2 staged it: the rows alone, without where they were to go.
fn in_format_1(mut txn: PreparedTxn) -> PreparedTxn {
    let TxnPayload::Inline(bytes) = &txn.payload else {
        panic!("{txn:?}");
    };
    let old = Destination::split(stage::FORMAT, bytes, "").unwrap().rows;
    txn.payload = TxnPayload::Inline(old.to_vec().into());
    txn.format_version = 1;
    txn
}

/// `txn` as an engine with format 2 staged it: with where the rows were to go, but without the scope of
/// the mark row and what the rows mean.
fn in_format_2(mut txn: PreparedTxn) -> PreparedTxn {
    let TxnPayload::Inline(bytes) = &txn.payload else {
        panic!("{txn:?}");
    };
    let framed = Destination::split(stage::FORMAT, bytes, "").unwrap();
    let named = framed.destination.unwrap();
    let texts = [&named.place, &named.target_name, &named.mark_table];
    let length = 8 + texts.iter().map(|text| 2 + text.len()).sum::<usize>();
    let mut old = bytes[..length].to_vec();
    old.extend_from_slice(framed.rows);
    txn.payload = TxnPayload::Inline(old.into());
    txn.format_version = 2;
    txn
}

/// Only a mark that holds their epoch answers for them: an older one may be a copy of the mark table
/// from before they were stored, with the same query and target.
#[tokio::test]
async fn rows_staged_in_the_older_format_are_applied_only_when_the_user_says_so() {
    let ours = BTreeSet::from([WriterId([1; 16])]);
    let stored = |epoch: Option<&str>| {
        Some(Row {
            query: QUERY.to_string(),
            oid: "100".into(),
            epoch: epoch.map(str::to_owned),
            writer: Some("first".into()),
            token: None,
        })
    };
    // Both ways into a restart: the group's commit comes first, or the recovery does.
    for recovers in [false, true] {
        let server = Server::new();
        let options = |more: &[(&'static str, &'static str)]| {
            let mut asked = start(&server, &[&KEYED[..1], more].concat());
            asked.lineage = Arc::new(Restarts);
            asked
        };
        let sink = PostgresSink::start(options(&[])).await.unwrap();
        let txn = in_format_1(stage(&sink, 2, Some(rows(&[(1, None, None)]))).await);
        let keep = [txn.clone()];
        let run = async |sink: &PostgresSink, through: Option<u64>| {
            if recovers {
                let asked = StagedCleanup {
                    committed_through: through.map(EpochId),
                    keep: &keep,
                    ..cleanup(&ours)
                };
                sink.recover(QUERY, &sink_id(), asked).await?;
            }
            let key = StreamCommit {
                recovered: true,
                recovered_set_has_files: true,
                ..group(2, through)
            };
            sink.commit(key, vec![txn.clone()]).await
        };
        let state = || server.with(|database| (database.applied.len(), database.mark.clone()));

        for (mark, through) in [
            (None, None),
            (stored(None), None),
            (stored(Some("1")), None),
            (stored(Some("1")), Some(1)),
        ] {
            server.with(|database| database.mark = mark.clone());
            let text = told(&run(&sink, through).await.unwrap_err());
            assert!(text.contains("KRISHIV_STREAM_SINK_CHANGED"), "{text}");
            assert!(text.contains("epoch 2 "), "{text}");
            assert_eq!(state(), (0, mark), "a refused start changes nothing");
        }

        server.with(|database| database.mark = stored(Some("2")));
        let done = run(&sink, None).await.unwrap();
        assert_eq!((done, state().0), (StreamCommitOutcome::NoOp, 0));

        for (choice, applied) in [("skip", 0), ("commit", 1)] {
            server.with(|database| database.mark = stored(None));
            let asked = options(&[("onLostCommitMark", choice)]);
            let sink = PostgresSink::start(asked).await.unwrap();
            let done = run(&sink, None).await.unwrap();
            assert_eq!(done, StreamCommitOutcome::Committed, "{choice}");
            let (rows, mark) = state();
            assert_eq!(rows, applied, "{choice}");
            assert_eq!(mark.unwrap().epoch.as_deref(), Some("2"), "{choice}");
        }
    }
}

/// A group of rows in the older format and newer ones: a mark at the older rows has them stored, and
/// the newer ones are written, whatever the option for a lost mark says.
#[tokio::test]
async fn newer_rows_are_written_beside_older_ones_that_the_mark_holds() {
    for (choice, stored, written) in [
        ("fail", "2", Some(1)),
        ("skip", "2", Some(1)),
        ("commit", "2", Some(1)),
        ("fail", "1", None),
        ("skip", "1", Some(0)),
    ] {
        let server = Server::new();
        let choice_of = [("onLostCommitMark", choice)];
        let mut asked = start(&server, &[&KEYED[..1], &choice_of[..]].concat());
        asked.lineage = Arc::new(Restarts);
        let sink = PostgresSink::start(asked).await.unwrap();
        let old = in_format_1(stage(&sink, 2, Some(rows(&[(1, None, None)]))).await);
        let new = stage(&sink, 3, Some(rows(&[(2, None, None)]))).await;
        server.with(|database| {
            database.mark = Some(Row {
                query: QUERY.to_string(),
                oid: "100".into(),
                epoch: Some(stored.into()),
                writer: Some("first".into()),
                token: None,
            });
        });
        let mut key = group(3, None);
        key.recovered = true;
        key.recovered_set_has_files = true;
        let done = sink.commit(key, vec![old, new]).await;
        let (applied, mark) =
            server.with(|database| (database.applied.len(), database.mark.clone()));
        let epoch = mark.unwrap().epoch;
        let Some(written) = written else {
            let text = told(&done.unwrap_err());
            assert!(text.contains("KRISHIV_STREAM_SINK_CHANGED"), "{text}");
            assert_eq!((applied, epoch.as_deref()), (0, Some(stored)));
            continue;
        };
        assert_eq!(done.unwrap(), StreamCommitOutcome::Committed, "{choice}");
        assert_eq!(applied, written, "{choice} {stored}");
        assert_eq!(epoch.as_deref(), Some("3"), "{choice} {stored}");
    }
}

/// A mark table that was made again while the query runs holds no mark for what waits.
#[tokio::test]
async fn a_mark_table_made_again_under_a_running_query_stops_it() {
    let server = Server::new();
    let sink = PostgresSink::start(start(&server, &KEYED)).await.unwrap();
    let first = stage(&sink, 1, Some(rows(&[(1, None, None)]))).await;
    sink.commit(group(1, None), vec![first]).await.unwrap();
    let next = stage(&sink, 2, Some(rows(&[(2, None, None)]))).await;
    server.with(|database| {
        database.catalog.recreate_marks();
        database.mark = None;
    });
    let text = told(
        &sink
            .commit(group(2, Some(1)), vec![next])
            .await
            .unwrap_err(),
    );
    assert!(text.contains("dropped and created again"), "{text}");
    let ours = BTreeSet::from([WriterId([1; 16])]);
    let text = told(
        &sink
            .recover(QUERY, &sink_id(), cleanup(&ours))
            .await
            .unwrap_err(),
    );
    assert!(text.contains("dropped and created again"), "{text}");
    let (applied, mark) = server.with(|database| (database.applied.len(), database.mark.clone()));
    assert_eq!((applied, mark), (1, None));
}

/// A restart of the query `first` began, on the same server and files.
fn again(
    server: &Server,
    store: &Arc<dyn ObjectStore>,
    more: &[(&'static str, &'static str)],
) -> Start {
    let mut asked = start(server, more);
    asked.store = Arc::clone(store);
    asked.writer = "second".into();
    asked.lineage = Arc::new(Restarts);
    asked
}

/// Recovers with `txn` waiting, and commits it when `recovers` is false.
async fn meet(sink: &PostgresSink, txn: &PreparedTxn, recovers: bool) -> Result<()> {
    if recovers {
        let ours = BTreeSet::from([WriterId([1; 16])]);
        let keep = [txn.clone()];
        let asked = StagedCleanup {
            keep: &keep,
            ..cleanup(&ours)
        };
        return sink.recover(QUERY, &sink_id(), asked).await.map(|_| ());
    }
    let key = StreamCommit {
        recovered: true,
        recovered_set_has_files: txn.has_file_actions,
        ..group(2, Some(1))
    };
    sink.commit(key, vec![txn.clone()]).await.map(|_| ())
}

fn applied(server: &Server) -> usize {
    server.with(|database| database.applied.len())
}

/// The same bytes would be other changes: a delete would be written, or a row would be added twice.
#[tokio::test]
async fn a_changed_key_or_delete_column_is_refused_while_rows_wait() {
    let key = &KEYED[..1];
    for (before, after) in [
        (&KEYED[..], key),
        (key, &KEYED[..]),
        (key, &[][..]),
        (&[][..], key),
    ] {
        for recovers in [false, true] {
            let server = Server::new();
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let first = PostgresSink::start(again(&server, &store, before))
                .await
                .unwrap();
            let committed = stage(&first, 1, Some(rows(&[(1, None, None)]))).await;
            first.commit(group(1, None), vec![committed]).await.unwrap();
            let waiting = stage(&first, 2, Some(rows(&[(1, Some("a"), Some(true))]))).await;
            let stored = applied(&server);

            let changed = PostgresSink::start(again(&server, &store, after))
                .await
                .unwrap();
            let text = told(&meet(&changed, &waiting, recovers).await.unwrap_err());
            assert!(text.contains("KRISHIV_STREAM_SINK_CHANGED"), "{text}");
            assert!(text.contains("epoch 2 "), "{text}");
            assert!(text.contains(&first.shared.meaning.to_string()), "{text}");
            assert!(text.contains(&changed.shared.meaning.to_string()), "{text}");
            assert_eq!(applied(&server), stored);

            let same = PostgresSink::start(again(&server, &store, before))
                .await
                .unwrap();
            meet(&same, &waiting, false).await.unwrap();
            assert!(applied(&server) > stored);
        }
    }
}

/// `skip` leaves out the rows of another mark, so what they mean is no matter; `commit` applies them.
#[tokio::test]
async fn rows_of_another_mark_are_judged_by_their_meaning_only_when_they_are_applied() {
    for (choice, refused) in [("skip", false), ("commit", true)] {
        let server = Server::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let first = PostgresSink::start(again(&server, &store, &KEYED))
            .await
            .unwrap();
        let waiting = stage(&first, 2, Some(rows(&[(1, None, Some(true))]))).await;
        let options = [KEYED[0], ("onLostCommitMark", choice)];
        let mut asked = again(&server, &store, &options);
        asked.place = "postgresql://other:5432/app".into();
        let sink = PostgresSink::start(asked).await.unwrap();
        let done = meet(&sink, &waiting, false).await;
        assert_eq!(done.is_err(), refused, "{choice}");
        assert_eq!(applied(&server), 0, "{choice}");
    }
}

/// Formats 1 and 2 do not say whether their last column marks deleted rows.
#[tokio::test]
async fn older_rows_are_refused_where_a_delete_column_could_be_meant() {
    let accept = ("onLostCommitMark", "commit");
    for (options, refused) in [
        (&[KEYED[0], KEYED[1], accept][..], true),
        (&[KEYED[0], accept][..], false),
    ] {
        let server = Server::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let sink = PostgresSink::start(again(&server, &store, options))
            .await
            .unwrap();
        let old = in_format_1(stage(&sink, 2, Some(rows(&[(1, None, None)]))).await);
        let done = meet(&sink, &old, false).await;
        assert_eq!(applied(&server), usize::from(!refused));
        if refused {
            let text = told(&done.unwrap_err());
            assert!(text.contains("KRISHIV_STREAM_SINK_CHANGED"), "{text}");
            assert!(text.contains("older version"), "{text}");
        } else {
            done.unwrap();
        }
    }
}

/// The flows of a pipeline have one scope, and each its own mark row: the target is part of it.
#[tokio::test]
async fn a_pipelines_mark_belongs_to_the_pipeline_and_the_table() {
    let server = Server::new();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut asked = again(&server, &store, &KEYED);
    asked.scope = Some("sales".into());
    let first = PostgresSink::start(asked).await.unwrap();
    let scope = first.shared.owner.scope.clone();
    assert!(
        scope.starts_with("sales/") && scope.contains("events"),
        "{scope}"
    );
    let waiting = stage(&first, 2, Some(rows(&[(1, None, None)]))).await;

    let own = PostgresSink::start(again(&server, &store, &KEYED))
        .await
        .unwrap();
    assert_eq!(own.shared.owner.scope, QUERY.to_string());
    let text = told(&meet(&own, &waiting, true).await.unwrap_err());
    assert!(text.contains("KRISHIV_STREAM_SINK_CHANGED"), "{text}");
    assert!(text.contains(&scope), "{text}");
    assert_eq!(applied(&server), 0);
}

/// The mark of older rows is in the row of the query. The row of a scope that is set for the first time
/// is empty, and must not let a group that is stored already be applied again.
#[tokio::test]
async fn older_rows_are_not_applied_again_when_a_scope_is_set_for_the_first_time() {
    let older: [fn(PreparedTxn) -> PreparedTxn; 2] = [in_format_1, in_format_2];
    for old in older {
        let server = Server::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let key = &KEYED[..1];
        let own = PostgresSink::start(again(&server, &store, key))
            .await
            .unwrap();
        let staged = stage(&own, 2, Some(rows(&[(1, None, None)]))).await;
        let waiting = old(staged.clone());
        own.commit(group(2, Some(1)), vec![staged]).await.unwrap();
        assert_eq!(applied(&server), 1);

        // The checkpoint did not hear of that commit, and the new scope has a row of its own.
        server.with(|database| database.mark = None);
        let mut asked = again(&server, &store, key);
        asked.scope = Some("sales".into());
        let scoped = PostgresSink::start(asked).await.unwrap();
        for recovers in [true, false] {
            assert!(meet(&scoped, &waiting, recovers).await.is_err());
        }
        assert_eq!(applied(&server), 1);
    }
}

/// A query that wrote a lake table and now writes here: its open files are not ours to judge.
#[tokio::test]
async fn open_rows_of_another_kind_of_sink_stop_the_start_and_its_empty_epochs_do_not() {
    let server = Server::new();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let sink = PostgresSink::start(again(&server, &store, &KEYED))
        .await
        .unwrap();
    let mut other = stage(&sink, 2, Some(rows(&[(1, None, None)]))).await;
    other.payload = TxnPayload::Inline(br#"{"files":[]}"#.to_vec().into());
    for recovers in [false, true] {
        other.has_file_actions = true;
        let text = told(&meet(&sink, &other, recovers).await.unwrap_err());
        assert!(text.contains("KRISHIV_STREAM_SINK_CHANGED"), "{text}");
        assert!(text.contains("a sink of another kind"), "{text}");
        other.has_file_actions = false;
        meet(&sink, &other, recovers).await.unwrap();
    }
    assert_eq!(applied(&server), 0);
}

/// A deployment of the pipeline `sales` with its own checkpoint, and so its own query id.
async fn deployed(
    server: &Server,
    store: &Arc<dyn ObjectStore>,
    (query, token): (QueryId, i64),
    more: &[(&'static str, &'static str)],
) -> PostgresSink {
    let more: Vec<_> = KEYED.iter().chain(more).copied().collect();
    let mut asked = again(server, store, &more);
    asked.query = query;
    asked.token = Some(token);
    asked.scope = Some("sales".into());
    PostgresSink::start(asked).await.unwrap()
}

/// The start that leaves the rows out reaches the same database by another name and stops before its
/// commit. The next one uses the old name again and must not find an empty mark of its own.
#[tokio::test]
async fn skipped_rows_stay_out_when_the_server_is_named_differently_in_between() {
    const OTHER: QueryId = QueryId(8);
    for deleted in [false, true] {
        let server = Server::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let old = deployed(&server, &store, (QUERY, 1), &[]).await;
        let waiting = stage(&old, 2, Some(rows(&[(1, None, None)]))).await;
        old.commit(group(2, None), vec![waiting.clone()])
            .await
            .unwrap();
        let once = applied(&server);
        if deleted {
            server.with(|database| database.mark = None);
        } else {
            let new = deployed(&server, &store, (OTHER, 2), &[]).await;
            new.recover(OTHER, &sink_id(), cleanup(&BTreeSet::new()))
                .await
                .unwrap();
        }

        let more = [&KEYED[..], &[("onLostCommitMark", "skip")]].concat();
        let mut asked = again(&server, &store, &more);
        asked.token = Some(3);
        asked.scope = Some("sales".into());
        asked.place = "postgresql://alias:5432/app".into();
        let alias = PostgresSink::start(asked).await.unwrap();
        meet(&alias, &waiting, true).await.unwrap();
        let (query, epoch, _) = marked(&server).unwrap();
        assert_eq!((query, epoch.as_deref()), (QUERY.to_string(), Some("2")));

        let back = deployed(&server, &store, (QUERY, 3), &[]).await;
        meet(&back, &waiting, true).await.unwrap();
        meet(&back, &waiting, false).await.unwrap();
        assert_eq!(applied(&server), once, "{deleted}");
    }
}

/// What the mark row says: its query, its epoch and its token.
fn marked(server: &Server) -> Option<(String, Option<String>, Option<String>)> {
    server.with(|database| {
        database
            .mark
            .clone()
            .map(|row| (row.query, row.epoch, row.token))
    })
}

/// The older deployment committed its rows and stopped before its checkpoint heard of it; the newer
/// one then took the mark row that said so, or someone deleted it.
#[tokio::test]
async fn rows_whose_mark_is_replaced_are_not_written_again_unless_the_user_says_so() {
    const OTHER: QueryId = QueryId(8);
    for (deleted, on_lost) in [
        (false, "skip"),
        (false, "commit"),
        (true, "skip"),
        (true, "commit"),
    ] {
        let server = Server::new();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let old = deployed(&server, &store, (QUERY, 1), &[]).await;
        let waiting = stage(&old, 2, Some(rows(&[(1, None, None)]))).await;
        old.commit(group(2, None), vec![waiting.clone()])
            .await
            .unwrap();
        let once = applied(&server);
        if deleted {
            server.with(|database| database.mark = None);
        } else {
            let new = deployed(&server, &store, (OTHER, 2), &[]).await;
            new.recover(OTHER, &sink_id(), cleanup(&BTreeSet::new()))
                .await
                .unwrap();
        }
        let before = marked(&server);

        // No start gets past it, and none leaves a row that the next one would take for its own.
        for recovers in [true, true, false, true] {
            let back = deployed(&server, &store, (QUERY, 3), &[]).await;
            let text = told(&meet(&back, &waiting, recovers).await.unwrap_err());
            // A commit before the claim knows from the checkpoint that an older group is missing too.
            let class = if recovers { "REPLACED" } else { "LOST" };
            let class = format!("KRISHIV_STREAM_COMMIT_MARK_{class}");
            assert!(text.contains(&class), "{text}");
            assert_eq!(marked(&server), before, "{recovers}");
        }
        assert_eq!(applied(&server), once);

        // The choice holds also when the first start that made it stops before its commit.
        let more = [("onLostCommitMark", on_lost)];
        for _ in 0..2 {
            let back = deployed(&server, &store, (QUERY, 3), &more).await;
            meet(&back, &waiting, true).await.unwrap();
        }
        let back = deployed(&server, &store, (QUERY, 3), &more).await;
        meet(&back, &waiting, true).await.unwrap();
        meet(&back, &waiting, false).await.unwrap();
        let times = if on_lost == "skip" { 1 } else { 2 };
        assert_eq!(applied(&server), times * once, "{deleted} {on_lost}");
        let (query, epoch, _) = marked(&server).unwrap();
        assert_eq!((query, epoch.as_deref()), (QUERY.to_string(), Some("2")));
    }
}
