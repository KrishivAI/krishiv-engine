// SPDX-License-Identifier: Apache-2.0
//! The commits a declared Iceberg REST catalog is sent against the query events (E23): a statement
//! that writes sends one commit request per table version it makes, and the event's `writes` names
//! the snapshot that request adds. A catalog that announces its commits can so be joined with the
//! engine's events by snapshot id. A write that changes nothing and a refused one send none.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::CatalogSetup;
use krishiv_session::events::{EngineEvent, EventSink, QueryEventKind};
use krishiv_session::{EngineRuntime, Session};

use super::IcebergRestFactory;
use super::tests::path;
use super::write_tests::catalog;
use crate::iceberg_rest::test_server::Server;

/// The query events, in the order of the bus.
#[derive(Default)]
struct Collect(Mutex<Vec<(String, QueryEventKind)>>);

impl EventSink for Collect {
    fn name(&self) -> &str {
        "collect"
    }

    fn deliver(&self, batch: &[Arc<EngineEvent>]) {
        let mut all = self.0.lock().unwrap();
        for e in batch {
            if let EngineEvent::Query(q) = &**e {
                all.push((q.query.query_id.clone(), q.kind.clone()));
            }
        }
    }
}

/// What the end events say of the table `t`: `(outcome, snapshot id)` once per query that reports one.
type Reported = Vec<(String, Option<String>)>;

struct Lake {
    server: Server,
    session: Session,
    sink: Arc<Collect>,
    /// Requests and events already looked at.
    seen: (usize, usize),
    markers: usize,
}

impl Lake {
    /// An embedded session with the writable declared catalog `lake` on `server`.
    fn new(server: Server) -> Self {
        let sink = Arc::new(Collect::default());
        let setup = CatalogSetup::new(DeclMode::Embedded)
            .factory(Arc::new(IcebergRestFactory))
            .setting("krishiv.catalog.lake.type", "iceberg-rest")
            .setting("krishiv.catalog.lake.uri", server.base.as_str())
            .setting("krishiv.catalog.lake.storage", "allowed-prefixes")
            .setting("krishiv.catalog.lake.option.write", "true");
        let runtime = EngineRuntime::builder()
            .catalogs(setup)
            .event_sink(Arc::clone(&sink) as Arc<dyn EventSink>)
            .build()
            .unwrap();
        Self {
            server,
            session: Session::builder().runtime(runtime).build().unwrap(),
            sink,
            seen: (0, 0),
            markers: 0,
        }
    }

    fn run(&self, sql: &str) -> Result<(), KrishivError> {
        block_on(async { self.session.sql(sql).await?.collect().await }).map(|_| ())
    }

    /// The snapshots each commit request since the last call adds, one entry per request.
    fn sent(&mut self) -> Vec<Vec<String>> {
        let all = self.server.seen();
        let new = all.get(self.seen.0..).unwrap().iter();
        let sent = new
            .filter(|s| s.method == "POST" && path(s) == "/v1/namespaces/db/tables/t")
            .map(|s| {
                let body: serde_json::Value = serde_json::from_str(&s.body).unwrap();
                body["updates"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|u| u["action"] == "add-snapshot")
                    .map(|u| u["snapshot"]["snapshot-id"].as_i64().unwrap().to_string())
                    .collect()
            })
            .collect();
        self.seen.0 = all.len();
        sent
    }

    /// What the queries since the last call reported. Events come in order, so the end of a marker
    /// query run now is after every event of the statements before it.
    fn reported(&mut self) -> Reported {
        self.markers += 1;
        let marker = format!("commit_marker_{}", self.markers);
        self.run(&format!("SELECT 1 AS {marker}")).unwrap();
        let until = Instant::now() + Duration::from_secs(20);
        let (events, end) = loop {
            let events = self.sink.0.lock().unwrap().clone();
            let id = events.iter().find_map(|(id, kind)| match kind {
                QueryEventKind::Submitted { text: Some(t), .. } if t.contains(&marker) => Some(id),
                _ => None,
            });
            let end = events
                .iter()
                .position(|(q, k)| Some(q) == id && matches!(k, QueryEventKind::Finished(_)));
            if let Some(end) = end {
                break (events, end);
            }
            assert!(Instant::now() < until, "no end of {marker}: {events:#?}");
            std::thread::sleep(Duration::from_millis(10));
        };
        let mut reported = Reported::new();
        for (_, kind) in events.get(self.seen.1..end).unwrap() {
            let QueryEventKind::Finished(f) = kind else {
                continue;
            };
            // A statement that needs two privileges on the table has two entries, with one outcome.
            let mut entries: Reported = f
                .writes
                .iter()
                .filter(|w| w.kind == "table" && w.name.ends_with("`t`"))
                .filter_map(|w| Some((w.outcome.clone()?, w.snapshot_id.clone())))
                .collect();
            entries.dedup();
            assert!(entries.len() <= 1, "two outcomes for one table: {f:#?}");
            reported.extend(entries);
        }
        self.seen.1 = end + 1;
        reported
    }

    /// Runs `sql` and checks that it sends `commits` requests of one new snapshot each, and that the
    /// events report the same snapshots as committed, in the same order.
    fn commits(&mut self, sql: &str, commits: usize) {
        self.run(sql).unwrap();
        let sent = self.sent();
        assert_eq!(sent.len(), commits, "{sql}: {sent:?}");
        let want: Reported = sent
            .into_iter()
            .map(|snapshots| {
                let [id] = snapshots.as_slice() else {
                    panic!("{sql}: one snapshot per commit, got {snapshots:?}");
                };
                ("committed".to_owned(), Some(id.clone()))
            })
            .collect();
        assert_eq!(self.reported(), want, "{sql}");
    }
}

#[test]
fn each_write_sends_one_commit_with_the_snapshot_its_event_names() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let mut lake = Lake::new(server);
    lake.commits("INSERT INTO lake.db.t VALUES (4, 'd'), (5, 'e')", 1);
    // Part of a file, then a whole one.
    lake.commits("DELETE FROM lake.db.t WHERE id = 1", 1);
    lake.commits("DELETE FROM lake.db.t WHERE id = 3", 1);
    lake.commits("UPDATE lake.db.t SET name = 'z' WHERE id = 4", 1);
}

/// Spark commits a write that matches no row, as a snapshot with no files (`SparkTable.deleteWhere`
/// skips only an always-false filter): the commit and the event name it like any other.
#[test]
fn a_write_that_matches_no_row_commits_as_spark_does() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let mut lake = Lake::new(server);
    lake.commits("DELETE FROM lake.db.t WHERE id = 99", 1);
    lake.commits("UPDATE lake.db.t SET name = 'z' WHERE id = 99", 1);
}

#[test]
fn a_skipped_write_sends_no_commit() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let mut lake = Lake::new(server);
    lake.run("INSERT INTO lake.db.t VALUES (4, 'd')").unwrap();
    let current = lake.sent().concat();
    assert_eq!(current.len(), 1, "{current:?}");
    lake.reported();
    lake.run("DELETE FROM lake.db.t WHERE false").unwrap();
    assert_eq!(lake.sent(), Vec::<Vec<String>>::new());
    // The event names the version the table still has (docs/reference/events.md).
    assert_eq!(
        lake.reported(),
        [("skipped".to_owned(), current.first().cloned())]
    );
}

#[test]
fn a_refused_write_sends_no_commit_and_reports_none() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let mut lake = Lake::new(server);
    for sql in [
        "MERGE INTO lake.db.t USING (SELECT 1L AS id) s ON t.id = s.id WHEN MATCHED THEN DELETE",
        "CREATE TABLE lake.db.u AS SELECT 1 AS id",
    ] {
        let e = lake.run(sql).unwrap_err();
        assert!(
            e.to_string().contains("KRISHIV_UNSUPPORTED_FEATURE"),
            "{sql}: {e}"
        );
        assert!(
            lake.server.seen().iter().all(|s| s.method != "POST"),
            "{sql}"
        );
        assert_eq!(lake.reported(), Reported::new(), "{sql}");
    }
}

/// Each file group of a rewrite is one commit, reported by the query that rewrote it (the test table
/// makes one group). A second call finds nothing to rewrite.
#[test]
fn rewrite_data_files_reports_the_snapshot_of_its_commit() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let mut lake = Lake::new(server);
    let sql = "CALL lake.system.rewrite_data_files(table => 'lake.db.t', \
               options => map('min-input-files', '2'))";
    lake.commits(sql, 1);
    lake.commits(sql, 0);
}

/// An expire is one commit that adds no snapshot, so no event names one; a repeat commits nothing.
#[test]
fn expire_snapshots_sends_one_commit_and_names_no_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let mut lake = Lake::new(server);
    let sql = "CALL lake.system.expire_snapshots(table => 'lake.db.t', \
               older_than => TIMESTAMP '9999-01-01 00:00:00', retain_last => 1)";
    lake.run(sql).unwrap();
    assert_eq!(lake.sent(), [Vec::<String>::new()]);
    assert_eq!(lake.reported(), Reported::new());
    lake.run(sql).unwrap();
    assert_eq!(lake.sent(), Vec::<Vec<String>>::new());
    assert_eq!(lake.reported(), Reported::new());
}
