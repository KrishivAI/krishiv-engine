// SPDX-License-Identifier: Apache-2.0
//! Streaming queries that read a declared Iceberg table (`readStream.table`), over the loopback REST catalog of
//! `write_tests`: every row once, through new snapshots and a restart; the skip options; a schema change; the
//! credentials of a later `loadTable`; rights that end; and the refusals of a start.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers"
)]

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, BoxFuture, PolicyVersion, Principal, Privilege, RowColumnPolicy,
    Securable,
};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::stream::StreamingQuery;
use krishiv_session::{DataFrame, Session};

use super::dml_tests::{operations, run};
use super::read_tests::{pairs, rows, session_under};
use super::vended_read_tests::{
    AGE, Credentials, SHORT, WRITER, clocked_session, load_body, reloading_catalog, s3_table,
    vended,
};
use super::write_tests::catalog;
use crate::iceberg_rest::test_server::Server;
use crate::s3_test_server::serve_s3;

const TABLE: &str = "lake.db.t";
const LIMIT: Duration = Duration::from_secs(60);

/// A session with the writable catalog `lake` on `server`, under `policy`.
fn session(server: &Server, policy: Option<Arc<dyn AccessPolicy>>) -> Session {
    let pairs = [
        ("krishiv.catalog.lake.type", "iceberg-rest"),
        ("krishiv.catalog.lake.uri", server.base.as_str()),
        ("krishiv.catalog.lake.storage", "allowed-prefixes"),
        ("krishiv.catalog.lake.option.write", "true"),
    ];
    session_under(policy, DeclMode::Embedded, &pairs, &[])
}

/// The stream of `name`, read with `options`.
fn read(s: &Session, name: &str, options: &[(&str, &str)]) -> Result<DataFrame, KrishivError> {
    block_on(s.read_stream().options(options.iter().copied()).table(name))
}

/// Starts the stream of the test table into the `memory` table `out`.
fn start(s: &Session, options: &[(&str, &str)]) -> Result<StreamingQuery, KrishivError> {
    let writer = read(s, TABLE, options)?
        .write_stream()
        .format("memory")
        .query_name("out");
    block_on(writer.start())
}

/// Waits until `done`, while `query` runs.
fn wait(query: &StreamingQuery, what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + LIMIT;
    while !done() {
        assert!(query.is_active(), "{what}: {:?}", query.exception());
        assert!(Instant::now() < deadline, "{what}: not in time");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn out(s: &Session) -> Vec<(i64, String)> {
    rows(s, "SELECT id, name FROM out")
}

/// Waits until the query has read `n` rows, and gives them.
fn read_by(s: &Session, query: &StreamingQuery, n: usize) -> Vec<(i64, String)> {
    wait(query, "rows", || out(s).len() >= n);
    out(s)
}

/// Waits for `query` to end with `STREAM_FAILED`, which quotes its cause: a text with `cause` in it.
fn assert_ended_by(query: &StreamingQuery, cause: &str) {
    let e = match block_on(query.await_termination_timeout(LIMIT)) {
        Err(e) => e,
        Ok(ended) => panic!("ended: {ended}, without an error"),
    };
    assert_eq!(e.error_class().name(), "STREAM_FAILED", "{e}");
    assert!(e.to_string().contains(cause), "{e}");
}

/// The `id`s each micro-batch got, by its number: a batch that runs again replaces its first answer.
type Batches = Arc<Mutex<BTreeMap<u64, Vec<i64>>>>;

fn ids(batches: &Batches) -> Vec<i64> {
    let mut ids: Vec<i64> = batches
        .lock()
        .unwrap()
        .values()
        .flatten()
        .copied()
        .collect();
    ids.sort_unstable();
    ids
}

/// Starts the stream into `batches` from the checkpoint location `at`; `seen` runs after each batch with rows.
fn collect_into(
    s: &Session,
    at: &Path,
    options: &[(&str, &str)],
    batches: &Batches,
    seen: impl Fn() + Send + Sync + 'static,
) -> StreamingQuery {
    let batches = Arc::clone(batches);
    let writer = read(s, TABLE, options)
        .unwrap()
        .write_stream()
        .option("checkpointLocation", at.to_str().unwrap())
        .foreach_batch(move |batch, number| {
            let mut ids = Vec::new();
            for b in block_on(batch.collect())? {
                ids.extend(b.column(0).as_primitive::<Int64Type>().values().iter());
            }
            let any = !ids.is_empty();
            batches.lock().unwrap().insert(number, ids);
            if any {
                seen();
            }
            Ok(())
        });
    block_on(writer.start()).unwrap()
}

#[test]
fn a_stream_reads_the_table_and_then_each_new_snapshot_once() {
    let lake = tempfile::tempdir().unwrap();
    let table = write_table(lake.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let s = session(&server, None);
    let query = start(&s, &[]).unwrap();
    let before = [(1, "a"), (2, "b"), (3, "c")];
    assert_eq!(read_by(&s, &query, 3), pairs(&before));

    // Another session commits: the query's own catalog cache does not hide the snapshots.
    let other = session(&server, None);
    run(&other, "INSERT INTO lake.db.t VALUES (4, 'd')").unwrap();
    run(&other, "INSERT INTO lake.db.t VALUES (5, 'e'), (6, 'f')").unwrap();
    let all = [(1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e"), (6, "f")];
    assert_eq!(read_by(&s, &query, 6), pairs(&all));
    block_on(query.stop()).unwrap();
    assert!(query.exception().is_none());
    assert_eq!(out(&s), pairs(&all));
}

#[test]
fn a_restart_reads_what_was_committed_while_the_query_was_down() {
    let (lake, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let table = write_table(lake.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let batches = Batches::default();
    // One file a batch: the restart goes on from an offset inside the history.
    let options = [("streaming-max-files-per-micro-batch", "1")];

    let s = session(&server, None);
    let query = collect_into(&s, checkpoint.path(), &options, &batches, || ());
    wait(&query, "the first run", || ids(&batches).len() >= 3);
    block_on(query.stop()).unwrap();
    assert_eq!(ids(&batches), [1, 2, 3]);
    let first = batches
        .lock()
        .unwrap()
        .values()
        .filter(|b| !b.is_empty())
        .count();
    assert_eq!(first, 2, "one batch for each of the table's two files");

    run(&s, "INSERT INTO lake.db.t VALUES (4, 'd')").unwrap();
    let s = session(&server, None);
    let query = collect_into(&s, checkpoint.path(), &options, &batches, || ());
    wait(&query, "the second run", || ids(&batches).len() >= 4);
    run(&s, "INSERT INTO lake.db.t VALUES (5, 'e')").unwrap();
    wait(&query, "the row after it", || ids(&batches).len() >= 5);
    block_on(query.stop()).unwrap();
    assert_eq!(ids(&batches), [1, 2, 3, 4, 5]);
}

#[test]
fn a_snapshot_that_removes_rows_ends_the_query_unless_it_is_skipped() {
    // `id >= 3` takes a file whole; `id = 1` rewrites one.
    for (condition, operation, option) in [
        ("id >= 3", "delete", "streaming-skip-delete-snapshots"),
        ("id = 1", "overwrite", "streaming-skip-overwrite-snapshots"),
    ] {
        let lake = tempfile::tempdir().unwrap();
        let table = write_table(lake.path()).unwrap();
        let (server, _state) = catalog(&table, &[]);
        let s = session(&server, None);
        let refusing = start(&s, &[]).unwrap();
        read_by(&s, &refusing, 3);

        let skipping = session(&server, None);
        // The reader's options ignore case.
        let query = start(&skipping, &[(option.to_uppercase().as_str(), "true")]).unwrap();
        read_by(&skipping, &query, 3);

        run(&s, &format!("DELETE FROM lake.db.t WHERE {condition}")).unwrap();
        assert_eq!(operations(&server), [operation]);
        assert_ended_by(&refusing, &format!("Cannot process {operation} snapshot: "));
        run(&s, "INSERT INTO lake.db.t VALUES (4, 'd')").unwrap();
        let all = [(1, "a"), (2, "b"), (3, "c"), (4, "d")];
        assert_eq!(read_by(&skipping, &query, 4), pairs(&all), "{operation}");
        block_on(query.stop()).unwrap();
    }
}

#[test]
fn a_schema_change_ends_the_query() {
    let lake = tempfile::tempdir().unwrap();
    let table = write_table(lake.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let s = session(&server, None);
    let query = start(&s, &[]).unwrap();
    read_by(&s, &query, 3);
    run(&s, "ALTER TABLE lake.db.t ADD COLUMN extra INT").unwrap();
    run(&s, "INSERT INTO lake.db.t VALUES (4, 'd', 5)").unwrap();
    assert_ended_by(
        &query,
        "a change of an Iceberg table's schema while it is streamed",
    );
    assert_eq!(out(&s), pairs(&[(1, "a"), (2, "b"), (3, "c")]));
}

/// A query that outlives its first credential reads on with the one a later `loadTable` brings.
#[test]
fn later_batches_read_with_the_credential_of_a_later_load() {
    let s3 = Arc::new(serve_s3());
    let table = s3_table(&s3);
    let server = reloading_catalog(
        move |n| {
            let (key, ttl) = if n == 0 {
                ("AKIAOLDKEY", SHORT)
            } else {
                ("AKIARELOADKEY", Duration::from_secs(3600))
            };
            load_body(&table, "{}", &[vended("s3://bucket/wh", key, ttl)])
        },
        Credentials::NotAdvertised,
    );
    let (s, clock) = clocked_session(&server, &s3);
    s3.deny(WRITER);
    let checkpoint = tempfile::tempdir().unwrap();
    let batches = Batches::default();
    let query = {
        let s3 = Arc::clone(&s3);
        let aged = AtomicBool::new(false);
        collect_into(
            &s,
            checkpoint.path(),
            &[("streaming-max-files-per-micro-batch", "1")],
            &batches,
            move || {
                // After the first batch the first credential is past half its life, and refused.
                if !aged.swap(true, Ordering::SeqCst) {
                    clock.advance(AGE);
                    s3.deny("AKIAOLDKEY");
                }
            },
        )
    };
    wait(&query, "both files", || ids(&batches).len() >= 3);
    block_on(query.stop()).unwrap();
    assert_eq!(ids(&batches), [1, 2, 3]);
    let reloaded = Some("AKIARELOADKEY".to_owned());
    assert!(s3.key_ids().contains(&reloaded), "{:?}", s3.key_ids());
    assert!(!s3.key_ids().contains(&Some(WRITER.to_owned())));
}

/// Allows everything until `revoked`, then no `SELECT` on a table; or filters the tables' rows.
#[derive(Default)]
struct Policy {
    version: AtomicU64,
    guarded: bool,
}

impl Policy {
    fn revoke(&self) {
        self.version.store(1, Ordering::SeqCst);
    }
}

impl AccessPolicy for Policy {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(self.version.load(Ordering::SeqCst))
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let read = matches!(securable, Securable::Table(t) if t.name == "t")
            && privilege == Privilege::Select;
        let revoked = self.version.load(Ordering::SeqCst) > 0;
        let decision = if read && revoked {
            AccessDecision::Deny {
                reason: "revoked".to_owned(),
            }
        } else if read && self.guarded {
            AccessDecision::AllowWith(RowColumnPolicy {
                row_filter: None,
                column_masks: BTreeMap::new(),
            })
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

#[test]
fn a_query_ends_when_its_user_may_no_longer_read_the_table() {
    let lake = tempfile::tempdir().unwrap();
    let table = write_table(lake.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let policy = Arc::new(Policy::default());
    let s = session(&server, Some(Arc::clone(&policy) as Arc<dyn AccessPolicy>));
    let query = start(&s, &[]).unwrap();
    read_by(&s, &query, 3);
    policy.revoke();
    // A session of its own policy commits, so that there is a next epoch.
    let writer = session(&server, None);
    run(&writer, "INSERT INTO lake.db.t VALUES (4, 'd')").unwrap();
    assert_ended_by(&query, "KRISHIV_INSUFFICIENT_PERMISSIONS");
    assert_eq!(out(&s), pairs(&[(1, "a"), (2, "b"), (3, "c")]));
}

/// A filtered or masked table is never streamed without its filter: the query does not start.
#[test]
fn a_table_with_a_row_or_column_policy_is_not_streamed() {
    let lake = tempfile::tempdir().unwrap();
    let table = write_table(lake.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let policy = Policy {
        guarded: true,
        ..Policy::default()
    };
    let s = session(&server, Some(Arc::new(policy)));
    assert!(start(&s, &[]).is_err());
}

#[test]
fn a_read_of_one_version_is_refused() {
    let lake = tempfile::tempdir().unwrap();
    let table = write_table(lake.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let s = session(&server, None);
    for (key, value) in [
        ("snapshot-id", "1"),
        ("start-snapshot-id", "1"),
        ("branch", "main"),
        ("tag", "v1"),
        ("versionAsOf", "1"),
        ("timestampAsOf", "2026-01-01"),
    ] {
        assert!(start(&s, &[(key, value)]).is_err(), "{key}");
    }
    run(&s, "ALTER TABLE lake.db.t CREATE BRANCH audit").unwrap();
    let e = read(&s, "lake.db.t.branch_audit", &[]).unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
}

#[test]
fn a_malformed_option_and_a_missing_table_are_refused() {
    let lake = tempfile::tempdir().unwrap();
    let table = write_table(lake.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let s = session(&server, None);
    let e = start(&s, &[("streaming-max-files-per-micro-batch", "many")]).unwrap_err();
    let class = e.error_class().name();
    assert_eq!(class, "KRISHIV_INVALID_FORMAT_OPTION_VALUE", "{e}");
    let e = read(&s, "lake.db.missing", &[]).unwrap_err();
    assert_eq!(e.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND", "{e}");
}
