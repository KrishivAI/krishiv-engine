// SPDX-License-Identifier: Apache-2.0
//! Streaming queries that read a declared Iceberg table (`readStream.table`), over the loopback REST catalog of
//! `write_tests`: every row once, through new snapshots and a restart; the skip options; a schema change; the
//! credentials of a later `loadTable`; rights that end; and the refusals of a start.

#![expect(clippy::unwrap_used, clippy::panic, reason = "test helpers")]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures::executor::block_on;
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, BoxFuture, PolicyVersion, Principal, Privilege, RowColumnPolicy,
    Securable,
};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::stream::StreamingQuery;

use krishiv_session::{DataFrame, Session, Trigger};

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
    let taken = move |ids: &[i64]| {
        if !ids.is_empty() {
            seen();
        }
        Ok(())
    };
    collect_with(s, at, options, Trigger::default(), batches, taken)
}

/// As [`collect_into`], run by `trigger`; `taken` gets each batch's ids and may fail it.
fn collect_with(
    s: &Session,
    at: &Path,
    options: &[(&str, &str)],
    trigger: Trigger,
    batches: &Batches,
    taken: impl Fn(&[i64]) -> Result<(), KrishivError> + Send + Sync + 'static,
) -> StreamingQuery {
    let batches = Arc::clone(batches);
    let writer = read(s, TABLE, options)
        .unwrap()
        .write_stream()
        .trigger(trigger)
        .option("checkpointLocation", at.to_str().unwrap())
        .foreach_batch(move |batch, number| {
            let mut ids = Vec::new();
            for b in block_on(batch.collect())? {
                ids.extend(b.column(0).as_primitive::<Int64Type>().values().iter());
            }
            batches.lock().unwrap().insert(number, ids.clone());
            taken(&ids)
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
    // What follows is the query's own; the writer's requests are not.
    s3.clear_seen();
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
    assert_ended_by(&query, "lacks the SELECT privilege on table");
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

/// Gives `SELECT` on single columns of the table, never on the table itself. Version 1 changes nothing a
/// query of `t` reads; version 2 takes the column `name` away.
#[derive(Default)]
struct ColumnPolicy(AtomicU64);

impl AccessPolicy for ColumnPolicy {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(self.0.load(Ordering::SeqCst))
    }

    fn column_level(&self) -> bool {
        true
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let refused = privilege == Privilege::Select
            && match securable {
                Securable::Table(t) => t.name == "t",
                Securable::Column { table, column } => {
                    table.name == "t" && column == "name" && self.0.load(Ordering::SeqCst) > 1
                }
                _ => false,
            };
        let decision = if refused {
            AccessDecision::Deny {
                reason: "not granted".to_owned(),
            }
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

#[test]
fn rights_on_single_columns_are_asked_again_column_by_column() {
    let lake = tempfile::tempdir().unwrap();
    let table = write_table(lake.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let policy = Arc::new(ColumnPolicy::default());
    let s = session(&server, Some(Arc::clone(&policy) as Arc<dyn AccessPolicy>));
    let query = start(&s, &[]).unwrap();
    read_by(&s, &query, 3);
    let writer = session(&server, None);

    policy.0.store(1, Ordering::SeqCst);
    run(&writer, "INSERT INTO lake.db.t VALUES (4, 'd')").unwrap();
    let all = pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, "d")]);
    assert_eq!(read_by(&s, &query, 4), all);

    policy.0.store(2, Ordering::SeqCst);
    run(&writer, "INSERT INTO lake.db.t VALUES (5, 'e')").unwrap();
    assert_ended_by(&query, "lacks the SELECT privilege on table");
    assert_eq!(out(&s), all);
}

/// The data files below `dir`.
fn data_files(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(data_files(&path));
        } else if path.extension().is_some_and(|e| e == "parquet") {
            found.push(path);
        }
    }
    found
}

/// The session may ignore missing and damaged files; a stream that did would move its checkpoint past rows it
/// never read.
#[test]
fn a_missing_file_ends_the_query_and_the_checkpoint_stays() {
    let (lake, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let table = write_table(lake.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let s = session(&server, None);
    run(&s, "SET spark.sql.files.ignoreMissingFiles=true").unwrap();
    run(&s, "SET spark.sql.files.ignoreCorruptFiles=true").unwrap();
    let file = data_files(lake.path()).remove(0);
    let aside = file.with_extension("aside");
    std::fs::rename(&file, &aside).unwrap();
    let batches = Batches::default();
    let query = collect_into(&s, checkpoint.path(), &[], &batches, || ());
    let name = file.file_name().unwrap().to_str().unwrap();
    assert_ended_by(&query, name);

    std::fs::rename(&aside, &file).unwrap();
    let query = collect_into(&s, checkpoint.path(), &[], &batches, || ());
    wait(&query, "every row", || ids(&batches).len() >= 3);
    block_on(query.stop()).unwrap();
    assert_eq!(ids(&batches), [1, 2, 3]);
}

/// The session that starts the query again still has the table in its cache as it was before the snapshot of the
/// batch that is to run again.
#[test]
fn a_recorded_batch_runs_again_over_a_table_cached_before_it() {
    let (lake, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let table = write_table(lake.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let batches = Batches::default();
    let again = session(&server, None);
    assert_eq!(rows(&again, "SELECT id, name FROM lake.db.t").len(), 3);

    let s = session(&server, None);
    let trigger = Trigger::default();
    let query = collect_with(&s, checkpoint.path(), &[], trigger, &batches, |ids| {
        if ids.contains(&4) {
            return Err(KrishivUnsupportedFeature {
                feature: "the fourth row".to_owned(),
            }
            .into());
        }
        Ok(())
    });
    wait(&query, "the first rows", || ids(&batches).len() >= 3);
    run(&s, "INSERT INTO lake.db.t VALUES (4, 'd')").unwrap();
    assert_ended_by(&query, "the fourth row");

    batches.lock().unwrap().retain(|_, ids| !ids.contains(&4));
    let query = collect_into(&again, checkpoint.path(), &[], &batches, || ());
    wait(&query, "the recorded batch", || ids(&batches).len() >= 4);
    block_on(query.stop()).unwrap();
    assert_eq!(ids(&batches), [1, 2, 3, 4]);
}

#[test]
fn a_table_whose_scans_the_catalog_plans_is_not_streamed() {
    const WHY: &str = "whose scans the catalog plans";
    let lake = tempfile::tempdir().unwrap();
    let table = write_table(lake.path()).unwrap();
    let (server, state) = catalog(&table, &[]);
    state.lock().unwrap().server_planned = true;
    let e = start(&session(&server, None), &[]).unwrap_err();
    assert!(e.to_string().contains(WHY), "{e}");

    // The catalog may take the planning over while the query runs.
    state.lock().unwrap().server_planned = false;
    let s = session(&server, None);
    let query = start(&s, &[]).unwrap();
    read_by(&s, &query, 3);
    state.lock().unwrap().server_planned = true;
    assert_ended_by(&query, WHY);
}

/// The scan limit holds for each micro-batch, not for the life of the query.
#[test]
fn the_scan_limit_counts_the_bytes_of_one_batch() {
    let lake = tempfile::tempdir().unwrap();
    let table = write_table(lake.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let writer = session(&server, None);
    for id in 4..=12 {
        run(
            &writer,
            &format!("INSERT INTO lake.db.t VALUES ({id}, 'x')"),
        )
        .unwrap();
    }
    let sizes: Vec<u64> = data_files(lake.path())
        .iter()
        .map(|f| f.metadata().unwrap().len())
        .collect();
    assert_eq!(sizes.len(), 11);
    let limit = 3 * sizes.iter().max().unwrap();
    let limited = || {
        let s = session(&server, None);
        run(&s, &format!("SET krishiv.query.maxScanBytes={limit}")).unwrap();
        s
    };

    // All files in one batch.
    let s = limited();
    let query = start(&s, &[]).unwrap();
    assert_ended_by(&query, "past its limit of");
    assert!(out(&s).is_empty());

    // One file a batch: together they read more than the limit, each of them less.
    let s = limited();
    let query = start(&s, &[("streaming-max-files-per-micro-batch", "1")]).unwrap();
    assert_eq!(read_by(&s, &query, 12).len(), 12);
    block_on(query.stop()).unwrap();
    assert!(query.exception().is_none());
}

/// The warnings of the process. A query logs on a thread of its own, so the subscriber is the process's.
struct Warnings(Mutex<Vec<String>>);

impl tracing::Subscriber for &'static Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Message(String);
        impl tracing::field::Visit for Message {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        let mut message = Message(String::new());
        event.record(&mut message);
        self.0.lock().unwrap().push(message.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

static WARNINGS: Warnings = Warnings(Mutex::new(Vec::new()));

/// `Trigger.Once` reads everything in one batch and says that it ignores the limit; `Trigger.AvailableNow` keeps it.
#[test]
fn once_warns_about_the_read_limit_it_ignores() {
    tracing::subscriber::set_global_default(&WARNINGS).unwrap();
    for (trigger, filled, warned) in [(Trigger::Once, 1, true), (Trigger::AvailableNow, 2, false)] {
        let (lake, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let table = write_table(lake.path()).unwrap();
        let (server, _state) = catalog(&table, &[]);
        let batches = Batches::default();
        let options = [("streaming-max-files-per-micro-batch", "1")];
        WARNINGS.0.lock().unwrap().clear();
        let s = session(&server, None);
        let query = collect_with(&s, checkpoint.path(), &options, trigger, &batches, |_| {
            Ok(())
        });
        assert!(block_on(query.await_termination_timeout(LIMIT)).unwrap());
        assert_eq!(ids(&batches), [1, 2, 3]);
        let with_rows = batches
            .lock()
            .unwrap()
            .values()
            .filter(|b| !b.is_empty())
            .count();
        assert_eq!(with_rows, filled);
        let said = WARNINGS.0.lock().unwrap();
        let ignored = said.iter().any(|w| {
            w.starts_with("The read limit MaxFiles: 1 for ")
                && w.ends_with("is ignored when Trigger.Once is used.")
        });
        assert_eq!(ignored, warned, "{said:?}");
    }
}
