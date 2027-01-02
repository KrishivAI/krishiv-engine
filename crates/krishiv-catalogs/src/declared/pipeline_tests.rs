// SPDX-License-Identifier: Apache-2.0
//! A pipeline whose materialized view is a declared Iceberg REST table: one run commits the
//! query's rows as one snapshot, and the next run replaces them (`krishiv_session::pipelines`
//! over the fake catalog of `write_tests.rs`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use futures::channel::oneshot;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::{WrittenTable, write_table};
use krishiv_plan::analyzer::{BoxFuture, PolicyVersion};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::pipelines::{
    Definition, DeployRequest, MemberKind, MemberSpec, PipelineGraph, PipelineKey, RunRequest,
    RunStatus, RunTrigger, Surface,
};
use krishiv_session::{AccessDecision, AccessPolicy, Principal, Privilege, Securable, Session};

use super::read_tests::{pairs, rows, session_under};
use super::tests::path;
use super::write_tests::catalog;
use crate::iceberg_rest::test_server::Server;

const TARGET: &str = "SELECT id, name FROM lake.db.t";

/// The test table under `dir`, every field optional: a materialized view's rows may hold nulls,
/// so its sink refuses a `required` field.
pub(super) fn optional_table(dir: &std::path::Path) -> WrittenTable {
    let mut table = write_table(dir).unwrap();
    for schema in table.metadata["schemas"].as_array_mut().unwrap() {
        for field in schema["fields"].as_array_mut().unwrap() {
            field["required"] = false.into();
        }
    }
    table
}

/// An embedded session with the declared catalog `lake` on `server` and its own warehouse.
fn session(server: &Server, warehouse: &std::path::Path, write: &str) -> Session {
    session_with(server, warehouse, write, &[])
}

/// [`session`] with more runtime settings.
fn session_with(
    server: &Server,
    warehouse: &std::path::Path,
    write: &str,
    more: &[(&str, &str)],
) -> Session {
    session_of(None, server, warehouse, write, more)
}

/// [`session_with`] under `policy`.
fn session_of(
    policy: Option<Arc<dyn AccessPolicy>>,
    server: &Server,
    warehouse: &std::path::Path,
    write: &str,
    more: &[(&str, &str)],
) -> Session {
    let mut config = vec![("spark.sql.warehouse.dir", warehouse.to_str().unwrap())];
    config.extend_from_slice(more);
    session_under(
        policy,
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.lake.option.write", write),
        ],
        &config,
    )
}

pub(super) fn sql(s: &Session, text: &str) {
    block_on(async { s.sql(text).await?.collect().await })
        .unwrap_or_else(|e| panic!("{text}: {e}"));
}

pub(super) fn key() -> PipelineKey {
    PipelineKey::Name("p".to_owned())
}

/// Deploys the pipeline `p`: the materialized view `lake.db.t` over `query`.
pub(super) fn deploy(s: &Session, query: &str) -> Result<(), KrishivError> {
    let name = ["lake", "db", "t"].map(str::to_owned).to_vec();
    let mut member = MemberSpec::new(name, MemberKind::MaterializedView);
    member.source = Some(Definition::Sql(query.to_owned()));
    let mut graph = PipelineGraph::default();
    graph.members.push(member);
    let request = DeployRequest::new(key(), Surface::Api, graph);
    block_on(s.pipelines().deploy(request)).map(|_| ())
}

fn run(s: &Session) -> Result<RunStatus, KrishivError> {
    let request = RunRequest::new(key(), RunTrigger::Manual);
    block_on(s.pipelines().run(request, &mut |_| {})).map(|r| r.status)
}

/// How many snapshots the catalog was sent.
fn snapshots(server: &Server) -> usize {
    server
        .seen()
        .iter()
        .filter(|s| s.method == "POST" && path(s) == "/v1/namespaces/db/tables/t")
        .map(|s| s.body.matches("\"add-snapshot\"").count())
        .sum()
}

#[test]
fn a_run_writes_one_dataset_and_the_next_replaces_it() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = tempfile::tempdir().unwrap();
    let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
    let s = session(&server, warehouse.path(), "true");
    sql(
        &s,
        "CREATE TABLE src (id BIGINT, name STRING) USING parquet",
    );
    sql(&s, "INSERT INTO src VALUES (10, 'x'), (11, 'y'), (12, 'z')");
    deploy(&s, "SELECT id, upper(name) AS name FROM src WHERE id > 10").unwrap();
    assert_eq!(snapshots(&server), 0, "a deploy writes no data");

    assert_eq!(run(&s).unwrap(), RunStatus::Succeeded);
    assert_eq!(rows(&s, TARGET), pairs(&[(11, "Y"), (12, "Z")]));
    assert_eq!(snapshots(&server), 1, "one commit for one dataset");

    sql(&s, "INSERT OVERWRITE src VALUES (9, 'w'), (20, 'q')");
    assert_eq!(run(&s).unwrap(), RunStatus::Succeeded);
    assert_eq!(rows(&s, TARGET), pairs(&[(20, "Q")]));
    assert_eq!(snapshots(&server), 2);
}

/// The refresh binds columns by name, and a query without rows leaves an empty table.
#[test]
fn a_run_binds_by_name_and_an_empty_result_empties_the_dataset() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = tempfile::tempdir().unwrap();
    let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
    let s = session(&server, warehouse.path(), "true");
    sql(
        &s,
        "CREATE TABLE src (id BIGINT, name STRING) USING parquet",
    );
    sql(&s, "INSERT INTO src VALUES (1, 'x')");
    deploy(&s, "SELECT name, id FROM src").unwrap();
    run(&s).unwrap();
    assert_eq!(rows(&s, TARGET), pairs(&[(1, "x")]));

    sql(&s, "TRUNCATE TABLE src");
    run(&s).unwrap();
    assert_eq!(rows(&s, TARGET), pairs(&[]));
}

/// A resource group's cap on the rows a query returns does not stop a refresh, which returns none.
#[test]
fn a_result_row_limit_does_not_cap_a_refresh() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = tempfile::tempdir().unwrap();
    let groups = warehouse.path().join("resource-groups.json");
    std::fs::write(
        &groups,
        r#"{"rootGroups": [{"name": "root", "hardConcurrencyLimit": 8, "maxQueued": 8,
            "perQueryResultRowsLimit": 1}], "defaultGroup": "root"}"#,
    )
    .unwrap();
    let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
    let file = groups.to_str().unwrap();
    let limit = [("krishiv.workload.resourceGroups.file", file)];
    let s = session_with(&server, warehouse.path(), "true", &limit);
    let query = "SELECT * FROM VALUES (1L, 'x'), (2L, 'y'), (3L, 'z') AS v(id, name)";
    let capped = block_on(async { s.sql(query).await?.collect().await });
    assert!(capped.is_err(), "the cap holds for a query");
    deploy(&s, query).unwrap();
    assert_eq!(run(&s).unwrap(), RunStatus::Succeeded);
    let reader = tempfile::tempdir().unwrap();
    let reader = session(&server, reader.path(), "false");
    assert_eq!(
        rows(&reader, TARGET),
        pairs(&[(1, "x"), (2, "y"), (3, "z")])
    );
}

/// A catalog declared without `option.write` takes no materialized view, and nothing is sent.
#[test]
fn a_read_only_catalog_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = tempfile::tempdir().unwrap();
    let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
    let s = session(&server, warehouse.path(), "false");
    deploy(&s, "SELECT 1L AS id, 'a' AS name").unwrap();
    let refused = run(&s).unwrap_err();
    assert_eq!(
        refused.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation,
        "{refused}"
    );
    assert_eq!(snapshots(&server), 0);
    assert_eq!(rows(&s, TARGET), pairs(&[(1, "a"), (2, "b"), (3, "c")]));
}

/// Everything is allowed, until modifying the table `t` is revoked.
struct Revocable(Arc<AtomicBool>);

impl AccessPolicy for Revocable {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let target = matches!(securable, Securable::Table(t) if t.name == "t");
        let denied = target && privilege == Privilege::Modify && self.0.load(Ordering::SeqCst);
        Box::pin(async move {
            Ok(if denied {
                AccessDecision::Deny {
                    reason: "revoked".to_owned(),
                }
            } else {
                AccessDecision::Allow
            })
        })
    }
}

/// The right to modify the table is asked at each run, before the table is loaded.
#[test]
fn a_run_after_the_right_to_modify_is_revoked_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = tempfile::tempdir().unwrap();
    let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
    let revoked = Arc::new(AtomicBool::new(false));
    let policy = Arc::new(Revocable(Arc::clone(&revoked)));
    let s = session_of(Some(policy), &server, warehouse.path(), "true", &[]);
    deploy(&s, "SELECT 1L AS id, 'x' AS name").unwrap();
    assert_eq!(run(&s).unwrap(), RunStatus::Succeeded);
    assert_eq!(snapshots(&server), 1);

    revoked.store(true, Ordering::SeqCst);
    let before = server.seen().len();
    let error = run(&s).unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivInsufficientPermissions,
        "{error}"
    );
    assert_eq!(snapshots(&server), 1, "nothing more was committed");
    let loads = server.seen()[before..]
        .iter()
        .filter(|s| path(s) == "/v1/namespaces/db/tables/t")
        .count();
    assert_eq!(loads, 0, "the table was not loaded");

    revoked.store(false, Ordering::SeqCst);
    assert_eq!(run(&s).unwrap(), RunStatus::Succeeded);
}

/// A run frees what the relation cache holds of its table, and a read after it sees the new rows, also with
/// the result cache on (which keeps no result over a declared catalog's table).
#[test]
fn a_run_drops_what_the_caches_hold_of_its_table() {
    for cached_relation in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let warehouse = tempfile::tempdir().unwrap();
        let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
        let s = session(&server, warehouse.path(), "true");
        if cached_relation {
            sql(&s, "CACHE TABLE lake.db.t");
        } else {
            sql(&s, "SET krishiv.resultCache.enabled = true");
        }
        let old = pairs(&[(1, "a"), (2, "b"), (3, "c")]);
        assert_eq!(rows(&s, TARGET), old);
        assert_eq!(rows(&s, TARGET), old);
        assert_eq!(s.cache_reserved() > 0, cached_relation);
        deploy(&s, "SELECT 7L AS id, 'n' AS name").unwrap();
        assert_eq!(run(&s).unwrap(), RunStatus::Succeeded);
        assert_eq!(s.cache_reserved(), 0, "the old rows are freed");
        assert_eq!(
            rows(&s, TARGET),
            pairs(&[(7, "n")]),
            "cached relation: {cached_relation}"
        );
    }
}

/// A view's rows may hold nulls: a `NOT NULL` column is refused, by name, before the query runs.
#[test]
fn a_not_null_column_is_refused_before_the_query_runs() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = tempfile::tempdir().unwrap();
    let (server, _lake) = catalog(&write_table(dir.path()).unwrap(), &[]);
    let s = session(&server, warehouse.path(), "true");
    deploy(
        &s,
        "SELECT id, CAST(raise_error('the query ran') AS STRING) AS name FROM range(1)",
    )
    .unwrap();
    let error = run(&s).unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivMvTableMetadataUnsupported,
        "{error}"
    );
    assert!(
        error.to_string().contains("NOT NULL constraint on `id`"),
        "{error}"
    );
    assert_eq!(snapshots(&server), 0);
}

/// What one server asks the policy for while it refreshes the table `t`.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Step {
    /// The right to modify `t`, asked before the table is loaded.
    Target,
    /// The right to read `src`, last asked when the query runs: after the epoch of the refresh was read, and before its
    /// commit.
    Source,
}

/// Everything is allowed. The run can be held at the last question of a [`Step`]: a run asks the same questions each
/// time, so an earlier run tells their number.
#[derive(Default)]
struct Hold(Mutex<HoldState>);

#[derive(Default)]
struct HoldState {
    targets: usize,
    sources: usize,
    /// The step and the number of its question to stop at; who waits for that, and what ends it.
    at: Option<(Step, usize, mpsc::Sender<()>, oneshot::Receiver<()>)>,
}

impl Hold {
    /// The questions since the last call.
    fn asked(&self) -> [usize; 2] {
        let mut state = self.0.lock().unwrap();
        [
            std::mem::take(&mut state.targets),
            std::mem::take(&mut state.sources),
        ]
    }

    /// Stops the next run at its last question of `step`. `asked` is of a whole run.
    fn arm(&self, step: Step, asked: [usize; 2]) -> Held {
        self.asked();
        let count = asked[usize::from(step == Step::Source)];
        assert!(count > 0, "a run asks for {step:?}");
        let (reached, wait) = mpsc::channel();
        let (go, held) = oneshot::channel();
        self.0.lock().unwrap().at = Some((step, count, reached, held));
        Held { wait, go }
    }
}

/// A run that stops, or stopped, at its step.
struct Held {
    wait: mpsc::Receiver<()>,
    go: oneshot::Sender<()>,
}

impl Held {
    fn reached(&self) {
        self.wait
            .recv_timeout(Duration::from_secs(60))
            .expect("the run gets to the step");
    }

    fn release(self) {
        self.go.send(()).unwrap();
    }
}

impl AccessPolicy for Hold {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let step = match securable {
            Securable::Table(t) if t.name == "t" && privilege == Privilege::Modify => {
                Some(Step::Target)
            }
            Securable::Table(t) if t.name == "src" && privilege == Privilege::Select => {
                Some(Step::Source)
            }
            _ => None,
        };
        let held = step.and_then(|step| {
            let mut state = self.0.lock().unwrap();
            let count = match step {
                Step::Target => &mut state.targets,
                Step::Source => &mut state.sources,
            };
            *count += 1;
            let count = *count;
            let (_, _, reached, held) = state
                .at
                .take_if(|(at, number, ..)| *at == step && *number == count)?;
            reached.send(()).unwrap();
            Some(held)
        });
        Box::pin(async move {
            if let Some(held) = held {
                held.await.unwrap();
            }
            Ok(AccessDecision::Allow)
        })
    }
}

/// A server on the pipeline catalog at `place`, whose own `src` has the one row `id`.
struct Peer {
    session: Session,
    hold: Arc<Hold>,
    _warehouse: tempfile::TempDir,
}

impl Peer {
    fn new(server: &Server, place: &std::path::Path, id: i64) -> Self {
        let warehouse = tempfile::tempdir().unwrap();
        let hold = Arc::new(Hold::default());
        let place = format!("file://{}", place.canonicalize().unwrap().display());
        let session = session_of(
            Some(Arc::<Hold>::clone(&hold)),
            server,
            warehouse.path(),
            "true",
            &[("krishiv.pipeline.catalogLocation", &place)],
        );
        sql(
            &session,
            "CREATE TABLE src (id BIGINT, name STRING) USING parquet",
        );
        sql(&session, &format!("INSERT INTO src VALUES ({id}, 'x')"));
        hold.asked();
        Self {
            session,
            hold,
            _warehouse: warehouse,
        }
    }

    fn deploy(&self) {
        deploy(&self.session, "SELECT id, name FROM src").unwrap();
        self.hold.asked();
    }

    /// A run that succeeds, and what it asked.
    fn run(&self) -> [usize; 2] {
        assert_eq!(run(&self.session).unwrap(), RunStatus::Succeeded);
        self.hold.asked()
    }

    /// Runs in a thread of its own.
    fn spawn(&self) -> std::thread::JoinHandle<Result<RunStatus, KrishivError>> {
        let session = self.session.clone();
        std::thread::spawn(move || run(&session))
    }
}

fn replaced(run: std::thread::JoinHandle<Result<RunStatus, KrishivError>>) {
    let error = run.join().unwrap().unwrap_err();
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_PIPELINE_CATALOG_REPLACED",
        "{error}"
    );
}

fn loads(server: &Server) -> usize {
    let seen = server.seen();
    let of_table = |s: &&_| path(s) == "/v1/namespaces/db/tables/t";
    seen.iter()
        .filter(of_table)
        .filter(|s| s.method == "GET")
        .count()
}

/// A refresh of a server that was replaced never lands over the refresh of the new one, wherever it was held.
#[test]
fn a_replaced_server_does_not_write_over_the_rows_of_the_new_one() {
    for step in [Step::Target, Step::Source] {
        let dir = tempfile::tempdir().unwrap();
        let place = tempfile::tempdir().unwrap();
        let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
        let old = Peer::new(&server, place.path(), 1);
        old.deploy();
        let asked = old.run();
        assert_eq!(old.run(), asked, "each run asks the same");

        let before = loads(&server);
        let held = old.hold.arm(step, asked);
        let running = old.spawn();
        held.reached();
        let loaded = loads(&server) > before;
        assert_eq!(loaded, step == Step::Source, "{step:?}");

        let new = Peer::new(&server, place.path(), 2);
        new.run();
        assert_eq!(rows(&new.session, TARGET), pairs(&[(2, "x")]));
        let committed = snapshots(&server);
        held.release();
        replaced(running);
        assert_eq!(snapshots(&server), committed, "{step:?}");
        assert_eq!(rows(&new.session, TARGET), pairs(&[(2, "x")]), "{step:?}");
        new.run();
        assert_eq!(rows(&new.session, TARGET), pairs(&[(2, "x")]), "{step:?}");
    }
}

/// The replaced server commits while the new one computes: the new refresh still lands.
#[test]
fn the_new_server_refreshes_over_a_late_commit_of_the_replaced_one() {
    let dir = tempfile::tempdir().unwrap();
    let place = tempfile::tempdir().unwrap();
    let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
    let old = Peer::new(&server, place.path(), 1);
    old.deploy();
    let asked = old.run();
    let old_held = old.hold.arm(Step::Source, asked);
    let old_running = old.spawn();
    old_held.reached();

    let new = Peer::new(&server, place.path(), 2);
    let new_held = new.hold.arm(Step::Source, asked);
    let new_running = new.spawn();
    new_held.reached();
    let committed = snapshots(&server);
    old_held.release();
    replaced(old_running);
    assert!(snapshots(&server) > committed, "the old one committed");

    new_held.release();
    assert_eq!(new_running.join().unwrap().unwrap(), RunStatus::Succeeded);
    assert_eq!(rows(&new.session, TARGET), pairs(&[(2, "x")]));
}

/// A catalog restored from an older copy can be at a lower number than the epochs its tables hold.
#[test]
fn a_restored_catalog_still_refreshes_its_tables() {
    let dir = tempfile::tempdir().unwrap();
    let place = tempfile::tempdir().unwrap();
    let copy = tempfile::tempdir().unwrap();
    let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
    let first = Peer::new(&server, place.path(), 1);
    first.deploy();
    copy_folder(place.path(), copy.path());
    first.run();
    // Each server begins above the one before it.
    for id in 2..=4 {
        let next = Peer::new(&server, place.path(), id);
        next.run();
        assert_eq!(rows(&next.session, TARGET), pairs(&[(id, "x")]));
    }

    let restored = Peer::new(&server, copy.path(), 9);
    for _ in 0..2 {
        let committed = snapshots(&server);
        restored.run();
        assert!(snapshots(&server) > committed);
        assert_eq!(rows(&restored.session, TARGET), pairs(&[(9, "x")]));
    }
}

fn copy_folder(from: &std::path::Path, to: &std::path::Path) {
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            std::fs::create_dir_all(&target).unwrap();
            copy_folder(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}
