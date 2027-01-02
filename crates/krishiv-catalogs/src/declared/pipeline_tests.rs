// SPDX-License-Identifier: Apache-2.0
//! A pipeline whose materialized view is a declared Iceberg REST table: one run commits the
//! query's rows as one snapshot, and the next run replaces them (`krishiv_session::pipelines`
//! over the fake catalog of `write_tests.rs`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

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
use super::write_tests::{Fault, catalog, catalog_of_two};
use crate::iceberg_rest::test_server::Server;

const TARGET: &str = "SELECT id, name FROM lake.db.t";

/// The test table under `dir`, every field optional: a materialized view's rows may hold nulls,
/// so its sink refuses a `required` field.
fn optional_table(dir: &std::path::Path) -> WrittenTable {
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

fn sql(s: &Session, text: &str) {
    block_on(async { s.sql(text).await?.collect().await })
        .unwrap_or_else(|e| panic!("{text}: {e}"));
}

fn key() -> PipelineKey {
    PipelineKey::Name("p".to_owned())
}

/// Deploys the pipeline `p`: the materialized view `lake.db.t` over `query`.
fn deploy(s: &Session, query: &str) -> Result<(), KrishivError> {
    deploy_checked(s, query, &[])
}

/// Deploys the dataset with checks, each a name, an expression and an action.
fn deploy_checked(
    s: &Session,
    query: &str,
    checks: &[(&str, &str, &str)],
) -> Result<(), KrishivError> {
    let name = ["lake", "db", "t"].map(str::to_owned).to_vec();
    let mut member = MemberSpec::new(name, MemberKind::MaterializedView);
    member.source = Some(Definition::Sql(query.to_owned()));
    for (check, expr, action) in checks {
        for (part, value) in [("expr", expr), ("action", action)] {
            let property = format!("krishiv.check.{check}.{part}");
            member
                .table_properties
                .insert(property, (*value).to_owned());
        }
    }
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

/// Everything is allowed, until modifying the table of this name is revoked.
struct Revocable(Arc<AtomicBool>, &'static str);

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
        let target = matches!(securable, Securable::Table(t) if t.name == self.1);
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
    let policy = Arc::new(Revocable(Arc::clone(&revoked), "t"));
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

#[test]
fn warn_writes_every_row_and_drop_leaves_the_failing_rows_out() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = tempfile::tempdir().unwrap();
    let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
    let s = session(&server, warehouse.path(), "true");
    sql(
        &s,
        "CREATE TABLE src (id BIGINT, name STRING) USING parquet",
    );
    sql(&s, "INSERT INTO src VALUES (10, 'x'), (11, 'y')");
    let query = "SELECT id, name FROM src";
    deploy_checked(&s, query, &[("big", "id > 10", "warn")]).unwrap();
    assert_eq!(run(&s).unwrap(), RunStatus::Succeeded);
    assert_eq!(rows(&s, TARGET), pairs(&[(10, "x"), (11, "y")]));
    // A row whose check is NULL fails it.
    sql(&s, "INSERT INTO src VALUES (NULL, 'z')");
    deploy_checked(&s, query, &[("big", "id > 10", "drop")]).unwrap();
    assert_eq!(run(&s).unwrap(), RunStatus::Succeeded);
    assert_eq!(rows(&s, TARGET), pairs(&[(11, "y")]));
    assert_eq!(snapshots(&server), 2);
}

#[test]
fn a_failed_fail_check_commits_nothing_and_a_passing_one_does() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = tempfile::tempdir().unwrap();
    let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
    let s = session(&server, warehouse.path(), "true");
    sql(
        &s,
        "CREATE TABLE src (id BIGINT, name STRING) USING parquet",
    );
    sql(&s, "INSERT INTO src VALUES (10, 'x'), (11, 'y')");
    let checks = [("small", "id < 12", "fail"), ("big", "id > 10", "drop")];
    deploy_checked(&s, "SELECT id, name FROM src", &checks).unwrap();
    assert_eq!(run(&s).unwrap(), RunStatus::Succeeded);
    assert_eq!(rows(&s, TARGET), pairs(&[(11, "y")]));
    sql(&s, "INSERT INTO src VALUES (12, 'secret')");
    let error = run(&s).unwrap_err();
    assert_eq!(error.error_class().name(), "KRISHIV_PIPELINE_CHECK_FAILED");
    assert!(!error.to_string().contains("secret"), "{error}");
    assert_eq!(rows(&s, TARGET), pairs(&[(11, "y")]));
    assert_eq!(snapshots(&server), 1);
}

#[test]
fn a_check_that_cannot_run_is_refused_at_deploy() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = tempfile::tempdir().unwrap();
    let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
    let s = session(&server, warehouse.path(), "true");
    let query = "SELECT 1L AS id, 'a' AS name";
    let error = deploy_checked(&s, query, &[("big", "id > 10", "ignore")]).unwrap_err();
    let class = error.error_class().name();
    assert_eq!(class, "KRISHIV_PIPELINE_CHECK_INVALID", "{error}");
    // The engine makes no table in a declared catalog, so the quarantine table must be there.
    let error = deploy_checked(&s, query, &[("big", "id > 10", "quarantine")]).unwrap_err();
    assert_eq!(
        error.error_class().name(),
        "TABLE_OR_VIEW_NOT_FOUND",
        "{error}"
    );
    assert!(error.to_string().contains("t__quarantine"), "{error}");
}

const QUARANTINED: &str = "SELECT id, name FROM lake.db.t__quarantine";

/// A session over a catalog with `t` and `t__quarantine`, and the source `src (id, name)`.
struct Quarantine {
    _dirs: [tempfile::TempDir; 3],
    server: Server,
    session: Session,
}

fn quarantine(script: &[Fault], side_script: &[Fault]) -> Quarantine {
    let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
    let (table, side) = (
        optional_table(dirs[0].path()),
        optional_table(dirs[1].path()),
    );
    let server = catalog_of_two((&table, script), "t__quarantine", (&side, side_script));
    let session = session(&server, dirs[2].path(), "true");
    sql(
        &session,
        "CREATE TABLE src (id BIGINT, name STRING) USING parquet",
    );
    Quarantine {
        _dirs: dirs,
        server,
        session,
    }
}

/// The paths' last parts of the commits sent, in order.
fn commits(server: &Server) -> Vec<String> {
    let posts = server.seen().into_iter().filter(|s| s.method == "POST");
    posts
        .filter(|s| s.body.contains("\"add-snapshot\""))
        .filter_map(|s| path(&s).rsplit('/').next().map(str::to_owned))
        .collect()
}

/// The failing rows go to the quarantine table, with the checks they failed, before the dataset is
/// written, and each run replaces them.
#[test]
fn quarantine_keeps_the_failing_rows_of_the_last_run_beside_the_dataset() {
    let q = quarantine(&[], &[]);
    let s = &q.session;
    sql(
        s,
        "INSERT INTO src VALUES (10, 'x'), (11, 'y'), (NULL, 'z'), (12, NULL)",
    );
    let checks = [
        ("big", "id > 10", "quarantine"),
        ("named", "name IS NOT NULL", "warn"),
        ("small", "id < 100", "quarantine"),
    ];
    deploy_checked(s, "SELECT id, name FROM src", &checks).unwrap();
    assert_eq!(run(s).unwrap(), RunStatus::Succeeded);
    assert_eq!(commits(&q.server), ["t__quarantine", "t"]);
    let named = "SELECT id, name FROM lake.db.t WHERE name IS NOT NULL";
    assert_eq!(rows(s, named), pairs(&[(11, "y")]));
    let failed = "SELECT count(*) AS id, concat_ws(',', sort_array(_failed_checks)) AS name \
                  FROM lake.db.t__quarantine WHERE _run_id IS NOT NULL GROUP BY 2 ORDER BY 2";
    assert_eq!(rows(s, failed), pairs(&[(1, "big"), (1, "big,small")]));

    sql(s, "INSERT OVERWRITE src VALUES (20, 'a')");
    assert_eq!(run(s).unwrap(), RunStatus::Succeeded);
    assert_eq!(rows(s, TARGET), pairs(&[(20, "a")]));
    assert_eq!(rows(s, QUARANTINED), pairs(&[]), "no row fails any more");
}

/// A run that ends between the two commits leaves the dataset as it was; the next run leaves each
/// row in one of the two tables once, also when the source changed between the runs.
#[test]
fn each_row_is_in_one_table_once_after_a_run_that_ended_between_the_commits() {
    for changed in [false, true] {
        let q = quarantine(&[Fault::RefusedWithClass], &[]);
        let s = &q.session;
        sql(s, "INSERT INTO src VALUES (9, 'w'), (10, 'x'), (11, 'y')");
        let checks = [("big", "id > 10", "quarantine")];
        deploy_checked(s, "SELECT id, name FROM src", &checks).unwrap();
        let old = pairs(&[(1, "a"), (2, "b"), (3, "c")]);
        run(s).unwrap_err();
        assert_eq!(commits(&q.server), ["t__quarantine", "t"]);
        assert_eq!(rows(s, TARGET), old, "the dataset is as it was");
        assert_eq!(rows(s, QUARANTINED), pairs(&[(9, "w"), (10, "x")]));
        if changed {
            // 9 passes now, 11 does not, 10 is gone.
            sql(s, "INSERT OVERWRITE src VALUES (19, 'w'), (1, 'y')");
        }
        assert_eq!(run(s).unwrap(), RunStatus::Succeeded);
        let (kept, left_out) = if changed {
            (pairs(&[(19, "w")]), pairs(&[(1, "y")]))
        } else {
            (pairs(&[(11, "y")]), pairs(&[(9, "w"), (10, "x")]))
        };
        assert_eq!(rows(s, TARGET), kept, "changed: {changed}");
        assert_eq!(rows(s, QUARANTINED), left_out, "changed: {changed}");
    }
}

/// A quarantine commit that fails leaves the dataset alone, and one whose answer is lost counts.
#[test]
fn the_dataset_is_written_only_after_the_quarantine_table() {
    for (fault, committed) in [
        (Fault::RefusedWithClass, false),
        (Fault::LostAfterApply, true),
    ] {
        let q = quarantine(&[], &[fault]);
        let s = &q.session;
        sql(s, "INSERT INTO src VALUES (10, 'x'), (11, 'y')");
        let checks = [("big", "id > 10", "quarantine")];
        deploy_checked(s, "SELECT id, name FROM src", &checks).unwrap();
        assert_eq!(run(s).is_ok(), committed, "{fault:?}");
        let writes = commits(&q.server).iter().filter(|t| *t == "t").count();
        assert_eq!(writes, usize::from(committed), "{fault:?}");
        if committed {
            assert_eq!(rows(s, TARGET), pairs(&[(11, "y")]));
            assert_eq!(rows(s, QUARANTINED), pairs(&[(10, "x")]));
        }
    }
}

/// The right to modify the quarantine table is asked at the deploy and at each run.
#[test]
fn quarantine_needs_the_right_to_modify_its_table() {
    let q = quarantine(&[], &[]);
    let revoked = Arc::new(AtomicBool::new(false));
    let policy = Arc::new(Revocable(Arc::clone(&revoked), "t__quarantine"));
    let dir = tempfile::tempdir().unwrap();
    let s = session_of(Some(policy), &q.server, dir.path(), "true", &[]);
    let checks = [("big", "id > 10", "quarantine")];
    let query = "SELECT 1L AS id, 'x' AS name";
    let denied = ErrorClass::KrishivInsufficientPermissions;
    revoked.store(true, Ordering::SeqCst);
    let error = deploy_checked(&s, query, &checks).unwrap_err();
    assert_eq!(error.error_class(), denied, "{error}");
    revoked.store(false, Ordering::SeqCst);
    deploy_checked(&s, query, &checks).unwrap();
    revoked.store(true, Ordering::SeqCst);
    assert_eq!(run(&s).unwrap_err().error_class(), denied);
    assert_eq!(commits(&q.server), Vec::<String>::new());
}

/// A refresh replaces the quarantine table, so it cannot be a dataset as well.
#[test]
fn a_dataset_cannot_be_another_ones_quarantine_table() {
    let q = quarantine(&[], &[]);
    let member = |table: &str| {
        let name = ["lake", "db", table].map(str::to_owned).to_vec();
        let mut member = MemberSpec::new(name, MemberKind::MaterializedView);
        member.source = Some(Definition::Sql("SELECT 1L AS id, 'x' AS name".to_owned()));
        member
    };
    let mut checked = member("t");
    for (part, value) in [("expr", "id > 10"), ("action", "quarantine")] {
        let property = format!("krishiv.check.big.{part}");
        checked.table_properties.insert(property, value.to_owned());
    }
    let mut graph = PipelineGraph::default();
    graph.members.extend([checked, member("t__quarantine")]);
    let request = DeployRequest::new(key(), Surface::Api, graph);
    let error = block_on(q.session.pipelines().deploy(request)).unwrap_err();
    let class = error.error_class().name();
    assert_eq!(class, "KRISHIV_PIPELINE_DATASET_OWNED", "{error}");
}

/// The checks read the rows the run writes, not a second run of the query: every run that commits
/// commits a row its check let through.
#[test]
fn the_rows_written_are_the_rows_checked() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = tempfile::tempdir().unwrap();
    let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
    let s = session(&server, warehouse.path(), "true");
    let query = "SELECT CAST(rand() * 2 AS BIGINT) AS id, 'a' AS name";
    deploy_checked(&s, query, &[("zero", "id = 0", "fail")]).unwrap();
    for _ in 0..24 {
        match run(&s) {
            Ok(_) => assert_eq!(rows(&s, TARGET), pairs(&[(0, "a")])),
            Err(e) => assert_eq!(e.error_class().name(), "KRISHIV_PIPELINE_CHECK_FAILED"),
        }
    }
}
