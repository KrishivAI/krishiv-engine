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
use super::write_tests::catalog;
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
    for (action, class) in [
        ("ignore", "KRISHIV_PIPELINE_CHECK_INVALID"),
        ("quarantine", "KRISHIV_UNSUPPORTED_FEATURE"),
    ] {
        let checks = [("big", "id > 10", action)];
        let error = deploy_checked(&s, "SELECT 1L AS id, 'a' AS name", &checks).unwrap_err();
        assert_eq!(error.error_class().name(), class, "{action}: {error}");
    }
    sql(
        &s,
        "CREATE FUNCTION known(x BIGINT) RETURNS BOOLEAN RETURN EXISTS (SELECT 1 WHERE x > 0)",
    );
    for text in [
        "missing > 0",
        "count(*) > 1",
        "id",
        "known(id)",
        "TIMESTAMP 'now' IS NOT NULL",
        "CURRENT_TIMESTAMP IS NOT NULL",
    ] {
        let checks = [("c", text, "warn")];
        let error = deploy_checked(&s, "SELECT 1L AS id, 'a' AS name", &checks).unwrap_err();
        let class = error.error_class().name();
        assert_eq!(class, "KRISHIV_PIPELINE_CHECK_INVALID", "{text}: {error}");
    }
}

/// A check is read with the settings its dataset's query is read with.
#[test]
fn a_check_is_parsed_with_the_settings_of_its_dataset() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = tempfile::tempdir().unwrap();
    let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
    let quoted = [
        ("spark.sql.ansi.enabled", "true"),
        ("spark.sql.ansi.doubleQuotedIdentifiers", "true"),
    ];
    let s = session_with(&server, warehouse.path(), "true", &quoted);
    let query =
        "SELECT CAST(id AS BIGINT) AS id, name FROM VALUES (1, 'a'), (2, 'b') AS t(id, name)";
    // As a string, "name" equals 'b' in no row.
    deploy_checked(&s, query, &[("b", "\"name\" = 'b'", "drop")]).unwrap();
    run(&s).unwrap();
    assert_eq!(rows(&s, TARGET), pairs(&[(2, "b")]));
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
