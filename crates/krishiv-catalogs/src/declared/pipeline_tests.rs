// SPDX-License-Identifier: Apache-2.0
//! A pipeline whose materialized view is a declared Iceberg REST table: one run commits the
//! query's rows as one snapshot, and the next run replaces them (`krishiv_session::pipelines`
//! over the fake catalog of `write_tests.rs`).

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::{WrittenTable, write_table};
use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::pipelines::{
    Definition, DeployRequest, MemberKind, MemberSpec, PipelineGraph, PipelineKey, RunRequest,
    RunStatus, RunTrigger, Surface,
};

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
    session_under(
        None,
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.lake.option.write", write),
        ],
        &[("spark.sql.warehouse.dir", warehouse.to_str().unwrap())],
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
}
