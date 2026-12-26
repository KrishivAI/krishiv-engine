// SPDX-License-Identifier: Apache-2.0
//! `REPLACE TABLE` and `CREATE OR REPLACE TABLE`, with and without `AS SELECT`, in a declared
//! Iceberg REST catalog over loopback HTTP. The requests are those Spark 4.1.0 with Iceberg
//! 1.12.0 sends (`tests/fixtures/iceberg-1.12.0/rest-replace.json`).

use std::sync::{Arc, Mutex};

use futures::executor::block_on;
use krishiv_connectors_iceberg::testing::{apply_commit, write_table};
use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;
use serde_json::{Value, json};

use super::read_tests::{rows, session_with};
use super::tests::path;
use crate::iceberg_rest::test_server::{Reply, Seen, Server, serve};

const TABLES: &str = "/v1/namespaces/db/tables";
const TABLE: &str = "/v1/namespaces/db/tables/t";

/// How the catalog answers a commit to `db.t`.
#[derive(Clone, Copy, PartialEq)]
enum Commits {
    /// Checks the requirements and applies the updates.
    Apply,
    /// Another writer was first: 409.
    Conflict,
    /// Applies the commit and answers 500, so the client cannot know.
    Lost,
}

fn error(status: u16, kind: &str) -> Reply {
    let body = json!({"error": {"message": "no", "type": kind, "code": status}});
    Reply::Json(status, body.to_string())
}

/// A catalog holding `db.t (id BIGINT NOT NULL, name STRING)` with three rows.
fn catalog(dir: &std::path::Path, commits: Commits) -> Server {
    let table = write_table(dir).unwrap();
    let state = Arc::new(Mutex::new((
        table.metadata_location.clone(),
        table.metadata.clone(),
        0_u32,
    )));
    let location = table.location;
    serve(move |r: &Seen| match (r.method.as_str(), path(r)) {
        (_, "/v1/config") => Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into()),
        ("GET", TABLE) => {
            let state = state.lock().unwrap();
            let body = json!({"metadata-location": state.0, "metadata": state.1, "config": {}});
            Reply::Json(200, body.to_string())
        }
        ("POST", TABLE) if commits == Commits::Conflict => error(409, "CommitFailedException"),
        ("POST", TABLE) => {
            let mut state = state.lock().unwrap();
            let n = state.2 + 1;
            let next = format!("{location}/metadata/replaced-{n}.metadata.json");
            match apply_commit(&state.1, &state.0, r.body.as_bytes(), &next) {
                Ok(_) if commits == Commits::Lost => error(500, "ServiceFailureException"),
                Ok(metadata) => {
                    let body =
                        json!({"metadata-location": next, "metadata": metadata, "config": {}});
                    *state = (next, metadata, n);
                    Reply::Json(200, body.to_string())
                }
                Err(refusal) => Reply::Json(refusal.status, refusal.body()),
            }
        }
        _ => error(404, "NoSuchTableException"),
    })
}

fn session(server: &Server) -> Session {
    let pairs = [
        ("krishiv.catalog.lake.type", "iceberg-rest"),
        ("krishiv.catalog.lake.uri", server.base.as_str()),
        ("krishiv.catalog.lake.storage", "allowed-prefixes"),
        ("krishiv.catalog.lake.option.write", "true"),
    ];
    session_with(DeclMode::Embedded, &pairs, &[])
}

fn run(s: &Session, sql: &str) -> Result<(), String> {
    block_on(async { s.sql(sql).await?.collect().await })
        .map(drop)
        .map_err(|e: krishiv_common::error::KrishivError| e.to_string())
}

/// The `id`s of `db.t`, in the table's order.
fn ids(s: &Session) -> Vec<i64> {
    rows(s, "SELECT id, CAST(id AS STRING) AS text FROM lake.db.t")
        .into_iter()
        .map(|(id, _)| id)
        .collect()
}

/// The bodies posted to `to`, in order.
fn posted(server: &Server, to: &str) -> Vec<Value> {
    server
        .seen()
        .iter()
        .filter(|s| s.method == "POST" && s.target.split('?').next() == Some(to))
        .map(|s| serde_json::from_str(&s.body).unwrap())
        .collect()
}

/// The names of `body`'s updates, sorted: their order is not Spark-observable.
fn actions(body: &Value) -> Vec<&str> {
    let updates = body["updates"].as_array().unwrap();
    let mut names: Vec<&str> = updates
        .iter()
        .map(|u| u["action"].as_str().unwrap())
        .collect();
    names.sort_unstable();
    names
}

fn update<'a>(body: &'a Value, action: &str) -> &'a Value {
    let updates = body["updates"].as_array().unwrap();
    updates.iter().find(|u| u["action"] == action).unwrap()
}

fn requirements(body: &Value) -> Vec<&str> {
    let all = body["requirements"].as_array().unwrap();
    let mut names: Vec<&str> = all.iter().map(|r| r["type"].as_str().unwrap()).collect();
    names.sort_unstable();
    names
}

/// The body Spark posted for the recorded statement `n`.
fn recorded(n: usize) -> Value {
    let file = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/fixtures/iceberg-1.12.0/rest-replace.json"
    );
    let all: Value = serde_json::from_str(&std::fs::read_to_string(file).unwrap()).unwrap();
    all[n]["requests"][0]["body"].clone()
}

#[test]
fn a_replace_is_one_commit_with_the_updates_spark_sends() {
    let dir = tempfile::tempdir().unwrap();
    let server = catalog(dir.path(), Commits::Apply);
    let s = session(&server);
    run(
        &s,
        "CREATE OR REPLACE TABLE lake.db.t (name STRING, id BIGINT, \
         w STRUCT<a: INT, b: STRING>) USING iceberg PARTITIONED BY (id) \
         TBLPROPERTIES ('k'='v2')",
    )
    .unwrap();
    let bodies = posted(&server, TABLE);
    assert_eq!(bodies.len(), 1);
    let (ours, spark) = (&bodies[0], recorded(7));
    assert_eq!(actions(ours), actions(&spark));
    assert_eq!(requirements(ours), requirements(&spark));
    // Spark's table called the string column `s`.
    let mut schema = update(&spark, "add-schema")["schema"].clone();
    schema["fields"][0]["name"] = json!("name");
    assert_eq!(
        update(ours, "add-schema")["schema"]["fields"],
        schema["fields"]
    );
    assert_eq!(
        update(ours, "add-spec")["spec"]["fields"][0]["source-id"],
        json!(1)
    );
    assert_eq!(update(ours, "set-properties")["updates"]["k"], json!("v2"));
    assert_eq!(posted(&server, TABLES).len(), 0);
    assert!(ids(&s).is_empty());
}

#[test]
fn a_replace_as_select_may_read_the_table_it_replaces() {
    let dir = tempfile::tempdir().unwrap();
    let server = catalog(dir.path(), Commits::Apply);
    let s = session(&server);
    for (statement, expected) in [
        ("REPLACE TABLE", vec![3, 4]),
        ("CREATE OR REPLACE TABLE", vec![4, 5]),
    ] {
        run(
            &s,
            &format!(
                "{statement} lake.db.t USING iceberg AS \
                 SELECT id + 1 AS id FROM lake.db.t WHERE id > 1"
            ),
        )
        .unwrap();
        let mut found = ids(&s);
        found.sort_unstable();
        assert_eq!(found, expected);
    }
    let bodies = posted(&server, TABLE);
    assert_eq!(bodies.len(), 2);
    for body in &bodies {
        let snapshot = &update(body, "add-snapshot")["snapshot"];
        assert_eq!(snapshot["summary"]["operation"], json!("overwrite"));
        assert!(
            snapshot
                .get("parent-snapshot-id")
                .is_none_or(Value::is_null)
        );
        assert_eq!(
            update(body, "remove-snapshot-ref")["ref-name"],
            json!("main")
        );
        assert_eq!(
            update(body, "set-snapshot-ref")["snapshot-id"],
            snapshot["snapshot-id"]
        );
    }
}

#[test]
fn a_replace_without_rows_empties_the_table_with_a_delete_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let server = catalog(dir.path(), Commits::Apply);
    let s = session(&server);
    run(
        &s,
        "REPLACE TABLE lake.db.t USING iceberg AS SELECT id FROM lake.db.t WHERE false",
    )
    .unwrap();
    let bodies = posted(&server, TABLE);
    assert_eq!(bodies.len(), 1);
    let snapshot = &update(&bodies[0], "add-snapshot")["snapshot"];
    assert_eq!(snapshot["summary"]["operation"], json!("delete"));
    assert!(ids(&s).is_empty());
}

#[test]
fn a_replace_of_a_missing_table_fails_without_a_request() {
    let dir = tempfile::tempdir().unwrap();
    let server = catalog(dir.path(), Commits::Apply);
    let s = session(&server);
    for sql in [
        "REPLACE TABLE lake.db.missing (id INT) USING iceberg",
        "REPLACE TABLE lake.db.missing USING iceberg AS SELECT 1 AS id",
    ] {
        let e = run(&s, sql).unwrap_err();
        assert!(e.contains("TABLE_OR_VIEW_NOT_FOUND"), "{e}");
        assert!(e.contains("`db`.`missing`"), "{e}");
    }
    assert!(server.seen().iter().all(|r| r.method != "POST"));
}

#[test]
fn create_or_replace_of_a_missing_table_asks_for_a_create() {
    let dir = tempfile::tempdir().unwrap();
    let server = catalog(dir.path(), Commits::Apply);
    let s = session(&server);
    // This catalog refuses every create, so only the request matters.
    let sql = "CREATE OR REPLACE TABLE lake.db.fresh (id INT) USING iceberg";
    run(&s, sql).unwrap_err();
    let creates = posted(&server, TABLES);
    assert_eq!(creates.len(), 1);
    assert_eq!(creates[0]["name"], json!("fresh"));
}

#[test]
fn a_concurrent_change_ends_the_replace_after_one_commit() {
    for (commits, class) in [
        (Commits::Conflict, "KRISHIV_ICEBERG_COMMIT_CONFLICT"),
        (Commits::Lost, "KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN"),
    ] {
        for sql in [
            "REPLACE TABLE lake.db.t (id BIGINT) USING iceberg",
            "REPLACE TABLE lake.db.t USING iceberg AS SELECT 1 AS id",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let server = catalog(dir.path(), commits);
            let s = session(&server);
            let e = run(&s, sql).unwrap_err();
            assert!(e.contains(class), "{sql}: {e}");
            assert_eq!(posted(&server, TABLE).len(), 1, "{sql}");
            assert_eq!(ids(&s).len(), 3, "{sql}");
        }
    }
}
