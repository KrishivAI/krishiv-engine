// SPDX-License-Identifier: Apache-2.0
//! `CALL lake.system.snapshot(...)` in a declared Iceberg REST catalog over loopback HTTP: the
//! table is staged, its source's files registered, and one `assert-create` commit makes it with them.

use std::path::Path;
use std::sync::{Arc, Mutex};

use futures::executor::block_on;
use krishiv_connectors_iceberg::testing::apply_commit;
use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;
use serde_json::{Value, json};

use super::call_tests::{call, result_row};
use super::read_tests::{rows, session_with};
use super::tests::path;
use crate::iceberg_rest::test_server::{Reply, Seen, Server, serve};

const TABLES: &str = "/v1/namespaces/db/tables";
const TARGET: &str = "/v1/namespaces/db/tables/dst";
const SNAPSHOT: &str = "CALL lake.system.snapshot('spark_catalog.default.src', 'lake.db.dst')";

fn error(status: u16, kind: &str) -> Reply {
    let body = json!({"error": {"message": "no", "type": kind, "code": status}});
    Reply::Json(status, body.to_string())
}

/// The metadata a catalog answers to the staged create `body`, for a table at `location`.
fn first_metadata(body: &Value, location: &str) -> Value {
    let mut properties = body["properties"].clone();
    let version = properties
        .as_object_mut()
        .and_then(|p| p.remove("format-version"));
    assert_eq!(version, Some(json!("2")));
    let count = |list: &Value| list["fields"].as_array().map_or(0, Vec::len);
    json!({
        "format-version": 2,
        "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
        "location": location,
        "last-sequence-number": 0,
        "last-updated-ms": 1_700_000_000_000_i64,
        "last-column-id": count(&body["schema"]),
        "schemas": [body["schema"]],
        "current-schema-id": 0,
        "partition-specs": [body["partition-spec"]],
        "default-spec-id": 0,
        "last-partition-id": 999 + count(&body["partition-spec"]),
        "sort-orders": [{"order-id": 0, "fields": []}],
        "default-sort-order-id": 0,
        "properties": properties,
        "current-snapshot-id": -1,
    })
}

/// What the catalog refuses.
#[derive(Clone, Copy, PartialEq)]
enum Refuses {
    Nothing,
    /// The staged create, with this answer.
    Stage(u16, &'static str),
    /// The commit: another writer made the table first.
    Commit,
}

/// A catalog that stages `db.dst` under `dir` and creates it on an `assert-create` commit.
fn catalog(dir: &Path, refuses: Refuses) -> Server {
    let location = format!("file://{}/dst", dir.display());
    std::fs::create_dir_all(dir.join("dst/metadata")).unwrap();
    let next = format!("{location}/metadata/v1.metadata.json");
    let staged: Mutex<Option<Value>> = Mutex::default();
    let created: Arc<Mutex<Option<Value>>> = Arc::default();
    serve(move |r: &Seen| match (r.method.as_str(), path(r)) {
        (_, "/v1/config") => Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into()),
        ("POST", TABLES) => {
            if let Refuses::Stage(status, kind) = refuses {
                return error(status, kind);
            }
            let body: Value = serde_json::from_str(&r.body).unwrap();
            assert_eq!(body["stage-create"], json!(true));
            let metadata = first_metadata(&body, &location);
            *staged.lock().unwrap() = Some(metadata.clone());
            Reply::Json(200, json!({"metadata": metadata, "config": {}}).to_string())
        }
        ("GET", TARGET) => match created.lock().unwrap().as_ref() {
            Some(m) => Reply::Json(
                200,
                json!({"metadata-location": next, "metadata": m, "config": {}}).to_string(),
            ),
            None => error(404, "NoSuchTableException"),
        },
        ("POST", TARGET) if refuses == Refuses::Commit => error(409, "CommitFailedException"),
        ("POST", TARGET) => {
            let mut commit: Value = serde_json::from_str(&r.body).unwrap();
            assert_eq!(commit["requirements"], json!([{"type": "assert-create"}]));
            // The helper commits onto a table, so the staged metadata stands for the new one.
            commit["requirements"] = json!([]);
            let base = staged.lock().unwrap().clone().unwrap();
            match apply_commit(&base, &next, commit.to_string().as_bytes(), &next) {
                Ok(m) => {
                    let body = json!({"metadata-location": next, "metadata": m, "config": {}});
                    *created.lock().unwrap() = Some(m);
                    Reply::Json(200, body.to_string())
                }
                Err(refusal) => Reply::Json(refusal.status, refusal.body()),
            }
        }
        _ => error(404, "NoSuchTableException"),
    })
}

/// A session with `lake` on `server` and a partitioned Parquet table `src` of its own under `dir`.
fn session(server: &Server, dir: &Path, write: &str) -> Session {
    let pairs = [
        ("krishiv.catalog.lake.type", "iceberg-rest"),
        ("krishiv.catalog.lake.uri", server.base.as_str()),
        ("krishiv.catalog.lake.storage", "allowed-prefixes"),
        ("krishiv.catalog.lake.option.write", write),
    ];
    let warehouse = dir.join("warehouse");
    let config = [("spark.sql.warehouse.dir", warehouse.to_str().unwrap())];
    let s = session_with(DeclMode::Embedded, &pairs, &config);
    for sql in [
        "CREATE TABLE src (id BIGINT COMMENT 'the key', name STRING, day INT) USING parquet PARTITIONED BY (day)",
        "INSERT INTO src VALUES (1, 'a', 10), (2, 'b', 10), (3, NULL, 20)",
    ] {
        block_on(async { s.sql(sql).await?.collect().await }).unwrap();
    }
    s
}

fn posts(server: &Server, to: &str) -> Vec<Value> {
    server
        .seen()
        .iter()
        .filter(|r| r.method == "POST" && path(r) == to)
        .map(|r| serde_json::from_str(&r.body).unwrap())
        .collect()
}

#[test]
fn a_snapshot_makes_the_table_with_the_files_of_its_source_in_one_commit() {
    let dir = tempfile::tempdir().unwrap();
    let server = catalog(dir.path(), Refuses::Nothing);
    let s = session(&server, dir.path(), "true");
    let result = result_row(&s, SNAPSHOT);
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].0, "imported_files_count");
    assert!(result[0].1 >= 2, "one file per partition: {result:?}");

    let stage = posts(&server, TABLES);
    assert_eq!(stage.len(), 1);
    assert_eq!(stage[0]["schema"]["fields"][0]["doc"], json!("the key"));
    assert_eq!(stage[0]["partition-spec"]["fields"][0]["name"], "day");
    assert_eq!(stage[0]["properties"]["gc.enabled"], "false");
    assert_eq!(posts(&server, TARGET).len(), 1);

    let read = rows(&s, "SELECT id, name, day FROM lake.db.dst ORDER BY id");
    assert_eq!(
        read,
        rows(
            &s,
            "SELECT id, name, day FROM spark_catalog.default.src ORDER BY id"
        )
    );
}

#[test]
fn a_snapshot_the_catalog_does_not_stage_leaves_nothing() {
    for (status, kind, class) in [
        (
            409,
            "AlreadyExistsException",
            "TABLE_OR_VIEW_ALREADY_EXISTS",
        ),
        (404, "NoSuchNamespaceException", "SCHEMA_NOT_FOUND"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let server = catalog(dir.path(), Refuses::Stage(status, kind));
        let s = session(&server, dir.path(), "true");
        let e = call(&s, SNAPSHOT).to_string();
        assert!(e.contains(class), "{e}");
        assert_eq!(posts(&server, TARGET).len(), 0);
    }
}

#[test]
fn a_snapshot_in_a_read_only_catalog_asks_it_for_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let server = catalog(dir.path(), Refuses::Nothing);
    let s = session(&server, dir.path(), "false");
    let e = call(&s, SNAPSHOT).to_string();
    assert!(e.contains("option.write = true"), "{e}");
    assert_eq!(posts(&server, TABLES).len(), 0);
}

#[test]
fn a_snapshot_that_loses_the_name_to_another_writer_is_not_sent_again() {
    let dir = tempfile::tempdir().unwrap();
    let server = catalog(dir.path(), Refuses::Commit);
    let s = session(&server, dir.path(), "true");
    call(&s, SNAPSHOT);
    assert_eq!(posts(&server, TARGET).len(), 1);
}
