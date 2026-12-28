// SPDX-License-Identifier: Apache-2.0
//! `CREATE TABLE ... AS SELECT` in a declared Iceberg REST catalog over loopback HTTP: the
//! table is staged, the rows written, and one `assert-create` commit creates it with them.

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
const SOURCE: &str = "/v1/namespaces/db/tables/t";
const TARGET: &str = "/v1/namespaces/db/tables/c";

fn missing() -> Reply {
    Reply::Json(
        404,
        r#"{"error": {"message": "no", "type": "NoSuchTableException", "code": 404}}"#.into(),
    )
}

/// A catalog holding `db.t`, which stages `db.c` with the posted schema and creates it on an
/// `assert-create` commit. `exists`: the create request is answered 409.
fn catalog(dir: &std::path::Path, exists: bool) -> Server {
    let table = write_table(dir).unwrap();
    let location = format!("file://{}/c", dir.display());
    std::fs::create_dir_all(dir.join("c/metadata")).unwrap();
    let mut staged = table.metadata.clone();
    let object = staged.as_object_mut().unwrap();
    for field in ["snapshots", "refs", "snapshot-log", "metadata-log"] {
        object.remove(field);
    }
    object.insert("current-snapshot-id".to_owned(), json!(-1));
    object.insert("last-sequence-number".to_owned(), json!(0));
    object.insert("location".to_owned(), json!(location));
    let source = json!({
        "metadata-location": table.metadata_location,
        "metadata": table.metadata,
        "config": {},
    })
    .to_string();
    let staged = Mutex::new(staged);
    let created: Arc<Mutex<Option<Value>>> = Arc::default();
    serve(move |r: &Seen| match (r.method.as_str(), path(r)) {
        (_, "/v1/config") => Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into()),
        ("GET", SOURCE) => Reply::Json(200, source.clone()),
        ("POST", TABLES) if exists => Reply::Json(
            409,
            r#"{"error": {"message": "there", "type": "AlreadyExistsException", "code": 409}}"#
                .into(),
        ),
        ("POST", TABLES) => {
            let mut staged = staged.lock().unwrap();
            let mut schema = serde_json::from_str::<Value>(&r.body).unwrap()["schema"].take();
            schema["schema-id"] = staged["current-schema-id"].clone();
            staged["schemas"] = json!([schema]);
            staged["last-column-id"] = json!(100);
            Reply::Json(200, json!({"metadata": *staged, "config": {}}).to_string())
        }
        ("GET", TARGET) => created.lock().unwrap().as_ref().map_or_else(missing, |m| {
            let body = json!({
                "metadata-location": format!("{location}/metadata/v1.metadata.json"),
                "metadata": m,
                "config": {},
            });
            Reply::Json(200, body.to_string())
        }),
        ("POST", TARGET) => {
            let mut commit: Value = serde_json::from_str(&r.body).unwrap();
            assert_eq!(commit["requirements"], json!([{"type": "assert-create"}]));
            // The helper commits onto a table, so the staged metadata stands for the new one.
            commit["requirements"] = json!([]);
            let next = format!("{location}/metadata/v1.metadata.json");
            match apply_commit(
                &staged.lock().unwrap(),
                &next,
                commit.to_string().as_bytes(),
                &next,
            ) {
                Ok(m) => {
                    let body = json!({"metadata-location": next, "metadata": m, "config": {}});
                    *created.lock().unwrap() = Some(m);
                    Reply::Json(200, body.to_string())
                }
                Err(refusal) => Reply::Json(refusal.status, refusal.body()),
            }
        }
        _ => missing(),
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

fn posts(server: &Server, to: &str) -> usize {
    server
        .seen()
        .iter()
        .filter(|s| s.method == "POST" && s.target.split('?').next() == Some(to))
        .count()
}

#[test]
fn a_ctas_stages_the_table_writes_and_creates_it_in_one_commit() {
    let dir = tempfile::tempdir().unwrap();
    let server = catalog(dir.path(), false);
    let s = session(&server);
    // `name` has a comment, which a declared catalog cannot store yet: refused rather than dropped.
    let e = run(
        &s,
        "CREATE TABLE lake.db.c USING iceberg AS SELECT id, name FROM lake.db.t",
    )
    .unwrap_err();
    assert!(e.contains("column DEFAULT and COMMENT"), "{e}");
    assert_eq!(posts(&server, TARGET), 0);
    run(
        &s,
        "CREATE TABLE lake.db.c USING iceberg AS SELECT id, concat(name, '') AS name FROM lake.db.t",
    )
    .unwrap();
    assert_eq!(posts(&server, TABLES), 1);
    assert_eq!(posts(&server, TARGET), 1);
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.c"),
        rows(&s, "SELECT id, name FROM lake.db.t")
    );
}

/// Iceberg has no `byte` or `short`: the new table's columns are `int`, and the rows are widened.
#[test]
fn a_ctas_widens_byte_and_short_columns_to_int() {
    let dir = tempfile::tempdir().unwrap();
    let server = catalog(dir.path(), false);
    let s = session(&server);
    run(
        &s,
        "CREATE TABLE lake.db.c USING iceberg AS SELECT id, CAST(1 AS SHORT) AS s, \
         CAST(2 AS TINYINT) AS b, array(CAST(3 AS SHORT)) AS a FROM lake.db.t",
    )
    .unwrap();
    assert_eq!(posts(&server, TARGET), 1);
    assert_eq!(
        rows(&s, "SELECT id, s, b, a FROM lake.db.c"),
        rows(&s, "SELECT id, 1, 2, array(3) FROM lake.db.t")
    );
}

#[test]
fn a_ctas_of_an_existing_table_fails_or_is_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let server = catalog(dir.path(), true);
    let s = session(&server);
    let e = run(&s, "CREATE TABLE lake.db.c USING iceberg AS SELECT 1 AS x").unwrap_err();
    assert!(e.contains("TABLE_OR_VIEW_ALREADY_EXISTS"), "{e}");
    run(
        &s,
        "CREATE TABLE IF NOT EXISTS lake.db.c USING iceberg AS SELECT 1 AS x",
    )
    .unwrap();
    assert_eq!(posts(&server, TARGET), 0);
}

/// As Spark 4.1.0 with Iceberg 1.12.0 (run, see `hive_ddl_tests.rs`): without `USING` the table names no file format, and
/// `NOT NULL` is the schema's `required`.
#[test]
fn a_rest_create_table_keeps_not_null_and_names_a_format_only_when_asked() {
    let dir = tempfile::tempdir().unwrap();
    let server = catalog(dir.path(), false);
    let s = session(&server);
    for using in ["", "USING iceberg", "USING parquet"] {
        let sql = format!("CREATE TABLE lake.db.c (id BIGINT NOT NULL, d DATE) {using}");
        run(&s, &sql).unwrap();
    }
    let bodies: Vec<Value> = server
        .seen()
        .iter()
        .filter(|r| r.method == "POST" && path(r) == TABLES)
        .map(|r| serde_json::from_str(&r.body).unwrap())
        .collect();
    let formats: Vec<_> = bodies
        .iter()
        .map(|b| b["properties"]["write.format.default"].as_str())
        .collect();
    assert_eq!(formats, [None, None, Some("parquet")]);
    for body in &bodies {
        let fields = body["schema"]["fields"].as_array().unwrap();
        let required: Vec<_> = fields.iter().map(|f| f["required"].as_bool()).collect();
        assert_eq!(required, [Some(true), Some(false)], "{body}");
    }
}
