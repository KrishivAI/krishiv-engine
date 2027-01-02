// SPDX-License-Identifier: Apache-2.0
//! `CALL cat.system.snapshot(..)` into a declared Iceberg REST catalog over loopback HTTP: the table is staged, the
//! source's files are imported, and one `assert-create` commit creates the table with them. Also the staged create,
//! of `snapshot` and of a CTAS, on `storage = vended`: the create's own credential is the only one there is.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::apply_commit;
use krishiv_session::EngineRuntime;
use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::CatalogSetup;
use serde_json::{Value, json};

use super::call_tests::{call, result_row};
use super::read_tests::{pairs, rows, session_with};
use super::tests::path;
use super::vended::{VendedCache, VendedClock};
use super::vended_read_tests::{ClockedFactory, WRITER, signed_with, vended};
use crate::iceberg_rest::test_server::{Reply, Seen, Server, serve};
use crate::s3_test_server::{S3Server, serve_s3};

const TABLES: &str = "/v1/namespaces/db/tables";
const TARGET: &str = "/v1/namespaces/db/tables/c";
const STAGED_KEY: &str = "AKIASTAGEDKEY";
const LOADED_KEY: &str = "AKIALOADEDKEY";
const HOUR: Duration = Duration::from_secs(3600);
const SNAPSHOT: &str = "CALL lake.system.snapshot(source_table => 'src', table => 'lake.db.c')";

fn refused(status: u16, kind: &str) -> Reply {
    let body = json!({"error": {"message": "no", "type": kind, "code": status}});
    Reply::Json(status, body.to_string())
}

/// What the catalog does with the staged create.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Create {
    Stages,
    Exists,
    NoNamespace,
    /// Stages the table with these properties over the request's.
    With(&'static [(&'static str, &'static str)]),
}

/// The metadata of a table without columns, partitions or properties: what an `assert-create` commit starts from, so
/// that the created table has only what the commit sets. Its schema, and its spec when `partitioned`, have the id -1, so
/// that the commit's get the id 0, as in a new table; an unpartitioned spec of the commit takes the id of this one.
fn no_table(partitioned: bool) -> Value {
    let spec = if partitioned { -1 } else { 0 };
    json!({
        "format-version": 2,
        "table-uuid": "00000000-0000-4000-8000-000000000000",
        "location": "file:///no/table",
        "last-sequence-number": 0,
        "last-updated-ms": 0,
        "last-column-id": 0,
        "current-schema-id": -1,
        "schemas": [{"type": "struct", "schema-id": -1, "fields": []}],
        "default-spec-id": spec,
        "partition-specs": [{"spec-id": spec, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "current-snapshot-id": -1,
    })
}

/// The metadata of the table that the create request `body` asks for.
fn staged_metadata(body: &Value, location: &str) -> Value {
    let mut properties = body["properties"].clone();
    // The catalog takes the version out of the properties, as Java's `TableMetadata.newTableMetadata` does.
    properties.as_object_mut().unwrap().remove("format-version");
    json!({
        "format-version": 2,
        "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
        "location": location,
        "last-sequence-number": 0,
        "last-updated-ms": 1_700_000_000_000_i64,
        "last-column-id": body["schema"]["fields"].as_array().unwrap().len(),
        "current-schema-id": 0,
        "schemas": [body["schema"]],
        "default-spec-id": 0,
        "partition-specs": [body["partition-spec"]],
        "last-partition-id": 999 + body["partition-spec"]["fields"].as_array().unwrap().len(),
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": properties,
        "current-snapshot-id": -1,
    })
}

/// A catalog without tables that stages `db.c` at `location` and creates it on an `assert-create` commit. `vends`:
/// the credentials of the staged answer and of a later load.
fn catalog(location: String, create: Create, vends: Option<(Vec<String>, Vec<String>)>) -> Server {
    let (staged_keys, loaded_keys) = vends.unwrap_or_default();
    let dir = tempfile::tempdir().unwrap();
    let created: Mutex<Option<Value>> = Mutex::default();
    let answer = move |metadata: &Value, committed: bool| {
        let keys = if committed {
            &loaded_keys
        } else {
            &staged_keys
        };
        let keys: Vec<Value> = keys
            .iter()
            .map(|k| serde_json::from_str(k).unwrap())
            .collect();
        let mut body = json!({"metadata": metadata, "config": {}, "storage-credentials": keys});
        if committed {
            let at = metadata["location"].as_str().unwrap();
            body["metadata-location"] = json!(format!("{at}/metadata/v1.metadata.json"));
        }
        Reply::Json(200, body.to_string())
    };
    serve(move |r: &Seen| match (r.method.as_str(), path(r)) {
        (_, "/v1/config") => Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into()),
        ("POST", TABLES) => match create {
            Create::Exists => refused(409, "AlreadyExistsException"),
            Create::NoNamespace => refused(404, "NoSuchNamespaceException"),
            Create::Stages | Create::With(_) => {
                let body: Value = serde_json::from_str(&r.body).unwrap();
                assert_eq!(body["stage-create"], json!(true));
                let mut metadata = staged_metadata(&body, &location);
                if let Create::With(properties) = create {
                    for (key, value) in properties {
                        metadata["properties"][*key] = json!(value);
                    }
                }
                answer(&metadata, false)
            }
        },
        ("GET", TARGET) => match created.lock().unwrap().as_ref() {
            Some(m) => answer(m, true),
            None => refused(404, "NoSuchTableException"),
        },
        ("POST", TARGET) => {
            let mut commit: Value = serde_json::from_str(&r.body).unwrap();
            assert_eq!(commit["requirements"], json!([{"type": "assert-create"}]));
            // The helper commits onto a table, so an empty one stands for the one that does not exist.
            commit["requirements"] = json!([]);
            let next = format!("file://{}/v1.metadata.json", dir.path().display());
            let partitioned = commit["updates"].as_array().unwrap().iter().any(|u| {
                u["action"] == "add-spec" && !u["spec"]["fields"].as_array().unwrap().is_empty()
            });
            let base = no_table(partitioned);
            match apply_commit(&base, &next, commit.to_string().as_bytes(), &next) {
                Ok(mut m) => {
                    for (list, id) in [("schemas", "schema-id"), ("partition-specs", "spec-id")] {
                        let entries = m[list].as_array_mut().unwrap();
                        entries.retain(|e| e[id].as_i64().unwrap() >= 0);
                    }
                    let reply = answer(&m, true);
                    *created.lock().unwrap() = Some(m);
                    reply
                }
                Err(refusal) => Reply::Json(refusal.status, refusal.body()),
            }
        }
        _ => refused(404, "NoSuchTableException"),
    })
}

/// A session whose own tables lie under `dir`, with the catalog `lake` on `server`.
fn session(server: &Server, dir: &std::path::Path, write: &str) -> Session {
    let warehouse = dir.join("warehouse");
    let settings = [
        ("krishiv.catalog.lake.type", "iceberg-rest"),
        ("krishiv.catalog.lake.uri", server.base.as_str()),
        ("krishiv.catalog.lake.storage", "allowed-prefixes"),
        ("krishiv.catalog.lake.option.write", write),
    ];
    let config = [("spark.sql.warehouse.dir", warehouse.to_str().unwrap())];
    session_with(DeclMode::Embedded, &settings, &config)
}

fn run(s: &Session, sql: &str) {
    block_on(async { s.sql(sql).await?.collect().await })
        .map(drop)
        .unwrap_or_else(|e: KrishivError| panic!("{sql}: {e}"));
}

/// The bodies posted to `to`.
fn posted(server: &Server, to: &str) -> Vec<Value> {
    server
        .seen()
        .iter()
        .filter(|r| r.method == "POST" && path(r) == to)
        .map(|r| serde_json::from_str(&r.body).unwrap())
        .collect()
}

fn local(dir: &std::path::Path) -> String {
    format!("file://{}/c", dir.display())
}

/// `src (id, name)` at `location`, with two rows in one file each.
fn source(s: &Session, location: &str) {
    run(
        s,
        &format!("CREATE TABLE src (id BIGINT, name STRING) USING parquet LOCATION '{location}'"),
    );
    run(s, "INSERT INTO src VALUES (1, 'a')");
    run(s, "INSERT INTO src VALUES (2, 'b')");
}

#[test]
fn a_snapshot_stages_the_table_and_creates_it_with_its_files_in_one_commit() {
    let dir = tempfile::tempdir().unwrap();
    let server = catalog(local(dir.path()), Create::Stages, None);
    let s = session(&server, dir.path(), "true");
    source(&s, &format!("file://{}/src", dir.path().display()));
    assert_eq!(
        result_row(&s, SNAPSHOT),
        [("imported_files_count".to_owned(), 2)]
    );
    let stages = posted(&server, TABLES);
    assert_eq!(stages.len(), 1);
    assert_eq!(stages[0]["properties"]["gc.enabled"], json!("false"));
    assert_eq!(stages[0]["properties"]["snapshot"], json!("true"));
    assert_eq!(posted(&server, TARGET).len(), 1);
    let expected = pairs(&[(1, "a"), (2, "b")]);
    assert_eq!(rows(&s, "SELECT id, name FROM lake.db.c"), expected);
    assert_eq!(rows(&s, "SELECT id, name FROM src"), expected);
    // The commit alone makes the table, so it must set what keeps the source's files.
    let set = posted(&server, TARGET)[0]["updates"]
        .as_array()
        .unwrap()
        .iter()
        .find(|u| u["action"] == "set-properties")
        .cloned()
        .unwrap();
    assert_eq!(set["updates"]["gc.enabled"], json!("false"));
}

/// Garbage collection in the new table would delete the source's files.
#[test]
fn a_catalog_that_does_not_keep_gc_off_gets_no_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let create = Create::With(&[("gc.enabled", "true")]);
    let server = catalog(local(dir.path()), create, None);
    let s = session(&server, dir.path(), "true");
    source(&s, &format!("file://{}/src", dir.path().display()));
    let e = call(&s, SNAPSHOT).to_string();
    assert!(e.contains("did not keep gc.enabled=false"), "{e}");
    assert!(posted(&server, TARGET).is_empty());
}

/// The catalog's own choice of a data folder is checked too.
#[test]
fn a_write_path_the_catalog_sets_inside_the_source_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let src = format!("file://{}/src", dir.path().display());
    let inside: &'static str = Box::leak(format!("{src}/data").into_boxed_str());
    let properties = Box::leak(Box::new([("write.data.path", inside)]));
    let server = catalog(local(dir.path()), Create::With(properties), None);
    let s = session(&server, dir.path(), "true");
    source(&s, &src);
    let e = call(&s, SNAPSHOT).to_string();
    assert!(e.contains("overlap with source table location"), "{e}");
    assert_eq!(posted(&server, TABLES).len(), 1);
    assert!(posted(&server, TARGET).is_empty());
}

/// The data files of an Iceberg table carry its field ids, and a reader goes by those, not by the names.
#[test]
fn a_source_file_with_other_field_ids_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let first = catalog(local(dir.path()), Create::Stages, None);
    let s = session(&first, dir.path(), "true");
    run(
        &s,
        "CREATE TABLE lake.db.c USING iceberg AS SELECT CAST(7 AS BIGINT) AS id, 'x' AS name",
    );
    let files = format!("{}/data", local(dir.path()));
    for (columns, same) in [
        ("id BIGINT, name STRING", true),
        ("name STRING, id BIGINT", false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let server = catalog(local(dir.path()), Create::Stages, None);
        let s = session(&server, dir.path(), "true");
        run(
            &s,
            &format!("CREATE TABLE src ({columns}) USING parquet LOCATION '{files}'"),
        );
        if same {
            assert_eq!(result_row(&s, SNAPSHOT)[0].1, 1);
            assert_eq!(
                rows(&s, "SELECT id, name FROM lake.db.c"),
                pairs(&[(7, "x")])
            );
        } else {
            let e = call(&s, SNAPSHOT).to_string();
            assert!(e.contains("has field ids of its own"), "{e}");
            assert!(posted(&server, TARGET).is_empty());
        }
    }
}

/// A folder the call's properties name is checked like the location, before the catalog is asked.
#[test]
fn a_write_path_inside_the_source_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let server = catalog(local(dir.path()), Create::Stages, None);
    let s = session(&server, dir.path(), "true");
    let src = format!("file://{}/src", dir.path().display());
    source(&s, &src);
    for key in ["write.data.path", "write.metadata.path"] {
        let sql = format!(
            "CALL lake.system.snapshot(source_table => 'src', table => 'lake.db.c', \
             properties => map('{key}', '{src}/in'))"
        );
        let e = call(&s, &sql).to_string();
        assert!(
            e.contains("overlap with source table location"),
            "{key}: {e}"
        );
    }
    assert!(posted(&server, TABLES).is_empty());
}

/// The partition columns and the comments go into the request; the partition values come from the folders' names.
#[test]
fn a_snapshot_keeps_partitions_and_column_comments() {
    let dir = tempfile::tempdir().unwrap();
    let server = catalog(local(dir.path()), Create::Stages, None);
    let s = session(&server, dir.path(), "true");
    run(
        &s,
        &format!(
            "CREATE TABLE src (id BIGINT COMMENT 'the key', name STRING) USING parquet \
             PARTITIONED BY (name) LOCATION 'file://{}/src'",
            dir.path().display()
        ),
    );
    run(&s, "INSERT INTO src VALUES (1, 'a'), (2, 'b')");
    assert_eq!(result_row(&s, SNAPSHOT)[0].1, 2);
    let body = &posted(&server, TABLES)[0];
    assert_eq!(body["schema"]["fields"][0]["doc"], json!("the key"));
    assert_eq!(body["schema"]["fields"][1].get("doc"), None);
    let partition = &body["partition-spec"]["fields"][0];
    assert_eq!(
        (&partition["name"], &partition["transform"]),
        (&json!("name"), &json!("identity"))
    );
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.c"),
        pairs(&[(1, "a"), (2, "b")])
    );
}

#[test]
fn a_snapshot_the_catalog_cannot_stage_commits_nothing() {
    for (create, class) in [
        (Create::Exists, ErrorClass::TableOrViewAlreadyExists),
        (Create::NoNamespace, ErrorClass::SchemaNotFound),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let server = catalog(local(dir.path()), create, None);
        let s = session(&server, dir.path(), "true");
        source(&s, &format!("file://{}/src", dir.path().display()));
        let e = call(&s, SNAPSHOT);
        assert_eq!(e.error_class(), class, "{e}");
        assert!(posted(&server, TARGET).is_empty(), "{create:?}");
    }
}

/// The catalog puts the table inside the source's folder: refused after the staged create, which leaves no table.
#[test]
fn a_snapshot_refused_after_staging_leaves_no_table() {
    let dir = tempfile::tempdir().unwrap();
    let inside = format!("file://{}/src/c", dir.path().display());
    let server = catalog(inside, Create::Stages, None);
    let s = session(&server, dir.path(), "true");
    source(&s, &format!("file://{}/src", dir.path().display()));
    let e = call(&s, SNAPSHOT).to_string();
    assert!(e.contains("overlap with source table location"), "{e}");
    assert_eq!(posted(&server, TABLES).len(), 1);
    assert!(posted(&server, TARGET).is_empty());
}

#[test]
fn a_snapshot_into_a_read_only_catalog_asks_the_catalog_for_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let server = catalog(local(dir.path()), Create::Stages, None);
    let s = session(&server, dir.path(), "false");
    source(&s, &format!("file://{}/src", dir.path().display()));
    let e = call(&s, SNAPSHOT);
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
    assert!(e.to_string().contains("option.write = true"), "{e}");
    assert!(posted(&server, TABLES).is_empty());
}

/// A session with `lake` on `server`, its storage vended, whose own S3 key is [`WRITER`].
fn vended_session(server: &Server, s3: &S3Server) -> Session {
    clocked_session(server, s3, &Arc::new(VendedClock::default()))
}

/// [`vended_session`] on a clock the test moves.
fn clocked_session(server: &Server, s3: &S3Server, clock: &Arc<VendedClock>) -> Session {
    let cache = Arc::new(VendedCache::with_clock(Arc::clone(clock)));
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(ClockedFactory(cache)))
        .setting("krishiv.catalog.lake.type", "iceberg-rest")
        .setting("krishiv.catalog.lake.uri", server.base.as_str())
        .setting("krishiv.catalog.lake.storage", "vended")
        .setting("krishiv.catalog.lake.option.write", "true");
    let runtime = EngineRuntime::builder()
        .catalogs(setup)
        .config("fs.s3a.endpoint", s3.endpoint.as_str())
        .config("fs.s3a.region", "us-east-1")
        .config("fs.s3a.access.key", WRITER)
        .config("fs.s3a.secret.key", "writer-secret")
        .build()
        .unwrap();
    Session::builder().runtime(runtime).build().unwrap()
}

fn vending_catalog(staged: Vec<String>) -> Server {
    let loaded = vec![vended("s3://bucket/wh", LOADED_KEY, HOUR)];
    catalog(
        "s3://bucket/wh/c".to_owned(),
        Create::Stages,
        Some((staged, loaded)),
    )
}

/// The catalog does not hold the table while its files are written, so it has no write key to ask it for.
#[test]
fn a_ctas_on_vended_storage_writes_with_the_staged_creates_key() {
    let s3 = serve_s3();
    let server = vending_catalog(vec![vended("s3://bucket/wh", STAGED_KEY, HOUR)]);
    let s = vended_session(&server, &s3);
    s3.deny(WRITER);
    run(
        &s,
        "CREATE TABLE lake.db.c USING iceberg AS SELECT CAST(7 AS BIGINT) AS id, 'x' AS name",
    );
    assert!(s3.seen().iter().any(|r| r.method == "PUT"));
    assert_eq!(s3.key_ids(), signed_with(&[STAGED_KEY]), "{:?}", s3.seen());
    assert_eq!(posted(&server, TARGET).len(), 1);
    // The created table is read with its own key: the staged one is not kept under the table's name.
    s3.deny(STAGED_KEY);
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.c"),
        pairs(&[(7, "x")])
    );
}

#[test]
fn a_snapshot_on_vended_storage_imports_with_the_staged_creates_key() {
    let s3 = serve_s3();
    let server = vending_catalog(vec![vended("s3://bucket/wh", STAGED_KEY, HOUR)]);
    let s = vended_session(&server, &s3);
    source(&s, "s3://bucket/wh/src");
    s3.clear_seen();
    assert_eq!(result_row(&s, SNAPSHOT)[0].1, 2);
    let writes = s3.seen();
    let mut writes = writes.iter().filter(|r| r.method == "PUT").peekable();
    assert!(writes.peek().is_some());
    assert!(writes.all(|r| r.key_id.as_deref() == Some(STAGED_KEY)));
    s3.deny(STAGED_KEY);
    s3.deny(WRITER);
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.c"),
        pairs(&[(1, "a"), (2, "b")])
    );
}

/// A staged key inside the refresh window still serves: nothing else is asked of the catalog before the commit.
#[test]
fn a_staged_key_near_its_expiry_is_not_refreshed() {
    let s3 = serve_s3();
    let server = vending_catalog(vec![vended("s3://bucket/wh", STAGED_KEY, HOUR)]);
    let clock = Arc::new(VendedClock::default());
    let s = clocked_session(&server, &s3, &clock);
    source(&s, "s3://bucket/wh/src");
    clock.advance(HOUR - Duration::from_secs(60));
    s3.clear_seen();
    assert_eq!(result_row(&s, SNAPSHOT)[0].1, 2);
    let requests = server.seen();
    let to_commit: Vec<_> = requests
        .iter()
        .take_while(|r| !(r.method == "POST" && path(r) == TARGET))
        .map(|r| path(r).to_owned())
        .collect();
    assert!(to_commit.len() < requests.len());
    assert!(
        !to_commit.iter().any(|p| p.ends_with("/credentials")),
        "{to_commit:?}"
    );
}

/// No key in the answer of the staged create: refused, and never written with the session's own key.
#[test]
fn a_staged_create_without_a_key_is_refused_on_vended_storage() {
    let s3 = serve_s3();
    let server = vending_catalog(Vec::new());
    let s = vended_session(&server, &s3);
    source(&s, "s3://bucket/wh/src");
    s3.clear_seen();
    for sql in [
        SNAPSHOT,
        "CREATE TABLE lake.db.c USING iceberg AS SELECT CAST(7 AS BIGINT) AS id",
    ] {
        let e = call(&s, sql);
        assert!(!s3.seen().iter().any(|r| r.method == "PUT"), "{sql}: {e}");
        assert!(posted(&server, TARGET).is_empty(), "{sql}: {e}");
    }
}
