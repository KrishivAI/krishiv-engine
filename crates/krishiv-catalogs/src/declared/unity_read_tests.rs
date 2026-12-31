// SPDX-License-Identifier: Apache-2.0
//! Declared Unity tables read through a session: a fake Unity Catalog server names local
//! directories, which hold Parquet files and, for the Delta tables, a hand-written commit 0.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::path::Path;
use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::CatalogSetup;
use krishiv_session::{EngineRuntime, Session};

use super::UnityFactory;
use super::delta_test_tables::{PLAIN, write_log, write_rows};
use super::read_tests::{FEW_THREADS, every_open_ends, pairs, rows};
use super::tests::path;
use crate::http_test_server::{Reply, Server, serve};

fn run(s: &Session, sql: &str) -> Result<Vec<arrow_array::RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

fn column(name: &str, ty: &str, position: u32, partition: Option<u32>) -> String {
    let partition = partition.map_or(String::new(), |p| format!(r#", "partition_index": {p}"#));
    format!(
        r#"{{"name": "{name}", "type_text": "{ty}", "position": {position}, "nullable": true{partition}}}"#
    )
}

pub(super) fn id_name() -> String {
    format!(
        "{}, {}",
        column("id", "bigint", 0, None),
        column("name", "string", 1, None)
    )
}

/// A session over a server whose `db.t` is a `format` table at `location` with `columns`.
pub(super) fn session(format: &str, location: &str, columns: &str) -> (Server, Session) {
    session_on(format, location, columns, "8")
}

/// [`session`] with `threads` `krishiv.io.blockingThreads`.
fn session_on(format: &str, location: &str, columns: &str, threads: &str) -> (Server, Session) {
    let table = format!(
        r#"{{"name": "t", "catalog_name": "lake", "schema_name": "db", "table_type": "EXTERNAL",
            "data_source_format": "{format}", "storage_location": "{location}", "columns": [{columns}]}}"#
    );
    let server = serve(move |r| match path(r) {
        "/api/2.1/unity-catalog/tables/lake.db.t" => Reply::Json(200, table.clone()),
        _ => Reply::Json(
            404,
            r#"{"error_code": "TABLE_NOT_FOUND", "message": "no"}"#.into(),
        ),
    });
    let session = session_over(&server, threads);
    (server, session)
}

/// A session whose catalog `lake` is the Unity Catalog `server`.
fn session_over(server: &Server, threads: &str) -> Session {
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(UnityFactory))
        .setting("krishiv.catalog.lake.type", "unity")
        .setting("krishiv.catalog.lake.uri", server.base.as_str())
        .setting("krishiv.catalog.lake.storage", "allowed-prefixes");
    let runtime = EngineRuntime::builder()
        .catalogs(setup)
        .config("krishiv.io.blockingThreads", threads)
        .build()
        .unwrap();
    Session::builder().runtime(runtime).build().unwrap()
}

pub(super) fn url(dir: &Path) -> String {
    krishiv_exec::files::file_url(dir)
}

const QUERY: &str = "SELECT id, name FROM lake.db.t";

fn refusal(s: &Session) -> (ErrorClass, String) {
    let e = run(s, QUERY).unwrap_err();
    (e.error_class(), e.to_string())
}

#[test]
fn opens_end_on_few_blocking_threads() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let file = write_rows(&dir);
    write_log(&dir, &file, PLAIN, "{}");
    for (threads, at_once) in FEW_THREADS {
        for format in ["DELTA", "PARQUET"] {
            let (_server, s) = session_on(format, &url(&dir), &id_name(), threads);
            every_open_ends(s, QUERY, at_once, pairs(&[(1, "a"), (2, "b")]));
        }
    }
}

#[test]
fn a_delta_table_reads_the_files_of_its_log() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let file = write_rows(&dir);
    write_log(&dir, &file, PLAIN, "{}");
    // A file the log does not name is not part of the table.
    std::fs::copy(dir.join(&file), dir.join("stray.parquet")).unwrap();
    let (_server, s) = session("DELTA", &url(&dir), &id_name());
    assert_eq!(rows(&s, QUERY), pairs(&[(1, "a"), (2, "b")]));
    // Both sides of a self-join read the one provider.
    let joined = "SELECT a.id, b.name FROM lake.db.t a JOIN lake.db.t b ON a.id = b.id";
    assert_eq!(rows(&s, joined), pairs(&[(1, "a"), (2, "b")]));
}

#[test]
fn a_parquet_table_reads_the_files_under_its_location() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    write_rows(&dir);
    let (_server, s) = session("PARQUET", &url(&dir), &id_name());
    assert_eq!(rows(&s, QUERY), pairs(&[(1, "a"), (2, "b")]));
}

#[test]
fn a_catalog_managed_delta_table_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let file = write_rows(&dir);
    let protocol = r#"{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["vacuumProtocolCheck","catalogManaged"],"writerFeatures":["vacuumProtocolCheck","catalogManaged","inCommitTimestamp"]}"#;
    write_log(
        &dir,
        &file,
        protocol,
        r#"{"delta.enableInCommitTimestamps":"true"}"#,
    );
    let (_server, s) = session("DELTA", &url(&dir), &id_name());
    let (class, text) = refusal(&s);
    assert_eq!(
        class,
        ErrorClass::UnsupportedFeatureTableOperation,
        "{text}"
    );
    assert!(text.contains("catalog-managed"), "{text}");
}

/// A session over a server whose `db.t` is a `MANAGED` Delta table at `dir`; UC's Delta API answers with
/// `commits` and `latest`.
fn managed_session(dir: &Path, commits: &serde_json::Value, latest: i64) -> (Server, Session) {
    let location = url(dir);
    let managed = serde_json::json!({
        "metadata": {
            "etag": "e", "table-type": "MANAGED", "table-uuid": "8f4c1a52-6f0e-4d5e-9d0b-0b8f0f3f8a11",
            "location": location, "created-time": 1, "updated-time": 2,
            "columns": {"type": "struct", "fields": [
                {"name": "id", "type": "long", "nullable": true, "metadata": {}},
                {"name": "name", "type": "string", "nullable": true, "metadata": {}}]},
            "partition-columns": [], "properties": {}
        },
        "commits": commits,
        "latest-table-version": latest
    })
    .to_string();
    session_answering(dir, 200, managed)
}

/// A managed table in `dir` whose Delta API answers with `status` and `body`.
fn session_answering(dir: &Path, status: u16, body: String) -> (Server, Session) {
    let location = url(dir);
    let table = format!(
        r#"{{"name": "t", "catalog_name": "lake", "schema_name": "db", "table_type": "MANAGED",
            "data_source_format": "DELTA", "storage_location": "{location}", "columns": [{}]}}"#,
        id_name()
    );
    let server = serve(move |r| match path(r) {
        "/api/2.1/unity-catalog/tables/lake.db.t" => Reply::Json(200, table.clone()),
        "/api/2.1/unity-catalog/delta/v1/catalogs/lake/schemas/db/tables/t" => {
            Reply::Json(status, body.clone())
        }
        _ => Reply::Json(
            404,
            r#"{"error_code": "TABLE_NOT_FOUND", "message": "no"}"#.into(),
        ),
    });
    let session = session_over(&server, "8");
    (server, session)
}

const MANAGED: &str = r#"{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["vacuumProtocolCheck","catalogManaged"],"writerFeatures":["vacuumProtocolCheck","catalogManaged","inCommitTimestamp"]}"#;
const TIMESTAMPS: &str = r#"{"delta.enableInCommitTimestamps":"true"}"#;

#[test]
fn a_managed_delta_table_is_read_at_the_catalog_s_version() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let file = write_rows(&dir);
    write_log(&dir, &file, MANAGED, TIMESTAMPS);
    let (_server, s) = managed_session(&dir, &serde_json::json!([]), 0);
    assert_eq!(rows(&s, QUERY), pairs(&[(1, "a"), (2, "b")]));

    // Version 1, which removes the file, is known to the catalog only.
    let staged = "00000000000000000001.5b1f0c5e-0000-4000-8000-000000000001.json";
    let text = format!(
        r#"{{"commitInfo":{{"timestamp":2,"inCommitTimestamp":2,"operation":"DELETE"}}}}
{{"remove":{{"path":"{file}","deletionTimestamp":2,"dataChange":true}}}}
"#
    );
    std::fs::create_dir_all(dir.join("_delta_log/_staged_commits")).unwrap();
    std::fs::write(dir.join("_delta_log/_staged_commits").join(staged), &text).unwrap();
    let commits = serde_json::json!([{"version": 1, "timestamp": 2, "file-name": staged,
        "file-size": text.len(), "file-modification-timestamp": 2}]);
    let (_server, s) = managed_session(&dir, &commits, 1);
    assert_eq!(rows(&s, QUERY), pairs(&[]));

    // The catalog is ahead of everything found.
    let (_server, s) = managed_session(&dir, &serde_json::json!([]), 1);
    let (class, text) = refusal(&s);
    assert_eq!(
        class,
        ErrorClass::UnsupportedFeatureTableOperation,
        "{text}"
    );
    assert!(text.contains("do not hold every commit"), "{text}");
}

/// The log alone may lack the newest commits, so without the catalog's answer nothing is read.
#[test]
fn a_managed_table_is_not_read_when_the_delta_api_fails() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let file = write_rows(&dir);
    write_log(&dir, &file, MANAGED, TIMESTAMPS);
    for (status, kind) in [
        (403, "PermissionDeniedException"),
        (404, "NoSuchTableException"),
        (500, "InternalServerErrorException"),
    ] {
        let body = serde_json::json!({
            "error": {"message": "no answer", "type": kind, "code": status}
        });
        let (_server, s) = session_answering(&dir, status, body.to_string());
        assert!(run(&s, QUERY).is_err(), "status {status}");
    }
    let (_server, s) = session_answering(&dir, 200, "{}".into());
    assert!(run(&s, QUERY).is_err(), "an answer without a version");
}

#[test]
fn a_managed_table_that_is_not_catalog_managed_is_read_from_its_log() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let file = write_rows(&dir);
    write_log(&dir, &file, PLAIN, "{}");
    let (_server, s) = managed_session(&dir, &serde_json::json!([]), 0);
    assert_eq!(rows(&s, QUERY), pairs(&[(1, "a"), (2, "b")]));
}

#[test]
fn a_delta_log_with_other_columns_than_the_catalog_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let file = write_rows(&dir);
    write_log(&dir, &file, PLAIN, "{}");
    let columns = format!(
        "{}, {}",
        column("id", "bigint", 0, None),
        column("other", "string", 1, None)
    );
    let (_server, s) = session("DELTA", &url(&dir), &columns);
    let e = run(&s, "SELECT id FROM lake.db.t").unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation
    );
    assert!(e.to_string().contains("differ"), "{e}");
}

#[test]
fn csv_partitioned_parquet_and_glob_locations_are_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    write_rows(&dir);
    let partitioned = format!(
        "{}, {}",
        column("id", "bigint", 0, None),
        column("name", "string", 1, Some(0))
    );
    let glob = format!("{}/*", url(&dir));
    for (format, location, columns, said) in [
        ("CSV", url(&dir), id_name(), "CSV"),
        ("PARQUET", url(&dir), partitioned, "partitioned"),
        ("PARQUET", glob, id_name(), "glob"),
    ] {
        let (_server, s) = session(format, &location, &columns);
        let (class, text) = refusal(&s);
        assert_eq!(
            class,
            ErrorClass::UnsupportedFeatureTableOperation,
            "{text}"
        );
        assert!(text.contains(said), "{text}");
        assert!(!text.contains(location.as_str()), "{text}");
    }
}
