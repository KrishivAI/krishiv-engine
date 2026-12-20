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
use super::read_tests::{pairs, rows};
use super::tests::path;
use crate::http_test_server::{Reply, Server, serve};

fn run(s: &Session, sql: &str) -> Result<Vec<arrow_array::RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

/// Two rows of Parquet under `dir`; the file's name.
pub(super) fn write_rows(dir: &Path) -> String {
    let s = Session::builder().build().unwrap();
    block_on(async {
        s.sql("SELECT * FROM VALUES (CAST(1 AS BIGINT), 'a'), (CAST(2 AS BIGINT), 'b') AS v(id, name)")
            .await?
            .write()
            .parquet(dir.to_str().unwrap())
            .await
    })
    .unwrap();
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .find(|n| n.ends_with(".parquet"))
        .unwrap()
}

/// Commit 0 over `file`, with `protocol` (a JSON object) and the table `configuration`.
pub(super) fn write_log(dir: &Path, file: &str, protocol: &str, configuration: &str) {
    let size = std::fs::metadata(dir.join(file)).unwrap().len();
    let field = |name: &str, ty: &str| {
        format!(r#"{{"name":"{name}","type":"{ty}","nullable":true,"metadata":{{}}}}"#)
    };
    let schema = format!(
        r#"{{"type":"struct","fields":[{},{}]}}"#,
        field("id", "long"),
        field("name", "string")
    );
    let commit = [
        // First, as in-commit timestamps require.
        r#"{"commitInfo":{"timestamp":1,"inCommitTimestamp":1,"operation":"WRITE"}}"#.to_owned(),
        format!(r#"{{"protocol":{protocol}}}"#),
        format!(
            r#"{{"metaData":{{"id":"m","format":{{"provider":"parquet","options":{{}}}},"schemaString":{},"partitionColumns":[],"configuration":{configuration}}}}}"#,
            serde_json::Value::String(schema)
        ),
        format!(
            r#"{{"add":{{"path":"{file}","partitionValues":{{}},"size":{size},"modificationTime":0,"dataChange":true}}}}"#
        ),
    ]
    .join("\n");
    std::fs::create_dir_all(dir.join("_delta_log")).unwrap();
    std::fs::write(dir.join("_delta_log/00000000000000000000.json"), commit).unwrap();
}

pub(super) const PLAIN: &str = r#"{"minReaderVersion":1,"minWriterVersion":2}"#;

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
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(UnityFactory))
        .setting("krishiv.catalog.lake.type", "unity")
        .setting("krishiv.catalog.lake.uri", server.base.as_str())
        .setting("krishiv.catalog.lake.storage", "allowed-prefixes");
    let runtime = EngineRuntime::builder().catalogs(setup).build().unwrap();
    let session = Session::builder().runtime(runtime).build().unwrap();
    (server, session)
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
