// SPDX-License-Identifier: Apache-2.0
//! Declared Unity tables read through a session: a fake Unity Catalog server names local
//! directories, which hold Parquet files and, for the Delta tables, a hand-written commit 0.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::path::Path;
use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::LocalIo;
use krishiv_plan::analyzer::TableMeta;
use krishiv_plan::{TableFormatIdentity, TableRead, TableStorage, TableVersion};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogFactory, CatalogSetup, ScanInputs, ScopedStores,
};
use krishiv_session::{EngineRuntime, Session};
use krishiv_store::egress::PrivateAddresses;

use super::UnityFactory;
use super::delta_test_tables::{PLAIN, write_log, write_rows};
use super::read_tests::{FEW_THREADS, every_open_ends, pairs, rows};
use super::tests::{FORM, decl, deps, ident, path};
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

/// `lake.db.t` as a query loads it, with the query's inputs over `dir`.
pub(super) fn loaded_in_a_query(
    catalog: &Arc<dyn CallerCatalog>,
    dir: &Path,
    config: Config,
) -> TableMeta {
    loaded_at(catalog, dir, config, TableRead::Current)
        .unwrap()
        .unwrap()
}

fn loaded_at(
    catalog: &Arc<dyn CallerCatalog>,
    dir: &Path,
    config: Config,
    read: TableRead,
) -> Result<Option<TableMeta>, KrishivError> {
    let io = LocalIo::new(dir)?;
    let config = Arc::new(config);
    let stores = ScopedStores::new(Arc::clone(&config), Arc::clone(io.io().scheduler()), "/");
    let inputs = ScanInputs::new(io.io(), io.paths(), config, 1, stores);
    let caller = CatalogCaller::server("lake");
    let table = ident(&["db"], "t");
    let loaded = block_on(catalog.load_declared_with(&caller, &table, read, FORM, Some(inputs)))?;
    Ok(loaded.map(|loaded| loaded.meta))
}

/// The catalog's answer names the log version, the log's `metaData.id` and the table's root, so
/// that a table made again at the same place is another table.
#[test]
fn a_delta_table_names_its_version_and_its_id() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let file = write_rows(&dir);
    write_log(&dir, &file, PLAIN, "{}");
    let (server, _s) = session("DELTA", &url(&dir), &id_name());
    let built = UnityFactory
        .build(
            &decl(
                &[
                    ("krishiv.catalog.lake.type", "unity"),
                    ("krishiv.catalog.lake.uri", server.base.as_str()),
                    ("krishiv.catalog.lake.storage", "allowed-prefixes"),
                ],
                DeclMode::Embedded,
            ),
            &deps(DeclMode::Embedded, PrivateAddresses::Allow),
        )
        .unwrap();
    // Outside a query (`DESCRIBE`) no log is read.
    let caller = CatalogCaller::server("lake");
    let described =
        block_on(built.load_table(&caller, &ident(&["db"], "t"), TableRead::Current, FORM))
            .unwrap()
            .unwrap();
    assert_eq!(described.version(), None);
    let meta = loaded_in_a_query(&built, &dir, Config::new());
    assert_eq!(meta.version(), Some(TableVersion(0)));
    // A plan analysed again asks for the version it pinned; another one is time travel.
    let pinned = loaded_at(
        &built,
        &dir,
        Config::new(),
        TableRead::Pinned(meta.pin.unwrap()),
    )
    .unwrap()
    .unwrap();
    assert_eq!(pinned.pin, meta.pin);
    let e = loaded_at(
        &built,
        &dir,
        Config::new(),
        TableRead::Pinned(TableVersion(1).into()),
    )
    .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    let identity = meta.identity.unwrap();
    assert_eq!(identity.storage, TableStorage::Node);
    let TableFormatIdentity::Delta { metadata_id, root } = &identity.format else {
        panic!("not a Delta identity: {identity:?}");
    };
    assert_eq!(metadata_id, "m");
    let root = root
        .as_plain()
        .expect("a local root is plain")
        .trim_end_matches('/');
    assert!(root.ends_with(dir.to_str().unwrap()), "{root}");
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
