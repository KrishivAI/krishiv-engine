// SPDX-License-Identifier: Apache-2.0
//! The declared `lance` catalog: its settings, a server through a script, and a directory through SQL.
#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::future::Future;
use std::path::Path;
use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::TableRead;
use krishiv_plan::analyzer::{CreateMode, NameForm, NamespaceInfo, TableColumn, TableInfo};
use krishiv_session::catalog_decl::{CatalogDecl, CatalogDeclarations, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogFactory, CatalogSetup,
};
use krishiv_session::{EngineRuntime, Session};
use krishiv_store::egress::PrivateAddresses;
use krishiv_types::DataType;
use serde_json::json;

use super::lance::LanceFactory;
use super::tests::{FORM, deps, ident};
use crate::http_test_server::{Reply, Server, serve};

fn run<T>(work: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(work)
}

fn decl(uri: &str, extra: &[(&str, &str)]) -> CatalogDecl {
    let mut pairs = vec![
        ("krishiv.catalog.lake.type", "lance"),
        ("krishiv.catalog.lake.uri", uri),
    ];
    pairs.extend_from_slice(extra);
    CatalogDeclarations::parse(pairs, DeclMode::Embedded, &[CatalogType::Lance], None)
        .unwrap()
        .catalogs
        .remove(0)
}

fn catalog(server: &Server, extra: &[(&str, &str)]) -> Arc<dyn CallerCatalog> {
    let mut all = vec![("krishiv.catalog.lake.option.write", "true")];
    all.extend_from_slice(extra);
    let deps = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    LanceFactory
        .build(&decl(&server.base, &all), &deps)
        .unwrap()
}

fn class(error: &KrishivError) -> &str {
    error.error_class().name()
}

fn me() -> CatalogCaller {
    CatalogCaller::server("lake")
}

fn no_table() -> Reply {
    Reply::Json(
        404,
        json!({"error": "secret detail", "code": 4}).to_string(),
    )
}

fn a_table() -> Reply {
    Reply::Json(200, json!({"location": "s3://b/t.lance"}).to_string())
}

/// `CREATE TABLE lake.s.t USING <provider> LOCATION 's3://b/t.lance'`.
fn registration(provider: &str) -> TableInfo {
    let mut info = TableInfo::new(ident(&["s"], "t"), Vec::new());
    info.location = Some("s3://b/t.lance".to_owned());
    info.properties
        .insert("provider".to_owned(), provider.to_owned());
    info
}

#[test]
fn settings_that_do_not_fit_are_refused_by_name() {
    const HTTP: &str = "https://lance.example.com";
    let deps = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    for (uri, key, extra) in [
        (
            HTTP,
            "warehouse",
            vec![("krishiv.catalog.lake.warehouse", "w")],
        ),
        (
            "/data",
            "warehouse",
            vec![("krishiv.catalog.lake.warehouse", "w")],
        ),
        (
            HTTP,
            "storage",
            vec![("krishiv.catalog.lake.storage", "vended")],
        ),
        (
            "/data",
            "auth",
            vec![
                ("krishiv.catalog.lake.auth", "token"),
                ("krishiv.catalog.lake.token", "env:LANCE_KEY"),
            ],
        ),
        (
            HTTP,
            "option.apiKey",
            vec![("krishiv.catalog.lake.option.apiKey", "true")],
        ),
    ] {
        let error = LanceFactory
            .validate(&decl(uri, &extra), &deps)
            .unwrap_err();
        assert_eq!(class(&error), "KRISHIV_INVALID_CONFIG_VALUE", "{error}");
        let key = format!("krishiv.catalog.lake.{key}");
        assert!(error.to_string().contains(&key), "{key}: {error}");
    }
    LanceFactory.validate(&decl(HTTP, &[]), &deps).unwrap();
    LanceFactory.validate(&decl("/data", &[]), &deps).unwrap();
}

#[test]
fn a_directory_needs_the_runtimes_stores() {
    let deps = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    let error = LanceFactory.build(&decl("/data", &[]), &deps).unwrap_err();
    assert!(error.to_string().contains("opens no storage"), "{error}");
}

#[test]
fn a_catalog_is_read_only_until_told_otherwise() {
    let server = serve(|_| no_table());
    let deps = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    let lake = LanceFactory.build(&decl(&server.base, &[]), &deps).unwrap();
    assert!(lake.as_write().is_none());
}

#[test]
fn the_api_key_goes_in_its_own_header() {
    use std::io::Write as _;
    // The secret rules want a file only its owner can read, which a temporary file is.
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(b"k-1").unwrap();
    let token = format!("file:{}", file.path().display());
    let server = serve(|_| no_table());
    let lake = catalog(
        &server,
        &[
            ("krishiv.catalog.lake.auth", "token"),
            ("krishiv.catalog.lake.token", token.as_str()),
            ("krishiv.catalog.lake.option.apiKey", "true"),
        ],
    );
    let id = ident(&["s"], "t");
    assert!(!run(lake.refresh(&me(), &id)).unwrap());
    let seen = server.seen();
    assert_eq!(seen[0].header("x-api-key"), Some("k-1"));
    assert_eq!(seen[0].header("authorization"), None);
}

#[test]
fn a_scan_is_refused_by_name() {
    let server = serve(|_| a_table());
    let lake = catalog(&server, &[]);
    let id = ident(&["s"], "t");
    let error = run(lake.load_table(&me(), &id, TableRead::Current, FORM)).unwrap_err();
    assert_eq!(class(&error), "KRISHIV_CATALOG_TABLE_UNSUPPORTED");
    assert!(error.to_string().contains("no Lance reader"), "{error}");
}

#[test]
fn a_missing_table_is_absent_not_an_error() {
    let server = serve(|_| no_table());
    let lake = catalog(&server, &[]);
    let id = ident(&["s"], "t");
    assert!(
        run(lake.load_table(&me(), &id, TableRead::Current, FORM))
            .unwrap()
            .is_none()
    );
    // A temporary relation is never looked for in a catalog.
    let asked = server.seen().len();
    let form = NameForm {
        temporary_only: true,
        ..FORM
    };
    assert!(
        run(lake.load_table(&me(), &id, TableRead::Current, form))
            .unwrap()
            .is_none()
    );
    assert_eq!(server.seen().len(), asked);
}

#[test]
fn a_location_registers_a_lance_table() {
    let server = serve(|seen| {
        if seen.target.contains("/register") {
            a_table()
        } else {
            no_table()
        }
    });
    let lake = catalog(&server, &[]);
    let write = lake.as_write().unwrap();
    let before = lake.epoch();
    let info = registration("LANCE");
    assert!(run(write.create_table(&me(), info, CreateMode::ErrorIfExists)).unwrap());
    assert!(lake.epoch() > before);
    let seen = server.seen();
    let sent = seen.last().unwrap();
    assert!(sent.target.contains("/register"), "{}", sent.target);
    assert!(sent.body.contains("s3://b/t.lance"), "{}", sent.body);
    assert!(!sent.body.contains("provider"), "{}", sent.body);
}

#[test]
fn what_cannot_be_registered_reaches_no_write_call() {
    let server = serve(|_| no_table());
    let lake = catalog(&server, &[]);
    let write = lake.as_write().unwrap();
    let mut no_location = registration("lance");
    no_location.location = None;
    let mut columns = registration("lance");
    columns.columns = vec![TableColumn::new("id", DataType::Integer, false)];
    for info in [registration("parquet"), no_location, columns] {
        let error = run(write.create_table(&me(), info, CreateMode::ErrorIfExists)).unwrap_err();
        assert_eq!(class(&error), "KRISHIV_UNSUPPORTED_FEATURE", "{error}");
    }
    assert!(
        server
            .seen()
            .iter()
            .all(|s| !s.target.contains("/register"))
    );
}

#[test]
fn an_existing_table_is_kept() {
    let server = serve(|_| a_table());
    let lake = catalog(&server, &[]);
    let write = lake.as_write().unwrap();
    let again = |mode| run(write.create_table(&me(), registration("lance"), mode));
    assert!(!again(CreateMode::IgnoreIfExists).unwrap());
    let error = again(CreateMode::ErrorIfExists).unwrap_err();
    assert_eq!(class(&error), "TABLE_OR_VIEW_ALREADY_EXISTS");
}

#[test]
fn purge_drops_and_a_plain_drop_deregisters() {
    let server = serve(|_| Reply::Json(200, "{}".to_owned()));
    let lake = catalog(&server, &[]);
    let write = lake.as_write().unwrap();
    let id = ident(&["s"], "t");
    assert!(run(write.drop_table(&me(), &id, false)).unwrap());
    assert!(run(write.drop_table(&me(), &id, true)).unwrap());
    let seen = server.seen();
    assert!(seen[0].target.contains("/deregister"), "{}", seen[0].target);
    assert!(seen[1].target.contains("/drop"), "{}", seen[1].target);

    let server = serve(|_| no_table());
    let lake = catalog(&server, &[]);
    let write = lake.as_write().unwrap();
    assert!(!run(write.drop_table(&me(), &id, false)).unwrap());
}

#[test]
fn a_schema_location_is_refused() {
    let server = serve(|_| Reply::Json(200, "{}".to_owned()));
    let lake = catalog(&server, &[]);
    let mut info = NamespaceInfo::default();
    info.location = Some("s3://b/s".to_owned());
    let write = lake.as_write().unwrap();
    let error = run(write.create_namespace(&me(), &["s".to_owned()], info)).unwrap_err();
    assert_eq!(class(&error), "KRISHIV_UNSUPPORTED_FEATURE");
    assert!(server.seen().is_empty());
}

/// A session whose catalog `lake` is the directory `root`.
fn session(root: &Path) -> Session {
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(LanceFactory))
        .setting("krishiv.catalog.lake.type", "lance")
        .setting("krishiv.catalog.lake.uri", root.to_str().unwrap())
        .setting("krishiv.catalog.lake.option.write", "true");
    let runtime = EngineRuntime::builder().catalogs(setup).build().unwrap();
    Session::builder().runtime(runtime).build().unwrap()
}

fn rows(s: &Session, sql: &str) -> Result<usize, KrishivError> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })?;
    Ok(batches.iter().map(arrow_array::RecordBatch::num_rows).sum())
}

fn written(root: &Path, name: &str) {
    let versions = root.join(format!("{name}.lance/_versions"));
    std::fs::create_dir_all(&versions).unwrap();
    std::fs::write(versions.join("1.manifest"), "x").unwrap();
}

#[test]
fn sql_sees_a_directory_as_the_default_namespace() {
    let temp = tempfile::tempdir().unwrap();
    written(temp.path(), "a");
    written(temp.path(), "b");
    let s = session(temp.path());
    assert_eq!(rows(&s, "SHOW SCHEMAS IN lake").unwrap(), 1);
    assert_eq!(rows(&s, "SHOW TABLES IN lake.default").unwrap(), 2);
    assert!(rows(&s, "SHOW TABLES IN lake.other").is_err());
    let error = rows(&s, "SELECT * FROM lake.default.a").unwrap_err();
    assert!(error.to_string().contains("no Lance reader"), "{error}");
    let error = rows(&s, "SELECT * FROM lake.default.missing").unwrap_err();
    assert_eq!(class(&error), "TABLE_OR_VIEW_NOT_FOUND");
    rows(&s, "CREATE SCHEMA IF NOT EXISTS lake.default").unwrap();
    let error = rows(&s, "CREATE SCHEMA lake.other").unwrap_err();
    assert_eq!(class(&error), "KRISHIV_UNSUPPORTED_FEATURE");
}

#[test]
fn sql_drop_keeps_the_files_and_purge_deletes_them() {
    let temp = tempfile::tempdir().unwrap();
    written(temp.path(), "a");
    written(temp.path(), "b");
    let s = session(temp.path());
    rows(&s, "DROP TABLE lake.default.a").unwrap();
    assert!(temp.path().join("a.lance/_versions/1.manifest").exists());
    rows(&s, "DROP TABLE lake.default.b PURGE").unwrap();
    assert!(!temp.path().join("b.lance/_versions/1.manifest").exists());
    assert_eq!(rows(&s, "SHOW TABLES IN lake.default").unwrap(), 0);
    let error = rows(&s, "DROP TABLE lake.default.b").unwrap_err();
    assert_eq!(class(&error), "TABLE_OR_VIEW_NOT_FOUND");
    rows(&s, "DROP TABLE IF EXISTS lake.default.b").unwrap();
}
