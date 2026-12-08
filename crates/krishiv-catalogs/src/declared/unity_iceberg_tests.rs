// SPDX-License-Identifier: Apache-2.0
//! A declared `unity` catalog's Iceberg tables (UC-4): a fake server answers both the Unity Catalog REST API and its
//! Iceberg REST endpoint, with the Iceberg table the connector's test helper wrote into a local directory.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::{WrittenTable, write_table};
use krishiv_plan::TableVersion;
use krishiv_session::catalog_decl::{CatalogDecl, CatalogDeclarations, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogFactory, CatalogSetup,
};
use krishiv_session::{EngineRuntime, Session};
use krishiv_store::egress::PrivateAddresses;

use super::UnityFactory;
use super::read_tests::{pairs, rows};
use super::tests::{FORM, deps, ident, path};
use crate::http_test_server::{Reply, Seen, Server, serve};

const UC_TABLE: &str = "/api/2.1/unity-catalog/tables/lake.db.t";
const CONFIG: &str = "/api/2.1/unity-catalog/iceberg/v1/config";
const LOAD: &str = "/api/2.1/unity-catalog/iceberg/v1/catalogs/lake/namespaces/db/tables/t";
const QUERY: &str = "SELECT id, name FROM lake.db.t";

fn uc_table(table_type: &str) -> String {
    format!(
        r#"{{"name": "t", "catalog_name": "lake", "schema_name": "db", "table_type": "{table_type}",
            "data_source_format": "ICEBERG", "storage_location": "s3://bucket/t", "columns": []}}"#
    )
}

/// UC says `db.t` is a `table_type` Iceberg table; its Iceberg endpoint answers as v0.7.0 does: `/v1/config` takes the
/// catalog as `warehouse` and gives the `catalogs/<name>` prefix. `load` is `None` for a table with no metadata.
fn server(table_type: &'static str, load: Option<String>) -> Server {
    serve(move |r| match path(r) {
        UC_TABLE => Reply::Json(200, uc_table(table_type)),
        CONFIG => Reply::Json(
            200,
            r#"{"defaults": {}, "overrides": {"prefix": "catalogs/lake"}}"#.into(),
        ),
        LOAD => match &load {
            Some(body) => Reply::Json(200, body.clone()),
            None => Reply::Json(
                404,
                r#"{"error": {"message": "no", "type": "NoSuchTableException", "code": 404}}"#
                    .into(),
            ),
        },
        _ => Reply::Json(
            404,
            r#"{"error_code": "TABLE_NOT_FOUND", "message": "no"}"#.into(),
        ),
    })
}

fn body(table: &WrittenTable) -> String {
    format!(
        r#"{{"metadata-location": {}, "metadata": {}, "config": {{}}}}"#,
        serde_json::Value::String(table.metadata_location.clone()),
        table.metadata
    )
}

fn pairs_of<'a>(server: &'a Server, extra: &[(&'a str, &'a str)]) -> Vec<(&'a str, &'a str)> {
    let mut all = vec![
        ("krishiv.catalog.lake.type", "unity"),
        ("krishiv.catalog.lake.uri", server.base.as_str()),
    ];
    all.extend_from_slice(extra);
    all
}

const PREFIXES: (&str, &str) = ("krishiv.catalog.lake.storage", "allowed-prefixes");

fn session(server: &Server) -> Session {
    let mut setup = CatalogSetup::new(DeclMode::Embedded).factory(Arc::new(UnityFactory));
    for (k, v) in pairs_of(server, &[PREFIXES]) {
        setup = setup.setting(k, v);
    }
    let runtime = EngineRuntime::builder().catalogs(setup).build().unwrap();
    Session::builder().runtime(runtime).build().unwrap()
}

fn decl(server: &Server, extra: &[(&str, &str)]) -> CatalogDecl {
    let mut d = CatalogDeclarations::parse(
        pairs_of(server, extra),
        DeclMode::Embedded,
        &[CatalogType::Unity],
        None,
    )
    .unwrap();
    d.catalogs.remove(0)
}

fn built(server: &Server, extra: &[(&str, &str)]) -> Arc<dyn CallerCatalog> {
    UnityFactory
        .build(
            &decl(server, extra),
            &deps(DeclMode::Embedded, PrivateAddresses::Allow),
        )
        .unwrap()
}

fn sent(server: &Server, at: &str) -> Vec<Seen> {
    server
        .seen()
        .into_iter()
        .filter(|s| path(s) == at)
        .collect()
}

fn run(s: &Session, sql: &str) -> Result<Vec<arrow_array::RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

#[test]
fn an_iceberg_table_is_read_through_the_iceberg_rest_endpoint() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = server("EXTERNAL", Some(body(&table)));
    let s = session(&server);
    assert_eq!(rows(&s, QUERY), pairs(&[(1, "a"), (2, "b"), (3, "c")]));
    assert!(
        !sent(&server, UC_TABLE).is_empty(),
        "UC says what the table is"
    );
    let config = sent(&server, CONFIG);
    assert!(config[0].target.contains("warehouse=lake"), "{config:?}");
    assert_eq!(sent(&server, LOAD).len(), 1);
    // The metadata is kept as an `iceberg-rest` catalog keeps it; UC is still asked each time.
    let asked = sent(&server, UC_TABLE).len();
    assert_eq!(rows(&s, QUERY).len(), 3);
    assert!(sent(&server, UC_TABLE).len() > asked);
    assert_eq!(sent(&server, LOAD).len(), 1);
    // Nothing is written through this catalog.
    assert!(sent(&server, LOAD).iter().all(|r| r.method == "GET"));
}

#[test]
fn the_token_and_the_vended_header_go_to_both_apis() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = server("MANAGED", Some(body(&table)));
    // `PATH` stands in for a token: set in every environment the tests run in, and read as any secret reference.
    let catalog = built(
        &server,
        &[
            ("krishiv.catalog.lake.auth", "token"),
            ("krishiv.catalog.lake.token", "env:PATH"),
            ("krishiv.catalog.lake.storage", "vended"),
        ],
    );
    let caller = CatalogCaller::server("lake");
    let meta = block_on(catalog.load_table(&caller, &ident(&["db"], "t"), None, FORM))
        .unwrap()
        .unwrap();
    assert_eq!(meta.columns.len(), 2, "the columns are Iceberg's, not UC's");
    let token = format!("Bearer {}", std::env::var("PATH").unwrap());
    for at in [UC_TABLE, CONFIG, LOAD] {
        let requests = sent(&server, at);
        assert_eq!(
            requests[0].header("authorization"),
            Some(token.as_str()),
            "{at}"
        );
    }
    assert_eq!(
        sent(&server, LOAD)[0].header("x-iceberg-access-delegation"),
        Some("vended-credentials")
    );
}

#[test]
fn time_travel_loads_an_older_snapshot_and_refresh_reloads() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = server("EXTERNAL", Some(body(&table)));
    let catalog = built(&server, &[PREFIXES]);
    let caller = CatalogCaller::server("lake");
    // Any letter case: UC is asked folded, and so is the Iceberg endpoint.
    let t = ident(&["DB"], "T");
    let first = TableVersion(table.snapshots[0]);
    let at = block_on(catalog.load_declared(&caller, &t, Some(first), FORM))
        .unwrap()
        .unwrap();
    assert_eq!(at.meta.version, Some(first));
    assert_eq!(at.meta.ident.name, "t");
    assert!(at.table.is_some());
    assert_eq!(sent(&server, LOAD).len(), 1);

    let epoch = catalog.epoch();
    assert!(block_on(catalog.refresh(&caller, &t)).unwrap());
    assert!(catalog.epoch() > epoch);
    assert_eq!(sent(&server, LOAD).len(), 2, "a refresh drops the entry");
}

#[test]
fn a_table_the_iceberg_endpoint_does_not_serve_is_not_found() {
    let server = server("EXTERNAL", None);
    let e = run(&session(&server), QUERY).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound, "{e}");
}

#[test]
fn a_metadata_table_of_an_iceberg_table_is_refused_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = server("EXTERNAL", Some(body(&table)));
    let catalog = built(&server, &[PREFIXES]);
    let caller = CatalogCaller::server("lake");
    let load =
        |ns: &[&str], name| block_on(catalog.load_table(&caller, &ident(ns, name), None, FORM));
    let e = load(&["db", "t"], "Files").unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogTableUnsupported,
        "{e}"
    );
    assert!(e.to_string().contains("metadata table"), "{e}");
    // Any other longer name, and a metadata name under no table, are no table at all.
    assert!(load(&["db", "t"], "other").unwrap().is_none());
    assert!(load(&["db", "absent"], "files").unwrap().is_none());
}

#[test]
fn an_iceberg_view_is_refused_before_the_iceberg_endpoint() {
    let server = server("VIEW", None);
    let catalog = built(&server, &[PREFIXES]);
    let caller = CatalogCaller::server("lake");
    let e = block_on(catalog.load_table(&caller, &ident(&["db"], "t"), None, FORM)).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation,
        "{e}"
    );
    assert!(sent(&server, CONFIG).is_empty());
}

#[test]
fn a_client_credentials_grant_asks_for_unitys_scope() {
    let server = server("EXTERNAL", None);
    let token_endpoint = format!("{}/token", server.base);
    let catalog = built(
        &server,
        &[
            PREFIXES,
            ("krishiv.catalog.lake.auth", "client-credentials"),
            ("krishiv.catalog.lake.clientId", "krishiv"),
            ("krishiv.catalog.lake.clientSecret", "env:PATH"),
            (
                "krishiv.catalog.lake.tokenEndpoint",
                token_endpoint.as_str(),
            ),
            ("krishiv.catalog.lake.allowInsecure", "true"),
        ],
    );
    let caller = CatalogCaller::server("lake");
    // The scripted server gives no token, so the load fails: what each side asked for is the test.
    block_on(catalog.load_table(&caller, &ident(&["db"], "t"), None, FORM)).unwrap_err();
    let grants = sent(&server, "/token");
    assert!(!grants.is_empty());
    assert!(
        grants.iter().all(|g| g.body.contains("scope=all-apis")),
        "{grants:?}"
    );
}
