// SPDX-License-Identifier: Apache-2.0
//! The dynamic sink's catalog calls over real loopback HTTP: names looked up without the cache,
//! views told apart, and for each answer to a creation whether it may have taken effect.

use std::time::Duration;

use krishiv_common::config::Config;
use krishiv_common::error::ErrorClass;
use krishiv_connectors_iceberg::testing::{LocalIo, write_table};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::ScopedStores;
use krishiv_store::egress::PrivateAddresses;
use serde_json::json;

use super::super::EmbeddedLocations;
use super::*;
use crate::declared::tests::{decl, deps, path};
use crate::declared::vended::VendedCache;
use crate::declared::{IcebergRestFactory, writes};
use crate::iceberg_rest::RestClient;
use crate::iceberg_rest::test_server::{Reply, Seen, Server, serve};

const TABLE: &str = "/v1/namespaces/db/tables/t";
const VIEWS: &str = r#"{"defaults": {}, "overrides": {}, "endpoints": [
    "GET /v1/{prefix}/namespaces/{namespace}/views/{view}"]}"#;
const PLAIN: &str = r#"{"defaults": {}, "overrides": {}}"#;

fn refusal(status: u16, kind: &str) -> Reply {
    let body = json!({"error": {"message": "no", "type": kind, "code": status}});
    Reply::Json(status, body.to_string())
}

/// The declared catalog at `base`, its loads cached for an hour.
fn catalog(base: &str, write: &str) -> RestCatalog {
    let d = decl(
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", base),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.lake.option.write", write),
        ],
        DeclMode::Embedded,
    );
    let deps = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    let config = IcebergRestFactory::config(&d, &deps, true).unwrap();
    let client = RestClient::new(
        d.name.clone(),
        config,
        Arc::new(EmbeddedLocations::default()),
    )
    .unwrap();
    RestCatalog::new(
        &d,
        false,
        Arc::new(client),
        Duration::from_secs(3600),
        (
            writes(&d).unwrap(),
            krishiv_connectors_iceberg::CompactionOwner::Engine,
        ),
        VendedCache::global(),
    )
}

fn sink(catalog: RestCatalog, io: &LocalIo) -> Result<RestSinkTables, KrishivError> {
    let config = Arc::new(Config::new());
    let stores = ScopedStores::new(Arc::clone(&config), Arc::clone(io.io().scheduler()), "/");
    let inputs = ScanInputs::new(io.io(), io.paths(), config, 1, stores);
    RestSinkTables::new(catalog, CatalogCaller::server("lake"), inputs)
}

fn sent(server: &Server, method: &str, at: &str) -> Vec<Seen> {
    server
        .seen()
        .into_iter()
        .filter(|s| s.method == method && path(s) == at)
        .collect()
}

fn db() -> Vec<String> {
    vec!["db".to_owned()]
}

#[test]
fn a_table_is_read_from_the_catalog_at_every_open() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let io = LocalIo::new(dir.path()).unwrap();
    let body = json!({
        "metadata-location": table.metadata_location,
        "metadata": table.metadata,
        "config": {},
    })
    .to_string();
    let server = serve(move |r| match path(r) {
        "/v1/config" => Reply::Json(200, VIEWS.into()),
        TABLE => Reply::Json(200, body.clone()),
        "/v1/namespaces/db/views/v" => Reply::Json(200, "{}".into()),
        p if p.contains("/views/") => refusal(404, "NoSuchViewException"),
        _ => refusal(404, "NoSuchTableException"),
    });
    let tables = sink(catalog(&server.base, "true"), &io).unwrap();
    io.handle().block_on(async {
        for _ in 0..2 {
            let opened = tables.open(&db(), "t").await.unwrap();
            assert!(matches!(opened, NamedTable::Table(_)), "{opened:?}");
        }
        let view = tables.open(&db(), "v").await.unwrap();
        assert!(matches!(view, NamedTable::View), "{view:?}");
        let none = tables.open(&db(), "no").await.unwrap();
        assert!(matches!(none, NamedTable::Missing), "{none:?}");
    });
    assert_eq!(sent(&server, "GET", TABLE).len(), 2);
}

#[test]
fn a_catalog_without_the_view_endpoint_is_not_asked_for_views() {
    let dir = tempfile::tempdir().unwrap();
    let io = LocalIo::new(dir.path()).unwrap();
    let server = serve(|r| match path(r) {
        "/v1/config" => Reply::Json(200, PLAIN.into()),
        _ => refusal(404, "NoSuchTableException"),
    });
    let tables = sink(catalog(&server.base, "true"), &io).unwrap();
    let found = io.handle().block_on(tables.open(&db(), "v")).unwrap();
    assert!(matches!(found, NamedTable::Missing), "{found:?}");
    assert!(server.seen().iter().all(|s| !s.target.contains("/views/")));
}

/// What a creation answered with `reply` came to, for a table and for a namespace, and the
/// requests sent.
fn create(reply: fn() -> Reply) -> ([Result<CreateOutcome, KrishivError>; 2], Server) {
    let dir = tempfile::tempdir().unwrap();
    let io = LocalIo::new(dir.path()).unwrap();
    let server = serve(move |r| match path(r) {
        "/v1/config" => Reply::Json(200, PLAIN.into()),
        _ => reply(),
    });
    let tables = sink(catalog(&server.base, "true"), &io).unwrap();
    let out = io.handle().block_on(async {
        let request = json!({"name": "t", "stage-create": false});
        [
            tables.create_table(&db(), "t", &request).await,
            tables.create_namespace(&db()).await,
        ]
    });
    (out, server)
}

#[test]
fn a_refused_creation_says_why() {
    let (out, _) = create(|| refusal(409, "AlreadyExistsException"));
    assert!(out.iter().all(|o| matches!(o, Ok(CreateOutcome::Exists))));
    let (out, _) = create(|| refusal(404, "NoSuchNamespaceException"));
    assert!(out.iter().all(|o| matches!(o, Ok(CreateOutcome::Missing))));
    let (out, _) = create(|| refusal(403, "ForbiddenException"));
    assert!(out.iter().all(Result::is_err), "{out:?}");
}

/// One request each: a creation that may have taken effect is looked up, never sent again.
#[test]
fn a_creation_that_may_have_taken_effect_is_unknown() {
    let replies: [fn() -> Reply; 2] = [
        || Reply::Raw(Vec::new()),
        || refusal(503, "ServiceUnavailableException"),
    ];
    for reply in replies {
        let (out, server) = create(reply);
        assert!(
            out.iter()
                .all(|o| matches!(o, Ok(CreateOutcome::Unknown(_)))),
            "{out:?}"
        );
        assert_eq!(sent(&server, "POST", "/v1/namespaces/db/tables").len(), 1);
        assert_eq!(sent(&server, "POST", "/v1/namespaces").len(), 1);
    }
}

#[test]
fn a_created_namespace_is_done() {
    let (out, server) = create(|| Reply::Json(200, r#"{"namespace": ["db"]}"#.into()));
    assert!(matches!(out[1], Ok(CreateOutcome::Done)), "{out:?}");
    // The answer to the table creation is no table: whether there is one is looked up.
    assert!(matches!(out[0], Ok(CreateOutcome::Unknown(_))), "{out:?}");
    let body: Value =
        serde_json::from_str(&sent(&server, "POST", "/v1/namespaces")[0].body).unwrap();
    assert_eq!(body, json!({"namespace": ["db"], "properties": {}}));
}

#[test]
fn a_created_table_is_done() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let io = LocalIo::new(dir.path()).unwrap();
    let body = json!({
        "metadata-location": table.metadata_location,
        "metadata": table.metadata,
        "config": {},
    })
    .to_string();
    let server = serve(move |r| match path(r) {
        "/v1/config" => Reply::Json(200, PLAIN.into()),
        _ => Reply::Json(200, body.clone()),
    });
    let tables = sink(catalog(&server.base, "true"), &io).unwrap();
    let request = json!({"name": "t", "stage-create": false});
    let out = io
        .handle()
        .block_on(tables.create_table(&db(), "t", &request))
        .unwrap();
    assert!(matches!(out, CreateOutcome::Done), "{out:?}");
    let posts = sent(&server, "POST", "/v1/namespaces/db/tables");
    assert_eq!(posts.len(), 1);
    assert_eq!(
        serde_json::from_str::<Value>(&posts[0].body).unwrap(),
        request
    );
}

#[test]
fn nothing_was_created_when_the_catalog_cannot_be_reached() {
    let dir = tempfile::tempdir().unwrap();
    let io = LocalIo::new(dir.path()).unwrap();
    // A port that was free a moment ago.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .unwrap()
        .port();
    let tables = sink(catalog(&format!("http://127.0.0.1:{port}"), "true"), &io).unwrap();
    io.handle().block_on(async {
        assert!(tables.create_table(&db(), "t", &json!({})).await.is_err());
        assert!(tables.create_namespace(&db()).await.is_err());
    });
}

#[test]
fn a_read_only_catalog_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let io = LocalIo::new(dir.path()).unwrap();
    let e = sink(catalog("http://127.0.0.1:1", "false"), &io).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    assert!(e.to_string().contains("option.write = true"), "{e}");
}
