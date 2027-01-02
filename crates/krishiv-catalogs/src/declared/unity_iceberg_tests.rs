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
use super::read_tests::{FEW_THREADS, every_open_ends, pairs, rows};
use super::table::EmbeddedLocations;
use super::tests::{FORM, deps, ident, oidc_caller, path};
use super::vended::VendedCache;
use crate::auth::tokens::RestAuth;
use crate::http_test_server::{Reply, Seen, Server, serve};
use crate::location::LocationPolicy;
use crate::unity::UnityConfig;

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
    session_on(server, "8")
}

/// A session with `threads` `krishiv.io.blockingThreads`.
fn session_on(server: &Server, threads: &str) -> Session {
    let mut setup = CatalogSetup::new(DeclMode::Embedded).factory(Arc::new(UnityFactory));
    for (k, v) in pairs_of(server, &[PREFIXES]) {
        setup = setup.setting(k, v);
    }
    let runtime = EngineRuntime::builder()
        .catalogs(setup)
        .config("krishiv.io.blockingThreads", threads)
        .build()
        .unwrap();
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
fn opens_end_on_few_blocking_threads() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = server("EXTERNAL", Some(body(&table)));
    for (threads, at_once) in FEW_THREADS {
        every_open_ends(
            session_on(&server, threads),
            QUERY,
            at_once,
            pairs(&[(1, "a"), (2, "b"), (3, "c")]),
        );
    }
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
    let meta = block_on(catalog.load_table(
        &caller,
        &ident(&["db"], "t"),
        krishiv_plan::TableRead::Current,
        FORM,
    ))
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
    let at = block_on(catalog.load_declared(
        &caller,
        &t,
        krishiv_plan::TableRead::Pinned(first.into()),
        FORM,
    ))
    .unwrap()
    .unwrap();
    assert_eq!(at.meta.pin, Some(first.into()));
    assert_eq!(at.meta.ident.name, "t");
    assert!(at.table.is_some());
    assert_eq!(sent(&server, LOAD).len(), 1);

    let epoch = catalog.epoch();
    assert!(block_on(catalog.refresh(&caller, &t)).unwrap());
    assert!(catalog.epoch() > epoch);
    assert_eq!(sent(&server, LOAD).len(), 2, "a refresh drops the entry");
}

/// Review 03bbf05f0 F2: one `refresh` drops the Unity vended answers (the cache counts the drop) and the Iceberg
/// metadata entry (the next load asks the endpoint again), and moves the epoch.
#[test]
fn one_refresh_drops_the_vended_answers_and_the_iceberg_entry() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = server("EXTERNAL", Some(body(&table)));
    let cache = Arc::new(VendedCache::default());
    let catalog = UnityFactory::build_with(
        &decl(&server, &[PREFIXES]),
        &deps(DeclMode::Embedded, PrivateAddresses::Allow),
        Arc::clone(&cache),
    )
    .unwrap();
    let caller = CatalogCaller::server("lake");
    let t = ident(&["db"], "t");
    assert!(
        block_on(catalog.load_table(&caller, &t, krishiv_plan::TableRead::Current, FORM))
            .unwrap()
            .is_some()
    );
    assert_eq!(sent(&server, LOAD).len(), 1);
    let (drops, epoch) = (cache.drops(), catalog.epoch());
    assert!(block_on(catalog.refresh(&caller, &t)).unwrap());
    assert!(cache.drops() > drops, "the vended answers were dropped");
    assert!(catalog.epoch() > epoch);
    assert_eq!(
        sent(&server, LOAD).len(),
        2,
        "the metadata was loaded again"
    );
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
    let load = |ns: &[&str], name| {
        block_on(catalog.load_table(
            &caller,
            &ident(ns, name),
            krishiv_plan::TableRead::Current,
            FORM,
        ))
    };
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
    let e = block_on(catalog.load_table(
        &caller,
        &ident(&["db"], "t"),
        krishiv_plan::TableRead::Current,
        FORM,
    ))
    .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation,
        "{e}"
    );
    assert!(sent(&server, CONFIG).is_empty());
}

/// UC and an IdP at `/idp/token`: both token routes answer a token (`t1`, `t2`, ...), UC's tables and Iceberg routes
/// answer as `server("EXTERNAL", ...)` does, with no table body (the load ends at the Iceberg endpoint's 404).
fn server_with_tokens() -> Server {
    let issued = std::sync::atomic::AtomicUsize::new(0);
    serve(move |r| match path(r) {
        "/token" | "/idp/token" | "/api/1.0/unity-control/auth/tokens" => {
            let n = issued.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            Reply::Json(
                200,
                format!(
                    r#"{{"access_token": "t{n}", "token_type": "Bearer", "expires_in": 3600}}"#
                ),
            )
        }
        UC_TABLE => Reply::Json(200, uc_table("EXTERNAL")),
        CONFIG => Reply::Json(
            200,
            r#"{"defaults": {}, "overrides": {"prefix": "catalogs/lake"}}"#.into(),
        ),
        _ => Reply::Json(
            404,
            r#"{"error": {"message": "no", "type": "NoSuchTableException", "code": 404}}"#.into(),
        ),
    })
}

#[test]
fn a_client_credentials_grant_asks_for_unitys_scope() {
    let server = server_with_tokens();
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
    // The load goes on to the Iceberg endpoint (its answer is a 404, so no table): one grant per client.
    assert!(
        block_on(catalog.load_table(
            &caller,
            &ident(&["db"], "t"),
            krishiv_plan::TableRead::Current,
            FORM
        ))
        .unwrap()
        .is_none()
    );
    assert!(
        !sent(&server, CONFIG).is_empty(),
        "the Iceberg side was reached"
    );
    let grants = sent(&server, "/token");
    assert!(grants.len() >= 2, "{grants:?}");
    assert!(
        grants.iter().all(|g| g.body.contains("scope=all-apis")),
        "{grants:?}"
    );
}

/// The exchange bodies the Iceberg client sends to `at`, for a declaration `unity` builds (`built` goes through the
/// declaration parser, which asks a declared exchange for its `tokenEndpoint`; the server's own route is reached by
/// `UnityConfig` alone).
fn exchange_bodies(server: &Server, unity: &UnityConfig, at: &str) -> Vec<String> {
    let policy: Arc<dyn LocationPolicy + Send + Sync> = Arc::new(EmbeddedLocations::default());
    let catalog = super::unity_iceberg::catalog(
        &decl(server, &[PREFIXES]),
        unity,
        policy,
        Arc::new(VendedCache::default()),
    )
    .unwrap();
    let caller = oidc_caller("alice", "alice-jwt");
    assert!(
        block_on(catalog.load_table(
            &caller,
            &ident(&["db"], "t"),
            krishiv_plan::TableRead::Current,
            FORM
        ))
        .unwrap()
        .is_none()
    );
    assert!(
        !sent(server, CONFIG).is_empty(),
        "the Iceberg side was reached"
    );
    sent(server, at).into_iter().map(|s| s.body).collect()
}

fn delegated_unity(server: &Server, endpoint: Option<&str>) -> UnityConfig {
    let mut unity = UnityConfig::new(&server.base, "lake").unwrap();
    unity.allow_http = true;
    unity.auth = RestAuth::Delegated {
        forward: false,
        audience: "uc".to_owned(),
        token_endpoint: endpoint.map(|p| url::Url::parse(&format!("{}{p}", server.base)).unwrap()),
        scope: None,
        actor: None,
        limits: crate::auth::delegated::DelegationLimits {
            max_exchanges_per_minute: 100,
            max_distinct_exchanges_per_minute: 100,
        },
    };
    unity
}

/// Design §2 v3 (review 03bbf05f0 F1): the server's own exchange takes Unity Catalog's form, for the Iceberg
/// endpoint as for every other call of the catalog.
#[test]
fn an_iceberg_calls_exchange_at_the_servers_own_route_takes_unitys_form() {
    let server = server_with_tokens();
    let unity = delegated_unity(&server, None);
    let bodies = exchange_bodies(&server, &unity, "/api/1.0/unity-control/auth/tokens");
    assert!(!bodies.is_empty());
    for b in &bodies {
        assert!(b.contains("subject_token=alice-jwt"), "{b}");
        assert!(
            b.contains(
                "subject_token_type=urn%3Aietf%3Aparams%3Aoauth%3Atoken-type%3Aaccess_token"
            ),
            "{b}"
        );
        assert!(!b.contains("audience="), "{b}");
    }
}

/// A declared `tokenEndpoint` is an IdP: RFC 8693's form (a `jwt` subject, the `audience`), also from the Iceberg
/// client.
#[test]
fn an_iceberg_calls_exchange_at_a_declared_endpoint_takes_rfc8693_form() {
    let server = server_with_tokens();
    let unity = delegated_unity(&server, Some("/idp/token"));
    let bodies = exchange_bodies(&server, &unity, "/idp/token");
    assert!(!bodies.is_empty());
    for b in &bodies {
        assert!(b.contains("subject_token=alice-jwt"), "{b}");
        assert!(
            b.contains("subject_token_type=urn%3Aietf%3Aparams%3Aoauth%3Atoken-type%3Ajwt"),
            "{b}"
        );
        assert!(b.contains("audience=uc"), "{b}");
    }
}

/// Review fd96f71c9 F1: the delegated half of the same fix. An exchange at a declared `tokenEndpoint` with a query
/// builds the Iceberg client (`RestConfig::validate`), keeps the query on the wire and still sends the exchange grant
/// in the form body.
#[test]
fn a_delegated_exchange_endpoint_query_survives_the_build_and_the_exchange_request() {
    let server = server_with_tokens();
    let unity = delegated_unity(&server, Some("/idp/token?tenant=analytics"));
    let policy: Arc<dyn LocationPolicy + Send + Sync> = Arc::new(EmbeddedLocations::default());
    let catalog = super::unity_iceberg::catalog(
        &decl(&server, &[PREFIXES]),
        &unity,
        policy,
        Arc::new(VendedCache::default()),
    )
    .unwrap();
    let caller = oidc_caller("alice", "alice-jwt");
    assert!(
        block_on(catalog.load_table(
            &caller,
            &ident(&["db"], "t"),
            krishiv_plan::TableRead::Current,
            FORM
        ))
        .unwrap()
        .is_none()
    );
    let exchanges = sent(&server, "/idp/token");
    assert!(!exchanges.is_empty(), "the IdP was asked");
    for e in &exchanges {
        assert_eq!(e.target, "/idp/token?tenant=analytics", "query kept");
        assert!(
            e.body
                .contains("grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Atoken-exchange"),
            "{e:?}"
        );
        assert!(e.body.contains("subject_token=alice-jwt"), "{e:?}");
    }
}

/// Review f92eda963 F1: a token endpoint that carries a query passes the declaration, builds the Iceberg side too and
/// the token request arrives at the path with its query kept and the grant in the form body; a base `uri` with a query
/// is refused by the factory's validation.
#[test]
fn a_token_endpoint_query_survives_validation_the_build_and_the_token_request() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let load = body(&table);
    let server = serve(move |r| match path(r) {
        "/idp/token" => Reply::Json(
            200,
            r#"{"access_token": "tok-q", "token_type": "Bearer", "expires_in": 3600}"#.into(),
        ),
        UC_TABLE => Reply::Json(200, uc_table("EXTERNAL")),
        CONFIG => Reply::Json(
            200,
            r#"{"defaults": {}, "overrides": {"prefix": "catalogs/lake"}}"#.into(),
        ),
        LOAD => Reply::Json(200, load.clone()),
        _ => Reply::Json(
            404,
            r#"{"error_code": "NOT_FOUND", "message": "no"}"#.into(),
        ),
    });
    // `env:PATH` stands in for a secret: set in every environment the tests run in.
    let endpoint = format!("{}/idp/token?tenant=analytics", server.base);
    let extra = [
        ("krishiv.catalog.lake.auth", "client-credentials"),
        ("krishiv.catalog.lake.clientId", "krishiv"),
        ("krishiv.catalog.lake.clientSecret", "env:PATH"),
        ("krishiv.catalog.lake.tokenEndpoint", endpoint.as_str()),
        ("krishiv.catalog.lake.allowInsecure", "true"),
        PREFIXES,
    ];
    let d = decl(&server, &extra);
    let dependencies = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    UnityFactory.validate(&d, &dependencies).unwrap();
    let catalog = UnityFactory.build(&d, &dependencies).unwrap();
    let caller = CatalogCaller::server("lake");
    assert!(
        block_on(catalog.load_table(
            &caller,
            &ident(&["db"], "t"),
            krishiv_plan::TableRead::Current,
            FORM
        ))
        .unwrap()
        .is_some()
    );
    let tokens = sent(&server, "/idp/token");
    assert!(!tokens.is_empty(), "the IdP was asked");
    for t in &tokens {
        assert_eq!(t.target, "/idp/token?tenant=analytics", "query kept");
        assert!(t.body.contains("grant_type=client_credentials"), "{t:?}");
    }
    for at in [UC_TABLE, CONFIG, LOAD] {
        assert_eq!(
            sent(&server, at)[0].header("authorization"),
            Some("Bearer tok-q"),
            "{at}"
        );
    }

    let with_query = format!("{}/?x=1", server.base);
    let mut d = CatalogDeclarations::parse(
        [
            ("krishiv.catalog.lake.type", "unity"),
            ("krishiv.catalog.lake.uri", with_query.as_str()),
        ],
        DeclMode::Embedded,
        &[CatalogType::Unity],
        None,
    )
    .unwrap();
    let e = UnityFactory
        .validate(&d.catalogs.remove(0), &dependencies)
        .unwrap_err();
    assert!(e.to_string().contains("query"), "{e}");
}

/// Unity's Iceberg tables keep the refusal of `DESCRIBE`, before the catalog is asked for one.
#[test]
fn an_iceberg_table_is_not_described() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = server("EXTERNAL", Some(body(&table)));
    let s = session(&server);
    for sql in [
        "DESCRIBE TABLE EXTENDED lake.db.t",
        "SHOW CREATE TABLE lake.db.t",
        "SHOW TBLPROPERTIES lake.db.t",
    ] {
        let e = run(&s, sql).expect_err(sql);
        assert_ne!(e.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND", "{e}");
    }
    assert!(sent(&server, LOAD).is_empty());
}
