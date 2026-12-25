// SPDX-License-Identifier: Apache-2.0
//! DDL on a declared Unity catalog (design `0.4-unity-uc8-ddl.md`, UC-8): with `option.write = true` the catalog has
//! a write half that creates and drops schemas and `EXTERNAL` tables through UC's REST API, once per call; without it
//! there is none. Managed tables, partitions, properties and other formats are refused by name before any request,
//! a location goes through the location policy first, and the epoch moves only for a change that happened.
//! (The server's error codes are the recorded v0.7.0 ones; unverified against a live server until step G.)

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{CreateMode, NamespaceInfo, TableColumn, TableInfo};
use krishiv_session::catalog_decl::{CatalogDeclarations, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{CallerCatalog, CatalogCaller, CatalogFactory};
use krishiv_store::egress::PrivateAddresses;
use krishiv_types::DataType;

use super::UnityFactory;
use super::tests::{deps, ident};
use super::vended::{VendedCache, VendedClock};
use crate::http_test_server::{Reply, Seen, Server, serve};

const API: &str = "/api/2.1/unity-catalog";

/// A UC server: `lake.db` exists with one table `ext` (EXTERNAL) and one `man` (MANAGED); `POST /tables` of `dup`
/// answers 409 `TABLE_ALREADY_EXISTS`; `POST /schemas` of `dup` the same for a schema; `lake.mixed` holds an EXTERNAL
/// and a MANAGED table; `lake.vol` holds an EXTERNAL table and refuses its own delete (it has a volume); everything else
/// is accepted.
fn uc() -> Server {
    serve(|r| {
        let target = r.target.split('?').next().unwrap_or_default().to_owned();
        let target = target.strip_prefix(API).unwrap_or(&target).to_owned();
        match (r.method.as_str(), target.as_str()) {
            ("GET", "/tables/lake.db.ext") => Reply::Json(
                200,
                r#"{"name":"ext","table_type":"EXTERNAL","data_source_format":"DELTA","storage_location":"s3://b/ext","columns":[]}"#.into(),
            ),
            ("GET", "/tables/lake.db.man") => Reply::Json(
                200,
                r#"{"name":"man","table_type":"MANAGED","data_source_format":"DELTA","storage_location":"s3://b/man","columns":[]}"#.into(),
            ),
            ("GET", "/tables") if r.target.contains("schema_name=db") => {
                Reply::Json(200, r#"{"tables":[{"name":"ext"}]}"#.into())
            }
            ("GET", "/tables") if r.target.contains("schema_name=mixed") => Reply::Json(
                200,
                r#"{"tables":[{"name":"ext"},{"name":"man"}]}"#.into(),
            ),
            ("GET", "/tables") if r.target.contains("schema_name=vol") => {
                Reply::Json(200, r#"{"tables":[{"name":"ext"}]}"#.into())
            }
            ("GET", "/tables") => Reply::Json(200, r#"{"tables":[]}"#.into()),
            ("GET", "/tables/lake.mixed.ext" | "/tables/lake.vol.ext") => Reply::Json(
                200,
                r#"{"name":"ext","table_type":"EXTERNAL","data_source_format":"DELTA","storage_location":"s3://b/e","columns":[]}"#.into(),
            ),
            ("GET", "/tables/lake.mixed.man") => Reply::Json(
                200,
                r#"{"name":"man","table_type":"MANAGED","data_source_format":"DELTA","storage_location":"s3://b/m","columns":[]}"#.into(),
            ),
            ("DELETE", "/schemas/lake.vol") => Reply::Json(
                400,
                r#"{"error_code":"FAILED_PRECONDITION","message":"has a volume"}"#.into(),
            ),
            ("GET", _) => Reply::Json(
                404,
                r#"{"error_code":"TABLE_NOT_FOUND","message":"no"}"#.into(),
            ),
            ("POST", "/tables") if r.body.contains("\"dup\"") => Reply::Json(
                409,
                r#"{"error_code":"TABLE_ALREADY_EXISTS","message":"secret detail"}"#.into(),
            ),
            ("POST", "/schemas") if r.body.contains("\"dup\"") => Reply::Json(
                409,
                r#"{"error_code":"SCHEMA_ALREADY_EXISTS","message":"secret detail"}"#.into(),
            ),
            _ => Reply::Json(200, "{}".into()),
        }
    })
}

fn built(server: &Server, write: bool) -> Arc<dyn CallerCatalog> {
    let flag = write.to_string();
    let settings = [
        ("krishiv.catalog.lake.type", "unity"),
        ("krishiv.catalog.lake.uri", server.base.as_str()),
        ("krishiv.catalog.lake.storage", "allowed-prefixes"),
        ("krishiv.catalog.lake.option.write", flag.as_str()),
    ];
    let d = CatalogDeclarations::parse(
        settings.iter().copied(),
        DeclMode::Embedded,
        &[CatalogType::Unity],
        None,
    )
    .unwrap()
    .catalogs
    .remove(0);
    let deps = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    UnityFactory.validate(&d, &deps).unwrap();
    UnityFactory::build_with(
        &d,
        &deps,
        Arc::new(VendedCache::with_clock(Arc::new(VendedClock::default()))),
    )
    .unwrap()
}

fn run<T>(f: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

fn caller() -> CatalogCaller {
    CatalogCaller::server("lake")
}

fn info(schema: &str, name: &str, location: Option<&str>) -> TableInfo {
    let mut i = TableInfo::new(
        ident(&[schema], name),
        vec![
            TableColumn::new("id", DataType::Integer, false),
            TableColumn::new("v", DataType::String, true),
        ],
    );
    i.location = location.map(str::to_owned);
    i.properties.insert("provider".into(), "delta".into());
    i
}

fn writes(server: &Server) -> Vec<Seen> {
    server
        .seen()
        .into_iter()
        .filter(|s| s.method != "GET")
        .collect()
}

fn text(e: &KrishivError) -> String {
    e.to_string()
}

/// Without `option.write` there is no write half; with it there is.
#[test]
fn the_write_half_is_there_only_with_option_write() {
    let server = uc();
    assert!(built(&server, false).as_write().is_none());
    assert!(built(&server, true).as_write().is_some());
}

/// `CREATE SCHEMA` posts the name and comment once and moves the epoch; an existing schema is
/// `SCHEMA_ALREADY_EXISTS` with no server text, and the epoch stays.
#[test]
fn create_schema_sends_once_and_moves_the_epoch_only_on_success() {
    let server = uc();
    let c = built(&server, true);
    let w = c.as_write().unwrap();
    let before = c.epoch();
    let mut with_comment = NamespaceInfo::default();
    with_comment.comment = Some("s".into());
    run(w.create_namespace(&caller(), &["Sales".to_owned()], with_comment)).unwrap();
    let seen = writes(&server);
    assert_eq!(seen.len(), 1);
    assert!(seen[0].target.ends_with("/schemas"), "{}", seen[0].target);
    assert!(seen[0].body.contains("\"sales\"") && seen[0].body.contains("\"comment\""));
    let after = c.epoch();
    assert_ne!(before, after);
    let e = run(w.create_namespace(&caller(), &["dup".to_owned()], NamespaceInfo::default()))
        .unwrap_err();
    assert!(text(&e).contains("SCHEMA_ALREADY_EXISTS"), "{}", text(&e));
    assert!(!text(&e).contains("secret detail"));
    assert_eq!(c.epoch(), after);
}

/// A DDL future dropped while its request runs on the blocking pool may still complete there: the epoch moves.
#[test]
fn a_cancelled_create_schema_moves_the_epoch() {
    use futures::FutureExt as _;
    // The server answers only once released: an answer that came in time would finish the future on its first poll.
    let (release, held) = std::sync::mpsc::channel::<()>();
    let server = serve(move |_| {
        let _ = held.recv();
        Reply::Json(200, "{}".into())
    });
    let c = built(&server, true);
    let w = c.as_write().unwrap();
    let before = c.epoch();
    run(async {
        let who = caller();
        let late = ["Late".to_owned()];
        let mut f = w.create_namespace(&who, &late, NamespaceInfo::default());
        // One poll starts the request and leaves the future pending; then the caller gives up.
        assert!((&mut f).now_or_never().is_none());
        drop(f);
        // Before the runtime drops: that waits for the request on the blocking pool.
        release.send(()).unwrap();
    });
    assert_ne!(c.epoch(), before);
}

/// A location or properties on a schema are refused before any request.
#[test]
fn create_schema_refuses_what_uc_cannot_hold() {
    let server = uc();
    let c = built(&server, true);
    let w = c.as_write().unwrap();
    let mut i = NamespaceInfo::default();
    i.location = Some("s3://b/x".into());
    let e = run(w.create_namespace(&caller(), &["s".to_owned()], i)).unwrap_err();
    assert!(text(&e).contains("UNSUPPORTED_FEATURE"), "{}", text(&e));
    let e = run(w.create_namespace(
        &caller(),
        &["a".to_owned(), "b".to_owned()],
        NamespaceInfo::default(),
    ))
    .unwrap_err();
    assert!(text(&e).contains("UNSUPPORTED_FEATURE"), "{}", text(&e));
    assert!(writes(&server).is_empty());
}

/// Without CASCADE a schema with tables is `SCHEMA_NOT_EMPTY` and nothing is deleted; with it the EXTERNAL tables are
/// dropped one by one and the schema is deleted without `force`.
#[test]
fn drop_schema_needs_cascade_for_a_schema_with_tables() {
    let server = uc();
    let c = built(&server, true);
    let w = c.as_write().unwrap();
    let e = run(w.drop_namespace(&caller(), &["db".to_owned()], false)).unwrap_err();
    assert!(text(&e).contains("SCHEMA_NOT_EMPTY"), "{}", text(&e));
    assert!(writes(&server).is_empty());
    run(w.drop_namespace(&caller(), &["db".to_owned()], true)).unwrap();
    let seen = writes(&server);
    assert!(seen.iter().all(|s| s.method == "DELETE"));
    let targets: Vec<&str> = seen.iter().map(|s| s.target.as_str()).collect();
    assert_eq!(
        targets,
        [
            format!("{API}/tables/lake.db.ext"),
            format!("{API}/schemas/lake.db"),
        ]
    );
    // An empty schema drops without CASCADE.
    run(w.drop_namespace(&caller(), &["empty".to_owned()], false)).unwrap();
    assert_eq!(writes(&server).len(), 3);
}

/// CASCADE over a schema holding a MANAGED table is refused before any delete, the EXTERNAL table's included.
#[test]
fn drop_schema_cascade_refuses_a_schema_with_a_managed_table() {
    let server = uc();
    let c = built(&server, true);
    let w = c.as_write().unwrap();
    let before = c.epoch();
    let e = run(w.drop_namespace(&caller(), &["mixed".to_owned()], true)).unwrap_err();
    assert!(text(&e).contains("UNSUPPORTED_FEATURE"), "{}", text(&e));
    assert!(text(&e).contains("man"), "{}", text(&e));
    assert!(writes(&server).is_empty());
    assert_eq!(c.epoch(), before);
}

/// The schema delete is never forced: what CASCADE does not list (volumes, functions) is the server's to refuse. The
/// tables dropped before that refusal are gone, so the epoch moves.
#[test]
fn drop_schema_cascade_that_stops_at_the_schema_moves_the_epoch() {
    let server = uc();
    let c = built(&server, true);
    let w = c.as_write().unwrap();
    let before = c.epoch();
    run(w.drop_namespace(&caller(), &["vol".to_owned()], true)).unwrap_err();
    let seen = writes(&server);
    assert_eq!(seen.len(), 2);
    assert!(seen.iter().all(|s| !s.target.contains("force")));
    assert_ne!(c.epoch(), before);
}

/// `CREATE TABLE .. LOCATION` posts an EXTERNAL table in the chosen format with typed columns; a duplicate is
/// `TABLE_OR_VIEW_ALREADY_EXISTS` (or `false` under IF NOT EXISTS) and moves nothing.
#[test]
fn create_table_posts_an_external_table() {
    let server = uc();
    let c = built(&server, true);
    let w = c.as_write().unwrap();
    let before = c.epoch();
    assert!(
        run(w.create_table(
            &caller(),
            info("db", "T1", Some("s3://b/t1")),
            CreateMode::ErrorIfExists
        ))
        .unwrap()
    );
    let seen = writes(&server);
    let body: serde_json::Value = serde_json::from_str(&seen[0].body).unwrap();
    assert_eq!(body["table_type"], "EXTERNAL");
    assert_eq!(body["data_source_format"], "DELTA");
    assert_eq!(body["name"], "t1");
    assert_eq!(body["storage_location"], "s3://b/t1");
    assert_eq!(body["columns"][0]["type_text"], "int");
    assert_eq!(body["columns"][0]["nullable"], false);
    assert_eq!(body["columns"][1]["type_text"], "string");
    let after = c.epoch();
    assert_ne!(before, after);

    let e = run(w.create_table(
        &caller(),
        info("db", "dup", Some("s3://b/d")),
        CreateMode::ErrorIfExists,
    ))
    .unwrap_err();
    assert!(
        text(&e).contains("TABLE_OR_VIEW_ALREADY_EXISTS"),
        "{}",
        text(&e)
    );
    assert!(!text(&e).contains("secret detail"));
    assert!(
        !run(w.create_table(
            &caller(),
            info("db", "dup", Some("s3://b/d")),
            CreateMode::IgnoreIfExists
        ))
        .unwrap()
    );
    assert_eq!(c.epoch(), after);
}

/// What is not written yet is refused by name before any request: a managed table, partitions, other properties,
/// another format, and a location the policy refuses (a catalog fault that names no location).
#[test]
fn create_table_refuses_before_any_request() {
    let server = uc();
    let c = built(&server, true);
    let w = c.as_write().unwrap();
    let create = |i: TableInfo| run(w.create_table(&caller(), i, CreateMode::ErrorIfExists));

    let e = create(info("db", "m", None)).unwrap_err();
    assert!(text(&e).contains("MANAGED"), "{}", text(&e));

    let mut partitioned = info("db", "p", Some("s3://b/p"));
    partitioned.partition_columns = vec!["id".into()];
    assert!(text(&create(partitioned).unwrap_err()).contains("partitioned"));

    let mut props = info("db", "q", Some("s3://b/q"));
    props.properties.insert("k".into(), "v".into());
    assert!(text(&create(props).unwrap_err()).contains("properties"));

    let mut orc = info("db", "o", Some("s3://b/o"));
    orc.properties = BTreeMap::from([("provider".to_owned(), "orc".to_owned())]);
    assert!(text(&create(orc).unwrap_err()).contains("format"));

    let e = create(info("db", "f", Some("s3://user:hunter2@b/x"))).unwrap_err();
    assert!(text(&e).contains("LOCATION_REFUSED"), "{}", text(&e));
    assert!(!text(&e).contains("hunter2"));

    assert!(writes(&server).is_empty());
}

/// `DROP TABLE` deletes an EXTERNAL table, answers `false` for a missing one, and refuses a MANAGED one (a drop of it
/// deletes data) without deleting.
#[test]
fn drop_table_deletes_only_external_tables() {
    let server = uc();
    let c = built(&server, true);
    let w = c.as_write().unwrap();
    let before = c.epoch();
    assert!(run(w.drop_table(&caller(), &ident(&["db"], "ext"), false)).unwrap());
    let seen = writes(&server);
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].method, "DELETE");
    assert!(
        seen[0].target.ends_with("/tables/lake.db.ext"),
        "{}",
        seen[0].target
    );
    let after = c.epoch();
    assert_ne!(before, after);

    let e = run(w.drop_table(&caller(), &ident(&["db"], "man"), true)).unwrap_err();
    assert!(text(&e).contains("not EXTERNAL"), "{}", text(&e));
    assert!(!run(w.drop_table(&caller(), &ident(&["db"], "gone"), false)).unwrap());
    assert_eq!(writes(&server).len(), 1);
    assert_eq!(c.epoch(), after);
}

/// SQL DDL through a session reaches the declared catalog's write half: each statement is one request.
#[test]
fn sql_ddl_through_a_session_creates_and_drops_on_the_server() {
    use futures::executor::block_on;
    use krishiv_session::catalog_registry::CatalogSetup;
    use krishiv_session::{EngineRuntime, Session};

    let server = uc();
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(UnityFactory))
        .setting("krishiv.catalog.lake.type", "unity")
        .setting("krishiv.catalog.lake.uri", server.base.as_str())
        .setting("krishiv.catalog.lake.storage", "allowed-prefixes")
        .setting("krishiv.catalog.lake.option.write", "true");
    let runtime = EngineRuntime::builder().catalogs(setup).build().unwrap();
    let s = Session::builder().runtime(runtime).build().unwrap();
    let run = |sql: &str| block_on(async { s.sql(sql).await?.collect().await });

    run("CREATE SCHEMA lake.fresh").unwrap();
    run("CREATE TABLE lake.fresh.t (id BIGINT, name STRING) USING parquet LOCATION 's3://b/fresh/t'")
        .unwrap();
    run("DROP TABLE lake.db.ext").unwrap();
    // A managed table is refused by name and nothing is deleted.
    assert!(run("DROP TABLE lake.db.man").is_err());

    let seen = server.seen();
    let posts: Vec<_> = seen.iter().filter(|r| r.method == "POST").collect();
    assert_eq!(posts.len(), 2, "{seen:?}");
    assert!(posts[0].target.ends_with("/schemas"));
    assert!(posts[1].target.ends_with("/tables"));
    let deletes: Vec<_> = seen.iter().filter(|r| r.method == "DELETE").collect();
    assert_eq!(deletes.len(), 1, "{seen:?}");
    assert!(deletes[0].target.ends_with("/tables/lake.db.ext"));
}

/// A clause the declared path cannot carry is refused before any request, never dropped silently.
#[test]
fn create_table_clauses_a_declared_catalog_cannot_carry_are_refused_and_send_nothing() {
    use futures::executor::block_on;
    use krishiv_session::catalog_registry::CatalogSetup;
    use krishiv_session::{EngineRuntime, Session};

    let server = uc();
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(UnityFactory))
        .setting("krishiv.catalog.lake.type", "unity")
        .setting("krishiv.catalog.lake.uri", server.base.as_str())
        .setting("krishiv.catalog.lake.storage", "allowed-prefixes")
        .setting("krishiv.catalog.lake.option.write", "true");
    let runtime = EngineRuntime::builder().catalogs(setup).build().unwrap();
    let s = Session::builder().runtime(runtime).build().unwrap();
    for sql in [
        "CREATE TABLE lake.db.t (id BIGINT DEFAULT 7) USING delta LOCATION 's3://b/t'",
        "CREATE TABLE lake.db.t (id BIGINT COMMENT 'c') USING delta LOCATION 's3://b/t'",
        "CREATE TABLE lake.db.t (id BIGINT) USING delta CLUSTERED BY (id) INTO 4 BUCKETS LOCATION 's3://b/t'",
        "CREATE TABLE lake.db.t (id BIGINT) USING delta OPTIONS (k 'v') LOCATION 's3://b/t'",
    ] {
        let e = block_on(async { s.sql(sql).await }).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_UNSUPPORTED_FEATURE",
            "{sql}: {e}"
        );
    }
    assert!(server.seen().is_empty(), "{:?}", server.seen());
}
