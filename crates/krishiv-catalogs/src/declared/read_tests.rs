// SPDX-License-Identifier: Apache-2.0
//! Declared Iceberg REST tables read through a session (design P3-T067 PR-58b): a fake REST
//! catalog serves the `loadTable` of a small Iceberg table the connector's test helper wrote into a
//! local directory, and the session reads it through `krishiv-connectors-iceberg`.

use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::{WrittenTable, write_table};
use krishiv_plan::TableVersion;
use krishiv_plan::analyzer::TableIdent;
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::{CallerCatalog, CatalogCaller, CatalogSetup};
use krishiv_session::{EngineRuntime, Session};
use krishiv_store::egress::PrivateAddresses;

use krishiv_session::catalog_registry::CatalogFactory;

use super::IcebergRestFactory;
use super::tests::{FORM, decl, deps, ident, path};
use crate::iceberg_rest::test_server::{Reply, Server, serve};

const NO_TABLE: &str =
    r#"{"error": {"message": "no", "type": "NoSuchTableException", "code": 404}}"#;

/// The `loadTable` body of `table` with `config` (a JSON object) and `extra` members.
fn body(table: &WrittenTable, config: &str, extra: &str) -> String {
    format!(
        r#"{{"metadata-location": {}, "metadata": {}, "config": {config}{extra}}}"#,
        serde_json::Value::String(table.metadata_location.clone()),
        table.metadata
    )
}

/// A catalog with `db.t` answering `load` (and `db` in its listings).
fn catalog(load: String) -> Server {
    serve(move |r| match path(r) {
        "/v1/config" => Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into()),
        "/v1/namespaces" => Reply::Json(200, r#"{"namespaces": [["db"]]}"#.into()),
        "/v1/namespaces/db/tables" => Reply::Json(
            200,
            r#"{"identifiers": [{"namespace": ["db"], "name": "t"}]}"#.into(),
        ),
        "/v1/namespaces/db/tables/t" => Reply::Json(200, load.clone()),
        "/v1/namespaces/nope/tables" => Reply::Json(
            404,
            r#"{"error": {"message": "no", "type": "NoSuchNamespaceException", "code": 404}}"#
                .into(),
        ),
        _ => Reply::Json(404, NO_TABLE.into()),
    })
}

fn loads(server: &Server) -> usize {
    server
        .seen()
        .iter()
        .filter(|s| path(s) == "/v1/namespaces/db/tables/t")
        .count()
}

pub(super) fn session_with(
    mode: DeclMode,
    pairs: &[(&str, &str)],
    config: &[(&str, &str)],
) -> Session {
    session_under(None, mode, pairs, config)
}

/// [`session_with`] under the access policy `policy`.
pub(super) fn session_under(
    policy: Option<Arc<dyn krishiv_session::AccessPolicy>>,
    mode: DeclMode,
    pairs: &[(&str, &str)],
    config: &[(&str, &str)],
) -> Session {
    let mut setup = CatalogSetup::new(mode).factory(Arc::new(IcebergRestFactory));
    for (k, v) in pairs {
        setup = setup.setting(*k, *v);
    }
    let mut builder = EngineRuntime::builder().catalogs(setup);
    for (k, v) in config {
        builder = builder.config(*k, *v);
    }
    let mut session = Session::builder().runtime(builder.build().unwrap());
    if let Some(policy) = policy {
        session = session.access_policy(policy);
    }
    session.build().unwrap()
}

/// An embedded session with `lake` on `server` (and `storage`, when given).
pub(super) fn session(server: &Server, storage: Option<&str>) -> Session {
    let mut pairs = vec![
        ("krishiv.catalog.lake.type", "iceberg-rest"),
        ("krishiv.catalog.lake.uri", server.base.as_str()),
    ];
    pairs.push((
        "krishiv.catalog.lake.storage",
        storage.unwrap_or("allowed-prefixes"),
    ));
    session_with(DeclMode::Embedded, &pairs, &[])
}

pub(super) fn run(s: &Session, sql: &str) -> Result<Vec<arrow_array::RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

/// `(id, name)` rows of `sql`, sorted.
pub(super) fn rows(s: &Session, sql: &str) -> Vec<(i64, String)> {
    let mut out = Vec::new();
    for b in run(s, sql).unwrap() {
        let ids = b.column(0).as_primitive::<Int64Type>();
        let names = b.column(1);
        for i in 0..b.num_rows() {
            let name = names
                .as_string_view_opt()
                .map(|v| v.value(i).to_owned())
                .or_else(|| names.as_string_opt::<i32>().map(|v| v.value(i).to_owned()))
                .unwrap_or_default();
            out.push((ids.value(i), name));
        }
    }
    out.sort();
    out
}

pub(super) fn pairs(v: &[(i64, &str)]) -> Vec<(i64, String)> {
    v.iter().map(|(i, s)| (*i, (*s).to_owned())).collect()
}

/// The thread settings and numbers of simultaneous reads an open must end with: one read on one
/// `krishiv.io.blockingThreads` thread, and more reads than threads.
pub(super) const FEW_THREADS: [(&str, usize); 2] = [("1", 1), ("2", 8)];

/// Reads `sql` once and then `at_once` times together, each with the rows `expected`. An open that
/// holds a blocking thread while it waits for another one never ends when the opens hold them all,
/// so the reads get a time limit and the test fails instead of hanging.
pub(super) fn every_open_ends(
    s: Session,
    sql: &'static str,
    at_once: usize,
    expected: Vec<(i64, String)>,
) {
    let (done, ended) = std::sync::mpsc::channel();
    let reads = std::thread::spawn(move || {
        assert_eq!(rows(&s, sql), expected);
        let start = std::sync::Barrier::new(at_once);
        std::thread::scope(|scope| {
            for _ in 0..at_once {
                scope.spawn(|| {
                    start.wait();
                    assert_eq!(rows(&s, sql), expected);
                });
            }
        });
        let _ = done.send(());
    });
    match ended.recv_timeout(Duration::from_secs(60)) {
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            panic!("{at_once} opens at once did not end within the time limit")
        }
        // Ended, or panicked: the join passes a failed assertion on.
        _ => reads.join().unwrap(),
    }
}

#[test]
fn opens_end_on_few_blocking_threads() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = catalog(body(&table, "{}", ""));
    for (threads, at_once) in FEW_THREADS {
        let s = session_with(
            DeclMode::Embedded,
            &[
                ("krishiv.catalog.lake.type", "iceberg-rest"),
                ("krishiv.catalog.lake.uri", server.base.as_str()),
                ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ],
            &[("krishiv.io.blockingThreads", threads)],
        );
        every_open_ends(
            s,
            "SELECT id, name FROM lake.db.t",
            at_once,
            pairs(&[(1, "a"), (2, "b"), (3, "c")]),
        );
    }
}

#[test]
fn declared_table_reads_rows() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = catalog(body(&table, "{}", ""));
    let s = session(&server, None);
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.t"),
        pairs(&[(1, "a"), (2, "b"), (3, "c")])
    );
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.t WHERE id > 1"),
        pairs(&[(2, "b"), (3, "c")])
    );
    // A projection reads one column.
    let ids = run(&s, "SELECT id FROM lake.db.t WHERE name = 'b'").unwrap();
    assert_eq!(ids[0].column(0).as_primitive::<Int64Type>().value(0), 2);
    // The Iceberg `doc` is the column comment.
    // Time travel by snapshot id (the analyzer has no `VERSION AS OF` lowering yet, so the catalog
    // is asked directly): the first snapshot's version and schema.
    let built = IcebergRestFactory
        .build(
            &decl(
                &[
                    ("krishiv.catalog.lake.type", "iceberg-rest"),
                    ("krishiv.catalog.lake.uri", server.base.as_str()),
                ],
                DeclMode::Embedded,
            ),
            &deps(DeclMode::Embedded, PrivateAddresses::Allow),
        )
        .unwrap();
    let first = TableVersion(table.snapshots[0]);
    let at = block_on(built.load_declared(
        &CatalogCaller::server("lake"),
        &ident(&["db"], "t"),
        Some(first),
        FORM,
    ))
    .unwrap()
    .unwrap();
    assert_eq!(at.meta.version, Some(first));
    assert_eq!(
        at.meta.column_comments.get("name").map(String::as_str),
        Some("the name")
    );
    assert!(at.table.is_some());
    let current = block_on(built.load_table(
        &CatalogCaller::server("lake"),
        &ident(&["db"], "t"),
        None,
        FORM,
    ))
    .unwrap()
    .unwrap();
    assert_eq!(current.version, Some(TableVersion(table.snapshots[1])));
}

#[test]
fn declared_table_read_restrictions_refused_before_data() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    // The data would read fine: only the restriction refuses it.
    let restricted = body(
        &table,
        "{}",
        r#", "read-restrictions": {"required-column-projections": [{"field-id": 2, "type": "mask-alphanum"}]}"#,
    );
    let server = catalog(restricted);
    let built = IcebergRestFactory
        .build(
            &decl(
                &[
                    ("krishiv.catalog.lake.type", "iceberg-rest"),
                    ("krishiv.catalog.lake.uri", server.base.as_str()),
                ],
                DeclMode::Embedded,
            ),
            &deps(DeclMode::Embedded, PrivateAddresses::Allow),
        )
        .unwrap();
    let e = block_on(built.load_declared(
        &CatalogCaller::server("lake"),
        &ident(&["db"], "t"),
        None,
        FORM,
    ))
    .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogTableUnsupported);
    assert!(e.to_string().contains("read restrictions"), "{e}");
    // Through SQL the query fails and no data file is opened: the data directory's files are
    // moved away, so a read would fail with a missing file instead.
    std::fs::rename(dir.path().join("db/t/data"), dir.path().join("moved")).unwrap();
    let s = session(&server, None);
    // Review 58b2 F2: the refusal itself, not a generic catalog failure, for SQL and `spark.table`.
    let e = run(&s, "SELECT id FROM lake.db.t").unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogTableUnsupported,
        "{e}"
    );
    assert!(e.to_string().contains("read restrictions"), "{e}");
    let e = block_on(s.table("lake.db.t").collect()).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogTableUnsupported,
        "{e}"
    );
    assert!(e.to_string().contains("read restrictions"), "{e}");
}

/// Design §4.1 "no fallback": `storage = vended` and an answer with no credential is a catalog fault before any
/// storage request; the server's own (here: local) access is never tried.
#[test]
fn no_ambient_fallback_when_vending_returns_none() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = catalog(body(&table, "{}", ""));
    let s = session(&server, Some("vended"));
    // Metadata is shown; a read is refused at planning.
    block_on(
        block_on(s.sql("SELECT id FROM lake.db.t"))
            .unwrap()
            .schema(),
    )
    .unwrap();
    let e = run(&s, "SELECT id FROM lake.db.t").unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogLocationRefused,
        "{e}"
    );
    assert!(e.to_string().contains("no vended credential"), "{e}");
    // The catalog was asked for vended credentials.
    let seen = server.seen();
    let load = seen
        .iter()
        .find(|r| path(r) == "/v1/namespaces/db/tables/t")
        .unwrap();
    assert_eq!(
        load.header("x-iceberg-access-delegation"),
        Some("vended-credentials")
    );
}

/// Design §4.1: the table's files (here local, the manifest list first) lie outside every prefix the catalog
/// vended credentials for, so the read is refused before any of them is opened.
#[test]
fn a_table_file_outside_the_vended_prefixes_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let creds = r#", "storage-credentials": [{"prefix": "s3://bucket/wh", "config": {"s3.access-key-id": "AKIA-canary", "s3.secret-access-key": "secret-canary"}}]"#;
    let server = catalog(body(&table, "{}", creds));
    let s = session(&server, Some("vended"));
    std::fs::rename(dir.path().join("db/t"), dir.path().join("moved")).unwrap();
    let e = run(&s, "SELECT id FROM lake.db.t").unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogLocationRefused,
        "{e}"
    );
    let text = e.to_string();
    assert!(
        text.contains("outside the vended credential prefixes"),
        "{text}"
    );
    assert!(!text.contains("canary"), "{text}");
}

#[test]
fn declared_table_outside_allowed_prefixes_refused() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    // A server-mode catalog names `s3://b/t`; its manifest list is still the local file, outside
    // every allowed root and prefix, so the read is refused before it is opened.
    let mut metadata = table.metadata.clone();
    metadata["location"] = serde_json::Value::String("s3://b/t".to_owned());
    let mut moved: WrittenTable = table;
    moved.metadata_location = "s3://b/t/metadata/v1.metadata.json".to_owned();
    moved.metadata = metadata;
    let server = catalog(body(&moved, "{}", ""));
    let s = session_with(
        DeclMode::Server,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.allowInsecure", "true"),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
        ],
        &[("krishiv.io.objectStore.allowedPrefixes", "s3://other/x")],
    );
    let e = run(&s, "SELECT id FROM lake.db.t").unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogLocationRefused,
        "{e}"
    );
    assert!(
        !e.to_string().contains(&dir.path().display().to_string()),
        "{e}"
    );
    assert!(e.to_string().contains("`lake`.`db`.`t`"), "{e}");
}

/// `lake` on `server` for a server: read with the server's I/O, `config` as the runtime's.
fn server_session(server: &Server, config: &[(&str, &str)]) -> Session {
    session_with(
        DeclMode::Server,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.allowInsecure", "true"),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
        ],
        config,
    )
}

/// A catalog whose tables lie on a local mount the server shares: a server reads a `file://`
/// table the catalog names when it lies under `krishiv.io.local.allowedRoots`.
#[test]
fn a_server_reads_a_local_table_under_its_allowed_roots() {
    let root = tempfile::tempdir().unwrap();
    let ws = root.path().join("org").join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    let table = write_table(&ws).unwrap();
    let server = catalog(body(&table, "{}", ""));
    let roots = std::fs::canonicalize(&ws).unwrap().display().to_string();
    let s = server_session(
        &server,
        &[("krishiv.io.local.allowedRoots", roots.as_str())],
    );
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.t"),
        pairs(&[(1, "a"), (2, "b"), (3, "c")])
    );
}

/// The same table outside the roots, or with no roots at all, is the catalog's fault.
#[test]
fn a_server_refuses_a_local_table_outside_its_allowed_roots() {
    let dir = tempfile::tempdir().unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = catalog(body(&table, "{}", ""));
    let other = elsewhere.path().display().to_string();
    for (config, rule) in [
        (
            vec![("krishiv.io.local.allowedRoots", other.as_str())],
            "file location outside the allowed roots",
        ),
        (vec![], "file location from a remote catalog"),
    ] {
        let s = server_session(&server, &config);
        let e = run(&s, "SELECT id FROM lake.db.t").unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivCatalogLocationRefused,
            "{e}"
        );
        assert!(e.to_string().contains(rule), "{e}");
        assert!(
            !e.to_string().contains(&dir.path().display().to_string()),
            "{e}"
        );
    }
}

#[test]
fn declared_listing_tables_and_namespaces() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = catalog(body(&table, "{}", ""));
    let built = IcebergRestFactory
        .build(
            &decl(
                &[
                    (
                        "spark.sql.catalog.lake",
                        "org.apache.iceberg.spark.SparkCatalog",
                    ),
                    ("spark.sql.catalog.lake.type", "rest"),
                    ("spark.sql.catalog.lake.uri", server.base.as_str()),
                    ("spark.sql.catalog.lake.token", "static-token"),
                ],
                DeclMode::Embedded,
            ),
            &deps(DeclMode::Embedded, PrivateAddresses::Allow),
        )
        .unwrap();
    let caller = CatalogCaller::server("lake");
    let ns = block_on(built.list_namespaces(&caller, &[])).unwrap();
    assert_eq!(ns, Some(vec![vec!["db".to_owned()]]));
    let tables = block_on(built.list_tables(&caller, &["db".to_owned()])).unwrap();
    assert_eq!(tables, Some(vec!["t".to_owned()]));
    let missing = block_on(built.list_tables(&caller, &["nope".to_owned()])).unwrap();
    assert_eq!(missing, None);
    for r in server.seen() {
        assert_eq!(
            r.header("authorization"),
            Some("Bearer static-token"),
            "{}",
            r.target
        );
    }
}

#[test]
fn declared_metadata_cache_ttl_and_refresh() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = catalog(body(&table, "{}", ""));
    // The catalog level, with a short TTL.
    let d = decl(
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
        ],
        DeclMode::Embedded,
    );
    let config =
        IcebergRestFactory::config(&d, &deps(DeclMode::Embedded, PrivateAddresses::Allow), true)
            .unwrap();
    let client = crate::iceberg_rest::RestClient::new(
        "lake",
        config,
        Arc::new(super::table::EmbeddedLocations::default()),
    )
    .unwrap();
    let ttl = Duration::from_millis(300);
    let built = super::RestCatalog::new(
        &d,
        matches!(
            d.auth,
            krishiv_session::catalog_decl::CatalogAuth::Delegated { .. }
        ),
        Arc::new(client),
        ttl,
        false,
        super::vended::VendedCache::global(),
    );
    let caller = CatalogCaller::server("lake");
    let t: TableIdent = ident(&["db"], "t");
    let load = || {
        block_on(built.load_table(&caller, &t, None, FORM))
            .unwrap()
            .unwrap()
    };
    load();
    load();
    assert_eq!(loads(&server), 1, "the second load is cached");
    std::thread::sleep(ttl + Duration::from_millis(50));
    load();
    assert_eq!(loads(&server), 2, "past the TTL the table is loaded again");
    let epoch = built.epoch();
    assert!(block_on(built.refresh(&caller, &t)).unwrap());
    assert_eq!(built.epoch(), epoch + 1);
    assert_eq!(loads(&server), 3, "a refresh drops the entry");
    assert!(!block_on(built.refresh(&caller, &ident(&["db"], "missing"))).unwrap());

    // Through SQL: queries share the cached answer; `REFRESH TABLE` loads it again.
    let server = catalog(body(&table, "{}", ""));
    let s = session(&server, None);
    let df = block_on(s.sql("SELECT id, name FROM lake.db.t")).unwrap();
    let n: usize = block_on(df.collect())
        .unwrap()
        .iter()
        .map(arrow_array::RecordBatch::num_rows)
        .sum();
    assert_eq!(n, 3);
    run(&s, "SELECT id FROM lake.db.t").unwrap();
    assert_eq!(loads(&server), 1);
    run(&s, "REFRESH TABLE lake.db.t").unwrap();
    assert_eq!(loads(&server), 2);
    // The frame analyzed before the refresh is analyzed again (the catalog's epoch moved).
    block_on(df.collect()).unwrap();
    assert_eq!(
        loads(&server),
        2,
        "served from the entry the refresh loaded"
    );
    // Review 58b2 nit: names reach the catalog as written; another letter case is another name.
    let e = run(&s, "REFRESH TABLE lake.DB.T").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound);
    let e = run(&s, "REFRESH TABLE lake.db.missing").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound);
}

/// Review 766503696 (#930): a `REFRESH TABLE` that lands while a load is in flight (here: any table's, served inside
/// the `loadTable` request) keeps that load out of the table cache, so the next load asks the catalog again; a load
/// with no refresh across it is kept. Fails if `loaded` stops reading `drops` before the request.
#[test]
fn a_load_across_a_refresh_table_is_not_kept() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let load = body(&table, "{}", "");
    let vended = Arc::new(super::vended::VendedCache::default());
    let refreshes = Arc::clone(&vended);
    let mut answered = 0_usize;
    let server = serve(move |r| match path(r) {
        "/v1/config" => Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into()),
        "/v1/namespaces/db/tables/t" => {
            answered += 1;
            if answered == 1 {
                refreshes.drop_table(u64::MAX, &["other".to_owned()], "x");
            }
            Reply::Json(200, load.clone())
        }
        _ => Reply::Json(404, NO_TABLE.into()),
    });
    let d = decl(
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
        ],
        DeclMode::Embedded,
    );
    let config =
        IcebergRestFactory::config(&d, &deps(DeclMode::Embedded, PrivateAddresses::Allow), true)
            .unwrap();
    let client = crate::iceberg_rest::RestClient::new(
        "lake",
        config,
        Arc::new(super::table::EmbeddedLocations::default()),
    )
    .unwrap();
    let built = super::RestCatalog::new(
        &d,
        matches!(
            d.auth,
            krishiv_session::catalog_decl::CatalogAuth::Delegated { .. }
        ),
        Arc::new(client),
        super::table::METADATA_TTL,
        false,
        vended,
    );
    let caller = CatalogCaller::server("lake");
    let t: TableIdent = ident(&["db"], "t");
    let load = || {
        block_on(built.load_table(&caller, &t, None, FORM))
            .unwrap()
            .unwrap()
    };
    load();
    assert_eq!(loads(&server), 1);
    load();
    assert_eq!(
        loads(&server),
        2,
        "the load across the refresh was not kept"
    );
    load();
    assert_eq!(
        loads(&server),
        2,
        "a load with no refresh across it is kept"
    );
}

#[test]
fn table_config_signer_and_refresh_urls_never_followed() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    // Every URL the table config names is this catalog's own host, so a request to one would be
    // seen; a table token would replace the catalog's.
    let probe = serve(|_| Reply::Json(500, "{}".into()));
    let config = format!(
        r#"{{"token": "table-token",
            "urn:ietf:params:oauth:token-type:access_token": "table-token",
            "gcs.oauth2.refresh-credentials-endpoint": "{0}/refresh",
            "gcs.oauth2.refresh-credentials-enabled": "true",
            "adls.refresh-credentials-endpoint": "{0}/refresh",
            "signer.uri": "{0}/signer", "signer.endpoint": "v1/sign",
            "s3.access-key-id": "AKIA", "s3.secret-access-key": "secret"}}"#,
        probe.base
    );
    let server = catalog(body(&table, &config, ""));
    let s = session_with(
        DeclMode::Embedded,
        &[
            (
                "spark.sql.catalog.lake",
                "org.apache.iceberg.spark.SparkCatalog",
            ),
            ("spark.sql.catalog.lake.type", "rest"),
            ("spark.sql.catalog.lake.uri", server.base.as_str()),
            ("spark.sql.catalog.lake.token", "catalog-token"),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
        ],
        &[],
    );
    assert_eq!(rows(&s, "SELECT id, name FROM lake.db.t").len(), 3);
    run(&s, "REFRESH TABLE lake.db.t").unwrap();
    assert_eq!(rows(&s, "SELECT id, name FROM lake.db.t").len(), 3);
    assert!(probe.seen().is_empty(), "{:?}", probe.seen());
    for r in server.seen() {
        assert_eq!(r.header("authorization"), Some("Bearer catalog-token"));
    }

    // A table that asks for remote signing is refused when read.
    for config in [
        r#"{"s3.remote-signing-enabled": "true"}"#.to_owned(),
        format!(r#"{{"signer.uri": "{}/signer"}}"#, probe.base),
    ] {
        let server = catalog(body(&table, &config, ""));
        let s = session(&server, None);
        let e = run(&s, "SELECT id FROM lake.db.t").unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{e}"
        );
        assert!(e.to_string().contains("remote signing"), "{e}");
    }
    assert!(probe.seen().is_empty());
}

/// Review 58b2 F4 (§4.1): `lake.db.t.files` and the other Iceberg metadata tables of a declared
/// table are refused, never loaded as the table `files` of namespace `db.t`; a metadata table name
/// under a prefix that is no table is an ordinary (here absent) name.
#[test]
fn declared_metadata_tables_refused() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = catalog(body(&table, "{}", ""));
    let s = session(&server, None);
    for name in ["files", "SNAPSHOTS", "all_manifests", "position_deletes"] {
        let e = run(&s, &format!("SELECT * FROM lake.db.t.{name}")).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivCatalogTableUnsupported,
            "{e}"
        );
        assert!(e.to_string().contains("Iceberg metadata table"), "{e}");
        assert!(
            e.to_string().contains("catalog `lake` serves `db`.`t`"),
            "{e}"
        );
    }
    let e = run(&s, "SELECT * FROM lake.db.nope.files").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound, "{e}");
    // A refused name never reached the catalog as a table of namespace `db.t`.
    let asked: Vec<String> = server
        .seen()
        .iter()
        .map(|r| path(r).to_owned())
        .filter(|p| p.contains("/tables/"))
        .collect();
    assert!(
        !asked
            .iter()
            .any(|p| p.starts_with("/v1/namespaces/db%1Ft/")),
        "{asked:?}"
    );
    assert!(
        asked
            .iter()
            .any(|p| p == "/v1/namespaces/db%1Fnope/tables/files"),
        "{asked:?}"
    );
}

/// Review 58b2 F5 (§3.3): no streaming read of a declared table exists yet. A streaming SQL source
/// over one is refused before the catalog is asked (never an internal error, never a batch read):
/// when the first streaming catalog read lands, this test fails and the delegated-catalog rules
/// must be applied to it. The Connect `readStream.table` leg is in krishiv-connect-server
/// `tests/delegated_catalog.rs`.
#[test]
fn declared_streaming_on_delegated_refused() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = catalog(body(&table, "{}", ""));
    let s = session(&server, None);
    for (sql, class) in [
        (
            "SELECT * FROM STREAM(lake.db.t)",
            "UNRESOLVABLE_TABLE_VALUED_FUNCTION",
        ),
        (
            "CREATE STREAMING TABLE st AS SELECT * FROM STREAM(lake.db.t)",
            "UNSUPPORTED_FEATURE.CREATE_PIPELINE_DATASET_QUERY_EXECUTION",
        ),
    ] {
        let e = run(&s, sql).unwrap_err();
        assert_eq!(e.error_class().name(), class, "{sql}: {e}");
    }
    assert_eq!(loads(&server), 0, "no streaming source loaded the table");
}

/// The embedded rules take only absolute, unescaped `file:` paths on top of the remote ones, and
/// let the `file` scheme through while the remote list still decides every other scheme.
#[test]
fn embedded_locations_take_plain_absolute_file_paths_only() {
    use crate::location::{LocationPolicy, LocationRule};
    let policy = super::table::EmbeddedLocations::default();
    assert_eq!(policy.check("file:///data/t/metadata/v1.json"), Ok(()));
    assert_eq!(policy.check("FILE:/data/t"), Ok(()));
    assert_eq!(policy.check("s3://bucket/t"), Ok(()));
    assert_eq!(
        policy.check("file:///data\\t"),
        Err(LocationRule::Malformed)
    );
    assert_eq!(
        policy.check("file:///data/\u{7}t"),
        Err(LocationRule::Malformed)
    );
    assert_eq!(policy.check("file:data/t"), Err(LocationRule::NoScheme));
    assert_eq!(policy.check("file://data/t"), Err(LocationRule::NoScheme));
    for escape in [
        "file:///data/../etc",
        "file:///data/%2E%2E/etc",
        "file:///a%2fb",
        "file:///a%5Cb",
    ] {
        assert_eq!(
            policy.check(escape),
            Err(LocationRule::PathEscape),
            "{escape}"
        );
    }
    assert_eq!(policy.check_scheme("file"), Ok(()));
    assert_eq!(policy.check_scheme("FILE"), Ok(()));
    assert_eq!(policy.check_scheme("s3"), Ok(()));
    assert_eq!(
        policy.check_scheme("ftp"),
        Err(LocationRule::SchemeNotAllowed)
    );
}

/// A read option that would choose another snapshot of a declared Iceberg table (Spark's
/// `versionAsOf` / `timestampAsOf`, Iceberg's `snapshot-id`, `branch`, ...) is refused, in any
/// case, rather than ignored: the current snapshot is all a declared table reads yet, and
/// reading it instead returns the wrong rows (snapshot 1 holds 2 rows, the current one 3).
#[test]
fn snapshot_choosing_read_options_are_refused_not_ignored() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = catalog(body(&table, "{}", ""));
    let s = session(&server, None);
    let first = table.snapshots[0];
    let travel = |opt: &str, value: &str| {
        let q = format!("SELECT id, name FROM lake.db.t WITH ('{opt}' = '{value}')");
        let e = run(&s, &q).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::UnsupportedFeatureTimeTravel,
            "{q}: {e}"
        );
        assert!(e.to_string().contains("`lake`.`db`.`t`"), "{q}: {e}");
    };
    travel("versionAsOf", &first.to_string());
    travel("VERSIONASOF", &first.to_string());
    travel("timestampAsOf", "1970-01-02 00:00:00");
    for opt in [
        "snapshot-id",
        "Snapshot-Id",
        "as-of-timestamp",
        "branch",
        "tag",
        "start-snapshot-id",
        "end-snapshot-id",
        "start-timestamp",
        "end-timestamp",
        "scan-task-set-id",
    ] {
        let q = format!("SELECT id, name FROM lake.db.t WITH ('{opt}' = '{first}')");
        let e = run(&s, &q).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{q}: {e}"
        );
        assert!(e.to_string().contains(opt), "{q}: {e}");
    }
    // Other options still read the current snapshot.
    assert_eq!(
        rows(
            &s,
            "SELECT id, name FROM lake.db.t WITH ('split-size' = '1048576')"
        ),
        pairs(&[(1, "a"), (2, "b"), (3, "c")])
    );
}

/// `spark.read.option(..).table(name)` refuses the same options: the reader dropped them and
/// read the current snapshot (SC-13).
#[test]
fn reader_options_reach_a_declared_table_read_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = catalog(body(&table, "{}", ""));
    let s = session(&server, None);
    let first = table.snapshots[0].to_string();
    for (opt, class) in [
        ("versionAsOf", ErrorClass::UnsupportedFeatureTimeTravel),
        ("timestampAsOf", ErrorClass::UnsupportedFeatureTimeTravel),
        ("snapshot-id", ErrorClass::KrishivUnsupportedFeature),
        ("Snapshot-Id", ErrorClass::KrishivUnsupportedFeature),
        ("as-of-timestamp", ErrorClass::KrishivUnsupportedFeature),
        ("branch", ErrorClass::KrishivUnsupportedFeature),
        ("tag", ErrorClass::KrishivUnsupportedFeature),
        ("start-snapshot-id", ErrorClass::KrishivUnsupportedFeature),
    ] {
        let value = if opt == "timestampAsOf" {
            "1970-01-02"
        } else {
            &first
        };
        let frame = s.read().option(opt, value).table("lake.db.t");
        let e = block_on(frame.collect()).unwrap_err();
        assert_eq!(e.error_class(), class, "{opt}: {e}");
    }
    // `spark.table` reads the current snapshot's three rows.
    let now = block_on(s.table("lake.db.t").collect()).unwrap();
    assert_eq!(
        now.iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum::<usize>(),
        3
    );
}

/// The SQL clause on a declared table is refused naming the table as written, not as a
/// `spark_catalog` table.
#[test]
fn the_time_travel_clause_names_the_declared_table() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = catalog(body(&table, "{}", ""));
    let s = session(&server, None);
    let first = table.snapshots[0];
    for q in [
        format!("SELECT id, name FROM lake.db.t VERSION AS OF {first}"),
        "SELECT id, name FROM lake.db.t TIMESTAMP AS OF '1970-01-02 00:00:00'".to_owned(),
    ] {
        let e = run(&s, &q).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::UnsupportedFeatureTimeTravel,
            "{q}: {e}"
        );
        assert!(e.to_string().contains("`lake`.`db`.`t`"), "{q}: {e}");
    }
}

/// The options are refused by an analysis-only call (`schema`, as Connect's `AnalyzePlan` on a
/// `NamedTable` with options), not only by an action, and one side of a self-join carrying the
/// option is enough.
#[test]
fn schema_calls_and_one_sided_self_joins_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = catalog(body(&table, "{}", ""));
    let s = session(&server, None);
    let first = table.snapshots[0];
    for (opt, class) in [
        ("versionAsOf", ErrorClass::UnsupportedFeatureTimeTravel),
        ("snapshot-id", ErrorClass::KrishivUnsupportedFeature),
    ] {
        let q = format!("SELECT id, name FROM lake.db.t WITH ('{opt}' = '{first}')");
        let e = block_on(async { s.sql(&q).await?.schema().await }).unwrap_err();
        assert_eq!(e.error_class(), class, "{opt} schema: {e}");
    }
    let q = format!(
        "SELECT a.id FROM lake.db.t a JOIN lake.db.t WITH ('snapshot-id' = '{first}') b ON a.id = b.id"
    );
    let e = run(&s, &q).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
}
