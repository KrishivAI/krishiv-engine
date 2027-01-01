// SPDX-License-Identifier: Apache-2.0
//! Reads and writes against a real open-source Unity Catalog server (v0.8.0) whose tables are on a real S3-compatible
//! store, with the short-lived keys the server vends. Runs only when `KRISHIV_UNITY_S3_URL` names the server;
//! `tests/scripts/unity_catalog_s3_fixture.sh` starts both in throw-away containers and sets the variables. The
//! session has no S3 key of its own, so what it reads and writes it does with the server's keys.

#![expect(clippy::unwrap_used, reason = "test helpers")]
#![expect(
    clippy::print_stderr,
    reason = "the job log keeps what the server and the errors say"
)]

use std::net::TcpListener;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::executor::block_on;
use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::CatalogSetup;
use krishiv_session::{EngineRuntime, Session};
use krishiv_store::StoreRegistry;
use url::Url;

use super::delta_test_tables::{PLAIN, write_log, write_rows};
use super::read_tests::{pairs, rows};
use super::{IcebergRestFactory, UnityFactory};
use crate::unity::fixture_tests::{call, create};

/// An endpoint no client can reach: a name only the containers' network knows, as in a compose file.
const LOST: &str = "http://krishiv-lost-store.invalid:9000";

/// The server and its store, from the script.
struct Live {
    uc: Url,
    /// The store's endpoint for this client.
    endpoint: String,
    /// The store's endpoint for the server, which it also names to clients: as in a compose file, a name only the
    /// containers' network knows.
    server_endpoint: String,
    key: String,
    secret: String,
}

/// Prints the `krishiv::catalog` log, which has the detail the errors leave out; the log never has a key.
struct CatalogLog;

impl tracing::Subscriber for CatalogLog {
    fn enabled(&self, m: &tracing::Metadata<'_>) -> bool {
        m.target() == "krishiv::catalog"
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        eprintln!("log: {event:?}");
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

fn live() -> Option<Live> {
    let uc = std::env::var("KRISHIV_UNITY_S3_URL").ok()?;
    // Every thread's, as the calls run on other threads; a second test of one process keeps the first's.
    let _ = tracing::subscriber::set_global_default(CatalogLog);
    let var = |name: &str| std::env::var(name).unwrap();
    Some(Live {
        uc: Url::parse(&uc).unwrap(),
        endpoint: var("KRISHIV_UNITY_S3_ENDPOINT"),
        server_endpoint: var("KRISHIV_UNITY_S3_SERVER_ENDPOINT"),
        key: var("KRISHIV_UNITY_S3_KEY"),
        secret: var("KRISHIV_UNITY_S3_SECRET"),
    })
}

impl Live {
    /// Bucket `bucket` under a storage credential and an external location, and the UC catalog of the same name on it.
    fn catalog(&self, bucket: &str) {
        let Self {
            uc,
            server_endpoint: endpoint,
            key,
            secret,
            ..
        } = self;
        create(
            uc,
            "/credentials",
            &format!(
                r#"{{"name": "{bucket}", "purpose": "STORAGE", "s3_compatible_access_key": {{
                "access_key_id": "{key}", "secret_access_key": "{secret}", "sts_endpoint": "{endpoint}",
                "role_arn": "arn:aws:iam::123456789012:role/krishiv"}}}}"#
            ),
        );
        create(
            uc,
            "/external-locations",
            &format!(
                r#"{{"name": "{bucket}", "url": "s3://{bucket}/", "credential_name": "{bucket}",
                "endpoint": "{endpoint}", "path_style_access": true}}"#
            ),
        );
        create(
            uc,
            "/catalogs",
            &format!(r#"{{"name": "{bucket}", "storage_root": "s3://{bucket}/managed"}}"#),
        );
        create(
            uc,
            "/schemas",
            &format!(r#"{{"name": "s", "catalog_name": "{bucket}"}}"#),
        );
    }

    /// The external Delta table `<bucket>.s.d` with the rows (1, a) and (2, b).
    fn delta_table(&self, bucket: &str) {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("d");
        let file = write_rows(&dir);
        write_log(&dir, &file, PLAIN, "{}");
        let config = Config::from_pairs([
            ("fs.s3a.endpoint", self.endpoint.as_str()),
            ("fs.s3a.access.key", self.key.as_str()),
            ("fs.s3a.secret.key", self.secret.as_str()),
            ("fs.s3a.region", "us-east-1"),
        ])
        .unwrap()
        .0;
        let stores = StoreRegistry::new(Arc::new(config));
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        for name in [file, "_delta_log/00000000000000000000.json".to_owned()] {
            let bytes = std::fs::read(dir.join(&name)).unwrap();
            let at = stores.open(&format!("s3://{bucket}/d/{name}")).unwrap();
            runtime
                .block_on(at.store.put_opts(&at.key, bytes.into(), Default::default()))
                .unwrap();
        }
        create(
            &self.uc,
            "/tables",
            &format!(
                r#"{{"name": "d", "catalog_name": "{bucket}", "schema_name": "s", "table_type": "EXTERNAL",
                "data_source_format": "DELTA", "storage_location": "s3://{bucket}/d", "columns": [
                {{"name": "id", "type_text": "bigint", "type_name": "LONG", "position": 0, "nullable": true,
                  "type_json": "{{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{{}}}}"}},
                {{"name": "name", "type_text": "string", "type_name": "STRING", "position": 1, "nullable": true,
                  "type_json": "{{\"name\":\"name\",\"type\":\"string\",\"nullable\":true,\"metadata\":{{}}}}"}}]}}"#
            ),
        );
    }
}

/// A session with the UC catalog `bucket` of the server at `uc` declared twice, both with vended keys: under its own
/// name (`unity`, which takes the declared name for the UC catalog's) and as `rest` (`iceberg-rest` on the server's
/// Iceberg endpoint). `endpoint` is the session's S3 endpoint.
fn session(uc: &str, bucket: &str, endpoint: Option<&str>) -> Session {
    let uc = uc.trim_end_matches('/');
    let iceberg = format!("{uc}/api/2.1/unity-catalog/iceberg");
    let native = |field: &str| format!("krishiv.catalog.{bucket}.{field}");
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(UnityFactory))
        .factory(Arc::new(IcebergRestFactory))
        .setting(native("type"), "unity")
        .setting(native("uri"), uc)
        .setting(native("storage"), "vended")
        .setting(native("option.write"), "true")
        .setting("krishiv.catalog.rest.type", "iceberg-rest")
        .setting("krishiv.catalog.rest.uri", iceberg.as_str())
        .setting("krishiv.catalog.rest.warehouse", bucket)
        .setting("krishiv.catalog.rest.storage", "vended")
        .setting("krishiv.catalog.rest.option.write", "true");
    let mut runtime = EngineRuntime::builder().catalogs(setup);
    if let Some(endpoint) = endpoint {
        runtime = runtime
            .config("fs.s3a.endpoint", endpoint)
            .config("fs.s3a.region", "us-east-1");
    }
    Session::builder()
        .runtime(runtime.build().unwrap())
        .build()
        .unwrap()
}

fn run(s: &Session, sql: &str) -> Result<(), KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await }).map(drop)
}

/// The error of `sql`, printed for the job log with the time it took.
fn fails(s: &Session, sql: &str) -> (KrishivError, Duration) {
    let started = Instant::now();
    let e = run(s, sql).unwrap_err();
    let took = started.elapsed();
    eprintln!("probe: {sql}: {took:.1?}: {e}");
    (e, took)
}

#[test]
fn live_native_delta_reads_and_writes_with_vended_keys() {
    let Some(live) = live() else { return };
    live.catalog("native");
    live.delta_table("native");
    let s = session(live.uc.as_str(), "native", Some(&live.endpoint));
    run(&s, "SHOW TABLES IN native.s").unwrap();
    assert_eq!(
        rows(&s, "SELECT id, name FROM native.s.d"),
        pairs(&[(1, "a"), (2, "b")])
    );
    run(&s, "INSERT INTO native.s.d VALUES (3, 'c')").unwrap();
    let again = session(live.uc.as_str(), "native", Some(&live.endpoint));
    assert_eq!(
        rows(&again, "SELECT id, name FROM native.s.d"),
        pairs(&[(1, "a"), (2, "b"), (3, "c")])
    );

    // The server says the keys are for a store of its own: without its endpoint they are not sent to AWS.
    let unset = session(live.uc.as_str(), "native", None);
    let (e, _) = fails(&unset, "SELECT id, name FROM native.s.d");
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogLocationRefused);
    assert!(e.to_string().contains("fs.s3a.endpoint"), "{e}");

    // A store address this client cannot reach.
    let lost = session(live.uc.as_str(), "native", Some(LOST));
    let (_, took) = fails(&lost, "SELECT id, name FROM native.s.d");
    assert!(took < Duration::from_secs(60), "{took:?}");
}

#[test]
fn live_iceberg_rest_reads_and_writes_with_vended_keys() {
    let Some(live) = live() else { return };
    live.catalog("ice");
    let (status, config) = call(&live.uc, "GET", "/iceberg/v1/config?warehouse=ice", "");
    assert_eq!(status, 200, "{config}");
    eprintln!("probe: iceberg config: {config}");
    let s = session(live.uc.as_str(), "ice", Some(&live.endpoint));
    for sql in [
        "CREATE TABLE rest.s.i (id BIGINT, name STRING)",
        "INSERT INTO rest.s.i VALUES (1, 'a'), (2, 'b')",
        "INSERT INTO rest.s.i VALUES (3, 'c')",
        "DELETE FROM rest.s.i WHERE id = 2",
        "SHOW TABLES IN rest.s",
    ] {
        run(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let (status, native) = call(&live.uc, "GET", "/tables/ice.s.i", "");
    eprintln!("probe: the Iceberg table in the native API: HTTP {status} {native}");
    // Through the Iceberg endpoint and through the native catalog, in a session that wrote nothing.
    let s = session(live.uc.as_str(), "ice", Some(&live.endpoint));
    for table in ["rest.s.i", "ice.s.i"] {
        assert_eq!(
            rows(&s, &format!("SELECT id, name FROM {table}")),
            pairs(&[(1, "a"), (3, "c")]),
            "{table}"
        );
    }

    // The Iceberg answer names the server's store too: without its endpoint the keys are not sent to AWS.
    let unset = session(live.uc.as_str(), "ice", None);
    let (e, _) = fails(&unset, "SELECT id, name FROM rest.s.i");
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogLocationRefused);
    assert!(e.to_string().contains("fs.s3a.endpoint"), "{e}");

    let lost = session(live.uc.as_str(), "ice", Some(LOST));
    let (_, took) = fails(&lost, "SELECT id, name FROM rest.s.i");
    assert!(took < Duration::from_secs(60), "{took:?}");
}

#[test]
fn live_a_stopped_server_is_named_in_the_error() {
    if live().is_none() {
        return;
    }
    // The address of a server that is gone: nothing listens there any more.
    let gone = TcpListener::bind("127.0.0.1:0").unwrap();
    let uc = format!("http://{}", gone.local_addr().unwrap());
    drop(gone);
    let s = session(&uc, "native", None);
    for sql in ["SELECT * FROM native.s.d", "SELECT * FROM rest.s.i"] {
        let (e, took) = fails(&s, sql);
        let catalog = sql.split(['.', ' ']).nth(3).unwrap();
        assert!(e.to_string().contains(catalog), "{e}");
        assert!(took < Duration::from_secs(60), "{took:?}");
    }
}
