// SPDX-License-Identifier: Apache-2.0
//! Iceberg procedures on a declared table with `storage = vended` (EN-C7), end to end: the table lies on the loopback
//! S3 stand-in, which records the access key id of every request, and the fake catalog vends a read key in `loadTable`
//! and a write key only to a `loadCredentials` sent with `X-Krishiv-Access: write`, as Krishiv's own catalog does.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use krishiv_common::error::ErrorClass;
use krishiv_connectors_iceberg::testing::{WrittenTable, apply_commit};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::CatalogSetup;
use krishiv_session::{EngineRuntime, Session};

use super::call_tests::{call, result_row};
use super::tests::path;
use super::vended::{VendedCache, VendedClock};
use super::vended_read_tests::{ClockedFactory, WRITER, ids, s3_table, signed_with, vended};
use crate::iceberg_rest::test_server::{Reply, Seen, Server, serve};
use crate::s3_test_server::{S3Server, serve_s3};

const TABLE: &str = "/v1/namespaces/db/tables/t";
const CREDENTIALS: &str = "/v1/namespaces/db/tables/t/credentials";
const READ_KEY: &str = "AKIAREADKEY";
const HOUR: Duration = Duration::from_secs(3600);
const REWRITE: &str = "CALL lake.system.rewrite_data_files(table => 'lake.db.t', \
                       options => map('min-input-files', '2'))";

/// How the fake catalog answers for write keys.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Grants {
    /// The `n`th write request gets the key `AKIAWRITE<n>`, from 1.
    Write,
    /// 403: the caller may read the table only.
    ReadOnly,
    /// No `loadCredentials` route; `loadTable` vends a key that writes, from the second load on.
    NoRoute,
}

/// The table as the catalog holds it.
struct State {
    metadata: serde_json::Value,
    location: String,
    version: u32,
    loads: u32,
    write_keys: u32,
}

impl State {
    fn body(&self, key_id: &str, config: &str) -> String {
        format!(
            r#"{{"metadata-location": "{}", "metadata": {}, "config": {config}, "storage-credentials": [{}]}}"#,
            self.location,
            self.metadata,
            vended("s3://bucket/wh", key_id, HOUR)
        )
    }
}

/// A catalog with `db.t` on `s3` whose `loadTable` config is `config`; it commits as an Iceberg REST server does.
fn catalog(s3: &S3Server, table: &WrittenTable, grants: Grants, config: &'static str) -> Server {
    let state = Mutex::new(State {
        metadata: table.metadata.clone(),
        location: table.metadata_location.clone(),
        version: 100,
        loads: 0,
        write_keys: 0,
    });
    let (s3, root) = (s3.clone(), table.location.clone());
    let dir = tempfile::tempdir().unwrap();
    let route = if grants == Grants::NoRoute {
        ""
    } else {
        r#", "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials""#
    };
    let endpoints = format!(
        r#"{{"defaults": {{}}, "overrides": {{}}, "endpoints": ["GET /v1/{{prefix}}/namespaces/{{namespace}}/tables/{{table}}",
            "POST /v1/{{prefix}}/namespaces/{{namespace}}/tables/{{table}}"{route}]}}"#
    );
    serve(move |r: &Seen| {
        let mut st = state.lock().unwrap();
        match (r.method.as_str(), path(r)) {
            (_, "/v1/config") => Reply::Json(200, endpoints.clone()),
            ("GET", TABLE) => {
                st.loads += 1;
                let key = if grants == Grants::NoRoute && st.loads > 1 {
                    "AKIARELOADKEY"
                } else {
                    READ_KEY
                };
                Reply::Json(200, st.body(key, config))
            }
            ("GET", CREDENTIALS) => {
                if r.header("x-krishiv-access") != Some("write") {
                    let c = vended("s3://bucket/wh", READ_KEY, HOUR);
                    return Reply::Json(200, format!(r#"{{"storage-credentials": [{c}]}}"#));
                }
                if grants == Grants::ReadOnly {
                    let body = r#"{"error": {"message": "no WRITE on db.t", "type": "ForbiddenException", "code": 403}}"#;
                    return Reply::Json(403, body.into());
                }
                st.write_keys += 1;
                let key = format!("AKIAWRITE{}", st.write_keys);
                let c = vended("s3://bucket/wh", &key, HOUR);
                Reply::Json(200, format!(r#"{{"storage-credentials": [{c}]}}"#))
            }
            ("POST", TABLE) => {
                st.version += 1;
                let name = format!("v{}-rest.metadata.json", st.version);
                let local = format!("file://{}/{name}", dir.path().display());
                match apply_commit(&st.metadata, &st.location, r.body.as_bytes(), &local) {
                    Ok(m) => {
                        let next = format!("{root}/metadata/{name}");
                        let object = next.trim_start_matches("s3://");
                        s3.put(object, serde_json::to_vec(&m).unwrap());
                        st.metadata = m;
                        st.location = next;
                        Reply::Json(200, st.body(READ_KEY, "{}"))
                    }
                    Err(refusal) => Reply::Json(refusal.status, refusal.body()),
                }
            }
            _ => Reply::Json(404, "{}".into()),
        }
    })
}

/// A session with the writable vended catalog `lake` on `server` and no S3 key of its own.
fn session(server: &Server, s3: &S3Server) -> Session {
    let cache = Arc::new(VendedCache::with_clock(Arc::new(VendedClock::default())));
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(ClockedFactory(cache)))
        .setting("krishiv.catalog.lake.type", "iceberg-rest")
        .setting("krishiv.catalog.lake.uri", server.base.as_str())
        .setting("krishiv.catalog.lake.storage", "vended")
        .setting("krishiv.catalog.lake.option.write", "true");
    let runtime = EngineRuntime::builder()
        .catalogs(setup)
        .config("fs.s3a.endpoint", s3.endpoint.as_str())
        .config("fs.s3a.region", "us-east-1")
        .build()
        .unwrap();
    Session::builder().runtime(runtime).build().unwrap()
}

/// The `X-Krishiv-Access` and `Authorization` headers of every `loadCredentials` request.
fn asked(server: &Server) -> Vec<(Option<String>, Option<String>)> {
    server
        .seen()
        .iter()
        .filter(|r| path(r) == CREDENTIALS)
        .map(|r| {
            let h = |name| r.header(name).map(str::to_owned);
            (h("x-krishiv-access"), h("authorization"))
        })
        .collect()
}

fn posts(server: &Server) -> usize {
    server.seen().iter().filter(|r| r.method == "POST").count()
}

/// The rewrite reads, writes and the expiry deletes with the write key alone, asked for with the table's own token;
/// the scans before and after it use the read key, so neither answer ever serves the other.
#[test]
fn procedures_run_with_a_write_key_and_scans_with_the_read_key() {
    let s3 = serve_s3();
    let table = s3_table(&s3);
    let server = catalog(&s3, &table, Grants::Write, r#"{"token": "table-token"}"#);
    let s = session(&server, &s3);
    s3.deny(WRITER);
    assert_eq!(ids(&s), vec![1, 2, 3]);
    assert!(asked(&server).is_empty(), "a scan asks for no write key");

    s3.clear_seen();
    let row = result_row(&s, REWRITE);
    assert_eq!((row[0].1, row[1].1), (2, 1), "{row:?}");
    assert_eq!(
        s3.key_ids(),
        signed_with(&["AKIAWRITE1"]),
        "{:?}",
        s3.seen()
    );
    assert!(s3.seen().iter().any(|r| r.method == "PUT"));
    let write = Some("write".to_owned());
    let bearer = Some("Bearer table-token".to_owned());
    assert_eq!(asked(&server), [(write, bearer)]);

    s3.clear_seen();
    let row = result_row(
        &s,
        "CALL lake.system.expire_snapshots(table => 'db.t', \
         older_than => TIMESTAMP '9999-01-01 00:00:00', retain_last => 1)",
    );
    assert_eq!(row[0].1, 2, "the two small files are deleted: {row:?}");
    // A `CALL` refreshes its table, which drops the held keys: the next one asks for its own.
    assert_eq!(
        s3.key_ids(),
        signed_with(&["AKIAWRITE2"]),
        "{:?}",
        s3.seen()
    );
    let write = (
        Some("write".to_owned()),
        Some("Bearer table-token".to_owned()),
    );
    assert_eq!(asked(&server), [write.clone(), write]);

    s3.deny("AKIAWRITE1");
    s3.deny("AKIAWRITE2");
    s3.clear_seen();
    assert_eq!(ids(&s), vec![1, 2, 3]);
    assert_eq!(s3.key_ids(), signed_with(&[READ_KEY]), "{:?}", s3.seen());
}

/// A write key that ends before the rewrite does is replaced by another write key, never by a read one.
#[test]
fn an_expired_write_key_is_renewed_as_a_write_key() {
    let s3 = serve_s3();
    let table = s3_table(&s3);
    let server = catalog(&s3, &table, Grants::Write, "{}");
    let s = session(&server, &s3);
    s3.expire("AKIAWRITE1");
    s3.deny(READ_KEY);
    let row = result_row(&s, REWRITE);
    assert_eq!((row[0].1, row[1].1), (2, 1), "{row:?}");
    let keys = s3.key_ids();
    assert!(keys.contains(&Some("AKIAWRITE2".to_owned())), "{keys:?}");
    assert!(!keys.contains(&Some(READ_KEY.to_owned())), "{keys:?}");
    let asked = asked(&server);
    assert!(asked.len() >= 2, "{asked:?}");
    assert!(
        asked.iter().all(|(a, _)| a.as_deref() == Some("write")),
        "{asked:?}"
    );
    assert_eq!(posts(&server), 1);
}

/// A caller the catalog gives no write key is refused before a file is read; nothing is committed.
#[test]
fn a_refused_write_key_fails_before_any_file_is_read() {
    let s3 = serve_s3();
    let table = s3_table(&s3);
    let server = catalog(&s3, &table, Grants::ReadOnly, "{}");
    let s = session(&server, &s3);
    s3.clear_seen();
    for sql in [
        REWRITE,
        "CALL lake.system.expire_snapshots(table => 'db.t')",
    ] {
        let e = call(&s, sql);
        assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure, "{e}");
        assert!(s3.seen().is_empty(), "{:?}", s3.seen());
    }
    assert_eq!(posts(&server), 0);
    assert_eq!(ids(&s), vec![1, 2, 3], "the table still reads");
}

/// A catalog without `loadCredentials` gives its one kind of key with the table, so the table is loaded again for it.
#[test]
fn without_load_credentials_the_reloaded_tables_key_writes() {
    let s3 = serve_s3();
    let table = s3_table(&s3);
    let server = catalog(&s3, &table, Grants::NoRoute, "{}");
    let s = session(&server, &s3);
    s3.deny(READ_KEY);
    s3.clear_seen();
    let row = result_row(&s, REWRITE);
    assert_eq!((row[0].1, row[1].1), (2, 1), "{row:?}");
    assert_eq!(s3.key_ids(), signed_with(&["AKIARELOADKEY"]));
    assert!(asked(&server).is_empty());
}

/// Remote signing stays refused, by name, before any request for a key.
#[test]
fn a_procedure_on_a_remotely_signed_table_is_refused() {
    let s3 = serve_s3();
    let table = s3_table(&s3);
    let signing = r#"{"s3.remote-signing-enabled": "true"}"#;
    let server = catalog(&s3, &table, Grants::Write, signing);
    let e = call(&session(&server, &s3), REWRITE);
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
    assert!(e.to_string().contains("remote signing"), "{e}");
    assert!(asked(&server).is_empty());
}
