// SPDX-License-Identifier: Apache-2.0
//! Iceberg procedures on a declared table with `storage = vended` (EN-C7), end to end: the table lies on the loopback
//! S3 stand-in, which records the access key id of every request, and the fake catalog vends a read key in `loadTable`
//! and a write key only to a `loadCredentials` sent with `X-Krishiv-Access: write`, as Krishiv's own catalog does.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::executor::block_on;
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
pub(super) const REWRITE: &str = "CALL lake.system.rewrite_data_files(table => 'lake.db.t', \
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
    /// As `NoRoute`, and every load after the first asks for remote signing.
    NoRouteThenSigning,
    /// As `Write`, and `loadCredentials` answers 401 to the table's own token.
    RefuseTableToken,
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
fn catalog(
    s3: &S3Server,
    table: &WrittenTable,
    grants: Grants,
    config: impl Into<String>,
) -> Server {
    let config = config.into();
    let state = Mutex::new(State {
        metadata: table.metadata.clone(),
        location: table.metadata_location.clone(),
        version: 100,
        loads: 0,
        write_keys: 0,
    });
    let (s3, root) = (s3.clone(), table.location.clone());
    let dir = tempfile::tempdir().unwrap();
    let no_route = matches!(grants, Grants::NoRoute | Grants::NoRouteThenSigning);
    let route = if no_route {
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
            // `remove_orphan_files` lists the namespace for tables nested under this one.
            ("GET", "/v1/namespaces/db/tables") => {
                let body = r#"{"identifiers": [{"namespace": ["db"], "name": "t"}]}"#;
                Reply::Json(200, body.into())
            }
            ("GET", TABLE) => {
                st.loads += 1;
                let config = if grants == Grants::NoRouteThenSigning && st.loads > 1 {
                    r#"{"s3.remote-signing-enabled": "true"}"#
                } else {
                    config.as_str()
                };
                let key = if no_route && st.loads > 1 {
                    "AKIARELOADKEY"
                } else {
                    READ_KEY
                };
                Reply::Json(200, st.body(key, config))
            }
            ("GET", CREDENTIALS) => {
                if grants == Grants::RefuseTableToken
                    && r.header("authorization") == Some("Bearer table-token")
                {
                    let body = r#"{"error": {"message": "expired", "type": "NotAuthorizedException", "code": 401}}"#;
                    return Reply::Json(401, body.into());
                }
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
pub(super) fn session(server: &Server, s3: &S3Server) -> Session {
    session_with(&[("lake", server)], s3)
}

/// As [`session`], with each of `catalogs` declared under its name.
fn session_with(catalogs: &[(&str, &Server)], s3: &S3Server) -> Session {
    let settings = [
        ("fs.s3a.endpoint", s3.endpoint.as_str()),
        ("fs.s3a.region", "us-east-1"),
    ];
    session_of(catalogs, None, &settings)
}

/// As [`session_with`], with `endpoint` as `fs.s3a.endpoint`, or none set.
fn session_at(catalogs: &[(&str, &Server)], endpoint: Option<&str>) -> Session {
    let mut settings = vec![("fs.s3a.region", "us-east-1")];
    settings.extend(endpoint.map(|e| ("fs.s3a.endpoint", e)));
    session_of(catalogs, None, &settings)
}

/// A session with each of `catalogs` declared, their `allowConfigKeys`, and the server's own `settings`.
fn session_of(
    catalogs: &[(&str, &Server)],
    allowed: Option<&str>,
    settings: &[(&str, &str)],
) -> Session {
    let cache = Arc::new(VendedCache::with_clock(Arc::new(VendedClock::default())));
    let setup = CatalogSetup::new(DeclMode::Embedded).factory(Arc::new(ClockedFactory(cache)));
    let setup = catalogs.iter().fold(setup, |setup, (name, server)| {
        let key = |k: &str| format!("krishiv.catalog.{name}.{k}");
        let setup = setup
            .setting(key("type"), "iceberg-rest")
            .setting(key("uri"), server.base.as_str())
            .setting(key("storage"), "vended")
            .setting(key("option.write"), "true");
        match allowed {
            Some(keys) => setup.setting(key("allowConfigKeys"), keys),
            None => setup,
        }
    });
    let runtime = settings
        .iter()
        .fold(EngineRuntime::builder().catalogs(setup), |b, (k, v)| {
            b.config(*k, *v)
        })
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

/// The table names a store that is not AWS, its `loadCredentials` answer does not: without an endpoint in the settings
/// the write is refused before a write key is asked for.
#[test]
fn a_write_to_another_store_needs_an_endpoint_in_the_settings() {
    if crate::s3_test_server::reran_without_s3_endpoint(
        "declared::vended_write_tests::a_write_to_another_store_needs_an_endpoint_in_the_settings",
    ) {
        return;
    }
    let s3 = serve_s3();
    let table = s3_table(&s3);
    let config = r#"{"s3.endpoint": "http://minio.invalid:9000"}"#;
    let server = catalog(&s3, &table, Grants::Write, config);
    s3.clear_seen();
    let e = call(&session_at(&[("lake", &server)], None), REWRITE);
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogLocationRefused,
        "{e}"
    );
    assert!(e.to_string().contains("fs.s3a.endpoint"), "{e}");
    assert!(asked(&server).is_empty());
    assert!(s3.seen().is_empty(), "{:?}", s3.seen());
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

/// A `where` with a subquery is refused before the table it reads is opened, so no write key is asked for a table
/// the call does not name.
#[test]
fn a_subquery_in_where_asks_no_write_key_for_the_table_it_reads() {
    let s3 = serve_s3();
    let table = s3_table(&s3);
    let lake = catalog(&s3, &table, Grants::Write, "{}");
    let other = catalog(&s3, &table, Grants::Write, "{}");
    let s = session_with(&[("lake", &lake), ("other", &other)], &s3);
    for condition in [
        "id IN (SELECT id FROM other.db.t)",
        "id > (SELECT max(id) FROM other.db.t)",
        "EXISTS (SELECT 1 FROM other.db.t)",
    ] {
        let sql = format!(
            "CALL lake.system.rewrite_data_files(table => 'lake.db.t', where => '{condition}')"
        );
        let e = call(&s, &sql);
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{e}"
        );
        assert!(asked(&other).is_empty(), "{condition}: {:?}", asked(&other));
    }
    assert_eq!(posts(&lake) + posts(&other), 0);
}

/// A plain `where`, `rewrite_manifests` and `remove_orphan_files` run with the write key alone.
#[test]
fn the_other_rewrites_run_without_the_read_key() {
    for sql in [
        "CALL lake.system.rewrite_data_files(table => 'lake.db.t', where => 'id >= 1', \
         options => map('min-input-files', '2'))",
        "CALL lake.system.rewrite_manifests(table => 'db.t')",
        "CALL lake.system.remove_orphan_files(table => 'db.t', \
         older_than => TIMESTAMP '2000-01-01 00:00:00')",
    ] {
        let s3 = serve_s3();
        let table = s3_table(&s3);
        let server = catalog(&s3, &table, Grants::Write, "{}");
        let s = session(&server, &s3);
        s3.deny(READ_KEY);
        s3.clear_seen();
        block_on(async { s.sql(sql).await?.collect().await })
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert!(!s3.seen().is_empty(), "{sql}");
        assert!(
            !s3.key_ids().contains(&Some(READ_KEY.to_owned())),
            "{sql}: {:?}",
            s3.key_ids()
        );
        let asked = asked(&server);
        assert!(!asked.is_empty(), "{sql}");
        assert!(
            asked.iter().all(|(a, _)| a.as_deref() == Some("write")),
            "{sql}: {asked:?}"
        );
    }
}

/// A table reloaded for a new credential that now asks for remote signing is refused, as the first load is.
#[test]
fn a_reload_that_asks_for_remote_signing_is_refused() {
    let s3 = serve_s3();
    let table = s3_table(&s3);
    let server = catalog(&s3, &table, Grants::NoRouteThenSigning, "{}");
    let e = call(&session(&server, &s3), REWRITE);
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
    assert!(
        e.to_string().contains("remote signing for the table"),
        "{e}"
    );
    assert_eq!(posts(&server), 0);
}

/// The request sent again with the caller's token, after the table's own is refused, still asks to write.
#[test]
fn the_retry_after_a_refused_table_token_still_asks_to_write() {
    let s3 = serve_s3();
    let table = s3_table(&s3);
    let config = r#"{"token": "table-token"}"#;
    let server = catalog(&s3, &table, Grants::RefuseTableToken, config);
    let row = result_row(&session(&server, &s3), REWRITE);
    assert_eq!((row[0].1, row[1].1), (2, 1), "{row:?}");
    let asked = asked(&server);
    let table_token = Some("Bearer table-token".to_owned());
    assert_eq!(asked[0].1, table_token, "{asked:?}");
    assert_ne!(asked[1].1, table_token, "{asked:?}");
    assert!(
        asked.iter().all(|(a, _)| a.as_deref() == Some("write")),
        "{asked:?}"
    );
}

/// With `allowConfigKeys` and no `fs.s3a.*` setting, a procedure reads and writes at the endpoint the table's answer
/// names, and a scan after the commit still reads there.
#[test]
fn a_procedure_writes_to_the_allowed_endpoint_of_the_table_answer() {
    let s3 = serve_s3();
    let table = s3_table(&s3);
    let config = format!(
        r#"{{"s3.endpoint": "{}", "s3.path-style-access": "true", "client.region": "us-east-1"}}"#,
        s3.endpoint
    );
    let server = catalog(&s3, &table, Grants::Write, config);
    let keys = "s3.endpoint, s3.path-style-access, client.region";
    let s = session_of(&[("lake", &server)], Some(keys), &[]);
    s3.deny(WRITER);
    s3.clear_seen();
    let row = result_row(&s, REWRITE);
    assert_eq!((row[0].1, row[1].1), (2, 1), "{row:?}");
    assert_eq!(s3.key_ids(), signed_with(&["AKIAWRITE1"]));
    assert!(s3.seen().iter().any(|r| r.method == "PUT"));
    assert_eq!(ids(&s), vec![1, 2, 3]);
}

pub(super) fn run(s: &Session, sql: &str) {
    block_on(async { s.sql(sql).await?.collect().await }).unwrap();
}

/// The access key ids of the objects written (`PUT`/`POST`) since the last clear.
fn wrote_with(s3: &S3Server) -> std::collections::BTreeSet<Option<String>> {
    s3.seen()
        .into_iter()
        .filter(|r| r.method == "PUT" || r.method == "POST")
        .map(|r| r.key_id)
        .collect()
}

/// `INSERT`, `INSERT OVERWRITE`, `DELETE` and `UPDATE` write with the write key of the
/// target alone; a table they only read is read with its read key.
#[test]
fn dml_on_a_vended_table_writes_with_the_targets_write_key() {
    for sql in [
        "INSERT INTO lake.db.t SELECT * FROM other.db.t",
        "INSERT INTO lake.db.t SELECT * FROM lake.db.t",
        "INSERT OVERWRITE lake.db.t SELECT * FROM other.db.t",
        "DELETE FROM lake.db.t WHERE id = 1",
        // Both are taken whole from the metadata: no file is rewritten.
        "DELETE FROM lake.db.t",
        "DELETE FROM lake.db.t WHERE id > 0",
        "DELETE FROM lake.db.t WHERE id IN (SELECT id FROM other.db.t WHERE id = 1)",
        "UPDATE lake.db.t SET id = id + 10 WHERE id = 2",
    ] {
        let s3 = serve_s3();
        let table = s3_table(&s3);
        let lake = catalog(&s3, &table, Grants::Write, "{}");
        let other = catalog(&s3, &table, Grants::Write, "{}");
        let s = session_with(&[("lake", &lake), ("other", &other)], &s3);
        s3.deny(WRITER);
        s3.clear_seen();
        run(&s, sql);
        assert!(
            wrote_with(&s3)
                .iter()
                .all(|k| k.as_deref().is_some_and(|k| k.starts_with("AKIAWRITE"))),
            "{sql}: {:?}",
            s3.seen()
        );
        assert!(asked(&other).is_empty(), "{sql}: {:?}", asked(&other));
        assert!(!asked(&lake).is_empty(), "{sql}");
        assert!(posts(&lake) > 0, "{sql}");
    }
}

/// A caller refused a write key changes nothing and reads no file.
#[test]
fn a_refused_write_key_fails_dml_before_any_file_is_read() {
    let s3 = serve_s3();
    let table = s3_table(&s3);
    let server = catalog(&s3, &table, Grants::ReadOnly, "{}");
    let s = session(&server, &s3);
    s3.clear_seen();
    for sql in [
        "INSERT INTO lake.db.t SELECT * FROM lake.db.t",
        "DELETE FROM lake.db.t WHERE id = 1",
        "DELETE FROM lake.db.t",
        "UPDATE lake.db.t SET id = 5 WHERE id = 2",
        "MERGE INTO lake.db.t t USING lake.db.t s ON t.id = s.id WHEN MATCHED THEN DELETE",
    ] {
        let e = call(&s, sql);
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivCatalogFailure,
            "{sql}: {e}"
        );
        assert!(s3.seen().is_empty(), "{sql}: {:?}", s3.seen());
    }
    assert_eq!(posts(&server), 0);
    assert_eq!(ids(&s), vec![1, 2, 3], "the table still reads");
}

/// A write that would put a file outside the vended prefix is refused by name: nothing is written there and
/// nothing is committed (EN-S5).
#[test]
fn a_write_outside_the_vended_prefix_fails_clearly() {
    let s3 = serve_s3();
    let mut table = s3_table(&s3);
    table.metadata["properties"]["write.data.path"] = "s3://bucket/elsewhere".into();
    let server = catalog(&s3, &table, Grants::Write, "{}");
    let s = session(&server, &s3);
    s3.clear_seen();
    let e = call(&s, "INSERT INTO lake.db.t SELECT * FROM lake.db.t");
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogLocationRefused,
        "{e}"
    );
    assert!(
        s3.objects().iter().all(|o| !o.contains("elsewhere")),
        "{:?}",
        s3.objects()
    );
    assert_eq!(posts(&server), 0);
}
