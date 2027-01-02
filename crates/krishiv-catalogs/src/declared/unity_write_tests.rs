// SPDX-License-Identifier: Apache-2.0
//! Writes to `EXTERNAL` Delta tables of a declared Unity catalog (design `0.4-unity.md` §5, UC-6), at the provider
//! the session's write path opens (`DeclaredTable::open_for_write`; the session routes no `INSERT` to declared
//! tables until IS-0): with `option.write = true` a write target opens with a `READ_WRITE` answer (`storage =
//! vended`) or the session's own paths (`allowed-prefixes`) and commits through the Delta connector; a read never
//! asks for `READ_WRITE` and never writes; managed, Parquet and CSV tables are refused by name.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::{LocalIo, append_with};
use krishiv_exec::planner::TableProvider;
use krishiv_session::catalog_decl::{CatalogDeclarations, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogFactory, DeclaredTable, ScanInputs, ScopedStores,
};
use krishiv_store::egress::PrivateAddresses;

use super::UnityFactory;
use super::delta_test_tables::{PLAIN, write_log, write_rows};
use super::read_tests::{pairs, rows};
use super::tests::{FORM, deps, ident, path};
use super::unity_read_tests::{id_name, url};
use super::unity_vended_read_tests::{ids, session, write_s3_table_at};
use super::vended::{VendedCache, VendedClock};
use crate::http_test_server::{Reply, Server, serve};
use crate::s3_test_server::{S3Server, serve_s3};

const READ_KEY: &str = "AKIAREADKEY";
const WRITE_KEY: &str = "AKIAWRITEKEY";
pub(super) const LOCATION: &str = "s3://bucket/uc/t";
const CREDENTIALS: &str = "/api/2.1/unity-catalog/temporary-table-credentials";

/// A UC server whose `lake.db.t` is a `format` table of `table_type` at `location` (table id `id-1`); its
/// `temporary-table-credentials` vends [`READ_KEY`] for `READ` and [`WRITE_KEY`] for `READ_WRITE`. The operations
/// asked for, in order.
pub(super) fn uc(
    format: &str,
    table_type: &str,
    location: &str,
) -> (Server, Arc<Mutex<Vec<String>>>) {
    let table = format!(
        r#"{{"name": "t", "catalog_name": "lake", "schema_name": "db", "table_type": "{table_type}",
            "data_source_format": "{format}", "storage_location": "{location}", "table_id": "id-1",
            "columns": [{}]}}"#,
        id_name()
    );
    let ops = Arc::new(Mutex::new(Vec::new()));
    let asked = Arc::clone(&ops);
    let location = location.to_owned();
    let server = serve(move |r| match path(r) {
        "/api/2.1/unity-catalog/tables/lake.db.t" => Reply::Json(200, table.clone()),
        CREDENTIALS => {
            let body: serde_json::Value = serde_json::from_str(&r.body).unwrap();
            let op = body["operation"].as_str().unwrap().to_owned();
            let key = if op == "READ_WRITE" {
                WRITE_KEY
            } else {
                READ_KEY
            };
            asked.lock().unwrap().push(op);
            Reply::Json(
                200,
                format!(
                    r#"{{"aws_temp_credentials": {{"access_key_id": "{key}", "secret_access_key": "s",
                        "session_token": "t"}}, "url": "{location}"}}"#
                ),
            )
        }
        _ => Reply::Json(
            404,
            r#"{"error_code": "TABLE_NOT_FOUND", "message": "no"}"#.into(),
        ),
    });
    (server, ops)
}

/// The declared catalog `lake` on `server` with `storage` and `option.write` (when given).
fn built(
    server: &Server,
    storage: &str,
    write: Option<&str>,
) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
    let mut settings = vec![
        ("krishiv.catalog.lake.type", "unity"),
        ("krishiv.catalog.lake.uri", server.base.as_str()),
        ("krishiv.catalog.lake.storage", storage),
    ];
    if let Some(w) = write {
        settings.push(("krishiv.catalog.lake.option.write", w));
    }
    let d = CatalogDeclarations::parse(
        settings.iter().copied(),
        DeclMode::Embedded,
        &[CatalogType::Unity],
        None,
    )?
    .catalogs
    .remove(0);
    let deps = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    UnityFactory.validate(&d, &deps)?;
    UnityFactory::build_with(
        &d,
        &deps,
        Arc::new(VendedCache::with_clock(Arc::new(VendedClock::default()))),
    )
}

/// `lake.db.t` as `catalog` loads it for the catalog's own caller, on `io`'s runtime.
fn loaded(catalog: &Arc<dyn CallerCatalog>, io: &LocalIo) -> Arc<dyn DeclaredTable> {
    io.handle()
        .block_on(catalog.load_declared(
            &CatalogCaller::server("lake"),
            &ident(&["db"], "t"),
            krishiv_plan::TableRead::Current,
            FORM,
        ))
        .unwrap()
        .unwrap()
        .table
        .unwrap()
}

/// The inputs of one query on `io`, its stores configured for the S3 stand-in when given.
fn inputs(io: &LocalIo, s3: Option<&S3Server>) -> ScanInputs {
    let config = match s3 {
        Some(s3) => {
            Config::from_pairs([
                ("fs.s3a.endpoint", s3.endpoint.as_str()),
                ("fs.s3a.region", "us-east-1"),
            ])
            .unwrap()
            .0
        }
        None => Config::new(),
    };
    let config = Arc::new(config);
    let stores = ScopedStores::new(Arc::clone(&config), Arc::clone(io.io().scheduler()), "/");
    ScanInputs::new(io.io(), io.paths(), config, 1, stores)
}

/// `table` opened as a scan (`write = false`) or as a write target, on `io`'s runtime.
fn open(
    table: &Arc<dyn DeclaredTable>,
    io: &LocalIo,
    s3: Option<&S3Server>,
    write: bool,
) -> Result<Arc<dyn TableProvider>, KrishivError> {
    let table = Arc::clone(table);
    let inputs = inputs(io, s3);
    io.handle().block_on(async move {
        if write {
            table.open_for_write(inputs).await
        } else {
            table.open(inputs).await
        }
    })
}

fn ops(asked: &Mutex<Vec<String>>) -> Vec<String> {
    asked.lock().unwrap().clone()
}

/// §5: a write target asks for `READ_WRITE` (a `READ` answer the scan holds never serves it), every request of
/// the write is signed with the vended write key, the commit lands in `_delta_log`, and a session reads the rows
/// back with a `READ` answer.
#[test]
fn an_external_delta_write_signs_with_the_read_write_answer() {
    let s3 = serve_s3();
    write_s3_table_at(&s3, true, "bucket/uc/t");
    let (server, asked) = uc("DELTA", "EXTERNAL", LOCATION);
    let catalog = built(&server, "vended", Some("true")).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let io = LocalIo::new(tmp.path()).unwrap();
    let table = loaded(&catalog, &io);
    assert!(ops(&asked).is_empty(), "nothing asked at load");

    let read = open(&table, &io, Some(&s3), false).unwrap();
    assert!(!read.capabilities().batch_write, "a scan never writes");
    assert_eq!(ops(&asked), ["READ"]);

    let target = open(&table, &io, Some(&s3), true).unwrap();
    assert!(target.capabilities().batch_write);
    assert_eq!(ops(&asked), ["READ", "READ_WRITE"]);
    s3.clear_seen();
    append_with(&*target, &[(3, "c"), (4, "d")], Some("uc6-write-1")).unwrap();
    let seen = s3.seen();
    assert!(
        seen.iter().any(|r| r.method == "PUT"
            && r.object
                .starts_with("bucket/uc/t/_delta_log/00000000000000000001.json")),
        "{seen:?}"
    );
    let signed: BTreeSet<Option<String>> = seen.iter().map(|r| r.key_id.clone()).collect();
    assert_eq!(signed, BTreeSet::from([Some(WRITE_KEY.to_owned())]));

    // A later scan of the same table reuses the held `READ` answer: nothing is asked again and its requests are
    // signed with the read key, never the write key.
    s3.clear_seen();
    let again = open(&table, &io, Some(&s3), false).unwrap();
    assert!(!again.capabilities().batch_write);
    let _ = again.scan().unwrap();
    assert_eq!(ops(&asked), ["READ", "READ_WRITE"]);
    assert_eq!(s3.key_ids(), BTreeSet::from([Some(READ_KEY.to_owned())]));

    // A session of its own (reads only): `READ`, never the write key.
    let (s, _clock) = session(&server, Some(&s3));
    s3.clear_seen();
    assert_eq!(ids(&s), vec![1, 2, 3, 4]);
    assert_eq!(s3.key_ids(), BTreeSet::from([Some(READ_KEY.to_owned())]));
    assert_eq!(ops(&asked), ["READ", "READ_WRITE", "READ"]);
}

/// Without `option.write` (or with `false`) a write target opens as a scan: `READ` only, no write capability, so
/// the write is refused for it, before any file.
#[test]
fn without_option_write_a_write_target_does_not_write() {
    let s3 = serve_s3();
    write_s3_table_at(&s3, true, "bucket/uc/t");
    let tmp = tempfile::tempdir().unwrap();
    let io = LocalIo::new(tmp.path()).unwrap();
    for write in [None, Some("false"), Some("FALSE")] {
        let (server, asked) = uc("DELTA", "EXTERNAL", LOCATION);
        let catalog = built(&server, "vended", write).unwrap();
        let target = open(&loaded(&catalog, &io), &io, Some(&s3), true).unwrap();
        assert!(!target.capabilities().batch_write, "{write:?}");
        assert_eq!(ops(&asked), ["READ"], "{write:?}");
        s3.clear_seen();
        let e = append_with(&*target, &[(3, "c")], Some("w")).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::UnsupportedFeatureTableOperation,
            "{e}"
        );
        assert!(s3.seen().iter().all(|r| r.method != "PUT"), "{write:?}");
    }
}

/// §5, §6: a managed table (UC-7), a table of no stated type, and Parquet and CSV tables are refused by name when
/// opened for a write, before any credential call; their reads are untouched.
#[test]
fn only_external_delta_tables_are_written() {
    let tmp = tempfile::tempdir().unwrap();
    let io = LocalIo::new(tmp.path()).unwrap();
    for (format, kind, what) in [
        ("DELTA", "MANAGED", "managed table"),
        ("DELTA", "managed", "managed table"),
        ("PARQUET", "EXTERNAL", "Parquet table"),
        ("CSV", "EXTERNAL", "CSV table"),
    ] {
        let (server, asked) = uc(format, kind, LOCATION);
        let catalog = built(&server, "vended", Some("true")).unwrap();
        let e = open(&loaded(&catalog, &io), &io, None, true).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::UnsupportedFeatureTableOperation,
            "{e}"
        );
        assert!(e.to_string().contains(what), "{e}");
        assert!(e.to_string().contains("`lake`.`db`.`t`"), "{e}");
        assert!(ops(&asked).is_empty(), "{format} {kind}");
    }
    // No `table_type` at all (UC always sends one; a server that does not is not trusted with a write).
    let table = format!(
        r#"{{"name": "t", "catalog_name": "lake", "schema_name": "db", "data_source_format": "DELTA",
            "storage_location": "{LOCATION}", "table_id": "id-1", "columns": [{}]}}"#,
        id_name()
    );
    let server = serve(move |r| match path(r) {
        "/api/2.1/unity-catalog/tables/lake.db.t" => Reply::Json(200, table.clone()),
        _ => Reply::Json(500, "{}".into()),
    });
    let catalog = built(&server, "vended", Some("true")).unwrap();
    let e = open(&loaded(&catalog, &io), &io, None, true).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation
    );
    assert!(
        e.to_string().contains("type the catalog does not give"),
        "{e}"
    );
}

/// `allowed-prefixes`: the write uses the query's own paths (no credential call), commits version 1 to the local
/// table's log, and a session reads the four rows back.
#[test]
fn an_allowed_prefixes_write_commits_to_the_local_log() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let file = write_rows(&dir);
    write_log(&dir, &file, PLAIN, "{}");
    let (server, asked) = uc("DELTA", "EXTERNAL", &url(&dir));
    let catalog = built(&server, "allowed-prefixes", Some("true")).unwrap();
    let io = LocalIo::new(tmp.path()).unwrap();
    let target = open(&loaded(&catalog, &io), &io, None, true).unwrap();
    append_with(&*target, &[(3, "c"), (4, "d")], Some("uc6-local")).unwrap();
    assert!(
        dir.join("_delta_log/00000000000000000001.json").exists(),
        "version 1 committed"
    );
    assert!(ops(&asked).is_empty());
    let (_s, s) = super::unity_read_tests::session("DELTA", &url(&dir), &id_name());
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.t"),
        pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, "d")])
    );
}

/// An `EXTERNAL` table whose log declares `catalogManaged` is not written: UC ratifies its commits, so a commit
/// to `_delta_log` by path would go around the catalog (the connector's refusal, §5).
#[test]
fn a_catalog_managed_external_table_is_not_written() {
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
    let (server, asked) = uc("DELTA", "EXTERNAL", &url(&dir));
    let catalog = built(&server, "allowed-prefixes", Some("true")).unwrap();
    let io = LocalIo::new(tmp.path()).unwrap();
    let e = open(&loaded(&catalog, &io), &io, None, true)
        .and_then(|target| append_with(&*target, &[(3, "c")], Some("uc6-cm")).map(drop))
        .unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation,
        "{e}"
    );
    assert!(e.to_string().contains("catalog-managed"), "{e}");
    assert!(!dir.join("_delta_log/00000000000000000001.json").exists());
    assert!(ops(&asked).is_empty());
}

/// `option.write` takes true or false only, refused at startup otherwise.
#[test]
fn option_write_takes_a_boolean() {
    let (server, _) = uc("DELTA", "EXTERNAL", LOCATION);
    let e = built(&server, "vended", Some("yes")).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivInvalidConfigValue);
    assert!(e.to_string().contains("option.write"), "{e}");
}
