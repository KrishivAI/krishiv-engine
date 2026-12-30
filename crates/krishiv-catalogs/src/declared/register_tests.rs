// SPDX-License-Identifier: Apache-2.0
//! `CALL cat.system.register_table(..)` against a declared Iceberg REST catalog: the request, the
//! result row, each refusal of the catalog, a lost answer, and server mode's confinement.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use krishiv_common::error::ErrorClass;
use krishiv_connectors_iceberg::testing::{WrittenTable, write_table};
use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;

use super::call_tests::{call, lake_session, result_row};
use super::read_tests::{pairs, rows, session_with};
use super::tests::path;
use crate::iceberg_rest::test_server::{Reply, Seen, Server, serve};

const REGISTER: &str = "/v1/namespaces/db/register";

fn error(status: u16, kind: &str) -> Reply {
    Reply::Json(
        status,
        format!(r#"{{"error": {{"message": "no", "type": "{kind}", "code": {status}}}}}"#),
    )
}

/// A REST catalog that registers `db.r` as `table`, or answers `refusal` to every register.
fn catalog(table: &WrittenTable, refusal: Option<(u16, &'static str)>) -> Server {
    let body = serde_json::json!({
        "metadata-location": table.metadata_location,
        "metadata": table.metadata,
        "config": {},
    })
    .to_string();
    let registered = Arc::new(AtomicBool::new(false));
    serve(move |r: &Seen| match (r.method.as_str(), path(r)) {
        (_, "/v1/config") => Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into()),
        ("POST", REGISTER) => match refusal {
            Some((status, kind)) => error(status, kind),
            None => {
                registered.store(true, Ordering::SeqCst);
                Reply::Json(200, body.clone())
            }
        },
        ("GET", "/v1/namespaces/db/tables/r") if registered.load(Ordering::SeqCst) => {
            Reply::Json(200, body.clone())
        }
        _ => error(404, "NoSuchTableException"),
    })
}

fn posts(server: &Server) -> Vec<Seen> {
    server
        .seen()
        .into_iter()
        .filter(|r| r.method == "POST")
        .collect()
}

fn sql(file: &str) -> String {
    format!("CALL lake.system.register_table(table => 'lake.db.r', metadata_file => '{file}')")
}

/// A server-mode session that may read only under `root`.
fn confined(server: &Server, root: &Path) -> Session {
    let root = root.display().to_string();
    session_with(
        DeclMode::Server,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.allowInsecure", "true"),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.lake.option.write", "true"),
        ],
        &[("krishiv.io.local.allowedRoots", root.as_str())],
    )
}

/// The result row of a table with two appends: three rows in two data files.
fn expected(table: &WrittenTable) -> Vec<(String, i64)> {
    vec![
        (
            "current_snapshot_id".to_owned(),
            *table.snapshots.last().unwrap(),
        ),
        ("total_records_count".to_owned(), 3),
        ("total_data_files_count".to_owned(), 2),
    ]
}

#[test]
fn a_registered_table_answers_its_totals_and_reads() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = catalog(&table, None);
    let s = lake_session(&server, true);
    assert_eq!(
        result_row(&s, &sql(&table.metadata_location)),
        expected(&table)
    );

    let sent = posts(&server);
    assert_eq!(sent.len(), 1);
    assert_eq!(path(&sent[0]), REGISTER);
    let body: serde_json::Value = serde_json::from_slice(sent[0].body.as_bytes()).unwrap();
    assert_eq!(
        body,
        serde_json::json!({"name": "r", "metadata-location": table.metadata_location})
    );

    let mut read = rows(&s, "SELECT id, name FROM lake.db.r");
    read.sort();
    assert_eq!(read, pairs(&[(1, "a"), (2, "b"), (3, "c")]));
}

/// A name the catalog had no table for resolves right after the registration, in the same session.
#[test]
fn a_missing_name_resolves_after_the_registration() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = catalog(&table, None);
    let s = lake_session(&server, true);
    let e = call(&s, "SELECT id FROM lake.db.r");
    assert_eq!(e.error_class(), ErrorClass::TableOrViewNotFound, "{e}");
    assert_eq!(
        result_row(&s, &sql(&table.metadata_location)),
        expected(&table)
    );
    let mut read = rows(&s, "SELECT id, name FROM lake.db.r");
    read.sort();
    assert_eq!(read, pairs(&[(1, "a"), (2, "b"), (3, "c")]));
}

/// The result row is the register answer's: a caller whom the catalog gives nothing on the new table
/// still gets it, since the registration has landed.
#[test]
fn the_row_comes_from_the_register_answer() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let body =
        serde_json::json!({"metadata-location": table.metadata_location, "metadata": table.metadata})
            .to_string();
    let server = serve(move |r: &Seen| match (r.method.as_str(), path(r)) {
        (_, "/v1/config") => Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into()),
        ("POST", REGISTER) => Reply::Json(200, body.clone()),
        _ => error(403, "ForbiddenException"),
    });
    let s = lake_session(&server, true);
    assert_eq!(
        result_row(&s, &sql(&table.metadata_location)),
        expected(&table)
    );
    assert!(!server.seen().iter().any(|r| path(r).ends_with("/tables/r")));
}

/// Each answer of the catalog has its class, and no answer is followed by a second request: a 5xx
/// may have registered the table.
#[test]
fn each_refusal_has_its_class_and_is_sent_once() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    for (status, kind, class) in [
        (
            409,
            "AlreadyExistsException",
            ErrorClass::TableOrViewAlreadyExists,
        ),
        (404, "NoSuchNamespaceException", ErrorClass::SchemaNotFound),
        (
            500,
            "InternalServerError",
            ErrorClass::KrishivIcebergCommitStateUnknown,
        ),
        (
            503,
            "ServiceUnavailableException",
            ErrorClass::KrishivIcebergCommitStateUnknown,
        ),
    ] {
        let server = catalog(&table, Some((status, kind)));
        let s = lake_session(&server, true);
        let e = call(&s, &sql(&table.metadata_location));
        assert_eq!(e.error_class(), class, "{status}: {e}");
        assert_eq!(posts(&server).len(), 1, "{status}");
    }
}

#[test]
fn a_read_only_catalog_and_an_empty_file_send_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let server = catalog(&table, None);
    let e = call(
        &lake_session(&server, false),
        &sql(&table.metadata_location),
    );
    assert!(e.to_string().contains("read-only"), "{e}");

    let e = call(&lake_session(&server, true), &sql(""));
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergProcedureArgument,
        "{e}"
    );
    assert!(
        e.to_string()
            .contains("Cannot handle an empty argument metadata_file"),
        "{e}"
    );
    assert!(posts(&server).is_empty());
}

/// In server mode the metadata file and every path it names lie in the allowed roots before the
/// catalog is asked to register it.
#[test]
fn server_mode_registers_only_inside_the_allowed_roots() {
    let dir = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();

    let server = catalog(&table, None);
    let e = call(
        &confined(&server, other.path()),
        &sql(&table.metadata_location),
    );
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogLocationRefused,
        "{e}"
    );
    assert!(posts(&server).is_empty(), "nothing is registered");

    let server = catalog(&table, None);
    assert_eq!(
        result_row(
            &confined(&server, dir.path()),
            &sql(&table.metadata_location)
        ),
        expected(&table)
    );
}

/// A metadata file inside the allowed root whose table lies outside it is refused.
#[test]
fn server_mode_refuses_a_file_that_points_outside_the_roots() {
    let dir = tempfile::tempdir().unwrap();
    let allowed = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let copy = allowed.path().join("v9.metadata.json");
    std::fs::write(&copy, table.metadata.to_string()).unwrap();
    let server = catalog(&table, None);
    let e = call(
        &confined(&server, allowed.path()),
        &sql(&format!("file://{}", copy.display())),
    );
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogLocationRefused,
        "{e}"
    );
    assert!(posts(&server).is_empty(), "nothing is registered");
}
