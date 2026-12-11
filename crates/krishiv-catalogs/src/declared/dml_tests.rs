// SPDX-License-Identifier: Apache-2.0
//! `DELETE`, `UPDATE` and `MERGE INTO` a declared Iceberg REST table through SQL (W1 step 3,
//! design `0.4-commit-protocol` §3, §12.3): the fake catalog of `write_tests.rs` applies each
//! commit, and the rows are read back. A `DELETE` the table takes whole from metadata commits
//! Iceberg's `delete` (Spark's `canDeleteWhere`); one it cannot (the test table's files carry
//! no column bounds, so no strict metric decides a filter) rewrites the files it touches.

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_session::Session;

use super::read_tests::{pairs, rows, session_with};
use super::tests::path;
use super::write_tests::catalog;
use crate::iceberg_rest::test_server::Server;

/// An embedded session with the writable declared catalog `lake` on `server`.
fn writable(server: &Server) -> Session {
    session_with(
        krishiv_session::catalog_decl::DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.lake.option.write", "true"),
        ],
        &[],
    )
}

fn run(s: &Session, sql: &str) -> Result<(), KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await }).map(|_| ())
}

/// The `operation` of each snapshot the catalog was sent, in order.
fn operations(server: &Server) -> Vec<String> {
    server
        .seen()
        .iter()
        .filter(|s| s.method == "POST" && path(s) == "/v1/namespaces/db/tables/t")
        .flat_map(|s| {
            let body: serde_json::Value = serde_json::from_str(&s.body).unwrap();
            body["updates"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|u| u["action"] == "add-snapshot")
                .map(|u| {
                    u["snapshot"]["summary"]["operation"]
                        .as_str()
                        .unwrap()
                        .to_owned()
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

fn read_back(s: &Session) -> Vec<(i64, String)> {
    rows(s, "SELECT id, name FROM lake.db.t ORDER BY id")
}

/// A `DELETE` without a condition takes every file whole: one `delete` commit, no file read or
/// written. One whose filter no strict metric decides rewrites the file it touches.
#[test]
fn delete_from_a_declared_table() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = writable(&server);
    run(&s, "DELETE FROM lake.db.t WHERE id >= 3").unwrap();
    assert_eq!(read_back(&s), pairs(&[(1, "a"), (2, "b")]));
    assert_eq!(operations(&server), ["overwrite"]);
    run(&s, "DELETE FROM lake.db.t").unwrap();
    assert_eq!(read_back(&s), pairs(&[]));
    assert_eq!(operations(&server), ["overwrite", "delete"]);
}

/// `UPDATE` and `MERGE INTO` rewrite the files they touch.
#[test]
fn update_and_merge_into_a_declared_table() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = writable(&server);
    run(&s, "UPDATE lake.db.t SET name = 'z' WHERE id = 1").unwrap();
    assert_eq!(read_back(&s), pairs(&[(1, "z"), (2, "b"), (3, "c")]));
    run(
        &s,
        "MERGE INTO lake.db.t t USING (SELECT 2L AS id, 'y' AS name) s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET name = s.name \
         WHEN NOT MATCHED THEN INSERT *",
    )
    .unwrap();
    assert_eq!(read_back(&s), pairs(&[(1, "z"), (2, "y"), (3, "c")]));
    assert_eq!(operations(&server).len(), 2);
}

/// A declared catalog without `option.write` has no row-level table: Spark's refusal of a v2
/// table without the capability.
#[test]
fn dml_into_a_read_only_declared_table_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let table = write_table(dir.path()).unwrap();
    let (server, _lake) = catalog(&table, &[]);
    let s = super::read_tests::session(&server, None);
    for sql in [
        "DELETE FROM lake.db.t WHERE id = 1",
        "UPDATE lake.db.t SET name = 'z'",
    ] {
        let e = run(&s, sql).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "UNSUPPORTED_FEATURE.TABLE_OPERATION",
            "{sql}: {e}"
        );
    }
    let e = run(&s, "DELETE FROM lake.db.missing WHERE id = 1").unwrap_err();
    assert_eq!(e.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND", "{e}");
}
