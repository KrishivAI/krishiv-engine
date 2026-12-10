// SPDX-License-Identifier: Apache-2.0
//! `UNDROP` and `SHOW .. DROPPED` on a catalog without soft delete answer
//! `KRISHIV_CATALOG_SOFT_DELETE_UNSUPPORTED` naming the catalog, not a parse error.
#![cfg(test)]

use futures::executor::block_on;
use krishiv_common::error::ErrorClass;
use krishiv_session::Session;

fn refusal(s: &Session, sql: &str) -> krishiv_common::error::KrishivError {
    match block_on(s.sql(sql)) {
        Ok(_) => panic!("{sql} ran"),
        Err(e) => e,
    }
}

#[test]
fn a_catalog_without_soft_delete_refuses_by_class() {
    let s = Session::new().unwrap();
    for (sql, catalog, statement) in [
        ("UNDROP TABLE t", "spark_catalog", "UNDROP TABLE"),
        ("UNDROP TABLE main.s.t WITH ID 'x'", "main", "UNDROP TABLE"),
        ("UNDROP SCHEMA main.s", "main", "UNDROP SCHEMA"),
        ("UNDROP CATALOG main", "main", "UNDROP CATALOG"),
        (
            "SHOW TABLES DROPPED IN main.s",
            "main",
            "SHOW TABLES DROPPED",
        ),
        (
            "SHOW SCHEMAS DROPPED IN main",
            "main",
            "SHOW SCHEMAS DROPPED",
        ),
        (
            "SHOW CATALOGS DROPPED",
            "spark_catalog",
            "SHOW CATALOGS DROPPED",
        ),
    ] {
        let e = refusal(&s, sql);
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivCatalogSoftDeleteUnsupported,
            "{sql}: {e}"
        );
        let msg = e.to_string();
        assert!(
            msg.contains(catalog) && msg.contains(statement),
            "{sql}: {msg}"
        );
    }
}
