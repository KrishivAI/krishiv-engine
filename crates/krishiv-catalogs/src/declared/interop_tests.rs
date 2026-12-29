// SPDX-License-Identifier: Apache-2.0
//! The writing half of the DDL and `MERGE` interop run with Spark on a real Iceberg REST server. Runs only when
//! `KRISHIV_ICEBERG_REST_INTEROP_URL` names one; `tests/scripts/iceberg_rest_ddl_interop.sh` starts
//! it, runs this, and has Spark check what is left in the catalog.

use futures::executor::block_on;
use krishiv_session::catalog_decl::DeclMode;

use super::read_tests::{pairs, rows, session_with};

#[test]
fn krishiv_ddl_on_a_real_server_for_spark_to_check() {
    let Ok(uri) = std::env::var("KRISHIV_ICEBERG_REST_INTEROP_URL") else {
        return;
    };
    let s = session_with(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", uri.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.lake.option.write", "true"),
        ],
        &[],
    );
    for sql in [
        "CREATE SCHEMA lake.interop COMMENT 'made by krishiv'",
        "ALTER SCHEMA lake.interop SET PROPERTIES ('k' = 'v')",
        "CREATE TABLE lake.interop.t (id BIGINT, name STRING) PARTITIONED BY (name) \
         COMMENT 'a table' TBLPROPERTIES ('a' = '1')",
        "INSERT INTO lake.interop.t VALUES (1, 'a'), (2, 'b')",
        "CREATE TABLE lake.interop.emptied (id BIGINT)",
        "INSERT INTO lake.interop.emptied VALUES (1)",
        "TRUNCATE TABLE lake.interop.emptied",
        "CREATE TABLE lake.interop.gone (id BIGINT)",
        "DROP TABLE lake.interop.gone",
        "CREATE SCHEMA lake.dropped",
        "DROP SCHEMA lake.dropped",
        // All three clauses: id 1 updated, id 2 deleted, id 4 inserted, id 3 kept.
        "CREATE TABLE lake.interop.merged (id BIGINT, name STRING)",
        "INSERT INTO lake.interop.merged VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        "MERGE INTO lake.interop.merged AS d \
         USING (SELECT * FROM VALUES (1, 'm'), (2, 'd'), (4, 'n') AS v(id, name)) AS s ON d.id = s.id \
         WHEN MATCHED AND s.name = 'd' THEN DELETE \
         WHEN MATCHED THEN UPDATE SET name = s.name \
         WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id, s.name)",
    ] {
        block_on(async { s.sql(sql).await?.collect().await })
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.interop.merged ORDER BY id"),
        pairs(&[(1, "m"), (3, "c"), (4, "n")])
    );
}
