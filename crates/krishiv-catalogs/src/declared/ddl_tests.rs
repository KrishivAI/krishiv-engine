// SPDX-License-Identifier: Apache-2.0
//! Namespace and table DDL on a declared Iceberg REST catalog over real loopback HTTP: a fake
//! server answers each request with success or an Iceberg error type, and each SQL statement
//! gives Spark's result or error class.

use crate::iceberg_rest::test_server::{Reply, Seen, Server, serve};
use krishiv_session::catalog_decl::DeclMode;

fn error(status: u16, kind: &str) -> Reply {
    Reply::Json(
        status,
        format!(r#"{{"error":{{"type":"{kind}","message":"m","code":{status}}}}}"#),
    )
}

/// The namespace or table name picks the answer: `gone`, `full` or `dup`.
fn fake() -> Server {
    serve(|r: &Seen| {
        if r.target.starts_with("/v1/config") {
            return Reply::Json(200, r#"{"defaults":{},"overrides":{}}"#.into());
        }
        let text = format!("{} {}", r.target, r.body);
        if r.method == "GET" {
            return error(404, "NoSuchTableException");
        }
        if text.contains("gone") {
            error(404, "NoSuchNamespaceException")
        } else if text.contains("full") {
            error(409, "NamespaceNotEmptyException")
        } else if text.contains("dup") {
            error(409, "AlreadyExistsException")
        } else {
            Reply::Json(200, "{}".into())
        }
    })
}

#[test]
fn ddl_statements_give_sparks_results_and_errors() {
    let server = fake();
    let s = super::read_tests::session_with(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", server.base.as_str()),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.lake.option.write", "true"),
        ],
        &[],
    );
    let run = |sql: &str| {
        futures::executor::block_on(async { s.sql(sql).await?.collect().await })
            .map(drop)
            .map_err(|e| e.to_string())
    };
    let ok = [
        "CREATE SCHEMA lake.db COMMENT 'c' LOCATION 's3://b/db'",
        "CREATE SCHEMA IF NOT EXISTS lake.dup",
        "ALTER SCHEMA lake.db SET DBPROPERTIES ('k' = 'v')",
        "DROP SCHEMA lake.db",
        "DROP SCHEMA lake.db CASCADE",
        "DROP SCHEMA IF EXISTS lake.gone",
        "CREATE TABLE lake.db.t (a BOOLEAN, b TINYINT, c SMALLINT, d INT, e BIGINT, f FLOAT, \
         g DOUBLE, h STRING NOT NULL, i BINARY, j DATE, k TIMESTAMP, l TIMESTAMP_NTZ, \
         m DECIMAL(10,2), n ARRAY<INT>, o MAP<STRING, INT>, p STRUCT<x: INT COMMENT 'x'>) \
         USING iceberg PARTITIONED BY (d) COMMENT 'c' LOCATION 's3://b/db/t'",
        "CREATE TABLE lake.db.t2 (a INT) USING parquet",
        "CREATE TABLE IF NOT EXISTS lake.db.dup (a INT) USING iceberg",
        "DROP TABLE lake.db.t",
        "DROP TABLE lake.db.t PURGE",
        "DROP TABLE IF EXISTS lake.db.gone",
    ];
    for sql in ok {
        assert_eq!(run(sql), Ok(()), "{sql}");
    }
    let errors = [
        ("CREATE SCHEMA lake.dup", "SCHEMA_ALREADY_EXISTS"),
        ("CREATE SCHEMA lake.gone", "SCHEMA_NOT_FOUND"),
        (
            "ALTER SCHEMA lake.gone SET DBPROPERTIES ('k' = 'v')",
            "SCHEMA_NOT_FOUND",
        ),
        ("DROP SCHEMA lake.full", "SCHEMA_NOT_EMPTY"),
        ("DROP SCHEMA lake.gone", "SCHEMA_NOT_FOUND"),
        (
            "CREATE TABLE lake.db.dup (a INT) USING iceberg",
            "TABLE_OR_VIEW_ALREADY_EXISTS",
        ),
        (
            "CREATE TABLE lake.gone.t (a INT) USING iceberg",
            "SCHEMA_NOT_FOUND",
        ),
        ("CREATE TABLE lake.db.t (a INT) USING csv", "USING csv"),
        ("DROP TABLE lake.db.gone", "TABLE_OR_VIEW_NOT_FOUND"),
    ];
    for (sql, class) in errors {
        let got = run(sql);
        assert!(
            got.as_ref().is_err_and(|e| e.contains(class)),
            "{sql}: {got:?}"
        );
    }
}
