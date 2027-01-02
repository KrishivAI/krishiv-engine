// SPDX-License-Identifier: Apache-2.0
//! Namespace and table DDL on a declared Iceberg REST catalog over real loopback HTTP: a fake
//! server answers each request with success or an Iceberg error type, and each SQL statement
//! gives Spark's result or error class.

use futures::executor::block_on;
use krishiv_plan::analyzer::{CreateMode, NamespaceInfo, TableColumn, TableInfo};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::{CatalogCaller, CatalogFactory as _};
use krishiv_store::egress::PrivateAddresses;
use krishiv_types::DataType;

use super::tests::{FORM, decl, deps, ident};
use crate::iceberg_rest::test_server::{Reply, Seen, Server, serve};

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

/// An answer that says nothing was changed leaves the epoch and the cached table; a change, a failed request and a
/// cached table that is gone move the epoch.
#[test]
fn the_epoch_moves_only_when_something_changed() {
    let dir = tempfile::tempdir().unwrap();
    let table = krishiv_connectors_iceberg::testing::write_table(dir.path()).unwrap();
    let load = format!(
        r#"{{"metadata-location": {}, "metadata": {}, "config": {{}}}}"#,
        serde_json::Value::String(table.metadata_location.clone()),
        table.metadata
    );
    let server = serve(move |r: &Seen| {
        let text = format!("{} {}", r.target, r.body);
        if r.target.starts_with("/v1/config") {
            Reply::Json(200, r#"{"defaults":{},"overrides":{}}"#.into())
        } else if r.method == "GET" {
            Reply::Json(200, load.clone())
        } else if text.contains("gone") {
            error(404, "NoSuchTableException")
        } else if text.contains("full") {
            error(409, "NamespaceNotEmptyException")
        } else if text.contains("dup") {
            error(409, "AlreadyExistsException")
        } else if text.contains("broken") {
            error(500, "ServerError")
        } else {
            Reply::Json(200, "{}".into())
        }
    });
    let c = super::IcebergRestFactory
        .build(
            &decl(
                &[
                    ("krishiv.catalog.lake.type", "iceberg-rest"),
                    ("krishiv.catalog.lake.uri", server.base.as_str()),
                    ("krishiv.catalog.lake.option.write", "true"),
                ],
                DeclMode::Embedded,
            ),
            &deps(DeclMode::Embedded, PrivateAddresses::Allow),
        )
        .unwrap();
    let w = c.as_write().unwrap();
    let who = CatalogCaller::server("lake");
    let moved = |what: &str, change: &dyn Fn(), by: u64| {
        let before = c.epoch();
        change();
        assert_eq!(c.epoch() - before, by, "{what}");
    };
    let create_schema = |name: &str| {
        block_on(w.create_namespace(&who, &[name.to_owned()], NamespaceInfo::default())).is_ok()
    };
    let drop_schema =
        |name: &str| block_on(w.drop_namespace(&who, &[name.to_owned()], true)).is_ok();
    let create = |name: &str, mode| {
        let columns = vec![TableColumn::new("a", DataType::Integer, true)];
        block_on(w.create_table(&who, TableInfo::new(ident(&["db"], name), columns), mode)).ok()
    };
    let drop_table = |name: &str| block_on(w.drop_table(&who, &ident(&["db"], name), false)).ok();
    let cache = |name: &str| {
        let t = ident(&["db"], name);
        let found = block_on(c.load_table(&who, &t, krishiv_plan::TableRead::Current, FORM));
        assert!(found.unwrap().is_some());
    };
    let gets = || server.seen().iter().filter(|s| s.method == "GET").count();

    moved("a new schema", &|| assert!(create_schema("new")), 1);
    moved(
        "a schema that exists",
        &|| assert!(!create_schema("dup")),
        0,
    );
    moved(
        "a request that failed",
        &|| assert!(!create_schema("broken")),
        1,
    );
    moved("a schema with tables", &|| assert!(!drop_schema("full")), 0);
    moved(
        "a schema that is gone",
        &|| assert!(!drop_schema("gone")),
        0,
    );
    moved("a dropped schema", &|| assert!(drop_schema("new")), 1);

    cache("dup");
    let asked = gets();
    moved(
        "a table that exists",
        &|| {
            assert_eq!(create("dup", CreateMode::ErrorIfExists), None);
            assert_eq!(create("dup", CreateMode::IgnoreIfExists), Some(false));
        },
        0,
    );
    cache("dup");
    assert_eq!(gets(), asked, "the cached table was kept");
    moved(
        "a new table",
        &|| assert_eq!(create("t", CreateMode::ErrorIfExists), Some(true)),
        1,
    );

    moved(
        "a table nobody had",
        &|| assert_eq!(drop_table("gone"), Some(false)),
        0,
    );
    cache("gone");
    let asked = gets();
    moved(
        "a cached table that is gone",
        &|| assert_eq!(drop_table("gone"), Some(false)),
        1,
    );
    cache("gone");
    assert_eq!(gets(), asked + 1, "the cached table was dropped");
    moved(
        "a dropped table",
        &|| assert_eq!(drop_table("t"), Some(true)),
        1,
    );
}
