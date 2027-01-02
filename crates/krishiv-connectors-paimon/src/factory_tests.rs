// SPDX-License-Identifier: Apache-2.0
//! The declared `paimon` catalog: its settings, and a warehouse folder through SQL.
#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::path::Path;
use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::catalog_decl::{CatalogDecl, CatalogDeclarations, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{CatalogDeps, CatalogFactory, CatalogSetup};
use krishiv_session::{EngineRuntime, Session};
use krishiv_store::egress::{EgressPolicy, PrivateAddresses, ProviderEndpoints};

use crate::{PaimonFactory, PaimonFormat};

fn deps(mode: DeclMode, private: PrivateAddresses) -> CatalogDeps {
    CatalogDeps::new(
        mode,
        EgressPolicy::new(private, Vec::new(), ProviderEndpoints::default()),
    )
}

fn decl(uri: &str, extra: &[(&str, &str)]) -> CatalogDecl {
    let mut pairs = vec![
        ("krishiv.catalog.lake.type", "paimon"),
        ("krishiv.catalog.lake.uri", uri),
    ];
    pairs.extend_from_slice(extra);
    CatalogDeclarations::parse(pairs, DeclMode::Embedded, &[CatalogType::Paimon], None)
        .unwrap()
        .catalogs
        .remove(0)
}

fn class(error: &KrishivError) -> &str {
    error.error_class().name()
}

/// A session whose catalog `lake` is the warehouse folder `root`.
fn session(root: &Path, write: bool) -> Session {
    let setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(PaimonFactory))
        .setting("krishiv.catalog.lake.type", "paimon")
        .setting("krishiv.catalog.lake.uri", root.to_str().unwrap())
        .setting(
            "krishiv.catalog.lake.option.write",
            if write { "true" } else { "false" },
        );
    let runtime = EngineRuntime::builder()
        .catalogs(setup)
        .table_format(Arc::new(PaimonFormat))
        .build()
        .unwrap();
    Session::builder().runtime(runtime).build().unwrap()
}

fn rows(s: &Session, sql: &str) -> Result<usize, KrishivError> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })?;
    Ok(batches.iter().map(arrow_array::RecordBatch::num_rows).sum())
}

fn refused(s: &Session, sql: &str) -> String {
    let error = rows(s, sql).unwrap_err();
    class(&error).to_owned()
}

#[test]
fn settings_that_do_not_fit_are_refused_by_name() {
    let deps = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    for (key, extra) in [
        (
            "warehouse",
            vec![("krishiv.catalog.lake.warehouse", "/other")],
        ),
        ("storage", vec![("krishiv.catalog.lake.storage", "vended")]),
        (
            "auth",
            vec![
                ("krishiv.catalog.lake.auth", "token"),
                ("krishiv.catalog.lake.token", "env:PAIMON_KEY"),
            ],
        ),
    ] {
        let error = PaimonFactory
            .validate(&decl("/data", &extra), &deps)
            .unwrap_err();
        assert_eq!(class(&error), "KRISHIV_INVALID_CONFIG_VALUE", "{error}");
        let key = format!("krishiv.catalog.lake.{key}");
        assert!(error.to_string().contains(&key), "{key}: {error}");
    }
    PaimonFactory.validate(&decl("/data", &[]), &deps).unwrap();
}

#[test]
fn a_warehouse_needs_the_runtimes_stores() {
    let deps = deps(DeclMode::Embedded, PrivateAddresses::Allow);
    let error = PaimonFactory.build(&decl("/data", &[]), &deps).unwrap_err();
    assert!(error.to_string().contains("opens no storage"), "{error}");
}

#[test]
fn sql_creates_lists_and_drops_databases_and_tables() {
    let temp = tempfile::tempdir().unwrap();
    let s = session(temp.path(), true);
    rows(&s, "CREATE SCHEMA lake.d").unwrap();
    assert_eq!(refused(&s, "CREATE SCHEMA lake.d"), "SCHEMA_ALREADY_EXISTS");
    rows(&s, "CREATE SCHEMA IF NOT EXISTS lake.d").unwrap();
    assert_eq!(rows(&s, "SHOW SCHEMAS IN lake").unwrap(), 1);

    let create = "lake.d.t (k INT NOT NULL, v STRING, p STRING) USING paimon \
                  PARTITIONED BY (p) TBLPROPERTIES ('bucket' = '-1')";
    rows(&s, &format!("CREATE TABLE {create}")).unwrap();
    assert!(temp.path().join("d.db/t/schema/schema-0").is_file());
    assert_eq!(
        refused(&s, &format!("CREATE TABLE {create}")),
        "TABLE_OR_VIEW_ALREADY_EXISTS"
    );
    rows(&s, &format!("CREATE TABLE IF NOT EXISTS {create}")).unwrap();
    assert_eq!(rows(&s, "SHOW TABLES IN lake.d").unwrap(), 1);

    assert_eq!(refused(&s, "DROP SCHEMA lake.d"), "SCHEMA_NOT_EMPTY");
    rows(&s, "DROP TABLE lake.d.t").unwrap();
    assert!(!temp.path().join("d.db/t/schema/schema-0").exists());
    assert_eq!(
        refused(&s, "DROP TABLE lake.d.t"),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    rows(&s, "DROP TABLE IF EXISTS lake.d.t").unwrap();
    rows(&s, "DROP SCHEMA lake.d").unwrap();
    assert_eq!(rows(&s, "SHOW SCHEMAS IN lake").unwrap(), 0);
}

#[test]
fn cascade_drops_the_tables_too() {
    let temp = tempfile::tempdir().unwrap();
    let s = session(temp.path(), true);
    rows(&s, "CREATE SCHEMA lake.d").unwrap();
    rows(&s, "CREATE TABLE lake.d.t (k INT) USING paimon").unwrap();
    rows(&s, "DROP SCHEMA lake.d CASCADE").unwrap();
    assert_eq!(rows(&s, "SHOW SCHEMAS IN lake").unwrap(), 0);
}

#[test]
fn what_a_warehouse_cannot_keep_is_refused() {
    let temp = tempfile::tempdir().unwrap();
    let s = session(temp.path(), true);
    rows(&s, "CREATE SCHEMA lake.d").unwrap();
    for sql in [
        "CREATE SCHEMA lake.e COMMENT 'c'",
        "CREATE SCHEMA lake.e LOCATION '/elsewhere'",
        "CREATE TABLE lake.d.t (k INT) USING parquet",
        "CREATE TABLE lake.d.t (k INT) USING paimon LOCATION '/elsewhere'",
    ] {
        assert_eq!(refused(&s, sql), "KRISHIV_UNSUPPORTED_FEATURE", "{sql}");
    }
    assert_eq!(rows(&s, "SHOW SCHEMAS IN lake").unwrap(), 1);
    assert_eq!(rows(&s, "SHOW TABLES IN lake.d").unwrap(), 0);
}

#[test]
fn a_catalog_is_read_only_until_told_otherwise() {
    let temp = tempfile::tempdir().unwrap();
    let s = session(temp.path(), false);
    assert!(rows(&s, "CREATE SCHEMA lake.d").is_err());
    assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 0);
}

#[test]
fn rows_go_in_and_come_out_by_the_catalogs_names() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path(), true);
    for sql in [
        "CREATE SCHEMA lake.db",
        "CREATE TABLE lake.db.t (id INT, name STRING) USING paimon",
        "INSERT INTO lake.db.t VALUES (1, 'a'), (2, 'b')",
        "INSERT INTO lake.db.t VALUES (3, 'c')",
    ] {
        rows(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(rows(&s, "SELECT * FROM lake.db.t").unwrap(), 3);
    assert_eq!(
        rows(&s, "SELECT name FROM lake.db.t WHERE id = 3").unwrap(),
        1
    );
    rows(&s, "INSERT OVERWRITE lake.db.t VALUES (9, 'z')").unwrap();
    assert_eq!(rows(&s, "SELECT * FROM lake.db.t").unwrap(), 1);

    // The same rows for a session that may only read; its INSERT changes nothing.
    let reader = session(dir.path(), false);
    assert_eq!(rows(&reader, "SELECT * FROM lake.db.t").unwrap(), 1);
    rows(&reader, "INSERT INTO lake.db.t VALUES (1, 'a')").unwrap_err();
    assert_eq!(rows(&reader, "SELECT * FROM lake.db.t").unwrap(), 1);
}

#[test]
fn a_write_to_a_branch_is_refused_and_leaves_the_table_alone() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path(), true);
    for sql in [
        "CREATE SCHEMA lake.db",
        "CREATE TABLE lake.db.t (id INT) USING paimon",
        "INSERT INTO lake.db.t VALUES (1)",
    ] {
        rows(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let more = block_on(s.sql("SELECT 2 AS id")).unwrap();
    let write = more
        .write()
        .option("branch", "dev")
        .insert_into("lake.db.t");
    let error = block_on(write).unwrap_err();
    assert_eq!(class(&error), "KRISHIV_UNSUPPORTED_FEATURE", "{error}");
    assert_eq!(rows(&s, "SELECT * FROM lake.db.t").unwrap(), 1);
}

#[cfg(unix)]
#[test]
fn a_warehouse_behind_a_link_opens() {
    let dir = tempfile::tempdir().unwrap();
    let real = dir.path().join("real");
    std::fs::create_dir(&real).unwrap();
    let link = dir.path().join("link");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let s = session(&link, true);
    for sql in [
        "CREATE SCHEMA lake.db",
        "CREATE TABLE lake.db.t (id INT) USING paimon",
        "INSERT INTO lake.db.t VALUES (1)",
    ] {
        rows(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(rows(&s, "SELECT * FROM lake.db.t").unwrap(), 1);
    assert!(real.join("db.db").join("t").is_dir());
}

#[test]
fn an_insert_by_the_catalogs_name_keeps_the_declared_lengths() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path(), true);
    for sql in [
        "CREATE SCHEMA lake.db",
        "CREATE TABLE lake.db.t (c CHAR(3), v VARCHAR(2)) USING paimon",
        "INSERT INTO lake.db.t VALUES ('a', 'bb')",
    ] {
        rows(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for sql in [
        "INSERT INTO lake.db.t VALUES ('abcd', 'b')",
        "INSERT INTO lake.db.t VALUES ('a', 'bbb')",
    ] {
        assert_eq!(refused(&s, sql), "EXCEED_LIMIT_LENGTH", "{sql}");
    }
    assert_eq!(
        rows(&s, "SELECT * FROM lake.db.t WHERE length(c) = 3").unwrap(),
        1
    );
}

#[test]
fn not_null_is_kept_on_columns_and_struct_fields() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path(), true);
    for sql in [
        "CREATE SCHEMA lake.db",
        "CREATE TABLE lake.db.t (v INT NOT NULL, s STRUCT<x: INT NOT NULL>) USING paimon",
        "INSERT INTO lake.db.t VALUES (1, named_struct('x', 2))",
    ] {
        rows(&s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for sql in [
        "INSERT INTO lake.db.t VALUES (CAST(NULL AS INT), named_struct('x', 2))",
        "INSERT INTO lake.db.t VALUES (1, named_struct('x', CAST(NULL AS INT)))",
    ] {
        rows(&s, sql).unwrap_err();
    }
    assert_eq!(rows(&s, "SELECT * FROM lake.db.t").unwrap(), 1);
}
