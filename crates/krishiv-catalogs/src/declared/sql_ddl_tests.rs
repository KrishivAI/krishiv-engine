// SPDX-License-Identifier: Apache-2.0
//! DDL on a declared `sql` catalog with `option.write = true` (`ice-sql-4`), through SQL, over a catalog file in a
//! temporary directory. The failures of a create are made with SQLite triggers, as in `sql_write_tests`.

use std::collections::BTreeMap;
use std::path::Path;

use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;
use rusqlite::Connection;

use super::read_tests::{pairs, rows};
use super::sql_tests::{class, ns, run, session, uri};
use crate::iceberg_sql::IcebergSqlCatalog;
use crate::s3_test_server::serve_s3;

const CREATE: &str = "CREATE TABLE lake.db.t (id BIGINT, name STRING) USING iceberg";
const READ: &str = "SELECT id, name FROM lake.db.t ORDER BY id";

/// A session over `dir/catalog.db` that writes, with `warehouse` when given.
pub(super) fn lake(dir: &Path, warehouse: Option<&str>) -> Session {
    let u = uri(dir);
    let mut settings = vec![
        ("krishiv.catalog.lake.type", "sql"),
        ("krishiv.catalog.lake.uri", u.as_str()),
        ("krishiv.catalog.lake.option.write", "true"),
    ];
    settings.extend(warehouse.map(|w| ("krishiv.catalog.lake.warehouse", w)));
    session(DeclMode::Embedded, &settings, &[])
}

pub(super) fn warehouse(dir: &Path) -> String {
    format!("file://{}/wh", dir.display())
}

/// The catalog file, as PyIceberg opens it.
fn file(dir: &Path) -> IcebergSqlCatalog {
    IcebergSqlCatalog::open("lake", "lake", &dir.join("catalog.db")).unwrap()
}

/// Where the current metadata file of `namespace.table` is.
pub(super) fn metadata(dir: &Path, namespace: &[&str], table: &str) -> String {
    file(dir)
        .load_table(&ns(namespace), table)
        .unwrap()
        .metadata_location
        .unwrap()
}

fn on_disk(location: &str) -> &Path {
    Path::new(location.strip_prefix("file://").unwrap_or(location))
}

fn ok(s: &Session, sql: &str) {
    let ran = run(s, sql).map(|_| ()).map_err(|e| e.to_string());
    assert_eq!(ran, Ok(()), "{sql}");
}

fn fails(s: &Session, sql: &str) -> &'static str {
    let ran = run(s, sql);
    assert!(ran.is_err(), "{sql}: expected an error");
    class(&ran.unwrap_err())
}

/// The files of the first metadata of a table `db.t` in the warehouse of `dir`.
fn first_metadata(dir: &Path) -> usize {
    std::fs::read_dir(dir.join("wh/db/t/metadata")).map_or(0, Iterator::count)
}

#[test]
fn a_created_table_takes_rows_and_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let wh = warehouse(dir.path());
    let s = lake(dir.path(), Some(&format!("{wh}/")));
    ok(&s, "CREATE SCHEMA lake.db");
    ok(&s, CREATE);
    let first = metadata(dir.path(), &["db"], "t");
    assert!(
        first.starts_with(&format!("{wh}/db/t/metadata/00000-")),
        "{first}"
    );
    ok(&s, "INSERT INTO lake.db.t VALUES (1, 'a'), (2, 'b')");
    assert_eq!(rows(&s, READ), pairs(&[(1, "a"), (2, "b")]));

    assert_eq!(fails(&s, CREATE), "TABLE_OR_VIEW_ALREADY_EXISTS");
    ok(
        &s,
        "CREATE TABLE IF NOT EXISTS lake.db.t (x INT) USING iceberg",
    );
    assert_eq!(rows(&s, READ).len(), 2);

    ok(&s, "DROP TABLE lake.db.t");
    // The row only: the files stay, as in Spark without PURGE.
    assert!(on_disk(&first).exists());
    assert_eq!(fails(&s, "DROP TABLE lake.db.t"), "TABLE_OR_VIEW_NOT_FOUND");
    ok(&s, "DROP TABLE IF EXISTS lake.db.t");
}

#[test]
fn names_keep_their_case_and_schemas_nest() {
    let dir = tempfile::tempdir().unwrap();
    let wh = warehouse(dir.path());
    let s = lake(dir.path(), Some(&wh));
    ok(&s, "CREATE SCHEMA lake.Sales.eu");
    ok(
        &s,
        "CREATE TABLE lake.Sales.eu.Orders (id BIGINT, name STRING) USING iceberg",
    );
    let at = metadata(dir.path(), &["Sales", "eu"], "Orders");
    assert!(
        at.starts_with(&format!("{wh}/Sales/eu/Orders/metadata/")),
        "{at}"
    );
    ok(&s, "INSERT INTO lake.Sales.eu.Orders VALUES (1, 'a')");
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.Sales.eu.Orders"),
        pairs(&[(1, "a")])
    );
    for sql in ["DROP SCHEMA lake.Sales", "DROP SCHEMA lake.Sales CASCADE"] {
        assert_eq!(fails(&s, sql), "SCHEMA_NOT_EMPTY", "{sql}");
    }
}

#[test]
fn schemas_are_created_with_their_properties_and_dropped_when_empty() {
    let dir = tempfile::tempdir().unwrap();
    let wh = warehouse(dir.path());
    let s = lake(dir.path(), Some(&wh));
    ok(
        &s,
        "CREATE SCHEMA lake.db COMMENT 'new' LOCATION 'file:///elsewhere' WITH DBPROPERTIES ('team' = 'a')",
    );
    let user = std::env::var("USER").unwrap_or_else(|_| "krishiv".to_owned());
    let expected: BTreeMap<String, String> = [
        ("comment", "new"),
        ("location", "file:///elsewhere"),
        ("owner", user.as_str()),
        ("team", "a"),
    ]
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .into();
    assert_eq!(
        file(dir.path()).namespace_properties(&ns(&["db"])).unwrap(),
        expected
    );
    assert_eq!(fails(&s, "CREATE SCHEMA lake.db"), "SCHEMA_ALREADY_EXISTS");
    ok(&s, "CREATE SCHEMA IF NOT EXISTS lake.db");

    // The schema's location does not place its tables, as in Java's `JdbcCatalog`.
    ok(&s, CREATE);
    let at = metadata(dir.path(), &["db"], "t");
    assert!(at.starts_with(&format!("{wh}/db/t/")), "{at}");
    for sql in ["DROP SCHEMA lake.db", "DROP SCHEMA lake.db CASCADE"] {
        assert_eq!(fails(&s, sql), "SCHEMA_NOT_EMPTY", "{sql}");
    }
    ok(&s, "DROP TABLE lake.db.t");
    ok(&s, "DROP SCHEMA lake.db");
    assert_eq!(fails(&s, "DROP SCHEMA lake.db"), "SCHEMA_NOT_FOUND");
    ok(&s, "DROP SCHEMA IF EXISTS lake.db");
    assert_eq!(fails(&s, CREATE), "SCHEMA_NOT_FOUND");
    assert_eq!(
        first_metadata(dir.path()),
        1,
        "only the dropped table's file"
    );
}

#[test]
fn a_table_goes_to_its_own_location_and_keeps_a_bare_path() {
    let dir = tempfile::tempdir().unwrap();
    let s = lake(dir.path(), None);
    ok(&s, "CREATE SCHEMA lake.db");
    // Neither a warehouse nor a LOCATION: nowhere to put it.
    assert_eq!(fails(&s, CREATE), "UNSUPPORTED_FEATURE.TABLE_OPERATION");
    let bare = dir.path().join("own").display().to_string();
    ok(&s, &format!("{CREATE} LOCATION '{bare}'"));
    let at = metadata(dir.path(), &["db"], "t");
    assert!(at.starts_with(&format!("{bare}/metadata/")), "{at}");
    ok(&s, "INSERT INTO lake.db.t VALUES (1, 'a')");
    assert_eq!(rows(&s, READ), pairs(&[(1, "a")]));
}

#[test]
fn a_rename_moves_the_row_and_keeps_the_rows() {
    let dir = tempfile::tempdir().unwrap();
    let wh = warehouse(dir.path());
    let s = lake(dir.path(), Some(&wh));
    ok(&s, "CREATE SCHEMA lake.db");
    ok(&s, "CREATE SCHEMA lake.Other");
    ok(&s, CREATE);
    ok(&s, "INSERT INTO lake.db.t VALUES (1, 'a')");
    let at = metadata(dir.path(), &["db"], "t");

    // To its own name: nothing happens, as in Java's `JdbcCatalog` (Hive and Glue refuse it).
    ok(&s, "ALTER TABLE lake.db.t RENAME TO db.t");
    assert_eq!(metadata(dir.path(), &["db"], "t"), at);

    ok(&s, "ALTER TABLE lake.db.t RENAME TO Other.T2");
    assert_eq!(metadata(dir.path(), &["Other"], "T2"), at);
    assert_eq!(fails(&s, READ), "TABLE_OR_VIEW_NOT_FOUND");
    ok(&s, "INSERT INTO lake.Other.T2 VALUES (2, 'b')");
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.Other.T2 ORDER BY id"),
        pairs(&[(1, "a"), (2, "b")])
    );

    ok(&s, CREATE);
    for (sql, expected) in [
        (
            "ALTER TABLE lake.db.t RENAME TO Other.T2",
            "TABLE_OR_VIEW_ALREADY_EXISTS",
        ),
        ("ALTER TABLE lake.db.t RENAME TO gone.t", "SCHEMA_NOT_FOUND"),
        (
            "ALTER TABLE lake.db.t RENAME TO t3",
            "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        ),
        (
            "ALTER TABLE lake.db.gone RENAME TO db.t3",
            "TABLE_OR_VIEW_NOT_FOUND",
        ),
        (
            "ALTER TABLE lake.db.gone RENAME TO db.gone",
            "TABLE_OR_VIEW_NOT_FOUND",
        ),
    ] {
        assert_eq!(fails(&s, sql), expected, "{sql}");
    }
    assert_eq!(rows(&s, READ), pairs(&[]));
}

/// The COMMIT that adds the row fails: nothing says whether the table is there, so its first metadata file stays.
#[test]
fn a_create_whose_commit_fails_keeps_its_file() {
    let dir = tempfile::tempdir().unwrap();
    let wh = warehouse(dir.path());
    let s = lake(dir.path(), Some(&wh));
    ok(&s, "CREATE SCHEMA lake.db");
    Connection::open(dir.path().join("catalog.db"))
        .unwrap()
        .execute_batch(
            "CREATE TABLE parent (id INTEGER PRIMARY KEY);
             CREATE TABLE child (id INTEGER REFERENCES parent (id) DEFERRABLE INITIALLY DEFERRED);
             CREATE TRIGGER orphan AFTER INSERT ON iceberg_tables BEGIN INSERT INTO child VALUES (1); END;",
        )
        .unwrap();
    assert_eq!(fails(&s, CREATE), "KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN");
    assert_eq!(first_metadata(dir.path()), 1);
}

/// The insert is refused before the COMMIT, so nothing can name the file: it is deleted.
#[test]
fn a_refused_create_leaves_no_file() {
    let dir = tempfile::tempdir().unwrap();
    let wh = warehouse(dir.path());
    let s = lake(dir.path(), Some(&wh));
    ok(&s, "CREATE SCHEMA lake.db");
    Connection::open(dir.path().join("catalog.db"))
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER refuse BEFORE INSERT ON iceberg_tables BEGIN SELECT RAISE(ABORT, 'no'); END;",
        )
        .unwrap();
    assert_eq!(fails(&s, CREATE), "KRISHIV_CATALOG_FAILURE");
    assert_eq!(first_metadata(dir.path()), 0);
}

/// A view of a version 1 file has the name: the create sees it only when it adds the row, and takes its file back.
#[test]
fn a_view_of_the_same_name_is_in_the_way() {
    let dir = tempfile::tempdir().unwrap();
    let wh = warehouse(dir.path());
    let s = lake(dir.path(), Some(&wh));
    ok(&s, "CREATE SCHEMA lake.db");
    Connection::open(dir.path().join("catalog.db"))
        .unwrap()
        .execute_batch(
            "ALTER TABLE iceberg_tables ADD COLUMN iceberg_type VARCHAR(5);
             INSERT INTO iceberg_tables VALUES ('lake', 'db', 't', 'file:///v.metadata.json', NULL, 'VIEW');",
        )
        .unwrap();
    assert_eq!(fails(&s, CREATE), "TABLE_OR_VIEW_ALREADY_EXISTS");
    assert_eq!(first_metadata(dir.path()), 0);
}

#[test]
fn what_is_not_supported_is_refused_before_any_change() {
    let dir = tempfile::tempdir().unwrap();
    let wh = warehouse(dir.path());
    let s = lake(dir.path(), Some(&wh));
    ok(&s, "CREATE SCHEMA lake.db");
    ok(&s, CREATE);
    let at = metadata(dir.path(), &["db"], "t");
    for sql in [
        "DROP TABLE lake.db.t PURGE",
        "CREATE TABLE lake.db.u (id BIGINT) USING delta",
        "CREATE SCHEMA lake.`a.b`",
        "CREATE TABLE lake.db.u (id BIGINT) USING iceberg LOCATION 'relative/path'",
    ] {
        assert!(run(&s, sql).is_err(), "{sql}");
    }
    assert_eq!(metadata(dir.path(), &["db"], "t"), at);
    assert_eq!(file(dir.path()).list_tables(&ns(&["db"])).unwrap(), ["t"]);

    let u = uri(dir.path());
    let read_only = session(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "sql"),
            ("krishiv.catalog.lake.uri", u.as_str()),
        ],
        &[],
    );
    for sql in [
        "CREATE SCHEMA lake.x",
        "DROP SCHEMA lake.db",
        "CREATE TABLE lake.db.u (id BIGINT) USING iceberg",
        "DROP TABLE lake.db.t",
        "ALTER TABLE lake.db.t RENAME TO db.u",
    ] {
        assert!(run(&read_only, sql).is_err(), "{sql}");
    }
    assert_eq!(metadata(dir.path(), &["db"], "t"), at);
}

/// A warehouse on an object store: the first metadata file is written with the session's storage settings.
#[test]
fn a_table_is_created_on_an_object_store() {
    let dir = tempfile::tempdir().unwrap();
    let s3 = serve_s3();
    let u = uri(dir.path());
    let s = session(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "sql"),
            ("krishiv.catalog.lake.uri", u.as_str()),
            ("krishiv.catalog.lake.option.write", "true"),
            ("krishiv.catalog.lake.warehouse", "s3://bucket/wh"),
        ],
        &[
            ("fs.s3a.endpoint", s3.endpoint.as_str()),
            ("fs.s3a.region", "us-east-1"),
            ("fs.s3a.access.key", "AKIASESSION"),
            ("fs.s3a.secret.key", "session-secret"),
        ],
    );
    ok(&s, "CREATE SCHEMA lake.db");
    ok(&s, CREATE);
    ok(&s, "INSERT INTO lake.db.t VALUES (1, 'a')");
    let at = metadata(dir.path(), &["db"], "t");
    assert!(
        at.starts_with("s3://bucket/wh/db/t/metadata/00001-"),
        "{at}"
    );
    assert_eq!(rows(&s, READ), pairs(&[(1, "a")]));
}

/// Against a catalog file Spark made (nightly job `metastore-interop`; skipped unless `KRISHIV_SQL_INTEROP_DIR`
/// is set): Krishiv reads and appends to Spark's table, and makes a table, a renamed one and a dropped one, which
/// Spark checks after (`tests/scripts/sql_catalog_interop.sh`).
#[test]
fn a_catalog_file_of_spark_takes_ddl_and_appends() {
    let Ok(dir) = std::env::var("KRISHIV_SQL_INTEROP_DIR") else {
        return;
    };
    let dir = Path::new(&dir);
    let s = lake(dir, Some(&warehouse(dir)));
    let read = "SELECT id, name FROM lake.spark.k ORDER BY id";
    assert_eq!(rows(&s, read), pairs(&[(1, "a"), (2, "b")]));
    ok(&s, "INSERT INTO lake.spark.k VALUES (7, 'krishiv')");
    assert_eq!(rows(&s, read), pairs(&[(1, "a"), (2, "b"), (7, "krishiv")]));

    ok(&s, "CREATE SCHEMA lake.krishiv COMMENT 'made by Krishiv'");
    for table in ["Made", "old_name", "gone"] {
        ok(
            &s,
            &format!("CREATE TABLE lake.krishiv.{table} (id BIGINT, name STRING) USING iceberg"),
        );
    }
    ok(&s, "INSERT INTO lake.krishiv.Made VALUES (1, 'krishiv')");
    ok(&s, "INSERT INTO lake.krishiv.old_name VALUES (3, 'moved')");
    ok(
        &s,
        "ALTER TABLE lake.krishiv.old_name RENAME TO krishiv.new_name",
    );
    ok(&s, "DROP TABLE lake.krishiv.gone");
}

/// CTAS, `REPLACE TABLE`, `CREATE OR REPLACE TABLE` and RTAS, with the rows each leaves.
#[test]
fn ctas_and_replace_write_the_table_once() {
    let dir = tempfile::tempdir().unwrap();
    let s = lake(dir.path(), Some(&warehouse(dir.path())));
    ok(&s, "CREATE SCHEMA lake.db");
    ok(
        &s,
        "CREATE TABLE lake.db.src (id BIGINT, name STRING) USING iceberg",
    );
    ok(&s, "INSERT INTO lake.db.src VALUES (1, 'a'), (2, 'b')");
    ok(
        &s,
        "CREATE TABLE lake.db.t USING iceberg AS SELECT id, name FROM lake.db.src",
    );
    assert_eq!(rows(&s, READ), pairs(&[(1, "a"), (2, "b")]));
    ok(&s, "INSERT INTO lake.db.t VALUES (3, 'c')");
    // The replacement may read the table it replaces.
    ok(
        &s,
        "REPLACE TABLE lake.db.t USING iceberg AS SELECT id + 1 AS id, name FROM lake.db.t WHERE id > 1",
    );
    assert_eq!(rows(&s, READ), pairs(&[(3, "b"), (4, "c")]));
    ok(
        &s,
        "CREATE OR REPLACE TABLE lake.db.t (name STRING, id BIGINT) USING iceberg",
    );
    assert_eq!(rows(&s, READ), pairs(&[]));
    ok(&s, "INSERT INTO lake.db.t VALUES ('d', 5)");
    assert_eq!(rows(&s, READ), pairs(&[(5, "d")]));
    ok(
        &s,
        "CREATE OR REPLACE TABLE lake.db.fresh AS SELECT id, name FROM lake.db.t",
    );
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.fresh"),
        pairs(&[(5, "d")])
    );
}

/// A taken name, a missing table and a missing schema; none changes the catalog.
#[test]
fn a_ctas_or_replace_that_cannot_be_done_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let s = lake(dir.path(), Some(&warehouse(dir.path())));
    ok(&s, "CREATE SCHEMA lake.db");
    ok(&s, CREATE);
    ok(&s, "INSERT INTO lake.db.t VALUES (1, 'a')");
    let as_select = "USING iceberg AS SELECT 2L AS id, 'b' AS name";
    for (statement, expected) in [
        ("CREATE TABLE lake.db.t", "TABLE_OR_VIEW_ALREADY_EXISTS"),
        ("REPLACE TABLE lake.db.missing", "TABLE_OR_VIEW_NOT_FOUND"),
        ("REPLACE TABLE lake.nope.t", "TABLE_OR_VIEW_NOT_FOUND"),
        ("CREATE TABLE lake.nope.t", "SCHEMA_NOT_FOUND"),
        ("CREATE OR REPLACE TABLE lake.nope.t", "SCHEMA_NOT_FOUND"),
    ] {
        assert_eq!(
            fails(&s, &format!("{statement} {as_select}")),
            expected,
            "{statement}"
        );
    }
    ok(
        &s,
        &format!("CREATE TABLE IF NOT EXISTS lake.db.t {as_select}"),
    );
    assert_eq!(
        fails(
            &s,
            "REPLACE TABLE lake.db.missing (id BIGINT) USING iceberg"
        ),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert_eq!(rows(&s, READ), pairs(&[(1, "a")]));
    assert_eq!(file(dir.path()).list_tables(&ns(&["db"])).unwrap(), ["t"]);
}

/// The UPDATE of the row is refused: the replace fails, the row still names the old table and its rows are read.
#[test]
fn a_refused_replace_leaves_the_old_table() {
    let dir = tempfile::tempdir().unwrap();
    let s = lake(dir.path(), Some(&warehouse(dir.path())));
    ok(&s, "CREATE SCHEMA lake.db");
    ok(&s, CREATE);
    ok(&s, "INSERT INTO lake.db.t VALUES (1, 'a')");
    let before = metadata(dir.path(), &["db"], "t");
    Connection::open(dir.path().join("catalog.db"))
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER refuse BEFORE UPDATE ON iceberg_tables BEGIN SELECT RAISE(ABORT, 'no'); END;",
        )
        .unwrap();
    for sql in [
        "REPLACE TABLE lake.db.t (id BIGINT) USING iceberg",
        "REPLACE TABLE lake.db.t AS SELECT 2L AS id",
    ] {
        fails(&s, sql);
        assert_eq!(metadata(dir.path(), &["db"], "t"), before, "{sql}");
    }
    assert_eq!(rows(&s, READ), pairs(&[(1, "a")]));
}
