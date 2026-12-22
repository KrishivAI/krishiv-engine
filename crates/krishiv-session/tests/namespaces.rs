// SPDX-License-Identifier: Apache-2.0
//! `CREATE|DROP DATABASE|SCHEMA|NAMESPACE`, `USE` and `SHOW CURRENT NAMESPACE` through `Session::sql`.
#![cfg(test)]

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_schema::DataType as ArrowType;
use futures::executor::block_on;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;

fn session(dir: &std::path::Path) -> Session {
    Session::builder()
        .config("spark.sql.warehouse.dir", dir.to_str().unwrap())
        .build()
        .unwrap()
}

fn run(s: &Session, sql: &str) {
    block_on(async { s.sql(sql).await?.collect().await }).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn class(s: &Session, sql: &str) -> String {
    block_on(async { s.sql(sql).await?.collect().await })
        .unwrap_err()
        .error_class()
        .name()
        .to_owned()
}

/// Every cell of `sql` as strings, row by row.
fn rows(s: &Session, sql: &str) -> Vec<Vec<String>> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut out = Vec::new();
    for b in &batches {
        for i in 0..b.num_rows() {
            out.push(
                b.columns()
                    .iter()
                    .map(|c| {
                        if c.is_null(i) {
                            "~".to_owned()
                        } else {
                            match c.data_type() {
                                ArrowType::Utf8View => c.as_string_view().value(i).to_owned(),
                                ArrowType::Boolean => c.as_boolean().value(i).to_string(),
                                ArrowType::Int32 => c
                                    .as_primitive::<arrow_array::types::Int32Type>()
                                    .value(i)
                                    .to_string(),
                                _ => c.as_string::<i32>().value(i).to_owned(),
                            }
                        }
                    })
                    .collect(),
            );
        }
    }
    out
}

#[test]
fn use_changes_where_bare_names_resolve() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    assert_eq!(
        rows(&s, "SHOW CURRENT NAMESPACE"),
        [["spark_catalog", "default"]]
    );
    run(&s, "CREATE DATABASE db1");
    run(&s, "USE db1");
    assert_eq!(rows(&s, "SHOW CURRENT SCHEMA"), [["spark_catalog", "db1"]]);
    run(&s, "CREATE TABLE t (a INT)");
    assert!(dir.path().join("db1.db").join("t").is_dir());
    run(&s, "INSERT INTO t VALUES (1)");
    assert_eq!(rows(&s, "SELECT CAST(a AS STRING) FROM db1.t"), [["1"]]);
    assert_eq!(rows(&s, "SELECT CAST(a AS STRING) FROM t"), [["1"]]);
    run(&s, "USE NAMESPACE default");
    assert_eq!(class(&s, "SELECT * FROM t"), "TABLE_OR_VIEW_NOT_FOUND");
    assert_eq!(
        rows(&s, "SELECT CAST(a AS STRING) FROM spark_catalog.db1.t"),
        [["1"]]
    );
    run(&s, "USE DATABASE db1");
    run(&s, "DROP TABLE t");
    assert!(!dir.path().join("db1.db").join("t").exists());
}

#[test]
fn namespace_errors() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(
        &s,
        "CREATE SCHEMA IF NOT EXISTS s1 COMMENT 'c' WITH DBPROPERTIES (k = 'v')",
    );
    assert_eq!(class(&s, "CREATE NAMESPACE s1"), "SCHEMA_ALREADY_EXISTS");
    run(&s, "CREATE NAMESPACE IF NOT EXISTS s1");
    assert_eq!(class(&s, "USE missing"), "SCHEMA_NOT_FOUND");
    assert_eq!(class(&s, "DROP DATABASE missing"), "SCHEMA_NOT_FOUND");
    run(&s, "DROP DATABASE IF EXISTS missing");
    assert_eq!(
        class(&s, "CREATE TABLE missing.t (a INT)"),
        "SCHEMA_NOT_FOUND"
    );
    assert_eq!(
        class(&s, "DROP DATABASE default"),
        "UNSUPPORTED_FEATURE.DROP_DATABASE"
    );
    // No catalog is named `a` or `other_catalog`: the parts are a namespace the session catalog
    // does not have (Spark 4.2.0 and 4.3.0 runs).
    assert_eq!(class(&s, "USE a.b.c"), "SCHEMA_NOT_FOUND");
    assert_eq!(class(&s, "USE other_catalog.s1"), "SCHEMA_NOT_FOUND");
    run(&s, "USE spark_catalog.s1");
    assert_eq!(
        rows(&s, "SHOW CURRENT NAMESPACE"),
        [["spark_catalog", "s1"]]
    );
}

#[test]
fn dropping_a_namespace_with_tables() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(&s, "CREATE DATABASE d");
    run(&s, "CREATE TABLE d.t (a INT)");
    run(&s, "INSERT INTO d.t VALUES (1)");
    assert_eq!(class(&s, "DROP DATABASE d"), "SCHEMA_NOT_EMPTY");
    assert_eq!(class(&s, "DROP DATABASE d RESTRICT"), "SCHEMA_NOT_EMPTY");
    run(&s, "USE d");
    run(&s, "DROP DATABASE d CASCADE");
    assert!(!dir.path().join("d.db").join("t").exists());
    // The dropped namespace was current: back in `default`.
    assert_eq!(
        rows(&s, "SHOW CURRENT NAMESPACE"),
        [["spark_catalog", "default"]]
    );
    assert_eq!(class(&s, "SELECT * FROM d.t"), "TABLE_OR_VIEW_NOT_FOUND");
    run(&s, "CREATE DATABASE d");
    run(&s, "DROP SCHEMA d");
}

#[test]
fn namespace_names_that_could_be_paths_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    assert_eq!(
        class(&s, "CREATE DATABASE `a/b`"),
        "INVALID_SCHEMA_OR_RELATION_NAME"
    );
    assert_eq!(
        class(&s, "CREATE SCHEMA `..`"),
        "INVALID_ATTRIBUTE_NAME_SYNTAX"
    );
    assert_eq!(
        class(&s, "CREATE NAMESPACE `x y`"),
        "INVALID_SCHEMA_OR_RELATION_NAME"
    );
}

#[cfg(unix)]
#[test]
fn drop_cascade_never_deletes_outside_the_warehouse() {
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("keep.txt"), "x").unwrap();
    let s = session(dir.path());
    run(&s, "CREATE DATABASE d");
    run(&s, "CREATE TABLE d.a (a INT)");
    run(&s, "CREATE TABLE d.b (a INT)");
    // One table's directory is swapped for a link that leaves the warehouse.
    let b = dir.path().join("d.db").join("b");
    std::fs::remove_dir_all(&b).unwrap();
    std::os::unix::fs::symlink(outside.path(), &b).unwrap();
    assert_eq!(class(&s, "DROP DATABASE d CASCADE"), "INTERNAL_ERROR");
    // Nothing changed: both tables are still there, and so is the other directory.
    assert!(dir.path().join("d.db").join("a").is_dir());
    assert!(outside.path().join("keep.txt").is_file());
    run(&s, "INSERT INTO d.a VALUES (1)");
}

#[test]
fn a_global_temporary_view_lives_in_global_temp() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(&s, "CREATE GLOBAL TEMP VIEW gv(a, b) AS SELECT 1, 'x'");
    assert_eq!(
        rows(&s, "SELECT b, a FROM global_temp.gv"),
        vec![vec!["x".to_owned(), "1".to_owned()]]
    );
    // Not a temporary view, and not listed with them.
    assert_eq!(class(&s, "SELECT * FROM gv"), "TABLE_OR_VIEW_NOT_FOUND");
    assert!(rows(&s, "SHOW TABLES").is_empty());
    assert_eq!(
        rows(&s, "SHOW VIEWS IN global_temp"),
        vec![vec![
            "global_temp".to_owned(),
            "gv".to_owned(),
            "true".to_owned()
        ]]
    );
    assert_eq!(
        rows(&s, "SHOW COLUMNS IN gv FROM global_temp"),
        vec![vec!["a".to_owned()], vec!["b".to_owned()]]
    );
    assert_eq!(
        class(&s, "CREATE GLOBAL TEMP VIEW gv AS SELECT 2"),
        "TEMP_TABLE_OR_VIEW_ALREADY_EXISTS"
    );
    run(&s, "CREATE OR REPLACE GLOBAL TEMP VIEW gv AS SELECT 2 AS c");
    assert_eq!(
        rows(&s, "SELECT c FROM global_temp.gv"),
        vec![vec!["2".to_owned()]]
    );
    assert_eq!(
        class(&s, "CREATE VIEW pv AS SELECT * FROM global_temp.gv"),
        "INVALID_TEMP_OBJ_REFERENCE"
    );
    run(&s, "DROP VIEW global_temp.gv");
    assert_eq!(
        class(&s, "SELECT * FROM global_temp.gv"),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert_eq!(
        class(&s, "DROP VIEW global_temp.gv"),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    run(&s, "DROP VIEW IF EXISTS global_temp.gv");
}

/// A global view is read through `global_temp.v.col` as well as `v.col`, and a view that reads itself
/// (directly or through another global view) is `RECURSIVE_VIEW` before the catalog changes.
#[test]
fn global_views_qualify_columns_and_refuse_cycles() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(&s, "CREATE GLOBAL TEMP VIEW v AS SELECT 1 AS x");
    for q in [
        "SELECT global_temp.v.x FROM global_temp.v",
        "SELECT v.x FROM global_temp.v",
        "SELECT x FROM global_temp.v",
    ] {
        assert_eq!(rows(&s, q), vec![vec!["1".to_owned()]], "{q}");
    }
    assert_eq!(
        class(
            &s,
            "CREATE OR REPLACE GLOBAL TEMP VIEW v AS SELECT * FROM global_temp.v"
        ),
        "RECURSIVE_VIEW"
    );
    // The old definition survived.
    assert_eq!(
        rows(&s, "SELECT x FROM global_temp.v"),
        vec![vec!["1".to_owned()]]
    );
    run(
        &s,
        "CREATE GLOBAL TEMP VIEW w AS SELECT x FROM global_temp.v",
    );
    assert_eq!(
        class(
            &s,
            "CREATE OR REPLACE GLOBAL TEMP VIEW v AS SELECT x FROM global_temp.w"
        ),
        "RECURSIVE_VIEW"
    );
}

/// `global_temp` is reserved, a global view describes like a table, and dropping a cached global view
/// evicts what was cached from it.
#[test]
fn global_temp_is_reserved_and_global_views_describe_and_uncache() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    assert_eq!(
        class(&s, "CREATE DATABASE global_temp"),
        "SCHEMA_ALREADY_EXISTS"
    );
    run(&s, "CREATE DATABASE IF NOT EXISTS global_temp");
    run(&s, "CREATE GLOBAL TEMP VIEW gv AS SELECT 1 AS x");
    assert_eq!(
        rows(&s, "DESCRIBE global_temp.gv")[0][..2],
        ["x".to_owned(), "int".to_owned()]
    );
    run(&s, "CACHE TABLE c AS SELECT x FROM global_temp.gv");
    run(&s, "DROP VIEW global_temp.gv");
    run(&s, "CREATE GLOBAL TEMP VIEW gv AS SELECT 2 AS x");
    assert_eq!(
        rows(&s, "SELECT x FROM global_temp.gv"),
        vec![vec!["2".to_owned()]]
    );
}

/// Statement introspection reads the statement the session would run, after `${name}` substitution.
#[test]
fn statement_info_substitutes_variables() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(&s, "SET value = 5");
    let info = block_on(s.statement_info("SELECT ${value}"));
    assert!(info.is_ok(), "{info:?}");
}

#[test]
fn a_cached_global_view_can_be_uncached_refreshed_and_hinted() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(&s, "CREATE GLOBAL TEMP VIEW gv AS SELECT 1 AS a");
    run(&s, "CACHE TABLE global_temp.gv");
    run(&s, "REFRESH TABLE global_temp.gv");
    run(&s, "UNCACHE TABLE global_temp.gv");
    run(&s, "UNCACHE TABLE IF EXISTS global_temp.nope");
    assert_eq!(
        class(&s, "UNCACHE TABLE global_temp.nope"),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    // A hint names the view as written, with or without its namespace.
    for hint in ["BROADCAST(gv)", "MERGE(global_temp.gv)"] {
        assert_eq!(
            rows(
                &s,
                &format!(
                    "SELECT /*+ {hint} */ x.a FROM global_temp.gv x JOIN global_temp.gv y ON x.a = y.a"
                )
            ),
            vec![vec!["1".to_owned()]],
            "{hint}"
        );
    }
}

#[test]
fn a_local_view_cannot_be_spelled_like_a_global_one() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(&s, "CREATE GLOBAL TEMP VIEW v AS SELECT 1 AS x");
    let internal = "`\u{1}global_temp\u{1}v`";
    assert_eq!(
        class(
            &s,
            &format!("CREATE OR REPLACE TEMP VIEW {internal} AS SELECT 2 AS x")
        ),
        "KRISHIV_RESERVED_TEMP_VIEW_NAME"
    );
    // DROP VIEW and a read by that name find nothing; the global view survives.
    assert_eq!(
        class(&s, &format!("DROP VIEW {internal}")),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert_eq!(
        class(&s, &format!("SELECT * FROM {internal}")),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    // The same spelling in capitals is refused too: catalog keys are lower-cased.
    let upper = "`\u{1}GLOBAL_TEMP\u{1}v`";
    assert_eq!(
        class(
            &s,
            &format!("CREATE OR REPLACE TEMP VIEW {upper} AS SELECT 2 AS x")
        ),
        "KRISHIV_RESERVED_TEMP_VIEW_NAME"
    );
    assert_eq!(
        class(&s, &format!("DROP VIEW {upper}")),
        "TABLE_OR_VIEW_NOT_FOUND"
    );
    assert_eq!(
        rows(&s, "SELECT x FROM global_temp.v"),
        vec![vec!["1".to_owned()]]
    );
}

#[test]
fn a_dotted_local_view_name_is_not_a_global_view() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(&s, "CREATE GLOBAL TEMP VIEW v AS SELECT 1 AS x");
    run(
        &s,
        "CREATE TEMP VIEW `global_temp.v` AS SELECT * FROM global_temp.v",
    );
    assert_eq!(
        rows(&s, "SELECT x FROM `global_temp.v`"),
        vec![vec!["1".to_owned()]]
    );
}

#[test]
fn describing_a_global_view_reports_current_dependency_types() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(&s, "CREATE GLOBAL TEMP VIEW base AS SELECT 1 AS x");
    run(
        &s,
        "CREATE GLOBAL TEMP VIEW v AS SELECT x FROM global_temp.base",
    );
    run(
        &s,
        "CREATE OR REPLACE GLOBAL TEMP VIEW base AS SELECT 's' AS x",
    );
    let d = rows(&s, "DESCRIBE global_temp.v");
    assert_eq!(d[0][1], "string");
}

/// The schema a `SCHEMA_NOT_FOUND` names, as it stands in the message.
fn missing_schema(e: &krishiv_common::error::KrishivError) -> String {
    let text = e.to_string();
    if e.error_class().name() != "SCHEMA_NOT_FOUND" {
        return text;
    }
    let rest = text.split("The schema ").nth(1).unwrap_or_default();
    rest.split(" cannot be found")
        .next()
        .unwrap_or_default()
        .to_owned()
}

/// A missing schema of the session catalog is named with its catalog, whichever statement or
/// Catalog API call misses it (Spark 4.3.0 run, acceptance R1-D-20: every statement below gives
/// `` `spark_catalog`.`dummy` `` there).
#[test]
fn a_missing_schema_is_named_with_its_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    let mut wrong = Vec::new();
    for sql in [
        "DROP SCHEMA dummy",
        "DESCRIBE SCHEMA dummy",
        "DESCRIBE SCHEMA EXTENDED dummy",
        "USE dummy",
        "USE spark_catalog.dummy",
        "SHOW TABLES IN dummy",
        "SHOW TABLES IN spark_catalog.dummy",
        "SHOW TABLES IN DUMMY",
        "SHOW VIEWS IN dummy",
        "SHOW TABLE EXTENDED IN dummy LIKE '*'",
        "SHOW FUNCTIONS IN dummy",
        "SHOW USER FUNCTIONS IN dummy",
        "ALTER SCHEMA dummy SET DBPROPERTIES ('a' = 'b')",
        "ALTER SCHEMA dummy SET LOCATION '/tmp/x'",
        "COMMENT ON SCHEMA dummy IS 'x'",
        "CREATE TABLE dummy.t (a INT) USING parquet",
        "CREATE TABLE dummy.t (a INT)",
        "CREATE TABLE dummy.t USING parquet AS SELECT 1 a",
        "CREATE VIEW dummy.v AS SELECT 1 a",
        "CREATE OR REPLACE VIEW dummy.v AS SELECT 1 a",
        "CREATE FUNCTION dummy.f() RETURNS INT RETURN 1",
        "CREATE OR REPLACE FUNCTION dummy.f() RETURNS INT RETURN 1",
        "DROP FUNCTION dummy.f",
    ] {
        match block_on(async { s.sql(sql).await?.collect().await }) {
            Ok(_) => wrong.push(format!("{sql}: no error")),
            Err(e) if missing_schema(&e) != "`spark_catalog`.`dummy`" => {
                wrong.push(format!("{sql}: {}", missing_schema(&e)));
            }
            Err(_) => {}
        }
    }
    // A nested name keeps every part.
    for (sql, name) in [
        ("USE dummy.x", "`spark_catalog`.`dummy`.`x`"),
        ("USE spark_catalog.dummy.x", "`spark_catalog`.`dummy`.`x`"),
        ("USE NAMESPACE dummy.x", "`spark_catalog`.`dummy`.`x`"),
        ("USE SCHEMA dummy.x", "`spark_catalog`.`dummy`.`x`"),
        ("USE DATABASE dummy.x", "`spark_catalog`.`dummy`.`x`"),
        ("USE a.b.c", "`spark_catalog`.`a`.`b`.`c`"),
        ("USE NAMESPACE a.b.c", "`spark_catalog`.`a`.`b`.`c`"),
        ("USE spark_catalog.a.b.c", "`spark_catalog`.`a`.`b`.`c`"),
        ("USE NAMESPACE dummy", "`spark_catalog`.`dummy`"),
        (
            "USE NAMESPACE spark_catalog",
            "`spark_catalog`.`spark_catalog`",
        ),
        // With a namespace keyword no part is a catalog (Spark 4.3.0 run, each of the three
        // keywords): the session catalog's own name is one more namespace part, also before a
        // schema that exists.
        (
            "USE NAMESPACE spark_catalog.dummy",
            "`spark_catalog`.`spark_catalog`.`dummy`",
        ),
        (
            "USE SCHEMA spark_catalog.dummy",
            "`spark_catalog`.`spark_catalog`.`dummy`",
        ),
        (
            "USE DATABASE spark_catalog.dummy",
            "`spark_catalog`.`spark_catalog`.`dummy`",
        ),
        (
            "USE NAMESPACE spark_catalog.default",
            "`spark_catalog`.`spark_catalog`.`default`",
        ),
        (
            "USE SCHEMA spark_catalog.default",
            "`spark_catalog`.`spark_catalog`.`default`",
        ),
        (
            "USE NAMESPACE spark_catalog.a.b",
            "`spark_catalog`.`spark_catalog`.`a`.`b`",
        ),
        (
            "USE DATABASE spark_catalog.a.b",
            "`spark_catalog`.`spark_catalog`.`a`.`b`",
        ),
    ] {
        match block_on(async { s.sql(sql).await?.collect().await }) {
            Ok(_) => wrong.push(format!("{sql}: no error")),
            Err(e) if missing_schema(&e) != name => {
                wrong.push(format!("{sql}: {}", missing_schema(&e)));
            }
            Err(_) => {}
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    let c = s.catalog();
    for e in [
        block_on(c.get_database("dummy")).unwrap_err(),
        block_on(c.get_database("spark_catalog.dummy")).unwrap_err(),
        block_on(c.set_current_database("dummy")).unwrap_err(),
        block_on(c.list_tables(Some("dummy"), None)).unwrap_err(),
        block_on(c.list_functions_in(Some("dummy"), None)).unwrap_err(),
    ] {
        assert_eq!(missing_schema(&e), "`spark_catalog`.`dummy`");
    }
    // A name of several parts keeps them, a quoted name with a dot is one part, and
    // `setCurrentDatabase` takes no part as a catalog (Spark 4.3.0 run for each).
    for (e, name) in [
        (
            block_on(c.get_database("a.b")).unwrap_err(),
            "`spark_catalog`.`a`.`b`",
        ),
        (
            block_on(c.get_database("a.b.c")).unwrap_err(),
            "`spark_catalog`.`a`.`b`.`c`",
        ),
        (
            block_on(c.get_database("`a.b`")).unwrap_err(),
            "`spark_catalog`.`a.b`",
        ),
        // `getDatabase` is catalog-first at every length.
        (
            block_on(c.get_database("spark_catalog.a.b")).unwrap_err(),
            "`spark_catalog`.`a`.`b`",
        ),
        (
            block_on(c.get_database("SPARK_CATALOG.a.b")).unwrap_err(),
            "`spark_catalog`.`a`.`b`",
        ),
        (
            block_on(c.get_database("nocat.a.b")).unwrap_err(),
            "`spark_catalog`.`nocat`.`a`.`b`",
        ),
        (
            block_on(c.get_database("spark_catalog.`a.b`")).unwrap_err(),
            "`spark_catalog`.`a.b`",
        ),
        (
            block_on(c.get_database("spark_catalog.dummy")).unwrap_err(),
            "`spark_catalog`.`dummy`",
        ),
        (
            block_on(c.set_current_database("a.b")).unwrap_err(),
            "`spark_catalog`.`a`.`b`",
        ),
        (
            block_on(c.set_current_database("`a.b`")).unwrap_err(),
            "`spark_catalog`.`a.b`",
        ),
        (
            block_on(c.set_current_database("spark_catalog.dummy")).unwrap_err(),
            "`spark_catalog`.`spark_catalog`.`dummy`",
        ),
        (
            block_on(c.set_current_database("spark_catalog.default")).unwrap_err(),
            "`spark_catalog`.`spark_catalog`.`default`",
        ),
    ] {
        assert_eq!(missing_schema(&e), name, "{e}");
    }
    // The catalog-first forms still reach the schema.
    block_on(async { s.sql("USE spark_catalog.default").await?.collect().await }).unwrap();
    assert!(block_on(c.database_exists("spark_catalog.default")).unwrap());
    assert!(!block_on(c.database_exists("a.b")).unwrap());
    // `listTables` and `listFunctions` refuse a database name of several parts before any lookup:
    // a leading `spark_catalog` is the catalog, every other part is named (Spark 4.3.0 run for each,
    // with and without a pattern).
    for (name, nested) in [
        ("a.b", "`a`.`b`"),
        ("a.b.c", "`a`.`b`.`c`"),
        ("spark_catalog.a.b", "`a`.`b`"),
        ("spark_catalog.a.b.c", "`a`.`b`.`c`"),
        ("SPARK_CATALOG.a.b", "`a`.`b`"),
        ("nocat.a", "`nocat`.`a`"),
        ("nocat.default", "`nocat`.`default`"),
        ("default.b", "`default`.`b`"),
        ("spark_catalog.default.b", "`default`.`b`"),
    ] {
        for e in [
            block_on(c.list_tables(Some(name), None)).unwrap_err(),
            block_on(c.list_tables(Some(name), Some("x*"))).unwrap_err(),
            block_on(c.list_functions_in(Some(name), None)).unwrap_err(),
            block_on(c.list_functions_in(Some(name), Some("abs"))).unwrap_err(),
        ] {
            assert_eq!(
                e.error_class().name(),
                "NESTED_DATABASE_UNSUPPORTED_BY_V1_SESSION_CATALOG",
                "{name}: {e}"
            );
            assert_eq!(e.sql_state(), Some("42K05"), "{name}");
            assert_eq!(
                e.message_parameters(),
                [("namespace", nested.to_owned())],
                "{name}"
            );
        }
    }
    // One part, with or without the catalog and quoted with a dot: looked up, so missing.
    for (name, missing) in [
        ("`a.b`", "`spark_catalog`.`a.b`"),
        ("spark_catalog.`a.b`", "`spark_catalog`.`a.b`"),
        ("spark_catalog.nodb", "`spark_catalog`.`nodb`"),
    ] {
        for e in [
            block_on(c.list_tables(Some(name), None)).unwrap_err(),
            block_on(c.list_functions_in(Some(name), None)).unwrap_err(),
        ] {
            assert_eq!(missing_schema(&e), missing, "{name}: {e}");
        }
    }
    assert!(block_on(c.list_tables(Some("spark_catalog.default"), None)).is_ok());
    assert!(
        !block_on(c.list_functions_in(Some("spark_catalog.default"), Some("abs")))
            .unwrap()
            .is_empty()
    );
    // Under `system`, which has no namespaces, `getDatabase` of a name of several parts is missing
    // there, as `USE NAMESPACE a.b` says; a leading `spark_catalog` is still the catalog.
    block_on(async { s.sql("USE system").await?.collect().await }).unwrap();
    for (name, missing) in [
        ("a.b", "`system`.`a`.`b`"),
        ("a.b.c", "`system`.`a`.`b`.`c`"),
        ("spark_catalog.a.b", "`spark_catalog`.`a`.`b`"),
    ] {
        let e = block_on(c.get_database(name)).unwrap_err();
        assert_eq!(missing_schema(&e), missing, "{name}: {e}");
        let sql = block_on(async {
            s.sql(&format!("USE NAMESPACE {name}"))
                .await?
                .collect()
                .await
        });
        if !name.starts_with("spark_catalog") {
            assert_eq!(
                missing_schema(&sql.unwrap_err()),
                missing,
                "USE NAMESPACE {name}"
            );
        }
    }
    block_on(async { s.sql("USE spark_catalog").await?.collect().await }).unwrap();
}

fn profiled(dir: &std::path::Path, profile: SparkProfile) -> Session {
    Session::builder()
        .config("spark.sql.warehouse.dir", dir.to_str().unwrap())
        .profile(profile)
        .build()
        .unwrap()
}

#[test]
fn catalog_lookups_refuse_a_nested_namespace() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(dir.path());
    run(&s, "CREATE TABLE t(a INT) USING parquet");
    let c = s.catalog();
    // Spark 4.2.0 run: the identifier is every part but a leading `spark_catalog`.
    for (name, identifier) in [
        ("a.b.c", "`a`.`b`.`c`"),
        ("nocat.default.t", "`nocat`.`default`.`t`"),
        ("spark_catalog.a.b.t", "`a`.`b`.`t`"),
        ("SPARK_CATALOG.default.t.x", "`default`.`t`.`x`"),
        ("a.b.c.x.y", "`a`.`b`.`c`.`x`.`y`"),
        ("global_temp.a.t", "`global_temp`.`a`.`t`"),
        ("system.session.nope", "`system`.`session`.`nope`"),
    ] {
        for e in [
            block_on(c.table_exists(name)).unwrap_err(),
            block_on(c.get_table(name)).unwrap_err(),
            block_on(c.list_columns(name)).unwrap_err(),
            block_on(c.function_exists(name)).unwrap_err(),
            block_on(c.get_function(name)).unwrap_err(),
        ] {
            assert_eq!(
                e.error_class().name(),
                "REQUIRES_SINGLE_PART_NAMESPACE",
                "{name}: {e}"
            );
            assert!(e.to_string().contains(identifier), "{name}: {e}");
        }
    }
    assert!(block_on(c.table_exists("spark_catalog.default.t")).unwrap());
    assert!(!block_on(c.table_exists("`a.b`.t")).unwrap());
    assert!(!block_on(c.function_exists("`a.b`.f")).unwrap());
    assert!(!block_on(c.function_exists("spark_catalog.nodb.f")).unwrap());
    // The two-argument forms read the database as one part.
    for db in ["a.b", "spark_catalog.default"] {
        let name = krishiv_session::spark_catalog::Catalog::qualified(db, "t");
        assert!(!block_on(c.table_exists(&name)).unwrap(), "{db}");
    }
}

#[test]
fn catalog_lookups_take_session_and_builtin_qualifiers_from_4_2() {
    let dir = tempfile::tempdir().unwrap();
    let s = profiled(dir.path(), SparkProfile::V4_2);
    run(&s, "CREATE TEMPORARY VIEW v AS SELECT 1 AS a");
    run(&s, "CREATE TEMPORARY FUNCTION myf() RETURNS INT RETURN 1");
    let c = s.catalog();
    for (name, namespace) in [
        ("session.v", vec!["session"]),
        ("SYSTEM.SESSION.v", vec!["SYSTEM", "SESSION"]),
    ] {
        let t = block_on(c.get_table(name)).unwrap();
        assert_eq!((t.name.as_str(), t.is_temporary), ("v", true));
        assert_eq!(t.namespace.unwrap(), namespace);
        let cols = block_on(c.list_columns(name)).unwrap();
        assert_eq!(cols.len(), 1, "{name}");
        let col = &cols[0];
        assert_eq!(
            (
                col.name.as_str(),
                col.data_type.as_str(),
                col.nullable,
                col.is_partition,
                col.is_bucket,
                col.is_cluster
            ),
            ("a", "int", false, false, false, false),
            "{name}"
        );
    }
    assert!(!block_on(c.table_exists("session.nope")).unwrap());
    // Spark 4.2.0 names the found function by the first part as written.
    for (name, first) in [
        ("builtin.abs", "builtin"),
        ("BUILTIN.abs", "BUILTIN"),
        ("system.builtin.abs", "system"),
        ("session.myf", "session"),
        ("system.session.myf", "system"),
    ] {
        assert_eq!(
            block_on(c.get_function(name)).unwrap().name,
            first,
            "{name}"
        );
    }
    for name in ["session.abs", "builtin.myf", "builtin.nofn", "session.nofn"] {
        assert!(!block_on(c.function_exists(name)).unwrap(), "{name}");
    }
    for name in [
        "system.builtin.nofn",
        "system.session.nofn",
        "system.builtin.myf",
    ] {
        let e = block_on(c.function_exists(name)).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "REQUIRES_SINGLE_PART_NAMESPACE",
            "{name}"
        );
    }

    let old = profiled(dir.path(), SparkProfile::V4_1);
    run(&old, "CREATE TEMPORARY VIEW v AS SELECT 1 AS a");
    let c = old.catalog();
    assert!(!block_on(c.table_exists("session.v")).unwrap());
    assert!(!block_on(c.function_exists("builtin.abs")).unwrap());
    for e in [
        block_on(c.table_exists("system.session.v")).unwrap_err(),
        block_on(c.function_exists("system.builtin.abs")).unwrap_err(),
    ] {
        assert_eq!(e.error_class().name(), "REQUIRES_SINGLE_PART_NAMESPACE");
    }
    let older = profiled(dir.path(), SparkProfile::V3_5);
    assert!(!block_on(older.catalog().table_exists("a.b.c")).unwrap());
}
