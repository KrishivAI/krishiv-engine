// SPDX-License-Identifier: Apache-2.0
//! Metadata DDL on Delta tables (feature `delta`, DBT-E3), against Spark 4.2.0 + delta-spark
//! 4.4.1 (`tests/fixtures/delta-4.4.1/DDL.json`, written by `tests/scripts/gen_delta_fixtures.py
//! ddl`): the table and column comments dbt's `persist_docs` sends, `ADD COLUMNS` and the
//! nullability of a column (`on_schema_change`). Each oracle case is replayed on a Krishiv-created
//! table: every statement must fail with the oracle's class, SQLSTATE and parameters, or succeed
//! and write the oracle's commit (operation, parameters, `metaData`), and leave the table with the
//! oracle's columns, comments and table comment.
#![cfg(test)]

use std::path::{Path, PathBuf};

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::Session;
use serde_json::Value;

fn oracle() -> Value {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/delta-4.4.1/DDL.json");
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

fn text(column: &dyn Array, row: usize) -> Option<String> {
    if column.is_null(row) {
        return None;
    }
    match column.data_type() {
        arrow_schema::DataType::Utf8 => Some(column.as_string::<i32>().value(row).to_owned()),
        arrow_schema::DataType::Utf8View => Some(column.as_string_view().value(row).to_owned()),
        other => panic!("no text form for {other}"),
    }
}

fn rows(batches: &[RecordBatch]) -> Vec<Vec<Option<String>>> {
    let mut out = Vec::new();
    for b in batches {
        for r in 0..b.num_rows() {
            out.push(b.columns().iter().map(|c| text(c.as_ref(), r)).collect());
        }
    }
    out
}

fn run(s: &Session, sql: &str) -> Result<Vec<RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

fn param(e: &KrishivError, key: &str) -> String {
    e.message_parameters()
        .iter()
        .find(|(k, _)| *k == key)
        .map(|(_, v)| v.clone())
        .unwrap_or_else(|| panic!("{e} has no {key}"))
}

/// The commits of the table's log, in version order, as their actions.
fn log(dir: &Path) -> Vec<(u64, Vec<Value>)> {
    let log = dir.join("_delta_log");
    let mut names: Vec<_> = std::fs::read_dir(log)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.ends_with(".json") && n.as_bytes()[0].is_ascii_digit())
        .collect();
    names.sort();
    names
        .iter()
        .map(|n| {
            let text = std::fs::read_to_string(dir.join("_delta_log").join(n)).unwrap();
            let actions = text
                .lines()
                .filter(|l| !l.trim().is_empty())
                .map(|l| serde_json::from_str(l).unwrap())
                .collect();
            (n.trim_end_matches(".json").parse().unwrap(), actions)
        })
        .collect()
}

fn action<'a>(actions: &'a [Value], kind: &str) -> Option<&'a Value> {
    actions.iter().find_map(|a| a.get(kind))
}

/// The table's columns (name, type, nullable, comment) and comment as the session shows them.
fn state(s: &Session, table: &str) -> (Vec<Vec<Option<String>>>, Option<String>) {
    let schema = block_on(async {
        s.sql(&format!("SELECT * FROM {table}"))
            .await?
            .schema()
            .await
    })
    .unwrap();
    let described = rows(&run(s, &format!("DESCRIBE TABLE EXTENDED {table}")).unwrap());
    let mut columns = Vec::new();
    let mut comment = None;
    let mut in_columns = true;
    for row in &described {
        let name = row[0].clone().unwrap_or_default();
        if name.is_empty() || name.starts_with('#') {
            in_columns = false;
            continue;
        }
        if in_columns {
            let field = schema.field_with_name(&name).unwrap();
            // The oracle's column types are those of `SELECT *`, where `CHAR` and `VARCHAR` are
            // strings; `DESCRIBE` keeps them.
            let data_type = row[1].clone().map(|t| {
                if t.starts_with("varchar(") || t.starts_with("char(") {
                    "string".to_owned()
                } else {
                    t
                }
            });
            columns.push(vec![
                Some(name),
                data_type,
                Some(field.is_nullable().to_string()),
                row[2].clone(),
            ]);
        } else if name == "Comment" {
            comment = row[1].clone();
        }
    }
    (columns, comment)
}

fn oracle_columns(v: &Value) -> Vec<Vec<Option<String>>> {
    v["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            vec![
                c[0].as_str().map(str::to_owned),
                c[1].as_str().map(str::to_owned),
                Some(c[2].as_bool().unwrap().to_string()),
                c[3].as_str().map(str::to_owned),
            ]
        })
        .collect()
}

/// A statement Spark 4.2.0 does not parse (`COMMENT ON COLUMN` is Spark 4.3's).
fn skipped(sql: &str) -> bool {
    sql.contains("COMMENT ON COLUMN")
}

/// `exact`: the version and the schema are the oracle's too (no earlier statement was left out).
fn assert_same_commit(got: &[Value], want: &[Value], what: &str, exact: bool) {
    let (g, w) = (
        action(got, "commitInfo").unwrap(),
        action(want, "commitInfo").unwrap(),
    );
    for key in [
        "operation",
        "operationParameters",
        "readVersion",
        "isolationLevel",
        "isBlindAppend",
        "operationMetrics",
    ] {
        if key == "readVersion" && !exact {
            continue;
        }
        assert_eq!(g[key], w[key], "{what}: commitInfo.{key}");
    }
    let (g, w) = (
        action(got, "metaData").unwrap(),
        action(want, "metaData").unwrap(),
    );
    assert_eq!(
        g.get("description"),
        w.get("description"),
        "{what}: description"
    );
    assert_eq!(g["partitionColumns"], w["partitionColumns"], "{what}");
    let schema =
        |m: &Value| -> Value { serde_json::from_str(m["schemaString"].as_str().unwrap()).unwrap() };
    if exact {
        assert_eq!(schema(g), schema(w), "{what}: schemaString");
    }
    assert!(
        action(got, "add").is_none() && action(got, "remove").is_none(),
        "{what}: a metadata commit holds no file action"
    );
}

fn replay(only: &[&str]) {
    let oracle = oracle();
    for case in oracle["cases"].as_array().unwrap() {
        let name = case["case"].as_str().unwrap();
        if !only.contains(&name) {
            continue;
        }
        let tmp = tempfile::tempdir().unwrap();
        // `KRISHIV_DDL_KEEP=<dir>` leaves each case's table there, for Spark to read back.
        let base = std::env::var_os("KRISHIV_DDL_KEEP")
            .map_or_else(|| tmp.path().to_path_buf(), |d| PathBuf::from(d).join(name));
        let dir: PathBuf = base.join(case["table"].as_str().unwrap());
        let path = dir.to_string_lossy().into_owned();
        let table = case["table"].as_str().unwrap();
        let s = Session::new().unwrap();
        for sql in case["setup"].as_array().unwrap() {
            let sql = sql
                .as_str()
                .unwrap()
                .replace("{T}", table)
                .replace("<path>", &path);
            run(&s, &sql).unwrap_or_else(|e| panic!("{name}: {sql}: {e}"));
        }
        let before = &case["before"];
        assert_eq!(state(&s, table).0, oracle_columns(before), "{name}: before");
        let mut exact = true;
        for step in case["steps"].as_array().unwrap() {
            let sql = step["sql"].as_str().unwrap().replace("<path>", &path);
            let what = format!("{name}: {sql}");
            if skipped(&sql) {
                exact &= step["error"].is_object();
                continue;
            }
            let versions = log(&dir).len();
            let got = run(&s, &sql);
            match (&step["error"], got) {
                (Value::Null, Ok(_)) => {
                    let want = &step["commits"].as_array().unwrap()[0]["actions"];
                    let commits = log(&dir);
                    assert_eq!(commits.len(), versions + 1, "{what}: one commit");
                    if action(want.as_array().unwrap(), "metaData").is_some() {
                        assert_same_commit(
                            &commits.last().unwrap().1,
                            want.as_array().unwrap(),
                            &what,
                            exact,
                        );
                    }
                }
                (Value::Null, Err(e)) => panic!("{what}: failed with {e}"),
                (want, Ok(_)) => panic!("{what}: succeeded, the oracle failed with {want}"),
                (want, Err(e)) => {
                    assert_eq!(
                        e.error_class().name(),
                        want["condition"].as_str().unwrap(),
                        "{what}: {e}"
                    );
                    assert_eq!(e.sql_state(), want["sqlstate"].as_str(), "{what}: {e}");
                    for (k, v) in want["parameters"].as_object().unwrap() {
                        assert_eq!(&param(&e, k), v.as_str().unwrap(), "{what}: {k} of {e}");
                    }
                    assert_eq!(
                        log(&dir).len(),
                        versions,
                        "{what}: a failed statement commits nothing"
                    );
                }
            }
            if let Some(after) = step.get("after") {
                let (columns, comment) = state(&s, table);
                assert_eq!(columns, oracle_columns(after), "{what}: columns");
                assert_eq!(
                    comment,
                    after["comment"].as_str().map(str::to_owned),
                    "{what}: comment"
                );
            }
        }
    }
}

#[test]
fn table_and_column_comments_match_delta_spark() {
    replay(&[
        "comment_on_table",
        "set_comment_property",
        "column_comments",
        "dbt_persist_docs",
    ]);
}

/// The Hive form `CHANGE COLUMN name name STRING COMMENT ..` (`DDL.json` `other_alters`): the comment
/// changes when the type is the column's own; another type is refused and commits nothing.
#[test]
fn the_hive_form_changes_a_delta_columns_comment() {
    let oracle = oracle();
    let case = oracle["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["case"] == "other_alters")
        .unwrap();
    let sql = case["steps"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|s| s["sql"].as_str())
        .find(|s| s.contains("full form"))
        .unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("d13");
    let s = Session::new().unwrap();
    for setup in case["setup"].as_array().unwrap() {
        let setup = setup
            .as_str()
            .unwrap()
            .replace("{T}", "d13")
            .replace("<path>", &dir.to_string_lossy());
        run(&s, &setup).unwrap_or_else(|e| panic!("{setup}: {e}"));
    }
    run(&s, sql).unwrap();
    let commits = log(&dir);
    let (_, last) = commits.last().unwrap();
    let schema = action(last, "metaData").unwrap()["schemaString"]
        .as_str()
        .unwrap();
    assert!(schema.contains(r#""comment":"full form""#), "{schema}");

    run(
        &s,
        "ALTER TABLE d13 CHANGE COLUMN name name INT COMMENT 'x'",
    )
    .unwrap_err();
    assert_eq!(log(&dir).len(), commits.len());
}

#[test]
fn add_columns_match_delta_spark() {
    replay(&["add_columns", "add_columns_positions", "add_columns_nested"]);
}

#[test]
fn not_null_changes_match_delta_spark() {
    replay(&[
        "set_not_null_with_nulls",
        "set_not_null_empty_table",
        "set_not_null_after_delete",
        "not_null_declared",
    ]);
}

/// The statements dbt-spark's macros send for a Delta model (`dbt/include/spark/macros/adapters.sql`,
/// dbt-adapters main): `create or replace table .. using delta comment '..' as select`
/// (`spark__create_table_as` with `comment_clause`), `alter table .. change column .. comment '..'`
/// (`spark__alter_column_comment`, the comment's quotes escaped with a backslash) and the
/// unparenthesized `alter table .. add columns `a` int, `b` string`
/// (`spark__alter_relation_add_remove_columns`), then a second run's `create or replace`.
#[test]
fn dbt_spark_persist_docs_and_on_schema_change_statements() {
    let tmp = tempfile::tempdir().unwrap();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", tmp.path().to_str().unwrap())
        .build()
        .unwrap();
    let dir = tmp.path().join("orders");
    let comment_of_table = || state(&s, "orders").1;
    run(
        &s,
        "create or replace table `default`.`orders` using delta comment 'it\\'s a model' \
         as select 1 as id, 'a' as name",
    )
    .unwrap();
    assert_eq!(comment_of_table().as_deref(), Some("it's a model"));
    run(
        &s,
        "alter table `default`.`orders` change column\n id\n comment 'the \\'id\\'';",
    )
    .unwrap();
    run(
        &s,
        "alter table `default`.`orders` change column `name` comment 'display name'",
    )
    .unwrap();
    run(
        &s,
        "alter table `default`.`orders` add columns\n `extra` int,\n `note` string",
    )
    .unwrap();
    let (columns, comment) = state(&s, "orders");
    assert_eq!(comment.as_deref(), Some("it's a model"));
    let column = |name: &str| {
        columns
            .iter()
            .find(|c| c[0].as_deref() == Some(name))
            .unwrap()
            .clone()
    };
    assert_eq!(column("id")[3].as_deref(), Some("the 'id'"));
    assert_eq!(column("name")[3].as_deref(), Some("display name"));
    assert_eq!(column("extra")[1].as_deref(), Some("int"));
    assert_eq!(column("note")[1].as_deref(), Some("string"));
    let operations: Vec<String> = log(&dir)
        .iter()
        .map(|(_, actions)| {
            action(actions, "commitInfo").unwrap()["operation"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(
        operations[1..],
        ["CHANGE COLUMN", "CHANGE COLUMN", "ADD COLUMNS"]
    );
    // The old rows read NULL in the new columns, and a later insert fills them.
    run(
        &s,
        "insert into `default`.`orders` (id, name, extra) values (2, 'b', 7)",
    )
    .unwrap();
    let rows = rows(
        &run(
            &s,
            "select cast(id as string), cast(extra as string), note from `default`.`orders` order by id",
        )
        .unwrap(),
    );
    assert_eq!(
        rows,
        [
            vec![Some("1".to_owned()), None, None],
            vec![Some("2".to_owned()), Some("7".to_owned()), None],
        ]
    );
    // The next run replaces the table in place; the comment is the new statement's.
    run(
        &s,
        "create or replace table `default`.`orders` using delta comment 'second run' \
         as select 3 as id, 'c' as name",
    )
    .unwrap();
    assert_eq!(comment_of_table().as_deref(), Some("second run"));
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// A column-mapped table (an oracle table: names `id`, `a2`, `s`, `p`, `b`) takes a comment and
/// `DROP NOT NULL` with its mapping metadata kept, and refuses `ADD COLUMNS` by name: the new
/// column would need a physical name and an id.
#[test]
fn a_column_mapped_table_takes_comments_and_new_columns() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    copy_dir(
        &Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/delta-4.4.1/column-mapping-name"),
        &dir,
    );
    let s = Session::new().unwrap();
    run(
        &s,
        &format!("CREATE TABLE cm USING delta LOCATION '{}'", dir.display()),
    )
    .unwrap();
    // The newest `metaData` of the log (the fixture's last commit may hold none).
    let latest_meta = |commits: &[(u64, Vec<Value>)]| -> Vec<Value> {
        commits
            .iter()
            .rev()
            .find(|(_, a)| action(a, "metaData").is_some())
            .unwrap()
            .1
            .clone()
    };
    let mapping_of = |actions: &[Value]| -> Value {
        let schema: Value = serde_json::from_str(
            action(actions, "metaData").unwrap()["schemaString"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        let a2 = schema["fields"]
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f["name"] == "a2")
            .unwrap();
        serde_json::json!([
            a2["metadata"]["delta.columnMapping.physicalName"],
            a2["metadata"]["delta.columnMapping.id"]
        ])
    };
    let original = mapping_of(&latest_meta(&log(&dir)));
    assert!(
        original[0].is_string() && original[1].is_number(),
        "{original}"
    );
    run(
        &s,
        "ALTER TABLE cm ALTER COLUMN a2 COMMENT 'renamed column'",
    )
    .unwrap();
    run(&s, "ALTER TABLE cm ALTER COLUMN id DROP NOT NULL").unwrap();
    run(&s, "COMMENT ON TABLE cm IS 'mapped'").unwrap();
    let commits = log(&dir);
    let last = &commits.last().unwrap().1;
    let meta = action(last, "metaData").unwrap();
    assert_eq!(meta["description"], "mapped");
    let schema: Value = serde_json::from_str(meta["schemaString"].as_str().unwrap()).unwrap();
    let a2 = schema["fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["name"] == "a2")
        .unwrap();
    assert_eq!(a2["metadata"]["comment"], "renamed column");
    assert_eq!(mapping_of(last), original, "the mapping metadata is kept");
    assert_eq!(meta["configuration"]["delta.columnMapping.mode"], "name");
    // The table still reads through its mapping.
    let read = rows(&run(&s, "select cast(id as string), a2 from cm where id = 1").unwrap());
    assert_eq!(read, [vec![Some("1".to_owned()), Some("a1".to_owned())]]);
    // A new column takes the next id and a fresh physical name (D4).
    let max_id = |meta: &Value| -> i64 {
        meta["configuration"]["delta.columnMapping.maxColumnId"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap()
    };
    let before = max_id(action(&latest_meta(&log(&dir)), "metaData").unwrap());
    run(&s, "ALTER TABLE cm ADD COLUMNS (extra INT)").unwrap();
    let commits = log(&dir);
    let meta = action(&commits.last().unwrap().1, "metaData")
        .unwrap()
        .clone();
    let schema: Value = serde_json::from_str(meta["schemaString"].as_str().unwrap()).unwrap();
    let extra = schema["fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["name"] == "extra")
        .unwrap();
    assert!(
        extra["metadata"]["delta.columnMapping.physicalName"]
            .as_str()
            .is_some_and(|n| n.starts_with("col-")),
        "{extra}"
    );
    assert_eq!(max_id(&meta), before + 1);
    assert_eq!(extra["metadata"]["delta.columnMapping.id"], before + 1);
}

/// A nested column name is a Delta table's: any other table refuses it by name.
#[test]
fn a_nested_column_name_is_refused_on_a_table_that_is_not_delta() {
    let tmp = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    run(
        &s,
        &format!(
            "CREATE TABLE pq (id INT, s STRUCT<x: INT>) USING parquet LOCATION '{}'",
            tmp.path().join("pq").display()
        ),
    )
    .unwrap();
    let sql = "ALTER TABLE pq ADD COLUMNS (s.z INT)";
    let e = run(&s, sql).unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "KRISHIV_UNSUPPORTED_FEATURE",
        "{sql}: {e}"
    );
    assert!(
        param(&e, "feature").contains("nested column name"),
        "{sql}: {e}"
    );
    // Spark's own refusal for a file-source table.
    let sql = "ALTER TABLE pq ALTER COLUMN s.x COMMENT 'nested'";
    let e = run(&s, sql).unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        "{sql}: {e}"
    );
    assert!(
        param(&e, "operation").contains("ALTER COLUMN with qualified column"),
        "{sql}: {e}"
    );
}

/// A collated string would carry Krishiv's private type tag into the log, where delta-spark
/// reads a plain string: refused by name, and nothing is committed.
#[test]
fn a_collated_column_is_not_added_to_a_delta_table() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("c");
    let s = Session::new().unwrap();
    run(
        &s,
        &format!(
            "CREATE TABLE c (id INT) USING delta LOCATION '{}'",
            dir.display()
        ),
    )
    .unwrap();
    let before = log(&dir).len();
    let e = run(
        &s,
        "ALTER TABLE c ADD COLUMNS (v STRING COLLATE UNICODE_CI)",
    )
    .unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        "{e}"
    );
    assert_eq!(
        param(&e, "operation"),
        "ALTER TABLE ... ADD COLUMNS of a collated string or a user-defined type column",
        "{e}"
    );
    assert_eq!(log(&dir).len(), before);
}

/// What delta-spark 4.4.1 refuses in a new column or accepts as a distinct name (a probe on a
/// Spark 4.2.0 run, 2026-12-16): NOT NULL at any depth, a character of ` ,;{}()\n\t=` in any name,
/// and `s.z` beside `` `s.z` ``.
#[test]
fn new_column_names_and_nullability_are_checked_as_delta_spark_checks_them() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("n");
    let s = Session::new().unwrap();
    run(
        &s,
        &format!(
            "CREATE TABLE n (id BIGINT, s STRUCT<x: INT>) USING delta LOCATION '{}'",
            dir.display()
        ),
    )
    .unwrap();
    let commits = log(&dir).len();
    for (sql, class, key, value) in [
        (
            "ALTER TABLE n ADD COLUMNS (d STRUCT<x: INT NOT NULL>)",
            "DELTA_OPERATION_NOT_ALLOWED",
            "operation",
            "NOT NULL in ALTER TABLE ADD COLUMNS",
        ),
        (
            "ALTER TABLE n ADD COLUMNS (d ARRAY<STRUCT<x: INT NOT NULL>>)",
            "DELTA_OPERATION_NOT_ALLOWED",
            "operation",
            "NOT NULL in ALTER TABLE ADD COLUMNS",
        ),
        (
            "ALTER TABLE n ADD COLUMNS (`bad name` INT)",
            "DELTA_INVALID_CHARACTERS_IN_COLUMN_NAMES",
            "invalidColumnNames",
            "bad name",
        ),
        (
            "ALTER TABLE n ADD COLUMNS (s.`a=b` INT)",
            "DELTA_INVALID_CHARACTERS_IN_COLUMN_NAMES",
            "invalidColumnNames",
            "s.a=b",
        ),
        (
            "ALTER TABLE n ADD COLUMNS (s.z INT, s.Z INT)",
            "COLUMN_ALREADY_EXISTS",
            "columnName",
            "`s`.`Z`",
        ),
    ] {
        let e = run(&s, sql).unwrap_err();
        assert_eq!(e.error_class().name(), class, "{sql}: {e}");
        assert_eq!(param(&e, key), value, "{sql}: {e}");
    }
    assert_eq!(log(&dir).len(), commits, "nothing was committed");
    // `s.z` and a column named `s.z` are two names, written with the dotted one quoted.
    run(&s, "ALTER TABLE n ADD COLUMNS (s.z INT, `s.z` INT)").unwrap();
    let last = log(&dir).pop().unwrap().1;
    let info = action(&last, "commitInfo").unwrap();
    assert_eq!(
        info["operationParameters"]["columns"],
        r#"[{"column":{"name":"s.z","type":"integer","nullable":true,"metadata":{}}},{"column":{"name":"`s.z`","type":"integer","nullable":true,"metadata":{}}}]"#
    );
    run(&s, "ALTER TABLE n ALTER COLUMN `s.z` COMMENT 'dotted'").unwrap();
    let last = log(&dir).pop().unwrap().1;
    assert_eq!(
        action(&last, "commitInfo").unwrap()["operationParameters"]["column"],
        r#"{"name":"`s.z`","type":"integer","nullable":true,"metadata":{"comment":"dotted"}}"#
    );
}

/// A new type or position of a column is refused by name; it must not run as another change
/// (`DROP NOT NULL`) of the column.
#[test]
fn a_column_type_or_position_change_is_refused_and_leaves_the_table() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let s = Session::new().unwrap();
    run(
        &s,
        &format!(
            "CREATE TABLE ty (id INT NOT NULL, v INT NOT NULL) USING delta LOCATION '{}'",
            dir.display()
        ),
    )
    .unwrap();
    let before = log(&dir);
    for change in [
        "ALTER COLUMN v TYPE BIGINT",
        "ALTER COLUMN v FIRST",
        "ALTER COLUMN id AFTER v",
        "REPLACE COLUMNS (id INT)",
    ] {
        let error = run(&s, &format!("ALTER TABLE ty {change}")).unwrap_err();
        assert_eq!(
            error.error_class().name(),
            "UNSUPPORTED_FEATURE.TABLE_OPERATION",
            "{change}: {error}"
        );
    }
    assert_eq!(log(&dir), before);
}
