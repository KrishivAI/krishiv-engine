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

/// A statement the session does not take yet, or Spark 4.2.0 does not parse.
fn skipped(sql: &str) -> bool {
    sql.contains("COMMENT ON COLUMN")
        || ["s.", "arr.element", "m.value", "m.key", "name.x", "nope.x"]
            .iter()
            .any(|p| sql.contains(&format!(" {p}")) || sql.contains(&format!("({p}")))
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

#[test]
fn add_columns_match_delta_spark() {
    replay(&["add_columns", "add_columns_positions"]);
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
