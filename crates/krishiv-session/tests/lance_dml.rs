// SPDX-License-Identifier: Apache-2.0
//! `INSERT`, `DELETE` and `UPDATE` of a Lance table through SQL, and its hidden columns, against
//! what lance-spark 0.9.0 on Spark 4.2.0 recorded (`DML.json` of `gen_lance_fixtures.py`).
//!
//! The connector's own tests compare the rows' places after each change. Here a statement's
//! table rows, versions and error are compared: what needs the SQL layer.
#![cfg(test)]

use std::path::Path;

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::Session;
use serde_json::Value;

/// The recorded steps of the case `name`, after its `create`.
fn steps(name: &str) -> Vec<Value> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/lance-spark-0.9.0/DML.json");
    let cases: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let steps = cases[name].as_array().unwrap();
    assert_eq!(steps[0]["step"], "create", "{name}");
    steps[1..].to_vec()
}

/// The rows of `statement`, each value as text.
fn run(s: &Session, statement: &str) -> Result<Vec<Vec<Option<String>>>, KrishivError> {
    let batches = block_on(async { s.sql(statement).await?.collect().await })?;
    let mut rows = Vec::new();
    for batch in batches {
        let text =
            |c: &arrow_array::ArrayRef| arrow_cast::cast(c, &arrow_schema::DataType::Utf8).unwrap();
        let columns: Vec<_> = batch.columns().iter().map(text).collect();
        for row in 0..batch.num_rows() {
            let value = |c: &arrow_array::ArrayRef| {
                let c = c.as_string::<i32>();
                arrow_array::Array::is_valid(c, row).then(|| c.value(row).to_owned())
            };
            rows.push(columns.iter().map(value).collect());
        }
    }
    Ok(rows)
}

/// The recorded `rows` in the order of `columns`, each value as text.
fn recorded(rows: &Value, columns: &[&str]) -> Vec<Vec<Option<String>>> {
    let text = |v: &Value| match v {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    };
    let row = |r: &Value| columns.iter().map(|c| text(&r[*c])).collect();
    rows.as_array().unwrap().iter().map(row).collect()
}

/// The table `t` the recorded cases start from: six rows `(i, "s{i}", i % 2)`.
fn create(s: &Session, path: &str, stable: bool) {
    let rows: Vec<_> = (0..6)
        .map(|i| format!("({i}, 's{i}', {})", i % 2))
        .collect();
    let query = format!("SELECT * FROM VALUES {} AS v(id, s, k)", rows.join(", "));
    let writer = block_on(s.sql(&query)).unwrap().write().format("lance");
    let writer = writer.option(
        "enable_stable_row_ids",
        if stable { "true" } else { "false" },
    );
    block_on(writer.mode("errorifexists").save(path)).unwrap();
    let declared = format!("CREATE TABLE t USING lance LOCATION '{path}'");
    run(s, &declared).unwrap();
}

/// Whether version `version` of the table at `path` can be read.
fn has_version(s: &Session, path: &str, version: u64) -> bool {
    let query = format!("SELECT id FROM lance.`{path}` VERSION AS OF {version}");
    run(s, &query).is_ok()
}

const OWN: [&str; 3] = ["id", "s", "k"];
const ALL: [&str; 8] = [
    "id",
    "s",
    "k",
    "_rowid",
    "_rowaddr",
    "_fragid",
    "_row_created_at_version",
    "_row_last_updated_at_version",
];

/// Replays the case `{kind}, [no ]stable row ids`, with its rows' columns `compared` of the
/// `SELECT *` steps. Returns how many statements it compared.
fn replay(kind: &str, stable: bool, compared: &[&str]) -> usize {
    let case = format!("{kind}, {}stable row ids", if stable { "" } else { "no " });
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("t.lance").to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    create(&s, &path, stable);

    let mut done = 0;
    for step in steps(&case) {
        let recorded_statement = step["step"].as_str().unwrap();
        // Krishiv makes no new Lance table with `CREATE TABLE`.
        if recorded_statement.starts_with("CREATE TABLE") {
            continue;
        }
        let words = recorded_statement.split(' ').map(|word| {
            let table = word.starts_with("lance.db.");
            if table { "t" } else { word }
        });
        let statement = words.collect::<Vec<_>>().join(" ");
        let context = format!("{case}: {statement}");
        let error = &step["error"];
        if statement.contains("WHERE _fragid = 1") {
            // lance-spark 0.9.0 fails on this one; Krishiv answers it.
            assert!(error.is_object(), "{context}");
            assert_eq!(run(&s, &statement).unwrap(), [[Some("6".to_owned())]]);
        } else if error.is_object() {
            let e = run(&s, &statement).unwrap_err();
            assert_eq!(e.error_class().name(), error["class"], "{context}: {e}");
            assert_eq!(e.sql_state(), error["sqlstate"].as_str(), "{context}: {e}");
        } else if statement.starts_with("SELECT *") {
            let query = format!("SELECT {} FROM t ORDER BY id, s", compared.join(", "));
            let expected = recorded(&step["rows"], compared);
            assert_eq!(run(&s, &query).unwrap(), expected, "{context}");
        } else if statement.starts_with("SELECT") {
            let expected = recorded(&step["rows"], &["id"]);
            assert_eq!(run(&s, &statement).unwrap(), expected, "{context}");
        } else {
            run(&s, &statement).unwrap_or_else(|e| panic!("{context}: {e}"));
        }
        if let Some(versions) = step["state"]["versions"].as_array() {
            let newest = versions.last().unwrap().as_u64().unwrap();
            assert!(has_version(&s, &path, newest), "{context}");
            assert!(!has_version(&s, &path, newest + 1), "{context}");
        }
        done += 1;
    }
    done
}

#[test]
fn hidden_columns_answer_as_lance_spark_does() {
    for stable in [false, true] {
        assert_eq!(replay("metadata columns", stable, &ALL), 10);
    }
}

#[test]
fn deletes_do_what_lance_spark_does() {
    for stable in [false, true] {
        assert_eq!(replay("delete", stable, &OWN), 13);
    }
}

#[test]
fn updates_do_what_lance_spark_does() {
    for stable in [false, true] {
        assert_eq!(replay("update", stable, &OWN), 13);
    }
}

/// A listed hidden column is an extra one only when the table has every other listed column.
#[test]
fn an_insert_names_the_hidden_columns_it_cannot_write() {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("t.lance").to_string_lossy().into_owned();
    let s = Session::new().unwrap();
    create(&s, &path, false);
    let refused = |columns: &str, values: &str| {
        let e = run(&s, &format!("INSERT INTO t ({columns}) VALUES ({values})")).unwrap_err();
        (e.error_class(), e.to_string())
    };

    let (class, text) = refused("id, _ROWID, _fragid", "1, 1, 1");
    assert_eq!(class, ErrorClass::IncompatibleDataForTableExtraColumns);
    assert!(text.contains("`_ROWID`, `_fragid`"), "{text}");
    let (class, _) = refused("_rowid, nope", "1, 1");
    assert_eq!(class, ErrorClass::UnresolvedColumnWithSuggestion);
    let (class, _) = refused("id, _metadata", "1, 1");
    assert_eq!(class, ErrorClass::UnresolvedColumnWithSuggestion);
    assert!(!has_version(&s, &path, 2));
}
