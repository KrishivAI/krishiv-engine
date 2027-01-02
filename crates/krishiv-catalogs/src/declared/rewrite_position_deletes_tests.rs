// SPDX-License-Identifier: Apache-2.0
//! `rewrite_position_delete_files` on v2 tables and on v3 tables upgraded from v2, against what Spark 4.1.4 with
//! Iceberg 1.12.0 did (`tests/fixtures/iceberg-1.12.0/w2a_goldens.json`).

use std::collections::BTreeMap;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use krishiv_common::error::KrishivError;
use serde_json::{Value, json};

use super::rewrite_partial_tests::{COUNTS, Table, assert_error, golden_of, sql, text};

/// The counts of the delete files a commit adds, besides [`COUNTS`].
const DELETE_COUNTS: [&str; 6] = [
    "added-delete-files",
    "added-position-delete-files",
    "added-position-deletes",
    "added-dvs",
    "removed-dvs",
    "changed-partition-count",
];

const REWRITE_ALL: (&str, &str) = ("rewrite-all", "true");

fn golden(case: &str) -> Value {
    golden_of("rewrite_position_delete_files", case)
}

/// `(i, i % 2)` for every `i` of `ids`, in one statement.
fn insert(ids: std::ops::Range<i32>) -> String {
    let rows: Vec<_> = ids.map(|i| format!("({i}, {})", i % 2)).collect();
    format!("INSERT INTO lake.db.t VALUES {}", rows.join(", "))
}

fn delete(id: i32) -> String {
    format!("DELETE FROM lake.db.t WHERE id = {id}")
}

/// The procedure's one row; its columns are `INT` and `BIGINT`.
fn rewrite(
    table: &Table,
    options: &[(&str, &str)],
    filter: Option<&str>,
) -> Result<BTreeMap<String, i64>, KrishivError> {
    let mut call = "CALL lake.system.rewrite_position_delete_files(table => 'db.t'".to_owned();
    if !options.is_empty() {
        let options: Vec<_> = options
            .iter()
            .map(|(k, v)| format!("'{k}', '{v}'"))
            .collect();
        call.push_str(&format!(", options => map({})", options.join(", ")));
    }
    if let Some(filter) = filter {
        call.push_str(&format!(", where => '{filter}'"));
    }
    call.push(')');
    let batches = sql(&table.s, &call)?;
    let batch = batches.iter().find(|b| b.num_rows() > 0).unwrap();
    assert_eq!(batch.num_rows(), 1);
    let schema = batch.schema();
    Ok(schema
        .fields()
        .iter()
        .zip(batch.columns())
        .map(|(f, c)| {
            // `as_primitive` fails on a column of another type.
            let value = if f.name().ends_with("_bytes_count") {
                c.as_primitive::<Int64Type>().value(0)
            } else {
                i64::from(c.as_primitive::<Int32Type>().value(0))
            };
            (f.name().clone(), value)
        })
        .collect())
}

/// The table's rows, by id.
fn rows(table: &Table) -> Value {
    let batches = sql(&table.s, "SELECT id, p FROM lake.db.t ORDER BY id").unwrap();
    let mut out = Vec::new();
    for batch in &batches {
        let id = batch.column(0).as_primitive::<Int32Type>();
        let p = batch.column(1).as_primitive::<Int32Type>();
        out.extend((0..batch.num_rows()).map(|i| json!([id.value(i), p.value(i)])));
    }
    Value::Array(out)
}

fn size_free(operation: &Value, summary: &Value) -> BTreeMap<String, String> {
    let mut out = BTreeMap::from([("operation".to_owned(), text(operation))]);
    for key in COUNTS.into_iter().chain(DELETE_COUNTS) {
        if !summary[key].is_null() {
            out.insert(key.to_owned(), text(&summary[key]));
        }
    }
    out
}

/// The commits since the last check are the golden's, and so are the rows where it has them.
fn assert_commits(table: &mut Table, golden: &Value, case: &str) {
    let snapshots = table.snapshots();
    let made: Vec<_> = snapshots
        .iter()
        .skip(table.before)
        .map(|s| size_free(&s["summary"]["operation"], &s["summary"]))
        .collect();
    let expected: Vec<_> = golden["snapshots_added"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| size_free(&s["operation"], &s["summary"]))
        .collect();
    assert_eq!(made, expected, "{case}");
    table.before = snapshots.len();
    if !golden["rows"].is_null() {
        assert_eq!(rows(table), golden["rows"], "{case}");
    }
}

/// Calls the procedure and compares its row and commits with `case`. Byte counts differ between writers: only whether
/// there are any is compared.
fn check(table: &mut Table, case: &str, options: &[(&str, &str)], filter: Option<&str>) {
    let golden = golden(case);
    let row = rewrite(table, options, filter).unwrap();
    let expected = golden["row"][0].as_object().unwrap();
    assert_eq!(row.len(), expected.len(), "{case}");
    for (name, value) in expected {
        let (made, value) = (row[name], value.as_i64().unwrap());
        if name.ends_with("_bytes_count") {
            assert_eq!(made > 0, value > 0, "{case}: {name} is {made}");
        } else {
            assert_eq!(made, value, "{case}: {name}");
        }
    }
    assert_commits(table, &golden, case);
    sql(&table.s, "REFRESH TABLE lake.db.t").unwrap();
}

/// The table's metadata becomes format v3, as `ALTER TABLE … SET TBLPROPERTIES ('format-version'='3')` makes it.
pub(super) fn upgrade(table: &Table) {
    {
        let mut lake = table.lake.lock().unwrap();
        lake.metadata["format-version"] = json!(3);
        lake.metadata["next-row-id"] = json!(0);
    }
    sql(&table.s, "REFRESH TABLE lake.db.t").unwrap();
}

#[test]
fn v2_position_deletes_are_packed_by_partition() {
    let mut statements = vec![insert(0..20), insert(100..110)];
    statements.extend([0, 1, 2, 3, 101].map(delete));
    let mut table = Table::after(&statements);
    check(&mut table, "v2_default", &[], None);
    check(&mut table, "v2_rewrite_all", &[REWRITE_ALL], None);
    check(&mut table, "v2_where", &[REWRITE_ALL], Some("p = 0"));
    let case = "v2_rewrite_data_files_only_option";
    assert_error(
        rewrite(&table, &[("remove-dangling-deletes", "true")], None),
        &golden(case),
    );
    assert_commits(&mut table, &golden(case), case);
}

/// The positions of a data file that was rewritten away are dropped.
#[test]
fn dangling_positions_are_dropped() {
    let mut table = Table::after(&[
        "INSERT INTO lake.db.t VALUES (100, 1), (101, 1)".to_owned(),
        "INSERT INTO lake.db.t VALUES (1, 0), (2, 0), (3, 0)".to_owned(),
        "INSERT INTO lake.db.t VALUES (11, 0), (12, 0), (13, 0)".to_owned(),
        delete(1),
        delete(11),
    ]);
    let setup = [
        ("min-input-files", "1"),
        ("delete-file-threshold", "1"),
        ("remove-dangling-deletes", "false"),
    ];
    table.rewrite_where(&setup, Some("id < 10")).unwrap();
    assert_commits(&mut table, &golden("dangling_setup"), "dangling_setup");
    sql(&table.s, "REFRESH TABLE lake.db.t").unwrap();
    check(&mut table, "dangling_rewrite_all", &[REWRITE_ALL], None);
}

fn upgraded() -> Table {
    let mut statements = vec![insert(0..10)];
    statements.extend([0, 2, 1].map(delete));
    let table = Table::after(&statements);
    upgrade(&table);
    table
}

/// On v3 the position delete files become deletion vectors; a table with nothing but those is left alone.
#[test]
fn v3_position_deletes_become_deletion_vectors() {
    let mut table = upgraded();
    check(&mut table, "v3_default", &[], None);
    check(&mut table, "v3_rewrite_all", &[REWRITE_ALL], None);
    check(&mut table, "v3_only_dvs_rewrite_all", &[REWRITE_ALL], None);
}

/// One partition already has a deletion vector, the other still a position delete file.
#[test]
fn v3_rewrites_deletion_vectors_along_with_position_deletes() {
    let mut table = upgraded();
    sql(&table.s, &delete(4)).unwrap();
    assert_commits(&mut table, &golden("v3_mixed_delete"), "v3_mixed_delete");
    sql(&table.s, "REFRESH TABLE lake.db.t").unwrap();
    check(&mut table, "v3_mixed_rewrite_all", &[REWRITE_ALL], None);
}
