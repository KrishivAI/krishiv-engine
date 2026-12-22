// SPDX-License-Identifier: Apache-2.0
//! The changelog reader against Spark's `create_changelog_view` (Spark 4.1.0 + Iceberg 1.12.0,
//! `tests/scripts/gen_iceberg_changelog_goldens.py`): for every snapshot and every ancestor of
//! it, the same rows with the same ordinal, commit snapshot and columns. Spark drops the rows a
//! copy-on-write commit carried over, which is each snapshot's changes summed.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use krishiv_common::config::Config;
use serde_json::Value;

use super::file_changes;
use super::rows::snapshot_source;
use super::rows::tests::{Rows, delta, read, table_at};
use crate::iceberg_v0::oracle_tests::{Oracle, open_table_in};

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/iceberg-1.12.0/changelog")
}

fn open(name: &str) -> (Oracle, Value, Vec<i64>) {
    let text = std::fs::read_to_string(root().join("wh/EXPECTED.json")).unwrap();
    let exp: Value = serde_json::from_str(&text).unwrap();
    let ids = exp[name]["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|id| id.as_i64().unwrap())
        .collect();
    (open_table_in(&root(), name, &exp), exp[name].clone(), ids)
}

fn index(value: &Value) -> usize {
    usize::try_from(value.as_u64().unwrap()).unwrap()
}

/// (ordinal, commit snapshot) -> the rows it inserted (+) and retracted (-).
type Changes = BTreeMap<(usize, i64), Rows>;

fn spark(range: &Value, ids: &[i64]) -> Changes {
    let mut out = Changes::new();
    for row in range["rows"].as_array().unwrap() {
        let row = row.as_array().unwrap();
        let (data, meta) = row.split_at(row.len() - 3);
        let cells: Vec<String> = data
            .iter()
            .map(|v| match v {
                Value::Null => "NULL".to_owned(),
                Value::String(s) => s.clone(),
                other => other.to_string(),
            })
            .collect();
        let weight = match meta[0].as_str().unwrap() {
            "INSERT" => 1,
            "DELETE" => -1,
            other => panic!("change type {other}"),
        };
        let rows = out.entry((index(&meta[1]), ids[index(&meta[2])]));
        *rows.or_default().entry(cells.join("|")).or_default() += weight;
    }
    out
}

fn matches_spark(name: &str) {
    let (o, table, ids) = open(name);
    let ranges = table["ranges"].as_array().unwrap();
    assert!(!ranges.is_empty());
    for range in ranges {
        let (from, to) = (ids[index(&range["start"])], ids[index(&range["end"])]);
        let what = format!("{name} ({from}, {to}]");
        assert_eq!(range["error"], Value::Null, "{what}");
        let columns = range["columns"].as_array().unwrap();
        let columns: Vec<&str> = columns[..columns.len() - 3]
            .iter()
            .map(|c| c.as_str().unwrap())
            .collect();
        let mut got = Changes::new();
        for snapshot in
            o.rt.block_on(file_changes(&o.table, Some(from), to))
                .unwrap()
        {
            let source =
                o.rt.block_on(snapshot_source(&o.table, &snapshot, &Config::new()))
                    .unwrap();
            let schema = source.schema();
            let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
            assert_eq!(names, columns, "{what}");
            let mut rows = Rows::new();
            read(&o.rt, Arc::clone(&source), &mut rows);
            if !rows.is_empty() {
                got.insert((snapshot.ordinal, snapshot.snapshot_id), rows);
            }
        }
        assert_eq!(got, spark(range, &ids), "{what}");
    }
}

#[test]
fn appends_dml_and_a_compaction() {
    matches_spark("cow");
}

#[test]
fn equal_rows() {
    matches_spark("duplicates");
}

#[test]
fn a_dropped_and_a_replaced_partition() {
    matches_spark("overwritten");
}

#[test]
fn a_schema_changed_within_and_after_the_range() {
    matches_spark("evolved");
}

#[test]
fn a_history_with_a_rollback() {
    matches_spark("rolled_back");
}

/// Spark 4.1 + Iceberg 1.12 refuses a range that has delete files. Krishiv reads it, so the
/// check is against the two snapshots.
fn reads_what_spark_refuses(name: &str) {
    let (o, table, ids) = open(name);
    for range in table["ranges"].as_array().unwrap() {
        assert_eq!(
            range["error"],
            "java.lang.UnsupportedOperationException: Delete files are currently not supported in changelog scans"
        );
        let (from, to) = (ids[index(&range["start"])], ids[index(&range["end"])]);
        let mut rows = table_at(&o.rt, &o.table, from);
        for (row, weight) in delta(&o.rt, &o.table, Some(from), to) {
            *rows.entry(row).or_default() += weight;
        }
        rows.retain(|_, weight| *weight != 0);
        assert_eq!(rows, table_at(&o.rt, &o.table, to), "{name} ({from}, {to}]");
    }
}

#[test]
fn position_deletes() {
    reads_what_spark_refuses("pos_deletes");
}

#[test]
fn deletion_vectors() {
    reads_what_spark_refuses("dvs");
}
