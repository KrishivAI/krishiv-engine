// SPDX-License-Identifier: Apache-2.0
//! The changelog reader against Spark's `create_changelog_view` (Spark 4.1.0 + Iceberg 1.12.0,
//! `tests/scripts/gen_iceberg_changelog_goldens.py`): for every snapshot and every ancestor of
//! it, the same rows with the same ordinal, commit snapshot and columns. Spark drops the rows a
//! copy-on-write commit carried over, which is each snapshot's changes summed.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, KrishivError};
use serde_json::Value;

use super::range::{ChangelogOptions, range_changes};
use super::rows::snapshot_source;
use super::rows::tests::{Rows, delta, read, table_at};
use super::{SnapshotChanges, file_changes};
use crate::iceberg_v0::oracle_tests::{Oracle, open_table_in};

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/iceberg-1.12.0/changelog")
}

pub(super) fn open(name: &str) -> (Oracle, Value, Vec<i64>) {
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

pub(super) fn index(value: &Value) -> usize {
    usize::try_from(value.as_u64().unwrap()).unwrap()
}

/// (ordinal, commit snapshot) -> the rows it inserted (+) and retracted (-).
pub(super) type Changes = BTreeMap<(usize, i64), Rows>;

pub(super) fn spark(range: &Value, ids: &[i64]) -> Changes {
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

/// The changes of the range `(from, to]` as the options of a changelog read name it.
fn by_options(
    o: &Oracle,
    from: i64,
    to: i64,
    more: &[(&str, &str)],
) -> Result<Vec<SnapshotChanges>, KrishivError> {
    let (from, to) = (from.to_string(), to.to_string());
    let ids = [("start-snapshot-id", &*from), ("end-snapshot-id", &*to)];
    let options = ChangelogOptions::parse(ids.into_iter().chain(more.iter().copied()))?;
    o.rt.block_on(range_changes(&o.table, &options))
}

/// The rows of `changes`, each source with `columns`.
fn rows_of(o: &Oracle, changes: &[SnapshotChanges], columns: &[&str], what: &str) -> Changes {
    let mut got = Changes::new();
    for snapshot in changes {
        let source =
            o.rt.block_on(snapshot_source(&o.table, snapshot, &Config::new()))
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
    got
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
        let want = spark(range, &ids);
        let diffed =
            o.rt.block_on(file_changes(&o.table, Some(from), to))
                .unwrap();
        assert_eq!(rows_of(&o, &diffed, &columns, &what), want, "{what}");
        let listed = by_options(&o, from, to, &[]).unwrap();
        assert_eq!(rows_of(&o, &listed, &columns, &what), want, "{what}");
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

        let what = format!("{name} ({from}, {to}]");
        let refused = by_options(&o, from, to, &[]).unwrap_err();
        let class = ErrorClass::KrishivIcebergChangelogDeleteFiles;
        assert_eq!(refused.error_class(), class, "{what}");
        let text = "Delete files are currently not supported in changelog scans";
        assert!(refused.to_string().contains(text), "{refused}");
        let read_deletes = [("krishiv.read-delete-files", "TRUE")];
        let mut sum = table_at(&o.rt, &o.table, from);
        for snapshot in by_options(&o, from, to, &read_deletes).unwrap() {
            let config = Config::new();
            let source = snapshot_source(&o.table, &snapshot, &config);
            let mut rows = Rows::new();
            read(&o.rt, o.rt.block_on(source).unwrap(), &mut rows);
            for (row, weight) in rows {
                *sum.entry(row).or_default() += weight;
            }
        }
        sum.retain(|_, weight| *weight != 0);
        assert_eq!(sum, table_at(&o.rt, &o.table, to), "{what}");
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
