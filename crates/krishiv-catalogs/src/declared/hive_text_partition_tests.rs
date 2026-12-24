// SPDX-License-Identifier: Apache-2.0
//! Hive text tables whose partitions differ from the table, against Spark: every case of
//! `tests/fixtures/spark-{4.2.0,3.5.9}/hive-text-partitions.json` (written by
//! `tests/scripts/gen_hive_text_partition_goldens.py`) is served by a fake metastore over the same bytes.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use krishiv_common::error::ErrorClass;
use serde_json::Value;

use super::hive_partition_tests::{add, compare, read, session};
use crate::hive::fake_metastore::{FakeMetastore, State};

/// What Krishiv answers where Spark does not answer the same.
enum Ours {
    /// These rows.
    Rows(&'static [&'static [&'static str]]),
    /// The table is refused.
    Refused,
}

/// A case, the end of the query (empty for the whole table, `*` for every query) and Krishiv's answer.
const DIFFERENT: [(&str, &str, Ours); 13] = [
    // Two partitions at one location have two values for each file.
    ("folder_shared", "*", Ours::Refused),
    // Spark reads these through Hive's Parquet and string conversions, and fails on a text partition of a
    // Parquet table.
    ("parquet_partition", "*", Ours::Refused),
    ("parquet_table", "*", Ours::Refused),
    ("csv_partition", "*", Ours::Refused),
    // Spark fails: a partition's directory is missing, or has a directory in it.
    ("folder_missing", "", Ours::Rows(&[&["1", "x", "a"]])),
    ("folder_missing", "k = 'gone'", Ours::Rows(&[])),
    ("folder_nested", "", Ours::Rows(&[&["1", "x", "a"]])),
    // Spark keeps the default partition for `IS NULL` and then shows its text.
    ("type_string", "k IS NULL", Ours::Rows(&[])),
    ("type_string", "k IS NULL AND a = 2", Ours::Rows(&[])),
    ("type_char", "k IS NULL", Ours::Rows(&[])),
    ("type_varchar", "k IS NULL", Ours::Rows(&[])),
    ("type_binary", "k IS NULL", Ours::Rows(&[])),
    ("type_two_keys", "y = 2024 AND r IS NULL", Ours::Rows(&[])),
];

fn fixture(version: &str) -> serde_json::Map<String, Value> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
        "../../tests/fixtures/spark-{version}/hive-text-partitions.json"
    ));
    let mut all: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    match all["cases"].take() {
        Value::Object(cases) => cases,
        other => panic!("cases: {other}"),
    }
}

/// Writes a case's files, whose bytes the fixture keeps as one character each, and its empty directories.
fn write_files(root: &Path, case: &Value) {
    for (name, bytes) in case["files"].as_object().unwrap() {
        let path = root.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let bytes = bytes.as_str().unwrap().chars();
        let bytes: Vec<u8> = bytes.map(|c| u8::try_from(u32::from(c)).unwrap()).collect();
        std::fs::write(path, bytes).unwrap();
    }
}

fn check(version: &str, ansi: &str) {
    let cases = fixture(version);
    let folder = tempfile::tempdir().unwrap();
    let data = format!("file://{}", folder.path().display());
    let mut state = State::default();
    for (name, case) in &cases {
        write_files(folder.path(), case);
        add(&mut state, name, &case["metastore"], &data);
    }
    let server = FakeMetastore::start(state);
    let s = session(&server.address, &[]);
    s.conf().set("spark.sql.ansi.enabled", ansi).unwrap();
    let mut wrong = String::new();
    for (name, case) in &cases {
        // One table serves the five cases of `type_int_foreign`, each with another partition.
        let table = if name.starts_with("type_int_foreign") {
            "type_int_foreign"
        } else {
            name.as_str()
        };
        for query in case["queries"].as_array().unwrap() {
            let sql = query["sql"].as_str().unwrap();
            let sql = sql.replace(&format!("FROM {table}"), &format!("FROM hms.db.`{name}`"));
            let filter = sql.split_once(" WHERE ").map_or("", |(_, f)| f);
            let ours = DIFFERENT
                .iter()
                .find(|(case, q, _)| case == name && (*q == "*" || *q == filter));
            let Some((_, _, ours)) = ours else {
                wrong.push_str(&compare(&s, &sql, name, query));
                continue;
            };
            let same = match (ours, read(&s, &sql)) {
                (Ours::Refused, Err(e)) => {
                    e.error_class() == ErrorClass::UnsupportedFeatureTableOperation
                }
                (Ours::Rows(want), Ok((_, rows))) => {
                    let cell = |v: &&str| Some((*v).to_owned());
                    let want: Vec<Vec<_>> =
                        want.iter().map(|r| r.iter().map(cell).collect()).collect();
                    rows == want
                }
                _ => false,
            };
            if !same {
                let got = read(&s, &sql);
                let _ = writeln!(wrong, "{sql}: the known difference changed: {got:?}");
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong}");
}

#[test]
fn text_partitions_read_as_spark_4_2_reads_them() {
    check("4.2.0", "true");
}

#[test]
fn text_partitions_read_as_spark_3_5_reads_them() {
    check("3.5.9", "false");
}
