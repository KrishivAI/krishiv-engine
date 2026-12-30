// SPDX-License-Identifier: Apache-2.0
//! Krishiv and Spark's Hadoop catalog write the same tables in turn: the Rust steps of
//! `tests/scripts/iceberg_hadoop_catalog.sh` (Docker; `#[ignore]`d, so the default gate never runs them).

use std::path::{Path, PathBuf};

use futures::executor::block_on;
use krishiv_session::Session;
use serde_json::Value;

use super::hadoop_commit_tests::{hint, over};
use super::hadoop_tests::run;
use super::path_commit_tests::{save, save_with, writer};
use super::read_tests::rows;

const TABLES: [&str; 2] = ["plain", "part"];
/// The tables both engines read and write by path only.
const BY_PATH: [&str; 2] = ["by_path", "by_path_part"];

fn out_dir() -> PathBuf {
    PathBuf::from(std::env::var("KRISHIV_ICEBERG_HADOOP_OUT").unwrap())
}

fn json(file: &Path) -> Value {
    serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap()
}

/// The rows Spark recorded, sorted as [`rows`] sorts Krishiv's.
fn spark_rows(v: &Value) -> Vec<(i64, String)> {
    let mut out: Vec<_> = v
        .as_array()
        .unwrap()
        .iter()
        .map(|r| (r[0].as_i64().unwrap(), r[1].as_str().unwrap().to_owned()))
        .collect();
    out.sort();
    out
}

fn meta(out: &Path, table: &str) -> PathBuf {
    out.join("wh").join("db").join(table).join("metadata")
}

fn select(table: &str) -> String {
    format!("SELECT id, name FROM lake.db.{table}")
}

#[test]
#[ignore = "step 2 of tests/scripts/iceberg_hadoop_catalog.sh (needs the tables Spark makes in step 1)"]
fn krishiv_inserts_into_spark_tables() {
    let out = out_dir();
    let spark = json(&out.join("SPARK-create.json"));
    let s = over(&out.join("wh"), true);
    for t in TABLES {
        let mut want = spark_rows(&spark[t]["rows"]);
        assert_eq!(rows(&s, &select(t)), want, "{t}: Spark's own rows");
        let before: u64 = hint(&meta(&out, t)).trim().parse().unwrap();
        for id in [10, 11] {
            run(
                &s,
                &format!("INSERT INTO lake.db.{t} VALUES ({id}, 'krishiv')"),
            )
            .unwrap();
            want.push((id, "krishiv".to_owned()));
        }
        want.sort();
        assert_eq!(rows(&s, &select(t)), want, "{t}: after Krishiv's inserts");
        let after: u64 = hint(&meta(&out, t)).trim().parse().unwrap();
        assert_eq!(after, before + 2, "{t}: one version per INSERT");
    }
}

#[test]
#[ignore = "step 4 of tests/scripts/iceberg_hadoop_catalog.sh (needs what Spark read and wrote in step 3)"]
fn krishiv_inserts_on_top_of_spark() {
    let out = out_dir();
    let created = json(&out.join("SPARK-create.json"));
    let spark = json(&out.join("SPARK-readback.json"));
    let s = over(&out.join("wh"), true);
    for t in TABLES {
        // Spark read every row of both writers, over one unbroken line of appends.
        let mut want = spark_rows(&created[t]["rows"]);
        want.extend([10, 11].map(|id| (id, "krishiv".to_owned())));
        want.sort();
        assert_eq!(
            spark_rows(&spark[t]["before"]),
            want,
            "{t}: rows Spark read"
        );
        let snaps = spark[t]["snapshots"].as_array().unwrap();
        assert_eq!(snaps.len(), 3, "{t}: {snaps:?}");
        for pair in snaps.windows(2) {
            assert_eq!(pair[1]["parent_id"], pair[0]["snapshot_id"], "{t}");
            assert_eq!(pair[1]["operation"], "append", "{t}");
        }
        assert_eq!(snaps[2]["total_records"], want.len().to_string(), "{t}");

        // Krishiv reads Spark's commit on top of its own, and commits on top of that.
        let after = spark_rows(&spark[t]["after"]);
        assert_eq!(after.len(), want.len() + 1, "{t}: Spark's append");
        assert_eq!(
            rows(&s, &select(t)),
            after,
            "{t}: rows after Spark's append"
        );
        run(&s, &format!("INSERT INTO lake.db.{t} VALUES (300, 'last')")).unwrap();
        let mut last = after;
        last.push((300, "last".to_owned()));
        assert_eq!(rows(&s, &select(t)), last, "{t}: after the last INSERT");
    }
}

/// The directory of a table, as `load(path)` and `save(path)` are given it.
fn table_path(out: &Path, table: &str) -> String {
    let dir = out.join("wh").join("db").join(table);
    dir.to_str().unwrap().to_owned()
}

/// The rows `load(path)` returns.
fn read_path(s: &Session, path: &str) -> Vec<(i64, String)> {
    let df = s.read().format("iceberg").load([path]);
    block_on(df.create_or_replace_temp_view("by_path")).unwrap();
    rows(s, "SELECT id, name FROM by_path")
}

/// What is left of Spark's own `rows` after Krishiv's append and dynamic overwrite: the overwrite replaces the whole
/// unpartitioned table, and only the partition `krishiv` of the partitioned one.
fn after_overwrite(table: &str, mut rows: Vec<(i64, String)>) -> Vec<(i64, String)> {
    if table == "by_path" {
        rows.clear();
    }
    rows.push((11, "krishiv".to_owned()));
    rows.sort();
    rows
}

#[test]
#[ignore = "step 2 of tests/scripts/iceberg_hadoop_catalog.sh (needs the tables Spark makes in step 1)"]
fn krishiv_saves_by_path_into_spark_tables() {
    let out = out_dir();
    let spark = json(&out.join("SPARK-create.json"));
    let s = writer();
    for t in BY_PATH {
        let path = table_path(&out, t);
        let made = spark_rows(&spark[t]["rows"]);
        assert_eq!(read_path(&s, &path), made, "{t}: Spark's own rows");
        let before: u64 = hint(&meta(&out, t)).trim().parse().unwrap();
        save(&s, "SELECT 10L AS id, 'krishiv' AS name", &path, "append").unwrap();
        let mut want = made.clone();
        want.push((10, "krishiv".to_owned()));
        want.sort();
        assert_eq!(read_path(&s, &path), want, "{t}: after the append");
        save_with(
            &s,
            "SELECT 11L AS id, 'krishiv' AS name",
            &path,
            "overwrite",
            &[("overwrite-mode", "dynamic")],
        )
        .unwrap();
        let want = after_overwrite(t, made);
        assert_eq!(read_path(&s, &path), want, "{t}: after the overwrite");
        let after: u64 = hint(&meta(&out, t)).trim().parse().unwrap();
        assert_eq!(after, before + 2, "{t}: one version per save");
    }
}

#[test]
#[ignore = "step 4 of tests/scripts/iceberg_hadoop_catalog.sh (needs what Spark read and wrote in step 3)"]
fn krishiv_saves_by_path_on_top_of_spark() {
    let out = out_dir();
    let created = json(&out.join("SPARK-create.json"));
    let spark = json(&out.join("SPARK-readback.json"));
    let s = writer();
    for t in BY_PATH {
        let path = table_path(&out, t);
        let want = after_overwrite(t, spark_rows(&created[t]["rows"]));
        assert_eq!(spark_rows(&spark[t]["before"]), want, "{t}: Spark's read");
        let snaps = spark[t]["snapshots"].as_array().unwrap();
        let operations: Vec<_> = snaps.iter().map(|v| v["operation"].as_str()).collect();
        assert_eq!(
            operations,
            [Some("append"), Some("append"), Some("overwrite")],
            "{t}"
        );
        for pair in snaps.windows(2) {
            assert_eq!(pair[1]["parent_id"], pair[0]["snapshot_id"], "{t}");
        }
        assert_eq!(snaps[2]["total_records"], want.len().to_string(), "{t}");

        // Krishiv reads Spark's commit by path, and commits on top of it.
        let after = spark_rows(&spark[t]["after"]);
        assert_eq!(after.len(), want.len() + 1, "{t}: Spark's append");
        assert_eq!(read_path(&s, &path), after, "{t}: after Spark's append");
        save(&s, "SELECT 300L AS id, 'last' AS name", &path, "append").unwrap();
        let mut last = after;
        last.push((300, "last".to_owned()));
        assert_eq!(read_path(&s, &path), last, "{t}: after the last save");
    }
}
