// SPDX-License-Identifier: Apache-2.0
//! Krishiv and Spark's Hadoop catalog write the same tables in turn: the Rust steps of
//! `tests/scripts/iceberg_hadoop_catalog.sh` (Docker; `#[ignore]`d, so the default gate never runs them).

use std::path::{Path, PathBuf};

use serde_json::Value;

use super::hadoop_commit_tests::{hint, over};
use super::hadoop_tests::run;
use super::read_tests::rows;

const TABLES: [&str; 2] = ["plain", "part"];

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
