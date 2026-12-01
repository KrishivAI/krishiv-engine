// SPDX-License-Identifier: Apache-2.0
//! `coalesce(1)` / `repartition(1)` and their hints write one output file, as Spark does
//! (acceptance SN4-2); Spark 4.3.0 writes one `part-` file in each of these cases.
#![cfg(test)]

use std::path::Path;

use futures::executor::block_on;
use krishiv_session::Session;

const UNION: &str = "SELECT 1 a UNION ALL SELECT 2 UNION ALL SELECT 3";

fn parts(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("part-")
        })
        .count()
}

fn write(s: &Session, query: &str, dir: &Path) -> usize {
    let df = block_on(s.sql(query)).unwrap();
    block_on(df.write().csv(dir.to_str().unwrap())).unwrap();
    parts(dir)
}

#[test]
fn a_one_partition_hint_writes_one_file() {
    let s = Session::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    for (i, query) in [
        format!("SELECT /*+ COALESCE(1) */ * FROM ({UNION})"),
        format!("SELECT /*+ REPARTITION(1) */ * FROM ({UNION})"),
        format!("SELECT /*+ REPARTITION(1, a) */ * FROM ({UNION})"),
        format!("SELECT a + 1 FROM (SELECT /*+ COALESCE(1) */ * FROM ({UNION})) WHERE a > 0"),
        // `COALESCE(n)` adds no partitions: the one below it stays.
        format!("SELECT /*+ COALESCE(4) */ * FROM (SELECT /*+ REPARTITION(1) */ * FROM ({UNION}))"),
        format!("WITH t AS ({UNION}) SELECT /*+ COALESCE(1) */ * FROM t"),
    ]
    .iter()
    .enumerate()
    {
        let out = dir.path().join(i.to_string());
        assert_eq!(write(&s, query, &out), 1, "{query}");
        let read = format!("SELECT * FROM csv.`{}`", out.display());
        let read = block_on(s.sql(&read)).unwrap();
        assert_eq!(block_on(read.count()).unwrap(), 3, "{query}");
    }
}

#[test]
fn without_one_partition_each_branch_writes_its_own_file() {
    // The control: the same rows without a hint, and with a later `REPARTITION(3)` over the one
    // partition, take several writers.
    let s = Session::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let query =
        format!("SELECT /*+ REPARTITION(3) */ * FROM (SELECT /*+ COALESCE(1) */ * FROM ({UNION}))");
    for (i, query) in [UNION.to_owned(), query].iter().enumerate() {
        let out = dir.path().join(i.to_string());
        assert!(write(&s, query, &out) > 1, "{query}");
    }
}

#[test]
fn one_partition_stays_through_a_grouping_distinct_and_window() {
    // Enough groups that the aggregation's final phase runs several tasks.
    let s = Session::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let rows = "SELECT /*+ COALESCE(1) */ id FROM range(0, 300000, 1, 8)";
    for (i, query) in [
        format!("SELECT id, count(*) AS n FROM ({rows}) GROUP BY id"),
        format!("SELECT DISTINCT id FROM ({rows})"),
        format!("SELECT id, count(*) OVER (PARTITION BY id) AS n FROM ({rows})"),
    ]
    .iter()
    .enumerate()
    {
        let out = dir.path().join(i.to_string());
        assert_eq!(write(&s, query, &out), 1, "{query}");
        let read = format!("SELECT * FROM csv.`{}`", out.display());
        let read = block_on(s.sql(&read)).unwrap();
        assert_eq!(block_on(read.count()).unwrap(), 300_000, "{query}");
    }
}
