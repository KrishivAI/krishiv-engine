// SPDX-License-Identifier: Apache-2.0
//! `COUNT`, `MIN` and `MAX` answered from metadata (F5-MD): the optimized plan of each shape
//! the planner is to recognise. A change here means the matcher sees another plan.
#![expect(clippy::unwrap_used, reason = "test code")]

use futures::executor::block_on;
use krishiv_session::{ExplainMode, Session};

/// The optimized plan of `sql`.
fn optimized(s: &Session, sql: &str) -> String {
    let df = block_on(s.sql(sql)).unwrap();
    let text = block_on(df.explain(ExplainMode::Extended)).unwrap();
    let lines: Vec<&str> = text
        .lines()
        .skip_while(|l| *l != "== Optimized Logical Plan ==")
        .skip(1)
        .take_while(|l| !l.starts_with("== "))
        .filter(|l| !l.is_empty())
        .collect();
    lines.join("\n")
}

/// Creates table `t` (`id` BIGINT, `v` INT, `s` STRING, partitioned by `d` INT) in `format`.
fn table(format: &str) -> (tempfile::TempDir, Session) {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let path = dir.path().join("t").display().to_string();
    let df = block_on(s.sql(
        "SELECT id, CAST(id * 2 AS INT) AS v, CAST(id AS STRING) AS s, CAST(id % 4 AS INT) AS d \
         FROM range(0, 100, 1, 2)",
    ))
    .unwrap();
    block_on(df.write().format(format).partition_by(["d"]).save(&path)).unwrap();
    block_on(s.sql(&format!(
        "CREATE TEMPORARY VIEW t AS SELECT * FROM {format}.`{path}`"
    )))
    .unwrap();
    (dir, s)
}

/// Each query and its plan over Parquet, without attribute ids and the scanned path. Delta keeps a
/// column (`id`) where Parquet reads none, only to count rows.
const SHAPES: &[(&str, &str)] = &[
    (
        "SELECT count(*) FROM t",
        "Aggregate [], [count(1) AS count(1)]
+- Scan []",
    ),
    (
        "SELECT count(1) FROM t",
        "Aggregate [], [count(1) AS count(1)]
+- Scan []",
    ),
    (
        "SELECT count(v) FROM t",
        "Aggregate [], [count(v) AS count(v)]
+- Project [v AS v]
   +- Scan [v]",
    ),
    (
        "SELECT min(id), max(id) FROM t",
        "Aggregate [], [min(id) AS min(id), max(id) AS max(id)]
+- Project [id AS id]
   +- Scan [id]",
    ),
    (
        "SELECT count(*), min(id), max(v) FROM t",
        "Aggregate [], [count(1) AS count(1), min(id) AS min(id), max(v) AS max(v)]
+- Project [id AS id, v AS v]
   +- Scan [id, v]",
    ),
    (
        "SELECT max(DISTINCT v) FROM t",
        "Aggregate [], [max(DISTINCT v) AS max(DISTINCT v)]
+- Project [v AS v]
   +- Scan [v]",
    ),
    (
        "SELECT min(d), max(d), count(d) FROM t",
        "Aggregate [], [min(d) AS min(d), max(d) AS max(d), count(d) AS count(d)]
+- Project [d AS d]
   +- Scan [d]",
    ),
    (
        "SELECT count(*) FROM t WHERE d = 1",
        "Aggregate [], [count(1) AS count(1)]
+- Project [id AS id]
   +- Filter (d == 1)
      +- Scan [id, d]",
    ),
    (
        "SELECT count(*) FROM t WHERE d IN (1, 2) AND d < 2",
        "Aggregate [], [count(1) AS count(1)]
+- Project [id AS id]
   +- Filter ((d IN (1, 2)) and (d < 2))
      +- Scan [id, d]",
    ),
    (
        "SELECT max(id) FROM t WHERE d = 1",
        "Aggregate [], [max(id) AS max(id)]
+- Project [id AS id]
   +- Filter (d == 1)
      +- Scan [id, d]",
    ),
    (
        "SELECT count(*) FROM t WHERE v > 10",
        "Aggregate [], [count(1) AS count(1)]
+- Project [id AS id]
   +- Filter (v > 10)
      +- Scan [id, v]",
    ),
    (
        "SELECT count(*) + 1 AS n FROM t",
        "Aggregate [], [(count(1) + 1L) AS n]
+- Scan []",
    ),
    (
        "SELECT (SELECT count(*) FROM t) AS n",
        "Project [scalar-subquery AS n]
:  +- Aggregate [], [count(1) AS count(1)]
:     +- Scan []
+- OneRowRelation",
    ),
    (
        "SELECT id FROM range(3) WHERE id < (SELECT max(d) FROM t)",
        "Filter (id < CAST(scalar-subquery AS BIGINT))
:  +- Aggregate [], [max(d) AS max(d)]
:     +- Project [d AS d]
:        +- Scan [d]
+- Range [0, 3, step 1]",
    ),
    (
        "SELECT count(*) FROM t UNION ALL SELECT max(id) FROM t",
        "Union
:- Aggregate [], [count(1) AS count(1)]
:  +- Project [id AS id] (shared #1)
:     +- Scan [id]
+- Aggregate [], [max(id) AS max(id)]
   +- Shared #1, printed above",
    ),
    (
        "SELECT count(*) FROM t HAVING count(*) > 5",
        "Filter (count(1) > 5L)
+- Aggregate [], [count(1) AS count(1)]
   +- Scan []",
    ),
    (
        "SELECT count(*) FROM t LIMIT 1",
        "Limit 1
+- Aggregate [], [count(1) AS count(1)]
   +- Scan []",
    ),
    (
        "SELECT count(*) FROM (SELECT id + 1 AS x FROM t)",
        "Aggregate [], [count(1) AS count(1)]
+- Project [(id + 1L) AS x]
   +- Scan [id]",
    ),
    (
        "SELECT max(x) FROM (SELECT id + 1 AS x FROM t)",
        "Aggregate [], [max(x) AS max(x)]
+- Project [(id + 1L) AS x]
   +- Scan [id]",
    ),
    (
        "SELECT max(x) FROM (SELECT v AS x FROM t)",
        "Aggregate [], [max(x) AS max(x)]
+- Project [v AS x]
   +- Scan [v]",
    ),
    (
        "SELECT max(v) FROM t UNION ALL SELECT max(id) FROM t",
        "Union
:- Aggregate [], [CAST(max(v) AS BIGINT) AS max(v)]
:  +- Project [v AS v]
:     +- Scan (shared #1)
+- Aggregate [], [max(id) AS max(id)]
   +- Project [id AS id]
      +- Shared #1, printed above",
    ),
    (
        "SELECT n + 1 AS m FROM (SELECT count(*) AS n FROM t)",
        "Aggregate [], [(count(1) + 1L) AS m]
+- Scan []",
    ),
    (
        "SELECT n AS m FROM (SELECT count(*) AS n FROM t)",
        "Aggregate [], [count(1) AS m]
+- Scan []",
    ),
    (
        "SELECT CAST(count(*) AS INT) AS n FROM t",
        "Aggregate [], [CAST(count(1) AS INT) AS n]
+- Scan []",
    ),
    (
        "SELECT x + 1 AS y FROM (SELECT max(v) AS x FROM t) WHERE x > 3",
        "Project [(x + 1) AS y]
+- Filter (x > 3)
   +- Aggregate [], [max(v) AS x]
      +- Project [v AS v]
         +- Scan [v]",
    ),
];

/// `plan` without the `#n` of its attributes and without the source and path of its scans.
fn normalized(plan: &str) -> String {
    let mut out = String::new();
    let mut rest = plan;
    while let Some(at) = rest.find('#') {
        let (before, after) = rest.split_at(at);
        out.push_str(before);
        let digits = after[1..].bytes().take_while(u8::is_ascii_digit).count();
        // An attribute id follows its name; `shared #1` follows a space.
        if before.ends_with(' ') {
            out.push_str(&after[..=digits]);
        }
        rest = &after[digits + 1..];
    }
    out.push_str(rest);
    let lines = out.lines().map(|line| {
        let Some((head, scan)) = line.split_once("Scan ") else {
            return line.to_owned();
        };
        let columns = scan.rsplit_once("] ").map_or(scan, |(_, columns)| columns);
        format!("{head}Scan {columns}")
    });
    lines.collect::<Vec<_>>().join("\n")
}

#[test]
fn optimized_plan_of_each_shape_over_parquet() {
    let (_dir, s) = table("parquet");
    for (sql, plan) in SHAPES {
        assert_eq!(normalized(&optimized(&s, sql)), *plan, "{sql}");
    }
}

#[cfg(feature = "delta")]
#[test]
fn optimized_plan_of_each_shape_over_delta() {
    let (_dir, s) = table("delta");
    for (sql, plan) in SHAPES {
        let plan = plan.replace("Scan []", "Scan [id]");
        assert_eq!(normalized(&optimized(&s, sql)), plan, "{sql}");
    }
}

/// The rows of `sql` and its column types, under `mode`.
fn rows(s: &Session, mode: &str, sql: &str) -> String {
    block_on(s.sql(&format!("SET krishiv.optimizer.metadataAnswers = {mode}"))).unwrap();
    let df = block_on(s.sql(sql)).unwrap();
    let batches = block_on(df.collect()).unwrap();
    let mut out = batches
        .first()
        .map(|b| format!("{:?}", b.schema()))
        .unwrap_or_default();
    for b in &batches {
        for row in 0..b.num_rows() {
            out.push('\n');
            for column in b.columns() {
                let cell = arrow_cast::display::array_value_to_string(column, row).unwrap();
                let null = if column.is_null(row) { "NULL" } else { "" };
                out.push_str(&format!("{null}{cell}|"));
            }
        }
    }
    out
}

/// Whether the physical plan of `sql` under `mode` is answered from metadata.
fn answered(s: &Session, mode: &str, sql: &str) -> bool {
    block_on(s.sql(&format!("SET krishiv.optimizer.metadataAnswers = {mode}"))).unwrap();
    let df = block_on(s.sql(sql)).unwrap();
    let text = block_on(df.explain(ExplainMode::Extended)).unwrap();
    text.contains("MetadataAnswer")
}

/// Each query with whether `spark` and `all` answer it: over Parquet, then over Delta.
const ANSWERS: &[(&str, [bool; 2], [bool; 2])] = &[
    ("SELECT count(*) FROM t", [true, true], [true, true]),
    ("SELECT count(1) AS n FROM t", [true, true], [true, true]),
    ("SELECT count(NULL) FROM t", [false, false], [false, false]),
    ("SELECT min(d), max(d) FROM t", [true, true], [true, true]),
    (
        "SELECT count(*), max(DISTINCT d) FROM t",
        [true, true],
        [true, true],
    ),
    ("SELECT count(d) FROM t", [true, true], [false, true]),
    (
        "SELECT count(DISTINCT d) FROM t",
        [false, false],
        [false, false],
    ),
    (
        "SELECT count(*) + 1, max(d) * 2 FROM t",
        [true, true],
        [false, true],
    ),
    (
        "SELECT max(x) FROM (SELECT d AS x FROM t)",
        [true, true],
        [false, true],
    ),
    (
        "SELECT count(v), min(id) FROM t",
        [false, false],
        [false, false],
    ),
    (
        "SELECT count(*), max(id) FROM t",
        [false, false],
        [false, false],
    ),
    (
        "SELECT count(*) FROM t WHERE d = 1",
        [false, false],
        [false, false],
    ),
    (
        "SELECT count(*) FILTER (WHERE d = 1) FROM t",
        [false, false],
        [false, false],
    ),
    ("SELECT max(d + 1) FROM t", [false, false], [false, false]),
    (
        "SELECT d, count(*) FROM t GROUP BY d ORDER BY d",
        [false, false],
        [false, false],
    ),
    (
        "SELECT id FROM t WHERE d = (SELECT max(d) FROM t) ORDER BY id",
        [true, true],
        [true, true],
    ),
    (
        "SELECT count(*), spark_partition_id() FROM t",
        [true, true],
        [false, true],
    ),
];

fn check_answers(format: &str, pick: impl Fn(&(&str, [bool; 2], [bool; 2])) -> [bool; 2]) {
    let (_dir, s) = table(format);
    for shape in ANSWERS {
        let sql = shape.0;
        let scanned = rows(&s, "off", sql);
        assert!(!answered(&s, "off", sql), "{format}: {sql}");
        for (mode, expected) in ["spark", "all"].into_iter().zip(pick(shape)) {
            assert_eq!(answered(&s, mode, sql), expected, "{format} {mode}: {sql}");
            assert_eq!(rows(&s, mode, sql), scanned, "{format} {mode}: {sql}");
        }
    }
}

#[test]
fn parquet_answers_equal_the_scan() {
    check_answers("parquet", |s| s.1);
}

#[cfg(feature = "delta")]
#[test]
fn delta_answers_equal_the_scan() {
    check_answers("delta", |s| s.2);
}

/// Asserts that `spark` and `all` give the rows of the scan, and whether each answers.
fn same_rows(s: &Session, sql: &str, expected: [bool; 2]) {
    let scanned = rows(s, "off", sql);
    for (mode, expected) in ["spark", "all"].into_iter().zip(expected) {
        assert_eq!(answered(s, mode, sql), expected, "{mode}: {sql}");
        assert_eq!(rows(s, mode, sql), scanned, "{mode}: {sql}");
    }
}

#[test]
fn a_union_numbers_its_partitions_as_the_scan_does() {
    let (_dir, s) = table("parquet");
    same_rows(
        &s,
        "SELECT n, spark_partition_id() AS p FROM (SELECT count(*) AS n FROM t \
         UNION ALL SELECT id FROM range(0, 4, 1, 2)) ORDER BY n, p",
        [true, true],
    );
}

#[test]
fn files_without_a_row_give_no_bound() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let root = dir.path().join("t");
    for (d, rows) in [(1, 3), (2, 2), (9, 0)] {
        let df = block_on(s.sql(&format!("SELECT id FROM range(0, {rows}, 1, 1)"))).unwrap();
        let path = root.join(format!("d={d}")).display().to_string();
        block_on(df.write().format("parquet").save(&path)).unwrap();
    }
    let path = root.display();
    same_rows(
        &s,
        &format!("SELECT count(*), count(d), min(d), max(d) FROM parquet.`{path}`"),
        [true, true],
    );
    same_rows(
        &s,
        &format!("SELECT count(*), max(id) FROM parquet.`{path}/d=9`"),
        [false, false],
    );
    same_rows(
        &s,
        &format!("SELECT count(*) FROM parquet.`{path}/d=9`"),
        [true, true],
    );
}

#[test]
fn a_frame_run_again_after_an_append_agrees_with_the_scan() {
    let mut seen = Vec::new();
    for mode in ["off", "spark"] {
        let (dir, s) = table("parquet");
        block_on(s.sql(&format!("SET krishiv.optimizer.metadataAnswers = {mode}"))).unwrap();
        let df = block_on(s.sql("SELECT count(*) FROM t")).unwrap();
        let count = || format!("{:?}", block_on(df.collect()).unwrap());
        let first = count();
        let path = dir.path().join("t").display().to_string();
        let more = block_on(s.sql("SELECT id, 1 AS v, 'x' AS s, 7 AS d FROM range(5)")).unwrap();
        block_on(
            more.write()
                .format("parquet")
                .mode("append")
                .partition_by(["d"])
                .save(&path),
        )
        .unwrap();
        seen.push((first, count()));
    }
    assert_eq!(seen[0], seen[1]);
}

#[cfg(feature = "delta")]
#[test]
fn deletion_vectors_are_subtracted() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let path = dir.path().join("t").display().to_string();
    block_on(s.sql(&format!(
        "CREATE TABLE delta.`{path}` (id BIGINT, d INT) USING delta PARTITIONED BY (d) \
         TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
    )))
    .unwrap();
    same_rows(
        &s,
        &format!("SELECT count(*), min(d), max(d) FROM delta.`{path}`"),
        [true, true],
    );
    block_on(s.sql(&format!(
        "INSERT INTO delta.`{path}` SELECT id, CAST(id % 3 AS INT) FROM range(0, 30, 1, 1)"
    )))
    .unwrap();
    block_on(s.sql(&format!("DELETE FROM delta.`{path}` WHERE id IN (2, 4, 5)"))).unwrap();
    for sql in [
        format!("SELECT count(*), min(d), max(d) FROM delta.`{path}`"),
        format!("SELECT count(*) FROM delta.`{path}`"),
    ] {
        same_rows(&s, &sql, [true, true]);
    }
    block_on(s.sql(&format!("DELETE FROM delta.`{path}` WHERE id % 3 = 2"))).unwrap();
    same_rows(
        &s,
        &format!("SELECT count(*), min(d), max(d) FROM delta.`{path}`"),
        [true, true],
    );
}
