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

/// Each query and its plan over Parquet and Delta, without attribute ids and the scanned path.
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
        assert_eq!(normalized(&optimized(&s, sql)), *plan, "{sql}");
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
                // A timestamp as its microseconds: formatting one needs a time zone database.
                let micros;
                let column = match column.data_type() {
                    arrow_schema::DataType::Timestamp(..) => {
                        micros = arrow_cast::cast(column, &arrow_schema::DataType::Int64).unwrap();
                        &micros
                    }
                    _ => column,
                };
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
        [false, true],
        [false, true],
    ),
    (
        "SELECT count(*), max(id) FROM t",
        [false, true],
        [false, true],
    ),
    (
        "SELECT count(*) FROM t WHERE d = 1",
        [true, true],
        [false, true],
    ),
    (
        "SELECT count(*), count(d), min(d), max(d) FROM t WHERE d IN (1, 2) AND d < 2 OR d = 3",
        [true, true],
        [false, true],
    ),
    (
        "SELECT count(*), max(d) FROM t WHERE d > 7",
        [true, true],
        [false, true],
    ),
    (
        "SELECT (SELECT count(*) FROM t WHERE d = 1), (SELECT max(d) FROM t WHERE d <> 3)",
        [true, true],
        [false, true],
    ),
    // A data column: in the filter, or aggregated under one.
    (
        "SELECT count(*) FROM t WHERE d = 1 AND v > 10",
        [false, false],
        [false, false],
    ),
    (
        "SELECT count(v), max(id) FROM t WHERE d = 1",
        [false, false],
        [false, false],
    ),
    // It could raise, but does on no partition value.
    (
        "SELECT count(*) FROM t WHERE 6 / (d - 7) < -1 AND CAST(CAST(d AS STRING) AS INT) > 0",
        [true, true],
        [false, true],
    ),
    // Over Parquet the call reads `_metadata`; over Delta it is the constant `''`, for the scan too.
    (
        "SELECT count(*) FROM t WHERE d = 1 AND input_file_name() <> ''",
        [false, false],
        [false, true],
    ),
    // A filter that gives each row its own value.
    (
        "SELECT count(*) FROM t WHERE d = 1 AND rand(7) < 2",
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

/// A filter that raises on a partition value raises as the scan does, in every mode.
#[test]
fn a_filter_that_raises_is_left_to_the_scan() {
    let (_dir, s) = table("parquet");
    let sql = "SELECT count(*) FROM t WHERE 6 / d > 2";
    for mode in ["off", "spark", "all"] {
        assert!(!answered(&s, mode, sql), "{mode}");
        let e = block_on(async { s.sql(sql).await?.collect().await }).unwrap_err();
        assert!(e.to_string().contains("DIVIDE_BY_ZERO"), "{mode}: {e}");
    }
    // Only the directory of a file without a row raises: the scan has no row to raise on.
    let dir = tempfile::tempdir().unwrap();
    for (d, rows) in [(1, 3), (2, 2), (0, 0)] {
        let df = block_on(s.sql(&format!("SELECT id FROM range(0, {rows}, 1, 1)"))).unwrap();
        let path = dir.path().join(format!("d={d}")).display().to_string();
        block_on(df.write().format("parquet").save(&path)).unwrap();
    }
    let sql = format!(
        "SELECT count(*) FROM parquet.`{}` WHERE 6 / d > 2",
        dir.path().display()
    );
    same_rows(&s, &sql, [false, false]);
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
        [false, true],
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
    for mode in ["off", "spark", "all"] {
        let (dir, s) = table("parquet");
        block_on(s.sql(&format!("SET krishiv.optimizer.metadataAnswers = {mode}"))).unwrap();
        let rows = block_on(s.sql("SELECT count(*) FROM t")).unwrap();
        let data = block_on(s.sql("SELECT count(v), max(id) FROM t")).unwrap();
        let count = || {
            let run = |df: &krishiv_session::DataFrame| block_on(df.collect()).unwrap();
            format!("{:?} {:?}", run(&rows), run(&data))
        };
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
    assert_eq!(seen[0], seen[2]);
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
    let filtered = format!("SELECT count(*) FROM delta.`{path}` WHERE d = 1");
    let plain = format!("SELECT count(*) FROM delta.`{path}`");
    assert!(normalized(&optimized(&s, &plain)).contains("Scan []"));
    block_on(s.sql(&format!("DELETE FROM delta.`{path}` WHERE id IN (2, 4, 5)"))).unwrap();
    // Rows of the files are not rows of the table now: the scan keeps a column.
    assert!(normalized(&optimized(&s, &plain)).contains("Scan [id]"));
    same_rows(&s, &filtered, [false, true]);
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

/// Runs each of `statements`.
fn run(s: &Session, statements: &[&str]) {
    for sql in statements {
        block_on(s.sql(sql)).unwrap();
    }
}

/// Deletes the data files (`*.parquet`) below `dir`; the Delta log stays.
#[cfg(feature = "delta")]
fn delete_data_files(dir: &std::path::Path) -> usize {
    let mut deleted = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            if path.file_name().is_some_and(|n| n != "_delta_log") {
                deleted += delete_data_files(&path);
            }
        } else if path.extension().is_some_and(|e| e == "parquet") {
            std::fs::remove_file(&path).unwrap();
            deleted += 1;
        }
    }
    deleted
}

/// Partition columns of every type, one of their values NULL: `spark` answers `min` and `max` of
/// integers and dates, `all` those of every type with `count`; a float or double value scans.
#[cfg(feature = "delta")]
#[test]
fn partition_columns_by_type() {
    for (ty, values, bounds) in [
        ("TINYINT", ["'-3'", "'7'"], [true, true]),
        ("SMALLINT", ["'-300'", "'7'"], [true, true]),
        ("INT", ["'-9'", "'10'"], [true, true]),
        ("BIGINT", ["'-9000000000'", "'10'"], [true, true]),
        ("DATE", ["'1969-12-31'", "'2024-02-29'"], [true, true]),
        ("BOOLEAN", ["'false'", "'true'"], [false, true]),
        ("DECIMAL(10,2)", ["'-9.50'", "'10.25'"], [false, true]),
        (
            "TIMESTAMP",
            ["'1969-12-31 23:59:59.5'", "'2024-02-29 01:02:03'"],
            [false, true],
        ),
        ("STRING", ["'10'", "'9'"], [false, true]),
        ("FLOAT", ["'-0.0'", "'1.5'"], [false, false]),
        ("DOUBLE", ["'-0.0'", "'1.5'"], [false, false]),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let s = Session::new().unwrap();
        let t = format!("delta.`{}`", dir.path().join("t").display());
        let [low, high] = values;
        run(
            &s,
            &[
                &format!("CREATE TABLE {t} (id BIGINT, p {ty}) USING delta PARTITIONED BY (p)"),
                &format!(
                    "INSERT INTO {t} SELECT id, CAST(CASE id % 3 WHEN 0 THEN {low} WHEN 1 THEN {high} END AS {ty}) \
                     FROM range(0, 10, 1, 1)"
                ),
            ],
        );
        same_rows(&s, &format!("SELECT min(p), max(p) FROM {t}"), bounds);
        same_rows(
            &s,
            &format!("SELECT count(*), count(p) FROM {t}"),
            [false, true],
        );
        same_rows(&s, &format!("SELECT count(*) FROM {t}"), [true, true]);
        // The filter gives a NULL partition the scan's answer: not kept, unless it asks for NULL.
        for filter in [
            format!("p = CAST({low} AS {ty})"),
            format!("p <> CAST({low} AS {ty})"),
            format!("NOT (p <=> CAST({high} AS {ty}))"),
            "p IS NULL".to_owned(),
        ] {
            same_rows(
                &s,
                &format!("SELECT count(*), count(p) FROM {t} WHERE {filter}"),
                [false, true],
            );
        }
        // Only the NULL partition is left: the bounds are NULL, whatever the type's order.
        run(&s, &[&format!("DELETE FROM {t} WHERE p IS NOT NULL")]);
        same_rows(
            &s,
            &format!("SELECT min(p), max(p) FROM {t}"),
            [bounds[0], true],
        );
    }
}

/// A scan that skips files it cannot read counts what it read, which the metadata does not know.
fn scans_when_files_are_skipped(format: &str) {
    for key in [
        "spark.sql.files.ignoreCorruptFiles",
        "spark.sql.files.ignoreMissingFiles",
    ] {
        let (_dir, s) = table(format);
        let sql = "SELECT count(*), max(d) FROM t";
        assert!(answered(&s, "spark", sql), "{format}");
        run(&s, &[&format!("SET {key} = true")]);
        same_rows(&s, sql, [false, false]);
    }
}

#[test]
fn parquet_scans_when_files_are_skipped() {
    scans_when_files_are_skipped("parquet");
}

#[cfg(feature = "delta")]
#[test]
fn delta_scans_when_files_are_skipped() {
    scans_when_files_are_skipped("delta");
}

/// An answer reads no data file, and only a read is answered: an `INSERT` scans its source.
#[cfg(feature = "delta")]
#[test]
fn an_answer_reads_no_data_file_and_a_write_scans() {
    let (dir, s) = table("delta");
    let out = format!("delta.`{}`", dir.path().join("out").display());
    run(
        &s,
        &[
            &format!("CREATE TABLE {out} (n BIGINT) USING delta"),
            "SET krishiv.optimizer.metadataAnswers = spark",
        ],
    );
    let insert = format!("INSERT INTO {out} SELECT count(*) FROM t");
    run(&s, &[&insert]);
    let estimate = |sql: &str| {
        let e = block_on(s.estimate_sql(sql)).unwrap().unwrap();
        e.plan.join("\n").contains("MetadataAnswer")
    };
    assert!(estimate("SELECT count(*) FROM t"));
    assert!(!estimate(&insert));
    assert!(delete_data_files(&dir.path().join("t")) > 0);
    let answer = rows(&s, "spark", "SELECT count(*), min(d), max(d) FROM t");
    assert!(answer.ends_with("\n100|0|3|"), "{answer}");
    let answer = rows(&s, "all", "SELECT count(v), min(id), max(id) FROM t");
    assert!(answer.ends_with("\n100|0|99|"), "{answer}");
    run(&s, &["SET krishiv.optimizer.metadataAnswers = spark"]);
    assert!(
        block_on(s.sql(&insert)).is_err(),
        "the write reads the files"
    );
    assert!(
        rows(&s, "off", &format!("SELECT n FROM {out}")).ends_with("\n100|"),
        "only the first insert wrote"
    );
}

/// A profile of an answered query reads nothing.
#[cfg(feature = "delta")]
#[test]
fn explain_analyze_of_an_answer_scans_nothing() {
    let (_dir, s) = table("delta");
    let sql = "EXPLAIN ANALYZE SELECT count(*) FROM t";
    let scanned = rows(&s, "off", sql);
    assert!(scanned.contains("DeltaScan"), "{scanned}");
    let text = rows(&s, "spark", sql);
    assert!(
        text.contains("MetadataAnswer") && !text.contains("DeltaScan"),
        "{text}"
    );
    rows(&s, "spark", "SELECT count(*) AS answered FROM t");
    let read = rows(
        &s,
        "off",
        "SELECT rows_read, bytes_read, files_read FROM system.queries \
         WHERE query_text LIKE 'SELECT count(*) AS answered%'",
    );
    assert!(read.ends_with("\n0|0|0|"), "{read}");
}

/// Files whose log entries carry no statistics (a delta-spark table): the count scans.
#[cfg(feature = "delta")]
#[test]
fn delta_files_without_statistics_scan() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/delta-4.4.1/dvs-no-stats/no-stats/before")
        .canonicalize()
        .unwrap();
    let s = Session::new().unwrap();
    same_rows(
        &s,
        &format!("SELECT count(*) FROM delta.`{}`", path.display()),
        [false, false],
    );
}

/// A file another writer left with every row deleted: its partition gives no bound, and what
/// delta-spark answers is not known, so the bounds scan. The count takes it as no rows.
#[cfg(feature = "delta")]
#[test]
fn a_file_of_deleted_rows_gives_no_bound() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("t");
    let t = format!("delta.`{}`", root.display());
    let s = Session::new().unwrap();
    run(
        &s,
        &[
            &format!(
                "CREATE TABLE {t} (id BIGINT, d INT) USING delta PARTITIONED BY (d) \
                 TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
            ),
            &format!("INSERT INTO {t} SELECT id, 1 FROM range(0, 5, 1, 1)"),
            &format!("INSERT INTO {t} SELECT id, 9 FROM range(0, 2, 1, 1)"),
            &format!("DELETE FROM {t} WHERE d = 9 AND id = 0"),
        ],
    );
    // The log of the last commit, with the file said to hold only the deleted row.
    let commit = root.join("_delta_log/00000000000000000003.json");
    let log = std::fs::read_to_string(&commit).unwrap();
    let edited = log.replace("\\\"numRecords\\\":2", "\\\"numRecords\\\":1");
    assert_ne!(log, edited, "{log}");
    std::fs::write(&commit, edited).unwrap();
    let s = Session::new().unwrap();
    for mode in ["spark", "all"] {
        assert!(!answered(&s, mode, &format!("SELECT max(d) FROM {t}")));
        let count = rows(&s, mode, &format!("SELECT count(*) FROM {t}"));
        assert!(count.ends_with("\n5|"), "{count}");
    }
}

/// Commits a new schema to the Delta table at `root`, as another writer's `ALTER TABLE` does (Krishiv has
/// none for Delta yet): `fields` edits the fields, `actions` go before the metadata.
#[cfg(feature = "delta")]
fn change_schema(
    root: &std::path::Path,
    version: u64,
    actions: &str,
    properties: &[(&str, &str)],
    fields: impl Fn(&mut Vec<serde_json::Value>),
) {
    use serde_json::Value;
    let commit = |v: u64| root.join(format!("_delta_log/{v:020}.json"));
    let first = std::fs::read_to_string(commit(0)).unwrap();
    let mut action = first
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .find(|a| a.get("metaData").is_some())
        .unwrap();
    let metadata = &mut action["metaData"];
    let mut schema: Value =
        serde_json::from_str(metadata["schemaString"].as_str().unwrap()).unwrap();
    fields(schema["fields"].as_array_mut().unwrap());
    metadata["schemaString"] = schema.to_string().into();
    for (k, v) in properties {
        metadata["configuration"][*k] = (*v).into();
    }
    assert!(!commit(version).exists());
    std::fs::write(commit(version), format!("{actions}{action}\n")).unwrap();
}

/// Bounds and counts of data columns from the log: NULLs, a file of NULLs only, the ends of BIGINT,
/// a column added after the first files, and types whose bounds always scan.
#[cfg(feature = "delta")]
#[test]
fn data_columns_from_the_delta_log() {
    let dir = tempfile::tempdir().unwrap();
    let t = format!("delta.`{}`", dir.path().join("t").display());
    let s = Session::new().unwrap();
    run(
        &s,
        &[
            &format!(
                "CREATE TABLE {t} (b BIGINT, i INT, d DATE, f DOUBLE, s STRING, m DECIMAL(10, 2)) USING delta"
            ),
            &format!(
                "INSERT INTO {t} VALUES (-9223372036854775808, 1, DATE'2020-01-02', 'NaN', 'x', 1.5), \
                 (9007199254740993, NULL, NULL, -0.0, NULL, NULL)"
            ),
            &format!("INSERT INTO {t} VALUES (NULL, NULL, NULL, NULL, NULL, NULL)"),
            &format!(
                "INSERT INTO {t} VALUES (9223372036854775807, -7, DATE'0001-01-01', 0.0, '', 2.5)"
            ),
        ],
    );
    same_rows(
        &s,
        &format!("SELECT min(b), max(b), min(i), max(i), min(d), max(d), count(*) FROM {t}"),
        [false, true],
    );
    same_rows(
        &s,
        &format!(
            "SELECT count(b), count(i), count(d), count(f), count(s), count(m), max(b) FROM {t}"
        ),
        [false, true],
    );
    for scanned in ["min(f)", "max(s)", "max(m)", "max(i), max(f)"] {
        same_rows(&s, &format!("SELECT {scanned} FROM {t}"), [false, false]);
    }
    change_schema(&dir.path().join("t"), 4, "", &[], |fields| {
        fields.push(
            serde_json::json!({"name": "late", "type": "integer", "nullable": true, "metadata": {}}),
        );
    });
    run(&s, &[&format!("INSERT INTO {t} (b, late) VALUES (1, 5)")]);
    same_rows(
        &s,
        &format!("SELECT max(late), min(late) FROM {t}"),
        [false, false],
    );
    same_rows(&s, &format!("SELECT count(late) FROM {t}"), [false, false]);
    same_rows(
        &s,
        &format!("SELECT max(b), min(i) FROM {t}"),
        [false, true],
    );
}

/// Deleted rows take the bounds with them: with a deletion vector they scan.
#[cfg(feature = "delta")]
#[test]
fn bounds_scan_once_a_file_has_a_deletion_vector() {
    let dir = tempfile::tempdir().unwrap();
    let t = format!("delta.`{}`", dir.path().join("t").display());
    let s = Session::new().unwrap();
    run(
        &s,
        &[
            &format!(
                "CREATE TABLE {t} (id BIGINT) USING delta \
                 TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
            ),
            &format!("INSERT INTO {t} SELECT id FROM range(0, 30, 1, 1)"),
        ],
    );
    let bounds = format!("SELECT min(id), max(id) FROM {t}");
    same_rows(&s, &bounds, [false, true]);
    run(&s, &[&format!("DELETE FROM {t} WHERE id = 29")]);
    same_rows(&s, &bounds, [false, false]);
}

/// Every table of the Delta fixtures (delta-spark's, with column mapping, deletion vectors, widened
/// types, no statistics and checkpoints of each kind): each column's count and bounds equal the scan's.
#[cfg(feature = "delta")]
#[test]
fn delta_fixture_columns_equal_the_scan() {
    fn tables(dir: &std::path::Path, found: &mut Vec<std::path::PathBuf>) {
        if dir.join("_delta_log").is_dir() {
            found.push(dir.to_owned());
            return;
        }
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                tables(&path, found);
            }
        }
    }
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/delta-4.4.1")
        .canonicalize()
        .unwrap();
    let mut found = Vec::new();
    tables(&root, &mut found);
    found.sort();
    let s = Session::new().unwrap();
    let (mut compared, mut from_log) = (0, 0);
    for path in &found {
        let t = format!("delta.`{}`", path.display());
        block_on(s.sql("SET krishiv.optimizer.metadataAnswers = off")).unwrap();
        // A table refused for its features is refused under every value.
        let Ok(df) = block_on(s.sql(&format!("SELECT * FROM {t}"))) else {
            continue;
        };
        let schema = block_on(df.schema()).unwrap();
        for f in schema.fields() {
            let (c, bounded) = (
                f.name(),
                f.data_type().is_signed_integer()
                    || *f.data_type() == arrow_schema::DataType::Date32,
            );
            let count = Some(format!("SELECT count(`{c}`) FROM {t}"));
            // Bounds of the other types are never answered.
            let bounds = bounded.then(|| format!("SELECT min(`{c}`), max(`{c}`) FROM {t}"));
            for sql in [count, bounds].into_iter().flatten() {
                block_on(s.sql("SET krishiv.optimizer.metadataAnswers = off")).unwrap();
                let scans = match block_on(s.sql(&sql)) {
                    Ok(df) => block_on(df.collect()).is_ok(),
                    Err(_) => false,
                };
                if !scans {
                    continue;
                }
                let expected = rows(&s, "off", &sql);
                for mode in ["spark", "all"] {
                    assert_eq!(rows(&s, mode, &sql), expected, "{mode}: {sql}");
                    from_log += usize::from(answered(&s, mode, &sql));
                }
                compared += 1;
            }
        }
    }
    assert!(compared > 100 && from_log > 50, "{from_log} of {compared}");
}

/// Statistics are kept by physical name: after `a` is renamed, a new `a` is another column.
#[cfg(feature = "delta")]
#[test]
fn a_renamed_column_keeps_its_statistics() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("t");
    let t = format!("delta.`{}`", root.display());
    let s = Session::new().unwrap();
    run(
        &s,
        &[
            &format!("CREATE TABLE {t} (a INT) USING delta"),
            &format!("INSERT INTO {t} VALUES (1), (2)"),
        ],
    );
    let field = |name: &str, id: i64, physical: &str| {
        serde_json::json!({"name": name, "type": "integer", "nullable": true, "metadata": {
            "delta.columnMapping.id": id, "delta.columnMapping.physicalName": physical}})
    };
    change_schema(
        &root,
        2,
        "{\"protocol\":{\"minReaderVersion\":2,\"minWriterVersion\":5}}\n",
        &[
            ("delta.columnMapping.mode", "name"),
            ("delta.columnMapping.maxColumnId", "2"),
        ],
        |fields| *fields = vec![field("old_a", 1, "a"), field("a", 2, "col-2")],
    );
    let old = format!("SELECT min(old_a), max(old_a) FROM {t}");
    assert!(rows(&s, "spark", &old).ends_with("\n1|2|"));
    same_rows(&s, &old, [false, true]);
    let new = format!("SELECT min(a), max(a) FROM {t}");
    assert!(rows(&s, "spark", &new).ends_with("\nNULL|NULL|"));
    same_rows(&s, &new, [false, false]);
}

/// Data columns of plain Parquet, from the footers, under `all` only: each type, with NULLs, a file
/// of NULLs, several row groups and an empty file.
#[test]
fn data_columns_from_the_parquet_footers() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let path = dir.path().join("t").display().to_string();
    let columns = "CAST(id % 2 = 0 AS BOOLEAN) AS b, CAST(id - 3 AS TINYINT) AS i1, \
         CAST(id - 300 AS SMALLINT) AS i2, CAST(if(id % 3 = 0, NULL, id - 70000) AS INT) AS i4, \
         id - 5000000000 AS i8, CAST(id AS FLOAT) AS f, CAST(id AS DOUBLE) AS g, \
         CAST(id - 4.25 AS DECIMAL(10,2)) AS dec, CAST(id AS DECIMAL(30,2)) AS wide, \
         date_add(DATE'2024-01-01', CAST(id AS INT)) AS d, \
         timestamp_seconds(id) AS ts, CAST(timestamp_seconds(id) AS TIMESTAMP_NTZ) AS tn, \
         CAST(id AS STRING) AS s, CAST(CAST(id AS STRING) AS BINARY) AS bin, \
         CAST(NULL AS INT) AS none, array(id) AS a";
    let nulls = "CAST(NULL AS BOOLEAN) b, CAST(NULL AS TINYINT) i1, CAST(NULL AS SMALLINT) i2, \
         CAST(NULL AS INT) i4, CAST(NULL AS BIGINT) i8, CAST(NULL AS FLOAT) f, CAST(NULL AS DOUBLE) g, \
         CAST(NULL AS DECIMAL(10,2)) dec, CAST(NULL AS DECIMAL(30,2)) wide, CAST(NULL AS DATE) d, \
         CAST(NULL AS TIMESTAMP) ts, CAST(NULL AS TIMESTAMP_NTZ) tn, CAST(NULL AS STRING) s, \
         CAST(NULL AS BINARY) bin, CAST(NULL AS INT) none, CAST(NULL AS ARRAY<BIGINT>) a";
    for (select, rows) in [(columns, 100), (nulls, 5), (columns, 0)] {
        let df = block_on(s.sql(&format!("SELECT {select} FROM range(0, {rows}, 1, 2)"))).unwrap();
        let df = df.write().format("parquet").mode("append");
        block_on(df.save(&path)).unwrap();
    }
    for c in [
        "b", "i1", "i2", "i4", "i8", "dec", "d", "ts", "tn", "none", "f", "g", "wide", "s", "bin",
        "a",
    ] {
        let count = c != "a";
        same_rows(
            &s,
            &format!("SELECT count({c}) FROM parquet.`{path}`"),
            [false, count],
        );
        if c == "a" {
            continue;
        }
        let bounds = !matches!(c, "f" | "g" | "wide" | "s" | "bin");
        same_rows(
            &s,
            &format!("SELECT min({c}), max({c}), count(*) FROM parquet.`{path}`"),
            [false, bounds],
        );
    }
}

/// What the footers do not prove is scanned: a column a file lacks or stores in another type, and
/// dates from before the calendars agree.
#[test]
fn parquet_data_columns_not_proven_scan() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let write = |name: &str, sql: &str| {
        let path = dir.path().join(name).display().to_string();
        let df = block_on(s.sql(sql)).unwrap();
        block_on(df.write().format("parquet").mode("append").save(&path)).unwrap();
        path
    };
    let t = write(
        "t",
        "SELECT 1 AS a, 2 AS b, DATE'1500-01-01' AS d, DATE'2024-01-01' AS e",
    );
    write(
        "t",
        "SELECT 3 AS a, DATE'2024-01-01' AS d, DATE'2025-01-01' AS e",
    );
    run(
        &s,
        &[&format!(
            "CREATE TEMPORARY VIEW t (a INT, b INT, d DATE, e DATE) USING parquet OPTIONS (path '{t}')"
        )],
    );
    same_rows(&s, "SELECT min(a), max(a), count(a) FROM t", [false, true]);
    same_rows(&s, "SELECT min(e), max(e), count(e) FROM t", [false, true]);
    same_rows(&s, "SELECT min(b), max(b) FROM t", [false, false]);
    same_rows(&s, "SELECT count(b) FROM t", [false, false]);
    same_rows(&s, "SELECT min(d), max(d) FROM t", [false, false]);
    same_rows(&s, "SELECT count(d) FROM t", [false, false]);
    // Read as another type than the files'.
    run(
        &s,
        &[&format!(
            "CREATE TEMPORARY VIEW wide (a BIGINT) USING parquet OPTIONS (path '{t}')"
        )],
    );
    same_rows(&s, "SELECT min(a), max(a) FROM wide", [false, false]);
    same_rows(&s, "SELECT count(a) FROM wide", [false, false]);
}

/// A table opened under another value has no summary: a query after the change still agrees.
#[test]
fn a_frame_opened_before_all_agrees_with_the_scan() {
    let (_dir, s) = table("parquet");
    let sql = "SELECT count(v), min(id), max(id) FROM t";
    let df = block_on(s.sql(sql)).unwrap();
    let before = format!("{:?}", block_on(df.collect()).unwrap());
    block_on(s.sql("SET krishiv.optimizer.metadataAnswers = all")).unwrap();
    assert_eq!(format!("{:?}", block_on(df.collect()).unwrap()), before);
    assert!(answered(&s, "all", sql));
}

/// Zeroes every byte of each Parquet file below `dir` between its leading magic and its footer
/// (row groups, page indexes, Bloom filters): what is left is what a store serving only the footer
/// range would give. Returns the files changed.
fn keep_only_footers(dir: &std::path::Path) -> usize {
    let mut changed = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            changed += keep_only_footers(&path);
        } else if path.extension().is_some_and(|e| e == "parquet") {
            let mut bytes = std::fs::read(&path).unwrap();
            let n = bytes.len();
            assert_eq!(&bytes[n - 4..], b"PAR1", "{}", path.display());
            let len = u32::from_le_bytes(bytes[n - 8..n - 4].try_into().unwrap());
            let footer = n - 8 - usize::try_from(len).unwrap();
            bytes[4..footer].fill(0);
            std::fs::write(&path, bytes).unwrap();
            changed += 1;
        }
    }
    changed
}

/// A Parquet answer reads the footers only (section 7 of the F5-MD design): with everything but
/// the footers zeroed, every answered shape still gives the scan's rows, and a scan fails.
#[test]
fn a_parquet_answer_reads_only_the_footers() {
    let (dir, s) = table("parquet");
    let queries = [
        ("spark", "SELECT count(*) FROM t", "100|"),
        (
            "spark",
            "SELECT min(d), max(d), count(d) FROM t",
            "0|3|100|",
        ),
        ("spark", "SELECT count(*) FROM t WHERE d = 2", "25|"),
        ("all", "SELECT count(v), count(s) FROM t", "100|100|"),
        (
            "all",
            "SELECT min(id), max(id), min(v), max(v) FROM t",
            "0|99|0|198|",
        ),
    ];
    for (mode, sql, _) in queries {
        assert!(answered(&s, mode, sql), "{mode}: {sql}");
    }
    assert!(keep_only_footers(&dir.path().join("t")) > 0);
    // A fresh session: no footer or block the first one cached.
    let s = Session::new().unwrap();
    let path = dir.path().join("t").display().to_string();
    run(
        &s,
        &[&format!(
            "CREATE TEMPORARY VIEW t AS SELECT * FROM parquet.`{path}`"
        )],
    );
    for (mode, sql, expected) in queries {
        let got = rows(&s, mode, sql);
        assert!(
            got.ends_with(&format!("\n{expected}")),
            "{mode}: {sql}: {got}"
        );
    }
    run(&s, &["SET krishiv.optimizer.metadataAnswers = off"]);
    let scanned = block_on(s.sql("SELECT sum(v) FROM t")).and_then(|df| block_on(df.collect()));
    assert!(scanned.is_err(), "the data pages are gone: {scanned:?}");
}
