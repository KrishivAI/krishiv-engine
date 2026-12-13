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
    let filtered = format!("SELECT count(*) FROM delta.`{path}` WHERE d = 1");
    let plain = format!("SELECT count(*) FROM delta.`{path}`");
    assert!(normalized(&optimized(&s, &plain)).contains("Scan []"));
    block_on(s.sql(&format!("DELETE FROM delta.`{path}` WHERE id IN (2, 4, 5)"))).unwrap();
    // Rows of the files are not rows of the table now: the scan keeps a column.
    assert!(normalized(&optimized(&s, &plain)).contains("Scan [id]"));
    same_rows(&s, &filtered, [false, false]);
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
