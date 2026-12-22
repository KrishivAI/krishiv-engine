// SPDX-License-Identifier: Apache-2.0
//! Quotes doubled inside string literals (SC-03) and the `ALTER TABLE` column and constraint actions the
//! session catalog refuses (SC-12), replayed from real Spark 3.5.9, 4.0.0, 4.1.0 and 4.2.0 runs
//! (`tests/scripts/gen_literal_alter_goldens.py`).
#![cfg(test)]
use std::collections::BTreeMap;

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;
use serde_json::Value;

const VERSIONS: [(&str, SparkProfile); 4] = [
    ("3.5.9", SparkProfile::V3_5),
    ("4.0.0", SparkProfile::V4_0),
    ("4.1.0", SparkProfile::V4_1),
    ("4.2.0", SparkProfile::V4_2),
];

fn fixture(version: &str, name: &str) -> Value {
    let path = format!(
        "{}/../../tests/fixtures/spark-{version}/{name}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// The column names and the rows, each value as text.
type Answer = (Vec<String>, Vec<Vec<String>>);

fn run(s: &Session, sql: &str) -> Result<Answer, KrishivError> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })?;
    let mut names = Vec::new();
    let mut rows = Vec::new();
    for b in &batches {
        names = b
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        for i in 0..b.num_rows() {
            rows.push(
                b.columns()
                    .iter()
                    .map(|c| arrow_cast::display::array_value_to_string(c, i).unwrap())
                    .collect(),
            );
        }
    }
    Ok((names, rows))
}

/// Spark 3.5 classes that later releases replaced and the error registry does not hold: the class Krishiv
/// reports for them, which is the one Spark 4.x gives the same statement.
const REPLACED: [(&str, &str); 3] = [
    (
        "_LEGACY_ERROR_TEMP_1331",
        "UNRESOLVED_COLUMN.WITH_SUGGESTION",
    ),
    (
        "_LEGACY_ERROR_TEMP_1013",
        "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
    ),
    (
        "_LEGACY_ERROR_TEMP_1053",
        "UNSUPPORTED_FEATURE.TABLE_OPERATION",
    ),
];

/// The elements of a golden's array, as text.
fn texts(v: &Value) -> Vec<String> {
    v.as_array()
        .unwrap()
        .iter()
        .map(|x| x.as_str().map_or_else(|| x.to_string(), str::to_owned))
        .collect()
}

/// The rows a golden records; the generator writes a boolean as Python prints it.
fn golden_rows(v: &Value) -> Vec<Vec<String>> {
    let cell = |c: String| match c.as_str() {
        "True" => "true".to_owned(),
        "False" => "false".to_owned(),
        _ => c,
    };
    let rows = v.as_array().unwrap().iter();
    rows.map(|r| texts(r).into_iter().map(cell).collect())
        .collect()
}

/// The error parameters a golden records.
fn golden_parameters(case: &Value) -> BTreeMap<String, String> {
    case["parameters"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.clone(), v.as_str().unwrap_or_default().to_owned()))
        .collect()
}

/// Why `got` is not what Spark did in `case`.
fn mismatch(case: &Value, got: &Result<Answer, KrishivError>) -> Option<String> {
    match (case.get("rows"), got) {
        (Some(rows), Ok((names, actual))) => {
            let rows = golden_rows(rows);
            let same = *actual == rows && (rows.is_empty() || *names == texts(&case["columns"]));
            (!same).then(|| format!("{names:?} {actual:?}, Spark {} {rows:?}", case["columns"]))
        }
        (Some(_), Err(e)) => Some(format!("fails: {e}")),
        (None, Ok(answer)) => Some(format!("{answer:?}, Spark fails: {case}")),
        (None, Err(e)) => {
            // Spark failed without an error class (an internal error): any refusal will do.
            let class = case["error_class"].as_str()?;
            if let Some((_, now)) = REPLACED.iter().find(|(old, _)| *old == class) {
                let name = e.error_class().name();
                return (name != *now).then(|| format!("{name}, Spark {class}, now {now}"));
            }
            let params = golden_parameters(case);
            let actual: BTreeMap<String, String> = e
                .message_parameters()
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect();
            let same = e.error_class().name() == class && actual == params;
            (!same).then(|| {
                format!(
                    "{} {actual:?}, Spark {class} {params:?}",
                    e.error_class().name()
                )
            })
        }
    }
}

#[test]
fn alter_column_and_constraint_actions_answer_as_spark() {
    let mut wrong = Vec::new();
    for (version, profile) in VERSIONS {
        let dir = tempfile::tempdir().unwrap();
        let s = Session::builder()
            .profile(profile)
            .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
            .build()
            .unwrap();
        let golden = fixture(version, "alter-table-refusals");
        for sql in golden["setup"].as_array().unwrap() {
            run(&s, sql.as_str().unwrap()).unwrap();
        }
        for case in golden["cases"].as_array().unwrap() {
            let sql = case["sql"].as_str().unwrap();
            if let Some(why) = mismatch(case, &run(&s, sql)) {
                wrong.push(format!("{version} {sql}\n    {why}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
}

#[test]
fn doubled_quotes_read_as_spark() {
    let mut wrong = Vec::new();
    for (version, profile) in VERSIONS {
        for case in fixture(version, "doubled-quotes")["cases"]
            .as_array()
            .unwrap()
        {
            let mut b = Session::builder().profile(profile);
            for (field, key) in [
                (
                    "legacy",
                    "spark.sql.legacy.consecutiveStringLiterals.enabled",
                ),
                ("escaped", "spark.sql.parser.escapedStringLiterals"),
            ] {
                if let Some(v) = case[field].as_str() {
                    b = b.config(key, v);
                }
            }
            let sql = case["sql"].as_str().unwrap();
            if let Some(why) = mismatch(case, &run(&b.build().unwrap(), sql)) {
                let (legacy, escaped) = (&case["legacy"], &case["escaped"]);
                wrong.push(format!(
                    "{version} legacy={legacy} escaped={escaped} {sql}\n    {why}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
}

/// `SET DEFAULT` is used by a later `INSERT` that leaves the column out, and `DROP DEFAULT` removes it; a
/// default of the wrong type is refused and leaves the old one.
#[test]
fn a_set_default_applies_to_later_inserts() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    let run = |sql: &str| run(&s, sql);
    run(&format!(
        "CREATE TABLE d (a INT, b STRING) USING parquet LOCATION '{}'",
        dir.path().join("d").display()
    ))
    .unwrap();
    run("ALTER TABLE d ALTER COLUMN a SET DEFAULT 7").unwrap();
    run("INSERT INTO d (b) VALUES ('x')").unwrap();
    let e = run("ALTER TABLE d ALTER COLUMN a SET DEFAULT 'seven'").unwrap_err();
    assert_eq!(e.error_class().name(), "INVALID_DEFAULT_VALUE.DATA_TYPE");
    run("INSERT INTO d (b) VALUES ('y')").unwrap();
    run("ALTER TABLE d ALTER COLUMN a DROP DEFAULT").unwrap();
    run("INSERT INTO d (b) VALUES ('z')").unwrap();
    let (_, rows) = run("SELECT b, a FROM d ORDER BY b").unwrap();
    let null = String::new();
    assert_eq!(
        rows,
        [
            ["x".to_owned(), "7".to_owned()],
            ["y".to_owned(), "7".to_owned()],
            ["z".to_owned(), null]
        ]
    );
}
