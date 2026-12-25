// SPDX-License-Identifier: Apache-2.0
//! Writes into temporary views, replayed from real Spark runs.
//!
//! `tests/scripts/gen_insert_temp_view.py` records each case on Spark 4.2.1, 4.1.0 and 3.5.7: how
//! the view is made, one statement, then its error or the rows the view reads afterwards.

#![cfg(test)]

use std::path::Path;

use arrow_array::Array;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;
use serde_json::Value;

/// Cases that must still differ, as (Spark versions, case or `*` and its ending, why).
const KNOWN_GAPS: &[(&[&str], &str, &str)] = &[
    (ALL, "into_orc", "Krishiv does not write ORC"),
    (
        &["4.2.1"],
        "frame_table_replace_on",
        "Spark does not resolve the target's alias; Krishiv refuses the view as for REPLACE USING",
    ),
    (
        &["4.2.1"],
        "frame_values_replace_on",
        "Spark does not resolve the target's alias; Krishiv refuses the view as for REPLACE USING",
    ),
    (
        ALL,
        "*_unknown_column",
        "the refusal of the statement comes before its columns are resolved",
    ),
];

/// Refusals that Spark 3.5 words otherwise. Krishiv has one text per error class, that of the newest Spark, so
/// the class and SQLSTATE are compared and the text has to differ.
const REWORDED_IN_3_5: &[&str] = &[
    "into_columns_duplicate",
    "into_columns_unknown",
    "into_cast_overflow",
];

const ALL: &[&str] = &["4.2.1", "4.1.0", "3.5.7"];

fn known_gap(version: &str, case: &str) -> bool {
    KNOWN_GAPS.iter().any(|(versions, pattern, _)| {
        versions.contains(&version)
            && pattern
                .strip_prefix('*')
                .map_or(case == *pattern, |ending| case.ends_with(ending))
    })
}

/// Marks a difference in the text of an error whose class and SQLSTATE are Spark's.
const WORDING: &str = " wording: ";

/// Whether Spark's error is one no user can name: a legacy class without a name, or a failure inside
/// Spark (`INTERNAL_ERROR`, or an exception with no class). Krishiv then only has to refuse too.
fn is_unnamed(want: &Value) -> bool {
    want["condition"]
        .as_str()
        .is_none_or(|c| c == "INTERNAL_ERROR" || c.starts_with("_LEGACY_ERROR_TEMP_"))
}

fn sql_path(p: impl AsRef<Path>) -> String {
    p.as_ref().to_str().unwrap().replace('\\', "/")
}

fn fixture(version: &str) -> Value {
    let path = format!(
        "{}/../../tests/fixtures/spark-{version}/insert-temp-view.json",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// Runs one step: SQL, or a DataFrame call written `@verb argument` (see the generator).
async fn step(s: &Session, text: &str) -> Result<(), KrishivError> {
    let (verb, rest) = text.split_once(' ').unwrap_or((text, ""));
    match verb {
        "@parquet" | "@global_parquet" => {
            let paths: Vec<&str> = rest.split_whitespace().collect();
            let df = s.read().format("parquet").load(paths);
            if verb == "@parquet" {
                df.create_or_replace_temp_view("v").await
            } else {
                df.create_or_replace_global_temp_view("v").await
            }
        }
        "@frame" => s.sql(rest).await?.create_or_replace_temp_view("v").await,
        "@append" | "@overwrite" => {
            let df = s.sql(rest).await?;
            df.write().mode(&verb[1..]).insert_into("v").await
        }
        _ => s.sql(text).await?.collect().await.map(drop),
    }
}

/// The text of an error up to its SQLSTATE, its position or the plan Spark prints after it, on one line.
/// Spark 3.5 has no SQLSTATE in the text and writes a syntax error's position right after the full stop.
fn headline(text: &str) -> String {
    let text = text.split(";\n").next().unwrap_or_default();
    let text = text.split("SQLSTATE:").next().unwrap_or_default();
    let text = text.split("(line ").next().unwrap_or_default();
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Compares `got` with the error Spark recorded (`None`: Spark had none).
fn same_error(
    what: &str,
    got: Result<(), KrishivError>,
    want: Option<&Value>,
    dir: &str,
) -> Result<(), String> {
    match (got, want) {
        (Ok(()), None) => Ok(()),
        (Ok(()), Some(want)) => Err(format!("{what}: no error, Spark: {want}")),
        (Err(e), None) => Err(format!("{what}: {e}")),
        (Err(_), Some(want)) if is_unnamed(want) => Ok(()),
        (Err(e), Some(want)) => {
            let class = e.error_class().name();
            if Some(class) != want["condition"].as_str() {
                return Err(format!("{what}: {e}\n      Spark: {want}"));
            }
            if let Some(state) = want["sqlstate"].as_str()
                && e.sql_state() != Some(state)
            {
                return Err(format!(
                    "{what}: SQLSTATE {:?}, Spark {state}",
                    e.sql_state()
                ));
            }
            let Some(message) = want["message"].as_str() else {
                return Ok(());
            };
            let (ours, theirs) = (headline(&e.to_string()), headline(message));
            if ours.replace(dir, "@D") != theirs {
                return Err(format!("{what}{WORDING}{ours}\n      Spark: {theirs}"));
            }
            Ok(())
        }
    }
}

/// Every row of `relation` as text, cells joined by `|`, sorted.
fn rows_of(s: &Session, relation: &str) -> Result<Vec<String>, String> {
    let df = block_on(s.sql(&format!("SELECT * FROM {relation}"))).map_err(|e| e.to_string())?;
    let schema = block_on(df.schema()).map_err(|e| e.to_string())?;
    let cols: Vec<String> = schema
        .fields()
        .iter()
        .map(|f| format!("coalesce(cast(`{}` AS string), 'NULL')", f.name()))
        .collect();
    let line = format!("concat_ws('|', {}) AS line", cols.join(", "));
    let lines = df.select_expr([line]).map_err(|e| e.to_string())?;
    let mut rows = Vec::new();
    for batch in block_on(lines.collect()).map_err(|e| e.to_string())? {
        let a = batch.column(0);
        for i in 0..a.len() {
            rows.push(arrow_cast::display::array_value_to_string(a, i).map_err(|e| e.to_string())?);
        }
    }
    rows.sort();
    Ok(rows)
}

fn cell(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_owned(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn wanted_rows(rows: &[Value]) -> Vec<String> {
    let line = |row: &Value| {
        let cells = row.as_array().map(Vec::as_slice).unwrap_or_default();
        cells.iter().map(cell).collect::<Vec<_>>().join("|")
    };
    let mut rows: Vec<String> = rows.iter().map(line).collect();
    rows.sort();
    rows
}

#[expect(
    clippy::unwrap_in_result,
    reason = "a broken fixture or temporary folder is a test failure"
)]
fn run_case(case: &Value, profile: SparkProfile) -> Result<(), String> {
    let tmp = tempfile::tempdir().unwrap();
    let dir = sql_path(tmp.path());
    let s = Session::builder()
        .profile(profile)
        .build()
        .map_err(|e| e.to_string())?;
    let local = |text: &str| text.replace("@D", &dir);
    let mut setup = Ok(());
    for text in case["setup"].as_array().unwrap() {
        setup = block_on(step(&s, &local(text.as_str().unwrap())));
        if setup.is_err() {
            break;
        }
    }
    let failed = setup.is_err();
    same_error("setup", setup, case.get("setup_error"), &dir)?;
    if failed {
        return Ok(());
    }
    let got = block_on(step(&s, &local(case["sql"].as_str().unwrap())));
    same_error("statement", got, case.get("error"), &dir)?;
    if let Some(rows) = case["rows"].as_array() {
        let (got, want) = (
            rows_of(&s, case["read"].as_str().unwrap())?,
            wanted_rows(rows),
        );
        if got != want {
            return Err(format!("the view reads {got:?}, Spark {want:?}"));
        }
    }
    Ok(())
}

fn replay(version: &str, profile: SparkProfile) {
    let fixture = fixture(version);
    let cases = fixture["cases"].as_array().unwrap();
    assert!(cases.len() > 100, "{version}: {} cases", cases.len());
    let mut wrong = Vec::new();
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let reworded = version == "3.5.7" && REWORDED_IN_3_5.contains(&name);
        match (
            run_case(case, profile),
            reworded || known_gap(version, name),
        ) {
            (Err(why), true) if reworded && !why.contains(WORDING) => {
                wrong.push(format!("{name}: {why}"));
            }
            (Err(why), false) => wrong.push(format!("{name}: {why}")),
            (Ok(()), true) => wrong.push(format!("{name}: matches now; drop it from the list")),
            _ => {}
        }
    }
    assert!(
        wrong.is_empty(),
        "{version}: {} differ:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

#[test]
fn writes_into_temporary_views_match_spark_4_2() {
    replay("4.2.1", SparkProfile::V4_2);
}

#[test]
fn writes_into_temporary_views_match_spark_4_1() {
    replay("4.1.0", SparkProfile::V4_1);
}

#[test]
fn writes_into_temporary_views_match_spark_3_5() {
    replay("3.5.7", SparkProfile::V3_5);
}

/// The two refusals that protect a view's files, by name, and that neither one changes a row.
#[test]
fn refused_writes_name_their_class_and_leave_the_files_alone() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = sql_path(tmp.path());
    let s = Session::builder()
        .profile(SparkProfile::V4_2)
        .build()
        .unwrap();
    let run = |text: &str| block_on(step(&s, &text.replace("@D", &dir)));
    for text in [
        "INSERT OVERWRITE DIRECTORY '@D/t' USING parquet SELECT 1 AS id",
        "INSERT OVERWRITE DIRECTORY '@D/u' USING parquet SELECT 2 AS id",
        "CREATE TEMPORARY VIEW one (id INT) USING parquet OPTIONS (path '@D/t')",
    ] {
        run(text).unwrap();
    }
    block_on(step(&s, &format!("@parquet {dir}/t {dir}/u"))).unwrap();
    let before = rows_of(&s, "v").unwrap();
    assert_eq!(before.len(), 2);

    for (text, class) in [
        ("INSERT INTO v VALUES (3)", "UNSUPPORTED_INSERT.MULTI_PATH"),
        (
            "INSERT OVERWRITE one SELECT id + 10 FROM one",
            "UNSUPPORTED_OVERWRITE.PATH",
        ),
    ] {
        assert_eq!(run(text).unwrap_err().error_class().name(), class, "{text}");
        assert_eq!(rows_of(&s, "v").unwrap(), before, "{text}");
    }
}
