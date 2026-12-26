// SPDX-License-Identifier: Apache-2.0
//! A view's text runs in the ANSI mode it was created with, replayed from real Spark runs.
//!
//! `tests/scripts/gen_view_ansi_mode.py` records the statements in order on Spark 4.2.0 and 3.5.9, each with the
//! mode of its session and its rows or error class; the replay runs them in one session.

#![cfg(test)]

use arrow_array::Array;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;
use serde_json::Value;

/// The cases in which Krishiv answers as Spark 4.2.0 in the 3.5 profile too, with the reason: their steps are
/// compared with the 4.2.0 recording. A case whose two recordings agree does not belong here.
const AS_4_2_IN_3_5: &[(&str, &str)] = &[
    (
        "avg_long",
        "a double's text is the shortest one, as on a newer JDK",
    ),
    (
        "window_sum_decimal",
        "one error class registry: Spark 3.5 has no WITH_SUGGESTION",
    ),
    (
        "window_avg_decimal",
        "one error class registry: Spark 3.5 has no WITH_SUGGESTION",
    ),
    (
        "regr_avgx",
        "one error class registry: Spark 3.5 has no WITH_SUGGESTION",
    ),
    (
        "schema_evolution",
        "the parser takes WITH SCHEMA in every profile",
    ),
    (
        "schema_compensation",
        "the parser takes WITH SCHEMA in every profile",
    ),
];

fn fixture(version: &str) -> Value {
    let path = format!(
        "{}/../../tests/fixtures/spark-{version}/view-ansi-mode.json",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// Runs one step: a statement, or the DataFrame of a query registered as the temporary view `frame`.
/// The rows come back as text, cells joined by `|`, sorted.
async fn step(s: &Session, sql: &str, frame: Option<&str>) -> Result<Vec<String>, KrishivError> {
    let df = s.sql(sql).await?;
    if let Some(name) = frame {
        df.create_or_replace_temp_view(name).await?;
        return Ok(Vec::new());
    }
    let schema = df.schema().await?;
    if schema.fields().is_empty() {
        df.collect().await?;
        return Ok(Vec::new());
    }
    let cells: Vec<String> = schema
        .fields()
        .iter()
        .map(|f| format!("coalesce(cast(`{}` as string), 'NULL')", f.name()))
        .collect();
    let line = format!("concat_ws('|', {}) as line", cells.join(", "));
    let mut rows = Vec::new();
    for batch in df.select_expr([line])?.collect().await? {
        let lines = batch.column(0);
        for i in 0..lines.len() {
            rows.push(arrow_cast::display::array_value_to_string(lines, i).unwrap());
        }
    }
    rows.sort();
    Ok(rows)
}

fn replay(version: &str, profile: SparkProfile) {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::builder()
        .profile(profile)
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .build()
        .unwrap();
    let fixture = fixture(version);
    let steps = fixture["steps"].as_array().unwrap();
    assert!(steps.len() > 200, "{version}: {} steps", steps.len());
    let newest = self::fixture("4.2.0");
    let mut wrong = Vec::new();
    for (i, recorded) in steps.iter().enumerate() {
        let as_4_2 = version == "3.5.9"
            && AS_4_2_IN_3_5
                .iter()
                .any(|(case, _)| recorded["case"] == *case);
        let recorded = if as_4_2 {
            let newer = &newest["steps"][i];
            assert_eq!(newer["sql"], recorded["sql"], "the recordings' steps");
            newer
        } else {
            recorded
        };
        let (case, sql) = (&recorded["case"], recorded["sql"].as_str().unwrap());
        let ansi = recorded["ansi"].as_bool().unwrap();
        block_on(s.sql(&format!("set spark.sql.ansi.enabled = {ansi}"))).unwrap();
        let got = match block_on(step(&s, sql, recorded["frame"].as_str())) {
            Ok(rows) => rows,
            Err(e) => vec![format!("error {}", e.error_class().name())],
        };
        let want = match recorded["error"].as_str() {
            Some(class) => vec![format!("error {class}")],
            None => recorded["rows"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|row| row.as_str().unwrap().to_owned())
                .collect(),
        };
        if got != want {
            wrong.push(format!(
                "{case} ansi={ansi} {sql}\n  got   {got:?}\n  Spark {want:?}"
            ));
        }
    }
    assert!(
        wrong.is_empty(),
        "{version}: {} of {} steps differ:\n{}",
        wrong.len(),
        steps.len(),
        wrong.join("\n")
    );
}

#[test]
fn views_keep_their_ansi_mode_as_in_spark_4_2() {
    replay("4.2.0", SparkProfile::V4_2);
}

#[test]
fn views_keep_their_ansi_mode_as_in_spark_3_5() {
    replay("3.5.9", SparkProfile::V3_5);
}
