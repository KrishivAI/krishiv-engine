// SPDX-License-Identifier: Apache-2.0
//! SC-06: a JSON schema (`DataType.json`) as the schema argument of `from_json`, `from_csv` and `from_xml` in SQL
//! text. Spark 4.0 and later read it; 3.5 does not. The fixture is a real run of both
//! (`tests/scripts/gen_from_schema_goldens.py`); `python/tests/test_from_schema.py` replays its DataFrame cases.
#![cfg(test)]

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;
use serde_json::Value;

const FIXTURE: &str = include_str!("../../../python/tests/fixtures/from_schema.json");

fn run(session: &Session, sql: &str) -> Result<String, KrishivError> {
    let wrapped =
        format!("select to_json(struct(*), map('ignoreNullFields', 'false')) from ({sql})");
    let batches = block_on(async { session.sql(&wrapped).await?.collect().await })?;
    let row = batches.iter().find(|b| b.num_rows() > 0);
    Ok(row
        .and_then(|b| arrow_cast::display::array_value_to_string(b.column(0), 0).ok())
        .unwrap_or_default())
}

#[test]
fn a_json_schema_in_sql_reads_as_the_release_reads_it() {
    let fixture: Value = serde_json::from_str(FIXTURE).unwrap();
    let cases: Vec<&Value> = fixture["cases"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["sql"].is_string())
        .collect();
    assert_eq!(cases.len(), 3);
    for (profile, release) in [(SparkProfile::V3_5, "3.5.9"), (SparkProfile::V4_0, "4.0.0")] {
        let session = Session::builder().profile(profile).build().unwrap();
        for case in &cases {
            let id = case["id"].as_str().unwrap();
            let input = case["input"].as_str().unwrap();
            block_on(session.sql(&format!(
                "create or replace temporary view t as select '{input}' as s"
            )))
            .unwrap();
            let want = &case["spark"][release];
            let got = run(&session, case["sql"].as_str().unwrap());
            match want["error"].as_str() {
                None => assert_eq!(
                    got.unwrap(),
                    want["row"].as_str().unwrap(),
                    "{id} {release}"
                ),
                Some(condition) => {
                    assert_eq!(
                        got.unwrap_err().error_class().name(),
                        condition,
                        "{id} {release}"
                    );
                }
            }
        }
    }
}

/// Spark 3.5.9 to 4.3.0 read an empty struct schema as `{}` (the fixture's `json_empty_struct`).
#[test]
fn from_json_with_a_struct_of_no_fields_gives_empty_structs() {
    let session = Session::builder().build().unwrap();
    let got = run(
        &session,
        "select from_json(s, 'struct<>') as r from values ('{\"a\":1}') as t(s)",
    )
    .unwrap();
    assert_eq!(got, r#"{"r":{}}"#);
}
