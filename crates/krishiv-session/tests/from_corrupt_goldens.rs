// SPDX-License-Identifier: Apache-2.0
//! Malformed records in `from_json`, `from_xml` and `from_csv`: the corrupt-record column, the partial
//! results and the `FAILFAST` errors of a real Spark 4.2.0 run
//! (`tests/scripts/gen_from_corrupt_goldens.py`).
#![cfg(test)]

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_schema::DataType as ArrowType;
use futures::executor::block_on;
use krishiv_session::Session;
use serde_json::Value;

const FIXTURE: &str = include_str!("../../../tests/fixtures/spark-4.2.0/from-corrupt-record.json");

/// The statements Krishiv answers differently, each for a reason outside the record reading.
const KNOWN: &[(&str, &str)] = &[];

/// The `to_json` text of each row of `sql`, or the error condition.
fn run(session: &Session, sql: &str) -> Result<Vec<String>, String> {
    let wrapped =
        format!("select to_json(struct(*), map('ignoreNullFields', 'false')) from ({sql})");
    let batches = block_on(async { session.sql(&wrapped).await?.collect().await })
        .map_err(|e| e.error_class().name().to_owned())?;
    let mut rows = Vec::new();
    for batch in &batches {
        let column =
            arrow_cast::cast(batch.column(0), &ArrowType::Utf8).map_err(|e| e.to_string())?;
        let text = column.as_string::<i32>();
        for i in 0..text.len() {
            rows.push(text.value(i).to_owned());
        }
    }
    Ok(rows)
}

#[test]
fn malformed_records_read_as_spark_reads_them() {
    let session = Session::new().unwrap();
    block_on(async {
        session
            .sql("set spark.sql.session.timeZone = UTC")
            .await?
            .collect()
            .await
    })
    .unwrap();
    let fixture: Value = serde_json::from_str(FIXTURE).unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert!(cases.len() > 400, "{} cases", cases.len());
    let mut differences = Vec::new();
    for case in cases {
        let sql = case["sql"].as_str().unwrap();
        let expected: Result<Vec<String>, String> = match case["error"].as_str() {
            Some(condition) => Err(condition.to_owned()),
            None => Ok(case["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r.as_str().unwrap().to_owned())
                .collect()),
        };
        let actual = run(&session, sql);
        let known = KNOWN.iter().any(|(known, _)| *known == sql);
        if (actual == expected) == known {
            differences.push(format!(
                "{sql}\n  spark   {expected:?}\n  krishiv {actual:?}"
            ));
        }
    }
    assert!(
        differences.is_empty(),
        "{} differences:\n{}",
        differences.len(),
        differences.join("\n")
    );
}
