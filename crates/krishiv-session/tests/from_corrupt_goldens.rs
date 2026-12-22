// SPDX-License-Identifier: Apache-2.0
//! Malformed records in `from_json`, `from_xml` and `from_csv`: the output schema, the corrupt-record column,
//! the partial results and the `FAILFAST` errors (condition, SQLSTATE, message parameters) of a real Spark 4.2.0 run
//! (`tests/scripts/gen_from_corrupt_goldens.py`).
#![cfg(test)]

use std::collections::BTreeMap;

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_schema::DataType as ArrowType;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::Session;
use serde_json::Value;

const FIXTURE: &str = include_str!("../../../tests/fixtures/spark-4.2.0/from-corrupt-record.json");

/// The statements Krishiv answers differently, each for a reason outside the record reading.
const KNOWN: &[(&str, &str)] = &[];

/// What a statement gives: the output columns and rows, or the error.
#[derive(Debug, PartialEq)]
enum Outcome {
    Rows {
        /// Name, `simpleString` type and nullability.
        columns: Vec<(String, String, bool)>,
        /// The `to_json` text of each row.
        rows: Vec<String>,
    },
    Error {
        condition: String,
        sql_state: Option<String>,
        parameters: BTreeMap<String, String>,
    },
}

/// What Spark recorded for `case`.
fn recorded(case: &Value) -> Outcome {
    let text = |v: &Value| v.as_str().unwrap().to_owned();
    match case["error"].as_str() {
        Some(condition) => Outcome::Error {
            condition: condition.to_owned(),
            sql_state: case["sql_state"].as_str().map(str::to_owned),
            parameters: case["message_parameters"]
                .as_object()
                .unwrap()
                .iter()
                .map(|(k, v)| (k.clone(), text(v)))
                .collect(),
        },
        None => Outcome::Rows {
            columns: case["columns"]
                .as_array()
                .unwrap()
                .iter()
                .map(|c| (text(&c[0]), text(&c[1]), c[2].as_bool().unwrap()))
                .collect(),
            rows: case["rows"].as_array().unwrap().iter().map(text).collect(),
        },
    }
}

fn failed(e: &KrishivError) -> Outcome {
    Outcome::Error {
        condition: e.error_class().name().to_owned(),
        sql_state: e.sql_state().map(str::to_owned),
        parameters: e
            .message_parameters()
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect(),
    }
}

/// What Krishiv gives for `sql`.
fn run(session: &Session, sql: &str) -> Outcome {
    let wrapped =
        format!("select to_json(struct(*), map('ignoreNullFields', 'false')) from ({sql})");
    let result = block_on(async {
        let schema = session.sql(sql).await?.schema().await?;
        let batches = session.sql(&wrapped).await?.collect().await?;
        Ok::<_, KrishivError>((schema, batches))
    });
    let (schema, batches) = match result {
        Ok(ok) => ok,
        Err(e) => return failed(&e),
    };
    let columns = schema
        .fields()
        .iter()
        .map(|f| {
            let ty = krishiv_types::DataType::from_arrow(f.data_type()).unwrap();
            (f.name().clone(), ty.simple_string(), f.is_nullable())
        })
        .collect();
    let mut rows = Vec::new();
    for batch in &batches {
        let column = arrow_cast::cast(batch.column(0), &ArrowType::Utf8).unwrap();
        let text = column.as_string::<i32>();
        for i in 0..text.len() {
            rows.push(text.value(i).to_owned());
        }
    }
    Outcome::Rows { columns, rows }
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
        let expected = recorded(case);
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
