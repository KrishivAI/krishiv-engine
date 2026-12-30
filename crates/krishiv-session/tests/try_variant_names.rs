// SPDX-License-Identifier: Apache-2.0
//! `try_to_timestamp` under `TIMESTAMP_NTZ`, `try_cast` column names and errors over the tables
//! `createDataFrame` registers, as a Spark 4.2.0 run has them.
#![cfg(test)]

use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use futures::executor::block_on;
use krishiv_session::Session;

fn columns(s: &Session, sql: &str) -> Vec<(String, String)> {
    let df = block_on(s.sql(sql)).unwrap();
    let schema = block_on(df.collect()).unwrap()[0].schema();
    schema
        .fields()
        .iter()
        .map(|f| (f.name().clone(), f.data_type().to_string()))
        .collect()
}

#[test]
fn try_to_timestamp_follows_the_timestamp_type() {
    let s = Session::new().unwrap();
    block_on(s.sql("SET spark.sql.timestampType = TIMESTAMP_NTZ")).unwrap();
    for ansi in ["true", "false"] {
        block_on(s.sql(&format!("SET spark.sql.ansi.enabled = {ansi}"))).unwrap();
        let got = columns(
            &s,
            "SELECT try_to_timestamp('2020-01-01 10:00:00+05:00') AS a, \
             try_to_timestamp('2020-13-01') AS b, try_to_timestamp('x', 'yyyy') AS c",
        );
        for (name, data_type) in &got {
            assert_eq!(data_type, "Timestamp(µs)", "{name}");
        }
        let df = block_on(s.sql(
            "SELECT CAST(try_to_timestamp('2020-01-01 10:00:00+05:00') AS STRING), \
             try_to_timestamp('x', 'yyyy') IS NULL",
        ))
        .unwrap();
        let text = format!("{:?}", block_on(df.collect()).unwrap()[0].columns());
        assert!(text.contains("2020-01-01 10:00:00"), "{text}");
        assert!(text.contains("true"), "{text}");
    }
}

#[test]
fn try_cast_to_a_nested_type_names_its_operand() {
    let s = Session::new().unwrap();
    let got = columns(
        &s,
        "SELECT try_cast(array('a') AS ARRAY<INT>), try_cast(map('a', 'b') AS MAP<STRING, INT>), \
         try_cast('1' AS INT)",
    );
    let names: Vec<&str> = got.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(names, ["array(a)", "map(a, b)", "TRY_CAST(1 AS INT)"]);
}

#[test]
fn an_ambiguous_column_names_no_arrow_table() {
    let s = Session::new().unwrap();
    let column: ArrayRef = Arc::new(Int32Array::from(vec![1]));
    let batch = RecordBatch::try_from_iter([("dept_id", column)]).unwrap();
    for name in ["__krishiv_arrow_0", "__krishiv_arrow_1"] {
        s.register_batches(name, batch.schema(), vec![batch.clone()])
            .unwrap();
    }
    let error = block_on(s.sql("SELECT dept_id FROM __krishiv_arrow_0, __krishiv_arrow_1"))
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("AMBIGUOUS_REFERENCE"), "{error}");
    assert!(error.contains("[`dept_id`, `dept_id`]"), "{error}");
    assert!(!error.contains("__krishiv_arrow"), "{error}");
}
