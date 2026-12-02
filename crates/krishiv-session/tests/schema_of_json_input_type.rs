// SPDX-License-Identifier: Apache-2.0
//! `schema_of_json` of a constant that is no `STRING` (S2-8): Spark 4.3.0
//! raises `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` at analysis (a
//! `spark-shell` run of `apache/spark:4.3.0`); 3.5.7 to 4.2.0 fail with a
//! `ClassCastException` in the evaluator, so those profiles keep the
//! engine's own refusal.
#![cfg(test)]
#![forbid(unsafe_code)]

use futures::executor::block_on;
use krishiv_common::error::ErrorClass;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;

fn error_of(s: &Session, sql: &str) -> krishiv_common::error::KrishivError {
    block_on(async { s.sql(sql).await?.collect().await }).expect_err(sql)
}

#[test]
fn a_constant_that_is_no_string_is_a_type_mismatch_in_spark_4_3() {
    let s = Session::builder()
        .profile(SparkProfile::V4_3)
        .build()
        .expect("session");
    // (statement, the input as Spark prints it, its type)
    let cases = [
        ("select schema_of_json(1)", "1", "INT"),
        ("select schema_of_json(1.5)", "1.5", "DECIMAL(2,1)"),
        ("select schema_of_json(true)", "true", "BOOLEAN"),
        (
            "select schema_of_json(array('a'))",
            "array(a)",
            "ARRAY<STRING>",
        ),
        (
            "select schema_of_json(1, map('mode','FAILFAST'))",
            "1",
            "INT",
        ),
        (
            "select schema_of_json(cast('{\"a\":1}' as binary))",
            "CAST({\"a\":1} AS BINARY)",
            "BINARY",
        ),
        (
            "select schema_of_json('{\"a\":1}' collate utf8_lcase)",
            "collate({\"a\":1}, utf8_lcase)",
            "STRING COLLATE UTF8_LCASE",
        ),
    ];
    for (sql, input, ty) in cases {
        let e = error_of(&s, sql);
        assert_eq!(
            e.error_class(),
            ErrorClass::DatatypeMismatchUnexpectedInputType,
            "{sql}: {e}"
        );
        let text = e.to_string();
        assert!(
            text.contains("The first parameter requires the \"STRING\" type")
                && text.contains(&format!("however \"{input}\" has the type \"{ty}\"")),
            "{sql}: {text}"
        );
    }
}

#[test]
fn null_and_columns_are_refused_first_as_before() {
    let s = Session::builder()
        .profile(SparkProfile::V4_3)
        .build()
        .expect("session");
    for sql in [
        "select schema_of_json(NULL)",
        "select schema_of_json(cast(null as int))",
    ] {
        assert_eq!(
            error_of(&s, sql).error_class(),
            ErrorClass::DatatypeMismatchUnexpectedNull,
            "{sql}"
        );
    }
    assert_eq!(
        error_of(&s, "select schema_of_json(a) from (select 1 a)").error_class(),
        ErrorClass::DatatypeMismatchNonFoldableInput
    );
    // A string still works.
    let ok = block_on(async {
        s.sql("select schema_of_json('{\"a\":1}')")
            .await?
            .collect()
            .await
    });
    assert!(ok.is_ok());
}

#[test]
fn before_4_3_the_check_is_not_made() {
    let s = Session::builder()
        .profile(SparkProfile::V4_2)
        .build()
        .expect("session");
    let e = error_of(&s, "select schema_of_json(1)");
    assert_ne!(
        e.error_class(),
        ErrorClass::DatatypeMismatchUnexpectedInputType
    );
}
