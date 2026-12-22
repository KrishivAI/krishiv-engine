// SPDX-License-Identifier: Apache-2.0
//! QA3-23 (d): `try_subtract(<date>, <string>)` is `TryEval(Subtract(.., ANSI))` in Spark, so a
//! string that does not read as a date gives NULL, and one that does gives the day difference.
#![cfg(test)]
use arrow_array::Array;
use futures::executor::block_on;
use krishiv_session::Session;

fn first_is_null(s: &Session, q: &str) -> bool {
    let b = block_on(async { s.sql(q).await?.collect().await }).expect(q);
    b[0].column(0).is_null(0)
}

#[test]
fn try_subtract_date_and_string() {
    let s = Session::new().expect("session");
    assert!(first_is_null(
        &s,
        "SELECT try_subtract(DATE '2024-01-01', 'abc')"
    ));
    assert!(first_is_null(
        &s,
        "SELECT try_subtract(DATE '2024-01-01', '1')"
    ));
    assert!(!first_is_null(
        &s,
        "SELECT try_subtract(DATE '2024-01-01', '2023-01-01')"
    ));
}

/// With ANSI off Spark types `date - string` as `date_sub(date, CAST(string AS DOUBLE))` and refuses it, also under
/// `try_subtract`; `string - date` stays a day difference (Spark 3.5.9, 4.0.0 and 4.2.0).
#[test]
fn try_subtract_date_and_string_without_ansi() {
    let s = Session::new().unwrap();
    s.conf().set("spark.sql.ansi.enabled", "false").unwrap();
    for text in ["2024-01-01", "x"] {
        let q = format!("SELECT try_subtract(DATE'2024-01-02', '{text}')");
        let e = block_on(async { s.sql(&q).await?.collect().await }).expect_err(&q);
        assert_eq!(
            e.error_class().name(),
            "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
            "{q}: {e}"
        );
    }
    assert!(!first_is_null(
        &s,
        "SELECT try_subtract('2024-01-02', DATE'2024-01-01')"
    ));
}
