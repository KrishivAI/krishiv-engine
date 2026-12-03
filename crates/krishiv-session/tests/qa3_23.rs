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
