// SPDX-License-Identifier: Apache-2.0
//! `DATE`/`TIMESTAMP` literals with Spark's special values (`epoch`, `now`,
//! `today`, `tomorrow`, `yesterday`) read the query clock.
#![cfg(test)]

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_session::Session;

fn truth(s: &Session, sql: &str) -> bool {
    let df = block_on(s.sql(sql)).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let batches = block_on(df.collect()).unwrap_or_else(|e| panic!("{sql}: {e}"));
    batches[0].column(0).as_boolean().value(0)
}

#[test]
fn the_special_values_equal_the_clock_expressions() {
    let s = Session::new().unwrap();
    for sql in [
        "select date 'now' = current_date()",
        "select date 'today' = current_date()",
        "select date 'tomorrow' = date_add(current_date(), 1)",
        "select date 'yesterday' = date_sub(current_date(), 1)",
        "select timestamp 'now' = current_timestamp()",
        "select timestamp 'today' = cast(current_date() as timestamp)",
        "select timestamp 'tomorrow' = cast(date_add(current_date(), 1) as timestamp)",
        "select timestamp 'yesterday' = cast(date_sub(current_date(), 1) as timestamp)",
        "select timestamp_ntz 'now' = localtimestamp()",
        "select timestamp_ntz 'today' = cast(current_date() as timestamp_ntz)",
        " select TIMESTAMP ' Today ' = cast(current_date() as timestamp)",
    ] {
        assert!(truth(&s, sql), "{sql}");
    }
}

#[test]
fn epoch_is_a_constant() {
    let s = Session::new().unwrap();
    for sql in [
        "select date 'epoch' = date '1970-01-01'",
        "select timestamp 'epoch' = timestamp '1970-01-01 00:00:00+00:00'",
        "select timestamp_ntz 'epoch' = timestamp_ntz '1970-01-01 00:00:00'",
    ] {
        assert!(truth(&s, sql), "{sql}");
    }
}

#[test]
fn under_ntz_a_plain_timestamp_special_is_local() {
    let s = Session::builder()
        .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
        .build()
        .unwrap();
    assert!(truth(&s, "select timestamp 'now' = localtimestamp()"));
}

#[test]
fn a_special_value_zone_is_checked_and_changes_nothing() {
    let s = Session::builder()
        .config("spark.sql.session.timeZone", "UTC")
        .build()
        .unwrap();
    for sql in [
        // Spark ignores the zone: the day is the session zone's (postgreSQL/timestamp.sql).
        "select timestamp 'tomorrow EST' = timestamp 'tomorrow'",
        "select timestamp 'yesterday Zulu' = timestamp 'yesterday'",
        "select timestamp 'today\tEST' = timestamp 'today'",
        "select date 'today Zulu' = current_date()",
        "select timestamp_ntz 'today Zulu' = cast(current_date() as timestamp_ntz)",
        "select timestamp 'epoch EST' = timestamp 'epoch'",
    ] {
        assert!(truth(&s, sql), "{sql}");
    }
    for sql in [
        "select timestamp 'now EST'",
        "select timestamp 'tomorrow Not/AZone'",
    ] {
        assert!(block_on(s.sql(sql)).is_err(), "{sql}");
    }
}

/// Spark 4.2.0 run for every case here.
#[test]
fn a_constant_string_cast_reads_the_special_values() {
    for ansi in ["true", "false"] {
        let s = Session::builder()
            .config("spark.sql.ansi.enabled", ansi)
            .config("spark.sql.session.timeZone", "UTC")
            .build()
            .unwrap();
        for sql in [
            "select cast('epoch' as date) = date '1970-01-01'",
            "select cast(' EPOCH ' as timestamp) = timestamp '1970-01-01 00:00:00Z'",
            "select cast('epoch' as timestamp_ntz) = timestamp_ntz '1970-01-01 00:00:00'",
            "select try_cast('epoch' as date) = date '1970-01-01'",
            "select cast(concat('ep', 'och') as date) = date '1970-01-01'",
            "select cast('epoch Asia/Kolkata' as timestamp) = timestamp '1970-01-01 00:00:00Z'",
            "select cast('today' as date) = current_date()",
            "select cast('now' as timestamp) = current_timestamp()",
            "select cast('tomorrow' as date) = date_add(current_date(), 1)",
            "select cast('yesterday' as timestamp) = cast(date_sub(current_date(), 1) as timestamp)",
            "select to_date('epoch') = date '1970-01-01'",
            "select to_timestamp('epoch') = timestamp '1970-01-01 00:00:00Z'",
            "select date_add('epoch', 1) = date '1970-01-02'",
            "select date '1970-01-01' = 'epoch'",
            "select datediff('epoch', '1969-12-31') = 1",
        ] {
            assert!(truth(&s, sql), "ansi {ansi}: {sql}");
        }
        let df = block_on(s.sql("select cast('epoch' as date), cast('today' as date)")).unwrap();
        let names: Vec<_> = block_on(df.schema())
            .unwrap()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, ["CAST(epoch AS DATE)", "CAST(today AS DATE)"]);
    }
}

/// Spark converts a constant only: a column keeps the ordinary string cast.
#[test]
fn a_column_string_is_not_a_special_value() {
    let s = Session::builder()
        .config("spark.sql.ansi.enabled", "false")
        .build()
        .unwrap();
    assert!(truth(
        &s,
        "select cast(x as date) is null from values ('epoch') t(x)"
    ));
}
