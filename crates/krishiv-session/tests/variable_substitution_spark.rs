// SPDX-License-Identifier: Apache-2.0
//! `${name}` substitution through a session, as Spark 3.5.7 and 4.2.0 ran it
//! (`spark.sql("SET ..")` then `spark.sql("SELECT '${..}'")`): `SET hivevar:x` stores `x`, an unset
//! name is the empty string, an unknown prefix stays as written, and a circular reference fails with
//! `requirement failed: Circular reference in ..`.
#![cfg(test)]

use arrow_array::Array;
use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::Session;

fn run(s: &Session, sql: &str) -> Result<Vec<arrow_array::RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

/// The string in row 0 of `column` (offsets or views).
fn text(column: &dyn Array) -> String {
    if let Some(a) = column.as_string_opt::<i32>() {
        return a.value(0).to_owned();
    }
    if let Some(a) = column.as_string_opt::<i64>() {
        return a.value(0).to_owned();
    }
    match column.as_string_view_opt() {
        Some(a) => a.value(0).to_owned(),
        None => panic!("not a string column: {}", column.data_type()),
    }
}

/// `SELECT '<literal>'` after substitution.
fn select(s: &Session, literal: &str) -> String {
    let batches = run(s, &format!("SELECT '{literal}' AS v")).unwrap();
    text(batches[0].column(0).as_ref())
}

#[test]
fn set_hivevar_stores_the_bare_name() {
    let s = Session::builder().build().unwrap();
    let rows = run(&s, "SET hivevar:sv = hello").unwrap();
    // The row shows the key as written.
    assert_eq!(text(rows[0].column(0).as_ref()), "hivevar:sv");
    assert_eq!(select(&s, "${sv}"), "hello");
    assert_eq!(select(&s, "${hivevar:sv}"), "hello");
    assert_eq!(select(&s, "${hiveconf:sv}"), "hello");
    assert_eq!(select(&s, "${spark:sv}"), "hello");
}

#[test]
fn hiveconf_keeps_its_prefix() {
    let s = Session::builder().build().unwrap();
    run(&s, "SET hiveconf:hc = v1").unwrap();
    assert_eq!(select(&s, "${hiveconf:hc}"), "");
    assert_eq!(select(&s, "${hiveconf:hiveconf:hc}"), "v1");
}

#[test]
fn unset_names_are_empty_and_unknown_prefixes_stay() {
    let s = Session::builder().build().unwrap();
    assert_eq!(select(&s, "[${nope}]"), "[]");
    assert_eq!(select(&s, "[${spark.sql.sources.default}]"), "[]");
    assert_eq!(select(&s, "${foo:x}"), "${foo:x}");
    assert_eq!(select(&s, "${a:b:c}"), "${a:b:c}");
    run(&s, "SET x = v").unwrap();
    assert_eq!(select(&s, "${x}${x}"), "vv");
}

#[test]
fn a_circular_reference_fails() {
    let s = Session::builder().build().unwrap();
    // `SET` substitutes its own text (unset: ''), so the loop is stored through the conf API.
    s.conf().set("loop", "${loop}").unwrap();
    let e = run(&s, "SELECT '${loop}'").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::InternalError);
    assert!(
        e.to_string()
            .contains("requirement failed: Circular reference in ${loop}: loop"),
        "{e}"
    );
}

#[test]
fn substitution_can_be_turned_off() {
    let s = Session::builder().build().unwrap();
    run(&s, "SET spark.sql.variable.substitute = false").unwrap();
    assert_eq!(select(&s, "${nope}"), "${nope}");
}
