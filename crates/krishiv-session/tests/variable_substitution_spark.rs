// SPDX-License-Identifier: Apache-2.0
//! `${name}` substitution through a session, as Spark 3.5.7 and 4.2.0 ran it
//! (`spark.sql("SET ..")` then `spark.sql("SELECT '${..}'")`): `SET hivevar:x` stores `x`, an unset
//! name is the empty string, an unknown prefix stays as written, and a circular reference fails with
//! `requirement failed: Circular reference in ..`. An unset Spark entry whose converter refuses the empty text
//! fails with `INVALID_CONF_VALUE.*` (Spark 3.5.7 and 4.3.0 runs, 2026-12-07: `SELECT '${..}'` in `spark-shell`).
#![cfg(test)]

use arrow_array::Array;
use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::analyzer::SparkProfile;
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
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivSubstitutionCircularReference
    );
    assert_eq!(
        e.to_string(),
        "[KRISHIV_SUBSTITUTION_CIRCULAR_REFERENCE] requirement failed: Circular reference in ${loop}: loop \
         SQLSTATE: 22023"
    );
}

#[test]
fn substitution_can_be_turned_off() {
    let s = Session::builder().build().unwrap();
    run(&s, "SET spark.sql.variable.substitute = false").unwrap();
    assert_eq!(select(&s, "${nope}"), "${nope}");
}

/// The class and message of the statement's error.
fn refusal(s: &Session, sql: &str) -> (ErrorClass, String) {
    let e = run(s, sql).unwrap_err();
    (e.error_class(), e.to_string())
}

#[test]
fn an_unset_typed_spark_entry_is_invalid_conf_value() {
    for profile in [SparkProfile::V3_5, SparkProfile::V4_3] {
        let s = Session::builder().profile(profile).build().unwrap();
        let (class, text) = refusal(&s, "SELECT '${spark.sql.shuffle.partitions}'");
        assert_eq!(
            class,
            ErrorClass::InvalidConfValueTypeMismatch,
            "{profile:?}"
        );
        assert_eq!(
            text,
            "[INVALID_CONF_VALUE.TYPE_MISMATCH] The value '' in the config \"spark.sql.shuffle.partitions\" is \
             invalid. It should be a/an 'int' value. SQLSTATE: 22022"
        );
        let (class, _) = refusal(&s, "SELECT '${hiveconf:spark.sql.ansi.enabled}'");
        assert_eq!(class, ErrorClass::InvalidConfValueTypeMismatch);
        let (class, text) = refusal(&s, "SELECT '${spark.sql.session.timeZone}'");
        assert_eq!(class, ErrorClass::InvalidConfValueTimeZone, "{text}");
        // Set, the key reads its text.
        run(&s, "SET spark.sql.shuffle.partitions = 7").unwrap();
        assert_eq!(select(&s, "${spark.sql.shuffle.partitions}"), "7");
    }
    let s = Session::builder()
        .profile(SparkProfile::V4_3)
        .build()
        .unwrap();
    let (class, text) = refusal(&s, "SELECT '${spark.sql.parquet.compression.codec}'");
    assert_eq!(class, ErrorClass::InvalidConfValueOutOfRangeOfOptions);
    assert!(
        text.contains("It should be one of 'brotli, uncompressed, lzo, snappy, lz4_raw, none, zstd, lz4, gzip'"),
        "{text}"
    );
}

#[test]
fn an_unset_fallback_entry_reads_its_parent() {
    let s = Session::builder()
        .profile(SparkProfile::V4_3)
        .build()
        .unwrap();
    // The refusal names the parent, as Spark's `getConfString` of the parent raises it.
    let (class, text) = refusal(
        &s,
        "SELECT '${spark.sql.optimizer.singleTaskExecution.sort}'",
    );
    assert_eq!(class, ErrorClass::InvalidConfValueTypeMismatch);
    assert_eq!(
        text,
        "[INVALID_CONF_VALUE.TYPE_MISMATCH] The value '' in the config \
         \"spark.sql.optimizer.singleTaskExecution.enabled\" is invalid. It should be a/an 'boolean' value. \
         SQLSTATE: 22022"
    );
    s.conf()
        .set("spark.sql.optimizer.singleTaskExecution.enabled", "true")
        .unwrap();
    assert_eq!(
        select(&s, "${spark.sql.optimizer.singleTaskExecution.sort}"),
        "true"
    );
    // A fallback to a core key reads it, empty when unset.
    assert_eq!(
        select(&s, "[${spark.sql.execution.python.udf.buffer.size}]"),
        "[]"
    );
}

#[test]
fn an_unset_environment_name_reads_the_profiles_spark_default() {
    // `spark.sql.ansi.enabled` is false in Spark 3.5 and true in 4.x: the release's default stands,
    // not the registered entry's.
    for (profile, expected) in [(SparkProfile::V3_5, "false"), (SparkProfile::V4_3, "true")] {
        let s = Session::builder().profile(profile).build().unwrap();
        assert_eq!(
            select(&s, "${env:spark.sql.ansi.enabled}"),
            expected,
            "{profile:?}"
        );
    }
}
