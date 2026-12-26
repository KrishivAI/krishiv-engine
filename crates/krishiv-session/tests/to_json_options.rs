// SPDX-License-Identifier: Apache-2.0
//! `to_json` options and NULL input, and the class of a zone name used as a datetime pattern (DFS-7). The expected values are
//! Spark 4.2.0 and 4.3.0 runs through Spark Connect; both versions agree on every statement here.
#![cfg(test)]

use arrow_array::Array;
use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::Session;

fn one(s: &Session, sql: &str) -> Result<Option<String>, KrishivError> {
    let df = block_on(s.sql(sql))?;
    let batches = block_on(df.collect())?;
    let mut rows = batches.iter().flat_map(|b| {
        let col = b.column(0).as_string_view();
        (0..b.num_rows()).map(move |i| col.is_valid(i).then(|| col.value(i).to_owned()))
    });
    Ok(rows.next().expect("one row"))
}

#[test]
fn null_input_and_options_values() {
    let s = Session::builder().build().expect("session");
    for (sql, want) in [
        ("SELECT to_json(NULL)", None),
        ("SELECT to_json(CAST(NULL AS STRUCT<a: INT>))", None),
        (
            "SELECT to_json(NULL, map('ignoreNullFields', 'false'))",
            None,
        ),
        (
            "SELECT to_json(named_struct('a', 1), map('noSuchOption', CAST(NULL AS STRING)))",
            Some(r#"{"a":1}"#),
        ),
    ] {
        assert_eq!(one(&s, sql).expect(sql).as_deref(), want, "{sql}");
    }
}

#[test]
fn refused_options_and_patterns() {
    let s = Session::builder().build().expect("session");
    for (sql, class) in [
        (
            "SELECT to_json(named_struct('a', 1), map_from_arrays(array('a'), array('b')))",
            "INVALID_OPTIONS.NON_MAP_FUNCTION",
        ),
        (
            "SELECT to_json(named_struct('a', 1), map(CAST(rand() AS STRING), 'x'))",
            "FAILED_FUNCTION_CALL",
        ),
        (
            "SELECT to_json(named_struct('a', 1), map('a', CAST(rand() AS STRING)))",
            "FAILED_FUNCTION_CALL",
        ),
        (
            "SELECT to_json(named_struct('a', 1), map(CAST(NULL AS STRING), 'x'))",
            "NULL_MAP_KEY",
        ),
        (
            "SELECT from_unixtime(0, 'America/New_York')",
            "INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_WEEK_BASED_PATTERN",
        ),
        (
            "SELECT from_unixtime(0, 'Europe/Paris')",
            "INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_WEEK_BASED_PATTERN",
        ),
    ] {
        let err = one(&s, sql).expect_err(sql);
        assert_eq!(err.error_class().name(), class, "{sql}: {err}");
    }
}
