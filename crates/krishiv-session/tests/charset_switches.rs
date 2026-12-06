// SPDX-License-Identifier: Apache-2.0
//! `spark.sql.legacy.javaCharsets` and `spark.sql.legacy.codingErrorAction`
//! reach `encode` and `decode`, for literals the analyzer folds and for
//! columns the workers evaluate. Expected values: Spark 4.2.0's
//! `string-functions` golden and runs of the same statements.
#![expect(clippy::unwrap_used, reason = "test code")]

use arrow_array::cast::AsArray;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::SparkProfile;
use krishiv_session::Session;

fn first(session: &Session, sql: &str) -> Result<Vec<u8>, KrishivError> {
    let batches = futures::executor::block_on(async { session.sql(sql).await?.collect().await })?;
    let a = batches[0].column(0);
    Ok(if let Some(b) = a.as_binary_opt::<i32>() {
        b.value(0).to_vec()
    } else if let Some(b) = a.as_binary_view_opt() {
        b.value(0).to_vec()
    } else if let Some(t) = a.as_string_opt::<i32>() {
        t.value(0).as_bytes().to_vec()
    } else {
        a.as_string_view().value(0).as_bytes().to_vec()
    })
}

fn run(session: &Session, sql: &str) {
    futures::executor::block_on(async { session.sql(sql).await?.collect().await }).unwrap();
}

/// A statement over a literal (folded) and the same over a column.
fn both(session: &Session, call: &str, arg: &str) -> [Result<Vec<u8>, KrishivError>; 2] {
    [
        first(session, &format!("select {call}({arg})")),
        first(
            session,
            &format!("select {call}(a, b) from values ({arg}) as t(a, b)"),
        ),
    ]
}

#[test]
fn java_charsets_need_the_switch() {
    let s = Session::new().unwrap();
    let arg = "'abc\u{e9}', 'WINDOWS-1252'";
    for r in both(&s, "encode", arg) {
        assert_eq!(
            r.unwrap_err().error_class().name(),
            "INVALID_PARAMETER_VALUE.CHARSET"
        );
    }
    run(&s, "set spark.sql.legacy.javaCharsets=true");
    for r in both(&s, "encode", arg) {
        assert_eq!(r.unwrap(), b"abc\xe9");
    }
    for r in both(&s, "decode", "X'616263E9', 'windows-1252'") {
        assert_eq!(r.unwrap(), "abc\u{e9}".as_bytes());
    }
    run(&s, "reset spark.sql.legacy.javaCharsets");
    assert!(both(&s, "encode", arg).iter().all(Result::is_err));
}

#[test]
fn the_coding_error_action_replaces_instead_of_raising() {
    let s = Session::new().unwrap();
    let unmappable = "'\u{4e2d}', 'US-ASCII'";
    let malformed = "X'E4', 'UTF-8'";
    for r in both(&s, "encode", unmappable) {
        assert_eq!(
            r.unwrap_err().error_class().name(),
            "MALFORMED_CHARACTER_CODING"
        );
    }
    for r in both(&s, "decode", malformed) {
        assert_eq!(
            r.unwrap_err().error_class().name(),
            "MALFORMED_CHARACTER_CODING"
        );
    }
    run(&s, "set spark.sql.legacy.codingErrorAction=true");
    for r in both(&s, "encode", unmappable) {
        assert_eq!(r.unwrap(), b"?");
    }
    for r in both(&s, "decode", malformed) {
        assert_eq!(r.unwrap(), "\u{fffd}".as_bytes());
    }
}

#[test]
fn the_krishiv_names_set_the_same_switches() {
    let s = Session::new().unwrap();
    let arg = "'abc\u{e9}', 'WINDOWS-1252'";
    run(&s, "set krishiv.sql.legacy.javaCharsets=true");
    for r in both(&s, "encode", arg) {
        assert_eq!(r.unwrap(), b"abc\xe9");
    }
    run(&s, "set krishiv.sql.legacy.codingErrorAction=true");
    for r in both(&s, "encode", "'\u{20ac}', 'US-ASCII'") {
        assert_eq!(r.unwrap(), b"?");
    }
}

/// Spark 3.5.7 has neither switch: `encode` and `decode` take Java's charsets and replace what the
/// charset cannot code. The switches still turn the 3.5 behaviour off, and 4.0 starts strict.
#[test]
fn the_3_5_profile_starts_with_both_switches_on() {
    let old = Session::builder()
        .profile(SparkProfile::V3_5)
        .build()
        .unwrap();
    for r in both(&old, "encode", "'abc\u{e9}', 'WINDOWS-1252'") {
        assert_eq!(r.unwrap(), b"abc\xe9");
    }
    for r in both(&old, "encode", "'\u{4e2d}', 'US-ASCII'") {
        assert_eq!(r.unwrap(), b"?");
    }
    for r in both(&old, "decode", "X'E4', 'UTF-8'") {
        assert_eq!(r.unwrap(), "\u{fffd}".as_bytes());
    }
    run(&old, "set spark.sql.legacy.codingErrorAction=false");
    for r in both(&old, "decode", "X'E4', 'UTF-8'") {
        assert_eq!(
            r.unwrap_err().error_class().name(),
            "MALFORMED_CHARACTER_CODING"
        );
    }
    let new = Session::builder()
        .profile(SparkProfile::V4_0)
        .build()
        .unwrap();
    for r in both(&new, "encode", "'abc', 'WINDOWS-1252'") {
        assert_eq!(
            r.unwrap_err().error_class().name(),
            "INVALID_PARAMETER_VALUE.CHARSET"
        );
    }
}
