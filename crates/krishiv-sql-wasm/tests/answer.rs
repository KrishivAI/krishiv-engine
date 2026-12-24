// SPDX-License-Identifier: Apache-2.0
//! The JSON a page reads.
#![expect(clippy::unwrap_used, reason = "test helpers sit outside #[test] fns")]

use krishiv_sql_wasm::{MAX_NESTING, RELEASES, answer};
use serde_json::{Value, json};

fn read(sql: &str, conf: &str, release: u32) -> Value {
    serde_json::from_str(&answer(sql, conf, release)).unwrap()
}

#[test]
fn an_error_has_its_class_and_place() {
    // `😀` is one character and two UTF-16 units.
    let got = read("SELECT 1;\nSELECT '😀' 1 2", "", 43);
    let errors = got["errors"].as_array().unwrap();
    assert_eq!(errors.len(), 1);
    let e = &errors[0];
    assert_eq!(e["error_class"], "PARSE_SYNTAX_ERROR");
    assert_eq!(e["sql_state"], "42601");
    assert_eq!(e["message"], "Syntax error at or near '1'.");
    assert_eq!(
        (&e["start"], &e["end"], &e["line"], &e["column"]),
        (&json!(22), &json!(23), &json!(2), &json!(11))
    );
}

#[test]
fn settings_change_the_grammar() {
    let sql = r#"SELECT 1 AS "a b""#;
    let on = r#"{"spark.sql.ansi.doubleQuotedIdentifiers": true, "spark.app.name": "x"}"#;
    let text = r#"{"spark.sql.ansi.doubleQuotedIdentifiers": "true"}"#;
    assert_eq!(read(sql, "", 43)["errors"].as_array().unwrap().len(), 1);
    assert_eq!(read(sql, on, 43), json!({"errors": []}));
    assert_eq!(read(sql, text, 43), json!({"errors": []}));
}

/// Reserved keywords need ANSI mode, which is off by default in Spark 3.5 and on since 4.0.
#[test]
fn ansi_mode_is_off_by_default_in_spark_3_5() {
    let sql = "SELECT 1 AS select";
    let reserved = r#"{"spark.sql.ansi.enforceReservedKeywords": true}"#;
    let ansi =
        r#"{"spark.sql.ansi.enforceReservedKeywords": true, "spark.sql.ansi.enabled": true}"#;
    let off =
        r#"{"spark.sql.ansi.enforceReservedKeywords": true, "spark.sql.ansi.enabled": false}"#;
    let errors = |conf: &str, release| read(sql, conf, release)["errors"].as_array().unwrap().len();
    assert_eq!((errors("", 35), errors(reserved, 35)), (0, 0));
    assert_eq!(errors(ansi, 35), 1);
    assert_eq!((errors("", 40), errors(reserved, 40)), (0, 1));
    assert_eq!(errors(off, 40), 0);
}

#[test]
fn a_release_or_settings_it_cannot_use_are_refused() {
    for release in RELEASES {
        assert_eq!(read("SELECT 1", "", release.into()), json!({"errors": []}));
    }
    // 299 is 43 in its low byte.
    let known = "known: [35, 40, 41, 42, 43]";
    let no_object = "the settings are not a JSON object";
    for (conf, release, why) in [
        ("", 0, format!("unknown Spark release 0; {known}")),
        ("", 44, format!("unknown Spark release 44; {known}")),
        ("", 299, format!("unknown Spark release 299; {known}")),
        (
            "[]",
            43,
            format!("{no_object}: invalid type: sequence, expected a map at line 1 column 0"),
        ),
        (
            "{",
            43,
            format!("{no_object}: EOF while parsing an object at line 1 column 1"),
        ),
        (
            r#"{"a": null}"#,
            43,
            "the setting a is not a string, number or boolean".to_owned(),
        ),
    ] {
        let got = read("SELECT 1", conf, release);
        assert_eq!(got, json!({ "refused": why }), "{conf} {release}");
    }
}

/// Such a statement may be right, so it is not reported as an error.
#[test]
fn a_statement_too_deep_to_check_is_refused() {
    let nested = |depth: usize| {
        let (open, close) = ("(".repeat(depth), ")".repeat(depth));
        format!("SELECT 1; SELECT {open}1{close}")
    };
    assert_eq!(read(&nested(MAX_NESTING), "", 43), json!({"errors": []}));
    let refused = json!({"refused": "a statement nests deeper than the 250 levels checked here"});
    assert_eq!(read(&nested(MAX_NESTING + 1), "", 43), refused);
    // A long chain of set operations takes stack too, and trapped in a browser at this size.
    let unions = |depth: usize, n: usize| {
        format!(
            "SELECT {}1{}{}",
            "(SELECT ".repeat(depth),
            " UNION SELECT 1".repeat(n),
            ")".repeat(depth)
        )
    };
    assert_eq!(read(&unions(240, 600), "", 43), refused);
    assert_eq!(read(&unions(0, 900), "", 43), json!({"errors": []}));
}

/// Prefix operators open no level: a long chain gets the parser's own answer.
#[test]
fn chains_of_prefix_operators_are_checked() {
    let not = |n: usize| format!("SELECT {}true", "NOT ".repeat(n));
    assert_eq!(read(&not(900), "", 43), json!({"errors": []}));
    let got = read(&not(5000), "", 43);
    assert_eq!(
        got["errors"][0]["error_class"],
        "FAILED_TO_PARSE_TOO_COMPLEX"
    );
    let wide = format!("SELECT {}1", "NOT a, ".repeat(5000));
    assert_eq!(read(&wide, "", 43), json!({"errors": []}));
}
