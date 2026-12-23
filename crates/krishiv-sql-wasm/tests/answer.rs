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
    assert!(e["message"].as_str().is_some_and(|m| !m.is_empty()));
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

#[test]
fn a_release_or_settings_it_cannot_use_are_refused() {
    for release in RELEASES {
        assert_eq!(read("SELECT 1", "", release.into()), json!({"errors": []}));
    }
    // 299 is 43 in its low byte.
    for (conf, release) in [
        ("", 0),
        ("", 44),
        ("", 299),
        ("[]", 43),
        ("{", 43),
        (r#"{"a": null}"#, 43),
    ] {
        let got = read("SELECT 1", conf, release);
        assert!(got["refused"].is_string(), "{conf} {release}: {got}");
        assert!(got.get("errors").is_none(), "{got}");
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
    let got = read(&nested(MAX_NESTING + 1), "", 43);
    assert!(got["refused"].is_string(), "{got}");
    assert!(got.get("errors").is_none(), "{got}");
}
