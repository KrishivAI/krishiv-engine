// SPDX-License-Identifier: Apache-2.0
//! `INSERT` with an alias on the target or after the rows, replayed against Spark 4.1, 4.2 and 4.3
//! (`tests/fixtures/spark-<ver>/insert-query-alias.json`,
//! `tests/scripts/gen_insert_query_alias_goldens.py`).

use super::*;

/// Every case of `version`'s fixture whose outcome differs from Spark's.
fn mismatches(version: &str, options: &ParserOptions) -> Vec<String> {
    let path = format!(
        "{}/../../tests/fixtures/spark-{version}/insert-query-alias.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let fixture: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert!(cases.len() >= 55, "{} cases", cases.len());
    let mut wrong = Vec::new();
    for case in cases {
        let sql = case["sql"].as_str().unwrap();
        let class = case["error"]["class"].as_str().unwrap();
        // The targets do not exist: a statement Spark reads fails when it is resolved.
        let expected = match class {
            "TABLE_OR_VIEW_NOT_FOUND" | "DATA_SOURCE_NOT_FOUND" => "reads".to_owned(),
            _ => {
                let mut text = class.to_owned();
                if let Some(parameters) = case["error"]["parameters"].as_object() {
                    for (name, value) in parameters {
                        write!(text, " {name}={}", value.as_str().unwrap()).unwrap();
                    }
                }
                text
            }
        };
        let actual = match parse_statement(sql, options) {
            Ok(_) => "reads".to_owned(),
            Err(e) => {
                let mut text = e.error.error_class().name().to_owned();
                let mut parameters = e.error.message_parameters().to_vec();
                parameters.sort();
                for (name, value) in parameters {
                    write!(text, " {name}={value}").unwrap();
                }
                text
            }
        };
        // Spark reports the `ON` here, not the word it stopped at (a known difference in the position only).
        if case["name"] == "on_no_parens_alias" && version != "4.1.0" {
            assert_eq!(expected, "PARSE_SYNTAX_ERROR error='on' hint=", "{version}");
            assert_eq!(actual, "PARSE_SYNTAX_ERROR error='as' hint=", "{version}");
            continue;
        }
        if actual != expected {
            wrong.push(format!(
                "{}: {sql}\n  spark {expected}\n  here  {actual}",
                case["name"]
            ));
        }
    }
    wrong
}

#[test]
fn spark_4_1_has_no_insert_aliases() {
    let options = ParserOptions {
        spark_4_1_grammar: true,
        ..ParserOptions::default()
    };
    let wrong = mismatches("4.1.0", &options);
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn spark_4_2_reads_insert_aliases() {
    let wrong = mismatches("4.2.0", &ParserOptions::default());
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn spark_4_3_reads_insert_aliases() {
    let options = ParserOptions {
        spark_4_3_grammar: true,
        ..ParserOptions::default()
    };
    let wrong = mismatches("4.3.0", &options);
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// `REPLACE ON` takes no column names in the alias of the target or of the rows.
#[test]
fn replace_on_refuses_column_names_in_an_alias() {
    for sql in [
        "INSERT INTO t REPLACE ON t.a = s.b (SELECT 1 AS a) AS s(b)",
        "INSERT INTO t AS x(b) REPLACE ON x.b = 1 SELECT 1 AS a",
    ] {
        let e = parse_statement(sql, &ParserOptions::default()).unwrap_err();
        assert_eq!(
            e.error.error_class().name(),
            "COLUMN_ALIASES_NOT_ALLOWED",
            "{sql}"
        );
        assert_eq!(e.error.sql_state(), Some("42601"), "{sql}");
    }
}
