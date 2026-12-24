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
    assert!(cases.len() >= 66, "{} cases", cases.len());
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

/// What a statement Spark reads means: the condition, both aliases, and the rows. A name before the
/// parentheses of the rows ends the condition; it is not a call.
#[test]
fn accepted_inserts_keep_every_part() {
    struct Case {
        sql: &'static str,
        on: Option<&'static str>,
        target_alias: Option<&'static str>,
        query_alias: Option<(&'static str, &'static [&'static str])>,
        rows: &'static str,
    }
    let cases = [
        Case {
            sql: "INSERT INTO t REPLACE ON a = 1 SELECT 1 AS a",
            on: Some("a = 1"),
            target_alias: None,
            query_alias: None,
            rows: "SELECT 1 AS a",
        },
        Case {
            sql: "INSERT INTO t AS x REPLACE ON x.a = s.a (SELECT 1 AS a) AS s",
            on: Some("x.a = s.a"),
            target_alias: Some("x"),
            query_alias: Some(("s", &[])),
            rows: "(SELECT 1 AS a)",
        },
        Case {
            sql: "INSERT INTO t x REPLACE ON x.a = 1 SELECT 1 AS a",
            on: Some("x.a = 1"),
            target_alias: Some("x"),
            query_alias: None,
            rows: "SELECT 1 AS a",
        },
        Case {
            sql: "INSERT INTO t REPLACE ON t.a = s.a (SELECT a, b FROM src) s",
            on: Some("t.a = s.a"),
            target_alias: None,
            query_alias: Some(("s", &[])),
            rows: "(SELECT a, b FROM src)",
        },
        Case {
            sql: "INSERT INTO t REPLACE ON t.a = 1 AND s.a (SELECT 1 AS a) AS s",
            on: Some("t.a = 1 AND s.a"),
            target_alias: None,
            query_alias: Some(("s", &[])),
            rows: "(SELECT 1 AS a)",
        },
        Case {
            sql: "INSERT INTO t (SELECT 1 AS a) AS s(b)",
            on: None,
            target_alias: None,
            query_alias: Some(("s", &["b"])),
            rows: "(SELECT 1 AS a)",
        },
        Case {
            sql: "INSERT INTO t VALUES (1)",
            on: None,
            target_alias: None,
            query_alias: None,
            rows: "VALUES (1)",
        },
    ];
    let options = ParserOptions::default();
    for case in cases {
        let sql = case.sql;
        let Statement::Insert(insert) = parse_statement(sql, &options).unwrap() else {
            panic!("{sql}: not an insert")
        };
        let [clause] = insert.clauses.as_slice() else {
            panic!("{sql}: {} clauses", insert.clauses.len())
        };
        // Trees compare without their spans, so each part equals the same text read alone.
        let on = case
            .on
            .map(|text| parse_named_expression(text, &options).unwrap().expr);
        assert_eq!(clause.replace_on, on, "{sql}");
        assert_eq!(*clause.query, ok(case.rows), "{sql}");
        assert_eq!(clause.query.span.text(sql), case.rows, "{sql}");
        let alias = |alias: &Option<ast::TableAlias>| {
            alias.as_ref().map(|alias| {
                let columns: Vec<String> = alias.columns.iter().map(|c| c.value.clone()).collect();
                (alias.name.as_ref().unwrap().value.clone(), columns)
            })
        };
        let target = case.target_alias.map(|name| (name.to_owned(), Vec::new()));
        assert_eq!(alias(&clause.target_alias), target, "{sql}");
        let rows = case.query_alias.map(|(name, columns)| {
            let columns = columns.iter().map(|&c| c.to_owned()).collect();
            (name.to_owned(), columns)
        });
        assert_eq!(alias(&clause.query_alias), rows, "{sql}");
        assert!(
            clause.replace_where.is_none() && clause.replace_using.is_none(),
            "{sql}"
        );
    }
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
