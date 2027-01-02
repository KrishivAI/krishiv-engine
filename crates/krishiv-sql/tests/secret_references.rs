// SPDX-License-Identifier: Apache-2.0
//! `secret('scope', 'key')` as the value of a read option (a Krishiv extension): it lowers to a
//! reference, and only that exact form in a `FROM` clause is taken.
#![expect(clippy::unwrap_used, reason = "test helpers sit outside #[test] fns")]

use krishiv_common::secret::{OptionValue, SecretValue};
use krishiv_plan::{LogicalPlan, Plan, PlanNode, ReadSource, SourceId};
use krishiv_sql::{ParseError, ParserOptions, lower, parse_query, parse_statement, redact_sql};

fn plan(sql: &str) -> Result<Plan, ParseError> {
    lower(&parse_query(sql, &ParserOptions::default())?, SourceId(0))
}

/// The options of the only read of `sql`.
fn options(sql: &str) -> Vec<(String, OptionValue)> {
    fn find(p: &LogicalPlan) -> Option<Vec<(String, OptionValue)>> {
        if let PlanNode::Read(source) = &p.node {
            let (ReadSource::Table { options, .. } | ReadSource::Files { options, .. }) = source
            else {
                return None;
            };
            let options = options.iter();
            return Some(options.map(|(k, v)| (k.clone(), v.clone())).collect());
        }
        let mut found = None;
        p.for_each_child(&mut |c| {
            if found.is_none() {
                found = find(c);
            }
        });
        found
    }
    find(plan(sql).unwrap().root()).unwrap()
}

#[test]
fn a_reference_is_lowered_without_reading_the_secret() {
    let expected = OptionValue::reference("prod", "db.password");
    for sql in [
        "SELECT * FROM t WITH ('password' = secret('prod', 'db.password'))",
        "SELECT * FROM t WITH ('password' = SECRET ( \"prod\" , 'db.password' )) AS x",
        "SELECT * FROM parquet.`s3a://b/k` WITH ('password' = secret('prod', 'db.password'))",
    ] {
        let found = options(sql);
        assert_eq!(found, [("password".to_owned(), expected.clone())], "{sql}");
        assert!(matches!(
            found[0].1,
            OptionValue::Secret(SecretValue::Reference { .. })
        ));
    }
    let mixed = options("SELECT * FROM t WITH ('a' = 1, 'b' = secret('s', 'k'), 'c' = 'x')");
    assert_eq!(mixed.len(), 3);
    assert_eq!(mixed[1].1, OptionValue::reference("s", "k"));
}

/// Anything but the exact form is the syntax error Spark has for a value that is no constant.
#[test]
fn other_calls_are_still_syntax_errors() {
    let syntax = plan("SELECT * FROM t WITH ('k' = other('a', 'b'))").unwrap_err();
    for value in [
        "secret('a')",
        "secret('a', 'b', 'c')",
        "secret(a, 'b')",
        "secret('a', 1)",
        "secret(DISTINCT 'a', 'b')",
        "secret('a', key => 'b')",
        "`secret`('a', 'b')",
        "x.secret('a', 'b')",
        "secret",
        "secret('a', 'b') || 'c'",
    ] {
        let e = plan(&format!("SELECT * FROM t WITH ('k' = {value})")).unwrap_err();
        assert_eq!(e.error.error_class(), syntax.error.error_class(), "{value}");
    }
    // The `=` is needed: without it the word after a key is no value.
    assert!(plan("SELECT * FROM t WITH ('k' secret('a', 'b'))").is_err());
    // A clause after the call parses as part of it and is refused when lowered.
    for value in [
        "secret('a', 'b') OVER ()",
        "secret('a', 'b') FILTER (WHERE true)",
        "secret('a', 'b').c",
        "secret('a', 'b')[0]",
    ] {
        assert!(
            plan(&format!("SELECT * FROM t WITH ('k' = {value})")).is_err(),
            "{value}"
        );
    }
}

/// The options of a table a statement writes are kept as text by its commands, so a reference
/// there must not parse.
#[test]
fn the_target_of_a_write_takes_no_reference() {
    for sql in [
        "INSERT INTO t WITH ('k' = secret('a', 'b')) SELECT 1",
        "DELETE FROM t WITH ('k' = secret('a', 'b')) WHERE a = 1",
        "UPDATE t WITH ('k' = secret('a', 'b')) SET a = 1",
    ] {
        assert!(
            parse_statement(sql, &ParserOptions::default()).is_err(),
            "{sql}"
        );
        // The same statement with a constant parses.
        let constant = sql.replace("secret('a', 'b')", "'v'");
        parse_statement(&constant, &ParserOptions::default()).unwrap();
    }
    // The source of an INSERT is a read.
    let sql = "INSERT INTO t SELECT * FROM s WITH ('k' = secret('a', 'b'))";
    parse_statement(sql, &ParserOptions::default()).unwrap();
}

#[test]
fn the_logged_text_keeps_the_reference_and_hides_a_value() {
    let sql = "SELECT * FROM t WITH ('password' = secret('prod', 'db'), 'token' = 'hunter2')";
    let shown = redact_sql(sql).to_string();
    assert!(shown.contains("secret('prod', 'db')"), "{shown}");
    assert!(!shown.contains("hunter2"), "{shown}");
}
