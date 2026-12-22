// SPDX-License-Identifier: Apache-2.0
//! The AST helpers other crates walk with: `Expr::for_each_child` (including
//! the expressions of an inline window specification), the span of a script
//! element, and the temporary function name checks.
#![expect(clippy::panic, reason = "test code")]

use krishiv_sql::ast::{Expr, ScriptStatement, Statement};
use krishiv_sql::{ParserOptions, parse_named_expression, parse_statement};

/// The source text of each direct child of the expression `sql`.
fn children(sql: &str) -> Vec<String> {
    let item = parse_named_expression(sql, &ParserOptions::default())
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    let mut out = Vec::new();
    item.expr
        .for_each_child(&mut |c: &Expr| out.push(sql[c.span.range()].to_string()));
    out
}

#[test]
fn children_are_visited_in_order() {
    assert_eq!(children("a + b * c"), ["a", "b * c"]);
    assert_eq!(children("a"), Vec::<String>::new());
    assert_eq!(children("f(x, y)"), ["x", "y"]);
}

#[test]
fn an_inline_window_specification_is_visited_after_the_arguments() {
    // Arguments, then partitioning, ordering and the frame offsets.
    assert_eq!(
        children(
            "sum(x) OVER (PARTITION BY p, q ORDER BY o, r \
             ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING)"
        ),
        ["x", "p", "q", "o", "r", "1", "2"]
    );
    // A named window holds no expressions of its own.
    assert_eq!(children("sum(x) OVER w"), ["x"]);
    // A frame without an end bound.
    assert_eq!(
        children("sum(x) OVER (ORDER BY o ROWS 3 PRECEDING)"),
        ["x", "o", "3"]
    );
}

#[test]
fn a_script_element_spans_its_source_text() {
    let sql = "BEGIN DECLARE v INT DEFAULT 1; SELECT v; END";
    let Statement::Script(script) =
        parse_statement(sql, &ParserOptions::default()).unwrap_or_else(|e| panic!("{sql}: {e:?}"))
    else {
        panic!("not a script");
    };
    let spans: Vec<&str> = script
        .body
        .iter()
        .map(|s: &ScriptStatement| &sql[s.span().range()])
        .collect();
    assert_eq!(spans, ["DECLARE v INT DEFAULT 1", "SELECT v"]);
}

#[test]
fn a_temporary_function_name_takes_no_database() {
    let refusal = |sql: &str, options: &ParserOptions| {
        parse_statement(sql, options)
            .err()
            .map(|e| e.error.error_class().name().to_owned())
    };
    let new = ParserOptions::default();
    let old = ParserOptions {
        qualified_temp_functions: false,
        ..ParserOptions::default()
    };
    // From Spark 4.2 on the session's own qualifier is allowed, and no other.
    let sql = "DROP TEMPORARY FUNCTION db.f";
    assert_eq!(
        refusal(sql, &new).as_deref(),
        Some("INVALID_TEMP_OBJ_QUALIFIER")
    );
    // The name parts of an accepted `DROP TEMPORARY FUNCTION`.
    let dropped = |sql: &str, options: &ParserOptions| match parse_statement(sql, options) {
        Ok(Statement::DropFunction(f)) if f.temporary => f
            .name
            .parts
            .into_iter()
            .map(|p| p.value)
            .collect::<Vec<_>>(),
        other => panic!("{sql}: {other:?}"),
    };
    assert_eq!(dropped("DROP TEMPORARY FUNCTION f", &new), ["f"]);
    assert_eq!(
        dropped("DROP TEMPORARY FUNCTION session.f", &new),
        ["session", "f"]
    );
    assert_eq!(
        dropped("DROP TEMPORARY FUNCTION System.Session.f", &new),
        ["System", "Session", "f"]
    );
    // Before it, a temporary function's name has one part.
    for sql in [
        sql,
        "DROP TEMPORARY FUNCTION session.f",
        "CREATE TEMPORARY FUNCTION a.b.f() RETURNS INT RETURN 1",
    ] {
        assert_eq!(
            refusal(sql, &old).as_deref(),
            Some("INVALID_SQL_SYNTAX.MULTI_PART_NAME"),
            "{sql}"
        );
    }
    assert_eq!(
        refusal(
            "CREATE TEMPORARY FUNCTION db.f() RETURNS INT RETURN 1",
            &old
        )
        .as_deref(),
        Some("INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_DATABASE")
    );
    assert_eq!(dropped("DROP TEMPORARY FUNCTION f", &old), ["f"]);
}
