// SPDX-License-Identifier: Apache-2.0
//! JavaScript and TypeScript functions end to end: types and NULLs, errors, limits, the sandbox and cancelling.
#![expect(clippy::unwrap_used, reason = "tests")]

use std::time::{Duration, Instant};

use arrow_cast::display::{ArrayFormatter, FormatOptions};
use futures::executor::block_on;
use krishiv_session::Session;

fn session() -> Session {
    Session::new().unwrap()
}

/// Every value of the first column, as text; `NULL` for null.
fn rows(s: &Session, sql: &str) -> Result<Vec<String>, String> {
    let batches =
        block_on(async { s.sql(sql).await?.collect().await }).map_err(|e| e.to_string())?;
    let options = FormatOptions::default().with_null("NULL");
    let mut rows = Vec::new();
    for b in &batches {
        let column = ArrayFormatter::try_new(b.column(0), &options).map_err(|e| e.to_string())?;
        rows.extend((0..b.num_rows()).map(|i| column.value(i).to_string()));
    }
    Ok(rows)
}

/// Creates `f(params) RETURNS result` in `language`.
fn create(s: &Session, language: &str, signature: &str, body: &str) -> Result<(), String> {
    let sql = format!(
        "CREATE OR REPLACE TEMPORARY FUNCTION f{signature} LANGUAGE {language} AS $$\n{body}\n$$"
    );
    block_on(s.sql(&sql)).map(drop).map_err(|e| e.to_string())
}

fn js(s: &Session, signature: &str, body: &str) {
    create(s, "JAVASCRIPT", signature, body).unwrap();
}

/// The error of `SELECT f(1)` with `body`.
fn failure(s: &Session, body: &str) -> String {
    js(s, "(a INT) RETURNS INT", body);
    rows(s, "SELECT f(id) FROM range(1)").unwrap_err()
}

#[test]
fn each_type_goes_in_and_out_with_its_nulls() {
    let s = session();
    for (t, value) in [
        ("BOOLEAN", "true"),
        ("TINYINT", "-128Y"),
        ("SMALLINT", "32767S"),
        ("INT", "-2147483648"),
        ("BIGINT", "9223372036854775807L"),
        ("FLOAT", "1.5F"),
        ("DOUBLE", "-0.1D"),
        ("DECIMAL(5,2)", "-12.50BD"),
        (
            "DECIMAL(38,10)",
            "1234567890123456789012345678.0123456789BD",
        ),
        ("STRING", "'größe 🎉'"),
        ("STRING", "''"),
        ("BINARY", "X'00FF10'"),
        ("DATE", "DATE'1969-12-31'"),
        ("TIMESTAMP", "TIMESTAMP'2024-02-29 12:34:56.123456'"),
        ("TIMESTAMP_NTZ", "TIMESTAMP_NTZ'1960-01-01 00:00:00.000001'"),
        ("ARRAY<INT>", "array(1, NULL, 3)"),
        ("MAP<STRING, BIGINT>", "map('a', 1L, 'b', NULL)"),
        (
            "STRUCT<a: INT, b: ARRAY<STRING>>",
            "named_struct('a', 1, 'b', array('x', NULL))",
        ),
    ] {
        js(&s, &format!("(v {t}) RETURNS {t}"), "return v;");
        let sql = format!(
            "SELECT CASE WHEN id = 1 THEN f(v) IS NULL ELSE to_json(struct(f(v) AS x)) = to_json(struct(v AS x)) END \
             FROM (SELECT id, IF(id = 1, NULL, CAST({value} AS {t})) AS v FROM range(3))"
        );
        assert_eq!(rows(&s, &sql).unwrap(), ["true"; 3], "{t} {value}");
    }
}

#[test]
fn undefined_is_null_and_nothing_is_converted_silently() {
    let s = session();
    js(&s, "(a INT) RETURNS INT", "");
    assert_eq!(rows(&s, "SELECT f(1)").unwrap(), ["NULL"]);
    for body in [
        "return '1';",
        "return 1.5;",
        "return 2147483648;",
        "return {};",
    ] {
        let e = failure(&s, body);
        assert!(e.contains("FAILED_EXECUTE_UDF"), "{body}: {e}");
    }
}

#[test]
fn an_error_names_its_line() {
    let s = session();
    let e = failure(&s, "const x = null;\n\nreturn x.y;");
    assert!(e.contains("TypeError") && e.contains("line 4"), "{e}");
    let e = create(&s, "JAVASCRIPT", "(a INT) RETURNS INT", "return a +;").unwrap_err();
    assert!(e.contains("SyntaxError") && e.contains("line 2"), "{e}");
}

#[test]
fn typescript_loses_its_types_and_keeps_its_lines() {
    let s = session();
    let body = "interface P { n: number }\nenum E { A = 40 }\nconst p: P = { n: a! };\nif (p.n > 5) throw new Error('big');\n\
                return (p.n as number) + E.A;";
    create(&s, "typescript", "(a INT) RETURNS INT", body).unwrap();
    assert_eq!(rows(&s, "SELECT f(2)").unwrap(), ["42"]);
    let e = rows(&s, "SELECT f(6)").unwrap_err();
    assert!(e.contains("Error: big (line 5)"), "{e}");
    let e = create(&s, "TYPESCRIPT", "(a INT) RETURNS INT", "const x: = 1;").unwrap_err();
    assert!(e.contains("line 2"), "{e}");
}

#[test]
fn nothing_outside_the_language_can_be_reached() {
    let s = session();
    js(
        &s,
        "() RETURNS STRING",
        "const names = ['process', 'require', 'fetch', 'XMLHttpRequest', 'WebSocket', 'Deno', 'Bun', 'window', 'std', \
         'os', 'console', 'setTimeout', 'WebAssembly', 'Worker'];\n\
         return names.filter((n) => n in globalThis).join();",
    );
    assert_eq!(rows(&s, "SELECT f()").unwrap(), [""]);
    // An import has no loader: neither form gets a module.
    assert!(create(&s, "JAVASCRIPT", "() RETURNS INT", "import 'fs';").is_err());
    js(
        &s,
        "() RETURNS INT",
        "import('fs').then(() => { globalThis.got = 1; }, () => {}); return globalThis.got ?? 0;",
    );
    let got = rows(&s, "SELECT f()");
    assert!(got.is_err() || got == Ok(vec!["0".to_owned()]), "{got:?}");
    // A body that closes the function early is still inside.
    let e = create(
        &s,
        "JAVASCRIPT",
        "() RETURNS INT",
        "}); process.exit(1); (function(){",
    )
    .unwrap_err();
    assert!(e.contains("FAILED_EXECUTE_UDF"), "{e}");
}

#[test]
fn a_deterministic_function_sees_no_clock() {
    let s = session();
    js(&s, "() RETURNS BIGINT", "return Date.now();");
    assert_eq!(rows(&s, "SELECT f()").unwrap(), ["0"]);
    // `performance` reads the same clock.
    block_on(s.sql(
        "CREATE TEMPORARY FUNCTION p() RETURNS DOUBLE LANGUAGE JAVASCRIPT AS $$ return performance.now(); $$",
    ))
    .unwrap();
    assert_eq!(rows(&s, "SELECT p()").unwrap(), ["0.0"]);
    block_on(s.sql(
        "CREATE OR REPLACE TEMPORARY FUNCTION f() RETURNS BIGINT LANGUAGE JAVASCRIPT NOT DETERMINISTIC AS $$ return Date.now(); $$",
    ))
    .unwrap();
    assert_eq!(rows(&s, "SELECT f() > 1700000000000").unwrap(), ["true"]);
}

#[test]
fn a_limit_fails_the_query_and_not_the_session() {
    let s = session();
    for body in [
        "const held = []; while (true) held.push(new Uint8Array(1 << 20));",
        "const g = (n) => g(n + 1) + 1; return g(0);",
        "return 'x'.repeat(1 << 29).length;",
    ] {
        let e = failure(&s, body);
        assert!(e.contains("FAILED_EXECUTE_UDF"), "{body}: {e}");
    }
    js(&s, "(a INT) RETURNS INT", "return a + 1;");
    assert_eq!(rows(&s, "SELECT f(1)").unwrap(), ["2"]);
}

#[test]
fn dropping_the_query_stops_an_endless_function() {
    let s = session();
    js(&s, "(a BIGINT) RETURNS INT", "while (true) {}");
    let start = Instant::now();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let df = s.sql("SELECT f(id) FROM range(1)").await.unwrap();
        let run = tokio::time::timeout(Duration::from_millis(300), df.collect());
        assert!(run.await.is_err());
    });
    drop(runtime);
    assert!(start.elapsed() < Duration::from_secs(10));
}

#[test]
fn a_name_or_type_without_a_javascript_form_is_refused() {
    let s = session();
    for signature in [
        "(class INT) RETURNS INT",
        "(`a b` INT) RETURNS INT",
        "(a VARIANT) RETURNS INT",
        "(a INT) RETURNS INTERVAL DAY",
    ] {
        let e = create(&s, "JAVASCRIPT", signature, "return 1;").unwrap_err();
        assert!(
            e.contains("KRISHIV_UNSUPPORTED_FEATURE"),
            "{signature}: {e}"
        );
    }
}

#[test]
fn a_template_in_the_body_is_not_a_session_variable() {
    let s = session();
    js(&s, "(a INT) RETURNS STRING", "return `<${a}>`;");
    assert_eq!(rows(&s, "SELECT f(7)").unwrap(), ["<7>"]);
}
