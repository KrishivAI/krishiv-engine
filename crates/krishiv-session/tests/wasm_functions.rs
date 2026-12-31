// SPDX-License-Identifier: Apache-2.0
//! `CREATE TEMPORARY FUNCTION ... LANGUAGE WASM` (feature `extensions-wasm`): registration,
//! calls, replacement, `DROP`, and every refusal. The guests are written as text.
#![expect(clippy::unwrap_used, reason = "tests")]

use std::sync::Arc;

use arrow_array::RecordBatch;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_kernels::binary_style::BinaryStyle;
use krishiv_session::{DenyAll, Session};

/// Returns its input: a function of one argument whose type is the result type returns it.
const ECHO: &str =
    "(i64.or (i64.shl (i64.const 1024) (i64.const 32)) (i64.extend_i32_u (local.get $len)))";
/// Fails without a message.
const FAIL: &str = "(i64.const 0)";

/// A module whose `call` has `body`, as the body of a function.
fn module(body: &str) -> String {
    let wasm = wat::parse_str(format!(
        r#"(module
            (memory (export "memory") 4)
            (func (export "input") (param i32) (result i32) (i32.const 1024))
            (func (export "call") (param $len i32) (result i64) {body}))"#
    ))
    .unwrap();
    let mut text = BinaryStyle::Base64.render(&wasm);
    while !text.len().is_multiple_of(4) {
        text.push('=');
    }
    text
}

fn sql(s: &Session, text: &str) -> Result<Vec<RecordBatch>, KrishivError> {
    block_on(async { s.sql(text).await?.collect().await })
}

/// The rows of `text` as `a|b` lines.
fn rows(s: &Session, text: &str) -> Vec<String> {
    use arrow_cast::display::array_value_to_string;
    let mut out = Vec::new();
    for batch in sql(s, text).unwrap() {
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = batch
                .columns()
                .iter()
                .map(|c| array_value_to_string(c, row).unwrap())
                .collect();
            out.push(cells.join("|"));
        }
    }
    out
}

#[track_caller]
fn refused(s: &Session, text: &str, class: ErrorClass) -> String {
    let e = sql(s, text).unwrap_err();
    assert_eq!(e.error_class(), class, "{e}");
    e.to_string()
}

/// `CREATE <kind> FUNCTION f(x BIGINT) RETURNS BIGINT LANGUAGE WASM` with `body`.
fn create(kind: &str, body: &str) -> String {
    format!("CREATE {kind} FUNCTION f(x BIGINT) RETURNS BIGINT LANGUAGE WASM AS $${body}$$")
}

fn with_echo() -> Session {
    let s = Session::new().unwrap();
    sql(&s, &create("TEMPORARY", &module(ECHO))).unwrap();
    s
}

#[test]
fn a_function_is_called_over_rows_and_in_filters() {
    let s = with_echo();
    assert_eq!(
        rows(
            &s,
            "SELECT f(id) + 1 AS y FROM range(4) WHERE f(id) > 1 ORDER BY y"
        ),
        ["3", "4"]
    );
    // The argument is cast to the parameter's type.
    assert_eq!(rows(&s, "SELECT F(CAST(7 AS INT))"), ["7"]);
    refused(
        &s,
        "SELECT f(1, 2)",
        ErrorClass::WrongNumArgsWithoutSuggestion,
    );
}

#[test]
fn strings_and_nulls_pass() {
    let s = Session::new().unwrap();
    let body = module(ECHO);
    sql(
        &s,
        &format!(
            "CREATE TEMPORARY FUNCTION g(x STRING) RETURNS STRING LANGUAGE WASM NOT DETERMINISTIC \
             AS '{body}'"
        ),
    )
    .unwrap();
    assert_eq!(
        rows(
            &s,
            "SELECT coalesce(g(c), 'none') FROM VALUES ('añ'), (NULL) t(c)"
        ),
        ["añ", "none"]
    );
}

#[test]
fn replace_and_drop() {
    let s = with_echo();
    refused(
        &s,
        &create("TEMPORARY", &module(ECHO)),
        ErrorClass::RoutineAlreadyExists,
    );
    sql(&s, &create("OR REPLACE TEMPORARY", &module(FAIL))).unwrap();
    refused(
        &s,
        "SELECT f(id) FROM range(1)",
        ErrorClass::FailedExecuteUdf,
    );
    // A replacement that does not load leaves the function as it was.
    sql(&s, &create("OR REPLACE TEMPORARY", &module(ECHO))).unwrap();
    refused(
        &s,
        &create("OR REPLACE TEMPORARY", "AAAA"),
        ErrorClass::FailedExecuteUdf,
    );
    assert_eq!(rows(&s, "SELECT f(id) FROM range(1)"), ["0"]);
    sql(&s, "DROP TEMPORARY FUNCTION f").unwrap();
    refused(&s, "SELECT f(1)", ErrorClass::UnresolvedRoutine);
}

#[test]
fn of_concurrent_creates_of_one_name_one_wins() {
    let statement = create("TEMPORARY", &module(ECHO));
    for _ in 0..8 {
        let s = Session::new().unwrap();
        let start = std::sync::Barrier::new(4);
        let results: Vec<_> = std::thread::scope(|scope| {
            let run = || {
                start.wait();
                sql(&s, &statement)
            };
            let threads: Vec<_> = (0..4).map(|_| scope.spawn(run)).collect();
            threads.into_iter().map(|t| t.join().unwrap()).collect()
        });
        assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
        for error in results.into_iter().filter_map(Result::err) {
            assert!(
                error.to_string().contains("ROUTINE_ALREADY_EXISTS"),
                "{error}"
            );
        }
    }
}

#[test]
fn a_module_replaces_a_sql_function_but_not_the_reverse() {
    let s = Session::new().unwrap();
    let in_sql = "CREATE OR REPLACE TEMPORARY FUNCTION f(x BIGINT) RETURNS BIGINT RETURN x * 10";
    sql(&s, in_sql).unwrap();
    assert_eq!(rows(&s, "SELECT f(id) FROM range(1, 2)"), ["10"]);
    sql(&s, &create("OR REPLACE TEMPORARY", &module(ECHO))).unwrap();
    assert_eq!(rows(&s, "SELECT f(id) FROM range(1, 2)"), ["1"]);
    // Spark refuses a SQL function over one that is not SQL.
    refused(
        &s,
        in_sql,
        ErrorClass::UserDefinedFunctionsCannotReplaceNonSqlUdfWithSqlUdf,
    );
    assert_eq!(rows(&s, "SELECT f(id) FROM range(1, 2)"), ["1"]);
}

#[test]
fn a_new_session_does_not_see_the_function() {
    let s = with_echo();
    refused(
        &s.new_session(),
        "SELECT f(1)",
        ErrorClass::UnresolvedRoutine,
    );
}

#[test]
fn what_cannot_be_registered_is_refused() {
    let s = Session::new().unwrap();
    let echo = module(ECHO);
    let unsupported = ErrorClass::KrishivUnsupportedFeature;
    refused(&s, &create("TEMPORARY", "not base64!"), unsupported);
    refused(&s, &create("", &echo), unsupported);
    for text in [
        "CREATE TEMPORARY FUNCTION f(x INT) RETURNS INT LANGUAGE COBOL AS 'x'",
        "CREATE TEMPORARY FUNCTION f(x INT DEFAULT 1) RETURNS INT LANGUAGE WASM AS 'AAAA'",
        "CREATE TEMPORARY FUNCTION f(x INT) LANGUAGE WASM AS 'AAAA'",
    ] {
        refused(&s, text, unsupported);
    }
    refused(
        &s,
        "CREATE TEMPORARY FUNCTION f(x INT, X INT) RETURNS INT LANGUAGE WASM AS 'AAAA'",
        ErrorClass::DuplicateRoutineParameterNames,
    );
}

#[test]
fn a_tenants_session_needs_the_operators_switch() {
    let base = Session::new().unwrap();
    let mut principal = Principal::new("ana", PrincipalKind::User);
    principal.tenant = Some("acme".to_owned());
    let s = base.new_session_as(principal.clone(), Arc::new(krishiv_session::AllowAll));
    let text = refused(
        &s,
        &create("TEMPORARY", &module(ECHO)),
        ErrorClass::KrishivUdfLanguageDisabled,
    );
    assert!(text.contains("WASM"), "{text}");

    let allowed = Session::builder()
        .config("krishiv.udf.wasm.enabled", "true")
        .build()
        .unwrap()
        .new_session_as(principal, Arc::new(krishiv_session::AllowAll));
    sql(&allowed, &create("TEMPORARY", &module(ECHO))).unwrap();
    assert_eq!(rows(&allowed, "SELECT f(id) FROM range(1)"), ["0"]);

    let off = Session::builder()
        .config("krishiv.udf.wasm.enabled", "false")
        .build()
        .unwrap();
    refused(
        &off,
        &create("TEMPORARY", &module(ECHO)),
        ErrorClass::KrishivUdfLanguageDisabled,
    );
}

#[test]
fn registering_needs_a_privilege() {
    let s = Session::builder()
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(Arc::new(DenyAll))
        .build()
        .unwrap();
    let e = sql(&s, &create("TEMPORARY", &module(ECHO))).unwrap_err();
    assert_eq!(e.sql_state(), Some("42501"), "{e}");
}
