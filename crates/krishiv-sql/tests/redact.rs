// SPDX-License-Identifier: Apache-2.0
//! Query-text redaction: a canary secret written into query text in every
//! way never survives redaction, and never reaches a lowered plan's
//! `Display`, `Debug` or canonical encoding.

#![cfg(feature = "lower")]

use krishiv_plan::{Plan, SourceId};
use krishiv_sql::{ParserOptions, parse_and_lower, redact_sql};

fn lower(sql: &str) -> Result<Plan, krishiv_sql::ParseError> {
    parse_and_lower(sql, &ParserOptions::default(), SourceId(0))
}

const CANARY: &str = "Canary7f3a9c";

/// Every way a secret is written into query text; `CANARY` (or the digits
/// `70319753`) is the secret.
const SECRETS: [&str; 28] = [
    "SELECT a FROM t WITH ('password' = 'Canary7f3a9c', 'path' = 's3a://b/k')",
    "SELECT a FROM t WITH (fs.s3a.secret.key = 'Canary7f3a9c', other = 1)",
    "SELECT a FROM t WITH (token 'Canary7f3a9c')",
    "SELECT a FROM t WITH (`api.Key` = R'Canary7f3a9c')",
    "SELECT a FROM t WITH ('url' = 'jdbc:postgresql://u:Canary7f3a9c@h/db?ssl=true')",
    "SELECT * FROM parquet.`s3a://AKIA:Canary7f3a9c@bucket/k`",
    "SELECT 'https://u:Canary7f3a9c@h/x?sig=Canary7f3a9c' AS s FROM t",
    "SELECT a FROM t -- password=Canary7f3a9c",
    "SELECT a /* token: Canary7f3a9c */ FROM t",
    "SELECT a FROM t WITH ('password' = 'Canary7f3a9c",
    "SELECT a FROM t WITH ('password' = $s$Canary7f3a9c$s$)",
    "SELECT 'https://u:pa\\\\Canary7f3a9c@h/' AS s FROM t",
    "SELECT * FROM parquet.`s3a://AKIA:Canary7f3a9c@b/k",
    // Adjacent literals concatenate: every part is the value.
    "SELECT a FROM t WITH ('password' = 'x' 'Canary7f3a9c')",
    "SELECT a FROM t WITH ('password' 'x' 'Canary7f3a9c', 'k' = 'v')",
    // Signs and numbers, unquoted words, booleans.
    "SELECT a FROM t WITH (password = -70319753)",
    "SELECT a FROM t WITH (password = +70319753)",
    "SELECT a FROM t WITH (password = Canary7f3a9c)",
    "SELECT a FROM t WITH (password Canary7f3a9c)",
    // Escaped and quoted keys.
    "SELECT a FROM t WITH ('pass\\u0077ord' = 'Canary7f3a9c')",
    "SELECT a FROM t WITH (\"password\" = 'Canary7f3a9c')",
    "SELECT a FROM t WITH (`pass``word` = 'Canary7f3a9c', `secret` 'Canary7f3a9c')",
    // SET statements carry raw values.
    "SET spark.hadoop.fs.s3a.secret.key=Canary7f3a9c",
    "SET spark.hadoop.fs.s3a.secret.key = 'Canary7f3a9c' ;",
    "CREATE TABLE x USING parquet OPTIONS (password 'Canary7f3a9c') TBLPROPERTIES ('token' = 'Canary7f3a9c')",
    "SELECT a FROM t WITH (password = 'x' 'Canary7f3a9c'",
    // An escape that only decodes into the URL delimiters.
    "SELECT 'https://u:Canary7f3a9c\\u0040h/' AS s FROM t",
    "SELECT \"https://u:Canary7f3a9c\"\"@h/\" AS s FROM t",
];

fn leaks(text: &str) -> bool {
    text.contains(CANARY) || text.contains("70319753")
}

/// A doubled quote inside a key part reads as `pwd` / `password` when the
/// legacy consecutive-literal mode drops it; the text redactor has no parser
/// options, so each reading is classified on its own and any sensitive one
/// hides the value (the lowered plan uses the real options, where the key is
/// `p'wd`).
#[test]
fn a_doubled_quote_in_a_key_part_cannot_hide_a_secret_in_text() {
    for sql in [
        "SELECT a FROM t WITH ('p''wd' = 'Canary7f3a9c')",
        "SELECT a FROM t WITH ('pass''word' = 'Canary7f3a9c')",
    ] {
        let r = redact_sql(sql);
        assert!(!leaks(r.as_str()), "{sql} -> {}", r.as_str());
        assert!(r.as_str().contains("*********(redacted)"), "{sql}");
    }
}

#[test]
fn query_text_never_holds_the_canary() {
    for sql in SECRETS {
        let r = redact_sql(sql);
        for text in [r.as_str().to_owned(), r.to_string(), format!("{r:?}")] {
            assert!(!leaks(&text), "{sql} -> {text}");
        }
        assert!(r.as_str().contains("*********(redacted)"), "{sql}");
        for at in 0..sql.len() {
            assert!(!leaks(r.fragment(at..sql.len())), "{sql} @ {at}");
        }
    }
    // Only secrets are replaced; references and other options stay.
    let reference = "SELECT a FROM t WITH ('password' = secret('scope', 'Canary-ref'), 'x' = 'y')";
    assert_eq!(redact_sql(reference).as_str(), reference);
    // Text after the reference's call is a value, not the reference.
    let appended =
        "SELECT a FROM t WITH ('password' = secret('s', 'k') || 'Canary7f3a9c', 'x' = 'y')";
    let r = redact_sql(appended);
    assert_eq!(
        r.as_str(),
        "SELECT a FROM t WITH ('password' = *********(redacted), 'x' = 'y')"
    );
    let plain = "SELECT 'Canary7f3a9c' AS s FROM t WITH ('path' = 's3a://b/k', n = -1)";
    assert_eq!(redact_sql(plain).as_str(), plain);
    let reset = "RESET spark.hadoop.fs.s3a.secret.key";
    assert_eq!(redact_sql(reset).as_str(), reset);
    assert_eq!(
        redact_sql("SELECT a FROM t WITH ('password' = 'x' 'y', 'k' = 'v')").as_str(),
        "SELECT a FROM t WITH ('password' = *********(redacted), 'k' = 'v')"
    );
}

/// A connection string holds an account key or a signature, and is not a URL.
#[test]
fn a_connection_string_is_hidden() {
    let hidden = "SELECT * FROM t WITH ('cloudFiles.connectionString' = *********(redacted))";
    for value in [
        "AccountName=acct;AccountKey=Canary7f3a9c",
        "QueueEndpoint=https://acct.queue.core.windows.net;SharedAccessSignature=sv=1&sig=Canary7f3a9c",
    ] {
        let sql = format!("SELECT * FROM t WITH ('cloudFiles.connectionString' = '{value}')");
        assert_eq!(redact_sql(&sql).as_str(), hidden);
    }
}

/// The key stays and the value (to the end of the text, by design) is hidden:
/// a later statement's `=` does not move the boundary of a `SET key value`.
#[test]
fn set_redaction_keeps_the_key_and_every_other_statement() {
    for (sql, want) in [
        (
            "SET password Canary7f3a9c; SELECT 1 = 1",
            "SET password *********(redacted)",
        ),
        (
            "SET a = 1; SET password = Canary7f3a9c",
            "SET a = 1; SET password = *********(redacted)",
        ),
        (
            "SET password = ;Canary7f3a9c",
            "SET password =*********(redacted)",
        ),
        (
            "SET password =; Canary7f3a9c",
            "SET password =*********(redacted)",
        ),
        (
            "SET spark.hadoop.fs.s3a.secret.key=Canary7f3a9c",
            "SET spark.hadoop.fs.s3a.secret.key=*********(redacted)",
        ),
    ] {
        assert_eq!(redact_sql(sql).as_str(), want, "{sql}");
    }
}

/// Parsing, lowering and their errors (message, parameters, `Debug`) never
/// hold a secret, wherever it is written; nor does a lowered plan.
#[test]
fn errors_and_lowered_plans_never_hold_the_canary() {
    let broken = [
        "SELECT a FROM t WITH (password = Canary7f3a9c)",
        "SELECT a FROM t WITH (password = Canary7f3a9c Canary7f3a9c)",
        "SELECT a FROM t WITH (password = 'x' Canary7f3a9c)",
        "SELECT a FROM t WITH (token = 70319753 70319753)",
        "SELECT a FROM t WITH (password = -Canary7f3a9c)",
    ];
    for sql in SECRETS.iter().chain(broken.iter()) {
        match lower(sql) {
            Ok(plan) => {
                for out in [
                    format!("{plan:?}"),
                    plan.root().to_string(),
                    String::from_utf8_lossy(&plan.canonical_encoding()).into_owned(),
                ] {
                    assert!(!leaks(&out), "{sql}: {out}");
                }
            }
            Err(e) => {
                let params = format!("{:?}", e.error.message_parameters());
                for out in [e.to_string(), format!("{e:?}"), params] {
                    assert!(!leaks(&out), "{sql}: {out}");
                }
                let fragment = redact_sql(sql).fragment(e.span.range()).to_owned();
                assert!(!leaks(&fragment), "{sql}: {fragment}");
            }
        }
    }
}

/// The key argument of the AES functions is a secret in query text, however
/// the call is written; the other arguments stay.
#[test]
fn an_aes_key_argument_is_redacted_in_query_text() {
    for sql in [
        "SELECT aes_encrypt(1, 'Canary7f3a9c')",
        "SELECT AES_DECRYPT(unhex('00'), 'Canary7f3a9c', 'GCM')",
        "SELECT try_aes_decrypt(f(a, b), 'Canary7f3a9c' || x, 'GCM')",
        "SELECT builtin.aes_encrypt(1, Canary7f3a9c)",
        "SELECT `aes_encrypt`(1, 'Canary7f3a9c'",
        "SELECT \"aes_encrypt\"(1, 'Canary7f3a9c')",
        "SELECT \"try_aes_decrypt\"(1, 'Canary7f3a9c')",
        "SELECT aes_encrypt(DISTINCT 1, 'Canary7f3a9c')",
        "SELECT aes_encrypt(map('a', 'S')::MAP<STRING,STRING>['a'], 'Canary7f3a9c', 'XYZ')",
        "SELECT aes_encrypt(x::STRUCT<a: ARRAY<INT>, b: INT>.b, 'Canary7f3a9c')",
        "SELECT aes_encrypt(named_struct('a','Spark','b','x')::STRUCT<`a`: STRING, `b`: STRING>.a, 'Canary7f3a9c', 'XYZ')",
        "SELECT aes_encrypt(x::STRUCT<`a` ARRAY<INT>, `b` INT>.b, 'Canary7f3a9c')",
        "SELECT aes_encrypt(map('a','S')::MAP<CHARACTER(5), CHARACTER(5)>['a'], 'Canary7f3a9c', 'XYZ')",
        "SELECT aes_encrypt(x::ARRAY<GEOMETRY(4326)>[0], 'Canary7f3a9c')",
        "SELECT aes_encrypt(named_struct('a','Spark','b','x')::STRUCT<a STRING, b STRING>.a, 'Canary7f3a9c', 'XYZ')",
        "SELECT aes_encrypt(x::STRUCT<\"a\": INT, \"b\": INT>.b, 'Canary7f3a9c')",
        "SELECT aes_encrypt(CASE WHEN map < 1 THEN 'a' ELSE 'b' END, 'Canary7f3a9c') FROM t",
        "SELECT aes_encrypt(CASE WHEN array < col THEN 'a' ELSE 'b' END, 'Canary7f3a9c') FROM t",
        "SELECT aes_encrypt(CASE WHEN map < col THEN 'a' ELSE map('a','Spark')::MAP<STRING,STRING>['a'] END, 'Canary7f3a9c') FROM t",
        "SELECT aes_encrypt(key => 'Canary7f3a9c', input => 1)",
        "SELECT aes_decrypt(input => unhex('00'), mode => 'GCM', key => 'Canary7f3a9c')",
        "SELECT aes_encrypt(aes_encrypt(1, 'Canary7f3a9c'), 'Canary7f3a9c')",
        "SELECT aes_encrypt(1, 'Canary7f3a9c' || (SELECT max(x) FROM t))",
        "SELECT aes_encrypt(CASE WHEN map < col THEN 'a' ELSE 'b' END, 'Canary7f3a9c', CASE WHEN x > 0 THEN 'GCM' ELSE 'CBC' END) FROM t",
    ] {
        let r = redact_sql(sql);
        for at in 0..sql.len() {
            assert!(!leaks(r.fragment(at..sql.len())), "{sql} @ {at}");
        }
        assert!(!leaks(r.as_str()), "{sql} -> {}", r.as_str());
    }
    assert_eq!(
        redact_sql("SELECT aes_encrypt(f(1, 2), 'k', 'GCM')").as_str(),
        "SELECT aes_encrypt(*********(redacted))"
    );
    let plain = "SELECT other(1, 'k') , aes_encrypt()";
    assert_eq!(redact_sql(plain).as_str(), plain);
}

/// A wide AES call is masked in one linear pass: ordinary columns named like
/// type words never trigger a rescan of the call.
#[test]
fn a_wide_aes_call_redacts_in_linear_time() {
    let args = vec!["map"; 20_000].join(", ");
    let sql = format!("SELECT aes_encrypt(concat_ws('', {args}), 'Canary7f3a9c') FROM t");
    let r = redact_sql(&sql);
    assert!(!leaks(r.as_str()));
}

/// Deeply nested and unterminated AES calls are masked in one linear pass.
#[test]
fn nested_aes_calls_redact_in_linear_time() {
    let nested = format!(
        "{}1, 'Canary7f3a9c'{}",
        "aes_encrypt(".repeat(5_000),
        ")".repeat(5_000)
    );
    let open = "aes_encrypt(".repeat(20_000);
    for sql in [
        format!("SELECT {nested}"),
        format!("SELECT {open}'Canary7f3a9c'"),
    ] {
        let r = redact_sql(&sql);
        assert!(!leaks(r.as_str()));
    }
}

/// A nested block comment between `SET`, the key and the value, and a
/// value written without `=`, must not hide a secret; the key stays and the
/// value becomes the marker.
#[test]
fn set_with_nested_comments_or_no_equals_redacts() {
    for (sql, expected) in [
        (
            "SET /* a /* b */ c */ password = Canary7f3a9c",
            "SET /* a /* b */ c */ password = *********(redacted)",
        ),
        (
            "SET password /* /* x */ */ = 'Canary7f3a9c'",
            "SET password /* /* x */ */ = *********(redacted)",
        ),
        (
            "SET password = /* /* x */ */ Canary7f3a9c",
            "SET password = /* /* x */ */ *********(redacted)",
        ),
        (
            "SET password Canary7f3a9c",
            "SET password *********(redacted)",
        ),
        // A later statement's `=` does not move the value range (the
        // redaction runs to the end of the text, fail-safe).
        (
            "SET password Canary7f3a9c; SELECT 1 = 1",
            "SET password *********(redacted)",
        ),
        // A sensitive SET after other statements is still redacted.
        (
            "SET a = 1; SET password = Canary7f3a9c",
            "SET a = 1; SET password = *********(redacted)",
        ),
        (
            "SELECT 1; SET password Canary7f3a9c",
            "SELECT 1; SET password *********(redacted)",
        ),
    ] {
        assert_eq!(redact_sql(sql).as_str(), expected, "{sql}");
    }
}

#[test]
fn the_source_of_a_function_in_another_language_is_hidden() {
    let head = "CREATE OR REPLACE TEMPORARY FUNCTION f(language STRING) RETURNS STRING LANGUAGE";
    for body in [
        "WASM AS $$Canary7f3a9c$$",
        "wasm NOT DETERMINISTIC COMMENT 'c' as 'Canary7f3a9c'",
        "JAVASCRIPT AS $js$ const k = 'Canary7f3a9c'; return k; $js$;",
        // Not terminated, and a source that holds its own delimiter.
        "JAVASCRIPT AS $$ return 'Canary7f3a9c'",
        "JAVASCRIPT AS $$ a $$; return 'Canary7f3a9c'; $$",
    ] {
        let sql = format!("{head} {body}");
        let red = redact_sql(&sql);
        assert!(!leaks(red.as_str()), "{red}");
        assert!(red.as_str().starts_with(head), "{red}");
    }
}

#[test]
fn a_sql_function_and_other_aliases_are_not_hidden() {
    for sql in [
        "CREATE TEMPORARY FUNCTION f(a INT) RETURNS INT LANGUAGE SQL RETURN SELECT a AS 'x'",
        "CREATE TEMPORARY FUNCTION f(a INT) RETURNS INT LANGUAGE WASM RETURN CAST(a AS INT)",
        "CREATE TEMPORARY FUNCTION f(a INT) RETURNS INT RETURN a; SELECT language, a AS 'x' FROM t",
    ] {
        assert_eq!(redact_sql(sql).as_str(), sql);
    }
}
