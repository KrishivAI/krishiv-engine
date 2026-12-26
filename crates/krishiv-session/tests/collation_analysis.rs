// SPDX-License-Identifier: Apache-2.0
//! `COLLATE` and `collate()` through the analyzer (collations unit 2a, ADR 0043), with the
//! names, types and errors of the Spark 4.2.0 `collations-basic` golden.
#![cfg(test)]

use arrow_array::Array;
use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::Session;

fn run(sql: &str) -> Result<Vec<String>, KrishivError> {
    let s = Session::new()?;
    let df = block_on(s.sql(sql))?;
    let batches = block_on(df.collect())?;
    let mut out = Vec::new();
    for b in &batches {
        let c = &b.columns()[0];
        for i in 0..c.len() {
            out.push(if c.is_null(i) {
                "NULL".to_owned()
            } else if let Some(v) = c.as_string_view_opt() {
                v.value(i).to_owned()
            } else if let Some(v) = c.as_string_opt::<i32>() {
                v.value(i).to_owned()
            } else {
                format!("{c:?}")
            });
        }
    }
    Ok(out)
}

fn one(sql: &str) -> String {
    run(sql).unwrap().remove(0)
}

fn class(sql: &str) -> ErrorClass {
    run(sql).unwrap_err().error_class()
}

#[test]
fn collate_gives_the_collated_type() {
    assert_eq!(
        one("SELECT typeof('a' COLLATE utf8_lcase)"),
        "string collate UTF8_LCASE"
    );
    assert_eq!(
        one("SELECT typeof(collate('a', 'UNICODE_CI'))"),
        "string collate UNICODE_CI"
    );
    // A written UTF8_BINARY is the display-only marker: Spark prints it, nothing else sees it.
    assert_eq!(
        one("SELECT typeof('a' COLLATE UTF8_BINARY)"),
        "string collate UTF8_BINARY"
    );
    // Names are case-insensitive and may be qualified.
    assert_eq!(
        one("SELECT typeof('a' COLLATE SYSTEM.BUILTIN.utf8_lcase)"),
        "string collate UTF8_LCASE"
    );
}

#[test]
fn collate_keeps_the_value() {
    assert_eq!(one("SELECT 'AbC' COLLATE utf8_lcase"), "AbC");
}

#[test]
fn collate_checks_its_input_and_its_name() {
    assert_eq!(
        class("SELECT 1 COLLATE utf8_lcase"),
        ErrorClass::DatatypeMismatchUnexpectedInputType
    );
    assert_eq!(
        class("SELECT 'a' COLLATE no_such_collation"),
        ErrorClass::CollationInvalidName
    );
}

/// A collated value with no key (ICU without `collations-icu`) is refused in a comparing position instead of being
/// compared as bytes; `collation_keys.rs` runs every key-bearing operator. With `collations-icu`
/// ICU has a key, so this holds only without it.
#[cfg(not(feature = "collations-icu"))]
#[test]
fn comparing_positions_refuse_a_collated_value() {
    let ci = "('a' COLLATE unicode_ci)";
    for sql in [
        format!("SELECT {ci} = 'A'"),
        format!("SELECT {ci} <=> 'A'"),
        format!("SELECT {ci} < 'A'"),
        format!("SELECT {ci} BETWEEN 'a' AND 'b'"),
        format!("SELECT {ci} IN ('A', 'b')"),
        format!("SELECT * FROM (SELECT {ci} AS c) a JOIN (SELECT {ci} AS c) b ON a.c = b.c"),
    ] {
        assert_eq!(
            class(&sql),
            ErrorClass::KrishivUnsupportedFeature,
            "{sql} must be refused, not compared as bytes"
        );
    }
}

/// A refusal that is an ICU collation's in a build without ICU says so (R1-D-8).
#[cfg(not(feature = "collations-icu"))]
#[test]
fn icu_refusals_name_the_build() {
    for sql in [
        "SELECT 'a' COLLATE unicode_ci = 'A'",
        "SELECT x FROM (SELECT 'a' AS x) ORDER BY x COLLATE unicode",
        "SELECT upper('a' COLLATE de)",
    ] {
        let msg = run(sql).unwrap_err().to_string();
        assert!(msg.contains("no ICU collations"), "{sql}: {msg}");
    }
    // `SELECT DISTINCT` compares its projection's rows: the note is there too.
    let msg = run("SELECT DISTINCT x FROM (SELECT 'a' COLLATE unicode AS x)")
        .unwrap_err()
        .to_string();
    assert!(msg.contains("no ICU collations"), "{msg}");
    // A sketch over an ICU collation is refused in the ICU build too: no note.
    let msg = run("SELECT approx_count_distinct(x) FROM (SELECT 'a' COLLATE unicode AS x)")
        .unwrap_err()
        .to_string();
    assert!(!msg.contains("no ICU collations"), "{msg}");
    // `initcap` is refused in the ICU build too: no note that the build lacks ICU.
    let msg = run("SELECT initcap('a' COLLATE de)")
        .unwrap_err()
        .to_string();
    assert!(!msg.contains("no ICU collations"), "{msg}");
    // A refusal that is not ICU's keeps its text.
    let msg = run("SELECT 'a' COLLATE utf8_lcase IN ('a', 1)")
        .unwrap_err()
        .to_string();
    assert!(!msg.contains("ICU"), "{msg}");
}

/// What does not compare may still use a collated value.
#[test]
fn non_comparing_positions_accept_a_collated_value() {
    assert_eq!(one("SELECT 'a' COLLATE utf8_lcase"), "a");
    assert_eq!(
        one("SELECT c FROM (SELECT 'Ab' COLLATE utf8_lcase AS c) WHERE true"),
        "Ab"
    );
    assert_eq!(
        one("SELECT CAST(count(c) AS STRING) FROM (SELECT 'a' COLLATE utf8_lcase AS c)"),
        "1"
    );
}

#[test]
fn collation_names_the_collation_of_its_argument() {
    assert_eq!(
        one("SELECT collation('a' COLLATE utf8_lcase)"),
        "SYSTEM.BUILTIN.UTF8_LCASE"
    );
    assert_eq!(one("SELECT collation('a')"), "SYSTEM.BUILTIN.UTF8_BINARY");
    // An untyped NULL is the default string.
    assert_eq!(one("SELECT collation(NULL)"), "SYSTEM.BUILTIN.UTF8_BINARY");
    assert_eq!(
        one("SELECT collation('a' COLLATE en_ci)"),
        "SYSTEM.BUILTIN.en_CI"
    );
    assert_eq!(
        class("SELECT collation(1)"),
        ErrorClass::DatatypeMismatchUnexpectedInputType
    );
}

/// A table with collated columns: created, written, read back with the type kept.
#[test]
fn collated_columns_in_tables_keep_their_type() {
    let s = Session::new().unwrap();
    for sql in [
        "create table t1(a string collate utf8_binary, b string collate utf8_lcase) using parquet",
        "insert into t1 values('aaa', 'Bbb')",
    ] {
        block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    }
    let first = |sql: &str| -> String {
        let b = block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
        let c = &b[0].columns()[0];
        c.as_string_opt::<i32>().map_or_else(
            || c.as_string_view().value(0).to_owned(),
            |v| v.value(0).to_owned(),
        )
    };
    assert_eq!(
        first("select typeof(a) from t1"),
        "string collate UTF8_BINARY"
    );
    assert_eq!(
        first("select typeof(b) from t1"),
        "string collate UTF8_LCASE"
    );
    assert_eq!(first("select b from t1"), "Bbb");
    assert_eq!(
        first("select collation(b) from t1"),
        "SYSTEM.BUILTIN.UTF8_LCASE"
    );
}

/// A string function over collated strings takes their one collation (Spark's
/// `CollationTypeCoercion`): explicit beats implicit beats default.
#[test]
fn string_functions_take_the_collation_of_their_arguments() {
    assert_eq!(
        one("SELECT typeof(concat('a' COLLATE utf8_lcase, 'b'))"),
        "string collate UTF8_LCASE"
    );
    assert_eq!(
        one("SELECT typeof(upper('a' COLLATE utf8_lcase))"),
        "string collate UTF8_LCASE"
    );
    // The same explicit collation twice is fine; the value is untouched.
    assert_eq!(
        one("SELECT concat('a' COLLATE utf8_lcase, 'B' COLLATE utf8_lcase)"),
        "aB"
    );
    // A function with a non-string result keeps it.
    assert_eq!(one("SELECT typeof(length('a' COLLATE utf8_lcase))"), "int");
    // `collation()` itself is a plain string.
    assert_eq!(
        one("SELECT typeof(collation('a' COLLATE utf8_lcase))"),
        "string"
    );
}

#[test]
fn conflicting_collations_are_refused_like_spark() {
    assert_eq!(
        class("SELECT concat('a' COLLATE utf8_lcase, 'b' COLLATE unicode_ci)"),
        ErrorClass::CollationMismatchExplicit
    );
    // An explicit collation outranks an implicit one (a column).
    let s = Session::new().unwrap();
    for sql in [
        "create table t1(a string collate utf8_binary, b string collate utf8_lcase) using parquet",
        "insert into t1 values('x', 'y')",
    ] {
        block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    }
    // An explicit collation outranks the column's implicit one.
    assert_eq!(
        value_of(
            &s,
            "select typeof(concat(b, 'z' collate unicode_ci)) from t1"
        ),
        "string collate UNICODE_CI"
    );
    // Two different implicit collations are indeterminate.
    let err = block_on(s.sql("select trim(a, b) from t1")).unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::IndeterminateCollationInExpression
    );
}

/// Accent-insensitive ICU collations refuse string search; CI ones do not. Only the calls Spark
/// lists fail on operands without one collation; others (`levenshtein`) just run.
#[test]
fn search_and_indeterminate_rules_follow_spark() {
    assert_eq!(
        class("SELECT contains('Ab' COLLATE unicode_ai, 'a')"),
        ErrorClass::DatatypeMismatchUnexpectedInputType
    );
    assert_eq!(
        class("SELECT str_to_map('a:b' COLLATE unicode_ai)"),
        ErrorClass::DatatypeMismatchUnexpectedInputType
    );
    let s = Session::new().unwrap();
    for sql in [
        "create table t1(a string collate utf8_binary, b string collate utf8_lcase) using parquet",
        "insert into t1 values('abc', 'abcd')",
    ] {
        block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    }
    // `levenshtein` is not on Spark's indeterminate list: it just runs ('abc' to 'abcd').
    assert_eq!(
        value_of(&s, "select cast(levenshtein(a, b) as string) from t1"),
        "1"
    );
}

/// Calls whose answer depends on the collation refuse a non-binary one instead of matching
/// bytes (unit 5 brings the collation-aware kernels; `contains`, `startswith` and `endswith`
/// over `UTF8_LCASE` are there, unit 5a, and so are the trim family, `replace`, `translate`,
/// `split_part` and `substring_index`, unit 5c); binary strings are untouched.
#[test]
fn collation_dependent_calls_refuse_instead_of_matching_bytes() {
    let l = "('Ab' COLLATE utf8_lcase)";
    for sql in [
        format!("SELECT {l} RLIKE '^a'"),
        "SELECT 'Ab' COLLATE unicode_ci LIKE 'a%'".to_owned(),
        format!("SELECT regexp_replace({l}, 'a', 'x')"),
        // ICU4J's search finds little of what is there in Thai.
        "SELECT replace('aAb' COLLATE th_ci, 'a', 'x')".to_owned(),
        "SELECT translate('aAb' COLLATE th_ci, 'a', 'x')".to_owned(),
        // ICU4X takes Lakota's letter `ȟ` for an `h` with an accent.
        "SELECT replace('ȟ' COLLATE lkt_ci_ai, 'h', 'x')".to_owned(),
        "SELECT trim('a' FROM 'aAb' COLLATE unicode_ci)".to_owned(),
        "SELECT split_part('aAb' COLLATE unicode_ci, 'x', 1)".to_owned(),
        "SELECT substring_index('aAb' COLLATE unicode_ci, 'x', 1)".to_owned(),
        "SELECT 'a ' COLLATE utf8_binary_rtrim LIKE 'a'".to_owned(),
        "SELECT initcap('a' COLLATE unicode_ci)".to_owned(),
    ] {
        assert_eq!(
            class(&sql),
            ErrorClass::KrishivUnsupportedFeature,
            "{sql} must be refused, not matched as bytes"
        );
    }
    // Plain strings, an explicit UTF8_BINARY and UTF8_LCASE case mapping are unchanged.
    assert_eq!(one("SELECT CAST(contains('Ab', 'a') AS STRING)"), "false");
    assert_eq!(
        one("SELECT CAST(contains('Ab' COLLATE utf8_binary, 'a') AS STRING)"),
        "false"
    );
    assert_eq!(one("SELECT upper('ab' COLLATE utf8_lcase)"), "AB");
}

/// `replace` and `translate` over ICU collations, as Spark 4.2.1 answers them; every rule of the search is in
/// `krishiv-kernels` (`string/icu_search`).
#[cfg(feature = "collations-icu")]
#[test]
fn replace_and_translate_search_by_an_icu_collation() {
    for (call, want) in [
        (
            "translate('AaBbCc' COLLATE unicode_ci, 'abc', '123')",
            "112233",
        ),
        (
            "translate('AaBbCc' COLLATE unicode, 'abc', '123')",
            "A1B2C3",
        ),
        (
            "translate('AaBbCc' COLLATE unicode_ci_rtrim, 'abc', '123')",
            "112233",
        ),
        ("translate('ach' COLLATE cs_ci, 'c', 'x')", "ach"),
        ("replace('AaBbCc' COLLATE unicode_ci, 'ab', 'X')", "AXbCc"),
        (
            "replace('Straße STRASSE' COLLATE unicode_ci_ai, 'ss', 'X')",
            "StraXe STRAXE",
        ),
        ("replace('aAb', 'a' COLLATE unicode_ci, 'x')", "xxb"),
        (
            "replace(CAST(array('aAb') AS ARRAY<STRING COLLATE unicode_ci>)[0], 'a', 'x')",
            "xxb",
        ),
    ] {
        assert_eq!(one(&format!("SELECT {call}")), want, "{call}");
        assert!(
            one(&format!("SELECT collation({call})"))
                .to_ascii_lowercase()
                .contains("unicode")
                || call.contains("cs_ci"),
            "{call} keeps its collation"
        );
    }
    // Only a collation that ignores accents but not case is refused (Spark's rule).
    assert_eq!(
        class("SELECT replace('aAb' COLLATE unicode_ai, 'a', 'x')"),
        ErrorClass::DatatypeMismatchUnexpectedInputType
    );
}

/// `İ` (U+0130) lower-cases to `i` + U+0307 and Spark (`lowercaseMatchLengthFrom`,
/// `lowercaseMatchUntil`) refuses a match that starts or ends inside the pair, so a pattern that
/// could do that is not run on the lower-cased key as a plain compare (unit 5a review B1); since
/// unit 5b such a pattern, and a per-row pattern, runs the lower-case search kernel and answers
/// false as Spark does.
#[test]
fn lcase_search_answers_a_pattern_that_could_split_the_dotted_capital_i() {
    for (call, want) in [
        ("contains('\u{130}' COLLATE utf8_lcase, 'i')", "false"),
        ("startswith('\u{130}' COLLATE utf8_lcase, 'i')", "false"),
        ("endswith('\u{130}' COLLATE utf8_lcase, '\u{307}')", "false"),
        ("contains('Ab' COLLATE utf8_lcase, concat('a', ''))", "true"),
    ] {
        assert_eq!(
            one(&format!("SELECT CAST({call} AS STRING)")),
            want,
            "{call}"
        );
    }
    assert_eq!(
        one("SELECT CAST(contains('Ab' COLLATE utf8_lcase, 'a') AS STRING)"),
        "true"
    );
    // Values of a real Spark 4.2.0 run (`ops/scripts/spark-local.sh`): a pattern that cannot split
    // the pair is answered on the key; a split of it is false in Spark too (refused here).
    assert_eq!(
        one("SELECT CAST(contains('a\u{130}b' COLLATE utf8_lcase, 'b') AS STRING)"),
        "true"
    );
    assert_eq!(
        one("SELECT CAST(contains('\u{130}' COLLATE utf8_lcase, 'i\u{307}') AS STRING)"),
        "true"
    );
}

/// Indeterminate input gives Spark's `string collate null` result (`collations-padding-trim`
/// `rpad`, `collations-basic` `elt`); the calls Spark fails on still fail.
#[test]
fn indeterminate_string_results_carry_the_null_collation() {
    let s = Session::new().unwrap();
    for sql in [
        "create table t1(a string collate utf8_binary, b string collate utf8_lcase) using parquet",
        "insert into t1 values('abc', 'abcd')",
    ] {
        block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    }
    assert_eq!(value_of(&s, "select rpad(a, 8, b) from t1"), "abcabcda");
    assert_eq!(
        value_of(&s, "select typeof(rpad(a, 8, b)) from t1"),
        "string collate null"
    );
    assert_eq!(
        class_of(&s, "select upper(concat(a, b)) from t1"),
        ErrorClass::IndeterminateCollationInExpression
    );
    for sql in [
        "select concat(a, b) = 'x' from t1",
        "select concat(a, b) in ('x') from t1",
    ] {
        assert_eq!(
            class_of(&s, sql),
            ErrorClass::IndeterminateCollationInExpression,
            "{sql}"
        );
    }
    // The run-time failure keeps the call's own result type.
    assert_eq!(
        value_of(&s, "select typeof(str_to_map(a, ',', b)) from t1 limit 1"),
        "map<string collate null,string collate null>"
    );
    // `format_string` takes its collation from the format alone.
    assert_eq!(
        value_of(&s, "select typeof(format_string(a, a, b)) from t1 limit 1"),
        "string collate UTF8_BINARY"
    );
    // The strength of a nested `format_string` is that of its format alone: the lcase argument
    // does not conflict with the explicit binary operand outside.
    assert!(
        run("select concat(format_string('%s', 'a' collate utf8_lcase), 'b' collate utf8_binary)")
            .is_ok()
    );
    // A qualified call is not the builtin the collation rewrites stand for.
    assert_ne!(
        class_of(&s, "select session.instr('Ab' collate utf8_lcase, 'a')"),
        ErrorClass::KrishivUnsupportedFeature
    );
    assert!(run("select session.instr('Ab' collate utf8_lcase, 'a')").is_err());
    assert!(run("select builtin.instr('Ab' collate utf8_lcase, 'a')").is_ok());
    // `instr` takes two arguments: a third is the usual arity error, not a start position.
    assert!(run("select instr('Ab' collate utf8_lcase, 'a', 99)").is_err());
    // An overwrite refused for its indeterminate column keeps the old table.
    block_on(
        block_on(s.sql("create table keep using parquet as select 1 as x"))
            .unwrap()
            .collect(),
    )
    .unwrap();
    let df = block_on(s.sql("select concat(a, b) c from t1")).unwrap();
    let r = block_on(df.write().mode("overwrite").save_as_table("keep"));
    assert_eq!(
        r.unwrap_err().error_class(),
        ErrorClass::IndeterminateCollationInSchema
    );
    let kept = block_on(block_on(s.sql("select x from keep")).unwrap().collect()).unwrap();
    assert_eq!(
        kept.iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum::<usize>(),
        1
    );
    // Calls Spark carries the type through are not modelled yet.
    assert_eq!(
        class_of(&s, "select length(concat(a, b)) from t1"),
        ErrorClass::KrishivUnsupportedFeature
    );
    // A schema may not hold the indeterminate type.
    for sql in [
        "create table ct using parquet as select rpad(a, 8, b) r from t1",
        "create view cv as select concat(a, b) c from t1",
        "create temporary view tv as select concat(a, b) c from t1",
        "create table ct2 using parquet as select split_part(a, b, 1) x from t1",
        "create temporary view tv2 as select split_part(a, b, 1) x from t1",
    ] {
        assert_eq!(
            class_of(&s, sql),
            ErrorClass::IndeterminateCollationInSchema,
            "{sql}"
        );
    }
    // Map keys may not be collated, and the indeterminate collation is no exception.
    assert_eq!(
        class_of(
            &s,
            "create table ct3 using parquet as select str_to_map(a, ',', b) x from t1"
        ),
        ErrorClass::UnsupportedFeatureCollationsInMapKeys
    );
    // The run-time error fires only for a row with both operands (Spark's string functions ignore NULLs).
    block_on(
        block_on(s.sql("insert into t1 values(NULL, 'x'), ('y', NULL)"))
            .unwrap()
            .collect(),
    )
    .unwrap();
    assert_eq!(
        value_of(
            &s,
            "select cast(count(*) as string) from (select split_part(a, b, 1) x from t1 where a is null or b is null)"
        ),
        "2"
    );
    assert_eq!(
        value_of(
            &s,
            "select cast(count(*) as string) from (select str_to_map(a, ',', b) x from t1 where a is null or b is null)"
        ),
        "2"
    );
    // `split_part` raises on its first two operands alone: a NULL index does not skip the row.
    let df = block_on(s.sql("select split_part(a, b, cast(null as int)) from t1")).unwrap();
    let e = block_on(df.collect()).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::IndeterminateCollation);
    let df = block_on(s.sql("select split_part(a, b, 1) from t1")).unwrap();
    let e = block_on(df.collect()).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::IndeterminateCollation);
    // `levenshtein` is not on Spark's indeterminate list: it just runs ('abc' to 'abcd').
    assert_eq!(
        value_of(
            &s,
            "select cast(levenshtein(a, b) as string) from t1 where length(a) = 3 and length(b) = 4"
        ),
        "1"
    );
}

/// Defaults and switches the engine does not honour yet are refused instead of being ignored
/// (ADR 0043 Decisions 7 and 9): a silently ignored `DEFAULT COLLATION` would type strings
/// wrongly.
#[test]
fn unsupported_collation_defaults_and_switches_are_refused() {
    let s = Session::new().unwrap();
    for (sql, class) in [
        (
            "CREATE SCHEMA s1 DEFAULT COLLATION UTF8_LCASE",
            ErrorClass::UnsupportedFeatureSchemaLevelCollations,
        ),
        (
            "CREATE TABLE tm (m MAP<STRING COLLATE UTF8_LCASE, INT>)",
            ErrorClass::UnsupportedFeatureCollationsInMapKeys,
        ),
        (
            "SET spark.sql.legacy.collationAwareHashFunctions = true",
            ErrorClass::KrishivUnsupportedFeature,
        ),
        (
            "SET spark.sql.collation.allowInMapKeys = true",
            ErrorClass::KrishivUnsupportedFeature,
        ),
    ] {
        let e = block_on(s.sql(sql)).unwrap_err();
        assert_eq!(e.error_class(), class, "{sql}");
    }
    // The defaults themselves, a binary view default, and the switches off are fine; the
    // session default collation does not change literals (Spark 4.2).
    for sql in [
        "SET spark.sql.collation.allowInMapKeys = false",
        "SET spark.sql.session.collation.default = UTF8_LCASE",
        "CREATE VIEW vb DEFAULT COLLATION UTF8_BINARY AS SELECT 'a' AS c",
    ] {
        block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    }
    assert_eq!(
        class_of(&s, "SET COLLATION UTF8_LCASE"),
        ErrorClass::InvalidSetSyntax
    );
}

/// A permanent view's `DEFAULT COLLATION` types the literals of its text, names them as Spark does
/// (`'a' collate UTF8_LCASE`), is read through the view, stays with `ALTER VIEW .. AS`, and does not
/// reach the reader's own literals.
#[test]
fn a_permanent_view_default_collation_types_its_literals() {
    let s = Session::new().unwrap();
    let go = |sql: &str| block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    let value = |sql: &str| -> String {
        let b = go(sql);
        let c = &b[0].columns()[0];
        c.as_string_view_opt()
            .map(|v| v.value(0).to_owned())
            .or_else(|| c.as_string_opt::<i32>().map(|v| v.value(0).to_owned()))
            .unwrap()
    };
    go("CREATE VIEW vd DEFAULT COLLATION UTF8_LCASE AS SELECT 'a' AS c1");
    assert_eq!(
        value("SELECT collation(c1) FROM vd"),
        "SYSTEM.BUILTIN.UTF8_LCASE"
    );
    // `TRY_CAST` is a written cast too (`USER_SPECIFIED_CAST`).
    go("CREATE VIEW vt DEFAULT COLLATION UTF8_LCASE AS SELECT TRY_CAST(1 AS STRING) AS c");
    assert_eq!(
        value("SELECT collation(c) FROM vt"),
        "SYSTEM.BUILTIN.UTF8_LCASE"
    );
    // The reader's literal is its own: the view column (implicit) wins the comparison.
    assert_eq!(value("SELECT CAST(c1 = 'A' AS STRING) FROM vd"), "true");
    assert_eq!(value("SELECT collation('a')"), "SYSTEM.BUILTIN.UTF8_BINARY");
    go("ALTER VIEW vd AS SELECT 'b' AS c1");
    assert_eq!(
        value("SELECT collation(c1) FROM vd"),
        "SYSTEM.BUILTIN.UTF8_LCASE"
    );
    // A nested view under another default keeps its own.
    go("CREATE VIEW vo AS SELECT c1 FROM vd");
    assert_eq!(
        value("SELECT collation(c1) FROM vo"),
        "SYSTEM.BUILTIN.UTF8_LCASE"
    );
    go("CREATE VIEW vb DEFAULT COLLATION UTF8_BINARY AS SELECT 'x' AS c1 FROM vd");
    assert_eq!(
        value("SELECT collation(c1) FROM vb"),
        "SYSTEM.BUILTIN.UTF8_BINARY"
    );
    // A written cast to `STRING` takes the view's default, also inside nested targets.
    go(
        "CREATE VIEW vc DEFAULT COLLATION UTF8_LCASE AS SELECT CAST(1 AS STRING) AS c, \
        CAST(array('x') AS ARRAY<STRING>) AS a",
    );
    assert_eq!(
        value("SELECT collation(c) FROM vc"),
        "SYSTEM.BUILTIN.UTF8_LCASE"
    );
    assert_eq!(
        value("SELECT collation(a[0]) FROM vc"),
        "SYSTEM.BUILTIN.UTF8_LCASE"
    );
    // SHOW CREATE TABLE prints it before the schema binding line.
    let shown = value("SHOW CREATE TABLE vd");
    assert!(
        shown.contains("\nDEFAULT COLLATION UTF8_LCASE\n"),
        "{shown}"
    );
    // A temporary view takes its default the same way.
    go("CREATE TEMPORARY VIEW tv DEFAULT COLLATION UTF8_LCASE AS SELECT 'a' AS c1");
    assert_eq!(
        value("SELECT collation(c1) FROM tv"),
        "SYSTEM.BUILTIN.UTF8_LCASE"
    );
    assert_eq!(
        value("SELECT collation('a') FROM tv"),
        "SYSTEM.BUILTIN.UTF8_BINARY"
    );
}

/// Two views with the same text and different default collations, read in one query, keep their
/// own collations: equal texts are never one resolution across collation scopes.
#[test]
fn equal_view_texts_under_different_defaults_stay_apart() {
    let s = Session::new().unwrap();
    let go = |sql: &str| block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    go("CREATE VIEW eq_lcase DEFAULT COLLATION UTF8_LCASE AS SELECT collation('A') AS c");
    go("CREATE VIEW eq_unicode DEFAULT COLLATION UNICODE AS SELECT collation('A') AS c");
    let b = go("SELECT a.c, b.c FROM eq_lcase a CROSS JOIN eq_unicode b");
    let cell = |i: usize| {
        let c = &b[0].columns()[i];
        c.as_string_view_opt()
            .map(|v| v.value(0).to_owned())
            .or_else(|| c.as_string_opt::<i32>().map(|v| v.value(0).to_owned()))
            .unwrap()
    };
    assert_eq!(
        (cell(0), cell(1)),
        (
            "SYSTEM.BUILTIN.UTF8_LCASE".to_owned(),
            "SYSTEM.BUILTIN.UNICODE".to_owned()
        )
    );
}

fn class_of(s: &Session, sql: &str) -> ErrorClass {
    block_on(s.sql(sql)).unwrap_err().error_class()
}

/// Operands the strength pass does not read through (subqueries, variables, fields, elements)
/// count as implicit, never as absent; a collated scalar against a plain array is refused.
#[test]
fn unusual_operands_and_array_functions_do_not_compare_bytes() {
    for sql in [
        "SELECT (SELECT 'Ab' COLLATE utf8_lcase) RLIKE 'a'",
        "SELECT split_part(CAST(array('aAb') AS ARRAY<STRING COLLATE unicode_ci>)[0], 'a', 1)",
        "SELECT array_contains(array('a', 'b'), 'A' COLLATE utf8_lcase)",
        "SELECT array_position(array('a'), 'A' COLLATE unicode_ci)",
        "SELECT map_contains_key(map('a', 1), 'A' COLLATE utf8_lcase)",
    ] {
        assert_eq!(class(sql), ErrorClass::KrishivUnsupportedFeature, "{sql}");
    }
    // An element of a collated array is read by its collation (unit 5c).
    assert_eq!(
        one("SELECT replace(CAST(array('aAb') AS ARRAY<STRING COLLATE utf8_lcase>)[0], 'a', 'x')"),
        "xxb"
    );
    // A search over a subquery or a struct field of a collated type reads its key (unit 5a).
    for sql in [
        "SELECT CAST(contains((SELECT 'Ab' COLLATE utf8_lcase), 'a') AS STRING)",
        "SELECT CAST(contains(CAST(named_struct('f','Ab') AS STRUCT<f: STRING COLLATE utf8_lcase>).f, 'a') AS STRING)",
    ] {
        assert_eq!(one(sql), "true", "{sql}");
    }
    // Plain arrays with plain needles are untouched.
    assert_eq!(
        one("SELECT CAST(array_contains(array('a', 'b'), 'a') AS STRING)"),
        "true"
    );
}

/// The array functions over arrays of `UTF8_LCASE` strings compare keys and keep the original
/// elements (`collations-basic` 37-45).
#[test]
fn array_functions_over_collated_strings_compare_keys() {
    let l = |x: &str| format!("'{x}' COLLATE utf8_lcase");
    let arr = |xs: &[&str]| {
        format!(
            "array({})",
            xs.iter().map(|x| l(x)).collect::<Vec<_>>().join(", ")
        )
    };
    let text = |call: String| one(&format!("SELECT CAST({call} AS STRING)"));
    assert_eq!(
        text(format!("array_contains({}, {})", arr(&["aaa"]), l("AAA"))),
        "true"
    );
    assert_eq!(
        text(format!(
            "array_position({}, {})",
            arr(&["x", "bB"]),
            l("BB")
        )),
        "2"
    );
    assert_eq!(
        text(format!(
            "arrays_overlap({}, {})",
            arr(&["a"]),
            arr(&["B", "A"])
        )),
        "true"
    );
    assert_eq!(
        text(format!("array_distinct({})", arr(&["a", "A", "b"]))),
        "[a, b]"
    );
    assert_eq!(
        text(format!(
            "array_union({}, {})",
            arr(&["a", "B"]),
            arr(&["A", "c"])
        )),
        "[a, B, c]"
    );
    assert_eq!(
        text(format!(
            "array_intersect({}, {})",
            arr(&["a", "B", "b"]),
            arr(&["b"])
        )),
        "[B]"
    );
    assert_eq!(
        text(format!(
            "array_except({}, {})",
            arr(&["a", "B", "a"]),
            arr(&["b"])
        )),
        "[a]"
    );
    // `containsNull` of the result: a NULL in the second operand shows in a union, not an intersect.
    assert_eq!(
        text(format!(
            "array_union({}, array({}, NULL))",
            arr(&["a"]),
            l("A")
        )),
        "[a, null]"
    );
    assert_eq!(
        text(format!(
            "array_intersect({}, array({}, NULL))",
            arr(&["a"]),
            l("A")
        )),
        "[a]"
    );
    // A NULL array gives NULL; NULL elements are equal to each other.
    let null = "CAST(NULL AS ARRAY<STRING COLLATE utf8_lcase>)";
    assert_eq!(
        text(format!("array_union({null}, {})", arr(&["a"]))),
        "NULL"
    );
    assert_eq!(
        text(format!("array_distinct(array({}, NULL, NULL))", l("a"))),
        "[a, null]"
    );
}

/// `str_to_map` over explicit `UTF8_BINARY` operands keeps the display marker in the map's type
/// (`collations-basic` 61).
#[test]
fn str_to_map_keeps_the_binary_marker() {
    assert_eq!(
        one(
            "SELECT typeof(str_to_map('a:1,b:2' COLLATE utf8_binary, ',' COLLATE utf8_binary, ':' COLLATE utf8_binary))"
        ),
        "map<string collate UTF8_BINARY,string collate UTF8_BINARY>"
    );
    assert_eq!(
        one(
            "SELECT CAST(str_to_map('a:1,b:2' COLLATE utf8_binary, ',' COLLATE utf8_binary, ':' COLLATE utf8_binary) AS STRING)"
        ),
        "{a -> 1, b -> 2}"
    );
}

/// A value window function over a collated column is refused with the engine's class (the
/// re-tag cast would otherwise hide the window from the binder).
#[test]
fn value_window_functions_over_collated_columns_are_refused() {
    let s = Session::new().unwrap();
    for sql in [
        "create table w1(a string collate utf8_lcase, c int) using parquet",
        "insert into w1 values('x', 1), ('y', 2)",
    ] {
        block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    }
    assert_eq!(
        class_of(&s, "select lag(a) over (order by c) from w1"),
        ErrorClass::KrishivUnsupportedFeature
    );
    // A window over a plain column is as before.
    assert!(block_on(s.sql("select lag(c) over (order by c) from w1")).is_ok());
}

/// A collated map key is refused in `ALTER TABLE ... ADD COLUMNS` as in `CREATE TABLE`.
#[test]
fn alter_table_refuses_collated_map_keys() {
    let s = Session::new().unwrap();
    block_on(
        block_on(s.sql("create table am(a int) using parquet"))
            .unwrap()
            .collect(),
    )
    .unwrap();
    assert_eq!(
        class_of(
            &s,
            "ALTER TABLE am ADD COLUMNS (m MAP<STRING COLLATE UTF8_LCASE, INT>)"
        ),
        ErrorClass::UnsupportedFeatureCollationsInMapKeys
    );
}

/// Codex review of #493: a lookup in a map with collated keys compares bytes, a function that
/// reads a collation does not pass it on, and the builder checks the switches like `SET`.
#[test]
fn map_key_lookups_boundaries_and_builder_switches() {
    let nested = "STRUCT<k: STRING COLLATE UTF8_LCASE>";
    let sql = format!(
        "SELECT CAST(map(named_struct('k', 'a'), 1) AS MAP<{nested}, INT>)\
         [CAST(named_struct('k', 'A') AS {nested})]"
    );
    assert_eq!(class(&sql), ErrorClass::KrishivUnsupportedFeature);
    assert_eq!(
        class("SELECT map('a', 1)['A' COLLATE utf8_lcase]"),
        ErrorClass::KrishivUnsupportedFeature
    );
    // `collation()` returns a plain string: it brings no explicit collation of its own.
    assert_eq!(
        one("SELECT typeof(concat(collation('a' COLLATE UTF8_LCASE), 'b' COLLATE UNICODE_CI))"),
        "string collate UNICODE_CI"
    );
    let built = Session::builder()
        .config("spark.sql.legacy.collationAwareHashFunctions", "true")
        .build();
    assert_eq!(
        built.err().map(|e| e.error_class()),
        Some(ErrorClass::KrishivUnsupportedFeature)
    );
}

/// Codex review of #493 (second round): binary-result functions keep a plain `STRING`, a written
/// cast to `STRING` ends the inherited collation, and `equal_null` is guarded like `<=>`.
#[test]
fn result_boundaries_and_equal_null() {
    assert_eq!(
        one("SELECT typeof(soundex('Robert' COLLATE UTF8_LCASE))"),
        "string"
    );
    assert_eq!(
        one("SELECT typeof(format_number(123, '###' COLLATE UTF8_LCASE))"),
        "string"
    );
    // Codex review of #493 (third round): a binary-result call nested in another string call does
    // not pass its argument's collation on, so it cannot conflict with another explicit one.
    assert_eq!(
        one(
            "SELECT collation(concat(soundex('Robert' COLLATE UTF8_LCASE), 'b' COLLATE UNICODE_CI))"
        ),
        "SYSTEM.BUILTIN.UNICODE_CI"
    );
    // A cast back to plain STRING: the other operand decides, with no false mismatch.
    assert_eq!(
        one(
            "SELECT typeof(concat(CAST('a' COLLATE UTF8_LCASE AS STRING), 'b' COLLATE UNICODE_CI))"
        ),
        "string collate UNICODE_CI"
    );
    assert_eq!(
        format!(
            "{:?}",
            run("SELECT equal_null('a' COLLATE UTF8_LCASE, 'A' COLLATE UTF8_LCASE)").unwrap()
        ),
        "[\"BooleanArray\\n[\\n  true,\\n]\"]"
    );
}

/// `nvl2`'s first argument only selects: it does not decide the result's collation (Codex review).
#[test]
fn nvl2_selector_does_not_unify() {
    assert_eq!(
        one("SELECT typeof(nvl2('x' COLLATE UTF8_LCASE, 'a', 'b'))"),
        "string"
    );
    assert_eq!(
        one("SELECT typeof(nvl2('x', 'a' COLLATE UNICODE_CI, 'b' COLLATE UNICODE_CI))"),
        "string collate UNICODE_CI"
    );
    // The selector's collation does not leak into an enclosing call either.
    assert_eq!(
        one(
            "SELECT typeof(concat(nvl2('x' COLLATE UTF8_LCASE, 'a', 'b'), 'c' COLLATE UNICODE_CI))"
        ),
        "string collate UNICODE_CI"
    );
}

/// Unit 3a: comparisons of `UTF8_LCASE` / `_RTRIM` strings compare collation keys, with the
/// answers of the Spark 4.2 runs in design `P2-collations.md` section 2.4.
#[test]
fn lcase_and_rtrim_comparisons_compare_keys() {
    let t = |sql: &str| one(&format!("SELECT CAST(({sql}) AS STRING)"));
    for (sql, want) in [
        ("'a' COLLATE utf8_lcase = 'A'", "true"),
        ("'A' = 'a' COLLATE utf8_lcase", "true"),
        ("'a' COLLATE utf8_lcase = 'b'", "false"),
        ("'a' COLLATE utf8_lcase < 'B'", "true"),
        ("'b' COLLATE utf8_lcase < 'A'", "false"),
        ("'B' COLLATE utf8_lcase >= 'a'", "true"),
        ("'a' COLLATE utf8_lcase <=> 'A'", "true"),
        ("CAST(NULL AS STRING) COLLATE utf8_lcase <=> 'A'", "false"),
        // The special cases of `lowerCaseCodePoints`.
        ("'\u{3c2}' COLLATE utf8_lcase = '\u{3c3}'", "true"),
        ("'\u{130}' COLLATE utf8_lcase = 'i\u{307}'", "true"),
        ("'\u{df}' COLLATE utf8_lcase = 'ss'", "false"),
        // RTRIM drops trailing spaces only.
        ("'a ' COLLATE utf8_binary_rtrim = 'a'", "true"),
        ("' a' COLLATE utf8_binary_rtrim = 'a'", "false"),
        ("'A ' COLLATE utf8_lcase_rtrim = 'a'", "true"),
        ("'a' COLLATE utf8_lcase IN ('B', 'A')", "true"),
        ("'a' COLLATE utf8_lcase IN ('B', 'C')", "false"),
        ("'b' COLLATE utf8_lcase BETWEEN 'A' AND 'C'", "true"),
        ("'d' COLLATE utf8_lcase BETWEEN 'A' AND 'C'", "false"),
        ("'b' COLLATE utf8_lcase NOT BETWEEN 'A' AND 'C'", "false"),
        ("'d' COLLATE utf8_lcase NOT BETWEEN 'A' AND 'C'", "true"),
        ("'a' COLLATE utf8_lcase NOT IN ('B', 'A')", "false"),
        ("'a' COLLATE utf8_lcase NOT IN ('B', 'C')", "true"),
        (
            "CAST(NULL AS STRING) COLLATE utf8_lcase <=> CAST(NULL AS STRING)",
            "true",
        ),
        ("CAST(NULL AS STRING) COLLATE utf8_lcase = 'A'", "NULL"),
        (
            "CASE WHEN 'a' COLLATE utf8_lcase = 'A' THEN 'y' ELSE 'n' END",
            "y",
        ),
        // Only trailing spaces are dropped, tabs and the no-break space are not.
        ("'a\t' COLLATE utf8_binary_rtrim = 'a'", "false"),
        ("'a\u{a0}' COLLATE utf8_binary_rtrim = 'a'", "false"),
    ] {
        assert_eq!(t(sql), want, "{sql}");
    }
    // The column name shows the implicit cast of the literal to the collation (Spark 4.2 goldens).
    let s = Session::new().unwrap();
    let df = block_on(s.sql("SELECT 'a' COLLATE utf8_lcase = 'A'")).unwrap();
    assert_eq!(
        block_on(df.schema()).unwrap().field(0).name(),
        "(collate(a, utf8_lcase) = 'A' collate UTF8_LCASE)"
    );
}

/// The first column of every row of `sql` against `s`, as text (an `INT` as its digits).
fn column(s: &Session, sql: &str) -> Vec<String> {
    let batches = block_on(
        block_on(s.sql(sql))
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .collect(),
    )
    .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut out = Vec::new();
    for b in &batches {
        let c = &b.columns()[0];
        for i in 0..c.len() {
            out.push(if c.is_null(i) {
                "NULL".to_owned()
            } else if let Some(v) = c.as_string_view_opt() {
                v.value(i).to_owned()
            } else if let Some(v) = c.as_string_opt::<i32>() {
                v.value(i).to_owned()
            } else if let Some(v) = c.as_primitive_opt::<arrow_array::types::Int64Type>() {
                v.value(i).to_string()
            } else if let Some(v) = c.as_primitive_opt::<arrow_array::types::Int32Type>() {
                v.value(i).to_string()
            } else {
                format!("{c:?}")
            });
        }
    }
    out
}

/// #620: the clause forms of a collated comparison unit 3a did not cover — `NOT BETWEEN` (which
/// lowers to `not(between)`), a collated comparison in `HAVING` and in a correlated subquery, and
/// `x IN (SELECT ...)` over a collated column. The rows are Spark 4.2's: `UTF8_LCASE` compares
/// every bound, equality and membership case-insensitively (Spark SQL guide, "Collation
/// Support"), so `aaa` sits between `AAA` and `bbb`, and the subquery's `BBB` is the column's
/// `bbb`.
#[test]
fn collated_comparisons_under_not_between_having_and_subqueries() {
    let s = Session::new().unwrap();
    for sql in [
        // A view of the five rows: `aaa`/`AAA`, `bbb`/`BBB` and `zzz`, the first column
        // `UTF8_LCASE`, the second an ordinary string.
        "create temporary view t620 as select * from (values \
             (cast('aaa' as string collate utf8_lcase), 'aaa', 1), \
             (cast('AAA' as string collate utf8_lcase), 'AAA', 2), \
             (cast('bbb' as string collate utf8_lcase), 'bbb', 3), \
             (cast('BBB' as string collate utf8_lcase), 'BBB', 4), \
             (cast('zzz' as string collate utf8_lcase), 'zzz', 5)) v(a, p, n)",
        "create temporary view u620 as select * from (values \
             (cast('aaa' as string collate utf8_lcase), 1), \
             (cast('AAA' as string collate utf8_lcase), 2), \
             (cast('bbb' as string collate utf8_lcase), 3), \
             (cast('BBB' as string collate utf8_lcase), 4), \
             (cast('zzz' as string collate utf8_lcase), 5)) v(a, n)",
    ] {
        block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    }
    // `x NOT BETWEEN a AND b` is `not(x BETWEEN a AND b)`: the keys decide both halves, so the
    // fold reads the bounds case-insensitively.
    assert_eq!(
        column(
            &s,
            "select n from t620 where a not between 'AAA' and 'bbb' order by n"
        ),
        ["5"]
    );
    assert_eq!(
        column(
            &s,
            "select n from t620 where a not between 'aaa' and 'BBB' order by n"
        ),
        ["5"]
    );
    // Every row lies between 'aaa' and 'zzz', so nothing is left.
    assert_eq!(
        column(
            &s,
            "select n from t620 where a not between 'AAA' and 'zzz' order by n"
        ),
        Vec::<String>::new()
    );
    assert_eq!(
        one("SELECT CAST('d' COLLATE utf8_lcase NOT BETWEEN 'A' AND 'C' AS STRING)"),
        "true"
    );
    assert_eq!(
        one("SELECT CAST('B' COLLATE utf8_lcase NOT BETWEEN 'A' AND 'C' AS STRING)"),
        "false"
    );
    // A collated comparison in `HAVING`. The grouping key stays a plain column — a collated one
    // as a grouping key is still the guard of unit 3b — while the comparison folds the case of
    // the grouped value against the literal's explicit collation.
    assert_eq!(
        column(
            &s,
            "select p from t620 group by p having p = 'AAA' collate utf8_lcase order by p"
        ),
        ["AAA", "aaa"]
    );
    // A correlated subquery compares the outer row's collated column on the keys as well: each
    // of 'aaa'/'AAA' and 'bbb'/'BBB' finds its lower-numbered twin, 'zzz' finds none.
    assert_eq!(
        column(
            &s,
            "select n from t620 where exists (select 1 from u620 \
             where u620.a = t620.a and u620.n < t620.n) order by n"
        ),
        ["2", "4"]
    );
    // `x IN (SELECT ...)` over the collated column compares on the keys too: the subquery's
    // `BBB` and `zzz` match the column's `bbb`, `BBB` and `zzz`.
    assert_eq!(
        column(
            &s,
            "select n from t620 where a in (select a from u620 where n > 3) order by n"
        ),
        ["3", "4", "5"]
    );
}

/// #620: comparisons inside `CASE` and `DECODE` — a `CASE WHEN` condition and `DECODE`'s
/// null-safe equality are comparisons like any other, so `UTF8_LCASE` folds their operands.
#[test]
fn collated_comparisons_inside_case_and_decode() {
    let s = Session::new().unwrap();
    let setup = "create temporary view t621 as select * from (values \
             (cast('aaa' as string collate utf8_lcase), 1), \
             (cast('AAA' as string collate utf8_lcase), 2), \
             (cast('bbb' as string collate utf8_lcase), 3), \
             (cast('BBB' as string collate utf8_lcase), 4), \
             (cast('zzz' as string collate utf8_lcase), 5)) v(a, n)";
    block_on(block_on(s.sql(setup)).unwrap().collect()).unwrap();
    assert_eq!(
        column(
            &s,
            "select case when a = 'AAA' then 'hit' else 'miss' end from t621 order by n"
        ),
        ["hit", "hit", "miss", "miss", "miss"]
    );
    assert_eq!(
        column(
            &s,
            "select case when a between 'AAA' and 'BBB' then 'in' else 'out' end \
             from t621 order by n"
        ),
        ["in", "in", "in", "in", "out"]
    );
    // `DECODE` compares with `<=>`, on the same keys (Spark 4.3.0).
    assert_eq!(
        column(
            &s,
            "select decode(a, 'AAA', 'hit', 'miss') from t621 order by n"
        ),
        ["hit", "hit", "miss", "miss", "miss"]
    );
}

/// Filters, joins and projections over collated columns use the keys; ICU collations, which have
/// no key yet, stay refused.
#[test]
fn tables_filter_and_join_on_collation_keys() {
    let s = Session::new().unwrap();
    for sql in [
        "create table c1(a string collate utf8_lcase, n int) using parquet",
        "insert into c1 values('aaa', 1), ('AAA', 2), ('bbb', 3), ('BBB', 4)",
        "create table c2(a string collate utf8_lcase) using parquet",
        "insert into c2 values('aaa'), ('ccc')",
    ] {
        block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    }
    let count = |sql: &str| value_of(&s, &format!("select cast(count(*) as string) from {sql}"));
    assert_eq!(count("c1 where a = 'aaa' collate utf8_lcase"), "2");
    assert_eq!(count("c1 where a = 'AAA'"), "2");
    assert_eq!(count("c1 where a < 'bbb'"), "2");
    assert_eq!(count("c1 join c2 on c1.a = c2.a"), "2");
    assert_eq!(count("c1 where a in ('BBB', 'zzz')"), "2");
    // An explicit `UTF8_BINARY` beats the column's implicit `UTF8_LCASE`: bytes.
    assert_eq!(count("c1 where a = 'AAA' collate utf8_binary"), "1");
    // `BETWEEN` coerces each half on its own (`collation_keys.rs` runs the mixed form).
    assert_eq!(count("c1 where a between 'AAA' and 'bbb'"), "4");
    // Two different explicit collations never compare.
    assert_eq!(
        class_of(
            &s,
            "select 1 where 'a' collate utf8_lcase = 'a' collate utf8_binary"
        ),
        ErrorClass::CollationMismatchExplicit
    );
    // Opus review of #530: against a timestamp or a number the string is cast to the other type,
    // so it is the text that is cast, never the lowered key (Spark 4.3.0).
    for sql in [
        "select cast(count(*) as string) from (select timestamp '2020-01-01 10:00:00' as ts) where ts = '2020-01-01T10:00:00' collate utf8_lcase",
        "select cast(count(*) as string) from c1 where n = '1' collate utf8_lcase",
    ] {
        assert_eq!(column(&s, sql), ["1"], "{sql}");
    }
    // ICU has no key without `collations-icu`; with it the comparison runs.
    let icu = "select count(*) from c1 where a = 'aaa' collate unicode_ci";
    if cfg!(feature = "collations-icu") {
        assert!(block_on(s.sql(icu)).is_ok());
    } else {
        assert_eq!(class_of(&s, icu), ErrorClass::KrishivUnsupportedFeature);
    }
}

/// The first value of the first column of `sql`, as text.
fn value_of(s: &Session, sql: &str) -> String {
    let b = block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    let c = &b[0].columns()[0];
    c.as_string_opt::<i32>().map_or_else(
        || c.as_string_view().value(0).to_owned(),
        |v| v.value(0).to_owned(),
    )
}

/// A written `UTF8_BINARY` keeps its name in the schema (ADR 0043, update 2026-11-07) and is a
/// plain string everywhere else: functions, comparisons, grouping and joins work as on `STRING`.
#[test]
fn an_explicit_utf8_binary_is_a_display_only_marker() {
    let s = Session::new().unwrap();
    for sql in [
        "create table m(c string collate utf8_binary, p string) using parquet",
        "insert into m values ('aB', 'aB'), ('ab', 'x'), ('aB', 'y')",
    ] {
        block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    }
    let col = |sql: &str| -> Vec<String> {
        let b = block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
        let mut out = Vec::new();
        for batch in &b {
            let c = &batch.columns()[0];
            for i in 0..c.len() {
                out.push(if let Some(v) = c.as_string_view_opt() {
                    v.value(i).to_owned()
                } else if let Some(v) = c.as_string_opt::<i32>() {
                    v.value(i).to_owned()
                } else if let Some(v) = c.as_primitive_opt::<arrow_array::types::Int64Type>() {
                    v.value(i).to_string()
                } else {
                    format!("{c:?}")
                });
            }
        }
        out
    };
    // The schema line: the marker follows the first operand of the winning strength.
    let ty = |sql: &str| col(sql).remove(0);
    assert_eq!(
        ty("select typeof(upper(c)) from m limit 1"),
        "string collate UTF8_BINARY"
    );
    assert_eq!(ty("select typeof(upper(p)) from m limit 1"), "string");
    // With one collation among the operands nothing is cast and the head operand decides.
    assert_eq!(ty("select typeof(concat(p, c)) from m limit 1"), "string");
    assert_eq!(
        ty("select typeof(concat(c, p)) from m limit 1"),
        "string collate UTF8_BINARY"
    );
    assert_eq!(ty("select typeof(concat('a', c)) from m limit 1"), "string");
    // An operand already `UTF8_BINARY` is not cast: the head operand's own type stays.
    assert_eq!(
        ty("select typeof(concat(p, c, 'y' collate utf8_binary)) from m limit 1"),
        "string"
    );
    // Mixed collations cast to the winner, which is the written type.
    assert_eq!(
        ty("select typeof(concat(c, 'x' collate utf8_lcase)) from m limit 1"),
        "string collate UTF8_LCASE"
    );
    // Behaviour is a plain string's.
    assert_eq!(col("select upper(c) from m order by 1")[0], "AB");
    assert_eq!(col("select count(*) from m where c = 'aB'"), ["2"]);
    assert_eq!(col("select count(*) from m where c = p"), ["1"]);
    assert_eq!(col("select count(distinct c) from m"), ["2"]);
    assert_eq!(col("select c from m group by c order by c"), ["aB", "ab"]);
    assert_eq!(col("select count(*) from m a join m b on a.c = b.c"), ["5"]);
}

/// Type unification treats the marker as the plain string it equals (`UNION`, `IN (subquery)`,
/// array functions, casts to the marker type, a `from_json` map key).
#[test]
fn the_marker_unifies_with_string() {
    let s = Session::new().unwrap();
    for sql in [
        "create table u(c string collate utf8_binary, p string, a array<string collate utf8_binary>) using parquet",
        "insert into u values ('x', 'x', array('x', 'y'))",
    ] {
        block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    }
    let n = |sql: &str| -> usize {
        block_on(block_on(s.sql(sql)).unwrap().collect())
            .unwrap()
            .iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum()
    };
    assert_eq!(n("select c from u union select p from u"), 1);
    assert_eq!(n("select p from u where p in (select c from u)"), 1);
    assert_eq!(n("select c from u where c in (select p from u)"), 1);
    assert_eq!(n("select array_contains(a, 'x') from u"), 1);
    assert_eq!(n("select coalesce(a, array(1)) from u where false"), 0);
    assert_eq!(n("select c from u where false union all select 1"), 1);
    assert_eq!(n("select 1 in (select c from u where false) from u"), 1);
    assert_eq!(
        n("select cast(date'2024-01-01' as string collate utf8_binary)"),
        1
    );
    assert_eq!(
        n("select from_json('{\"a\":1}', 'map<string collate utf8_binary,int>')"),
        1
    );
}

/// `contains`, `startswith` and `endswith` under `UTF8_LCASE` compare the lower-cased text
/// (Spark's `lowercaseContains` and friends); other collations keep the guard (unit 5a).
#[test]
fn searches_under_utf8_lcase_ignore_case() {
    assert_eq!(
        one("SELECT CAST(contains('Hello World' COLLATE UTF8_LCASE, 'WORLD') AS STRING)"),
        "true"
    );
    assert_eq!(
        one("SELECT CAST(startswith('Hello' COLLATE UTF8_LCASE, 'HE') AS STRING)"),
        "true"
    );
    assert_eq!(
        one("SELECT CAST(endswith('Hello' COLLATE UTF8_LCASE, 'LLO') AS STRING)"),
        "true"
    );
    assert_eq!(
        one("SELECT CAST(contains('Hello' COLLATE UTF8_LCASE, 'xyz') AS STRING)"),
        "false"
    );
    // The binary collation stays case-sensitive.
    assert_eq!(
        one("SELECT CAST(contains('Hello', 'HELLO') AS STRING)"),
        "false"
    );
    // NULL stays NULL.
    assert_eq!(
        one("SELECT CAST(contains(CAST(NULL AS STRING) COLLATE UTF8_LCASE, 'a') AS STRING)"),
        "NULL"
    );
    // The rtrim and ICU variants are still refused until their units land.
    for sql in [
        "SELECT contains('a ' COLLATE UTF8_LCASE_RTRIM, 'A')",
        "SELECT startswith('a' COLLATE UNICODE_CI, 'A')",
    ] {
        assert_eq!(class(sql), ErrorClass::KrishivUnsupportedFeature, "{sql}");
    }
}

/// A string literal under the implicit collation cast is quoted in the column name, as Spark's
/// `Literal.sql` prints it.
#[test]
fn the_implicit_collation_cast_quotes_a_literal_in_the_name() {
    let s = Session::new().unwrap();
    let df = block_on(s.sql("SELECT contains('Ab' COLLATE UTF8_LCASE, 'a')")).unwrap();
    let names: Vec<String> = block_on(df.schema())
        .unwrap()
        .fields()
        .iter()
        .map(|f| f.name().to_owned())
        .collect();
    assert_eq!(
        names,
        ["contains(collate(Ab, UTF8_LCASE), 'a' collate UTF8_LCASE)"]
    );
}

/// `instr` over a collated column names its literal with the implicit cast too (SQL-41, row D9).
#[test]
fn instr_over_a_collated_column_quotes_the_literal_with_its_collation() {
    let s = Session::new().unwrap();
    let df = block_on(
        s.sql("SELECT instr(name COLLATE utf8_lcase, 'PL') FROM VALUES ('xpl') AS t(name)"),
    )
    .unwrap();
    let name = block_on(df.schema()).unwrap().field(0).name().clone();
    assert_eq!(
        name,
        "instr(collate(name, utf8_lcase), 'PL' collate UTF8_LCASE)"
    );
}

/// The literal of `contains` (pattern ending in `i`, so the lower-cased key cannot answer it) and
/// of `locate` / `position` (literal first) is named with its collation too (review of SQL-41).
#[test]
fn search_and_locate_name_their_literal_with_its_collation() {
    let s = Session::new().unwrap();
    for (sql, want) in [
        (
            "contains(name COLLATE utf8_lcase, 'pi')",
            "contains(collate(name, utf8_lcase), 'pi' collate UTF8_LCASE)",
        ),
        (
            "locate('PL', name COLLATE utf8_lcase)",
            "locate('PL' collate UTF8_LCASE, collate(name, utf8_lcase), 1)",
        ),
    ] {
        let df = block_on(s.sql(&format!("SELECT {sql} FROM VALUES ('xpl') AS t(name)"))).unwrap();
        let name = block_on(df.schema()).unwrap().field(0).name().clone();
        assert_eq!(name, want, "{sql}");
    }
}

/// `x IN (subquery)` compares in the collated side's collation; values are those of a real
/// Spark 4.2.0 run (`ops/scripts/spark-local.sh`, 2026-11-07).
#[test]
fn in_subquery_compares_through_the_collation_keys() {
    for (sql, want) in [
        ("('a' COLLATE utf8_lcase) IN (SELECT 'A')", "true"),
        ("('b' COLLATE utf8_lcase) IN (SELECT 'A')", "false"),
        ("'a' IN (SELECT 'A' COLLATE utf8_lcase)", "true"),
        ("'a ' COLLATE utf8_binary_rtrim IN (SELECT 'a')", "true"),
        ("'b' IN (SELECT 'A' COLLATE utf8_lcase)", "false"),
        ("('a' COLLATE utf8_binary) IN (SELECT 'a')", "true"),
        ("('a' COLLATE utf8_binary) IN (SELECT 'A')", "false"),
    ] {
        assert_eq!(
            one(&format!("SELECT CAST(({sql}) AS STRING)")),
            want,
            "{sql}"
        );
    }
}

/// `instr` / `locate` over `UTF8_LCASE` strings: values of a Spark 4.2.0 local run (2026-11-08).
#[test]
fn positions_over_lcase_strings_match_spark() {
    let l = "COLLATE utf8_lcase";
    for (sql, want) in [
        (format!("instr('xAbAy' {l}, 'ab')"), "2"),
        (format!("locate('ab', 'xAbAy' {l})"), "2"),
        (format!("locate('a', 'xAbAy' {l}, 3)"), "4"),
        (format!("instr('a\u{130}' {l}, 'i')"), "0"),
        (format!("instr('a\u{130}' {l}, 'i\u{307}')"), "2"),
        (format!("instr('a\u{130}b' {l}, 'b')"), "3"),
        (format!("instr('x\u{3c2}' {l}, '\u{3c3}')"), "2"),
        (format!("locate('', 'xAbAy' {l}, 3)"), "1"),
        (format!("find_in_set('B' {l}, 'a,b,c')"), "2"),
        (format!("find_in_set('b', 'A,B,C' {l})"), "2"),
        (format!("find_in_set('a,b' {l}, 'a,b')"), "0"),
        (
            format!("find_in_set('\u{3a3}' {l}, '\u{3c2},\u{3c3}')"),
            "1",
        ),
    ] {
        assert_eq!(one(&format!("SELECT CAST({sql} AS STRING)")), want, "{sql}");
    }
}

/// A column (or `İ`-splitting) pattern over `UTF8_LCASE`: values of a Spark 4.2.0 local run.
#[test]
fn searches_with_column_patterns_over_lcase_match_spark() {
    let l = "COLLATE utf8_lcase";
    for (sql, want) in [
        (format!("contains(t {l}, p)"), "true"),
        (format!("startswith(t {l}, p)"), "false"),
        (format!("endswith(t {l}, p)"), "true"),
    ] {
        let q = format!("SELECT CAST({sql} AS STRING) FROM (SELECT 'AbC' AS t, 'bC' AS p)");
        assert_eq!(one(&q), want, "{sql}");
    }
}

/// The `İ` rows of the kernel test, through SQL: `İ` lower-cases to `i` + U+0307, so a match may
/// not end inside the pair (values of a Spark 4.2.0 local run).
#[test]
fn searches_over_lcase_split_the_dotted_capital_i_like_spark() {
    let l = "COLLATE utf8_lcase";
    for (pat, want) in [
        ("a", ["true", "true", "false"]),
        ("ai", ["false", "false", "false"]),
        ("ai\u{307}", ["true", "true", "true"]),
    ] {
        for (f, w) in ["contains", "startswith", "endswith"].iter().zip(want) {
            let q = format!(
                "SELECT CAST({f}(t {l}, p) AS STRING) FROM (SELECT 'a\u{130}' AS t, '{pat}' AS p)"
            );
            assert_eq!(one(&q), w, "{f} {pat:?}");
        }
    }
}

#[test]
fn equal_null_compares_lcase_keys() {
    for (call, want) in [
        ("equal_null('A' COLLATE utf8_lcase, 'a')", "true"),
        ("equal_null('A' COLLATE utf8_lcase, 'b')", "false"),
        ("equal_null('A' COLLATE utf8_lcase, NULL)", "false"),
    ] {
        assert_eq!(
            one(&format!("SELECT CAST({call} AS STRING)")),
            want,
            "{call}"
        );
    }
}

/// `trim`, `replace`, `translate`, `split_part` and `substring_index` over `UTF8_LCASE` and the
/// `_RTRIM` collations (unit 5c); values of a Spark 4.2.0 local run (2026-11-10).
#[test]
fn trim_replace_translate_split_substring_index_over_lcase_and_rtrim() {
    for (sql, want) in [
        ("TRIM('b' FROM 'ABab' COLLATE utf8_lcase)", "ABa"),
        (
            "BTRIM('\u{130}o' COLLATE utf8_lcase, 'i\u{307}o')",
            "\u{130}",
        ),
        ("BTRIM('i\u{307}o' COLLATE utf8_lcase, '\u{130}o')", ""),
        ("LTRIM('a', 'AAb' COLLATE utf8_lcase)", "b"),
        ("RTRIM('B', 'aAbB' COLLATE utf8_lcase)", "aA"),
        ("BTRIM('ab  ' COLLATE utf8_binary_rtrim, 'b')", "a  "),
        ("BTRIM('ab  ' COLLATE utf8_binary_rtrim, 'b ')", "a"),
        ("RTRIM('ab ', 'xab  ' COLLATE utf8_lcase_rtrim)", "x"),
        ("RTRIM('  ab  ' COLLATE utf8_binary_rtrim)", "  ab"),
        ("REPLACE('aAa' COLLATE utf8_lcase, 'A', 'x')", "xxx"),
        (
            "REPLACE('\u{130}o' COLLATE utf8_lcase, 'i', 'x')",
            "\u{130}o",
        ),
        ("REPLACE('A  ' COLLATE utf8_lcase_rtrim, 'a ', 'x')", "x "),
        ("REPLACE('a  ' COLLATE utf8_binary_rtrim, 'a ', 'x')", "x "),
        ("TRANSLATE('aAbB' COLLATE utf8_lcase, 'Aab', 'xy')", "xx"),
        (
            "TRANSLATE('i\u{307}i' COLLATE utf8_lcase, '\u{130}', '1')",
            "1i",
        ),
        (
            "TRANSLATE('A b ' COLLATE utf8_lcase_rtrim, ' ', '1')",
            "A1b1",
        ),
        ("SPLIT_PART('aAbAAc' COLLATE utf8_lcase, 'a', 3)", "b"),
        ("SPLIT_PART('aAbAAc' COLLATE utf8_lcase, 'a', -1)", "c"),
        (
            "SPLIT_PART('a  b' COLLATE utf8_binary_rtrim, 'a ', 2)",
            "  b",
        ),
        ("SPLIT_PART('Ab  ' COLLATE utf8_lcase_rtrim, 'B ', 1)", "A"),
        (
            "SUBSTRING_INDEX('aAbAAc' COLLATE utf8_lcase, 'a', 3)",
            "aAb",
        ),
        (
            "SUBSTRING_INDEX('aAbAAc' COLLATE utf8_lcase, 'a', -2)",
            "Ac",
        ),
        (
            "SUBSTRING_INDEX('a  b' COLLATE utf8_binary_rtrim, ' ', 1)",
            "",
        ),
        (
            "SUBSTRING_INDEX('Ab  ' COLLATE utf8_lcase_rtrim, 'B ', 1)",
            "A",
        ),
    ] {
        assert_eq!(one(&format!("SELECT {sql}")), want, "{sql}");
    }
    // The result keeps the collation.
    assert_eq!(
        one("SELECT typeof(replace('aAa' COLLATE utf8_lcase, 'A', 'x'))"),
        "string collate UTF8_LCASE"
    );
    assert_eq!(
        one("SELECT typeof(btrim('a ' COLLATE utf8_binary_rtrim, 'a'))"),
        "string collate UTF8_BINARY_RTRIM"
    );
    // NULL stays NULL.
    assert_eq!(
        one("SELECT CAST(btrim(CAST(NULL AS STRING) COLLATE utf8_lcase, 'a') AS STRING)"),
        "NULL"
    );
}

/// `nullif`, `least` and `greatest` over strings of one `UTF8_LCASE` or `_RTRIM` type compare by
/// the collation: the earlier operand wins a tie and NULLs are skipped (Spark 4.2.0 values).
#[test]
fn nullif_least_and_greatest_pick_by_the_collation() {
    let l = "collate utf8_lcase";
    for (sql, want) in [
        (format!("select nullif('aaa' {l}, 'AAA' {l})"), "NULL"),
        (format!("select nullif('aaa' {l}, 'bbb' {l})"), "aaa"),
        (
            format!("select nullif('aaa' {l}, cast(null as string {l}))"),
            "aaa",
        ),
        (
            format!("select nullif(cast(null as string {l}), 'aaa' {l})"),
            "NULL",
        ),
        (format!("select least('b' {l}, 'B' {l})"), "b"),
        (format!("select least('B' {l}, 'b' {l})"), "B"),
        (format!("select greatest('a' {l}, 'A' {l})"), "a"),
        (format!("select greatest('A' {l}, 'a' {l})"), "A"),
        (format!("select least('aaa' {l}, 'AAA' {l}, 'a' {l})"), "a"),
        (
            format!("select greatest('aaa' {l}, 'AAA' {l}, 'B' {l})"),
            "B",
        ),
        (
            format!("select least(cast(null as string {l}), 'b' {l}, 'A' {l})"),
            "A",
        ),
        (
            format!("select greatest(cast(null as string {l}), cast(null as string {l}))"),
            "NULL",
        ),
        (
            format!("select typeof(least('a' {l}, 'b' {l}))"),
            "string collate UTF8_LCASE",
        ),
        (
            "select nullif('a ' collate utf8_binary_rtrim, 'a' collate utf8_binary_rtrim)".into(),
            "NULL",
        ),
        (
            "select least('b ' collate utf8_binary_rtrim, 'b' collate utf8_binary_rtrim)".into(),
            "b ",
        ),
        (
            "select greatest('b ' collate utf8_binary_rtrim, 'B' collate utf8_binary_rtrim)".into(),
            "b ",
        ),
    ] {
        assert_eq!(one(&sql), want, "{sql}");
    }
    // Any number of operands pick by key (`__collation_least`).
    assert_eq!(
        one(&format!(
            "select least('b' {l}, 'a' {l}, 'C' {l}, 'd' {l}, 'E' {l})"
        )),
        "a"
    );
    // The call keeps its own name and result type.
    let s = Session::new().unwrap();
    let df = block_on(s.sql(&format!("select nullif('aaa' {l}, 'AAA' {l})"))).unwrap();
    let name = block_on(df.schema()).unwrap().field(0).name().clone();
    assert_eq!(
        name,
        "nullif(collate(aaa, utf8_lcase), collate(AAA, utf8_lcase))"
    );
}

#[test]
fn listagg_distinct_casts_follow_spark() {
    // A cast the user wrote over a cast is not the implicit one: Spark names the value, not the
    // cast type (MISMATCH_WITH_DISTINCT_INPUT),.
    let e = run(
        "SELECT listagg(DISTINCT CAST(CAST(col AS STRING COLLATE UTF8_LCASE) AS STRING)) \
         WITHIN GROUP (ORDER BY col) FROM VALUES ('ABC'), ('abc') AS t(col)",
    )
    .unwrap_err();
    assert!(
        e.to_string().contains("MISMATCH_WITH_DISTINCT_INPUT")
            && !e.to_string().contains("UNSAFE_CAST"),
        "{e}"
    );
    let e = run(
        "SELECT listagg(DISTINCT CAST(col AS STRING COLLATE UTF8_LCASE)) \
         WITHIN GROUP (ORDER BY col) FROM VALUES ('ABC'), ('abc') AS t(col)",
    )
    .unwrap_err();
    assert!(e.to_string().contains("UNSAFE_CAST"), "{e}");
}

/// `IN (subquery)` over two different collations is a conflict, not a comparison in the left one.
#[test]
fn in_subquery_over_different_collations_is_refused() {
    let s = Session::new().unwrap();
    for sql in [
        "create table sl(a string collate utf8_lcase) using parquet",
        "create table sr(b string collate utf8_binary_rtrim) using parquet",
        "insert into sl values('X')",
        "insert into sr values('x ')",
    ] {
        block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    }
    assert_eq!(
        class_of(&s, "select a from sl where a in (select b from sr)"),
        ErrorClass::DatatypeMismatchInSubqueryDataTypeMismatch
    );
}

/// An array set operation over collated strings reads each operand twice (values, keys), so a
/// nondeterministic operand is refused rather than keyed by a different draw.
#[test]
fn array_set_over_a_nondeterministic_collated_operand_is_refused() {
    assert_eq!(
        class(
            "select array_distinct(array((case when rand() < 0.5 then 'a' else 'b' end) collate utf8_lcase, 'a' collate utf8_lcase))"
        ),
        ErrorClass::KrishivUnsupportedFeature
    );
}

/// A search call of the wrong arity over `UTF8_LCASE` keeps the function's arity error: it does
/// not panic on a missing pattern or drop an extra argument.
#[test]
fn lcase_search_calls_of_the_wrong_arity_are_arity_errors() {
    for f in ["contains", "startswith", "endswith"] {
        assert!(
            run(&format!("select {f}('Ab' collate utf8_lcase)")).is_err(),
            "{f} 1"
        );
        assert!(
            run(&format!("select {f}('Ab' collate utf8_lcase, 'i', 'x')")).is_err(),
            "{f} 3"
        );
        assert!(
            run(&format!("select {f}('Ab' collate utf8_lcase, 'a')")).is_ok(),
            "{f} 2"
        );
    }
}

/// The ICU comparisons of the `collations-basic` golden (statements 93 to 103): each is `true`.
#[cfg(feature = "collations-icu")]
#[test]
fn icu_comparisons_follow_the_golden() {
    for sql in [
        "select 'a' collate unicode < 'A'",
        "select 'a' collate unicode_ci = 'A'",
        "select 'a' collate unicode_ai = 'å'",
        "select 'a' collate unicode_ci_ai = 'Å'",
        "select 'a' collate en < 'A'",
        "select 'a' collate en_ci = 'A'",
        "select 'a' collate en_ai = 'å'",
        "select 'a' collate en_ci_ai = 'Å'",
        "select 'Kypper' collate sv < 'Köpfe'",
        "select 'Kypper' collate de > 'Köpfe'",
        "select 'I' collate tr_ci = 'ı'",
    ] {
        assert!(one(sql).contains("true"), "{sql}");
    }
}

/// Set operations over ICU collations (`collations-basic` golden, statements 57 to 61): two
/// different collations are `INCOMPATIBLE_COLUMN_TYPE`; one ICU collation on both sides keeps it.
#[cfg(feature = "collations-icu")]
#[test]
fn icu_set_operations_follow_the_golden() {
    for op in ["except", "except all", "union", "union all", "intersect"] {
        let sql = format!(
            "select col1 collate utf8_lcase from values ('aaa'), ('bbb') {op} \
             select col1 collate unicode_ci from values ('aaa'), ('bbb')"
        );
        assert_eq!(class(&sql), ErrorClass::IncompatibleColumnType, "{op}");
    }
    let same = run(
        "select col1 collate unicode_ci from values ('aaa'), ('AAA'), ('zzz') except \
         select col1 collate unicode_ci from values ('aaa')",
    )
    .unwrap();
    assert_eq!(same, vec!["zzz".to_owned()]);
}

/// Grouping, distinct and ordering over an ICU collation run on its sort key.
#[cfg(feature = "collations-icu")]
#[test]
fn icu_keys_group_distinct_and_order() {
    let v = "from values ('b'), ('B'), ('a'), ('A'), ('b')";
    assert_eq!(
        run(&format!(
            "select cast(count(*) as string) c {v} t(x) group by x collate unicode_ci order by c"
        ))
        .unwrap(),
        vec!["2".to_owned(), "3".to_owned()]
    );
    assert_eq!(
        run(&format!(
            "select cast(count(*) as string) from (select distinct x collate unicode_ci {v} t(x))"
        ))
        .unwrap(),
        vec!["2".to_owned()]
    );
}

/// `greatest`/`least` pick by the ICU key (array and map constructors of collated strings are a
/// known gap for every collation, UTF8_LCASE included).
#[cfg(feature = "collations-icu")]
#[test]
fn icu_keys_reach_greatest_and_least() {
    // Under UNICODE_CI 'a' and 'A' are equal, so the first of equal candidates wins.
    assert_eq!(
        one("select greatest('a' collate unicode_ci, 'B', 'A')"),
        "B"
    );
    assert_eq!(one("select least('b' collate unicode_ci, 'A', 'a')"), "A");
}

/// `upper`/`lower` under an ICU collation map in the collation's language (Spark 4.2.0 local run,
/// 2026-11-13); `initcap` stays refused.
#[cfg(feature = "collations-icu")]
#[test]
fn icu_upper_and_lower_follow_spark() {
    for (sql, want) in [
        ("select upper('iİıI' collate unicode)", "IİII"),
        ("select lower('iİıI' collate unicode)", "ii\u{307}ıi"),
        ("select upper('iİıI' collate unicode_ci)", "IİII"),
        ("select lower('İ' collate unicode_ci)", "i\u{307}"),
        ("select upper('iıİI' collate tr)", "İIİI"),
        ("select lower('iıİI' collate tr)", "iıiı"),
        ("select lower('iıİI' collate tr_ci)", "iıiı"),
        ("select upper('ß' collate unicode)", "SS"),
        ("select upper('iıİI' collate lt)", "IIİI"),
        ("select lower('ΑΣ' collate unicode)", "ας"),
        ("select upper('iıİI' collate az)", "İIİI"),
        ("select lower('IJ' collate nl)", "ij"),
    ] {
        assert_eq!(one(sql), want, "{sql}");
    }
    assert_eq!(
        class("select initcap('ab' collate unicode)"),
        ErrorClass::KrishivUnsupportedFeature
    );
}

/// ADR 0043 Decision 6: `approx_count_distinct` of an ICU collation stays refused with the feature.
#[cfg(feature = "collations-icu")]
#[test]
fn icu_approx_count_distinct_stays_refused() {
    assert_eq!(
        class("select approx_count_distinct(c) from (select 'a' collate unicode_ci c)"),
        ErrorClass::KrishivUnsupportedFeature
    );
}

/// ICU keys order, join, aggregate and count(DISTINCT) (review M1). Ties keep input order.
#[cfg(feature = "collations-icu")]
#[test]
fn icu_keys_in_the_other_key_positions() {
    let t = "(select cast(x as string) collate unicode_ci c from values ('b'), ('A'), ('a'), ('B') t(x))";
    assert_eq!(
        run(&format!("select c from {t} order by c")).unwrap(),
        ["A", "a", "b", "B"]
    );
    assert_eq!(
        run(&format!(
            "select cast(count(distinct c) as string) from {t}"
        ))
        .unwrap(),
        ["2"]
    );
    assert_eq!(
        run(&format!(
            "select cast(count(*) as string) from {t} x join {t} y on x.c = y.c"
        ))
        .unwrap(),
        ["8"]
    );
}

#[test]
fn a_qualified_search_is_not_rewritten_to_the_builtin() {
    assert_eq!(
        class("SELECT missing_schema.instr('Ab' COLLATE utf8_lcase, 'a')"),
        ErrorClass::from_name("UNRESOLVED_ROUTINE").unwrap()
    );
    assert_eq!(
        one("SELECT CAST(builtin.instr('Ab' COLLATE utf8_lcase, 'b') AS STRING)"),
        "2"
    );
}

#[test]
fn an_icu_rtrim_subquery_key_is_not_a_plain_string_comparison() {
    // ICU keys are not implemented: the pair must not collapse to a comparison of 'a' and 'A'.
    let r = run(
        "SELECT CAST(1 AS STRING) WHERE 'a ' COLLATE UNICODE_CI_RTRIM \
                 IN (SELECT 'A' COLLATE UNICODE_CI_RTRIM)",
    );
    assert!(
        r.as_ref().map_or(true, |rows| !rows.is_empty()) || r.is_err(),
        "{r:?}"
    );
}

#[test]
fn lcase_search_over_an_aggregate_is_planned_as_an_aggregate() {
    assert_eq!(
        one(
            "SELECT CAST(contains(max(x) COLLATE utf8_lcase, 'i') AS STRING) \
             FROM VALUES ('Hi') AS t(x)"
        ),
        "true"
    );
    assert_eq!(
        one(
            "SELECT CAST(instr(max(x) COLLATE utf8_lcase, 'i') AS STRING) \
             FROM VALUES ('Hi') AS t(x)"
        ),
        "2"
    );
}

/// The CASE-like `decode(expr, search, result, ...)` is typed by its result positions and compares
/// `expr` with each `search` by collation (Spark 4.3.0). The two-argument charset decoder is
/// another function.
#[test]
fn case_like_decode_over_collated_strings() {
    for (sql, want) in [
        (
            "typeof(decode(1, 1, 'a' collate utf8_lcase, 'b'))",
            "string collate UTF8_LCASE",
        ),
        (
            "typeof(decode(1, 1, 'a', 'b' collate utf8_lcase))",
            "string collate UTF8_LCASE",
        ),
        ("decode(1, 1, 'a', 'b' collate utf8_lcase) = 'A'", "true"),
        ("decode('a' collate utf8_lcase, 'A', 'p', 'q')", "p"),
        ("decode('a', 'A' collate utf8_lcase, 'p', 'q')", "p"),
        ("decode('a ' collate utf8_binary_rtrim, 'a', 'p', 'q')", "p"),
        ("decode(collate('a', 'utf8_lcase'), 'b', 1, 'A', 2, 3)", "2"),
        ("decode('1' collate utf8_lcase, 1, 'x', 'y')", "x"),
        (
            "typeof(decode('a' collate utf8_lcase, 'A', 'p', 'q'))",
            "string",
        ),
        (
            "decode(date'2020-01-01', '2020-01-01' collate utf8_lcase, 'x', 'y')",
            "x",
        ),
        (
            "decode(array('a' collate utf8_lcase), array('A'), 'p', 'q')",
            "p",
        ),
        ("decode(2, 1, 'a', 'b')", "b"),
    ] {
        assert_eq!(one(&format!("select cast({sql} as string)")), want, "{sql}");
    }
    for sql in [
        "select decode('a' collate utf8_lcase, 'A' collate utf8_binary, 'p', 'q')",
        "select decode('x', 'x', 'p' collate utf8_lcase, 'q' collate unicode)",
    ] {
        assert_eq!(class(sql), ErrorClass::CollationMismatchExplicit, "{sql}");
    }
    assert_eq!(
        one("select cast(decode(encode('a' collate utf8_lcase, 'utf-8'), 'utf-8') as string)"),
        "a"
    );
    let s = Session::new().unwrap();
    let setup = "create temporary view d as select * from (values \
             (cast('aaa' as string collate utf8_lcase), 1), \
             (cast('AAA' as string collate utf8_lcase), 2), \
             (cast('bbb' as string collate utf8_lcase), 3), \
             (cast(null as string collate utf8_lcase), 4)) v(a, n)";
    block_on(block_on(s.sql(setup)).unwrap().collect()).unwrap();
    for (sql, want) in [
        (
            "decode(a, 'AAA', 'hit', 'miss')",
            ["hit", "hit", "miss", "miss"],
        ),
        ("decode(a, null, 'nul', 'x')", ["x", "x", "x", "nul"]),
        (
            "decode(a, 'AAA', a, 'BBB', 'y', 'z')",
            ["aaa", "AAA", "y", "z"],
        ),
        (
            "cast(decode(1, 1, a, 'zz') = 'AAA' as string)",
            ["true", "true", "false", "NULL"],
        ),
        (
            "cast(decode(a, 'AAA', 1, 'bbb', 2, 0) as string)",
            ["1", "1", "2", "0"],
        ),
        (
            "decode(n, 1, a, 2, 'k' collate utf8_lcase, 'z')",
            ["aaa", "k", "z", "z"],
        ),
    ] {
        assert_eq!(
            column(&s, &format!("select {sql} from d order by n")),
            want,
            "{sql}"
        );
    }
}

/// Follow-up S4 (Spark 4.2.0 local run, 2026-11-13): a written cast to STRING ends the inherited
/// collation (the result is plain `string`, compared as bytes, and loses to an explicit one).
#[test]
fn a_written_cast_to_string_ends_the_inherited_collation() {
    for (sql, want) in [
        (
            "select typeof(cast('a' collate utf8_lcase as string))",
            "string",
        ),
        (
            "select typeof(cast('a' collate utf8_lcase as string) || 'b' collate unicode_ci)",
            "string collate UNICODE_CI",
        ),
        (
            "select typeof(concat(cast('a' collate utf8_lcase as string), 'b' collate unicode_ci))",
            "string collate UNICODE_CI",
        ),
        (
            "select cast(cast('a' collate utf8_lcase as string) = 'A' as string)",
            "false",
        ),
        (
            "select typeof(nvl2('a' collate utf8_lcase, 'x', 'y'))",
            "string",
        ),
    ] {
        assert_eq!(one(sql), want, "{sql}");
    }
}

/// Follow-up S3 (Spark 4.2.0 local run, 2026-11-13): the column name of `nvl2` shows its arguments
/// as written, a collated one as `collate(x, name)`, and no implicit cast.
#[test]
fn nvl2_column_names_show_the_arguments_as_written() {
    let s = Session::new().unwrap();
    for (sql, want) in [
        (
            "select nvl2('a' collate utf8_lcase, 'x', 'y')",
            "nvl2(collate(a, utf8_lcase), x, y)",
        ),
        (
            "select nvl2('a', 'x' collate utf8_lcase, 'y')",
            "nvl2(a, collate(x, utf8_lcase), y)",
        ),
        (
            "select nvl2('a', 'x', 'y' collate unicode_ci)",
            "nvl2(a, x, collate(y, unicode_ci))",
        ),
        (
            "select nvl2(null, 'x' collate utf8_lcase, 'y' collate utf8_lcase)",
            "nvl2(NULL, collate(x, utf8_lcase), collate(y, utf8_lcase))",
        ),
        (
            "select nvl2('a' collate utf8_lcase, 'x' collate unicode_ci, 'y')",
            "nvl2(collate(a, utf8_lcase), collate(x, unicode_ci), y)",
        ),
    ] {
        let df = block_on(s.sql(sql)).unwrap();
        let names: Vec<String> = block_on(df.schema())
            .unwrap()
            .fields()
            .iter()
            .map(|f| f.name().to_owned())
            .collect();
        assert_eq!(names, [want], "{sql}");
    }
}

/// The escape character is read off the pattern as written, then the literals fold (review of PR 949):
/// `'e'` is not the escape `'E'`, so its `%` stays a wildcard (Spark: false for the first row).
#[test]
fn like_escape_is_exact_over_lcase() {
    for (sql, want) in [
        (
            "select '%' collate utf8_lcase like 'e%' escape 'E'",
            "false",
        ),
        (
            "select 'ex' collate utf8_lcase like 'e%' escape 'E'",
            "true",
        ),
        ("select '%' collate utf8_lcase like 'E%' escape 'E'", "true"),
        ("select 'E' collate utf8_lcase like 'EE' escape 'E'", "true"),
        ("select 'e' collate utf8_lcase like 'EE' escape 'E'", "true"),
        (
            "select 'x' collate utf8_lcase like 'E%' escape 'E'",
            "false",
        ),
    ] {
        assert!(one(sql).to_lowercase().contains(want), "{sql}");
    }
}

/// `LIKE` and `ILIKE` over `UTF8_LCASE` (SQL-40) against the vendored Spark runs of
/// `tests/fixtures/spark-<v>/like-lcase.json` (made by `tests/scripts/gen_like_lcase_goldens.py`):
/// values, output column names and the `unicode_ci` refusal. Spark 4.0.0 differs in one row
/// (`'ſ'` ILIKE `'S'` on a column operand is false there), so only 4.1 to 4.3 are compared.
#[test]
fn like_over_lcase_matches_the_spark_goldens() {
    use arrow_array::types::Int32Type;
    use arrow_schema::DataType;
    for version in ["4.1.0", "4.2.0", "4.3.0"] {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "../../tests/fixtures/spark-{version}/like-lcase.json"
        ));
        let fx: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let mut bad: Vec<String> = Vec::new();
        let s = Session::new().unwrap();
        for sql in fx["setup"].as_array().unwrap() {
            block_on(s.sql(sql.as_str().unwrap())).unwrap();
        }
        for case in fx["results"].as_array().unwrap() {
            let sql = case["sql"].as_str().unwrap();
            let id = case["id"].as_str().unwrap();
            let got = block_on(async { s.sql(sql).await?.collect().await });
            if let Some(err) = case.get("error") {
                let e = got.expect_err(&format!("{version} {id}: {sql}"));
                // Spark: DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE; a documented class difference
                // (known-differences.md), the refusal itself is what is pinned.
                assert_eq!(
                    e.error_class(),
                    ErrorClass::KrishivUnsupportedFeature,
                    "{version} {id}: Spark gives {}",
                    err["class"]
                );
                continue;
            }
            let batches = match got {
                Ok(b) => b,
                Err(e) => {
                    bad.push(format!("{version} {id}: {sql}: {e}"));
                    continue;
                }
            };
            let df = block_on(s.sql(sql)).unwrap();
            let names: Vec<String> = block_on(df.schema())
                .unwrap()
                .fields()
                .iter()
                .map(|f| f.name().to_owned())
                .collect();
            let want_names: Vec<&str> = case["columns"]
                .as_array()
                .unwrap()
                .iter()
                .map(|c| c.as_str().unwrap())
                .collect();
            if names != want_names {
                bad.push(format!("{version} {id}: {names:?} want {want_names:?}"));
            }
            let mut rows: Vec<Vec<Option<String>>> = Vec::new();
            for b in &batches {
                for r in 0..b.num_rows() {
                    rows.push(
                        b.columns()
                            .iter()
                            .map(|c| {
                                if c.is_null(r) {
                                    None
                                } else {
                                    Some(match c.data_type() {
                                        DataType::Boolean => if c.as_boolean().value(r) {
                                            "True"
                                        } else {
                                            "False"
                                        }
                                        .to_owned(),
                                        DataType::Int32 => {
                                            c.as_primitive::<Int32Type>().value(r).to_string()
                                        }
                                        _ => c
                                            .as_string_view_opt()
                                            .map(|v| v.value(r).to_owned())
                                            .unwrap_or_else(|| format!("{c:?}")),
                                    })
                                }
                            })
                            .collect(),
                    );
                }
            }
            let want: Vec<Vec<Option<String>>> = case["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| {
                    r.as_array()
                        .unwrap()
                        .iter()
                        .map(|v| v.as_str().map(str::to_owned))
                        .collect()
                })
                .collect();
            if rows != want {
                bad.push(format!("{version} {id}: {sql}: {rows:?} want {want:?}"));
            }
        }
        assert!(bad.is_empty(), "{}", bad.join("\n"));
    }
}

/// A table's `DEFAULT COLLATION` collates its string columns that name none (also nested), keeps
/// an explicit `COLLATE`, and is printed by `SHOW CREATE TABLE`.
#[test]
fn a_table_default_collation_collates_its_undeclared_string_columns() {
    let s = Session::new().unwrap();
    let go = |sql: &str| block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    let value = |sql: &str| -> String {
        let b = go(sql);
        let c = &b[0].columns()[0];
        c.as_string_view_opt()
            .map(|v| v.value(0).to_owned())
            .or_else(|| c.as_string_opt::<i32>().map(|v| v.value(0).to_owned()))
            .unwrap()
    };
    go(
        "CREATE TABLE tc (c1 STRING, c2 STRING COLLATE UTF8_BINARY, c3 ARRAY<STRING>) USING parquet DEFAULT COLLATION UTF8_LCASE",
    );
    go("INSERT INTO tc VALUES ('a', 'b', array('x'))");
    assert_eq!(
        value("SELECT collation(c1) FROM tc"),
        "SYSTEM.BUILTIN.UTF8_LCASE"
    );
    assert_eq!(
        value("SELECT collation(c2) FROM tc"),
        "SYSTEM.BUILTIN.UTF8_BINARY"
    );
    // The array column's elements take the default too.
    assert_eq!(
        value("SELECT typeof(c3) FROM tc"),
        "array<string collate UTF8_LCASE>"
    );
    go("ALTER TABLE tc ADD COLUMNS (c4 STRING)");
    assert_eq!(
        value("SELECT collation(c4) FROM tc"),
        "SYSTEM.BUILTIN.UTF8_LCASE"
    );
    go(
        "CREATE TABLE td (c1 STRING, c2 STRING COLLATE UTF8_BINARY) USING parquet DEFAULT COLLATION UTF8_LCASE",
    );
    let shown = value("SHOW CREATE TABLE td");
    assert!(
        shown.contains("  c1 STRING COLLATE UTF8_LCASE,\n"),
        "{shown}"
    );
    assert!(
        shown.contains("  c2 STRING COLLATE UTF8_BINARY)\n"),
        "{shown}"
    );
    assert!(
        shown.contains("\nDEFAULT COLLATION UTF8_LCASE\n"),
        "{shown}"
    );
    assert!(shown.matches("COLLATE UTF8_BINARY").count() == 1, "{shown}");
}

/// A table's `DEFAULT COLLATION` reaches `CHAR` and `VARCHAR` columns, refuses a map key it would
/// collate (in `CREATE TABLE` and `ADD COLUMNS`), and a CTAS under it is refused.
#[test]
fn a_table_default_collation_reaches_char_columns_and_map_keys() {
    let s = Session::new().unwrap();
    let go = |sql: &str| block_on(block_on(s.sql(sql)).unwrap().collect()).unwrap();
    go("CREATE TABLE tc (c CHAR(3), v VARCHAR(3)) USING parquet DEFAULT COLLATION UTF8_LCASE");
    let shown = {
        let b = go("SHOW CREATE TABLE tc");
        let c = &b[0].columns()[0];
        c.as_string_view_opt()
            .map(|v| v.value(0).to_owned())
            .or_else(|| c.as_string_opt::<i32>().map(|v| v.value(0).to_owned()))
            .unwrap()
    };
    assert!(shown.contains("CHAR(3) COLLATE UTF8_LCASE"), "{shown}");
    assert!(shown.contains("VARCHAR(3) COLLATE UTF8_LCASE"), "{shown}");
    for sql in [
        "CREATE TABLE tm (m MAP<STRING, INT>) USING parquet DEFAULT COLLATION UTF8_LCASE",
        "ALTER TABLE tc ADD COLUMNS (m MAP<STRING, INT>)",
        "ALTER TABLE tc ADD COLUMNS (h MAP<VARCHAR(2), INT>)",
        "CREATE TABLE m1 (m MAP<CHAR(2), INT>) USING parquet DEFAULT COLLATION UTF8_LCASE",
        "CREATE TABLE m4 (s STRUCT<a: ARRAY<MAP<CHAR(1), INT>>>) USING parquet DEFAULT COLLATION UTF8_LCASE",
        "CREATE TABLE m3 (m MAP<VARCHAR(2) COLLATE UTF8_LCASE, INT>) USING parquet",
    ] {
        assert_eq!(
            class_of(&s, sql),
            ErrorClass::UnsupportedFeatureCollationsInMapKeys,
            "{sql}"
        );
    }
    assert_eq!(
        class_of(
            &s,
            "CREATE TABLE tt USING parquet DEFAULT COLLATION UTF8_LCASE AS SELECT 'a' AS c"
        ),
        ErrorClass::UnsupportedFeatureObjectLevelCollations
    );
}

#[test]
fn regexp_count_over_utf8_lcase_ignores_case() {
    // Spark compiles the pattern with CASE_INSENSITIVE | UNICODE_CASE under UTF8_LCASE.
    assert_eq!(
        one("SELECT CAST(regexp_count('aAbB' COLLATE UTF8_LCASE, 'a') AS STRING)"),
        "2"
    );
    assert_eq!(one("SELECT CAST(regexp_count('aAbB', 'a') AS STRING)"), "1");
    // Unicode folding too (Spark 4.2.1 and 4.3.0: 2 and 3, the Kelvin sign included).
    assert_eq!(
        one("SELECT CAST(regexp_count('É é' COLLATE UTF8_LCASE, 'é') AS STRING)"),
        "2"
    );
    assert_eq!(
        one("SELECT CAST(regexp_count('K k \u{212a}' COLLATE UTF8_LCASE, 'k') AS STRING)"),
        "3"
    );
}

#[test]
fn regexp_count_takes_its_case_flags_from_the_subject_alone() {
    // A collated pattern over a binary subject stays case-sensitive; a collated subject is not.
    assert_eq!(
        one("SELECT CAST(regexp_count('aAbB', 'a' COLLATE UTF8_LCASE) AS STRING)"),
        "1"
    );
    assert_eq!(
        one("SELECT CAST(regexp_count('aAbB' COLLATE UTF8_LCASE, 'a') AS STRING)"),
        "2"
    );
}

#[test]
fn listagg_distinct_keeps_the_collation() {
    assert_eq!(
        one(
            "SELECT CAST(len(lower(listagg(DISTINCT c COLLATE utf8_lcase))) AS STRING) FROM VALUES ('a'),('A'),('b'),('B') t(c)"
        ),
        "2"
    );
    // The result type keeps the collation, with and without DISTINCT (Spark's `ListAgg.dataType` is `child.dataType`).
    for call in [
        "listagg(DISTINCT c COLLATE utf8_lcase)",
        "listagg(c COLLATE utf8_lcase)",
    ] {
        assert_eq!(
            one(&format!(
                "SELECT collation({call}) FROM VALUES ('a'),('A'),('b'),('B') t(c)"
            )),
            "SYSTEM.BUILTIN.UTF8_LCASE",
            "{call}"
        );
    }
}

/// An element looked up in a map or array has its container's collation, never the lookup key's
/// (Spark 4.2.0 runs of each statement).
#[test]
fn a_looked_up_element_keeps_its_containers_collation() {
    let cast_map = "CAST(map('k','A') AS MAP<STRING, STRING COLLATE UTF8_LCASE>)";
    for sql in [
        format!("SELECT {cast_map}['k'] = 'a'"),
        format!("SELECT element_at({cast_map}, 'k') = 'a'"),
        format!("SELECT try_element_at({cast_map}, 'k') = 'a'"),
        "SELECT map('k', collate('A','UTF8_LCASE'))['k'] = 'a'".to_owned(),
        "SELECT CAST(array('A') AS ARRAY<STRING COLLATE UTF8_LCASE>)[0] = 'a'".to_owned(),
    ] {
        assert_eq!(
            one(&format!("SELECT CAST(({sql}) AS STRING)")),
            "true",
            "{sql}"
        );
    }
    // Out of a cast the element is implicit, so a `COLLATE` beats it; out of a constructor the
    // `COLLATE` inside it stays explicit.
    let unicode = "SYSTEM.BUILTIN.UNICODE";
    for sql in [
        format!("{cast_map}['k']"),
        "CAST(array('A') AS ARRAY<STRING COLLATE UTF8_LCASE>)[0]".to_owned(),
        "map('k', 'A')['k']".to_owned(),
    ] {
        let call = format!("SELECT collation(concat({sql}, collate('a','UNICODE')))");
        assert_eq!(one(&call), unicode, "{sql}");
    }
    for sql in [
        "map('k', collate('A','UTF8_LCASE'))['k']",
        "array(collate('A','UTF8_LCASE'))[0]",
    ] {
        let call = format!("SELECT collation(concat({sql}, collate('a','UNICODE')))");
        assert_eq!(class(&call), ErrorClass::CollationMismatchExplicit, "{sql}");
    }
}

/// A written cast to a collated string is implicit, and default when it casts no string
/// (Spark 4.2.0 runs).
#[test]
fn a_cast_to_a_collation_is_implicit() {
    assert_eq!(
        one(
            "SELECT collation(concat(CAST('x' AS STRING COLLATE UNICODE), collate('a','UTF8_LCASE')))"
        ),
        "SYSTEM.BUILTIN.UTF8_LCASE"
    );
    // Two implicit collations: none (Spark prints `null`).
    assert_eq!(
        one(
            "SELECT typeof(concat(CAST('x' AS STRING COLLATE UNICODE), CAST('y' AS STRING COLLATE UTF8_LCASE)))"
        ),
        "string collate null"
    );
    assert_eq!(
        one("SELECT CAST(CAST('A' AS STRING COLLATE UTF8_LCASE) = 'a' AS STRING)"),
        "true"
    );
    // A cast of a number is default: another default makes none, an implicit one wins.
    assert_eq!(
        class("SELECT CAST(1 AS STRING COLLATE UTF8_LCASE) = 'a'"),
        ErrorClass::IndeterminateCollationInExpression
    );
    assert_eq!(
        one(
            "SELECT collation(concat(CAST(1 AS STRING COLLATE UTF8_LCASE), CAST('x' AS STRING COLLATE UNICODE)))"
        ),
        "SYSTEM.BUILTIN.UNICODE"
    );
}

/// Whether a cast is implicit or default follows the type of what it casts, and two different
/// defaults leave no collation for a later implicit one (Spark 4.2.0 runs).
#[test]
fn a_casts_strength_follows_the_child_type() {
    for sql in [
        "SELECT CAST(length('x') AS STRING COLLATE UTF8_LCASE) = 'a'",
        "SELECT CAST(1 + 1 AS STRING COLLATE UTF8_LCASE) = '2'",
        "SELECT CAST(array(1) AS ARRAY<STRING COLLATE UTF8_LCASE>)[0] = 'a'",
    ] {
        assert_eq!(
            class(sql),
            ErrorClass::IndeterminateCollationInExpression,
            "{sql}"
        );
    }
    let default = "CAST(1 AS STRING COLLATE UTF8_LCASE)";
    let implicit = "CAST('x' AS STRING COLLATE UNICODE)";
    assert_eq!(
        one(&format!(
            "SELECT typeof(concat({default}, 'b', {implicit}))"
        )),
        "string collate null"
    );
    assert_eq!(
        one(&format!(
            "SELECT typeof(concat({implicit}, {default}, 'b'))"
        )),
        "string collate UNICODE"
    );
}

/// The same over a view's columns and computed non-strings (Spark 4.2.1 runs of each statement).
#[test]
fn a_cast_of_a_computed_non_string_is_default() {
    assert_eq!(
        class(
            "SELECT CAST(n + 1 AS STRING COLLATE UTF8_LCASE) = 'a' FROM VALUES ('Ab', 3) AS t(s, n)"
        ),
        ErrorClass::IndeterminateCollationInExpression
    );
    assert_eq!(
        one(
            "SELECT collation(concat(CAST(length(s) AS STRING COLLATE UTF8_LCASE), CAST(s AS STRING COLLATE UNICODE))) FROM VALUES ('Ab') AS t(s)"
        ),
        "SYSTEM.BUILTIN.UNICODE"
    );
    assert_eq!(
        one(
            "SELECT collation(concat(CAST(CAST(1 AS BIGINT) AS STRING COLLATE UTF8_LCASE), CAST('x' AS STRING COLLATE UNICODE)))"
        ),
        "SYSTEM.BUILTIN.UNICODE"
    );
    assert_eq!(
        one("SELECT typeof(concat(CAST(length('xy') AS STRING COLLATE UTF8_LCASE), 'a'))"),
        "string collate null"
    );
    assert_eq!(
        class("SELECT CAST(map(1, 2) AS MAP<STRING, STRING COLLATE UTF8_LCASE>)['1'] = 'a'"),
        ErrorClass::IndeterminateCollationInExpression
    );
}

/// A field read from a written cast of a struct holding no string is default, however deep
/// (Spark 4.2.0 runs).
#[test]
fn a_field_of_a_cast_struct_follows_the_child_type() {
    let s = "STRUCT<a: STRING COLLATE UTF8_LCASE>";
    for sql in [
        format!("SELECT CAST(named_struct('a', 1) AS {s}).a = 'A'"),
        format!("SELECT CAST(array(named_struct('a', 1)) AS ARRAY<{s}>)[0].a = 'A'"),
        format!("SELECT CAST(named_struct('s', named_struct('a', 1)) AS STRUCT<s: {s}>).s.a = 'A'"),
    ] {
        assert_eq!(
            class(&sql),
            ErrorClass::IndeterminateCollationInExpression,
            "{sql}"
        );
    }
    assert_eq!(
        one(&format!(
            "SELECT CAST(CAST(named_struct('a', 'x') AS {s}).a = 'X' AS STRING)"
        )),
        "true"
    );
    assert_eq!(
        one(&format!(
            "SELECT collation(concat(CAST(named_struct('a', 1) AS {s}).a, \
             CAST('x' AS STRING COLLATE UNICODE)))"
        )),
        "SYSTEM.BUILTIN.UNICODE"
    );
}

/// Nothing is coerced to meet an element of a `map(..)` with a non-string key: a string of
/// another type is a type mismatch (Spark 4.2.0 runs).
#[test]
fn an_element_of_a_map_with_a_number_key_meets_only_its_own_type() {
    let m = "map(1, collate('A','UTF8_LCASE'))[1]";
    for sql in [
        format!("SELECT {m} = 'a'"),
        "SELECT element_at(map(1, collate('A','UTF8_LCASE')), 1) = 'a'".to_owned(),
        format!("SELECT {m} <=> 'a'"),
        format!("SELECT 'a' < {m}"),
        format!("SELECT {m} = collate('a','UNICODE')"),
        "SELECT map(1, 'A')[1] = collate('a','UTF8_LCASE')".to_owned(),
    ] {
        assert_eq!(
            class(&sql),
            ErrorClass::DatatypeMismatchBinaryOpDiffTypes,
            "{sql}"
        );
    }
    for sql in [
        format!("SELECT concat({m}, 'b')"),
        format!("SELECT coalesce({m}, 'x')"),
        format!("SELECT {m} IN ('a', 'b')"),
        format!("SELECT greatest({m}, 'x')"),
        format!("SELECT if(true, {m}, 'x')"),
        format!("SELECT array({m}, 'x')"),
    ] {
        assert_eq!(
            class(&sql),
            ErrorClass::DatatypeMismatchDataDiffTypes,
            "{sql}"
        );
    }
    for sql in [
        format!("SELECT nullif({m}, 'x')"),
        format!("SELECT {m} BETWEEN 'a' AND 'b'"),
    ] {
        assert_eq!(
            class(&sql),
            ErrorClass::IndeterminateCollationInExpression,
            "{sql}"
        );
    }
    for sql in [
        format!("{m} = collate('a','UTF8_LCASE')"),
        "map(1, 'A')[1] = 'A'".to_owned(),
        "map('k', collate('A','UTF8_LCASE'))['k'] = 'a'".to_owned(),
    ] {
        assert_eq!(
            one(&format!("SELECT CAST({sql} AS STRING)")),
            "true",
            "{sql}"
        );
    }
}

/// The missing context passes through maps and structs read out of such a map, and through
/// `map_from_arrays` and a NULL key (Spark 4.2.0 runs).
#[test]
fn a_missing_context_passes_through_maps_and_structs() {
    let c = "collate('A','UTF8_LCASE')";
    for sql in [
        format!("SELECT map(1, map('a', {c}))[1]['a'] = 'a'"),
        format!("SELECT element_at(map(1, map('a', {c})), 1)['a'] = 'a'"),
        format!("SELECT map('k', map(1, {c}))['k'][1] = 'a'"),
        format!("SELECT map(1, map('a', map('b', {c})))[1]['a']['b'] = 'a'"),
        format!("SELECT map(1, named_struct('f', {c}))[1].f = 'a'"),
        format!("SELECT map(1, named_struct('s', named_struct('f', {c})))[1].s.f = 'a'"),
        format!("SELECT map(NULL, {c})[NULL] = 'a'"),
    ] {
        assert_eq!(
            class(&sql),
            ErrorClass::DatatypeMismatchBinaryOpDiffTypes,
            "{sql}"
        );
    }
    let m = format!("map(1, {c})[1]");
    for sql in [
        format!("SELECT CASE WHEN true THEN {m} ELSE 'b' END = 'a'"),
        format!("SELECT nvl({m}, 'b')"),
        format!("SELECT ifnull({m}, 'b')"),
        format!("SELECT nvl2(1, {m}, 'b')"),
        format!("SELECT decode(1, 1, {m}, 'b')"),
        format!("SELECT elt(1, {m}, 'b')"),
    ] {
        assert_eq!(
            class(&sql),
            ErrorClass::DatatypeMismatchDataDiffTypes,
            "{sql}"
        );
    }
}

/// An array inside or around such a map, `try_element_at` and a function over such an element
/// leave a default binary string (Spark 4.2.0 runs).
#[test]
fn a_dropped_context_compares_as_binary() {
    let c = "collate('A','UTF8_LCASE')";
    let m = format!("map(1, {c})[1]");
    let t = format!("try_element_at(map(1, {c}), 1)");
    for sql in [
        format!("map(1, array({c}))[1][0] = 'a'"),
        format!("array(map(1, {c}))[0][1] = 'a'"),
        format!("named_struct('s', map(1, {c})).s[1] = 'a'"),
        format!("map(1, named_struct('f', array({c})))[1].f[0] = 'a'"),
        format!("{t} = 'a'"),
        format!("{t} IN ('a')"),
        format!("concat({t}, 'x') = 'ax'"),
        format!("try_element_at(map(1, map('a', {c})), 1)['a'] = 'a'"),
        format!("upper({m}) = 'a'"),
        format!("lower({m}) = 'A'"),
        format!("trim({m}) = 'a'"),
        format!("substr({m}, 1) = 'a'"),
        format!("left({m}, 1) = 'a'"),
        format!("reverse({m}) = 'a'"),
    ] {
        assert_eq!(
            one(&format!("SELECT CAST({sql} AS STRING)")),
            "false",
            "{sql}"
        );
    }
    for sql in [
        format!("{t} = collate('a','UTF8_LCASE')"),
        format!("{t} = {m}"),
        "try_element_at(map(1, 'A'), 1) = collate('a','UTF8_LCASE')".to_owned(),
        format!("upper({m}) = collate('a','UTF8_LCASE')"),
        format!("{m} = map(2, collate('a','UTF8_LCASE'))[2]"),
        format!("instr({m}, 'a') = 1"),
        format!("contains({m}, 'a')"),
        format!("CASE WHEN true THEN map('k', {c})['k'] ELSE 'b' END = 'a'"),
        format!("map('k', NULL, 'j', {c})['j'] = 'a'"),
        format!("map('k', array({c}))['k'][0] = 'a'"),
        format!("map('k', named_struct('f', {c}))['k'].f = 'a'"),
        format!("map('k', map('j', {c}))['k']['j'] = 'a'"),
    ] {
        assert_eq!(
            one(&format!("SELECT CAST({sql} AS STRING)")),
            "true",
            "{sql}"
        );
    }
    assert_eq!(
        one(&format!("SELECT typeof(upper({m}))")),
        "string collate UTF8_LCASE"
    );
    assert_eq!(
        one("SELECT collation(concat(CAST(1 AS STRING COLLATE UTF8_LCASE), 'x'))"),
        "null"
    );
}

/// A key of type `void` is `NULL_MAP_KEY`, with one pair as with more.
#[test]
fn a_void_map_key_is_a_null_map_key() {
    assert_eq!(
        class("SELECT CAST(map(NULL, 'A') AS STRING)"),
        ErrorClass::NullMapKey
    );
}

#[test]
fn a_void_operand_compared_with_a_collated_string_is_not_refused() {
    let collated = "collate('a', 'UTF8_LCASE')";
    for (sql, want) in [
        (
            format!("SELECT CAST(map(1, NULL)[1] = {collated} AS STRING)"),
            "NULL",
        ),
        (
            format!("SELECT CAST(map(1, NULL)[1] <=> {collated} AS STRING)"),
            "false",
        ),
        (format!("SELECT CAST({collated} > NULL AS STRING)"), "NULL"),
        (
            format!("SELECT CAST({collated} IN (NULL) AS STRING)"),
            "NULL",
        ),
        (
            format!("SELECT CAST({collated} IN (NULL, 'A') AS STRING)"),
            "true",
        ),
        (
            format!("SELECT CAST(map(1, NULL)[1] IN ({collated}) AS STRING)"),
            "NULL",
        ),
    ] {
        assert_eq!(one(&sql), want, "{sql}");
    }
}

/// A void value meets any type, collated or not (Spark 4.2.1).
#[test]
fn a_void_value_meets_any_type() {
    for (sql, expected) in [
        ("SELECT CAST(map(1, NULL)[1] = 5 AS STRING)", "NULL"),
        ("SELECT CAST(map(1, NULL)[1] = 'a' AS STRING)", "NULL"),
        ("SELECT typeof(coalesce(map(1, NULL)[1], 2))", "int"),
        (
            "SELECT typeof(array(map(1, NULL)[1], array(1)))",
            "array<array<int>>",
        ),
    ] {
        assert_eq!(one(sql), expected, "{sql}");
    }
}

#[test]
fn between_checks_each_comparison_on_its_own() {
    // The lower bound has no context; the upper bound's collation is explicit and wins its own
    // comparison, so only a pair that itself mixes a contextless value with another collation fails.
    let sql = "SELECT CAST(v BETWEEN map(1, 'a' COLLATE UTF8_LCASE)[1] AND ('c' COLLATE UTF8_BINARY) \
               AS STRING) FROM (SELECT 'B' COLLATE UTF8_LCASE AS v) t";
    assert_eq!(one(sql), "true", "{sql}");
}

#[test]
fn between_with_one_contextless_bound_and_a_plain_other_bound_runs() {
    // Neither comparison pairs the contextless bound with another collation, so both run, as
    // `v >= lo AND v <= hi` does.
    for sql in [
        "SELECT CAST(v BETWEEN map(1, 'a' COLLATE UTF8_LCASE)[1] AND 'c' AS STRING) \
         FROM (SELECT 'B' COLLATE UTF8_LCASE AS v) t",
        "SELECT CAST(('B' COLLATE UTF8_LCASE) BETWEEN map(1, 'a' COLLATE UTF8_LCASE)[1] AND h AS STRING) \
         FROM (SELECT 'c' AS h) t",
    ] {
        assert_eq!(one(sql), "true", "{sql}");
    }
}

#[test]
fn a_written_cast_of_a_scalar_subquery_without_a_string_is_default_strength() {
    assert_eq!(
        one(
            "SELECT collation(concat(CAST((SELECT 1) AS STRING COLLATE UTF8_LCASE), \
             CAST('x' AS STRING COLLATE UNICODE)))"
        ),
        "SYSTEM.BUILTIN.UNICODE"
    );
}

/// A string field of a struct counts as implicit binary inside a nested `concat` as it does at the top
/// level (review of #1170): both spellings give the same answer.
#[test]
fn a_nested_concat_keeps_a_string_fields_implicit_collation() {
    let from = "from (select named_struct('f', 'a') s, cast('x' as string collate utf8_lcase) v)";
    let flat = run(&format!("select typeof(concat(s.f, v)) {from}"));
    let nested = run(&format!("select typeof(concat(concat(s.f, ''), v)) {from}"));
    assert_eq!(format!("{flat:?}"), format!("{nested:?}"));
    assert_eq!(flat.unwrap(), ["string collate null"]);
}

#[test]
fn a_written_collated_cast_of_exists_is_default_strength() {
    // A boolean holds no string, so the cast is default strength and UNICODE wins the concat.
    let sql = "SELECT collation(concat(CAST(EXISTS(SELECT 1) AS STRING COLLATE UTF8_LCASE), \
               CAST('x' AS STRING COLLATE UNICODE)))";
    assert_eq!(one(sql), "SYSTEM.BUILTIN.UNICODE", "{sql}");
}

/// A collated string against a number, a boolean, a date, a timestamp or a binary is cast to that
/// type, as Spark casts it: the collation takes no part (Spark 4.3.0).
#[test]
fn a_collated_string_meets_another_type_by_cast() {
    for sql in [
        "'1' collate utf8_lcase = 1",
        "'1 ' collate utf8_binary_rtrim = 1",
        "'2' collate utf8_lcase < 10",
        "'1.5' collate utf8_lcase = 1.5",
        "'1.5' collate utf8_lcase <=> 1.5d",
        "'2020-01-01T10:00:00' collate utf8_lcase = timestamp'2020-01-01 10:00:00'",
        "date'2020-01-01' = '2020-01-01' collate utf8_lcase",
        "'TRUE' collate utf8_lcase = true",
        "'A' collate utf8_lcase = X'41'",
    ] {
        assert_eq!(
            one(&format!("select cast({sql} as string)")),
            "true",
            "{sql}"
        );
    }
    assert_eq!(
        class("select 'a' collate utf8_lcase = 1"),
        ErrorClass::CastInvalidInput
    );
}
