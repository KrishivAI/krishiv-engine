// SPDX-License-Identifier: Apache-2.0
//! `delta_grammar`: the Delta statements `VACUUM`, `DESCRIBE HISTORY` and
//! `DESCRIBE DETAIL` as delta-spark 4.4.1's `DeltaSqlBase.g4` parses them
//! (D1 part A; list in `krishiv-internal/ops/briefs/0.4-delta/d1-grammar-tests.md`).
//!
//! qa-1 wrote the cases from the list before the parser; `render` is the one function that
//! names AST fields. Cases whose message or class needs the D1 §6 Spark run (`[run]` in the
//! list) are `#[ignore]`.
#![expect(clippy::panic, reason = "test code")]

use krishiv_sql::ast::{DdlName, DeltaCommand, DeltaTarget, Statement, VacuumInventory};
use krishiv_sql::{DELTA_EXTENSION, ParserOptions, delta_grammar_on, parse_statement};

fn target(t: &DeltaTarget) -> String {
    match t {
        DeltaTarget::Path { path, .. } => format!("path({path})"),
        DeltaTarget::Table(DdlName::Parts(n)) => format!(
            "table({})",
            n.parts
                .iter()
                .map(|p| p.value.as_str())
                .collect::<Vec<_>>()
                .join(".")
        ),
        DeltaTarget::Table(other) => panic!("{other:?}"),
    }
}

/// One line per command: `VACUUM table(db.t) kind=- inv=- retain=- dry=false`,
/// `HISTORY table(t) limit=-`, `DETAIL table(t)`.
fn render(s: &Statement) -> String {
    let Statement::DeltaCommand(c) = s else {
        return "not-delta".to_string();
    };
    match c {
        DeltaCommand::Vacuum(v) => format!(
            "VACUUM {} kind={} inv={} retain={} dry={}",
            target(&v.target),
            v.kind
                .map_or("-".into(), |k| format!("{k:?}").to_lowercase()),
            match &v.inventory {
                None => "-".to_owned(),
                Some(VacuumInventory::Table(DdlName::Parts(n))) => {
                    n.parts
                        .iter()
                        .map(|p| p.value.as_str())
                        .collect::<Vec<_>>()
                        .join(".")
                }
                Some(VacuumInventory::Table(other)) => panic!("{other:?}"),
                Some(VacuumInventory::Query { text, .. }) => format!("({text})"),
            },
            v.retain.as_ref().map_or("-".into(), |r| format!(
                "{}={}",
                r.text,
                r.hours().map_or("?".into(), |h| h.to_string())
            )),
            v.dry_run
        ),
        DeltaCommand::DescribeHistory {
            target: t, limit, ..
        } => {
            format!(
                "HISTORY {} limit={}",
                target(t),
                limit.map_or("-".into(), |l| l.to_string())
            )
        }
        DeltaCommand::DescribeDetail { target: t, .. } => format!("DETAIL {}", target(t)),
        _ => "other-delta".to_string(),
    }
}

fn delta_on() -> ParserOptions {
    ParserOptions {
        delta_grammar: true,
        ..ParserOptions::default()
    }
}

fn show(r: Result<Statement, krishiv_sql::ParseError>) -> String {
    match r {
        Ok(s) => render(&s),
        Err(e) => format!("err {} at {}", e.error.error_class().name(), e.span.start),
    }
}

/// Parse with the Delta grammar on and render, or the error class and position.
fn on(sql: &str) -> String {
    show(parse_statement(sql, &delta_on()))
}

/// The result with the Delta grammar off (Spark's parser alone): what a fall-back statement must
/// equal, error class and position included.
fn off(sql: &str) -> String {
    show(parse_statement(sql, &ParserOptions::default()))
}

fn assert_ast(rows: &[(&str, &str)]) {
    for (sql, want) in rows {
        assert_eq!(on(sql), *want, "{sql}");
    }
}

fn is_delta(s: &str) -> bool {
    s.starts_with("VACUUM") || s.starts_with("HISTORY") || s.starts_with("DETAIL")
}

/// Delta on and Delta off give the same statement or the same error, field for field.
fn assert_same(sql: &str) {
    let with_delta = parse_statement(sql, &delta_on());
    let spark_only = parse_statement(sql, &ParserOptions::default());
    assert_eq!(
        format!("{with_delta:?}"),
        format!("{spark_only:?}"),
        "{sql}"
    );
}

fn assert_fall(sqls: &[&str]) {
    for sql in sqls {
        assert_same(sql);
        let got = on(sql);
        assert!(!is_delta(&got), "{sql}: {got}");
    }
}

#[test]
fn the_gate_follows_the_build_and_spark_sql_extensions() {
    assert!(delta_grammar_on(true, None));
    assert!(delta_grammar_on(true, Some(DELTA_EXTENSION)));
    assert!(delta_grammar_on(
        true,
        Some(&format!("a.B, {DELTA_EXTENSION} ,c.D"))
    ));
    assert!(!delta_grammar_on(true, Some("")));
    assert!(!delta_grammar_on(true, Some("org.example.Other")));
    assert!(!delta_grammar_on(false, None));
    assert!(!delta_grammar_on(false, Some(DELTA_EXTENSION)));
    // Off: every statement is Spark's.
    assert!(!is_delta(&off("VACUUM t")));
    assert!(!is_delta(&off("DESCRIBE HISTORY t")));
}

fn perms(items: &[&str]) -> Vec<Vec<String>> {
    fn go(rest: &mut Vec<String>, cur: usize, out: &mut Vec<Vec<String>>) {
        if cur == rest.len() {
            out.push(rest.clone());
            return;
        }
        for i in cur..rest.len() {
            rest.swap(cur, i);
            go(rest, cur + 1, out);
            rest.swap(cur, i);
        }
    }
    let mut v: Vec<String> = items.iter().map(|s| (*s).to_string()).collect();
    let mut out = Vec::new();
    go(&mut v, 0, &mut out);
    out
}

#[test]
fn t1_t5_targets() {
    assert_ast(&[
        (
            "VACUUM t",
            "VACUUM table(t) kind=- inv=- retain=- dry=false",
        ),
        (
            "VACUUM db.t",
            "VACUUM table(db.t) kind=- inv=- retain=- dry=false",
        ),
        (
            "VACUUM cat.db.t",
            "VACUUM table(cat.db.t) kind=- inv=- retain=- dry=false",
        ),
        (
            "VACUUM '/tmp/t'",
            "VACUUM path(/tmp/t) kind=- inv=- retain=- dry=false",
        ),
        (
            "VACUUM \"/tmp/t\"",
            "VACUUM path(/tmp/t) kind=- inv=- retain=- dry=false",
        ),
        (
            "VACUUM '/tmp' '/t'",
            "VACUUM path(/tmp/t) kind=- inv=- retain=- dry=false",
        ),
        (
            "VACUUM delta.`/tmp/t`",
            "VACUUM table(delta./tmp/t) kind=- inv=- retain=- dry=false",
        ),
        (
            "VACUUM `a``b`",
            "VACUUM table(a`b) kind=- inv=- retain=- dry=false",
        ),
        ("DESCRIBE DETAIL cat.db.t", "DETAIL table(cat.db.t)"),
        ("DESCRIBE HISTORY '/tmp/t'", "HISTORY path(/tmp/t) limit=-"),
    ]);
    for t in [
        "123_",
        "1a.123_",
        "a.123A",
        "a.123E3_column",
        "a.123D_column",
        "a.123BD_column",
    ] {
        assert!(
            on(&format!("VACUUM {t}")).starts_with("VACUUM table("),
            "{t}"
        );
    }
}

#[test]
fn t2_four_part_target_is_a_delta_error() {
    for head in ["VACUUM", "DESCRIBE DETAIL", "DESCRIBE HISTORY"] {
        let got = on(&format!("{head} a.b.c.d"));
        assert!(
            got.starts_with("err DELTA_PARSING_ILLEGAL_TABLE_NAME at "),
            "{head}: {got}"
        );
    }
}

#[test]
fn t9_t11_keyword_targets() {
    // Not in Delta's nonReserved: the statement falls back.
    for k in [
        "history",
        "db.history",
        "true",
        "null",
        "version",
        "timestamp",
        "where",
    ] {
        assert_fall(&[&format!("VACUUM {k}")]);
    }
    // In nonReserved: a table.
    for k in ["detail", "vacuum", "limit", "dry", "lite", "full", "table"] {
        assert!(
            on(&format!("VACUUM {k}")).starts_with("VACUUM table("),
            "{k}"
        );
    }
    assert_eq!(
        on("VACUUM `history`"),
        "VACUUM table(history) kind=- inv=- retain=- dry=false"
    );
}

#[test]
fn v2_modifiers_one_each() {
    assert_ast(&[
        (
            "VACUUM t LITE",
            "VACUUM table(t) kind=lite inv=- retain=- dry=false",
        ),
        (
            "VACUUM t FULL",
            "VACUUM table(t) kind=full inv=- retain=- dry=false",
        ),
        (
            "VACUUM t RETAIN 168 HOURS",
            "VACUUM table(t) kind=- inv=- retain=168=168 dry=false",
        ),
        (
            "VACUUM t DRY RUN",
            "VACUUM table(t) kind=- inv=- retain=- dry=true",
        ),
        (
            "vacuum t full dry run",
            "VACUUM table(t) kind=full inv=- retain=- dry=true",
        ),
    ]);
}

#[test]
fn v3_lite_with_inventory_in_any_order_is_refused() {
    for p in perms(&["LITE", "USING INVENTORY i", "RETAIN 1 HOURS", "DRY RUN"]) {
        let sql = format!("VACUUM t {}", p.join(" "));
        // The message waits on the Spark run (V3 [run]).
        assert_eq!(on(&sql), "err _LEGACY_ERROR_TEMP_0035 at 9", "{sql}");
    }
}

#[test]
fn v4_full_with_inventory_is_order_independent() {
    let mut seen = std::collections::BTreeSet::new();
    for p in perms(&["FULL", "USING INVENTORY i", "RETAIN 1 HOURS", "DRY RUN"]) {
        seen.insert(on(&format!("VACUUM t {}", p.join(" "))));
    }
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert!(
        seen.iter()
            .next()
            .is_some_and(|s| s.starts_with("VACUUM table(t) kind=full inv=i"))
    );
}

#[test]
fn v5_v6_duplicates_are_delta_errors() {
    for sql in [
        "VACUUM t LITE LITE",
        "VACUUM t FULL FULL",
        "VACUUM t LITE FULL",
        "VACUUM t RETAIN 1 HOURS RETAIN 2 HOURS",
        "VACUUM t DRY RUN DRY RUN",
        "VACUUM t USING INVENTORY a USING INVENTORY b",
    ] {
        assert_eq!(on(sql), "err DUPLICATE_CLAUSES at 9", "{sql}");
    }
}

#[test]
fn v7_first_check_wins() {
    // The LITE/FULL duplicate is reported before a DRY RUN duplicate.
    assert_eq!(
        on("VACUUM t LITE FULL DRY RUN DRY RUN"),
        on("VACUUM t LITE FULL")
    );
}

#[test]
fn v8_inventory_keeps_raw_text() {
    assert_ast(&[
        (
            "VACUUM t USING INVENTORY db.inv",
            "VACUUM table(t) kind=- inv=db.inv retain=- dry=false",
        ),
        (
            "VACUUM t USING INVENTORY (SELECT path FROM x)",
            "VACUUM table(t) kind=- inv=(SELECT path FROM x) retain=- dry=false",
        ),
        (
            "VACUUM t USING INVENTORY (SELECT  Path FROM (SELECT 1) DRY RUN) DRY RUN",
            "VACUUM table(t) kind=- inv=(SELECT  Path FROM (SELECT 1) DRY RUN) retain=- dry=true",
        ),
    ]);
}

#[test]
fn v9_v11_fall_back() {
    assert_fall(&[
        "VACUUM t DRY",
        "VACUUM t RUN",
        "VACUUM t RETAIN HOURS",
        "VACUUM t RETAIN 1",
        "VACUUM t USING INVENTORY",
        "VACUUM t USING i",
        "VACUUM t LITE x",
        "VACUUM t x",
        "VACUUM",
        "VACUUM t, u",
    ]);
}

#[test]
fn n1_n2_numbers() {
    for (lit, v) in [
        ("0", "0"),
        ("168", "168"),
        ("1.5", "1.5"),
        (".5", "0.5"),
        ("5.", "5"),
        ("1e3", "1000"),
        ("1E-3", "0.001"),
        ("10D", "10"),
        ("1.5d", "1.5"),
    ] {
        assert_eq!(
            on(&format!("VACUUM t RETAIN {lit} HOURS")),
            format!("VACUUM table(t) kind=- inv=- retain={lit}={v} dry=false"),
            "{lit}"
        );
    }
    assert_eq!(
        on("VACUUM t RETAIN -1 HOURS"),
        "VACUUM table(t) kind=- inv=- retain=-1=-1 dry=false"
    );
    assert_eq!(
        on("VACUUM t RETAIN - 1 HOURS"),
        "VACUUM table(t) kind=- inv=- retain=-1=-1 dry=false"
    );
}

#[test]
fn n4_non_numbers_fall_back() {
    assert_fall(&[
        "VACUUM t RETAIN 10F HOURS",
        "VACUUM t RETAIN +1 HOURS",
        "VACUUM t RETAIN '1' HOURS",
        "VACUUM t RETAIN 1+1 HOURS",
        "VACUUM t RETAIN 1_000 HOURS",
        "VACUUM t RETAIN 0x10 HOURS",
    ]);
}

#[test]
#[ignore = "waits on the D1 §6 Spark run (N3: toDouble errors)"]
fn n3_suffixed_integers_error() {
    for lit in ["10L", "10S", "10Y", "1BD"] {
        assert!(
            on(&format!("VACUUM t RETAIN {lit} HOURS")).starts_with("err "),
            "{lit}"
        );
    }
}

#[test]
fn d1_d2_describe_forms() {
    assert_ast(&[
        ("DESC DETAIL t", "DETAIL table(t)"),
        ("DESCRIBE DETAIL t", "DETAIL table(t)"),
        ("desc history t", "HISTORY table(t) limit=-"),
        ("DESCRIBE HISTORY t LIMIT 0", "HISTORY table(t) limit=0"),
        ("DESCRIBE HISTORY t LIMIT 10", "HISTORY table(t) limit=10"),
        // D8: the changed meaning (a table named `c` described with the keyword `history`).
        ("DESCRIBE history c", "HISTORY table(c) limit=-"),
        ("DESC detail c", "DETAIL table(c)"),
    ]);
}

#[test]
#[ignore = "waits on the D1 §6 Spark run (D3: toInt error)"]
fn d3_limit_overflow_errors() {
    assert!(on("DESCRIBE HISTORY t LIMIT 99999999999").starts_with("err "));
}

#[test]
fn d4_d7_d9_fall_back() {
    assert_fall(&[
        "DESCRIBE HISTORY t LIMIT -1",
        "DESCRIBE HISTORY t LIMIT 1L",
        "DESCRIBE HISTORY t LIMIT",
        "DESCRIBE HISTORY t LIMIT 1 LIMIT 2",
        "DESCRIBE DETAIL t LIMIT 1",
        "DESCRIBE TABLE DETAIL t",
        "DESCRIBE EXTENDED HISTORY t",
        "DESCRIBE HISTORY",
        "DESC DETAIL",
        "DESCRIBE history.t",
        "DESCRIBE detail.t",
        "DESCRIBE history c d",
    ]);
}

#[test]
fn s1_s2_shell() {
    for sql in [
        "VACUUM t;",
        "VACUUM t;;;",
        "-- c\nVACUUM /* x */ t -- y\n DRY /* z */ RUN",
    ] {
        assert!(on(sql).starts_with("VACUUM table(t)"), "{sql}: {}", on(sql));
    }
}

#[test]
fn s5_s6_not_delta_statements() {
    assert_fall(&["EXPLAIN VACUUM t", "SELECT * FROM (VACUUM t)"]);
    assert_eq!(on("SELECT vacuum, history, detail FROM t"), "not-delta");
}

#[test]
fn s7_fall_back_positions_equal_grammar_off() {
    // A multi-line statement whose error sits on line 3.
    let sql = "VACUUM t\n  DRY\n  RUN RUN x";
    assert_eq!(on(sql), off(sql));
}

#[test]
fn other_statements_are_unchanged() {
    for sql in [
        "SELECT 1",
        "SHOW TABLES",
        "CREATE TABLE t (a INT)",
        "DESCRIBE t",
        "DESC EXTENDED t",
    ] {
        assert_same(sql);
        assert!(!is_delta(&on(sql)), "{sql}");
    }
}

#[test]
fn lexer_edges() {
    assert_ast(&[
        (
            "VACUUM 'a\\'b'",
            "VACUUM path(a'b) kind=- inv=- retain=- dry=false",
        ),
        (
            "VACUUM t RETAIN 1.5D HOURS",
            "VACUUM table(t) kind=- inv=- retain=1.5D=1.5 dry=false",
        ),
        (
            "VACUUM t RETAIN .5d HOURS",
            "VACUUM table(t) kind=- inv=- retain=.5d=0.5 dry=false",
        ),
        (
            "VACUUM t RETAIN 5.E2 HOURS",
            "VACUUM table(t) kind=- inv=- retain=5.E2=500 dry=false",
        ),
        // `(` and `)` are in Delta's `nonReserved`: a table named `(`.
        (
            "VACUUM ( DRY RUN",
            "VACUUM table(() kind=- inv=- retain=- dry=true",
        ),
        (
            "VACUUM t USING INVENTORY (x)",
            "VACUUM table(t) kind=- inv=(x) retain=- dry=false",
        ),
        (
            "VACUUM t USING INVENTORY (a) FULL",
            "VACUUM table(t) kind=full inv=(a) retain=- dry=false",
        ),
        ("DESCRIBE HISTORY t LIMIT 007", "HISTORY table(t) limit=7"),
    ]);
    assert_fall(&[
        "VACUUM 'abc",
        "VACUUM t /* x",
        "VACUUM `t",
        "VACUUM t RETAIN 2.3W HOURS",
        "VACUUM t\u{e4}",
        "VACUUM t !",
    ]);
    assert!(
        on("VACUUM t USING INVENTORY a.b.c.d").starts_with("err DELTA_PARSING_ILLEGAL_TABLE_NAME"),
        "{}",
        on("VACUUM t USING INVENTORY a.b.c.d")
    );
    assert_eq!(
        on("VACUUM t LITE USING INVENTORY i"),
        "err _LEGACY_ERROR_TEMP_0035 at 9",
        "the error stands at the first modifier"
    );
    assert_eq!(on("VACUUM t DRY RUN DRY RUN"), "err DUPLICATE_CLAUSES at 9");
}

/// Delta's lexer does not nest comments and Spark's does, so one text is two statements: delta-spark
/// runs the Delta one. Who classifies a statement must read it with the options that run it.
#[test]
fn a_nested_comment_hides_the_statement_from_one_grammar_only() {
    let sql = "/* /* */ VACUUM t --*/ SELECT 1";
    assert_eq!(on(sql), "VACUUM table(t) kind=- inv=- retain=- dry=false");
    assert_eq!(off(sql), "not-delta");
}

#[test]
fn a_long_modifier_list_does_not_recurse() {
    let sql = format!("VACUUM t {}", "USING INVENTORY (x) ".repeat(20_000));
    assert_eq!(on(&sql), "err DUPLICATE_CLAUSES at 9");
}
