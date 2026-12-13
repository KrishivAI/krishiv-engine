// SPDX-License-Identifier: Apache-2.0
//! `EXPLAIN INCREMENTAL` (P4-T046, shell): the parse, the fixed sections and the two lints.

use krishiv_sql::ast::{ExplainMode, Statement};
use krishiv_sql::explain_incremental::{
    IncrementalExplain, JoinKey, SECTIONS, lint_all_columns_key, lint_implicit_cast_join_keys,
};
use krishiv_sql::{ParserOptions, StatementClass, classify, parse_statement};

fn strings(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| (*s).to_owned()).collect()
}

#[test]
fn explain_incremental_parses() {
    for sql in [
        "EXPLAIN INCREMENTAL SELECT a, count(*) FROM t GROUP BY a",
        "explain incremental select 1;",
        "EXPLAIN INCREMENTAL CREATE MATERIALIZED VIEW v REFRESH MANUAL AS SELECT 1",
    ] {
        let st = parse_statement(sql, &ParserOptions::default())
            .unwrap_or_else(|e| panic!("{sql}: {}", e.error));
        let Statement::Explain(e) = &st else {
            panic!("{sql}: {st:?}")
        };
        assert_eq!(e.mode, ExplainMode::Incremental, "{sql}");
        // It only shows a plan: a read, and it names no target.
        assert_eq!(classify(&st), StatementClass::Read);
    }
    // Spark's EXPLAIN forms are unchanged.
    let st = parse_statement("EXPLAIN EXTENDED SELECT 1", &ParserOptions::default()).unwrap();
    assert!(matches!(&st, Statement::Explain(e) if e.mode == ExplainMode::Extended));
}

#[test]
fn explain_incremental_sections_are_fixed() {
    let text = IncrementalExplain::shell().render();
    let headings: Vec<&str> = text.lines().filter(|l| l.starts_with("== ")).collect();
    assert_eq!(headings, SECTIONS);
    assert!(text.contains("not available"));
    // No lint ran: that is not "none found".
    assert!(text.ends_with("== Lints ==\n(not evaluated: no lint runs in this build, so an empty list does not mean the view is clean)\n"));
    assert!(!text.contains("(none)"));
    let evaluated = IncrementalExplain::with_lints(Vec::new()).render();
    assert!(evaluated.ends_with("== Lints ==\n(none)\n"));
}

#[test]
fn explain_render_lists_every_filled_section() {
    let e = IncrementalExplain {
        plan: strings(&["Integrate(Delta(t))"]),
        state: strings(&["Aggregate: 1 key"]),
        reasons: strings(&["fp_sum"]),
        annotations: strings(&["recompute_touched_groups(a)"]),
        lints: Some(lint_implicit_cast_join_keys(&[JoinKey {
            left: "a".into(),
            left_type: "INT".into(),
            right: "b".into(),
            right_type: "BIGINT".into(),
        }])),
    };
    let text = e.render();
    for want in [
        "Integrate(Delta(t))",
        "Aggregate: 1 key",
        "fp_sum",
        "recompute_touched_groups(a)",
        "IMPLICIT_CAST_JOIN_KEY",
    ] {
        assert!(text.contains(want), "{want}\n{text}");
    }
    assert!(!text.contains("not available"));
}

#[test]
fn explain_lint_all_columns_key_no_pk() {
    let out = strings(&["a", "B"]);
    let lint = lint_all_columns_key(&out, &strings(&["A", "b"]), &[]).expect("lint");
    assert_eq!(lint.code, "ALL_COLUMNS_KEY_NO_PRIMARY_KEY");
    // A declared key, a narrower key or no output columns: nothing to report.
    assert!(lint_all_columns_key(&out, &strings(&["a", "b"]), &strings(&["a"])).is_none());
    assert!(lint_all_columns_key(&out, &strings(&["a"]), &[]).is_none());
    assert!(lint_all_columns_key(&[], &[], &[]).is_none());
}

#[test]
fn explain_lint_implicit_cast_join_key() {
    let key = |lt: &str, rt: &str| JoinKey {
        left: "o.k".into(),
        left_type: lt.into(),
        right: "c.k".into(),
        right_type: rt.into(),
    };
    let lints = lint_implicit_cast_join_keys(&[key("INT", "BIGINT"), key("STRING", "string")]);
    assert_eq!(lints.len(), 1);
    assert_eq!(lints[0].code, "IMPLICIT_CAST_JOIN_KEY");
    assert!(lints[0].message.contains("INT with BIGINT"));
    assert!(lint_implicit_cast_join_keys(&[]).is_empty());
}
