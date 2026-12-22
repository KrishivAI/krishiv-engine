// SPDX-License-Identifier: Apache-2.0
//! Parse cost bounded by work, not by wall-clock time (`parser::work`: each
//! look at a token, plus the tokens of each remembered `CASE` tree copied),
//! for the inputs whose backtracking or look-ahead once grew faster than it
//! should. A bound on work holds on a loaded machine; a time limit does not.

use super::*;

/// The work of parsing `sql`, and its token count.
fn work(sql: &str) -> (usize, usize) {
    let _ = parser::work::take();
    let _ = parser::parse_query(sql, ParserOptions::default());
    let work = parser::work::take();
    let toks = tokenize(sql).iter().filter(|t| !t.kind.is_trivia()).count();
    (work, toks)
}

/// A flat chain `case + 1 > 0 OR ...` with a `WHEN` after it: each `case`
/// is read speculatively as a `CASE` whose operand is the rest of the chain,
/// as ANTLR's prediction reads it, so the work is quadratic (about 3.5
/// toks^2). Copying each later `CASE`'s remembered tree into every earlier
/// reading made it cubic (300 terms: about 10^8 tokens copied, 24 s in a
/// debug build, against 2 s now).
#[test]
fn a_flat_case_chain_costs_at_most_quadratic_work() {
    let chain = vec!["case + 1 > 0"; 300].join(" OR ");
    let sql = format!("SELECT 1 FROM t WHERE {chain} OR CASE WHEN a THEN true END");
    let (work, toks) = work(&sql);
    assert!(work <= 6 * toks * toks, "work {work} for {toks} tokens");
}

/// Chains and lists of `case` and `NOT end` are read once (about 30-45
/// looks per token): the rescans they once did were 10^9 to 10^10 looks.
#[test]
fn case_and_not_chains_cost_linear_work() {
    let terms = vec!["case"; 256].join(" - ");
    let cols = vec!["case"; 100_000].join(", ");
    let not_end = vec!["NOT end = 1"; 60_000].join(" OR ");
    for sql in [
        format!("SELECT transform(array(1), case -> {terms})"),
        format!("SELECT x FROM t WHERE {terms} > 0"),
        format!("SELECT {cols} FROM t"),
        format!("SELECT CASE WHEN true THEN {not_end} END FROM t"),
    ] {
        let (work, toks) = work(&sql);
        assert!(
            work <= 100 * toks,
            "{}: work {work} for {toks} tokens",
            &sql[..40]
        );
    }
}

/// Nested `CASE WHEN -` re-reads each level's inner ones once more:
/// quadratic in the nesting (about toks^2 / 4), which `MAX_DEPTH` caps.
#[test]
fn nested_case_when_costs_at_most_quadratic_work() {
    let sql = format!("SELECT {}1", "CASE WHEN - ".repeat(64));
    let (work, toks) = work(&sql);
    assert!(work <= toks * toks / 2, "work {work} for {toks} tokens");
}
