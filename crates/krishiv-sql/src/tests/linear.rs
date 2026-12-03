// SPDX-License-Identifier: Apache-2.0
//! Statements that once parsed in more than linear time, bounded by the
//! parser's work count ([`parser::WORK`]: token looks plus the tokens of
//! `CASE` trees copied out of the memo) per token of the statement. A work
//! bound holds on a loaded machine, where a wall-clock bound fails.

use super::*;

/// Parses `sql` and returns its work per token, with what it parsed to.
fn work_per_token(sql: &str) -> (f64, Result<ast::Query, ParseError>) {
    let tokens = tokenize(sql).len();
    parser::WORK.with(|w| w.set(0));
    let parsed = parse_query(sql, &ParserOptions::default());
    let work = parser::WORK.with(std::cell::Cell::get);
    // A count of zero would mean the work went uncounted (a parse on a
    // thread that does not hand its count back) and the bound says nothing.
    assert!(work > 0, "{}: no work counted", &sql[..40]);
    #[expect(clippy::cast_precision_loss, reason = "a ratio of two counts")]
    let ratio = work as f64 / tokens as f64;
    (ratio, parsed)
}

/// The most work per token a linear parse here takes, with room for the
/// parser to grow: each regression these tests guard took thousands of
/// times more.
const BOUND: f64 = 500.0;

/// A flat `OR` chain of `case + 1 > 0` before a `CASE WHEN`: each `case` is
/// read speculatively; a reading that reaches the depth cap falls back to the
/// column (Codex on #761, round 2). Each term's `CASE` reading re-reads the
/// rest of the chain with the later terms as columns, so the work is
/// quadratic (about 21 looks per token and term). Copying the memoized tree on
/// each memo hit that leaves the enclosing `CASE` part open made it cubic (9.5 s
/// alone at 300 terms, past 30 s under load: 35,776 looks per token, three
/// times this bound); the hit is now decided from the memo's end position.
#[test]
fn case_chains_before_a_when_parse_in_quadratic_time() {
    let n = 300;
    let chain = vec!["case + 1 > 0"; n].join(" OR ");
    let sql = format!("SELECT 1 FROM t WHERE {chain} OR CASE WHEN a THEN true END");
    let (ratio, parsed) = work_per_token(&sql);
    assert!(parsed.is_ok(), "{:?}", parsed.err());
    #[expect(clippy::cast_precision_loss, reason = "a small count")]
    let bound = 40.0 * n as f64;
    assert!(ratio < bound, "{ratio:.0} looks per token");
}

/// A `CASE` that may be a column is read once per position: a long chain of
/// them parses in linear time (each try of the `CASE` reading used to
/// re-read every later one, doubling the time per term).
#[test]
fn chains_of_case_columns_parse_in_linear_time() {
    let terms = vec!["case"; 256].join(" - ");
    for sql in [
        format!("SELECT transform(array(1), case -> {terms})"),
        format!("SELECT x FROM t WHERE {terms} > 0"),
        format!("SELECT {}1", "CASE WHEN - ".repeat(64)),
    ] {
        let (ratio, _) = work_per_token(&sql);
        assert!(ratio < BOUND, "{}: {ratio:.0} looks per token", &sql[..40]);
    }
}

/// Whether a `WHEN` follows a `case` comes from a table built once per
/// statement: a wide projection of `case` columns parses in linear time
/// (Codex on #761: each column rescanned the rest of the statement).
#[test]
fn wide_projections_of_case_columns_parse_in_linear_time() {
    let cols = vec!["case"; 100_000].join(", ");
    let (ratio, parsed) = work_per_token(&format!("SELECT {cols} FROM t"));
    assert!(parsed.is_ok(), "{:?}", parsed.err());
    assert!(ratio < BOUND, "{ratio:.0} looks per token");
}

/// The closers ahead of a `NOT` come from a table built once per statement:
/// a long `OR` chain of `NOT end = 1` inside a `CASE` parses in linear time
/// (each `NOT` rescanned the part from its start and the rest of the
/// statement).
#[test]
fn not_closer_chains_parse_in_linear_time() {
    let chain = vec!["NOT end = 1"; 60_000].join(" OR ");
    let sql = format!("SELECT CASE WHEN true THEN {chain} END FROM t");
    let (ratio, parsed) = work_per_token(&sql);
    assert!(parsed.is_ok(), "{:?}", parsed.err());
    assert!(ratio < BOUND, "{ratio:.0} looks per token");
}
