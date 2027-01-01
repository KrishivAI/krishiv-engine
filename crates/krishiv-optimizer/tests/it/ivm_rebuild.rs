// SPDX-License-Identifier: Apache-2.0
//! `ivm::state_is_rebuildable` (design `0.4-ivm-fallbacks.md` §3): which operators may get their lost state again
//! from the sources, one query per rule.

use krishiv_optimizer::ivm::{IvmOptions, Rewrite, incrementalize, state_is_rebuildable};

use crate::ivm_rewrite::subset;

/// Per stateful operator of `sql`'s ΔQ, from the root down, its name and whether its state may be rebuilt.
fn operators(sql: &str, options: &IvmOptions) -> Vec<(&'static str, bool)> {
    let rewritten =
        incrementalize(&subset(sql), options).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    let Rewrite::Incremental(plan) = rewritten else {
        panic!("{sql}: {rewritten:?}");
    };
    let mut found = Vec::new();
    plan.delta().walk(&mut |node| {
        if node.op().is_stateful() {
            found.push((node.op().name(), state_is_rebuildable(node)));
        }
    });
    found
}

fn check(cases: &[&str], expected: bool) {
    let mut wrong = Vec::new();
    for sql in cases {
        let found = operators(sql, &IvmOptions::default());
        if found.first().is_none_or(|(_, can)| *can != expected) {
            wrong.push(format!("{sql}: {found:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn exact_operators_may_be_rebuilt() {
    check(
        &[
            "SELECT DISTINCT i, s FROM n",
            "SELECT i, count(*), sum(l), avg(dc) FROM n GROUP BY i",
            "SELECT i, sum(l) FILTER (WHERE l > 0) FROM n GROUP BY i",
            "SELECT i, count(DISTINCT s), min(l), max(s) FROM n GROUP BY i",
            "SELECT i, bit_xor(l), bool_and(l > 0) FROM n GROUP BY i",
            "SELECT t.a, u.d FROM t JOIN u ON t.a = u.a",
            "SELECT t.a, u.d FROM t LEFT JOIN u ON t.a = u.a",
            "SELECT t.a, u.d FROM t JOIN u ON t.a > u.a",
        ],
        true,
    );
}

#[test]
fn order_dependent_state_is_not_rebuilt() {
    check(
        &[
            // Folds in floating point, by themselves or beside an exact aggregate.
            "SELECT i, stddev(d) FROM n GROUP BY i",
            "SELECT i, count(*), stddev(l) FROM n GROUP BY i",
            // The first value to come, and ties.
            "SELECT i, first(s) FROM n GROUP BY i",
            "SELECT i, collect_list(s) FROM n GROUP BY i",
            "SELECT i, min(l), max_by(s, l) FROM n GROUP BY i",
            "SELECT a, c FROM t ORDER BY c DESC LIMIT 3",
            "SELECT a, row_number() OVER (PARTITION BY a ORDER BY b) AS r FROM t",
            "SELECT * FROM t ASOF JOIN u MATCH_CONDITION (t.a >= u.a) ON t.b = u.d",
            // -0.0 and 0.0 are equal, as are two spellings under a collation.
            "SELECT i, min(d) FROM n GROUP BY i",
            "SELECT i, max(s COLLATE UTF8_LCASE) FROM n GROUP BY i",
            "SELECT s COLLATE UTF8_LCASE AS k, count(*) FROM n GROUP BY 1",
            "SELECT DISTINCT s COLLATE UTF8_LCASE AS k FROM n",
            // Exact, but not on the list.
            "SELECT i, sum(d) FROM n GROUP BY i",
            "SELECT i, avg(l) FROM n GROUP BY i",
            "SELECT i, median(l) FROM n GROUP BY i",
        ],
        false,
    );
}

/// What is below an operator counts, what is above it does not.
#[test]
fn an_operator_answers_for_its_own_inputs() {
    let above = "SELECT i, sum(x) FROM (SELECT i, l, sum(dc) AS x FROM n GROUP BY i, l) GROUP BY i";
    let found = operators(above, &IvmOptions::default());
    assert_eq!(found, [("IncAggregate", true), ("IncAggregate", true)]);

    let float_above =
        "SELECT i, stddev(x) FROM (SELECT i, l, count(*) AS x FROM n GROUP BY i, l) GROUP BY i";
    let found = operators(float_above, &IvmOptions::default());
    assert_eq!(found, [("RecomputeGroups", false), ("IncAggregate", true)]);

    let float_below =
        "SELECT x, count(*) FROM (SELECT i, stddev(d) AS x FROM n GROUP BY i) GROUP BY x";
    let found = operators(float_below, &IvmOptions::default());
    assert_eq!(found, [("IncAggregate", false), ("RecomputeGroups", false)]);
}

/// Only the arrangement over the side with the float sum is refused, and the join that reads it.
#[test]
fn one_side_of_a_join_may_be_rebuilt() {
    let sql =
        "SELECT t.a, x.s FROM t JOIN (SELECT i, sum(d) AS s FROM n GROUP BY i) x ON t.a = x.i";
    let found = operators(sql, &IvmOptions::default());
    let arranged: Vec<bool> = found
        .iter()
        .filter(|(name, _)| *name == "Arrange")
        .map(|(_, can)| *can)
        .collect();
    assert_eq!(arranged.len(), 2, "{found:?}");
    assert!(
        arranged.contains(&true) && arranged.contains(&false),
        "{found:?}"
    );
}

/// A declared key lets a view hold a value that no second run gives again.
#[test]
fn a_non_deterministic_column_is_not_rebuilt() {
    let options = IvmOptions::default().with_primary_key(vec![0]);
    let exact = "SELECT i, count(*) AS c FROM n GROUP BY i";
    assert_eq!(
        operators(exact, &options),
        [("ServeIndex", true), ("IncAggregate", true)]
    );
    let random = "SELECT i, count(*) AS c, rand() AS r FROM n GROUP BY i";
    let found = operators(random, &options);
    assert_eq!(found.first(), Some(&("ServeIndex", false)), "{found:?}");
}
