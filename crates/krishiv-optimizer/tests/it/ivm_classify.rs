// SPDX-License-Identifier: Apache-2.0
//! `ivm::classify` over a corpus of reason queries: one query per row of the operator rule table
//! (design `0.4-M1-incrementalization.md` §2), each with the classification it must get.

use krishiv_optimizer::ivm::{Classification, classify};
use krishiv_plan::ivm::reason::Retention;

use crate::support;

/// What a query classifies as: `Full(<reason as_str>)`, or incremental with its annotations
/// (`as_str` of each, in order).
fn class(sql: &str) -> String {
    let plan = crate::as_of::resolve(sql);
    match classify(&plan) {
        Classification::Full(reason) => format!("full: {reason}"),
        Classification::Incremental {
            annotations,
            retention,
        } => {
            assert_eq!(retention, Retention::Unbounded, "{sql}");
            let notes: Vec<String> = annotations
                .iter()
                .map(|a| a.annotation.to_string())
                .collect();
            format!("incremental [{}]", notes.join(", "))
        }
    }
}

const INCREMENTAL: &str = "incremental []";

/// The corpus: `(query, expected class)`.
const CORPUS: &[(&str, &str)] = &[
    // Linear operators.
    ("SELECT a, c FROM t WHERE a > 1", INCREMENTAL),
    ("SELECT a, c + 1 AS c1 FROM t", INCREMENTAL),
    ("SELECT a, c FROM t ORDER BY a", INCREMENTAL),
    ("SELECT a FROM t UNION ALL SELECT a FROM u", INCREMENTAL),
    ("SELECT a, explode(array(c, c)) FROM t", INCREMENTAL),
    // Constant relations: their rows at epoch 0, no change after.
    ("SELECT 1 AS one", INCREMENTAL),
    ("SELECT a FROM t UNION ALL VALUES (1)", INCREMENTAL),
    ("SELECT id FROM range(3)", INCREMENTAL),
    (
        "SELECT a, b, sum(c) FROM t GROUP BY ROLLUP (a, b)",
        INCREMENTAL,
    ),
    // Distinct.
    ("SELECT DISTINCT a FROM t", INCREMENTAL),
    ("SELECT a FROM t UNION SELECT a FROM u", INCREMENTAL),
    // Inner equi-joins: ON, USING, a comma join's WHERE, three inputs.
    ("SELECT t.a, d FROM t JOIN u ON t.a = u.a", INCREMENTAL),
    ("SELECT a, b, d FROM t JOIN u USING (a)", INCREMENTAL),
    (
        "SELECT t.a, d FROM t, u WHERE t.a = u.a AND c > 0",
        INCREMENTAL,
    ),
    (
        "SELECT n_name, count(*) FROM orders, customer, nation \
         WHERE o_custkey = c_custkey AND c_nationkey = n_nationkey GROUP BY n_name",
        INCREMENTAL,
    ),
    (
        "SELECT t.a FROM t JOIN u ON t.a = u.a AND t.c > length(u.d)",
        INCREMENTAL,
    ),
    // Invertible aggregates.
    (
        "SELECT a, count(*), sum(c), avg(c) FROM t GROUP BY a",
        INCREMENTAL,
    ),
    ("SELECT count(*) FROM t", INCREMENTAL),
    (
        "SELECT sum(dc), avg(i), count(DISTINCT s) FROM n",
        INCREMENTAL,
    ),
    (
        "SELECT a, sum(c) AS s FROM t GROUP BY a HAVING sum(c) > 1",
        INCREMENTAL,
    ),
    // Recompute-touched-groups annotations.
    (
        "SELECT i, sum(d) FROM n GROUP BY i",
        "incremental [recompute_touched_groups(float_aggregate)]",
    ),
    (
        "SELECT i, stddev(l), avg(f) FROM n GROUP BY i",
        "incremental [recompute_touched_groups(float_aggregate)]",
    ),
    (
        "SELECT i, first(s), collect_list(s) FROM n GROUP BY i",
        "incremental [recompute_touched_groups(order_dependent_aggregate)]",
    ),
    (
        "SELECT i, first(s), sum(d) FROM n GROUP BY i",
        "incremental [recompute_touched_groups(float_aggregate), \
         recompute_touched_groups(order_dependent_aggregate)]",
    ),
    // Non-linear aggregates.
    (
        "SELECT a, min(c) FROM t GROUP BY a",
        "full: non_incremental_operator(non_linear_aggregate)",
    ),
    (
        "SELECT a, max(c), sum(c) FROM t GROUP BY a",
        "full: non_incremental_operator(non_linear_aggregate)",
    ),
    (
        "SELECT percentile(c, 0.5) FROM t",
        "full: non_incremental_operator(non_linear_aggregate)",
    ),
    // Joins with no incremental rule.
    (
        "SELECT * FROM t LEFT JOIN u ON t.a = u.a",
        "full: non_incremental_operator(outer_join)",
    ),
    (
        "SELECT * FROM t FULL OUTER JOIN u ON t.a = u.a",
        "full: non_incremental_operator(outer_join)",
    ),
    (
        "SELECT * FROM t LEFT SEMI JOIN u ON t.a = u.a",
        "full: non_incremental_operator(semi_join)",
    ),
    (
        "SELECT * FROM t LEFT ANTI JOIN u ON t.a = u.a",
        "full: non_incremental_operator(anti_join)",
    ),
    (
        "SELECT * FROM t JOIN u ON t.a < u.a",
        "full: non_incremental_operator(non_equi_join)",
    ),
    (
        "SELECT * FROM t CROSS JOIN u",
        "full: non_incremental_operator(cross_join)",
    ),
    (
        "SELECT * FROM t, u",
        "full: non_incremental_operator(cross_join)",
    ),
    (
        "SELECT * FROM t ASOF JOIN u MATCH_CONDITION (t.a >= u.a) ON t.b = u.d",
        "full: non_incremental_operator(asof_join)",
    ),
    (
        "SELECT * FROM t JOIN u APPROX NEAREST 2 BY DISTANCE abs(t.a - u.a)",
        "full: non_incremental_operator(nearest_by_join)",
    ),
    (
        "WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM r WHERE x < 3) \
         SELECT * FROM r",
        "full: non_incremental_operator(recursive_cte)",
    ),
    // Subqueries: their decorrelated joins.
    (
        "SELECT a FROM t WHERE a IN (SELECT a FROM u)",
        "full: non_incremental_operator(semi_join)",
    ),
    (
        "SELECT a FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.a = t.a)",
        "full: non_incremental_operator(anti_join)",
    ),
    // A subquery inside a larger predicate: the analyzer's existence join (a semi join that
    // outputs a flag).
    (
        "SELECT a FROM t WHERE NOT (a IN (SELECT a FROM u) AND c > 0)",
        "full: non_incremental_operator(semi_join)",
    ),
    (
        "SELECT a FROM t WHERE c > (SELECT count(*) FROM u WHERE u.a = t.a)",
        "full: non_incremental_operator(outer_join)",
    ),
    (
        "SELECT a, (SELECT count(*) FROM u) FROM t",
        "full: non_incremental_operator(cross_join)",
    ),
    (
        "SELECT a FROM t INTERSECT SELECT a FROM u",
        "full: non_incremental_operator(semi_join)",
    ),
    (
        "SELECT a FROM t EXCEPT SELECT a FROM u",
        "full: non_incremental_operator(anti_join)",
    ),
    // Limits, windows.
    (
        "SELECT a FROM t LIMIT 3",
        "full: non_incremental_operator(limit)",
    ),
    (
        "SELECT a FROM t ORDER BY a LIMIT 3",
        "full: non_incremental_operator(sort_limit)",
    ),
    (
        "SELECT a, row_number() OVER (ORDER BY c) FROM t",
        "full: non_incremental_operator(window)",
    ),
    // Clock and nondeterministic expressions.
    (
        "SELECT i FROM n WHERE ts > current_timestamp() - INTERVAL 1 DAY",
        "full: non_incremental_operator(temporal_filter)",
    ),
    (
        "SELECT a, current_date() FROM t",
        "full: time_dependent_projection",
    ),
    (
        "SELECT a, rand() FROM t",
        "full: non_deterministic_expression",
    ),
    (
        "SELECT a FROM t WHERE rand() > 0.5",
        "full: non_deterministic_expression",
    ),
    // Precedence: an operator outranks a nondeterministic expression.
    (
        "SELECT rand() FROM t LEFT JOIN u ON t.a = u.a",
        "full: non_incremental_operator(outer_join)",
    ),
];

#[test]
fn corpus_classifies_by_the_rule_table() {
    let mut wrong = Vec::new();
    for (sql, want) in CORPUS {
        let got = class(sql);
        if got != *want {
            wrong.push(format!("{sql}\n  want {want}\n  got  {got}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn annotations_name_the_aggregate_node() {
    // Project(Aggregate(Scan)): the aggregate is node 1 in pre-order.
    let plan = support::resolve("SELECT i, sum(d) FROM n GROUP BY i", &support::ctx());
    let Classification::Incremental { annotations, .. } = classify(&plan) else {
        panic!("not incremental");
    };
    assert_eq!(annotations.len(), 1);
    let node = annotations[0].node;
    let mut seen = 0;
    let mut stack = vec![plan.root().as_ref()];
    let mut at = None;
    while let Some(p) = stack.pop() {
        if seen == node {
            at = Some(p);
            break;
        }
        seen += 1;
        let mut kids = Vec::new();
        p.for_each_child(&mut |c| kids.push(c.as_ref()));
        stack.extend(kids.into_iter().rev());
    }
    assert!(
        matches!(
            at.map(|p| &p.node),
            Some(krishiv_plan::PlanNode::Aggregate { .. })
        ),
        "node {node} is not the aggregate"
    );
}
