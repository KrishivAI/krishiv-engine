// SPDX-License-Identifier: Apache-2.0
//! `ivm::classify` over a corpus of reason queries: one query per row of the operator rule table
//! (design `0.4-M1-incrementalization.md` §2), each with the classification it must get.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use krishiv_common::config::Config;
use krishiv_optimizer::ivm::{
    Classification, IvmOptions, Rewrite, classify, classify_with, incrementalize,
    refresh_reasons_with,
};
use krishiv_optimizer::{
    Options, Statistics, TableStats, optimize_with_udfs, optimize_with_udfs_options,
};
use krishiv_plan::ivm::IvmOp;
use krishiv_plan::ivm::reason::{NonIncrementalOp, RefreshReason, Retention};
use krishiv_plan::{
    AttrId, BoundColumn, Expr, Literal, LogicalPlan, Plan, PlanNode, PythonEvalType, PythonUdfRef,
    ReadSource, Scan, TableArg,
};
use krishiv_types::DataType;
use krishiv_udf_sdk::UdfLibrary;

use crate::support;

/// What a query classifies as: `Full(<reason as_str>)`, or incremental with its annotations
/// (`as_str` of each, in order).
fn class(sql: &str) -> String {
    class_of(&crate::as_of::resolve(sql), sql)
}

/// [`class`] of a resolved or optimized plan.
pub(crate) fn class_of(plan: &Plan, sql: &str) -> String {
    match classify(plan) {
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

pub(crate) const INCREMENTAL: &str = "incremental []";

/// The corpus: `(query, expected class)`.
pub(crate) const CORPUS: &[(&str, &str)] = &[
    // Linear operators.
    ("SELECT a, c FROM t WHERE a > 1", INCREMENTAL),
    ("SELECT a, c + 1 AS c1 FROM t", INCREMENTAL),
    ("SELECT a, c FROM t ORDER BY a", INCREMENTAL),
    ("SELECT a FROM t UNION ALL SELECT a FROM u", INCREMENTAL),
    ("SELECT a, explode(array(c, c)) FROM t", INCREMENTAL),
    ("SELECT a, posexplode(array(c, c)) FROM t", INCREMENTAL),
    ("SELECT a, explode_outer(array(c, c)) FROM t", INCREMENTAL),
    ("SELECT a, stack(2, a, a + 1) FROM t", INCREMENTAL),
    (
        "SELECT a, inline(array(struct(a AS x, c AS y))) FROM t",
        INCREMENTAL,
    ),
    (
        "SELECT a, x FROM t LATERAL VIEW explode(array(c, c)) v AS x",
        INCREMENTAL,
    ),
    (
        "SELECT a, k, x FROM t LATERAL VIEW OUTER explode(map(b, c)) v AS k, x",
        INCREMENTAL,
    ),
    (
        "SELECT a, x FROM t, LATERAL explode(array(c, c)) AS v(x)",
        INCREMENTAL,
    ),
    // Constant relations: their rows at epoch 0, no change after.
    ("SELECT 1 AS one", INCREMENTAL),
    ("SELECT a FROM t UNION ALL VALUES (1)", INCREMENTAL),
    ("SELECT id FROM range(3)", INCREMENTAL),
    // A deterministic WITH definition read twice: the subset inlines it (review 00698d643 N1).
    (
        "WITH c AS (SELECT a, c FROM t WHERE c > 0) SELECT x.a FROM c x JOIN c y ON x.a = y.a",
        INCREMENTAL,
    ),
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
    // A join over an aggregate (restriction would reduce the aggregate's input by a semi join).
    (
        "SELECT n_name, s FROM nation JOIN \
         (SELECT c_nationkey, count(*) AS s FROM customer GROUP BY c_nationkey) g \
         ON n_nationkey = c_nationkey WHERE n_name = 'PERU'",
        INCREMENTAL,
    ),
    // Invertible aggregates.
    (
        "SELECT a, count(*), sum(c), try_sum(c) FROM t GROUP BY a",
        INCREMENTAL,
    ),
    ("SELECT count(*) FROM t", INCREMENTAL),
    (
        "SELECT sum(dc), avg(dc), try_avg(dw), count(DISTINCT s) FROM n",
        INCREMENTAL,
    ),
    (
        "SELECT a, sum(c) AS s FROM t GROUP BY a HAVING sum(c) > 1",
        INCREMENTAL,
    ),
    // Distinct calls (design §2 r5 F10): one distinct argument set without FILTER is one
    // aggregate; several sets or a FILTERed distinct call are
    // the analyzer's Expand rewrite, two ordinary aggregates over a linear Expand.
    (
        "SELECT a, count(DISTINCT c), sum(c) FROM t GROUP BY a",
        INCREMENTAL,
    ),
    (
        "SELECT a, count(DISTINCT c), sum(DISTINCT c) FROM t GROUP BY a",
        INCREMENTAL,
    ),
    (
        "SELECT count(DISTINCT a), count(DISTINCT c) FROM t",
        INCREMENTAL,
    ),
    (
        "SELECT a, count(DISTINCT c), count(DISTINCT b) FROM t GROUP BY a",
        INCREMENTAL,
    ),
    (
        "SELECT a, count(DISTINCT c) FILTER (WHERE c > 0), sum(c) FROM t GROUP BY a",
        // The rewrite takes the filter's `max` and carries `sum(c)` up as a `first`.
        "incremental [recompute_touched_groups(order_dependent_aggregate), \
         recompute_touched_groups(non_linear_aggregate)]",
    ),
    // Nested routing keys, which `H_kg` version 2 routes (0.4 gap 5): a whole-row DISTINCT over an
    // array, a struct group key, a struct join key, a distinct call over an array.
    (
        "SELECT DISTINCT * FROM (SELECT a, array(a, a) AS arr FROM t)",
        INCREMENTAL,
    ),
    (
        "SELECT s, count(*) FROM (SELECT named_struct('x', a) AS s FROM t) GROUP BY s",
        INCREMENTAL,
    ),
    (
        "SELECT x.a FROM (SELECT a, named_struct('x', a) AS s FROM t) x \
         JOIN (SELECT named_struct('x', a) AS s FROM u) y ON x.s = y.s",
        INCREMENTAL,
    ),
    (
        "SELECT a, count(DISTINCT array(c)) FROM t GROUP BY a",
        INCREMENTAL,
    ),
    // An aggregate over a ROLLUP with an unfiltered call stays incremental.
    (
        "SELECT sum(s) FROM (SELECT a, sum(c) AS s FROM t GROUP BY ROLLUP (a))",
        INCREMENTAL,
    ),
    // A sum of doubles is kept exactly (ADR 0017), so it takes rows out.
    ("SELECT i, sum(d) FROM n GROUP BY i", INCREMENTAL),
    // An AVG divides its exact sum.
    (
        "SELECT i, avg(l), try_avg(i), avg(ti) FROM n GROUP BY i",
        INCREMENTAL,
    ),
    ("SELECT i, avg(l), avg(d) FROM n GROUP BY i", INCREMENTAL),
    (
        // Recompute-touched-groups annotations.
        "SELECT i, stddev(l), avg(f) FROM n GROUP BY i",
        "incremental [recompute_touched_groups(float_aggregate)]",
    ),
    (
        "SELECT i, first(s), collect_list(s) FROM n GROUP BY i",
        "incremental [recompute_touched_groups(order_dependent_aggregate)]",
    ),
    (
        "SELECT i, first(s), stddev(d) FROM n GROUP BY i",
        "incremental [recompute_touched_groups(float_aggregate), \
         recompute_touched_groups(order_dependent_aggregate)]",
    ),
    // A collated group key: the optimizer's collation pass groups by its key and emits
    // `any_value` of the value, the representative `IncAggregateOp`/`DistinctOp` store (design §3
    // r6 R1), so it stays incremental before and after the pass subset. A user's `any_value` of the
    // collated key value is that representative too (review 2f04f7dc1 F1: before the pass the key is
    // the value, after it `__collation_key` of it). A user's `any_value` or `first` of a collated
    // value that is no group key, or `first` of the key, stays order-dependent.
    (
        "SELECT s COLLATE UTF8_LCASE AS k, count(*) FROM n GROUP BY 1",
        INCREMENTAL,
    ),
    (
        "SELECT DISTINCT s COLLATE UTF8_LCASE AS k FROM n",
        INCREMENTAL,
    ),
    (
        "SELECT i, count(DISTINCT s COLLATE UTF8_LCASE) FROM n GROUP BY i",
        INCREMENTAL,
    ),
    (
        "SELECT s COLLATE UTF8_LCASE AS k, any_value(s COLLATE UTF8_LCASE) AS v FROM n GROUP BY 1",
        INCREMENTAL,
    ),
    (
        "SELECT s COLLATE UTF8_LCASE AS k, first(s COLLATE UTF8_LCASE) AS v FROM n GROUP BY 1",
        "incremental [recompute_touched_groups(order_dependent_aggregate)]",
    ),
    (
        "SELECT i, any_value(s COLLATE UTF8_LCASE) FROM n GROUP BY i",
        "incremental [recompute_touched_groups(order_dependent_aggregate)]",
    ),
    (
        "SELECT s COLLATE UTF8_LCASE AS k, first(i) FROM n GROUP BY 1",
        "incremental [recompute_touched_groups(order_dependent_aggregate)]",
    ),
    // One rule per aggregate node (design r6, review ecba8cc58 F10): a recompute call makes the
    // whole node recompute, distinct calls included; a fallback call wins over both; a
    // deterministic FILTER on a regular call is linear.
    (
        "SELECT i, sum(i), stddev(d) FROM n GROUP BY i",
        "incremental [recompute_touched_groups(float_aggregate)]",
    ),
    (
        "SELECT i, count(DISTINCT s), stddev(d) FROM n GROUP BY i",
        "incremental [recompute_touched_groups(float_aggregate)]",
    ),
    (
        "SELECT i, count(DISTINCT s), avg(d) FROM n GROUP BY i",
        INCREMENTAL,
    ),
    ("SELECT i, sum(DISTINCT d) FROM n GROUP BY i", INCREMENTAL),
    (
        "SELECT i, stddev(d), median(l) FROM n GROUP BY i",
        "incremental [recompute_touched_groups(float_aggregate), \
         recompute_touched_groups(non_linear_aggregate)]",
    ),
    (
        "SELECT i, count(DISTINCT s), min(l) FROM n GROUP BY i",
        "incremental [recompute_touched_groups(non_linear_aggregate)]",
    ),
    (
        "SELECT i, stddev(d), min(l) FROM n GROUP BY i",
        "incremental [recompute_touched_groups(float_aggregate), \
         recompute_touched_groups(non_linear_aggregate)]",
    ),
    (
        "SELECT i, sum(l) FILTER (WHERE l > 0) FROM n GROUP BY i",
        INCREMENTAL,
    ),
    // MIN and MAX have no retractable accumulator: the touched groups are recomputed.
    (
        "SELECT a, min(c) FROM t GROUP BY a",
        "incremental [recompute_touched_groups(non_linear_aggregate)]",
    ),
    (
        "SELECT a, max(c), sum(c) FROM t GROUP BY a",
        "incremental [recompute_touched_groups(non_linear_aggregate)]",
    ),
    (
        "SELECT min(c), max(c) FILTER (WHERE c > 0) FROM t",
        "incremental [recompute_touched_groups(non_linear_aggregate)]",
    ),
    (
        "SELECT i, max(s COLLATE UTF8_LCASE) FROM n GROUP BY i",
        "incremental [recompute_touched_groups(non_linear_aggregate)]",
    ),
    // Aggregates with no retractable state over their whole group: the touched groups are
    // recomputed.
    (
        "SELECT a, count(DISTINCT b), count(DISTINCT c) FROM t GROUP BY a",
        INCREMENTAL,
    ),
    (
        "SELECT i, percentile_cont(0.5) WITHIN GROUP (ORDER BY d) FROM n GROUP BY i",
        "incremental [recompute_touched_groups(non_linear_aggregate)]",
    ),
    (
        "SELECT i, percentile_approx(d, 0.5), mode(l) FROM n GROUP BY i",
        "incremental [recompute_touched_groups(order_dependent_aggregate)]",
    ),
    (
        "SELECT a, bit_xor(b), bool_and(c > 0) FROM t GROUP BY a",
        "incremental [recompute_touched_groups(non_linear_aggregate)]",
    ),
    // A sketch buffer is the value itself, and its bytes depend on more than the group's rows.
    (
        "SELECT a, hll_sketch_agg(b) FROM t GROUP BY a",
        "full: non_incremental_operator(non_linear_aggregate)",
    ),
    (
        "SELECT a, min_by(b, c) FROM t GROUP BY a",
        "incremental [recompute_touched_groups(order_dependent_aggregate)]",
    ),
    (
        "SELECT percentile(c, 0.5) FROM t",
        "incremental [recompute_touched_groups(non_linear_aggregate)]",
    ),
    (
        "SELECT median(c), approx_count_distinct(a) FROM t",
        "incremental [recompute_touched_groups(non_linear_aggregate)]",
    ),
    (
        "SELECT a, listagg(s) WITHIN GROUP (ORDER BY s) FROM (SELECT i AS a, s FROM n) GROUP BY a",
        "incremental [recompute_touched_groups(order_dependent_aggregate)]",
    ),
    (
        "SELECT i, string_agg(s, ',') FROM n GROUP BY i",
        "incremental [recompute_touched_groups(order_dependent_aggregate)]",
    ),
    (
        "SELECT i, corr(l, i), covar_pop(l, i), regr_slope(l, i) FROM n GROUP BY i",
        "incremental [recompute_touched_groups(float_aggregate)]",
    ),
    ("SELECT i, regr_count(l, i) FROM n GROUP BY i", INCREMENTAL),
    (
        "SELECT a, b, sum(c) FROM t GROUP BY CUBE (a, b)",
        INCREMENTAL,
    ),
    (
        "SELECT a, b, sum(c) FROM t GROUP BY GROUPING SETS ((a), (b))",
        INCREMENTAL,
    ),
    (
        "SELECT a FROM t TABLESAMPLE (50 PERCENT)",
        "full: non_incremental_operator(sample)",
    ),
    (
        "SELECT a, uuid() FROM t",
        "full: non_deterministic_expression",
    ),
    (
        "SELECT a, monotonically_increasing_id() FROM t",
        "full: non_deterministic_expression",
    ),
    // Match-count joins: outer, semi and anti, with or without an equality.
    ("SELECT * FROM t LEFT JOIN u ON t.a = u.a", INCREMENTAL),
    (
        "SELECT * FROM t FULL OUTER JOIN u ON t.a = u.a",
        INCREMENTAL,
    ),
    ("SELECT * FROM t LEFT SEMI JOIN u ON t.a = u.a", INCREMENTAL),
    ("SELECT * FROM t LEFT ANTI JOIN u ON t.a = u.a", INCREMENTAL),
    ("SELECT * FROM t JOIN u ON t.a < u.a", INCREMENTAL),
    ("SELECT * FROM t CROSS JOIN u", INCREMENTAL),
    ("SELECT * FROM t, u", INCREMENTAL),
    (
        "SELECT * FROM t ASOF JOIN u MATCH_CONDITION (t.a >= u.a) ON t.b = u.d",
        INCREMENTAL,
    ),
    // It numbers the left rows with `monotonically_increasing_id`.
    (
        "SELECT * FROM t JOIN u APPROX NEAREST 2 BY DISTANCE abs(t.a - u.a)",
        "full: non_deterministic_expression",
    ),
    (
        "WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM r WHERE x < 3) \
         SELECT * FROM r",
        INCREMENTAL,
    ),
    (
        "WITH RECURSIVE r(x) AS (SELECT a FROM t UNION ALL \
         SELECT CAST(u.d AS INT) FROM r JOIN u ON r.x = u.a) SELECT * FROM r",
        INCREMENTAL,
    ),
    // A branch that gives rows in every round, and a join that keeps rows the round lacks.
    (
        "WITH RECURSIVE r(x) AS (SELECT a FROM t UNION ALL \
         (SELECT x + 1 FROM r WHERE x < 3 UNION ALL SELECT a FROM u)) SELECT * FROM r",
        "full: non_incremental_operator(recursive_cte)",
    ),
    (
        "WITH RECURSIVE r(x) AS (SELECT a FROM t UNION ALL \
         SELECT r.x + 1 FROM r LEFT JOIN u ON r.x = u.a WHERE r.x < 3) SELECT * FROM r",
        "full: non_incremental_operator(recursive_cte)",
    ),
    // A subquery that reads the round, in a branch that does not.
    (
        "WITH RECURSIVE r(x) AS (SELECT a FROM t UNION ALL \
         SELECT r.x + 1 FROM r JOIN (SELECT a FROM u WHERE a IN (SELECT x FROM r)) v \
         ON r.x = v.a WHERE r.x < 3) SELECT * FROM r",
        "full: non_incremental_operator(recursive_cte)",
    ),
    // Subqueries: their decorrelated joins.
    (
        "SELECT a FROM t WHERE a NOT IN (SELECT a FROM u)",
        INCREMENTAL,
    ),
    // Raises on a second match, so it is no match count.
    (
        "SELECT a, (SELECT d FROM u WHERE u.a = t.a) FROM t",
        "full: non_incremental_operator(outer_join)",
    ),
    // No column to join on: left in the predicate.
    (
        "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u)",
        "full: non_incremental_operator(semi_join)",
    ),
    (
        "SELECT a FROM t WHERE NOT EXISTS (SELECT 1 FROM u)",
        "full: non_incremental_operator(anti_join)",
    ),
    ("SELECT a FROM t WHERE a IN (SELECT a FROM u)", INCREMENTAL),
    (
        "SELECT a FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.a = t.a)",
        INCREMENTAL,
    ),
    // A subquery inside a larger predicate: the analyzer's existence join (a semi join that
    // outputs a flag).
    (
        "SELECT a FROM t WHERE NOT (a IN (SELECT a FROM u) AND c > 0)",
        INCREMENTAL,
    ),
    (
        "SELECT a FROM t WHERE c > (SELECT count(*) FROM u WHERE u.a = t.a)",
        INCREMENTAL,
    ),
    ("SELECT a, (SELECT count(*) FROM u) FROM t", INCREMENTAL),
    (
        "SELECT a FROM t WHERE a > (SELECT max(a) FROM u)",
        "incremental [recompute_touched_groups(non_linear_aggregate)]",
    ),
    // May give no row or two: NULL or an error, which a join with its rows does not give.
    (
        "SELECT a, (SELECT d FROM u) FROM t",
        "full: non_incremental_operator(cross_join)",
    ),
    (
        "SELECT a, (SELECT max(d) FROM u GROUP BY a) FROM t",
        "full: non_incremental_operator(cross_join)",
    ),
    ("SELECT a FROM t INTERSECT SELECT a FROM u", INCREMENTAL),
    ("SELECT a FROM t EXCEPT SELECT a FROM u", INCREMENTAL),
    // Limits, windows.
    (
        "SELECT a FROM t LIMIT 3",
        "full: non_incremental_operator(limit)",
    ),
    ("SELECT a FROM t ORDER BY a LIMIT 3", INCREMENTAL),
    (
        "SELECT a FROM t ORDER BY b DESC LIMIT 3 OFFSET 2",
        INCREMENTAL,
    ),
    // A column without an order: nothing decides which of two tied rows stays.
    (
        "SELECT a, map(a, c) AS m FROM t ORDER BY a LIMIT 3",
        "full: non_incremental_operator(sort_limit)",
    ),
    // A forward match on numbers has a distance, which reads the whole right side.
    (
        "SELECT * FROM t ASOF JOIN u MATCH_CONDITION (t.a >= u.a) ON t.b = u.d",
        INCREMENTAL,
    ),
    (
        "SELECT * FROM t ASOF JOIN u MATCH_CONDITION (t.a <= u.a) ON t.b = u.d",
        "full: non_incremental_operator(asof_join)",
    ),
    // A batch join evaluates a condition that is no key on every pair, the state only until the first match.
    (
        "SELECT * FROM t ASOF JOIN u MATCH_CONDITION (t.a >= u.a) ON t.b = u.d AND t.a <> u.a",
        INCREMENTAL,
    ),
    (
        "SELECT * FROM t ASOF JOIN u MATCH_CONDITION (t.a >= u.a) ON t.b = u.d AND t.a / u.a > 0",
        "full: non_incremental_operator(asof_join)",
    ),
    // `<=>` is no key of the as-of state.
    (
        "SELECT * FROM t ASOF JOIN u MATCH_CONDITION (t.a >= u.a) ON t.b = u.d AND t.a <=> u.a",
        INCREMENTAL,
    ),
    (
        "SELECT * FROM t ASOF JOIN u MATCH_CONDITION (t.a >= u.a) ON t.b = u.d AND t.a <=> 10 / u.a",
        "full: non_incremental_operator(asof_join)",
    ),
    (
        "SELECT a, row_number() OVER (ORDER BY c) FROM t",
        "incremental [recompute_touched_groups(window_partition)]",
    ),
    (
        "SELECT a, sum(c) OVER (PARTITION BY a ORDER BY b) FROM t",
        "incremental [recompute_touched_groups(window_partition)]",
    ),
    (
        "SELECT a, rank() OVER (PARTITION BY a ORDER BY c), sum(c) OVER (PARTITION BY b) FROM t",
        "incremental [recompute_touched_groups(window_partition), \
         recompute_touched_groups(window_partition)]",
    ),
    (
        "SELECT a, c FROM t QUALIFY row_number() OVER (PARTITION BY a ORDER BY c DESC) = 1",
        "incremental [recompute_touched_groups(window_partition)]",
    ),
    (
        "SELECT a, rank() OVER (ORDER BY sum(c)) FROM t GROUP BY a",
        "incremental [recompute_touched_groups(window_partition)]",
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
        "SELECT rand(), (SELECT d FROM u) FROM t",
        "full: non_incremental_operator(cross_join)",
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
    let plan = support::resolve("SELECT i, stddev(d) FROM n GROUP BY i", &support::ctx());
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

/// Row counts for the corpus tables (a fact table and dimensions), so the rules that need
/// statistics run.
#[derive(Debug)]
pub(crate) struct Rows;

impl Statistics for Rows {
    fn table(&self, scan: &Scan) -> Option<TableStats> {
        let ReadSource::Table { name, .. } = &scan.source else {
            return None;
        };
        let rows = match name.last()?.as_str() {
            "t" | "orders" | "lineitem" => 1_000_000,
            "nation" | "region" => 25,
            _ => 10_000,
        };
        Some(TableStats {
            rows,
            columns: HashMap::new(),
        })
    }
}

/// Whether the plan holds a `WITH` definition or reference (`IvmPlan` has no node for them).
fn has_cte(plan: &Plan) -> bool {
    let mut stack = vec![plan.root().as_ref()];
    while let Some(p) = stack.pop() {
        if matches!(p.node, PlanNode::WithCte { .. } | PlanNode::CteRef(_)) {
            return true;
        }
        p.for_each_child(&mut |c| stack.push(c.as_ref()));
    }
    false
}

/// The pass subset (design §1): every corpus query classifies the same after
/// `Options::for_incremental()` as before, and an incremental plan holds no `WITH`
/// definition or reference.
#[test]
fn the_incremental_pass_subset_keeps_every_class() {
    let library = UdfLibrary::new();
    let config = Config::new();
    let mut wrong = Vec::new();
    for (sql, want) in CORPUS {
        let plan = crate::as_of::resolve(sql);
        let optimized = optimize_with_udfs_options(
            &plan,
            &Rows,
            &library,
            &config,
            &Options::for_incremental(),
        )
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        let got = class_of(&optimized, sql);
        if got != *want {
            wrong.push(format!("{sql}\n  want {want}\n  got  {got}"));
        } else if got.starts_with("incremental") && has_cte(&optimized) {
            wrong.push(format!(
                "{sql}\n  a WITH node is left:\n{}",
                optimized.root()
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A filter between a limit and its sort hides the order as written (a bare limit); the subset
/// pushes the filter below the sort, and the query is a top-N.
#[test]
fn a_filter_between_a_limit_and_its_sort_is_a_top_n_after_the_subset() {
    let sql = "SELECT a FROM (SELECT a FROM t ORDER BY a) WHERE a > 1 LIMIT 3";
    let plan = crate::as_of::resolve(sql);
    assert_eq!(
        class_of(&plan, sql),
        "full: non_incremental_operator(limit)"
    );
    let optimized = optimize_with_udfs_options(
        &plan,
        &Rows,
        &UdfLibrary::new(),
        &Config::new(),
        &Options::for_incremental(),
    )
    .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    assert_eq!(class_of(&optimized, sql), INCREMENTAL);
}

/// A comma join written with no equality between its first two inputs is a cross join as
/// written and an equi-join once the subset has ordered the joins (TPC-H q8 and q9): the
/// refresher classifies the plan the subset optimized.
#[test]
fn a_written_cross_pair_is_incremental_before_and_after_join_ordering() {
    let sql = "SELECT n_name, count(*) FROM nation, orders, customer \
               WHERE o_custkey = c_custkey AND c_nationkey = n_nationkey GROUP BY n_name";
    let plan = crate::as_of::resolve(sql);
    assert_eq!(class_of(&plan, sql), INCREMENTAL);
    let optimized = optimize_with_udfs_options(
        &plan,
        &Rows,
        &UdfLibrary::new(),
        &Config::new(),
        &Options::for_incremental(),
    )
    .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    assert_eq!(class_of(&optimized, sql), INCREMENTAL);
}

/// The default rules are not the subset: restriction turns the join over an aggregate into a
/// semi join, which the rule table still refreshes incrementally.
#[test]
fn the_default_rules_keep_a_join_over_an_aggregate_incremental() {
    let sql = "SELECT n_name, s FROM nation JOIN \
               (SELECT c_nationkey, count(*) AS s FROM customer GROUP BY c_nationkey) g \
               ON n_nationkey = c_nationkey WHERE n_name = 'PERU'";
    let plan = crate::as_of::resolve(sql);
    let optimized = optimize_with_udfs(&plan, &Rows, &UdfLibrary::new(), &Config::new())
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    assert_eq!(class_of(&optimized, sql), INCREMENTAL);
}

/// TPC-H after the subset, by query number: `I` incremental, else the operator that refreshes
/// it in full, or `R` incremental with the touched groups of its `min` or `max` recomputed. A
/// query the rule table takes as resolved stays incremental; q8, q9 (joins ordered), q2 and q17
/// (their decorrelated outer join turned inner) become incremental.
const TPCH_AFTER_SUBSET: [&str; 22] = [
    "I", "R", "I", "I", "I", "I", "I", "I", "I", "I", "I", "I", "I", "I", "R", "I", "I", "I", "I",
    "I", "I", "I",
];

#[test]
fn the_incremental_pass_subset_keeps_tpch_incremental() {
    let library = UdfLibrary::new();
    let config = Config::new();
    let mut wrong = Vec::new();
    for (q, want) in (1..=22).zip(TPCH_AFTER_SUBSET) {
        let sql = support::tpch_sql(q);
        let plan = support::resolve(&sql, &support::ctx());
        let before = class_of(&plan, &sql);
        let optimized = optimize_with_udfs_options(
            &plan,
            &Rows,
            &library,
            &config,
            &Options::for_incremental(),
        )
        .unwrap_or_else(|e| panic!("q{q}: {e:?}"));
        let after = class_of(&optimized, &sql);
        let want = match want {
            "I" => INCREMENTAL.to_owned(),
            "R" => "incremental [recompute_touched_groups(non_linear_aggregate)]".to_owned(),
            _ => format!("full: non_incremental_operator({want})"),
        };
        if after != want || (before.starts_with("incremental") && after.starts_with("full")) {
            wrong.push(format!("q{q}: before {before}, after {after}, want {want}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Every operator name the classifier gives has its own words in `krishiv-plan`.
#[test]
fn every_named_operator_of_the_classifier_has_words() {
    let sources = [
        include_str!("../../src/ivm/classify.rs"),
        include_str!("../../src/ivm/rewrite.rs"),
    ];
    let names: Vec<&str> = sources
        .iter()
        .flat_map(|source| source.split("other(\"").skip(1))
        .filter_map(|rest| rest.split_once('"').map(|(name, _)| name))
        .collect();
    assert!(!names.is_empty());
    for name in names {
        assert!(
            krishiv_plan::ivm::reason::OTHER_OPERATORS
                .iter()
                .any(|(known, ..)| *known == name),
            "{name} has no words"
        );
    }
}

/// A key whose type no version of the routing hash routes. Spark refuses `DISTINCT` and `GROUP BY` of a variant, so the
/// plan is made by hand.
fn unroutable_distinct() -> Plan {
    let input = crate::as_of::resolve("SELECT parse_json('1') AS v FROM t");
    Plan::try_new(LogicalPlan::new(PlanNode::Distinct {
        input: Arc::clone(input.root()),
    }))
    .unwrap_or_else(|e| panic!("a plan: {e}"))
}

/// Design oracle item 6: every operator `classify` refuses by name is given by a query of the corpus, or by a plan SQL
/// cannot write, and `incrementalize` gives the same reason for it.
#[test]
fn every_refused_operator_has_a_query() {
    let op = |plan: &Plan| match classify(plan) {
        Classification::Full(RefreshReason::NonIncrementalOperator(op)) => Some(op),
        _ => None,
    };
    let unroutable = unroutable_distinct();
    assert_eq!(op(&unroutable), Some(NonIncrementalOp::UnroutableKeyType));
    let rewrite = incrementalize(&unroutable, &IvmOptions::default()).expect("a rewrite");
    assert!(
        matches!(
            &rewrite,
            Rewrite::Full(RefreshReason::NonIncrementalOperator(
                NonIncrementalOp::UnroutableKeyType
            ))
        ),
        "{rewrite:?}"
    );
    // `PythonUdtf`: `a_deterministic_python_table_function_is_a_constant_relation`.
    let mut given = BTreeSet::from(["UnroutableKeyType".to_owned(), "PythonUdtf".to_owned()]);
    for (sql, _) in CORPUS {
        given.extend(op(&crate::as_of::resolve(sql)).map(|op| format!("{op:?}")));
    }
    let missing: BTreeSet<&str> = include_str!("../../src/ivm/classify.rs")
        .split("NonIncrementalOp::")
        .skip(1)
        .filter_map(|rest| rest.split(|c: char| !c.is_alphanumeric()).next())
        .filter(|name| *name != "Other" && !given.contains(*name))
        .collect();
    assert!(missing.is_empty(), "no query gives {missing:?}");
}

/// A Python table function in `FROM` is a constant relation when it is deterministic and one call sees no input row;
/// a `TABLE` argument or a `LATERAL` input shares one handler instance between rows.
#[test]
fn a_deterministic_python_table_function_is_a_constant_relation() {
    let input = Arc::clone(crate::as_of::resolve("SELECT a, c FROM t").root());
    let table_arg = || TableArg {
        input: Arc::clone(&input),
        partition_by: Vec::new(),
        order_by: Vec::new(),
        single_partition: true,
        select: Vec::new(),
        position: 0,
        name: None,
    };
    let call = |deterministic, table_arg, lateral| {
        Plan::try_new(LogicalPlan::new(PlanNode::PythonTableFunction {
            args: vec![Arc::new(Expr::from(Literal::Integer(1)))],
            table_arg,
            udf: PythonUdfRef {
                name: "f".to_owned(),
                version: 1,
                eval_type: PythonEvalType::ArrowUdtf,
                thread_safe: true,
                deterministic,
            },
            output: vec![BoundColumn {
                id: AttrId(9_000),
                name: "x".to_owned(),
                data_type: DataType::Integer,
                nullable: true,
            }],
            lateral,
            analyzed: None,
        }))
        .expect("a plan")
    };
    let constant = call(true, None, None);
    assert_eq!(class_of(&constant, "f(1)"), INCREMENTAL);
    let Rewrite::Incremental(inc) =
        incrementalize(&constant, &IvmOptions::default()).expect("a rewrite")
    else {
        panic!("f(1): not incremental");
    };
    assert!(
        matches!(inc.delta().op(), IvmOp::Constant),
        "{}",
        inc.delta()
    );
    for (name, plan) in [
        ("not deterministic", call(false, None, None)),
        ("TABLE argument", call(true, Some(table_arg()), None)),
        ("LATERAL", call(true, None, Some(Arc::clone(&input)))),
    ] {
        let class = class_of(&plan, name);
        assert_eq!(
            class, "full: non_incremental_operator(python_udtf)",
            "{name}"
        );
        let rewrite = incrementalize(&plan, &IvmOptions::default()).expect("a rewrite");
        assert!(
            matches!(
                &rewrite,
                Rewrite::Full(RefreshReason::NonIncrementalOperator(
                    NonIncrementalOp::PythonUdtf
                ))
            ),
            "{name}: {rewrite:?}"
        );
    }
}

/// Whether `sql`, a view declared with the key `pk` (output column positions), refreshes incrementally, as resolved
/// and after the pass subset; both plans must agree.
fn keyed_class(sql: &str, pk: &[usize]) -> String {
    let options = IvmOptions::default().with_primary_key(pk.to_vec());
    let resolved = crate::as_of::resolve(sql);
    let optimized = optimize_with_udfs_options(
        &resolved,
        &Rows,
        &UdfLibrary::new(),
        &Config::new(),
        &Options::for_incremental(),
    )
    .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    let [a, b] = [&resolved, &optimized].map(|plan| {
        let class = match classify_with(plan, &options) {
            Classification::Full(reason) => reason.as_str().into_owned(),
            Classification::Incremental { .. } => "incremental".to_owned(),
        };
        assert_eq!(
            refresh_reasons_with(plan, &options).is_empty(),
            class == "incremental",
            "{sql}"
        );
        class
    });
    assert_eq!(a, b, "{sql}");
    a
}

/// M5 §3: under a declared key the plan proves unique, a non-deterministic call in a non-key column of the final
/// projection refreshes incrementally.
#[test]
fn pk_nondeterministic_value_column() {
    for (sql, pk) in [
        (
            "SELECT a, count(*) AS n, rand() AS r FROM t GROUP BY a",
            &[0][..],
        ),
        ("SELECT a, sum(c) + rand() AS r FROM t GROUP BY a", &[0]),
        ("SELECT a, uuid() AS id FROM t GROUP BY a", &[0]),
        ("SELECT a, b, uuid() AS id FROM t GROUP BY a, b", &[1, 0]),
        (
            "SELECT a, n, rand() AS r FROM (SELECT a, count(*) AS n FROM t GROUP BY a) q",
            &[0],
        ),
    ] {
        assert_eq!(keyed_class(sql, pk), "incremental", "{sql}");
        // Without the key the same query recomputes.
        assert_eq!(class(sql), "full: non_deterministic_expression", "{sql}");
        let plan = crate::as_of::resolve(sql);
        let options = IvmOptions::default().with_primary_key(pk.to_vec());
        let Ok(Rewrite::Incremental(delta)) = incrementalize(&plan, &options) else {
            panic!("no incremental plan: {sql}");
        };
        assert_eq!(delta.delta().op(), &IvmOp::ServeIndex { pk: pk.to_vec() });
    }
}

/// Anywhere else a non-deterministic call keeps the reason, whatever key is declared.
#[test]
fn pk_nondeterministic_elsewhere_keeps_the_reason() {
    for (sql, pk) in [
        // A filter, before and after the aggregate.
        (
            "SELECT a, count(*) AS n FROM t WHERE rand() > 0.5 GROUP BY a",
            &[0][..],
        ),
        (
            "SELECT a, count(*) AS n FROM t GROUP BY a HAVING rand() > 0.5",
            &[0],
        ),
        // An aggregate's input.
        // A grouping key, also as a key column.
        ("SELECT rand() AS r, count(*) AS n FROM t GROUP BY 1", &[0]),
        // A key column beside the proven key.
        ("SELECT a, rand() AS r FROM t GROUP BY a", &[0, 1]),
        // Below the final projection.
        (
            "SELECT a, max(r) AS m FROM (SELECT a, rand() AS r FROM t) q GROUP BY a",
            &[0],
        ),
        // A join key (the analyzer refuses the call in the join condition itself).
        (
            "SELECT q.a, count(*) AS n FROM (SELECT a, rand() AS r FROM t) q \
             JOIN (SELECT rand() AS r FROM u) w ON q.r = w.r GROUP BY q.a",
            &[0],
        ),
        // Ids that start again at every refresh.
        (
            "SELECT a, monotonically_increasing_id() AS i FROM t GROUP BY a",
            &[0],
        ),
        // A key the plan does not prove unique.
        ("SELECT a, rand() AS r FROM t", &[0]),
        ("SELECT a, b, rand() AS r FROM t GROUP BY a, b", &[0]),
    ] {
        assert_eq!(
            keyed_class(sql, pk),
            "non_deterministic_expression",
            "{sql}"
        );
    }
}

/// A clock call in a value column keeps its own reason: the key does not make its value current.
#[test]
fn pk_clock_value_column_keeps_the_reason() {
    assert_eq!(
        keyed_class("SELECT a, current_date() AS d FROM t GROUP BY a", &[0]),
        "time_dependent_projection"
    );
}
