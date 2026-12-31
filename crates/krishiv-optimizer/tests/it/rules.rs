// SPDX-License-Identifier: Apache-2.0
//! One query per rule and edge case: its optimised plan snapshotted, and
//! (when the result is deterministic) the same rows as the unoptimised plan
//! on generated data.

use std::collections::HashMap;
use std::sync::Arc;

use krishiv_common::error::ErrorClass;
use krishiv_optimizer::{
    ColumnStats, StatSource, Statistics, TableStats, TopN, optimize, optimize_with,
};
use krishiv_plan::{
    Builtin, Expr, ExprNode, FunctionId, FunctionKind, Literal, LogicalPlan, Plan, PlanNode,
    ResolvedExpr, ResolvedFunction, Scan,
};
use krishiv_types::DataType;

use crate::support::{self, data, eval};

/// `(name, query)` over `t(a int, b string, c bigint)` and `u(a int, d string)`.
const CASES: &[(&str, &str)] = &[
    // Constant folding and simplification.
    (
        "fold_arith",
        "SELECT a FROM t WHERE a > 1 + 2 * 3 AND c < 9223372036854775807 + 1",
    ),
    (
        "fold_int_overflow",
        "SELECT a FROM t WHERE a > 2147483647 + 1",
    ),
    (
        "fold_negative",
        "SELECT a FROM t WHERE a > -(2) AND a < -(-2147483647 - 1)",
    ),
    (
        "fold_cast",
        "SELECT a FROM t WHERE CAST('2020-01-31' AS DATE) > CAST('2020-01-01' AS DATE) AND a > CAST('7' AS INT)",
    ),
    (
        "fold_bad_cast",
        "SELECT a FROM t WHERE a > CAST('x' AS INT) OR a > TRY_CAST('x' AS INT)",
    ),
    (
        "fold_cast_same_type",
        "SELECT a FROM t WHERE CAST(a AS INT) = 1",
    ),
    (
        "fold_compare",
        "SELECT a FROM t WHERE 'b' > 'a' AND 2L >= 2L AND 1.50 = 1.5 AND true AND a = a",
    ),
    (
        "fold_doubles",
        "SELECT a FROM t WHERE CAST('NaN' AS DOUBLE) = CAST('NaN' AS DOUBLE) AND -0.0D = 0.0D AND 1.0F < 2.0F",
    ),
    (
        "fold_false",
        "SELECT a FROM t WHERE 1 = 2 OR (a > 1 AND false)",
    ),
    (
        "fold_null",
        "SELECT a FROM t WHERE (a = 1 OR CAST(NULL AS INT) = 1) AND NOT (CAST(NULL AS INT) > a)",
    ),
    (
        "fold_null_logic",
        "SELECT a FROM t WHERE (CAST(NULL AS BOOLEAN) AND CAST(NULL AS BOOLEAN)) IS NULL AND (CAST(NULL AS BOOLEAN) OR CAST(NULL AS BOOLEAN)) IS NULL",
    ),
    (
        "fold_null_safe",
        "SELECT a FROM t WHERE CAST(NULL AS INT) <=> CAST(NULL AS INT) AND NOT (1 <=> CAST(NULL AS INT)) AND 1 <=> 1",
    ),
    (
        "fold_in",
        "SELECT a FROM t WHERE 2 IN (1, 2) AND NOT 3 IN (1, 2) AND (3 IN (1, CAST(NULL AS INT))) IS NULL",
    ),
    (
        "fold_between",
        "SELECT a FROM t WHERE 2 BETWEEN 1 AND 3 AND NOT 5 BETWEEN 1 AND 3 AND (2 BETWEEN CAST(NULL AS INT) AND 3) IS NULL",
    ),
    (
        "fold_not",
        "SELECT a FROM t WHERE NOT a < 1 AND NOT a <= 2 AND NOT a > 3 AND NOT a >= 4 AND NOT NOT b = 'x' AND NOT b = 'y'",
    ),
    (
        "fold_case",
        "SELECT CASE WHEN false THEN 1 WHEN a > 1 THEN 2 WHEN true THEN 3 ELSE 4 END AS x, CASE WHEN 1 = 1 THEN 'p' ELSE 'q' END AS y, CASE WHEN false THEN 1 END AS z FROM t",
    ),
    (
        "fold_case_kept",
        "SELECT CASE WHEN a > 1 THEN 2 ELSE 3 END AS x FROM t",
    ),
    (
        "fold_isnull",
        "SELECT a FROM t WHERE 1 IS NOT NULL AND CAST(NULL AS INT) IS NULL AND a IS NOT NULL",
    ),
    (
        "fold_dedupe",
        "SELECT a FROM t WHERE (a > 1 AND a > 1) OR (b = 'x' OR b = 'x')",
    ),
    // Predicate pushdown.
    (
        "push_project",
        "SELECT x FROM (SELECT a + 1 AS x, b FROM t) WHERE x > 2 AND b = 'k'",
    ),
    (
        "push_aggregate",
        "SELECT k, n FROM (SELECT a + 1 AS k, count(*) AS n FROM t GROUP BY a + 1) WHERE k > 2 AND n > 1",
    ),
    (
        "push_global_aggregate",
        "SELECT n FROM (SELECT count(*) AS n FROM t) WHERE n > 1",
    ),
    (
        "push_sort_alias",
        "SELECT * FROM (SELECT a, b FROM t ORDER BY a) AS x (p, q) WHERE p = 1",
    ),
    (
        "push_cte",
        "WITH v AS (SELECT a, b FROM t) SELECT * FROM v WHERE a = 1",
    ),
    // CTE inlining (Spark's `InlineCTE`): each reference is its own instance,
    // so each reference's filter reaches the definition's grouping key and scan.
    (
        "inline_cte_per_reference",
        "WITH g AS (SELECT a, b, count(*) AS n FROM t GROUP BY a, b) SELECT x.a, x.n, y.n FROM g x JOIN g y ON x.a = y.a WHERE x.b = 'p' AND y.b = 'q'",
    ),
    (
        "inline_cte_nested",
        "WITH v AS (SELECT a, b FROM t WHERE c > 0), w AS (SELECT a FROM v WHERE b = 'x') SELECT w.a FROM w JOIN v ON w.a = v.a WHERE v.b = 'y'",
    ),
    (
        "inline_cte_in_subquery",
        "WITH v AS (SELECT a FROM t WHERE b = 'x') SELECT a FROM u WHERE a IN (SELECT a FROM v) AND a NOT IN (SELECT a + 1 FROM v)",
    ),
    // Filters into each input of a union, rewritten onto its columns; a
    // branch whose literal makes the filter false keeps only `false`.
    // A constant `false` over an inner-join tree filters an input with no
    // inputs of its own (the scan of t that the other branch shares), where
    // pushdown cannot move it, so the plan is a fixed point. (Before, it
    // filtered the shifted aggregate, tidying pushed it into the join below,
    // freed `b` of the shared scan, and prune and tidy repeated.)
    (
        "tidy_frees_columns_fixed_point",
        "SELECT * FROM (SELECT x1.c0 AS c0 FROM (SELECT x3.d AS c0, count(*) AS c1 FROM t AS x2 JOIN u AS x3 ON x2.c = x3.a CROSS JOIN (SELECT x5.a AS c0, count(*) AS c1 FROM t AS x5 WHERE (NOT (x5.b <= 'z') AND (x5.c <> 2 AND x5.b <> x5.b)) GROUP BY x5.a) AS x4 WHERE (x2.c IN (-2, -2) AND x2.c = 3) GROUP BY x3.d) AS x1 WHERE NOT (NOT (x1.c1 IS NULL))) ORDER BY c0 LIMIT 4",
    ),
    // A join tree whose inputs all have plans under them (aggregates): a
    // condition that folds to `false` filters the first, and pushdown carries
    // it to that aggregate's scan, where the next optimization leaves it.
    (
        "false_over_aggregate_inputs",
        "SELECT x.a FROM (SELECT a, count(*) AS n FROM t WHERE b > 'm' GROUP BY a) AS x JOIN (SELECT d, count(*) AS m FROM u GROUP BY d) AS y ON x.n IS NULL",
    ),
    (
        "false_over_aggregate_inputs_nested",
        "SELECT x.a FROM (SELECT a, max(b) AS mb FROM t GROUP BY a) AS x JOIN (SELECT a FROM t WHERE b > 'm' GROUP BY a) AS y ON x.a = y.a JOIN (SELECT d, count(*) AS n FROM u GROUP BY d) AS z ON z.n IS NULL",
    ),
    (
        "push_union",
        "SELECT * FROM (SELECT a, 's' AS k, c FROM t UNION ALL SELECT a, 'u' AS k, CAST(a AS BIGINT) FROM u) x WHERE k = 's' AND a > 1",
    ),
    (
        "push_union_keeps_subquery",
        "SELECT * FROM (SELECT a FROM t UNION ALL SELECT a FROM u) x WHERE a IN (SELECT a FROM u WHERE d = 'z') AND rand() > 0.5",
    ),
    (
        "push_union_scalar_subquery_stays",
        "SELECT * FROM (SELECT a FROM t UNION ALL SELECT a FROM u) x WHERE a > (SELECT max(a) FROM u)",
    ),
    (
        "push_union_renamed_branch_columns",
        "SELECT * FROM (SELECT 1 AS p, 's' AS q UNION ALL SELECT 2 AS k, 's' AS z) x WHERE q = 's'",
    ),
    (
        "push_union_three_inputs",
        "SELECT * FROM (SELECT a, 'x' AS k FROM t UNION ALL SELECT a, 'y' AS k FROM u UNION ALL SELECT a, 'z' AS k FROM t WHERE c > 0) w WHERE k <> 'y' AND a > 1",
    ),
    (
        "push_union_outer_reference_stays",
        "SELECT a FROM u WHERE EXISTS (SELECT 1 FROM (SELECT a FROM t UNION ALL SELECT a FROM t) x WHERE x.a = u.a AND x.a > 2)",
    ),
    (
        "push_union_widened_branch",
        "SELECT * FROM (SELECT a FROM t UNION ALL SELECT c FROM t) x WHERE a > 1",
    ),
    // `DropEmptyUnionInputs` (Spark's `PropagateEmptyRelation` union case): the first input
    // dropped, so a projection gives the rest the union's ids.
    (
        "drop_empty_union_first_input",
        "SELECT * FROM (SELECT a, 's' AS k FROM t UNION ALL SELECT a, 'u' AS k FROM u) x WHERE k = 'u' AND a > 1",
    ),
    // The kept input's column is not nullable, the union's is: the projection keeps it nullable.
    (
        "drop_empty_union_keeps_nullability",
        "SELECT * FROM (SELECT a, 1 AS n, 's' AS k FROM t UNION ALL SELECT a, CAST(NULL AS INT), 'u' AS k FROM u) x WHERE k = 's'",
    ),
    // Every input empty: the union stays (the empty relation is another rule's).
    (
        "drop_empty_union_all_empty",
        "SELECT * FROM (SELECT a, 's' AS k FROM t UNION ALL SELECT a, 'u' AS k FROM u) x WHERE k = 'z'",
    ),
    // A distinct `UNION` of three inputs: the two left stay a union under the distinct.
    (
        "drop_empty_union_distinct",
        "SELECT * FROM (SELECT a, 's' AS k FROM t UNION SELECT a, 'u' AS k FROM u UNION SELECT a, 's' AS k FROM u) x WHERE k = 's'",
    ),
    (
        "push_constant_through_aggregate",
        "SELECT * FROM (SELECT a, 'g' AS k, count(*) AS n FROM t GROUP BY a) x WHERE k = 'h'",
    ),
    // The q04 shape: a CTE over a union of channels, each reference filtered
    // on its channel and year.
    (
        "inline_cte_union_channels",
        "WITH y AS (SELECT a, b, 's' AS ch, count(*) AS n FROM t GROUP BY a, b UNION ALL SELECT a, d, 'u' AS ch, count(*) AS n FROM u GROUP BY a, d) SELECT p.a FROM y p JOIN y q ON p.a = q.a WHERE p.ch = 's' AND p.b = 'x' AND q.ch = 'u' AND q.b = 'y'",
    ),
    // A nondeterministic definition read twice stays one shared definition;
    // read once, it is inlined.
    (
        "inline_cte_nondeterministic_twice",
        "WITH r AS (SELECT a, rand() AS x FROM t) SELECT p.a FROM r p JOIN r q ON p.a = q.a WHERE p.x > 0.5",
    ),
    (
        "inline_cte_keeps_one_inlines_other",
        "WITH r AS (SELECT a, rand() AS x FROM t), v AS (SELECT a FROM u WHERE d = 'z') SELECT p.a FROM r p JOIN r q ON p.a = q.a JOIN v ON v.a = p.a WHERE p.x > 0.5",
    ),
    (
        "inline_cte_nondeterministic_once",
        "WITH r AS (SELECT a, rand() AS x FROM t) SELECT a FROM r WHERE a = 1",
    ),
    (
        "push_cross",
        "SELECT t.a FROM t, u WHERE t.a = u.a AND t.b = 'x' AND u.d = 'y' AND 1 = 1",
    ),
    (
        "push_or_extract",
        "SELECT t.a FROM t JOIN u ON t.a = u.a WHERE (t.b = 'x' AND u.d = 'y') OR (t.b = 'z' AND u.d = 'w')",
    ),
    (
        "push_or_no_extract",
        "SELECT t.a FROM t JOIN u ON t.a = u.a WHERE t.b = 'x' OR u.d = 'y'",
    ),
    (
        "push_left",
        "SELECT t.a FROM t LEFT JOIN u ON t.a = u.a AND u.d = 'y' AND t.b = 'x' WHERE t.c > 1",
    ),
    (
        "push_left_rejects",
        "SELECT t.a FROM t LEFT JOIN u ON t.a = u.a WHERE u.d = 'y'",
    ),
    (
        "push_left_keeps",
        "SELECT t.a FROM t LEFT JOIN u ON t.a = u.a WHERE u.d IS NULL OR t.b = 'x'",
    ),
    (
        "push_right",
        "SELECT t.a FROM t RIGHT JOIN u ON t.a = u.a AND t.b = 'x' AND u.d = 'y' WHERE u.a > 1 AND t.c > 1",
    ),
    (
        "push_full",
        "SELECT t.a FROM t FULL JOIN u ON t.a = u.a AND t.b = 'x' WHERE t.c > 1",
    ),
    (
        "push_full_right",
        "SELECT t.a FROM t FULL JOIN u ON t.a = u.a WHERE u.d = 'y'",
    ),
    (
        "push_full_both",
        "SELECT t.a FROM t FULL JOIN u ON t.a = u.a WHERE u.d = 'y' AND t.b = 'x'",
    ),
    (
        "push_semi",
        "SELECT a FROM t LEFT SEMI JOIN u ON t.a = u.a AND u.d = 'y' AND t.b = 'x' WHERE t.c > 1",
    ),
    (
        "push_anti",
        "SELECT a FROM t LEFT ANTI JOIN u ON t.a = u.a AND u.d = 'y' AND t.b = 'x' WHERE t.c > 1",
    ),
    (
        "push_self_join",
        "SELECT x.a FROM t x JOIN t y ON x.a = y.c WHERE y.b = 'q'",
    ),
    (
        "push_subquery",
        "SELECT a FROM t WHERE a IN (SELECT a FROM u WHERE d = 'y') AND EXISTS (SELECT 1 FROM u WHERE u.a = t.a)",
    ),
    (
        "push_correlated_join",
        "SELECT t.a FROM t JOIN u ON t.a = u.a WHERE t.c > (SELECT count(*) FROM u u2 WHERE u2.d = t.b AND u2.a = u.a)",
    ),
    // Inferred join filters (T072b unit 3; Spark 4.2 plans in
    // tests/fixtures/spark-4.2.0/inferred-join-filters.json).
    (
        "infer_inner_literal",
        "SELECT t.a FROM t JOIN u ON t.a = u.a WHERE u.a = 5",
    ),
    (
        "infer_inner_range_and_in",
        "SELECT t.a FROM t JOIN u ON t.a = u.a WHERE t.a > 3 AND t.a <= 9 AND u.a IN (4, 5, 6)",
    ),
    (
        // The inner join's key `u.a` is nullable: its inferred `isnotnull`
        // above the outer join makes it an inner join (no row is lost: a
        // NULL `u.a` never matches `t2.a`).
        "infer_outer_to_inner_by_inferred_key",
        "SELECT t.a FROM t LEFT JOIN u ON t.a = u.a JOIN t t2 ON u.a = t2.a",
    ),
    (
        // Each branch of the union gets the key's filter; a second run finds
        // it in every branch (`held` over a positional union).
        "infer_into_union_branches",
        "SELECT x.a FROM (SELECT a FROM t UNION ALL SELECT a FROM u) x JOIN t t2 ON x.a = t2.a WHERE t2.a = 3",
    ),
    (
        // Through a grouped aggregate's key (pushdown moves the filter below
        // it; a second run finds it there).
        "infer_through_aggregate_key",
        "SELECT g.a FROM (SELECT a, count(*) AS n FROM t GROUP BY a) g JOIN u ON g.a = u.a WHERE u.a < 4",
    ),
    (
        "infer_through_two_joins",
        "SELECT t.a FROM t JOIN u ON t.a = u.a JOIN t t2 ON u.a = t2.a WHERE t2.a = 7",
    ),
    (
        // Two instances of `t` (a `Shift` each) need different filters:
        // the first gets `a = 7` through `t.a = u.a` and `c = 2` through
        // `t.c = t2.c`, the second only `c = 2`, never `a = 7` (round-2
        // review M2: a `shift`/`unshift` sign error would cross them).
        "infer_self_join_different_filters",
        "SELECT t.a FROM t JOIN u ON t.a = u.a JOIN t t2 ON t.c = t2.c WHERE u.a = 7 AND t2.c = 2",
    ),
    (
        // A `NOT IN` subquery is a null-aware anti join: no `=` key, so
        // nothing is added to its right side (an `isnotnull` there would
        // change rows); the inner join's key still gets its filters.
        "infer_not_in_beside_inferred_key",
        "SELECT t.a FROM t JOIN u ON t.a = u.a WHERE u.a = 5 AND t.a NOT IN (SELECT a FROM u)",
    ),
    (
        "infer_left_outer_preserved_side_kept",
        "SELECT t.a FROM t LEFT JOIN (SELECT a FROM u WHERE a = 5) v ON t.a = v.a",
    ),
    (
        "infer_left_outer_to_null_side",
        "SELECT t.a FROM t LEFT JOIN u ON t.a = u.a WHERE t.a = 5",
    ),
    (
        "infer_right_outer_to_null_side",
        "SELECT u.a FROM t RIGHT JOIN u ON t.a = u.a WHERE u.a = 5",
    ),
    (
        "infer_left_semi_both",
        "SELECT a FROM t LEFT SEMI JOIN u ON t.a = u.a AND u.a < 3",
    ),
    (
        "infer_left_anti_right_only",
        "SELECT a FROM t LEFT ANTI JOIN (SELECT a FROM u WHERE a = 5) v ON t.a = v.a WHERE t.a > 1",
    ),
    (
        "infer_full_outer_none",
        "SELECT x.a FROM (SELECT a FROM t WHERE a = 5) x FULL JOIN u ON x.a = u.a",
    ),
    (
        "infer_null_safe_key",
        "SELECT t.a FROM t JOIN u ON t.a <=> u.a WHERE u.a = 5",
    ),
    (
        "infer_cast_key_no_move",
        "SELECT t.a FROM t JOIN u ON CAST(t.a AS STRING) = u.d WHERE u.d = '5'",
    ),
    (
        "infer_no_substitution",
        "SELECT t.a FROM t JOIN u ON t.a = u.a WHERE u.a + 1 > 5 AND (u.a = 1 OR u.a = 2)",
    ),
    (
        "infer_string_key",
        "SELECT t.a FROM t JOIN u ON t.b = u.d WHERE u.d = 'x'",
    ),
    (
        // TPC-DS q78's shape: the preserved side's filter reaches the null
        // side of a left outer join through an aliasing projection and a
        // grouped aggregate's key (Spark's `Project` / `Aggregate`
        // `validConstraints`), so `u` is filtered before its aggregate.
        "infer_left_outer_through_aggregate_alias",
        "SELECT g.y, h.m FROM (SELECT a AS y, count(*) AS n FROM t WHERE a = 5 GROUP BY a) g LEFT JOIN (SELECT a AS y2, count(*) AS m FROM u GROUP BY a) h ON g.y = h.y2",
    ),
    (
        // A computed column is not the column its constraint reads: `u`
        // gets only the key's `isnotnull`, never `a = 5`.
        "infer_not_through_computed_column",
        "SELECT g.k FROM (SELECT a + 1 AS k FROM t WHERE a = 5) g JOIN u ON g.k = u.a",
    ),
    (
        // A rollup's key is NULL in its subtotal rows: `a = 5` does not hold
        // of its output, so the null side gets nothing.
        "infer_not_through_rollup",
        "SELECT g.a FROM (SELECT a, count(*) AS n FROM t WHERE a = 5 GROUP BY ROLLUP(a)) g LEFT JOIN u ON g.a = u.a",
    ),
    (
        // TPC-DS q78's second join: the preserved side's constraints hold of
        // a left outer join's output (Spark's `Join.validConstraints`), so
        // `a = 5` reaches the null side of the next left outer join too.
        "infer_left_outer_chain",
        "SELECT g.a, h1.d, h2.d FROM (SELECT a FROM t WHERE a = 5) g LEFT JOIN u h1 ON g.a = h1.a LEFT JOIN u h2 ON g.a = h2.a",
    ),
    (
        // One column passed on under two names: the filter on the first
        // name holds of the second, which the join reads, so `u` gets
        // `a = 5` in the first optimization (with only the first name
        // spelled, pruning `c0` let a second one find it: not a fixed point).
        "infer_through_second_alias",
        "SELECT g.c1 FROM (SELECT a AS c0, a AS c1 FROM t) g JOIN u ON g.c1 = u.a WHERE g.c0 = 5",
    ),
    (
        // The mirror: through a right outer join's preserved (right) side.
        "infer_right_outer_chain",
        "SELECT g.a, h1.d, h2.d FROM u h2 RIGHT JOIN (u h1 RIGHT JOIN (SELECT a FROM t WHERE a = 5) g ON h1.a = g.a) ON h2.a = g.a",
    ),
    (
        // A left semi join's output is its left rows: `a = 5` reaches `h2`.
        "infer_left_semi_chain",
        "SELECT g.a, h2.d FROM (SELECT a FROM t WHERE a = 5) g LEFT SEMI JOIN u h1 ON g.a = h1.a LEFT JOIN u h2 ON g.a = h2.a",
    ),
    (
        // A left anti join's too.
        "infer_left_anti_chain",
        "SELECT g.a, h2.d FROM (SELECT a FROM t WHERE a = 5) g LEFT ANTI JOIN u h1 ON g.a = h1.a LEFT JOIN u h2 ON g.a = h2.a",
    ),
    (
        // `EXISTS .. OR` is an existence join over `t`'s rows: `a = 5` passes it.
        "infer_existence_chain",
        "SELECT g.a, h2.d FROM (SELECT a FROM t WHERE a = 5 AND (EXISTS (SELECT 1 FROM u x WHERE x.a = t.a) OR t.b > 100)) g LEFT JOIN u h2 ON g.a = h2.a",
    ),
    (
        // A correlated scalar subquery without an aggregate is a single join
        // (every outer row, at most one match): `a = 5` passes it.
        "infer_single_chain",
        "SELECT g.a, g.m, h2.d FROM (SELECT a, (SELECT x.d FROM u x WHERE x.a = t.a) AS m FROM t WHERE a = 5) g LEFT JOIN u h2 ON g.a = h2.a",
    ),
    (
        // A left outer join's null side passes nothing: `h1.a = 5` (moved into
        // the right input by pushdown) does not reach `h2`, which gets only its
        // key's `isnotnull`.
        "infer_not_from_outer_condition",
        "SELECT g.a, h1.d, h2.d FROM (SELECT a FROM t) g LEFT JOIN u h1 ON g.a = h1.a AND h1.a = 5 LEFT JOIN u h2 ON g.a = h2.a",
    ),
    (
        // A left outer join's condition holds only of matched rows: `g.a = 5`
        // on the preserved side of the ON clause (pushdown cannot move it) is
        // not passed on, so `h2` gets only its key's `isnotnull` (filtering `h2`
        // to `a = 5` would null the matches of rows with `g.a != 5`).
        "infer_not_from_outer_condition_preserved_side",
        "SELECT g.a, h1.d, h2.d FROM (SELECT a FROM t) g LEFT JOIN u h1 ON g.a = h1.a AND g.a = 5 LEFT JOIN u h2 ON g.a = h2.a",
    ),
    (
        // A literal over a column a projection keeps, inferred below it: the
        // inner join already puts `b = 'x'` on `t` (the bottom-up pass), so the
        // outer `u` gets `d = 'x'` (a whole-plan check; the dropped-column
        // arms are pinned by the `_alias_` and `_grouped_` cases below).
        "infer_through_dropped_column",
        "SELECT x.b FROM (SELECT t.b FROM t JOIN u y ON t.a = y.a WHERE t.b = y.d AND y.d = 'x') x JOIN u ON x.b = u.d",
    ),
    (
        // The same under an aggregate grouped by `t.b` (a whole-plan check).
        "infer_through_aggregate_dropped_column",
        "SELECT x.b FROM (SELECT t.b, count(*) AS n FROM t JOIN u y ON t.a = y.a WHERE t.b = y.d AND y.d = 'x' GROUP BY t.b) x JOIN u ON x.b = u.d",
    ),
    (
        // `= 5` reaches the kept `o_custkey` only through the dropped
        // `o_orderkey` (one scan, so no join below infers it first): an
        // aliasing projection passes its input's constraints beside the
        // renamed ones, so `customer` gets `c_custkey = 5`. The renamed ones
        // alone (none: each reads the dropped column) would give it nothing.
        "infer_through_alias_dropped_column",
        "SELECT x.o_custkey, x.k FROM (SELECT o_custkey, o_totalprice AS k FROM orders WHERE o_custkey = o_orderkey AND o_orderkey = 5) x JOIN customer ON x.o_custkey = c_custkey",
    ),
    (
        // The same through an aggregate grouped by `o_custkey`.
        "infer_through_grouped_dropped_column",
        "SELECT x.o_custkey FROM (SELECT o_custkey, count(*) AS n FROM orders WHERE o_custkey = o_orderkey AND o_orderkey = 5 GROUP BY o_custkey) x JOIN customer ON x.o_custkey = c_custkey",
    ),
    (
        // A full outer join null-extends both sides: `a = 5` does not hold of
        // its output, so `h2` gets nothing from it.
        "infer_not_through_full_outer",
        "SELECT g.a, h2.d FROM (SELECT a FROM t WHERE a = 5) g FULL JOIN u h1 ON g.a = h1.a LEFT JOIN u h2 ON g.a = h2.a",
    ),
    // Restricting an aggregate to the keys its join can match.
    (
        "restrict_scalar_avg",
        "SELECT a FROM t WHERE b = 'x' AND c > (SELECT avg(u.a) FROM u WHERE u.a = t.a)",
    ),
    (
        "restrict_count_bug",
        "SELECT a, (SELECT count(*) FROM u WHERE u.a = t.a) AS n FROM t WHERE b = 'x'",
    ),
    (
        "restrict_duplicate_keys",
        "SELECT t.a FROM t JOIN u ON t.a = u.a WHERE t.b = 'x' AND t.c > (SELECT max(u2.a) FROM u u2 WHERE u2.a = t.a)",
    ),
    (
        "restrict_two_keys",
        "SELECT a FROM t WHERE b = 'x' AND c > (SELECT count(*) FROM u WHERE u.a = t.a AND u.d = t.b)",
    ),
    (
        "restrict_in_having",
        "SELECT a FROM t WHERE b = 'x' AND a IN (SELECT a FROM u GROUP BY a HAVING count(*) > 1)",
    ),
    (
        "restrict_equality_only",
        "SELECT t.a FROM t JOIN (SELECT a, count(*) AS n FROM u GROUP BY a) g ON t.a = g.a AND t.c > g.n WHERE t.b = 'x'",
    ),
    (
        "restrict_right_outer",
        "SELECT t.a, g.n FROM (SELECT a, count(*) AS n FROM u GROUP BY a) g RIGHT JOIN (SELECT a FROM t WHERE b = 'x') t ON g.a = t.a",
    ),
    (
        "restrict_renamed_key",
        "SELECT t.a FROM t JOIN (SELECT k, n FROM (SELECT a AS k, count(*) AS n FROM u GROUP BY a) WHERE n > 1) g ON t.a = g.k WHERE t.b = 'x' AND t.c < (SELECT max(c) FROM t)",
    ),
    // An aggregate over an aggregate: restricted at both levels at once.
    (
        "restrict_nested",
        "SELECT x1.c1 AS c0, count(*) AS c1 FROM (SELECT a + 1 AS c0, d AS c1 FROM u WHERE d >= 'x') x1 LEFT SEMI JOIN (SELECT x4.c0, count(*) AS c1 FROM (SELECT c AS c0, count(*) AS c1 FROM t WHERE NOT (coalesce(a, 3) = 3) GROUP BY c) x4 GROUP BY x4.c0) x3 ON x1.c0 = x3.c0 AND x3.c1 IN (3, -2) WHERE x1.c1 IS NOT NULL GROUP BY x1.c1",
    ),
    (
        "restrict_below_semi",
        "SELECT t.a FROM t JOIN (SELECT a, count(*) AS n FROM u WHERE d IN (SELECT b FROM t WHERE c > 0) GROUP BY a) g ON t.a = g.a WHERE t.b = 'x'",
    ),
    (
        // The NOT EXISTS twin of `restrict_below_semi`. Restriction does not
        // fire here under `AllDistinct` (no restriction semi join in the
        // plan), so this pins the plan and its fixed point only; the walk of
        // `restrict::restricted` through anti joins is not reached.
        "restrict_below_anti",
        "SELECT t.a FROM t JOIN (SELECT a, count(*) AS n FROM u WHERE d IN (SELECT b FROM t WHERE c > 0) AND NOT EXISTS (SELECT * FROM t t2 WHERE t2.c = u.d) GROUP BY a) g ON t.a = g.a WHERE t.b = 'x'",
    ),
    (
        // A FROM subquery's projection between a semi and an anti join: the
        // plan was not a fixed point before the stacks were sorted after the
        // final pruning (a `Project` still stands between the two joins in
        // the result, so no merged stack is sorted here).
        "semi_order_through_subquery",
        "SELECT s.a FROM (SELECT a, b FROM t WHERE EXISTS (SELECT * FROM u WHERE u.a = t.a)) s WHERE NOT EXISTS (SELECT * FROM u WHERE u.d = s.b)",
    ),
    (
        "restrict_not_global",
        "SELECT t.a FROM t JOIN (SELECT count(*) AS n FROM u) g ON t.c = g.n WHERE t.b = 'x'",
    ),
    (
        "restrict_not_nondeterministic_input",
        "SELECT t.a FROM t JOIN (SELECT a, count(*) AS n FROM u WHERE rand() > 0.5 GROUP BY a) g ON t.a = g.a WHERE t.b = 'x'",
    ),
    (
        "restrict_not_subquery_key",
        "SELECT t.a FROM t JOIN (SELECT a, count(*) AS n FROM u GROUP BY a) g ON t.a + (SELECT max(a) FROM u) = g.a WHERE t.b = 'x'",
    ),
    // A key that can raise is never evaluated on rows the join skips.
    (
        "restrict_not_raising_key_above_having",
        "SELECT t.a FROM t JOIN (SELECT d, count(*) AS n FROM u GROUP BY d HAVING count(*) > 1) g ON t.a = CAST(g.d AS INT) WHERE t.b = 'x'",
    ),
    (
        "restrict_not_raising_domain_key",
        "SELECT t.a FROM t JOIN (SELECT a, count(*) AS n FROM u GROUP BY a) g ON CAST(t.b AS INT) = g.a WHERE t.c = 1",
    ),
    (
        "restrict_through_inner_join",
        "SELECT t.a FROM (SELECT a, count(*) AS n FROM u GROUP BY a) g CROSS JOIN u v JOIN t ON g.a = t.a WHERE t.b = 'x'",
    ),
    (
        "restrict_not_key_across_join",
        "SELECT t.a FROM (SELECT a, count(*) AS n FROM u GROUP BY a) g CROSS JOIN u v JOIN t ON g.a + v.a = t.a WHERE t.b = 'x'",
    ),
    (
        "restrict_not_inequality",
        "SELECT t.a FROM t JOIN (SELECT a, count(*) AS n FROM u GROUP BY a) g ON t.a < g.a WHERE t.b = 'x'",
    ),
    (
        "restrict_not_null_safe",
        "SELECT t.a FROM t JOIN (SELECT a, count(*) AS n FROM u GROUP BY a) g ON t.a <=> g.a WHERE t.b = 'x'",
    ),
    (
        "restrict_not_preserved",
        "SELECT g.a FROM (SELECT a, count(*) AS n FROM u GROUP BY a) g LEFT JOIN t ON t.a = g.a AND t.b = 'x'",
    ),
    (
        "restrict_not_nondeterministic_aggregate",
        "SELECT t.a, g.f FROM t JOIN (SELECT a, nondeterministic_first(d) AS f FROM u GROUP BY a) g ON t.a = g.a WHERE t.b = 'x'",
    ),
    (
        "restrict_not_nondeterministic_domain",
        "SELECT t.a FROM (SELECT a FROM t WHERE b = 'x' AND rand() > 0.5) t JOIN (SELECT a, count(*) AS n FROM u GROUP BY a) g ON t.a = g.a",
    ),
    (
        "restrict_not_floating_key",
        "SELECT t.a FROM t JOIN (SELECT CAST(a AS DOUBLE) AS k, count(*) AS n FROM u GROUP BY CAST(a AS DOUBLE)) g ON CAST(t.a AS DOUBLE) = g.k WHERE t.b = 'x'",
    ),
    // Projections and limits.
    (
        "collapse",
        "SELECT y + 1 AS z FROM (SELECT x * 2 AS y FROM (SELECT a + 1 AS x FROM t))",
    ),
    (
        "collapse_twice_used",
        "SELECT y + y AS z FROM (SELECT a + 1 AS y FROM t)",
    ),
    (
        "collapse_aggregate",
        "SELECT n * 2 AS m FROM (SELECT a, count(*) AS n FROM t GROUP BY a)",
    ),
    (
        "limit_limit",
        "SELECT * FROM (SELECT a FROM t LIMIT 5) LIMIT 3",
    ),
    (
        "limit_limit_larger",
        "SELECT * FROM (SELECT a FROM t LIMIT 3) LIMIT 5",
    ),
    (
        "limit_top_n",
        "SELECT a, a + 1 AS x FROM t ORDER BY a LIMIT 4",
    ),
    (
        "limit_left",
        "SELECT t.a, u.d FROM t LEFT JOIN u ON t.a = u.a LIMIT 2",
    ),
    (
        "limit_right",
        "SELECT t.a, u.d FROM t RIGHT JOIN u ON t.a = u.a LIMIT 2",
    ),
    (
        "limit_left_bounded",
        "SELECT x.a FROM (SELECT a FROM t LIMIT 1) x LEFT JOIN u ON x.a = u.a LIMIT 2",
    ),
    (
        "push_with_cte",
        "SELECT * FROM (WITH v AS (SELECT a FROM t) SELECT a FROM v) WHERE a = 1",
    ),
    (
        "dedupe_cast_outer",
        "SELECT a FROM t WHERE CAST(c AS INT) = a AND CAST(c AS INT) = a AND EXISTS (SELECT 1 FROM u WHERE u.a = t.a AND u.a = t.a)",
    ),
    // Nondeterminism: nothing moves past, merges with or inlines `rand()`.
    (
        "rand_project",
        "SELECT a FROM (SELECT a, rand() AS r FROM t) WHERE r > 0.5 AND a > 1",
    ),
    (
        "rand_prefix",
        "SELECT t.a FROM t JOIN u ON t.a = u.a WHERE rand() > 0.5 AND t.b = 'x'",
    ),
    (
        "rand_filters",
        "SELECT a FROM (SELECT a FROM t WHERE rand() > 0.5) WHERE a > 1 AND rand() > 0.5 AND rand() > 0.5",
    ),
    (
        "rand_collapse",
        "SELECT r + 1 AS s FROM (SELECT rand() AS r FROM t)",
    ),
    (
        "rand_limit",
        "SELECT r FROM (SELECT rand() AS r FROM t) LIMIT 1",
    ),
    (
        "first_aggregate",
        "SELECT k, f FROM (SELECT a AS k, nondeterministic_first(b) AS f FROM t GROUP BY a) WHERE k > 1",
    ),
    (
        "collapse_passthrough",
        "SELECT x + 1 AS y, b FROM (SELECT a + 1 AS x, b FROM t)",
    ),
    (
        "collapse_subquery",
        "SELECT x, (SELECT max(a) FROM u) AS m FROM (SELECT a + 1 AS x FROM t)",
    ),
    (
        "collapse_aggregate_subquery",
        "SELECT n, (SELECT max(a) FROM u) AS m FROM (SELECT count(*) AS n FROM t GROUP BY a)",
    ),
    (
        "limit_global_aggregate",
        "SELECT x.n FROM (SELECT count(*) AS n FROM t) x LEFT JOIN u ON x.n = u.a LIMIT 2",
    ),
    (
        "limit_semi",
        "SELECT y.a FROM (SELECT a FROM t LEFT SEMI JOIN u ON t.a = u.a ORDER BY a LIMIT 1) y LEFT JOIN u ON y.a = u.a LIMIT 2",
    ),
    (
        "case_no_else_is_null",
        "SELECT a FROM t WHERE (CASE WHEN a IS NULL THEN 1 WHEN false THEN 2 END) IS NULL",
    ),
    (
        "case_no_else_not_null",
        "SELECT x FROM (SELECT CASE WHEN a IS NULL THEN 1 WHEN false THEN 2 END AS x FROM t) WHERE x IS NOT NULL",
    ),
    (
        "group_by_expression",
        "SELECT NOT (a < 1) AS x FROM t GROUP BY a < 1",
    ),
    (
        "group_by_expression_collapse",
        "SELECT NOT k AS x FROM (SELECT a < 1 AS k FROM t GROUP BY a < 1)",
    ),
    // Column pruning.
    ("prune_count", "SELECT count(*) AS n FROM t"),
    (
        "prune_join",
        "SELECT t.b FROM t JOIN u ON t.a = u.a WHERE t.c > 1",
    ),
    (
        "prune_alias_columns",
        "SELECT q FROM (SELECT a, b, c FROM t) AS x (p, q, r)",
    ),
    (
        "prune_aggregate",
        "SELECT k FROM (SELECT a AS k, count(*) AS n, max(b) AS m FROM t GROUP BY a)",
    ),
    (
        "prune_exists",
        "SELECT a FROM t WHERE EXISTS (SELECT * FROM u WHERE u.a = t.a)",
    ),
    // Existence joins (EXISTS / IN inside OR or a select list): every left
    // row survives; a left-only conjunct stays in the condition, a filter
    // that reads `exists` stays above, and nothing restricts the left side.
    (
        "existence_or",
        "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.a) OR b = 'x'",
    ),
    (
        "existence_left_only_conjunct",
        "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a = t.a AND t.c > 3 AND u.d = 'y') OR b = 'x'",
    ),
    (
        "existence_filter_above",
        "SELECT a FROM (SELECT a, b, EXISTS (SELECT 1 FROM u WHERE u.a = t.a) AS e FROM t) WHERE (e OR b = 'x') AND a > 1",
    ),
    (
        "existence_not_in",
        "SELECT a FROM t WHERE a NOT IN (SELECT a FROM u) OR b = 'x'",
    ),
    (
        "existence_limit",
        "SELECT a, EXISTS (SELECT 1 FROM u WHERE u.a = t.a) AS e FROM t LIMIT 2",
    ),
    // Grouping sets: the expansion keeps what the aggregate reads.
    (
        "expand_rollup",
        "SELECT a, sum(c) FROM t GROUP BY ROLLUP(a, b)",
    ),
    (
        "expand_cube_pruned",
        "SELECT count(*) FROM t GROUP BY CUBE(a, b)",
    ),
    (
        "expand_grouping_sets",
        "SELECT a, grouping(a), grouping_id(a, b), sum(c) FROM t WHERE c > 1 GROUP BY GROUPING SETS ((a), (b), ())",
    ),
    (
        "expand_duplicate_sets",
        "SELECT a, sum(c) FROM t GROUP BY GROUPING SETS ((a), (a))",
    ),
    // `DISTRIBUTE BY`: filters move below it, columns it reads stay under a
    // `count(*)`, and an outer one directly over another drops the inner one
    // (Spark's `CollapseRepartition`), unless a local sort sits between them.
    (
        "repartition_filter_below",
        "SELECT * FROM (SELECT a, b FROM t DISTRIBUTE BY CAST(b AS INT)) WHERE a > 1",
    ),
    (
        "repartition_kept_under_count",
        "SELECT count(*) FROM (SELECT a FROM t DISTRIBUTE BY a + 1)",
    ),
    (
        "repartition_collapse",
        "SELECT * FROM (SELECT a, b FROM t DISTRIBUTE BY CAST(b AS INT)) DISTRIBUTE BY a",
    ),
    (
        "repartition_sort_keeps_both",
        "SELECT * FROM (SELECT a, b FROM t DISTRIBUTE BY CAST(b AS INT) SORT BY a) DISTRIBUTE BY a",
    ),
];

#[test]
fn rules() {
    let ctx = support::ctx();
    for (name, sql) in CASES {
        let plan = support::resolve(sql, &ctx);
        let optimized = optimize_with(&plan, &support::AllDistinct).unwrap();
        assert_eq!(
            optimized.root().resolved_output(),
            plan.root().resolved_output(),
            "{name} keeps its output"
        );
        let again = optimize_with(&optimized, &support::AllDistinct).unwrap();
        assert!(
            again.structurally_eq(&optimized),
            "{name} is a fixed point:\nFIRST\n{}\nAGAIN\n{}",
            optimized.root(),
            again.root()
        );
        insta::assert_snapshot!(*name, optimized.root().to_string(), sql);
        // Limits and nondeterministic calls choose rows; the interpreter
        // keeps numbers in unbounded fixed point, without NaN or integral
        // overflow (whose ANSI error or legacy wrap it does not model).
        let skip = [
            "LIMIT",
            "rand()",
            "nondeterministic_first(",
            "DOUBLE",
            "1.0F",
        ];
        let overflows = ["fold_arith", "fold_int_overflow", "fold_negative"];
        if !skip.iter().any(|s| sql.contains(s)) && !overflows.contains(name) {
            for seed in 1..=8 {
                // TPC-H tables too: the dropped-column cases need two
                // same-typed columns of one scan, which `t` and `u` lack.
                let mut db = data::small(seed);
                db.tables.extend(data::tpch(seed, 40).tables);
                let want = eval::rows(&db, plan.root());
                assert_eq!(
                    eval::rows(&db, optimized.root()),
                    want,
                    "{name}, seed {seed}"
                );
            }
        }
    }
}

#[test]
fn an_expansion_has_a_copy_of_its_rows_per_projection() {
    let ctx = support::ctx();
    let rows = |sql: &str| {
        let plan = support::resolve(sql, &ctx);
        let optimized = optimize(&plan).unwrap();
        let mut node = Arc::clone(optimized.root());
        while !matches!(node.node, PlanNode::Expand { .. }) {
            let mut next = None;
            node.for_each_child(&mut |c| next = Some(Arc::clone(c)));
            node = next.expect("an expansion below");
        }
        krishiv_optimizer::estimated_rows(&node, &krishiv_optimizer::NoStatistics)
    };
    let one_set = rows("SELECT a FROM t GROUP BY GROUPING SETS ((a), (a))");
    let four_sets = rows("SELECT count(*) FROM t GROUP BY CUBE(a, b)");
    assert_eq!(one_set, 2_000_000.0, "duplicate sets double the rows");
    assert_eq!(four_sets, 4_000_000.0, "a 2-cube quadruples the rows");
}

#[test]
fn expansion_copies_keep_their_input_ndv() {
    #[derive(Debug)]
    struct Stats(HashMap<String, TableStats>);
    impl Statistics for Stats {
        fn table(&self, scan: &Scan) -> Option<TableStats> {
            let name = match &scan.source {
                krishiv_plan::ReadSource::Table { name, .. } => name.last()?.clone(),
                _ => return None,
            };
            self.0.get(&name).cloned()
        }
    }
    let stats = Stats(HashMap::from([(
        "t".to_owned(),
        TableStats {
            rows: 1_000,
            columns: HashMap::from([(
                "a".to_owned(),
                ColumnStats {
                    avg_width: None,
                    source: StatSource::default(),
                    distinct: Some(10),
                    nulls: Some(0),
                    min: None,
                    max: None,
                },
            )]),
        },
    )]));
    let ctx = support::ctx();
    let plan = support::resolve("SELECT a FROM t GROUP BY GROUPING SETS ((a), (a))", &ctx);
    let optimized = optimize(&plan).unwrap();
    // Two projections of 1,000 rows; the grouping copy has 10 distinct
    // values, the id one and the position two: 20 groups, not 2,000 rows.
    assert_eq!(
        krishiv_optimizer::estimated_rows(optimized.root(), &stats),
        20.0
    );
}

#[test]
fn top_n_is_detected() {
    let ctx = support::ctx();
    let plan = support::resolve("SELECT a, b FROM t ORDER BY a LIMIT 4", &ctx);
    let optimized = optimize(&plan).unwrap();
    let top = TopN::detect(optimized.root()).unwrap();
    assert_eq!((top.limit, top.order.len()), (4, 1));
    assert!(TopN::detect(top.input).is_none());
    let plan = support::resolve("SELECT a FROM t LIMIT 4", &ctx);
    assert!(TopN::detect(optimize(&plan).unwrap().root()).is_none());
}

#[test]
fn unresolved_plans_are_rejected() {
    let plan = Plan::try_new(LogicalPlan::table(["t"])).unwrap();
    let err = optimize(&plan).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::InternalError);
}

#[test]
fn deep_plans_run_on_a_big_stack() {
    let mut sql = "SELECT a, b FROM t".to_owned();
    for _ in 0..100 {
        sql = format!("SELECT a, b FROM ({sql}) WHERE a > 1");
    }
    let plan = support::resolve(&sql, &support::ctx());
    let optimized = optimize(&plan).unwrap();
    assert_eq!(
        optimized.root().to_string(),
        "Filter (a#0 > 1)\n+- Scan spark_catalog.default.t [a#0, b#1]\n"
    );
}

#[test]
fn renaming_aliases_keep_their_input() {
    let plan = support::resolve("SELECT a, b, c FROM t", &support::ctx());
    let renamed = LogicalPlan::new(PlanNode::SubqueryAlias {
        input: Arc::clone(plan.root()),
        alias: "x".into(),
        columns: vec!["p".into(), "q".into(), "r".into()],
    });
    let project = LogicalPlan::new(PlanNode::Project {
        input: Arc::new(renamed),
        exprs: vec![Arc::new(Expr::new(ExprNode::Resolved(
            ResolvedExpr::Column(plan.root().resolved_output().unwrap()[0].clone()),
        )))],
    });
    let optimized = optimize(&Plan::try_new(project).unwrap()).unwrap();
    insta::assert_snapshot!(optimized.root().to_string(), @r"
    Project [a#0]
    +- SubqueryAlias x (p, q, r)
       +- Scan spark_catalog.default.t [a#0, b#1, c#2]
    ");
}

#[test]
fn limit_and_offset_pass_projections() {
    let ctx = support::ctx();
    // The sort column is not selected: the projection that drops it is
    // between the `OFFSET` and the sort.
    let plan = support::resolve("SELECT b FROM t ORDER BY a, b LIMIT 2 OFFSET 1", &ctx);
    let optimized = optimize(&plan).unwrap();
    assert!(optimize(&optimized).unwrap().structurally_eq(&optimized));
    let mut p = optimized.root();
    while let PlanNode::Project { input, .. } = &p.node {
        p = input;
    }
    let PlanNode::Limit { input, .. } = &p.node else {
        panic!("{}", optimized.root());
    };
    let PlanNode::Offset { input, .. } = &input.node else {
        panic!("{}", optimized.root());
    };
    assert!(
        matches!(input.node, PlanNode::Sort { global: true, .. }),
        "{}",
        optimized.root()
    );
    for seed in 1..=8 {
        let db = data::small(seed);
        assert_eq!(
            eval::rows(&db, optimized.root()),
            eval::rows(&db, plan.root()),
            "seed {seed}"
        );
    }
}

#[test]
fn limits_pass_long_projection_runs_at_once() {
    let mut sql = "SELECT a AS x FROM t".to_owned();
    for _ in 0..150 {
        sql = format!("SELECT x + x AS x FROM ({sql})");
    }
    let plan = support::resolve(&format!("{sql} LIMIT 2"), &support::ctx());
    let optimized = optimize(&plan).unwrap();
    assert!(optimize(&optimized).unwrap().structurally_eq(&optimized));
    let mut p = optimized.root();
    while let PlanNode::Project { input, .. } = &p.node {
        p = input;
    }
    assert!(
        matches!(p.node, PlanNode::Limit { .. }),
        "{}",
        optimized.root()
    );
}

#[test]
fn shared_expressions_stay_linear() {
    let base = support::resolve("SELECT a FROM t", &support::ctx());
    let PlanNode::Project { input: scan, exprs } = &base.root().node else {
        panic!("{}", base.root());
    };
    let call = |op: Builtin, args: Vec<Arc<Expr>>, data_type: DataType| {
        Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
            ResolvedFunction {
                id: FunctionId::Builtin(op),
                kind: FunctionKind::Scalar,
                args,
                distinct: false,
                filter: None,
                within_group: Vec::new(),
                data_type,
                nullable: true,
                deterministic: true,
                ansi: None,
            },
        ))))
    };
    // `c = c + c`, 40 times: a DAG of 40 distinct nodes, 2^40 paths.
    let mut e = Arc::clone(&exprs[0]);
    for _ in 0..40 {
        e = call(
            Builtin::Add,
            vec![Arc::clone(&e), Arc::clone(&e)],
            DataType::Integer,
        );
    }
    let zero = Arc::new(Expr::literal(Literal::Integer(0)));
    let gt = call(Builtin::Gt, vec![e, zero], DataType::Boolean);
    let both = call(Builtin::And, vec![Arc::clone(&gt), gt], DataType::Boolean);
    let filter = LogicalPlan::new(PlanNode::Filter {
        input: Arc::clone(scan),
        predicate: both,
    });
    let started = std::time::Instant::now();
    let optimized = optimize(&Plan::try_new(filter).unwrap()).unwrap();
    assert!(started.elapsed().as_secs() < 5, "{:?}", started.elapsed());
    // The filter stays on top: common-subexpression elimination may only
    // add its projection (and the output-restoring projection, when the
    // filter is the root) below it.
    match &optimized.root().node {
        PlanNode::Filter { .. } => {}
        PlanNode::Project { input, exprs }
            if exprs
                .iter()
                .all(|e| matches!(e.node, ExprNode::Resolved(ResolvedExpr::Column(_))))
                && matches!(input.node, PlanNode::Filter { .. }) => {}
        _ => panic!("{}", optimized.root()),
    }
}

/// Windows nobody reads are dropped (Spark's `ColumnPruning`), the others
/// keep only the columns they need below them; a filter on a window's
/// result stays above it, one on its partitioning columns goes below. Results through the optimizer are checked end to
/// end against Spark in `krishiv-session`'s `window_goldens`.
#[test]
fn windows_are_pruned() {
    fn windows(p: &krishiv_plan::LogicalPlan) -> usize {
        let mut n = usize::from(matches!(p.node, krishiv_plan::PlanNode::Window { .. }));
        p.for_each_child(&mut |c| n += windows(c));
        n
    }
    let ctx = support::ctx();
    for (name, sql, kept) in [
        (
            "prune_window_unused",
            "SELECT a FROM (SELECT a, rank() OVER (ORDER BY c) AS r FROM t)",
            0,
        ),
        (
            "prune_window_some",
            "SELECT r FROM (SELECT a, b, rank() OVER (ORDER BY c) AS r, sum(c) OVER () AS s FROM t)",
            1,
        ),
        (
            "window_filter_on_partition_key_below",
            "SELECT a FROM (SELECT a, b, rank() OVER (PARTITION BY a ORDER BY c) AS r FROM t) WHERE r = 1 AND a > 0",
            1,
        ),
        (
            "window_filter_on_expression_partition_stays",
            "SELECT k, r FROM (SELECT a + 1 AS k, rank() OVER (PARTITION BY a + 1 ORDER BY c) AS r FROM t) WHERE k > 0",
            1,
        ),
    ] {
        let plan = support::resolve(sql, &ctx);
        let optimized = optimize(&plan).unwrap();
        assert_eq!(
            optimized.root().resolved_output(),
            plan.root().resolved_output(),
            "{name} keeps its output"
        );
        let again = optimize(&optimized).unwrap();
        assert!(again.structurally_eq(&optimized), "{name} is a fixed point");
        assert_eq!(windows(optimized.root()), kept, "{name}");
        insta::assert_snapshot!(name, optimized.root().to_string(), sql);
    }
}

/// Column pruning leaves a file scan no column when nothing above reads one
/// (`count(*)`, Spark's empty `requiredSchema`) when it is Parquet, CSV or
/// JSON; a table scan and a text read keep one.
#[test]
fn a_file_scan_may_read_no_column() {
    let ctx = support::ctx();
    let plan = support::resolve("SELECT count(*) AS n FROM t", &ctx);
    let scan_width = |p: &Plan| {
        let mut node = Arc::clone(p.root());
        loop {
            if let PlanNode::Scan(s) = &node.node {
                return s.output.len();
            }
            let mut next = None;
            node.for_each_child(&mut |c| next = Some(Arc::clone(c)));
            node = next.expect("a scan below");
        }
    };
    assert_eq!(scan_width(&optimize(&plan).unwrap()), 1, "table scan");
    let read_as = |format: &str| {
        let root = Arc::clone(plan.root())
            .transform_up(&mut |n: Arc<LogicalPlan>| {
                Ok::<_, std::convert::Infallible>(match &n.node {
                    PlanNode::Scan(s) => Arc::new(LogicalPlan {
                        node: PlanNode::Scan(Scan {
                            source: krishiv_plan::ReadSource::files(
                                format,
                                Vec::new(),
                                std::collections::BTreeMap::new(),
                            ),
                            ..s.clone()
                        }),
                        origin: n.origin,
                    }),
                    _ => n,
                })
            })
            .unwrap();
        scan_width(&optimize(&Plan::try_new(root).unwrap()).unwrap())
    };
    for format in ["parquet", "csv", "CSV", "json"] {
        assert_eq!(read_as(format), 0, "{format}");
    }
    // A text read keeps its column.
    assert_eq!(read_as("text"), 1, "text");
}

/// A view over files (`CREATE TEMPORARY VIEW hits AS SELECT * FROM
/// parquet.`...``, ClickBench's entry) puts a projection that renames each
/// column above the scan. `count(*)` through it still reads no column: a
/// rename of a bare column changes no value and raises nothing. A projection
/// computing anything (here a cast that could raise) keeps its column.
#[test]
fn a_renaming_projection_lets_a_file_scan_read_no_column() {
    let ctx = support::ctx();
    let width = |sql: &str| {
        let plan = support::resolve(sql, &ctx);
        let root = Arc::clone(plan.root())
            .transform_up(&mut |n: Arc<LogicalPlan>| {
                Ok::<_, std::convert::Infallible>(match &n.node {
                    PlanNode::Scan(s) => Arc::new(LogicalPlan {
                        node: PlanNode::Scan(Scan {
                            source: krishiv_plan::ReadSource::files(
                                "parquet",
                                Vec::new(),
                                std::collections::BTreeMap::new(),
                            ),
                            ..s.clone()
                        }),
                        origin: n.origin,
                    }),
                    _ => n,
                })
            })
            .unwrap();
        let plan = Plan::try_new(root).unwrap();
        let optimized = optimize(&plan).unwrap();
        assert!(
            optimize(&optimized).unwrap().structurally_eq(&optimized),
            "{sql} is a fixed point"
        );
        let mut node = Arc::clone(optimized.root());
        loop {
            if let PlanNode::Scan(s) = &node.node {
                return (s.output.len(), optimized.root().to_string());
            }
            let mut next = None;
            node.for_each_child(&mut |c| next = Some(Arc::clone(c)));
            node = next.expect("a scan below");
        }
    };
    let (n, plan) = width("SELECT count(*) AS n FROM (SELECT a AS x, b AS y FROM t)");
    assert_eq!(n, 0, "renames:\n{plan}");
    let (n, plan) = width("SELECT count(*) AS n FROM (SELECT a AS x, b FROM t)");
    assert_eq!(n, 0, "renames and a bare column:\n{plan}");
    let (n, plan) = width("SELECT count(*) AS n FROM (SELECT a + 1 AS x FROM t)");
    assert_eq!(n, 1, "a computed entry keeps its column:\n{plan}");
}
