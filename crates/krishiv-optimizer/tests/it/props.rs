// SPDX-License-Identifier: Apache-2.0
//! Random filter/join/aggregate queries: the optimised plan keeps its
//! output, is a fixed point, returns the same rows as the unoptimised one,
//! and leaves no pushable predicate above the lowest operator it may
//! legally reach.

use std::collections::HashSet;
use std::sync::Arc;

use krishiv_optimizer::{optimize, optimize_as_written, optimize_with};
use krishiv_plan::{
    AttrId, Builtin, Expr, ExprNode, FunctionId, Grouping, JoinCondition, JoinKind, LogicalPlan,
    PlanNode, ResolvedExpr,
};
use proptest::prelude::*;

use crate::support::eval::V;
use crate::support::{self, Rng, data, eval};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ty {
    Int,
    Str,
}

/// A generator of random queries over `t(a int, b string, c bigint)` and
/// `u(a int, d string)`.
pub(crate) struct Gen {
    r: Rng,
    alias: usize,
    /// Mostly inner joins, on two integer columns where both sides have two (prune first's
    /// composite-key gate); off, the generator draws exactly as before.
    composite: bool,
}

type Scope = Vec<(String, Ty)>;

impl Gen {
    pub(crate) fn new(seed: u64) -> Self {
        Self {
            r: Rng(seed | 1),
            alias: 0,
            composite: false,
        }
    }

    /// [`Self::new`] drawing inner joins on composite keys ([`Self::composite`]'s field).
    pub(crate) fn composite(seed: u64) -> Self {
        Self {
            composite: true,
            ..Self::new(seed)
        }
    }

    fn chance(&mut self, percent: i64) -> bool {
        self.r.range(1, 100) <= percent
    }

    fn col(&mut self, scope: &Scope, ty: Option<Ty>) -> Option<(String, Ty)> {
        let fit: Vec<_> = scope
            .iter()
            .filter(|(_, t)| ty.is_none_or(|x| x == *t))
            .collect();
        if fit.is_empty() {
            return None;
        }
        let i = self.r.range(0, i64::try_from(fit.len()).unwrap() - 1);
        Some(fit[usize::try_from(i).unwrap()].clone())
    }

    fn lit(&mut self, ty: Ty) -> String {
        match ty {
            Ty::Int => self.r.range(-2, 3).to_string(),
            Ty::Str => format!("'{}'", self.r.pick(&["x", "y", "z"])),
        }
    }

    /// A query and its output columns `c0, c1, ...`.
    pub(crate) fn query(&mut self, depth: u32) -> (String, Scope) {
        let (from, scope) = self.from(depth);
        let filter = if self.chance(70) {
            format!(" WHERE {}", self.pred(&scope, 2))
        } else {
            String::new()
        };
        if self.chance(25) {
            let (key, ty) = self.col(&scope, None).unwrap();
            let sql =
                format!("SELECT {key} AS c0, count(*) AS c1 FROM {from}{filter} GROUP BY {key}");
            return (sql, vec![("c0".into(), ty), ("c1".into(), Ty::Int)]);
        }
        let mut items = Vec::new();
        let mut out = Vec::new();
        for i in 0..self.r.range(1, 3) {
            let (c, ty) = self.col(&scope, None).unwrap();
            let e = match ty {
                Ty::Int if self.chance(30) => format!("{c} + 1"),
                _ => c,
            };
            items.push(format!("{e} AS c{i}"));
            out.push((format!("c{i}"), ty));
        }
        (
            format!("SELECT {} FROM {from}{filter}", items.join(", ")),
            out,
        )
    }

    fn from(&mut self, depth: u32) -> (String, Scope) {
        let roll = match depth {
            0 => 0,
            _ if self.composite => 2,
            _ => self.r.range(0, 2),
        };
        if roll == 2 {
            let (left, ls) = self.from(depth - 1);
            let (right, rs) = self.relation(depth - 1);
            let kinds = [
                "JOIN",
                "LEFT JOIN",
                "RIGHT JOIN",
                "FULL JOIN",
                "CROSS JOIN",
                "LEFT SEMI JOIN",
                "LEFT ANTI JOIN",
            ];
            let kind = if self.composite && self.chance(80) {
                "JOIN"
            } else {
                kinds[usize::try_from(self.r.range(0, 6)).unwrap()]
            };
            let both: Scope = ls.iter().chain(&rs).cloned().collect();
            let on = if kind == "CROSS JOIN" {
                String::new()
            } else {
                let key = match (self.col(&ls, Some(Ty::Int)), self.col(&rs, Some(Ty::Int))) {
                    (Some((l, _)), Some((r, _))) if self.composite => {
                        let second = (self.col(&ls, Some(Ty::Int)), self.col(&rs, Some(Ty::Int)));
                        match second {
                            (Some((l2, _)), Some((r2, _))) if l2 != l && r2 != r => {
                                format!("{l} = {r} AND {l2} = {r2}")
                            }
                            _ => format!("{l} = {r}"),
                        }
                    }
                    (Some((l, _)), Some((r, _))) => format!("{l} = {r}"),
                    _ => self.pred(&both, 1),
                };
                let extra = if self.chance(50) {
                    format!(" AND {}", self.pred(&both, 1))
                } else {
                    String::new()
                };
                format!(" ON {key}{extra}")
            };
            let scope = if kind.contains("SEMI") || kind.contains("ANTI") {
                ls
            } else {
                both
            };
            return (format!("{left} {kind} {right}{on}"), scope);
        }
        self.relation(depth)
    }

    /// A table or a derived table, under a fresh alias.
    fn relation(&mut self, depth: u32) -> (String, Scope) {
        self.alias += 1;
        let x = format!("x{}", self.alias);
        if depth > 0 && self.chance(40) {
            let (sql, out) = self.query(depth - 1);
            let scope = out
                .into_iter()
                .map(|(c, t)| (format!("{x}.{c}"), t))
                .collect();
            return (format!("({sql}) AS {x}"), scope);
        }
        let (table, cols): (&str, &[(&str, Ty)]) = if self.chance(50) {
            ("t", &[("a", Ty::Int), ("b", Ty::Str), ("c", Ty::Int)])
        } else {
            ("u", &[("a", Ty::Int), ("d", Ty::Str)])
        };
        let scope = cols.iter().map(|(c, t)| (format!("{x}.{c}"), *t)).collect();
        (format!("{table} AS {x}"), scope)
    }

    fn pred(&mut self, scope: &Scope, depth: u32) -> String {
        let (c, ty) = self.col(scope, None).unwrap();
        let roll = self.r.range(0, if depth == 0 { 4 } else { 7 });
        match roll {
            0 | 1 => {
                let op = self.r.pick(&["=", "<", "<=", ">", ">=", "<>", "<=>"]);
                let rhs = match self.col(scope, Some(ty)) {
                    Some((other, _)) if self.chance(40) => other,
                    _ => self.lit(ty),
                };
                format!("{c} {op} {rhs}")
            }
            2 => format!("{c} IS {}NULL", if self.chance(50) { "NOT " } else { "" }),
            3 => format!("{c} IN ({}, {})", self.lit(ty), self.lit(ty)),
            4 => format!("coalesce({c}, {}) = {}", self.lit(ty), self.lit(ty)),
            5 => format!("NOT ({})", self.pred(scope, depth - 1)),
            6 => format!(
                "({} AND {})",
                self.pred(scope, depth - 1),
                self.pred(scope, depth - 1)
            ),
            _ => format!(
                "({} OR {})",
                self.pred(scope, depth - 1),
                self.pred(scope, depth - 1)
            ),
        }
    }

    /// A random query, sometimes ordered and limited.
    pub(crate) fn top(&mut self) -> String {
        let (sql, out) = self.query(3);
        if self.chance(30) {
            let keys: Vec<_> = out.iter().map(|(c, _)| c.as_str()).collect();
            return format!(
                "SELECT * FROM ({sql}) ORDER BY {} LIMIT {}",
                keys.join(", "),
                self.r.range(0, 4)
            );
        }
        sql
    }
}

fn refs(e: &Expr, out: &mut HashSet<AttrId>) {
    if let ExprNode::Resolved(ResolvedExpr::Column(c)) = &e.node {
        out.insert(c.id);
    }
    e.for_each_child(&mut |c| refs(c, out));
}

fn conjuncts(e: &Arc<Expr>, out: &mut Vec<Arc<Expr>>) {
    match op(e) {
        Some((Builtin::And, args)) => args.iter().for_each(|a| conjuncts(a, out)),
        _ => out.push(Arc::clone(e)),
    }
}

fn op(e: &Expr) -> Option<(Builtin, &[Arc<Expr>])> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Function(f)) => match f.id {
            FunctionId::Builtin(b) => Some((b, &f.args)),
            _ => None,
        },
        _ => None,
    }
}

fn ids(p: &LogicalPlan) -> HashSet<AttrId> {
    p.resolved_output().unwrap().iter().map(|c| c.id).collect()
}

/// Whether `pred` is certainly false or NULL when a column of `side` is
/// NULL: a null-intolerant comparison over a column of `side`.
fn rejects_nulls(pred: &Expr, side: &HashSet<AttrId>) -> bool {
    match op(pred) {
        Some((
            Builtin::Eq | Builtin::Lt | Builtin::LtEq | Builtin::Gt | Builtin::GtEq | Builtin::In,
            args,
        )) => {
            matches!(&args[0].node, ExprNode::Resolved(ResolvedExpr::Column(c)) if side.contains(&c.id))
        }
        Some((Builtin::IsNotNull, [a])) => {
            matches!(&a.node, ExprNode::Resolved(ResolvedExpr::Column(c)) if side.contains(&c.id))
        }
        _ => false,
    }
}

/// Whether filter conjunct `pred` could legally move below `child`.
///
/// A common-subexpression projection is opaque to predicate pushdown (see
/// `pushdown`): pushing anything below it would evaluate the shared
/// expression again at each use, so every conjunct above such a projection
/// stays put.
fn pushable(pred: &Expr, child: &LogicalPlan) -> bool {
    let mut r = HashSet::new();
    refs(pred, &mut r);
    if let PlanNode::Project { exprs, .. } = &child.node {
        let cse = exprs.iter().any(|e| match &e.node {
            ExprNode::Resolved(ResolvedExpr::Alias { output, .. }) => {
                output.name.starts_with("krishiv_cse_")
            }
            _ => false,
        });
        if cse {
            return false;
        }
    }
    match &child.node {
        PlanNode::Filter { .. }
        | PlanNode::Project { .. }
        | PlanNode::Sort { .. }
        | PlanNode::SubqueryAlias { .. }
        | PlanNode::WithCte { .. }
        | PlanNode::Shift { .. } => true,
        PlanNode::Aggregate {
            grouping: Grouping::GroupBy(keys),
            aggregates,
            ..
        } if !keys.is_empty() => {
            let grouped: HashSet<AttrId> = aggregates
                .iter()
                .filter_map(|e| match &e.node {
                    ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c.id),
                    ExprNode::Resolved(ResolvedExpr::Alias { expr, output }) => {
                        let mut x = String::new();
                        x.push_str(&expr.to_string());
                        (!["count(", "sum(", "max(", "min(", "avg("]
                            .iter()
                            .any(|f| x.contains(f)))
                        .then_some(output.id)
                    }
                    _ => None,
                })
                .collect();
            let own = ids(child);
            let mine: HashSet<_> = r.intersection(&own).copied().collect();
            !mine.is_empty() && mine.is_subset(&grouped)
        }
        PlanNode::Join {
            left, right, kind, ..
        } => {
            let (lo, ro) = (ids(left), ids(right));
            match kind {
                JoinKind::Inner | JoinKind::Cross | JoinKind::LeftSemi | JoinKind::LeftAnti => true,
                JoinKind::LeftOuter => r.is_subset(&lo) || rejects_nulls(pred, &ro),
                JoinKind::RightOuter => r.is_subset(&ro) || rejects_nulls(pred, &lo),
                _ => rejects_nulls(pred, &lo) || rejects_nulls(pred, &ro),
            }
        }
        _ => false,
    }
}

/// Every filter conjunct sits at the lowest operator it may reach, and no
/// join condition conjunct could move into an input.
pub(crate) fn no_pushdown_missed(root: &LogicalPlan, sql: &str) {
    let mut stack = vec![root];
    while let Some(p) = stack.pop() {
        p.for_each_child(&mut |c| stack.push(c));
        match &p.node {
            PlanNode::Filter { input, predicate } => {
                let mut cs = Vec::new();
                conjuncts(predicate, &mut cs);
                for c in cs {
                    assert!(!pushable(&c, input), "{sql}\n{c} could move below\n{p}");
                }
            }
            PlanNode::Join {
                left,
                right,
                kind,
                condition: JoinCondition::On(cond),
            } => {
                let (lo, ro) = (ids(left), ids(right));
                let mut cs = Vec::new();
                conjuncts(cond, &mut cs);
                for c in cs {
                    let mut r = HashSet::new();
                    refs(&c, &mut r);
                    let (l, rr) = (r.is_subset(&lo), r.is_subset(&ro));
                    let movable = match kind {
                        JoinKind::Inner | JoinKind::Cross | JoinKind::LeftSemi => l || rr,
                        JoinKind::LeftOuter | JoinKind::LeftAnti => rr,
                        JoinKind::RightOuter => l,
                        _ => false,
                    };
                    assert!(
                        !movable,
                        "{sql}\njoin condition {c} could move into an input\n{p}"
                    );
                }
            }
            _ => {}
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn random_queries_reach_the_lowest_operator(seed in any::<u64>()) {
        let ctx = support::ctx();
        let sql = Gen::new(seed).top();
        let plan = support::resolve(&sql, &ctx);
        let optimized = optimize(&plan).unwrap();
        prop_assert_eq!(optimized.root().resolved_output(), plan.root().resolved_output());
        let again = optimize(&optimized).unwrap();
        prop_assert!(again.structurally_eq(&optimized), "{sql}: not a fixed point");
        no_pushdown_missed(optimized.root(), &sql);
        let db = data::small(seed);
        prop_assert_eq!(eval::rows(&db, optimized.root()), eval::rows(&db, plan.root()), "{}", sql);
    }
}

/// Seed 12646887861610961684 of `random_queries_reach_the_lowest_operator`: the projection that
/// common-subexpression elimination put over a `FULL JOIN` passes every join column through, and
/// pruning kept them all but asked the join only for the ones read above: the shifted copy of a
/// shared scan lost the column the projection still named (`unbound BoundColumn`).
#[test]
fn a_projection_keeping_a_common_subexpression_keeps_what_it_reads() {
    let seed = 12_646_887_861_610_961_684u64;
    let ctx = support::ctx();
    let plan = support::resolve(&Gen::new(seed).top(), &ctx);
    let sql = "SELECT * FROM (SELECT x1.c1 AS c0, x1.c1 AS c1 FROM (SELECT x2.c2 AS c0, \
               x2.c0 AS c1 FROM (SELECT x3.d AS c0, x3.d AS c1, x3.d AS c2 FROM u AS x3 \
               WHERE x3.a > 1) AS x2 FULL JOIN (SELECT x5.d AS c0, x5.a + 1 AS c1 FROM u AS x5) \
               AS x4 ON (x2.c0 > 'z' OR x2.c1 IS NOT NULL) AND x2.c2 < x2.c0 \
               WHERE coalesce(x2.c2, 'y') = 'z') AS x1 WHERE NOT (coalesce(x1.c0, 'y') = 'x')) \
               ORDER BY c0, c1 LIMIT 4";
    let written = support::resolve(sql, &ctx);
    for plan in [plan, written] {
        let optimized = optimize(&plan).unwrap();
        assert!(optimize(&optimized).unwrap().structurally_eq(&optimized));
        let db = data::small(seed);
        assert_eq!(
            eval::rows(&db, optimized.root()),
            eval::rows(&db, plan.root())
        );
    }
}

/// Seed 12016891243311386888 of `random_queries_reach_the_lowest_operator`: `x4`'s `c1` and
/// `c2` are both `x5.a`, so the equality join ordering derives for them reads `c1 = c2` over
/// `Shift (Project [a AS c1, a AS c2])`. Estimated as two columns it made `x4` one row
/// (`1 / NDV`) and the plan put it on the build side; the next optimization read the same
/// conjunct as `a = a` (every non-NULL row), a million rows, and swapped the join: not a
/// fixed point. The renames now hold through a `Shift`.
#[test]
fn a_shifted_pair_of_renames_is_one_column_for_the_estimate() {
    let sql = "SELECT x1.c0 AS c0 FROM (SELECT x3.b AS c0 FROM u AS x2 FULL JOIN t AS x3 \
               ON x2.a = x3.c AND (coalesce(x2.d, 'y') = 'y' OR x3.b IS NULL) \
               LEFT JOIN (SELECT x5.c AS c0, x5.a AS c1, x5.a AS c2 FROM t AS x5) AS x4 \
               ON x2.a = x4.c1 WHERE x4.c2 = x2.a) AS x1 \
               WHERE ((x1.c0 = 'y' OR x1.c0 IS NOT NULL) OR x1.c0 IN ('y', 'y'))";
    let plan = support::resolve(sql, &support::ctx());
    let optimized = optimize(&plan).unwrap();
    let again = optimize(&optimized).unwrap();
    assert!(
        again.structurally_eq(&optimized),
        "not a fixed point:\n{}\n{}",
        optimized.root(),
        again.root()
    );
}

/// Seed 13055103279002582976 of `random_queries_reach_the_lowest_operator`: the pushed
/// predicates repeat `coalesce(b, 'z')`, so CSE puts a projection over the scan. Pruning
/// kept that projection whole but asked its input only for the columns read above, so the
/// scan lost `c`, which the projection still passed through: an unbound column.
#[test]
fn a_cse_projection_kept_whole_keeps_the_columns_it_reads() {
    let sql = "SELECT x4.c1 AS c0 FROM (SELECT x2.c0 AS c0, x2.c0 + 1 AS c1, x2.c0 AS c2 \
               FROM (SELECT x3.c AS c0 FROM t AS x3) AS x2) AS x1 CROSS JOIN \
               (SELECT x5.b AS c0, x5.b AS c1 FROM t AS x5 WHERE coalesce(x5.b, 'z') = 'y') AS x4 \
               WHERE coalesce(x4.c1, 'z') = 'x'";
    let plan = support::resolve(sql, &support::ctx());
    let optimized = optimize(&plan).unwrap();
    assert!(optimize(&optimized).unwrap().structurally_eq(&optimized));
    let db = data::small(13_055_103_279_002_582_976);
    assert_eq!(
        eval::rows(&db, optimized.root()),
        eval::rows(&db, plan.root()),
        "{}",
        optimized.root()
    );
}

/// Seed 3096671712105701144 of `random_queries_reach_the_lowest_operator`:
/// join ordering regroups `x2 x x3 x x4` so the `WHERE` disjunction sits on
/// a join with `x3 x x4` as one side, which implies `(x4.a IN (-2, 2) or
/// coalesce(x3.a, 3) = 2) or x3.a >= 1` there. Derived per side, a second
/// optimization added that predicate (the first had derived it for the
/// written grouping, where it implied nothing), so the plan was not a fixed
/// point. Implied filters are now derived per join input, which regrouping
/// does not change.
#[test]
fn implied_filters_reach_a_fixed_point() {
    let sql = "SELECT x1.c0 AS c0, count(*) AS c1 FROM (SELECT x2.a AS c0, x2.d AS c1 \
               FROM u AS x2 CROSS JOIN t AS x3 JOIN u AS x4 ON x3.c = x4.a AND x4.d <> x2.d \
               WHERE ((x4.a IN (-2, 2) OR coalesce(x3.a, 3) = 2) OR (x3.a >= 1 AND x2.d IS NULL))) \
               AS x1 GROUP BY x1.c0";
    let plan = support::resolve(sql, &support::ctx());
    let optimized = optimize(&plan).unwrap();
    let again = optimize(&optimized).unwrap();
    assert!(
        again.structurally_eq(&optimized),
        "not a fixed point:\n{}\n{}",
        optimized.root(),
        again.root()
    );
    // (c0, c1) per data seed, from Spark 4.2.0 on the same rows.
    let n = |v: i64| V::int(v);
    let expected = [
        (
            1,
            vec![vec![n(-1), n(3)], vec![n(0), n(6)], vec![n(1), n(6)]],
        ),
        (
            2,
            vec![vec![V::Null, n(2)], vec![n(-1), n(4)], vec![n(3), n(6)]],
        ),
        (
            3_096_671_712_105_701_144,
            vec![vec![V::Null, n(8)], vec![n(1), n(4)]],
        ),
    ];
    for (seed, rows) in expected {
        let db = data::small(seed);
        let got = eval::rows(&db, optimized.root());
        assert_eq!(got, eval::rows(&db, plan.root()));
        let mut want = rows;
        want.sort();
        assert_eq!(got, want, "seed {seed}");
    }
}

/// Seed 11717397470216288774 of `random_queries_reach_the_lowest_operator`:
/// the first run derives `coalesce(x2.c + 1, -1) = 2 or x2.b < 'y'` from the
/// join condition below the join and common-subexpression elimination then
/// puts `x2.c + 1` into a `cse_*` projection above that filter. The second
/// run derived the same predicate over the `cse_*` column; nothing moves
/// below that projection, so it stacked above it next to the equal filter
/// already under it. A predicate the filters directly under a
/// common-subexpression projection enforce is now dropped there.
#[test]
fn a_derived_filter_is_not_stacked_over_a_common_subexpression_projection() {
    let sql = Gen::new(11_717_397_470_216_288_774).top();
    let plan = support::resolve(&sql, &support::ctx());
    let optimized = optimize(&plan).unwrap();
    let again = optimize(&optimized).unwrap();
    assert!(
        again.structurally_eq(&optimized),
        "{sql}: not a fixed point:\n{}\n{}",
        optimized.root(),
        again.root()
    );
    let db = data::small(11_717_397_470_216_288_774);
    assert_eq!(
        eval::rows(&db, optimized.root()),
        eval::rows(&db, plan.root()),
        "{sql}"
    );
}

/// Seeds 12940773005452159778 and 661053208515384776 of
/// `random_queries_reach_the_lowest_operator`: common-subexpression
/// elimination runs last, and reading a `cse_*` column in place of its
/// expression leaves columns unread (the first query's aggregate output
/// `x2.a`, now only read as `cse_8`; the second's join-side column under a
/// shift). The second optimization pruned them, so the plan was not a fixed
/// point. The pass is now followed by a prune.
#[test]
fn common_subexpression_elimination_leaves_nothing_to_prune() {
    for seed in [12_940_773_005_452_159_778_u64, 661_053_208_515_384_776] {
        let sql = Gen::new(seed).top();
        let plan = support::resolve(&sql, &support::ctx());
        let optimized = optimize(&plan).unwrap();
        let again = optimize(&optimized).unwrap();
        assert!(
            again.structurally_eq(&optimized),
            "seed {seed}: {sql}: not a fixed point:\n{}\n{}",
            optimized.root(),
            again.root()
        );
        let db = data::small(seed);
        assert_eq!(
            eval::rows(&db, optimized.root()),
            eval::rows(&db, plan.root()),
            "seed {seed}: {sql}"
        );
    }
}

/// Seed 11392797822206781768 of `random_queries_reach_the_lowest_operator`: a
/// join condition implies a filter its input already holds. Rebuilding that
/// input broke its sharing with a restriction's domain below `Shift`, and pruning
/// then narrowed the two copies apart, so the plan was not a fixed point.
#[test]
fn an_implied_filter_already_held_keeps_the_input_shared() {
    let seed = 11_392_797_822_206_781_768_u64;
    let sql = Gen::new(seed).top();
    let plan = support::resolve(&sql, &support::ctx());
    let optimized = optimize(&plan).unwrap();
    let again = optimize(&optimized).unwrap();
    assert!(
        again.structurally_eq(&optimized),
        "{sql}: not a fixed point:\n{}\n{}",
        optimized.root(),
        again.root()
    );
    let db = data::small(seed);
    assert_eq!(
        eval::rows(&db, optimized.root()),
        eval::rows(&db, plan.root()),
        "{sql}"
    );
}

/// Seed 13405315040370503962 of `random_queries_reach_the_lowest_operator`:
/// nothing above a cross join's side reads its aggregate, so pruning keeps one
/// column for the row count. After common-subexpression elimination replaced
/// the filter's `c0 IS NOT NULL`, the next run saw `c0` read by no one and
/// kept another column, so the plan was not a fixed point.
#[test]
fn the_column_kept_for_the_row_count_is_stable() {
    let seed = 13_405_315_040_370_503_962_u64;
    let sql = Gen::new(seed).top();
    let plan = support::resolve(&sql, &support::ctx());
    let optimized = optimize(&plan).unwrap();
    let again = optimize(&optimized).unwrap();
    assert!(
        again.structurally_eq(&optimized),
        "{sql}: not a fixed point:\n{}\n{}",
        optimized.root(),
        again.root()
    );
    let db = data::small(seed);
    assert_eq!(
        eval::rows(&db, optimized.root()),
        eval::rows(&db, plan.root()),
        "{sql}"
    );
}

/// Seed 3574806867649217214 of `random_queries_reach_the_lowest_operator`:
/// the aggregate's input is already a semi join on its key (the `LEFT SEMI
/// JOIN` the query writes, its right side a shifted instance of `u`). The
/// restriction pass took that for its own work on the first run and
/// skipped; pruning then put a projection above the shift, and the second
/// run restricted the aggregate, so the plan was not a fixed point. An
/// existing semi join on the keys now counts whatever its right side looks
/// like.
#[test]
fn restriction_reaches_a_fixed_point() {
    let sql = "SELECT x1.c0 AS c0, x4.d AS c1, x1.c0 AS c2 FROM (SELECT x2.a AS c0, count(*) AS c1 \
               FROM u AS x2 LEFT SEMI JOIN u AS x3 ON x2.a = x3.a AND x2.d IS NOT NULL \
               WHERE x2.a IS NOT NULL GROUP BY x2.a) AS x1 LEFT JOIN u AS x4 ON x1.c0 = x4.a \
               WHERE x4.d = x4.d";
    let ctx = support::ctx();
    let plan = support::resolve(sql, &ctx);
    let optimized = optimize(&plan).unwrap();
    let again = optimize(&optimized).unwrap();
    assert!(
        again.structurally_eq(&optimized),
        "not a fixed point:\n{}\n{}",
        optimized.root(),
        again.root()
    );
    for seed in [1, 2, 3_574_806_867_649_217_214] {
        let db = data::small(seed);
        assert_eq!(
            eval::rows(&db, optimized.root()),
            eval::rows(&db, plan.root()),
            "seed {seed}"
        );
    }
}

/// Found by `random_queries_reach_the_lowest_operator`: the aggregate `x2`
/// sits in `u CROSS JOIN x2` and the equality to `x4` on the join above, so
/// the first run did not restrict it; join ordering then joined `x2` and
/// `x4` directly and the second run did. The restriction now reaches an
/// aggregate through inner joins, whatever order the query wrote.
#[test]
fn restriction_through_inner_joins_reaches_a_fixed_point() {
    let sql = "SELECT x1.d AS c0, count(*) AS c1 FROM u AS x1 CROSS JOIN (SELECT x3.a AS c0, \
               count(*) AS c1 FROM t AS x3 GROUP BY x3.a) AS x2 JOIN (SELECT x5.c0 + 1 AS c0, \
               x5.c0 AS c1 FROM (SELECT x6.c + 1 AS c0 FROM t AS x6 WHERE x6.a IN (-1, 2)) AS x5 \
               WHERE x5.c0 <=> 2) AS x4 ON x2.c0 = x4.c1 GROUP BY x1.d";
    let ctx = support::ctx();
    let plan = support::resolve(sql, &ctx);
    let optimized = optimize(&plan).unwrap();
    let again = optimize(&optimized).unwrap();
    assert!(
        again.structurally_eq(&optimized),
        "not a fixed point:\n{}\n{}",
        optimized.root(),
        again.root()
    );
    let text = optimized.root().to_string();
    assert!(text.contains("LeftSemi"), "not restricted:\n{text}");
    for seed in 1..=4 {
        let db = data::small(seed);
        assert_eq!(
            eval::rows(&db, optimized.root()),
            eval::rows(&db, plan.root()),
            "seed {seed}"
        );
    }
}

/// Seed 66213344527430992 of `random_queries_reach_the_lowest_operator`:
/// before join ordering the aggregate `x1` joins plain `u` (no selective
/// domain); ordering then joins it to `u` already filtered by the
/// `IN (-1, -2)` side, and only a second optimization restricted it.
/// Restriction and join ordering now alternate until neither changes the
/// plan.
#[test]
fn restriction_after_join_ordering_reaches_a_fixed_point() {
    let sql = "SELECT * FROM (SELECT x1.c0 AS c0, count(*) AS c1 FROM (SELECT x2.c AS c0, \
               count(*) AS c1 FROM t AS x2 WHERE (x2.a >= 3 OR coalesce(x2.c, 3) = -2) \
               GROUP BY x2.c) AS x1 RIGHT JOIN u AS x3 ON x1.c0 = x3.a RIGHT JOIN u AS x4 \
               ON x3.a = x4.a AND x4.a IN (-1, -2) WHERE x1.c0 <> 0 GROUP BY x1.c0) \
               ORDER BY c0, c1 LIMIT 4";
    let ctx = support::ctx();
    let plan = support::resolve(sql, &ctx);
    let optimized = optimize_with(&plan, &support::AllDistinct).unwrap();
    let again = optimize_with(&optimized, &support::AllDistinct).unwrap();
    assert!(
        again.structurally_eq(&optimized),
        "not a fixed point:\n{}\n{}",
        optimized.root(),
        again.root()
    );
    let text = optimized.root().to_string();
    assert!(text.contains("LeftSemi"), "not restricted:\n{text}");
    for seed in [1, 2, 66_213_344_527_430_992] {
        let db = data::small(seed);
        assert_eq!(
            eval::rows(&db, optimized.root()),
            eval::rows(&db, plan.root()),
            "seed {seed}"
        );
    }
}

/// Seed 18345891200138869054 of `random_queries_reach_the_lowest_operator`:
/// pruning put a projection above the aggregate's filter to drop the group
/// key `c0`; common-subexpression elimination then read the key's cast as a
/// `cse_*` column, and the prune after it dropped `c0` from the aggregate, so
/// the projection was left dropping only that column. The next run's join
/// ordering looked through it and pruning (which never narrows for a `cse_*`
/// column alone) did not rebuild it, so the plan was not a fixed point. Join
/// ordering now takes such a selection as an input.
#[test]
fn a_selection_dropping_only_cse_columns_is_a_join_input() {
    fixed_point_with_rows(
        18_345_891_200_138_869_054,
        &Gen::new(18_345_891_200_138_869_054).top(),
    );
}

/// The same shape written directly, under joins whose output is the query's
/// (inner, left outer, left semi, and a union that reads by position): the
/// output stays the query's and the plan a fixed point.
#[test]
fn a_selection_dropping_only_cse_columns_keeps_the_output() {
    let inner = "(SELECT y.c1 FROM (SELECT a AS c0, count(*) AS c1 FROM t GROUP BY a) AS y \
                 WHERE y.c1 >= y.c0 AND y.c0 >= y.c1) AS x1";
    for sql in [
        format!("SELECT * FROM u JOIN {inner} ON x1.c1 = u.a"),
        format!("SELECT * FROM {inner} LEFT JOIN u ON x1.c1 = u.a"),
        format!("SELECT * FROM {inner} LEFT SEMI JOIN u ON x1.c1 = u.a"),
        format!("SELECT * FROM {inner} LEFT SEMI JOIN u ON x1.c1 = u.a UNION ALL SELECT 5L"),
    ] {
        for seed in [1, 2, 3] {
            fixed_point_with_rows(seed, &sql);
        }
    }
}

/// `sql` optimizes to a plan with the query's output that a second optimization
/// leaves alone and that returns the unoptimized plan's rows over `data::small(seed)`.
fn fixed_point_with_rows(seed: u64, sql: &str) {
    let plan = support::resolve(sql, &support::ctx());
    let optimized = optimize(&plan).unwrap();
    assert_eq!(
        optimized.root().resolved_output(),
        plan.root().resolved_output(),
        "{sql}"
    );
    let again = optimize(&optimized).unwrap();
    assert!(
        again.structurally_eq(&optimized),
        "{sql}: not a fixed point:\n{}\n{}",
        optimized.root(),
        again.root()
    );
    let db = data::small(seed);
    assert_eq!(
        eval::rows(&db, optimized.root()),
        eval::rows(&db, plan.root()),
        "{sql}"
    );
}

/// Seed 2091781642927400886 of `random_queries_reach_the_lowest_operator`:
/// join ordering derived the class equality `c0 = c1` above a projection of
/// `a#2 AS c0, a#0 AS c1`; the filter pushdown after it took the equality
/// through the projection as `a#2 = a#0` into a join holding `a#0 = a#2`, and
/// the next run's join ordering dropped the copy. A pushed conjunct equal to a
/// held one with its sides swapped is now dropped as a repeat.
#[test]
fn a_swapped_equality_pushed_into_a_join_is_a_repeat() {
    fixed_point_with_rows(
        2_091_781_642_927_400_886,
        &Gen::new(2_091_781_642_927_400_886).top(),
    );
}

/// Seed 17412558634505325946 of `random_queries_reach_the_lowest_operator`:
/// the inferred `isnotnull` on `x3` narrows the `FULL JOIN` to a right outer
/// join whose null-supplying side is `x1 JOIN x2 ON x1.a = x2.a`; its `ON`
/// conjunct `x1.a IN (3, 1)` was pushed to `x1` only in the final tidy; a
/// second optimization moved it across the inner equality to `x2` as well,
/// which the first had not, so the plan was not a fixed point.
#[test]
fn an_outer_join_on_conjunct_crosses_an_inner_equality_once() {
    fixed_point_with_rows(
        17_412_558_634_505_325_946,
        &Gen::new(17_412_558_634_505_325_946).top(),
    );
}

/// The same query without join ordering (`optimize_as_written`, no
/// statistics): the inferred filters and the rewrite batch alternate until the
/// rule adds nothing, so a second run of the same path leaves the plan alone.
#[test]
fn as_written_an_outer_join_on_conjunct_crosses_an_inner_equality_once() {
    let seed = 17_412_558_634_505_325_946_u64;
    let sql = Gen::new(seed).top();
    let plan = support::resolve(&sql, &support::ctx());
    let optimized = optimize_as_written(&plan).unwrap();
    assert_eq!(
        optimized.root().resolved_output(),
        plan.root().resolved_output()
    );
    let again = optimize_as_written(&optimized).unwrap();
    assert!(
        again.structurally_eq(&optimized),
        "{sql}: not a fixed point:\n{}\n{}",
        optimized.root(),
        again.root()
    );
    let db = data::small(seed);
    assert_eq!(
        eval::rows(&db, optimized.root()),
        eval::rows(&db, plan.root()),
        "{sql}"
    );
}

/// Seed 11649424267131205810 of `random_queries_reach_the_lowest_operator`:
/// join ordering derived the class equality `c0 = c2` over an input
/// `Project [(a + 1) AS c0, ..., a AS c2]` and estimated it as column =
/// column there (both counts guesses, read as the rows: about one row); the
/// filter pushdown after it moved it below the projection as `(a + 1) = a`,
/// column = expression, the default selectivity. The input's estimate moved
/// from one row to billions, so the next run put it on the other side of its
/// join. An input's conjunct is now estimated through the projection's
/// computed outputs, as it reads once pushed below them.
#[test]
fn a_conjunct_over_a_projection_estimates_as_once_pushed_below_it() {
    let seed = 11_649_424_267_131_205_810_u64;
    fixed_point_with_rows(seed, &Gen::new(seed).top());
}

/// A semi join under two full joins whose outputs a `WHERE` equality of
/// the right sides rejects nulls of (props seed 11116336612244059032): the
/// optimized plan is optimized again unchanged.
#[test]
fn a_semi_join_under_full_joins_reaches_a_fixed_point() {
    let sql = "SELECT x4.a AS c0, count(*) AS c1 FROM u AS x1 LEFT SEMI JOIN t AS x2 ON x1.a = x2.c \
               FULL JOIN u AS x3 ON x1.a = x3.a FULL JOIN u AS x4 ON x1.a = x4.a \
               WHERE x4.a = x3.a GROUP BY x4.a";
    for seed in [1, 2, 11_116_336_612_244_059_032] {
        fixed_point_with_rows(seed, sql);
    }
}

/// Seed 16415633519706479466 of `random_queries_reach_the_lowest_operator`:
/// join ordering put a conjunct that reads no column (`false`, from a right
/// join's condition) on the first input in canonical order, a `Shift` over an
/// aggregate of a join. Tidying then pushed it into that join, which the
/// second optimization ordered again with the filter, so the plan was not a
/// fixed point. Such a conjunct now filters the first input with no inputs of
/// its own. Pruning also no longer wraps a one-column input in a projection
/// that keeps it whole (tidying collapsed it, and the two repeated until the
/// round limit).
#[test]
fn a_constant_conjunct_filters_an_input_pushdown_cannot_move_it_below() {
    let seed = 16_415_633_519_706_479_466_u64;
    let sql = Gen::new(seed).top();
    let plan = support::resolve(&sql, &support::ctx());
    let optimized = optimize(&plan).unwrap();
    let again = optimize(&optimized).unwrap();
    assert!(
        again.structurally_eq(&optimized),
        "{sql}: not a fixed point:\n{}\n{}",
        optimized.root(),
        again.root()
    );
    let db = data::small(seed);
    assert_eq!(
        eval::rows(&db, optimized.root()),
        eval::rows(&db, plan.root()),
        "{sql}"
    );
}

/// Seed 8434893260344359798 of `random_queries_reach_the_lowest_operator`:
/// `WHERE x3.a = x1.a` makes the second join inner, and `x2.a = x3.a` with it implies
/// `x1.a = x2.a`, which join ordering left as a filter over the first (left outer) join.
/// That filter rejects the NULL rows of `x2`, so tidying turned the join inner, after
/// ordering: the first optimization ordered two inputs, and the second one saw the three
/// inputs of the inner-join tree and swapped the sides of the inner join over the shared
/// scan. A filter ordering or restriction leaves now goes through the rewrite batch inside
/// their loop, so the outer join is inner before the last ordering.
#[test]
fn an_outer_join_a_derived_filter_makes_inner_is_ordered_with_its_tree() {
    let sql = "SELECT * FROM (SELECT x2.d AS c0, x1.a + 1 AS c1 FROM u AS x1 \
               LEFT JOIN u AS x2 ON x1.a = x2.a AND (x1.d IS NOT NULL AND x1.a IN (2, 2)) \
               LEFT JOIN u AS x3 ON x2.a = x3.a AND (x2.a IS NULL OR x1.d <=> x1.d) \
               WHERE x3.a = x1.a) ORDER BY c0, c1 LIMIT 0";
    let plan = support::resolve(sql, &support::ctx());
    let optimized = optimize(&plan).unwrap();
    let again = optimize(&optimized).unwrap();
    assert!(
        again.structurally_eq(&optimized),
        "not a fixed point:\n{}\n{}",
        optimized.root(),
        again.root()
    );
    // No outer join is left, and the rows are those of the written query.
    assert!(
        !optimized.root().to_string().contains("LeftOuter"),
        "{}",
        optimized.root()
    );
    for seed in 0..4 {
        let db = data::small(seed);
        assert_eq!(
            eval::rows(&db, optimized.root()),
            eval::rows(&db, plan.root()),
            "seed {seed}"
        );
    }
}

/// A nondeterministic predicate must see the rows it saw before, so the order and restrict loop
/// turns an outer join inner only on what pushdown would move: the deterministic prefix of the top
/// filter's conjuncts, and only through filters that are deterministic as a whole.
#[test]
fn a_nondeterministic_filter_keeps_the_outer_join_under_it() {
    for (name, sql) in [
        (
            "rand before the rejecting conjunct",
            "SELECT * FROM t LEFT JOIN u ON t.a = u.a WHERE rand() < 0.5 AND u.d = 'z'",
        ),
        (
            "rejecting filter above a rand filter",
            "SELECT * FROM (SELECT * FROM t LEFT JOIN u ON t.a = u.a WHERE rand() < 0.5) x \
             WHERE x.d = 'z'",
        ),
    ] {
        let plan = support::resolve(sql, &support::ctx());
        let optimized = optimize(&plan).unwrap();
        assert!(
            optimized.root().to_string().contains("LeftOuter"),
            "{name}: the join turned inner\n{}",
            optimized.root()
        );
        let again = optimize(&optimized).unwrap();
        assert!(
            again.structurally_eq(&optimized),
            "{name}: not a fixed point"
        );
    }
    // The same joins with a deterministic rejecting filter do turn inner.
    let plan = support::resolve(
        "SELECT * FROM t LEFT JOIN u ON t.a = u.a WHERE u.d = 'z'",
        &support::ctx(),
    );
    assert!(
        !optimize(&plan)
            .unwrap()
            .root()
            .to_string()
            .contains("LeftOuter")
    );
}

/// Seed 5211661776127910118 of `random_queries_reach_the_lowest_operator`
/// (failed #688's merge-queue run on main 2d6054309): the second
/// optimization swapped the inputs of the inner join under the left join's
/// right-hand projection, so the plan was not a fixed point.
#[test]
fn an_inner_join_below_a_left_join_keeps_its_input_order() {
    fixed_point_with_rows(
        5_211_661_776_127_910_118,
        "SELECT x4.a AS c0, x1.c2 AS c1, x1.c0 AS c2 FROM (SELECT x2.a AS c0, x2.a AS c1, \
         x2.d AS c2 FROM u AS x2 FULL JOIN u AS x3 ON x2.a = x3.a WHERE x3.d <= x3.d) AS x1 \
         LEFT JOIN u AS x4 ON x1.c1 = x4.a AND x4.d <> x1.c2 \
         WHERE (x1.c1 IS NOT NULL AND NOT (x1.c0 <> x4.a))",
    );
}

/// Seed 14415185471139882126 of `random_queries_reach_the_lowest_operator` (#930 run
/// 44990348007): a filter above an aggregate over a `FULL JOIN` whose `ON` holds a one-side
/// conjunct.
#[test]
fn a_filter_over_a_full_join_aggregate_reaches_a_fixed_point() {
    let sql = "SELECT * FROM (SELECT x1.c1 AS c0, x1.c0 AS c1 FROM (SELECT x2.c1 AS c0, \
               count(*) AS c1 FROM (SELECT x3.c + 1 AS c0, x3.c AS c1 FROM t AS x3 FULL JOIN \
               t AS x4 ON x3.c = x4.c AND coalesce(x3.b, 'x') = 'z') AS x2 \
               WHERE (x2.c0 IN (2, 3) AND x2.c0 = x2.c1) GROUP BY x2.c1) AS x1 \
               WHERE x1.c1 < -2) ORDER BY c0, c1 LIMIT 4";
    let plan = support::resolve(sql, &support::ctx());
    let optimized = optimize(&plan).unwrap();
    let again = optimize(&optimized).unwrap();
    assert!(
        again.structurally_eq(&optimized),
        "not a fixed point:\n{}\n{}",
        optimized.root(),
        again.root()
    );
}

/// [`support::AllDistinct`] with every column clustered in its files (`unit_spread` 0), so the
/// prune-first gate (perf lever D1a) opens wherever the largest input joins another on a
/// composite key.
#[derive(Debug)]
struct ClusteredEverywhere;

impl krishiv_optimizer::Statistics for ClusteredEverywhere {
    fn table(&self, scan: &krishiv_plan::Scan) -> Option<krishiv_optimizer::TableStats> {
        support::AllDistinct.table(scan)
    }

    fn unit_spread(&self, _: &krishiv_plan::Scan, _: &str) -> Option<f64> {
        Some(0.0)
    }
}

/// Prune first over generated queries (review of D1a, finding 1): with every column clustered,
/// the blocked enumeration runs on every tree whose largest input has a composite-key edge. Each
/// plan keeps the unoptimized plan's output and rows and is a fixed point, and the choice is
/// taken on some of the queries, so the check is not vacuous.
#[test]
fn random_queries_keep_their_rows_when_prune_first_is_taken() {
    use krishiv_common::config::Config;
    use krishiv_udf_sdk::UdfLibrary;

    let ctx = support::ctx();
    // A session configuration turns on the config-gated rules too; `ShareFilteredScan` is not a
    // fixed point on every generated query under these statistics (seed 49, no inner join) and
    // is not what this test checks.
    let mut config = Config::new();
    config
        .set("krishiv.optimizer.shareFilteredScans", "false")
        .unwrap_or_else(|e| panic!("{e}"));
    let udfs = UdfLibrary::new();
    let mut taken = 0;
    for seed in 0..PRUNE_FIRST_SEEDS {
        let sql = Gen::composite(seed).top();
        let plan = support::resolve(&sql, &ctx);
        let (optimized, steps) = krishiv_optimizer::optimize_traced_with_udfs(
            &plan,
            &ClusteredEverywhere,
            &udfs,
            &config,
        )
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
        taken += steps
            .iter()
            .filter(|s| s.rule == "JoinOrder" && s.note.contains("prune_first=taken"))
            .count();
        assert_eq!(
            optimized.root().resolved_output(),
            plan.root().resolved_output(),
            "{sql}"
        );
        let (again, _) = krishiv_optimizer::optimize_traced_with_udfs(
            &optimized,
            &ClusteredEverywhere,
            &udfs,
            &config,
        )
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert!(
            again.structurally_eq(&optimized),
            "{sql}: not a fixed point:\n{}\n{}",
            optimized.root(),
            again.root()
        );
        let db = data::small(seed);
        assert_eq!(
            eval::rows(&db, optimized.root()),
            eval::rows(&db, plan.root()),
            "seed {seed}: {sql}"
        );
    }
    assert!(
        taken > 0,
        "prune first was taken on none of {PRUNE_FIRST_SEEDS} queries"
    );
}

/// The generated queries [`random_queries_keep_their_rows_when_prune_first_is_taken`] plans.
const PRUNE_FIRST_SEEDS: u64 = 2000;

/// Seed 1031692535380029038 of `random_queries_reach_the_lowest_operator`: the
/// join's `WHERE` disjunction implies `NOT (coalesce(c1, 'z') = 'z') OR
/// coalesce(c1, 'z') = 'y'` on `x4`, and the first pass pushes it through the
/// aggregate onto its group key `b`. `x4` also has a common-subexpression
/// projection (`c1 + 1`, read twice), which nothing crosses; the second pass
/// derived the predicate again and stacked it above that projection, checking
/// only the filters right under it. It now also asks whether the input below
/// enforces it (`constraints::enforced_by`).
#[test]
fn a_predicate_enforced_below_an_aggregate_is_not_stacked_above_a_cse_projection() {
    let seed = 1_031_692_535_380_029_038;
    let ctx = support::ctx();
    let sql = Gen::new(seed).top();
    let plan = support::resolve(&sql, &ctx);
    let optimized = optimize(&plan).unwrap();
    let again = optimize(&optimized).unwrap();
    assert!(
        again.structurally_eq(&optimized),
        "{sql}: not a fixed point:\n{}\n{}",
        optimized.root(),
        again.root()
    );
}

/// Seed 14612641515193155032 of `random_queries_reach_the_lowest_operator`: join ordering left
/// `c1 = c2` above a leaf over a computed `c2`; the tidy after it pushed the filter below the
/// projection (`a = a + 1`), estimated differently there, so a second optimization swapped the
/// join sides.
#[test]
fn a_filter_ordering_leaves_on_a_leaf_is_ordered_where_tidying_puts_it() {
    let seed = 14_612_641_515_193_155_032_u64;
    let ctx = support::ctx();
    let plan = support::resolve(&Gen::new(seed).top(), &ctx);
    let optimized = optimize(&plan).unwrap();
    assert!(optimize(&optimized).unwrap().structurally_eq(&optimized));
    let db = data::small(seed);
    assert_eq!(
        eval::rows(&db, optimized.root()),
        eval::rows(&db, plan.root())
    );
}

/// Seed 9318649201597630890 of `random_queries_reach_the_lowest_operator` (CI run 50082672131):
/// two anti joins over a grouped `count(*)`, the plan not a fixed point.
#[test]
fn two_anti_joins_over_a_count_reach_a_fixed_point() {
    let seed = 9_318_649_201_597_630_890u64;
    let ctx = support::ctx();
    let sql = Gen::new(seed).top();
    assert_eq!(
        sql,
        "SELECT x1.c0 + 1 AS c0, x1.c0 AS c1, x1.c0 + 1 AS c2 FROM (SELECT x2.a AS c0, count(*) \
         AS c1 FROM t AS x2 WHERE x2.b IS NULL GROUP BY x2.a) AS x1 LEFT ANTI JOIN (SELECT x4.b AS \
         c0 FROM t AS x4 WHERE x4.c <> 1) AS x3 ON x3.c0 = 'z' AND coalesce(x1.c1, 2) = 1 LEFT \
         ANTI JOIN (SELECT x6.a AS c0, count(*) AS c1 FROM u AS x6 WHERE coalesce(x6.d, 'y') = \
         'x' GROUP BY x6.a) AS x5 ON x1.c0 = x5.c0 AND (x1.c0 <> 3 OR x1.c1 IS NULL) WHERE x1.c1 \
         <=> 1"
    );
    let plan = support::resolve(&sql, &ctx);
    let optimized = optimize(&plan).unwrap();
    let again = optimize(&optimized).unwrap();
    assert!(
        again.structurally_eq(&optimized),
        "not a fixed point:\n{}\n{}",
        optimized.root(),
        again.root()
    );
    no_pushdown_missed(optimized.root(), &sql);
    let db = data::small(seed);
    assert_eq!(
        eval::rows(&db, optimized.root()),
        eval::rows(&db, plan.root())
    );
}

/// The second seed's shape with other derived tables as the aggregate the restriction's
/// domain reads (#1384 review, P1): an aggregate or `DISTINCT` under it, whose outputs only
/// the main query reads, kept the domain on a shared body in the first optimization and not in
/// the second. Each variant is restricted, a fixed point, and returns the unoptimized rows.
#[test]
fn a_restriction_domain_over_nested_aggregates_reaches_a_fixed_point() {
    let ctx = support::ctx();
    let x1s = [
        "SELECT x2.a AS c0, count(*) AS c1 FROM t AS x2 WHERE x2.b IS NULL GROUP BY x2.a",
        "SELECT x2.a AS c0, sum(x2.c) AS c1 FROM t AS x2 WHERE x2.b IS NULL GROUP BY x2.a",
        "SELECT x2.a AS c0, count(*) AS c1 FROM t AS x2 JOIN t AS x7 ON x2.a = x7.a WHERE x2.b IS \
         NULL GROUP BY x2.a",
        "SELECT x2.a AS c0, sum(x7.c) AS c1 FROM t AS x2 JOIN t AS x7 ON x2.a = x7.a WHERE x2.b IS \
         NULL GROUP BY x2.a",
        "SELECT x2.a AS c0, sum(x7.c) AS c1 FROM t AS x2 LEFT JOIN t AS x7 ON x2.a = x7.a WHERE \
         x2.b IS NULL GROUP BY x2.a",
        // The review's two failing shapes.
        "SELECT x2.a AS c0, sum(x2.c) AS c1 FROM (SELECT DISTINCT a, b, c FROM t) AS x2 WHERE x2.b \
         IS NULL GROUP BY x2.a",
        "SELECT x2.a AS c0, sum(x2.c) AS c1 FROM (SELECT a, b, max(c) AS c FROM t GROUP BY a, b) \
         AS x2 WHERE x2.b IS NULL GROUP BY x2.a",
        "SELECT x2.a AS c0, count(*) AS c1 FROM (SELECT a, b, max(c) AS c FROM t GROUP BY a, b) AS \
         x2 WHERE x2.b IS NULL GROUP BY x2.a",
        "SELECT x2.a AS c0, count(*) AS c1 FROM t AS x2 WHERE x2.b IS NULL GROUP BY x2.a HAVING \
         sum(x2.c) > 0",
        "SELECT x2.a AS c0, count(*) AS c1, sum(x2.c) AS c9 FROM t AS x2 WHERE x2.b IS NULL GROUP \
         BY x2.a",
    ];
    for x1 in x1s {
        let sql = format!(
            "SELECT x1.c0 + 1 AS c0, x1.c0 AS c1, x1.c0 + 1 AS c2 FROM ({x1}) AS x1 LEFT ANTI JOIN \
             (SELECT x4.b AS c0 FROM t AS x4 WHERE x4.c <> 1) AS x3 ON x3.c0 = 'z' AND \
             coalesce(x1.c1, 2) = 1 LEFT ANTI JOIN (SELECT x6.a AS c0, count(*) AS c1 FROM u AS x6 \
             WHERE coalesce(x6.d, 'y') = 'x' GROUP BY x6.a) AS x5 ON x1.c0 = x5.c0 AND (x1.c0 <> 3 \
             OR x1.c1 IS NULL) WHERE x1.c1 <=> 1"
        );
        let plan = support::resolve(&sql, &ctx);
        let optimized = optimize(&plan).unwrap();
        assert!(
            format!("{}", optimized.root()).contains("Shift"),
            "not restricted: {x1}\n{}",
            optimized.root()
        );
        let again = optimize(&optimized).unwrap();
        assert!(
            again.structurally_eq(&optimized),
            "not a fixed point: {x1}\n{}\n{}",
            optimized.root(),
            again.root()
        );
        for seed in 0..20u64 {
            let db = data::small(seed);
            assert_eq!(
                eval::rows(&db, optimized.root()),
                eval::rows(&db, plan.root()),
                "{x1}, data seed {seed}"
            );
        }
    }
}

/// Seed 13373787440887548686 of `random_queries_reach_the_lowest_operator`: `x1.c0 = x1.c2` is
/// `a + 1 = a` until common-subexpression elimination names `a + 1`; the equality of columns then
/// carried `a < 0` across (`krishiv_cse_0 < 0`) in a second optimization only: join ordering
/// stacks the filters, and `Memo::constraints` read the `cse_*` columns as the expressions they
/// name for the filter right over the projection alone. A stacked filter reads them the same way.
#[test]
fn a_literal_comparison_crosses_an_equality_made_of_a_common_subexpression() {
    let seed = 13_373_787_440_887_548_686u64;
    let ctx = support::ctx();
    let plan = support::resolve(&Gen::new(seed).top(), &ctx);
    let optimized = optimize(&plan).unwrap();
    assert!(optimize(&optimized).unwrap().structurally_eq(&optimized));
    let db = data::small(seed);
    assert_eq!(
        eval::rows(&db, optimized.root()),
        eval::rows(&db, plan.root())
    );
}

/// Seed 7189652219755255548 of `random_queries_reach_the_lowest_operator` (p4-1's pre-push run on
/// main ca5bdcd40, 12-08): restriction's semi join read the domain's `count` key through
/// the join's copy, still nullable from the right join that turned inner, so once pruning had
/// split the domain from the aggregate it was shared with, a second optimization inferred
/// `isnotnull` on it.
#[test]
fn a_right_join_of_an_aggregate_under_a_join_is_a_fixed_point() {
    let seed = 7_189_652_219_755_255_548u64;
    let ctx = support::ctx();
    let sql = Gen::new(seed).top();
    let plan = support::resolve(&sql, &ctx);
    let optimized = optimize(&plan).unwrap();
    let again = optimize(&optimized).unwrap();
    assert!(
        again.structurally_eq(&optimized),
        "{sql}: not a fixed point\n{}\n{}",
        optimized.root(),
        again.root()
    );
    let db = data::small(seed);
    assert_eq!(
        eval::rows(&db, optimized.root()),
        eval::rows(&db, plan.root()),
        "{sql}"
    );
}

/// Seed 311549028983545650 of `random_queries_reach_the_lowest_operator`: join ordering turns
/// `x4.c1 = x1.c0` into `x4.c0 = x4.c1`, a filter over the derived table `x4`. Tidying pushed it
/// into the join of `x5` and `x6` as a new `=` key, after the last round that infers join filters,
/// so only a second optimization added `isnotnull` on `x6.c`. The last round of join ordering now
/// goes on from the tidied plan when its joins get a filter.
#[test]
fn a_join_key_that_tidying_makes_gets_its_filters() {
    let sql = "SELECT x4.c1 AS c0, x4.c0 AS c1, x4.c0 + 1 AS c2 FROM (SELECT x2.c0 + 1 AS c0 FROM \
               (SELECT x3.c + 1 AS c0, x3.c AS c1, x3.c AS c2 FROM t AS x3 \
               WHERE coalesce(x3.c, 3) = -2) AS x2) AS x1 FULL JOIN (SELECT x6.c AS c0, x5.c AS c1 \
               FROM t AS x5 CROSS JOIN t AS x6 WHERE x5.a < x6.c) AS x4 \
               ON x1.c0 = x4.c0 AND NOT (x4.c0 <=> 3) WHERE x4.c1 = x1.c0";
    let plan = support::resolve(sql, &support::ctx());
    let optimized = optimize(&plan).unwrap();
    let again = optimize(&optimized).unwrap();
    assert!(
        again.structurally_eq(&optimized),
        "not a fixed point:\n{}\n{}",
        optimized.root(),
        again.root()
    );
    // How many rows `(0, 0, 1)` each data seed gives, from Spark 4.2.1 on the same rows.
    for (seed, count) in [(0, 3), (12, 2), (14, 6), (311_549_028_983_545_650, 0)] {
        let db = data::small(seed);
        let got = eval::rows(&db, optimized.root());
        assert_eq!(got, eval::rows(&db, plan.root()), "seed {seed}");
        let want = vec![vec![V::int(0), V::int(0), V::int(1)]; count];
        assert_eq!(got, want, "seed {seed}");
    }
}
