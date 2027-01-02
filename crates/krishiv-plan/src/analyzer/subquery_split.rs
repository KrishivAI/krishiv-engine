// SPDX-License-Identifier: Apache-2.0
//! Correlated subqueries over a global aggregate whose value is not one
//! aggregate call: an expression of several calls (`count(*) is null`), a
//! `HAVING` that reads another call than the value (`SELECT count(a) ...
//! HAVING count(*) > -1`), or `v IN` of such a subquery. Spark evaluates
//! them through `RewriteCorrelatedScalarSubquery`'s count-bug handling (its
//! `evalSubqueryOnZeroTups`, `splitSubquery`): over no matching rows each
//! call takes its value over no rows (a count's 0, NULL for the others), and
//! the expression and the `HAVING` are computed from those.
//!
//! Here each distinct call becomes a one-call scalar subquery, which the
//! scalar path decorrelates with its count-bug handling, and the value and
//! the `HAVING` are rebuilt over their reads: `CASE WHEN having THEN value
//! END` (a rejected row is no row: NULL), and for `v IN`, `CASE WHEN having
//! THEN v = value ELSE false END` (no row is not a match; `NOT IN` is its
//! negation, true over no row).
//!
//! It also holds the grouped correlated scalar subqueries whose grouping
//! the correlation does not fix to one group per outer row (Spark's
//! `nonEquivalentGroupbyCols`): Spark 4.x runs them as a single join, which
//! fails with `SCALAR_SUBQUERY_TOO_MANY_ROWS` at run time on a second row;
//! with `spark.sql.optimizer.scalarSubqueryUseSingleJoin` off (and on Spark
//! 3.5) analysis refuses them with `NON_CORRELATED_COLUMNS_IN_GROUP_BY`,
//! unless the legacy flag
//! `spark.sql.legacy.scalarSubqueryAllowGroupByNonEqualityCorrelatedPredicate`
//! lets them run as an outer join.

use std::collections::HashMap;
use std::sync::Arc;

use super::{
    R, Rewriter, boolean, call, conjuncts, has_outer, has_subquery, inner_columns, node,
    on_no_rows, typed,
};
use crate::analyzer::AnalysisError;
use crate::analyzer::exprs::pretty;
use crate::walk::Node;
use crate::{
    AttrId, BoundColumn, Builtin, Expr, ExprNode, FunctionKind, Grouping, JoinKind, Literal,
    LogicalPlan, Origin, PlanNode, ResolvedExpr, SetOperation, SubqueryKind,
};
use krishiv_common::error::{
    UnsupportedSubqueryExpressionCategoryMustAggregateCorrelatedScalarSubquery,
    UnsupportedSubqueryExpressionCategoryNonCorrelatedColumnsInGroupBy,
};
use krishiv_types::DataType;

/// A correlated global aggregate's value and `HAVING`, both over its
/// aggregate calls.
pub(super) struct Composite {
    /// The aggregate's input, correlation included.
    input: Arc<LogicalPlan>,
    origin: Origin,
    having: Option<Arc<Expr>>,
    value: Arc<Expr>,
}

/// `plan` as a [`Composite`]: `[Project [e]] [Filter h] Aggregate` with no
/// grouping keys, when the one-call scalar path does not take it (several
/// calls, a projection or `HAVING` over them, or a value whose result over
/// no rows it cannot tell). `None` for every other plan.
pub(super) fn composite(plan: &Arc<LogicalPlan>) -> Option<Composite> {
    let (project, agg) = match &plan.node {
        PlanNode::Project { input, exprs } => match &exprs[..] {
            [e] => (Some(e), input),
            _ => return None,
        },
        _ => (None, plan),
    };
    let (having, agg) = match &agg.node {
        PlanNode::Filter { input, predicate } => (Some(predicate), input),
        _ => (None, agg),
    };
    let PlanNode::Aggregate {
        input,
        grouping: Grouping::GroupBy(keys),
        aggregates,
        unsorted_map_keys_from: _,
    } = &agg.node
    else {
        return None;
    };
    if !keys.is_empty() || !has_outer(Node::Plan(input)) {
        return None;
    }
    let mut items: HashMap<crate::AttrId, Arc<Expr>> = HashMap::new();
    for item in aggregates {
        let ExprNode::Resolved(ResolvedExpr::Alias { expr, output }) = &item.node else {
            return None;
        };
        items.insert(output.id, Arc::clone(expr));
    }
    let value = match project {
        Some(e) => inline(unalias(e), &items)?,
        None => match &aggregates[..] {
            [_] => items.values().next().cloned()?,
            _ => return None,
        },
    };
    let having = match having {
        Some(h) => Some(inline(h, &items)?),
        None => None,
    };
    let one_call =
        having.is_none() && project.is_none() && (is_call(&value) || on_no_rows(&value).is_some());
    let outer =
        has_outer(Node::Expr(&value)) || having.as_ref().is_some_and(|h| has_outer(Node::Expr(h)));
    // With no call anywhere the subquery does not read its aggregate.
    let no_call = calls(&value).is_empty() && having.as_ref().is_none_or(|h| calls(h).is_empty());
    if one_call || outer || no_call {
        return None;
    }
    Some(Composite {
        input: Arc::clone(input),
        origin: agg.origin,
        having,
        value,
    })
}

fn unalias(e: &Arc<Expr>) -> &Arc<Expr> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) => expr,
        _ => e,
    }
}

/// `e` with each reference to an aggregate's output replaced by the
/// output's expression; `None` if it reads another column.
fn inline(e: &Arc<Expr>, items: &HashMap<crate::AttrId, Arc<Expr>>) -> Option<Arc<Expr>> {
    let mut unknown = false;
    let out = Arc::clone(e).transform_up(&mut |x: Arc<Expr>| {
        Ok::<_, std::convert::Infallible>(match &x.node {
            ExprNode::Resolved(ResolvedExpr::Column(c)) => match items.get(&c.id) {
                Some(def) => Arc::clone(def),
                None => {
                    unknown = true;
                    x
                }
            },
            _ => x,
        })
    });
    let out = out.unwrap_or_else(|never| match never {});
    (!unknown).then_some(out)
}

fn is_call(e: &Expr) -> bool {
    matches!(
        &e.node,
        ExprNode::Resolved(ResolvedExpr::Function(f)) if f.kind == FunctionKind::Aggregate
    )
}

/// The distinct aggregate calls in `e` (not inside one another), in order.
fn calls(e: &Arc<Expr>) -> Vec<Arc<Expr>> {
    let mut out: Vec<Arc<Expr>> = Vec::new();
    let mut stack = vec![Arc::clone(e)];
    while let Some(x) = stack.pop() {
        if is_call(&x) {
            if !out.iter().any(|o| **o == *x) {
                out.push(x);
            }
            continue;
        }
        let mut kids = Vec::new();
        x.for_each_child(&mut |k| kids.push(Arc::clone(k)));
        stack.extend(kids.into_iter().rev());
    }
    out
}

/// `e` with each call of `reads` replaced by its read.
fn replace(e: &Arc<Expr>, reads: &[(Arc<Expr>, Arc<Expr>)]) -> Arc<Expr> {
    let out = Arc::clone(e).transform_down(&mut |x: Arc<Expr>| {
        Ok::<_, std::convert::Infallible>(
            reads
                .iter()
                .find(|(c, _)| **c == *x)
                .map_or(x, |(_, read)| Arc::clone(read)),
        )
    });
    out.unwrap_or_else(|never| match never {})
}

impl Rewriter {
    /// A one-call global aggregate over `c`'s input, as a scalar subquery
    /// plan.
    fn one_call(&mut self, c: &Composite, expr: Arc<Expr>) -> R<Arc<LogicalPlan>> {
        let (data_type, nullable) = typed(&expr);
        let data_type = data_type.ok_or_else(|| {
            super::unsupported("a correlated scalar subquery of this shape", c.origin)
        })?;
        let output = BoundColumn {
            id: self.fresh(),
            name: pretty(&expr, None),
            data_type,
            nullable,
        };
        let item = Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Alias {
            expr,
            output,
        })));
        let unsorted_map_keys_from = self
            .keeps_map_order(&[], std::slice::from_ref(&item))
            .then_some(0);
        Ok(node(
            PlanNode::Aggregate {
                input: Arc::clone(&c.input),
                grouping: Grouping::GroupBy(Vec::new()),
                aggregates: vec![item],
                unsorted_map_keys_from,
            },
            c.origin,
        ))
    }

    /// `c` as a left outer join per aggregate call and the expression that
    /// reads its value per outer row.
    pub(super) fn scalar_composite(
        &mut self,
        base: Arc<LogicalPlan>,
        c: &Composite,
    ) -> R<(Arc<LogicalPlan>, Arc<Expr>)> {
        let mut wanted = calls(&c.value);
        if let Some(h) = &c.having {
            for k in calls(h) {
                if !wanted.iter().any(|w| **w == *k) {
                    wanted.push(k);
                }
            }
        }
        // Each call becomes its own subquery over the input, and the value
        // is read again by the `HAVING`: a nondeterministic input or value
        // would give each its own rows or draws.
        if !super::plan_is_deterministic(&c.input)
            || !super::super::sqlfn::is_deterministic(&c.value)
            || c.having
                .as_ref()
                .is_some_and(|h| !super::super::sqlfn::is_deterministic(h))
        {
            return Err(super::unsupported(
                "a correlated scalar subquery of several aggregates over a nondeterministic input",
                c.origin,
            ));
        }
        let mut base = base;
        let mut reads = Vec::new();
        for k in wanted {
            let plan = self.one_call(c, Arc::clone(&k))?;
            let (joined, read) = self.scalar(base, &plan)?;
            base = joined;
            reads.push((k, read));
        }
        let value = replace(&c.value, &reads);
        let Some(h) = &c.having else {
            return Ok((base, value));
        };
        let data_type = typed(&value).0.unwrap_or(DataType::Null);
        let null = Arc::new(Expr::literal(Literal::Null(Some(data_type.clone()))));
        let guarded = call(
            Builtin::When,
            vec![replace(h, &reads), value, null],
            data_type,
            true,
        );
        Ok((base, guarded))
    }

    /// `v IN (plan)` over a [`Composite`] with a `HAVING`, as scalar
    /// subqueries: `CASE WHEN having THEN v = value ELSE false END`.
    pub(super) fn in_composite(
        &mut self,
        value: &Arc<Expr>,
        plan: &Arc<LogicalPlan>,
    ) -> Option<Arc<Expr>> {
        let c = composite(plan)?;
        let having = c.having.clone()?;
        // The value and the `HAVING` each become a subquery over the input.
        if !super::plan_is_deterministic(&c.input)
            || !super::super::sqlfn::is_deterministic(&c.value)
            || !super::super::sqlfn::is_deterministic(&having)
        {
            return None;
        }
        let scalar = |p: Arc<LogicalPlan>| {
            Arc::new(Expr::new(ExprNode::Subquery {
                kind: SubqueryKind::Scalar,
                plan: p,
            }))
        };
        // A value without a call (`SELECT 1 ... HAVING ...`) is a constant.
        let v = if calls(&c.value).is_empty() {
            Arc::clone(&c.value)
        } else {
            scalar(self.one_call(&c, Arc::clone(&c.value)).ok()?)
        };
        let h = scalar(self.one_call(&c, having).ok()?);
        let eq = boolean(Builtin::Eq, vec![Arc::clone(value), v]);
        let no = Arc::new(Expr::literal(Literal::Boolean(false)));
        let nullable = typed(&eq).1;
        Some(call(
            Builtin::When,
            vec![h, eq, no],
            DataType::Boolean,
            nullable,
        ))
    }
}

impl Rewriter {
    /// A correlated scalar subquery that is `Project(value) <- Filter(HAVING)
    /// <- Aggregate(GROUP BY keys)` whose keys the correlation fixes (a
    /// constant or a correlated inner key): at most one group per outer row,
    /// so `pull` lifts the whole plan and a group the `HAVING` rejects, or no
    /// group, reads NULL after the join, `count` values included (Spark's
    /// `planWithoutCountBug`). Under the legacy count flag a value that is not
    /// NULL over no rows is refused. `Ok(false)` for any other shape.
    pub(super) fn grouped_having_fixed(&mut self, plan: &Arc<LogicalPlan>) -> R<bool> {
        let Some((below, keys, expr)) = grouped_having_parts(plan) else {
            return Ok(false);
        };
        if self.legacy_scalar_count {
            let empty = on_no_rows(&expr).ok_or_else(|| legacy_unknown(plan.origin))?;
            super::legacy_grouped(empty.as_ref(), plan.origin)?;
        }
        // The same errors `scalar_single` would meet next: a specific refusal
        // from `pull` or "not an equality" is reported as it is.
        let (_, corr) = self.pull(&below, true)?;
        let (inner_keys, _) = super::equality_keys(&corr, plan.origin)?;
        Ok(keys.iter().all(|k| fixed_key(k, &inner_keys)))
    }

    /// Whether `input` holds, anywhere below, a global aggregate over a
    /// correlated input: one row for every outer row, matches or not
    /// (Spark's count bug; the legacy flags, and a Spark without inner-query
    /// decorrelation, keep it refused, `ResolutionConf::nested_count_fix`).
    pub(super) fn nested_global(&self, input: &Arc<LogicalPlan>) -> bool {
        let mut found = false;
        let _ = crate::walk::visit_distinct(Node::Plan(input), |n| {
            if let Node::Plan(q) = n
                && matches!(&q.node, PlanNode::Aggregate { grouping: Grouping::GroupBy(k), .. } if k.is_empty())
                && has_outer(Node::Plan(q))
            {
                found = true;
                return std::ops::ControlFlow::Break(());
            }
            std::ops::ControlFlow::Continue(())
        });
        found && self.nested_count_fix
    }

    /// Whether a correlated scalar subquery over `input` goes through the
    /// domain: a shape [`needs_domain`] names, a correlation that is not an
    /// equality, or (with no grouping) a global aggregate below.
    pub(super) fn scalar_needs_domain(&self, input: &Arc<LogicalPlan>, global: bool) -> bool {
        super::on_path(input, super::needs_domain)
            || (global && self.nested_global(input))
            || (super::non_equality_correlation(input) && super::deterministic_filters(input))
    }

    /// [`Rewriter::domain`], with the domain kept for a global aggregate
    /// below (its row is aggregated per domain value and outer-joined to it).
    pub(super) fn domain_counting(
        &mut self,
        base: &Arc<LogicalPlan>,
        input: &Arc<LogicalPlan>,
    ) -> R<super::Lifted> {
        let global = self.nested_global(input);
        let lateral = std::mem::replace(&mut self.lateral, global);
        let domained = self.domain(base, input);
        self.lateral = lateral;
        domained
    }

    /// A global aggregate (no `GROUP BY`) over `input` whose output reads a
    /// joined subquery outside its calls (`SELECT 1 IN (..), count(*) FROM
    /// a`): the calls run in a global aggregate, which keeps its one row
    /// over no input, and the output, subqueries included, in a projection
    /// above it. Joining the subquery below would make its column a group,
    /// and an empty input no row. `None` when the output reads no such
    /// subquery.
    pub(super) fn global_with_subqueries(
        &mut self,
        p: &Arc<LogicalPlan>,
        input: &Arc<LogicalPlan>,
        aggregates: &[Arc<Expr>],
    ) -> R<Option<Arc<LogicalPlan>>> {
        if !aggregates.iter().any(|a| self.joined_outside_calls(a)) {
            return Ok(None);
        }
        let mut wanted: Vec<Arc<Expr>> = Vec::new();
        for a in aggregates {
            for k in calls(a) {
                if !wanted.iter().any(|w| **w == *k) {
                    wanted.push(k);
                }
            }
        }
        let mut items = Vec::with_capacity(wanted.len());
        let mut reads = Vec::with_capacity(wanted.len());
        for k in wanted {
            let (data_type, nullable) = typed(&k);
            let data_type = data_type.ok_or_else(|| {
                super::unsupported(
                    "a subquery beside a global aggregate of this shape",
                    p.origin,
                )
            })?;
            let output = BoundColumn {
                id: self.fresh(),
                name: pretty(&k, None),
                data_type,
                nullable,
            };
            reads.push((
                Arc::clone(&k),
                Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
                    output.clone(),
                )))),
            ));
            items.push(Arc::new(Expr::new(ExprNode::Resolved(
                ResolvedExpr::Alias { expr: k, output },
            ))));
        }
        let unsorted_map_keys_from = self.keeps_map_order(&[], &items).then_some(0);
        let global = node(
            PlanNode::Aggregate {
                input: Arc::clone(input),
                grouping: Grouping::GroupBy(Vec::new()),
                aggregates: items.clone(),
                unsorted_map_keys_from,
            },
            p.origin,
        );
        // The calls may hold subqueries of their own (`FILTER (WHERE ..)`):
        // those join below, as for any aggregate.
        let global = self.aggregate(&global, Arc::clone(input), &[], &items, None)?;
        let exprs: Vec<Arc<Expr>> = aggregates.iter().map(|a| replace(a, &reads)).collect();
        let project = node(
            PlanNode::Project {
                input: Arc::clone(&global),
                exprs: exprs.clone(),
            },
            p.origin,
        );
        self.project(&project, global, exprs).map(Some)
    }

    /// Whether `e` reads, outside its aggregate calls, a subquery that joins
    /// the input (an `IN` or correlated `EXISTS`, a correlated scalar).
    fn joined_outside_calls(&mut self, e: &Arc<Expr>) -> bool {
        let mut stack = vec![Arc::clone(e)];
        while let Some(x) = stack.pop() {
            if is_call(&x) {
                continue;
            }
            if let ExprNode::Subquery { kind, .. } = &x.node {
                let scalar = matches!(kind, SubqueryKind::Scalar);
                if self.existential(&x) || (scalar && self.correlated(&x)) {
                    return true;
                }
                continue;
            }
            x.for_each_child(&mut |k| stack.push(Arc::clone(k)));
        }
        false
    }
}

/// Whether grouping expression `k` of an aggregate over `input` is fixed per
/// outer row: equal, in a filter on the way down, to an expression of outer
/// columns or constants (Spark's `getCorrelatedEquivalentInnerExpressions`,
/// with `scalarSubqueryAllowGroupByColumnEqualToConstant` at its default).
pub(super) fn fixed(k: &Arc<Expr>, input: &LogicalPlan) -> bool {
    match &input.node {
        PlanNode::Filter { input, predicate } => {
            conjuncts(predicate).iter().any(|c| {
                let ExprNode::Resolved(ResolvedExpr::Function(f)) = &c.node else {
                    return false;
                };
                let [a, b] = &f.args[..] else { return false };
                f.id == crate::FunctionId::Builtin(Builtin::Eq)
                    && ((**a == **k && inner_columns(b).is_empty())
                        || (**b == **k && inner_columns(a).is_empty()))
            }) || fixed(k, input)
        }
        PlanNode::Project { input, .. }
        | PlanNode::SubqueryAlias { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Repartition { input, .. } => fixed(k, input),
        PlanNode::Join {
            left, right, kind, ..
        } => match kind {
            JoinKind::Inner | JoinKind::Cross => fixed(k, left) || fixed(k, right),
            JoinKind::LeftOuter | JoinKind::LeftSemi | JoinKind::LeftAnti => fixed(k, left),
            JoinKind::RightOuter => fixed(k, right),
            _ => false,
        },
        _ => false,
    }
}

impl Rewriter {
    /// A correlated scalar subquery grouped by `keys` over `input`, where
    /// the correlation may leave several groups for an outer row: a single
    /// join through the domain of the outer columns (an outer join under
    /// the legacy flag), or Spark's refusal with the single join off.
    pub(super) fn scalar_grouped(
        &mut self,
        base: Arc<LogicalPlan>,
        plan: &Arc<LogicalPlan>,
        input: &Arc<LogicalPlan>,
        keys: &[Arc<Expr>],
    ) -> R<(Arc<LogicalPlan>, Arc<Expr>)> {
        let loose: Vec<&Arc<Expr>> = keys
            .iter()
            .filter(|k| !inner_columns(k).is_empty() && !fixed(k, input))
            .collect();
        // Spark's legacy count handling gives such a subquery its zero-row
        // value where nothing matched, which the single join does not.
        if self.legacy_scalar_count && !loose.is_empty() {
            return Err(super::unsupported(
                "a loosely grouped correlated scalar subquery under \
                 spark.sql.optimizer.decorrelateSubqueryLegacyIncorrectCountHandling.enabled",
                plan.origin,
            ));
        }
        let kind = if loose.is_empty() || self.single_join {
            JoinKind::Single
        } else if self.legacy_group_by {
            JoinKind::LeftOuter
        } else {
            let names: Vec<String> = loose
                .iter()
                .map(|k| match &k.node {
                    ExprNode::Resolved(ResolvedExpr::Column(c)) => c.name.clone(),
                    _ => pretty(k, None),
                })
                .collect();
            return Err(AnalysisError::new(
                UnsupportedSubqueryExpressionCategoryNonCorrelatedColumnsInGroupBy {
                    value: names.join(","),
                },
                plan.origin,
            ));
        };
        // The domain goes through a grouped aggregate over a correlation
        // that is not an equality (as for a lateral join's right side),
        // grouping by the domain columns too.
        let lateral = std::mem::replace(&mut self.lateral, true);
        let out = self.scalar_single(base, plan, Some(kind));
        self.lateral = lateral;
        out
    }
}

/// The most rows `p` can have whatever its input, when bounded (Spark's
/// `maxRows`, Spark 3.5.7 `basicLogicalOperators.scala`): a global
/// aggregate one, a grouped aggregate its input's bound, a literal `LIMIT`
/// its limit (Spark's `GlobalLimit`, whatever the input), an `OFFSET` the
/// input's bound less the offset, one row of literals, an inline table, a
/// `range`, a positional `UNION ALL` the sum, an `INTERSECT` the smaller
/// bound, an `EXCEPT` the left one, a join as Spark bounds it, a `WITH`
/// reference its definition (from `ctes`), through the operators that never
/// add rows (`DISTINCT`, a sample without replacement, a window).
fn max_rows(p: &LogicalPlan, r: &Rewriter) -> Option<u128> {
    // A literal the resolver folded from another expression is no
    // `IntegerLiteral` to Spark 3.5 (its analysis folds nothing).
    let literal = |e: &Arc<Expr>| match &e.node {
        ExprNode::Literal(Literal::Integer(n))
            if !r.folded_limits.contains(&(Arc::as_ptr(e) as usize)) =>
        {
            Some(*n)
        }
        _ => None,
    };
    match &p.node {
        PlanNode::OneRowRelation => Some(1),
        PlanNode::InlineTable { rows, .. } => u128::try_from(rows.len()).ok(),
        PlanNode::Range {
            start, end, step, ..
        } => Some(range_len(*start, *end, *step)),
        PlanNode::Aggregate {
            grouping: Grouping::GroupBy(keys),
            ..
        } if keys.is_empty() => Some(1),
        PlanNode::Aggregate {
            grouping, input, ..
        } => {
            // Spark plans grouping sets as an aggregate over an `Expand` of
            // one projection per set (`Expand.maxRows`: the input's bound
            // times the projections; past `i64::MAX` none).
            let sets = match grouping {
                Grouping::GroupBy(_) => Some(1),
                Grouping::Rollup(keys) => u128::try_from(keys.len()).ok()?.checked_add(1),
                Grouping::Cube(keys) => 1_u128.checked_shl(u32::try_from(keys.len()).ok()?),
                Grouping::GroupingSets { sets, .. } => u128::try_from(sets.len()).ok(),
            };
            expand_bound(max_rows(input, r)?, sets?)
        }
        PlanNode::Expand {
            input, projections, ..
        } => expand_bound(max_rows(input, r)?, u128::try_from(projections.len()).ok()?),
        PlanNode::Limit { limit, .. } => u128::try_from(literal(limit)?).ok(),
        PlanNode::Offset { input, offset } => {
            let n = literal(offset)?;
            let below = max_rows(input, r)?;
            Some(u128::try_from(n).map_or(below, |n| below.saturating_sub(n)))
        }
        PlanNode::Union { inputs, .. } => inputs
            .iter()
            .try_fold(0_u128, |n, i| n.checked_add(max_rows(i, r)?)),
        PlanNode::SetOp {
            left, right, op, ..
        } => match op {
            SetOperation::Intersect => Some(max_rows(left, r)?.min(max_rows(right, r)?)),
            SetOperation::Except => max_rows(left, r),
        },
        PlanNode::Join {
            left, right, kind, ..
        } => join_max_rows(kind, max_rows(left, r), max_rows(right, r)),
        PlanNode::CteRef(c) => max_rows(r.ctes.get(&c.source)?, r),
        PlanNode::Project { input, .. }
        | PlanNode::SubqueryAlias { input, .. }
        | PlanNode::Filter { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Shift { input, .. }
        | PlanNode::WithCte { input, .. }
        | PlanNode::Distinct { input }
        | PlanNode::ColumnNames {
            input,
            op: crate::ColumnNamesOp::DeduplicateAll,
        }
        | PlanNode::Sample { input, .. }
        | PlanNode::Window { input, .. }
        | PlanNode::Repartition { input, .. } => max_rows(input, r),
        _ => None,
    }
}

/// `rows` times `sets`, when it fits a Spark `Long`.
fn expand_bound(rows: u128, sets: u128) -> Option<u128> {
    fits_long(rows.checked_mul(sets)?)
}

/// `n` when a Spark `Long` holds it (a larger bound is none in Spark).
fn fits_long(n: u128) -> Option<u128> {
    (n <= u128::from(i64::MAX.unsigned_abs())).then_some(n)
}

/// Spark's `Join.maxRows`: an inner, cross or outer join is bounded by the
/// product of its inputs' bounds (an outer join by at least its preserved
/// sides' bound), a semi or anti join by its left one; a bound past
/// `i64::MAX` is none.
fn join_max_rows(kind: &JoinKind, left: Option<u128>, right: Option<u128>) -> Option<u128> {
    let floor = |l: u128, r: u128| match kind {
        JoinKind::LeftOuter => Some(l),
        JoinKind::RightOuter => Some(r),
        JoinKind::FullOuter => l.checked_add(r),
        _ => Some(0),
    };
    match kind {
        JoinKind::Inner
        | JoinKind::Cross
        | JoinKind::LeftOuter
        | JoinKind::RightOuter
        | JoinKind::FullOuter => {
            let (l, r) = (left?, right?);
            let n = l.checked_mul(r)?.max(floor(l, r)?);
            fits_long(n)
        }
        JoinKind::LeftSemi | JoinKind::LeftAnti => left,
        _ => None,
    }
}

/// The number of values `range(start, end, step)` gives (`step` is never
/// zero).
fn range_len(start: i64, end: i64, step: i64) -> u128 {
    let (start, end, step) = (i128::from(start), i128::from(end), i128::from(step));
    let span = if step > 0 { end - start } else { start - end };
    if span <= 0 {
        return 0;
    }
    let step = step.unsigned_abs();
    span.unsigned_abs().div_ceil(step)
}

/// Every `WITH` definition under `root`, subquery plans included, by the
/// output ids a [`crate::CteRef`] names it with.
pub(super) fn cte_definitions(root: &Arc<LogicalPlan>) -> HashMap<Vec<AttrId>, Arc<LogicalPlan>> {
    let mut out = HashMap::new();
    let _ = crate::walk::visit_distinct(Node::Plan(root), |n| {
        if let Node::Plan(p) = n
            && let PlanNode::WithCte { ctes, .. } = &p.node
        {
            for c in ctes {
                if let Some(cols) = c.plan.resolved_output() {
                    out.insert(
                        cols.into_iter().map(|b| b.id).collect(),
                        Arc::clone(&c.plan),
                    );
                }
            }
        }
        std::ops::ControlFlow::Continue(())
    });
    out
}

impl Rewriter {
    /// Spark's check of a correlated scalar subquery that is not an
    /// aggregate when the single join is off (and on Spark 3.5, which has
    /// none): it must have at most one row.
    pub(super) fn check_single(&self, plan: &Arc<LogicalPlan>) -> R<()> {
        // Spark strips projections and aliases first; an aggregate (or a
        // `HAVING` over one) gets the aggregate's checks instead.
        let mut clean = &**plan;
        while let PlanNode::Project { input, .. } | PlanNode::SubqueryAlias { input, .. } =
            &clean.node
        {
            clean = input;
        }
        let aggregate = match &clean.node {
            PlanNode::Aggregate { .. } => true,
            PlanNode::Filter { input, .. } => matches!(input.node, PlanNode::Aggregate { .. }),
            _ => false,
        };
        if self.single_join || aggregate || max_rows(plan, self).is_some_and(|n| n <= 1) {
            return Ok(());
        }
        Err(AnalysisError::new(
            UnsupportedSubqueryExpressionCategoryMustAggregateCorrelatedScalarSubquery {},
            plan.origin,
        ))
    }
}

/// `keys` extended by the columns the subquery joins under an aggregate
/// added (an existence join's `exists`, a scalar subquery's value) that
/// `aggregates` read outside an aggregate call and outside a grouping key
/// (a key that holds the column already decides it:
/// `GROUP BY k > 1 OR k IN (..)` must not group by the `IN` alone too;
/// [`share_keys`] made a separately resolved copy of a key that key).
/// [`check_grouped_reads`] made sure such a subquery reads only grouped
/// columns, so its column is fixed within a group and grouping by it
/// changes no group.
pub(super) fn group_joined(
    mut keys: Vec<Arc<Expr>>,
    aggregates: &[Arc<Expr>],
    before: &[BoundColumn],
) -> Vec<Arc<Expr>> {
    let given = keys.len();
    let mut stack: Vec<Arc<Expr>> = aggregates.to_vec();
    while let Some(x) = stack.pop() {
        if is_call(&x) || keys[..given].iter().any(|k| **k == *x) {
            continue;
        }
        if let ExprNode::Resolved(ResolvedExpr::Column(c)) = &x.node {
            let joined = !before.iter().any(|b| b.id == c.id);
            let grouped = keys.iter().any(
                |k| matches!(&k.node, ExprNode::Resolved(ResolvedExpr::Column(o)) if o.id == c.id),
            );
            if joined && !grouped {
                keys.push(Arc::clone(&x));
            }
            continue;
        }
        x.for_each_child(&mut |k| stack.push(Arc::clone(k)));
    }
    keys
}

/// The columns of the enclosing query a subquery expression `x` reads: the
/// outer references in its plan and, for an `IN`, its values' columns.
fn subquery_reads(x: &Expr) -> Vec<crate::AttrId> {
    let mut reads: Vec<crate::AttrId> = Vec::new();
    let ExprNode::Subquery { kind, plan } = &x.node else {
        return reads;
    };
    let _ = crate::walk::visit_distinct(Node::Plan(plan), |n| {
        if let Node::Expr(e) = n
            && let ExprNode::Resolved(ResolvedExpr::OuterColumn(c)) = &e.node
        {
            reads.push(c.id);
        }
        std::ops::ControlFlow::Continue(())
    });
    if let SubqueryKind::In(values) = kind {
        reads.extend(values.iter().flat_map(inner_columns).map(|c| c.id));
    }
    reads
}

/// Spark's `MISSING_AGGREGATION` check for a subquery in an aggregate's
/// output, outside a call and a grouping key: it may read only grouping
/// columns of the aggregate's input (`exists(.. where b.k = a.v) .. group by
/// a.k` is refused). Refused here rather than answered per input row.
pub(super) fn check_grouped_reads(
    keys: &[Arc<Expr>],
    aggregates: &[Arc<Expr>],
    input: &[BoundColumn],
    origin: Origin,
) -> R<()> {
    // Spark matches the output to the grouping expressions with
    // `semanticEquals`: a column is grouped when a key is that column
    // (`GROUP BY k % 2` does not group `k`), and an expression holding a
    // subquery when it is a whole key ([`share_keys`] made a separately
    // resolved copy the key itself). A subquery merely inside a key is not
    // grouped: `GROUP BY a.k > 0 OR exists(..)` does not fix the `exists`
    // within a group.
    let key_cols: Vec<crate::AttrId> = keys
        .iter()
        .filter_map(|k| match &k.node {
            ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c.id),
            _ => None,
        })
        .collect();
    let from_input = |id: crate::AttrId| input.iter().any(|c| c.id == id);
    let mut stack: Vec<Arc<Expr>> = aggregates.to_vec();
    while let Some(x) = stack.pop() {
        if is_call(&x) || keys.iter().any(|k| **k == *x) {
            continue;
        }
        if let ExprNode::Subquery { kind, plan } = &x.node {
            // An uncorrelated scalar or EXISTS stays an expression computed
            // once ([`Analyzer::existential`] leaves it out): it cannot
            // split a group, even with `rand`.
            if !matches!(kind, SubqueryKind::In(_)) && subquery_reads(&x).is_empty() {
                continue;
            }
            // The existence join runs below the aggregate, once per input
            // row: a nondeterministic value or subquery is not fixed within
            // a group even when it reads only grouped columns, and would
            // split it (Spark 4.2 fails such a query at run time).
            let values_deterministic = match kind {
                SubqueryKind::In(values) => {
                    values.iter().all(super::super::sqlfn::is_deterministic)
                }
                _ => true,
            };
            if !values_deterministic || !super::plan_is_deterministic(plan) {
                return Err(super::unsupported(
                    "a nondeterministic subquery in an aggregate's output",
                    origin,
                ));
            }
            let grouped = subquery_reads(&x)
                .iter()
                .all(|id| !from_input(*id) || key_cols.contains(id));
            if !grouped {
                return Err(super::unsupported(
                    "a subquery in an aggregate's output that reads a column not grouped by",
                    origin,
                ));
            }
            continue;
        }
        x.for_each_child(&mut |k| stack.push(Arc::clone(k)));
    }
    Ok(())
}

/// `aggregates` with each part outside an aggregate call that is a
/// separately resolved copy of a whole grouping key holding a subquery (the
/// same fingerprint) replaced by that key, as Spark matches it with
/// `semanticEquals` (`SELECT cast(t1a IN (..) AS int) + 1 .. GROUP BY
/// cast(t1a IN (..) AS int) + 1`): the output then reads the key's value,
/// and the key's subquery is joined once.
pub(super) fn share_keys(keys: &[Arc<Expr>], aggregates: &[Arc<Expr>]) -> Vec<Arc<Expr>> {
    fn share(x: Arc<Expr>, keys: &[(u128, &Arc<Expr>)]) -> Arc<Expr> {
        if is_call(&x) || !has_subquery(Node::Expr(&x)) {
            return x;
        }
        if let Some(f) = fingerprint(&x)
            && let Some((_, k)) = keys.iter().find(|(kf, _)| *kf == f)
        {
            return Arc::clone(k);
        }
        let shared: Result<_, std::convert::Infallible> = x.map_children(|c| Ok(share(c, keys)));
        match shared {
            Ok(e) => e,
        }
    }
    let matched: Vec<(u128, &Arc<Expr>)> = keys
        .iter()
        .filter(|k| has_subquery(Node::Expr(k)))
        .filter_map(|k| fingerprint(k).map(|f| (f, k)))
        .collect();
    if matched.is_empty() {
        return aggregates.to_vec();
    }
    aggregates
        .iter()
        .map(|a| share(Arc::clone(a), &matched))
        .collect()
}

/// The expression `x` as a structural hash with the attribute ids its
/// subqueries define normalized, so two copies resolved apart from one
/// written expression hash equal, and the ids of the enclosing query's
/// columns it reads (outside its subqueries, and the outer references and
/// `IN` values of each) kept as they are, which both copies share (`a.k` and
/// `c.k` differ). `None` for a nondeterministic expression, whose copies are
/// not the same value.
fn fingerprint(x: &Arc<Expr>) -> Option<u128> {
    if !crate::raises::is_deterministic(x) {
        return None;
    }
    let mut reads = std::collections::HashSet::new();
    let mut stack = vec![Arc::clone(x)];
    while let Some(e) = stack.pop() {
        match &e.node {
            ExprNode::Subquery { .. } => {
                reads.extend(subquery_reads(&e).iter().map(|id| id.0));
                continue;
            }
            ExprNode::Resolved(ResolvedExpr::Column(c) | ResolvedExpr::OuterColumn(c)) => {
                reads.insert(c.id.0);
            }
            _ => {}
        }
        e.for_each_child(&mut |k| stack.push(Arc::clone(k)));
    }
    Some(crate::cache::pinned_expr_hash(x, reads))
}

/// `e` with every `NOT` above an `AND`, an `OR` or another `NOT` that holds
/// a subquery pushed down to its operands (De Morgan's laws and `NOT NOT x =
/// x`, exact in three-valued logic), as
/// Spark's `BooleanSimplification` does before its subquery rewrite: a
/// `NOT` then wraps the `IN` itself, whose null-aware join gives the NULL
/// that `NOT (a > 5 OR a IN (... NULL ...))` must keep (an existence join's
/// column alone is never NULL).
pub(super) fn push_not(e: &Arc<Expr>) -> Arc<Expr> {
    fn not_of(e: &Arc<Expr>) -> Option<&Arc<Expr>> {
        match super::builtin_args(e) {
            Some((Builtin::Not, [x])) => Some(x),
            _ => None,
        }
    }
    fn push(e: &Arc<Expr>, negate: bool) -> Arc<Expr> {
        if !has_subquery(Node::Expr(e)) {
            return if negate {
                boolean(Builtin::Not, vec![Arc::clone(e)])
            } else {
                Arc::clone(e)
            };
        }
        if let Some(x) = not_of(e) {
            return push(x, !negate);
        }
        match super::builtin_args(e) {
            Some((op @ (Builtin::And | Builtin::Or), [a, b])) => {
                let op = match (op, negate) {
                    (Builtin::And, true) => Builtin::Or,
                    (Builtin::Or, true) => Builtin::And,
                    (op, _) => op,
                };
                boolean(op, vec![push(a, negate), push(b, negate)])
            }
            _ if negate => boolean(Builtin::Not, vec![Arc::clone(e)]),
            _ => Arc::clone(e),
        }
    }
    // Only a `NOT` over a connective or a `NOT` with a subquery inside
    // changes.
    let mut changes = false;
    let mut stack = vec![Arc::clone(e)];
    while let Some(x) = stack.pop() {
        if let Some(inner) = not_of(&x)
            && matches!(
                super::builtin_args(inner),
                Some((Builtin::And | Builtin::Or | Builtin::Not, _))
            )
            && has_subquery(Node::Expr(inner))
        {
            changes = true;
            break;
        }
        x.for_each_child(&mut |k| stack.push(Arc::clone(k)));
    }
    if !changes {
        return Arc::clone(e);
    }
    let out = Arc::clone(e).transform_down(&mut |x: Arc<Expr>| {
        Ok::<_, std::convert::Infallible>(match not_of(&x) {
            Some(inner)
                if matches!(
                    super::builtin_args(inner),
                    Some((Builtin::And | Builtin::Or | Builtin::Not, _))
                ) && has_subquery(Node::Expr(inner)) =>
            {
                push(inner, true)
            }
            _ => x,
        })
    });
    out.unwrap_or_else(|never| match never {})
}

/// [`super::needs_domain`], or a `LIMIT` and / or `OFFSET` over a correlation that
/// is not an equality (`WHERE t2b <= t1d LIMIT 2`): its rows are ranked
/// within each value of the outer columns, which only the domain gives (an
/// equality's keys partition the ranking without it).
///
/// A conjunct that reads only outer columns (`WHERE x1 < x2 ... LIMIT 1`)
/// is left out: Spark 4.2.0 answers it with the first row in input order,
/// ignoring the subquery's `ORDER BY`, which this does not reproduce, so it
/// stays refused rather than answered differently.
pub(super) fn limit_hit(p: &LogicalPlan) -> bool {
    super::needs_domain(p)
        || super::bounded(p)
            .is_some_and(|b| super::non_equality_correlation(&b.below) && reads_inner(&b.below))
}

/// Whether every correlated conjunct of the filters on `p`'s path down
/// (through projections, sorts and aliases) reads an inner column too.
fn reads_inner(p: &LogicalPlan) -> bool {
    match &p.node {
        PlanNode::Filter { input, predicate } => {
            conjuncts(predicate)
                .iter()
                .filter(|c| has_outer(Node::Expr(c)))
                .all(|c| !inner_columns(c).is_empty())
                && reads_inner(input)
        }
        PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Repartition { input, .. }
        | PlanNode::SubqueryAlias { input, .. } => reads_inner(input),
        _ => true,
    }
}

/// The error for a legacy-count subquery whose value over no rows is unknown.
fn legacy_unknown(origin: Origin) -> AnalysisError {
    super::unsupported(
        "a correlated scalar subquery whose value over no rows is not NULL or a count",
        origin,
    )
}

/// Whether the grouping key `k` is fixed by the correlation: a constant, or a
/// column the correlation equates to an outer expression.
fn fixed_key(k: &Arc<Expr>, inner_keys: &[Arc<Expr>]) -> bool {
    match &k.node {
        ExprNode::Literal(_) => true,
        ExprNode::Resolved(ResolvedExpr::Column(c)) => inner_keys.iter().any(
            |i| matches!(&i.node, ExprNode::Resolved(ResolvedExpr::Column(o)) if o.id == c.id),
        ),
        _ => false,
    }
}

/// A grouped `HAVING` subquery's parts: the aggregate's input, its grouping
/// keys and the value expression.
type GroupedHaving = (Arc<LogicalPlan>, Vec<Arc<Expr>>, Arc<Expr>);

/// The aggregate's input, its grouping keys and the value expression of a
/// `[Project(value) <-] Filter(HAVING) <- Aggregate(GROUP BY keys)` plan whose
/// keys, items and `HAVING` read nothing of the enclosing query (the input
/// does), with a `HAVING` holding no subquery; `None` for any other shape.
fn grouped_having_parts(plan: &Arc<LogicalPlan>) -> Option<GroupedHaving> {
    let (filter, value) = match &plan.node {
        PlanNode::Project { input, exprs } => match &exprs[..] {
            [e] => match &e.node {
                ExprNode::Resolved(ResolvedExpr::Column(c)) => (input, Some(c.id)),
                _ => return None,
            },
            _ => return None,
        },
        PlanNode::Filter { .. } => (plan, None),
        _ => return None,
    };
    let PlanNode::Filter {
        input: agg,
        predicate,
    } = &filter.node
    else {
        return None;
    };
    let PlanNode::Aggregate {
        input: below,
        grouping: Grouping::GroupBy(keys),
        aggregates,
        unsorted_map_keys_from: _,
    } = &agg.node
    else {
        return None;
    };
    let reads = |x: &Arc<Expr>| has_outer(Node::Expr(x));
    let clean = !keys.is_empty()
        && !keys.iter().any(reads)
        && !aggregates.iter().any(reads)
        && !reads(predicate)
        && !has_subquery(Node::Expr(predicate))
        && has_outer(Node::Plan(below));
    // The value is the projected column, or the aggregate's only item.
    let expr = aggregates.iter().find_map(|a| match &a.node {
        ExprNode::Resolved(ResolvedExpr::Alias { expr, output })
            if value.is_none_or(|v| output.id == v)
                && (value.is_some() || aggregates.len() == 1) =>
        {
            Some(Arc::clone(expr))
        }
        _ => None,
    });
    clean.then_some(())?;
    Some((Arc::clone(below), keys.clone(), expr?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::AttrId;

    fn col(id: u64, name: &str) -> Arc<Expr> {
        Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
            BoundColumn {
                id: AttrId(id),
                name: name.to_owned(),
                data_type: DataType::Integer,
                nullable: true,
            },
        ))))
    }

    fn outer(id: u64, name: &str) -> Arc<Expr> {
        Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::OuterColumn(
            BoundColumn {
                id: AttrId(id),
                name: name.to_owned(),
                data_type: DataType::Integer,
                nullable: true,
            },
        ))))
    }

    fn lit(v: i32) -> Arc<Expr> {
        Arc::new(Expr::literal(Literal::Integer(v)))
    }

    fn in_sub(v: Arc<Expr>) -> Arc<Expr> {
        Arc::new(Expr::new(ExprNode::Subquery {
            kind: SubqueryKind::In(vec![v]),
            plan: Arc::new(LogicalPlan::new(PlanNode::OneRowRelation)),
        }))
    }

    fn op(b: Builtin, args: Vec<Arc<Expr>>) -> Arc<Expr> {
        boolean(b, args)
    }

    fn shape(e: &Expr) -> String {
        match &e.node {
            ExprNode::Subquery { .. } => "IN".to_owned(),
            ExprNode::Resolved(ResolvedExpr::Column(c)) => c.name.clone(),
            ExprNode::Literal(_) => "lit".to_owned(),
            ExprNode::Resolved(ResolvedExpr::Function(f)) => {
                let args: Vec<String> = f.args.iter().map(|a| shape(a)).collect();
                format!("{:?}({})", f.id, args.join(", "))
            }
            _ => "?".to_owned(),
        }
    }

    #[test]
    fn a_not_moves_down_to_the_subquery() {
        let a = col(1, "a");
        let gt = op(Builtin::Gt, vec![Arc::clone(&a), lit(5)]);
        let e = op(
            Builtin::Not,
            vec![op(
                Builtin::Or,
                vec![Arc::clone(&gt), in_sub(Arc::clone(&a))],
            )],
        );
        let pushed = push_not(&e);
        let want = op(
            Builtin::And,
            vec![
                op(Builtin::Not, vec![gt]),
                op(Builtin::Not, vec![in_sub(Arc::clone(&a))]),
            ],
        );
        assert_eq!(shape(&pushed), shape(&want));
        // `NOT NOT x` is `x`.
        let twice = op(
            Builtin::Not,
            vec![op(Builtin::Not, vec![in_sub(Arc::clone(&a))])],
        );
        assert_eq!(shape(&push_not(&twice)), "IN");
        // Without a subquery nothing changes.
        let plain = op(
            Builtin::Not,
            vec![op(Builtin::Or, vec![Arc::clone(&a), lit(1)])],
        );
        assert!(Arc::ptr_eq(&push_not(&plain), &plain));
    }

    #[test]
    fn keys_equal_to_constants_or_outer_expressions_are_fixed() {
        let y1 = col(1, "y1");
        let y2 = col(2, "y2");
        let scan = Arc::new(LogicalPlan::new(PlanNode::OneRowRelation));
        let filter = |predicate: Arc<Expr>| {
            LogicalPlan::new(PlanNode::Filter {
                input: Arc::clone(&scan),
                predicate,
            })
        };
        let by_constant = filter(op(Builtin::Eq, vec![Arc::clone(&y2), lit(1)]));
        assert!(fixed(&y2, &by_constant));
        assert!(!fixed(&y1, &by_constant));
        let by_outer = filter(op(Builtin::Eq, vec![outer(9, "x1"), Arc::clone(&y1)]));
        assert!(fixed(&y1, &by_outer));
        let greater = filter(op(Builtin::Gt, vec![Arc::clone(&y1), outer(9, "x1")]));
        assert!(!fixed(&y1, &greater));
    }

    #[test]
    fn joined_columns_read_outside_a_call_are_grouped() {
        let k = col(1, "k");
        let joined = col(7, "exists");
        let before = vec![BoundColumn {
            id: AttrId(1),
            name: "k".to_owned(),
            data_type: DataType::Integer,
            nullable: true,
        }];
        let keys = group_joined(vec![Arc::clone(&k)], &[Arc::clone(&joined)], &before);
        assert_eq!(keys.len(), 2);
        // Inside an aggregate call it is aggregated, not grouped.
        let count = Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
            crate::ResolvedFunction {
                id: crate::FunctionId::Builtin(Builtin::Not),
                kind: FunctionKind::Aggregate,
                args: vec![joined],
                distinct: false,
                filter: None,
                within_group: Vec::new(),
                data_type: DataType::Long,
                nullable: false,
                deterministic: true,
            },
        ))));
        let keys = group_joined(vec![k], &[count], &before);
        assert_eq!(keys.len(), 1);
    }

    #[test]
    fn the_subquery_flags_follow_session_confs() {
        use crate::analyzer::ResolutionConf;
        let conf = |kv: &[(&str, &str)]| {
            let kv: Vec<(String, String)> = kv
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect();
            ResolutionConf::from_conf(|key| {
                kv.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_str())
            })
        };
        let d = ResolutionConf::default();
        assert!(d.scalar_single_join && !d.legacy_group_by_non_equality);
        assert!(!d.legacy_exists_in_count && !d.legacy_scalar_count);
        let single = conf(&[
            ("spark.sql.optimizer.scalarSubqueryUseSingleJoin", "false"),
            (
                "spark.sql.legacy.scalarSubqueryAllowGroupByNonEqualityCorrelatedPredicate",
                "true",
            ),
        ]);
        assert!(!single.scalar_single_join && single.legacy_group_by_non_equality);
        let counts = conf(&[
            (
                "spark.sql.optimizer.decorrelateExistsSubqueryLegacyIncorrectCountHandling.enabled",
                "true",
            ),
            (
                "spark.sql.optimizer.decorrelateSubqueryLegacyIncorrectCountHandling.enabled",
                " TRUE ",
            ),
        ]);
        assert!(counts.legacy_exists_in_count && counts.legacy_scalar_count);
    }
}
