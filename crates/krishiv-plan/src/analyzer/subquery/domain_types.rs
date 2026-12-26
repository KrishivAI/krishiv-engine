// SPDX-License-Identifier: Apache-2.0
//! Spark's refusal of a correlation whose domain would hold a map
//! (`UNSUPPORTED_CORRELATED_REFERENCE_DATA_TYPE`).

use krishiv_common::error::UnsupportedSubqueryExpressionCategoryCorrelatedColumnIsNotAllowedInPredicate as PulledPredicate;
use krishiv_common::error::UnsupportedSubqueryExpressionCategoryUnsupportedCorrelatedReferenceDataType as UnsupportedDomainType;

use super::*;
use crate::ReadSource;
use crate::analyzer::holds_map;
use crate::analyzer::up_cast::can_up_cast;

/// An outer column a domain cannot hold, and where it is read.
type Offender = (BoundColumn, Origin);

/// The outer columns some expressions read.
#[derive(Default)]
struct OuterReads {
    /// Whether they read any.
    any: bool,
    /// Those whose type holds a map.
    offending: Vec<Offender>,
}

impl OuterReads {
    /// Adds what `e` reads, not looking into nested subqueries' plans. With
    /// `map_key_reads`, `outer_map[key]` counts as a reference of the
    /// value's type (Spark 4.0+ puts the extracted value in the domain).
    fn add(&mut self, e: &Arc<Expr>, map_key_reads: bool) {
        let mut seen = HashSet::new();
        let mut stack = vec![e];
        while let Some(x) = stack.pop() {
            if !seen.insert(addr(&**x)) {
                continue;
            }
            match &x.node {
                ExprNode::Resolved(ResolvedExpr::OuterColumn(c)) => {
                    self.any = true;
                    if holds_map(&c.data_type) {
                        add_offender(&mut self.offending, (c.clone(), x.origin));
                    }
                }
                ExprNode::Resolved(ResolvedExpr::Function(f))
                    if map_key_reads && reads_simple_outer_value(f) =>
                {
                    self.any = true;
                    stack.extend(f.args.get(1));
                }
                _ => x.for_each_child(&mut |k| stack.push(k)),
            }
        }
    }
}

/// Whether `f` is `outer_map[key]` with a key that reads no inner column and
/// a value that holds no map.
fn reads_simple_outer_value(f: &ResolvedFunction) -> bool {
    let (FunctionId::Registry { name, .. }, [map, key]) = (&f.id, f.args.as_slice()) else {
        return false;
    };
    let ExprNode::Resolved(ResolvedExpr::OuterColumn(c)) = &map.node else {
        return false;
    };
    let DataType::Map(m) = &c.data_type else {
        return false;
    };
    name == "__subscript" && !holds_map(m.value_type()) && inner_columns(key).is_empty()
}

fn add_offender(to: &mut Vec<Offender>, one: Offender) {
    if !to.iter().any(|(c, _)| c.id == one.0.id) {
        to.push(one);
    }
}

/// Spark's `canPullUpOverAgg`: whether a correlated conjunct may move above
/// an aggregate, so its outer columns need no domain.
fn can_pull_up_over_aggregate(e: &Arc<Expr>) -> bool {
    let supported = |x: &Arc<Expr>| match &x.node {
        ExprNode::Resolved(ResolvedExpr::Column(_)) => true,
        ExprNode::Cast { expr, .. } => {
            matches!(&expr.node, ExprNode::Resolved(ResolvedExpr::Column(c))
                if typed(x).0.is_some_and(|to| can_up_cast(&c.data_type, &to)))
        }
        _ => false,
    };
    if let Some((Builtin::Eq | Builtin::EqNullSafe, [a, b])) = builtin_args(e) {
        if supported(a) {
            return inner_columns(b).is_empty();
        }
        if supported(b) {
            return inner_columns(a).is_empty();
        }
    }
    inner_columns(e).is_empty()
}

/// The inputs of `p` the enclosing correlation reaches: a lateral join's
/// right side reads the join's own left side instead.
fn reached(p: &LogicalPlan) -> Vec<&Arc<LogicalPlan>> {
    let mut out = Vec::new();
    match &p.node {
        PlanNode::Join { left, right, .. } if reads_left(left, right) => out.push(left),
        _ => p.for_each_child(&mut |c| out.push(c)),
    }
    out
}

/// Spark 3.5 pulls the correlated conjuncts of an `EXISTS` or `IN` subquery
/// up without a domain: below an aggregate it refuses one that cannot move
/// above it (`CORRELATED_COLUMN_IS_NOT_ALLOWED_IN_PREDICATE`).
pub(super) fn check_pulled_predicates(plan: &Arc<LogicalPlan>) -> R<()> {
    let mut seen = HashSet::new();
    let mut stack = vec![(plan, false)];
    while let Some((p, aggregated)) = stack.pop() {
        if !seen.insert((addr(&**p), aggregated)) {
            continue;
        }
        if let PlanNode::Filter { predicate, .. } = &p.node
            && aggregated
        {
            let refused: Vec<Arc<Expr>> = conjuncts(predicate)
                .into_iter()
                .filter(|c| {
                    let mut reads = OuterReads::default();
                    reads.add(c, false);
                    reads.any && !can_pull_up_over_aggregate(c)
                })
                .collect();
            if let Some(first) = refused.first() {
                let shown: Vec<String> = refused.iter().map(|c| pretty(c, None)).collect();
                return Err(AnalysisError::new(
                    PulledPredicate {
                        tree_node: format!("{}\n{p}", shown.join("\n")),
                    },
                    first.origin,
                ));
            }
        }
        // Spark's walk starts over below a `DISTINCT`.
        let below = match &p.node {
            PlanNode::Aggregate { .. } => true,
            PlanNode::Distinct { .. } => false,
            _ => aggregated,
        };
        stack.extend(reached(p).into_iter().map(|k| (k, below)));
    }
    Ok(())
}

/// One step of the walk: a relation and what the operators above it ask.
struct Step<'a> {
    plan: &'a Arc<LogicalPlan>,
    /// The offending columns read above, by id.
    carried: Vec<Offender>,
    /// Below an operator a conjunct may not always be pulled over.
    aggregated: bool,
    /// Below a set operation, whose sides each need the whole domain.
    under_set_op: bool,
}

impl Rewriter {
    /// Spark's `DecorrelateInnerQuery` joins the distinct values of the
    /// outer columns (the domain) where `plan` reads them other than in a
    /// conjunct it can pull up, and refuses a column whose type cannot be
    /// grouped (one that holds a map). `base` is the lateral join's left
    /// side; without it the column's relation is looked for in the query.
    pub(super) fn check_domain_types(
        &self,
        plan: &Arc<LogicalPlan>,
        base: Option<&Arc<LogicalPlan>>,
    ) -> R<()> {
        if !plan_outer_columns(plan)
            .iter()
            .any(|c| holds_map(&c.data_type))
        {
            return Ok(());
        }
        let correlated = correlated_relations(plan);
        let reads_outer = |p: &Arc<LogicalPlan>| correlated.contains(&addr(&**p));
        let mut seen: HashSet<(usize, bool, bool, Vec<AttrId>)> = HashSet::new();
        let mut stack = vec![Step {
            plan,
            carried: Vec::new(),
            aggregated: false,
            under_set_op: false,
        }];
        while let Some(mut at) = stack.pop() {
            let ids = at.carried.iter().map(|(c, _)| c.id).collect();
            if !seen.insert((addr(&**at.plan), at.aggregated, at.under_set_op, ids)) {
                continue;
            }
            if !reads_outer(at.plan) {
                // The domain joins here.
                if let Some((column, origin)) = at
                    .carried
                    .iter()
                    .min_by(|(a, _), (b, _)| (&a.name, a.id).cmp(&(&b.name, b.id)))
                {
                    return Err(self.unsupported_domain(column, *origin, base));
                }
                continue;
            }
            for one in self.needs_domain(&at) {
                add_offender(&mut at.carried, one);
            }
            match &at.plan.node {
                PlanNode::Aggregate { .. }
                | PlanNode::Window { .. }
                | PlanNode::Limit { .. }
                | PlanNode::Offset { .. }
                | PlanNode::Distinct { .. } => at.aggregated = true,
                PlanNode::SetOp { .. } | PlanNode::Union { .. } => at.under_set_op = true,
                PlanNode::Generate { .. } => at.under_set_op = false,
                _ => {}
            }
            at.carried.sort_by_key(|(c, _)| c.id);
            let kids = reached(at.plan);
            let to_all = matches!(
                at.plan.node,
                PlanNode::SetOp { .. } | PlanNode::Union { .. }
            );
            let mut taken: Vec<bool> = match (&at.plan.node, kids.as_slice()) {
                (PlanNode::Join { kind, .. }, [l, r]) => vec![
                    reads_outer(l)
                        || matches!(
                            kind,
                            JoinKind::LeftOuter
                                | JoinKind::LeftSemi
                                | JoinKind::LeftAnti
                                | JoinKind::FullOuter
                        ),
                    reads_outer(r) || matches!(kind, JoinKind::RightOuter | JoinKind::FullOuter),
                ],
                _ => kids.iter().map(|k| to_all || reads_outer(k)).collect(),
            };
            if !taken.contains(&true)
                && let Some(first) = taken.first_mut()
            {
                *first = true;
            }
            for (kid, _) in kids.into_iter().zip(taken).filter(|(_, t)| *t) {
                stack.push(Step {
                    plan: kid,
                    carried: at.carried.clone(),
                    aggregated: at.aggregated,
                    under_set_op: at.under_set_op,
                });
            }
        }
        Ok(())
    }

    /// The offending columns the relation of `at` itself needs in a domain.
    fn needs_domain(&self, at: &Step<'_>) -> Vec<Offender> {
        let mut reads = OuterReads::default();
        match &at.plan.node {
            PlanNode::Filter { predicate, .. } => {
                if at.aggregated || at.under_set_op {
                    for c in conjuncts(predicate) {
                        if at.under_set_op || !can_pull_up_over_aggregate(&c) {
                            reads.add(&c, self.map_values_in_domains);
                        }
                    }
                }
            }
            PlanNode::SetOp { .. } | PlanNode::Union { .. } => {
                let mut seen = HashSet::new();
                let mut stack = vec![at.plan];
                while let Some(p) = stack.pop() {
                    if seen.insert(addr(&**p)) {
                        p.for_each_expr(&mut |e| reads.add(e, self.map_values_in_domains));
                        stack.extend(reached(p));
                    }
                }
            }
            _ => at
                .plan
                .for_each_expr(&mut |e| reads.add(e, self.map_values_in_domains)),
        }
        reads.offending
    }

    fn unsupported_domain(
        &self,
        column: &BoundColumn,
        origin: Origin,
        base: Option<&Arc<LogicalPlan>>,
    ) -> AnalysisError {
        let qualifier = match base {
            Some(b) => qualifier(b, column.id),
            None => self.outer_qualifier(column.id),
        };
        let expr = qualifier.map_or_else(|| column.name.clone(), |q| q.join("."));
        AnalysisError::new(
            UnsupportedDomainType {
                expr,
                data_type: column.data_type.type_name(),
            },
            origin,
        )
    }

    /// The full name of the outer column `id` in the relation whose
    /// subquery reads it.
    fn outer_qualifier(&self, id: AttrId) -> Option<Vec<String>> {
        let mut found = None;
        let _ = visit_distinct(Node::Plan(&self.root), |n| {
            let Node::Plan(p) = n else {
                return ControlFlow::Continue(());
            };
            let mut hosts = false;
            p.for_each_expr(&mut |e| {
                hosts = hosts
                    || subqueries(e).iter().any(|s| {
                        matches!(&s.node, ExprNode::Subquery { plan, .. }
                            if plan_outer_columns(plan).iter().any(|c| c.id == id))
                    });
            });
            if hosts {
                p.for_each_child(&mut |c| {
                    if found.is_none() {
                        found = qualifier(c, id);
                    }
                });
            }
            if found.is_some() {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        });
        found
    }
}

/// The addresses of the relations of `plan` that read, themselves or below,
/// the query around it.
fn correlated_relations(plan: &Arc<LogicalPlan>) -> HashSet<usize> {
    let mut done = HashSet::new();
    let mut out = HashSet::new();
    let mut stack = vec![(plan, false)];
    while let Some((p, expanded)) = stack.pop() {
        let key = addr(&**p);
        if done.contains(&key) {
            continue;
        }
        let kids = reached(p);
        if !expanded {
            stack.push((p, true));
            stack.extend(kids.into_iter().map(|k| (k, false)));
            continue;
        }
        done.insert(key);
        let mut own = OuterReads::default();
        p.for_each_expr(&mut |e| own.add(e, false));
        if own.any || kids.iter().any(|k| out.contains(&addr(&***k))) {
            out.insert(key);
        }
    }
    out
}

/// The full name of the column `id` in `plan`: its own name after its
/// outermost alias, or after its table's full name.
fn qualifier(plan: &Arc<LogicalPlan>, id: AttrId) -> Option<Vec<String>> {
    let mut seen = HashSet::new();
    let mut stack = vec![plan];
    while let Some(p) = stack.pop() {
        if !seen.insert(addr(&**p)) {
            continue;
        }
        match &p.node {
            PlanNode::SubqueryAlias { alias, .. }
                if let Some(name) = p
                    .resolved_output()
                    .and_then(|out| out.iter().find(|c| c.id == id).map(|c| c.name.clone())) =>
            {
                return Some(
                    alias
                        .split(crate::plan::ALIAS_PART_SEP)
                        .map(str::to_owned)
                        .chain([name])
                        .collect(),
                );
            }
            PlanNode::Scan(s) if let Some(c) = s.output.iter().find(|c| c.id == id) => {
                let ReadSource::Table { name, .. } = &s.source else {
                    return None;
                };
                let missing = 3_usize.saturating_sub(name.len());
                return Some(
                    ["spark_catalog", "default"]
                        .iter()
                        .take(missing)
                        .map(|part| (*part).to_owned())
                        .chain(name.iter().cloned())
                        .chain([c.name.clone()])
                        .collect(),
                );
            }
            _ => p.for_each_child(&mut |c| stack.push(c)),
        }
    }
    None
}
