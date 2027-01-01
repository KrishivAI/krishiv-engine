// SPDX-License-Identifier: Apache-2.0
//! Extraction of model calls: each one moves out of its expression into an
//! `AiEval` node below, and a column takes its place. The calls of Python
//! functions beside, inside or around them are extracted by the same walk.

use std::collections::HashSet;
use std::sync::Arc;

use krishiv_plan::{
    AttrId, BoundColumn, Expr, ExprNode, JoinKind, JoinStrategy, LogicalPlan, ResolvedExpr, ai_call,
};
use krishiv_types::DataType;

use super::ai_guard::{Step, has_ai_call, holds_call, next_steps, replaced};
use super::build::{Planned, Planner, has_subquery, internal, unsupported};
use super::explain::ExplainNode;
use super::python_udf::conjoined;
use super::runtime_filter::kept;
use crate::error::Result;
use crate::physical::{AiCallPlan, PhysNode, compile_all};
use crate::python_eval::output_schema;

/// `expr` evaluated in the ANSI mode of the place it was taken from.
pub(crate) fn in_mode(expr: &Arc<Expr>, ansi: Option<bool>, data_type: &DataType) -> Arc<Expr> {
    let Some(ansi) = ansi else {
        return Arc::clone(expr);
    };
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::EvalMode {
        ansi,
        expr: Arc::clone(expr),
        data_type: data_type.clone(),
        nullable: true,
    })))
}

/// The type of a condition that is not deterministic: a function, a cast or a read over one, each of
/// which names its type.
fn condition_type(e: &Expr) -> Result<DataType> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Function(f)) => Ok(f.data_type.clone()),
        ExprNode::Resolved(
            ResolvedExpr::Field { data_type, .. } | ResolvedExpr::EvalMode { data_type, .. },
        ) => Ok(data_type.clone()),
        ExprNode::Resolved(ResolvedExpr::Alias { output, .. }) => Ok(output.data_type.clone()),
        ExprNode::Cast { to, .. } => Ok(to.clone()),
        _ => Err(internal("a computed condition names no type")),
    }
}

/// The attributes a step reads, its guard included.
fn step_reads(step: &Step) -> HashSet<AttrId> {
    let mut ids = HashSet::new();
    super::join::reads(&step.expr, &mut ids);
    if let Some(guard) = &step.guard {
        super::join::reads(guard, &mut ids);
    }
    ids
}

/// The rows `EXPLAIN` says a model call may be made for: the estimate of the
/// scan below, when its table reports statistics and only nodes that add no
/// rows are in between. `None` when nothing better than a default is known.
fn known_rows(input: &ExplainNode) -> Option<f64> {
    if let Some(facts) = &input.facts
        && let Some(rows) = facts.estimated_rows
        && input.children.is_empty()
    {
        return facts.tables_without_stats.is_empty().then_some(rows);
    }
    match (input.name.as_str(), input.children.as_slice()) {
        // A `LocalLimit` holds per partition, so its number bounds no total; an
        // `Exchange` moves rows (a broadcast, which repeats them, has another name).
        (
            "Filter" | "Project" | "AiEval" | "PythonEval" | "Sort" | "LocalLimit" | "Exchange",
            [below],
        ) => known_rows(below),
        // The detail starts with the limit, or with `offset` when there is none.
        ("Limit", [below]) => {
            let limit = input.detail.split(' ').next().and_then(|n| n.parse().ok());
            known_rows(below).map(|rows| limit.map_or(rows, |n: f64| rows.min(n)))
        }
        _ => None,
    }
}

impl Planner<'_> {
    /// `exprs` with every model call and Python call replaced by a column of
    /// the returned input.
    pub(crate) fn extract_calls(
        &mut self,
        input: Planned,
        exprs: &[Arc<Expr>],
    ) -> Result<(Planned, Vec<Arc<Expr>>)> {
        let (input, exprs) = self.extract_calls_where(input, exprs, &|_| true)?;
        if exprs.iter().any(|e| has_ai_call(e)) {
            return Err(unsupported(
                "AI function calls that each decide whether the other one runs",
            ));
        }
        Ok((input, exprs))
    }

    /// [`Self::extract_calls`] for the calls whose attributes `wanted`
    /// accepts; the others stay in the expressions.
    fn extract_calls_where(
        &mut self,
        mut input: Planned,
        exprs: &[Arc<Expr>],
        wanted: &dyn Fn(&HashSet<AttrId>) -> bool,
    ) -> Result<(Planned, Vec<Arc<Expr>>)> {
        let mut exprs = exprs.to_vec();
        loop {
            // A Python call over a model call waits for its answer.
            (input, exprs) = self.extract_python_where(input, &exprs, &|call| {
                let mut ids = HashSet::new();
                super::join::reads(call, &mut ids);
                !has_ai_call(call) && wanted(&ids)
            })?;
            let mut steps = next_steps(&exprs)?;
            steps.retain(|step| wanted(&step_reads(step)));
            if steps.is_empty() {
                return Ok((input, exprs));
            }
            let (calls, conditions): (Vec<Step>, Vec<Step>) =
                steps.into_iter().partition(|s| ai_call(&s.expr).is_some());
            let mut columns = Vec::new();
            if !conditions.is_empty() {
                let types = conditions
                    .iter()
                    .map(|s| condition_type(&s.expr))
                    .collect::<Result<Vec<_>>>()?;
                let computed: Vec<Arc<Expr>> = conditions
                    .iter()
                    .zip(&types)
                    .map(|(s, t)| s.where_reached(in_mode(&s.expr, s.ansi, t), t.clone()))
                    .collect();
                let (with, indices) = self.with_columns(input, &computed)?;
                for ((step, data_type), index) in conditions.into_iter().zip(types).zip(indices) {
                    let id = *with
                        .layout
                        .get(index)
                        .ok_or_else(|| internal("a computed condition has no column"))?;
                    let column = BoundColumn {
                        id,
                        name: "aiCondition".to_owned(),
                        data_type,
                        nullable: true,
                    };
                    columns.push((step.expr, column));
                }
                input = with;
            }
            if !calls.is_empty() {
                let mut named = Vec::with_capacity(calls.len());
                for (i, step) in calls.into_iter().enumerate() {
                    let Some((_, f)) = ai_call(&step.expr) else {
                        return Err(internal("a model call is not a call"));
                    };
                    let column = BoundColumn {
                        id: self.fresh_id(),
                        name: format!("aiCall{i}"),
                        data_type: f.data_type.clone(),
                        nullable: true,
                    };
                    named.push((step, column));
                }
                input = self.ai_eval(input, &named)?;
                columns.extend(named.into_iter().map(|(step, c)| (step.expr, c)));
            }
            exprs = replaced(&exprs, &columns)?;
        }
    }

    /// The node that makes `calls` over `input`, one new column per call.
    fn ai_eval(&mut self, input: Planned, calls: &[(Step, BoundColumn)]) -> Result<Planned> {
        let prepared = self.prepare(&[])?;
        let mut named = Vec::with_capacity(calls.len());
        let mut details = Vec::with_capacity(calls.len());
        let mut plans = Vec::with_capacity(calls.len());
        for (step, column) in calls {
            if has_subquery(&step.expr) || step.guard.as_ref().is_some_and(|g| has_subquery(g)) {
                return Err(unsupported(
                    "a subquery in the arguments of an AI function or in a condition around it",
                ));
            }
            let plan = AiCallPlan {
                call: Arc::clone(&step.expr),
                ansi: step.ansi,
                guard: step.guard.clone(),
                output: column.id,
            };
            // The checks the operator makes again when it starts.
            let inputs = plan.inputs()?;
            let inputs: Vec<&Expr> = inputs.iter().map(AsRef::as_ref).collect();
            compile_all(
                &inputs,
                &input.layout,
                &input.schema,
                &self.values(&prepared),
            )?;
            named.push((column.name.clone(), column.data_type.to_arrow()));
            let when = plan.guard.as_ref().map(|g| format!(" WHEN {g}"));
            let when = when.unwrap_or_default();
            details.push(format!("{} AS {}{when}", plan.call, column.name));
            plans.push(plan);
        }
        if let Some(rows) = known_rows(&input.explain) {
            details.push(format!("up to about {rows:.0} rows"));
        }
        let schema = output_schema(&input.schema, &named);
        let mut layout = input.layout.clone();
        layout.extend(calls.iter().map(|(_, c)| c.id));
        Ok(Planned {
            sites: kept(&input.sites, &layout),
            placement: input.placement.restrict(&layout),
            ordering: input.ordering.clone(),
            schema,
            node: PhysNode::AiEval {
                input: Box::new(input.node),
                layout: input.layout,
                calls: plans,
            },
            layout,
            explain: ExplainNode::new("AiEval", details.join(", "), vec![input.explain]),
        })
    }

    /// A filter whose predicate holds a model call: the conjuncts that need no
    /// call drop their rows first, so those rows send no request.
    pub(super) fn ai_filter(&mut self, input: Planned, predicate: &Arc<Expr>) -> Result<Planned> {
        let mut conjuncts = Vec::new();
        super::join::conjuncts_of(predicate, &mut conjuncts);
        // A condition written after a model call stays after it when it can
        // raise: the call's answer may be what keeps its bad rows out.
        let (mut first, mut rest) = (Vec::new(), Vec::new());
        let mut after_call = false;
        for c in conjuncts {
            let pinned = holds_call(&c) || !krishiv_plan::is_deterministic(&c);
            if pinned || (after_call && krishiv_plan::may_raise(&c, self.env.ansi)) {
                after_call = true;
                rest.push(c);
            } else {
                first.push(c);
            }
        }
        let input = match conjoined(first) {
            Some(first) => self.filter(input, &first)?,
            None => input,
        };
        let rest = conjoined(rest).ok_or_else(|| internal("a filter lost its model call"))?;
        let (input, exprs) = self.extract_calls(input, std::slice::from_ref(&rest))?;
        let predicate = exprs
            .first()
            .ok_or_else(|| internal("a filter lost its predicate"))?;
        self.filter(input, predicate)
    }

    /// An outer, semi or anti join whose condition holds a model call: each
    /// call runs below the join, on the side it reads.
    pub(super) fn outer_join_with_ai_calls(
        &mut self,
        logical: (&Arc<LogicalPlan>, &Arc<LogicalPlan>),
        (mut lp, mut rp): (Planned, Planned),
        hints: (Option<JoinStrategy>, Option<JoinStrategy>),
        kind: JoinKind,
        on: &Arc<Expr>,
    ) -> Result<Planned> {
        let lids: HashSet<AttrId> = lp.layout.iter().copied().collect();
        let rids: HashSet<AttrId> = rp.layout.iter().copied().collect();
        // Conditions of one side guard that side's calls. A condition over
        // both sides cannot: it has no value below the join.
        let mut conjuncts = Vec::new();
        super::join::conjuncts_of(on, &mut conjuncts);
        let (mut of_left, mut of_right, mut exprs) = (Vec::new(), Vec::new(), Vec::new());
        for conjunct in conjuncts {
            let mut ids = HashSet::new();
            super::join::reads(&conjunct, &mut ids);
            if ids.is_disjoint(&rids) {
                of_left.push(conjunct);
            } else if ids.is_disjoint(&lids) {
                of_right.push(conjunct);
            } else {
                exprs.push(conjunct);
            }
        }
        exprs.extend(conjoined(of_left));
        exprs.extend(conjoined(of_right));
        loop {
            let before = exprs.clone();
            (lp, exprs) = self.extract_calls_where(lp, &exprs, &|ids| ids.is_disjoint(&rids))?;
            (rp, exprs) = self.extract_calls_where(rp, &exprs, &|ids| {
                !ids.is_empty() && ids.is_disjoint(&lids)
            })?;
            if before.iter().zip(&exprs).all(|(a, b)| Arc::ptr_eq(a, b)) {
                break;
            }
        }
        if exprs.iter().any(|e| holds_call(e)) {
            return Err(unsupported(
                "an AI function call over both sides of an outer, semi or anti join in its ON clause",
            ));
        }
        let on = conjoined(exprs).ok_or_else(|| internal("a join lost its condition"))?;
        self.join_planned(logical, (lp, rp), hints, kind, Some(&on), None)
    }
}
