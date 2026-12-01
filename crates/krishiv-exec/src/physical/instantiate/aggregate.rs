// SPDX-License-Identifier: Apache-2.0
//! Aggregate specs and nodes, and the output filter a `Filter` above a
//! grouped aggregate hands it (`krishiv.exec.agg.outputFilter`,
//! `aggregate/output_filter.rs`): the `Filter`'s predicate, when it is
//! deterministic, reads no subquery and only the aggregate's values through
//! plain column projections, is also compiled over those values and set on
//! the aggregate. The `Filter` stays in the plan.
//!
//! The bound a `TopN` above a grouped aggregate hands it
//! (`krishiv.exec.agg.topNBound`, `operators/sort/bound.rs`) is found the
//! same way: see [`bound_target`].

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::{DataType, Schema, SchemaRef};
use krishiv_memory::SpillScope;
use krishiv_plan::{AttrId, Expr, ExprNode, ResolvedExpr};

use super::{Instantiation, Values, compile_one};
use crate::aggregate::{AggregateNode, AggregateOutput, AggregateSpec, HashAggregate};
use crate::aggregate::{OutputBound, OutputFilter, UdafEnv};
use crate::error::Result;
use crate::operators::Predicate;
use crate::operators::{SortKey, TopBound, TopN};
use crate::physical::{AggregatePlan, PhysNode, ProjectItemPlan, SubqueryPlan};
use crate::pipeline::ExecNode;
use crate::planner::eval::{Compiled, EvalEnv};

pub(crate) fn aggregate_spec(
    input: &SchemaRef,
    a: &AggregatePlan,
    env: &EvalEnv,
    spill: Option<SpillScope>,
) -> AggregateSpec {
    AggregateSpec {
        input: Arc::clone(input),
        group_by: a.group_by.clone(),
        aggregates: a.aggregates.clone(),
        output: a.output,
        ansi: env.ansi,
        spill,
        require_unit_weights: false,
        legacy_statistical: env.legacy_statistical_aggregate,
        udafs: UdafEnv::of(env.udfs.as_ref(), env.zone),
    }
}

/// The aggregate of `spec` over `input` (two for `DISTINCT` aggregates, or
/// one counting at the merge with `count_at_merge`: see
/// [`crate::aggregate::distinct_plan_with`]).
pub(crate) fn aggregate_node(
    input: Arc<dyn ExecNode>,
    spec: AggregateSpec,
    distinct: &[bool],
    count_at_merge: bool,
) -> Result<Arc<dyn ExecNode>> {
    if distinct.iter().any(|d| *d) {
        crate::aggregate::distinct_plan_with(input, spec, distinct, count_at_merge)
    } else {
        Ok(AggregateNode::new(input, HashAggregate::new(spec)?))
    }
}

/// A `Filter`'s predicate as an aggregate's output filter, before it is
/// compiled: over the attributes `layout`, which are the aggregate output
/// columns `columns`.
#[derive(Debug, Clone)]
pub(super) struct PendingFilter {
    predicate: Arc<Expr>,
    layout: Vec<AttrId>,
    columns: Vec<usize>,
}

/// The aggregate (by node address) that a `Filter` over `input` with
/// `predicate` over `layout` may hand its predicate, and what it hands: a
/// final grouped aggregate without `DISTINCT` aggregates below plain column
/// projections only, the predicate deterministic, unable to raise under
/// `ansi` (the disk phase evaluates it on every group, which a `LIMIT` above
/// may not read: review NIT-1) and reading value columns only.
pub(super) fn having_target(
    input: &PhysNode,
    layout: &[AttrId],
    predicate: &Arc<Expr>,
    ansi: bool,
) -> Option<(usize, PendingFilter)> {
    // Each Filter input column's position in the node reached so far.
    let mut at: Vec<Option<usize>> = (0..layout.len()).map(Some).collect();
    let mut node = input;
    let aggregate = loop {
        match node {
            PhysNode::Project {
                input,
                items,
                subqueries,
                ..
            } if subqueries.is_empty() => {
                for a in &mut at {
                    *a = a.and_then(|i| match items.get(i) {
                        Some(ProjectItemPlan::Column { index, .. }) => Some(*index),
                        _ => None,
                    });
                }
                node = input.as_ref();
            }
            PhysNode::Aggregate { aggregate, .. } => break aggregate,
            _ => return None,
        }
    };
    if aggregate.output != AggregateOutput::Final
        || aggregate.group_by.is_empty()
        || aggregate.distinct.iter().any(|d| *d)
        || !krishiv_plan::is_deterministic(predicate)
        || krishiv_plan::may_raise(predicate, ansi)
    {
        return None;
    }
    let keys = aggregate.group_by.len();
    let mut used = BTreeMap::new();
    if !columns_of(predicate, &mut |id| {
        let column = layout
            .iter()
            .position(|a| *a == id)
            .and_then(|i| at.get(i).copied().flatten())
            .filter(|&c| c >= keys);
        column.map(|c| used.insert(id, c)).is_some()
    }) {
        return None;
    }
    if used.is_empty() {
        return None;
    }
    let (layout, columns) = used.into_iter().unzip();
    let addr = std::ptr::from_ref(node).addr();
    Some((
        addr,
        PendingFilter {
            predicate: Arc::clone(predicate),
            layout,
            columns,
        },
    ))
}

/// A `TopN`'s bound on its first key for the aggregate below, before the
/// aggregate is built: the aggregate output column it bounds, and the
/// group keys of its tail (C5b).
#[derive(Debug, Clone)]
pub(super) struct PendingBound {
    column: usize,
    tail: Vec<usize>,
    bound: Arc<TopBound>,
}

/// The aggregate (by node address) that a `TopN` over `input` whose first
/// key is column `key` may hand its bound, and the aggregate output column
/// that key is: a final grouped aggregate without `DISTINCT` aggregates,
/// below projections that only pass columns through or add literals (a
/// computed item could raise on a group the bound drops), the key one of
/// its values.
pub(super) fn bound_target(input: &PhysNode, key: usize) -> Option<(usize, usize)> {
    let (node, column) = trace(input, key)?;
    let PhysNode::Aggregate { aggregate, .. } = node else {
        return None;
    };
    (aggregate.output == AggregateOutput::Final
        && column >= aggregate.group_by.len()
        && !aggregate.group_by.is_empty()
        && !aggregate.distinct.iter().any(|d| *d))
    .then(|| (std::ptr::from_ref(node).addr(), column))
}

/// The tail of a bound on the aggregate at `addr` (see [`bound_target`]):
/// the leading sort keys of `keys` that are its group keys passed through
/// (group key index, descending), up to the first that is not. Comparing a
/// prefix of the tail is sound (`operators/sort/bound.rs`).
fn bound_tail(input: &PhysNode, addr: usize, keys: &[SortKey]) -> Vec<(usize, bool)> {
    keys.iter()
        .map_while(|k| {
            let (node, column) = trace(input, k.column)?;
            let PhysNode::Aggregate { aggregate, .. } = node else {
                return None;
            };
            (std::ptr::from_ref(node).addr() == addr && column < aggregate.group_by.len())
                .then_some((column, k.descending))
        })
        .collect()
}

/// Column `column` of `input` traced down through projections that only
/// pass columns through or add literals (`column` itself not a literal)
/// to the first other node: that node and the column there.
fn trace(input: &PhysNode, key: usize) -> Option<(&PhysNode, usize)> {
    let mut column = key;
    let mut node = input;
    loop {
        match node {
            PhysNode::Project {
                input,
                items,
                subqueries,
                ..
            } if subqueries.is_empty() => {
                let mut at = None;
                for (i, item) in items.iter().enumerate() {
                    match item {
                        ProjectItemPlan::Column { index, .. } if i == column => {
                            at = Some(*index);
                        }
                        ProjectItemPlan::Column { .. } => {}
                        // A literal (`SELECT 1, URL, count(*) … GROUP BY 1,
                        // URL`) raises on no group.
                        ProjectItemPlan::Expr { expr, .. } if i != column && is_literal(expr) => {}
                        _ => return None,
                    }
                }
                column = at?;
                node = input.as_ref();
            }
            _ => return Some((node, column)),
        }
    }
}

/// Whether a key of type `t` can be in a bound's tail: a signed integer or
/// `DATE` (`RowLayout::int_key`).
fn tail_type(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::Date32
    )
}

/// Whether `e` is a literal, under any aliases (a session's optimizer drops
/// the literal key of `GROUP BY 1, URL` and the projection above computes
/// `1 AS 1`).
fn is_literal(e: &Expr) -> bool {
    match &e.node {
        ExprNode::Literal(_) => true,
        ExprNode::Alias { expr, .. } | ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) => {
            is_literal(expr)
        }
        _ => false,
    }
}

/// Calls `f` on every column `e` reads; false as soon as `f` refuses one.
fn columns_of(e: &Expr, f: &mut impl FnMut(AttrId) -> bool) -> bool {
    if let ExprNode::Resolved(ResolvedExpr::Column(c)) = &e.node
        && !f(c.id)
    {
        return false;
    }
    let mut ok = true;
    e.for_each_child(&mut |child| ok = ok && columns_of(child, f));
    ok
}

impl crate::physical::WorkerContext {
    /// `krishiv.exec.agg.outputFilter` from this worker's configuration.
    pub(crate) fn agg_output_filter(&self) -> bool {
        use krishiv_common::config::{ConfigValue, EXEC_AGG_OUTPUT_FILTER as E};
        self.config
            .as_deref()
            .map_or(E.default.as_ref(), |c| c.get(&E))
            .and_then(ConfigValue::as_bool)
            .unwrap_or(true)
    }
}

impl crate::physical::WorkerContext {
    /// `krishiv.exec.agg.topNBound` from this worker's configuration.
    pub(crate) fn agg_top_n_bound(&self) -> bool {
        use krishiv_common::config::{ConfigValue, EXEC_AGG_TOP_N_BOUND as E};
        self.config
            .as_deref()
            .map_or(E.default.as_ref(), |c| c.get(&E))
            .and_then(ConfigValue::as_bool)
            .unwrap_or(true)
    }
}

impl Instantiation<'_> {
    /// Records the bound a `TopN` of `limit` rows by `keys` over `input`
    /// hands the aggregate below it, when it may (see [`bound_target`]).
    /// Called before `input` is built; [`Self::top_n_bound`] gives the
    /// `TopN` its end of it.
    pub(super) fn note_output_bound(&mut self, input: &PhysNode, keys: &[SortKey], limit: u64) {
        let Some(key) = keys.first().filter(|_| limit > 0) else {
            return;
        };
        if !self.worker.agg_top_n_bound() {
            return;
        }
        if let Some((addr, column)) = bound_target(input, key.column) {
            let (tail, descending): (Vec<_>, Vec<_>) =
                bound_tail(input, addr, &keys[1..]).into_iter().unzip();
            let bound = Arc::new(TopBound::with_tail(key.descending, descending));
            self.output_bounds.insert(
                addr,
                PendingBound {
                    column,
                    tail,
                    bound,
                },
            );
        }
    }

    /// `top`, the `TopN` by `keys` over `input` (built, with columns
    /// `schema`), offering its bound to the aggregate below if one was
    /// recorded for it and the first key is a 64-bit integer.
    pub(super) fn top_n_bound(
        &self,
        input: &PhysNode,
        schema: &SchemaRef,
        keys: &[SortKey],
        top: TopN,
    ) -> TopN {
        let pending = keys.first().and_then(|key| {
            let int = schema.fields().get(key.column)?.data_type() == &DataType::Int64;
            let (addr, _) = bound_target(input, key.column).filter(|_| int)?;
            self.output_bounds.get(&addr)
        });
        match pending {
            Some(p) => {
                // The tail's columns here, up to the first of a type the
                // aggregate cannot read in place (`with_output_bound` cuts
                // its tail at the same key).
                let tail = keys
                    .iter()
                    .skip(1)
                    .take(p.tail.len())
                    .map(|k| k.column)
                    .take_while(|&c| {
                        schema
                            .fields()
                            .get(c)
                            .is_some_and(|f| tail_type(f.data_type()))
                    })
                    .collect();
                top.with_output_bound_tail(Arc::clone(&p.bound), tail)
            }
            None => top,
        }
    }

    /// `agg`, the aggregate of node `n` with output `schema`, testing the
    /// bound a `TopN` above recorded for it, if any, on a 64-bit integer
    /// value.
    fn with_output_bound(
        &self,
        n: &PhysNode,
        schema: &SchemaRef,
        agg: Arc<HashAggregate>,
    ) -> Arc<HashAggregate> {
        match self.output_bounds.get(&std::ptr::from_ref(n).addr()) {
            Some(p)
                if schema.fields().get(p.column).map(|f| f.data_type())
                    == Some(&DataType::Int64) =>
            {
                let tail = p
                    .tail
                    .iter()
                    .copied()
                    .take_while(|&c| {
                        schema
                            .fields()
                            .get(c)
                            .is_some_and(|f| tail_type(f.data_type()))
                    })
                    .collect();
                let bound = OutputBound::with_tail(p.column, tail, Arc::clone(&p.bound));
                HashAggregate::with_output_bound(agg, bound)
            }
            _ => agg,
        }
    }

    /// Records the output filter a `Filter` over `input` hands the
    /// aggregate below it, when it may (see [`having_target`]).
    pub(super) fn note_output_filter(
        &mut self,
        input: &PhysNode,
        layout: &[AttrId],
        predicate: &Arc<Expr>,
        subqueries: &[SubqueryPlan],
    ) {
        if !subqueries.is_empty() || !self.worker.agg_output_filter() {
            return;
        }
        if let Some((addr, pending)) = having_target(input, layout, predicate, self.env.ansi) {
            self.output_filters.insert(addr, pending);
        }
    }

    /// `agg`, the aggregate of node `n` with output `schema`, with the
    /// output filter a `Filter` above recorded for it and the bound a `TopN`
    /// above recorded for it, if any.
    pub(super) fn with_output_filter(
        &self,
        n: &PhysNode,
        schema: &SchemaRef,
        agg: Arc<HashAggregate>,
    ) -> Result<Arc<HashAggregate>> {
        let agg = self.with_output_bound(n, schema, agg);
        let Some(p) = self.output_filters.get(&std::ptr::from_ref(n).addr()) else {
            return Ok(agg);
        };
        let fields: Vec<_> = p
            .columns
            .iter()
            .filter_map(|&c| schema.fields().get(c).cloned())
            .collect();
        let values = Arc::new(Schema::new(fields));
        let v = Values {
            env: &self.env,
            subqueries: &[],
        };
        let predicate = compile_one(&p.predicate, &p.layout, &values, &v)?;
        let filter = OutputFilter::new(
            Arc::new(Compiled(predicate)) as Arc<dyn Predicate>,
            p.columns.clone(),
            values,
        );
        Ok(HashAggregate::with_output_filter(agg, filter))
    }

    /// [`aggregate_node`] for node `n`, with its output filter.
    pub(super) fn aggregate_node_of(
        &self,
        n: &PhysNode,
        input: Arc<dyn ExecNode>,
        spec: AggregateSpec,
        distinct: &[bool],
    ) -> Result<Arc<dyn ExecNode>> {
        let addr = std::ptr::from_ref(n).addr();
        if distinct.iter().any(|d| *d)
            || !(self.output_filters.contains_key(&addr) || self.output_bounds.contains_key(&addr))
        {
            return aggregate_node(input, spec, distinct, self.worker.distinct_count_at_merge());
        }
        let schema = spec.output_schema()?;
        let agg = self.with_output_filter(n, &schema, HashAggregate::new(spec)?)?;
        Ok(AggregateNode::new(input, agg))
    }
}
