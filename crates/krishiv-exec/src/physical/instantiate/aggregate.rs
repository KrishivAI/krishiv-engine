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
use krishiv_io::ColumnPath;
use krishiv_memory::SpillScope;
use krishiv_plan::{AttrId, Expr, ExprNode, ResolvedExpr};

use super::{Instantiation, Values, compile_one};
use crate::aggregate::{AggregateNode, AggregateOutput, AggregateSpec, HashAggregate};
use crate::aggregate::{OutputBound, OutputFilter, SortedRuns, UdafEnv};
use crate::error::Result;
use crate::operators::Predicate;
use crate::operators::{SortKey, SortedBounds, SortedBoundsTarget, TopBound, TopN};
use crate::physical::{AggregatePlan, PhysNode, ProjectItemPlan, ScanId, SubqueryPlan};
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
        moments: crate::aggregate::MomentRules::of(env),
        unsorted_map_keys_from: a.unsorted_map_keys_from.unwrap_or(usize::MAX),
        udafs: UdafEnv::of(env.udfs.as_ref(), env.zone),
    }
}

/// The aggregate of `spec` over `input` (two for `DISTINCT` aggregates, or
/// one counting at the merge with `count_at_merge`: see
/// [`crate::aggregate::distinct_plan_with`]); the distinct arguments keep
/// their map entry order with `keep_map_order` (the plan's
/// `unsorted_map_keys_from`, set by the planner), else their entries are sorted.
pub(crate) fn aggregate_node(
    input: Arc<dyn ExecNode>,
    spec: AggregateSpec,
    distinct: &[bool],
    count_at_merge: bool,
    keep_map_order: bool,
) -> Result<Arc<dyn ExecNode>> {
    if distinct.iter().any(|d| *d) {
        crate::aggregate::distinct_plan_keeping(
            input,
            spec,
            distinct,
            count_at_merge,
            keep_map_order,
        )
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

/// Whether `keys`, columns of `input`, are there and all constants of the
/// plan: Spark keeps the two phases of such an aggregation apart
/// (`aggregate/one_phase.rs`).
pub(super) fn constant_keys(input: &PhysNode, keys: &[usize]) -> bool {
    !keys.is_empty() && keys.iter().all(|&k| constant_column(input, k))
}

/// Whether a projection below `node` makes its column `at` from a literal.
fn constant_column(mut node: &PhysNode, mut at: usize) -> bool {
    loop {
        match node {
            PhysNode::Project { input, items, .. } => match items.get(at) {
                Some(ProjectItemPlan::Column { index, .. }) => {
                    at = *index;
                    node = input.as_ref();
                }
                Some(ProjectItemPlan::Expr { expr, .. }) => {
                    return is_literal(expr);
                }
                _ => return false,
            },
            PhysNode::Filter { input, .. } | PhysNode::Limit { input, .. } => {
                node = input.as_ref();
            }
            _ => return false,
        }
    }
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
/// aggregate is built: the aggregate output column it bounds.
#[derive(Debug, Clone)]
pub(super) struct PendingBound {
    column: usize,
    bound: Arc<TopBound>,
}

/// The aggregate (by node address) that a `TopN` over `input` whose first
/// key is column `key` may hand its bound, and the aggregate output column
/// that key is: a final grouped aggregate without `DISTINCT` aggregates,
/// below projections that only pass columns through or add literals (a
/// computed item could raise on a group the bound drops), the key one of
/// its values.
pub(super) fn bound_target(input: &PhysNode, key: usize) -> Option<(usize, usize)> {
    let mut column = key;
    let mut node = input;
    let aggregate = loop {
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
            PhysNode::Aggregate { aggregate, .. } => break aggregate,
            _ => return None,
        }
    };
    (aggregate.output == AggregateOutput::Final
        && column >= aggregate.group_by.len()
        && !aggregate.group_by.is_empty()
        && !aggregate.distinct.iter().any(|d| *d))
    .then(|| (std::ptr::from_ref(node).addr(), column))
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
            let bound = Arc::new(TopBound::new(key.descending));
            self.output_bounds
                .insert(addr, PendingBound { column, bound });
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
            Some(p) => top.with_output_bound(Arc::clone(&p.bound)),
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
                let bound = OutputBound::new(p.column, Arc::clone(&p.bound));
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
        sorted: Option<SortedRuns>,
    ) -> Result<Arc<dyn ExecNode>> {
        let addr = std::ptr::from_ref(n).addr();
        // The plan carries whether distinct arguments keep map entry order (the analyzer decided
        // from the profile and `insertMapSortInDistinctAggregates`, `unsorted_map_keys_from`).
        let keep_map_order = spec.unsorted_map_keys_from != usize::MAX;
        if distinct.iter().any(|d| *d)
            || !(self.output_filters.contains_key(&addr)
                || self.output_bounds.contains_key(&addr)
                || sorted.is_some())
        {
            return aggregate_node(
                input,
                spec,
                distinct,
                self.worker.distinct_count_at_merge(),
                keep_map_order,
            );
        }
        let schema = spec.output_schema()?;
        let agg = self.with_output_filter(n, &schema, HashAggregate::new(spec)?)?;
        let agg = match sorted {
            Some(s) => HashAggregate::with_sorted(agg, s),
            None => agg,
        };
        Ok(AggregateNode::new(input, agg))
    }

    /// The sorted-runs state of an aggregate `plan` over `below` (design
    /// `P3-sortagg-morsel-runs.md` §1, §2), when the planner marked it and
    /// it is final: a cell the scan below fills, recorded for that scan.
    /// Call before `below` is built.
    pub(super) fn note_sorted(
        &mut self,
        plan: &AggregatePlan,
        below: &PhysNode,
    ) -> Option<SortedRuns> {
        let key = plan
            .sorted_key
            .filter(|_| plan.output == AggregateOutput::Final)?;
        let (scan, column) = sorted_scan(below, key)?;
        let cell = Arc::new(SortedBounds::new());
        self.sorted_scans.insert(
            scan,
            SortedBoundsTarget {
                column,
                cell: Arc::clone(&cell),
            },
        );
        Some(SortedRuns::new(cell, key))
    }
}

/// The scan and its table column that column `column` of `node` reads
/// through `Filter`s and column-only `Project`s (the planner's allow list,
/// `planner/aggregate.rs` `scan_column`).
fn sorted_scan(node: &PhysNode, column: usize) -> Option<(ScanId, ColumnPath)> {
    match node {
        PhysNode::Scan(scan) => {
            let path = scan.projection.get(column).filter(|p| p.0.len() == 1)?;
            scan.decided.is_none().then(|| (scan.id, path.clone()))
        }
        PhysNode::Filter { input, .. } => sorted_scan(input, column),
        PhysNode::Project { input, items, .. } => match items.get(column) {
            Some(ProjectItemPlan::Column { index, .. }) => sorted_scan(input, *index),
            _ => None,
        },
        _ => None,
    }
}
