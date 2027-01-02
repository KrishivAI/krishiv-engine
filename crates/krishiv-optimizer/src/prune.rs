// SPDX-License-Identifier: Apache-2.0
//! Column pruning (projection pushdown).
//!
//! One pass over the plan as a DAG, subquery plans included: parents before
//! children, each relation learns which of its output attributes any of
//! its consumers reads (the union over all consumers of a shared subtree);
//! then, children first, scans keep only those columns, projections and
//! aggregates drop unused outputs, and join and aggregate inputs that carry
//! extra columns get a projection. The root's output never changes; CTE
//! definitions and scalar and `IN` subquery plans keep their whole output.

use crate::expr::{AddrMap, AddrSet};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use krishiv_plan::event_time::EventTimes;
use krishiv_plan::{
    BoundColumn, Expr, ExprNode, Grouping, JoinCondition, LogicalPlan, Origin, PlanNode,
    ReadSource, ResolvedExpr, Scan, SubqueryKind,
};

use crate::expr::{Attrs, column, output_of, references_into};
use crate::stats::Statistics;

/// `root` with unused columns pruned. `stats` says which table scans can be
/// read with no column at all (see [`reads_rows_without_columns`]).
pub(crate) fn prune(root: &Arc<LogicalPlan>, stats: Option<&dyn Statistics>) -> Arc<LogicalPlan> {
    let graph = Graph::new(root);
    let req = graph.requirements();
    let mut pass = Rewrite {
        graph: &graph,
        req: &req,
        done: HashMap::new(),
        stats,
    };
    pass.node(0)
}

/// What the plan reads of each node of `root` (by address, valid while
/// `root` is alive): the columns pruning would keep at the node's output,
/// the union over its consumers. Join ordering reads it to cost a tree by
/// the columns read above it (`krishiv.optimizer.joinCost=bytes`).
pub(crate) fn requirements(root: &Arc<LogicalPlan>) -> AddrMap<LogicalPlan, Attrs> {
    let graph = Graph::new(root);
    let req = graph.requirements();
    graph
        .nodes
        .iter()
        .zip(req)
        .map(|(n, r)| (Arc::as_ptr(n), r))
        .collect()
}

/// An edge to a child relation, with what the parent reads of it (`None`:
/// everything).
type Demand = (usize, Option<Attrs>);

struct Graph {
    nodes: Vec<Arc<LogicalPlan>>,
    index: crate::expr::AddrMap<LogicalPlan, usize>,
    /// Whether the plan has a watermark, as only one over a stream does.
    watermarked: bool,
}

impl Graph {
    fn new(root: &Arc<LogicalPlan>) -> Self {
        let mut g = Self {
            nodes: Vec::new(),
            index: Default::default(),
            watermarked: false,
        };
        let mut stack = vec![Arc::clone(root)];
        while let Some(p) = stack.pop() {
            if g.index.contains_key(&Arc::as_ptr(&p)) {
                continue;
            }
            g.index.insert(Arc::as_ptr(&p), g.nodes.len());
            g.watermarked |= matches!(p.node, PlanNode::EventTimeWatermark { .. });
            p.for_each_child(&mut |c| stack.push(Arc::clone(c)));
            subqueries(&p, &mut |_, s| stack.push(Arc::clone(s)));
            g.nodes.push(p);
        }
        g
    }

    fn id(&self, p: &Arc<LogicalPlan>) -> usize {
        self.index.get(&Arc::as_ptr(p)).copied().unwrap_or(0)
    }

    /// Every edge of node `i` with its demand, given what is read of `i`.
    fn demands(&self, i: usize, req: &Attrs) -> Vec<Demand> {
        let p = &self.nodes[i];
        let mut out = Vec::new();
        let mut child = |c: &Arc<LogicalPlan>, d: Option<Attrs>| out.push((self.id(c), d));
        match &p.node {
            PlanNode::Project { input, exprs } if placeholder(input, exprs, req) => {
                child(input, Some(Attrs::default()));
            }
            PlanNode::Project { input, exprs } => child(input, Some(refs(&kept_exprs(exprs, req)))),
            PlanNode::Aggregate {
                input, aggregates, ..
            } => {
                let mut need = refs(&keep(aggregates, req));
                grouping_refs(p, &mut need);
                if self.watermarked {
                    event_time_need(p, input, &mut need);
                }
                child(input, Some(need));
            }
            PlanNode::Expand {
                input,
                projections,
                output,
            } => {
                let mut need = Attrs::default();
                for j in expand_keep(output, req) {
                    projections
                        .iter()
                        .filter_map(|row| row.get(j))
                        .for_each(|e| references_into(e, &mut need));
                }
                child(input, Some(need));
            }
            PlanNode::SubqueryAlias { input, columns, .. } => {
                // A renaming alias keeps its input whole.
                child(input, columns.is_empty().then(|| req.clone()));
            }
            // Every state column stays: an aggregate above reads a call's
            // states together, or not at all.
            PlanNode::PartialAggregate { input, .. } => {
                let mut need = Attrs::default();
                p.for_each_expr(&mut |e| references_into(e, &mut need));
                child(input, Some(need));
            }
            PlanNode::Filter { input, .. }
            | PlanNode::Sort { input, .. }
            | PlanNode::Limit { input, .. }
            | PlanNode::Offset { input, .. }
            | PlanNode::SecurityBarrier { input, .. }
            | PlanNode::Tail { input, .. }
            | PlanNode::JoinHint { input, .. }
            // A repartition reads its expressions' columns whatever is
            // read above it: Spark evaluates them under `count(*)` too.
            | PlanNode::Repartition { input, .. }
            // The metrics read their columns whatever is read above: a
            // `count` action prunes everything else, not these.
            | PlanNode::CollectMetrics { input, .. }
            // The watermark is the largest event time of every row, read above or not.
            | PlanNode::EventTimeWatermark { input, .. }
            | PlanNode::Generate { input, .. }
            // Spark prunes columns below a sample; its rows stay.
            | PlanNode::Sample { input, .. }
            | PlanNode::ReplicateRows { input, .. } => {
                let mut need = req.clone();
                p.for_each_expr(&mut |e| references_into(e, &mut need));
                child(input, Some(need));
            }
            PlanNode::StreamDeduplicate {
                input,
                within_watermark,
                ..
            } => {
                child(input, Some(dedup_need(p, input, *within_watermark, req)));
            }
            PlanNode::Join { left, right, .. } => {
                let need = join_need(p, req);
                child(left, Some(need.clone()));
                child(right, Some(need));
            }
            // An as-of join reads its condition and match columns whatever is read above.
            PlanNode::AsOfJoin { left, right, .. } => {
                let mut need = req.clone();
                p.for_each_expr(&mut |e| references_into(e, &mut need));
                child(left, Some(need.clone()));
                child(right, Some(need));
            }
            PlanNode::WithCte { input, ctes } => {
                ctes.iter().for_each(|c| child(&c.plan, None));
                child(input, Some(req.clone()));
            }
            PlanNode::Shift { input, offset } => {
                let need = req.iter().filter_map(|id| id.0.checked_sub(*offset));
                child(input, Some(need.map(krishiv_plan::AttrId).collect()));
            }
            // Inputs match by position: each is read whole.
            PlanNode::Union { inputs, .. } => inputs.iter().for_each(|i| child(i, None)),
            // The terms of a recursive CTE feed back by position.
            PlanNode::UnionLoop {
                anchor, recursive, ..
            } => {
                child(anchor, None);
                child(recursive, None);
            }
            PlanNode::Window { input, .. } => child(input, Some(window_need(p, req))),
            // A Python UDF relation sees every column of its inputs
            // (`group_ops.py` L305 at v4.2.0; design P3-T085 §3.1).
            PlanNode::MapPartitions { input, .. }
            | PlanNode::GroupMap { input, .. }
            // The analyzer replaces these nodes before pruning runs; should
            // one remain, it reads its input whole (a demand of nothing
            // would prune the columns it reads).
            | PlanNode::Distinct { input }
            | PlanNode::WithColumns { input, .. }
            | PlanNode::Hint { input, .. }
            | PlanNode::PipeOperator { input }
            | PlanNode::Pivot { input, .. }
            | PlanNode::Unpivot { input, .. } => child(input, None),
            PlanNode::CoGroupMap { left, right, .. } | PlanNode::SetOp { left, right, .. } => {
                child(left, None);
                child(right, None);
            }
            PlanNode::PythonTableFunction {
                table_arg: Some(t), ..
            } => child(&t.input, None),
            // A lateral call carries what is read above and reads its arguments' columns.
            PlanNode::PythonTableFunction {
                lateral: Some(l), ..
            } => {
                let mut need = req.clone();
                p.for_each_expr(&mut |e| references_into(e, &mut need));
                child(l, Some(need));
            }
            _ => {}
        }
        subqueries(p, &mut |kind, s| {
            // `EXISTS` reads no column of its plan.
            let demand = matches!(kind, SubqueryKind::Exists).then(Attrs::default);
            out.push((self.id(s), demand));
        });
        out
    }

    /// What is read of each node: parents first (Kahn's order), so a shared
    /// node sees the union of its consumers' demands.
    fn requirements(&self) -> Vec<Attrs> {
        let n = self.nodes.len();
        let empty = Attrs::default();
        let mut indegree = vec![0_usize; n];
        for i in 0..n {
            for (c, _) in self.demands(i, &empty) {
                indegree[c] += 1;
            }
        }
        let mut req = vec![Attrs::default(); n];
        if let Some(root) = self.nodes.first() {
            req[0] = output_ids(root);
        }
        let mut queue = VecDeque::from([0]);
        while let Some(i) = queue.pop_front() {
            let mine = std::mem::take(&mut req[i]);
            for (c, demand) in self.demands(i, &mine) {
                let own = output_ids(&self.nodes[c]);
                match demand {
                    Some(d) => req[c].extend(d.into_iter().filter(|id| own.contains(id))),
                    None => req[c].extend(own),
                }
                indegree[c] -= 1;
                if indegree[c] == 0 {
                    queue.push_back(c);
                }
            }
            req[i] = mine;
        }
        req
    }
}

struct Rewrite<'a> {
    graph: &'a Graph,
    req: &'a [Attrs],
    done: HashMap<usize, Arc<LogicalPlan>>,
    /// Which table scans can be read with no column.
    stats: Option<&'a dyn Statistics>,
}

impl Rewrite<'_> {
    fn node(&mut self, i: usize) -> Arc<LogicalPlan> {
        if let Some(out) = self.done.get(&i) {
            return Arc::clone(out);
        }
        let original = Arc::clone(&self.graph.nodes[i]);
        let req = &self.req[i];
        let rebuilt = Arc::clone(&original)
            .map_children(|c| Ok::<_, std::convert::Infallible>(self.node(self.graph.id(&c))))
            .and_then(|p| p.map_expressions(|e| Ok(self.subqueries(e))));
        let rebuilt = match rebuilt {
            Ok(p) => p,
            Err(never) => match never {},
        };
        let out = match &rebuilt.node {
            PlanNode::Scan(scan) if scan.output.iter().any(|c| !req.contains(&c.id)) => {
                let mut output: Vec<BoundColumn> = scan
                    .output
                    .iter()
                    .filter(|c| req.contains(&c.id))
                    .cloned()
                    .collect();
                // A scan read for its rows alone (`COUNT(*)`, `count()`) keeps
                // no column when its reader can count rows without decoding a
                // value (Spark's empty `requiredSchema`). Other sources keep
                // their first column.
                if output.is_empty() && !reads_rows_without_columns(scan, self.stats) {
                    output.extend(scan.output.first().cloned());
                }
                // A variant request of a column the scan no longer reads
                // leaves with it (as the exec planner's `narrow_scan`).
                let variant_requests = scan
                    .variant_requests
                    .iter()
                    .filter(|r| output.iter().any(|c| r.column.root() == c.name))
                    .cloned()
                    .collect();
                replace(
                    &rebuilt,
                    PlanNode::Scan(Scan {
                        output,
                        variant_requests,
                        ..scan.clone()
                    }),
                )
            }
            // A stream's scan keeps its columns, so a projection is what keeps the ones nobody reads out of
            // the state.
            PlanNode::StreamDeduplicate {
                input,
                keys,
                within_watermark,
            } => {
                let need = dedup_need(&rebuilt, input, *within_watermark, req);
                let narrowed = narrow(input, &need);
                if Arc::ptr_eq(&narrowed, input) {
                    rebuilt
                } else {
                    let node = PlanNode::StreamDeduplicate {
                        input: narrowed,
                        keys: keys.clone(),
                        within_watermark: *within_watermark,
                    };
                    replace(&rebuilt, node)
                }
            }
            // Read for its rows alone: whichever column the input keeps
            // first stands in, as when join ordering drops the projection and
            // a join narrows the input again (otherwise the next run, after
            // CSE left the old column unread below, picks another one).
            // The rebuilt projection keeps the old one's origin.
            PlanNode::Project { input, exprs } if placeholder(input, exprs, req) => {
                narrow_as(input, &Attrs::default(), rebuilt.origin)
            }
            PlanNode::Project { input, exprs } => {
                let kept = kept_exprs(exprs, req);
                if kept.len() == exprs.len() {
                    rebuilt
                } else {
                    let input = Arc::clone(input);
                    replace(&rebuilt, PlanNode::Project { input, exprs: kept })
                }
            }
            PlanNode::Expand {
                input,
                projections,
                output,
            } => {
                let kept = expand_keep(output, req);
                if kept.len() == output.len() {
                    rebuilt
                } else {
                    let pick = |row: &Vec<Arc<Expr>>| -> Vec<Arc<Expr>> {
                        kept.iter().filter_map(|&j| row.get(j).cloned()).collect()
                    };
                    let node = PlanNode::Expand {
                        input: Arc::clone(input),
                        projections: projections.iter().map(pick).collect(),
                        output: kept
                            .iter()
                            .filter_map(|&j| output.get(j).cloned())
                            .collect(),
                    };
                    replace(&rebuilt, node)
                }
            }
            PlanNode::Aggregate {
                input,
                grouping,
                aggregates,
                unsorted_map_keys_from,
            } => {
                // As for projections below: when a common-subexpression
                // projection sits below, CSE may have orphaned an output
                // (a grouping key no output above reads anymore); dropping
                // it now would return a different plan on the next run.
                let kept = if contains_cse(input) {
                    aggregates.clone()
                } else {
                    keep(aggregates, req)
                };
                let mut need = refs(&kept);
                grouping_refs(&rebuilt, &mut need);
                if self.graph.watermarked {
                    event_time_need(&rebuilt, input, &mut need);
                }
                let aggregates = kept;
                let node = PlanNode::Aggregate {
                    input: narrow(input, &need),
                    grouping: grouping.clone(),
                    aggregates,
                    unsorted_map_keys_from: *unsorted_map_keys_from,
                };
                replace(&rebuilt, node)
            }
            PlanNode::Join {
                left,
                right,
                kind,
                condition,
            } => {
                let need = join_need(&rebuilt, req);
                let node = PlanNode::Join {
                    left: narrow(left, &need),
                    right: narrow(right, &need),
                    kind: *kind,
                    condition: condition.clone(),
                };
                replace(&rebuilt, node)
            }
            PlanNode::AsOfJoin {
                left,
                right,
                kind,
                condition,
                as_of,
            } => {
                let mut need = req.clone();
                rebuilt.for_each_expr(&mut |e| references_into(e, &mut need));
                let node = PlanNode::AsOfJoin {
                    left: narrow(left, &need),
                    right: narrow(right, &need),
                    kind: *kind,
                    condition: condition.clone(),
                    as_of: Arc::clone(as_of),
                };
                replace(&rebuilt, node)
            }
            PlanNode::Window {
                input,
                exprs,
                partition_by,
                order_by,
            } => {
                let kept: Vec<Arc<Expr>> = exprs
                    .iter()
                    .filter(|e| output_of(e).is_none_or(|c| req.contains(&c.id)))
                    .cloned()
                    .collect();
                if kept.is_empty() {
                    // No window column is read: the input alone (Spark's
                    // `ColumnPruning` removes such a window).
                    Arc::clone(input)
                } else {
                    let need = window_need(&rebuilt, req);
                    let node = PlanNode::Window {
                        input: narrow(input, &need),
                        exprs: kept,
                        partition_by: partition_by.clone(),
                        order_by: order_by.clone(),
                    };
                    replace(&rebuilt, node)
                }
            }
            _ => rebuilt,
        };
        self.done.insert(i, Arc::clone(&out));
        out
    }

    fn subqueries(&mut self, e: Arc<Expr>) -> Arc<Expr> {
        if !crate::expr::has_subquery(&e) {
            return e;
        }
        let out = e.transform_up(&mut |x| {
            Ok::<_, std::convert::Infallible>(match &x.node {
                ExprNode::Subquery { kind, plan: old } => {
                    let plan = self.node(self.graph.id(old));
                    // Unchanged, the expression stays the same (so does
                    // everything above it): a prune that removes nothing
                    // returns the plan itself.
                    if Arc::ptr_eq(&plan, old) {
                        return Ok(x);
                    }
                    Arc::new(Expr {
                        node: ExprNode::Subquery {
                            kind: kind.clone(),
                            plan,
                        },
                        origin: x.origin,
                    })
                }
                _ => x,
            })
        });
        match out {
            Ok(v) => v,
            Err(never) => match never {},
        }
    }
}

/// `node` with a new node kind, its origin kept.
fn replace(like: &LogicalPlan, node: PlanNode) -> Arc<LogicalPlan> {
    Arc::new(LogicalPlan::new(node).with_origin(like.origin))
}

/// `input`, under a projection onto `need` when it outputs more.
/// Common-subexpression columns do not count toward the width: they were
/// added after column pruning ran, and narrowing for them alone would come
/// apart again on the next run.
fn narrow(input: &Arc<LogicalPlan>, need: &Attrs) -> Arc<LogicalPlan> {
    narrow_as(input, need, Origin::UNKNOWN)
}

/// [`narrow`], a projection it adds taking `origin`.
fn narrow_as(input: &Arc<LogicalPlan>, need: &Attrs, origin: Origin) -> Arc<LogicalPlan> {
    let Some(out) = input.resolved_output() else {
        return Arc::clone(input);
    };
    if out
        .iter()
        .filter(|c| !crate::cse::is_cse_column(c))
        .all(|c| need.contains(&c.id))
    {
        return Arc::clone(input);
    }
    let mut exprs: Vec<Arc<Expr>> = out
        .iter()
        .filter(|c| need.contains(&c.id))
        .map(column)
        .collect();
    if exprs.is_empty() {
        exprs.extend(out.first().map(column));
    }
    // Nothing read of a one-column input: the projection would keep it whole,
    // and tidying would collapse it again (a cycle that never settles).
    if exprs.len() == out.len() {
        return Arc::clone(input);
    }
    Arc::new(
        LogicalPlan::new(PlanNode::Project {
            input: Arc::clone(input),
            exprs,
        })
        .with_origin(origin),
    )
}

/// Whether `p` holds a common-subexpression projection (an alias named
/// `cse_*`, see `crate::cse`) on its main plan, subquery plans excluded.
fn contains_cse(p: &LogicalPlan) -> bool {
    let mut seen_plans: AddrSet<LogicalPlan> = Default::default();
    let mut plans = vec![p];
    while let Some(q) = plans.pop() {
        if !seen_plans.insert(std::ptr::from_ref(q)) {
            continue;
        }
        let mut stack: Vec<&Expr> = Vec::new();
        q.for_each_expr(&mut |e| stack.push(e));
        let mut seen: AddrSet<Expr> = Default::default();
        while let Some(e) = stack.pop() {
            if !seen.insert(std::ptr::from_ref(e)) {
                continue;
            }
            if let ExprNode::Resolved(ResolvedExpr::Alias { output, .. }) = &e.node
                && crate::cse::is_cse_column(output)
            {
                return true;
            }
            e.for_each_child(&mut |c| stack.push(c));
        }
        q.for_each_child(&mut |c| plans.push(c));
    }
    false
}

/// Whether a common-subexpression column is required: the projection
/// computing it keeps every output, so re-optimising returns the same plan
/// (pruning would otherwise narrow it below an operator whose output must
/// stay whole, and the next run would see a different plan).
fn has_required_cse(exprs: &[Arc<Expr>], req: &Attrs) -> bool {
    exprs.iter().any(|e| match &e.node {
        ExprNode::Resolved(ResolvedExpr::Alias { output, .. }) => {
            crate::cse::is_cse_column(output) && req.contains(&output.id)
        }
        _ => false,
    })
}

/// The entries a projection keeps, which are what it reads of its input: all of them when a
/// common-subexpression column of it is required, else those read above.
fn kept_exprs(exprs: &[Arc<Expr>], req: &Attrs) -> Vec<Arc<Expr>> {
    if has_required_cse(exprs, req) {
        exprs.to_vec()
    } else {
        keep(exprs, req)
    }
}

/// Whether a projection is read for its row count alone: nothing above reads
/// its output and every entry is a bare column, so dropping it changes no
/// value and raises nothing. Directly over a scan, a rename of a bare column
/// counts too (a view's projection: `SELECT * FROM parquet.`...``, so
/// `count(*)` through it reads only Parquet footers). Not above any other
/// input: join ordering does not look through a rename, so dropping one over a
/// join would let the next run merge that join into the tree above it (the
/// plan would not be a fixed point); a scan is a leaf either way.
fn placeholder(input: &LogicalPlan, exprs: &[Arc<Expr>], req: &Attrs) -> bool {
    let over_scan = matches!(input.node, PlanNode::Scan(_));
    req.is_empty()
        && !exprs.is_empty()
        && exprs.iter().all(|e| match &e.node {
            ExprNode::Resolved(ResolvedExpr::Column(_)) => true,
            ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) => {
                over_scan && matches!(expr.node, ExprNode::Resolved(ResolvedExpr::Column(_)))
            }
            _ => false,
        })
}

/// The output entries of a projection or aggregate that are read, keeping
/// at least one so the row count survives.
fn keep(exprs: &[Arc<Expr>], req: &Attrs) -> Vec<Arc<Expr>> {
    let mut kept: Vec<Arc<Expr>> = exprs
        .iter()
        .filter(|e| output_of(e).is_none_or(|c| req.contains(&c.id)))
        .cloned()
        .collect();
    if kept.is_empty() {
        kept.extend(exprs.first().cloned());
    }
    kept
}

/// `p` with every aggregate on its top chain keeping only the outputs read above it, as
/// [`prune`] would keep them (a common-subexpression input aside): the walk goes from `p`
/// through filters, projections and aggregates, each aggregate and projection narrowed to what
/// the node above reads, and stops at any other node, which stays the same `Arc` (a scan read elsewhere stays
/// shared). A node whose input did not change is returned as it is. An event time that [`event_time_need`] would keep
/// is not: the plan stays right without it, and a state TTL on the event clock is refused at the start.
pub(crate) fn narrow_aggregate_outputs(p: &Arc<LogicalPlan>, req: &Attrs) -> Arc<LogicalPlan> {
    match &p.node {
        PlanNode::Aggregate {
            input,
            grouping,
            aggregates,
            unsorted_map_keys_from,
        } => {
            if contains_cse(input) {
                return Arc::clone(p);
            }
            let kept = keep(aggregates, req);
            let mut need = refs(&kept);
            grouping_refs(p, &mut need);
            let narrowed = narrow_aggregate_outputs(input, &need);
            if kept.len() == aggregates.len() && Arc::ptr_eq(&narrowed, input) {
                return Arc::clone(p);
            }
            replace(
                p,
                PlanNode::Aggregate {
                    input: narrowed,
                    grouping: grouping.clone(),
                    aggregates: kept,
                    unsorted_map_keys_from: *unsorted_map_keys_from,
                },
            )
        }
        PlanNode::Filter { input, predicate } => {
            let mut need = req.clone();
            references_into(predicate, &mut need);
            let narrowed = narrow_aggregate_outputs(input, &need);
            if Arc::ptr_eq(&narrowed, input) {
                return Arc::clone(p);
            }
            replace(
                p,
                PlanNode::Filter {
                    input: narrowed,
                    predicate: Arc::clone(predicate),
                },
            )
        }
        PlanNode::Project { input, exprs } => {
            let kept = keep(exprs, req);
            let narrowed = narrow_aggregate_outputs(input, &refs(&kept));
            if kept.len() == exprs.len() && Arc::ptr_eq(&narrowed, input) {
                return Arc::clone(p);
            }
            replace(
                p,
                PlanNode::Project {
                    input: narrowed,
                    exprs: kept,
                },
            )
        }
        _ => Arc::clone(p),
    }
}

/// The output columns of an expansion that are read (by position), keeping
/// at least one so the row count survives.
fn expand_keep(output: &[BoundColumn], req: &Attrs) -> Vec<usize> {
    let mut kept: Vec<usize> = (0..output.len())
        .filter(|&j| req.contains(&output[j].id))
        .collect();
    if kept.is_empty() && !output.is_empty() {
        kept.push(0);
    }
    kept
}

fn refs(exprs: &[Arc<Expr>]) -> Attrs {
    let mut out = Attrs::default();
    exprs.iter().for_each(|e| references_into(e, &mut out));
    out
}

/// Adds what an aggregate's grouping reads (for a grouping kind unknown
/// here, everything the aggregate reads).
fn grouping_refs(p: &LogicalPlan, out: &mut Attrs) {
    let PlanNode::Aggregate { grouping, .. } = &p.node else {
        return;
    };
    match grouping {
        Grouping::GroupBy(v) | Grouping::Rollup(v) | Grouping::Cube(v) => {
            v.iter().for_each(|e| references_into(e, out));
        }
        Grouping::GroupingSets { exprs, sets } => exprs
            .iter()
            .chain(sets.iter().flatten())
            .for_each(|e| references_into(e, out)),
        _ => p.for_each_expr(&mut |e| references_into(e, out)),
    }
}

/// What a deduplication over a stream reads of `input`: what is read of it and its keys. The form within the
/// watermark remembers a key to a time read from the event time, so it reads that too; Spark's plain form drops an
/// event time nothing above reads, and with it the late-row filter.
fn dedup_need(
    p: &LogicalPlan,
    input: &Arc<LogicalPlan>,
    within_watermark: bool,
    req: &Attrs,
) -> Attrs {
    let mut need = req.clone();
    p.for_each_expr(&mut |e| references_into(e, &mut need));
    if within_watermark {
        watermarked_columns(&EventTimes::of(input), input, &mut need);
    }
    need
}

/// Adds the event time the aggregate `p` over `input` may measure a state TTL on (`krishiv.stream.stateTtl`), which
/// nothing else in the plan reads. Groups with an event time in their key have it already, and the one group of an
/// aggregate without keys does not expire.
fn event_time_need(p: &LogicalPlan, input: &Arc<LogicalPlan>, need: &mut Attrs) {
    let PlanNode::Aggregate {
        grouping: Grouping::GroupBy(keys),
        ..
    } = &p.node
    else {
        return;
    };
    if keys.is_empty() {
        return;
    }
    let times = EventTimes::of(input);
    if !keys.iter().any(|key| times.marks_expr(input, key)) {
        watermarked_columns(&times, input, need);
    }
}

/// Adds the columns of `input` that carry a watermark.
fn watermarked_columns(times: &EventTimes, input: &Arc<LogicalPlan>, need: &mut Attrs) {
    for c in input.resolved_output().into_iter().flatten() {
        if times.delay_ms(input, c.id).is_some() {
            need.insert(c.id);
        }
    }
}

/// What a join reads of its inputs: what is read of it, and its condition.
fn join_need(p: &LogicalPlan, req: &Attrs) -> Attrs {
    let mut need = req.clone();
    if let PlanNode::Join {
        condition: JoinCondition::On(c),
        ..
    } = &p.node
    {
        references_into(c, &mut need);
    }
    need
}

/// What a window reads of its input: what is read of it (its input's
/// columns among them), the window expressions that are read, and its
/// partitioning and ordering.
fn window_need(p: &LogicalPlan, req: &Attrs) -> Attrs {
    let mut need = req.clone();
    if let PlanNode::Window {
        exprs,
        partition_by,
        order_by,
        ..
    } = &p.node
    {
        let read: Vec<&Arc<Expr>> = exprs
            .iter()
            .filter(|e| output_of(e).is_none_or(|c| req.contains(&c.id)))
            .collect();
        // A window nobody reads is dropped: its keys are not needed.
        if !read.is_empty() {
            read.iter().for_each(|e| references_into(e, &mut need));
            partition_by
                .iter()
                .for_each(|e| references_into(e, &mut need));
            order_by
                .iter()
                .for_each(|o| references_into(&o.expr, &mut need));
        }
    }
    need
}

pub(crate) fn output_ids(p: &LogicalPlan) -> Attrs {
    p.resolved_output()
        .unwrap_or_default()
        .into_iter()
        .map(|c| c.id)
        .collect()
}

/// Calls `f` on each subquery plan in `p`'s own expressions (not inside
/// those plans).
pub(crate) fn subqueries<'a>(
    p: &'a LogicalPlan,
    f: &mut impl FnMut(&'a SubqueryKind, &'a Arc<LogicalPlan>),
) {
    let mut stack: Vec<&'a Arc<Expr>> = Vec::new();
    p.for_each_expr(&mut |e| stack.push(e));
    let mut seen = crate::expr::AddrSet::default();
    while let Some(e) = stack.pop() {
        if !seen.insert(Arc::as_ptr(e)) {
            continue;
        }
        if let ExprNode::Subquery { kind, plan } = &e.node {
            f(kind, plan);
        }
        e.for_each_child(&mut |c| stack.push(c));
    }
}

/// The file formats whose readers count rows with no column. A read names its
/// format by Spark's short name (the format registry resolves no other), so a
/// fully qualified class name never reaches a `Files` scan.
const COUNTED_WITHOUT_COLUMNS: &[&str] = &["parquet", "csv", "json"];

/// Whether `scan` can be read with no column at all: a read by path of
/// Parquet (each batch's row count from its row groups), CSV (lines counted
/// without tokenizing, as Spark's `UnivocityParser` with column pruning) or
/// JSON (records parsed, no value converted: as Spark's `JacksonParser` with
/// an empty schema, a `DROPMALFORMED` read drops only the records that are not
/// JSON objects), or any other read (a table format by path, a temporary view over files, a catalog
/// table) whose provider says so through `stats` ([`Statistics::reads_rows_without_columns`]).
/// Any other source, or one whose rows on disk are not its rows (deletion
/// files), keeps one.
fn reads_rows_without_columns(scan: &Scan, stats: Option<&dyn Statistics>) -> bool {
    match &scan.source {
        ReadSource::Files { format, .. }
            if COUNTED_WITHOUT_COLUMNS
                .iter()
                .any(|f| format.eq_ignore_ascii_case(f)) =>
        {
            true
        }
        _ => stats.is_some_and(|s| s.reads_rows_without_columns(scan)),
    }
}

#[cfg(test)]
mod tests;
