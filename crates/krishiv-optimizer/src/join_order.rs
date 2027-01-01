// SPDX-License-Identifier: Apache-2.0
//! Join ordering (ADR 0012): each maximal tree of inner joins is
//! re-planned as a whole.
//!
//! Its inputs and the conjuncts of its conditions form a query (hyper)graph.
//! With up to [`DP_LIMIT`] inputs (the default limit), dynamic programming
//! over connected subsets finds the order with the fewest intermediate rows
//! (`C_out`; [`dp::dpsub`], which P2-T113 kept over DPhyp); above it, a
//! greedy pass repeatedly joins the connected pair with the smallest result. Session
//! configuration `krishiv.optimizer.joinEnumerator` can choose `greedy` for
//! every tree, and `krishiv.optimizer.joinDpLimit` moves the limit. Both
//! plan the same tree with the same costs, so they differ only in which
//! orders they consider; each planned tree is described in `EXPLAIN
//! VERBOSE` ([`TreeStats`]). Only connected subsets are joined, so no cross product
//! is planned unless the query itself has one (then its connected parts
//! are joined last, smallest first). Each conjunct sits at the lowest join
//! that has its inputs; the larger input of each join is on the left, the
//! smaller (the build side of a hash join) on the right. Where the
//! consumer reads columns by position, a projection on top restores the
//! original columns.
//!
//! Column equalities (`a = b`) between inputs form equivalence classes:
//! inputs with columns of one class are joined on it even where the query
//! relates them only through a third input (TPC-H q02's partsupp and its
//! decorrelated minimum share a partkey only through part), and a join
//! takes one equality per class it connects, never one that the joins
//! below already imply. Estimates count each class's equalities the same
//! way, so a cycle of them is not counted twice.

use crate::expr::AttrMap;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use krishiv_plan::{
    AttrId, BoundColumn, Builtin, Expr, ExprNode, JoinCondition, JoinKind, LogicalPlan, PlanNode,
    ResolvedExpr,
};
use krishiv_types::DataType;

use crate::estimate::{Estimator, Memo};
use crate::expr::{
    Attrs, Classes, and_all, call, column, common_equalities, conjuncts, equality, has_subquery,
    implied, is_deterministic, references, substitute,
};
use crate::narrow::{conjunct_selectivities, equi_columns, selectivity};
use crate::stats::{RelStats, Statistics, cse_definitions, reads_cse, resolve_cse};

mod dp;
mod prune_first;
mod reads;

/// An original relation (kept alive) and its rewrite.
type Rewritten = (Arc<LogicalPlan>, Arc<LogicalPlan>);

/// The default of the most join inputs planned exactly (`krishiv.optimizer.joinDpLimit`); larger trees
/// are planned greedily.
pub const DP_LIMIT: usize = 10;

/// The highest `krishiv.optimizer.joinDpLimit` honoured: `dpsub` considers
/// about 3^n splits.
pub(crate) const MAX_DP_LIMIT: usize = 14;

/// What a row costs beyond its columns' widths when trees are costed by
/// bytes: a hash join build keeps about 40-50 B per row besides its data
/// (hash, key row, offsets, chain, index; study `08-x3-build-bytes-step1.md`:
/// steady plus index 67 B/row for q10's 16 B orders build, 114 for q09's
/// 74 B lineitem build at SF10), so many narrow rows are not cheap.
const ROW_BYTES: f64 = 48.0;

/// Costed by bytes, the input with fewer rows stays a join's build unless
/// it holds more than this many times the other's bytes: the factor the
/// physical planner's build-side choice uses for estimates from statistics
/// (`krishiv-exec` `orient.rs` `STATS_FACTOR`), so an estimate's error does
/// not flip a build for a small difference in width.
const BUILD_BYTES_FACTOR: f64 = 2.0;

/// How each inner-join tree is enumerated (`krishiv.optimizer.joinEnumerator`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Enumerator {
    /// Every split of every subset, up to the limit; greedy above it.
    DpSub,
    /// Always greedy.
    Greedy,
}

impl Enumerator {
    /// The configuration value naming it.
    fn name(self) -> &'static str {
        match self {
            Self::DpSub => "dpsub",
            Self::Greedy => "greedy",
        }
    }

    /// The enumerator a configuration value names; `dpsub` for anything else.
    pub(crate) fn parse(name: &str) -> Self {
        match name {
            "greedy" => Self::Greedy,
            _ => Self::DpSub,
        }
    }
}

/// What a join tree's plan minimises (`krishiv.optimizer.joinCost`, E5b).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinCost {
    /// The rows of the intermediate results (`C_out`); fewer rows build.
    Rows,
    /// Each join's result rows times [`ROW_BYTES`] plus its build input's
    /// bytes (rows times the width of the columns still read, [`reads`]);
    /// the input with fewer rows builds unless it holds more than
    /// [`BUILD_BYTES_FACTOR`] times the other's bytes.
    Bytes,
    /// The bytes an incremental refresh keeps: both inputs of every join are arranged
    /// ([`crate::ivm::order_joins`]). Not a value of `krishiv.optimizer.joinCost`. A tree with an
    /// input whose size is a guess keeps its order.
    State,
}

impl JoinCost {
    /// The configuration value naming it.
    fn name(self) -> &'static str {
        match self {
            Self::Rows => "rows",
            Self::Bytes => "bytes",
            Self::State => "state",
        }
    }

    /// The cost a configuration value names; `rows` for anything else.
    pub(crate) fn parse(name: &str) -> Self {
        match name {
            "bytes" => Self::Bytes,
            _ => Self::Rows,
        }
    }
}

/// The join-ordering choices a session can make.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Settings {
    pub(crate) enumerator: Enumerator,
    pub(crate) cost: JoinCost,
    /// The most inputs `dpsub` plans exactly (at most [`MAX_DP_LIMIT`]).
    pub(crate) dp_limit: usize,
    /// Whether to describe each planned tree ([`TreeStats`]).
    pub(crate) trace: bool,
    /// Whether a stack of semi/anti joins over one input runs its most selective join first
    /// ([`crate::semi_order`]).
    pub(crate) semi_anti_order: bool,
    /// Whether restriction also reduces the preserved side of an outer join
    /// ([`crate::restrict`], `krishiv.optimizer.preservedSideSemiJoin`).
    pub(crate) preserved_side: bool,
    /// Whether the block across a clustered composite-key edge of the largest input may be
    /// planned first ([`prune_first`], `krishiv.optimizer.joinPruneFirst`).
    pub(crate) prune_first: bool,
    /// Whether a semi or anti join moves through inner joins to the input it reads
    /// ([`crate::semi_through_join`], `krishiv.optimizer.semiJoinThroughJoin`).
    pub(crate) semi_through_join: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            enumerator: Enumerator::DpSub,
            cost: JoinCost::Rows,
            dp_limit: DP_LIMIT,
            trace: false,
            semi_anti_order: true,
            preserved_side: true,
            prune_first: true,
            semi_through_join: true,
        }
    }
}

/// What planning one inner-join tree did (`EXPLAIN VERBOSE`, one note per
/// tree): its size, the enumerator, why it fell back to greedy, the pairs
/// of halves it costed, the estimated `C_out` of the plan, and the plan's
/// shape as a fingerprint (inputs numbered in their canonical order; the
/// left of each pair is the probe side).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TreeStats {
    inputs: usize,
    /// Pairs of inputs some join condition over exactly those two joins.
    edges: usize,
    /// Join conditions over three or more inputs.
    hyperedges: usize,
    enumerator: Enumerator,
    /// Why the tree was planned greedily, if it was: `inputs` (too many for
    /// the enumerator), `hyperedge`
    /// (some part is held together only by a condition over three or more
    /// inputs) or `forced` (the `greedy` enumerator).
    fallback: Option<&'static str>,
    /// Pairs of planned, connected halves costed (csg-cmp pairs).
    pairs: u64,
    /// Candidate pairs of halves looked at to find them.
    considered: u64,
    /// What `cost` counts.
    measure: JoinCost,
    cost: f64,
    shape: String,
    /// What the prune-first choice did, when its gate held ([`prune_first::Choice`]).
    prune_first: Option<prune_first::Choice>,
}

impl std::fmt::Display for TreeStats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "tree inputs={} edges={} hyperedges={} enumerator={} fallback={} pairs={} considered={} measure={} cost={:.6e} ",
            self.inputs,
            self.edges,
            self.hyperedges,
            self.enumerator.name(),
            self.fallback.unwrap_or("none"),
            self.pairs,
            self.considered,
            self.measure.name(),
            self.cost,
        )?;
        // The shape stays last: it is the rest of the line.
        if let Some(c) = &self.prune_first {
            write!(f, "prune_first={c} ")?;
        }
        write!(f, "shape={}", self.shape)
    }
}

/// `root` with every inner-join tree reordered, and a note per tree planned
/// (when `settings.trace`). Estimates start from `memo` and are left in it.
pub(crate) fn reorder(
    root: &Arc<LogicalPlan>,
    stats: &dyn Statistics,
    propagate: bool,
    settings: Settings,
    memo: &mut Memo,
) -> (Arc<LogicalPlan>, Vec<String>) {
    let mut r = Reorder {
        stats,
        est: Estimator::resume(stats, propagate, std::mem::take(memo)),
        propagate,
        done: Default::default(),
        settings,
        notes: Vec::new(),
        reads: Some(reads::Reads::of_query(root)),
    };
    // Every `WITH` definition is known before a tree reads it: a `CteRef`
    // inside a tree is estimated from its definition, as a `Shift` instance
    // of the same body is (`ShareCte` turns the one into the other, and a
    // second optimization must order the tree the same way).
    r.est.plan(root);
    let out = r.positional(root);
    *memo = r.est.into_memo();
    (out, r.notes)
}

struct Reorder<'a> {
    /// What the estimator reads; also asked how clustered a scan's columns are.
    stats: &'a dyn Statistics,
    est: Estimator<'a>,
    /// Whether estimates narrow ranges within a conjunct
    /// ([`crate::Options::stats_propagation`]).
    propagate: bool,
    /// The original is kept alive so its address stays unique.
    done: crate::expr::AddrMap<LogicalPlan, Rewritten>,
    settings: Settings,
    /// A [`TreeStats`] per tree planned, when tracing.
    notes: Vec<String>,
    /// The query's column reads: bytes cost a tree, or break a tie in rows.
    reads: Option<reads::Reads>,
}

fn inner(p: &LogicalPlan) -> bool {
    matches!(
        p.node,
        PlanNode::Join {
            kind: JoinKind::Inner | JoinKind::Cross,
            ..
        }
    )
}

/// The input of a projection that only selects columns: column pruning
/// put it there, and the join tree looks through it.
fn selection(p: &LogicalPlan) -> Option<&Arc<LogicalPlan>> {
    match &p.node {
        PlanNode::Project { input, exprs }
            if exprs
                .iter()
                .all(|e| matches!(e.node, ExprNode::Resolved(ResolvedExpr::Column(_)))) =>
        {
            Some(input)
        }
        _ => None,
    }
}

/// The outputs of a projection `p` that rename an input column
/// (`a AS c`), by output attribute: the input column's attribute.
fn renamed_columns(p: &LogicalPlan) -> AttrMap<AttrId> {
    let PlanNode::Project { exprs, .. } = &p.node else {
        return AttrMap::default();
    };
    exprs
        .iter()
        .filter_map(|e| match &e.node {
            ExprNode::Resolved(ResolvedExpr::Alias { expr, output }) => match &expr.node {
                ExprNode::Resolved(ResolvedExpr::Column(c)) => Some((output.id, c.id)),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// The outputs of `p`'s projection that compute an expression rather than
/// pass a column through, by attribute. Empty when `p` is no projection, or
/// one the filter pushdown does not cross (a nondeterministic expression, a
/// common-subexpression output): a conjunct over it stays above, so it is
/// estimated as written.
fn computed_outputs(p: &LogicalPlan) -> AttrMap<Arc<Expr>> {
    let PlanNode::Project { exprs, .. } = &p.node else {
        return AttrMap::default();
    };
    let crossed = exprs.iter().all(|e| is_deterministic(e))
        && !exprs.iter().any(|e| match &e.node {
            ExprNode::Resolved(ResolvedExpr::Alias { output, .. }) => {
                crate::cse::is_cse_column(output)
            }
            _ => false,
        });
    if !crossed {
        return AttrMap::default();
    }
    exprs
        .iter()
        .filter_map(|e| match &e.node {
            ExprNode::Resolved(ResolvedExpr::Alias { expr, output })
                if !matches!(expr.node, ExprNode::Resolved(ResolvedExpr::Column(_))) =>
            {
                Some((output.id, Arc::clone(expr)))
            }
            _ => None,
        })
        .collect()
}

/// Whether the column selection `p` over `input` drops only columns common-
/// subexpression elimination extracted. CSE runs after join ordering, so only a
/// second optimization meets one: pruning left it when the columns it was made
/// to drop went after CSE, and it would not rebuild it (it never narrows for a
/// `cse_*` column alone). Looking through it would lose it and change the plan,
/// so the tree takes it as an input.
fn drops_only_cse(p: &LogicalPlan, input: &LogicalPlan) -> bool {
    let (Some(out), Some(below)) = (p.resolved_output(), input.resolved_output()) else {
        return false;
    };
    let kept = |c: &BoundColumn| out.iter().any(|o| o.id == c.id);
    below
        .iter()
        .all(|c| crate::cse::is_cse_column(c) || kept(c))
        && below.iter().any(|c| !kept(c))
}

/// Whether `p` tops an inner-join tree: the join itself, or a deterministic
/// filter over one (through column selections). A column selection on top
/// is left in place, so a join tree shared by several consumers is
/// re-planned once and stays shared.
fn tops_tree(p: &LogicalPlan) -> bool {
    let mut p = p;
    if let PlanNode::Filter { input, predicate } = &p.node {
        if !is_deterministic(predicate) {
            return false;
        }
        p = input;
        while let Some(input) = selection(p) {
            p = input;
        }
        return tops_tree(p);
    }
    inner(p)
}

impl Reorder<'_> {
    /// `p` reordered for a consumer that reads its columns by position
    /// (the query result, a subquery, a CTE definition, a renaming alias,
    /// the inputs of a union and the terms of a recursive CTE):
    /// a reordered tree may output more columns, in another order, so a
    /// projection restores the original ones.
    fn positional(&mut self, p: &Arc<LogicalPlan>) -> Arc<LogicalPlan> {
        let new = self.node(p);
        let ids = |q: &LogicalPlan| -> Vec<AttrId> {
            q.resolved_output()
                .unwrap_or_default()
                .iter()
                .map(|c| c.id)
                .collect()
        };
        if Arc::ptr_eq(&new, p) || ids(&new) == ids(p) {
            return new;
        }
        let Some(out) = p.resolved_output() else {
            return new;
        };
        Arc::new(
            LogicalPlan::new(PlanNode::Project {
                input: new,
                exprs: out.iter().map(column).collect(),
            })
            .with_origin(p.origin),
        )
    }

    /// `p` reordered for a consumer that reads columns by id; its output
    /// holds at least the original attributes. A relation shared by several
    /// consumers is re-planned once and stays shared.
    fn node(&mut self, p: &Arc<LogicalPlan>) -> Arc<LogicalPlan> {
        if let Some((_, out)) = self.done.get(&Arc::as_ptr(p)) {
            return Arc::clone(out);
        }
        let out = if tops_tree(p) {
            self.tree(p)
        } else {
            self.children(p)
        };
        self.done
            .insert(Arc::as_ptr(p), (Arc::clone(p), Arc::clone(&out)));
        out
    }

    /// `p` with its inputs and subquery plans reordered.
    fn children(&mut self, p: &Arc<LogicalPlan>) -> Arc<LogicalPlan> {
        // A security barrier is a leaf: its input is not reordered (an optimization that has not
        // opted in to run there, design `P3-E14-security-barrier.md` G3').
        if matches!(p.node, PlanNode::SecurityBarrier { .. }) {
            return Arc::clone(p);
        }
        // CTE definitions (named by their exact columns), the input of a
        // renaming alias and the inputs of a union or the terms of a
        // recursive CTE (their output is the first input's columns, and the
        // others are matched to them in order) are read by position; every
        // other input by id. The analyzer rewrites every `SetOp` before
        // optimization; it is listed in case a plan ever keeps one.
        let (by_position, ctes) = match &p.node {
            PlanNode::SubqueryAlias { columns, .. } => (!columns.is_empty(), 0),
            PlanNode::Union { .. } | PlanNode::SetOp { .. } | PlanNode::UnionLoop { .. } => {
                (true, 0)
            }
            PlanNode::WithCte { ctes, .. } => (false, ctes.len()),
            _ => (false, 0),
        };
        let mut i = 0;
        let out = Arc::clone(p)
            .map_children(|c| {
                i += 1;
                Ok::<_, std::convert::Infallible>(if by_position || i <= ctes {
                    self.positional(&c)
                } else {
                    self.node(&c)
                })
            })
            .and_then(|q| q.map_expressions(|e| Ok(self.subqueries(e))));
        match out {
            Ok(v) => v,
            Err(never) => match never {},
        }
    }

    fn subqueries(&mut self, e: Arc<Expr>) -> Arc<Expr> {
        if !has_subquery(&e) {
            return e;
        }
        let out = e.transform_up(&mut |x| {
            Ok::<_, std::convert::Infallible>(match &x.node {
                ExprNode::Subquery { kind, plan } => {
                    let new = self.positional(plan);
                    if Arc::ptr_eq(&new, plan) {
                        x
                    } else {
                        Arc::new(Expr {
                            node: ExprNode::Subquery {
                                kind: kind.clone(),
                                plan: new,
                            },
                            origin: x.origin,
                        })
                    }
                }
                _ => x,
            })
        });
        match out {
            Ok(v) => v,
            Err(never) => match never {},
        }
    }

    /// Re-plans the inner-join tree under `root`, with the filters and
    /// column selections in it. A join with a nondeterministic condition
    /// is an input of the tree, not part of it.
    fn tree(&mut self, root: &Arc<LogicalPlan>) -> Arc<LogicalPlan> {
        let mut leaves = Vec::new();
        let mut preds = Vec::new();
        let mut stack = vec![root];
        while let Some(n) = stack.pop() {
            match &n.node {
                PlanNode::Join {
                    left,
                    right,
                    kind: JoinKind::Inner | JoinKind::Cross,
                    condition,
                } if deterministic_condition(condition) => {
                    if let JoinCondition::On(c) = condition {
                        preds.extend(conjuncts(c));
                    }
                    stack.push(right);
                    stack.push(left);
                }
                PlanNode::Filter { input, predicate } if is_deterministic(predicate) => {
                    preds.extend(conjuncts(predicate));
                    stack.push(input);
                }
                _ if Arc::ptr_eq(n, root) => return self.children(root),
                _ => match selection(n) {
                    Some(input) if !drops_only_cse(n, input) => stack.push(input),
                    _ => leaves.push(self.node(n)),
                },
            }
        }
        if leaves.len() < 2 {
            return self.children(root);
        }
        let ests: Vec<Arc<RelStats>> = leaves.iter().map(|l| self.est.plan(l)).collect();
        if self.settings.cost == JoinCost::State && !ests.iter().all(|e| e.from_statistics) {
            return self.children(root);
        }
        // Costed by bytes, an input is as wide as the columns read above the
        // tree (or by a join of it).
        let above = self.reads.as_ref().map(|r| r.above(root));
        let by_state = self.settings.cost == JoinCost::State;
        let mut graph = Graph::new(
            &leaves,
            &ests,
            preds.clone(),
            self.propagate,
            above.as_ref(),
            by_state,
        );
        if graph.binary_parts() > graph.parts(true) {
            // Some inputs are joined only by a condition over three or more
            // of them, so two of them would meet in a cross product. Take
            // the column equalities every disjunct of such a condition holds
            // as conditions of their own (TPC-DS q13). Only then: elsewhere
            // they would add join keys the inputs do not need.
            let preds = preds.iter().flat_map(common_equalities).collect();
            graph = Graph::new(
                &leaves,
                &ests,
                preds,
                self.propagate,
                above.as_ref(),
                by_state,
            );
        }
        if graph.parts(false) < graph.parts(true) {
            // Inputs related only through a conjunct with a subquery: as
            // written they meet in a join on it; re-planned they would meet
            // in a cross product. Keep the tree as written.
            return self.children(root);
        }
        graph.trace = self.settings.trace;
        graph.by_bytes = self.settings.cost != JoinCost::Rows;
        graph.by_state = by_state;
        let clustered = self.settings.prune_first.then_some(self.stats);
        let (plan, stats) = graph.plan(self.settings, clustered);
        if self.settings.trace {
            self.notes.push(stats.to_string());
        }
        plan
    }
}

fn deterministic_condition(c: &JoinCondition) -> bool {
    match c {
        JoinCondition::On(e) => is_deterministic(e),
        _ => true,
    }
}

/// Gives each join column without a distinct count the fewest values any column it equals can hold.
///
/// An unknown count reads as the input's rows, as if the column were a key. Two foreign keys to one small table
/// (`c_nationkey = s_nationkey = n_nationkey` in TPC-H q5) then look like a key join, although every row of one
/// meets a 25th of the other. Only values that all the columns hold reach the result, so the smallest of their
/// tables, before its filters (`base_rows`), bounds them. A view's state is ordered by row counts alone, and that
/// intermediate result would be kept.
fn shared_domains(
    all: &mut RelStats,
    keys: &[[AttrId; 2]],
    base_rows: impl Fn(AttrId) -> Option<f64>,
) {
    let mut domains: AttrMap<f64> = AttrMap::default();
    for &id in keys.iter().flatten() {
        if let (Some(c), Some(base)) = (all.cols.get(&id), base_rows(id)) {
            domains.insert(id, if c.ndv_known() { c.ndv } else { base.max(1.0) });
        }
    }
    // Each round carries the smallest count one equality further.
    for _ in keys {
        let mut changed = false;
        for [a, b] in keys {
            let (Some(&x), Some(&y)) = (domains.get(a), domains.get(b)) else {
                continue;
            };
            if x.total_cmp(&y).is_ne() {
                domains.insert(*a, x.min(y));
                domains.insert(*b, x.min(y));
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    for (id, domain) in domains {
        if let Some(c) = all.cols.get_mut(&id)
            && !c.ndv_known()
        {
            c.ndv = c.ndv.min(domain);
        }
    }
}

/// Several column equalities between the same two inputs form one
/// composite key. The product of the columns' selectivities would assume
/// the columns independent, but a foreign key to a composite primary key
/// matches every row. Instead the selectivity is `1 / NDV` of the composite
/// key on the side with fewer keys (an NDV is the product of its distinct
/// columns' NDVs, at most the input's estimated rows): composite keys are
/// taken to be foreign keys into the side with fewer keys. This can
/// overestimate a many-to-many composite join; it never underestimates a
/// key join, the costlier mistake for ordering.
fn composite_keys(
    preds: &mut [Pred],
    all: &RelStats,
    owner: &AttrMap<usize>,
    at: &HashMap<usize, usize>,
    rows: &[f64],
) {
    let mut groups: BTreeMap<(usize, usize), Vec<usize>> = BTreeMap::new();
    for (i, p) in preds.iter().enumerate() {
        if let ([x, y], Some(_)) = (p.on.as_slice(), equi_columns(&p.expr, all)) {
            groups.entry((*x, *y)).or_default().push(i);
        }
    }
    for ((x, y), members) in groups {
        if members.len() < 2 {
            continue;
        }
        // Each side's distinct key columns (a column repeated in several
        // equalities counts once).
        let mut cols: [AttrMap<f64>; 2] = [AttrMap::default(), AttrMap::default()];
        for &i in &members {
            for (id, n) in equi_columns(&preds[i].expr, all).into_iter().flatten() {
                let leaf = owner.get(&id).and_then(|o| at.get(o)).copied();
                cols[usize::from(leaf != Some(x))].insert(id, n);
            }
        }
        let side = |k: usize, leaf: usize| cols[k].values().product::<f64>().min(rows[leaf]);
        let sel = 1.0 / side(0, x).min(side(1, y)).max(1.0);
        // The key's selectivity goes on one conjunct, the same however the
        // query wrote the key (so planning a plan again gives it again):
        // one outside a column class where there is one, else the class
        // equality of the smallest columns. `Graph::independent` takes a
        // carrier before the other equalities, so it is not the one left out.
        let carrier = members
            .iter()
            .copied()
            .find(|&i| preds[i].class.is_none())
            .or_else(|| {
                members
                    .iter()
                    .copied()
                    .min_by_key(|&i| preds[i].class.map(|[a, b]| (a.min(b), a.max(b))))
            });
        for &i in &members {
            let carries = Some(i) == carrier;
            preds[i].sel = if carries { sel } else { 1.0 };
            preds[i].carrier = Some(carries);
        }
    }
}

/// The selectivity `sel` of a conjunct over the inputs `on`, given the
/// filters it implies on each of them. Filter pushdown adds, below the
/// join, what a disjunction implies on each input alone (`(a1 and b1) or
/// (a2 and b2)` implies `a1 or a2` on `a`'s input; [`implied`]), so the
/// inputs' estimates already hold those factors: counting them again in
/// the conjunct would square them. TPC-DS q85 is the case in point: its
/// `ca_state`/`ws_net_profit` disjunction keeps about 60% of the pairs
/// that pass the implied filters, but the unconditional product estimated
/// a tiny fraction, so a nested-loop join of `web_sales` and
/// `customer_address` was planned first and produced 148M rows at SF1. Dividing
/// by the implied filters' selectivities gives the conditional
/// selectivity (at most 1); if pushdown did not add such a filter, the
/// estimate errs high, the cheaper mistake for ordering.
fn conditional<'e>(
    pred: &Arc<Expr>,
    sel: f64,
    on: &[usize],
    attrs: &[Attrs],
    est: impl Fn(usize) -> &'e RelStats,
    narrow: bool,
) -> f64 {
    let implied: f64 = on
        .iter()
        .filter_map(|&i| implied(pred, &attrs[i]).map(|f| selectivity(&f, est(i), narrow)))
        .product();
    // An implied filter estimated to keep nothing leaves its input at one
    // row (estimates are at least one), and the conjunct at most 1.
    (sel / implied.max(f64::MIN_POSITIVE)).min(1.0)
}

/// Row counts stay finite and at least one: estimates overflow on large
/// trees, and NaN would compare as anything.
fn rows(x: f64) -> f64 {
    if x.is_nan() {
        f64::MAX
    } else {
        x.clamp(1.0, f64::MAX)
    }
}

/// A set of inputs, as bits (exact planning only).
type Set = u64;

/// The pair of parts the greedy enumerator joins next, its rows and its
/// cost (`cost`, then `tie`).
type Pick = ((usize, usize), f64, (f64, f64));

/// The cheapest plan of a subset: the halves it joins (none for an input).
#[derive(Debug, Clone, Copy, PartialEq)]
struct Best {
    cost: f64,
    /// The bytes of the plan, when `cost` counts rows: of two plans with
    /// the same rows, the smaller in bytes wins.
    tie: f64,
    left: Set,
    right: Set,
}

/// A plan of some inputs with its estimated rows, its `C_out` (the rows of
/// every join in it, summed) and its shape (when tracing).
struct Built {
    plan: Arc<LogicalPlan>,
    rows: f64,
    /// The tree's inputs it joins.
    members: Vec<usize>,
    cost: f64,
    shape: String,
}

/// A column of a join input that is read after the input is joined (trees
/// costed by bytes): its width, whether something above the tree reads it,
/// and the conjuncts over the tree's inputs that read it.
struct ColumnUse {
    width: f64,
    above: bool,
    preds: Vec<usize>,
}

/// A conjunct of the tree: the inputs it reads, its selectivity, and
/// whether it can be a join condition (one with a subquery stays a filter
/// and does not connect inputs). A column equality between two inputs also
/// names its columns (`class`): it belongs to their equivalence class.
struct Pred {
    expr: Arc<Expr>,
    on: Vec<usize>,
    sel: f64,
    edge: bool,
    class: Option<[AttrId; 2]>,
    /// For a member of a composite key ([`composite_keys`]): whether it
    /// carries the key's selectivity (the others count 1).
    carrier: Option<bool>,
}

struct Graph {
    /// Whether plans record their shape ([`Settings::trace`]).
    trace: bool,
    leaves: Vec<Arc<LogicalPlan>>,
    rows: Vec<f64>,
    /// Per input, its columns that may be read after it is joined (their
    /// widths and readers); `None` when the reads are unknown.
    widths: Option<Vec<Vec<ColumnUse>>>,
    /// Whether plans are costed by bytes; by rows, bytes only break ties.
    by_bytes: bool,
    /// Whether those bytes are the state of an incremental refresh ([`JoinCost::State`]); only
    /// with `by_bytes`.
    by_state: bool,
    /// The conjuncts over more than one input.
    preds: Vec<Pred>,
}

impl Graph {
    fn new(
        leaves: &[Arc<LogicalPlan>],
        ests: &[Arc<RelStats>],
        preds: Vec<Arc<Expr>>,
        narrow: bool,
        above: Option<&Attrs>,
        by_state: bool,
    ) -> Self {
        let mut owner: AttrMap<usize> = AttrMap::default();
        for (i, l) in leaves.iter().enumerate() {
            for c in l.resolved_output().unwrap_or_default() {
                owner.insert(c.id, i);
            }
        }
        let preds = canonical_equalities(preds, &owner);
        let refs: Vec<_> = preds.iter().map(|p| references(p)).collect();
        // Estimates see through common-subexpression projections: a `cse_*`
        // column holds its definition's values, so the same rows are
        // estimated before and after that pass runs. The plans keep the
        // columns; only the estimates read the definitions.
        let any_cse = preds.iter().any(|p| reads_cse(p));
        let mut all_defs: AttrMap<Arc<Expr>> = AttrMap::default();
        if any_cse {
            for l in leaves {
                all_defs.extend(cse_definitions(l));
            }
        }
        let resolved_refs: Vec<Attrs> = refs
            .iter()
            .map(|r| {
                r.iter()
                    .flat_map(|id| match all_defs.get(id) {
                        Some(def) => references(def),
                        None => std::iter::once(*id).collect(),
                    })
                    .collect()
            })
            .collect();
        // A canonical input order, so the plan depends neither on how the
        // tree was written nor on columns pruned since: inputs by the
        // smallest attribute the conjuncts read of them.
        let key = |i: usize| {
            let read = resolved_refs
                .iter()
                .flatten()
                .filter(|id| owner.get(id) == Some(&i));
            let all = leaves[i].resolved_output().unwrap_or_default();
            (read.min().copied(), all.iter().map(|c| c.id).min())
        };
        let mut order: Vec<usize> = (0..leaves.len()).collect();
        order.sort_by_key(|&i| key(i));
        let at: HashMap<usize, usize> = order
            .iter()
            .enumerate()
            .map(|(new, &old)| (old, new))
            .collect();
        let mut rows: Vec<f64> = order.iter().map(|&i| ests[i].rows_for_costing()).collect();
        let mut sorted: Vec<Arc<LogicalPlan>> =
            order.iter().map(|&i| Arc::clone(&leaves[i])).collect();
        let mut all = RelStats::default();
        for e in ests {
            all.cols.extend(e.cols.iter().map(|(k, v)| (*k, v.clone())));
        }
        // Each input's attributes, by its position in `sorted`.
        let attrs: Vec<Attrs> = order
            .iter()
            .map(|&i| {
                leaves[i]
                    .resolved_output()
                    .unwrap_or_default()
                    .iter()
                    .map(|c| c.id)
                    .collect()
            })
            .collect();
        let mut joins = Vec::new();
        // Each input's projection outputs that compute an expression (not a
        // plain column), by attribute.
        let projected: Vec<AttrMap<Arc<Expr>>> =
            sorted.iter().map(|l| computed_outputs(l)).collect();
        // Definitions per sorted input, so estimates read through
        // common-subexpression projections (built only when a conjunct
        // needs them).
        let leaf_defs: Vec<AttrMap<Arc<Expr>>> = if any_cse {
            sorted.iter().map(|l| cse_definitions(l)).collect()
        } else {
            Vec::new()
        };
        // Where a conjunct over no input (a constant `false`) goes: the first
        // input without inputs of its own (a scan), found before the loop
        // wraps inputs in filters, so the choice does not depend on the order
        // the conjuncts were written in. Pushdown cannot move it further, so
        // it is where the next optimization finds and places it again; on an
        // input with a plan under it, a later pushdown would carry it into a
        // join tree ordered here without it.
        let no_input = sorted
            .iter()
            .position(|l| {
                let mut leaf = true;
                l.for_each_child(&mut |_| leaf = false);
                leaf
            })
            .unwrap_or(0);
        // The conjuncts over each input alone, estimated together after the
        // loop: each narrows the columns the next reads.
        let mut local: Vec<Vec<Arc<Expr>>> = vec![Vec::new(); sorted.len()];
        for (p, r) in preds.into_iter().zip(&refs) {
            let mut on: Vec<usize> = r
                .iter()
                .filter_map(|id| owner.get(id).map(|i| at[i]))
                .collect();
            on.sort_unstable();
            on.dedup();
            if let [] | [_] = on.as_slice() {
                // A conjunct over one input filters that input; one over none
                // filters `no_input`.
                let i = on.first().copied().unwrap_or(no_input);
                let resolved = leaf_defs
                    .get(i)
                    .map_or_else(|| Arc::clone(&p), |defs| resolve_cse(&p, defs));
                // Read through the input's projection to what it computes, as
                // the estimate sees the conjunct once pushed below it: a class
                // equality join ordering derives over `x + 1 AS c0, x AS c2` is
                // `x + 1 = x` there, so both places estimate it alike.
                let resolved = match projected.get(i) {
                    // A conjunct with a subquery stays above the projection.
                    Some(defs) if !defs.is_empty() && !has_subquery(&resolved) => {
                        substitute(&resolved, defs)
                    }
                    _ => resolved,
                };
                local[i].push(resolved);
                sorted[i] = Arc::new(LogicalPlan::new(PlanNode::Filter {
                    input: Arc::clone(&sorted[i]),
                    predicate: p,
                }));
                continue;
            }
            joins.push((p, on));
        }
        // In a canonical order (each conjunct narrows the view the next reads,
        // and a null-rejecting or `IN` conjunct changes what a range after it
        // keeps), so the estimate does not depend on how the query wrote them.
        // Multiplied in one at a time, as each conjunct's rows always were,
        // so inputs whose conjuncts do not narrow each other estimate as before.
        for preds in &mut local {
            preds.sort_by_cached_key(ToString::to_string);
        }
        for (i, preds) in local.iter().enumerate() {
            // Read through the input's renames, as the estimate of a filter
            // over it does (`estimate::same_renames`).
            let preds: Vec<Arc<Expr>> = preds
                .iter()
                .map(|p| crate::estimate::same_renames(p, &sorted[i]))
                .collect();
            for sel in
                conjunct_selectivities(preds.iter().map(AsRef::as_ref), &ests[order[i]], narrow)
            {
                rows[i] = (rows[i] * sel).max(1.0);
            }
        }
        // A filtered input keeps at most as many distinct values of a column
        // as it keeps rows, as the estimate of a filter does: a join with a
        // filtered input then counts the distinct keys that input keeps
        // (containment), not its whole table's. Without it, a dimension
        // filtered to a year (365 of 73,049 dates) joined to a fact table
        // holding five years of dates was estimated 40x too small, which
        // made the fact side look like the smaller input to build.
        for (i, ids) in attrs.iter().enumerate() {
            for id in ids {
                if let Some(c) = all.cols.get_mut(id) {
                    c.ndv = c.ndv.min(rows[i]);
                }
            }
        }
        if by_state {
            let base: Vec<f64> = order.iter().map(|&i| ests[i].base_rows()).collect();
            let keys = joins.iter().filter_map(|(p, _)| equality(p));
            let keys: Vec<[AttrId; 2]> = keys.map(|[a, b]| [a.id, b.id]).collect();
            shared_domains(&mut all, &keys, |id| {
                owner.get(&id).and_then(|i| at.get(i)).map(|&i| base[i])
            });
        }
        let mut kept = Vec::new();
        for (p, on) in joins {
            let resolved = if leaf_defs.is_empty() {
                Arc::clone(&p)
            } else {
                let mut env = AttrMap::default();
                for o in &on {
                    if let Some(defs) = leaf_defs.get(*o) {
                        env.extend(defs.iter().map(|(k, v)| (*k, Arc::clone(v))));
                    }
                }
                resolve_cse(&p, &env)
            };
            let sel = conditional(
                &resolved,
                selectivity(&resolved, &all, narrow),
                &on,
                &attrs,
                |i| &ests[order[i]],
                narrow,
            );
            let edge = !has_subquery(&p);
            let class = equality(&p).map(|[a, b]| [a.id, b.id]);
            kept.push(Pred {
                expr: p,
                on,
                sel,
                edge,
                class,
                carrier: None,
            });
        }
        composite_keys(&mut kept, &all, &owner, &at, &rows);
        let widths = above.map(|above| {
            // A column is carried while something still reads it: an
            // operator above the tree, or a conjunct over the tree's inputs.
            // One read only by a filter of its own input is not.
            let mut read_by: AttrMap<Vec<usize>> = AttrMap::default();
            for (k, p) in kept.iter().enumerate() {
                for id in references(&p.expr) {
                    read_by.entry(id).or_default().push(k);
                }
            }
            // Columns of one input that rename the same input column count
            // once: `Project [a AS c0, a AS c1]` carries `a`'s bytes once,
            // and pruning one of the names later must not change the width
            // (and with it a tie-break) when the plan is optimized again.
            order
                .iter()
                .map(|&i| {
                    let sources = renamed_columns(&leaves[i]);
                    let mut uses: Vec<(AttrId, ColumnUse)> = Vec::new();
                    for c in leaves[i].resolved_output().unwrap_or_default().iter() {
                        let preds: Vec<usize> = read_by.get(&c.id).cloned().unwrap_or_default();
                        let above = above.contains(&c.id);
                        if !above && preds.is_empty() {
                            continue;
                        }
                        let source = sources.get(&c.id).copied().unwrap_or(c.id);
                        if let Some((_, u)) = uses.iter_mut().find(|(s, _)| *s == source) {
                            u.above |= above;
                            u.preds.extend(preds);
                            continue;
                        }
                        uses.push((
                            source,
                            ColumnUse {
                                width: f64::from(
                                    u32::try_from(crate::plan_stats::default_size(&c.data_type))
                                        .unwrap_or(u32::MAX),
                                ),
                                above,
                                preds,
                            },
                        ));
                    }
                    uses.into_iter().map(|(_, u)| u).collect()
                })
                .collect()
        });
        Self {
            trace: false,
            leaves: sorted,
            rows,
            widths,
            by_bytes: false,
            by_state: false,
            preds: kept,
        }
    }

    /// The connected parts of the graph, through join conditions only
    /// (`edges_only`) or through every conjunct.
    fn parts(&self, edges_only: bool) -> usize {
        let mut root: Vec<usize> = (0..self.n()).collect();
        fn find(root: &mut [usize], mut x: usize) -> usize {
            while root[x] != x {
                root[x] = root[root[x]];
                x = root[x];
            }
            x
        }
        for p in self.preds.iter().filter(|p| p.edge || !edges_only) {
            for w in p.on.windows(2) {
                let (a, b) = (find(&mut root, w[0]), find(&mut root, w[1]));
                root[a] = b;
            }
        }
        (0..self.n()).filter(|&x| find(&mut root, x) == x).count()
    }

    /// The connected parts through join conditions over exactly two inputs.
    fn binary_parts(&self) -> usize {
        let mut root: Vec<usize> = (0..self.n()).collect();
        fn find(root: &mut [usize], mut x: usize) -> usize {
            while root[x] != x {
                root[x] = root[root[x]];
                x = root[x];
            }
            x
        }
        for p in self.preds.iter().filter(|p| p.edge && p.on.len() == 2) {
            let (a, b) = (find(&mut root, p.on[0]), find(&mut root, p.on[1]));
            root[a] = b;
        }
        (0..self.n()).filter(|&x| find(&mut root, x) == x).count()
    }

    fn n(&self) -> usize {
        self.leaves.len()
    }

    /// The bytes per row of the join of the inputs in `set` (0 when costed
    /// by rows): the columns read above the tree or by a conjunct over an
    /// input outside `set`; a join key used up inside `set` is not carried.
    fn width_of(&self, set: &dyn Fn(usize) -> bool) -> f64 {
        self.widths.as_ref().map_or(0.0, |w| {
            (0..w.len())
                .filter(|&i| set(i))
                .flat_map(|i| &w[i])
                .filter(|c| {
                    c.above
                        || c.preds
                            .iter()
                            .any(|&k| self.preds[k].on.iter().any(|&x| !set(x)))
                })
                .map(|c| c.width)
                .sum()
        })
    }

    /// The rows and width of a planned part.
    fn size(&self, p: &Built) -> (f64, f64) {
        (p.rows, self.width_of(&|x| p.members.contains(&x)))
    }

    /// What producing a join result of `rows` rows costs: its rows, or by
    /// bytes [`ROW_BYTES`] a row (the work per row streamed). By state it is
    /// free: the join that reads the result pays for keeping it.
    fn result_cost(&self, rows: f64) -> f64 {
        if self.by_state {
            0.0
        } else if self.by_bytes {
            self::rows(rows * ROW_BYTES)
        } else {
            rows
        }
    }

    /// What producing `rows` rows costs in bytes, when the tree is costed
    /// by rows and the reads are known: the tie-break between plans of the
    /// same rows (0 otherwise).
    fn tie_result(&self, rows: f64) -> f64 {
        if self.by_bytes || self.widths.is_none() {
            0.0
        } else {
            self::rows(rows * ROW_BYTES)
        }
    }

    /// What building a join's input costs in bytes (the one with fewer rows,
    /// `b` on a tie), as [`Self::tie_result`].
    fn tie_build(&self, a: (f64, f64), b: (f64, f64)) -> f64 {
        if self.by_bytes || self.widths.is_none() {
            return 0.0;
        }
        let build = if b.0 <= a.0 { b } else { a };
        self::rows(build.0 * (ROW_BYTES + build.1))
    }

    /// Whether a join of inputs `a` and `b` (rows, width) builds `b`: the
    /// input with fewer rows (`b` on a tie), unless costed by bytes and that
    /// input has more than [`BUILD_BYTES_FACTOR`] times the other's bytes.
    fn builds_second(&self, a: (f64, f64), b: (f64, f64)) -> bool {
        let fewer = b.0 <= a.0;
        if !self.by_bytes || self.by_state {
            return fewer;
        }
        let (ma, mb) = (self.measure(a.0, a.1), self.measure(b.0, b.1));
        if fewer {
            mb <= BUILD_BYTES_FACTOR * ma
        } else {
            ma > BUILD_BYTES_FACTOR * mb
        }
    }

    /// What building a join's build input costs: nothing by rows (their
    /// `C_out` counts only results), its bytes by bytes. By state both
    /// inputs are kept, so both count.
    fn build_cost(&self, a: (f64, f64), b: (f64, f64)) -> f64 {
        if !self.by_bytes {
            return 0.0;
        }
        if self.by_state {
            return self.measure(a.0, a.1) + self.measure(b.0, b.1);
        }
        let build = if self.builds_second(a, b) { b } else { a };
        self.measure(build.0, build.1)
    }

    /// The size of a relation of `rows` rows over inputs `width` wide: its
    /// rows, or its bytes ([`ROW_BYTES`] a row plus the width).
    fn measure(&self, rows: f64, width: f64) -> f64 {
        if self.by_bytes {
            self::rows(rows * (ROW_BYTES + width))
        } else {
            rows
        }
    }

    /// The conjuncts that join `a` and `b`: they read both and nothing
    /// outside `a ∪ b`.
    /// A column equality the joins of `a` and of `b` already imply is left
    /// out, as is a second equality of one class.
    fn joining(&self, a: &dyn Fn(usize) -> bool, b: &dyn Fn(usize) -> bool) -> Vec<usize> {
        let crossing: Vec<usize> = (0..self.preds.len())
            .filter(|&i| {
                let on = &self.preds[i].on;
                on.iter().all(|&x| a(x) || b(x))
                    && on.iter().any(|&x| a(x))
                    && on.iter().any(|&x| b(x))
            })
            .collect();
        let mut held = self.held(a);
        held.extend(self.held(b));
        self.independent(&held, &crossing)
    }

    /// The rows of the join of the inputs in `set`.
    fn rows_of(&self, set: &dyn Fn(usize) -> bool) -> f64 {
        let base: f64 = (0..self.n())
            .filter(|&i| set(i))
            .map(|i| self.rows[i])
            .product();
        let inside: Vec<usize> = (0..self.preds.len())
            .filter(|&i| self.preds[i].on.iter().all(|&x| set(x)))
            .collect();
        let sel: f64 = self
            .independent(&[], &inside)
            .into_iter()
            .map(|i| self.preds[i].sel)
            .product();
        rows(base * sel)
    }

    /// Of the conjuncts `cands` (in order), those not implied by the
    /// equalities `held` and the ones kept before them: every conjunct but
    /// a column equality whose columns are already one class.
    fn independent(&self, held: &[usize], cands: &[usize]) -> Vec<usize> {
        let mut classes = Classes::default();
        for c in held.iter().filter_map(|&i| self.preds[i].class) {
            classes.union(c);
        }
        // Equalities are chosen in the order of their columns, not of the
        // conjuncts, so the choice does not depend on how the query (or a
        // previous planning) wrote them. A composite key's members come
        // first (the one carrying its selectivity, then the others): the
        // key's selectivity already counts them, so a class joined through
        // a composite key counts it there and leaves out the other
        // equalities it implies (q02: partsupp's partkey equality with the
        // minimum's is in the cost key, so part joins on one of the two
        // partkeys, not both).
        let mut eqs: Vec<(u8, AttrId, AttrId, usize)> = cands
            .iter()
            .filter_map(|&i| {
                let p = &self.preds[i];
                let rank = match p.carrier {
                    Some(true) => 0,
                    Some(false) => 1,
                    None => 2,
                };
                p.class.map(|[a, b]| (rank, a.min(b), a.max(b), i))
            })
            .collect();
        if eqs.is_empty() {
            return cands.to_vec();
        }
        eqs.sort_unstable();
        let kept: Vec<usize> = eqs
            .into_iter()
            .filter(|&(_, a, b, _)| classes.union([a, b]))
            .map(|(_, _, _, i)| i)
            .collect();
        cands
            .iter()
            .copied()
            .filter(|i| self.preds[*i].class.is_none() || kept.contains(i))
            .collect()
    }

    /// The column equalities over the inputs `set` alone.
    fn held(&self, set: &dyn Fn(usize) -> bool) -> Vec<usize> {
        (0..self.preds.len())
            .filter(|&i| self.preds[i].class.is_some() && self.preds[i].on.iter().all(|&x| set(x)))
            .collect()
    }

    /// The join conditions as input masks (inputs as bits; empty past 63
    /// inputs, which only the greedy pass plans).
    fn masks(&self) -> Vec<Set> {
        if self.n() >= 64 {
            return Vec::new();
        }
        self.preds
            .iter()
            .filter(|p| p.edge)
            .map(|p| p.on.iter().fold(0, |m, &x| m | (1 << x)))
            .collect()
    }

    /// The tree planned by `settings`' enumerator, and its note. `clustered`: where the prune-first
    /// choice reads which columns are clustered in the largest input's files (`None`: the choice
    /// is off).
    fn plan(
        &self,
        settings: Settings,
        clustered: Option<&dyn Statistics>,
    ) -> (Arc<LogicalPlan>, TreeStats) {
        let n = self.n();
        let masks = self.masks();
        let enumerator = settings.enumerator;
        let (table, mut fallback, mut work, blocked) = match enumerator {
            Enumerator::Greedy => (None, Some("forced"), dp::Work::default(), None),
            Enumerator::DpSub if n <= settings.dp_limit.min(MAX_DP_LIMIT) => {
                let bit = |s: Set| move |i: usize| s & (1 << i) != 0;
                let rows_of = |s: Set| self.rows_of(&bit(s));
                // Each column as masks, so a subset's width is one flat pass:
                // (its input, whether read above, inputs its conjuncts touch).
                let cols: Vec<(Set, bool, Set, f64)> =
                    self.widths.as_ref().map_or_else(Vec::new, |w| {
                        w.iter()
                            .enumerate()
                            .flat_map(|(i, cs)| {
                                cs.iter().map(move |c| {
                                    let need = c.preds.iter().fold(0, |m: Set, &k| {
                                        self.preds[k].on.iter().fold(m, |m, &x| m | (1 << x))
                                    });
                                    (1 << i, c.above, need, c.width)
                                })
                            })
                            .collect()
                    });
                let width_of = |s: Set| {
                    cols.iter()
                        .filter(|&&(m, above, need, _)| s & m != 0 && (above || need & !s != 0))
                        .map(|c| c.3)
                        .sum::<f64>()
                };
                let result_cost = |r: f64| self.result_cost(r);
                let tie_result = |r: f64| self.tie_result(r);
                let tie_bytes = |r: f64, w: f64| self::rows(r * (ROW_BYTES + w));
                let shape = dp::Shape {
                    rows_of: &rows_of,
                    width_of: &width_of,
                    result_cost: &result_cost,
                    by_bytes: self.by_bytes,
                    build_cost: &|a, b| self.build_cost(a, b),
                    ties: !self.by_bytes && self.widths.is_some(),
                    tie_result: &tie_result,
                    tie_bytes: &tie_bytes,
                    blocks: [0, 0],
                };
                let (table, work) = dp::dpsub(n, &masks, &shape);
                // The same enumeration with the prune-first block planned on its own first.
                let blocked = clustered.and_then(|stats| self.prune_block(stats)).map(
                    |(block, with_largest)| {
                        let shape = dp::Shape {
                            blocks: [block, with_largest],
                            ..shape
                        };
                        (block, dp::dpsub(n, &masks, &shape))
                    },
                );
                (Some(table), None, work, blocked)
            }
            Enumerator::DpSub => (None, Some("inputs"), dp::Work::default(), None),
        };
        let mut built = match table.and_then(|t| self.table_plan(&t, &masks)) {
            Some(b) => b,
            None => {
                // A part held together only by a conjunct over three or more
                // inputs has no exact plan (no split is connected).
                fallback = fallback.or(Some("hyperedge"));
                self.greedy()
            }
        };
        let mut choice = None;
        if let Some((_, (_, w))) = &blocked {
            // The note's planning work counts both enumerations.
            work.pairs += w.pairs;
            work.considered += w.considered;
        }
        if fallback.is_none()
            && let Some((block, (t, _))) = blocked
        {
            let other = self.table_plan(&t, &masks);
            let c = prune_first::Choice::new(block, built.cost, other.as_ref().map(|b| b.cost));
            if c.taken
                && let Some(b) = other
            {
                built = b;
            }
            choice = Some(c);
        }
        let mut pairs_seen = std::collections::BTreeSet::new();
        let mut hyperedges = 0;
        for p in self.preds.iter().filter(|p| p.edge) {
            match p.on.as_slice() {
                [a, b] => {
                    pairs_seen.insert((*a, *b));
                }
                [_, _, _, ..] => hyperedges += 1,
                _ => {}
            }
        }
        let stats = TreeStats {
            inputs: n,
            edges: pairs_seen.len(),
            hyperedges,
            enumerator,
            fallback,
            pairs: work.pairs,
            considered: work.considered,
            measure: settings.cost,
            cost: built.cost,
            shape: built.shape,
            prune_first: choice,
        };
        (built.plan, stats)
    }

    /// The plan of an exact table: each connected part from the table,
    /// joined last by cross products; `None` when some part has no plan.
    fn table_plan(&self, best: &HashMap<Set, Best>, masks: &[Set]) -> Option<Built> {
        let n = self.n();
        let bit = |s: Set| move |i: usize| s & (1 << i) != 0;
        // The connected parts of the graph (one when it is connected).
        let mut part: Vec<Set> = (0..n).map(|i| 1 << i).collect();
        for &m in masks {
            let joined = part
                .iter()
                .filter(|&&p| p & m != 0)
                .fold(0, |acc, p| acc | p);
            part.retain(|&p| p & m == 0);
            part.push(joined);
        }
        if part.iter().any(|p| !best.contains_key(p)) {
            return None;
        }
        let plans = part
            .into_iter()
            .map(|p| ((0..n).map(bit(p)).collect(), self.build(p, best)))
            .collect();
        Some(self.cross(plans))
    }

    /// The plan of `s` from the table.
    fn build(&self, s: Set, best: &HashMap<Set, Best>) -> Built {
        let bit = |s: Set| move |i: usize| s & (1 << i) != 0;
        let rows = self.rows_of(&bit(s));
        match best.get(&s) {
            Some(b) if b.left != 0 => {
                let (l, r) = (self.build(b.left, best), self.build(b.right, best));
                let on = self.joining(&bit(b.left), &bit(b.right));
                self.join(l, r, &on, rows)
            }
            _ => self.leaf(s.trailing_zeros() as usize, rows),
        }
    }

    /// Input `i` as a plan of `rows` rows.
    fn leaf(&self, i: usize, rows: f64) -> Built {
        Built {
            plan: Arc::clone(&self.leaves[i]),
            rows,
            members: vec![i],
            cost: 0.0,
            shape: if self.trace {
                i.to_string()
            } else {
                String::new()
            },
        }
    }

    /// Greedy ordering: join the connected pair with the fewest result rows
    /// until no pair is connected. Each round reads every conjunct once.
    fn greedy(&self) -> Built {
        let n = self.n();
        let mut part_of: Vec<usize> = (0..n).collect();
        let mut members: Vec<Vec<usize>> = (0..n).map(|i| vec![i]).collect();
        let mut parts: Vec<Option<Built>> =
            (0..n).map(|i| Some(self.leaf(i, self.rows[i]))).collect();
        loop {
            // The conjuncts between exactly two parts, by pair.
            let mut pairs: BTreeMap<(usize, usize), (f64, bool, Vec<usize>)> = BTreeMap::new();
            for (k, p) in self.preds.iter().enumerate() {
                let mut on: Vec<usize> = p.on.iter().map(|&x| part_of[x]).collect();
                on.sort_unstable();
                on.dedup();
                if let [a, b] = on[..] {
                    let e = pairs.entry((a, b)).or_insert((1.0, false, Vec::new()));
                    e.0 *= p.sel;
                    e.1 |= p.edge;
                    e.2.push(k);
                }
            }
            // Each pair counts and joins on the equalities its parts do
            // not already hold (each part's, found once a round).
            let mut held: HashMap<usize, Vec<usize>> = HashMap::new();
            for (k, p) in self.preds.iter().enumerate() {
                if p.class.is_some()
                    && let Some((&first, rest)) = p.on.split_first()
                    && rest.iter().all(|&x| part_of[x] == part_of[first])
                {
                    held.entry(part_of[first]).or_default().push(k);
                }
            }
            for (&(a, b), (sel, _, on)) in &mut pairs {
                if !on.iter().any(|&k| self.preds[k].class.is_some()) {
                    continue;
                }
                let both: Vec<usize> = [a, b]
                    .iter()
                    .flat_map(|x| held.get(x).into_iter().flatten().copied())
                    .collect();
                *on = self.independent(&both, on);
                *sel = on.iter().map(|&k| self.preds[k].sel).product();
            }
            let mut pick: Option<Pick> = None;
            for (&(a, b), (sel, edge, _)) in &pairs {
                if !*edge {
                    continue;
                }
                let (Some(pa), Some(pb)) = (&parts[a], &parts[b]) else {
                    continue;
                };
                let r = rows(pa.rows * pb.rows * sel);
                let (sa, sb) = (self.size(pa), self.size(pb));
                let m = (
                    self.result_cost(r) + self.build_cost(sa, sb),
                    self.tie_result(r) + self.tie_build(sa, sb),
                );
                if pick.is_none_or(|(_, _, best)| dp::cheaper(m, best)) {
                    pick = Some(((a, b), r, m));
                }
            }
            let Some(((a, b), r, _)) = pick else {
                break;
            };
            let (Some(pa), Some(pb)) = (parts[a].take(), parts[b].take()) else {
                break;
            };
            let on = pairs
                .remove(&(a, b))
                .map(|(_, _, on)| on)
                .unwrap_or_default();
            parts[a] = Some(self.join(pa, pb, &on, r));
            let moved = std::mem::take(&mut members[b]);
            for &x in &moved {
                part_of[x] = a;
            }
            members[a].extend(moved);
        }
        let left = parts
            .into_iter()
            .zip(members)
            .filter_map(|(p, m)| {
                let built = p?;
                let mut set = vec![false; n];
                m.iter().for_each(|&x| set[x] = true);
                Some((set, built))
            })
            .collect();
        self.cross(left)
    }

    /// Joins disconnected parts by cross products, largest on the left.
    fn cross(&self, mut parts: Vec<(Vec<bool>, Built)>) -> Built {
        parts.sort_by(|a, b| {
            let m = |p: &Built| {
                let (rows, width) = self.size(p);
                self.measure(rows, width)
            };
            m(&b.1).total_cmp(&m(&a.1))
        });
        let mut it = parts.into_iter();
        let Some((mut set, mut acc)) = it.next() else {
            return self.leaf(0, self.rows.first().copied().unwrap_or(1.0));
        };
        for (s, p) in it {
            let on = self.joining(&|x| set[x], &|x| s[x]);
            let r = self::rows(acc.rows * p.rows);
            acc = self.join(acc, p, &on, r);
            set = set.iter().zip(&s).map(|(a, b)| *a || *b).collect();
        }
        acc
    }

    /// An inner join of two plans on conjuncts `on`, of `rows` rows, the
    /// larger (by the tree's measure) on the left; conjuncts that cannot be
    /// join conditions filter its result.
    fn join(&self, a: Built, b: Built, on: &[usize], rows: f64) -> Built {
        let (sa, sb) = (self.size(&a), self.size(&b));
        let (left, right, build) = if self.builds_second(sa, sb) {
            (a, b, self.build_cost(sa, sb))
        } else {
            (b, a, self.build_cost(sa, sb))
        };
        let mut members = [left.members.as_slice(), right.members.as_slice()].concat();
        members.sort_unstable();
        let pick = |edge: bool| {
            on.iter()
                .filter(move |&&i| self.preds[i].edge == edge)
                .map(|&i| Arc::clone(&self.preds[i].expr))
        };
        let condition = and_all(pick(true)).map_or(JoinCondition::None, JoinCondition::On);
        let shape = if self.trace {
            format!("({} {})", left.shape, right.shape)
        } else {
            String::new()
        };
        let cost = self::rows(left.cost + right.cost + self.result_cost(rows) + build);
        let join = Arc::new(LogicalPlan::new(PlanNode::Join {
            left: left.plan,
            right: right.plan,
            kind: JoinKind::Inner,
            condition,
        }));
        let plan = match and_all(pick(false)) {
            Some(predicate) => Arc::new(LogicalPlan::new(PlanNode::Filter {
                input: join,
                predicate,
            })),
            None => join,
        };
        Built {
            plan,
            rows,
            members,
            cost,
            shape,
        }
    }
}

/// `preds` with the column equalities between inputs of the tree replaced
/// by their equivalence classes' canonical equalities. Each class's
/// representative on an input is its smallest column there; the class
/// becomes one equality of the representatives of each pair of its inputs
/// (an input pair the query relates only through a third input included),
/// and one of the representative with each other column of the class on
/// the same input (a filter of that input). Which of them a join takes is
/// [`Graph::independent`]'s choice. The result does not depend on how the
/// query wrote the class, so re-planning a planned tree gives the same
/// plan. Other conjuncts and the written canonical equalities keep their
/// places; a written equality that is not canonical is left out (the
/// canonical ones imply it), and the derived ones follow in the order of
/// their columns.
fn canonical_equalities(preds: Vec<Arc<Expr>>, owner: &AttrMap<usize>) -> Vec<Arc<Expr>> {
    let mut classes = Classes::default();
    let mut cols: BTreeMap<AttrId, BoundColumn> = BTreeMap::new();
    // The equalities as written, by their columns (smaller id first).
    let mut written: HashMap<(AttrId, AttrId), Arc<Expr>> = HashMap::new();
    // The conjuncts in order; an equality as its columns.
    let mut order: Vec<Result<Arc<Expr>, (AttrId, AttrId)>> = Vec::new();
    for p in preds {
        match equality(&p) {
            Some([a, b]) if owner.contains_key(&a.id) && owner.contains_key(&b.id) => {
                classes.union([a.id, b.id]);
                cols.insert(a.id, a.clone());
                cols.insert(b.id, b.clone());
                let key = (a.id.min(b.id), a.id.max(b.id));
                if let std::collections::hash_map::Entry::Vacant(e) = written.entry(key) {
                    e.insert(Arc::clone(&p));
                    order.push(Err(key));
                }
            }
            _ => order.push(Ok(p)),
        }
    }
    if written.is_empty() {
        return order.into_iter().filter_map(Result::ok).collect();
    }
    // Per class (by its smallest column), its columns per input, smallest
    // first. `cols` is in id order, so each list is too.
    let mut members: BTreeMap<AttrId, BTreeMap<usize, Vec<&BoundColumn>>> = BTreeMap::new();
    let mut first: AttrMap<AttrId> = AttrMap::default();
    for (id, c) in &cols {
        let root = classes.find(*id);
        let key = *first.entry(root).or_insert(*id);
        if let Some(&leaf) = owner.get(id) {
            members
                .entry(key)
                .or_default()
                .entry(leaf)
                .or_default()
                .push(c);
        }
    }
    // The canonical equalities, by their columns (smaller id first).
    let mut canonical: Vec<(AttrId, AttrId)> = Vec::new();
    for inputs in members.values() {
        let mut reps: Vec<&BoundColumn> = Vec::new();
        for list in inputs.values() {
            if let [rep, others @ ..] = list.as_slice() {
                canonical.extend(others.iter().map(|o| (rep.id, o.id)));
                reps.push(rep);
            }
        }
        reps.sort_by_key(|c| c.id);
        for (k, a) in reps.iter().enumerate() {
            canonical.extend(reps[k + 1..].iter().map(|b| (a.id, b.id)));
        }
    }
    // Written ones stay where and as the query wrote them; the others
    // follow.
    let keep: std::collections::HashSet<(AttrId, AttrId)> = canonical.iter().copied().collect();
    let mut out: Vec<Arc<Expr>> = order
        .into_iter()
        .filter_map(|p| match p {
            Ok(p) => Some(p),
            Err(key) => keep
                .contains(&key)
                .then(|| written.get(&key).map(Arc::clone))
                .flatten(),
        })
        .collect();
    for (a, b) in canonical {
        if !written.contains_key(&(a, b))
            && let (Some(a), Some(b)) = (cols.get(&a), cols.get(&b))
        {
            out.push(call(
                Builtin::Eq,
                vec![column(a), column(b)],
                DataType::Boolean,
            ));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use krishiv_plan::{Expr, ExprNode, Literal};

    use super::{ColumnUse, Graph, Pred, ROW_BYTES};

    /// Two inputs joined by one conjunct: input 0 holds a 20 B key read only
    /// by the conjunct and a 4 B column read above; input 1 an 8 B key
    /// (the conjunct) and a 100 B column read above.
    fn graph() -> Graph {
        let col = |width, above, preds: &[usize]| ColumnUse {
            width,
            above,
            preds: preds.to_vec(),
        };
        Graph {
            trace: false,
            by_bytes: true,
            by_state: false,
            leaves: Vec::new(),
            rows: vec![10.0, 10.0],
            widths: Some(vec![
                vec![col(20.0, false, &[0]), col(4.0, true, &[])],
                vec![col(8.0, false, &[0]), col(100.0, true, &[])],
            ]),
            preds: vec![Pred {
                expr: Arc::new(Expr::new(ExprNode::Literal(Literal::Boolean(true)))),
                on: vec![0, 1],
                sel: 1.0,
                edge: true,
                class: None,
                carrier: None,
            }],
        }
    }

    #[test]
    fn a_join_key_used_up_inside_a_set_is_not_carried() {
        let g = graph();
        // Alone, each input carries its key for the join still to come.
        assert!((g.width_of(&|i| i == 0) - 24.0).abs() < 1e-9);
        assert!((g.width_of(&|i| i == 1) - 108.0).abs() < 1e-9);
        // Joined, only what is read above remains.
        assert!((g.width_of(&|_| true) - 104.0).abs() < 1e-9);
    }

    #[test]
    fn by_state_a_join_costs_both_inputs_and_not_its_result() {
        let state = Graph {
            by_state: true,
            ..graph()
        };
        let (a, b) = ((100.0, 4.0), (10.0, 30.0));
        let both = 100.0 * (ROW_BYTES + 4.0) + 10.0 * (ROW_BYTES + 30.0);
        assert!((state.build_cost(a, b) - both).abs() < 1e-9);
        assert!((state.build_cost(b, a) - both).abs() < 1e-9);
        assert!(state.result_cost(1e6).abs() < 1e-9);
        // By bytes only the smaller input is built, and the result counts.
        assert!(graph().build_cost(a, b) < both);
        assert!(graph().result_cost(1e6) > 0.0);
    }

    #[test]
    fn fewer_rows_build_unless_more_than_twice_the_bytes() {
        let g = graph();
        let w = |bytes_per_row: f64| bytes_per_row - ROW_BYTES;
        // `b` has fewer rows and at most 2x `a`'s bytes: `b` builds.
        assert!(g.builds_second((100.0, w(10.0)), (50.0, w(40.0))));
        // `b` has fewer rows but more than 2x `a`'s bytes: `a` builds.
        assert!(!g.builds_second((100.0, w(10.0)), (50.0, w(41.0))));
        // `a` has fewer rows: it builds unless it holds more than 2x `b`'s.
        assert!(!g.builds_second((50.0, w(40.0)), (100.0, w(10.0))));
        assert!(g.builds_second((50.0, w(41.0)), (100.0, w(10.0))));
        // Costed by rows, fewer rows build (`b` on a tie).
        let rows = Graph {
            widths: None,
            by_bytes: false,
            ..graph()
        };
        assert!(rows.builds_second((10.0, 0.0), (10.0, 0.0)));
        assert!(!rows.builds_second((5.0, 0.0), (10.0, 0.0)));
    }
}
