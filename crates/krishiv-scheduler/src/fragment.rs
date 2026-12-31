// SPDX-License-Identifier: Apache-2.0
//! The fragmenter (design P2-T176 §2.1, Trino's model): a physical plan cut
//! at **every** [`PhysNode::Exchange`] into stages. A stage's fragment is a
//! [`PhysicalPlan`] whose root is the exchange it writes (the root stage's
//! is the plan's root) and whose leaves include a
//! [`PhysNode::ExchangeSource`] in place of each exchange it reads. The
//! fragments are plan data: they travel as `krishiv.plan.v1` bytes like any
//! plan, and the same bytes run as every task of their stage.
//!
//! The body of a shared plan is a stage of its own, run once whatever
//! number of stages read it: it writes a kept exchange
//! ([`Partitioning::Kept`]), one partition per task, and each
//! [`PhysNode::SharedRead`] becomes the source of that exchange. A stage
//! whose every read of it is in the streaming pipeline deals the partitions
//! to its tasks ([`StageInput::dealt`]); a build side or a subquery reads
//! all of them in every task; a stage that reads it both ways runs as one
//! task.
//!
//! Not cut, and run whole by one task of its stage, as on one worker: a
//! recursive CTE, with the shared plans that read its table. Its rounds
//! read every other shared plan from that plan's exchange. A stage that
//! holds a recursive CTE, a `range` source, a gather read by its rows (not
//! by a subquery) or a join that emits build rows from a broadcast build
//! runs as one task ([`Stage::single`]): several tasks would each emit
//! those rows. A nested-loop join split by
//! [`split_nested_loops`](crate::split_nested_loops) is not single: its
//! [`PhysNode::UnmatchedBuild`] half reads the join's broadcast exchange
//! (cut once, for the join) in a one-task stage of its own.

use std::collections::{BTreeMap, BTreeSet};

use arrow_schema::SchemaRef;
use krishiv_common::error::{InternalError, KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::physical::{
    ExchangeFilterPlan, ExchangeId, ExchangePlan, HashScheme, JoinDistribution, Partitioning,
    PhysNode, PhysicalPlan, ScanId, ScanNode, SharedId, SharedPlan,
};
use krishiv_io::FilterId;

use crate::split::next_exchange;

mod indeterminate;

use indeterminate::Reason;

/// A stage's read of an exchange another stage writes.
#[derive(Debug, Clone, PartialEq)]
pub struct StageInput {
    /// The exchange read.
    pub exchange: ExchangeId,
    /// The stage that writes it.
    pub stage: usize,
    /// How it places rows.
    pub partitioning: Partitioning,
    /// It is read by a subquery's plan, whose value each task computes
    /// over the whole exchange.
    pub subquery: bool,
    /// It is a kept exchange whose partitions are dealt to the stage's
    /// tasks, each read by one of them (all by the first when their order
    /// counts). Every task reads all of a kept exchange that is not dealt.
    pub dealt: bool,
}

/// One stage of a fragmented plan.
#[derive(Debug, Clone)]
pub struct Stage {
    /// Its index in [`fragment`]'s result: every stage it reads comes
    /// before it.
    pub id: usize,
    /// What each of its tasks runs.
    pub plan: PhysicalPlan,
    /// The exchange it writes and how; `None` for the root stage, whose
    /// rows are the query's result.
    pub output: Option<(ExchangeId, Partitioning)>,
    /// The exchanges it reads, in plan order.
    pub inputs: Vec<StageInput>,
    /// It must run as one task (see the module docs).
    pub single: bool,
    /// It scans tables: several tasks need the scans' splits.
    pub scans: bool,
    /// The scans its tasks may split among them: those of its streaming
    /// pipeline ([`streaming_scans`]). Every other scan is read whole by
    /// every task.
    pub dealable: BTreeSet<ScanId>,
    /// Why a second run of one of its tasks may give other rows; `None`
    /// when it gives the same ones. A lost output of a marked stage that a
    /// task has read makes the whole stage run again.
    pub indeterminate: Option<Reason>,
}

/// The scans of the streaming pipeline of the tree at `n`, in plan order:
/// the probe side of each join, never a build side, a subquery's plan, a
/// shared plan's body, a recursive CTE or a late fetch. Only these may be
/// split among a stage's tasks: a dealt build side would join each task's
/// probe rows with part of the build and lose rows.
#[must_use]
pub fn streaming_scans(n: &PhysNode) -> Vec<&ScanNode> {
    streaming_leaves(n)
        .into_iter()
        .filter_map(|leaf| match leaf {
            PhysNode::Scan(s) => Some(s),
            _ => None,
        })
        .collect()
}

/// The leaves of the streaming pipeline of the tree at `n`
/// ([`streaming_scans`]), in plan order.
fn streaming_leaves(n: &PhysNode) -> Vec<&PhysNode> {
    fn walk<'a>(n: &'a PhysNode, out: &mut Vec<&'a PhysNode>) {
        match n {
            PhysNode::HashJoin(j) => walk(&j.probe, out),
            PhysNode::SortMergeJoin(j) => walk(&j.probe, out),
            PhysNode::NestedLoopJoin(j) => walk(&j.probe, out),
            PhysNode::UnionLoop { .. } | PhysNode::LateFetch { .. } => {}
            // The children after the input are subqueries' plans.
            PhysNode::Filter { input, .. }
            | PhysNode::Project { input, .. }
            | PhysNode::ReplicateRows { input, .. }
            | PhysNode::Generate { input, .. }
            | PhysNode::Expand { input, .. } => walk(input, out),
            other => {
                let children = other.children();
                if children.is_empty() {
                    out.push(other);
                }
                children.into_iter().for_each(|c| walk(c, out));
            }
        }
    }
    let mut out = Vec::new();
    walk(n, &mut out);
    out
}

/// The kept exchange `n` reads, when it is the source of one.
fn kept_source(n: &PhysNode) -> Option<ExchangeId> {
    match n {
        PhysNode::ExchangeSource {
            id,
            partitioning: Partitioning::Kept { .. },
            ..
        } => Some(*id),
        _ => None,
    }
}

/// How often each kept exchange is read in `fragment`: by its streaming
/// pipeline, and in all.
fn kept_reads(fragment: &PhysicalPlan) -> BTreeMap<ExchangeId, (usize, usize)> {
    let mut reads: BTreeMap<ExchangeId, (usize, usize)> = BTreeMap::new();
    for id in streaming_leaves(fragment.root())
        .into_iter()
        .filter_map(kept_source)
    {
        reads.entry(id).or_default().0 += 1;
    }
    let mut stack: Vec<&PhysNode> = fragment.roots().collect();
    while let Some(n) = stack.pop() {
        if let Some(id) = kept_source(n) {
            reads.entry(id).or_default().1 += 1;
        }
        stack.extend(n.children());
    }
    reads
}

/// The shared plans that read the table of a recursive CTE outside
/// themselves, directly or through one another: they exist only within its
/// rounds.
fn round_local(shared: &[SharedPlan]) -> BTreeSet<SharedId> {
    // The loops each of them still waits for.
    let mut waiting: BTreeMap<SharedId, BTreeSet<u32>> = BTreeMap::new();
    for sp in shared {
        let mut bound = BTreeSet::new();
        let mut refs = BTreeSet::new();
        let mut stack = vec![&sp.plan];
        while let Some(n) = stack.pop() {
            match n {
                PhysNode::UnionLoop { id, .. } => {
                    bound.insert(*id);
                }
                PhysNode::LoopRef { id, .. } => {
                    refs.insert(*id);
                }
                PhysNode::SharedRead { id, .. } => {
                    refs.extend(waiting.get(id).into_iter().flatten().copied());
                }
                _ => {}
            }
            stack.extend(n.children());
        }
        refs.retain(|id| !bound.contains(id));
        if !refs.is_empty() {
            waiting.insert(sp.id, refs);
        }
    }
    waiting.into_keys().collect()
}

type Result<T> = std::result::Result<T, KrishivError>;

/// `plan` cut at every exchange, the stages in dependency order (the root
/// stage last). `schemas` holds each exchange's columns
/// ([`krishiv_exec::physical::exchange_schemas`]).
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a hash exchange without a routing
/// function (a plan written before it was named, design P2-T171 I4);
/// `INTERNAL_ERROR` for an exchange or a shared plan without a schema
/// ([`PhysicalPlan::with_shared_schemas`]), or a plan that already reads an
/// exchange source (a fragment).
pub fn fragment(
    plan: &PhysicalPlan,
    schemas: &BTreeMap<ExchangeId, SchemaRef>,
) -> Result<Vec<Stage>> {
    // The transfer steps run in the process that plans; their filters reach no other.
    let stripped;
    let plan = if plan.transfers().is_empty() {
        plan
    } else {
        stripped = plan.clone().without_transfers();
        &stripped
    };
    let run = || {
        let mut root = plan.root().clone();
        let crossing = cross_stage_filters(&mut root);
        let mut cx = Cutter {
            plan,
            schemas,
            stages: Vec::new(),
            crossing,
            writers: BTreeMap::new(),
            next_exchange: next_exchange(plan),
            round_local: round_local(plan.shared()),
            bodies: BTreeMap::new(),
        };
        cx.stage(&root, None)?;
        Ok(cx.stages)
    };
    krishiv_common::stack::on_big_stack(run).ok_or_else(|| {
        KrishivError::from(InternalError {
            message: "cannot start a fragmenter thread".to_owned(),
        })
    })?
}

struct Cutter<'a> {
    plan: &'a PhysicalPlan,
    schemas: &'a BTreeMap<ExchangeId, SchemaRef>,
    stages: Vec<Stage>,
    /// The filters an exchange collects for scans of other stages
    /// ([`cross_stage_filters`]): their scans keep them.
    crossing: BTreeSet<FilterId>,
    /// The stage writing each exchange cut so far.
    writers: BTreeMap<ExchangeId, usize>,
    /// The number of the next exchange a shared plan's stage writes.
    next_exchange: u64,
    /// The shared plans that run inside a recursive CTE's rounds.
    round_local: BTreeSet<SharedId>,
    /// The shared plans cut so far.
    bodies: BTreeMap<SharedId, Body>,
}

/// A shared plan that runs as a stage.
#[derive(Clone)]
struct Body {
    /// The kept exchange it writes.
    exchange: ExchangeId,
    stage: usize,
    /// Its readers need its rows in order.
    ordered: bool,
    schema: SchemaRef,
}

impl Body {
    fn partitioning(&self) -> Partitioning {
        Partitioning::Kept {
            ordered: self.ordered,
        }
    }

    /// What reads it in another stage.
    fn source(&self) -> PhysNode {
        PhysNode::ExchangeSource {
            id: self.exchange,
            partitioning: self.partitioning(),
            schema: SchemaRef::clone(&self.schema),
        }
    }
}

/// What a fragment holds, gathered while it is cut.
#[derive(Default)]
struct Holds {
    inputs: Vec<StageInput>,
    single: bool,
    scans: bool,
    /// The shared plans a recursive CTE of the fragment reads:
    /// those of its rounds, and the sources of the others.
    shared: BTreeMap<SharedId, PhysNode>,
}

impl Holds {
    /// Records a read of `body`; the stage has one input for all of them.
    fn read(&mut self, body: &Body, subquery: bool) {
        if let Some(input) = self.inputs.iter_mut().find(|i| i.exchange == body.exchange) {
            input.subquery &= subquery;
            return;
        }
        self.inputs.push(StageInput {
            exchange: body.exchange,
            stage: body.stage,
            partitioning: body.partitioning(),
            subquery,
            dealt: false,
        });
    }
}

impl Cutter<'_> {
    /// Cuts the stage whose root is `root` (`output` when it writes that
    /// exchange); its index.
    fn stage(&mut self, root: &PhysNode, output: Option<&ExchangePlan>) -> Result<usize> {
        let mut holds = Holds::default();
        let (cut, schema) = match output {
            Some(e) => {
                let columns = self.schema(e);
                check_scheme(&e.partitioning, columns.as_ref().ok())?;
                let input = self.cut(&e.input, &mut holds, false)?;
                (
                    PhysNode::Exchange(ExchangePlan {
                        id: e.id,
                        input: Box::new(input),
                        partitioning: e.partitioning.clone(),
                        filters: e.filters.clone(),
                        schema: e.schema.clone(),
                    }),
                    columns?,
                )
            }
            None => (
                self.cut(root, &mut holds, false)?,
                SchemaRef::clone(self.plan.schema()),
            ),
        };
        let mut shared: Vec<SharedPlan> = self
            .plan
            .shared()
            .iter()
            .filter_map(|sp| {
                let plan = holds.shared.remove(&sp.id)?;
                Some(SharedPlan { plan, ..sp.clone() })
            })
            .collect();
        let mut cut = cut;
        {
            let mut roots: Vec<&mut PhysNode> = vec![&mut cut];
            roots.extend(shared.iter_mut().map(|sp| &mut sp.plan));
            local_filters(&mut roots, &self.crossing);
        }
        let fragment = PhysicalPlan::new(
            cut,
            schema,
            self.plan.explain().clone(),
            self.plan.env().clone(),
        )
        .with_shared(shared)?;
        let id = self.stages.len();
        if let Some(e) = output {
            self.writers.insert(e.id, id);
        }
        let reads = kept_reads(&fragment);
        for input in &mut holds.inputs {
            if let Some(&(streaming, all)) = reads.get(&input.exchange) {
                input.dealt = streaming == all;
                // One read needs a part of it and another all of it.
                holds.single |= streaming > 0 && streaming < all;
            }
        }
        let indeterminate = indeterminate::reason(&fragment, fragment.schema());
        self.stages.push(Stage {
            id,
            indeterminate,
            output: output.map(|e| (e.id, e.partitioning.clone())),
            inputs: holds.inputs,
            dealable: streaming_scans(fragment.root())
                .iter()
                .map(|s| s.id)
                .collect(),
            single: holds.single,
            scans: holds.scans,
            plan: fragment,
        });
        Ok(id)
    }

    /// The stage of the shared plan `id`, cut when first read.
    fn body(&mut self, id: SharedId) -> Result<Body> {
        if let Some(body) = self.bodies.get(&id) {
            return Ok(body.clone());
        }
        let failed = |why: &str| {
            KrishivError::from(InternalError {
                message: format!("shared plan {} {why}", id.0),
            })
        };
        if self.round_local.contains(&id) {
            return Err(failed("reads a recursive CTE's table outside its rounds"));
        }
        let sp = self
            .plan
            .shared()
            .iter()
            .find(|sp| sp.id == id)
            .ok_or_else(|| failed("is read but not in the plan"))?;
        let schema = sp.schema.clone().ok_or_else(|| failed("has no schema"))?;
        let mut input = sp.plan.clone();
        self.crossing.extend(cross_stage_filters(&mut input));
        let exchange = ExchangeId(self.next_exchange);
        self.next_exchange = self
            .next_exchange
            .checked_add(1)
            .ok_or_else(|| failed("has no free exchange id"))?;
        let mut body = Body {
            exchange,
            stage: 0,
            ordered: sp.ordered,
            schema,
        };
        let root = PhysNode::Exchange(ExchangePlan {
            id: exchange,
            input: Box::new(input),
            partitioning: body.partitioning(),
            filters: Vec::new(),
            schema: Some(SchemaRef::clone(&body.schema)),
        });
        if let PhysNode::Exchange(e) = &root {
            body.stage = self.stage(&root, Some(e))?;
        }
        self.bodies.insert(id, body.clone());
        Ok(body)
    }

    /// Records the shared plans the recursive CTE at `n` reads, and those
    /// they read: one of its rounds stays a shared plan of the fragment,
    /// any other becomes the source of its exchange (still a shared plan,
    /// so the rounds read the exchange once).
    fn loop_reads(&mut self, n: &PhysNode, holds: &mut Holds, subquery: bool) -> Result<()> {
        let mut reads = Vec::new();
        let mut stack = vec![n];
        while let Some(m) = stack.pop() {
            match m {
                PhysNode::SharedRead { id, .. } => reads.push(*id),
                PhysNode::Scan(_) | PhysNode::LateFetch { .. } => holds.scans = true,
                _ => {}
            }
            stack.extend(m.children());
        }
        for id in reads {
            if holds.shared.contains_key(&id) {
                continue;
            }
            if self.round_local.contains(&id) {
                let plan = self
                    .plan
                    .shared()
                    .iter()
                    .find(|sp| sp.id == id)
                    .map(|sp| sp.plan.clone())
                    .ok_or_else(|| {
                        KrishivError::from(InternalError {
                            message: format!("shared plan {} is not in the plan", id.0),
                        })
                    })?;
                self.loop_reads(&plan, holds, subquery)?;
                holds.shared.insert(id, plan);
            } else {
                let body = self.body(id)?;
                holds.read(&body, subquery);
                holds.shared.insert(id, body.source());
            }
        }
        Ok(())
    }

    /// The columns of `e`'s input: the plan's, else the caller's.
    fn schema(&self, e: &ExchangePlan) -> Result<SchemaRef> {
        if let Some(s) = &e.schema {
            return Ok(SchemaRef::clone(s));
        }
        self.schemas.get(&e.id).cloned().ok_or_else(|| {
            InternalError {
                message: format!("exchange {} has no schema", e.id.0),
            }
            .into()
        })
    }

    /// `n` with each exchange below it replaced by its source, cutting the
    /// stages that write them. `subquery`: `n` is (inside) a subquery's
    /// plan, whose value every task reads whole.
    fn cut(&mut self, n: &PhysNode, holds: &mut Holds, subquery: bool) -> Result<PhysNode> {
        match n {
            PhysNode::Exchange(e) => {
                let stage = self.stage(n, Some(e))?;
                if !subquery
                    && matches!(
                        e.partitioning,
                        Partitioning::Single | Partitioning::Range { .. }
                    )
                {
                    holds.single = true;
                }
                holds.inputs.push(StageInput {
                    exchange: e.id,
                    stage,
                    partitioning: e.partitioning.clone(),
                    subquery,
                    dealt: false,
                });
                return Ok(PhysNode::ExchangeSource {
                    id: e.id,
                    partitioning: e.partitioning.clone(),
                    schema: self.schema(e)?,
                });
            }
            PhysNode::UnionLoop { .. } => {
                // Run whole, as on one worker: its exchanges are lowered.
                holds.single = true;
                self.loop_reads(n, holds, subquery)?;
                return Ok(n.clone());
            }
            PhysNode::SharedRead { id, .. } => {
                let body = self.body(*id)?;
                holds.read(&body, subquery);
                return Ok(body.source());
            }
            PhysNode::ExchangeSource { id, .. } => {
                return Err(InternalError {
                    message: format!(
                        "exchange source {} in a plan being cut into stages (a fragment)",
                        id.0
                    ),
                }
                .into());
            }
            PhysNode::Range(_) => holds.single = true,
            // Its one row comes once: every task of the stage would emit it.
            PhysNode::OneRow if !subquery => holds.single = true,
            PhysNode::Scan(_) | PhysNode::LateFetch { .. } => holds.scans = true,
            PhysNode::NestedLoopJoin(j) if j.join_type.builds_preserved() && j.marks.is_none() => {
                holds.single = true;
            }
            PhysNode::UnmatchedBuild(u) => {
                // Every task would emit the build rows: one task does.
                holds.single = true;
                let stage = self.writers.get(&u.exchange).copied().ok_or_else(|| {
                    KrishivError::from(InternalError {
                        message: format!(
                            "the build rows of a split nested-loop join read exchange {}, \
                             which no earlier stage writes",
                            u.exchange.0
                        ),
                    })
                })?;
                // Its bitmaps name a build row by its place in the exchange.
                if let Some(build) = self.stages.get_mut(stage) {
                    build.indeterminate.get_or_insert(Reason::NumberedRows);
                }
                holds.inputs.push(StageInput {
                    exchange: u.exchange,
                    stage,
                    partitioning: Partitioning::Broadcast,
                    subquery,
                    dealt: false,
                });
                return Ok(n.clone());
            }
            PhysNode::HashJoin(j)
                if j.join_type.builds_preserved()
                    && j.distribution == JoinDistribution::Broadcast =>
            {
                holds.single = true;
            }
            _ => {}
        }
        // The children after the input of a node with subqueries are the
        // subqueries' plans.
        let first_subquery = match n {
            PhysNode::Filter { .. }
            | PhysNode::Project { .. }
            | PhysNode::ReplicateRows { .. }
            | PhysNode::Generate { .. }
            | PhysNode::Expand { .. } => 1,
            _ => usize::MAX,
        };
        let mut cut = n.clone();
        let mut pairs: Vec<_> = n
            .children()
            .into_iter()
            .zip(cut.children_mut())
            .enumerate()
            .collect();
        // A join's build side is cut first, so its stages run before the
        // probe side's: a filter the build exchange collects is ready when
        // the probe side's scans run (see `cross_stage_filters`).
        if matches!(n, PhysNode::HashJoin(_)) {
            pairs.reverse();
        }
        for (i, (child, slot)) in pairs {
            *slot = self.cut(child, holds, subquery || i >= first_subquery)?;
        }
        Ok(cut)
    }
}

/// Moves each runtime filter of a hash join whose scan is in another stage
/// (below an exchange on the probe side) onto the exchange that feeds the
/// join's build, when the build input is that exchange: the exchange
/// collects the filter from the rows it writes, in the stage that writes
/// them, which runs before the scan's (design P2-T177, cross-stage
/// filters). Returns the moved filters; the others stay where they are.
fn cross_stage_filters(root: &mut PhysNode) -> BTreeSet<FilterId> {
    /// The filters of scans reachable from `n` without crossing an
    /// exchange, and the key type of every scan filter below `n`.
    fn scans(n: &PhysNode, local: bool, out: &mut BTreeSet<FilterId>) {
        if let PhysNode::Scan(s) = n
            && local
        {
            out.extend(s.runtime_filters.iter().map(|f| f.id));
        }
        let local = local && !matches!(n, PhysNode::Exchange(_));
        for c in n.children() {
            scans(c, local, out);
        }
    }
    let mut types = BTreeMap::new();
    let mut stack: Vec<&PhysNode> = vec![root];
    while let Some(n) = stack.pop() {
        if let PhysNode::Scan(s) = n {
            types.extend(s.runtime_filters.iter().map(|f| (f.id, f.key_type.clone())));
        }
        stack.extend(n.children());
    }
    let mut moved = BTreeSet::new();
    let mut stack: Vec<&mut PhysNode> = vec![root];
    while let Some(n) = stack.pop() {
        if let PhysNode::HashJoin(j) = n
            && !j.runtime_filters.is_empty()
            && let PhysNode::Exchange(build) = &mut *j.build
        {
            let mut local = BTreeSet::new();
            scans(&j.probe, true, &mut local);
            let build_keys = j.build_keys.clone();
            let null_safe = j.null_safe.clone();
            j.runtime_filters.retain(|f| {
                // A residual bound is collected from its own build column
                // (`JoinFilterPlan::column`), not the key; a NULL there
                // matches nothing, so the exchange leaves it out as the
                // local build does.
                let column = f.column.or_else(|| build_keys.get(f.key).copied());
                let (Some(key_type), Some(column)) = (types.get(&f.id), column) else {
                    return true;
                };
                if local.contains(&f.id) {
                    return true;
                }
                build.filters.push(ExchangeFilterPlan {
                    id: f.id,
                    column,
                    key_type: key_type.clone(),
                    options: without_fixed_bloom(f.options),
                    null_safe: f.column.is_none() && null_safe.get(f.key).copied().unwrap_or(false),
                });
                moved.insert(f.id);
                false
            });
        }
        stack.extend(n.children_mut());
    }
    moved
}

/// Keeps the runtime filters whose producer (a join's build, a top-N's
/// bound) and scan are both in the fragment of `roots`, and the scans'
/// filters in `crossing` (collected by an exchange of an earlier stage,
/// whose value the task brings): any other filter crossing stages is
/// dropped on both sides. Dropping one never changes rows.
///
/// A join filter kept here loses its fixed Bloom (`bloom_spill_bytes`): a
/// fragment runs as tasks, so its join is one of several builds (a
/// broadcast join's probe tasks each build their own when the shared build
/// does not fit), and each would reserve the whole memory tier for a Bloom
/// sized for the whole scan. Only a plan run on one worker, never cut,
/// keeps it.
///
/// A scan keeps a filter's Spark dynamic partition pruning mark
/// (`ScanRuntimeFilter::spark_dpp`) only when its producer is in this
/// fragment: the task runs as pipelines, which hold the scan until the filter
/// is published or clear the mark themselves. A crossing filter loses it, as
/// nothing proves its value arrives before the scan starts, so under a raising
/// read prefix the scan treats it as absent. The optimizer does not know a
/// plan will be cut, so whoever runs cut plans with pushed variant requests
/// must not push a raising request into such a scan: Spark does not raise on
/// the partitions its pruning skips.
fn local_filters(roots: &mut [&mut PhysNode], crossing: &BTreeSet<FilterId>) {
    let mut scanned = BTreeSet::new();
    let mut produced = BTreeSet::new();
    for root in roots.iter() {
        let mut stack: Vec<&PhysNode> = vec![&**root];
        while let Some(n) = stack.pop() {
            match n {
                PhysNode::Scan(s) => scanned.extend(s.runtime_filters.iter().map(|f| f.id)),
                PhysNode::HashJoin(j) => produced.extend(j.runtime_filters.iter().map(|f| f.id)),
                PhysNode::TopN { bound, .. } => produced.extend(*bound),
                _ => {}
            }
            stack.extend(n.children());
        }
    }
    let same_fragment: BTreeSet<FilterId> = scanned.intersection(&produced).copied().collect();
    let mut keep = same_fragment.clone();
    keep.extend(scanned.intersection(crossing).copied());
    for root in roots.iter_mut() {
        let mut stack: Vec<&mut PhysNode> = vec![&mut **root];
        while let Some(n) = stack.pop() {
            match n {
                PhysNode::Scan(s) => {
                    s.runtime_filters.retain(|f| keep.contains(&f.id));
                    for f in &mut s.runtime_filters {
                        f.spark_dpp &= same_fragment.contains(&f.id);
                    }
                }
                PhysNode::HashJoin(j) => {
                    j.runtime_filters.retain(|f| keep.contains(&f.id));
                    for f in &mut j.runtime_filters {
                        f.options = without_fixed_bloom(f.options);
                    }
                }
                PhysNode::TopN { bound, .. } if bound.is_some_and(|b| !keep.contains(&b)) => {
                    *bound = None;
                }
                _ => {}
            }
            stack.extend(n.children_mut());
        }
    }
}

/// Refuses, before any task runs, a hash exchange no task could route: one
/// without a routing function, or with a key column whose type the routing
/// hash does not cover (a variant, a geometry or geography, alone or
/// nested; `input` is the exchange's input columns, `None` when it has
/// none, which the caller reports after this check). On one worker the
/// exchange is lowered and never routes, so only a cut plan is refused,
/// whatever partition count its tasks later run with (the fragment is the
/// same bytes at every count, I5). Round-robin hashes only the columns the
/// routing hash covers, so it is never refused.
fn check_scheme(p: &Partitioning, input: Option<&SchemaRef>) -> Result<()> {
    let Partitioning::Hash { keys, scheme } = p else {
        return Ok(());
    };
    if *scheme == HashScheme::Unpinned {
        return Err(unsupported(
            "a hash exchange without a routing function across stages",
        ));
    }
    let Some(input) = input else {
        return Ok(());
    };
    for &k in keys {
        let field = input.fields().get(k).ok_or_else(|| InternalError {
            message: format!(
                "hash exchange key {k} is past its input's {} columns",
                input.fields().len()
            ),
        })?;
        if !scheme.routes(field.data_type()) {
            return Err(unsupported(&format!(
                "a hash exchange across stages on a key of type {} (column `{}`)",
                field.data_type(),
                field.name()
            )));
        }
    }
    Ok(())
}

fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

/// `options` without the fixed Bloom: a join filter in a fragment
/// ([`local_filters`]) or a filter moved to a build exchange
/// ([`cross_stage_filters`]; an exchange writer has no place to keep one)
/// stops its hashes at the cap.
fn without_fixed_bloom(options: krishiv_io::KeyFilterOptions) -> krishiv_io::KeyFilterOptions {
    krishiv_io::KeyFilterOptions {
        bloom_spill_bytes: None,
        ..options
    }
}
