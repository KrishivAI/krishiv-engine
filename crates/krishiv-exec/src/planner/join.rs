// SPDX-License-Identifier: Apache-2.0
//! Joins: hash joins on the equality conjuncts of the condition, with the
//! rest as the residual filter.
//!
//! - The **build** side is the right input; the optimizer's join ordering
//!   puts the smaller input of an inner join there. A right outer join is
//!   a left outer join with the sides swapped (the layout keeps the column
//!   order right).
//! - Join strategy hints follow Spark's `JoinSelection` (see
//!   [`Planner::strategy`]): `BROADCAST` and `SHUFFLE_HASH` pick the build
//!   side, `MERGE` makes an equi-join with orderable keys a sort-merge join
//!   (as does `krishiv.exec.join.strategy=sortMerge`, for joins without a
//!   hint), `SHUFFLE_REPLICATE_NL` makes an inner join a nested loop over
//!   every pair of rows. A hint Spark would honour but a single-node plan
//!   cannot (a build side this join type cannot build) is a warning, as
//!   Spark warns of the hints it ignores.
//! - `NOT IN (subquery)` arrives as a left anti join on Spark's null-aware
//!   key `(a = b) OR isnull(a = b)` and runs as the null-aware anti join.
//! - A join without an equality conjunct (a cross join, `a < b`, a
//!   disjunction) is a nested-loop join building the right input, as
//!   Spark's broadcast nested-loop join.
//! - A full outer join needs the build-side outer join (P2-T052b) and is
//!   `KRISHIV_UNSUPPORTED_FEATURE` for now.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::DataType as ArrowType;
use krishiv_common::config::{AUTO_BROADCAST_JOIN_THRESHOLD, Config, ConfigValue};
use krishiv_plan::{
    AttrId, BoundColumn, Builtin, CastMode, Expr, ExprNode, FunctionId, JoinCondition, JoinKind,
    JoinStrategy, LogicalPlan, PlanNode, ResolvedExpr, ResolvedFunction,
};

use super::aggregate::reads_stream;
use super::build::{Planned, Planner, internal, unsupported};
use super::build_project::Request;
use super::eval::canonical_carrier;
use super::explain::{ExplainNode, InputFacts, NodeFacts};
use super::orient::{InputStats, StatsSource, builds_left, orient};
use super::properties::{Distribution, Placement};
use crate::error::Result;
use crate::join::{JoinType, merge_join_supported};
use crate::physical::{
    HashJoinPlan, JoinDistribution, NestedLoopPlan, PhysNode, Residual, SortMergeJoinPlan,
    hash_join, nested_loop_join, sort_merge_join,
};
use crate::values::Producer;

mod asof;

impl Planner<'_> {
    pub(crate) fn join(
        &mut self,
        left: &Arc<LogicalPlan>,
        right: &Arc<LogicalPlan>,
        kind: JoinKind,
        condition: &JoinCondition,
        demand: Option<HashSet<AttrId>>,
    ) -> Result<Planned> {
        // Taken first: every path below either uses it or drops it.
        let request = self.take_request(left, right);
        let on = match condition {
            JoinCondition::On(e) => Some(e),
            JoinCondition::None => None,
            _ => return Err(unsupported("JOIN ... USING in physical plans")),
        };
        if let Some(on) = on
            && super::python_udf::has_python_udf(on)
        {
            return self.join_with_python_udfs(left, right, kind, on);
        }
        let hints = (self.side_hint(left), self.side_hint(right));
        // Each side is asked for what the parent reads plus what the condition reads (study 38
        // lever A). The other side's ids in it can only keep a column here (a superset of what is
        // read), never drop one.
        let demand = match on {
            Some(on) => super::build::with_columns_of(demand, on),
            None => demand,
        };
        self.demand.clone_from(&demand);
        let planned_left = self.plan(left)?;
        self.demand = demand;
        let planned = (planned_left, self.plan(right)?);
        self.join_planned((left, right), planned, hints, kind, on, request)
    }

    /// [`Self::join`] over inputs already planned: `logical` are the inputs
    /// as written (their statistics decide the build side), `planned` what
    /// they were planned to (a side may hold more columns than its logical
    /// input, such as a `PythonEval`'s), `hints` their join hints, `request`
    /// what the consumer above may compute on the build side (S4'; `None`
    /// drops it, which is always safe).
    pub(super) fn join_planned(
        &mut self,
        logical: (&Arc<LogicalPlan>, &Arc<LogicalPlan>),
        planned: (Planned, Planned),
        hints: (Option<JoinStrategy>, Option<JoinStrategy>),
        kind: JoinKind,
        on: Option<&Arc<Expr>>,
        request: Option<Request>,
    ) -> Result<Planned> {
        let logical = (Arc::clone(logical.0), Arc::clone(logical.1));
        match (reads_stream(&planned.0.node), reads_stream(&planned.1.node)) {
            (true, true) => {
                return self.stream_join((&logical.0, &logical.1), planned, kind, on);
            }
            (false, false) => {}
            (stream_left, _) => {
                let table = if stream_left { &logical.1 } else { &logical.0 };
                return self.stream_static_join(planned, table, stream_left, kind, on);
            }
        }
        let (left, right) = planned;
        let left_ids: HashSet<AttrId> = left.layout.iter().copied().collect();
        let right_ids: HashSet<AttrId> = right.layout.iter().copied().collect();
        let mut conjuncts = Vec::new();
        if let Some(on) = on {
            split_and(on, &mut conjuncts);
        }
        let JoinKeys {
            mut keys,
            residual,
            null_aware,
        } = join_keys(kind, &conjuncts, &left_ids, &right_ids);
        let choice = self.strategy(kind, hints, !keys.is_empty());
        if choice.cartesian {
            // `SHUFFLE_REPLICATE_NL`: every pair of rows, the whole
            // condition as the filter.
            return self.nested_loop(&logical.1, left, right, JoinType::Inner, kind, &conjuncts);
        }
        // A join without an equality key is a nested loop. Without a hint
        // it builds the smaller input of an inner, cross or full join, as
        // Spark's `JoinSelection` (`getSmallerSide`: the right input unless
        // it is estimated larger than the left; design P2-T052b §2.2).
        let smaller_left = keys.is_empty()
            && choice.distribution.is_none()
            && matches!(
                kind,
                JoinKind::Inner | JoinKind::Cross | JoinKind::FullOuter
            )
            && self.input_stats(&logical.1, &right.schema).bytes
                > self.input_stats(&logical.0, &left.schema).bytes;
        // The build side: right, else left (a right outer join is a left
        // outer join with the sides swapped).
        let build_left = (choice.build_left && kind != JoinKind::Single)
            || kind == JoinKind::RightOuter
            || smaller_left;
        let join_type = match kind {
            JoinKind::LeftOuter | JoinKind::RightOuter | JoinKind::Single => JoinType::LeftOuter,
            JoinKind::FullOuter => JoinType::FullOuter,
            JoinKind::LeftSemi => JoinType::LeftSemi,
            JoinKind::LeftAnti if null_aware => JoinType::NullAwareAnti,
            JoinKind::LeftAnti => JoinType::LeftAnti,
            JoinKind::Existence(_) => JoinType::Existence,
            _ => JoinType::Inner,
        };
        let (probe, build) = if build_left {
            for k in &mut keys {
                std::mem::swap(&mut k.0, &mut k.1);
            }
            (right, left)
        } else {
            (left, right)
        };
        if keys.is_empty() {
            let b_plan = if build_left { &logical.0 } else { &logical.1 };
            return self.nested_loop(b_plan, probe, build, join_type, kind, &residual);
        }
        let probe_exprs: Vec<Arc<Expr>> = keys.iter().map(|k| Arc::clone(&k.0)).collect();
        let build_exprs: Vec<Arc<Expr>> = keys.iter().map(|k| Arc::clone(&k.1)).collect();
        // What the consumer above may compute on the build side (S4').
        let (build, computed) = if kind == JoinKind::Inner {
            let built = if build_left { &logical.0 } else { &logical.1 };
            let fixed: Vec<&Expr> = build_exprs
                .iter()
                .map(AsRef::as_ref)
                .chain(residual.iter().copied())
                .collect();
            self.project_build(request, built, build, &fixed)?
        } else {
            (build, None)
        };
        let (probe, probe_keys) = self.with_columns(probe, &probe_exprs)?;
        let (build, build_keys) = self.with_columns(build, &build_exprs)?;
        // Keys of one Spark `STRING`/`BINARY` in different Arrow encodings
        // (a `Utf8` column joined to a `Utf8View` one) meet in the canonical
        // carrier: the executor rejects mixed key types, and its row
        // encoder needs one type per key. Keys of different Spark types are
        // left for the join builder to reject as before.
        let (probe, probe_keys, build, build_keys) =
            self.unify_join_keys(probe, probe_keys, build, build_keys)?;
        let (probe_plan, build_plan) = if build_left {
            (&logical.1, &logical.0)
        } else {
            (&logical.0, &logical.1)
        };
        let build_rows = self.estimated_rows(build_plan);
        // A `MERGE` hint or the forced strategy, on keys Spark would sort.
        let forced = choice.distribution.is_none()
            && self
                .cx
                .config
                .get(&krishiv_common::config::EXEC_JOIN_STRATEGY)
                .is_some_and(|v| v.as_str() == Some("sortMerge"));
        let merge = (choice.merge || forced)
            && merge_join_supported(&build.schema, &probe.schema, &probe_keys, join_type);
        // A `Single` join is a scalar subquery's single-match join;
        // orientation refuses to flip one.
        let single_match = kind == JoinKind::Single;
        // Which side the statistics say to build (design P2-T166): a semi,
        // anti or left outer join whose right input is much larger builds
        // its left input instead, as a right semi, right anti or right
        // outer join. A hint keeps Spark's side. The planner plans batch
        // queries only (unweighted rows): the right joins refuse weighted
        // inputs, so an incremental (IVM) planning mode must not flip.
        let build_side = self
            .cx
            .config
            .get(&krishiv_common::config::EXEC_JOIN_BUILD_SIDE)
            .and_then(krishiv_common::config::ConfigValue::as_bool)
            .unwrap_or(true);
        let broadcast_max = broadcast_max_bytes(&self.cx.config);
        let preferred = if choice.distribution.is_none() && build_side && !merge {
            let probe_stats = self.input_stats(probe_plan, &probe.schema);
            let build_stats = self.input_stats(build_plan, &build.schema);
            let other = orient(
                join_type,
                single_match,
                &probe_stats,
                &build_stats,
                broadcast_max,
            );
            let flips = other != join_type
                || (join_type == JoinType::FullOuter
                    && builds_left(&probe_stats, &build_stats, broadcast_max));
            flips.then_some((other, probe_stats, build_stats))
        } else {
            None
        };
        let (probe, probe_keys, probe_exprs, build, build_keys, build_exprs, build_rows, join_type) =
            match &preferred {
                Some((other, ..)) => (
                    build,
                    build_keys,
                    build_exprs,
                    probe,
                    probe_keys,
                    probe_exprs,
                    self.estimated_rows(probe_plan),
                    *other,
                ),
                None => (
                    probe,
                    probe_keys,
                    probe_exprs,
                    build,
                    build_keys,
                    build_exprs,
                    build_rows,
                    join_type,
                ),
            };
        // A hint decides, else the build's estimated size. The null-aware
        // anti join reads whether the whole build has a NULL key, so its
        // build is always broadcast. An existence join reads only the build
        // rows with the probe row's key (its `exists` is never NULL), so,
        // like the other equi-joins, it is broadcast or partitioned by size.
        let distribution = if join_type == JoinType::NullAwareAnti {
            JoinDistribution::Broadcast
        } else if merge || join_type.builds_preserved() {
            // A build whose rows the join returns is never broadcast: each
            // copy would return them (design P2-T174 decision 3).
            JoinDistribution::Partitioned
        } else {
            choice.distribution.unwrap_or(
                if broadcast_max
                    .is_some_and(|max| estimated_bytes(build_rows, &build.schema) <= max)
                {
                    JoinDistribution::Broadcast
                } else {
                    JoinDistribution::Partitioned
                },
            )
        };
        let (probe, build) = match distribution {
            JoinDistribution::Broadcast => {
                let build = self.require(build, Distribution::Broadcast)?;
                (probe, build)
            }
            JoinDistribution::Partitioned => {
                self.co_partition(probe, &probe_keys, build, &build_keys)?
            }
        };
        let filter = residual_of(&probe, &build, &residual);
        let null_safe = keys.iter().map(|k| k.2).collect();
        // Inner, left semi and the right joins drop unmatched probe rows
        // (a right join returns build rows by their matches, and a probe
        // row that matches nothing marks nothing): the build publishes
        // runtime filters to the probe side's scans.
        let mut published = Vec::new();
        let mut runtime_filters = Vec::new();
        let mut gaps = Vec::new();
        // `GroupKeyCode`'s encoding join (design P2b D2 section 2.3): a
        // dimension joined by `<=>` on its keys with their numbered
        // dictionary, which holds every key tuple the dimension has, so a
        // filter would drop nothing and cost a probe per row.
        let encodes = !keys.is_empty()
            && keys.iter().all(|k| k.2)
            && (krishiv_optimizer::is_group_code_dictionary(&logical.0)
                || krishiv_optimizer::is_group_code_dictionary(&logical.1));
        if join_type.drops_unmatched_probe() && !merge && !encodes {
            let key_types: Vec<_> = probe_keys
                .iter()
                .map(|&k| probe.schema.field(k).data_type().clone())
                .collect();
            // Spark's dynamic partition pruning (VS-1 note §4 item 2 (a)):
            // only for a hinted broadcast, so the sides are not flipped.
            let dpp_join = preferred.is_none()
                && distribution == JoinDistribution::Broadcast
                && spark_dpp_join(&self.cx.config, &choice, kind, build_left, build_plan);
            let dpp: Vec<bool> = keys.iter().map(|k| dpp_join && !k.2).collect();
            let mut rf = self.runtime_filters(
                &probe,
                (&probe_exprs, &dpp),
                &key_types,
                &build.node,
                (build_rows, distribution == JoinDistribution::Partitioned),
            );
            // Bounds from the comparison conjuncts (design P3-0.3.1 D2).
            self.residual_bounds(
                (&probe, &build),
                (&probe_exprs, &residual),
                build_rows,
                &mut rf,
            );
            published = rf.explain;
            runtime_filters = rf.filters;
            gaps = rf.gaps;
        }
        let mut layout = probe.layout.clone();
        let mut sites = probe.sites.clone();
        if matches!(
            join_type,
            JoinType::Inner | JoinType::LeftOuter | JoinType::RightOuter | JoinType::FullOuter
        ) {
            layout.extend(&build.layout);
        }
        if matches!(join_type, JoinType::RightSemi | JoinType::RightAnti) {
            layout.clone_from(&build.layout);
        }
        if let JoinKind::Existence(id) = kind {
            layout.push(id);
        }
        if join_type == JoinType::Inner {
            sites.extend(build.sites.iter().cloned());
            if self.rf.predicate_transfer {
                self.transfer.record(
                    (&probe, &probe_exprs),
                    (&build, &build_exprs),
                    keys.iter().map(|k| k.2),
                );
            }
            if self.rf.equated_sites {
                for s in
                    super::runtime_filter::equated_sites(&probe, &probe_exprs, &build, &build_exprs)
                {
                    // One site per (column, scan column): a key equated
                    // twice targets its scan once (review NIT-3).
                    if !sites
                        .iter()
                        .any(|t| t.attr == s.attr && t.scan == s.scan && t.column == s.column)
                    {
                        sites.push(s);
                    }
                }
            }
        }
        if join_type.builds_preserved() {
            // The rows the join returns are build rows (a right outer
            // join's probe columns may be NULL).
            sites.clone_from(&build.sites);
        }
        if join_type == JoinType::FullOuter {
            // Neither side may be filtered at its scan.
            sites.clear();
        }
        // Rows stay where the probe placed them (the build for the joins
        // that return build rows); an inner join's matched rows are
        // equally placed by the build's keys.
        let placement = match (distribution, join_type) {
            (JoinDistribution::Partitioned, JoinType::Inner) => {
                probe.placement.clone().union(build.placement.clone())
            }
            // Either side's key may be NULL in a row of the other: nothing
            // is placed by a key.
            (_, JoinType::FullOuter) => Placement::Unknown,
            (_, t) if t.builds_preserved() => build.placement.clone(),
            _ => probe.placement.clone(),
        }
        .restrict(&layout);
        let mut detail = format!(
            "{join_type:?}, [{}] = [{}]",
            text(&probe_exprs),
            text(&build_exprs)
        );
        if !residual.is_empty() {
            let r: Vec<String> = residual.iter().map(ToString::to_string).collect();
            detail.push_str(&format!(", residual: {}", r.join(" AND ")));
        }
        for p in published {
            detail.push_str(&format!(", {p}"));
        }
        if let Some(c) = &computed {
            detail.push_str(&format!(", {c}"));
        }
        if let Some((_, probe_stats, build_stats)) = preferred {
            // The statistics that chose to build the left input, labelled
            // by the logical inputs: `probe_stats` is the left input's and
            // `build_stats` the right one's (taken before the swap).
            detail.push_str(&format!(
                ", builds left (left: {}; right: {})",
                probe_stats.describe(),
                build_stats.describe()
            ));
        }
        let (probe_schema, build_schema) = (Arc::clone(&probe.schema), Arc::clone(&build.schema));
        // The plans `probe` and `build` came from (the sides may have swapped).
        let (p_plan, b_plan) = if preferred.is_some() {
            (build_plan, probe_plan)
        } else {
            (probe_plan, build_plan)
        };
        // A sort-merge join sorts both inputs; each sort holds its input's rows.
        let sort_memories = merge.then(|| {
            [
                self.sort_memory(p_plan, &probe, &probe_keys),
                self.sort_memory(b_plan, &build, &build_keys),
            ]
        });
        let facts = {
            let config = crate::context::ExecConfig::from_config(&self.cx.config);
            let memory = if merge {
                self.merge_join_memory(b_plan, &config)
            } else {
                let payload = join_type.needs_payload(filter.is_some());
                self.hash_build_memory(b_plan, &build, &build_keys, payload, &config)
            };
            NodeFacts {
                inputs: vec![
                    self.input_facts(p_plan, &probe.explain),
                    self.input_facts(b_plan, &build.explain),
                ],
                filter_gaps: gaps,
                memory: Some(memory),
                ..NodeFacts::default()
            }
        };
        if let Some([probe_sort, build_sort]) = sort_memories {
            let plan = SortMergeJoinPlan {
                probe: Box::new(probe.node),
                build: Box::new(build.node),
                join_type,
                probe_keys,
                build_keys,
                null_safe,
                residual: filter,
                single_match,
                as_of: None,
            };
            // Validates the join and gives its schema.
            let schema =
                sort_merge_join(&probe_schema, &build_schema, &plan, &self.env, None)?.schema();
            // The sorts belong to the join; `EXPLAIN` shows them as Spark does.
            let sorted = |input, keys: &[Arc<Expr>], memory| {
                ExplainNode::new("Sort", format!("[{}]", text(keys)), vec![input]).with_facts(
                    NodeFacts {
                        memory: Some(memory),
                        ..NodeFacts::default()
                    },
                )
            };
            let inputs = vec![
                sorted(probe.explain, &probe_exprs, probe_sort),
                sorted(build.explain, &build_exprs, build_sort),
            ];
            return Ok(Planned {
                ordering: Vec::new(),
                schema,
                node: PhysNode::SortMergeJoin(plan),
                layout,
                explain: ExplainNode::new("SortMergeJoin", detail, inputs).with_facts(facts),
                sites,
                placement,
            });
        }
        let mut probe = probe;
        let fused = self.fuse_probe_filter(&mut probe, &probe_exprs, &residual);
        let select = fused.map(|(select, predicate)| {
            detail.push_str(&format!(", probe filter: {predicate}"));
            select
        });
        let plan = HashJoinPlan {
            probe: Box::new(probe.node),
            build: Box::new(build.node),
            join_type,
            probe_keys,
            build_keys,
            null_safe,
            residual: filter,
            single_match,
            distinct_build: false,
            runtime_filters,
            distribution,
            select: None,
        };
        // Validates the join and gives its schema, over placeholder cells.
        let schema = hash_join(
            &probe_schema,
            &build_schema,
            &plan,
            &self.env,
            None,
            &self.placeholder_values(plan.runtime_filters.iter().map(|f| f.id))?,
            Producer::default(),
        )?
        .schema();
        // Validated without the selection: the probe's input is now the
        // fused filter's, whose columns the probe reads as `probe_schema`.
        let plan = HashJoinPlan { select, ..plan };
        Ok(Planned {
            ordering: Vec::new(),
            schema,
            node: PhysNode::HashJoin(plan),
            layout,
            explain: ExplainNode::new("HashJoin", detail, vec![probe.explain, build.explain])
                .with_facts(facts),
            sites,
            placement,
        })
    }
}

/// An equality of a join: the left side's expression, the right side's, and whether it is null-safe.
pub(super) type JoinKey = (Arc<Expr>, Arc<Expr>, bool);

/// The conjuncts of a join's condition, told apart.
pub(super) struct JoinKeys<'a> {
    pub(super) keys: Vec<JoinKey>,
    /// What is checked on each pair of rows with equal keys.
    pub(super) residual: Vec<&'a Expr>,
    /// The one key is `NOT IN`'s: the join is the null-aware anti join.
    pub(super) null_aware: bool,
}

/// The keys of a join of `kind` on `conjuncts`, whose inputs have the columns `left_ids` and `right_ids`.
pub(super) fn join_keys<'a>(
    kind: JoinKind,
    conjuncts: &[&'a Expr],
    left_ids: &HashSet<AttrId>,
    right_ids: &HashSet<AttrId>,
) -> JoinKeys<'a> {
    let mut keys: Vec<JoinKey> = Vec::new();
    let mut residual: Vec<&'a Expr> = Vec::new();
    let mut null_aware = false;
    if kind == JoinKind::LeftAnti
        && let &[only] = conjuncts
        && let Some((l, r)) = null_aware_key(only)
        && let Some((p, b)) = sides(l, r, left_ids, right_ids)
    {
        null_aware = true;
        keys.push((p, b, false));
    } else {
        for &c in conjuncts {
            let key = equality(c).and_then(|(l, r, null_safe)| {
                sides(l, r, left_ids, right_ids).map(|(p, b)| (p, b, null_safe))
            });
            match key {
                Some(k) => keys.push(k),
                None => residual.push(c),
            }
        }
        if keys.is_empty() {
            // `(k = x AND ...) OR (k = x AND ...)` (TPC-H Q19): an
            // equality every disjunct holds is a key; the disjunction
            // stays as the residual.
            for c in &residual {
                for e in common_equalities(c) {
                    if let Some((l, r, null_safe)) = equality(e)
                        && let Some((p, b)) = sides(l, r, left_ids, right_ids)
                    {
                        keys.push((p, b, null_safe));
                    }
                }
            }
        }
    }
    JoinKeys {
        keys,
        residual,
        null_aware,
    }
}

/// The conjuncts `residual` over probe then build columns.
pub(super) fn residual_of(
    probe: &Planned,
    build: &Planned,
    residual: &[&Expr],
) -> Option<Residual> {
    if residual.is_empty() {
        return None;
    }
    Some(Residual {
        layout: probe.layout.iter().chain(&build.layout).copied().collect(),
        conjuncts: residual.iter().map(|c| Arc::new((*c).clone())).collect(),
    })
}

/// The tables without statistics that the scans under `node` read.
fn tables_without_stats(node: &ExplainNode, out: &mut Vec<String>) {
    if let Some(f) = &node.facts {
        for t in &f.tables_without_stats {
            if !out.contains(t) {
                out.push(t.clone());
            }
        }
    }
    for c in &node.children {
        tables_without_stats(c, out);
    }
}

impl Planner<'_> {
    /// What the advisor keeps of one join input planned from `plan` and printed as `explain`.
    fn input_facts(&self, plan: &Arc<LogicalPlan>, explain: &ExplainNode) -> InputFacts {
        let mut tables = Vec::new();
        tables_without_stats(explain, &mut tables);
        InputFacts {
            estimated_rows: self.estimated_rows(plan),
            statistics: self.has_statistics(plan),
            tables_without_stats: tables,
        }
    }

    /// The statistics of a join input planned as `schema` from `plan`.
    fn input_stats(&self, plan: &Arc<LogicalPlan>, schema: &arrow_schema::Schema) -> InputStats {
        let rows = self.estimated_rows(plan);
        let source = if self.has_statistics(plan) {
            StatsSource::Statistics
        } else {
            StatsSource::Default
        };
        InputStats {
            rows,
            bytes: estimated_bytes(rows, schema),
            source,
        }
    }

    /// A join without an equality conjunct: a nested-loop join building
    /// `build`, planned from `b_plan`.
    fn nested_loop(
        &mut self,
        b_plan: &LogicalPlan,
        probe: Planned,
        build: Planned,
        join_type: JoinType,
        kind: JoinKind,
        residual: &[&Expr],
    ) -> Result<Planned> {
        // The nested loop has no at-most-one-row check.
        if kind == JoinKind::Single {
            return Err(unsupported("a scalar subquery join without equality keys"));
        }
        // Every probe row meets every build row: the build is broadcast.
        let build = self.require(build, Distribution::Broadcast)?;
        let filter = residual_of(&probe, &build, residual);
        let mut layout = probe.layout.clone();
        let mut sites = probe.sites.clone();
        if matches!(
            join_type,
            JoinType::Inner | JoinType::LeftOuter | JoinType::FullOuter
        ) {
            layout.extend(&build.layout);
        }
        if let JoinKind::Existence(id) = kind {
            layout.push(id);
        }
        if join_type == JoinType::Inner {
            sites.extend(build.sites.iter().cloned());
        }
        if join_type == JoinType::FullOuter {
            // Neither side may be filtered at its scan.
            sites.clear();
        }
        let r: Vec<String> = residual.iter().map(ToString::to_string).collect();
        let detail = if r.is_empty() {
            format!("{join_type:?}")
        } else {
            format!("{join_type:?}, {}", r.join(" AND "))
        };
        // Rows stay where the probe placed them; the build rows of a join
        // that returns them come out of whichever driver (or, split across
        // tasks, whichever stage) emits them.
        let placement = if join_type.builds_preserved() {
            Placement::Unknown
        } else {
            probe.placement.clone().restrict(&layout)
        };
        let (probe_schema, build_schema) = (Arc::clone(&probe.schema), Arc::clone(&build.schema));
        let memory = self.nested_loop_memory(b_plan, &build, join_type);
        let plan = NestedLoopPlan {
            probe: Box::new(probe.node),
            build: Box::new(build.node),
            join_type,
            residual: filter,
            marks: None,
            probe_schema: join_type
                .builds_preserved()
                .then(|| Arc::clone(&probe_schema)),
        };
        let schema =
            nested_loop_join(&probe_schema, &build_schema, &plan, &self.env, None, None)?.schema();
        Ok(Planned {
            ordering: Vec::new(),
            schema,
            node: PhysNode::NestedLoopJoin(plan),
            layout,
            explain: ExplainNode::new("NestedLoopJoin", detail, vec![probe.explain, build.explain])
                .with_facts(NodeFacts {
                    memory: Some(memory),
                    ..NodeFacts::default()
                }),
            placement,
            sites,
        })
    }

    /// Each key pair's two columns in the canonical carrier of their Spark
    /// type where the sides store one Spark `STRING`/`BINARY` in different
    /// Arrow encodings: the side already there is kept, the other is
    /// projected through an ANSI cast. Pairs of equal or of different Spark
    /// types are untouched (the join builder rejects the latter as before).
    pub(super) fn unify_join_keys(
        &mut self,
        mut probe: Planned,
        mut probe_keys: Vec<usize>,
        mut build: Planned,
        mut build_keys: Vec<usize>,
    ) -> Result<(Planned, Vec<usize>, Planned, Vec<usize>)> {
        for i in 0..probe_keys.len() {
            let pt = probe
                .schema
                .fields()
                .get(probe_keys[i])
                .map(|f| f.data_type().clone())
                .ok_or_else(|| internal("join key out of range"))?;
            let bt = build
                .schema
                .fields()
                .get(build_keys[i])
                .map(|f| f.data_type().clone())
                .ok_or_else(|| internal("join key out of range"))?;
            if pt == bt {
                continue;
            }
            let (Some(a), Some(b)) = (canonical_carrier(&pt), canonical_carrier(&bt)) else {
                continue;
            };
            if a != b {
                continue;
            }
            if pt != a {
                let (p, k) = self.recast_key(probe, probe_keys[i], &a)?;
                probe = p;
                probe_keys[i] = k;
            }
            if bt != a {
                let (b, k) = self.recast_key(build, build_keys[i], &a)?;
                build = b;
                build_keys[i] = k;
            }
        }
        Ok((probe, probe_keys, build, build_keys))
    }

    /// `input` with key column `key` projected through an ANSI cast to the
    /// canonical carrier `to` of its Spark type, and the new column. The
    /// cast is over the key column itself, so runtime-filter sites still
    /// resolve through it to the scan's column.
    pub(super) fn recast_key(
        &mut self,
        input: Planned,
        key: usize,
        to: &ArrowType,
    ) -> Result<(Planned, usize)> {
        let field = input
            .schema
            .fields()
            .get(key)
            .ok_or_else(|| internal("join key out of range"))?;
        let stored = field.data_type().clone();
        let spark = krishiv_types::DataType::from_arrow(&stored)
            .map_err(|e| internal(&format!("a join key of unexpected type: {e}")))?;
        let target = krishiv_types::DataType::from_arrow(to)
            .map_err(|e| internal(&format!("a join key of unexpected type: {e}")))?;
        let attr = input
            .layout
            .get(key)
            .copied()
            .ok_or_else(|| internal("join key out of range"))?;
        let column = Expr::new(ExprNode::Resolved(ResolvedExpr::Column(BoundColumn {
            id: attr,
            name: field.name().clone(),
            data_type: spark,
            nullable: field.is_nullable(),
        })));
        let cast = Arc::new(Expr::new(ExprNode::Cast {
            expr: Arc::new(column),
            to: target,
            mode: CastMode::Ansi,
        }));
        let (planned, columns) = self.with_columns(input, &[cast])?;
        let key = columns
            .first()
            .copied()
            .ok_or_else(|| internal("key arity"))?;
        Ok((planned, key))
    }
}

/// What the hints decided for one join.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Choice {
    /// Build the left input (an inner join), else the right.
    pub(crate) build_left: bool,
    /// A nested loop over every pair of rows (`SHUFFLE_REPLICATE_NL`).
    pub(crate) cartesian: bool,
    /// The distribution a hint asks for (`BROADCAST`; `SHUFFLE_HASH` and
    /// `MERGE`, Spark's shuffled joins).
    pub(crate) distribution: Option<JoinDistribution>,
    /// A `MERGE` hint: a sort-merge join if the keys can be ordered, a
    /// partitioned hash join otherwise (Spark falls through silently).
    pub(crate) merge: bool,
    /// A `BROADCAST` hint that picked its side alone: one side hinted (or
    /// only one Spark can build). With both hinted Spark picks by size, so
    /// whether it broadcasts the same side is not known here (VS-1 note §4
    /// item 2: no dynamic partition pruning mark).
    pub(crate) broadcast_hint_alone: bool,
}

/// Whether Spark plans dynamic partition pruning of this join's probe side
/// (`PartitionPruning.prune`, Spark v4.3.0, with the reused broadcast
/// `PlanDynamicPruningFilters` keeps), for its `EqualTo` keys on partition
/// columns: `spark.sql.optimizer.dynamicPartitionPruning.enabled`,
/// `...reuseBroadcastOnly` and `spark.sql.exchange.reuse` all on; the build
/// broadcast by a `BROADCAST` hint on its side alone (a broadcast chosen by
/// size depends on Spark's statistics, so it is not marked: a named
/// divergence); an inner join, or a left semi join building its right
/// input (`canPruneLeft`/`canPruneRight`); and a likely selective filter
/// in the build (`hasSelectivePredicate`). The caller checks the
/// distribution and the keys.
fn spark_dpp_join(
    config: &Config,
    choice: &Choice,
    kind: JoinKind,
    build_left: bool,
    build: &LogicalPlan,
) -> bool {
    use krishiv_common::config::{DPP_ENABLED, DPP_REUSE_BROADCAST_ONLY, EXCHANGE_REUSE};
    let on = |e| config.get(e).and_then(ConfigValue::as_bool).unwrap_or(true);
    on(&DPP_ENABLED)
        && on(&DPP_REUSE_BROADCAST_ONLY)
        && on(&EXCHANGE_REUSE)
        && choice.broadcast_hint_alone
        && (kind == JoinKind::Inner || (kind == JoinKind::LeftSemi && !build_left))
        && krishiv_optimizer::has_selective_predicate(build)
}

/// The largest estimated build a hash join broadcasts without a hint:
/// `spark.sql.autoBroadcastJoinThreshold` (10 MiB by default), `None` when
/// it is negative, which turns broadcasting by size off (Spark's
/// `canBroadcastBySize`). A hint still broadcasts.
pub(crate) fn broadcast_max_bytes(config: &Config) -> Option<f64> {
    let max = config
        .get(&AUTO_BROADCAST_JOIN_THRESHOLD)
        .and_then(ConfigValue::as_int)
        .unwrap_or(10 << 20);
    #[expect(clippy::cast_precision_loss, reason = "compared with an estimate")]
    (max >= 0).then_some(max as f64)
}

/// The estimated bytes of `rows` rows of `schema`, after Spark's size
/// estimate: 8 bytes per row plus each column's default size.
pub(crate) fn estimated_bytes(rows: f64, schema: &arrow_schema::Schema) -> f64 {
    let width: u64 = schema
        .fields()
        .iter()
        .map(|f| default_size(f.data_type()))
        .fold(8, u64::saturating_add);
    #[expect(clippy::cast_precision_loss, reason = "an estimate")]
    let width = width as f64;
    rows * width
}

/// Spark's `DataType.defaultSize` (Spark 4.0 source) for the Arrow
/// carriers of Spark's types.
pub(super) fn default_size(t: &arrow_schema::DataType) -> u64 {
    use arrow_schema::DataType as T;
    match t {
        T::Null | T::Boolean | T::Int8 => 1,
        T::Int16 => 2,
        T::Int32 | T::Float32 | T::Date32 => 4,
        T::Decimal128(p, _) | T::Decimal256(p, _) if *p > 18 => 16,
        T::Utf8 | T::LargeUtf8 | T::Utf8View => 20,
        T::Binary | T::LargeBinary | T::BinaryView => 100,
        T::List(f) | T::LargeList(f) | T::Map(f, _) => default_size(f.data_type()),
        T::Struct(fs) => fs
            .iter()
            .map(|f| default_size(f.data_type()))
            .fold(0, u64::saturating_add),
        T::Dictionary(_, v) => default_size(v),
        // Int64, Float64, timestamps, decimals of up to 18 digits.
        _ => 8,
    }
}

/// Spark's `JoinType.sql`.
fn kind_sql(kind: JoinKind) -> &'static str {
    match kind {
        JoinKind::LeftOuter => "LEFT OUTER",
        JoinKind::Single => "SINGLE",
        JoinKind::RightOuter => "RIGHT OUTER",
        JoinKind::FullOuter => "FULL OUTER",
        JoinKind::LeftSemi => "LEFT SEMI",
        JoinKind::LeftAnti => "LEFT ANTI",
        JoinKind::Existence(_) => "EXISTENCE",
        _ => "INNER",
    }
}

/// The sides this planner can build: the right of every join it runs, the
/// left of an inner or right outer join.
fn can_build(left: bool, kind: JoinKind) -> bool {
    if left {
        matches!(
            kind,
            JoinKind::Inner | JoinKind::Cross | JoinKind::RightOuter
        )
    } else {
        !matches!(kind, JoinKind::RightOuter | JoinKind::FullOuter)
    }
}

/// The sides Spark's shuffled hash join builds.
fn spark_shuffle_hash(left: bool, kind: JoinKind) -> bool {
    !left
        || !matches!(
            kind,
            JoinKind::LeftSemi | JoinKind::LeftAnti | JoinKind::Existence(_)
        )
}

impl Planner<'_> {
    /// The strategy hint of one join side: the first hint above its
    /// relation through single-input nodes (Spark's `EliminateResolvedHint`),
    /// a later different one overridden. The hints seen are consumed.
    pub(super) fn side_hint(&mut self, p: &Arc<LogicalPlan>) -> Option<JoinStrategy> {
        let mut found: Option<JoinStrategy> = None;
        let mut cur = p;
        loop {
            match &cur.node {
                PlanNode::JoinHint { input, strategy } => {
                    self.consumed_hints.insert(Arc::as_ptr(cur) as usize);
                    match found {
                        None => found = Some(*strategy),
                        Some(f) if f != *strategy => self.warnings.push(format!(
                            "Hint (strategy={}) is overridden by another hint and will not take effect.",
                            strategy.name()
                        )),
                        Some(_) => {}
                    }
                    cur = input;
                }
                PlanNode::Project { input, .. }
                | PlanNode::Filter { input, .. }
                | PlanNode::Aggregate { input, .. }
                | PlanNode::Sort { input, .. }
                | PlanNode::Repartition { input, .. }
                | PlanNode::Limit { input, .. }
                | PlanNode::Offset { input, .. }
                | PlanNode::SubqueryAlias { input, .. }
                | PlanNode::Shift { input, .. } => cur = input,
                _ => return found,
            }
        }
    }

    /// Spark's `JoinSelection` over the hints of the two sides, in its
    /// order: `BROADCAST`, `MERGE`, `SHUFFLE_HASH`, `SHUFFLE_REPLICATE_NL`.
    pub(crate) fn strategy(
        &mut self,
        kind: JoinKind,
        (left, right): (Option<JoinStrategy>, Option<JoinStrategy>),
        equi: bool,
    ) -> Choice {
        let mut choice = Choice::default();
        let hinted = |s: JoinStrategy| (left == Some(s), right == Some(s));
        let warn = |this: &mut Self, s: JoinStrategy, why: String| {
            this.warnings.push(format!(
                "Hint (strategy={}) is not supported in the query: {why}",
                s.name()
            ));
        };
        let build = |side_left: bool| if side_left { "left" } else { "right" };
        // BROADCAST: Spark builds what this planner can (a nested loop
        // builds either side in Spark).
        let (bl, br) = hinted(JoinStrategy::Broadcast);
        if bl || br {
            let spark = |l: bool| !equi || can_build(l, kind);
            let (sl, sr) = (bl && spark(true), br && spark(false));
            if sl || sr {
                let want_left = sl && !sr;
                if can_build(want_left, kind) {
                    choice.build_left = want_left;
                    choice.distribution = Some(JoinDistribution::Broadcast);
                    choice.broadcast_hint_alone = sl != sr;
                } else {
                    let why = format!(
                        "build {} for {} join (a single-node nested-loop join cannot).",
                        build(want_left),
                        kind_sql(kind)
                    );
                    warn(self, JoinStrategy::Broadcast, why);
                }
                return choice;
            }
            for (on, l) in [(bl, true), (br, false)] {
                if on {
                    let why = format!("build {} for {} join.", build(l), kind_sql(kind));
                    warn(self, JoinStrategy::Broadcast, why);
                }
            }
        }
        if !equi {
            // Already a nested loop; Spark ignores the other hints here.
            return choice;
        }
        let (ml, mr) = hinted(JoinStrategy::ShuffleMerge);
        if ml || mr {
            choice.merge = true;
            choice.distribution = Some(JoinDistribution::Partitioned);
            return choice;
        }
        let (hl, hr) = hinted(JoinStrategy::ShuffleHash);
        if hl || hr {
            let (sl, sr) = (
                hl && spark_shuffle_hash(true, kind),
                hr && spark_shuffle_hash(false, kind),
            );
            if sl || sr {
                let want_left = sl && !sr;
                if can_build(want_left, kind) {
                    choice.build_left = want_left;
                    choice.distribution = Some(JoinDistribution::Partitioned);
                } else {
                    let why = format!(
                        "build {} for {} join (a single-node hash join cannot).",
                        build(want_left),
                        kind_sql(kind)
                    );
                    warn(self, JoinStrategy::ShuffleHash, why);
                }
                return choice;
            }
            for (on, l) in [(hl, true), (hr, false)] {
                if on {
                    let why = format!("build {} for {} join.", build(l), kind_sql(kind));
                    warn(self, JoinStrategy::ShuffleHash, why);
                }
            }
        }
        let (nl, nr) = hinted(JoinStrategy::ShuffleReplicateNl);
        choice.cartesian = (nl || nr) && matches!(kind, JoinKind::Inner | JoinKind::Cross);
        choice
    }
}

fn text(exprs: &[Arc<Expr>]) -> String {
    exprs
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

pub(super) fn builtin(e: &Expr) -> Option<(Builtin, &[Arc<Expr>])> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Function(ResolvedFunction {
            id: FunctionId::Builtin(b),
            args,
            ..
        })) => Some((*b, args.as_slice())),
        _ => None,
    }
}

/// The conjuncts of `e`, shared.
pub(super) fn conjuncts_of(e: &Arc<Expr>, out: &mut Vec<Arc<Expr>>) {
    match builtin(e) {
        Some((Builtin::And, [l, r])) => {
            conjuncts_of(l, out);
            conjuncts_of(r, out);
        }
        _ => out.push(Arc::clone(e)),
    }
}

pub(super) fn split_and<'a>(e: &'a Expr, out: &mut Vec<&'a Expr>) {
    match builtin(e) {
        Some((Builtin::And, [l, r])) => {
            split_and(l, out);
            split_and(r, out);
        }
        _ => out.push(e),
    }
}

/// The conjuncts every disjunct of `e` has (compared by their text).
fn common_equalities(e: &Expr) -> Vec<&Expr> {
    let mut disjuncts = Vec::new();
    split_or(e, &mut disjuncts);
    let Some((first, rest)) = disjuncts.split_first() else {
        return Vec::new();
    };
    if rest.is_empty() {
        return Vec::new();
    }
    let mut common = Vec::new();
    split_and(first, &mut common);
    common.retain(|c| {
        let text = c.to_string();
        rest.iter().all(|d| {
            let mut cs = Vec::new();
            split_and(d, &mut cs);
            cs.iter().any(|x| x.to_string() == text)
        })
    });
    common
}

fn split_or<'a>(e: &'a Expr, out: &mut Vec<&'a Expr>) {
    match builtin(e) {
        Some((Builtin::Or, [l, r])) => {
            split_or(l, out);
            split_or(r, out);
        }
        _ => out.push(e),
    }
}

/// `l = r` or `l <=> r` (null-safe).
pub(super) fn equality(e: &Expr) -> Option<(&Arc<Expr>, &Arc<Expr>, bool)> {
    match builtin(e)? {
        (Builtin::Eq, [l, r]) => Some((l, r, false)),
        (Builtin::EqNullSafe, [l, r]) => Some((l, r, true)),
        _ => None,
    }
}

/// The operands of Spark's null-aware anti-join key
/// `(a = b) OR isnull(a = b)`.
fn null_aware_key(e: &Expr) -> Option<(&Arc<Expr>, &Arc<Expr>)> {
    let (Builtin::Or, [eq, is_null]) = builtin(e)? else {
        return None;
    };
    let (Builtin::IsNull, [inner]) = builtin(is_null)? else {
        return None;
    };
    let (l, r, false) = equality(eq)? else {
        return None;
    };
    let (il, ir, false) = equality(inner)? else {
        return None;
    };
    (il.to_string() == l.to_string() && ir.to_string() == r.to_string()).then_some((l, r))
}

/// The attributes `e` reads.
pub(super) fn reads(e: &Expr, out: &mut HashSet<AttrId>) {
    if let ExprNode::Resolved(ResolvedExpr::Column(c) | ResolvedExpr::OuterColumn(c)) = &e.node {
        out.insert(c.id);
    }
    if matches!(e.node, ExprNode::Subquery { .. }) {
        // A subquery is not a join key.
        out.insert(AttrId(u64::MAX));
    }
    e.for_each_child(&mut |c| reads(c, out));
}

/// `(probe side, build side)` of an equality, when each operand reads only
/// one side.
pub(super) fn sides(
    l: &Arc<Expr>,
    r: &Arc<Expr>,
    probe: &HashSet<AttrId>,
    build: &HashSet<AttrId>,
) -> Option<(Arc<Expr>, Arc<Expr>)> {
    let of = |e: &Expr| {
        let mut ids = HashSet::new();
        reads(e, &mut ids);
        ids
    };
    let (li, ri) = (of(l), of(r));
    let within =
        |ids: &HashSet<AttrId>, side: &HashSet<AttrId>| !ids.is_empty() && ids.is_subset(side);
    if within(&li, probe) && within(&ri, build) {
        Some((Arc::clone(l), Arc::clone(r)))
    } else if within(&ri, probe) && within(&li, build) {
        Some((Arc::clone(r), Arc::clone(l)))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::{DataType as T, Field, Fields, Schema};

    use super::{default_size, estimated_bytes};

    #[test]
    fn sizes_follow_sparks_default_sizes() {
        let item = |t: T| Arc::new(Field::new("item", t, true));
        for (t, size) in [
            (T::Null, 1),
            (T::Boolean, 1),
            (T::Int8, 1),
            (T::Int16, 2),
            (T::Int32, 4),
            (T::Float32, 4),
            (T::Date32, 4),
            (T::Int64, 8),
            (T::Float64, 8),
            (T::Decimal128(18, 2), 8),
            (T::Decimal128(19, 2), 16),
            (T::Utf8View, 20),
            (T::LargeUtf8, 20),
            (T::Binary, 100),
            (T::List(item(T::Int32)), 4),
            (
                T::Map(
                    item(T::Struct(Fields::from(vec![
                        Field::new("key", T::Int32, false),
                        Field::new("value", T::Utf8, true),
                    ]))),
                    false,
                ),
                24,
            ),
            (
                T::Struct(Fields::from(vec![
                    Field::new("a", T::Int16, true),
                    Field::new("b", T::Utf8, true),
                ])),
                22,
            ),
            (T::Dictionary(Box::new(T::Int32), Box::new(T::Utf8)), 20),
        ] {
            assert_eq!(default_size(&t), size, "{t}");
        }
        let schema = Schema::new(vec![
            Field::new("k", T::Int64, false),
            Field::new("s", T::Utf8, true),
        ]);
        // 8 per row, plus 8 and 20.
        assert!((estimated_bytes(1000.0, &schema) - 36_000.0).abs() < f64::EPSILON);
    }
}
