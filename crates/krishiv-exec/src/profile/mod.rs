// SPDX-License-Identifier: Apache-2.0
//! The query profile: `EXPLAIN ANALYZE`'s data.
//!
//! A [`QueryProfile`] is the physical plan tree (as `EXPLAIN` prints it)
//! with the executor's [`QueryMetrics`]: every operator names the plan node
//! it implements by the node's pre-order index, so the profile prints each
//! node with its operators' counters ([`QueryProfile::to_text`]) and
//! serializes to a versioned JSON document ([`QueryProfile::to_json`],
//! format [`PROFILE_FORMAT`] version [`PROFILE_VERSION`]; the schema is
//! `docs/reference/query-profile-v1.schema.json`). The document is
//! experimental: it may change before 1.0.
//!
//! A profile is plain data owned by the caller. Profiles of one plan run by
//! several workers merge ([`QueryProfile::merge`]) as their metrics do.

mod facts_json;
mod ids;
mod json;
mod scans;
mod text;

pub mod diagnosis;
pub mod hints;

pub use diagnosis::{Diagnosis, Finding, OperatorTime, TimeSplit, diagnose};
pub use hints::{Hint, HintCode, HintSettings, hints};

use krishiv_common::error::{KrishivError, KrishivInvalidProfileDocument};

use crate::metrics::QueryMetrics;
use crate::physical::{PhysNode, PhysicalPlan, SHARED_PLAN, TRANSFER_STEP, WITH_SHARED};
use crate::planner::{ExplainNode, MemoryEstimate, NodeFacts};
pub use ids::{dense_ids, dense_ids_all};
use std::ops::Range;
use std::sync::Arc;

pub use scans::{ProfileScan, ScanColumn, profile_scans};
pub use text::TextOptions;

/// The `format` member of a profile document.
pub const PROFILE_FORMAT: &str = "krishiv.query-profile";
/// The version of the profile document this build writes and reads. A
/// change that removes or retypes a member bumps it.
pub const PROFILE_VERSION: u64 = 1;
/// The minor version this build writes: it counts additive changes within
/// [`PROFILE_VERSION`] (0 or absent: the first v1; 1: `usage`; 2: the scan read
/// costs, `query.scan_reads_in_flight_mean` and the `scan_read*` operator
/// extras; 3: each pipeline's `max_slice_ns` and `stalls`; 4: `trace`; 5: `usage.principal` and `usage.tags`; 6: `scans`, the tables read and the columns compared with values; 7: `hints` and the plan nodes' `facts`; 8: `usage.planning_ns`; 9: the operators'
/// `spill_time_ns`, taken out of `blocked_on_memory_ns`; 10: a node's estimated memory,
/// `facts.mem`, and the query's, `query.memory_estimate`; 11: `usage.resource_group` and
/// `usage.queued_ns`). A reader ignores members it does not know, so a later minor still loads.
pub const PROFILE_MINOR: u64 = 11;

/// A node of the profiled plan: `EXPLAIN`'s node with its id.
#[derive(Clone, Debug)]
pub struct ProfileNode {
    /// The node's pre-order index over the physical plan's
    /// [`roots`](crate::physical::PhysicalPlan::roots), which operators
    /// name ([`OperatorEntry::node`](crate::OperatorEntry::node)). `None`
    /// for a node `EXPLAIN` adds that is not a plan node (a subquery's
    /// heading) or one that could not be matched.
    pub id: Option<u32>,
    /// The node, e.g. `HashJoin`.
    pub name: String,
    /// Its arguments, as `EXPLAIN` prints them.
    pub detail: String,
    /// Its inputs.
    pub children: Vec<ProfileNode>,
    /// What the planner knew of the node (minor 7): estimates, statistics, runtime-filter gaps. Equality
    /// ignores it, so a worker's profile decoded from the plan codec (which carries none) merges.
    pub facts: Option<Arc<NodeFacts>>,
}

impl PartialEq for ProfileNode {
    fn eq(&self, o: &Self) -> bool {
        self.id == o.id
            && self.name == o.name
            && self.detail == o.detail
            && self.children == o.children
    }
}

impl Eq for ProfileNode {}

impl ProfileNode {
    /// The tree of `plan` with node ids.
    #[must_use]
    pub fn of(plan: &PhysicalPlan) -> Self {
        Self::with_hidden(plan).0
    }

    /// The tree of `plan`, and the ids of the nodes under its security barriers (E14), which the
    /// tree does not show.
    fn with_hidden(plan: &PhysicalPlan) -> (Self, Vec<Range<u32>>) {
        let mut next = 0;
        let mut hidden = Vec::new();
        let mut children: Vec<Self> = plan
            .shared()
            .iter()
            .map(|s| Self {
                id: None,
                name: SHARED_PLAN.to_owned(),
                detail: format!("#{}", s.id.0),
                children: vec![annotate(&s.plan, &s.explain, &mut next, &mut hidden)],
                facts: None,
            })
            .collect();
        let root = annotate(plan.root(), plan.explain(), &mut next, &mut hidden);
        let transfers = plan.transfers();
        let mut tree = if children.is_empty() && transfers.is_empty() {
            root
        } else {
            children.push(root);
            children.extend(transfers.iter().map(|t| Self {
                id: None,
                name: TRANSFER_STEP.to_owned(),
                detail: t.detail(),
                children: vec![annotate(&t.plan, &t.explain, &mut next, &mut hidden)],
                facts: None,
            }));
            Self {
                id: None,
                name: WITH_SHARED.to_owned(),
                detail: String::new(),
                children,
                facts: None,
            }
        };
        tree.dense_ids();
        (tree, hidden)
    }

    /// Renumbers the planner's high expression ids across every node's
    /// detail, as `EXPLAIN` does (one numbering for the whole tree).
    fn dense_ids(&mut self) {
        let mut details = Vec::new();
        self.walk(&mut |n| details.push(n.detail.clone()));
        let refs: Vec<&str> = details.iter().map(String::as_str).collect();
        let mut dense = dense_ids_all(&refs).into_iter();
        self.walk_mut(&mut |n| {
            if let Some(d) = dense.next() {
                n.detail = d;
            }
        });
    }

    fn walk_mut(&mut self, f: &mut impl FnMut(&mut Self)) {
        f(self);
        for c in &mut self.children {
            c.walk_mut(f);
        }
    }

    fn unmatched(e: &ExplainNode) -> Self {
        Self {
            id: None,
            name: e.name.clone(),
            detail: e.detail.clone(),
            children: e.children.iter().map(Self::unmatched).collect(),
            facts: e.facts.clone(),
        }
    }

    /// Every node, depth first.
    pub(crate) fn walk(&self, f: &mut impl FnMut(&Self)) {
        f(self);
        for c in &self.children {
            c.walk(f);
        }
    }
}

/// `EXPLAIN` names a subquery a node reads with a `Subquery` heading over
/// the subquery's plan; the physical plan has no node for the heading.
const SUBQUERY: &str = "Subquery";

/// Numbers `p` and its subtree in pre-order ([`PhysNode::children`] order,
/// as instantiation does) while walking `e`, the same subtree as `EXPLAIN`
/// prints it. Where the two disagree on a node's inputs, the inputs keep
/// their text without ids (and the numbering skips their subtrees).
///
/// A security barrier's line stands for `p` and everything below it: it has no id, and the ids it
/// stands for are added to `hidden`.
fn annotate(
    p: &PhysNode,
    e: &ExplainNode,
    next: &mut u32,
    hidden: &mut Vec<Range<u32>>,
) -> ProfileNode {
    let id = *next;
    if e.is_barrier() {
        *next = id.saturating_add(size(p));
        hidden.push(id..*next);
        return ProfileNode::unmatched(e);
    }
    *next = next.saturating_add(1);
    let inputs = p.children();
    let children = if inputs.len() == e.children.len() {
        inputs
            .into_iter()
            .zip(&e.children)
            .map(|(p, e)| match e.children.as_slice() {
                [inner] if e.name == SUBQUERY => ProfileNode {
                    id: None,
                    name: e.name.clone(),
                    detail: e.detail.clone(),
                    children: vec![annotate(p, inner, next, hidden)],
                    facts: None,
                },
                _ => annotate(p, e, next, hidden),
            })
            .collect()
    } else {
        for p in inputs {
            *next = next.saturating_add(size(p));
        }
        e.children.iter().map(ProfileNode::unmatched).collect()
    };
    ProfileNode {
        id: Some(id),
        name: e.name.clone(),
        detail: e.detail.clone(),
        children,
        facts: e.facts.clone(),
    }
}

fn size(p: &PhysNode) -> u32 {
    p.children()
        .into_iter()
        .fold(1_u32, |n, c| n.saturating_add(size(c)))
}

/// The measured usage of a query (the `usage` member of the document, T138):
/// sums of the operators' counters, so it always equals them. Object-store
/// counts, `principal` and `tags` come with the session context (T136) and
/// are not written before it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryUsage {
    /// `"measured"`: the numbers are counters, not estimates.
    pub fidelity: &'static str,
    /// Wall time of the query.
    pub wall: std::time::Duration,
    /// Compute time summed over every operator and driver.
    pub cpu: std::time::Duration,
    /// Rows the sinks received.
    pub rows_out: u64,
    /// Peak reserved memory (summed over workers: an upper bound).
    pub peak_memory_bytes: u64,
    /// Bytes spilled, summed over operators.
    pub spill_bytes: u64,
    /// Bytes the scans read (`scan_bytes`).
    pub scan_bytes: u64,
    /// Rows the scans decoded (`scan_rows_decoded`).
    pub scan_rows: u64,
}

impl QueryUsage {
    /// The usage of `m`.
    #[must_use]
    pub fn of(m: &QueryMetrics) -> Self {
        use crate::metrics::{Metric, OperatorRole};
        let mut u = Self {
            fidelity: "measured",
            wall: m.wall_time,
            cpu: std::time::Duration::ZERO,
            rows_out: 0,
            peak_memory_bytes: m.memory.peak_reserved,
            spill_bytes: 0,
            scan_bytes: 0,
            scan_rows: 0,
        };
        for e in m.operators.values() {
            u.cpu = u.cpu.saturating_add(e.metrics.compute_time);
            u.spill_bytes = u
                .spill_bytes
                .saturating_add(e.metrics.spilled_bytes)
                .saturating_add(e.metrics.spill_write_bytes);
            if e.role == OperatorRole::Sink {
                u.rows_out = u.rows_out.saturating_add(e.metrics.rows_in);
            }
            if let Some(&Metric::Count(n)) = e.extra("scan_bytes") {
                u.scan_bytes = u.scan_bytes.saturating_add(n);
            }
            if let Some(&Metric::Count(n)) = e.extra("scan_rows_decoded") {
                u.scan_rows = u.scan_rows.saturating_add(n);
            }
        }
        u
    }
}

/// A profiled query: its plan and its metrics.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryProfile {
    /// The physical plan, with node ids.
    pub plan: ProfileNode,
    /// The executor's metrics.
    pub metrics: QueryMetrics,
    /// Whether the costlier detailed metrics were collected
    /// ([`ExecConfig::detailed_metrics`](crate::ExecConfig::detailed_metrics)).
    pub detailed: bool,
    /// The plan at every planning stage (`EXPLAIN ANALYZE VERBOSE`): the
    /// `planning` member, an object of `parsed`, `analyzed`, `steps`,
    /// `optimized` and `physical` the session fills; `None` when not asked
    /// for. Kept as data: this crate does not plan.
    pub planning: Option<serde_json::Value>,
    /// The ids that tie the profile to the query's log records and exported span (minor 4):
    /// the `trace` member, an object of `trace_id` (the session's traceparent trace id, when it
    /// has one) and `session_id`; the session fills it, `None` for a profile built elsewhere.
    pub trace: Option<serde_json::Value>,
    /// Who ran the query (minor 5): the `usage.principal` and `usage.tags` members, from the
    /// session's context (T136). `None` outside a session. A shared profile drops them
    /// ([`QueryProfile::shareable`]).
    pub identity: Option<ProfileIdentity>,
    /// The tables the query scanned and the columns it compared with values (minor 6): the
    /// `scans` member, the partition advisor's input (T025). Empty for a query that scans no named table.
    pub scans: Vec<ProfileScan>,
    /// The advisor's hints for the finished query (minor 7): the `hints` member; empty when the advisor is
    /// off or none was raised. Filled by [`QueryProfile::with_hints`], never by the executor.
    pub hints: Vec<Hint>,
    /// The time the query spent planning before its run (minor 8): the `usage.planning_ns` member, as
    /// `system.queries.planning_ns` (parse, analysis, optimization and physical planning, outside
    /// `wall_ns`). The session fills it; `None` for a profile built elsewhere.
    pub planning_ns: Option<u64>,
    /// The operator part of the query's estimated memory (minor 10): the `query.memory_estimate`
    /// member, for the drivers and limit it ran with. The session fills it; `None` elsewhere or
    /// when no node has an estimate.
    pub memory_estimate: Option<MemoryEstimate>,
}

/// The principal and tags a profile's `usage` names (T136), opaque ids, never credentials.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProfileIdentity {
    /// The principal's name.
    pub principal: String,
    /// The session's tags, by key.
    pub tags: std::collections::BTreeMap<String, String>,
    /// The resource group the query ran in, when the engine has a resource-group file.
    pub resource_group: Option<String>,
    /// Nanoseconds the query waited in its group's queue, when it was admitted by a group.
    pub queued_ns: Option<u64>,
}

impl QueryProfile {
    /// The profile of `plan` run with `metrics`, without the counters of the operators under a
    /// security barrier (E14): they count the rows its policy hides.
    #[must_use]
    pub fn new(plan: &PhysicalPlan, mut metrics: QueryMetrics, detailed: bool) -> Self {
        let (tree, hidden) = ProfileNode::with_hidden(plan);
        metrics.operators.retain(|_, e| {
            !e.node
                .is_some_and(|n| hidden.iter().any(|h| h.contains(&n)))
        });
        Self {
            plan: tree,
            metrics,
            detailed,
            planning: None,
            trace: None,
            identity: None,
            scans: profile_scans(plan, &|_| None),
            hints: Vec::new(),
            planning_ns: None,
            memory_estimate: None,
        }
    }

    /// This profile with the advisor's hints computed from it under `settings`.
    #[must_use]
    pub fn with_hints(mut self, settings: &HintSettings) -> Self {
        self.hints = hints(&self.plan, &self.metrics, settings);
        self
    }

    /// The profile for sharing outside the deployment (`--share`, a viewer download): without
    /// the principal and tags, and without the session and trace ids, which name who ran the
    /// query. Every number and the plan are kept, including its literals and paths (not scrubbed).
    #[must_use]
    pub fn shareable(&self) -> Self {
        Self {
            trace: None,
            identity: None,
            ..self.clone()
        }
    }

    /// Adds `o`, another worker's profile of the same plan.
    ///
    /// # Errors
    /// [`ProfileError`] if `o` profiles another plan.
    pub fn merge(&mut self, o: &Self) -> Result<(), ProfileError> {
        if self.plan != o.plan {
            return Err(ProfileError::new(
                "cannot merge profiles of different plans",
            ));
        }
        self.metrics.merge(&o.metrics);
        self.detailed &= o.detailed;
        Ok(())
    }
}

/// A profile document that does not parse, or profiles that do not merge.
/// As a [`KrishivError`] it is `KRISHIV_INVALID_PROFILE_DOCUMENT`.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("invalid query profile: {0}")]
pub struct ProfileError(String);

impl ProfileError {
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl From<ProfileError> for KrishivError {
    fn from(e: ProfileError) -> Self {
        KrishivInvalidProfileDocument {
            document: PROFILE_FORMAT.to_owned(),
            reason: e.0,
        }
        .into()
    }
}

#[cfg(all(test, not(loom)))]
mod tests;
