// SPDX-License-Identifier: Apache-2.0
//! The logical optimizer (layer L3; ADR 0012): resolved plan in, an
//! equivalent resolved plan out.
//!
//! Rules run in batches, each batch to a fixed point (at most
//! [`MAX_ITERATIONS`] rounds, as Spark's `spark.sql.optimizer.maxIterations`):
//!
//! 0. **Collation keys**, once: the key positions of a collated value compare its key
//!    (`collation_keys`).
//!    **Inline CTEs**, once: each reference to a deterministic (or
//!    singly referenced) `WITH` definition becomes a fresh instance of it
//!    (Spark's `InlineCTE`), so the rules below see through it.
//!    **Implied join filters**, once: each input of an inner join is
//!    filtered with what its condition's disjunctions imply on it alone.
//! 1. **Rewrite**: constant folding and boolean simplification, filter
//!    pushdown (through projections, aggregates onto their grouping keys,
//!    sorts, aliases, CTE bodies, self-join instances and joins, turning
//!    outer joins inner where a filter rejects their NULL rows), join
//!    conditions into the side they read, projection collapse and removal,
//!    limit pushdown, a `DISTRIBUTE BY` directly over another dropping the
//!    inner one (Spark's `CollapseRepartition`).
//!    **Algebraic sum**, once: `SUM(x + c)` over a narrow integral column
//!    becomes `SUM(x) + c * COUNT(x)` (`sum_rewrite`).
//! 2. **Restrict**, then alternating with join order until neither
//!    changes the plan: an aggregate below a join that drops its unmatched
//!    groups groups only the input rows whose keys the join's other side
//!    holds (a semi join on that side's key domain, see `restrict`), when
//!    estimates say the domain is small.
//! 3. **Join order**: each tree of inner joins is re-planned from
//!    cardinality estimates ([`Statistics`]): exact dynamic programming up
//!    to [`DP_LIMIT`] inputs, greedy above, never a cross product the query
//!    does not have.
//!    **Group-key code**, once, with statistics (`group_code`, design P2b
//!    D2): an aggregate's keys from one dimension travel as one integer
//!    code, decoded above it.
//!    **Derived group keys above**, once, with statistics (`derived_keys`,
//!    P3-A part 2c; `krishiv.optimizer.derivedKeysAbove`), before eager
//!    aggregation and the group-key code: a group key computed from other bare
//!    group keys is computed above the aggregate.
//! 4. **Prune**: column pruning over the whole plan (projection pushdown
//!    into scans), once.
//! 5. **Tidy**: the rewrite batch again over the pruned plan; prune and
//!    tidy repeat until neither changes the plan (folding can leave columns
//!    unread).
//!    **Payload above aggregate**, once, with statistics and
//!    `krishiv.optimizer.payloadAboveAggregate` (`payload_above`, design P2b
//!    A5): an aggregate grouping by a dimension's proven-unique key and its
//!    payload groups by the other side's key, the dimension joined above it;
//!    then join order, eager aggregation, prune and tidy again when it moved.
//!    **Late payload join**, once, with statistics (`late_payload`): a
//!    dimension's payload columns join above the semi, anti and outer joins
//!    that never read them, a key-only semi join left in place; then join
//!    order, eager aggregation, prune and tidy again when it moved a join.
//!    **Top-N below project**, once (`topn_below_project`): a small top-N over
//!    computed columns of a scan sorts by the raw columns, below the
//!    projection; then prune and tidy again when it moved.
//! 6. **CSE** (`cse`, once): common-subexpression elimination within one
//!    operator; disabled by [`Options::cse`].
//!
//! Every rule applies inside subquery plans too, and rewrites a subtree
//! shared through `Arc` once, so the plan stays a DAG. A rule that changes
//! nothing returns its input (`Arc::ptr_eq`), which is how a batch detects
//! its fixed point. [`TopN::detect`] finds the `LIMIT` over `ORDER BY` the
//! physical planner runs as a top-N operator.
//!
//! The optimizer changes neither the output attributes nor the results;
//! the crate's tests check the TPC-H and per-rule plans against snapshots.

#![forbid(unsafe_code)]

mod cartesian;
mod collation_keys;
mod constraints;
mod cse;
mod dag;
mod dependent_keys;
mod derived_keys;
mod dpp;
mod eager;
mod empty;
mod estimate;
mod expr;
mod fold;
mod group_code;
mod group_limit;
mod inline_cte;
pub mod ivm;
mod join_order;
mod late_payload;
mod limit;
mod narrow;
mod partition_advice;
mod payload_above;
mod plan_stats;
mod project;
mod prune;
mod pushdown;
mod repartition;
mod restrict;
mod rollup_chain;
mod semi_order;
mod semi_through_join;
mod share_cte;
mod share_literal;
mod share_scan;
mod stats;
mod sum_rewrite;
mod topn_below_project;
mod variant_pushdown;
mod width;
mod win_magic;

use std::sync::Arc;

use krishiv_common::config::{
    ANSI_ENABLED, AUTO_BROADCAST_JOIN_THRESHOLD, Config, ConfigValue, DERIVED_KEYS_ABOVE,
    DETERMINISTIC_ORDER, EAGER_AGGREGATION, GROUP_KEY_CODE, GROUP_KEY_CODE_MULTI_DIMENSION,
    JOIN_COST, JOIN_DP_LIMIT, JOIN_ENUMERATOR, JOIN_PRUNE_FIRST, LATE_FETCH_MAX_ROWS,
    LATE_PAYLOAD_JOIN, PAYLOAD_ABOVE_AGGREGATE, PRE_AGGREGATE_EXPAND, PRESERVED_SIDE_SEMI_JOIN,
    ROLLUP_FINALIZE_PER_SET, ROLLUP_FROM_PARENT, SEMI_ANTI_JOIN_ORDER, SEMI_JOIN_THROUGH_JOIN,
    SESSION_TIME_ZONE, SHARE_CTE_INSTANCES, SHARE_FILTERED_SCANS, SHARE_LITERAL_INSTANCES,
    SHARE_REPEATED_SUBTREES, SUBQUERY_AS_WINDOW, TOPN_BELOW_PROJECT,
};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_plan::{
    AttrId, BoundColumn, Expr, ExprNode, Grouping, LogicalPlan, Origin, Plan, PlanNode,
    ResolvedExpr,
};
use krishiv_udf_sdk::UdfLibrary;

pub use cartesian::check_cartesian_products;
pub use collation_keys::key_if_collated as collation_key;
pub use dependent_keys::dependent_group_keys;
pub use dpp::{has_selective_predicate, is_likely_selective};
pub use expr::AddrHasher;
pub use group_code::{could_code_group_keys, is_group_code_dictionary};
pub use group_limit::{
    DEFAULT_WINDOW_GROUP_LIMIT_THRESHOLD, RankLikeFunction, WindowGroupLimit,
    infer_window_group_limit,
};
pub use join_order::DP_LIMIT;
pub use limit::TopN;
pub use narrow::selectivity_is_guessed;
pub use partition_advice::{AdvisedColumn, AdvisedTable, MAX_PARTITIONS, PartitionAdvice, advise};
pub use plan_stats::PlanStats;
pub use stats::{
    AttrStats, ColumnStats, DEFAULT_ROWS, DEFAULT_SELECTIVITY, NoStatistics, RelStats, StatSource,
    Statistics, TableStats, estimated_rows,
};
pub use width::{
    DEFAULT_BINARY_BYTES, DEFAULT_STRING_BYTES, RowBytes, VIEW_BYTES, row_bytes, row_bytes_of,
};

/// The most rounds a rule batch runs before its result is taken as is.
pub const MAX_ITERATIONS: usize = 100;

/// A rewrite of one relation whose inputs are already rewritten.
type Rule = fn(Arc<LogicalPlan>) -> Arc<LogicalPlan>;

/// The rewrite batch, in order, with the rules' names.
const REWRITE: [(&str, Rule); 10] = [
    ("RemoveAlias", project::remove_alias),
    ("CollapseRepartition", repartition::collapse),
    ("ConstantFolding", fold_node),
    ("PruneObservedEmpty", empty::prune),
    ("DropEmptyUnionInputs", empty::drop_empty_union_inputs),
    ("PushDownFilter", pushdown::push_filter),
    ("PushDownJoinCondition", pushdown::push_join_condition),
    ("PushDownAsOfCondition", pushdown::push_as_of_condition),
    ("CollapseProject", project::collapse),
    ("PushDownLimit", limit::push_limit),
];

/// What each [`REWRITE`] rule runs on the relations under a security barrier (design
/// `P3-E14-security-barrier.md` G3'): every rule of the batch opted in, the two that move
/// predicates in their guarded form; a rule added to the batch states its own here (the length
/// is [`REWRITE`]'s, so a rule added there without one here does not compile). The as-of
/// condition rule has no guarded form and leaves a barrier's relations as they are.
const REWRITE_INSIDE: [Rule; REWRITE.len()] = [
    project::remove_alias,
    repartition::collapse,
    fold_node,
    empty::prune,
    keep,
    pushdown::push_filter_guarded,
    pushdown::push_join_condition_guarded,
    keep,
    project::collapse,
    limit::push_limit,
];

/// A rule that changes nothing: [`REWRITE_INSIDE`]'s entry for a rule that does not run inside a
/// barrier.
fn keep(plan: Arc<LogicalPlan>) -> Arc<LogicalPlan> {
    plan
}

/// A rule application that changed the plan (`EXPLAIN VERBOSE`).
#[derive(Debug, Clone)]
pub struct RuleStep {
    /// The batch it ran in: `ImpliedJoinFilters`, `Rewrite`, `Restrict`,
    /// `JoinOrder` (join ordering alternating with restriction; a `Rewrite`
    /// batch also runs inside it after an outer join turned inner, its rounds
    /// counting from 1 each time; a `Rewrite` batch also follows
    /// `InferJoinFilters` whenever that rule changed the plan), `Prune`, `Tidy` or `Cse`.
    pub batch: &'static str,
    /// The round of a fixed-point batch, from 1.
    pub round: usize,
    /// The rule.
    pub rule: &'static str,
    /// The plan after it.
    pub plan: Arc<LogicalPlan>,
    /// What the rule decided and why, when it says (a rule that declines
    /// leaves the plan as it was); else empty.
    pub note: String,
}

/// The default of `krishiv.optimizer.shareRepeatedSubtrees` when no
/// configuration value is set (on since the P3 W1 flip, unit 6).
const SHARE_REPEATED_SUBTREES_DEFAULT: bool = true;

/// A switch per optimizer rule: which rewrites run. All are on
/// by default; the differential harnesses turn one off at a time and
/// compare results with it on, and [`Options::for_incremental`] is the
/// subset an incremental refresh plans with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Options {
    /// Common-subexpression elimination within one operator (`cse`).
    pub cse: bool,
    /// Statistics propagation: estimates carry column ranges, null
    /// fractions and distinct counts through filters, joins, aggregates,
    /// projections and unions. Off, only row counts scale (the estimates
    /// that order joins and choose restrictions).
    pub stats_propagation: bool,
    /// Eager aggregation (`eager`): aggregates run below joins where the
    /// statistics say it pays. Needs statistics; a session configuration,
    /// when given, can switch it off.
    pub eager_aggregation: bool,
    /// Grouping sets aggregate their input before the expansion repeats it
    /// (`eager`, module `expand`), where no join takes the calls. Runs with
    /// eager aggregation; a session configuration, when given, can switch it
    /// off.
    pub pre_aggregate_expand: bool,
    /// Late payload joins (`late_payload`): a dimension's payload columns
    /// join above the semi and anti joins that never read them. Needs
    /// statistics; a session configuration, when given, can switch it off.
    pub late_payload_join: bool,
    /// Payload above the aggregate (`payload_above`, design P2b A5): an
    /// aggregate grouping by a dimension's key and payload groups by the
    /// other side's key, and the dimension joins above it. Needs statistics
    /// and a session configuration with
    /// `krishiv.optimizer.payloadAboveAggregate` on (on by default).
    pub payload_above_aggregate: bool,
    /// Subquery as window (`win_magic`, P3 W1 shape (a)): a correlated
    /// aggregate subquery over the outer block's own join runs as a window.
    /// Runs only when `krishiv.optimizer.subqueryAsWindow` is also on.
    pub subquery_as_window: bool,
    /// Sharing a subtree the main block and a subquery both read (`ShareCte`
    /// direct members, P3 W1 shape (b)). Runs only when
    /// `krishiv.optimizer.shareRepeatedSubtrees` is also on.
    pub share_repeated_subtrees: bool,
    /// A table scan read only by filters is read once under the disjunction
    /// of their predicates (`share_scan`). Needs statistics; runs only with a
    /// session configuration where `krishiv.optimizer.shareFilteredScans` and
    /// `krishiv.sql.optimizer.shareCteInstances` are on.
    pub share_filtered_scans: bool,
    /// The grouping sets of a pre-aggregated expansion are each computed
    /// from their smallest computed parent set (`rollup_chain`, perf lever
    /// F-C2). Needs statistics; runs only with a session configuration where
    /// `krishiv.optimizer.rollupFromParent` and
    /// `krishiv.sql.optimizer.shareCteInstances` are on.
    pub rollup_from_parent: bool,
    /// Group-key codes (`group_code`, design P2b D2): an aggregate's keys
    /// from one dimension travel as one integer code. Needs statistics; a
    /// session configuration, when given, must also switch it on
    /// (`krishiv.optimizer.groupKeyCode`).
    pub group_key_code: bool,
    /// Derived group keys above the aggregate (`derived_keys`, P3-A part 2c):
    /// a group key computed from other group keys is computed above the
    /// aggregate. Needs statistics and a session configuration, where
    /// `krishiv.optimizer.derivedKeysAbove` is on by default.
    pub derived_keys_above: bool,
    /// A small top-N below the projection that computes its columns
    /// (`topn_below_project`). A session configuration, when given, must also
    /// switch it on (`krishiv.optimizer.topNBelowProject`).
    pub topn_below_project: bool,
    /// Inferred join filters (`InferJoinFilters`, P2-T072b unit 3):
    /// `isnotnull` on nullable `=` keys and literal comparisons moved across
    /// `=` keys, in every place the rule runs (after the rewrite batch, in
    /// join ordering's loop, after restriction).
    pub inferred_join_filters: bool,
    /// Preserved-side semi joins (`restrict`, TPC-DS q40/q80): the preserved
    /// side of an outer join is reduced by a key-only semi join with a
    /// filtered input an inner join above joins it to. Needs statistics; a
    /// session configuration, when given, can switch it off
    /// (`krishiv.optimizer.preservedSideSemiJoin`).
    pub preserved_side_semi_join: bool,
    /// Semi and anti joins through inner joins (`semi_through_join`, TPC-DS q70, TPC-H q18): a
    /// semi or anti join moves to the input below it that it reads, when statistics say that
    /// input holds at most half its rows. Needs statistics; a session configuration, when given,
    /// can switch it off (`krishiv.optimizer.semiJoinThroughJoin`).
    pub semi_join_through_join: bool,
    /// Shared subtrees and literal instances (`ShareCte`,
    /// `ShareLiteralInstances`) and the passes that read them (`ShareFilteredScan`,
    /// `RollupFromParent`). Runs only with a session configuration where
    /// `krishiv.sql.optimizer.shareCteInstances` is on (on by default).
    pub share_cte_instances: bool,
    /// Restriction (`restrict`): a grouped aggregate's input is reduced by a
    /// semi join with the domain of the join above it (and, with
    /// [`Options::preserved_side_semi_join`], an outer join's preserved side).
    /// Off, neither runs.
    pub restrict_aggregates: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            cse: true,
            stats_propagation: true,
            eager_aggregation: true,
            pre_aggregate_expand: true,
            late_payload_join: true,
            payload_above_aggregate: true,
            subquery_as_window: true,
            share_repeated_subtrees: true,
            share_filtered_scans: true,
            rollup_from_parent: true,
            group_key_code: true,
            derived_keys_above: true,
            topn_below_project: true,
            inferred_join_filters: true,
            preserved_side_semi_join: true,
            semi_join_through_join: true,
            share_cte_instances: true,
            restrict_aggregates: true,
        }
    }
}

impl Options {
    /// The pass subset for a plan that refreshes incrementally (P4-T040,
    /// design `0.4-M1-incrementalization.md` §1): pushdown, pruning,
    /// constant folding, CSE, project narrowing and inferred join filters
    /// stay on; every rewrite that adds an operator or a shape the IVM rule
    /// table has no rule for (eager and pre-expansion aggregation, the
    /// window form of a subquery, shared subtrees and scans, rollup chains,
    /// group-key codes, derived keys, late and above-aggregate payload joins,
    /// the semi joins of restriction and moved semi joins) is off. With shared CTE
    /// instances off, the plan holds a `WITH` reference only where a
    /// nondeterministic definition is read twice, which `ivm::classify`
    /// refuses as nondeterministic.
    ///
    /// Every field is written out, so a rule added later stays off for IVM
    /// until it is named here with the pass-subset test (`ivm_classify`)
    /// green.
    #[must_use]
    pub fn for_incremental() -> Self {
        Self {
            cse: true,
            stats_propagation: true,
            eager_aggregation: false,
            pre_aggregate_expand: false,
            late_payload_join: false,
            payload_above_aggregate: false,
            subquery_as_window: false,
            share_repeated_subtrees: false,
            share_filtered_scans: false,
            rollup_from_parent: false,
            group_key_code: false,
            derived_keys_above: false,
            topn_below_project: false,
            inferred_join_filters: true,
            preserved_side_semi_join: false,
            semi_join_through_join: false,
            share_cte_instances: false,
            restrict_aggregates: false,
        }
    }
}

/// Optimises a resolved plan without statistics; see [`optimize_with`].
///
/// # Errors
/// As [`optimize_with`].
pub fn optimize(plan: &Plan) -> Result<Plan, KrishivError> {
    optimize_with(plan, &NoStatistics)
}

/// Optimises a resolved plan, ordering joins by `stats`.
///
/// # Errors
/// `INTERNAL_ERROR` when `plan` is not resolved or no optimizer thread can
/// be started. A rewrite nesting deeper than [`krishiv_plan::MAX_DEPTH`] is
/// not an error: the input plan is returned unoptimised, with only its
/// collation keys; `FAILED_TO_PARSE_TOO_COMPLEX` when those keys alone nest
/// past the cap. `KRISHIV_UNSUPPORTED_FEATURE` for a collated value the
/// engine has no key form for yet, in a plan that did not come through the
/// analyzer (whose guard refuses it first).
pub fn optimize_with(plan: &Plan, stats: &dyn Statistics) -> Result<Plan, KrishivError> {
    optimize_with_options(plan, stats, &Options::default())
}

/// As [`optimize_with`], with per-rule switches.
///
/// # Errors
/// As [`optimize_with`].
pub fn optimize_with_options(
    plan: &Plan,
    stats: &dyn Statistics,
    options: &Options,
) -> Result<Plan, KrishivError> {
    Ok(run(plan, Some(stats), false, None, options)?.0)
}

/// As [`optimize_with`], also folding deterministic session-UDF calls of
/// literal arguments to their values (`udfs`, with the session settings in
/// `config`). A failure leaves the call in the plan, so the error surfaces
/// at execution.
///
/// # Errors
/// As [`optimize_with`].
pub fn optimize_with_udfs(
    plan: &Plan,
    stats: &dyn Statistics,
    udfs: &UdfLibrary,
    config: &Config,
) -> Result<Plan, KrishivError> {
    optimize_with_udfs_options(plan, stats, udfs, config, &Options::default())
}

/// [`optimize_with_udfs`] with only the rules `options` leaves on (the
/// incremental subset is [`Options::for_incremental`]).
///
/// # Errors
/// As [`optimize_with`].
pub fn optimize_with_udfs_options(
    plan: &Plan,
    stats: &dyn Statistics,
    udfs: &UdfLibrary,
    config: &Config,
    options: &Options,
) -> Result<Plan, KrishivError> {
    Ok(run(plan, Some(stats), false, Some((udfs, config)), options)?.0)
}

/// As [`optimize_with`], also returning every rule application that
/// changed the plan, in order (`EXPLAIN VERBOSE`). Tracing keeps each
/// changed plan (they share unchanged subtrees); the plan it returns is
/// the one [`optimize_with`] returns.
///
/// # Errors
/// As [`optimize_with`].
pub fn optimize_traced(
    plan: &Plan,
    stats: &dyn Statistics,
) -> Result<(Plan, Vec<RuleStep>), KrishivError> {
    run(plan, Some(stats), true, None, &Options::default())
}

/// As [`optimize_traced`], with per-rule switches.
///
/// # Errors
/// As [`optimize_with`].
pub fn optimize_traced_with_options(
    plan: &Plan,
    stats: &dyn Statistics,
    options: &Options,
) -> Result<(Plan, Vec<RuleStep>), KrishivError> {
    run(plan, Some(stats), true, None, options)
}

/// As [`optimize_traced`], also folding deterministic session-UDF calls of
/// literal arguments to their values (see [`optimize_with_udfs`]).
///
/// # Errors
/// As [`optimize_with`].
pub fn optimize_traced_with_udfs(
    plan: &Plan,
    stats: &dyn Statistics,
    udfs: &UdfLibrary,
    config: &Config,
) -> Result<(Plan, Vec<RuleStep>), KrishivError> {
    run(
        plan,
        Some(stats),
        true,
        Some((udfs, config)),
        &Options::default(),
    )
}

/// As [`optimize_with`], keeping the joins in the order the query wrote
/// them (a baseline for the join order, as benchmarks compare it).
///
/// # Errors
/// As [`optimize_with`].
pub fn optimize_as_written(plan: &Plan) -> Result<Plan, KrishivError> {
    Ok(run(plan, None, false, None, &Options::default())?.0)
}

/// As [`optimize_as_written`], with per-rule switches.
///
/// # Errors
/// As [`optimize_with`].
pub fn optimize_as_written_with_options(
    plan: &Plan,
    options: &Options,
) -> Result<Plan, KrishivError> {
    Ok(run(plan, None, false, None, options)?.0)
}

/// The rules of a streaming query's plan (design DS-2 §3): the joins as written, no statistics (a stream has
/// none) and no user function evaluated ahead of the first epoch.
///
/// # Errors
/// As [`optimize_with`].
pub fn optimize_stream(plan: &Plan) -> Result<Plan, KrishivError> {
    optimize_as_written(plan)
}

/// Records the steps that changed the plan, when tracing.
struct Trace {
    on: bool,
    steps: Vec<RuleStep>,
}

impl Trace {
    /// A trace that records nothing, for a step that may be discarded.
    fn off() -> Self {
        Self {
            on: false,
            steps: Vec::new(),
        }
    }

    fn step(
        &mut self,
        batch: &'static str,
        round: usize,
        rule: &'static str,
        before: &Arc<LogicalPlan>,
        after: &Arc<LogicalPlan>,
    ) {
        if self.on && !Arc::ptr_eq(before, after) {
            self.steps.push(RuleStep {
                batch,
                round,
                rule,
                plan: Arc::clone(after),
                note: String::new(),
            });
        }
    }

    /// Records what a rule decided, one step per note, on the plan it left.
    fn notes(&mut self, rule: &'static str, after: &Arc<LogicalPlan>, notes: Vec<String>) {
        if self.on {
            self.steps.extend(notes.into_iter().map(|note| RuleStep {
                batch: rule,
                round: 1,
                rule,
                plan: Arc::clone(after),
                note,
            }));
        }
    }

    /// Runs the one-off `rule` of `batch` and records it.
    fn once(
        &mut self,
        batch: &'static str,
        root: &Arc<LogicalPlan>,
        rule: impl FnOnce(&Arc<LogicalPlan>) -> Result<Arc<LogicalPlan>, KrishivError>,
    ) -> Result<Arc<LogicalPlan>, KrishivError> {
        let after = rule(root)?;
        self.step(batch, 1, batch, root, &after);
        Ok(after)
    }
}

/// What one optimizer run gives: the plan with only its collation keys, the optimized plan and
/// the rule steps.
type Ran = (Arc<LogicalPlan>, Arc<LogicalPlan>, Vec<RuleStep>);

fn run(
    plan: &Plan,
    stats: Option<&dyn Statistics>,
    tracing: bool,
    udfs: Option<(&UdfLibrary, &Config)>,
    options: &Options,
) -> Result<(Plan, Vec<RuleStep>), KrishivError> {
    if !plan.root().is_resolved() {
        return Err(InternalError {
            message: "the optimizer needs a resolved plan".to_owned(),
        }
        .into());
    }
    let root = Arc::clone(plan.root());
    let run = move || -> Result<Ran, KrishivError> {
        let mut t = Trace {
            on: tracing,
            steps: Vec::new(),
        };
        // Collated keys first: every later rule then sees operators that compare bytes.
        let root = t.once("CollationKeys", &root, |r| {
            collation_keys::rewrite(Arc::clone(r))
        })?;
        let keyed = Arc::clone(&root);
        let root = t.once("InlineCTE", &root, |r| inline_cte::inline(Arc::clone(r)))?;
        let root = t.once("ImpliedJoinFilters", &root, |r| {
            dag::rewrite_up(Arc::clone(r), &mut |p| {
                Ok(pushdown::imply_join_condition(p))
            })
        })?;
        // UDF calls of literals fold with the rewrite batch to a fixed
        // point: folding exposes the constants rewriting folds, and
        // rewriting exposes the literals folding folds (casts, arithmetic
        // and nested calls), so neither alone reaches the fixed point.
        // Only this pass needs the UDFs.
        let mut root = root;
        if let Some((library, config)) = udfs {
            for round in 1..=MAX_ITERATIONS {
                let before = Arc::clone(&root);
                let prev = Arc::clone(&root);
                root = dag::rewrite_up(Arc::clone(&root), &mut |p| {
                    Ok(fold::fold_plan(p, &fold_ctx(library, config)))
                })?;
                t.step("FoldUdfs", round, "FoldUdfs", &prev, &root);
                root = batch(root, "Rewrite", &mut t)?;
                if Arc::ptr_eq(&before, &root) {
                    break;
                }
            }
        } else {
            root = batch(root, "Rewrite", &mut t)?;
        }
        // Join ordering's settings: the window rule's guard orders with them too.
        let joins = join_settings(udfs.map(|(_, config)| config), tracing);
        // P3 W1 shape (a): a correlated aggregate subquery over the outer block's own
        // relations becomes a window (`krishiv.optimizer.subqueryAsWindow`, on by default).
        let window = options.subquery_as_window
            && udfs.is_some_and(|(_, config)| {
                config
                    .get(&SUBQUERY_AS_WINDOW)
                    .and_then(ConfigValue::as_bool)
                    .unwrap_or(false)
            });
        let root = if window {
            let mut notes = Vec::new();
            let after = t.once("SubqueryAsWindow", &root, |r| {
                let (after, n) = win_magic::rewrite(
                    Arc::clone(r),
                    stats.unwrap_or(&NoStatistics),
                    options.stats_propagation,
                    joins,
                )?;
                notes = n;
                Ok(after)
            })?;
            t.notes("SubqueryAsWindow", &after, notes);
            after
        } else {
            root
        };
        // After the rewrite batch, which moves `WHERE` equalities into the
        // joins (comma joins are cross joins before it); the batch runs
        // again to push what the rule added, only when it added something.
        // What it added can turn an outer join inner or one-sided (an `isnotnull` on
        // its null-supplied side), which lets the batch move that join's `ON`
        // conjuncts into the side they read; the rule then runs over the joins
        // below them in join ordering (or once more after restriction), not
        // only in a second optimization.
        let inferred = if options.inferred_join_filters {
            t.once("InferJoinFilters", &root, infer_join_filters)?
        } else {
            Arc::clone(&root)
        };
        let root = if Arc::ptr_eq(&inferred, &root) {
            inferred
        } else {
            batch(inferred, "Rewrite", &mut t)?
        };
        let root = t.once("AlgebraicSum", &root, |r| {
            sum_rewrite::rewrite(Arc::clone(r))
        })?;
        // Restriction and join ordering alternate until neither changes
        // the plan: ordering sees the restricted estimates, and restriction
        // sees every join the ordering forms (which side an aggregate joins
        // decides its domain), and an outer join their filters make inner
        // is ordered with its tree, so a second optimization finds nothing new.
        let estimates = stats.unwrap_or(&NoStatistics);
        let mut root = if options.restrict_aggregates {
            t.once("Restrict", &root, |r| {
                restrict::restrict(
                    Arc::clone(r),
                    estimates,
                    options.stats_propagation,
                    stats.is_some() && options.preserved_side_semi_join && joins.preserved_side,
                    &mut estimate::Memo::default(),
                )
            })?
        } else {
            root
        };
        if let Some(stats) = stats {
            root = order_and_restrict(root, stats, options, joins, &mut t)?;
        }
        // After the final join order and before the rules that read an aggregate's
        // shape (eager aggregation, the group-key code), so they see the narrowed
        // aggregate and a second optimization finds nothing new: a group key
        // computed from other keys is computed above the aggregate (P3-A part 2c).
        // Only with a session configuration, where it is on by default.
        let derived = options.derived_keys_above
            && udfs.is_some_and(|(_, config)| {
                config
                    .get(&DERIVED_KEYS_ABOVE)
                    .and_then(ConfigValue::as_bool)
                    .unwrap_or(false)
            });
        let root = match stats {
            Some(stats) if derived => {
                let ansi = udfs.is_some_and(|(_, config)| {
                    config
                        .get(&ANSI_ENABLED)
                        .and_then(ConfigValue::as_bool)
                        .unwrap_or(true)
                });
                let (after, notes) = derived_keys::rewrite(
                    Arc::clone(&root),
                    stats,
                    options.stats_propagation,
                    ansi,
                )?;
                t.step("DerivedKeysAbove", 1, "DerivedKeysAbove", &root, &after);
                t.notes("DerivedKeysAbove", &after, notes);
                if Arc::ptr_eq(&after, &root) {
                    after
                } else {
                    // Narrowing a key list changes the aggregate's estimate (a
                    // non-column key counts as the input's rows): order the joins
                    // above it again, as a second optimization would.
                    let ordered = order_and_restrict(after, stats, options, joins, &mut t)?;
                    prune_and_tidy(&ordered, Some(stats), &mut t)?
                }
            }
            _ => root,
        };
        // After the plan's joins are final, so the rule reads the join it
        // moves below; before pruning, which drops what it leaves unread.
        let eager = options.eager_aggregation
            && udfs.is_none_or(|(_, config)| {
                config
                    .get(&EAGER_AGGREGATION)
                    .and_then(ConfigValue::as_bool)
                    .unwrap_or(true)
            });
        // Deterministic mode grows its thread-local tables (they never turn
        // append-only), so eager aggregation's reduction gate reads the
        // product of the keys' distinct counts there (`eager::GroupsBound`).
        let bound = if udfs.is_some_and(|(_, config)| {
            config
                .get(&DETERMINISTIC_ORDER)
                .and_then(ConfigValue::as_bool)
                .unwrap_or(false)
        }) {
            eager::GroupsBound::Product
        } else {
            eager::GroupsBound::Least
        };
        let expand = options.pre_aggregate_expand
            && udfs.is_none_or(|(_, config)| {
                config
                    .get(&PRE_AGGREGATE_EXPAND)
                    .and_then(ConfigValue::as_bool)
                    .unwrap_or(true)
            });
        let settings = eager::Settings { expand, bound };
        // `krishiv.experimental.groupKeyCodeForce` (measurement only) also
        // switches it on, without the statistics test.
        let forced = udfs.is_some_and(|(_, config)| {
            krishiv_common::experimental::is_enabled(config, "groupKeyCodeForce")
        });
        // How many qualifying dimensions an aggregate needs to be coded:
        // one with the key on (or forced, or without a session
        // configuration), two in the multi-dimension mode
        // (`krishiv.optimizer.groupKeyCodeMultiDimension`, design §8).
        let min_dimensions = if !options.group_key_code {
            None
        } else if forced {
            Some(1)
        } else {
            match udfs {
                None => Some(1),
                Some((_, config)) => {
                    let on = |entry| {
                        config
                            .get(entry)
                            .and_then(ConfigValue::as_bool)
                            .unwrap_or(false)
                    };
                    if on(&GROUP_KEY_CODE) {
                        Some(1)
                    } else if on(&GROUP_KEY_CODE_MULTI_DIMENSION) {
                        Some(2)
                    } else {
                        None
                    }
                }
            }
        };
        let above = options.payload_above_aggregate
            && udfs.is_some_and(|(_, config)| {
                config
                    .get(&PAYLOAD_ABOVE_AGGREGATE)
                    .and_then(ConfigValue::as_bool)
                    .unwrap_or(false)
            });
        // Eager aggregation leaves an aggregate to those two rules when they
        // take it (`eager::Yield`).
        let yields = eager::Yield {
            payload_above: above,
            group_code: min_dimensions.map(|min| (forced, min)),
        };
        let root = match stats {
            Some(stats) if eager => {
                eager_pass(&root, stats, options, settings, yields, joins, &mut t)?
            }
            _ => root,
        };
        // After eager aggregation (which leaves it what it codes) and the final join
        // order, before pruning: an aggregate's dimension keys travel as one
        // code (design P2b D2).
        let root = match stats {
            Some(stats) if let Some(min_dimensions) = min_dimensions => {
                let (after, notes) = group_code::rewrite(
                    Arc::clone(&root),
                    stats,
                    options.stats_propagation,
                    forced,
                    min_dimensions,
                )?;
                t.step("GroupKeyCode", 1, "GroupKeyCode", &root, &after);
                t.notes("GroupKeyCode", &after, notes);
                // The decode join is a new inner join: ordered (and its
                // inputs' canonical order settled) here, as a second
                // optimization would.
                if Arc::ptr_eq(&after, &root) {
                    after
                } else {
                    order_and_restrict(after, stats, options, joins, &mut t)?
                }
            }
            _ => root,
        };
        // Without join ordering, once more after restriction (its semi
        // joins); with it, `order_and_restrict` already ran the rule on the
        // final joins. Tidying pushes what it adds.
        // The rule and the batch alternate until the rule adds nothing, as in
        // `order_and_restrict`: what it adds can make another outer join
        // one-sided, whose `ON` conjuncts the batch then moves.
        let root = if stats.is_none() && options.inferred_join_filters {
            let mut root = root;
            for _ in 1..=MAX_ITERATIONS {
                let inferred = t.once("InferJoinFilters", &root, infer_join_filters)?;
                if Arc::ptr_eq(&inferred, &root) {
                    break;
                }
                root = batch(inferred, "Rewrite", &mut t)?;
            }
            root
        } else {
            root
        };
        let root = prune_and_tidy(&root, stats, &mut t)?;
        let root = topn_below_project(root, stats, udfs.map(|(_, c)| c), options, &mut t)?;
        // After pruning, so the payload is what the aggregate really groups
        // by; the moved join is then ordered with the dimension's joins (it
        // sits above an aggregate, which ordering never looks through, so
        // ordering cannot undo it), eager aggregation and the group-key code
        // see the new aggregate, and the plan is pruned and tidied again
        // (design P2b A5).
        let root = match stats {
            Some(stats) if above => {
                // To a fixed point: a move gives a new aggregate, which the
                // group-key code (when on) may code, and the coded aggregate
                // may carry another payload; a second optimization would do
                // the same.
                let mut root = root;
                for _ in 1..=MAX_ITERATIONS {
                    let (after, notes) = payload_above::rewrite(
                        Arc::clone(&root),
                        stats,
                        options.stats_propagation,
                        bound,
                    )?;
                    t.step(
                        "PayloadAboveAggregate",
                        1,
                        "PayloadAboveAggregate",
                        &root,
                        &after,
                    );
                    t.notes("PayloadAboveAggregate", &after, notes);
                    if Arc::ptr_eq(&after, &root) {
                        break;
                    }
                    let mut ordered = order_and_restrict(after, stats, options, joins, &mut t)?;
                    if eager {
                        ordered =
                            eager_pass(&ordered, stats, options, settings, yields, joins, &mut t)?;
                    }
                    if let Some(min_dimensions) = min_dimensions {
                        let (after, notes) = group_code::rewrite(
                            Arc::clone(&ordered),
                            stats,
                            options.stats_propagation,
                            forced,
                            min_dimensions,
                        )?;
                        t.step("GroupKeyCode", 1, "GroupKeyCode", &ordered, &after);
                        t.notes("GroupKeyCode", &after, notes);
                        if !Arc::ptr_eq(&after, &ordered) {
                            ordered = order_and_restrict(after, stats, options, joins, &mut t)?;
                        }
                    }
                    root = prune_and_tidy(&ordered, Some(stats), &mut t)?;
                }
                root
            }
            _ => root,
        };
        // After pruning, so a projection on the path holds only what is read
        // above it and the payload is what the path really carries; the moved
        // join is then ordered with the dimension's own joins and its path
        // pruned and tidied again (the rule finds nothing more to move there).
        let late = options.late_payload_join
            && udfs.is_none_or(|(_, config)| {
                config
                    .get(&LATE_PAYLOAD_JOIN)
                    .and_then(ConfigValue::as_bool)
                    .unwrap_or(true)
            });
        let root = match stats {
            Some(stats) if late => {
                let (after, notes) = late_payload::rewrite(
                    Arc::clone(&root),
                    stats,
                    options.stats_propagation,
                    broadcast_max(udfs.map(|(_, config)| config)),
                )?;
                t.notes("LatePayloadJoin", &after, notes);
                if Arc::ptr_eq(&after, &root) {
                    after
                } else {
                    let mut ordered = order_and_restrict(after, stats, options, joins, &mut t)?;
                    // The moved join may now sit directly under its aggregate,
                    // the shape eager aggregation reads (where its gates allow,
                    // the aggregate then runs by the dimension's key below it).
                    if eager {
                        ordered = eager_pass(
                            &ordered,
                            stats,
                            options,
                            settings,
                            eager::Yield::default(),
                            joins,
                            &mut t,
                        )?;
                    }
                    prune_and_tidy(&ordered, Some(stats), &mut t)?
                }
            }
            _ => root,
        };
        // Semi/anti joins separated by a projection (a FROM subquery's, or
        // the one LatePayloadJoin wraps its path in) form one stack only
        // after the final pruning collapsed it: sort those stacks now, or
        // the next `optimize` would (not a fixed point). Sorting keeps
        // every column, so nothing needs pruning again.
        let root = match stats {
            Some(stats) if joins.semi_anti_order => t.once("SemiAntiOrder", &root, |p| {
                semi_order::reorder(
                    Arc::clone(p),
                    stats,
                    options.stats_propagation,
                    &mut estimate::Memo::default(),
                )
            })?,
            _ => root,
        };
        // Variant extractions move into Parquet scans (design 0.4-VS1 §3,
        // Spark's `PushVariantIntoScan`, which runs after the operator
        // optimizations too): only with a session configuration, under
        // `spark.sql.variant.pushVariantIntoScan` (on unless set false).
        let root = match udfs.map(|(_, config)| config) {
            Some(config) if variant_pushdown_enabled(config) => {
                let zone = config
                    .get(&SESSION_TIME_ZONE)
                    .and_then(|v| v.as_str())
                    .unwrap_or("UTC")
                    .to_owned();
                t.once("VariantPushdown", &root, |p| {
                    variant_pushdown::push(Arc::clone(p), &zone, stats)
                })?
            }
            _ => root,
        };
        // Common-subexpression elimination runs once after the final
        // rewrite batch: the conjunct order of filters above is then the
        // order that executes, so "first operand" is execution order.
        let root = if options.cse {
            cse_and_prune(root, stats, &mut t)?
        } else {
            root
        };
        // Identical deterministic CTE instances share one computation
        // (P2-T198): only where a session configuration is given, and the
        // switch is on.
        let share = options.share_cte_instances
            && udfs.is_some_and(|(_, config)| {
                config
                    .get(&SHARE_CTE_INSTANCES)
                    .and_then(ConfigValue::as_bool)
                    .unwrap_or(true)
            });
        // P3 W1 shape (b): the places that read a shared body directly
        // count as members too (`krishiv.optimizer.shareRepeatedSubtrees`).
        let direct = options.share_repeated_subtrees
            && udfs.is_some_and(|(_, config)| {
                config
                    .get(&SHARE_REPEATED_SUBTREES)
                    .and_then(ConfigValue::as_bool)
                    .unwrap_or(SHARE_REPEATED_SUBTREES_DEFAULT)
            });
        // Instances that differ only in a group key's literal read one
        // definition over all the literals (`share_literal`, TPC-DS q31).
        let literals = share
            && udfs.is_some_and(|(_, config)| {
                config
                    .get(&SHARE_LITERAL_INSTANCES)
                    .and_then(ConfigValue::as_bool)
                    .unwrap_or(true)
            });
        let root = if literals {
            let after = t.once("ShareLiteralInstances", &root, |r| {
                share_literal::share(Arc::clone(r), direct)
            })?;
            // A reader's own filters (q11's `year_total > 0`) sit above the
            // projection over its `g = k` filter: tidied here, as a second
            // optimization would, so the plan stays a fixed point.
            if Arc::ptr_eq(&after, &root) {
                after
            } else {
                let tidied = batch(after, "Tidy", &mut t)?;
                // The shared definition's filter now admits every literal
                // (q64's `d_year IN (1999, 2000)`), which changes the
                // estimates its joins were ordered on: order them again, then
                // run what a second optimization runs right after its join
                // order (eager aggregation, the group-key code), and prune.
                // A re-ordered join can land directly under the definition's
                // aggregate, the shape `eager::rewrite` reads.
                match stats {
                    Some(stats) => {
                        let mut ordered =
                            order_and_restrict(tidied, stats, options, joins, &mut t)?;
                        if eager {
                            ordered = eager_pass(
                                &ordered, stats, options, settings, yields, joins, &mut t,
                            )?;
                        }
                        if let Some(min_dimensions) = min_dimensions {
                            let (after, notes) = group_code::rewrite(
                                Arc::clone(&ordered),
                                stats,
                                options.stats_propagation,
                                forced,
                                min_dimensions,
                            )?;
                            t.step("GroupKeyCode", 1, "GroupKeyCode", &ordered, &after);
                            t.notes("GroupKeyCode", &after, notes);
                            if !Arc::ptr_eq(&after, &ordered) {
                                ordered = order_and_restrict(after, stats, options, joins, &mut t)?;
                            }
                        }
                        prune_and_tidy(&ordered, Some(stats), &mut t)?
                    }
                    None => tidied,
                }
            }
        } else {
            root
        };
        let root = if share {
            t.once("ShareCte", &root, |r| {
                share_cte::share(Arc::clone(r), direct)
            })?
        } else {
            root
        };
        // A scan read only by filters is read once (`share_scan`, TPC-DS q28).
        let scans = share
            && options.share_filtered_scans
            && udfs.is_some_and(|(_, config)| {
                config
                    .get(&SHARE_FILTERED_SCANS)
                    .and_then(ConfigValue::as_bool)
                    .unwrap_or(true)
            });
        let root = if scans {
            let shared = t.once("ShareFilteredScan", &root, |r| {
                share_scan::share(Arc::clone(r), stats.unwrap_or(&NoStatistics))
            })?;
            // A definition's disjunction repeats its readers' conjuncts
            // (`isnotnull(a)` in two of them): a second optimization would
            // extract them, so extract them now.
            if options.cse && !Arc::ptr_eq(&shared, &root) {
                cse_and_prune(shared, stats, &mut t)?
            } else {
                shared
            }
        } else {
            root
        };
        // Grouping sets from their parent sets (`rollup_chain`, TPC-DS q67).
        let rollups = share
            && options.rollup_from_parent
            && udfs.is_some_and(|(_, config)| {
                config
                    .get(&ROLLUP_FROM_PARENT)
                    .and_then(ConfigValue::as_bool)
                    .unwrap_or(true)
            });
        let root = if rollups {
            // F-C2b: finalise each set's rows instead of merging them above.
            let finalize = udfs.is_some_and(|(_, config)| {
                config
                    .get(&ROLLUP_FINALIZE_PER_SET)
                    .and_then(ConfigValue::as_bool)
                    .unwrap_or(true)
            });
            let chained = t.once("RollupFromParent", &root, |r| {
                rollup_chain::chain(Arc::clone(r), stats.unwrap_or(&NoStatistics), finalize)
            })?;
            // Finalised (F-C2b), the aggregate's outputs are a projection's
            // items, where a second optimization would extract their common
            // subexpressions (TPC-DS q70's grouping-id arithmetic): extract
            // them now.
            if finalize && options.cse && !Arc::ptr_eq(&chained, &root) {
                cse_and_prune(chained, stats, &mut t)?
            } else {
                chained
            }
        } else {
            root
        };
        Ok((keyed, root, t.steps))
    };
    // Passes recurse once per level and nest; rewrites may deepen the plan.
    let (keyed, root, steps) =
        krishiv_common::stack::on_big_stack(run).ok_or_else(|| InternalError {
            message: "cannot start an optimizer thread".to_owned(),
        })??;
    match Plan::try_new(root) {
        Ok(p) => Ok((p, steps)),
        Err(_) => Ok((unoptimised(plan, keyed)?, Vec::new())),
    }
}

/// The plan to run when the rewrites made `plan` deeper than the IR allows: the input with only
/// its collation keys (`keyed`, the first rule's output), so a collated value still compares by
/// its key. Without collations that is the input itself, which was valid.
///
/// # Errors
/// `FAILED_TO_PARSE_TOO_COMPLEX` when the keys alone nest past the cap: running the unkeyed
/// input would compare collated values as bytes.
fn unoptimised(plan: &Plan, keyed: Arc<LogicalPlan>) -> Result<Plan, KrishivError> {
    if Arc::ptr_eq(&keyed, plan.root()) {
        return Ok(plan.clone());
    }
    Plan::try_new(keyed)
}

/// [`constraints::infer_join_filters`] at every join, bottom up.
fn infer_join_filters(root: &Arc<LogicalPlan>) -> Result<Arc<LogicalPlan>, KrishivError> {
    let mut memo = constraints::Memo::for_root(root);
    dag::rewrite_up_traced(Arc::clone(root), &mut |original, p| {
        // A shared relation rebuilt by this pass (a join inside it got its
        // own filters) is still shared.
        memo.carry_shared(original, &p);
        let out = constraints::infer_join_filters(p, &mut memo);
        memo.carry_shared(original, &out);
        Ok(out)
    })
}

/// The join-ordering settings of a session configuration (defaults
/// without one), describing each tree when `trace`.
fn join_settings(config: Option<&Config>, trace: bool) -> join_order::Settings {
    let mut s = join_order::Settings {
        trace,
        ..join_order::Settings::default()
    };
    if let Some(config) = config {
        if let Some(name) = config.get(&JOIN_ENUMERATOR).and_then(ConfigValue::as_str) {
            s.enumerator = join_order::Enumerator::parse(name);
        }
        if let Some(name) = config.get(&JOIN_COST).and_then(ConfigValue::as_str) {
            s.cost = join_order::JoinCost::parse(name);
        }
        if let Some(limit) = config.get(&JOIN_DP_LIMIT).and_then(ConfigValue::as_int) {
            s.dp_limit = usize::try_from(limit)
                .unwrap_or(join_order::MAX_DP_LIMIT)
                .min(join_order::MAX_DP_LIMIT);
        }
        if let Some(on) = config
            .get(&SEMI_ANTI_JOIN_ORDER)
            .and_then(ConfigValue::as_bool)
        {
            s.semi_anti_order = on;
        }
        if let Some(on) = config.get(&JOIN_PRUNE_FIRST).and_then(ConfigValue::as_bool) {
            s.prune_first = on;
        }
        if let Some(on) = config
            .get(&PRESERVED_SIDE_SEMI_JOIN)
            .and_then(ConfigValue::as_bool)
        {
            s.preserved_side = on;
        }
        if let Some(on) = config
            .get(&SEMI_JOIN_THROUGH_JOIN)
            .and_then(ConfigValue::as_bool)
        {
            s.semi_through_join = on;
        }
    }
    s
}

/// The physical planner's broadcast threshold (`krishiv-exec`
/// `planner/join.rs` `broadcast_max_bytes`): the session's
/// `spark.sql.autoBroadcastJoinThreshold`, 10 MiB without a session, `None`
/// when negative (off).
fn broadcast_max(config: Option<&Config>) -> Option<f64> {
    let max = config
        .and_then(|c| c.get(&AUTO_BROADCAST_JOIN_THRESHOLD))
        .and_then(ConfigValue::as_int)
        .unwrap_or(10 << 20);
    #[expect(clippy::cast_precision_loss, reason = "compared with an estimate")]
    (max >= 0).then_some(max as f64)
}

/// Moves small top-Ns below the projections that compute their columns
/// (`topn_below_project`), then prunes and tidies again when one moved. After
/// the first prune, so the projection holds only what is read above it.
fn topn_below_project(
    root: Arc<LogicalPlan>,
    stats: Option<&dyn Statistics>,
    config: Option<&Config>,
    options: &Options,
    t: &mut Trace,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    let on = |key| config.is_none_or(|c| c.get(key).and_then(ConfigValue::as_bool).unwrap_or(true));
    if !(options.topn_below_project && on(&TOPN_BELOW_PROJECT)) {
        return Ok(root);
    }
    let max_rows = match config {
        Some(c) => c.get(&LATE_FETCH_MAX_ROWS).and_then(ConfigValue::as_int),
        None => LATE_FETCH_MAX_ROWS
            .default
            .as_ref()
            .and_then(ConfigValue::as_int),
    };
    let max_rows = max_rows.and_then(|n| u64::try_from(n).ok()).unwrap_or(0);
    let after = topn_below_project::rewrite(Arc::clone(&root), stats, on(&ANSI_ENABLED), max_rows)?;
    t.step("TopNBelowProject", 1, "TopNBelowProject", &root, &after);
    if Arc::ptr_eq(&root, &after) {
        return Ok(root);
    }
    prune_and_tidy(&after, stats, t)
}

/// Column pruning, then the rewrite batch over the pruned plan, repeated
/// while tidying leaves a constant `false` filter and changes the plan.
fn prune_and_tidy(
    root: &Arc<LogicalPlan>,
    stats: Option<&dyn Statistics>,
    t: &mut Trace,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    let pruned = t.once("Prune", root, |r| Ok(prune::prune(r, stats)))?;
    let mut root = batch(Arc::clone(&pruned), "Tidy", t)?;
    // Tidying can fold a filter to a constant `false` and leave columns
    // unread (a `false` that reached a filter on `b` frees `b`; constants
    // pass grouped aggregates), so after a tidy that changed the plan and
    // left such a filter, prune and tidy again until nothing changes:
    // then the plan is a fixed point. Other plans (no `Filter false`, or
    // a tidy that changed nothing) take no extra pass.
    let mut changed = !Arc::ptr_eq(&root, &pruned) && has_false_filter(&root);
    let mut round = 2;
    while changed && round <= MAX_ITERATIONS {
        let pruned = prune::prune(&root, stats);
        t.step("Prune", round, "Prune", &root, &pruned);
        if Arc::ptr_eq(&pruned, &root) {
            break;
        }
        let tidied = batch(Arc::clone(&pruned), "Tidy", t)?;
        changed = !Arc::ptr_eq(&tidied, &pruned);
        root = tidied;
        round += 1;
    }
    Ok(root)
}

/// Rounds of [`eager_pass`] over the column-pruned plan after its first rewrite.
const EAGER_PRUNED_ROUNDS: usize = 4;

/// Eager aggregation, then join ordering again when it moved an aggregate.
///
/// An aggregate call nothing above reads (a subquery's `count(*)` the outer
/// query drops) holds eager aggregation back on the null-supplying side of an
/// outer join; column pruning, later in the pipeline, removes that call, and a
/// second optimization would then move the aggregate (not a fixed point). So
/// after the first rewrite, the column-pruned result is rewritten again, per
/// round, until a round moves nothing; a round that moves nothing keeps the
/// unpruned plan. The first rewrite always reads the plan as given: pruned
/// first, TPC-DS q38's distinct over `INTERSECT` would keep an aggregate above
/// its semi joins.
fn eager_pass(
    root: &Arc<LogicalPlan>,
    stats: &dyn Statistics,
    options: &Options,
    settings: eager::Settings,
    yields: eager::Yield,
    joins: join_order::Settings,
    t: &mut Trace,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    let rewrite = |plan: &Arc<LogicalPlan>| {
        eager::rewrite(
            Arc::clone(plan),
            stats,
            options.stats_propagation,
            settings,
            yields,
        )
    };
    let (mut after, mut notes) = rewrite(root)?;
    // Each round moves at least one aggregate, so the bound only guards
    // against a rewrite that keeps finding work.
    for _ in 0..EAGER_PRUNED_ROUNDS {
        let pruned = prune::prune(&after, Some(stats));
        if Arc::ptr_eq(&pruned, &after) {
            break;
        }
        let (again, more) = rewrite(&pruned)?;
        if Arc::ptr_eq(&again, &pruned) {
            break;
        }
        after = again;
        notes.extend(more);
    }
    t.notes("EagerAggregate", &after, notes);
    // The moved aggregate changes what its join's inputs estimate, and so
    // their canonical order.
    if Arc::ptr_eq(&after, root) {
        Ok(after)
    } else {
        order_and_restrict(after, stats, options, joins, t)
    }
}

/// Join ordering alternating with restriction and inferred join filters,
/// until neither changes the plan. The trees of the last ordering, the
/// plan's own, are described in the trace. Without
/// [`Options::inferred_join_filters`] the loop orders and restricts only.
fn order_and_restrict(
    mut root: Arc<LogicalPlan>,
    stats: &dyn Statistics,
    options: &Options,
    joins: join_order::Settings,
    t: &mut Trace,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    let propagate = options.stats_propagation;
    let mut notes = Vec::new();
    // One memo for every step of every round: a subtree a step leaves as it
    // was keeps its estimate (see `estimate::Memo`), so a round re-estimates
    // only what the last one changed.
    let mut memo = estimate::Memo::default();
    for round in 1..=MAX_ITERATIONS {
        let input = Arc::clone(&root);
        // A semi or anti join over an inner-join tree moves to the input it reads before the tree
        // is ordered (the input is then one leaf of it), also the restrictions the last round
        // added.
        let moved_semi = if options.semi_join_through_join && joins.semi_through_join {
            let moved = semi_through_join::rewrite(Arc::clone(&root), stats, propagate)?;
            t.step("JoinOrder", round, "SemiJoinThroughJoin", &root, &moved);
            let changed = !Arc::ptr_eq(&moved, &root);
            root = moved;
            changed
        } else {
            false
        };
        let unordered = Arc::clone(&root);
        let (ordered, trees) = join_order::reorder(&root, stats, propagate, joins, &mut memo);
        notes = trees;
        t.step("JoinOrder", round, "JoinOrder", &root, &ordered);
        // Sorting a semi-join stack changes what the tree above it estimates
        // (a stack's estimate depends on its order: a restriction's stack,
        // TPC-DS q80), so a round that sorted one orders again.
        let mut sorted_stack = false;
        let ordered = if joins.semi_anti_order {
            let sorted = semi_order::reorder(Arc::clone(&ordered), stats, propagate, &mut memo)?;
            t.step("JoinOrder", round, "SemiAntiOrder", &ordered, &sorted);
            sorted_stack = !Arc::ptr_eq(&sorted, &ordered);
            sorted
        } else {
            ordered
        };
        let restricted = if options.restrict_aggregates {
            restrict::restrict(
                Arc::clone(&ordered),
                stats,
                propagate,
                options.preserved_side_semi_join && joins.preserved_side,
                &mut memo,
            )?
        } else {
            Arc::clone(&ordered)
        };
        t.step("JoinOrder", round, "Restrict", &ordered, &restricted);
        // A filter ordering or restriction leaves can reject the NULL rows of an outer join's
        // null-supplied side (an equality implied across two joins, `a = c` from `a = b` and
        // `b = c`, over the outer join below). Such a join turns inner here, and the rewrite batch
        // then settles the filters, so the next ordering sees the larger inner-join tree instead of
        // a second optimization finding it. Nothing else runs, and nothing at all unless a join
        // turned inner.
        let narrowed = dag::rewrite_up(Arc::clone(&restricted), &mut |p| {
            Ok(pushdown::eliminate_outer_joins(p))
        })?;
        let rewritten = if Arc::ptr_eq(&narrowed, &restricted) {
            restricted
        } else {
            t.step(
                "JoinOrder",
                round,
                "EliminateOuterJoins",
                &restricted,
                &narrowed,
            );
            batch(narrowed, "Rewrite", t)?
        };
        // The filters of the joins ordering and restriction formed: ordering
        // keys its canonical input order on them, so they are part of the
        // loop.
        let inferred = add_join_filters(&rewritten, options)?;
        t.step(
            "JoinOrder",
            round,
            "InferJoinFilters",
            &rewritten,
            &inferred,
        );
        let mut done = Arc::ptr_eq(&inferred, &ordered) && !sorted_stack && !moved_semi;
        // Pushed down and merged before ordering reads them again, so the
        // next round sees the inputs a second `optimize` would see.
        let mut handed_back = false;
        root = if Arc::ptr_eq(&inferred, &rewritten) {
            inferred
        } else {
            let tidied = batch(inferred, "Tidy", t)?;
            // Tidying can return the round's input (what the rule added was
            // already there, spelled another way): nothing to do again.
            if same_plan(&tidied, &input) {
                done = true;
                handed_back = true;
                Arc::clone(&input)
            } else {
                tidied
            }
        };
        // Ordering can leave a filter above a leaf that the tidy after this loop pushes into it,
        // where it is estimated by what it then reads (`c1 = c2` over a computed `c2` becomes
        // `a = a + 1`) and a second optimization would order the join the other way. So the last
        // round looks ahead: when ordering the tidied plan would move a join, it goes on from
        // there; otherwise the plan stays as it is. It also goes on when the tidied plan's joins get
        // a filter: that filter can become a new `=` key of a join below it (`x.c0 = x.c1` over a
        // derived table `x` that joins the two), whose `isnotnull` only a second optimization
        // would add (seed 311549028983545650).
        if done && !handed_back && !Arc::ptr_eq(&root, &unordered) {
            let tidied = batch(Arc::clone(&root), "Tidy", &mut Trace::off())?;
            if !same_plan(&tidied, &root) && !same_plan(&tidied, &input) {
                let (again, _) = join_order::reorder(&tidied, stats, propagate, joins, &mut memo);
                if !same_plan(&again, &tidied)
                    || !Arc::ptr_eq(&add_join_filters(&tidied, options)?, &tidied)
                {
                    t.step("JoinOrder", round, "Tidy", &root, &tidied);
                    done = false;
                    root = tidied;
                }
            }
        }
        // Ordering can form the tree a semi or anti join moves through (`(A x B) join C` ordered
        // into `A x (B join C)` gives the join an input holding every column it reads): the round
        // is then not the last, or a second optimization would make the move. Not when tidying
        // handed back the round's input: the probe would find the round's own move again and
        // repeat the round to the iteration limit.
        if done
            && options.semi_join_through_join
            && joins.semi_through_join
            && !Arc::ptr_eq(&root, &unordered)
            && !handed_back
        {
            let moved = semi_through_join::rewrite(Arc::clone(&root), stats, propagate)?;
            done = Arc::ptr_eq(&moved, &root);
        }
        if done {
            break;
        }
    }
    t.notes("JoinOrder", &root, notes);
    Ok(root)
}

/// The filters a round of [`order_and_restrict`] adds below the joins of `root`; `root` itself when
/// there are none.
fn add_join_filters(
    root: &Arc<LogicalPlan>,
    options: &Options,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    let inferred = if options.inferred_join_filters {
        infer_join_filters(root)?
    } else {
        Arc::clone(root)
    };
    // What a join's disjunctions imply on its inputs, over the inputs ordering made: a join
    // whose input grew (`x2 join x3` where `x3` stood) implies more on it, and a second
    // optimization would add that (seed 8099053376257679818). Pushdown drops what an input holds.
    dag::rewrite_up(inferred, &mut |p| Ok(pushdown::imply_join_condition(p)))
}

/// Whether two relations are structurally equal (their canonical encodings).
fn same_plan(a: &Arc<LogicalPlan>, b: &Arc<LogicalPlan>) -> bool {
    Arc::ptr_eq(a, b)
        || matches!(
            (Plan::try_new(LogicalPlan::clone(a)), Plan::try_new(LogicalPlan::clone(b))),
            (Ok(x), Ok(y)) if x.structurally_eq(&y)
        )
}

/// Whether a `Filter` whose predicate is the literal `false` is anywhere in
/// `root` (subquery plans included).
fn has_false_filter(root: &Arc<LogicalPlan>) -> bool {
    let mut seen = crate::expr::AddrSet::default();
    let mut stack = vec![Arc::clone(root)];
    while let Some(p) = stack.pop() {
        if let PlanNode::Filter { predicate, .. } = &p.node
            && matches!(
                predicate.node,
                ExprNode::Literal(krishiv_plan::Literal::Boolean(false))
            )
        {
            return true;
        }
        if !seen.insert(Arc::as_ptr(&p)) {
            continue;
        }
        p.for_each_expr(&mut |e| stack.extend(restrict::subquery_plans(e)));
        p.for_each_child(&mut |c| stack.push(Arc::clone(c)));
    }
    false
}

/// Whether `spark.sql.variant.pushVariantIntoScan` is on (unset: on, the
/// Spark 4.1+ default; a Spark 4.0 session sets it to its own default, false,
/// in each query's configuration).
fn variant_pushdown_enabled(config: &Config) -> bool {
    config
        .get(&krishiv_common::config::VARIANT_PUSH_INTO_SCAN)
        .and_then(krishiv_common::config::ConfigValue::as_bool)
        .unwrap_or(true)
}

/// The UDF folding context of one optimization: the session's library and
/// the plain values a folded UDF call may read.
fn fold_ctx<'a>(library: &'a UdfLibrary, config: &'a Config) -> fold::UdfFoldCtx<'a> {
    use krishiv_common::config::ConfigValue;
    use krishiv_kernels::cast::FixedOffset;

    let ansi = config
        .get(&ANSI_ENABLED)
        .and_then(ConfigValue::as_bool)
        .unwrap_or(true);
    let zone = config
        .get(&SESSION_TIME_ZONE)
        .and_then(|v| v.as_str())
        .and_then(|z| FixedOffset::parse(z).map(|o| o.0));
    fold::UdfFoldCtx {
        library,
        ansi,
        zone,
    }
}

/// Common-subexpression elimination of `root`, then a prune (and the rewrite
/// batch when it removed anything), keeping `root`'s output attributes.
fn cse_and_prune(
    root: Arc<LogicalPlan>,
    stats: Option<&dyn Statistics>,
    t: &mut Trace,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    let before = Arc::clone(&root);
    let origin = before.origin;
    let output = before.resolved_output();
    let after = cse::eliminate(root);
    let after = restore_output(after, &output, origin);
    t.step("Cse", 1, "CommonSubexpressionElimination", &before, &after);
    // Reading a `cse_*` column in place of the expression it names
    // can leave a column unread (an aggregate output, a join side's
    // column): prune again so that a second optimization finds
    // nothing to remove.
    let pruned = prune::prune(&after, stats);
    t.step("Cse", 1, "Prune", &after, &pruned);
    if Arc::ptr_eq(&pruned, &after) {
        Ok(after)
    } else {
        batch(pruned, "Tidy", t)
    }
}

/// Runs [`REWRITE`] to a fixed point.
fn batch(
    mut root: Arc<LogicalPlan>,
    name: &'static str,
    t: &mut Trace,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    for round in 1..=MAX_ITERATIONS {
        let before = Arc::clone(&root);
        for ((rule_name, rule), inside) in REWRITE.into_iter().zip(REWRITE_INSIDE) {
            let prev = Arc::clone(&root);
            root = dag::rewrite_up_inside(root, &mut |p| Ok(rule(p)), &mut |p| Ok(inside(p)))?;
            t.step(name, round, rule_name, &prev, &root);
        }
        if Arc::ptr_eq(&before, &root) {
            break;
        }
    }
    Ok(root)
}

/// The plan with the output attributes `output` (when CSE widened a
/// pass-through operator below, a filter's output is its input's, now with
/// the extracted columns): a projection back to them on top, or `root`
/// itself when they already match, so re-optimising returns the same plan.
fn restore_output(
    root: Arc<LogicalPlan>,
    output: &Option<Vec<BoundColumn>>,
    origin: Origin,
) -> Arc<LogicalPlan> {
    let Some(want) = output else {
        return root;
    };
    if want.is_empty() {
        return root;
    }
    let have: Vec<AttrId> = root
        .resolved_output()
        .unwrap_or_default()
        .iter()
        .map(|c| c.id)
        .collect();
    if have.len() == want.len() && have.iter().zip(want).all(|(a, b)| a == &b.id) {
        return root;
    }
    if !want.iter().all(|c| have.contains(&c.id)) {
        return root;
    }
    Arc::new(
        LogicalPlan::new(PlanNode::Project {
            input: root,
            exprs: want
                .iter()
                .map(|c| {
                    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
                        c.clone(),
                    ))))
                })
                .collect(),
        })
        .with_origin(origin),
    )
}

/// Folds the expressions of one relation. An aggregate grouping by
/// expressions (not just columns) is left alone: its outputs refer to those
/// expressions by shape, and folding either side could break the match.
fn fold_node(p: Arc<LogicalPlan>) -> Arc<LogicalPlan> {
    if let PlanNode::Aggregate { grouping, .. } = &p.node
        && !groups_by_columns(grouping)
    {
        return p;
    }
    let out = p.map_expressions(|e| Ok::<_, std::convert::Infallible>(fold::fold(&e)));
    match out {
        Ok(v) => v,
        Err(never) => match never {},
    }
}

pub(crate) fn groups_by_columns(g: &Grouping) -> bool {
    let column = |e: &Arc<Expr>| matches!(e.node, ExprNode::Resolved(ResolvedExpr::Column(_)));
    match g {
        Grouping::GroupBy(v) | Grouping::Rollup(v) | Grouping::Cube(v) => v.iter().all(column),
        Grouping::GroupingSets { exprs, sets } => {
            exprs.iter().chain(sets.iter().flatten()).all(column)
        }
        _ => false,
    }
}

/// Whether the `WITH` definition `name` is one `ShareLiteralInstances`
/// added (perf-1 lever A): computed for several literals at once, it is read
/// from one shared plan even where a runtime filter reaches a reference.
#[must_use]
pub fn is_literal_shared(name: &str) -> bool {
    name.starts_with(share_literal::LITERAL_PREFIX)
}

/// Whether every expression of `plan` (subquery plans included) and every Python relation UDF it runs is
/// deterministic: a shared plan that is not is
/// run again, with its readers, when its output is lost (P2-T198).
#[must_use]
pub fn plan_is_deterministic(plan: &Arc<LogicalPlan>) -> bool {
    inline_cte::deterministic(plan)
}

/// Whether `plan` (subquery plans included) holds a `TABLESAMPLE` without
/// `REPEATABLE`: Spark plans one sample, with its own seed, per reference,
/// so such a plan is never shared between references.
#[must_use]
pub fn plan_has_unseeded_sample(plan: &Arc<LogicalPlan>) -> bool {
    share_cte::has_unseeded_sample(plan)
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;
    use krishiv_plan::{Expr, MAX_DEPTH};

    use super::*;

    fn filters(n: usize) -> Arc<LogicalPlan> {
        Arc::new((0..n).fold(LogicalPlan::table(["t"]), |p, _| {
            p.filter(Expr::column(["a"]))
        }))
    }

    /// Past the depth cap the plan runs with its keys, or fails: never as the unkeyed input,
    /// which would compare collated values as bytes.
    #[test]
    fn an_unoptimised_plan_keeps_its_collation_keys() {
        let input = Plan::try_new(filters(3)).unwrap();
        // No collations: the keyed plan is the input.
        let same = unoptimised(&input, Arc::clone(input.root())).unwrap();
        assert!(Arc::ptr_eq(same.root(), input.root()));
        // Keys added: the keyed plan, not the input.
        let keyed = filters(4);
        let out = unoptimised(&input, Arc::clone(&keyed)).unwrap();
        assert!(Arc::ptr_eq(out.root(), &keyed));
        // Keys that nest past the cap: the error.
        let err = unoptimised(&input, filters(MAX_DEPTH + 1)).unwrap_err();
        assert_eq!(err.error_class(), ErrorClass::FailedToParseTooComplex);
    }
}
