// SPDX-License-Identifier: Apache-2.0
//! What a streaming query may hold, decided on the resolved plan before the optimizer, as Spark's
//! `UnsupportedOperationChecker` does (4.2.0): [`check_batch`] for a batch action over a stream, and
//! [`check_streaming`] for `writeStream.start()`.
//!
//! Two sets of rules run in one bottom-up walk:
//!
//! - **Spark's rules**, with Spark's conditions and texts, in Spark's order. The configuration
//!   `spark.sql.streaming.unsupportedOperationCheck` = `false` turns them off.
//! - **Krishiv's allow-list** ([`allowed`]): a node over a stream that is not listed fails with
//!   `KRISHIV_UNSUPPORTED_FEATURE`, and no configuration turns this off. A node added to [`PlanNode`] must be placed.
//!
//! Passing says that the query is one Spark would start, not that this version can run it: the lowering refuses at
//! `start()` what it has no operator for.
//!
//! Known differences:
//!
//! - An outer or semi join of two streams is always refused, as Spark refuses it without `withWatermark`: the join
//!   rules do not read the watermark yet.

use std::fmt;
use std::sync::Arc;

use krishiv_common::error::{
    InvalidSubqueryExpressionStreamingQuery, KrishivError, LegacyErrorTemp3102,
    NonTimeWindowNotSupportedInStreaming, StreamingOutputModeInvalid,
    StreamingOutputModeUnsupportedOperation,
};
use krishiv_common::names::{NameRule, quote_if_needed, quote_parts};

use super::AnalysisError;
use super::bind::unsupported;
use super::exprs::{builtin_name, pretty};
use crate::event_time::EventTimes;
use crate::walk::{Node, PtrMap, visit_distinct};
use crate::{
    BoundColumn, Expr, ExprNode, GroupStateTimeout, Grouping, JoinKind, LogicalPlan, Origin,
    PlanNode, ReadSource, ResolvedExpr, Scan, SetOperation, StatefulKind, StreamScan,
    WindowSpecRef,
};

/// How a streaming query writes its result to the sink (Spark's `OutputMode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum OutputMode {
    /// Only rows that will not change any more.
    #[default]
    Append,
    /// The rows that changed in the batch.
    Update,
    /// The whole result in every batch.
    Complete,
}

impl OutputMode {
    /// The mode `name` names, in any case.
    ///
    /// # Errors
    /// `STREAMING_OUTPUT_MODE.INVALID` for any other name.
    pub fn parse(name: &str) -> Result<Self, KrishivError> {
        [Self::Append, Self::Update, Self::Complete]
            .into_iter()
            .find(|m| m.name().eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                StreamingOutputModeInvalid {
                    output_mode: name.to_owned(),
                }
                .into()
            })
    }

    /// The mode's name as `outputMode(..)` takes it.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Append => "append",
            Self::Update => "update",
            Self::Complete => "complete",
        }
    }
}

/// Spark's `toString`: `Append`, `Update`, `Complete`.
impl fmt::Display for OutputMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Append => "Append",
            Self::Update => "Update",
            Self::Complete => "Complete",
        })
    }
}

/// The session settings [`check_streaming`] follows. The default is Spark's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamingRules {
    /// `spark.sql.streaming.unsupportedOperationCheck`: whether Spark's rules run at all.
    pub unsupported_operations: bool,
    /// `spark.sql.streaming.statefulOperator.checkCorrectness.enabled`: whether stateful operators whose rows a later
    /// one may drop fail the query; `false` only warns.
    pub correctness: bool,
    /// `spark.sql.streaming.stateStore.encodingFormat` is `avro`, which no operator here supports.
    pub avro_state: bool,
}

impl Default for StreamingRules {
    fn default() -> Self {
        Self {
            unsupported_operations: true,
            correctness: true,
            avro_state: false,
        }
    }
}

/// Refuses a batch action (`collect`, `count`, `write`) on a plan that reads a stream or that holds
/// `dropDuplicatesWithinWatermark`.
///
/// # Errors
/// `_LEGACY_ERROR_TEMP_3102` with Spark's text.
pub fn check_batch(plan: &LogicalPlan) -> Result<(), AnalysisError> {
    if plan.is_streaming() {
        return Err(refused(
            "Queries with streaming sources must be executed with writeStream.start(), or from a streaming table \
             or flow definition within a Spark Declarative Pipeline.",
            plan.origin,
        ));
    }
    let within = first(plan, &|p| {
        matches!(
            p.node,
            PlanNode::StreamDeduplicate {
                within_watermark: true,
                ..
            }
        )
    });
    match within {
        Some(p) => Err(refused(
            "dropDuplicatesWithinWatermark is not supported with batch DataFrames/DataSets",
            p.origin,
        )),
        None => Ok(()),
    }
}

/// Checks that the resolved `plan` can run as a streaming query in `mode`.
///
/// # Errors
/// Spark's error for what Spark refuses; `KRISHIV_UNSUPPORTED_FEATURE` for a node outside the allow-list.
pub fn check_streaming(
    plan: &LogicalPlan,
    mode: OutputMode,
    rules: StreamingRules,
) -> Result<(), AnalysisError> {
    let facts = Facts::of(plan);
    if rules.unsupported_operations {
        if !facts.streams(plan) {
            return Err(refused(
                "Queries without streaming sources cannot be executed with writeStream.start()",
                plan.origin,
            ));
        }
        if facts.get(plan).group_states > 1 {
            return Err(refused(
                "Multiple applyInPandasWithStates are not supported on a streaming DataFrames/Datasets",
                plan.origin,
            ));
        }
        if rules.avro_state {
            facts.check_avro_state(plan)?;
        }
        facts.check_output_mode(plan, mode)?;
    }
    for node in &facts.bottom_up {
        if rules.unsupported_operations {
            facts.check_node(plan, node, mode)?;
            facts.check_group_state(plan, node, mode)?;
            check_row_ids(node)?;
        }
        facts.check_allowed(node)?;
    }
    if rules.unsupported_operations {
        facts.check_correctness(plan, mode, rules.correctness)?;
    }
    Ok(())
}

/// Refuses, by name, a relation the analyzer keeps as written over a stream and that has no streaming form yet
/// (`Distinct` and `SetOp`): the optimizer takes resolved plans, which hold neither.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for the first one found.
pub fn refuse_kept_for_stream(plan: &LogicalPlan) -> Result<(), AnalysisError> {
    let kept = first(plan, &|p| {
        matches!(p.node, PlanNode::Distinct { .. } | PlanNode::SetOp { .. })
    });
    match kept {
        Some(p) => Err(unsupported(
            format!("{} in a streaming query", node_name(p)),
            p.origin,
        )),
        None => Ok(()),
    }
}

/// Spark's untyped streaming refusal.
fn refused(msg: impl Into<String>, origin: Origin) -> AnalysisError {
    AnalysisError::new(LegacyErrorTemp3102 { msg: msg.into() }, origin)
}

fn mode_refused(mode: OutputMode, operation: &str, origin: Origin) -> AnalysisError {
    AnalysisError::new(
        StreamingOutputModeUnsupportedOperation {
            output_mode: mode.name().to_owned(),
            operation: operation.to_owned(),
        },
        origin,
    )
}

/// What the subtree of a node holds, the node itself included. Subquery expressions are not part of it, as they are
/// not of Spark's `isStreaming`.
#[derive(Debug, Clone, Copy, Default)]
struct Fact {
    /// A streaming read.
    stream: bool,
    /// An aggregate over a stream.
    aggregate: bool,
    /// An aggregate over a stream, or a `DISTINCT` of one.
    grouped: bool,
    /// How many `applyInPandasWithState`s over a stream, a shared one once per use.
    group_states: u32,
    /// An `applyInPandasWithState` over a stream with an event-time timeout.
    event_timeout: bool,
}

/// The facts of every relation of a plan, and the order Spark checks them in.
struct Facts<'a> {
    of: PtrMap<*const LogicalPlan, Fact>,
    /// Each distinct relation once, children first.
    bottom_up: Vec<&'a LogicalPlan>,
}

impl<'a> Facts<'a> {
    fn of(root: &'a LogicalPlan) -> Self {
        let mut facts = Self {
            of: PtrMap::default(),
            bottom_up: Vec::new(),
        };
        // The definitions a `CteRef` can name; a definition is walked before its uses.
        let mut ctes: Vec<&'a LogicalPlan> = Vec::new();
        let mut stack = vec![(root, false)];
        while let Some((p, done)) = stack.pop() {
            if facts.of.contains_key(&std::ptr::from_ref(p)) {
                continue;
            }
            if !done {
                stack.push((p, true));
                if let PlanNode::WithCte { ctes: defs, .. } = &p.node {
                    ctes.extend(defs.iter().map(|d| &*d.plan));
                }
                let first = stack.len();
                p.for_each_child(&mut |c| stack.push((&**c, false)));
                stack[first..].reverse();
                continue;
            }
            let mut fact = Fact::default();
            p.for_each_child(&mut |c| {
                let child = facts.get(c);
                fact.stream |= child.stream;
                fact.aggregate |= child.aggregate;
                fact.grouped |= child.grouped;
                fact.event_timeout |= child.event_timeout;
                fact.group_states = fact.group_states.saturating_add(child.group_states);
            });
            match &p.node {
                PlanNode::StreamScan(_) => fact.stream = true,
                PlanNode::CteRef(r) => {
                    let def = ctes.iter().rev().find(|d| {
                        d.resolved_output()
                            .is_some_and(|out| out.iter().map(|c| &c.id).eq(&r.source))
                    });
                    if let Some(def) = def {
                        fact = facts.get(def);
                        // Counted at the definition, as Spark's reference is a leaf.
                        fact.group_states = 0;
                    }
                }
                PlanNode::Aggregate { .. } if fact.stream => {
                    fact.aggregate = true;
                    fact.grouped = true;
                }
                PlanNode::Distinct { .. } if fact.stream => fact.grouped = true,
                PlanNode::StatefulMap(m) if fact.stream => {
                    if let StatefulKind::GroupState { timeout, .. } = &m.kind {
                        fact.group_states = fact.group_states.saturating_add(1);
                        fact.event_timeout |= *timeout == GroupStateTimeout::EventTime;
                    }
                }
                _ => {}
            }
            facts.of.insert(std::ptr::from_ref(p), fact);
            facts.bottom_up.push(p);
        }
        facts
    }

    fn get(&self, p: &LogicalPlan) -> Fact {
        self.of
            .get(&std::ptr::from_ref(p))
            .copied()
            .unwrap_or_default()
    }

    fn streams(&self, p: &LogicalPlan) -> bool {
        self.get(p).stream
    }

    /// The stateful operator `p` is, by the name Spark's state-format refusal gives it (it has none for
    /// `transformWithState`, which it allows).
    fn stateful(&self, p: &LogicalPlan) -> Option<&'static str> {
        match &p.node {
            PlanNode::Aggregate { .. } if self.streams(p) => Some("aggregation"),
            PlanNode::Distinct { .. } if self.streams(p) => Some("distinct"),
            PlanNode::StreamDeduplicate {
                within_watermark, ..
            } if self.streams(p) => Some(if *within_watermark {
                "dropDuplicatesWithinWatermark"
            } else {
                "dropDuplicates"
            }),
            PlanNode::Join { left, right, .. } if self.streams(left) && self.streams(right) => {
                Some("join")
            }
            PlanNode::StatefulMap(m) if self.streams(p) => Some(m.kind.name()),
            _ => None,
        }
    }

    fn check_avro_state(&self, root: &LogicalPlan) -> Result<(), AnalysisError> {
        let refused_format = |p: &LogicalPlan| {
            let transform = matches!(
                &p.node,
                PlanNode::StatefulMap(m) if matches!(m.kind, StatefulKind::TransformWithState(_))
            );
            self.stateful(p).filter(|_| !transform)
        };
        match first(root, &|p| refused_format(p).is_some()).and_then(refused_format) {
            Some(operator) => Err(refused(
                format!(
                    "State store encoding format as avro is not supported for operator={operator} used within the \
                     query"
                ),
                root.origin,
            )),
            None => Ok(()),
        }
    }

    /// The output mode against the outermost aggregate over a stream.
    fn check_output_mode(&self, root: &LogicalPlan, mode: OutputMode) -> Result<(), AnalysisError> {
        let top = first(root, &|p| {
            self.streams(p)
                && matches!(
                    p.node,
                    PlanNode::Aggregate { .. } | PlanNode::Distinct { .. }
                )
        });
        let operation = match (mode, top) {
            (OutputMode::Append, Some(p)) if !appends(root, p) => {
                "streaming aggregations without watermark"
            }
            (OutputMode::Complete, None) => "no streaming aggregations",
            (OutputMode::Update, Some(p)) if groups_sessions(p) => {
                "session window streaming aggregations"
            }
            _ => return Ok(()),
        };
        Err(mode_refused(mode, operation, top.unwrap_or(root).origin))
    }

    /// Spark's rules for one relation.
    fn check_node(
        &self,
        root: &LogicalPlan,
        p: &LogicalPlan,
        mode: OutputMode,
    ) -> Result<(), AnalysisError> {
        let msg = match &p.node {
            // Spark's grouping-sets rule never fires: its analyzer has replaced them by an `Expand` by now.
            PlanNode::Aggregate {
                input, aggregates, ..
            } if self.streams(input) && aggregates.iter().any(|e| has_distinct_call(e)) => {
                "Distinct aggregations are not supported on streaming DataFrames/Datasets. Consider using \
                 approx_count_distinct() instead."
            }
            PlanNode::Join {
                left, right, kind, ..
            } => {
                return match join_refusal(*kind, self.streams(left), self.streams(right), mode) {
                    Some(msg) => Err(refused(msg, p.origin)),
                    None => Ok(()),
                };
            }
            PlanNode::CoGroupMap { left, right, .. }
                if self.streams(left) || self.streams(right) =>
            {
                "CoGrouping with a streaming DataFrame/Dataset is not supported"
            }
            PlanNode::Union { inputs, .. }
                if inputs.iter().any(|i| self.streams(i))
                    && !inputs.iter().all(|i| self.streams(i)) =>
            {
                "Union between streaming and batch DataFrames/Datasets is not supported"
            }
            PlanNode::SetOp {
                op: SetOperation::Except,
                right,
                ..
            } if self.streams(right) => {
                "Except on a streaming DataFrame/Dataset on the right is not supported"
            }
            PlanNode::SetOp {
                op: SetOperation::Intersect,
                ..
            } if self.streams(p) => "Intersect of streaming DataFrames/Datasets is not supported",
            PlanNode::StreamDeduplicate {
                input,
                within_watermark: true,
                ..
            } if self.streams(p) && !has_event_time(root, input) => {
                "dropDuplicatesWithinWatermark is not supported on streaming DataFrames/DataSets without watermark"
            }
            PlanNode::Limit { .. } if self.streams(p) && mode == OutputMode::Update => {
                "Limits are not supported on streaming DataFrames/Datasets in Update output mode"
            }
            // Also on a batch side: Spark's rule has no condition.
            PlanNode::Offset { .. } => "Offset is not supported on streaming DataFrames/Datasets",
            PlanNode::Sort { .. }
                if self.streams(p) && !(self.get(p).aggregate && mode == OutputMode::Complete) =>
            {
                "Sorting is not supported on streaming DataFrames/Datasets, unless it is on aggregated \
                 DataFrame/Dataset in Complete output mode"
            }
            PlanNode::Sample { .. } if self.streams(p) => {
                "Sampling is not supported on streaming DataFrames/Datasets"
            }
            PlanNode::Window { exprs, input, .. } if self.streams(p) && !is_session_step(p) => {
                return Err(window_refusal(exprs, input, &self.bottom_up, p.origin));
            }
            _ => return Ok(()),
        };
        Err(refused(msg, p.origin))
    }

    /// Spark's rules for `applyInPandasWithState`: its own output mode against the query's and its aggregates
    /// over a stream, then its timeout. `root` is the query.
    fn check_group_state(
        &self,
        root: &LogicalPlan,
        p: &LogicalPlan,
        mode: OutputMode,
    ) -> Result<(), AnalysisError> {
        let PlanNode::StatefulMap(m) = &p.node else {
            return Ok(());
        };
        let StatefulKind::GroupState { timeout, .. } = &m.kind else {
            return Ok(());
        };
        if !self.streams(p) {
            return Ok(());
        }
        let own = m.output_mode;
        let aggregated = self.get(root).grouped;
        let msg = if !aggregated && own != mode && own != OutputMode::Complete {
            format!(
                "applyInPandasWithState in {} mode is not supported with {mode} output mode on a streaming \
                 DataFrame/Dataset",
                own.name()
            )
        } else if aggregated && own == OutputMode::Update {
            "applyInPandasWithState in update mode is not supported with aggregation on a streaming DataFrame/Dataset"
                .to_owned()
        } else if self.get(p).grouped {
            "applyInPandasWithState in append mode is not supported after aggregation on a streaming DataFrame/Dataset"
                .to_owned()
        } else if *timeout == GroupStateTimeout::EventTime && !has_event_time(root, &m.input) {
            "Watermark must be specified in the query using '[Dataset/DataFrame].withWatermark()' for using event-time \
             timeout in a applyInPandasWithState. Event-time timeout not supported without watermark."
                .to_owned()
        } else {
            return Ok(());
        };
        Err(refused(msg, p.origin))
    }

    /// Krishiv's allow-list: `p` over a stream is a relation the streaming lowering knows, or may come to know.
    fn check_allowed(&self, p: &LogicalPlan) -> Result<(), AnalysisError> {
        let mut nested = false;
        p.for_each_expr(&mut |e| nested = nested || reads_stream(e));
        if nested {
            // The analyzer refuses it first; a plan built by hand reaches this.
            return Err(AnalysisError::new(
                InvalidSubqueryExpressionStreamingQuery {},
                p.origin,
            ));
        }
        if self.streams(p) && !allowed(p, |c| self.streams(c)) {
            return Err(unsupported(
                format!("{} in a streaming query", node_name(p)),
                p.origin,
            ));
        }
        Ok(())
    }

    /// Spark's `checkStreamingQueryGlobalWatermarkLimit`: a stateful operator above one that emits rows older than
    /// the watermark: an aggregate outside append mode, or an `applyInPandasWithState` with an event-time timeout.
    fn check_correctness(
        &self,
        root: &LogicalPlan,
        mode: OutputMode,
        fail: bool,
    ) -> Result<(), AnalysisError> {
        const MSG: &str = "Detected pattern of possible 'correctness' issue due to global watermark. The query contains \
             stateful operation which can emit rows older than the current watermark plus allowed late record delay, \
             which are \"late rows\" in downstream stateful operations and these rows can be discarded. Please refer \
             the programming guide doc for more details. If you understand the possible risk of correctness issue and \
             still need to run the query, you can disable this check by setting the config \
             `spark.sql.streaming.statefulOperator.checkCorrectness.enabled` to false.";
        let late = |c: &LogicalPlan| {
            let fact = self.get(c);
            fact.event_timeout || (fact.grouped && mode != OutputMode::Append)
        };
        let found = first(root, &|p| {
            let mut below = false;
            p.for_each_child(&mut |c| below = below || late(c));
            below && self.stateful(p).is_some()
        });
        match found {
            Some(_) if fail => Err(refused(MSG, root.origin)),
            Some(_) => {
                tracing::warn!("{MSG}");
                Ok(())
            }
            None => Ok(()),
        }
    }
}

/// The first relation of `root`, parents first, that `wanted` picks; subquery expressions are not searched.
fn first<'a>(
    root: &'a LogicalPlan,
    wanted: &dyn Fn(&LogicalPlan) -> bool,
) -> Option<&'a LogicalPlan> {
    let mut seen = crate::walk::PtrSet::default();
    let mut stack = vec![root];
    while let Some(p) = stack.pop() {
        if !seen.insert(std::ptr::from_ref(p)) {
            continue;
        }
        if wanted(p) {
            return Some(p);
        }
        let at = stack.len();
        p.for_each_child(&mut |c| stack.push(&**c));
        stack[at..].reverse();
    }
    None
}

/// Whether the aggregate or `DISTINCT` `p` of `root` can append its groups: a grouping key carries a watermark, so a
/// group is final once the watermark passes it.
fn appends(root: &LogicalPlan, p: &LogicalPlan) -> bool {
    let times = EventTimes::of(root);
    match &p.node {
        PlanNode::Aggregate {
            input, grouping, ..
        } => match grouping {
            Grouping::GroupBy(keys) => keys.iter().any(|k| times.marks_expr(input, k)),
            Grouping::Rollup(_) | Grouping::Cube(_) | Grouping::GroupingSets { .. } => false,
        },
        PlanNode::Distinct { input } => has_event_time(root, input),
        _ => false,
    }
}

/// Whether a column of `p`, a relation of `root`, carries a watermark.
fn has_event_time(root: &LogicalPlan, p: &LogicalPlan) -> bool {
    let times = EventTimes::of(root);
    p.resolved_output()
        .unwrap_or_default()
        .iter()
        .any(|c| times.delay_ms(p, c.id).is_some())
}

/// Spark's rules for a join, in Spark's order: the output mode of a join of two streams, then the join type.
fn join_refusal(kind: JoinKind, left: bool, right: bool, mode: OutputMode) -> Option<String> {
    let name = match kind {
        JoinKind::Inner => "Inner",
        JoinKind::Cross => "Cross",
        JoinKind::LeftOuter => "LeftOuter",
        JoinKind::RightOuter => "RightOuter",
        JoinKind::FullOuter => "FullOuter",
        JoinKind::LeftSemi => "LeftSemi",
        JoinKind::LeftAnti => "LeftAnti",
        // Not Spark `Join`s of an analyzed plan: the allow-list decides.
        JoinKind::Existence(_)
        | JoinKind::Single
        | JoinKind::LateralInner
        | JoinKind::LateralLeft => return None,
    };
    let outer = matches!(
        kind,
        JoinKind::LeftOuter | JoinKind::RightOuter | JoinKind::FullOuter
    );
    if left && right {
        if outer && mode != OutputMode::Append {
            return Some(format!(
                "{name} join between two streaming DataFrames/Datasets is not supported in {mode} output mode, only \
                 in Append output mode"
            ));
        }
        if matches!(kind, JoinKind::Inner | JoinKind::Cross | JoinKind::LeftSemi)
            && mode == OutputMode::Complete
        {
            return Some(format!(
                "{name} join between two streaming DataFrames/Datasets is not supported in {mode} output mode, only \
                 in Append and Update output modes"
            ));
        }
        if outer || kind == JoinKind::LeftSemi {
            // There is no watermark in the plan yet, so none can be in the keys.
            return Some(format!(
                "Stream-stream {name} join between two streaming DataFrame/Datasets is not supported without a \
                 watermark in the join keys, or a watermark on the nullable side and an appropriate range condition"
            ));
        }
    }
    match (kind, left, right) {
        (JoinKind::FullOuter, true, false) => Some(
            "FullOuter joins with streaming DataFrames/Datasets on the left and a static DataFrame/Dataset on the \
             right is not supported"
                .to_owned(),
        ),
        (JoinKind::FullOuter, false, true) => Some(
            "FullOuter joins with streaming DataFrames/Datasets on the right and a static DataFrame/Dataset on the \
             left is not supported"
                .to_owned(),
        ),
        (JoinKind::LeftAnti, _, true) => Some(
            "LeftAnti joins with a streaming DataFrame/Dataset on the right are not supported"
                .to_owned(),
        ),
        (JoinKind::LeftOuter | JoinKind::LeftSemi, false, true) => Some(format!(
            "{name} join with a streaming DataFrame/Dataset on the right and a static DataFrame/Dataset on the left \
             is not supported"
        )),
        (JoinKind::RightOuter, true, false) => Some(
            "RightOuter join with a streaming DataFrame/Dataset on the left and a static DataFrame/DataSet on the \
             right not supported"
                .to_owned(),
        ),
        _ => None,
    }
}

/// `monotonically_increasing_id()` in any relation of the query, a batch side included.
fn check_row_ids(p: &LogicalPlan) -> Result<(), AnalysisError> {
    let mut found = false;
    p.for_each_expr(&mut |e| {
        found = found
            || any_expr(e, &|e| {
                call(e).is_some_and(|f| builtin_name(f) == "monotonically_increasing_id")
            });
    });
    if found {
        return Err(refused(
            "Expression(s): monotonically_increasing_id() is not supported with streaming DataFrames/Datasets",
            p.origin,
        ));
    }
    Ok(())
}

/// The name the query gives a window function's column: the analyzer computes it as `_we<n>` and a projection above
/// the window renames it.
fn written_name(output: &BoundColumn, relations: &[&LogicalPlan]) -> String {
    relations
        .iter()
        .filter_map(|p| match &p.node {
            PlanNode::Project { exprs, .. } => Some(exprs),
            _ => None,
        })
        .flatten()
        .find_map(|e| match &e.node {
            ExprNode::Resolved(ResolvedExpr::Alias {
                expr,
                output: named,
            }) => match &expr.node {
                ExprNode::Resolved(ResolvedExpr::Column(c)) if c.id == output.id => {
                    Some(named.name.clone())
                }
                _ => None,
            },
            _ => None,
        })
        .unwrap_or_else(|| output.name.clone())
}

/// The relation that the column `id` of `input` is read from, as Spark qualifies the column: the nearest alias over
/// it, else its table's name. A column that a projection computes has none.
fn qualifier(input: &LogicalPlan, id: u64) -> Vec<String> {
    let mut seen = std::collections::HashSet::new();
    let mut stack = vec![(input, id)];
    while let Some((p, id)) = stack.pop() {
        if !seen.insert((std::ptr::from_ref(p), id)) {
            continue;
        }
        let holds = |out: &[BoundColumn]| out.iter().any(|c| c.id.0 == id);
        match &p.node {
            PlanNode::SubqueryAlias { alias, .. }
                if p.resolved_output().is_some_and(|out| holds(&out)) =>
            {
                return vec![alias.clone()];
            }
            PlanNode::Scan(Scan { source, output, .. })
            | PlanNode::StreamScan(StreamScan { source, output })
                if holds(output) =>
            {
                return match source {
                    ReadSource::Table { name, .. } => name.clone(),
                    ReadSource::Files { .. }
                    | ReadSource::Local(_)
                    | ReadSource::Connector { .. } => Vec::new(),
                };
            }
            PlanNode::Shift { input, offset } => {
                if let Some(id) = id.checked_sub(*offset) {
                    stack.push((input, id));
                }
            }
            _ => p.for_each_child(&mut |c| stack.push((&**c, id))),
        }
    }
    Vec::new()
}

/// `e` with each column named as Spark's `sql` writes it, after its relation (`s.value`).
fn qualified(e: &Arc<Expr>, input: &LogicalPlan) -> Arc<Expr> {
    let named = Arc::clone(e).transform_up(&mut |e| {
        let ExprNode::Resolved(ResolvedExpr::Column(c)) = &e.node else {
            return Ok::<_, std::convert::Infallible>(e);
        };
        let mut parts = qualifier(input, c.id.0);
        parts.push(c.name.clone());
        let parts: Vec<_> = parts
            .iter()
            .map(|p| quote_if_needed(p, NameRule::Spark4))
            .collect();
        let mut column = c.clone();
        column.name = parts.join(".");
        let mut e = Arc::unwrap_or_clone(e);
        e.node = ExprNode::Resolved(ResolvedExpr::Column(column));
        Ok(Arc::new(e))
    });
    match named {
        Ok(e) => e,
        Err(never) => match never {},
    }
}

/// The function of a window as Spark prints it: `rank`, `dense_rank` and `percent_rank` hold the window's order
/// expressions as arguments (`RankLike`).
fn window_function(function: &Expr, spec: &WindowSpecRef) -> String {
    if let (Some(f), WindowSpecRef::Spec(spec)) = (call(function), spec)
        && f.args.is_empty()
        && matches!(builtin_name(f), "rank" | "dense_rank" | "percent_rank")
    {
        let order: Vec<_> = spec
            .order_by
            .iter()
            .map(|o| pretty(&o.expr, None))
            .collect();
        return format!("{}({})", builtin_name(f), order.join(", "));
    }
    pretty(function, None)
}

/// Spark's refusal of the window functions of one relation over `input`: every function, column and window,
/// comma-separated.
///
/// A function over a column names it with its attribute id in Spark (`SUM(VALUE#12L)`); here it has none.
fn window_refusal(
    exprs: &[Arc<Expr>],
    input: &LogicalPlan,
    relations: &[&LogicalPlan],
    origin: Origin,
) -> AnalysisError {
    let (mut functions, mut columns, mut windows) = (Vec::new(), Vec::new(), Vec::new());
    for e in exprs {
        let (window, name) = match &e.node {
            ExprNode::Resolved(ResolvedExpr::Alias { expr, output }) => {
                (expr, written_name(output, relations))
            }
            _ => (e, pretty(e, None)),
        };
        let ExprNode::Window(w) = &window.node else {
            continue;
        };
        let text = pretty(&qualified(window, input), None).to_uppercase();
        functions.push(window_function(&w.function, &w.window).to_uppercase());
        columns.push(quote_parts(&[name]));
        windows.push(match &w.window {
            WindowSpecRef::Spec(_) => text
                .rsplit_once(" OVER ")
                .map_or_else(String::new, |(_, spec)| spec.to_owned()),
            _ => String::new(),
        });
    }
    AnalysisError::new(
        NonTimeWindowNotSupportedInStreaming {
            window_func: functions.join(","),
            column_name: columns.join(","),
            window_spec: windows.join(","),
        },
        origin,
    )
}

/// The prefix of the columns a `session_window` grouping is computed with (`time_window.rs`).
const SESSION_COLUMN: &str = "__sw_";

/// Whether `p` is one of the windows that a `session_window` grouping is written as.
fn is_session_step(p: &LogicalPlan) -> bool {
    let PlanNode::Window { exprs, .. } = &p.node else {
        return false;
    };
    exprs.iter().all(|e| {
        any_expr(e, &|e| {
            matches!(&e.node, ExprNode::Resolved(ResolvedExpr::Column(c)) if c.name.starts_with(SESSION_COLUMN))
        })
    })
}

/// Whether the aggregate `p` groups by a `session_window`: its rows come from the windows that compute one.
fn groups_sessions(p: &LogicalPlan) -> bool {
    let PlanNode::Aggregate { input, .. } = &p.node else {
        return false;
    };
    let mut at = input;
    loop {
        match &at.node {
            PlanNode::Window { .. } if is_session_step(at) => return true,
            PlanNode::Window { input, .. }
            | PlanNode::Project { input, .. }
            | PlanNode::Shift { input, .. }
            | PlanNode::Filter { input, .. } => at = input,
            _ => return false,
        }
    }
}

fn call(e: &Expr) -> Option<&crate::ResolvedFunction> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Function(f)) => Some(f),
        _ => None,
    }
}

fn has_distinct_call(e: &Expr) -> bool {
    any_expr(e, &|e| call(e).is_some_and(|f| f.distinct))
}

/// Whether `wanted` picks `root` or an expression inside it; subquery plans are not searched.
fn any_expr(root: &Expr, wanted: &dyn Fn(&Expr) -> bool) -> bool {
    let mut seen = crate::walk::PtrSet::default();
    let mut stack = vec![root];
    while let Some(e) = stack.pop() {
        if !seen.insert(std::ptr::from_ref(e)) {
            continue;
        }
        if wanted(e) {
            return true;
        }
        e.for_each_child(&mut |c| stack.push(&**c));
    }
    false
}

impl super::resolve::Resolver<'_> {
    /// Whether the resolved plan `p` reads a stream, through a reference to a `WITH` definition too.
    pub(super) fn streams(&self, p: &LogicalPlan) -> bool {
        self.saw_stream
            && visit_distinct(Node::Plan(p), |n| match n {
                Node::Plan(p) => match &p.node {
                    PlanNode::StreamScan(_) => std::ops::ControlFlow::Break(()),
                    PlanNode::CteRef(r)
                        if r.source.iter().any(|id| self.streaming_ctes.contains(id)) =>
                    {
                        std::ops::ControlFlow::Break(())
                    }
                    _ => std::ops::ControlFlow::Continue(()),
                },
                Node::Expr(_) => std::ops::ControlFlow::Continue(()),
            })
            .is_break()
    }
}

/// Whether a subquery inside `e` reads a stream.
fn reads_stream(e: &Expr) -> bool {
    visit_distinct(Node::Expr(e), |n| match n {
        Node::Plan(p) if matches!(p.node, PlanNode::StreamScan(_)) => {
            std::ops::ControlFlow::Break(())
        }
        _ => std::ops::ControlFlow::Continue(()),
    })
    .is_break()
}

/// Whether the relation `p`, which reads a stream, may be in a streaming query. Every relation is named here, so a
/// new one does not compile until it is placed.
fn allowed(p: &LogicalPlan, streams: impl Fn(&LogicalPlan) -> bool) -> bool {
    match &p.node {
        PlanNode::StreamScan(_)
        | PlanNode::Project { .. }
        | PlanNode::WithColumns { .. }
        | PlanNode::Filter { .. }
        | PlanNode::Aggregate { .. }
        | PlanNode::Sort { .. }
        | PlanNode::Limit { .. }
        | PlanNode::SubqueryAlias { .. }
        // The analyzer's second instance of a shared subtree.
        | PlanNode::Shift { .. }
        | PlanNode::WithCte { .. }
        | PlanNode::CteRef(_)
        | PlanNode::Hint { .. }
        | PlanNode::ColumnNames { .. }
        | PlanNode::PipeOperator { .. }
        | PlanNode::Repartition { .. }
        | PlanNode::EventTimeWatermark { .. }
        | PlanNode::StreamDeduplicate { .. }
        | PlanNode::CollectMetrics { .. }
        | PlanNode::JoinHint { .. }
        | PlanNode::SecurityBarrier { .. }
        | PlanNode::Union { .. }
        | PlanNode::Distinct { .. }
        | PlanNode::Expand { .. }
        | PlanNode::Unpivot { .. }
        | PlanNode::Generate { .. }
        | PlanNode::MapPartitions { .. } => true,
        PlanNode::SetOp { op, .. } => *op == SetOperation::Except,
        // The initial state is read once, before the first batch.
        PlanNode::StatefulMap(m) => m.initial_state.as_ref().is_none_or(|i| !streams(&i.input)),
        PlanNode::Window { .. } => is_session_step(p),
        PlanNode::Join { right, kind, .. } => match kind {
            JoinKind::Inner
            | JoinKind::LeftOuter
            | JoinKind::RightOuter
            | JoinKind::FullOuter
            | JoinKind::LeftSemi
            | JoinKind::LeftAnti
            | JoinKind::Cross => true,
            // Spark's right side is a subquery, which cannot read a stream.
            JoinKind::LateralInner | JoinKind::LateralLeft => !streams(right),
            JoinKind::Existence(_) | JoinKind::Single => false,
        },
        // Batch reads and rows: never over a stream.
        PlanNode::Read(_)
        | PlanNode::Sql { .. }
        | PlanNode::Scan(_)
        | PlanNode::OneRowRelation
        | PlanNode::InlineTable { .. }
        | PlanNode::Range { .. }
        | PlanNode::TableFunction { .. }
        | PlanNode::MetricViewRead { .. }
        // Refused by Spark on a stream, or of no meaning on one.
        | PlanNode::Offset { .. }
        | PlanNode::Tail { .. }
        | PlanNode::Sample { .. }
        | PlanNode::CoGroupMap { .. }
        // Not decided yet, or written only by the optimizer.
        | PlanNode::PartialAggregate { .. }
        | PlanNode::AsOfJoin { .. }
        | PlanNode::Zip { .. }
        | PlanNode::ReplicateRows { .. }
        | PlanNode::Pivot { .. }
        | PlanNode::UnionLoop { .. }
        | PlanNode::UnionLoopRef { .. }
        | PlanNode::GroupMap { .. }
        | PlanNode::PythonTableFunction { .. } => false,
    }
}

/// The relation's variant name: the first word of its debug text, which is not written further than that.
fn node_name(p: &LogicalPlan) -> String {
    struct FirstWord(String);
    impl fmt::Write for FirstWord {
        fn write_str(&mut self, s: &str) -> fmt::Result {
            for c in s.chars() {
                if !c.is_alphanumeric() {
                    return Err(fmt::Error);
                }
                self.0.push(c);
            }
            Ok(())
        }
    }
    let mut name = FirstWord(String::new());
    // The error is how the writer stops.
    let _stopped = fmt::Write::write_fmt(&mut name, format_args!("{:?}", p.node));
    name.0
}
