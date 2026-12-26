// SPDX-License-Identifier: Apache-2.0
//! Streaming output modes and the check that refuses a query shape a mode cannot run, as Spark 4.2.0's
//! `UnsupportedOperationChecker.checkForStreaming` and `checkStreamingQueryGlobalWatermarkLimit` do (S5 step D).
//!
//! The check runs over a [`ShapeNode`] tree: a summary of the analyzed streaming plan that keeps only what
//! the rules read (which leaves are streaming, which grouping keys carry a watermark, the join kinds). The
//! analyzer that builds streaming plans (S15) builds this summary from its plan. Rules not ported yet, because
//! no Krishiv plan can produce their nodes: `[flat]mapGroupsWithState`, `applyInPandasWithState`,
//! `transformWithState`, the state-store Avro encoding check, CDC post-processing, non-time windows,
//! `monotonically_increasing_id`, commands, `CoGroup` and `ExistenceJoin`.

use std::fmt;

use krishiv_common::error::{
    KrishivError, LegacyErrorTemp3102, StreamingOutputModeUnsupportedOperation,
};

/// When a streaming query writes rows to its sink (Spark's `OutputMode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OutputMode {
    /// Only rows that will never change again.
    Append,
    /// The whole result table, every trigger.
    Complete,
    /// The rows that changed since the last trigger.
    Update,
}

impl fmt::Display for OutputMode {
    /// Spark's `InternalOutputModes` object name: `Append`, `Complete` or `Update`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            OutputMode::Append => "Append",
            OutputMode::Complete => "Complete",
            OutputMode::Update => "Update",
        })
    }
}

/// A join type, printed as Spark's `JoinType` objects print in the checker's messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JoinKind {
    /// `Inner`.
    Inner,
    /// `Cross`.
    Cross,
    /// `LeftOuter`.
    LeftOuter,
    /// `RightOuter`.
    RightOuter,
    /// `FullOuter`.
    FullOuter,
    /// `LeftSemi`.
    LeftSemi,
    /// `LeftAnti`.
    LeftAnti,
}

impl JoinKind {
    fn is_inner_like(self) -> bool {
        matches!(self, JoinKind::Inner | JoinKind::Cross)
    }
}

impl fmt::Display for JoinKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            JoinKind::Inner => "Inner",
            JoinKind::Cross => "Cross",
            JoinKind::LeftOuter => "LeftOuter",
            JoinKind::RightOuter => "RightOuter",
            JoinKind::FullOuter => "FullOuter",
            JoinKind::LeftSemi => "LeftSemi",
            JoinKind::LeftAnti => "LeftAnti",
        })
    }
}

/// One node of a streaming plan, reduced to what the output-mode rules read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShapeNode {
    /// A relation: a streaming source, or a batch (static) one.
    Source {
        /// Whether the relation is a streaming source.
        streaming: bool,
    },
    /// A node no rule looks at (project, filter, `withWatermark`, alias).
    Pass(Box<ShapeNode>),
    /// `GROUP BY` (Spark's `Aggregate`).
    Aggregate {
        /// The input.
        child: Box<ShapeNode>,
        /// A grouping key is an attribute carrying a watermark (the event-time column or a window over it).
        grouping_has_watermark: bool,
        /// A grouping key is a session window.
        session_window: bool,
        /// An aggregate function is `DISTINCT` (`count(DISTINCT x)`).
        distinct_aggregate: bool,
        /// The grouping is `GROUPING SETS`, `CUBE` or `ROLLUP`.
        grouping_sets: bool,
    },
    /// `SELECT DISTINCT` before it becomes an aggregate (Spark: `Aggregate(c.output, c.output, c)`).
    Distinct {
        /// The input.
        child: Box<ShapeNode>,
        /// An input column carries a watermark; it is then a grouping key that does (as Spark keeps the
        /// `EventTimeWatermark.delayKey` metadata on the child's output attributes).
        child_has_watermark: bool,
    },
    /// `dropDuplicates`.
    Deduplicate {
        /// The input.
        child: Box<ShapeNode>,
        /// A key carries a watermark (the deduplication is stateful in event time).
        keys_have_event_time: bool,
    },
    /// `dropDuplicatesWithinWatermark`.
    DeduplicateWithinWatermark {
        /// The input.
        child: Box<ShapeNode>,
        /// The input has a column carrying a watermark.
        child_has_watermark: bool,
    },
    /// A join.
    Join {
        /// The left input.
        left: Box<ShapeNode>,
        /// The right input.
        right: Box<ShapeNode>,
        /// The join type.
        kind: JoinKind,
        /// For a stream-stream outer or semi join: a watermark is in the join keys, or the nullable side has
        /// one and the condition bounds the other side's state (Spark's `StreamingJoinHelper`).
        watermark_bound: bool,
    },
    /// `UNION` of any number of inputs.
    Union(Vec<ShapeNode>),
    /// `EXCEPT`.
    Except(Box<ShapeNode>, Box<ShapeNode>),
    /// `INTERSECT`.
    Intersect(Box<ShapeNode>, Box<ShapeNode>),
    /// `LIMIT`.
    Limit(Box<ShapeNode>),
    /// `OFFSET`.
    Offset(Box<ShapeNode>),
    /// `ORDER BY`.
    Sort(Box<ShapeNode>),
    /// `TABLESAMPLE` / `sample`.
    Sample(Box<ShapeNode>),
}

impl ShapeNode {
    fn children(&self) -> Vec<&ShapeNode> {
        match self {
            ShapeNode::Source { .. } => Vec::new(),
            ShapeNode::Pass(c)
            | ShapeNode::Distinct { child: c, .. }
            | ShapeNode::Limit(c)
            | ShapeNode::Offset(c)
            | ShapeNode::Sort(c)
            | ShapeNode::Sample(c)
            | ShapeNode::Aggregate { child: c, .. }
            | ShapeNode::Deduplicate { child: c, .. }
            | ShapeNode::DeduplicateWithinWatermark { child: c, .. } => vec![c],
            ShapeNode::Join { left, right, .. } => vec![left, right],
            ShapeNode::Except(l, r) | ShapeNode::Intersect(l, r) => vec![l, r],
            ShapeNode::Union(cs) => cs.iter().collect(),
        }
    }

    /// Whether any leaf under this node is a streaming source (Spark's `isStreaming`).
    #[must_use]
    pub fn is_streaming(&self) -> bool {
        match self {
            ShapeNode::Source { streaming } => *streaming,
            other => other.children().iter().any(|c| c.is_streaming()),
        }
    }

    /// Nodes in pre-order (Spark's `foreach` / `collect` / `find`).
    fn pre_order(&self) -> Vec<&ShapeNode> {
        let mut out = Vec::new();
        let mut stack = vec![self];
        while let Some(n) = stack.pop() {
            out.push(n);
            stack.extend(n.children().into_iter().rev());
        }
        out
    }

    /// Nodes in post-order, children left to right first (Spark's `foreachUp`).
    fn post_order(&self) -> Vec<&ShapeNode> {
        let mut out = Vec::new();
        let mut stack = vec![(self, false)];
        while let Some((n, expanded)) = stack.pop() {
            if expanded {
                out.push(n);
            } else {
                stack.push((n, true));
                stack.extend(n.children().into_iter().rev().map(|c| (c, false)));
            }
        }
        out
    }

    /// A streaming aggregate, `Distinct` counted as one.
    fn is_streaming_aggregate(&self) -> bool {
        matches!(
            self,
            ShapeNode::Aggregate { .. } | ShapeNode::Distinct { .. }
        ) && self.is_streaming()
    }

    /// Spark's `isStatefulOperation`, for the nodes a [`ShapeNode`] can be.
    fn is_stateful(&self) -> bool {
        match self {
            ShapeNode::Aggregate { .. }
            | ShapeNode::Distinct { .. }
            | ShapeNode::DeduplicateWithinWatermark { .. } => self.is_streaming(),
            ShapeNode::Join { left, right, .. } => left.is_streaming() && right.is_streaming(),
            ShapeNode::Deduplicate {
                keys_have_event_time,
                ..
            } => *keys_have_event_time && self.is_streaming(),
            _ => false,
        }
    }
}

const SORT_REFUSED: &str = "Sorting is not supported on streaming DataFrames/Datasets, unless it is on \
                            aggregated DataFrame/Dataset in Complete output mode";

const GLOBAL_WATERMARK_REFUSED: &str = "Detected pattern of possible 'correctness' issue due to global \
watermark. The query contains stateful operation which can emit rows older than the current watermark plus \
allowed late record delay, which are \"late rows\" in downstream stateful operations and these rows can be \
discarded. Please refer the programming guide doc for more details. If you understand the possible risk of \
correctness issue and still need to run the query, you can disable this check by setting the config \
`spark.sql.streaming.statefulOperator.checkCorrectness.enabled` to false.";

fn refuse(msg: impl Into<String>) -> KrishivError {
    LegacyErrorTemp3102 { msg: msg.into() }.into()
}

fn refuse_mode(mode: OutputMode, operation: &str) -> KrishivError {
    StreamingOutputModeUnsupportedOperation {
        output_mode: mode.to_string().to_ascii_lowercase(),
        operation: operation.to_owned(),
    }
    .into()
}

/// Refuses `plan` when Spark 4.2.0 refuses to start it in `mode`, with Spark's error.
///
/// `check_correctness` is `spark.sql.streaming.statefulOperator.checkCorrectness.enabled` (default `true`): when
/// it is `false`, a stateful operator after one that can emit rows below the global watermark is allowed.
///
/// # Errors
/// `STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION` (42KDE) for a mode the aggregates cannot run in, and
/// `_LEGACY_ERROR_TEMP_3102` (Spark's message as `msg`) for an operation streaming does not support; the first
/// rule that fails, in Spark's order.
pub fn check_streaming(
    plan: &ShapeNode,
    mode: OutputMode,
    check_correctness: bool,
) -> Result<(), KrishivError> {
    if !plan.is_streaming() {
        return Err(refuse(
            "Queries without streaming sources cannot be executed with writeStream.start()",
        ));
    }
    check_mode(plan, mode)?;
    for node in plan.post_order() {
        check_node(node, mode)?;
    }
    if check_correctness {
        check_global_watermark_limit(plan, mode)?;
    }
    Ok(())
}

/// The output-mode switch: Spark reads only the first streaming aggregate in pre-order.
fn check_mode(plan: &ShapeNode, mode: OutputMode) -> Result<(), KrishivError> {
    let first = plan
        .pre_order()
        .into_iter()
        .find(|n| n.is_streaming_aggregate());
    match (mode, first) {
        (OutputMode::Append, Some(agg)) => {
            // A `Distinct` groups on its input columns: a watermark key when one of them carries a watermark.
            let has_watermark = matches!(
                agg,
                ShapeNode::Aggregate {
                    grouping_has_watermark: true,
                    ..
                } | ShapeNode::Distinct {
                    child_has_watermark: true,
                    ..
                }
            );
            if !has_watermark {
                return Err(refuse_mode(
                    mode,
                    "streaming aggregations without watermark",
                ));
            }
        }
        (
            OutputMode::Update,
            Some(ShapeNode::Aggregate {
                session_window: true,
                ..
            }),
        ) => {
            return Err(refuse_mode(mode, "session window streaming aggregations"));
        }
        (OutputMode::Complete, None) => {
            return Err(refuse_mode(mode, "no streaming aggregations"));
        }
        _ => {}
    }
    Ok(())
}

/// Whether `node` gives the whole result every trigger (Spark's `containsCompleteData`: only `Aggregate`
/// counts, not `Distinct`).
fn contains_complete_data(node: &ShapeNode, mode: OutputMode) -> bool {
    !node.is_streaming()
        || (mode == OutputMode::Complete
            && node
                .pre_order()
                .into_iter()
                .any(|n| matches!(n, ShapeNode::Aggregate { .. }) && n.is_streaming()))
}

fn check_node(node: &ShapeNode, mode: OutputMode) -> Result<(), KrishivError> {
    match node {
        ShapeNode::Aggregate {
            child,
            distinct_aggregate,
            grouping_sets,
            ..
        } => {
            if child.is_streaming() && *distinct_aggregate {
                return Err(refuse(
                    "Distinct aggregations are not supported on streaming DataFrames/Datasets. \
                     Consider using approx_count_distinct() instead.",
                ));
            }
            if child.is_streaming() && *grouping_sets {
                return Err(refuse(
                    "Grouping Sets is not supported on streaming DataFrames/Datasets",
                ));
            }
        }
        ShapeNode::Join {
            left,
            right,
            kind,
            watermark_bound,
        } => check_join(left, right, *kind, *watermark_bound, mode)?,
        ShapeNode::DeduplicateWithinWatermark {
            child_has_watermark: false,
            ..
        } if node.is_streaming() => {
            return Err(refuse(
                "dropDuplicatesWithinWatermark is not supported on streaming DataFrames/DataSets \
                 without watermark",
            ));
        }
        ShapeNode::Union(children) => {
            let streaming = children.iter().filter(|c| c.is_streaming()).count();
            if streaming > 0 && streaming < children.len() {
                return Err(refuse(
                    "Union between streaming and batch DataFrames/Datasets is not supported",
                ));
            }
        }
        ShapeNode::Except(_, right) if right.is_streaming() => {
            return Err(refuse(
                "Except on a streaming DataFrame/Dataset on the right is not supported",
            ));
        }
        ShapeNode::Intersect(left, right) if left.is_streaming() || right.is_streaming() => {
            return Err(refuse(
                "Intersect of streaming DataFrames/Datasets is not supported",
            ));
        }
        ShapeNode::Limit(child) if child.is_streaming() && mode == OutputMode::Update => {
            return Err(refuse(
                "Limits are not supported on streaming DataFrames/Datasets in Update output mode",
            ));
        }
        ShapeNode::Offset(_) => {
            return Err(refuse(
                "Offset is not supported on streaming DataFrames/Datasets",
            ));
        }
        ShapeNode::Sort(_) if !contains_complete_data(node, mode) => {
            return Err(refuse(SORT_REFUSED));
        }
        ShapeNode::Sample(child) if child.is_streaming() => {
            return Err(refuse(
                "Sampling is not supported on streaming DataFrames/Datasets",
            ));
        }
        _ => {}
    }
    Ok(())
}

fn check_join(
    left: &ShapeNode,
    right: &ShapeNode,
    kind: JoinKind,
    watermark_bound: bool,
    mode: OutputMode,
) -> Result<(), KrishivError> {
    let (ls, rs) = (left.is_streaming(), right.is_streaming());
    if ls && rs {
        match kind {
            JoinKind::LeftOuter | JoinKind::RightOuter | JoinKind::FullOuter
                if mode != OutputMode::Append =>
            {
                return Err(refuse(format!(
                    "{kind} join between two streaming DataFrames/Datasets is not supported in \
                     {mode} output mode, only in Append output mode"
                )));
            }
            JoinKind::Inner | JoinKind::Cross | JoinKind::LeftSemi
                if mode == OutputMode::Complete =>
            {
                return Err(refuse(format!(
                    "{kind} join between two streaming DataFrames/Datasets is not supported in \
                     {mode} output mode, only in Append and Update output modes"
                )));
            }
            _ => {}
        }
    }
    let stream_stream_bound = || {
        if watermark_bound {
            Ok(())
        } else {
            Err(refuse(format!(
                "Stream-stream {kind} join between two streaming DataFrame/Datasets is not supported \
                 without a watermark in the join keys, or a watermark on the nullable side and an \
                 appropriate range condition"
            )))
        }
    };
    match kind {
        k if k.is_inner_like() => Ok(()),
        JoinKind::FullOuter => match (ls, rs) {
            (true, false) => Err(refuse(
                "FullOuter joins with streaming DataFrames/Datasets on the left and a static \
                 DataFrame/Dataset on the right is not supported",
            )),
            (false, true) => Err(refuse(
                "FullOuter joins with streaming DataFrames/Datasets on the right and a static \
                 DataFrame/Dataset on the left is not supported",
            )),
            (true, true) => stream_stream_bound(),
            (false, false) => Ok(()),
        },
        JoinKind::LeftAnti if rs => Err(refuse(
            "LeftAnti joins with a streaming DataFrame/Dataset on the right are not supported",
        )),
        JoinKind::LeftOuter | JoinKind::LeftSemi => match (ls, rs) {
            (false, true) => Err(refuse(format!(
                "{kind} join with a streaming DataFrame/Dataset on the right and a static \
                 DataFrame/Dataset on the left is not supported"
            ))),
            (true, true) => stream_stream_bound(),
            _ => Ok(()),
        },
        JoinKind::RightOuter => match (ls, rs) {
            (true, false) => Err(refuse(
                "RightOuter join with a streaming DataFrame/Dataset on the left and a static \
                 DataFrame/DataSet on the right not supported",
            )),
            (true, true) => stream_stream_bound(),
            _ => Ok(()),
        },
        _ => Ok(()),
    }
}

/// Spark's `ifCannotBeFollowedByStatefulOperation`, for the nodes a [`ShapeNode`] can be.
fn cannot_be_followed_by_stateful(node: &ShapeNode, mode: OutputMode) -> bool {
    mode != OutputMode::Append && node.is_streaming_aggregate()
}

/// Spark's `checkStreamingQueryGlobalWatermarkLimit` with the check enabled: a stateful operator above an
/// aggregate that runs in Update or Complete mode may see its rows as late.
fn check_global_watermark_limit(plan: &ShapeNode, mode: OutputMode) -> Result<(), KrishivError> {
    for node in plan.pre_order() {
        if node.is_stateful()
            && node
                .pre_order()
                .into_iter()
                .skip(1)
                .any(|d| cannot_be_followed_by_stateful(d, mode))
        {
            return Err(refuse(GLOBAL_WATERMARK_REFUSED));
        }
    }
    Ok(())
}

/// What the crate root re-exports from this module.
pub(crate) mod exports {
    pub use super::{JoinKind, OutputMode, ShapeNode, check_streaming};
}

#[cfg(test)]
mod tests;
