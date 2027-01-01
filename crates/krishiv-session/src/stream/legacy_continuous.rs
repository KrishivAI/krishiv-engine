// SPDX-License-Identifier: Apache-2.0
//! What Spark refuses under `Trigger.Continuous`, its older low-latency trigger, in Spark's order and with its errors.
//!
//! Spark runs the trigger only into a sink that takes continuous writes ([`takes_continuous_writes`]). For those
//! `start()` raises the refusals of [`check_plan`] and [`check_evolution`]. The rest is found on the query's own
//! thread ([`refusal`], [`unknown_trigger`]), so there `start()` returns a query that ends with the error.
//! `foreachBatch` is refused before all of these, by the writer (`_LEGACY_ERROR_TEMP_1195`).
//!
//! The rules are those of Spark 4.2 and 4.3 (`UnsupportedOperationChecker.checkForContinuous`,
//! `StreamingQueryManager`, `ContinuousExecution`). What is not certain to be refused gives no Spark error here: the
//! engine runs no continuous query yet, and its own refusal follows.

use std::collections::HashSet;

use krishiv_common::error::{
    KrishivError, KrishivStreamTriggerUnsupported, LegacyErrorTemp2253, LegacyErrorTemp3102,
    StreamingQueryEvolutionErrorContinuousProcessingNotSupported,
};
use krishiv_plan::analyzer::SparkProfile;
use krishiv_plan::{
    Expr, ExprNode, LogicalPlan, PlanNode, ReadSource, ResolvedExpr, generator_arg,
};

/// Whether Spark's sink `name` takes continuous writes (`SupportsWrite`). The memory sink, `foreachBatch` and the file
/// formats are sinks of the old interface.
pub(crate) fn takes_continuous_writes(name: &str) -> bool {
    matches!(name, "console" | "foreach" | "noop" | "kafka")
}

/// Spark's check of the plan, which comes after the checks of every streaming query and is part of its
/// `unsupportedOperationCheck`: projections and filters over a source that is not a file source, and no clock.
pub(crate) fn check_plan(root: &LogicalPlan) -> Result<(), KrishivError> {
    let refused = |what: &str| {
        LegacyErrorTemp3102 {
            msg: format!("Continuous processing does not support {what}."),
        }
        .into()
    };
    for p in children_first(root) {
        match node(p) {
            Node::Allowed => {}
            Node::Refused(name) => return Err(refused(&format!("{name} operations"))),
            // Spark may refuse this node, or one it has in its place, with a name that is not known here.
            Node::Unknown => return Ok(()),
        }
        if reads_clock(p) {
            return Err(refused("current time operations"));
        }
    }
    Ok(())
}

/// Sink evolution, which Spark refuses from 4.3 on: a continuous query would not store the sinks' names.
pub(crate) fn check_evolution(
    profile: SparkProfile,
    sink_evolution: bool,
) -> Result<(), KrishivError> {
    if sink_evolution && matches!(profile, SparkProfile::V4_3) {
        return Err(StreamingQueryEvolutionErrorContinuousProcessingNotSupported {}.into());
    }
    Ok(())
}

/// The error that a started query into the sink `sink` ends with. `None` when Spark runs the query, and when it is not
/// certain that it does not.
pub(super) fn refusal(root: &LogicalPlan, sink: &str, interval_ms: u64) -> Option<KrishivError> {
    if !takes_continuous_writes(sink) {
        return Some(unknown_trigger(interval_ms));
    }
    let plans = children_first(root);
    for p in &plans {
        if let PlanNode::StreamScan(scan) = &p.node {
            match source(&scan.source) {
                Source::Continuous => {}
                Source::Refused(name) => {
                    return Some(
                        LegacyErrorTemp2253 {
                            source_name: name.to_owned(),
                        }
                        .into(),
                    );
                }
                Source::Unknown => return None,
            }
        }
    }
    // Only with `unsupportedOperationCheck` off does a plan that reads the clock get this far.
    plans.iter().any(|p| reads_clock(p)).then(|| {
        KrishivStreamTriggerUnsupported {
            reason: "CurrentTimestamp, Now, CurrentDate and LocalTimestamp not yet supported for continuous processing"
                .to_owned(),
        }
        .into()
    })
}

/// How a query ends whose sink takes no continuous writes: Spark runs it in batches, and those do not know the trigger.
pub(crate) fn unknown_trigger(interval_ms: u64) -> KrishivError {
    KrishivStreamTriggerUnsupported {
        reason: format!("Unknown type of trigger: ContinuousTrigger({interval_ms})"),
    }
    .into()
}

/// What continuous processing says of a source.
#[derive(Debug, PartialEq, Eq)]
enum Source {
    Continuous,
    /// Spark's name of a source that only runs in batches.
    Refused(&'static str),
    /// Not a source of Spark's, or a file source, which only gets past [`check_plan`] when that check is off.
    Unknown,
}

fn source(source: &ReadSource) -> Source {
    match source {
        ReadSource::Files { format, .. } => match format.as_str() {
            "rate" | "socket" => Source::Continuous,
            "rate-micro-batch" => Source::Refused("rate-micro-batch"),
            _ => Source::Unknown,
        },
        ReadSource::Connector { name, .. } if name == "kafka" => Source::Continuous,
        _ => Source::Unknown,
    }
}

/// What Spark's check says of a node.
#[derive(Debug, PartialEq, Eq)]
enum Node {
    Allowed,
    /// Spark's name of the node.
    Refused(&'static str),
    /// Spark's plan may hold another node here.
    Unknown,
}

fn node(p: &LogicalPlan) -> Node {
    let name = match &p.node {
        PlanNode::Project { .. }
        | PlanNode::Filter { .. }
        | PlanNode::SubqueryAlias { .. }
        // Nodes that only this engine has; their inputs are checked.
        | PlanNode::Shift { .. }
        | PlanNode::SecurityBarrier { .. } => return Node::Allowed,
        PlanNode::StreamScan(scan) => match &scan.source {
            ReadSource::Files { format, .. } if crate::streaming::is_file_format(format) => {
                "StreamingRelation"
            }
            _ => return Node::Allowed,
        },
        PlanNode::EventTimeWatermark { .. } => "EventTimeWatermark",
        PlanNode::Aggregate { .. } => "Aggregate",
        PlanNode::Distinct { .. } => "Distinct",
        PlanNode::StreamDeduplicate {
            within_watermark, ..
        } => {
            if *within_watermark {
                "DeduplicateWithinWatermark"
            } else {
                "Deduplicate"
            }
        }
        PlanNode::Union { .. } => "Union",
        PlanNode::Join { .. } => "Join",
        // Spark's limit is a `GlobalLimit` over a `LocalLimit`, and the lower one is checked first.
        PlanNode::Limit { .. } => "LocalLimit",
        PlanNode::Offset { .. } => "Offset",
        PlanNode::Sort { .. } => "Sort",
        PlanNode::Window { .. } => "Window",
        PlanNode::Generate { input, arg, .. } => match time_windows(input, arg) {
            None => "Generate",
            // Spark computes the one window of a row in a projection, and several with an `Expand`.
            Some(Windows::One) => return Node::Allowed,
            Some(Windows::Several) => "Expand",
        },
        // Without expressions it is Spark's `Repartition` or a rebalance.
        PlanNode::Repartition { exprs, .. } if !exprs.is_empty() => "RepartitionByExpression",
        PlanNode::Sample { .. } => "Sample",
        PlanNode::Range { .. } => "Range",
        PlanNode::OneRowRelation => "OneRowRelation",
        PlanNode::CollectMetrics { .. } => "CollectMetrics",
        PlanNode::Expand { .. } => "Expand",
        _ => return Node::Unknown,
    };
    Node::Refused(name)
}

/// How many windows `window()` gives a row.
pub(super) enum Windows {
    One,
    Several,
}

/// The windows that a generator over `input` makes of `arg`, if it is the analyzer's form of `window()`. A resolved
/// generator reads a column, which the projection below it computes.
pub(super) fn time_windows(input: &LogicalPlan, arg: &Expr) -> Option<Windows> {
    let column = generator_arg(arg);
    let computed = match &input.node {
        PlanNode::Project { exprs, .. } => exprs.iter().find(|e| {
            matches!(&e.node, ExprNode::Resolved(ResolvedExpr::Alias { output, .. }) if Some(output.id) == column)
        }),
        _ => None,
    };
    let mut stack = vec![computed.map_or(arg, |e| &**e)];
    while let Some(e) = stack.pop() {
        if let ExprNode::Resolved(ResolvedExpr::Function(f)) = &e.node
            && f.id.name() == "__time_windows"
            && let [_, window, slide, ..] = f.args.as_slice()
        {
            return Some(if window == slide {
                Windows::One
            } else {
                Windows::Several
            });
        }
        e.for_each_child(&mut |c| stack.push(&**c));
    }
    None
}

/// Whether an expression of `p` itself reads the clock. Plans inside subquery expressions are not entered, as in Spark.
fn reads_clock(p: &LogicalPlan) -> bool {
    let mut stack: Vec<&Expr> = Vec::new();
    p.for_each_expr(&mut |e| stack.push(&**e));
    while let Some(e) = stack.pop() {
        if let ExprNode::Resolved(ResolvedExpr::Function(f)) = &e.node {
            let clock = match f.id.name() {
                "current_date" | "curdate" | "current_timestamp" | "now" | "localtimestamp" => true,
                // Without arguments they read the current timestamp.
                "unix_timestamp" | "to_unix_timestamp" => f.args.is_empty(),
                _ => false,
            };
            if clock {
                return true;
            }
        }
        e.for_each_child(&mut |c| stack.push(&**c));
    }
    false
}

/// Every relation of the plan once, each after its inputs, in Spark's order (`foreachUp`).
fn children_first(root: &LogicalPlan) -> Vec<&LogicalPlan> {
    let mut found = Vec::new();
    let mut done: HashSet<*const LogicalPlan> = HashSet::new();
    let mut stack = vec![(root, false)];
    while let Some((p, children_done)) = stack.pop() {
        if children_done {
            found.push(p);
        } else if done.insert(std::ptr::from_ref(p)) {
            stack.push((p, true));
            let first = stack.len();
            p.for_each_child(&mut |c| stack.push((&**c, false)));
            stack[first..].reverse();
        }
    }
    found
}

#[cfg(test)]
mod tests;
