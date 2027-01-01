// SPDX-License-Identifier: Apache-2.0
//! What Spark refuses under `Trigger.RealTime` (`STREAMING_REAL_TIME_MODE`), in Spark's order and with its errors.
//!
//! `start()` raises the refusals of [`check_sink`], [`check_mode`] and [`check_async`]. Spark finds those of
//! [`refusal`] on the query's own thread, so there `start()` returns a query that ends with the error.
//!
//! The rules and class names are those of Spark 4.1, 4.2 and 4.3 (`RealTimeModeAllowlist`, `MicroBatchExecution`,
//! `UnsupportedOperationChecker`, `DataStreamWriter`, `StreamingQueryManager`). Earlier profiles have no such trigger
//! and get the rules of 4.2. What this engine cannot run although Spark can is refused elsewhere, as an unsupported
//! feature.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use krishiv_common::error::{
    KrishivError, StreamingRealTimeModeAsyncProgressTrackingNotSupported,
    StreamingRealTimeModeIdenticalSourcesInUnionNotSupported,
    StreamingRealTimeModeInputStreamNotSupported,
    StreamingRealTimeModeOperatorOrSinkNotInAllowlist, StreamingRealTimeModeOutputModeNotSupported,
    StreamingRealTimeModeSinkNotSupported,
    StreamingRealTimeModeStatefulOperatorsBeforeUnionNotSupported,
};
use krishiv_common::secret::OptionValue;
use krishiv_plan::analyzer::{OutputMode, SparkProfile};
use krishiv_plan::{
    Expr, ExprNode, FunctionId, FunctionKind, LogicalPlan, PlanNode, ReadSource, ResolvedExpr,
    StreamScan,
};
use krishiv_types::DataType;

use crate::Session;
use crate::conf::SparkConfValue;

/// Turns the allowlist's errors into warnings when false.
const ALLOWLIST_CHECK: &str = "spark.sql.streaming.realTimeMode.allowlistCheck";
const ASYNC_PROGRESS: &str = "asyncProgressTrackingEnabled";

/// How many reads of sources are listed: branches that share relations can double them at every level of a plan.
const MAX_SCANS: usize = 1000;

const FILE_SINK: &str = "org.apache.spark.sql.execution.streaming.sinks.FileStreamSink";
const FILE_SOURCE: &str = "org.apache.spark.sql.execution.streaming.runtime.FileStreamSource";

const HASH_AGGREGATE: &str = "org.apache.spark.sql.execution.aggregate.HashAggregateExec";
const SHUFFLE: &str = "org.apache.spark.sql.execution.exchange.ShuffleExchangeExec";
const STATE_RESTORE: &str =
    "org.apache.spark.sql.execution.streaming.operators.stateful.StateStoreRestoreExec";
const STATE_SAVE: &str =
    "org.apache.spark.sql.execution.streaming.operators.stateful.StateStoreSaveExec";
const DEDUPLICATE: &str =
    "org.apache.spark.sql.execution.streaming.operators.stateful.StreamingDeduplicateExec";
const STREAM_JOIN: &str = "org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinExec";

/// Spark's class of the sink `name` when the allowlist does not hold it. `None` for the sinks it holds (console,
/// foreach, Kafka) and for those Spark does not have.
fn sink_class(name: &str) -> Option<&'static str> {
    match name {
        "memory" => Some("org.apache.spark.sql.execution.streaming.sources.MemorySink"),
        "foreachBatch" => Some("org.apache.spark.sql.execution.streaming.sources.ForeachBatchSink"),
        "noop" => Some("org.apache.spark.sql.execution.datasources.noop.NoopTable$"),
        name if crate::streaming::is_file_format(name) => Some(FILE_SINK),
        _ => None,
    }
}

/// Whether the allowlist refuses. The key is unknown to the profiles before 4.1, which then refuse too.
fn allowlist_refuses(session: &Session) -> bool {
    match session.conf().get_as_spark(ALLOWLIST_CHECK) {
        SparkConfValue::Value(v) => v.trim().eq_ignore_ascii_case("true"),
        _ => true,
    }
}

/// The allowlist's refusal of `names`, sorted by the caller.
fn not_allowed(what: &str, names: &[&str]) -> KrishivError {
    let verb = if names.len() > 1 { "are" } else { "is" };
    StreamingRealTimeModeOperatorOrSinkNotInAllowlist {
        error_type: what.to_owned(),
        message: format!("{} {verb}", names.join(", ")),
    }
    .into()
}

/// Spark's first check: the sink `name` against the allowlist. A table is written in the session's default format.
pub(crate) fn check_sink(session: &Session, name: &str) -> Result<(), KrishivError> {
    let class = if name == "table" {
        let format = session.conf().get("spark.sql.sources.default");
        sink_class(format.as_deref().unwrap_or("parquet"))
    } else {
        sink_class(name)
    };
    let Some(class) = class else {
        return Ok(());
    };
    let error = not_allowed("sink", &[class]);
    if allowlist_refuses(session) {
        return Err(error);
    }
    tracing::warn!("{error}");
    Ok(())
}

/// The output mode, and from 4.3 on the place of the stateful operators; part of Spark's `unsupportedOperationCheck`.
pub(crate) fn check_mode(
    profile: SparkProfile,
    root: &LogicalPlan,
    mode: OutputMode,
) -> Result<(), KrishivError> {
    if mode != OutputMode::Update {
        return Err(StreamingRealTimeModeOutputModeNotSupported {
            output_mode: mode.to_string(),
        }
        .into());
    }
    if matches!(profile, SparkProfile::V4_3) && Streams::of(root).stateful_below_union() {
        return Err(StreamingRealTimeModeStatefulOperatorsBeforeUnionNotSupported {}.into());
    }
    Ok(())
}

/// Asynchronous progress tracking, which real-time mode takes from 4.3 on.
pub(crate) fn check_async(
    profile: SparkProfile,
    options: &BTreeMap<String, OptionValue>,
) -> Result<(), KrishivError> {
    let asked = options.iter().any(|(key, value)| {
        key.eq_ignore_ascii_case(ASYNC_PROGRESS)
            && value
                .as_plain()
                .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"))
    });
    if asked && !matches!(profile, SparkProfile::V4_3) {
        return Err(StreamingRealTimeModeAsyncProgressTrackingNotSupported {}.into());
    }
    Ok(())
}

/// The error the started query ends with: a source without a real-time mode, one source read twice, a sink of the old
/// interface, then the operators. `describe` gives a source's description. `None` when Spark runs the query, and when
/// it is not certain which error Spark gives: the engine's own refusal follows then.
pub(super) fn refusal(
    session: &Session,
    root: &LogicalPlan,
    sink: &str,
    describe: impl FnMut(&StreamScan) -> Result<String, KrishivError>,
) -> Result<Option<KrishivError>, KrishivError> {
    let streams = Streams::of(root);
    for scan in &streams.scans {
        match source_class(&scan.source) {
            Source::RealTime => {}
            Source::Refused(class) => {
                return Ok(Some(
                    StreamingRealTimeModeInputStreamNotSupported {
                        class_name: class.to_owned(),
                    }
                    .into(),
                ));
            }
            Source::Unknown => return Ok(None),
        }
    }
    if let Some(error) = identical_sources(&streams.scans, describe)? {
        return Ok(Some(error));
    }
    // Only these two are sinks of the old interface that get past the writer, when the allowlist only warns.
    if let ("memory" | "foreachBatch", Some(class)) = (sink, sink_class(sink)) {
        return Ok(Some(
            StreamingRealTimeModeSinkNotSupported {
                class_name: class.to_owned(),
            }
            .into(),
        ));
    }
    let Some(names) = streams.refused_operators(session.state.conf.profile()) else {
        return Ok(None);
    };
    if names.is_empty() {
        return Ok(None);
    }
    let error = not_allowed("operator", &names.into_iter().collect::<Vec<_>>());
    if allowlist_refuses(session) {
        return Ok(Some(error));
    }
    tracing::warn!("{error}");
    Ok(None)
}

/// What real-time mode says of a source.
enum Source {
    /// Spark's Kafka source.
    RealTime,
    /// Spark's class of a source that has no real-time mode.
    Refused(&'static str),
    /// Not a source of Spark's.
    Unknown,
}

fn source_class(source: &ReadSource) -> Source {
    match source {
        ReadSource::Files { format, .. } => match format.as_str() {
            "rate" => Source::Refused(
                "org.apache.spark.sql.execution.streaming.sources.RateStreamMicroBatchStream",
            ),
            "rate-micro-batch" => Source::Refused(
                "org.apache.spark.sql.execution.streaming.sources.RatePerMicroBatchStream",
            ),
            "socket" => Source::Refused(
                "org.apache.spark.sql.execution.streaming.sources.TextSocketMicroBatchStream",
            ),
            format if crate::streaming::is_file_format(format) => Source::Refused(FILE_SOURCE),
            _ => Source::Unknown,
        },
        ReadSource::Connector { name, .. } if name == "kafka" => Source::RealTime,
        _ => Source::Unknown,
    }
}

/// Refuses a source that the plan reads in two places. As in Spark, it is the same source when the columns are the
/// same attributes too: a self-join renames those of one side, a union of a frame with itself does not.
fn identical_sources(
    scans: &[&StreamScan],
    mut describe: impl FnMut(&StreamScan) -> Result<String, KrishivError>,
) -> Result<Option<KrishivError>, KrishivError> {
    let twice = scans
        .iter()
        .enumerate()
        .any(|(at, scan)| scans[..at].contains(scan));
    if !twice {
        return Ok(None);
    }
    let sources = scans
        .iter()
        .map(|scan| describe(scan))
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");
    Ok(Some(
        StreamingRealTimeModeIdenticalSourcesInUnionNotSupported { sources }.into(),
    ))
}

/// The relations of a plan that read a stream.
struct Streams<'a> {
    /// Each place that reads a source, in the plan's order: one that two branches share counts twice. A CTE's
    /// definition counts once, however often it is used.
    scans: Vec<&'a StreamScan>,
    /// The distinct relations that read a stream, children first.
    relations: Vec<&'a LogicalPlan>,
    /// Their addresses.
    known: HashSet<*const LogicalPlan>,
}

impl<'a> Streams<'a> {
    fn of(root: &'a LogicalPlan) -> Self {
        let mut found = Self {
            scans: Vec::new(),
            relations: Vec::new(),
            known: HashSet::new(),
        };
        let mut done: HashSet<*const LogicalPlan> = HashSet::new();
        let mut ctes: Vec<&'a LogicalPlan> = Vec::new();
        let mut stack = vec![(root, false)];
        while let Some((p, children_done)) = stack.pop() {
            let key = std::ptr::from_ref(p);
            if !children_done {
                // A shared relation is walked again only for its scans, so never below one without a stream.
                let more = found.known.contains(&key) && found.scans.len() < MAX_SCANS;
                if done.contains(&key) && !more {
                    continue;
                }
                stack.push((p, true));
                if let PlanNode::WithCte { ctes: defs, .. } = &p.node {
                    ctes.extend(defs.iter().map(|d| &*d.plan));
                }
                let first = stack.len();
                p.for_each_child(&mut |c| stack.push((&**c, false)));
                stack[first..].reverse();
                continue;
            }
            if let PlanNode::StreamScan(scan) = &p.node {
                found.scans.push(scan);
            }
            if !done.insert(key) {
                continue;
            }
            let streams = match &p.node {
                PlanNode::StreamScan(_) => true,
                PlanNode::CteRef(r) => ctes
                    .iter()
                    .rev()
                    .find(|d| {
                        d.resolved_output()
                            .is_some_and(|out| out.iter().map(|c| &c.id).eq(&r.source))
                    })
                    .is_some_and(|d| found.has(d)),
                _ => {
                    let mut any = false;
                    p.for_each_child(&mut |c| any |= found.has(c));
                    any
                }
            };
            if streams {
                found.known.insert(key);
                found.relations.push(p);
            }
        }
        found
    }

    fn has(&self, p: &LogicalPlan) -> bool {
        self.known.contains(&std::ptr::from_ref(p))
    }

    /// Whether an aggregate or `dropDuplicates` over a stream lies below a union.
    fn stateful_below_union(&self) -> bool {
        let mut below: HashSet<*const LogicalPlan> = HashSet::new();
        // Parents come before their children here, so a mark reaches the whole subtree.
        for p in self.relations.iter().rev() {
            let marked = below.contains(&std::ptr::from_ref(*p));
            let stateful = matches!(
                p.node,
                PlanNode::Aggregate { .. }
                    | PlanNode::Distinct { .. }
                    | PlanNode::StreamDeduplicate {
                        within_watermark: false,
                        ..
                    }
            );
            if marked && stateful {
                return true;
            }
            if marked || matches!(p.node, PlanNode::Union { .. }) {
                p.for_each_child(&mut |c| {
                    below.insert(Arc::as_ptr(c));
                });
            }
        }
        false
    }

    /// Spark's classes of the plan's operators that are not in the allowlist. `None` when the plan has an operator
    /// over a stream whose physical form in Spark is not certain.
    fn refused_operators(&self, profile: SparkProfile) -> Option<BTreeSet<&'static str>> {
        let newest = matches!(profile, SparkProfile::V4_3);
        let mut names = BTreeSet::new();
        for p in &self.relations {
            let refused: &[&'static str] = match &p.node {
                PlanNode::StreamScan(_)
                | PlanNode::Project { .. }
                | PlanNode::Filter { .. }
                | PlanNode::SubqueryAlias { .. }
                | PlanNode::WithCte { .. }
                | PlanNode::CteRef(_)
                | PlanNode::Shift { .. }
                | PlanNode::EventTimeWatermark { .. }
                | PlanNode::Union { .. } => &[],
                PlanNode::Aggregate { aggregates, .. } if aggregates.iter().all(|e| hashes(e)) => {
                    if newest {
                        &[]
                    } else {
                        &[HASH_AGGREGATE, SHUFFLE, STATE_RESTORE, STATE_SAVE]
                    }
                }
                PlanNode::StreamDeduplicate {
                    within_watermark: false,
                    ..
                } => {
                    if newest {
                        &[]
                    } else {
                        &[SHUFFLE, DEDUPLICATE]
                    }
                }
                PlanNode::Join { left, right, .. } if self.has(left) && self.has(right) => {
                    if newest {
                        &[STREAM_JOIN]
                    } else {
                        &[SHUFFLE, STREAM_JOIN]
                    }
                }
                _ => return None,
            };
            names.extend(refused);
        }
        Some(names)
    }
}

/// Whether every aggregate call in `e` keeps a buffer that Spark's hash aggregate can update in place: `count`, and
/// `sum`, `avg`, `min` and `max` of a fixed-width result. Another one makes it a sort or an object-hash aggregate.
fn hashes(e: &Expr) -> bool {
    let mut stack = vec![e];
    while let Some(e) = stack.pop() {
        if let ExprNode::Resolved(ResolvedExpr::Function(f)) = &e.node
            && f.kind == FunctionKind::Aggregate
        {
            let built_in = matches!(f.id, FunctionId::Builtin(_) | FunctionId::Registry { .. });
            let fixed = matches!(
                f.data_type,
                DataType::Boolean
                    | DataType::Byte
                    | DataType::Short
                    | DataType::Integer
                    | DataType::Long
                    | DataType::Float
                    | DataType::Double
                    | DataType::Decimal(_)
                    | DataType::Date
                    | DataType::Timestamp
                    | DataType::TimestampNtz
            );
            let known = matches!(f.id.name(), "count" | "sum" | "avg" | "min" | "max");
            if !(built_in && known && fixed) {
                return false;
            }
        }
        e.for_each_child(&mut |c| stack.push(&**c));
    }
    true
}

#[cfg(test)]
mod tests;
