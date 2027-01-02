// SPDX-License-Identifier: Apache-2.0
//! What Spark refuses under `Trigger.RealTime` (`STREAMING_REAL_TIME_MODE`), in Spark's order and with its errors.
//!
//! `start()` raises the refusals of [`check_sink`], [`check_conf`], [`check_mode`], [`check_async`] and
//! [`check_async_use`]. Spark finds those of
//! [`refusal`] on the query's own thread, so there `start()` returns a query that ends with the error.
//!
//! The rules and class names are those of Spark 4.1, 4.2 and 4.3 (`RealTimeModeAllowlist`, `MicroBatchExecution`,
//! `UnsupportedOperationChecker`, `DataStreamWriter`, `StreamingQueryManager`). Earlier profiles have no such trigger
//! and get the rules of 4.2. What this engine cannot run although Spark can is refused elsewhere, as an unsupported
//! feature.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use krishiv_common::error::{
    KrishivError, KrishivStreamTriggerUnsupported,
    StreamingQueryEvolutionErrorAsyncProgressTrackingNotSupported,
    StreamingRealTimeModeAsyncProgressTrackingCheckpointingIntervalNonZero,
    StreamingRealTimeModeAsyncProgressTrackingNotSupported,
    StreamingRealTimeModeIdenticalSourcesInUnionNotSupported,
    StreamingRealTimeModeInputStreamNotSupported,
    StreamingRealTimeModeOperatorOrSinkNotInAllowlist, StreamingRealTimeModeOutputModeNotSupported,
    StreamingRealTimeModeSinkNotSupported, StreamingRealTimeModeSqlConfigurationNotSupported,
    StreamingRealTimeModeStatefulOperatorsBeforeUnionNotSupported,
};
use krishiv_common::secret::OptionValue;
use krishiv_plan::analyzer::{OutputMode, SparkProfile};
use krishiv_plan::{
    Expr, ExprNode, FunctionId, FunctionKind, LogicalPlan, PlanNode, ReadSource, ResolvedExpr,
    StreamScan,
};
use krishiv_types::DataType;

use super::legacy_continuous::{Windows, time_windows};
use crate::Session;
use crate::conf::SparkConfValue;

/// Turns the allowlist's errors into warnings when false.
const ALLOWLIST_CHECK: &str = "spark.sql.streaming.realTimeMode.allowlistCheck";
const ASYNC_PROGRESS: &str = "asyncProgressTrackingEnabled";
const ASYNC_INTERVAL: &str = "asyncProgressTrackingCheckpointIntervalMs";
const ASYNC_ANY_SINK: &str = "_asyncProgressTrackingOverrideSinkSupportCheck";
const ASYNC_BY_DEFAULT: &str =
    "spark.sql.streaming.realTimeMode.asyncProgressTrackingByDefault.enabled";

const ALLOW_CHECKPOINT_V1: &str =
    "spark.sql.streaming.realTimeMode.dangerouslyAllowCheckpointV1.enabled";
const CHECKPOINT_FORMAT: &str = "spark.sql.streaming.stateStore.checkpointFormatVersion";
const PROVIDER_CLASS: &str = "spark.sql.streaming.stateStore.providerClass";
const ROCKSDB_PROVIDER: &str =
    "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider";
const SORT_BEFORE_REPARTITION: &str = "spark.sql.execution.sortBeforeRepartition";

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
    is_on(session, ALLOWLIST_CHECK)
}

/// A setting whose default is true, also in the profiles that do not know it.
fn is_on(session: &Session, key: &str) -> bool {
    match session.conf().get_as_spark(key) {
        SparkConfValue::Value(v) => is_true(&v),
        _ => true,
    }
}

fn is_true(text: &str) -> bool {
    text.trim().eq_ignore_ascii_case("true")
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

/// The settings that real-time mode cannot run with, which Spark refuses from 4.3 on. `settings` holds what the
/// session set itself: Spark gives the others a value that fits. They choose Spark's state store, and this engine has
/// its own, so here they only decide whether the query starts.
pub(crate) fn check_conf(
    profile: SparkProfile,
    settings: &BTreeMap<String, String>,
) -> Result<(), KrishivError> {
    if !matches!(profile, SparkProfile::V4_3) {
        return Ok(());
    }
    let set = |key: &str| settings.get(key).map(|v| v.trim());
    let mut wrong = Vec::new();
    let format = set(CHECKPOINT_FORMAT).and_then(|v| v.parse::<i32>().ok());
    if format.is_some_and(|v| v < 2) && !set(ALLOW_CHECKPOINT_V1).is_some_and(is_true) {
        wrong.push((CHECKPOINT_FORMAT, "2 or above"));
    }
    if set(PROVIDER_CLASS).is_some_and(|v| v != ROCKSDB_PROVIDER) {
        wrong.push((PROVIDER_CLASS, ROCKSDB_PROVIDER));
    }
    if set(SORT_BEFORE_REPARTITION).is_some_and(is_true) {
        wrong.push((SORT_BEFORE_REPARTITION, "false"));
    }
    if wrong.is_empty() {
        return Ok(());
    }
    let reasons: Vec<String> = wrong
        .iter()
        .enumerate()
        .map(|(at, (key, wanted))| format!("{}. {key} must be {wanted}", at + 1))
        .collect();
    Err(StreamingRealTimeModeSqlConfigurationNotSupported {
        invalid_reasons: reasons.join("; "),
    }
    .into())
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

/// Asynchronous progress tracking, which real-time mode takes from 4.3 on ([`check_async_use`]).
pub(crate) fn check_async(
    profile: SparkProfile,
    options: &BTreeMap<String, OptionValue>,
) -> Result<(), KrishivError> {
    let asked = option(options, ASYNC_PROGRESS).is_some_and(is_true);
    if asked && !matches!(profile, SparkProfile::V4_3) {
        return Err(StreamingRealTimeModeAsyncProgressTrackingNotSupported {}.into());
    }
    Ok(())
}

/// What Spark 4.3 refuses of a query that tracks its progress asynchronously. A real-time query without state does so
/// unless it is told not to. The last of Spark's checks in `start()`.
pub(crate) fn check_async_use(
    session: &Session,
    root: &LogicalPlan,
    sink: &str,
    sink_evolution: bool,
    options: &BTreeMap<String, OptionValue>,
) -> Result<(), KrishivError> {
    if !matches!(session.state.conf.profile(), SparkProfile::V4_3) {
        return Ok(());
    }
    let used = match option(options, ASYNC_PROGRESS) {
        Some(asked) => is_true(asked),
        None => is_on(session, ASYNC_BY_DEFAULT) && !Streams::of(root).stateful(),
    };
    if !used {
        return Ok(());
    }
    if sink_evolution {
        return Err(StreamingQueryEvolutionErrorAsyncProgressTrackingNotSupported {}.into());
    }
    // The allowlist lets this sink through only when it warns. Files and tables are refused by the writer.
    if sink == "foreachBatch" && !option(options, ASYNC_ANY_SINK).is_some_and(is_true) {
        return Err(KrishivStreamTriggerUnsupported {
            reason: "Sink ForeachBatchSink does not support async progress tracking".to_owned(),
        }
        .into());
    }
    match option(options, ASYNC_INTERVAL).map(str::parse::<i64>) {
        None | Some(Ok(0)) => Ok(()),
        // Spark fails on text that is no number too, with a Java exception.
        Some(_) => {
            Err(StreamingRealTimeModeAsyncProgressTrackingCheckpointingIntervalNonZero {}.into())
        }
    }
}

/// The text of the option `key` in any case.
fn option<'a>(options: &'a BTreeMap<String, OptionValue>, key: &str) -> Option<&'a str> {
    options
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(key))
        .and_then(|(_, v)| v.as_plain())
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
    for (scan, _) in &streams.scans {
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
/// same attributes too: a self-join renames those of one side, a union of a frame with itself does not. Every load
/// numbers its columns from zero here, so the ids do not tell two loads apart; the relation itself does.
fn identical_sources(
    scans: &[(&StreamScan, u64)],
    mut describe: impl FnMut(&StreamScan) -> Result<String, KrishivError>,
) -> Result<Option<KrishivError>, KrishivError> {
    let twice = scans.iter().enumerate().any(|(at, (scan, shift))| {
        scans[..at]
            .iter()
            .any(|(other, by)| std::ptr::eq(*other, *scan) && by == shift)
    });
    if !twice {
        return Ok(None);
    }
    let sources = scans
        .iter()
        .map(|(scan, _)| describe(scan))
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");
    Ok(Some(
        StreamingRealTimeModeIdenticalSourcesInUnionNotSupported { sources }.into(),
    ))
}

/// The relations of a plan that read a stream.
struct Streams<'a> {
    /// Each place that reads a source, in the plan's order: one that two branches share counts twice. A CTE's
    /// definition counts once, however often it is used. With each, how far the plan above shifts its column ids.
    scans: Vec<(&'a StreamScan, u64)>,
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
        let mut stack = vec![(root, 0_u64, false)];
        while let Some((p, shift, children_done)) = stack.pop() {
            let key = std::ptr::from_ref(p);
            if !children_done {
                // A shared relation is walked again only for its scans, so never below one without a stream.
                let more = found.known.contains(&key) && found.scans.len() < MAX_SCANS;
                if done.contains(&key) && !more {
                    continue;
                }
                stack.push((p, shift, true));
                if let PlanNode::WithCte { ctes: defs, .. } = &p.node {
                    ctes.extend(defs.iter().map(|d| &*d.plan));
                }
                let below = match &p.node {
                    PlanNode::Shift { offset, .. } => shift.saturating_add(*offset),
                    _ => shift,
                };
                let first = stack.len();
                p.for_each_child(&mut |c| stack.push((&**c, below, false)));
                stack[first..].reverse();
                continue;
            }
            if let PlanNode::StreamScan(scan) = &p.node {
                found.scans.push((scan, shift));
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

    /// Whether an operator of the plan keeps state across batches.
    fn stateful(&self) -> bool {
        self.relations.iter().any(|p| match &p.node {
            PlanNode::Aggregate { .. }
            | PlanNode::Distinct { .. }
            | PlanNode::StreamDeduplicate { .. }
            | PlanNode::Limit { .. } => true,
            PlanNode::Join { left, right, .. } => self.has(left) && self.has(right),
            _ => false,
        })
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
                // Spark computes the one window of a row in a projection.
                PlanNode::Generate { input, arg, .. }
                    if matches!(time_windows(input, arg), Some(Windows::One)) =>
                {
                    &[]
                }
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
