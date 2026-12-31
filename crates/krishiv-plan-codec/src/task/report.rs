// SPDX-License-Identifier: Apache-2.0
//! How tasks ended, and the answer to that.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_exec::physical::{ExchangeId, MarksId};
use krishiv_exec::values::BuildMarks;
use krishiv_io::{DisabledReason, FilterId, FilterSnapshot, KeyFilter};
use krishiv_types::stream::QueryId;

use super::error::{self, RemoteError};
use super::parts::{
    OutputMember, WorkerPlace, check_members, read_members, read_query, require, some,
    write_members, write_query,
};
pub use super::proto::TaskUsage;
use super::secret::OpaqueBytes;
use super::tasks::{check_filters, check_marks, read_marks};
use super::{TaskError, proto};

/// The largest commit message of a connector.
pub const MAX_CONNECTOR_COMMIT: usize = 1024 * 1024;

/// One attempt of one task, in full.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TaskKey {
    /// The query.
    pub query: QueryId,
    /// The stage.
    pub stage: u32,
    /// The attempt of the stage.
    pub stage_attempt: u32,
    /// The partition.
    pub partition: u32,
    /// The attempt of the task.
    pub attempt: u64,
}

/// How one attempt ended.
#[derive(Debug, Clone)]
pub struct TaskReport {
    /// The attempt.
    pub task: TaskKey,
    /// How it ended.
    pub end: TaskEnd,
    /// What it used, also when it failed. What was not measured is absent.
    pub usage: Option<TaskUsage>,
    /// The operator profile, only in the last report of an attempt.
    pub operator_profile: Option<OpaqueBytes>,
}

/// How an attempt ended.
#[derive(Debug, Clone)]
pub enum TaskEnd {
    /// It did its work.
    Done(Box<Done>),
    /// It failed or was stopped.
    Failed(Box<RemoteError>),
}

/// What an attempt made.
#[derive(Debug, Clone, Default)]
pub struct Done {
    /// The bytes that its scans read.
    pub bytes_read: u64,
    /// Its part of each filter. Only `Final` keeps its keys: the others
    /// arrive as disabled.
    pub filters: BTreeMap<FilterId, FilterSnapshot>,
    /// Its part of each build bitmap.
    pub marks: BTreeMap<MarksId, Marks>,
    /// Its output, when the stage has one.
    pub output: Option<Output>,
    /// The size of each reduce partition.
    pub map_stats: Option<MapStats>,
    /// Its part of the observed metrics.
    pub observed_metrics: Vec<ObservedMetrics>,
    /// A connector's commit message, at most [`MAX_CONNECTOR_COMMIT`] bytes.
    pub connector_commit: Option<OpaqueBytes>,
}

/// Which build rows of a join matched, and whose rows they are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Marks {
    /// The bits, one per build row.
    pub bits: BuildMarks,
    /// The content number of the build stage.
    pub content: u64,
}

impl Marks {
    /// Both bitmaps in one.
    ///
    /// # Errors
    /// [`TaskError::Corrupt`] when they count the rows of different builds.
    pub fn or(&self, other: &Self) -> Result<Self, TaskError> {
        if self.content != other.content {
            return Err(TaskError::corrupt(format!(
                "a build bitmap has the content number {}, another {}",
                self.content, other.content
            )));
        }
        let bits = self
            .bits
            .or(&other.bits)
            .map_err(|e| TaskError::corrupt(e.message()))?;
        Ok(Self {
            bits,
            content: self.content,
        })
    }
}

/// The output of map tasks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Output {
    /// The exchange.
    pub exchange: ExchangeId,
    /// Where it lies.
    pub at: OutputAt,
    /// Whose rows it has; never empty.
    pub members: Vec<OutputMember>,
    /// One per reduce partition, in order.
    pub partitions: Vec<OutputPartition>,
    /// CRC32C of the footer; `None` when there is no file.
    pub footer_checksum: Option<u32>,
    /// The revision of the bounds, for an output that is written by range.
    pub bounds_revision: Option<u64>,
}

/// Where an output lies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputAt {
    /// On a worker.
    Worker(WorkerPlace),
    /// An object of the exchange's store.
    Object(String),
    /// Here: the frames themselves.
    Inline(OpaqueBytes),
}

/// One reduce partition of an output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputPartition {
    /// Its first byte.
    pub offset: u64,
    /// Its bytes.
    pub length: u64,
    /// Its rows.
    pub rows: u64,
}

/// The size of each reduce partition, before compression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MapStats {
    /// The rows.
    pub rows: Vec<u64>,
    /// The bytes; as many entries as `rows`.
    pub bytes: Vec<u64>,
    /// The sketch of the distinct keys, or empty.
    pub sketch: Vec<u8>,
}

/// A task's part of one set of observed metrics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedMetrics {
    /// The name that the query gave them.
    pub name: String,
    /// The partial aggregates, one IPC stream.
    pub partial: OpaqueBytes,
}

/// What the coordinator did with a report.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Verdict {
    /// The attempt won, and that is recorded.
    Kept,
    /// The report is refused; the worker drops what the attempt made.
    Dropped,
}

/// The answer to one [`TaskReport`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReportAck {
    /// The attempt.
    pub task: TaskKey,
    /// What became of it.
    pub verdict: Verdict,
}

fn write_key(key: TaskKey) -> proto::TaskKey {
    proto::TaskKey {
        query_id: write_query(key.query),
        stage: key.stage,
        stage_attempt: key.stage_attempt,
        partition: key.partition,
        attempt: key.attempt,
    }
}

fn read_key(key: Option<&proto::TaskKey>) -> Result<TaskKey, TaskError> {
    let key = some(key, "the task of a report")?;
    Ok(TaskKey {
        query: read_query(&key.query_id)?,
        stage: key.stage,
        stage_attempt: key.stage_attempt,
        partition: key.partition,
        attempt: key.attempt,
    })
}

fn write_output(output: &Output) -> proto::Output {
    use proto::output::At;
    proto::Output {
        exchange: output.exchange.0,
        members: write_members(&output.members),
        partitions: output
            .partitions
            .iter()
            .map(|p| proto::OutputPartition {
                offset: p.offset,
                length: p.length,
                rows: p.rows,
            })
            .collect(),
        footer_checksum: output.footer_checksum,
        bounds_revision: output.bounds_revision,
        at: Some(match &output.at {
            OutputAt::Worker(place) => At::Worker(place.write()),
            OutputAt::Object(name) => At::Object(name.clone()),
            OutputAt::Inline(frames) => At::Frames(frames.0.clone()),
        }),
    }
}

fn check_output(output: &proto::Output) -> Result<(), TaskError> {
    use proto::output::At;
    check_members(&output.members)?;
    let end = match some(output.at.as_ref(), "the place of an output")? {
        At::Worker(place) => {
            WorkerPlace::check(place)?;
            u64::MAX
        }
        At::Object(name) => {
            require(!name.is_empty(), "an object has no name")?;
            u64::MAX
        }
        At::Frames(frames) => {
            require(
                output.footer_checksum.is_none(),
                "an output without a file has a checksum of its footer",
            )?;
            u64::try_from(frames.len()).unwrap_or(u64::MAX)
        }
    };
    require(
        output
            .partitions
            .iter()
            .all(|p| p.offset.checked_add(p.length).is_some_and(|e| e <= end)),
        "a partition of an output goes past its end",
    )
}

fn read_output(output: proto::Output) -> Result<Output, TaskError> {
    use proto::output::At;
    Ok(Output {
        exchange: ExchangeId(output.exchange),
        at: match some(output.at, "the place of an output")? {
            At::Worker(place) => OutputAt::Worker(WorkerPlace::read(place)),
            At::Object(name) => OutputAt::Object(name),
            At::Frames(frames) => OutputAt::Inline(OpaqueBytes(frames)),
        },
        members: read_members(output.members),
        partitions: output
            .partitions
            .into_iter()
            .map(|p| OutputPartition {
                offset: p.offset,
                length: p.length,
                rows: p.rows,
            })
            .collect(),
        footer_checksum: output.footer_checksum,
        bounds_revision: output.bounds_revision,
    })
}

fn write_done(done: &Done) -> proto::Done {
    proto::Done {
        bytes_read: done.bytes_read,
        filters: done
            .filters
            .iter()
            .map(|(id, snapshot)| proto::FilterValue {
                id: id.0,
                keys: match snapshot {
                    FilterSnapshot::Final(keys) => Some(keys.encode()),
                    _ => None,
                },
            })
            .collect(),
        marks: done
            .marks
            .iter()
            .map(|(id, marks)| proto::MarksValue {
                id: id.0,
                bits: marks.bits.encode(),
                content: marks.content,
            })
            .collect(),
        output: done.output.as_ref().map(write_output),
        map_stats: done.map_stats.as_ref().map(|stats| proto::MapStats {
            rows: stats.rows.clone(),
            bytes: stats.bytes.clone(),
            sketch: stats.sketch.clone(),
        }),
        observed_metrics: done
            .observed_metrics
            .iter()
            .map(|metrics| proto::ObservedMetrics {
                name: metrics.name.clone(),
                partial: metrics.partial.0.clone(),
            })
            .collect(),
        connector_commit: done.connector_commit.as_ref().map(|bytes| bytes.0.clone()),
    }
}

fn check_done(done: &proto::Done) -> Result<(), TaskError> {
    check_filters(&done.filters)?;
    check_marks(&done.marks)?;
    if let Some(output) = &done.output {
        check_output(output)?;
    }
    if let Some(stats) = &done.map_stats {
        let partitions = done.output.as_ref().map(|output| output.partitions.len());
        require(
            stats.rows.len() == stats.bytes.len() && partitions == Some(stats.rows.len()),
            "the sizes of the reduce partitions are not one per partition of the output",
        )?;
    }
    require(
        done.observed_metrics.iter().all(|m| !m.name.is_empty()),
        "observed metrics have no name",
    )?;
    require(
        done.connector_commit
            .as_ref()
            .is_none_or(|bytes| bytes.len() <= MAX_CONNECTOR_COMMIT),
        "the commit message of a connector is larger than 1 MiB",
    )
}

fn read_done(done: proto::Done) -> Result<Done, TaskError> {
    Ok(Done {
        bytes_read: done.bytes_read,
        filters: done
            .filters
            .into_iter()
            .map(|filter| {
                let snapshot = match filter.keys {
                    Some(keys) => FilterSnapshot::Final(Arc::new(
                        KeyFilter::decode(&keys)
                            .map_err(|e| TaskError::corrupt(format!("a filter: {e}")))?,
                    )),
                    None => FilterSnapshot::Disabled(DisabledReason::ProducerFailed),
                };
                Ok((FilterId(filter.id), snapshot))
            })
            .collect::<Result<_, TaskError>>()?,
        marks: done
            .marks
            .iter()
            .map(|value| {
                let marks = Marks {
                    bits: read_marks(value)?,
                    content: value.content,
                };
                Ok((MarksId(value.id), marks))
            })
            .collect::<Result<_, TaskError>>()?,
        output: done.output.map(read_output).transpose()?,
        map_stats: done.map_stats.map(|stats| MapStats {
            rows: stats.rows,
            bytes: stats.bytes,
            sketch: stats.sketch,
        }),
        observed_metrics: done
            .observed_metrics
            .into_iter()
            .map(|metrics| ObservedMetrics {
                name: metrics.name,
                partial: OpaqueBytes(metrics.partial),
            })
            .collect(),
        connector_commit: done.connector_commit.map(OpaqueBytes),
    })
}

pub(super) fn write_report(report: &TaskReport) -> proto::TaskReport {
    use proto::task_report::End;
    proto::TaskReport {
        task: Some(write_key(report.task)),
        usage: report.usage,
        operator_profile: report.operator_profile.as_ref().map(|p| p.0.clone()),
        end: Some(match &report.end {
            TaskEnd::Done(done) => End::Done(write_done(done)),
            TaskEnd::Failed(failure) => End::Error(error::write(failure)),
        }),
    }
}

pub(super) fn check(reports: &proto::TaskReports) -> Result<(), TaskError> {
    use proto::task_report::End;
    require(!reports.reports.is_empty(), "the message has no report")?;
    for report in &reports.reports {
        read_key(report.task.as_ref())?;
        match some(report.end.as_ref(), "the end of a task")? {
            End::Done(done) => check_done(done)?,
            End::Error(failure) => error::check(failure)?,
        }
    }
    Ok(())
}

pub(super) fn read(reports: proto::TaskReports) -> Result<Vec<TaskReport>, TaskError> {
    use proto::task_report::End;
    reports
        .reports
        .into_iter()
        .map(|report| {
            Ok(TaskReport {
                task: read_key(report.task.as_ref())?,
                end: match some(report.end, "the end of a task")? {
                    End::Done(done) => TaskEnd::Done(Box::new(read_done(done)?)),
                    End::Error(failure) => TaskEnd::Failed(Box::new(error::read(failure)?)),
                },
                usage: report.usage,
                operator_profile: report.operator_profile.map(OpaqueBytes),
            })
        })
        .collect()
}

pub(super) fn write_acks(acks: &[ReportAck]) -> proto::ReportsAck {
    use proto::report_ack::Verdict as Wire;
    proto::ReportsAck {
        reports: acks
            .iter()
            .map(|ack| proto::ReportAck {
                task: Some(write_key(ack.task)),
                verdict: match ack.verdict {
                    Verdict::Kept => Wire::Kept,
                    Verdict::Dropped => Wire::Dropped,
                }
                .into(),
            })
            .collect(),
    }
}

pub(super) fn check_acks(acks: &proto::ReportsAck) -> Result<(), TaskError> {
    require(!acks.reports.is_empty(), "the message has no answer")?;
    read_acks(acks).map(drop)
}

pub(super) fn read_acks(acks: &proto::ReportsAck) -> Result<Vec<ReportAck>, TaskError> {
    use proto::report_ack::Verdict as Wire;
    acks.reports
        .iter()
        .map(|ack| {
            Ok(ReportAck {
                task: read_key(ack.task.as_ref())?,
                verdict: match Wire::try_from(ack.verdict) {
                    Ok(Wire::Kept) => Verdict::Kept,
                    Ok(Wire::Dropped) => Verdict::Dropped,
                    Ok(Wire::Unspecified) | Err(_) => {
                        return Err(TaskError::corrupt(format!(
                            "the answer {} to a report is not known",
                            ack.verdict
                        )));
                    }
                },
            })
        })
        .collect()
}
