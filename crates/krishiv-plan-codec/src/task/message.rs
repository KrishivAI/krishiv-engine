// SPDX-License-Identifier: Apache-2.0
//! Every message of a connection as one type, written into and read from its
//! envelope.

use std::collections::BTreeSet;

use prost::Message as _;

use super::control::{self, CancelTasks, FetchUdf, Hello, HelloReply, ReleaseQuery, UdfChunk};
use super::error::{self, RemoteError};
use super::features::TaskFeature;
use super::report::{self, ReportAck, TaskReport};
use super::stage::{self, RunStage, StageInputs};
use super::tasks::{self, RunTasks};
use super::{Build, TaskError, body, kind, open, parts, proto};

/// The largest message, in bytes. Its envelope counts.
pub const MAX_MESSAGE: usize = 256 * 1024 * 1024;

/// The size at which [`encode_reports`] begins a new message.
pub const REPORT_BATCH: usize = 8 * 1024 * 1024;

/// What travels on a connection between two nodes.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Message {
    /// Kind 1.
    Hello(Hello),
    /// Kind 2.
    HelloReply(HelloReply),
    /// Kind 3.
    RunStage(Box<RunStage>),
    /// Kind 4.
    RunTasks(RunTasks),
    /// Kind 5; never empty. [`encode_reports`] splits a long list.
    TaskReports(Vec<TaskReport>),
    /// Kind 6.
    CancelTasks(CancelTasks),
    /// Kind 7.
    ReleaseQuery(ReleaseQuery),
    /// Kind 9.
    FetchUdf(FetchUdf),
    /// Kind 10.
    UdfChunk(UdfChunk),
    /// Kind 11.
    Error(Box<RemoteError>),
    /// Kind 200.
    StageInputs(StageInputs),
    /// Kind 201; never empty.
    ReportsAck(Vec<ReportAck>),
}

impl Message {
    /// The number of the kind in the envelope.
    #[must_use]
    pub const fn kind(&self) -> u32 {
        match self {
            Self::Hello(_) => kind::HELLO,
            Self::HelloReply(_) => kind::HELLO_REPLY,
            Self::RunStage(_) => kind::RUN_STAGE,
            Self::RunTasks(_) => kind::RUN_TASKS,
            Self::TaskReports(_) => kind::TASK_REPORTS,
            Self::CancelTasks(_) => kind::CANCEL_TASKS,
            Self::ReleaseQuery(_) => kind::RELEASE_QUERY,
            Self::FetchUdf(_) => kind::FETCH_UDF,
            Self::UdfChunk(_) => kind::UDF_CHUNK,
            Self::Error(_) => kind::ERROR,
            Self::StageInputs(_) => kind::STAGE_INPUTS,
            Self::ReportsAck(_) => kind::REPORTS_ACK,
        }
    }
}

/// What the envelope says besides the message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Header {
    /// The version in which the message is written: the query's, or the
    /// connection's for a message of no query. A frozen kind
    /// ([`kind::is_frozen`]) is written in version 1 whatever this says.
    pub protocol: u32,
    /// The leader's term; 0 when the sender knows none.
    pub term: u64,
    /// The W3C trace context, or empty.
    pub traceparent: String,
}

/// A message and its header, as they arrived.
#[derive(Debug, Clone)]
pub struct Received {
    /// The header.
    pub header: Header,
    /// The message.
    pub message: Message,
}

type Features = BTreeSet<TaskFeature>;

fn run_stage_features(run: &proto::RunStage) -> Features {
    let mut features = Features::new();
    if !run.filters.is_empty() {
        features.insert(TaskFeature::RemoteValues);
    }
    if run.inline_budget_bytes.is_some() {
        features.insert(TaskFeature::InlineOutputs);
    }
    features
}

fn run_tasks_features(run: &proto::RunTasks) -> Features {
    let mut features = Features::new();
    if !run.cache_fills.is_empty() {
        features.insert(TaskFeature::CacheBlocks);
    }
    if !run.connector_scans.is_empty() {
        features.insert(TaskFeature::ConnectorScan);
    }
    if !run.python_scans.is_empty() {
        features.insert(TaskFeature::PythonSource);
    }
    if run.connector_write.is_some() {
        features.insert(TaskFeature::ConnectorWrite);
    }
    for input in run.tasks.iter().flat_map(|task| &task.exchanges) {
        if input.slice.is_some() {
            features.insert(TaskFeature::PartitionSlices);
        }
        if !input.map_ranges.is_empty() {
            features.insert(TaskFeature::MapReduceRanges);
        }
    }
    features
}

fn reports_features(reports: &proto::TaskReports) -> Features {
    use proto::{output::At, task_report::End};
    let mut features = Features::new();
    for report in &reports.reports {
        if report.usage.is_some() {
            features.insert(TaskFeature::TaskUsage);
        }
        if report.operator_profile.is_some() {
            features.insert(TaskFeature::OperatorProfile);
        }
        let Some(End::Done(done)) = &report.end else {
            continue;
        };
        if done.map_stats.is_some() {
            features.insert(TaskFeature::MapStats);
        }
        if !done.observed_metrics.is_empty() {
            features.insert(TaskFeature::ObservedMetrics);
        }
        if done.connector_commit.is_some() {
            features.insert(TaskFeature::ConnectorWrite);
        }
        if let Some(At::Frames(_)) = done.output.as_ref().and_then(|output| output.at.as_ref()) {
            features.insert(TaskFeature::InlineOutputs);
        }
    }
    features
}

/// Checks a body that is about to be written with the reader's own checks:
/// what a reader refuses is not sent.
fn checked<M: prost::Message>(
    message: &M,
    check: impl Fn(&M) -> Result<(), TaskError>,
) -> Result<Vec<u8>, TaskError> {
    check(message).map_err(|e| match e {
        TaskError::Corrupt(problem) => TaskError::Invalid(problem),
        e => e,
    })?;
    Ok(message.encode_to_vec())
}

/// Writes a message in the version of `header`, inside its envelope. `build`
/// says which versions and features the reader has: this build's own, or less
/// when the receiver is known to be older.
///
/// # Errors
/// [`TaskError::Invalid`] when a field breaks a rule of the format,
/// [`TaskError::Protocol`] or [`TaskError::Features`] when `build` cannot read
/// the message, and [`TaskError::TooLarge`] above [`MAX_MESSAGE`].
pub fn encode_message(
    message: &Message,
    header: &Header,
    build: Build<'_>,
) -> Result<Vec<u8>, TaskError> {
    let none = Features::new;
    let (body, features) = match message {
        Message::Hello(m) => (
            checked(&control::write_hello(m), control::check_hello)?,
            none(),
        ),
        Message::HelloReply(m) => (
            checked(&control::write_reply(m), control::check_reply)?,
            none(),
        ),
        Message::RunStage(m) => {
            let m = stage::write_stage(m)?;
            (checked(&m, stage::check_stage)?, run_stage_features(&m))
        }
        Message::RunTasks(m) => {
            let m = tasks::write(m)?;
            (checked(&m, tasks::check)?, run_tasks_features(&m))
        }
        Message::TaskReports(m) => {
            let m = proto::TaskReports {
                reports: m.iter().map(report::write_report).collect(),
            };
            return encode_report_batch(&m, header, build);
        }
        Message::CancelTasks(m) => (
            checked(&control::write_cancel(m), control::check_cancel)?,
            none(),
        ),
        Message::ReleaseQuery(m) => (
            checked(&control::write_release(*m), control::check_release)?,
            none(),
        ),
        Message::FetchUdf(m) => (
            checked(&control::write_fetch(m), control::check_fetch)?,
            none(),
        ),
        Message::UdfChunk(m) => (
            checked(&control::write_chunk(m), control::check_chunk)?,
            none(),
        ),
        Message::Error(m) => (checked(&error::write(m), error::check)?, none()),
        Message::StageInputs(m) => (
            checked(&stage::write_inputs(m), stage::check_inputs)?,
            none(),
        ),
        Message::ReportsAck(m) => (checked(&report::write_acks(m), report::check_acks)?, none()),
    };
    seal(message.kind(), body, &features, header, build)
}

fn encode_report_batch(
    reports: &proto::TaskReports,
    header: &Header,
    build: Build<'_>,
) -> Result<Vec<u8>, TaskError> {
    let body = checked(reports, report::check)?;
    let features = reports_features(reports);
    seal(kind::TASK_REPORTS, body, &features, header, build)
}

/// Writes reports as one or more messages of about [`REPORT_BATCH`] bytes. A
/// larger report has a message of its own. No report, no message.
///
/// # Errors
/// As [`encode_message`].
pub fn encode_reports(
    reports: &[TaskReport],
    header: &Header,
    build: Build<'_>,
) -> Result<Vec<Vec<u8>>, TaskError> {
    let mut messages = Vec::new();
    let mut batch = proto::TaskReports::default();
    let mut size = 0usize;
    for report in reports {
        let report = report::write_report(report);
        let own = report.encoded_len();
        let full =
            size.saturating_add(own) > REPORT_BATCH || batch.reports.len() >= parts::MAX_TASKS;
        if full && !batch.reports.is_empty() {
            messages.push(encode_report_batch(&batch, header, build)?);
            batch.reports.clear();
            size = 0;
        }
        size = size.saturating_add(own);
        batch.reports.push(report);
    }
    if !batch.reports.is_empty() {
        messages.push(encode_report_batch(&batch, header, build)?);
    }
    Ok(messages)
}

fn seal(
    kind: u32,
    body: Vec<u8>,
    features: &Features,
    header: &Header,
    build: Build<'_>,
) -> Result<Vec<u8>, TaskError> {
    let protocol = if kind::is_frozen(kind) {
        1
    } else {
        header.protocol
    };
    let supported = kind::versions_of(kind, build.supported);
    if !supported.contains(protocol) {
        return Err(TaskError::Protocol {
            found: protocol,
            supported,
        });
    }
    let names = features.iter().map(|feature| feature.id());
    let missing: Vec<String> = names
        .clone()
        .filter(|name| !build.features.contains(name))
        .map(str::to_owned)
        .collect();
    if !missing.is_empty() {
        return Err(TaskError::Features(missing));
    }
    parts::check_counts(kind, &body).map_err(|e| match e {
        TaskError::Corrupt(problem) => TaskError::Invalid(problem),
        e => e,
    })?;
    let bytes = proto::Envelope {
        protocol,
        kind,
        required_features: names.map(str::to_owned).collect(),
        term: header.term,
        traceparent: header.traceparent.clone(),
        body,
    }
    .encode_to_vec();
    if bytes.len() > MAX_MESSAGE {
        return Err(TaskError::TooLarge {
            size: bytes.len(),
            limit: MAX_MESSAGE,
        });
    }
    Ok(bytes)
}

/// Reads a message of a connection.
///
/// # Errors
/// [`TaskError`]; see [`open`](super::open) for the order of the checks. A
/// stored record is corrupt here.
pub fn decode_message(bytes: &[u8], build: Build<'_>) -> Result<Received, TaskError> {
    let opened = open(bytes, MAX_MESSAGE, build, kind::is_message).map_err(|e| match e {
        TaskError::Kind(kind) if kind::is_stored(kind) => {
            TaskError::corrupt(format!("the kind {kind} is a stored record, not a message"))
        }
        e => e,
    })?;
    if opened.body.is_empty() {
        return Err(TaskError::corrupt("the message is empty"));
    }
    parts::check_counts(opened.kind, &opened.body)?;
    let bytes = opened.body.as_slice();
    let mut features = Features::new();
    let message = match opened.kind {
        kind::HELLO => {
            let m: proto::Hello = body(bytes)?;
            control::check_hello(&m)?;
            Message::Hello(control::read_hello(m)?)
        }
        kind::HELLO_REPLY => {
            let m: proto::HelloReply = body(bytes)?;
            control::check_reply(&m)?;
            Message::HelloReply(control::read_reply(m)?)
        }
        kind::RUN_STAGE => {
            let m: proto::RunStage = body(bytes)?;
            stage::check_stage(&m)?;
            features = run_stage_features(&m);
            Message::RunStage(Box::new(stage::read_stage(m)?))
        }
        kind::RUN_TASKS => {
            let m: proto::RunTasks = body(bytes)?;
            tasks::check(&m)?;
            features = run_tasks_features(&m);
            Message::RunTasks(tasks::read(m)?)
        }
        kind::TASK_REPORTS => {
            let m: proto::TaskReports = body(bytes)?;
            report::check(&m)?;
            features = reports_features(&m);
            Message::TaskReports(report::read(m)?)
        }
        kind::CANCEL_TASKS => {
            let m: proto::CancelTasks = body(bytes)?;
            control::check_cancel(&m)?;
            Message::CancelTasks(control::read_cancel(m)?)
        }
        kind::RELEASE_QUERY => {
            Message::ReleaseQuery(control::read_release(&body::<proto::ReleaseQuery>(bytes)?)?)
        }
        kind::FETCH_UDF => {
            Message::FetchUdf(control::read_fetch(&body::<proto::FetchUdf>(bytes)?)?)
        }
        kind::UDF_CHUNK => {
            let m: proto::UdfChunk = body(bytes)?;
            control::check_chunk(&m)?;
            Message::UdfChunk(control::read_chunk(m))
        }
        kind::ERROR => {
            let m: proto::Error = body(bytes)?;
            error::check(&m)?;
            Message::Error(Box::new(error::read(m)?))
        }
        kind::STAGE_INPUTS => {
            let m: proto::StageInputs = body(bytes)?;
            stage::check_inputs(&m)?;
            Message::StageInputs(stage::read_inputs(m)?)
        }
        kind::REPORTS_ACK => {
            let m: proto::ReportsAck = body(bytes)?;
            report::check_acks(&m)?;
            Message::ReportsAck(report::read_acks(&m)?)
        }
        kind => return Err(TaskError::Kind(kind)),
    };
    if let Some(unnamed) = features
        .iter()
        .find(|f| !opened.required_features.iter().any(|name| name == f.id()))
    {
        return Err(TaskError::corrupt(format!(
            "the message uses the feature {} and does not say so",
            unnamed.id()
        )));
    }
    Ok(Received {
        header: Header {
            protocol: opened.protocol,
            term: opened.term,
            traceparent: opened.traceparent,
        },
        message,
    })
}
