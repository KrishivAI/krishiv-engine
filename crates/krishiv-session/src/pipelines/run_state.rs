// SPDX-License-Identifier: Apache-2.0
//! One run with what a control plane needs to know of it: the writer it was started for, what its streaming flows
//! recorded at their start, and whether it may still write (ADR 0085).
//!
//! It is built from the stored run record and this server's open work, so an ended run answers as an open one does,
//! for as long as the catalog keeps the record.

use std::collections::BTreeMap;

use krishiv_common::error::KrishivError;

use super::run_record::{EndedBy, EntryWrite, FlowRun, RunRecord as StoredRun};
use super::{PipelineKey, RunRecord, RunWriter, lifecycle};
use crate::Session;

/// Names one run of a pipeline.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RunRef {
    /// The id of the run.
    Id(String),
    /// The request id of the writer it was started for: [`RunWriter::request_id`].
    Request(String),
}

impl RunRef {
    fn names(&self, run: &StoredRun) -> bool {
        match self {
            Self::Id(id) => run.run_id == *id,
            Self::Request(id) => run.writer.as_ref().is_some_and(|by| by.request_id == *id),
        }
    }
}

/// Whether a run may still write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AtWork {
    /// This server holds the run, and the run is open or some of its work has not stopped.
    Yes,
    /// The run ended by itself, after the last of its work had stopped.
    No,
    /// This server cannot tell: another one holds or held the run, or some of its work was dropped part-way.
    Unknown,
}

impl AtWork {
    /// `yes`, `no` or `unknown`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Yes => "yes",
            Self::No => "no",
            Self::Unknown => "unknown",
        }
    }
}

impl EndedBy {
    /// `run` or `abandoned`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Run => "run",
            Self::Abandoned => "abandoned",
        }
    }
}

impl EntryWrite {
    /// `not_written`, `written` or `unknown`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NotWritten => "not_written",
            Self::Written => "written",
            Self::Unknown => "unknown",
        }
    }
}

/// What the start of one streaming flow recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FlowState {
    /// The flow.
    pub flow: String,
    /// The id of its streaming query.
    pub query_id: String,
    /// Where the query keeps its checkpoint.
    pub checkpoint_root: String,
    /// The number of the start's entry in the checkpoint log.
    pub start_slot: Option<u64>,
    /// Whether that entry was written.
    pub entry: EntryWrite,
    /// Whether the checkpoint store refuses an older writer.
    pub checkpoint_enforced: bool,
    /// Whether each sink, by its id, refuses an older writer.
    pub sinks: BTreeMap<String, bool>,
    /// Whether the checkpoint and every sink do. A flow that names no sink is not enforced.
    pub enforced: bool,
}

impl From<&FlowRun> for FlowState {
    fn from(flow: &FlowRun) -> Self {
        Self {
            flow: flow.flow.clone(),
            query_id: flow.query_id.clone(),
            checkpoint_root: flow.checkpoint_root.clone(),
            start_slot: flow.start_slot,
            entry: flow.entry,
            checkpoint_enforced: flow.checkpoint_enforced,
            sinks: flow.sinks.clone(),
            enforced: flow.is_enforced(),
        }
    }
}

/// One run and its writer.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RunState {
    /// The run.
    pub run: RunRecord,
    /// The writer it was started for.
    pub writer: Option<RunWriter>,
    /// The streaming flows that recorded their start.
    pub flows: Vec<FlowState>,
    /// Whether the writer token holds for the whole run: it has flows, and each one is enforced.
    pub enforced: bool,
    /// What closed the run; none while it is open.
    pub ended_by: Option<EndedBy>,
    /// The server process that holds or held the run.
    pub instance: String,
    /// Whether it may still write.
    pub at_work: AtWork,
}

impl RunState {
    fn of(run: &StoredRun, at_work: AtWork) -> Self {
        Self {
            run: RunRecord::from(run),
            writer: run.writer.clone(),
            flows: run.flows.iter().map(FlowState::from).collect(),
            enforced: run.is_enforced(),
            ended_by: run.ended_by,
            instance: run.instance.clone(),
            at_work,
        }
    }
}

/// The run `run` names, or `None` when the catalog does not know it.
pub(super) async fn run_state(
    session: &Session,
    key: &PipelineKey,
    run: &RunRef,
) -> Result<Option<RunState>, KrishivError> {
    let target = lifecycle::resolve(session, key).await?;
    let runtime = &session.state.runtime;
    Ok(runtime.catalog_store.pipelines(|catalog| {
        catalog
            .runs_of(&target.id)
            .iter()
            .find(|stored| run.names(stored))
            .map(|stored| {
                let runs = &runtime.pipeline_runs;
                RunState::of(stored, runs.work.of(stored, runs.instance()))
            })
    }))
}

#[cfg(test)]
#[path = "run_state_tests.rs"]
mod tests;
