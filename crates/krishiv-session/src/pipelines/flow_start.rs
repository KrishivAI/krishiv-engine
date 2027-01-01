// SPDX-License-Identifier: Apache-2.0
//! The start of one streaming flow of a pipeline run (writer-token run-path design, D2, D4 and D5): the flow's query
//! takes the run's writer, and the run's record says how the start ended before the first epoch.
//!
//! The flow is recorded as [`EntryWrite::Unknown`] before the start and with what the start answered after it, so a
//! process that dies between the two never leaves a record that denies an entry. A run without a record of a flow has
//! not come to that flow's start.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_stream::recovery::{StartEntry, StartObserver, StartOutcome, WriterClaim};

use super::RunWriter;
use super::run_record::{EntryWrite, FlowRun, RunRecord};
use super::work::{OpenWork, over};
use crate::Session;
use crate::runtime::EngineRuntime;

/// A streaming flow of a run, before its query starts.
#[derive(Debug)]
pub(crate) struct FlowStart {
    runtime: Weak<EngineRuntime>,
    pipeline: String,
    run: String,
    flow: String,
    writer: Option<RunWriter>,
    work: OpenWork,
}

impl FlowStart {
    /// The start of `flow`, which counts as work of `run` until its query has ended.
    ///
    /// # Errors
    /// `OPERATION_CANCELED` when the run has ended.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "called once a pipeline runs its streaming flows")
    )]
    pub(crate) fn new(
        session: &Session,
        run: &RunRecord,
        flow: String,
    ) -> Result<Self, KrishivError> {
        let runtime = &session.state.runtime;
        Ok(Self {
            work: OpenWork::begin(runtime, run)?,
            runtime: Arc::downgrade(runtime),
            pipeline: run.pipeline_id.clone(),
            run: run.run_id.clone(),
            flow,
            writer: run.writer.clone(),
        })
    }

    /// The claim the flow's query starts with: the run's token, for the run's request. What does
    /// not name the writer (`krishiv.stream.stateFormatUpgrade`) stays as the session's settings
    /// have it in `settings`.
    pub(crate) fn claim(&self, settings: &WriterClaim) -> WriterClaim {
        WriterClaim {
            token: self.writer.as_ref().map(|writer| writer.token),
            update_id: self.writer.as_ref().map(|w| w.request_id.clone()),
            ..*settings
        }
    }

    /// Records that the flow's start begins at `checkpoint_root`.
    ///
    /// # Errors
    /// `OPERATION_CANCELED` when the run has ended: the query must not start.
    pub(crate) fn begin(
        self,
        query_id: String,
        checkpoint_root: String,
    ) -> Result<FlowRecorder, KrishivError> {
        // A flow that starts again within its run keeps what its earlier start left in the log.
        let before = self.runtime.upgrade().and_then(|runtime| {
            runtime.catalog_store.pipelines(|catalog| {
                let run = catalog.run(&self.pipeline, &self.run)?;
                run.flows.iter().find(|f| f.flow == self.flow).cloned()
            })
        });
        let before = before.unwrap_or_else(|| FlowRun {
            flow: self.flow.clone(),
            query_id: query_id.clone(),
            checkpoint_root: checkpoint_root.clone(),
            start_slot: None,
            entry: EntryWrite::NotWritten,
            checkpoint_enforced: false,
            sinks: BTreeMap::new(),
        });
        let mut recorder = FlowRecorder {
            start: self,
            before: FlowRun {
                query_id,
                checkpoint_root,
                ..before
            },
            told: Mutex::new(false),
        };
        recorder.record(&StartOutcome {
            entry: StartEntry::Unknown,
            report: None,
        })?;
        recorder.start.work.start();
        Ok(recorder)
    }
}

/// Keeps the record of a flow whose query starts.
#[derive(Debug)]
pub(crate) struct FlowRecorder {
    start: FlowStart,
    /// The flow as it was before this start.
    before: FlowRun,
    /// Whether the start told how it ended.
    told: Mutex<bool>,
}

impl FlowRecorder {
    /// The flow's query has ended, with all its tasks. A query that failed before its start wrote no entry.
    pub(crate) fn ended(self) {
        let told = *self.told.lock().unwrap_or_else(PoisonError::into_inner);
        if !told {
            // The query has ended either way, and its own error is the one to report.
            let _over = self.record(&StartOutcome {
                entry: StartEntry::NotWritten,
                report: None,
            });
        }
        self.start.work.settle();
    }

    fn record(&self, outcome: &StartOutcome) -> Result<(), KrishivError> {
        let mut flow = self.before.clone();
        match outcome.entry {
            StartEntry::Written { slot } => {
                flow.entry = EntryWrite::Written;
                flow.start_slot = Some(slot);
            }
            StartEntry::Unknown if flow.entry == EntryWrite::NotWritten => {
                flow.entry = EntryWrite::Unknown;
            }
            StartEntry::Unknown | StartEntry::NotWritten => {}
        }
        if let Some(report) = &outcome.report {
            flow.checkpoint_enforced = report.checkpoint_enforced;
            flow.sinks = report
                .sinks
                .iter()
                .map(|(sink, enforced)| (sink.to_string(), *enforced))
                .collect();
        }
        let running = self.start.runtime.upgrade().is_some_and(|runtime| {
            runtime.catalog_store.change_pipelines(|catalog| {
                catalog.record_flow(&self.start.pipeline, &self.start.run, flow)
            })
        });
        if running {
            Ok(())
        } else {
            Err(over(&self.start.run))
        }
    }
}

impl StartObserver for FlowRecorder {
    fn start_ended(&self, outcome: StartOutcome) -> BoxFuture<'_, Result<(), KrishivError>> {
        *self.told.lock().unwrap_or_else(PoisonError::into_inner) = true;
        let recorded = self.record(&outcome);
        Box::pin(std::future::ready(recorded))
    }
}

#[cfg(test)]
#[path = "flow_start_tests.rs"]
mod tests;
