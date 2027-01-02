// SPDX-License-Identifier: Apache-2.0
//! Whether a pipeline run is still at work (writer-token run-path design, D6).
//!
//! A run's record can be closed before its work is: a cancelled run drops its refresh in the middle, and a streaming
//! flow ends on a thread of its own. Each query and commit of a run holds an [`OpenWork`], and a record says that the
//! run ended by itself ([`EndedBy::Run`]) only once none is held and none was dropped part-way.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use krishiv_common::error::KrishivError;

use super::run_record::{EndedBy, RunRecord};
use super::store::PipelineCatalog;
use super::store::runs::RunEnd;
use crate::cancel::CancelReason;
use crate::runtime::EngineRuntime;

/// Whether a run may still write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AtWork {
    /// This process holds the run, and one of its queries or commits is open.
    Yes,
    /// The run ended by itself, after the last of its work stopped.
    No,
    /// Another process holds or held the run, or its work was dropped part-way: it may still go on.
    Unknown,
}

#[derive(Debug, Default)]
struct Held {
    open: usize,
    /// Work that has ended, but not yet in the run's record.
    ending: usize,
    /// One was dropped part-way: what it began may finish later.
    lost: bool,
    /// The run's end is on its way to its record: nothing may begin any more.
    closed: bool,
}

/// The open work of this process's runs, by run id. Taken inside the catalog's lock, never around it.
#[derive(Debug, Default)]
pub(crate) struct RunWork(Mutex<BTreeMap<String, Held>>);

impl RunWork {
    fn held(&self) -> MutexGuard<'_, BTreeMap<String, Held>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether some work of the run is open, or its end not recorded.
    pub(super) fn is_open(&self, run_id: &str) -> bool {
        self.held()
            .get(run_id)
            .is_some_and(|held| held.open > 0 || held.ending > 0)
    }

    /// [`PipelineCatalog::finish_run`], which claims an end by the run itself only when no work of it is left. May be
    /// called again when the catalog could not be written.
    pub(super) fn finish(
        &self,
        catalog: &mut PipelineCatalog,
        pipeline: &str,
        run_id: &str,
        end: RunEnd,
    ) {
        if !catalog.finish_run(pipeline, run_id, end) {
            return;
        }
        let mut held = self.held();
        let work = held.entry(run_id.to_owned()).or_default();
        work.closed = true;
        if work.open > 0 || work.lost {
            catalog.show_end(pipeline, run_id, false);
        }
    }

    /// Counts one piece of work of the run, unless the run is about to be closed.
    fn open(&self, run_id: &str) -> bool {
        let mut held = self.held();
        let work = held.entry(run_id.to_owned()).or_default();
        if !work.closed {
            work.open += 1;
        }
        !work.closed
    }

    /// One piece of work has ended; [`recorded`](Self::recorded) follows once the run's record tells it.
    fn end(&self, run_id: &str, settled: bool) {
        if let Some(work) = self.held().get_mut(run_id) {
            work.open = work.open.saturating_sub(1);
            work.ending += 1;
            work.lost |= !settled;
        }
    }

    /// Claims the end of a closed run once its last work has ended.
    fn show(&self, catalog: &mut PipelineCatalog, pipeline: &str, run_id: &str) {
        let over = self
            .held()
            .get(run_id)
            .is_some_and(|work| work.open == 0 && !work.lost);
        if over {
            catalog.show_end(pipeline, run_id, true);
        }
    }

    fn recorded(&self, run_id: &str) {
        if let Some(work) = self.held().get_mut(run_id) {
            work.ending = work.ending.saturating_sub(1);
        }
    }

    /// Forgets a run that has nothing left to remember, by the record that readers see.
    pub(super) fn forget(&self, shown: &PipelineCatalog, pipeline: &str, run_id: &str) {
        let open = shown.run(pipeline, run_id).is_some_and(RunRecord::is_open);
        let mut held = self.held();
        // An open run that lost work must still end as one that did.
        if held.get(run_id).is_some_and(|work| {
            work.open == 0 && work.ending == 0 && !(open && (work.lost || work.closed))
        }) {
            held.remove(run_id);
        }
    }

    /// The answer for `run`, in a process called `instance`.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "asked once `GetPipelineRun` serves it")
    )]
    pub(crate) fn of(&self, run: &RunRecord, instance: &str) -> AtWork {
        if run.instance != instance {
            return AtWork::Unknown;
        }
        if run.is_open() || self.is_open(&run.run_id) {
            return AtWork::Yes;
        }
        match run.ended_by {
            Some(EndedBy::Run) => AtWork::No,
            Some(EndedBy::Abandoned) | None => AtWork::Unknown,
        }
    }
}

/// One query or commit of a run. Dropped between [`start`](Self::start) and [`settle`](Self::settle), it counts as
/// stopped part-way.
#[derive(Debug)]
pub(crate) struct OpenWork {
    runtime: Weak<EngineRuntime>,
    pipeline: String,
    run: String,
    settled: bool,
}

impl OpenWork {
    /// Opens work of `run`.
    ///
    /// # Errors
    /// `OPERATION_CANCELED` when the run has ended: nothing may begin for it.
    pub(super) fn begin(
        runtime: &Arc<EngineRuntime>,
        run: &RunRecord,
    ) -> Result<Self, KrishivError> {
        let running = runtime.catalog_store.pipelines(|catalog| {
            catalog.is_running(&run.pipeline_id, &run.run_id)
                && runtime.pipeline_runs.work.open(&run.run_id)
        });
        if !running {
            return Err(over(&run.run_id));
        }
        Ok(Self {
            runtime: Arc::downgrade(runtime),
            pipeline: run.pipeline_id.clone(),
            run: run.run_id.clone(),
            settled: true,
        })
    }

    /// The work starts: from here on it may leave something running.
    pub(super) fn start(&mut self) {
        self.settled = false;
    }

    /// Everything this work began has stopped.
    pub(super) fn settle(mut self) {
        self.settled = true;
    }
}

impl Drop for OpenWork {
    fn drop(&mut self) {
        // Without the runtime nobody is left to ask.
        let Some(runtime) = self.runtime.upgrade() else {
            return;
        };
        let runs = Arc::clone(&runtime.pipeline_runs);
        runs.work.end(&self.run, self.settled);
        let (pipeline, run) = (self.pipeline.clone(), self.run.clone());
        runs.hand_over(
            &runtime.catalog_store,
            &self.pipeline,
            &self.run,
            move |runs, catalog| runs.work.show(catalog, &pipeline, &run),
            |runs, run| runs.work.recorded(run),
        );
    }
}

/// The error of work whose run has ended.
pub(super) fn over(run_id: &str) -> KrishivError {
    CancelReason::User.error(run_id, None)
}

#[cfg(test)]
#[path = "work_tests.rs"]
mod tests;
