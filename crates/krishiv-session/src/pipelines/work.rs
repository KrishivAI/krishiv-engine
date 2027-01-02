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
    /// One was dropped part-way: what it began may finish later.
    lost: bool,
}

/// The open work of this process's runs, by run id. Taken inside the catalog's lock, never around it.
#[derive(Debug, Default)]
pub(crate) struct RunWork(Mutex<BTreeMap<String, Held>>);

impl RunWork {
    fn held(&self) -> MutexGuard<'_, BTreeMap<String, Held>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether some work of the run is open.
    pub(super) fn is_open(&self, run_id: &str) -> bool {
        self.held().get(run_id).is_some_and(|held| held.open > 0)
    }

    /// [`PipelineCatalog::finish_run`], which claims an end by the run itself only when no work of it is left.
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
        let Some(work) = held.get(run_id) else {
            return;
        };
        catalog.show_end(pipeline, run_id, false);
        if work.open == 0 {
            held.remove(run_id);
        }
    }

    /// Ends one piece of work, and the claim about its run when it was the last one of a closed run.
    fn end(&self, catalog: &mut PipelineCatalog, pipeline: &str, run_id: &str, settled: bool) {
        let mut held = self.held();
        let Some(work) = held.get_mut(run_id) else {
            return;
        };
        work.open = work.open.saturating_sub(1);
        work.lost |= !settled;
        if work.open > 0 {
            return;
        }
        let lost = work.lost;
        let closed = catalog
            .run(pipeline, run_id)
            .is_none_or(|run| !run.is_open());
        if closed && !lost {
            catalog.show_end(pipeline, run_id, true);
        }
        // An open run that lost work must still end as one that did.
        if closed || !lost {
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
        let running = runtime.catalog_store.change_pipelines(|catalog| {
            let running = catalog.is_running(&run.pipeline_id, &run.run_id);
            if running {
                let mut held = runtime.pipeline_runs.work.held();
                held.entry(run.run_id.clone()).or_default().open += 1;
            }
            running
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
        runtime.catalog_store.change_pipelines(|catalog| {
            let work = &runtime.pipeline_runs.work;
            work.end(catalog, &self.pipeline, &self.run, self.settled);
        });
    }
}

/// The error of work whose run has ended.
pub(super) fn over(run_id: &str) -> KrishivError {
    CancelReason::User.error(run_id, None)
}

#[cfg(test)]
#[path = "work_tests.rs"]
mod tests;
