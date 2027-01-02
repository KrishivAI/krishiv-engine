// SPDX-License-Identifier: Apache-2.0
//! A hash join build that outlives the query that made it (S13 part B): the static side of a join of a stream with a
//! table is read once and then probed by every batch of the stream, until the table changes.
//!
//! The build is that of [`super::broadcast`]: a query of its own runs the input into the join's build sink. It does
//! not spill, because a spilled partition is joined after the last probe row and a stream has none; a build that does
//! not fit fails with the memory error. The probe is the batch join's, driven by the caller instead of a pipeline.
//! Its rows leave at once: only joins that return no build row by its matches are allowed, so nothing is left to emit
//! when the input ends.

use std::fmt;
use std::sync::Arc;

use futures::future::{Either, select};
use krishiv_memory::Reservation;
use krishiv_types::batch::Batch;

use super::HashJoin;
use super::broadcast::{BuildJob, NoAbortPool, SharedBuild};
use super::probe::{ProbeLocal, ProbeOp};
use crate::context::{ExecConfig, QueryContext, TaskContext};
use crate::error::{Result, internal};
use crate::operator::OperatorOutput;
use crate::pipeline::ExecNode;
use crate::runner::QueryRunner;

/// The finished build of a [`HashJoin`]. It holds its memory until the last clone and the last [`KeptProbe`] are gone.
#[derive(Clone)]
pub struct KeptBuild {
    join: HashJoin,
    built: Arc<SharedBuild>,
}

impl fmt::Debug for KeptBuild {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeptBuild")
            .field("join", &self.join)
            .finish_non_exhaustive()
    }
}

impl HashJoin {
    /// Runs `input` into this join's build, as the query `query`, whose pool holds the table's memory.
    ///
    /// # Errors
    /// The input's error; `UNABLE_TO_ACQUIRE_MEMORY` or `KRISHIV_QUERY_ABORTED_OUT_OF_MEMORY` when the table does not
    /// fit (the refused task's error, or that of another task of the query the refusal aborted); `INTERNAL_ERROR` for a
    /// join that can spill, publishes runtime filters, selects or projects its probe rows, or returns rows of its build
    /// side by their matches.
    pub async fn keep_build(
        &self,
        input: Arc<dyn ExecNode>,
        runner: &QueryRunner,
        query: &Arc<QueryContext>,
    ) -> Result<KeptBuild> {
        let s = &self.0;
        if s.spill.is_some()
            || !s.runtime.is_empty()
            || s.join_type.builds_preserved()
            || s.select.is_some()
        {
            return Err(internal(format!(
                "the build of a {:?} join cannot be kept as it is planned",
                s.join_type
            )));
        }
        let built = BuildJob::new(self.clone(), input)
            .run(runner, query)
            .await?;
        Ok(KeptBuild {
            join: self.clone(),
            built,
        })
    }

    /// [`keep_build`](Self::keep_build) for the query of `task`: it runs on that query's cores, in its memory, and
    /// ends with it or when the caller drops the future. A table that does not fit fails the build, and does not abort
    /// the query.
    ///
    /// # Errors
    /// Those of [`keep_build`](Self::keep_build), and the query's cancellation.
    pub async fn keep_build_in(
        &self,
        input: Arc<dyn ExecNode>,
        task: &TaskContext,
    ) -> Result<KeptBuild> {
        let user = task.query();
        user.check_cancelled()?;
        let pool = Arc::new(NoAbortPool(user.pool().child("static-side", None)));
        let query = QueryContext::new(user.id(), user.class(), user.config().clone(), pool);
        if let Some(budget) = user.core_budget() {
            query.set_core_budget(Arc::clone(budget));
        }
        let runner = QueryRunner::new(Arc::clone(task.executor()));
        let _stop = CancelOnDrop(Arc::clone(&query));
        let build = std::pin::pin!(self.keep_build(input, &runner, &query));
        match select(build, std::pin::pin!(user.cancelled())).await {
            Either::Left((built, _)) => built,
            Either::Right(((), build)) => {
                query.cancel();
                // Its tasks have ended and their memory is back before the caller goes on.
                drop(build.await);
                Err(user.cancellation())
            }
        }
    }
}

/// Cancels the build's query when its caller went away; nothing once the build finished.
struct CancelOnDrop(Arc<QueryContext>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

impl KeptBuild {
    /// [`probe`](Self::probe) for `task`, with its settings, partition and memory.
    #[must_use]
    pub fn probe_in(&self, task: &TaskContext) -> KeptProbe {
        let query = task.query();
        let limit = query.pool().effective_limit();
        self.probe(query.config(), limit, task.partition(), || {
            task.consumer().reservation()
        })
    }

    /// A probe of this build by one task. `config` and `limit` (the most memory the task can get) size its output
    /// batches; `partition` is the task's partition; `memory` makes the task's reservations.
    #[must_use]
    pub fn probe(
        &self,
        config: &ExecConfig,
        limit: Option<usize>,
        partition: u32,
        memory: impl Fn() -> Reservation,
    ) -> KeptProbe {
        let op = ProbeOp(Arc::clone(&self.join.0));
        let build = Arc::clone(&self.built.build);
        KeptProbe {
            local: Box::new(ProbeLocal::kept(build, config, limit, partition, memory)),
            op,
        }
    }
}

/// One task's probe of a [`KeptBuild`].
pub struct KeptProbe {
    op: ProbeOp,
    local: Box<ProbeLocal>,
}

impl fmt::Debug for KeptProbe {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeptProbe").finish_non_exhaustive()
    }
}

impl KeptProbe {
    /// The next output of the probe batch `input`, as [`Operator::execute`](crate::Operator::execute): pass the same
    /// batch again after [`OperatorOutput::HaveMoreOutput`] and [`OperatorOutput::NeedMemory`].
    ///
    /// # Errors
    /// An error of the join's residual condition.
    pub fn next(&mut self, input: &Batch) -> Result<OperatorOutput> {
        self.op.execute_inner(input, &mut self.local)
    }
}
