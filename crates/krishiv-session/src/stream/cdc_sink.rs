// SPDX-License-Identifier: Apache-2.0
//! The sink of an AUTO CDC flow: each epoch's change rows are merged into the auxiliary table and the target.
//!
//! It is `foreachBatch` without a user's function. An epoch is applied at its barrier, before its manifest is written,
//! so a stop in between applies it again on the next start, under the same epoch number, and the merges then change
//! nothing. SCD type 2 needs that number: it marks its rows with it. Epochs are applied one after the other, each to the
//! end, and a commit that is dropped is applied again from the start.
//!
//! The merges carry no writer token, so the tables do not refuse a run that was replaced: the sink says so
//! ([`StreamSink::enforces_writer_token`] stays `false`), and only the check before each epoch stops such a run.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::FutureExt as _;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::KrishivError;
use krishiv_memory::MemoryPool;
use krishiv_plan::analyzer::{AnalyzedPlan, SecurableUse};
use krishiv_stream::StreamSink;
use krishiv_stream::context::StreamTaskContext;
use krishiv_stream::sink::{
    Delivery, LeftStaged, PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome,
    StreamSinkWriter, TxnPayload,
};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, QueryId, SinkId};

use super::run::SinkFactory;
use crate::Session;
use crate::pipelines::auto_cdc::CdcFlow;
use crate::rows_reservation::RowsReservation;

/// Applies the rows of one epoch.
type Apply = Arc<
    dyn Fn(u64, Vec<RecordBatch>) -> BoxFuture<'static, Result<(), KrishivError>> + Send + Sync,
>;

/// The rights the flow needs on its two tables for as long as it runs. Each merge asks for its own again.
///
/// # Errors
/// `42501` without the right to write one of them, or for changes read through a row filter or a column mask.
pub(super) async fn uses(
    session: &Session,
    changes: &AnalyzedPlan,
    cdc: &CdcFlow,
) -> Result<Vec<SecurableUse>, KrishivError> {
    let env = session.query_env();
    let mut uses = Vec::new();
    for table in cdc.tables() {
        uses.append(&mut session.authorize_stream_insert(table, &env).await?);
    }
    crate::access::refuse_guarded_write(session, changes)?;
    Ok(uses)
}

/// The sink that applies change rows of `schema` in `session`, which it does not keep alive.
pub(super) fn factory(
    session: &Session,
    sink_id: SinkId,
    schema: SchemaRef,
    cdc: Arc<CdcFlow>,
) -> SinkFactory {
    let memory = Arc::clone(&session.state.memory);
    let state = Arc::downgrade(&session.state);
    Box::new(move |launch, _| {
        let launch = launch.clone();
        let apply: Apply = Arc::new(move |batch, rows| {
            let Some(state) = state.upgrade() else {
                launch.session_gone();
                let closed = "the session of the query was closed".to_owned();
                return ready(Err(crate::partitions::internal(closed))).boxed();
            };
            let session = Session::of_state(state);
            let (cdc, schema) = (Arc::clone(&cdc), Arc::clone(&schema));
            async move {
                let inner = session.clone();
                session
                    .on_executor(async move { cdc.apply(&inner, batch, schema, rows).await })
                    .await
            }
            .boxed()
        });
        Ok(Arc::new(CdcSink::new(sink_id, memory, apply)) as Arc<dyn StreamSink>)
    })
}

/// The rows of an epoch that is not applied yet, and their memory charge.
#[derive(Default)]
struct Staged {
    rows: Vec<RecordBatch>,
    /// Given back when the epoch is applied or aborted.
    charges: Vec<RowsReservation>,
}

#[derive(Clone)]
struct CdcSink {
    sink_id: SinkId,
    memory: Arc<dyn MemoryPool>,
    apply: Apply,
    staged: Arc<Mutex<BTreeMap<EpochId, Staged>>>,
}

impl std::fmt::Debug for CdcSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CdcSink").finish_non_exhaustive()
    }
}

impl CdcSink {
    fn new(sink_id: SinkId, memory: Arc<dyn MemoryPool>, apply: Apply) -> Self {
        Self {
            sink_id,
            memory,
            apply,
            staged: Arc::default(),
        }
    }

    fn staged(&self) -> MutexGuard<'_, BTreeMap<EpochId, Staged>> {
        self.staged.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The oldest epoch up to `last` that is not applied.
    fn next(&self, last: EpochId) -> Option<(EpochId, Vec<RecordBatch>)> {
        let staged = self.staged();
        let (epoch, found) = staged.iter().next()?;
        (epoch.0 <= last.0).then(|| (*epoch, found.rows.clone()))
    }

    fn task_writer(&self) -> CdcWriter {
        CdcWriter {
            sink: self.clone(),
            rows: Vec::new(),
            charge: None,
        }
    }
}

impl StreamSink for CdcSink {
    fn delivery(&self) -> Delivery {
        Delivery::AtLeastOnceBatch
    }

    fn writer(&self, _ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>, KrishivError> {
        Ok(Box::new(self.task_writer()))
    }

    fn commit(
        &self,
        key: StreamCommit,
        _txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome, KrishivError>> {
        async move {
            while let Some((epoch, rows)) = self.next(key.c) {
                (self.apply)(epoch.0, rows).await?;
                // Only now: a commit that failed or was dropped finds the epoch again.
                self.staged().remove(&epoch);
            }
            Ok(StreamCommitOutcome::Committed)
        }
        .boxed()
    }

    fn recover<'a>(
        &'a self,
        _query_id: QueryId,
        _sink_id: &'a SinkId,
        _cleanup: StagedCleanup<'a>,
    ) -> BoxFuture<'a, Result<LeftStaged, KrishivError>> {
        self.staged().clear();
        ready(Ok(LeftStaged::default())).boxed()
    }

    fn abort<'a>(
        &'a self,
        _query_id: QueryId,
        _sink_id: &'a SinkId,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        let mut staged = self.staged();
        for txn in txns {
            staged.remove(&txn.epoch);
        }
        ready(Ok(())).boxed()
    }
}

struct CdcWriter {
    sink: CdcSink,
    rows: Vec<RecordBatch>,
    charge: Option<RowsReservation>,
}

impl CdcWriter {
    fn take(&mut self, rows: RecordBatch) -> Result<(), KrishivError> {
        let memory = &self.sink.memory;
        self.charge
            .get_or_insert_with(|| RowsReservation::new(memory))
            .reserve(rows.get_array_memory_size())?;
        self.rows.push(rows);
        Ok(())
    }
}

impl StreamSinkWriter for CdcWriter {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<(), KrishivError>> {
        ready(self.take(batch.data().clone())).boxed()
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn, KrishivError>> {
        {
            let mut staged = self.sink.staged();
            let of_epoch = staged.entry(epoch).or_default();
            of_epoch.rows.append(&mut self.rows);
            of_epoch.charges.extend(self.charge.take());
        }
        ready(Ok(PreparedTxn {
            sink_id: self.sink.sink_id.clone(),
            epoch,
            generation: 0,
            format_version: 0,
            has_file_actions: false,
            payload: TxnPayload::None,
        }))
        .boxed()
    }
}

#[cfg(test)]
#[path = "cdc_sink_tests.rs"]
mod tests;
