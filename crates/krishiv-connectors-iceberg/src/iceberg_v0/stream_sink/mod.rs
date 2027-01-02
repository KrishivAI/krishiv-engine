// SPDX-License-Identifier: Apache-2.0
//! The streaming sink of one Iceberg table: append mode, exactly once.
//!
//! A task writes data files that no snapshot names and [`payload`] carries them in the
//! checkpoint's manifest. The coordinator commits a group's files as one append with the mark of
//! (query id, sink id). A restart commits what the newest checkpoint holds, unless the table has
//! its mark already, and deletes what older runs left.

mod commit;
mod compat;
mod names;
mod payload;
mod recover;
mod writer;

use std::any::Any;
use std::fmt;
use std::sync::{Arc, Mutex};

use futures::FutureExt;
use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::mv_table::{OnLostMark, SinkLineage, SinkMark};
use krishiv_stream::{
    Delivery, LeftStaged, PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome,
    StreamSink, StreamSinkWriter, StreamTaskContext,
};
use krishiv_types::stream::{QueryId, SinkId};

use self::commit::{Committer, Group, OnIncompatible};
use self::names::Staged;
use self::payload::Payload;
use self::writer::{Target, TaskWriter};
use super::sink::io_clock;
use super::table::IcebergTable;
use super::validate::SeenHistory;

/// How a streaming query writes a table.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StreamSinkOptions {
    /// The query, the same after a restart.
    pub query_id: QueryId,
    /// The sink's id in the query.
    pub sink_id: SinkId,
    /// This run and the runs that it continues; a commit of another run is refused.
    pub writer: Option<SinkLineage>,
    /// The run's writer token (`krishiv.stream.writerToken`): a commit of a run with a lower one is
    /// refused. Without a token, a run of the same query with a lower generation is.
    pub token: Option<u64>,
    /// What the tokens are compared in (`krishiv.stream.writerScope`); none for the query's id.
    pub scope: Option<String>,
    /// What a commit does when the table lost the sink's mark.
    pub on_lost_mark: OnLostMark,
    /// Leaves files out that the changed table cannot take, instead of failing the query.
    pub skip_incompatible: bool,
}

impl StreamSinkOptions {
    /// The options of `sink_id` in `query_id`: no writer, no token, a lost mark fails.
    #[must_use]
    pub fn new(query_id: QueryId, sink_id: SinkId) -> Self {
        Self {
            query_id,
            sink_id,
            writer: None,
            token: None,
            scope: None,
            on_lost_mark: OnLostMark::Fail,
            skip_incompatible: false,
        }
    }
}

/// Appends the rows of a streaming query to one Iceberg table.
pub struct IcebergStreamSink {
    target: Target,
    committer: Committer,
    /// What lives as long as the sink ([`Self::holding`]).
    held: Option<Arc<dyn Any + Send + Sync>>,
}

impl fmt::Debug for IcebergStreamSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergStreamSink")
            .field("table", &self.committer.table.name())
            .field("query", &self.target.query)
            .field("sink", &self.target.sink)
            .field("holds", &self.held.is_some())
            .finish_non_exhaustive()
    }
}

impl IcebergTable {
    /// The sink that appends a streaming query's rows to this table's `main` branch.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a table that the catalog serves read-only, and for one
    /// without a uuid, which format version 1 allows: nothing would tell it from a table made
    /// again under its name, or its files from another table's in the same folder.
    pub fn stream_sink(
        &self,
        options: StreamSinkOptions,
    ) -> Result<IcebergStreamSink, KrishivError> {
        let table = self.committer.clone().ok_or_else(|| {
            KrishivError::from(KrishivUnsupportedFeature {
                feature: format!(
                    "a streaming write into {}: the catalog serves it read-only",
                    self.table.identifier().name()
                ),
            })
        })?;
        let clock = match &self.clock {
            Some(clock) => Arc::clone(clock),
            None => io_clock(&self.registered)?,
        };
        let metadata = self.table.metadata();
        if metadata.uuid().is_nil() {
            let feature = format!(
                "a streaming write into {}: the table's metadata has no table-uuid, which tells \
                 the table from another one. Copy it into a new table and write there",
                self.table.identifier().name()
            );
            return Err(KrishivUnsupportedFeature { feature }.into());
        }
        let branch = "main".to_owned();
        let mark = SinkMark::new(options.query_id.to_string(), options.sink_id.as_str())?;
        let seen = SeenHistory::default().with(metadata, &branch, &mark);
        Ok(IcebergStreamSink {
            committer: Committer {
                registered: self.registered.clone(),
                file_io: self.table.file_io().clone(),
                table,
                clock,
                max_metadata_bytes: self.max_metadata_bytes,
                branch: branch.clone(),
                uuid: metadata.uuid().to_string(),
                mark,
                query: options.query_id,
                sink: options.sink_id.clone(),
                writer: options.writer,
                scope: options.scope,
                token: options.token,
                generation: Mutex::new(None),
                on_lost: options.on_lost_mark,
                on_incompatible: if options.skip_incompatible {
                    OnIncompatible::Skip
                } else {
                    OnIncompatible::Fail
                },
                lost: Mutex::new(None),
                seen: Mutex::new(Arc::new(seen)),
            },
            target: Target {
                registered: self.registered.clone(),
                metadata: Arc::new(metadata.clone()),
                branch,
                query: options.query_id,
                sink: options.sink_id,
            },
            held: None,
        })
    }
}

impl IcebergStreamSink {
    /// Keeps `held` for as long as the sink: the owner of the table's
    /// [`StorageRegistration`](crate::StorageRegistration), without which a commit cannot load the table again.
    #[must_use]
    pub fn holding(mut self, held: Arc<dyn Any + Send + Sync>) -> Self {
        self.held = Some(held);
        self
    }

    /// Refuses a call for another query or sink than the one this sink was made for.
    fn own(&self, query: QueryId, sink: &SinkId) -> Result<(), KrishivError> {
        if query == self.target.query && *sink == self.target.sink {
            return Ok(());
        }
        let message = format!(
            "the Iceberg sink {} of the query {} was called for the sink {} of the query {query}",
            self.target.sink.as_str(),
            self.target.query,
            sink.as_str()
        );
        Err(InternalError { message }.into())
    }
}

impl StreamSink for IcebergStreamSink {
    fn delivery(&self) -> Delivery {
        Delivery::ExactlyOnce
    }

    fn enforces_writer_token(&self) -> bool {
        true
    }

    fn stages_as(&self, txn: &PreparedTxn) -> bool {
        !payload::foreign(txn)
    }

    fn writer(&self, ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>, KrishivError> {
        self.own(ctx.query, &self.target.sink)?;
        Ok(Box::new(TaskWriter {
            target: self.target.clone(),
            partition: ctx.task.partition,
            staged: Staged {
                generation: ctx.generation,
                // No epoch up to the restored one is written again, also when none is released
                // yet: a lower number would make a later start keep the file as a committed one's.
                epoch: ctx
                    .released
                    .get()
                    .map_or(0, |e| e.0.saturating_add(1))
                    .max(ctx.first_epoch.0),
                writer: ctx.writer.hex(),
            },
            exec: Arc::clone(&ctx.exec),
            open: None,
        }))
    }

    fn commit(
        &self,
        key: StreamCommit,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome, KrishivError>> {
        async move {
            self.own(key.query_id, &key.sink_id)?;
            let payloads = Payload::all(&txns)?;
            let group = Group {
                epoch: key.c.0,
                committed_through: key.committed_through.map(|e| e.0),
                recovered: key.recovered,
                recovered_set_has_files: key.recovered_set_has_files,
                generation: txns.iter().map(|t| t.generation).max(),
            };
            self.committer.commit(&group, &payloads).await
        }
        .boxed()
    }

    fn recover<'a>(
        &'a self,
        query_id: QueryId,
        sink_id: &'a SinkId,
        cleanup: StagedCleanup<'a>,
    ) -> BoxFuture<'a, Result<LeftStaged, KrishivError>> {
        async move {
            self.own(query_id, sink_id)?;
            self.committer.run_as(cleanup.generation);
            recover::sweep(&self.target, &self.committer, cleanup).await
        }
        .boxed()
    }

    fn abort<'a>(
        &'a self,
        query_id: QueryId,
        sink_id: &'a SinkId,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        async move {
            self.own(query_id, sink_id)?;
            recover::discard(&self.target, &self.committer, &txns).await
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests;
