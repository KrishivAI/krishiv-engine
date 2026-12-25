// SPDX-License-Identifier: Apache-2.0
//! The streaming sink: one append per epoch, which names the query, the sink and the epoch.
//!
//! The files of an epoch are written before its checkpoint and named in the prepared transaction,
//! so any process can commit them. A commit looks for the epoch in the table's transactions since
//! the files were written, and Lance looks again when another writer got in between.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use futures::future::{BoxFuture, ready};
use futures::{FutureExt, StreamExt};
use krishiv_arrow_bridge::schema_59_to_60;
use krishiv_common::error::{KrishivConcurrentCommit, KrishivError};
use krishiv_exec::{Result, TaskContext};
use krishiv_stream::StreamTaskContext;
use krishiv_stream::sink::{
    Delivery, PreparedTxn, StreamCommit, StreamCommitOutcome, StreamSink, StreamSinkWriter,
    TxnPayload,
};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, QueryId, SinkId};
use lance_core::Error;
use lance_table::format::Fragment;
use lance_table::io::commit::ConditionalPutCommitHandler;
use lance_table::transaction::{Operation, TransactionBuilder};
use lance_table_runtime::commit::CommitDestination;
use lance_table_runtime::{CommitBuilder, Table};
use tokio::runtime::Handle;

use super::{open, unsupported};
use crate::error::{from_lance, internal};
use crate::options::LanceWriteOptions;
use crate::sink::{DriverWriter, Job, Target, lost};
use crate::stored::existing_schema;
use crate::table::{COUNTING, LanceLocation, LanceRef};

/// The transaction property of a stream's commit: `<query>/<sink>/<epoch>`.
const EPOCH_PROPERTY: &str = "krishiv.stream.epoch";
const PAYLOAD_VERSION: u8 = 1;

fn mark(query: QueryId, sink: &SinkId, epoch: EpochId) -> String {
    format!("{:032x}/{}/{}", query.0, sink.as_str(), epoch.0)
}

/// The epoch in `value`, when it is a mark of (`query`, `sink`).
fn epoch_of(value: &str, query: QueryId, sink: &SinkId) -> Option<EpochId> {
    let epoch = EpochId(value.rsplit_once('/')?.1.parse().ok()?);
    (mark(query, sink, epoch) == value).then_some(epoch)
}

/// The files of one prepared transaction.
struct Staged {
    /// The version they were written on.
    read_version: u64,
    fragments: Vec<Fragment>,
}

impl Staged {
    fn encode(&self) -> Result<TxnPayload> {
        let json = serde_json::json!({
            "read_version": self.read_version,
            "fragments": self.fragments,
        });
        let bytes = serde_json::to_vec(&json).map_err(|e| internal(&e.to_string()))?;
        Ok(TxnPayload::Inline(bytes.into()))
    }

    /// `None` for a transaction without rows.
    fn decode(txn: &PreparedTxn) -> Result<Option<Self>> {
        if txn.format_version != PAYLOAD_VERSION {
            return Err(internal("a Lance stream transaction of another format"));
        }
        let bytes = match &txn.payload {
            TxnPayload::None => return Ok(None),
            TxnPayload::Inline(bytes) => bytes,
            TxnPayload::Staged(_) => return Err(wrong_payload()),
        };
        let mut json: serde_json::Value =
            serde_json::from_slice(bytes).map_err(|_| wrong_payload())?;
        let read_version = json
            .get("read_version")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(wrong_payload)?;
        let fragments = json
            .get_mut("fragments")
            .map(serde_json::Value::take)
            .ok_or_else(wrong_payload)?;
        Ok(Some(Self {
            read_version,
            fragments: serde_json::from_value(fragments).map_err(|_| wrong_payload())?,
        }))
    }
}

fn wrong_payload() -> KrishivError {
    internal("not a Lance stream transaction")
}

struct Inner {
    location: LanceLocation,
    options: LanceWriteOptions,
    sink_id: SinkId,
    handle: Handle,
}

impl Inner {
    /// An append of rows stored as `stored` to `table`.
    fn job(&self, table: Table, stored: SchemaRef) -> Job {
        Job {
            handle: self.handle.clone(),
            session: table.session(),
            uri: table.uri().to_owned(),
            name: self.location.name.clone(),
            target: Target::Append(Arc::new(table)),
            stored,
            options: self.options.clone(),
            idempotency_key: None,
        }
    }

    /// The newest epoch of (`query`, `sink`) committed to `table` after version `after`.
    ///
    /// Fails when one of those versions was cleaned up: the epoch may have been in it, and to
    /// commit it again would double its rows.
    async fn committed(
        &self,
        table: &Table,
        query: QueryId,
        sink: &SinkId,
        after: u64,
    ) -> Result<Option<EpochId>> {
        let versions = (after.saturating_add(1)..=table.version_id()).rev();
        let mut transactions = futures::stream::iter(versions)
            .map(|v| async move { (v, table.read_transaction_by_version(v).await) }.boxed())
            .buffered(COUNTING);
        while let Some((version, transaction)) = transactions.next().await {
            let transaction = transaction.map_err(|e| match e {
                Error::DatasetNotFound { .. } | Error::VersionNotFound { .. } => unsupported(
                    &self.location.name,
                    format!(
                        "finishing a streaming epoch written on version {after}: version \
                         {version} was cleaned up, so whether the epoch is in the table is not \
                         known; start the query with a new checkpoint"
                    ),
                ),
                e => from_lance(&e, &self.location.name),
            })?;
            let epoch = transaction
                .as_ref()
                .and_then(|t| t.transaction_properties.as_ref())
                .and_then(|p| p.get(EPOCH_PROPERTY))
                .and_then(|value| epoch_of(value, query, sink));
            // Epochs are committed in order, so the first one found is the newest.
            if epoch.is_some() {
                return Ok(epoch);
            }
        }
        Ok(None)
    }

    /// Never deletes a file, also when the commit fails: the checkpoint names them, and recovery
    /// commits them again.
    async fn commit(
        &self,
        key: StreamCommit,
        txns: Vec<PreparedTxn>,
    ) -> Result<StreamCommitOutcome> {
        let mut staged = Vec::new();
        for txn in &txns {
            if let Some(files) = Staged::decode(txn)? {
                staged.push((txn.epoch, files));
            }
        }
        let Some(oldest) = staged.iter().map(|(_, s)| s.read_version).min() else {
            return Ok(StreamCommitOutcome::SkippedEmpty);
        };
        let table = open(&self.location, &LanceRef::Latest).await?;
        // A commit of these files is newer than the version they were written on.
        let done = self
            .committed(&table, key.query_id, &key.sink_id, oldest)
            .await?;
        if done.is_some_and(|done| done >= key.c) {
            return Ok(StreamCommitOutcome::NoOp);
        }
        staged.retain(|(epoch, _)| done.is_none_or(|done| *epoch > done));
        // Lance checks what every version since this one did against the append.
        let Some(read_version) = staged.iter().map(|(_, s)| s.read_version).min() else {
            return Ok(StreamCommitOutcome::SkippedEmpty);
        };
        let fragments = staged.into_iter().flat_map(|(_, s)| s.fragments).collect();
        let value = mark(key.query_id, &key.sink_id, key.c);
        // On the transaction: the commit's own properties are not those `execute` compares.
        let properties = HashMap::from([(EPOCH_PROPERTY.to_owned(), value)]);
        let transaction = TransactionBuilder::new(read_version, Operation::Append { fragments })
            .transaction_properties(Some(Arc::new(properties)))
            .build();
        let session = table.session();
        let result = CommitBuilder::new(CommitDestination::Table(Arc::new(table)))
            .with_session(session)
            .with_commit_handler(Arc::new(ConditionalPutCommitHandler))
            .with_append_idempotency_property(EPOCH_PROPERTY)
            .execute(transaction)
            .await;
        match result {
            Ok(_) => Ok(StreamCommitOutcome::Committed),
            // Another process committed the same epoch, with the same files.
            Err(e) if e.append_already_committed_version().is_some() => {
                Ok(StreamCommitOutcome::NoOp)
            }
            Err(e) => Err(match lost(&e, read_version) {
                Some(version) => KrishivConcurrentCommit {
                    root: self.location.name.clone(),
                    version: version.to_string(),
                }
                .into(),
                None => from_lance(&e, &self.location.name),
            }),
        }
    }

    /// Deletes the files of `txns`, unless an epoch of theirs may be in the table.
    async fn abort(&self, query: QueryId, sink: &SinkId, txns: &[PreparedTxn]) -> Result<()> {
        let mut staged = Vec::new();
        for txn in txns {
            if let Some(files) = Staged::decode(txn)? {
                staged.push((txn.epoch, files));
            }
        }
        let Some(oldest) = staged.iter().map(|(_, s)| s.read_version).min() else {
            return Ok(());
        };
        let table = open(&self.location, &LanceRef::Latest).await?;
        let done = self.committed(&table, query, sink, oldest).await?;
        let job = self.job(table, Arc::new(Schema::empty()));
        for (epoch, files) in staged {
            if done.is_none_or(|done| epoch > done) {
                job.delete(&files.fragments).await;
            }
        }
        Ok(())
    }
}

/// A Lance table as the sink of a streaming query, in append mode.
///
/// Every epoch is one version of the table, and none when it has no rows. The table must exist,
/// and the caller has matched the rows' columns to its columns, as for a batch append: a column of
/// the table that the rows lack is read as NULL.
///
/// Files of an epoch that never got to a checkpoint stay in the table's folder without being part
/// of a version. `VACUUM` removes them, as it does after any write that was cut off.
#[derive(Clone)]
pub struct LanceStreamSink {
    inner: Arc<Inner>,
}

impl fmt::Debug for LanceStreamSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LanceStreamSink")
            .field("table", &self.inner.location.name)
            .field("sink_id", &self.inner.sink_id)
            .finish_non_exhaustive()
    }
}

impl LanceStreamSink {
    /// The sink `sink_id` of a query, which appends to the table at `location`. The files are
    /// written by tasks on `handle`.
    #[must_use]
    pub fn new(
        location: LanceLocation,
        options: LanceWriteOptions,
        sink_id: SinkId,
        handle: Handle,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                location,
                options,
                sink_id,
                handle,
            }),
        }
    }
}

impl StreamSink for LanceStreamSink {
    fn delivery(&self) -> Delivery {
        Delivery::ExactlyOnce
    }

    fn writer(&self, ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>> {
        Ok(Box::new(LanceStreamWriter {
            sink: Arc::clone(&self.inner),
            exec: Arc::clone(&ctx.exec),
            generation: ctx.generation,
            writer: None,
        }))
    }

    fn commit(
        &self,
        key: StreamCommit,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome>> {
        self.inner.commit(key, txns).boxed()
    }

    /// Nothing to do: file names are random and say nothing about a query, so files no checkpoint
    /// names are left to `VACUUM`.
    fn recover<'a>(
        &'a self,
        _query_id: QueryId,
        _sink_id: &'a SinkId,
        _generation: u32,
        _committed_through: Option<EpochId>,
        _floor: Option<(u32, EpochId)>,
        _keep: &'a [PreparedTxn],
    ) -> BoxFuture<'a, Result<()>> {
        ready(Ok(())).boxed()
    }

    fn abort<'a>(
        &'a self,
        query_id: QueryId,
        sink_id: &'a SinkId,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<()>> {
        async move { self.inner.abort(query_id, sink_id, &txns).await }.boxed()
    }
}

/// One task's writer.
struct LanceStreamWriter {
    sink: Arc<Inner>,
    exec: Arc<TaskContext>,
    generation: u32,
    /// The write of this epoch, from its first rows on.
    writer: Option<DriverWriter>,
}

impl LanceStreamWriter {
    /// A write on the newest version, so the table's schema may change between epochs.
    async fn start(&self, rows: &Schema) -> Result<DriverWriter> {
        let table = open(&self.sink.location, &LanceRef::Latest).await?;
        let stored: Schema = schema_59_to_60(&table.schema().into())?;
        let stored = existing_schema(rows, &stored)?;
        let memory = self.exec.consumer();
        Ok(DriverWriter::new(
            Arc::new(self.sink.job(table, stored)),
            memory.reservation(),
            memory.reservation(),
        ))
    }

    async fn append(&mut self, batch: &Batch) -> Result<()> {
        let rows = batch.data();
        if rows.num_rows() == 0 {
            return Ok(());
        }
        if self.writer.is_none() {
            self.writer = Some(self.start(rows.schema_ref()).await?);
        }
        let writer = self
            .writer
            .as_mut()
            .ok_or_else(|| internal("a Lance stream write that did not start"))?;
        writer.reserve(rows).await?;
        writer.write(rows.clone()).await
    }

    async fn finish(&mut self) -> Result<Option<Staged>> {
        let Some(writer) = &mut self.writer else {
            return Ok(None);
        };
        writer.finish().await?;
        let staged = writer.take_fragments();
        self.writer = None;
        Ok(staged.map(|(read_version, fragments)| Staged {
            read_version,
            fragments,
        }))
    }

    /// Drops the rows of an epoch that failed, with their files.
    async fn clear(&mut self) {
        if let Some(writer) = &mut self.writer {
            writer.abort().await;
        }
        self.writer = None;
    }
}

impl StreamSinkWriter for LanceStreamWriter {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        async move {
            let written = self.append(batch).await;
            if written.is_err() {
                self.clear().await;
            }
            written
        }
        .boxed()
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        async move {
            let staged = match self.finish().await {
                Ok(staged) => staged,
                Err(e) => {
                    self.clear().await;
                    return Err(e);
                }
            };
            Ok(PreparedTxn {
                sink_id: self.sink.sink_id.clone(),
                epoch,
                generation: self.generation,
                format_version: PAYLOAD_VERSION,
                has_file_actions: staged.is_some(),
                payload: staged.map_or(Ok(TxnPayload::None), |s| s.encode())?,
            })
        }
        .boxed()
    }
}

impl Drop for LanceStreamWriter {
    /// A cancelled task leaves no files behind.
    fn drop(&mut self) {
        if let Some(mut writer) = self.writer.take() {
            self.sink.handle.spawn(async move { writer.abort().await });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mark_belongs_to_one_query_and_sink() {
        let sink = SinkId::default_single();
        let value = mark(QueryId(7), &sink, EpochId(12));
        assert_eq!(epoch_of(&value, QueryId(7), &sink), Some(EpochId(12)));
        assert_eq!(epoch_of(&value, QueryId(8), &sink), None);
        let other = SinkId::parse("other").unwrap();
        assert_eq!(epoch_of(&value, QueryId(7), &other), None);
        assert_eq!(epoch_of("12", QueryId(7), &sink), None);
    }
}
