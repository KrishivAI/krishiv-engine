// SPDX-License-Identifier: Apache-2.0
//! The streaming writer of a Spark Connect client's Python data source, one batch of a query at a time:
//! [`SourceInstance::stream_writer`] makes the batch's [`StreamWriter`], which writes each partition's
//! [`StreamWriteRows`] and then commits or aborts the batch with the partitions' [`StreamCommitMessage`]s.
//!
//! As in Spark, each step runs in any worker with a writer of its own: a partition writes with a copy of the batch's
//! writer, and `commit` and `abort` get a new one. A partition's rows are collected before its step starts, in memory
//! up to [`HELD`] bytes and then in a temporary file, so a step never holds a worker while it waits for rows that
//! another call of the session may have to make.
//!
//! The Python side is `python/krishiv/_udf/stream_sink.py`.

use std::fs::File;
use std::io::{BufReader, BufWriter, Seek as _};
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter as IpcWriter;
use arrow_schema::{Field, Schema};
use futures::future::BoxFuture;
use krishiv_common::error::{KrishivError, KrishivPythonDataSourceLimit};
use krishiv_exec::carrier::recarried_array;
use krishiv_types::DataType;
use krishiv_types::arrow::client_arrow_type;
use serde_json::{Value, json};

use crate::sources::{MAX_STEP_RESULT, SourceInstance, SourceReadLimits, internal};

/// The most bytes of a partition's rows kept in memory, give or take a batch.
const HELD: usize = 16 << 20;

/// What a partition's `write` returned: its pickled `WriterCommitMessage`.
#[derive(Clone)]
pub struct StreamCommitMessage(Buffer);

#[cfg(feature = "streaming")]
impl StreamCommitMessage {
    pub(crate) fn from_bytes(bytes: &[u8]) -> Self {
        Self(Buffer::from(bytes))
    }

    pub(crate) fn as_bytes(&self) -> &[u8] {
        self.0.as_slice()
    }
}

impl std::fmt::Debug for StreamCommitMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "StreamCommitMessage({} bytes)", self.0.len())
    }
}

/// The writer of one batch, pickled.
#[derive(Debug, Clone)]
pub struct StreamWriter {
    instance: SourceInstance,
    overwrite: bool,
    pickled: Buffer,
}

impl SourceInstance {
    /// Makes the writer of one batch: `streamWriter(schema, overwrite)`, the schema this instance's (so make the
    /// instance with the schema of the rows). `overwrite` is true in complete mode.
    ///
    /// The future fails with `PYTHON_DATA_SOURCE_ERROR` when the source gives no writer, and otherwise as
    /// [`SourceClass::create`](crate::SourceClass::create)'s.
    pub fn stream_writer(
        &self,
        overwrite: bool,
    ) -> BoxFuture<'static, Result<StreamWriter, KrishivError>> {
        let instance = self.clone();
        let step = self.host.step(
            "stream_writer",
            self.pickled.clone(),
            self.write_request(overwrite),
            MAX_STEP_RESULT,
        );
        Box::pin(async move {
            Ok(StreamWriter {
                pickled: step.await?.blob,
                instance,
                overwrite,
            })
        })
    }

    fn write_request(&self, overwrite: bool) -> Value {
        json!({"schema": DataType::Struct(self.schema().clone()).json(), "overwrite": overwrite})
    }
}

impl StreamWriter {
    /// Writes one partition (`write`); a partition without rows is written too. Dropping the future kills the worker.
    ///
    /// The future fails with `PYTHON_EXCEPTION` when the user's code fails or returns no `WriterCommitMessage`. The
    /// caller then aborts the batch.
    pub fn write(
        &self,
        rows: StreamWriteRows,
    ) -> BoxFuture<'static, Result<StreamCommitMessage, KrishivError>> {
        let rows = match rows.batches() {
            Ok(rows) => rows,
            Err(e) => return Box::pin(std::future::ready(Err(e))),
        };
        let step = self.instance.host.write_step(
            "stream_write",
            self.pickled.clone(),
            self.instance.write_request(self.overwrite),
            rows,
            MAX_STEP_RESULT,
        );
        Box::pin(async move { Ok(StreamCommitMessage(step.await?.blob)) })
    }

    /// Commits batch `batch` with the message of each partition (`commit`).
    ///
    /// The future fails with `PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR` when the user's code fails. The caller then
    /// aborts the batch.
    pub fn commit(
        &self,
        batch: u64,
        messages: &[Option<StreamCommitMessage>],
    ) -> BoxFuture<'static, Result<(), KrishivError>> {
        self.finish(batch, messages, false)
    }

    /// Aborts batch `batch` (`abort`); `None` stands for a partition that was not written.
    ///
    /// The future fails as [`Self::commit`]'s.
    pub fn abort(
        &self,
        batch: u64,
        messages: &[Option<StreamCommitMessage>],
    ) -> BoxFuture<'static, Result<(), KrishivError>> {
        self.finish(batch, messages, true)
    }

    fn finish(
        &self,
        batch: u64,
        messages: &[Option<StreamCommitMessage>],
        abort: bool,
    ) -> BoxFuture<'static, Result<(), KrishivError>> {
        let instance = self.instance.pickled.as_slice();
        let mut request = self.instance.write_request(self.overwrite);
        request["batch"] = json!(batch);
        request["abort"] = json!(abort);
        request["instance"] = json!(instance.len());
        request["messages"] = messages
            .iter()
            .map(|m| m.as_ref().map(|m| m.0.len()))
            .collect();
        let mut blob = instance.to_vec();
        for message in messages.iter().flatten() {
            blob.extend_from_slice(message.0.as_slice());
        }
        let step = self.instance.host.step(
            "stream_finish",
            Buffer::from_vec(blob),
            request,
            MAX_STEP_RESULT,
        );
        Box::pin(async move { step.await.map(drop) })
    }
}

/// The rows of one partition of a batch, collected for [`StreamWriter::write`]. The bytes held in memory are not
/// counted by any reservation; the file has no name and goes away with this value.
pub struct StreamWriteRows {
    source: String,
    names: Vec<String>,
    limits: SourceReadLimits,
    held: Vec<RecordBatch>,
    bytes: usize,
    file: Option<IpcWriter<BufWriter<File>>>,
}

impl std::fmt::Debug for StreamWriteRows {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamWriteRows")
            .field("source", &self.source)
            .field("held", &self.bytes)
            .field("spilled", &self.file.is_some())
            .finish_non_exhaustive()
    }
}

impl StreamWriteRows {
    /// No rows yet, for a write to `instance`. `limits` gives the rows of a batch the writer sees, and the place and
    /// the most bytes of the temporary file.
    #[must_use]
    pub fn new(instance: &SourceInstance, limits: SourceReadLimits) -> Self {
        Self {
            source: instance.host.registered.name.clone(),
            names: instance
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().to_owned())
                .collect(),
            limits,
            held: Vec::new(),
            bytes: 0,
            file: None,
        }
    }

    #[cfg(feature = "streaming")]
    /// Whether no row was pushed.
    pub(crate) fn is_empty(&self) -> bool {
        self.held.is_empty() && self.file.is_none()
    }

    /// Adds the rows of `batch`, whose columns are the instance's schema in order. May write to disk, so it blocks
    /// for that long.
    ///
    /// # Errors
    /// `KRISHIV_PYTHON_DATA_SOURCE_LIMIT` when the file would hold more than its limit; `INTERNAL_ERROR` when the disk
    /// fails, or for a batch of another width.
    pub fn push(&mut self, batch: &RecordBatch) -> Result<(), KrishivError> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let batch = self.client_form(batch)?;
        if self.file.is_none() && self.bytes < HELD {
            self.bytes = self.bytes.saturating_add(batch.get_array_memory_size());
            self.held.push(batch);
            return Ok(());
        }
        let file = match &mut self.file {
            Some(file) => file,
            none => {
                let file = tempfile::tempfile_in(&self.limits.spill_dir).map_err(disk)?;
                none.insert(
                    IpcWriter::try_new(BufWriter::new(file), &batch.schema()).map_err(disk)?,
                )
            }
        };
        file.write(&batch).map_err(disk)?;
        // Flushed by the writer's buffer in its own time, so the length lags by at most that buffer.
        let held = file.get_ref().get_ref().metadata().map_err(disk)?.len();
        if held > self.limits.max_spill_bytes {
            return Err(KrishivPythonDataSourceLimit {
                source: self.source.clone(),
                bytes: held.to_string(),
                limit: self.limits.max_spill_bytes.to_string(),
            }
            .into());
        }
        Ok(())
    }

    /// `batch` under the schema's names, each column in the form Python is sent.
    fn client_form(&self, batch: &RecordBatch) -> Result<RecordBatch, KrishivError> {
        if batch.num_columns() != self.names.len() {
            return Err(internal(
                "a batch of another width than the data source's schema",
            ));
        }
        let schema = batch.schema();
        let mut fields = Vec::with_capacity(self.names.len());
        let mut columns = Vec::with_capacity(self.names.len());
        for ((name, field), column) in self.names.iter().zip(schema.fields()).zip(batch.columns()) {
            let client = client_arrow_type(column.data_type());
            columns.push(recarried_array(column, &client)?);
            fields.push(Field::new(name, client, field.is_nullable()));
        }
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)
            .map_err(|e| internal(&format!("rows for a Python data source: {e}")))
    }

    /// The rows in the order they were added, at most the limit's rows a batch.
    fn batches(
        self,
    ) -> Result<
        impl Iterator<Item = Result<RecordBatch, KrishivError>> + Send + 'static,
        KrishivError,
    > {
        let max = usize::try_from(self.limits.max_rows()).unwrap_or(usize::MAX);
        let spilled = match self.file {
            None => None,
            Some(writer) => {
                let mut file = writer
                    .into_inner()
                    .map_err(disk)?
                    .into_inner()
                    .map_err(|e| disk(e.into_error()))?;
                file.rewind().map_err(disk)?;
                Some(StreamReader::try_new(BufReader::new(file), None).map_err(disk)?)
            }
        };
        let spilled = spilled.into_iter().flatten().map(|b| b.map_err(disk));
        let all = self.held.into_iter().map(Ok).chain(spilled);
        Ok(all.flat_map(move |batch| {
            let (batch, error) = match batch {
                Ok(batch) => (Some(batch), None),
                Err(e) => (None, Some(Err(e))),
            };
            let slices = batch.into_iter().flat_map(move |b| {
                let rows = b.num_rows();
                (0..rows)
                    .step_by(max)
                    .map(move |at| Ok(b.slice(at, max.min(rows - at))))
            });
            slices.chain(error)
        }))
    }
}

fn disk(e: impl std::fmt::Display) -> KrishivError {
    internal(&format!(
        "the temporary file of a write to a Python data source: {e}"
    ))
}
