// SPDX-License-Identifier: Apache-2.0
//! The file write: [`FileWriteSink`] writes a pipeline's rows as files of
//! one [`FileFormat`] and, as the source side of the breaker, returns one
//! row per file written ([`FileWrite`] wires both).
//!
//! - **One writer task per driver.** `sink` stays sync and bounded: it
//!   hands the batch to a [`FileWriter`] running on its own task through a
//!   bounded channel, and reports [`SinkStatus::Blocked`] while the channel
//!   is full (the encoder or the upload window is behind). Each driver
//!   writes its own files, named as Spark names a task's files
//!   (`part-<task>-<uuid>-c<n>`): the task number is the sink's, and the
//!   drivers share the file counter, so names never collide within a task
//!   or with another task's. `maxRecordsPerFile` and target-size rollover
//!   apply per file.
//! - **Nothing of a failed or cancelled write stays visible.** `combine`
//!   tells the driver's writer to finish its last file; `finalize` waits
//!   for every writer and then tells them to keep their files, or, if any
//!   failed, to delete them. A writer whose driver ended without `combine`
//!   (cancellation, another task's error) aborts its open upload and
//!   deletes its finished files; one whose `finalize` never came deletes
//!   them too. The query ends only after every writer task has (they count
//!   as the query's blocking work), so its memory pool is empty by then.
//! - Files land under the write's staging directory; publishing them is
//!   the commit protocol's job, never a rename.

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_io::{FileFormat, FileWriter, FormatOptions, IoContext, WriteOptions, WrittenFileInfo};
use krishiv_types::batch::Batch;
use tokio::sync::{mpsc, oneshot};

use super::{global_ref, local_mut};
use crate::context::{InFlight, TaskContext};
use crate::error::{Result, internal};
use crate::operator::{GlobalState, LocalState, Sink, SinkStatus, Source};
use crate::pipeline::{ExecNode, PipelineBuilder};

/// Batches queued per driver before its sink blocks.
const QUEUED_BATCHES: usize = 2;

type Outcome = Result<Vec<WrittenFileInfo>>;

/// Writes its input as files and returns them (see the module docs).
pub struct FileWriteSink {
    format: Arc<dyn FileFormat>,
    io: IoContext,
    schema: SchemaRef,
    format_options: FormatOptions,
    options: WriteOptions,
    /// The input column holding each row's bucket id, for bucketed output.
    bucket_column: Option<usize>,
    output: SchemaRef,
    /// The files of the finished write, with their statistics.
    files: Mutex<Vec<WrittenFileInfo>>,
    /// Every driver writes through one writer ([`FileWriteSink::with_one_writer`]).
    one_writer: bool,
}

impl std::fmt::Debug for FileWriteSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileWriteSink")
            .field("format", &self.format.name())
            .field("dir", &self.options.dir)
            .finish_non_exhaustive()
    }
}

/// One driver's writer task, as `finalize` sees it.
struct Writer {
    done: oneshot::Receiver<Outcome>,
    keep: oneshot::Sender<bool>,
}

/// The one writer of a [`FileWriteSink::with_one_writer`] sink, between its drivers.
/// Dropped without `finalize` (a failed or cancelled query), it aborts the writer: the
/// commit channel closes unsent.
struct Shared {
    batches: mpsc::Sender<RecordBatch>,
    commit: Option<oneshot::Sender<()>>,
    writer: Option<Writer>,
    failed: Arc<Mutex<Option<KrishivError>>>,
    stop: Arc<AtomicBool>,
}

impl Drop for Shared {
    /// A query that ends without `finalize` stops the writer before its next file instead of
    /// writing the queued rows, as a driver's own writer does.
    fn drop(&mut self) {
        if self.commit.is_some() {
            self.stop.store(true, Ordering::Release);
        }
    }
}

struct WriteGlobal {
    /// File numbers of the task, shared by its drivers' writers.
    file_numbers: Arc<AtomicU32>,
    /// The writer every driver sends to, when the sink has one.
    shared: Mutex<Option<Shared>>,
    writers: Mutex<Vec<Writer>>,
    written: Mutex<Vec<WrittenFileInfo>>,
}

struct WriteLocal {
    batches: mpsc::Sender<RecordBatch>,
    commit: Option<oneshot::Sender<()>>,
    writer: Option<Writer>,
    /// The writer's error, once it failed (it then closes the channel).
    failed: Arc<Mutex<Option<KrishivError>>>,
    /// Set when the driver ends without `combine` (cancelled or failed): the
    /// writer stops before its next file instead of writing the queued rows.
    stop: Arc<AtomicBool>,
}

impl Drop for WriteLocal {
    fn drop(&mut self) {
        if self.commit.is_some() {
            self.stop.store(true, Ordering::Release);
        }
    }
}

/// The channels of one writer task.
struct WriterTask {
    writer: FileWriter,
    batches: mpsc::Receiver<RecordBatch>,
    commit: oneshot::Receiver<()>,
    done: oneshot::Sender<Outcome>,
    keep: oneshot::Receiver<bool>,
    failed: Arc<Mutex<Option<KrishivError>>>,
    io: IoContext,
    store: krishiv_io::PinnedStore,
    /// The query does not end before this task has.
    _in_flight: InFlight,
}

impl WriterTask {
    async fn run(self) {
        let Self {
            mut writer,
            mut batches,
            commit,
            done,
            keep,
            failed,
            io,
            store,
            _in_flight,
        } = self;
        while let Some(b) = batches.recv().await {
            if let Err(e) = writer.write(&b).await {
                *failed.lock().unwrap_or_else(PoisonError::into_inner) = Some(e.clone());
                drop(batches);
                writer.abort().await;
                drop(done.send(Err(e)));
                return;
            }
        }
        if commit.await.is_err() {
            // The driver ended without `combine`: cancelled or failed.
            writer.abort().await;
            return;
        }
        let files = match writer.finish().await {
            Ok(files) => files,
            Err(e) => {
                drop(done.send(Err(e)));
                return;
            }
        };
        let kept = done.send(Ok(files.clone())).is_ok() && keep.await.unwrap_or(false);
        if !kept {
            for f in files {
                if let Err(e) = io.delete_pinned(&store, &f.path).await {
                    tracing::warn!(error = %e, "could not delete a file of a failed write");
                }
            }
        }
    }
}

impl FileWriteSink {
    /// The sink with one writer for all of its drivers, so one open file at a time: the
    /// write of a plan gathered into one partition (Spark's `coalesce(1)`), whose pipelines
    /// (the branches of a `UNION ALL`) each have a driver of their own.
    #[must_use]
    pub fn with_one_writer(mut self) -> Self {
        self.one_writer = true;
        self
    }

    /// Writes batches of `schema` in `format` with `options` (one task:
    /// its drivers share the task number and the file counter).
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` if the format cannot write; the
    /// format's [`FileFormat::check_write`] error (an unknown codec, ...).
    pub fn try_new(
        format: Arc<dyn FileFormat>,
        io: IoContext,
        schema: SchemaRef,
        format_options: FormatOptions,
        options: WriteOptions,
    ) -> Result<Self> {
        Self::try_new_bucketed(format, io, schema, format_options, options, None)
    }

    /// [`Self::try_new`] for a bucketed write: `bucket_column` of `schema` holds each row's bucket id,
    /// which no file holds, so the format checks the schema without it.
    ///
    /// # Errors
    /// As [`Self::try_new`].
    pub fn try_new_bucketed(
        format: Arc<dyn FileFormat>,
        io: IoContext,
        schema: SchemaRef,
        format_options: FormatOptions,
        options: WriteOptions,
        bucket_column: Option<usize>,
    ) -> Result<Self> {
        if !format.capabilities(&format_options).write {
            // A format that never writes may say so in its own words.
            format
                .check_write(&schema, &format_options)
                .map_err(|e| e.into_error(format.name()))?;
            return Err(krishiv_common::error::KrishivUnsupportedFeature {
                feature: format!("writing the {} format", format.name()),
            }
            .into());
        }
        // The columns the writer stores: all but the partition columns and the bucket id column.
        let keep: Vec<usize> = (0..schema.fields().len())
            .filter(|i| Some(*i) != bucket_column && !options.partition_by.contains(i))
            .collect();
        let written = if keep.len() == schema.fields().len() {
            Arc::clone(&schema)
        } else {
            Arc::new(
                schema
                    .project(&keep)
                    .map_err(|e| internal(format!("cannot drop the layout columns: {e}")))?,
            )
        };
        format
            .check_write(&written, &format_options)
            .map_err(|e| e.into_error(&format!("{}/{}", options.store, options.dir)))?;
        let output = Arc::new(Schema::new(vec![
            Field::new("path", krishiv_types::DataType::String.to_arrow(), false),
            Field::new("size", DataType::Int64, false),
            Field::new("rows", DataType::Int64, false),
        ]));
        Ok(Self {
            format,
            io,
            schema,
            format_options,
            options,
            bucket_column,
            output,
            files: Mutex::new(Vec::new()),
            one_writer: false,
        })
    }

    /// Makes the output bucketed: `column` of the input holds each row's bucket id (see
    /// [`FileWriter::bucketed_by`]).
    #[must_use]
    pub fn with_bucket_column(mut self, column: Option<usize>) -> Self {
        self.bucket_column = column;
        self
    }

    /// The schema of the rows written.
    #[must_use]
    pub fn input_schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The format and the directory written, for `EXPLAIN`.
    #[must_use]
    pub fn describe(&self) -> String {
        format!(
            "{} to {}/{}",
            self.format.name(),
            self.options.store,
            self.options.dir
        )
    }

    /// The files written, with their statistics (for manifests and the
    /// optimizer), once the write has finished; empty before.
    #[must_use]
    pub fn files(&self) -> Vec<WrittenFileInfo> {
        self.files
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn written_batch(&self, files: &[WrittenFileInfo]) -> Result<RecordBatch> {
        let long = |v: u64| i64::try_from(v).map_err(|_| internal(format!("{v} overflows")));
        let paths: ArrayRef = Arc::new(StringViewArray::from_iter_values(
            files.iter().map(|f| f.path.as_ref()),
        ));
        let sizes: ArrayRef = Arc::new(Int64Array::from(
            files
                .iter()
                .map(|f| long(f.size))
                .collect::<Result<Vec<_>>>()?,
        ));
        let rows: ArrayRef = Arc::new(Int64Array::from(
            files
                .iter()
                .map(|f| long(f.rows))
                .collect::<Result<Vec<_>>>()?,
        ));
        RecordBatch::try_new(Arc::clone(&self.output), vec![paths, sizes, rows])
            .map_err(|e| internal(format!("invalid written-files batch: {e}")))
    }
}

impl FileWriteSink {
    /// A new writer task, as the state of the driver that drives it.
    fn start_writer(&self, ctx: &TaskContext, g: &WriteGlobal) -> Result<WriteLocal> {
        let writer = FileWriter::new_bucketed(
            &self.io,
            Arc::clone(&self.format),
            &self.schema,
            self.format_options.clone(),
            self.options.clone(),
            ctx.consumer().reservation(),
            self.bucket_column,
        )?;
        let writer = match self.bucket_column {
            Some(column) => writer.bucketed_by(&self.schema, column)?,
            None => writer,
        }
        .sharing_file_numbers(Arc::clone(&g.file_numbers));
        let stop = Arc::new(AtomicBool::new(false));
        let writer = writer.stopping_on(Arc::clone(&stop));
        let (batches_tx, batches_rx) = mpsc::channel(QUEUED_BATCHES);
        let (commit_tx, commit_rx) = oneshot::channel();
        let (done_tx, done_rx) = oneshot::channel();
        let (keep_tx, keep_rx) = oneshot::channel();
        let failed = Arc::new(Mutex::new(None));
        let store = writer.store().clone();
        let task = WriterTask {
            writer,
            batches: batches_rx,
            commit: commit_rx,
            done: done_tx,
            keep: keep_rx,
            failed: Arc::clone(&failed),
            io: self.io.clone(),
            store,
            _in_flight: ctx.query().blocking_started(),
        };
        // Detached: it ends on its own once its channels close.
        drop(crate::console::spawn_named(
            ctx.executor(),
            ctx.query(),
            ctx.query().class(),
            &crate::console::io_task_name("file-write"),
            Box::pin(task.run()),
        ));
        Ok(WriteLocal {
            batches: batches_tx,
            commit: Some(commit_tx),
            writer: Some(Writer {
                done: done_rx,
                keep: keep_tx,
            }),
            failed,
            stop,
        })
    }
}

impl Sink for FileWriteSink {
    fn name(&self) -> &'static str {
        "FileWrite"
    }

    fn global_state(&self, _ctx: &TaskContext) -> Result<GlobalState> {
        Ok(Arc::new(WriteGlobal {
            shared: Mutex::new(None),
            file_numbers: Arc::new(AtomicU32::new(0)),
            writers: Mutex::new(Vec::new()),
            written: Mutex::new(Vec::new()),
        }))
    }

    fn local_state(&self, ctx: &TaskContext, global: &GlobalState) -> Result<LocalState> {
        let g = global_ref::<WriteGlobal>(global, "FileWrite")?;
        if !self.one_writer {
            return Ok(Box::new(self.start_writer(ctx, g)?));
        }
        let mut slot = g.shared.lock().unwrap_or_else(PoisonError::into_inner);
        let shared = match &mut *slot {
            Some(shared) => shared,
            empty => {
                let mut first = self.start_writer(ctx, g)?;
                empty.insert(Shared {
                    batches: first.batches.clone(),
                    commit: first.commit.take(),
                    writer: first.writer.take(),
                    failed: Arc::clone(&first.failed),
                    stop: Arc::clone(&first.stop),
                })
            }
        };
        Ok(Box::new(WriteLocal {
            batches: shared.batches.clone(),
            commit: None,
            writer: None,
            failed: Arc::clone(&shared.failed),
            stop: Arc::clone(&shared.stop),
        }))
    }

    fn sink(
        &self,
        input: Batch,
        local: &mut LocalState,
        _global: &GlobalState,
    ) -> Result<SinkStatus> {
        let local = local_mut::<WriteLocal>(local, "FileWrite")?;
        if !input.is_unweighted() {
            return Err(internal(
                "a file write takes insert-only rows (weight 1)".to_owned(),
            ));
        }
        let (data, _) = input.into_parts();
        match local.batches.try_send(data) {
            Ok(()) if local.batches.capacity() == 0 => {
                let tx = local.batches.clone();
                Ok(SinkStatus::Blocked(Box::pin(async move {
                    drop(tx.reserve().await);
                })))
            }
            Ok(()) => Ok(SinkStatus::NeedMoreInput),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(local
                .failed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
                .unwrap_or_else(|| internal("the file writer ended early".to_owned()))),
            // Another driver of a shared writer filled the queue first: wait with the batch.
            // A closed channel is reported by the next batch, or by `finalize`.
            Err(mpsc::error::TrySendError::Full(data)) if self.one_writer => {
                let tx = local.batches.clone();
                Ok(SinkStatus::Blocked(Box::pin(async move {
                    drop(tx.send(data).await);
                })))
            }
            Err(mpsc::error::TrySendError::Full(_)) => Err(internal(
                "the file writer's queue was full after a wait".to_owned(),
            )),
        }
    }

    fn combine(&self, local: LocalState, global: &GlobalState) -> Result<()> {
        let mut local = local
            .downcast::<WriteLocal>()
            .map_err(|_| internal("wrong local state for FileWrite".to_owned()))?;
        let g = global_ref::<WriteGlobal>(global, "FileWrite")?;
        // Finish the last file once the queued batches are written.
        if let Some(commit) = local.commit.take() {
            let _ = commit.send(());
        }
        if let Some(w) = local.writer.take() {
            g.writers
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(w);
        }
        Ok(())
    }

    fn finalize<'a>(
        &'a self,
        global: &'a GlobalState,
        _ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let g = global_ref::<WriteGlobal>(global, "FileWrite")?;
            let mut writers =
                std::mem::take(&mut *g.writers.lock().unwrap_or_else(PoisonError::into_inner));
            let shared = g
                .shared
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            if let Some(mut shared) = shared {
                // Every driver has combined: the queued batches are the last ones.
                if let Some(commit) = shared.commit.take() {
                    let _ = commit.send(());
                }
                writers.extend(shared.writer.take());
            }
            let mut keeps = Vec::with_capacity(writers.len());
            let mut files = Vec::new();
            let mut first_error = None;
            for w in writers {
                keeps.push(w.keep);
                match w.done.await {
                    Ok(Ok(f)) => files.extend(f),
                    Ok(Err(e)) => {
                        first_error.get_or_insert(e);
                    }
                    Err(_) => {
                        first_error
                            .get_or_insert_with(|| internal("a file writer task died".to_owned()));
                    }
                }
            }
            let keep = first_error.is_none();
            for k in keeps {
                let _ = k.send(keep);
            }
            if let Some(e) = first_error {
                return Err(e);
            }
            self.files
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone_from(&files);
            *g.written.lock().unwrap_or_else(PoisonError::into_inner) = files;
            Ok(())
        })
    }
}

/// The source side: one batch listing the files written.
struct Emitted(bool);

impl Source for FileWriteSink {
    fn name(&self) -> &'static str {
        "FileWriteResult"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output)
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        let dep = ctx
            .dependency()
            .ok_or_else(|| internal("file write result without its sink".to_owned()))?;
        let g = global_ref::<WriteGlobal>(dep, "FileWrite")?;
        let files = std::mem::take(&mut *g.written.lock().unwrap_or_else(PoisonError::into_inner));
        Ok(Arc::new(self.written_batch(&files)?))
    }

    fn max_parallelism(&self, _global: &GlobalState) -> usize {
        1
    }

    fn local_state(&self, _ctx: &TaskContext, _global: &GlobalState) -> Result<LocalState> {
        Ok(Box::new(Emitted(false)))
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, Result<Option<Batch>>> {
        let out = (|| {
            let emitted = local_mut::<Emitted>(local, "FileWriteResult")?;
            if emitted.0 {
                return Ok(None);
            }
            emitted.0 = true;
            let batch = global_ref::<RecordBatch>(global, "FileWriteResult")?;
            Ok(Some(Batch::new(batch.clone())))
        })();
        Box::pin(std::future::ready(out))
    }
}

/// A plan node writing `input` through `sink` and returning the files.
pub struct FileWrite {
    /// The rows to write.
    pub input: Arc<dyn ExecNode>,
    /// The sink (and result source).
    pub sink: Arc<FileWriteSink>,
}

impl std::fmt::Debug for FileWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileWrite")
            .field("sink", &self.sink)
            .finish_non_exhaustive()
    }
}

impl ExecNode for FileWrite {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> Result<()> {
        let sink = b.child_pipeline(
            Arc::clone(&self.sink) as Arc<dyn Sink>,
            Arc::clone(&self.input),
        )?;
        b.set_breaker_source(Arc::clone(&self.sink) as Arc<dyn Source>, sink)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_shared_writer_dropped_before_finalize_stops() {
        for committed in [false, true] {
            let stop = Arc::new(AtomicBool::new(false));
            let (batches, _rows) = mpsc::channel(1);
            let (commit, _committed) = oneshot::channel();
            let shared = Shared {
                batches,
                commit: (!committed).then_some(commit),
                writer: None,
                failed: Arc::new(Mutex::new(None)),
                stop: Arc::clone(&stop),
            };
            drop(shared);
            assert_eq!(stop.load(Ordering::Acquire), !committed);
        }
    }
}
