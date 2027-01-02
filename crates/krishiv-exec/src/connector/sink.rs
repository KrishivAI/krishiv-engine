// SPDX-License-Identifier: Apache-2.0
//! The write into a connector's table: [`ConnectorSink`].
//!
//! - **One task writer per driver.** `sink` stays sync and bounded: it hands each batch to the driver's writer
//!   task through a bounded channel and reports `Blocked` while the channel is full (the connector is behind, which
//!   is the SDK's back-pressure). The task asks the connector for a [`TaskWriter`] of the driver's partition.
//! - **`begin_write` runs once, lazily,** by the first task (or by `finalize` when no driver wrote a row), so a
//!   planned write that never runs begins nothing.
//! - **Memory.** A queued batch is charged to the driver's memory consumer until the connector has written
//!   it; a sink that cannot reserve returns `NeedMemory` and queues nothing.
//! - **`finalize` commits.** It waits for every task, then calls `Write::commit` once with one message per
//!   partition (`None` for a partition no driver ran). A task error aborts the job with the messages that exist.
//!   A commit whose outcome is unknown is neither aborted nor retried: the error reaches the caller.
//! - **The job is aborted at most once**, by whoever sees the failure first: a task whose connector call failed
//!   (its driver may end before `combine`, and then `finalize` never runs), a task whose driver ended without
//!   `combine` (cancelled, or another task failed), a task whose `finalize` was dropped before the commit, or
//!   `finalize`. A task aborts its own writer first; a finished task that the job's abort does not cover undoes
//!   its work with `abort_task`.
//! - **Once the commit request has left, nothing is undone** by a cancellation: the tasks are told the job is
//!   settled before `commit` is awaited, since the commit may happen even if its answer never arrives.
//! - **Secrets.** A task asks whether the query may still use the table's secrets before each connector call
//!   that uses them, and `finalize` before the commit. A task is detached, so its wait for a secret provider
//!   ends with the query's cancellation.
//! - Cleanup failures are logged with the connector's secret option values scrubbed, as errors are.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::RecordBatch;
use arrow_schema::DataType;
use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::error::{
    IncompatibleDataForTableCannotFindData, IncompatibleDataForTableCannotSafelyCast,
    InsertColumnArityMismatchNotEnoughDataColumns, InsertColumnArityMismatchTooManyDataColumns,
    KrishivError, NotNullAssertViolation,
};
use krishiv_connector_sdk::{
    CommitError, CommitMessage, ConnectorError, TaskWriter, Write, WriteContext, WriteHandle,
    WriteMode, WriteRequest as SdkWriteRequest,
};
use krishiv_memory::Reservation;
use krishiv_types::batch::Batch;
use tokio::sync::{OnceCell, mpsc, oneshot};

use super::scan::{ReadHost, Shared};
use crate::carrier::recarried_array;
use crate::context::{InFlight, QueryContext, TaskContext};
use crate::error::{Result, internal};
use crate::operator::{GlobalState, LocalState, Sink, SinkStatus};
use crate::operators::{global_ref, local_mut};
use crate::planner::{WriteMode as PlanMode, WriteRequest};

/// Batches queued per driver before its sink blocks.
const QUEUED_BATCHES: usize = 2;

type Outcome = std::result::Result<CommitMessage, KrishivError>;

/// What `begin_write` returned.
struct Began {
    write: Box<dyn Write>,
    handle: WriteHandle,
}

/// Writes its input into a connector's table (see the module docs).
pub(super) struct ConnectorSink {
    shared: Arc<Shared>,
    request: SdkWriteRequest,
    /// The table's schema: what the connector is told it writes, and what every batch is cast to.
    table_schema: SchemaRef,
}

impl std::fmt::Debug for ConnectorSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectorSink")
            .field("connector", &self.shared.name)
            .finish_non_exhaustive()
    }
}

static NEXT_WRITE: AtomicU64 = AtomicU64::new(0);

impl ConnectorSink {
    /// A sink for `request` on the table of `shared`.
    ///
    /// # Errors
    /// The planner's mode has no SDK counterpart (the table's capabilities refuse those first).
    pub(super) fn new(shared: Arc<Shared>, request: &WriteRequest) -> Result<Self> {
        let mode = match request.mode {
            PlanMode::Append => WriteMode::Append,
            PlanMode::Truncate => WriteMode::Overwrite,
            _ => {
                return Err(internal(format!(
                    "connector {} cannot write in mode {}",
                    shared.name,
                    request.mode.operation()
                )));
            }
        };
        let write_id = request.write_id.clone().unwrap_or_else(|| {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos());
            format!(
                "krishiv-{nanos:x}-{}",
                NEXT_WRITE.fetch_add(1, Ordering::Relaxed)
            )
        });
        // 0.0.x takes exact schemas only: the frame's columns are the table's, by name and in order, each
        // of the table's logical type (the engine's physical `Utf8View` or `Decimal64` are not a
        // difference). Anything else is Spark's `byName` store assignment, which this SDK does not do yet:
        // it is refused here, before `begin_write`, with Spark's classes, as the user's frame and not as
        // a connector failure.
        let table_schema = shared.table.schema();
        check_frame(&request.table_name, &request.input_schema, &table_schema)?;
        Ok(Self {
            shared,
            request: SdkWriteRequest::new(mode, SchemaRef::clone(&table_schema), write_id),
            table_schema,
        })
    }

    /// `batch` as the table's schema: each column mapped from the engine's physical type to the declared
    /// one (the frame was checked by `check_frame`, so no value changes), and no null in a column declared
    /// `NOT NULL`.
    fn conform(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let mut columns = Vec::with_capacity(batch.num_columns());
        for (column, field) in batch.columns().iter().zip(self.table_schema.fields()) {
            // Not `arrow_cast`: a cast to a type known only at run time links Arrow's whole cast table.
            let column = recarried_array(column, field.data_type()).map_err(|e| {
                self.shared.error(&ConnectorError::io(format!(
                    "column `{}` ({}) does not convert to the table's {}: {e}",
                    field.name(),
                    column.data_type(),
                    field.data_type()
                )))
            })?;
            if !field.is_nullable() && column.null_count() > 0 {
                return Err(NotNullAssertViolation {
                    walked_type_path: format!("\n{}\n", field.name()),
                }
                .into());
            }
            columns.push(column);
        }
        RecordBatch::try_new(SchemaRef::clone(&self.table_schema), columns)
            .map_err(|e| internal(format!("a conformed write batch: {e}")))
    }

    fn context(ctx: &TaskContext) -> WriteContext {
        WriteContext::new(Arc::new(ReadHost {
            query: Arc::clone(ctx.query()),
            executor: Arc::clone(ctx.executor()),
            consumer: Arc::clone(ctx.consumer().consumer()),
            rows: Arc::new(AtomicU64::new(0)),
        }))
    }
}

/// Whether two types are one logical type: the engine's physical forms (`Utf8View`, `LargeUtf8`,
/// `BinaryView`, `Decimal64`) are the same column as the declared one.
fn same_logical(a: &DataType, b: &DataType) -> bool {
    use DataType as T;
    match (a, b) {
        (T::Utf8 | T::LargeUtf8 | T::Utf8View, T::Utf8 | T::LargeUtf8 | T::Utf8View)
        | (
            T::Binary | T::LargeBinary | T::BinaryView,
            T::Binary | T::LargeBinary | T::BinaryView,
        ) => true,
        (
            T::Decimal32(p, s) | T::Decimal64(p, s) | T::Decimal128(p, s) | T::Decimal256(p, s),
            T::Decimal32(q, t) | T::Decimal64(q, t) | T::Decimal128(q, t) | T::Decimal256(q, t),
        ) => p == q && s == t,
        (T::List(x) | T::LargeList(x), T::List(y) | T::LargeList(y)) => {
            same_logical(x.data_type(), y.data_type())
        }
        (T::FixedSizeList(x, n), T::FixedSizeList(y, m)) => {
            n == m && same_logical(x.data_type(), y.data_type())
        }
        (T::Struct(x), T::Struct(y)) => {
            x.len() == y.len()
                && x.iter().zip(y.iter()).all(|(p, q)| {
                    p.name().eq_ignore_ascii_case(q.name())
                        && same_logical(p.data_type(), q.data_type())
                })
        }
        _ => a == b,
    }
}

/// The frame must be the table's columns, by name and in order, of the table's logical types
/// (0.0.x takes exact schemas; see `docs/connectors/sdk.md`). Spark's classes: the arity
/// (`INSERT_COLUMN_ARITY_MISMATCH`), a name the table lacks (`INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA`)
/// and a type the ANSI store assignment would not take or this SDK does not convert
/// (`INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST`).
fn check_frame(table_name: &str, frame: &SchemaRef, table: &SchemaRef) -> Result<()> {
    let list = |s: &SchemaRef| {
        s.fields()
            .iter()
            .map(|f| format!("`{}`", f.name().replace('`', "``")))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let (given, declared) = (frame.fields().len(), table.fields().len());
    if given > declared {
        return Err(InsertColumnArityMismatchTooManyDataColumns {
            table_name: table_name.to_owned(),
            table_columns: list(table),
            data_columns: list(frame),
        }
        .into());
    }
    if given < declared {
        return Err(InsertColumnArityMismatchNotEnoughDataColumns {
            table_name: table_name.to_owned(),
            table_columns: list(table),
            data_columns: list(frame),
        }
        .into());
    }
    for (got, want) in frame.fields().iter().zip(table.fields()) {
        let col_name = format!("`{}`", want.name().replace('`', "``"));
        if !got.name().eq_ignore_ascii_case(want.name()) {
            return Err(IncompatibleDataForTableCannotFindData {
                table_name: table_name.to_owned(),
                col_name,
            }
            .into());
        }
        if !same_logical(got.data_type(), want.data_type()) {
            return Err(IncompatibleDataForTableCannotSafelyCast {
                table_name: table_name.to_owned(),
                col_name,
                src_type: format!("\"{}\"", got.data_type()),
                target_type: format!("\"{}\"", want.data_type()),
            }
            .into());
        }
    }
    Ok(())
}

/// The job's state, shared by the writer tasks and `finalize`.
struct WriteGlobal {
    job: Arc<Job>,
    writers: Mutex<Vec<(u32, Writer)>>,
}

/// The begun job and whether it was aborted (by a task or by `finalize`).
#[derive(Default)]
struct Job {
    began: OnceCell<Began>,
    aborted: AtomicBool,
}

impl Job {
    /// Aborts the job with `msgs` unless it never began or was aborted already; `true` when this
    /// call made the abort.
    async fn abort_once(
        &self,
        shared: &Shared,
        write_id: &str,
        msgs: Vec<Option<CommitMessage>>,
    ) -> bool {
        let Some(began) = self.began.get() else {
            return false;
        };
        if self.aborted.swap(true, Ordering::AcqRel) {
            return false;
        }
        if let Err(e) = began.write.abort(write_id, msgs).await {
            warn(shared, &e, "could not abort a failed connector write");
        }
        true
    }
}

/// Logs a cleanup failure, its text scrubbed of the connector's secret option values.
fn warn(shared: &Shared, e: &ConnectorError, what: &str) {
    let e = shared.error(e);
    tracing::warn!(error = %e, "{what}");
}

/// One driver's writer task, as `finalize` sees it.
struct Writer {
    done: oneshot::Receiver<Outcome>,
    /// `true` once the job is settled (committed, or aborted as a whole); dropped or `false`: undo the task.
    settled: oneshot::Sender<bool>,
}

/// A queued batch and the memory charged for it, released once the connector has written it.
type Queued = (RecordBatch, Reservation);

struct WriteLocal {
    batches: mpsc::Sender<Queued>,
    /// Charged before a batch is queued; split off with the batch.
    memory: Reservation,
    commit: Option<oneshot::Sender<()>>,
    writer: Option<Writer>,
    failed: Arc<Mutex<Option<KrishivError>>>,
    partition: u32,
}

struct WriterTask {
    shared: Arc<Shared>,
    request: SdkWriteRequest,
    job: Arc<Job>,
    partition: u32,
    cx: WriteContext,
    batches: mpsc::Receiver<Queued>,
    commit: oneshot::Receiver<()>,
    query: Arc<QueryContext>,
    done: oneshot::Sender<Outcome>,
    settled: oneshot::Receiver<bool>,
    failed: Arc<Mutex<Option<KrishivError>>>,
    /// The query does not end before this task has.
    _in_flight: InFlight,
}

/// Begins the job unless it began already. `allowed` is awaited right before the connector is asked,
/// so also by a caller that first waited for another one's failed attempt.
async fn begin(
    shared: &Shared,
    request: &SdkWriteRequest,
    cx: &WriteContext,
    cell: &OnceCell<Began>,
    allowed: impl Future<Output = Result<()>>,
) -> Result<()> {
    cell.get_or_try_init(|| async {
        allowed.await?;
        let (write, handle) = shared
            .table
            .begin_write(request, cx.clone())
            .await
            .map_err(|e| shared.error(&e))?;
        Ok(Began { write, handle })
    })
    .await
    .map(drop)
}

impl WriterTask {
    /// Passes while the query may still use the table's secrets. A provider that does not answer
    /// holds the task, and with it the query, only until the query is cancelled.
    async fn check_secrets(&self) -> Result<()> {
        tokio::select! {
            biased;
            checked = self.shared.check_secrets() => checked,
            () = self.query.cancelled() => Err(self.query.cancellation()),
        }
    }

    /// Ends the task with `e`: undoes what `writer` wrote, then aborts the job. The driver may end
    /// before `combine`, and then `finalize` never runs.
    async fn fail(mut self, writer: Option<Box<dyn TaskWriter>>, e: KrishivError) {
        *self.failed.lock().unwrap_or_else(PoisonError::into_inner) = Some(e.clone());
        self.batches.close();
        if let Some(writer) = writer {
            self.abort_writer(writer).await;
        }
        self.job
            .abort_once(&self.shared, &self.request.write_id, Vec::new())
            .await;
        drop(self.done.send(Err(e)));
    }

    async fn abort_writer(&self, writer: Box<dyn TaskWriter>) {
        if let Err(e) = writer.abort().await {
            warn(&self.shared, &e, "could not abort a connector task writer");
        }
    }

    /// Begins the job, unless another task has, and opens this task's writer.
    async fn open(&self) -> Result<Box<dyn TaskWriter>> {
        // The pipelines before this one may have run for long since the table was opened.
        begin(
            &self.shared,
            &self.request,
            &self.cx,
            &self.job.began,
            self.check_secrets(),
        )
        .await?;
        let Some(began) = self.job.began.get() else {
            return Err(internal("the connector write never began".to_owned()));
        };
        self.check_secrets().await?;
        self.shared
            .table
            .task_writer(&began.handle, self.partition, 0, self.cx.clone())
            .await
            .map_err(|e| self.shared.error(&e))
    }

    async fn run(mut self) {
        let mut writer = match self.open().await {
            Ok(w) => w,
            Err(e) => return self.fail(None, e).await,
        };
        while let Some((b, charged)) = self.batches.recv().await {
            // The batch may have been long in coming: may the query still use the table's secrets?
            let written = match self.check_secrets().await {
                Ok(()) => writer.write(b).await.map_err(|e| self.shared.error(&e)),
                Err(e) => Err(e),
            };
            drop(charged);
            if let Err(e) = written {
                return self.fail(Some(writer), e).await;
            }
        }
        let id = &self.request.write_id;
        if (&mut self.commit).await.is_err() {
            // The driver ended without `combine` (cancelled or failed): `finalize` never runs.
            self.abort_writer(writer).await;
            self.job.abort_once(&self.shared, id, Vec::new()).await;
            return;
        }
        // The input may have ended long after its last batch, and `finish` still writes.
        if let Err(e) = self.check_secrets().await {
            return self.fail(Some(writer), e).await;
        }
        let message = match writer.finish().await {
            Ok(m) => m,
            Err(e) => {
                let e = self.shared.error(&e);
                return self.fail(None, e).await;
            }
        };
        let Some(began) = self.job.began.get() else {
            return;
        };
        let sent = self.done.send(Ok(message.clone())).is_ok();
        let settled = if sent { self.settled.await.ok() } else { None };
        match settled {
            // Committed, or aborted as a whole with this task's message.
            Some(true) => {}
            // Aborted, but by a task that did not have this message.
            Some(false) => undo(&self.shared, &*began.write, message).await,
            // `finalize` was dropped before the commit request left (cancelled): nothing commits.
            None => {
                undo(&self.shared, &*began.write, message).await;
                self.job.abort_once(&self.shared, id, Vec::new()).await;
            }
        }
    }
}

/// Undoes one finished task of a job that will not commit.
async fn undo(shared: &Shared, write: &dyn Write, message: CommitMessage) {
    if let Err(e) = write.abort_task(message).await {
        warn(
            shared,
            &e,
            "could not undo a connector task of a failed write",
        );
    }
}

impl Sink for ConnectorSink {
    fn name(&self) -> &'static str {
        "ConnectorWrite"
    }

    fn global_state(&self, _ctx: &TaskContext) -> Result<GlobalState> {
        Ok(Arc::new(WriteGlobal {
            job: Arc::new(Job::default()),
            writers: Mutex::new(Vec::new()),
        }))
    }

    fn local_state(&self, ctx: &TaskContext, global: &GlobalState) -> Result<LocalState> {
        let g = global_ref::<WriteGlobal>(global, "ConnectorWrite")?;
        let (batches_tx, batches_rx) = mpsc::channel(QUEUED_BATCHES);
        let (commit_tx, commit_rx) = oneshot::channel();
        let (done_tx, done_rx) = oneshot::channel();
        let (settled_tx, settled_rx) = oneshot::channel();
        let failed = Arc::new(Mutex::new(None));
        let task = WriterTask {
            shared: Arc::clone(&self.shared),
            request: self.request.clone(),
            job: Arc::clone(&g.job),
            partition: ctx.partition(),
            cx: Self::context(ctx),
            batches: batches_rx,
            commit: commit_rx,
            query: Arc::clone(ctx.query()),
            done: done_tx,
            settled: settled_rx,
            failed: Arc::clone(&failed),
            _in_flight: ctx.query().blocking_started(),
        };
        // Detached: it ends on its own once its channels close.
        drop(crate::console::spawn_named(
            ctx.executor(),
            ctx.query(),
            ctx.query().class(),
            &crate::console::io_task_name("connector-write"),
            Box::pin(task.run()),
        ));
        Ok(Box::new(WriteLocal {
            batches: batches_tx,
            memory: ctx.consumer().reservation(),
            commit: Some(commit_tx),
            writer: Some(Writer {
                done: done_rx,
                settled: settled_tx,
            }),
            failed,
            partition: ctx.partition(),
        }))
    }

    fn sink(
        &self,
        input: Batch,
        local: &mut LocalState,
        _global: &GlobalState,
    ) -> Result<SinkStatus> {
        let local = local_mut::<WriteLocal>(local, "ConnectorWrite")?;
        if !input.is_unweighted() {
            return Err(internal(
                "a connector write takes insert-only rows (weight 1)".to_owned(),
            ));
        }
        // Charged before it is converted and queued (a sink told `NeedMemory` queues nothing): a slow
        // connector holds up to `QUEUED_BATCHES` per driver.
        let bytes = input.data().get_array_memory_size();
        if local.memory.try_grow(bytes).is_err() {
            return Ok(SinkStatus::NeedMemory { bytes });
        }
        let data = match self.conform(input.data()) {
            Ok(d) => d,
            Err(e) => {
                local.memory.shrink(bytes);
                return Err(e);
            }
        };
        // The converted batch can be larger than the input (`Utf8View` to `Utf8`, `Decimal64` to
        // `Decimal128`): the charge is what is queued.
        let queued = data.get_array_memory_size().max(bytes);
        if queued > bytes && local.memory.try_grow(queued - bytes).is_err() {
            local.memory.shrink(bytes);
            return Ok(SinkStatus::NeedMemory { bytes: queued });
        }
        let charged = local.memory.split(queued);
        match local.batches.try_send((data, charged)) {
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
                .unwrap_or_else(|| internal("the connector writer ended early".to_owned()))),
            Err(mpsc::error::TrySendError::Full(_)) => Err(internal(
                "the connector writer's queue was full after a wait".to_owned(),
            )),
        }
    }

    fn combine(&self, local: LocalState, global: &GlobalState) -> Result<()> {
        let mut local = local
            .downcast::<WriteLocal>()
            .map_err(|_| internal("wrong local state for ConnectorWrite".to_owned()))?;
        let g = global_ref::<WriteGlobal>(global, "ConnectorWrite")?;
        // Finish the task once the queued batches are written.
        if let Some(commit) = local.commit.take() {
            let _ = commit.send(());
        }
        if let Some(w) = local.writer.take() {
            g.writers
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((local.partition, w));
        }
        Ok(())
    }

    fn finalize<'a>(
        &'a self,
        global: &'a GlobalState,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let g = global_ref::<WriteGlobal>(global, "ConnectorWrite")?;
            let writers =
                std::mem::take(&mut *g.writers.lock().unwrap_or_else(PoisonError::into_inner));
            let mut settled = Vec::with_capacity(writers.len());
            let mut messages: Vec<(u32, CommitMessage)> = Vec::new();
            let mut first_error = None;
            for (partition, w) in writers {
                settled.push(w.settled);
                match w.done.await {
                    Ok(Ok(m)) => messages.push((partition, m)),
                    Ok(Err(e)) => {
                        first_error.get_or_insert(e);
                    }
                    Err(_) => {
                        first_error.get_or_insert_with(|| {
                            internal("a connector writer task died".to_owned())
                        });
                    }
                }
            }
            // Nothing is committed with a secret the query may no longer use.
            if first_error.is_none() {
                first_error = self.shared.check_secrets().await.err();
            }
            // No driver wrote: the job still begins and commits (an empty overwrite truncates).
            if first_error.is_none()
                && let Err(e) = begin(
                    &self.shared,
                    &self.request,
                    &Self::context(ctx),
                    &g.job.began,
                    // Checked just above, and no writer is left to wait for.
                    std::future::ready(Ok(())),
                )
                .await
            {
                first_error = Some(e);
            }
            if g.job.began.get().is_none() {
                for s in settled {
                    let _ = s.send(true);
                }
                return Err(first_error
                    .unwrap_or_else(|| internal("the connector write never began".to_owned())));
            }
            let slots = messages
                .iter()
                .map(|(p, _)| *p as usize + 1)
                .max()
                .unwrap_or(0);
            let mut by_partition: Vec<Option<CommitMessage>> = vec![None; slots];
            for (p, m) in messages {
                by_partition[p as usize] = Some(m);
            }
            let id = &self.request.write_id;
            if let Some(e) = first_error {
                // Aborted here with every message: no task undoes its own part. Aborted already by a
                // task that had none of them: each finished task undoes its own.
                // On a task of its own: a cancel that drops this future must not drop the abort,
                // which `abort_once` marks done before it awaits.
                // The `settled` senders go with it: a cancel that drops this future must not make
                // the waiting tasks undo their parts (`None`) while the job abort still runs.
                // The error is returned only after the abort: a one-shot process exits on it, and
                // the staged data must be gone by then. A cancel drops only the receiver.
                let (aborted_tx, aborted_rx) = oneshot::channel::<()>();
                let (job, shared, abort_id) =
                    (Arc::clone(&g.job), Arc::clone(&self.shared), id.clone());
                // The query does not end while the abort runs, also when no task finished.
                let in_flight = ctx.query().blocking_started();
                drop(crate::console::spawn_named(
                    ctx.executor(),
                    ctx.query(),
                    ctx.query().class(),
                    &crate::console::io_task_name("connector-abort"),
                    Box::pin(async move {
                        let _in_flight = in_flight;
                        let covered = job.abort_once(&shared, &abort_id, by_partition).await;
                        for s in settled {
                            let _ = s.send(covered);
                        }
                        let _ = aborted_tx.send(());
                    }),
                ));
                // A dropped sender (the abort task died) leaves nothing to wait for.
                let _ = aborted_rx.await;
                return Err(e);
            }
            // Settled before the request leaves: if this future is dropped while `commit` is
            // awaited (a cancel), the commit may still happen, so no task may undo its part.
            for s in settled {
                let _ = s.send(true);
            }
            // The commit runs on a task of its own: a cancelled query drops this future, and the
            // request that has left must still be answered and, when it definitely failed, undone.
            let (done_tx, done_rx) = oneshot::channel::<Result<()>>();
            let (job, shared, id) = (Arc::clone(&g.job), Arc::clone(&self.shared), id.clone());
            // The query does not end while the commit runs, also after a cancel.
            let in_flight = ctx.query().blocking_started();
            drop(crate::console::spawn_named(
                ctx.executor(),
                ctx.query(),
                ctx.query().class(),
                &crate::console::io_task_name("connector-commit"),
                Box::pin(async move {
                    let _in_flight = in_flight;
                    let Some(began) = job.began.get() else {
                        return;
                    };
                    let outcome = match began.write.commit(&id, by_partition.clone()).await {
                        Ok(()) => Ok(()),
                        Err(CommitError::StateUnknown(e)) => {
                            Err(shared.commit_state_unknown(&id, &e))
                        }
                        Err(CommitError::Failed(e)) => {
                            job.abort_once(&shared, &id, by_partition).await;
                            Err(shared.error(&e))
                        }
                        Err(_) => Err(internal("an unknown connector commit error".to_owned())),
                    };
                    let _ = done_tx.send(outcome);
                }),
            ));
            done_rx
                .await
                .unwrap_or_else(|_| Err(internal("the connector commit task died".to_owned())))
        })
    }
}
