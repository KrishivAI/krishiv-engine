// SPDX-License-Identifier: Apache-2.0
//! Writes rows to a Lance table.
//!
//! Every driver feeds its own uncommitted Lance write, which runs as a task on the engine's
//! runtime. The last driver joins the fragments of all of them into one transaction and commits it
//! once. Files are deleted only while it is certain that no version refers to them: before the
//! commit starts, or after Lance said that it lost.

use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array_59::RecordBatch as LanceBatch;
use arrow_schema::SchemaRef;
use futures::StreamExt;
use futures::future::BoxFuture;
use krishiv_arrow_bridge::{record_batch_60_to_59, schema_60_to_59};
use krishiv_common::error::{KrishivConcurrentCommit, KrishivError};
use krishiv_exec::{GlobalState, LocalState, QueryContext, Sink, SinkStatus, TaskContext};
use krishiv_memory::{Reservation, Seat, SeatState, SpillSignal};
use krishiv_types::batch::Batch;
use lance_core::Error;
use lance_file::writer::FileWriterOptions;
use lance_io::object_store::{ObjectStore, ObjectStoreParams};
use lance_io::stream::RecordBatchStreamAdapter;
use lance_select::RowAddrTreeMap;
use lance_table::format::Fragment;
use lance_table::io::commit::{CommitHandler, ConditionalPutCommitHandler};
use lance_table::transaction::{Operation, TransactionBuilder};
use lance_table_runtime::commit::CommitDestination;
use lance_table_runtime::write::{
    InsertBuilder, WriteMode as LanceMode, WriteParams, cleanup_data_fragments,
};
use lance_table_runtime::{CommitBuilder, Table, TableSession};
use tokio::runtime::Handle;
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use tokio::task::JoinHandle;

use crate::error::{from_lance, internal};
use crate::keyed::{self, OnlyVersion};
use crate::options::LanceWriteOptions;
use crate::row_level::{self, Changes, split};
use crate::stored::to_stored;

/// Encoded pages one Lance file writer holds before it writes them.
const PAGE_CACHE_BYTES: usize = 32 << 20;
/// What Lance's upload of one file holds at most: 10 parts of 5 MiB in flight and one being filled.
const UPLOAD_BYTES: usize = 55 << 20;
/// The most memory one driver's running write is charged, without the batches on their way to it.
const WRITER_BYTES: usize = PAGE_CACHE_BYTES + UPLOAD_BYTES;
/// The transaction property that holds a write's idempotency key.
pub(crate) const IDEMPOTENCY_PROPERTY: &str = "krishiv.write.idempotencyKey";
/// How often a row-level write with a key looks at newer versions before it gives up.
const KEYED_ATTEMPTS: u32 = 20;

/// What the write does to the table.
#[derive(Clone, Debug)]
pub(crate) enum Target {
    /// Makes version 1 of a table that does not exist.
    Create,
    /// Adds rows to the table as it was planned.
    Append(Arc<Table>),
    /// Replaces rows and schema in a new version; older versions stay readable.
    Overwrite(Arc<Table>),
    /// Deletes and replaces rows of the table as it was planned.
    RowLevel(Arc<Changes>),
}

/// The sink of one Lance write.
pub(crate) struct LanceWrite {
    /// Shared with the state, which outlives the sink when a query is dropped.
    job: Arc<Job>,
}

/// What every driver's write needs.
pub(crate) struct Job {
    pub(crate) handle: Handle,
    pub(crate) session: Arc<TableSession>,
    pub(crate) uri: String,
    /// The table as errors show it.
    pub(crate) name: String,
    pub(crate) target: Target,
    /// The columns of the rows as the table stores them.
    pub(crate) stored: SchemaRef,
    pub(crate) options: LanceWriteOptions,
    pub(crate) idempotency_key: Option<String>,
}

impl LanceWrite {
    pub(crate) fn new(job: Job) -> Self {
        Self { job: Arc::new(job) }
    }
}

impl fmt::Debug for LanceWrite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LanceWrite")
            .field("table", &self.job.name)
            .field("stored", &self.job.stored)
            .finish_non_exhaustive()
    }
}

impl Job {
    fn error(&self, error: &Error) -> KrishivError {
        // The version the write was planned on.
        let planned = match &self.target {
            Target::Create => 0,
            Target::Append(table) | Target::Overwrite(table) => table.version_id(),
            Target::RowLevel(changes) => changes.table.version_id(),
        };
        match lost(error, planned) {
            Some(version) => KrishivConcurrentCommit {
                root: self.name.clone(),
                version: version.to_string(),
            }
            .into(),
            None => from_lance(error, &self.name),
        }
    }

    fn destination(&self) -> CommitDestination<'_> {
        match &self.target {
            Target::Create => CommitDestination::Uri(&self.uri),
            Target::Append(table) | Target::Overwrite(table) => {
                CommitDestination::Table(Arc::clone(table))
            }
            Target::RowLevel(changes) => CommitDestination::Table(Arc::clone(&changes.table)),
        }
    }

    fn params(&self) -> WriteParams {
        let mut params = WriteParams {
            mode: match self.target {
                Target::Create => LanceMode::Create,
                Target::Append(_) | Target::RowLevel(_) => LanceMode::Append,
                Target::Overwrite(_) => LanceMode::Overwrite,
            },
            session: Some(Arc::clone(&self.session)),
            commit_handler: Some(Arc::new(ConditionalPutCommitHandler)),
            // Lance's `keep_original_array` stays unset: it is not for arrays that came through
            // the C data interface, as ours do.
            file_writer_options: Some(FileWriterOptions {
                data_cache_bytes: Some(PAGE_CACHE_BYTES as u64),
                ..FileWriterOptions::default()
            }),
            ..WriteParams::default()
        };
        self.options.apply(&mut params);
        params
    }

    /// Starts an uncommitted write as a task of its own.
    ///
    /// The task is never aborted. Dropping Lance's future would leave its finished files behind; an
    /// error in its input makes it delete them.
    fn start(self: &Arc<Self>) -> Result<Running, KrishivError> {
        let schema = Arc::new(schema_60_to_59(&self.stored)?);
        let (tx, rx) = mpsc::channel(1);
        let rows = futures::stream::unfold(Some(rx), |rx| async move {
            let mut rx: mpsc::Receiver<Message> = rx?;
            match rx.recv().await {
                Some(Message::Batch(batch)) => Some((Ok(batch), Some(rx))),
                Some(Message::End) => None,
                None => Some((Err(Error::internal("the query stopped the write")), None)),
            }
        })
        // Lance polls its input again after the end.
        .fuse();
        let job = Arc::clone(self);
        let task = self.handle.spawn(async move {
            let params = job.params();
            let source = Box::pin(RecordBatchStreamAdapter::new(schema, rows));
            let written = InsertBuilder::new(job.destination())
                .with_params(&params)
                .execute_uncommitted_stream(source as lance_io::stream::SendableRecordBatchStream)
                .await
                .map_err(|e| job.error(&e))?;
            Ok(Written {
                read_version: written.read_version,
                operation: written.operation,
                moved: Vec::new(),
            })
        });
        Ok(Running {
            tx: Some(tx),
            task,
            sent: 0,
            moved: Vec::new(),
        })
    }

    /// Deletes the files of `fragments`. Never call it once a commit may have landed.
    pub(crate) async fn delete(&self, fragments: &[Fragment]) {
        if fragments.is_empty() {
            return;
        }
        let store = ObjectStore::from_uri_and_params(
            self.session.store_registry(),
            &self.uri,
            &ObjectStoreParams::default(),
        )
        .await;
        // Without a store the files stay, unreferenced, for the table's cleanup.
        if let Ok((store, base)) = store {
            cleanup_data_fragments(&store, &base, None, fragments).await;
        }
    }
}

enum Message {
    Batch(LanceBatch),
    /// The rows are complete. A channel closed without it fails the write.
    End,
}

/// A Lance write that takes rows.
struct Running {
    /// `None` once the rows ended.
    tx: Option<mpsc::Sender<Message>>,
    task: JoinHandle<Result<Written, KrishivError>>,
    /// Bytes of the batches it was given.
    sent: usize,
    /// The addresses of the rows its rows replace, when those keep their row ids.
    moved: Vec<u64>,
}

struct Written {
    read_version: u64,
    operation: Operation,
    /// For rows that replace stored ones and keep their row ids: the addresses of those, in order.
    moved: Vec<u64>,
}

/// One driver's part of the write.
pub(crate) struct DriverWriter {
    job: Arc<Job>,
    running: Option<Running>,
    /// A second write, for the rows that keep the row ids of the rows they replace.
    moving: Option<Running>,
    /// Finished and not committed.
    done: Vec<Written>,
    /// The stored rows a row-level statement deletes or replaces.
    deleted: RowAddrTreeMap,
    memory: Reservation,
    /// What `deleted` and the `moved` lists take. It stays until the commit.
    kept: Reservation,
    failed: Option<KrishivError>,
}

impl DriverWriter {
    /// A writer that has written nothing. `memory` holds what is in flight, `kept` what stays
    /// until the commit.
    pub(crate) fn new(job: Arc<Job>, memory: Reservation, kept: Reservation) -> Self {
        Self {
            job,
            running: None,
            moving: None,
            done: Vec::new(),
            deleted: RowAddrTreeMap::new(),
            memory,
            kept,
            failed: None,
        }
    }

    /// Reserves the memory [`write`](Self::write) needs for `batch`, and its copy in the types of
    /// the table. When there is not enough, ends the running write first, which frees what it holds.
    pub(crate) async fn reserve(
        &mut self,
        batch: &arrow_array::RecordBatch,
    ) -> Result<(), KrishivError> {
        let bytes = 2 * batch.get_array_memory_size();
        if self.memory.try_grow(bytes).is_ok() {
            return Ok(());
        }
        self.finish().await?;
        Ok(self.memory.try_grow(bytes)?)
    }

    /// The fragments of a finished append and the version they were written on, `None` without
    /// rows. The caller owns their files from here on.
    pub(crate) fn take_fragments(&mut self) -> Option<(u64, Vec<Fragment>)> {
        let done = std::mem::take(&mut self.done);
        let version = done.iter().map(|w| w.read_version).min()?;
        let all: Vec<Fragment> = done
            .iter()
            .flat_map(|w| fragments(&w.operation))
            .cloned()
            .collect();
        (!all.is_empty()).then_some((version, all))
    }

    pub(crate) async fn write(
        &mut self,
        batch: arrow_array::RecordBatch,
    ) -> Result<(), KrishivError> {
        let mut bytes = 0;
        if let Target::RowLevel(changes) = &self.job.target {
            row_level::check_rewritten(&batch, &self.job.stored)?;
            let rows = split(&batch, changes.keeps_row_ids())?;
            drop(batch);
            for address in rows.deleted {
                self.deleted.insert(address);
            }
            if let Some(fresh) = rows.fresh {
                bytes += self.send(&fresh, None).await?;
            }
            if let Some((batch, from)) = rows.moved {
                bytes += self.send(&batch, Some(from)).await?;
            }
        } else {
            bytes += self.send(&batch, None).await?;
        }
        // The channel and the encoder can each still hold a batch.
        let held = [&self.running, &self.moving]
            .into_iter()
            .flatten()
            .map(|running| running.sent.min(WRITER_BYTES))
            .sum::<usize>()
            + 2 * bytes;
        self.memory.shrink(self.memory.size().saturating_sub(held));
        Ok(())
    }

    /// Gives `batch` to the running write, or to the second one with the addresses its rows come
    /// `from`. Returns the size of what was sent.
    async fn send(
        &mut self,
        batch: &arrow_array::RecordBatch,
        from: Option<Vec<u64>>,
    ) -> Result<usize, KrishivError> {
        let batch = record_batch_60_to_59(&to_stored(batch, &self.job.stored)?)?;
        let bytes = batch.get_array_memory_size();
        let slot = if from.is_some() {
            &mut self.moving
        } else {
            &mut self.running
        };
        let running = match slot {
            Some(running) => running,
            none => none.insert(self.job.start()?),
        };
        let sent = match &running.tx {
            Some(tx) => tx.send(Message::Batch(batch)).await.is_ok(),
            None => false,
        };
        if !sent {
            // The task ended before its rows did, so it has an error to tell.
            self.finish().await?;
            return Err(internal("a Lance write ended before its rows"));
        }
        running.sent = running.sent.saturating_add(bytes);
        running.moved.extend(from.into_iter().flatten());
        Ok(bytes)
    }

    /// Waits for the running writes, which must have been told how their rows ended.
    ///
    /// A write stays in `self` until it has ended, so a caller cancelled here loses no files: the
    /// `abort` that follows waits for it again.
    async fn ended(&mut self) -> Result<(), KrishivError> {
        let mut first = None;
        for slot in [&mut self.running, &mut self.moving] {
            let Some(running) = slot else {
                continue;
            };
            let written = (&mut running.task).await;
            let moved = std::mem::take(&mut running.moved);
            *slot = None;
            match written {
                Ok(Ok(written)) => self.done.push(Written { moved, ..written }),
                Ok(Err(e)) => {
                    first.get_or_insert(e);
                }
                Err(e) => {
                    first.get_or_insert(internal(&format!("a Lance write task stopped: {e}")));
                }
            }
        }
        self.memory.shrink(self.memory.size());
        first.map_or(Ok(()), Err)
    }

    /// Ends the running writes, if there are any, and keeps their fragments.
    pub(crate) async fn finish(&mut self) -> Result<(), KrishivError> {
        for running in [&mut self.running, &mut self.moving].into_iter().flatten() {
            if let Some(tx) = running.tx.take() {
                // Not delivered when the task has failed; its result says why.
                let _ = tx.send(Message::End).await;
            }
        }
        self.ended().await
    }

    /// Stops the running writes and deletes everything written.
    pub(crate) async fn abort(&mut self) {
        for running in [&mut self.running, &mut self.moving].into_iter().flatten() {
            running.tx = None;
        }
        // Lance deletes the files of a write that failed, as one does whose rows did not end.
        let _ = self.ended().await;
        while let Some(written) = self.done.last() {
            self.job.delete(fragments(&written.operation)).await;
            self.done.pop();
        }
    }
}

fn fragments(operation: &Operation) -> &[Fragment] {
    match operation {
        Operation::Append { fragments } | Operation::Overwrite { fragments, .. } => fragments,
        _ => &[],
    }
}

type SharedWriter = Arc<AsyncMutex<DriverWriter>>;

/// Deletes what `writer` wrote, in the background.
fn abandon(handle: &Handle, writer: SharedWriter) {
    handle.spawn(async move { writer.lock().await.abort().await });
}

struct WriteGlobal {
    job: Arc<Job>,
    query: Arc<QueryContext>,
    writers: Mutex<Vec<SharedWriter>>,
    failed: AtomicBool,
}

impl WriteGlobal {
    fn writers(&self) -> std::sync::MutexGuard<'_, Vec<SharedWriter>> {
        self.writers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn of(global: &GlobalState) -> Result<&Self, KrishivError> {
        <dyn Any + Send + Sync>::downcast_ref::<Self>(&**global)
            .ok_or_else(|| internal("wrong global state for the Lance write"))
    }
}

impl Drop for WriteGlobal {
    /// The writers of a query that never reached its commit.
    fn drop(&mut self) {
        for writer in std::mem::take(&mut *self.writers()) {
            abandon(&self.job.handle, writer);
        }
    }
}

struct WriteLocal {
    handle: Handle,
    writer: SharedWriter,
    signal: Arc<SpillSignal>,
    /// Says whether this driver could free memory if asked.
    seat: Arc<Mutex<Option<Seat>>>,
    /// Memory was asked for while a batch was on its way: end the write after it.
    flush_wanted: Arc<AtomicBool>,
    combined: bool,
}

impl Drop for WriteLocal {
    fn drop(&mut self) {
        if !self.combined {
            abandon(&self.handle, Arc::clone(&self.writer));
        }
    }
}

/// Marks a driver's seat as holding memory while a batch is written.
struct Holding(Arc<Mutex<Option<Seat>>>);

impl Holding {
    fn new(seat: &Arc<Mutex<Option<Seat>>>) -> Self {
        set_seat(seat, SeatState::Holding);
        Self(Arc::clone(seat))
    }
}

impl Drop for Holding {
    fn drop(&mut self) {
        set_seat(&self.0, SeatState::Idle);
    }
}

fn set_seat(seat: &Mutex<Option<Seat>>, state: SeatState) {
    if let Some(seat) = &mut *seat.lock().unwrap_or_else(PoisonError::into_inner) {
        seat.set(state);
    }
}

impl Sink for LanceWrite {
    fn name(&self) -> &'static str {
        "LanceWrite"
    }

    fn global_state(&self, ctx: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        Ok(Arc::new(WriteGlobal {
            job: Arc::clone(&self.job),
            query: Arc::clone(ctx.query()),
            writers: Mutex::new(Vec::new()),
            failed: AtomicBool::new(false),
        }))
    }

    fn local_state(
        &self,
        ctx: &TaskContext,
        _global: &GlobalState,
    ) -> krishiv_exec::Result<LocalState> {
        let memory = ctx.consumer();
        Ok(Box::new(WriteLocal {
            handle: self.job.handle.clone(),
            writer: Arc::new(AsyncMutex::new(DriverWriter::new(
                Arc::clone(&self.job),
                memory.reservation(),
                memory.reservation(),
            ))),
            signal: Arc::clone(memory.signal()),
            seat: Arc::new(Mutex::new(memory.join_cohort("lance write"))),
            flush_wanted: Arc::new(AtomicBool::new(false)),
            combined: false,
        }))
    }

    fn sink(
        &self,
        input: Batch,
        local: &mut LocalState,
        global: &GlobalState,
    ) -> krishiv_exec::Result<SinkStatus> {
        let local = local
            .downcast_mut::<WriteLocal>()
            .ok_or_else(|| internal("wrong local state for the Lance write"))?;
        let batch = input.into_parts().0;
        if batch.num_rows() == 0 {
            return Ok(SinkStatus::NeedMoreInput);
        }
        let mut writer = Arc::clone(&local.writer)
            .try_lock_owned()
            .map_err(|_| internal("two batches at once in one Lance write"))?;
        if let Some(e) = &writer.failed {
            return Err(e.clone());
        }
        // The batch, and its copy in the types of the table.
        let bytes = 2 * batch.get_array_memory_size();
        if writer.memory.try_grow(bytes).is_err() {
            return Ok(SinkStatus::NeedMemory { bytes });
        }
        if let Target::RowLevel(changes) = &self.job.target {
            // The address of every row, twice when its row id moves too.
            let lists = 1 + usize::from(changes.keeps_row_ids());
            let kept = lists * size_of::<u64>() * batch.num_rows();
            if writer.kept.try_grow(kept).is_err() {
                writer.memory.shrink(bytes);
                return Ok(SinkStatus::NeedMemory {
                    bytes: bytes + kept,
                });
            }
        }
        let global = Arc::clone(global);
        let signal = Arc::clone(&local.signal);
        let flush_wanted = Arc::clone(&local.flush_wanted);
        let holding = Holding::new(&local.seat);
        Ok(SinkStatus::Blocked(Box::pin(async move {
            let _holding = holding;
            let mut written = writer.write(batch).await;
            if written.is_ok() && flush_wanted.swap(false, Ordering::AcqRel) {
                written = writer.finish().await;
            }
            if let Err(e) = written {
                // First the files: failing the query drops this future.
                writer.abort().await;
                if let Ok(global) = WriteGlobal::of(&global) {
                    global.failed.store(true, Ordering::Release);
                    global.query.fail(e.clone());
                }
                writer.failed = Some(e);
            }
            signal.set_spillable_bytes(writer.memory.size());
        })))
    }

    fn combine(&self, local: LocalState, global: &GlobalState) -> krishiv_exec::Result<()> {
        let mut local = local
            .downcast::<WriteLocal>()
            .map_err(|_| internal("wrong local state for the Lance write"))?;
        let global = WriteGlobal::of(global)?;
        local.signal.set_spillable_bytes(0);
        if let Ok(writer) = local.writer.try_lock()
            && let Some(e) = &writer.failed
        {
            return Err(e.clone());
        }
        global.writers().push(Arc::clone(&local.writer));
        local.combined = true;
        Ok(())
    }

    fn spill<'a>(
        &'a self,
        local: &'a mut LocalState,
        _target: usize,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, krishiv_exec::Result<usize>> {
        Box::pin(async move {
            let local = local
                .downcast_mut::<WriteLocal>()
                .ok_or_else(|| internal("wrong local state for the Lance write"))?;
            let Ok(mut writer) = local.writer.try_lock() else {
                local.flush_wanted.store(true, Ordering::Release);
                return Ok(0);
            };
            let held = writer.memory.size();
            // The error stays in the writer too: `combine` and `finalize` refuse to go past it.
            if let Err(e) = writer.finish().await {
                writer.abort().await;
                writer.failed = Some(e.clone());
                ctx.query().fail(e.clone());
                return Err(e);
            }
            local.signal.set_spillable_bytes(0);
            Ok(held.saturating_sub(writer.memory.size()))
        })
    }

    fn finalize<'a>(
        &'a self,
        global: &'a GlobalState,
        _ctx: &'a TaskContext,
    ) -> BoxFuture<'a, krishiv_exec::Result<()>> {
        Box::pin(async move {
            let global = WriteGlobal::of(global)?;
            // A copy: until the commit starts, the writers stay with the state, whose `Drop`
            // deletes their files if this future is cancelled.
            let writers = global.writers().clone();
            let mut first = None;
            for writer in &writers {
                let mut writer = writer.lock().await;
                let ended = match writer.failed.clone() {
                    Some(e) => Err(e),
                    None => writer.finish().await,
                };
                if let Err(e) = ended {
                    first.get_or_insert(e);
                }
            }
            if first.is_none() && global.failed.load(Ordering::Acquire) {
                first = Some(internal("another part of the Lance write failed"));
            }
            if let Some(e) = first {
                return Err(e);
            }
            // A task of its own, so that a cancelled query cannot stop a commit half way. From here
            // the files belong to it, with no wait in between.
            global.writers().clear();
            let job = Arc::clone(&self.job);
            self.job
                .handle
                .spawn(async move {
                    let mut written = Vec::new();
                    let mut deleted = RowAddrTreeMap::new();
                    for writer in &writers {
                        let mut writer = writer.lock().await;
                        written.append(&mut writer.done);
                        deleted |= std::mem::take(&mut writer.deleted);
                    }
                    match &job.target {
                        Target::RowLevel(changes) => job.change(changes, written, deleted).await,
                        _ => job.commit(written).await,
                    }
                })
                .await
                .map_err(|e| internal(&format!("the Lance commit task stopped: {e}")))?
        })
    }
}

impl Job {
    /// Commits everything the drivers wrote as one version.
    async fn commit(self: &Arc<Self>, mut written: Vec<Written>) -> Result<(), KrishivError> {
        if written.is_empty() {
            if matches!(self.target, Target::Append(_)) {
                // Spark makes no version for an insert without rows.
                return Ok(());
            }
            // A new or replaced table has a version even without rows.
            let running = self.start()?;
            if let Some(tx) = &running.tx {
                let _ = tx.send(Message::End).await;
            }
            let empty = running
                .task
                .await
                .map_err(|e| internal(&format!("a Lance write task stopped: {e}")))?;
            written.push(empty?);
        }
        let mut all: Vec<Fragment> = Vec::new();
        let mut merged = None;
        for part in written {
            all.extend_from_slice(fragments(&part.operation));
            merged.get_or_insert(part);
        }
        let Some(Written {
            read_version,
            mut operation,
            ..
        }) = merged
        else {
            return Err(internal("a Lance commit without a transaction"));
        };
        match &mut operation {
            Operation::Append { fragments } | Operation::Overwrite { fragments, .. } => {
                fragments.clone_from(&all);
            }
            other => {
                return Err(internal(&format!(
                    "a Lance write made the operation {other}"
                )));
            }
        }
        self.publish(read_version, operation, &all, None).await
    }

    /// Commits a row-level statement: `deleted` rows go, `written` ones come. A statement that
    /// matched nothing makes a version too, as in lance-spark.
    async fn change(
        &self,
        changes: &Changes,
        written: Vec<Written>,
        deleted: RowAddrTreeMap,
    ) -> Result<(), KrishivError> {
        let mut all: Vec<Fragment> = Vec::new();
        let mut parts = Vec::new();
        for part in written {
            let fragments = fragments(&part.operation).to_vec();
            all.extend_from_slice(&fragments);
            parts.push(row_level::Written {
                fragments,
                moved: part.moved,
            });
        }
        let operation = match &self.idempotency_key {
            // Lance looks for the key of an append only: see `publish_once` for the other copies
            // that run at the same time.
            Some(key) => match changes.planned.has_idempotency_key(key).await {
                Ok(true) => {
                    self.delete(&all).await;
                    return Ok(());
                }
                Ok(false) => changes.operation(&deleted, parts).await,
                Err(e) => {
                    self.delete(&all).await;
                    return Err(e);
                }
            },
            None => changes.operation(&deleted, parts).await,
        };
        match operation {
            Ok(operation) => {
                let version = changes.table.version_id();
                self.publish(version, operation, &all, Some(deleted)).await
            }
            Err(e) => {
                // Nothing was committed yet.
                self.delete(&all).await;
                Err(self.error(&e))
            }
        }
    }

    /// Makes the version of `operation`, whose new files are those of `all`. `changed` are the
    /// stored rows it touches: another commit that touched none of them does not conflict.
    async fn publish(
        &self,
        read_version: u64,
        operation: Operation,
        all: &[Fragment],
        changed: Option<RowAddrTreeMap>,
    ) -> Result<(), KrishivError> {
        if let (Some(key), Target::RowLevel(changes)) = (&self.idempotency_key, &self.target) {
            return self
                .publish_once(changes, key, read_version, operation, all, changed)
                .await;
        }
        let handler = Arc::new(ConditionalPutCommitHandler);
        let result = self
            .execute(
                self.commit_builder(handler, changed),
                read_version,
                operation,
            )
            .await;
        self.settle(result, read_version, all).await
    }

    /// Commits a row-level statement with an idempotency key, unless a copy of it that ran at the
    /// same time has done so.
    async fn publish_once(
        &self,
        changes: &Changes,
        key: &str,
        read_version: u64,
        operation: Operation,
        all: &[Fragment],
        changed: Option<RowAddrTreeMap>,
    ) -> Result<(), KrishivError> {
        // `change` looked through the versions up to the planned one.
        let mut checked = changes.planned.version();
        for _ in 0..KEYED_ATTEMPTS {
            let newest = match keyed::landed_after(&changes.table, checked, key).await {
                Ok((newest, false)) => newest,
                Ok((_, true)) => {
                    self.delete(all).await;
                    return Ok(());
                }
                Err(e) => {
                    // Nothing was committed yet.
                    self.delete(all).await;
                    return Err(from_lance(&e, &self.name));
                }
            };
            let handler = Arc::new(OnlyVersion::new(newest + 1));
            // Two: a write that finds the version taken asks once more, and is refused.
            let commit = self
                .commit_builder(Arc::<OnlyVersion>::clone(&handler), changed.clone())
                .with_max_retries(2);
            let result = self.execute(commit, read_version, operation.clone()).await;
            if result.is_err() && handler.refused() {
                checked = newest;
                continue;
            }
            return self.settle(result, read_version, all).await;
        }
        self.delete(all).await;
        Err(KrishivConcurrentCommit {
            root: self.name.clone(),
            version: (checked + 1).to_string(),
        }
        .into())
    }

    fn commit_builder(
        &self,
        handler: Arc<dyn CommitHandler>,
        changed: Option<RowAddrTreeMap>,
    ) -> CommitBuilder<'_> {
        let mut commit = CommitBuilder::new(self.destination())
            .with_session(Arc::clone(&self.session))
            .with_commit_handler(handler);
        if let Some(changed) = changed {
            commit = commit.with_affected_rows(changed);
        }
        if let Some(stable) = self.options.stable_row_ids {
            commit = commit.use_stable_row_ids(stable);
        }
        commit
    }

    async fn execute(
        &self,
        mut commit: CommitBuilder<'_>,
        read_version: u64,
        operation: Operation,
    ) -> Result<(), Error> {
        let mut transaction = TransactionBuilder::new(read_version, operation);
        if let Some(key) = &self.idempotency_key {
            let property = (IDEMPOTENCY_PROPERTY.to_owned(), key.clone());
            // On the transaction: the commit's own properties are not those `execute` compares.
            transaction =
                transaction.transaction_properties(Some(Arc::new(HashMap::from([property]))));
            // Lance looks only at the versions after the one this write was planned on: that finds a
            // copy that ran at the same time. `LanceTable::has_idempotency_key` finds earlier ones.
            if matches!(self.target, Target::Append(_)) {
                commit = commit.with_append_idempotency_property(IDEMPOTENCY_PROPERTY);
            }
        }
        commit.execute(transaction.build()).await.map(drop)
    }

    /// The outcome of a commit, and the end of the files it did not take.
    async fn settle(
        &self,
        result: Result<(), Error>,
        read_version: u64,
        all: &[Fragment],
    ) -> Result<(), KrishivError> {
        let Err(e) = result else {
            return Ok(());
        };
        // The same write landed before: these files are a second copy of its rows.
        if e.append_already_committed_version().is_some() {
            self.delete(all).await;
            return Ok(());
        }
        if lost(&e, read_version).is_some() {
            self.delete(all).await;
        }
        Err(self.error(&e))
    }
}

/// The version that beat a commit planned on `read_version`, when `error` says for certain that the
/// commit made no version. Any other error may hide a commit that landed, so its files must stay
/// and the caller must not be told to write again. That includes `TooMuchWriteContention`, which
/// Lance also returns when its time runs out during an attempt.
pub(crate) fn lost(error: &Error, read_version: u64) -> Option<u64> {
    match error {
        Error::RetryableCommitConflict { version, .. } => Some(*version),
        // Lance does not say which: the first one that can have got in between.
        Error::DatasetAlreadyExists { .. } | Error::IncompatibleTransaction { .. } => {
            Some(read_version + 1)
        }
        _ => None,
    }
}
