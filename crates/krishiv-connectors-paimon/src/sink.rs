// SPDX-License-Identifier: Apache-2.0
//! Writing the rows of a query into a Paimon table.
//!
//! Every driver hands its rows to the library's `TableWrite`, which makes the data files; one
//! commit at the end turns all of them into one snapshot. An append table has a writer per driver.
//! A primary-key table has one writer for all of them, because the sequence numbers of a bucket
//! must come from one place.
//!
//! The library closes files in tasks of its own, so its calls run on a tokio runtime, each in a
//! task that goes on when the query is cancelled: `abort` then finds a writer that is whole.
//!
//! Files are deleted only while no commit has seen them. After a commit that failed, nothing is
//! deleted: the library cannot always tell whether the snapshot was published.

use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use futures::future::BoxFuture;
use krishiv_arrow_bridge::record_batch_60_to_59;
use krishiv_common::error::{KrishivConcurrentCommit, KrishivError};
use krishiv_exec::{GlobalState, LocalState, QueryContext, Sink, SinkStatus, TaskContext};
use krishiv_memory::{Reservation, Seat, SeatState, SpillSignal};
use krishiv_types::batch::Batch;
use paimon::spec::{CommitKind, CoreOptions};
use paimon::table::{CommitMessage, Table, TableCommit, TableWrite, WriteBuilder};
use tokio::runtime::Handle;
use tokio::sync::Mutex as AsyncMutex;

use crate::error::{from_paimon, internal};
use crate::stored::StoredRows;
use crate::zoned::{check_added, check_history};

/// The snapshot property with the idempotency key of a write.
const IDEMPOTENCY_PROPERTY: &str = "krishiv.write.idempotencyKey";

/// A driver ends its files after this many bytes of rows, so that what the library buffers has a
/// bound. Its own buffers are per partition and bucket and know nothing of our memory limit.
const WRITER_BYTES: usize = 512 << 20;

/// The identifier of the only commit a write makes.
const COMMIT_IDENTIFIER: i64 = 1;

/// What the commit does with the rows already in the table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mode {
    /// Keeps them.
    Append,
    /// Replaces all of them.
    Truncate,
    /// Replaces those of the partitions that get new rows.
    Dynamic,
}

/// One write, shared by its drivers.
pub(crate) struct Job {
    pub(crate) handle: Handle,
    /// The table at its latest schema, not pinned to a snapshot.
    pub(crate) table: Table,
    /// The table's name in errors.
    pub(crate) name: String,
    /// The table's root in the error of a conflicting commit.
    pub(crate) root: String,
    pub(crate) mode: Mode,
    /// Readers skip the new rows until the compaction that follows the commit.
    pub(crate) hidden: bool,
    pub(crate) rows: StoredRows,
    pub(crate) idempotency_key: Option<String>,
}

/// The commit user of a write with this idempotency key: hexadecimal, because the library takes no
/// slashes, control characters or outer white space.
fn keyed_user(key: &str) -> String {
    let mut user = String::from("krishiv-");
    for byte in key.bytes() {
        // Writing to a string cannot fail.
        let _ = write!(user, "{byte:02x}");
    }
    user
}

impl Job {
    /// Whether all drivers must share one writer.
    fn shared(&self) -> bool {
        !self.table.schema().primary_keys().is_empty()
    }

    fn error(&self, error: &paimon::Error) -> KrishivError {
        from_paimon(error, &self.name)
    }

    fn builder(&self) -> Result<WriteBuilder<'_>, KrishivError> {
        let mut builder = self.table.new_write_builder();
        if let Some(key) = &self.idempotency_key {
            builder = builder
                .with_commit_user(keyed_user(key))
                .map_err(|e| self.error(&e))?;
        }
        if self.mode != Mode::Append {
            builder = builder.with_overwrite();
        }
        Ok(builder)
    }

    fn start(&self) -> Result<TableWrite, KrishivError> {
        self.builder()?.new_write().map_err(|e| self.error(&e))
    }

    fn committer(&self) -> Result<TableCommit, KrishivError> {
        let commit = self
            .builder()?
            .try_new_commit()
            .map_err(|e| self.error(&e))?;
        Ok(match &self.idempotency_key {
            Some(key) => commit.with_snapshot_properties(HashMap::from([(
                IDEMPOTENCY_PROPERTY.to_owned(),
                key.clone(),
            )])),
            None => commit,
        })
    }

    /// The newest snapshot of the table that comes from a write with this idempotency key.
    /// Snapshots that have expired cannot be asked.
    async fn repeated(&self) -> Result<Option<i64>, KrishivError> {
        let Some(key) = &self.idempotency_key else {
            return Ok(None);
        };
        let user = keyed_user(key);
        let snapshots = self.table.snapshot_manager();
        let ids = snapshots.list_all_ids().await.map_err(|e| self.error(&e))?;
        // The newest first: a repeated write follows soon after the one it repeats.
        for id in ids.into_iter().rev() {
            match snapshots.get_snapshot(id).await {
                Ok(snapshot) if snapshot.commit_user() == user => return Ok(Some(id)),
                Ok(_) => {}
                Err(e) => {
                    // Another job may have expired it since the listing.
                    let left = snapshots.list_all_ids().await.map_err(|e| self.error(&e))?;
                    if left.contains(&id) {
                        return Err(self.error(&e));
                    }
                }
            }
        }
        Ok(None)
    }

    /// Refuses a new append whose compaction may read older files and convert them in the
    /// library's zone. The library compacts after a commit unless the table is `write-only`; an
    /// overwrite leaves no older file.
    async fn check_compaction(&self) -> Result<(), KrishivError> {
        let options = CoreOptions::new(self.table.schema().options());
        if self.mode != Mode::Append || options.write_only().map_err(|e| self.error(&e))? {
            return Ok(());
        }
        check_history(&self.table, &self.name).await
    }

    /// Whether the library's compaction after the snapshot `first` is there: it commits it under a
    /// user name that extends the write's own.
    async fn compacted(&self, first: i64) -> Result<bool, KrishivError> {
        let Some(key) = &self.idempotency_key else {
            return Ok(false);
        };
        let user = format!("{}-auto-compact-", keyed_user(key));
        let snapshots = self.table.snapshot_manager();
        let ids = snapshots.list_all_ids().await.map_err(|e| self.error(&e))?;
        for id in ids.into_iter().filter(|id| *id > first) {
            let snapshot = snapshots.get_snapshot(id).await;
            let snapshot = snapshot.map_err(|e| self.error(&e))?;
            if snapshot.commit_user().starts_with(&user) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Refuses to finish the compaction after the snapshot `first` where that would convert: an
    /// overwrite's reads only what it added, an append's whatever its buckets hold.
    async fn check_recovery(&self, first: i64) -> Result<(), KrishivError> {
        let snapshots = self.table.snapshot_manager();
        let snapshot = snapshots.get_snapshot(first).await;
        let snapshot = snapshot.map_err(|e| self.error(&e))?;
        if *snapshot.commit_kind() == CommitKind::OVERWRITE {
            check_added(&self.table, &snapshot, &self.name).await
        } else {
            check_history(&self.table, &self.name).await
        }
    }

    /// Commits everything the drivers wrote as one snapshot.
    async fn commit(self: Arc<Self>, written: Vec<CommitMessage>) -> Result<(), KrishivError> {
        // Spark makes no snapshot for an insert without rows.
        if written.is_empty() && self.mode == Mode::Append {
            return Ok(());
        }
        let commit = self.committer()?;
        // Nothing has seen the files yet, so they may go when this fails or finds a repeat.
        let failed = match self.repeated().await {
            Ok(None) => match self.check_compaction().await {
                Ok(()) => return self.send(&commit, written).await,
                Err(error) => Err(error),
            },
            // The repeat may have to finish the compaction, whatever the mode.
            Ok(Some(first)) if self.hidden => match self.check_recovery(first).await {
                Ok(()) => return self.recover(&commit, written, first).await,
                Err(error) => match self.compacted(first).await {
                    Ok(true) => Ok(()),
                    Ok(false) => Err(error),
                    Err(error) => Err(error),
                },
            },
            Ok(Some(_)) => Ok(()),
            Err(error) => Err(error),
        };
        let aborted = commit.abort(&written).await;
        failed?;
        aborted.map_err(|e| self.error(&e))
    }

    /// Hands the files to the library, which compacts after the commit. With an idempotency key it
    /// commits nothing when it finds the key's snapshot, and finishes a compaction that is missing.
    async fn send(
        &self,
        commit: &TableCommit,
        written: Vec<CommitMessage>,
    ) -> Result<(), KrishivError> {
        // Boxed: the library's commits are large futures (`clippy::large_futures`).
        let result = match self.mode {
            Mode::Append if self.idempotency_key.is_some() => {
                Box::pin(commit.filter_and_commit_with_identifier(written, COMMIT_IDENTIFIER)).await
            }
            Mode::Append => {
                Box::pin(commit.commit_with_identifier(written, COMMIT_IDENTIFIER)).await
            }
            // No partition named: the whole table, partitioned or not.
            Mode::Truncate => {
                Box::pin(commit.overwrite_with_identifier(
                    written,
                    Some(HashMap::new()),
                    COMMIT_IDENTIFIER,
                ))
                .await
            }
            Mode::Dynamic => {
                Box::pin(commit.overwrite_with_identifier(written, None, COMMIT_IDENTIFIER)).await
            }
        };
        match result {
            Err(e) if is_compaction_failure(&e) => self.compaction_failed(&e),
            other => other.map_err(|e| self.commit_error(&e)),
        }
    }

    /// Repeats a write whose rows the snapshot `first` holds. Its compaction may have failed, and
    /// readers skip the rows until there is one.
    async fn recover(
        &self,
        commit: &TableCommit,
        written: Vec<CommitMessage>,
        first: i64,
    ) -> Result<(), KrishivError> {
        let sent = self.send(commit, written.clone()).await;
        // Had `first` expired in between, the library would have committed these files: they go only
        // when `first` is still the key's snapshot.
        if self.repeated().await? == Some(first) {
            let aborted = commit.abort(&written).await;
            sent?;
            return aborted.map_err(|e| self.error(&e));
        }
        sent
    }

    /// The rows are committed, the compaction after them failed. Where readers see the rows anyway,
    /// the write has succeeded: a caller that ran it again would add them twice.
    fn compaction_failed(&self, error: &paimon::Error) -> Result<(), KrishivError> {
        if !self.hidden {
            tracing::warn!(table = %self.name, %error, "Paimon compaction after a commit failed");
            return Ok(());
        }
        let remedy = if self.idempotency_key.is_some() {
            "repeat the write with the same idempotency key to compact them"
        } else {
            "do not write them again: the next write to their buckets compacts them too"
        };
        Err(internal(&format!(
            "the rows are committed to {}, but readers skip them until the table is compacted, and \
             that failed; {remedy}",
            self.name
        ))
        .with_cause(self.error(error)))
    }

    /// The library has no error of its own for a lost race.
    fn commit_error(&self, error: &paimon::Error) -> KrishivError {
        let conflict = matches!(error, paimon::Error::DataInvalid { message, .. }
            if message.contains("conflict"));
        let ours = self.error(error);
        if !conflict {
            return ours;
        }
        KrishivError::from(KrishivConcurrentCommit {
            root: self.root.clone(),
            version: "latest".to_owned(),
        })
        .with_cause(ours)
    }
}

/// Whether the library committed the rows and then failed to compact them. It has no error of its own
/// for this, only the text.
fn is_compaction_failure(error: &paimon::Error) -> bool {
    matches!(error, paimon::Error::UnexpectedError { message, .. }
        if message.starts_with("Data commit ")
            && (message.contains("succeeded, but automatic compaction failed")
                || message.contains("succeeded, but automatic maintenance recovery failed")))
}

/// The library's writer and the files it has finished.
#[derive(Default)]
struct Library {
    write: Option<TableWrite>,
    /// Finished files that no commit has seen.
    done: Vec<CommitMessage>,
    /// The files were deleted: nothing may be written or committed any more.
    closed: bool,
}

type SharedLibrary = Arc<AsyncMutex<Library>>;

impl Library {
    async fn write(
        &mut self,
        job: &Job,
        batch: &arrow_array_59::RecordBatch,
    ) -> Result<(), KrishivError> {
        if self.closed {
            return Err(internal("a Paimon write after its files were deleted"));
        }
        let write = match &mut self.write {
            Some(write) => write,
            none => none.insert(job.start()?),
        };
        write
            .write_arrow_batch(batch)
            .await
            .map_err(|e| job.error(&e))
    }

    async fn finish(&mut self, job: &Job) -> Result<(), KrishivError> {
        if self.closed {
            return Err(internal("a Paimon write after its files were deleted"));
        }
        if let Some(write) = &mut self.write {
            let files = write.prepare_commit().await.map_err(|e| job.error(&e))?;
            self.done.extend(files);
        }
        Ok(())
    }

    /// Deletes everything written. Files it cannot delete stay for Paimon's orphan clean-up: the
    /// query has its own error to report by now.
    async fn abort(&mut self, job: &Job) {
        self.closed = true;
        if let Some(mut write) = self.write.take() {
            let _ = write.close().await;
        }
        let done = std::mem::take(&mut self.done);
        if !done.is_empty()
            && let Ok(commit) = job.committer()
        {
            let _ = commit.abort(&done).await;
        }
    }
}

/// One driver's part of the write.
struct DriverWriter {
    job: Arc<Job>,
    library: SharedLibrary,
    memory: Reservation,
    /// Bytes handed over since the last finished files.
    sent: usize,
    /// Whether this driver ever handed over rows. One that did not leaves a shared writer alone.
    wrote: bool,
    failed: Option<KrishivError>,
}

/// The end of a task that ran a library call.
fn joined<T>(result: Result<T, tokio::task::JoinError>) -> Result<T, KrishivError> {
    result.map_err(|e| internal(&format!("a Paimon write task stopped: {e}")))
}

impl DriverWriter {
    async fn write(&mut self, batch: arrow_array::RecordBatch) -> Result<(), KrishivError> {
        let batch = record_batch_60_to_59(&self.job.rows.convert(&batch)?)?;
        let bytes = batch.get_array_memory_size();
        self.wrote = true;
        let (job, library) = (Arc::clone(&self.job), Arc::clone(&self.library));
        let task = self
            .job
            .handle
            .spawn(async move { library.lock().await.write(&job, &batch).await });
        joined(task.await)??;
        self.sent = self.sent.saturating_add(bytes);
        self.memory
            .shrink(self.memory.size().saturating_sub(self.sent));
        if self.sent >= WRITER_BYTES {
            self.finish().await?;
        }
        Ok(())
    }

    /// Ends the open files, which frees what the library buffers.
    async fn finish(&mut self) -> Result<(), KrishivError> {
        if self.sent > 0 {
            let (job, library) = (Arc::clone(&self.job), Arc::clone(&self.library));
            let task = self
                .job
                .handle
                .spawn(async move { library.lock().await.finish(&job).await });
            joined(task.await)??;
            self.sent = 0;
        }
        self.memory.shrink(self.memory.size());
        Ok(())
    }

    /// Deletes what was written through this driver's writer, which other drivers may share: the
    /// whole write fails when one of them does.
    async fn abort(&mut self) {
        if self.wrote {
            let (job, library) = (Arc::clone(&self.job), Arc::clone(&self.library));
            let task = self
                .job
                .handle
                .spawn(async move { library.lock().await.abort(&job).await });
            let _ = task.await;
        }
        self.sent = 0;
        self.memory.shrink(self.memory.size());
    }
}

/// The sink of a query that writes into a Paimon table.
pub(crate) struct PaimonWrite {
    job: Arc<Job>,
}

impl PaimonWrite {
    pub(crate) fn new(job: Job) -> Self {
        Self { job: Arc::new(job) }
    }
}

impl fmt::Debug for PaimonWrite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PaimonWrite")
            .field("table", &self.job.name)
            .field("mode", &self.job.mode)
            .finish_non_exhaustive()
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
    /// The one library writer of a primary-key table.
    shared: Option<SharedLibrary>,
}

impl WriteGlobal {
    fn writers(&self) -> std::sync::MutexGuard<'_, Vec<SharedWriter>> {
        self.writers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn of(global: &GlobalState) -> Result<&Self, KrishivError> {
        <dyn Any + Send + Sync>::downcast_ref::<Self>(&**global)
            .ok_or_else(|| internal("wrong global state for the Paimon write"))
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

impl Sink for PaimonWrite {
    fn name(&self) -> &'static str {
        "PaimonWrite"
    }

    fn global_state(&self, ctx: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        Ok(Arc::new(WriteGlobal {
            job: Arc::clone(&self.job),
            query: Arc::clone(ctx.query()),
            writers: Mutex::new(Vec::new()),
            failed: AtomicBool::new(false),
            shared: self.job.shared().then(SharedLibrary::default),
        }))
    }

    fn local_state(
        &self,
        ctx: &TaskContext,
        global: &GlobalState,
    ) -> krishiv_exec::Result<LocalState> {
        let library = WriteGlobal::of(global)?.shared.clone().unwrap_or_default();
        let memory = ctx.consumer();
        Ok(Box::new(WriteLocal {
            handle: self.job.handle.clone(),
            writer: Arc::new(AsyncMutex::new(DriverWriter {
                job: Arc::clone(&self.job),
                library,
                sent: 0,
                wrote: false,
                memory: memory.reservation(),
                failed: None,
            })),
            signal: Arc::clone(memory.signal()),
            seat: Arc::new(Mutex::new(memory.join_cohort("paimon write"))),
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
            .ok_or_else(|| internal("wrong local state for the Paimon write"))?;
        let batch = input.into_parts().0;
        if batch.num_rows() == 0 {
            return Ok(SinkStatus::NeedMoreInput);
        }
        let mut writer = Arc::clone(&local.writer)
            .try_lock_owned()
            .map_err(|_| internal("two batches at once in one Paimon write"))?;
        if let Some(e) = &writer.failed {
            return Err(e.clone());
        }
        // The batch, and its copy in the types of the table.
        let bytes = 2 * batch.get_array_memory_size();
        if writer.memory.try_grow(bytes).is_err() {
            return Ok(SinkStatus::NeedMemory { bytes });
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
            .map_err(|_| internal("wrong local state for the Paimon write"))?;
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
                .ok_or_else(|| internal("wrong local state for the Paimon write"))?;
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
                first = Some(internal("another part of the Paimon write failed"));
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
                    for writer in &writers {
                        let writer = writer.lock().await;
                        let mut library = writer.library.lock().await;
                        if library.closed {
                            return Err(internal("a Paimon commit after its files were deleted"));
                        }
                        // Drivers that share a writer find its files taken already.
                        written.append(&mut library.done);
                    }
                    job.commit(written).await
                })
                .await
                .map_err(|e| internal(&format!("the Paimon commit task stopped: {e}")))?
        })
    }
}
