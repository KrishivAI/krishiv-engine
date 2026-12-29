// SPDX-License-Identifier: Apache-2.0
//! The engine's sink over [`Partition`]: the only module of the write side that names engine types.
//!
//! Each driver is one Spark task: one connection and one transaction, opened at its first row (Spark's
//! `savePartition` opens none for an empty partition). A partition commits when its input ends, without
//! waiting for the others: a writer may hold a lock another one needs (a trigger that updates one row).
//! `combine` cannot wait, so it starts the `COMMIT` on a task of its own and `finalize` waits for them
//! all. A failure fails the query: the transactions committed before it stay, as a Spark job's finished
//! tasks do.
//!
//! Cancelling the query drops the future that waits for the server, which closes the connection. A server
//! does not notice that while it runs a statement, so a [`Cancel`] request goes out as well.

use std::fmt;
use std::future::Future;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_common::error::{
    FailedJdbcConnection, FailedJdbcUnclassified, InternalError, KrishivError,
    KrishivWriteCommitStateUnknown,
};
use krishiv_exec::{GlobalState, LocalState, QueryContext, Sink, SinkStatus, TaskContext};
use krishiv_kernels::datetime::ZoneRef;
use krishiv_memory::Reservation;
use krishiv_types::batch::Batch;
use tokio::runtime::Handle;
use tokio::sync::Mutex as AsyncMutex;
use tokio::task::JoinHandle;
use tokio_postgres::Client;

use super::options::Isolation;
use super::partition::Partition;
use super::transaction::{Insert, Settings, TransactionError};
use crate::clock::{Clock, SparkLine};
use crate::connect::{ConnectError, Target, cancel, connect};
use crate::limits::Memory;

type Result<T> = std::result::Result<T, KrishivError>;

/// Why a JDBC write's outcome is unknown.
const LOST_DURING_COMMIT: &str =
    "the connection to the database was lost while the write was being committed";

/// A connection to drive, whatever it runs over.
pub type Link =
    Pin<Box<dyn Future<Output = std::result::Result<(), tokio_postgres::Error>> + Send>>;

/// The driver's buffers come out of the query's memory.
impl Memory for Reservation {
    fn grow(&mut self, bytes: usize) -> bool {
        self.try_grow(bytes).is_ok()
    }
}

/// Asks the server to stop the statement a session is running.
pub type Cancel = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

/// A signed-in session.
pub struct Dialled {
    /// Sends the statements.
    pub client: Client,
    /// Drives the client.
    pub link: Link,
    /// Stops what the client is running.
    pub cancel: Cancel,
}

impl fmt::Debug for Dialled {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Dialled").finish_non_exhaustive()
    }
}

/// Opens the connection of one partition.
pub trait Dial: Send + Sync {
    /// A signed-in session whose buffers are reserved from `memory`.
    fn dial(
        &self,
        memory: Reservation,
    ) -> BoxFuture<'_, std::result::Result<Dialled, ConnectError>>;
}

/// Dials the server of a `url`.
pub struct Server {
    /// Where, and as whom.
    pub target: Arc<Target>,
    /// Whether the egress policy lets an address be dialled.
    pub allowed: Arc<dyn Fn(IpAddr) -> bool + Send + Sync>,
}

impl fmt::Debug for Server {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Not the target: it holds the password.
        f.debug_struct("Server").finish_non_exhaustive()
    }
}

impl Dial for Server {
    fn dial(
        &self,
        memory: Reservation,
    ) -> BoxFuture<'_, std::result::Result<Dialled, ConnectError>> {
        Box::pin(async move {
            let session = connect(&self.target, |address| (self.allowed)(address), memory).await?;
            let target = Arc::clone(&self.target);
            let (address, encrypted) = (session.address, session.encrypted);
            let token = session.client.cancel_token();
            Ok(Dialled {
                client: session.client,
                link: Box::pin(session.connection),
                cancel: Arc::new(move || {
                    let (target, token) = (Arc::clone(&target), token.clone());
                    Box::pin(async move {
                        if let Err(error) = cancel(&target, address, encrypted, token).await {
                            tracing::warn!(%error, "a JDBC cancel request was not sent");
                        }
                    })
                }),
            })
        })
    }
}

/// What every partition of a write shares.
pub struct Job {
    /// Opens the connections.
    pub dial: Arc<dyn Dial>,
    /// The statement.
    pub insert: Arc<Insert>,
    /// `isolationLevel`.
    pub isolation: Isolation,
    /// The session time zone.
    pub zone: ZoneRef,
    /// Its name, for the server's session.
    pub zone_name: String,
    /// The Spark release whose calendar rules apply.
    pub line: SparkLine,
    /// `queryTimeout`.
    pub timeout: Option<Duration>,
    /// How long a rollback, or a commit whose query was cancelled, may still wait for the server.
    pub patience: Duration,
    /// The server and database for messages: no user, password or parameters.
    pub place: String,
    /// Names the write in the message about a commit whose result is unknown.
    pub write_id: String,
}

impl fmt::Debug for Job {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Job")
            .field("place", &self.place)
            .field("write_id", &self.write_id)
            .finish_non_exhaustive()
    }
}

impl Job {
    fn settings(&self) -> Settings<'_> {
        Settings {
            isolation: self.isolation,
            zone: &self.zone_name,
            timeout: self.timeout,
        }
    }

    fn failed(&self, message: String) -> KrishivError {
        FailedJdbcUnclassified {
            url: self.place.clone(),
            message,
        }
        .into()
    }

    fn error(&self, error: &TransactionError) -> KrishivError {
        match error {
            TransactionError::CommitUnknown(_) => {
                KrishivError::from(KrishivWriteCommitStateUnknown {
                    write_id: self.write_id.clone(),
                    target: format!("the table {}", self.insert.table),
                    reason: LOST_DURING_COMMIT.to_owned(),
                })
                .with_cause(self.failed(error.to_string()))
            }
            TransactionError::Unfinished => internal("a JDBC transaction was used after it failed"),
            _ => self.failed(error.to_string()),
        }
    }

    async fn open(&self, memory: Reservation) -> Result<Open> {
        let dialled = self.dial.dial(memory).await.map_err(|error| {
            KrishivError::from(FailedJdbcConnection {
                url: self.place.clone(),
            })
            .with_cause(self.failed(error.to_string()))
        })?;
        let insert = Arc::clone(&self.insert);
        let partition = Partition::open(dialled.client, dialled.link, insert, self.settings())
            .await
            .map_err(|error| self.error(&error))?;
        Ok(Open {
            partition,
            cancel: dialled.cancel,
        })
    }

    /// Rolls back. The write has failed already, so a failure here adds nothing: the server rolls back
    /// by itself once the connection is gone.
    async fn abandon(&self, partition: Partition<Link>) {
        let _ = tokio::time::timeout(self.patience, partition.abandon()).await;
    }
}

/// Writes its input to a JDBC table.
#[derive(Debug)]
pub struct JdbcSink {
    job: Arc<Job>,
    committed: Arc<AtomicU64>,
}

impl JdbcSink {
    /// A sink for one run of `job`, whose table is ready.
    #[must_use]
    pub fn new(job: Job) -> Self {
        Self {
            job: Arc::new(job),
            committed: Arc::default(),
        }
    }

    /// The rows committed so far.
    #[must_use]
    pub fn committed(&self) -> u64 {
        self.committed.load(Ordering::Acquire)
    }
}

/// A transaction and how to stop its statement.
struct Open {
    partition: Partition<Link>,
    cancel: Cancel,
}

/// Held while a statement runs; dropped with it, it sends the cancel request.
struct Running {
    cancel: Option<Cancel>,
    patience: Duration,
    io: Handle,
}

impl Running {
    /// The statement was answered.
    fn done(mut self) {
        self.cancel = None;
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if let Some(cancel) = self.cancel.take() {
            let patience = self.patience;
            self.io.spawn(async move {
                let _ = tokio::time::timeout(patience, cancel()).await;
            });
        }
    }
}

/// One driver's transaction.
struct Writer {
    open: Option<Open>,
    /// Holds the batch being written.
    batch: Reservation,
    failed: Option<KrishivError>,
}

struct Local {
    writer: Arc<AsyncMutex<Writer>>,
}

struct Global {
    query: Arc<QueryContext>,
    io: Handle,
    /// The commits under way, in the order the inputs ended. Dropping a handle leaves its commit
    /// running: a `COMMIT` that was sent must still be waited for.
    commits: Mutex<Vec<JoinHandle<Result<()>>>>,
    /// A commit failed, so the drivers stop writing and `finalize` reports it. The query is not
    /// failed before that: it would stop waiting for the other commits.
    commit_failed: Arc<AtomicBool>,
}

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

fn global_of(global: &GlobalState) -> Result<&Global> {
    global
        .downcast_ref::<Global>()
        .ok_or_else(|| internal("wrong global state for the JDBC sink"))
}

/// Sends one batch, opening the transaction first when this is the driver's first.
async fn write(
    job: &Job,
    writer: &mut Writer,
    batch: &Batch,
    memory: Reservation,
    io: Handle,
) -> Result<()> {
    let rows = batch.data();
    let mut open = match writer.open.take() {
        Some(open) => open,
        None => job.open(memory).await?,
    };
    let clock = Clock::new(&job.zone, job.line);
    let running = Running {
        cancel: Some(Arc::clone(&open.cancel)),
        patience: job.patience,
        io,
    };
    let sent = open
        .partition
        .send(rows.columns(), rows.num_rows(), &clock)
        .await;
    running.done();
    match sent {
        Ok(()) => {
            writer.open = Some(open);
            Ok(())
        }
        Err(error) => {
            job.abandon(open.partition).await;
            Err(job.error(&error))
        }
    }
}

impl Sink for JdbcSink {
    fn name(&self) -> &'static str {
        "JdbcWrite"
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        Ok(Arc::new(Global {
            query: Arc::clone(ctx.query()),
            io: ctx.executor().io_handle().clone(),
            commits: Mutex::default(),
            commit_failed: Arc::default(),
        }))
    }

    fn local_state(&self, ctx: &TaskContext, _global: &GlobalState) -> Result<LocalState> {
        Ok(Box::new(Local {
            writer: Arc::new(AsyncMutex::new(Writer {
                open: None,
                batch: ctx.consumer().reservation(),
                failed: None,
            })),
        }))
    }

    fn sink(
        &self,
        input: Batch,
        local: &mut LocalState,
        global: &GlobalState,
    ) -> Result<SinkStatus> {
        let local = local
            .downcast_mut::<Local>()
            .ok_or_else(|| internal("wrong local state for the JDBC sink"))?;
        let mut writer = Arc::clone(&local.writer)
            .try_lock_owned()
            .map_err(|_| internal("a JDBC writer is busy between batches"))?;
        if let Some(error) = &writer.failed {
            return Err(error.clone());
        }
        let global = global_of(global)?;
        if global.commit_failed.load(Ordering::Acquire) {
            return Ok(SinkStatus::Finished);
        }
        if input.data().num_rows() == 0 {
            return Ok(SinkStatus::NeedMoreInput);
        }
        let bytes = input.data().get_array_memory_size();
        if writer.batch.try_grow(bytes).is_err() {
            return Ok(SinkStatus::NeedMemory { bytes });
        }
        // An empty share of the same consumer, for the connection to grow and hold.
        let memory = writer.batch.split(0);
        let job = Arc::clone(&self.job);
        let (query, io) = (Arc::clone(&global.query), global.io.clone());
        Ok(SinkStatus::Blocked(Box::pin(async move {
            let result = write(&job, &mut writer, &input, memory, io).await;
            drop(input);
            writer.batch.shrink(bytes);
            if let Err(error) = result {
                // Last: failing the query drops this future.
                writer.failed = Some(error.clone());
                query.fail(error);
            }
        })))
    }

    /// The transactions are independent, so the order they are handed over in does not matter.
    fn combine_unordered(&self) -> bool {
        true
    }

    fn combine(&self, local: LocalState, global: &GlobalState) -> Result<()> {
        let local = local
            .downcast::<Local>()
            .map_err(|_| internal("wrong local state for the JDBC sink"))?;
        let mut writer = local
            .writer
            .try_lock()
            .map_err(|_| internal("a JDBC writer is busy at the end of its input"))?;
        if let Some(error) = writer.failed.take() {
            return Err(error);
        }
        if let Some(open) = writer.open.take() {
            let global = global_of(global)?;
            if global.commit_failed.load(Ordering::Acquire) {
                // The write has failed: dropping the transaction rolls it back.
                return Ok(());
            }
            // Dropping the transaction rolls it back.
            global.query.check_cancelled()?;
            let commit = global.io.spawn(commit(
                Arc::clone(&self.job),
                open.partition,
                Arc::clone(&global.query),
                Arc::clone(&self.committed),
                Arc::clone(&global.commit_failed),
            ));
            global
                .commits
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(commit);
        }
        Ok(())
    }

    fn finalize<'a>(
        &'a self,
        global: &'a GlobalState,
        _ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let global = global_of(global)?;
            let commits = std::mem::take(
                &mut *global
                    .commits
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner),
            );
            // Every commit is waited for before the first failure is reported.
            let mut first = Ok(());
            for commit in commits {
                let result = commit
                    .await
                    .unwrap_or_else(|_| Err(internal("the task of a JDBC commit ended early")));
                first = first.and(result);
            }
            first
        })
    }
}

/// Commits one transaction. After a cancellation the answer is waited for only `patience` longer.
async fn commit(
    job: Arc<Job>,
    partition: Partition<Link>,
    query: Arc<QueryContext>,
    committed: Arc<AtomicU64>,
    failed: Arc<AtomicBool>,
) -> Result<()> {
    let late = async {
        query.cancelled().await;
        tokio::time::sleep(job.patience).await;
    };
    let result = tokio::select! {
        biased;
        result = partition.commit() => result.map_err(|error| job.error(&error)),
        () = late => Err(KrishivWriteCommitStateUnknown {
            write_id: job.write_id.clone(),
            target: format!("the table {}", job.insert.table),
            reason: LOST_DURING_COMMIT.to_owned(),
        }
        .into()),
    };
    match result {
        Ok(rows) => {
            committed.fetch_add(rows, Ordering::AcqRel);
            Ok(())
        }
        Err(error) => {
            if query.is_cancelled() {
                // Nobody reads this task's result any more.
                tracing::warn!(write_id = %job.write_id, %error, "a JDBC commit failed after its query was cancelled");
            }
            failed.store(true, Ordering::Release);
            Err(error)
        }
    }
}

#[cfg(test)]
#[path = "sink_tests.rs"]
mod tests;
