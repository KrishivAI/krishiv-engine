// SPDX-License-Identifier: Apache-2.0
//! The engine's streaming sink over the staged rows and the mark row.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray as _;
use arrow_array::{ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::{Field as ArrowField, Schema};
use futures::future::BoxFuture;
use krishiv_common::error::{
    FailedJdbcConnection, FailedJdbcUnclassified, InternalError, KrishivError,
    KrishivSinkWriterConflict, KrishivStreamCommitMarkLost, KrishivStreamSinkChanged,
    KrishivStreamSinkKeyNotUnique, KrishivStreamSinkKeyUnproven, KrishivStreamSinkMarkTable,
};
use krishiv_exec::Result;
use krishiv_kernels::datetime::ZoneRef;
use krishiv_memory::Reservation;
use krishiv_stream::checkpoint_file::WriterId;
use krishiv_stream::context::StreamTaskContext;
use krishiv_stream::sink::{
    Delivery, LeftStaged, PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome,
    StreamSink, StreamSinkWriter, TxnPayload,
};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, QueryId, SinkId};
use object_store::ObjectStore;
use object_store::path::Path;
use tokio::sync::Mutex as AsyncMutex;

use super::checks::{self, CheckError, Wanted};
use super::destination::Destination;
use super::group::{Failure, Limits, MarkRow, Outcome, Transactions};
use super::mark::{Group, Lineage, OnLostMark, Owner, Refusal, StagedFor};
use super::options::{Delivery as Asked, SinkOptions};
use super::retry::{self, GiveUp, Open, OpenError, Retries, is_transient};
use super::stage::{self, Stage, StageError, StageWriter, Staged, StagedRows};
use crate::write::columns::{Field, Names};
use crate::write::session::ServerError;

/// How long a connection without a commit is kept.
const IDLE: Duration = Duration::from_secs(30);
/// How long a transaction of the sink may sit without a statement before the server ends it.
const IDLE_IN_TRANSACTION: Duration = Duration::from_mins(1);
/// How long a commit waits for the mark row or a row of the target.
const LOCK: Duration = Duration::from_secs(90);
/// The bytes a task gathers before it writes them to a file.
const FLUSH_BYTES: usize = 16 * 1024 * 1024;
/// The rows small staged batches are gathered to before they are sent.
const GATHER: usize = 8192;

/// What a query start knows about its sink.
pub struct Start {
    /// The sink's name in the query.
    pub id: SinkId,
    /// The query.
    pub query: QueryId,
    /// What the mark row belongs to: the query's id until pipelines give their own.
    pub scope: String,
    /// The user's options.
    pub options: SinkOptions,
    /// The columns of the query's result.
    pub fields: Vec<Field>,
    /// The sets of columns the plan proves unique in the result.
    pub unique: Vec<Vec<usize>>,
    /// Whether the query runs in update mode.
    pub update: bool,
    /// How the session compares names.
    pub names: Names,
    /// The session's time zone.
    pub zone: ZoneRef,
    /// The name of `zone`.
    pub zone_name: String,
    /// This run of the query, as the mark row stores it.
    pub writer: String,
    /// The pipeline's fencing token.
    pub token: Option<i64>,
    /// Whether this run follows the one that wrote the mark.
    pub lineage: Arc<dyn Lineage>,
    /// Where checkpoints are.
    pub store: Arc<dyn ObjectStore>,
    /// The query's checkpoint directory in `store`.
    pub root: Path,
    /// The server without user, password or options, for errors.
    pub place: String,
    /// Opens a session.
    pub open: Arc<dyn Open>,
}

impl fmt::Debug for Start {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Start")
            .field("id", &self.id)
            .field("query", &self.query)
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

/// Commits a streaming query to a PostgreSQL table, each group in one transaction.
pub struct PostgresSink {
    shared: Arc<Shared>,
}

impl fmt::Debug for PostgresSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PostgresSink")
            .field("id", &self.shared.id)
            .field("table", &self.shared.owner.target_name)
            .finish_non_exhaustive()
    }
}

struct Shared {
    id: SinkId,
    query: QueryId,
    owner: Owner,
    lineage: Arc<dyn Lineage>,
    options: SinkOptions,
    limits: Limits,
    destination: Destination,
    target: checks::Target,
    statements: Arc<super::statement::Statements>,
    /// The staged columns, the delete column last.
    columns: Vec<String>,
    zone: ZoneRef,
    stage: Arc<Stage>,
    open: Arc<dyn Open>,
    kept: Arc<AsyncMutex<Kept>>,
    /// The staged files of the groups this run committed, by epoch, until a later commit deletes them.
    applied: AsyncMutex<BTreeMap<u64, Vec<String>>>,
}

/// The session between two commits.
#[derive(Default)]
struct Kept {
    session: Option<Box<dyn Transactions>>,
    uses: u64,
}

fn internal(message: impl Into<String>) -> KrishivError {
    InternalError {
        message: message.into(),
    }
    .into()
}

fn failed(place: &str, message: String) -> KrishivError {
    FailedJdbcUnclassified {
        url: place.to_owned(),
        message,
    }
    .into()
}

fn not_connected(place: &str, message: String) -> KrishivError {
    KrishivError::from(FailedJdbcConnection {
        url: place.to_owned(),
    })
    .with_cause(failed(place, message))
}

fn check_error(place: &str, table: &str, error: &CheckError) -> KrishivError {
    let text = error.to_string();
    match error {
        CheckError::KeyNotUnique { table, sql } => KrishivStreamSinkKeyNotUnique {
            table: table.clone(),
            sql: sql.clone(),
        }
        .into(),
        CheckError::KeyUnproven { hint } => KrishivStreamSinkKeyUnproven {
            table: table.to_owned(),
            hint: hint.clone(),
        }
        .into(),
        CheckError::MarkTable { table, reason, sql } => KrishivStreamSinkMarkTable {
            table: table.clone(),
            reason: reason.clone(),
            sql: sql.clone(),
        }
        .into(),
        _ => failed(place, text),
    }
}

impl PostgresSink {
    /// Checks the table, the key and the mark table, before the query's first epoch.
    ///
    /// # Errors
    /// The server cannot be reached, or the table, the key, an option or the mark table does not fit.
    pub async fn start(start: Start) -> Result<Self> {
        let Start {
            id,
            query,
            scope,
            options,
            fields,
            unique,
            update,
            names,
            zone,
            zone_name,
            writer,
            token,
            lineage,
            store,
            root,
            place,
            open,
        } = start;
        if options.delivery != Asked::ExactlyOnce {
            return Err(failed(
                &place,
                "the option `delivery` of this sink can only be `exactly_once`".to_owned(),
            ));
        }
        if update && options.key.is_empty() {
            return Err(failed(
                &place,
                "update mode needs the option `upsertKey`; without a key only append mode is written"
                    .to_owned(),
            ));
        }
        let limits = Limits {
            lock: LOCK,
            statement: None,
            idle: IDLE_IN_TRANSACTION,
            zone: zone_name,
        };
        let server = |error: ServerError| failed(&place, error.to_string());
        let checked = |error: CheckError| check_error(&place, &options.table, &error);
        let mut session = open.open().await.map_err(|error| match error {
            OpenError::Server(error) => not_connected(&place, error.to_string()),
            OpenError::Refused(text) => not_connected(&place, text),
        })?;
        let wanted = Wanted {
            table: &options.table,
            fields: &fields,
            key: &options.key,
            delete_column: options.delete_column.as_deref(),
            names,
            batch_size: options.batch_size,
        };
        session.begin(&limits).await.map_err(server)?;
        let target = checks::target(session.as_mut(), &wanted)
            .await
            .map_err(checked)?;
        session.rollback().await.map_err(server)?;
        let key = target.key_fields();
        if !key.is_empty()
            && !checks::prove_key(&unique, &key, &fields, update, options.allow_unproven_key)
                .map_err(checked)?
        {
            tracing::warn!(
                sink = %id,
                "the query does not prove its key unique: when two tasks write one key in the same \
                 commit, which of the rows stays is not defined"
            );
        }
        let mark_table = checks::mark_table(
            session.as_mut(),
            &limits,
            &target.relation,
            options.mark_table.as_deref(),
        )
        .await
        .map_err(checked)?;

        let delete = target.delete.and_then(|position| fields.get(position));
        let columns = target
            .written
            .iter()
            .map(|column| column.name.clone())
            .chain(delete.map(|field| field.name.clone()))
            .collect();
        let owner = Owner {
            scope,
            sink_id: id.to_string(),
            query_id: query.to_string(),
            target_oid: target.relation.oid,
            target_name: target.relation.quoted(),
            writer,
            token,
        };
        let destination = Destination {
            target_oid: owner.target_oid,
            mark_oid: mark_table.oid,
            place,
            target_name: owner.target_name.clone(),
            mark_table: mark_table.quoted(),
        };
        let shared = Arc::new(Shared {
            stage: Arc::new(Stage::new(store, root, id.to_string())),
            statements: Arc::new(target.statements.clone()),
            kept: Arc::new(AsyncMutex::new(Kept::default())),
            applied: AsyncMutex::new(BTreeMap::new()),
            id,
            query,
            owner,
            lineage,
            options,
            limits,
            destination,
            target,
            columns,
            zone,
            open,
        });
        shared.keep(session).await;
        Ok(Self { shared })
    }
}

impl Shared {
    fn mark(&self) -> MarkRow<'_> {
        MarkRow {
            table: &self.destination.mark_table,
            oid: self.destination.mark_oid,
            owner: &self.owner,
            lineage: self.lineage.as_ref(),
        }
    }

    /// Keeps a session for the next commit, and closes it when none comes.
    async fn keep(&self, session: Box<dyn Transactions>) {
        let uses = {
            let mut kept = self.kept.lock().await;
            kept.session = Some(session);
            kept.uses += 1;
            kept.uses
        };
        let kept = Arc::downgrade(&self.kept);
        tokio::spawn(async move {
            tokio::time::sleep(IDLE).await;
            if let Some(kept) = kept.upgrade() {
                let mut kept = kept.lock().await;
                if kept.uses == uses {
                    kept.session = None;
                }
            }
        });
    }

    async fn take(&self) -> Option<Box<dyn Transactions>> {
        let mut kept = self.kept.lock().await;
        kept.uses += 1;
        kept.session.take()
    }

    fn own(&self, query: QueryId, sink: &SinkId) -> Result<()> {
        if query == self.query && *sink == self.id {
            Ok(())
        } else {
            Err(internal(format!(
                "sink {} of query {} was asked about sink {sink} of query {query}",
                self.id, self.query
            )))
        }
    }

    fn staged(&self, error: &StageError) -> KrishivError {
        internal(format!("staged rows of sink {}: {error}", self.id))
    }

    fn decode(&self, txn: &PreparedTxn) -> Result<Staged> {
        Ok(self.decode_whole(txn)?.1)
    }

    /// Where the rows of `txn` were to go, unless an older format does not say, and the rows.
    fn decode_whole(&self, txn: &PreparedTxn) -> Result<(Option<Destination>, Staged)> {
        let TxnPayload::Inline(bytes) = &txn.payload else {
            return Err(internal(format!(
                "sink {} got a prepared transaction it did not write",
                self.id
            )));
        };
        let read = || {
            let (destination, rows) = match txn.format_version {
                stage::OLDEST => (None, &bytes[..]),
                stage::FORMAT => {
                    let (destination, rows) = Destination::split(bytes)?;
                    (Some(destination), rows)
                }
                other => return Err(StageError::Version(other)),
            };
            Ok((destination, Staged::decode(txn.format_version, rows)?))
        };
        read().map_err(|error| self.staged(&error))
    }

    /// Refuses rows that wait for a commit elsewhere: only the mark they were staged for says whether
    /// they are stored already. `through` is the newest group known to be committed. Otherwise says
    /// which mark the rows were staged for.
    ///
    /// The options for a lost mark answer that question too: `skip` leaves the rows out and `commit`
    /// writes them (`mark::decide`). Rows of a format that names no destination are judged by the mark
    /// row, under its lock.
    fn check_destination(
        &self,
        epoch: EpochId,
        staged: Option<&Destination>,
        through: Option<EpochId>,
    ) -> Result<StagedFor> {
        // A group known to be committed needs no mark to say so.
        if Some(epoch) <= through {
            return Ok(StagedFor::Here);
        }
        let Some(staged) = staged else {
            return Ok(StagedFor::Unsaid);
        };
        if staged.same_mark(&self.destination) {
            return Ok(StagedFor::Here);
        }
        if self.options.on_lost_mark == OnLostMark::Fail {
            return Err(self.changed(epoch.0.to_string(), staged.to_string()));
        }
        Ok(StagedFor::Elsewhere)
    }

    fn changed(&self, epoch: String, staged: String) -> KrishivError {
        KrishivStreamSinkChanged {
            epoch,
            staged,
            now: self.destination.to_string(),
        }
        .into()
    }

    fn unproven(&self, epoch: String) -> KrishivError {
        let staged = "a table that they do not name, because an older version of Krishiv staged them \
                      (the mark table has no row of this query for the table it writes to now)";
        self.changed(epoch, staged.to_owned())
    }

    fn failure(&self, group: Option<Group>, error: &Failure) -> KrishivError {
        let epoch = |epoch: i64| epoch.to_string();
        match error {
            Failure::Refused(Refusal::Lost { stored, expected }) => KrishivStreamCommitMarkLost {
                table: self.owner.target_name.clone(),
                query: self.owner.query_id.clone(),
                sink: self.owner.sink_id.clone(),
                group: group.map_or_else(String::new, |group| epoch(group.epoch)),
                stored: stored.map_or_else(|| "none".to_owned(), epoch),
                expected: epoch(*expected),
            }
            .into(),
            Failure::Refused(Refusal::Unproven) => {
                self.unproven(group.map_or_else(String::new, |group| epoch(group.epoch)))
            }
            Failure::Refused(Refusal::Writer { stored }) => KrishivSinkWriterConflict {
                table: self.owner.target_name.clone(),
                sink: self.owner.sink_id.clone(),
                stored: stored.clone(),
                writer: self.owner.writer.clone(),
            }
            .into(),
            Failure::Server { error, .. } if error.state().is_none() => {
                not_connected(&self.destination.place, error.to_string())
            }
            Failure::Staged(text) => internal(format!(
                "staged rows of sink {}: {text}",
                self.owner.sink_id
            )),
            other => failed(&self.destination.place, other.to_string()),
        }
    }

    fn give_up(&self, group: Group, error: &GiveUp) -> KrishivError {
        match error {
            GiveUp::Failed(failure) => self.failure(Some(group), failure),
            GiveUp::Refused(text) => not_connected(&self.destination.place, text.clone()),
            // The next start reads the mark, so the rows are not stored twice.
            GiveUp::Unknown(failure) => failed(&self.destination.place, error.to_string())
                .with_cause(self.failure(Some(group), failure)),
            GiveUp::RefusedUnknown(_) => failed(&self.destination.place, error.to_string()),
        }
    }

    /// Deletes the staged files of the groups this run committed before `epoch`.
    ///
    /// Not those of `epoch`: the coordinator asks for a group again until its commit is recorded. A
    /// file that cannot be deleted fails no commit; the next one tries again, and so does a recovery.
    async fn clean(&self, epoch: u64) {
        let mut applied = self.applied.lock().await;
        while let Some(group) = applied.first_entry().filter(|group| *group.key() < epoch) {
            if let Err(error) = self.stage.remove(group.get()).await {
                tracing::warn!(
                    sink = %self.id,
                    epoch = *group.key(),
                    %error,
                    "the staged files of an applied commit group were not deleted"
                );
                return;
            }
            group.remove();
        }
    }

    async fn commit(
        &self,
        key: StreamCommit,
        txns: Vec<PreparedTxn>,
    ) -> Result<StreamCommitOutcome> {
        self.own(key.query_id, &key.sink_id)?;
        self.clean(key.c.0).await;
        let mut rows = Vec::with_capacity(txns.len());
        let mut staged_for = StagedFor::Here;
        for txn in &txns {
            let (destination, staged) = self.decode_whole(txn)?;
            if staged.has_rows() {
                // Here too: a start commits the groups of a finished checkpoint before it recovers.
                let found =
                    self.check_destination(txn.epoch, destination.as_ref(), key.committed_through)?;
                // One transaction is one answer, so the rows that prove the least decide.
                staged_for = match (staged_for, found) {
                    (StagedFor::Elsewhere, _) | (_, StagedFor::Elsewhere) => StagedFor::Elsewhere,
                    (StagedFor::Unsaid, _) | (_, StagedFor::Unsaid) => StagedFor::Unsaid,
                    _ => StagedFor::Here,
                };
                rows.push((txn.epoch.0, staged));
            }
        }
        if rows.is_empty() {
            return Ok(StreamCommitOutcome::SkippedEmpty);
        }
        let group = Group {
            epoch: number(key.c)?,
            committed_through: key.committed_through.map(number).transpose()?,
            recovered: key.recovered,
            recovered_has_rows: key.recovered_set_has_files,
            staged_for,
        };
        let files: Vec<String> = rows
            .iter()
            .flat_map(|(_, staged)| staged.files())
            .map(str::to_owned)
            .collect();
        let rows = StagedRows::new(
            Arc::clone(&self.stage),
            Arc::clone(&self.statements),
            self.columns.clone(),
            self.target.delete.is_some(),
            self.zone.clone(),
            GATHER,
            rows,
        );
        let retries = Retries {
            most: self.options.max_retries,
            backoff: self.options.retry_backoff,
        };
        // Taken out: a commit that is dropped half way closes its connection.
        let session = self.take().await;
        let done = retry::commit(
            self.open.as_ref(),
            session,
            &self.mark(),
            &self.limits,
            group,
            self.options.on_lost_mark,
            &rows,
            retries,
        )
        .await
        .map_err(|error| self.give_up(group, &error))?;
        self.keep(done.session).await;
        if !files.is_empty() {
            self.applied.lock().await.insert(key.c.0, files);
        }
        Ok(match done.outcome {
            Outcome::Committed => {
                let counts = rows.counts();
                tracing::debug!(
                    sink = %self.id,
                    epoch = group.epoch,
                    written = counts.written,
                    deleted = counts.deleted,
                    statements = counts.statements,
                    retries = done.retries,
                    "a commit group was applied"
                );
                StreamCommitOutcome::Committed
            }
            Outcome::Already => StreamCommitOutcome::NoOp,
        })
    }

    /// Makes the mark row this run's, so an older run can commit no more.
    ///
    /// `unsaid`: the first epoch whose waiting rows do not say where they were to go and that only a
    /// row which is there already can answer for.
    async fn claim(&self, unsaid: Option<EpochId>) -> Result<()> {
        let mut wait = self.options.retry_backoff;
        let mut left = self.options.max_retries;
        loop {
            let session = match self.take().await {
                Some(session) => Ok(session),
                None => self.open.open().await,
            };
            let error = match session {
                Err(OpenError::Refused(text)) => {
                    return Err(not_connected(&self.destination.place, text));
                }
                Err(OpenError::Server(error)) => Failure::Server {
                    error,
                    mark_read: false,
                },
                Ok(session) => match self
                    .mark()
                    .claim(session, &self.limits, unsaid.is_some())
                    .await
                {
                    Ok((session, _)) => {
                        self.keep(session).await;
                        return Ok(());
                    }
                    Err(error) => error,
                },
            };
            // A claim whose COMMIT got no answer is made again: it stores the same row.
            let again = match &error {
                Failure::Unknown(_) => true,
                Failure::Server { error, .. } => is_transient(error),
                _ => false,
            };
            if let (Failure::Refused(Refusal::Unproven), Some(epoch)) = (&error, unsaid) {
                return Err(self.unproven(epoch.0.to_string()));
            }
            if !again || left == 0 {
                return Err(self.failure(None, &error));
            }
            left -= 1;
            tokio::time::sleep(wait).await;
            wait = wait.saturating_mul(2).min(IDLE);
        }
    }
}

fn number(epoch: EpochId) -> Result<i64> {
    i64::try_from(epoch.0).map_err(|_| internal(format!("epoch {} is too large", epoch.0)))
}

impl StreamSink for PostgresSink {
    fn delivery(&self) -> Delivery {
        Delivery::ExactlyOnce
    }

    /// The start claims the mark row, and a commit of any other writer is refused there.
    fn enforces_writer_token(&self) -> bool {
        true
    }

    fn writer(&self, ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>> {
        let shared = &self.shared;
        // The generation's id, for the sweep; then one of this attempt's own.
        let name = format!("{}-{}", ctx.writer.hex(), WriterId::random().hex());
        Ok(Box::new(Writer {
            stage: StageWriter::new(
                Arc::clone(&shared.stage),
                ctx.task.fragment,
                ctx.task.partition,
                ctx.generation,
                name,
            ),
            memory: ctx.exec.consumer().reservation(),
            generation: ctx.generation,
            shared: Arc::clone(shared),
        }))
    }

    fn commit(
        &self,
        key: StreamCommit,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome>> {
        Box::pin(self.shared.commit(key, txns))
    }

    fn recover<'a>(
        &'a self,
        query_id: QueryId,
        sink_id: &'a SinkId,
        cleanup: StagedCleanup<'a>,
    ) -> BoxFuture<'a, Result<LeftStaged>> {
        Box::pin(async move {
            let shared = &self.shared;
            shared.own(query_id, sink_id)?;
            let mut keep = Vec::with_capacity(cleanup.keep.len());
            let mut unsaid = None;
            for txn in cleanup.keep {
                let (destination, staged) = shared.decode_whole(txn)?;
                if staged.has_rows() {
                    let staged_for = shared.check_destination(
                        txn.epoch,
                        destination.as_ref(),
                        cleanup.committed_through,
                    )?;
                    if staged_for == StagedFor::Unsaid
                        && cleanup.committed_through.is_none()
                        && shared.options.on_lost_mark != OnLostMark::Commit
                    {
                        unsaid.get_or_insert(txn.epoch);
                    }
                }
                keep.push(staged);
            }
            // First, so an older run cannot commit rows whose files go away below.
            shared.claim(unsaid).await?;
            shared
                .stage
                .sweep(
                    cleanup.generation,
                    cleanup
                        .floor
                        .map(|(generation, epoch)| (generation, epoch.0)),
                    &keep,
                    cleanup.writers,
                )
                .await
                .map_err(|error| shared.staged(&error))
        })
    }

    fn abort<'a>(
        &'a self,
        query_id: QueryId,
        sink_id: &'a SinkId,
        txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let shared = &self.shared;
            shared.own(query_id, sink_id)?;
            let txns = txns
                .iter()
                .map(|txn| shared.decode(txn))
                .collect::<Result<Vec<_>>>()?;
            shared
                .stage
                .discard(&txns)
                .await
                .map_err(|error| shared.staged(&error))
        })
    }
}

/// Stages the rows of one task.
struct Writer {
    shared: Arc<Shared>,
    stage: StageWriter,
    memory: Reservation,
    generation: u32,
}

impl Writer {
    /// The written columns of `batch` in the table's order, the delete column last.
    fn project(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let shared = &self.shared;
        let column = |position: usize| {
            batch
                .columns()
                .get(position)
                .ok_or_else(|| internal(format!("the sink's input has no column {position}")))
        };
        let delete = shared.target.delete.map(column).transpose()?;
        let deletes: Option<&BooleanArray> = delete
            .map(|array| {
                array
                    .as_boolean_opt()
                    .ok_or_else(|| internal("the delete column of a sink is no boolean"))
            })
            .transpose()?;
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(shared.columns.len());
        for written in &shared.target.written {
            let array = column(written.field)?;
            // A deleted row needs only its key.
            let skip = if written.in_key { None } else { deletes };
            written
                .fitting
                .check(array.as_ref(), written.not_null, skip)
                .map_err(|error| {
                    failed(
                        &shared.destination.place,
                        format!(
                            "column {} of table {}: {error}",
                            written.name, shared.owner.target_name
                        ),
                    )
                })?;
            arrays.push(Arc::clone(array));
        }
        arrays.extend(delete.map(Arc::clone));
        let fields: Vec<ArrowField> = shared
            .columns
            .iter()
            .zip(&arrays)
            .map(|(name, array)| ArrowField::new(name, array.data_type().clone(), true))
            .collect();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .map_err(|error| internal(format!("the sink's staged batch: {error}")))
    }

    async fn flush(&mut self) -> Result<()> {
        self.stage
            .flush()
            .await
            .map_err(|error| self.shared.staged(&error))?;
        self.memory
            .shrink(self.memory.size().saturating_sub(self.stage.bytes()));
        Ok(())
    }

    async fn push(&mut self, batch: &Batch) -> Result<()> {
        if !batch.is_unweighted() {
            return Err(internal("a PostgreSQL sink got rows with weights"));
        }
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let staged = self.project(batch.data())?;
        let bytes = staged.get_array_memory_size();
        if self.memory.try_grow(bytes).is_err() {
            self.flush().await?;
            self.memory.grow(bytes).await?;
        }
        self.stage.push(staged);
        if self.stage.bytes() >= FLUSH_BYTES {
            self.flush().await?;
        }
        Ok(())
    }
}

impl StreamSinkWriter for Writer {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.push(batch))
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        Box::pin(async move {
            let shared = &self.shared;
            let staged = self
                .stage
                .prepare(epoch.0)
                .await
                .map_err(|error| shared.staged(&error))?;
            self.memory.shrink(self.memory.size());
            let payload = staged
                .encode()
                .and_then(|rows| shared.destination.frame(&rows))
                .map_err(|error| shared.staged(&error))?;
            Ok(PreparedTxn {
                sink_id: shared.id.clone(),
                epoch,
                generation: self.generation,
                format_version: stage::FORMAT,
                has_file_actions: staged.has_rows(),
                payload: TxnPayload::Inline(payload.into()),
            })
        })
    }
}

#[cfg(test)]
#[path = "sink_tests.rs"]
mod tests;
