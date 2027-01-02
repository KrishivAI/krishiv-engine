// SPDX-License-Identifier: Apache-2.0
//! Running one statement (ADR 0067 §2, §4, §5): a session of the caller from the Connect
//! session manager (transport `statement`, opened before admission so a session limit is a `429`),
//! the request's settings, catalog and schema, the text with its tags, then the result batches in
//! Spark's Arrow shapes into the result store (kept) or onto the response (stream). A fresh session
//! is released, without a tombstone, when the statement ends; the one a request names with
//! `session_id` is kept (NB-E1) and ends as a Connect session does.
//!
//! Every await of a running statement goes through [`guarded`]: it ends at once on a cancel (the
//! flag stays set, so a cancel between two steps is never lost) and, for a stream, when the client
//! went away. Dropping the awaited future ends the query it was running.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

use arrow_array::RecordBatch;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType as ArrowType, Schema, SchemaRef};
use bytes::Bytes;
use futures::StreamExt as _;
use krishiv_common::error::{InternalError, KrishivError, KrishivStatementInvalidRequest};
use krishiv_plan::SqlArgs;
use krishiv_session::auth::Authenticated;
use krishiv_session::{QueryOptions, RecordBatchStream, Session, SqlOutcome, Transport};
use krishiv_types::DataType as SparkType;
use tokio::sync::{mpsc, oneshot};

use super::StatementInner;
use super::model::{Column, ErrorBody, KeptSession, Manifest, State, SubmitRequest};
use super::registry::{Record, Removal, query_id};
use super::remote::Stored;
use crate::auth::SessionOwner;
use crate::execute::arrow::spark_batch;
use crate::manager::StatementUse;

fn internal(what: &str, e: &dyn std::fmt::Display) -> KrishivError {
    InternalError {
        message: format!("a statement {what}: {e}"),
    }
    .into()
}

/// A random version-4 UUID: the session id the manager keys the statement's session by.
fn session_uuid() -> Result<String, KrishivError> {
    let mut b = [0u8; 16];
    getrandom::fill(&mut b).map_err(|e| internal("session id", &e))?;
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    let hex: String = b.iter().map(|x| format!("{x:02x}")).collect();
    Ok(format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    ))
}

/// `name` as a backquoted SQL identifier.
fn quote(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// The statement's session. Its own is released when this drops: the id is random and never shown
/// to a client, so the release leaves no tombstone (tombstones are for clients' ids). A kept one
/// is only counted as in use.
pub(super) struct StatementSession {
    /// The caller's role.
    role: Option<String>,
    inner: Arc<StatementInner>,
    owner: SessionOwner,
    id: String,
    session: Session,
    kept: Option<StatementUse>,
    /// The kept session was made by opening this.
    created: bool,
}

impl StatementSession {
    /// The kept session's two ids: the caller's and the server-side one (NB-E1).
    pub(super) fn kept_ids(&self) -> Option<(String, String)> {
        let kept = self.kept.as_ref()?;
        Some((self.id.clone(), kept.entry().server_side_id().to_string()))
    }

    /// The caller is told the server-side id: its next request must send it back.
    pub(super) fn answered(&self) {
        if let Some(kept) = &self.kept {
            kept.entry().set_statement_answered();
        }
    }
}

impl Drop for StatementSession {
    fn drop(&mut self) {
        match &self.kept {
            None => {
                self.inner
                    .manager
                    .release_owned(&self.owner, &self.id, true);
            }
            // Refused after the session was made (429, replay, conflict, expired key): a kept
            // session no answer named must not hold a session slot.
            Some(kept) if self.created => {
                self.inner
                    .manager
                    .release_unused(&self.owner, &self.id, kept.entry());
            }
            Some(_) => {}
        }
    }
}

/// The session of one statement: a fresh one of `caller`, or the one `kept` names (NB-E1). With an
/// observed server-side id the session is only looked up, never created (NB-E3).
///
/// # Errors
/// What the session manager refuses: `KRISHIV_SESSION_LIMIT` past `krishiv.connect.maxSessions`
/// or `maxSessionsPerPrincipal`, `INVALID_HANDLE.SESSION_CLOSED` for a released session or while
/// it shuts down, `INVALID_HANDLE.SESSION_CHANGED` for an observed id that no longer holds; and
/// `KRISHIV_STATEMENT_INVALID_REQUEST` for a later request without the observed id.
pub(super) async fn open_session(
    inner: &Arc<StatementInner>,
    caller: &Authenticated,
    kept: Option<&KeptSession>,
) -> Result<StatementSession, KrishivError> {
    let mut created = false;
    let (id, entry) = match kept {
        Some(KeptSession {
            id,
            observed: Some(observed),
        }) => (id.clone(), inner.manager.get_kept(caller, id, observed)?),
        kept => {
            let id = match kept {
                Some(k) => k.id.clone(),
                None => session_uuid()?,
            };
            created = kept.is_some() && !inner.manager.is_live(&SessionOwner::of(caller), &id);
            let entry = inner
                .manager
                .open_with(caller, &id, None, "", Transport::Statement)
                .await?;
            if kept.is_some() && entry.statement_answered() {
                return Err(KrishivStatementInvalidRequest {
                    reason: "a later statement of a session needs server_side_session_id"
                        .to_owned(),
                }
                .into());
            }
            (id, entry)
        }
    };
    // This request's own user token, for its delegated catalogs: a later statement of a kept session
    // may carry another.
    let session = entry
        .session()
        .with_inbound_credential(caller.method, caller.credential.clone());
    // On this request's handle only: another transport may use the same session, by its mode's rules.
    let session = match kept {
        Some(_) => session.kept_for_statements(),
        None => session,
    };
    Ok(StatementSession {
        inner: Arc::clone(inner),
        owner: SessionOwner::of(caller),
        role: caller.role.map(|r| r.as_str().to_owned()),
        id,
        session,
        kept: kept.map(|_| StatementUse::new(Arc::clone(&inner.manager), entry)),
        created,
    })
}

impl StatementSession {
    /// The caller's role and the policy version, when both still mean the same after a restart:
    /// `None` for a version the process counts itself (top bit set, `access_external`).
    pub(super) fn durable_identity(&self) -> Option<(Option<String>, u64)> {
        let version = self.session.access_policy_version();
        (version >> 63 == 0).then(|| (self.role.clone(), version))
    }
}

/// The sending half of a streamed statement's body.
type BodySender = mpsc::Sender<Result<Bytes, std::io::Error>>;

/// `work`, unless a cancel is asked or (for a stream) the client goes away first: then the
/// statement is cancelled and `work` dropped, which ends the query it was running.
async fn guarded<T>(
    record: &Record,
    client: Option<&BodySender>,
    work: impl Future<Output = Result<T, KrishivError>>,
) -> Result<T, KrishivError> {
    let gone = async {
        match client {
            Some(tx) => tx.closed().await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        biased;
        () = record.cancelled() => Err(cancelled()),
        () = gone => {
            // A dropped connection cancels a stream (ADR 0067 §5, HQ6 a).
            record.cancel();
            Err(cancelled())
        }
        r = work => r,
    }
}

/// What a statement produced before its batches: its session and frame's stream.
struct Started {
    session: StatementSession,
    columns: Vec<Column>,
    schema: SchemaRef,
    stream: RecordBatchStream,
    time_zone: Option<Arc<str>>,
}

/// Applies the request in `session`, runs the text and returns its batch stream. Each step is
/// [`guarded`]; `client` is a stream's body.
async fn start(
    record: &Record,
    session: StatementSession,
    request: &SubmitRequest,
    client: Option<&BodySender>,
) -> Result<Started, KrishivError> {
    if !record.attach_session(&session.session, session.kept.is_some()) {
        return Err(cancelled());
    }
    record.set_running();
    let s = &session.session;
    let conf = s.conf();
    // A kept session's setup holds its statement gate as `ExecutePlan` does, so `CloneSession`
    // never copies it half-changed.
    let gate = match &session.kept {
        Some(kept) => {
            Some(guarded(record, client, async { Ok(kept.entry().shared().await) }).await?)
        }
        None => None,
    };
    // A setting with a bad value (`spark.sql.session.timeZone: "Mars/X"`) is applied as a Connect
    // `SET` is: the statement is admitted and ends `failed` with the config's error class. ADR
    // 0067 §6's `400` is for the request's own shape (unknown fields, a reserved key, size).
    for (k, v) in &request.settings {
        conf.set(k, v)?;
    }
    // Spark's `USE`: `USE cat.ns` sets both, `USE cat` a catalog (when one has that name); a schema
    // alone is `USE NAMESPACE ns`, a namespace of the current catalog even when a catalog has its
    // name (an unkeyworded `USE ns` would pick that catalog).
    let target = match (&request.catalog, &request.schema) {
        (Some(c), Some(n)) => Some(format!("{}.{}", quote(c), quote(n))),
        // A catalog alone is `Catalog::set_current_catalog`, below: an unkeyworded `USE name`
        // would pick a namespace of the current catalog when no catalog has the name.
        (Some(_) | None, None) => None,
        (None, Some(n)) => Some(format!("NAMESPACE {}", quote(n))),
    };
    if let (Some(c), None) = (&request.catalog, &request.schema) {
        guarded(record, client, s.catalog().set_current_catalog(c)).await?;
    }
    if let Some(target) = target {
        let text = format!("USE {target}");
        guarded(record, client, s.sql_boxed(&text)).await?;
    }
    // `system.queries.query_id` is the statement's id, so a caller finds its query's row, profile
    // and events by the id it was given. The id is the statement's own, also in a kept session: a
    // cancel ends this statement's queries only, not the session's others.
    let options = QueryOptions::new()
        .operation_id(query_id(&record.id))
        .tags(request.tags.iter().cloned());
    // The values are written into the text as literals (Spark Connect's parameterised
    // `SqlCommand`); the client's text never holds a value.
    let text = if matches!(request.args, SqlArgs::None) {
        request.statement.clone()
    } else {
        s.bind_sql_args(&request.statement, &request.args)?
    };
    let outcome = guarded(record, client, s.sql_command_with_boxed(&text, options)).await?;
    let (frame, kind) = match outcome {
        SqlOutcome::Query(frame) => (frame, "relation"),
        SqlOutcome::Command(frame) => (frame, "command"),
        _ => {
            return Err(InternalError {
                message: "an unknown kind of statement outcome".to_owned(),
            }
            .into());
        }
    };
    record.set_kind(kind);
    let schema = guarded(record, client, frame.schema()).await?;
    let columns = schema
        .fields()
        .iter()
        .map(|f| {
            // Every result column has a Spark type; an Arrow type name never reaches the
            // manifest (it would be an engine bug, answered `failed` with an internal error).
            let spark = SparkType::from_arrow_field(f)
                .map_err(|e| internal(&format!("the Spark type of column {}", f.name()), &e))?;
            Ok(Column {
                name: f.name().clone(),
                type_name: spark.simple_string(),
                nullable: f.is_nullable(),
                spark: Some(spark),
            })
        })
        .collect::<Result<_, KrishivError>>()?;
    let stream = guarded(record, client, frame.execute_stream()).await?;
    // The query is registered now: a cancel that landed while it started ends it here, whatever
    // the interrupt it sent found running.
    if record.cancel_requested() {
        record.interrupt();
        return Err(cancelled());
    }
    let time_zone = conf.get("spark.sql.session.timeZone").map(Arc::from);
    drop(gate);
    Ok(Started {
        session,
        columns,
        schema,
        stream,
        time_zone,
    })
}

fn cancelled() -> KrishivError {
    krishiv_common::error::OperationCanceled {}.into()
}

/// Cancels `record` and ends it `cancelled` now, as the run task would on seeing the cancel, so
/// the caller reads `cancelled` at once whatever the statement's task is doing (ADR 0067 §2,
/// "every step ... ends at once"). The task stops at its next step and its own outcome is then
/// ignored (its result, if it got that far, removed): see [`Finisher::finish`].
pub(super) fn cancel_now(inner: &Arc<StatementInner>, record: &Record) {
    record.cancel();
    if record.snapshot().state.is_final() {
        return;
    }
    let removals = inner.registry.finish(
        record,
        State::Cancelled,
        Some(ErrorBody::failed(&cancelled())),
        None,
        0,
    );
    remove_results(inner, removals);
}

/// The state and error a failure ends the statement in: `cancelled` when a cancel was asked.
fn failure(record: &Record, e: &KrishivError) -> (State, Option<ErrorBody>) {
    let state = if record.cancel_requested() {
        State::Cancelled
    } else {
        State::Failed
    };
    (state, Some(ErrorBody::failed(e)))
}

/// The schema `schema`'s batches have in Spark's shapes: that of `spark_batch` on an empty batch.
fn shaped_schema(schema: &SchemaRef, tz: Option<&Arc<str>>) -> Result<SchemaRef, KrishivError> {
    Ok(spark_batch(&RecordBatch::new_empty(Arc::clone(schema)), tz)?.schema())
}

/// `batch` in Spark's shapes, refused unless its columns have the layout of `shape`, the shaped
/// schema the statement was analyzed with. The two can differ only when a table changed between the
/// analysis and the run (another session replaced it). The stream's schema message and the manifest
/// are the analysis's, and arrow-ipc writes any batch after them, so a client would misread it.
fn shaped_batch(
    batch: &RecordBatch,
    shape: &Schema,
    tz: Option<&Arc<str>>,
) -> Result<RecordBatch, KrishivError> {
    let out = spark_batch(batch, tz)?;
    let got = out.schema();
    if got.fields().len() != shape.fields().len() {
        return Err(internal(
            "result changed shape after it was analyzed",
            &format_args!(
                "{} columns, not {}; submit the statement again",
                got.fields().len(),
                shape.fields().len()
            ),
        ));
    }
    for (want, got) in shape.fields().iter().zip(got.fields()) {
        if !same_layout(want.data_type(), got.data_type()) {
            return Err(internal(
                "result changed shape after it was analyzed",
                &format_args!(
                    "column {} is {}, not {}; submit the statement again",
                    want.name(),
                    got.data_type(),
                    want.data_type()
                ),
            ));
        }
    }
    Ok(out)
}

/// Whether a column of type `b` reads correctly under a schema that says `a`: the same types all the
/// way down. Names, nullability and metadata do not change how a batch is read, and a good result's
/// batches may differ from the analysis in them (a narrower nullability, the entry names of a map);
/// nor does the name of a timestamp's zone, only whether it has one.
fn same_layout(a: &ArrowType, b: &ArrowType) -> bool {
    match (a, b) {
        (ArrowType::Struct(a), ArrowType::Struct(b)) => {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|(a, b)| same_layout(a.data_type(), b.data_type()))
        }
        (ArrowType::List(a), ArrowType::List(b)) | (ArrowType::Map(a, _), ArrowType::Map(b, _)) => {
            same_layout(a.data_type(), b.data_type())
        }
        (ArrowType::Timestamp(a, x), ArrowType::Timestamp(b, y)) => {
            a == b && x.is_some() == y.is_some()
        }
        (a, b) => a == b,
    }
}

/// Removes the kept results `removals` names (on the blocking pool; from a drop, as a task).
pub(super) fn remove_results(inner: &Arc<StatementInner>, removals: Vec<Removal>) {
    if removals.is_empty() {
        return;
    }
    let store = Arc::clone(&inner.store);
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        if let Some(remote) = inner.config.result_object_store.clone() {
            let ids: Vec<String> = removals.iter().map(|(id, _)| id.clone()).collect();
            drop(handle.spawn(async move {
                for id in ids {
                    remote.remove(&id).await;
                }
            }));
        }
        drop(handle.spawn_blocking(move || {
            for (id, bytes) in removals {
                store.remove(&id, bytes);
            }
        }));
    }
}

/// Ends a statement once: in the state given to [`Finisher::finish`], or `failed` with an internal
/// error when its task ends without one (a panic), so no record stays `running` holding its
/// caller's slot.
struct Finisher {
    inner: Arc<StatementInner>,
    record: Arc<Record>,
    done: bool,
}

impl Finisher {
    fn new(inner: &Arc<StatementInner>, record: &Arc<Record>) -> Self {
        Self {
            inner: Arc::clone(inner),
            record: Arc::clone(record),
            done: false,
        }
    }

    fn finish(
        mut self,
        state: State,
        error: Option<ErrorBody>,
        manifest: Option<Manifest>,
        bytes: u64,
    ) {
        self.done = true;
        let kept = manifest.is_some().then(|| (self.record.id.clone(), bytes));
        let (taken, mut removals) =
            self.inner
                .registry
                .finish_taken(&self.record, state, error, manifest, bytes);
        // Ended before (the cancel route): the result just written is nobody's.
        if !taken && let Some(result) = kept {
            removals.push(result);
        }
        remove_results(&self.inner, removals);
    }
}

impl Drop for Finisher {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        let error = ErrorBody::failed(&internal("task", &"ended without an outcome"));
        let removals =
            self.inner
                .registry
                .finish(&self.record, State::Failed, Some(error), None, 0);
        remove_results(&self.inner, removals);
    }
}

/// Runs a kept statement to its end and records the outcome.
pub(super) async fn run_kept(
    inner: Arc<StatementInner>,
    record: Arc<Record>,
    session: StatementSession,
    request: SubmitRequest,
) {
    let finisher = Finisher::new(&inner, &record);
    // Read before the session is given to the statement.
    let durable = session.durable_identity();
    let outcome = Box::pin(kept(&inner, &record, session, &request)).await;
    let outcome = match outcome {
        Ok((manifest, bytes)) => keep_remote(&inner, &record, durable, manifest, bytes).await,
        Err(e) => Err(e),
    };
    match outcome {
        Ok((manifest, bytes)) => finisher.finish(State::Succeeded, None, Some(manifest), bytes),
        Err(e) => {
            let (state, error) = failure(&record, &e);
            finisher.finish(state, error, None, 0);
        }
    }
}

async fn kept(
    inner: &Arc<StatementInner>,
    record: &Record,
    session: StatementSession,
    request: &SubmitRequest,
) -> Result<(Manifest, u64), KrishivError> {
    let Started {
        session,
        columns,
        schema,
        mut stream,
        time_zone,
    } = start(record, session, request, None).await?;
    let shape = shaped_schema(&schema, time_zone.as_ref())?;
    let mut writer = None;
    while let Some(batch) = guarded(record, None, async { Ok(stream.next().await) }).await? {
        let batch = shaped_batch(&batch?, &shape, time_zone.as_ref())?;
        let store = Arc::clone(&inner.store);
        let id = record.id.clone();
        let w = writer.take();
        // The statement's directory is made with its first write, on the blocking pool.
        let w = tokio::task::spawn_blocking(move || {
            let mut w = match w {
                Some(w) => w,
                None => store.writer(&id, batch.schema())?,
            };
            w.write(&batch).map(|()| w)
        })
        .await
        .map_err(|e| internal("result write", &e))??;
        writer = Some(w);
    }
    if record.cancel_requested() {
        return Err(cancelled());
    }
    drop(session);
    let store = Arc::clone(&inner.store);
    let id = record.id.clone();
    let (chunks, bytes) = tokio::task::spawn_blocking(move || {
        let w = match writer {
            Some(w) => w,
            // No batch at all: the schema alone, one chunk without rows.
            None => store.writer(&id, shape)?,
        };
        w.finish()
    })
    .await
    .map_err(|e| internal("result write", &e))??;
    Ok((
        Manifest {
            format: request.format,
            columns,
            chunks,
        },
        bytes,
    ))
}

/// Uploads a finished result when `krishiv.statement.resultUrl` is set. A result the policy
/// cannot vouch for after a restart is kept on local disk only. A failed upload fails the
/// statement: `succeeded` never promises a result that is not there.
async fn keep_remote(
    inner: &Arc<StatementInner>,
    record: &Record,
    durable: Option<(Option<String>, u64)>,
    manifest: Manifest,
    bytes: u64,
) -> Result<(Manifest, u64), KrishivError> {
    let (Some(remote), Some((role, policy_version))) = (&inner.config.result_object_store, durable)
    else {
        return Ok((manifest, bytes));
    };
    let stored = Stored {
        owner: record.owner.fingerprint(),
        role,
        policy_version,
        created_at: record.created_at,
        finished_at: SystemTime::now(),
        manifest,
    };
    let dir = inner.store.statement_dir(&record.id);
    match guarded(record, None, remote.publish(&record.id, &dir, &stored)).await {
        Ok(()) => Ok((stored.manifest, bytes)),
        Err(e) => {
            remote.remove(&record.id).await;
            remove_results(inner, vec![(record.id.clone(), bytes)]);
            Err(e)
        }
    }
}

/// How a streamed statement began.
pub(super) enum StreamStart {
    /// Its body is on the way: the schema message first, then batches.
    Body,
    /// The statement ended before its first message (failed or cancelled): answer the statement.
    Ended,
}

/// The body of a streamed answer and what it needs to end: the receiving half, and the flag the
/// statement's task sets once the Arrow end-of-stream message is in the channel.
pub(super) struct StreamBody {
    /// The messages.
    pub(super) rx: mpsc::Receiver<Result<Bytes, std::io::Error>>,
    /// Set after the last message was sent: a channel that closes without it was cut short.
    pub(super) complete: Arc<AtomicBool>,
}

impl StreamBody {
    /// The body as a stream of bytes that ends in an error unless the whole Arrow stream was sent,
    /// so a client never reads a stream cut short (idle timeout, cancel, a failure) as complete.
    pub(super) fn into_stream(
        self,
    ) -> impl futures::Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
        futures::stream::unfold(Some(self), |body| async move {
            let mut body = body?;
            match body.rx.recv().await {
                Some(item) => Some((item, Some(body))),
                // The sender dropped after setting the flag (Release before the drop): complete.
                None if body.complete.load(Ordering::Acquire) => None,
                None => Some((
                    Err(std::io::Error::other(
                        "the statement ended before its result was complete",
                    )),
                    None,
                )),
            }
        })
    }
}

/// Starts a streamed statement in a task of its own and answers how it began. Its body goes to
/// `tx`; the task cancels the statement when the client drops the body (also while the statement
/// starts) or stops reading for `idle_timeout`.
pub(super) fn run_stream(
    inner: Arc<StatementInner>,
    record: Arc<Record>,
    session: StatementSession,
    request: SubmitRequest,
    tx: BodySender,
    complete: Arc<AtomicBool>,
    idle_timeout: Duration,
) -> oneshot::Receiver<StreamStart> {
    let (began_tx, began_rx) = oneshot::channel();
    tokio::spawn(async move {
        let finisher = Finisher::new(&inner, &record);
        let started = match start(&record, session, &request, Some(&tx)).await {
            Ok(s) => s,
            Err(e) => {
                let (state, error) = failure(&record, &e);
                finisher.finish(state, error, None, 0);
                let _ = began_tx.send(StreamStart::Ended);
                return;
            }
        };
        // `Body` only once the schema message is in the channel: a statement that ends before it
        // (cancelled, failed) is answered with its statement object, not an empty Arrow body.
        let mut began = Some(began_tx);
        let outcome = stream_out(
            &record,
            started,
            &tx,
            idle_timeout,
            &mut began,
            inner.config.max_result_bytes,
        )
        .await;
        match outcome {
            Ok(()) => {
                complete.store(true, Ordering::Release);
                // Nothing is kept: a streamed statement has no manifest and reads `closed`.
                finisher.finish(State::Closed, None, None, 0);
            }
            Err(e) => {
                let (state, error) = failure(&record, &e);
                finisher.finish(state, error, None, 0);
            }
        }
        if let Some(began) = began {
            let _ = began.send(StreamStart::Ended);
        }
        drop(tx);
    });
    began_rx
}

/// Sends one message of the body; a client that reads nothing for `idle_timeout`, or went away,
/// cancels the statement (HQ6 a).
async fn send(
    record: &Record,
    tx: &BodySender,
    bytes: Vec<u8>,
    idle_timeout: Duration,
) -> Result<(), KrishivError> {
    let sent = guarded(record, None, async {
        Ok(tokio::time::timeout(idle_timeout, tx.send(Ok(Bytes::from(bytes)))).await)
    })
    .await?;
    match sent {
        Ok(Ok(())) => Ok(()),
        Ok(Err(_)) | Err(_) => {
            record.cancel();
            Err(cancelled())
        }
    }
}

async fn stream_out(
    record: &Record,
    started: Started,
    tx: &BodySender,
    idle_timeout: Duration,
    began: &mut Option<oneshot::Sender<StreamStart>>,
    max_result_bytes: u64,
) -> Result<(), KrishivError> {
    let mut sent: u64 = 0;
    let Started {
        session,
        schema,
        mut stream,
        time_zone,
        ..
    } = started;
    // The schema message goes at once, before the first batch is ready.
    let shaped = shaped_schema(&schema, time_zone.as_ref())?;
    let mut w =
        StreamWriter::try_new(Vec::new(), &shaped).map_err(|e| internal("stream schema", &e))?;
    let bytes = std::mem::take(w.get_mut());
    // The schema message and the end-of-stream message count against the limit as the batches do.
    sent = sent.saturating_add(bytes.len() as u64);
    super::store::check_result_size(sent, max_result_bytes)?;
    send(record, tx, bytes, idle_timeout).await?;
    if let Some(began) = began.take() {
        let _ = began.send(StreamStart::Body);
    }
    while let Some(batch) = guarded(record, Some(tx), async { Ok(stream.next().await) }).await? {
        let batch = shaped_batch(&batch?, &shaped, time_zone.as_ref())?;
        w.write(&batch).map_err(|e| internal("stream batch", &e))?;
        let bytes = std::mem::take(w.get_mut());
        sent = sent.saturating_add(bytes.len() as u64);
        // Returning the error ends the body without its completion flag, which the client reads as
        // a cut-short stream.
        super::store::check_result_size(sent, max_result_bytes)?;
        send(record, tx, bytes, idle_timeout).await?;
    }
    w.finish().map_err(|e| internal("stream end", &e))?;
    let bytes = std::mem::take(w.get_mut());
    sent = sent.saturating_add(bytes.len() as u64);
    super::store::check_result_size(sent, max_result_bytes)?;
    send(record, tx, bytes, idle_timeout).await?;
    drop(session);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_ids_are_version_4_uuids() {
        let id = session_uuid().unwrap();
        assert_eq!(id.len(), 36);
        assert_eq!(&id[14..15], "4");
        assert!(matches!(&id[19..20], "8" | "9" | "a" | "b"));
        assert_ne!(id, session_uuid().unwrap());
    }

    #[test]
    fn identifiers_are_quoted() {
        assert_eq!(quote("a`b"), "`a``b`");
        assert_eq!(quote("sales"), "`sales`");
    }

    fn batch(fields: Vec<(&str, bool, arrow_array::ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable(
            fields.into_iter().map(|(n, null, a)| (n, a, null)),
        )
        .unwrap()
    }

    fn ints(v: Vec<i32>) -> arrow_array::ArrayRef {
        Arc::new(arrow_array::Int32Array::from(v))
    }

    #[test]
    fn a_batch_of_another_shape_is_refused() {
        let planned = batch(vec![("a", true, ints(vec![1])), ("b", true, ints(vec![2]))]).schema();
        let text: arrow_array::ArrayRef = Arc::new(arrow_array::StringArray::from(vec!["x"]));
        for (changed, says) in [
            (batch(vec![("a", true, ints(vec![1]))]), "1 columns, not 2"),
            (
                batch(vec![("a", true, ints(vec![1])), ("b", true, text)]),
                "column b is Utf8, not Int32",
            ),
        ] {
            let e = shaped_batch(&changed, &planned, None)
                .unwrap_err()
                .to_string();
            assert!(e.contains(says), "{e}");
        }
        // Also with no rows: the first batch of a kept result sets its chunk's schema.
        let empty = batch(vec![("a", true, ints(Vec::new()))]);
        assert!(shaped_batch(&empty, &planned, None).is_err());
    }

    #[test]
    fn a_batch_that_differs_only_in_names_nullability_or_carrier_is_kept() {
        let views: arrow_array::ArrayRef = Arc::new(arrow_array::StringViewArray::from(vec!["x"]));
        let text: arrow_array::ArrayRef = Arc::new(arrow_array::StringArray::from(vec!["x"]));
        let planned = batch(vec![("a", true, ints(vec![1])), ("s", true, text)]).schema();
        let run = batch(vec![("a", false, ints(vec![1])), ("s", true, views)]);
        assert_eq!(shaped_batch(&run, &planned, None).unwrap().num_rows(), 1);
    }

    #[test]
    fn layouts_compare_types_all_the_way_down() {
        use arrow_schema::{Field, TimeUnit};
        let list = |name: &str, t: ArrowType, null: bool| {
            ArrowType::List(Arc::new(Field::new(name, t, null)))
        };
        let row = |fields: Vec<Field>| ArrowType::Struct(fields.into());
        let at =
            |zone: Option<&str>| ArrowType::Timestamp(TimeUnit::Microsecond, zone.map(Arc::from));
        let map = |key: &str, value: ArrowType| {
            let entry = row(vec![
                Field::new(key, ArrowType::Utf8, false),
                Field::new("value", value, true),
            ]);
            ArrowType::Map(Arc::new(Field::new("entries", entry, false)), false)
        };
        for (a, b, same) in [
            (
                list("item", ArrowType::Int32, true),
                list("element", ArrowType::Int32, false),
                true,
            ),
            (
                list("item", ArrowType::Int32, true),
                list("item", ArrowType::Int64, true),
                false,
            ),
            (
                map("key", ArrowType::Int32),
                map("keys", ArrowType::Int32),
                true,
            ),
            (
                map("key", ArrowType::Int32),
                map("key", ArrowType::Utf8),
                false,
            ),
            (
                row(vec![Field::new("x", ArrowType::Int32, true)]),
                row(vec![Field::new("y", ArrowType::Int32, false)]),
                true,
            ),
            (
                row(vec![Field::new("x", ArrowType::Int32, true)]),
                row(vec![
                    Field::new("x", ArrowType::Int32, true),
                    Field::new("y", ArrowType::Int32, true),
                ]),
                false,
            ),
            (at(Some("UTC")), at(Some("+00:00")), true),
            (at(Some("UTC")), at(None), false),
            (
                ArrowType::Decimal128(10, 2),
                ArrowType::Decimal128(10, 3),
                false,
            ),
        ] {
            assert_eq!(same_layout(&a, &b), same, "{a} / {b}");
            assert_eq!(same_layout(&b, &a), same, "{b} / {a}");
        }
    }

    #[tokio::test]
    #[expect(
        clippy::disallowed_methods,
        reason = "#[tokio::test] blocks on its own runtime"
    )]
    async fn a_body_cut_short_ends_in_an_error_and_a_whole_one_does_not() {
        for complete in [false, true] {
            let (tx, rx) = mpsc::channel(2);
            let flag = Arc::new(AtomicBool::new(false));
            let body = StreamBody {
                rx,
                complete: Arc::clone(&flag),
            };
            tx.send(Ok(Bytes::from_static(b"one"))).await.unwrap();
            flag.store(complete, Ordering::Release);
            drop(tx);
            let items: Vec<_> = body.into_stream().collect().await;
            assert!(items[0].is_ok());
            assert_eq!(items.len(), if complete { 1 } else { 2 });
            assert_eq!(items.last().unwrap().is_err(), !complete);
        }
    }
}
