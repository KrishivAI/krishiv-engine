// SPDX-License-Identifier: Apache-2.0
//! Running one statement (ADR 0067 §2, §4, §5): a fresh session of the caller from the Connect
//! session manager (transport `statement`), the request's settings, catalog and schema, the text
//! with its tags, then the result batches in Spark's Arrow shapes into the result store (kept) or
//! onto the response (stream). The session is released when the statement ends.

use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::SchemaRef;
use bytes::Bytes;
use futures::StreamExt as _;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_plan::SqlArgs;
use krishiv_session::auth::Authenticated;
use krishiv_session::{QueryOptions, RecordBatchStream, Session, Transport};
use krishiv_types::DataType as SparkType;
use tokio::sync::mpsc;

use super::StatementInner;
use super::model::{Column, ErrorBody, Manifest, State, SubmitRequest};
use super::registry::Record;
use crate::auth::SessionOwner;
use crate::execute::arrow::spark_batch;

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

/// The statement's session, released when dropped.
struct StatementSession {
    inner: Arc<StatementInner>,
    owner: SessionOwner,
    id: String,
    session: Session,
}

impl Drop for StatementSession {
    fn drop(&mut self) {
        self.inner
            .manager
            .release_owned(&self.owner, &self.id, false);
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

/// Opens the session, applies the request, runs the text and returns its batch stream.
async fn start(
    inner: &Arc<StatementInner>,
    record: &Record,
    request: &SubmitRequest,
    caller: &Authenticated,
) -> Result<Started, KrishivError> {
    let id = session_uuid()?;
    let entry = inner
        .manager
        .get_or_create_with(caller, &id, None, "", Transport::Statement)?;
    let session = StatementSession {
        inner: Arc::clone(inner),
        owner: SessionOwner::of(caller),
        id,
        session: entry.session().clone(),
    };
    drop(entry);
    if !record.attach_session(&session.session) {
        return Err(cancelled());
    }
    record.set_running();
    let conf = session.session.conf();
    for (k, v) in &request.settings {
        conf.set(k, v)?;
    }
    if let Some(catalog) = &request.catalog {
        session
            .session
            .sql_boxed(&format!("USE CATALOG {}", quote(catalog)))
            .await?;
    }
    if let Some(schema) = &request.schema {
        session
            .session
            .sql_boxed(&format!("USE {}", quote(schema)))
            .await?;
    }
    let options = QueryOptions::new().tags(request.tags.iter().cloned());
    // The values are written into the text as literals (Spark Connect's parameterised
    // `SqlCommand`); the client's text never holds a value.
    let text = if matches!(request.args, SqlArgs::None) {
        request.statement.clone()
    } else {
        session
            .session
            .bind_sql_args(&request.statement, &request.args)?
    };
    let frame = session.session.sql_with_boxed(&text, options).await?;
    let schema = frame.schema().await?;
    let columns = schema
        .fields()
        .iter()
        .map(|f| Column {
            name: f.name().clone(),
            type_name: SparkType::from_arrow_field(f)
                .map_or_else(|_| f.data_type().to_string(), |t| t.simple_string()),
            nullable: f.is_nullable(),
        })
        .collect();
    let stream = frame.execute_stream().await?;
    let time_zone = conf.get("spark.sql.session.timeZone").map(Arc::from);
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

/// The state and error a failure ends the statement in: `cancelled` when a cancel was asked.
fn failure(record: &Record, e: &KrishivError) -> (State, Option<ErrorBody>) {
    let state = if record.cancel_requested() {
        State::Cancelled
    } else {
        State::Failed
    };
    (state, Some(ErrorBody::of(e)))
}

/// The schema `schema`'s batches have in Spark's shapes: that of `spark_batch` on an empty batch.
fn shaped_schema(schema: &SchemaRef, tz: Option<&Arc<str>>) -> Result<SchemaRef, KrishivError> {
    Ok(spark_batch(&RecordBatch::new_empty(Arc::clone(schema)), tz)?.schema())
}

/// Runs a kept statement to its end and records the outcome.
pub(super) async fn run_kept(
    inner: Arc<StatementInner>,
    record: Arc<Record>,
    request: SubmitRequest,
    caller: Authenticated,
) {
    let (state, error, manifest, bytes) = match kept(&inner, &record, &request, &caller).await {
        Ok((manifest, bytes)) => (State::Succeeded, None, Some(manifest), bytes),
        Err(e) => {
            let (state, error) = failure(&record, &e);
            (state, error, None, 0)
        }
    };
    inner
        .registry
        .finish(&record, state, error, manifest, bytes);
}

async fn kept(
    inner: &Arc<StatementInner>,
    record: &Record,
    request: &SubmitRequest,
    caller: &Authenticated,
) -> Result<(Manifest, u64), KrishivError> {
    let Started {
        session,
        columns,
        schema,
        mut stream,
        time_zone,
    } = start(inner, record, request, caller).await?;
    let mut writer = None;
    while let Some(batch) = stream.next().await {
        if record.cancel_requested() {
            return Err(cancelled());
        }
        let batch = spark_batch(&batch?, time_zone.as_ref())?;
        let mut w = match writer.take() {
            Some(w) => w,
            None => inner.store.writer(&record.id, batch.schema())?,
        };
        let w = tokio::task::spawn_blocking(move || w.write(&batch).map(|()| w))
            .await
            .map_err(|e| internal("result write", &e))??;
        writer = Some(w);
    }
    if record.cancel_requested() {
        return Err(cancelled());
    }
    drop(session);
    let w = match writer {
        Some(w) => w,
        None => {
            // No batch at all: the schema alone, one chunk without rows.
            inner
                .store
                .writer(&record.id, shaped_schema(&schema, time_zone.as_ref())?)?
        }
    };
    let (chunks, bytes) = tokio::task::spawn_blocking(move || w.finish())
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

/// What a streamed statement answers.
pub(super) enum StreamStart {
    /// The Arrow stream's body: the schema message first, then batches.
    Body(mpsc::Receiver<Result<Bytes, std::io::Error>>),
    /// The statement ended before its first batch (failed or cancelled): answer the statement.
    Ended,
}

/// Starts a streamed statement: the first message is ready when this returns `Body`. The rest is
/// produced by a task that cancels the statement when the client stops reading for
/// `idle_timeout` or drops the response.
pub(super) async fn run_stream(
    inner: Arc<StatementInner>,
    record: Arc<Record>,
    request: SubmitRequest,
    caller: Authenticated,
    idle_timeout: Duration,
) -> StreamStart {
    let started = match start(&inner, &record, &request, &caller).await {
        Ok(s) => s,
        Err(e) => {
            let (state, error) = failure(&record, &e);
            inner.registry.finish(&record, state, error, None, 0);
            return StreamStart::Ended;
        }
    };
    let (tx, rx) = mpsc::channel(2);
    tokio::spawn(async move {
        let outcome = stream_out(
            &record,
            started,
            &tx,
            idle_timeout,
            inner.config.max_result_bytes,
        )
        .await;
        let (state, error) = match outcome {
            Ok(()) => (State::Succeeded, None),
            Err(e) => failure(&record, &e),
        };
        // Nothing is kept: a streamed statement has no manifest and reads `closed` once done.
        let state = if state == State::Succeeded {
            State::Closed
        } else {
            state
        };
        inner.registry.finish(&record, state, error, None, 0);
    });
    StreamStart::Body(rx)
}

async fn send(
    record: &Record,
    tx: &mpsc::Sender<Result<Bytes, std::io::Error>>,
    bytes: Vec<u8>,
    idle_timeout: Duration,
) -> Result<(), KrishivError> {
    match tokio::time::timeout(idle_timeout, tx.send(Ok(Bytes::from(bytes)))).await {
        Ok(Ok(())) => Ok(()),
        // The client went away or stopped reading: the statement stops (HQ6 a).
        Ok(Err(_)) | Err(_) => {
            record.cancel();
            Err(cancelled())
        }
    }
}

async fn stream_out(
    record: &Record,
    started: Started,
    tx: &mpsc::Sender<Result<Bytes, std::io::Error>>,
    idle_timeout: Duration,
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
    let mut writer: Option<StreamWriter<Vec<u8>>> = None;
    while let Some(batch) = stream.next().await {
        if record.cancel_requested() {
            return Err(cancelled());
        }
        let batch = match batch.and_then(|b| spark_batch(&b, time_zone.as_ref())) {
            Ok(b) => b,
            Err(e) => {
                // Ends the body early: the client sees a truncated stream, `GET` the error.
                let _ = tx
                    .send(Err(std::io::Error::other("the statement failed")))
                    .await;
                return Err(e);
            }
        };
        if writer.is_none() {
            writer = Some(
                StreamWriter::try_new(Vec::new(), &batch.schema())
                    .map_err(|e| internal("stream schema", &e))?,
            );
        }
        let Some(w) = writer.as_mut() else {
            return Err(internal("stream", &"no writer"));
        };
        w.write(&batch).map_err(|e| internal("stream batch", &e))?;
        let bytes = std::mem::take(w.get_mut());
        sent = sent.saturating_add(bytes.len() as u64);
        if let Err(e) = super::store::check_result_size(sent, max_result_bytes) {
            let _ = tx
                .send(Err(std::io::Error::other("the statement failed")))
                .await;
            return Err(e);
        }
        send(record, tx, bytes, idle_timeout).await?;
    }
    let mut w = match writer {
        Some(w) => w,
        None => {
            let schema = shaped_schema(&schema, time_zone.as_ref())?;
            StreamWriter::try_new(Vec::new(), &schema).map_err(|e| internal("stream schema", &e))?
        }
    };
    w.finish().map_err(|e| internal("stream end", &e))?;
    let bytes = std::mem::take(w.get_mut());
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
}
