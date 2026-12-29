// SPDX-License-Identifier: Apache-2.0
//! The Rust client of push ingest over `DoPut` (feature `client`): [`IngestStream`] numbers the
//! batches, keeps them until the server says that the table holds them, and after a broken call
//! opens the stream again and sends what is missing. `python/krishiv/ingest.py` does the same.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::fmt;
use std::future::pending;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::sql::Any;
use arrow_flight::utils::batches_to_flight_data;
use arrow_flight::{FlightData, FlightDescriptor, PutResult};
use arrow_schema::SchemaRef;
use futures::future::{Either, select};
use futures::stream;
use prost::Message;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout};
use tonic::metadata::{Ascii, MetadataValue};
use tonic::transport::Channel;
use tonic::{Code, Request, Status, Streaming};

use crate::ingest_proto::{
    Answer, BatchOffsets, OPEN_STREAM_TYPE_URL, OpenStream, Opened, Start, StreamAnswer,
};
use crate::status::{ERROR_CLASS_KEY, SQL_STATE_KEY};

/// Classes after which the same rows can be sent again: the stream is opened anew and the table's
/// offset says what is missing. Every other class would fail again, or needs a decision.
const TRY_AGAIN: [&str; 4] = [
    "KRISHIV_INGEST_IDLE",
    "KRISHIV_INGEST_LIMIT",
    "KRISHIV_INGEST_TABLE_CHANGED",
    // The server restarts, or another one behind the same address takes the stream.
    "KRISHIV_SERVER_DRAINING",
];
/// "Statement completion unknown": the table's offset tells whether the commit landed.
const UNKNOWN_OUTCOME: &str = "40003";

const FIRST_PAUSE: Duration = Duration::from_millis(100);
const LONGEST_PAUSE: Duration = Duration::from_secs(10);
/// Messages between the sender and the connection. They share their bytes with the pending batches.
const QUEUED_MESSAGES: usize = 4;

/// What an [`IngestStream`] writes to, and how.
#[derive(Clone)]
#[non_exhaustive]
pub struct IngestOptions {
    /// The table that takes the rows.
    pub table: String,
    /// The name of the producer in the table: its last committed offset is kept under it.
    pub stream_id: String,
    /// The catalog of the table; it needs a `database`.
    pub catalog: Option<String>,
    /// The database of the table; the session's current one by default.
    pub database: Option<String>,
    /// The bearer token of the calls.
    pub token: Option<String>,
    /// Whether the table must already hold an offset of the stream. Set it when the producer has
    /// had rows committed before: a table that lost the offset is then refused, instead of taking
    /// every row a second time.
    pub resume: bool,
    /// How long the server may collect rows before it commits them; the server's default if unset.
    pub linger: Option<Duration>,
    /// [`IngestStream::append`] waits while more encoded bytes than this are not committed.
    pub max_pending_bytes: usize,
    /// How long the stream tries to go on after a failure without a commit in between.
    pub retry_timeout: Duration,
}

impl IngestOptions {
    /// The defaults: a new stream, 256 MiB of pending batches, five minutes of retries.
    pub fn new(table: impl Into<String>, stream_id: impl Into<String>) -> Self {
        Self {
            table: table.into(),
            stream_id: stream_id.into(),
            catalog: None,
            database: None,
            token: None,
            resume: false,
            linger: None,
            max_pending_bytes: 256 << 20,
            retry_timeout: Duration::from_mins(5),
        }
    }
}

impl fmt::Debug for IngestOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IngestOptions")
            .field("table", &self.table)
            .field("stream_id", &self.stream_id)
            .field("catalog", &self.catalog)
            .field("database", &self.database)
            .field("token", &self.token.as_ref().map(|_| "***"))
            .field("resume", &self.resume)
            .field("linger", &self.linger)
            .field("max_pending_bytes", &self.max_pending_bytes)
            .field("retry_timeout", &self.retry_timeout)
            .finish()
    }
}

/// Why an [`IngestStream`] failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IngestError {
    code: Code,
    message: String,
    class: Option<String>,
    sql_state: Option<String>,
}

impl IngestError {
    fn new(code: Code, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            class: None,
            sql_state: None,
        }
    }

    fn argument(message: impl Into<String>) -> Self {
        Self::new(Code::InvalidArgument, message)
    }

    /// The server ended the call in order although rows are missing: trying again proves nothing.
    fn ended() -> Self {
        Self::new(
            Code::FailedPrecondition,
            "the server ended the ingest call before it committed every row",
        )
    }

    /// The gRPC status code.
    #[must_use]
    pub fn code(&self) -> Code {
        self.code
    }

    /// The error class, such as `KRISHIV_INGEST_FENCED`; `None` for a failure of the connection.
    #[must_use]
    pub fn error_class(&self) -> Option<&str> {
        self.class.as_deref()
    }

    /// The SQLSTATE of the error class.
    #[must_use]
    pub fn sql_state(&self) -> Option<&str> {
        self.sql_state.as_deref()
    }

    fn can_try_again(&self) -> bool {
        match (&self.class, self.code) {
            (_, Code::Unavailable) => true,
            (Some(class), _) => {
                TRY_AGAIN.contains(&class.as_str())
                    || self.sql_state.as_deref() == Some(UNKNOWN_OUTCOME)
            }
            // A connection that broke has no class.
            (None, code) => {
                matches!(
                    code,
                    Code::Unknown | Code::Internal | Code::Cancelled | Code::DeadlineExceeded
                )
            }
        }
    }
}

impl fmt::Display for IngestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for IngestError {}

impl From<Status> for IngestError {
    fn from(status: Status) -> Self {
        let text = |key| {
            status
                .metadata()
                .get(key)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        };
        Self {
            code: status.code(),
            message: status.message().to_owned(),
            class: text(ERROR_CLASS_KEY),
            sql_state: text(SQL_STATE_KEY),
        }
    }
}

/// An encoded batch that the table is not known to hold.
#[derive(Clone)]
struct Item {
    /// The batch's dictionaries, then the batch.
    messages: Arc<[FlightData]>,
    bytes: usize,
    last: i64,
}

/// What the producer's side and the sending task share.
struct State {
    /// By offset; the oldest first.
    pending: VecDeque<Item>,
    pending_bytes: usize,
    committed: Option<i64>,
    closing: bool,
    /// The sending task has ended, with `failure` unless every row is in the table.
    done: bool,
    failure: Option<IngestError>,
}

impl State {
    /// The table holds everything up to `offset`.
    fn advance(&mut self, offset: i64) {
        while let Some(item) = self.pending.pop_front_if(|item| item.last <= offset) {
            self.pending_bytes -= item.bytes;
        }
        self.committed = Some(offset);
    }

    /// Takes the offset the table `held` when the stream was opened again. Only this stream moves
    /// it, and always to the end of a batch it sent.
    fn go_on_after(
        &mut self,
        held: Option<i64>,
        options: &IngestOptions,
    ) -> Result<(), IngestError> {
        if held != self.committed && self.pending.iter().all(|item| Some(item.last) != held) {
            let offset = |o: Option<i64>| o.map_or_else(|| "none".to_owned(), |o| o.to_string());
            return Err(IngestError {
                code: Code::FailedPrecondition,
                message: format!(
                    "The table {} holds the offset {} of the ingest stream {}, which this stream did not write \
                     (its last committed offset is {}). Another program uses the stream id, or the table was \
                     changed back.",
                    options.table,
                    offset(held),
                    options.stream_id,
                    offset(self.committed),
                ),
                class: Some("KRISHIV_INGEST_FENCED".to_owned()),
                sql_state: Some("55000".to_owned()),
            });
        }
        if let Some(held) = held {
            self.advance(held);
        }
        Ok(())
    }

    fn failed(&self) -> Result<(), IngestError> {
        self.failure.clone().map_or(Ok(()), Err)
    }
}

/// Waits until `ready` has an answer for the state.
async fn wait<T>(state: &watch::Sender<State>, mut ready: impl FnMut(&State) -> Option<T>) -> T {
    let mut changes = state.subscribe();
    loop {
        let answer = ready(&changes.borrow_and_update());
        if let Some(answer) = answer {
            return answer;
        }
        if changes.changed().await.is_err() {
            // Not reached: `state` keeps the channel open.
            pending::<()>().await;
        }
    }
}

/// A push stream into one table: each appended batch is written exactly once, also when the
/// connection breaks or the server restarts.
///
/// That holds for a producer that gives the same rows the same offsets every time, and can send
/// again every row after the last committed offset when it is itself restarted. After a restart it
/// opens the stream with the same id and [`IngestOptions::resume`], reads
/// [`committed`](Self::committed) and goes on after it. One producer at a time uses a stream id: a
/// second one ends the first with `KRISHIV_INGEST_FENCED`.
///
/// Batches are sent by a task on the runtime that called [`open`](Self::open). Dropping the stream
/// stops it at once; rows after the committed offset may or may not be written then. Call
/// [`close`](Self::close) to have them committed.
pub struct IngestStream {
    schema: SchemaRef,
    /// The offset the table held when the stream was opened.
    opened_at: Option<i64>,
    /// The offset of the newest batch.
    appended: Option<i64>,
    max_pending_bytes: usize,
    state: Arc<watch::Sender<State>>,
    task: JoinHandle<()>,
}

impl fmt::Debug for IngestStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IngestStream")
            .field("committed", &self.committed())
            .finish_non_exhaustive()
    }
}

impl IngestStream {
    /// Opens the stream for batches of `schema`, whose columns are matched with the table's by
    /// name.
    ///
    /// Give the channel an HTTP/2 keep-alive (`Endpoint::http2_keep_alive_interval`): without it a
    /// server that vanished is noticed only by the next batch.
    ///
    /// # Errors
    /// The server's refusal, or the failure to reach it: the first call is not tried again.
    pub async fn open(
        channel: Channel,
        schema: SchemaRef,
        options: IngestOptions,
    ) -> Result<Self, IngestError> {
        if options.catalog.is_some() && options.database.is_none() {
            return Err(IngestError::argument("a catalog needs a database"));
        }
        let linger_ms = options
            .linger
            .map(|linger| u32::try_from(linger.as_millis()))
            .transpose()
            .map_err(|_| IngestError::argument("the linger is too long"))?;
        let token = options
            .token
            .as_ref()
            .map(|token| {
                let mut value = MetadataValue::try_from(format!("Bearer {token}"))
                    .map_err(|_| IngestError::argument("the token is not a valid header value"))?;
                value.set_sensitive(true);
                Ok::<_, IngestError>(value)
            })
            .transpose()?;
        let max_pending_bytes = options.max_pending_bytes;
        let (state, _) = watch::channel(State {
            pending: VecDeque::new(),
            pending_bytes: 0,
            committed: None,
            closing: false,
            done: false,
            failure: None,
        });
        let state = Arc::new(state);
        let start = if options.resume {
            Start::Resume
        } else {
            Start::New
        };
        let sending = Sending {
            channel,
            schema: Arc::clone(&schema),
            options,
            linger_ms,
            token,
            state: Arc::clone(&state),
        };
        let call = sending.call(start).await?;
        let opened_at = call.opened.committed;
        state.send_modify(|state| state.committed = opened_at);
        let task = tokio::spawn(sending.run(call));
        Ok(Self {
            schema,
            opened_at,
            appended: opened_at,
            max_pending_bytes,
            state,
            task,
        })
    }

    /// The last offset the table holds, `None` before the first commit. Right after
    /// [`open`](Self::open) it is where the producer goes on: send what follows it.
    #[must_use]
    pub fn committed(&self) -> Option<i64> {
        self.state.borrow().committed
    }

    /// Sends a batch; `offset` is the producer's offset of its last row.
    ///
    /// Offsets start at 0 or later and grow from batch to batch. What they count is up to the
    /// producer (rows, a queue's offsets). A batch at or below the offset the table held when the
    /// stream was opened is dropped. A batch without rows only moves the offset on; the table
    /// learns of it with the next rows.
    ///
    /// Returns when the batch is queued, not when it is in the table. It waits while more than
    /// [`IngestOptions::max_pending_bytes`] are not committed; a batch whose future is dropped
    /// while it waits is not queued.
    ///
    /// # Errors
    /// An offset or batch that does not fit the stream, which goes on without it; or the failure
    /// that ended the stream. The rows after [`committed`](Self::committed) are then not known to
    /// be in the table.
    pub async fn append(&mut self, batch: &RecordBatch, offset: i64) -> Result<(), IngestError> {
        self.state.borrow().failed()?;
        if offset < 0 {
            return Err(IngestError::argument(format!(
                "an offset is at least 0, not {offset}"
            )));
        }
        if self.opened_at.is_some_and(|held| offset <= held) {
            return Ok(());
        }
        if let Some(appended) = self.appended.filter(|appended| offset <= *appended) {
            return Err(IngestError::argument(format!(
                "the offset {offset} does not follow {appended}"
            )));
        }
        if batch.schema_ref().fields() != self.schema.fields() {
            return Err(IngestError::argument(
                "the columns of the batch are not those of the stream",
            ));
        }
        if batch.num_rows() == 0 {
            self.appended = Some(offset);
            return Ok(());
        }
        let mut messages = batches_to_flight_data(&self.schema, [batch]).map_err(|error| {
            IngestError::argument(format!("the batch cannot be encoded: {error}"))
        })?;
        messages.remove(0); // the schema, which every call sends once
        let bytes = messages
            .iter()
            .map(|m| m.data_header.len() + m.data_body.len())
            .sum();
        let max = self.max_pending_bytes;
        wait(&self.state, |state| {
            let room = state.pending.is_empty() || state.pending_bytes.saturating_add(bytes) <= max;
            (state.done || room).then(|| state.failed())
        })
        .await?;
        self.appended = Some(offset);
        self.state.send_modify(|state| {
            state.pending_bytes += bytes;
            state.pending.push_back(Item {
                messages: messages.into(),
                bytes,
                last: offset,
            });
        });
        Ok(())
    }

    /// Waits until every batch appended so far is in the table.
    ///
    /// The server commits when the linger has passed or enough bytes are staged; this does not
    /// make it commit sooner.
    ///
    /// # Errors
    /// The failure that ended the stream.
    pub async fn flush(&self) -> Result<(), IngestError> {
        let last = self.state.borrow().pending.back().map(|item| item.last);
        wait(&self.state, |state| {
            let missing = state
                .pending
                .front()
                .is_some_and(|item| Some(item.last) <= last);
            match (&state.failure, missing) {
                (Some(failure), _) => Some(Err(failure.clone())),
                (None, false) => Some(Ok(())),
                (None, true) => state.done.then(|| Err(IngestError::ended())),
            }
        })
        .await
    }

    /// Has every appended batch committed at once, ends the stream and returns the last offset the
    /// table holds. Dropping the future drops the stream.
    ///
    /// # Errors
    /// The failure that ended the stream.
    pub async fn close(self) -> Result<Option<i64>, IngestError> {
        self.state.send_modify(|state| state.closing = true);
        wait(&self.state, |state| {
            state.done.then(|| {
                state.failed()?;
                if state.pending.is_empty() {
                    Ok(state.committed)
                } else {
                    Err(IngestError::ended())
                }
            })
        })
        .await
    }
}

impl Drop for IngestStream {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// An open `DoPut` call.
struct Call {
    data: mpsc::Sender<FlightData>,
    answers: Streaming<PutResult>,
    opened: Opened,
}

/// The task that sends the pending batches.
struct Sending {
    channel: Channel,
    schema: SchemaRef,
    options: IngestOptions,
    linger_ms: Option<u32>,
    token: Option<MetadataValue<Ascii>>,
    state: Arc<watch::Sender<State>>,
}

impl Drop for Sending {
    /// However the task ends, nobody waits for it any longer.
    fn drop(&mut self) {
        self.state.send_modify(|state| state.done = true);
    }
}

impl Sending {
    async fn run(self, first: Call) {
        if let Err(failure) = self.send_all(first).await {
            self.state
                .send_modify(|state| state.failure = Some(failure));
        }
    }

    /// The first message of a call: the command and the schema.
    fn opening(&self, start: Start) -> Result<FlightData, IngestError> {
        let command = OpenStream {
            catalog: self.options.catalog.clone(),
            schema: self.options.database.clone(),
            table: self.options.table.clone(),
            stream_id: self.options.stream_id.clone(),
            start: start.into(),
            linger_ms: self.linger_ms,
        };
        let command = Any {
            type_url: OPEN_STREAM_TYPE_URL.to_owned(),
            value: command.encode_to_vec().into(),
        };
        let schema = batches_to_flight_data(&self.schema, [])
            .map_err(|error| {
                IngestError::argument(format!("the schema cannot be encoded: {error}"))
            })?
            .swap_remove(0);
        Ok(schema.with_descriptor(FlightDescriptor::new_cmd(command.encode_to_vec())))
    }

    async fn call(&self, start: Start) -> Result<Call, IngestError> {
        let (data, mut queued) = mpsc::channel(QUEUED_MESSAGES);
        // Queued before the call: the server answers it once it has read this.
        let sent = data.send(self.opening(start)?).await;
        debug_assert!(sent.is_ok(), "the receiver is alive");
        let mut request = Request::new(stream::poll_fn(move |cx| queued.poll_recv(cx)));
        if let Some(token) = &self.token {
            request
                .metadata_mut()
                .insert("authorization", token.clone());
        }
        let mut answers = FlightServiceClient::new(self.channel.clone())
            .do_put(request)
            .await?
            .into_inner();
        match answers.message().await?.as_ref().map(answer).transpose()? {
            Some(Some(Answer::Opened(opened))) => Ok(Call {
                data,
                answers,
                opened,
            }),
            _ => Err(IngestError::new(
                Code::FailedPrecondition,
                "the server did not answer the ingest call as a push stream",
            )),
        }
    }

    /// Opens the stream again after a failed call.
    async fn call_again(&self) -> Result<Call, IngestError> {
        let known = self.state.borrow().committed.is_some();
        let call = self
            .call(if known { Start::Resume } else { Start::New })
            .await?;
        let mut taken = Ok(());
        self.state
            .send_modify(|state| taken = state.go_on_after(call.opened.committed, &self.options));
        taken.map(|()| call)
    }

    /// Keeps a call open until the stream is closed and every batch is committed.
    async fn send_all(&self, first: Call) -> Result<(), IngestError> {
        let mut pause = FIRST_PAUSE;
        let mut failing_since = None;
        let mut committed = first.opened.committed;
        let mut call = Ok(first);
        loop {
            let ended = match call {
                Ok(call) => self.send(call).await,
                Err(error) => Err(error),
            };
            let (now_committed, idle, closing) = {
                let state = self.state.borrow();
                (state.committed, state.pending.is_empty(), state.closing)
            };
            let error = match ended {
                Ok(()) if idle && closing => return Ok(()),
                Ok(()) => IngestError::ended(),
                Err(error) => error,
            };
            if !error.can_try_again() {
                return Err(error);
            }
            if now_committed != committed {
                committed = now_committed;
                failing_since = None;
                pause = FIRST_PAUSE;
            }
            if idle {
                // Nothing is missing in the table: open again when there is something to send.
                let more = wait(&self.state, |state| {
                    let more = !state.pending.is_empty();
                    (more || state.closing).then_some(more)
                })
                .await;
                if !more {
                    return Ok(());
                }
                failing_since = None;
                pause = FIRST_PAUSE;
            } else {
                if failing_since.get_or_insert_with(Instant::now).elapsed()
                    > self.options.retry_timeout
                {
                    return Err(error);
                }
                sleep(jittered(pause)).await;
                pause = (pause * 2).min(LONGEST_PAUSE);
            }
            // A server that takes the call and never answers must not outlast the retry time.
            let left = failing_since.map_or(self.options.retry_timeout, |since: Instant| {
                self.options.retry_timeout.saturating_sub(since.elapsed())
            });
            call = match timeout(left, self.call_again()).await {
                Ok(call) => call,
                Err(_) => return Err(error),
            };
        }
    }

    /// Sends the pending batches over one call as they come, until the call ends.
    async fn send(&self, call: Call) -> Result<(), IngestError> {
        let Call {
            data,
            mut answers,
            opened,
        } = call;
        let read = async {
            while let Some(result) = answers.message().await? {
                if let Some(Answer::Committed(committed)) = answer(&result)? {
                    self.state
                        .send_modify(|state| state.advance(committed.offset));
                }
            }
            Ok(())
        };
        match select(pin!(read), pin!(self.write(data, opened.committed))).await {
            Either::Left((ended, _)) => ended,
            Either::Right((never, _)) => match never {},
        }
    }

    /// The sending half of a call. The reason of a failure comes with the end of the answers, so
    /// this only ever stops sending.
    async fn write(&self, data: mpsc::Sender<FlightData>, mut prev: Option<i64>) -> Infallible {
        'call: loop {
            let next = wait(&self.state, |state| {
                let sent = state
                    .pending
                    .partition_point(|item| Some(item.last) <= prev);
                let item = state.pending.get(sent).cloned();
                (item.is_some() || state.closing).then_some(item)
            })
            .await;
            let Some(item) = next else { break };
            let offsets = BatchOffsets {
                prev,
                last: item.last,
            }
            .encode_to_vec();
            let batch = item.messages.len().saturating_sub(1);
            for (at, message) in item.messages.iter().enumerate() {
                let mut message = message.clone();
                if at == batch {
                    message = message.with_app_metadata(offsets.clone());
                }
                if data.send(message).await.is_err() {
                    break 'call;
                }
            }
            prev = Some(item.last);
        }
        drop(data); // the client's end of the call: the server commits what it has staged
        pending().await
    }
}

/// What a message of the server says; `None` for an answer of a later version.
fn answer(result: &PutResult) -> Result<Option<Answer>, IngestError> {
    StreamAnswer::decode(result.app_metadata.as_ref())
        .map(|answer| answer.answer)
        .map_err(|error| {
            IngestError::new(
                Code::DataLoss,
                format!("the server's answer cannot be read: {error}"),
            )
        })
}

/// Between a half and the whole of `pause`, so that clients of a restarted server spread out.
fn jittered(pause: Duration) -> Duration {
    let mut random = [0_u8; 1];
    // Without a random number every client waits the shortest time.
    let _ = getrandom::fill(&mut random);
    pause.mul_f64(0.5 + f64::from(random[0]) / 512.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state(committed: Option<i64>, lasts: &[i64]) -> State {
        let item = |last: &i64| Item {
            messages: Arc::new([]),
            bytes: 10,
            last: *last,
        };
        State {
            pending: lasts.iter().map(item).collect(),
            pending_bytes: 10 * lasts.len(),
            committed,
            closing: false,
            done: false,
            failure: None,
        }
    }

    fn lasts(state: &State) -> Vec<i64> {
        state.pending.iter().map(|item| item.last).collect()
    }

    #[test]
    fn a_stream_opened_again_drops_what_the_table_holds() {
        let options = IngestOptions::new("t", "s");
        // The answer of the commit up to 7 was lost with the connection.
        let mut held = state(Some(3), &[5, 7, 9]);
        held.go_on_after(Some(7), &options)
            .expect("an offset of this stream");
        assert_eq!(
            (held.committed, lasts(&held), held.pending_bytes),
            (Some(7), vec![9], 10)
        );
        // Nothing landed.
        held.go_on_after(Some(7), &options)
            .expect("the same offset");
        assert_eq!(lasts(&held), [9]);
        // The first commit has not landed either.
        state(None, &[5])
            .go_on_after(None, &options)
            .expect("no offset yet");
    }

    #[test]
    fn an_offset_of_another_producer_ends_the_stream() {
        for held in [Some(6), Some(2), Some(11), None] {
            let error = state(Some(3), &[5, 7])
                .go_on_after(held, &IngestOptions::new("t", "s"))
                .expect_err("an offset this stream did not write");
            assert_eq!(
                error.error_class(),
                Some("KRISHIV_INGEST_FENCED"),
                "{held:?}"
            );
            assert!(!error.can_try_again());
        }
    }

    #[test]
    fn only_a_failure_that_can_pass_is_tried_again() {
        let failed = |code, class: Option<&str>, sql_state: Option<&str>| IngestError {
            code,
            message: String::new(),
            class: class.map(str::to_owned),
            sql_state: sql_state.map(str::to_owned),
        };
        for again in [
            failed(Code::Unavailable, None, None),
            failed(Code::Unknown, None, None),
            failed(
                Code::DeadlineExceeded,
                Some("KRISHIV_INGEST_IDLE"),
                Some("HY008"),
            ),
            failed(
                Code::ResourceExhausted,
                Some("KRISHIV_INGEST_LIMIT"),
                Some("53400"),
            ),
            failed(
                Code::FailedPrecondition,
                Some("KRISHIV_SERVER_DRAINING"),
                Some("08004"),
            ),
            failed(Code::Aborted, Some("ANY"), Some("40003")),
        ] {
            assert!(again.can_try_again(), "{again:?}");
        }
        for not_again in [
            failed(
                Code::FailedPrecondition,
                Some("KRISHIV_INGEST_FENCED"),
                Some("55000"),
            ),
            failed(Code::Internal, Some("INTERNAL_ERROR"), Some("XX000")),
            failed(Code::Unauthenticated, None, None),
            IngestError::ended(),
        ] {
            assert!(!not_again.can_try_again(), "{not_again:?}");
        }
    }

    #[test]
    fn a_token_is_not_printed() {
        let mut options = IngestOptions::new("t", "s");
        options.token = Some("secret".to_owned());
        assert!(!format!("{options:?}").contains("secret"));
    }
}
