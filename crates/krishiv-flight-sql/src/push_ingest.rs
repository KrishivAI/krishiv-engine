// SPDX-License-Identifier: Apache-2.0
//! Push ingest: `DoPut(krishiv.ingest.v1.OpenStream)` appends a client's record batches to a Delta
//! or Iceberg table, group by group, each group in one commit with the last offset of its rows
//! (`Session::open_push`); streams open on one table at the same time share a commit
//! (`PushIngest::join`). The wire format is `proto/krishiv/ingest/v1/ingest.proto`.
//!
//! The call reads the client's messages only while a group is open or one is waited for, and the
//! rows of a group go straight into the write, which spools them: HTTP/2 flow control holds a client
//! that sends faster than the table takes. A drain ends the open group, commits and answers it, and
//! then ends the call.

use std::collections::HashMap;
use std::pin::pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_flight::decode::{DecodedFlightData, DecodedPayload, FlightDataDecoder};
use arrow_flight::error::FlightError;
use arrow_flight::{FlightData, PutResult};
use arrow_schema::SchemaRef;
use futures::future::{Either, select};
use futures::stream::{self, Peekable, Stream};
use futures::{StreamExt as _, TryStreamExt as _};
use krishiv_common::error::{
    KrishivError, KrishivIngestConnectionLost, KrishivIngestIdle, KrishivIngestInvalidMessage,
    KrishivIngestLimit, KrishivIngestOffset, KrishivServerDraining, OperationCanceled,
};
use krishiv_connect_server::{Operation, SessionEntry, SessionOwner};
use krishiv_session::auth::Authenticated;
use krishiv_session::{PushClock, PushIngest, PushStart, PushTarget};
use prost::Message as _;
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};
use tokio::time::Instant;
use tonic::metadata::MetadataMap;
use tonic::{Code, Response, Status, Streaming};

use crate::call::{CallSession, draining};
use crate::cookies::{SessionCookie, session_cookie};
use crate::ingest::broken_stream;
use crate::ingest_proto::{
    Answer, BatchOffsets, Committed, OpenStream, Opened, Start, StreamAnswer,
};
use crate::server::FlightSqlServer;
use crate::statement::{OpGuard, op_failed};
use crate::status::flight_status;
use crate::update::DoPutStream;

/// The shortest wait before a commit a client may ask for: every commit adds a table version.
const MIN_LINGER: Duration = Duration::from_secs(1);

/// How soon a waiting stream sees a cancel or a drain.
const POLL: Duration = Duration::from_millis(250);

/// The limits of push ingest streams.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PushLimits {
    /// Open streams in one session.
    pub streams_per_session: usize,
    /// Open streams in the server.
    pub streams: usize,
    /// The longest wait before a commit when the client names none.
    pub linger: Duration,
    /// A group that reaches this many bytes is committed without waiting longer.
    pub commit_bytes: u64,
    /// The most bytes of a group of several batches; the server reads no further before it has
    /// committed them. One larger batch is a group of its own.
    pub staged_bytes: u64,
    /// A stream without a batch for this long is ended.
    pub idle_timeout: Duration,
}

impl Default for PushLimits {
    fn default() -> Self {
        Self {
            streams_per_session: 16,
            streams: 256,
            linger: Duration::from_secs(5),
            commit_bytes: 128 << 20,
            staged_bytes: 256 << 20,
            idle_timeout: Duration::from_secs(600),
        }
    }
}

/// The open push streams of every session.
#[derive(Debug, Default)]
pub(crate) struct PushSlots(Mutex<HashMap<(SessionOwner, String), usize>>);

impl PushSlots {
    /// Takes a slot for a stream of `session`.
    ///
    /// # Errors
    /// `KRISHIV_INGEST_LIMIT`.
    fn take(
        self: &Arc<Self>,
        session: (SessionOwner, String),
        limits: &PushLimits,
    ) -> Result<PushSlot, KrishivError> {
        let refused = |limit: usize, name: &str| KrishivIngestLimit {
            limit: limit.to_string(),
            limit_name: name.to_owned(),
        };
        let mut open = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if open.values().sum::<usize>() >= limits.streams {
            return Err(refused(limits.streams, "streams per server").into());
        }
        let mine = open.get(&session).copied().unwrap_or(0);
        if mine >= limits.streams_per_session {
            return Err(refused(limits.streams_per_session, "streams per session").into());
        }
        open.insert(session.clone(), mine + 1);
        drop(open);
        Ok(PushSlot {
            slots: Arc::clone(self),
            session,
        })
    }
}

/// One open stream; dropping it gives the slot back.
struct PushSlot {
    slots: Arc<PushSlots>,
    session: (SessionOwner, String),
}

impl Drop for PushSlot {
    fn drop(&mut self) {
        let mut open = self.slots.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(n) = open.get_mut(&self.session) {
            *n -= 1;
            if *n == 0 {
                open.remove(&self.session);
            }
        }
    }
}

/// The offsets of one stream: which batch is next, and which the table already holds.
#[derive(Debug)]
struct Offsets {
    stream: String,
    /// The table's offset when the stream was opened.
    committed: Option<i64>,
    /// The last offset accepted, or `committed`.
    seen: Option<i64>,
}

impl Offsets {
    fn new(stream: String, committed: Option<i64>) -> Self {
        Self {
            stream,
            committed,
            seen: committed,
        }
    }

    /// Whether the batch is new: `false` for one the table held when the stream was opened.
    ///
    /// # Errors
    /// `KRISHIV_INGEST_OFFSET` for a negative offset, a gap, an overlap or an empty range.
    fn accept(&mut self, batch: BatchOffsets) -> Result<bool, KrishivError> {
        let BatchOffsets { prev, last } = batch;
        let valid = last >= 0 && prev.is_none_or(|p| 0 <= p && p < last);
        if valid && self.committed.is_some_and(|held| last <= held) {
            return Ok(false);
        }
        if valid && prev == self.seen {
            self.seen = Some(last);
            return Ok(true);
        }
        let text =
            |offset: Option<i64>| offset.map_or_else(|| "none".to_owned(), |o| o.to_string());
        Err(KrishivIngestOffset {
            stream_id: self.stream.clone(),
            prev: text(prev),
            last: last.to_string(),
            seen: text(self.seen),
        }
        .into())
    }
}

/// A batch that was accepted.
struct Staged {
    batch: RecordBatch,
    last: i64,
    bytes: u64,
}

/// Whether `e` is a failure of the connection and not of what the client sent.
///
/// tonic keeps the HTTP/2 or I/O error as the source of a status it made of one. Its own complaints
/// about a message (too large, no protobuf, a bad frame) have no source.
fn connection_lost(e: &FlightError) -> bool {
    let FlightError::Tonic(status) = e else {
        return false;
    };
    std::error::Error::source(status.as_ref()).is_some()
        || matches!(
            status.code(),
            Code::Unavailable | Code::Unknown | Code::DeadlineExceeded | Code::Aborted
        )
}

/// The engine's error for a stream that `status` ended: the connection was `lost`, or the client
/// sent what the server cannot take. `None` for a client that went away, which cancelled the call.
fn cause_of_break(stream: &str, status: &Status, lost: bool) -> Option<KrishivError> {
    let (stream_id, reason) = (stream.to_owned(), status.message().to_owned());
    match status.code() {
        Code::Cancelled => None,
        _ if lost => Some(KrishivIngestConnectionLost { stream_id, reason }.into()),
        _ => Some(KrishivIngestInvalidMessage { stream_id, reason }.into()),
    }
}

/// What a wait for the next message found.
enum Wake {
    Message(Option<Result<DecodedFlightData, FlightError>>),
    Cancelled,
    Draining,
    Late,
}

/// What a read of the stream found.
enum Read {
    Batch(Staged),
    /// A batch the table already held.
    Dropped,
    /// No batch comes any more: [`Source::ended`] says why.
    Ended,
    /// The time was up.
    Late,
}

/// Why no more batches are read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    /// The client closed its side.
    Closed,
    /// The server drains.
    Draining,
}

/// The client's side of the call.
struct Source {
    messages: FlightDataDecoder,
    server: FlightSqlServer,
    op: Arc<Operation>,
    offsets: Offsets,
    limits: PushLimits,
    /// The first batch of the next group.
    held: Option<Staged>,
    ended: Option<End>,
    /// Why the group being appended was given up: what the client is told instead of the append's
    /// own error.
    failed: Option<Status>,
    /// The engine's form of the error that ends the stream, when there is one.
    cause: Option<KrishivError>,
}

impl Source {
    /// The next message, unless a cancel, a drain or `until` comes first.
    async fn wake(&mut self, until: Instant) -> Wake {
        let (op, server) = (Arc::clone(&self.op), self.server.clone());
        let stop = async move {
            loop {
                if op.is_cancelled() {
                    return Wake::Cancelled;
                }
                if server.draining() {
                    return Wake::Draining;
                }
                let now = Instant::now();
                if now >= until {
                    return Wake::Late;
                }
                tokio::time::sleep_until(until.min(now + POLL)).await;
            }
        };
        match select(pin!(stop), self.messages.next()).await {
            Either::Left((stopped, _)) => stopped,
            Either::Right((message, _)) => Wake::Message(message),
        }
    }

    fn idle_deadline(&self) -> Instant {
        Instant::now() + self.limits.idle_timeout
    }

    fn idle(&mut self) -> Status {
        let error: KrishivError = KrishivIngestIdle {
            stream_id: self.offsets.stream.clone(),
            timeout: format!("{:?}", self.limits.idle_timeout),
        }
        .into();
        let status = flight_status(&error);
        self.cause = Some(error);
        status
    }

    /// `status` ends the stream because of what the client sent; its message goes to
    /// `system.ingest_streams` too.
    fn invalid(&mut self, status: Status) -> Status {
        self.cause = cause_of_break(&self.offsets.stream, &status, false);
        status
    }

    /// The stream broke: its connection was lost, or its bytes are no message.
    fn broken(&mut self, e: FlightError) -> Status {
        let lost = connection_lost(&e);
        let status = broken_stream(e);
        self.cause = cause_of_break(&self.offsets.stream, &status, lost);
        status
    }

    /// The error that ended the stream, for its entry in `system.ingest_streams`.
    fn cause(&mut self) -> KrishivError {
        self.cause
            .take()
            .unwrap_or_else(|| OperationCanceled {}.into())
    }

    /// The schema message, which comes before every batch.
    async fn schema(&mut self) -> Result<SchemaRef, Status> {
        let until = self.idle_deadline();
        loop {
            match self.wake(until).await {
                Wake::Message(Some(Ok(message))) => match message.payload {
                    DecodedPayload::Schema(schema) => return Ok(schema),
                    DecodedPayload::None => {}
                    DecodedPayload::RecordBatch(_) => break,
                },
                Wake::Message(Some(Err(e))) => return Err(broken_stream(e)),
                Wake::Message(None) => break,
                Wake::Cancelled => return Err(cancelled()),
                Wake::Draining => return Err(draining()),
                Wake::Late => return Err(self.idle()),
            }
        }
        Err(Status::invalid_argument("the stream sent no Arrow schema"))
    }

    /// The next record batch.
    async fn read(&mut self, until: Instant) -> Result<Read, Status> {
        while self.ended.is_none() {
            let message = match self.wake(until).await {
                Wake::Message(Some(message)) => message.map_err(|e| self.broken(e))?,
                Wake::Message(None) => {
                    self.ended = Some(End::Closed);
                    break;
                }
                Wake::Draining => {
                    self.ended = Some(End::Draining);
                    break;
                }
                Wake::Cancelled => return Err(cancelled()),
                Wake::Late => return Ok(Read::Late),
            };
            let batch = match message.payload {
                DecodedPayload::None => continue,
                DecodedPayload::Schema(_) => {
                    return Err(self.invalid(Status::invalid_argument(
                        "the stream sent a second Arrow schema; open another stream for it",
                    )));
                }
                DecodedPayload::RecordBatch(batch) => batch,
            };
            // No bytes are a valid message too: `last` 0 without `prev`.
            let offsets = BatchOffsets::decode(message.inner.app_metadata).map_err(|e| {
                self.invalid(Status::invalid_argument(format!(
                    "the app_metadata of a record batch is no krishiv.ingest.v1.BatchOffsets ({e})"
                )))
            })?;
            if !self.offsets.accept(offsets).map_err(|e| {
                let status = flight_status(&e);
                self.cause = Some(e);
                status
            })? {
                return Ok(Read::Dropped);
            }
            let bytes = message.inner.data_body.len() + message.inner.data_header.len();
            return Ok(Read::Batch(Staged {
                batch,
                last: offsets.last,
                bytes: u64::try_from(bytes).unwrap_or(u64::MAX),
            }));
        }
        Ok(Read::Ended)
    }

    /// Waits for the first rows of a group; `false` when none come any more.
    async fn fill(&mut self) -> Result<bool, Status> {
        while self.held.is_none() {
            match self.read(self.idle_deadline()).await? {
                // A batch without rows moves the offset on; the next commit covers it.
                Read::Batch(staged) if staged.batch.num_rows() == 0 => {}
                Read::Batch(staged) => self.held = Some(staged),
                Read::Dropped => {}
                Read::Ended => return Ok(false),
                Read::Late => return Err(self.idle()),
            }
        }
        Ok(true)
    }

    /// The next batch of the group that holds `bytes` so far, until `clock` ends the commit.
    async fn next_of_group(
        &mut self,
        clock: &mut PushClock,
        bytes: &mut u64,
    ) -> Result<Option<(RecordBatch, i64)>, Status> {
        // The batch that began the group goes into it, however full the commit is by now.
        let staged = match self.held.take() {
            Some(staged) => staged,
            None => match self.read_until(clock).await? {
                Some(staged) => staged,
                None => return Ok(None),
            },
        };
        let total = bytes.saturating_add(staged.bytes);
        if *bytes > 0 && total > self.limits.staged_bytes && staged.batch.num_rows() > 0 {
            self.held = Some(staged);
            return Ok(None);
        }
        *bytes = total;
        clock.add(staged.bytes);
        Ok(Some((staged.batch, staged.last)))
    }

    /// The next batch, unless the commit is due first: another stream may move that time.
    async fn read_until(&mut self, clock: &mut PushClock) -> Result<Option<Staged>, Status> {
        while !clock.is_closed() {
            let until = Instant::from_std(clock.until());
            // Dropping the read loses nothing: it waits only for whole messages.
            let read = match select(pin!(self.read(until)), pin!(clock.changed())).await {
                Either::Left((read, _)) => read?,
                Either::Right(_) => continue,
            };
            match read {
                Read::Batch(staged) => return Ok(Some(staged)),
                Read::Dropped => {}
                Read::Ended | Read::Late => return Ok(None),
            }
        }
        Ok(None)
    }
}

fn cancelled() -> Status {
    flight_status(&OperationCanceled {}.into())
}

/// The batches of one group, up to the time `clock` tells.
fn group(
    source: OwnedMutexGuard<Source>,
    clock: PushClock,
) -> impl Stream<Item = Result<(RecordBatch, i64), KrishivError>> + Send + 'static {
    stream::unfold(Some((source, clock, 0_u64)), |state| async move {
        let (mut source, mut clock, mut bytes) = state?;
        match source.next_of_group(&mut clock, &mut bytes).await {
            Ok(Some(batch)) => Some((Ok(batch), Some((source, clock, bytes)))),
            Ok(None) => None,
            Err(status) => {
                source.failed = Some(status);
                Some((Err(source.cause()), None))
            }
        }
    })
}

/// An open push stream. The fields drop in this order: the operation ends before the session does.
struct Push {
    op: OpGuard,
    source: Arc<AsyncMutex<Source>>,
    ingest: PushIngest,
    linger: Duration,
    entry: Arc<SessionEntry>,
    _slot: PushSlot,
    _call: CallSession,
}

impl Push {
    /// Commits the next group; `None` when the client closed the stream and all is committed.
    async fn commit(&mut self) -> Result<Option<Committed>, Status> {
        // An idle stream holds no gate: `CloneSession` waits for groups only.
        let mut source = Arc::clone(&self.source).lock_owned().await;
        let taken_over = self.ingest.taken_over();
        let filled = match select(pin!(taken_over), pin!(source.fill())).await {
            Either::Left((e, _)) => return Err(op_failed(&self.op, &e)),
            Either::Right((filled, _)) => filled,
        };
        let ended = source.ended;
        match filled {
            Ok(true) => {}
            Ok(false) if ended == Some(End::Draining) => {
                self.ingest.fail(&KrishivServerDraining {}.into());
                self.op.fail();
                return Err(draining());
            }
            Ok(false) => {
                self.op.finish();
                return Ok(None);
            }
            Err(status) => {
                let cause = source.cause();
                self.ingest.fail(&cause);
                self.op.fail();
                return Err(status);
            }
        }
        let gate = self.entry.shared().await;
        let clock = self.ingest.join(self.linger, source.limits.commit_bytes);
        let batches = group(source, clock);
        let appended = self.ingest.append(batches).await;
        drop(gate);
        match appended {
            Ok(rows) => Ok(Some(Committed {
                offset: self.ingest.committed().unwrap_or_default(),
                rows,
            })),
            Err(e) => {
                let status = op_failed(&self.op, &e);
                let told = self.source.lock().await.failed.take();
                Err(told.unwrap_or(status))
            }
        }
    }

    /// `opened`, then every commit, then the error that ended the call if one did.
    fn answers(self, opened: Opened) -> DoPutStream {
        let commits = stream::unfold(Some(self), |push| async move {
            let mut push = push?;
            match push.commit().await {
                Ok(Some(committed)) => Some((Ok(answer(Answer::Committed(committed))), Some(push))),
                Ok(None) => None,
                Err(status) => Some((Err(status), None)),
            }
        });
        let opened = stream::once(std::future::ready(Ok(answer(Answer::Opened(opened)))));
        Box::pin(opened.chain(commits))
    }
}

fn answer(answer: Answer) -> PutResult {
    let answer = StreamAnswer {
        answer: Some(answer),
    };
    PutResult {
        app_metadata: answer.encode_to_vec().into(),
    }
}

/// What `open` asks for: the table, the start, and the linger within `limits`.
fn target_of(
    open: OpenStream,
    limits: &PushLimits,
) -> Result<(PushTarget, PushStart, Duration), Status> {
    let start = match Start::try_from(open.start) {
        Ok(Start::New) => PushStart::New,
        Ok(Start::Resume) => PushStart::Resume,
        _ => return Err(Status::invalid_argument("start is not specified")),
    };
    let named = |part: Option<String>| part.filter(|p| !p.is_empty());
    let (catalog, schema) = (named(open.catalog), named(open.schema));
    if catalog.is_some() && schema.is_none() {
        return Err(Status::invalid_argument("a catalog needs a schema"));
    }
    if open.table.is_empty() {
        return Err(Status::invalid_argument("table is not set"));
    }
    let linger = match open.linger_ms {
        None => limits.linger,
        Some(ms) => {
            let asked = Duration::from_millis(u64::from(ms));
            if asked < MIN_LINGER {
                return Err(Status::invalid_argument(format!(
                    "linger_ms is {ms}; the least is {}",
                    MIN_LINGER.as_millis()
                )));
            }
            asked
        }
    };
    let target = PushTarget {
        catalog,
        schema,
        table: open.table,
        stream: open.stream_id,
    };
    Ok((target, start, linger.min(limits.idle_timeout)))
}

fn millis(d: Duration) -> u32 {
    u32::try_from(d.as_millis()).unwrap_or(u32::MAX)
}

impl FlightSqlServer {
    /// `DoPut(krishiv.ingest.v1.OpenStream)`: answers `Opened` as soon as the schema has come.
    pub(crate) async fn open_push_stream(
        &self,
        open: OpenStream,
        data: Peekable<Streaming<FlightData>>,
        metadata: &MetadataMap,
        caller: &Authenticated,
    ) -> Result<Response<DoPutStream>, Status> {
        let limits = self.inner.config.push;
        let (target, start, linger) = target_of(open, &limits)?;
        let cookieless = matches!(session_cookie(metadata), SessionCookie::Absent);
        let mut call = self.call_session(metadata, caller).await?;
        let entry = Arc::clone(&call.entry);
        let slot = self
            .inner
            .pushes
            .take((call.owner.clone(), call.id.clone()), &limits)
            .map_err(|e| flight_status(&e))?;
        let op = OpGuard::register(
            &entry,
            &Arc::default(),
            &format!("push ingest into {}", target.table),
            self.inner.config.max_operations_per_session,
        )
        .map_err(|e| flight_status(&e))?;

        let data = data
            .try_filter(|d| std::future::ready(!d.data_header.is_empty()))
            .map_err(|s| FlightError::Tonic(Box::new(s)));
        let mut source = Source {
            messages: FlightDataDecoder::new(data),
            server: self.clone(),
            op: op.operation(),
            offsets: Offsets::new(target.stream.clone(), None),
            limits,
            held: None,
            ended: None,
            failed: None,
            cause: None,
        };
        let schema = source.schema().await.inspect_err(|_| op.fail())?;
        let stream = target.stream.clone();
        let gate = entry.shared().await;
        let ingest = entry.session().open_push(target, schema, start).await;
        drop(gate);
        let ingest = ingest.map_err(|e| op_failed(&op, &e))?;
        source.offsets = Offsets::new(stream, ingest.committed());

        let opened = Opened {
            committed: ingest.committed(),
            linger_ms: millis(linger),
            max_staged_bytes: limits.staged_bytes,
            idle_timeout_ms: millis(limits.idle_timeout),
        };
        let mut response = Response::new(Box::pin(stream::empty()) as DoPutStream);
        // A cookie-less stream leaves no session behind, as a bulk load does.
        if !cookieless {
            call.cookie_on(&mut response);
            call.kept();
        }
        let push = Push {
            op,
            source: Arc::new(AsyncMutex::new(source)),
            ingest,
            linger,
            entry,
            _slot: slot,
            _call: call,
        };
        Ok(response.map(|_| push.answers(opened)))
    }
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;

    use super::*;

    fn at(prev: Option<i64>, last: i64) -> BatchOffsets {
        BatchOffsets { prev, last }
    }

    #[test]
    fn a_new_stream_goes_on_without_a_gap() {
        let mut o = Offsets::new("s".to_owned(), None);
        assert!(o.accept(at(None, 0)).unwrap());
        assert!(o.accept(at(Some(0), 9)).unwrap());
        for bad in [
            at(None, 10),
            at(Some(8), 10),
            at(Some(10), 12),
            at(Some(9), 9),
            at(Some(9), 8),
            at(Some(-1), 10),
            at(Some(0), 9),
        ] {
            let e = o.accept(bad).unwrap_err();
            assert_eq!(e.error_class(), ErrorClass::KrishivIngestOffset, "{bad:?}");
        }
        assert!(o.accept(at(Some(9), 10)).unwrap());
        assert!(o.accept(at(None, -1)).is_err());
    }

    #[test]
    fn a_resumed_stream_drops_what_the_table_held() {
        let mut o = Offsets::new("s".to_owned(), Some(9));
        assert!(!o.accept(at(None, 4)).unwrap());
        assert!(!o.accept(at(Some(4), 9)).unwrap());
        // Half held: the batch cannot be split.
        assert!(o.accept(at(Some(4), 12)).is_err());
        assert!(o.accept(at(None, 12)).is_err());
        assert!(o.accept(at(Some(9), 12)).unwrap());
        // Accepted by this call, not held at its start: the client sent it twice.
        assert!(o.accept(at(Some(9), 12)).is_err());
    }

    #[test]
    fn a_lost_connection_is_not_a_bad_message() {
        let class = |e: FlightError| {
            let lost = connection_lost(&e);
            cause_of_break("s", &broken_stream(e), lost).map(|e| e.error_class())
        };
        let tonic = |status: Status| FlightError::Tonic(Box::new(status));
        let reset = || std::io::Error::from(std::io::ErrorKind::ConnectionReset);
        let mut internal = Status::internal("h2 protocol error");
        internal.set_source(Arc::new(reset()));
        for lost in [
            Status::unavailable("the peer is gone"),
            Status::from_error(Box::new(reset())),
            internal,
        ] {
            let found = class(tonic(lost.clone()));
            assert_eq!(
                found,
                Some(ErrorClass::KrishivIngestConnectionLost),
                "{lost:?}"
            );
        }
        for bad in [
            FlightError::DecodeError("no batch".to_owned()),
            tonic(Status::out_of_range("the message is too large")),
            tonic(Status::internal("failed to decode Protobuf message")),
        ] {
            assert_eq!(class(bad), Some(ErrorClass::KrishivIngestInvalidMessage));
        }
        assert_eq!(class(tonic(Status::cancelled("gone"))), None);
    }

    #[test]
    fn a_command_is_checked_before_anything_is_read() {
        let limits = PushLimits::default();
        let open = |start: Start, linger_ms| OpenStream {
            catalog: None,
            schema: None,
            table: "t".to_owned(),
            stream_id: "s".to_owned(),
            start: start as i32,
            linger_ms,
        };
        let linger = |ms| target_of(open(Start::New, ms), &limits).map(|(_, _, linger)| linger);
        assert_eq!(linger(None).unwrap(), Duration::from_secs(5));
        assert_eq!(linger(Some(1_000)).unwrap(), Duration::from_secs(1));
        assert_eq!(linger(Some(u32::MAX)).unwrap(), limits.idle_timeout);
        assert!(linger(Some(999)).is_err());
        assert!(target_of(open(Start::Unspecified, None), &limits).is_err());
        let mut catalog_only = open(Start::Resume, None);
        catalog_only.catalog = Some("c".to_owned());
        assert!(target_of(catalog_only, &limits).is_err());
    }
}
