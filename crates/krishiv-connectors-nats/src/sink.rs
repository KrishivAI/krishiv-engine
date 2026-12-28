// SPDX-License-Identifier: Apache-2.0
//! The `JetStream` sink: every row is one message, and the server confirms each.
//!
//! Delivery is at least once. A writer waits for the confirmation of every message before it reports an epoch as
//! prepared, and an epoch that runs again publishes its messages again. A message without a confirmation is sent again
//! with the same `Nats-Msg-Id`, which the stream drops if it has the first one and its `duplicate_window` is not over.

use std::collections::BTreeMap;
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryViewArray, ListArray, RecordBatch, StringViewArray, StructArray,
};
use arrow_schema::DataType;
use async_nats::jetstream::message::PublishMessage;
use async_nats::{HeaderMap, HeaderName, HeaderValue};
use bytes::Bytes;
use futures::future::{BoxFuture, ready};
use futures::stream::FuturesOrdered;
use futures::{FutureExt, StreamExt};
use krishiv_common::error::{KrishivError, KrishivNatsClientError};
use krishiv_exec::Result;
use krishiv_store::egress::EgressScope;
use krishiv_stream::context::StreamTaskContext;
use krishiv_stream::sink::{
    Delivery, PreparedTxn, StreamCommit, StreamCommitOutcome, StreamSink, StreamSinkWriter,
    TxnPayload,
};
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::{EpochId, QueryId, SinkId};
use tokio::time::Instant;

use crate::client::{NatsClient, Session, pause};
use crate::error::NatsFailure;
use crate::options::{SinkOptions, client_error, internal, is_subject};

/// A writer sends what it holds from this many messages on, or from [`FLUSH_BYTES`].
const FLUSH_RECORDS: usize = 2_000;
const FLUSH_BYTES: usize = 20 << 20;
/// The header by which a stream knows a message it already has.
const MESSAGE_ID: &str = "Nats-Msg-Id";

/// The NATS `JetStream` sink.
///
/// Rows have the column `value` (BINARY or STRING), and if wanted `subject` (STRING), used instead of the option
/// `subject`, `headers` (ARRAY<STRUCT<key STRING, value BINARY>>) and `id` (STRING), the message's `Nats-Msg-Id`. Names
/// ignore case; other columns are not written.
#[derive(Debug, Clone)]
pub struct NatsSink {
    sink_id: SinkId,
    shared: Arc<Shared>,
}

#[derive(Debug)]
struct Shared {
    client: NatsClient,
    options: SinkOptions,
}

impl NatsSink {
    /// A sink of `options` (names ignore case). It connects at the first write, and only to servers that `scope` allows.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` naming the option.
    pub fn try_new(
        sink_id: SinkId,
        options: &BTreeMap<String, String>,
        scope: EgressScope,
    ) -> Result<Self> {
        let options = SinkOptions::parse(options)?;
        let client = NatsClient::new(options.client.clone(), scope);
        Ok(Self {
            sink_id,
            shared: Arc::new(Shared { client, options }),
        })
    }

    fn task_writer(&self, generation: u32) -> NatsWriter {
        NatsWriter {
            sink_id: self.sink_id.clone(),
            shared: Arc::clone(&self.shared),
            generation,
            messages: Vec::new(),
            nonce: [nonce(), nonce()],
            made: 0,
            bytes: 0,
            unfinished: false,
        }
    }
}

impl StreamSink for NatsSink {
    fn delivery(&self) -> Delivery {
        Delivery::AtLeastOnceRow
    }

    fn writer(&self, ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>> {
        Ok(Box::new(self.task_writer(ctx.generation)))
    }

    fn commit(
        &self,
        _key: StreamCommit,
        _txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome>> {
        ready(Ok(StreamCommitOutcome::NoOp)).boxed()
    }

    fn recover<'a>(
        &'a self,
        _query_id: QueryId,
        _sink_id: &'a SinkId,
        _generation: u32,
        _committed_through: Option<EpochId>,
        _floor: Option<(u32, EpochId)>,
        _keep: &'a [PreparedTxn],
    ) -> BoxFuture<'a, Result<()>> {
        ready(Ok(())).boxed()
    }

    fn abort<'a>(
        &'a self,
        _query_id: QueryId,
        _sink_id: &'a SinkId,
        _txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<()>> {
        ready(Ok(())).boxed()
    }
}

/// One message as it is sent, and sent again.
struct Outgoing {
    subject: String,
    payload: Bytes,
    headers: HeaderMap,
    /// About the bytes it takes on the wire.
    size: usize,
}

fn nonce() -> u64 {
    // Every `RandomState` has its own random keys.
    RandomState::new().hash_one(0_u8)
}

struct NatsWriter {
    sink_id: SinkId,
    shared: Arc<Shared>,
    generation: u32,
    /// The messages held, in the order of their rows, and their size.
    messages: Vec<Outgoing>,
    bytes: usize,
    /// Random, so that no other writer makes the same ids. The epoch is not known before `prepare`, and an id without
    /// it could be that of an equal row of another epoch, which the server would then drop.
    nonce: [u64; 2],
    /// The number of ids made.
    made: u64,
    /// A call failed or was dropped half way, so rows it was given may not be written.
    unfinished: bool,
}

impl NatsWriter {
    /// Marks the writer unfinished until the call that starts now has succeeded.
    fn begin(&mut self) -> Result<()> {
        if std::mem::replace(&mut self.unfinished, true) {
            return Err(internal(
                "the NATS sink's writer was used again after a write that did not finish",
            ));
        }
        Ok(())
    }

    async fn add(&mut self, batch: &Batch) -> Result<()> {
        self.begin()?;
        if batch.num_rows() > 0 {
            if !matches!(batch.weights(), Weights::Const(1)) {
                return Err(internal("the NATS sink was given rows with weights"));
            }
            let columns = Columns::of(batch.data())?;
            for row in 0..batch.num_rows() {
                let [high, low] = self.nonce;
                let id = format!("{high:016x}{low:016x}-{}", self.made);
                self.made += 1;
                let message = columns.message(row, &self.shared.options, &id)?;
                self.bytes = self.bytes.saturating_add(message.size);
                self.messages.push(message);
                if self.messages.len() >= FLUSH_RECORDS || self.bytes >= FLUSH_BYTES {
                    self.flush().await?;
                }
            }
        }
        self.unfinished = false;
        Ok(())
    }

    async fn finish(&mut self, epoch: EpochId) -> Result<PreparedTxn> {
        self.begin()?;
        self.flush().await?;
        self.unfinished = false;
        Ok(PreparedTxn {
            sink_id: self.sink_id.clone(),
            epoch,
            generation: self.generation,
            format_version: 0,
            has_file_actions: false,
            payload: TxnPayload::None,
        })
    }

    /// Publishes all messages held, and waits until the server has them.
    async fn flush(&mut self) -> Result<()> {
        self.bytes = 0;
        let messages = std::mem::take(&mut self.messages);
        self.shared.send(messages).await
    }
}

impl StreamSinkWriter for NatsWriter {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        self.add(batch).boxed()
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        self.finish(epoch).boxed()
    }
}

impl Shared {
    /// Publishes `messages` in order. After a failure that can pass, those without a confirmation are sent again, so they
    /// can then be behind later ones.
    async fn send(&self, mut messages: Vec<Outgoing>) -> Result<()> {
        const WRITE: &str = "publish messages";
        let deadline = Instant::now() + self.options.delivery_timeout;
        let mut last = NatsFailure::Timeout;
        let mut attempt = 1_u32;
        while !messages.is_empty() {
            let Ok(session) = tokio::time::timeout_at(deadline, self.client.session()).await else {
                // Why the attempt before failed says more than that the time is up.
                return Err(client_error(WRITE, &last));
            };
            let error = match session {
                Err(error) => error,
                Ok(session) => {
                    let Some(error) = self.publish(&session, &mut messages, deadline).await else {
                        return Ok(());
                    };
                    self.client.failed(&session, &error).await;
                    error
                }
            };
            let pause = pause(attempt);
            if !error.is_transient() || Instant::now() + pause >= deadline {
                return Err(client_error(WRITE, &error));
            }
            tokio::time::sleep(pause).await;
            last = error;
            attempt = attempt.saturating_add(1);
        }
        Ok(())
    }

    /// Sends every message once and removes the confirmed ones. Returns the failure of the others: the first one that
    /// does not pass, if there is any.
    async fn publish(
        &self,
        session: &Session,
        messages: &mut Vec<Outgoing>,
        deadline: Instant,
    ) -> Option<NatsFailure> {
        let largest = session.client.server_info().max_payload;
        if messages.iter().any(|message| message.size > largest) {
            return Some(NatsFailure::too_large());
        }
        let limit = || deadline.min(Instant::now() + self.options.client.timeout);
        let mut failure: Option<NatsFailure> = None;
        let mut fail = |error: NatsFailure| {
            if failure
                .as_ref()
                .is_none_or(|f| f.is_transient() && !error.is_transient())
            {
                failure = Some(error);
            }
        };
        // Confirmations are read while sending: each unread one holds one of the context's permits, which all writers
        // share, so writers that only send could wait for each other until they time out.
        let mut waiting = FuturesOrdered::new();
        let mut answers = Vec::with_capacity(messages.len());
        for message in messages.iter() {
            let mut publish = PublishMessage::build()
                .payload(message.payload.clone())
                .headers(message.headers.clone());
            if let Some(stream) = &self.options.stream {
                publish = publish.expected_stream(stream);
            }
            let subject = message.subject.clone();
            let sent = session.jetstream.send_publish(subject, publish);
            let mut sent = std::pin::pin!(tokio::time::timeout_at(limit(), sent));
            let sent = loop {
                tokio::select! {
                    sent = &mut sent => break sent,
                    Some(answer) = waiting.next() => answers.push(answer),
                }
            };
            match sent {
                Ok(Ok(answer)) => waiting.push_back(answer.into_future()),
                Ok(Err(e)) => {
                    fail(NatsFailure::of(&e));
                    break;
                }
                Err(_) => {
                    fail(NatsFailure::Timeout);
                    break;
                }
            }
        }
        // One limit for the rest: the server answers in the order it was asked.
        let limit = limit();
        while !waiting.is_empty() {
            match tokio::time::timeout_at(limit, waiting.next()).await {
                Ok(answer) => answers.extend(answer),
                Err(_) => {
                    fail(NatsFailure::Timeout);
                    break;
                }
            }
        }
        let mut confirmed = Vec::with_capacity(messages.len());
        for answer in answers {
            confirmed.push(answer.is_ok());
            if let Err(e) = answer {
                fail(NatsFailure::of(&e));
            }
        }
        let mut confirmed = confirmed.into_iter();
        messages.retain(|_| !confirmed.next().unwrap_or(false));
        failure
    }
}

/// The columns the sink writes.
struct Columns {
    value: BinaryViewArray,
    subject: Option<StringViewArray>,
    headers: Option<Headers>,
    id: Option<StringViewArray>,
}

/// The column `headers`: each row's range of names and values.
struct Headers {
    rows: ListArray,
    items: StructArray,
    names: StringViewArray,
    values: BinaryViewArray,
}

impl Columns {
    fn of(batch: &RecordBatch) -> Result<Self> {
        let value = column(batch, "value")?;
        let value = value.ok_or_else(|| bad_rows("there is no column `value`"))?;
        let texts = |name| column(batch, name)?.map(|c| text(c, name)).transpose();
        Ok(Self {
            value: binary(value, "value")?,
            subject: texts("subject")?,
            headers: column(batch, "headers")?.map(Headers::of).transpose()?,
            id: texts("id")?,
        })
    }

    /// The message of one row; an error names the column and never what is in it. `id` is for a row that has none.
    fn message(&self, row: usize, options: &SinkOptions, id: &str) -> Result<Outgoing> {
        let subject = self.subject.as_ref().filter(|c| c.is_valid(row));
        let subject = match (subject, &options.subject) {
            (Some(column), _) => column.value(row),
            (None, Some(subject)) => subject.as_str(),
            (None, None) => {
                let reason = "a row has no `subject`, and the option `subject` is not set";
                return Err(bad_rows(reason));
            }
        };
        if !is_subject(subject, false) {
            let reason = "a value of the column `subject` is not a subject one can publish to";
            return Err(bad_rows(reason));
        }
        // NATS has no NULL, and an empty message is a value of its own.
        if self.value.is_null(row) {
            return Err(bad_rows("a `value` is NULL, which a message cannot be"));
        }
        let mut headers = HeaderMap::new();
        let mut size = self
            .headers
            .as_ref()
            .map_or(Ok(0), |h| h.add(row, &mut headers))?;
        let own = self.id.as_ref().filter(|c| c.is_valid(row));
        if own.is_some() || headers.get(MESSAGE_ID).is_none() {
            let id = own.map_or(id, |c| c.value(row));
            let value = id.parse::<HeaderValue>().ok().filter(|_| !id.is_empty());
            let value = value.ok_or_else(|| bad_rows("an `id` is empty or has a line break"))?;
            // The insert takes the place of every id the column `headers` added.
            let replaced: usize = headers
                .get_all(MESSAGE_ID)
                .map(|v| line(MESSAGE_ID, v.as_str().len()))
                .sum();
            headers.insert(MESSAGE_ID, value);
            size = size.saturating_sub(replaced);
            size += line(MESSAGE_ID, id.len());
        }
        let payload = Bytes::copy_from_slice(self.value.value(row));
        Ok(Outgoing {
            subject: subject.to_owned(),
            size: size
                .saturating_add(payload.len())
                .saturating_add(HEADER_FRAME),
            payload,
            headers,
        })
    }
}

/// The first and the last line of a message's headers: `NATS/1.0` and an empty one.
const HEADER_FRAME: usize = 12;

/// The size of a header's line.
fn line(name: &str, value: usize) -> usize {
    name.len().saturating_add(value).saturating_add(4)
}

impl Headers {
    fn of(column: &ArrayRef) -> Result<Self> {
        let bad =
            || bad_rows("the column `headers` is not an ARRAY<STRUCT<key STRING, value BINARY>>");
        let rows = column
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(bad)?;
        let items = rows.values().as_any().downcast_ref::<StructArray>();
        let items = items.ok_or_else(bad)?;
        let names = items.column_by_name("key").ok_or_else(bad)?;
        let values = items.column_by_name("value").ok_or_else(bad)?;
        Ok(Self {
            names: text(names, "headers.key")?,
            values: binary(values, "headers.value")?,
            items: items.clone(),
            rows: rows.clone(),
        })
    }

    /// Adds the headers of `row` to `map`, and returns their size.
    fn add(&self, row: usize, map: &mut HeaderMap) -> Result<usize> {
        let mut size = 0_usize;
        if self.rows.is_null(row) {
            return Ok(size);
        }
        let offsets = self.rows.value_offsets();
        let bound = |i: usize| offsets.get(i).and_then(|o| usize::try_from(*o).ok());
        let range = bound(row).zip(bound(row + 1));
        let (from, to) = range.ok_or_else(|| internal("a list of the NATS sink has no end"))?;
        for i in from..to {
            if self.items.is_null(i) || self.names.is_null(i) || self.values.is_null(i) {
                return Err(bad_rows("an element of the column `headers` holds a NULL"));
            }
            let name = self.names.value(i);
            // They tell the server to check, replace or expire messages, which a row's content is not to do.
            let prefix = name.get(..5).unwrap_or_default();
            if prefix.eq_ignore_ascii_case("nats-") && name != MESSAGE_ID {
                return Err(bad_rows(
                    "a header's name begins with `Nats-`; of those only `Nats-Msg-Id` can be written",
                ));
            }
            let parsed = name.parse::<HeaderName>().ok().filter(|_| !name.is_empty());
            let parsed = parsed.ok_or_else(|| bad_rows("the name of a header is not valid"))?;
            let content = std::str::from_utf8(self.values.value(i)).ok();
            let content = content.and_then(|c| c.parse::<HeaderValue>().ok());
            let content = content.ok_or_else(|| {
                bad_rows("the value of a header is not UTF-8 text or has a line break")
            })?;
            size = size.saturating_add(line(name, self.values.value(i).len()));
            map.append(parsed, content);
        }
        Ok(size)
    }
}

/// The column `name`: the one of exactly that name, else the only one that differs in case alone.
fn column<'a>(batch: &'a RecordBatch, name: &str) -> Result<Option<&'a ArrayRef>> {
    if let Some(column) = batch.column_by_name(name) {
        return Ok(Some(column));
    }
    let schema = batch.schema_ref();
    let mut found = schema
        .fields()
        .iter()
        .zip(batch.columns())
        .filter(|(field, _)| field.name().eq_ignore_ascii_case(name))
        .map(|(_, column)| column);
    match (found.next(), found.next()) {
        (Some(_), Some(_)) => Err(bad_rows(&format!(
            "more than one column is named `{name}` when case is ignored"
        ))),
        (first, _) => Ok(first),
    }
}

fn is_text(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => true,
        DataType::Dictionary(_, value) => is_text(value),
        _ => false,
    }
}

fn is_binary(data_type: &DataType) -> bool {
    match data_type {
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => true,
        DataType::Dictionary(_, value) => is_binary(value),
        _ => false,
    }
}

fn text(column: &ArrayRef, name: &str) -> Result<StringViewArray> {
    let cast = is_text(column.data_type())
        .then(|| arrow_cast::cast(column, &DataType::Utf8View).ok())
        .flatten();
    cast.as_ref()
        .and_then(|c| c.as_any().downcast_ref::<StringViewArray>())
        .cloned()
        .ok_or_else(|| bad_rows(&format!("the column `{name}` is not a STRING")))
}

fn binary(column: &ArrayRef, name: &str) -> Result<BinaryViewArray> {
    if is_text(column.data_type()) {
        return Ok(text(column, name)?.to_binary_view());
    }
    let cast = is_binary(column.data_type())
        .then(|| arrow_cast::cast(column, &DataType::BinaryView).ok())
        .flatten();
    cast.as_ref()
        .and_then(|c| c.as_any().downcast_ref::<BinaryViewArray>())
        .cloned()
        .ok_or_else(|| bad_rows(&format!("the column `{name}` is not BINARY or STRING")))
}

fn bad_rows(reason: &str) -> KrishivError {
    KrishivNatsClientError {
        operation: "turn rows into messages".to_owned(),
        reason: reason.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests;
