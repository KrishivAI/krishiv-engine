// SPDX-License-Identifier: Apache-2.0
//! The Pub/Sub sink: every row is one message.
//!
//! Delivery is at least once. A writer waits for the service's answer to every message before it reports an epoch as
//! prepared, and an epoch that runs again publishes its messages again. A request whose answer was lost is sent again
//! too, which can publish its messages twice: the service gives each copy its own message id.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, ListArray, RecordBatch, StringViewArray, StructArray,
};
use arrow_schema::DataType;
use bytes::Bytes;
use futures::future::{BoxFuture, ready};
use futures::{FutureExt as _, StreamExt as _, TryStreamExt as _, stream};
use krishiv_common::error::{KrishivError, KrishivPubsubClientError};
use krishiv_exec::Result;
use krishiv_store::egress::EgressScope;
use krishiv_stream::context::StreamTaskContext;
use krishiv_stream::sink::{
    Delivery, LeftStaged, PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome,
    StreamSink, StreamSinkWriter, TxnPayload,
};
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::{EpochId, QueryId, SinkId};
use prost::Message as _;

use crate::client::{Service, method};
use crate::error::PubsubError;
use crate::options::{Kind, SinkOptions, client_error, full_name, internal};
use crate::proto::{PublishRequest, PublishResponse, PubsubMessage};

/// A writer sends what it holds from this many messages on, or from [`FLUSH_BYTES`].
const FLUSH_MESSAGES: usize = 20_000;
const FLUSH_BYTES: usize = 20 << 20;
/// The most messages of one request.
const REQUEST_MESSAGES: usize = 1_000;
/// The service takes requests up to 10 MB; this leaves room for the topic's name.
const REQUEST_BYTES: usize = 9_999_000;
/// The tag and the length in front of a message in a request.
const FRAME: usize = 6;
/// This many requests are under way at once.
const REQUESTS: usize = 8;
/// The service's limits on attributes and ordering keys.
const ATTRIBUTES: usize = 100;
const LONGEST_KEY: usize = 256;
const LONGEST_TEXT: usize = 1_024;

/// The Pub/Sub sink.
///
/// Rows have the column `value` (BINARY or STRING) and, if wanted, `topic` (STRING), `orderingKey` (STRING) and
/// `headers` (ARRAY<STRUCT<key: STRING, value: BINARY>>). Names ignore case; other columns are not written. The option
/// `topic` wins over the column.
#[derive(Debug, Clone)]
pub struct PubsubSink {
    sink_id: SinkId,
    service: Arc<Service>,
    options: Arc<SinkOptions>,
}

impl PubsubSink {
    /// A sink with the options of `writeStream.format("pubsub")`.
    ///
    /// # Errors
    /// When an option is unknown, missing or not valid.
    pub fn try_new(
        sink_id: SinkId,
        options: &BTreeMap<String, String>,
        scope: EgressScope,
    ) -> Result<Self> {
        let options = SinkOptions::parse(options)?;
        Ok(Self {
            sink_id,
            service: Arc::new(Service::new(options.connection.clone(), scope)),
            options: Arc::new(options),
        })
    }

    fn task_writer(&self, generation: u32) -> PubsubWriter {
        PubsubWriter {
            sink: self.clone(),
            generation,
            waiting: BTreeMap::new(),
            messages: 0,
            bytes: 0,
            unfinished: false,
        }
    }

    /// Publishes requests one after the other.
    async fn publish(&self, requests: Vec<PublishRequest>) -> std::result::Result<(), PubsubError> {
        for request in requests {
            let topic = request.topic.clone();
            let sent = request.messages.len();
            let answer =
                self.service
                    .call_until_done(method::PUBLISH, ("topic", topic.as_str()), request);
            let answer: PublishResponse = answer.await?;
            if answer.message_ids.len() != sent {
                return Err(PubsubError::Protocol(
                    "a publish answer has another number of ids than the request had messages",
                ));
            }
        }
        Ok(())
    }
}

impl StreamSink for PubsubSink {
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
        _cleanup: StagedCleanup<'a>,
    ) -> BoxFuture<'a, Result<LeftStaged>> {
        ready(Ok(LeftStaged::default())).boxed()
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

#[derive(Debug)]
struct PubsubWriter {
    sink: PubsubSink,
    generation: u32,
    /// The messages that wait, by topic.
    waiting: BTreeMap<String, Vec<PubsubMessage>>,
    messages: usize,
    /// The size of the messages that wait.
    bytes: usize,
    /// A call failed or was dropped half way, so rows it was given may not be written.
    unfinished: bool,
}

impl PubsubWriter {
    /// Marks the writer unfinished until the call that starts now has succeeded.
    fn begin(&mut self) -> Result<()> {
        if std::mem::replace(&mut self.unfinished, true) {
            return Err(internal(
                "the Pub/Sub sink's writer was used again after a write that did not finish",
            ));
        }
        Ok(())
    }

    async fn add(&mut self, batch: &Batch) -> Result<()> {
        self.begin()?;
        if batch.num_rows() > 0 {
            if !matches!(batch.weights(), Weights::Const(1)) {
                return Err(internal("the Pub/Sub sink was given rows with weights"));
            }
            let options = Arc::clone(&self.sink.options);
            let columns = Columns::of(batch.data(), &options)?;
            for row in 0..batch.num_rows() {
                let topic = columns.topic(row, &options)?;
                let message = columns.message(row)?;
                self.bytes += message.encoded_len();
                self.messages += 1;
                match self.waiting.get_mut(topic.as_ref()) {
                    Some(waiting) => waiting.push(message),
                    None => {
                        self.waiting.insert(topic.into_owned(), vec![message]);
                    }
                }
                if self.messages >= FLUSH_MESSAGES || self.bytes >= FLUSH_BYTES {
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
            sink_id: self.sink.sink_id.clone(),
            epoch,
            generation: self.generation,
            format_version: 0,
            has_file_actions: false,
            payload: TxnPayload::None,
        })
    }

    /// Writes all messages held, and waits until the service has them.
    async fn flush(&mut self) -> Result<()> {
        self.messages = 0;
        self.bytes = 0;
        let mut chains = Vec::new();
        for (topic, messages) in std::mem::take(&mut self.waiting) {
            // A request holds the messages of one ordering key only.
            let mut keys: BTreeMap<String, Vec<PubsubMessage>> = BTreeMap::new();
            for message in messages {
                let key = message.ordering_key.clone();
                keys.entry(key).or_default().push(message);
            }
            for (key, messages) in keys {
                let requests = requests(&topic, messages);
                if key.is_empty() {
                    chains.extend(requests.into_iter().map(|request| vec![request]));
                } else {
                    // Messages with one ordering key are delivered in the order they were published in.
                    chains.push(requests);
                }
            }
        }
        let sink = &self.sink;
        let sent = stream::iter(chains)
            .map(|chain| sink.publish(chain))
            .buffer_unordered(REQUESTS)
            .try_collect::<()>();
        sent.await.map_err(|e| client_error("write messages", &e))
    }
}

/// Packs messages into requests that the service takes, in their order.
fn requests(topic: &str, messages: Vec<PubsubMessage>) -> Vec<PublishRequest> {
    let request = |messages| PublishRequest {
        topic: topic.to_owned(),
        messages,
    };
    let mut packed = Vec::new();
    let mut part = Vec::new();
    let mut bytes = 0;
    for message in messages {
        let size = message.encoded_len() + FRAME;
        if part.len() == REQUEST_MESSAGES || (!part.is_empty() && bytes + size > REQUEST_BYTES) {
            packed.push(request(std::mem::take(&mut part)));
            bytes = 0;
        }
        bytes += size;
        part.push(message);
    }
    if !part.is_empty() {
        packed.push(request(part));
    }
    packed
}

impl StreamSinkWriter for PubsubWriter {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        self.add(batch).boxed()
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        self.finish(epoch).boxed()
    }
}

struct Columns {
    value: BinaryViewArray,
    topic: Option<StringViewArray>,
    ordering_key: Option<StringViewArray>,
    headers: Option<Headers>,
}

struct Headers {
    lists: ListArray,
    pairs: StructArray,
    keys: StringViewArray,
    values: BinaryViewArray,
}

impl Columns {
    fn of(batch: &RecordBatch, options: &SinkOptions) -> Result<Self> {
        // An untyped NULL column has no values.
        let optional = |name| -> Result<_> {
            let column = column(batch, name)?;
            Ok(column.filter(|c| *c.data_type() != DataType::Null))
        };
        let value =
            column(batch, "value")?.ok_or_else(|| bad_rows("there is no column `value`"))?;
        let topic = if options.topic.is_none() {
            let missing = "there is no column `topic`, and the option `topic` is not set";
            let topic = column(batch, "topic")?.ok_or_else(|| bad_rows(missing))?;
            Some(text(topic, "topic")?)
        } else {
            None
        };
        let ordering_key = optional("orderingKey")?;
        Ok(Self {
            value: binary(value, "value")?,
            topic,
            ordering_key: ordering_key.map(|c| text(c, "orderingKey")).transpose()?,
            headers: optional("headers")?.map(Headers::of).transpose()?,
        })
    }

    /// The full name of a row's topic.
    fn topic<'a>(&self, row: usize, options: &'a SinkOptions) -> Result<Cow<'a, str>> {
        if let Some(topic) = &options.topic {
            return Ok(Cow::Borrowed(topic));
        }
        let topic = self.topic.as_ref().filter(|topic| topic.is_valid(row));
        let topic = topic.map(|topic| topic.value(row));
        let topic = topic.ok_or_else(|| bad_rows("a value of the column `topic` is NULL"))?;
        let topic = full_name(topic, Kind::Topic, options.project.as_deref());
        topic.map(Cow::Owned).ok_or_else(|| {
            bad_rows("a value of the column `topic` is not `projects/<project>/topics/<topic>`, nor a topic's id with the option `projectId` set")
        })
    }

    /// One row; an error names the column and never what is in it.
    fn message(&self, row: usize) -> Result<PubsubMessage> {
        if self.value.is_null(row) {
            return Err(bad_rows(
                "a value of the column `value` is NULL, which Pub/Sub cannot send",
            ));
        }
        let headers = self.headers.as_ref().map(|headers| headers.of_row(row));
        let attributes = headers.transpose()?.unwrap_or_default();
        let value = self.value.value(row);
        if value.is_empty() && attributes.is_empty() {
            return Err(bad_rows(
                "a value of the column `value` is empty and the row has no headers, which Pub/Sub refuses",
            ));
        }
        let key = self.ordering_key.as_ref().filter(|key| key.is_valid(row));
        let key = key.map_or("", |key| key.value(row));
        if key.len() > LONGEST_TEXT {
            return Err(bad_rows(
                "a value of the column `orderingKey` is longer than 1,024 bytes",
            ));
        }
        let message = PubsubMessage {
            data: Bytes::copy_from_slice(value),
            attributes,
            ordering_key: key.to_owned(),
            ..PubsubMessage::default()
        };
        if message.encoded_len() + FRAME > REQUEST_BYTES {
            return Err(bad_rows("a message is larger than 9,999,000 bytes"));
        }
        Ok(message)
    }
}

impl Headers {
    fn of(column: &ArrayRef) -> Result<Self> {
        let wrong =
            || bad_rows("the column `headers` is not an ARRAY<STRUCT<key: STRING, value: BINARY>>");
        let lists = column.as_list_opt::<i32>().ok_or_else(wrong)?;
        let pairs = lists.values().as_struct_opt().ok_or_else(wrong)?;
        let [keys, values] = pairs.columns() else {
            return Err(wrong());
        };
        Ok(Self {
            lists: lists.clone(),
            pairs: pairs.clone(),
            keys: text(keys, "headers").map_err(|_| wrong())?,
            values: binary(values, "headers").map_err(|_| wrong())?,
        })
    }

    fn of_row(&self, row: usize) -> Result<BTreeMap<String, String>> {
        if self.lists.is_null(row) {
            return Ok(BTreeMap::new());
        }
        let offsets = self.lists.value_offsets();
        let at = |index: usize| offsets.get(index).and_then(|o| usize::try_from(*o).ok());
        let range = at(row).unwrap_or(0)..at(row + 1).unwrap_or(0);
        if range.len() > ATTRIBUTES {
            return Err(bad_rows("a row has more than 100 headers"));
        }
        let mut attributes = BTreeMap::new();
        for i in range {
            // Checked for the rows read only: a slice keeps the values of the rows outside it.
            if self.pairs.is_null(i) {
                return Err(bad_rows("a header in the column `headers` is NULL"));
            }
            if self.keys.is_null(i) || self.values.is_null(i) {
                return Err(bad_rows("a key or a value in the column `headers` is NULL"));
            }
            let key = self.keys.value(i);
            let value = std::str::from_utf8(self.values.value(i)).map_err(|_| {
                bad_rows("a value in the column `headers` is not UTF-8, which Pub/Sub needs")
            })?;
            if key.is_empty() || key.len() > LONGEST_KEY || value.len() > LONGEST_TEXT {
                return Err(bad_rows(
                    "a key in the column `headers` is empty or longer than 256 bytes, or a value is longer than 1,024 bytes",
                ));
            }
            // Attributes are a map: one of the two values would be lost.
            if attributes
                .insert(key.to_owned(), value.to_owned())
                .is_some()
            {
                return Err(bad_rows(
                    "a row has the same key twice in the column `headers`",
                ));
            }
        }
        Ok(attributes)
    }
}

fn column<'a>(batch: &'a RecordBatch, name: &str) -> Result<Option<&'a ArrayRef>> {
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
    KrishivPubsubClientError {
        operation: "turn rows into messages".to_owned(),
        reason: reason.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests;
