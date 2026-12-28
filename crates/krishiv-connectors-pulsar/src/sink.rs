// SPDX-License-Identifier: Apache-2.0
//! The Pulsar sink: every row is one message.
//!
//! Delivery is at least once. A writer waits for the receipt of every message before it reports an epoch as prepared,
//! and an epoch that runs again writes its messages again. The messages of one task and partition are sent in order. After
//! a failure everything from the first message without a receipt on is sent again, so a reader can see a run of messages
//! twice, but never one of them only before an older one.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, ListArray, RecordBatch, StringViewArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, TimeUnit};
use bytes::{BufMut, Bytes, BytesMut};
use futures::future::{BoxFuture, ready};
use futures::{FutureExt, StreamExt, TryStreamExt};
use krishiv_common::error::{KrishivError, KrishivPulsarClientError};
use krishiv_exec::Result;
use krishiv_store::egress::EgressScope;
use krishiv_stream::context::StreamTaskContext;
use krishiv_stream::sink::{
    Delivery, PreparedTxn, StreamCommit, StreamCommitOutcome, StreamSink, StreamSinkWriter,
    TxnPayload,
};
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::{EpochId, QueryId, SinkId};
use prost::Message as _;
use tokio::time::{Instant, timeout_at};

use crate::client::{Client, Producer};
use crate::compression::{LARGEST, compress};
use crate::connect::pause;
use crate::connection::Receipt;
use crate::entries::now_ms;
use crate::error::PulsarError;
use crate::frame::{Entry, put_length};
use crate::message::encode_base64;
use crate::options::{SinkOptions, client_error, full_name, internal};
use crate::proto::{CompressionType, KeyValue, MessageMetadata, SingleMessageMetadata};
use crate::source::PARALLEL;

/// A writer sends what it holds from this many messages on, or from [`FLUSH_BYTES`].
const FLUSH_MESSAGES: usize = 20_000;
const FLUSH_BYTES: usize = 20 << 20;
/// The most messages and bytes of one batch, as in Pulsar's own clients.
const BATCH_MESSAGES: usize = 1_000;
const BATCH_BYTES: usize = 128 << 10;
/// Space kept free in an entry for the fields that are set when it is sent.
const MARGIN: usize = 1 << 10;

/// The Pulsar sink.
///
/// Rows have the column `value` (BINARY or STRING) and, if wanted, `key` (BINARY or STRING), `topic` (STRING),
/// `eventTimestamp` (TIMESTAMP) and `headers` (ARRAY<STRUCT<key: STRING, value: BINARY>>). Names ignore case; other
/// columns are not written.
#[derive(Debug, Clone)]
pub struct PulsarSink {
    sink_id: SinkId,
    client: Arc<Client>,
    options: Arc<SinkOptions>,
}

impl PulsarSink {
    /// A sink with the options of `writeStream.format("pulsar")`.
    ///
    /// # Errors
    /// When an option is unknown, missing or not valid.
    pub fn try_new(
        sink_id: SinkId,
        options: &BTreeMap<String, String>,
        scope: EgressScope,
    ) -> Result<Self> {
        let options = SinkOptions::parse(options)?;
        let client = Client::new(options.connection.clone(), scope)
            .map_err(|e| client_error("read the certificates", &e))?;
        Ok(Self {
            sink_id,
            client: Arc::new(client),
            options: Arc::new(options),
        })
    }

    fn task_writer(&self, generation: u32) -> PulsarWriter {
        PulsarWriter {
            sink: self.clone(),
            generation,
            topics: HashMap::new(),
            partitions: BTreeMap::new(),
            messages: 0,
            bytes: 0,
            unfinished: false,
        }
    }
}

impl StreamSink for PulsarSink {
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

/// A message to write.
#[derive(Debug, Clone, Default)]
struct Outgoing {
    key: Option<String>,
    /// `key` is the base64 form of a key that is BINARY.
    encoded_key: bool,
    value: Option<Bytes>,
    event_time: Option<u64>,
    headers: Vec<KeyValue>,
}

impl Outgoing {
    fn bytes(&self) -> usize {
        let headers = self.headers.iter().map(|h| h.key.len() + h.value.len() + 8);
        self.key.as_ref().map_or(0, String::len)
            + self.value.as_ref().map_or(0, Bytes::len)
            + headers.sum::<usize>()
            + 32
    }
}

/// Where the messages of one topic go.
#[derive(Debug)]
struct Topic {
    name: String,
    /// The number of partitions, asked again in each epoch; 0 for a topic that has none.
    partitions: Option<u32>,
    /// The partition of the next message without a key.
    turn: u32,
}

impl Topic {
    /// The partition of `key`, by the rule of Pulsar's Java client: messages of one key go where its messages go.
    fn split(&mut self, partitions: u32, key: Option<&str>) -> String {
        if partitions == 0 {
            return self.name.clone();
        }
        let partition = match key {
            Some(key) => java_hash(key) % partitions,
            None => {
                self.turn = self.turn.wrapping_add(1);
                self.turn % partitions
            }
        };
        format!("{}-partition-{partition}", self.name)
    }
}

/// `String.hashCode` without its sign.
fn java_hash(text: &str) -> u32 {
    let hash = text.encode_utf16().fold(0_u32, |hash, unit| {
        hash.wrapping_mul(31).wrapping_add(u32::from(unit))
    });
    hash & 0x7fff_ffff
}

/// What is written to one partition.
#[derive(Default)]
struct Partition {
    producer: Option<Producer>,
    sequence: u64,
    waiting: Vec<Outgoing>,
}

struct PulsarWriter {
    sink: PulsarSink,
    generation: u32,
    /// By the name in the rows.
    topics: HashMap<String, Topic>,
    partitions: BTreeMap<String, Partition>,
    /// The number and the size of the messages that wait.
    messages: usize,
    bytes: usize,
    /// A call failed or was dropped half way, so rows it was given may not be written.
    unfinished: bool,
}

impl PulsarWriter {
    /// Marks the writer unfinished until the call that starts now has succeeded.
    fn begin(&mut self) -> Result<()> {
        if std::mem::replace(&mut self.unfinished, true) {
            return Err(internal(
                "the Pulsar sink's writer was used again after a write that did not finish",
            ));
        }
        Ok(())
    }

    async fn add(&mut self, batch: &Batch) -> Result<()> {
        self.begin()?;
        if batch.num_rows() > 0 {
            if !matches!(batch.weights(), Weights::Const(1)) {
                return Err(internal("the Pulsar sink was given rows with weights"));
            }
            let options = Arc::clone(&self.sink.options);
            let columns = Columns::of(batch.data(), options.topic.is_none())?;
            for row in 0..batch.num_rows() {
                let topic = match &options.topic {
                    Some(topic) => topic,
                    None => columns.topic(row)?,
                };
                let message = columns.message(row)?;
                self.messages += 1;
                self.bytes += message.bytes();
                let split = self.split(topic, message.key.as_deref()).await?;
                let partition = self.partitions.entry(split).or_default();
                partition.waiting.push(message);
                if self.messages >= FLUSH_MESSAGES || self.bytes >= FLUSH_BYTES {
                    self.flush().await?;
                }
            }
        }
        self.unfinished = false;
        Ok(())
    }

    /// The partition for a message with `key` in `topic`.
    async fn split(&mut self, topic: &str, key: Option<&str>) -> Result<String> {
        if !self.topics.contains_key(topic) {
            let name = full_name(topic).ok_or_else(|| {
                bad_rows("a value of the column `topic` is not the name of a persistent topic")
            })?;
            let new = Topic {
                name,
                partitions: None,
                // Not every task starts with the same partition.
                turn: (crate::connect::random() >> 33) as u32,
            };
            self.topics.insert(topic.to_owned(), new);
        }
        let topic = self.topics.get_mut(topic);
        let topic = topic.ok_or_else(|| internal("the Pulsar sink lost a topic"))?;
        let partitions = match topic.partitions {
            Some(partitions) => partitions,
            None => {
                let found = self.sink.client.partitions(&topic.name, true).await;
                let found = found.map_err(|e| client_error("find the partitions", &e))?;
                *topic.partitions.insert(found)
            }
        };
        Ok(topic.split(partitions, key))
    }

    async fn finish(&mut self, epoch: EpochId) -> Result<PreparedTxn> {
        self.begin()?;
        self.flush().await?;
        for topic in self.topics.values_mut() {
            topic.partitions = None;
        }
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

    /// Writes all messages held, and waits until the brokers have them.
    async fn flush(&mut self) -> Result<()> {
        self.messages = 0;
        self.bytes = 0;
        let (client, options) = (&self.sink.client, &self.sink.options);
        let mut writes = Vec::new();
        for (split, partition) in &mut self.partitions {
            if !partition.waiting.is_empty() {
                writes.push(partition.write(client, options, split).boxed());
            }
        }
        futures::stream::iter(writes)
            .buffer_unordered(PARALLEL)
            .try_collect::<()>()
            .await
    }
}

impl StreamSinkWriter for PulsarWriter {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        self.add(batch).boxed()
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        self.finish(epoch).boxed()
    }
}

impl Partition {
    /// Writes the messages that wait. Each has the delivery timeout from when the one before it was stored.
    async fn write(&mut self, client: &Client, options: &SinkOptions, split: &str) -> Result<()> {
        let messages = std::mem::take(&mut self.waiting);
        let mut waiting = Some(messages);
        let mut parcels = VecDeque::new();
        let mut deadline = Instant::now() + options.delivery_timeout;
        let mut last = PulsarError::Timeout;
        let mut attempt = 1;
        loop {
            let before = parcels.len();
            let opened = timeout_at(deadline, self.open(client, options, split)).await;
            let error = match opened {
                // Why the attempt before failed says more than that the time is up.
                Err(_) => return Err(client_error(WRITE, &last)),
                Ok(Err(error)) => error,
                Ok(Ok(mut producer)) => {
                    if let Some(messages) = waiting.take() {
                        parcels = pack(messages, options, producer.max_message())?;
                    }
                    let written = self.send(
                        &mut producer,
                        &mut parcels,
                        &mut deadline,
                        options.delivery_timeout,
                    );
                    match written.await {
                        Ok(()) => {
                            self.producer = Some(producer);
                            return Ok(());
                        }
                        Err(error) => error,
                    }
                }
            };
            if parcels.len() < before {
                attempt = 1;
            }
            let pause = pause(attempt);
            if !error.is_transient() || Instant::now() + pause >= deadline {
                return Err(client_error(WRITE, &error));
            }
            tokio::time::sleep(pause).await;
            last = error;
            attempt = attempt.saturating_add(1);
        }
    }

    async fn open(
        &mut self,
        client: &Client,
        options: &SinkOptions,
        split: &str,
    ) -> Result<Producer, PulsarError> {
        match self.producer.take() {
            Some(producer) if !producer.is_closed() => Ok(producer),
            _ => client.produce(split, options.schema.as_ref()).await,
        }
    }

    /// Sends `parcels` and takes away each one that the broker has stored.
    async fn send(
        &mut self,
        producer: &mut Producer,
        parcels: &mut VecDeque<Parcel>,
        deadline: &mut Instant,
        timeout: Duration,
    ) -> Result<(), PulsarError> {
        // The sequence id of each parcel sent, and how many of its entries have no receipt yet.
        let mut sent = VecDeque::with_capacity(parcels.len());
        for parcel in &*parcels {
            let id = self.sequence;
            self.sequence += 1;
            for entry in &parcel.entries {
                let mut entry = entry.clone();
                entry.metadata.producer_name.clone_from(&producer.name);
                entry.metadata.sequence_id = id;
                entry.metadata.publish_time = now_ms();
                entry
                    .metadata
                    .schema_version
                    .clone_from(&producer.schema_version);
                producer.send(entry, parcel.messages, parcel.entries.len() > 1)?;
            }
            sent.push_back((id, parcel.entries.len()));
        }
        while let Some((id, entries)) = sent.front_mut() {
            let receipt = timeout_at(*deadline, producer.receipt()).await;
            match receipt.map_err(|_| PulsarError::Timeout)? {
                Receipt::Stored(stored) if stored == *id => {
                    *entries -= 1;
                    if *entries == 0 {
                        sent.pop_front();
                        parcels.pop_front();
                        *deadline = Instant::now() + timeout;
                    }
                }
                // The receipts come in the order of the entries, so this one is of no use.
                Receipt::Stored(_) | Receipt::Closed => return Err(PulsarError::Closed),
                Receipt::Refused(error) => return Err(error),
            }
        }
        Ok(())
    }
}

const WRITE: &str = "write messages";

/// What is sent again as a whole: a batch, or all chunks of one message.
#[derive(Debug)]
struct Parcel {
    entries: Vec<Entry>,
    messages: u32,
}

/// `messages` in entries that the broker takes, in order.
fn pack(
    messages: Vec<Outgoing>,
    options: &SinkOptions,
    max_message: usize,
) -> Result<VecDeque<Parcel>> {
    let limit = BATCH_BYTES.min(max_message / 2);
    let mut parcels = VecDeque::new();
    let mut batch = Vec::new();
    let mut bytes = 0;
    for message in messages {
        let more = message.bytes();
        if batch.len() == BATCH_MESSAGES || (!batch.is_empty() && bytes + more > limit) {
            parcels.push_back(parcel(std::mem::take(&mut batch), options, max_message)?);
            bytes = 0;
        }
        bytes += more;
        batch.push(message);
    }
    if !batch.is_empty() {
        parcels.push_back(parcel(batch, options, max_message)?);
    }
    Ok(parcels)
}

fn parcel(mut batch: Vec<Outgoing>, options: &SinkOptions, max_message: usize) -> Result<Parcel> {
    let messages = u32::try_from(batch.len()).unwrap_or(u32::MAX);
    let mut metadata = MessageMetadata::default();
    let payload = if batch.len() == 1 {
        let message = batch.pop().unwrap_or_default();
        metadata.partition_key_b64_encoded = message.key.is_some().then_some(message.encoded_key);
        metadata.partition_key = message.key;
        metadata.event_time = message.event_time;
        metadata.properties = message.headers;
        metadata.null_value = message.value.is_none().then_some(true);
        message.value.unwrap_or_default()
    } else {
        metadata.num_messages_in_batch = i32::try_from(messages).ok();
        together(batch)
    };
    if payload.len() > LARGEST {
        return Err(bad_rows("a message has more than 256 MiB"));
    }
    if options.compression != CompressionType::None {
        metadata.compression = Some(options.compression as i32);
        metadata.uncompressed_size = u32::try_from(payload.len()).ok();
    }
    let payload = compress(options.compression, payload)
        .map_err(|e| client_error("compress messages", &e))?;
    let room = max_message.saturating_sub(metadata.encoded_len() + MARGIN);
    if payload.len() <= room {
        let entries = vec![Entry { metadata, payload }];
        return Ok(Parcel { entries, messages });
    }
    let size = payload.len();
    if room == 0 {
        return Err(bad_rows(&format!(
            "the key and the headers of a message are too large; the broker takes {max_message} bytes"
        )));
    }
    if !options.chunking {
        return Err(bad_rows(&format!(
            "a message has {size} bytes, and the broker takes {max_message} with key and headers; with the option \
             `chunking` = `true` it is written in chunks"
        )));
    }
    let too_large = || bad_rows("a message has too many bytes for chunks");
    metadata.uuid = Some(format!("krishiv-{:016x}", crate::connect::random()));
    metadata.num_chunks_from_msg =
        Some(i32::try_from(size.div_ceil(room)).map_err(|_| too_large())?);
    metadata.total_chunk_msg_size = Some(i32::try_from(size).map_err(|_| too_large())?);
    let mut entries = Vec::new();
    let mut rest = payload;
    for chunk in 0.. {
        if rest.is_empty() {
            break;
        }
        let mut metadata = metadata.clone();
        metadata.chunk_id = Some(chunk);
        let payload = rest.split_to(room.min(rest.len()));
        entries.push(Entry { metadata, payload });
    }
    Ok(Parcel { entries, messages })
}

/// The payload of a batch.
fn together(batch: Vec<Outgoing>) -> Bytes {
    let mut payload = BytesMut::with_capacity(batch.iter().map(|m| m.bytes() + 32).sum());
    for message in batch {
        let null_value = message.value.is_none().then_some(true);
        let value = message.value.unwrap_or_default();
        let metadata = SingleMessageMetadata {
            null_value,
            properties: message.headers,
            partition_key_b64_encoded: message.key.is_some().then_some(message.encoded_key),
            partition_key: message.key,
            payload_size: i32::try_from(value.len()).unwrap_or(i32::MAX),
            event_time: message.event_time,
            ..SingleMessageMetadata::default()
        };
        put_length(&mut payload, metadata.encoded_len());
        payload.put(metadata.encode_to_vec().as_slice());
        payload.put(value);
    }
    payload.freeze()
}

/// The columns the sink writes.
struct Columns {
    value: BinaryViewArray,
    key: Option<Key>,
    topic: Option<StringViewArray>,
    event_time: Option<TimestampMicrosecondArray>,
    headers: Option<Headers>,
}

enum Key {
    Text(StringViewArray),
    Binary(BinaryViewArray),
}

struct Headers {
    lists: ListArray,
    keys: StringViewArray,
    values: BinaryViewArray,
}

impl Columns {
    fn of(batch: &RecordBatch, by_row: bool) -> Result<Self> {
        // An untyped NULL column has no values.
        let optional = |name| -> Result<_> {
            let column = column(batch, name)?;
            Ok(column.filter(|c| *c.data_type() != DataType::Null))
        };
        let value =
            column(batch, "value")?.ok_or_else(|| bad_rows("there is no column `value`"))?;
        let topic = if by_row {
            let missing = "there is no column `topic`, and the option `topic` is not set";
            let topic = column(batch, "topic")?.ok_or_else(|| bad_rows(missing))?;
            Some(text(topic, "topic")?)
        } else {
            None
        };
        let key = match optional("key")? {
            Some(c) if is_text(c.data_type()) => Some(Key::Text(text(c, "key")?)),
            Some(c) => Some(Key::Binary(binary(c, "key")?)),
            None => None,
        };
        Ok(Self {
            value: binary(value, "value")?,
            key,
            topic,
            event_time: optional("eventTimestamp")?.map(timestamp).transpose()?,
            headers: optional("headers")?.map(Headers::of).transpose()?,
        })
    }

    fn topic(&self, row: usize) -> Result<&str> {
        let topic = self.topic.as_ref().filter(|topic| topic.is_valid(row));
        let topic = topic.map(|topic| topic.value(row));
        topic.ok_or_else(|| bad_rows("a value of the column `topic` is NULL"))
    }

    /// One row; an error names the column and never what is in it.
    fn message(&self, row: usize) -> Result<Outgoing> {
        let (key, encoded_key) = match &self.key {
            Some(Key::Text(keys)) if keys.is_valid(row) => {
                (Some(keys.value(row).to_owned()), false)
            }
            Some(Key::Binary(keys)) if keys.is_valid(row) => {
                (Some(encode_base64(keys.value(row))), true)
            }
            _ => (None, false),
        };
        let event_time = self.event_time.as_ref().filter(|times| times.is_valid(row));
        let event_time = event_time
            .map(|times| u64::try_from(times.value(row).div_euclid(1_000)))
            .transpose()
            .map_err(|_| bad_rows("a value of the column `eventTimestamp` is before 1970"))?;
        let value = self.value.is_valid(row).then(|| self.value.value(row));
        if value.is_some_and(|value| value.len() > LARGEST) {
            return Err(bad_rows("a message has more than 256 MiB"));
        }
        let headers = self.headers.as_ref().map(|headers| headers.of_row(row));
        Ok(Outgoing {
            key,
            encoded_key,
            value: value.map(Bytes::copy_from_slice),
            event_time,
            headers: headers.transpose()?.unwrap_or_default(),
        })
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
        if pairs.null_count() > 0 {
            return Err(bad_rows("a header in the column `headers` is NULL"));
        }
        Ok(Self {
            lists: lists.clone(),
            keys: text(keys, "headers").map_err(|_| wrong())?,
            values: binary(values, "headers").map_err(|_| wrong())?,
        })
    }

    fn of_row(&self, row: usize) -> Result<Vec<KeyValue>> {
        if self.lists.is_null(row) {
            return Ok(Vec::new());
        }
        let offsets = self.lists.value_offsets();
        let at = |index: usize| offsets.get(index).and_then(|o| usize::try_from(*o).ok());
        let range = at(row).unwrap_or(0)..at(row + 1).unwrap_or(0);
        let headers = range.map(|i| {
            if self.keys.is_null(i) || self.values.is_null(i) {
                return Err(bad_rows("a key or a value in the column `headers` is NULL"));
            }
            let value = std::str::from_utf8(self.values.value(i));
            let value = value.map_err(|_| {
                bad_rows("a value in the column `headers` is not UTF-8, which Pulsar needs")
            })?;
            Ok(KeyValue {
                key: self.keys.value(i).to_owned(),
                value: value.to_owned(),
            })
        });
        headers.collect()
    }
}

fn timestamp(column: &ArrayRef) -> Result<TimestampMicrosecondArray> {
    let wrong = || bad_rows("the column `eventTimestamp` is not a TIMESTAMP");
    let DataType::Timestamp(_, zone) = column.data_type() else {
        return Err(wrong());
    };
    let micros = DataType::Timestamp(TimeUnit::Microsecond, zone.clone());
    let cast = arrow_cast::cast(column, &micros).map_err(|_| wrong())?;
    let times = cast.as_primitive_opt::<TimestampMicrosecondType>();
    times.cloned().ok_or_else(wrong)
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
    KrishivPulsarClientError {
        operation: "turn rows into messages".to_owned(),
        reason: reason.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests;
