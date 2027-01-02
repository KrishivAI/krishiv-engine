// SPDX-License-Identifier: Apache-2.0
//! The MQTT sink: every row is one message.
//!
//! Delivery is at least once. A writer waits for the acknowledgement of every message (PUBACK for QoS 1, PUBCOMP for
//! QoS 2) before it reports an epoch as prepared, and an epoch that runs again publishes its messages again. A message
//! whose acknowledgement was lost with the connection is published again too: the session is not kept, so QoS 2 is
//! exactly once only between this writer and the broker, while one connection lasts.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, ListArray, RecordBatch, StringViewArray, StructArray,
};
use arrow_schema::DataType;
use bytes::Bytes;
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::{KrishivError, KrishivMqttClientError};
use krishiv_exec::Result;
use krishiv_store::egress::EgressScope;
use krishiv_stream::context::StreamTaskContext;
use krishiv_stream::sink::{
    Delivery, LeftStaged, PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome,
    StreamSink, StreamSinkWriter, TxnPayload,
};
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::{EpochId, QueryId, SinkId};

use crate::client::{Broker, Publisher};
use crate::connect::random;
use crate::options::{SinkOptions, client_error, internal, is_topic};
use crate::packet::{Properties, Publish, Version};

/// A writer sends what it holds from this many messages on, or from [`FLUSH_BYTES`].
const FLUSH_MESSAGES: usize = 20_000;
const FLUSH_BYTES: usize = 20 << 20;
/// The longest packet of MQTT is 256 MB; this leaves room for the topic and the properties.
const LARGEST: usize = 255 << 20;
/// The longest string of MQTT.
const LONGEST_TEXT: usize = u16::MAX as usize;

/// The MQTT sink.
///
/// Rows have the column `value` (BINARY or STRING) and, if wanted, `topic` (STRING), `contentType` (STRING) and
/// `headers` (ARRAY<STRUCT<key: STRING, value: BINARY>>). Names ignore case; other columns are not written. The option
/// `topic` wins over the column.
#[derive(Debug, Clone)]
pub struct MqttSink {
    sink_id: SinkId,
    broker: Arc<Broker>,
    options: Arc<SinkOptions>,
}

impl MqttSink {
    /// A sink with the options of `writeStream.format("mqtt")`.
    ///
    /// # Errors
    /// When an option is unknown, missing or not valid.
    pub fn try_new(
        sink_id: SinkId,
        options: &BTreeMap<String, String>,
        scope: EgressScope,
    ) -> Result<Self> {
        let options = SinkOptions::parse(options)?;
        let broker = Broker::try_new(options.connection.clone(), scope)
            .map_err(|e| client_error("read the certificates", &e))?;
        Ok(Self {
            sink_id,
            broker: Arc::new(broker),
            options: Arc::new(options),
        })
    }

    fn task_writer(&self, generation: u32) -> MqttWriter {
        // Never the same id twice: a broker ends the older of two connections with one id.
        let client_id = format!("krishiv-sink-{:016x}", random());
        MqttWriter {
            sink: self.clone(),
            generation,
            publisher: Publisher::new(Arc::clone(&self.broker), client_id),
            waiting: Vec::new(),
            bytes: 0,
            unfinished: false,
        }
    }
}

impl StreamSink for MqttSink {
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
struct MqttWriter {
    sink: MqttSink,
    generation: u32,
    publisher: Publisher,
    waiting: Vec<Publish>,
    /// The size of the messages that wait.
    bytes: usize,
    /// A call failed or was dropped half way, so rows it was given may not be written.
    unfinished: bool,
}

impl MqttWriter {
    /// Marks the writer unfinished until the call that starts now has succeeded.
    fn begin(&mut self) -> Result<()> {
        if std::mem::replace(&mut self.unfinished, true) {
            return Err(internal(
                "the MQTT sink's writer was used again after a write that did not finish",
            ));
        }
        Ok(())
    }

    async fn add(&mut self, batch: &Batch) -> Result<()> {
        self.begin()?;
        if batch.num_rows() > 0 {
            if !matches!(batch.weights(), Weights::Const(1)) {
                return Err(internal("the MQTT sink was given rows with weights"));
            }
            let options = Arc::clone(&self.sink.options);
            let columns = Columns::of(batch.data(), &options)?;
            for row in 0..batch.num_rows() {
                let message = columns.message(row, &options)?;
                self.bytes += held(&message);
                self.waiting.push(message);
                if self.waiting.len() >= FLUSH_MESSAGES || self.bytes >= FLUSH_BYTES {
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
        // The next epoch can be hours away, and the connection has no keep-alive.
        self.publisher.close().await;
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

    /// Writes all messages held, and waits until the broker has them.
    async fn flush(&mut self) -> Result<()> {
        let sent = self.publisher.send(&self.waiting).await;
        sent.map_err(|e| client_error("write messages", &e))?;
        self.waiting.clear();
        self.bytes = 0;
        Ok(())
    }
}

impl StreamSinkWriter for MqttWriter {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        self.add(batch).boxed()
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        self.finish(epoch).boxed()
    }
}

/// The memory a message that waits holds besides itself.
fn held(message: &Publish) -> usize {
    let properties = &message.properties;
    let content_type = properties.content_type.as_ref().map_or(0, String::len);
    let headers: usize = properties
        .user
        .iter()
        .map(|(key, value)| size_of::<(String, String)>() + key.len() + value.len())
        .sum();
    message.topic.len() + message.payload.len() + content_type + headers
}

struct Columns {
    value: BinaryViewArray,
    topic: Option<StringViewArray>,
    content_type: Option<StringViewArray>,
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
        let content_type = optional("contentType")?;
        Ok(Self {
            value: binary(value, "value")?,
            topic,
            content_type: content_type.map(|c| text(c, "contentType")).transpose()?,
            headers: optional("headers")?.map(Headers::of).transpose()?,
        })
    }

    fn topic(&self, row: usize) -> Result<&str> {
        let topic = self.topic.as_ref().filter(|topic| topic.is_valid(row));
        let topic = topic.map(|topic| topic.value(row));
        let topic = topic.ok_or_else(|| bad_rows("a value of the column `topic` is NULL"))?;
        if !is_topic(topic) {
            return Err(bad_rows(
                "a value of the column `topic` is not a topic: it is empty, too long, or has `+`, `#` or a NUL",
            ));
        }
        Ok(topic)
    }

    /// One row; an error names the column and never what is in it.
    fn message(&self, row: usize, options: &SinkOptions) -> Result<Publish> {
        if self.value.is_null(row) {
            // An empty message is not the same: with `retain` it deletes the message the broker kept.
            return Err(bad_rows(
                "a value of the column `value` is NULL, which MQTT cannot send",
            ));
        }
        let value = self.value.value(row);
        if value.len() > LARGEST {
            return Err(bad_rows("a message has more than 255 MiB"));
        }
        let topic = match &options.topic {
            Some(topic) => topic,
            None => self.topic(row)?,
        };
        let content_type = self.content_type.as_ref().filter(|c| c.is_valid(row));
        let content_type = content_type.map(|c| c.value(row).to_owned());
        if content_type.as_ref().is_some_and(|c| !is_short(c)) {
            return Err(bad_rows(
                "a value of the column `contentType` is longer than 65,535 bytes or has a NUL",
            ));
        }
        let headers = self.headers.as_ref().map(|headers| headers.of_row(row));
        let user = headers.transpose()?.unwrap_or_default();
        if options.connection.version == Version::V311
            && (content_type.is_some() || !user.is_empty())
        {
            return Err(bad_rows(
                "a row has a content type or headers, which need `protocolVersion` 5",
            ));
        }
        Ok(Publish {
            dup: false,
            qos: options.qos,
            retain: options.retain,
            topic: topic.to_owned(),
            id: 0,
            properties: Properties {
                content_type,
                user,
                ..Properties::default()
            },
            payload: Bytes::copy_from_slice(value),
        })
    }
}

/// Fits a string of MQTT.
fn is_short(text: &str) -> bool {
    text.len() <= LONGEST_TEXT && !text.contains('\0')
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

    fn of_row(&self, row: usize) -> Result<Vec<(String, String)>> {
        if self.lists.is_null(row) {
            return Ok(Vec::new());
        }
        let offsets = self.lists.value_offsets();
        let at = |index: usize| offsets.get(index).and_then(|o| usize::try_from(*o).ok());
        let range = at(row).unwrap_or(0)..at(row + 1).unwrap_or(0);
        let headers = range.map(|i| {
            // Checked for the rows read only: a slice keeps the values of the rows outside it.
            if self.pairs.is_null(i) {
                return Err(bad_rows("a header in the column `headers` is NULL"));
            }
            if self.keys.is_null(i) || self.values.is_null(i) {
                return Err(bad_rows("a key or a value in the column `headers` is NULL"));
            }
            let value = std::str::from_utf8(self.values.value(i));
            let value = value.map_err(|_| {
                bad_rows("a value in the column `headers` is not UTF-8, which MQTT needs")
            })?;
            if !is_short(self.keys.value(i)) || !is_short(value) {
                return Err(bad_rows("a key or a value in the column `headers` is longer than 65,535 bytes or has a NUL"));
            }
            Ok((self.keys.value(i).to_owned(), value.to_owned()))
        });
        headers.collect()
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
    KrishivMqttClientError {
        operation: "turn rows into messages".to_owned(),
        reason: reason.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests;
