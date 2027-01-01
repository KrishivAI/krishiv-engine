// SPDX-License-Identifier: Apache-2.0
//! The RabbitMQ sink: every row is one message.
//!
//! Delivery is at least once. A writer waits until the broker has confirmed every message before it reports an epoch as
//! prepared, and an epoch that runs again publishes its messages again. Messages are persistent, and one that no queue
//! would get is an error.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, ListArray, RecordBatch, StringViewArray, StructArray,
};
use arrow_schema::DataType;
use bytes::Bytes;
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::{KrishivError, KrishivRabbitmqClientError};
use krishiv_exec::Result;
use krishiv_store::egress::EgressScope;
use krishiv_stream::context::StreamTaskContext;
use krishiv_stream::sink::{
    Delivery, LeftStaged, PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome,
    StreamSink, StreamSinkWriter, TxnPayload,
};
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::{EpochId, QueryId, SinkId};

use crate::amqp::publisher::{Outgoing, Publisher};
use crate::amqp::{PERSISTENT, Properties, Table};
use crate::broker::Broker;
use crate::options::{SinkOptions, client_error, internal};
use crate::value::Value;

/// A writer sends what it holds from this many messages on, or from [`FLUSH_BYTES`].
const FLUSH_MESSAGES: usize = 20_000;
const FLUSH_BYTES: usize = 20 << 20;
/// The longest message that a broker can be set to take.
const LARGEST: usize = 512 << 20;
/// The longest short string of AMQP.
const LONGEST_TEXT: usize = 255;
/// The headers go into one frame, which has 128 KiB by default.
const LARGEST_HEADERS: usize = 100_000;

/// The RabbitMQ sink.
///
/// Rows have the column `value` (BINARY or STRING) and, if wanted, `routingKey` (STRING), `messageId` (STRING),
/// `contentType` (STRING) and `headers` (ARRAY<STRUCT<key: STRING, value: BINARY>>). Names ignore case; other columns are
/// not written. The option `routingKey` wins over the column. Without the option `exchange` the routing key names the
/// queue.
#[derive(Debug, Clone)]
pub struct RabbitmqSink {
    sink_id: SinkId,
    broker: Arc<Broker>,
    options: Arc<SinkOptions>,
}

impl RabbitmqSink {
    /// A sink with the options of `writeStream.format("rabbitmq")`.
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

    fn task_writer(&self, generation: u32) -> QueueWriter {
        QueueWriter {
            sink: self.clone(),
            generation,
            publisher: Publisher::new(Arc::clone(&self.broker)),
            waiting: Vec::new(),
            bytes: 0,
            unfinished: false,
        }
    }
}

impl StreamSink for RabbitmqSink {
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
struct QueueWriter {
    sink: RabbitmqSink,
    generation: u32,
    publisher: Publisher,
    waiting: Vec<Outgoing>,
    /// The size of the messages that wait.
    bytes: usize,
    /// A call failed or was dropped half way, so rows it was given may not be written.
    unfinished: bool,
}

impl QueueWriter {
    /// Marks the writer unfinished until the call that starts now has succeeded.
    fn begin(&mut self) -> Result<()> {
        if std::mem::replace(&mut self.unfinished, true) {
            return Err(internal(
                "the RabbitMQ sink's writer was used again after a write that did not finish",
            ));
        }
        Ok(())
    }

    async fn add(&mut self, batch: &Batch) -> Result<()> {
        self.begin()?;
        if batch.num_rows() > 0 {
            if !matches!(batch.weights(), Weights::Const(1)) {
                return Err(internal("the RabbitMQ sink was given rows with weights"));
            }
            let options = Arc::clone(&self.sink.options);
            let columns = Columns::of(batch.data(), &options)?;
            for row in 0..batch.num_rows() {
                let message = columns.message(row, &options)?;
                let headers = message.properties.headers.iter();
                let headers: usize = headers.map(|(name, v)| name.len() + v.held()).sum();
                self.bytes += message.routing_key.len() + message.body.len() + headers;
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
        // The next epoch can be hours away, and the connection has no heartbeats.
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

impl StreamSinkWriter for QueueWriter {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        self.add(batch).boxed()
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        self.finish(epoch).boxed()
    }
}

struct Columns {
    value: BinaryViewArray,
    routing_key: Option<StringViewArray>,
    message_id: Option<StringViewArray>,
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
        let routing_key = if options.routing_key.is_none() {
            let missing = "there is no column `routingKey`, and the option `routingKey` is not set";
            let key = column(batch, "routingKey")?.ok_or_else(|| bad_rows(missing))?;
            Some(text(key, "routingKey")?)
        } else {
            None
        };
        let texts = |name| optional(name)?.map(|c| text(c, name)).transpose();
        Ok(Self {
            value: binary(value, "value")?,
            routing_key,
            message_id: texts("messageId")?,
            content_type: texts("contentType")?,
            headers: optional("headers")?.map(Headers::of).transpose()?,
        })
    }

    /// One row; an error names the column and never what is in it.
    fn message(&self, row: usize, options: &SinkOptions) -> Result<Outgoing> {
        if self.value.is_null(row) {
            return Err(bad_rows(
                "a value of the column `value` is NULL, which RabbitMQ cannot send",
            ));
        }
        let value = self.value.value(row);
        if value.len() > LARGEST {
            return Err(bad_rows("a message has more than 512 MiB"));
        }
        let routing_key = match &options.routing_key {
            Some(key) => key.clone(),
            None => short(self.routing_key.as_ref(), row, "routingKey")?
                .ok_or_else(|| bad_rows("a value of the column `routingKey` is NULL"))?,
        };
        let headers = self.headers.as_ref().map(|headers| headers.of_row(row));
        Ok(Outgoing {
            exchange: options.exchange.clone(),
            routing_key,
            properties: Properties {
                content_type: short(self.content_type.as_ref(), row, "contentType")?,
                message_id: short(self.message_id.as_ref(), row, "messageId")?,
                headers: headers.transpose()?.unwrap_or_default(),
                delivery_mode: Some(PERSISTENT),
                ..Properties::default()
            },
            body: Bytes::copy_from_slice(value),
        })
    }
}

/// A value that has to fit a short string of AMQP.
fn short(column: Option<&StringViewArray>, row: usize, name: &str) -> Result<Option<String>> {
    let Some(column) = column.filter(|c| c.is_valid(row)) else {
        return Ok(None);
    };
    let value = column.value(row);
    if value.len() > LONGEST_TEXT {
        return Err(bad_rows(&format!(
            "a value of the column `{name}` is longer than 255 bytes"
        )));
    }
    Ok(Some(value.to_owned()))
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

    fn of_row(&self, row: usize) -> Result<Table> {
        if self.lists.is_null(row) {
            return Ok(Table::new());
        }
        let offsets = self.lists.value_offsets();
        let at = |index: usize| offsets.get(index).and_then(|o| usize::try_from(*o).ok());
        let range = at(row).unwrap_or(0)..at(row + 1).unwrap_or(0);
        // Grown as entries pass the checks: the list may be far longer than what is allowed.
        let mut headers = Table::new();
        let mut names = HashSet::new();
        let mut bytes = 0;
        for i in range {
            // Checked for the rows read only: a slice keeps the values of the rows outside it.
            if self.pairs.is_null(i) {
                return Err(bad_rows("a header in the column `headers` is NULL"));
            }
            if self.keys.is_null(i) || self.values.is_null(i) {
                return Err(bad_rows("a key or a value in the column `headers` is NULL"));
            }
            let (key, value) = (self.keys.value(i), self.values.value(i));
            if key.is_empty() || key.len() > LONGEST_TEXT {
                return Err(bad_rows(
                    "a key in the column `headers` is empty or longer than 255 bytes",
                ));
            }
            if !names.insert(key) {
                return Err(bad_rows(
                    "a key is twice in one value of the column `headers`",
                ));
            }
            bytes += key.len() + value.len() + 8;
            if bytes > LARGEST_HEADERS {
                return Err(bad_rows(
                    "a value of the column `headers` has more than 100,000 bytes",
                ));
            }
            headers.push((key.to_owned(), Value::Bytes(Bytes::copy_from_slice(value))));
        }
        Ok(headers)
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
    KrishivRabbitmqClientError {
        operation: "turn rows into messages".to_owned(),
        reason: reason.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests;
