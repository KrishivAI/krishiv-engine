// SPDX-License-Identifier: Apache-2.0
//! The source of a queue, classic or quorum: receivers that store messages in the query's inbox before they acknowledge
//! them.
//!
//! The queue is the only state the broker has. It hands a message without an acknowledgement out again, to any
//! receiver, so a restart needs nothing but the inbox.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{
    ArrayRef, BooleanArray, RecordBatch, StringViewArray, TimestampMicrosecondArray,
};
use arrow_schema::{ArrowError, Schema, SchemaRef};
use futures::FutureExt as _;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_exec::Result;
use krishiv_memory::{Clock, Reservation};
use krishiv_store::egress::EgressScope;
use krishiv_stream::checkpoint_file::WriterId;
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::inbox::receive::{InboxLane, Receiver};
use krishiv_stream::inbox::source::{Inbox, InboxSource};
use krishiv_types::DataType;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

use crate::amqp::consumer::{Consumer, Incoming, Ticket};
use crate::broker::Broker;
use crate::error::RabbitError;
use crate::options::{QueueOptions, client_error, internal};
use crate::reader::header_lists;
use crate::source::headers_type;

/// A batch holds at most this many messages.
const BATCH_MESSAGES: usize = 10_000;

/// What a RabbitMQ queue source is made of, apart from its options.
#[derive(Debug, Clone)]
pub struct RabbitmqQueueSource {
    /// The source's id in the query.
    pub id: SourceId,
    /// The query's checkpoint.
    pub root: CheckpointRoot,
    /// The restore generation: new for every start and every in-run retry.
    pub generation: u32,
    /// The coordinator generation's writer id.
    pub writer: WriterId,
    /// The executor's clock.
    pub clock: Arc<dyn Clock>,
}

impl RabbitmqQueueSource {
    /// Gives the source and its receivers. Run every [`RabbitmqQueueLane`]: a dropped one fails the source.
    /// `offsets` are the source's offsets in the manifest the query starts from, empty for a new
    /// query. No connection is made before a lane runs.
    ///
    /// # Errors
    /// An invalid option; the inbox's data-loss error; the checkpoint store's error.
    pub async fn open(
        self,
        options: &BTreeMap<String, String>,
        scope: EgressScope,
        offsets: &BTreeMap<SplitId, SourceOffset>,
    ) -> Result<(InboxSource, Vec<RabbitmqQueueLane>)> {
        let options = QueueOptions::parse(options)?;
        let broker = Broker::try_new(options.connection, scope);
        let broker = Arc::new(broker.map_err(|e| client_error("read the certificates", &e))?);
        let schema = schema(options.include_headers);
        let max_bytes = options.limits.max_bytes;
        let inbox = Inbox {
            id: self.id,
            schema: Arc::clone(&schema),
            root: self.root,
            generation: self.generation,
            writer: self.writer,
            receivers: options.receivers,
            limits: options.limits,
            clock: self.clock,
            // The broker drops a message only by the queue's own limits, and does not say so: the connector's page
            // tells it.
            may_lose: false,
            may_duplicate: true,
        };
        let (source, lanes) = inbox.open(offsets).await?;
        let lane = |inbox| RabbitmqQueueLane {
            inbox,
            broker: Arc::clone(&broker),
            queue: options.queue.clone(),
            rows: Rows {
                schema: Arc::clone(&schema),
                include_headers: options.include_headers,
            },
            max_bytes,
        };
        Ok((source, lanes.into_iter().map(lane).collect()))
    }
}

/// One receiver of the source.
#[derive(Debug)]
pub struct RabbitmqQueueLane {
    inbox: InboxLane,
    broker: Arc<Broker>,
    queue: String,
    rows: Rows,
    max_bytes: usize,
}

impl RabbitmqQueueLane {
    /// Receives until an error, which also fails the source, and returns it. `memory` holds the
    /// rows that are not stored yet. Drop the future to stop: messages that were not acknowledged
    /// come again.
    pub async fn run(self, memory: Reservation) -> KrishivError {
        // One batch is being stored while the next one arrives.
        let window = self.max_bytes.saturating_mul(2);
        let mut receiver = LaneReceiver {
            consumer: Consumer::start(self.broker, self.queue, window),
            rows: self.rows,
            max_bytes: self.max_bytes,
            unconfirmed: None,
            failed: None,
        };
        self.inbox.run(&mut receiver, memory).await
    }
}

struct LaneReceiver {
    consumer: Consumer,
    rows: Rows,
    max_bytes: usize,
    /// Of the last message that `receive` gave, until it is confirmed.
    unconfirmed: Option<Ticket>,
    /// Came after the messages of the last batch.
    failed: Option<RabbitError>,
}

impl LaneReceiver {
    async fn batch(&mut self) -> Result<RecordBatch> {
        if let Some(e) = self.failed.take() {
            return Err(client_error("receive", &e));
        }
        // The only wait: from here on nothing can be lost by a dropped future.
        let first = self.consumer.next().await;
        let first = first.map_err(|e| client_error("receive", &e))?;
        let mut bytes = weight(&first);
        let mut messages = vec![first];
        while bytes < self.max_bytes && messages.len() < BATCH_MESSAGES {
            match self.consumer.ready() {
                Some(Ok(next)) => {
                    bytes = bytes.saturating_add(weight(&next));
                    messages.push(next);
                }
                Some(Err(e)) => {
                    self.failed = Some(e);
                    break;
                }
                None => break,
            }
        }
        let batch = self.rows.batch(&messages);
        let batch = batch.map_err(|e| internal(&format!("the rows of RabbitMQ messages: {e}")))?;
        self.unconfirmed = messages.last().map(|m| m.ticket);
        Ok(batch)
    }
}

impl Receiver for LaneReceiver {
    fn receive(&mut self) -> BoxFuture<'_, Result<RecordBatch>> {
        self.batch().boxed()
    }

    fn confirm(&mut self) -> BoxFuture<'_, Result<()>> {
        if let Some(last) = self.unconfirmed.take() {
            // This one and all before it.
            self.consumer.acknowledge(last);
        }
        futures::future::ready(Ok(())).boxed()
    }
}

/// The memory of a message, about.
fn weight(message: &Incoming) -> usize {
    let headers = message.properties.headers.iter();
    let headers: usize = headers
        .map(|(name, value)| name.len() + value.held() + 32)
        .sum();
    message.body.len() + message.routing_key.len() + headers + 64
}

/// The columns of a message.
fn schema(include_headers: bool) -> SchemaRef {
    let mut fields = vec![
        DataType::Binary.to_arrow_field("value", false),
        DataType::String.to_arrow_field("exchange", false),
        DataType::String.to_arrow_field("routingKey", false),
        DataType::Boolean.to_arrow_field("redelivered", false),
        DataType::Timestamp.to_arrow_field("timestamp", true),
        DataType::String.to_arrow_field("messageId", true),
        DataType::String.to_arrow_field("contentType", true),
    ];
    if include_headers {
        fields.push(headers_type().to_arrow_field("headers", false));
    }
    Arc::new(Schema::new(fields))
}

/// Makes rows of messages.
#[derive(Debug)]
struct Rows {
    schema: SchemaRef,
    include_headers: bool,
}

impl Rows {
    fn batch(&self, messages: &[Incoming]) -> std::result::Result<RecordBatch, ArrowError> {
        let mut values = BinaryViewBuilder::with_capacity(messages.len());
        for message in messages {
            values.append_value(&message.body);
        }
        let texts = |of: fn(&Incoming) -> Option<&str>| -> ArrayRef {
            Arc::new(messages.iter().map(of).collect::<StringViewArray>())
        };
        let again: Vec<bool> = messages.iter().map(|m| m.redelivered).collect();
        let times: TimestampMicrosecondArray = messages.iter().map(sent).collect();
        let times = times.with_data_type(DataType::Timestamp.to_arrow());
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(values.finish()),
            texts(|m| Some(&m.exchange)),
            texts(|m| Some(&m.routing_key)),
            Arc::new(BooleanArray::from(again)),
            Arc::new(times),
            texts(|m| m.properties.message_id.as_deref()),
            texts(|m| m.properties.content_type.as_deref()),
        ];
        if self.include_headers {
            let mut names = StringViewBuilder::new();
            let mut contents = BinaryViewBuilder::new();
            for (name, content) in messages.iter().flat_map(|m| &m.properties.headers) {
                names.append_value(name);
                contents.append_option(content.clone().into_bytes());
            }
            let lengths = messages
                .iter()
                .map(|m| m.properties.headers.len())
                .collect();
            let (names, contents) = (Arc::new(names.finish()), Arc::new(contents.finish()));
            columns.push(header_lists(&self.schema, lengths, names, contents)?);
        }
        RecordBatch::try_new(Arc::clone(&self.schema), columns)
    }
}

/// The time the sender wrote, in microseconds since 1970. One that does not fit counts as none: the broker does not
/// check it.
fn sent(message: &Incoming) -> Option<i64> {
    let seconds = i64::try_from(message.properties.timestamp?).ok()?;
    seconds.checked_mul(1_000_000)
}

#[cfg(test)]
mod tests;
