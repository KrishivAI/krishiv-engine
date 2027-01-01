// SPDX-License-Identifier: Apache-2.0
//! The streaming source: receivers that store messages in the query's inbox before they
//! acknowledge them.
//!
//! The subscription is the only state the service has. A message whose acknowledgement did not
//! arrive comes again, to any receiver, so a restart needs nothing but the inbox.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{
    ArrayRef, Int32Array, ListArray, RecordBatch, StringViewArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{ArrowError, DataType as ArrowType, Schema, SchemaRef};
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
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use krishiv_types::{ArrayType, DataType, StructField, StructType};

use crate::client::Service;
use crate::error::PubsubError;
use crate::options::{SourceOptions, client_error, internal};
use crate::proto::PubsubMessage;
use crate::subscriber::{Received, Subscriber, Ticket, weight};

/// A batch holds at most this many messages.
const BATCH_MESSAGES: usize = 10_000;

/// What a Pub/Sub source is made of, apart from its options.
#[derive(Debug, Clone)]
pub struct PubsubSource {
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

impl PubsubSource {
    /// Gives the source and its receivers. Run every [`PubsubLane`]: a dropped one fails the source.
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
    ) -> Result<(InboxSource, Vec<PubsubLane>)> {
        let options = SourceOptions::parse(options)?;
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
            // The service drops a message only by the subscription's own settings, and does not
            // say so: the connector's page tells it.
            may_lose: false,
            may_duplicate: true,
        };
        let (source, lanes) = inbox.open(offsets).await?;
        let service = Arc::new(Service::new(options.connection, scope));
        let lane = |inbox| PubsubLane {
            inbox,
            service: Arc::clone(&service),
            subscription: options.subscription.clone(),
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
pub struct PubsubLane {
    inbox: InboxLane,
    service: Arc<Service>,
    subscription: String,
    rows: Rows,
    max_bytes: usize,
}

impl PubsubLane {
    /// Receives until an error, which also fails the source, and returns it. `memory` holds the
    /// rows that are not stored yet. Drop the future to stop: messages that were not acknowledged
    /// come again.
    pub async fn run(self, memory: Reservation) -> KrishivError {
        // One batch is being stored while the next one arrives.
        let window = self.max_bytes.saturating_mul(2);
        let mut receiver = LaneReceiver {
            subscriber: Subscriber::start(self.service, self.subscription, window),
            rows: self.rows,
            max_bytes: self.max_bytes,
            tickets: Vec::new(),
            failed: None,
        };
        self.inbox.run(&mut receiver, memory).await
    }
}

struct LaneReceiver {
    subscriber: Subscriber,
    rows: Rows,
    max_bytes: usize,
    /// Of the messages that `receive` gave and that are not confirmed.
    tickets: Vec<Ticket>,
    /// Came after the messages of the last batch.
    failed: Option<PubsubError>,
}

impl LaneReceiver {
    async fn batch(&mut self) -> Result<RecordBatch> {
        if let Some(e) = self.failed.take() {
            return Err(client_error("receive", &e));
        }
        // The only wait: from here on nothing can be lost by a dropped future.
        let first = self.subscriber.next().await;
        let first = first.map_err(|e| client_error("receive", &e))?;
        let mut bytes = weight(&first.message);
        let mut messages = vec![first];
        while bytes < self.max_bytes && messages.len() < BATCH_MESSAGES {
            match self.subscriber.ready() {
                Some(Ok(next)) => {
                    bytes = bytes.saturating_add(weight(&next.message));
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
        let batch = batch.map_err(|e| internal(&format!("the rows of Pub/Sub messages: {e}")))?;
        self.tickets.extend(messages.into_iter().map(|m| m.ticket));
        Ok(batch)
    }

    fn acknowledge(&mut self) {
        if !self.tickets.is_empty() {
            self.subscriber
                .acknowledge(std::mem::take(&mut self.tickets));
        }
    }
}

impl Receiver for LaneReceiver {
    fn receive(&mut self) -> BoxFuture<'_, Result<RecordBatch>> {
        self.batch().boxed()
    }

    fn confirm(&mut self) -> BoxFuture<'_, Result<()>> {
        self.acknowledge();
        futures::future::ready(Ok(())).boxed()
    }
}

/// The columns of a message.
fn schema(include_headers: bool) -> SchemaRef {
    let mut fields = vec![
        DataType::Binary.to_arrow_field("value", false),
        DataType::String.to_arrow_field("messageId", false),
        DataType::Timestamp.to_arrow_field("timestamp", false),
        DataType::String.to_arrow_field("orderingKey", true),
        DataType::Integer.to_arrow_field("deliveryAttempt", true),
    ];
    if include_headers {
        let header = StructType::new(vec![
            StructField::new("key", DataType::String, false),
            StructField::new("value", DataType::Binary, false),
        ]);
        let headers = ArrayType::new(DataType::Struct(header), false);
        fields.push(DataType::Array(headers.into()).to_arrow_field("headers", false));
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
    fn batch(&self, received: &[Received]) -> std::result::Result<RecordBatch, ArrowError> {
        let messages = || received.iter().map(|r| &r.message);
        let mut values = BinaryViewBuilder::with_capacity(received.len());
        for message in messages() {
            values.append_value(&message.data);
        }
        let ids: StringViewArray = messages().map(|m| Some(m.message_id.as_str())).collect();
        let published = messages().map(published).collect::<Option<Vec<i64>>>();
        let published = published.ok_or_else(|| {
            ArrowError::InvalidArgumentError("a message has no valid publish time".to_owned())
        })?;
        let published = TimestampMicrosecondArray::from(published)
            .with_data_type(DataType::Timestamp.to_arrow());
        let keys = messages().map(|m| Some(m.ordering_key.as_str()).filter(|key| !key.is_empty()));
        let keys: StringViewArray = keys.collect();
        // The service counts only for a subscription with a dead-letter topic.
        let attempts = received.iter().map(|r| r.delivery_attempt);
        let attempts: Int32Array = attempts.map(|n| (n > 0).then_some(n)).collect();
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(values.finish()),
            Arc::new(ids),
            Arc::new(published),
            Arc::new(keys),
            Arc::new(attempts),
        ];
        if self.include_headers {
            let mut names = StringViewBuilder::new();
            let mut contents = BinaryViewBuilder::new();
            for (name, content) in messages().flat_map(|m| &m.attributes) {
                names.append_value(name);
                contents.append_value(content.as_bytes());
            }
            let lengths = messages().map(|m| m.attributes.len());
            let lengths = OffsetBuffer::from_lengths(lengths);
            let items: Vec<ArrayRef> = vec![Arc::new(names.finish()), Arc::new(contents.finish())];
            columns.push(self.headers(lengths, items)?);
        }
        RecordBatch::try_new(Arc::clone(&self.schema), columns)
    }

    fn headers(
        &self,
        offsets: OffsetBuffer<i32>,
        items: Vec<ArrayRef>,
    ) -> std::result::Result<ArrayRef, ArrowError> {
        let bad = || ArrowError::SchemaError("the column `headers` has another type".to_owned());
        let ArrowType::List(item) = self.schema.field_with_name("headers")?.data_type() else {
            return Err(bad());
        };
        let ArrowType::Struct(parts) = item.data_type() else {
            return Err(bad());
        };
        let items = StructArray::try_new(parts.clone(), items, None)?;
        let list = ListArray::try_new(Arc::clone(item), offsets, Arc::new(items), None)?;
        Ok(Arc::new(list))
    }
}

/// Microseconds since 1970.
fn published(message: &PubsubMessage) -> Option<i64> {
    let time = message.publish_time.as_ref()?;
    let whole = time.seconds.checked_mul(1_000_000)?;
    whole.checked_add(i64::from(time.nanos.div_euclid(1_000)))
}

#[cfg(test)]
mod tests;
