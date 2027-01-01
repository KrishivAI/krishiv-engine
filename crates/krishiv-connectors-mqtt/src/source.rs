// SPDX-License-Identifier: Apache-2.0
//! The streaming source: receivers that store messages in the query's inbox before they
//! acknowledge them.
//!
//! The broker keeps one session per receiver, under a client id made from the query, the source
//! and the lane, so a restart finds the messages that came meanwhile. Next to the inbox the
//! checkpoint has two kinds of files: `mqtt.json`, the options that the sessions were made with,
//! and one marker per lane that says the lane has acknowledged messages. From then on, a broker
//! without the lane's session has lost messages.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{
    ArrayRef, BooleanArray, Int32Array, ListArray, RecordBatch, StringViewArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{ArrowError, DataType as ArrowType, Schema, SchemaRef};
use bytes::Bytes;
use futures::FutureExt as _;
use futures::future::BoxFuture;
use krishiv_common::error::{KrishivError, KrishivStreamSourceDataLoss};
use krishiv_exec::Result;
use krishiv_memory::{Clock, Reservation};
use krishiv_store::egress::EgressScope;
use krishiv_stream::checkpoint_file::WriterId;
use krishiv_stream::checkpoint_root::{CheckpointRoot, Created};
use krishiv_stream::inbox::receive::{InboxLane, Receiver};
use krishiv_stream::inbox::source::{Inbox, InboxSource};
use krishiv_stream::inbox::{InboxPaths, parse_lane_name};
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use krishiv_types::{ArrayType, DataType, StructField, StructType};
use serde_json::{Value, json};

use crate::client::Broker;
use crate::options::{FORMAT, SourceOptions, client_error, internal, invalid};
use crate::packet::{Qos, Version};
use crate::subscriber::{Ended, Received, Subscriber, Subscription, Ticket, cost};

/// The version of `mqtt.json`.
const RECORD_VERSION: u64 = 1;
/// A batch holds at most this many messages.
const BATCH_MESSAGES: usize = 10_000;
/// The most bytes of messages a receiver holds that the inbox has not asked for.
const BUFFER_BYTES: usize = 8 << 20;

/// What an MQTT source is made of, apart from its options.
#[derive(Debug, Clone)]
pub struct MqttSource {
    /// The source's id in the query.
    pub id: SourceId,
    /// The query's id, which stays the same over restarts. It is part of the client ids.
    pub query: String,
    /// The query's checkpoint.
    pub root: CheckpointRoot,
    /// The restore generation: new for every start and every in-run retry.
    pub generation: u32,
    /// The coordinator generation's writer id.
    pub writer: WriterId,
    /// The executor's clock.
    pub clock: Arc<dyn Clock>,
}

impl MqttSource {
    /// Gives the source and its receivers. Run every [`MqttLane`]: a dropped one fails the source.
    /// `offsets` are the source's offsets in the manifest the query starts from, empty for a new
    /// query. No connection is made before a lane runs.
    ///
    /// # Errors
    /// An invalid option; an option that a started query cannot change; the inbox's data-loss
    /// error; the checkpoint store's error.
    pub async fn open(
        self,
        options: &BTreeMap<String, String>,
        scope: EgressScope,
        offsets: &BTreeMap<SplitId, SourceOffset>,
    ) -> Result<(InboxSource, Vec<MqttLane>)> {
        let options = SourceOptions::parse(options)?;
        let version = options.connection.version;
        let kept = options.qos != Qos::AtMostOnce;
        self.record(&options).await?;
        let lanes = self.lanes(options.receivers, kept).await?;
        let schema = schema(options.include_headers);
        let prefix = name(&self.query, self.id);
        let max_bytes = options.limits.max_bytes;
        let may_lose = options.may_lose();
        let inbox = Inbox {
            id: self.id,
            schema: Arc::clone(&schema),
            root: self.root.clone(),
            generation: self.generation,
            writer: self.writer,
            receivers: lanes.serving,
            limits: options.limits,
            clock: Arc::clone(&self.clock),
            may_lose,
            may_duplicate: kept,
        };
        let broker =
            Broker::try_new(options.connection, scope).map_err(|e| client_error("connect", &e))?;
        let broker = Arc::new(broker);
        let (source, inbox_lanes) = inbox.open(offsets).await?;

        let shared = lanes.serving > 1;
        let mut receivers = Vec::with_capacity(inbox_lanes.len());
        for inbox in inbox_lanes {
            let lane = inbox.lane();
            let filters = if shared {
                let group = |filter: &String| format!("$share/{prefix}/{filter}");
                options.topics.iter().map(group).collect()
            } else {
                options.topics.clone()
            };
            // Lane 0 had the topics alone while there was one receiver.
            let stale = if shared && kept && lane == 0 && version == Version::V5 {
                options.topics.clone()
            } else {
                Vec::new()
            };
            let retired = if lane == 0 {
                let ids = lanes.serving..lanes.serving.max(lanes.known);
                ids.map(|old| format!("{prefix}-{old}")).collect()
            } else {
                Vec::new()
            };
            let marker = Marker {
                path: format!("{}/mqtt-lane-{lane}", directory(self.id)),
                root: self.root.clone(),
                written: false,
            };
            let marker = marker.read().await?;
            receivers.push(MqttLane {
                broker: Arc::clone(&broker),
                subscription: Subscription {
                    client_id: format!("{prefix}-{lane}"),
                    filters,
                    stale,
                    retired,
                    shared,
                    qos: options.qos,
                    expiry: options.expiry,
                    expected: kept && marker.written,
                    buffer: max_bytes.min(BUFFER_BYTES),
                },
                tolerant: !options.fail_on_data_loss,
                rows: Rows {
                    schema: Arc::clone(&schema),
                    include_headers: options.include_headers,
                },
                max_bytes,
                marker,
                inbox,
            });
        }
        Ok((source, receivers))
    }

    /// Stores the options the broker's sessions depend on, or compares them with the stored ones.
    async fn record(&self, options: &SourceOptions) -> Result<()> {
        let mut topics = options.topics.clone();
        topics.sort_unstable();
        let qos = options.qos as u8;
        let protocol = match options.connection.version {
            Version::V311 => "3.1.1",
            Version::V5 => "5",
        };
        let mine = json!({
            "version": RECORD_VERSION, "topics": topics, "qos": qos, "protocolVersion": protocol,
        });
        let path = format!("{}/mqtt.json", directory(self.id));
        let bytes = Bytes::from(mine.to_string());
        let Created::Other(stored) = self.root.create_or_read(&path, bytes).await? else {
            return Ok(());
        };
        let stored: Value = serde_json::from_slice(&stored)
            .map_err(|_| internal("the checkpoint's `mqtt.json` is damaged"))?;
        if stored.get("version") != mine.get("version") {
            return Err(internal(
                "the checkpoint's `mqtt.json` has a version that this Krishiv does not know",
            ));
        }
        for option in ["topics", "qos", "protocolVersion"] {
            if stored.get(option) != mine.get(option) {
                let new = mine.get(option).map(ToString::to_string);
                return Err(invalid(
                    option,
                    &new.unwrap_or_default(),
                    "cannot change for a query that has started, because the broker's session \
                     holds messages for the old value; use a new checkpoint",
                ));
            }
        }
        Ok(())
    }

    /// How many lanes run. A lane that was used stays with `QoS` 1 and 2, because its session at
    /// the broker can hold messages.
    async fn lanes(&self, receivers: u32, kept: bool) -> Result<Lanes> {
        let found = self
            .root
            .list_dirs(&InboxPaths::new(self.id).lanes())
            .await?;
        let numbers = found.iter().filter_map(|name| parse_lane_name(name));
        let known = numbers.max().map_or(0, |last| last.saturating_add(1));
        let serving = if kept && known > receivers {
            tracing::warn!(
                "an MQTT source keeps {known} receivers and not {receivers}, because the broker \
                 can hold messages for each of them"
            );
            known
        } else {
            receivers
        };
        Ok(Lanes { serving, known })
    }
}

struct Lanes {
    serving: u32,
    known: u32,
}

fn directory(id: SourceId) -> String {
    format!("sources/{}", id.0)
}

/// The start of the source's client ids, and its shared subscription's group.
fn name(query: &str, id: SourceId) -> String {
    // Reversible, so that two queries never share client ids: `_` only starts and ends a code point.
    let plain = |c: char| {
        if c.is_ascii_alphanumeric() || c == '-' {
            c.to_string()
        } else {
            format!("_{:x}_", u32::from(c))
        }
    };
    let query: String = query.chars().map(plain).collect();
    format!("krishiv-{query}-{}", id.0)
}

/// The file that says a lane has acknowledged messages.
#[derive(Debug)]
struct Marker {
    root: CheckpointRoot,
    path: String,
    written: bool,
}

impl Marker {
    async fn read(mut self) -> Result<Self> {
        self.written = self.root.get(&self.path).await?.is_some();
        Ok(self)
    }

    async fn write(&mut self) -> Result<()> {
        if !self.written {
            let version = Bytes::from_static(b"1");
            self.root.create_or_read(&self.path, version).await?;
            self.written = true;
        }
        Ok(())
    }
}

/// One receiver of the source.
#[derive(Debug)]
pub struct MqttLane {
    inbox: InboxLane,
    broker: Arc<Broker>,
    subscription: Subscription,
    tolerant: bool,
    rows: Rows,
    max_bytes: usize,
    marker: Marker,
}

impl MqttLane {
    /// Receives until an error, which also fails the source, and returns it. `memory` holds the
    /// rows that are not stored yet. Drop the future to stop: messages that were not acknowledged
    /// come again at the next start, with `QoS` 1 and 2.
    pub async fn run(self, memory: Reservation) -> KrishivError {
        let mut receiver = LaneReceiver {
            client_id: self.subscription.client_id.clone(),
            subscriber: Subscriber::start(self.broker, self.subscription, self.tolerant),
            rows: self.rows,
            max_bytes: self.max_bytes,
            tickets: Vec::new(),
            failed: None,
            marker: self.marker,
        };
        self.inbox.run(&mut receiver, memory).await
    }
}

struct LaneReceiver {
    client_id: String,
    subscriber: Subscriber,
    rows: Rows,
    max_bytes: usize,
    /// Of the messages that `receive` gave and that are not confirmed.
    tickets: Vec<Ticket>,
    /// Came after the messages of the last batch.
    failed: Option<Ended>,
    marker: Marker,
}

impl LaneReceiver {
    async fn batch(&mut self) -> Result<RecordBatch> {
        if let Some(ended) = self.failed.take() {
            return Err(self.error(ended));
        }
        // The only wait: from here on nothing can be lost by a dropped future.
        let first = self.subscriber.next().await;
        let first = first.map_err(|ended| self.error(ended))?;
        let mut bytes = cost(&first.message);
        let mut messages = vec![first];
        while bytes < self.max_bytes && messages.len() < BATCH_MESSAGES {
            match self.subscriber.ready() {
                Some(Ok(next)) => {
                    bytes = bytes.saturating_add(cost(&next.message));
                    messages.push(next);
                }
                Some(Err(ended)) => {
                    self.failed = Some(ended);
                    break;
                }
                None => break,
            }
        }
        let batch = self.rows.batch(&messages);
        let batch = batch.map_err(|e| internal(&format!("the rows of MQTT messages: {e}")))?;
        self.tickets
            .extend(messages.into_iter().filter_map(|m| m.ticket));
        Ok(batch)
    }

    async fn acknowledge(&mut self) -> Result<()> {
        if !self.tickets.is_empty() {
            self.marker.write().await?;
            self.subscriber
                .acknowledge(std::mem::take(&mut self.tickets));
        }
        Ok(())
    }

    fn error(&self, ended: Ended) -> KrishivError {
        match ended {
            Ended::Failed(e) => client_error("receive", &e),
            Ended::SessionLost => KrishivStreamSourceDataLoss {
                format: FORMAT.to_owned(),
                split: self.client_id.clone(),
                wanted: "the session that the broker kept".to_owned(),
                available: "a new session".to_owned(),
            }
            .into(),
        }
    }
}

impl Receiver for LaneReceiver {
    fn receive(&mut self) -> BoxFuture<'_, Result<RecordBatch>> {
        self.batch().boxed()
    }

    fn confirm(&mut self) -> BoxFuture<'_, Result<()>> {
        self.acknowledge().boxed()
    }
}

/// The columns of a message.
fn schema(include_headers: bool) -> SchemaRef {
    let mut fields = vec![
        DataType::Binary.to_arrow_field("value", false),
        DataType::String.to_arrow_field("topic", false),
        DataType::Integer.to_arrow_field("qos", false),
        DataType::Boolean.to_arrow_field("retain", false),
        DataType::Timestamp.to_arrow_field("timestamp", false),
        DataType::String.to_arrow_field("contentType", true),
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
            values.append_value(&message.payload);
        }
        let topics: StringViewArray = messages().map(|m| Some(m.topic.as_str())).collect();
        let qos: Int32Array = messages().map(|m| Some(i32::from(m.qos as u8))).collect();
        let retain: BooleanArray = messages().map(|m| Some(m.retain)).collect();
        let arrived: Vec<i64> = received.iter().map(|r| r.arrived).collect();
        let arrived =
            TimestampMicrosecondArray::from(arrived).with_data_type(DataType::Timestamp.to_arrow());
        let types = messages().map(|m| m.properties.content_type.as_deref());
        let types: StringViewArray = types.collect();
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(values.finish()),
            Arc::new(topics),
            Arc::new(qos),
            Arc::new(retain),
            Arc::new(arrived),
            Arc::new(types),
        ];
        if self.include_headers {
            let mut names = StringViewBuilder::new();
            let mut contents = BinaryViewBuilder::new();
            for (name, content) in messages().flat_map(|m| &m.properties.user) {
                names.append_value(name);
                contents.append_value(content.as_bytes());
            }
            let lengths = messages().map(|m| m.properties.user.len());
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

#[cfg(test)]
mod tests;
