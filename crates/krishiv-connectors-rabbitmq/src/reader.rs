// SPDX-License-Identifier: Apache-2.0
//! Reads one stream from an offset, to an offset or for as long as the query runs, as batches of rows.

use std::collections::VecDeque;
use std::sync::Arc;

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{
    ArrayRef, Int64Array, ListArray, RecordBatch, StringViewArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{ArrowError, DataType as ArrowType, SchemaRef};
use futures::FutureExt;
use futures::future::BoxFuture;
use krishiv_exec::Result;
use krishiv_stream::source::{ReadUnit, SplitEvent, SplitReader};
use krishiv_types::DataType;
use krishiv_types::batch::Batch;
use krishiv_types::stream::SourceOffset;
use tokio::time::Instant;

use crate::offset::{Position, Seen, decode_unit};
use crate::options::{client_error, internal};
use crate::source::Shared;
use crate::stream::client::{Step, Subscription};
use crate::stream::message::Message;

/// The most rows in one batch.
const BATCH_ROWS: usize = 8_192;
/// The most message bytes in one batch, apart from a single larger message.
const BATCH_BYTES: usize = 8 << 20;

struct Row {
    offset: u64,
    /// When the server stored the chunk, in milliseconds.
    time: i64,
    /// The size of the message as it was stored.
    bytes: usize,
    message: Message,
}

/// A read of one stream.
pub(crate) struct StreamReader {
    shared: Arc<Shared>,
    schema: SchemaRef,
    stream: String,
    subscription: Subscription,
    /// The offset after the last one that was received.
    next: u64,
    to: Option<u64>,
    /// The offset after the last one that was handed out.
    position: Position,
    rows: VecDeque<Row>,
    /// The bytes of `rows`.
    bytes: usize,
    finished: bool,
    /// Since when a read with an end has heard that the stream ends before it.
    short_since: Option<Instant>,
    /// What the read has to find in the stream.
    seen: Option<Seen>,
    /// The last connection of the subscription after which `seen` was found.
    checked: u64,
}

impl StreamReader {
    /// A reader of `unit`. It connects with the first call of `next`.
    pub(crate) fn open(shared: Arc<Shared>, schema: SchemaRef, unit: &ReadUnit) -> Result<Self> {
        let (from, to, seen) = decode_unit(unit)?;
        let stream = unit.split.to_string();
        let subscription = Subscription::new(
            Arc::clone(&shared.broker),
            shared.options.advertised,
            stream.clone(),
            from.0,
        );
        let to = to.map(|to| to.0);
        Ok(Self {
            shared,
            schema,
            stream,
            subscription,
            next: from.0,
            to,
            position: from,
            rows: VecDeque::new(),
            bytes: 0,
            finished: to.is_some_and(|to| to <= from.0),
            short_since: None,
            seen,
            checked: 0,
        })
    }

    async fn advance(&mut self) -> Result<SplitEvent> {
        loop {
            // What has arrived already goes into the same batch.
            while !self.finished && self.rows.len() < BATCH_ROWS && self.bytes < BATCH_BYTES {
                let Some(step) = self.subscription.next().now_or_never() else {
                    break;
                };
                let step = step.map_err(|e| client_error("read a stream", &e))?;
                if self.apply(step)? {
                    break;
                }
            }
            // A replay asks for no end of the stream before its read, so the read itself looks whether it is the same
            // one. It looks after a connection has subscribed and before anything from it counts: a stream created
            // again before the look is found by it, and one created again later ends the connection.
            let connections = self.subscription.connections();
            if let Some(seen) = self.seen
                && connections != self.checked
            {
                self.shared
                    .check(&self.stream, self.position, Some(seen), true)
                    .await?;
                self.checked = connections;
            }
            if !self.rows.is_empty() {
                return self.batch();
            }
            if self.finished {
                self.position = Position(self.to.unwrap_or(self.next));
                return Ok(SplitEvent::End);
            }
            // Offsets without a message for us are done with, too.
            self.position = Position(self.next);
            let step = self.subscription.next().await;
            let step = step.map_err(|e| client_error("read a stream", &e))?;
            if self.apply(step)? && self.rows.is_empty() && !self.finished {
                return Ok(SplitEvent::Idle);
            }
        }
    }

    /// Takes in what the subscription told. True when the stream has nothing more at the moment.
    fn apply(&mut self, step: Step) -> Result<bool> {
        match step {
            Step::Chunk(chunk) => {
                self.short_since = None;
                let (first, end, time) = (chunk.first, chunk.next, chunk.time);
                if self.to.is_none_or(|to| first < to) {
                    let messages = chunk
                        .messages(self.next)
                        .map_err(|e| client_error("read a chunk", &e))?;
                    for (offset, bytes) in messages {
                        if offset < self.next || self.to.is_some_and(|to| offset >= to) {
                            continue;
                        }
                        let size = bytes.len();
                        let message = Message::decode(bytes)
                            .map_err(|e| client_error("read a message", &e))?;
                        self.bytes += size;
                        self.rows.push_back(Row {
                            offset,
                            time,
                            bytes: size,
                            message,
                        });
                    }
                }
                self.next = self.next.max(end);
                self.finished = self.to.is_some_and(|to| self.next >= to);
                Ok(false)
            }
            Step::Lost { wanted, available } => {
                self.short_since = None;
                self.shared.data_loss(
                    &self.stream,
                    &wanted.to_string(),
                    &format!("the stream begins at {available}"),
                )?;
                // Offsets that went back are those of a new stream: the end of this read is not one of them.
                self.finished = self
                    .to
                    .is_some_and(|to| available >= to || available < wanted);
                self.next = available;
                Ok(false)
            }
            Step::Quiet => {
                let Some(to) = self.to else { return Ok(true) };
                // The end was read from the server, so its messages exist. The replica that we read may not have
                // them yet, so it gets time.
                let since = *self.short_since.get_or_insert_with(Instant::now);
                if since.elapsed() >= self.shared.broker.settings.reconnect {
                    self.shared.data_loss(
                        &self.stream,
                        &to.to_string(),
                        &format!("the stream ends at {}", self.next),
                    )?;
                    self.finished = true;
                }
                Ok(true)
            }
        }
    }

    fn batch(&mut self) -> Result<SplitEvent> {
        let mut rows = Vec::with_capacity(self.rows.len().min(BATCH_ROWS));
        let mut bytes = 0;
        while let Some(row) = self.rows.pop_front_if(|row| {
            rows.is_empty() || (rows.len() < BATCH_ROWS && bytes + row.bytes <= BATCH_BYTES)
        }) {
            bytes += row.bytes;
            rows.push(row);
        }
        self.bytes = self.bytes.saturating_sub(bytes);
        let last = rows.last().map(|row| row.offset);
        let batch = self
            .columns(rows)
            .map_err(|e| internal(&format!("the rows of a RabbitMQ stream: {e}")))?;
        if let Some(last) = last {
            self.position = Position(last + 1);
        }
        Ok(SplitEvent::Data(Batch::new(batch)))
    }

    fn columns(&self, rows: Vec<Row>) -> std::result::Result<RecordBatch, ArrowError> {
        let count = rows.len();
        let with_headers = self.shared.options.include_headers;
        let mut values = BinaryViewBuilder::with_capacity(count);
        let mut offsets = Vec::with_capacity(count);
        let mut times = Vec::with_capacity(count);
        let mut ids = StringViewBuilder::with_capacity(count);
        let mut types = StringViewBuilder::with_capacity(count);
        let mut lengths = Vec::new();
        let mut names = StringViewBuilder::new();
        let mut contents = BinaryViewBuilder::new();
        for Row {
            offset,
            time,
            message,
            ..
        } in rows
        {
            values.append_option(message.body);
            offsets.push(i64::try_from(offset).map_err(|_| {
                ArrowError::ComputeError("an offset is larger than a BIGINT".to_owned())
            })?);
            times.push(time.checked_mul(1_000));
            ids.append_option(message.message_id);
            types.append_option(message.content_type);
            if with_headers {
                lengths.push(message.headers.len());
                for (name, value) in message.headers {
                    names.append_value(name);
                    contents.append_option(value.into_bytes());
                }
            }
        }
        let times =
            TimestampMicrosecondArray::from(times).with_data_type(DataType::Timestamp.to_arrow());
        let streams: StringViewArray =
            std::iter::repeat_n(Some(self.stream.as_str()), count).collect();
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(values.finish()),
            Arc::new(Int64Array::from(offsets)),
            Arc::new(times),
            Arc::new(streams),
            Arc::new(ids.finish()),
            Arc::new(types.finish()),
        ];
        if with_headers {
            columns.push(header_lists(
                &self.schema,
                lengths,
                Arc::new(names.finish()),
                Arc::new(contents.finish()),
            )?);
        }
        RecordBatch::try_new(Arc::clone(&self.schema), columns)
    }
}

/// The column `headers` of `schema`: one list of names and values per row.
pub(crate) fn header_lists(
    schema: &SchemaRef,
    lengths: Vec<usize>,
    names: ArrayRef,
    values: ArrayRef,
) -> std::result::Result<ArrayRef, ArrowError> {
    let bad = || ArrowError::SchemaError("the column `headers` has another type".to_owned());
    let ArrowType::List(item) = schema.field_with_name("headers")?.data_type() else {
        return Err(bad());
    };
    let ArrowType::Struct(parts) = item.data_type() else {
        return Err(bad());
    };
    let items = StructArray::try_new(parts.clone(), vec![names, values], None)?;
    let offsets = OffsetBuffer::from_lengths(lengths);
    Ok(Arc::new(ListArray::try_new(
        Arc::clone(item),
        offsets,
        Arc::new(items),
        None,
    )?))
}

impl SplitReader for StreamReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>> {
        self.advance().boxed()
    }

    fn position(&self) -> SourceOffset {
        self.position.encode()
    }
}
