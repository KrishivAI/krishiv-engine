// SPDX-License-Identifier: Apache-2.0
//! Reads one topic (or one partition of a topic) between two positions.

use std::sync::Arc;

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{
    ArrayRef, Int32Array, ListArray, RecordBatch, StringViewArray, StructArray,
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
use tokio::time::timeout_at;

use crate::entries::{Entries, Step};
use crate::error::PulsarError;
use crate::message::{Assembler, Message};
use crate::offset::{Position, decode_unit};
use crate::options::{client_error, internal};
use crate::source::{Shared, topic_and_partition};

/// The most rows and bytes of one batch. The last message can go past the bytes.
const BATCH_ROWS: usize = 8_192;
const BATCH_BYTES: usize = 8 << 20;

pub(crate) struct TopicReader {
    shared: Arc<Shared>,
    schema: SchemaRef,
    split: String,
    entries: Entries,
    assembler: Assembler,
    from: Position,
    to: Option<Position>,
    /// Everything before it was returned.
    position: Position,
    /// Everything before it was seen.
    seen: Position,
    /// Whether the start was compared with what the topic still has.
    checked: bool,
    /// Every entry before `to` was seen.
    reached: bool,
    /// Nothing more will be read, even for a message that lacks chunks.
    finished: bool,
}

impl TopicReader {
    pub(crate) fn open(shared: Arc<Shared>, schema: SchemaRef, unit: &ReadUnit) -> Result<Self> {
        let (from, to) = decode_unit(unit)?;
        let split = unit.split.as_str().to_owned();
        let entries = shared.entries(&split, from, to.is_some());
        Ok(Self {
            shared,
            schema,
            split,
            entries,
            assembler: Assembler::default(),
            from,
            to,
            position: from,
            seen: from,
            checked: from.witness().is_none(),
            reached: false,
            finished: false,
        })
    }

    async fn advance(&mut self) -> Result<SplitEvent> {
        loop {
            let rows = self.rows();
            if let Some(last) = rows.last() {
                let position = last.next;
                let batch = self.batch(rows);
                let batch = batch
                    .map_err(|e| internal(&format!("Pulsar messages do not form a batch: {e}")))?;
                self.position = position;
                return Ok(SplitEvent::Data(Batch::new(batch)));
            }
            if self.finished || (self.reached && !self.assembler.waits()) {
                self.finished = true;
                if let Some(to) = self.to {
                    self.position = to;
                }
                return Ok(SplitEvent::End);
            }
            if self.fill().await? {
                return Ok(SplitEvent::Idle);
            }
        }
    }

    /// Takes the next step of the topic, and the entries that are here already. True when the topic is quiet.
    async fn fill(&mut self) -> Result<bool> {
        let next = self.assembler.deadline();
        let step = match next {
            Some(deadline) => match timeout_at(deadline, self.entries.next()).await {
                Ok(step) => step,
                Err(_) => {
                    self.assembler.expire(false);
                    return Ok(false);
                }
            },
            None => self.entries.next().await,
        };
        let mut idle = self.take(step)?;
        // Small messages that are not batched come one per entry: they still share a batch of rows.
        let mut entries = 1;
        while !idle && !self.reached && !self.finished && entries < BATCH_ROWS {
            let Some(step) = self.entries.next().now_or_never() else {
                break;
            };
            idle = self.take(step)?;
            entries += 1;
            if self.assembler.ready_bytes() >= BATCH_BYTES {
                break;
            }
        }
        // Rows that are ready go first; a quiet topic says so again.
        Ok(idle && self.assembler.ready_bytes() == 0)
    }

    fn take(&mut self, step: std::result::Result<Step, PulsarError>) -> Result<bool> {
        let failed = |e: PulsarError| client_error("read messages", &e);
        match step.map_err(failed)? {
            Step::Entry(at, entry) => {
                self.check(Some(at))?;
                let after = at.after_entry();
                let begin = after > self.from && self.to.is_none_or(|to| at < to);
                self.assembler.add(at, *entry, begin).map_err(failed)?;
                if let Some(lost) = self.assembler.take_overflowed() {
                    let wanted = format!("the message at {lost}");
                    let available = "its chunks were more than the source can hold";
                    self.shared.data_loss(&self.split, &wanted, available)?;
                }
                self.seen = after;
                self.reached |= self.to.is_some_and(|to| after >= to);
                Ok(false)
            }
            Step::Quiet if self.to.is_none() => {
                self.assembler.expire(false);
                Ok(true)
            }
            Step::Quiet => {
                self.check(None)?;
                self.check_silence()?;
                self.assembler.expire(false);
                // A producer can be in the middle of a message of many chunks: that one is waited for.
                self.reached = true;
                Ok(false)
            }
            Step::End => {
                self.check(None)?;
                self.assembler.expire(true);
                self.finished = true;
                Ok(false)
            }
        }
    }

    /// Compares the first entry the topic gave with the one the start was made from. The broker itself does not tell:
    /// a read from a message that is gone begins at the oldest one that is left.
    fn check(&mut self, first: Option<Position>) -> Result<()> {
        if self.checked {
            return Ok(());
        }
        self.checked = true;
        let Some(witness) = self.from.witness() else {
            return Ok(());
        };
        let available = match first {
            Some(first) if first.ledger == witness.ledger => return Ok(()),
            Some(first) => format!("the topic begins at {first}"),
            None => "the topic has no message from there on".to_owned(),
        };
        let wanted = format!("the messages from {witness} on");
        self.shared.data_loss(&self.split, &wanted, &available)
    }

    /// A bounded read that the broker stops answering must not pass over what it has not seen. The last entry before
    /// the end may be one that the broker never gives, such as the marker of a transaction.
    fn check_silence(&self) -> Result<()> {
        let Some(to) = self.to.filter(|_| !self.reached) else {
            return Ok(());
        };
        if self.seen.ledger == to.ledger && self.seen.entry.saturating_add(1) >= to.entry {
            return Ok(());
        }
        let wanted = format!("the messages from {} to {to}", self.seen);
        let available = "the broker sent nothing more";
        self.shared.data_loss(&self.split, &wanted, available)
    }

    /// The next messages between the two positions.
    fn rows(&mut self) -> Vec<Message> {
        let mut rows = Vec::new();
        let mut bytes = 0;
        while rows.len() < BATCH_ROWS && bytes < BATCH_BYTES {
            let Some(message) = self.assembler.pop() else {
                break;
            };
            if message.at < self.from || self.to.is_some_and(|to| message.at >= to) {
                continue;
            }
            bytes += message.bytes();
            rows.push(message);
        }
        rows
    }

    fn batch(&self, rows: Vec<Message>) -> std::result::Result<RecordBatch, ArrowError> {
        let count = rows.len();
        let mut values = BinaryViewBuilder::with_capacity(count);
        let mut keys = BinaryViewBuilder::with_capacity(count);
        let mut versions = BinaryViewBuilder::with_capacity(count);
        let mut ids = StringViewBuilder::with_capacity(count);
        let mut published = Vec::with_capacity(count);
        let mut events = Vec::with_capacity(count);
        let mut lengths = Vec::with_capacity(count);
        let (mut names, mut contents) = (StringViewBuilder::new(), BinaryViewBuilder::new());
        for row in rows {
            values.append_option(row.value.as_deref());
            keys.append_option(row.key.as_deref());
            versions.append_option(row.schema_version.as_deref());
            ids.append_value(row.at.to_string());
            published.push(micros(row.publish_ms));
            events.push(row.event_ms.and_then(micros));
            if self.shared.options.include_headers {
                lengths.push(row.headers.len());
                for header in &row.headers {
                    names.append_value(&header.key);
                    contents.append_value(header.value.as_bytes());
                }
            }
        }
        let (topic, partition) = topic_and_partition(&self.split);
        let topics = std::iter::repeat_n(Some(topic), count);
        let partitions = std::iter::repeat_n(partition, count);
        let time = |times: Vec<Option<i64>>| {
            TimestampMicrosecondArray::from(times).with_data_type(DataType::Timestamp.to_arrow())
        };
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(keys.finish()),
            Arc::new(values.finish()),
            Arc::new(topics.collect::<StringViewArray>()),
            Arc::new(partitions.collect::<Int32Array>()),
            Arc::new(ids.finish()),
            Arc::new(time(published)),
            Arc::new(time(events)),
            Arc::new(versions.finish()),
        ];
        if self.shared.options.include_headers {
            let (names, contents) = (Arc::new(names.finish()), Arc::new(contents.finish()));
            columns.push(self.headers(lengths, names, contents)?);
        }
        RecordBatch::try_new(Arc::clone(&self.schema), columns)
    }

    /// The column `headers`, of the type the schema has.
    fn headers(
        &self,
        lengths: Vec<usize>,
        names: ArrayRef,
        values: ArrayRef,
    ) -> std::result::Result<ArrayRef, ArrowError> {
        let bad = || ArrowError::SchemaError("the column `headers` has another type".to_owned());
        let ArrowType::List(item) = self.schema.field_with_name("headers")?.data_type() else {
            return Err(bad());
        };
        let ArrowType::Struct(parts) = item.data_type() else {
            return Err(bad());
        };
        let items = StructArray::try_new(parts.clone(), vec![names, values], None)?;
        let offsets = OffsetBuffer::from_lengths(lengths);
        let list = ListArray::try_new(Arc::clone(item), offsets, Arc::new(items), None)?;
        Ok(Arc::new(list))
    }
}

fn micros(ms: u64) -> Option<i64> {
    i64::try_from(ms).ok()?.checked_mul(1_000)
}

impl SplitReader for TopicReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>> {
        self.advance().boxed()
    }

    fn position(&self) -> SourceOffset {
        self.position.encode()
    }
}
