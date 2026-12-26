// SPDX-License-Identifier: Apache-2.0
//! Reads the entries between two positions, one page at a time.

use std::sync::Arc;
use std::time::Duration;

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{
    ArrayRef, ListArray, RecordBatch, StringViewArray, StructArray, TimestampMicrosecondArray,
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

use crate::offset::{Position, decode_unit};
use crate::options::internal;
use crate::reply::{Entry, EntryId};
use crate::source::{Loss, Shared};

/// The pause of an unbounded read after a page without entries.
const PACE: Duration = Duration::from_millis(200);

pub(crate) struct RedisReader {
    shared: Arc<Shared>,
    schema: SchemaRef,
    from: Position,
    to: Option<Position>,
    /// Everything up to it was returned.
    position: Position,
    /// Entries returned.
    read: u64,
    done: bool,
}

impl RedisReader {
    pub(crate) fn open(shared: Arc<Shared>, schema: SchemaRef, unit: &ReadUnit) -> Result<Self> {
        let (from, to) = decode_unit(unit)?;
        Ok(Self {
            shared,
            schema,
            from,
            to,
            position: from,
            read: 0,
            done: false,
        })
    }

    /// The next page. The reader changes only after the last answer, so a call that is dropped can be made again.
    async fn advance(&mut self) -> Result<SplitEvent> {
        if self.done {
            return Ok(SplitEvent::End);
        }
        let most = self.shared.options.max_records_per_fetch;
        let Some(to) = self.to else {
            let (found, position) = self.shared.page(&self.position, most).await?;
            if found.is_empty() {
                tokio::time::sleep(PACE).await;
                self.position = position;
                return Ok(SplitEvent::Idle);
            }
            let batch = self.batch(found)?;
            self.position = position;
            return Ok(SplitEvent::Data(batch));
        };
        let (mut found, info) = self
            .shared
            .range(self.position.id, Some(to.id), most)
            .await?;
        // Bounds without a count have no number to compare with at the end, so each fetch is checked for deleted
        // entries. Counted bounds are compared exactly, and are not failed by a deletion past the end.
        let mut position = self.position;
        let uncounted = self.from.count.zip(to.count).is_none();
        if uncounted && self.shared.check(&position, &info)? == Loss::MadeAgain {
            position = Position::restarted();
            self.from = position;
            self.read = 0;
            (found, _) = self.shared.range(position.id, Some(to.id), most).await?;
        }
        let read = self.read + found.len() as u64;
        if let Some(last) = found.last() {
            position.id = last.id;
            position.count = position.count.map(|c| c + found.len() as u64);
        }
        let done = found.len() < most || position.id == to.id;
        if done {
            self.check_count(&to, read)?;
            position = to;
        }
        let event = if found.is_empty() {
            SplitEvent::End
        } else {
            SplitEvent::Data(self.batch(found)?)
        };
        self.read = read;
        self.position = position;
        self.done = done;
        Ok(event)
    }

    /// Entries that were trimmed or deleted after the end was chosen are missing in the number read.
    fn check_count(&self, to: &Position, read: u64) -> Result<()> {
        let Some((from, end)) = self.from.count.zip(to.count) else {
            return Ok(());
        };
        if end.checked_sub(from) == Some(read) {
            return Ok(());
        }
        let wanted = format!("the entries after {} up to {}", self.from.id, to.id);
        let available = "some of them were trimmed or deleted before they were read";
        self.shared.data_loss(wanted, available)
    }

    fn batch(&self, found: Vec<Entry>) -> Result<Batch> {
        self.record_batch(found)
            .map(Batch::new)
            .map_err(|e| internal(&format!("Redis batch: {e}")))
    }

    fn record_batch(&self, found: Vec<Entry>) -> std::result::Result<RecordBatch, ArrowError> {
        let rows = found.len();
        let value_field = self.shared.options.value_field.as_bytes();
        let mut values = BinaryViewBuilder::with_capacity(rows);
        let mut names = StringViewBuilder::new();
        let mut others = BinaryViewBuilder::new();
        let mut lengths = Vec::with_capacity(rows);
        let mut ids = Vec::with_capacity(rows);
        for entry in found {
            let mut value = None;
            let mut length = 0;
            for (name, content) in entry.fields {
                if value.is_none() && name == value_field {
                    value = Some(content);
                } else {
                    names.append_value(String::from_utf8_lossy(&name));
                    others.append_value(content);
                    length += 1;
                }
            }
            values.append_option(value);
            lengths.push(length);
            ids.push(entry.id);
        }
        let times: TimestampMicrosecondArray = ids.iter().map(|id| micros(*id)).collect();
        let stream = std::iter::repeat_n(Some(self.shared.stream()), rows);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(values.finish()),
            self.fields(lengths, Arc::new(names.finish()), Arc::new(others.finish()))?,
            Arc::new(StringViewArray::from_iter_values(
                ids.iter().map(ToString::to_string),
            )),
            Arc::new(times.with_data_type(DataType::Timestamp.to_arrow())),
            Arc::new(stream.collect::<StringViewArray>()),
        ];
        RecordBatch::try_new(Arc::clone(&self.schema), columns)
    }

    /// The column `fields`, of the type the schema has.
    fn fields(
        &self,
        lengths: Vec<usize>,
        names: ArrayRef,
        values: ArrayRef,
    ) -> std::result::Result<ArrayRef, ArrowError> {
        let bad = || ArrowError::SchemaError("the column `fields` has another type".to_owned());
        let ArrowType::List(item) = self.schema.field_with_name("fields")?.data_type() else {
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

/// The time in an entry's id; none when it is beyond what a timestamp holds, as an id that a writer chose can be.
fn micros(id: EntryId) -> Option<i64> {
    i64::try_from(id.ms).ok()?.checked_mul(1000)
}

impl SplitReader for RedisReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>> {
        self.advance().boxed()
    }

    fn position(&self) -> SourceOffset {
        self.position.encode()
    }
}
