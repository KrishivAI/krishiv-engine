// SPDX-License-Identifier: Apache-2.0
//! Reads one shard between two offsets, one page at a time: from `GetRecords`, or pushed by a fan-out subscription.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::builder::BinaryViewBuilder;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray};
use arrow_schema::SchemaRef;
use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivUnsupportedFeature;
use krishiv_exec::Result;
use krishiv_stream::source::{ReadUnit, SplitEvent, SplitReader};
use krishiv_types::DataType;
use krishiv_types::batch::Batch;
use krishiv_types::stream::SourceOffset;
use tokio::time::Instant;

use crate::aggregation::Unpacked;
use crate::api::{IteratorStart, Record, RecordsPage};
use crate::client::pause;
use crate::error::KinesisError;
use crate::offset::{Offset, decode_unit};
use crate::options::{client_error, internal};
use crate::shards::Shard;
use crate::source::{NOT_LISTED, Shared, after, unpacked};
use crate::subscription::Subscription;

/// Pages in a row at the end of the shard, without the record a read must end at, before that record counts as gone.
// With fan-out these are the events of a quiet shard, which come seconds apart, so they are no weaker evidence.
const PAGES_AT_END: u32 = 3;
/// Iterators in a row that were too old at their first use, before the read fails.
const EXPIRED_IN_A_ROW: u32 = 3;
/// Subscriptions in a row that ended without an event, before the read fails.
const SILENT_IN_A_ROW: u32 = 5;
/// The service takes one subscription of a shard per second, and five reads.
const READS_PER_SUBSCRIPTION: u32 = 5;

pub(crate) struct ShardReader {
    shared: Arc<Shared>,
    schema: SchemaRef,
    shard: Shard,
    to: Option<Offset>,
    /// Everything before it was returned.
    position: Offset,
    iterator: Option<String>,
    subscription: Option<Subscription>,
    not_before: Instant,
    at_end: u32,
    expired: u32,
    silent: u32,
    done: bool,
}

/// What one step of reading gave.
enum Step {
    Page(RecordsPage),
    /// The iterator or subscription ended; the next step opens another.
    Again,
    /// The time to start at is ahead of the service's clock.
    Ahead,
    /// The stream dropped the shard, and the query goes on without it.
    Gone,
}

/// The rows of one page.
#[derive(Default)]
struct Rows {
    data: Vec<Bytes>,
    keys: Vec<String>,
    numbers: Vec<String>,
    subs: Vec<i64>,
    arrivals: Vec<Option<i64>>,
}

impl ShardReader {
    pub(crate) async fn open(
        shared: Arc<Shared>,
        schema: SchemaRef,
        unit: &ReadUnit,
    ) -> Result<Self> {
        let (from, to) = decode_unit(unit)?;
        let id = unit.split.as_str();
        let position = shared.check_kept(id, &from).await?;
        let found = shared.shard(id).await?;
        let gone = found.is_none();
        // An open-ended read of a new shard would run beside its parent's and break the order of each key.
        if to.is_none()
            && let Some(shard) = &found
        {
            for parent in [&shard.parent, &shard.adjacent_parent]
                .into_iter()
                .flatten()
            {
                if shared.is_known(parent) {
                    return Err(KrishivUnsupportedFeature {
                        feature: format!(
                            "a continuous query over the Kinesis shard {id}, made from {parent} which the stream \
                             still lists; use a micro-batch trigger"
                        ),
                    }
                    .into());
                }
            }
        }
        if gone {
            shared.data_loss(id, "the rest of the shard", NOT_LISTED)?;
        }
        Ok(Self {
            shared,
            schema,
            shard: found.unwrap_or_else(|| Shard {
                id: id.to_owned(),
                parent: None,
                adjacent_parent: None,
                range: crate::shards::HashKeyRange::ALL,
            }),
            position: if gone {
                to.clone().unwrap_or(Offset::Ended)
            } else {
                position
            },
            to,
            iterator: None,
            subscription: None,
            not_before: Instant::now(),
            at_end: 0,
            expired: 0,
            silent: 0,
            done: gone,
        })
    }

    /// Every await comes before the state it changes, so a dropped call loses nothing.
    async fn advance(&mut self) -> Result<SplitEvent> {
        while !self.done {
            // The service does not tell that records were dropped: an iterator after a dropped one starts at the
            // oldest that is left. So every reopening asks, as the opening does.
            if self.iterator.is_none() && self.subscription.is_none() {
                self.position = self
                    .shared
                    .check_kept(&self.shard.id, &self.position)
                    .await?;
            }
            let Some(start) = self.position.iterator() else {
                self.done = true;
                break;
            };
            tokio::time::sleep_until(self.not_before).await;
            let step = match self.shared.options.consumer.clone() {
                Some(consumer) => self.pushed(&consumer, &start).await?,
                None => self.polled(&start).await?,
            };
            let page = match step {
                Step::Page(page) => page,
                Step::Ahead if self.to.is_none() => return Ok(SplitEvent::Idle),
                Step::Again | Step::Ahead => continue,
                Step::Gone => {
                    self.finish();
                    break;
                }
            };
            let at_end = page.millis_behind_latest == Some(0);
            let kept = self.goes_past_the_end(&page).then(|| page.clone());
            let rows = self.take(page)?;
            if self.done {
                self.park(kept);
            }
            if !rows.subs.is_empty() {
                return Ok(SplitEvent::Data(Batch::new(self.batch(rows)?)));
            }
            if at_end && self.to.is_none() && !self.done {
                return Ok(SplitEvent::Idle);
            }
        }
        Ok(SplitEvent::End)
    }

    /// The next page of `GetRecords`.
    async fn polled(&mut self, start: &IteratorStart) -> Result<Step> {
        let iterator = if let Some(iterator) = &self.iterator {
            iterator.clone()
        } else {
            let Some(iterator) = self.shared.iterator(&self.shard.id, start).await? else {
                self.not_before = Instant::now() + self.shared.pace;
                return Ok(self.not_opened());
            };
            self.iterator.insert(iterator).clone()
        };
        let options = &self.shared.options;
        let fetched = self
            .shared
            .client
            .get_records(
                &options.connection.stream,
                &iterator,
                options.max_records_per_fetch,
            )
            .await;
        self.not_before = Instant::now() + self.shared.pace;
        match fetched {
            Ok(page) => {
                self.expired = 0;
                Ok(Step::Page(page))
            }
            Err(e)
                if e.code() == Some("ExpiredIteratorException")
                    && self.expired < EXPIRED_IN_A_ROW =>
            {
                self.expired += 1;
                self.iterator = None;
                Ok(Step::Again)
            }
            Err(e) => Err(client_error("read records", &e)),
        }
    }

    /// Why the shard has no iterator or subscription.
    fn not_opened(&self) -> Step {
        if self.shared.is_known(&self.shard.id) {
            Step::Ahead
        } else {
            Step::Gone
        }
    }

    /// The next event of the subscription.
    async fn pushed(&mut self, consumer: &str, start: &IteratorStart) -> Result<Step> {
        if self.subscription.is_none() {
            self.subscription = self.shared.unpark(&self.shard.id, &self.position);
        }
        let subscription = if let Some(open) = &mut self.subscription {
            open
        } else {
            let opened = self
                .shared
                .subscribe(consumer, &self.shard.id, start)
                .await?;
            self.not_before = Instant::now() + self.shared.pace * READS_PER_SUBSCRIPTION;
            let Some(opened) = opened else {
                return Ok(self.not_opened());
            };
            self.subscription.insert(opened)
        };
        let ended = match subscription.next().await {
            Ok(Some(page)) => {
                self.silent = 0;
                self.not_before = Instant::now();
                return Ok(Step::Page(page));
            }
            Ok(None) => KinesisError::Transport {
                detail: "the subscription ended without an event".to_owned(),
            },
            Err(e) if e.is_transient() || e.code() == Some("ResourceInUseException") => e,
            Err(e) => return Err(client_error("read records", &e)),
        };
        self.subscription = None;
        self.silent += 1;
        if self.silent > SILENT_IN_A_ROW {
            return Err(client_error("read records", &ended));
        }
        // The first one is the normal end after five minutes.
        let wait = if self.silent == 1 {
            self.shared.pace * READS_PER_SUBSCRIPTION
        } else {
            pause(self.silent)
        };
        self.not_before = Instant::now() + wait;
        Ok(Step::Again)
    }

    /// Whether the next epoch needs `page` too: it has records after this read's end, or tells of the shard's end.
    fn goes_past_the_end(&self, page: &RecordsPage) -> bool {
        self.subscription.is_some()
            && match (&self.to, page.records.last()) {
                (Some(Offset::After { number, .. }), Some(last)) => {
                    last.sequence_number > *number
                        || (page.next.is_none() && last.sequence_number == *number)
                }
                _ => false,
            }
    }

    /// Leaves the subscription, and the page that belongs to both epochs, to the next epoch's reader.
    fn park(&mut self, page: Option<RecordsPage>) {
        if let Some(mut subscription) = self.subscription.take()
            && self.position != Offset::Ended
        {
            if let Some(page) = page {
                subscription.put_back(page);
            }
            self.shared
                .park(&self.shard.id, self.position.clone(), subscription);
        }
    }

    /// The rows of `page` up to the end of the unit; moves the position past them.
    fn take(&mut self, page: RecordsPage) -> Result<Rows> {
        let mut rows = Rows::default();
        let last = match &self.to {
            Some(Offset::After { number, .. }) => Some(number.clone()),
            _ => None,
        };
        let bound = match &self.to {
            Some(Offset::At(bound)) => Some(bound.clone()),
            _ => None,
        };
        self.at_end = if page.records.is_empty() && page.millis_behind_latest == Some(0) {
            self.at_end + 1
        } else {
            0
        };
        for record in page.records {
            let number = &record.sequence_number;
            if !self.position.is_before(number) {
                continue;
            }
            if last.as_ref().is_some_and(|last| number > last) {
                self.end_is_gone()?;
                return Ok(rows);
            }
            let mut skip = 0;
            if let Offset::At(at) = &self.position {
                if at.sequence_number == *number {
                    skip = at.sub_sequence_number;
                } else {
                    self.shared.data_loss(
                        &self.shard.id,
                        &format!("the record {}", at.sequence_number.as_str()),
                        &format!(
                            "the stream does not have it, and the next record is {}",
                            number.as_str()
                        ),
                    )?;
                }
            }
            // The user records of this record that are before the end, when the end is at one of them.
            let upto = match &bound {
                Some(bound) if *number > bound.sequence_number => Some(0),
                Some(bound) if *number == bound.sequence_number => Some(bound.sub_sequence_number),
                _ => None,
            };
            if let Some(upto) = upto {
                if upto > skip {
                    rows.push(record, &self.shard, skip..upto)?;
                }
                self.finish();
                return Ok(rows);
            }
            let end = after(&record);
            let is_last = last.as_ref() == Some(number);
            rows.push(record, &self.shard, skip..u64::MAX)?;
            self.position = end;
            if is_last {
                self.done = true;
                return Ok(rows);
            }
        }
        if page.next.is_none() || self.at_end >= PAGES_AT_END {
            if last.is_some() {
                self.end_is_gone()?;
            } else if bound.is_some() {
                // The stream need not have a record there: the end came from an option.
                self.finish();
            } else if page.next.is_none() {
                self.position = Offset::Ended;
                self.done = true;
            }
        }
        self.iterator = page.next;
        Ok(rows)
    }

    /// The record the unit ends at was there when the epoch was planned, and is not now.
    fn end_is_gone(&mut self) -> Result<()> {
        if let Some(Offset::After { number, .. }) = &self.to {
            self.shared.data_loss(
                &self.shard.id,
                &format!("the records up to {}", number.as_str()),
                "the stream does not have that record any more",
            )?;
        }
        self.finish();
        Ok(())
    }

    /// Ends the unit at the end it was given.
    fn finish(&mut self) {
        self.position = self.to.clone().unwrap_or(Offset::Ended);
        self.done = true;
    }

    fn batch(&self, rows: Rows) -> Result<RecordBatch> {
        let count = rows.subs.len();
        let mut data = BinaryViewBuilder::with_capacity(count);
        for value in &rows.data {
            data.append_value(value);
        }
        let same = |text: &str| -> ArrayRef {
            Arc::new(std::iter::repeat_n(Some(text), count).collect::<StringViewArray>())
        };
        let columns: Vec<ArrayRef> = vec![
            Arc::new(data.finish()),
            Arc::new(StringViewArray::from_iter_values(rows.keys)),
            Arc::new(StringViewArray::from_iter_values(rows.numbers)),
            Arc::new(Int64Array::from(rows.subs)),
            same(&self.shard.id),
            same(self.shared.options.connection.stream.name()),
            Arc::new(
                TimestampMicrosecondArray::from(rows.arrivals)
                    .with_data_type(DataType::Timestamp.to_arrow()),
            ),
        ];
        RecordBatch::try_new(Arc::clone(&self.schema), columns)
            .map_err(|e| internal(&format!("Kinesis batch: {e}")))
    }
}

impl Rows {
    /// Adds the user records of `record` whose index is in `wanted`.
    fn push(&mut self, record: Record, shard: &Shard, wanted: Range<u64>) -> Result<()> {
        let users = match unpacked(&record, shard)? {
            Unpacked::Plain => vec![(record.partition_key, record.data)],
            Unpacked::Aggregate(users) => users
                .into_iter()
                .map(|u| (u.partition_key, u.data))
                .collect(),
            Unpacked::OtherShard => return Ok(()),
        };
        for ((key, data), sub) in users.into_iter().zip(0_i64..) {
            if !wanted.contains(&sub.unsigned_abs()) {
                continue;
            }
            self.data.push(data);
            self.keys.push(key);
            self.numbers
                .push(record.sequence_number.as_str().to_owned());
            self.subs.push(sub);
            self.arrivals
                .push(record.arrival_ms.map(|ms| ms.saturating_mul(1000)));
        }
        Ok(())
    }
}

impl SplitReader for ShardReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>> {
        self.advance().boxed()
    }

    fn position(&self) -> SourceOffset {
        self.position.encode()
    }
}
