// SPDX-License-Identifier: Apache-2.0
//! The reader of one Kafka read unit: the records of one partition in `[from, to)`, as Arrow
//! batches in Spark's Kafka schema. `to` is `i64::MAX` for an open-ended unit.
//!
//! Missing records follow Spark's `KafkaDataConsumer`: an offset the broker no longer has
//! (`OFFSET_OUT_OF_RANGE`) or a gap below the partition's earliest offset is data loss
//! (`KAFKA_DATA_LOSS.COULD_NOT_READ_OFFSET_RANGE` with `failOnDataLoss`, else a warning and the
//! reader skips ahead); a gap at or above the earliest offset is records the reader cannot see
//! (compaction, transaction markers, aborted transactions) and is skipped silently.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{
    ArrayRef, BinaryViewArray, Int32Array, Int64Array, ListArray, RecordBatch, StringViewArray,
    StructArray, TimestampMicrosecondArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType as ArrowType, SchemaRef};
use futures::FutureExt;
use futures::future::BoxFuture;
use krafka::admin::{ListOffsetsOptions, OffsetSpec, TopicPartition};
use krafka::consumer::{AutoOffsetReset, Consumer, IsolationLevel};
use krafka::{ConsumerRecord, Kafka, KrafkaError, TimestampType};
use krishiv_common::error::{KafkaDataLossCouldNotReadOffsetRange, KafkaMalformedRecordTimestamp};
use krishiv_common::secret::REDACTED;
use krishiv_exec::Result;
use krishiv_stream::{SourceGap, SplitEvent, SplitReader};
use krishiv_types::DataType;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SourceSplit, SplitId};

use crate::options::{Hidden, KafkaOptions};
use crate::source::{Tp, encode_offset, headers_type, internal, name, unknown_partition};

/// How long one `next` waits for records before it reports the split idle.
const POLL: Duration = Duration::from_millis(100);

/// Reads `[from, to)` of one partition.
pub(crate) struct KafkaReader {
    kafka: Kafka,
    consumer: Consumer,
    source: SourceId,
    tp: Tp,
    /// The next offset to read.
    position: i64,
    to: i64,
    schema: SchemaRef,
    include_headers: bool,
    read_committed: bool,
    fail_on_data_loss: bool,
    /// `kafka.group.id` is set.
    has_group: bool,
    hidden: Hidden,
    lost: Arc<AtomicBool>,
    /// `kafkaConsumer.pollTimeoutMs`.
    poll_timeout: Duration,
    /// How long the polls have waited since the position last moved. Only time spent polling
    /// counts, not the time the task leaves the reader alone.
    waited: Duration,
    /// A split without an end was behind the log at the last timeout. Its wait may have been idle
    /// until then, so only a second timeout at the same position is a failure.
    behind: bool,
    /// `fetchOffset.numRetries` and `fetchOffset.retryIntervalMs`.
    offset_attempts: u32,
    offset_retry_interval: Duration,
    /// How often the broker has said, in a row, that the partition does not exist. A field, so that
    /// a `next` that is dropped while it waits to ask again does not start over.
    unknown_answers: u32,
    /// The consumer may not be at `position`: a `next` failed or was dropped after its poll, or the
    /// position was moved. The next `step` seeks first, or those records would be skipped.
    reseek: bool,
    /// The last poll was refused: the broker does not have the position.
    refused: bool,
    /// The log was cut back below the position, or the topic was created again: what is at the
    /// position now is not what followed the records already read. A field, so that a `next` that is
    /// dropped or fails before it has dealt with it does not forget it: the seek would hide it.
    truncated: bool,
    /// The positions a split without an end went back from, since the last
    /// [`SplitReader::take_gaps`]: the coordinator cannot tell it from the position, which may have
    /// reached the same number again.
    gaps: Vec<SourceGap>,
    /// What [`SplitReader::requests`] returns.
    requests: Requests,
}

/// Counts the fetches of a consumer with one partition, which has one under way at most.
///
/// The client reports a fetch that failed (a lost connection, a leader that moved) only in its log,
/// but it then waits before the next one, for at least as long as a poll takes ([`POLL`]): a poll
/// without records that ends with no fetch under way had one that failed. Two cases still count as
/// good: a leader that moved and named the new one, and a failure in a poll that a barrier dropped.
#[derive(Debug, Default)]
struct Requests {
    sent: u64,
    failed: u64,
    /// The `sent` that the last failure was counted at, so that a long wait counts once.
    failed_at: u64,
}

impl Requests {
    fn sent(&mut self, sent: u64, failed: bool) {
        self.sent = sent;
        if failed && self.failed_at != sent {
            self.failed_at = sent;
            self.failed += 1;
        }
    }

    fn good(&self) -> u64 {
        self.sent.saturating_sub(self.failed)
    }
}

impl KafkaReader {
    /// A consumer assigned to the partition and positioned at `from`.
    pub(crate) async fn open(
        kafka: Kafka,
        options: &KafkaOptions,
        source: SourceId,
        tp: Tp,
        (from, to): (i64, i64),
        schema: SchemaRef,
        lost: Arc<AtomicBool>,
    ) -> Result<Self> {
        let isolation = if options.read_committed {
            IsolationLevel::ReadCommitted
        } else {
            IsolationLevel::ReadUncommitted
        };
        let consumer = kafka
            .consumer_without_group()
            .properties(&options.client)
            .map_err(|e| {
                options
                    .hidden
                    .client_error("apply the Kafka client options", &e)
            })?
            .auto_offset_reset(AutoOffsetReset::None)
            .enable_auto_commit(false)
            .isolation_level(isolation)
            .build()
            .await
            .map_err(|e| options.hidden.client_error("create the consumer", &e))?;
        consumer
            .assign(&tp.0, vec![tp.1])
            .await
            .map_err(|e| options.hidden.client_error("assign the partition", &e))?;
        consumer
            .seek(&tp.0, tp.1, from)
            .await
            .map_err(|e| options.hidden.client_error("seek", &e))?;
        Ok(Self {
            kafka,
            consumer,
            source,
            tp,
            position: from,
            to,
            schema,
            include_headers: options.include_headers,
            read_committed: options.read_committed,
            fail_on_data_loss: options.fail_on_data_loss,
            has_group: options.group_id.is_some(),
            hidden: options.hidden.clone(),
            lost,
            poll_timeout: options.poll_timeout,
            waited: Duration::ZERO,
            behind: false,
            offset_attempts: options.offset_attempts,
            offset_retry_interval: options.offset_retry_interval,
            unknown_answers: 0,
            reseek: false,
            refused: false,
            truncated: false,
            gaps: Vec::new(),
            requests: Requests::default(),
        })
    }

    async fn step(&mut self) -> Result<SplitEvent> {
        if self.position >= self.to {
            return Ok(SplitEvent::End);
        }
        if self.truncated {
            self.restart_truncated().await?;
            return Ok(self.nothing());
        }
        if self.reseek {
            self.seek(self.position).await?;
            self.reseek = false;
        }
        let (start, asked) = (self.position, Instant::now());
        let records = match self.consumer.poll(POLL).await {
            Ok(records) => records,
            Err(KrafkaError::NoOffset { .. }) => {
                self.reseek = true;
                self.refused = true;
                self.out_of_range().await?;
                // An offset that is refused although it is in range counts as a wait, so that the
                // timeout ends a refusal that does not go away.
                self.count_wait(start, asked).await?;
                return Ok(self.nothing());
            }
            Err(e) => return Err(self.hidden.client_error("poll", &e)),
        };
        self.refused = false;
        // The consumer is past these records now. `self.position` moves only once their batch is
        // built, with no await in between, so that a `next` that fails or is dropped reads them
        // again.
        self.reseek = !records.is_empty();
        // When the broker says that the log was truncated (KIP-320), the client goes back to where
        // it was cut and reports nothing. Records written there since would be skipped below as
        // already read. The records are checked before the await, so that a `next` dropped there
        // does not forget it.
        self.truncated = self.went_back(records.iter().map(|r| r.offset), None);
        let next = self.consumer.position(&self.tp.0, self.tp.1).await;
        if self.truncated || self.went_back(records.iter().map(|r| r.offset), next) {
            self.truncated = true;
            self.restart_truncated().await?;
            return Ok(self.nothing());
        }
        // Counted here only: a poll that was dropped, refused or sent back may have an answer this
        // reader has not dealt with.
        if self.is_open_ended() {
            let client = self.consumer.metrics().consumer;
            let failed = records.is_empty() && client.fetching.active == 0;
            self.requests.sent(client.fetches, failed);
        }
        let mut position = start;
        let mut kept = Vec::with_capacity(records.len());
        let mut earliest = None;
        for record in records {
            if record.offset < position {
                continue;
            }
            if record.offset > position {
                let earliest = match earliest {
                    Some(e) => e,
                    None => *earliest.insert(self.earliest().await?),
                };
                if earliest > position {
                    self.lose(position, record.offset.min(self.to))?;
                }
            }
            if record.offset >= self.to {
                position = self.to;
                break;
            }
            position = record.offset + 1;
            kept.push(record);
        }
        // The consumer's position can pass records the reader never sees (transaction markers,
        // aborted records); follow it, never past `to`.
        if let Some(next) = next {
            position = position.max(next.min(self.to));
        }
        let batch = if kept.is_empty() {
            None
        } else {
            Some(self.batch(&kept)?)
        };
        self.position = position;
        self.reseek = false;
        // Does not wait when the position moved, as it has if there is a batch.
        self.count_wait(start, asked).await?;
        Ok(batch.map_or_else(|| self.nothing(), |b| SplitEvent::Data(Batch::new(b))))
    }

    /// Whether the consumer went back during a poll that returned the records at `offsets` and left
    /// it at `next`. A bounded read that has all its records does not care what came after.
    fn went_back(&self, offsets: impl Iterator<Item = i64>, next: Option<i64>) -> bool {
        let mut position = self.position;
        for offset in offsets {
            if offset < position {
                return true;
            }
            position = offset + 1;
        }
        position < self.to && next.is_some_and(|next| next < position)
    }

    /// Goes on after the log was truncated below the position: a split without an end reads again
    /// from the earliest offset, a bounded one reads what its offsets hold now.
    async fn restart_truncated(&mut self) -> Result<()> {
        if self.fail_on_data_loss {
            return Err(self.loss_error(self.position, self.to));
        }
        match self.range().await? {
            None => self.partition_gone()?,
            Some((earliest, latest)) if self.is_open_ended() => self.restart(earliest, latest),
            Some((earliest, latest)) if self.position < earliest || self.position >= latest => {
                self.skip_lost(earliest, latest).await?;
            }
            Some(_) => {
                self.lost.store(true, Ordering::Relaxed);
                tracing::warn!(
                    partition = %name(&self.tp),
                    "The log was truncated below the position {} and written again. Reading goes \
                     on there. Some data may have been lost.",
                    self.position
                );
                self.reseek = true;
            }
        }
        self.truncated = false;
        self.behind = false;
        self.waited = Duration::ZERO;
        Ok(())
    }

    /// Reads a truncated log again from its earliest offset.
    fn restart(&mut self, earliest: i64, latest: i64) {
        self.lost.store(true, Ordering::Relaxed);
        tracing::warn!(
            partition = %name(&self.tp),
            "The log was truncated below the position {}, or the topic was created again; it ends \
             at {latest} now. Reading starts again at {earliest}. Some data may have been lost or \
             may be read twice.",
            self.position
        );
        self.gaps.push(SourceGap {
            split: SourceSplit {
                source: self.source,
                split: SplitId::new(&name(&self.tp)),
            },
            from: encode_offset(self.position),
            // The old log is gone, and how much of it was unread with it.
            missing: None,
        });
        self.position = earliest;
        self.reseek = true;
    }

    /// The event of a poll without records.
    fn nothing(&self) -> SplitEvent {
        if self.position >= self.to {
            SplitEvent::End
        } else {
            SplitEvent::Idle
        }
    }

    /// Counts the time since `asked` as waited, unless the position has moved from `start`.
    async fn count_wait(&mut self, start: i64, asked: Instant) -> Result<()> {
        if self.position == start {
            self.waited += asked.elapsed();
            if self.waited < self.poll_timeout {
                return Ok(());
            }
            self.timed_out().await?;
        }
        if self.position != start {
            self.behind = false;
        }
        self.waited = Duration::ZERO;
        Ok(())
    }

    /// The polls returned nothing for `kafkaConsumer.pollTimeoutMs`. As Spark, data loss when the
    /// broker no longer has the position (the consumer reports nothing for a deleted topic), an
    /// error otherwise. A split without an end that has read the whole log only waits, and fails
    /// only when it stays behind for a further timeout.
    async fn timed_out(&mut self) -> Result<()> {
        let Some((earliest, latest)) = self.range().await? else {
            return self.partition_gone();
        };
        let at_end = self.position == latest && self.is_open_ended();
        // A refusal at the end of the log is no wait for new records: none would be read.
        if at_end && !self.refused {
            self.behind = false;
            return Ok(());
        }
        if !at_end && (self.position < earliest || self.position >= latest) {
            return self.skip_lost(earliest, latest).await;
        }
        if self.is_open_ended() && !self.behind {
            // The records may have arrived after the last poll.
            self.behind = true;
            return Ok(());
        }
        Err(self.hidden.client_error(
            "poll",
            &format!(
                "cannot fetch the record at offset {} of {} in {} milliseconds",
                self.position,
                name(&self.tp),
                self.poll_timeout.as_millis()
            ),
        ))
    }

    /// The broker no longer has the reader's position (Spark's `OffsetOutOfRangeException`).
    async fn out_of_range(&mut self) -> Result<()> {
        if self.fail_on_data_loss {
            return Err(self.loss_error(self.position, self.to));
        }
        match self.range().await? {
            Some((earliest, latest)) => self.skip_lost(earliest, latest).await,
            None => self.partition_gone(),
        }
    }

    fn partition_gone(&mut self) -> Result<()> {
        if self.is_open_ended() && !self.fail_on_data_loss {
            // No end to skip to: the position stays, for a restart to decide.
            return Err(self.no_partition());
        }
        self.lose(self.position, self.to)?;
        self.position = self.to;
        Ok(())
    }

    /// Goes on after a position the log `[earliest, latest)` does not have.
    async fn skip_lost(&mut self, earliest: i64, latest: i64) -> Result<()> {
        if self.fail_on_data_loss {
            return Err(self.loss_error(self.position, self.to));
        }
        if self.is_open_ended() {
            return self.reposition(earliest, latest).await;
        }
        let next = if self.position >= latest || earliest >= self.to {
            self.to
        } else {
            // An offset at or above the earliest that is out of range anyway: skip to `to` rather
            // than ask for it again (Spark retries it).
            let next = earliest.max(self.position);
            if next <= self.position { self.to } else { next }
        };
        self.lose(self.position, next)?;
        self.position = next;
        self.reseek = true;
        Ok(())
    }

    /// Where a split without an end goes on after its position was refused. Its end is not an
    /// offset: as a position it would stop the partition for good.
    async fn reposition(&mut self, earliest: i64, latest: i64) -> Result<()> {
        let next = if self.position < earliest {
            self.lose(self.position, earliest)?;
            earliest
        } else if self.position > latest {
            self.restart(earliest, latest);
            return Ok(());
        } else {
            // In range by now: ask again, not in a tight loop. `count_wait` ends it.
            tokio::time::sleep(POLL).await;
            self.position
        };
        self.position = next;
        self.reseek = true;
        Ok(())
    }

    async fn seek(&self, offset: i64) -> Result<()> {
        self.consumer
            .seek(&self.tp.0, self.tp.1, offset)
            .await
            .map_err(|e| self.hidden.client_error("seek", &e))
    }

    fn is_open_ended(&self) -> bool {
        self.to == i64::MAX
    }

    /// Records in `[from, until)` are gone: Spark's `reportDataLoss`.
    fn lose(&self, from: i64, until: i64) -> Result<()> {
        if self.fail_on_data_loss {
            return Err(self.loss_error(from, until));
        }
        self.lost.store(true, Ordering::Relaxed);
        tracing::warn!(
            partition = %name(&self.tp),
            "Skip missing records in [{from}, {until}). Some data may have been lost because they \
             are not available in Kafka any more; either the data was aged out by Kafka or the \
             topic may have been deleted before all the data in the topic was processed. If you \
             want your streaming query to fail on such cases, set the source option \
             \"failOnDataLoss\" to \"true\"."
        );
        Ok(())
    }

    fn loss_error(&self, from: i64, until: i64) -> krishiv_common::error::KrishivError {
        KafkaDataLossCouldNotReadOffsetRange {
            start_offset: from.to_string(),
            end_offset: if until == i64::MAX {
                "latest".to_owned()
            } else {
                until.to_string()
            },
            topic_partition: name(&self.tp),
            // Spark names the group; the value of a `kafka.*` option is never shown.
            group_id: if self.has_group { REDACTED } else { "null" }.to_owned(),
        }
        .into()
    }

    async fn earliest(&mut self) -> Result<i64> {
        self.list(OffsetSpec::Earliest)
            .await?
            .ok_or_else(|| self.no_partition())
    }

    fn no_partition(&self) -> krishiv_common::error::KrishivError {
        self.hidden.client_error(
            "list the offsets",
            &format!("the partition {} does not exist", name(&self.tp)),
        )
    }

    /// The earliest and the latest offset, or `None` when the partition does not exist.
    async fn range(&mut self) -> Result<Option<(i64, i64)>> {
        let Some(earliest) = self.list(OffsetSpec::Earliest).await? else {
            return Ok(None);
        };
        let latest = self.list(OffsetSpec::Latest).await?;
        Ok(latest.map(|latest| (earliest, latest)))
    }

    /// The offset, or `None` when the partition does not exist. A broker with stale metadata can
    /// say so of a partition that does, so it is asked `fetchOffset.numRetries` times.
    async fn list(&mut self, spec: OffsetSpec) -> Result<Option<i64>> {
        loop {
            let offset = match self.list_once(spec).await {
                Ok(offset) => offset,
                Err(e) => {
                    self.unknown_answers = 0;
                    return Err(e);
                }
            };
            if offset.is_none() {
                self.unknown_answers += 1;
                if self.unknown_answers < self.offset_attempts {
                    tokio::time::sleep(self.offset_retry_interval).await;
                    continue;
                }
            }
            self.unknown_answers = 0;
            return Ok(offset);
        }
    }

    /// The offset, or `None` when the partition does not exist.
    async fn list_once(&self, spec: OffsetSpec) -> Result<Option<i64>> {
        let tp = TopicPartition::new(self.tp.0.clone(), self.tp.1);
        let options = ListOffsetsOptions::default().read_committed(self.read_committed);
        let mut listed = self
            .kafka
            .admin()
            .list_offsets([(tp.clone(), spec)], options)
            .await
            .map_err(|e| self.hidden.client_error("list the offsets", &e))?;
        match listed.remove(&tp) {
            Some(Ok(offset)) => Ok(Some(offset.offset)),
            Some(Err(e)) if unknown_partition(&e) => Ok(None),
            Some(Err(e)) => Err(self.hidden.client_error("list the offsets", &e)),
            None => Err(self
                .hidden
                .client_error("list the offsets", &"no answer for the partition")),
        }
    }

    fn batch(&self, records: &[ConsumerRecord]) -> Result<RecordBatch> {
        let n = records.len();
        let mut keys = BinaryViewBuilder::with_capacity(n);
        let mut values = BinaryViewBuilder::with_capacity(n);
        let mut timestamps = Vec::with_capacity(n);
        for r in records {
            keys.append_option(r.key.as_deref());
            values.append_option(r.value.as_deref());
            let micros = r.timestamp.checked_mul(1000).ok_or_else(|| {
                krishiv_common::error::KrishivError::from(KafkaMalformedRecordTimestamp {
                    topic: r.topic.to_string(),
                    partition: r.partition.to_string(),
                    offset: r.offset.to_string(),
                    timestamp: r.timestamp.to_string(),
                })
            })?;
            timestamps.push(micros);
        }
        let topic: StringViewArray = std::iter::repeat_n(Some(self.tp.0.as_str()), n).collect();
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(keys.finish()),
            Arc::new(values.finish()),
            Arc::new(topic),
            Arc::new(Int32Array::from(vec![self.tp.1; n])),
            Arc::new(Int64Array::from_iter_values(
                records.iter().map(|r| r.offset),
            )),
            Arc::new(
                TimestampMicrosecondArray::from(timestamps)
                    .with_data_type(DataType::Timestamp.to_arrow()),
            ),
            Arc::new(Int32Array::from_iter_values(
                records.iter().map(|r| timestamp_type(r.timestamp_type)),
            )),
        ];
        if self.include_headers {
            columns.push(headers(records)?);
        }
        RecordBatch::try_new(Arc::clone(&self.schema), columns)
            .map_err(|e| internal(&format!("Kafka batch: {e}")))
    }
}

/// Spark's `timestampType`: Kafka's `TimestampType.id`.
fn timestamp_type(t: TimestampType) -> i32 {
    match t {
        TimestampType::CreateTime => 0,
        TimestampType::LogAppendTime => 1,
        // Kafka's `TimestampType.NO_TIMESTAMP_TYPE`.
        _ => -1,
    }
}

/// The `headers` column: one list of `(key, value)` per record, never null (Spark gives an empty
/// array for a record without headers).
fn headers(records: &[ConsumerRecord]) -> Result<ArrayRef> {
    let ArrowType::List(item) = headers_type().to_arrow() else {
        return Err(internal("Kafka headers type is not a list"));
    };
    let ArrowType::Struct(fields) = item.data_type().clone() else {
        return Err(internal("Kafka header type is not a struct"));
    };
    let mut keys = StringViewBuilder::new();
    let mut values = BinaryViewBuilder::new();
    let mut lengths = Vec::with_capacity(records.len());
    for r in records {
        let mut count = 0;
        for (key, value) in r.headers.iter() {
            keys.append_value(key);
            values.append_option(value.map(AsRef::<[u8]>::as_ref));
            count += 1;
        }
        lengths.push(count);
    }
    let keys: StringViewArray = keys.finish();
    let values: BinaryViewArray = values.finish();
    let entries = StructArray::try_new(fields, vec![Arc::new(keys), Arc::new(values)], None)
        .map_err(|e| internal(&format!("Kafka headers: {e}")))?;
    let list = ListArray::try_new(
        item,
        OffsetBuffer::from_lengths(lengths),
        Arc::new(entries),
        None,
    )
    .map_err(|e| internal(&format!("Kafka headers: {e}")))?;
    Ok(Arc::new(list))
}

impl SplitReader for KafkaReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>> {
        self.step().boxed()
    }

    fn position(&self) -> SourceOffset {
        encode_offset(self.position.min(self.to))
    }

    fn take_gaps(&mut self) -> Vec<SourceGap> {
        std::mem::take(&mut self.gaps)
    }

    fn requests(&self) -> Option<u64> {
        self.is_open_ended().then(|| self.requests.good())
    }
}
