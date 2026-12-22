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
use krishiv_exec::Result;
use krishiv_stream::{SplitEvent, SplitReader};
use krishiv_types::DataType;
use krishiv_types::batch::Batch;
use krishiv_types::stream::SourceOffset;

use crate::options::{KafkaOptions, client_error};
use crate::source::{Tp, encode_offset, headers_type, internal, name, unknown_partition};

/// How long one `next` waits for records before it reports the split idle.
const POLL: Duration = Duration::from_millis(100);

/// Reads `[from, to)` of one partition.
pub(crate) struct KafkaReader {
    kafka: Kafka,
    consumer: Consumer,
    tp: Tp,
    /// The next offset to read.
    position: i64,
    to: i64,
    schema: SchemaRef,
    include_headers: bool,
    read_committed: bool,
    fail_on_data_loss: bool,
    group_id: Option<String>,
    lost: Arc<AtomicBool>,
    /// `kafkaConsumer.pollTimeoutMs`.
    poll_timeout: Duration,
    /// How long the polls have waited since the position last moved. Only time spent polling
    /// counts, not the time the task leaves the reader alone.
    waited: Duration,
}

impl KafkaReader {
    /// A consumer assigned to the partition and positioned at `from`.
    pub(crate) async fn open(
        kafka: Kafka,
        options: &KafkaOptions,
        tp: Tp,
        from: i64,
        to: i64,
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
            .map_err(|e| client_error("apply the Kafka client options", &e))?
            .auto_offset_reset(AutoOffsetReset::None)
            .enable_auto_commit(false)
            .isolation_level(isolation)
            .build()
            .await
            .map_err(|e| client_error("create the consumer", &e))?;
        consumer
            .assign(&tp.0, vec![tp.1])
            .await
            .map_err(|e| client_error("assign the partition", &e))?;
        consumer
            .seek(&tp.0, tp.1, from)
            .await
            .map_err(|e| client_error("seek", &e))?;
        Ok(Self {
            kafka,
            consumer,
            tp,
            position: from,
            to,
            schema,
            include_headers: options.include_headers,
            read_committed: options.read_committed,
            fail_on_data_loss: options.fail_on_data_loss,
            group_id: options.group_id.clone(),
            lost,
            poll_timeout: options.poll_timeout,
            waited: Duration::ZERO,
        })
    }

    async fn step(&mut self) -> Result<SplitEvent> {
        if self.position >= self.to {
            return Ok(SplitEvent::End);
        }
        let (start, asked) = (self.position, Instant::now());
        let records = match self.consumer.poll(POLL).await {
            Ok(records) => records,
            Err(KrafkaError::NoOffset { .. }) => {
                self.out_of_range().await?;
                self.waited = Duration::ZERO;
                return Ok(if self.position >= self.to {
                    SplitEvent::End
                } else {
                    SplitEvent::Idle
                });
            }
            Err(e) => return Err(client_error("poll", &e)),
        };
        let mut kept = Vec::with_capacity(records.len());
        let mut earliest = None;
        for record in records {
            if record.offset < self.position {
                continue;
            }
            if record.offset > self.position {
                let earliest = match earliest {
                    Some(e) => e,
                    None => *earliest.insert(self.earliest().await?),
                };
                if earliest > self.position {
                    let until = record.offset.min(self.to);
                    self.lose(self.position, until)?;
                }
            }
            if record.offset >= self.to {
                self.position = self.to;
                break;
            }
            self.position = record.offset + 1;
            kept.push(record);
        }
        self.advance_to_consumer().await;
        if self.position > start {
            self.waited = Duration::ZERO;
        } else {
            self.waited += asked.elapsed();
            if self.waited >= self.poll_timeout {
                self.timed_out().await?;
                self.waited = Duration::ZERO;
            }
        }
        if kept.is_empty() {
            return Ok(if self.position >= self.to {
                SplitEvent::End
            } else {
                SplitEvent::Idle
            });
        }
        Ok(SplitEvent::Data(Batch::new(self.batch(&kept)?)))
    }

    /// The consumer's position can pass records the reader never sees (transaction markers,
    /// aborted records); follow it, never past `to`.
    async fn advance_to_consumer(&mut self) {
        if let Some(next) = self.consumer.position(&self.tp.0, self.tp.1).await {
            self.position = self.position.max(next.min(self.to));
        }
    }

    /// The polls returned nothing for `kafkaConsumer.pollTimeoutMs`. As Spark, data loss when the
    /// broker no longer has the position (the consumer reports nothing for a deleted topic), an
    /// error otherwise. A split without an end that has read the whole log only waits.
    async fn timed_out(&mut self) -> Result<()> {
        let earliest = self.list_if_known(OffsetSpec::Earliest).await?;
        let latest = self.list_if_known(OffsetSpec::Latest).await?;
        let (Some(earliest), Some(latest)) = (earliest, latest) else {
            self.lose(self.position, self.to)?;
            self.position = self.to;
            return Ok(());
        };
        if self.position == latest && self.to == i64::MAX {
            return Ok(());
        }
        if self.position < earliest || self.position >= latest {
            return self.out_of_range().await;
        }
        Err(client_error(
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
        let earliest = self.earliest().await?;
        let latest = self.list(OffsetSpec::Latest).await?;
        let next = if self.position >= latest || earliest >= self.to {
            self.to
        } else {
            // An offset at or above the earliest that is out of range anyway: skip to `to` rather
            // than seek to it again (Spark retries it).
            let next = earliest.max(self.position);
            if next <= self.position { self.to } else { next }
        };
        self.lose(self.position, next)?;
        if next < self.to {
            self.consumer
                .seek(&self.tp.0, self.tp.1, next)
                .await
                .map_err(|e| client_error("seek", &e))?;
        }
        self.position = next;
        Ok(())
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
            end_offset: until.to_string(),
            topic_partition: name(&self.tp),
            group_id: self.group_id.clone().unwrap_or_else(|| "null".to_owned()),
        }
        .into()
    }

    async fn earliest(&self) -> Result<i64> {
        self.list(OffsetSpec::Earliest).await
    }

    async fn list(&self, spec: OffsetSpec) -> Result<i64> {
        self.list_if_known(spec).await?.ok_or_else(|| {
            client_error(
                "list the offsets",
                &format!("the partition {} does not exist", name(&self.tp)),
            )
        })
    }

    /// The offset, or `None` when the partition does not exist.
    async fn list_if_known(&self, spec: OffsetSpec) -> Result<Option<i64>> {
        let tp = TopicPartition::new(self.tp.0.clone(), self.tp.1);
        let options = ListOffsetsOptions::default().read_committed(self.read_committed);
        let mut listed = self
            .kafka
            .admin()
            .list_offsets([(tp.clone(), spec)], options)
            .await
            .map_err(|e| client_error("list the offsets", &e))?;
        match listed.remove(&tp) {
            Some(Ok(offset)) => Ok(Some(offset.offset)),
            Some(Err(e)) if unknown_partition(&e) => Ok(None),
            Some(Err(e)) => Err(client_error("list the offsets", &e)),
            None => Err(client_error(
                "list the offsets",
                &"no answer for the partition",
            )),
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
}
