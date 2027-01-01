// SPDX-License-Identifier: Apache-2.0
//! Spark's `rate-micro-batch` source: every epoch holds `rowsPerBatch` rows with consecutive values and
//! one timestamp, `startTimestamp + epoch * advanceMillisPerBatch`.
//!
//! One logical split. Its offset is the next value and the next epoch's timestamp, so an epoch is a
//! function of its two offsets and a replay reads the same rows. `numPartitions` read units share an
//! epoch: unit `p` reads `from + p`, `from + p + numPartitions`, and so on.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, TimestampMicrosecondArray};
use arrow_schema::{Field, Schema, SchemaRef};
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::{
    InternalError, KrishivError, KrishivInvalidFormatOptionValue, KrishivUnsupportedFeature,
};
use krishiv_exec::Result;
use krishiv_types::DataType;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

use crate::source::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};

const FORMAT: &str = "rate-micro-batch";
const SPLIT: &str = "0";
/// Not `rate`'s 2: the two offsets have the same size, so only this tells them apart.
const OFFSET_VERSION: u16 = 3;
/// What both rate sources wrote in development builds, never in a release. Neither reads it: it does not say which
/// of the two wrote it.
const FIRST_OFFSET_VERSION: u16 = 1;
const UNIT_VERSION: u16 = 1;
/// The most `numPartitions` accepted: the planner's partition limit
/// (`krishiv_optimizer::partition_advice::MAX_PARTITIONS`), so the unit list stays small.
const MAX_PARTITIONS: u32 = 10_000;
/// Rows of one [`SplitEvent::Data`] at most, so a large `rowsPerBatch` is not one allocation.
const ROWS_PER_EVENT: usize = 8192;

/// The `rate-micro-batch` source.
#[derive(Debug)]
pub struct RateMicroBatchSource {
    id: SourceId,
    schema: SchemaRef,
    rows_per_batch: i64,
    partitions: u32,
    start_millis: i64,
    advance_millis: i64,
}

impl RateMicroBatchSource {
    /// Spark's name for this source in a progress report (`SourceProgress.description`).
    #[must_use]
    pub fn description(&self) -> String {
        format!(
            "RatePerMicroBatchStream[rowsPerBatch={}, numPartitions={}, startTimestamp={}, \
             advanceMsPerBatch={}]",
            self.rows_per_batch, self.partitions, self.start_millis, self.advance_millis
        )
    }

    /// A source from the reader's options; option names are case-insensitive, as in Spark.
    /// `numPartitions` defaults to 1: the partition count changes no row.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE`, with Spark's message as the reason, when an option is
    /// not an integer or out of range.
    pub fn try_new(id: SourceId, options: &BTreeMap<String, String>) -> Result<Self> {
        let get = |name: &str, default: i64| -> Result<i64> {
            let Some((_, text)) = options.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)) else {
                return Ok(default);
            };
            text.parse()
                .map_err(|_| invalid(name, text, &format!("For input string: \"{text}\"")))
        };
        let positive = |name: &str, value: i64| {
            let reason = format!("Invalid value '{value}'. The option '{name}' must be positive");
            invalid(name, &value.to_string(), &reason)
        };
        let rows_per_batch = get("rowsPerBatch", 0)?;
        if rows_per_batch <= 0 {
            return Err(positive("rowsPerBatch", rows_per_batch));
        }
        let partitions = get("numPartitions", 1)?;
        let partitions = match u32::try_from(partitions) {
            Ok(n) if n > 0 && i32::try_from(n).is_ok() => n,
            _ => return Err(positive("numPartitions", partitions)),
        };
        if partitions > MAX_PARTITIONS {
            let reason = format!(
                "Invalid value '{partitions}'. The option 'numPartitions' must be at most {MAX_PARTITIONS}"
            );
            return Err(invalid("numPartitions", &partitions.to_string(), &reason));
        }
        let start_millis = get("startTimestamp", 0)?;
        if start_millis < 0 {
            let reason = format!(
                "Invalid value '{start_millis}'. The option 'startTimestamp' must be non-negative"
            );
            return Err(invalid(
                "startTimestamp",
                &start_millis.to_string(),
                &reason,
            ));
        }
        Ok(Self {
            id,
            schema: Arc::new(Schema::new(vec![
                Field::new("timestamp", DataType::Timestamp.to_arrow(), true),
                Field::new("value", DataType::Long.to_arrow(), true),
            ])),
            rows_per_batch,
            partitions,
            start_millis,
            advance_millis: get("advanceMillisPerBatch", 1000)?,
        })
    }

    fn cut(
        &self,
        start: &BTreeMap<SplitId, SourceOffset>,
    ) -> Result<BTreeMap<SplitId, SourceOffset>> {
        start
            .iter()
            .map(|(split, offset)| {
                let at = Position::decode(offset)?;
                let end = at
                    .value
                    .checked_add(self.rows_per_batch)
                    .zip(at.millis.checked_add(self.advance_millis))
                    .ok_or_else(|| internal("the rate source's offset overflowed"))?;
                let end = Position {
                    value: end.0,
                    millis: end.1,
                };
                Ok((split.clone(), end.encode()))
            })
            .collect()
    }

    fn units(
        &self,
        split: &SplitId,
        from: &SourceOffset,
        to: Option<&SourceOffset>,
    ) -> Result<Vec<ReadUnit>> {
        let from = Position::decode(from)?;
        let to = Position::decode(
            to.ok_or_else(|| internal("rate-micro-batch has no unbounded read"))?,
        )?;
        // One unit per partition, but never more units than rows in the epoch: `numPartitions` is
        // bounded by the rows, not by the option, so a huge option cannot allocate a huge unit list.
        let rows = to.value.saturating_sub(from.value).max(1);
        let partitions = u32::try_from(rows).map_or(self.partitions, |r| r.min(self.partitions));
        Ok((0..partitions)
            .map(|index| {
                let mut bytes = Vec::with_capacity(36);
                for field in [from.value, from.millis, to.value, to.millis] {
                    bytes.extend_from_slice(&field.to_le_bytes());
                }
                bytes.extend_from_slice(&partitions.to_le_bytes());
                ReadUnit {
                    split: split.clone(),
                    index,
                    version: UNIT_VERSION,
                    descriptor: bytes.into(),
                }
            })
            .collect())
    }

    fn open(&self, unit: &ReadUnit) -> Result<Box<dyn SplitReader>> {
        let bytes: &[u8] = &unit.descriptor;
        let (fields, partitions) = match bytes.split_last_chunk::<4>() {
            Some((fields, last)) if unit.version == UNIT_VERSION && fields.len() == 32 => {
                (fields, u32::from_le_bytes(*last))
            }
            _ => return Err(internal("not a rate-micro-batch read unit")),
        };
        let (from, to) = fields.split_at(16);
        let from = Position::from_bytes(from)?;
        let to = Position::from_bytes(to)?;
        if partitions == 0 || unit.index >= partitions {
            return Err(internal(
                "a rate read unit's index is outside its partitions",
            ));
        }
        Ok(Box::new(RateReader {
            schema: Arc::clone(&self.schema),
            next: from
                .value
                .checked_add(i64::from(unit.index))
                .filter(|v| *v < to.value),
            step: i64::from(partitions),
            from,
            to,
        }))
    }
}

impl StreamSource for RateMicroBatchSource {
    fn id(&self) -> SourceId {
        self.id
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn replayable(&self) -> bool {
        true
    }

    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        ready(Ok(vec![SplitId::new(SPLIT)])).boxed()
    }

    fn initial_offset(
        &self,
        _split: SplitId,
        _at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>> {
        let start = Position {
            value: 0,
            millis: self.start_millis,
        };
        ready(Ok(start.encode())).boxed()
    }

    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        _limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        ready(self.cut(start)).boxed()
    }

    fn head(
        &self,
        cut: &BTreeMap<SplitId, SourceOffset>,
    ) -> Option<BTreeMap<SplitId, SourceOffset>> {
        Some(cut.clone())
    }

    fn reached(&self, _split: &SplitId, at: &SourceOffset, head: &SourceOffset) -> bool {
        matches!((Position::decode(at), Position::decode(head)), (Ok(at), Ok(head)) if at.value >= head.value)
    }

    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>>> {
        ready(self.units(&split, &from, to.as_ref())).boxed()
    }

    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        ready(self.open(&unit)).boxed()
    }

    fn combine_positions(
        &self,
        _split: SplitId,
        _units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        Err(internal(
            "rate-micro-batch does not run in the continuous profile",
        ))
    }

    fn committed<'a>(
        &'a self,
        _offsets: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<()>> {
        ready(Ok(())).boxed()
    }

    fn committed_is_destructive(&self) -> bool {
        false
    }
}

#[derive(Debug, Clone, Copy)]
struct Position {
    value: i64,
    millis: i64,
}

impl Position {
    fn encode(self) -> SourceOffset {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&self.value.to_le_bytes());
        bytes[8..].copy_from_slice(&self.millis.to_le_bytes());
        SourceOffset::new(OFFSET_VERSION, &bytes)
    }

    fn decode(offset: &SourceOffset) -> Result<Self> {
        if [FIRST_OFFSET_VERSION, 2].contains(&offset.version) {
            return Err(KrishivUnsupportedFeature {
                feature: "a restart from a checkpoint of another source type (`rate`), or of a development \
                          build that did not record the type"
                    .into(),
            }
            .into());
        }
        if offset.version != OFFSET_VERSION {
            return Err(internal("a rate offset of an unknown version"));
        }
        Self::from_bytes(&offset.bytes)
    }

    fn from_bytes(bytes: &[u8]) -> Result<Self> {
        match (bytes.first_chunk::<8>(), bytes.last_chunk::<8>()) {
            (Some(value), Some(millis)) if bytes.len() == 16 => Ok(Self {
                value: i64::from_le_bytes(*value),
                millis: i64::from_le_bytes(*millis),
            }),
            _ => Err(internal("a rate offset is 16 bytes")),
        }
    }
}

struct RateReader {
    schema: SchemaRef,
    next: Option<i64>,
    step: i64,
    from: Position,
    to: Position,
}

impl RateReader {
    fn read(&mut self) -> Result<SplitEvent> {
        let Some(first) = self.next else {
            return Ok(SplitEvent::End);
        };
        let micros = self
            .from
            .millis
            .checked_mul(1000)
            .ok_or_else(|| internal("the rate source's timestamp overflowed"))?;
        let mut values = Vec::new();
        let mut next = Some(first);
        while let Some(value) = next.filter(|_| values.len() < ROWS_PER_EVENT) {
            values.push(value);
            next = value.checked_add(self.step).filter(|v| *v < self.to.value);
        }
        let timestamps = TimestampMicrosecondArray::from_value(micros, values.len());
        let timestamps = timestamps.with_data_type(DataType::Timestamp.to_arrow());
        let data = RecordBatch::try_new(
            Arc::clone(&self.schema),
            vec![Arc::new(timestamps), Arc::new(Int64Array::from(values))],
        )
        .map_err(|e| internal(&e.to_string()))?;
        self.next = next;
        Ok(SplitEvent::Data(Batch::new(data)))
    }
}

impl SplitReader for RateReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>> {
        ready(self.read()).boxed()
    }

    fn position(&self) -> SourceOffset {
        if self.next.is_some() {
            self.from.encode()
        } else {
            self.to.encode()
        }
    }
}

fn invalid(option: &str, value: &str, reason: &str) -> KrishivError {
    KrishivInvalidFormatOptionValue {
        value: format!("'{value}'"),
        option: format!("\"{option}\""),
        format: format!("\"{FORMAT}\""),
        reason: reason.to_owned(),
    }
    .into()
}

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_offset_that_names_this_source_is_read() {
        let at = |version| Position::decode(&SourceOffset::new(version, &[0; 16]));
        assert!(at(3).is_ok());
        for version in [FIRST_OFFSET_VERSION, 2] {
            let refused = at(version).map(|_| ()).unwrap_err().to_string();
            assert!(refused.contains("another source type"), "{refused}");
        }
    }
}
