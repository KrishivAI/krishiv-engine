// SPDX-License-Identifier: Apache-2.0
//! Spark's `rate` source: `rowsPerSecond` rows of `(timestamp, value)` for each second since the query
//! started, after a `rampUpTime` in which the speed grows from zero.
//!
//! One logical split. Its offset is a count of whole seconds and the source's creation time, so an
//! epoch is a function of its two offsets and a replay reads the same rows. The creation time is taken
//! by [`StreamSource::initial_offset`] and travels in every later offset, so a restarted query keeps it.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::{Int64Array, RecordBatch, TimestampMicrosecondArray};
use arrow_schema::{Field, Schema, SchemaRef};
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::{
    IncorrectRampUpRate, InternalError, KrishivError, KrishivInvalidFormatOptionValue,
    KrishivUnsupportedFeature,
};
use krishiv_exec::Result;
use krishiv_types::DataType;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

use crate::source::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};

const FORMAT: &str = "rate";
const SPLIT: &str = "0";
/// Not `rate-micro-batch`'s 3: the two offsets have the same size, so only this tells them apart.
const OFFSET_VERSION: u16 = 2;
/// What both rate sources wrote in development builds, never in a release. Neither reads it: it does not say which
/// of the two wrote it.
const FIRST_OFFSET_VERSION: u16 = 1;
const UNIT_VERSION: u16 = 1;
/// The most `numPartitions` accepted, as `rate-micro-batch`.
const MAX_PARTITIONS: u32 = 10_000;
/// Rows of one [`SplitEvent::Data`] at most.
const ROWS_PER_EVENT: usize = 8192;

/// The `rate` source.
#[derive(Debug)]
pub struct RateSource {
    id: SourceId,
    schema: SchemaRef,
    speed: Speed,
    partitions: u32,
    now_millis: fn() -> i64,
    description: String,
}

impl RateSource {
    /// Spark's name for this source in a progress report (`SourceProgress.description`).
    #[must_use]
    pub fn description(&self) -> String {
        self.description.clone()
    }

    /// A source from the reader's options; option names are case-insensitive, as in Spark.
    /// `numPartitions` defaults to 1: the partition count changes no row.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE`, with Spark's message as the reason, when an option
    /// does not parse or is out of range; `INCORRECT_RAMP_UP_RATE` when `rampUpTime` is longer than
    /// the seconds the value column can count.
    pub fn try_new(id: SourceId, options: &BTreeMap<String, String>) -> Result<Self> {
        let get = |name: &str| {
            options
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        };
        let number = |name: &str, default: i64| -> Result<i64> {
            get(name).map_or(Ok(default), |text| {
                text.parse()
                    .map_err(|_| invalid(name, text, &format!("For input string: \"{text}\"")))
            })
        };
        let positive = |name: &str, value: i64| {
            let reason = format!("Invalid value '{value}'. The option '{name}' must be positive");
            invalid(name, &value.to_string(), &reason)
        };
        let rows_per_second = number("rowsPerSecond", 1)?;
        if rows_per_second <= 0 {
            return Err(positive("rowsPerSecond", rows_per_second));
        }
        let ramp_up_seconds = match get("rampUpTime") {
            None => 0,
            Some(text) => seconds(text).ok_or_else(|| {
                let reason = "Time must be specified as seconds (s), milliseconds (ms), \
                     microseconds (us), minutes (m or min), hour (h), or day (d). \
                     E.g. 50s, 100ms, or 250us.";
                invalid("rampUpTime", text, reason)
            })?,
        };
        if ramp_up_seconds < 0 {
            let reason = format!(
                "Invalid value '{ramp_up_seconds}'. The option 'rampUpTime' must not be negative"
            );
            return Err(invalid("rampUpTime", &ramp_up_seconds.to_string(), &reason));
        }
        let partitions = number("numPartitions", 1)?;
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
        let speed = Speed {
            rows_per_second,
            ramp_up_seconds,
        };
        if ramp_up_seconds > speed.max_seconds() {
            return Err(KrishivError::from(IncorrectRampUpRate {
                rows_per_second: rows_per_second.to_string(),
                max_seconds: speed.max_seconds().to_string(),
                ramp_up_time_seconds: ramp_up_seconds.to_string(),
            }));
        }
        // Spark's string has no closing bracket, and says `default` for an unset partition count.
        let description = format!(
            "RateStreamV2[rowsPerSecond={rows_per_second}, rampUpTimeSeconds={ramp_up_seconds}, \
             numPartitions={}",
            get("numPartitions").unwrap_or("default")
        );
        Ok(Self {
            id,
            schema: Arc::new(Schema::new(vec![
                Field::new("timestamp", DataType::Timestamp.to_arrow(), true),
                Field::new("value", DataType::Long.to_arrow(), true),
            ])),
            speed,
            partitions,
            now_millis: system_millis,
            description,
        })
    }

    /// The same source reading `now_millis` (milliseconds since the epoch) as its clock.
    #[must_use]
    pub fn with_clock(mut self, now_millis: fn() -> i64) -> Self {
        self.now_millis = now_millis;
        self
    }

    fn cut(
        &self,
        start: &BTreeMap<SplitId, SourceOffset>,
    ) -> Result<BTreeMap<SplitId, SourceOffset>> {
        start
            .iter()
            .map(|(split, offset)| {
                let at = Position::decode(offset)?;
                // A clock behind the offset (after a restart) holds the offset where it is.
                let elapsed = (self.now_millis)().saturating_sub(at.created_millis) / 1000;
                let end = Position {
                    seconds: elapsed.max(at.seconds),
                    ..at
                };
                self.speed.check_end(end.seconds)?;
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
        let to = Position::decode(to.ok_or_else(|| internal("rate has no unbounded read"))?)?;
        if from.seconds < 0 || to.seconds < from.seconds {
            return Err(internal("a rate epoch ends before it starts"));
        }
        self.speed.check_end(to.seconds)?;
        let rows = self.speed.value_at(to.seconds) - self.speed.value_at(from.seconds);
        // Never more units than rows.
        let partitions = u32::try_from(rows).map_or(self.partitions, |r| r.min(self.partitions));
        Ok((0..partitions)
            .map(|index| {
                let mut bytes = Vec::with_capacity(28);
                for field in [from.seconds, to.seconds, from.created_millis] {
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
        let bad = || internal("not a rate read unit");
        if unit.version != UNIT_VERSION || unit.descriptor.len() != 28 {
            return Err(bad());
        }
        let (fields, partitions) = unit.descriptor.split_last_chunk::<4>().ok_or_else(bad)?;
        let partitions = u32::from_le_bytes(*partitions);
        let mut fields = fields
            .as_chunks::<8>()
            .0
            .iter()
            .map(|c| i64::from_le_bytes(*c));
        let (Some(from), Some(to), Some(created)) = (fields.next(), fields.next(), fields.next())
        else {
            return Err(bad());
        };
        if from < 0 || to < from || unit.index >= partitions {
            return Err(bad());
        }
        self.speed.check_end(to)?;
        let first = self.speed.value_at(from);
        let end = self.speed.value_at(to);
        let millis_per_value = as_f64((to - from).saturating_mul(1000)) / as_f64(end - first);
        Ok(Box::new(RateReader {
            schema: Arc::clone(&self.schema),
            next: first
                .checked_add(i64::from(unit.index))
                .filter(|v| *v < end),
            step: i64::from(partitions),
            first,
            end,
            start_millis: created.saturating_add(from.saturating_mul(1000)),
            millis_per_value,
            from: Position {
                seconds: from,
                created_millis: created,
            },
            to: Position {
                seconds: to,
                created_millis: created,
            },
        }))
    }
}

impl StreamSource for RateSource {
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
            seconds: 0,
            created_millis: (self.now_millis)(),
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
        Err(internal("rate does not run in the continuous profile"))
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
struct Speed {
    rows_per_second: i64,
    ramp_up_seconds: i64,
}

impl Speed {
    fn max_seconds(self) -> i64 {
        i64::MAX / self.rows_per_second
    }

    fn check_end(self, seconds: i64) -> Result<()> {
        if seconds > self.max_seconds() {
            return Err(internal(&format!(
                "Max offset with {} rowsPerSecond is {}, but it's {seconds} now.",
                self.rows_per_second,
                self.max_seconds()
            )));
        }
        Ok(())
    }

    /// Spark's `RateStreamProvider.valueAtSecond`: the rows generated in the first `seconds`, for
    /// `0 <= seconds <= max_seconds()`, so no step exceeds `seconds * rows_per_second`.
    fn value_at(self, seconds: i64) -> i64 {
        let delta = self.rows_per_second / self.ramp_up_seconds.saturating_add(1);
        let ramping = |s: i64| {
            if s % 2 == 1 {
                (s / 2 + 1) * delta * s
            } else {
                s / 2 * delta * (s + 1)
            }
        };
        if seconds <= self.ramp_up_seconds {
            ramping(seconds)
        } else {
            ramping(self.ramp_up_seconds) + (seconds - self.ramp_up_seconds) * self.rows_per_second
        }
    }
}

/// Spark's `JavaUtils.timeStringAsSec`: a whole number with an optional unit, seconds by default,
/// truncated to whole seconds.
fn seconds(text: &str) -> Option<i64> {
    let text = text.trim().to_ascii_lowercase();
    let digits_from = usize::from(text.starts_with('-'));
    let split = text
        .bytes()
        .skip(digits_from)
        .position(|b| !b.is_ascii_digit())
        .map_or(text.len(), |at| at + digits_from);
    let (number, unit) = text.split_at_checked(split)?;
    let n: i64 = number.parse().ok()?;
    match unit {
        "" | "s" => Some(n),
        "us" => Some(n / 1_000_000),
        "ms" => Some(n / 1000),
        "m" | "min" => Some(n.saturating_mul(60)),
        "h" => Some(n.saturating_mul(3600)),
        "d" => Some(n.saturating_mul(86_400)),
        _ => None,
    }
}

fn system_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

#[expect(
    clippy::cast_precision_loss,
    reason = "Spark computes the row spacing in doubles"
)]
fn as_f64(n: i64) -> f64 {
    n as f64
}

#[derive(Debug, Clone, Copy)]
struct Position {
    seconds: i64,
    created_millis: i64,
}

impl Position {
    fn encode(self) -> SourceOffset {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&self.seconds.to_le_bytes());
        bytes[8..].copy_from_slice(&self.created_millis.to_le_bytes());
        SourceOffset::new(OFFSET_VERSION, &bytes)
    }

    fn decode(offset: &SourceOffset) -> Result<Self> {
        if [FIRST_OFFSET_VERSION, 3].contains(&offset.version) {
            return Err(KrishivUnsupportedFeature {
                feature: "a restart from a checkpoint of another source type (`rate-micro-batch`), or of a development \
                          build that did not record the type"
                    .into(),
            }
            .into());
        }
        if offset.version != OFFSET_VERSION {
            return Err(internal("a rate offset of an unknown version"));
        }
        let bytes: &[u8] = &offset.bytes;
        match (bytes.first_chunk::<8>(), bytes.last_chunk::<8>()) {
            (Some(seconds), Some(created)) if bytes.len() == 16 => Ok(Self {
                seconds: i64::from_le_bytes(*seconds),
                created_millis: i64::from_le_bytes(*created),
            }),
            _ => Err(internal("a rate offset is 16 bytes")),
        }
    }
}

struct RateReader {
    schema: SchemaRef,
    next: Option<i64>,
    step: i64,
    first: i64,
    end: i64,
    start_millis: i64,
    millis_per_value: f64,
    from: Position,
    to: Position,
}

impl RateReader {
    /// `value`'s time: the epoch's seconds spread evenly over its values.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "Java's Math.round to a long, which saturates as `as` does"
    )]
    fn micros(&self, value: i64) -> i64 {
        let relative = (as_f64(value - self.first) * self.millis_per_value).round() as i64;
        relative
            .saturating_add(self.start_millis)
            .saturating_mul(1000)
    }

    fn read(&mut self) -> Result<SplitEvent> {
        let Some(first) = self.next else {
            return Ok(SplitEvent::End);
        };
        let mut values = Vec::new();
        let mut next = Some(first);
        while let Some(value) = next.filter(|_| values.len() < ROWS_PER_EVENT) {
            values.push(value);
            next = value.checked_add(self.step).filter(|v| *v < self.end);
        }
        let timestamps: TimestampMicrosecondArray =
            values.iter().map(|v| Some(self.micros(*v))).collect();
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
        assert!(at(2).is_ok());
        for version in [FIRST_OFFSET_VERSION, 3] {
            let refused = at(version).map(|_| ()).unwrap_err().to_string();
            assert!(refused.contains("another source type"), "{refused}");
        }
    }
}
