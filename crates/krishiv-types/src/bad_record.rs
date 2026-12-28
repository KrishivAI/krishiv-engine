// SPDX-License-Identifier: Apache-2.0
//! Records kept by `onBadRecord=dead_letter` (0.4 stream-input-safety,
//! step 4): what a decoder could not parse and the rows a stateless
//! operator's expression failed on, on their way to the dead-letter table.
//!
//! A scan's decoders and the operators above it put them into the
//! [`BadRecords`] of their task; whoever runs the task takes them out and
//! writes them with [`bad_records_batch`]. Every dead-letter table has one
//! schema, [`bad_records_schema`], whatever the query reads.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use krishiv_common::error::{KrishivBadRecordsLimit, KrishivError};

use crate::batch::Batch;
use crate::error::internal;
use crate::stream::EpochId;

/// The suffix of the dead-letter table's name.
pub const BAD_RECORDS_SUFFIX: &str = "__bad";

/// The dead-letter table of `target`: `<target>__bad`.
#[must_use]
pub fn bad_records_table(target: &str) -> String {
    format!("{target}{BAD_RECORDS_SUFFIX}")
}

/// One record a query left out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BadRecord {
    /// What the record was read from: a table's name or the read path.
    pub source: Option<String>,
    /// The part of the source: a file's path.
    pub split: Option<String>,
    /// The record's place in the split, in the source's own terms.
    pub offset: Option<String>,
    /// The raw text or bytes for a record that could not be decoded; the
    /// operator's input row as JSON for a failed expression.
    pub record: Vec<u8>,
    /// The operator whose expression failed; `None` for a decoder.
    pub operator: Option<String>,
    /// The error's class.
    pub error_class: String,
    /// The error's message.
    pub error_message: String,
}

impl BadRecord {
    /// `record` and the error it raised; the place is unknown so far.
    #[must_use]
    pub fn new(record: impl Into<Vec<u8>>, error: &KrishivError) -> Self {
        Self {
            source: None,
            split: None,
            offset: None,
            record: record.into(),
            operator: None,
            error_class: error.error_class().name().to_owned(),
            error_message: error.to_string(),
        }
    }

    /// The same record at `offset` of its split.
    #[must_use]
    pub fn at(mut self, offset: &impl ToString) -> Self {
        self.offset = Some(offset.to_string());
        self
    }

    /// The memory the record takes.
    fn size(&self) -> usize {
        let place = [&self.source, &self.split, &self.offset, &self.operator];
        size_of::<Self>()
            + self.record.len()
            + self.error_class.len()
            + self.error_message.len()
            + place.into_iter().flatten().map(String::len).sum::<usize>()
    }
}

/// The most bytes of bad records one [`BadRecords`] holds.
pub const MAX_BAD_RECORD_BYTES: usize = 256 << 20;

/// The memory account of the records a [`BadRecords`] holds, given by
/// whoever runs the task. Dropping it returns what it still holds.
pub trait BadRecordMemory: fmt::Debug + Send {
    /// Charges `bytes` more.
    ///
    /// # Errors
    /// The budget's own error when it has no room for them.
    fn charge(&mut self, bytes: usize) -> Result<(), KrishivError>;

    /// Returns everything charged.
    fn release(&mut self);
}

/// The bad records of one task since they were last taken, and how many the
/// task left out: at most [`MAX_BAD_RECORD_BYTES`] of records, then the query
/// fails rather than lose one. The count can be higher than the number of
/// records: Avro gives up the rest of a damaged block as one record.
#[derive(Debug)]
pub struct BadRecords {
    held: Mutex<Held>,
    counted: AtomicU64,
    limit: usize,
    keeps: bool,
}

#[derive(Debug, Default)]
struct Held {
    records: Vec<BadRecord>,
    bytes: usize,
    memory: Option<Box<dyn BadRecordMemory>>,
}

impl Default for BadRecords {
    fn default() -> Self {
        Self::with_limit(MAX_BAD_RECORD_BYTES)
    }
}

impl BadRecords {
    /// An empty collector that holds at most `limit` bytes.
    #[must_use]
    pub fn with_limit(limit: usize) -> Self {
        Self {
            held: Mutex::default(),
            counted: AtomicU64::new(0),
            limit,
            keeps: true,
        }
    }

    /// A collector for a query without a dead-letter table: only the count
    /// is of use, and `onBadRecord=dead_letter` is refused.
    #[must_use]
    pub fn counting_only() -> Self {
        Self {
            keeps: false,
            ..Self::with_limit(0)
        }
    }

    /// Whether the query stores the records.
    #[must_use]
    pub fn keeps(&self) -> bool {
        self.keeps
    }

    /// Charges the records added from now on to `memory`, until they are
    /// taken. A collector keeps the first account it is given.
    pub fn charge_to(&self, memory: Box<dyn BadRecordMemory>) {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.memory.get_or_insert(memory);
    }

    /// Counts `n` more records that were left out.
    pub fn count(&self, n: u64) {
        self.counted.fetch_add(n, Ordering::Relaxed);
    }

    /// The records counted since the last call.
    #[must_use]
    pub fn take_count(&self) -> u64 {
        self.counted.swap(0, Ordering::Relaxed)
    }

    /// Adds `record`.
    ///
    /// # Errors
    /// `KRISHIV_BAD_RECORDS_LIMIT` when the held records pass the limit, or
    /// the error of the memory account ([`Self::charge_to`]).
    pub fn push(&self, record: BadRecord) -> Result<(), KrishivError> {
        self.extend([record])
    }

    /// Adds `records`.
    ///
    /// # Errors
    /// As [`Self::push`].
    pub fn extend(&self, records: impl IntoIterator<Item = BadRecord>) -> Result<(), KrishivError> {
        // A panic while the lock is held leaves a valid vector.
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        for record in records {
            let bytes = held.bytes.saturating_add(record.size());
            if bytes > self.limit {
                return Err(KrishivBadRecordsLimit {
                    limit: self.limit.to_string(),
                }
                .into());
            }
            if let Some(memory) = &mut held.memory {
                memory.charge(record.size())?;
            }
            held.bytes = bytes;
            held.records.push(record);
        }
        Ok(())
    }

    /// The records added since the last call, in the order they came.
    #[must_use]
    pub fn take(&self) -> Vec<BadRecord> {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.bytes = 0;
        if let Some(memory) = &mut held.memory {
            memory.release();
        }
        std::mem::take(&mut held.records)
    }
}

/// The schema of every dead-letter table.
#[must_use]
pub fn bad_records_schema() -> SchemaRef {
    static SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
        let text = |name, nullable| Field::new(name, ArrowType::Utf8View, nullable);
        Arc::new(Schema::new(vec![
            text("_source", true),
            text("_split", true),
            text("_offset", true),
            Field::new("_record", ArrowType::BinaryView, false),
            text("_operator", true),
            text("_error_class", false),
            text("_error_message", false),
            Field::new("_epoch", ArrowType::Int64, true),
        ]))
    });
    Arc::clone(&SCHEMA)
}

/// `records` as rows of a dead-letter table; `epoch` is `None` in batch.
///
/// # Errors
/// `INTERNAL_ERROR` for an epoch that does not fit a BIGINT.
pub fn bad_records_batch(
    records: &[BadRecord],
    epoch: Option<EpochId>,
) -> Result<Batch, KrishivError> {
    fn texts<'a>(values: impl Iterator<Item = Option<&'a str>>) -> ArrayRef {
        let mut b = StringViewBuilder::new();
        values.for_each(|v| b.append_option(v));
        Arc::new(b.finish())
    }
    let epoch = epoch
        .map(|e| i64::try_from(e.0).map_err(|_| internal(format!("epoch {} is not a BIGINT", e.0))))
        .transpose()?;
    let mut raw = BinaryViewBuilder::new();
    records.iter().for_each(|r| raw.append_value(&r.record));
    let columns: Vec<ArrayRef> = vec![
        texts(records.iter().map(|r| r.source.as_deref())),
        texts(records.iter().map(|r| r.split.as_deref())),
        texts(records.iter().map(|r| r.offset.as_deref())),
        Arc::new(raw.finish()),
        texts(records.iter().map(|r| r.operator.as_deref())),
        texts(records.iter().map(|r| Some(r.error_class.as_str()))),
        texts(records.iter().map(|r| Some(r.error_message.as_str()))),
        Arc::new(Int64Array::from(vec![epoch; records.len()])),
    ];
    RecordBatch::try_new(bad_records_schema(), columns)
        .map(Batch::new)
        .map_err(|e| internal(format!("dead-letter rows: {e}")))
}

#[cfg(test)]
mod tests {
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;

    use krishiv_common::error::InternalError;

    use super::*;

    fn record(raw: &[u8]) -> BadRecord {
        let error = KrishivError::from(InternalError {
            message: "boom".to_owned(),
        });
        BadRecord::new(raw, &error).at(&7)
    }

    #[test]
    fn a_batch_holds_the_raw_bytes_and_the_epoch() {
        let rows = [record(b"a,\xff"), record(b"")];
        let batch = bad_records_batch(&rows, Some(EpochId(3))).unwrap();
        assert_eq!(batch.schema(), bad_records_schema());
        let data = batch.data();
        assert_eq!(data.column(3).as_binary_view().value(0), b"a,\xff");
        assert_eq!(data.column(2).as_string_view().value(1), "7");
        assert!(data.column(4).is_null(0));
        assert_eq!(data.column(5).as_string_view().value(0), "INTERNAL_ERROR");
        assert!(data.column(6).as_string_view().value(0).contains("boom"));
        assert_eq!(data.column(7).as_primitive::<Int64Type>().value(1), 3);
        let batch = bad_records_batch(&rows, None).unwrap();
        assert_eq!(batch.data().column(7).null_count(), 2);
        assert!(bad_records_batch(&rows, Some(EpochId(u64::MAX))).is_err());
    }

    #[test]
    fn taking_the_records_empties_the_collector() {
        let held = BadRecords::default();
        held.extend([record(b"1"), record(b"2")]).unwrap();
        held.push(record(b"3")).unwrap();
        let taken: Vec<_> = held.take().into_iter().map(|r| r.record).collect();
        assert_eq!(taken, [b"1", b"2", b"3"]);
        assert!(held.take().is_empty());
    }

    #[test]
    fn a_full_collector_fails_the_query_and_has_room_again_once_taken() {
        let one = record(b"1").size();
        let held = BadRecords::with_limit(2 * one);
        held.extend([record(b"1"), record(b"2")]).unwrap();
        let error = held.push(record(b"3")).unwrap_err();
        assert_eq!(error.error_class().name(), "KRISHIV_BAD_RECORDS_LIMIT");
        assert_eq!(held.take().len(), 2);
        held.push(record(b"3")).unwrap();
    }

    #[derive(Debug)]
    struct Budget {
        used: Arc<AtomicU64>,
        limit: u64,
    }

    impl BadRecordMemory for Budget {
        fn charge(&mut self, bytes: usize) -> Result<(), KrishivError> {
            let used = self.used.load(Ordering::Relaxed) + bytes as u64;
            if used > self.limit {
                return Err(InternalError {
                    message: "no room".to_owned(),
                }
                .into());
            }
            self.used.store(used, Ordering::Relaxed);
            Ok(())
        }

        fn release(&mut self) {
            self.used.store(0, Ordering::Relaxed);
        }
    }

    #[test]
    fn held_records_are_charged_until_taken_and_a_refusal_fails_the_add() {
        let one = record(b"1").size() as u64;
        let used = Arc::new(AtomicU64::new(0));
        let held = BadRecords::default();
        held.charge_to(Box::new(Budget {
            used: Arc::clone(&used),
            limit: 2 * one,
        }));
        // The first account stays.
        held.charge_to(Box::new(Budget {
            used: Arc::default(),
            limit: 0,
        }));
        held.extend([record(b"1"), record(b"2")]).unwrap();
        assert_eq!(used.load(Ordering::Relaxed), 2 * one);
        assert!(held.push(record(b"3")).is_err());
        assert_eq!(held.take().len(), 2);
        assert_eq!(used.load(Ordering::Relaxed), 0);
        held.push(record(b"3")).unwrap();
        assert_eq!(used.load(Ordering::Relaxed), one);
    }

    #[test]
    fn the_count_is_apart_from_the_kept_records_and_taken_once() {
        let held = BadRecords::default();
        assert!(held.keeps());
        held.count(2);
        held.count(1);
        held.push(record(b"1")).unwrap();
        assert_eq!(held.take().len(), 1);
        assert_eq!(held.take_count(), 3);
        assert_eq!(held.take_count(), 0);
        let counting = BadRecords::counting_only();
        assert!(!counting.keeps());
        counting.count(4);
        assert_eq!(counting.take_count(), 4);
        assert!(counting.take().is_empty());
    }
}
