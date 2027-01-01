// SPDX-License-Identifier: Apache-2.0
//! The rows of a deduplication's state as Spark's `key`, `value` and `partition_id` columns.
//!
//! An entry's key is `(key group, slot, norm v1 key)`, or `(key group, slot, event time, norm v1 key)` when the
//! deduplication keeps a key until its event time passed. The byte after the slot tells the two apart: a norm key
//! starts with a NULL mark of `0x00` or `0x01`, and an event time there would be 290,000 years before 1970.
//!
//! A window key is stored as two parts, `w.start` and `w.end`, and shown as Spark shows it: one struct column `w`.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int32Array, Int64Array, NullArray, RecordBatch, StructArray};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType as ArrowType, Fields, SchemaRef};
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt as _};
use krishiv_common::error::{
    CannotLoadStateStoreUncategorized, InternalError, KrishivError, KrishivUnsupportedFeature,
};
use krishiv_exec::rows::norm_key::{NormKeyEncoder, state_base};
use krishiv_memory::Reservation;
use krishiv_state::key::KEY_HEAD_BYTES;
use krishiv_state::{SnapshotRows, SnapshotSource, StateSnapshot, VerifyError};
use krishiv_types::batch::Batch;
use krishiv_types::{DataType, StructField, StructType};

use super::{Result, arrow_schema, source_columns};
use crate::ivm_state::arrow_error;
use crate::join::layout::ROW_PREFIX_LEN;
use crate::plan_check::{OperatorDescriptor, OperatorKind, StoredOperator};
use crate::state_layout::StatePlace;

/// The most rows of a batch.
const BATCH_ROWS: usize = 8192;
/// The most key and value bytes of a batch, but for its last row.
const BATCH_BYTES: usize = 4 << 20;
/// What a row takes besides its bytes, which are held twice: as read and in the columns.
const ROW_OVERHEAD: usize = 2 * size_of::<(Bytes, Bytes)>();

/// The part of one snapshot that a partition reads.
pub(super) struct Piece {
    pub(super) source: Arc<dyn SnapshotSource>,
    pub(super) snapshot: StateSnapshot,
    pub(super) groups: Range<u32>,
}

/// A column of the key.
#[derive(Debug, Clone, Copy)]
enum KeyColumn {
    /// The key part of this index.
    Part(usize),
    /// The window of the part of this index, its start, and the next one, its end.
    Window(usize),
}

/// What the value of an entry holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Value {
    /// Nothing: Spark stores one void column.
    Placeholder,
    /// When the entry expires, in microseconds.
    ExpiresAt,
}

/// Turns the entries of one state into batches.
#[derive(Debug)]
pub(super) struct RowReader {
    place: StatePlace,
    encoder: NormKeyEncoder,
    key: Vec<KeyColumn>,
    value: Value,
    key_fields: Vec<StructField>,
    value_field: StructField,
    schema: SchemaRef,
}

pub(super) fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

fn corrupt(message: String) -> KrishivError {
    KrishivError::from(CannotLoadStateStoreUncategorized {}).with_cause(internal(message))
}

/// The key as Spark shows it: the parts `w.start` and `w.end` of a window are one column.
fn key_columns(parts: &[StructField]) -> (Vec<KeyColumn>, Vec<StructField>) {
    let (mut columns, mut fields) = (Vec::new(), Vec::new());
    let mut at = 0;
    while let Some(part) = parts.get(at) {
        let window = parts.get(at + 1).and_then(|end| window_field(part, end));
        let (column, field, taken) = match window {
            Some(field) => (KeyColumn::Window(at), field, 2),
            None => (KeyColumn::Part(at), part.clone(), 1),
        };
        columns.push(column);
        fields.push(field);
        at += taken;
    }
    (columns, fields)
}

fn window_field(start: &StructField, end: &StructField) -> Option<StructField> {
    let name = start.name().strip_suffix(".start")?;
    let time = start.data_type();
    let is_window = end.name().strip_suffix(".end") == Some(name)
        && end.data_type() == time
        && matches!(time, DataType::Timestamp | DataType::TimestampNtz);
    is_window.then(|| {
        let bound = |bound: &str| StructField::new(bound, time.clone(), true);
        let bounds = StructType::new([bound("start"), bound("end")]);
        StructField::new(name, DataType::Struct(bounds), start.nullable())
    })
}

impl RowReader {
    /// The reader of the entries of `operator`, a deduplication.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a collated key, whose text is not in the state, and for entries in another
    /// key format.
    pub(super) fn new(operator: &StoredOperator) -> Result<Self> {
        let (base, value, value_field) = match operator.descriptor.kind {
            OperatorKind::Dedupe => (
                "dedup_keys",
                Value::Placeholder,
                StructField::new("__dummy__", DataType::Null, true),
            ),
            OperatorKind::DedupeWithinWatermark => (
                "dedup_expiry",
                Value::ExpiresAt,
                StructField::new("expiresAtMicros", DataType::Long, false),
            ),
            kind => {
                return Err(internal(format!(
                    "`{}` is not a deduplication",
                    kind.spark_name()
                )));
            }
        };
        let (name, schemas) = (operator.descriptor.states.iter())
            .find(|(name, _)| {
                *name == OperatorDescriptor::DEFAULT_STATE || state_base(name) == base
            })
            .ok_or_else(|| corrupt(format!("the checkpoint has no state `{base}`")))?;
        let place = (operator.places.get(name).copied())
            .ok_or_else(|| corrupt(format!("the state `{name}` has no slot")))?;
        let types: Vec<DataType> = (schemas.key.iter())
            .map(|f| f.data_type().clone())
            .collect();
        let encoder = NormKeyEncoder::new(&types)?;
        let unsupported =
            |feature: String| KrishivError::from(KrishivUnsupportedFeature { feature });
        if encoder.collated() {
            return Err(unsupported(
                "reading the state of a deduplication on a collated string: the state holds its collation key only"
                    .to_owned(),
            ));
        }
        if name != OperatorDescriptor::DEFAULT_STATE && *name != encoder.state_name(base) {
            return Err(unsupported(format!(
                "reading the state `{name}`, whose keys are in another format"
            )));
        }
        let (key, key_fields) = key_columns(&schemas.key);
        let schema = arrow_schema(&source_columns(
            key_fields.clone(),
            vec![value_field.clone()],
        ));
        Ok(Self {
            place,
            encoder,
            key,
            value,
            key_fields,
            value_field,
            schema,
        })
    }

    pub(super) fn columns(&self) -> Vec<StructField> {
        source_columns(self.key_fields.clone(), vec![self.value_field.clone()])
    }

    pub(super) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The rows of `pieces`, which are `partition` at `batch`; the rows on hand count in `memory`.
    pub(super) fn read(
        self: Arc<Self>,
        partition: u32,
        batch: i64,
        pieces: Vec<Piece>,
        memory: Reservation,
    ) -> BoxStream<'static, Result<Batch>> {
        let slot = self.place.slot;
        let rows = stream::iter(pieces)
            .flat_map(move |p| p.source.rows(&p.snapshot, p.groups, slot))
            .boxed();
        let reading = Reading {
            reader: self,
            rows,
            memory,
            partition,
            batch,
        };
        stream::try_unfold(reading, |mut reading| async move {
            let batch = reading.next().await?;
            Ok(batch.map(|batch| (batch, reading)))
        })
        .boxed()
    }

    /// The key columns of `rows` as one struct column.
    fn keys(&self, rows: &[(Bytes, Bytes)], fields: &Fields) -> Result<StructArray> {
        let keys: Vec<&[u8]> = (rows.iter())
            .map(|(key, _)| self.norm_key(key))
            .collect::<Result<_>>()?;
        let parts = (self.encoder.decode(&keys)).map_err(|e| corrupt(e.to_string()))?;
        let part = |at: usize| {
            parts
                .get(at)
                .ok_or_else(|| internal(format!("a state key has no part {at}")))
        };
        let columns = (self.key.iter().zip(fields))
            .map(|(column, field)| match *column {
                KeyColumn::Part(at) => part(at).cloned(),
                KeyColumn::Window(at) => window(field.data_type(), part(at)?, part(at + 1)?),
            })
            .collect::<Result<Vec<_>>>()?;
        StructArray::try_new_with_length(fields.clone(), columns, None, rows.len())
            .map_err(|e| arrow_error(&e))
    }

    /// The norm key in an entry's key.
    fn norm_key<'a>(&self, key: &'a [u8]) -> Result<&'a [u8]> {
        let timed = self.value == Value::Placeholder
            && key.get(KEY_HEAD_BYTES).is_some_and(|first| *first > 1);
        let from = if timed {
            ROW_PREFIX_LEN
        } else {
            KEY_HEAD_BYTES
        };
        key.get(from..)
            .ok_or_else(|| corrupt(format!("a deduplication key of {} bytes", key.len())))
    }

    /// The value column of `rows`.
    fn values(&self, rows: &[(Bytes, Bytes)]) -> Result<ArrayRef> {
        let values = rows.iter().map(|(_, value)| self.place.read_value(value));
        let wrong =
            |len: usize| corrupt(format!("a deduplication entry with a value of {len} bytes"));
        match self.value {
            Value::Placeholder => {
                for value in values {
                    let value = value?;
                    if !value.is_empty() {
                        return Err(wrong(value.len()));
                    }
                }
                Ok(Arc::new(NullArray::new(rows.len())))
            }
            Value::ExpiresAt => {
                let times = values
                    .map(|value| {
                        let value = value?;
                        <[u8; 8]>::try_from(value)
                            .map(i64::from_be_bytes)
                            .map_err(|_| wrong(value.len()))
                    })
                    .collect::<Result<Vec<i64>>>()?;
                Ok(Arc::new(Int64Array::from(times)))
            }
        }
    }

    fn batch(&self, partition: u32, rows: &[(Bytes, Bytes)]) -> Result<Batch> {
        let fields = |column: usize| match self.schema.field(column).data_type() {
            ArrowType::Struct(fields) => Ok(fields.clone()),
            other => Err(internal(format!("a state column of {other}"))),
        };
        let partition = i32::try_from(partition)
            .map_err(|_| internal(format!("the state partition {partition}")))?;
        let key = self.keys(rows, &fields(0)?)?;
        let value = StructArray::try_new(fields(1)?, vec![self.values(rows)?], None)
            .map_err(|e| arrow_error(&e))?;
        let partitions = Int32Array::from(vec![partition; rows.len()]);
        RecordBatch::try_new(
            Arc::clone(&self.schema),
            vec![Arc::new(key), Arc::new(value), Arc::new(partitions)],
        )
        .map(Batch::new)
        .map_err(|e| arrow_error(&e))
    }
}

/// A window column of `data_type` from its two bounds; NULL where both are.
fn window(data_type: &ArrowType, start: &ArrayRef, end: &ArrayRef) -> Result<ArrayRef> {
    let ArrowType::Struct(fields) = data_type else {
        return Err(internal(format!("a window column of {data_type}")));
    };
    let nulls = (start.null_count() > 0 && end.null_count() > 0).then(|| {
        (0..start.len())
            .map(|row| start.is_valid(row) || end.is_valid(row))
            .collect::<NullBuffer>()
    });
    let bounds = vec![Arc::clone(start), Arc::clone(end)];
    let window =
        StructArray::try_new(fields.clone(), bounds, nulls).map_err(|e| arrow_error(&e))?;
    Ok(Arc::new(window))
}

/// A partition being read.
struct Reading {
    reader: Arc<RowReader>,
    rows: SnapshotRows,
    memory: Reservation,
    partition: u32,
    batch: i64,
}

impl Reading {
    async fn next(&mut self) -> Result<Option<Batch>> {
        // The batch before belongs to the reader of the stream now.
        self.memory.shrink(self.memory.size());
        let mut rows = Vec::new();
        let mut bytes = 0;
        while rows.len() < BATCH_ROWS && bytes < BATCH_BYTES {
            let Some(row) = self.rows.next().await else {
                break;
            };
            let (key, value) = row.map_err(|e| unreadable(self.batch, e))?;
            let len = key.len() + value.len();
            self.memory.try_grow(2 * len + ROW_OVERHEAD)?;
            bytes += len;
            rows.push((key, value));
        }
        if rows.is_empty() {
            return Ok(None);
        }
        self.reader.batch(self.partition, &rows).map(Some)
    }
}

/// Why the state of `batch` could not be read to its end.
fn unreadable(batch: i64, error: VerifyError) -> KrishivError {
    match error {
        VerifyError::Damaged { file, cause } => corrupt(format!(
            "the state file `{file}` of batch {batch} is damaged: {cause}"
        )),
        VerifyError::Missing { file } => corrupt(format!(
            "the state file `{file}` of batch {batch} is missing; if the query is running, its retention \
             (`krishiv.stream.minEpochsToRetain`) may have removed the batch during the read"
        )),
        VerifyError::Store(e) => e,
    }
}
