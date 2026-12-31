// SPDX-License-Identifier: Apache-2.0
//! `RowValue v1`: one full output row stored as a state value (0.4 M1 design §3.1).
//!
//! `RecomputeGroupsOp`'s `out` state (M1) and `ServeIndexOp`'s `pk` state (M5) store rows in this form, and M5's
//! `MvIndexLookup` reads them back. The schema is not stored: it is the plan's output schema, which the plan
//! fingerprint pins, so a value is never read under another schema.
//!
//! ```text
//! row    = 0x01 ‖ body(columns)
//! body   = null bitmap (⌈n/8⌉ bytes, LSB first, bit set = NULL) ‖ the non-null values in field order
//! value  = fixed width: the Arrow value's bytes, little-endian, at its Arrow width (boolean: 1 byte 0/1;
//!          floats as the IEEE bit pattern, never normalized)
//!        | string / binary (every Arrow carrier): u32 LE length ‖ bytes
//!        | struct: body(fields)
//!        | list (every Arrow carrier): u32 LE count ‖ body(elements)
//!        | map: u32 LE count ‖ body(keys) ‖ body(values)
//! ```
//!
//! Spark types whose Arrow form is a struct (variant, calendar interval, geometry, geography) are encoded as that
//! struct. Readers accept `0x01` forever (ADR 0026, N reads N-1); a later version adds what needs it. An unknown
//! version byte, a truncated value, trailing bytes or a set padding bit of a null bitmap is a [`RowValueError`],
//! never a panic; the operator reports it as `KRISHIV_IVM_STATE_CORRUPT` ([`RowValueError::into_state_corrupt`],
//! design §3 r5 F12), which fails the refresh: it is never treated as lost state. Values are logical: a caller
//! decodes dictionary and run-end arrays to the plan's type before encoding. Goldens: `row_value/tests.rs`.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, FixedSizeBinaryArray,
    FixedSizeListArray, LargeBinaryArray, LargeListArray, LargeStringArray, ListArray, MapArray,
    NullArray, StringArray, StringViewArray, StructArray, make_array,
};
use arrow_buffer::{Buffer, NullBuffer, OffsetBuffer};
use arrow_data::ArrayData;
use arrow_schema::{ArrowError, DataType, FieldRef, Fields};
use krishiv_common::error::{KrishivError, KrishivIvmStateCorrupt};

/// The format byte this module writes.
pub const ROW_VALUE_V1: u8 = 0x01;

/// A row that cannot be encoded or a stored value that cannot be read.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RowValueError {
    /// The Arrow type has no `RowValue` encoding (dictionary and run-end carriers, unions).
    #[error("RowValue has no encoding for Arrow type {0}")]
    Unsupported(DataType),
    /// The leading format byte is not one this build reads.
    #[error("RowValue format byte {0:#04x} is not one this build reads")]
    UnknownVersion(u8),
    /// The value ended early.
    #[error("RowValue ends early")]
    Truncated,
    /// Bytes follow the last column.
    #[error("RowValue has {0} trailing bytes")]
    Trailing(usize),
    /// A string value is not UTF-8.
    #[error("RowValue string is not UTF-8")]
    NotUtf8,
    /// A length or count does not fit this platform or Arrow's offsets.
    #[error("RowValue length {0} is out of range")]
    TooLong(usize),
    /// The bytes say a value where the schema allows none (a value for a null-typed column).
    #[error("RowValue is corrupt: {0}")]
    Corrupt(&'static str),
    /// The arrays built from the values are inconsistent with the schema (for example a fixed-size list of the
    /// wrong length).
    #[error("RowValue does not match the schema: {0}")]
    Schema(#[from] ArrowError),
}

impl RowValueError {
    /// The stored value of `state_name` in operator `operator_id`, key group `key_group`, did not decode: the
    /// state is corrupt or was written by a newer build (`KRISHIV_IVM_STATE_CORRUPT`, SQLSTATE XX001). Never a
    /// reason for a silent full refresh; recovery is `REFRESH .. FULL` into a new root.
    #[must_use]
    pub fn into_state_corrupt(
        self,
        operator_id: u32,
        state_name: &str,
        key_group: u16,
    ) -> KrishivError {
        KrishivIvmStateCorrupt {
            operator_id: operator_id.to_string(),
            state_name: state_name.to_owned(),
            key_group: key_group.to_string(),
            reason: self.to_string(),
        }
        .into()
    }
}

/// Appends row `row` of `columns` to `out` as a `RowValue v1` (format byte included).
///
/// # Errors
/// [`RowValueError::Unsupported`] for a column type with no encoding; [`RowValueError::TooLong`] for a value
/// longer than `u32::MAX` bytes or elements.
pub fn encode_row(
    columns: &[ArrayRef],
    row: usize,
    out: &mut Vec<u8>,
) -> Result<(), RowValueError> {
    out.push(ROW_VALUE_V1);
    encode_row_body(columns, row, out)
}

/// Appends row `row` of `columns` to `out` without the format byte, for a value that puts bytes of its own between
/// [`ROW_VALUE_V1`] and the row.
///
/// # Errors
/// Those of [`encode_row`].
pub fn encode_row_body(
    columns: &[ArrayRef],
    row: usize,
    out: &mut Vec<u8>,
) -> Result<(), RowValueError> {
    let arrays: Vec<&dyn Array> = columns.iter().map(AsRef::as_ref).collect();
    encode_body(&arrays, row, out)
}

/// The null bitmap of `arrays` at `row`, then each non-null value.
fn encode_body(arrays: &[&dyn Array], row: usize, out: &mut Vec<u8>) -> Result<(), RowValueError> {
    let start = out.len();
    out.resize(start + arrays.len().div_ceil(8), 0);
    for (index, array) in arrays.iter().enumerate() {
        if is_null(*array, row) {
            out[start + index / 8] |= 1 << (index % 8);
        }
    }
    for array in arrays {
        if !is_null(*array, row) {
            encode_value(*array, row, out)?;
        }
    }
    Ok(())
}

/// The elements `range` of one array as a body: bitmap over the elements, then the non-null ones.
fn encode_elements(
    array: &dyn Array,
    range: std::ops::Range<usize>,
    out: &mut Vec<u8>,
) -> Result<(), RowValueError> {
    let start = out.len();
    out.resize(start + range.len().div_ceil(8), 0);
    for (index, element) in range.clone().enumerate() {
        if is_null(array, element) {
            out[start + index / 8] |= 1 << (index % 8);
        }
    }
    for element in range {
        if !is_null(array, element) {
            encode_value(array, element, out)?;
        }
    }
    Ok(())
}

/// A `NullArray` has no validity buffer but every slot is NULL.
fn is_null(array: &dyn Array, row: usize) -> bool {
    matches!(array.data_type(), DataType::Null) || array.is_null(row)
}

fn put_len(len: usize, out: &mut Vec<u8>) -> Result<(), RowValueError> {
    let len32 = u32::try_from(len).map_err(|_| RowValueError::TooLong(len))?;
    out.extend_from_slice(&len32.to_le_bytes());
    Ok(())
}

fn put_bytes(bytes: &[u8], out: &mut Vec<u8>) -> Result<(), RowValueError> {
    put_len(bytes.len(), out)?;
    out.extend_from_slice(bytes);
    Ok(())
}

/// One non-null value of `array` at `row`.
fn encode_value(array: &dyn Array, row: usize, out: &mut Vec<u8>) -> Result<(), RowValueError> {
    let data_type = array.data_type();
    if let Some(width) = fixed_width(data_type) {
        // The typed values buffer, already sliced to the array's offset: no `ArrayData` per cell.
        let values = arrow_array::downcast_primitive_array!(
            array => array.values().inner().as_slice(),
            other => return Err(RowValueError::Unsupported(other.clone()))
        );
        let at = row * width;
        let bytes = values.get(at..at + width).ok_or(RowValueError::Truncated)?;
        // Arrow buffers are native-endian; Krishiv's targets are little-endian.
        out.extend_from_slice(bytes);
        return Ok(());
    }
    match data_type {
        DataType::Boolean => out.push(u8::from(array.as_boolean().value(row))),
        DataType::Utf8 => put_bytes(array.as_string::<i32>().value(row).as_bytes(), out)?,
        DataType::LargeUtf8 => put_bytes(array.as_string::<i64>().value(row).as_bytes(), out)?,
        DataType::Utf8View => put_bytes(array.as_string_view().value(row).as_bytes(), out)?,
        DataType::Binary => put_bytes(array.as_binary::<i32>().value(row), out)?,
        DataType::LargeBinary => put_bytes(array.as_binary::<i64>().value(row), out)?,
        DataType::BinaryView => put_bytes(array.as_binary_view().value(row), out)?,
        DataType::FixedSizeBinary(_) => put_bytes(array.as_fixed_size_binary().value(row), out)?,
        DataType::Struct(_) => {
            let fields: Vec<&dyn Array> = array
                .as_struct()
                .columns()
                .iter()
                .map(AsRef::as_ref)
                .collect();
            encode_body(&fields, row, out)?;
        }
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let range = offsets_range(list.value_offsets(), row)?;
            put_len(range.len(), out)?;
            encode_elements(list.values().as_ref(), range, out)?;
        }
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>();
            let range = offsets_range(list.value_offsets(), row)?;
            put_len(range.len(), out)?;
            encode_elements(list.values().as_ref(), range, out)?;
        }
        DataType::FixedSizeList(_, _) => {
            let list = array.as_fixed_size_list();
            let size = usize::try_from(list.value_length())
                .map_err(|_| RowValueError::Unsupported(data_type.clone()))?;
            let start = (list.offset() + row) * size;
            put_len(size, out)?;
            encode_elements(list.values().as_ref(), start..start + size, out)?;
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            let range = offsets_range(map.value_offsets(), row)?;
            put_len(range.len(), out)?;
            encode_elements(map.keys().as_ref(), range.clone(), out)?;
            encode_elements(map.values().as_ref(), range, out)?;
        }
        other => return Err(RowValueError::Unsupported(other.clone())),
    }
    Ok(())
}

fn offsets_range<O: arrow_array::OffsetSizeTrait>(
    offsets: &[O],
    row: usize,
) -> Result<std::ops::Range<usize>, RowValueError> {
    let start = offsets
        .get(row)
        .and_then(|o| o.to_usize())
        .ok_or(RowValueError::Truncated)?;
    let end = offsets
        .get(row + 1)
        .and_then(|o| o.to_usize())
        .ok_or(RowValueError::Truncated)?;
    Ok(start..end)
}

/// The Arrow width of a fixed-width type stored as its raw bytes (boolean is bit-packed in Arrow, so it is not).
fn fixed_width(data_type: &DataType) -> Option<usize> {
    match data_type {
        DataType::Boolean | DataType::Null => None,
        other => other.primitive_width(),
    }
}

/// Builds one array per field from `RowValue v1` values, row `i` from `values[i]`.
///
/// # Errors
/// [`RowValueError`] when a value is truncated, has trailing bytes or an unknown format byte, a string is not
/// UTF-8, a field type has no encoding, or the decoded arrays do not satisfy the schema.
pub fn decode_rows(fields: &Fields, values: &[&[u8]]) -> Result<Vec<ArrayRef>, RowValueError> {
    let bodies = values.iter().map(|value| match value.split_first() {
        Some((&ROW_VALUE_V1, body)) => Ok(body),
        Some((&version, _)) => Err(RowValueError::UnknownVersion(version)),
        None => Err(RowValueError::Truncated),
    });
    decode_bodies(fields, bodies)
}

/// As [`decode_rows`], from rows that [`encode_row_body`] wrote.
///
/// # Errors
/// Those of [`decode_rows`].
pub fn decode_row_bodies(
    fields: &Fields,
    bodies: &[&[u8]],
) -> Result<Vec<ArrayRef>, RowValueError> {
    decode_bodies(fields, bodies.iter().map(|body| Ok(*body)))
}

fn decode_bodies<'a>(
    fields: &Fields,
    bodies: impl Iterator<Item = Result<&'a [u8], RowValueError>>,
) -> Result<Vec<ArrayRef>, RowValueError> {
    let mut columns: Vec<Column> = fields
        .iter()
        .map(|f| Column::new(f.data_type()))
        .collect::<Result<_, _>>()?;
    for body in bodies {
        let rest = body?;
        let mut reader = Reader { bytes: rest, at: 0 };
        decode_body(&mut columns, &mut reader)?;
        if reader.at != rest.len() {
            return Err(RowValueError::Trailing(rest.len() - reader.at));
        }
    }
    columns
        .into_iter()
        .zip(fields.iter())
        .map(|(c, f)| c.finish(f.data_type()))
        .collect()
}

struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], RowValueError> {
        let end = self.at.checked_add(len).ok_or(RowValueError::Truncated)?;
        let slice = self
            .bytes
            .get(self.at..end)
            .ok_or(RowValueError::Truncated)?;
        self.at = end;
        Ok(slice)
    }

    fn len(&mut self) -> Result<usize, RowValueError> {
        let raw = self.take(4)?;
        let len = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
        usize::try_from(len).map_err(|_| RowValueError::TooLong(usize::MAX))
    }

    /// The validity of `count` values from a bitmap (`true` = valid). The writer leaves the padding bits of the
    /// last byte zero, so a set padding bit is corruption, not a value.
    fn bitmap(&mut self, count: usize) -> Result<Vec<bool>, RowValueError> {
        let raw = self.take(count.div_ceil(8))?;
        if let Some(&last) = raw.last()
            && !count.is_multiple_of(8)
            && last >> (count % 8) != 0
        {
            return Err(RowValueError::Corrupt(
                "a padding bit of a null bitmap is set",
            ));
        }
        Ok((0..count)
            .map(|i| raw[i / 8] & (1 << (i % 8)) == 0)
            .collect())
    }
}

/// A body: bitmap over `columns`, then one value (or NULL) per column.
fn decode_body(columns: &mut [Column], reader: &mut Reader<'_>) -> Result<(), RowValueError> {
    let valid = reader.bitmap(columns.len())?;
    for (column, valid) in columns.iter_mut().zip(valid) {
        if valid {
            column.push_value(reader)?;
        } else {
            column.push_null();
        }
    }
    Ok(())
}

/// `count` elements of one column: bitmap, then the non-null values.
fn decode_elements(
    column: &mut Column,
    count: usize,
    reader: &mut Reader<'_>,
) -> Result<(), RowValueError> {
    for valid in reader.bitmap(count)? {
        if valid {
            column.push_value(reader)?;
        } else {
            column.push_null();
        }
    }
    Ok(())
}

/// The values of one column being decoded, shaped like its Arrow type.
enum Column {
    Null(usize),
    Boolean(Vec<Option<bool>>),
    Fixed {
        width: usize,
        bytes: Vec<u8>,
        valid: Vec<bool>,
    },
    Bytes(Vec<Option<Vec<u8>>>),
    Struct {
        children: Vec<Column>,
        valid: Vec<bool>,
    },
    List {
        child: Box<Column>,
        offsets: Vec<usize>,
        valid: Vec<bool>,
        fixed: Option<usize>,
    },
    Map {
        keys: Box<Column>,
        values: Box<Column>,
        offsets: Vec<usize>,
        valid: Vec<bool>,
    },
}

fn entries_of(field: &FieldRef) -> Result<(DataType, DataType), RowValueError> {
    match field.data_type() {
        DataType::Struct(kv) if kv.len() == 2 => {
            Ok((kv[0].data_type().clone(), kv[1].data_type().clone()))
        }
        other => Err(RowValueError::Unsupported(other.clone())),
    }
}

impl Column {
    fn new(data_type: &DataType) -> Result<Self, RowValueError> {
        if let Some(width) = fixed_width(data_type) {
            return Ok(Self::Fixed {
                width,
                bytes: Vec::new(),
                valid: Vec::new(),
            });
        }
        Ok(match data_type {
            DataType::Null => Self::Null(0),
            DataType::Boolean => Self::Boolean(Vec::new()),
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_) => Self::Bytes(Vec::new()),
            DataType::Struct(fields) => Self::Struct {
                children: fields
                    .iter()
                    .map(|f| Self::new(f.data_type()))
                    .collect::<Result<_, _>>()?,
                valid: Vec::new(),
            },
            DataType::List(f) | DataType::LargeList(f) => Self::List {
                child: Box::new(Self::new(f.data_type())?),
                offsets: vec![0],
                valid: Vec::new(),
                fixed: None,
            },
            DataType::FixedSizeList(f, size) => Self::List {
                child: Box::new(Self::new(f.data_type())?),
                offsets: vec![0],
                valid: Vec::new(),
                fixed: Some(
                    usize::try_from(*size)
                        .map_err(|_| RowValueError::Unsupported(data_type.clone()))?,
                ),
            },
            DataType::Map(entries, _) => {
                let (key, value) = entries_of(entries)?;
                Self::Map {
                    keys: Box::new(Self::new(&key)?),
                    values: Box::new(Self::new(&value)?),
                    offsets: vec![0],
                    valid: Vec::new(),
                }
            }
            other => return Err(RowValueError::Unsupported(other.clone())),
        })
    }

    fn push_null(&mut self) {
        match self {
            Self::Null(len) => *len += 1,
            Self::Boolean(values) => values.push(None),
            Self::Fixed {
                width,
                bytes,
                valid,
            } => {
                bytes.resize(bytes.len() + *width, 0);
                valid.push(false);
            }
            Self::Bytes(values) => values.push(None),
            Self::Struct { children, valid } => {
                children.iter_mut().for_each(Self::push_null);
                valid.push(false);
            }
            Self::List {
                child,
                offsets,
                valid,
                fixed,
            } => {
                let last = offsets.last().copied().unwrap_or(0);
                let size = fixed.unwrap_or(0);
                for _ in 0..size {
                    child.push_null();
                }
                offsets.push(last + size);
                valid.push(false);
            }
            Self::Map { offsets, valid, .. } => {
                let last = offsets.last().copied().unwrap_or(0);
                offsets.push(last);
                valid.push(false);
            }
        }
    }

    fn push_value(&mut self, reader: &mut Reader<'_>) -> Result<(), RowValueError> {
        match self {
            // A null-typed column is NULL in every row; a value for it means the bytes are not ours.
            Self::Null(_) => return Err(RowValueError::Corrupt("a value for a null-typed column")),
            Self::Boolean(values) => values.push(Some(reader.take(1)?[0] != 0)),
            Self::Fixed {
                width,
                bytes,
                valid,
            } => {
                bytes.extend_from_slice(reader.take(*width)?);
                valid.push(true);
            }
            Self::Bytes(values) => {
                let len = reader.len()?;
                values.push(Some(reader.take(len)?.to_vec()));
            }
            Self::Struct { children, valid } => {
                decode_body(children, reader)?;
                valid.push(true);
            }
            Self::List {
                child,
                offsets,
                valid,
                fixed,
            } => {
                let count = reader.len()?;
                // Two corrupt counts that cancel out would pass the array's length check and shift values.
                if fixed.is_some_and(|size| size != count) {
                    return Err(RowValueError::Corrupt(
                        "a fixed-size list with another element count",
                    ));
                }
                decode_elements(child, count, reader)?;
                let last = offsets.last().copied().unwrap_or(0);
                offsets.push(last + count);
                valid.push(true);
            }
            Self::Map {
                keys,
                values,
                offsets,
                valid,
            } => {
                let count = reader.len()?;
                decode_elements(keys, count, reader)?;
                decode_elements(values, count, reader)?;
                let last = offsets.last().copied().unwrap_or(0);
                offsets.push(last + count);
                valid.push(true);
            }
        }
        Ok(())
    }

    fn finish(self, data_type: &DataType) -> Result<ArrayRef, RowValueError> {
        Ok(match (self, data_type) {
            (Self::Null(len), _) => Arc::new(NullArray::new(len)),
            (Self::Boolean(values), _) => Arc::new(BooleanArray::from(values)),
            (Self::Fixed { bytes, valid, .. }, _) => {
                let data = ArrayData::builder(data_type.clone())
                    .len(valid.len())
                    .add_buffer(Buffer::from_vec(bytes))
                    .nulls(nulls(&valid))
                    // A `Vec<u8>` allocation is 1-byte aligned; decimal128 and others need more.
                    .align_buffers(true)
                    .build()?;
                make_array(data)
            }
            (Self::Bytes(values), _) => finish_bytes(values, data_type)?,
            (Self::Struct { children, valid }, DataType::Struct(fields)) => {
                let arrays = children
                    .into_iter()
                    .zip(fields.iter())
                    .map(|(c, f)| c.finish(f.data_type()))
                    .collect::<Result<Vec<_>, _>>()?;
                Arc::new(StructArray::try_new(fields.clone(), arrays, nulls(&valid))?)
            }
            (
                Self::List {
                    child,
                    offsets,
                    valid,
                    ..
                },
                DataType::List(f),
            ) => {
                let values = child.finish(f.data_type())?;
                let offsets = offset_buffer::<i32>(&offsets)?;
                Arc::new(ListArray::try_new(
                    Arc::clone(f),
                    offsets,
                    values,
                    nulls(&valid),
                )?)
            }
            (
                Self::List {
                    child,
                    offsets,
                    valid,
                    ..
                },
                DataType::LargeList(f),
            ) => {
                let values = child.finish(f.data_type())?;
                let offsets = offset_buffer::<i64>(&offsets)?;
                Arc::new(LargeListArray::try_new(
                    Arc::clone(f),
                    offsets,
                    values,
                    nulls(&valid),
                )?)
            }
            (Self::List { child, valid, .. }, DataType::FixedSizeList(f, size)) => {
                let values = child.finish(f.data_type())?;
                Arc::new(FixedSizeListArray::try_new(
                    Arc::clone(f),
                    *size,
                    values,
                    nulls(&valid),
                )?)
            }
            (
                Self::Map {
                    keys,
                    values,
                    offsets,
                    valid,
                },
                DataType::Map(entries, sorted),
            ) => {
                let DataType::Struct(kv) = entries.data_type() else {
                    return Err(RowValueError::Unsupported(data_type.clone()));
                };
                let keys = keys.finish(kv[0].data_type())?;
                let values = values.finish(kv[1].data_type())?;
                let entry_array = StructArray::try_new(kv.clone(), vec![keys, values], None)?;
                let offsets = offset_buffer::<i32>(&offsets)?;
                Arc::new(MapArray::try_new(
                    Arc::clone(entries),
                    offsets,
                    entry_array,
                    nulls(&valid),
                    *sorted,
                )?)
            }
            (_, other) => return Err(RowValueError::Unsupported(other.clone())),
        })
    }
}

fn nulls(valid: &[bool]) -> Option<NullBuffer> {
    valid
        .iter()
        .any(|v| !v)
        .then(|| NullBuffer::from(valid.to_vec()))
}

fn offset_buffer<O: arrow_array::OffsetSizeTrait>(
    offsets: &[usize],
) -> Result<OffsetBuffer<O>, RowValueError> {
    let converted = offsets
        .iter()
        .map(|&o| O::from_usize(o).ok_or(RowValueError::TooLong(o)))
        .collect::<Result<Vec<O>, _>>()?;
    Ok(OffsetBuffer::new(converted.into()))
}

fn finish_bytes(
    values: Vec<Option<Vec<u8>>>,
    data_type: &DataType,
) -> Result<ArrayRef, RowValueError> {
    let strings = || -> Result<Vec<Option<String>>, RowValueError> {
        values
            .iter()
            .map(|v| {
                v.as_ref()
                    .map(|b| String::from_utf8(b.clone()).map_err(|_| RowValueError::NotUtf8))
                    .transpose()
            })
            .collect()
    };
    Ok(match data_type {
        DataType::Utf8 => Arc::new(StringArray::from(strings()?)),
        DataType::LargeUtf8 => Arc::new(LargeStringArray::from(strings()?)),
        DataType::Utf8View => Arc::new(StringViewArray::from_iter(strings()?)),
        DataType::Binary => Arc::new(BinaryArray::from_iter(values)),
        DataType::LargeBinary => Arc::new(LargeBinaryArray::from_iter(values)),
        DataType::BinaryView => Arc::new(BinaryViewArray::from_iter(values)),
        DataType::FixedSizeBinary(size) => Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(values.into_iter(), *size)?,
        ),
        other => return Err(RowValueError::Unsupported(other.clone())),
    })
}

#[cfg(test)]
mod tests;
