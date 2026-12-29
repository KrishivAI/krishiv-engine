// SPDX-License-Identifier: Apache-2.0
//! One column of the batch being built: the fields of its `COPY` rows, decoded straight into an
//! Arrow builder (design 3, 4.1). The bytes are the server's and are not trusted.

use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_array::builder::{
    ArrayBuilder, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder,
    Float64Builder, Int16Builder, Int32Builder, Int64Builder, StringBuilder,
    TimestampMicrosecondBuilder,
};
use arrow_schema::DataType;

use crate::binary::{self, ValueError, fixed};
use crate::clock::Clock;
use crate::types::Decoder;

/// The microseconds of `24:00`, the last time of day the server holds.
const END_OF_DAY: i64 = 86_400_000_000;
/// The most bytes a string or binary column can hold, by its `i32` offsets.
const MAX_BYTES: usize = i32::MAX as usize;

#[derive(Debug)]
enum Values {
    Boolean(BooleanBuilder),
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Decimal(Decimal128Builder),
    Text(StringBuilder),
    Binary(BinaryBuilder),
    Date(Date32Builder),
    Timestamp(TimestampMicrosecondBuilder),
}

/// The values of one column, being collected.
#[derive(Debug)]
pub struct Column {
    decoder: Decoder,
    ntz: bool,
    values: Values,
}

impl Column {
    /// A column read by `decoder`; `ntz` as in [`Decoder::arrow_type`].
    ///
    /// # Errors
    /// [`ValueError::Malformed`] for a decimal precision and scale Arrow does not have.
    pub fn new(decoder: Decoder, ntz: bool) -> Result<Self, ValueError> {
        let values = match decoder.arrow_type(ntz) {
            DataType::Boolean => Values::Boolean(BooleanBuilder::new()),
            DataType::Int16 => Values::Int16(Int16Builder::new()),
            DataType::Int32 => Values::Int32(Int32Builder::new()),
            DataType::Int64 => Values::Int64(Int64Builder::new()),
            DataType::Float32 => Values::Float32(Float32Builder::new()),
            DataType::Float64 => Values::Float64(Float64Builder::new()),
            DataType::Decimal128(precision, scale) => Values::Decimal(
                Decimal128Builder::new()
                    .with_precision_and_scale(precision, scale)
                    .map_err(|_| ValueError::Malformed)?,
            ),
            DataType::Utf8 => Values::Text(StringBuilder::new()),
            DataType::Binary => Values::Binary(BinaryBuilder::new()),
            DataType::Date32 => Values::Date(Date32Builder::new()),
            DataType::Timestamp(_, zone) => {
                Values::Timestamp(TimestampMicrosecondBuilder::new().with_timezone_opt(zone))
            }
            _ => return Err(ValueError::Malformed),
        };
        Ok(Self {
            decoder,
            ntz,
            values,
        })
    }

    /// Appends one field, `None` for NULL.
    ///
    /// # Errors
    /// [`ValueError`] when the bytes are not a value of the column's type, or the value does not
    /// fit it. Nothing is appended then.
    pub fn append(&mut self, field: Option<&[u8]>, clock: &Clock<'_>) -> Result<(), ValueError> {
        let Some(field) = field else {
            self.append_null();
            return Ok(());
        };
        let decoder = self.decoder;
        match &mut self.values {
            Values::Boolean(values) => values.append_value(match decoder {
                Decoder::OneBit => match binary::bit_digits(field)?.as_slice() {
                    [digit] => *digit == b'1',
                    _ => return Err(ValueError::Malformed),
                },
                _ => binary::boolean(field)?,
            }),
            Values::Int16(values) => values.append_value(i16::from_be_bytes(fixed(field)?)),
            Values::Int32(values) => values.append_value(i32::from_be_bytes(fixed(field)?)),
            Values::Int64(values) => values.append_value(match decoder {
                Decoder::ElementOid => i64::from(u32::from_be_bytes(fixed(field)?)),
                _ => i64::from_be_bytes(fixed(field)?),
            }),
            Values::Float32(values) => values.append_value(f32::from_be_bytes(fixed(field)?)),
            Values::Float64(values) => values.append_value(f64::from_be_bytes(fixed(field)?)),
            Values::Decimal(values) => values.append_value(match decoder {
                Decoder::Numeric { precision, scale } => binary::numeric(field, precision, scale)?,
                _ => i128::from(u32::from_be_bytes(fixed(field)?)),
            }),
            Values::Text(values) => {
                let used = values.values_slice().len();
                let uuid;
                let text = match decoder {
                    Decoder::Uuid => {
                        uuid = binary::uuid(field)?;
                        &uuid
                    }
                    Decoder::Jsonb => binary::jsonb(field)?,
                    _ => std::str::from_utf8(field).map_err(|_| ValueError::Malformed)?,
                };
                room(used, text.len())?;
                values.append_value(text);
            }
            Values::Binary(values) => {
                let used = values.values_slice().len();
                let digits;
                let bytes = if decoder == Decoder::Bits {
                    digits = binary::bit_digits(field)?;
                    &digits
                } else {
                    field
                };
                room(used, bytes.len())?;
                values.append_value(bytes);
            }
            Values::Date(values) => {
                values.append_value(clock.date(i32::from_be_bytes(fixed(field)?))?);
            }
            Values::Timestamp(values) => {
                values.append_value(moment(decoder, self.ntz, field, clock)?);
            }
        }
        Ok(())
    }

    /// Appends `bytes` as they are to a binary column.
    pub(crate) fn append_bytes(&mut self, bytes: &[u8]) -> Result<(), ValueError> {
        let Values::Binary(values) = &mut self.values else {
            return Err(ValueError::Malformed);
        };
        room(values.values_slice().len(), bytes.len())?;
        values.append_value(bytes);
        Ok(())
    }

    fn append_null(&mut self) {
        match &mut self.values {
            Values::Boolean(values) => values.append_null(),
            Values::Int16(values) => values.append_null(),
            Values::Int32(values) => values.append_null(),
            Values::Int64(values) => values.append_null(),
            Values::Float32(values) => values.append_null(),
            Values::Float64(values) => values.append_null(),
            Values::Decimal(values) => values.append_null(),
            Values::Text(values) => values.append_null(),
            Values::Binary(values) => values.append_null(),
            Values::Date(values) => values.append_null(),
            Values::Timestamp(values) => values.append_null(),
        }
    }

    /// The values appended so far, as an array; the column is empty afterwards.
    pub fn finish(&mut self) -> ArrayRef {
        match &mut self.values {
            Values::Boolean(values) => Arc::new(values.finish()),
            Values::Int16(values) => Arc::new(values.finish()),
            Values::Int32(values) => Arc::new(values.finish()),
            Values::Int64(values) => Arc::new(values.finish()),
            Values::Float32(values) => Arc::new(values.finish()),
            Values::Float64(values) => Arc::new(values.finish()),
            Values::Decimal(values) => ArrayBuilder::finish(values),
            Values::Text(values) => Arc::new(values.finish()),
            Values::Binary(values) => Arc::new(values.finish()),
            Values::Date(values) => Arc::new(values.finish()),
            Values::Timestamp(values) => Arc::new(values.finish()),
        }
    }
}

/// Refuses a value that would take the column past its offsets, where the builder would panic.
fn room(used: usize, more: usize) -> Result<(), ValueError> {
    match used.checked_add(more) {
        Some(total) if total <= MAX_BYTES => Ok(()),
        _ => Err(ValueError::OutOfRange),
    }
}

/// The value of one of the four types read as a timestamp.
fn moment(decoder: Decoder, ntz: bool, field: &[u8], clock: &Clock<'_>) -> Result<i64, ValueError> {
    let time_of_day = |bytes: [u8; 8]| {
        let micros = i64::from_be_bytes(bytes);
        (0..=END_OF_DAY)
            .contains(&micros)
            .then_some(micros)
            .ok_or(ValueError::Malformed)
    };
    match decoder {
        Decoder::Timestamp => clock.timestamp(i64::from_be_bytes(fixed(field)?), ntz),
        Decoder::TimestampTz => clock.timestamptz(i64::from_be_bytes(fixed(field)?), ntz),
        Decoder::Time => Ok(clock.time(time_of_day(fixed(field)?)?, ntz)),
        Decoder::TimeTz => {
            let (time, zone) = field.split_at_checked(8).ok_or(ValueError::Malformed)?;
            let seconds_west = i32::from_be_bytes(fixed(zone)?);
            // The server's zones stay within 16 hours of UTC.
            if seconds_west.unsigned_abs() >= 86_400 {
                return Err(ValueError::Malformed);
            }
            Ok(clock.timetz(time_of_day(fixed(time)?)?, seconds_west))
        }
        _ => Err(ValueError::Malformed),
    }
}

#[cfg(test)]
#[path = "column_tests.rs"]
mod tests;
