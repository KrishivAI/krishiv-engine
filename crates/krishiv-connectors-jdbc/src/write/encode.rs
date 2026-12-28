// SPDX-License-Identifier: Apache-2.0
//! One Arrow value as a parameter of the insert, typed and written as pgjdbc does (design 0.4 jdbc
//! §2).
//!
//! The declared type decides which assignment casts the server applies when the target column has
//! another type, so it is pgjdbc's and not the column's: a SMALLINT value is sent as `int4`. Dates
//! and times have no declared type, and the server reads their text by the column.

use std::error::Error;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal32Type, Decimal64Type, Decimal128Type, Float32Type, Float64Type, Int8Type,
    Int16Type, Int32Type, Int64Type, Time64NanosecondType, TimestampMicrosecondType,
    TimestampNanosecondType,
};
use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType;
use tokio_postgres::types::private::BytesMut;
use tokio_postgres::types::{Format, IsNull, ToSql, Type};

use crate::clock::{Clock, time_text, timestamp_ntz_nanos_text};
use crate::dialect::ColumnType;

/// Why a value has no parameter. The text names the column by position, never the value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum EncodeError {
    /// Spark's `jdbc` source writes no value of this column's type.
    #[error("the value of column {position} has a type that cannot be written")]
    Unsupported {
        /// The column, from 0.
        position: usize,
    },
    /// The array is not the Arrow form of the column's type.
    #[error("column {position} does not hold the values of its type")]
    Mismatch {
        /// The column, from 0.
        position: usize,
    },
}

/// A value ready to be sent.
#[derive(Debug, Clone, PartialEq)]
pub enum Parameter<'a> {
    /// NULL.
    Null,
    /// `bool`.
    Boolean(bool),
    /// `int4`: BYTE, SHORT and INT.
    Int(i32),
    /// `int8`.
    Long(i64),
    /// `float4`.
    Float(f32),
    /// `float8`.
    Double(f64),
    /// Text that belongs to the batch.
    Str(&'a str),
    /// `bytea`.
    Bytes(&'a [u8]),
    /// Text made here: a decimal, a date or time, an array.
    Text(String),
}

impl Parameter<'_> {
    /// The bytes of the value in the message, for the bound on one round trip.
    #[must_use]
    pub fn size(&self) -> usize {
        match self {
            Self::Null => 0,
            Self::Boolean(_) => 1,
            Self::Int(_) | Self::Float(_) => 4,
            Self::Long(_) | Self::Double(_) => 8,
            Self::Str(text) => text.len(),
            Self::Bytes(bytes) => bytes.len(),
            Self::Text(text) => text.len(),
        }
    }
}

impl ToSql for Parameter<'_> {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        match self {
            Self::Null => return Ok(IsNull::Yes),
            Self::Boolean(value) => out.extend_from_slice(&[u8::from(*value)]),
            Self::Int(value) => out.extend_from_slice(&value.to_be_bytes()),
            Self::Long(value) => out.extend_from_slice(&value.to_be_bytes()),
            Self::Float(value) => out.extend_from_slice(&value.to_be_bytes()),
            Self::Double(value) => out.extend_from_slice(&value.to_be_bytes()),
            Self::Str(text) => out.extend_from_slice(text.as_bytes()),
            Self::Bytes(bytes) => out.extend_from_slice(bytes),
            Self::Text(text) => out.extend_from_slice(text.as_bytes()),
        }
        Ok(IsNull::No)
    }

    /// The statement is prepared with [`declared`] types, which these forms follow.
    fn accepts(_: &Type) -> bool {
        true
    }

    fn to_sql_checked(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        self.to_sql(ty, out)
    }

    fn encode_format(&self, _: &Type) -> Format {
        match self {
            Self::Str(_) | Self::Text(_) => Format::Text,
            _ => Format::Binary,
        }
    }
}

/// The type a column's parameters are declared with; `UNKNOWN` leaves it to the server.
#[must_use]
pub fn declared(column: Option<&ColumnType>) -> Type {
    let Some(column) = column else {
        return Type::UNKNOWN;
    };
    match column {
        ColumnType::Boolean => Type::BOOL,
        ColumnType::Byte | ColumnType::Short | ColumnType::Int => Type::INT4,
        ColumnType::Long => Type::INT8,
        ColumnType::Float => Type::FLOAT4,
        ColumnType::Double => Type::FLOAT8,
        ColumnType::Decimal(..) => Type::NUMERIC,
        ColumnType::String | ColumnType::Char(_) | ColumnType::Varchar(_) => Type::VARCHAR,
        ColumnType::Binary => Type::BYTEA,
        ColumnType::Date => Type::DATE,
        ColumnType::Timestamp
        | ColumnType::TimestampNtz
        | ColumnType::Time(_)
        | ColumnType::TimestampNanos(_) => Type::UNKNOWN,
        ColumnType::Array(element) => declared_array(element),
    }
}

/// An array is declared by the name of its element's column type, whatever its depth.
fn declared_array(element: &ColumnType) -> Type {
    match element {
        ColumnType::Array(inner) => declared_array(inner),
        ColumnType::Boolean => Type::BOOL_ARRAY,
        ColumnType::Byte | ColumnType::Short => Type::INT2_ARRAY,
        ColumnType::Int => Type::INT4_ARRAY,
        ColumnType::Long => Type::INT8_ARRAY,
        ColumnType::Float => Type::FLOAT4_ARRAY,
        ColumnType::Double => Type::FLOAT8_ARRAY,
        ColumnType::Decimal(..) => Type::NUMERIC_ARRAY,
        ColumnType::String => Type::TEXT_ARRAY,
        ColumnType::Varchar(_) => Type::VARCHAR_ARRAY,
        ColumnType::Char(_) => Type::BPCHAR_ARRAY,
        // The text of these is read in the session's zone by either timestamp type.
        ColumnType::Binary
        | ColumnType::Date
        | ColumnType::Timestamp
        | ColumnType::TimestampNtz
        | ColumnType::Time(_)
        | ColumnType::TimestampNanos(_) => Type::UNKNOWN,
    }
}

/// The parameter of one row of the column at `position`.
///
/// # Errors
/// [`EncodeError`] when the type is not written, for a value that is not null, or when `array` is
/// not of that type.
pub fn parameter<'a>(
    array: &'a dyn Array,
    column: Option<&ColumnType>,
    row: usize,
    position: usize,
    clock: &Clock<'_>,
) -> Result<Parameter<'a>, EncodeError> {
    if array.is_null(row) || *array.data_type() == DataType::Null {
        return Ok(Parameter::Null);
    }
    let unsupported = EncodeError::Unsupported { position };
    let column = column.ok_or(unsupported)?;
    if let ColumnType::Array(element) = column {
        let mut text = String::new();
        push_list(&mut text, array, element, row, clock).map_err(|e| e.at(position))?;
        return Ok(Parameter::Text(text));
    }
    let value =
        match column {
            ColumnType::Boolean => array
                .as_boolean_opt()
                .map(|a| Parameter::Boolean(a.value(row))),
            ColumnType::Byte => array
                .as_primitive_opt::<Int8Type>()
                .map(|a| Parameter::Int(a.value(row).into())),
            ColumnType::Short => array
                .as_primitive_opt::<Int16Type>()
                .map(|a| Parameter::Int(a.value(row).into())),
            ColumnType::Int => array
                .as_primitive_opt::<Int32Type>()
                .map(|a| Parameter::Int(a.value(row))),
            ColumnType::Long => array
                .as_primitive_opt::<Int64Type>()
                .map(|a| Parameter::Long(a.value(row))),
            ColumnType::Float => array
                .as_primitive_opt::<Float32Type>()
                .map(|a| Parameter::Float(a.value(row))),
            ColumnType::Double => array
                .as_primitive_opt::<Float64Type>()
                .map(|a| Parameter::Double(a.value(row))),
            ColumnType::String | ColumnType::Char(_) | ColumnType::Varchar(_) => {
                string(array, row).map(Parameter::Str)
            }
            ColumnType::Binary => bytes(array, row).map(Parameter::Bytes),
            ColumnType::Decimal(..) => decimal_text(array, row).map(Parameter::Text),
            ColumnType::Date => array
                .as_primitive_opt::<Date32Type>()
                .map(|a| Parameter::Text(clock.date_text(a.value(row)))),
            ColumnType::Timestamp => array
                .as_primitive_opt::<TimestampMicrosecondType>()
                .map(|a| Parameter::Text(clock.timestamp_text(a.value(row)))),
            ColumnType::TimestampNtz => array
                .as_primitive_opt::<TimestampMicrosecondType>()
                .map(|a| Parameter::Text(clock.timestamp_ntz_text(a.value(row)))),
            ColumnType::Time(_) => array
                .as_primitive_opt::<Time64NanosecondType>()
                .map(|a| Parameter::Text(time_text(a.value(row)))),
            // Only the Arrow type of a `TIMESTAMP_LTZ` has a zone.
            ColumnType::TimestampNanos(_) => array
                .as_primitive_opt::<TimestampNanosecondType>()
                .map(|a| {
                    let nanos = a.value(row);
                    Parameter::Text(if a.timezone().is_some() {
                        clock.timestamp_nanos_text(nanos)
                    } else {
                        timestamp_ntz_nanos_text(nanos)
                    })
                }),
            ColumnType::Array(_) => return Err(unsupported),
        };
    value.ok_or(EncodeError::Mismatch { position })
}

/// What is wrong inside an array, before its column is known.
#[derive(Debug, Clone, Copy)]
enum ElementError {
    Unsupported,
    Mismatch,
}

impl ElementError {
    fn at(self, position: usize) -> EncodeError {
        match self {
            Self::Unsupported => EncodeError::Unsupported { position },
            Self::Mismatch => EncodeError::Mismatch { position },
        }
    }
}

/// `{a,b,NULL}`: pgjdbc quotes the `toString()` of every element of an `Object[]`.
fn push_list(
    text: &mut String,
    array: &dyn Array,
    element: &ColumnType,
    row: usize,
    clock: &Clock<'_>,
) -> Result<(), ElementError> {
    let values: ArrayRef = if let Some(list) = array.as_list_opt::<i32>() {
        list.value(row)
    } else if let Some(list) = array.as_list_opt::<i64>() {
        list.value(row)
    } else {
        return Err(ElementError::Mismatch);
    };
    text.push('{');
    for index in 0..values.len() {
        if index > 0 {
            text.push(',');
        }
        if values.is_null(index) {
            text.push_str("NULL");
        } else if let ColumnType::Array(inner) = element {
            push_list(text, &values, inner, index, clock)?;
        } else {
            push_element(text, &values, element, index, clock)?;
        }
    }
    text.push('}');
    Ok(())
}

fn push_element(
    text: &mut String,
    values: &dyn Array,
    element: &ColumnType,
    row: usize,
    clock: &Clock<'_>,
) -> Result<(), ElementError> {
    let shown = match element {
        ColumnType::Boolean => values.as_boolean_opt().map(|a| a.value(row).to_string()),
        ColumnType::Byte => values
            .as_primitive_opt::<Int8Type>()
            .map(|a| a.value(row).to_string()),
        ColumnType::Short => values
            .as_primitive_opt::<Int16Type>()
            .map(|a| a.value(row).to_string()),
        ColumnType::Int => values
            .as_primitive_opt::<Int32Type>()
            .map(|a| a.value(row).to_string()),
        ColumnType::Long => values
            .as_primitive_opt::<Int64Type>()
            .map(|a| a.value(row).to_string()),
        // The shortest text that reads back as the same value; the server knows `NaN` and `inf`.
        ColumnType::Float => values
            .as_primitive_opt::<Float32Type>()
            .map(|a| a.value(row).to_string()),
        ColumnType::Double => values
            .as_primitive_opt::<Float64Type>()
            .map(|a| a.value(row).to_string()),
        ColumnType::Decimal(..) => decimal_text(values, row),
        ColumnType::String | ColumnType::Char(_) | ColumnType::Varchar(_) => {
            push_quoted(text, string(values, row).ok_or(ElementError::Mismatch)?);
            return Ok(());
        }
        ColumnType::Date => values
            .as_primitive_opt::<Date32Type>()
            .map(|a| clock.date_element(a.value(row))),
        ColumnType::Timestamp => values
            .as_primitive_opt::<TimestampMicrosecondType>()
            .map(|a| clock.timestamp_element(a.value(row))),
        ColumnType::TimestampNtz => values
            .as_primitive_opt::<TimestampMicrosecondType>()
            .map(|a| clock.timestamp_ntz_element(a.value(row))),
        ColumnType::Time(_) => values
            .as_primitive_opt::<Time64NanosecondType>()
            .map(|a| time_text(a.value(row))),
        // Unlike a column's value, a `TIMESTAMP_LTZ` in an array is sent as the wall time of UTC.
        ColumnType::TimestampNanos(_) => values
            .as_primitive_opt::<TimestampNanosecondType>()
            .map(|a| timestamp_ntz_nanos_text(a.value(row))),
        // pgjdbc refuses a `byte[]` inside an `Object[]`.
        ColumnType::Binary | ColumnType::Array(_) => return Err(ElementError::Unsupported),
    };
    push_quoted(text, &shown.ok_or(ElementError::Mismatch)?);
    Ok(())
}

fn push_quoted(text: &mut String, element: &str) {
    text.push('"');
    for c in element.chars() {
        if matches!(c, '"' | '\\') {
            text.push('\\');
        }
        text.push(c);
    }
    text.push('"');
}

fn string(array: &dyn Array, row: usize) -> Option<&str> {
    if let Some(strings) = array.as_string_view_opt() {
        return Some(strings.value(row));
    }
    if let Some(strings) = array.as_string_opt::<i32>() {
        return Some(strings.value(row));
    }
    Some(array.as_string_opt::<i64>()?.value(row))
}

fn bytes(array: &dyn Array, row: usize) -> Option<&[u8]> {
    if let Some(bytes) = array.as_binary_view_opt() {
        return Some(bytes.value(row));
    }
    if let Some(bytes) = array.as_binary_opt::<i32>() {
        return Some(bytes.value(row));
    }
    Some(array.as_binary_opt::<i64>()?.value(row))
}

#[cfg(test)]
#[path = "encode_tests.rs"]
mod tests;

/// The text of a decimal on any of the carriers the engine uses.
fn decimal_text(array: &dyn Array, row: usize) -> Option<String> {
    let wide = array.as_primitive_opt::<Decimal128Type>();
    wide.map(|a| a.value_as_string(row))
        .or_else(|| {
            let medium = array.as_primitive_opt::<Decimal64Type>();
            medium.map(|a| a.value_as_string(row))
        })
        .or_else(|| {
            let small = array.as_primitive_opt::<Decimal32Type>();
            small.map(|a| a.value_as_string(row))
        })
}
