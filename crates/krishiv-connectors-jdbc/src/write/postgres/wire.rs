// SPDX-License-Identifier: Apache-2.0
//! A parameter as PostgreSQL's protocol carries it, and the type an insert declares for a column, as
//! pgjdbc sends them.

use std::error::Error;

use tokio_postgres::types::private::BytesMut;
use tokio_postgres::types::{Format, IsNull, ToSql, Type};

use crate::dialect::ColumnType;
use crate::write::encode::Parameter;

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
        ColumnType::Date
        | ColumnType::Timestamp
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
