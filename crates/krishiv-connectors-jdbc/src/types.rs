// SPDX-License-Identifier: Apache-2.0
//! Which Spark type a Postgres column reads as, and how its values are decoded (design 4.1).
//! Built-in scalar types only: arrays, domains and extension types are resolved from the catalog
//! before they reach here.

use crate::clock::SparkLine;
use arrow_schema::{DataType, TimeUnit};

/// The numbers the server gives its built-in types.
mod oid {
    pub(super) const BOOL: u32 = 16;
    pub(super) const BYTEA: u32 = 17;
    pub(super) const NAME: u32 = 19;
    pub(super) const INT8: u32 = 20;
    pub(super) const INT2: u32 = 21;
    pub(super) const INT4: u32 = 23;
    pub(super) const TEXT: u32 = 25;
    pub(super) const OID: u32 = 26;
    pub(super) const JSON: u32 = 114;
    pub(super) const FLOAT4: u32 = 700;
    pub(super) const FLOAT8: u32 = 701;
    pub(super) const BPCHAR: u32 = 1042;
    pub(super) const VARCHAR: u32 = 1043;
    pub(super) const DATE: u32 = 1082;
    pub(super) const TIME: u32 = 1083;
    pub(super) const TIMESTAMP: u32 = 1114;
    pub(super) const TIMESTAMPTZ: u32 = 1184;
    pub(super) const TIMETZ: u32 = 1266;
    pub(super) const BIT: u32 = 1560;
    pub(super) const NUMERIC: u32 = 1700;
    pub(super) const UUID: u32 = 2950;
    pub(super) const JSONB: u32 = 3802;
}

const MAX_PRECISION: u32 = 38;
/// The size of a length word, which the server adds to most type modifiers.
const HEADER: i32 = 4;

/// How one column's values are read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decoder {
    /// `bool`.
    Bool,
    /// `bit(1)`, a BOOLEAN.
    OneBit,
    /// `int2`.
    Int2,
    /// `int4`.
    Int4,
    /// `int8`.
    Int8,
    /// `oid`.
    Oid,
    /// `oid` as an array's element, which is a BIGINT.
    ElementOid,
    /// `float4`.
    Float4,
    /// `float8`.
    Float8,
    /// `numeric`, rounded to the scale.
    Numeric {
        /// Digits of the decimal type.
        precision: u8,
        /// Digits after the point.
        scale: u8,
    },
    /// The bytes are the text.
    Text,
    /// `jsonb`.
    Jsonb,
    /// `uuid`.
    Uuid,
    /// `bytea`.
    Bytes,
    /// `bit(n)` for n over 1.
    Bits,
    /// `date`.
    Date,
    /// `timestamp`.
    Timestamp,
    /// `timestamptz`.
    TimestampTz,
    /// `time`.
    Time,
    /// `timetz`.
    TimeTz,
    /// Any other type: the query asks the server for its text.
    ServerText,
}

/// The precision and scale of a `numeric` with type modifier `modifier`, `-1` for none.
fn decimal(modifier: i32, in_array: bool) -> (u8, u8) {
    let Some(packed) = modifier
        .checked_sub(HEADER)
        .and_then(|packed| u32::try_from(packed).ok())
    else {
        return (38, 18);
    };
    // As pgjdbc: the low half unsigned, so a negative scale is a very large one.
    let (precision, scale) = (packed >> 16, packed & 0xffff);
    let (precision, scale) = if precision > MAX_PRECISION {
        let lost = if in_array {
            0
        } else {
            precision - MAX_PRECISION
        };
        (MAX_PRECISION, scale.saturating_sub(lost))
    } else {
        (precision.max(scale), scale)
    };
    let bounded = |n: u32| u8::try_from(n.min(MAX_PRECISION)).unwrap_or(38);
    (bounded(precision), bounded(scale))
}

impl Decoder {
    /// The decoder of the built-in type `type_oid` with type modifier `modifier`, for a column or,
    /// with `in_array`, for the elements of an array.
    #[must_use]
    pub fn of(type_oid: u32, modifier: i32, in_array: bool) -> Self {
        match type_oid {
            oid::BOOL => Self::Bool,
            // A `bit` with no length, as an expression has, is bytes: Spark sees a size of -1.
            oid::BIT if modifier == 1 => Self::OneBit,
            oid::BIT => Self::Bits,
            oid::INT2 => Self::Int2,
            oid::INT4 => Self::Int4,
            oid::INT8 => Self::Int8,
            oid::OID if in_array => Self::ElementOid,
            oid::OID => Self::Oid,
            oid::FLOAT4 => Self::Float4,
            oid::FLOAT8 => Self::Float8,
            oid::NUMERIC => {
                let (precision, scale) = decimal(modifier, in_array);
                Self::Numeric { precision, scale }
            }
            oid::TEXT | oid::VARCHAR | oid::BPCHAR | oid::NAME | oid::JSON => Self::Text,
            oid::JSONB => Self::Jsonb,
            oid::UUID => Self::Uuid,
            oid::BYTEA => Self::Bytes,
            oid::DATE => Self::Date,
            oid::TIMESTAMP => Self::Timestamp,
            oid::TIMESTAMPTZ => Self::TimestampTz,
            oid::TIME => Self::Time,
            oid::TIMETZ => Self::TimeTz,
            _ => Self::ServerText,
        }
    }

    /// Whether `line` reads this type as `TIMESTAMP_NTZ` when the caller prefers it (`prefer`).
    /// Spark 4 does for `timestamp` and `time`; Spark 3.5 for `timestamp` and `timestamptz`
    /// columns, and for no array.
    #[must_use]
    pub fn is_ntz(self, prefer: bool, line: SparkLine, in_array: bool) -> bool {
        prefer
            && match (self, line) {
                (Self::Timestamp | Self::Time, SparkLine::V4) => true,
                (Self::Timestamp | Self::TimestampTz, SparkLine::V3) => !in_array,
                _ => false,
            }
    }

    /// The Arrow type the column is built as; `ntz` is [`Decoder::is_ntz`]'s answer.
    #[must_use]
    pub fn arrow_type(self, ntz: bool) -> DataType {
        let timestamp =
            |ntz: bool| DataType::Timestamp(TimeUnit::Microsecond, (!ntz).then(|| "UTC".into()));
        match self {
            Self::Bool | Self::OneBit => DataType::Boolean,
            Self::Int2 => DataType::Int16,
            Self::Int4 => DataType::Int32,
            Self::Int8 | Self::ElementOid => DataType::Int64,
            Self::Oid => DataType::Decimal128(20, 0),
            Self::Float4 => DataType::Float32,
            Self::Float8 => DataType::Float64,
            Self::Numeric { precision, scale } => {
                DataType::Decimal128(precision, scale.cast_signed())
            }
            Self::Text | Self::Jsonb | Self::Uuid | Self::ServerText => DataType::Utf8View,
            Self::Bytes | Self::Bits => DataType::BinaryView,
            Self::Date => DataType::Date32,
            Self::Timestamp | Self::TimestampTz | Self::Time => timestamp(ntz),
            Self::TimeTz => timestamp(false),
        }
    }
}

#[cfg(test)]
#[path = "types_tests.rs"]
mod tests;
