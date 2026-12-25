// SPDX-License-Identifier: Apache-2.0
//! The rough width of a decoded row, for the Avro decoder's working-set
//! estimate.

use arrow_schema::{DataType, SchemaRef};

/// A rough width of one row of `schema`, for the working-set estimate.
pub(super) fn row_width(schema: &SchemaRef) -> usize {
    fn width(dt: &DataType) -> usize {
        match dt {
            DataType::Null => 0,
            DataType::Boolean => 1,
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Float32
            | DataType::Date32
            | DataType::Date64 => 4,
            DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
            | DataType::Dictionary(_, _)
            | DataType::RunEndEncoded(_, _) => 8,
            DataType::Float16 => 2,
            DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::Duration(_)
            | DataType::Interval(_) => 16,
            DataType::Utf8View | DataType::BinaryView => 48,
            DataType::Utf8 | DataType::Binary => 32,
            DataType::LargeUtf8
            | DataType::LargeBinary
            | DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::Map(_, _)
            | DataType::Union(_, _) => 64,
            DataType::FixedSizeBinary(n) => usize::try_from(*n).unwrap_or(usize::MAX),
            DataType::Struct(fields) => fields.iter().map(|f| width(f.data_type())).sum(),
        }
    }
    schema.fields().iter().map(|f| width(f.data_type())).sum()
}
