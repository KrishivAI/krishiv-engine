// SPDX-License-Identifier: Apache-2.0
//! The columns of a captured table: which types are read, how the server is asked for them, and their values.
//!
//! The copy and the changes ask with the same expressions and read the answers with the same code, so a row has the
//! same values on both ways.

use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_array::builder::{
    BinaryViewBuilder, BooleanBuilder, Date32Builder, Decimal64Builder, Decimal128Builder,
    Float32Builder, Float64Builder, Int16Builder, Int32Builder, Int64Builder, StringViewBuilder,
    TimestampMicrosecondBuilder,
};
use arrow_schema::{DataType as ArrowType, FieldRef};
use krishiv_types::arrow::TIMESTAMP_ARROW_TIME_ZONE;
use krishiv_types::{DataType, DecimalType};
use serde::{Deserialize, Serialize};
use tiberius::{ColumnData, Row};

use super::query::{QueryError, cell, quoted};

/// Days from 0001-01-01, where the server counts from, to 1970-01-01.
const EPOCH_DAYS: i64 = 719_162;
const DAY_MICROS: i64 = 86_400_000_000;

/// How a column's values are asked for and read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
    /// `tinyint` and `smallint`.
    Short,
    /// `int`.
    Int,
    /// `bigint`.
    Long,
    /// `bit`.
    Bool,
    /// `real`.
    Float,
    /// `float`.
    Double,
    /// `decimal`, `numeric`, `money` and `smallmoney`.
    Decimal {
        /// All digits.
        precision: u8,
        /// The digits after the point.
        scale: u8,
        /// Whether it is a money type, which the client would read as a float.
        money: bool,
    },
    /// `date`.
    Date,
    /// `datetime2`, and with their digits after the second `datetime` and `smalldatetime`.
    DateTime(Option<u8>),
    /// `datetimeoffset`: a moment, without the offset it was written with.
    Instant,
    /// `char`, `varchar`, `nchar`, `nvarchar`, `text` and `ntext`.
    Text,
    /// `xml`.
    Xml,
    /// `uniqueidentifier`, as text in capitals, as the server shows it.
    Guid,
    /// `binary`, `varbinary`, `image` and `rowversion`.
    Bytes,
}

impl Kind {
    /// The kind of a type of the server; `None` when it is not read.
    #[must_use]
    pub fn of(type_name: &str, precision: u8, scale: u8) -> Option<Self> {
        Some(match type_name {
            "tinyint" | "smallint" => Self::Short,
            "int" => Self::Int,
            "bigint" => Self::Long,
            "bit" => Self::Bool,
            "real" => Self::Float,
            "float" => Self::Double,
            "decimal" | "numeric" => Self::Decimal {
                precision,
                scale,
                money: false,
            },
            "money" => Self::Decimal {
                precision: 19,
                scale: 4,
                money: true,
            },
            "smallmoney" => Self::Decimal {
                precision: 10,
                scale: 4,
                money: true,
            },
            "date" => Self::Date,
            "datetime" => Self::DateTime(Some(3)),
            "smalldatetime" => Self::DateTime(Some(0)),
            "datetime2" => Self::DateTime(None),
            "datetimeoffset" => Self::Instant,
            "char" | "varchar" | "nchar" | "nvarchar" | "text" | "ntext" => Self::Text,
            "xml" => Self::Xml,
            "uniqueidentifier" => Self::Guid,
            "binary" | "varbinary" | "image" | "timestamp" | "rowversion" => Self::Bytes,
            _ => return None,
        })
    }

    /// The type of the query's column; `None` for a decimal that no decimal type holds.
    #[must_use]
    pub fn data_type(self) -> Option<DataType> {
        Some(match self {
            Self::Short => DataType::Short,
            Self::Int => DataType::Integer,
            Self::Long => DataType::Long,
            Self::Bool => DataType::Boolean,
            Self::Float => DataType::Float,
            Self::Double => DataType::Double,
            Self::Decimal {
                precision, scale, ..
            } => DataType::Decimal(
                DecimalType::try_new(u32::from(precision), u32::from(scale)).ok()?,
            ),
            Self::Date => DataType::Date,
            Self::DateTime(_) => DataType::TimestampNtz,
            Self::Instant => DataType::Timestamp,
            Self::Text | Self::Xml | Self::Guid => DataType::String,
            Self::Bytes => DataType::Binary,
        })
    }

    /// The expression that asks for the column `name` of `table`.
    fn expression(self, table: &str, name: &str) -> String {
        let column = format!("{table}.{}", quoted(name));
        match self {
            Self::Decimal {
                precision,
                scale,
                money: true,
            } => format!("CONVERT(decimal({precision},{scale}), {column})"),
            Self::DateTime(Some(digits)) => format!("CONVERT(datetime2({digits}), {column})"),
            Self::Instant => {
                format!("CONVERT(datetime2(7), SWITCHOFFSET({column}, '+00:00'))")
            }
            Self::Xml => format!("CONVERT(nvarchar(max), {column})"),
            Self::Guid => format!("CONVERT(nchar(36), {column})"),
            _ => column,
        }
    }
}

/// One column that is read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Column {
    /// Its name.
    pub name: String,
    /// Its place in the update mask, from 1.
    pub ordinal: u32,
    /// How it is read.
    pub kind: Kind,
    /// Whether it is part of the table's key.
    pub key: bool,
    /// Whether the server may give NULL for its value in a delete, whatever the value was.
    pub large: bool,
}

impl Column {
    /// The query's column: it may always be NULL, since a later version of the table may lack it.
    #[must_use]
    pub fn field(&self) -> Option<FieldRef> {
        Some(Arc::new(
            self.kind.data_type()?.to_arrow_field(&self.name, true),
        ))
    }
}

/// The select list of `columns`, each from `table`; empty, or with a comma before each.
pub(super) fn select_list(table: &str, columns: &[Column]) -> String {
    let mut list = String::new();
    for column in columns {
        list.push_str(", ");
        list.push_str(&column.kind.expression(table, &column.name));
    }
    list
}

/// One value.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Cell {
    Null,
    Bool(bool),
    Short(i16),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    Decimal(i128),
    Date(i32),
    Micros(i64),
    Text(String),
    Bytes(Vec<u8>),
}

impl Cell {
    /// The memory of the value.
    pub(super) fn size(&self) -> usize {
        match self {
            Self::Text(text) => text.len(),
            Self::Bytes(bytes) => bytes.len(),
            _ => 16,
        }
    }
}

/// The value at `at` of a row, asked for as a column of `kind`.
pub(super) fn read(row: &Row, at: usize, kind: Kind) -> Result<Cell, QueryError> {
    const WRONG: QueryError = QueryError::Answer("a column has another type than the server said");
    let value = match (kind, cell(row, at)?) {
        (Kind::Short, ColumnData::U8(v)) => v.map(|v| Cell::Short(i16::from(v))),
        (Kind::Short, ColumnData::I16(v)) => v.map(Cell::Short),
        (Kind::Int, ColumnData::I32(v)) => v.map(Cell::Int),
        (Kind::Long, ColumnData::I64(v)) => v.map(Cell::Long),
        (Kind::Bool, ColumnData::Bit(v)) => v.map(Cell::Bool),
        (Kind::Float, ColumnData::F32(v)) => v.map(Cell::Float),
        (Kind::Double, ColumnData::F64(v)) => v.map(Cell::Double),
        (Kind::Decimal { scale, .. }, ColumnData::Numeric(v)) => match v {
            Some(v) if v.scale() == scale => Some(Cell::Decimal(v.value())),
            Some(_) => return Err(WRONG),
            None => None,
        },
        (Kind::Date, ColumnData::Date(v)) => match v {
            Some(v) => Some(Cell::Date(
                i32::try_from(i64::from(v.days()) - EPOCH_DAYS).map_err(|_| WRONG)?,
            )),
            None => None,
        },
        (Kind::DateTime(_) | Kind::Instant, ColumnData::DateTime2(v)) => match v {
            Some(v) => Some(Cell::Micros(
                micros(v.date().days(), v.time().increments(), v.time().scale()).ok_or(WRONG)?,
            )),
            None => None,
        },
        (Kind::Text | Kind::Xml | Kind::Guid, ColumnData::String(v)) => {
            v.as_deref().map(|v| Cell::Text(v.to_owned()))
        }
        (Kind::Bytes, ColumnData::Binary(v)) => v.as_deref().map(|v| Cell::Bytes(v.to_vec())),
        _ => return Err(WRONG),
    };
    Ok(value.unwrap_or(Cell::Null))
}

/// Microseconds since 1970 of a date and a time of the server; what is finer is cut off.
fn micros(days: u32, increments: u64, scale: u8) -> Option<i64> {
    let increments = i64::try_from(increments).ok()?;
    let time = match scale {
        0..=6 => increments.checked_mul(10_i64.pow(u32::from(6 - scale)))?,
        7 => increments / 10,
        _ => return None,
    };
    (i64::from(days) - EPOCH_DAYS)
        .checked_mul(DAY_MICROS)?
        .checked_add(time)
}

macro_rules! builders {
    ($($name:ident($builder:ty)),* $(,)?) => {
        /// Collects the values of one column.
        #[derive(Debug)]
        pub(super) enum ColumnBuilder { $($name($builder)),* }

        impl ColumnBuilder {
            fn null(&mut self) {
                match self { $(Self::$name(b) => b.append_null()),* }
            }

            /// The column.
            pub(super) fn finish(&mut self) -> ArrayRef {
                match self { $(Self::$name(b) => Arc::new(b.finish())),* }
            }
        }
    };
}

builders! {
    Bool(BooleanBuilder),
    Short(Int16Builder),
    Int(Int32Builder),
    Long(Int64Builder),
    Float(Float32Builder),
    Double(Float64Builder),
    Decimal(Decimal128Builder),
    NarrowDecimal(Decimal64Builder),
    Date(Date32Builder),
    Micros(TimestampMicrosecondBuilder),
    Text(StringViewBuilder),
    Bytes(BinaryViewBuilder),
}

impl ColumnBuilder {
    /// A builder for columns of `kind`; `None` when no type holds them.
    pub(super) fn new(kind: Kind) -> Option<Self> {
        let data_type = kind.data_type()?;
        Some(match kind {
            Kind::Short => Self::Short(Int16Builder::new()),
            Kind::Int => Self::Int(Int32Builder::new()),
            Kind::Long => Self::Long(Int64Builder::new()),
            Kind::Bool => Self::Bool(BooleanBuilder::new()),
            Kind::Float => Self::Float(Float32Builder::new()),
            Kind::Double => Self::Double(Float64Builder::new()),
            Kind::Decimal { .. } => match data_type.to_arrow() {
                // Krishiv's decimals of at most 18 digits are Arrow's Decimal64.
                narrow @ ArrowType::Decimal64(..) => {
                    Self::NarrowDecimal(Decimal64Builder::new().with_data_type(narrow))
                }
                wide => Self::Decimal(Decimal128Builder::new().with_data_type(wide)),
            },
            Kind::Date => Self::Date(Date32Builder::new()),
            Kind::DateTime(_) => Self::Micros(TimestampMicrosecondBuilder::new()),
            Kind::Instant => Self::Micros(
                TimestampMicrosecondBuilder::new().with_timezone(TIMESTAMP_ARROW_TIME_ZONE),
            ),
            Kind::Text | Kind::Xml | Kind::Guid => Self::Text(StringViewBuilder::new()),
            Kind::Bytes => Self::Bytes(BinaryViewBuilder::new()),
        })
    }

    /// Adds a value; false when it is of another type or too large.
    pub(super) fn append(&mut self, cell: &Cell) -> bool {
        match (self, cell) {
            (builder, Cell::Null) => builder.null(),
            (Self::Bool(b), Cell::Bool(v)) => b.append_value(*v),
            (Self::Short(b), Cell::Short(v)) => b.append_value(*v),
            (Self::Int(b), Cell::Int(v)) => b.append_value(*v),
            (Self::Long(b), Cell::Long(v)) => b.append_value(*v),
            (Self::Float(b), Cell::Float(v)) => b.append_value(*v),
            (Self::Double(b), Cell::Double(v)) => b.append_value(*v),
            (Self::Decimal(b), Cell::Decimal(v)) => b.append_value(*v),
            (Self::NarrowDecimal(b), Cell::Decimal(v)) => {
                return i64::try_from(*v).map(|v| b.append_value(v)).is_ok();
            }
            (Self::Date(b), Cell::Date(v)) => b.append_value(*v),
            (Self::Micros(b), Cell::Micros(v)) => b.append_value(*v),
            (Self::Text(b), Cell::Text(v)) => return b.try_append_value(v).is_ok(),
            (Self::Bytes(b), Cell::Bytes(v)) => return b.try_append_value(v).is_ok(),
            _ => return false,
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use tiberius::ColumnType;
    use tiberius::numeric::Numeric;
    use tiberius::time::{Date, DateTime2, Time};

    use super::*;

    fn one(kind: ColumnType, data: ColumnData<'static>) -> Row {
        Row::builder().column("c", kind, data).build()
    }

    #[test]
    fn values_are_read_as_their_kind() {
        let row = one(ColumnType::Intn, ColumnData::U8(Some(200)));
        assert_eq!(read(&row, 0, Kind::Short).unwrap(), Cell::Short(200));
        assert!(read(&row, 0, Kind::Text).is_err());
        let row = one(ColumnType::Intn, ColumnData::I32(None));
        assert_eq!(read(&row, 0, Kind::Int).unwrap(), Cell::Null);

        let money = Kind::of("money", 19, 4).unwrap();
        let row = one(
            ColumnType::Numericn,
            ColumnData::Numeric(Some(Numeric::new_with_scale(-12_345, 4))),
        );
        assert_eq!(read(&row, 0, money).unwrap(), Cell::Decimal(-12_345));
        let other = Kind::of("decimal", 10, 2).unwrap();
        assert!(read(&row, 0, other).is_err(), "a value with another scale");
    }

    #[test]
    fn dates_and_times_count_from_1970() {
        let day = Date::new(719_163);
        let row = one(ColumnType::Daten, ColumnData::Date(Some(day)));
        assert_eq!(read(&row, 0, Kind::Date).unwrap(), Cell::Date(1));
        for (increments, scale, micros) in [(1_500, 3, 1_500_000), (19, 7, 1), (2, 0, 2_000_000)] {
            let time = DateTime2::new(day, Time::new(increments, scale));
            let row = one(ColumnType::Datetime2, ColumnData::DateTime2(Some(time)));
            assert_eq!(
                read(&row, 0, Kind::DateTime(None)).unwrap(),
                Cell::Micros(DAY_MICROS + micros)
            );
        }
        assert_eq!(micros(0, 0, 7), Some(-EPOCH_DAYS * DAY_MICROS));
        assert_eq!(micros(0, 0, 8), None);
    }

    #[test]
    fn each_type_is_asked_for_in_a_form_that_loses_nothing() {
        let column = |name: &str, type_name| Column {
            name: name.into(),
            ordinal: 1,
            kind: Kind::of(type_name, 5, 2).unwrap(),
            key: false,
            large: false,
        };
        assert_eq!(
            select_list(
                "t",
                &[
                    column("a]b", "int"),
                    column("m", "smallmoney"),
                    column("w", "datetimeoffset"),
                    column("u", "uniqueidentifier"),
                ]
            ),
            ", t.[a]]b], CONVERT(decimal(10,4), t.[m]), \
             CONVERT(datetime2(7), SWITCHOFFSET(t.[w], '+00:00')), CONVERT(nchar(36), t.[u])"
        );
    }

    #[test]
    fn a_type_that_would_not_be_read_right_is_refused() {
        for name in [
            "time",
            "sql_variant",
            "hierarchyid",
            "geometry",
            "geography",
            "json",
            "vector",
        ] {
            assert_eq!(Kind::of(name, 0, 0), None, "{name}");
        }
    }

    #[test]
    fn every_kind_builds_its_own_arrow_type() {
        for name in [
            "tinyint",
            "int",
            "bigint",
            "bit",
            "real",
            "float",
            "decimal",
            "money",
            "date",
            "datetime",
            "datetime2",
            "datetimeoffset",
            "nvarchar",
            "xml",
            "uniqueidentifier",
            "varbinary",
        ] {
            let kind = Kind::of(name, 38, 6).unwrap();
            let mut builder = ColumnBuilder::new(kind).unwrap();
            assert!(builder.append(&Cell::Null));
            let array = builder.finish();
            assert_eq!(
                *array.data_type(),
                kind.data_type().unwrap().to_arrow(),
                "{name}"
            );
            assert_eq!(array.null_count(), 1);
        }
        let mut builder = ColumnBuilder::new(Kind::Int).unwrap();
        assert!(!builder.append(&Cell::Text("1".into())));
    }

    #[test]
    fn a_decimal_of_at_most_18_digits_has_the_narrow_arrow_type() {
        // smallmoney is decimal(10,4).
        for (name, precision, scale) in [("smallmoney", 10, 4), ("decimal", 9, 2)] {
            let kind = Kind::of(name, precision, scale).unwrap();
            let mut builder = ColumnBuilder::new(kind).unwrap();
            assert!(builder.append(&Cell::Decimal(1234)));
            let array = builder.finish();
            assert_eq!(*array.data_type(), kind.data_type().unwrap().to_arrow());
            assert_eq!(array.len(), 1);
        }
    }
}
