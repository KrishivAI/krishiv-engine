// SPDX-License-Identifier: Apache-2.0
//! The Spark schema of a Paimon table, and the library's batches in that schema.
//!
//! Types map as in Paimon's Spark connector (`SparkTypeUtils`): `TIME` reads as `int`
//! (milliseconds of the day), a blob as `binary`, a multiset as `map<element, int>`, a vector as
//! an array without nulls, and a timestamp of any precision in microseconds. A type the library
//! adds later is refused by name.

use std::sync::Arc;

use arrow_array::types::TimestampNanosecondType;
use arrow_array::{Array, ArrayRef, PrimitiveArray, RecordBatch, RecordBatchOptions, make_array};
use arrow_cast::CastOptions;
use arrow_data::ArrayData;
use arrow_schema::{DataType as ArrowType, Schema, SchemaRef, TimeUnit};
use krishiv_common::error::KrishivError;
use krishiv_types::{ArrayType, DataType, MapType, Metadata, StructField, StructType};
use paimon::spec::{DataField, DataType as PaimonType, VarCharType};
use serde_json::{Map, Value};

use crate::error::{internal, unsupported};

/// Where Spark keeps the declared type of a `char(n)` or `varchar(n)` column.
pub(crate) const CHAR_VARCHAR: &str = "__CHAR_VARCHAR_TYPE_STRING";

/// The schema the engine sees for the columns `fields` of the Paimon table `table`.
pub(crate) fn engine_schema(fields: &[DataField], table: &str) -> Result<SchemaRef, KrishivError> {
    let spark = fields
        .iter()
        .map(|field| struct_field(field, table))
        .collect::<Result<Vec<_>, _>>()?;
    // A struct's Arrow type is what carries the Spark metadata of its fields.
    let ArrowType::Struct(fields) = DataType::from(StructType::new(spark)).to_arrow() else {
        return Err(internal("a struct type has no Arrow struct"));
    };
    Ok(Arc::new(Schema::new(fields)))
}

fn struct_field(field: &DataField, table: &str) -> Result<StructField, KrishivError> {
    let paimon = field.data_type();
    let spark = spark_type(paimon).ok_or_else(|| {
        unsupported(
            table,
            &format!("reading the column {} of type {paimon}", field.name()),
        )
    })?;
    let mut metadata = Map::new();
    let mut put = |key: &str, value: &str| {
        metadata.insert(key.to_owned(), Value::String(value.to_owned()));
    };
    if let Some(declared) = declared_length(paimon) {
        put(CHAR_VARCHAR, &declared);
    }
    if let Some(comment) = field.description() {
        put("comment", comment);
    }
    if let Some(default) = field.default_value() {
        put("CURRENT_DEFAULT", default);
        put("default", default);
    }
    Ok(StructField::new(field.name(), spark, paimon.is_nullable())
        .with_metadata(Metadata::from_map(metadata)))
}

/// `char(n)` or `varchar(n)`, when `paimon` is one with a length of its own.
fn declared_length(paimon: &PaimonType) -> Option<String> {
    match paimon {
        PaimonType::Char(t) => Some(format!("char({})", t.length())),
        PaimonType::VarChar(t) if t.length() != VarCharType::MAX_LENGTH => {
            Some(format!("varchar({})", t.length()))
        }
        _ => None,
    }
}

/// The Spark type `paimon` reads as.
fn spark_type(paimon: &PaimonType) -> Option<DataType> {
    Some(match paimon {
        PaimonType::Boolean(_) => DataType::Boolean,
        PaimonType::TinyInt(_) => DataType::Byte,
        PaimonType::SmallInt(_) => DataType::Short,
        PaimonType::Int(_) | PaimonType::Time(_) => DataType::Integer,
        PaimonType::BigInt(_) => DataType::Long,
        PaimonType::Float(_) => DataType::Float,
        PaimonType::Double(_) => DataType::Double,
        PaimonType::Decimal(t) => {
            let (precision, scale) = (u8::try_from(t.precision()), i8::try_from(t.scale()));
            DataType::from_arrow(&ArrowType::Decimal128(precision.ok()?, scale.ok()?)).ok()?
        }
        PaimonType::Char(_) | PaimonType::VarChar(_) => DataType::String,
        PaimonType::Binary(_) | PaimonType::VarBinary(_) | PaimonType::Blob(_) => DataType::Binary,
        PaimonType::Date(_) => DataType::Date,
        PaimonType::Timestamp(_) => DataType::TimestampNtz,
        PaimonType::LocalZonedTimestamp(_) => DataType::Timestamp,
        PaimonType::Variant(_) => DataType::Variant,
        PaimonType::Array(t) => {
            let element = t.element_type();
            ArrayType::new(spark_type(element)?, element.is_nullable()).into()
        }
        PaimonType::Vector(t) => ArrayType::new(spark_type(t.element_type())?, false).into(),
        PaimonType::Multiset(t) => {
            MapType::new(spark_type(t.element_type())?, DataType::Integer, false).into()
        }
        PaimonType::Map(t) => {
            let value = t.value_type();
            MapType::new(
                spark_type(t.key_type())?,
                spark_type(value)?,
                value.is_nullable(),
            )
            .into()
        }
        PaimonType::Row(t) => {
            let fields = t
                .fields()
                .iter()
                .map(|f| {
                    let nullable = f.data_type().is_nullable();
                    Some(StructField::new(
                        f.name(),
                        spark_type(f.data_type())?,
                        nullable,
                    ))
                })
                .collect::<Option<Vec<_>>>()?;
            StructType::new(fields).into()
        }
        #[expect(unreachable_patterns, reason = "a type a later library version adds")]
        _ => return None,
    })
}

/// `batch`, whose columns are those of `schema` in the library's types, in `schema`.
pub(crate) fn to_engine(
    batch: &RecordBatch,
    schema: &SchemaRef,
) -> Result<RecordBatch, KrishivError> {
    if batch.num_columns() != schema.fields().len() {
        return Err(internal(
            "a Paimon batch does not have the columns asked for",
        ));
    }
    // An out-of-range value is an error, never a silent null.
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(column, field)| {
            if column.data_type() == field.data_type() {
                return Ok(Arc::clone(column));
            }
            let floored = if has_nanoseconds(column.data_type()) {
                floor_to_microseconds(column)
            } else {
                Ok(Arc::clone(column))
            };
            floored
                .and_then(|c| plain_time(&c))
                .and_then(|c| arrow_cast::cast_with_options(&c, field.data_type(), &options))
                .map_err(|e| internal(&format!("reading the Paimon column {}: {e}", field.name())))
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(|e| internal(&format!("a Paimon batch does not fit its schema: {e}")))
}

/// Whether `arrow` is or holds a timestamp in nanoseconds.
fn has_nanoseconds(arrow: &ArrowType) -> bool {
    match arrow {
        ArrowType::Timestamp(TimeUnit::Nanosecond, _) => true,
        ArrowType::Dictionary(_, values) => has_nanoseconds(values),
        ArrowType::List(f)
        | ArrowType::LargeList(f)
        | ArrowType::FixedSizeList(f, _)
        | ArrowType::Map(f, _) => has_nanoseconds(f.data_type()),
        ArrowType::Struct(fields) => fields.iter().any(|f| has_nanoseconds(f.data_type())),
        _ => false,
    }
}

/// `column` with its nanosecond timestamps rounded down to a whole microsecond, at any depth.
/// Spark rounds a time before 1970 down; the cast alone would cut it towards zero. Only the first
/// microsecond a 64-bit nanosecond count can hold cannot be rounded and is cut.
fn floor_to_microseconds(column: &ArrayRef) -> Result<ArrayRef, arrow_schema::ArrowError> {
    fn floored(data: ArrayData) -> Result<ArrayData, arrow_schema::ArrowError> {
        if let ArrowType::Timestamp(TimeUnit::Nanosecond, zone) = data.data_type() {
            let zone = zone.clone();
            return Ok(PrimitiveArray::<TimestampNanosecondType>::from(data)
                .unary::<_, TimestampNanosecondType>(|v| {
                    v.checked_sub(v.rem_euclid(1000)).unwrap_or(v)
                })
                .with_timezone_opt(zone)
                .into_data());
        }
        if !has_nanoseconds(data.data_type()) {
            return Ok(data);
        }
        let children = data
            .child_data()
            .iter()
            .map(|child| floored(child.clone()))
            .collect::<Result<_, _>>()?;
        data.into_builder().child_data(children).build()
    }
    floored(column.to_data()).map(make_array)
}

/// A `TIME` column as its milliseconds; any other column unchanged.
fn plain_time(column: &ArrayRef) -> Result<ArrayRef, arrow_schema::ArrowError> {
    match column.data_type() {
        ArrowType::Time32(_) => arrow_cast::cast(column, &ArrowType::Int32),
        _ => Ok(Arc::clone(column)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int32Array, Time32MillisecondArray, TimestampNanosecondArray};
    use paimon::spec::{
        ArrayType as PArray, CharType, IntType, LocalZonedTimestampType, TimeType, TimestampType,
    };

    fn field(name: &str, t: PaimonType) -> DataField {
        DataField::new(0, name.to_owned(), t)
    }

    #[test]
    fn types_map_as_in_paimons_spark_connector() {
        let schema = engine_schema(
            &[
                field("t", PaimonType::Time(TimeType::new(3).unwrap())),
                field("n", PaimonType::Timestamp(TimestampType::new(9).unwrap())),
                field(
                    "z",
                    PaimonType::LocalZonedTimestamp(LocalZonedTimestampType::new(3).unwrap()),
                ),
                field("c", PaimonType::Char(CharType::new(4).unwrap())),
                field(
                    "a",
                    PaimonType::Array(PArray::new(PaimonType::Int(IntType::new()))),
                ),
            ],
            "t",
        )
        .unwrap();
        let spark = |i: usize| DataType::from_arrow(schema.field(i).data_type()).unwrap();
        assert_eq!(spark(0), DataType::Integer);
        assert_eq!(spark(1), DataType::TimestampNtz);
        assert_eq!(spark(2), DataType::Timestamp);
        assert_eq!(spark(3), DataType::String);
        assert_eq!(spark(4), ArrayType::new(DataType::Integer, true).into());
    }

    #[test]
    fn a_declared_length_is_kept_as_spark_keeps_it() {
        let char4 = PaimonType::Char(CharType::new(4).unwrap());
        assert_eq!(declared_length(&char4).as_deref(), Some("char(4)"));
        let string = PaimonType::VarChar(VarCharType::string_type());
        assert_eq!(declared_length(&string), None);
    }

    #[test]
    fn times_and_nanoseconds_are_read_as_spark_reads_them() {
        let schema = engine_schema(
            &[
                field("t", PaimonType::Time(TimeType::new(3).unwrap())),
                field("n", PaimonType::Timestamp(TimestampType::new(9).unwrap())),
            ],
            "t",
        )
        .unwrap();
        let time: ArrayRef = Arc::new(Time32MillisecondArray::from(vec![Some(1500), None]));
        let nanos: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![-1, 1999]));
        let batch = RecordBatch::try_from_iter([("t", time), ("n", nanos)]).unwrap();
        let read = to_engine(&batch, &schema).unwrap();
        let expected: ArrayRef = Arc::new(Int32Array::from(vec![Some(1500), None]));
        assert_eq!(read.column(0), &expected);
        let micros = arrow_cast::cast(read.column(1), &ArrowType::Int64).unwrap();
        let expected: ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![-1, 1]));
        assert_eq!(&micros, &expected);
    }
}
