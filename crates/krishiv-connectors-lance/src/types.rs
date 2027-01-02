// SPDX-License-Identifier: Apache-2.0
//! The Spark schema of a Lance table, and its batches in that schema.
//!
//! The input has already crossed the Arrow bridge. Types map as in lance-spark: `float16` widens
//! to `float`, a dictionary reads as its values, a timestamp of any unit reads in microseconds,
//! and a fixed-size list of floats (a vector) is `array<float|double>` with its length in the
//! column's metadata. JSON reads as `string` and WKB as `geometry` or `geography`
//! (`crate::extension`). `bfloat16` and unsigned columns are refused by name: they have no mapping
//! yet.

use std::sync::Arc;

use arrow_array::types::TimestampNanosecondType;
use arrow_array::{Array, ArrayRef, PrimitiveArray, RecordBatch, RecordBatchOptions, make_array};
use arrow_cast::CastOptions;
use arrow_data::ArrayData;
use arrow_schema::{DataType as ArrowType, Field, FieldRef, Schema, SchemaRef, TimeUnit};
use krishiv_common::error::{KrishivError, UnsupportedFeatureTableOperation};
use krishiv_types::arrow::is_vector_carrier;
use krishiv_types::{DataType, Metadata, StructField, StructType};
use serde_json::{Map, Value};

use crate::error::internal;
use crate::extension::{self, EXTENSION_METADATA, EXTENSION_NAME, Kind};

/// The schema the engine sees for `lance`, the Arrow schema of the Lance table `table`.
pub(crate) fn engine_schema(lance: &Schema, table: &str) -> Result<SchemaRef, KrishivError> {
    let fields = lance
        .fields()
        .iter()
        .map(|field| engine_field(field, table))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

/// `batch`, whose columns are those of the table's `stored` schema, in `schema`, which
/// [`engine_schema`] made of it.
pub(crate) fn to_engine(
    batch: &RecordBatch,
    stored: &Schema,
    schema: &SchemaRef,
) -> Result<RecordBatch, KrishivError> {
    let count = batch.num_columns();
    if count != schema.fields().len() || count != stored.fields().len() {
        return Err(internal(
            "a Lance batch does not have the columns asked for",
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
        .zip(stored.fields().iter().zip(schema.fields()))
        .map(|(column, (stored, field))| {
            let column = &extension::decode(column, stored)?;
            if column.data_type() == field.data_type() {
                return Ok(Arc::clone(column));
            }
            let floored = if has_nanoseconds(column.data_type()) {
                floor_to_microseconds(column)
            } else {
                Ok(Arc::clone(column))
            };
            floored
                .and_then(|c| arrow_cast::cast_with_options(&c, field.data_type(), &options))
                .map_err(|e| internal(&format!("reading the Lance column {}: {e}", field.name())))
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(|e| internal(&format!("a Lance batch does not fit its schema: {e}")))
}

/// Whether `arrow` is or holds a timestamp in nanoseconds.
pub(crate) fn has_nanoseconds(arrow: &ArrowType) -> bool {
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

fn engine_field(field: &FieldRef, table: &str) -> Result<Field, KrishivError> {
    let refused = |what: &str| -> KrishivError {
        UnsupportedFeatureTableOperation {
            table_name: table.to_owned(),
            operation: format!("reading the column {} of type {what}", field.name()),
        }
        .into()
    };
    if let Some(what) = refused_type(field) {
        return Err(refused(&what));
    }
    let storage = widened(field);
    let spark = DataType::from_arrow_field(&storage)
        .map_err(|_| refused(&field.data_type().to_string()))?;
    let field_of = StructField::new(field.name(), spark, field.is_nullable())
        .with_metadata(Metadata::from_map(spark_metadata(field)));
    // A struct's Arrow type is what carries the Spark metadata of its fields.
    let ArrowType::Struct(fields) = DataType::from(StructType::new([field_of])).to_arrow() else {
        return Err(internal("a struct type has no Arrow struct"));
    };
    let Some(engine) = fields.first() else {
        return Err(internal("a struct type lost its field"));
    };
    let engine = engine.as_ref().clone();
    Ok(if is_vector_carrier(storage.data_type()) {
        engine.with_data_type(storage.data_type().clone())
    } else {
        engine
    })
}

/// The type of `field`, or of a field inside it, that has no mapping yet.
fn refused_type(field: &Field) -> Option<String> {
    match Kind::of(field) {
        Err(what) => return Some(what),
        Ok(Some(_)) => return None,
        Ok(None) => {}
    }
    match field.data_type() {
        // lance-spark has no year-month interval either.
        interval @ ArrowType::Interval(_) => Some(interval.to_string()),
        ArrowType::List(f)
        | ArrowType::LargeList(f)
        | ArrowType::FixedSizeList(f, _)
        | ArrowType::Map(f, _) => refused_type(f),
        ArrowType::Struct(fields) => fields.iter().find_map(|f| refused_type(f)),
        _ => None,
    }
}

/// `field` with the type its values are read as, without its metadata.
fn widened(field: &Field) -> Field {
    match Kind::of(field) {
        Ok(Some(kind)) => kind
            .spark()
            .to_arrow_field(field.name(), field.is_nullable()),
        _ => Field::new(field.name(), widen(field.data_type()), field.is_nullable()),
    }
}

/// `arrow` with the types Spark lacks replaced by the ones their values are read as.
fn widen(arrow: &ArrowType) -> ArrowType {
    let inner = |f: &FieldRef| -> FieldRef { Arc::new(widened(f)) };
    match arrow {
        ArrowType::Float16 => ArrowType::Float32,
        ArrowType::Dictionary(_, values) => widen(values),
        ArrowType::Timestamp(_, zone) => ArrowType::Timestamp(TimeUnit::Microsecond, zone.clone()),
        ArrowType::Time32(_) | ArrowType::Time64(_) => ArrowType::Time64(TimeUnit::Nanosecond),
        ArrowType::List(f) => ArrowType::List(inner(f)),
        ArrowType::LargeList(f) => ArrowType::LargeList(inner(f)),
        ArrowType::FixedSizeList(f, n) => ArrowType::FixedSizeList(inner(f), *n),
        ArrowType::Map(f, sorted) => ArrowType::Map(inner(f), *sorted),
        ArrowType::Struct(fields) => ArrowType::Struct(fields.iter().map(inner).collect()),
        other => other.clone(),
    }
}

/// The Spark metadata lance-spark shows for a column: the column's own, and what the Spark type
/// does not say about the stored one.
fn spark_metadata(field: &Field) -> Map<String, Value> {
    let mut metadata: Map<String, Value> = field
        .metadata()
        .iter()
        .filter(|(key, _)| !matches!(key.as_str(), EXTENSION_NAME | EXTENSION_METADATA))
        .map(|(key, value)| (key.clone(), Value::String(value.clone())))
        .collect();
    let mut text = |key: &str, value: &str| {
        metadata.insert(key.to_owned(), Value::String(value.to_owned()));
    };
    match field.data_type() {
        ArrowType::Timestamp(unit, zone) => {
            text(
                "_lance.timestamp_unit",
                match unit {
                    TimeUnit::Second => "SECOND",
                    TimeUnit::Millisecond => "MILLISECOND",
                    TimeUnit::Microsecond => "MICROSECOND",
                    TimeUnit::Nanosecond => "NANOSECOND",
                },
            );
            if let Some(zone) = zone {
                text("_lance.timestamp_timezone", zone);
            }
        }
        list @ ArrowType::FixedSizeList(item, length) if is_vector_carrier(&widen(list)) => {
            if *item.data_type() == ArrowType::Float16 {
                text("arrow.float16", "true");
            }
            metadata.insert(
                "arrow.fixed-size-list.size".to_owned(),
                Value::from(*length),
            );
        }
        _ => {}
    }
    metadata
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow_array::builder::{Float32Builder, ListBuilder};
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Float32Type, TimestampMicrosecondType};
    use arrow_array::{
        DictionaryArray, FixedSizeListArray, StringArray, StructArray, TimestampNanosecondArray,
        TimestampSecondArray,
    };
    use krishiv_common::error::ErrorClass;
    use krishiv_types::arrow::SPARK_METADATA_KEY;

    use super::*;

    fn one(field: Field) -> Result<Field, KrishivError> {
        engine_schema(&Schema::new(vec![field]), "t").map(|s| s.field(0).clone())
    }

    fn metadata(field: &Field) -> Value {
        field
            .metadata()
            .get(SPARK_METADATA_KEY)
            .map_or(Value::Null, |json| serde_json::from_str(json).unwrap())
    }

    fn vector(item: ArrowType) -> ArrowType {
        ArrowType::FixedSizeList(Arc::new(Field::new("item", item, true)), 2)
    }

    #[test]
    fn ordinary_columns_read_back_as_their_spark_type_without_metadata() {
        for spark in [
            DataType::Boolean,
            DataType::Long,
            DataType::Double,
            DataType::String,
            DataType::Binary,
            DataType::Date,
        ] {
            let field = one(Field::new("c", spark.to_arrow(), false)).unwrap();
            assert_eq!(field, Field::new("c", spark.to_arrow(), false));
        }
    }

    #[test]
    fn a_vector_keeps_its_length_and_float16_widens() {
        for (stored, read, expected) in [
            (
                ArrowType::Float32,
                ArrowType::Float32,
                serde_json::json!({"arrow.fixed-size-list.size": 2}),
            ),
            (
                ArrowType::Float16,
                ArrowType::Float32,
                serde_json::json!({"arrow.fixed-size-list.size": 2, "arrow.float16": "true"}),
            ),
        ] {
            let field = one(Field::new("v", vector(stored), true)).unwrap();
            assert_eq!(*field.data_type(), vector(read));
            assert_eq!(metadata(&field), expected);
        }
    }

    #[test]
    fn a_timestamp_names_its_stored_unit_and_zone() {
        let zoned = ArrowType::Timestamp(TimeUnit::Millisecond, Some("Europe/Berlin".into()));
        let field = one(Field::new("t", zoned, true)).unwrap();
        assert_eq!(*field.data_type(), DataType::Timestamp.to_arrow());
        assert_eq!(
            metadata(&field),
            serde_json::json!({
                "_lance.timestamp_unit": "MILLISECOND",
                "_lance.timestamp_timezone": "Europe/Berlin",
            })
        );
        let local = ArrowType::Timestamp(TimeUnit::Microsecond, None);
        let field = one(Field::new("t", local.clone(), true)).unwrap();
        assert_eq!(*field.data_type(), local);
        assert_eq!(
            metadata(&field),
            serde_json::json!({"_lance.timestamp_unit": "MICROSECOND"})
        );
    }

    #[test]
    fn a_column_without_a_mapping_is_refused_by_name_at_any_depth() {
        let half = Field::new("j", ArrowType::FixedSizeBinary(2), true).with_metadata(
            HashMap::from([(EXTENSION_NAME.to_owned(), "lance.bfloat16".to_owned())]),
        );
        for field in [
            half.clone(),
            Field::new("j", ArrowType::Struct(vec![half].into()), true),
            Field::new("j", ArrowType::UInt64, true),
        ] {
            let error = one(field).unwrap_err();
            assert_eq!(
                error.error_class(),
                ErrorClass::UnsupportedFeatureTableOperation
            );
            assert!(error.to_string().contains("column j"), "{error}");
        }
    }

    #[test]
    fn batches_are_cast_to_the_engine_types() {
        let words: DictionaryArray<arrow_array::types::Int32Type> =
            ["a", "b"].into_iter().collect();
        let times = TimestampSecondArray::from(vec![Some(-1), None]);
        let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
            [Some([Some(1.0), None]), None],
            2,
        );
        let mut lists = ListBuilder::new(Float32Builder::new());
        lists.append_value([Some(1.5)]);
        lists.append_null();
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("words", Arc::new(words)),
            ("times", Arc::new(times)),
            ("vectors", Arc::new(vectors)),
            ("lists", Arc::new(lists.finish())),
        ];
        let batch = RecordBatch::try_from_iter_with_nullable(
            columns
                .into_iter()
                .map(|(name, column)| (name, column, true)),
        )
        .unwrap();
        let schema = engine_schema(&batch.schema(), "t").unwrap();
        let read = to_engine(&batch, &batch.schema(), &schema).unwrap();
        assert_eq!(read.schema(), schema);
        let words = arrow_cast::cast(read.column(0), &ArrowType::Utf8).unwrap();
        assert_eq!(words.as_string::<i32>(), &StringArray::from(vec!["a", "b"]));
        let times = read.column(1).as_primitive::<TimestampMicrosecondType>();
        assert_eq!(times.value(0), -1_000_000);
        assert!(times.is_null(1));
        assert_eq!(read.column(2), batch.column(2));
        assert!(read.column(3).is_null(1));
    }

    #[test]
    fn nanoseconds_round_down_at_any_depth() {
        let times: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![
            Some(-1),
            Some(-1000),
            Some(1999),
            None,
        ]));
        let nested: ArrayRef =
            Arc::new(StructArray::try_from(vec![("t", Arc::clone(&times))]).unwrap());
        let batch =
            RecordBatch::try_from_iter_with_nullable([("t", times, true), ("s", nested, true)])
                .unwrap();
        let schema = engine_schema(&batch.schema(), "t").unwrap();
        let read = to_engine(&batch, &batch.schema(), &schema).unwrap();
        for column in [read.column(0), read.column(1).as_struct().column(0)] {
            let micros: Vec<_> = column
                .as_primitive::<TimestampMicrosecondType>()
                .iter()
                .collect();
            assert_eq!(micros, [Some(-1), Some(-1), Some(1), None]);
        }
    }

    #[test]
    fn a_value_out_of_range_is_an_error() {
        let times: ArrayRef = Arc::new(TimestampSecondArray::from(vec![i64::MAX]));
        let batch = RecordBatch::try_from_iter([("t", times)]).unwrap();
        let schema = engine_schema(&batch.schema(), "t").unwrap();
        assert!(to_engine(&batch, &batch.schema(), &schema).is_err());
    }

    #[test]
    fn a_batch_without_columns_keeps_its_row_count() {
        let schema = Arc::new(Schema::empty());
        let options = RecordBatchOptions::new().with_row_count(Some(3));
        let batch =
            RecordBatch::try_new_with_options(Arc::clone(&schema), vec![], &options).unwrap();
        assert_eq!(
            to_engine(&batch, &batch.schema(), &schema)
                .unwrap()
                .num_rows(),
            3
        );
    }
}
