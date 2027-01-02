// SPDX-License-Identifier: Apache-2.0
//! Engine columns as Lance stores them: the reverse of [`crate::types`].
//!
//! A new table takes the types of the rows written to it. Rows for an existing table are cast to
//! the types it already has. Both schemas are Arrow 60; the bridge is crossed after the cast.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_cast::CastOptions;
use arrow_schema::{DataType as ArrowType, Field, FieldRef, Schema, SchemaRef};
use krishiv_common::error::{
    CastOverflowInTableInsert, KrishivError, KrishivInvalidArrowData, NotNullAssertViolation,
    UnsupportedFeatureTableOperation,
};
use krishiv_types::DataType as SparkType;
use krishiv_types::arrow::{
    CALENDAR_CHILD_METADATA_KEY, SPARK_METADATA_KEY, VARIANT_CHILD_METADATA_KEY, is_spatial_struct,
};
use serde_json::{Map, Value};

use crate::error::internal;
use crate::extension;

/// Prefixes of the metadata keys that a read derives from the stored type
/// (`crate::types`), so that storing them could contradict it, or that would make the column an
/// Arrow extension type its values are not.
const DERIVED_PREFIXES: [&str; 2] = ["_lance.timestamp_", "ARROW:extension:"];
const BLOB: &str = "lance-encoding:blob";
const VECTOR_SIZE: &str = "arrow.fixed-size-list.size";
const FLOAT16: &str = "arrow.float16";

/// What a new table stores of a column's Spark metadata: everything the stored type does not say,
/// a value that is not text as its JSON (lance-spark 0.9.0 reads `{"k":1}` back as `{"k":"1"}`).
/// The `lance-encoding:*` keys among it tell Lance how to encode the column.
fn kept_metadata(spark: &Map<String, Value>) -> HashMap<String, String> {
    spark
        .iter()
        .filter(|(key, _)| {
            !matches!(key.as_str(), VECTOR_SIZE | FLOAT16)
                && !DERIVED_PREFIXES.iter().any(|p| key.starts_with(p))
        })
        .map(|(key, value)| {
            let text = match value {
                Value::String(text) => text.clone(),
                other => other.to_string(),
            };
            (key.clone(), text)
        })
        .collect()
}

/// The schema of a new table for rows of `engine`.
pub(crate) fn new_schema(engine: &Schema, table: &str) -> Result<SchemaRef, KrishivError> {
    let refused = |field: &Field, what: &str| -> KrishivError {
        UnsupportedFeatureTableOperation {
            table_name: table.to_owned(),
            operation: format!("writing the column {:?} {what}", field.name()),
        }
        .into()
    };
    let mut fields = Vec::with_capacity(engine.fields().len());
    for field in engine.fields() {
        // Lance's paths quote names with backticks and have no escape for one.
        if field.name().is_empty() || field.name().contains('`') {
            return Err(refused(field, "whose name is empty or has a backtick"));
        }
        if let Some(what) = refused_type(field) {
            return Err(refused(field, &format!("of type {what}")));
        }
        let spark: Map<String, Value> = match field.metadata().get(SPARK_METADATA_KEY) {
            None => Map::new(),
            Some(json) => serde_json::from_str(json)
                .map_err(|e| internal(&format!("a column's metadata is not JSON: {e}")))?,
        };
        let metadata = kept_metadata(&spark);
        let storage = match spark.get(VECTOR_SIZE) {
            Some(size) => vector(field, size, spark.get(FLOAT16))
                .ok_or_else(|| refused(field, &format!("as a vector: {VECTOR_SIZE} is {size}")))?,
            None if metadata.get(BLOB).is_some_and(|v| v == "true")
                && matches!(
                    field.data_type(),
                    ArrowType::Binary | ArrowType::BinaryView | ArrowType::LargeBinary
                ) =>
            {
                ArrowType::LargeBinary
            }
            None => plain(field.data_type()),
        };
        fields.push(Field::new(field.name(), storage, field.is_nullable()).with_metadata(metadata));
    }
    Ok(Arc::new(Schema::new(fields)))
}

/// The columns of an existing table's `stored` schema that rows of `engine` fill, in the rows'
/// order. The caller has matched the names already; a column of the table without a value is left
/// out, and Lance reads it as null.
pub(crate) fn existing_schema(engine: &Schema, stored: &Schema) -> Result<SchemaRef, KrishivError> {
    let fields = engine
        .fields()
        .iter()
        .map(|field| {
            let mut same = stored.fields().iter().filter(|s| s.name() == field.name());
            same.next()
                .cloned()
                .ok_or_else(|| internal(&format!("the table has no column {:?}", field.name())))
        })
        .collect::<Result<Vec<FieldRef>, _>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

/// `batch` with its columns cast to those of `stored`, by position.
///
/// A null where the table allows none is an error here, because Lance does not check it.
///
/// # Errors
/// `NOT_NULL_ASSERT_VIOLATION` for such a null, `CAST_OVERFLOW_IN_TABLE_INSERT` for a value the
/// table's type cannot hold, `KRISHIV_INVALID_ARROW_DATA` for a vector of another length, text that
/// is not JSON in a JSON column, or a geometry of another SRID.
pub(crate) fn to_stored(
    batch: &RecordBatch,
    stored: &SchemaRef,
) -> Result<RecordBatch, KrishivError> {
    if batch.num_columns() != stored.fields().len() {
        return Err(internal(
            "the rows do not have the columns of the Lance write",
        ));
    }
    // A value that does not fit is an error, never a silent null.
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    let columns = batch
        .columns()
        .iter()
        .zip(stored.fields())
        .map(|(column, field)| {
            // Before the cast, which reports a null below the top level as broken data.
            let mut path = vec![field.name().clone()];
            if null_in_required(column, field, None, &mut path) {
                return Err(NotNullAssertViolation {
                    walked_type_path: format!("\n{}\n", path.join("\n")),
                }
                .into());
            }
            let encoded = extension::encode(column, field)?;
            if encoded.data_type() == field.data_type() {
                return Ok(encoded);
            }
            arrow_cast::cast_with_options(&encoded, field.data_type(), &options)
                .map_err(|_| does_not_fit(column, field))
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new_with_options(
        Arc::clone(stored),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(|e| internal(&format!("the rows do not fit the Lance table: {e}")))
}

/// The error of a value in `column` that `field` of the table cannot hold.
fn does_not_fit(column: &ArrayRef, field: &Field) -> KrishivError {
    if let ArrowType::FixedSizeList(_, size) = field.data_type()
        && has_other_length(column, *size)
    {
        return KrishivInvalidArrowData {
            reason: format!(
                "the vector column `{}` holds {size} values per row, and a row has another number",
                field.name()
            ),
        }
        .into();
    }
    let sql = |arrow: &ArrowType| {
        let name = SparkType::from_arrow(arrow).map_or_else(|_| arrow.to_string(), |t| t.sql());
        format!("\"{name}\"")
    };
    CastOverflowInTableInsert {
        source_type: sql(column.data_type()),
        target_type: sql(field.data_type()),
        column_name: format!("`{}`", field.name()),
    }
    .into()
}

/// Whether a list of `column` that is not null has another number of items than `size`.
fn has_other_length(column: &ArrayRef, size: i32) -> bool {
    let size = usize::try_from(size).unwrap_or(0);
    let other = |length: usize, row: usize| column.is_valid(row) && length != size;
    if let Some(list) = column.as_list_opt::<i32>() {
        (0..list.len()).any(|row| {
            let (start, end) = ends(list.value_offsets(), row);
            other(end - start, row)
        })
    } else if let Some(list) = column.as_list_opt::<i64>() {
        (0..list.len()).any(|row| {
            let (start, end) = ends(list.value_offsets(), row);
            other(end - start, row)
        })
    } else {
        column
            .as_fixed_size_list_opt()
            .is_some_and(|list| usize::try_from(list.value_length()).unwrap_or(0) != size)
    }
}

/// Whether `field` or anything inside it allows no null.
fn has_required(field: &Field) -> bool {
    !field.is_nullable() || has_required_inside(field)
}

fn has_required_inside(field: &Field) -> bool {
    match field.data_type() {
        ArrowType::Struct(fields) => fields.iter().any(|f| has_required(f)),
        ArrowType::List(f) | ArrowType::LargeList(f) | ArrowType::FixedSizeList(f, _) => {
            has_required(f)
        }
        // The entries themselves are never null; their keys and values can be.
        ArrowType::Map(f, _) => has_required_inside(f),
        _ => false,
    }
}

/// Whether `array` holds a null that the table's `field` does not allow, among the rows that
/// `reach` marks (`None`: all). `path` ends at the place when it does.
///
/// `array` may use another list type than `field`: it is not cast yet.
fn null_in_required(
    array: &ArrayRef,
    field: &Field,
    reach: Option<&[bool]>,
    path: &mut Vec<String>,
) -> bool {
    let reached = |row: usize| reach.is_none_or(|r| r.get(row).copied().unwrap_or(false));
    let nulls = array.logical_nulls();
    let null = |row: usize| nulls.as_ref().is_some_and(|n| n.is_null(row));
    if !field.is_nullable() && (0..array.len()).any(|row| null(row) && reached(row)) {
        return true;
    }
    if !has_required_inside(field) {
        return false;
    }
    // What lies below a null is not a value.
    let live = |row: usize| reached(row) && !null(row);
    let mut inside = |array: &ArrayRef, field: &Field, name: &str, reach: &[bool]| {
        path.push(name.to_owned());
        let found = null_in_required(array, field, Some(reach), path);
        if !found {
            path.pop();
        }
        found
    };
    match field.data_type() {
        ArrowType::Struct(fields) => array.as_struct_opt().is_some_and(|s| {
            let reach: Vec<bool> = (0..s.len()).map(live).collect();
            let mut columns = s.columns().iter().zip(fields);
            columns.any(|(column, f)| inside(column, f, f.name(), &reach))
        }),
        ArrowType::List(f) | ArrowType::LargeList(f) | ArrowType::FixedSizeList(f, _) => {
            if let Some(list) = array.as_list_opt::<i32>() {
                let reach = items(list.len(), list.values().len(), live, |row| {
                    ends(list.value_offsets(), row)
                });
                inside(list.values(), f, "element", &reach)
            } else if let Some(list) = array.as_list_opt::<i64>() {
                let reach = items(list.len(), list.values().len(), live, |row| {
                    ends(list.value_offsets(), row)
                });
                inside(list.values(), f, "element", &reach)
            } else if let Some(list) = array.as_fixed_size_list_opt() {
                let size = usize::try_from(list.value_length()).unwrap_or(0);
                let reach = items(list.len(), list.values().len(), live, |row| {
                    (row * size, (row + 1) * size)
                });
                inside(list.values(), f, "element", &reach)
            } else {
                false
            }
        }
        ArrowType::Map(entries, _) => {
            let (Some(map), ArrowType::Struct(fields)) = (array.as_map_opt(), entries.data_type())
            else {
                return false;
            };
            let reach = items(map.len(), map.entries().len(), live, |row| {
                ends(map.value_offsets(), row)
            });
            let columns = map.entries().columns().iter().zip(fields);
            columns
                .zip(["key", "value"])
                .any(|((column, f), name)| inside(column, f, name, &reach))
        }
        _ => false,
    }
}

/// Where the items of `row` start and end.
pub(crate) fn ends<O: Copy + TryInto<usize>>(offsets: &[O], row: usize) -> (usize, usize) {
    let at = |i: usize| {
        offsets
            .get(i)
            .and_then(|o| (*o).try_into().ok())
            .unwrap_or(0)
    };
    (at(row), at(row + 1))
}

/// Marks, of `count` items, those that belong to a live one of `rows` rows.
pub(crate) fn items(
    rows: usize,
    count: usize,
    live: impl Fn(usize) -> bool,
    range: impl Fn(usize) -> (usize, usize),
) -> Vec<bool> {
    let mut reach = vec![false; count];
    for row in (0..rows).filter(|row| live(*row)) {
        let (start, end) = range(row);
        if let Some(marks) = reach.get_mut(start..end) {
            marks.fill(true);
        }
    }
    reach
}

/// The fixed-size list a vector column is stored as, if its size and type allow one.
fn vector(field: &Field, size: &Value, float16: Option<&Value>) -> Option<ArrowType> {
    let size = i32::try_from(size.as_i64()?).ok().filter(|n| *n > 0)?;
    let (ArrowType::List(item) | ArrowType::LargeList(item) | ArrowType::FixedSizeList(item, _)) =
        field.data_type()
    else {
        return None;
    };
    let half = float16.is_some_and(|v| v == "true" || v == &Value::Bool(true));
    let values = match item.data_type() {
        ArrowType::Float32 if half => ArrowType::Float16,
        float @ (ArrowType::Float32 | ArrowType::Float64) => float.clone(),
        _ => return None,
    };
    let item = Field::new(item.name(), values, item.is_nullable());
    Some(ArrowType::FixedSizeList(Arc::new(item), size))
}

/// The type of `field`, or of a field inside it, that lance-spark refuses too.
fn refused_type(field: &Field) -> Option<String> {
    for (key, what) in [
        (VARIANT_CHILD_METADATA_KEY, "variant"),
        (CALENDAR_CHILD_METADATA_KEY, "interval"),
    ] {
        if field.metadata().contains_key(key) {
            return Some(what.to_owned());
        }
    }
    if is_spatial_struct(field.data_type()) {
        return Some("geometry or geography".to_owned());
    }
    match field.data_type() {
        interval @ ArrowType::Interval(_) => Some(interval.to_string()),
        ArrowType::List(f)
        | ArrowType::LargeList(f)
        | ArrowType::FixedSizeList(f, _)
        | ArrowType::Map(f, _) => refused_type(f),
        ArrowType::Struct(fields) => fields.iter().find_map(|f| refused_type(f)),
        _ => None,
    }
}

/// `arrow` without view types and without the engine's metadata on inner fields.
fn plain(arrow: &ArrowType) -> ArrowType {
    let inner = |f: &FieldRef| -> FieldRef {
        Arc::new(Field::new(f.name(), plain(f.data_type()), f.is_nullable()))
    };
    match arrow {
        ArrowType::Utf8View => ArrowType::Utf8,
        ArrowType::BinaryView => ArrowType::Binary,
        ArrowType::List(f) => ArrowType::List(inner(f)),
        ArrowType::LargeList(f) => ArrowType::LargeList(inner(f)),
        ArrowType::FixedSizeList(f, n) => ArrowType::FixedSizeList(inner(f), *n),
        ArrowType::Map(f, sorted) => ArrowType::Map(inner(f), *sorted),
        ArrowType::Struct(fields) => ArrowType::Struct(fields.iter().map(inner).collect()),
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::types::{Float32Type, Int32Type};
    use arrow_array::{Int32Array, ListArray, StructArray, TimestampMicrosecondArray};
    use arrow_schema::TimeUnit;
    use krishiv_common::error::ErrorClass;

    use super::*;

    #[test]
    fn a_new_table_keeps_the_metadata_its_types_do_not_say() {
        let json = r#"{"comment":"hello","k":1,"arrow.fixed-size-list.size":2,
            "_lance.timestamp_unit":"SECOND","ARROW:extension:name":"x"}"#;
        let item = Arc::new(Field::new("item", ArrowType::Float32, true));
        let field = Field::new("v", ArrowType::List(item), true).with_metadata(HashMap::from([(
            SPARK_METADATA_KEY.to_owned(),
            json.to_owned(),
        )]));
        let stored = new_schema(&Schema::new(vec![field]), "t").unwrap();
        assert!(matches!(
            stored.field(0).data_type(),
            ArrowType::FixedSizeList(_, 2)
        ));
        let expected = [("comment", "hello"), ("k", "1")];
        let expected = expected.map(|(k, v)| (k.to_owned(), v.to_owned()));
        assert_eq!(*stored.field(0).metadata(), HashMap::from(expected));
    }

    fn one(name: &str, array: ArrayRef) -> RecordBatch {
        RecordBatch::try_from_iter([(name, array)]).unwrap()
    }

    fn table(field: Field) -> SchemaRef {
        Arc::new(Schema::new(vec![field]))
    }

    #[test]
    fn a_null_in_a_required_place_is_an_error_at_every_depth() {
        let ints = one("a", Arc::new(Int32Array::from(vec![Some(1), None])));
        let required = table(Field::new("a", ArrowType::Int32, false));
        let error = to_stored(&ints, &required).unwrap_err();
        assert_eq!(error.error_class(), ErrorClass::NotNullAssertViolation);

        let lists = |rows: Vec<Option<Vec<Option<i32>>>>| {
            let array = ListArray::from_iter_primitive::<Int32Type, _, _>(rows);
            one("a", Arc::new(array))
        };
        let item = Arc::new(Field::new("item", ArrowType::Int32, false));
        let required = table(Field::new("a", ArrowType::List(item), true));
        let error = to_stored(&lists(vec![Some(vec![Some(1), None])]), &required).unwrap_err();
        assert_eq!(error.error_class(), ErrorClass::NotNullAssertViolation);
        assert!(error.to_string().contains("a\nelement"), "{error}");
        // A null list has no items.
        to_stored(&lists(vec![Some(vec![Some(1)]), None]), &required).unwrap();
    }

    #[test]
    fn a_null_struct_has_no_null_inside() {
        let inner = |nullable| Field::new("x", ArrowType::Int32, nullable);
        let rows = |valid: Vec<bool>| {
            let values: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None]));
            let array =
                StructArray::new(vec![inner(true)].into(), vec![values], Some(valid.into()));
            one("s", Arc::new(array))
        };
        let required = table(Field::new_struct("s", vec![inner(false)], true));
        to_stored(&rows(vec![true, false]), &required).unwrap();
        let error = to_stored(&rows(vec![true, true]), &required).unwrap_err();
        assert_eq!(error.error_class(), ErrorClass::NotNullAssertViolation);
    }

    #[test]
    fn a_value_that_does_not_fit_is_an_error() {
        let times = one(
            "t",
            Arc::new(TimestampMicrosecondArray::from(vec![i64::MAX])),
        );
        let nanos = ArrowType::Timestamp(TimeUnit::Nanosecond, None);
        let error = to_stored(&times, &table(Field::new("t", nanos, true))).unwrap_err();
        assert_eq!(error.error_class(), ErrorClass::CastOverflowInTableInsert);

        let rows = vec![Some(vec![Some(1.0), Some(2.0)])];
        let vectors = ListArray::from_iter_primitive::<Float32Type, _, _>(rows);
        let item = Arc::new(Field::new("item", ArrowType::Float32, true));
        let three = table(Field::new("v", ArrowType::FixedSizeList(item, 3), true));
        let error = to_stored(&one("v", Arc::new(vectors)), &three).unwrap_err();
        assert_eq!(error.error_class(), ErrorClass::KrishivInvalidArrowData);
    }
}
