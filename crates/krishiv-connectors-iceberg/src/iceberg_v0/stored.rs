// SPDX-License-Identifier: Apache-2.0
//! The columns a data file holds where they are not the table's: Java leaves an `unknown` column
//! (Arrow's `Null`) out of the Parquet and ORC files it writes, at the top level and in structs at
//! any depth (apache-iceberg 1.12.0, `TypeToMessageType`, `ORCSchemaUtil`), and readers give its rows null.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, LargeListArray, ListArray, MapArray, RecordBatch, RecordBatchOptions,
    StructArray,
};
use arrow_schema::{ArrowError, DataType, FieldRef, Fields, Schema, SchemaRef};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_types::arrow::is_spatial_struct;

/// Whether a value of `t` holds a geometry or geography.
pub(super) fn holds_spatial(t: &DataType) -> bool {
    is_spatial_struct(t)
        || match t {
            DataType::Struct(fields) => fields.iter().any(|f| holds_spatial(f.data_type())),
            DataType::List(f) | DataType::LargeList(f) | DataType::Map(f, _) => {
                holds_spatial(f.data_type())
            }
            _ => false,
        }
}

/// `schema` without its `unknown` fields, `None` when it has none that can go. One that is a
/// list's element or a map's value stays: the list has no other column.
pub(super) fn without_unknown(schema: &SchemaRef) -> Option<SchemaRef> {
    let fields = kept(schema.fields())?;
    Some(Arc::new(Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )))
}

/// `fields` without the `unknown` ones, `None` when nothing changes.
fn kept(fields: &Fields) -> Option<Fields> {
    let mut changed = false;
    let mut out = Vec::with_capacity(fields.len());
    for f in fields {
        if *f.data_type() == DataType::Null {
            changed = true;
        } else if let Some(inner) = within(f) {
            changed = true;
            out.push(inner);
        } else {
            out.push(Arc::clone(f));
        }
    }
    changed.then(|| out.into())
}

/// `field` with the `unknown` fields inside its type left out, `None` when it has none.
fn within(field: &FieldRef) -> Option<FieldRef> {
    let ty = match field.data_type() {
        DataType::Struct(fields) => DataType::Struct(kept(fields)?),
        DataType::List(item) => DataType::List(within(item)?),
        DataType::LargeList(item) => DataType::LargeList(within(item)?),
        DataType::Map(entries, sorted) => {
            let DataType::Struct(pair) = entries.data_type() else {
                return None;
            };
            let new: Vec<Option<FieldRef>> = pair.iter().map(within).collect();
            if new.iter().all(Option::is_none) {
                return None;
            }
            let pair: Fields = pair
                .iter()
                .zip(new)
                .map(|(old, new)| new.unwrap_or_else(|| Arc::clone(old)))
                .collect();
            let entries = entries
                .as_ref()
                .clone()
                .with_data_type(DataType::Struct(pair));
            DataType::Map(Arc::new(entries), *sorted)
        }
        _ => return None,
    };
    Some(Arc::new(field.as_ref().clone().with_data_type(ty)))
}

/// `batch` as `schema`, which [`without_unknown`] made of its schema.
///
/// # Errors
/// `INTERNAL_ERROR` when it made it of another one.
pub(super) fn stored_batch(
    batch: &RecordBatch,
    schema: &SchemaRef,
) -> Result<RecordBatch, KrishivError> {
    columns(schema.fields(), |name| batch.column_by_name(name))
        .and_then(|columns| {
            RecordBatch::try_new_with_options(
                Arc::clone(schema),
                columns,
                &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
            )
        })
        .map_err(|e| {
            InternalError {
                message: format!("the stored columns of an Iceberg write's batch: {e}"),
            }
            .into()
        })
}

fn columns<'a>(
    fields: &Fields,
    find: impl Fn(&str) -> Option<&'a ArrayRef>,
) -> Result<Vec<ArrayRef>, ArrowError> {
    fields
        .iter()
        .map(|f| {
            let column = find(f.name())
                .ok_or_else(|| ArrowError::SchemaError(format!("no column {}", f.name())))?;
            stored(column, f.data_type())
        })
        .collect()
}

fn stored(array: &ArrayRef, to: &DataType) -> Result<ArrayRef, ArrowError> {
    if array.data_type() == to {
        return Ok(Arc::clone(array));
    }
    Ok(match (array.data_type(), to) {
        (DataType::Struct(_), DataType::Struct(fields)) => {
            Arc::new(stored_struct(array.as_struct(), fields)?)
        }
        (DataType::List(_), DataType::List(item)) => {
            let list = array.as_list::<i32>();
            Arc::new(ListArray::try_new(
                Arc::clone(item),
                list.offsets().clone(),
                stored(list.values(), item.data_type())?,
                list.nulls().cloned(),
            )?)
        }
        (DataType::LargeList(_), DataType::LargeList(item)) => {
            let list = array.as_list::<i64>();
            Arc::new(LargeListArray::try_new(
                Arc::clone(item),
                list.offsets().clone(),
                stored(list.values(), item.data_type())?,
                list.nulls().cloned(),
            )?)
        }
        (DataType::Map(..), DataType::Map(entries, sorted)) => {
            let map = array.as_map();
            let DataType::Struct(pair) = entries.data_type() else {
                return Err(ArrowError::SchemaError(format!("map entries {entries}")));
            };
            Arc::new(MapArray::try_new(
                Arc::clone(entries),
                map.offsets().clone(),
                stored_struct(map.entries(), pair)?,
                map.nulls().cloned(),
                *sorted,
            )?)
        }
        (from, to) => {
            return Err(ArrowError::SchemaError(format!("{from} is not {to}")));
        }
    })
}

fn stored_struct(array: &StructArray, fields: &Fields) -> Result<StructArray, ArrowError> {
    StructArray::try_new_with_length(
        fields.clone(),
        columns(fields, |name| array.column_by_name(name))?,
        array.nulls().cloned(),
        array.len(),
    )
}

#[cfg(test)]
mod tests {
    use arrow_array::{Int32Array, NullArray};
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use arrow_schema::Field;

    use super::*;

    /// `struct<a: int, u: unknown>` of three rows, the second null.
    fn pair() -> ArrayRef {
        let fields: Fields = vec![
            Field::new("a", DataType::Int32, true),
            Field::new("u", DataType::Null, true),
        ]
        .into();
        Arc::new(StructArray::new(
            fields,
            vec![
                Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])),
                Arc::new(NullArray::new(3)),
            ],
            Some(NullBuffer::from(vec![true, false, true])),
        ))
    }

    fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, a)| (n, a, true)))
            .unwrap()
    }

    #[test]
    fn unknown_fields_go_at_every_depth() {
        let item = Arc::new(Field::new("item", pair().data_type().clone(), true));
        let list = ListArray::new(item, OffsetBuffer::from_lengths([2, 1]), pair(), None);
        let unknowns = ListArray::new(
            Arc::new(Field::new("item", DataType::Null, true)),
            OffsetBuffer::from_lengths([1, 0]),
            Arc::new(NullArray::new(1)),
            None,
        );
        let from = batch(vec![
            ("u", Arc::new(NullArray::new(2))),
            ("s", pair().slice(1, 2)),
            ("l", Arc::new(list)),
            ("lu", Arc::new(unknowns)),
        ]);
        let schema = without_unknown(&from.schema()).unwrap();
        let to = stored_batch(&from, &schema).unwrap();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        // A list of nothing but `unknown` is left for the encoder to refuse.
        assert_eq!(names, ["s", "l", "lu"]);
        let s = to.column(0).as_struct();
        assert_eq!((s.num_columns(), s.len()), (1, 2));
        assert!(s.is_null(0) && s.is_valid(1));
        let l = to.column(1).as_list::<i32>();
        assert_eq!(l.value_length(0), 2);
        assert_eq!(l.values().as_struct().num_columns(), 1);
    }

    #[test]
    fn a_schema_without_unknown_fields_stays() {
        let b = batch(vec![("a", Arc::new(Int32Array::from(vec![1])))]);
        assert!(without_unknown(&b.schema()).is_none());
    }

    #[test]
    fn rows_of_unknown_columns_alone_keep_their_count() {
        let b = batch(vec![("u", Arc::new(NullArray::new(3)))]);
        let schema = without_unknown(&b.schema()).unwrap();
        assert_eq!(stored_batch(&b, &schema).unwrap().num_rows(), 3);
    }
}
