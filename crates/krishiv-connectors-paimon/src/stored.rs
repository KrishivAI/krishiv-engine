// SPDX-License-Identifier: Apache-2.0
//! The rows of a query as the columns a Paimon table stores.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{
    Array, ArrayRef, RecordBatch, RecordBatchOptions, TimestampMillisecondArray,
    TimestampSecondArray, new_null_array,
};
use arrow_cast::CastOptions;
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef, TimeUnit};
use krishiv_arrow_bridge::schema_59_to_60;
use krishiv_common::error::{CastOverflowInTableInsert, KrishivError, NotNullAssertViolation};
use krishiv_types::DataType as SparkType;
use paimon::arrow::build_target_arrow_schema;
use paimon::spec::{DataField, DataType as PaimonType};

use crate::error::{from_paimon, internal, unsupported};

/// How the rows of one write become rows of the table.
#[derive(Debug)]
pub(crate) struct StoredRows {
    /// All columns of the table, in its order.
    schema: SchemaRef,
    /// The place of each of them in the query's rows; `None` for one the query leaves out.
    places: Vec<Option<usize>>,
    width: usize,
}

/// Whether a column of `paimon` is one we cannot write.
fn is_refused(paimon: &PaimonType) -> bool {
    match paimon {
        PaimonType::Blob(_) | PaimonType::Vector(_) | PaimonType::Variant(_) => true,
        PaimonType::Array(t) => is_refused(t.element_type()),
        PaimonType::Multiset(t) => is_refused(t.element_type()),
        PaimonType::Map(t) => is_refused(t.key_type()) || is_refused(t.value_type()),
        PaimonType::Row(t) => t.fields().iter().any(|f| is_refused(f.data_type())),
        _ => false,
    }
}

impl StoredRows {
    /// Rows of `input` for a table with the columns `fields`. The caller has matched the names
    /// already and given each column the spelling of the table.
    ///
    /// # Errors
    /// `UNSUPPORTED_FEATURE.TABLE_OPERATION` for a table with a column of a type we do not write,
    /// and for a left-out column that has a default value.
    pub(crate) fn new(
        input: &Schema,
        fields: &[DataField],
        table: &str,
    ) -> Result<Self, KrishivError> {
        if let Some(field) = fields.iter().find(|f| is_refused(f.data_type())) {
            return Err(unsupported(
                table,
                &format!(
                    "INSERT into a Paimon table with the {} column `{}`",
                    field.data_type(),
                    field.name()
                ),
            ));
        }
        let schema = build_target_arrow_schema(fields).map_err(|e| from_paimon(&e, table))?;
        let places = fields
            .iter()
            .map(|field| {
                let place = input.fields().iter().position(|i| i.name() == field.name());
                if place.is_none() && field.default_value().is_some() {
                    return Err(unsupported(
                        table,
                        &format!(
                            "INSERT without the Paimon column `{}`, which has a default value",
                            field.name()
                        ),
                    ));
                }
                Ok(place)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let known = places.iter().flatten().count();
        if known != input.fields().len() {
            return Err(internal("the rows have a column the Paimon table lacks"));
        }
        Ok(Self {
            schema: Arc::new(schema_59_to_60(&schema)?),
            places,
            width: known,
        })
    }

    /// `batch` as rows of the table.
    ///
    /// A null where the table allows none is an error here, because the library does not check it.
    ///
    /// # Errors
    /// `NOT_NULL_ASSERT_VIOLATION` for such a null, `CAST_OVERFLOW_IN_TABLE_INSERT` for a value the
    /// table's type cannot hold.
    pub(crate) fn convert(&self, batch: &RecordBatch) -> Result<RecordBatch, KrishivError> {
        if batch.num_columns() != self.width {
            return Err(internal(
                "the rows do not have the columns of the Paimon write",
            ));
        }
        let columns = self
            .places
            .iter()
            .zip(self.schema.fields())
            .map(|(place, field)| {
                let missing;
                let column = if let Some(place) = place {
                    batch.column(*place)
                } else {
                    missing = new_null_array(field.data_type(), batch.num_rows());
                    &missing
                };
                let mut path = vec![field.name().clone()];
                if null_in_required(column, field, None, &mut path) {
                    return Err(NotNullAssertViolation {
                        walked_type_path: format!("\n{}\n", path.join("\n")),
                    }
                    .into());
                }
                stored_column(column, field)
            })
            .collect::<Result<Vec<_>, KrishivError>>()?;
        RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
        )
        .map_err(|e| internal(&format!("the rows do not fit the Paimon table: {e}")))
    }
}

/// `column` in the type of the table's `field`. A value that does not fit is an error, never a
/// silent null.
fn stored_column(column: &ArrayRef, field: &Field) -> Result<ArrayRef, KrishivError> {
    if column.data_type() == field.data_type() {
        return Ok(Arc::clone(column));
    }
    if let Some(coarser) = floor_timestamp(column, field.data_type()) {
        return Ok(coarser);
    }
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    arrow_cast::cast_with_options(column, field.data_type(), &options)
        .map_err(|_| does_not_fit(column, field))
}

/// Microseconds as a coarser unit, rounded down as Spark does; Arrow's cast rounds towards 1970.
fn floor_timestamp(column: &ArrayRef, target: &ArrowType) -> Option<ArrayRef> {
    let ArrowType::Timestamp(unit, zone) = target else {
        return None;
    };
    let micros = column.as_primitive_opt::<TimestampMicrosecondType>()?;
    match unit {
        TimeUnit::Millisecond => {
            let floored: TimestampMillisecondArray = micros.unary(|v| v.div_euclid(1_000));
            Some(Arc::new(floored.with_timezone_opt(zone.clone())))
        }
        TimeUnit::Second => {
            let floored: TimestampSecondArray = micros.unary(|v| v.div_euclid(1_000_000));
            Some(Arc::new(floored.with_timezone_opt(zone.clone())))
        }
        TimeUnit::Microsecond | TimeUnit::Nanosecond => None,
    }
}

/// The error of a value in `column` that `field` of the table cannot hold.
fn does_not_fit(column: &ArrayRef, field: &Field) -> KrishivError {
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
fn ends<O: Copy + TryInto<usize>>(offsets: &[O], row: usize) -> (usize, usize) {
    let at = |i: usize| {
        offsets
            .get(i)
            .and_then(|o| (*o).try_into().ok())
            .unwrap_or(0)
    };
    (at(row), at(row + 1))
}

/// Marks, of `count` items, those that belong to a live one of `rows` rows.
fn items(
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

#[cfg(test)]
mod tests {
    use arrow_array::{Int32Array, Int64Array, TimestampMicrosecondArray};
    use krishiv_common::error::ErrorClass;
    use paimon::spec::{BigIntType, IntType, LocalZonedTimestampType};

    use super::*;

    fn fields() -> Vec<DataField> {
        vec![
            DataField::new(
                0,
                "id".to_owned(),
                PaimonType::Int(IntType::with_nullable(false)),
            ),
            DataField::new(1, "n".to_owned(), PaimonType::BigInt(BigIntType::new())),
        ]
    }

    fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, c)| (n, c, true)))
            .unwrap()
    }

    #[test]
    fn columns_go_to_their_names_and_missing_ones_are_null() {
        let rows = batch(vec![
            ("n", Arc::new(Int32Array::from(vec![7, 8]))),
            ("id", Arc::new(Int32Array::from(vec![1, 2]))),
        ]);
        let stored = StoredRows::new(&rows.schema(), &fields(), "t").unwrap();
        let out = stored.convert(&rows).unwrap();
        assert_eq!(out.column(0).as_ref(), &Int32Array::from(vec![1, 2]));
        assert_eq!(out.column(1).as_ref(), &Int64Array::from(vec![7, 8]));

        let rows = batch(vec![("id", Arc::new(Int32Array::from(vec![1])))]);
        let stored = StoredRows::new(&rows.schema(), &fields(), "t").unwrap();
        assert_eq!(stored.convert(&rows).unwrap().column(1).null_count(), 1);
    }

    #[test]
    fn nulls_and_values_that_do_not_fit_are_errors() {
        let rows = batch(vec![("n", Arc::new(Int64Array::from(vec![1])))]);
        let stored = StoredRows::new(&rows.schema(), &fields(), "t").unwrap();
        let error = stored.convert(&rows).unwrap_err();
        assert_eq!(error.error_class(), ErrorClass::NotNullAssertViolation);

        let rows = batch(vec![("id", Arc::new(Int64Array::from(vec![1_i64 << 40])))]);
        let stored = StoredRows::new(&rows.schema(), &fields(), "t").unwrap();
        let error = stored.convert(&rows).unwrap_err();
        assert_eq!(error.error_class(), ErrorClass::CastOverflowInTableInsert);
    }

    #[test]
    fn a_coarser_timestamp_rounds_down() {
        let coarse = [DataField::new(
            0,
            "t".to_owned(),
            PaimonType::LocalZonedTimestamp(LocalZonedTimestampType::new(3).unwrap()),
        )];
        let rows = batch(vec![(
            "t",
            Arc::new(TimestampMicrosecondArray::from(vec![-1, 1_999]).with_timezone("UTC")),
        )]);
        let stored = StoredRows::new(&rows.schema(), &coarse, "t").unwrap();
        let out = stored.convert(&rows).unwrap();
        let millis = out
            .column(0)
            .as_primitive::<arrow_array::types::TimestampMillisecondType>();
        assert_eq!(millis.values().as_ref(), &[-1, 1]);
    }
}
