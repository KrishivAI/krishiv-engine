// SPDX-License-Identifier: Apache-2.0
//! Rows in the columns of the table they go to: [`evolve::fit`](super::evolve::fit) says for each table
//! column where its values come from, [`convert`] makes them.
//!
//! A NULL that the table does not allow refuses the row it is in, not the batch: the other rows are
//! converted, and the refused ones go to the dead letter table or fail the query. A NULL counts only
//! where a row can see it: Arrow arrays may hold any value below a NULL struct, in the range of a NULL
//! list, and outside the ranges of all lists.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, ListArray, MapArray, RecordBatch, RecordBatchOptions, StructArray,
    UInt32Array, new_null_array,
};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{ArrowError, DataType, Field, Fields, Schema};
use arrow_select::take::take;
use krishiv_common::error::{InternalError, KrishivError};

use super::evolve::{Column, Conflict, Convert};
use crate::iceberg_v0::write::retype;

/// The owner of an element that no row can see.
const HIDDEN: u32 = u32::MAX;

/// The rows of one batch in the columns of their table.
#[derive(Debug)]
pub(crate) struct Converted {
    /// The accepted rows, in their order, with the table's columns by name and in its order.
    pub(crate) batch: RecordBatch,
    /// The rows that hold a NULL where the table forbids it, in their order, each with the first such
    /// column.
    pub(crate) refused: Vec<(u32, Conflict)>,
}

/// Converts `rows` to the columns `target`, the table's Arrow schema (`types::arrow_schema`).
///
/// `columns` is the fit of the rows' type to the same schema of the table, `at` the table's location.
///
/// # Errors
/// `columns`, `target` and `rows` do not belong together, or an Arrow kernel fails: both are bugs.
pub(crate) fn convert(
    target: &Fields,
    columns: &[Column],
    rows: &StructArray,
    at: &str,
) -> Result<Converted, KrishivError> {
    let count = u32::try_from(rows.len())
        .ok()
        .filter(|n| *n < HIDDEN)
        .ok_or_else(|| internal(&format!("a batch of {} rows", rows.len())))?;
    let mut refused = BTreeMap::new();
    if columns.iter().any(checks) {
        let owner: Vec<u32> = (0..count).collect();
        find_nulls(target, columns, rows, &owner, &mut Vec::new(), &mut refused)?;
    }
    let accepted;
    let rows = if refused.is_empty() {
        rows
    } else {
        let keep: UInt32Array = (0..count)
            .filter(|row| !refused.contains_key(row))
            .map(Some)
            .collect();
        accepted = take(rows, &keep, None).map_err(arrow)?;
        accepted.as_struct()
    };
    let arrays = children(target, columns, rows, at)?;
    // Nullable here: the writer checks the arrays against the table's schema once more.
    let fields: Fields = target
        .iter()
        .zip(&arrays)
        .map(|(f, a)| Field::new(f.name(), a.data_type().clone(), true))
        .collect();
    let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    let batch = RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), arrays, &options)
        .map_err(arrow)?;
    Ok(Converted {
        batch,
        refused: refused.into_iter().collect(),
    })
}

/// Whether a NULL is forbidden in `column` or somewhere in it.
fn checks(column: &Column) -> bool {
    column.check_null
        || match &column.convert {
            Convert::Keep | Convert::Cast => false,
            Convert::Struct(fields) => fields.iter().any(checks),
            Convert::List(element) => checks(element),
            Convert::Map(key, value) => checks(key) || checks(value),
        }
}

/// Finds the forbidden NULLs in the fields of `rows`. `owner` has the row of the batch that each
/// element of `rows` belongs to, or [`HIDDEN`].
fn find_nulls(
    target: &Fields,
    columns: &[Column],
    rows: &StructArray,
    owner: &[u32],
    path: &mut Vec<String>,
    refused: &mut BTreeMap<u32, Conflict>,
) -> Result<(), KrishivError> {
    same_length(target, columns)?;
    for (field, column) in target.iter().zip(columns) {
        if !checks(column) {
            continue;
        }
        let array = source(rows, column)?;
        path.push(field.name().clone());
        find_nulls_in(field.data_type(), column, array, owner, path, refused)?;
        path.pop();
    }
    Ok(())
}

/// As [`find_nulls`], in one column.
fn find_nulls_in(
    target: &DataType,
    column: &Column,
    array: &ArrayRef,
    owner: &[u32],
    path: &mut Vec<String>,
    refused: &mut BTreeMap<u32, Conflict>,
) -> Result<(), KrishivError> {
    let nulls = array.logical_nulls();
    let is_null = |i: usize| nulls.as_ref().is_some_and(|n| n.is_null(i));
    if column.check_null && nulls.is_some() {
        for (i, row) in owner.iter().enumerate() {
            if *row != HIDDEN && is_null(i) {
                refused
                    .entry(*row)
                    .or_insert_with(|| Conflict::new(path, "NOT NULL", "a NULL value"));
            }
        }
    }
    // The owner of each element below: its list's, and nobody where the list is NULL.
    let below = |offsets: &[i32], length: usize| {
        let mut below = vec![HIDDEN; length];
        for (i, (range, row)) in offsets.windows(2).zip(owner).enumerate() {
            if *row == HIDDEN || is_null(i) {
                continue;
            }
            let (from, to) = (range_end(range[0]), range_end(range[1]));
            if let Some(elements) = below.get_mut(from..to) {
                elements.fill(*row);
            }
        }
        below
    };
    match (&column.convert, target, array.data_type()) {
        (Convert::Keep | Convert::Cast, _, _) => Ok(()),
        (Convert::Struct(columns), DataType::Struct(fields), DataType::Struct(_)) => {
            let owner: Vec<u32> = owner
                .iter()
                .enumerate()
                .map(|(i, row)| if is_null(i) { HIDDEN } else { *row })
                .collect();
            find_nulls(fields, columns, array.as_struct(), &owner, path, refused)
        }
        (Convert::List(element), DataType::List(field), DataType::List(_)) => {
            let list = array.as_list::<i32>();
            let owner = below(list.value_offsets(), list.values().len());
            path.push("element".to_owned());
            find_nulls_in(
                field.data_type(),
                element,
                list.values(),
                &owner,
                path,
                refused,
            )?;
            path.pop();
            Ok(())
        }
        (Convert::Map(key, value), DataType::Map(entries, _), DataType::Map(_, _)) => {
            let map = array.as_map();
            let owner = below(map.value_offsets(), map.entries().len());
            let (key_field, value_field) = key_value(entries)?;
            for (name, field, column, values) in [
                ("key", key_field, key, map.keys()),
                ("value", value_field, value, map.values()),
            ] {
                path.push(name.to_owned());
                find_nulls_in(field.data_type(), column, values, &owner, path, refused)?;
                path.pop();
            }
            Ok(())
        }
        (_, target, got) => Err(mismatch(got, target)),
    }
}

/// The arrays of the fields `target`, out of the fields of `rows`.
fn children(
    target: &Fields,
    columns: &[Column],
    rows: &StructArray,
    at: &str,
) -> Result<Vec<ArrayRef>, KrishivError> {
    same_length(target, columns)?;
    // A NULL struct hides its fields. The kernel gives them NULLs and lists without elements there.
    let visible: Option<UInt32Array> = rows.nulls().filter(|n| n.null_count() > 0).map(|n| {
        (0u32..)
            .zip(n.iter())
            .map(|(i, v)| v.then_some(i))
            .collect()
    });
    let mut arrays = Vec::with_capacity(columns.len());
    for (field, column) in target.iter().zip(columns) {
        if column.from.is_none() {
            arrays.push(new_null_array(field.data_type(), rows.len()));
            continue;
        }
        let array = source(rows, column)?;
        arrays.push(match &visible {
            Some(visible) if checks(column) => {
                let array = take(array, visible, None).map_err(arrow)?;
                values(field.data_type(), column, &array, at)?
            }
            _ => values(field.data_type(), column, array, at)?,
        });
    }
    Ok(arrays)
}

/// One column, as the type `target`. Its forbidden NULLs are only where no row can see them.
fn values(
    target: &DataType,
    column: &Column,
    array: &ArrayRef,
    at: &str,
) -> Result<ArrayRef, KrishivError> {
    match (&column.convert, target, array.data_type()) {
        // The rows' strings and bytes may have any of Arrow's layouts, the table's have one.
        (Convert::Keep, _, got) if got != target && is_bytes(got) && is_bytes(target) => {
            let strict = CastOptions {
                safe: false,
                ..CastOptions::default()
            };
            cast_with_options(array, target, &strict).map_err(arrow)
        }
        (Convert::Keep, _, _) => retype(array, target, at),
        (Convert::Cast, _, _) => arrow_cast::cast(array, target).map_err(arrow),
        (Convert::Struct(columns), DataType::Struct(fields), DataType::Struct(_)) => {
            let rows = array.as_struct();
            let arrays = children(fields, columns, rows, at)?;
            let made = StructArray::try_new_with_length(
                fields.clone(),
                arrays,
                rows.nulls().cloned(),
                rows.len(),
            );
            Ok(Arc::new(made.map_err(arrow)?))
        }
        (Convert::List(element), DataType::List(field), DataType::List(_)) => {
            let array = seen_elements(array, checks(element))?;
            let list = array.as_list::<i32>();
            let elements = values(field.data_type(), element, list.values(), at)?;
            let made = ListArray::try_new(
                Arc::clone(field),
                list.offsets().clone(),
                elements,
                list.nulls().cloned(),
            );
            Ok(Arc::new(made.map_err(arrow)?))
        }
        (Convert::Map(key, value), DataType::Map(entries, sorted), DataType::Map(_, _)) => {
            let array = seen_elements(array, checks(key) || checks(value))?;
            let map = array.as_map();
            let (key_field, value_field) = key_value(entries)?;
            let DataType::Struct(fields) = entries.data_type() else {
                return Err(mismatch(array.data_type(), target));
            };
            let pairs = StructArray::try_new(
                fields.clone(),
                vec![
                    values(key_field.data_type(), key, map.keys(), at)?,
                    values(value_field.data_type(), value, map.values(), at)?,
                ],
                None,
            )
            .map_err(arrow)?;
            let made = MapArray::try_new(
                Arc::clone(entries),
                map.offsets().clone(),
                pairs,
                map.nulls().cloned(),
                *sorted,
            );
            Ok(Arc::new(made.map_err(arrow)?))
        }
        (_, target, got) => Err(mismatch(got, target)),
    }
}

/// Whether `t` is one of the layouts of a string or binary column.
fn is_bytes(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
    )
}

/// A list or map array with only the elements that its lists refer to, when `needed`: Arrow refuses a
/// NULL among the elements of a NOT NULL element type also where no list has it.
fn seen_elements(array: &ArrayRef, needed: bool) -> Result<ArrayRef, KrishivError> {
    if !needed {
        return Ok(Arc::clone(array));
    }
    let count = u32::try_from(array.len())
        .map_err(|_| internal(&format!("a column of {} lists", array.len())))?;
    let all: UInt32Array = (0..count).map(Some).collect();
    take(array, &all, None).map_err(arrow)
}

fn source<'a>(rows: &'a StructArray, column: &Column) -> Result<&'a ArrayRef, KrishivError> {
    column
        .from
        .and_then(|i| rows.columns().get(i))
        .ok_or_else(|| {
            internal(&format!(
                "column {:?} of rows with {} columns",
                column.from,
                rows.num_columns()
            ))
        })
}

fn key_value(entries: &Field) -> Result<(&Field, &Field), KrishivError> {
    match entries.data_type() {
        DataType::Struct(fields) if fields.len() == 2 => Ok((&fields[0], &fields[1])),
        other => Err(internal(&format!("map entries of type {other}"))),
    }
}

fn same_length(target: &Fields, columns: &[Column]) -> Result<(), KrishivError> {
    if target.len() == columns.len() {
        return Ok(());
    }
    Err(internal(&format!(
        "{} fitted columns for a table with {}",
        columns.len(),
        target.len()
    )))
}

/// An offset of a list array, which is never negative.
fn range_end(offset: i32) -> usize {
    usize::try_from(offset).unwrap_or(0)
}

fn mismatch(got: &DataType, target: &DataType) -> KrishivError {
    internal(&format!(
        "a column of type {got} where {target} is expected"
    ))
}

fn internal(what: &str) -> KrishivError {
    InternalError {
        message: format!("dynamic sink, conversion: {what}"),
    }
    .into()
}

#[expect(clippy::needless_pass_by_value, reason = "it is used with map_err")]
fn arrow(e: ArrowError) -> KrishivError {
    internal(&e.to_string())
}

#[cfg(test)]
mod tests;
