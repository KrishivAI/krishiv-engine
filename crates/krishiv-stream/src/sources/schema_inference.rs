// SPDX-License-Identifier: Apache-2.0
//! What the first schema of a `cloudFiles` source is inferred from, and the types it gets.
//!
//! The caller reads the files of [`sample`], as it does for
//! [`FileDecoder`](super::file::FileDecoder):
//!
//! - JSON, CSV, XML: one typed schema over all files in one call, so that the format's own rules
//!   decide between the types of a column. [`all_strings`] then applies the default of these
//!   formats, which `cloudFiles.inferColumnTypes` turns off.
//! - Parquet, Avro, ORC: the schema each file carries, joined by [`merge_file_schemas`].
//!
//! The public page (read 2026-12-24):
//! <https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema>.

use krishiv_common::error::{CannotMergeIncompatibleDataType, CannotMergeSchemas, KrishivError};
use krishiv_exec::Result;
use krishiv_types::{ArrayType, DataType, DecimalType, MapType, StructField, StructType};

use super::file::FileEntry;
use super::schema_evolution::{position, with_type};

/// The most files the first schema is inferred from.
pub const SAMPLE_MAX_FILES: usize = 1000;
/// The bytes after which no further file is added to the sample: 50 GB.
pub const SAMPLE_MAX_BYTES: u64 = 50 * 1024 * 1024 * 1024;

/// The files the first schema is inferred from: the oldest ones, up to and including the file
/// that crosses [`SAMPLE_MAX_BYTES`], and at most [`SAMPLE_MAX_FILES`].
///
/// The public page says "the first" files without an order. Here it is modification time, then
/// path: the order in which the source reads them, and the same one at every start.
#[must_use]
pub fn sample(mut files: Vec<FileEntry>) -> Vec<FileEntry> {
    files.sort_by(|a, b| (a.modified_ms, &a.path).cmp(&(b.modified_ms, &b.path)));
    let mut bytes = 0u64;
    let taken = files
        .iter()
        .take(SAMPLE_MAX_FILES)
        .take_while(|file| {
            let open = bytes < SAMPLE_MAX_BYTES;
            bytes = bytes.saturating_add(file.size);
            open
        })
        .count();
    files.truncate(taken);
    files
}

/// `inferred` with every column a string; a nested column is one string with its text.
///
/// The columns `keep_nested` names keep their structs, arrays and maps, and only the values in
/// them become strings. That is for a column a hint reaches into
/// ([`SchemaHints::reach_into`](super::schema_evolution::SchemaHints::reach_into)), and for one
/// the current schema already has as a nested column, so that its new fields are found.
#[must_use]
pub fn all_strings(inferred: &StructType, keep_nested: impl Fn(&str) -> bool) -> StructType {
    StructType::new(inferred.fields().iter().map(|field| {
        let data_type = if keep_nested(field.name()) {
            string_values(field.data_type())
        } else {
            DataType::String
        };
        with_type(field, field.name(), data_type, field.nullable())
    }))
}

fn string_values(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Struct(s) => all_strings(s, |_| true).into(),
        DataType::Array(a) => {
            ArrayType::new(string_values(a.element_type()), a.contains_null()).into()
        }
        DataType::Map(m) => MapType::new(
            m.key_type().clone(),
            string_values(m.value_type()),
            m.value_contains_null(),
        )
        .into(),
        _ => DataType::String,
    }
}

/// The one schema that reads files of the schemas `files`: every column of any of them, in the
/// order they are first seen, nullable, with the widest of its types. Without files it is empty.
///
/// The public page says that for Parquet the widest type is chosen. Here a type is widened only
/// where the scan reads the narrower one as the wider one: whole numbers to a longer one, to
/// `DOUBLE` or to a decimal with room for them, `FLOAT` to `DOUBLE`, decimals to one that holds
/// both, `DATE` to `TIMESTAMP_NTZ`. `BIGINT` and `DOUBLE` do not merge, as a double does not hold
/// every long. Structs, arrays and map values merge inside; map keys must be equal.
///
/// With `case_sensitive`, a column that differs from an earlier one only by case is left out, as
/// [`merge_new_columns`](super::schema_evolution::merge_new_columns) refuses it as well; without,
/// it is the same column.
///
/// # Errors
/// `CANNOT_MERGE_SCHEMAS` when no type reads both of a column's types.
pub fn merge_file_schemas<'a>(
    files: impl IntoIterator<Item = &'a StructType>,
    case_sensitive: bool,
) -> Result<StructType> {
    let mut merged = StructType::new([]);
    for file in files {
        merged = wider_struct(&merged, file, case_sensitive).map_err(|cause| {
            let quoted = |s: &StructType| quoted(&s.clone().into());
            KrishivError::from(CannotMergeSchemas {
                left: quoted(&merged),
                right: quoted(file),
            })
            .with_cause(cause.into())
        })?;
    }
    Ok(merged)
}

type Merge<T> = std::result::Result<T, CannotMergeIncompatibleDataType>;

fn quoted(data_type: &DataType) -> String {
    format!("\"{}\"", data_type.sql())
}

fn wider_struct(a: &StructType, b: &StructType, case_sensitive: bool) -> Merge<StructType> {
    let mut fields: Vec<StructField> = a.fields().to_vec();
    for new in b.fields() {
        match position(&fields, new.name()).and_then(|i| fields.get_mut(i)) {
            Some(old) if !case_sensitive || old.name() == new.name() => {
                let wider = wider_type(old.data_type(), new.data_type(), case_sensitive)?;
                *old = with_type(old, old.name(), wider, true);
            }
            Some(_) => {}
            None => fields.push(with_type(
                new,
                new.name(),
                new.data_type().as_nullable(),
                true,
            )),
        }
    }
    Ok(StructType::new(fields))
}

fn wider_type(a: &DataType, b: &DataType, case_sensitive: bool) -> Merge<DataType> {
    let refused = || CannotMergeIncompatibleDataType {
        left: quoted(a),
        right: quoted(b),
    };
    Ok(match (a, b) {
        (DataType::Struct(x), DataType::Struct(y)) => wider_struct(x, y, case_sensitive)?.into(),
        (DataType::Array(x), DataType::Array(y)) => {
            let element = wider_type(x.element_type(), y.element_type(), case_sensitive)?;
            ArrayType::new(element, true).into()
        }
        (DataType::Map(x), DataType::Map(y)) => {
            let key = x.key_type().as_nullable();
            if key != y.key_type().as_nullable() {
                return Err(refused());
            }
            let value = wider_type(x.value_type(), y.value_type(), case_sensitive)?;
            MapType::new(key, value, true).into()
        }
        (x, y) if x.as_nullable() == y.as_nullable() => x.as_nullable(),
        (x, y) => wider_leaf(x, y)
            .or_else(|| wider_leaf(y, x))
            .ok_or_else(refused)?,
    })
}

/// The type both leaves read as, for the pairs in this order; the caller tries the other order.
fn wider_leaf(a: &DataType, b: &DataType) -> Option<DataType> {
    use DataType::{Byte, Date, Decimal, Double, Float, Integer, Long, Short, TimestampNtz};
    match (a, b) {
        (Byte, Short | Integer | Long) | (Short, Integer | Long) | (Integer, Long) => {
            Some(b.clone())
        }
        (Byte | Short | Integer | Float, Double) | (Byte | Short | Integer, Float) => Some(Double),
        (Date, TimestampNtz) => Some(TimestampNtz),
        (Decimal(x), Decimal(y)) => wider_decimal(whole_digits(*x), x.scale(), *y),
        (Byte, Decimal(y)) => wider_decimal(3, 0, *y),
        (Short, Decimal(y)) => wider_decimal(5, 0, *y),
        (Integer, Decimal(y)) => wider_decimal(10, 0, *y),
        (Long, Decimal(y)) => wider_decimal(20, 0, *y),
        _ => None,
    }
}

fn whole_digits(decimal: DecimalType) -> u8 {
    decimal.precision().saturating_sub(decimal.scale())
}

/// The decimal with room for `whole` digits before the point and `scale` after it, and for `other`.
pub(super) fn wider_decimal(whole: u8, scale: u8, other: DecimalType) -> Option<DataType> {
    let scale = scale.max(other.scale());
    let precision = u32::from(whole.max(whole_digits(other))) + u32::from(scale);
    let wider = DecimalType::try_new(precision, u32::from(scale)).ok()?;
    Some(DataType::Decimal(wider))
}
