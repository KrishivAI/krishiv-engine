// SPDX-License-Identifier: Apache-2.0
//! The schemas Delta cannot write a data file for: VOID columns are left out of the files, so a
//! table or a struct with nothing else has no column to write. As in delta-spark 4.4.1 such a table
//! can be created, and the write is refused:
//!
//! - no column left beside the partition columns: every write, with rows or without
//!   (`TransactionalWrite.checkPartitionColumns`);
//! - otherwise a write that opens a file (`EmptySchemaWriteException`). Spark opens one for an
//!   unpartitioned write of no rows too, so [`check_write`] refuses that before anything is written;
//!   a partitioned write and a row-level change open a file only for rows ([`check_file`]).

use std::borrow::Cow;

use delta_kernel::schema::{DataType, StructField, StructType};
use krishiv_common::error::{
    DeltaCannotWriteEmptySchemaStructAllVoidFields, DeltaCannotWriteEmptySchemaStructNoFields,
    DeltaCannotWriteEmptySchemaTableAllVoidColumns, DeltaCannotWriteEmptySchemaTableNoColumns,
    DeltaNonPartitionColumnAbsent, KrishivError,
};

/// Refuses an append or overwrite, with rows or without, of a table with the logical columns
/// `schema`.
pub(super) fn check_write(
    schema: &StructType,
    partition_columns: &[String],
) -> Result<(), KrishivError> {
    if partition_columns.is_empty() {
        return check_columns(schema);
    }
    let data = schema
        .fields()
        .filter(|f| !partition_columns.contains(f.name()));
    check_partitioned(data)
}

/// Refuses a data file of a table with the logical columns `schema`.
pub(super) fn check_file(
    schema: &StructType,
    partition_columns: &[String],
) -> Result<(), KrishivError> {
    check_write(schema, partition_columns)?;
    check_columns(schema)
}

/// Refuses a partitioned table whose `data` columns are all VOID, or that has none.
fn check_partitioned<'a>(data: impl Iterator<Item = &'a StructField>) -> Result<(), KrishivError> {
    let mut dropped = false;
    for f in data {
        if *f.data_type() != DataType::VOID {
            return Ok(());
        }
        dropped = true;
    }
    let details = if dropped {
        " Columns which are of NullType have been dropped."
    } else {
        ""
    };
    Err(DeltaNonPartitionColumnAbsent {
        details: details.to_owned(),
    }
    .into())
}

/// Refuses columns of which the table, or a struct in it, has none a file can hold.
fn check_columns(schema: &StructType) -> Result<(), KrishivError> {
    if is_empty(schema) {
        return Err(DeltaCannotWriteEmptySchemaTableNoColumns {}.into());
    }
    if all_void(schema) {
        return Err(DeltaCannotWriteEmptySchemaTableAllVoidColumns {}.into());
    }
    let mut path = Vec::new();
    let Some(found) = in_struct(schema, &mut path) else {
        return Ok(());
    };
    let column_path = path
        .iter()
        .map(|part| quoted(part))
        .collect::<Vec<_>>()
        .join(".");
    Err(if is_empty(found) {
        DeltaCannotWriteEmptySchemaStructNoFields { column_path }.into()
    } else {
        DeltaCannotWriteEmptySchemaStructAllVoidFields { column_path }.into()
    })
}

fn is_empty(schema: &StructType) -> bool {
    schema.fields().next().is_none()
}

/// Whether every field is VOID, which holds for no fields too.
fn all_void(schema: &StructType) -> bool {
    schema.fields().all(|f| *f.data_type() == DataType::VOID)
}

/// The first struct below `schema` with nothing to write, in delta-spark's order
/// (`SchemaUtils.findColumnPaths`: depth first, a map's key before its value); `path` is left at
/// its column path.
fn in_struct<'a>(schema: &'a StructType, path: &mut Vec<&'a str>) -> Option<&'a StructType> {
    schema
        .fields()
        .find_map(|f| below(f.name(), f.data_type(), path))
}

/// A path part as Spark's `UnresolvedAttribute.name` prints it: in backquotes only when it has a
/// dot, a backquote in it left as it is.
fn quoted(part: &str) -> Cow<'_, str> {
    if part.contains('.') {
        Cow::Owned(format!("`{part}`"))
    } else {
        Cow::Borrowed(part)
    }
}

/// [`in_struct`] for the type `t` of the path part `name`.
fn below<'a>(name: &'a str, t: &'a DataType, path: &mut Vec<&'a str>) -> Option<&'a StructType> {
    path.push(name);
    let found = match t {
        DataType::Struct(s) if all_void(s) => Some(s.as_ref()),
        DataType::Struct(s) => in_struct(s, path),
        DataType::Array(a) => below("element", a.element_type(), path),
        DataType::Map(m) => {
            below("key", m.key_type(), path).or_else(|| below("value", m.value_type(), path))
        }
        _ => None,
    };
    if found.is_none() {
        path.pop();
    }
    found
}

#[cfg(test)]
mod tests {
    use delta_kernel::schema::{ArrayType, MapType};

    use super::*;

    fn of(name: &str, data_type: impl Into<DataType>) -> StructType {
        StructType::try_new([
            StructField::nullable("id", DataType::LONG),
            StructField::nullable(name, data_type),
        ])
        .unwrap()
    }

    fn message(schema: &StructType) -> String {
        check_columns(schema).unwrap_err().to_string()
    }

    /// The paths are those of Spark 4.2.0 with delta-spark 4.4.1 for the same columns.
    #[test]
    fn a_struct_without_fields_is_refused_by_its_path() {
        let none = || DataType::from(StructType::try_new(Vec::<StructField>::new()).unwrap());
        for (schema, path) in [
            (of("s", none()), "s"),
            (of("s", ArrayType::new(none(), true)), "s.element"),
            (
                of("s", MapType::new(DataType::STRING, none(), true)),
                "s.value",
            ),
            (
                of("s", MapType::new(none(), DataType::INTEGER, true)),
                "s.key",
            ),
        ] {
            let e = message(&schema);
            assert!(e.contains(".STRUCT_NO_FIELDS]"), "{path}: {e}");
            assert!(e.contains(&format!("The column {path} is")), "{path}: {e}");
        }
        let e = message(&StructType::try_new(Vec::<StructField>::new()).unwrap());
        assert!(e.contains(".TABLE_NO_COLUMNS]"), "{e}");
    }

    /// From `UnresolvedAttribute.name`, not from a Spark run.
    #[test]
    fn a_path_part_with_a_dot_is_quoted() {
        let void = |name| StructType::try_new([StructField::nullable(name, DataType::VOID)]);
        let e = message(&of("a.b", of("c d", void("v").unwrap())));
        assert!(e.contains("The column `a.b`.c d is"), "{e}");
    }

    #[test]
    fn a_void_column_beside_another_is_written() {
        let schema = of("v", DataType::VOID);
        check_write(&schema, &[]).unwrap();
        check_file(&schema, &[]).unwrap();
        let e = check_write(&schema, &["id".to_owned()]).unwrap_err();
        assert!(
            e.to_string()
                .contains("[DELTA_NON_PARTITION_COLUMN_ABSENT]"),
            "{e}"
        );
    }
}
