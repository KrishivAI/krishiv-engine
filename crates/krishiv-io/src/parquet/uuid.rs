// SPDX-License-Identifier: Apache-2.0
//! The `UUID` annotation of the Parquet types a file writes, which arrow-rs leaves out unless its
//! canonical extension types are built in: a `FixedSizeBinary(16)` field tagged with Arrow's
//! `arrow.uuid` extension name, at any depth, is a `FIXED_LEN_BYTE_ARRAY(16)` annotated `UUID`.

use std::sync::Arc;

use arrow_schema::{DataType, Field, FieldRef};
use parquet::basic::LogicalType;
use parquet::schema::types::{SchemaDescriptor, Type, TypePtr};

use super::variant::{rebuild_group, write_failed};
use crate::{ARROW_EXTENSION_KEY, FormatResult, UUID_EXTENSION};

/// Whether `field` is, or holds at any depth, a UUID field.
pub(super) fn holds_uuid(field: &Field) -> bool {
    match field.data_type() {
        DataType::FixedSizeBinary(16) => is_uuid(field),
        DataType::Struct(children) => children.iter().any(|c| holds_uuid(c)),
        DataType::List(e) | DataType::LargeList(e) | DataType::Map(e, _) => holds_uuid(e),
        _ => false,
    }
}

fn is_uuid(field: &Field) -> bool {
    field
        .metadata()
        .get(ARROW_EXTENSION_KEY)
        .is_some_and(|name| name == UUID_EXTENSION)
}

/// `descr` (the Parquet schema of `fields`, as arrow-rs converts it) with its UUID fields annotated.
///
/// # Errors
/// `WriteFailed` when the schema cannot be rebuilt.
pub(super) fn annotate(
    descr: SchemaDescriptor,
    fields: &[FieldRef],
) -> FormatResult<SchemaDescriptor> {
    if !fields.iter().any(|f| holds_uuid(f)) {
        return Ok(descr);
    }
    let root = descr.root_schema();
    let children = zipped(root.get_fields(), fields)?;
    let root = Type::group_type_builder(root.name())
        .with_fields(children)
        .build()
        .map_err(|e| write_failed(&e))?;
    Ok(SchemaDescriptor::new(Arc::new(root)))
}

/// The types of a group's children, which arrow-rs writes in the order of the Arrow `fields`.
fn zipped(types: &[TypePtr], fields: &[FieldRef]) -> FormatResult<Vec<TypePtr>> {
    types
        .iter()
        .zip(fields)
        .map(|(t, f)| annotate_type(t, f))
        .collect()
}

fn annotate_type(t: &TypePtr, field: &Field) -> FormatResult<TypePtr> {
    if !holds_uuid(field) {
        return Ok(Arc::clone(t));
    }
    let children = match field.data_type() {
        DataType::FixedSizeBinary(_) => return uuid(t),
        DataType::Struct(children) => zipped(t.get_fields(), children)?,
        // The repeated group around the element, or around the key and the value.
        DataType::List(e) | DataType::LargeList(e) => repeated(t, std::slice::from_ref(e))?,
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(kv) => repeated(t, kv)?,
            _ => return Ok(Arc::clone(t)),
        },
        _ => return Ok(Arc::clone(t)),
    };
    rebuild_group(t, children, None)
}

/// The repeated group of the list or map `t`, whose children are `fields`.
fn repeated(t: &TypePtr, fields: &[FieldRef]) -> FormatResult<Vec<TypePtr>> {
    t.get_fields()
        .iter()
        .map(|r| rebuild_group(r, zipped(r.get_fields(), fields)?, None))
        .collect()
}

/// The 16-byte primitive `t`, annotated.
fn uuid(t: &TypePtr) -> FormatResult<TypePtr> {
    let info = t.get_basic_info();
    let mut b = Type::primitive_type_builder(t.name(), t.get_physical_type())
        .with_length(16)
        .with_logical_type(Some(LogicalType::Uuid));
    if info.has_repetition() {
        b = b.with_repetition(info.repetition());
    }
    if info.has_id() {
        b = b.with_id(Some(info.id()));
    }
    b.build().map(Arc::new).map_err(|e| write_failed(&e))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::Schema;

    fn tagged(name: &str) -> Field {
        Field::new(name, DataType::FixedSizeBinary(16), true).with_metadata([
            (ARROW_EXTENSION_KEY.to_owned(), UUID_EXTENSION.to_owned()),
            (crate::FIELD_ID_KEY.to_owned(), "7".to_owned()),
        ])
    }

    #[test]
    fn uuids_are_annotated_at_any_depth() {
        let entries = DataType::Struct(
            vec![Field::new("key", DataType::Utf8, false), tagged("value")].into(),
        );
        let schema = Schema::new(vec![
            tagged("u"),
            Field::new("plain", DataType::FixedSizeBinary(16), true),
            Field::new("s", DataType::Struct(vec![tagged("in")].into()), true),
            Field::new("l", DataType::List(Arc::new(tagged("element"))), true),
            Field::new(
                "m",
                DataType::Map(Arc::new(Field::new("key_value", entries, false)), false),
                true,
            ),
        ]);
        let descr = parquet::arrow::ArrowSchemaConverter::new()
            .convert(&schema)
            .unwrap();
        let got = annotate(descr.clone(), schema.fields()).unwrap();
        let annotated: Vec<String> = got
            .columns()
            .iter()
            .filter(|c| c.logical_type_ref() == Some(&LogicalType::Uuid))
            .map(|c| c.path().string())
            .collect();
        assert_eq!(
            annotated,
            ["u", "s.in", "l.list.element", "m.key_value.value"]
        );
        // Everything but the annotation stays: ids, repetition, lengths, list and map groups.
        for (a, b) in got.columns().iter().zip(descr.columns()) {
            assert_eq!(a.path(), b.path());
            assert_eq!(a.type_length(), b.type_length());
            assert_eq!(a.max_def_level(), b.max_def_level());
            assert_eq!(a.max_rep_level(), b.max_rep_level());
            let id = |t: &TypePtr| t.get_basic_info().has_id().then(|| t.get_basic_info().id());
            assert_eq!(id(&a.self_type_ptr()), id(&b.self_type_ptr()));
        }
    }
}
