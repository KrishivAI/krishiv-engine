// SPDX-License-Identifier: Apache-2.0
//! The name mapping `add_files` gives a table (`schema.name-mapping.default`), as Java's
//! `MappingUtil.create` and `NameMappingParser` write it, and the field id of a file's column
//! path under a mapping or under the ids the file itself carries.

use std::fmt::Write as _;

use arrow_schema::{DataType, Field, Fields, SchemaRef as ArrowSchemaRef};
use iceberg::spec::{NestedFieldRef, Schema, Type};
use krishiv_io::MappedField;

/// The metadata key a Parquet field's id is read under.
const PARQUET_FIELD_ID: &str = "PARQUET:field_id";

/// The mapping of `schema` as pretty-printed JSON, byte for byte what Java's
/// `NameMappingParser.toJson` writes (Jackson's default printer).
pub(in crate::iceberg_v0::maintenance) fn mapping_json(schema: &Schema) -> String {
    let mut out = String::new();
    write_fields(
        &mut out,
        &children_of_struct(schema.as_struct().fields()),
        0,
    );
    out
}

/// A field with the name its parent gives it.
type Child<'a> = (&'a str, &'a NestedFieldRef);

fn children_of_struct(fields: &[NestedFieldRef]) -> Vec<Child<'_>> {
    fields.iter().map(|f| (f.name.as_str(), f)).collect()
}

fn children(ty: &Type) -> Vec<Child<'_>> {
    match ty {
        Type::Primitive(_) | Type::Variant(_) => Vec::new(),
        Type::Struct(s) => children_of_struct(s.fields()),
        Type::List(l) => vec![("element", &l.element_field)],
        Type::Map(m) => vec![("key", &m.key_field), ("value", &m.value_field)],
    }
}

/// An array of field objects; `depth` is the number of objects around it.
/// Arrays stay on their line and only objects indent.
fn write_fields(out: &mut String, fields: &[Child<'_>], depth: usize) {
    if fields.is_empty() {
        out.push_str("[ ]");
        return;
    }
    let pad = "  ".repeat(depth);
    out.push_str("[ ");
    for (i, (name, field)) in fields.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        // Writing to a `String` cannot fail.
        let _ = write!(
            out,
            "{{\n{pad}  \"field-id\" : {},\n{pad}  \"names\" : [ {} ]",
            field.id,
            serde_json::Value::from(*name)
        );
        let nested = children(&field.field_type);
        if !nested.is_empty() {
            let _ = write!(out, ",\n{pad}  \"fields\" : ");
            write_fields(out, &nested, depth + 1);
        }
        let _ = write!(out, "\n{pad}}}");
    }
    out.push_str(" ]");
}

/// The ids a file's own schema carries (a file Iceberg wrote), as a mapping; `None` when no
/// field has one. Java then reads the file by those ids and ignores the name mapping.
pub(super) fn file_ids(schema: &ArrowSchemaRef) -> Option<Vec<MappedField>> {
    fn has_id(f: &Field) -> bool {
        id(f).is_some() || nested(f.data_type()).iter().any(|(_, f)| has_id(f))
    }
    schema
        .fields()
        .iter()
        .any(|f| has_id(f))
        .then(|| mapped(struct_children(schema.fields())))
}

/// The first column, as a dotted path, of a file with the ids `own` ([`file_ids`]) that a table with `schema` would not
/// read as the column its name has in `mapping`: its id is missing or another one, or the mapping lacks the name
/// and the id is that of some other column.
pub(super) fn other_id(
    own: &[MappedField],
    mapping: &[MappedField],
    schema: &Schema,
) -> Option<String> {
    own.iter().find_map(|f| {
        let name = f.names.first()?;
        let expected = named(mapping, name).or_else(|| {
            mapping
                .iter()
                .find(|m| m.names.iter().any(|n| n.eq_ignore_ascii_case(name)))
        });
        let differs = match expected {
            Some(m) => m.id != f.id,
            None => f.id.is_some_and(|id| schema.field_by_id(id).is_some()),
        };
        if differs {
            return Some(name.clone());
        }
        let nested = expected.map_or(&[][..], |m| &m.fields);
        other_id(&f.fields, nested, schema).map(|inner| format!("{name}.{inner}"))
    })
}

fn id(f: &Field) -> Option<i32> {
    f.metadata().get(PARQUET_FIELD_ID)?.parse().ok()
}

fn struct_children(fields: &Fields) -> Vec<(&str, &Field)> {
    fields
        .iter()
        .map(|f| (f.name().as_str(), f.as_ref()))
        .collect()
}

fn nested(ty: &DataType) -> Vec<(&str, &Field)> {
    match ty {
        DataType::Struct(fields) => struct_children(fields),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::FixedSizeList(f, _) => vec![("element", f.as_ref())],
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(kv) => ["key", "value"]
                .into_iter()
                .zip(kv.iter().map(AsRef::as_ref))
                .collect(),
            _ => Vec::new(),
        },
        _ => Vec::new(),
    }
}

fn mapped(fields: Vec<(&str, &Field)>) -> Vec<MappedField> {
    fields
        .into_iter()
        .map(|(name, f)| MappedField {
            id: id(f),
            names: vec![name.to_owned()],
            fields: mapped(nested(f.data_type())),
        })
        .collect()
}

/// The id of the column at `path` in a file, whose names `fields` maps; `None` for a column the
/// mapping or the table does not have. A list's or map's inner segments differ by format and
/// writer (`list.element`, `bag.array_element`, `key_value.key`), so they are read by position.
pub(super) fn resolve(path: &[String], fields: &[MappedField], schema: &Schema) -> Option<i32> {
    let (first, mut rest) = path.split_first()?;
    let mut field = named(fields, first)?;
    loop {
        let id = field.id?;
        let ty = &schema.field_by_id(id)?.field_type;
        let Some((next, after)) = rest.split_first() else {
            return Some(id);
        };
        (field, rest) = match ty.as_ref() {
            Type::Primitive(_) | Type::Variant(_) => return None,
            Type::Struct(_) => (named(&field.fields, next)?, after),
            Type::List(_) => {
                let wrapped = !after.is_empty() && matches!(next.as_str(), "list" | "bag");
                (
                    named(&field.fields, "element")?,
                    if wrapped { after.get(1..)? } else { after },
                )
            }
            Type::Map(_) => {
                let wrapped = !after.is_empty() && matches!(next.as_str(), "key_value" | "map");
                let (name, after) = if wrapped {
                    after.split_first()?
                } else {
                    (next, after)
                };
                (named(&field.fields, name)?, after)
            }
        };
    }
}

fn named<'a>(fields: &'a [MappedField], name: &str) -> Option<&'a MappedField> {
    fields.iter().find(|f| f.names.iter().any(|n| n == name))
}

#[cfg(test)]
mod tests {
    use iceberg::spec::{ListType, MapType, NestedField, PrimitiveType, StructType};

    use super::*;
    use crate::iceberg_v0::types::parse_name_mapping;

    fn schema() -> Schema {
        let long = || Type::Primitive(PrimitiveType::Long);
        let list = Type::List(ListType::new(
            NestedField::list_element(5, long(), false).into(),
        ));
        let map = Type::Map(MapType::new(
            NestedField::map_key_element(6, Type::Primitive(PrimitiveType::String)).into(),
            NestedField::map_value_element(7, long(), false).into(),
        ));
        let point = Type::Struct(StructType::new(vec![
            NestedField::optional(8, "x\"", long()).into(),
        ]));
        Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "id", long()).into(),
                NestedField::optional(2, "l", list).into(),
                NestedField::optional(3, "m", map).into(),
                NestedField::optional(4, "s", point).into(),
            ])
            .build()
            .unwrap()
    }

    #[test]
    fn nested_fields_print_as_jackson_prints_them() {
        let json = mapping_json(&schema());
        assert!(
            json.starts_with(
                "[ {\n  \"field-id\" : 1,\n  \"names\" : [ \"id\" ]\n}, {\n  \"field-id\" : 2,\n  \
                 \"names\" : [ \"l\" ],\n  \"fields\" : [ {\n    \"field-id\" : 5,\n    \
                 \"names\" : [ \"element\" ]\n  } ]\n}, {\n"
            ),
            "{json}"
        );
        assert!(
            json.ends_with("\"names\" : [ \"x\\\"\" ]\n  } ]\n} ]"),
            "{json}"
        );
        let empty = Schema::builder().build().unwrap();
        assert_eq!(mapping_json(&empty), "[ ]");
    }

    #[test]
    fn a_file_id_that_is_not_the_tables_is_found_at_any_depth() {
        let schema = schema();
        let mapping = parse_name_mapping(&mapping_json(&schema)).unwrap();
        let field = |name: &str, id: Option<i32>, fields: Vec<MappedField>| MappedField {
            id,
            names: vec![name.to_owned()],
            fields,
        };
        let list = |element| vec![field("element", element, Vec::new())];
        for (own, column) in [
            (field("id", Some(1), Vec::new()), None),
            (field("ID", Some(1), Vec::new()), None),
            (field("id", Some(2), Vec::new()), Some("id")),
            // The other columns have ids, so this one reads as NULL.
            (field("id", None, Vec::new()), Some("id")),
            (field("l", Some(2), list(Some(5))), None),
            (field("l", Some(2), list(Some(6))), Some("l.element")),
            // A column the table does not have is not read, unless it has the id of one.
            (field("more", Some(99), list(Some(98))), None),
            (field("more", Some(1), Vec::new()), Some("more")),
            (field("more", Some(99), list(Some(5))), Some("more.element")),
        ] {
            let found = other_id(std::slice::from_ref(&own), mapping.fields(), &schema);
            assert_eq!(found.as_deref(), column, "{own:?}");
        }
    }

    #[test]
    fn paths_resolve_through_every_list_and_map_layout() {
        let schema = schema();
        let mapping = parse_name_mapping(&mapping_json(&schema)).unwrap();
        for (path, id) in [
            ("id", Some(1)),
            ("ID", None),
            ("id.x", None),
            ("l", Some(2)),
            ("l.element", Some(5)),
            ("l.list.element", Some(5)),
            ("l.bag.array_element", Some(5)),
            ("m.key", Some(6)),
            ("m.key_value.key", Some(6)),
            ("m.map.value", Some(7)),
            ("s.x\"", Some(8)),
            ("s.y", None),
        ] {
            let path: Vec<String> = path.split('.').map(str::to_owned).collect();
            assert_eq!(resolve(&path, mapping.fields(), &schema), id, "{path:?}");
        }
    }
}
