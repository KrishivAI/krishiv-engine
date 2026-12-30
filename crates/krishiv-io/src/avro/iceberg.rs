// SPDX-License-Identifier: Apache-2.0
//! Avro data and delete files of an Iceberg table: the schema's field ids and
//! the types Iceberg spells its own way.
//!
//! The Iceberg table spec (appendix A, "Avro") stores ids as properties:
//! `field-id` on a record field, `element-id` on an array, `key-id` and
//! `value-id` on a map. A map whose key is not a string is an array of
//! key/value records with `logicalType: map`, and a timestamp without zone is
//! `timestamp-micros` with `adjust-to-utc: false`. `apache_avro` drops those
//! properties, so the reader goes over the schema's JSON twice: [`normalised`]
//! before the parse and [`typed_fields`] after it.
//!
//! An Avro map is read as such an array too: its bytes are the same, and
//! `apache_avro` decodes a map into a hash map, which loses the order of the
//! entries that Spark shows.
//!
//! None of this applies to a plain Avro read.

use std::collections::HashMap;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BinaryViewArray, FixedSizeBinaryArray, MapArray};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field};
use serde_json::{Map, Value as J, json};

use super::corrupt_footer;
use super::decode::corrupt;
use crate::error::{FormatError, FormatResult, internal, unsupported};
use crate::schema_map::FIELD_ID_KEY;

/// The most schema nodes a file's schema may have once its named types are
/// written out: a few nested references can stand for billions.
const MAX_NODES: usize = 200_000;

/// The width of a uuid.
const UUID_WIDTH: i32 = 16;

/// Avro's primitive type names; any other string names a defined type.
const PRIMITIVES: &[&str] = &[
    "null", "boolean", "int", "long", "float", "double", "bytes", "string",
];

/// The schema `json` with every reference to a named type replaced by its
/// definition under a name of its own, with timestamps without zone as
/// Avro's `local-` logical types and with maps as arrays of key/value records.
///
/// Iceberg names a `fixed` type by its shape (`decimal_9_2`), so a second
/// column of the shape is a bare name, which has no Arrow type by itself.
///
/// # Errors
/// `FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER` for text that is not JSON;
/// `KRISHIV_UNSUPPORTED_FEATURE` for a recursive schema or one of more than
/// `MAX_NODES` nodes.
pub(super) fn normalised(json: &str) -> FormatResult<J> {
    let json: J = serde_json::from_str(json)
        .map_err(|e| corrupt_footer(format!("an unreadable avro.schema: {e}")))?;
    Inliner::default().schema(&json, "")
}

/// The state of one [`normalised`].
#[derive(Default)]
struct Inliner<'a> {
    /// The named types met so far, by full name, with the namespace around
    /// each.
    named: HashMap<String, (&'a J, String)>,
    /// The full names of the definitions being written out.
    open: Vec<String>,
    /// The nodes written, which also number the new names.
    nodes: usize,
}

impl<'a> Inliner<'a> {
    fn schema(&mut self, json: &'a J, space: &str) -> FormatResult<J> {
        self.nodes += 1;
        if self.nodes > MAX_NODES {
            return Err(FormatError::Other(unsupported(format!(
                "an Avro schema of more than {MAX_NODES} types"
            ))));
        }
        match json {
            J::String(name) => self.reference(name, space),
            J::Array(branches) => Ok(J::Array(
                branches
                    .iter()
                    .map(|b| self.schema(b, space))
                    .collect::<FormatResult<_>>()?,
            )),
            J::Object(o) => self.object(json, o, space),
            other => Ok(other.clone()),
        }
    }

    /// The type `name` in the namespace `space`.
    fn reference(&mut self, name: &str, space: &str) -> FormatResult<J> {
        let full = full_name(name, space);
        if PRIMITIVES.contains(&name) {
            return Ok(J::String(name.to_owned()));
        }
        if self.open.contains(&full) {
            return Err(FormatError::Other(unsupported(format!(
                "the recursive Avro schema {full} (recursive types are not supported)"
            ))));
        }
        match self.named.get(&full).cloned() {
            Some((definition, space)) => self.schema(definition, &space),
            None => Err(corrupt_footer(format!("the undefined Avro type {full}"))),
        }
    }

    fn object(&mut self, json: &'a J, o: &'a Map<String, J>, space: &str) -> FormatResult<J> {
        let kind = match o.get("type") {
            Some(J::String(kind)) => kind.as_str(),
            // `{"type": {...}}` is its inner schema.
            Some(inner) => return self.schema(inner, space),
            None => return Err(corrupt_footer("an Avro schema without a type")),
        };
        match kind {
            "record" | "error" | "enum" | "fixed" => self.definition(json, o, kind, space),
            "array" => {
                let mut out = o.clone();
                if let Some(schema) = o.get("items") {
                    out.insert("items".to_owned(), self.schema(schema, space)?);
                }
                Ok(J::Object(out))
            }
            "map" => {
                let Some(values) = o.get("values") else {
                    return Err(corrupt_footer("an Avro map without values"));
                };
                let name = format!("t{}", self.nodes);
                let mut key = json!({"name": "key", "type": "string"});
                let mut value = json!({"name": "value", "type": self.schema(values, space)?});
                for (field, id) in [(&mut key, "key-id"), (&mut value, "value-id")] {
                    if let Some(id) = o.get(id) {
                        field["field-id"] = id.clone();
                    }
                }
                Ok(json!({
                    "type": "array",
                    "items": {"type": "record", "name": name, "fields": [key, value]},
                    "logicalType": "map",
                }))
            }
            name if !PRIMITIVES.contains(&name) => self.reference(name, space),
            _ => {
                let mut out = o.clone();
                let without_zone = o.get("adjust-to-utc") == Some(&J::Bool(false));
                if let Some(J::String(logical)) = o.get("logicalType")
                    && without_zone
                    && logical.starts_with("timestamp-")
                {
                    out.insert("logicalType".to_owned(), format!("local-{logical}").into());
                }
                Ok(J::Object(out))
            }
        }
    }

    /// The named type `o`, renamed.
    fn definition(
        &mut self,
        json: &'a J,
        o: &'a Map<String, J>,
        kind: &str,
        space: &str,
    ) -> FormatResult<J> {
        let Some(name) = o.get("name").and_then(J::as_str) else {
            return Err(corrupt_footer(format!("an Avro {kind} without a name")));
        };
        let within = o.get("namespace").and_then(J::as_str).unwrap_or(space);
        let full = full_name(name, within);
        self.named.insert(full.clone(), (json, space.to_owned()));
        let inner = full.rsplit_once('.').map_or("", |(space, _)| space);
        let mut out = o.clone();
        out.remove("namespace");
        out.remove("aliases");
        out.insert("name".to_owned(), format!("t{}", self.nodes).into());
        if let Some(J::Array(fields)) = o.get("fields") {
            self.open.push(full.clone());
            let fields = fields
                .iter()
                .map(|f| {
                    let mut field = f.clone();
                    if let (Some(t), J::Object(out)) = (f.get("type"), &mut field) {
                        out.insert("type".to_owned(), self.schema(t, inner)?);
                    }
                    Ok(field)
                })
                .collect::<FormatResult<_>>()?;
            self.open.pop();
            out.insert("fields".to_owned(), J::Array(fields));
        }
        Ok(J::Object(out))
    }
}

/// `name` in the namespace `space`, unless it carries its own.
fn full_name(name: &str, space: &str) -> String {
    if name.contains('.') || space.is_empty() {
        name.to_owned()
    } else {
        format!("{space}.{name}")
    }
}

/// `fields`, the Arrow fields of the record `json` ([`normalised`]), with
/// their field ids, Iceberg's maps as maps and its uuids as 16 bytes.
///
/// # Errors
/// `FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER` for an id that is not an `int`
/// and for a map array whose items are not key/value records.
pub(super) fn typed_fields(fields: Vec<Field>, json: &J) -> FormatResult<Vec<Field>> {
    record_fields(fields.into_iter(), json)
}

fn record_fields(fields: impl Iterator<Item = Field>, record: &J) -> FormatResult<Vec<Field>> {
    let raw = record.get("fields").and_then(J::as_array);
    fields
        .enumerate()
        .map(|(i, f)| {
            let Some(raw) = raw.and_then(|r| r.get(i)) else {
                return Ok(f);
            };
            let f = match raw.get("type") {
                Some(t) => typed(f, t)?,
                None => f,
            };
            with_id(f, raw, "field-id")
        })
        .collect()
}

/// `field` with the id that `json` holds as `property`, if it holds one.
fn with_id(field: Field, json: &J, property: &str) -> FormatResult<Field> {
    let Some(id) = json.get(property) else {
        return Ok(field);
    };
    let id = id
        .as_i64()
        .and_then(|id| i32::try_from(id).ok())
        .ok_or_else(|| corrupt_footer(format!("the Avro {property} {id}")))?;
    let mut metadata = field.metadata().clone();
    metadata.insert(FIELD_ID_KEY.to_owned(), id.to_string());
    Ok(field.with_metadata(metadata))
}

/// `field`, the Arrow field of the schema `json`, with what lies in it typed.
fn typed(field: Field, json: &J) -> FormatResult<Field> {
    if let J::Array(branches) = json {
        // Iceberg writes unions only for optional values.
        let mut values = branches.iter().filter(|b| !is_null(b));
        return match (values.next(), values.next()) {
            (Some(b), None) => typed(field, b),
            _ => Ok(field),
        };
    }
    let logical = json.get("logicalType").and_then(J::as_str);
    let data_type = match (json.get("type").and_then(J::as_str), field.data_type()) {
        (Some("record"), DataType::Struct(fields)) => {
            DataType::Struct(record_fields(fields.iter().map(|f| f.as_ref().clone()), json)?.into())
        }
        (Some("array"), DataType::List(item)) => {
            let Some(items) = json.get("items") else {
                return Ok(field);
            };
            let item = typed(item.as_ref().clone(), items)?;
            if logical == Some("map") {
                map_of(item)?
            } else {
                DataType::List(with_id(item, json, "element-id")?.into())
            }
        }
        (Some("fixed"), _)
            if logical == Some("uuid")
                && json.get("size").and_then(J::as_i64) == Some(i64::from(UUID_WIDTH)) =>
        {
            DataType::FixedSizeBinary(UUID_WIDTH)
        }
        _ => return Ok(field),
    };
    Ok(field.with_data_type(data_type))
}

fn is_null(json: &J) -> bool {
    json.as_str()
        .or_else(|| json.get("type").and_then(J::as_str))
        == Some("null")
}

/// The map type of an array of the key/value records `item`.
fn map_of(item: Field) -> FormatResult<DataType> {
    match item.data_type() {
        DataType::Struct(kv) if kv.len() == 2 && !item.is_nullable() && !kv[0].is_nullable() => {
            Ok(DataType::Map(item.with_name("entries").into(), false))
        }
        _ => Err(corrupt_footer(
            "an Avro array marked as a map whose items are not key/value records",
        )),
    }
}

/// The finished byte column `bytes` of `field`: 16 bytes a value for a uuid.
///
/// # Errors
/// [`FormatError::Corrupt`] for a value of another length.
pub(super) fn finish_bytes(bytes: BinaryViewArray, field: &Field) -> FormatResult<ArrayRef> {
    let DataType::FixedSizeBinary(width) = field.data_type() else {
        return Ok(std::sync::Arc::new(bytes));
    };
    let fixed = FixedSizeBinaryArray::try_from_sparse_iter_with_size(bytes.iter(), *width)
        .map_err(|e| corrupt(format!("a fixed value of another length: {e}")))?;
    Ok(std::sync::Arc::new(fixed))
}

/// The map column of the type (`entries`, `sorted`) whose entries are the list
/// items `items`.
///
/// # Errors
/// [`FormatError::Corrupt`] if the entries hold a null; `INTERNAL_ERROR` for
/// items that are not a struct.
pub(super) fn finish_map(
    entries: &std::sync::Arc<Field>,
    items: &ArrayRef,
    offsets: OffsetBuffer<i32>,
    nulls: Option<NullBuffer>,
) -> FormatResult<ArrayRef> {
    let Some(items) = items.as_struct_opt() else {
        return Err(FormatError::Other(internal(format!(
            "map entries of the type {}",
            items.data_type()
        ))));
    };
    let map = MapArray::try_new(
        std::sync::Arc::clone(entries),
        offsets,
        items.clone(),
        nulls,
        false,
    )
    .map_err(|e| corrupt(format!("an invalid map: {e}")))?;
    Ok(std::sync::Arc::new(map))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn normal(j: &J) -> J {
        normalised(&j.to_string()).unwrap()
    }

    fn id(f: &Field) -> Option<&str> {
        f.metadata().get(FIELD_ID_KEY).map(String::as_str)
    }

    #[test]
    fn a_named_type_is_written_out_at_every_use() {
        let j = normal(
            &json!({"type": "record", "name": "r", "namespace": "n", "fields": [
                {"name": "a", "field-id": 1, "type": {"type": "fixed", "name": "f", "size": 4}},
                {"name": "b", "field-id": 2, "type": ["null", "f"]},
                {"name": "c", "field-id": 3, "type": "n.f"},
            ]}),
        );
        let types: Vec<&J> = [&j["fields"][0]["type"], &j["fields"][1]["type"][1]]
            .into_iter()
            .chain([&j["fields"][2]["type"]])
            .collect();
        assert!(types.iter().all(|t| t["type"] == "fixed" && t["size"] == 4));
        assert_ne!(types[0]["name"], types[1]["name"]);
        assert_ne!(types[1]["name"], types[2]["name"]);
        assert_eq!(j["fields"][1]["field-id"], 2);
    }

    #[test]
    fn a_map_is_an_array_of_entries() {
        let j = normal(&json!({"type": "map", "key-id": 4, "value-id": 5, "values":
            ["null", {"type": "map", "values": "int"}]}));
        assert_eq!(
            (&j["type"], &j["logicalType"]),
            (&json!("array"), &json!("map"))
        );
        let (key, value) = (&j["items"]["fields"][0], &j["items"]["fields"][1]);
        assert_eq!(
            key,
            &json!({"name": "key", "type": "string", "field-id": 4})
        );
        assert_eq!(value["field-id"], 5);
        let inner = &value["type"][1];
        assert_eq!(inner["logicalType"], "map");
        assert!(inner["items"]["fields"][0].get("field-id").is_none());
        assert_ne!(inner["items"]["name"], j["items"]["name"]);
        assert!(normalised(r#"{"type": "map"}"#).is_err());
    }

    #[test]
    fn a_timestamp_not_adjusted_to_utc_is_local() {
        let of = |utc: bool| {
            let t =
                json!({"type": "long", "logicalType": "timestamp-micros", "adjust-to-utc": utc});
            normal(&t)["logicalType"].clone()
        };
        assert_eq!(of(false), "local-timestamp-micros");
        assert_eq!(of(true), "timestamp-micros");
    }

    #[test]
    fn schemas_that_cannot_be_written_out_are_refused() {
        let recursive = json!({"type": "record", "name": "r", "fields": [
            {"name": "next", "type": ["null", "r"]}]});
        let e = normalised(&recursive.to_string()).unwrap_err();
        assert!(format!("{e:?}").contains("recursive"), "{e:?}");
        let e = normalised("\"nowhere\"").unwrap_err();
        assert!(format!("{e:?}").contains("undefined"), "{e:?}");
        assert!(normalised("{").is_err());
        // Each record holds the one before it twice: 2^40 nodes from 40 records.
        let mut fields = vec![json!({"name": "f0", "type":
            {"type": "record", "name": "r0", "fields": [{"name": "x", "type": "int"}]}})];
        for i in 1..40 {
            let before = format!("r{}", i - 1);
            fields.push(json!({"name": format!("f{i}"), "type": {"type": "record",
                "name": format!("r{i}"), "fields": [
                    {"name": "x", "type": before}, {"name": "y", "type": before}]}}));
        }
        let bomb = json!({"type": "record", "name": "top", "fields": fields});
        let e = normalised(&bomb.to_string()).unwrap_err();
        assert!(format!("{e:?}").contains("200000"), "{e:?}");
    }

    #[test]
    fn ids_maps_and_uuids_reach_the_arrow_fields() {
        let entry = Field::new(
            "item",
            DataType::Struct(
                vec![
                    Field::new("key", DataType::Int32, false),
                    Field::new("value", DataType::Utf8, true),
                ]
                .into(),
            ),
            false,
        );
        let fields = vec![
            Field::new("m", DataType::List(entry.into()), true),
            Field::new("u", DataType::BinaryView, true),
            Field::new("l", DataType::new_list(DataType::Int32, true), false),
        ];
        let json = json!({"type": "record", "name": "r", "fields": [
            {"name": "m", "field-id": 1, "type": ["null", {"type": "array", "logicalType": "map",
                "items": {"type": "record", "name": "kv", "fields": [
                    {"name": "key", "type": "int", "field-id": 5},
                    {"name": "value", "type": ["null", "string"], "field-id": 6}]}}]},
            {"name": "u", "field-id": 2, "type": ["null",
                {"type": "fixed", "name": "uuid_fixed", "size": 16, "logicalType": "uuid"}]},
            {"name": "l", "field-id": 3, "type":
                {"type": "array", "items": ["null", "int"], "element-id": 7}},
        ]});
        let got = typed_fields(fields, &json).unwrap();
        assert_eq!(
            got.iter().map(id).collect::<Vec<_>>(),
            [Some("1"), Some("2"), Some("3")]
        );
        let DataType::Map(entries, false) = got[0].data_type() else {
            panic!("{:?}", got[0])
        };
        let DataType::Struct(kv) = entries.data_type() else {
            panic!("{entries:?}")
        };
        assert_eq!((id(&kv[0]), id(&kv[1])), (Some("5"), Some("6")));
        assert_eq!(got[1].data_type(), &DataType::FixedSizeBinary(16));
        let DataType::List(item) = got[2].data_type() else {
            panic!("{:?}", got[2])
        };
        assert_eq!(id(item), Some("7"));
    }

    #[test]
    fn a_bad_id_and_a_bad_map_are_corrupt() {
        let int = || vec![Field::new("a", DataType::Int32, false)];
        let json = json!({"fields": [{"name": "a", "type": "int", "field-id": "one"}]});
        assert!(typed_fields(int(), &json).is_err());
        let list = vec![Field::new(
            "a",
            DataType::new_list(DataType::Int32, false),
            false,
        )];
        let json = json!({"fields": [{"name": "a", "field-id": 1, "type":
            {"type": "array", "items": "int", "logicalType": "map"}}]});
        assert!(typed_fields(list, &json).is_err());
    }
}
