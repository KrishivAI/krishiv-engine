// SPDX-License-Identifier: Apache-2.0
//! The `metaData` of an MV full refresh that puts the table back to Q (design
//! `0.4-M3-lake-mvs.md` §2.4, §2.5, §3.1): the head's metadata (id, name, description, format,
//! partition columns, created time and its other properties kept) with Q's schema and §2.4's
//! properties.
//!
//! Q's schema is written nullable at every level (§2.4, r11 F1), with the head's column
//! comments carried by path (§2.5; delta-spark's `overwriteSchema` drops them). Under column
//! mapping (`delta.columnMapping.mode` `name` or `id`) a field keeps its
//! `delta.columnMapping.id` and `physicalName` when the head has a field at the same path
//! (names compared case-insensitively) whose type is equal to Q's apart from nullability and
//! field metadata; any other field gets the next id after `delta.columnMapping.maxColumnId`
//! and a new `col-<uuid>` physical name. A struct whose type changed gets a new id while its
//! unchanged children keep theirs. `maxColumnId` only grows. This is delta-spark 4.4.1's
//! `DeltaColumnMapping.assignColumnIdAndPhysicalName` with `overwriteSchema` (new ids are numbered
//! in field order, a parent before its children).

use serde_json::{Map, Value};

use super::sink::shape;

/// The properties §2.4 puts on every MV table, with their values.
pub(crate) const MV_PROPERTIES: [(&str, &str); 3] = [
    ("delta.enableDeletionVectors", "true"),
    ("delta.enableChangeDataFeed", "false"),
    ("delta.appendOnly", "false"),
];

/// `delta.setTransactionRetentionDuration`, which carries Krishiv's computed retention.
pub(crate) const RETENTION: &str = "delta.setTransactionRetentionDuration";

const MODE: &str = "delta.columnMapping.mode";
const MAX_ID: &str = "delta.columnMapping.maxColumnId";
const ID: &str = "delta.columnMapping.id";
const PHYSICAL: &str = "delta.columnMapping.physicalName";
const COMMENT: &str = "comment";

/// The new `metaData` action body: `head` (the head's `metaData` body, the kernel's
/// `Metadata` serialized) with Q's schema `q` (a Delta struct type as JSON), §2.4's
/// properties and, when given, `retention` (Delta's interval text, `interval 14 days`).
/// `new_physical` names a new physical column (`col-<uuid>`).
pub(crate) fn revert_metadata(
    head: &Value,
    q: &Value,
    retention: Option<&str>,
    new_physical: &mut dyn FnMut() -> String,
) -> Result<Value, String> {
    let mut out = head.clone();
    let config = out
        .get("configuration")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mapped = matches!(
        config.get(MODE).and_then(Value::as_str),
        Some("name" | "id")
    );
    let head_schema = head
        .get("schemaString")
        .and_then(Value::as_str)
        .and_then(|s| serde_json::from_str::<Value>(s).ok())
        .unwrap_or(Value::Null);
    let mut ids = Ids {
        mapped,
        max: config
            .get(MAX_ID)
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0),
        overflow: false,
        new_physical,
    };
    let schema = revert_type(Some(&head_schema), q, &mut ids);
    if ids.overflow {
        return Err(format!(
            "`{MAX_ID}` is {}: no column id is left for a new column",
            ids.max
        ));
    }
    let mut config = config;
    for (k, v) in MV_PROPERTIES {
        config.insert(k.to_owned(), Value::String(v.to_owned()));
    }
    if let Some(r) = retention {
        config.insert(RETENTION.to_owned(), Value::String(r.to_owned()));
    }
    if mapped {
        config.insert(MAX_ID.to_owned(), Value::String(ids.max.to_string()));
    }
    // A column Q spells in another case is a field under Q's name: the partition list
    // follows it, or the table cannot be reopened (`partition column K is not in the schema`).
    let field_names: Vec<&str> = schema
        .get("fields")
        .and_then(Value::as_array)
        .map(|fs| {
            fs.iter()
                .filter_map(|f| f.get("name").and_then(Value::as_str))
                .collect()
        })
        .unwrap_or_default();
    let partitions: Option<Vec<Value>> =
        out.get("partitionColumns")
            .and_then(Value::as_array)
            .map(|cols| {
                cols.iter()
                    .map(|c| {
                        let name = c.as_str().unwrap_or_default();
                        field_names
                            .iter()
                            .find(|n| n.eq_ignore_ascii_case(name))
                            .map_or_else(|| c.clone(), |n| Value::String((*n).to_owned()))
                    })
                    .collect()
            });
    if let Value::Object(m) = &mut out {
        if let Some(p) = partitions {
            m.insert("partitionColumns".to_owned(), Value::Array(p));
        }
        m.insert("schemaString".to_owned(), Value::String(schema.to_string()));
        m.insert("configuration".to_owned(), Value::Object(config));
    }
    Ok(out)
}

struct Ids<'a> {
    mapped: bool,
    max: i64,
    /// A new column needed an id past `i64::MAX`.
    overflow: bool,
    new_physical: &'a mut dyn FnMut() -> String,
}

/// Q's type `q` with nullability set and the head's metadata (`head`, the type at the same
/// path, if any) carried as the module says.
fn revert_type(head: Option<&Value>, q: &Value, ids: &mut Ids<'_>) -> Value {
    let kind = q.get("type").and_then(Value::as_str);
    let head_kind = head.and_then(|h| h.get("type")).and_then(Value::as_str);
    let same_kind = head_kind.is_some() && head_kind == kind;
    match kind {
        Some("struct") => {
            let head_fields = head
                .filter(|_| same_kind)
                .and_then(|h| h.get("fields"))
                .and_then(Value::as_array);
            let fields = q
                .get("fields")
                .and_then(Value::as_array)
                .map(|fs| {
                    fs.iter()
                        .map(|f| revert_field(head_fields, f, ids))
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            serde_json::json!({ "type": "struct", "fields": fields })
        }
        Some("array") => {
            let element = q.get("elementType").cloned().unwrap_or(Value::Null);
            let head_element = head
                .filter(|_| same_kind)
                .and_then(|h| h.get("elementType"));
            serde_json::json!({
                "type": "array",
                "elementType": revert_type(head_element, &element, ids),
                "containsNull": true,
            })
        }
        Some("map") => {
            let at = |k: &str| head.filter(|_| same_kind).and_then(|h| h.get(k));
            let key = q.get("keyType").cloned().unwrap_or(Value::Null);
            let value = q.get("valueType").cloned().unwrap_or(Value::Null);
            serde_json::json!({
                "type": "map",
                "keyType": revert_type(at("keyType"), &key, ids),
                "valueType": revert_type(at("valueType"), &value, ids),
                "valueContainsNull": true,
            })
        }
        // A primitive type (a JSON string) as Q has it.
        _ => q.clone(),
    }
}

/// One field of Q with the head's field of the same name (case-insensitive) as the module says.
/// `v` with every field name lower-cased: field paths match case-insensitively, so a nested field
/// whose name changes only in case is the same field (Q's spelling is still what is emitted).
fn folded(v: &Value) -> Value {
    match v {
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| match (k.as_str(), v) {
                    ("name", Value::String(n)) => (k.clone(), Value::String(n.to_lowercase())),
                    _ => (k.clone(), folded(v)),
                })
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(folded).collect()),
        other => other.clone(),
    }
}

fn revert_field(head_fields: Option<&Vec<Value>>, q: &Value, ids: &mut Ids<'_>) -> Value {
    let name = q.get("name").and_then(Value::as_str).unwrap_or_default();
    let head = head_fields.and_then(|fs| {
        fs.iter().find(|f| {
            f.get("name")
                .and_then(Value::as_str)
                .is_some_and(|n| n.eq_ignore_ascii_case(name))
        })
    });
    let q_type = q.get("type").cloned().unwrap_or(Value::Null);
    let head_type = head.and_then(|h| h.get("type"));
    let head_meta = head
        .and_then(|h| h.get("metadata"))
        .and_then(Value::as_object);
    // §2.5: a column that keeps its name and type keeps its comment (and, mapped, its id).
    let kept = head_type.is_some_and(|t| folded(&shape(t)) == folded(&shape(&q_type)));
    let mut metadata = Map::new();
    if let Some(c) = head_meta.and_then(|m| m.get(COMMENT)).filter(|_| kept) {
        metadata.insert(COMMENT.to_owned(), c.clone());
    }
    if ids.mapped {
        let old = head_meta.and_then(|m| Some((m.get(ID)?.clone(), m.get(PHYSICAL)?.clone())));
        match old.filter(|_| kept) {
            Some((id, physical)) => {
                metadata.insert(ID.to_owned(), id);
                metadata.insert(PHYSICAL.to_owned(), physical);
            }
            None => {
                match ids.max.checked_add(1) {
                    Some(m) => ids.max = m,
                    None => ids.overflow = true,
                }
                metadata.insert(ID.to_owned(), Value::from(ids.max));
                metadata.insert(PHYSICAL.to_owned(), Value::String((ids.new_physical)()));
            }
        }
    }
    let ty = revert_type(head_type, &q_type, ids);
    serde_json::json!({
        "name": name,
        "type": ty,
        "nullable": true,
        "metadata": metadata,
    })
}
