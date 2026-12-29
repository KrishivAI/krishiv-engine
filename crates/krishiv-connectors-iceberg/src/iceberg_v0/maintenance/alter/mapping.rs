// SPDX-License-Identifier: Apache-2.0
//! Keeps `schema.name-mapping.default` in step with a column change, and prints it as Iceberg does.

use std::collections::HashMap;
use std::fmt::Write as _;

use super::super::super::types::parse_name_mapping;

/// The key of the table property that holds the name mapping.
pub(super) const NAME_MAPPING: &str = "schema.name-mapping.default";

/// One entry of a name mapping.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Mapped {
    /// The field id; an entry may have none.
    pub(super) id: Option<i32>,
    /// The names that read as this field.
    pub(super) names: Vec<String>,
    /// The entries of the fields inside this one.
    pub(super) fields: Option<Vec<Mapped>>,
}

/// What a statement did to the columns, as the mapping needs it.
#[derive(Debug, Default)]
pub(super) struct MappingEdits {
    /// The present name of each field that was renamed or otherwise updated.
    pub(super) updated: HashMap<i32, String>,
    /// The fields added under each parent; `None` is the top level. No edit is of a field inside one of these: a
    /// statement does not reach into a column it adds itself.
    pub(super) added: HashMap<Option<i32>, Vec<Mapped>>,
}

/// The mapping `text` after `edits`, or `None` when `text` is not a valid mapping (Iceberg leaves that one as it is).
pub(super) fn update(text: &str, edits: &MappingEdits) -> Option<String> {
    parse_name_mapping(text).ok()?;
    let root = entries(&serde_json::from_str(text).ok()?)?;
    let root = append(Some(level(root, edits)), None, edits).unwrap_or_default();
    let mut out = String::new();
    print_entries(&mut out, &root, 0);
    Some(out)
}

fn entries(value: &serde_json::Value) -> Option<Vec<Mapped>> {
    value.as_array()?.iter().map(entry).collect()
}

fn entry(value: &serde_json::Value) -> Option<Mapped> {
    let id = match value.get("field-id") {
        None | Some(serde_json::Value::Null) => None,
        Some(v) => Some(i32::try_from(v.as_i64()?).ok()?),
    };
    let mut names: Vec<String> = Vec::new();
    for name in value
        .get("names")
        .and_then(|n| n.as_array())
        .into_iter()
        .flatten()
    {
        let name = name.as_str()?;
        if !names.iter().any(|n| n == name) {
            names.push(name.to_owned());
        }
    }
    let fields = match value.get("fields") {
        None | Some(serde_json::Value::Null) => None,
        Some(v) => Some(entries(v)?),
    };
    Some(Mapped { id, names, fields })
}

/// Applies the edits to the entries of one level and of the levels inside it.
fn level(fields: Vec<Mapped>, edits: &MappingEdits) -> Vec<Mapped> {
    let fields: Vec<Mapped> = fields
        .into_iter()
        .map(|field| {
            let update = field.id.and_then(|id| edits.updated.get(&id));
            let inside = field.fields.map(|f| level(f, edits));
            Mapped {
                id: field.id,
                names: java_set_order(field.names, update),
                fields: match field.id {
                    Some(id) => append(inside, Some(id), edits),
                    None => inside,
                },
            }
        })
        .collect();
    let taken: Vec<(String, i32)> = fields
        .iter()
        .filter_map(|f| f.id)
        .filter_map(|id| edits.updated.get(&id).map(|name| (name.clone(), id)))
        .collect();
    release(fields, &taken)
}

/// Adds the new fields of `parent` after its present entries.
fn append(
    present: Option<Vec<Mapped>>,
    parent: Option<i32>,
    edits: &MappingEdits,
) -> Option<Vec<Mapped>> {
    let Some(added) = edits.added.get(&parent).filter(|a| !a.is_empty()) else {
        return present;
    };
    let taken: Vec<(String, i32)> = added
        .iter()
        .filter_map(|a| Some((a.names.first()?.clone(), a.id?)))
        .collect();
    let mut fields = release(present.unwrap_or_default(), &taken);
    fields.extend(added.iter().cloned());
    Some(fields)
}

/// Removes each taken name from every entry but the one that took it.
fn release(mut fields: Vec<Mapped>, taken: &[(String, i32)]) -> Vec<Mapped> {
    for field in &mut fields {
        let id = field.id;
        field
            .names
            .retain(|name| !taken.iter().any(|(t, by)| t == name && Some(*by) != id));
    }
    fields
}

/// The order in which a Java `HashSet` made from `names`, with `extra` added, gives its elements back.
///
/// Iceberg passes the names of every entry through such a set, so the order is part of the property's text.
fn java_set_order(mut names: Vec<String>, extra: Option<&String>) -> Vec<String> {
    let mut buckets = (names.len() * 4 / 3 + 1).max(16).next_power_of_two();
    if let Some(extra) = extra
        && !names.contains(extra)
    {
        names.push(extra.clone());
    }
    if names.len() > buckets / 4 * 3 {
        buckets *= 2;
    }
    let mask = u32::try_from(buckets - 1).unwrap_or(u32::MAX);
    // Stable: names of one bucket keep the order in which they went in.
    names.sort_by_key(|name| {
        let hash = name.encode_utf16().fold(0_u32, |h, unit| {
            h.wrapping_mul(31).wrapping_add(u32::from(unit))
        });
        (hash ^ (hash >> 16)) & mask
    });
    names
}

/// Prints entries as Jackson's default pretty printer does: arrays inline, objects two spaces deeper per object.
fn print_entries(out: &mut String, fields: &[Mapped], depth: usize) {
    if fields.is_empty() {
        out.push_str("[ ]");
        return;
    }
    out.push_str("[ ");
    for (i, field) in fields.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        print_entry(out, field, depth + 1);
    }
    out.push_str(" ]");
}

fn print_entry(out: &mut String, field: &Mapped, depth: usize) {
    let indent = "  ".repeat(depth);
    out.push_str("{\n");
    if let Some(id) = field.id {
        // Writing to a `String` does not fail.
        let _ = writeln!(out, "{indent}\"field-id\" : {id},");
    }
    let names: Vec<String> = field
        .names
        .iter()
        .map(|n| serde_json::Value::String(n.clone()).to_string())
        .collect();
    let names = if names.is_empty() {
        "[ ]".to_owned()
    } else {
        format!("[ {} ]", names.join(", "))
    };
    let _ = write!(out, "{indent}\"names\" : {names}");
    if let Some(fields) = &field.fields {
        let _ = write!(out, ",\n{indent}\"fields\" : ");
        print_entries(out, fields, depth);
    }
    let _ = write!(out, "\n{}}}", "  ".repeat(depth - 1));
}
