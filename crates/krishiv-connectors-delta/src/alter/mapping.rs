// SPDX-License-Identifier: Apache-2.0
//! The statements that need column mapping (D4, DF-6): `SET TBLPROPERTIES` of the mapping mode,
//! `RENAME COLUMN` and `DROP COLUMN`. The oracle is
//! `tests/fixtures/delta-4.4.1/SCHEMA-EVOLUTION.json`.

use std::collections::BTreeMap;

use delta_kernel::schema::{DataType, StructType};
use delta_kernel::table_features::ColumnMappingMode;
use krishiv_common::error::{
    DeltaDropColumnOnSingleFieldSchema, DeltaUnsupportedColumnMappingModeChange,
    DeltaUnsupportedDropColumn, DeltaUnsupportedDropPartitionColumn, DeltaUnsupportedRenameColumn,
    FieldAlreadyExists, KrishivError, UnsupportedFeatureTableOperation,
};
use krishiv_common::names::quote_parts;
use serde_json::{Map, Value};

use super::declared::edit_nested;
use super::tree::{Failure, Fld, Hop, Ty, find, locate, same, sql_fields, struct_at};
use super::{AlterRequest, Plan, finish, history_name, unresolved};
use crate::commit::actions::COLUMN_MAPPING_ADVICE;
use crate::commit::column_mapping::{self, MODE_KEY};
use crate::commit::protocol::{Protocol, close};

/// The properties of `SET TBLPROPERTIES` this module takes.
const MIN_READER: &str = "delta.minReaderVersion";
const MIN_WRITER: &str = "delta.minWriterVersion";

fn refused(request: &AlterRequest, what: &str) -> KrishivError {
    UnsupportedFeatureTableOperation {
        table_name: request.table.clone(),
        operation: what.to_owned(),
    }
    .into()
}

/// `RENAME COLUMN path TO to`.
pub(super) fn rename(
    request: &AlterRequest,
    fields: &mut Vec<Fld>,
    partition_columns: &[String],
    mapped: bool,
    path: &[String],
    to: &str,
) -> Result<Plan, KrishivError> {
    if !mapped {
        return Err(DeltaUnsupportedRenameColumn {
            advice: COLUMN_MAPPING_ADVICE.to_owned(),
        }
        .into());
    }
    let cs = request.case_sensitive;
    let located = match locate(fields, path, cs) {
        Ok(l) => l,
        Err(Failure::Missing(i) | Failure::NotStruct(i)) => {
            return Err(unresolved(fields, &path[..=i]));
        }
    };
    let Some((Hop::Field(at), parent_hops)) = located.hops.split_last().map(|(l, p)| (*l, p))
    else {
        return Err(refused(request, "RENAME COLUMN of this path"));
    };
    if !matches!(located.hops.last(), Some(Hop::Field(_))) {
        return Err(refused(request, "RENAME COLUMN of this path"));
    }
    let snapshot_text = format!("\"STRUCT<{}>\"", sql_fields(fields));
    let parent_names = &located.names[..located.names.len() - 1];
    let Some(siblings) = struct_at(fields, parent_hops) else {
        return Err(refused(request, "RENAME COLUMN of this path"));
    };
    // Spark's rename check includes the column itself: `nm TO NM` is a clash.
    if find(siblings, to, cs).is_some() {
        let mut name = parent_names.to_vec();
        name.push(to.to_owned());
        return Err(FieldAlreadyExists {
            op: "rename".to_owned(),
            field_names: quote_parts(&name),
            r#struct: snapshot_text,
        }
        .into());
    }
    let old = siblings[at].name.clone();
    siblings[at].name = to.to_owned();
    edit_nested(fields, &located.hops, Some(to));
    let partitions = (parent_hops.is_empty()).then(|| {
        partition_columns
            .iter()
            .map(|p| {
                if same(p, &old, cs) {
                    to.to_owned()
                } else {
                    p.clone()
                }
            })
            .collect()
    });
    let mut new_path = parent_names.to_vec();
    new_path.push(to.to_owned());
    let mut parameters = Map::new();
    parameters.insert(
        "oldColumnPath".to_owned(),
        Value::from(history_name(&located.names)),
    );
    parameters.insert(
        "newColumnPath".to_owned(),
        Value::from(history_name(&new_path)),
    );
    let mut plan = finish("RENAME COLUMN", parameters, fields, &request.table)?;
    plan.partition_columns = partitions;
    Ok(plan)
}

/// `DROP COLUMN [IF EXISTS] paths`, applied one after the other.
pub(super) fn drop_columns(
    request: &AlterRequest,
    fields: &mut Vec<Fld>,
    partition_columns: &[String],
    mapped: bool,
    columns: &[Vec<String>],
    if_exists: bool,
) -> Result<Plan, KrishivError> {
    if !mapped {
        return Err(DeltaUnsupportedDropColumn {
            advice: COLUMN_MAPPING_ADVICE.to_owned(),
        }
        .into());
    }
    let cs = request.case_sensitive;
    let mut dropped: Vec<String> = Vec::new();
    for path in columns {
        let located = match locate(fields, path, cs) {
            Ok(l) => l,
            Err(Failure::Missing(i) | Failure::NotStruct(i)) => {
                if if_exists {
                    continue;
                }
                return Err(unresolved(fields, &path[..=i]));
            }
        };
        let Some(Hop::Field(at)) = located.hops.last().copied() else {
            return Err(refused(request, "DROP COLUMN of this path"));
        };
        let parent_hops = &located.hops[..located.hops.len() - 1];
        let Some(siblings) = struct_at(fields, parent_hops) else {
            return Err(refused(request, "DROP COLUMN of this path"));
        };
        if siblings.len() == 1 {
            return Err(DeltaDropColumnOnSingleFieldSchema {
                schema: tree_string(siblings),
            }
            .into());
        }
        if parent_hops.is_empty()
            && partition_columns
                .iter()
                .any(|p| same(p, &siblings[at].name, cs))
        {
            return Err(DeltaUnsupportedDropPartitionColumn {
                column_list: siblings[at].name.clone(),
            }
            .into());
        }
        siblings.remove(at);
        edit_nested(fields, &located.hops, None);
        dropped.push(history_name(&located.names));
    }
    let mut parameters = Map::new();
    let list = serde_json::to_string(&dropped).unwrap_or_default();
    parameters.insert("columns".to_owned(), Value::from(list));
    if dropped.is_empty() {
        return Ok(Plan::nothing());
    }
    finish("DROP COLUMNS", parameters, fields, &request.table)
}

/// Spark's `StructType.treeString` of `fields`.
fn tree_string(fields: &[Fld]) -> String {
    let mut out = String::from("root\n");
    tree_fields(fields, 1, &mut out);
    out
}

fn tree_fields(fields: &[Fld], depth: usize, out: &mut String) {
    for f in fields {
        let suffix = format!(" (nullable = {})", f.nullable);
        tree_line(&f.name, &f.ty, &suffix, depth, out);
    }
}

/// One line of the tree and the lines under it. `suffix` differs by what holds the type: a struct
/// field, an array element, a map key (none) or a map value.
fn tree_line(name: &str, ty: &Ty, suffix: &str, depth: usize, out: &mut String) {
    let prefix = " |   ".repeat(depth - 1) + " |-- ";
    let type_text = match ty {
        Ty::Leaf(t) => leaf_name(t),
        Ty::Struct(_) => "struct".to_owned(),
        Ty::Array(..) => "array".to_owned(),
        Ty::Map(..) => "map".to_owned(),
    };
    out.push_str(&format!("{prefix}{name}: {type_text}{suffix}\n"));
    match ty {
        Ty::Struct(fs) => tree_fields(fs, depth + 1, out),
        Ty::Array(e, contains_null) => {
            let suffix = format!(" (containsNull = {contains_null})");
            tree_line("element", e, &suffix, depth + 1, out);
        }
        Ty::Map(k, v, contains_null) => {
            tree_line("key", k, "", depth + 1, out);
            let suffix = format!(" (valueContainsNull = {contains_null})");
            tree_line("value", v, &suffix, depth + 1, out);
        }
        Ty::Leaf(_) => {}
    }
}

/// Spark's `DataType.typeName` of a leaf (the kernel's JSON names agree).
fn leaf_name(t: &DataType) -> String {
    match serde_json::to_value(t) {
        Ok(Value::String(s)) => s,
        _ => "variant".to_owned(),
    }
}

/// `SET TBLPROPERTIES (..)` of the column mapping mode (and the protocol versions beside it).
pub(super) fn set_properties(
    request: &AlterRequest,
    snapshot: &delta_kernel::Snapshot,
    properties: &[(String, String)],
) -> Result<Plan, KrishivError> {
    let props: BTreeMap<&str, &str> = properties
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    if props
        .keys()
        .any(|k| !matches!(*k, MODE_KEY | MIN_READER | MIN_WRITER))
    {
        return Err(refused(request, "ALTER TABLE"));
    }
    let Some(new_mode) = props.get(MODE_KEY).copied() else {
        return Err(refused(
            request,
            "ALTER TABLE ... SET TBLPROPERTIES of a protocol version alone",
        ));
    };
    let old = snapshot.table_configuration().column_mapping_mode();
    let old_name = match old {
        ColumnMappingMode::None => "none",
        ColumnMappingMode::Name => "name",
        ColumnMappingMode::Id => "id",
    };
    match (old, new_mode) {
        (ColumnMappingMode::None, "name") => {}
        (ColumnMappingMode::Name | ColumnMappingMode::Id, "id" | "name" | "none")
        | (ColumnMappingMode::None, "id") => {
            if old_name == new_mode {
                return Err(refused(
                    request,
                    "ALTER TABLE ... SET TBLPROPERTIES of the column mapping mode it already has",
                ));
            }
            if new_mode == "none" {
                return Err(refused(
                    request,
                    "ALTER TABLE ... SET TBLPROPERTIES ('delta.columnMapping.mode' = 'none') (removing column mapping)",
                ));
            }
            return Err(DeltaUnsupportedColumnMappingModeChange {
                old_mode: old_name.to_owned(),
                new_mode: new_mode.to_owned(),
            }
            .into());
        }
        _ => {
            return Err(refused(
                request,
                "ALTER TABLE ... SET TBLPROPERTIES of an unknown column mapping mode",
            ));
        }
    }
    let tc = snapshot.table_configuration();
    let mut configuration = tc.metadata().configuration().clone();
    configuration.insert(MODE_KEY.to_owned(), "name".to_owned());
    let schema = column_mapping::enable_on_existing(
        StructType::try_new(snapshot.schema().fields().cloned())
            .map_err(|e| crate::error::from_kernel(&e, &request.table))?,
        &mut configuration,
    )
    .map_err(|e| refused(request, &format!("ALTER TABLE: {e}")))?;
    let read = Protocol::of_snapshot(snapshot);
    let protocol = protocol_for(request, &read, &props)?;
    let mut parameters = Map::new();
    let text = serde_json::to_string(&props).unwrap_or_default();
    parameters.insert("properties".to_owned(), Value::from(text));
    Ok(Plan {
        operation: "SET TBLPROPERTIES",
        parameters,
        description: None,
        schema: Some(schema),
        configuration: Some(configuration),
        protocol,
        partition_columns: None,
        skip: false,
        property: None,
    })
}

/// The protocol that column mapping needs, with the versions the statement set (`Some` when the
/// protocol changes).
fn protocol_for(
    request: &AlterRequest,
    read: &Protocol,
    props: &BTreeMap<&str, &str>,
) -> Result<Option<Value>, KrishivError> {
    let version = |key: &str| -> Result<Option<i32>, KrishivError> {
        props
            .get(key)
            .map(|v| {
                v.parse::<i32>().map_err(|_| {
                    refused(request, "ALTER TABLE: a protocol version that is no number")
                })
            })
            .transpose()
    };
    match (version(MIN_READER)?, version(MIN_WRITER)?) {
        // A table on table features is never moved back to a legacy version. A legacy table
        // asking for (2, 5), the column mapping versions, is upgraded to table features too: they
        // carry its implied features, and writer version 5 is one this engine cannot write.
        (requested_reader, requested_writer)
            if (read.writer >= 7 && requested_reader.is_some() == requested_writer.is_some())
                || (read.writer < 7
                    && (requested_reader, requested_writer) == (Some(2), Some(5))) =>
        {
            let closed = close(read, &["columnMapping".to_owned()], &[])
                .map_err(|m| refused(request, &format!("ALTER TABLE: {m}")))?;
            Ok(closed.map(|p| p.to_action()["protocol"].clone()))
        }
        _ => Err(refused(
            request,
            "ALTER TABLE ... SET TBLPROPERTIES of protocol versions other than (2, 5)",
        )),
    }
}
