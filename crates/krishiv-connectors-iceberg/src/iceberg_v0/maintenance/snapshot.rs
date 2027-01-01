// SPDX-License-Identifier: Apache-2.0
//! The `snapshot` procedure as Iceberg 1.12.0's `SnapshotTableProcedure`: a new Iceberg table over the files of a
//! session catalog table, which stays as it is. No file is copied, and `gc.enabled=false` keeps the new table from
//! deleting one it does not own.
//!
//! The table is staged ([`ProcedureTables::stage_table`]): it and its files appear in one commit, so a call that
//! fails leaves no table behind. Deliberate differences from Java, all towards refusal: a `location` that spells the
//! source's folder another way (`file:/a`, `file:///a/`, `s3a://`) is the overlap Java refuses only for equal text,
//! and a view and a destination in another catalog get a text of their own.
//!
//! Goldens: `tests/fixtures/iceberg-1.12.0/snapshot-migrate/`.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::TableColumn;
use krishiv_plan::procedure::{AbsentSource, ProcedureContext, ProcedureSource, ProcedureValue};
use krishiv_types::DataType;

use super::super::sink::io_clock;
use super::ProcedureTables;
use super::add_files::name_mapping::mapping_json;
use super::add_files::{self, NAME_MAPPING, Request, SourceTable, Target, argument, identifier};
use super::paths::{Equivalences, FileIdentity};

/// The session catalog's name, where every source table is.
const SESSION_CATALOG: &str = "spark_catalog";

/// The source's properties a snapshot does not take over: they describe the source's own storage.
const NOT_COPIED: [&str; 8] = [
    "path",
    "transient_lastDdlTime",
    "serialization.format",
    "location",
    "write.metadata.path",
    "write.folder-storage.path",
    "write.object-storage.path",
    "write.data.path",
];

/// The table a catalog stages for `snapshot` and `migrate`.
///
/// The catalog adds what it gives every new table (`write.parquet.compression-codec=zstd` unless set) and takes
/// `format-version` out of the properties, where it always is.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct NewTable {
    /// Where the table goes; `None` lets the catalog choose.
    pub location: Option<String>,
    /// The columns, all nullable. Field ids go to a struct's fields first and then into each field's type, from 1,
    /// as Java's `TypeUtil.assignFreshIds` gives them.
    pub columns: Vec<TableColumn>,
    /// The columns' comments, by column name.
    pub column_comments: BTreeMap<String, String>,
    /// The columns whose identities partition the table, in order.
    pub partition_columns: Vec<String>,
    /// The table properties.
    pub properties: BTreeMap<String, String>,
}

/// The location a call gives the new table: `location`, or the `location` key of `properties`.
pub(super) fn location(args: &[ProcedureValue]) -> Option<String> {
    if let Some(ProcedureValue::String(l)) = args.get(2) {
        return Some(l.clone());
    }
    call_properties(args)
        .iter()
        .rev()
        .find(|(k, _)| k == "location")
        .map(|(_, v)| v.clone())
}

fn call_properties(args: &[ProcedureValue]) -> &[(String, String)] {
    string_map(args.get(3))
}

/// A map argument; empty for one that is not given.
pub(super) fn string_map(arg: Option<&ProcedureValue>) -> &[(String, String)] {
    match arg {
        Some(ProcedureValue::StringMap(m)) => m,
        _ => &[],
    }
}

/// The `parallelism` argument, 1 when it is not given.
pub(super) fn parallelism(arg: Option<&ProcedureValue>) -> Result<usize, KrishivError> {
    match arg {
        Some(ProcedureValue::Long(n)) => usize::try_from(*n)
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| argument("Parallelism should be larger than 0")),
        _ => Ok(1),
    }
}

/// A table name argument; an empty one is refused.
pub(super) fn table_argument<'a>(
    args: &'a [ProcedureValue],
    at: usize,
    name: &str,
) -> Result<&'a str, KrishivError> {
    match args.get(at) {
        Some(ProcedureValue::String(t)) if !t.is_empty() => Ok(t),
        _ => Err(argument(format!(
            "Cannot handle an empty identifier for argument {name}"
        ))),
    }
}

/// Runs the procedure; the number of files the new table starts with.
pub(super) async fn run(
    tables: &dyn ProcedureTables,
    ctx: &ProcedureContext,
    args: &[ProcedureValue],
) -> Result<i64, KrishivError> {
    let source_name = table_argument(args, 0, "source_table")?;
    let table = table_argument(args, 1, "table")?;
    let source = checked_source(ctx, source_name, "snapshot")?;
    check_destination(ctx, table, source)?;
    let parallelism = parallelism(args.get(4))?;
    let location = location(args).filter(|l| !l.is_empty());
    if let Some(at) = &location {
        check_location(at, &source.location)?;
    }
    let (new_table, own_mapping) = new_table(source, location, call_properties(args));

    let staged = tables.stage_table(table, new_table).await?;
    let (committer, io, clock) = staged.maintenance_parts(io_clock)?;
    let meta = committer.load(true).await?;
    // The catalog may have chosen the location, and a table inside the source's folder would mix their files.
    check_location(meta.location(), &source.location)?;
    check_mapping(own_mapping, meta.current_schema(), "snapshot", source_name)?;
    let target = Target {
        registered: &staged.registered,
        table: committer.as_ref(),
        io: &io,
        clock: clock.as_ref(),
        max_metadata_bytes: staged.max_metadata_bytes,
    };
    let request = Request {
        source: source_name.to_owned(),
        filter: Vec::new(),
        check_duplicates: false,
        ignore_missing_files: matches!(args.get(5), Some(ProcedureValue::Boolean(true))),
        parallelism,
    };
    let added =
        add_files::import_table(&target, &meta, &request, &SourceTable::from(source)).await?;
    Ok(added.files)
}

/// Refuses a table whose field ids are not those of the name mapping made for it. The imported files carry no field
/// ids: a mapping with other ids than the schema's reads every column as NULL.
pub(super) fn check_mapping(
    own: Option<String>,
    schema: &iceberg::spec::Schema,
    verb: &str,
    source: &str,
) -> Result<(), KrishivError> {
    if own.is_some_and(|own| own != mapping_json(schema)) {
        return Err(argument(format!(
            "Cannot {verb} {source}: the catalog gave the new table other field ids than its name mapping"
        )));
    }
    Ok(())
}

/// The source table, when it is one whose files a new table can take; `verb` is the procedure's.
pub(super) fn checked_source<'a>(
    ctx: &'a ProcedureContext,
    written: &str,
    verb: &str,
) -> Result<&'a ProcedureSource, KrishivError> {
    let Some(source) = &ctx.source else {
        return Err(argument(match &ctx.absent_source {
            Some(AbsentSource::OtherCatalog(c)) => format!(
                "Cannot snapshot a table that isn't in the session catalog (i.e. spark_catalog). Found source \
                 catalog: {c}."
            ),
            Some(AbsentSource::Missing(name)) => format!("Cannot find source table '{name}'"),
            _ => format!("Cannot find source table '{written}'"),
        }));
    };
    let Some(provider) = &source.provider else {
        return Err(argument(format!(
            "Cannot {verb} '{}': it is a view, not a table",
            source.name
        )));
    };
    match provider.as_str() {
        "parquet" | "orc" | "avro" => {}
        "iceberg" => {
            return Err(argument(format!(
                "Cannot use non-v1 table '{}' as a source",
                source.name
            )));
        }
        other => {
            return Err(argument(format!(
                "Cannot create an Iceberg table from source provider: '{other}'"
            )));
        }
    }
    if let Some(bucketing) = &source.bucketing {
        return Err(argument(format!(
            "Cannot create an Iceberg table from a bucketed source table: {bucketing}"
        )));
    }
    Ok(source)
}

/// Refuses a destination that is not a table of the procedure's catalog, or is the source itself.
///
/// Spark resolves a name without its catalog in the session's current catalog, not in the procedure's.
fn check_destination(
    ctx: &ProcedureContext,
    table: &str,
    source: &ProcedureSource,
) -> Result<(), KrishivError> {
    let parts = identifier(table);
    let invalid = || argument(format!("Invalid table identifier: {table}"));
    if parts.iter().any(String::is_empty) {
        return Err(invalid());
    }
    let names_catalog = parts
        .first()
        .is_some_and(|c| c.eq_ignore_ascii_case(&ctx.catalog));
    let name = match parts.as_slice() {
        [_] => return Err(invalid()),
        [_, _] if names_catalog => return Err(invalid()),
        [_, name @ ..] if names_catalog => name,
        // The session catalog's namespaces have one level, so the first of three parts is another catalog.
        [_, _, _, ..] if ctx.catalog.eq_ignore_ascii_case(SESSION_CATALOG) => return Err(invalid()),
        name => {
            if let Some(current) = &ctx.current_catalog
                && !current.eq_ignore_ascii_case(&ctx.catalog)
            {
                // Two parts are a table of the current catalog; more start with a catalog this one is not.
                return Err(if name.len() > 2 {
                    invalid()
                } else {
                    argument(format!(
                        "Cannot snapshot into {table}: the name is a table of the current catalog {current}; write \
                         '{}.{table}' for the catalog of this procedure",
                        ctx.catalog
                    ))
                });
            }
            name
        }
    };
    // Every source is the session catalog's.
    if ctx.catalog.eq_ignore_ascii_case(SESSION_CATALOG)
        && name.join(".").eq_ignore_ascii_case(&source.name)
    {
        return Err(argument(
            "Cannot create a snapshot with the same name as the source of the snapshot.",
        ));
    }
    Ok(())
}

/// Refuses a table location that is, holds or is inside the source's.
fn check_location(location: &str, source: &str) -> Result<(), KrishivError> {
    if location == source {
        return Err(argument(
            "The snapshot table location cannot be same as the source table location. This would mix snapshot table \
             files with original table files.",
        ));
    }
    let shown = location.trim_end_matches('/');
    let Some(new) = FileIdentity::parse(location) else {
        return Err(argument(format!(
            "Cannot create a snapshot at location {shown} because it is not an absolute location"
        )));
    };
    // A source whose location does not parse has no files the import could list.
    if FileIdentity::parse(source).is_some_and(|source| overlap(&new, &source)) {
        return Err(argument(format!(
            "Cannot create a snapshot at location {shown} because it would overlap with source table location \
             {source}. Overlapping snapshot and source would mix table files."
        )));
    }
    Ok(())
}

/// Whether one folder is, or is inside, the other. A missing scheme or authority equals any.
fn overlap(a: &FileIdentity, b: &FileIdentity) -> bool {
    let same = |a: &str, b: &str| a.is_empty() || b.is_empty() || a.eq_ignore_ascii_case(b);
    let equal = Equivalences::defaults();
    if !same(equal.scheme(&a.scheme), equal.scheme(&b.scheme)) || !same(&a.authority, &b.authority)
    {
        return false;
    }
    let (a, b) = (segments(&a.path), segments(&b.path));
    a.iter().zip(&b).all(|(a, b)| a == b)
}

/// A path's segments with `.` and `..` resolved.
fn segments(path: &str) -> Vec<&str> {
    let mut out = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                out.pop();
            }
            part => out.push(part),
        }
    }
    out
}

/// The table to stage, and its name mapping when that is made here and not the caller's or the source's.
fn new_table(
    source: &ProcedureSource,
    location: Option<String>,
    call: &[(String, String)],
) -> (NewTable, Option<String>) {
    let mut properties: BTreeMap<String, String> = source
        .properties
        .iter()
        .filter(|(k, _)| !NOT_COPIED.contains(&k.as_str()))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    properties.extend(call.iter().cloned());
    properties.insert("gc.enabled".to_owned(), "false".to_owned());
    properties.insert("snapshot".to_owned(), "true".to_owned());
    with_source_columns(source, location, properties)
}

/// The table with the columns and partitioning of `source`, format version 2 unless `properties` say another, and its
/// name mapping when `properties` bring none.
pub(super) fn with_source_columns(
    source: &ProcedureSource,
    location: Option<String>,
    mut properties: BTreeMap<String, String>,
) -> (NewTable, Option<String>) {
    let columns: Vec<TableColumn> = source
        .columns
        .iter()
        // `CHAR` and `VARCHAR` become `STRING`: Iceberg has neither.
        .map(|c| TableColumn::new(c.name.clone(), c.data_type.as_nullable(), true))
        .collect();
    properties.remove("provider");
    properties.remove("location");
    properties
        .entry("format-version".to_owned())
        .or_insert_with(|| "2".to_owned());
    let own_mapping = (!properties.contains_key(NAME_MAPPING)).then(|| {
        let mapping = mapping_of(&columns);
        properties.insert(NAME_MAPPING.to_owned(), mapping.clone());
        mapping
    });
    let table = NewTable {
        location,
        columns,
        column_comments: source.column_comments.clone(),
        partition_columns: source.partition_columns.clone(),
        properties,
    };
    (table, own_mapping)
}

/// The name mapping of a new table with `columns`, as [`mapping_json`] writes it for the table's schema.
fn mapping_of(columns: &[TableColumn]) -> String {
    let fields: Vec<(&str, &DataType)> = columns
        .iter()
        .map(|c| (c.name.as_str(), &c.data_type))
        .collect();
    let (mut out, mut last_id) = (String::new(), 0);
    write_fields(&mut out, &fields, 0, &mut last_id);
    out
}

fn children(data_type: &DataType) -> Vec<(&str, &DataType)> {
    match data_type {
        DataType::Array(a) => vec![("element", a.element_type())],
        DataType::Map(m) => vec![("key", m.key_type()), ("value", m.value_type())],
        DataType::Struct(s) => s
            .fields()
            .iter()
            .map(|f| (f.name(), f.data_type()))
            .collect(),
        DataType::Udt(u) => children(u.sql_type()),
        _ => Vec::new(),
    }
}

/// Siblings get their ids before anything inside them.
fn write_fields(out: &mut String, fields: &[(&str, &DataType)], depth: usize, last_id: &mut usize) {
    if fields.is_empty() {
        out.push_str("[ ]");
        return;
    }
    let first = *last_id + 1;
    *last_id += fields.len();
    let pad = "  ".repeat(depth);
    out.push_str("[ ");
    for (i, (name, data_type)) in fields.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        // Writing to a `String` cannot fail.
        let _ = write!(
            out,
            "{{\n{pad}  \"field-id\" : {},\n{pad}  \"names\" : [ {} ]",
            first + i,
            serde_json::Value::from(*name)
        );
        let nested = children(data_type);
        if !nested.is_empty() {
            let _ = write!(out, ",\n{pad}  \"fields\" : ");
            write_fields(out, &nested, depth + 1, last_id);
        }
        let _ = write!(out, "\n{pad}}}");
    }
    out.push_str(" ]");
}

#[cfg(test)]
#[path = "snapshot_tests.rs"]
mod tests;
