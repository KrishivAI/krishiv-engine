// SPDX-License-Identifier: Apache-2.0
//! `ALTER TABLE` on a Lance table.
//!
//! A statement makes one version, with all of its changes or none. No data file is written: an
//! added column has no values in the existing files, which Lance reads as null, and the other
//! changes are to the schema or the table's configuration.
//!
//! Lance's Spark connector refuses every column change, so the rules here are Spark's own and
//! those of our Delta tables.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType as ArrowType, Field as ArrowField, Schema as ArrowSchema};
use krishiv_arrow_bridge::{schema_59_to_60, schema_60_to_59};
use krishiv_common::error::{
    ColumnAlreadyExists, FieldAlreadyExists, FieldNotFound, InvalidFieldName,
    KrishivConcurrentCommit, KrishivError, LegacyErrorTemp2330, UnresolvedColumnWithSuggestion,
    UnsupportedFeatureTableOperation,
};
use krishiv_common::names::quote_parts;
use krishiv_types::DataType;
use lance_core::datatypes::{Field, Schema};
use lance_table::io::commit::ConditionalPutCommitHandler;
use lance_table::transaction::{Operation, Transaction, UpdateMap, UpdateMapEntry};
use lance_table_runtime::commit::CommitDestination;
use lance_table_runtime::{CommitBuilder, Table};

use crate::error::{from_lance, internal};
use crate::sink::lost;
use crate::stored::new_schema;
use crate::table::LanceTable;
use crate::types::engine_schema;

/// The key of a comment, in a field's metadata and in the table's configuration.
const COMMENT: &str = "comment";

/// Where a column goes among its siblings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Position {
    /// Before the others.
    First,
    /// Right after the one of this name.
    After(String),
}

/// A column to add.
#[derive(Debug, Clone)]
pub struct NewColumn {
    /// The struct that gets the column; empty for the table itself.
    pub parent: Vec<String>,
    /// The column, its comment and other Spark metadata as the engine's schemas carry them.
    pub field: ArrowField,
    /// Its place; the end when `None`.
    pub position: Option<Position>,
}

/// A change to one existing column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnChange {
    /// Sets the comment.
    Comment(String),
    /// Refuses null values from now on.
    SetNotNull,
    /// Allows null values.
    DropNotNull,
    /// Moves the column among its siblings.
    Move(Position),
}

/// What an `ALTER TABLE` or `COMMENT ON TABLE` statement does.
#[derive(Debug, Clone)]
pub enum AlterAction {
    /// Sets (`Some`) or removes (`None`) table properties.
    Properties(Vec<(String, Option<String>)>),
    /// Sets or removes the table's comment.
    TableComment(Option<String>),
    /// Adds columns, in order: a later one may be placed after an earlier one.
    AddColumns(Vec<NewColumn>),
    /// Gives a column another name.
    RenameColumn {
        /// The column.
        path: Vec<String>,
        /// Its new name, without its parents.
        name: String,
    },
    /// Removes columns.
    DropColumns {
        /// The columns.
        paths: Vec<Vec<String>>,
        /// Whether a column that does not exist is passed over.
        if_exists: bool,
    },
    /// Sets (`Some`) or removes (`None`) the comments of columns.
    CommentColumns(Vec<(Vec<String>, Option<String>)>),
    /// Changes one column.
    ChangeColumn {
        /// The column.
        path: Vec<String>,
        /// The change.
        change: ColumnChange,
    },
}

/// An `ALTER TABLE` statement.
#[derive(Debug, Clone)]
pub struct AlterRequest {
    /// The change.
    pub action: AlterAction,
    /// The table's quoted name, for errors.
    pub table: String,
    /// Whether column names match in their exact case only.
    pub case_sensitive: bool,
}

/// Whether two column names are the same one.
#[must_use]
pub fn names_match(a: &str, b: &str, case_sensitive: bool) -> bool {
    if case_sensitive {
        a == b
    } else {
        a.eq_ignore_ascii_case(b) || a.to_lowercase() == b.to_lowercase()
    }
}

impl LanceTable {
    /// Applies `request` and returns the version it made, or the current version when there was
    /// nothing to change.
    ///
    /// # Errors
    /// Spark's error for a change that the schema does not allow; `KRISHIV_CONCURRENT_COMMIT` when
    /// another writer got in between; an unsupported operation on an old version or a branch.
    pub async fn alter(&self, request: &AlterRequest) -> Result<u64, KrishivError> {
        let Some(table) = &self.inner.latest else {
            return Err(refused(
                &request.table,
                "ALTER TABLE on an old version or a branch",
            ));
        };
        let Some(operation) = plan(table, request)? else {
            return Ok(table.version_id());
        };
        commit(table, operation, &request.table).await
    }
}

/// Commits `operation` on top of the version `table` holds and returns the new version. `name` is
/// the table in an error.
pub(crate) async fn commit(
    table: &Arc<Table>,
    operation: Operation,
    name: &str,
) -> Result<u64, KrishivError> {
    let read_version = table.version_id();
    let committed = CommitBuilder::new(CommitDestination::Table(Arc::clone(table)))
        .with_session(table.session())
        .with_commit_handler(Arc::new(ConditionalPutCommitHandler))
        .execute(Transaction::new(read_version, operation, None))
        .await;
    match committed {
        Ok(table) => Ok(table.version_id()),
        Err(e) => Err(match lost(&e, read_version) {
            Some(version) => KrishivConcurrentCommit {
                root: name.to_owned(),
                version: version.to_string(),
            }
            .into(),
            None => from_lance(&e, name),
        }),
    }
}

/// The operation that applies `request`, or `None` when it changes nothing.
fn plan(table: &Table, request: &AlterRequest) -> Result<Option<Operation>, KrishivError> {
    match &request.action {
        AlterAction::Properties(entries) => return config(entries.clone(), request).map(Some),
        AlterAction::TableComment(text) => {
            return Ok(Some(update_config(vec![(
                COMMENT.to_owned(),
                text.clone(),
            )])));
        }
        _ => {}
    }
    let manifest = table.manifest();
    let mut schema = manifest.schema.clone();
    let Some(edit) = edit(&mut schema, request)? else {
        return Ok(None);
    };
    let lance = |e| from_lance(&e, &request.table);
    schema
        .try_set_field_id(Some(manifest.max_field_id()))
        .map_err(lance)?;
    schema.validate().map_err(lance)?;
    Ok(Some(match edit {
        // The new columns are all nullable, so an append planned before this still fits.
        Edit::Added => Operation::Merge {
            fragments: manifest.fragments.as_ref().clone(),
            schema,
            preserves_nullability: true,
        },
        Edit::Changed => Operation::Project {
            schema,
            preserves_nullability: true,
        },
    }))
}

/// How an edited schema differs from the table's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Edit {
    /// It has new columns.
    Added,
    /// The same columns or fewer.
    Changed,
}

/// Applies a column change to `schema`. New fields have no id yet.
fn edit(schema: &mut Schema, request: &AlterRequest) -> Result<Option<Edit>, KrishivError> {
    match &request.action {
        AlterAction::Properties(_) | AlterAction::TableComment(_) => Ok(None),
        AlterAction::AddColumns(columns) => {
            add_columns(schema, columns, request)?;
            Ok((!columns.is_empty()).then_some(Edit::Added))
        }
        AlterAction::RenameColumn { path, name } => {
            rename(schema, path, name, request)?;
            Ok(Some(Edit::Changed))
        }
        AlterAction::DropColumns { paths, if_exists } => {
            Ok(drop_columns(schema, paths, *if_exists, request)?.then_some(Edit::Changed))
        }
        AlterAction::CommentColumns(comments) => {
            for (path, comment) in comments {
                comment_column(schema, path, comment.as_deref(), request)?;
            }
            Ok((!comments.is_empty()).then_some(Edit::Changed))
        }
        AlterAction::ChangeColumn { path, change } => {
            change_column(schema, path, change, request)?;
            Ok(Some(Edit::Changed))
        }
    }
}

fn config(
    entries: Vec<(String, Option<String>)>,
    request: &AlterRequest,
) -> Result<Operation, KrishivError> {
    // A feature of the table's manifest that every fragment depends on, not a property.
    if entries
        .iter()
        .any(|(key, _)| key == "enable_stable_row_ids")
    {
        return Err(refused(
            &request.table,
            "changing enable_stable_row_ids, which can only be set at table creation,",
        ));
    }
    Ok(update_config(entries))
}

fn update_config(entries: Vec<(String, Option<String>)>) -> Operation {
    Operation::UpdateConfig {
        config_updates: Some(UpdateMap {
            update_entries: entries.into_iter().map(UpdateMapEntry::from).collect(),
            replace: false,
        }),
        table_metadata_updates: None,
        schema_metadata_updates: None,
        field_metadata_updates: HashMap::new(),
    }
}

fn add_columns(
    schema: &mut Schema,
    columns: &[NewColumn],
    request: &AlterRequest,
) -> Result<(), KrishivError> {
    let cs = request.case_sensitive;
    let mut added: Vec<Vec<String>> = Vec::with_capacity(columns.len());
    for column in columns {
        let path = path_to(column);
        if !column.field.is_nullable() || not_null_inside(column.field.data_type()) {
            return Err(refused(
                &request.table,
                &format!("adding the NOT NULL column {}", quote_parts(&path)),
            ));
        }
        if added.iter().any(|other| same_path(other, &path, cs)) {
            return Err(ColumnAlreadyExists {
                column_name: quote_parts(&path),
            }
            .into());
        }
        added.push(path);
    }
    for (column, path) in columns.iter().zip(&added) {
        let parent = &column.parent;
        let not_struct = |to: usize| -> KrishivError {
            InvalidFieldName {
                field_name: quote_parts(path),
                path: quote_parts(&parent[..to]),
            }
            .into()
        };
        let at = locate(&schema.fields, parent, cs).map_err(|failure| match failure {
            Failure::Missing(i) => unresolved(&schema.fields, &parent[..=i]),
            Failure::NotStruct(i) => not_struct(i),
        })?;
        valid_name(column.field.name(), parent.is_empty(), request)?;
        let shown = struct_text(schema, request)?;
        let new = lance_field(&column.field, request)?;
        let Some(siblings) = children_at(&mut schema.fields, &at) else {
            return Err(not_struct(parent.len()));
        };
        if find(siblings, &new.name, cs).is_some() {
            return Err(FieldAlreadyExists {
                op: "add".to_owned(),
                field_names: quote_parts(path),
                r#struct: shown,
            }
            .into());
        }
        let index = match &column.position {
            None => siblings.len(),
            Some(position) => place(siblings, position, cs)?,
        };
        siblings.insert(index, new);
    }
    Ok(())
}

fn rename(
    schema: &mut Schema,
    path: &[String],
    name: &str,
    request: &AlterRequest,
) -> Result<(), KrishivError> {
    let cs = request.case_sensitive;
    let (parent, index) = named_field(schema, path, "RENAME COLUMN", request)?;
    valid_name(name, path.len() == 1, request)?;
    let shown = struct_text(schema, request)?;
    let siblings = children(schema, &parent)?;
    // A change of the name's case alone is no clash.
    if find(siblings, name, cs).is_some_and(|other| other != index) {
        let mut renamed = path.to_vec();
        if let Some(last) = renamed.last_mut() {
            name.clone_into(last);
        }
        return Err(FieldAlreadyExists {
            op: "rename".to_owned(),
            field_names: quote_parts(&renamed),
            r#struct: shown,
        }
        .into());
    }
    name.clone_into(&mut siblings[index].name);
    Ok(())
}

/// Whether a column was removed.
fn drop_columns(
    schema: &mut Schema,
    paths: &[Vec<String>],
    if_exists: bool,
    request: &AlterRequest,
) -> Result<bool, KrishivError> {
    let cs = request.case_sensitive;
    // All names are those of the table before the statement.
    let mut present = Vec::with_capacity(paths.len());
    for path in paths {
        if if_exists && locate(&schema.fields, path, cs).is_err() {
            continue;
        }
        named_field(schema, path, "DROP COLUMN", request)?;
        present.push(path);
    }
    let mut dropped = false;
    for path in present {
        // Gone already with its parent, or named twice.
        if locate(&schema.fields, path, cs).is_err() {
            continue;
        }
        let (parent, index) = named_field(schema, path, "DROP COLUMN", request)?;
        let siblings = children(schema, &parent)?;
        if siblings.len() == 1 {
            return Err(refused(
                &request.table,
                &format!("dropping {}, the only field left,", quote_parts(path)),
            ));
        }
        siblings.remove(index);
        dropped = true;
    }
    Ok(dropped)
}

fn change_column(
    schema: &mut Schema,
    path: &[String],
    change: &ColumnChange,
    request: &AlterRequest,
) -> Result<(), KrishivError> {
    if *change == ColumnChange::SetNotNull {
        let at = resolve(schema, path, request.case_sensitive)?;
        // Spark allows it only where it changes nothing.
        if field_at(&schema.fields, &at).is_none_or(|field| field.nullable) {
            return Err(LegacyErrorTemp2330 {
                field_name: path.join("."),
            }
            .into());
        }
        return Ok(());
    }
    if let ColumnChange::Comment(text) = change {
        return comment_column(schema, path, Some(text), request);
    }
    let what = match change {
        ColumnChange::Comment(_) => "ALTER COLUMN ... COMMENT",
        ColumnChange::SetNotNull => "ALTER COLUMN ... SET NOT NULL",
        ColumnChange::DropNotNull => "ALTER COLUMN ... DROP NOT NULL",
        ColumnChange::Move(_) => "ALTER COLUMN ... FIRST | AFTER",
    };
    let (parent, index) = named_field(schema, path, what, request)?;
    let siblings = children(schema, &parent)?;
    match change {
        // `comment_column` has done it.
        ColumnChange::Comment(_) | ColumnChange::SetNotNull => {}
        ColumnChange::DropNotNull if siblings[index].is_unenforced_primary_key() => {
            return Err(refused(
                &request.table,
                &format!(
                    "DROP NOT NULL on the primary key column {}",
                    quote_parts(path)
                ),
            ));
        }
        ColumnChange::DropNotNull => siblings[index].nullable = true,
        ColumnChange::Move(position) => {
            let field = siblings.remove(index);
            // `c AFTER c` leaves it where it is.
            let to = match position {
                Position::After(name) if names_match(&field.name, name, request.case_sensitive) => {
                    index
                }
                other => place(siblings, other, request.case_sensitive)?,
            };
            siblings.insert(to, field);
        }
    }
    Ok(())
}

/// Sets or removes the comment of the column at `path`.
fn comment_column(
    schema: &mut Schema,
    path: &[String],
    comment: Option<&str>,
    request: &AlterRequest,
) -> Result<(), KrishivError> {
    let (parent, index) = named_field(schema, path, "ALTER COLUMN ... COMMENT", request)?;
    let metadata = &mut children(schema, &parent)?[index].metadata;
    match comment {
        Some(text) => metadata.insert(COMMENT.to_owned(), text.to_owned()),
        None => metadata.remove(COMMENT),
    };
    Ok(())
}

/// One step from a field, or from the table, into its children.
pub(crate) type Steps = Vec<usize>;

/// Why a path names no column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Failure {
    /// The part at this index names nothing in what is before it.
    Missing(usize),
    /// The part at this index follows a type without fields.
    NotStruct(usize),
}

/// The indexes that lead from `fields` to the column `path`. As in Spark, `element` steps into an
/// array, `key` and `value` into a map.
fn locate(fields: &[Field], path: &[String], cs: bool) -> Result<Steps, Failure> {
    let mut steps = Steps::new();
    let mut inside = Inside::Fields(fields);
    for (i, part) in path.iter().enumerate() {
        let next = match inside {
            Inside::Fields(fields) => {
                let at = find(fields, part, cs).ok_or(Failure::Missing(i))?;
                steps.push(at);
                &fields[at]
            }
            Inside::List(element) if names_match(part, "element", cs) => {
                steps.push(0);
                element
            }
            Inside::Map(entries) => {
                let at = ["key", "value"]
                    .iter()
                    .position(|name| names_match(part, name, cs))
                    .ok_or(Failure::Missing(i))?;
                steps.extend([0, at]);
                entries.children.get(at).ok_or(Failure::Missing(i))?
            }
            Inside::List(_) => return Err(Failure::Missing(i)),
            Inside::Nothing => return Err(Failure::NotStruct(i)),
        };
        inside = Inside::of(next);
    }
    Ok(steps)
}

/// What a path can step into.
enum Inside<'a> {
    Fields(&'a [Field]),
    List(&'a Field),
    /// The struct of a key and a value.
    Map(&'a Field),
    Nothing,
}

impl<'a> Inside<'a> {
    fn of(field: &'a Field) -> Self {
        let kind = &field.logical_type;
        match field.children.first() {
            // Lance describes a blob as a struct; to Spark it is one value.
            _ if field.is_blob() || field.is_blob_v2() => Self::Nothing,
            _ if kind.is_struct() => Self::Fields(&field.children),
            Some(entries) if kind.is_map() => Self::Map(entries),
            Some(element) if kind.is_list() || kind.is_large_list() => Self::List(element),
            _ => Self::Nothing,
        }
    }
}

pub(crate) fn field_at<'a>(fields: &'a [Field], steps: &[usize]) -> Option<&'a Field> {
    let (first, rest) = steps.split_first()?;
    rest.iter()
        .try_fold(fields.get(*first)?, |field, at| field.children.get(*at))
}

/// The fields a column at `steps` holds, when it is a struct; the table's columns for no steps.
fn children_at<'a>(fields: &'a mut Vec<Field>, steps: &[usize]) -> Option<&'a mut Vec<Field>> {
    let Some((first, rest)) = steps.split_first() else {
        return Some(fields);
    };
    let mut field = fields.get_mut(*first)?;
    for at in rest {
        field = field.children.get_mut(*at)?;
    }
    matches!(Inside::of(field), Inside::Fields(_)).then_some(&mut field.children)
}

fn children<'a>(
    schema: &'a mut Schema,
    steps: &[usize],
) -> Result<&'a mut Vec<Field>, KrishivError> {
    children_at(&mut schema.fields, steps)
        .ok_or_else(|| internal("a Lance column's parent is not a struct"))
}

pub(crate) fn resolve(schema: &Schema, path: &[String], cs: bool) -> Result<Steps, KrishivError> {
    locate(&schema.fields, path, cs).map_err(|failure| {
        let (Failure::Missing(i) | Failure::NotStruct(i)) = failure;
        unresolved(&schema.fields, &path[..=i])
    })
}

/// The parent of the column `path` and its index there. The element of an array and the key and
/// the value of a map have no name to change and cannot go: `what` is refused for them.
fn named_field(
    schema: &Schema,
    path: &[String],
    what: &str,
    request: &AlterRequest,
) -> Result<(Steps, usize), KrishivError> {
    let mut steps = resolve(schema, path, request.case_sensitive)?;
    let index = steps
        .pop()
        .ok_or_else(|| internal("ALTER TABLE names no column"))?;
    let in_struct = match field_at(&schema.fields, &steps) {
        None => true,
        // The entries of a map are a struct as well, but not one of the user's.
        Some(parent) => {
            matches!(Inside::of(parent), Inside::Fields(_)) && !is_entries(schema, &steps)
        }
    };
    if !in_struct {
        return Err(refused(
            &request.table,
            &format!("{what} of an array element or a map key or value"),
        ));
    }
    Ok((steps, index))
}

/// Whether the field at `steps` is the struct of a map's key and value.
fn is_entries(schema: &Schema, steps: &[usize]) -> bool {
    steps
        .split_last()
        .and_then(|(_, map)| field_at(&schema.fields, map))
        .is_some_and(|map| map.logical_type.is_map())
}

fn find(fields: &[Field], name: &str, cs: bool) -> Option<usize> {
    fields
        .iter()
        .position(|field| names_match(&field.name, name, cs))
}

fn place(siblings: &[Field], position: &Position, cs: bool) -> Result<usize, KrishivError> {
    match position {
        Position::First => Ok(0),
        Position::After(name) => find(siblings, name, cs).map(|at| at + 1).ok_or_else(|| {
            FieldNotFound {
                field_name: quote_parts(std::slice::from_ref(name)),
                fields: siblings
                    .iter()
                    .map(|field| field.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
            }
            .into()
        }),
    }
}

fn path_to(column: &NewColumn) -> Vec<String> {
    let mut path = column.parent.clone();
    path.push(column.field.name().clone());
    path
}

fn same_path(a: &[String], b: &[String], cs: bool) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(a, b)| names_match(a, b, cs))
}

/// Refuses a name that Lance's own paths cannot spell, or that it gives a meaning.
fn valid_name(name: &str, top_level: bool, request: &AlterRequest) -> Result<(), KrishivError> {
    if name.is_empty()
        || name.contains('`')
        || (top_level && (name.contains('.') || lance_core::is_system_column(name)))
    {
        return Err(refused(
            &request.table,
            &format!("a column with the name {name:?}"),
        ));
    }
    Ok(())
}

/// `field` as Lance stores it in a new table; it and the fields in it have no id.
fn lance_field(field: &ArrowField, request: &AlterRequest) -> Result<Field, KrishivError> {
    let stored = new_schema(&ArrowSchema::new(vec![field.clone()]), &request.table)?;
    let stored = schema_60_to_59(&stored)?;
    let stored = stored
        .fields()
        .first()
        .ok_or_else(|| internal("a column without a stored field"))?;
    Field::try_from(stored.as_ref()).map_err(|e| from_lance(&e, &request.table))
}

/// Whether a field inside `ty` is NOT NULL.
fn not_null_inside(ty: &ArrowType) -> bool {
    match ty {
        ArrowType::Struct(fields) => fields
            .iter()
            .any(|field| !field.is_nullable() || not_null_inside(field.data_type())),
        ArrowType::List(item) | ArrowType::LargeList(item) | ArrowType::FixedSizeList(item, _) => {
            !item.is_nullable() || not_null_inside(item.data_type())
        }
        // The entries are never null, nor are the keys.
        ArrowType::Map(entries, _) => match entries.data_type() {
            ArrowType::Struct(pair) => {
                pair.iter().any(|field| not_null_inside(field.data_type()))
                    || pair.get(1).is_some_and(|value| !value.is_nullable())
            }
            _ => false,
        },
        _ => false,
    }
}

/// The table's columns as Spark's errors print them.
fn struct_text(schema: &Schema, request: &AlterRequest) -> Result<String, KrishivError> {
    let engine = engine_schema(&schema_59_to_60(&schema.into())?, &request.table)?;
    let ty = DataType::from_arrow(&ArrowType::Struct(engine.fields().clone()))
        .map_err(|e| internal(&format!("a Lance schema is not a Spark one: {e}")))?;
    Ok(format!("\"{}\"", ty.sql()))
}

fn unresolved(columns: &[Field], path: &[String]) -> KrishivError {
    UnresolvedColumnWithSuggestion {
        object_name: quote_parts(path),
        proposal: columns
            .iter()
            .map(|field| quote_parts(std::slice::from_ref(&field.name)))
            .collect::<Vec<_>>()
            .join(", "),
    }
    .into()
}

pub(crate) fn refused(table: &str, operation: &str) -> KrishivError {
    UnsupportedFeatureTableOperation {
        table_name: table.to_owned(),
        operation: operation.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests;
