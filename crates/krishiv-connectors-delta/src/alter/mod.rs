// SPDX-License-Identifier: Apache-2.0
//! Metadata-only DDL on a Delta table (DBT-E3): the table comment, column comments, `ADD COLUMNS`
//! (top level and nested, with `FIRST` and `AFTER`), the nullability of a column, a column's
//! default (`ALTER COLUMN .. SET | DROP DEFAULT`) and the `allowColumnDefaults` table feature
//! (`SET TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')`, the one commit that
//! also writes a `protocol`; D5, `tests/fixtures/delta-4.4.1/DEFAULTS.json`).
//!
//! Each statement is one commit at `readVersion + 1` holding a `commitInfo` and the table's new
//! `metaData`, as delta-spark writes it (`tests/fixtures/delta-4.4.1/DDL.json`): the operation
//! name and `operationParameters` of `ALTER TABLE ... ADD COLUMNS` (`ADD COLUMNS`), of a column
//! change (`CHANGE COLUMN`) and of the comment (`SET TBLPROPERTIES`, `UNSET TBLPROPERTIES`).
//! The names a statement writes are resolved as Spark's analyzer resolves them, with its errors.
//! `CLUSTER BY` is in `cluster.rs`.
//!
//! Not here: a new column whose type needs a table feature the table does not have, in-commit
//! timestamps, and every other `ALTER`: all refused by name.

mod cluster;
mod declared;
mod mapping;
mod tree;

#[cfg(test)]
mod tests;

use arrow_schema::Field;
use delta_kernel::schema::{MetadataValue, StructType};
use delta_kernel::table_features::ColumnMappingMode;
use krishiv_common::error::{
    ColumnAlreadyExists, DeltaInvalidCharactersInColumnNames, DeltaOperationNotAllowed,
    FieldAlreadyExists, FieldNotFound, InvalidFieldName, KrishivError, LegacyErrorTemp2330,
    UnresolvedColumnWithSuggestion, UnsupportedFeatureTableOperation,
    WrongColumnDefaultsForDeltaAlterTableAddColumnNotSupported,
    WrongColumnDefaultsForDeltaFeatureNotEnabled,
};
use krishiv_common::names::quote_parts;
use serde_json::{Map, Value};

use self::tree::{
    CHAR_VARCHAR, COMMENT, Failure, Fld, Ty, field_at, find, locate, of_struct, sql_fields,
    struct_at, to_struct, ty_at, type_name,
};
use crate::commit::metadata::{MetadataCommit, commit_metadata};
use crate::engine::schema::to_kernel_field;
use crate::error::from_kernel;
use crate::features::{WriteProtocol, check_write};
use crate::table::DeltaTable;

/// Whether two column names are the same under the session's resolver, as the connector
/// resolves a path.
#[must_use]
pub fn names_match(a: &str, b: &str, case_sensitive: bool) -> bool {
    tree::same(a, b, case_sensitive)
}

/// Where a new column goes among its siblings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Position {
    /// `FIRST`.
    First,
    /// `AFTER name`.
    After(String),
}

/// A column to add.
#[derive(Debug, Clone)]
pub struct NewColumn {
    /// The path of the struct it joins as written (`s` for `s.z`), empty for a top-level
    /// column; an array's element or a map's value is named `element` or `value`.
    pub parent: Vec<String>,
    /// The column: its name, type, comment (the field metadata `comment`) and
    /// `CHAR`/`VARCHAR` type (`__CHAR_VARCHAR_TYPE_STRING`).
    pub field: Field,
    /// Where it goes; at the end when `None`.
    pub position: Option<Position>,
}

/// A change of one column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnChange {
    /// `ALTER COLUMN .. COMMENT 'text'`.
    Comment(String),
    /// `ALTER COLUMN .. SET NOT NULL`.
    SetNotNull,
    /// `ALTER COLUMN .. DROP NOT NULL`.
    DropNotNull,
    /// `ALTER COLUMN .. SET DEFAULT expr`: the default's SQL text as written, the field's
    /// `CURRENT_DEFAULT` (D5, DF-7). The table must support `allowColumnDefaults`.
    SetDefault(String),
    /// `ALTER COLUMN .. DROP DEFAULT`: the field's `CURRENT_DEFAULT` removed.
    DropDefault,
}

/// What an [`AlterRequest`] changes.
#[derive(Debug, Clone)]
pub enum AlterAction {
    /// `COMMENT ON TABLE .. IS 'text'`, `SET TBLPROPERTIES ('comment' = 'text')`: the log's
    /// `description`.
    SetDescription(String),
    /// `UNSET TBLPROPERTIES ('comment')`: the log has no `description`.
    UnsetDescription,
    /// `ADD COLUMNS (..)`.
    AddColumns(Vec<NewColumn>),
    /// `SET TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')`: the protocol
    /// gets the `allowColumnDefaults` writer feature (delta-spark's `withFeature`, so a legacy
    /// table's implied features are listed); the configuration keeps no `delta.feature.*` key.
    /// The key as written (the commit's `operationParameters` name it in lower case).
    SupportColumnDefaults(String),
    /// `SET TBLPROPERTIES ('key' = 'value')` of a key the engine itself owns (an AI index's
    /// pointer). A statement's own keys do not come here: the log's protocol may give them a
    /// meaning.
    SetProperty {
        /// The key, as the log's `configuration` has it.
        key: String,
        /// Its value.
        value: String,
    },
    /// `UNSET TBLPROPERTIES IF EXISTS ('key')` of such a key.
    UnsetProperty(String),
    /// `ALTER COLUMN path ..`, with the path as written.
    ChangeColumn {
        /// The column path as written, one entry per part.
        path: Vec<String>,
        /// What to change.
        change: ColumnChange,
    },
    /// `SET TBLPROPERTIES (..)` of the column mapping mode and the protocol versions beside it.
    SetProperties(Vec<(String, String)>),
    /// `RENAME COLUMN path TO to` (column mapping only).
    RenameColumn {
        /// The column path as written.
        path: Vec<String>,
        /// The new name.
        to: String,
    },
    /// `DROP COLUMN [IF EXISTS] ..` (column mapping only), each path as written.
    DropColumns {
        /// The columns.
        columns: Vec<Vec<String>>,
        /// Whether a column that does not exist is skipped.
        if_exists: bool,
    },
}

/// A metadata-only change of a table.
#[derive(Debug, Clone)]
pub struct AlterRequest {
    /// What to change.
    pub action: AlterAction,
    /// The table as errors name it (quoted).
    pub table: String,
    /// Whether names resolve case-sensitively (`spark.sql.caseSensitive`).
    pub case_sensitive: bool,
    /// The commit's `userMetadata` (`spark.databricks.delta.commitInfo.userMetadata`).
    pub user_metadata: Option<String>,
}

/// What the table's log gets: the commit's operation and parameters, and the new metadata.
struct Plan {
    operation: &'static str,
    parameters: Map<String, Value>,
    description: Option<Option<String>>,
    /// The table property to set, or to remove with `None`.
    property: Option<(String, Option<String>)>,
    schema: Option<StructType>,
    /// The new `configuration`, whole.
    configuration: Option<std::collections::HashMap<String, String>>,
    /// The body of the `protocol` action the commit writes too.
    protocol: Option<Value>,
    /// The new `partitionColumns`.
    partition_columns: Option<Vec<String>>,
    /// Nothing changes: no commit.
    skip: bool,
}

impl Plan {
    /// A statement that changes nothing (`DROP COLUMN IF EXISTS` of a missing column).
    fn nothing() -> Self {
        Self {
            operation: "",
            parameters: Map::new(),
            description: None,
            schema: None,
            configuration: None,
            protocol: None,
            partition_columns: None,
            skip: true,
            property: None,
        }
    }
}

impl DeltaTable {
    /// Commits `request` to the table's log at the version after this snapshot's and returns
    /// that version. A winner that changed the table's metadata or protocol fails the statement
    /// (`DELTA_METADATA_CHANGED`, `DELTA_PROTOCOL_CHANGED`); one that only wrote data does not
    /// (the commit is made again after it).
    ///
    /// # Errors
    /// The writer allow-list's refusals; Spark's analysis errors for a name that does not
    /// resolve or already exists; `DELTA_OPERATION_NOT_ALLOWED` for a `NOT NULL` column added;
    /// the refusals by name above; a conflict's class; storage errors.
    pub async fn alter(&self, request: &AlterRequest) -> Result<u64, KrishivError> {
        let snapshot = self.snapshot();
        let table = request.table.as_str();
        check_write(table, &WriteProtocol::of(snapshot))?;
        let refuse = |what: &str| -> KrishivError {
            UnsupportedFeatureTableOperation {
                table_name: table.to_owned(),
                operation: what.to_owned(),
            }
            .into()
        };
        if snapshot.table_properties().enable_in_commit_timestamps == Some(true) {
            return Err(refuse(
                "ALTER TABLE on a Delta table with in-commit timestamps",
            ));
        }
        let column_mapped =
            snapshot.table_configuration().column_mapping_mode() != ColumnMappingMode::None;
        let plan = plan(request, snapshot, column_mapped)?;
        if plan.skip {
            return Ok(snapshot.version());
        }
        let tc = snapshot.table_configuration();
        let mut metadata = serde_json::to_value(tc.metadata())
            .map_err(|e| from_kernel(&delta_kernel::KernelError::generic(e.to_string()), table))?;
        let Some(body) = metadata.as_object_mut() else {
            return Err(from_kernel(
                &delta_kernel::KernelError::generic("the table's metadata is not an object"),
                table,
            ));
        };
        body.retain(|_, v| !v.is_null());
        if let Some(description) = &plan.description {
            match description {
                Some(text) => body.insert("description".to_owned(), Value::from(text.clone())),
                None => body.remove("description"),
            };
        }
        if let Some((key, value)) = &plan.property {
            let configuration = body
                .entry("configuration")
                .or_insert_with(|| Value::Object(Map::new()));
            if let Some(configuration) = configuration.as_object_mut() {
                match value {
                    Some(value) => {
                        configuration.insert(key.clone(), Value::from(value.clone()));
                    }
                    None => {
                        configuration.remove(key);
                    }
                }
            }
        }
        if let Some(schema) = &plan.schema {
            let text = serde_json::to_string(schema).map_err(|e| {
                from_kernel(&delta_kernel::KernelError::generic(e.to_string()), table)
            })?;
            body.insert("schemaString".to_owned(), Value::from(text));
        }
        if let Some(configuration) = &plan.configuration {
            body.insert(
                "configuration".to_owned(),
                serde_json::to_value(configuration).unwrap_or(Value::Null),
            );
        }
        if let Some(columns) = &plan.partition_columns {
            body.insert("partitionColumns".to_owned(), Value::from(columns.clone()));
        }
        // The commit must stay within what the reader parses: a schema past the limits would be
        // durable and unreadable.
        if let Some(schema) = body.get("schemaString").and_then(Value::as_str) {
            crate::engine::json::check_schema_string(self.engine().limits(), table, schema)?;
        }
        let committed = commit_metadata(
            self.engine(),
            snapshot,
            MetadataCommit {
                table: table.to_owned(),
                operation: plan.operation.to_owned(),
                parameters: plan.parameters,
                metadata: Some(metadata),
                protocol: plan.protocol,
                domain: None,
                user_metadata: request.user_metadata.clone(),
            },
            self.retry_limits(),
        )
        .await?;
        Ok(committed.version)
    }
}

/// What `request` changes in the table of `snapshot`.
fn plan(
    request: &AlterRequest,
    snapshot: &delta_kernel::Snapshot,
    column_mapped: bool,
) -> Result<Plan, KrishivError> {
    match &request.action {
        AlterAction::SetDescription(text) => {
            let mut parameters = Map::new();
            parameters.insert(
                "properties".to_owned(),
                Value::from(format!("{{\"comment\":{}}}", json_string(text))),
            );
            Ok(Plan {
                operation: "SET TBLPROPERTIES",
                parameters,
                description: Some(Some(text.clone())),
                property: None,
                schema: None,
                configuration: None,
                protocol: None,
                partition_columns: None,
                skip: false,
            })
        }
        AlterAction::UnsetDescription => {
            let mut parameters = Map::new();
            parameters.insert("ifExists".to_owned(), Value::Bool(true));
            parameters.insert("properties".to_owned(), Value::from("[\"comment\"]"));
            Ok(Plan {
                operation: "UNSET TBLPROPERTIES",
                parameters,
                description: Some(None),
                property: None,
                schema: None,
                protocol: None,
                configuration: None,
                partition_columns: None,
                skip: false,
            })
        }
        AlterAction::SetProperty { key, value } => {
            let mut parameters = Map::new();
            parameters.insert(
                "properties".to_owned(),
                Value::from(format!("{{{}:{}}}", json_string(key), json_string(value))),
            );
            Ok(Plan {
                operation: "SET TBLPROPERTIES",
                parameters,
                description: None,
                property: Some((key.clone(), Some(value.clone()))),
                schema: None,
                protocol: None,
                configuration: None,
                partition_columns: None,
                skip: false,
            })
        }
        AlterAction::UnsetProperty(key) => {
            let mut parameters = Map::new();
            parameters.insert("ifExists".to_owned(), Value::Bool(true));
            parameters.insert(
                "properties".to_owned(),
                Value::from(format!("[{}]", json_string(key))),
            );
            Ok(Plan {
                operation: "UNSET TBLPROPERTIES",
                parameters,
                description: None,
                property: Some((key.clone(), None)),
                schema: None,
                configuration: None,
                protocol: None,
                partition_columns: None,
                skip: false,
            })
        }
        AlterAction::SupportColumnDefaults(key) => {
            let mut parameters = Map::new();
            parameters.insert(
                "properties".to_owned(),
                Value::from(format!(
                    "{{{}:\"supported\"}}",
                    json_string(&key.to_lowercase())
                )),
            );
            let read = crate::commit::protocol::Protocol::of_snapshot(snapshot);
            let protocol =
                crate::commit::protocol::close(&read, &[COLUMN_DEFAULTS.to_owned()], &[])
                    .map_err(|message| {
                        KrishivError::from(krishiv_common::error::InternalError { message })
                    })?
                    .map(|p| p.to_action()["protocol"].clone());
            Ok(Plan {
                operation: "SET TBLPROPERTIES",
                parameters,
                description: None,
                property: None,
                schema: None,
                configuration: None,
                protocol,
                partition_columns: None,
                skip: false,
            })
        }
        AlterAction::AddColumns(columns) => {
            let writer_features = WriteProtocol::of(snapshot).read.writer_features;
            let mut fields = of_struct(&snapshot.schema());
            let parameters = add_columns(
                &mut fields,
                columns,
                request,
                writer_features.as_deref().unwrap_or_default(),
                column_mapped,
            )?;
            let mut plan = finish("ADD COLUMNS", parameters, &fields, &request.table)?;
            if column_mapped && let Some(schema) = plan.schema.take() {
                // New fields get the next ids and fresh physical names.
                let mut configuration = snapshot
                    .table_configuration()
                    .metadata()
                    .configuration()
                    .clone();
                let schema =
                    crate::commit::column_mapping::assign_new_fields(schema, &mut configuration)
                        .map_err(|e| {
                            from_kernel(
                                &delta_kernel::KernelError::generic(e.to_string()),
                                &request.table,
                            )
                        })?;
                plan.schema = Some(schema);
                plan.configuration = Some(configuration);
            }
            Ok(plan)
        }
        AlterAction::SetProperties(properties) => {
            mapping::set_properties(request, snapshot, properties)
        }
        AlterAction::RenameColumn { path, to } => {
            let mut fields = of_struct(&snapshot.schema());
            mapping::rename(
                request,
                &mut fields,
                snapshot
                    .table_configuration()
                    .metadata()
                    .partition_columns(),
                column_mapped,
                path,
                to,
            )
        }
        AlterAction::DropColumns { columns, if_exists } => {
            let mut fields = of_struct(&snapshot.schema());
            mapping::drop_columns(
                request,
                &mut fields,
                snapshot
                    .table_configuration()
                    .metadata()
                    .partition_columns(),
                column_mapped,
                columns,
                *if_exists,
            )
        }
        AlterAction::ChangeColumn { path, change } => {
            let mut fields = of_struct(&snapshot.schema());
            let supported =
                crate::commit::protocol::Protocol::of_snapshot(snapshot).supports(COLUMN_DEFAULTS);
            let parameters = change_column(&mut fields, path, change, request, supported)?;
            finish("CHANGE COLUMN", parameters, &fields, &request.table)
        }
    }
}

fn finish(
    operation: &'static str,
    parameters: Map<String, Value>,
    fields: &[Fld],
    table: &str,
) -> Result<Plan, KrishivError> {
    let schema = to_struct(fields).map_err(|e| from_kernel(&e, table))?;
    Ok(Plan {
        operation,
        parameters,
        description: None,
        property: None,
        schema: Some(schema),
        configuration: None,
        protocol: None,
        partition_columns: None,
        skip: false,
    })
}

/// The writer feature of column defaults.
const COLUMN_DEFAULTS: &str = "allowColumnDefaults";

/// The field metadata of a column default.
const CURRENT_DEFAULT: &str = "CURRENT_DEFAULT";

/// `s` as a JSON string literal.
fn json_string(s: &str) -> String {
    Value::from(s).to_string()
}

/// The top-level column names, quoted, as the `proposal` of `UNRESOLVED_COLUMN`.
fn proposal(fields: &[Fld]) -> String {
    fields
        .iter()
        .map(|f| quote_parts(std::slice::from_ref(&f.name)))
        .collect::<Vec<_>>()
        .join(", ")
}

fn unresolved(fields: &[Fld], parts: &[String]) -> KrishivError {
    UnresolvedColumnWithSuggestion {
        object_name: quote_parts(parts),
        proposal: proposal(fields),
    }
    .into()
}

/// The text of a column's `operationParameters` entry: its name (the path as the schema spells
/// it), type name, nullability and metadata.
fn column_json(path: &str, ty: &Ty, nullable: bool, metadata: &[(String, String)]) -> String {
    let metadata = metadata
        .iter()
        .map(|(k, v)| format!("{}:{v}", json_string(k)))
        .collect::<Vec<_>>()
        .join(",");
    format!(
        "{{\"name\":{},\"type\":{},\"nullable\":{nullable},\"metadata\":{{{metadata}}}}}",
        json_string(path),
        json_string(&type_name(ty)),
    )
}

/// A field's metadata as sorted key and JSON-value pairs.
fn metadata_pairs(
    metadata: &std::collections::HashMap<String, MetadataValue>,
) -> Vec<(String, String)> {
    let mut pairs: Vec<(String, String)> = metadata
        .iter()
        .map(|(k, v)| (k.clone(), serde_json::to_string(v).unwrap_or_default()))
        .collect();
    pairs.sort();
    pairs
}

/// Adds `columns` to `fields` one after another, each seeing the ones before it; returns the
/// commit's `operationParameters`.
fn add_columns(
    fields: &mut Vec<Fld>,
    columns: &[NewColumn],
    request: &AlterRequest,
    writer_features: &[String],
    column_mapped: bool,
) -> Result<Map<String, Value>, KrishivError> {
    let cs = request.case_sensitive;
    let table = request.table.as_str();
    let full = |c: &NewColumn| -> Vec<String> {
        let mut path = c.parent.clone();
        path.push(c.field.name().clone());
        path
    };
    // Delta refuses NOT NULL at any depth of a new column (`DDL`-probe: `STRUCT<x: INT NOT NULL>`,
    // an array of such structs).
    if columns
        .iter()
        .any(|c| !c.field.is_nullable() || not_null_inside(c.field.data_type()))
    {
        return Err(DeltaOperationNotAllowed {
            operation: "NOT NULL in ALTER TABLE ADD COLUMNS".to_owned(),
        }
        .into());
    }
    // delta-spark adds no column with a default, with or without the feature (`DEFAULTS.json`
    // `add_column_default`): the default is set by a later `ALTER COLUMN .. SET DEFAULT`.
    if columns
        .iter()
        .any(|c| c.field.metadata().contains_key(CURRENT_DEFAULT))
    {
        return Err(WrongColumnDefaultsForDeltaAlterTableAddColumnNotSupported {}.into());
    }
    // Spark's `checkColumnNameDuplication` of the columns added together, by path component:
    // `s.z` (a field of `s`) and `` `s.z` `` (a column named so) are two names.
    let fold = |p: &[String]| -> Vec<String> {
        p.iter()
            .map(|x| if cs { x.clone() } else { x.to_lowercase() })
            .collect()
    };
    for (i, c) in columns.iter().enumerate() {
        if columns[..i]
            .iter()
            .any(|o| fold(&full(o)) == fold(&full(c)))
        {
            return Err(ColumnAlreadyExists {
                column_name: quote_parts(&full(c)),
            }
            .into());
        }
    }
    // delta-spark checks the characters of every name of the schema it commits, unless the
    // table is column mapped (the files then hold physical names).
    let invalid: Vec<String> = columns
        .iter()
        .filter(|_| !column_mapped)
        .flat_map(|c| invalid_names(&full(c), &c.field))
        .collect();
    if !invalid.is_empty() {
        return Err(DeltaInvalidCharactersInColumnNames {
            invalid_column_names: invalid.join(", "),
        }
        .into());
    }
    let mut entries = Vec::with_capacity(columns.len());
    for c in columns {
        let path = full(c);
        let parent = &c.parent;
        let located = match locate(fields, parent, cs) {
            Ok(l) => l,
            Err(Failure::Missing(i)) => return Err(unresolved(fields, &parent[..=i])),
            Err(Failure::NotStruct(i)) => {
                return Err(InvalidFieldName {
                    field_name: quote_parts(&path),
                    path: quote_parts(&parent[..i]),
                }
                .into());
            }
        };
        let snapshot_text = format!("\"STRUCT<{}>\"", sql_fields(fields));
        let Some(target) = struct_at(fields, &located.hops) else {
            return Err(InvalidFieldName {
                field_name: quote_parts(&path),
                path: quote_parts(parent),
            }
            .into());
        };
        if find(target, c.field.name(), cs).is_some() {
            return Err(FieldAlreadyExists {
                op: "add".to_owned(),
                field_names: quote_parts(&path),
                r#struct: snapshot_text,
            }
            .into());
        }
        // A collated string or a UDT carries Krishiv's own type tag in its field metadata, which
        // delta-spark reads as a plain string: refused rather than written into the log.
        if carries_type_tag(&c.field) {
            return Err(UnsupportedFeatureTableOperation {
                table_name: table.to_owned(),
                operation: "ALTER TABLE ... ADD COLUMNS of a collated string or a user-defined \
                            type column"
                    .to_owned(),
            }
            .into());
        }
        let kernel = to_kernel_field(&c.field).map_err(|e| from_kernel(&e, table))?;
        let added = tree::of_field(&kernel);
        for feature in needed_features(&added.ty) {
            if !writer_features.iter().any(|f| f == feature) {
                return Err(UnsupportedFeatureTableOperation {
                    table_name: table.to_owned(),
                    operation: format!(
                        "ALTER TABLE ... ADD COLUMNS of a column that needs the table feature \
                         {feature}, which this table does not have"
                    ),
                }
                .into());
            }
        }
        let at = match &c.position {
            None => target.len(),
            Some(Position::First) => 0,
            Some(Position::After(after)) => match find(target, after, cs) {
                Some(i) => i + 1,
                None => {
                    return Err(FieldNotFound {
                        field_name: quote_parts(std::slice::from_ref(c.field.name())),
                        fields: target
                            .iter()
                            .map(|f| f.name.as_str())
                            .collect::<Vec<_>>()
                            .join(", "),
                    }
                    .into());
                }
            },
        };
        let position = match (&c.position, at) {
            (None, _) => None,
            (Some(Position::First), _) => Some("FIRST".to_owned()),
            (Some(Position::After(_)), i) => Some(format!("AFTER {}", target[i - 1].name)),
        };
        // The column as Spark has it before the table's `CHAR`/`VARCHAR` become strings.
        let declared = c.field.metadata().get(CHAR_VARCHAR);
        let ty_name = match declared {
            Some(d) => json_string(d),
            None => json_string(&type_name(&added.ty)),
        };
        let metadata = metadata_pairs(
            &added
                .metadata
                .iter()
                .filter(|(k, _)| k.as_str() != CHAR_VARCHAR)
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        )
        .iter()
        .map(|(k, v)| format!("{}:{v}", json_string(k)))
        .collect::<Vec<_>>()
        .join(",");
        let mut entry = format!(
            "{{\"column\":{{\"name\":{},\"type\":{ty_name},\"nullable\":true,\"metadata\":{{{metadata}}}}}",
            json_string(&history_name(&path)),
        );
        if let Some(p) = position {
            entry.push_str(&format!(",\"position\":{}", json_string(&p)));
        }
        entry.push('}');
        entries.push(entry);
        target.insert(at, added);
    }
    let mut parameters = Map::new();
    parameters.insert(
        "columns".to_owned(),
        Value::from(format!("[{}]", entries.join(","))),
    );
    Ok(parameters)
}

/// The characters a Delta column name may not hold without column mapping.
const INVALID_NAME_CHARS: &[char] = &[' ', ',', ';', '{', '}', '(', ')', '\n', '\t', '='];

/// The path of `field` and of every field inside its type (joined by dots, as delta-spark's
/// `invalidColumnNames` prints them) whose name holds a character of [`INVALID_NAME_CHARS`].
fn invalid_names(path: &[String], field: &Field) -> Vec<String> {
    use arrow_schema::DataType as Arrow;
    fn inside(parent: &[String], t: &Arrow, out: &mut Vec<String>) {
        match t {
            Arrow::Struct(fields) => {
                for f in fields {
                    let mut p = parent.to_vec();
                    p.push(f.name().clone());
                    if f.name().contains(INVALID_NAME_CHARS) {
                        out.push(p.join("."));
                    }
                    inside(&p, f.data_type(), out);
                }
            }
            Arrow::List(f) | Arrow::LargeList(f) | Arrow::FixedSizeList(f, _) => {
                inside(parent, f.data_type(), out);
            }
            Arrow::Map(f, _) => inside(parent, f.data_type(), out),
            _ => {}
        }
    }
    let mut out = Vec::new();
    if field.name().contains(INVALID_NAME_CHARS) {
        out.push(path.join("."));
    }
    inside(path, field.data_type(), &mut out);
    out
}

/// Whether a struct field inside `t` (through arrays and maps) is NOT NULL.
fn not_null_inside(t: &arrow_schema::DataType) -> bool {
    use arrow_schema::DataType as Arrow;
    match t {
        Arrow::Struct(fields) => fields
            .iter()
            .any(|f| !f.is_nullable() || not_null_inside(f.data_type())),
        Arrow::List(f) | Arrow::LargeList(f) | Arrow::FixedSizeList(f, _) => {
            not_null_inside(f.data_type())
        }
        // A map's entries are a struct of a key that is never null.
        Arrow::Map(f, _) => match f.data_type() {
            Arrow::Struct(kv) => {
                kv.iter().any(|x| not_null_inside(x.data_type()))
                    || kv.get(1).is_some_and(|v| !v.is_nullable())
            }
            _ => false,
        },
        _ => false,
    }
}

/// A column path as delta-spark's history prints it: the parts joined by dots, a part that
/// holds a dot in backquotes (`` s.`q.r` ``).
fn history_name(parts: &[String]) -> String {
    parts
        .iter()
        .map(|p| {
            if p.contains('.') {
                format!("`{p}`")
            } else {
                p.clone()
            }
        })
        .collect::<Vec<_>>()
        .join(".")
}

/// Whether `field` or a field inside its type has Krishiv's `krishiv.spark_type` tag, or an
/// Arrow extension name (a Variant): neither is a Delta type.
fn carries_type_tag(field: &Field) -> bool {
    use arrow_schema::DataType as Arrow;
    field
        .metadata()
        .contains_key(krishiv_types::arrow::SPARK_TYPE_METADATA_KEY)
        || field.metadata().contains_key("ARROW:extension:name")
        || match field.data_type() {
            Arrow::Struct(fields) => fields.iter().any(|f| carries_type_tag(f)),
            Arrow::List(f)
            | Arrow::LargeList(f)
            | Arrow::ListView(f)
            | Arrow::LargeListView(f)
            | Arrow::FixedSizeList(f, _)
            | Arrow::Map(f, _) => carries_type_tag(f),
            Arrow::Dictionary(_, v) => carries_type_tag(&Field::new("v", (**v).clone(), true)),
            _ => false,
        }
}

/// The table features the column type `ty` needs.
fn needed_features(ty: &Ty) -> Vec<&'static str> {
    use delta_kernel::schema::{DataType, PrimitiveType};
    match ty {
        Ty::Leaf(DataType::Primitive(PrimitiveType::TimestampNtz)) => vec!["timestampNtz"],
        Ty::Leaf(DataType::Variant(_)) => vec!["variantType"],
        Ty::Leaf(_) => Vec::new(),
        Ty::Struct(fields) => fields.iter().flat_map(|f| needed_features(&f.ty)).collect(),
        Ty::Array(e, _) => needed_features(e),
        Ty::Map(k, v, _) => needed_features(k)
            .into_iter()
            .chain(needed_features(v))
            .collect(),
    }
}

/// Changes the column `path` of `fields`; returns the commit's `operationParameters`.
fn change_column(
    fields: &mut Vec<Fld>,
    path: &[String],
    change: &ColumnChange,
    request: &AlterRequest,
    defaults_supported: bool,
) -> Result<Map<String, Value>, KrishivError> {
    let cs = request.case_sensitive;
    let located = match locate(fields, path, cs) {
        Ok(l) => l,
        Err(Failure::Missing(i) | Failure::NotStruct(i)) => {
            return Err(unresolved(fields, &path[..=i]));
        }
    };
    let written = path.join(".");
    let refused = |what: &str| -> KrishivError {
        UnsupportedFeatureTableOperation {
            table_name: request.table.clone(),
            operation: format!(
                "ALTER COLUMN ... {what} of an array element or a map key or value on a Delta \
                 table"
            ),
        }
        .into()
    };
    match change {
        ColumnChange::SetNotNull => {
            let Some((_, nullable)) = ty_at(fields, &located.hops) else {
                return Err(unresolved(fields, path));
            };
            // delta-spark 4.4.1 never turns a nullable column into a NOT NULL one (the oracle
            // run: even an empty table); a NOT NULL column is committed again as it is.
            if nullable {
                return Err(LegacyErrorTemp2330 {
                    field_name: written,
                }
                .into());
            }
        }
        ColumnChange::DropNotNull => {
            let field = field_at(fields, &located.hops).ok_or_else(|| refused("DROP NOT NULL"))?;
            field.nullable = true;
        }
        ColumnChange::Comment(text) => {
            let field = field_at(fields, &located.hops).ok_or_else(|| refused("COMMENT"))?;
            field
                .metadata
                .insert(COMMENT.to_owned(), MetadataValue::String(text.clone()));
        }
        ColumnChange::SetDefault(text) => {
            if !defaults_supported {
                return Err(WrongColumnDefaultsForDeltaFeatureNotEnabled {
                    command_type: "ALTER TABLE".to_owned(),
                }
                .into());
            }
            let field = field_at(fields, &located.hops).ok_or_else(|| refused("SET DEFAULT"))?;
            field.metadata.insert(
                CURRENT_DEFAULT.to_owned(),
                MetadataValue::String(text.clone()),
            );
        }
        // Dropping a default that is not there still commits (`DEFAULTS.json`
        // `alter_set_drop_default`).
        ColumnChange::DropDefault => {
            let field = field_at(fields, &located.hops).ok_or_else(|| refused("DROP DEFAULT"))?;
            field.metadata.remove(CURRENT_DEFAULT);
        }
    }
    let name = history_name(&located.names);
    let column = match field_at(fields, &located.hops) {
        Some(f) => column_json(&name, &f.ty, f.nullable, &metadata_pairs(&f.metadata)),
        None => match ty_at(fields, &located.hops) {
            Some((ty, nullable)) => column_json(&name, ty, nullable, &[]),
            None => return Err(unresolved(fields, path)),
        },
    };
    let mut parameters = Map::new();
    parameters.insert("column".to_owned(), Value::from(column));
    Ok(parameters)
}
