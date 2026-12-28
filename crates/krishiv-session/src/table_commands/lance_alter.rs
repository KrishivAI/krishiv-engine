// SPDX-License-Identifier: Apache-2.0
//! `ALTER TABLE` on a Lance table (feature `lance`): one statement commits one version, then the
//! catalog entry follows the table.
//!
//! lance-spark 0.9.0 takes only `SET`/`UNSET TBLPROPERTIES` and the table comment
//! (`tests/fixtures/lance-spark-0.9.0/ALTER.json`). The column changes here follow Spark's own
//! rules for a table that supports them. Type changes and default values are refused by name.

use krishiv_common::error::NotSupportedChangeSameColumn;
use krishiv_connectors_lance::alter::{
    AlterAction, AlterRequest, ColumnChange, NewColumn, Position, names_match,
};
use krishiv_sql::ast::ColumnDef;
use krishiv_types::{Metadata, StructField, StructType};

use super::column_path::{one_part, path_of};
use super::*;

/// The table property and config key of a table's comment.
const COMMENT: &str = "comment";

/// Whether `action` changes only what the table's own metadata holds: every other `ALTER` on a
/// Lance table keeps its ordinary refusal.
fn lance_alter_action(action: &AlterTableAction) -> bool {
    matches!(
        action,
        AlterTableAction::AddColumns(..)
            | AlterTableAction::DropColumns(..)
            | AlterTableAction::RenameColumn { .. }
            | AlterTableAction::ChangeColumn { .. }
            | AlterTableAction::AlterColumn { .. }
            | AlterTableAction::CommentOnColumns { .. }
            | AlterTableAction::SetComment(_)
            | AlterTableAction::SetTblProperties(_)
            | AlterTableAction::UnsetTblProperties { .. }
    ) || super::lance_index::index_operation(action).is_some()
}

/// The refusal by name of an `operation` a Lance table does not take.
fn refused(name: &TableName, operation: &str) -> KrishivError {
    UnsupportedFeatureTableOperation {
        table_name: name.quoted(),
        operation: operation.to_owned(),
    }
    .into()
}

/// `column` as an Arrow field whose comment is where the connector looks for it.
fn new_field(column: &StoreColumn) -> Result<arrow_schema::Field, KrishivError> {
    let mut field = StructField::new(
        column.name.clone(),
        column.data_type.clone(),
        column.nullable,
    );
    if let Some(comment) = &column.comment {
        field = field.with_metadata(Metadata::with_comment(comment.clone()));
    }
    match DataType::Struct(StructType::new(vec![field])).to_arrow() {
        arrow_schema::DataType::Struct(fields) => fields.first().map(|f| f.as_ref().clone()),
        _ => None,
    }
    .ok_or_else(|| crate::table_root::internal("a new column without an Arrow field"))
}

/// The columns of an `ADD COLUMNS`.
fn new_columns(
    defs: &[ColumnDef],
    positions: &[Option<ChangeColumnAction>],
    table: &CatalogTable,
    name: &TableName,
) -> Result<Vec<NewColumn>, KrishivError> {
    if table.collation.is_some_and(|c| !c.is_utf8_binary()) {
        return Err(refused(
            name,
            "ALTER TABLE ... ADD COLUMNS with a default collation",
        ));
    }
    defs.iter()
        .zip(positions)
        .map(|(def, position)| {
            if def.default.is_some() {
                return Err(refused(name, "ALTER TABLE ... ADD COLUMNS with a DEFAULT"));
            }
            if def.generated.is_some() || !def.constraints.is_empty() {
                return Err(refused(
                    name,
                    "ALTER TABLE ... ADD COLUMNS with GENERATED or a constraint",
                ));
            }
            let mut parent = path_of(&def.name)?;
            let leaf = parent.pop().unwrap_or_default();
            let mut column =
                StoreColumn::declared(leaf, &def.data_type, None, def.comment.clone())?;
            column.nullable = !def.not_null;
            // The entry keeps a length under its top-level column; one inside a struct that
            // is already there has no place in it, and would not be checked.
            if !parent.is_empty() && column.char_varchar.is_some() {
                return Err(refused(
                    name,
                    "ALTER TABLE ... ADD COLUMNS with CHAR or VARCHAR inside a struct",
                ));
            }
            Ok(NewColumn {
                parent,
                field: new_field(&column)?,
                position: match position {
                    None => None,
                    Some(p) => Some(
                        moved(p)?.ok_or_else(|| refused(name, "ALTER TABLE ... ADD COLUMNS"))?,
                    ),
                },
            })
        })
        .collect()
}

/// The place `action` names, if it is `FIRST` or `AFTER`.
fn moved(action: &ChangeColumnAction) -> Result<Option<Position>, KrishivError> {
    Ok(match action {
        ChangeColumnAction::First => Some(Position::First),
        ChangeColumnAction::After(after) => Some(Position::After(one_part(
            after,
            "a dotted name after AFTER",
        )?)),
        _ => None,
    })
}

/// A column's path and its new comment (`None` drops it).
type ColumnComment = (Vec<String>, Option<String>);

/// The comments of a `COMMENT ON COLUMN` or an `ALTER COLUMN` list; a column named twice is
/// Spark's `NOT_SUPPORTED_CHANGE_SAME_COLUMN`.
fn column_comments(
    columns: &[(ColumnName, Option<String>)],
    name: &TableName,
    case_sensitive: bool,
) -> Result<Vec<ColumnComment>, KrishivError> {
    let mut comments: Vec<ColumnComment> = Vec::with_capacity(columns.len());
    for (column, comment) in columns {
        let path = path_of(column)?;
        let same = |seen: &[String]| {
            seen.len() == path.len()
                && seen
                    .iter()
                    .zip(&path)
                    .all(|(a, b)| names_match(a, b, case_sensitive))
        };
        if comments.iter().any(|(seen, _)| same(seen)) {
            return Err(NotSupportedChangeSameColumn {
                table: name.quoted(),
                field_name: crate::call::quote_all(&path),
            }
            .into());
        }
        comments.push((path, comment.clone()));
    }
    Ok(comments)
}

/// What `action` asks of the Lance table `table`.
fn asked(
    action: &AlterTableAction,
    table: &CatalogTable,
    name: &TableName,
    original: &str,
    case_sensitive: bool,
) -> Result<AlterAction, KrishivError> {
    Ok(match action {
        AlterTableAction::SetComment(comment) => AlterAction::TableComment(comment.clone()),
        AlterTableAction::SetTblProperties(props) => AlterAction::Properties(
            options_of(props, original)
                .into_iter()
                .map(|(k, v)| (k, Some(v)))
                .collect(),
        ),
        AlterTableAction::UnsetTblProperties { keys, .. } => AlterAction::Properties(
            options_of(keys, original)
                .into_keys()
                .map(|k| (k, None))
                .collect(),
        ),
        AlterTableAction::AddColumns(defs, positions) => {
            AlterAction::AddColumns(new_columns(defs, positions, table, name)?)
        }
        AlterTableAction::DropColumns(columns, if_exists) => AlterAction::DropColumns {
            paths: columns.iter().map(path_of).collect::<Result<_, _>>()?,
            if_exists: *if_exists,
        },
        AlterTableAction::RenameColumn { from, to, .. } => AlterAction::RenameColumn {
            path: path_of(from)?,
            name: one_part(to, "a dotted name after RENAME COLUMN .. TO")?,
        },
        AlterTableAction::CommentOnColumns { columns, .. } => {
            AlterAction::CommentColumns(column_comments(columns, name, case_sensitive)?)
        }
        AlterTableAction::ChangeColumn {
            name: column,
            action,
            ..
        } => AlterAction::ChangeColumn {
            path: path_of(column)?,
            change: match action {
                ChangeColumnAction::Comment(c) => ColumnChange::Comment(c.clone()),
                ChangeColumnAction::SetNotNull => ColumnChange::SetNotNull,
                ChangeColumnAction::DropNotNull => ColumnChange::DropNotNull,
                ChangeColumnAction::Type(_) => {
                    return Err(refused(name, "ALTER TABLE ... ALTER COLUMN ... TYPE"));
                }
                place => ColumnChange::Move(
                    moved(place)?.ok_or_else(|| refused(name, "ALTER TABLE ... ALTER COLUMN"))?,
                ),
            },
        },
        AlterTableAction::AlterColumn {
            name: column,
            action,
            ..
        } => AlterAction::ChangeColumn {
            path: path_of(column)?,
            change: match action {
                AlterColumnAction::Comment(c) => ColumnChange::Comment(c.clone()),
                AlterColumnAction::SetNotNull => ColumnChange::SetNotNull,
                AlterColumnAction::DropNotNull => ColumnChange::DropNotNull,
                _ => return Err(refused(name, "ALTER TABLE ... ALTER COLUMN ... DEFAULT")),
            },
        },
        _ => return Err(refused(name, "ALTER TABLE")),
    })
}

/// The entry's columns after `action`, for a table that now has the columns `now`. An entry
/// column keeps what only the entry knows (such as a declared `VARCHAR` length), under its new
/// name after a rename.
fn entry_columns(
    old: &[StoreColumn],
    now: &[StructField],
    action: &AlterAction,
    case_sensitive: bool,
) -> Vec<StoreColumn> {
    let old_name = |new: &str| match action {
        AlterAction::RenameColumn { path, name } if name == new => match path.as_slice() {
            [from] => from.clone(),
            _ => new.to_owned(),
        },
        _ => new.to_owned(),
    };
    now.iter()
        .map(|field| {
            let before = old_name(field.name());
            let mut column = old
                .iter()
                .find(|c| names_match(&c.name, &before, case_sensitive))
                .cloned()
                .unwrap_or_else(|| {
                    StoreColumn::plain(
                        field.name().to_owned(),
                        field.data_type().clone(),
                        field.nullable(),
                    )
                });
            column.name = field.name().to_owned();
            column.data_type = field.data_type().clone();
            column.nullable = field.nullable();
            column.comment = field.metadata().comment().map(str::to_owned);
            column
        })
        .collect()
}

/// Gives each new top-level column the `CHAR` / `VARCHAR` length it was declared with: the
/// table itself holds a plain string.
fn keep_lengths(
    columns: &mut [StoreColumn],
    defs: &[ColumnDef],
    case_sensitive: bool,
) -> Result<(), KrishivError> {
    for def in defs {
        let path = path_of(&def.name)?;
        let [leaf] = path.as_slice() else { continue };
        let declared = StoreColumn::declared(leaf.clone(), &def.data_type, None, None)?;
        if let Some(column) = columns
            .iter_mut()
            .find(|c| names_match(&c.name, leaf, case_sensitive))
        {
            column.char_varchar = declared.char_varchar;
        }
    }
    Ok(())
}

impl Session {
    /// The Lance table `name` when it is one and `a` changes its metadata: opened as a read
    /// command is (every other `ALTER` on it is refused by name).
    pub(super) fn lance_alterable(
        &self,
        a: &AlterTable,
        name: &TableName,
        operation: &str,
        env: &QueryEnv,
    ) -> Result<Option<Arc<CatalogTable>>, KrishivError> {
        let lance = lance_alter_action(&a.action)
            && self
                .state
                .catalog
                .store
                .table(&name.namespace, &name.name)
                .is_some_and(|t| is_lance_table(&t));
        lance
            .then(|| self.table_for_read_command(name, operation, env))
            .transpose()
    }

    /// `a` on the Lance table `table`, named `name`.
    ///
    /// # Errors
    /// The refusals by name of what a Lance table does not take; Spark's analysis errors for
    /// names; a commit that lost to another writer.
    pub(super) async fn alter_lance_table(
        &self,
        a: &AlterTable,
        name: &TableName,
        table: &Arc<CatalogTable>,
        original: &str,
        env: &QueryEnv,
    ) -> Result<DataFrame, KrishivError> {
        let case_sensitive = env.analysis.conf.case_sensitive;
        let request = Arc::new(AlterRequest {
            action: asked(&a.action, table, name, original, case_sensitive)?,
            table: name.quoted(),
            case_sensitive,
        });
        let source = crate::catalog::table_source(table);
        env.catalog
            .lance()
            .alter(&source, Arc::clone(&request))
            .await?;
        // A cached frame over the table reads the old version, whatever the entry's update does.
        self.refresh_files();
        let mut changed = (**table).clone();
        match &request.action {
            AlterAction::TableComment(comment) => changed.comment.clone_from(comment),
            AlterAction::Properties(entries) => {
                for (key, value) in entries {
                    if key == COMMENT {
                        changed.comment.clone_from(value);
                    } else if let Some(value) = value {
                        changed.properties.insert(key.clone(), value.clone());
                    } else {
                        changed.properties.remove(key);
                    }
                }
            }
            action => {
                // A new query reads the new version.
                let now = self.query_env().catalog.lance().fields(&source).await?;
                changed.columns = entry_columns(&table.columns, &now, action, case_sensitive);
                if let AlterTableAction::AddColumns(defs, _) = &a.action {
                    keep_lengths(&mut changed.columns, defs, case_sensitive)?;
                }
                // A dropped or renamed column's statistics must not come back with its name.
                if matches!(
                    action,
                    AlterAction::DropColumns { .. } | AlterAction::RenameColumn { .. }
                ) {
                    let kept = &changed.columns;
                    changed.column_stats.retain(|column, _| {
                        let same = |c: &StoreColumn| names_match(&c.name, column, case_sensitive);
                        kept.iter().any(same) && table.columns.iter().any(same)
                    });
                }
            }
        }
        if !self.state.catalog.store.replace_table(table, changed) {
            return Err(concurrent_change(name));
        }
        self.empty_frame().await
    }
}
