// SPDX-License-Identifier: Apache-2.0
//! `ALTER TABLE` and `COMMENT ON TABLE` on a Delta table (DBT-E3, for dbt's `persist_docs` and
//! `on_schema_change`): the table comment, column comments, `ADD COLUMNS` and the nullability of
//! a column. Each is one metadata-only commit of the connector
//! ([`krishiv_connectors_delta::table::DeltaTable::alter`]); every other `ALTER` stays refused by
//! name. The oracle is `tests/fixtures/delta-4.4.1/DDL.json`.

use krishiv_connectors_delta::alter::{
    AlterAction, AlterRequest, ColumnChange, NewColumn, Position, names_match,
};

use krishiv_sql::ast::ColumnDef;

use super::delta::log_field;
use super::*;

/// What a statement asks of a Delta table.
enum Ask {
    /// The comment of the table.
    Comment(Option<String>),
    /// New columns, each with its position.
    Add(Vec<(Vec<String>, StoreColumn, Option<Position>)>),
    /// A change of the column at `path` (one part for a top-level column).
    Column {
        path: Vec<String>,
        change: ColumnChange,
    },
    /// `SET TBLPROPERTIES` of the column mapping mode (and protocol versions).
    Properties(Vec<(String, String)>),
    /// `RENAME COLUMN`.
    Rename { path: Vec<String>, to: String },
    /// `DROP COLUMN [IF EXISTS]`.
    Drop {
        columns: Vec<Vec<String>>,
        if_exists: bool,
    },
}

/// Whether `action` is one a Delta table takes (the rest are refused by name); the keys of a
/// `TBLPROPERTIES` are not looked at here.
pub(super) fn delta_alter_action(action: &AlterTableAction) -> bool {
    match action {
        AlterTableAction::AddColumns(..)
        | AlterTableAction::SetComment(_)
        | AlterTableAction::SetTblProperties(_)
        | AlterTableAction::RenameColumn { .. }
        | AlterTableAction::DropColumns(..)
        | AlterTableAction::UnsetTblProperties { .. } => true,
        AlterTableAction::ChangeColumn { action, .. } => matches!(
            action,
            ChangeColumnAction::Comment(_)
                | ChangeColumnAction::SetNotNull
                | ChangeColumnAction::DropNotNull
        ),
        AlterTableAction::AlterColumn { action, .. } => matches!(
            action,
            AlterColumnAction::Comment(_)
                | AlterColumnAction::SetNotNull
                | AlterColumnAction::DropNotNull
        ),
        _ => false,
    }
}

impl Session {
    /// The Delta table `name` when it is one and `a` is metadata DDL it takes: opened as a read
    /// command is (every other `ALTER` on it is refused by name, as before).
    pub(super) fn delta_alterable(
        &self,
        a: &AlterTable,
        name: &TableName,
        operation: &str,
        env: &QueryEnv,
    ) -> Result<Option<Arc<CatalogTable>>, KrishivError> {
        let delta = delta_alter_action(&a.action)
            && self
                .state
                .catalog
                .store
                .table(&name.namespace, &name.name)
                .is_some_and(|t| is_delta_table(&t));
        delta
            .then(|| self.table_for_read_command(name, operation, env))
            .transpose()
    }

    /// `a` on the Delta table `table`, named `name`.
    ///
    /// # Errors
    /// The refusals by name of what a Delta table does not take; the connector's errors
    /// (Spark's analysis errors for names, the writer allow-list, conflicts).
    pub(super) async fn alter_delta_table(
        &self,
        a: &AlterTable,
        name: &TableName,
        table: &Arc<CatalogTable>,
        original: &str,
        env: &QueryEnv,
    ) -> Result<DataFrame, KrishivError> {
        let refused = |what: &str| delta_write_refused(name.quoted(), what);
        let ask = match &a.action {
            AlterTableAction::SetComment(comment) => {
                // `COMMENT ON TABLE .. IS NULL` writes an empty description.
                Ask::Comment(Some(comment.clone().unwrap_or_default()))
            }
            AlterTableAction::SetTblProperties(props) => {
                let props = options_of(props, original);
                match props.iter().collect::<Vec<_>>().as_slice() {
                    [(k, v)] if k.as_str() == "comment" => Ask::Comment(Some((*v).clone())),
                    _ => Ask::Properties(
                        props
                            .into_iter()
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect(),
                    ),
                }
            }
            AlterTableAction::UnsetTblProperties { keys, .. } => {
                let keys = options_of(keys, original);
                if keys.len() == 1 && keys.contains_key("comment") {
                    Ask::Comment(None)
                } else {
                    return Err(refused("ALTER TABLE"));
                }
            }
            AlterTableAction::RenameColumn { from, to, .. } => Ask::Rename {
                path: path_of(from)?,
                to: ident_of(to)?,
            },
            AlterTableAction::DropColumns(columns, if_exists) => Ask::Drop {
                columns: columns.iter().map(path_of).collect::<Result<_, _>>()?,
                if_exists: *if_exists,
            },
            AlterTableAction::AddColumns(defs, positions) => {
                self.delta_new_columns(defs, positions, table, name)?
            }
            AlterTableAction::ChangeColumn {
                name: column,
                action,
                ..
            } => {
                let change = match action {
                    ChangeColumnAction::Comment(c) => ColumnChange::Comment(c.clone()),
                    ChangeColumnAction::SetNotNull => ColumnChange::SetNotNull,
                    _ => ColumnChange::DropNotNull,
                };
                Ask::Column {
                    path: path_of(column)?,
                    change,
                }
            }
            AlterTableAction::AlterColumn {
                name: column,
                action,
                ..
            } => {
                let change = match action {
                    AlterColumnAction::Comment(c) => ColumnChange::Comment(c.clone()),
                    AlterColumnAction::SetNotNull => ColumnChange::SetNotNull,
                    _ => ColumnChange::DropNotNull,
                };
                Ask::Column {
                    path: path_of(column)?,
                    change,
                }
            }
            _ => return Err(refused("ALTER TABLE")),
        };
        let request = AlterRequest {
            action: match &ask {
                Ask::Comment(Some(text)) => AlterAction::SetDescription(text.clone()),
                Ask::Comment(None) => AlterAction::UnsetDescription,
                Ask::Add(columns) => AlterAction::AddColumns(
                    columns
                        .iter()
                        .map(|(parent, c, position)| NewColumn {
                            parent: parent.clone(),
                            field: log_field(c),
                            position: position.clone(),
                        })
                        .collect(),
                ),
                Ask::Column { path, change } => AlterAction::ChangeColumn {
                    path: path.clone(),
                    change: change.clone(),
                },
                Ask::Properties(props) => AlterAction::SetProperties(props.clone()),
                Ask::Rename { path, to } => AlterAction::RenameColumn {
                    path: path.clone(),
                    to: to.clone(),
                },
                Ask::Drop { columns, if_exists } => AlterAction::DropColumns {
                    columns: columns.clone(),
                    if_exists: *if_exists,
                },
            },
            table: name.quoted(),
            case_sensitive: env.analysis.conf.case_sensitive,
            user_metadata: crate::conf::get(&env.config, super::row_level::USER_METADATA_CONF),
        };
        let source = crate::catalog::table_source(table);
        let label = Some(format!("{}.{}", table.namespace, table.name));
        env.catalog
            .delta
            .open(&source, label.clone())
            .await?
            .alter(&request)
            .await?;
        // The log has the new schema: a cached frame over the table reads the old one, whatever
        // the catalog reconciliation below does.
        self.refresh_files();
        // The log has the change: the entry follows it (a new query reads the new version).
        let mut changed = (**table).clone();
        match &ask {
            Ask::Comment(comment) => changed.comment.clone_from(comment),
            Ask::Add(_)
            | Ask::Column { .. }
            | Ask::Properties(_)
            | Ask::Rename { .. }
            | Ask::Drop { .. } => {
                let fresh = self.query_env();
                let logged = fresh.catalog.delta.columns(&source, label).await?;
                changed.columns = logged
                    .iter()
                    .map(|l| {
                        let known = |c: &&StoreColumn| c.name == l.name;
                        let mut column = match (
                            table.columns.iter().find(known),
                            match &ask {
                                Ask::Add(added) => added
                                    .iter()
                                    .filter(|(parent, _, _)| parent.is_empty())
                                    .map(|(_, c, _)| c)
                                    .find(known),
                                _ => None,
                            },
                        ) {
                            (Some(old), _) => old.clone(),
                            (None, Some(new)) => new.clone(),
                            (None, None) => {
                                StoreColumn::plain(l.name.clone(), l.data_type.clone(), l.nullable)
                            }
                        };
                        column.data_type = l.data_type.clone();
                        column.nullable = l.nullable;
                        column
                    })
                    .collect();
                if let Ask::Column {
                    path,
                    change: ColumnChange::Comment(text),
                } = &ask
                    && let [column] = path.as_slice()
                    && let Some(c) = changed
                        .columns
                        .iter_mut()
                        .find(|c| names_match(&c.name, column, env.analysis.conf.case_sensitive))
                {
                    c.comment = Some(text.clone());
                }
            }
        }
        if !self.state.catalog.store.replace_table(table, changed) {
            return Err(concurrent_change(name));
        }
        self.empty_frame().await
    }

    /// The columns of an `ADD COLUMNS` as a Delta table takes them: a nullable top-level column
    /// of the declared type, comment and position.
    fn delta_new_columns(
        &self,
        defs: &[ColumnDef],
        positions: &[Option<ChangeColumnAction>],
        table: &CatalogTable,
        name: &TableName,
    ) -> Result<Ask, KrishivError> {
        let refused = |what: &str| delta_write_refused(name.quoted(), what);
        if table.collation.is_some_and(|c| !c.is_utf8_binary()) {
            return Err(refused(
                "ALTER TABLE ... ADD COLUMNS with a default collation",
            ));
        }
        let mut added = Vec::with_capacity(defs.len());
        for (def, position) in defs.iter().zip(positions) {
            if def.default.is_some() || def.generated.is_some() || !def.constraints.is_empty() {
                return Err(refused(
                    "ALTER TABLE ... ADD COLUMNS with DEFAULT, GENERATED or a constraint",
                ));
            }
            let mut path = path_of(&def.name)?;
            let leaf = path.pop().unwrap_or_default();
            let mut column =
                StoreColumn::declared(leaf, &def.data_type, None, def.comment.clone())?;
            column.nullable = !def.not_null;
            let position = match position {
                None => None,
                Some(ChangeColumnAction::First) => Some(Position::First),
                Some(ChangeColumnAction::After(after)) => Some(Position::After(ident_of(after)?)),
                Some(_) => return Err(refused("ALTER TABLE ... ADD COLUMNS")),
            };
            added.push((path, column, position));
        }
        Ok(Ask::Add(added))
    }
}

/// The name a statement writes for a column: one part, or the parts of a dotted path.
fn path_of(column: &ColumnName) -> Result<Vec<String>, KrishivError> {
    match column {
        ColumnName::Ident(i) => Ok(vec![i.value.clone()]),
        ColumnName::Path(parts) => Ok(parts.iter().map(|p| p.value.clone()).collect()),
        _ => Err(unsupported("IDENTIFIER() column names")),
    }
}

/// The name `AFTER` writes: a sibling, one part.
fn ident_of(column: &ColumnName) -> Result<String, KrishivError> {
    match path_of(column)?.as_slice() {
        [one] => Ok(one.clone()),
        _ => Err(unsupported("a dotted name after AFTER")),
    }
}
