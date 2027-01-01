// SPDX-License-Identifier: Apache-2.0
//! `ALTER TABLE` columns, properties, partition fields, write order and identifier fields, and `COMMENT ON TABLE`, on
//! a table of a declared Iceberg catalog: the statement becomes the plan's table changes, which the catalog's internal
//! procedure `__alter_table` checks against the table's current metadata and commits. Nothing about the schema is
//! resolved here.

use krishiv_common::error::{ErrorClass, KrishivError, TableOrViewNotFound};
use krishiv_plan::analyzer::{ColumnPosition, TableChange};
use krishiv_plan::procedure::{ProcedureContext, ProcedureValue};
use krishiv_sql::ast::{
    AlterColumnAction, AlterTable, AlterTableAction, ChangeColumnAction, ColumnDef, ColumnName,
    Expr,
};

mod fields;

use super::options::options_of;
use super::unsupported;
use crate::dataframe::DataFrame;
use crate::session::Session;
use crate::store::StoreColumn;

/// The connector's procedure for these statements.
const ALTER_TABLE: &str = "__alter_table";

impl Session {
    /// Runs `a` on the table `parts` of a declared catalog.
    pub(crate) async fn exec_declared_alter(
        &self,
        a: &AlterTable,
        parts: &[String],
        original: &str,
    ) -> Result<DataFrame, KrishivError> {
        let [catalog, .., _] = parts else {
            return Err(unsupported("ALTER TABLE on a table without a catalog"));
        };
        let refused = || {
            unsupported(&format!(
                "ALTER TABLE on a table of the catalog `{catalog}`"
            ))
        };
        let not_found = || -> KrishivError {
            TableOrViewNotFound {
                // Iceberg's own statements name the table without its catalog and without quotes.
                relation_name: match a.action {
                    AlterTableAction::PartitionField(_)
                    | AlterTableAction::WriteOrder(_)
                    | AlterTableAction::IdentifierFields(_) => {
                        parts.get(1..).unwrap_or_default().join(".")
                    }
                    _ => crate::call::quote_all(parts),
                },
                search_path: self.search_path(),
            }
            .into()
        };
        if parts.len() < 3 {
            // No namespace: with two parts, `table_ident` would read the catalog's name as one.
            return Err(not_found());
        }
        // The full name: `table_ident` drops a first part that is the catalog's name, so a namespace of that name
        // would be lost without the catalog before it.
        let shown = crate::call::quote_all(parts);
        let statement = Statement {
            original,
            catalog,
            table: &shown,
            case_sensitive: self.query_env().analysis.conf.case_sensitive,
        };
        let changes = changes_of(&a.action, &statement)?;
        let changes =
            krishiv_plan::analyzer::table_changes_to_json(&changes).ok_or_else(refused)?;
        let args = vec![
            ProcedureValue::String(shown.clone()),
            ProcedureValue::String(changes),
            ProcedureValue::Boolean(statement.case_sensitive),
        ];
        let view = self.declared_catalogs();
        let Some(built) = view.built(catalog) else {
            return Err(refused());
        };
        let (built, caller) = built?;
        let id = crate::call::table_ident(catalog, &shown)?;
        self.authorize_privilege(
            &krishiv_plan::analyzer::Securable::Table(id.clone()),
            krishiv_plan::analyzer::Privilege::Modify,
            krishiv_sql::StatementClass::Ddl,
        )
        .await?;
        // Spark finds no table under the name of a view the catalog stores.
        let found = self.declared_view_catalogs().catalog(catalog);
        if let Some(views) = found.as_ref().and_then(|c| c.as_sql_views()) {
            let form = krishiv_plan::analyzer::NameForm {
                case_sensitive: statement.case_sensitive,
                qualified: true,
                temporary_only: false,
            };
            if views.load_view(&id, form).await?.is_some() {
                return Err(not_found());
            }
        }
        let mut inputs = self.procedure_inputs();
        if view.confines() {
            inputs = crate::catalog::confined_inputs(
                inputs,
                &[catalog.clone(), "system".to_owned(), ALTER_TABLE.to_owned()],
            )?;
        }
        let procedure = built
            .load_procedure(&caller, inputs, ALTER_TABLE)
            .await
            .map_err(|e| match e.error_class() {
                ErrorClass::MissingCatalogAbilityProcedures => refused(),
                _ => e,
            })?
            .ok_or_else(refused)?;
        let ctx = ProcedureContext::new(
            catalog.clone(),
            Some(std::sync::Arc::clone(&self.state.memory)),
        );
        let result = procedure.call(&ctx, args).await;
        // Whatever the result: a commit whose outcome is unknown may have changed the table.
        built.invalidate(&caller, &id);
        self.state.cache.invalidate_table(&parts.join("."));
        result.map_err(|e| match e.error_class() {
            ErrorClass::KrishivIcebergProcedureTableNotFound => not_found(),
            _ => e,
        })?;
        self.empty_frame().await
    }
}

/// What the mapping of one statement needs besides its action.
struct Statement<'a> {
    /// The text of the statement.
    original: &'a str,
    catalog: &'a str,
    /// The table's full name, quoted.
    table: &'a str,
    case_sensitive: bool,
}

/// The table changes `action` asks for, in statement order.
fn changes_of(
    action: &AlterTableAction,
    statement: &Statement<'_>,
) -> Result<Vec<TableChange>, KrishivError> {
    let original = statement.original;
    Ok(match action {
        AlterTableAction::AddColumns(defs, positions) => defs
            .iter()
            .zip(positions)
            .map(|(def, position)| add_column(def, position.as_ref(), original))
            .collect::<Result<_, _>>()?,
        AlterTableAction::DropColumns(columns, if_exists) => columns
            .iter()
            .map(|c| {
                Ok(TableChange::DeleteColumn {
                    path: path_of(c)?,
                    if_exists: *if_exists,
                })
            })
            .collect::<Result<_, KrishivError>>()?,
        AlterTableAction::RenameColumn { from, to, .. } => vec![TableChange::RenameColumn {
            path: path_of(from)?,
            new_name: ident_of(to)?,
        }],
        AlterTableAction::ChangeColumn { name, action, .. } => {
            let path = path_of(name)?;
            if let ChangeColumnAction::Hive {
                data_type,
                comment,
                position,
            } = action
            {
                // Spark's order: the type, the comment, the position.
                let ty = ChangeColumnAction::Type(data_type.clone());
                let comment = comment.clone().map(ChangeColumnAction::Comment);
                [Some(&ty), comment.as_ref(), position.as_deref()]
                    .into_iter()
                    .flatten()
                    .map(|change| change_column(path.clone(), change))
                    .collect::<Result<_, KrishivError>>()?
            } else {
                vec![change_column(path, action)?]
            }
        }
        AlterTableAction::AlterColumn { name, action, .. } => {
            vec![alter_column(path_of(name)?, action, original)?]
        }
        AlterTableAction::CommentOnColumns { columns, .. } => columns
            .iter()
            .map(|(name, comment)| {
                Ok(TableChange::UpdateColumnComment {
                    path: path_of(name)?,
                    comment: comment.clone(),
                })
            })
            .collect::<Result<_, KrishivError>>()?,
        AlterTableAction::SetTblProperties(options) => options_of(options, original)
            .into_iter()
            .map(|(key, value)| TableChange::SetProperty { key, value })
            .collect(),
        AlterTableAction::UnsetTblProperties { keys, .. } => options_of(keys, original)
            .into_keys()
            .map(|key| TableChange::RemoveProperty { key })
            .collect(),
        // `COMMENT ON TABLE t IS NULL` stores an empty comment.
        AlterTableAction::SetComment(comment) => vec![TableChange::SetProperty {
            key: "comment".to_owned(),
            value: comment.clone().unwrap_or_default(),
        }],
        AlterTableAction::SetLocation(location) => vec![TableChange::SetProperty {
            key: "location".to_owned(),
            value: location.clone(),
        }],
        AlterTableAction::ReplaceColumns(defs) => fields::replace_columns(defs, statement)?,
        AlterTableAction::AlterColumns(actions) => fields::alter_columns(actions, statement)?,
        AlterTableAction::PartitionField(change) => {
            vec![fields::partition_field(change, original)?]
        }
        AlterTableAction::WriteOrder(spec) => fields::write_order(spec, statement)?,
        AlterTableAction::IdentifierFields(f) => vec![fields::identifier_fields(f)?],
        AlterTableAction::AddPartition { .. } | AlterTableAction::DropPartition { .. } => {
            return Err(fields::partition_management(statement));
        }
        _ => {
            return Err(unsupported(&format!(
                "this ALTER TABLE statement on a table of the catalog `{}`",
                statement.catalog
            )));
        }
    })
}

fn add_column(
    def: &ColumnDef,
    position: Option<&ChangeColumnAction>,
    original: &str,
) -> Result<TableChange, KrishivError> {
    if def.generated.is_some() || !def.constraints.is_empty() {
        return Err(unsupported(
            "ADD COLUMNS with a generated column or a constraint",
        ));
    }
    let path = path_of(&def.name)?;
    let default = def.default.as_ref().map(|e| text_of(e, original));
    let leaf = path.last().cloned().unwrap_or_default();
    let column = StoreColumn::declared(leaf, &def.data_type, default, def.comment.clone())?;
    Ok(TableChange::AddColumn {
        path,
        data_type: column.data_type,
        declared: column.char_varchar,
        nullable: !def.not_null,
        comment: column.comment,
        position: position.map(position_of).transpose()?,
        default: column.default,
    })
}

fn change_column(
    path: Vec<String>,
    action: &ChangeColumnAction,
) -> Result<TableChange, KrishivError> {
    Ok(match action {
        ChangeColumnAction::Type(spec) => {
            let (data_type, declared) = spec.to_column_type()?;
            TableChange::UpdateColumnType {
                path,
                data_type,
                declared,
            }
        }
        ChangeColumnAction::Comment(comment) => TableChange::UpdateColumnComment {
            path,
            comment: Some(comment.clone()),
        },
        ChangeColumnAction::First | ChangeColumnAction::After(_) => {
            TableChange::UpdateColumnPosition {
                path,
                position: position_of(action)?,
            }
        }
        ChangeColumnAction::SetNotNull => TableChange::UpdateColumnNullability {
            path,
            nullable: false,
        },
        ChangeColumnAction::DropNotNull => TableChange::UpdateColumnNullability {
            path,
            nullable: true,
        },
        _ => return Err(unsupported("ALTER COLUMN with this column option")),
    })
}

fn alter_column(
    path: Vec<String>,
    action: &AlterColumnAction,
    original: &str,
) -> Result<TableChange, KrishivError> {
    Ok(match action {
        AlterColumnAction::Comment(comment) => TableChange::UpdateColumnComment {
            path,
            comment: Some(comment.clone()),
        },
        AlterColumnAction::SetNotNull => TableChange::UpdateColumnNullability {
            path,
            nullable: false,
        },
        AlterColumnAction::DropNotNull => TableChange::UpdateColumnNullability {
            path,
            nullable: true,
        },
        AlterColumnAction::SetDefault(value) => TableChange::UpdateColumnDefault {
            path,
            default: Some(text_of(value, original)),
        },
        AlterColumnAction::DropDefault => TableChange::UpdateColumnDefault {
            path,
            default: None,
        },
        _ => return Err(unsupported("ALTER COLUMN with this column option")),
    })
}

fn position_of(action: &ChangeColumnAction) -> Result<ColumnPosition, KrishivError> {
    match action {
        ChangeColumnAction::First => Ok(ColumnPosition::First),
        ChangeColumnAction::After(after) => Ok(ColumnPosition::After(ident_of(after)?)),
        _ => Err(unsupported("ADD COLUMNS with this column option")),
    }
}

/// The text of `value` as the statement wrote it.
fn text_of(value: &Expr, original: &str) -> String {
    original
        .get(value.span.start..value.span.end)
        .unwrap_or_default()
        .to_owned()
}

/// The name parts of `column`, outermost first.
fn path_of(column: &ColumnName) -> Result<Vec<String>, KrishivError> {
    match column {
        ColumnName::Ident(i) => Ok(vec![i.value.clone()]),
        ColumnName::Path(parts) => Ok(parts.iter().map(|p| p.value.clone()).collect()),
        _ => Err(unsupported("IDENTIFIER() column names")),
    }
}

/// A name that must have one part: the new name of a column, or the column after `AFTER`.
fn ident_of(column: &ColumnName) -> Result<String, KrishivError> {
    match path_of(column)?.as_slice() {
        [one] => Ok(one.clone()),
        _ => Err(unsupported("a dotted column name here")),
    }
}
