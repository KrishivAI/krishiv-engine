// SPDX-License-Identifier: Apache-2.0
//! The statements of Iceberg's SQL extensions (partition fields, write order, identifier fields) and the column
//! statements that make several changes at once (`REPLACE COLUMNS`, several columns in one `ALTER COLUMN`), as table
//! changes.

use krishiv_common::error::{
    InvalidPartitionOperationPartitionManagementIsUnsupported, KrishivError,
    NotSupportedChangeSameColumn, UnsupportedDefaultValueWithoutSuggestion,
};
use krishiv_common::names::{check_column_name_duplication, quote_parts};
use krishiv_plan::analyzer::{FieldTransform, TableChange, TransformArg, WriteOrderField};
use krishiv_plan::{NullOrdering, SortDirection};
use krishiv_sql::ast::{
    AlterTableAction, ColumnDef, ColumnName, DdlName, Expr, ExprKind, Ident, IdentifierFields,
    Literal, NumKind, PartitionFieldChange, PartitionTransform, WriteOrderItem, WriteOrdering,
    WriteSpec,
};

use super::{Statement, add_column, changes_of, path_of, text_of, unsupported};

/// The table property that says how a write distributes its rows.
const DISTRIBUTION_MODE: &str = "write.distribution-mode";

/// `REPLACE COLUMNS (..)`: every column goes, then the new ones are added.
pub(super) fn replace_columns(
    defs: &[ColumnDef],
    statement: &Statement<'_>,
) -> Result<Vec<TableChange>, KrishivError> {
    // Spark's order: defaults are refused before a repeated name.
    if defs.iter().any(|def| def.default.is_some()) {
        return Err(UnsupportedDefaultValueWithoutSuggestion {}.into());
    }
    let names = defs
        .iter()
        .map(|def| Ok(path_of(&def.name)?.join(".")))
        .collect::<Result<Vec<_>, KrishivError>>()?;
    check_column_name_duplication(names.iter().map(String::as_str), statement.case_sensitive)?;
    std::iter::once(Ok(TableChange::DeleteAllColumns))
        .chain(
            defs.iter()
                .map(|def| add_column(def, None, statement.original)),
        )
        .collect()
}

/// Several columns in one `ALTER COLUMN`. The same column twice, or a column and one of its parents, is refused.
///
/// Spark resolves the columns first, so for a list that also names a missing column it reports that one, and it
/// prints the repeated column as the schema spells it; here the name is the statement's.
pub(super) fn alter_columns(
    actions: &[AlterTableAction],
    statement: &Statement<'_>,
) -> Result<Vec<TableChange>, KrishivError> {
    let mut seen: Vec<Vec<String>> = Vec::with_capacity(actions.len());
    for action in actions {
        let (AlterTableAction::ChangeColumn { name, .. }
        | AlterTableAction::AlterColumn { name, .. }) = action
        else {
            return Err(unsupported("ALTER COLUMN with this column option"));
        };
        let path = path_of(name)?;
        for other in &seen {
            let (short, long) = if other.len() <= path.len() {
                (other, &path)
            } else {
                (&path, other)
            };
            let same = |(a, b): (&String, &String)| {
                a == b || (!statement.case_sensitive && a.to_lowercase() == b.to_lowercase())
            };
            if short.iter().zip(long).all(same) {
                return Err(NotSupportedChangeSameColumn {
                    table: statement.table.to_owned(),
                    field_name: quote_parts(short),
                }
                .into());
            }
        }
        seen.push(path);
    }
    let mut changes = Vec::with_capacity(actions.len());
    for action in actions {
        changes.extend(changes_of(action, statement)?);
    }
    Ok(changes)
}

/// `ADD|DROP PARTITION (..)`: an Iceberg table has no partitions to manage by hand.
pub(super) fn partition_management(statement: &Statement<'_>) -> KrishivError {
    InvalidPartitionOperationPartitionManagementIsUnsupported {
        name: statement.table.to_owned(),
    }
    .into()
}

/// `ADD|DROP|REPLACE PARTITION FIELD`.
pub(super) fn partition_field(
    change: &PartitionFieldChange,
    original: &str,
) -> Result<TableChange, KrishivError> {
    let name_of = |name: &Option<Ident>| name.as_ref().map(|n| n.value.clone());
    Ok(match change {
        PartitionFieldChange::Add { field, name, .. } => TableChange::AddPartitionField {
            transform: transform(field, original)?,
            name: name_of(name),
        },
        PartitionFieldChange::Drop { field, .. } => TableChange::DropPartitionField {
            transform: transform(field, original)?,
        },
        PartitionFieldChange::Replace { from, to, name, .. } => {
            TableChange::ReplacePartitionField {
                from: transform(from, original)?,
                to: transform(to, original)?,
                name: name_of(name),
            }
        }
    })
}

/// `WRITE ..`: the order always changes (to none without an `ORDERED BY`), and the distribution of a write unless
/// the order is only a local one.
pub(super) fn write_order(
    spec: &WriteSpec,
    statement: &Statement<'_>,
) -> Result<Vec<TableChange>, KrishivError> {
    let (fields, locally): (&[WriteOrderItem], bool) = match &spec.ordering {
        Some(WriteOrdering::Ordered { locally, fields }) => (fields, *locally),
        Some(WriteOrdering::Unordered) | None => (&[], false),
    };
    let mode = if spec.distributed_by_partition {
        Some("hash")
    } else if fields.is_empty() {
        Some("none")
    } else if locally {
        None
    } else {
        Some("range")
    };
    let fields = fields
        .iter()
        .map(|item| order_field(item, statement.original))
        .collect::<Result<_, _>>()?;
    let mut changes = vec![TableChange::WriteOrder {
        fields,
        case_sensitive: statement.case_sensitive,
    }];
    changes.extend(mode.map(|mode| TableChange::SetProperty {
        key: DISTRIBUTION_MODE.to_owned(),
        value: mode.to_owned(),
    }));
    Ok(changes)
}

/// `SET|DROP IDENTIFIER FIELDS`.
pub(super) fn identifier_fields(fields: &IdentifierFields) -> Result<TableChange, KrishivError> {
    let columns = fields
        .columns
        .iter()
        .map(|c: &ColumnName| Ok(path_of(c)?.join(".")))
        .collect::<Result<_, KrishivError>>()?;
    Ok(if fields.set {
        TableChange::SetIdentifierFields { columns }
    } else {
        TableChange::DropIdentifierFields { columns }
    })
}

/// Ascending unless written otherwise; nulls first when ascending and last when descending, unless written.
fn order_field(item: &WriteOrderItem, original: &str) -> Result<WriteOrderField, KrishivError> {
    let ascending = item.asc.unwrap_or(true);
    let nulls_first = item.nulls_first.unwrap_or(ascending);
    Ok(WriteOrderField::new(
        transform(&item.transform, original)?,
        if ascending {
            SortDirection::Ascending
        } else {
            SortDirection::Descending
        },
        if nulls_first {
            NullOrdering::NullsFirst
        } else {
            NullOrdering::NullsLast
        },
    ))
}

fn transform(t: &PartitionTransform, original: &str) -> Result<FieldTransform, KrishivError> {
    let DdlName::Parts(name) = &t.name else {
        return Err(unsupported("IDENTIFIER() in a partition or sort field"));
    };
    let parts: Vec<String> = name.parts.iter().map(|p| p.value.clone()).collect();
    if t.args.is_empty() {
        return Ok(FieldTransform::identity(parts));
    }
    let args = t.args.iter().map(|arg| argument(arg, original)).collect();
    Ok(FieldTransform::new(parts.join("."), args))
}

fn argument(arg: &Expr, original: &str) -> TransformArg {
    if let Some(path) = column_path(arg) {
        return TransformArg::Column(path);
    }
    match &arg.kind {
        ExprKind::Literal(Literal::Number { text, kind }) => {
            if matches!(kind, NumKind::Int | NumKind::Long)
                && let Ok(value) = text.parse()
            {
                return TransformArg::Integer(value);
            }
            TransformArg::Other(text.clone())
        }
        ExprKind::Literal(Literal::String(s)) => TransformArg::Other(format!("'{s}'")),
        ExprKind::Literal(Literal::Boolean(b)) => TransformArg::Other(b.to_string()),
        ExprKind::Literal(Literal::Null) => TransformArg::Other("null".to_owned()),
        _ => TransformArg::Other(text_of(arg, original)),
    }
}

/// The parts of a column reference; `None` for any other expression.
fn column_path(e: &Expr) -> Option<Vec<String>> {
    match &e.kind {
        ExprKind::Column(parts) => Some(parts.iter().map(|p| p.value.clone()).collect()),
        ExprKind::Field(inner, field) => {
            let mut path = column_path(inner)?;
            path.push(field.value.clone());
            Some(path)
        }
        _ => None,
    }
}
