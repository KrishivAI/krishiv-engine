// SPDX-License-Identifier: Apache-2.0
//! The checks Spark's `AstBuilder` makes on `ALTER TABLE`.
//!
//! | Check | Error class |
//! |---|---|
//! | `FIRST`/`AFTER` written twice in `ADD COLUMNS` | `ALTER_TABLE_COLUMN_DESCRIPTOR_DUPLICATE` |
//! | Hive's `CHANGE COLUMN` with another name or `NOT NULL` | `_LEGACY_ERROR_TEMP_0034` |
//! | a `CHECK` that is `NOT ENFORCED` | `UNSUPPORTED_CONSTRAINT_CHARACTERISTIC` |

use krishiv_common::error::{
    AlterTableColumnDescriptorDuplicate, LegacyErrorTemp0034, UnsupportedConstraintCharacteristic,
};

use super::helpers::non_optional;
use super::types::data_type;
use super::{Checker, R, at};
use crate::ast::{
    AlterColumnAction, AlterTable, AlterTableAction, ChangeColumnAction, ColumnName,
    ConstraintCharacteristic, HiveColumnChange, Span, TableConstraint, TableConstraintKind,
};

impl Checker<'_> {
    /// An `ALTER TABLE`: its name, then its action's expressions.
    pub(super) fn alter_table(&self, a: &AlterTable) -> R {
        self.ddl_name(&a.table)?;
        match &a.action {
            AlterTableAction::AddColumns(columns, _) => columns.iter().try_for_each(|c| {
                // A repeated `FIRST`/`AFTER` is the only descriptor `ADD COLUMNS` can repeat; Spark reports it
                // at the column, with its own class.
                if let Some(option) = c.duplicate_descriptor {
                    self.column_name(&c.name)?;
                    return Err(at(
                        AlterTableColumnDescriptorDuplicate {
                            r#type: "ADD".to_owned(),
                            column_name: self.column_label(&c.name),
                            option_name: option.to_owned(),
                        },
                        c.span,
                    ));
                }
                self.column_def(c, a.span)
            }),
            AlterTableAction::DropColumns(columns, _) => {
                columns.iter().try_for_each(|c| self.column_name(c))
            }
            AlterTableAction::RenameColumn { from, to, .. } => {
                self.column_name(from)?;
                self.column_name(to)
            }
            AlterTableAction::RenameTo { name, .. } => self.rename_target(name),
            AlterTableAction::ChangeColumn { .. } | AlterTableAction::AlterColumn { .. } => {
                self.column_change(&a.action, a.span)
            }
            AlterTableAction::AlterColumns { changes, .. } => changes
                .iter()
                .try_for_each(|c| self.column_change(c, a.span)),
            AlterTableAction::AddConstraint(constraint) => self.added_constraint(constraint),
            AlterTableAction::SetTblProperties(properties)
            | AlterTableAction::SetSerdeProperties(properties) => {
                self.property_list(properties, true, a.span)?;
                self.option_values(properties)
            }
            AlterTableAction::SetPartitionSerdeProperties {
                partition,
                properties,
                ..
            } => {
                // Spark 4.2.0 reads the properties before the partition spec.
                self.property_list(properties, true, a.span)?;
                self.partition_values(Some(partition))?;
                self.option_values(properties)
            }
            AlterTableAction::UnsetTblProperties { keys, .. } => {
                self.property_list(keys, false, a.span)?;
                self.option_values(keys)
            }
            AlterTableAction::AddPartition { parts, .. } => {
                parts
                    .iter()
                    .try_for_each(|p| self.partition_values(Some(&p.spec)))?;
                parts.iter().try_for_each(|p| non_optional(&p.spec))
            }
            AlterTableAction::DropPartition { specs, .. } => {
                specs
                    .iter()
                    .try_for_each(|s| self.partition_values(Some(s)))?;
                specs.iter().try_for_each(non_optional)
            }
            AlterTableAction::RenamePartition { from, to, .. } => {
                self.partition_values(Some(from))?;
                non_optional(from)?;
                self.partition_values(Some(to))?;
                non_optional(to)
            }
            AlterTableAction::SetPartitionLocation { partition, .. } => {
                self.partition_values(Some(partition))?;
                non_optional(partition)
            }
            AlterTableAction::CommentOnColumns { columns, .. } => {
                columns.iter().try_for_each(|(c, _)| self.column_name(c))
            }
            AlterTableAction::SetLocation(_)
            | AlterTableAction::SetComment(_)
            | AlterTableAction::RecoverPartitions
            | AlterTableAction::CreateRef(_)
            | AlterTableAction::DropRef { .. }
            | AlterTableAction::DropConstraint { .. } => Ok(()),
        }
    }

    /// One `CHANGE | ALTER COLUMN`: its column, then what it sets.
    fn column_change(&self, action: &AlterTableAction, statement: Span) -> R {
        match action {
            AlterTableAction::ChangeColumn { name, action, .. } => {
                self.column_name(name)?;
                match action {
                    ChangeColumnAction::Hive(hive) => self.hive_change(name, hive, statement),
                    ChangeColumnAction::Type(t) => data_type(t, self.opts),
                    ChangeColumnAction::After(c) => self.column_name(c),
                    _ => Ok(()),
                }
            }
            AlterTableAction::AlterColumn { name, action, .. } => {
                self.column_name(name)?;
                match action {
                    AlterColumnAction::SetDefault(e) => self.expr(e),
                    _ => Ok(()),
                }
            }
            _ => Ok(()),
        }
    }

    /// Hive's `CHANGE COLUMN name new_name type ..`: it neither renames nor sets `NOT NULL`.
    fn hive_change(&self, name: &ColumnName, hive: &HiveColumnChange, statement: Span) -> R {
        let refused = |operation: &str, instead: &str| {
            Err(at(
                LegacyErrorTemp0034 {
                    operation: operation.to_owned(),
                    command: "ALTER COLUMN".to_owned(),
                    msg: format!(", please run {instead} instead"),
                },
                statement,
            ))
        };
        let label;
        let own = match name {
            ColumnName::Ident(name) => &name.value,
            ColumnName::Path(parts) if !parts.is_empty() => &parts[parts.len() - 1].value,
            _ => {
                label = self.column_label(name);
                &label
            }
        };
        let new = &hive.new_name.value;
        let same = if self.opts.case_sensitive {
            own == new
        } else {
            own.to_lowercase() == new.to_lowercase()
        };
        if !same {
            return refused("Renaming column", "RENAME COLUMN");
        }
        if hive.not_null {
            return refused("NOT NULL", "ALTER COLUMN ... SET/DROP NOT NULL");
        }
        data_type(&hive.data_type, self.opts)?;
        match &hive.position {
            Some(ChangeColumnAction::After(column)) => self.column_name(column),
            _ => Ok(()),
        }
    }

    /// An `ADD CONSTRAINT`: a `CHECK`'s condition, and that it is not `NOT ENFORCED`.
    fn added_constraint(&self, constraint: &TableConstraint) -> R {
        let TableConstraintKind::Check(condition) = &constraint.kind else {
            return Ok(());
        };
        self.expr(condition)?;
        if constraint
            .characteristics
            .contains(&ConstraintCharacteristic::Enforced(false))
        {
            return Err(at(
                UnsupportedConstraintCharacteristic {
                    characteristic: "NOT ENFORCED".to_owned(),
                    constraint_type: "CHECK".to_owned(),
                },
                constraint.span,
            ));
        }
        Ok(())
    }
}
