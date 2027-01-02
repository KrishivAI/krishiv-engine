// SPDX-License-Identifier: Apache-2.0
//! The checks of `ALTER TABLE` and `ALTER VIEW`: names, property lists, partition values and the
//! column actions' types and defaults, in `AstBuilder`'s order.

use krishiv_common::error::AlterTableColumnDescriptorDuplicate;

use super::helpers::non_optional;
use super::keys::reserved_table_properties;
use super::types::data_type;
use super::{Checker, R, at};
use crate::ast::{
    AlterColumnAction, AlterTable, AlterTableAction, AlterView, AlterViewAction,
    ChangeColumnAction, PartitionFieldChange, PartitionTransform, WriteOrdering,
};

impl Checker<'_> {
    /// The arguments of a partition or sort transform.
    fn field_transform(&self, transform: &PartitionTransform) -> R {
        transform.args.iter().try_for_each(|e| self.expr(e))
    }

    /// An `ALTER TABLE`: its name, then its action's expressions.
    pub(super) fn alter_table(&self, a: &AlterTable) -> R {
        self.ddl_name(&a.table)?;
        self.alter_table_action(a, &a.action)
    }

    /// The expressions of one action of `a`.
    fn alter_table_action(&self, a: &AlterTable, action: &AlterTableAction) -> R {
        match action {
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
            AlterTableAction::DropColumns(columns, _) | AlterTableAction::ClusterBy(columns) => {
                columns.iter().try_for_each(|c| self.column_name(c))
            }
            AlterTableAction::RenameColumn { from, to, .. } => {
                self.column_name(from)?;
                self.column_name(to)
            }
            AlterTableAction::RenameTo { name, .. } => self.rename_target(name),
            AlterTableAction::ChangeColumn { name, action, .. } => {
                self.column_name(name)?;
                match action {
                    ChangeColumnAction::Type(t) => data_type(t, self.opts),
                    ChangeColumnAction::After(c) => self.column_name(c),
                    ChangeColumnAction::Hive {
                        data_type: t,
                        position,
                        ..
                    } => {
                        data_type(t, self.opts)?;
                        match position.as_deref() {
                            Some(ChangeColumnAction::After(c)) => self.column_name(c),
                            _ => Ok(()),
                        }
                    }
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
            AlterTableAction::SetTblProperties(properties) => {
                self.property_list(properties, true, a.span)?;
                self.option_values(properties)?;
                reserved_table_properties(properties, a.span)
            }
            AlterTableAction::SetSerdeProperties(properties) => {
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
                self.option_values(keys)?;
                reserved_table_properties(keys, a.span)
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
            | AlterTableAction::DropConstraint { .. }
            | AlterTableAction::CreateIndex(_)
            | AlterTableAction::DropIndex { .. }
            | AlterTableAction::OptimizeIndex { .. } => Ok(()),
            AlterTableAction::AddConstraint(c) => self.table_constraint(c),
            AlterTableAction::ReplaceColumns(columns) => {
                columns.iter().try_for_each(|c| self.column_def(c, a.span))
            }
            AlterTableAction::AlterColumns(actions) => actions
                .iter()
                .try_for_each(|action| self.alter_table_action(a, action)),
            AlterTableAction::PartitionField(change) => match change {
                PartitionFieldChange::Add { field, .. }
                | PartitionFieldChange::Drop { field, .. } => self.field_transform(field),
                PartitionFieldChange::Replace { from, to, .. } => {
                    self.field_transform(from)?;
                    self.field_transform(to)
                }
            },
            AlterTableAction::WriteOrder(spec) => match &spec.ordering {
                Some(WriteOrdering::Ordered { fields, .. }) => fields
                    .iter()
                    .try_for_each(|f| self.field_transform(&f.transform)),
                _ => Ok(()),
            },
            AlterTableAction::IdentifierFields(fields) => {
                fields.columns.iter().try_for_each(|c| self.column_name(c))
            }
        }
    }

    /// An `ALTER VIEW`: its name, then its action's query, if any.
    pub(super) fn alter_view(&self, a: &AlterView) -> R {
        self.ddl_name(&a.name)?;
        match &a.action {
            AlterViewAction::SetQuery { query, .. } => self.query(query),
            AlterViewAction::SetTblProperties(properties) => {
                self.property_list(properties, true, a.span)?;
                self.option_values(properties)?;
                reserved_table_properties(properties, a.span)
            }
            AlterViewAction::UnsetTblProperties { keys, .. } => {
                self.property_list(keys, false, a.span)?;
                self.option_values(keys)?;
                reserved_table_properties(keys, a.span)
            }
            AlterViewAction::SetSchemaBinding(b) => self.schema_binding(b),
            AlterViewAction::RenameTo { .. } => Ok(()),
        }
    }
}
