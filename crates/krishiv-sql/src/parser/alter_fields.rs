// SPDX-License-Identifier: Apache-2.0
//! Iceberg's `ALTER TABLE` extensions (`ADD|DROP|REPLACE PARTITION FIELD`, `WRITE ..`,
//! `SET|DROP IDENTIFIER FIELDS`) and Hive's `REPLACE COLUMNS`.

use super::{PR, Parser};
use crate::ast::{
    AlterTableAction, ColumnName, DdlName, IdentifierFields, ObjectName, PartitionFieldChange,
    PartitionFieldKind, PartitionTransform, WriteOrderItem, WriteOrdering, WriteSpec,
};
use crate::error;
use crate::lexer::Sym;
use krishiv_common::error::{
    AlterTableColumnDescriptorDuplicate, UnsupportedDefaultValueWithoutSuggestion,
};

impl Parser<'_> {
    /// One of this module's actions, or `None` when none starts here. `start` is where the action
    /// starts, `statement_start` where the statement does.
    pub(super) fn alter_fields_action(
        &mut self,
        start: usize,
        statement_start: usize,
    ) -> PR<Option<AlterTableAction>> {
        if self.kw_at(1, "PARTITION") && self.kw_at(2, "FIELD") {
            return self.partition_field_change(start);
        }
        if self.any_kw_at(0, &["SET", "DROP"])
            && self.kw_at(1, "IDENTIFIER")
            && self.kw_at(2, "FIELDS")
        {
            let set = self.kw_at(0, "SET");
            self.pos += 3;
            let columns = self.comma_sep(Self::column_path)?;
            return Ok(Some(AlterTableAction::IdentifierFields(IdentifierFields {
                set,
                columns,
                span: self.span_from(start),
            })));
        }
        if self.kw_at(0, "REPLACE") && self.kw_at(1, "COLUMNS") {
            self.pos += 2;
            return self.replace_columns(statement_start).map(Some);
        }
        if self.kw_at(0, "WRITE")
            && self.any_kw_at(1, &["DISTRIBUTED", "LOCALLY", "ORDERED", "UNORDERED"])
        {
            self.pos += 1;
            return self.write_spec(start).map(Some);
        }
        Ok(None)
    }

    /// `ADD|DROP|REPLACE PARTITION FIELD ..`; `None` after another verb.
    fn partition_field_change(&mut self, start: usize) -> PR<Option<AlterTableAction>> {
        let change = if self.kw_at(0, "ADD") {
            self.pos += 3;
            let field = self.field_transform()?;
            let name = self.partition_field_name()?;
            PartitionFieldChange::Add {
                field,
                name,
                span: self.span_from(start),
            }
        } else if self.kw_at(0, "DROP") {
            self.pos += 3;
            PartitionFieldChange::Drop {
                field: self.field_transform()?,
                span: self.span_from(start),
            }
        } else if self.kw_at(0, "REPLACE") {
            self.pos += 3;
            let from = self.field_transform()?;
            self.expect_kw("WITH")?;
            let to = self.field_transform()?;
            let name = self.partition_field_name()?;
            PartitionFieldChange::Replace {
                from,
                to,
                name,
                span: self.span_from(start),
            }
        } else {
            return Ok(None);
        };
        Ok(Some(AlterTableAction::PartitionField(change)))
    }

    /// `AS name`, if it is there.
    fn partition_field_name(&mut self) -> PR<Option<crate::ast::Ident>> {
        if self.eat_kw("AS") {
            self.name_part(true).map(Some)
        } else {
            Ok(None)
        }
    }

    /// A column (a dotted path is a nested field) or `transform(arguments)`.
    fn field_transform(&mut self) -> PR<PartitionTransform> {
        let start = self.start();
        let first = self.name_part(true)?;
        if self.sym_at(0, Sym::LParen) {
            let field = self.partition_apply_transform(start, first)?;
            return match field.kind {
                PartitionFieldKind::Transform(transform) => Ok(transform),
                PartitionFieldKind::Column(_) => self.fail(),
            };
        }
        let mut parts = vec![first];
        while self.eat_sym(Sym::Dot) {
            parts.push(self.name_part(true)?);
        }
        let span = self.span_from(start);
        Ok(PartitionTransform {
            name: DdlName::Parts(ObjectName { parts, span }),
            args: Vec::new(),
            span,
        })
    }

    /// The clauses of `WRITE`, after it. A second clause of the same kind is left unread, which
    /// makes it a syntax error.
    fn write_spec(&mut self, start: usize) -> PR<AlterTableAction> {
        let mut distributed_by_partition = false;
        let mut ordering = None;
        loop {
            if !distributed_by_partition && self.eat_kw("DISTRIBUTED") {
                self.expect_kw("BY")?;
                self.expect_kw("PARTITION")?;
                distributed_by_partition = true;
            } else if ordering.is_none() && self.eat_kw("UNORDERED") {
                ordering = Some(WriteOrdering::Unordered);
            } else if ordering.is_none() && self.any_kw_at(0, &["LOCALLY", "ORDERED"]) {
                let locally = self.eat_kw("LOCALLY");
                self.expect_kw("ORDERED")?;
                self.expect_kw("BY")?;
                let fields = if self.sym_at(0, Sym::LParen) {
                    self.paren_list(Self::write_order_item)?
                } else {
                    self.comma_sep(Self::write_order_item)?
                };
                ordering = Some(WriteOrdering::Ordered { locally, fields });
            } else {
                break;
            }
        }
        Ok(AlterTableAction::WriteOrder(WriteSpec {
            distributed_by_partition,
            ordering,
            span: self.span_from(start),
        }))
    }

    /// `transform [ASC|DESC] [NULLS FIRST|LAST]`.
    fn write_order_item(&mut self) -> PR<WriteOrderItem> {
        let start = self.start();
        let transform = self.field_transform()?;
        let asc = if self.eat_kw("ASC") {
            Some(true)
        } else if self.eat_kw("DESC") {
            Some(false)
        } else {
            None
        };
        let mut nulls_first = None;
        if self.eat_kw("NULLS") {
            let first = self.eat_kw("FIRST");
            if !first {
                self.expect_kw("LAST")?;
            }
            nulls_first = Some(first);
        }
        Ok(WriteOrderItem {
            transform,
            asc,
            nulls_first,
            span: self.span_from(start),
        })
    }

    /// `PARTITION (..) REPLACE COLUMNS (..)`, after the partition: Spark's grammar reads it, and
    /// Spark refuses it.
    pub(super) fn partition_replace_columns(
        &mut self,
        statement_start: usize,
    ) -> PR<AlterTableAction> {
        self.pos += 2;
        self.paren_list(Self::positioned_column)?;
        let span = self.span_from(statement_start);
        Self::fatal(if self.opts.spark_3_5_grammar {
            error::legacy_error_temp_0035(
                "ALTER TABLE table PARTITION partition_spec REPLACE COLUMNS".to_owned(),
                span,
            )
        } else {
            error::invalid_statement("ALTER TABLE ... PARTITION ... REPLACE COLUMNS", span)
        })
    }

    /// The columns of `REPLACE COLUMNS (..)`, with the refusals of Spark's
    /// `visitHiveReplaceColumns`, column by column and in its order.
    fn replace_columns(&mut self, statement_start: usize) -> PR<AlterTableAction> {
        let columns = self.paren_list(Self::positioned_column)?;
        let whole = self.span_from(statement_start);
        let refuse = |what| {
            Self::fatal(error::legacy_error_temp_0034(
                what,
                "REPLACE COLUMNS",
                None,
                whole,
            ))
        };
        for (def, altered) in &columns {
            if matches!(def.name, ColumnName::Path(_)) {
                return refuse("Replacing with a nested column");
            }
            let mut commented = false;
            for (descriptor, span) in &altered.descriptors {
                match *descriptor {
                    "NOT NULL" => return refuse("NOT NULL"),
                    "FIRST|AFTER" => return refuse("Column position"),
                    "DEFAULT" => {
                        return Self::fatal(error::at(
                            UnsupportedDefaultValueWithoutSuggestion {},
                            whole,
                        ));
                    }
                    "COMMENT" if commented => {
                        return Self::fatal(error::at(
                            AlterTableColumnDescriptorDuplicate {
                                r#type: "REPLACE".to_owned(),
                                column_name: def.name.error_label(),
                                option_name: "COMMENT".to_owned(),
                            },
                            *span,
                        ));
                    }
                    "COMMENT" => commented = true,
                    _ => {}
                }
            }
            // Spark converts a column's type before it looks at the next column.
            if let Err(e) = crate::validate::data_type(&def.data_type, self.opts) {
                return Self::fatal(e);
            }
        }
        Ok(AlterTableAction::ReplaceColumns(
            columns.into_iter().map(|(def, _)| def).collect(),
        ))
    }
}
