// SPDX-License-Identifier: Apache-2.0
//! Parsing `ALTER TABLE .. CHANGE | ALTER [COLUMN]`: one column, a list of them, and Hive's form.

use super::*;
use crate::ast::HiveColumnChange;

impl Parser<'_> {
    /// `CHANGE | ALTER [COLUMN] name ..`, from Spark 4.0 on a comma-separated list of them
    /// (`start` is the verb's position, `statement_start` the statement's).
    pub(super) fn alter_columns(
        &mut self,
        start: usize,
        statement_start: usize,
    ) -> PR<AlterTableAction> {
        let change = self.eat_kw("CHANGE");
        if !change {
            self.expect_kw("ALTER")?;
        }
        // `COLUMN` is also a name: `CHANGE COLUMN a a` renames the column `COLUMN` to `a`.
        let first = if self.kw_at(0, "COLUMN") {
            self.first_that_reads(
                |p| {
                    p.pos += 1;
                    p.first_column(change, start, statement_start)
                },
                |p| p.first_column(change, start, statement_start),
            )?
        } else {
            self.first_column(change, start, statement_start)?
        };
        let hive = matches!(
            first,
            AlterTableAction::ChangeColumn {
                action: ChangeColumnAction::Hive(_),
                ..
            }
        );
        if hive || self.opts.spark_3_5_grammar || !self.sym_at(0, Sym::Comma) {
            return Ok(first);
        }
        let mut changes = vec![first];
        while self.eat_sym(Sym::Comma) {
            let item_start = self.start();
            changes.push(self.column_and_action(change, item_start, statement_start)?);
        }
        Ok(AlterTableAction::AlterColumns {
            change,
            changes,
            span: self.span_from(start),
        })
    }

    /// Whether an `ADD` is followed by a table constraint.
    pub(super) fn at_table_constraint(&self) -> bool {
        self.any_kw_at(0, &["CONSTRAINT", "PRIMARY", "FOREIGN", "CHECK", "UNIQUE"])
    }

    /// What `read` reads or, when that is a syntax error, what `other` reads from the same place.
    fn first_that_reads<T>(
        &mut self,
        read: impl FnOnce(&mut Self) -> PR<T>,
        other: impl FnOnce(&mut Self) -> PR<T>,
    ) -> PR<T> {
        let at = self.checkpoint();
        match read(self) {
            Ok(value) => {
                self.commit(at);
                Ok(value)
            }
            Err(Fail::Syntax) => {
                self.restore_keeping_far(at);
                other(self)
            }
            Err(fatal) => Err(fatal),
        }
    }

    /// The first column, which after `CHANGE` can be in Hive's form.
    fn first_column(
        &mut self,
        change: bool,
        start: usize,
        statement_start: usize,
    ) -> PR<AlterTableAction> {
        if !change {
            return self.column_and_action(change, start, statement_start);
        }
        self.first_that_reads(
            |p| {
                let one = p.column_and_action(change, start, statement_start)?;
                // `CHANGE a first INT` renames `a`: the action has to end the column.
                if p.at_column_end() { Ok(one) } else { p.fail() }
            },
            |p| p.hive_column(start),
        )
    }

    /// Whether the change of a column ends here.
    fn at_column_end(&self) -> bool {
        self.kind(0).is_none()
            || self.sym_at(0, Sym::Semi)
            || (!self.opts.spark_3_5_grammar && self.sym_at(0, Sym::Comma))
    }

    /// `name action`; a name alone is `_LEGACY_ERROR_TEMP_0035`, as in Spark.
    fn column_and_action(
        &mut self,
        change: bool,
        start: usize,
        statement_start: usize,
    ) -> PR<AlterTableAction> {
        let name = self.column_path()?;
        if self.at_column_end() {
            let verb = if change { "CHANGE" } else { "ALTER" };
            return Self::fatal(error::legacy_error_temp_0035(
                format!(
                    "ALTER TABLE table {verb} COLUMN requires a TYPE, a SET/DROP, a COMMENT, or a FIRST/AFTER"
                ),
                self.span_from(statement_start),
            ));
        }
        // What only one of the two enums has decides the variant; what both have, the verb.
        let action = if self.eat_kw("TYPE") {
            Ok(ChangeColumnAction::Type(self.data_type()?))
        } else if self.eat_kw("FIRST") {
            Ok(ChangeColumnAction::First)
        } else if self.eat_kw("AFTER") {
            Ok(ChangeColumnAction::After(self.column_name()?))
        } else if self.eat_kw("COMMENT") {
            let comment = self.string_after()?;
            if change {
                Ok(ChangeColumnAction::Comment(comment))
            } else {
                Err(AlterColumnAction::Comment(comment))
            }
        } else {
            let set = self.eat_kw("SET");
            if !set {
                self.expect_kw("DROP")?;
            }
            if self.eat_kw("DEFAULT") {
                Err(if set {
                    AlterColumnAction::SetDefault(self.expr()?)
                } else {
                    AlterColumnAction::DropDefault
                })
            } else {
                self.expect_kw("NOT")?;
                self.expect_kw("NULL")?;
                match (change, set) {
                    (true, true) => Ok(ChangeColumnAction::SetNotNull),
                    (true, false) => Ok(ChangeColumnAction::DropNotNull),
                    (false, true) => Err(AlterColumnAction::SetNotNull),
                    (false, false) => Err(AlterColumnAction::DropNotNull),
                }
            }
        };
        let span = self.span_from(start);
        Ok(match action {
            Ok(action) => AlterTableAction::ChangeColumn {
                change,
                name,
                action,
                span,
            },
            Err(action) => AlterTableAction::AlterColumn {
                change,
                name,
                action,
                span,
            },
        })
    }

    /// Hive's `name new_name type [NOT NULL] [COMMENT '..'] [FIRST | AFTER column]`.
    fn hive_column(&mut self, start: usize) -> PR<AlterTableAction> {
        let name = self.column_path()?;
        let new_name = self.ident()?;
        let data_type = self.data_type()?;
        let not_null = self.eat_kw("NOT");
        if not_null {
            self.expect_kw("NULL")?;
        }
        let comment = if self.eat_kw("COMMENT") {
            Some(self.string_after()?)
        } else {
            None
        };
        let position = if self.eat_kw("FIRST") {
            Some(ChangeColumnAction::First)
        } else if self.eat_kw("AFTER") {
            Some(ChangeColumnAction::After(self.column_name()?))
        } else {
            None
        };
        Ok(AlterTableAction::ChangeColumn {
            change: true,
            name,
            action: ChangeColumnAction::Hive(Box::new(HiveColumnChange {
                new_name,
                data_type,
                not_null,
                comment,
                position,
            })),
            span: self.span_from(start),
        })
    }
}
