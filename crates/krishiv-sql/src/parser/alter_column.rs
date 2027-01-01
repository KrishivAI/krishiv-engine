// SPDX-License-Identifier: Apache-2.0
//! `ALTER TABLE ... CHANGE [COLUMN]` and `ALTER TABLE ... ALTER [COLUMN]`: the change of one
//! column, and Hive's `CHANGE [COLUMN] old new type [COMMENT '...'] [FIRST | AFTER column]`.

use super::{Fail, PR, Parser};
use crate::ast::{AlterColumnAction, AlterTableAction, ChangeColumnAction, ColumnName};
use crate::error;
use crate::lexer::Sym;

impl Parser<'_> {
    /// The rest of `CHANGE [COLUMN] name ...`, after `CHANGE`. `start` is where the action starts.
    ///
    /// The change of one property is tried first and Hive's form after it, as Spark's grammar
    /// orders them, so a new column name may be `type`, `comment`, `first` or `after`.
    pub(super) fn change_column_action(
        &mut self,
        start: usize,
        statement_start: usize,
    ) -> PR<AlterTableAction> {
        let at = self.pos;
        if self.eat_kw("COLUMN") {
            match self.change_column(start, statement_start) {
                // `COLUMN` is also a name: `CHANGE COLUMN a a` renames the column `COLUMN` to `a`.
                Err(e) if !matches!(e, Fail::Fatal(_)) => self.pos = at,
                read => return read,
            }
        }
        self.change_column(start, statement_start)
    }

    /// `name ...` of `CHANGE [COLUMN]`.
    fn change_column(&mut self, start: usize, statement_start: usize) -> PR<AlterTableAction> {
        let name_at = self.pos;
        let name = self.column_path()?;
        if self.at_change_end() {
            return self.column_change_missing("CHANGE", statement_start);
        }
        // A default is set and dropped by the same action after either verb.
        if (self.kw_at(0, "SET") || self.kw_at(0, "DROP")) && self.kw_at(1, "DEFAULT") {
            self.pos = name_at;
            let first = self.one_column_change(start, "CHANGE", statement_start)?;
            return self.more_columns(first, "CHANGE", statement_start);
        }
        let after_name = self.pos;
        let action = match self.change_action() {
            Ok(Some(action)) if self.at_change_end() => action,
            Err(Fail::Fatal(e)) => return Err(Fail::Fatal(e)),
            tried => {
                if matches!(tried, Ok(Some(_))) {
                    // Keeps the position the change was read to for the syntax error.
                    let _: PR<()> = self.fail();
                }
                self.pos = after_name;
                let action = self.hive_change(&name, statement_start)?;
                return Ok(AlterTableAction::ChangeColumn {
                    name,
                    action,
                    span: self.span_from(start),
                });
            }
        };
        let first = AlterTableAction::ChangeColumn {
            name,
            action,
            span: self.span_from(start),
        };
        self.more_columns(first, "CHANGE", statement_start)
    }

    /// The rest of `ALTER [COLUMN] name ...`, after `ALTER`. `start` is where the action starts.
    pub(super) fn alter_column_action(
        &mut self,
        start: usize,
        statement_start: usize,
    ) -> PR<AlterTableAction> {
        self.eat_kw("COLUMN");
        let first = self.one_column_change(start, "ALTER", statement_start)?;
        self.more_columns(first, "ALTER", statement_start)
    }

    /// The changes of further columns after `first`, separated by commas (from Spark 4.0).
    fn more_columns(
        &mut self,
        first: AlterTableAction,
        verb: &str,
        statement_start: usize,
    ) -> PR<AlterTableAction> {
        if !self.at_next_column() {
            return Ok(first);
        }
        let mut actions = vec![first];
        while self.at_next_column() {
            self.pos += 1;
            let start = self.start();
            actions.push(self.one_column_change(start, verb, statement_start)?);
        }
        Ok(AlterTableAction::AlterColumns(actions))
    }

    /// Whether the change of another column follows.
    fn at_next_column(&self) -> bool {
        !self.opts.spark_3_5_grammar && self.sym_at(0, Sym::Comma)
    }

    /// Whether the change of one column ends here.
    fn at_change_end(&self) -> bool {
        self.at_statement_end() || self.at_next_column()
    }

    /// `name change`: one column of `ALTER COLUMN`.
    fn one_column_change(
        &mut self,
        start: usize,
        verb: &str,
        statement_start: usize,
    ) -> PR<AlterTableAction> {
        let name = self.column_path()?;
        if self.at_change_end() {
            return self.column_change_missing(verb, statement_start);
        }
        if let Some(action) = self.type_or_position()? {
            return Ok(AlterTableAction::ChangeColumn {
                name,
                action,
                span: self.span_from(start),
            });
        }
        let action = if self.eat_kw("COMMENT") {
            AlterColumnAction::Comment(self.string_after()?)
        } else if self.eat_not_null("SET") {
            AlterColumnAction::SetNotNull
        } else if self.eat_not_null("DROP") {
            AlterColumnAction::DropNotNull
        } else if self.kw_at(0, "SET") && self.kw_at(1, "DEFAULT") {
            self.pos += 2;
            AlterColumnAction::SetDefault(self.expr()?)
        } else if self.kw_at(0, "DROP") && self.kw_at(1, "DEFAULT") {
            self.pos += 2;
            AlterColumnAction::DropDefault
        } else {
            return self.fail();
        };
        Ok(AlterTableAction::AlterColumn {
            name,
            action,
            span: self.span_from(start),
        })
    }

    /// `PARTITION (...) CHANGE [COLUMN] old new type ...`, after the partition: Spark's grammar
    /// reads it, and Spark refuses it.
    pub(super) fn partition_change_column(
        &mut self,
        statement_start: usize,
    ) -> PR<AlterTableAction> {
        self.expect_kw("CHANGE")?;
        self.eat_kw("COLUMN");
        self.column_path()?;
        self.hive_column()?;
        Self::fatal(error::invalid_statement(
            "ALTER TABLE ... PARTITION ... CHANGE COLUMN",
            self.span_from(statement_start),
        ))
    }

    /// One change of `CHANGE [COLUMN] name`, or `None` when none starts here.
    fn change_action(&mut self) -> PR<Option<ChangeColumnAction>> {
        if let Some(action) = self.type_or_position()? {
            return Ok(Some(action));
        }
        Ok(if self.eat_kw("COMMENT") {
            Some(ChangeColumnAction::Comment(self.string_after()?))
        } else if self.eat_not_null("SET") {
            Some(ChangeColumnAction::SetNotNull)
        } else if self.eat_not_null("DROP") {
            Some(ChangeColumnAction::DropNotNull)
        } else {
            None
        })
    }

    /// `TYPE type`, `FIRST` or `AFTER column`.
    fn type_or_position(&mut self) -> PR<Option<ChangeColumnAction>> {
        if self.eat_kw("TYPE") {
            return Ok(Some(ChangeColumnAction::Type(self.data_type()?)));
        }
        self.column_position()
    }

    /// `FIRST` or `AFTER column`.
    fn column_position(&mut self) -> PR<Option<ChangeColumnAction>> {
        if self.eat_kw("FIRST") {
            return Ok(Some(ChangeColumnAction::First));
        }
        if self.eat_kw("AFTER") {
            return Ok(Some(ChangeColumnAction::After(self.column_name()?)));
        }
        Ok(None)
    }

    /// Hive's `new type ...` after the column `old`, with Spark's refusals of a rename and of
    /// `NOT NULL`, in its order and over the whole statement.
    fn hive_change(&mut self, old: &ColumnName, statement_start: usize) -> PR<ChangeColumnAction> {
        let (new, not_null, action) = self.hive_column()?;
        let span = self.span_from(statement_start);
        if matches!(old, ColumnName::Dynamic(_)) {
            return Self::fatal(error::unsupported(
                "IDENTIFIER(..) in ALTER TABLE ... CHANGE COLUMN with a new column definition",
                span,
            ));
        }
        let old = old.error_label();
        let same = old == new
            || (!self.opts.case_sensitive && krishiv_types::equals_ignore_case(&old, &new));
        if !same {
            return Self::fatal(error::legacy_error_temp_0034(
                "Renaming column",
                "ALTER COLUMN",
                Some("please run RENAME COLUMN instead"),
                span,
            ));
        }
        if not_null {
            return Self::fatal(error::legacy_error_temp_0034(
                "NOT NULL",
                "ALTER COLUMN",
                Some("please run ALTER COLUMN ... SET/DROP NOT NULL instead"),
                span,
            ));
        }
        Ok(action)
    }

    /// `new type [NOT NULL] [COMMENT '...'] [FIRST | AFTER column]` up to the statement's end: the
    /// new name, whether `NOT NULL` is written, and the change.
    fn hive_column(&mut self) -> PR<(String, bool, ChangeColumnAction)> {
        let new = self.name_part(true)?.value;
        let data_type = self.data_type()?;
        let not_null = self.kw_at(0, "NOT") && self.kw_at(1, "NULL");
        if not_null {
            self.pos += 2;
        }
        let comment = if self.eat_kw("COMMENT") {
            Some(self.string_after()?)
        } else {
            None
        };
        let position = self.column_position()?.map(Box::new);
        if !self.at_statement_end() {
            return self.fail();
        }
        let action = ChangeColumnAction::Hive {
            data_type,
            comment,
            position,
        };
        Ok((new, not_null, action))
    }

    /// `verb NOT NULL`.
    fn eat_not_null(&mut self, verb: &str) -> bool {
        let hit = self.kw_at(0, verb) && self.kw_at(1, "NOT") && self.kw_at(2, "NULL");
        self.pos += if hit { 3 } else { 0 };
        hit
    }

    /// Whether the statement ends here.
    fn at_statement_end(&self) -> bool {
        self.tok(0).is_none() || self.sym_at(0, Sym::Semi)
    }

    /// `_LEGACY_ERROR_TEMP_0035` of a column without a change, over the statement.
    fn column_change_missing<T>(&self, verb: &str, statement_start: usize) -> PR<T> {
        Self::fatal(error::legacy_error_temp_0035(
            format!(
                "ALTER TABLE table {verb} COLUMN requires a TYPE, a SET/DROP, a COMMENT, or a \
                 FIRST/AFTER"
            ),
            self.span_from(statement_start),
        ))
    }
}
