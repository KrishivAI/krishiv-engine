// SPDX-License-Identifier: Apache-2.0
//! Index statements, in the form the Lance connector for Spark adds (open Spark has no grammar for
//! them: `CREATE INDEX .. ON` is another statement):
//!
//! ```text
//! ALTER TABLE <name> CREATE INDEX <index> USING <method> (<col>, ..) [WITH (<key> = <value>, ..)]
//! ALTER TABLE <name> DROP INDEX <index>
//! ALTER TABLE <name> OPTIMIZE INDEX <index>
//! SHOW INDEXES { FROM | IN } <name>
//! ```
//!
//! Spark's `ALTER TABLE` has no `CREATE` or `OPTIMIZE` action, drops no `INDEX`, and refuses `SHOW
//! INDEXES`, so nothing Spark parses changes. Which methods, columns and options exist is the
//! table format's question, not the parser's.

use super::{PR, Parser};
use crate::ast::{AlterTableAction, CreateIndex, ShowIndexes, Statement};

impl Parser<'_> {
    /// Whether an `ALTER TABLE` action at the cursor is about an index.
    pub(super) fn at_index_action(&self) -> bool {
        self.any_kw_at(0, &["CREATE", "DROP", "OPTIMIZE"]) && self.kw_at(1, "INDEX")
    }

    /// The `CREATE INDEX`, `DROP INDEX` or `OPTIMIZE INDEX` action (see the module docs).
    pub(super) fn index_action(&mut self) -> PR<AlterTableAction> {
        let start = self.start();
        if self.eat_kw("CREATE") {
            self.expect_kw("INDEX")?;
            let name = self.ident()?;
            self.expect_kw("USING")?;
            let method = self.ident()?;
            let columns = self.paren_list(Self::table_name)?;
            let options = if self.eat_kw("WITH") {
                self.property_list(false)?
            } else {
                Vec::new()
            };
            return Ok(AlterTableAction::CreateIndex(Box::new(CreateIndex {
                name,
                method,
                columns,
                options,
                span: self.span_from(start),
            })));
        }
        let optimize = self.eat_kw("OPTIMIZE");
        if !optimize {
            self.expect_kw("DROP")?;
        }
        self.expect_kw("INDEX")?;
        let name = self.ident()?;
        let span = self.span_from(start);
        Ok(if optimize {
            AlterTableAction::OptimizeIndex { name, span }
        } else {
            AlterTableAction::DropIndex { name, span }
        })
    }

    /// Whether the statement at the cursor is `SHOW INDEXES FROM|IN ..`.
    pub(super) fn at_show_indexes(&self) -> bool {
        self.kw_at(0, "SHOW") && self.kw_at(1, "INDEXES") && self.any_kw_at(2, &["FROM", "IN"])
    }

    /// A `SHOW INDEXES` statement (see the module docs).
    pub(super) fn show_indexes_command(&mut self) -> PR<Statement> {
        self.nested(|p| {
            let start = p.start();
            p.expect_kw("SHOW")?;
            p.expect_kw("INDEXES")?;
            if !p.eat_kw("FROM") {
                p.expect_kw("IN")?;
            }
            let table = p.ddl_name()?;
            let span = p.span_from(start);
            p.command_end()?;
            Ok(Statement::ShowIndexes(ShowIndexes { table, span }))
        })
    }
}
