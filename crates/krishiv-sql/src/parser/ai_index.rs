// SPDX-License-Identifier: Apache-2.0
//! The AI index statements (ADR 0083; a Krishiv extension, open Spark has no such grammar):
//!
//! ```text
//! CREATE AI INDEX [IF NOT EXISTS] name ON t { (col [, ..]) | AUTO COLUMNS }
//!   [KEY (k [, ..])] [USING MODEL 'model'] [OPTIONS (key [=] literal, ..)]
//! REFRESH AI INDEX name ON t
//! DROP AI INDEX [IF EXISTS] name ON t
//! SHOW AI INDEXES [{ ON | FROM | IN } t]
//! ```
//!
//! `AI`, `INDEX` and `INDEXES` stay non-reserved. `REFRESH AI INDEX ..` alone is also a sentence
//! Spark reads (`REFRESH <path>`, any text): it is taken only with the name and the `ON` after
//! it. Which columns, options and models an index supports is the session's question.

use super::{PR, Parser};
use crate::ast::{AiIndex, AiIndexColumns, AiIndexCommand, Statement};

impl Parser<'_> {
    /// Whether the statement at the cursor is one of the AI index statements.
    pub(super) fn at_ai_index(&self) -> bool {
        if !self.kw_at(1, "AI") {
            return false;
        }
        if self.kw_at(0, "SHOW") {
            return self.kw_at(2, "INDEXES");
        }
        self.kw_at(2, "INDEX")
            && (self.any_kw_at(0, &["CREATE", "DROP"])
                || (self.kw_at(0, "REFRESH") && self.kw_at(4, "ON")))
    }

    /// An AI index statement (see the module docs).
    pub(super) fn ai_index_command(&mut self) -> PR<Statement> {
        self.nested(|p| {
            let start = p.start();
            let command = if p.eat_kw("CREATE") {
                p.create_ai_index()?
            } else if p.eat_kw("REFRESH") {
                p.expect_kw("AI")?;
                p.expect_kw("INDEX")?;
                let name = p.name_part(true)?.value;
                p.expect_kw("ON")?;
                AiIndexCommand::Refresh {
                    name,
                    table: p.ddl_name()?,
                }
            } else if p.eat_kw("DROP") {
                p.expect_kw("AI")?;
                p.expect_kw("INDEX")?;
                let if_exists = p.kw_at(0, "IF") && p.kw_at(1, "EXISTS");
                if if_exists {
                    p.pos += 2;
                }
                let name = p.name_part(true)?.value;
                p.expect_kw("ON")?;
                AiIndexCommand::Drop {
                    name,
                    table: p.ddl_name()?,
                    if_exists,
                }
            } else {
                p.expect_kw("SHOW")?;
                p.expect_kw("AI")?;
                p.expect_kw("INDEXES")?;
                let table = if p.eat_kw("ON") || p.eat_kw("FROM") || p.eat_kw("IN") {
                    Some(p.ddl_name()?)
                } else {
                    None
                };
                AiIndexCommand::Show { table }
            };
            let span = p.span_from(start);
            p.command_end()?;
            Ok(Statement::AiIndex(Box::new(AiIndex { command, span })))
        })
    }

    /// `CREATE AI INDEX ..`, after the `CREATE`.
    fn create_ai_index(&mut self) -> PR<AiIndexCommand> {
        self.expect_kw("AI")?;
        self.expect_kw("INDEX")?;
        let if_not_exists = self.kw_at(0, "IF") && self.kw_at(1, "NOT") && self.kw_at(2, "EXISTS");
        if if_not_exists {
            self.pos += 3;
        }
        let name = self.name_part(true)?.value;
        self.expect_kw("ON")?;
        let table = self.ddl_name()?;
        let columns = if self.eat_kw("AUTO") {
            self.expect_kw("COLUMNS")?;
            AiIndexColumns::Auto
        } else {
            AiIndexColumns::Named(self.paren_list(|p| Ok(p.name_part(true)?.value))?)
        };
        let key = if self.eat_kw("KEY") {
            self.paren_list(|p| Ok(p.name_part(true)?.value))?
        } else {
            Vec::new()
        };
        let model = if self.eat_kw("USING") {
            self.expect_kw("MODEL")?;
            match self.string_lit() {
                Some(model) => Some(model),
                None => return self.fail(),
            }
        } else {
            None
        };
        let options = if self.eat_kw("OPTIONS") {
            self.property_list(false)?
        } else {
            Vec::new()
        };
        Ok(AiIndexCommand::Create {
            name,
            table,
            columns,
            key,
            model,
            options,
            if_not_exists,
        })
    }
}
