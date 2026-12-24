// SPDX-License-Identifier: Apache-2.0
//! Delta Lake's table layout statements (`DeltaSqlBase.g4`; open Spark has no such grammar):
//!
//! ```text
//! OPTIMIZE { <name> | '<path>' } [FULL] [WHERE <predicate>] [ZORDER BY { (<col>, ..) | <col>, .. }]
//! REORG TABLE { <name> | '<path>' } [WHERE <predicate>] APPLY (PURGE)
//! ```
//!
//! Neither word starts a Spark statement, so nothing Spark parses changes. Which tables can run
//! them is the session's question, not the parser's. A statement Delta's grammar does not match is
//! left to Spark's parser, which refuses it at its first word; so is one here, unless the failure
//! is inside the predicate.

use super::{Fail, PR, Parser};
use crate::ast::{DdlName, Ident, ObjectName, Optimize, Reorg, Statement};
use crate::lexer::Sym;

impl Parser<'_> {
    /// Whether the statement at the cursor is `OPTIMIZE ..` or `REORG ..`.
    pub(super) fn at_optimize(&self) -> bool {
        self.any_kw_at(0, &["OPTIMIZE", "REORG"])
    }

    /// An `OPTIMIZE` or `REORG TABLE` statement (see the module docs).
    pub(super) fn optimize_command(&mut self) -> PR<Statement> {
        let first = self.pos;
        let mut in_predicate = false;
        let parsed = self.layout_statement(&mut in_predicate);
        if matches!(parsed, Err(Fail::Syntax)) && !in_predicate {
            self.far = first;
            self.matched = None;
            self.missing = None;
            self.extra = None;
        }
        parsed
    }

    /// The statement itself; `in_predicate` is left true when its predicate does not parse.
    fn layout_statement(&mut self, in_predicate: &mut bool) -> PR<Statement> {
        self.nested(|p| {
            let start = p.start();
            if p.eat_kw("OPTIMIZE") {
                let table = p.delta_table()?;
                let full = p.eat_kw("FULL");
                *in_predicate = p.kw_at(0, "WHERE") && p.tok(1).is_some();
                let where_clause = p.opt_clause("WHERE")?;
                // Delta takes all the words up to `ZORDER` as the predicate.
                *in_predicate = where_clause.is_some() && !p.kw_at(0, "ZORDER");
                let zorder_by = if p.eat_kw("ZORDER") {
                    p.expect_kw("BY")?;
                    if p.sym_at(0, Sym::LParen) {
                        p.paren_list(Self::table_name)?
                    } else {
                        p.comma_sep(Self::table_name)?
                    }
                } else {
                    Vec::new()
                };
                let span = p.span_from(start);
                p.command_end()?;
                return Ok(Statement::Optimize(Box::new(Optimize {
                    table,
                    full,
                    where_clause,
                    zorder_by,
                    span,
                })));
            }
            p.expect_kw("REORG")?;
            p.expect_kw("TABLE")?;
            let table = p.delta_table()?;
            *in_predicate = p.kw_at(0, "WHERE") && p.tok(1).is_some();
            let where_clause = p.opt_clause("WHERE")?;
            *in_predicate = false;
            p.expect_kw("APPLY")?;
            p.expect_sym(Sym::LParen)?;
            p.expect_kw("PURGE")?;
            p.expect_sym(Sym::RParen)?;
            let span = p.span_from(start);
            p.command_end()?;
            Ok(Statement::Reorg(Box::new(Reorg {
                table,
                where_clause,
                span,
            })))
        })
    }

    /// A table name, or a quoted path read as `` delta.`<path>` ``. Delta's grammar has no
    /// `IDENTIFIER(..)` here.
    fn delta_table(&mut self) -> PR<DdlName> {
        let start = self.start();
        let Some(path) = self.single_string() else {
            return self.table_name().map(DdlName::Parts);
        };
        let span = self.span_from(start);
        let part = |value: String| Ident {
            value,
            quoted: true,
            span,
        };
        Ok(DdlName::Parts(ObjectName {
            parts: vec![part("delta".to_owned()), part(path)],
            span,
        }))
    }
}
