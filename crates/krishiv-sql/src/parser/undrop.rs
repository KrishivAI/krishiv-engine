// SPDX-License-Identifier: Apache-2.0
//! Databricks' soft-delete statements (a Krishiv extension; open Spark has no such grammar):
//!
//! ```text
//! UNDROP TABLE|SCHEMA|CATALOG { <name> [WITH ID '<id>'] | WITH ID '<id>' }
//! SHOW TABLES|SCHEMAS|CATALOGS DROPPED [{ FROM | IN } <name>] [LIMIT <n>]
//! ```
//!
//! `UNDROP` starts no Spark statement, and Spark's `SHOW TABLES|SCHEMAS|CATALOGS` has no
//! `DROPPED` word, so nothing Spark parses changes. Which catalog keeps dropped objects is the
//! session's question, not the parser's.

use super::{PR, Parser};
use crate::ast::{DroppedKind, ShowDropped, Statement, Undrop};

impl Parser<'_> {
    /// Whether the statement at the cursor is `UNDROP ..` or `SHOW TABLES|SCHEMAS|CATALOGS DROPPED`.
    pub(super) fn at_undrop(&self) -> bool {
        self.kw_at(0, "UNDROP")
            || (self.kw_at(0, "SHOW")
                && self.any_kw_at(1, &["TABLES", "SCHEMAS", "CATALOGS"])
                && self.kw_at(2, "DROPPED"))
    }

    /// An `UNDROP` or `SHOW .. DROPPED` statement (see the module docs).
    pub(super) fn undrop_command(&mut self) -> PR<Statement> {
        self.nested(|p| {
            let start = p.start();
            if p.eat_kw("UNDROP") {
                let kind = if p.eat_kw("TABLE") {
                    DroppedKind::Table
                } else if p.eat_kw("SCHEMA") {
                    DroppedKind::Schema
                } else {
                    p.expect_kw("CATALOG")?;
                    DroppedKind::Catalog
                };
                // Databricks' form names the object by its id alone.
                let name = if p.kw_at(0, "WITH") && p.kw_at(1, "ID") {
                    None
                } else {
                    Some(p.ddl_name()?)
                };
                let id = if p.eat_kw("WITH") {
                    p.expect_kw("ID")?;
                    match p.string_lit() {
                        Some(id) => Some(id),
                        None => return p.fail(),
                    }
                } else {
                    None
                };
                if name.is_none() && id.is_none() {
                    return p.fail();
                }
                let span = p.span_from(start);
                p.command_end()?;
                return Ok(Statement::Undrop(Undrop {
                    kind,
                    name,
                    id,
                    span,
                }));
            }
            p.expect_kw("SHOW")?;
            let kind = if p.eat_kw("TABLES") {
                DroppedKind::Table
            } else if p.eat_kw("SCHEMAS") {
                DroppedKind::Schema
            } else {
                p.expect_kw("CATALOGS")?;
                DroppedKind::Catalog
            };
            p.expect_kw("DROPPED")?;
            let scope = if kind != DroppedKind::Catalog && (p.eat_kw("IN") || p.eat_kw("FROM")) {
                Some(p.ddl_name()?)
            } else {
                None
            };
            let limit = if p.eat_kw("LIMIT") {
                match p.integer_text()?.parse::<u64>() {
                    Ok(n) => Some(n),
                    Err(_) => return p.fail(),
                }
            } else {
                None
            };
            let span = p.span_from(start);
            p.command_end()?;
            Ok(Statement::ShowDropped(ShowDropped {
                kind,
                scope,
                limit,
                span,
            }))
        })
    }
}
