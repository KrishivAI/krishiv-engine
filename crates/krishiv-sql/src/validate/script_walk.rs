// SPDX-License-Identifier: Apache-2.0
//! The checks on every expression, query and statement inside a script (kept out of `mod.rs`,
//! which is at the file-size cap).

use super::*;

/// The checks `AstBuilder` makes on a script, in source order: the refusals of `CONTINUE` handlers
/// and cursors, and the checks of every expression, query and statement inside.
pub(super) fn script(c: &crate::ast::Compound, sql: &str, opts: ParserOptions) -> R {
    use crate::ast::{HandlerBody, ScriptStatement as S};
    fn list(items: &[S], sql: &str, opts: ParserOptions) -> R {
        items
            .iter()
            .try_for_each(|item| item_checks(item, sql, opts))
    }
    fn item_checks(item: &S, sql: &str, opts: ParserOptions) -> R {
        let checker = Checker { sql, opts };
        match item {
            S::Sql(s) => statement(s, sql, opts),
            S::Declare(d) => {
                // Neither a type nor a default: refused before anything runs, as for a session variable.
                if d.data_type.is_none() && d.default.is_none() {
                    return Err(at(InvalidSqlSyntaxVariableTypeOrDefaultRequired {}, d.span));
                }
                if let Some(t) = &d.data_type {
                    data_type(t, opts)?;
                }
                d.default.as_ref().map_or(Ok(()), |e| checker.expr(e))
            }
            S::Condition(_) | S::Leave(_) | S::Iterate(_) => Ok(()),
            S::Cursor(span) => Err(at(UnsupportedFeatureSqlCursor {}, *span)),
            S::Handler(h) => {
                if h.continue_handler {
                    return Err(at(UnsupportedFeatureContinueExceptionHandler {}, h.span));
                }
                match &h.body {
                    HandlerBody::Compound(c) => script(c, sql, opts),
                    HandlerBody::Sql(s) => statement(s, sql, opts),
                    HandlerBody::Assign(a) => {
                        statement(&Statement::SetVariable(a.clone()), sql, opts)
                    }
                }
            }
            S::Assign(a) => statement(&Statement::SetVariable(a.clone()), sql, opts),
            S::If(i) => {
                for b in &i.branches {
                    checker.expr(&b.condition)?;
                    list(&b.body, sql, opts)?;
                }
                i.else_body
                    .as_deref()
                    .map_or(Ok(()), |e| list(e, sql, opts))
            }
            S::Case(c) => {
                if let Some(subject) = &c.subject {
                    checker.expr(subject)?;
                }
                for b in &c.branches {
                    checker.expr(&b.condition)?;
                    list(&b.body, sql, opts)?;
                }
                c.else_body
                    .as_deref()
                    .map_or(Ok(()), |e| list(e, sql, opts))
            }
            S::While(w) => {
                checker.expr(&w.condition)?;
                list(&w.body, sql, opts)
            }
            S::Repeat(r) => {
                list(&r.body, sql, opts)?;
                checker.expr(&r.condition)
            }
            S::Loop(l) => list(&l.body, sql, opts),
            S::For(f) => {
                query(&f.query, sql, opts)?;
                list(&f.body, sql, opts)
            }
            S::Compound(c) => script(c, sql, opts),
        }
    }
    list(&c.body, sql, opts)
}
