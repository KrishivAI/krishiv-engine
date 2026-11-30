// SPDX-License-Identifier: Apache-2.0
//! `SET VAR` row queries that read a variable's default: a bare `DEFAULT` item rewritten to the
//! default, and an embedded one refused.

use krishiv_sql::ast::{Expr, ExprKind, Query, SetExprKind};

use super::{contains_default, is_bare_default};
use crate::variables::StoredVariable;

/// The text of the row query `query` (`inner`) with each bare `DEFAULT` of its select list replaced by
/// the default of the variable it is assigned to; `None` unless the query is a plain `SELECT` with one
/// item per target and at least one bare `DEFAULT`.
pub(super) fn default_row_query(
    query: &Query,
    inner: &str,
    stored: &[StoredVariable],
) -> Option<String> {
    // The expressions that may hold a bare `DEFAULT`: a select list, or the one row of `VALUES`.
    let exprs: Vec<&Expr> = match &query.body.kind {
        SetExprKind::Select(select) => select.projection.iter().map(|i| &i.expr).collect(),
        SetExprKind::Values(values) if values.rows.len() == 1 && stored.len() == 1 => {
            vec![&values.rows[0]]
        }
        _ => return None,
    };
    if exprs.len() != stored.len() || !exprs.iter().any(|e| is_bare_default(e)) {
        return None;
    }
    let mut text = inner.to_owned();
    if matches!(query.body.kind, SetExprKind::Values(_)) {
        // `VALUES` cannot hold the default's scalar subquery: a one-row `SELECT` reads it.
        let var = &stored[0];
        // `LIMIT` and `OFFSET` after the `VALUES` keep applying to the one row.
        if !query.order_by.is_empty() || !query.sort_by.is_empty() {
            return None;
        }
        let tail_from = query.body.span.end.checked_sub(query.span.start)?;
        let tail = text.get(tail_from..)?;
        return Some(match &var.default_query {
            Some(q) => format!("SELECT ({q}){tail}"),
            None => format!(
                "SELECT CAST(NULL AS {}){tail}",
                var.data_type.simple_string()
            ),
        });
    }
    for (expr, var) in exprs.into_iter().zip(stored).rev() {
        if !is_bare_default(expr) {
            continue;
        }
        let replacement = match &var.default_query {
            Some(q) => format!("({q})"),
            None => format!("CAST(NULL AS {})", var.data_type.simple_string()),
        };
        let start = expr.span.start.checked_sub(query.span.start)?;
        let end = expr.span.end.checked_sub(query.span.start)?;
        if !text.is_char_boundary(start) || !text.is_char_boundary(end) || start > end {
            return None;
        }
        text.replace_range(start..end, &replacement);
    }
    Some(text)
}

/// Whether the row query's select list or `VALUES` rows hold a `DEFAULT` that is part of an
/// expression: Spark raises `DEFAULT_PLACEMENT_INVALID` for it.
pub(super) fn row_query_has_embedded_default(query: &Query) -> bool {
    let items: Vec<&Expr> = match &query.body.kind {
        SetExprKind::Select(select) => select.projection.iter().map(|i| &i.expr).collect(),
        SetExprKind::Values(values) => values
            .rows
            .iter()
            .flat_map(|row| match &row.kind {
                ExprKind::Row(items) => items.iter().map(|i| &i.expr).collect(),
                _ => vec![row],
            })
            .collect(),
        _ => return false,
    };
    items
        .into_iter()
        .any(|e| !is_bare_default(e) && contains_default(e))
}
