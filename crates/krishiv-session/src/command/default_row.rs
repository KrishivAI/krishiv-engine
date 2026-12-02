// SPDX-License-Identifier: Apache-2.0
//! `SET VAR` row queries that read a variable's default: a bare `DEFAULT` item rewritten to the
//! default, and an embedded one refused.

use krishiv_sql::ast::{Expr, ExprKind, Query, SetExprKind};

use super::{contains_default, is_bare_default};
use crate::Session;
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

impl Session {
    /// Whether a `DEFAULT` of the row query `query` (`inner`) is no column: only then is an embedded
    /// `DEFAULT` the keyword. A `VALUES` row reads no column. For a `SELECT`, the `DEFAULT`
    /// references alone are resolved over the rest of the query (an error's suggestion list names at
    /// most five columns).
    pub(super) async fn default_is_unresolved(&self, query: &Query, inner: &str) -> bool {
        if matches!(query.body.kind, SetExprKind::Values(_)) {
            return true;
        }
        let Some(probe) = default_probe(query, inner) else {
            return false;
        };
        let sql = super::padded_select("", &probe, query.span.start, "");
        let Err(e) = self.analyze_variable_query(&sql).await else {
            return false;
        };
        e.error_class().name().starts_with("UNRESOLVED_COLUMN")
            && e.message_parameters()
                .iter()
                .any(|(k, v)| *k == "objectName" && v.eq_ignore_ascii_case("`default`"))
    }

    /// Whether the select list of `query` (`inner`) has more than `targets` columns once its `*`
    /// items are expanded: such a row has no `DEFAULT` keyword. The other items are read as `NULL`
    /// so that only the `*` items need resolving.
    pub(super) async fn star_row_is_wider(
        &self,
        query: &Query,
        inner: &str,
        targets: usize,
    ) -> bool {
        let Some(probe) = star_probe(query, inner) else {
            return false;
        };
        let sql = super::padded_select("", &probe, query.span.start, "");
        self.analyze_variable_query(&sql)
            .await
            .is_ok_and(|a| a.analyzed.output.len() > targets)
    }
}

/// `inner` with every select item but the `*` ones replaced by `NULL`; `None` without a `*` item.
fn star_probe(query: &Query, inner: &str) -> Option<String> {
    let SetExprKind::Select(select) = &query.body.kind else {
        return None;
    };
    let is_star = |e: &Expr| matches!(e.kind, ExprKind::Wildcard { .. });
    if !select.projection.iter().any(|i| is_star(&i.expr)) {
        return None;
    }
    let mut text = inner.to_owned();
    for item in select.projection.iter().rev() {
        if is_star(&item.expr) {
            continue;
        }
        let start = item.expr.span.start.checked_sub(query.span.start)?;
        let end = item.expr.span.end.checked_sub(query.span.start)?;
        if !text.is_char_boundary(start) || !text.is_char_boundary(end) || start > end {
            return None;
        }
        text.replace_range(start..end, "NULL");
    }
    Some(text)
}

/// `inner` with the whole select list replaced by its `DEFAULT` references, each as written (under
/// `spark.sql.caseSensitive` a column answers some spellings and not others).
fn default_probe(query: &Query, inner: &str) -> Option<String> {
    let SetExprKind::Select(select) = &query.body.kind else {
        return None;
    };
    let range = |from: usize, to: usize| {
        Some(from.checked_sub(query.span.start)?..to.checked_sub(query.span.start)?)
    };
    let mut references: Vec<&str> = Vec::new();
    let mut stack: Vec<&Expr> = select.projection.iter().map(|i| &i.expr).collect();
    while let Some(e) = stack.pop() {
        if is_bare_default(e) {
            let written = inner.get(range(e.span.start, e.span.end)?)?;
            if !references.contains(&written) {
                references.push(written);
            }
        } else {
            e.for_each_child(&mut |child| stack.push(child));
        }
    }
    let list = range(
        select.projection.first()?.expr.span.start,
        select.projection.last()?.expr.span.end,
    )?;
    inner.get(list.clone())?;
    let mut text = inner.to_owned();
    text.replace_range(list, &references.join(", "));
    Some(text)
}

/// Whether the row query's select list or `VALUES` rows hold a `DEFAULT` that is part of an
/// expression: Spark raises `DEFAULT_PLACEMENT_INVALID` for it. In a row with more items than the
/// `targets` variables, `DEFAULT` is no keyword (it is an unresolved column).
pub(super) fn row_query_has_embedded_default(query: &Query, targets: usize) -> bool {
    let too_wide = match &query.body.kind {
        SetExprKind::Select(select) => select.projection.len() > targets,
        SetExprKind::Values(values) => values.rows.iter().any(|row| match &row.kind {
            ExprKind::Row(items) => items.len() > targets,
            _ => false,
        }),
        _ => false,
    };
    if too_wide {
        return false;
    }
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
