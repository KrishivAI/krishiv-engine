// SPDX-License-Identifier: Apache-2.0
//! Scans of a top-level `SET VAR` / default expression tree: a bare `DEFAULT` that is not the
//! whole value, and a subquery, both refused as in Spark.

use krishiv_sql::ast::{Expr, ExprKind};

use super::is_bare_default;

/// Whether any node of the top-level expression tree `e` (windows
/// included) matches `pred`. Subquery plans are not crossed: a `Query` is
/// not an [`Expr`], so a `DEFAULT` inside one still resolves as a column
/// there, and a subquery inside one is not the top-level subquery these
/// checks look for.
fn expr_any(e: &Expr, pred: &dyn Fn(&Expr) -> bool) -> bool {
    let mut stack = vec![e];
    while let Some(node) = stack.pop() {
        if pred(node) {
            return true;
        }
        node.for_each_child(&mut |child| stack.push(child));
    }
    false
}

/// Whether the top-level expression tree holds a bare `DEFAULT` that is
/// not the whole value: there it cannot read a default, as in Spark.
pub(crate) fn contains_default(e: &Expr) -> bool {
    expr_any(e, &is_bare_default)
}

/// Whether the top-level expression tree holds a subquery: a default
/// cannot hold one, as in Spark.
pub(crate) fn contains_subquery(e: &Expr) -> bool {
    expr_any(e, &|node| {
        matches!(
            node.kind,
            ExprKind::Exists(_) | ExprKind::Subquery(_) | ExprKind::InSubquery { .. }
        )
    })
}
