// SPDX-License-Identifier: Apache-2.0
//! Small checks the statement validator shares: foldable frame bounds, partition specs and DDL labels.

use super::*;
use crate::ast::Call;

/// Whether a frame bound is a value Spark can fold: literals, and
/// operators and casts over them (no columns, calls or subqueries).
pub(super) fn foldable(e: &Expr) -> bool {
    match &e.kind {
        ExprKind::Literal(_) => true,
        ExprKind::Nested(inner)
        | ExprKind::Unary(_, inner)
        | ExprKind::Not(inner)
        | ExprKind::Cast { expr: inner, .. }
        | ExprKind::IsNull { expr: inner, .. } => foldable(inner),
        ExprKind::Binary(a, _, b) => foldable(a) && foldable(b),
        ExprKind::Case {
            operand,
            branches,
            else_result,
        } => {
            operand.as_deref().is_none_or(foldable)
                && branches
                    .iter()
                    .all(|b| foldable(&b.condition) && foldable(&b.result))
                && else_result.as_deref().is_none_or(foldable)
        }
        _ => false,
    }
}

/// Spark's `visitNonOptionalPartitionSpec` (`ALTER TABLE` ADD, DROP, RENAME and SET LOCATION of a partition):
/// a key without a value is `INVALID_SQL_SYNTAX.EMPTY_PARTITION_VALUE`, the first in the spec map's order.
pub(super) fn non_optional(spec: &PartitionSpec) -> R {
    let keys: Vec<&str> = spec.parts.iter().map(|p| p.key.value.as_str()).collect();
    match keys::to_map_order(&keys).into_iter().find(|k| {
        spec.parts
            .iter()
            .any(|p| p.key.value == *k && p.value.is_none())
    }) {
        Some(key) => Err(at(
            InvalidSqlSyntaxEmptyPartitionValue {
                part_key: quote(key),
            },
            spec.span,
        )),
        None => Ok(()),
    }
}

/// A [`DdlName`] as Spark's `DESCRIBE ... AS JSON` error shows it: the
/// dotted parts, or the text of a computed name.
pub(super) fn ddl_label(name: &DdlName, sql: &str) -> String {
    match name {
        DdlName::Parts(name) => name
            .parts
            .iter()
            .map(|p| p.value.clone())
            .collect::<Vec<_>>()
            .join("."),
        DdlName::Dynamic(name) => name.span.text(sql).to_owned(),
    }
}

/// A name part in backticks, as Spark's error parameters print it.
pub(super) fn quote(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// A procedure's name, and each argument as the expression it is.
pub(super) fn call(c: &Call, sql: &str, opts: ParserOptions) -> R {
    let checker = Checker { sql, opts };
    checker.ddl_name(&c.name)?;
    for arg in &c.args {
        checker.expr(&arg.expr)?;
    }
    Ok(())
}
