// SPDX-License-Identifier: Apache-2.0
//! A column in a time travel clause (`FOR SYSTEM_TIME AS OF l.t`). Spark's `AstBuilder` refuses it
//! after parsing (`withTimeTravel`, v4.2.0 `AstBuilder.scala` 2623-2627: a timestamp expression
//! whose `references` are not empty is `_LEGACY_ERROR_TEMP_0056` at the expression). With
//! `krishiv.experimental.streaming.temporalJoin.enabled` on, the clause on the right side of a
//! join asks for an event-time temporal join instead (0.4 S18), which this build refuses by name
//! (`KRISHIV_TEMPORAL_JOIN_UNSUPPORTED`) until the operator exists.

use krishiv_common::error::{
    KrishivTemporalJoinUnsupportedJoinType, KrishivTemporalJoinUnsupportedNotBuilt,
    LegacyErrorTemp0056,
};

use super::{Checker, R, at};
use crate::ast::{Expr, ExprKind, Join, JoinKind, TableFactorKind, TemporalClause, TemporalKind};

impl Checker<'_> {
    /// `_LEGACY_ERROR_TEMP_0056` for a timestamp clause that refers to a column.
    pub(super) fn time_travel_columns(&self, t: &TemporalClause) -> R {
        if t.kind == TemporalKind::Timestamp && refers_to_column(&t.value, &mut Vec::new()) {
            return Err(at(
                LegacyErrorTemp0056 {
                    reason: "timestamp expression cannot refer to any columns".to_owned(),
                },
                t.value.span,
            ));
        }
        Ok(())
    }

    /// The right side of `j`: with the temporal join flag on, a timestamp clause there that
    /// refers to a column is a temporal join, refused by name; then the side's own checks.
    pub(super) fn join_right(&self, j: &Join) -> R {
        if self.opts.temporal_join
            && let TableFactorKind::Table {
                name,
                temporal: Some(t),
                ..
            } = &j.right.kind
            && t.kind == TemporalKind::Timestamp
            && refers_to_column(&t.value, &mut Vec::new())
        {
            let relation = name
                .parts
                .iter()
                .map(|p| format!("`{}`", p.value.replace('`', "``")))
                .collect::<Vec<_>>()
                .join(".");
            let time_column = self.sql.get(t.value.span.start..t.value.span.end);
            let time_column = time_column.unwrap_or_default().to_owned();
            return Err(match join_type(j.kind) {
                Some(join_type) => at(
                    KrishivTemporalJoinUnsupportedJoinType {
                        relation,
                        time_column,
                        join_type: join_type.to_owned(),
                    },
                    j.span,
                ),
                None => at(
                    KrishivTemporalJoinUnsupportedNotBuilt {
                        relation,
                        time_column,
                    },
                    t.span,
                ),
            });
        }
        self.factor(&j.right)
    }
}

/// The name of a join type a temporal join cannot be, `None` for inner and left outer.
fn join_type(kind: JoinKind) -> Option<&'static str> {
    match kind {
        JoinKind::Inner | JoinKind::Left => None,
        JoinKind::Cross => Some("CROSS"),
        JoinKind::Right => Some("RIGHT OUTER"),
        JoinKind::Full => Some("FULL OUTER"),
        JoinKind::LeftSemi => Some("LEFT SEMI"),
        JoinKind::LeftAnti => Some("LEFT ANTI"),
    }
}

/// Whether `e` refers to a column as Spark's `Expression.references` sees it right after
/// parsing: any column name but a lambda's own parameter (`AstBuilder.visitLambda` makes those
/// lambda variables) and nothing inside a subquery (its plan is no child expression). A bare
/// `current_timestamp` with reserved keywords off is a column here, as in Spark
/// (`visitCurrentLike`: `UnresolvedAttribute`).
fn refers_to_column(e: &Expr, lambda_params: &mut Vec<String>) -> bool {
    match &e.kind {
        ExprKind::Column(parts) => parts.first().is_none_or(|first| {
            !lambda_params
                .iter()
                .any(|p| p.eq_ignore_ascii_case(&first.value))
        }),
        ExprKind::Lambda { params, body } => {
            let before = lambda_params.len();
            lambda_params.extend(params.iter().map(|p| p.value.clone()));
            let found = refers_to_column(body, lambda_params);
            lambda_params.truncate(before);
            found
        }
        _ => {
            let mut found = false;
            e.for_each_child(&mut |c| found = found || refers_to_column(c, lambda_params));
            found
        }
    }
}
