// SPDX-License-Identifier: Apache-2.0
//! A column in a time travel clause (`FOR SYSTEM_TIME AS OF l.t`). Spark's `AstBuilder` refuses it
//! after parsing (`withTimeTravel`, v4.2.0 `AstBuilder.scala` 2623-2627: a timestamp expression
//! whose `references` are not empty is `_LEGACY_ERROR_TEMP_0056` at the expression). With
//! `krishiv.experimental.streaming.temporalJoin.enabled` on, the clause on the right side of a
//! join asks for an event-time temporal join instead (0.4 S18), which this build refuses by name
//! (`KRISHIV_TEMPORAL_JOIN_UNSUPPORTED`) until the operator exists. Likewise, with
//! `krishiv.experimental.streaming.lookupJoin.enabled` on, a `LOOKUP(r)` hint naming the right
//! side of a join of its `SELECT` asks for a lookup join, refused by name
//! (`KRISHIV_LOOKUP_JOIN_UNSUPPORTED`); off, the hint is ignored as Spark ignores an unknown hint.

use krishiv_common::error::{
    KrishivLookupJoinUnsupportedJoinType, KrishivLookupJoinUnsupportedNotBuilt,
    KrishivTemporalJoinUnsupportedJoinType, KrishivTemporalJoinUnsupportedNotBuilt,
    LegacyErrorTemp0056,
};

use super::{Checker, R, at};
use crate::ast::{
    Expr, ExprKind, Join, JoinKind, RelationExt, Select, TableFactor, TableFactorKind,
    TemporalClause, TemporalFault, TemporalKind,
};
use crate::error;

impl Checker<'_> {
    /// A time travel clause: its value, the parser's recorded fault, then a column reference.
    pub(super) fn temporal_clause(&self, t: &TemporalClause) -> R {
        self.expr(&t.value)?;
        match &t.fault {
            Some(TemporalFault::AtSyntaxDisabled(span)) => {
                return Err(error::time_travel_at_syntax(*span));
            }
            Some(TemporalFault::InvalidAtTimestamp(digits, span)) => {
                return Err(error::invalid_time_travel_timestamp_format(
                    digits.clone(),
                    *span,
                ));
            }
            Some(TemporalFault::Multiple(span)) => {
                let mut e = error::multiple_time_travel_spec(*span);
                if !self.opts.spark_4_3 {
                    e.error = e
                        .error
                        .in_release(krishiv_common::error::SparkRelease::V4_2);
                }
                return Err(e);
            }
            None => {}
        }
        self.time_travel_columns(t)
    }

    /// `_LEGACY_ERROR_TEMP_0056` for a timestamp clause that refers to a column.
    pub(super) fn time_travel_columns(&self, t: &TemporalClause) -> R {
        if t.kind == TemporalKind::Timestamp && refers_to_column(&t.value) {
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
            && refers_to_column(&t.value)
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

impl Checker<'_> {
    /// With the lookup join flag on, a `LOOKUP(r)` hint of `s` whose `r` names the right side of a
    /// join in `s`'s `FROM` is a lookup join, refused by name: `JOIN_TYPE` for a join other than
    /// inner or left outer, else `NOT_BUILT`. A hint naming no such side changes nothing.
    pub(super) fn lookup_hints(&self, s: &Select) -> R {
        if !self.opts.lookup_join {
            return Ok(());
        }
        let Some(from) = &s.from else { return Ok(()) };
        for hint in s
            .hints
            .iter()
            .filter(|h| h.name.value.eq_ignore_ascii_case("LOOKUP"))
        {
            let names = hint.params.iter().filter_map(|p| match &p.kind {
                ExprKind::Column(parts) => parts.last().map(|i| i.value.as_str()),
                _ => None,
            });
            for name in names {
                let joins = from.relations.iter().flat_map(|r| &r.extensions);
                for j in joins.filter_map(|e| match e {
                    RelationExt::Join(j) => Some(j),
                    _ => None,
                }) {
                    let Some(relation) = factor_name(&j.right) else {
                        continue;
                    };
                    if !relation.eq_ignore_ascii_case(name) {
                        continue;
                    }
                    let relation = format!("`{}`", relation.replace('`', "``"));
                    return Err(match join_type(j.kind) {
                        Some(join_type) => at(
                            KrishivLookupJoinUnsupportedJoinType {
                                relation,
                                join_type: join_type.to_owned(),
                            },
                            j.span,
                        ),
                        None => at(KrishivLookupJoinUnsupportedNotBuilt { relation }, hint.span),
                    });
                }
            }
        }
        Ok(())
    }
}

/// The name a hint uses for `f`: its alias, else a table's last name part.
fn factor_name(f: &TableFactor) -> Option<&str> {
    if let Some(alias) = f.alias.as_ref().and_then(|a| a.name.as_ref()) {
        return Some(&alias.value);
    }
    match &f.kind {
        TableFactorKind::Table { name, .. } => name.parts.last().map(|p| p.value.as_str()),
        _ => None,
    }
}

/// The name of a join type a temporal or lookup join cannot be, `None` for inner and left outer.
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
/// parsing: any column name outside a lambda (`AstBuilder.visitLambda` makes every name in a
/// lambda's body a lambda variable, its parameters or not) and nothing inside a subquery (its plan
/// is no child expression). A bare `current_timestamp` with reserved keywords off is a column here,
/// as in Spark (`visitCurrentLike`: `UnresolvedAttribute`).
fn refers_to_column(e: &Expr) -> bool {
    match &e.kind {
        ExprKind::Column(_) => true,
        ExprKind::Lambda { .. } => false,
        _ => {
            let mut found = false;
            e.for_each_child(&mut |c| found = found || refers_to_column(c));
            found
        }
    }
}
