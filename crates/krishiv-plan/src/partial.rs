// SPDX-License-Identifier: Apache-2.0
//! The state columns of a [`PlanNode::PartialAggregate`](crate::PlanNode).
//!
//! The executor owns the states; this names their types for the aggregates
//! whose states are simple enough to move below a join, so the optimizer can
//! type the node. The physical planner refuses a plan where the two disagree.
//! [`contains_finalize_state`] finds the per-row finalisation of merged states
//! that rules must not move out of a `Project` item.

use krishiv_types::{DataType, DecimalType};

use crate::{
    AttrId, BoundColumn, Expr, ExprNode, FunctionId, FunctionKind, ResolvedExpr, ResolvedFunction,
};

/// Whether `e` holds a [`ResolvedExpr::FinalizeState`]: valid only inside a
/// `Project` item, so a rule that would move `e` elsewhere (into a filter,
/// a join condition, an aggregate, below the `Project`) leaves it in place.
#[must_use]
pub fn contains_finalize_state(e: &Expr) -> bool {
    let mut found = false;
    let _ = crate::walk::visit_distinct(crate::walk::Node::Expr(e), |n| {
        if let crate::walk::Node::Expr(x) = n
            && matches!(
                x.node,
                ExprNode::Resolved(ResolvedExpr::FinalizeState { .. })
            )
        {
            found = true;
            return std::ops::ControlFlow::Break(());
        }
        std::ops::ControlFlow::Continue(())
    });
    found
}

/// The state columns of `call` over a raw argument of type `raw_type`, numbered
/// from `first`, or `None` when its state cannot be computed apart from its
/// result: anything but the registry's aggregates `count`, `sum`, `avg`, `min`
/// and `max`, a `DISTINCT` or a `FILTER`.
#[must_use]
pub fn partial_state_columns(
    call: &ResolvedFunction,
    raw_type: &DataType,
    first: AttrId,
) -> Option<Vec<BoundColumn>> {
    if call.distinct
        || call.filter.is_some()
        || !call.within_group.is_empty()
        || call.kind != FunctionKind::Aggregate
        || !matches!(call.id, FunctionId::Registry { .. })
    {
        return None;
    }
    let name = call.id.name();
    // An interval's `sum` and `avg` keep months or microseconds with a count,
    // which the partial form does not lay out: they stay above the join.
    if matches!(name, "sum" | "avg" | "mean")
        && matches!(
            raw_type,
            DataType::YearMonthInterval { .. } | DataType::DayTimeInterval { .. }
        )
    {
        return None;
    }
    let out = call.data_type.clone();
    let parts: Vec<(&str, DataType, bool)> = match (name, &out) {
        ("count", _) => vec![("count", DataType::Long, false)],
        ("sum", DataType::Decimal(_)) => {
            vec![("sum", out, true), ("nonempty", DataType::Boolean, false)]
        }
        ("sum", _) => vec![("sum", out, true)],
        ("avg" | "mean", _) => vec![
            ("sum", avg_sum_type(raw_type)?, true),
            ("count", DataType::Long, false),
        ],
        ("min" | "max", _) => vec![("value", out, true)],
        _ => return None,
    };
    let mut columns = Vec::with_capacity(parts.len());
    for (offset, (suffix, data_type, nullable)) in (0_u64..).zip(parts) {
        columns.push(BoundColumn {
            id: AttrId(first.0.checked_add(offset)?),
            name: format!("{name}#{suffix}"),
            data_type,
            nullable,
        });
    }
    Some(columns)
}

/// The running sum of an `avg`: a decimal widened by 10 digits, else a double.
fn avg_sum_type(raw_type: &DataType) -> Option<DataType> {
    Some(match raw_type {
        DataType::Decimal(d) => {
            let precision = (u32::from(d.precision()) + 10).min(38);
            DataType::Decimal(DecimalType::try_new(precision, u32::from(d.scale())).ok()?)
        }
        _ => DataType::Double,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call(name: &str, data_type: DataType) -> ResolvedFunction {
        ResolvedFunction {
            id: FunctionId::Registry {
                name: name.to_owned(),
                id: 1,
            },
            kind: FunctionKind::Aggregate,
            args: Vec::new(),
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type,
            nullable: true,
            deterministic: true,
            ansi: None,
        }
    }

    fn decimal(p: u32, s: u32) -> DataType {
        DataType::Decimal(DecimalType::try_new(p, s).unwrap())
    }

    fn parts(call: &ResolvedFunction, raw: &DataType) -> Vec<(String, DataType, bool)> {
        partial_state_columns(call, raw, AttrId(7))
            .unwrap()
            .into_iter()
            .map(|c| (c.name, c.data_type, c.nullable))
            .collect()
    }

    #[test]
    fn an_intervals_sum_and_avg_have_no_partial_form() {
        let day = DataType::DEFAULT_DAY_TIME_INTERVAL;
        let month = DataType::DEFAULT_YEAR_MONTH_INTERVAL;
        for raw in [&day, &month] {
            for name in ["sum", "avg", "mean"] {
                assert!(partial_state_columns(&call(name, raw.clone()), raw, AttrId(7)).is_none());
            }
            assert_eq!(parts(&call("min", raw.clone()), raw).len(), 1);
        }
    }

    #[test]
    fn states_match_the_functions() {
        let long = DataType::Long;
        let n = |s: &str| s.to_owned();
        assert_eq!(
            parts(&call("count", long.clone()), &DataType::Integer),
            [(n("count#count"), long.clone(), false)]
        );
        assert_eq!(
            parts(&call("sum", long.clone()), &DataType::Integer),
            [(n("sum#sum"), long.clone(), true)]
        );
        assert_eq!(
            parts(&call("sum", decimal(20, 2)), &decimal(10, 2)),
            [
                (n("sum#sum"), decimal(20, 2), true),
                (n("sum#nonempty"), DataType::Boolean, false)
            ]
        );
        assert_eq!(
            parts(&call("avg", DataType::Double), &DataType::Integer),
            [
                (n("avg#sum"), DataType::Double, true),
                (n("avg#count"), long.clone(), false)
            ]
        );
        assert_eq!(
            parts(&call("mean", decimal(14, 6)), &decimal(36, 2)),
            [
                (n("mean#sum"), decimal(38, 2), true),
                (n("mean#count"), long, false)
            ]
        );
        assert_eq!(
            parts(&call("max", DataType::String), &DataType::String),
            [(n("max#value"), DataType::String, true)]
        );
    }

    /// The plan cache tells apart nodes that differ only in their states, and
    /// calls that differ only in a merge's raw type.
    #[test]
    fn the_cache_key_covers_the_states() {
        use std::sync::Arc;

        use crate::cache::normalized_subtree_hash;
        use crate::{Expr, ExprNode, LogicalPlan, PlanNode, ResolvedExpr};

        let column = BoundColumn {
            id: AttrId(1),
            name: "k".to_owned(),
            data_type: DataType::Long,
            nullable: false,
        };
        let key = Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
            column.clone(),
        ))));
        let node = |states: Vec<BoundColumn>, raw_type: DataType, merged: bool| {
            let mut f = call("sum", DataType::Long);
            f.args = vec![Arc::new(Expr::new(ExprNode::Resolved(
                ResolvedExpr::StateInput {
                    columns: vec![Arc::clone(&key)],
                    raw_type,
                },
            )))];
            LogicalPlan::new(PlanNode::PartialAggregate {
                input: Arc::new(LogicalPlan::new(PlanNode::OneRowRelation)),
                keys: vec![Arc::clone(&key)],
                aggregates: vec![Arc::new(Expr::new(ExprNode::Resolved(
                    ResolvedExpr::Function(f),
                )))],
                states,
                merged,
            })
        };
        let long = DataType::Long;
        let base = normalized_subtree_hash(&node(vec![column.clone()], long.clone(), false));
        assert_eq!(
            base,
            normalized_subtree_hash(&node(vec![column.clone()], long.clone(), false))
        );
        let other_states = node(
            vec![BoundColumn {
                data_type: DataType::Double,
                ..column.clone()
            }],
            long.clone(),
            false,
        );
        assert_ne!(base, normalized_subtree_hash(&other_states));
        let other_raw = node(vec![column.clone()], DataType::Integer, false);
        assert_ne!(base, normalized_subtree_hash(&other_raw));
        // A merged partial has one row per key over the whole input, an
        // unmerged one per task: neither the cache key nor the canonical
        // encoding may treat them as the same plan.
        let merged = node(vec![column.clone()], long.clone(), true);
        assert_ne!(base, normalized_subtree_hash(&merged));
        assert_eq!(
            normalized_subtree_hash(&merged),
            normalized_subtree_hash(&node(vec![column.clone()], long.clone(), true))
        );
        let encoding =
            |plan: LogicalPlan| crate::Plan::try_new(plan).map(|p| p.canonical_encoding());
        assert_ne!(
            encoding(node(vec![column.clone()], long.clone(), false)).ok(),
            encoding(node(vec![column], long, true)).ok()
        );
    }

    #[test]
    fn states_are_numbered_from_first() {
        let avg = call("avg", DataType::Double);
        let columns = partial_state_columns(&avg, &DataType::Long, AttrId(7)).unwrap();
        let ids: Vec<u64> = columns.iter().map(|c| c.id.0).collect();
        assert_eq!(ids, [7, 8]);
        assert!(partial_state_columns(&avg, &DataType::Long, AttrId(u64::MAX)).is_none());
    }

    #[test]
    fn other_calls_have_no_state_here() {
        let raw = DataType::Long;
        assert!(partial_state_columns(&call("first", raw.clone()), &raw, AttrId(0)).is_none());
        assert!(partial_state_columns(&call("stddev", raw.clone()), &raw, AttrId(0)).is_none());
        let mut distinct = call("sum", raw.clone());
        distinct.distinct = true;
        assert!(partial_state_columns(&distinct, &raw, AttrId(0)).is_none());
        let mut filtered = call("sum", raw.clone());
        filtered.filter = Some(std::sync::Arc::new(crate::Expr::new(
            crate::ExprNode::Literal(crate::Literal::Boolean(true)),
        )));
        assert!(partial_state_columns(&filtered, &raw, AttrId(0)).is_none());
        let mut window = call("sum", raw.clone());
        window.kind = FunctionKind::Window;
        assert!(partial_state_columns(&window, &raw, AttrId(0)).is_none());
        let mut builtin = call("sum", raw.clone());
        builtin.id = FunctionId::Builtin(crate::Builtin::Add);
        assert!(partial_state_columns(&builtin, &raw, AttrId(0)).is_none());
    }

    fn state(id: u64) -> std::sync::Arc<Expr> {
        std::sync::Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
            BoundColumn {
                id: AttrId(id),
                name: "sum_state".to_owned(),
                data_type: DataType::Long,
                nullable: true,
            },
        ))))
    }

    fn finalize(name: &str, columns: Vec<std::sync::Arc<Expr>>) -> Expr {
        Expr::new(ExprNode::Resolved(ResolvedExpr::FinalizeState {
            function: Box::new(call(name, DataType::Long)),
            columns,
            raw_type: DataType::Long,
        }))
    }

    /// Two finalisations of one function over different states display (and
    /// so match in the exec planner's moved expressions) differently; the
    /// function and the state ids show.
    #[test]
    fn finalisations_over_other_states_display_differently() {
        let a = finalize("sum", vec![state(12), state(13)]);
        let b = finalize("sum", vec![state(14), state(15)]);
        let (da, db) = (crate::identity_string(&a), crate::identity_string(&b));
        assert_ne!(da, db);
        assert!(
            da.contains("finalize(sum") && da.contains("#12") && da.contains("#13"),
            "{da}"
        );
    }

    /// A finalisation is found under other expressions, is deterministic
    /// when its call is, and raises as its call's final step does: a
    /// numeric `sum` raises only under ANSI.
    #[test]
    fn a_finalisation_is_found_and_classified() {
        let f = std::sync::Arc::new(finalize("sum", vec![state(1)]));
        let alias = Expr::new(ExprNode::Resolved(ResolvedExpr::Alias {
            expr: std::sync::Arc::clone(&f),
            output: BoundColumn {
                id: AttrId(2),
                name: "total".to_owned(),
                data_type: DataType::Long,
                nullable: true,
            },
        }));
        assert!(contains_finalize_state(&alias));
        assert!(!contains_finalize_state(&state(1)));
        assert!(crate::is_deterministic(&f));
        assert!(!crate::may_raise(&f, false));
        assert!(crate::may_raise(&f, true));
        assert!(crate::runs_on_any_row(&f, false));
        assert!(!crate::runs_on_any_row(&f, true));
        let mut nondeterministic = call("sum", DataType::Long);
        nondeterministic.deterministic = false;
        let g = Expr::new(ExprNode::Resolved(ResolvedExpr::FinalizeState {
            function: Box::new(nondeterministic),
            columns: vec![state(1)],
            raw_type: DataType::Long,
        }));
        assert!(!crate::is_deterministic(&g));
    }
}
