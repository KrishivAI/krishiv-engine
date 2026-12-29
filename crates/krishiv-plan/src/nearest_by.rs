// SPDX-License-Identifier: Apache-2.0
//! `NEAREST BY` joins (Spark 4.2's `NearestByJoin`), as every front end builds them: SQL's
//! `JOIN ... EXACT NEAREST k BY SIMILARITY ranking`, the DataFrame `nearestByJoin` and the Connect
//! `NearestByJoin` relation.
//!
//! Spark rewrites the join to a `max_by`/`min_by` of `k` rows over a cross join
//! (`RewriteNearestByJoin`). Here the same rows are the first `k` of a `row_number()` over the left
//! row's id, ordered by the ranking (largest first for `similarity`, smallest first for `distance`,
//! nulls last), over the cross join. The two internal columns are dropped again.

use std::sync::Arc;

use krishiv_common::error::{
    KrishivError, NearestByJoinCrossJoinNotEnabled, NearestByJoinNumResultsOutOfRange,
    NearestByJoinUnsupportedDirection, NearestByJoinUnsupportedJoinType,
    NearestByJoinUnsupportedMode,
};

use crate::{
    Expr, ExprNode, JoinCondition, JoinKind, Literal, LogicalPlan, NEAREST_BY_ID_COLUMN,
    NullOrdering, Origin, PlanNode, SortOrder, Star, WindowExpr, WindowSpec, WindowSpecRef,
};

/// `NearestByJoin.MaxNumResults`: the most rows a left row may be matched with.
const MAX_NUM_RESULTS: i64 = 100_000;

/// The name of the internal rank column (never an output column).
const RANK: &str = "__nearest_rank__";
/// `true` on every right row of a left outer join, NULL on the row padding an unmatched left row.
const MATCH: &str = "__nearest_match__";

/// The checked arguments of a `NEAREST BY` join.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NearestBy {
    /// Whether a left row without a match is kept, padded with NULLs (`LEFT OUTER`).
    pub outer: bool,
    /// Whether the largest ranking is the nearest (`SIMILARITY`); otherwise the smallest is.
    pub similarity: bool,
    /// The most right rows a left row is matched with.
    pub num_results: i64,
}

impl NearestBy {
    /// The arguments of the DataFrame API and Spark Connect, checked in Spark's order: join type,
    /// mode, direction, the result count, then `spark.sql.crossJoin.enabled` (`cross_join`).
    ///
    /// Both modes give the exact result, as Spark's own do.
    ///
    /// # Errors
    /// The `NEAREST_BY_JOIN` class of the first argument Spark refuses.
    pub fn parse(
        join_type: &str,
        mode: &str,
        direction: &str,
        num_results: i64,
        cross_join: bool,
    ) -> Result<Self, KrishivError> {
        let outer = match join_type.to_lowercase().replace('_', "").as_str() {
            "inner" => false,
            "leftouter" | "left" => true,
            _ => {
                return Err(NearestByJoinUnsupportedJoinType {
                    join_type: join_type.to_owned(),
                    supported: "'INNER', 'LEFT OUTER'".to_owned(),
                }
                .into());
            }
        };
        if !matches!(mode.to_lowercase().as_str(), "approx" | "exact") {
            return Err(NearestByJoinUnsupportedMode {
                mode: mode.to_owned(),
                supported: "'approx', 'exact'".to_owned(),
            }
            .into());
        }
        let similarity = match direction.to_lowercase().as_str() {
            "distance" => false,
            "similarity" => true,
            _ => {
                return Err(NearestByJoinUnsupportedDirection {
                    direction: direction.to_owned(),
                    supported: "'distance', 'similarity'".to_owned(),
                }
                .into());
            }
        };
        if let Some(e) = nearest_by_out_of_range(Some(num_results), &num_results.to_string()) {
            return Err(e.into());
        }
        if !cross_join {
            return Err(NearestByJoinCrossJoinNotEnabled {}.into());
        }
        Ok(Self {
            outer,
            similarity,
            num_results,
        })
    }
}

/// The error for a result count outside `1..=100000`; `value` is `None` when `text` is no `i64`.
#[must_use]
pub fn nearest_by_out_of_range(
    value: Option<i64>,
    text: &str,
) -> Option<NearestByJoinNumResultsOutOfRange> {
    if value.is_some_and(|v| (1..=MAX_NUM_RESULTS).contains(&v)) {
        return None;
    }
    Some(NearestByJoinNumResultsOutOfRange {
        num_results: value.map_or_else(|| text.to_owned(), |v| v.to_string()),
        min: "1".to_owned(),
        max: MAX_NUM_RESULTS.to_string(),
    })
}

/// `left` joined with the rows of `right` nearest to each of its rows by `ranking`. Every node
/// carries `origin`.
#[must_use]
pub fn nearest_by_join(
    left: Arc<LogicalPlan>,
    right: Arc<LogicalPlan>,
    ranking: Arc<Expr>,
    by: NearestBy,
    origin: Origin,
) -> LogicalPlan {
    let node = |n: PlanNode| LogicalPlan::new(n).with_origin(origin);
    let column = |name: &str| Arc::new(Expr::column([name]).with_origin(origin));
    let call = |name: &str, args: Vec<Expr>| Expr::function(name, args).with_origin(origin);
    let star = |except: Vec<Vec<String>>| {
        Arc::new(
            Expr::new(ExprNode::Star(Star {
                qualifier: Vec::new(),
                except,
                replace: Vec::new(),
                position: None,
                regex: None,
                plan_id: None,
            }))
            .with_origin(origin),
        )
    };
    let id = call("monotonically_increasing_id", Vec::new()).alias(NEAREST_BY_ID_COLUMN);
    let left = node(PlanNode::Project {
        input: left,
        exprs: vec![star(Vec::new()), Arc::new(id)],
    });
    // Spark's `MaxMinByK` skips a NULL ranking, so a right row ranked NULL is never a match. An inner
    // join drops those rows in a filter (a filter may hold a non-deterministic ranking, `rand() + x`).
    // A left outer join drops them in its condition, so a left row left with none is still padded; a
    // join condition refuses a non-deterministic ranking, so `LEFT OUTER ... NEAREST BY rand()` fails.
    let not_null = Arc::new(call("isnotnull", vec![ranking.as_ref().clone()]));
    let (right, kind, condition) = if by.outer {
        let marker = Expr::new(ExprNode::Literal(Literal::Boolean(true)))
            .with_origin(origin)
            .alias(MATCH);
        (
            Arc::new(node(PlanNode::Project {
                input: right,
                exprs: vec![star(Vec::new()), Arc::new(marker)],
            })),
            JoinKind::LeftOuter,
            JoinCondition::On(Arc::clone(&not_null)),
        )
    } else {
        (right, JoinKind::Inner, JoinCondition::None)
    };
    let crossed = node(PlanNode::Join {
        left: Arc::new(left),
        right,
        kind,
        condition,
    });
    let joined = if by.outer {
        crossed
    } else {
        node(PlanNode::Filter {
            input: Arc::new(crossed),
            predicate: not_null,
        })
    };
    // The padded row has no candidate: ranking it could raise (`1 / coalesce(right.s, 0)`).
    let ranking = if by.outer {
        Arc::new(call(
            "if",
            vec![
                call("isnotnull", vec![column(MATCH).as_ref().clone()]),
                ranking.as_ref().clone(),
                Expr::new(ExprNode::Literal(Literal::Null(None))).with_origin(origin),
            ],
        ))
    } else {
        ranking
    };
    let order = if by.similarity {
        SortOrder::desc(ranking)
    } else {
        SortOrder {
            nulls: NullOrdering::NullsLast,
            ..SortOrder::asc(ranking)
        }
    };
    let row_number = Expr::new(ExprNode::Window(WindowExpr {
        function: Arc::new(call("row_number", Vec::new())),
        window: WindowSpecRef::Spec(WindowSpec {
            partition_by: vec![column(NEAREST_BY_ID_COLUMN)],
            order_by: vec![order],
            frame: None,
        }),
    }))
    .with_origin(origin);
    let ranked = node(PlanNode::Project {
        input: Arc::new(joined),
        exprs: vec![star(Vec::new()), Arc::new(row_number.alias(RANK))],
    });
    let limit = Expr::new(ExprNode::Literal(Literal::Long(by.num_results))).with_origin(origin);
    let kept = node(PlanNode::Filter {
        input: Arc::new(ranked),
        predicate: Arc::new(call("<=", vec![column(RANK).as_ref().clone(), limit])),
    });
    let mut internal = vec![vec![NEAREST_BY_ID_COLUMN.to_owned()], vec![RANK.to_owned()]];
    if by.outer {
        internal.push(vec![MATCH.to_owned()]);
    }
    node(PlanNode::Project {
        input: Arc::new(kept),
        exprs: vec![star(internal)],
    })
}
