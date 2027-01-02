// SPDX-License-Identifier: Apache-2.0
//! The plain words for refresh reasons, operators and annotations (design `0.4-ivm-fallback-docs.md`).
//!
//! `EXPLAIN INCREMENTAL`, refresh history and the docs page (`cargo xtask docs-mv-reasons`) read
//! them from here, so they cannot disagree. The ids are persisted and never change; a text may.

use std::borrow::Cow;

use super::{NonIncrementalOp, RecomputeCause, RefreshReason};

/// The operators with no [`NonIncrementalOp`] variant of their own that the classifier names:
/// `(name, text, what to do instead)`.
pub const OTHER_OPERATORS: [(&str, &str, &str); 10] = [
    ("sample", "TABLESAMPLE", ACCEPT),
    ("table_function", "a table function", ACCEPT),
    ("collect_metrics", "a metrics collector (observe)", ACCEPT),
    (
        "event_time_watermark",
        "an event-time watermark (withWatermark)",
        ACCEPT,
    ),
    ("stream_deduplicate", "dropDuplicates over a stream", ACCEPT),
    ("metric_view", "a read of a metric view", ACCEPT),
    ("lateral_join", "a lateral join", ACCEPT),
    (
        "unknown_join",
        "a join type that cannot be analyzed here",
        ACCEPT,
    ),
    (
        "unresolved_join",
        "a join whose inputs could not be resolved",
        ACCEPT,
    ),
    (
        "unresolved_or_unknown_operator",
        "an operator that cannot be analyzed here",
        ACCEPT,
    ),
];

const ACCEPT: &str = "accept a full refresh";

impl NonIncrementalOp {
    /// Every operator with a variant of its own, and every name in [`OTHER_OPERATORS`].
    #[must_use]
    pub fn all_known() -> Vec<Self> {
        Self::NAMED
            .into_iter()
            .chain(
                OTHER_OPERATORS
                    .iter()
                    .map(|(name, ..)| Self::Other((*name).to_owned())),
            )
            .collect()
    }

    /// What the operator is, in the words of the SQL or DataFrame call that makes it.
    #[must_use]
    pub fn plain_text(&self) -> Cow<'static, str> {
        self.words().map_or_else(
            || {
                Cow::Owned(format!(
                    "an operator that does not refresh incrementally ({})",
                    self.as_str()
                ))
            },
            |(text, _)| Cow::Borrowed(text),
        )
    }

    /// What to write instead, or that there is nothing but a full refresh.
    #[must_use]
    pub fn advice(&self) -> &'static str {
        self.words().map_or(ACCEPT, |(_, advice)| advice)
    }

    fn words(&self) -> Option<(&'static str, &'static str)> {
        Some(match self {
            Self::TemporalFilter => (
                "a filter or join condition that reads the current time",
                "filter on a stored column",
            ),
            Self::OuterJoin => (
                "a correlated scalar subquery that is not an aggregate without GROUP BY",
                "aggregate the subquery, for example with max(...)",
            ),
            Self::SemiJoin => (
                "an IN or EXISTS subquery that is not planned as a join, for example EXISTS with no column of the outer query",
                "write the subquery as a LEFT SEMI JOIN",
            ),
            Self::AntiJoin => (
                "a NOT IN or NOT EXISTS subquery that is not planned as a join, for example NOT EXISTS with no column of the outer query",
                "write the subquery as a LEFT ANTI JOIN",
            ),
            Self::NonEquiJoin => ("a join with no equality condition", "add an equality key"),
            Self::CrossJoin => (
                "a scalar subquery that is not an aggregate without GROUP BY",
                "aggregate the subquery, for example with max(...)",
            ),
            Self::NonLinearAggregate => (
                "an aggregate with no incremental rule, such as a user-defined aggregate",
                "use an aggregate from the incremental list",
            ),
            Self::MultiDistinctAggregate => (
                "several DISTINCT argument sets in one aggregate (no longer reported)",
                ACCEPT,
            ),
            Self::Limit => ("LIMIT, OFFSET or TAIL with no ORDER BY", ACCEPT),
            Self::SortLimit => (
                "ORDER BY with TAIL, with a LIMIT or OFFSET that is not a literal, or over a column without a total order",
                ACCEPT,
            ),
            Self::Window => ("a window function (no longer reported)", ACCEPT),
            Self::AsOfJoin => (
                "an as-of join that is nearest or within a tolerance, looks forward on numbers, dates, times or nested values, compares two types, has a condition besides its key equalities that may raise an error, or reads a right side with a column without a total order",
                ACCEPT,
            ),
            Self::NearestByJoin => ("NEAREST BY join (no longer reported)", ACCEPT),
            Self::RecursiveCte => (
                "a recursive CTE with a limit, or whose recursive term reads the previous round other than row by row and through inner or cross joins",
                ACCEPT,
            ),
            Self::PythonUdtf => (
                "a Python table function that is not deterministic, or that reads a TABLE argument or \
                 LATERAL columns, or mapInPandas, mapInArrow, applyInPandas or cogroup",
                ACCEPT,
            ),
            Self::UnroutableKeyType => (
                "a group, join or DISTINCT key that is or contains a calendar interval, variant, \
                 geometry or geography, or of an unresolved type",
                "key on a column of another type, or on a value taken out of it",
            ),
            Self::Other(name) => {
                return OTHER_OPERATORS
                    .iter()
                    .find(|(known, ..)| known == name)
                    .map(|&(_, text, advice)| (text, advice));
            }
        })
    }
}

impl RefreshReason {
    /// The reason in plain words: a sentence fragment with no trailing period. A reason this
    /// build does not know is its persisted name.
    #[must_use]
    pub fn plain_text(&self) -> Cow<'static, str> {
        Cow::Borrowed(match self {
            Self::InitialRefresh => {
                "first refresh: the whole result is built once (not a fallback)"
            }
            Self::FullRequested => "REFRESH ... FULL was requested",
            Self::IncrementalNever => "the view is declared INCREMENTAL NEVER",
            Self::NonIncrementalOperator(op) => {
                return Cow::Owned(format!(
                    "the query has an operator with no incremental rule: {}",
                    op.plain_text()
                ));
            }
            Self::NonDeterministicExpression => {
                "the query calls a function that is not deterministic outside the non-key columns \
                 of a view with a PRIMARY KEY, or one that could not be resolved"
            }
            Self::TimeDependentProjection => {
                "the query reads the current time outside a filter or join condition"
            }
            Self::DefinitionChanged => {
                "the view definition changed and was deployed with a full refresh"
            }
            Self::MissingOperatorState => {
                "the saved incremental state is missing or unreadable, or this version cannot \
                 maintain the view's query from changes"
            }
            Self::MvTableHistoryExpired => {
                "commits after the recorded view version were cleaned up"
            }
            Self::MvTableModifiedExternally => "someone else wrote to the view's table",
            Self::SourceSchemaChanged => "a source column the view reads changed type",
            Self::ExpiredSourceSnapshot => {
                "a source version the last refresh read is no longer available"
            }
            Self::LateRetractionFullRefresh => {
                "a source change retracted a row the view's state does not hold and \
                 krishiv.ivm.lateRetraction is not error"
            }
            Self::CostModelFull => "the cost model estimated that a full recompute is cheaper",
            Self::IncrementalPlanFailed => "building the plan of the incremental refresh failed",
            Self::Unknown(raw) => return Cow::Owned(raw.as_str().to_owned()),
        })
    }
}

impl RecomputeCause {
    /// Why the operator recomputes its touched groups, to follow "because".
    #[must_use]
    pub fn plain_text(self) -> &'static str {
        match self {
            Self::FloatAggregate => "a floating-point result cannot be adjusted exactly",
            Self::OrderDependentAggregate => {
                "the aggregate's result depends on the order of its input"
            }
            Self::NonLinearAggregate => "the aggregate cannot subtract a removed row",
            Self::WindowPartition => {
                "a changed row can move the window function's value on every row of its partition"
            }
        }
    }
}

impl RefreshReason {
    /// One value of each known reason, highest precedence first. The operator reason stands as
    /// the one for a window function.
    #[must_use]
    pub fn known_in_precedence_order() -> Vec<Self> {
        super::PRECEDENCE
            .iter()
            .map(|&kind| {
                if kind == "non_incremental_operator" {
                    Self::NonIncrementalOperator(NonIncrementalOp::Window)
                } else {
                    Self::from_name(kind)
                }
            })
            .collect()
    }
}
