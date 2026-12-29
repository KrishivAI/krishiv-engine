// SPDX-License-Identifier: Apache-2.0
//! [`GroupedData`]: rows grouped by keys, and their aggregation.

use std::sync::Arc;

use krishiv_plan::{Expr, Grouping, PlanNode};

use super::{DataFrame, pivot};
use crate::column::Column;

/// Which groups of its keys a [`GroupedData`] aggregates.
#[derive(Debug, Clone)]
pub(super) enum Sets {
    /// All the keys together.
    GroupBy,
    /// Each prefix of the keys.
    Rollup,
    /// Each subset of the keys.
    Cube,
    /// These sets.
    Explicit(Vec<Vec<Expr>>),
}

/// Rows grouped by keys ([`DataFrame::group_by`], [`DataFrame::rollup`],
/// [`DataFrame::cube`], [`DataFrame::grouping_sets`]).
#[derive(Debug, Clone)]
pub struct GroupedData {
    pub(super) df: DataFrame,
    pub(super) keys: Vec<Expr>,
    pub(super) sets: Sets,
    /// Set by [`GroupedData::pivot`].
    pub(super) pivot: Option<pivot::Pivoting>,
}

impl GroupedData {
    /// One row per group: the keys, then `aggregates` (PySpark's
    /// `groupBy(...).agg(...)`).
    ///
    /// ```
    /// # use krishiv_session::functions::{col, count_star};
    /// # let s = krishiv_session::Session::new()?;
    /// let df = s.table("t").group_by(["k"]).agg([count_star().alias("n")]);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn agg(&self, aggregates: impl IntoIterator<Item = Column>) -> DataFrame {
        use krishiv_plan::ExprNode;
        if let Some(p) = &self.pivot {
            return self.pivot_agg(p, aggregates.into_iter().collect());
        }
        // The output keeps `expr AS name`; the grouping expressions are the bare
        // `expr`, as `GROUP BY expr` in SQL: an alias is not an input column.
        let mut output: Vec<Arc<Expr>> = self.keys.iter().cloned().map(Arc::new).collect();
        let bare = |k: &Expr| match &k.node {
            ExprNode::Alias { expr, .. } => Arc::clone(expr),
            _ => Arc::new(k.clone()),
        };
        let keys: Vec<Arc<Expr>> = self.keys.iter().map(bare).collect();
        output.extend(aggregates.into_iter().map(|c| Arc::new(c.expr)));
        let grouping = match &self.sets {
            Sets::GroupBy => Grouping::GroupBy(keys),
            Sets::Rollup => Grouping::Rollup(keys),
            Sets::Cube => Grouping::Cube(keys),
            Sets::Explicit(sets) => Grouping::GroupingSets {
                exprs: keys,
                sets: sets
                    .iter()
                    .map(|set| set.iter().map(bare).collect())
                    .collect(),
            },
        };
        self.df.derive(PlanNode::Aggregate {
            input: Arc::clone(&self.df.plan),
            grouping,
            aggregates: output,
            unsorted_map_keys_from: None,
        })
    }
}
