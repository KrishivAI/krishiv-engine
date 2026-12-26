// SPDX-License-Identifier: Apache-2.0
//! Joins that pair rows by something other than a key: nearest-by joins and `zip`.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::{NearestBy, Origin, PlanNode, nearest_by_join};

use super::DataFrame;
use crate::column::Column;

impl DataFrame {
    /// Joins each row with the `num_results` rows of `right` nearest to it by `ranking` (PySpark's
    /// `nearestByJoin`, Spark 4.2). `direction` is `similarity` (the largest ranking is the nearest)
    /// or `distance` (the smallest is); `mode` is `exact` or `approx`, which both give the exact
    /// result here; `join_type` is `inner` or `left_outer`. A `NULL` ranking is never a match.
    ///
    /// # Errors
    ///
    /// The `NEAREST_BY_JOIN` class of an argument Spark refuses, or of a session without cross joins
    /// (`spark.sql.crossJoin.enabled`).
    ///
    /// ```
    /// # use krishiv_session::functions::{abs, col};
    /// # let s = krishiv_session::Session::new()?;
    /// let gap = abs(col("score") - col("pscore"));
    /// let df = s.table("users").nearest_by_join(
    ///     &s.table("products"), gap, 1, "exact", "distance", "inner",
    /// )?;
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn nearest_by_join(
        &self,
        right: &Self,
        ranking: Column,
        num_results: i32,
        mode: &str,
        direction: &str,
        join_type: &str,
    ) -> Result<Self, KrishivError> {
        let cross_join = self.session.parser_options().cross_join;
        let by = NearestBy::parse(
            join_type,
            mode,
            direction,
            i64::from(num_results),
            cross_join,
        )?;
        let plan = nearest_by_join(
            Arc::clone(&self.plan),
            Arc::clone(&right.plan),
            Arc::new(ranking.expr),
            by,
            Origin::default(),
        );
        Ok(self.pair(right, plan.node.clone()))
    }

    /// This frame's columns beside those of `other`, row by row (PySpark's `zip`, Spark 4.3). Both
    /// frames must be selections over the same frame; others fail the first action with
    /// `ZIP_PLANS_NOT_MERGEABLE`.
    ///
    /// ```
    /// # use krishiv_session::functions::col;
    /// # let s = krishiv_session::Session::new()?;
    /// let t = s.table("t");
    /// let df = t.select([col("a")]).zip(&t.select([col("b")]));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn zip(&self, other: &Self) -> Self {
        self.pair(
            other,
            PlanNode::Zip {
                left: Arc::clone(&self.plan),
                right: Arc::clone(&other.plan),
            },
        )
    }
}
