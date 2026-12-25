// SPDX-License-Identifier: Apache-2.0
//! Frames that read another frame's columns: lateral joins, and frames used as subquery columns.

use std::any::Any;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::{Expr, JoinCondition, JoinKind, LogicalPlan, SubqueryKind};

use super::DataFrame;
use crate::column::Column;

impl DataFrame {
    /// Joins each row with the rows `right` gives for it (PySpark's `lateralJoin`): `right` may read
    /// this frame's columns by name. `outer` keeps the rows without a match (`left_outer`).
    ///
    /// ```
    /// # use krishiv_session::functions::col;
    /// # let s = krishiv_session::Session::new()?;
    /// let orders = s.table("orders").filter(col("customer").eq(col("c.id")));
    /// let df = s.table("customers").alias("c").lateral_join(&orders, None, false);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn lateral_join(&self, right: &Self, condition: Option<Column>, outer: bool) -> Self {
        let kind = if outer {
            JoinKind::LateralLeft
        } else {
            JoinKind::LateralInner
        };
        let condition =
            condition.map_or(JoinCondition::None, |c| JoinCondition::On(Arc::new(c.expr)));
        self.join_with(right, kind, condition)
    }

    /// This one-column, one-row frame as a value (PySpark's `scalar`); no row gives `NULL`, more than
    /// one fails the query. Its plan may read the columns of the frame the column is used in.
    ///
    /// # Errors
    ///
    /// The error found while building this frame (an invalid table name).
    ///
    /// ```
    /// # use krishiv_session::functions::{col, max};
    /// # let s = krishiv_session::Session::new()?;
    /// let top = s.range(0, 10, 1, None).select([max(col("id"))]).scalar()?;
    /// let df = s.range(0, 20, 1, None).filter(col("id").gt(top));
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn scalar(&self) -> Result<Column, KrishivError> {
        self.subquery(SubqueryKind::Scalar)
    }

    /// Whether this frame has a row, as a condition (PySpark's `exists`). Its plan may read the columns
    /// of the frame the condition is used in.
    ///
    /// # Errors
    ///
    /// As [`Self::scalar`].
    ///
    /// ```
    /// # use krishiv_session::functions::col;
    /// # let s = krishiv_session::Session::new()?;
    /// let orders = s.table("orders").filter(col("customer").eq(col("c.id")));
    /// let df = s.table("customers").alias("c").filter(orders.exists()?);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    pub fn exists(&self) -> Result<Column, KrishivError> {
        self.subquery(SubqueryKind::Exists)
    }

    /// This frame's plan as a subquery of `kind`. The expression keeps what this frame keeps alive: the
    /// frame it is used in does not know this one.
    pub(crate) fn subquery(&self, kind: SubqueryKind) -> Result<Column, KrishivError> {
        if let Some(e) = &self.invalid {
            return Err(e.clone());
        }
        let plan = LogicalPlan::clone(&self.plan).keeping(self.keep.clone());
        Ok(Column::new(Expr::subquery(kind, plan)))
    }

    /// This frame, which also keeps `handles` alive as long as it, a frame derived from it or a subquery
    /// column made of it lives (the bindings' temporary tables).
    #[doc(hidden)]
    #[must_use]
    pub fn keeping(
        mut self,
        handles: impl IntoIterator<Item = Arc<dyn Any + Send + Sync>>,
    ) -> Self {
        self.keep.extend(handles);
        self
    }
}
