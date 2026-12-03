// SPDX-License-Identifier: Apache-2.0
//! `spark.sql(text, t=df)` for an embedding host: SQL text that reads DataFrames by name.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::BoxFuture;
use krishiv_plan::{Cte, LogicalPlan, Plan, PlanNode, ReadSource};

use crate::QueryOptions;
use crate::dataframe::DataFrame;
use crate::session::Session;

impl Session {
    /// `sql` over `frames`, which its text reads by the names given. The host also holds each
    /// of them as a temporary view of that name while this runs: a command (any statement that
    /// is not a query) runs against those views, as [`Self::sql`] does. A query's lowered plan
    /// takes the frames' plans as `WITH` definitions around it, as Spark Connect's
    /// `WithRelations` does, so its DataFrame no longer needs the views.
    ///
    /// # Errors
    /// As [`Self::sql`].
    pub fn sql_over<'a>(
        &'a self,
        sql: &'a str,
        frames: &'a [(String, DataFrame)],
    ) -> BoxFuture<'a, Result<DataFrame, KrishivError>> {
        Box::pin(async move {
            let (query, is_command) = self.sql_kind(sql).await?;
            if is_command {
                return Ok(query);
            }
            let ctes = frames.iter().map(|(name, _)| Cte {
                name: name.clone(),
                plan: Arc::new(LogicalPlan::new(PlanNode::Read(ReadSource::Table {
                    name: vec![name.clone()],
                    options: std::collections::BTreeMap::new(),
                }))),
            });
            let plan = Plan::try_new(LogicalPlan::new(PlanNode::WithCte {
                input: Arc::clone(query.plan()),
                ctes: ctes.collect(),
            }))?;
            let frames: Vec<_> = frames
                .iter()
                .map(|(name, frame)| (vec![name.clone()], frame.clone()))
                .collect();
            self.from_plan_over(&plan, QueryOptions::default(), &frames)
                .await
        })
    }
}
