// SPDX-License-Identifier: Apache-2.0
//! `spark.sql(text, t=df)` for an embedding host: SQL text that reads DataFrames by name.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::BoxFuture;
use krishiv_plan::{Cte, LogicalPlan, Plan, PlanNode, ReadSource};

use crate::QueryOptions;
use crate::dataframe::DataFrame;
use crate::session::{QueryEnv, Session, Substitution};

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
        self.sql_over_with(sql, frames, Substitution::Due)
    }

    /// [`Self::sql_over`] for text whose `${name}` references were already substituted
    /// ([`Self::bind_sql_columns`]): they are not substituted again.
    ///
    /// # Errors
    /// As [`Self::sql`].
    pub fn sql_over_substituted<'a>(
        &'a self,
        sql: &'a str,
        frames: &'a [(String, DataFrame)],
    ) -> BoxFuture<'a, Result<DataFrame, KrishivError>> {
        self.sql_over_with(sql, frames, Substitution::Done)
    }

    fn sql_over_with<'a>(
        &'a self,
        sql: &'a str,
        frames: &'a [(String, DataFrame)],
        substitution: Substitution,
    ) -> BoxFuture<'a, Result<DataFrame, KrishivError>> {
        Box::pin(async move {
            let (query, is_command) = self.sql_kind_with(sql, substitution).await?;
            if is_command {
                return Ok(query);
            }
            let ctes = frames.iter().map(|(name, _)| Cte {
                name: name.clone(),
                plan: Arc::new(LogicalPlan::new(PlanNode::Read(ReadSource::Table {
                    name: vec![name.clone()],
                    options: std::collections::BTreeMap::new(),
                    time_travel: None,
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
            // The rebuilt frame keeps the request tags of this handle (`interruptTag`) and the
            // statement the query was made from (its text and class in `system.queries`).
            let options = QueryOptions {
                request_tags: self.request_tags.to_vec(),
                platform_tags: self.platform_tags.clone(),
                ..QueryOptions::default()
            };
            let over = self.from_plan_over(&plan, options, &frames).await?;
            Ok(match query.statement_for_derived() {
                Some(env) => over.with_first_statement(QueryEnv::clone(&env)),
                None => over,
            })
        })
    }
}
