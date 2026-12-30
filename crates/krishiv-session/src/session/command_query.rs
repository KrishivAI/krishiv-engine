// SPDX-License-Identifier: Apache-2.0
//! A listed query for a command that does its work outside a physical plan (`VACUUM`): its row in
//! `system.queries`, its admission permit, its memory pool and its cancellation, as
//! [`Session::start_query`] gives them to a plan.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_exec::{ExecConfig, QueryContext, QueryId, WorkloadClass};
use krishiv_memory::SpillScope;

use super::{PendingFold, QueryEnv, QueryFold, QueryStart, Session, env};

/// The running query of a command. Dropped before [`Self::finish`], it is cancelled and its row ends
/// as cancelled.
pub(crate) struct CommandQuery {
    query: Arc<QueryContext>,
    pending: PendingFold,
}

impl CommandQuery {
    /// The context the command's work runs under.
    pub(crate) fn context(&self) -> &Arc<QueryContext> {
        &self.query
    }

    /// Closes the query's row with the command's outcome.
    pub(crate) fn finish(mut self, error: Option<&KrishivError>) {
        if let Some(fold) = self.pending.0.take() {
            fold.finish(error);
        }
    }
}

impl Session {
    /// Admits and starts a query of class `class` with no plan.
    ///
    /// # Errors
    /// A closed or draining session; the admission controller's refusal; a cancellation that came
    /// before the query was attached.
    pub(crate) async fn start_command_query(
        &self,
        env: &QueryEnv,
        class: krishiv_sql::StatementClass,
    ) -> Result<CommandQuery, KrishivError> {
        self.check_open()?;
        let (log_id, permit) = self.admit_query(env, false, class).await?.into_parts();
        // The limits the admission fixed (a resource group's), as for a plan.
        let limits = permit.limits();
        self.state.activity.query_started();
        let id = QueryId(self.state.runtime.reserve_tagged(
            self.state.number,
            self.state.queries.session_id(),
            &log_id,
            self.tagging_of_row(&log_id),
        ));
        let pool = self.state.memory.child_with_priority(
            &crate::system::pool_name(&log_id),
            permit.memory_budget(),
            permit
                .priority()
                .unwrap_or(krishiv_memory::DEFAULT_PRIORITY),
        );
        let query = QueryContext::new(
            id,
            permit.class().unwrap_or(WorkloadClass::Interactive),
            ExecConfig::from_config(&env.config),
            pool,
        );
        let metrics_on = env::metrics_enabled(&env.config);
        if metrics_on {
            self.state.runtime.metrics.query_begin(query.class());
        }
        let row = log_id.clone();
        let started = CommandQuery {
            pending: PendingFold(
                Some(QueryFold {
                    query: Arc::clone(&query),
                    state: Arc::clone(&self.state),
                    start: QueryStart::capture(&self.state, env, None),
                    _io_memory: Some(env.io.bind_query_memory(Arc::clone(query.pool()))),
                    metrics_on,
                    log_id,
                    _permit: permit,
                    _operation: self.operation.clone(),
                    history: None,
                    advisor: None,
                    withhold_operators: false,
                    ai_usage: None,
                    _running: self.state.runtime.work.run(query.class()),
                }),
                None,
            ),
            query,
        };
        self.attach(&started.query, &row, &env.config, limits.max_execution_time)?;
        self.watch_scan_bytes(&started.query, &env.config, limits.max_scan_bytes, &row);
        Ok(started)
    }

    /// A spill scope for a command's own sorts (the query's directory, removed with it).
    ///
    /// # Errors
    /// The spill directory cannot be set up; the error names the setting.
    pub(crate) fn command_spill(&self, env: &QueryEnv) -> Result<SpillScope, KrishivError> {
        use krishiv_exec::physical::SpillScopes as _;
        super::spill::QuerySpill {
            state: Arc::clone(&self.state),
            failure: Arc::clone(&env.spill_failure),
        }
        .scope()
        .map_err(|e| Self::name_spill_failure(e, &env.spill_failure))
    }
}
