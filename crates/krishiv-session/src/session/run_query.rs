// SPDX-License-Identifier: Apache-2.0
//! Running a planned query: its admission, its row in `system.queries`, its submit and the delivered stream.

use super::*;

impl Session {
    /// Runs `physical`; the stream's batches are its result rows.
    pub(crate) async fn run(
        &self,
        physical: &PhysicalPlan,
        env: &QueryEnv,
    ) -> Result<RecordBatchStream, KrishivError> {
        Ok(self.run_with_query(physical, env).await?.0)
    }

    /// As [`Self::run`], also returning the query's context: its metrics
    /// are complete once the stream has ended.
    pub(crate) async fn run_with_query(
        &self,
        physical: &PhysicalPlan,
        env: &QueryEnv,
    ) -> Result<(RecordBatchStream, Arc<QueryContext>), KrishivError> {
        self.run_on_query(physical, self.worker(env), env, false)
            .await
    }

    /// As [`Self::run_with_query`], collecting the detailed metrics of a
    /// profile (`EXPLAIN ANALYZE`).
    pub(crate) async fn run_profiled(
        &self,
        physical: &PhysicalPlan,
        env: &QueryEnv,
    ) -> Result<(RecordBatchStream, Arc<QueryContext>, String), KrishivError> {
        // The row id too: the profile reads the query's `planning_ns` from its row (MODES-2).
        let (stream, query, log_id) = self
            .run_on_query_logged(physical, self.worker(env), env, true, None)
            .await?;
        Ok((crate::run_site::resolve_sites(stream, env), query, log_id))
    }

    /// The session's relation store (tests): every registered memory
    /// table's batches as content-addressed IPC.
    #[cfg(test)]
    pub(crate) fn relations(&self) -> &Arc<RelationStore> {
        &self.state.relations
    }

    /// Runs `physical` instantiated with `worker`.
    pub(super) async fn run_on_query(
        &self,
        physical: &PhysicalPlan,
        worker: WorkerContext,
        env: &QueryEnv,
        detailed: bool,
    ) -> Result<(RecordBatchStream, Arc<QueryContext>), KrishivError> {
        let (stream, query, _) = self
            .run_on_query_logged(physical, worker, env, detailed, None)
            .await?;
        Ok((crate::run_site::resolve_sites(stream, env), query))
    }

    /// As [`Self::run_on_query`], also returning the id of the `system.queries` row this execution
    /// began, so the caller keeps it for itself: the statement's slot in `env` is shared by every
    /// execution of the same analyzed frame.
    ///
    /// Every run completes the frame's observations: a delivered stream as it ends, a run that
    /// fails before it has one (closed session, refused admission, failed submit) with its
    /// error, and a run dropped during the setup with the reason it was dropped for (the action's
    /// cancellation, a panic, else the caller giving up: `OPERATION_CANCELED`).
    pub(crate) async fn run_on_query_logged(
        &self,
        physical: &PhysicalPlan,
        worker: WorkerContext,
        env: &QueryEnv,
        detailed: bool,
        admitted: Option<Admitted>,
    ) -> Result<(RecordBatchStream, Arc<QueryContext>, String), KrishivError> {
        let pending = crate::dataframe::PendingObservations::new(&env.observers);
        let started = self
            .start_query(physical, worker, env, detailed, admitted)
            .await;
        pending.settle(started.as_ref().err());
        started
    }

    /// [`Self::run_on_query_logged`] up to the delivered stream.
    async fn start_query(
        &self,
        physical: &PhysicalPlan,
        worker: WorkerContext,
        env: &QueryEnv,
        detailed: bool,
        admitted: Option<Admitted>,
    ) -> Result<(RecordBatchStream, Arc<QueryContext>, String), KrishivError> {
        // A refused or cancelled admission clears what planning held for the scans.
        let held = env.io.clear_held_unless_bound();
        self.check_open()?;
        // The history row and the permit first (unless the caller took them already, before it
        // changed anything): the row's id names the query's memory pool, so
        // `system.memory.query_id` joins `system.queries.query_id`.
        let (log_id, permit) = match admitted {
            Some(admitted) => admitted.into_parts(),
            None => self
                .admit_query(
                    env,
                    env.catalog.reads_only_system(physical),
                    krishiv_sql::StatementClass::Read,
                )
                .await?
                .into_parts(),
        };
        // The limits the admission fixed (a resource group's), which the session cannot raise.
        let limits = permit.limits();
        // The plan is made: what the statement spent planning, the queue excluded (MODES-2).
        self.state
            .queries
            .set_planning(&log_id, env.planning.take(), env.planning.shape());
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
        let exec = ExecConfig::from_config(&env.config);
        let query = QueryContext::new(
            id,
            permit.class().unwrap_or(WorkloadClass::Interactive),
            ExecConfig {
                detailed_metrics: detailed,
                max_cores: limits.cores(exec.max_cores),
                ..exec
            },
            pool,
        );
        if let Some(kept) = &env.bad_records {
            query.set_bad_records(Arc::clone(kept));
        }
        // The query's row in `system.queries`, and (when metrics are on) its
        // one metrics fold, both closed by the guard when the stream ends,
        // fails or is dropped.
        let metrics_on = env::metrics_enabled(&env.config);
        if metrics_on {
            self.state.runtime.metrics.query_begin(query.class());
        }
        let row_id = log_id.clone();
        // A definer's plan the principal may not see stays out of its profile (review M2), and so
        // does a read through a row filter or column mask (E14): its counters and totals count
        // the rows the policy hides.
        let withheld = env
            .withhold_profile
            .load(std::sync::atomic::Ordering::Acquire)
            || !physical.guarded().is_empty()
            || (self.unlisted && env.catalog.reads_only_system(physical));
        let mut pending = PendingFold(
            Some(QueryFold {
                query: Arc::clone(&query),
                state: Arc::clone(&self.state),
                start: QueryStart::capture(&self.state, env, Some(physical)),
                _io_memory: Some(env.io.bind_query_memory(Arc::clone(query.pool()))),
                metrics_on,
                _running: self.state.runtime.work.run(query.class()),
                log_id,
                _permit: permit,
                _operation: self.operation.clone(),
                history: if withheld {
                    None
                } else {
                    env.history_job(self, &row_id, physical, detailed)
                },
                advisor: if withheld {
                    None
                } else {
                    crate::query_fold::AdvisorJob::of(physical, &env.config)
                },
                withhold_operators: withheld,
            }),
            None,
        );
        if let Some(fold) = &pending.0 {
            let probe = fold.start.live_probe(&query, withheld);
            self.state.queries.set_live(&row_id, probe);
        }
        held.bound();
        // Closed after `check_open`: the pending fold cancels the query
        // and records it as it drops.
        self.attach(&query, &row_id, &env.config, limits.max_execution_time)?;
        // Before any task reads: every byte from here on counts toward `maxScanBytes`.
        self.watch_scan_bytes(&query, &env.config, limits.max_scan_bytes, &row_id);
        // A plan the wire format cannot carry fails as a submit failure: its row records the error.
        let submitted = match crate::plan_round_trip::round_trip(physical, &env.config) {
            Ok(decoded) => {
                let physical = decoded.as_ref().unwrap_or(physical);
                // Submitted from a task of its own: instantiation runs on the blocking pool and
                // goes on when the caller gives up, so the admission permit must outlive it
                // (see `PendingFold`). The task hands the stream over, or cancels it if the
                // caller is gone.
                // The decided scans read first (`after_reads`), on this async task, against the query's cancel.
                let (plan, reading) = (physical.clone(), Arc::clone(&query));
                let submit = self.state.runtime.runner.submit(
                    plan.clone(),
                    worker.clone(),
                    Arc::clone(&reading),
                );
                let (stream_tx, stream_rx) = tokio::sync::oneshot::channel();
                let (done_tx, done_rx) = tokio::sync::oneshot::channel::<bool>();
                pending.1 = Some(done_rx);
                let abandoned = Arc::clone(&query);
                drop(
                    self.state.runtime.executor.spawn(
                        WorkloadClass::Interactive,
                        krishiv_exec::inherit(Box::pin(
                            async move {
                                let result = worker.after_reads(&plan, reading, submit).await;
                                let started = result.is_ok();
                                if let Err(Ok(stream)) = stream_tx.send(result) {
                                    abandoned.cancel();
                                    drop(stream);
                                }
                                let _ = done_tx.send(started);
                            }
                            .instrument(tracing::Span::current()),
                        )),
                    ),
                );
                stream_rx
                    .await
                    .unwrap_or_else(|_| Err(internal("a query ended during its setup".to_owned())))
            }
            Err(error) => Err(error),
        };
        match submitted {
            Err(error) => {
                let error = Self::name_spill_failure(error, &env.spill_failure);
                if let Some(fold) = pending.0.take() {
                    fold.finish(Some(&error));
                }
                // No stream completes the observations: the failure does, in the caller.
                Err(error)
            }
            Ok(stream) => {
                let failure = Arc::clone(&env.spill_failure);
                let inner = Box::pin(
                    stream.map(move |r| r.map_err(|e| Self::name_spill_failure(e, &failure))),
                );
                let fold = pending.0.take();
                let stream = MetricStream { inner, fold };
                let stream = crate::dataframe::deliver(
                    Box::pin(stream.map(|b| b.and_then(into_record_batch))),
                    Arc::clone(&query),
                    &env.observers,
                );
                let stream = self.cap_result(stream, &query, limits, &row_id);
                Ok((stream, query, row_id))
            }
        }
    }
}
