// SPDX-License-Identifier: Apache-2.0
//! The bookkeeping around one running query: the process counters read when it started
//! (`QueryStart`), the one fold of its metrics into the engine's series and `system.queries`
//! when its stream ends (`QueryFold`, `MetricStream`, `PendingFold`), and the history row of a
//! query waiting for admission (`QueuedRow`).
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use futures::Stream;
use futures::stream::BoxStream;
use krishiv_common::error::KrishivError;
use krishiv_exec::{QueryContext, QueryOutcome, Status};
use krishiv_io::IoCounters;
use krishiv_memory::ArbitrationStats;
use krishiv_types::batch::Batch;

use crate::admission::Permit;
use crate::session::SessionState;
use krishiv_exec::planner::{TableWriteOutcome, WRITE_OUTCOME_METRIC, WRITE_TABLE_UUID_METRIC};

/// The counters a query-end fold attributes, and when the query started:
/// read at query start so the fold records the deltas. Bytes read and
/// written come from the query's own I/O context (design P2-E1 R3: the
/// scheduler's totals are the whole runtime's, every session's I/O).
pub(crate) struct QueryStart {
    started: Instant,
    io: krishiv_io::IoContext,
    arbitration: ArbitrationStats,
    cache_hits: u64,
    cache_misses: u64,
    bytes_read: u64,
    bytes_written: u64,
    files_written: u64,
    /// Per location: what was written at capture and read where earlier runs stopped counting.
    locations: Vec<krishiv_io::LocationBytes>,
    /// The statement's clock, which keeps how far runs counted its reads.
    planning: Arc<crate::session::PlanningClock>,
    /// The table the plan writes, whose sink reports what it did.
    writes: Option<(crate::events::Wrote, Option<String>)>,
    /// The size below which a written file counts for automatic compaction; `None` when it is off.
    small_below: Option<u64>,
}

impl Drop for QueryStart {
    fn drop(&mut self) {
        self.planning
            .count_bytes(IoCounters::get(&self.io.counters().bytes_read));
        self.planning.count_locations(&self.io.bytes_by_location());
    }
}

/// What the sink of a write to `target` reported, if it did.
fn written(
    metrics: &krishiv_exec::QueryMetrics,
    (target, location): (crate::events::Wrote, Option<String>),
) -> Option<crate::events::Written> {
    let text = |name: &str| {
        metrics
            .operators
            .values()
            .flat_map(|e| e.extra.iter())
            .find_map(|(n, v)| match v {
                krishiv_exec::Metric::Text(t) if n == name => Some(t.as_str()),
                _ => None,
            })
    };
    Some(crate::events::Written {
        target,
        outcome: TableWriteOutcome::from_metric_json(text(WRITE_OUTCOME_METRIC)?)?,
        table_uuid: text(WRITE_TABLE_UUID_METRIC).map(str::to_owned),
        location,
    })
}

impl QueryStart {
    /// Time since the query started.
    pub(crate) fn elapsed(&self) -> std::time::Duration {
        self.started.elapsed()
    }

    /// The counters at a run's start; its `bytes_read` begins where earlier runs of the statement's
    /// env stopped counting (`planning`), so the analysis' and planning's reads are the run's.
    /// `physical` is `None` for a command that runs no plan.
    pub(crate) fn capture(
        state: &SessionState,
        env: &crate::session::QueryEnv,
        physical: Option<&krishiv_exec::planner::PhysicalPlan>,
    ) -> Self {
        let totals = state.io.totals();
        let own = env.io.counters();
        Self {
            started: Instant::now(),
            io: env.io.clone(),
            arbitration: state.runtime.memory_tree.stats(),
            cache_hits: IoCounters::get(&totals.cache_hits),
            cache_misses: IoCounters::get(&totals.cache_misses),
            bytes_read: env
                .planning
                .bytes_counted()
                .min(IoCounters::get(&own.bytes_read)),
            bytes_written: IoCounters::get(&own.bytes_written),
            files_written: IoCounters::get(&own.files_written),
            locations: baseline(
                env.io.bytes_by_location(),
                &env.planning.locations_counted(),
            ),
            planning: Arc::clone(&env.planning),
            writes: match physical.map(krishiv_exec::planner::PhysicalPlan::root) {
                Some(krishiv_exec::physical::PhysNode::TableWrite { request, table, .. }) => {
                    Some((
                        crate::events::Wrote::of_request(request.table_name()),
                        env.catalog.write_location(table),
                    ))
                }
                _ => None,
            },
            small_below: crate::table_commands::auto_compact::small_below(&env.config),
        }
    }

    /// A reader of the bytes the query has read since [`Self::capture`], for a permit that outlives
    /// the fold (a cancelled query's tasks may still read until they end).
    pub(crate) fn read_probe(&self) -> impl Fn() -> u64 + Send + 'static {
        let io = self.io.clone();
        let baseline = self.bytes_read;
        move || IoCounters::get(&io.counters().bytes_read).saturating_sub(baseline)
    }

    /// What `progress` samples of `query` read, against the baselines of [`Self::capture`].
    pub(crate) fn live_probe(
        &self,
        query: &std::sync::Arc<QueryContext>,
        withheld: bool,
    ) -> crate::progress::LiveProbe {
        crate::progress::LiveProbe {
            query: std::sync::Arc::downgrade(query),
            io: self.io.clone(),
            bytes_read: self.bytes_read,
            bytes_written: self.bytes_written,
            files_written: self.files_written,
            locations: self.locations.clone(),
            withheld,
        }
    }

    /// Bytes the query's own I/O context has read since [`Self::capture`].
    pub(crate) fn bytes_read_since(&self) -> u64 {
        IoCounters::get(&self.io.counters().bytes_read).saturating_sub(self.bytes_read)
    }

    /// Folds the query's metrics with the deltas since [`Self::capture`]:
    /// the one fold of this query. `error` is the stream's terminal error,
    /// if any; otherwise the query's own error decides the outcome (none is
    /// success). A zero wall time means the query never finished (a
    /// cancelled stream dropped early): the duration then runs to now.
    #[expect(
        clippy::too_many_arguments,
        reason = "the query's end state; bundling it would add a struct used once"
    )]
    fn fold(
        self,
        state: &SessionState,
        query: &QueryContext,
        error: Option<&KrishivError>,
        metrics_on: bool,
        log_id: &str,
        hints: Option<Vec<crate::system::HintRow>>,
        withhold_operators: bool,
    ) {
        let stored = query.error();
        let (status, error_class) = Status::from_error(error.or(stored.as_ref()));
        if let Some(e) = error.or(stored.as_ref()) {
            state.queries.note_error(log_id, e);
            // Analysis audits its own refusals and starts no query: this one was met by a read
            // (a local path outside the allowed roots), and this is its one record.
            if status == Status::Denied {
                crate::access::log_denial(state, crate::StatementClass::Read, e);
            }
        }
        let metrics = query.metrics();
        // The totals of a withheld plan's scans and pipelines are left out with its operators.
        let shown = |total: i64| (!withhold_operators).then_some(total);
        let wall = metrics.wall_time;
        // A zero wall time means the query never finished (a cancelled
        // stream dropped early): the duration then runs from query start
        // to the fold.
        let duration = if wall.is_zero() {
            self.started.elapsed()
        } else {
            wall
        };
        let wrote = self.writes.clone().and_then(|t| written(&metrics, t));
        if let (Some(small_below), Some(wrote)) = (self.small_below, &wrote) {
            crate::table_commands::auto_compact::count(
                &state.runtime.auto_compact,
                &wrote.outcome,
                small_below,
            );
        }
        state.queries.finish(
            log_id,
            &crate::system::Finished {
                state: match status {
                    Status::Succeeded => "finished",
                    Status::Failed => "failed",
                    Status::Cancelled => "cancelled",
                    Status::Denied => "denied",
                },
                wall_ns: i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX),
                peak_memory_bytes: i64::try_from(metrics.memory.peak_reserved).unwrap_or(i64::MAX),
                error_class: error_class.as_deref(),
                hints: hints.filter(|_| status == Status::Succeeded),
                wrote,
                // The most operators one query keeps.
                operators: metrics
                    .operators
                    .iter()
                    .filter(|_| !withhold_operators)
                    .take(500)
                    .map(|(id, e)| crate::system::OperatorRow::of(log_id, *id, e, metrics.workers))
                    .collect(),
                totals: Some(crate::system::Totals {
                    rows_produced: metrics
                        .operators
                        .values()
                        .filter(|e| e.node.is_none() && e.role == krishiv_exec::OperatorRole::Sink)
                        .map(|e| i64::try_from(e.metrics.rows_in).unwrap_or(i64::MAX))
                        .max(),
                    // The query's own counters (its I/O context), since it started.
                    bytes_read: shown(
                        i64::try_from(
                            IoCounters::get(&self.io.counters().bytes_read)
                                .saturating_sub(self.bytes_read),
                        )
                        .unwrap_or(i64::MAX),
                    ),
                    bytes_by_location: crate::progress::by_location(
                        &self.io,
                        &self.locations,
                        withhold_operators,
                    ),
                    bytes_written: i64::try_from(
                        IoCounters::get(&self.io.counters().bytes_written)
                            .saturating_sub(self.bytes_written),
                    )
                    .unwrap_or(i64::MAX),
                    files_read: shown(
                        metrics
                            .operators
                            .values()
                            .filter(|e| {
                                e.role == krishiv_exec::OperatorRole::Source
                                    && e.name.ends_with("Scan")
                            })
                            .flat_map(|e| e.extra.iter())
                            .filter(|(n, _)| n == "scan_files")
                            .map(|(_, m)| match m {
                                krishiv_exec::Metric::Count(n) => {
                                    i64::try_from(*n).unwrap_or(i64::MAX)
                                }
                                _ => 0,
                            })
                            .fold(0, i64::saturating_add),
                    ),
                    files_written: i64::try_from(
                        IoCounters::get(&self.io.counters().files_written)
                            .saturating_sub(self.files_written),
                    )
                    .unwrap_or(i64::MAX),
                    rows_read: shown(
                        metrics
                            .operators
                            .values()
                            .filter(|e| {
                                e.role == krishiv_exec::OperatorRole::Source
                                    && e.name.ends_with("Scan")
                            })
                            .map(|e| i64::try_from(e.metrics.rows_out).unwrap_or(i64::MAX))
                            .fold(0, i64::saturating_add),
                    ),
                    rows_written: metrics
                        .operators
                        .values()
                        .filter(|e| e.name == "FileWrite")
                        .map(|e| i64::try_from(e.metrics.rows_in).unwrap_or(i64::MAX))
                        .fold(0, i64::saturating_add),
                    workload_class: query.class().as_str(),
                    // Drivers still ending when a cancelled query is folded have not merged
                    // their time: the live counter has it, so a sample is never above this.
                    cpu_ns: i64::try_from(
                        metrics
                            .drivers
                            .busy
                            .max(query.live_counters().busy)
                            .as_nanos(),
                    )
                    .unwrap_or(i64::MAX),
                    spill_bytes: shown(
                        metrics
                            .operators
                            .values()
                            .map(|e| i64::try_from(e.metrics.spill_write_bytes).unwrap_or(i64::MAX))
                            .fold(0, i64::saturating_add),
                    ),
                    spill_files: shown(
                        metrics
                            .operators
                            .values()
                            .map(|e| i64::try_from(e.metrics.spill_files).unwrap_or(i64::MAX))
                            .fold(0, i64::saturating_add),
                    ),
                    pipelines: shown(i64::try_from(metrics.pipelines.len()).unwrap_or(i64::MAX)),
                    workers: i64::try_from(metrics.workers).unwrap_or(i64::MAX),
                }),
            },
        );
        if !metrics_on {
            return;
        }
        let totals = state.io.totals();
        let arbitration = state.runtime.memory_tree.stats();
        state.runtime.metrics.fold(&QueryOutcome {
            class: query.class(),
            status,
            error_class: error_class.as_deref(),
            duration_secs: duration.as_secs_f64(),
            metrics: &metrics,
            arbitration_spills: arbitration
                .spill_requests
                .saturating_sub(self.arbitration.spill_requests),
            arbitration_aborts: arbitration.aborts.saturating_sub(self.arbitration.aborts),
            cache_hits: IoCounters::get(&totals.cache_hits).saturating_sub(self.cache_hits),
            cache_misses: IoCounters::get(&totals.cache_misses).saturating_sub(self.cache_misses),
            cancel_latency_secs: query
                .cancelled_at()
                .filter(|_| status == Status::Cancelled)
                .map(|at| at.elapsed().as_secs_f64()),
        });
    }
}

/// The one fold of a running query, taken when its stream ends.
pub(crate) struct QueryFold {
    pub(crate) query: Arc<QueryContext>,
    pub(crate) state: Arc<SessionState>,
    pub(crate) start: QueryStart,
    /// The query's pool bound to the statement's I/O context: footer and metadata reads of
    /// the file tables the planner opened charge the query while it runs.
    pub(crate) _io_memory: Option<krishiv_io::QueryIoMemory>,
    /// `krishiv.metrics.enabled` as the query started.
    pub(crate) metrics_on: bool,
    /// Counts the query as running until the fold is consumed.
    pub(crate) _running: crate::work_clock::RunningGuard,
    /// The query's id in `system.queries`.
    pub(crate) log_id: String,
    /// The admission slot, given back when the fold is consumed (the
    /// stream ended, failed or was dropped).
    pub(crate) _permit: crate::admission::Permit,
    /// The statement's operation id, held until the query's stream ends, so
    /// a running query keeps its id taken even after its DataFrame drops.
    pub(crate) _operation: Option<Arc<crate::history::Operation>>,
    /// What the persisted history needs of the query, kept only when `krishiv.history.path` is set.
    pub(crate) history: Option<HistoryJob>,
    /// What the advisor needs of the query (P3-T073); `None` with `krishiv.advisor.enabled=false`.
    pub(crate) advisor: Option<AdvisorJob>,
    /// The query's operators are not recorded (`QueryEnv::withhold_profile`, review M2).
    pub(crate) withhold_operators: bool,
}

/// The plan tree (with the planner's facts) and thresholds the advisor reads when the query ends.
pub(crate) struct AdvisorJob {
    pub(crate) plan: krishiv_exec::profile::ProfileNode,
    pub(crate) settings: krishiv_exec::profile::HintSettings,
}

impl AdvisorJob {
    /// The job for `plan` under the query's configuration, `None` when the advisor is off.
    pub(crate) fn of(
        plan: &krishiv_exec::planner::PhysicalPlan,
        config: &krishiv_common::config::Config,
    ) -> Option<Self> {
        let settings = krishiv_exec::profile::HintSettings::from_config(config);
        settings.enabled.then(|| Self {
            plan: krishiv_exec::profile::ProfileNode::of(plan),
            settings,
        })
    }
}

/// The plan and who ran the query, held until the query ends, for the persisted history.
pub(crate) struct HistoryJob {
    pub(crate) plan: krishiv_exec::planner::PhysicalPlan,
    pub(crate) sql: Option<String>,
    /// Whether the query ran with detailed metrics (probe lengths and the like).
    pub(crate) detailed: bool,
    /// Where the entry waits for a file write's commit, when it is one.
    pub(crate) hold: Option<Arc<crate::profile_history::HistoryHold>>,
    pub(crate) identity: krishiv_exec::profile::ProfileIdentity,
    pub(crate) trace: Option<serde_json::Value>,
    /// The tables the query scanned and the columns it compared with values, with their statistics.
    pub(crate) scans: Vec<krishiv_exec::profile::ProfileScan>,
    /// The query's `system.queries.planning_ns`, stamped on its row before the job is made.
    pub(crate) planning_ns: Option<u64>,
}

impl crate::session::QueryEnv {
    /// The persisted-history job for the query whose `system.queries` row is `row_id`, when the runtime keeps a history.
    pub(crate) fn history_job(
        &self,
        session: &crate::session::Session,
        row_id: &str,
        plan: &krishiv_exec::planner::PhysicalPlan,
        detailed: bool,
    ) -> Option<HistoryJob> {
        session.state.runtime.profile_history.as_ref()?;
        let scans = krishiv_exec::profile::profile_scans(plan, &|scan| {
            use krishiv_exec::planner::TableProviderResolver as _;
            self.catalog.provider(scan).ok()?.statistics()
        });
        Some(HistoryJob::of(
            session,
            row_id,
            plan,
            scans,
            self.text.as_deref(),
            detailed,
            self.history_hold.clone(),
        ))
    }
}

impl HistoryJob {
    /// The job for the query whose `system.queries` row is `row_id`.
    pub(crate) fn of(
        session: &crate::session::Session,
        row_id: &str,
        plan: &krishiv_exec::planner::PhysicalPlan,
        scans: Vec<krishiv_exec::profile::ProfileScan>,
        sql: Option<&str>,
        detailed: bool,
        hold: Option<Arc<crate::profile_history::HistoryHold>>,
    ) -> Self {
        let who = crate::telemetry::Who::of(session);
        let state = &session.state;
        let mut trace = serde_json::json!({ "session_id": who.session_id });
        if let (Some(t), Some(o)) = (&who.trace_id, trace.as_object_mut()) {
            o.insert("trace_id".to_owned(), t.clone().into());
        }
        let (resource_group, queued_ns) = state.queries.row_queue(row_id);
        Self {
            plan: plan.clone(),
            sql: sql.map(str::to_owned),
            detailed,
            hold,
            identity: krishiv_exec::profile::ProfileIdentity {
                resource_group,
                queued_ns,
                principal: who.principal,
                // The tags the query's own row holds (request tags included, and not changed by a `set_tag`
                // while it waited), as `system.queries` shows them.
                tags: state
                    .queries
                    .row_tags(row_id)
                    .unwrap_or_else(|| state.queries.tags())
                    .into_iter()
                    .collect(),
            },
            trace: Some(trace),
            scans,
            planning_ns: state.queries.row_planning_ns(row_id),
        }
    }
}

impl QueryFold {
    /// As [`Self::finish`] for a query that was cancelled (its stream failed or was dropped):
    /// cancelling only signals the drivers, which stop at their next cancellation point, and
    /// blocking closures can still hold memory, so the admission permit is kept until the
    /// query reports every task ended. Releasing it at once would let the next query start
    /// beside work still using the first one's slot and memory.
    pub(crate) fn finish_cancelled(mut self, error: Option<&KrishivError>) {
        self.report_usage();
        let probe = self.start.read_probe();
        let reported = self.start.bytes_read_since();
        let permit = std::mem::replace(&mut self._permit, Permit::unlimited());
        // A scan task still running after cancellation keeps charging this query's pool.
        let io_memory = self._io_memory.take();
        let query = Arc::clone(&self.query);
        let state = Arc::clone(&self.state);
        self.finish(error);
        if query.is_finished() {
            return;
        }
        // Detached: dropping the handle leaves the task running; it ends with the query.
        drop(state.runtime.executor.spawn(
            krishiv_exec::WorkloadClass::Interactive,
            Box::pin(async move {
                query.finished().await;
                Self::settle_permit(permit, &probe, reported);
                drop(io_memory);
            }),
        ));
    }

    /// As [`Self::finish_cancelled`] for a query dropped while `submit` was still running:
    /// `setup` reports when the submit task is done and whether it started the query.
    pub(crate) fn finish_after_setup(mut self, setup: tokio::sync::oneshot::Receiver<bool>) {
        self.report_usage();
        let probe = self.start.read_probe();
        let reported = self.start.bytes_read_since();
        let permit = std::mem::replace(&mut self._permit, Permit::unlimited());
        let io_memory = self._io_memory.take();
        let query = Arc::clone(&self.query);
        let state = Arc::clone(&self.state);
        self.finish(None);
        drop(state.runtime.executor.spawn(
            krishiv_exec::WorkloadClass::Interactive,
            Box::pin(async move {
                if setup.await.unwrap_or(false) {
                    query.finished().await;
                }
                Self::settle_permit(permit, &probe, reported);
                drop(io_memory);
            }),
        ));
    }

    /// Reports the bytes the query scanned to its resource group's scan quota (charged when the
    /// slot drops); a permit without a group slot has nowhere to report.
    fn report_usage(&self) {
        if let Some(slot) = self._permit.slot::<crate::resource_groups::GroupSlot>() {
            slot.add_bytes_read(self.start.bytes_read_since());
        }
    }

    /// Charges what the query read after [`Self::report_usage`] to the group, then gives the
    /// permit back: called once the query's tasks have all ended.
    fn settle_permit(permit: Permit, probe: &(impl Fn() -> u64 + ?Sized), reported: u64) {
        if let Some(slot) = permit.slot::<crate::resource_groups::GroupSlot>() {
            slot.add_bytes_read(probe().saturating_sub(reported));
        }
        drop(permit);
    }

    pub(crate) fn finish(mut self, error: Option<&KrishivError>) {
        self.report_usage();
        // After execution, from the finished metrics: planning is untouched.
        let found = self.advisor.take().map(|job| {
            krishiv_exec::profile::hints(&job.plan, &self.query.metrics(), &job.settings)
        });
        let hints = found
            .as_ref()
            .map(|h| h.iter().map(crate::system::HintRow::of).collect());
        self.record_history(error, found.unwrap_or_default());
        self.start.fold(
            &self.state,
            &self.query,
            error,
            self.metrics_on,
            &self.log_id,
            hints,
            self.withhold_operators,
        );
    }

    /// Queues the query's profile for the persisted history: the queue send is all the query pays; the profile is built and written on the history thread.
    fn record_history(
        &mut self,
        error: Option<&KrishivError>,
        hints: Vec<krishiv_exec::profile::Hint>,
    ) {
        // The plan moves into the entry: the one copy of it is the one taken when the query started.
        let (Some(job), Some(store)) = (self.history.take(), &self.state.runtime.profile_history)
        else {
            return;
        };
        let stored = self.query.error();
        let (status, error_class) = Status::from_error(error.or(stored.as_ref()));
        let metrics = self.query.metrics();
        let wall = if metrics.wall_time.is_zero() {
            self.start.elapsed()
        } else {
            metrics.wall_time
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
        let entry = crate::profile_history::HistoryEntry {
            query_id: self.log_id.clone(),
            finished_at_ms: now,
            state: match status {
                Status::Succeeded => "finished",
                Status::Failed => "failed",
                Status::Cancelled => "cancelled",
                Status::Denied => "denied",
            },
            error_class,
            sql: job.sql,
            detailed: job.detailed,
            duration_ns: i64::try_from(wall.as_nanos()).unwrap_or(i64::MAX),
            plan: job.plan,
            metrics,
            identity: job.identity,
            trace: job.trace,
            scans: job.scans,
            hints,
            planning_ns: job.planning_ns,
        };
        match &job.hold {
            Some(hold) => hold.offer(entry, store),
            None => store.record(entry),
        }
    }
}

/// A query's history row while it waits for admission: dropped before the
/// controller answered (the caller gave up), it closes the row `cancelled`.
pub(crate) struct QueuedRow<'a> {
    pub(crate) state: Arc<SessionState>,
    pub(crate) id: &'a str,
    pub(crate) open: bool,
}

impl Drop for QueuedRow<'_> {
    fn drop(&mut self) {
        if self.open {
            self.state.queries.close_unrun(self.id, "cancelled", None);
        }
    }
}

/// The fold of a query whose stream does not exist yet: dropped while still
/// holding it (the caller cancelled), it cancels the query and folds it.
///
/// The second field is set once the run hands `submit` to a task of its own: it reports when that
/// task is done (and whether the query was started), because instantiation keeps running on the
/// blocking pool after the caller is gone.
pub(crate) struct PendingFold(
    pub(crate) Option<QueryFold>,
    pub(crate) Option<tokio::sync::oneshot::Receiver<bool>>,
);

impl Drop for PendingFold {
    fn drop(&mut self) {
        if let Some(fold) = self.0.take() {
            // Dropped before `submit` produced a stream. Instantiation may still be running
            // on the blocking pool (it is not cancelled by dropping the caller), so the
            // permit stays until the submit task is done and, if it started the query, until
            // the query's tasks have ended.
            fold.query.cancel();
            match self.1.take() {
                Some(done) => fold.finish_after_setup(done),
                None => fold.finish(None),
            }
        }
    }
}

/// The result stream with the query's fold attached: the stream's end
/// (batches, the query's error, or a drop) folds the query's metrics once.
pub(crate) struct MetricStream {
    pub(crate) inner: BoxStream<'static, Result<Batch, KrishivError>>,
    pub(crate) fold: Option<QueryFold>,
}

impl Stream for MetricStream {
    type Item = Result<Batch, KrishivError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.inner.as_mut().poll_next(cx) {
            Poll::Ready(None) => {
                if let Some(fold) = self.fold.take() {
                    fold.finish(None);
                }
                Poll::Ready(None)
            }
            Poll::Ready(Some(Err(error))) => {
                if let Some(fold) = self.fold.take() {
                    // Stop the query's other tasks, and keep the admission slot until they ended,
                    // so the next query is not admitted beside work still holding memory.
                    fold.query.cancel();
                    fold.finish_cancelled(Some(&error));
                }
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(Some(Ok(batch))) => Poll::Ready(Some(Ok(batch))),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for MetricStream {
    fn drop(&mut self) {
        if let Some(fold) = self.fold.take() {
            // The caller went away: cancel first (a recorded error wins),
            // then fold what the drivers merged so far.
            fold.query.cancel();
            fold.finish_cancelled(None);
        }
    }
}

/// A query's `system.queries` row and admission permit, taken before the query changes
/// anything. Settled by the run that takes it ([`Self::into_parts`]), by [`Self::finish_ok`] or
/// [`Self::fail`]; dropped unsettled (the caller was cancelled), it closes the row `cancelled`
/// and gives the slot back.
pub(crate) struct Admitted {
    state: Arc<SessionState>,
    log_id: String,
    permit: Permit,
    armed: bool,
}

impl std::fmt::Debug for Admitted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Admitted")
            .field("log_id", &self.log_id)
            .finish_non_exhaustive()
    }
}

impl Admitted {
    pub(crate) fn new(state: Arc<SessionState>, log_id: String, permit: Permit) -> Self {
        Self {
            state,
            log_id,
            permit,
            armed: true,
        }
    }

    /// The id of its `system.queries` row.
    pub(crate) fn log_id(&self) -> &str {
        &self.log_id
    }

    /// The row id and the permit, for the run that now owns them.
    pub(crate) fn into_parts(mut self) -> (String, Permit) {
        self.armed = false;
        (
            std::mem::take(&mut self.log_id),
            std::mem::replace(&mut self.permit, Permit::unlimited()),
        )
    }

    /// Settles the row of a statement that did not run a query and succeeded (an `ignore` write
    /// that found its path).
    pub(crate) fn finish_ok(mut self) {
        self.armed = false;
        self.close("finished", None);
    }

    /// Settles the row with the error that ended the statement before its query ran.
    pub(crate) fn fail(mut self, error: &KrishivError) {
        self.armed = false;
        self.state.queries.record_failed_row(&self.log_id, error);
    }

    fn close(&self, state: &'static str, error_class: Option<&str>) {
        self.state
            .queries
            .close_unrun(&self.log_id, state, error_class);
    }
}

impl Drop for Admitted {
    /// Dropped without a settled outcome: the caller went away, so the row is `cancelled`.
    fn drop(&mut self) {
        if self.armed {
            self.close("cancelled", None);
        }
    }
}

/// The baseline of a run: `now`, with each location's reads where earlier runs of the statement
/// stopped counting (`counted`), so the analysis' and planning's reads are the run's.
fn baseline(
    mut now: Vec<krishiv_io::LocationBytes>,
    counted: &[krishiv_io::LocationBytes],
) -> Vec<krishiv_io::LocationBytes> {
    for entry in &mut now {
        entry.bytes_read = counted
            .iter()
            .find(|c| {
                c.location == entry.location && c.cloud == entry.cloud && c.region == entry.region
            })
            .map_or(0, |c| c.bytes_read.min(entry.bytes_read));
    }
    now
}
