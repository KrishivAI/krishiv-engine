// SPDX-License-Identifier: Apache-2.0
//! The actions of a `DataFrame` that run inside the statement's `krishiv.query`
//! span (P2-T116): `execute_stream` (and so `collect`, `count`, ...) and
//! `collect_with_metrics`. A child of `dataframe` so that it reads the frame's
//! private fields and keeps `dataframe.rs` from growing (`cargo xtask file-size`).

use std::sync::{Arc, PoisonError};

use arrow_array::RecordBatch;
use futures::StreamExt;
use krishiv_common::error::KrishivError;

use super::DataFrame;
use crate::session::QueryEnv;
use crate::session::RecordBatchStream;

impl DataFrame {
    /// One run of the query (`relist.rs` decides whether there is another): its result stream; with `edge`,
    /// on the carriers a caller reads (`carrier.rs`), else on the engine's own.
    pub(super) async fn execute_once(
        &self,
        edge: bool,
        notes: &mut super::relist::RunNotes,
    ) -> Result<RecordBatchStream, KrishivError> {
        use tracing::Instrument as _;
        let span = self.span();
        notes.observed = self.observers_through(Vec::new()).complete_once();
        async {
            // A closed session answers nothing, not even from the result cache; the frame's own
            // observations end with the refusal (no later run can complete them).
            if let Err(e) = self.session.check_open() {
                super::observe::fail_observations(&self.observers_through(Vec::new()), &e);
                return Err(e);
            }
            // Before the query is analyzed, so an invalidation that runs while it executes keeps
            // its rows out of the result cache.
            let generation = self.session.state.runtime.results.generation();
            // The registry first: a `cache()` call before this action counts.
            self.session.register_pending_caches().await;
            let a = self
                .action_analysis()
                .instrument(tracing::info_span!("krishiv.analyze"))
                .await?;
            notes.observed |= a.env.observers.complete_once();
            notes.schema = Some(super::client_schema_of(&a.analyzed));
            // The reads were authorized by the analysis: a hit serves only what this principal's
            // own run of the query would return.
            // A plan that holds a registered relation (`cache()`, `persist()`) runs the query: the
            // snapshot is filled from the run, whatever the shared store holds.
            let settings = crate::result_cache::settings(&a.env)
                // A cached relation in the plan makes the rows depend on this session's state:
                // neither served from nor stored into the shared cache.
                .filter(|_| !self.session.state.cache.would_substitute(&a.analyzed))
                // An internal run takes no result cap, so what it produces must never reach the
                // shared cache, where a later plain read would be served it uncapped.
                .filter(|_| !self.is_internal())
                // A view's recompute has its own choice among rows tied at a limit.
                .filter(|_| !self.is_refreshing());
            // The key lists the tables' files, so it is built only for a query that may use it.
            let result = match settings {
                Some(settings) => self.session.result_key(&a).await.map(|key| (settings, key)),
                None => None,
            };
            // While draining nothing is replayed: the run path refuses a query that reads more than
            // `system.*` (design P3-T066 §5.1), and a cached answer must not get around that.
            if let Some((settings, key)) = &result
                && !self.session.state.runtime.is_draining()
                && let Some((batches, _age, reads)) =
                    self.session.state.runtime.results.lookup(key, settings.ttl)
            {
                // A hit is a request answered, so it has its row in `system.queries` too; it is not a
                // physical execution, so the metrics registry does not count it.
                let id = self.session.state.queries.record_replayed(
                    crate::system::TextPolicy::from_config(&a.env.config),
                    a.env.text.as_deref(),
                    a.env.statement_class,
                    self.session.operation_id(),
                    (!a.env.command_rows).then(|| krishiv_plan::plan_shape_hash(&a.analyzed.plan)),
                    self.session.trace_now(),
                    crate::events::RowUses {
                        reads,
                        ..a.env.used.snapshot()
                    },
                );
                self.session.stamp_row(&id);
                *a.env.row.lock().unwrap_or_else(PoisonError::into_inner) = Some(id);
                let replayed = crate::result_cache::replay(batches);
                return Ok(if edge {
                    crate::carrier::client_stream(replayed)
                } else {
                    replayed
                });
            }
            let (physical, fill) = self
                .physical_cached(&a, true)
                .instrument(tracing::info_span!("krishiv.plan"))
                .await?;
            // The execution span stays open while the rows are produced and read: it closes when
            // the result stream is dropped, not when `run` returns the stream.
            let exec = tracing::info_span!("krishiv.execute");
            let run = async {
                if self.is_internal() {
                    self.session.run_internal(&physical, &a.env).await
                } else {
                    self.session.run(&physical, &a.env).await
                }
            };
            let stream = run.instrument(exec.clone()).await?;
            let stream = if crate::recursion::has_loop(a.analyzed.plan.root()) {
                physical.hold(stream)
            } else {
                stream
            };
            let stream = crate::telemetry::hold_span(stream, exec);
            let stream = fill.fill(stream, &self.session.state.cache);
            // The rows of an encrypted file are only for a principal that holds its keys now: a hit
            // would not ask the key service.
            let stream = match result.filter(|_| !a.env.catalog.reads_encrypted()) {
                Some((settings, key)) => crate::result_cache::fill(
                    Arc::clone(&self.session.state.runtime.results),
                    stream,
                    key,
                    generation,
                    settings,
                    a.env.used.snapshot().reads,
                ),
                None => stream,
            };
            Ok(if edge {
                crate::carrier::client_stream(stream)
            } else {
                stream
            })
        }
        .instrument(span.clone())
        .await
        .map(|stream| crate::telemetry::in_span(stream, span))
    }

    /// The span of one action: the statement's, or the engine's alone.
    fn span(&self) -> tracing::Span {
        let who = crate::telemetry::Who::of(&self.session);
        self.trace
            .as_ref()
            .map_or_else(|| crate::telemetry::plain_span(&who), |t| t.span(&who))
    }

    /// `self` with the statement's trace.
    pub(crate) fn with_trace(mut self, trace: crate::telemetry::QueryTrace) -> Self {
        self.trace = Some(Arc::new(trace));
        self
    }

    /// Runs the query and returns its rows with the executor's per-operator
    /// metrics (`EXPLAIN ANALYZE`'s data): rows, batches and time of every
    /// source, operator and sink, summed over the query's drivers. The
    /// metrics are plain data owned by the caller; nothing is registered
    /// globally. Dropping the future cancels the query.
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// # let batch = arrow_array::RecordBatch::try_new(schema.clone(), vec![std::sync::Arc::new(arrow_array::Int32Array::from(vec![3, 1, 2]))]).unwrap();
    /// # s.register_batches("t", schema, vec![batch])?;
    /// let (rows, metrics) = futures::executor::block_on(s.table("t").collect_with_metrics())?;
    /// assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
    /// assert!(!metrics.operators.is_empty());
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// As [`Self::collect`].
    pub async fn collect_with_metrics(
        &self,
    ) -> Result<(Vec<RecordBatch>, krishiv_exec::QueryMetrics), KrishivError> {
        use tracing::Instrument as _;
        let df = self.clone();
        let span = self.span();
        self.session
            .on_executor(
                async move {
                    let a = df.action_analysis().await?;
                    // Its operator metrics show the plan of its definer views, as a profile does
                    // (review r2 R3).
                    df.session
                        .authorize_shown_definer_reads(&a.analyzed)
                        .await?;
                    let (physical, fill) = df.physical_cached(&a, true).await?;
                    let mut env = QueryEnv::clone(&a.env);
                    env.internal = df.is_internal();
                    let (stream, query) = df.session.run_with_query(&physical, &env).await?;
                    let mut stream = fill.fill(stream, &df.session.state.cache);
                    let mut out = Vec::new();
                    while let Some(batch) = stream.next().await {
                        out.push(crate::carrier::client_batch(&batch?)?);
                    }
                    drop(stream);
                    Ok((out, query.metrics()))
                }
                .instrument(span),
            )
            .await
    }
}
