// SPDX-License-Identifier: Apache-2.0
//! The simulated coordinator (design P2-T176 §2.5, unit 2): a [`Scheduler`]
//! that fragments a plan, ships each map stage's fragment as
//! `krishiv.plan.v1` bytes with a task descriptor per task to worker
//! `partition mod W` over simulated TCP, runs the stages bottom-up (blocking
//! exchanges), and runs the root stage itself, reading every map output from
//! the workers. A failed task runs again as its next attempt, up to
//! [`Coordinator::MAX_ATTEMPTS`]; the first committed attempt of each map
//! partition is what readers read (I10).
//!
//! The coordinator records a trace of what it shipped and what came back
//! ([`Coordinator::trace`]): the same seed must give the same trace. A
//! submitted query must carry an execution seed (`ExecConfig::seed`): its
//! root stage runs on the caller's context with it, and map tasks derive
//! theirs from it.

use std::collections::{BTreeSet, HashMap};
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::task::{Context, Poll};

use futures::Stream;
use futures::StreamExt as _;
use futures::future::BoxFuture;
use futures::stream::{BoxStream, FuturesUnordered};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::physical::{
    PhysicalPlan, TaskSpec, WorkerContext, instantiate_task, plan_schemas,
};
use krishiv_exec::{ExecConfig, Executor, QueryContext, QueryId, QueryRunner, Scheduler};
use krishiv_plan_codec::{CodecError, Feature, MIN_READER_VERSION, ReaderFeatures, plan_features};
use krishiv_scheduler::{
    FragmentOptions, Partials, StageSplits, StageValues, fragment_with, merge_partials,
    plan_data_schemas, split_nested_loops, stage_tasks,
};
use krishiv_types::batch::Batch;
use tokio::io::AsyncReadExt as _;
use turmoil::net::TcpStream;

use crate::exchange::{HostExchange, Workers};
use crate::faults::within;
use crate::task::{decode_partials, encode_task};
use crate::wire::{Reply, Request};

type Result<T> = std::result::Result<T, KrishivError>;

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// The coordinator of a simulated cluster (see the module docs). It runs on
/// the coordinator host's runtime.
#[derive(Clone)]
pub struct Coordinator {
    inner: Arc<Inner>,
}

struct Inner {
    workers: Workers,
    partitions: u32,
    roots: QueryRunner,
    trace: Arc<Mutex<Vec<String>>>,
    next_job: AtomicU64,
    /// The queries whose submission runs, so a cancel reaches their map
    /// stages too (checked between stages; a running stage's tasks finish).
    running: Mutex<HashMap<QueryId, Weak<QueryContext>>>,
    /// Deals each stage's scans to its tasks (P2-T178); `None` runs every
    /// scanning stage as one task.
    splits: Mutex<Option<Arc<dyn StageSplits>>>,
    /// The highest task attempt any submission started: a write's commit
    /// sweeps the files of failed attempts only when one above 0 ran.
    max_attempt: AtomicU32,
    /// The plan features every worker reads, from the last
    /// [`Coordinator::probe_features`]; `None` before one (every feature).
    features: Mutex<Option<ReaderFeatures>>,
}

impl std::fmt::Debug for Coordinator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Coordinator")
            .field("workers", &self.inner.workers)
            .field("partitions", &self.inner.partitions)
            .finish_non_exhaustive()
    }
}

impl Coordinator {
    /// The most attempts of one task.
    pub const MAX_ATTEMPTS: u32 = 3;

    /// A coordinator over `workers`, with `partitions` reduce partitions per
    /// hash exchange, running root stages on `executor`.
    #[must_use]
    pub fn new(executor: Arc<dyn Executor>, workers: Workers, partitions: u32) -> Self {
        Self::with_trace(executor, workers, partitions, Arc::default(), 0)
    }

    /// [`new`](Self::new), recording into `trace` and numbering its jobs
    /// from `first_job`: coordinators that share workers must not share job
    /// ids.
    pub(crate) fn with_trace(
        executor: Arc<dyn Executor>,
        workers: Workers,
        partitions: u32,
        trace: Arc<Mutex<Vec<String>>>,
        first_job: u64,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                workers,
                partitions,
                roots: QueryRunner::new(executor),
                trace,
                next_job: AtomicU64::new(first_job),
                running: Mutex::default(),
                splits: Mutex::default(),
                max_attempt: AtomicU32::new(0),
                features: Mutex::default(),
            }),
        }
    }

    /// Deals the scans of each stage to its tasks through `splits` from the
    /// next submission on: the tasks' file splits travel in their
    /// descriptors to the workers that read them (P2-T178).
    pub fn deal_scans(&self, splits: Arc<dyn StageSplits>) {
        *self
            .inner
            .splits
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(splits);
    }

    /// The highest task attempt any submission so far started (0 when no
    /// task was retried). A file write run here passes it to
    /// `DirectoryWrite::note_attempt` before its commit, so the files a
    /// failed attempt left are swept instead of committed next to the
    /// retry's.
    #[must_use]
    pub fn max_attempt(&self) -> u32 {
        self.inner.max_attempt.load(Ordering::Relaxed)
    }

    /// Asks every worker which plan features it reads (ADR 0040) and keeps
    /// their intersection: from the next submission on, the coordinator cuts
    /// plans without the cross-stage filters (`exchange_filters`) when a
    /// worker lacks them, refuses before any task runs a fragment that
    /// uses a feature some worker lacks, and publishes the set
    /// ([`Scheduler::reader_features`]) for planners to mask the
    /// optimization features in. A worker that closes the connection without
    /// a reply, or answers `Failed`, predates the probe and is treated as
    /// reading only the baseline (the features of
    /// `legacy_level <= MIN_READER_VERSION`): queries using later semantic
    /// features (`window`, `expand`, `limit_offset`) are refused until it is
    /// upgraded, though it may read them.
    ///
    /// The set is a snapshot: whoever owns membership probes again when a
    /// worker joins (the sim's worker set is fixed). A probe between a
    /// query's planning and its submission is fail-safe: the map-stage
    /// check refuses a fragment that uses a feature the new set lacks
    /// before any task runs, and a worker's own decode refuses one that
    /// reaches it anyway; neither gives wrong rows. Workers are asked one
    /// after another (a product port would ask them concurrently).
    ///
    /// # Errors
    /// A worker that cannot be reached or answers with a stream.
    pub async fn probe_features(&self) -> Result<ReaderFeatures> {
        let mut common: Option<BTreeSet<Feature>> = None;
        for host in self.inner.workers.names.iter() {
            let reply = async {
                let mut stream = TcpStream::connect((host.as_str(), self.inner.workers.port))
                    .await
                    .map_err(|e| internal(format!("connect to {host}: {e}")))?;
                Request::Features.write(&mut stream).await?;
                // A worker built before the probe drops a request it cannot
                // read and closes the connection.
                let mut first = [0; 1];
                match stream.read(&mut first).await {
                    Ok(0) => Ok(None),
                    Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => Ok(None),
                    Ok(_) => Reply::read(&mut (&first[..]).chain(stream)).await.map(Some),
                    Err(e) => Err(internal(format!("{host}: feature probe: {e}"))),
                }
            }
            .await?;
            let reads: BTreeSet<Feature> = match reply {
                Some(Reply::Done { partials: ids, .. }) => {
                    let ids = String::from_utf8_lossy(&ids).into_owned();
                    // An id this build does not know is one no plan of it uses.
                    ids.lines().filter_map(Feature::from_id).collect()
                }
                // Built before the probe: every such build reads at least
                // the baseline.
                None | Some(Reply::Failed(_)) => Feature::ALL
                    .iter()
                    .copied()
                    .filter(|f| f.legacy_level() <= MIN_READER_VERSION)
                    .collect(),
                Some(other) => {
                    return Err(internal(format!(
                        "{host} answered {other:?} to a feature probe"
                    )));
                }
            };
            common = Some(match common {
                Some(c) => c.intersection(&reads).copied().collect(),
                None => reads,
            });
        }
        let features =
            ReaderFeatures::only(common.unwrap_or_else(|| Feature::ALL.iter().copied().collect()));
        let missing: Vec<&str> = Feature::ALL
            .iter()
            .filter(|f| !features.contains(**f))
            .map(|f| f.id())
            .collect();
        self.inner
            .record(format!("features: workers lack [{}]", missing.join(", ")));
        *self
            .inner
            .features
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(features.clone());
        Ok(features)
    }

    /// The events so far: each task shipped and its outcome, in order.
    #[must_use]
    pub fn trace(&self) -> Vec<String> {
        self.inner
            .trace
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl Inner {
    fn record(&self, event: String) {
        self.trace
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(event);
    }

    /// Runs `task` of a stage on its worker until an attempt succeeds; the
    /// filter partials of the attempt that did (I10: one per partition).
    async fn run_task(
        &self,
        job: u64,
        fragment: Arc<[u8]>,
        mut task: TaskSpec,
        settings: &ExecConfig,
        reads: Option<&Arc<krishiv_io::ReadBudget>>,
    ) -> Result<Partials> {
        let owner = self.workers.owner(task.partition)?;
        let host = self
            .workers
            .names
            .get(owner)
            .cloned()
            .ok_or_else(|| internal(format!("no worker {owner}")))?;
        loop {
            let event = format!(
                "job {job} stage {} task {} attempt {} on {host}",
                task.stage, task.partition, task.attempt
            );
            let reply = within(self.workers.timeout, &host, async {
                let mut stream = TcpStream::connect((host.as_str(), self.workers.port))
                    .await
                    .map_err(|e| internal(format!("connect to {host}: {e}")))?;
                Request::Run {
                    job,
                    fragment: fragment.to_vec(),
                    task: encode_task(&task, settings)?,
                }
                .write(&mut stream)
                .await?;
                Reply::read(&mut stream).await
            })
            .await;
            match reply {
                Ok(Reply::Done {
                    partials,
                    bytes_read,
                }) => {
                    self.record(format!("{event}: done"));
                    // Into the driver-side per-query total (`krishiv.query.maxScanBytes`): past
                    // the limit the query is cancelled, and the stages still to run fail with it.
                    if let Some(budget) = reads {
                        budget.charge(bytes_read);
                    }
                    return decode_partials(&partials);
                }
                Ok(Reply::Failed(message)) => {
                    self.record(format!("{event}: failed: {message}"));
                    if task.attempt + 1 >= Coordinator::MAX_ATTEMPTS {
                        return Err(internal(format!("{event}: {message}")));
                    }
                    task.attempt += 1;
                    self.max_attempt.fetch_max(task.attempt, Ordering::Relaxed);
                }
                Ok(other) => return Err(internal(format!("{event}: answered {other:?}"))),
                Err(e) => {
                    self.record(format!("{event}: lost: {}", e.message()));
                    return Err(e);
                }
            }
        }
    }

    async fn submit(
        &self,
        plan: PhysicalPlan,
        worker: WorkerContext,
        query: Arc<QueryContext>,
    ) -> Result<BoxStream<'static, Result<Batch>>> {
        // The root stage runs on the caller's query context, so its seed is
        // the query's: an unseeded query would run its root stage's tables
        // on OS-random seeds, and the run would not replay.
        if query.config().seed.is_none() {
            return Err(internal(
                "a simulated query needs an execution seed (ExecConfig::seed) to replay".to_owned(),
            ));
        }
        let job = self.next_job.fetch_add(1, Ordering::Relaxed);
        let release = Release {
            job,
            workers: self.workers.clone(),
        };
        // The plan's own schemas; a plan written without them is
        // instantiated, unrun, to learn them.
        let mut schemas = match plan_data_schemas(&plan) {
            Some(s) => s,
            None => plan_schemas(&plan, &worker)?,
        };
        // One task per stage: nothing to split.
        let plan = if self.partitions > 1 {
            split_nested_loops(&plan, &mut schemas)?
        } else {
            plan
        };
        let features = self
            .features
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let options = FragmentOptions::default().with_exchange_filters(
            features
                .as_ref()
                .is_none_or(|f| f.contains(Feature::ExchangeFilters)),
        );
        let stages = fragment_with(&plan, &schemas.exchanges, options)?;
        // A map fragment some worker would refuse fails here, before any
        // task of the job runs (and is not retried as a task failure would
        // be). The root stage runs here, on this build.
        if let (Some(features), Some((_, maps))) = (&features, stages.split_last()) {
            for stage in maps {
                let ids: Vec<&str> = plan_features(&stage.plan).iter().map(|f| f.id()).collect();
                let missing = features.missing(ids);
                if !missing.is_empty() {
                    let e = CodecError::UnsupportedFeatures { missing };
                    return Err(internal(format!("stage {}: {e}", stage.id)));
                }
            }
        }
        let splits = self
            .splits
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let tasks = stage_tasks(&stages, self.partitions, splits.as_deref())?;
        let (root, maps) = stages
            .split_last()
            .ok_or_else(|| internal("a plan without stages".to_owned()))?;
        // The filters and bitmaps earlier stages computed, merged here and
        // shipped in the later tasks' descriptors.
        let mut values = StageValues::default();
        for stage in maps {
            let bytes: Arc<[u8]> = krishiv_plan_codec::encode(&stage.plan)
                .map_err(|e| internal(format!("stage {}: {e}", stage.id)))?
                .into();
            let specs = tasks.get(stage.id).cloned().unwrap_or_default();
            let mut runs: FuturesUnordered<_> = specs
                .into_iter()
                .map(|mut spec| {
                    values.give(&stage.plan, &mut spec);
                    self.run_task(
                        job,
                        Arc::clone(&bytes),
                        spec,
                        query.config(),
                        query.read_budget(),
                    )
                })
                .collect();
            let mut failed = None;
            let mut partials = Vec::new();
            while let Some(outcome) = runs.next().await {
                match outcome {
                    Ok(p) => partials.push(p),
                    Err(e) => {
                        failed.get_or_insert(e);
                    }
                }
            }
            if let Some(e) = failed {
                return Err(e);
            }
            values.extend(merge_partials(&stage.plan, &partials)?);
            query.check_cancelled()?;
        }
        let mut spec = tasks
            .get(root.id)
            .and_then(|t| t.first())
            .cloned()
            .ok_or_else(|| internal("a root stage without a task".to_owned()))?;
        values.give(&root.plan, &mut spec);
        let worker = worker.with_exchange(Arc::new(HostExchange::coordinator(
            job,
            self.workers.clone(),
        )));
        let node = instantiate_task(&root.plan, &worker, &spec)?;
        let inner = self.roots.execute(node, query).await?;
        Ok(Box::pin(Releasing {
            inner,
            release: Some(release),
        }))
    }
}

impl Scheduler for Coordinator {
    fn submit(
        &self,
        plan: PhysicalPlan,
        worker: WorkerContext,
        query: Arc<QueryContext>,
    ) -> BoxFuture<'static, Result<BoxStream<'static, Result<Batch>>>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let id = query.id();
            inner
                .running
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(id, Arc::downgrade(&query));
            let out = inner.submit(plan, worker, query).await;
            inner
                .running
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&id);
            out
        })
    }

    fn cancel(&self, query: QueryId) {
        let running = self
            .inner
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&query)
            .and_then(Weak::upgrade);
        if let Some(q) = running {
            q.cancel();
        }
        self.inner.roots.cancel(query);
    }

    fn reader_features(&self) -> Option<Vec<String>> {
        let features = self
            .inner
            .features
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()?;
        Some(
            Feature::ALL
                .iter()
                .filter(|f| features.contains(**f))
                .map(|f| f.id().to_owned())
                .collect(),
        )
    }
}

/// Releases a job's map outputs on every worker when dropped: when its
/// result stream ends or is dropped, or its submission fails.
struct Release {
    job: u64,
    workers: Workers,
}

impl Drop for Release {
    fn drop(&mut self) {
        let (job, workers) = (self.job, self.workers.clone());
        // On the coordinator host's runtime; outside one (a test dropping a
        // stream after the simulation) the workers are gone anyway.
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            rt.spawn(async move {
                for host in workers.names.iter() {
                    // A worker that is down or unreachable has nothing to
                    // release, or keeps it: a test's end frees it.
                    let _ = within(workers.timeout, host, async {
                        let mut s = TcpStream::connect((host.as_str(), workers.port))
                            .await
                            .map_err(|e| internal(format!("connect to {host}: {e}")))?;
                        Request::Release { job }.write(&mut s).await?;
                        Reply::read(&mut s).await
                    })
                    .await;
                }
            });
        }
    }
}

/// The root stage's rows, releasing the job as soon as they end (the workers
/// drop its map outputs while the caller may still hold the stream), or once
/// dropped before that.
struct Releasing {
    inner: BoxStream<'static, Result<Batch>>,
    release: Option<Release>,
}

impl Stream for Releasing {
    type Item = Result<Batch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let next = self.inner.as_mut().poll_next(cx);
        if matches!(next, Poll::Ready(None)) {
            // `Release` sends from its `Drop`, on this host's runtime.
            self.release = None;
        }
        next
    }
}

#[cfg(test)]
mod tests {
    use krishiv_exec::TokioExecutor;

    use super::*;
    use crate::testing;

    /// Runs one task against a fake worker `srv` that answers with `reply`,
    /// and returns the task's error and the coordinator's trace.
    fn run_one(reply: fn() -> Reply, host: &'static str) -> (String, Vec<String>) {
        let mut sim = testing::sim();
        testing::answering(&mut sim, "srv", reply);
        let out = Arc::new(Mutex::new((String::new(), Vec::new())));
        let seen = Arc::clone(&out);
        sim.client("coordinator", async move {
            let coordinator = Coordinator::new(
                TokioExecutor::deterministic(1)?,
                testing::workers(&[host]),
                1,
            );
            let e = coordinator
                .inner
                .run_task(
                    0,
                    Arc::from(Vec::new()),
                    TaskSpec::whole(),
                    &ExecConfig::default(),
                    None,
                )
                .await
                .unwrap_err();
            *seen.lock().unwrap() = (e.message().to_owned(), coordinator.trace());
            Ok::<(), Box<dyn std::error::Error>>(())
        });
        sim.run().unwrap();
        out.lock().unwrap().clone()
    }

    #[test]
    fn a_task_that_always_fails_ends_the_run_after_its_attempts() {
        let (message, trace) = run_one(|| Reply::Failed("INTERNAL_ERROR: boom".to_owned()), "srv");
        assert!(
            message.contains("attempt 2") && message.contains("boom"),
            "{message}"
        );
        assert_eq!(trace.len(), Coordinator::MAX_ATTEMPTS as usize, "{trace:?}");
        assert!(
            trace[0].ends_with("failed: INTERNAL_ERROR: boom"),
            "{trace:?}"
        );
    }

    #[test]
    fn a_reply_that_is_not_an_answer_to_a_run_is_refused() {
        let (message, _) = run_one(|| Reply::End, "srv");
        assert!(message.contains("answered End"), "{message}");
    }

    #[test]
    fn an_unreachable_worker_fails_the_task() {
        let (message, trace) = run_one(Reply::done, "ghost");
        assert!(message.contains("connect to ghost"), "{message}");
        assert_eq!(trace.len(), 1, "{trace:?}");
        let lost = "job 0 stage 0 task 0 attempt 0 on ghost: lost: connect to ghost";
        assert!(trace[0].starts_with(lost), "{trace:?}");
    }

    /// The workers get a job's `Release` as soon as its root stream ends,
    /// while the caller still holds the stream (30b review m10; Fable
    /// review m3 of row 30c): a worker `srv` records the requests it gets.
    #[test]
    fn a_job_is_released_when_its_rows_end_before_the_stream_is_dropped() {
        let mut sim = testing::sim();
        let seen: Arc<Mutex<Vec<Request>>> = Arc::default();
        let log = Arc::clone(&seen);
        sim.host("srv", move || {
            let log = Arc::clone(&log);
            async move {
                let listener = turmoil::net::TcpListener::bind(("0.0.0.0", testing::PORT)).await?;
                loop {
                    let (mut stream, _) = listener.accept().await?;
                    let request = Request::read(&mut stream).await?;
                    log.lock().unwrap().push(request);
                    Reply::done().write(&mut stream).await?;
                }
            }
        });
        let observed = Arc::clone(&seen);
        sim.client("coordinator", async move {
            let mut rows = Releasing {
                inner: futures::stream::empty().boxed(),
                release: Some(Release {
                    job: 7,
                    workers: testing::workers(&["srv"]),
                }),
            };
            assert!(rows.next().await.is_none());
            // The rows ended; the stream is still held.
            for _ in 0..100 {
                if !observed.lock().unwrap().is_empty() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            assert_eq!(
                *observed.lock().unwrap(),
                [Request::Release { job: 7 }],
                "the job was not released before the stream was dropped"
            );
            drop(rows);
            Ok::<(), Box<dyn std::error::Error>>(())
        });
        sim.run().unwrap();
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_coordinator_prints_its_shape_and_ignores_a_cancel_of_an_unknown_query() {
        let coordinator = Coordinator::new(
            TokioExecutor::deterministic(1).unwrap(),
            testing::workers(&["a", "b"]),
            4,
        );
        let text = format!("{coordinator:?}");
        assert!(
            text.contains("Coordinator") && text.contains("partitions: 4"),
            "{text}"
        );
        coordinator.cancel(QueryId(99));
        assert!(coordinator.trace().is_empty());
    }
}
