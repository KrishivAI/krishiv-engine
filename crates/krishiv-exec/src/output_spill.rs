// SPDX-License-Identifier: Apache-2.0
//! A breaker's finished output held in memory, spillable while no driver
//! owns it.
//!
//! Between a breaker's `finalize` and the end of its source side, its
//! in-memory result (an aggregate's final tables, a sort's buffered
//! batches) belongs to no running driver: the finalizing driver has ended,
//! and the reading driver may not have started, or may be one batch into a
//! long read. Charged to the finalizing driver's consumer, whose spill hook
//! went with it, the result could not be spilled, so whether another
//! request in the same pool was granted or failed depended on how far the
//! reader had got: a scheduling accident, not a property of the query.
//!
//! [`OutputSpill`] gives such an output a consumer of its own. Its spill
//! hook runs on a task of its own: it takes the part no reader has claimed
//! yet, writes it to a spill file on the blocking pool and frees its
//! memory; readers continue from the file, in the same order. This is the
//! spillable-iterator pattern of Spark's `UnsafeExternalSorter`
//! (`SpillableIterator.spill`) and `BytesToBytesMap` (`MapIterator.spill`):
//! the records not yet returned move to disk and the iterator switches to
//! reading them back.
//!
//! The output is immutable data owned by the breaker's global state, so
//! the hook never touches a running driver's operator state; a reader that
//! holds part of it (a claimed chunk, a merge step in progress) keeps that
//! part until it is done with it. The state stays partition-local: one
//! output per breaker instance, on the worker that finalized it.

use std::sync::{Arc, OnceLock, Weak};
// Tokio's clock, not the wall clock: paused in tests and driven by the
// simulator, as every other wait of the engine is.
use tokio::time::Instant;

use futures::future::BoxFuture;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_memory::{ConsumerHandle, OwnerId, SpillSignal, SpillTicket, Spillable};

use crate::context::{InFlight, OperatorId, QueryContext, TaskContext};
use crate::cores::uncapped;
use crate::error::Result;
use crate::executor::Executor;
use crate::sync::{Event, Mutex, lock};

/// The spill side of a finished output.
pub trait SpillUnread: Send + Sync + 'static {
    /// Moves the unread in-memory part to disk, at least `target` bytes of
    /// it where the output spills in parts (a join build's partitions), and
    /// frees its memory; returns the bytes freed (0 if nothing was left in
    /// memory). Runs on the hook's own task; blocking I/O goes to the
    /// blocking pool.
    fn spill_unread(self: Arc<Self>, target: usize) -> BoxFuture<'static, Result<usize>>;
}

/// Whether a spill write failed only because the pool refused its scratch.
pub(crate) fn is_refusal(e: &KrishivError) -> bool {
    e.error_class() == ErrorClass::UnableToAcquireMemory
}

/// A spill's outcome when its write failed: a refused scratch reservation
/// frees nothing and is not an error (the arbitrator moves on); any other
/// error is.
pub(crate) fn refused(e: KrishivError) -> Result<usize> {
    if is_refusal(&e) { Ok(0) } else { Err(e) }
}

/// Puts `state` to what `next` makes when dropped before
/// [`disarm`](Self::disarm): a spill whose future is dropped (its query
/// cancelled) while it holds the output's state leaves it final, so no
/// reader waits on a transient state.
pub(crate) struct Unfinished<'a, S, F: FnMut() -> S>(
    pub(crate) Option<&'a Mutex<S>>,
    pub(crate) &'a Event,
    pub(crate) F,
);

impl<S, F: FnMut() -> S> Unfinished<'_, S, F> {
    /// The spill ended: its own result decides the state.
    pub(crate) fn disarm(mut self) {
        self.0 = None;
    }
}

impl<S, F: FnMut() -> S> Drop for Unfinished<'_, S, F> {
    fn drop(&mut self) {
        if let Some(state) = self.0.take() {
            *lock(state) = (self.2)();
            self.1.notify();
        }
    }
}

/// The memory consumer of a finished output and its spill hook (see the
/// [module docs](self)).
pub struct OutputSpill {
    me: Weak<Self>,
    signal: SpillSignal,
    output: OnceLock<Weak<dyn SpillUnread>>,
    /// A spill task is running: requests join it. A lock, not an atomic:
    /// the task's last check for a pending request and a request's check
    /// of this flag are ordered by it, so no request is left unserved.
    running: Mutex<bool>,
    /// Since when no reader has started on the output, if it is waiting
    /// for one ([`set_idle`](Self::set_idle)).
    idle_since: Mutex<Option<Instant>>,
    /// Idle for its whole life ([`register_idle`](Self::register_idle)).
    always_idle: bool,
    query: Arc<QueryContext>,
    executor: Arc<dyn Executor>,
}

impl OutputSpill {
    /// A hook and the consumer it covers, registered for `ctx`'s operator
    /// (its spill files count with the operator's). Attach the output with
    /// [`attach`](Self::attach) and move its reservations to the consumer.
    pub(crate) fn register(ctx: &TaskContext, name: &str) -> (Arc<Self>, Arc<ConsumerHandle>) {
        Self::register_for(ctx.query(), ctx.executor(), ctx.op(), name)
    }

    /// As [`register`](Self::register), from the parts of a task context
    /// (for an operator that makes outputs after its `global_state`).
    pub(crate) fn register_for(
        query: &Arc<QueryContext>,
        executor: &Arc<dyn Executor>,
        op: OperatorId,
        name: &str,
    ) -> (Arc<Self>, Arc<ConsumerHandle>) {
        let hook = Self::hook(query, executor, false);
        let consumer = ConsumerHandle::register_counted(
            Arc::clone(query.pool()),
            name,
            Some(Arc::clone(&hook) as Arc<dyn Spillable>),
            query.spill_stats(op),
        );
        (hook, consumer)
    }

    /// A hook and its consumer for finished outputs that no operator of the
    /// query owns (an exchange's map outputs): always
    /// [idle](Spillable::idle), so asked to spill before running consumers.
    pub fn register_idle(
        query: &Arc<QueryContext>,
        executor: &Arc<dyn Executor>,
        name: &str,
    ) -> (Arc<Self>, Arc<ConsumerHandle>) {
        let hook = Self::hook(query, executor, true);
        let consumer = ConsumerHandle::register(
            Arc::clone(query.pool()),
            name,
            Some(Arc::clone(&hook) as Arc<dyn Spillable>),
        );
        (hook, consumer)
    }

    fn hook(
        query: &Arc<QueryContext>,
        executor: &Arc<dyn Executor>,
        always_idle: bool,
    ) -> Arc<Self> {
        Arc::new_cyclic(|me| Self {
            me: Weak::clone(me),
            signal: SpillSignal::new(),
            output: OnceLock::new(),
            running: Mutex::new(false),
            idle_since: Mutex::new(None),
            always_idle,
            query: Arc::clone(query),
            executor: Arc::clone(executor),
        })
    }

    /// The output this hook spills (held weakly: the output owns the hook).
    pub fn attach(&self, output: Weak<dyn SpillUnread>) {
        let _ = self.output.set(output);
    }

    /// Publishes the bytes a spill would free.
    pub fn set_spillable_bytes(&self, bytes: usize) {
        self.signal.set_spillable_bytes(bytes);
    }

    /// Marks the output as waiting for its first reader (`true`) or read
    /// (`false`). After the query's `krishiv.exec.join.idleSpillAfter` of
    /// waiting it is [idle](Spillable::idle): asked to spill before running
    /// consumers are.
    pub(crate) fn set_idle(&self, idle: bool) {
        *lock(&self.idle_since) = idle.then(Instant::now);
    }

    /// Starts the spill task unless one is running.
    fn start(&self) {
        let mut running = lock(&self.running);
        if *running {
            return;
        }
        // Always alive here: `self` is borrowed from the `Arc`.
        if let Some(me) = self.me.upgrade() {
            *running = true;
            // Counted from here, not from the task's first poll: on a busy
            // runtime the task may start after the query's coordinator saw
            // no blocking work and finished, and the task would then hold
            // the output (and its memory) past the query's end.
            let in_flight = self.query.blocking_started();
            // Past the query's core limit, whose cores closures may hold for
            // longer than the arbitrator waits for this task to begin. The
            // task only orders the writes, and each of them takes a core.
            drop(crate::console::spawn_named(
                uncapped(&self.executor),
                &self.query,
                self.query.class(),
                &crate::console::io_task_name("spill"),
                Box::pin(me.serve(in_flight)),
            ));
        }
    }

    /// The spill task: serves requests until none is pending. It counts as
    /// the query's blocking work for its whole run, so the query does not
    /// end while it holds the output, its memory or a file.
    async fn serve(self: Arc<Self>, _in_flight: InFlight) {
        loop {
            self.service().await;
            let mut running = lock(&self.running);
            // A request that arrived after the last one completed starts a
            // new generation: serve it too.
            if self.signal.spill_requested().is_none() {
                *running = false;
                return;
            }
        }
    }

    /// Serves the pending request, if any: spills the output's unread part
    /// and completes every ticket of the request with the bytes freed.
    async fn service(&self) {
        let Some(service) = self.signal.begin() else {
            return;
        };
        let output = self.output.get().and_then(Weak::upgrade);
        let freed = match output {
            // A cancelled query stops waiting (for a reader's step that
            // will not end): the output goes with the query.
            Some(o) => tokio::select! {
                spilled = o.spill_unread(service.target()) => spilled.unwrap_or_else(|e| {
                    // A failed spill write fails the query, as it does on
                    // a driver.
                    self.query.fail(e);
                    0
                }),
                () = self.query.cancelled() => 0,
            },
            None => 0,
        };
        service.complete(freed);
    }
}

impl Spillable for OutputSpill {
    fn spillable_bytes(&self) -> usize {
        self.signal.spillable_bytes()
    }

    fn request_spill(&self, target: usize) -> SpillTicket {
        let ticket = self.signal.request_spill(target);
        if target > 0 {
            self.start();
        }
        ticket
    }

    fn spill_requested(&self) -> Option<usize> {
        self.signal.spill_requested()
    }

    fn owner(&self) -> Option<OwnerId> {
        None
    }

    fn idle(&self) -> bool {
        if self.always_idle {
            return true;
        }
        let after = self.query.config().join_idle_spill_after;
        lock(&self.idle_since).is_some_and(|since| since.elapsed() >= after)
    }
}

#[cfg(all(test, not(loom)))]
#[expect(
    clippy::disallowed_methods,
    reason = "test-only runtime plumbing via #[tokio::test]; never runs on a compute worker"
)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use krishiv_memory::{MemoryConfig, MemoryError, MemoryPool, SpillOwner, TreePool};

    use super::*;
    use crate::context::{ExecConfig, OperatorId, QueryId};
    use crate::error::internal;
    use crate::executor::{TokioExecutor, WorkloadClass};

    /// An output whose spill frees `bytes`, fails, or waits until `gate`
    /// opens; counts its spills.
    struct Fake {
        spills: AtomicUsize,
        result: Result<usize>,
        gate: Option<tokio::sync::Notify>,
    }

    impl SpillUnread for Fake {
        fn spill_unread(self: Arc<Self>, _target: usize) -> BoxFuture<'static, Result<usize>> {
            Box::pin(async move {
                self.spills.fetch_add(1, Ordering::Relaxed);
                if let Some(gate) = &self.gate {
                    gate.notified().await;
                }
                self.result.clone()
            })
        }
    }

    fn setup(fake: Option<Fake>) -> (Arc<OutputSpill>, Option<Arc<Fake>>, Arc<QueryContext>) {
        let pool = TreePool::new(&MemoryConfig::default());
        let query = QueryContext::new(
            QueryId(1),
            WorkloadClass::Batch,
            ExecConfig::default(),
            pool.child("q", None),
        );
        let executor = TokioExecutor::deterministic(1).unwrap_or_else(|e| unreachable!("{e}"));
        let ctx = TaskContext::new(
            Arc::clone(&query),
            executor,
            SpillOwner::new(),
            OperatorId(1),
            "output",
        );
        let (hook, _consumer) = OutputSpill::register(&ctx, "output");
        let fake = fake.map(Arc::new);
        if let Some(f) = &fake {
            let weak: Weak<dyn SpillUnread> = Arc::downgrade(f) as Weak<Fake>;
            hook.attach(weak);
        }
        hook.set_spillable_bytes(100);
        (hook, fake, query)
    }

    fn fake(result: Result<usize>, gated: bool) -> Fake {
        Fake {
            spills: AtomicUsize::new(0),
            result,
            gate: gated.then(tokio::sync::Notify::new),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn requests_coalesce_into_one_spill() {
        let (hook, fake, _q) = setup(Some(fake(Ok(100), true)));
        let fake = fake.unwrap_or_else(|| unreachable!());
        assert_eq!(hook.spillable_bytes(), 100);
        assert_eq!(hook.owner(), None);
        // A zero target asks for nothing.
        assert_eq!(hook.request_spill(0).await, 0);
        let first = hook.request_spill(10);
        assert_eq!(hook.spill_requested(), Some(10));
        // The second joins the first (the task is running).
        let second = hook.request_spill(50);
        while fake.spills.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
        fake.gate
            .as_ref()
            .unwrap_or_else(|| unreachable!())
            .notify_one();
        assert_eq!((first.await, second.await), (100, 100));
        assert_eq!(fake.spills.load(Ordering::Relaxed), 1);
        assert_eq!(hook.spill_requested(), None);
    }

    /// An output is idle once it waited `idleSpillAfter` for its reader,
    /// and no longer once read.
    #[tokio::test(start_paused = true)]
    async fn an_output_is_idle_after_its_wait_until_read() {
        let (hook, _, _q) = setup(None);
        assert!(!hook.idle(), "not waiting");
        hook.set_idle(true);
        // The default wait is a second.
        assert!(!hook.idle());
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        assert!(hook.idle(), "waited a second");
        let pool = TreePool::new(&MemoryConfig::default());
        let query = QueryContext::new(
            QueryId(2),
            WorkloadClass::Batch,
            ExecConfig {
                join_idle_spill_after: std::time::Duration::ZERO,
                ..ExecConfig::default()
            },
            pool.child("q", None),
        );
        let executor: Arc<dyn Executor> =
            TokioExecutor::deterministic(1).unwrap_or_else(|e| unreachable!("{e}"));
        let (now, _consumer) = OutputSpill::register_for(&query, &executor, OperatorId(1), "o");
        now.set_idle(true);
        assert!(now.idle());
        now.set_idle(false);
        assert!(!now.idle());
    }

    /// A query's core limit does not hold its hooks back: closures may keep
    /// every core for longer than the arbitrator waits for an answer.
    #[tokio::test(start_paused = true)]
    async fn an_output_spills_while_its_query_has_no_core_free() {
        let pool = TreePool::new(&MemoryConfig::default());
        let query = QueryContext::new(
            QueryId(3),
            WorkloadClass::Batch,
            ExecConfig {
                max_cores: Some(1),
                ..ExecConfig::default()
            },
            pool.child("q", None),
        );
        let executor: Arc<dyn Executor> =
            TokioExecutor::deterministic(1).unwrap_or_else(|e| unreachable!("{e}"));
        let executor = crate::cores::for_query(&executor, &query);
        let (hook, _consumer) = OutputSpill::register_for(&query, &executor, OperatorId(1), "o");
        let output = Arc::new(fake(Ok(100), false));
        let weak: Weak<dyn SpillUnread> = Arc::downgrade(&output) as Weak<Fake>;
        hook.attach(weak);
        let core = query.try_extra_core();
        assert!(core.is_some() && query.try_extra_core().is_none());
        let wait = std::time::Duration::from_secs(2);
        let freed = tokio::time::timeout(wait, hook.request_spill(10)).await;
        assert_eq!(freed.ok(), Some(100));
        drop(core);
    }

    #[test]
    fn a_refused_scratch_frees_nothing_and_is_no_error() {
        let refusal = KrishivError::from(MemoryError::Exhausted {
            requested: 10,
            available: 0,
        });
        assert_eq!(refused(refusal).ok(), Some(0));
        let other = refused(internal("disk".to_owned())).err();
        assert_eq!(
            other.map(|e| e.error_class()),
            Some(ErrorClass::InternalError)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn without_an_output_a_request_frees_nothing() {
        let (hook, _, q) = setup(None);
        assert_eq!(hook.request_spill(10).await, 0);
        assert!(q.error().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_spill_fails_the_query() {
        let (hook, _fake, q) = setup(Some(fake(Err(internal("disk full".to_owned())), false)));
        assert_eq!(hook.request_spill(10).await, 0);
        let e = q
            .error()
            .unwrap_or_else(|| unreachable!("the query failed"));
        assert_eq!(e.error_class(), ErrorClass::InternalError);
        assert!(e.to_string().contains("disk full"), "{e}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancelled_query_stops_a_waiting_spill() {
        let (hook, fake, q) = setup(Some(fake(Ok(100), true)));
        let fake = fake.unwrap_or_else(|| unreachable!());
        let ticket = hook.request_spill(10);
        while fake.spills.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
        q.cancel();
        assert_eq!(ticket.await, 0);
    }
}
