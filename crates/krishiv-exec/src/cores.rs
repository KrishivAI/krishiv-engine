// SPDX-License-Identifier: Apache-2.0
//! The most cores one query uses at once (`krishiv.query.maxCores`).
//!
//! Every query of a process runs on the same threads, so one heavy query can
//! keep all of them busy while a light one waits for its turn. A query with a
//! limit has a [`CoreBudget`]: one slot per core it may use. Its tasks (the
//! pipeline drivers and the task that coordinates them) hold a slot during
//! each poll, and its blocking closures one while they run, so at most that
//! many of its threads work at once, however many pipelines run together.
//!
//! [`CappedExecutor`] does this behind the [`Executor`] seam: operators and
//! the driver run unchanged, and its [`parallelism`](Executor::parallelism)
//! is the limit, so a pipeline starts no more drivers than can run and
//! operators size their state as on a machine with that many cores. A query
//! without a limit runs on the executor itself and pays nothing.
//!
//! A task that waits (for memory, for backpressure, after a yield) holds no
//! slot, so a limit of one core cannot hang a query that one compute thread
//! could run. Three rules keep it that way:
//!
//! - A driver waits for its closure's slot in a task apart
//!   ([`CappedExecutor::spawn_blocking`]). In its own poll it would be handed
//!   a slot that it needs another one to use.
//! - A task takes one slot of a budget, so an executor is never capped twice
//!   with the same one ([`for_query`]).
//! - A driver begins a spill it is asked for without a slot
//!   ([`gate_driver`]). Closures may hold every slot for longer than the
//!   memory arbitrator waits for that (`krishiv.memory.spillWaitTimeout`)
//!   before it aborts a query. It does nothing else in such a poll, except to
//!   end the one step that the spill has to wait for ([`DriverGate`]).
//!
//! Not counted: reads on the I/O runtime, planning, and code that connectors
//! run on the blocking pool ([`uncapped`]).

use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll, ready};
use std::time::Instant;

use futures::future::BoxFuture;
use krishiv_memory::SpillOwner;
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

use crate::context::QueryContext;
use crate::error::{Result, cancelled};
use crate::executor::{Executor, TaskHandle, WorkloadClass};

/// The cores one query may use at once, shared by every part of the query
/// that runs in this process.
#[derive(Debug)]
pub struct CoreBudget {
    limit: usize,
    slots: Arc<Semaphore>,
    waiting: Arc<AtomicUsize>,
}

/// One core of a [`CoreBudget`], given back when dropped.
type CoreSlot = OwnedSemaphorePermit;

impl CoreBudget {
    /// A budget of `limit` cores, at least one.
    #[must_use]
    pub fn new(limit: usize) -> Arc<Self> {
        let limit = limit.clamp(1, Semaphore::MAX_PERMITS);
        Arc::new(Self {
            limit,
            slots: Arc::new(Semaphore::new(limit)),
            waiting: Arc::default(),
        })
    }

    /// The most cores in use at once.
    #[must_use]
    pub fn limit(&self) -> usize {
        self.limit
    }

    /// The tasks and closures that wait for a core now.
    #[must_use]
    pub fn waiting(&self) -> usize {
        self.waiting.load(Ordering::Relaxed)
    }

    /// A slot if one is free now. Never ahead of a task that waits for one.
    fn try_take(&self) -> Option<CoreSlot> {
        Arc::clone(&self.slots).try_acquire_owned().ok()
    }

    /// Waits for a slot; waiters are served in order. Never `None`: the
    /// semaphore is not closed (if it were, the work would run without a slot
    /// rather than never).
    fn take(&self) -> BoxFuture<'static, Option<CoreSlot>> {
        let slots = Arc::clone(&self.slots);
        let waiter = Waiter::new(&self.waiting);
        Box::pin(async move {
            let _waiter = waiter;
            slots.acquire_owned().await.ok()
        })
    }
}

/// One of the [`CoreBudget::waiting`], until dropped.
struct Waiter(Arc<AtomicUsize>);

impl Waiter {
    fn new(waiting: &Arc<AtomicUsize>) -> Self {
        waiting.fetch_add(1, Ordering::Relaxed);
        Self(Arc::clone(waiting))
    }
}

impl Drop for Waiter {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// A core for a thread that a query starts outside the executor, held while
/// that thread runs ([`QueryContext::try_extra_core`]).
#[derive(Debug)]
pub(crate) struct ExtraCore {
    /// `None` when the query has no limit.
    #[expect(dead_code, reason = "held for its drop, which gives the slot back")]
    slot: Option<CoreSlot>,
}

impl ExtraCore {
    /// A core of `budget` if it has one free now, without waiting: the thread
    /// that asks holds one, and its threads are optional. Always one without
    /// a budget.
    pub(crate) fn try_take(budget: Option<&Arc<CoreBudget>>) -> Option<Self> {
        let slot = match budget {
            Some(budget) => Some(budget.try_take()?),
            None => None,
        };
        Some(Self { slot })
    }
}

/// `executor` as `query` runs on it: within the query's [`CoreBudget`] when
/// it has one, else `executor` itself.
pub(crate) fn for_query(executor: &Arc<dyn Executor>, query: &QueryContext) -> Arc<dyn Executor> {
    let Some(budget) = query.core_budget() else {
        return Arc::clone(executor);
    };
    // A run inside the query (a recursive round) starts from the capped
    // executor of the task that started it.
    if executor
        .capped()
        .is_some_and(|c| Arc::ptr_eq(&c.budget, budget))
    {
        return Arc::clone(executor);
    }
    Arc::new(CappedExecutor {
        inner: Arc::clone(executor),
        budget: Arc::clone(budget),
        class: query.class(),
    })
}

/// What a driver shares with the task that polls it ([`gate_driver`]): the
/// owner of its spill requests, and whether the poll in progress holds a core.
#[derive(Debug)]
pub(crate) struct DriverGate {
    owner: Arc<SpillOwner>,
    /// Set while the driver is polled without a core, to begin a spill.
    coreless: AtomicBool,
}

impl DriverGate {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            owner: SpillOwner::new(),
            coreless: AtomicBool::new(false),
        })
    }

    /// The owner of the driver's spill requests.
    pub(crate) fn owner(&self) -> &Arc<SpillOwner> {
        &self.owner
    }

    /// Whether the driver may work in this poll. Always, without a core limit.
    pub(crate) fn has_core(&self) -> bool {
        !self.coreless.load(Ordering::Relaxed)
    }

    /// Completes in a poll that has a core. It leaves no waker: a driver
    /// polled without a core already waits for one ([`Gated`]), which polls it.
    pub(crate) fn core(&self) -> impl Future<Output = ()> + Send + '_ {
        poll_fn(|_| {
            if self.has_core() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
    }
}

/// A driver's task and the executor to spawn it on: within `executor`'s core
/// limit, if it has one, except that the driver is polled to begin the spills
/// `gate`'s owner is asked for even while no core is free.
pub(crate) fn gate_driver<'a>(
    executor: &'a Arc<dyn Executor>,
    gate: Arc<DriverGate>,
    driver: BoxFuture<'static, ()>,
) -> (&'a Arc<dyn Executor>, BoxFuture<'static, ()>) {
    match executor.capped() {
        Some(capped) => (&capped.inner, capped.gate(driver, Some(gate))),
        None => (executor, driver),
    }
}

/// The executor under `executor`'s core limit, or itself without one. For
/// closures the engine did not write: such a closure may block until a task of
/// its own query moves on, and holding a slot meanwhile could keep that task
/// from running. And for a task that only answers spill requests.
pub(crate) fn uncapped(executor: &Arc<dyn Executor>) -> &Arc<dyn Executor> {
    executor.capped().map_or(executor, |c| &c.inner)
}

/// An [`Executor`] as a query with a core limit sees it: the same runtimes,
/// every task and closure on the query's [`CoreBudget`].
#[derive(Debug)]
pub struct CappedExecutor {
    inner: Arc<dyn Executor>,
    budget: Arc<CoreBudget>,
    /// The query's class, for the tasks that wait for a closure's slot.
    class: WorkloadClass,
}

impl CappedExecutor {
    /// `fut`, holding a slot of the budget during each of its polls. A driver
    /// comes with its gate ([`gate_driver`]).
    pub(crate) fn gate(
        &self,
        fut: BoxFuture<'static, ()>,
        driver: Option<Arc<DriverGate>>,
    ) -> BoxFuture<'static, ()> {
        Box::pin(Gated {
            task: fut,
            budget: Arc::clone(&self.budget),
            waiting: None,
            driver,
        })
    }
}

impl Executor for CappedExecutor {
    fn spawn(&self, class: WorkloadClass, fut: BoxFuture<'static, ()>) -> TaskHandle {
        self.inner.spawn(class, self.gate(fut, None))
    }

    /// As the executor under it, once the budget has a slot for the closure,
    /// which it keeps until it returns or panics. The slot comes first: a
    /// closure that waits for it takes no place on the shared blocking pool.
    fn spawn_blocking(
        &self,
        f: Box<dyn FnOnce() + Send + 'static>,
    ) -> BoxFuture<'static, Result<()>> {
        let (inner, class) = (Arc::clone(&self.inner), self.class);
        let budget = Arc::clone(&self.budget);
        Box::pin(async move {
            let (tx, rx) = oneshot::channel();
            let pool = Arc::clone(&inner);
            // A task of its own, not gated (see the module docs). Dropped with
            // the caller's future, it gives up a closure that has not started,
            // as the executor under it does.
            let _task = AbortOnDrop(inner.spawn(
                class,
                Box::pin(async move {
                    let slot = budget.take().await;
                    let ran = pool
                        .spawn_blocking(Box::new(move || {
                            f();
                            drop(slot);
                        }))
                        .await;
                    drop(tx.send(ran));
                }),
            ));
            // The task went without an answer: its runtime shut down.
            rx.await.map_err(|_| cancelled())?
        })
    }

    fn io_handle(&self) -> &Handle {
        self.inner.io_handle()
    }

    fn compute_handle(&self) -> &Handle {
        self.inner.compute_handle()
    }

    fn parallelism(&self) -> usize {
        self.inner.parallelism().min(self.budget.limit())
    }

    fn queries_idle(&self) {
        self.inner.queries_idle();
    }

    fn now(&self) -> Instant {
        self.inner.now()
    }

    fn capped(&self) -> Option<&CappedExecutor> {
        Some(self)
    }
}

/// Aborts the task when dropped.
struct AbortOnDrop(TaskHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A task of a query with a core limit: it holds one of the query's slots
/// during each poll and none between them.
struct Gated {
    task: BoxFuture<'static, ()>,
    budget: Arc<CoreBudget>,
    /// The wait for a slot, while none was free. Kept across polls, so the
    /// task keeps its place among the waiters.
    waiting: Option<BoxFuture<'static, Option<CoreSlot>>>,
    /// A driver's gate: it is polled without a slot while it has a spill to
    /// begin.
    driver: Option<Arc<DriverGate>>,
}

impl Gated {
    fn poll_slot(&mut self, cx: &mut Context<'_>) -> Poll<Option<CoreSlot>> {
        if self.waiting.is_none()
            && let Some(slot) = self.budget.try_take()
        {
            return Poll::Ready(Some(slot));
        }
        let budget = &self.budget;
        let slot = ready!(
            self.waiting
                .get_or_insert_with(|| budget.take())
                .as_mut()
                .poll(cx)
        );
        self.waiting = None;
        Poll::Ready(slot)
    }

    fn owes_a_spill(&self, cx: &mut Context<'_>) -> bool {
        let driver = self.driver.as_ref();
        driver.is_some_and(|d| d.owner.poll_unanswered(cx).is_ready())
    }
}

impl Future for Gated {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let (_slot, coreless) = match self.poll_slot(cx) {
            Poll::Ready(slot) => (slot, false),
            Poll::Pending if self.owes_a_spill(cx) => (None, true),
            Poll::Pending => return Poll::Pending,
        };
        if let Some(driver) = &self.driver {
            driver.coreless.store(coreless, Ordering::Relaxed);
        }
        self.task.as_mut().poll(cx)
    }
}

#[cfg(test)]
#[expect(
    clippy::disallowed_methods,
    reason = "test-only runtime plumbing via #[tokio::test]; never runs on a compute worker"
)]
mod tests {
    use std::task::Waker;
    use std::time::Duration;

    use arrow_schema::SchemaRef;
    use futures::StreamExt;
    use krishiv_memory::{MemoryConfig, MemoryPool, SpillSignal, Spillable, TreePool};
    use krishiv_types::batch::Batch;

    use super::*;
    use crate::context::{ExecConfig, QueryId, TaskContext};
    use crate::executor::{ExecutorConfig, TokioExecutor};
    use crate::operator::{GlobalState, LocalState, Operator, OperatorOutput, Source};
    use crate::pipeline::ExecNode;
    use crate::runner::QueryRunner;
    use crate::sync::{Mutex, lock};
    use crate::testing::{BlockingGate, Break, Buffer, Pipe, RangeSource, Scan, schema};

    fn query(max_cores: Option<usize>) -> Arc<QueryContext> {
        QueryContext::new(
            QueryId(1),
            WorkloadClass::Batch,
            ExecConfig {
                max_cores,
                ..ExecConfig::default()
            },
            TreePool::new(&MemoryConfig::default()).child("q1", None),
        )
    }

    fn executor() -> Arc<dyn Executor> {
        TokioExecutor::new(&ExecutorConfig {
            compute_threads: 2,
            blocking_threads: 2,
            ..ExecutorConfig::default()
        })
        .unwrap()
    }

    /// A query's executor at a limit of one core, and its budget.
    fn one_core() -> (Arc<dyn Executor>, Arc<CoreBudget>) {
        let q = query(Some(1));
        let budget = Arc::clone(q.core_budget().unwrap());
        (for_query(&executor(), &q), budget)
    }

    /// A free slot of `budget`, waiting for it at most ten seconds.
    async fn slot(budget: &CoreBudget) -> CoreSlot {
        tokio::time::timeout(Duration::from_secs(10), budget.take())
            .await
            .expect("no core came back")
            .unwrap()
    }

    #[test]
    fn a_query_is_capped_once_and_only_with_a_limit() {
        let executor = executor();
        assert!(Arc::ptr_eq(&for_query(&executor, &query(None)), &executor));
        assert!(Arc::ptr_eq(uncapped(&executor), &executor));
        let q = query(Some(1));
        let capped = for_query(&executor, &q);
        assert_eq!((executor.parallelism(), capped.parallelism()), (2, 1));
        assert!(Arc::ptr_eq(uncapped(&capped), &executor));
        // The query itself again, and a part of it with a context of its own.
        assert!(Arc::ptr_eq(&for_query(&capped, &q), &capped));
        let part = query(Some(1));
        assert!(part.set_core_budget(Arc::clone(q.core_budget().unwrap())));
        assert!(Arc::ptr_eq(&for_query(&capped, &part), &capped));
    }

    #[test]
    fn any_limit_makes_a_budget() {
        assert_eq!(CoreBudget::new(0).limit(), 1);
        assert_eq!(CoreBudget::new(3).limit(), 3);
        assert_eq!(
            CoreBudget::new(usize::MAX).limit(),
            Semaphore::MAX_PERMITS,
            "the most a semaphore takes"
        );
    }

    /// A thread outside the executor starts only on a core the query has free.
    #[test]
    fn an_extra_thread_takes_a_free_core_or_none() {
        assert!(query(None).try_extra_core().is_some());
        let q = query(Some(1));
        let core = q.try_extra_core();
        assert!(core.is_some());
        assert!(q.try_extra_core().is_none());
        drop(core);
        assert!(q.try_extra_core().is_some());
    }

    /// The driver holds the one core while it starts the closure, and gives it
    /// up while it waits.
    #[tokio::test]
    async fn a_task_waits_for_its_closure_on_one_core() {
        let (capped, budget) = one_core();
        let inner = Arc::clone(&capped);
        let task = capped.spawn(
            WorkloadClass::Batch,
            Box::pin(async move {
                for _ in 0..3 {
                    inner.spawn_blocking(Box::new(|| {})).await.unwrap();
                    tokio::task::yield_now().await;
                }
            }),
        );
        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("the task hangs")
            .unwrap();
        drop(slot(&budget).await);
    }

    /// The named tasks of tokio-console go past [`Executor::spawn`]; they take
    /// a core all the same.
    #[tokio::test]
    async fn a_named_task_runs_only_on_a_core_of_its_query() {
        let q = query(Some(1));
        let capped = for_query(&executor(), &q);
        let held = q.try_extra_core().unwrap();
        let ran = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&ran);
        let mut task = crate::console::spawn_named(
            &capped,
            &q,
            q.class(),
            "q1/0/driver0",
            Box::pin(async move { flag.store(true, Ordering::Release) }),
        );
        let pause = Duration::from_millis(20);
        assert!(tokio::time::timeout(pause, &mut task).await.is_err());
        assert!(!ran.load(Ordering::Acquire));
        drop(held);
        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("the task never got the core")
            .unwrap();
        assert!(ran.load(Ordering::Acquire));
    }

    /// While no core is free a driver is polled to begin a spill that it was
    /// asked for, and for nothing else: not even for the rest of that spill.
    #[test]
    fn a_driver_without_a_core_only_begins_a_spill() {
        let (capped, budget) = one_core();
        let gate = DriverGate::new();
        let signal = gate.owner().signal();
        let polls = Arc::new(AtomicUsize::new(0));
        let on_core = Arc::new(AtomicUsize::new(0));
        let driver = {
            let (polls, on_core) = (Arc::clone(&polls), Arc::clone(&on_core));
            let gate = Arc::clone(&gate);
            poll_fn(move |_| {
                polls.fetch_add(1, Ordering::Relaxed);
                on_core.fetch_add(usize::from(gate.has_core()), Ordering::Relaxed);
                Poll::Pending
            })
        };
        let (on, mut driver) = gate_driver(&capped, gate, Box::pin(driver));
        assert!(Arc::ptr_eq(on, uncapped(&capped)), "gated twice");
        let mut poll = || {
            let mut cx = Context::from_waker(Waker::noop());
            assert!(driver.as_mut().poll(&mut cx).is_pending());
            polls.load(Ordering::Relaxed)
        };
        let held = budget.try_take();
        assert_eq!(poll(), 0, "no core is free");
        drop(signal.request_spill(1));
        assert_eq!(poll(), 1);
        // A step of the driver was in progress: it still has to begin.
        assert_eq!(poll(), 2);
        let spill = signal.begin().unwrap();
        assert_eq!(poll(), 2, "the spill has begun");
        spill.complete(1);
        assert_eq!(poll(), 2);
        assert_eq!(budget.waiting(), 1, "the driver keeps its place");
        drop(held);
        assert_eq!(poll(), 3, "a core is free");
        assert_eq!(on_core.load(Ordering::Relaxed), 1, "only the last poll");
        assert_eq!(budget.waiting(), 0);
    }

    /// The batches of a [`RangeSource`], a permit of `steps` for each.
    struct Stepped {
        range: Arc<RangeSource>,
        steps: Semaphore,
    }

    impl Source for Stepped {
        fn schema(&self) -> SchemaRef {
            schema()
        }

        fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
            self.range.global_state(ctx)
        }

        fn max_parallelism(&self, global: &GlobalState) -> usize {
            self.range.max_parallelism(global)
        }

        fn local_state(&self, ctx: &TaskContext, global: &GlobalState) -> Result<LocalState> {
            self.range.local_state(ctx, global)
        }

        fn get_data<'a>(
            &'a self,
            local: &'a mut LocalState,
            global: &'a GlobalState,
        ) -> BoxFuture<'a, Result<Option<Batch>>> {
            Box::pin(async move {
                self.steps.acquire().await.unwrap().forget();
                self.range.get_data(local, global).await
            })
        }
    }

    /// Passes its input on and has bytes to spill. The end of its input is a
    /// step that waits for a permit of `ends`, and no spill of its memory can
    /// begin before that step ended.
    struct Ending {
        ends: Semaphore,
        signal: Mutex<Option<Arc<SpillSignal>>>,
    }

    impl Operator for Ending {
        fn schema(&self) -> SchemaRef {
            schema()
        }

        fn local_state(&self, ctx: &TaskContext) -> Result<LocalState> {
            let signal = Arc::clone(ctx.consumer().signal());
            signal.set_spillable_bytes(10);
            *lock(&self.signal) = Some(signal);
            Ok(Box::new(()))
        }

        fn execute(&self, input: &Batch, _: &mut LocalState) -> Result<OperatorOutput> {
            Ok(OperatorOutput::NeedMoreInput(Some(input.clone())))
        }

        fn spill<'a>(
            &'a self,
            _: &'a mut LocalState,
            _: usize,
            _: &'a TaskContext,
        ) -> BoxFuture<'a, Result<usize>> {
            Box::pin(async { Ok(10) })
        }

        fn needs_flush(&self) -> bool {
            true
        }

        fn end_input<'a>(
            &'a self,
            _: &'a mut LocalState,
            _: &'a TaskContext,
        ) -> BoxFuture<'a, Result<()>> {
            Box::pin(async {
                self.ends.acquire().await.unwrap().forget();
                Ok(())
            })
        }
    }

    const BATCHES: usize = 64;
    const ROWS: usize = BATCHES * crate::DEFAULT_BATCH_SIZE;

    /// One driver on one core that sinks [`ROWS`] rows, every task on this
    /// thread: its source, its sink, its budget and its rows, counted once
    /// the query ended.
    async fn one_driver(
        steps: usize,
        op: Arc<dyn Operator>,
    ) -> (
        Arc<Stepped>,
        Arc<Buffer>,
        Arc<CoreBudget>,
        impl Future<Output = usize>,
    ) {
        let executor = TokioExecutor::deterministic(1).unwrap();
        let q = query(Some(1));
        let source = Arc::new(Stepped {
            range: RangeSource::new(ROWS as u64),
            steps: Semaphore::new(steps),
        });
        let buffer = Buffer::new(true, None);
        let input = Pipe(Arc::new(Scan(Arc::clone(&source) as _)), op);
        let plan: Arc<dyn ExecNode> = Arc::new(Break(Arc::new(input), Arc::clone(&buffer), false));
        let budget = Arc::clone(q.core_budget().unwrap());
        let mut stream = QueryRunner::new(executor)
            .execute(plan, Arc::clone(&q))
            .await
            .unwrap();
        let rows = async move {
            let mut rows = 0;
            while let Some(b) = stream.next().await {
                rows += b.unwrap().num_rows();
            }
            drop(stream);
            q.finished().await;
            rows
        };
        (source, buffer, budget, rows)
    }

    /// What a request to `signal` freed; it is answered within the time the
    /// memory arbitrator waits for a driver to begin.
    async fn asked(signal: &SpillSignal) -> usize {
        tokio::time::timeout(Duration::from_secs(2), signal.request_spill(1))
            .await
            .expect("the driver did not begin the spill")
    }

    /// A driver that spills without a core reads no batch before it has one
    /// again: neither the next one, where it stood between two batches, nor
    /// the one it waited for, which is ready by then.
    #[tokio::test(start_paused = true)]
    async fn a_driver_that_spills_without_a_core_works_on_only_with_one() {
        for steps in [2, 2 * BATCHES] {
            let pass = Arc::new(crate::testing::PassThrough);
            let (source, buffer, budget, rows) = one_driver(steps, pass).await;
            while buffer.sunk.load(Ordering::Relaxed) < 2 {
                tokio::task::yield_now().await;
            }
            let core = slot(&budget).await;
            let read = || source.range.produced.load(Ordering::Relaxed);
            let before = read();
            source.steps.add_permits(2 * BATCHES);
            let signal = Arc::clone(&buffer.signals()[0]);
            assert!(asked(&signal).await > 0, "{steps} steps");
            // Once more, now that it waits for the core.
            asked(&signal).await;
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
            assert_eq!(read(), before, "{steps} steps: read without a core");
            assert_eq!(budget.waiting(), 1);
            drop(core);
            assert_eq!(rows.await, ROWS);
        }
    }

    /// The step of an operator that is asked to spill ends without a core, so
    /// that its spill begins in time; the driver goes no further.
    #[tokio::test(start_paused = true)]
    async fn a_step_that_a_spill_waits_for_ends_without_a_core() {
        let op = Arc::new(Ending {
            ends: Semaphore::new(0),
            signal: Mutex::default(),
        });
        let (_source, buffer, budget, rows) =
            one_driver(2 * BATCHES, Arc::clone(&op) as Arc<dyn Operator>).await;
        while buffer.sunk.load(Ordering::Relaxed) < BATCHES as u64 {
            tokio::task::yield_now().await;
        }
        // The driver yields after its last batch and then ends its input.
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        let core = slot(&budget).await;
        let signal = lock(&op.signal).take().unwrap();
        let ticket = signal.request_spill(1);
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(!ticket.started(), "the step has not ended");
        op.ends.add_permits(1);
        let freed = tokio::time::timeout(Duration::from_secs(2), ticket).await;
        assert_eq!(freed.expect("the driver did not begin the spill"), 10);
        assert!(!buffer.finalizing.load(Ordering::Acquire));
        drop(core);
        assert_eq!(rows.await, ROWS);
    }

    #[tokio::test]
    async fn a_closure_that_panics_gives_its_core_back() {
        let (capped, budget) = one_core();
        let e = capped
            .spawn_blocking(Box::new(|| panic!("a test panic")))
            .await
            .unwrap_err();
        assert!(e.to_string().contains("a test panic"), "{e}");
        drop(slot(&budget).await);
    }

    #[tokio::test]
    async fn a_closure_keeps_its_core_until_it_returns() {
        let (capped, budget) = one_core();
        let gate = BlockingGate::new();
        let closure = Arc::clone(&gate);
        let mut running = capped.spawn_blocking(Box::new(move || closure.pass()));
        while !gate.reached() {
            let pause = Duration::from_millis(1);
            assert!(tokio::time::timeout(pause, &mut running).await.is_err());
        }
        // Its caller goes away (a cancelled query); the closure still runs.
        drop(running);
        assert!(budget.try_take().is_none());
        gate.open();
        drop(slot(&budget).await);
    }

    #[tokio::test]
    async fn a_closure_whose_caller_leaves_before_it_has_a_core_never_runs() {
        let (capped, budget) = one_core();
        let held = budget.try_take().unwrap();
        let ran = Arc::new(AtomicBool::new(false));
        let closure = Arc::clone(&ran);
        let mut waiting =
            capped.spawn_blocking(Box::new(move || closure.store(true, Ordering::Release)));
        let pause = Duration::from_millis(20);
        assert!(tokio::time::timeout(pause, &mut waiting).await.is_err());
        drop(waiting);
        drop(held);
        // The core comes back past the closure that waited for it first.
        drop(slot(&budget).await);
        assert!(!ran.load(Ordering::Acquire));
    }
}
