// SPDX-License-Identifier: Apache-2.0
//! The runtime Vortex runs on: none of its own (D5, D7). What a scan or a write
//! spawns, [`Tasks`] queues and a [`Runner`] runs inside the decoder's `step`
//! or the encoder's `write`, on the thread that called it, so neither takes a
//! thread, nor memory outside its decoder or encoder.
//!
//! `AsyncDecoder` takes a pending stream for one that waits for reads, so
//! [`Driven`] returns pending only when that is so:
//!
//! 1. A pass polls the scan and every started task once. Passes repeat while
//!    a task finished or something was woken.
//! 2. Then nothing can move by itself. If reads wait for bytes, the stream is
//!    pending and the step asks for them.
//! 3. Otherwise the oldest task not yet started is started. Starting tasks
//!    this late keeps decoded data down to what the scan waits for.
//! 4. With no task left either, the scan can never finish: a stall, counted
//!    here and reported by `AsyncDecoder` as an error.

use std::collections::VecDeque;
use std::fmt;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::task::{Context, Poll, Wake, Waker};

use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt, Stream, StreamExt};
use krishiv_io::{FormatError, FormatResult};
use vortex_io::runtime::{AbortHandle, AbortHandleRef, Executor, Handle};

use crate::contain::contain_as;
use crate::read_at::Waits;

type Job = Box<dyn FnOnce() + Send + 'static>;

/// Something Vortex spawned.
enum Work {
    Future(BoxFuture<'static, ()>),
    Job(Job),
}

#[derive(Default)]
struct Queue {
    next_id: u64,
    /// Not yet started, oldest first.
    waiting: VecDeque<(u64, Work)>,
    /// Aborted and not in `waiting`: started, or already finished. The driver
    /// clears it at every pass.
    aborted: Vec<u64>,
}

/// The executor behind a Vortex session: it queues, a [`Runner`] runs.
pub(crate) struct Tasks {
    this: Weak<Self>,
    queue: Mutex<Queue>,
    unexpected_io: AtomicU64,
    stalls: AtomicU64,
}

impl fmt::Debug for Tasks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tasks")
            .field("unexpected_io", &self.unexpected_io())
            .field("stalls", &self.stalls())
            .finish_non_exhaustive()
    }
}

impl Tasks {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new_cyclic(|this| Self {
            this: Weak::clone(this),
            queue: Mutex::default(),
            unexpected_io: AtomicU64::new(0),
            stalls: AtomicU64::new(0),
        })
    }

    /// The handle a Vortex session spawns through. It is weak: spawning after
    /// the last `Arc` of `self` is gone panics, so the decoder keeps one.
    pub(crate) fn handle(self: &Arc<Self>) -> Handle {
        let this: Arc<dyn Executor> = Arc::clone(self) as Arc<dyn Executor>;
        Handle::new(Arc::downgrade(&this))
    }

    /// Tasks spawned as IO. All IO goes through `ScanReadAt`, so any is a
    /// change in Vortex to look at.
    pub(crate) fn unexpected_io(&self) -> u64 {
        self.unexpected_io.load(Ordering::Relaxed)
    }

    /// Times the scan could not go on and waited for no read.
    pub(crate) fn stalls(&self) -> u64 {
        self.stalls.load(Ordering::Relaxed)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Queue> {
        // Nothing that can panic, and no code of Vortex, runs under the lock:
        // a task that runs or is dropped may spawn or abort others.
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn add(&self, work: Work) -> AbortHandleRef {
        let mut queue = self.lock();
        let id = queue.next_id;
        queue.next_id += 1;
        queue.waiting.push_back((id, work));
        Box::new(Abort {
            tasks: Weak::clone(&self.this),
            id,
        })
    }

    fn next_waiting(&self) -> Option<(u64, Work)> {
        self.lock().waiting.pop_front()
    }

    fn queued(&self) -> usize {
        self.lock().waiting.len()
    }

    fn take_aborted(&self) -> Vec<u64> {
        std::mem::take(&mut self.lock().aborted)
    }
}

impl Executor for Tasks {
    fn spawn(&self, fut: BoxFuture<'static, ()>) -> AbortHandleRef {
        self.add(Work::Future(fut))
    }

    fn spawn_io(&self, fut: BoxFuture<'static, ()>) -> AbortHandleRef {
        self.unexpected_io.fetch_add(1, Ordering::Relaxed);
        self.add(Work::Future(fut))
    }

    fn spawn_cpu(&self, task: Job) -> AbortHandleRef {
        self.add(Work::Job(task))
    }

    fn spawn_blocking_io(&self, task: Job) -> AbortHandleRef {
        self.unexpected_io.fetch_add(1, Ordering::Relaxed);
        self.add(Work::Job(task))
    }
}

/// Drops one task when Vortex no longer wants it.
struct Abort {
    tasks: Weak<Tasks>,
    id: u64,
}

impl AbortHandle for Abort {
    fn abort(self: Box<Self>) {
        let Some(tasks) = self.tasks.upgrade() else {
            return;
        };
        let dropped = {
            let mut queue = tasks.lock();
            // Ids grow along the queue.
            match queue.waiting.binary_search_by_key(&self.id, |(id, _)| *id) {
                Ok(at) => queue.waiting.remove(at),
                Err(_) => {
                    queue.aborted.push(self.id);
                    None
                }
            }
        };
        // Outside the lock: the task's own drop may abort tasks it spawned.
        drop(dropped);
    }
}

/// Remembers that something was woken since the last pass began.
#[derive(Debug, Default)]
struct Flag(AtomicBool);

impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

/// Which queued tasks start once nothing else can move.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Start {
    /// The oldest one: a scan holds only what it waits for.
    Oldest,
    /// All of them: a write must run them all before it can take more rows.
    All,
}

/// Why [`Runner::run`] came back.
#[derive(Debug)]
pub(crate) enum Ran<T> {
    /// The future it was given finished.
    Ready(T),
    /// The caller waits for something from outside.
    Waiting,
    /// Nothing is left to run and nothing was woken.
    Idle,
}

/// The started tasks of one scan or write, and the loop that runs them.
pub(crate) struct Runner {
    /// Started tasks, oldest first.
    started: Vec<(u64, BoxFuture<'static, ()>)>,
    tasks: Arc<Tasks>,
    flag: Arc<Flag>,
}

impl Runner {
    pub(crate) fn new(tasks: Arc<Tasks>) -> Self {
        Self {
            started: Vec::new(),
            tasks,
            flag: Arc::default(),
        }
    }

    /// Runs `poll` and every task until `poll` is ready or nothing can move.
    /// No queued task starts while `waiting` holds.
    pub(crate) fn run<T>(
        &mut self,
        start: Start,
        waiting: impl Fn() -> bool,
        mut poll: impl FnMut(&mut Context<'_>) -> Poll<T>,
    ) -> Ran<T> {
        let waker = Waker::from(Arc::clone(&self.flag));
        let mut cx = Context::from_waker(&waker);
        loop {
            self.flag.0.store(false, Ordering::Release);
            if let Poll::Ready(value) = poll(&mut cx) {
                return Ran::Ready(value);
            }
            if self.poll_started(&mut cx) || self.flag.0.load(Ordering::Acquire) {
                continue;
            }
            if waiting() {
                return Ran::Waiting;
            }
            if !self.start_next() {
                return Ran::Idle;
            }
            // Only the tasks queued by now: one may queue others.
            if start == Start::All {
                for _ in 0..self.tasks.queued() {
                    self.start_next();
                }
            }
        }
    }

    /// Starts the oldest queued task; `false` if there is none.
    fn start_next(&mut self) -> bool {
        match self.tasks.next_waiting() {
            Some((id, Work::Future(task))) => self.started.push((id, task)),
            Some((_, Work::Job(job))) => job(),
            None => return false,
        }
        true
    }

    /// Polls every started task once; whether any finished.
    fn poll_started(&mut self, cx: &mut Context<'_>) -> bool {
        let aborted = self.tasks.take_aborted();
        if !aborted.is_empty() {
            self.started.retain(|(id, _)| !aborted.contains(id));
        }
        let before = self.started.len();
        self.started
            .retain_mut(|(_, task)| task.poll_unpin(cx).is_pending());
        self.started.len() < before
    }

    /// Counts a scan or write that can never finish.
    pub(crate) fn stalled(&self) {
        self.tasks.stalls.fetch_add(1, Ordering::Relaxed);
    }

    /// Drops every task, started or queued.
    pub(crate) fn clear(&mut self) {
        self.started.clear();
        // One at a time, outside the lock: a task's drop may abort others.
        while self.tasks.next_waiting().is_some() {}
    }
}

/// A Vortex scan together with the tasks it spawns, for `AsyncDecoder`.
/// Dropping it drops the scan, then every task.
pub(crate) struct Driven<T> {
    /// `None` once it ended, failed or panicked.
    scan: Option<BoxStream<'static, FormatResult<T>>>,
    runner: Runner,
    waits: Arc<Waits>,
}

impl<T> Driven<T> {
    pub(crate) fn new(
        scan: BoxStream<'static, FormatResult<T>>,
        tasks: Arc<Tasks>,
        waits: Arc<Waits>,
    ) -> Self {
        Self {
            scan: Some(scan),
            runner: Runner::new(tasks),
            waits,
        }
    }

    /// Runs the scan until it yields, ends, or waits for reads.
    fn run(&mut self) -> Poll<Option<FormatResult<T>>> {
        self.waits.wake_all();
        let Some(scan) = self.scan.as_mut() else {
            return Poll::Ready(None);
        };
        let waits = &self.waits;
        let ran = self.runner.run(
            Start::Oldest,
            || waits.wanted() > 0,
            |cx| scan.poll_next_unpin(cx),
        );
        match ran {
            Ran::Ready(item) => Poll::Ready(item),
            Ran::Waiting => Poll::Pending,
            Ran::Idle => {
                self.runner.stalled();
                tracing::warn!("a Vortex scan stopped without waiting for a read");
                Poll::Pending
            }
        }
    }
}

impl<T> Stream for Driven<T> {
    type Item = FormatResult<T>;

    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        // A panic of a spawned task is raised again by whoever awaits it.
        let polled = contain_as("scan", FormatError::Corrupt, || Ok(this.run()))
            .unwrap_or_else(|e| Poll::Ready(Some(Err(e))));
        if matches!(polled, Poll::Ready(None | Some(Err(_)))) {
            this.scan = None;
            this.runner.clear();
        }
        polled
    }
}

#[cfg(test)]
#[expect(
    clippy::single_range_in_vec_init,
    reason = "single-range requests are the cases under test"
)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use bytes::Bytes;
    use futures::stream::{self, FuturesUnordered};
    use krishiv_io::{AsyncDecoder, Decoder, PushReadAt, Step};

    use super::*;
    use crate::read_at::ScanReadAt;

    struct Fixture {
        push: Arc<PushReadAt>,
        reader: ScanReadAt,
        tasks: Arc<Tasks>,
    }

    fn batch(rows: usize) -> arrow_array::RecordBatch {
        let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(rows));
        let schema = Arc::new(arrow_schema::Schema::empty());
        arrow_array::RecordBatch::try_new_with_options(schema, vec![], &options).unwrap()
    }

    impl Fixture {
        fn new() -> Self {
            let push = PushReadAt::new(100);
            Self {
                reader: ScanReadAt::new(Arc::clone(&push)),
                push,
                tasks: Tasks::new(),
            }
        }

        /// A decoder whose only batch has as many rows as `scan` returns.
        fn decoder(
            &self,
            scan: impl Future<Output = FormatResult<usize>> + Send + 'static,
        ) -> AsyncDecoder {
            let scan = stream::once(async move { scan.await.map(batch) }).boxed();
            let driven = Driven::new(scan, Arc::clone(&self.tasks), self.reader.waits());
            AsyncDecoder::new(driven.boxed(), Arc::clone(&self.push))
        }
    }

    fn push(d: &mut AsyncDecoder, range: std::ops::Range<u64>) {
        let len = usize::try_from(range.end - range.start).unwrap();
        d.push(vec![(range, Bytes::from(vec![7; len]))]).unwrap();
    }

    fn rows(step: Step) -> usize {
        match step {
            Step::Batch(b) => b.num_rows(),
            other => panic!("{other:?}"),
        }
    }

    fn needs(step: Step) -> Vec<std::ops::Range<u64>> {
        match step {
            Step::NeedData(r) => r,
            other => panic!("{other:?}"),
        }
    }

    /// Counts drops, to see that a queued task is gone.
    struct Dropped(Arc<AtomicUsize>);

    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// `FuturesUnordered` polls only a child that was woken, so without kept
    /// wakers the second read's bytes would never be seen.
    #[test]
    fn two_reads_pushed_in_separate_steps_yield_the_batch() {
        let f = Fixture::new();
        let reads: FuturesUnordered<_> = [f.reader.read(0..10), f.reader.read(20..25)]
            .into_iter()
            .collect();
        // In a spawned task, as Vortex's read driver is.
        let task = f.tasks.handle().spawn(async move {
            let parts: Vec<_> = reads.collect().await;
            parts.into_iter().map(|p| p.unwrap().len()).sum::<usize>()
        });
        let mut d = f.decoder(async move { Ok(task.await) });
        assert_eq!(needs(d.step().unwrap()), [0..10, 20..25]);
        push(&mut d, 0..10);
        assert_eq!(needs(d.step().unwrap()), [20..25]);
        // The scan is not polled before every range is there, so neither read
        // has seen its bytes yet.
        assert_eq!(f.reader.waits().wanted(), 2);
        push(&mut d, 20..25);
        assert_eq!(rows(d.step().unwrap()), 15);
        assert!(matches!(d.step().unwrap(), Step::Done));
        assert_eq!(f.reader.waits().wanted(), 0);
        assert_eq!((f.tasks.stalls(), f.tasks.unexpected_io()), (0, 0));
    }

    #[test]
    fn a_future_that_never_completes_is_a_stall_not_a_spin() {
        let f = Fixture::new();
        let task = f.tasks.handle().spawn(std::future::pending::<usize>());
        let mut d = f.decoder(async move { Ok(task.await) });
        let e = d.step().unwrap_err();
        assert!(e.to_string().contains("other than a read"), "{e}");
        assert_eq!(f.tasks.stalls(), 1);
    }

    /// A task starts only once nothing else can move: while the first one
    /// waits for bytes, the second is not run.
    #[test]
    fn tasks_start_in_order_and_only_at_a_stall() {
        let f = Fixture::new();
        let ran = Arc::new(AtomicUsize::new(0));
        let handle = f.tasks.handle();
        let read = f.reader.read(0..3);
        let first = handle.spawn(async move { read.await.unwrap().len() });
        let seen = Arc::clone(&ran);
        let second = handle.spawn_cpu(move || seen.fetch_add(1, Ordering::Relaxed) + 1);
        let mut d = f.decoder(async move { Ok(first.await + second.await) });
        assert_eq!(needs(d.step().unwrap()), vec![0..3]);
        assert_eq!(ran.load(Ordering::Relaxed), 0);
        push(&mut d, 0..3);
        assert_eq!(rows(d.step().unwrap()), 4);
    }

    #[test]
    fn dropping_the_decoder_drops_started_and_queued_tasks() {
        let f = Fixture::new();
        let drops = Arc::new(AtomicUsize::new(0));
        let handle = f.tasks.handle();
        let spawned: Vec<_> = (0..4_u64)
            .map(|i| {
                let guard = Dropped(Arc::clone(&drops));
                let read = f.reader.read(i..i + 1);
                let inner = handle.clone();
                handle.spawn(async move {
                    let _guard = guard;
                    // Its drop aborts a nested task.
                    let _nested = inner.spawn(std::future::pending::<()>());
                    read.await.unwrap().len()
                })
            })
            .collect();
        let mut d = f.decoder(async move {
            let mut sum = 0;
            for task in spawned {
                sum += task.await;
            }
            Ok(sum)
        });
        assert_eq!(needs(d.step().unwrap()), vec![0..1]);
        assert_eq!(drops.load(Ordering::Relaxed), 0);
        drop(d);
        assert_eq!(drops.load(Ordering::Relaxed), 4);
        assert_eq!(f.reader.waits().wanted(), 0);
    }

    #[test]
    fn a_panic_in_a_task_is_a_corrupt_file_and_ends_the_scan() {
        let f = Fixture::new();
        let task = f
            .tasks
            .handle()
            .spawn_cpu(|| -> usize { panic!("bad length") });
        let mut d = f.decoder(async move { Ok(task.await) });
        match d.step() {
            Err(FormatError::Corrupt(e)) => assert!(e.contains("bad length"), "{e}"),
            other => panic!("{other:?}"),
        }
        assert!(matches!(d.step().unwrap(), Step::Done));
    }

    #[test]
    fn a_read_past_the_end_is_an_error() {
        let f = Fixture::new();
        let read = f.reader.read(90..101);
        let mut d = f.decoder(async move { Ok(read.await?.len()) });
        assert!(matches!(d.step(), Err(FormatError::Corrupt(_))));
    }

    #[test]
    fn io_spawns_are_counted() {
        let f = Fixture::new();
        let task = f.tasks.handle().spawn_blocking(|| 2_usize);
        let mut d = f.decoder(async move { Ok(task.await) });
        assert_eq!(rows(d.step().unwrap()), 2);
        assert_eq!(f.tasks.unexpected_io(), 1);
    }
}
