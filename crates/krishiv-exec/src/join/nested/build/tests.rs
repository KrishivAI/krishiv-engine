// SPDX-License-Identifier: Apache-2.0
//! The build sink on a full pool: `finalize`, and the combined rows' spill
//! hook.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use krishiv_memory::{
    MemoryConfig, MemoryPool as _, Reservation, SpillConfig, SpillManager, SpillOwner, Spillable,
    TreePool,
};
use krishiv_types::batch::Batch;

use super::{BuildGlobal, Segment, Unoffered};
use crate::join::JoinType;
use crate::join::nested::{NestedLoopJoin, NestedLoopSpec};
use crate::operator::{GlobalState, Sink};
use crate::operators::global_ref;
use crate::sync::lock;

/// A finalize that writes the in-memory rows of a partly spilled build on a
/// full pool: no one segment's rows lend its writer's scratch, but all of
/// them together do, and nothing else can be spilled. Written one segment
/// at a time it failed with `UNABLE_TO_ACQUIRE_MEMORY` (the row 268 flake of
/// `two_tasks_of_one_query_share_their_chunks`: finalize's own segments held
/// the memory its first write needed).
#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "test-only runtime via #[tokio::test]; never runs on a compute worker"
)]
async fn finalize_writes_small_memory_segments_on_a_full_pool() {
    // Seven batches in memory, 16 KiB of the scratch floor left.
    let (memory, file_rows, _) = finalize_on_full_pool(7, 16 << 10).await;
    assert_eq!(memory, 0, "rows kept in memory beside files");
    assert_eq!(file_rows, 40_000);
}

/// A finalize whose in-memory rows cannot fund their write on a full pool
/// whose holder frees nothing (another task's finalized build, kept for its
/// probe phase): the rows are reserved already, so they stay in memory
/// beside the files, the first chunk of the block nested loop. Before, the
/// refused write failed the query with `UNABLE_TO_ACQUIRE_MEMORY` (#1243,
/// `two_tasks_finish_when_their_spill_writes_fill_the_pool` under coverage).
#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "test-only runtime via #[tokio::test]; never runs on a compute worker"
)]
async fn finalize_keeps_unwritable_memory_rows_on_a_full_pool() {
    // One batch (about 40 KB) in memory, nothing left: its write's scratch
    // (about 233 KiB) cannot be had.
    let (memory, file_rows, (before, after)) = finalize_on_full_pool(1, 0).await;
    assert_eq!(memory, 1, "the unwritable batch is not kept in memory");
    assert_eq!(file_rows, 5_000);
    // The refused write gave back every byte it lent: the kept rows are
    // reserved in full, neither short of their batch nor over it.
    assert_eq!(after, before, "the kept rows' reservation changed");
}

/// Build rows are numbered in the order they came, also when the refused
/// write leaves the later rows in memory after a spilled file: a split join's
/// unmatched-build half counts them in exchange order.
#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "test-only runtime via #[tokio::test]; never runs on a compute worker"
)]
async fn rows_kept_after_a_spill_are_numbered_after_it() {
    let rig = Rig::new();
    let sink = rig.join.build_sink();
    let ctx = rig.ctx(1);
    let g = sink.global_state(&ctx).unwrap_or_else(|e| panic!("{e}"));
    let mut l = sink.local_state(&ctx, &g).unwrap_or_else(|e| panic!("{e}"));
    assert!(sink.sink(rig.batch(0), &mut l, &g).is_ok());
    let freed = sink
        .spill(&mut l, 1, &ctx)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert!(freed > 0, "the first batch was not spilled");
    assert!(sink.sink(rig.batch(5_000), &mut l, &g).is_ok());
    sink.combine(l, &g).unwrap_or_else(|e| panic!("{e}"));
    let full = fill(&rig.ctx(9), 0);
    sink.finalize(&g, &ctx)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let ready = super::ready(&g).unwrap_or_else(|e| panic!("{e}"));
    let file_bases: Vec<u64> = ready.files.iter().map(|(_, base)| *base).collect();
    assert_eq!(file_bases, [0], "the spilled rows came first");
    assert_eq!(&ready.memory_bases[..], [5_000]);
    drop((ready, g, full, ctx, sink));
    assert_eq!(
        rig.query.pool().reserved(),
        0,
        "the query pool is not empty"
    );
}

/// Builds a nested-loop build whose finalizing driver spilled one batch and
/// holds one, beside `in_memory - 1` other drivers' combined batches; fills
/// the query pool with an unspillable holder, leaving `left` bytes of the
/// spill-scratch floor; finalizes. Returns the finalized build's in-memory
/// batches, file rows and the bytes the in-memory rows hold reserved just
/// before and just after `finalize`, after checking the query pool ends empty.
async fn finalize_on_full_pool(in_memory: u32, left: usize) -> (usize, u64, (usize, usize)) {
    let (outcome, reserved) = finalize_scenario(in_memory, Some(left), false).await;
    assert_eq!(reserved, 0, "the query pool is not empty");
    outcome.unwrap_or_else(|e| panic!("finalize on a full pool: {e}"))
}

/// The outcome of [`finalize_on_full_pool`]'s `finalize`, and the bytes it
/// reserved before and after it.
type Finalized = crate::error::Result<(usize, u64, (usize, usize))>;

/// The scenario of [`finalize_on_full_pool`]: `left` is `None` for a pool
/// with room (no holder), `wreck_dir` removes the spill directory before
/// finalize. Returns finalize's outcome and the query pool's reserved bytes
/// after everything is dropped.
async fn finalize_scenario(
    in_memory: u32,
    left: Option<usize>,
    wreck_dir: bool,
) -> (Finalized, usize) {
    let rig = Rig::new();
    let (query, join) = (&rig.query, &rig.join);
    let sink = join.build_sink();
    let ctx = |op| rig.ctx(op);
    let batch = |from| rig.batch(from);
    let finalizer = ctx(1);
    let g = sink
        .global_state(&finalizer)
        .unwrap_or_else(|e| panic!("{e}"));
    // The finalizing driver spilled once, then kept one batch in memory.
    let mut own = sink
        .local_state(&finalizer, &g)
        .unwrap_or_else(|e| panic!("{e}"));
    assert!(sink.sink(batch(0), &mut own, &g).is_ok());
    let freed = sink
        .spill(&mut own, 1, &finalizer)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert!(freed > 0, "the first batch was not spilled");
    assert!(sink.sink(batch(5_000), &mut own, &g).is_ok());
    // More drivers, one batch each, combined and gone.
    let others: Vec<_> = (2..=in_memory).map(ctx).collect();
    for (i, c) in (2..).zip(&others) {
        let mut l = sink.local_state(c, &g).unwrap_or_else(|e| panic!("{e}"));
        assert!(sink.sink(batch(i * 5_000), &mut l, &g).is_ok());
        sink.combine(l, &g).unwrap_or_else(|e| panic!("{e}"));
    }
    sink.combine(own, &g).unwrap_or_else(|e| panic!("{e}"));
    // Something unspillable takes the pool, the floor kept for spill
    // scratch too (other writers' scratch), but `left`.
    let full = left.map(|left| fill(&ctx(9), left));
    if wreck_dir {
        #[expect(
            clippy::disallowed_methods,
            reason = "test setup: one tiny directory removal on the test's own runtime"
        )]
        let removed = std::fs::remove_dir_all(rig.dir.path().join("spill"));
        removed.unwrap_or_else(|e| panic!("{e}"));
    }
    let before = segment_bytes(&g);
    let outcome = match sink.finalize(&g, &finalizer).await {
        Ok(()) => {
            let ready = super::ready(&g).unwrap_or_else(|e| panic!("{e}"));
            let after = ready._memory.iter().map(Reservation::size).sum();
            let memory = ready.memory.len();
            let rows: u64 = ready.files.iter().map(|(f, _)| f.num_rows()).sum();
            drop(ready);
            Ok((memory, rows, (before, after)))
        }
        Err(e) => Err(e),
    };
    drop((g, full, others, finalizer, sink));
    let reserved = query.pool().reserved();
    (outcome, reserved)
}

/// A finalize whose write of the in-memory rows fails with a real I/O error
/// (the spill directory is gone; the pool has room, so it is no refusal)
/// returns that error, and the query pool is empty after the drop.
#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "test-only runtime via #[tokio::test]; never runs on a compute worker"
)]
async fn finalize_returns_a_write_error_that_is_not_a_refusal() {
    let (outcome, reserved) = finalize_scenario(1, None, true).await;
    let err = outcome.expect_err("finalize wrote into a removed spill directory");
    assert_ne!(
        err.error_class(),
        krishiv_common::error::ErrorClass::UnableToAcquireMemory,
        "a write error is not a memory refusal: {err}"
    );
    assert_eq!(reserved, 0, "the query pool is not empty");
}

/// The bytes the build's collected segments hold reserved: the rows'
/// own reservations, not the pool's, whose quantum rounding changes when
/// `finalize` moves them onto one consumer.
fn segment_bytes(g: &GlobalState) -> usize {
    let build = global_ref::<BuildGlobal>(g, "test").unwrap_or_else(|e| panic!("{e}"));
    lock(&build.collect)
        .segments
        .iter()
        .map(|s| match s {
            Segment::Memory { reservation, .. } => reservation.size(),
            Segment::File(_) => 0,
        })
        .sum()
}

/// Takes the pool for something unspillable, the floor kept for spill
/// scratch too (other writers' scratch), but `left` bytes of the floor.
fn fill(holder: &crate::TaskContext, left: usize) -> [Reservation; 2] {
    let mut held = holder.consumer().reservation();
    while held.try_grow(4 << 10).is_ok() {}
    let mut scratch = holder.consumer().reservation().for_spill_scratch();
    while scratch.try_grow(4 << 10).is_ok() {}
    scratch.shrink(left);
    [held, scratch]
}

/// A spilling nested-loop join over one `Int64` column a side, and a query
/// with a 1 MiB pool.
struct Rig {
    root: Arc<TreePool>,
    query: Arc<crate::QueryContext>,
    exec: Arc<dyn crate::Executor>,
    schema: Arc<Schema>,
    join: NestedLoopJoin,
    _manager: SpillManager,
    dir: tempfile::TempDir,
}

impl Rig {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let manager = SpillManager::open(&SpillConfig {
            dir: dir.path().join("spill"),
            ..SpillConfig::default()
        })
        .unwrap_or_else(|e| panic!("{e}"));
        let scope = manager.scope().unwrap_or_else(|e| panic!("{e}"));
        let schema = Arc::new(Schema::new(vec![Field::new("b", DataType::Int64, true)]));
        let join = NestedLoopJoin::try_new(NestedLoopSpec {
            join_type: JoinType::Inner,
            probe_schema: Arc::new(Schema::new(vec![Field::new("p", DataType::Int64, true)])),
            build_schema: Arc::clone(&schema),
            filter: None,
            spill: Some(scope),
            publish: None,
        })
        .unwrap_or_else(|e| panic!("{e}"));
        let root = TreePool::new(&MemoryConfig::default());
        let query = crate::QueryContext::new(
            crate::QueryId(1),
            crate::WorkloadClass::Interactive,
            crate::ExecConfig::default(),
            root.child("q", Some(1 << 20)),
        );
        let exec: Arc<dyn crate::Executor> =
            crate::TokioExecutor::new(&crate::ExecutorConfig::default())
                .unwrap_or_else(|e| panic!("{e}"));
        Self {
            root,
            query,
            exec,
            schema,
            join,
            _manager: manager,
            dir,
        }
    }

    fn ctx(&self, op: u32) -> crate::TaskContext {
        crate::TaskContext::new(
            Arc::clone(&self.query),
            Arc::clone(&self.exec),
            SpillOwner::new(),
            crate::OperatorId(op),
            "b",
        )
    }

    /// About 40 KB a batch: a compressed write of one needs about 233 KiB
    /// of scratch (`SpillWriter::scratch_bound`), so seven batches' own
    /// bytes fund it with 16 KiB more.
    fn batch(&self, from: i64) -> Batch {
        let values: ArrayRef = Arc::new(Int64Array::from_iter_values(from..from + 5_000));
        Batch::new(
            RecordBatch::try_new(Arc::clone(&self.schema), vec![values])
                .unwrap_or_else(|e| panic!("{e}")),
        )
    }

    /// `drivers` drivers that collected one batch each, combined and ended.
    fn combined(&self, sink: &dyn Sink, g: &GlobalState, drivers: u32) {
        for i in 0..drivers {
            let c = self.ctx(100 + i);
            let mut l = sink.local_state(&c, g).unwrap_or_else(|e| panic!("{e}"));
            assert!(
                sink.sink(self.batch(i64::from(i) * 5_000), &mut l, g)
                    .is_ok()
            );
            sink.combine(l, g).unwrap_or_else(|e| panic!("{e}"));
        }
    }
}

/// The finalized build's in-memory and file rows.
fn ready_rows(g: &GlobalState) -> (usize, u64) {
    let ready = super::ready(g).unwrap_or_else(|e| panic!("{e}"));
    (
        ready.memory.iter().map(RecordBatch::num_rows).sum(),
        ready.files.iter().map(|(f, _)| f.num_rows()).sum(),
    )
}

/// A driver still taking input needs memory while the drivers that ended
/// hold most of the pool: their rows go to disk for it. Before, nothing
/// could ask for them and the request failed with
/// `UNABLE_TO_ACQUIRE_MEMORY` (#1329).
#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "test-only runtime via #[tokio::test]; never runs on a compute worker"
)]
async fn the_rows_of_ended_drivers_spill_for_a_running_one() {
    let rig = Rig::new();
    let sink = rig.join.build_sink();
    let running = rig.ctx(1);
    let g = sink
        .global_state(&running)
        .unwrap_or_else(|e| panic!("{e}"));
    let mut own = sink
        .local_state(&running, &g)
        .unwrap_or_else(|e| panic!("{e}"));
    rig.combined(&*sink, &g, 7);
    let full = fill(&rig.ctx(9), 16 << 10);
    let mut wanted = running.consumer().reservation();
    wanted
        .grow_without_abort(100 << 10)
        .await
        .unwrap_or_else(|e| panic!("the ended drivers' rows were not spilled: {e}"));
    drop(wanted);
    assert!(sink.sink(rig.batch(35_000), &mut own, &g).is_ok());
    sink.combine(own, &g).unwrap_or_else(|e| panic!("{e}"));
    sink.finalize(&g, &running)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let (memory, files) = ready_rows(&g);
    assert_eq!(memory as u64 + files, 40_000, "rows lost or repeated");
    assert!(files >= 35_000, "{files} rows on disk");
    drop((g, full, running, sink));
    assert_eq!(rig.query.pool().reserved(), 0);
}

/// Combined rows too few to fund their writer on a full pool: the hook
/// frees nothing, keeps them reserved in full and goes on offering them;
/// once `finalize` began it frees nothing.
#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "test-only runtime via #[tokio::test]; never runs on a compute worker"
)]
async fn a_refused_spill_of_combined_rows_keeps_them() {
    let rig = Rig::new();
    let sink = rig.join.build_sink();
    let last = rig.ctx(1);
    let g = sink.global_state(&last).unwrap_or_else(|e| panic!("{e}"));
    rig.combined(&*sink, &g, 2);
    let full = fill(&rig.ctx(9), 0);
    let before = rig.query.pool().reserved();
    let build = global_ref::<BuildGlobal>(&g, "test").unwrap_or_else(|e| panic!("{e}"));
    let hook = &build
        .combined
        .as_ref()
        .unwrap_or_else(|| panic!("no hook"))
        .hook;
    let offered = hook.spillable_bytes();
    assert!(offered >= 80_000, "{offered} bytes offered");
    assert_eq!(hook.request_spill(1).await, 0);
    assert_eq!(hook.spillable_bytes(), offered, "no longer offered");
    assert_eq!(rig.query.pool().reserved(), before);
    sink.finalize(&g, &last)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(hook.spillable_bytes(), 0);
    drop(full);
    assert_eq!(hook.request_spill(1).await, 0, "spilled after finalize");
    assert_eq!(ready_rows(&g), (10_000, 0));
    drop((g, last, sink));
    assert_eq!(rig.query.pool().reserved(), 0);
}

/// A `finalize` that starts while the hook writes the combined rows waits
/// for the write, so it numbers the file's rows too.
#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "test-only runtime via #[tokio::test]; never runs on a compute worker"
)]
async fn finalize_waits_for_the_hooks_write() {
    let rig = Rig::new();
    let sink = rig.join.build_sink();
    let last = rig.ctx(1);
    let g = sink.global_state(&last).unwrap_or_else(|e| panic!("{e}"));
    rig.combined(&*sink, &g, 1);
    let build = global_ref::<BuildGlobal>(&g, "test").unwrap_or_else(|e| panic!("{e}"));
    // A hook write in progress: it holds the rows.
    let taken = {
        let mut collect = lock(&build.collect);
        collect.hook_writing = true;
        std::mem::take(&mut collect.segments)
    };
    let mut finalize = sink.finalize(&g, &last);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    for _ in 0..3 {
        assert!(
            finalize.as_mut().poll(&mut cx).is_pending(),
            "finalized without the rows being written"
        );
    }
    {
        let mut collect = lock(&build.collect);
        collect.segments = taken;
        collect.hook_writing = false;
    }
    build.changed.notify();
    finalize.await.unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(ready_rows(&g), (5_000, 0));
}

/// Another driver's round that finds nothing to spill while a `finalize`
/// holds rows it is about to write (offered by no hook any more, the write
/// not begun) waits for that write. Before, it saw memory that nobody would
/// free and failed the request, or aborted the query
/// (`KrishivQueryAbortedOutOfMemory` in
/// `two_tasks_finish_when_their_spill_writes_fill_the_pool`), although the
/// write freed the bytes a moment later.
#[test]
fn a_round_waits_for_the_rows_a_finalize_is_about_to_write() {
    for moment in [Unoffered::Combined, Unoffered::Merged] {
        round_during_finalize(moment);
    }
}

/// Asks for memory from another driver while `finalize` stands at `moment`.
#[expect(
    clippy::disallowed_methods,
    reason = "test-only runtime and threads; never runs on a compute worker"
)]
fn round_during_finalize(moment: Unoffered) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap_or_else(|e| panic!("{e}"));
    let rig = Rig::new();
    let sink = rig.join.build_sink();
    let finalizer = rig.ctx(1);
    let g = sink
        .global_state(&finalizer)
        .unwrap_or_else(|e| panic!("{e}"));
    let mut own = sink
        .local_state(&finalizer, &g)
        .unwrap_or_else(|e| panic!("{e}"));
    assert!(sink.sink(rig.batch(0), &mut own, &g).is_ok());
    let freed = runtime
        .block_on(sink.spill(&mut own, 1, &finalizer))
        .unwrap_or_else(|e| panic!("{e}"));
    assert!(freed > 0, "the first batch was not spilled");
    sink.combine(own, &g).unwrap_or_else(|e| panic!("{e}"));
    // Seven batches in memory fund their own write (with 16 KiB more).
    rig.combined(&*sink, &g, 7);
    let full = fill(&rig.ctx(9), 16 << 10);

    let mut other = Some(rig.ctx(2));
    let (root, before) = (Arc::clone(&rig.root), rig.root.release_waits());
    let (done, asked) = std::sync::mpsc::channel();
    let handle = runtime.handle().clone();
    let build = global_ref::<BuildGlobal>(&g, "test").unwrap_or_else(|e| panic!("{e}"));
    *lock(&build.at) = Some(Box::new(move |at| {
        if at != moment {
            return;
        }
        let Some(other) = other.take() else { return };
        let done = done.clone();
        let request = handle.spawn(async move {
            let mut wanted = other.consumer().reservation();
            let outcome = wanted.grow_without_abort(100 << 10).await;
            drop(wanted);
            let _ = done.send(outcome);
        });
        // Nothing is freed before this thread goes on, so the request either
        // fails or its round waits for the rows: go on once one is certain.
        let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while !request.is_finished() && root.release_waits() == before {
            assert!(
                std::time::Instant::now() < until,
                "{moment:?}: the request neither failed nor waited"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }));
    runtime
        .block_on(sink.finalize(&g, &finalizer))
        .unwrap_or_else(|e| panic!("{e}"));
    asked
        .recv_timeout(std::time::Duration::from_secs(60))
        .unwrap_or_else(|e| panic!("{moment:?}: no request ended: {e}"))
        .unwrap_or_else(|e| panic!("{moment:?}: refused while the rows were being written: {e}"));
    assert_eq!(ready_rows(&g), (0, 40_000));
    *lock(&build.at) = None;
    drop((g, full, finalizer, sink));
    assert_eq!(rig.query.pool().reserved(), 0);
}
