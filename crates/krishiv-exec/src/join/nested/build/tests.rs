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

use super::BuildGlobal;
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

/// Builds a nested-loop build whose finalizing driver spilled one batch and
/// holds one, beside `in_memory - 1` other drivers' combined batches; fills
/// the query pool with an unspillable holder, leaving `left` bytes of the
/// spill-scratch floor; finalizes. Returns the finalized build's in-memory
/// batches, file rows and the query pool's reserved bytes just before and
/// just after `finalize`, after checking the query pool ends empty.
async fn finalize_on_full_pool(in_memory: u32, left: usize) -> (usize, u64, (usize, usize)) {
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
    let full = fill(&ctx(9), left);
    let before = query.pool().reserved();
    sink.finalize(&g, &finalizer)
        .await
        .unwrap_or_else(|e| panic!("finalize on a full pool: {e}"));
    let after = query.pool().reserved();
    let ready = super::ready(&g).unwrap_or_else(|e| panic!("{e}"));
    let memory = ready.memory.len();
    let rows: u64 = ready.files.iter().map(|(f, _)| f.num_rows()).sum();
    drop((ready, g, full, others, finalizer, sink));
    assert_eq!(query.pool().reserved(), 0, "the query pool is not empty");
    (memory, rows, (before, after))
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
    query: Arc<crate::QueryContext>,
    exec: Arc<dyn crate::Executor>,
    schema: Arc<Schema>,
    join: NestedLoopJoin,
    _manager: SpillManager,
    _dir: tempfile::TempDir,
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
            query,
            exec,
            schema,
            join,
            _manager: manager,
            _dir: dir,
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
    for _ in 0..3 {
        assert!(
            futures::poll!(&mut finalize).is_pending(),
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
