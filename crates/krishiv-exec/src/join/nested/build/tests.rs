// SPDX-License-Identifier: Apache-2.0
//! The build sink's finalize on a full pool.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use krishiv_memory::{
    MemoryConfig, MemoryPool as _, SpillConfig, SpillManager, SpillOwner, TreePool,
};
use krishiv_types::batch::Batch;

use crate::join::JoinType;
use crate::join::nested::{NestedLoopJoin, NestedLoopSpec};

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
    let (memory, file_rows) = finalize_on_full_pool(7, 16 << 10).await;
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
    let (memory, file_rows) = finalize_on_full_pool(1, 0).await;
    assert_eq!(memory, 1, "the unwritable batch is not kept in memory");
    assert_eq!(file_rows, 5_000);
}

/// Builds a nested-loop build whose finalizing driver spilled one batch and
/// holds one, beside `in_memory - 1` other drivers' combined batches; fills
/// the query pool with an unspillable holder, leaving `left` bytes of the
/// spill-scratch floor; finalizes. Returns the finalized build's in-memory
/// batches and file rows, after checking the query pool ends empty.
async fn finalize_on_full_pool(in_memory: u32, left: usize) -> (usize, u64) {
    let (outcome, reserved) = finalize_scenario(in_memory, Some(left), false).await;
    assert_eq!(reserved, 0, "the query pool is not empty");
    outcome.unwrap_or_else(|e| panic!("finalize on a full pool: {e}"))
}

/// The scenario of [`finalize_on_full_pool`]: `left` is `None` for a pool
/// with room (no holder), `wreck_dir` removes the spill directory before
/// finalize. Returns finalize's outcome and the query pool's reserved bytes
/// after everything is dropped.
async fn finalize_scenario(
    in_memory: u32,
    left: Option<usize>,
    wreck_dir: bool,
) -> (crate::error::Result<(usize, u64)>, usize) {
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
    let sink = join.build_sink();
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
    let ctx = |op: u32| {
        crate::TaskContext::new(
            Arc::clone(&query),
            Arc::clone(&exec),
            SpillOwner::new(),
            crate::OperatorId(op),
            "b",
        )
    };
    // About 40 KB a batch: a compressed write of one needs about 233 KiB of
    // scratch (`SpillWriter::scratch_bound`), so seven batches' own bytes
    // fund it with 16 KiB more.
    let batch = |from: i64| {
        let values: ArrayRef = Arc::new(Int64Array::from_iter_values(from..from + 5_000));
        Batch::new(
            RecordBatch::try_new(Arc::clone(&schema), vec![values])
                .unwrap_or_else(|e| panic!("{e}")),
        )
    };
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
    let holder = ctx(9);
    let mut held = holder.consumer().reservation();
    let mut scratch = holder.consumer().reservation().for_spill_scratch();
    if let Some(left) = left {
        while held.try_grow(4 << 10).is_ok() {}
        while scratch.try_grow(4 << 10).is_ok() {}
        scratch.shrink(left);
    }
    if wreck_dir {
        #[expect(
            clippy::disallowed_methods,
            reason = "test setup: one tiny directory removal on the test's own runtime"
        )]
        let removed = std::fs::remove_dir_all(dir.path().join("spill"));
        removed.unwrap_or_else(|e| panic!("{e}"));
    }
    let outcome = match sink.finalize(&g, &finalizer).await {
        Ok(()) => {
            let ready = super::ready(&g).unwrap_or_else(|e| panic!("{e}"));
            let memory = ready.memory.len();
            let rows: u64 = ready.files.iter().map(|(f, _)| f.num_rows()).sum();
            drop(ready);
            Ok((memory, rows))
        }
        Err(e) => Err(e),
    };
    drop((g, scratch, held, holder, others, finalizer, sink, join));
    let reserved = query.pool().reserved();
    drop(manager);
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
