// SPDX-License-Identifier: Apache-2.0
//! Unit tests of the sort internals: key canonicalization, per-batch order,
//! the merge's tie-break, weights through `interleave_batches`, and the
//! global spill driven directly.
#![expect(
    clippy::disallowed_methods,
    reason = "test-only temp-dir cleanup; never runs on a compute worker"
)]

use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{
    ArrayRef, Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringViewArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_common::error::ErrorClass;
use krishiv_memory::{
    ConsumerHandle, MemoryConfig, MemoryPool, SpillConfig, SpillManager, SpillOwner, Spillable,
    TreePool,
};
use krishiv_types::batch::{Batch, Weights};

use super::Sort;
use super::keys::{KeyEncoder, SortKey};
use super::merge::{
    Bucketing, Merger, Slice, SortedBatch, interleave_batches, merge_part, merge_splitters,
    owned_rows, parallel_merge, sort_parts, sort_slices,
};
use crate::context::{ExecConfig, OperatorId, QueryContext, QueryId, TaskContext};
use crate::executor::{Executor, TokioExecutor, WorkloadClass};
use crate::operator::{Sink, Source};

fn floats() -> (SchemaRef, Batch) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("d", DataType::Float64, true),
        Field::new("f", DataType::Float32, true),
        Field::new("id", DataType::Int32, false),
    ]));
    let d = Float64Array::from(vec![
        Some(-f64::NAN),
        Some(0.0),
        Some(-0.0),
        Some(f64::INFINITY),
        None,
        Some(f64::NAN),
        Some(-1.0),
    ]);
    let f = Float32Array::from(vec![
        Some(-f32::NAN),
        Some(0.0),
        Some(-0.0),
        Some(f32::INFINITY),
        None,
        Some(f32::NAN),
        Some(-1.0),
    ]);
    let id = Int32Array::from_iter_values(0..7);
    let columns: Vec<ArrayRef> = vec![Arc::new(d), Arc::new(f), Arc::new(id)];
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).map(Batch::new);
    (schema, batch.unwrap_or_else(|e| unreachable!("{e}")))
}

fn ids(batch: &Batch) -> Vec<i32> {
    batch
        .data()
        .column(2)
        .as_primitive::<Int32Type>()
        .values()
        .to_vec()
}

#[test]
fn floats_order_as_in_spark() {
    let (schema, batch) = floats();
    for column in [0, 1] {
        let keys = KeyEncoder::new(&schema, &[SortKey::asc(column)]).unwrap();
        let rows = keys.encode(batch.data()).unwrap();
        // NaN = -NaN, both above +inf; -0.0 = 0.0.
        assert_eq!(rows.row(0), rows.row(5));
        assert!(rows.row(0) > rows.row(3));
        assert_eq!(rows.row(1), rows.row(2));
        let sorted = SortedBatch::new(batch.clone(), &keys, None).unwrap();
        // Ties stay in row order.
        assert_eq!(sorted.order, [4, 6, 1, 2, 3, 0, 5]);
        let desc = KeyEncoder::new(&schema, &[SortKey::desc(column)]).unwrap();
        let sorted = SortedBatch::new(batch.clone(), &desc, None).unwrap();
        assert_eq!(sorted.order, [0, 5, 3, 1, 2, 6, 4]);
    }
}

/// A float inside a struct or a list orders as a top-level float does: every NaN equal and the
/// greatest, `-0.0 = 0.0`; the key encoding sees the canonical value, not the stored one.
#[test]
fn floats_nested_in_structs_and_lists_order_as_in_spark() {
    use arrow_array::types::Float64Type;
    use arrow_array::{ListArray, StructArray};
    use arrow_schema::Fields;
    let values = Float64Array::from(vec![f64::NAN, -f64::NAN, 1.0, -0.0, 0.0]);
    let fields = Fields::from(vec![Field::new("d", DataType::Float64, true)]);
    let st: ArrayRef = Arc::new(StructArray::new(
        fields,
        vec![Arc::new(values.clone())],
        None,
    ));
    let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(
        values.iter().map(|v| Some(vec![v])),
    ));
    for column in [st, list] {
        let schema = Schema::new(vec![Field::new("k", column.data_type().clone(), true)]);
        let batch = RecordBatch::try_new(Arc::new(schema.clone()), vec![column]).unwrap();
        let keys = KeyEncoder::new(&schema, &[SortKey::asc(0)]).unwrap();
        let rows = keys.encode(&batch).unwrap();
        assert_eq!(rows.row(0), rows.row(1), "NaN = -NaN");
        assert!(rows.row(0) > rows.row(2), "NaN is the greatest");
        assert_eq!(rows.row(3), rows.row(4), "-0.0 = 0.0");
        assert!(rows.row(2) > rows.row(3));
    }
}

/// Decimals by value, binaries by unsigned bytes (orders from Spark 4.2.0).
#[test]
fn decimals_and_binaries_order_as_in_spark() {
    let d = arrow_array::Decimal128Array::from(vec![150, -100, 99_999, 0, -99_999]);
    let d: ArrayRef = Arc::new(d.with_precision_and_scale(5, 2).unwrap());
    let b = [vec![0x80], vec![0x7f, 0xff], vec![], vec![0], vec![0x7f]];
    let b: ArrayRef = Arc::new(arrow_array::BinaryArray::from_iter_values(b));
    let batch = Batch::new(RecordBatch::try_from_iter([("d", d), ("b", b)]).unwrap());
    for (column, order) in [(0, [4, 1, 3, 0, 2]), (1, [2, 3, 4, 1, 0])] {
        let keys = KeyEncoder::new(&batch.schema(), &[SortKey::asc(column)]).unwrap();
        assert_eq!(
            SortedBatch::new(batch.clone(), &keys, None).unwrap().order,
            order
        );
    }
}

#[test]
fn the_merge_breaks_ties_by_run_order() {
    let (schema, batch) = floats();
    let keys = KeyEncoder::new(&schema, &[SortKey::asc(0).nulls_first(false)]).unwrap();
    let runs: Vec<_> = [
        batch.slice(0, 4).unwrap(),
        batch.slice(4, 3).unwrap(),
        batch,
    ]
    .into_iter()
    .map(|b| Arc::new(SortedBatch::new(b, &keys, None).unwrap()))
    .collect();
    let root = TreePool::new(&MemoryConfig::default());
    let handle = ConsumerHandle::register(root.child("q", None), "sort", None);
    let mut merger = Merger::new(schema, keys, runs, &[], &handle).unwrap();
    let mut out = Vec::new();
    while let Some(b) = merger.next(3).unwrap() {
        assert!(b.num_rows() <= 3);
        out.extend(ids(&b));
    }
    // -1.0, ±0.0 ×4, inf ×2, NaN ×4 (run 0 before run 1 before run 2), nulls.
    assert_eq!(out, [6, 6, 1, 2, 1, 2, 3, 3, 0, 5, 0, 5, 4, 4]);
    assert!(merger.next(3).unwrap().is_none());
}

/// A merged batch is built from the batches it uses only (not every
/// buffered one): rows from constant-weight batches keep a constant weight.
#[test]
fn a_merged_batch_reads_only_the_batches_it_uses() {
    let (schema, batch) = floats();
    let keys = KeyEncoder::new(&schema, &[SortKey::asc(2)]).unwrap();
    let column = Weights::Column(Int64Array::from(vec![4, 5, 6]));
    let runs: Vec<_> = [(0, Weights::Const(2)), (4, column)]
        .into_iter()
        .map(|(start, w)| {
            let b = batch.slice(start, 3).unwrap();
            let b = Batch::with_weights(b.data().clone(), w).unwrap();
            Arc::new(SortedBatch::new(b, &keys, None).unwrap())
        })
        .collect();
    let root = TreePool::new(&MemoryConfig::default());
    let handle = ConsumerHandle::register(root.child("q", None), "sort", None);
    let mut merger = Merger::new(schema, keys, runs, &[], &handle).unwrap();
    let first = merger.next(3).unwrap().unwrap();
    assert_eq!(
        (ids(&first), first.weights()),
        (vec![0, 1, 2], &Weights::Const(2))
    );
    let rest = merger.next(3).unwrap().unwrap();
    assert_eq!(ids(&rest), [4, 5, 6]);
}

#[test]
fn interleaving_keeps_weights() {
    let (schema, batch) = floats();
    let column = Weights::Column(Int64Array::from_iter_values(0..7));
    let a = Batch::with_weights(batch.data().clone(), Weights::Const(2)).unwrap();
    let b = Batch::with_weights(batch.data().clone(), column).unwrap();
    let both = interleave_batches(&schema, &[a.clone(), b], &[(1, 6), (0, 0), (1, 3)]).unwrap();
    assert_eq!(ids(&both), [6, 0, 3]);
    assert_eq!(
        both.weights(),
        &Weights::Column(Int64Array::from(vec![6, 2, 3]))
    );
    let same = interleave_batches(&schema, &[a.clone(), a], &[(1, 1), (0, 2)]).unwrap();
    assert_eq!(same.weights(), &Weights::Const(2));
}

/// A sort's spill writes (a driver's buffer, and the buffers combined into
/// the global state) run under the buffer's consumer's `spilling` guard, so
/// another driver's round that cannot spill waits for the rows they free.
#[tokio::test]
async fn a_spill_write_holds_the_spilling_guard() {
    let (schema, batch) = floats();
    let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
    let root = TreePool::new(&MemoryConfig::default());
    let query = QueryContext::new(
        QueryId(1),
        WorkloadClass::Batch,
        ExecConfig::default(),
        root.child("q", None),
    );
    let ctx = TaskContext::new(query, executor, SpillOwner::new(), OperatorId(0), "Sort");
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .join(format!("sort-unit-guard-{}", std::process::id()));
    let manager = SpillManager::open(&SpillConfig {
        dir: dir.clone(),
        ..SpillConfig::default()
    })
    .unwrap();
    let scope = manager.scope().unwrap();
    let consumer = Arc::clone(ctx.consumer().consumer());
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    scope.set_test_writer_hook(Arc::new({
        let seen = Arc::clone(&seen);
        move || seen.lock().unwrap().push(consumer.is_spilling())
    }));
    let sort = Sort::new(schema, &[SortKey::asc(2)], Some(scope)).unwrap();
    let global = Sink::global_state(&sort, &ctx).unwrap();
    let mut local = Sink::local_state(&sort, &ctx, &global).unwrap();
    sort.sink(batch.clone(), &mut local, &global).unwrap();
    assert!(sort.spill(&mut local, 1, &ctx).await.unwrap() > 0);
    sort.sink(batch, &mut local, &global).unwrap();
    sort.combine(local, &global).unwrap();
    let spilled = sort.spill_global(&global, 1, &ctx).await.unwrap();
    let writing = ctx.consumer().consumer().is_spilling();
    drop((global, sort, manager, ctx));
    let _ = std::fs::remove_dir_all(dir);
    assert!(spilled > 0);
    let seen = seen.lock().unwrap().clone();
    assert!(seen.len() >= 2 && seen.iter().all(|&s| s), "{seen:?}");
    assert!(!writing);
    assert_eq!(root.reserved(), 0);
}

/// The global spill (during `finalize`) of two combined drivers' buffers,
/// then the source's merge of the spilled runs: weights and run order
/// survive; a sort without a spill scope frees nothing.
#[tokio::test(start_paused = true)]
async fn spill_global_spills_the_combined_buffers() {
    let (schema, batch) = floats();
    let weights = Weights::Column(Int64Array::from_iter_values(10..17));
    let batch = Batch::with_weights(batch.data().clone(), weights).unwrap();
    let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
    let root = TreePool::new(&MemoryConfig::default());
    let config = ExecConfig {
        batch_size: 3,
        ..ExecConfig::default()
    };
    let query = QueryContext::new(
        QueryId(1),
        WorkloadClass::Batch,
        config,
        root.child("q", None),
    );
    let ctx = |op| {
        let owner = SpillOwner::new();
        TaskContext::new(
            Arc::clone(&query),
            Arc::clone(&executor),
            owner,
            OperatorId(op),
            "Sort",
        )
    };
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .join(format!("sort-unit-global-{}", std::process::id()));
    let manager = SpillManager::open(&SpillConfig {
        dir: dir.clone(),
        ..SpillConfig::default()
    })
    .unwrap();
    let keys = [SortKey::asc(2)];
    let unspillable = Sort::new(Arc::clone(&schema), &keys, None).unwrap();
    let sort = Sort::new(schema, &keys, Some(manager.scope().unwrap())).unwrap();
    let sink_ctx = ctx(0);
    let global = Sink::global_state(&sort, &sink_ctx).unwrap();
    for s in [&unspillable, &sort] {
        let mut local = Sink::local_state(s, &sink_ctx, &global).unwrap();
        assert_eq!(s.spill(&mut local, 1, &sink_ctx).await.unwrap(), 0);
        if std::ptr::eq(s, &sort) {
            for _ in 0..2 {
                let mut local = Sink::local_state(s, &sink_ctx, &global).unwrap();
                s.sink(batch.clone(), &mut local, &global).unwrap();
                s.combine(local, &global).unwrap();
            }
        }
    }
    assert_eq!(
        unspillable
            .spill_global(&global, 1, &sink_ctx)
            .await
            .unwrap(),
        0
    );
    assert!(sort.spill_global(&global, 1, &sink_ctx).await.unwrap() > 0);
    assert_eq!(sort.spill_global(&global, 1, &sink_ctx).await.unwrap(), 0);
    sort.finalize(&global, &sink_ctx).await.unwrap();
    assert_eq!(sort.metrics().runs_spilled, 2);

    let source_ctx = ctx(1).with_dependency(Arc::clone(&global));
    let source_global = Source::global_state(&sort, &source_ctx).unwrap();
    let mut local = Source::local_state(&sort, &source_ctx, &source_global).unwrap();
    let mut out = Vec::new();
    while let Some(b) = sort.get_data(&mut local, &source_global).await.unwrap() {
        assert!(b.num_rows() <= 3);
        out.push(b);
    }
    assert!(
        sort.get_data(&mut local, &source_global)
            .await
            .unwrap()
            .is_none()
    );
    // The final merge's run frames come out of its budget (three batch
    // sizes per run and an output batch; key rows may add a little), never
    // on top of it: topping the budget back up while the merger held its
    // frames reserved them twice (about 5 KB here instead of 2.7 KB).
    let batch_bytes = out.iter().map(|b| b.data().get_array_memory_size());
    let bound = 2 * 4 * batch_bytes.max().unwrap_or(0);
    assert!(source_ctx.consumer().consumer().peak() <= bound);
    let out = Batch::concat(&out[0].schema(), &out).unwrap();
    assert_eq!(ids(&out), [0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6]);
    let w: Vec<i64> = (10..17).flat_map(|w| [w, w]).collect();
    assert_eq!(out.weights(), &Weights::Column(Int64Array::from(w)));
    assert_eq!(sort.metrics().final_fan_in, 2);
    drop((local, source_global, source_ctx, global, sink_ctx));
    assert_eq!(manager.used_bytes(), 0);
    assert_eq!(root.reserved(), 0);
    drop(manager);
    let _ = std::fs::remove_dir_all(dir);
}

/// Buffers a driver combined while another driver still sorts input: the
/// live driver reports them with its own (the ended driver's signal offers
/// nothing, its hook ends with it) and its spill writes them out; finalize
/// then reads every row in order. A sort without a spill scope offers
/// nothing.
#[tokio::test(start_paused = true)]
async fn a_live_driver_reports_and_spills_the_combined_buffers() {
    let (schema, batch) = floats();
    let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
    let root = TreePool::new(&MemoryConfig::default());
    let config = ExecConfig {
        batch_size: 3,
        ..ExecConfig::default()
    };
    let query = QueryContext::new(
        QueryId(1),
        WorkloadClass::Batch,
        config,
        root.child("q", None),
    );
    let ctx = |op| {
        TaskContext::new(
            Arc::clone(&query),
            Arc::clone(&executor),
            SpillOwner::new(),
            OperatorId(op),
            "Sort",
        )
    };
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .join(format!("sort-unit-live-{}", std::process::id()));
    let manager = SpillManager::open(&SpillConfig {
        dir: dir.clone(),
        ..SpillConfig::default()
    })
    .unwrap();
    let keys = [SortKey::asc(2)];
    let unspillable = Sort::new(Arc::clone(&schema), &keys, None).unwrap();
    let sort = Sort::new(schema, &keys, Some(manager.scope().unwrap())).unwrap();
    let offered = |c: &TaskContext| c.consumer().signal().spillable_bytes();
    for s in [&unspillable, &sort] {
        let (a_ctx, b_ctx) = (ctx(0), ctx(0));
        let global = Sink::global_state(s, &a_ctx).unwrap();
        let mut a = Sink::local_state(s, &a_ctx, &global).unwrap();
        let mut b = Sink::local_state(s, &b_ctx, &global).unwrap();
        s.sink(batch.clone(), &mut a, &global).unwrap();
        s.combine(a, &global).unwrap();
        assert_eq!(offered(&a_ctx), 0, "the ended driver offers nothing");
        if std::ptr::eq(s, &unspillable) {
            assert_eq!(offered(&b_ctx), 0);
            assert_eq!(s.spill(&mut b, 1, &b_ctx).await.unwrap(), 0);
            continue;
        }
        let combined = offered(&b_ctx);
        assert!(combined > 0, "the live driver reports the combined buffer");
        assert_eq!(s.spill(&mut b, 1, &b_ctx).await.unwrap(), combined);
        assert_eq!(offered(&b_ctx), 0);
        assert_eq!(sort.metrics().runs_spilled, 1);
        s.sink(batch.clone(), &mut b, &global).unwrap();
        s.combine(b, &global).unwrap();
        s.finalize(&global, &b_ctx).await.unwrap();
        assert_eq!(sort.metrics().runs_spilled, 2);

        let source_ctx = ctx(1).with_dependency(Arc::clone(&global));
        let source_global = Source::global_state(s, &source_ctx).unwrap();
        let mut local = Source::local_state(s, &source_ctx, &source_global).unwrap();
        let mut out = Vec::new();
        while let Some(b) = s.get_data(&mut local, &source_global).await.unwrap() {
            out.push(b);
        }
        let out = Batch::concat(&out[0].schema(), &out).unwrap();
        assert_eq!(ids(&out), [0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6]);
        drop((local, source_global, source_ctx, global, a_ctx, b_ctx));
    }
    assert_eq!(manager.used_bytes(), 0);
    assert_eq!(root.reserved(), 0);
    drop(manager);
    let _ = std::fs::remove_dir_all(dir);
}

/// A spilled run of view columns is sized as written (compacted), not by the
/// input buffers its merged batches still share: sized by those, a merge of
/// 60M `lineitem` rows asked for 1.4 GB at fan-in 2 under a 1 GB limit.
#[tokio::test(start_paused = true)]
async fn a_spilled_run_of_views_is_sized_as_written() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("s", DataType::Utf8View, false),
    ]));
    let n = 200usize;
    let k = Int64Array::from_iter_values((0..n as i64).rev());
    let s = StringViewArray::from_iter_values((0..n).map(|i| format!("{i:0>1000}")));
    let whole = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(k), Arc::new(s)])
        .unwrap_or_else(|e| unreachable!("{e}"));
    let shared = whole.get_array_memory_size();
    let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
    let root = TreePool::new(&MemoryConfig::default());
    let config = ExecConfig {
        batch_size: 20,
        ..ExecConfig::default()
    };
    let query = QueryContext::new(
        QueryId(1),
        WorkloadClass::Batch,
        config,
        root.child("q", None),
    );
    let ctx = |op| {
        TaskContext::new(
            Arc::clone(&query),
            Arc::clone(&executor),
            SpillOwner::new(),
            OperatorId(op),
            "Sort",
        )
    };
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .join(format!("sort-unit-views-{}", std::process::id()));
    let manager = SpillManager::open(&SpillConfig {
        dir: dir.clone(),
        ..SpillConfig::default()
    })
    .unwrap();
    let sort = Sort::new(schema, &[SortKey::asc(0)], Some(manager.scope().unwrap())).unwrap();
    let sink_ctx = ctx(0);
    let global = Sink::global_state(&sort, &sink_ctx).unwrap();
    for half in [0, n / 2] {
        let mut local = Sink::local_state(&sort, &sink_ctx, &global).unwrap();
        for at in (half..half + n / 2).step_by(20) {
            sort.sink(Batch::new(whole.slice(at, 20)), &mut local, &global)
                .unwrap();
        }
        sort.combine(local, &global).unwrap();
    }
    assert!(sort.spill_global(&global, 1, &sink_ctx).await.unwrap() > 0);
    sort.finalize(&global, &sink_ctx).await.unwrap();
    assert!(sort.metrics().runs_spilled >= 1);

    let source_ctx = ctx(1).with_dependency(Arc::clone(&global));
    let source_global = Source::global_state(&sort, &source_ctx).unwrap();
    let mut local = Source::local_state(&sort, &source_ctx, &source_global).unwrap();
    let mut keys = Vec::new();
    while let Some(b) = sort.get_data(&mut local, &source_global).await.unwrap() {
        keys.extend(
            b.data()
                .column(0)
                .as_primitive::<Int64Type>()
                .values()
                .iter()
                .copied(),
        );
    }
    assert_eq!(keys, (0..n as i64).collect::<Vec<_>>());
    // About 20 KB a frame; sized by the shared buffers (over 200 KB) the
    // merge reserved three of those per run.
    let peak = source_ctx.consumer().consumer().peak();
    assert!(
        peak < shared,
        "merge peak {peak} B, shared buffers {shared} B"
    );
    drop((local, source_global, source_ctx, global, sink_ctx));
    assert_eq!(manager.used_bytes(), 0);
    assert_eq!(root.reserved(), 0);
    drop(manager);
    let _ = std::fs::remove_dir_all(dir);
}

/// Batches of views into shared buffers (an exchange's output) are kept as
/// compacted copies and charged by their rows: charged by the buffers, ten
/// slices of one page charged (and held) the page ten times, and a sort
/// under a limit spilled a run per batch (51K spill files on a partitioned
/// window over 60M `lineitem` rows at 1 GB).
/// A small slice of a large batch is copied down to its rows, values and
/// weights kept; a batch that is all its buffers hold is returned as is.
#[test]
fn owned_rows_copies_only_sparse_slices() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let n = 150_000i64;
    let k = Int64Array::from_iter((0..n).map(|i| (i % 7 != 3).then_some(i)));
    let whole = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(k)])
        .unwrap_or_else(|e| unreachable!("{e}"));
    let shared = whole.get_array_memory_size();
    let weights = Weights::Column(Int64Array::from_iter_values(1..=8_192));
    let slice = Batch::with_weights(whole.slice(1_000, 8_192), weights.clone())
        .unwrap_or_else(|e| unreachable!("{e}"));
    let owned = owned_rows(slice.clone()).unwrap_or_else(|e| unreachable!("{e}"));
    assert!(owned.data().get_array_memory_size() * 10 < shared);
    assert_eq!(owned.data(), slice.data());
    assert_eq!(owned.weights(), &weights);
    let full = Batch::new(whole.clone());
    let kept = owned_rows(full).unwrap_or_else(|e| unreachable!("{e}"));
    assert_eq!(
        kept.data().column(0).to_data().buffers()[0].as_ptr(),
        whole.column(0).to_data().buffers()[0].as_ptr()
    );
}

#[tokio::test(start_paused = true)]
async fn sunk_views_into_shared_buffers_are_charged_by_their_rows() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("s", DataType::Utf8View, false),
    ]));
    let n = 200usize;
    let k = Int64Array::from_iter_values((0..n as i64).rev());
    let s = StringViewArray::from_iter_values((0..n).map(|i| format!("{i:0>1000}")));
    let whole = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(k), Arc::new(s)])
        .unwrap_or_else(|e| unreachable!("{e}"));
    let shared = whole.get_array_memory_size();
    let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
    let root = TreePool::new(&MemoryConfig::default());
    let query = QueryContext::new(
        QueryId(1),
        WorkloadClass::Batch,
        ExecConfig::default(),
        root.child("q", None),
    );
    let ctx = TaskContext::new(
        Arc::clone(&query),
        executor,
        SpillOwner::new(),
        OperatorId(0),
        "Sort",
    );
    let sort = Sort::new(schema, &[SortKey::asc(0)], None).unwrap();
    let global = Sink::global_state(&sort, &ctx).unwrap();
    let mut local = Sink::local_state(&sort, &ctx, &global).unwrap();
    for at in (0..n).step_by(20) {
        let slice = Batch::new(whole.slice(at, 20));
        assert!(slice.data().get_array_memory_size() > shared / 2);
        sort.sink(slice, &mut local, &global).unwrap();
    }
    let held = ctx.consumer().consumer().peak();
    assert!(held < 2 * shared, "held {held} B, one page {shared} B");
    drop((local, global, ctx, query));
    assert_eq!(root.reserved(), 0);
}

/// Intermediate merges rewrite only as many runs as it takes to get down to
/// the fan-in: 16 runs at fan-in 8 merge 8, then 2 (10 runs rewritten, not
/// 16); 15 runs merge 8; a deep level merges full groups first.
#[test]
fn merge_groups_rewrite_no_more_than_needed() {
    use super::sort::group_size;
    let plan = |mut total: usize, fan_in: usize| {
        let mut groups = Vec::new();
        while total > fan_in {
            let g = group_size(total, fan_in);
            groups.push(g);
            total -= g - 1;
        }
        groups
    };
    assert_eq!(plan(16, 8), [8, 2]);
    assert_eq!(plan(15, 8), [8]);
    assert_eq!(plan(9, 8), [2]);
    assert_eq!(plan(3, 2), [2]);
    assert_eq!(plan(40, 4), [4; 12]);
}

/// A spill of a sorted result that fails (its spill directory is full)
/// fails the read: the reader gets the error, never a short result.
#[tokio::test(start_paused = true)]
async fn a_failed_spill_of_the_result_fails_the_read() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let batches: Vec<Batch> = (0..10_i64)
        .map(|b| {
            // Scattered values: the spilled rows do not compress away.
            let k = (b * 1000..(b + 1) * 1000).map(|i| (i * 2_654_435_761) % 1_000_003);
            let k: ArrayRef = Arc::new(Int64Array::from_iter_values(k));
            Batch::new(RecordBatch::try_new(Arc::clone(&schema), vec![k]).unwrap())
        })
        .collect();
    let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
    let root = TreePool::with_clock(
        &MemoryConfig {
            limit: Some(1 << 30),
            quantum: 1,
            ..MemoryConfig::default()
        },
        Arc::new(crate::executor::TokioClock),
    );
    let limit = 4 << 20;
    let config = ExecConfig {
        batch_size: 1000,
        ..ExecConfig::default()
    };
    let query = QueryContext::new(
        QueryId(1),
        WorkloadClass::Batch,
        config,
        root.child("q", Some(limit)),
    );
    let ctx = |op| {
        TaskContext::new(
            Arc::clone(&query),
            Arc::clone(&executor),
            SpillOwner::new(),
            OperatorId(op),
            "Sort",
        )
    };
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .join(format!("sort-unit-failed-{}", std::process::id()));
    let manager = SpillManager::open(&SpillConfig {
        dir: dir.clone(),
        max_bytes: 4096,
        ..SpillConfig::default()
    })
    .unwrap();
    let sort = Sort::new(schema, &[SortKey::asc(0)], Some(manager.scope().unwrap())).unwrap();
    let sink_ctx = ctx(0);
    let global = Sink::global_state(&sort, &sink_ctx).unwrap();
    let mut local = Sink::local_state(&sort, &sink_ctx, &global).unwrap();
    for b in batches {
        assert!(matches!(
            sort.sink(b, &mut local, &global).unwrap(),
            crate::operator::SinkStatus::NeedMoreInput
        ));
    }
    sort.combine(local, &global).unwrap();
    sort.finalize(&global, &sink_ctx).await.unwrap();
    assert_eq!(sort.metrics().runs_spilled, 0, "sorted in memory");

    let source_ctx = ctx(1).with_dependency(Arc::clone(&global));
    let source_global = Source::global_state(&sort, &source_ctx).unwrap();
    let mut local = Source::local_state(&sort, &source_ctx, &source_global).unwrap();
    let first = sort.get_data(&mut local, &source_global).await.unwrap();
    assert_eq!(first.map(|b| b.num_rows()), Some(1000));
    // Another consumer of the query needs the memory the result holds: the
    // result's spill is asked for and fails on the full directory.
    let pool = Arc::clone(query.pool());
    let want = pool.register("want", None);
    let reserved = pool.reserve(want, 3_400_000).await;
    let failed = query
        .error()
        .unwrap_or_else(|| unreachable!("the spill failed"));
    assert_ne!(failed.error_class(), ErrorClass::UnableToAcquireMemory);
    let read = sort.get_data(&mut local, &source_global).await;
    let e = read.err().unwrap_or_else(|| unreachable!("a short result"));
    assert_eq!(e.error_class(), failed.error_class(), "{e}");
    drop(reserved);
    pool.unregister(want);
    drop((local, source_global, source_ctx, global, sink_ctx));
    assert_eq!(manager.used_bytes(), 0);
    assert_eq!(root.reserved(), 0);
    drop(manager);
    let _ = std::fs::remove_dir_all(dir);
}

/// A second spill request that reaches a sorted result after its rest was
/// spilled, and before the reader took the run (a request made on stale
/// spillable bytes), frees nothing and leaves the run to the reader: every
/// row is read.
#[tokio::test(start_paused = true)]
async fn a_late_spill_request_leaves_the_spilled_run_to_the_reader() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let batches: Vec<Batch> = (0..10_i64)
        .map(|b| {
            // Scattered values: the spilled rows do not compress away.
            let k = (b * 1000..(b + 1) * 1000).map(|i| (i * 2_654_435_761) % 1_000_003);
            let k: ArrayRef = Arc::new(Int64Array::from_iter_values(k));
            Batch::new(RecordBatch::try_new(Arc::clone(&schema), vec![k]).unwrap())
        })
        .collect();
    let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
    let root = TreePool::with_clock(
        &MemoryConfig {
            limit: Some(1 << 30),
            quantum: 1,
            ..MemoryConfig::default()
        },
        Arc::new(crate::executor::TokioClock),
    );
    let limit = 4 << 20;
    let config = ExecConfig {
        batch_size: 1000,
        ..ExecConfig::default()
    };
    let query = QueryContext::new(
        QueryId(1),
        WorkloadClass::Batch,
        config,
        root.child("q", Some(limit)),
    );
    let ctx = |op| {
        TaskContext::new(
            Arc::clone(&query),
            Arc::clone(&executor),
            SpillOwner::new(),
            OperatorId(op),
            "Sort",
        )
    };
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .join(format!("sort-unit-late-{}", std::process::id()));
    let manager = SpillManager::open(&SpillConfig {
        dir: dir.clone(),
        ..SpillConfig::default()
    })
    .unwrap();
    let sort = Sort::new(schema, &[SortKey::asc(0)], Some(manager.scope().unwrap())).unwrap();
    let sink_ctx = ctx(0);
    let global = Sink::global_state(&sort, &sink_ctx).unwrap();
    let mut local = Sink::local_state(&sort, &sink_ctx, &global).unwrap();
    for b in batches {
        assert!(matches!(
            sort.sink(b, &mut local, &global).unwrap(),
            crate::operator::SinkStatus::NeedMoreInput
        ));
    }
    sort.combine(local, &global).unwrap();
    sort.finalize(&global, &sink_ctx).await.unwrap();
    assert_eq!(sort.metrics().runs_spilled, 0, "sorted in memory");

    let source_ctx = ctx(1).with_dependency(Arc::clone(&global));
    let source_global = Source::global_state(&sort, &source_ctx).unwrap();
    let mut local = Source::local_state(&sort, &source_ctx, &source_global).unwrap();
    let first = sort.get_data(&mut local, &source_global).await.unwrap();
    assert_eq!(first.map(|b| b.num_rows()), Some(1000));
    // Another consumer of the query needs the memory the result holds: the
    // rest of the merge is spilled.
    let pool = Arc::clone(query.pool());
    let want = pool.register("want", None);
    let reserved = pool.reserve(want, 3_400_000).await;
    assert!(reserved.is_ok(), "{reserved:?}");
    assert_eq!(sort.metrics().runs_spilled, 1);
    pool.release(want, 3_400_000);
    assert_eq!(
        super::sort::spill_result_again(&mut local).await.unwrap(),
        0
    );
    let mut keys = Vec::new();
    while let Some(b) = sort.get_data(&mut local, &source_global).await.unwrap() {
        let k = b
            .data()
            .column(0)
            .as_primitive::<arrow_array::types::Int64Type>();
        keys.extend(k.values().iter().copied());
    }
    assert_eq!(keys.len(), 9000, "every row after the first batch");
    assert!(keys.is_sorted());
    assert!(query.error().is_none());
    drop(reserved);
    pool.unregister(want);
    drop((local, source_global, source_ctx, global, sink_ctx));
    assert_eq!(manager.used_bytes(), 0);
    assert_eq!(root.reserved(), 0);
    drop(manager);
    let _ = std::fs::remove_dir_all(dir);
}

/// The merge budget covers the merger's per-source `slot`/`stamp` metadata,
/// not just the run frames and the output batch.
#[tokio::test(start_paused = true)]
async fn merge_budget_covers_per_source_metadata() {
    use super::budget::merge_budget;
    use super::merge::{SpillRun, metadata_bytes};

    assert_eq!(metadata_bytes(3), 3 * (8 + 4));

    let root = TreePool::new(&MemoryConfig::default());
    let handle = ConsumerHandle::register(root.child("q", None), "sort", None);
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .join(format!("sort-unit-merge-budget-{}", std::process::id()));
    let manager = SpillManager::open(&SpillConfig {
        dir: dir.clone(),
        ..SpillConfig::default()
    })
    .unwrap();
    let scope = manager.scope().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let k: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let batch = Batch::new(RecordBatch::try_new(Arc::clone(&schema), vec![k]).unwrap());
    let mut runs = Vec::new();
    for (max_batch_bytes, row_bytes) in [(1000usize, 10usize), (2000, 20), (1500, 15)] {
        let scratch = handle.reservation().for_spill_scratch();
        let mut writer = scope.writer(Arc::clone(&schema), scratch).unwrap();
        writer.write(&batch).unwrap();
        let file = writer.finish().unwrap();
        runs.push(SpillRun {
            file,
            max_batch_bytes,
            row_bytes,
            max_key_bytes: 0,
        });
    }
    let batch_rows = 100;
    let (budget, fan_in) = merge_budget(&runs, runs.len(), batch_rows, &handle, false, None)
        .await
        .unwrap();
    assert_eq!(fan_in, runs.len());
    let per_run = runs.iter().map(SpillRun::merge_bytes).max().unwrap();
    let row_bytes = runs.iter().map(|r| r.row_bytes).max().unwrap();
    let expected = per_run * fan_in + row_bytes * batch_rows + metadata_bytes(fan_in);
    assert_eq!(budget.size(), expected);
    drop((budget, runs, handle));
    assert_eq!(root.reserved(), 0);
    drop(manager);
    let _ = std::fs::remove_dir_all(dir);
}

/// A loser-tree merge measures each output's key rows from the rows it
/// picked, without encoding them again: the same size an encode of the
/// output gives, for fixed-width and string keys.
#[test]
fn a_tree_merge_measures_its_key_rows_as_an_encode_does() {
    use super::merge::RunSizes;

    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("k", DataType::Int64, false),
    ]));
    let keys = KeyEncoder::new(&schema, &[SortKey::asc(0), SortKey::desc(1)]).unwrap();
    let run = |offset: i64| {
        let s: ArrayRef = Arc::new(arrow_array::StringArray::from_iter((0..300i64).map(|i| {
            (i % 7 != 0)
                .then(|| format!("{:0>w$}", i + offset, w = usize::try_from(i % 90).unwrap()))
        })));
        let k: ArrayRef = Arc::new(Int64Array::from_iter_values(
            (0..300i64).map(|i| i * offset),
        ));
        let batch = Batch::new(RecordBatch::try_new(Arc::clone(&schema), vec![s, k]).unwrap());
        Arc::new(SortedBatch::new(batch, &keys, None).unwrap())
    };
    let root = TreePool::new(&MemoryConfig::default());
    let handle = ConsumerHandle::register(root.child("q", None), "sort", None);
    let mut merger = Merger::new(
        Arc::clone(&schema),
        Arc::clone(&keys),
        vec![run(1), run(3)],
        &[],
        &handle,
    )
    .unwrap();
    let mut outputs = 0;
    while let Some(batch) = merger.next(97).unwrap() {
        let mut picked = RunSizes::new(handle.reservation());
        picked.add(&merger, &batch).unwrap().unwrap();
        let mut encoded = RunSizes::new(handle.reservation());
        encoded.add_encoded(&keys, &batch).unwrap().unwrap();
        assert_eq!(picked.max_key_bytes(), encoded.max_key_bytes());
        assert_eq!(
            keys.encode(batch.data()).unwrap().size(),
            encoded.max_key_bytes()
        );
        outputs += 1;
    }
    assert_eq!(outputs, 7);
}

/// A run's merge budget covers its key rows where they encode larger than
/// the batch: an `i64` key is 8 bytes of data and 17 of key row. With only
/// the budget in the pool, the merge opens on it alone (it once took the
/// key rows' excess from the pool, and failed with `UNABLE_TO_ACQUIRE_MEMORY`
/// when another partition's sort held the rest).
#[tokio::test]
async fn a_merge_budget_covers_key_rows_larger_than_the_batch() {
    use super::budget::{lending, merge_need};
    use super::merge::{RunSizes, SpillRun};

    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let encoder = KeyEncoder::new(&schema, &[SortKey::desc(0)]).unwrap();
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .join(format!("sort-unit-narrow-keys-{}", std::process::id()));
    let manager = SpillManager::open(&SpillConfig {
        dir: dir.clone(),
        ..SpillConfig::default()
    })
    .unwrap();
    let scope = manager.scope().unwrap();
    let writing = TreePool::new(&MemoryConfig::default());
    let writer_handle = ConsumerHandle::register(writing.child("w", None), "write", None);
    let batch_rows = 4096;
    let runs: Vec<SpillRun> = (0..2i64)
        .map(|r| {
            let k: ArrayRef = Arc::new(Int64Array::from_iter_values(
                (0..batch_rows as i64).rev().map(|i| i * 2 + r),
            ));
            let batch = Batch::new(RecordBatch::try_new(Arc::clone(&schema), vec![k]).unwrap());
            let mut sizes = RunSizes::new(writer_handle.reservation());
            sizes.add_encoded(&encoder, &batch).unwrap().unwrap();
            let scratch = writer_handle.reservation().for_spill_scratch();
            let mut writer = scope.writer(Arc::clone(&schema), scratch).unwrap();
            writer.write(&batch).unwrap();
            sizes.run(writer.finish().unwrap())
        })
        .collect();
    let run = &runs[0];
    assert!(
        run.max_key_bytes > run.max_batch_bytes,
        "{} key bytes, {} batch bytes",
        run.max_key_bytes,
        run.max_batch_bytes
    );
    let need = merge_need(&runs, runs.len(), batch_rows, false);
    let root = TreePool::new(&MemoryConfig {
        limit: Some(4 * need),
        quantum: 1,
        ..MemoryConfig::default()
    });
    let query = root.child("q", None);
    // The other partition's sort holds the rest of the pool.
    let other = ConsumerHandle::register(Arc::clone(&query), "other sort", None);
    let mut held = other.reservation();
    let free = query.available().unwrap();
    held.try_grow(free - need).unwrap();
    let handle = ConsumerHandle::register(query, "sort", None);
    let mut budget = handle.reservation();
    budget.try_grow(need).unwrap();
    let open = async {
        Merger::new(
            Arc::clone(&schema),
            Arc::clone(&encoder),
            Vec::new(),
            &runs,
            &handle,
        )
    };
    let mut merger = lending(&mut budget, &handle, 0, open)
        .await
        .unwrap_or_else(|e| panic!("the merge took memory past its budget of {need}: {e}"));
    let mut rows = 0;
    while let Some(b) = merger.next(batch_rows).unwrap() {
        rows += b.num_rows();
    }
    assert_eq!(rows, 2 * batch_rows);
    drop((merger, budget, handle, held, other, runs, writer_handle));
    assert_eq!(root.reserved(), 0);
    drop(manager);
    let _ = std::fs::remove_dir_all(dir);
}

/// Two sorts of one query: while another sort's merge holds the pool (a
/// seat holding in the query's merge cohort), an intermediate merge budget
/// that does not fit even at fan-in 2 waits for it instead of failing, and
/// is granted at fan-in 2 once that merge ends (without a seat the full
/// arbitration aborts the query).
#[tokio::test(start_paused = true)]
async fn a_merge_budget_waits_for_another_sorts_merge() {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use krishiv_memory::SeatState;

    use super::budget::{MERGE_COHORT, merge_budget, merge_need};
    use super::merge::SpillRun;

    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .join(format!("sort-unit-merge-cohort-{}", std::process::id()));
    let manager = SpillManager::open(&SpillConfig {
        dir: dir.clone(),
        ..SpillConfig::default()
    })
    .unwrap();
    let scope = manager.scope().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let k: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let batch = Batch::new(RecordBatch::try_new(Arc::clone(&schema), vec![k]).unwrap());
    let unlimited = TreePool::new(&MemoryConfig::default());
    let writer_handle = ConsumerHandle::register(unlimited.child("w", None), "sort", None);
    let mut runs = Vec::new();
    for _ in 0..8 {
        let scratch = writer_handle.reservation().for_spill_scratch();
        let mut writer = scope.writer(Arc::clone(&schema), scratch).unwrap();
        writer.write(&batch).unwrap();
        runs.push(SpillRun {
            file: writer.finish().unwrap(),
            max_batch_bytes: 100_000,
            max_key_bytes: 0,
            row_bytes: 8,
        });
    }
    let batch_rows = 100;
    let need = merge_need(&runs, 2, batch_rows, true);
    // One fan-in-2 budget fits, two do not.
    let root = TreePool::new(&MemoryConfig {
        limit: Some(need + need / 2),
        ..MemoryConfig::default()
    });
    let q = root.child("q", None);
    let cohort = q.cohort(MERGE_COHORT).unwrap();
    let other = ConsumerHandle::register(Arc::clone(&q), "other sort", None);
    let mut other_budget = other.reservation();
    other_budget.try_grow(need).unwrap();
    let mut other_seat = cohort.join();
    other_seat.set(SeatState::Holding);

    let handle = ConsumerHandle::register(Arc::clone(&q), "sort", None);

    let mut seat = cohort.join();
    let waits = AtomicU64::new(0);
    let (budget, fan_in) = {
        let mut ask = Box::pin(merge_budget(
            &runs,
            runs.len(),
            batch_rows,
            &handle,
            true,
            Some((&mut seat, &waits)),
        ));
        let early = tokio::time::timeout(Duration::from_millis(200), ask.as_mut()).await;
        assert!(
            early.is_err(),
            "granted while the other merge held the pool"
        );
        // The other merge ends: its memory goes, then its seat goes idle.
        drop(other_budget);
        other_seat.set(SeatState::Idle);
        tokio::time::timeout(Duration::from_secs(10), ask)
            .await
            .unwrap()
            .unwrap()
    };
    assert_eq!((fan_in, budget.size()), (2, need));
    assert_eq!(seat.state(), SeatState::Holding);
    assert!(waits.load(Ordering::Relaxed) >= 1);
    assert!(q.check_aborted().is_ok());
    drop(budget);
    seat.set(SeatState::Idle);
    drop((handle, other));
    assert_eq!(root.reserved(), 0);
    drop((runs, writer_handle));
    drop(manager);
    let _ = std::fs::remove_dir_all(dir);
}

/// An intermediate merge the pool can't fund at full fan-in halves it
/// instead of aborting: to the largest fan-in above 2 that fits, else 2.
/// Without memory even for 2 runs, the merge fails.
#[tokio::test(start_paused = true)]
async fn merge_budget_falls_back_to_a_smaller_fan_in() {
    use super::budget::{merge_budget, merge_need};
    use super::merge::SpillRun;

    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .join(format!("sort-unit-merge-fallback-{}", std::process::id()));
    let manager = SpillManager::open(&SpillConfig {
        dir: dir.clone(),
        ..SpillConfig::default()
    })
    .unwrap();
    let scope = manager.scope().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let k: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let batch = Batch::new(RecordBatch::try_new(Arc::clone(&schema), vec![k]).unwrap());
    let unlimited = TreePool::new(&MemoryConfig::default());
    let writer_handle = ConsumerHandle::register(unlimited.child("w", None), "sort", None);
    let mut runs = Vec::new();
    for _ in 0..8 {
        let scratch = writer_handle.reservation().for_spill_scratch();
        let mut writer = scope.writer(Arc::clone(&schema), scratch).unwrap();
        writer.write(&batch).unwrap();
        runs.push(SpillRun {
            file: writer.finish().unwrap(),
            max_batch_bytes: 100_000,
            max_key_bytes: 0,
            row_bytes: 8,
        });
    }
    let batch_rows = 100;
    let need = |fan_in| merge_need(&runs, fan_in, batch_rows, true);
    assert!(need(2) < need(4) && need(4) < need(8));
    // (pool limit, the fan-in the merge takes; None: it fails)
    let cases = [
        (need(4).midpoint(need(8)), Some(4)),
        (need(2).midpoint(need(4)), Some(2)),
        (need(2) / 2, None),
    ];
    for (limit, want) in cases {
        let pool = TreePool::new(&MemoryConfig {
            limit: Some(limit),
            ..MemoryConfig::default()
        });
        let handle = ConsumerHandle::register(pool.child("q", None), "sort", None);
        let got = merge_budget(&runs, runs.len(), batch_rows, &handle, true, None).await;
        match (got, want) {
            (Ok((budget, fan_in)), Some(want)) => {
                assert_eq!(fan_in, want, "limit {limit}");
                assert_eq!(budget.size(), need(want), "limit {limit}");
            }
            (Err(_), None) => {}
            (got, want) => panic!(
                "limit {limit}: got {:?}, want fan-in {want:?}",
                got.map(|(_, f)| f)
            ),
        }
        drop(handle);
        assert_eq!(pool.reserved(), 0, "limit {limit}");
    }
    drop((runs, writer_handle));
    assert_eq!(unlimited.reserved(), 0);
    drop(manager);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn bucket_counts_follow_the_drivers() {
    use super::sort::bucket_bits;
    assert_eq!(bucket_bits(0), 0);
    assert_eq!(bucket_bits(1), 0);
    // At least eight buckets, four per driver, at most 4096.
    assert_eq!(bucket_bits(2), 3);
    assert_eq!(bucket_bits(4), 4);
    assert_eq!(bucket_bits(12), 6);
    assert_eq!(bucket_bits(5000), 12);
    assert_eq!(bucket_bits(usize::MAX), 12);
}

/// A merge of many slices of a bucketed sort sorts their rows instead of
/// running the loser tree, in the same stable order (ties by run, then
/// within a run); without memory for the sort it runs the tree. Without
/// hash buckets (one bucket) it always runs the tree: sorting all rows
/// again costs more than merging whole sorted batches.
#[test]
fn a_wide_bucket_merge_sorts_in_the_merge_order() {
    let (schema, batch) = floats();
    let keys = KeyEncoder::new(&schema, &[SortKey::asc(0).nulls_first(false)]).unwrap();
    let n = batch.num_rows();
    // 100 runs: rotations of the rows, so ties come from many runs.
    let rotations: Vec<Batch> = (0..100)
        .map(|i| {
            let rows: Vec<(usize, usize)> = (0..n).map(|r| (0, (r + i) % n)).collect();
            interleave_batches(&schema, std::slice::from_ref(&batch), &rows).unwrap()
        })
        .collect();
    let bucketing = Bucketing::new(Arc::clone(&keys), 1);
    let runs = |buckets: Option<&Bucketing>| -> Vec<Arc<SortedBatch>> {
        rotations
            .iter()
            .map(|b| Arc::new(SortedBatch::new(b.clone(), &keys, buckets).unwrap()))
            .collect()
    };
    let root = TreePool::new(&MemoryConfig::default());
    let handle = ConsumerHandle::register(root.child("q", None), "sort", None);
    let tight = TreePool::new(&MemoryConfig {
        limit: Some(1024),
        ..MemoryConfig::default()
    });
    let small = ConsumerHandle::register(tight.child("q", None), "sort", None);
    let drain = |mut m: Merger| {
        let mut out = Vec::new();
        while let Some(b) = m.next(37).unwrap() {
            out.extend(ids(&b));
        }
        out
    };
    let bucketed = runs(Some(&bucketing));
    let mut total = 0;
    for b in 0..bucketing.buckets() {
        let slices = bucketed
            .iter()
            .map(|s| (Arc::clone(s), s.bucket(b)))
            .collect();
        let tree = Merger::slices(Arc::clone(&schema), Arc::clone(&keys), slices, &[], &handle);
        let want = drain(tree.unwrap());
        total += want.len();
        let sorted = Merger::bucket(
            Arc::clone(&schema),
            Arc::clone(&keys),
            &bucketed,
            b,
            None,
            &handle,
        )
        .unwrap();
        assert_eq!(sorted.sorts_rows(), !want.is_empty(), "bucket {b}");
        assert_eq!(drain(sorted), want, "bucket {b}");
        // A pool too small for the keyed rows: the tree, same order.
        let fallback = Merger::bucket(
            Arc::clone(&schema),
            Arc::clone(&keys),
            &bucketed,
            b,
            None,
            &small,
        )
        .unwrap();
        assert!(!fallback.sorts_rows());
        assert_eq!(drain(fallback), want, "bucket {b}");
    }
    assert_eq!(total, 100 * n);
    // One bucket: the tree of `Merger::new`, never a sort of the rows.
    let plain = runs(None);
    let want = drain(
        Merger::new(
            Arc::clone(&schema),
            Arc::clone(&keys),
            plain.clone(),
            &[],
            &handle,
        )
        .unwrap(),
    );
    assert_eq!(want.len(), 100 * n);
    let merger = Merger::bucket(schema, keys, &plain, 0, None, &handle).unwrap();
    assert!(!merger.sorts_rows(), "an unbucketed merge runs the tree");
    assert_eq!(drain(merger), want);
}

/// `count` batches of `rows` rows of `key(batch, row)`.
#[expect(clippy::unwrap_used, reason = "test helper")]
fn int_batches(
    schema: &SchemaRef,
    count: i64,
    rows: i64,
    key: impl Fn(i64, i64) -> i64,
) -> Vec<Batch> {
    (0..count)
        .map(|b| {
            let k = (0..rows).map(|r| key(b, r));
            let k: ArrayRef = Arc::new(Int64Array::from_iter_values(k));
            Batch::new(RecordBatch::try_new(Arc::clone(schema), vec![k]).unwrap())
        })
        .collect()
}

fn int_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]))
}

fn scattered(b: i64, r: i64) -> i64 {
    (b * 1000 + r).wrapping_mul(2_654_435_761) % 1_000_003
}

/// `memory`'s parts between its splitters.
#[expect(clippy::unwrap_used, reason = "test helper")]
fn cut(memory: &[Slice], parts: usize) -> Vec<Vec<Slice>> {
    let splitters = merge_splitters(memory, parts).unwrap();
    let lows = std::iter::once(None).chain(splitters.iter().copied().map(Some));
    let highs = splitters.iter().copied().map(Some).chain([None]);
    lows.zip(highs)
        .map(|(lo, hi)| merge_part(memory, lo, hi).unwrap())
        .collect()
}

/// The parts' sorted rows, joined.
#[expect(clippy::unwrap_used, reason = "test helper")]
fn sort_all(parts: &[Vec<Slice>]) -> Vec<(u32, u32)> {
    parts
        .iter()
        .flat_map(|part| sort_slices(part, None).unwrap())
        .collect()
}

/// The merge's cuts keep every row once and in the tree's order, whatever the
/// number of parts: ties across many runs, NaN and NULL keys, runs of very
/// different lengths.
#[test]
fn parts_sorted_one_by_one_are_the_merge() {
    let (schema, batch) = floats();
    let keys = KeyEncoder::new(&schema, &[SortKey::asc(0).nulls_first(false)]).unwrap();
    let n = batch.num_rows();
    let rotations: Vec<Batch> = (0..100)
        .map(|i| {
            let rows: Vec<(usize, usize)> = (0..1 + i % n).map(|r| (0, (r + i) % n)).collect();
            interleave_batches(&schema, std::slice::from_ref(&batch), &rows).unwrap()
        })
        .collect();
    let root = TreePool::new(&MemoryConfig::default());
    let handle = ConsumerHandle::register(root.child("q", None), "sort", None);
    let runs: Vec<Arc<SortedBatch>> = rotations
        .iter()
        .map(|b| Arc::new(SortedBatch::new(b.clone(), &keys, None).unwrap()))
        .collect();
    let drain = |mut m: Merger| {
        let mut out = Vec::new();
        while let Some(b) = m.next(37).unwrap() {
            out.extend(ids(&b));
        }
        out
    };
    let want = drain(
        Merger::new(
            Arc::clone(&schema),
            Arc::clone(&keys),
            runs.clone(),
            &[],
            &handle,
        )
        .unwrap(),
    );
    let memory: Vec<Slice> = runs
        .iter()
        .map(|s| (Arc::clone(s), 0..s.order.len()))
        .collect();
    let rows: usize = memory.iter().map(|(_, r)| r.len()).sum();
    for parts in [1, 2, 3, 7, 16, rows, rows + 5] {
        let cut_parts = cut(&memory, parts);
        assert!(cut_parts.len() <= parts);
        assert!(cut_parts.iter().all(|part| part.len() == memory.len()));
        let order = sort_all(&cut_parts);
        let merger = Merger::from_order(
            Arc::clone(&schema),
            Arc::clone(&keys),
            &memory,
            order.clone(),
            (handle.reservation(), 0),
            1,
        );
        assert_eq!(drain(merger), want, "{parts} parts");
        // Gathered ahead, a few batches at a time: the same rows.
        let mut merger = Merger::from_order(
            Arc::clone(&schema),
            Arc::clone(&keys),
            &memory,
            order,
            (handle.reservation(), 0),
            parts.min(4),
        );
        let mut gathered = Vec::new();
        loop {
            let batches: Vec<Batch> = merger
                .gather_jobs(37)
                .iter()
                .map(|j| j.run().unwrap())
                .collect();
            merger.gathered(batches);
            let Some(batch) = merger.next(37).unwrap() else {
                break;
            };
            assert!(batch.num_rows() <= 37);
            gathered.extend(ids(&batch));
        }
        assert_eq!(gathered, want, "{parts} parts, gathered ahead");
        // A caller wanting fewer rows than were gathered ahead, as a spill
        // does: no batch over its size, and the same rows.
        let mut merger = Merger::from_order(
            Arc::clone(&schema),
            Arc::clone(&keys),
            &memory,
            sort_all(&cut_parts),
            (handle.reservation(), 0),
            parts.min(4),
        );
        let batches: Vec<Batch> = merger
            .gather_jobs(37)
            .iter()
            .map(|j| j.run().unwrap())
            .collect();
        merger.gathered(batches);
        let mut smaller = Vec::new();
        while let Some(batch) = merger.next(5).unwrap() {
            assert!(batch.num_rows() <= 5);
            smaller.extend(ids(&batch));
        }
        assert_eq!(smaller, want, "{parts} parts, smaller batches");
    }
}

/// Equal keys do not pile up in one part, since the merge's order is total.
#[test]
fn equal_keys_spread_over_the_parts() {
    let schema = int_schema();
    let keys = KeyEncoder::new(&schema, &[SortKey::asc(0)]).unwrap();
    let memory: Vec<Slice> = int_batches(&schema, 100, 100, |_, _| 7)
        .into_iter()
        .map(|b| {
            let s = Arc::new(SortedBatch::new(b, &keys, None).unwrap());
            let all = 0..s.order.len();
            (s, all)
        })
        .collect();
    let cut = cut(&memory, 4);
    assert_eq!(cut.len(), 4);
    for part in &cut {
        let rows: usize = part.iter().map(|(_, r)| r.len()).sum();
        assert!((2000..=3000).contains(&rows), "{rows} rows in a part");
    }
}

#[test]
fn part_sorts_stay_small_enough_to_cancel() {
    assert_eq!(sort_parts(1 << 16, 8), 8);
    assert_eq!(sort_parts(8 << 20, 8), 8);
    assert_eq!(sort_parts((8 << 20) + 1, 8), 9);
    assert_eq!(sort_parts(60_000_000, 12), 58);
}

#[test]
fn a_parallel_merge_needs_slices_rows_threads_and_memory() {
    let schema = int_schema();
    let keys = KeyEncoder::new(&schema, &[SortKey::asc(0)]).unwrap();
    let runs = |count, rows, buckets: Option<&Bucketing>| -> Vec<Arc<SortedBatch>> {
        int_batches(&schema, count, rows, scattered)
            .into_iter()
            .map(|b| Arc::new(SortedBatch::new(b, &keys, buckets).unwrap()))
            .collect()
    };
    let root = TreePool::new(&MemoryConfig::default());
    let handle = ConsumerHandle::register(root.child("q", None), "sort", None);
    let wide = runs(65, 1000, None);
    let m = parallel_merge(&wide, 8, 1000, &handle).unwrap();
    assert_eq!((m.memory.len(), m.parts), (65, 3), "rows bound the parts");
    assert_eq!(m.ready_bytes, 8 * 1000 * 3);
    assert!(m.scratch.size() > m.ready_bytes);
    drop(m);
    assert_eq!(parallel_merge(&wide, 2, 1000, &handle).unwrap().parts, 2);
    assert!(
        parallel_merge(&wide, 1, 1000, &handle).is_none(),
        "one thread"
    );
    let few_slices = runs(64, 1000, None);
    assert!(parallel_merge(&few_slices, 8, 1000, &handle).is_none());
    let few_rows = runs(65, 100, None);
    assert!(parallel_merge(&few_rows, 8, 1000, &handle).is_none());
    let bucketing = Bucketing::new(Arc::clone(&keys), 1);
    let bucketed = runs(65, 1000, Some(&bucketing));
    assert!(parallel_merge(&bucketed, 8, 1000, &handle).is_none());
    let tight = TreePool::new(&MemoryConfig {
        limit: Some(1024),
        ..MemoryConfig::default()
    });
    let small = ConsumerHandle::register(tight.child("q", None), "sort", None);
    assert!(
        parallel_merge(&wide, 8, 1000, &small).is_none(),
        "the tree instead"
    );
}

/// A sort's source over a wide in-memory result on two threads, with what it
/// needs to stay alive: the keys it reads, with the rest of the merge spilled
/// after the first batch if `spill_after_first`.
#[expect(clippy::unwrap_used, reason = "test helper")]
async fn read_wide_result(spill_after_first: bool) -> Vec<i64> {
    let schema = int_schema();
    let batches = int_batches(&schema, 100, 400, scattered);
    let executor: Arc<dyn Executor> = TokioExecutor::deterministic(2).unwrap();
    let root = TreePool::with_clock(
        &MemoryConfig {
            limit: Some(1 << 30),
            quantum: 1,
            ..MemoryConfig::default()
        },
        Arc::new(crate::executor::TokioClock),
    );
    let config = ExecConfig {
        batch_size: 1000,
        ..ExecConfig::default()
    };
    let query = QueryContext::new(
        QueryId(1),
        WorkloadClass::Batch,
        config,
        root.child("q", None),
    );
    let ctx = |op| {
        TaskContext::new(
            Arc::clone(&query),
            Arc::clone(&executor),
            SpillOwner::new(),
            OperatorId(op),
            "Sort",
        )
    };
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .join(format!(
            "sort-unit-parallel-{}-{spill_after_first}",
            std::process::id()
        ));
    let manager = SpillManager::open(&SpillConfig {
        dir: dir.clone(),
        ..SpillConfig::default()
    })
    .unwrap();
    let sort = Sort::new(schema, &[SortKey::asc(0)], Some(manager.scope().unwrap())).unwrap();
    let sink_ctx = ctx(0);
    let global = Sink::global_state(&sort, &sink_ctx).unwrap();
    let mut local = Sink::local_state(&sort, &sink_ctx, &global).unwrap();
    for b in batches {
        sort.sink(b, &mut local, &global).unwrap();
    }
    sort.combine(local, &global).unwrap();
    sort.finalize(&global, &sink_ctx).await.unwrap();
    let source_ctx = ctx(1).with_dependency(Arc::clone(&global));
    let source_global = Source::global_state(&sort, &source_ctx).unwrap();
    let mut local = Source::local_state(&sort, &source_ctx, &source_global).unwrap();
    let mut keys = Vec::new();
    while let Some(b) = sort.get_data(&mut local, &source_global).await.unwrap() {
        let k = b
            .data()
            .column(0)
            .as_primitive::<arrow_array::types::Int64Type>();
        assert!(b.num_rows() <= 1000);
        let first = keys.is_empty();
        keys.extend(k.values().iter().copied());
        if first && spill_after_first {
            assert!(super::sort::spill_result_again(&mut local).await.unwrap() > 0);
            assert_eq!(sort.metrics().runs_spilled, 1);
        }
    }
    assert!(query.error().is_none());
    drop((local, source_global, source_ctx, global, sink_ctx));
    assert_eq!(manager.used_bytes(), 0);
    assert_eq!(root.reserved(), 0, "the merge's memory went back");
    drop(manager);
    let _ = std::fs::remove_dir_all(dir);
    keys
}

#[tokio::test(start_paused = true)]
async fn a_wide_result_reads_in_order_through_the_parallel_merge() {
    let mut want: Vec<i64> = (0..100)
        .flat_map(|b| (0..400).map(move |r| scattered(b, r)))
        .collect();
    want.sort_unstable();
    assert_eq!(read_wide_result(false).await, want);
    // The rest of the merge spilled after the first batch reads the same.
    assert_eq!(read_wide_result(true).await, want);
}

/// A cancelled parallel merge fails the read, and every later read: never a
/// short result.
#[tokio::test(start_paused = true)]
async fn a_cancelled_parallel_merge_fails_the_read() {
    let schema = int_schema();
    let executor: Arc<dyn Executor> = TokioExecutor::deterministic(2).unwrap();
    let root = TreePool::with_clock(
        &MemoryConfig::default(),
        Arc::new(crate::executor::TokioClock),
    );
    let query = QueryContext::new(
        QueryId(1),
        WorkloadClass::Batch,
        ExecConfig::default(),
        root.child("q", None),
    );
    let ctx = |op| {
        TaskContext::new(
            Arc::clone(&query),
            Arc::clone(&executor),
            SpillOwner::new(),
            OperatorId(op),
            "Sort",
        )
    };
    let sort = Sort::new(Arc::clone(&schema), &[SortKey::asc(0)], None).unwrap();
    let sink_ctx = ctx(0);
    let global = Sink::global_state(&sort, &sink_ctx).unwrap();
    let mut local = Sink::local_state(&sort, &sink_ctx, &global).unwrap();
    for b in int_batches(&schema, 100, 400, scattered) {
        sort.sink(b, &mut local, &global).unwrap();
    }
    sort.combine(local, &global).unwrap();
    sort.finalize(&global, &sink_ctx).await.unwrap();
    let source_ctx = ctx(1).with_dependency(Arc::clone(&global));
    let source_global = Source::global_state(&sort, &source_ctx).unwrap();
    let mut local = Source::local_state(&sort, &source_ctx, &source_global).unwrap();
    query.cancel();
    assert!(sort.get_data(&mut local, &source_global).await.is_err());
    let mut again = Source::local_state(&sort, &source_ctx, &source_global).unwrap();
    assert!(sort.get_data(&mut again, &source_global).await.is_err());
    drop((local, again, source_global, source_ctx, global, sink_ctx));
    assert_eq!(root.reserved(), 0);
}

/// Rows sharing leading bytes order the same with those bytes skipped, also
/// when their keys are longer than the prefix and differ only past it.
#[test]
fn a_part_with_a_shared_prefix_sorts_past_it() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
        Field::new("c", DataType::Int64, false),
    ]));
    let keys = KeyEncoder::new(
        &schema,
        &[SortKey::asc(0), SortKey::asc(1), SortKey::asc(2)],
    )
    .unwrap();
    let memory: Vec<Slice> = (0..5_i64)
        .map(|b| {
            let col = |f: &dyn Fn(i64) -> i64| -> ArrayRef {
                Arc::new(Int64Array::from_iter_values(
                    (0..200).map(|r| f(b * 200 + r)),
                ))
            };
            let columns = vec![col(&|_| 42), col(&|i| i % 3), col(&|i| 1000 - i)];
            let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
            let s = Arc::new(SortedBatch::new(Batch::new(batch), &keys, None).unwrap());
            let all = 0..s.order.len();
            (s, all)
        })
        .collect();
    let order = sort_slices(&memory, None).unwrap();
    assert_eq!(order.len(), 1000);
    let row = |&(s, r): &(u32, u32)| memory[s as usize].0.rows.row(r as usize);
    assert!(order.windows(2).all(|w| row(&w[0]) <= row(&w[1])));
}

/// Slices of very different lengths, some empty, with many equal keys: the
/// merge gives the order of a sort by `(key, slice, row)`, whichever run of a
/// pair is the shorter.
#[test]
fn merging_the_slices_gives_the_order_of_sorting_them() {
    let schema = int_schema();
    let keys = KeyEncoder::new(&schema, &[SortKey::asc(0)]).unwrap();
    for (sizes, distinct) in [
        (vec![1000, 1, 1, 1, 1], 7),
        (vec![1, 1, 1, 1, 1000], 7),
        (vec![300, 0, 5, 0, 700, 40, 40, 0], 13),
        (vec![64; 33], 1000),
        (vec![10; 3], 1),
    ] {
        let memory: Vec<Slice> = sizes
            .iter()
            .enumerate()
            .map(|(b, &rows)| {
                let at = move |r: i64| (r * 31 + b as i64 * 17) % distinct;
                let column: ArrayRef = Arc::new(Int64Array::from_iter_values((0..rows).map(at)));
                let batch = RecordBatch::try_new(Arc::clone(&schema), vec![column]).unwrap();
                let s = Arc::new(SortedBatch::new(Batch::new(batch), &keys, None).unwrap());
                let all = 0..s.order.len();
                (s, all)
            })
            .collect();
        let mut want: Vec<(u32, u32)> = memory
            .iter()
            .zip(0_u32..)
            .flat_map(|((s, _), i)| (0_u32..).take(s.order.len()).map(move |r| (i, r)))
            .collect();
        want.sort_unstable_by(|&a, &b| {
            let row = |(s, r): (u32, u32)| memory[s as usize].0.rows.row(r as usize);
            row(a).cmp(&row(b)).then(a.cmp(&b))
        });
        assert_eq!(sort_slices(&memory, None).unwrap(), want, "{sizes:?}");
    }
}

#[test]
fn the_shared_prefix_of_nothing_sorts_nothing() {
    let schema = int_schema();
    let keys = KeyEncoder::new(&schema, &[SortKey::asc(0)]).unwrap();
    let batch = int_batches(&schema, 1, 10, scattered).remove(0);
    let s = Arc::new(SortedBatch::new(batch, &keys, None).unwrap());
    assert!(sort_slices(&[(s, 3..3)], None).unwrap().is_empty());
    assert!(sort_slices(&[], None).unwrap().is_empty());
}

/// Strings of different lengths, sharing a long prefix and, in places, being
/// each other's prefixes: the parts' sorts order them like the tree.
#[test]
fn string_keys_past_a_shared_prefix_order_like_the_tree() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("unused", DataType::Int32, false),
        Field::new("id", DataType::Int32, false),
    ]));
    let keys = KeyEncoder::new(&schema, &[SortKey::asc(0)]).unwrap();
    let text = |i: i32| match i % 7 {
        0 => None,
        n => Some(format!(
            "a-long-shared-prefix-{}",
            "x".repeat(usize::try_from(i % 40 * n).unwrap())
        )),
    };
    let runs: Vec<Arc<SortedBatch>> = (0..70)
        .map(|b| {
            let ids = (0..50).map(|r| b * 50 + r);
            let s: ArrayRef = Arc::new(arrow_array::StringArray::from_iter(ids.clone().map(text)));
            let unused: ArrayRef = Arc::new(Int32Array::from_iter_values(ids.clone()));
            let id: ArrayRef = Arc::new(Int32Array::from_iter_values(ids));
            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![s, unused, id]).unwrap();
            Arc::new(SortedBatch::new(Batch::new(batch), &keys, None).unwrap())
        })
        .collect();
    let root = TreePool::new(&MemoryConfig::default());
    let handle = ConsumerHandle::register(root.child("q", None), "sort", None);
    let mut tree = Merger::new(
        Arc::clone(&schema),
        Arc::clone(&keys),
        runs.clone(),
        &[],
        &handle,
    )
    .unwrap();
    let mut want = Vec::new();
    while let Some(b) = tree.next(100).unwrap() {
        want.extend(ids(&b));
    }
    let memory: Vec<Slice> = runs
        .iter()
        .map(|s| (Arc::clone(s), 0..s.order.len()))
        .collect();
    let order = sort_all(&cut(&memory, 5));
    let mut merger = Merger::from_order(schema, keys, &memory, order, (handle.reservation(), 0), 1);
    let mut got = Vec::new();
    while let Some(b) = merger.next(100).unwrap() {
        got.extend(ids(&b));
    }
    assert_eq!(got, want);
}

/// A source whose one batch is preceded by `wait` of work on the blocking
/// pool, run through [`super::counted`] as the sort source runs its merge.
struct PoolWorkSource {
    wait: std::time::Duration,
}

struct PoolWorkLocal {
    query: Arc<QueryContext>,
    executor: Arc<dyn Executor>,
    ran: Arc<std::sync::atomic::AtomicU64>,
    done: bool,
}

impl Source for PoolWorkSource {
    fn schema(&self) -> SchemaRef {
        int_schema()
    }

    fn global_state(&self, _ctx: &TaskContext) -> crate::Result<crate::operator::GlobalState> {
        Ok(Arc::new(()))
    }

    fn max_parallelism(&self, _global: &crate::operator::GlobalState) -> usize {
        1
    }

    fn local_state(
        &self,
        ctx: &TaskContext,
        _global: &crate::operator::GlobalState,
    ) -> crate::Result<crate::operator::LocalState> {
        Ok(Box::new(PoolWorkLocal {
            query: Arc::clone(ctx.query()),
            executor: Arc::clone(ctx.executor()),
            ran: ctx.blocking_counter(),
            done: false,
        }))
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut crate::operator::LocalState,
        _global: &'a crate::operator::GlobalState,
    ) -> futures::future::BoxFuture<'a, crate::Result<Option<Batch>>> {
        let wait = self.wait;
        Box::pin(async move {
            let l = local
                .downcast_mut::<PoolWorkLocal>()
                .unwrap_or_else(|| unreachable!("a PoolWork local"));
            if std::mem::replace(&mut l.done, true) {
                return Ok(None);
            }
            super::counted(&l.query, &l.executor, &l.ran, move || {
                std::thread::sleep(wait);
                Ok(())
            })
            .await?;
            let k: ArrayRef = Arc::new(Int64Array::from_iter_values(0..10));
            Ok(Some(Batch::new(
                RecordBatch::try_new(int_schema(), vec![k]).unwrap_or_else(|e| unreachable!("{e}")),
            )))
        })
    }
}

fn real_executor() -> Arc<dyn Executor> {
    TokioExecutor::new(&crate::ExecutorConfig {
        compute_threads: 1,
        io_threads: 1,
        blocking_threads: 1,
        io_blocking_threads: 1,
        release_when_idle: false,
    })
    .unwrap_or_else(|e| unreachable!("{e}"))
}

/// Work a source runs on the blocking pool (a sort source's merge) is the
/// source's compute time, though its driver's `get_data` was pending
/// meanwhile; before, it was reported as time blocked on I/O.
#[tokio::test]
async fn a_sources_blocking_pool_work_is_compute_time() {
    use futures::StreamExt;
    let executor = real_executor();
    let runner = crate::QueryRunner::new(Arc::clone(&executor));
    let root = TreePool::new(&MemoryConfig::default());
    let query = QueryContext::new(
        QueryId(1),
        WorkloadClass::Batch,
        ExecConfig::default(),
        root.child("q", None),
    );
    let wait = std::time::Duration::from_millis(300);
    let plan = Arc::new(crate::testing::Scan(Arc::new(PoolWorkSource { wait })));
    let mut out = runner.execute(plan, Arc::clone(&query)).await.unwrap();
    let mut rows = 0;
    while let Some(b) = out.next().await {
        rows += b.unwrap().num_rows();
    }
    drop(out);
    query.finished().await;
    assert_eq!(rows, 10);
    let metrics = query.metrics();
    let m = &metrics
        .operators
        .values()
        .find(|e| e.name.ends_with("PoolWorkSource"))
        .unwrap()
        .metrics;
    assert!(m.compute_time >= wait, "{m:?}");
    assert!(m.blocked_on_io < wait, "{m:?}");
}

/// A sort source reading an in-memory result runs its bucket's open, merge
/// and gather on the blocking pool through its own context's counter, so
/// the driver counts that work as the sort's compute.
#[tokio::test]
async fn a_sort_sources_merge_counts_on_its_context() {
    let executor = real_executor();
    let root = TreePool::new(&MemoryConfig::default());
    let query = QueryContext::new(
        QueryId(1),
        WorkloadClass::Batch,
        ExecConfig {
            batch_size: 1000,
            ..ExecConfig::default()
        },
        root.child("q", None),
    );
    let ctx = |op| {
        TaskContext::new(
            Arc::clone(&query),
            Arc::clone(&executor),
            SpillOwner::new(),
            OperatorId(op),
            "Sort",
        )
    };
    let sort = Sort::new(int_schema(), &[SortKey::asc(0)], None).unwrap();
    let sink_ctx = ctx(0);
    let global = Sink::global_state(&sort, &sink_ctx).unwrap();
    let mut local = Sink::local_state(&sort, &sink_ctx, &global).unwrap();
    for b in 0..20_i64 {
        let k = (b * 1000..(b + 1) * 1000).map(|i| (i * 2_654_435_761) % 1_000_003);
        let k: ArrayRef = Arc::new(Int64Array::from_iter_values(k));
        let batch = Batch::new(RecordBatch::try_new(int_schema(), vec![k]).unwrap());
        assert!(matches!(
            sort.sink(batch, &mut local, &global).unwrap(),
            crate::operator::SinkStatus::NeedMoreInput
        ));
    }
    sort.combine(local, &global).unwrap();
    sort.finalize(&global, &sink_ctx).await.unwrap();

    let source_ctx = ctx(1).with_dependency(Arc::clone(&global));
    let source_global = Source::global_state(&sort, &source_ctx).unwrap();
    let mut local = Source::local_state(&sort, &source_ctx, &source_global).unwrap();
    let mut rows = 0;
    while let Some(b) = sort.get_data(&mut local, &source_global).await.unwrap() {
        rows += b.num_rows();
    }
    assert_eq!(rows, 20_000);
    assert!(
        source_ctx.blocking_time() > std::time::Duration::ZERO,
        "the merge ran off the source's counter"
    );
    drop((local, source_global, source_ctx, global, sink_ctx));
    assert_eq!(root.reserved(), 0);
}
