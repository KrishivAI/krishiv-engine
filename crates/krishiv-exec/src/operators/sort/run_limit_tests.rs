// SPDX-License-Identifier: Apache-2.0
//! [`RunLimit`] against a direct ranking of the merged rows, over key types
//! with fixed and variable widths.
#![expect(
    clippy::disallowed_methods,
    reason = "test-only runtime plumbing; never runs on a compute worker"
)]

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray, Float64Array,
    Int8Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{Field, Schema, SchemaRef};
use krishiv_memory::{
    ConsumerHandle, MemoryConfig, MemoryPool, SpillConfig, SpillManager, SpillOwner, TreePool,
};
use krishiv_types::batch::{Batch, Weights};

use super::super::keys::{KeyEncoder, SortKey};
use super::super::merge::{Merger, Slice, SortedBatch, interleave_batches, sort_slices, write_run};
use super::super::sort::Sort;
use super::*;
use crate::context::{ExecConfig, OperatorId, QueryContext, QueryId, TaskContext};
use crate::executor::{Executor, TokioExecutor, WorkloadClass};
use crate::operator::{Sink, Source};

const ROWS: usize = 3_000;

/// A partition's rows so far, its last rank and the last row's ordering.
type Group = (u64, u64, Option<Vec<u8>>);

fn schema_of(columns: &[ArrayRef]) -> SchemaRef {
    Arc::new(Schema::new(
        columns
            .iter()
            .enumerate()
            .map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), true))
            .collect::<Vec<_>>(),
    ))
}

/// Small numbers, the same in every run and independent between columns
/// (SplitMix64).
fn draw(i: usize, column: usize, below: usize) -> usize {
    let x = (i as u64 * 8 + column as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    let x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    usize::try_from((x ^ (x >> 31)) % below as u64).unwrap()
}

/// The rows `sort_slices` keeps, checked against ranking every merged row by
/// its own partition's and ordering's encoding. Returns rows in and out.
fn check(columns: Vec<ArrayRef>, plan: &GroupLimitPlan, split: usize) -> (usize, usize) {
    let schema = schema_of(&columns);
    let data = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    let mut keys = plan.partition_keys();
    keys.extend(plan.order_by.iter().copied());
    let encoder = KeyEncoder::new(&schema, &keys).unwrap();
    let memory: Vec<Slice> = (0..data.num_rows())
        .step_by(split)
        .map(|at| {
            let part = data.slice(at, split.min(data.num_rows() - at));
            let sorted = SortedBatch::new(Batch::new(part), &encoder, None).unwrap();
            let all = 0..sorted.order.len();
            (Arc::new(sorted), all)
        })
        .collect();
    let limit = RunLimit::new(&schema, plan).unwrap();
    let all = sort_slices(&memory, None).unwrap();
    let got = sort_slices(&memory, Some(&limit)).unwrap();

    let owned = |keys: &[SortKey]| {
        KeyEncoder::new(&schema, keys)
            .unwrap()
            .encode(&data)
            .unwrap()
    };
    let (partitions, orderings) = (owned(&plan.partition_keys()), owned(&plan.order_by));
    let mut groups: HashMap<Vec<u8>, Group> = HashMap::new();
    let want: Vec<(u32, u32)> = all
        .iter()
        .copied()
        .filter(|&(s, r)| {
            let at = s as usize * split + r as usize;
            let group = groups
                .entry(partitions.row(at).data().to_vec())
                .or_default();
            let order = orderings.row(at).data().to_vec();
            group.0 += 1;
            let new_peer = group.2.as_ref() != Some(&order);
            match plan.function {
                RankLike::RowNumber => group.1 = group.0,
                RankLike::Rank if new_peer => group.1 = group.0,
                RankLike::DenseRank if new_peer => group.1 += 1,
                _ => {}
            }
            group.2 = Some(order);
            group.1 <= plan.limit
        })
        .collect();
    assert_eq!(got, want, "{plan:?}");

    // The loser tree, which merges these unbucketed batches, keeps the same.
    let batches: Vec<_> = memory.iter().map(|(s, _)| Arc::clone(s)).collect();
    let pool = TreePool::new(&MemoryConfig::default());
    let handle = ConsumerHandle::register(pool.child("q", None), "sort", None);
    let mut tree = Merger::bucket(
        Arc::clone(&schema),
        encoder,
        &batches,
        0,
        Some(&limit),
        &handle,
    )
    .unwrap();
    assert!(!tree.sorts_rows());
    let mut merged = Vec::new();
    while let Some(b) = tree.next(37).unwrap() {
        assert!(b.num_rows() <= 37);
        merged.push(b.data().clone());
    }
    assert_eq!(tree.limited(), (all.len(), all.len() - got.len()));
    let merged = arrow_select::concat::concat_batches(&schema, &merged).unwrap();
    let sources: Vec<Batch> = memory.iter().map(|(s, _)| s.batch.clone()).collect();
    let rows: Vec<_> = got.iter().map(|&(s, r)| (s as usize, r as usize)).collect();
    let kept = interleave_batches(&schema, &sources, &rows).unwrap();
    assert_eq!(&merged, kept.data(), "{plan:?}");
    (all.len(), got.len())
}

fn plans(partition_by: &[usize], order_by: &[SortKey]) -> Vec<GroupLimitPlan> {
    let mut out = Vec::new();
    for function in [RankLike::RowNumber, RankLike::Rank, RankLike::DenseRank] {
        for limit in [1, 3] {
            out.push(GroupLimitPlan {
                partition_by: partition_by.to_vec(),
                order_by: order_by.to_vec(),
                function,
                limit,
            });
        }
    }
    out
}

fn ints(column: usize, below: usize) -> ArrayRef {
    Arc::new(Int64Array::from_iter((0..ROWS).map(|i| {
        let v = draw(i, column, below);
        (v != 0).then(|| i64::try_from(v).unwrap() - 2)
    })))
}

/// Strings of which some are the start of others, at the encoding's block
/// edges too, with zero bytes, empty ones and NULLs.
fn strings(column: usize) -> ArrayRef {
    let lengths = [0, 1, 7, 8, 9, 31, 32, 33, 64, 65];
    Arc::new(StringArray::from_iter((0..ROWS).map(|i| {
        let v = draw(i, column, 3 * lengths.len() + 1);
        let len = *lengths.get(v / 3)?;
        Some(["a", "\0", "b"][v % 3].repeat(len))
    })))
}

/// Strings without NULLs that start with the same `shared` bytes.
fn prefixed(column: usize, shared: usize) -> ArrayRef {
    Arc::new(StringArray::from_iter_values((0..ROWS).map(|i| {
        format!("{}{}", "p".repeat(shared), draw(i, column, 40))
    })))
}

/// Integers without NULLs whose leading bytes are the same.
fn large_ints(column: usize) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values((0..ROWS).map(|i| {
        (1 << 40) + i64::try_from(draw(i, column, 40)).unwrap()
    })))
}

fn floats(column: usize) -> ArrayRef {
    let values = [f64::NAN, -f64::NAN, 0.0, -0.0, 1.5, f64::INFINITY];
    Arc::new(Float64Array::from_iter(
        (0..ROWS).map(|i| values.get(draw(i, column, values.len() + 1)).copied()),
    ))
}

#[test]
fn keeps_what_a_direct_ranking_keeps() {
    let desc = SortKey::desc;
    let cases: Vec<(Vec<ArrayRef>, Vec<usize>, Vec<SortKey>)> = vec![
        // The partition ends inside, at and past the 16-byte prefix.
        (vec![ints(0, 40), ints(1, 9)], vec![0], vec![desc(1)]),
        (
            vec![ints(0, 5), ints(1, 9), ints(2, 5)],
            vec![0, 1],
            vec![desc(2)],
        ),
        (
            vec![ints(0, 3), ints(1, 4), ints(2, 5), ints(3, 4)],
            vec![0, 1, 2],
            vec![SortKey::asc(3), desc(0)],
        ),
        // One partition; no ordering.
        (vec![ints(0, 40)], vec![], vec![desc(0)]),
        (vec![ints(0, 40)], vec![0], vec![]),
        // Every NaN is one value, and so are the two zeros.
        (vec![floats(0), floats(1)], vec![0], vec![desc(1)]),
        // Strings on either side of the partition's end.
        (vec![strings(0), ints(1, 9)], vec![0], vec![desc(1)]),
        (
            vec![strings(0), strings(1), ints(2, 9)],
            vec![0, 1],
            vec![desc(2)],
        ),
        (vec![ints(0, 40), strings(1)], vec![0], vec![desc(1)]),
        // No NULLs and a common start: the keys share leading bytes, inside
        // the prefix and past it.
        (vec![prefixed(0, 3), ints(1, 9)], vec![0], vec![desc(1)]),
        (vec![prefixed(0, 20), ints(1, 9)], vec![0], vec![desc(1)]),
        (
            vec![prefixed(0, 50), prefixed(1, 5), ints(2, 9)],
            vec![0, 1],
            vec![desc(2)],
        ),
        (vec![large_ints(0), large_ints(1)], vec![0], vec![desc(1)]),
    ];
    for (columns, partition_by, order_by) in cases {
        for plan in plans(&partition_by, &order_by) {
            for split in [7, 1_000, ROWS] {
                let (rows, kept) = check(columns.clone(), &plan, split);
                // Without an ordering every row is a peer, ranked 1.
                let all = order_by.is_empty() && plan.function != RankLike::RowNumber;
                assert_eq!(kept == rows, all, "{plan:?}: {kept} of {rows}");
            }
        }
    }
}

#[test]
fn no_limit_between_two_strings() {
    let columns = [strings(0), strings(1)];
    let plan = &plans(&[0], &[SortKey::asc(1)])[0];
    assert!(RunLimit::new(&schema_of(&columns), plan).is_none());
}

/// The widths [`fixed_key_bytes`] states are the ones the encoder writes.
#[test]
fn fixed_widths_are_the_encoders() {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from(vec![Some(true), None])),
        Arc::new(Int8Array::from(vec![Some(1), None])),
        Arc::new(Int64Array::from(vec![Some(1), None])),
        Arc::new(Float64Array::from(vec![Some(1.0), None])),
        Arc::new(Date32Array::from(vec![Some(1), None])),
        Arc::new(TimestampMicrosecondArray::from(vec![Some(1), None])),
        Arc::new(Decimal128Array::from(vec![Some(1), None])),
        Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                [Some([1_u8, 2, 3]), None].into_iter(),
                3,
            )
            .unwrap(),
        ),
    ];
    for column in columns {
        let schema = schema_of(std::slice::from_ref(&column));
        let data = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::clone(&column)]).unwrap();
        for key in [SortKey::asc(0), SortKey::desc(0)] {
            let rows = KeyEncoder::new(&schema, &[key])
                .unwrap()
                .encode(&data)
                .unwrap();
            for i in 0..2 {
                assert_eq!(
                    Some(rows.row(i).data().len()),
                    fixed_key_bytes(column.data_type()),
                    "{}",
                    column.data_type()
                );
            }
        }
    }
    assert_eq!(fixed_key_bytes(&DataType::Utf8), None);
}

#[test]
fn stops_once_runs_lose_too_little() {
    let schema = schema_of(&[ints(0, 4), ints(1, 4)]);
    let limit = || RunLimit::new(&schema, &plans(&[0], &[SortKey::asc(1)])[0]).unwrap();
    let probe = usize::try_from(PROBE_ROWS).unwrap();
    let little = limit();
    little.count(probe - 1, 0);
    assert!(!little.off(), "too few rows to tell");
    little.count(1, 0);
    assert!(little.off());
    let enough = limit();
    enough.count(probe, probe / 10);
    assert!(!enough.off());
}

/// Through the sort itself: two buffers spilled (one on request, one by
/// finalize) keep one row a key each, by the loser tree (one driver, no
/// buckets) and by the sort merge (hash buckets); weighted rows all stay.
#[tokio::test(start_paused = true)]
async fn each_spilled_buffer_keeps_its_own_first_rows() {
    const KEYS: i64 = 400;
    // Over 64 batches a buffer: the sort merge where there are buckets.
    const BATCHES: i64 = 140;
    let plan = &plans(&[0], &[SortKey::desc(1)])[0];
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("ts", DataType::Int64, true),
    ]));
    // Every key once a batch: only a limit over several batches drops rows.
    let batch = |b: i64| {
        let k: ArrayRef = Arc::new(Int64Array::from_iter_values(0..KEYS));
        let ts: ArrayRef = Arc::new(Int64Array::from_iter_values(
            (0..KEYS).map(|k| (b * 11 + k) % BATCHES),
        ));
        RecordBatch::try_new(Arc::clone(&schema), vec![k, ts]).unwrap()
    };
    for (drivers, hashed, weighted) in [
        (1, true, false),
        (4, true, false),
        (1, true, true),
        (4, true, true),
        // Not hash-partitioned at all.
        (1, false, false),
    ] {
        let executor: Arc<dyn Executor> = TokioExecutor::deterministic(drivers).unwrap();
        let root = TreePool::new(&MemoryConfig::default());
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
        let dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../target")
            .join(format!(
                "sort-unit-limit-{drivers}-{hashed}-{weighted}-{}",
                std::process::id()
            ));
        let manager = SpillManager::open(&SpillConfig {
            dir: dir.clone(),
            ..SpillConfig::default()
        })
        .unwrap();
        let mut keys = plan.partition_keys();
        keys.extend(plan.order_by.iter().copied());
        let mut sort = Sort::new(Arc::clone(&schema), &keys, Some(manager.scope().unwrap()))
            .unwrap()
            .with_group_limit(&keys, plan)
            .unwrap();
        if hashed {
            sort = sort.with_hash_buckets(&plan.partition_by).unwrap();
        }
        let sink_ctx = ctx(0);
        let global = Sink::global_state(&sort, &sink_ctx).unwrap();
        let mut local = Sink::local_state(&sort, &sink_ctx, &global).unwrap();
        for b in 0..BATCHES {
            let mut input = Batch::new(batch(b));
            if weighted {
                input = Batch::with_weights(input.data().clone(), Weights::Const(2)).unwrap();
            }
            sort.sink(input, &mut local, &global).unwrap();
            if b == BATCHES / 2 - 1 {
                assert!(sort.spill(&mut local, 1, &sink_ctx).await.unwrap() > 0);
            }
        }
        sort.combine(local, &global).unwrap();
        sort.finalize(&global, &sink_ctx).await.unwrap();

        let source_ctx = ctx(1).with_dependency(Arc::clone(&global));
        let source_global = Source::global_state(&sort, &source_ctx).unwrap();
        let mut local = Source::local_state(&sort, &source_ctx, &source_global).unwrap();
        let (mut rows, mut newest) = (0, HashMap::new());
        while let Some(b) = sort.get_data(&mut local, &source_global).await.unwrap() {
            let column = |c: usize| b.data().column(c).as_primitive::<Int64Type>().clone();
            for (k, ts) in column(0).values().iter().zip(column(1).values()) {
                let best = newest.entry(*k).or_insert(*ts);
                *best = (*best).max(*ts);
            }
            rows += b.num_rows();
        }
        let all = KEYS * BATCHES;
        let want = if weighted { all } else { 2 * KEYS };
        let case = format!("{drivers} drivers, hashed {hashed}, weighted {weighted}");
        assert_eq!(rows, usize::try_from(want).unwrap(), "{case}");
        let m = sort.metrics();
        assert_eq!(m.buckets > 1, drivers > 1, "{case}");
        let pruned = u64::try_from(all - want).unwrap();
        assert_eq!(m.rows_pruned, pruned, "{case}");
        // The profile shows it with and without hash buckets.
        let shown: Vec<_> = Sink::extra_metrics(&sort)
            .into_iter()
            .map(|(name, _)| name.into_owned())
            .collect();
        assert!(shown.iter().any(|n| n == "rows_pruned"), "{case}");
        assert_eq!(shown.iter().any(|n| n == "buckets"), hashed, "{case}");
        // 11 and 140 share no factor: every key has every `ts` once.
        assert_eq!(newest.len(), usize::try_from(KEYS).unwrap());
        assert!(newest.values().all(|&ts| ts == BATCHES - 1), "{case}");
        drop((local, source_global, source_ctx, global, sink_ctx, query));
        assert_eq!(root.reserved(), 0, "{case}");
        drop(manager);
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// A write the pool refuses leaves no run and changes nothing: the next try
/// from the same batches writes every row within the limit.
#[tokio::test(start_paused = true)]
async fn a_refused_write_loses_no_rows() {
    let plan = &plans(&[0], &[SortKey::desc(1)])[0];
    let columns = vec![ints(0, 40), ints(1, 9)];
    let schema = schema_of(&columns);
    let data = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    let mut keys = plan.partition_keys();
    keys.extend(plan.order_by.iter().copied());
    let encoder = KeyEncoder::new(&schema, &keys).unwrap();
    let batches: Vec<_> = (0..ROWS)
        .step_by(500)
        .map(|at| Batch::new(data.slice(at, 500)))
        .map(|b| Arc::new(SortedBatch::new(b, &encoder, None).unwrap()))
        .collect();
    let limit = RunLimit::new(&schema, plan).unwrap();
    let dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .join(format!("sort-unit-limit-refused-{}", std::process::id()));
    let manager = SpillManager::open(&SpillConfig {
        dir: dir.clone(),
        ..SpillConfig::default()
    })
    .unwrap();
    let scope = manager.scope().unwrap();
    let root = TreePool::new(&MemoryConfig::default());
    let query = QueryContext::new(
        QueryId(1),
        WorkloadClass::Batch,
        ExecConfig::default(),
        root.child("q", None),
    );
    let tight = TreePool::new(&MemoryConfig {
        limit: Some(1024),
        spill_scratch_reserve: 0,
        ..MemoryConfig::default()
    });
    let write = |pool: &Arc<TreePool>| {
        let handle = ConsumerHandle::register(pool.child("w", None), "sort", None);
        let (schema, encoder) = (Arc::clone(&schema), Arc::clone(&encoder));
        let mut merger =
            Merger::bucket(schema, encoder, &batches, 0, Some(&limit), &handle).unwrap();
        let written = write_run(&mut merger, &scope, handle.reservation(), 8, &query).unwrap();
        (written, merger.limited())
    };
    let (refused, _) = write(&tight);
    assert!(refused.is_err());
    assert_eq!(manager.used_bytes(), 0);
    let (written, (rows, dropped)) = write(&root);
    assert!(written.is_ok());
    // 40 keys, NULL one of them.
    assert_eq!((rows, rows - dropped), (ROWS, 40));
    // Cancelled: the dropped rows fill no batch, yet the scan stops.
    query.cancel();
    let handle = ConsumerHandle::register(root.child("w", None), "sort", None);
    let mut merger = Merger::bucket(
        Arc::clone(&schema),
        Arc::clone(&encoder),
        &batches,
        0,
        Some(&limit),
        &handle,
    )
    .unwrap();
    assert!(merger.next_of(ROWS, Some(&query)).is_err());
    let (read, _) = merger.limited();
    assert!(read < ROWS, "{read} rows read after the cancel");
    drop((merger, handle));
    drop((written, query, scope, manager));
    let _ = std::fs::remove_dir_all(dir);
}
