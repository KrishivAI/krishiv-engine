// SPDX-License-Identifier: Apache-2.0
//! The join's state over restarts, more tasks, a hot key and a long run.

use krishiv_exec::physical::{
    OperatorId, PhysNode, Residual, StreamJoinBound, StreamJoinConditions, StreamJoinRange,
    StreamJoinSide, StreamSymmetricJoinPlan, WorkerContext,
};
use krishiv_exec::planner::MemoryTables;
use krishiv_plan::{
    AttrId, BoundColumn, Builtin, Expr, ExprNode, FunctionId, FunctionKind, ResolvedExpr,
    ResolvedFunction,
};

use super::*;
use crate::ivm::tests::expr_env;
use crate::state_layout::RestoreFrom;

/// The key group a row's key is in, which decides the task that gets it.
fn routed(op: &SymmetricJoin, rows: &[Row]) -> Vec<u32> {
    let keys: ArrayRef = Arc::new(rows.iter().map(|r| r.0).collect::<Int64Array>());
    let groups = op.encoder.key_groups(&[keys], rows.len());
    groups.expect("groups").into_iter().map(u32::from).collect()
}

pub(super) async fn task_over(spec: SymmetricJoinSpec, groups: Range<u32>, epoch: u64) -> Run {
    let op = SymmetricJoin::new(spec).expect("a join");
    let mut context = context(None);
    context.key_groups = groups;
    let local = op.local_state(&context).await.expect("its state");
    Run {
        op,
        local,
        budget: 200,
        returned: Vec::new(),
        keys: Default::default(),
        epoch,
    }
}

/// `tasks` equal parts of the key groups.
pub(super) fn parts(tasks: u32) -> Vec<Range<u32>> {
    let edge = |task| task * KEY_GROUPS / tasks;
    (0..tasks).map(|t| edge(t)..edge(t + 1)).collect()
}

/// Gives each task its rows, and returns what they join together.
pub(super) async fn push_routed(
    tasks: &mut [(Range<u32>, Run)],
    side: JoinSide,
    rows: &[Row],
) -> Vec<(i64, i64)> {
    let groups = routed(&tasks[0].1.op, rows);
    let mut out = Vec::new();
    for (owned, run) in tasks {
        let own = rows.iter().zip(&groups).filter(|(_, g)| owned.contains(g));
        let own: Vec<Row> = own.map(|(r, _)| *r).collect();
        out.extend(run.push(side, &batch(&own)).await);
    }
    out.sort_unstable();
    out
}

#[tokio::test]
async fn equal_rows_all_match_before_and_after_a_restore() {
    let backend = Arc::new(MemoryBackend::new());
    let mut run = Run::new(interval(&backend)).await;
    run.begin(NO_WATERMARK).await;
    // One key and time, in one batch, in two batches and in two epochs.
    run.push(Left, &batch(&[row(1, 5, 10), row(1, 5, 11)]))
        .await;
    run.push(Left, &batch(&[row(1, 5, 12)])).await;
    run.checkpoint().await;
    run.begin(NO_WATERMARK).await;
    run.push(Left, &batch(&[row(1, 5, 13)])).await;
    let all = |right: i64| (10..=13).map(|l| (l, right)).collect::<Vec<_>>();
    assert_eq!(run.push(Right, &batch(&[row(1, 5, 20)])).await, all(20));
    let restore = run.checkpoint().await;

    let mut spec = interval(&backend);
    spec.restore = RestoreFrom::for_tests(&restore);
    let mut again = Run::new(spec).await;
    again.epoch = 2;
    again.begin(NO_WATERMARK).await;
    // The same key, time and counter as the rows of the first epoch, in a later one.
    let left = batch(&[row(1, 5, 14), row(1, 5, 15)]);
    assert_eq!(again.push(Left, &left).await, [(14, 20), (15, 20)]);
    let both = batch(&[row(1, 5, 21), row(1, 5, 21)]);
    let mut twice: Vec<_> = (10..=15).flat_map(|l| [(l, 21), (l, 21)]).collect();
    twice.sort_unstable();
    assert_eq!(again.push(Right, &both).await, twice);
    again.checkpoint().await;
    assert_eq!(again.stored(Left).await, 6);
    assert_eq!(again.stored(Right).await, 3);
}

/// Two tasks become eight at a checkpoint that evicted rows, and join as one task over the whole run does.
#[tokio::test]
async fn more_tasks_take_over_the_state_of_fewer() {
    let backend = Arc::new(MemoryBackend::new());
    let mut tasks = Vec::new();
    for groups in parts(2) {
        tasks.push((
            groups.clone(),
            task_over(interval(&backend), groups, 0).await,
        ));
    }
    let mut one = Run::new(interval(&Arc::new(MemoryBackend::new()))).await;
    let mut matched = 0;
    for epoch in 0..8_i64 {
        let watermark = if epoch < 2 {
            NO_WATERMARK
        } else {
            epoch * 5 - 12
        };
        one.begin(watermark).await;
        for (_, run) in &mut tasks {
            run.begin(watermark).await;
        }
        for (side, base) in [(Left, 0), (Right, 1_000)] {
            let rows: Vec<Row> = (0..40)
                .map(|i| row(i, epoch * 5 + i % 4, base + epoch * 40 + i))
                .collect();
            let expected = one.push(side, &batch(&rows)).await;
            matched += expected.len();
            let got = push_routed(&mut tasks, side, &rows).await;
            assert_eq!(got, expected, "epoch {epoch}");
        }
        one.checkpoint().await;
        let mut restore = Vec::new();
        for (_, run) in &mut tasks {
            restore.extend(run.checkpoint().await);
        }
        if epoch == 4 {
            let at = one.epoch;
            tasks.clear();
            for groups in parts(8) {
                let mut spec = interval(&backend);
                spec.restore = RestoreFrom::for_tests(&restore);
                tasks.push((groups.clone(), task_over(spec, groups, at).await));
            }
        }
        for side in [Left, Right] {
            let mut stored = 0;
            for (_, run) in &mut tasks {
                stored += run.stored(side).await;
            }
            assert_eq!(stored, one.stored(side).await, "epoch {epoch}");
        }
    }
    assert!(matched > 0);
}

/// One key whose rows are many times the task's memory joins to the end, a budget's worth of them at a time.
#[tokio::test]
async fn a_hot_key_larger_than_memory_joins_within_the_budget() {
    const EPOCHS: i64 = 40;
    const ROWS: i64 = 100;
    const BUDGET: usize = 4 << 10;
    let limit = 64 << 10;
    let spec = interval(&Arc::new(MemoryBackend::new()));
    let mut run = Run::with_memory(spec, Some(limit)).await;
    for epoch in 0..EPOCHS {
        run.begin(NO_WATERMARK).await;
        let rows: Vec<Row> = (0..ROWS).map(|i| row(1, 5, epoch * ROWS + i)).collect();
        run.push(Left, &batch(&rows)).await;
        run.checkpoint().await;
    }
    run.begin(NO_WATERMARK).await;
    let right = batch(&[row(1, 5, -1)]);
    let (mut got, mut read, mut slices) = (Vec::new(), 0, 0);
    loop {
        let step = run.op.prefetch(1, &right, BUDGET, &mut run.local).await;
        let step = step.expect("prefetch");
        let cursor = run.task().cursor.as_ref().expect("a cursor");
        let largest = cursor.pairs.pinned.iter().map(|row| row.value.len()).max();
        let held = cursor
            .pairs
            .pinned
            .iter()
            .map(|row| row.key.len() + row.value.len());
        let held: usize = held.sum();
        // The read stops at the entry that reaches the budget.
        assert!(held <= BUDGET + 2 * largest.unwrap_or(0) + 64);
        read += held;
        slices += 1;
        match run.op.process(1, &right, &mut run.local).expect("process") {
            OperatorOutput::NeedMoreInput(out) => {
                got.extend(out.map(|b| pairs(&b)).unwrap_or_default());
            }
            _ => panic!("a slice needs no memory of its own"),
        }
        if step == PrefetchStep::Ready {
            break;
        }
    }
    assert!(read > 2 * limit, "{read} bytes are more than the memory");
    assert!(slices > 20, "{slices}");
    let ids: Vec<_> = (0..EPOCHS * ROWS).map(|l| (l, -1)).collect();
    got.sort_unstable();
    assert_eq!(got, ids);
}

/// An hour of event time: once the interval has passed twice, the state neither grows nor shrinks.
#[tokio::test]
async fn an_hour_of_rows_leaves_the_state_level() {
    // Few key groups and keys: the memory backend keeps every version, so its scans grow with the rows written.
    let groups = 0..64;
    let backend = Arc::new(MemoryBackend::new());
    let mut run = task_over(interval(&backend), groups.clone(), 0).await;
    let candidates: Vec<Row> = (0..2_000).map(|k| row(k, 0, 0)).collect();
    let owned = routed(&run.op, &candidates).into_iter().zip(&candidates);
    let keys: Vec<i64> = owned
        .filter(|(g, _)| groups.contains(g))
        .filter_map(|(_, r)| r.0)
        .take(2)
        .collect();
    assert_eq!(keys.len(), 2);
    let mut sizes = Vec::new();
    for epoch in 0..720_i64 {
        let now = epoch * 5;
        run.begin(if epoch == 0 { NO_WATERMARK } else { now - 5 })
            .await;
        let rows: Vec<Row> = (0..5)
            .flat_map(|s| keys.iter().map(move |&k| row(k, now + s, now + s)))
            .collect();
        run.push(Left, &batch(&rows)).await;
        run.push(Right, &batch(&rows)).await;
        // Checkpoints are rarer than epochs, as in a running query.
        if epoch % 2 == 0 {
            run.barrier(BarrierKind::EpochOnly).await;
            continue;
        }
        run.checkpoint().await;
        let committed = run.committed(Left).await + run.committed(Right).await;
        assert!(run.task().sides.iter().all(|s| s.held.is_empty()));
        if now > 20 {
            sizes.push(committed);
        }
    }
    let (min, max) = (sizes.iter().min(), sizes.iter().max());
    let (min, max) = (*min.expect("a size"), *max.expect("a size"));
    assert!(min > 0 && max * 10 <= min * 11, "{min} to {max} rows");
}

/// Four tasks become three, then one: a new task reads the snapshots of every old task whose key groups it takes.
#[tokio::test]
async fn fewer_tasks_take_over_the_state_of_more() {
    let backend = Arc::new(MemoryBackend::new());
    let mut tasks = Vec::new();
    for groups in parts(4) {
        tasks.push((
            groups.clone(),
            task_over(interval(&backend), groups, 0).await,
        ));
    }
    let keys = |base| (0..40).map(|k| row(k, 5, base + k)).collect::<Vec<Row>>();
    for (_, run) in &mut tasks {
        run.begin(NO_WATERMARK).await;
    }
    assert!(push_routed(&mut tasks, Left, &keys(0)).await.is_empty());
    let mut matched = 1000;
    for (new, epoch) in [(3, 1), (1, 2)] {
        let mut restore = Vec::new();
        for (_, run) in &mut tasks {
            restore.extend(run.checkpoint().await);
        }
        tasks.clear();
        for groups in parts(new) {
            let mut spec = interval(&backend);
            spec.restore = RestoreFrom::for_tests(&restore);
            let mut run = task_over(spec, groups.clone(), epoch).await;
            run.begin(NO_WATERMARK).await;
            tasks.push((groups, run));
        }
        let got = push_routed(&mut tasks, Right, &keys(matched)).await;
        let expected: Vec<_> = (0..40).map(|k| (k, matched + k)).collect();
        assert_eq!(got, expected, "{new} tasks");
        matched += 1000;
    }
}

/// `r.t < current_timestamp()` of the pairs of [`interval`].
fn before_now() -> StreamJoinConditions {
    let call = |id, args, data_type| {
        Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
            ResolvedFunction {
                id,
                kind: FunctionKind::Scalar,
                args,
                distinct: false,
                filter: None,
                within_group: Vec::new(),
                data_type,
                nullable: true,
                deterministic: true,
            },
        ))))
    };
    let time = Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
        BoundColumn {
            id: AttrId(4),
            name: "t".to_owned(),
            data_type: DataType::Timestamp,
            nullable: true,
        },
    ))));
    let now = FunctionId::Registry {
        name: "current_timestamp".to_owned(),
        id: 0,
    };
    let now = call(now, Vec::new(), DataType::Timestamp);
    let less = FunctionId::Builtin(Builtin::Lt);
    let residual = Residual {
        layout: (0..6).map(AttrId).collect(),
        conjuncts: vec![call(less, vec![time, now], DataType::Boolean)],
    };
    let side = || StreamJoinSide {
        input: Box::new(PhysNode::OneRow),
        time: None,
        predicate: None,
    };
    let unbounded = StreamJoinRange {
        lower: None,
        upper: None,
    };
    let plan = StreamSymmetricJoinPlan {
        operator_id: OperatorId(3),
        join_type: StreamJoinType::Inner,
        left: side(),
        right: side(),
        keys: Vec::new(),
        bound: StreamJoinBound::Time {
            left: unbounded,
            right: unbounded,
        },
        residual: Some(residual),
    };
    let schema = side_schema(time_type());
    let worker = WorkerContext::new(Arc::new(MemoryTables::new()));
    StreamJoinConditions::new(&plan, &schema, &schema, &expr_env(), &worker).expect("conditions")
}

/// An epoch that runs again has the time it had before, which is before the restart's.
#[tokio::test]
async fn a_condition_on_the_current_time_follows_each_epoch_and_a_restart() {
    for unbounded in [false, true] {
        follows_the_clock(unbounded).await;
    }
}

/// `unbounded`: the join has no time bound, so its rows are stored key first and not in buckets.
async fn follows_the_clock(unbounded: bool) {
    let backend = Arc::new(MemoryBackend::new());
    let spec = || {
        let mut spec = interval(&backend);
        spec.conditions = Some(before_now());
        if unbounded {
            spec.bounds = JoinStateBounds {
                left: SideBound::None,
                right: SideBound::None,
            };
        }
        spec
    };
    let watermark = WatermarkView {
        for_late_events_us: NO_WATERMARK,
        for_eviction_us: NO_WATERMARK,
    };
    let mut run = Run::new(spec()).await;
    run.begin_at(10 * S, watermark).await;
    run.push(JoinSide::Left, &batch(&[row(1, 15, 10)])).await;
    let early = run.push(JoinSide::Right, &batch(&[row(1, 20, 20)])).await;
    assert_eq!(early, []);
    run.checkpoint().await;
    run.begin_at(30 * S, watermark).await;
    let later = run.push(JoinSide::Right, &batch(&[row(1, 20, 21)])).await;
    assert_eq!(later, [(10, 21)]);

    let mut restart = spec();
    restart.restore = RestoreFrom::for_tests(&run.checkpoint().await);
    let mut again = Run::new(restart).await;
    again.epoch = run.epoch;
    for (now, id, expected) in [(20, 22, vec![]), (21, 23, vec![(10, 23)])] {
        again.begin_at(now * S, watermark).await;
        let pairs = again.push(JoinSide::Right, &batch(&[row(1, 20, id)])).await;
        assert_eq!(pairs, expected, "at {now} seconds");
        again.checkpoint().await;
    }
}
