// SPDX-License-Identifier: Apache-2.0
//! Outer and left semi joins over barriers, restores, more tasks and a full pool.

use super::recovery::{parts, push_routed, task_over};
use super::*;
use crate::state_layout::RestoreFrom;
use krishiv_memory::Reservation;

fn join(how: StreamJoinType, backend: &Arc<MemoryBackend>, bucket: i64) -> SymmetricJoinSpec {
    let mut spec = interval(backend);
    spec.join_type = how;
    spec.bucket_us = Some(bucket * S);
    spec
}

/// A new task over the state of `run`'s checkpoint.
async fn restored(run: &mut Run, mut spec: SymmetricJoinSpec) -> Run {
    spec.restore = RestoreFrom::for_tests(&run.checkpoint().await);
    let mut again = Run::new(spec).await;
    again.epoch = run.epoch;
    again
}

/// What the barriers returned since the last call.
fn returned(run: &mut Run) -> Vec<(i64, i64)> {
    let batches = std::mem::take(&mut run.returned);
    let mut rows: Vec<_> = batches.iter().flat_map(pairs).collect();
    rows.sort_unstable();
    rows
}

#[tokio::test]
async fn a_row_below_the_last_eviction_is_returned_from_an_uncommitted_epoch() {
    // `l.t BETWEEN r.t + 10 AND r.t + 20`: a left row expires 10 seconds before the watermark reaches it.
    let ends = |lower, upper| SideBound::Interval {
        lower: TimeEnd::inclusive(lower * S),
        upper: TimeEnd::inclusive(upper * S),
    };
    // The watermark of the second epoch stands still or moves.
    for (second, bucket) in [(10, 1), (12, 1), (10, 100), (12, 100)] {
        let backend = Arc::new(MemoryBackend::new());
        let mut spec = join(StreamJoinType::LeftOuter, &backend, bucket);
        spec.bounds = JoinStateBounds {
            left: ends(10, 20),
            right: ends(-20, -10),
        };
        let mut run = Run::new(spec).await;
        run.begin(10).await;
        run.push(Left, &batch(&[row(1, 18, 10), row(1, 30, 11)]))
            .await;
        run.barrier(BarrierKind::EpochOnly).await;
        assert_eq!(returned(&mut run), [(10, NONE)]);

        run.begin(second).await;
        run.push(Left, &batch(&[row(1, 15, 12)])).await;
        run.barrier(BarrierKind::EpochOnly).await;
        assert_eq!(returned(&mut run), [(12, NONE)], "{second} {bucket}");
        run.begin(second).await;
        run.checkpoint().await;
        assert_eq!(returned(&mut run), [], "{second} {bucket}");
        assert_eq!(run.stored(Left).await, 1);
    }
}

#[tokio::test]
async fn a_restored_outer_join_returns_each_unmatched_row_once() {
    // Buckets that end with the eviction, and one that outlives it.
    for bucket in [1, 100] {
        let backend = Arc::new(MemoryBackend::new());
        let spec = || join(StreamJoinType::FullOuter, &backend, bucket);
        let mut run = Run::new(spec()).await;
        run.begin(NO_WATERMARK).await;
        run.push(Left, &batch(&[row(1, 1, 10), row(1, 4, 11)]))
            .await;
        // Matches the first left row, not the second.
        let right = batch(&[row(1, 3, 20), row(2, 3, 21)]);
        assert_eq!(run.push(Right, &right).await, [(10, 20)]);

        let mut run = restored(&mut run, spec()).await;
        assert_eq!(returned(&mut run), []);
        run.begin(20).await;
        run.barrier(BarrierKind::EpochOnly).await;
        let unmatched = [(NONE, 21), (11, NONE)];
        assert_eq!(returned(&mut run), unmatched, "{bucket}");

        // The epoch was not committed, so a restart returns its rows again, and a committed one does not.
        run.begin(20).await;
        let mut run = restored(&mut run, spec()).await;
        run.begin(20).await;
        run.checkpoint().await;
        assert_eq!(returned(&mut run), [], "{bucket}");
        assert_eq!((run.stored(Left).await, run.stored(Right).await), (0, 0));
    }
}

#[tokio::test]
async fn a_match_after_a_restore_marks_a_committed_row() {
    for bucket in [1, 100] {
        let backend = Arc::new(MemoryBackend::new());
        let spec = || join(StreamJoinType::LeftOuter, &backend, bucket);
        let mut run = Run::new(spec()).await;
        run.begin(NO_WATERMARK).await;
        run.push(Left, &batch(&[row(1, 1, 10), row(1, 9, 11)]))
            .await;
        let mut run = restored(&mut run, spec()).await;
        run.begin(NO_WATERMARK).await;
        let right = batch(&[row(1, 3, 20)]);
        assert_eq!(run.push(Right, &right).await, [(10, 20)]);
        // The marker is only in the overlay at this barrier.
        run.begin(12).await;
        run.barrier(BarrierKind::EpochOnly).await;
        assert_eq!(returned(&mut run), [], "{bucket}");
        // As in Spark, a row at the end of an inclusive bound outlives the watermark that reaches it.
        for (watermark, rows) in [(19, vec![]), (20, vec![(11, NONE)])] {
            run.begin(watermark).await;
            run.checkpoint().await;
            assert_eq!(returned(&mut run), rows, "{bucket} {watermark}");
        }
    }
}

#[tokio::test]
async fn a_left_semi_join_returns_a_row_once_over_restores() {
    let backend = Arc::new(MemoryBackend::new());
    let spec = || join(StreamJoinType::LeftSemi, &backend, 1);
    let mut run = Run::new(spec()).await;
    run.begin(NO_WATERMARK).await;
    // Equal left rows are rows of their own.
    run.push(Left, &batch(&[row(1, 1, 10), row(1, 1, 10), row(1, 9, 11)]))
        .await;
    let mut run = restored(&mut run, spec()).await;
    run.begin(NO_WATERMARK).await;
    let twice = batch(&[row(1, 3, 20), row(1, 3, 21)]);
    assert_eq!(run.push(Right, &twice).await, [(10, NONE), (10, NONE)]);
    assert_eq!(run.push(Right, &twice).await, []);
    assert_eq!(run.stored(Left).await, 1);

    let mut run = restored(&mut run, spec()).await;
    run.begin(NO_WATERMARK).await;
    assert_eq!(run.push(Right, &twice).await, []);
    let last = batch(&[row(1, 9, 22)]);
    assert_eq!(run.push(Right, &last).await, [(11, NONE)]);
    // A left row that arrives after its match is returned at once and not kept.
    let left = batch(&[row(1, 2, 12)]);
    assert_eq!(run.push(Left, &left).await, [(12, NONE)]);
    assert_eq!(run.stored(Left).await, 0);
}

#[tokio::test]
async fn only_a_preserved_side_is_read_at_an_eviction() {
    use StreamJoinType::{FullOuter, Inner, LeftOuter, LeftSemi, RightOuter};
    for (how, scanned) in [
        (Inner, [false, false]),
        (LeftSemi, [false, false]),
        (LeftOuter, [true, false]),
        (RightOuter, [false, true]),
        (FullOuter, [true, true]),
    ] {
        let backend = Arc::new(MemoryBackend::new());
        let mut run = Run::new(join(how, &backend, 1)).await;
        run.begin(NO_WATERMARK).await;
        run.push(Left, &batch(&[row(1, 1, 10)])).await;
        run.push(Right, &batch(&[row(2, 1, 20)])).await;
        run.checkpoint().await;
        run.begin(20).await;
        run.checkpoint().await;
        let counters = run.op.counters(&mut run.local).expect("counters");
        let read = [0, 1].map(|side| counters.sides[side].eviction_scanned_rows > 0);
        let nulls = [0, 1].map(|side| counters.sides[side].null_rows > 0);
        assert_eq!((read, nulls), (scanned, scanned), "{how:?}");
        assert_eq!((run.stored(Left).await, run.stored(Right).await), (0, 0));
    }
}

/// Spark reads the right side of a left semi join first and does not store a right row that the batch evicts.
#[tokio::test]
async fn an_expiring_right_row_of_a_left_semi_join_matches_earlier_epochs_only() {
    for (right_first, checkpoint) in [(false, false), (false, true), (true, false), (true, true)] {
        let at = format!("right first: {right_first}, checkpoint: {checkpoint}");
        let backend = Arc::new(MemoryBackend::new());
        let mut run = Run::new(join(StreamJoinType::LeftSemi, &backend, 1)).await;
        run.begin(NO_WATERMARK).await;
        run.push(Left, &batch(&[row(1, 15, 10)])).await;
        run.barrier(if checkpoint {
            BarrierKind::Checkpoint
        } else {
            BarrierKind::EpochOnly
        })
        .await;

        run.begin_with(0, 20).await;
        let left = batch(&[row(1, 16, 11), row(2, 16, 12)]);
        let right = batch(&[row(1, 18, 20), row(2, 21, 21)]);
        let mut rows = Vec::new();
        for side in if right_first {
            [Right, Left]
        } else {
            [Left, Right]
        } {
            let input = if side == Left { &left } else { &right };
            rows.extend(run.push(side, input).await);
        }
        rows.sort_unstable();
        // The right row at 18 is evicted by this epoch, the one at 21 is not.
        assert_eq!(rows, [(10, NONE), (12, NONE)], "{at}");
        assert_eq!(run.stored(Right).await, 1, "{at}");
    }
}

/// Takes everything the pool has left.
fn fill(reservation: &mut Reservation) {
    let mut step = 1 << 20;
    while step > 0 {
        if reservation.try_grow(step).is_err() {
            step /= 2;
        }
    }
}

#[tokio::test]
async fn a_full_pool_at_a_barrier_loses_and_repeats_nothing() {
    let backend = Arc::new(MemoryBackend::new());
    // The bucket outlives the eviction, so each returned row is deleted by its own write.
    let spec = join(StreamJoinType::LeftOuter, &backend, 100);
    let context = context(Some(1 << 20));
    let mut other = context.exec.consumer().reservation();
    let mut run = Run::in_context(spec, &context).await;
    run.begin(NO_WATERMARK).await;
    run.push(Left, &batch(&[row(1, 1, 10), row(1, 60, 11)]))
        .await;
    run.checkpoint().await;
    run.begin(20).await;

    fill(&mut other);
    let frame = BarrierFrame {
        epoch: EpochId(run.epoch),
        kind: BarrierKind::Checkpoint,
    };
    for _ in 0..2 {
        let step = run.emit(EmitTrigger::Barrier(frame)).await;
        let Ok(EmitStep::NeedMemory { bytes }) = step else {
            panic!("a full pool gave {step:?}");
        };
        assert_eq!(bytes, 137);
        assert_eq!(run.stored(Left).await, 2);
    }
    other.shrink(other.size());
    run.checkpoint().await;
    assert_eq!(returned(&mut run), [(10, NONE)]);
    assert_eq!(run.stored(Left).await, 1);
}

#[tokio::test]
async fn a_full_pool_takes_a_change_that_frees_memory() {
    let backend = Arc::new(MemoryBackend::new());
    let context = context(Some(1 << 20));
    let mut other = context.exec.consumer().reservation();
    let mut run = Run::in_context(join(StreamJoinType::LeftSemi, &backend, 1), &context).await;
    run.begin(NO_WATERMARK).await;
    run.push(Left, &batch(&[row(1, 15, 10)])).await;
    run.barrier(BarrierKind::EpochOnly).await;
    run.begin_with(0, 20).await;

    fill(&mut other);
    let held = run.task().held();
    // The right row expires, so it is not stored; the write that deletes its match replaces the held row.
    let rows = run.push(Right, &batch(&[row(1, 18, 20)])).await;
    assert_eq!(rows, [(10, NONE)]);
    assert!(run.task().held() < held);
    assert_eq!(run.stored(Left).await, 0);
}

#[tokio::test]
async fn more_tasks_return_the_unmatched_rows_of_one() {
    let backend = Arc::new(MemoryBackend::new());
    let spec = || join(StreamJoinType::FullOuter, &backend, 7);
    let mut run = Run::new(spec()).await;
    run.begin(NO_WATERMARK).await;
    let keys = 0..200;
    let left: Vec<Row> = keys.clone().map(|k| row(k, 1, k)).collect();
    run.push(Left, &batch(&left)).await;
    // Every third key matches before the checkpoint, every fifth after it.
    let right = |n: i64, id: i64| -> Vec<Row> {
        let own = keys.clone().filter(|k| k % n == 0);
        own.map(|k| row(k, 2, id + k)).collect()
    };
    let before = run.push(Right, &batch(&right(3, 1000))).await;
    let every = |n: i64, id: i64| -> Vec<(i64, i64)> {
        let own = keys.clone().filter(|k| k % n == 0);
        own.map(|k| (k, id + k)).collect()
    };
    let in_order = |mut rows: Vec<(i64, i64)>| {
        rows.sort_unstable();
        rows
    };
    assert_eq!(in_order(before), every(3, 1000));
    let snapshots = run.checkpoint().await;

    let mut tasks = Vec::new();
    for groups in parts(8) {
        let mut spec = spec();
        spec.restore = RestoreFrom::for_tests(&snapshots);
        let mut run = task_over(spec, groups.clone(), 1).await;
        run.begin(NO_WATERMARK).await;
        tasks.push((groups, run));
    }
    let mut late_key = right(5, 2000);
    late_key.push(row(900, 2, 2900));
    let after = push_routed(&mut tasks, Right, &late_key).await;
    assert_eq!(in_order(after), every(5, 2000));
    let mut rows = Vec::new();
    for (_, run) in &mut tasks {
        run.checkpoint().await;
        run.begin(20).await;
        run.checkpoint().await;
        rows.extend(returned(run));
    }
    rows.sort_unstable();
    let unmatched = keys.clone().filter(|k| k % 3 != 0 && k % 5 != 0);
    let mut expected = vec![(NONE, 2900)];
    expected.extend(unmatched.map(|k| (k, NONE)));
    assert_eq!(rows, expected);
}

/// Why a new task over the state of `run`'s checkpoint does not start.
async fn refused(run: &mut Run, mut spec: SymmetricJoinSpec) -> String {
    spec.restore = RestoreFrom::for_tests(&run.checkpoint().await);
    let op = SymmetricJoin::new(spec).expect("a join");
    error(op.local_state(&context(None)).await)
}

/// The rows an inner join kept have no marker, so an outer join would return the matched ones again.
#[tokio::test]
async fn a_join_that_needs_the_matched_rows_does_not_start_without_them() {
    use StreamJoinType::{FullOuter, Inner, LeftOuter, LeftSemi, RightOuter};
    for (first, second) in [
        (Inner, LeftOuter),
        (Inner, RightOuter),
        (Inner, FullOuter),
        (Inner, LeftSemi),
        (LeftOuter, FullOuter),
        (LeftOuter, RightOuter),
        (LeftOuter, LeftSemi),
        (LeftSemi, Inner),
        (LeftSemi, LeftOuter),
    ] {
        let backend = Arc::new(MemoryBackend::new());
        let mut run = Run::new(join(first, &backend, 1)).await;
        run.begin(NO_WATERMARK).await;
        run.push(Left, &batch(&[row(1, 1, 10)])).await;
        let error = refused(&mut run, join(second, &backend, 1)).await;
        assert!(
            error.contains("another join type"),
            "{first:?} {second:?}: {error}"
        );
    }
}

#[tokio::test]
async fn an_inner_join_goes_on_from_an_outer_one_and_not_back() {
    let backend = Arc::new(MemoryBackend::new());
    let spec = |how| join(how, &backend, 1);
    let mut run = Run::new(spec(StreamJoinType::LeftOuter)).await;
    run.begin(NO_WATERMARK).await;
    run.push(Left, &batch(&[row(1, 1, 10), row(1, 4, 11)]))
        .await;
    let first = batch(&[row(1, 3, 20)]);
    assert_eq!(run.push(Right, &first).await, [(10, 20)]);

    let mut run = restored(&mut run, spec(StreamJoinType::Inner)).await;
    run.begin(NO_WATERMARK).await;
    let second = batch(&[row(1, 5, 21)]);
    assert_eq!(run.push(Right, &second).await, [(10, 21), (11, 21)]);
    // The match of this run left no marker.
    let error = refused(&mut run, spec(StreamJoinType::LeftOuter)).await;
    assert!(error.contains("another join type"), "{error}");
}

/// The bucket an eviction falls into keeps its rows in the store; a restart must not read them as held again.
#[tokio::test]
async fn a_restart_with_a_wider_interval_does_not_bring_evicted_rows_back() {
    for how in [StreamJoinType::Inner, StreamJoinType::LeftOuter] {
        let backend = Arc::new(MemoryBackend::new());
        let mut run = Run::new(join(how, &backend, 5)).await;
        run.begin(NO_WATERMARK).await;
        // A left row goes when the watermark passes its time by more than 10 seconds: 12 goes and 14 stays, both in
        // the bucket of 10 to 15.
        run.push(Left, &batch(&[row(1, 12, 10), row(1, 14, 11)]))
            .await;
        run.begin(23).await;
        let mut wider = join(how, &backend, 5);
        wider.bounds = JoinStateBounds {
            left: SideBound::Interval {
                lower: TimeEnd::inclusive(-60 * S),
                upper: TimeEnd::inclusive(0),
            },
            right: SideBound::Interval {
                lower: TimeEnd::inclusive(0),
                upper: TimeEnd::inclusive(60 * S),
            },
        };
        let mut again = restored(&mut run, wider).await;
        let outer = how == StreamJoinType::LeftOuter;
        let gone = if outer { vec![(10, NONE)] } else { Vec::new() };
        assert_eq!(returned(&mut run), gone, "{how:?}");

        again.begin(23).await;
        let matched = again.push(Right, &batch(&[row(1, 30, 20)])).await;
        assert_eq!(matched, [(11, 20)], "{how:?}");
        again.checkpoint().await;
        assert_eq!(returned(&mut again), [], "{how:?}");
    }
}

/// The left rows `lower..=upper` seconds away from a right row match it.
fn within(lower: i64, upper: i64) -> JoinStateBounds {
    let range = |lower, upper| SideBound::Interval {
        lower: TimeEnd::inclusive(lower * S),
        upper: TimeEnd::inclusive(upper * S),
    };
    JoinStateBounds {
        left: range(lower, upper),
        right: range(-upper, -lower),
    }
}

/// The old run's bound is for the old run's rows: what a run with a wider interval stores below it follows its own.
#[tokio::test]
async fn rows_after_a_restart_follow_the_new_interval_and_the_old_ones_stay_gone() {
    for how in [StreamJoinType::Inner, StreamJoinType::LeftOuter] {
        // At a watermark of 10 a left row before 18 or 20 is gone: a part of the bucket from 15 to 20, or all of it.
        for (lower, first) in [
            (8, BarrierKind::EpochOnly),
            (8, BarrierKind::Checkpoint),
            (10, BarrierKind::EpochOnly),
            (10, BarrierKind::Checkpoint),
        ] {
            let case = format!("{how:?}, {lower}, {first:?}");
            let outer = how == StreamJoinType::LeftOuter;
            let alone = |id| if outer { vec![(id, NONE)] } else { Vec::new() };
            let backend = Arc::new(MemoryBackend::new());
            let spec = |bounds| {
                let mut spec = join(how, &backend, 5);
                spec.bounds = bounds;
                spec
            };
            let mut run = Run::new(spec(within(lower, 20))).await;
            run.begin(NO_WATERMARK).await;
            run.push(Left, &batch(&[row(1, 17, 10), row(1, 20, 11)]))
                .await;
            run.begin(10).await;
            let mut again = restored(&mut run, spec(within(-10, 0))).await;
            assert_eq!(returned(&mut run), alone(10), "{case}");

            // On time, and below the old bound: in a bucket it passed, and in the one it fell into.
            again.begin(10).await;
            let rows = [row(1, 14, 12), row(1, 16, 13), row(2, 14, 14)];
            again.push(Left, &batch(&rows)).await;
            again.barrier(first).await;
            again.begin(10).await;
            let matched = again.push(Right, &batch(&[row(1, 20, 20)])).await;
            assert_eq!(matched, [(11, 20), (12, 20), (13, 20)], "{case}");

            for id in [21, 22] {
                again = restored(&mut again, spec(within(-10, 0))).await;
                // The inner join's old row stays in its bucket, noted as gone.
                let held = if outer { 4 } else { 5 };
                assert_eq!(again.committed(Left).await, held, "{case}");
                again.begin(10).await;
                let matched = again.push(Right, &batch(&[row(1, 20, id)])).await;
                assert_eq!(matched, [(11, id), (12, id), (13, id)], "{case}");
                assert_eq!(returned(&mut again), [], "{case}");
            }

            // The rows leave by the new interval, and only the one without a match is returned.
            again.begin(40).await;
            again.checkpoint().await;
            assert_eq!(returned(&mut again), alone(14), "{case}");
            assert_eq!(again.committed(Left).await, 0, "{case}");
        }
    }
}

/// Many old rows in the bucket the old bound fell into need no memory when a run with a wider interval takes over.
#[tokio::test]
async fn a_restart_with_a_wider_interval_fits_a_small_memory_limit() {
    const ROWS: i64 = 4_000;
    let backend = Arc::new(MemoryBackend::new());
    let spec = |bounds| {
        let mut spec = join(StreamJoinType::Inner, &backend, 100);
        spec.bounds = bounds;
        spec
    };
    let mut run = Run::new(spec(within(10, 60))).await;
    run.begin(NO_WATERMARK).await;
    let old: Vec<_> = (0..ROWS).map(|id| row(1, 25, id)).collect();
    run.push(Left, &batch(&old)).await;
    run.push(Left, &batch(&[row(1, 50, ROWS)])).await;
    // The rows at 25 go; their bucket, up to 100, stays.
    run.begin(20).await;
    let snapshots = run.checkpoint().await;

    let mut wider = spec(within(-40, 60));
    wider.restore = RestoreFrom::for_tests(&snapshots);
    let mut again = Run::with_memory(wider, Some(64 << 10)).await;
    again.epoch = run.epoch;
    again.budget = 16 << 10;
    again.begin(20).await;
    again.push(Left, &batch(&[row(1, 25, 9_000)])).await;
    let snapshots = again.checkpoint().await;
    again.begin(20).await;
    let right = batch(&[row(1, 30, 9_100)]);
    assert_eq!(
        again.push(Right, &right).await,
        [(ROWS, 9_100), (9_000, 9_100)]
    );

    // Wider once more: what either run evicted stays gone.
    let mut widest = spec(within(-90, 60));
    widest.restore = RestoreFrom::for_tests(&snapshots);
    let mut last = Run::with_memory(widest, Some(64 << 10)).await;
    last.epoch = again.epoch;
    last.budget = 16 << 10;
    last.begin(20).await;
    assert_eq!(
        last.push(Right, &right).await,
        [(ROWS, 9_100), (9_000, 9_100)]
    );
    last.begin(200).await;
    last.checkpoint().await;
    assert_eq!(last.committed(Left).await, 0);
}
