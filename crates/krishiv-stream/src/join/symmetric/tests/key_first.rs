// SPDX-License-Identifier: Apache-2.0
//! The joins whose rows are stored key first, against a nested loop over the rows that were on time.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use krishiv_memory::{SpillConfig, SpillManager};

use super::*;

const TYPES: [StreamJoinType; 5] = [
    StreamJoinType::Inner,
    StreamJoinType::LeftOuter,
    StreamJoinType::RightOuter,
    StreamJoinType::FullOuter,
    StreamJoinType::LeftSemi,
];

/// The time condition of a join, next to `l.k = r.k`.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Shape {
    /// `l.t > r.t - 8`: the left side expires.
    LowerOnly,
    /// `l.t <= r.t + 5`: the right side expires.
    UpperOnly,
    /// None: nothing expires.
    NoTime,
    /// `r.t BETWEEN l.t AND l.t + 10`, and the right side has no watermark: nothing expires.
    OneWatermark,
}

const SHAPES: [Shape; 4] = [
    Shape::LowerOnly,
    Shape::UpperOnly,
    Shape::NoTime,
    Shape::OneWatermark,
];

impl Shape {
    fn holds(self, left: Option<i64>, right: Option<i64>) -> bool {
        let Some((l, r)) = left.zip(right) else {
            return self == Self::NoTime;
        };
        match self {
            Self::LowerOnly => l > r - 8,
            Self::UpperOnly => l <= r + 5,
            Self::NoTime => true,
            Self::OneWatermark => (l..=l + 10).contains(&r),
        }
    }

    fn expires(self, side: JoinSide) -> bool {
        matches!(
            (self, side),
            (Self::LowerOnly, Left) | (Self::UpperOnly, Right)
        )
    }

    fn late(self, side: JoinSide) -> bool {
        self != Self::OneWatermark || side == Left
    }

    /// Whether a row without a time takes part.
    fn keeps_null(self, how: StreamJoinType, side: JoinSide) -> bool {
        self == Self::NoTime || preserves(how, side)
    }
}

fn join(how: StreamJoinType, shape: Shape, backend: &Arc<MemoryBackend>) -> SymmetricJoinSpec {
    let mut spec = interval(backend);
    spec.join_type = how;
    let bounds = match shape {
        Shape::LowerOnly => (
            SideBound::LowerOnly {
                lower: TimeEnd::strict(-8 * S),
            },
            SideBound::UpperOnly {
                upper: TimeEnd::strict(8 * S),
            },
        ),
        Shape::UpperOnly => (
            SideBound::UpperOnly {
                upper: TimeEnd::inclusive(5 * S),
            },
            SideBound::LowerOnly {
                lower: TimeEnd::inclusive(-5 * S),
            },
        ),
        Shape::NoTime => (SideBound::None, SideBound::None),
        Shape::OneWatermark => (spec.bounds.left, spec.bounds.right),
    };
    (spec.bounds.left, spec.bounds.right) = bounds;
    for (side, input) in [(Left, &mut spec.left), (Right, &mut spec.right)] {
        let time = input.time.as_mut().expect("a time");
        time.late = shape.late(side);
        if shape.keeps_null(how, side) {
            time.null = NullTime::Keep;
        }
    }
    spec
}

/// A spill directory that goes with the test.
struct SpillDir {
    manager: Option<SpillManager>,
    dir: PathBuf,
}

impl SpillDir {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let next = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../target")
            .join(format!("stream-join-unit-{}-{next}", std::process::id()));
        let manager = SpillManager::open(&SpillConfig {
            dir: dir.clone(),
            ..SpillConfig::default()
        });
        Self {
            manager: Some(manager.expect("a spill manager")),
            dir,
        }
    }

    fn scope(&self) -> SpillScope {
        let manager = self.manager.as_ref().expect("a spill manager");
        manager.scope().expect("a spill scope")
    }
}

impl Drop for SpillDir {
    fn drop(&mut self) {
        drop(self.manager.take());
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// A sequence of numbers that looks random and is the same in every run.
struct Numbers(u64);

impl Numbers {
    fn below(&mut self, end: i64) -> i64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        i64::try_from((self.0 >> 8) % u64::try_from(end).expect("an end")).expect("a number")
    }

    fn one_in(&mut self, n: i64) -> bool {
        self.below(n) == 0
    }
}

/// What a run of the whole input returns: the pairs, and the rows of a preserved side without one that a last
/// watermark past every row expires.
fn expected(how: StreamJoinType, shape: Shape, on_time: &[Vec<Row>; 2]) -> Vec<(i64, i64)> {
    let [left, right] = on_time;
    // A NULL key is stored for its preserved side only, and Spark matches the two sides' in a full outer join.
    let keys = |l: &Row, r: &Row| l.0 == r.0 && (l.0.is_some() || how == StreamJoinType::FullOuter);
    let meet = |l: &Row, r: &Row| keys(l, r) && shape.holds(l.1, r.1);
    let mut rows = Vec::new();
    for l in left {
        let met = right.iter().filter(|r| meet(l, r)).map(|r| (l.2, r.2));
        if how == StreamJoinType::LeftSemi {
            rows.extend(met.take(1).map(|(l, _)| (l, NONE)));
        } else {
            rows.extend(met);
        }
    }
    let expires = |side, row: &Row| preserves(how, side) && shape.expires(side) && row.1.is_some();
    let alone = left
        .iter()
        .filter(|l| expires(Left, l) && !right.iter().any(|r| meet(l, r)));
    rows.extend(alone.map(|l| (l.2, NONE)));
    let alone = right
        .iter()
        .filter(|r| expires(Right, r) && !left.iter().any(|l| meet(l, r)));
    rows.extend(alone.map(|r| (NONE, r.2)));
    rows.sort_unstable();
    rows
}

/// Joins `batch` in slices, and moves the state to disk between some of their steps.
async fn push(
    run: &mut Run,
    ctx: &StreamTaskContext,
    numbers: &mut Numbers,
    side: JoinSide,
    batch: &Batch,
) -> Vec<(i64, i64)> {
    run.note(side, batch);
    let mut out = Vec::new();
    loop {
        let step = run
            .op
            .prefetch(side.input(), batch, run.budget, &mut run.local);
        let step = step.await.expect("prefetch");
        if numbers.one_in(6) {
            run.op
                .spill(ctx, usize::MAX, &mut run.local)
                .await
                .expect("a spill");
        }
        match run.op.process(side.input(), batch, &mut run.local) {
            Ok(OperatorOutput::NeedMoreInput(rows)) => {
                out.extend(rows.map(|b| pairs(&b)).unwrap_or_default());
            }
            other => panic!("process ended as {:?}", other.map(|_| ())),
        }
        if step == PrefetchStep::Ready {
            return out;
        }
        if numbers.one_in(6) {
            run.op
                .spill(ctx, usize::MAX, &mut run.local)
                .await
                .expect("a spill");
        }
    }
}

/// One random run, over epochs, checkpoints and restarts.
async fn random_run(how: StreamJoinType, shape: Shape, seed: u64) {
    let at = format!("{how:?} {shape:?} seed {seed}");
    let mut numbers = Numbers(seed);
    let dir = SpillDir::new();
    let backend = Arc::new(MemoryBackend::new());
    let spec = || {
        let mut spec = join(how, shape, &backend);
        spec.spill = Some(dir.scope());
        spec
    };
    let ctx = context(None);
    let mut run = Run::in_context(spec(), &ctx).await;
    let mut on_time = [Vec::new(), Vec::new()];
    let (mut got, mut now, mut id, mut watermark) = (Vec::new(), 0, 0, NO_WATERMARK);
    for _ in 0..14 {
        run.budget =
            [1, 300, 5_000, usize::MAX][usize::try_from(numbers.below(4)).expect("an index")];
        run.begin(watermark).await;
        for _ in 0..1 + numbers.below(3) {
            let side = if numbers.one_in(2) { Left } else { Right };
            let mut rows = Vec::new();
            for _ in 0..numbers.below(12) {
                let key = (!numbers.one_in(12)).then(|| numbers.below(4));
                let time = (!numbers.one_in(12)).then(|| now + numbers.below(24) - 18);
                rows.push((key, time, id));
                id += 1;
            }
            on_time[index(side)].extend(rows.iter().copied().filter(|row| match row.1 {
                Some(time) => !shape.late(side) || time > watermark,
                None => shape.keeps_null(how, side),
            }));
            got.extend(push(&mut run, &ctx, &mut numbers, side, &batch(&rows)).await);
        }
        if numbers.one_in(3) {
            run.op
                .spill(&ctx, usize::MAX, &mut run.local)
                .await
                .expect("a spill");
        }
        if numbers.one_in(2) {
            run.barrier(BarrierKind::EpochOnly).await;
        } else {
            let restore = run.checkpoint().await;
            if numbers.one_in(2) {
                let (epoch, returned, keys) = (run.epoch, run.returned, run.keys);
                let mut spec = spec();
                spec.restore = RestoreFrom::for_tests(&restore);
                run = Run::in_context(spec, &ctx).await;
                (run.epoch, run.returned, run.keys) = (epoch, returned, keys);
            }
        }
        now += numbers.below(9);
        watermark = watermark.max(now - 10);
    }
    run.begin(now + 1_000).await;
    run.checkpoint().await;
    got.extend(run.returned.iter().flat_map(pairs));
    got.sort_unstable();
    assert_eq!(got, expected(how, shape, &on_time), "{at}");

    for side in [Left, Right] {
        let null_key = |row: &&Row| row.0.is_some() || preserves(how, side);
        let rows = on_time[index(side)].iter().filter(null_key);
        let kept = rows.filter(|row| !shape.expires(side) || row.1.is_none());
        let kept = kept.count();
        let stored = run.stored(side).await;
        if how == StreamJoinType::LeftSemi && side == Left {
            assert!(stored <= kept, "{at}");
        } else {
            assert_eq!(stored, kept, "{at} {side:?}");
        }
    }
}

#[tokio::test]
async fn random_runs_join_as_a_nested_loop_does() {
    for shape in SHAPES {
        for how in TYPES {
            for seed in 1..=12_u64 {
                let seed = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
                random_run(how, shape, seed).await;
            }
        }
    }
}

/// The bytes a task's reservation has.
fn reserved(run: &mut Run) -> usize {
    let task = super::super::key_first::task_of(&mut run.local).expect("the join's state");
    task.reserved()
}

#[tokio::test]
async fn a_spill_frees_the_epochs_rows_and_they_still_join() {
    let dir = SpillDir::new();
    let mut spec = join(
        StreamJoinType::LeftOuter,
        Shape::LowerOnly,
        &Arc::new(MemoryBackend::new()),
    );
    spec.spill = Some(dir.scope());
    let ctx = context(None);
    let mut run = Run::in_context(spec, &ctx).await;
    run.begin(NO_WATERMARK).await;
    let left: Vec<Row> = (0..2_000).map(|id| row(id % 50, id % 20, id)).collect();
    run.push(Left, &batch(&left)).await;
    let before = reserved(&mut run);
    let freed = run.op.spill(&ctx, usize::MAX, &mut run.local).await;
    let freed = freed.expect("a spill");
    assert_eq!(reserved(&mut run), before - freed);
    assert!(freed * 10 > before * 8, "{freed} of {before} bytes");

    let right: Vec<Row> = (0..50).map(|key| row(key, 24, 10_000 + key)).collect();
    let first = left.iter().filter(|l| l.1 > Some(16)).count();
    assert_eq!(run.push(Right, &batch(&right)).await.len(), first);
    // Later rows of the epoch meet those on disk too.
    let right: Vec<Row> = (0..50).map(|key| row(key, 20, 20_000 + key)).collect();
    let matched = left.iter().filter(|l| l.1 > Some(12)).count();
    assert_eq!(run.push(Right, &batch(&right)).await.len(), matched);
    run.barrier(BarrierKind::EpochOnly).await;
    run.begin(1_000).await;
    run.barrier(BarrierKind::EpochOnly).await;
    let returned: usize = run.returned.iter().map(|b| b.data().num_rows()).sum();
    assert_eq!(returned, left.len() - matched);
}

#[tokio::test]
async fn state_with_other_bounds_is_refused() {
    let shapes = |first, second| {
        let backend = Arc::new(MemoryBackend::new());
        let inner = |shape| join(StreamJoinType::Inner, shape, &backend);
        (inner(first), inner(second))
    };
    let mut specs = vec![
        shapes(Shape::LowerOnly, Shape::UpperOnly),
        shapes(Shape::LowerOnly, Shape::NoTime),
        shapes(Shape::NoTime, Shape::LowerOnly),
    ];
    // From and to the layout by buckets.
    let backend = Arc::new(MemoryBackend::new());
    let other = join(StreamJoinType::Inner, Shape::LowerOnly, &backend);
    specs.push((interval(&backend), other));
    let backend = Arc::new(MemoryBackend::new());
    let other = join(StreamJoinType::Inner, Shape::LowerOnly, &backend);
    specs.push((other, interval(&backend)));
    for (at, (first, mut second)) in specs.into_iter().enumerate() {
        let mut run = Run::new(first).await;
        run.begin(NO_WATERMARK).await;
        run.push(Left, &batch(&[row(1, 1, 10)])).await;
        second.restore = RestoreFrom::for_tests(&run.checkpoint().await);
        let op = SymmetricJoin::new(second).expect("a join");
        let error = error(op.local_state(&context(None)).await);
        assert!(error.contains("other time bounds"), "{at}: {error}");
    }
}

#[tokio::test]
async fn an_outer_join_does_not_start_from_an_inner_ones_rows() {
    let backend = Arc::new(MemoryBackend::new());
    let spec = |how| join(how, Shape::LowerOnly, &backend);
    let mut run = Run::new(spec(StreamJoinType::LeftOuter)).await;
    run.begin(NO_WATERMARK).await;
    run.push(Left, &batch(&[row(1, 1, 10)])).await;
    let mut inner = spec(StreamJoinType::Inner);
    inner.restore = RestoreFrom::for_tests(&run.checkpoint().await);
    let mut again = Run::new(inner).await;
    again.epoch = run.epoch;
    again.begin(NO_WATERMARK).await;
    assert_eq!(
        again.push(Right, &batch(&[row(1, 2, 20)])).await,
        [(10, 20)]
    );
    let mut outer = spec(StreamJoinType::LeftOuter);
    outer.restore = RestoreFrom::for_tests(&again.checkpoint().await);
    let op = SymmetricJoin::new(outer).expect("a join");
    let error = error(op.local_state(&context(None)).await);
    assert!(error.contains("another join type"), "{error}");
}

/// As in the layout by buckets: a right row that the epoch evicts meets the left rows of earlier epochs only.
#[tokio::test]
async fn an_expiring_right_row_of_a_left_semi_join_matches_earlier_epochs_only() {
    for (first, second) in [(Left, Right), (Right, Left)] {
        let backend = Arc::new(MemoryBackend::new());
        let spec = join(StreamJoinType::LeftSemi, Shape::UpperOnly, &backend);
        let mut run = Run::new(spec).await;
        run.begin(NO_WATERMARK).await;
        run.push(Left, &batch(&[row(1, 15, 10)])).await;
        run.barrier(BarrierKind::EpochOnly).await;

        // Right rows up to 14.999 s are evicted.
        run.begin_with(0, 20).await;
        let left = batch(&[row(1, 16, 11), row(2, 16, 12)]);
        let right = batch(&[row(1, 14, 20), row(2, 15, 21)]);
        let mut rows = Vec::new();
        for side in [first, second] {
            let input = if side == Left { &left } else { &right };
            rows.extend(run.push(side, input).await);
        }
        rows.sort_unstable();
        assert_eq!(rows, [(10, NONE), (12, NONE)], "{first:?} first");
        assert_eq!(run.stored(Right).await, 1, "{first:?} first");
    }
}
