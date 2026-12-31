// SPDX-License-Identifier: Apache-2.0
//! The reads of one slice run together, and what comes of them is what reading them in turn gives.

use std::sync::atomic::{AtomicUsize, Ordering};

use futures::StreamExt;
use futures::stream::{self, BoxStream};
use krishiv_state::StateSnapshot;
use krishiv_state::{Restore, StateNamespace, StateSlots, SweepReport, VerifyDepth, VerifyError};

use super::*;

/// How many scans were open at once, over the scans of every handle of a [`Watched`] backend.
#[derive(Debug, Default)]
struct Scans {
    open: AtomicUsize,
    most: AtomicUsize,
}

/// A memory backend whose scans wait once before their first entry, as those of a remote store do.
#[derive(Debug)]
struct Watched {
    inner: MemoryBackend,
    scans: Arc<Scans>,
}

struct WatchedHandle {
    inner: Box<dyn StateHandle>,
    scans: Arc<Scans>,
}

impl StateBackend for Watched {
    fn open<'a>(
        &'a self,
        ns: &'a StateNamespace,
        generation: u32,
        groups: Range<u32>,
        slots: &'a StateSlots,
        from: Option<Restore<'a>>,
    ) -> BoxFuture<'a, Result<Box<dyn StateHandle>>> {
        Box::pin(async move {
            let inner = self.inner.open(ns, generation, groups, slots, from).await?;
            let scans = Arc::clone(&self.scans);
            Ok(Box::new(WatchedHandle { inner, scans }) as Box<dyn StateHandle>)
        })
    }

    fn verify<'a>(
        &'a self,
        snapshot: &'a StateSnapshot,
        depth: VerifyDepth,
    ) -> BoxFuture<'a, std::result::Result<(), VerifyError>> {
        self.inner.verify(snapshot, depth)
    }

    fn seal(
        &self,
        epoch: EpochId,
        snapshots: Vec<StateSnapshot>,
    ) -> BoxFuture<'_, Result<Vec<StateSnapshot>>> {
        self.inner.seal(epoch, snapshots)
    }

    fn sweep<'a>(
        &'a self,
        generation: u32,
        retained: &'a [StateSnapshot],
    ) -> BoxFuture<'a, Result<SweepReport>> {
        self.inner.sweep(generation, retained)
    }
}

impl StateHandle for WatchedHandle {
    fn multi_get<'a>(
        &'a self,
        keys: &'a [KeyRef<'a>],
        at: EpochId,
    ) -> BoxFuture<'a, Result<Vec<Option<Bytes>>>> {
        self.inner.multi_get(keys, at)
    }

    fn scan_range<'a>(
        &'a self,
        from: KeyRef<'a>,
        to: KeyRef<'a>,
        at: EpochId,
    ) -> BoxStream<'a, Result<(Bytes, Bytes)>> {
        let scans = Arc::clone(&self.scans);
        let wait = stream::once(async move {
            let open = scans.open.fetch_add(1, Ordering::SeqCst) + 1;
            scans.most.fetch_max(open, Ordering::SeqCst);
            tokio::task::yield_now().await;
            scans.open.fetch_sub(1, Ordering::SeqCst);
        });
        let wait = wait.filter_map(|()| std::future::ready(None));
        wait.chain(self.inner.scan_range(from, to, at)).boxed()
    }

    fn put(&mut self, key: Bytes, value: Bytes) {
        self.inner.put(key, value);
    }

    fn delete(&mut self, key: Bytes) {
        self.inner.delete(key);
    }

    fn delete_range(&mut self, from: KeyRef<'_>, to: KeyRef<'_>) {
        self.inner.delete_range(from, to);
    }

    fn buffered_bytes(&self) -> usize {
        self.inner.buffered_bytes()
    }

    fn flush(&mut self) -> BoxFuture<'_, Result<()>> {
        self.inner.flush()
    }

    fn commit_epoch(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<StateSnapshot>> {
        self.inner.commit_epoch(epoch)
    }

    fn release(&mut self, through: EpochId) -> BoxFuture<'_, ()> {
        self.inner.release(through)
    }
}

/// A join whose left side holds `left`, committed.
async fn over(how: StreamJoinType, left: &[Row]) -> (Run, Arc<Scans>) {
    let scans = Arc::new(Scans::default());
    let mut spec = interval(&Arc::new(MemoryBackend::new()));
    spec.join_type = how;
    spec.backend = Arc::new(Watched {
        inner: MemoryBackend::new(),
        scans: Arc::clone(&scans),
    });
    let mut run = Run::new(spec).await;
    run.begin(NO_WATERMARK).await;
    run.push(Left, &batch(left)).await;
    run.checkpoint().await;
    run.begin(NO_WATERMARK).await;
    scans.most.store(0, Ordering::SeqCst);
    (run, scans)
}

#[tokio::test]
async fn the_probes_of_a_slice_run_together_up_to_the_limit() {
    let left: Vec<Row> = (0..40).map(|key| row(key, 5, key)).collect();
    let right: Vec<Row> = (0..40).map(|key| row(key, 5, 100 + key)).collect();
    let expected: Vec<_> = (0..40).map(|key| (key, 100 + key)).collect();
    // With a budget for one share, or none, the reads take turns.
    for (budget, most) in [
        (usize::MAX, PROBE_CONCURRENCY),
        (4 * PROBE_SHARE, 4),
        (PROBE_SHARE, 1),
        (0, 1),
    ] {
        let (mut run, scans) = over(StreamJoinType::Inner, &left).await;
        run.budget = budget;
        let slices = run.slices(Right, &batch(&right)).await;
        // The rows of the batch come back in their order.
        assert_eq!(slices.concat(), expected, "budget {budget}");
        assert_eq!(scans.most.load(Ordering::SeqCst), most, "budget {budget}");
    }
}

/// Keys wide enough to pass their share of the budget among narrow ones, for every join type and both probing sides.
#[tokio::test]
async fn ranges_wider_than_their_share_join_as_in_turn() {
    use StreamJoinType::{FullOuter, Inner, LeftOuter, LeftSemi, RightOuter};
    // Keys 0, 7, 14 and 21 have 300 rows over three buckets, the others one; key 30 matches nothing.
    let mut stored: Vec<Row> = Vec::new();
    for key in 0..25 {
        for i in 0..if key % 7 == 0 { 300 } else { 1 } {
            stored.push(row(key, 5 + i % 3, 1_000 * key + i));
        }
    }
    // Two rows of each key, not next to each other.
    let probing: Vec<Row> = (0..2)
        .flat_map(|twice| (0..25).map(move |key| row(key, 7, 100_000 * (twice + 1) + key)))
        .chain([row(30, 7, 999_999)])
        .collect();
    for how in [Inner, LeftSemi, LeftOuter, RightOuter, FullOuter] {
        for side in [Left, Right] {
            let mut in_turn = None;
            for budget in [
                1,
                3 * PROBE_SHARE,
                10 * PROBE_SHARE,
                40 * PROBE_SHARE,
                usize::MAX,
            ] {
                // Both sides' times lie within the interval of each other.
                let (first, then) = match side {
                    Right => (&stored, probing.clone()),
                    Left => (
                        &stored,
                        probing.iter().map(|r| (r.0, Some(5), r.2)).collect(),
                    ),
                };
                let mut run = if side == Right {
                    over(how, first).await.0
                } else {
                    let (mut run, _) = over(how, &[]).await;
                    run.push(Right, &batch(first)).await;
                    run.checkpoint().await;
                    run.begin(NO_WATERMARK).await;
                    run
                };
                run.budget = budget;
                let slices = run.slices(side, &batch(&then)).await;
                if how == Inner {
                    let place = |pair: &(i64, i64)| {
                        let id = if side == Right { pair.1 } else { pair.0 };
                        then.iter().position(|r| r.2 == id)
                    };
                    for slice in &slices {
                        assert!(slice.is_sorted_by_key(place), "{side:?} budget {budget}");
                    }
                }
                let mut got = slices.concat();
                got.sort_unstable();
                // Everything expires: the preserved rows that no slice marked as matched come back.
                run.budget = usize::MAX;
                run.checkpoint().await;
                run.begin(1_000).await;
                run.checkpoint().await;
                let returned = std::mem::take(&mut run.returned);
                let mut unmatched: Vec<_> = returned.iter().flat_map(pairs).collect();
                unmatched.sort_unstable();
                assert!(got.len() >= 50, "{how:?} {side:?}: {}", got.len());
                let result = (got, unmatched);
                let expected = in_turn.get_or_insert_with(|| result.clone());
                assert!(*expected == result, "{how:?} {side:?} budget {budget}");
            }
        }
    }
}

/// The driver reserves the budget: however many reads run together, a slice passes it by one entry at most.
#[tokio::test]
async fn the_reads_of_a_slice_stay_within_its_budget() {
    // Each of the eleven buckets that a row probes holds more than one share.
    let left: Vec<Row> = (0..8)
        .flat_map(|key| (0..1_650).map(move |i| row(key, i % 11, 10_000 * key + i)))
        .collect();
    let right: Vec<Row> = (0..8).map(|key| row(key, 10, 100_000 + key)).collect();
    let right = batch(&right);
    let (mut run, scans) = over(StreamJoinType::Inner, &left).await;
    let budget = PROBE_CONCURRENCY * PROBE_SHARE;
    let mut joined = 0;
    loop {
        let input = Right.input();
        let step = run.op.prefetch(input, &right, budget, &mut run.local);
        let step = step.await.expect("prefetch");
        let task = task_of(&mut run.local).expect("the join's state");
        let pinned = &task.cursor.as_ref().expect("a slice").pinned;
        let bytes = |pair: &Pinned| pair.key.len() + pair.value.len();
        let most = pinned.iter().map(bytes).max().unwrap_or(0);
        let all: usize = pinned.iter().map(bytes).sum();
        assert!(all <= budget + most, "{all} bytes of {budget}");
        joined += pinned.len();
        run.op
            .process(input, &right, &mut run.local)
            .expect("process");
        if step == PrefetchStep::Ready {
            break;
        }
    }
    assert_eq!(joined, left.len());
    assert_eq!(scans.most.load(Ordering::SeqCst), PROBE_CONCURRENCY);
}
