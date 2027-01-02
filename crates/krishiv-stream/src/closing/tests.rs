// SPDX-License-Identifier: Apache-2.0
//! What a run's end learns of its closed state, over a backend whose handles close as the test says.

use futures::future::{pending, ready};
use krishiv_exec::{ExecutorConfig, TokioClock, TokioExecutor};
use krishiv_memory::SystemClock;
use krishiv_state::{KeyGroup, MemoryBackend, StateSlot, key::encode_key};
use krishiv_types::stream::QueryId;

use super::*;
use crate::manifest::tests::sample;

/// How the handle of each opened range closes, and whether the open was allowed to stay in place.
#[derive(Debug, Default)]
struct Scripted {
    closes: Mutex<Vec<Close>>,
    in_place: Mutex<Vec<bool>>,
}

#[derive(Debug, Clone)]
enum Close {
    Holds(StateSnapshot),
    Unknown,
    Never,
}

struct Handle(Close);

impl StateBackend for Scripted {
    fn open<'a>(
        &'a self,
        _: &'a StateNamespace,
        _: u32,
        _: Range<u32>,
        _: &'a StateSlots,
        from: Option<Restore<'a>>,
    ) -> BoxFuture<'a, Result<Box<dyn StateHandle>>> {
        lock(&self.in_place).push(from.is_some_and(|r| r.in_place.is_some()));
        let close = lock(&self.closes).remove(0);
        Box::pin(async { Ok(Box::new(Handle(close)) as Box<dyn StateHandle>) })
    }

    fn verify<'a>(
        &'a self,
        _: &'a StateSnapshot,
        _: VerifyDepth,
    ) -> BoxFuture<'a, Result<(), VerifyError>> {
        Box::pin(async { Ok(()) })
    }

    fn sweep<'a>(&'a self, _: u32, _: &'a [StateSnapshot]) -> BoxFuture<'a, Result<SweepReport>> {
        Box::pin(async { Ok(SweepReport::default()) })
    }
}

impl StateHandle for Handle {
    fn multi_get<'a>(
        &'a self,
        _: &'a [KeyRef<'a>],
        _: EpochId,
    ) -> BoxFuture<'a, Result<Vec<Option<Bytes>>>> {
        Box::pin(async { gone() })
    }

    fn scan_range<'a>(
        &'a self,
        _: KeyRef<'a>,
        _: KeyRef<'a>,
        _: EpochId,
    ) -> BoxStream<'a, Result<(Bytes, Bytes)>> {
        stream::empty().boxed()
    }

    fn put(&mut self, _: Bytes, _: Bytes) {}

    fn delete(&mut self, _: Bytes) {}

    fn delete_range(&mut self, _: KeyRef<'_>, _: KeyRef<'_>) {}

    fn buffered_bytes(&self) -> usize {
        0
    }

    fn flush(&mut self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn commit_epoch(&mut self, _: EpochId) -> BoxFuture<'_, Result<StateSnapshot>> {
        Box::pin(async { gone() })
    }

    fn release(&mut self, _: EpochId) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    fn close(self: Box<Self>) -> BoxFuture<'static, Option<StateSnapshot>> {
        match self.0 {
            Close::Holds(snapshot) => Box::pin(ready(Some(snapshot))),
            Close::Unknown => Box::pin(ready(None)),
            Close::Never => Box::pin(pending()),
        }
    }
}

const NS: StateNamespace = StateNamespace {
    query: QueryId(7),
    operator: StateOperatorId(0),
};

fn range(partition: u32) -> Range<u32> {
    partition * 2048..(partition + 1) * 2048
}

/// A snapshot of the state of `partition`, of two.
async fn snapshot(partition: u32) -> StateSnapshot {
    let slots = StateSlots::new([StateSlot(0)], []);
    let backend = MemoryBackend::new();
    let mut handle = (backend.open(&NS, 0, range(partition), &slots, None).await).unwrap();
    let group = KeyGroup::new(range(partition).start).unwrap();
    handle.put(encode_key(group, StateSlot(0), b"k"), Bytes::new());
    handle.commit_epoch(EpochId(5)).await.unwrap()
}

/// The newest manifest, of epoch 5 with both partitions' snapshots.
async fn newest() -> Manifest {
    let mut manifest = sample();
    manifest.epoch = EpochId(5);
    let snapshots = vec![snapshot(0).await, snapshot(1).await];
    manifest.state = [(StateOperatorId(0), snapshots)].into();
    manifest
}

fn closing(closes: Vec<Close>) -> (Arc<Scripted>, ClosingBackend) {
    let inner = Arc::new(Scripted {
        closes: Mutex::new(closes),
        in_place: Mutex::default(),
    });
    let closing = ClosingBackend {
        inner: Arc::<Scripted>::clone(&inner),
        in_place: Some(InPlace {
            verify: None,
            max_ancestors: 0,
        }),
        opened: Mutex::default(),
        closer: Arc::new(Closer {
            executor: TokioExecutor::new(&ExecutorConfig::default()).unwrap(),
            class: WorkloadClass::Interactive,
            closed: Mutex::default(),
        }),
    };
    (inner, closing)
}

async fn open(closing: &ClosingBackend, partition: u32) -> Box<dyn StateHandle> {
    let restore = Restore {
        epoch: EpochId(4),
        snapshots: &[],
        in_place: None,
    };
    let slots = StateSlots::default();
    let opened = closing.open(&NS, 1, range(partition), &slots, Some(restore));
    opened.await.unwrap()
}

/// Opens and drops the two partitions, whose handles close as `closes` says.
async fn closed_at(closes: [Close; 2]) -> Option<u64> {
    let (_, closing) = closing(closes.into());
    drop((open(&closing, 0).await, open(&closing, 1).await));
    let clock = SystemClock::default();
    closing.closed_at(Some(&newest().await), &clock).await
}

#[tokio::test]
async fn the_epoch_is_known_only_when_every_state_closed_with_the_manifests_snapshot() {
    let (a, b) = (snapshot(0).await, snapshot(1).await);
    let holds = |s: &StateSnapshot| Close::Holds(s.clone());
    assert_eq!(closed_at([holds(&a), holds(&b)]).await, Some(5));
    assert_eq!(closed_at([holds(&a), Close::Unknown]).await, None);
    let mut older = b.clone();
    older.epoch = EpochId(4);
    assert_eq!(closed_at([holds(&a), holds(&older)]).await, None);
    assert_eq!(closed_at([holds(&a), holds(&a)]).await, None);
}

#[tokio::test]
async fn no_epoch_without_a_manifest_or_with_a_state_still_open() {
    let (a, b) = (snapshot(0).await, snapshot(1).await);
    let clock = SystemClock::default();
    let (_, both) = closing(vec![Close::Holds(a.clone()), Close::Holds(b.clone())]);
    drop((open(&both, 0).await, open(&both, 1).await));
    assert_eq!(both.closed_at(None, &clock).await, None);

    let (_, one) = closing(vec![Close::Holds(a), Close::Holds(b)]);
    let still_open = open(&one, 0).await;
    drop(open(&one, 1).await);
    assert_eq!(one.closed_at(Some(&newest().await), &clock).await, None);
    drop(still_open);
}

/// The paused clock jumps to the limit as soon as nothing else runs.
#[tokio::test(start_paused = true)]
async fn a_close_that_never_ends_is_given_up_at_the_limit() {
    let (_, closing) = closing(vec![Close::Never]);
    drop(open(&closing, 0).await);
    let before = TokioClock.now();
    let last = newest().await;
    assert_eq!(closing.closed_at(Some(&last), &TokioClock).await, None);
    assert!(TokioClock.now() - before >= CLOSE_LIMIT);
}

#[tokio::test]
async fn only_the_first_open_of_a_state_may_stay_in_its_instance() {
    let (inner, closing) = closing(vec![Close::Unknown; 3]);
    drop(open(&closing, 0).await);
    drop(open(&closing, 0).await);
    drop(open(&closing, 1).await);
    assert_eq!(*lock(&inner.in_place), [true, false, true]);
}
