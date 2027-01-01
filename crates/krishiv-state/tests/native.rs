// SPDX-License-Identifier: Apache-2.0
//! Cases of the shared state store that the shared suites (`conformance.rs`, `slots.rs`, `wide.rs`) cannot ask of
//! every backend: many handles in one store, spills, cuts and merges (own store design, T1 and T2).
#![cfg(all(feature = "native", feature = "test-store"))]
#![expect(clippy::unwrap_used, reason = "test code")]

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::TryStreamExt as _;
use krishiv_common::error::KrishivError;
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_state::key::{encode_key, slot_end, slot_start};
use krishiv_state::native::plain::PlainFiles;
use krishiv_state::native::{NativeBackend, NativeOptions};
use krishiv_state::{
    KeyGroup, KeyRef, Restore, StateBackend, StateHandle, StateNamespace, StateOperatorId,
    StateSlot, StateSlots, StateSnapshot, StateStore, VerifyDepth,
};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;

type Handle = Box<dyn StateHandle>;
type Rows = BTreeMap<Bytes, Bytes>;

const A: StateSlot = StateSlot(1);
const B: StateSlot = StateSlot(2);
const LAST: StateSlot = StateSlot(u16::MAX);

/// A new process on `store`, whose write buffer is full at `full_at` bytes.
fn process(store: &Arc<InMemory>, full_at: usize) -> NativeBackend {
    let files = PlainFiles::new(
        StateStore::for_tests(Arc::clone(store) as _),
        Path::from("q"),
    );
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    NativeBackend::new(Arc::new(files), pool, NativeOptions::default())
        .unwrap()
        .with_full_buffer_at(full_at)
}

/// A buffer that never fills up in these tests.
const ROOMY: usize = 64 << 20;

fn ns(operator: u32) -> StateNamespace {
    StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(operator),
    }
}

async fn try_open(
    backend: &NativeBackend,
    generation: u32,
    operator: u32,
    groups: Range<u32>,
    slots: &StateSlots,
    from: Option<(u64, &[StateSnapshot])>,
) -> Result<Handle, KrishivError> {
    let restore = from.map(|(epoch, snapshots)| Restore {
        epoch: EpochId(epoch),
        snapshots,
    });
    (backend.open(&ns(operator), generation, groups, slots, restore)).await
}

fn live(slots: &[StateSlot]) -> StateSlots {
    StateSlots::new(slots.iter().copied(), [])
}

fn group(g: u32) -> KeyGroup {
    KeyGroup::new(g).unwrap()
}

fn key(g: u32, slot: StateSlot, user: &str) -> Bytes {
    encode_key(group(g), slot, user.as_bytes())
}

fn value(v: impl std::fmt::Display) -> Bytes {
    Bytes::from(v.to_string())
}

/// Every row of `slot` in `groups`.
async fn rows(h: &dyn StateHandle, groups: Range<u32>, slot: StateSlot, epoch: u64) -> Rows {
    let mut all = Rows::new();
    for g in groups {
        let (from, to) = (slot_start(group(g), slot), slot_end(group(g), slot));
        let scan = h.scan_range(KeyRef(&from), KeyRef(&to), EpochId(epoch));
        all.extend(scan.try_collect::<Vec<_>>().await.unwrap());
    }
    all
}

/// Commits `epoch` in all handles and seals it.
async fn checkpoint(
    backend: &NativeBackend,
    epoch: u64,
    handles: &mut [&mut Handle],
) -> Vec<StateSnapshot> {
    let mut given = Vec::new();
    for h in handles {
        given.push(h.commit_epoch(EpochId(epoch)).await.unwrap());
    }
    backend.seal(EpochId(epoch), given).await.unwrap()
}

async fn paths(store: &InMemory) -> Vec<Path> {
    let all: Vec<_> = store.list(None).try_collect().await.unwrap();
    all.into_iter().map(|o| o.location).collect()
}

#[tokio::test]
async fn a_slot_belongs_to_one_operator_also_if_one_only_retires_it() {
    let retired = StateSlots::new([B], [A]);
    for (first, second) in [
        (live(&[A]), live(&[A])),
        (live(&[A]), retired.clone()),
        (retired.clone(), live(&[A])),
    ] {
        let backend = process(&Arc::default(), ROOMY);
        let _held = (try_open(&backend, 1, 0, 0..4, &first, None).await).unwrap();
        // Other key groups are free, the same ones are not.
        (try_open(&backend, 1, 1, 4..8, &second, None).await).unwrap();
        let refused = try_open(&backend, 1, 1, 3..5, &second, None).await;
        assert!(refused.is_err(), "{first:?} then {second:?}");
    }
}

#[tokio::test]
async fn the_rows_of_a_retired_slot_go_with_the_first_commit_for_good() {
    let store = Arc::default();
    let backend = process(&store, ROOMY);
    let mut h = (try_open(&backend, 1, 0, 0..4, &live(&[A, B]), None).await).unwrap();
    for g in 0..4 {
        h.put(key(g, A, "a"), value(g));
        h.put(key(g, B, "b"), value(g));
    }
    let one = checkpoint(&backend, 1, &mut [&mut h]).await;
    let before = rows(&*h, 0..4, B, 1).await;
    assert_eq!(before.len(), 4);

    let backend = process(&store, ROOMY);
    let slots = StateSlots::new([A], [B]);
    let mut h = (try_open(&backend, 2, 0, 0..4, &slots, Some((1, &one))).await).unwrap();
    assert_eq!(
        rows(&*h, 0..4, B, 1).await,
        before,
        "before the first commit"
    );
    let two = checkpoint(&backend, 2, &mut [&mut h]).await;
    assert_eq!(rows(&*h, 0..4, B, 2).await, Rows::new(), "after it");

    let backend = process(&store, ROOMY);
    let h = (try_open(&backend, 3, 0, 0..4, &live(&[A, B]), Some((2, &two))).await).unwrap();
    assert_eq!(rows(&*h, 0..4, B, 2).await, Rows::new(), "live again");
    assert_eq!(rows(&*h, 0..4, A, 2).await.len(), 4);
}

#[tokio::test]
async fn ranges_reach_the_end_of_the_last_slot_and_of_keys_of_ff() {
    let store = Arc::default();
    let backend = process(&store, ROOMY);
    let mut h = (try_open(&backend, 1, 0, 0..2, &live(&[A, B, LAST]), None).await).unwrap();
    let ff = [0xFF_u8; 300];
    for slot in [A, B, LAST] {
        for g in 0..2 {
            h.put(encode_key(group(g), slot, &ff), value("old"));
            h.put(encode_key(group(g), slot, &ff[..1]), value("old"));
        }
    }
    checkpoint(&backend, 1, &mut [&mut h]).await;
    for slot in [A, LAST] {
        let (from, to) = (slot_start(group(0), slot), slot_end(group(0), slot));
        h.delete_range(KeyRef(&from), KeyRef(&to));
    }
    let two = checkpoint(&backend, 2, &mut [&mut h]).await;
    let again = process(&store, ROOMY);
    let restored =
        (try_open(&again, 2, 0, 0..2, &live(&[A, B, LAST]), Some((2, &two))).await).unwrap();
    for h in [&h, &restored] {
        for (slot, g, left) in [
            (A, 0, 0),
            (LAST, 0, 0),
            (A, 1, 2),
            (B, 0, 2),
            (B, 1, 2),
            (LAST, 1, 2),
        ] {
            let found = rows(&**h, g..g + 1, slot, 2).await.len();
            assert_eq!(found, left, "{slot:?} in group {g}");
        }
    }
}

#[tokio::test]
async fn an_epoch_committed_before_the_seal_below_it_is_in_the_next_manifest() {
    let store = Arc::default();
    let backend = process(&store, ROOMY);
    let mut h = (try_open(&backend, 1, 0, 0..1, &live(&[A]), None).await).unwrap();
    h.put(key(0, A, "one"), value(1));
    let one = h.commit_epoch(EpochId(1)).await.unwrap();
    h.put(key(0, A, "two"), value(2));
    let two = h.commit_epoch(EpochId(2)).await.unwrap();
    let one = backend.seal(EpochId(1), vec![one]).await.unwrap();
    // Nobody writes any more.
    let two = backend.seal(EpochId(2), vec![two]).await.unwrap();
    for (epoch, snapshots) in [(1, &one), (2, &two)] {
        let again = process(&store, ROOMY);
        let h = try_open(&again, 2, 0, 0..1, &live(&[A]), Some((epoch, snapshots))).await;
        let found = rows(&*h.unwrap(), 0..1, A, epoch).await;
        assert_eq!(found.len() as u64, epoch);
    }
}

#[tokio::test]
async fn the_last_four_epochs_stay_readable_while_one_checkpoint_is_retained() {
    let store = Arc::default();
    let backend = process(&store, ROOMY);
    let mut h = (try_open(&backend, 1, 0, 0..1, &live(&[A]), None).await).unwrap();
    for epoch in 1..=40 {
        h.put(key(0, A, "same"), value(epoch));
        let sealed = checkpoint(&backend, epoch, &mut [&mut h]).await;
        h.release(EpochId(epoch - 1)).await;
        let read = async {
            for at in epoch.saturating_sub(3).max(1)..=epoch {
                let found = rows(&*h, 0..1, A, at).await;
                assert_eq!(found[&key(0, A, "same")], value(at), "at {at} of {epoch}");
                tokio::task::yield_now().await;
            }
        };
        let (swept, ()) = tokio::join!(backend.sweep(1, &sealed), read);
        assert_eq!(swept.unwrap().failed, 0);
    }
}

#[tokio::test]
async fn spills_that_are_deleted_again_before_every_seal_leave_no_files() {
    let store: Arc<InMemory> = Arc::default();
    let backend = process(&store, 1);
    let mut h = (try_open(&backend, 1, 0, 0..1, &live(&[A]), None).await).unwrap();
    let (from, to) = (slot_start(group(0), A), slot_end(group(0), A));
    for epoch in 1..=1_000 {
        h.put(key(0, A, "gone"), value(epoch));
        h.flush().await.unwrap();
        h.delete_range(KeyRef(&from), KeyRef(&to));
        checkpoint(&backend, epoch, &mut [&mut h]).await;
        h.release(EpochId(epoch.saturating_sub(1))).await;
    }
    assert_eq!(rows(&*h, 0..1, A, 1_000).await, Rows::new());
    // The deletes run in the background.
    let mut left = Vec::new();
    for _ in 0..200 {
        left = paths(&store).await;
        if left.len() < 100 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("{} files after 1,000 epochs without a row", left.len());
}

/// More range deletes than a manifest holds, some in spilled files, by a task that ended two checkpoints before.
#[tokio::test]
async fn the_cuts_of_an_ended_task_outlive_it_and_a_restart() {
    const KEYS: u64 = 5_000;
    let store = Arc::default();
    let backend = process(&store, 256 << 10);
    let mut stays = (try_open(&backend, 1, 0, 0..1, &live(&[A]), None).await).unwrap();
    let mut ends = (try_open(&backend, 1, 1, 0..1, &live(&[B]), None).await).unwrap();
    let mut expected = Rows::new();
    for i in 0..KEYS {
        for part in ["a", "z"] {
            ends.put(key(0, B, &format!("{i:05}{part}")), value(i));
        }
    }
    checkpoint(&backend, 1, &mut [&mut stays, &mut ends]).await;
    for i in 0..KEYS {
        // Between two rows that stay, so no two ranges join.
        ends.delete_range(
            KeyRef(&key(0, B, &format!("{i:05}a"))),
            KeyRef(&key(0, B, &format!("{i:05}b"))),
        );
        expected.insert(key(0, B, &format!("{i:05}z")), value(i));
        if i % 1_000 == 999 {
            let late = key(0, B, &format!("{i:05}zz"));
            ends.put(late.clone(), value("late"));
            expected.insert(late, value("late"));
            ends.flush().await.unwrap();
        }
    }
    let mut sealed = checkpoint(&backend, 2, &mut [&mut stays, &mut ends]).await;
    ends.close().await;
    for epoch in 3..=4 {
        stays.put(key(0, A, "on"), value(epoch));
        let own = stays.commit_epoch(EpochId(epoch)).await.unwrap();
        let ended = sealed.pop().unwrap();
        sealed = backend
            .seal(EpochId(epoch), vec![own, ended])
            .await
            .unwrap();
    }
    let again = process(&store, ROOMY);
    for snapshot in &sealed {
        again.verify(snapshot, VerifyDepth::Full).await.unwrap();
    }
    let from = &sealed[1..];
    let h = (try_open(&again, 2, 1, 0..1, &live(&[B]), Some((4, from))).await).unwrap();
    let found = rows(&*h, 0..1, B, 4).await;
    assert_eq!(found.len(), expected.len());
    assert!(found == expected, "the rows differ");
}

#[tokio::test]
async fn an_epoch_of_200_spills_and_ten_small_ones_after_it_all_end() {
    let store = Arc::default();
    let backend = process(&store, 1);
    let mut h = (try_open(&backend, 1, 0, 0..4, &live(&[A]), None).await).unwrap();
    let mut expected = Rows::new();
    let mut put = |h: &mut Handle, i: u32, v: &str| {
        let k = key(i % 4, A, &format!("{:03}", i % 70));
        h.put(k.clone(), value(v));
        expected.insert(k, value(v));
    };
    for i in 0..200 {
        put(&mut h, i, &format!("spill {i}"));
        put(&mut h, i + 31, &format!("spill {i}, second"));
        h.flush().await.unwrap();
    }
    let run = async {
        checkpoint(&backend, 1, &mut [&mut h]).await;
        for epoch in 2..=11 {
            put(
                &mut h,
                u32::try_from(epoch).unwrap(),
                &format!("epoch {epoch}"),
            );
            checkpoint(&backend, epoch, &mut [&mut h]).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();
    assert_eq!(rows(&*h, 0..4, A, 11).await, expected);
}

/// The first epoch is 0, which must not pass for "no cuts applied" or for "the cuts of epoch 0 applied".
#[tokio::test]
async fn rows_cut_between_two_spills_of_epoch_0_stay_deleted() {
    let store = Arc::default();
    let backend = process(&store, 1);
    let mut h = (try_open(&backend, 1, 0, 0..1, &live(&[A]), None).await).unwrap();
    for user in ["a", "m", "z"] {
        h.put(key(0, A, user), value("first"));
    }
    h.flush().await.unwrap();
    h.delete_range(KeyRef(&key(0, A, "m")), KeyRef(&key(0, A, "n")));
    h.put(key(0, A, "q"), value("second"));
    h.flush().await.unwrap();
    let users = ["a", "q", "z"];
    let mut expected: Rows = users
        .map(|user| {
            let written = if user == "q" { "second" } else { "first" };
            (key(0, A, user), value(written))
        })
        .into();

    let given = h.commit_epoch(EpochId(0)).await.unwrap();
    assert_eq!(rows(&*h, 0..1, A, 0).await, expected, "before the seal");
    let mut sealed = backend.seal(EpochId(0), vec![given]).await.unwrap();
    assert_eq!(rows(&*h, 0..1, A, 0).await, expected, "after the seal");
    let again = process(&store, ROOMY);
    let restarted = try_open(&again, 2, 0, 0..1, &live(&[A]), Some((0, &sealed))).await;
    let found = rows(&*restarted.unwrap(), 0..1, A, 0).await;
    assert_eq!(found, expected, "after a restart");

    // Enough files for merges, which the next seals take in.
    for epoch in 1..=40 {
        let user = format!("x{epoch}");
        h.put(key(0, A, &user), value(epoch));
        expected.insert(key(0, A, &user), value(epoch));
        sealed = checkpoint(&backend, epoch, &mut [&mut h]).await;
        h.release(EpochId(epoch - 1)).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(rows(&*h, 0..1, A, epoch).await, expected, "epoch {epoch}");
    }
    let mut left = usize::MAX;
    for _ in 0..200 {
        left = paths(&store).await.len();
        if left < 30 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(left < 30, "{left} files: nothing was merged");
    let again = process(&store, ROOMY);
    let restarted = try_open(&again, 3, 0, 0..1, &live(&[A]), Some((40, &sealed))).await;
    let found = rows(&*restarted.unwrap(), 0..1, A, 40).await;
    assert_eq!(found, expected, "after merges and a restart");
}
