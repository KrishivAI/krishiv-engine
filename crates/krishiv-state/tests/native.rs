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
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use krishiv_state::key::{KEY_HEAD_BYTES, encode_key, slot_end, slot_start};
use krishiv_state::native::files::StateFiles as _;
use krishiv_state::native::plain::PlainFiles;
use krishiv_state::native::{NativeBackend, NativeOptions};
use krishiv_state::{
    KeyGroup, KeyRef, MAX_KEY_BYTES, MemoryBackend, Restore, StateBackend, StateHandle,
    StateNamespace, StateOperatorId, StateSlot, StateSlots, StateSnapshot, StateStore, VerifyDepth,
};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;

#[path = "faults/store.rs"]
#[expect(dead_code, reason = "shared with `faults.rs`, which uses the rest")]
mod faulty;

use faulty::{Faulty, Mode};

type Handle = Box<dyn StateHandle>;
type Rows = BTreeMap<Bytes, Bytes>;

const A: StateSlot = StateSlot(1);
const B: StateSlot = StateSlot(2);
const LAST: StateSlot = StateSlot(u16::MAX);

/// A new process on `store`, whose write buffer is full at `full_at` bytes.
fn process(store: &Arc<InMemory>, full_at: usize) -> NativeBackend {
    process_in(store, full_at, TreePool::new(&MemoryConfig::default()))
}

/// The same with its memory in `pool`.
fn process_in(store: &Arc<InMemory>, full_at: usize, pool: Arc<dyn MemoryPool>) -> NativeBackend {
    let files = PlainFiles::new(
        StateStore::for_tests(Arc::clone(store) as _),
        Path::from("q"),
    );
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

/// Random rows and ranges against a map, over restarts. Each process ends with an epoch of range deletes alone, more than
/// a manifest holds, so they go to files that have no rows and are newer than the rows they hide. The next process
/// writes some of those keys again, with enough spills for merges.
#[tokio::test]
async fn files_of_cuts_newer_than_the_rows_hide_what_a_map_loses() {
    for seed in 1..=6 {
        cuts_newer_than_rows(seed).await;
    }
}

async fn cuts_newer_than_rows(seed: u64) {
    const KEYS: u64 = 9_000;
    const GENERATIONS: u32 = 4;
    let mut x = seed;
    let mut random = move |below: u64| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        (x >> 8) % below
    };
    // No user key in both groups, for the same range of two groups is one.
    let user = |i: u64| key(u32::from(i % 2 == 1), B, &format!("{i:05}"));
    let store = Arc::default();
    let mut expected = Rows::new();
    let mut last: Option<(u64, Vec<StateSnapshot>)> = None;
    let mut epoch = 0;
    for generation in 1..=GENERATIONS {
        let backend = process(&store, 256 << 10);
        let from = last.as_ref().map(|(epoch, s)| (*epoch, &s[..]));
        let mut h = (try_open(&backend, generation, 1, 0..2, &live(&[B]), from).await).unwrap();
        if let Some((epoch, _)) = last {
            let found = rows(&*h, 0..2, B, epoch).await;
            assert!(found == expected, "seed {seed}: rows after a restart");
        }
        for _ in 0..3 + random(3) {
            epoch += 1;
            for n in 0..1_500 {
                let (at, row) = (user(random(KEYS)), noise(random(1 << 40), 256));
                h.put(at.clone(), row.clone());
                expected.insert(at, row);
                if n % 300 == 299 {
                    // Two keys of one key group, so that the range is not empty by its group.
                    let from = random(KEYS - 200);
                    let (from, to) = (user(from), user(from + 2 * random(100)));
                    h.delete_range(KeyRef(&from), KeyRef(&to));
                    expected.retain(|k, _| *k < from || *k >= to);
                    h.flush().await.unwrap();
                }
            }
            checkpoint(&backend, epoch, &mut [&mut h]).await;
            let found = rows(&*h, 0..2, B, epoch).await;
            assert!(found == expected, "seed {seed}: rows of epoch {epoch}");
        }

        // Every other key of a group, so no two ranges join. Each has a row, for a range without one is not kept.
        epoch += 1;
        let odd = 2 * random(2);
        let gone = (0..KEYS).filter(|i| i % 4 / 2 * 2 == odd).map(&user);
        let gone: Vec<Bytes> = gone.collect();
        assert!(gone.len() > 4_096);
        for at in &gone {
            h.put(at.clone(), value(epoch));
        }
        checkpoint(&backend, epoch, &mut [&mut h]).await;
        epoch += 1;
        let data_files = async |store: &InMemory| {
            let all = paths(store).await;
            all.iter().filter(|p| p.as_ref().contains("/f/")).count()
        };
        let before = data_files(&store).await;
        for at in &gone {
            let to = [&at[..], &[0]].concat();
            h.delete_range(KeyRef(at), KeyRef(&to));
            expected.remove(at);
        }
        let ended = h.commit_epoch(EpochId(epoch)).await.unwrap();
        h.close().await;
        let sealed = backend.seal(EpochId(epoch), vec![ended]).await.unwrap();
        assert!(
            data_files(&store).await > before,
            "seed {seed}: no file of cuts"
        );
        last = Some((epoch, sealed));
    }
    let (epoch, sealed) = last.unwrap();
    let again = process(&store, ROOMY);
    again.verify(&sealed[0], VerifyDepth::Full).await.unwrap();
    let from = Some((epoch, &sealed[..]));
    let h = try_open(&again, GENERATIONS + 1, 1, 0..2, &live(&[B]), from).await;
    let found = rows(&*h.unwrap(), 0..2, B, epoch).await;
    assert!(!expected.is_empty());
    assert!(found == expected, "seed {seed}: rows at the end");
}

/// The same for a task that ended in an epoch without a checkpoint: the next one takes what it committed, and the restart
/// comes after a release and a sweep.
#[tokio::test]
async fn the_cuts_of_a_task_that_ended_between_checkpoints_outlive_it() {
    const KEYS: u64 = 5_000;
    let store = Arc::default();
    let backend = process(&store, 256 << 10);
    let mut stays = (try_open(&backend, 1, 0, 0..1, &live(&[A]), None).await).unwrap();
    let mut ends = (try_open(&backend, 1, 1, 0..1, &live(&[B]), None).await).unwrap();
    let user = |i: u64, part: &str| key(0, B, &format!("{i:05}{part}"));
    for i in 0..KEYS {
        ends.put(user(i, "a"), value(i));
        ends.put(user(i, "z"), value(i));
    }
    checkpoint(&backend, 1, &mut [&mut stays, &mut ends]).await;
    for i in 0..KEYS {
        ends.delete_range(KeyRef(&user(i, "a")), KeyRef(&user(i, "b")));
        if i % 1_000 == 999 {
            ends.put(user(i, "zz"), value("late"));
            ends.flush().await.unwrap();
        }
    }
    // Nobody seals epoch 2.
    let mut ended = ends.commit_epoch(EpochId(2)).await.unwrap();
    ends.close().await;
    let mut sealed = Vec::new();
    for epoch in 3..=5 {
        stays.put(key(0, A, "on"), value(epoch));
        let own = stays.commit_epoch(EpochId(epoch)).await.unwrap();
        sealed = (backend.seal(EpochId(epoch), vec![own, ended]).await).unwrap();
        ended = sealed[1].clone();
    }
    stays.release(EpochId(4)).await;
    stays.close().await;

    let again = process(&store, ROOMY);
    let from = Some((5, &sealed[1..]));
    let h = (try_open(&again, 2, 1, 0..1, &live(&[B]), from).await).unwrap();
    let other = try_open(&again, 2, 0, 0..1, &live(&[A]), Some((5, &sealed[..1]))).await;
    again.sweep(2, &sealed).await.unwrap();
    let on = rows(&*other.unwrap(), 0..1, A, 5).await;
    assert_eq!(on, Rows::from([(key(0, A, "on"), value(5))]));
    let mut expected: Rows = (0..KEYS).map(|i| (user(i, "z"), value(i))).collect();
    expected.extend(
        (999..KEYS)
            .step_by(1_000)
            .map(|i| (user(i, "zz"), value("late"))),
    );
    let found = rows(&*h, 0..1, B, 5).await;
    assert_eq!(found.len(), expected.len());
    assert!(found == expected, "the rows differ");
}

/// While the seal of epoch 1 is held back, one task ends and another gets late rows, both with spills. Each of the two
/// checkpoints then has its own rows.
#[tokio::test]
async fn late_rows_and_an_ended_task_during_a_seal_are_in_the_next_checkpoint() {
    let store: Arc<InMemory> = Arc::default();
    let backend = process(&store, 1);
    let mut stays = (try_open(&backend, 1, 0, 0..2, &live(&[A]), None).await).unwrap();
    let mut ends = (try_open(&backend, 1, 1, 0..2, &live(&[B]), None).await).unwrap();
    for (h, slot) in [(&mut stays, A), (&mut ends, B)] {
        for g in 0..2 {
            h.put(key(g, slot, "early"), value(1));
            h.put(key(g, slot, "goes"), value(1));
        }
        h.flush().await.unwrap();
    }
    let first = vec![
        stays.commit_epoch(EpochId(1)).await.unwrap(),
        ends.commit_epoch(EpochId(1)).await.unwrap(),
    ];
    let mut second = Vec::new();
    for (h, slot) in [(&mut stays, A), (&mut ends, B)] {
        for g in 0..2 {
            h.put(key(g, slot, "late"), value(2));
            h.delete(key(g, slot, "goes"));
            h.flush().await.unwrap();
        }
        second.push(h.commit_epoch(EpochId(2)).await.unwrap());
    }
    ends.close().await;
    let first = backend.seal(EpochId(1), first).await.unwrap();
    let second = backend.seal(EpochId(2), second).await.unwrap();

    for (epoch, sealed, users) in [
        (1, &first, ["early", "goes"]),
        (2, &second, ["early", "late"]),
    ] {
        let again = process(&store, ROOMY);
        for (operator, slot) in [(0, A), (1, B)] {
            let from = std::slice::from_ref(&sealed[operator as usize]);
            let h = try_open(
                &again,
                2,
                operator,
                0..2,
                &live(&[slot]),
                Some((epoch, from)),
            )
            .await;
            let found = rows(&*h.unwrap(), 0..2, slot, epoch).await;
            let expected: Vec<_> = (0..2)
                .flat_map(|g| users.map(|user| key(g, slot, user)))
                .collect();
            assert_eq!(found.into_keys().collect::<Vec<_>>(), expected);
        }
    }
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

/// A pool of 512 MiB and what takes the rest of it, for other users, once a store is open.
fn small_pool() -> (Arc<TreePool>, impl FnOnce() -> Reservation) {
    const LIMIT: usize = 512 << 20;
    let pool = TreePool::new(&MemoryConfig {
        limit: Some(LIMIT),
        quantum: 1,
        spill_scratch_reserve: 0,
        ..MemoryConfig::default()
    });
    let same = Arc::clone(&pool);
    let fill = move || {
        let id = same.register("other users", None);
        let rest = LIMIT - same.reserved();
        let mut others = Reservation::new(same, id);
        others.try_grow(rest).unwrap();
        others
    };
    (pool, fill)
}

/// `bytes` bytes that do not compress.
fn noise(seed: u64, bytes: usize) -> Bytes {
    let mut x = seed.wrapping_mul(2) | 1;
    let words = std::iter::repeat_with(|| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x.to_le_bytes()
    });
    words.flatten().take(bytes).collect()
}

/// One epoch of `spills` spilled files with rows of `row_bytes`, then ten small epochs, while other users hold all the
/// rest of the pool.
async fn spills_with_a_full_pool(spills: u32, row_bytes: usize) {
    let store = Arc::default();
    let (pool, fill) = small_pool();
    let backend = process_in(&store, 1, pool);
    let mut h = (try_open(&backend, 1, 0, 0..4, &live(&[A]), None).await).unwrap();
    let others = fill();
    let mut expected = Rows::new();
    for i in 0..spills {
        let (k, v) = (
            key(i % 4, A, &format!("{:03}", i % 7)),
            noise(i.into(), row_bytes),
        );
        h.put(k.clone(), v.clone());
        expected.insert(k, v);
        h.flush().await.unwrap();
    }
    let run = async {
        checkpoint(&backend, 1, &mut [&mut h]).await;
        for epoch in 2..=11 {
            let k = key(1, A, "small");
            h.put(k.clone(), value(epoch));
            expected.insert(k, value(epoch));
            checkpoint(&backend, epoch, &mut [&mut h]).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(120), run)
        .await
        .unwrap();
    let small = key(1, A, "small");
    let found = h.multi_get(&[KeyRef(&small)], EpochId(11)).await.unwrap();
    assert_eq!(found, [Some(value(11))]);
    // A reader has to hold a large row itself, so the pool must have room for it (design, section 7).
    drop(others);
    for (k, v) in &expected {
        let found = h.multi_get(&[KeyRef(k)], EpochId(11)).await.unwrap();
        assert!(found == [Some(v.clone())], "{k:?} differs");
    }
}

#[tokio::test]
async fn an_epoch_of_200_spills_ends_with_a_full_pool() {
    spills_with_a_full_pool(200, 1_000).await;
}

#[tokio::test]
async fn an_epoch_of_spilled_rows_of_20_mib_ends_with_a_full_pool() {
    spills_with_a_full_pool(12, 20 << 20).await;
}

/// 300 files, range deletes and rows of 200 slots, all with keys of the greatest length that differ only at the end.
#[tokio::test]
async fn long_keys_of_many_slots_stay_out_of_the_manifest() {
    const SLOTS: u16 = 200;
    let store = Arc::default();
    let backend = process(&store, 1);
    let slots = live(&(0..SLOTS).map(StateSlot).collect::<Vec<_>>());
    let mut h = (try_open(&backend, 1, 0, 0..1, &slots, None).await).unwrap();
    let long = |i: u16| {
        key(
            0,
            StateSlot(i % SLOTS),
            &format!("{}{i:05}", "k".repeat(65_526)),
        )
    };
    assert_eq!(long(0).len(), 65_535);
    let mut expected = Rows::new();
    for i in 0..300 {
        h.put(long(i), value(i));
        expected.insert(long(i), value(i));
        if let Some(old) = i.checked_sub(SLOTS + 50) {
            h.delete_range(KeyRef(&long(old)), KeyRef(&long(old + 1_000)));
            // The range also holds the key 200 further on, in the same slot.
            expected.retain(|k, _| !(long(old)..long(old + 1_000)).contains(k));
        }
        h.flush().await.unwrap();
    }
    let sealed = checkpoint(&backend, 1, &mut [&mut h]).await;
    let all: Vec<_> = store.list(None).try_collect().await.unwrap();
    let manifest = (all.iter()).filter(|o| o.location.as_ref().contains("/m/"));
    let largest = manifest.map(|o| o.size).max().unwrap();
    assert!(largest < 1 << 20, "a manifest of {largest} bytes");

    let again = process(&store, ROOMY);
    let new = (try_open(&again, 2, 0, 0..1, &slots, Some((1, &sealed))).await).unwrap();
    for h in [&h, &new] {
        let mut found = Rows::new();
        for slot in 0..SLOTS {
            found.extend(rows(&**h, 0..1, StateSlot(slot), 1).await);
        }
        assert!(found == expected, "{} of {}", found.len(), expected.len());
    }
}

/// A sweep that gets no memory for the manifests deletes nothing, and the next one does the work.
#[tokio::test]
async fn a_sweep_with_a_full_pool_deletes_nothing() {
    let store = Arc::default();
    let first = process(&store, ROOMY);
    let mut h = (try_open(&first, 1, 0, 0..4, &live(&[A]), None).await).unwrap();
    let mut retained = Vec::new();
    for epoch in 1..=4 {
        h.put(key(0, A, "a"), value(epoch));
        retained.extend(checkpoint(&first, epoch, &mut [&mut h]).await);
    }
    drop(h);
    // Epoch 4 is not retained: its manifest and its file can go.
    retained.truncate(3);

    let (pool, fill) = small_pool();
    let next = process_in(&store, ROOMY, pool);
    let before = paths(&store).await;
    let others = fill();
    next.sweep(2, &retained).await.unwrap_err();
    assert_eq!(paths(&store).await, before);
    drop(others);
    let report = next.sweep(2, &retained).await.unwrap();
    assert_eq!((report.files_deleted, report.failed), (2, 0));
    for (snapshot, epoch) in retained.iter().zip([1, 2, 3]) {
        let again = process(&store, ROOMY);
        let from = Some((epoch, std::slice::from_ref(snapshot)));
        let h = (try_open(&again, 2, 0, 0..4, &live(&[A]), from).await).unwrap();
        let found = rows(&*h, 0..4, A, epoch).await;
        assert_eq!(found, Rows::from([(key(0, A, "a"), value(epoch))]));
    }
}

/// Range deletes whose bounds are longer than a key can be, empty ones and reversed ones, while other users hold the rest
/// of the pool: the same rows go as in the memory backend. Each range has a key group of its own.
#[tokio::test]
async fn bounds_of_any_length_delete_what_they_delete_in_memory() {
    const USER: usize = MAX_KEY_BYTES - KEY_HEAD_BYTES;
    const HUGE: usize = 20 << 20;
    let filled = |first: u8, fill: u8, len: usize| {
        let mut user = vec![fill; len];
        user[0] = first;
        user
    };
    let a = vec![b'a'];
    let ranges = [
        (a.clone(), filled(b'x', 0xFF, HUGE)),
        (a.clone(), filled(0xFF, 0xFF, USER + 1)),
        (a.clone(), filled(0xFF, 0xFF, HUGE)),
        (a.clone(), filled(b'x', 0, USER + 1)),
        (filled(b'm', 0xFF, HUGE), vec![b'y']),
        (filled(b'm', 0, USER + 1), vec![b'y']),
        (a.clone(), a.clone()),
        (vec![b'y'], a),
    ];
    let count = u32::try_from(ranges.len()).unwrap();
    let slots = live(&[A, B, LAST]);
    let store = Arc::default();
    let (pool, fill) = small_pool();
    let backend = process_in(&store, 1, pool);
    let mut ours = (try_open(&backend, 1, 0, 0..count + 1, &slots, None).await).unwrap();
    let memory = MemoryBackend::new();
    let mut model = (memory.open(&ns(0), 1, 0..count + 1, &slots, None).await).unwrap();
    let others = fill();

    for g in 0..=count {
        for slot in [A, B, LAST] {
            for first in [b'a', b'm', b'x', b'y', 0xFF] {
                for user in [
                    vec![first],
                    filled(first, 0, USER),
                    filled(first, 0xFF, USER),
                ] {
                    let k = encode_key(group(g), slot, &user);
                    for h in [&mut ours, &mut model] {
                        h.put(k.clone(), value(g));
                    }
                }
            }
        }
        ours.flush().await.unwrap();
    }
    let sealed = async {
        checkpoint(&backend, 1, &mut [&mut ours]).await;
        for h in [&mut ours, &mut model] {
            for (g, (from, to)) in (0..).zip(&ranges) {
                for slot in [A, LAST] {
                    let [from, to] = [from, to].map(|user| encode_key(group(g), slot, user));
                    h.delete_range(KeyRef(&from), KeyRef(&to));
                }
            }
            let (from, to) = (slot_start(group(count), B), slot_start(group(count), A));
            h.delete_range(KeyRef(&from), KeyRef(&to));
        }
        checkpoint(&backend, 2, &mut [&mut ours]).await
    };
    let sealed = tokio::time::timeout(Duration::from_secs(120), sealed)
        .await
        .unwrap();
    for epoch in [1, 2] {
        model.commit_epoch(EpochId(epoch)).await.unwrap();
    }
    drop(others);

    let again = process(&store, ROOMY);
    let restored = try_open(&again, 2, 0, 0..count + 1, &slots, Some((2, &sealed))).await;
    let restored = restored.unwrap();
    let mut left = Vec::new();
    for g in 0..=count {
        for slot in [A, B, LAST] {
            let expected = rows(&*model, g..g + 1, slot, 2).await;
            for h in [&ours, &restored] {
                let found = rows(&**h, g..g + 1, slot, 2).await;
                assert!(found == expected, "{slot:?} in group {g}");
            }
            if slot == A {
                left.push(expected.len());
            }
        }
    }
    // Of 15 rows a slot: what each range leaves, so that the model is not wrong in the same way.
    assert_eq!(left, [6, 0, 0, 7, 12, 11, 15, 15, 15]);
}

/// Two stores, one with merged files and one with a single old file, joined by a rescale, then 70 newer files over both.
#[tokio::test]
async fn seventy_files_over_two_joined_stores_end() {
    let store = Arc::default();
    let (left, right) = (process(&store, ROOMY), process(&store, ROOMY));
    let mut l = (try_open(&left, 1, 0, 0..1, &live(&[A]), None).await).unwrap();
    let mut r = (try_open(&right, 1, 0, 1..2, &live(&[A]), None).await).unwrap();
    let mut expected = Rows::new();
    let mut put = |h: &mut Handle, g: u32, i: u64, v: &str| {
        let k = key(g, A, &format!("{i:03}"));
        h.put(k.clone(), value(v));
        expected.insert(k, value(v));
    };
    for i in 0..100 {
        put(&mut r, 1, i, "old");
    }
    let mut from = checkpoint(&right, 1, &mut [&mut r]).await;
    for epoch in 1..=20 {
        for i in 0..20 {
            put(&mut l, 0, epoch * 5 + i, &format!("left {epoch}"));
        }
        let sealed = checkpoint(&left, epoch, &mut [&mut l]).await;
        if epoch == 20 {
            from.extend(sealed);
        }
        // The merges run beside the epochs.
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    drop((l, r));

    let joined = process(&store, 1);
    let mut h = (try_open(&joined, 2, 0, 0..2, &live(&[A]), Some((20, &from))).await).unwrap();
    for i in 0..70 {
        put(&mut h, 0, i, &format!("new {i}"));
        put(&mut h, 1, i + 7, &format!("new {i}"));
        h.flush().await.unwrap();
    }
    let run = async {
        for epoch in 21..=24 {
            put(&mut h, 0, epoch, "last");
            checkpoint(&joined, epoch, &mut [&mut h]).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .unwrap();
    assert_eq!(rows(&*h, 0..2, A, 24).await, expected);
}

/// Three operators over `epochs` epochs on `store`, in a new process after every fourth one. Every step must succeed at
/// its first call, and every start must see exactly the rows of the last checkpoint.
async fn run_with_restarts(store: &Faulty, epochs: u64) {
    let mut expected = vec![Rows::new(); 3];
    let mut last: Vec<StateSnapshot> = Vec::new();
    let mut epoch = 0;
    for generation in 1.. {
        let files = PlainFiles::new(
            StateStore::for_tests(Arc::new(store.clone())),
            Path::from("q"),
        );
        let pool = TreePool::new(&MemoryConfig::default());
        let backend = NativeBackend::new(Arc::new(files), pool, NativeOptions::default())
            .unwrap()
            .with_full_buffer_at(4 << 10);
        let mut handles = Vec::new();
        for operator in 0..3 {
            let slot = StateSlot(u16::try_from(operator).unwrap() + 1);
            let from = last.get(operator as usize).map(std::slice::from_ref);
            let from = from.map(|s| (epoch, s));
            let h = try_open(&backend, generation, operator, 0..2, &live(&[slot]), from).await;
            let h = h.unwrap();
            if !last.is_empty() {
                assert_eq!(
                    rows(&*h, 0..2, slot, epoch).await,
                    expected[operator as usize]
                );
            }
            handles.push((slot, h));
        }
        if epoch == epochs {
            return;
        }
        for _ in 0..4 {
            epoch += 1;
            for ((slot, h), expected) in handles.iter_mut().zip(&mut expected) {
                for i in 0..40 {
                    let key = key(
                        i % 2,
                        *slot,
                        &format!("k{}", (epoch * 7 + u64::from(i)) % 90),
                    );
                    if i % 5 == 4 {
                        h.delete(key.clone());
                        expected.remove(&key);
                    } else {
                        let value = value(format_args!("{epoch}-{i}-{}", "x".repeat(60)));
                        h.put(key.clone(), value.clone());
                        expected.insert(key, value);
                    }
                }
                h.flush().await.unwrap();
            }
            let mut all: Vec<&mut Handle> = handles.iter_mut().map(|(_, h)| h).collect();
            last = checkpoint(&backend, epoch, &mut all).await;
            // Lets merges run.
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}

fn paused<T>(work: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(work)
}

#[test]
fn one_failed_request_in_five_stops_neither_a_run_nor_a_start() {
    for seed in 0..16 {
        let store = Faulty::new(seed);
        store.set(Mode::Errors(200));
        paused(run_with_restarts(&store, 24));
        let seen = store.seen();
        assert!(seen.faults > 50, "{seen:?}");
    }
}

/// A create whose answer was lost is followed by requests that look at the object, and these fail as often.
#[test]
fn creates_outlast_one_failed_request_in_five() {
    let store = Faulty::new(0);
    store.set(Mode::Errors(200));
    let files = PlainFiles::new(
        StateStore::for_tests(Arc::new(store.clone())),
        Path::from("q"),
    );
    paused(async {
        for n in 0..20_000 {
            let name = format!("d/{n}");
            let done = files.create(&name, vec![Bytes::from(name.clone())]);
            done.await.unwrap();
        }
    });
    assert!(store.seen().faults > 4_000, "{:?}", store.seen());
}

#[test]
fn a_write_whose_answer_is_lost_counts() {
    let writes = {
        let store = Faulty::new(0);
        paused(run_with_restarts(&store, 8));
        store.seen().writes.values().sum::<u64>()
    };
    assert!(writes > 16, "{writes}");
    for nth in 1..=writes {
        let store = Faulty::new(0);
        store.set(Mode::LostAnswer(nth));
        paused(run_with_restarts(&store, 8));
    }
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

/// The number of ranges of [`long_ranges`]: their bounds of 64 KiB take more than the 256 MiB a seal waits for.
const RANGES: u32 = 2_100;

/// The bounds that still show take more memory than a store has for cuts, and the pool gives none.
#[tokio::test]
async fn a_seal_waits_for_merges_of_long_overlapping_ranges_with_a_full_pool() {
    long_ranges(40).await;
}

/// The same while every range still shows: old files are rewritten in hundreds of spans before the seal goes on.
#[tokio::test]
#[ignore = "takes about seven minutes in a debug build"]
async fn a_seal_waits_for_old_files_below_long_ranges_that_all_show() {
    long_ranges(RANGES).await;
}

/// Deletes `RANGES` ranges over one key, a spill after each, of which the newest `shown` each leave a piece of the one
/// before. Seals epochs until the store waits no more.
async fn long_ranges(shown: u32) {
    let store: Arc<InMemory> = Arc::default();
    let (pool, fill) = small_pool();
    let files = PlainFiles::new(
        StateStore::for_tests(Arc::clone(&store) as _),
        Path::from("q"),
    );
    // An open epoch keeps its range deletes in memory until the seal, so all of them have to fit in here.
    let options = NativeOptions {
        write_buffer_bytes: 384 << 20,
        ..NativeOptions::default()
    };
    let backend = NativeBackend::new(Arc::new(files), pool, options)
        .unwrap()
        .with_full_buffer_at(1);
    let mut h = (try_open(&backend, 1, 0, 0..1, &live(&[A]), None).await).unwrap();
    let others = fill();
    let long = |first: char, i: u32| key(0, A, &format!("{first}{}{i:05}", "k".repeat(65_520)));
    let held = key(0, A, "m");
    let mut expected = Rows::new();
    let merged = |name: &str| {
        let counts = backend.read_counts().into_iter();
        counts
            .filter(|(k, _)| k.starts_with(name))
            .map(|(_, n)| n)
            .sum::<u64>()
    };
    let run = async {
        for i in 0..RANGES {
            // The range after them deletes the row in the middle; those at the two ends stay.
            for k in [
                held.clone(),
                key(0, A, &format!("a{i:03}")),
                key(0, A, &format!("z{i:03}")),
            ] {
                h.put(k.clone(), value(i));
                expected.insert(k, value(i));
            }
            // The newest ranges each leave a piece of the one before; together they cover all the others.
            let start = (i + shown).checked_sub(RANGES).unwrap_or(RANGES - i);
            let (from, to) = (long('b', start), long('y', i));
            h.delete_range(KeyRef(&from), KeyRef(&to));
            expected.remove(&held);
            h.flush().await.unwrap();
        }
        let mut sealed = checkpoint(&backend, 1, &mut [&mut h]).await;
        // The most that merges read of old rows and of cuts while one seal waited.
        let (mut blocks, mut cuts) = (0, 0);
        for epoch in 2..=20 {
            let k = key(0, A, "last");
            h.put(k.clone(), value(epoch));
            // In the last epoch the key comes back.
            if epoch == 20 {
                h.put(held.clone(), value("back"));
                expected.insert(held.clone(), value("back"));
            }
            let before = (merged("merge_block_requested"), merged("merge_cuts_bytes"));
            sealed = checkpoint(&backend, epoch, &mut [&mut h]).await;
            blocks = blocks.max(merged("merge_block_requested") - before.0);
            cuts = cuts.max(merged("merge_cuts_bytes") - before.1);
            h.release(EpochId(epoch - 1)).await;
        }
        assert!(cuts >= u64::from(RANGES) << 17, "{cuts} bytes of cuts");
        assert!(shown < RANGES || blocks >= 1_024, "{blocks} blocks");
        expected.insert(key(0, A, "last"), value(20));
        sealed
    };
    let limit = Duration::from_secs(if shown < RANGES { 300 } else { 2_400 });
    let sealed = tokio::time::timeout(limit, run).await.unwrap();
    if shown == RANGES {
        // The old files leave in the background.
        let gone = async {
            while paths(&store).await.len() > RANGES as usize / 2 {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        (tokio::time::timeout(Duration::from_secs(60), gone).await).unwrap();
    }
    drop(others);
    if shown < RANGES {
        assert_eq!(rows(&*h, 0..1, A, 20).await, expected);
    } else {
        // The write buffer and the reserve of the store leave 80 MiB of the pool, and a read needs all ranges at once.
        let (from, to) = (slot_start(group(0), A), slot_end(group(0), A));
        let scan = h.scan_range(KeyRef(&from), KeyRef(&to), EpochId(20));
        let refused = scan.try_collect::<Vec<_>>().await.unwrap_err();
        assert_eq!(refused.error_class(), ErrorClass::UnableToAcquireMemory);
    }
    let again = process(&store, ROOMY);
    let restarted = try_open(&again, 2, 0, 0..1, &live(&[A]), Some((20, &sealed))).await;
    assert_eq!(
        rows(&*restarted.unwrap(), 0..1, A, 20).await,
        expected,
        "after a restart"
    );
}
