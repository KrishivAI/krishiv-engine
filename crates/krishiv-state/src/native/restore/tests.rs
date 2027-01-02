// SPDX-License-Identifier: Apache-2.0

use bytes::Bytes;
use krishiv_common::checksum::crc32c;
use krishiv_common::error::ErrorClass;
use krishiv_memory::{MemoryConfig, TreePool};
use krishiv_types::stream::QueryId;
use proptest::prelude::*;

use super::*;
use crate::backend::{StateBackend, StateHandle, StateSlots};
use crate::key::{KeyRef, encode_key, in_groups, slot_of};
use crate::native::handle::{Target, target};
use crate::native::manifest::MAX_CUTS;
use crate::native::seal::tests::{
    SLOTS, all, count, force_spill, get, k, key, ns, open, process, setup, v,
};
use crate::native::testing::MemFiles;
use crate::native::{NativeBackend, NativeOptions};
use crate::snapshot::{KeyGroup, Restore, StateNamespace, StateSnapshot};
use crate::verify::{VerifyDepth, VerifyError};

/// Opens `groups` of operator `operator` with `slots`, from the checkpoint of `epoch`.
async fn try_open(
    backend: &NativeBackend,
    ns: &StateNamespace,
    generation: u32,
    groups: Range<u32>,
    slots: &[StateSlot],
    (epoch, snapshots): (u64, &[StateSnapshot]),
) -> crate::backend::Result<Box<dyn StateHandle>> {
    let from = Restore {
        epoch: EpochId(epoch),
        snapshots,
    };
    let slots = StateSlots::new(slots.iter().copied(), []);
    backend
        .open(ns, generation, groups, &slots, Some(from))
        .await
}

async fn restore(
    backend: &NativeBackend,
    generation: u32,
    groups: Range<u32>,
    from: (u64, &[StateSnapshot]),
) -> Box<dyn StateHandle> {
    (try_open(backend, &ns(1), generation, groups, &SLOTS, from).await).unwrap()
}

async fn commit_and_seal(
    backend: &NativeBackend,
    handles: &mut [Box<dyn StateHandle>],
    epoch: u64,
) -> Vec<StateSnapshot> {
    let mut given = Vec::new();
    for h in handles {
        given.push(h.commit_epoch(EpochId(epoch)).await.unwrap());
    }
    backend.seal(EpochId(epoch), given).await.unwrap()
}

#[tokio::test]
async fn an_exact_restart_reads_the_checkpoint_and_goes_on_from_it() {
    let (backend, files) = setup();
    let mut handles = [open(&backend, 0..4).await, open(&backend, 4..8).await];
    handles[0].put(k(0, "x"), v("1"));
    handles[0].put(k(0, "y"), v("1"));
    handles[1].put(k(5, "z"), v("1"));
    commit_and_seal(&backend, &mut handles, 1).await;
    handles[0].delete_range(KeyRef(&k(0, "x")), KeyRef(&k(0, "y")));
    let sealed = commit_and_seal(&backend, &mut handles, 2).await;
    // Not part of any checkpoint.
    handles[0].put(k(0, "y"), v("lost"));
    handles[0].commit_epoch(EpochId(3)).await.unwrap();
    drop(handles);

    let next = process(&files);
    for s in &sealed {
        next.verify(s, VerifyDepth::Full).await.unwrap();
    }
    let mut handles = [
        restore(&next, 2, 0..4, (2, &sealed[..1])).await,
        restore(&next, 2, 4..8, (2, &sealed[1..])).await,
    ];
    assert_eq!(all(&*handles[0], 0..4, 2).await, [(k(0, "y"), v("1"))]);
    assert_eq!(all(&*handles[1], 4..8, 2).await, [(k(5, "z"), v("1"))]);
    let old = [KeyRef(b"")];
    assert!(handles[0].multi_get(&old[..0], EpochId(1)).await.is_err());
    assert!(handles[0].commit_epoch(EpochId(2)).await.is_err());

    // The first seal writes this generation's own manifest, also without a write.
    let before = count(&files).await;
    let again = commit_and_seal(&next, &mut handles, 3).await;
    assert_eq!(count(&files).await, before + 1);
    assert_eq!(again[0].epoch, EpochId(3));
    handles[1].put(k(5, "z"), v("2"));
    let last = commit_and_seal(&next, &mut handles, 4).await;
    assert_eq!(get(&*handles[1], &k(5, "z"), 3).await, Some(v("1")));
    assert_eq!(get(&*handles[1], &k(5, "z"), 4).await, Some(v("2")));
    drop(handles);
    let third = process(&files);
    let h = restore(&third, 3, 0..8, (4, &last)).await;
    let want = [(k(0, "y"), v("1")), (k(5, "z"), v("2"))];
    assert_eq!(all(&*h, 0..8, 4).await, want);
}

#[tokio::test]
async fn a_restore_from_an_older_epoch_forgets_what_an_unused_one_took_over() {
    let (backend, files) = setup();
    let mut handles = [open(&backend, 0..4).await];
    let first = commit_and_seal(&backend, &mut handles, 1).await;
    handles[0].put(k(0, "x"), v("1"));
    let second = commit_and_seal(&backend, &mut handles, 2).await;
    drop(handles);

    // The same process and generation: the first restore ends before it commits.
    let next = process(&files);
    drop(restore(&next, 2, 0..4, (2, &second)).await);
    let mut handles = [restore(&next, 2, 0..4, (1, &first)).await];
    assert_eq!(get(&*handles[0], &k(0, "x"), 1).await, None);
    commit_and_seal(&next, &mut handles, 3).await;
    assert_eq!(get(&*handles[0], &k(0, "x"), 3).await, None);
}

#[tokio::test]
async fn snapshots_that_do_not_fit_are_refused() {
    let (backend, files) = setup();
    let mut handles = [open(&backend, 0..4).await];
    handles[0].put(k(0, "x"), v("1"));
    let raw = handles[0].commit_epoch(EpochId(1)).await.unwrap();
    let sealed = backend.seal(EpochId(1), vec![raw.clone()]).await.unwrap();

    let next = process(&files);
    let other_query = StateNamespace {
        query: QueryId(2),
        ..ns(1)
    };
    let moved = |to: &StateNamespace| StateSnapshot {
        namespace: to.clone(),
        ..sealed[0].clone()
    };
    let cases = [
        ("provisional", ns(1), 0..4, 1, raw.clone()),
        ("another operator's", ns(2), 0..4, 1, sealed[0].clone()),
        (
            "another query's",
            other_query.clone(),
            0..4,
            1,
            moved(&other_query),
        ),
        ("missing key groups", ns(1), 0..5, 1, sealed[0].clone()),
        (
            "newer than the checkpoint",
            ns(1),
            0..4,
            0,
            sealed[0].clone(),
        ),
    ];
    for (what, ns, groups, epoch, snapshot) in cases {
        let from = (epoch, std::slice::from_ref(&snapshot));
        let opened = try_open(&next, &ns, 2, groups, &SLOTS, from).await;
        assert!(opened.is_err(), "{what}");
    }
    assert!(matches!(
        next.verify(&raw, VerifyDepth::Structure).await,
        Err(VerifyError::Store(_))
    ));

    // A manifest that is not the one the snapshot was written for.
    let Target::Sealed(at) = target(&sealed[0]).unwrap() else {
        panic!("{sealed:?}")
    };
    let mut bytes = files.read(&at.name, 0..at.length).await.unwrap().to_vec();
    bytes[20] ^= 1;
    files.delete(&at.name).await.unwrap();
    assert!(matches!(
        next.verify(&sealed[0], VerifyDepth::Structure).await,
        Err(VerifyError::Missing { .. })
    ));
    files.create(&at.name, vec![bytes.into()]).await.unwrap();
    assert!(matches!(
        next.verify(&sealed[0], VerifyDepth::Structure).await,
        Err(VerifyError::Damaged { .. })
    ));
    let opened = try_open(&next, &ns(1), 2, 0..4, &SLOTS, (1, &sealed)).await;
    assert!(opened.is_err());

    // One that is whole, of the same length.
    let mut bytes = files.read(&at.name, 0..at.length).await.unwrap().to_vec();
    let body = bytes.len() - 4;
    let crc = crc32c(&bytes[..body]);
    bytes[body..].copy_from_slice(&crc.to_le_bytes());
    files.delete(&at.name).await.unwrap();
    files.create(&at.name, vec![bytes.into()]).await.unwrap();
    let other = next.verify(&sealed[0], VerifyDepth::Structure).await;
    let why = format!("{:?}", other.unwrap_err());
    assert!(why.contains("that the snapshot names"), "{why}");
}

/// The handles of one call share the files that are read. A later call reads them again, also for another handle.
#[tokio::test]
async fn a_second_check_reads_the_storage_again() {
    for depth in [VerifyDepth::Structure, VerifyDepth::Full] {
        let (backend, files) = setup();
        let mut handles = [open(&backend, 0..4).await, open(&backend, 4..8).await];
        handles[0].put(k(0, "x"), v("1"));
        let sealed = commit_and_seal(&backend, &mut handles, 1).await;
        let next = process(&files);
        next.verify_all(&sealed, depth).await.unwrap();
        next.verify(&sealed[0], depth).await.unwrap();
        let loaded = Arc::clone(&lock(&backend.shared().unwrap().inner).base.files[0]);
        files.delete(&loaded.name).await.unwrap();
        let other = next.verify(&sealed[1], depth).await;
        assert!(
            matches!(other, Err(VerifyError::Missing { .. })),
            "{other:?}"
        );
        for snapshots in [&sealed[..], &sealed[..1], &sealed[1..]] {
            assert!(next.verify_all(snapshots, depth).await.is_err());
        }
    }
}

/// All handles name the same manifest. Its files are read for the first one only.
#[tokio::test]
async fn all_snapshots_of_a_checkpoint_are_checked_with_one_read_of_its_files() {
    let files = Arc::new(MemFiles::default());
    let shared: Arc<dyn StateFiles> = Arc::clone(&files) as _;
    let backend = process(&shared);
    let mut handles = Vec::new();
    for n in 0..8 {
        let mut h = open(&backend, n..n + 1).await;
        h.put(k(n, "x"), v("1"));
        handles.push(h);
    }
    let sealed = commit_and_seal(&backend, &mut handles, 1).await;
    let next = process(&shared);
    let mut counts = Vec::new();
    for snapshots in [&sealed[..1], &sealed[..]] {
        let before = lock(&files.reads).len();
        (next.verify_all(snapshots, VerifyDepth::Full).await).unwrap();
        counts.push(lock(&files.reads).len() - before);
    }
    assert!(counts[0] > 0 && counts[0] == counts[1], "{counts:?}");
}

/// What a check asks the pool for leaves the pool's list of users with it.
#[tokio::test]
async fn checks_and_stores_leave_no_consumer_in_the_pool() {
    let (seed, files) = setup();
    let mut h = [open(&seed, 0..4).await];
    h[0].put(k(0, "x"), v("1"));
    let sealed = commit_and_seal(&seed, &mut h, 1).await;
    let pool = TreePool::new(&MemoryConfig::default());
    let next = NativeBackend::new(
        Arc::clone(&files),
        Arc::clone(&pool) as Arc<dyn MemoryPool>,
        NativeOptions::default(),
    )
    .unwrap();
    let mut counts = Vec::new();
    for generation in 2..20 {
        for _ in 0..10 {
            (next.verify(&sealed[0], VerifyDepth::Structure).await).unwrap();
        }
        drop(restore(&next, generation, 0..4, (1, &sealed)).await);
        counts.push(pool.snapshot().entries.len());
    }
    assert!(counts.iter().all(|c| *c == counts[0]), "{counts:?}");
}

/// A handle without a checkpoint starts empty, also where an ended one had taken rows over.
#[tokio::test]
async fn an_empty_open_sees_nothing_of_an_ended_restore() {
    for other_commits in [false, true] {
        let (seed, files) = setup();
        let mut h = [open(&seed, 0..4).await];
        h[0].put(k(0, "x"), v("1"));
        let sealed = commit_and_seal(&seed, &mut h, 1).await;
        let next = process(&files);
        drop(restore(&next, 2, 0..4, (1, &sealed)).await);
        let slots = StateSlots::new(SLOTS, []);
        if other_commits {
            let other = next.open(&ns(1), 2, 4..8, &slots, None).await.unwrap();
            commit_and_seal(&next, &mut [other], 2).await;
        }
        let mut h = [next.open(&ns(1), 2, 0..4, &slots, None).await.unwrap()];
        h[0].put(k(1, "y"), v("2"));
        let sealed = commit_and_seal(&next, &mut h, 3).await;
        let want = [(k(1, "y"), v("2"))];
        assert_eq!(all(&*h[0], 0..4, 3).await, want, "{other_commits}");
        assert_eq!(get(&*h[0], &k(0, "x"), 3).await, None);
        let h = restore(&process(&files), 3, 0..4, (3, &sealed)).await;
        assert_eq!(all(&*h, 0..4, 3).await, want, "{other_commits}");
    }
}

/// The write buffer of the last generation makes room for that of the next, and no older one comes back.
#[tokio::test]
async fn a_pool_with_room_for_one_store_serves_the_next_generation() {
    let (_, files) = setup();
    let pool = TreePool::new(&MemoryConfig {
        limit: Some(512 << 20),
        ..MemoryConfig::default()
    });
    let shared_pool: Arc<dyn MemoryPool> = Arc::clone(&pool) as _;
    let options = NativeOptions::default();
    let backend = NativeBackend::new(files, Arc::clone(&shared_pool), options).unwrap();
    let mut h = [open(&backend, 0..4).await];
    h[0].put(k(0, "x"), v("1"));
    let sealed = commit_and_seal(&backend, &mut h, 1).await;
    // What a background task of the old store holds for a moment.
    let old = backend.shared().unwrap();
    drop(h);
    let (opened, ()) = tokio::join!(restore(&backend, 2, 0..4, (1, &sealed)), async {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        drop(old);
    });
    assert_eq!(get(&*opened, &k(0, "x"), 1).await, Some(v("1")));
    drop(opened);

    // One that does not let go of its memory in time.
    let stuck = backend.shared().unwrap();
    tokio::time::pause();
    let from = (1, &sealed[..]);
    let refused = try_open(&backend, &ns(1), 3, 0..4, &SLOTS, from).await;
    assert!(refused.is_err());
    drop(stuck);
    let Err(e) = try_open(&backend, &ns(1), 1, 0..4, &SLOTS, from).await else {
        panic!("an older generation opened")
    };
    assert!(e.to_string().contains("after generation 2"), "{e}");
    restore(&backend, 3, 0..4, from).await;
}

#[tokio::test]
async fn a_slot_that_is_not_taken_over_has_no_rows_later() {
    let (backend, files) = setup();
    let mut handles = [open(&backend, 0..4).await];
    handles[0].put(k(0, "x"), v("1"));
    handles[0].put(key(0, SLOTS[1], "x"), v("1"));
    let first = commit_and_seal(&backend, &mut handles, 1).await;
    let next = process(&files);
    let one = try_open(&next, &ns(1), 2, 0..4, &SLOTS[..1], (1, &first)).await;
    let second = commit_and_seal(&next, &mut [one.unwrap()], 2).await;
    let third = process(&files);
    let h = restore(&third, 3, 0..4, (2, &second)).await;
    assert_eq!(all(&*h, 0..4, 2).await, [(k(0, "x"), v("1"))]);
}

#[tokio::test]
async fn two_manifests_full_of_cuts_become_one() {
    let (seed, files) = setup();
    let user = |i: usize| format!("{i:05}");
    let mut handles = [open(&seed, 0..1).await, open(&seed, 1..2).await];
    for i in 0..2 * MAX_CUTS {
        handles[0].put(k(0, &user(i)), v("1"));
        handles[1].put(k(1, &user(i)), v("1"));
    }
    let first = commit_and_seal(&seed, &mut handles, 1).await;
    drop(handles);
    // Each half goes on in its own store, and deletes every second key by a range of its own.
    let mut halves = Vec::new();
    for group in 0..2 {
        let half = process(&files);
        let mut h = restore(&half, 2, group..group + 1, (1, &first)).await;
        for i in (0..2 * MAX_CUTS).step_by(2) {
            h.delete_range(KeyRef(&k(group, &user(i))), KeyRef(&k(group, &user(i + 1))));
        }
        halves.extend(commit_and_seal(&half, &mut [h], 2).await);
        let cuts = lock(&half.shared().unwrap().inner).base.cuts.len();
        assert_eq!(cuts, MAX_CUTS);
    }
    let want: Vec<_> = (0..2)
        .flat_map(|g| (1..2 * MAX_CUTS).step_by(2).map(move |i| (g, i)))
        .map(|(g, i)| (k(g, &user(i)), v("1")))
        .collect();
    let joined = process(&files);
    let h = restore(&joined, 3, 0..2, (2, &halves)).await;
    assert!(all(&*h, 0..2, 2).await == want);
    let mut handles = [h];
    let third = commit_and_seal(&joined, &mut handles, 3).await;
    assert!(lock(&joined.shared().unwrap().inner).base.cuts.len() <= MAX_CUTS);
    assert!(all(&*handles[0], 0..2, 3).await == want);
    let last = process(&files);
    let h = restore(&last, 4, 0..2, (3, &third)).await;
    assert!(all(&*h, 0..2, 3).await == want);
}

/// A hundred readers of a large manifest, with memory for one of them.
#[tokio::test]
async fn manifests_are_read_one_at_a_time_in_memory_of_the_pool() {
    let (backend, files) = setup();
    let user = |i: usize| format!("{i:05}{}", "x".repeat(50));
    let mut handles = [open(&backend, 0..1).await];
    for i in 0..2 * MAX_CUTS {
        handles[0].put(k(0, &user(i)), v("1"));
    }
    commit_and_seal(&backend, &mut handles, 1).await;
    for i in 0..MAX_CUTS {
        handles[0].delete_range(KeyRef(&k(0, &user(2 * i))), KeyRef(&k(0, &user(2 * i + 1))));
    }
    let sealed = commit_and_seal(&backend, &mut handles, 2).await;
    let Target::Sealed(at) = target(&sealed[0]).unwrap() else {
        panic!("{sealed:?}")
    };
    let length = usize::try_from(at.length).unwrap();
    assert!(length > 200 << 10, "{length} bytes");

    let pool_of = |limit: usize| {
        TreePool::new(&MemoryConfig {
            limit: Some(limit),
            quantum: 1,
            spill_scratch_reserve: 0,
            ..MemoryConfig::default()
        })
    };
    let pool = pool_of(length * 3 / 2);
    let loads = Loads::new(Arc::clone(&files), Arc::clone(&pool) as _, Arc::default());
    let looks = (0..100).map(|_| loads.look(&at));
    let found = try_join_all(looks).await.unwrap();
    assert_eq!(found.len(), 100);
    assert!(pool.reserved() < length, "the bytes are given back");
    assert!(lock(&loads.read).is_empty(), "and nothing is kept");
    drop(found);
    assert_eq!(pool.reserved(), 0);

    // Too little for one: an error before it is read, and no memory stays taken.
    let pool = pool_of(length - 1);
    let loads = Loads::new(files, Arc::clone(&pool) as _, Arc::default());
    assert!(loads.look(&at).await.is_err());
    assert_eq!(pool.reserved(), 0);
}

/// A start that the pool refuses fails with the pool's error. It is no damage, so no start may fall back because of it,
/// and the same checkpoint opens once the memory is there.
#[tokio::test]
async fn a_start_without_memory_fails_with_the_error_of_the_pool() {
    let refused = ErrorClass::UnableToAcquireMemory;
    let (seed, files) = setup();
    let mut handles = [open(&seed, 0..4).await];
    // One row larger than what a check reads at once: it needs memory of the pool beyond the store's reserves.
    let large = Bytes::from(vec![7; 20 << 20]);
    handles[0].put(k(0, "large"), large.clone());
    handles[0].put(k(1, "small"), v("1"));
    let sealed = commit_and_seal(&seed, &mut handles, 1).await;

    let limit = 512 << 20;
    let pool = TreePool::new(&MemoryConfig {
        limit: Some(limit),
        quantum: 1,
        spill_scratch_reserve: 0,
        ..MemoryConfig::default()
    });
    let shared_pool: Arc<dyn MemoryPool> = Arc::clone(&pool) as _;
    let start = NativeBackend::new(
        Arc::clone(&files),
        Arc::clone(&shared_pool),
        NativeOptions::default(),
    )
    .unwrap();
    let id = pool.register("other users", None);
    let mut others = Reservation::new(shared_pool, id);

    // Nothing for the manifest, then enough for it but not for the large row.
    for left in [0, 1 << 20] {
        others.shrink(others.size());
        others.try_grow(limit - pool.reserved() - left).unwrap();
        for _ in 0..2 {
            match start.verify(&sealed[0], VerifyDepth::Full).await {
                Err(VerifyError::Store(e)) => assert_eq!(e.error_class(), refused, "{e}"),
                other => panic!("{left} bytes left: {other:?}"),
            }
        }
    }
    // The write buffer does not fit either.
    let opened = try_open(&start, &ns(1), 2, 0..4, &SLOTS, (1, &sealed)).await;
    let Err(e) = opened else {
        panic!("opened without memory")
    };
    assert_eq!(e.error_class(), refused, "{e}");

    drop(others);
    start.verify(&sealed[0], VerifyDepth::Full).await.unwrap();
    let h = restore(&start, 2, 0..4, (1, &sealed)).await;
    assert!(get(&*h, &k(0, "large"), 1).await == Some(large));
    assert_eq!(get(&*h, &k(1, "small"), 1).await, Some(v("1")));
}

/// The ranges of retired slots take no write buffer until the first flush or commit, and work after either.
#[tokio::test]
async fn retired_slots_are_deleted_by_the_first_flush_or_commit() {
    for flush in [false, true] {
        let (seed, files) = setup();
        let mut h = open(&seed, 0..4).await;
        for g in 0..4 {
            h.put(key(g, SLOTS[0], "a"), v("1"));
            h.put(key(g, SLOTS[1], "b"), v("1"));
        }
        let one = commit_and_seal(&seed, &mut [h], 1).await;

        let next = process(&files);
        let slots = StateSlots::new([SLOTS[0]], [SLOTS[1]]);
        let from = Restore {
            epoch: EpochId(1),
            snapshots: &one,
        };
        let h = next.open(&ns(1), 2, 0..4, &slots, Some(from)).await;
        let mut h = h.unwrap();
        let shared = next.shared().unwrap();
        assert_eq!((h.buffered_bytes(), shared.budget.used()), (0, 0));
        h.put(key(0, SLOTS[0], "c"), v("2"));
        if flush {
            h.flush().await.unwrap();
            force_spill(&next).await;
        }
        let two = commit_and_seal(&next, &mut [h], 2).await;

        let last = process(&files);
        let h = restore(&last, 3, 0..4, (2, &two)).await;
        let left = all(&*h, 0..4, 2).await;
        assert_eq!(left.len(), 5, "flush first: {flush}");
        assert!(left.iter().all(|(key, _)| slot_of(key) == Some(SLOTS[0])));
    }
}

#[derive(Debug, Clone)]
enum Step {
    Put(u32, usize, u8, u8),
    Delete(u32, usize, u8),
    DeleteRange(u32, usize, u8, u8),
    Spill,
    Seal,
    /// Ends every process and starts again: operator 1 and operator 2 in one process or in two, each cut in two at
    /// this key group.
    Restart(bool, u32, u32),
}

const GROUPS: u32 = 4;

fn step() -> impl Strategy<Value = Step> {
    let at = || (0..GROUPS, 0_usize..2, 0_u8..6);
    prop_oneof![
        6 => (at(), any::<u8>()).prop_map(|((g, s, u), v)| Step::Put(g, s, u, v)),
        2 => at().prop_map(|(g, s, u)| Step::Delete(g, s, u)),
        3 => (at(), 0_u8..7).prop_map(|((g, s, a), b)| Step::DeleteRange(g, s, a, b)),
        1 => Just(Step::Spill),
        3 => Just(Step::Seal),
        3 => (any::<bool>(), 1..GROUPS, 1..GROUPS).prop_map(|(two, a, b)| Step::Restart(two, a, b)),
    ]
}

struct Open {
    /// Its process, of operator 1 or 2; its slot is the operator's.
    process: usize,
    operator: usize,
    groups: Range<u32>,
    handle: Box<dyn StateHandle>,
}

/// The handle of slot `s` that has key group `g`.
fn find(handles: &mut [Open], g: u32, s: usize) -> &mut dyn StateHandle {
    let found = (handles.iter_mut()).find(|o| o.operator == s && o.groups.contains(&g));
    &mut *found.unwrap().handle
}

fn operator_ns(operator: usize) -> StateNamespace {
    ns(u32::try_from(operator).unwrap() + 1)
}

type Model = BTreeMap<Bytes, Bytes>;

/// Operator 1 has the first slot and operator 2 the second, over the same key groups and so in the same files. A
/// restart loses what was not sealed.
async fn check(steps: Vec<Step>) {
    let (_, files) = setup();
    let mut processes = vec![process(&files)];
    let mut handles = Vec::new();
    for (operator, slot) in SLOTS.into_iter().enumerate() {
        let slots = StateSlots::new([slot], []);
        let ns = operator_ns(operator);
        let handle = (processes[0].open(&ns, 1, 0..GROUPS, &slots, None).await).unwrap();
        handles.push(Open {
            process: 0,
            operator,
            groups: 0..GROUPS,
            handle,
        });
    }
    let mut now = Model::new();
    let mut sealed: Option<(u64, Model, Vec<StateSnapshot>)> = None;
    let (mut epoch, mut generation) = (0, 1);
    let full = |g: u32, s: usize, u: u8| {
        encode_key(
            KeyGroup::new(g).unwrap(),
            SLOTS[s],
            u.to_string().as_bytes(),
        )
    };
    for step in steps {
        match step {
            Step::Put(g, s, u, value) => {
                let value = Bytes::from(vec![value; 3]);
                find(&mut handles, g, s).put(full(g, s, u), value.clone());
                now.insert(full(g, s, u), value);
            }
            Step::Delete(g, s, u) => {
                find(&mut handles, g, s).delete(full(g, s, u));
                now.remove(&full(g, s, u));
            }
            Step::DeleteRange(g, s, a, b) => {
                let (from, to) = (full(g, s, a), full(g, s, b));
                find(&mut handles, g, s).delete_range(KeyRef(&from), KeyRef(&to));
                now.retain(|k, _| *k < from || *k >= to);
            }
            Step::Spill => {
                for p in &processes {
                    force_spill(p).await;
                }
            }
            Step::Seal => {
                epoch += 1;
                let mut snapshots = Vec::new();
                for (i, p) in processes.iter().enumerate() {
                    let mut given = Vec::new();
                    for open in handles.iter_mut().filter(|o| o.process == i) {
                        given.push(open.handle.commit_epoch(EpochId(epoch)).await.unwrap());
                    }
                    snapshots.extend(p.seal(EpochId(epoch), given).await.unwrap());
                }
                sealed = Some((epoch, now.clone(), snapshots));
            }
            Step::Restart(two, a, b) => {
                let Some((from, model, snapshots)) = &sealed else {
                    continue;
                };
                handles.clear();
                epoch = *from;
                now.clone_from(model);
                generation += 1;
                processes = (0..=usize::from(two)).map(|_| process(&files)).collect();
                for s in snapshots {
                    processes[0].verify(s, VerifyDepth::Full).await.unwrap();
                }
                for (operator, split) in [a, b].into_iter().enumerate() {
                    let ns = operator_ns(operator);
                    let mine: Vec<_> = (snapshots.iter())
                        .filter(|s| s.namespace == ns)
                        .cloned()
                        .collect();
                    for (part, groups) in [0..split, split..GROUPS].into_iter().enumerate() {
                        // In two processes, each has a part of both operators.
                        let process = if two { part } else { 0 };
                        let slots = &SLOTS[operator..=operator];
                        let from = (epoch, &mine[..]);
                        let p = &processes[process];
                        let handle =
                            try_open(p, &ns, generation, groups.clone(), slots, from).await;
                        handles.push(Open {
                            process,
                            operator,
                            groups,
                            handle: handle.unwrap(),
                        });
                    }
                }
            }
        }
        let Some((epoch, model, _)) = &sealed else {
            continue;
        };
        for open in &handles {
            let want: Vec<_> = (model.iter())
                .filter(|(k, _)| in_groups(k, &open.groups))
                .filter(|(k, _)| k[2..4] == SLOTS[open.operator].0.to_be_bytes())
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            let mut found = Vec::new();
            for g in open.groups.clone() {
                let group = KeyGroup::new(g).unwrap();
                let slot = SLOTS[open.operator];
                let (from, to) = (
                    crate::key::slot_start(group, slot),
                    crate::key::slot_end(group, slot),
                );
                let rows = open
                    .handle
                    .scan_range(KeyRef(&from), KeyRef(&to), EpochId(*epoch));
                found.extend(
                    futures::TryStreamExt::try_collect::<Vec<_>>(rows)
                        .await
                        .unwrap(),
                );
                for u in 0..6 {
                    let key = full(g, open.operator, u);
                    let read = get(&*open.handle, &key, *epoch).await;
                    assert_eq!(read.as_ref(), model.get(&key), "epoch {epoch}");
                }
            }
            assert_eq!(found, want, "epoch {epoch}");
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(400))]
    #[test]
    fn restarts_and_rescales_lose_and_revive_no_row(steps in prop::collection::vec(step(), 1..60)) {
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        rt.block_on(check(steps));
    }
}
