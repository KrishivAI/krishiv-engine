// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::time::Duration;

use bytes::Bytes;
use futures::TryStreamExt as _;
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use krishiv_types::stream::QueryId;
use object_store::memory::InMemory;
use object_store::path::Path;
use proptest::prelude::*;

use super::*;
use crate::backend::{StateBackend, StateHandle, StateSlots};
use crate::key::{KeyRef, encode_key, slot_end, slot_start};
use crate::native::files::StateFiles;
use crate::native::plain::PlainFiles;
use crate::native::shared::ENTRY_BYTES;
use crate::native::testing::MemFiles;
use crate::native::types::{KeyEnd, SlotBounds};
use crate::native::{NativeBackend, NativeOptions, spill};
use crate::snapshot::{KeyGroup, Restore, StateNamespace, StateOperatorId};
use crate::store::StateStore;
use crate::verify::VerifyDepth;

pub(in crate::native) const SLOTS: [StateSlot; 2] = [StateSlot(1), StateSlot(2)];

pub(in crate::native) fn ns(operator: u32) -> StateNamespace {
    StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(operator),
    }
}

pub(in crate::native) fn setup() -> (NativeBackend, Arc<dyn StateFiles>) {
    let store = StateStore::for_tests(Arc::new(InMemory::new()));
    let files: Arc<dyn StateFiles> = Arc::new(PlainFiles::new(store, Path::from("root")));
    (process(&files), files)
}

/// The backend of a new process over `files`.
pub(in crate::native) fn process(files: &Arc<dyn StateFiles>) -> NativeBackend {
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    NativeBackend::new(Arc::clone(files), pool, NativeOptions::default()).unwrap()
}

pub(in crate::native) async fn open(
    backend: &NativeBackend,
    groups: Range<u32>,
) -> Box<dyn StateHandle> {
    let slots = StateSlots::new(SLOTS, []);
    (backend.open(&ns(1), 1, groups, &slots, None).await).unwrap()
}

pub(in crate::native) fn key(group: u32, slot: StateSlot, user: &str) -> Bytes {
    encode_key(KeyGroup::new(group).unwrap(), slot, user.as_bytes())
}

pub(in crate::native) fn k(group: u32, user: &str) -> Bytes {
    key(group, SLOTS[0], user)
}

pub(in crate::native) fn v(value: &str) -> Bytes {
    Bytes::copy_from_slice(value.as_bytes())
}

pub(in crate::native) async fn get(h: &dyn StateHandle, key: &Bytes, at: u64) -> Option<Bytes> {
    let found = h.multi_get(&[KeyRef(key)], EpochId(at)).await.unwrap();
    found.into_iter().next().unwrap()
}

/// Everything in the key groups `groups`.
pub(in crate::native) async fn all(
    h: &dyn StateHandle,
    groups: Range<u32>,
    at: u64,
) -> Vec<(Bytes, Bytes)> {
    let from = slot_start(KeyGroup::new(groups.start).unwrap(), SLOTS[0]);
    let to = slot_end(KeyGroup::new(groups.end - 1).unwrap(), SLOTS[1]);
    (h.scan_range(KeyRef(&from), KeyRef(&to), EpochId(at)))
        .try_collect()
        .await
        .unwrap()
}

pub(in crate::native) async fn count(files: &Arc<dyn StateFiles>) -> usize {
    let listed: Vec<_> = files.list("state").try_collect().await.unwrap();
    listed.len()
}

pub(in crate::native) async fn force_spill(backend: &NativeBackend) {
    spill::now(&backend.shared().unwrap()).await.unwrap();
}

#[tokio::test]
async fn one_manifest_holds_all_handles_and_reads_stay_the_same() {
    let (backend, files) = setup();
    let mut a = open(&backend, 0..4).await;
    let mut b = open(&backend, 4..8).await;
    a.put(k(0, "x"), v("1"));
    b.put(k(5, "y"), v("2"));
    assert_eq!(get(&*a, &k(0, "x"), 9).await, None, "not committed");
    let given = vec![
        a.commit_epoch(EpochId(1)).await.unwrap(),
        b.commit_epoch(EpochId(1)).await.unwrap(),
    ];
    assert_eq!(get(&*a, &k(0, "x"), 1).await, Some(v("1")), "not sealed");
    let sealed = backend.seal(EpochId(1), given.clone()).await.unwrap();
    assert_eq!(count(&files).await, 2, "one data file, one manifest");
    let named: Vec<_> = sealed.iter().map(|s| handle::target(s).unwrap()).collect();
    assert_eq!(named[0], named[1]);
    assert_eq!((sealed[0].epoch, &sealed[1].groups), (EpochId(1), &(4..8)));
    assert_eq!(get(&*a, &k(0, "x"), 1).await, Some(v("1")));
    assert_eq!(all(&*b, 4..8, 1).await, [(k(5, "y"), v("2"))]);

    let Target::Sealed(m) = &named[0] else {
        panic!("{named:?}")
    };
    let bytes = files.read(&m.name, 0..m.length).await.unwrap();
    assert_eq!(Manifest::checksum(&bytes), m.crc);
    let manifest = Manifest::decode(&m.name, &bytes).unwrap();
    assert_eq!((manifest.epoch, manifest.files.len()), (EpochId(1), 1));

    // A caller that forgets the seal fails at its first check.
    let refused = backend.verify(&given[0], VerifyDepth::Structure).await;
    assert!(matches!(refused, Err(crate::VerifyError::Store(_))));
}

#[tokio::test]
async fn a_handle_one_epoch_ahead_stays_out_of_the_manifest() {
    let (backend, files) = setup();
    let mut a = open(&backend, 0..4).await;
    let mut b = open(&backend, 4..8).await;
    a.put(k(0, "x"), v("1"));
    let mut given = vec![a.commit_epoch(EpochId(1)).await.unwrap()];
    a.put(k(0, "x"), v("2"));
    let ahead = a.commit_epoch(EpochId(2)).await.unwrap();
    given.push(b.commit_epoch(EpochId(1)).await.unwrap());
    let sealed = backend.seal(EpochId(1), given).await.unwrap();
    let Target::Sealed(m) = handle::target(&sealed[0]).unwrap() else {
        panic!("{sealed:?}")
    };
    let bytes = files.read(&m.name, 0..m.length).await.unwrap();
    let manifest = Manifest::decode(&m.name, &bytes).unwrap();
    assert_eq!(manifest.files.len(), 1);
    assert_eq!(manifest.files[0].rows, 1);
    assert_eq!(get(&*a, &k(0, "x"), 1).await, Some(v("1")));
    assert_eq!(get(&*a, &k(0, "x"), 2).await, Some(v("2")));

    // The second epoch was handed over before the first was sealed, and is still written.
    let given = vec![ahead, b.commit_epoch(EpochId(2)).await.unwrap()];
    let sealed = backend.seal(EpochId(2), given).await.unwrap();
    assert!(sealed.iter().all(|s| s.epoch == EpochId(2)));
    assert_eq!(get(&*a, &k(0, "x"), 2).await, Some(v("2")));
    assert_eq!(get(&*a, &k(0, "x"), 1).await, Some(v("1")));
}

#[tokio::test]
async fn idle_epochs_write_nothing_and_return_the_older_snapshots() {
    let (backend, files) = setup();
    let mut a = open(&backend, 0..4).await;
    // The first seal writes a manifest, also without a row.
    let given = vec![a.commit_epoch(EpochId(1)).await.unwrap()];
    let first = backend.seal(EpochId(1), given).await.unwrap();
    assert_eq!(count(&files).await, 1);
    // A range delete that meets no file is no write.
    a.delete_range(KeyRef(&k(1, "a")), KeyRef(&k(1, "b")));
    let given = vec![a.commit_epoch(EpochId(2)).await.unwrap()];
    assert_eq!(backend.seal(EpochId(2), given).await.unwrap(), first);
    assert_eq!(count(&files).await, 1);
    // A sealed snapshot is taken again.
    drop(a);
    assert_eq!(
        backend.seal(EpochId(3), first.clone()).await.unwrap(),
        first
    );
    assert!(backend.seal(EpochId(3), first).await.is_err(), "twice");
}

#[tokio::test]
async fn an_ended_task_keeps_its_rows_and_a_list_that_forgets_it_fails() {
    let (backend, _files) = setup();
    let mut a = open(&backend, 0..4).await;
    let mut b = open(&backend, 4..8).await;
    a.put(k(0, "x"), v("1"));
    let ended = a.commit_epoch(EpochId(1)).await.unwrap();
    drop(a);
    b.put(k(5, "y"), v("2"));
    let other = b.commit_epoch(EpochId(3)).await.unwrap();
    let sealed = (backend.seal(EpochId(3), vec![ended, other]).await).unwrap();
    assert!(sealed.iter().all(|s| s.epoch == EpochId(3)));
    let base = Arc::clone(&lock(&backend.shared().unwrap().inner).base);
    assert_eq!(base.files.iter().map(|f| f.rows).sum::<u64>(), 2);

    let (backend, _files) = setup();
    let mut a = open(&backend, 0..4).await;
    let mut b = open(&backend, 4..8).await;
    a.put(k(0, "x"), v("1"));
    a.commit_epoch(EpochId(1)).await.unwrap();
    let only = b.commit_epoch(EpochId(1)).await.unwrap();
    assert!(backend.seal(EpochId(1), vec![only]).await.is_err());
    b.put(k(5, "y"), v("2"));
    assert!(b.commit_epoch(EpochId(2)).await.is_err(), "broken for all");
}

#[tokio::test]
async fn a_commit_waits_for_the_older_of_two_unsealed_epochs() {
    let (backend, _files) = setup();
    let mut a = open(&backend, 0..4).await;
    let first = a.commit_epoch(EpochId(1)).await.unwrap();
    a.commit_epoch(EpochId(2)).await.unwrap();
    let mut third = a.commit_epoch(EpochId(3));
    assert!(futures::poll!(&mut third).is_pending());
    backend.seal(EpochId(1), vec![first]).await.unwrap();
    third.await.unwrap();
}

#[tokio::test]
async fn a_cancelled_seal_breaks_the_store() {
    let (backend, _files) = setup();
    let mut a = open(&backend, 0..4).await;
    let given = a.commit_epoch(EpochId(1)).await.unwrap();
    let shared = backend.shared().unwrap();
    let busy = shared.sealing.lock().await;
    let mut seal = backend.seal(EpochId(1), vec![given]);
    assert!(futures::poll!(&mut seal).is_pending());
    drop(seal);
    drop(busy);
    assert!(a.commit_epoch(EpochId(2)).await.is_err());
}

#[tokio::test]
async fn spilled_rows_of_a_handle_that_never_commits_do_not_count() {
    let (backend, _files) = setup();
    let mut a = open(&backend, 0..4).await;
    let mut b = open(&backend, 4..8).await;
    a.put(k(0, "x"), v("1"));
    b.put(k(5, "y"), v("2"));
    force_spill(&backend).await;
    drop(b);
    let mut again = open(&backend, 4..8).await;
    let given = vec![
        a.commit_epoch(EpochId(1)).await.unwrap(),
        again.commit_epoch(EpochId(1)).await.unwrap(),
    ];
    backend.seal(EpochId(1), given).await.unwrap();
    assert_eq!(all(&*a, 0..4, 1).await, [(k(0, "x"), v("1"))]);
    assert_eq!(all(&*again, 4..8, 1).await, []);
}

#[tokio::test]
async fn the_budget_is_empty_once_everything_is_sealed() {
    let (backend, _files) = setup();
    let mut a = open(&backend, 0..4).await;
    let mut given = Vec::new();
    for epoch in 1..4 {
        a.put(k(0, "x"), Bytes::from(vec![7; 10_000]));
        a.delete_range(KeyRef(&k(1, "a")), KeyRef(&k(1, "b")));
        if epoch == 2 {
            force_spill(&backend).await;
        }
        given.push(a.commit_epoch(EpochId(epoch)).await.unwrap());
        (backend.seal(EpochId(epoch), vec![given.remove(0)]).await).unwrap();
    }
    let shared = backend.shared().unwrap();
    let files = lock(&shared.inner).base.files.len();
    assert_eq!(
        shared.budget.used(),
        files * crate::native::shared::ENTRY_BYTES
    );
}

#[derive(Debug, Clone)]
enum Step {
    Put(u32, usize, u8, u8),
    Delete(u32, usize, u8),
    DeleteRange(u32, usize, u8, u8),
    Spill,
    /// Commits both handles; seals the oldest unsealed epoch first if the number is even or two epochs wait.
    Commit(u8),
    Seal,
    /// Opens both handles again from the last seal, or empty without one.
    Restart {
        same_process: bool,
    },
}

fn step() -> impl Strategy<Value = Step> {
    let at = || (0_u32..4, 0_usize..2, 0_u8..6);
    prop_oneof![
        6 => (at(), any::<u8>()).prop_map(|((g, s, u), v)| Step::Put(g, s, u, v)),
        2 => at().prop_map(|(g, s, u)| Step::Delete(g, s, u)),
        2 => (at(), 0_u8..7).prop_map(|((g, s, a), b)| Step::DeleteRange(g, s, a, b)),
        2 => Just(Step::Spill),
        3 => any::<u8>().prop_map(Step::Commit),
        2 => Just(Step::Seal),
        1 => any::<bool>().prop_map(|same_process| Step::Restart { same_process }),
    ]
}

type Model = BTreeMap<Bytes, Bytes>;

/// Two handles over two key groups each, next to a map of what every epoch must read.
async fn check(steps: Vec<Step>) {
    let (mut backend, files) = setup();
    let mut handles = [open(&backend, 0..2).await, open(&backend, 2..4).await];
    let mut now = Model::new();
    let mut epochs: Vec<(u64, Model)> = Vec::new();
    let mut waiting: Vec<(u64, Vec<StateSnapshot>)> = Vec::new();
    let mut last: Option<(u64, Vec<StateSnapshot>)> = None;
    let mut generation = 1;
    let user = |u: u8| key(0, SLOTS[0], &format!("{u}")).slice(KEY_HEAD..);
    for step in steps {
        let full =
            |g: u32, s: usize, u: u8| encode_key(KeyGroup::new(g).unwrap(), SLOTS[s], &user(u));
        match step {
            Step::Put(g, s, u, value) => {
                let value = Bytes::from(vec![value; 3]);
                handles[g as usize / 2].put(full(g, s, u), value.clone());
                now.insert(full(g, s, u), value);
            }
            Step::Delete(g, s, u) => {
                handles[g as usize / 2].delete(full(g, s, u));
                now.remove(&full(g, s, u));
            }
            Step::DeleteRange(g, s, a, b) => {
                let (from, to) = (full(g, s, a), full(g, s, b));
                handles[g as usize / 2].delete_range(KeyRef(&from), KeyRef(&to));
                now.retain(|k, _| *k < from || *k >= to);
            }
            Step::Spill => force_spill(&backend).await,
            Step::Commit(n) => {
                if (n % 2 == 0 || waiting.len() == 2) && !waiting.is_empty() {
                    let (epoch, given) = waiting.remove(0);
                    last = Some((epoch, backend.seal(EpochId(epoch), given).await.unwrap()));
                }
                let epoch = epochs.last().map_or(0, |(e, _)| *e) + 1;
                let mut commits = Vec::new();
                for h in &mut handles {
                    loop {
                        let mut commit = h.commit_epoch(EpochId(epoch));
                        if let std::task::Poll::Ready(s) = futures::poll!(&mut commit) {
                            commits.push(s.unwrap());
                            break;
                        }
                        // Spilled writes over an epoch in memory wait for its seal.
                        drop(commit);
                        let (sealed, given) = waiting.remove(0);
                        last = Some((sealed, backend.seal(EpochId(sealed), given).await.unwrap()));
                    }
                }
                waiting.push((epoch, commits));
                epochs.push((epoch, now.clone()));
            }
            Step::Seal => {
                if !waiting.is_empty() {
                    let (epoch, given) = waiting.remove(0);
                    last = Some((epoch, backend.seal(EpochId(epoch), given).await.unwrap()));
                }
            }
            Step::Restart { same_process } => {
                drop(handles);
                if !same_process {
                    backend = process(&files);
                }
                generation += 1;
                waiting.clear();
                let sealed = last.as_ref().map(|(epoch, _)| *epoch);
                epochs.retain(|(epoch, _)| Some(*epoch) == sealed);
                now = epochs.last().map_or_else(Model::new, |(_, m)| m.clone());
                let from = last.as_ref().map(|(epoch, snapshots)| Restore {
                    epoch: EpochId(*epoch),
                    snapshots,
                });
                let (ns, slots) = (ns(1), StateSlots::new(SLOTS, []));
                let open = |groups| backend.open(&ns, generation, groups, &slots, from);
                handles = [open(0..2).await.unwrap(), open(2..4).await.unwrap()];
            }
        }
        for (epoch, model) in epochs.iter().rev().take(4) {
            for (i, h) in handles.iter().enumerate() {
                let groups = if i == 0 { 0..2 } else { 2..4 };
                let mine: Vec<_> = (model.iter())
                    .filter(|(k, _)| crate::key::in_groups(k, &groups))
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                assert_eq!(
                    all(&**h, groups.clone(), *epoch).await,
                    mine,
                    "epoch {epoch}"
                );
                let keys: Vec<Bytes> = (groups.clone())
                    .flat_map(|g| (0..2).flat_map(move |s| (0..6).map(move |u| (g, s, u))))
                    .map(|(g, s, u)| full(g, s, u))
                    .collect();
                let refs: Vec<KeyRef<'_>> = keys.iter().map(|k| KeyRef(k)).collect();
                let found = h.multi_get(&refs, EpochId(*epoch)).await.unwrap();
                let want: Vec<_> = keys.iter().map(|k| model.get(k).cloned()).collect();
                assert_eq!(found, want, "epoch {epoch}");
            }
        }
    }
}

const KEY_HEAD: usize = crate::key::KEY_HEAD_BYTES;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(400))]
    #[test]
    fn reads_match_a_map_over_commits_spills_and_seals(steps in prop::collection::vec(step(), 1..60)) {
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        rt.block_on(check(steps));
    }
}

/// `count` files of an old merge that hold nothing the tests read, each valid in the key groups that `valid` gives it.
fn old_files(shared: &Shared, count: u32, valid: impl Fn(u32) -> Valid) -> Vec<Arc<FileEntry>> {
    let file = |n: u32| {
        let only = key(100, SLOTS[0], &format!("{n:05}"));
        Arc::new(FileEntry {
            name: shared.dir.data_file(1_000_000 + u64::from(n)),
            size: 16 << 20,
            footer_crc: 0,
            at: Stamp {
                epoch: EpochId(0),
                part: 0,
            },
            level: 2,
            first: only.clone(),
            last: KeyEnd {
                bytes: only,
                open: false,
            },
            rows: 1,
            cuts: 0,
            // Without bounds no row of the file would count, and the seal would leave it out.
            slots: Arc::from([SlotBounds {
                from: SLOTS[0],
                to: SLOTS[0],
                min: [0; 8],
                max: [0xff; 8],
            }]),
            version: 0,
            features: 0,
            largest_block: 1 << 15,
            valid: valid(n),
            cuts_applied: None,
            cut_bytes: 0,
        })
    };
    (0..count).map(file).collect()
}

/// A seal whose manifest would be too large fails with an error that says so, writes no manifest, and ends the store.
#[tokio::test]
async fn a_seal_over_the_limits_of_the_manifest_is_refused() {
    // Nearly 2,000 key groups that do not touch, without two that differ from file to file: no list is stored twice.
    let scattered = |n: u32| {
        // Key group 100, where the files have their row, stays in all of them.
        let without = [100 + n % 1_900, n / 1_900 * 7 + 3];
        let groups = (0..2_000).filter(|i| !without.contains(i));
        let groups = groups.map(|i| 50 + 2 * i);
        let groups = groups.map(|g| g..g + 1).collect();
        Valid::Slots(Arc::from([(SLOTS[0], groups)]))
    };
    for (bytes, limit) in [(false, "4001 files"), (true, "the limit is 16777216")] {
        let (backend, files) = setup();
        let mut h = open(&backend, 0..4).await;
        h.put(k(0, "a"), v("1"));
        let one = h.commit_epoch(EpochId(1)).await.unwrap();
        backend.seal(EpochId(1), vec![one]).await.unwrap();

        let shared = backend.shared().unwrap();
        let more = if bytes {
            old_files(&shared, 3_000, scattered)
        } else {
            // With the file of epoch 1 and that of epoch 2: as many as a manifest may have.
            old_files(&shared, 3_998, |_| Valid::All)
        };
        {
            let mut inner = lock(&shared.inner);
            let mut base = (*inner.base).clone();
            // The seals give this back.
            shared.budget.charge(more.len() * ENTRY_BYTES).unwrap();
            base.files.extend(more);
            inner.base = shared.uses.version(base);
        }
        let mut epoch = 2;
        if !bytes {
            h.put(k(0, "a"), v("2"));
            let two = h.commit_epoch(EpochId(2)).await.unwrap();
            backend.seal(EpochId(2), vec![two]).await.unwrap();
            assert_eq!(lock(&shared.inner).base.files.len(), 4_000);
            epoch = 3;
        }
        h.put(k(0, "b"), v("3"));
        let given = h.commit_epoch(EpochId(epoch)).await.unwrap();
        let why = backend.seal(EpochId(epoch), vec![given]).await.unwrap_err();
        assert!(why.to_string().contains(limit), "{why}");
        let listed: Vec<_> = files.list("state").try_collect().await.unwrap();
        let manifest = shared.dir.manifest(EpochId(epoch));
        assert!(listed.iter().all(|f| f.name != manifest));
        h.put(k(0, "c"), v("4"));
        assert!(h.commit_epoch(EpochId(epoch + 1)).await.is_err());
    }
}

/// A row larger than a file, and two that fill one, go to the storage in one create request a file: a spill and a seal
/// hold such a row already, so they never upload it in parts. Other users hold the rest of the pool.
#[tokio::test]
async fn large_rows_of_a_spill_and_a_seal_are_created_whole() {
    let noise = |seed: u64, bytes: usize| -> Bytes {
        let mut x = seed * 2 + 1;
        let words = std::iter::repeat_with(|| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x.to_le_bytes()
        });
        words.flatten().take(bytes).collect()
    };
    let rows = [(1, 50 << 20), (2, 20 << 20), (3, 20 << 20)].map(|(seed, bytes)| {
        let name = format!("{seed}");
        (k(0, &name), noise(seed, bytes))
    });
    // How many rows are spilled before the seal.
    for spilled in [0, 2, 3] {
        let files = Arc::new(MemFiles::default());
        // The first step of an upload would fail.
        files.fail_upload.store(1, Ordering::Relaxed);
        let limit = 512 << 20;
        let pool = TreePool::new(&MemoryConfig {
            limit: Some(limit),
            quantum: 1,
            spill_scratch_reserve: 0,
            ..MemoryConfig::default()
        });
        let shared_pool: Arc<dyn MemoryPool> = Arc::clone(&pool) as _;
        let backend = NativeBackend::new(
            Arc::clone(&files) as _,
            Arc::clone(&shared_pool),
            NativeOptions::default(),
        )
        .unwrap();
        let mut h = open(&backend, 0..4).await;
        let id = pool.register("other users", None);
        let mut others = Reservation::new(shared_pool, id);
        others.try_grow(limit - pool.reserved()).unwrap();

        for (i, (key, value)) in rows.iter().enumerate() {
            h.put(key.clone(), value.clone());
            if i + 1 == spilled {
                force_spill(&backend).await;
            }
        }
        let given = h.commit_epoch(EpochId(1)).await.unwrap();
        backend.seal(EpochId(1), vec![given]).await.unwrap();
        assert_eq!(files.fail_upload.load(Ordering::Relaxed), 1, "no upload");
        // A reader holds the row itself and needs memory of the pool for it.
        drop(others);
        for (key, value) in &rows {
            assert!(get(&*h, key, 1).await.as_ref() == Some(value), "{key:?}");
        }
    }
}

/// A first write of 70 files is one run: a seal that has to wait for merges moves or merges all of it, with an older and a
/// newer run over the same keys, and never a part of it.
#[tokio::test]
async fn a_first_write_of_seventy_files_moves_as_one_run() {
    let files: Arc<dyn StateFiles> = Arc::new(MemFiles::default());
    let pool = TreePool::new(&MemoryConfig {
        limit: Some(16 << 30),
        quantum: 1,
        spill_scratch_reserve: 0,
        ..MemoryConfig::default()
    });
    let options = NativeOptions {
        // All rows wait for the seal. They share their bytes, so the test itself needs little memory.
        write_buffer_bytes: 4 << 30,
        ..NativeOptions::default()
    };
    let backend = NativeBackend::new(files, pool, options).unwrap();
    let mut h = open(&backend, 0..4).await;
    let user = |i: u32| format!("{i:03}");
    // Two such rows do not fit in one file.
    let large = Bytes::from(vec![0; 15 << 20]);

    let run = async {
        for epoch in 1..=6 {
            match epoch {
                2 => (0..70).for_each(|i| h.put(k(0, &user(i)), large.clone())),
                _ => (0..70)
                    .step_by(10)
                    .for_each(|i| h.put(k(0, &user(i)), v(&format!("epoch {epoch}")))),
            }
            let given = h.commit_epoch(EpochId(epoch)).await.unwrap();
            backend.seal(EpochId(epoch), vec![given]).await.unwrap();
            let base = Arc::clone(&lock(&backend.shared().unwrap().inner).base);
            let of_two = base.files.iter().filter(|f| f.at.epoch == EpochId(2));
            let levels: Vec<u8> = of_two.map(|f| f.level).collect();
            if epoch == 2 {
                assert_eq!(levels.len(), 70);
            }
            assert!(levels.iter().all(|level| *level == levels[0]), "{levels:?}");
        }
    };
    tokio::time::timeout(Duration::from_secs(120), run)
        .await
        .unwrap();
    for i in 0..70 {
        let want = if i % 10 == 0 {
            v("epoch 6")
        } else {
            large.clone()
        };
        assert!(get(&*h, &k(0, &user(i)), 6).await == Some(want), "row {i}");
    }
}

/// A spill keeps the rows of a windowed slot in a file apart from the others, and each file says which slots count. If one
/// of its handles ends before its commit, its key groups count in neither file.
#[tokio::test]
async fn a_spill_with_windows_counts_only_for_the_handles_that_commit() {
    let (backend, files) = setup();
    let mut a = open(&backend, 0..4).await;
    let mut b = open(&backend, 4..8).await;
    let [windows, other] = SLOTS;
    // Windows close: each epoch deletes from the same key up to a higher one, and so the window of the epoch before. A
    // range delete that hides nothing leaves no trace to learn from.
    let mut sealed = Vec::new();
    for epoch in 1..=3 {
        for (h, group) in [(&mut a, 0), (&mut b, 5)] {
            h.put(key(group, windows, &format!("{epoch}")), v("window"));
            h.put(key(group, other, "x"), v(&format!("{epoch}")));
            let to = key(group, windows, &format!("{epoch}"));
            h.delete_range(KeyRef(&key(group, windows, "")), KeyRef(&to));
        }
        let given = vec![
            a.commit_epoch(EpochId(epoch)).await.unwrap(),
            b.commit_epoch(EpochId(epoch)).await.unwrap(),
        ];
        sealed = backend.seal(EpochId(epoch), given).await.unwrap();
    }
    let of_b = all(&*b, 4..8, 3).await;
    assert_eq!(of_b.len(), 2, "{of_b:?}");

    for (h, group) in [(&mut a, 0), (&mut b, 5)] {
        h.put(key(group, windows, "9"), v("spilled"));
        h.put(key(group, other, "x"), v("spilled"));
    }
    force_spill(&backend).await;
    drop(b);
    let of_a = a.commit_epoch(EpochId(4)).await.unwrap();
    // The checkpoint still names what `b` committed last.
    let last = backend
        .seal(EpochId(4), vec![of_a, sealed[1].clone()])
        .await
        .unwrap();

    let base = Arc::clone(&lock(&backend.shared().unwrap().inner).base);
    let spilled: Vec<_> = (base.files.iter())
        .filter(|f| f.at.epoch == EpochId(4) && f.rows > 0)
        .collect();
    assert_eq!(spilled.len(), 2, "one file a kind: {spilled:?}");
    for file in &spilled {
        let counts = |group| SLOTS.map(|slot| file.valid.contains(group, slot));
        assert_eq!(counts(0).iter().filter(|c| **c).count(), 1, "{file:?}");
        assert_eq!(counts(5), [false; 2], "{file:?}");
    }

    // Also in a new process, where one handle has all key groups.
    let after = process(&files);
    let slots = StateSlots::new(SLOTS, []);
    let from = Restore {
        epoch: EpochId(4),
        snapshots: &last,
    };
    let h = after.open(&ns(1), 2, 0..8, &slots, Some(from)).await;
    let h = h.unwrap();
    assert_eq!(all(&*h, 4..8, 4).await, of_b);
    let of_a = all(&*h, 0..4, 4).await;
    assert_eq!(of_a.len(), 3, "{of_a:?}");
    assert_eq!(get(&*h, &key(0, other, "x"), 4).await, Some(v("spilled")));
}

/// A range may end behind its slot with fewer bytes than the head of a key has.
#[tokio::test]
async fn a_range_with_a_short_end_hides_its_rows_in_files_too() {
    let (backend, _) = setup();
    let slot = StateSlot(255);
    let slots = StateSlots::new([slot], []);
    let mut h = (backend.open(&ns(1), 1, 0..2, &slots, None).await).unwrap();
    let keys = ["a", "b"].map(|user| key(0, slot, user));
    for key in &keys {
        h.put(key.clone(), v("1"));
    }
    let one = h.commit_epoch(EpochId(1)).await.unwrap();
    backend.seal(EpochId(1), vec![one]).await.unwrap();
    h.delete_range(KeyRef(&keys[1]), KeyRef(&[0, 0, 1]));
    let two = h.commit_epoch(EpochId(2)).await.unwrap();
    for step in ["committed", "spilled", "sealed"] {
        match step {
            "spilled" => force_spill(&backend).await,
            "sealed" => drop(backend.seal(EpochId(2), vec![two.clone()]).await.unwrap()),
            _ => {}
        }
        assert_eq!(get(&*h, &keys[0], 2).await, Some(v("1")), "{step}");
        assert_eq!(get(&*h, &keys[1], 2).await, None, "{step}");
    }
}

/// Range deletes that do not join go to the files with the rows. Otherwise they fill the buffer for good.
#[tokio::test]
async fn many_separate_ranges_do_not_fill_the_buffer() {
    let (_, files) = setup();
    let pool = TreePool::new(&MemoryConfig::default());
    let options = NativeOptions {
        write_buffer_bytes: 128 << 20,
        ..NativeOptions::default()
    };
    let backend = NativeBackend::new(Arc::clone(&files), pool, options).unwrap();
    let mut h = open(&backend, 0..4).await;
    // Long keys, so that the ranges take about 120 MB, and the buffer has 80 MiB.
    let end = "x".repeat(4_000);
    let user = |n: u32| k(n % 4, &format!("{n:06}{end}"));
    for n in 0..30_000 {
        h.put(user(n), v("1"));
    }
    let one = h.commit_epoch(EpochId(1)).await.unwrap();
    backend.seal(EpochId(1), vec![one]).await.unwrap();
    for n in 0..30_000 {
        // Every second row, so that no two ranges touch.
        if n / 4 % 2 == 0 {
            let to = [&user(n)[..], b"\0"].concat();
            h.delete_range(KeyRef(&user(n)), KeyRef(&to));
        }
        if n % 2_000 == 0 {
            let flushed = tokio::time::timeout(Duration::from_secs(60), h.flush()).await;
            flushed.expect("a flush waits for memory").unwrap();
        }
    }
    let used = backend.shared().unwrap().budget.used();
    assert!(
        used < 50 << 20,
        "{used} bytes of range deletes stay in memory"
    );
    let kept: Vec<Bytes> = (0..30_000).filter(|n| n / 4 % 2 == 1).map(user).collect();
    let is_right = |rows: Vec<(Bytes, Bytes)>| {
        let mut want = kept.clone();
        want.sort();
        rows.into_iter().map(|(k, _)| k).eq(want)
    };
    let two = h.commit_epoch(EpochId(2)).await.unwrap();
    assert!(is_right(all(&*h, 0..4, 2).await), "committed");
    let sealed = backend.seal(EpochId(2), vec![two]).await.unwrap();
    assert!(is_right(all(&*h, 0..4, 2).await), "sealed");
    let from = Restore {
        epoch: EpochId(2),
        snapshots: &sealed,
    };
    let next = process(&files);
    let slots = StateSlots::new(SLOTS, []);
    let h = (next.open(&ns(1), 2, 0..4, &slots, Some(from)).await).unwrap();
    assert!(is_right(all(&*h, 0..4, 2).await), "restored");
}

/// The handles of one spill share its files. The range deletes of one that never commits count for nobody.
#[tokio::test]
async fn spilled_ranges_of_a_handle_that_does_not_commit_hide_nothing() {
    let (backend, files) = setup();
    let mut handles = [open(&backend, 0..2).await, open(&backend, 2..4).await];
    let user = |h: usize, n: u32| k(u32::try_from(h).unwrap() * 2, &format!("{n:03}"));
    let mut given = Vec::new();
    for (i, h) in handles.iter_mut().enumerate() {
        (0..200).for_each(|n| h.put(user(i, n), v("1")));
        given.push(h.commit_epoch(EpochId(1)).await.unwrap());
    }
    let first = backend.seal(EpochId(1), given).await.unwrap();
    for (i, h) in handles.iter_mut().enumerate() {
        for n in (0..200).step_by(2) {
            let to = [&user(i, n)[..], b"\0"].concat();
            h.delete_range(KeyRef(&user(i, n)), KeyRef(&to));
        }
    }
    force_spill(&backend).await;
    let two = handles[0].commit_epoch(EpochId(2)).await.unwrap();
    let mut sealed = backend.seal(EpochId(2), vec![two]).await.unwrap();
    sealed.push(first[1].clone());
    assert_eq!(all(&*handles[0], 0..2, 2).await.len(), 100);

    let next = process(&files);
    let from = Restore {
        epoch: EpochId(2),
        snapshots: &sealed,
    };
    let slots = StateSlots::new(SLOTS, []);
    let h = (next.open(&ns(1), 2, 0..4, &slots, Some(from)).await).unwrap();
    assert_eq!(all(&*h, 0..2, 2).await.len(), 100);
    assert_eq!(all(&*h, 2..4, 2).await.len(), 200);
}
