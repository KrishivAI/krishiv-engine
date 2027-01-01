// SPDX-License-Identifier: Apache-2.0
//! The state backend conformance suite (P4-T010 acceptance): every case runs over `Memory`, `Native` and, with the
//! feature `slatedb`, over `SlateDb`.
//! SlateDB's fencing and durability tests are in `src/slate/tests.rs` (they need crate-private access).
//! With `KRISHIV_TEST_S3_ENDPOINT` set, the two durable stores keep their files on that S3 server (own store design,
//! T11; needs `--features krishiv-store/cloud`).

#![expect(
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::TryStreamExt as _;
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_state::native::plain::PlainFiles;
use krishiv_state::native::{NativeBackend, NativeOptions};
use krishiv_state::{
    KeyGroup, KeyRef, MemoryBackend, Restore, StateBackend, StateHandle, StateNamespace,
    StateOperatorId, StateSlot, StateSlots, StateSnapshot, StateStore, key,
};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;
use proptest::prelude::*;

#[path = "faults/s3.rs"]
mod s3;

type Handle = Box<dyn StateHandle>;

/// The slot of the state under test.
const S: StateSlot = StateSlot(7);

/// The slots every handle is opened with.
fn slots() -> StateSlots {
    StateSlots::new([S], [])
}

fn encode_key(group: KeyGroup, user: &[u8]) -> Bytes {
    key::encode_key(group, S, user)
}

fn encode_window_key(group: KeyGroup, end: i64, user: &[u8]) -> Bytes {
    key::encode_window_key(group, S, end, user)
}

fn window_bound(group: KeyGroup, end: i64) -> Bytes {
    key::window_bound(group, S, end)
}

fn group_start(group: KeyGroup) -> Bytes {
    key::slot_start(group, S)
}

fn ns() -> StateNamespace {
    StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(7),
    }
}

fn g(n: u32) -> KeyGroup {
    KeyGroup::new(n).unwrap_or_else(|| unreachable!("valid key group"))
}

fn b(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

fn native(store: Arc<dyn ObjectStore>, root: &str) -> NativeBackend {
    let store = StateStore::for_tests(store);
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let files = PlainFiles::new(store, Path::from(root));
    NativeBackend::new(Arc::new(files), pool, NativeOptions::default())
        .unwrap_or_else(|e| panic!("{e}"))
}

/// An empty place for one backend: a store in memory, or a root of its own on the S3 server, which all runs share.
fn place() -> (Arc<dyn ObjectStore>, String) {
    match s3::connect() {
        Some(server) => (server, format!("conformance/{}", uuid::Uuid::new_v4())),
        None => (Arc::new(InMemory::new()), "q1".to_owned()),
    }
}

/// The backends under test, by name.
fn backends() -> Vec<(&'static str, Arc<dyn StateBackend>)> {
    let mut all: Vec<(&'static str, Arc<dyn StateBackend>)> =
        vec![("memory", Arc::new(MemoryBackend::new()))];
    let (store, root) = place();
    all.push(("native", Arc::new(native(store, &root))));
    all.extend(durable::backends());
    all
}

/// The SlateDB backends of a build without them.
#[cfg(not(feature = "slatedb"))]
mod durable {
    use super::*;

    pub(super) fn backends() -> Vec<(&'static str, Arc<dyn StateBackend>)> {
        Vec::new()
    }
}

/// The SlateDB backends, and what only they can do.
#[cfg(feature = "slatedb")]
mod durable {
    use krishiv_state::{SlateDbBackend, SlateDbOptions};
    use object_store::ObjectStoreExt as _;

    use super::*;

    pub(super) fn backends() -> Vec<(&'static str, Arc<dyn StateBackend>)> {
        let ((store, root), (other, other_root)) = (place(), place());
        let one_delete = SlateDbBackend::new(
            StateStore::for_tests(other),
            Path::from(other_root),
            &SlateDbOptions {
                range_deletes_per_commit: 1,
                ..SlateDbOptions::default()
            },
        );
        vec![
            ("slatedb", Arc::new(slate(store, &root))),
            ("slatedb, one range delete per commit", Arc::new(one_delete)),
        ]
    }

    fn slate(store: Arc<dyn ObjectStore>, root: &str) -> SlateDbBackend {
        SlateDbBackend::new(
            StateStore::for_tests(store),
            Path::from(root),
            &SlateDbOptions::default(),
        )
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_copied_checkpoint_root_restores_from_its_new_place() {
        // Memory snapshots name process memory, not files: relocation is the durable backend's.
        let store = Arc::new(InMemory::new());
        let be = slate(Arc::clone(&store) as _, "old/root");
        let mut h = open(&be, 0..16, None).await;
        let k = encode_key(g(2), b"k");
        h.put(k.clone(), b("v"));
        let s = commit(&mut *h, 1).await;
        drop(h);
        let objects: Vec<_> = store
            .list(Some(&Path::from("old/root")))
            .try_collect()
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        for o in objects {
            let rel: Vec<_> = o.location.parts().skip(2).collect();
            let to = Path::from_iter(Path::from("new/place").parts().chain(rel));
            store
                .copy(&o.location, &to)
                .await
                .unwrap_or_else(|e| panic!("{e}"));
            store
                .delete(&o.location)
                .await
                .unwrap_or_else(|e| panic!("{e}"));
        }
        let moved = slate(Arc::clone(&store) as _, "new/place");
        let r = open(&moved, 0..16, Some(&s)).await;
        assert_eq!(get(&*r, &k, 1).await, Some(b("v")));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_thousand_idle_epochs_write_no_object() {
        let store = Arc::new(InMemory::new());
        let be = slate(Arc::clone(&store) as _, "q1");
        let mut h = open(&be, 0..16, None).await;
        for k in 0..4 {
            h.put(mkey(k, 0), b("v"));
        }
        let first = commit(&mut *h, 1).await;
        let objects = async || {
            let listed: Vec<_> = (store.list(None).try_collect().await)
                .unwrap_or_else(|e: object_store::Error| panic!("{e}"));
            listed.len()
        };
        let before = objects().await;
        for epoch in 2..=1_001 {
            assert_eq!(commit(&mut *h, epoch).await, first);
            h.release(EpochId(epoch - 1)).await;
        }
        assert_eq!(objects().await, before);
        let want = all(&*h, 1_001).await;
        assert_eq!(want.len(), 4);
        drop(h);
        let r = open_at(&be, 0..16, 1_001, std::slice::from_ref(&first)).await;
        assert_eq!(all(&*r, 1_001).await, want);
    }
}

async fn open(be: &dyn StateBackend, groups: Range<u32>, from: Option<&StateSnapshot>) -> Handle {
    be.open(
        &ns(),
        1,
        groups,
        &slots(),
        from.map(std::slice::from_ref).and_then(Restore::for_tests),
    )
    .await
    .unwrap_or_else(|e| panic!("open: {e}"))
}

async fn get(h: &dyn StateHandle, key: &Bytes, at: u64) -> Option<Bytes> {
    let keys = [KeyRef(key)];
    let mut v = h
        .multi_get(&keys, EpochId(at))
        .await
        .unwrap_or_else(|e| panic!("get: {e}"));
    v.pop().flatten()
}

async fn commit(h: &mut dyn StateHandle, epoch: u64) -> StateSnapshot {
    h.commit_epoch(EpochId(epoch))
        .await
        .unwrap_or_else(|e| panic!("commit: {e}"))
}

/// Seals checkpoint `epoch` over `snapshots`.
async fn seal(be: &dyn StateBackend, epoch: u64, snaps: Vec<StateSnapshot>) -> Vec<StateSnapshot> {
    be.seal(EpochId(epoch), snaps)
        .await
        .unwrap_or_else(|e| panic!("seal: {e}"))
}

/// Commits `epoch` on the only handle and seals the checkpoint. A store may refuse to open a snapshot before that.
async fn checkpoint(be: &dyn StateBackend, h: &mut dyn StateHandle, epoch: u64) -> StateSnapshot {
    let given = commit(h, epoch).await;
    let mut sealed = seal(be, epoch, vec![given]).await;
    assert_eq!(sealed.len(), 1);
    sealed.remove(0)
}

async fn scan(h: &dyn StateHandle, from: &[u8], to: &[u8], at: u64) -> Vec<(Bytes, Bytes)> {
    h.scan_range(KeyRef(from), KeyRef(to), EpochId(at))
        .try_collect()
        .await
        .unwrap_or_else(|e| panic!("scan: {e}"))
}

async fn all(h: &dyn StateHandle, at: u64) -> Vec<(Bytes, Bytes)> {
    scan(h, &group_start(g(0)), &group_start(g(64)), at).await
}

#[tokio::test(flavor = "multi_thread")]
async fn reads_see_committed_epochs_only() {
    for (name, be) in backends() {
        let mut h = open(&*be, 0..16, None).await;
        let k = encode_key(g(3), b"k");
        h.put(k.clone(), b("v1"));
        assert_eq!(get(&*h, &k, 1).await, None, "{name}: buffered");
        h.flush().await.unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(get(&*h, &k, 1).await, None, "{name}: flushed, uncommitted");
        assert!(all(&*h, 1).await.is_empty(), "{name}: scan of flushed");
        commit(&mut *h, 1).await;
        assert_eq!(get(&*h, &k, 1).await, Some(b("v1")), "{name}: committed");
        h.put(k.clone(), b("v2"));
        h.flush().await.unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(get(&*h, &k, 2).await, Some(b("v1")), "{name}: epoch 2 open");
        commit(&mut *h, 2).await;
        assert_eq!(get(&*h, &k, 2).await, Some(b("v2")), "{name}");
        assert_eq!(get(&*h, &k, 1).await, Some(b("v1")), "{name}: older epoch");
        assert_eq!(all(&*h, 1).await, vec![(k.clone(), b("v1"))], "{name}");
    }
}

/// A caller that orders its keys without their key group asks in no order of the encoded keys. It must neither miss a
/// row nor get one that a range delete covers.
#[tokio::test(flavor = "multi_thread")]
async fn keys_in_any_order_get_their_own_values() {
    for (name, be) in backends() {
        let mut h = open(&*be, 0..16, None).await;
        // Each epoch has keys of its own in every group, so its files overlap those of the others.
        for epoch in 1..=4_u8 {
            for group in 0..16 {
                for k in (0..40).filter(|k| k % 4 == epoch - 1) {
                    h.put(mkey(group, k), Bytes::from(vec![epoch, k]));
                }
            }
            checkpoint(&*be, &mut *h, u64::from(epoch)).await;
        }
        for group in (0..16).step_by(3) {
            h.delete(mkey(group, 1));
            h.delete_range(KeyRef(&mkey(group, 10)), KeyRef(&mkey(group, 20)));
        }
        checkpoint(&*be, &mut *h, 5).await;

        let expected = |group: u32, k: u8| {
            let deleted = group.is_multiple_of(3) && (k == 1 || (10..20).contains(&k));
            (k < 40 && !deleted).then(|| Bytes::from(vec![k % 4 + 1, k]))
        };
        // By user key first and by group second, some keys that were never written, and the first ones again.
        let by_user = (0..42).flat_map(|k| (0..16).map(move |group| (group, k)));
        let mut asked: Vec<(u32, u8)> = by_user.collect();
        asked.extend_from_within(..20);
        for _ in 0..2 {
            let keys: Vec<Bytes> = asked.iter().map(|(group, k)| mkey(*group, *k)).collect();
            let refs: Vec<KeyRef<'_>> = keys.iter().map(|k| KeyRef(k)).collect();
            let found = h.multi_get(&refs, EpochId(5)).await;
            let found = found.unwrap_or_else(|e| panic!("{name}: {e}"));
            assert_eq!(found.len(), asked.len(), "{name}");
            for ((group, k), found) in asked.iter().zip(found) {
                assert_eq!(
                    found,
                    expected(*group, *k),
                    "{name}: group {group}, key {k}"
                );
            }
            asked.reverse();
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn restore_returns_to_the_snapshot_epoch() {
    for (name, be) in backends() {
        let mut h = open(&*be, 0..16, None).await;
        let (k1, k2) = (encode_key(g(1), b"a"), encode_key(g(9), b"b"));
        h.put(k1.clone(), b("1"));
        let s1 = checkpoint(&*be, &mut *h, 1).await;
        h.put(k2.clone(), b("2"));
        h.delete(k1.clone());
        checkpoint(&*be, &mut *h, 2).await;
        drop(h);
        let r = open(&*be, 0..16, Some(&s1)).await;
        assert_eq!(all(&*r, 1).await, vec![(k1.clone(), b("1"))], "{name}");
        drop(r);
        // A restore onto a narrower range keeps only its own key groups.
        let r = open(&*be, 8..16, Some(&s1)).await;
        assert!(
            all(&*r, 1).await.is_empty(),
            "{name}: group 1 projected away"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn delete_range_evicts_windows_below_the_watermark_pre_1970_first() {
    for (name, be) in backends() {
        let mut h = open(&*be, 0..16, None).await;
        let wins = [-86_400_000_000_i64, -1, 0, 5_000_000, 9_000_000];
        for (i, w) in wins.iter().enumerate() {
            h.put(encode_window_key(g(4), *w, b"k"), b(&i.to_string()));
        }
        h.put(encode_window_key(g(5), -1, b"k"), b("other group"));
        commit(&mut *h, 1).await;
        // Watermark 0: windows ending before 0 are evicted, pre-1970 ones included.
        h.delete_range(KeyRef(&group_start(g(4))), KeyRef(&window_bound(g(4), 0)));
        commit(&mut *h, 2).await;
        let left: Vec<_> = all(&*h, 2).await.into_iter().map(|(_, v)| v).collect();
        assert_eq!(
            left,
            vec![b("2"), b("3"), b("4"), b("other group")],
            "{name}"
        );
        assert_eq!(all(&*h, 1).await.len(), 6, "{name}: epoch 1 unchanged");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_epoch_leaves_no_visible_write() {
    for (name, be) in backends() {
        let mut h = open(&*be, 0..16, None).await;
        let k = encode_key(g(1), b"k");
        h.put(k.clone(), b("committed"));
        let s1 = checkpoint(&*be, &mut *h, 1).await;
        h.put(k.clone(), b("lost"));
        h.put(encode_key(g(2), b"new"), b("lost"));
        h.flush().await.unwrap_or_else(|e| panic!("{e}"));
        drop(h); // the attempt dies before epoch 2 commits
        let mut r = open(&*be, 0..16, Some(&s1)).await;
        assert_eq!(
            all(&*r, 9).await,
            vec![(k.clone(), b("committed"))],
            "{name}"
        );
        checkpoint(&*be, &mut *r, 2).await;
        assert_eq!(
            all(&*r, 2).await,
            vec![(k.clone(), b("committed"))],
            "{name}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_or_foreign_snapshot_is_a_hard_error() {
    for (name, be) in backends() {
        let mut h = open(&*be, 0..16, None).await;
        h.put(encode_key(g(1), b"k"), b("v"));
        let s = checkpoint(&*be, &mut *h, 1).await;
        let mut bad = s.clone();
        bad.checksum ^= 1;
        assert!(
            be.open(
                &ns(),
                1,
                0..16,
                &slots(),
                Restore::for_tests(std::slice::from_ref(&bad))
            )
            .await
            .is_err(),
            "{name}"
        );
        let mut wider = s.clone();
        wider.groups = 0..32;
        assert!(
            be.open(
                &ns(),
                1,
                0..32,
                &slots(),
                Restore::for_tests(std::slice::from_ref(&wider))
            )
            .await
            .is_err(),
            "{name}"
        );
        assert!(
            be.open(
                &ns(),
                1,
                0..32,
                &slots(),
                Restore::for_tests(std::slice::from_ref(&s))
            )
            .await
            .is_err(),
            "{name}"
        );
    }
}

/// One step of the model test.
#[derive(Debug, Clone)]
enum Step {
    Put(u32, u8, u8),
    Delete(u32, u8),
    /// Inside one key group: a range delete never leaves it.
    DeleteRange(u32, u8, u8),
    Flush,
    Commit,
    Restore(usize),
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        4 => (0..4_u32, 0..6_u8, any::<u8>()).prop_map(|(g, k, v)| Step::Put(g, k, v)),
        2 => (0..4_u32, 0..6_u8).prop_map(|(g, k)| Step::Delete(g, k)),
        1 => (0..4_u32, 0..6_u8, 0..6_u8).prop_map(|(g, x, y)| Step::DeleteRange(g, x, y)),
        1 => Just(Step::Flush),
        2 => Just(Step::Commit),
        1 => (0..8_usize).prop_map(Step::Restore),
    ]
}

fn mkey(group: u32, k: u8) -> Bytes {
    encode_key(g(group), &[b'k', k])
}

type Model = BTreeMap<Bytes, Bytes>;

/// Opens `groups` from several snapshots.
async fn open_many(be: &dyn StateBackend, groups: Range<u32>, from: &[StateSnapshot]) -> Handle {
    be.open(&ns(), 1, groups.clone(), &slots(), Restore::for_tests(from))
        .await
        .unwrap_or_else(|e| panic!("open {groups:?}: {e}"))
}

/// The restore of the checkpoint of `epoch`.
fn at(epoch: u64, snapshots: &[StateSnapshot]) -> Option<Restore<'_>> {
    let epoch = EpochId(epoch);
    Some(Restore { epoch, snapshots })
}

/// Opens `groups` from the checkpoint of `epoch`.
async fn open_at(
    be: &dyn StateBackend,
    groups: Range<u32>,
    epoch: u64,
    from: &[StateSnapshot],
) -> Handle {
    be.open(&ns(), 1, groups.clone(), &slots(), at(epoch, from))
        .await
        .unwrap_or_else(|e| panic!("open {groups:?}: {e}"))
}

/// The key groups of `parts` tasks over 64 key groups.
fn split(parts: u32) -> Vec<Range<u32>> {
    (0..parts)
        .map(|i| i * 64 / parts..(i + 1) * 64 / parts)
        .collect()
}

/// Moves the state in `from` to `parts` tasks, each given every snapshot, checks that each holds
/// its part of `model`, writes one key per task in `epoch` and returns the new snapshots.
async fn rescale(
    be: &dyn StateBackend,
    from: &[StateSnapshot],
    parts: u32,
    model: &mut Model,
    epoch: u64,
) -> Vec<StateSnapshot> {
    let mut out = Vec::new();
    for r in split(parts) {
        let what = format!("epoch {epoch}, {r:?} of {parts}");
        let mut h = open_many(be, r.clone(), from).await;
        let part = |m: &Model| -> Vec<(Bytes, Bytes)> {
            m.range(group_start(g(r.start))..group_start(g(r.end)))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        };
        assert_eq!(all(&*h, epoch - 1).await, part(model), "{what}: restored");
        // One key replaced, one deleted, one new.
        let (put, gone) = (mkey(r.start, 0), mkey(r.end - 1, 1));
        let fresh = encode_key(g(r.start), format!("new{epoch}").as_bytes());
        let v = b(&format!("e{epoch}"));
        for k in [put, fresh] {
            h.put(k.clone(), v.clone());
            model.insert(k, v.clone());
        }
        h.delete(gone.clone());
        model.remove(&gone);
        out.push(commit(&mut *h, epoch).await);
        assert_eq!(all(&*h, epoch).await, part(model), "{what}: committed");
    }
    seal(be, epoch, out).await
}

/// Two keys in every key group, written by `parts` tasks and committed as epoch 1.
async fn seeded(be: &dyn StateBackend, parts: u32) -> (Vec<StateSnapshot>, Model) {
    let (mut snaps, mut model) = (Vec::new(), Model::new());
    for r in split(parts) {
        let mut h = open(be, r.clone(), None).await;
        for group in r {
            for k in 0..2 {
                let v = b(&format!("{group}/{k}"));
                h.put(mkey(group, k), v.clone());
                model.insert(mkey(group, k), v);
            }
        }
        snaps.push(commit(&mut *h, 1).await);
    }
    (seal(be, 1, snaps).await, model)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rescale_moves_every_key_group() {
    // Up, down, and rescales of an already rescaled query.
    for steps in [[3, 8, 3, 5], [8, 3, 8, 1], [1, 7, 2, 2]] {
        for (_, be) in backends() {
            let (mut snaps, mut model) = seeded(&*be, steps[0]).await;
            for (epoch, parts) in (2..).zip(&steps[1..]) {
                snaps = rescale(&*be, &snaps, *parts, &mut model, epoch).await;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rescale_starts_from_an_older_epoch() {
    for (_, be) in backends() {
        let (mut first, model) = seeded(&*be, 3).await;
        // The query went on to epoch 2, which is then given up.
        let mut later = model.clone();
        rescale(&*be, &first, 3, &mut later, 2).await;
        first.reverse(); // the order of the snapshots does not matter
        rescale(&*be, &first, 8, &mut model.clone(), 2).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rescale_of_empty_state() {
    for (name, be) in backends() {
        // All of the tasks empty, then only one of them with a key.
        for (epoch, filled) in [(1, None), (2, Some(40))] {
            let mut snaps = Vec::new();
            for r in split(3) {
                let mut h = open(&*be, r.clone(), None).await;
                if let Some(k) = filled.filter(|k| r.contains(k)) {
                    h.put(mkey(k, 0), b("v"));
                }
                snaps.push(commit(&mut *h, epoch).await);
            }
            let snaps = seal(&*be, epoch, snaps).await;
            let mut h = open_many(&*be, 0..64, &snaps).await;
            let mut want: Vec<_> = filled.map(|k| (mkey(k, 0), b("v"))).into_iter().collect();
            assert_eq!(all(&*h, epoch).await, want, "{name}");
            h.put(mkey(63, 0), b("w"));
            commit(&mut *h, epoch + 1).await;
            want.push((mkey(63, 0), b("w")));
            assert_eq!(all(&*h, epoch + 1).await, want, "{name}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn snapshots_that_do_not_fit_together_are_refused() {
    for (name, be) in backends() {
        let mut snap = BTreeMap::new();
        // Each line is one checkpoint.
        for (ranges, epoch) in [
            (vec![0..16, 16..32, 32..64], 1),
            (std::iter::once(8..32).collect(), 1),
            (std::iter::once(16..64).collect(), 2),
        ] {
            let mut given = Vec::new();
            for r in ranges {
                let mut h = open(&*be, r.clone(), None).await;
                h.put(mkey(r.start, 0), b("v"));
                given.push(commit(&mut *h, epoch).await);
            }
            for s in seal(&*be, epoch, given).await {
                snap.insert((s.groups.start, s.groups.end), s);
            }
        }
        let pick = |rs: &[(u32, u32)]| rs.iter().map(|r| snap[r].clone()).collect::<Vec<_>>();
        for (groups, from, why) in [
            (0..64, pick(&[(0, 16), (32, 64)]), "none of the snapshots"),
            (0..33, pick(&[(0, 16), (16, 32)]), "none of the snapshots"),
            (0..32, pick(&[(0, 16), (8, 32)]), "two snapshots own"),
            (
                0..64,
                pick(&[(0, 16), (16, 64)]),
                "newer than the checkpoint",
            ),
        ] {
            let Err(e) = be
                .open(&ns(), 1, groups.clone(), &slots(), at(1, &from))
                .await
            else {
                panic!("{name}: {groups:?} opened, want: {why}");
            };
            // The reason may be the error itself or a cause of it.
            let chain: Vec<_> =
                std::iter::successors(Some(&e as &dyn std::error::Error), |e| e.source())
                    .map(ToString::to_string)
                    .collect();
            assert!(
                chain.iter().any(|m| m.contains(why)),
                "{name}: {why}: {chain:?}"
            );
        }
    }
}

/// Half of the ranges get no write for several epochs, so one checkpoint names snapshots of different epochs. It
/// is restored whole, and by fewer and by more tasks.
#[tokio::test(flavor = "multi_thread")]
async fn a_rescale_reads_the_older_snapshots_of_idle_ranges() {
    for (name, be) in backends() {
        let mut model = Model::new();
        let mut handles = Vec::new();
        for r in split(8) {
            handles.push((r.clone(), open(&*be, r, None).await));
        }
        let mut snaps = Vec::new();
        for epoch in 1..=5 {
            snaps.clear();
            for (i, (r, h)) in handles.iter_mut().enumerate() {
                if epoch == 1 || i % 2 == 0 {
                    for group in r.clone() {
                        let v = b(&format!("{group}@{epoch}"));
                        h.put(mkey(group, 0), v.clone());
                        model.insert(mkey(group, 0), v);
                    }
                }
                snaps.push(commit(&mut **h, epoch).await);
            }
            snaps = seal(&*be, epoch, snaps).await;
        }
        let epochs: Vec<u64> = snaps.iter().map(|s| s.epoch.0).collect();
        // The shared store has one manifest for all ranges.
        let want = if name == "native" {
            [5; 8]
        } else {
            [5, 1, 5, 1, 5, 1, 5, 1]
        };
        assert_eq!(epochs, want, "{name}");
        drop(handles);
        for parts in [8, 3, 16] {
            for r in split(parts) {
                let mut h = open_at(&*be, r.clone(), 5, &snaps).await;
                let want: Vec<_> = model
                    .range(group_start(g(r.start))..group_start(g(r.end)))
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                assert_eq!(all(&*h, 5).await, want, "{name}: {r:?} of {parts}");
                // The handle goes on from the checkpoint, not from an idle range's older epoch.
                assert!(h.commit_epoch(EpochId(5)).await.is_err(), "{name}: {r:?}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_idle_epoch_reports_the_last_snapshot_again() {
    for (name, be) in backends() {
        let mut h = open(&*be, 0..16, None).await;
        let empty = checkpoint(&*be, &mut *h, 1).await;
        assert_eq!(
            checkpoint(&*be, &mut *h, 2).await,
            empty,
            "{name}: nothing written yet"
        );
        h.put(mkey(1, 0), b("a"));
        let third = checkpoint(&*be, &mut *h, 3).await;
        assert_eq!(third.epoch, EpochId(3), "{name}");
        // A flush alone and a range delete that finds no key change nothing.
        h.flush().await.unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(checkpoint(&*be, &mut *h, 4).await, third, "{name}");
        h.delete_range(KeyRef(&mkey(2, 0)), KeyRef(&mkey(2, 1)));
        assert_eq!(checkpoint(&*be, &mut *h, 5).await, third, "{name}");
        assert!(h.commit_epoch(EpochId(5)).await.is_err(), "{name}: twice");
    }
}

/// A write flushed before the barrier still counts at it.
#[tokio::test(flavor = "multi_thread")]
async fn a_flushed_write_is_a_change() {
    for (name, be) in backends() {
        let mut h = open(&*be, 0..16, None).await;
        checkpoint(&*be, &mut *h, 1).await;
        h.put(mkey(1, 0), b("a"));
        h.flush().await.unwrap_or_else(|e| panic!("{e}"));
        let second = checkpoint(&*be, &mut *h, 2).await;
        assert_eq!(second.epoch, EpochId(2), "{name}");
        drop(h);
        let r = open(&*be, 0..16, Some(&second)).await;
        assert_eq!(get(&*r, &mkey(1, 0), 2).await, Some(b("a")), "{name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_last_epochs_are_readable_when_some_are_idle() {
    for (name, be) in backends() {
        let mut h = open(&*be, 0..16, None).await;
        let mut seen = Vec::new();
        for epoch in 1..=12_u64 {
            if matches!(epoch, 1 | 3 | 8 | 9 | 12) {
                h.put(mkey(1, 0), b(&epoch.to_string()));
                seen.push(epoch);
            }
            checkpoint(&*be, &mut *h, epoch).await;
            for back in epoch.saturating_sub(3).max(1)..=epoch {
                let want = seen
                    .iter()
                    .rfind(|e| **e <= back)
                    .map(|e| b(&e.to_string()));
                let got = get(&*h, &mkey(1, 0), back).await;
                assert_eq!(got, want, "{name}: epoch {back} after {epoch}");
            }
        }
    }
}

/// Runs `steps` on `be` and checks every committed epoch's state against a `BTreeMap` model.
async fn run_model(be: &dyn StateBackend, steps: &[Step]) -> Result<(), String> {
    let mut h = open(be, 0..4, None).await;
    let mut working = Model::new();
    let mut committed: Vec<(u64, StateSnapshot, Model)> = Vec::new();
    let mut epoch = 0_u64;
    for s in steps {
        match s {
            Step::Put(gr, k, v) => {
                h.put(mkey(*gr, *k), Bytes::from(vec![*v]));
                working.insert(mkey(*gr, *k), Bytes::from(vec![*v]));
            }
            Step::Delete(gr, k) => {
                h.delete(mkey(*gr, *k));
                working.remove(&mkey(*gr, *k));
            }
            Step::DeleteRange(gr, x, y) => {
                let (from, to) = (mkey(*gr, *x), mkey(*gr, *y));
                h.delete_range(KeyRef(&from), KeyRef(&to));
                if from < to {
                    working.retain(|k, _| *k < from || *k >= to);
                }
            }
            Step::Flush => h.flush().await.map_err(|e| e.to_string())?,
            Step::Commit => {
                epoch += 1;
                let snap = checkpoint(be, &mut *h, epoch).await;
                committed.push((epoch, snap, working.clone()));
                let got: Model = all(&*h, epoch).await.into_iter().collect();
                if got != working {
                    return Err(format!("epoch {epoch}: {got:?} != {working:?}"));
                }
            }
            Step::Restore(i) => {
                if committed.is_empty() {
                    continue;
                }
                let i = i % committed.len();
                committed.truncate(i + 1);
                let (checkpoint, snap, model) = committed[i].clone();
                drop(h);
                // The checkpoint's epoch, above the snapshot's when nothing changed in between.
                h = open_at(be, 0..4, checkpoint, std::slice::from_ref(&snap)).await;
                working = model;
                let at = EpochId(u64::MAX).0;
                let got: Model = all(&*h, at).await.into_iter().collect();
                if got != working {
                    return Err(format!("restore {i}: {got:?} != {working:?}"));
                }
            }
        }
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 24, ..ProptestConfig::default() })]

    #[test]
    fn backends_match_a_btreemap_model(steps in proptest::collection::vec(step(), 1..40)) {
        let rt = tokio::runtime::Runtime::new().unwrap_or_else(|e| panic!("{e}"));
        for (name, be) in backends() {
            let r = rt.block_on(run_model(&*be, &steps));
            prop_assert!(r.is_ok(), "{}: {:?}", name, r);
        }
    }
}
