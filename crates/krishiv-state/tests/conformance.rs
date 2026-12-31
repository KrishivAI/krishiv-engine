// SPDX-License-Identifier: Apache-2.0
//! The state backend conformance suite (P4-T010 acceptance): every case runs over `Memory` and, with the feature
//! `slatedb`, over `SlateDb`.
//! SlateDB's fencing and durability tests are in `src/slate/tests.rs` (they need crate-private access).

#![expect(
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::TryStreamExt as _;
use krishiv_state::key::{encode_key, encode_window_key, group_start, window_bound};
use krishiv_state::{
    KeyGroup, KeyRef, MemoryBackend, StateBackend, StateHandle, StateNamespace, StateOperatorId,
    StateSnapshot,
};
use krishiv_types::stream::{EpochId, QueryId};
use proptest::prelude::*;

type Handle = Box<dyn StateHandle>;

fn ns() -> StateNamespace {
    StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(7),
        name: Arc::from("agg"),
    }
}

fn g(n: u32) -> KeyGroup {
    KeyGroup::new(n).unwrap_or_else(|| unreachable!("valid key group"))
}

fn b(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

/// The backends under test, by name.
fn backends() -> Vec<(&'static str, Arc<dyn StateBackend>)> {
    let mut all: Vec<(&'static str, Arc<dyn StateBackend>)> =
        vec![("memory", Arc::new(MemoryBackend::new()))];
    all.extend(durable::backends());
    all
}

/// The durable backends this build has: none.
#[cfg(not(feature = "slatedb"))]
mod durable {
    use super::*;

    pub(super) fn backends() -> Vec<(&'static str, Arc<dyn StateBackend>)> {
        Vec::new()
    }
}

/// The durable backends this build has, and what only they can do.
#[cfg(feature = "slatedb")]
mod durable {
    use krishiv_state::{SlateDbBackend, SlateDbOptions, StateStore};
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt as _};

    use super::*;

    pub(super) fn backends() -> Vec<(&'static str, Arc<dyn StateBackend>)> {
        vec![("slatedb", Arc::new(slate(&Arc::new(InMemory::new()), "q1")))]
    }

    fn slate(store: &Arc<InMemory>, root: &str) -> SlateDbBackend {
        let store: Arc<dyn ObjectStore> = Arc::clone(store) as Arc<dyn ObjectStore>;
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
        let be = slate(&store, "old/root");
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
        let moved = slate(&store, "new/place");
        let r = open(&moved, 0..16, Some(&s)).await;
        assert_eq!(get(&*r, &k, 1).await, Some(b("v")));
    }
}

async fn open(be: &dyn StateBackend, groups: Range<u32>, from: Option<&StateSnapshot>) -> Handle {
    be.open(&ns(), 1, groups, from.map_or(&[], std::slice::from_ref))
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

#[tokio::test(flavor = "multi_thread")]
async fn restore_returns_to_the_snapshot_epoch() {
    for (name, be) in backends() {
        let mut h = open(&*be, 0..16, None).await;
        let (k1, k2) = (encode_key(g(1), b"a"), encode_key(g(9), b"b"));
        h.put(k1.clone(), b("1"));
        let s1 = commit(&mut *h, 1).await;
        h.put(k2.clone(), b("2"));
        h.delete(k1.clone());
        commit(&mut *h, 2).await;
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
        let s1 = commit(&mut *h, 1).await;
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
        commit(&mut *r, 2).await;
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
        let s = commit(&mut *h, 1).await;
        let mut bad = s.clone();
        bad.checksum ^= 1;
        assert!(
            be.open(&ns(), 1, 0..16, std::slice::from_ref(&bad))
                .await
                .is_err(),
            "{name}"
        );
        let mut wider = s.clone();
        wider.groups = 0..32;
        assert!(
            be.open(&ns(), 1, 0..32, std::slice::from_ref(&wider))
                .await
                .is_err(),
            "{name}"
        );
        assert!(
            be.open(&ns(), 1, 0..32, std::slice::from_ref(&s))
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
    DeleteRange(u32, u8, u32, u8),
    Flush,
    Commit,
    Restore(usize),
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        4 => (0..4_u32, 0..6_u8, any::<u8>()).prop_map(|(g, k, v)| Step::Put(g, k, v)),
        2 => (0..4_u32, 0..6_u8).prop_map(|(g, k)| Step::Delete(g, k)),
        1 => (0..4_u32, 0..6_u8, 0..4_u32, 0..6_u8).prop_map(|(a, x, b, y)| Step::DeleteRange(a, x, b, y)),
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
    be.open(&ns(), 1, groups.clone(), from)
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
    out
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
    (snaps, model)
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
        for (r, epoch) in [
            (0..16, 1),
            (16..32, 1),
            (32..64, 1),
            (8..32, 1),
            (16..64, 2),
        ] {
            let mut h = open(&*be, r.clone(), None).await;
            h.put(mkey(r.start, 0), b("v"));
            snap.insert((r.start, r.end), commit(&mut *h, epoch).await);
        }
        let pick = |rs: &[(u32, u32)]| rs.iter().map(|r| snap[r].clone()).collect::<Vec<_>>();
        for (groups, from, why) in [
            (0..64, pick(&[(0, 16), (32, 64)]), "none of the snapshots"),
            (0..33, pick(&[(0, 16), (16, 32)]), "none of the snapshots"),
            (0..32, pick(&[(0, 16), (8, 32)]), "two snapshots own"),
            (0..64, pick(&[(0, 16), (16, 64)]), "different epochs"),
        ] {
            let Err(e) = be.open(&ns(), 1, groups.clone(), &from).await else {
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

/// Runs `steps` on `be` and checks every committed epoch's state against a `BTreeMap` model.
async fn run_model(be: &dyn StateBackend, steps: &[Step]) -> Result<(), String> {
    let mut h = open(be, 0..4, None).await;
    let mut working = Model::new();
    let mut committed: Vec<(StateSnapshot, Model)> = Vec::new();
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
            Step::DeleteRange(a, x, b2, y) => {
                let (from, to) = (mkey(*a, *x), mkey(*b2, *y));
                h.delete_range(KeyRef(&from), KeyRef(&to));
                if from < to {
                    working.retain(|k, _| *k < from || *k >= to);
                }
            }
            Step::Flush => h.flush().await.map_err(|e| e.to_string())?,
            Step::Commit => {
                epoch += 1;
                let snap = commit(&mut *h, epoch).await;
                committed.push((snap, working.clone()));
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
                let (snap, model) = committed[i].clone();
                drop(h);
                h = open(be, 0..4, Some(&snap)).await;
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
