// SPDX-License-Identifier: Apache-2.0
//! Tests of the clone check: every clone `SlateDB` makes for a rescale passes, and each change to one is found.

use std::ops::Range;
use std::sync::Arc;

use ::slatedb::CloneSourceSpec;
use krishiv_types::stream::{EpochId, QueryId};
use object_store::ObjectStore;
use object_store::memory::InMemory;

use super::super::handle_bytes::SlateHandle;
use super::super::tests::small_and_busy;
use super::super::{SlateDbBackend, SlateDbOptions, StateStore, key_range};
use super::*;
use crate::backend::{StateBackend as _, StateHandle, StateSlots};
use crate::key::{StateSlot, encode_key};
use crate::snapshot::{KeyGroup, Restore, StateNamespace, StateOperatorId, StateSnapshot, overlap};

/// The slot of the state under test.
const S: StateSlot = StateSlot(7);

fn slots() -> StateSlots {
    StateSlots::new([S], [])
}

fn ns() -> StateNamespace {
    StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(3),
    }
}

fn backend() -> SlateDbBackend {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    SlateDbBackend::new(
        StateStore::for_tests(store),
        Path::from("q1"),
        &SlateDbOptions::default(),
    )
    .with_tuning(small_and_busy)
}

/// Writes 32 rows into each of `groups` and commits them as `epoch`.
async fn commit(h: &mut dyn StateHandle, groups: Range<u32>, epoch: u64) -> StateSnapshot {
    for g in groups {
        let group = KeyGroup::new(g).unwrap_or_else(|| unreachable!());
        for i in 0..32 {
            let key = encode_key(group, S, format!("k{i:02}").as_bytes());
            h.put(key, Bytes::from(vec![b'v'; 200]));
        }
    }
    h.commit_epoch(EpochId(epoch))
        .await
        .unwrap_or_else(|e| panic!("{e}"))
}

/// Opens `groups` from `from`, commits `epochs` and returns the last snapshot. The wait lets the compactor, which
/// polls every 50 ms, make sorted runs of the first epochs.
async fn written(
    b: &SlateDbBackend,
    generation: u32,
    groups: Range<u32>,
    from: &[StateSnapshot],
    epochs: Range<u64>,
) -> (Box<dyn StateHandle>, StateSnapshot) {
    let mut h = b
        .open(
            &ns(),
            generation,
            groups.clone(),
            &slots(),
            Restore::for_tests(from),
        )
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let last = epochs.end - 1;
    for epoch in epochs.start..last {
        commit(&mut *h, groups.clone(), epoch).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let snapshot = commit(&mut *h, groups, last).await;
    (h, snapshot)
}

async fn manifest(b: &SlateDbBackend, path: &Path, id: Option<u64>) -> VersionedManifest {
    b.admin(path.clone())
        .read_manifest(id)
        .await
        .unwrap_or_else(|e| panic!("{e}"))
        .unwrap_or_else(|| panic!("no manifest in {path}"))
}

/// A source of a clone, owned: its path, its part and the manifest of its checkpoint.
struct Owned {
    path: Path,
    part: Option<(Bound<Bytes>, Bound<Bytes>)>,
    kept: VersionedManifest,
}

/// Clones `groups` of `from` as `open` does, without opening a writer.
async fn cloned(
    b: &SlateDbBackend,
    groups: Range<u32>,
    from: &[&StateSnapshot],
    to: &str,
) -> (VersionedManifest, Vec<Owned>) {
    let mut sources = Vec::new();
    let mut specs = Vec::new();
    for snapshot in from {
        let handle = SlateHandle::decode(&snapshot.handle).unwrap_or_else(|| panic!("no handle"));
        let path = b.full(&Path::from(handle.path.as_str()));
        let part = overlap(&groups, &handle.groups);
        let mut spec = CloneSourceSpec::with_checkpoint(path.clone(), handle.checkpoint);
        let part = (part != handle.groups || from.len() > 1).then(|| key_range(&part));
        if let Some(range) = part.clone() {
            spec = spec.with_projection_range(range);
        }
        specs.push(spec);
        let latest = manifest(b, &path, None).await;
        let id = latest
            .checkpoints()
            .iter()
            .find(|c| c.id == handle.checkpoint)
            .map(|c| c.manifest_id);
        assert!(id.is_some(), "the checkpoint is gone");
        let kept = manifest(b, &path, id).await;
        sources.push(Owned { path, part, kept });
    }
    let to = b.full(&Path::from(to));
    let mut specs = specs.into_iter();
    let first = specs.next().unwrap_or_else(|| panic!("no source"));
    specs
        .fold(
            b.admin(to.clone()).create_clone_builder_from_source(first),
            ::slatedb::admin::CloneBuilder::with_source,
        )
        .build()
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    (manifest(b, &to, None).await, sources)
}

fn check(clone: &VersionedManifest, sources: &[Owned]) -> Result<(), String> {
    let sources: Vec<_> = sources
        .iter()
        .map(|s| Source {
            path: s.path.clone(),
            part: s.part.clone(),
            kept: &s.kept,
        })
        .collect();
    check_clone(clone, &sources)
}

#[tokio::test(flavor = "multi_thread")]
async fn every_clone_of_a_rescale_passes() {
    let b = backend();
    let (_a, low) = written(&b, 1, 0..8, &[], 1..5).await;
    let (_b, high) = written(&b, 1, 8..16, &[], 1..5).await;
    // Whole, cut, cut in the middle, and merged in both orders of the sources.
    for (i, (groups, from)) in [
        (0..8, vec![&low]),
        (0..4, vec![&low]),
        (3..6, vec![&low]),
        (0..16, vec![&low, &high]),
        (5..11, vec![&high, &low]),
    ]
    .into_iter()
    .enumerate()
    {
        let (clone, sources) = cloned(&b, groups.clone(), &from, &format!("state/c{i}")).await;
        assert!(!clone.l0().is_empty() || !clone.compacted().is_empty());
        assert_eq!(check(&clone, &sources), Ok(()), "{groups:?}");
    }

    // A clone of a clone: files of two generations, and views that are cut already.
    let both = [low.clone(), high.clone()];
    let (_c, middle) = written(&b, 2, 5..11, &both, 5..7).await;
    for (i, groups) in [5..11, 6..9].into_iter().enumerate() {
        let (clone, sources) = cloned(&b, groups.clone(), &[&middle], &format!("state/d{i}")).await;
        assert_eq!(check(&clone, &sources), Ok(()), "{groups:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_clone_checked_against_another_part_or_source_fails() {
    let b = backend();
    let (_a, low) = written(&b, 1, 0..8, &[], 1..4).await;
    let (_b, high) = written(&b, 1, 8..16, &[], 1..4).await;
    let (clone, mut sources) = cloned(&b, 0..4, &[&low], "state/c").await;
    assert_eq!(check(&clone, &sources), Ok(()));
    let (_, others) = cloned(&b, 8..12, &[&high], "state/d").await;
    assert!(check(&clone, &others).is_err());
    sources[0].part = Some(key_range(&(0..5)));
    assert!(check(&clone, &sources).is_err());
}

fn file(n: u64) -> SsTableId {
    SsTableId::new(ulid(n))
}

/// The id with the text form of `n`; the crate has no direct dependency on `ulid`.
fn ulid<T: std::str::FromStr>(n: u64) -> T {
    format!("{n:026}")
        .parse()
        .unwrap_or_else(|_| panic!("not an id: {n}"))
}

/// A clone and its sources in the compared form, with files in level 0 and in a sorted run.
async fn compared() -> (Held, Vec<Part>) {
    let b = backend();
    let (_a, low) = written(&b, 1, 0..8, &[], 1..5).await;
    let (_b, high) = written(&b, 1, 8..16, &[], 1..5).await;
    let (clone, sources) = cloned(&b, 5..11, &[&low, &high], "state/c").await;
    let held = |m: &VersionedManifest| Held::of(m).unwrap_or_else(|e| panic!("{e}"));
    let parts: Vec<_> = sources
        .iter()
        .map(|s| Part {
            path: s.path.to_string(),
            keys: s.part.as_ref().and_then(Keys::of),
            kept: held(&s.kept),
        })
        .collect();
    let clone = held(&clone);
    assert!(clone.l0.len() > 1, "{} level-0 files", clone.l0.len());
    assert!(!clone.runs.is_empty(), "no sorted run");
    assert_eq!(compare(&clone, parts.clone()), Ok(()));
    (clone, parts)
}

#[tokio::test(flavor = "multi_thread")]
async fn each_change_to_a_clone_is_found() {
    type Change = fn(&mut Held);
    let changes: [(&str, Change); 14] = [
        ("a level-0 file left out", |c| {
            c.l0.pop();
        }),
        ("the first level-0 file left out", |c| {
            c.l0.remove(0);
        }),
        ("a file of a run left out", |c| {
            c.runs[0].pop();
        }),
        ("a run left out", |c| {
            c.runs.pop();
        }),
        ("a file added", |c| {
            let mut foreign = c.l0[0].clone();
            foreign.sst.id = file(7);
            c.l0.push(foreign);
        }),
        ("a file there twice", |c| c.l0.push(c.l0[0].clone())),
        ("two level-0 files exchanged", |c| c.l0.swap(0, 1)),
        ("a range without an end", |c| c.l0[0].keys.end = None),
        ("a range that starts too early", |c| {
            c.runs[0][0].keys.start = Bytes::new();
        }),
        ("a file with another index", |c| {
            c.l0[0].sst.info.index_offset += 1;
        }),
        ("a pin removed", |c| c.ancestors[0].pinned = false),
        ("an ancestor removed", |c| {
            c.ancestors.remove(0);
        }),
        ("an ancestor under another path", |c| {
            c.ancestors[0].path.push('x');
        }),
        ("an older sequence number", |c| c.last_seq -= 1),
    ];
    let (clone, parts) = compared().await;
    for (what, change) in changes {
        let mut changed = clone.clone();
        change(&mut changed);
        assert!(compare(&changed, parts.clone()).is_err(), "{what}");
    }
}

#[test]
fn key_ranges_are_cut_at_the_later_start_and_the_earlier_end() {
    let b = |s: &'static str| Bytes::from_static(s.as_bytes());
    let keys = |start, end: Option<&'static str>| Keys::new(b(start), end.map(b));
    let all = Keys::of(&(..)).unwrap_or_else(|| panic!("empty"));
    let bd = keys("b", Some("d")).unwrap_or_else(|| panic!("empty"));
    assert_eq!(bd.cut(&all), Some(bd.clone()));
    assert_eq!(all.cut(&bd), Some(bd.clone()));
    assert_eq!(
        bd.cut(&Keys {
            start: b("c"),
            end: None
        }),
        keys("c", Some("d"))
    );
    assert_eq!(
        bd.cut(&Keys {
            start: b("d"),
            end: None
        }),
        None
    );
    assert_eq!(keys("b", Some("b")), None);
    // An included end holds its key, an excluded start does not.
    assert_eq!(
        Keys::of(&(b("b")..=b("b"))).map(|k| k.contains(&b("b"))),
        Some(true)
    );
    assert_eq!(
        Keys::of(&(Bound::Excluded(b("b")), Bound::Unbounded)).map(|k| k.contains(&b("b"))),
        Some(false)
    );
    assert!(bd.contains(&b("b")) && !bd.contains(&b("d")));
}
