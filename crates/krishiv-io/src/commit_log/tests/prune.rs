// SPDX-License-Identifier: Apache-2.0
//! Pruning the log after a checkpoint (QA3-4): the listing stays bounded however many commits a
//! directory takes, and reads see the same files as without pruning.

use super::*;

/// Appends `n` commits (file `f<i>` each) on top of `base`; returns the last version.
async fn append(l: &CommitLog<'_>, mut base: Option<u64>, from: u64, n: u64) -> Option<u64> {
    for i in from..from + n {
        let v = l
            .commit(
                base,
                &entry(
                    &format!("w{i}"),
                    CommitMode::Append,
                    &[&format!("f{i:04}")],
                    &[],
                ),
            )
            .await
            .unwrap();
        base = Some(v);
    }
    base
}

/// Overwrites with one file `o<i>` per commit, `n` times.
async fn overwrite(l: &CommitLog<'_>, n: u64) -> Option<u64> {
    let mut base = None;
    for i in 0..n {
        let remove: Vec<String> = match base {
            Some(_) => l.snapshot().await.unwrap().files.into_keys().collect(),
            None => Vec::new(),
        };
        let remove: Vec<&str> = remove.iter().map(String::as_str).collect();
        let v = l
            .commit(
                base,
                &entry(
                    &format!("w{i}"),
                    CommitMode::Overwrite,
                    &[&format!("o{i:04}")],
                    &remove,
                ),
            )
            .await
            .unwrap();
        base = Some(v);
    }
    base
}

#[tokio::test]
async fn a_directory_overwritten_many_times_keeps_a_bounded_log() {
    let s = setup();
    let l = log(&s);
    let n = 6 * CHECKPOINT_EVERY + 7;
    let last = overwrite(&l, n).await;
    assert_eq!(last, Some(n - 1));
    let (entries, checkpoints) = l.listing().await.unwrap();
    // Two checkpoints at most, and the entries since the older one.
    assert!(checkpoints.len() <= 2, "{checkpoints:?}");
    assert!(
        entries.len() <= usize::try_from(2 * CHECKPOINT_EVERY).unwrap(),
        "{} entries",
        entries.len()
    );
    assert_eq!(
        checkpoints,
        vec![5 * CHECKPOINT_EVERY - 1, 6 * CHECKPOINT_EVERY - 1]
    );
    assert_eq!(entries.first().copied(), Some(5 * CHECKPOINT_EVERY));
    let snap = l.snapshot().await.unwrap();
    assert_eq!(names(&snap), vec![format!("o{:04}", n - 1)]);
    assert_eq!(snap.version, Some(n - 1));
}

#[tokio::test]
async fn pruning_keeps_every_file_and_the_versions_since_the_older_checkpoint() {
    let s = setup();
    let l = log(&s);
    let n = 3 * CHECKPOINT_EVERY + 2;
    append(&l, None, 0, n).await;
    let snap = l.snapshot().await.unwrap();
    assert_eq!(snap.files.len(), usize::try_from(n).unwrap());
    // The older checkpoint and every version after it read; older ones are reported as pruned.
    let kept = 2 * CHECKPOINT_EVERY - 1;
    assert_eq!(
        l.snapshot_at(kept).await.unwrap().files.len(),
        usize::try_from(kept + 1).unwrap()
    );
    assert_eq!(
        l.snapshot_at(kept + 3).await.unwrap().files.len(),
        usize::try_from(kept + 4).unwrap()
    );
    let e = l.snapshot_at(kept - 1).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCommitLogCorrupt);
    assert!(
        e.to_string()
            .contains(&format!("was pruned: the log keeps versions from {kept}")),
        "{e}"
    );
    // A version the log never reached is still "does not exist", not "pruned".
    assert!(
        l.snapshot_at(n + 5)
            .await
            .unwrap_err()
            .to_string()
            .contains("does not exist")
    );
}

#[tokio::test]
async fn the_first_checkpoint_prunes_nothing() {
    let s = setup();
    let l = log(&s);
    append(&l, None, 0, CHECKPOINT_EVERY + 1).await;
    let (entries, checkpoints) = l.listing().await.unwrap();
    assert_eq!(
        entries.len(),
        usize::try_from(CHECKPOINT_EVERY + 1).unwrap()
    );
    assert_eq!(checkpoints, vec![CHECKPOINT_EVERY - 1]);
    assert!(l.snapshot_at(0).await.is_ok());
}

/// A reader whose listing predates two checkpoints finds its entries gone and lists again.
#[tokio::test]
async fn a_read_whose_listing_was_pruned_lists_again() {
    let s = setup();
    let l = log(&s);
    let base = append(&l, None, 0, 10).await;
    let stale = l.versions().await.unwrap();
    append(&l, base, 10, 2 * CHECKPOINT_EVERY).await;
    // The stale listing alone no longer replays.
    let (entries, checkpoint) = stale.clone();
    let e = l.replay(entries, checkpoint, u64::MAX).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCommitLogCorrupt);
    assert!(l.pruned_since(checkpoint).await.unwrap());
    let snap = l.snapshot_listed(stale).await.unwrap().unwrap();
    assert_eq!(snap, l.snapshot().await.unwrap());
    assert_eq!(
        snap.files.len(),
        usize::try_from(10 + 2 * CHECKPOINT_EVERY).unwrap()
    );
}

/// A replay that fails for another reason (a corrupt entry, no prune since the listing) is
/// reported, not retried.
#[tokio::test]
async fn a_corrupt_entry_is_not_taken_for_a_prune() {
    let s = setup();
    let l = log(&s);
    append(&l, None, 0, 3).await;
    s.inner
        .put(
            &Path::from(format!("t/_krishiv_log/{:020}.json", 1)),
            Bytes::from_static(b"not json").into(),
        )
        .await
        .unwrap();
    let e = l.snapshot().await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCommitLogCorrupt);
    assert!(!l.pruned_since(None).await.unwrap());
    // With a checkpoint the newest listing names, no prune happened either.
    let s2 = setup();
    let l2 = log(&s2);
    append(&l2, None, 0, CHECKPOINT_EVERY + 1).await;
    assert!(!l2.pruned_since(Some(CHECKPOINT_EVERY - 1)).await.unwrap());
}
