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
    let snap = l.snapshot_at(0).await.unwrap();
    assert_eq!(snap.version, Some(0));
    assert_eq!(names(&snap), vec!["f0000"]);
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
/// reported, not retried: the retrying reader lists once for the read and once to see that no
/// prune happened.
#[tokio::test]
async fn a_corrupt_entry_is_not_taken_for_a_prune() {
    let f = fault_setup();
    let l = f.log();
    append(&l, None, 0, 3).await;
    f.inner
        .put(
            &Path::from(format!("t/_krishiv_log/{:020}.json", 1)),
            Bytes::from_static(b"not json").into(),
        )
        .await
        .unwrap();
    let lists = f.fault.stats().lists;
    let e = l.snapshot_if_exists().await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCommitLogCorrupt);
    assert!(e.to_string().contains("version 1"), "{e}");
    assert_eq!(f.fault.stats().lists - lists, 2);
    // With a checkpoint the newest listing names, no prune happened either.
    let s2 = setup();
    let l2 = log(&s2);
    append(&l2, None, 0, CHECKPOINT_EVERY + 1).await;
    assert!(!l2.pruned_since(Some(CHECKPOINT_EVERY - 1)).await.unwrap());
}

/// Commits up to version `2 * CHECKPOINT_EVERY + 2` on top of a writer's base 10, so the slot
/// after the base (11) was pruned before that writer commits.
async fn stale_base_log(l: &CommitLog<'_>) -> Option<u64> {
    let base = append(l, None, 0, 11).await;
    let last = append(l, base, 11, 2 * CHECKPOINT_EVERY - 8).await;
    assert_eq!(last, Some(2 * CHECKPOINT_EVERY + 2));
    let (entries, checkpoints) = l.listing().await.unwrap();
    assert_eq!(entries.first().copied(), Some(CHECKPOINT_EVERY));
    assert_eq!(checkpoints.len(), 2);
    base
}

/// Writes the data object of `name` (relative to the root `t`), as a writer does before its commit.
async fn data(s: &Setup, name: &str) {
    s.inner
        .put(
            &Path::from(format!("t/{name}")),
            Bytes::from_static(b"x").into(),
        )
        .await
        .unwrap();
}

/// A writer whose base is older than the pruned range must not commit into its empty slot: no
/// reader replays it (review of #1132, finding 1). An append lands after the newest version.
#[tokio::test]
async fn an_append_on_a_pruned_base_commits_on_the_newest_version() {
    let s = setup();
    let l = log(&s);
    let base = stale_base_log(&l).await;
    data(&s, "late0001").await;
    let newest = 2 * CHECKPOINT_EVERY + 2;
    let v = l
        .commit(base, &entry("late", CommitMode::Append, &["late0001"], &[]))
        .await
        .unwrap();
    assert_eq!(v, newest + 1);
    let snap = l.snapshot().await.unwrap();
    assert!(snap.files.contains_key("late0001"));
    assert_eq!(snap.version, Some(newest + 1));
    // The entry written into the pruned slot was taken back.
    let (entries, _) = l.listing().await.unwrap();
    assert!(!entries.contains(&11), "{entries:?}");
}

/// An overwrite on a pruned base lost a race, as on any base older than the newest version.
#[tokio::test]
async fn an_overwrite_on_a_pruned_base_conflicts() {
    let s = setup();
    let l = log(&s);
    let base = stale_base_log(&l).await;
    let e = l
        .commit(
            base,
            &entry("late", CommitMode::Overwrite, &["late0001"], &["f0000"]),
        )
        .await
        .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivConcurrentCommit);
    let snap = l.snapshot().await.unwrap();
    assert!(!snap.files.contains_key("late0001"));
    assert!(snap.files.contains_key("f0000"));
    let (entries, _) = l.listing().await.unwrap();
    assert!(!entries.contains(&11), "{entries:?}");
}

/// The same through a keyed commit: it looks for its key, then commits on the newest version.
#[tokio::test]
async fn a_keyed_commit_on_a_pruned_base_commits_on_the_newest_version() {
    let s = setup();
    let l = log(&s);
    let base = stale_base_log(&l).await;
    data(&s, "late0001").await;
    let mut e = entry("late", CommitMode::Append, &["late0001"], &[]);
    e.idempotency_key = Some("k-late".to_owned());
    let newest = 2 * CHECKPOINT_EVERY + 2;
    assert_eq!(
        l.commit_keyed(base, &e).await.unwrap(),
        Keyed::Committed(newest + 1)
    );
    assert_eq!(l.key_version("k-late").await.unwrap(), Some(newest + 1));
    // A retry of the statement finds it.
    assert_eq!(
        l.commit_keyed(base, &e).await.unwrap(),
        Keyed::Committed(newest + 1)
    );
}

/// A version 0 that was pruned is not created again: the log is not empty.
#[tokio::test]
async fn initialize_on_a_pruned_log_does_not_take_version_0() {
    let s = setup();
    let l = log(&s);
    stale_base_log(&l).await;
    let created = l
        .initialize(&entry("init", CommitMode::Append, &["init"], &[]))
        .await
        .unwrap();
    assert!(!created);
    let (entries, _) = l.listing().await.unwrap();
    assert!(!entries.contains(&0), "{entries:?}");
    assert!(!l.snapshot().await.unwrap().files.contains_key("init"));
}

/// A checkpoint for a version that was pruned meanwhile (a writer that stalled before writing
/// it) is not written: replaying to it finds nothing (review of #1132, finding 2).
#[tokio::test]
async fn no_checkpoint_is_written_for_a_pruned_version() {
    let s = setup();
    let l = log(&s);
    append(&l, None, 0, 2 * CHECKPOINT_EVERY + 3).await;
    let e = l.write_checkpoint(40).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCommitLogCorrupt);
    let (_, checkpoints) = l.listing().await.unwrap();
    assert_eq!(
        checkpoints,
        vec![CHECKPOINT_EVERY - 1, 2 * CHECKPOINT_EVERY - 1]
    );
    assert!(l.snapshot_at(40).await.is_err());
}

/// A reader that finds the entries after its checkpoint gone while that checkpoint is still
/// there (a prune still deleting, or one that stopped part way) lists again: the prune is known
/// from the newer checkpoint it needed (review of #1132, finding 3).
#[tokio::test]
async fn a_read_during_a_prune_that_kept_the_listed_checkpoint_lists_again() {
    let s = setup();
    let l = log(&s);
    let base = append(&l, None, 0, CHECKPOINT_EVERY + 7).await;
    let stale = l.versions().await.unwrap();
    assert_eq!(stale.1, Some(CHECKPOINT_EVERY - 1));
    append(&l, base, CHECKPOINT_EVERY + 7, CHECKPOINT_EVERY).await;
    // A prune from the newest checkpoint deleted the first entries after the listed one, and not
    // yet that checkpoint.
    for v in CHECKPOINT_EVERY..CHECKPOINT_EVERY + 7 {
        s.inner
            .delete(&Path::from(format!("t/_krishiv_log/{v:020}.json")))
            .await
            .unwrap();
    }
    assert!(l.pruned_since(stale.1).await.unwrap());
    let snap = l.snapshot_listed(stale).await.unwrap().unwrap();
    assert_eq!(
        snap.files.len(),
        usize::try_from(2 * CHECKPOINT_EVERY + 7).unwrap()
    );
}

/// A prune with a delete that fails deletes the rest, leaves the log readable, and the next prune
/// deletes the rest.
#[tokio::test(start_paused = true)]
async fn a_prune_that_stopped_part_way_is_finished_by_the_next() {
    let f = fault_setup();
    let l = f.log();
    let base = append(&l, None, 0, 2 * CHECKPOINT_EVERY - 1).await;
    f.fault.fail_next_deletes(1);
    // Version 2 * CHECKPOINT_EVERY - 1 checkpoints and prunes; one delete fails.
    let base = append(&l, base, 2 * CHECKPOINT_EVERY - 1, 1).await;
    let (entries, checkpoints) = l.listing().await.unwrap();
    assert_eq!(
        checkpoints,
        vec![CHECKPOINT_EVERY - 1, 2 * CHECKPOINT_EVERY - 1]
    );
    // The first delete (version 0) failed; every later object was still deleted (review of
    // #1132: one undeletable object must not keep the rest).
    assert_eq!(entries.first().copied(), Some(0), "{entries:?}");
    assert_eq!(
        entries.get(1).copied(),
        Some(CHECKPOINT_EVERY),
        "{entries:?}"
    );
    let snap = l.snapshot().await.unwrap();
    assert_eq!(
        snap.files.len(),
        usize::try_from(2 * CHECKPOINT_EVERY).unwrap()
    );
    // A pinned version before the kept checkpoint reads as pruned from that checkpoint on, not
    // from a stray entry.
    let e = l.snapshot_at(40).await.unwrap_err();
    assert!(
        e.to_string().contains(&format!(
            "was pruned: the log keeps versions from {}",
            CHECKPOINT_EVERY - 1
        )),
        "{e}"
    );
    // The next checkpoint's prune deletes what the stopped one left.
    append(&l, base, 2 * CHECKPOINT_EVERY, CHECKPOINT_EVERY).await;
    let (entries, checkpoints) = l.listing().await.unwrap();
    assert_eq!(
        checkpoints,
        vec![2 * CHECKPOINT_EVERY - 1, 3 * CHECKPOINT_EVERY - 1]
    );
    assert_eq!(entries.first().copied(), Some(2 * CHECKPOINT_EVERY));
    assert_eq!(
        l.snapshot().await.unwrap().files.len(),
        usize::try_from(3 * CHECKPOINT_EVERY).unwrap()
    );
}

/// The first prune of a log grown before pruning existed deletes at most `MAX_PRUNED_OBJECTS`,
/// oldest first; the next checkpoint's prune continues.
#[tokio::test]
async fn a_prune_deletes_at_most_the_cap_and_the_next_continues() {
    let s = setup();
    let l = log(&s);
    let old = 24 * CHECKPOINT_EVERY - 1;
    // A log written without checkpoints or pruning: entries 0..old.
    for v in 0..old {
        let e = entry(
            &format!("w{v}"),
            CommitMode::Append,
            &[&format!("f{v:04}")],
            &[],
        );
        s.inner
            .put(
                &Path::from(format!("t/_krishiv_log/{v:020}.json")),
                encode_entry(&e).into(),
            )
            .await
            .unwrap();
    }
    // Version `old` checkpoints (nothing older to keep); the next checkpoint prunes up to it.
    append(&l, Some(old - 1), old, CHECKPOINT_EVERY + 1).await;
    let (entries, _) = l.listing().await.unwrap();
    let cap = u64::try_from(MAX_PRUNED_OBJECTS).unwrap();
    assert_eq!(entries.first().copied(), Some(cap));
    append(
        &l,
        Some(old + CHECKPOINT_EVERY),
        old + CHECKPOINT_EVERY + 1,
        CHECKPOINT_EVERY,
    )
    .await;
    let (entries, _) = l.listing().await.unwrap();
    assert_eq!(entries.first().copied(), Some(old + CHECKPOINT_EVERY + 1));
    assert_eq!(
        l.snapshot().await.unwrap().files.len(),
        usize::try_from(old + 2 * CHECKPOINT_EVERY + 1).unwrap()
    );
}

/// A log over a [`FaultStore`] that does not retry, so a fault reaches the commit log.
struct FaultSetup {
    io: IoContext,
    store: StoreId,
    inner: Arc<InMemory>,
    fault: Arc<crate::io::FaultStore>,
}

impl FaultSetup {
    fn log(&self) -> CommitLog<'_> {
        CommitLog::new(
            &self.io,
            self.store.clone(),
            Path::from("t"),
            "memory://prune/t".to_owned(),
        )
    }
}

fn fault_setup() -> FaultSetup {
    let inner = Arc::new(InMemory::new());
    let fault = crate::io::FaultStore::new(Arc::clone(&inner) as Arc<dyn ObjectStore>);
    let sched = IoScheduler::new(IoConfig {
        max_retries: 0,
        ..IoConfig::default()
    });
    let store = StoreId::new("memory://prune");
    sched.register_store(store.clone(), Arc::clone(&fault) as Arc<dyn ObjectStore>);
    FaultSetup {
        io: sched.context(),
        store,
        inner,
        fault,
    }
}

/// A put whose slot looks pruned only because others committed two checkpoints after it before
/// its listing ran is the commit's own: the checkpoint replayed it (review of #1132: an
/// `initialize` or an overwrite that succeeded must not be reported as lost).
#[tokio::test]
async fn an_entry_replayed_into_a_checkpoint_is_its_own() {
    let s = setup();
    let l = log(&s);
    append(&l, None, 0, 2 * CHECKPOINT_EVERY + 3).await;
    let (_, checkpoints) = l.listing().await.unwrap();
    assert_eq!(
        checkpoints,
        vec![CHECKPOINT_EVERY - 1, 2 * CHECKPOINT_EVERY - 1]
    );
    // `initialize`'s version 0, and an entry in the middle, as the writers put them.
    for (v, e) in [
        (0, entry("w0", CommitMode::Append, &["f0000"], &[])),
        (11, entry("w11", CommitMode::Overwrite, &["f0011"], &[])),
    ] {
        assert_eq!(
            l.live_put(PutIfAbsent::Created, v, &e, true).await.unwrap(),
            PutIfAbsent::Created
        );
    }
    // A stale put into a pruned slot (its files are in no checkpoint) is taken back.
    l.io.put_object(
        &l.store,
        &l.entry_path(12),
        Bytes::from(encode_entry(&entry(
            "late",
            CommitMode::Append,
            &["late"],
            &[],
        ))),
    )
    .await
    .unwrap();
    let late = entry("late", CommitMode::Append, &["late"], &[]);
    data(&s, "late").await;
    assert_eq!(
        l.live_put(PutIfAbsent::Created, 12, &late, true)
            .await
            .unwrap(),
        PutIfAbsent::Exists
    );
    assert!(!l.listing().await.unwrap().0.contains(&12));
    // An entry that adds nothing cannot be told apart: taken as stale.
    let empty = entry("w13", CommitMode::Overwrite, &[], &[]);
    assert_eq!(
        l.live_put(PutIfAbsent::Created, 13, &empty, true)
            .await
            .unwrap(),
        PutIfAbsent::Exists
    );
}

/// With an idempotency key the checkpoint's key decides, whatever later overwrites removed.
#[tokio::test]
async fn a_keyed_entry_replayed_into_a_checkpoint_is_its_own() {
    let s = setup();
    let l = log(&s);
    let base = append(&l, None, 0, 5).await;
    data(&s, "own0001").await;
    let mut own = entry("own", CommitMode::Append, &["own0001"], &[]);
    own.idempotency_key = Some("k-own".to_owned());
    assert_eq!(l.commit(base, &own).await.unwrap(), 5);
    // An overwrite removes the keyed entry's file; later commits prune its slot.
    let o = entry("o", CommitMode::Overwrite, &["o0001"], &["own0001"]);
    let base = l.commit(Some(5), &o).await.unwrap();
    append(&l, Some(base), 7, 2 * CHECKPOINT_EVERY - 4).await;
    let (entries, checkpoints) = l.listing().await.unwrap();
    assert_eq!(checkpoints.len(), 2);
    assert!(!entries.contains(&5), "{entries:?}");
    assert_eq!(
        l.live_put(PutIfAbsent::Created, 5, &own, true)
            .await
            .unwrap(),
        PutIfAbsent::Created
    );
    // The same key at another version is an earlier commit of the statement, not this put.
    assert_eq!(
        l.live_put(PutIfAbsent::Created, 6, &own, true)
            .await
            .unwrap(),
        PutIfAbsent::Exists
    );
    // A checkpoint pruned since the listing is skipped: the newer one has the key too.
    l.io.delete(&l.store, &l.checkpoint_path(CHECKPOINT_EVERY - 1))
        .await
        .unwrap();
    assert!(
        l.replayed_into(&checkpoints, 5, &own).await.unwrap(),
        "{checkpoints:?}"
    );
    assert!(!l.replayed_into(&[1, 3], 5, &own).await.unwrap());
}

/// A listing that fails after a put is tried again; one that fails twice is an error, and the
/// entry stays (it may be committed: nothing that a reader may have seen is taken back).
#[tokio::test]
async fn a_listing_that_fails_after_a_put_is_tried_again() {
    let f = fault_setup();
    let l = f.log();
    let base = append(&l, None, 0, 3).await;
    f.fault.fail_next_lists(1);
    let v = l
        .commit(base, &entry("w3", CommitMode::Append, &["f0003"], &[]))
        .await
        .unwrap();
    assert_eq!(v, 3);
    f.fault.fail_next_lists(2);
    let lists = f.fault.stats().lists;
    let e = l
        .commit(Some(3), &entry("w4", CommitMode::Append, &["f0004"], &[]))
        .await
        .unwrap_err();
    assert_eq!(f.fault.stats().lists - lists, 2);
    assert!(e.to_string().contains("transient"), "{e}");
    let snap = l.snapshot().await.unwrap();
    assert_eq!(snap.version, Some(4));
    assert!(snap.files.contains_key("f0004"));
}

/// An own append that a later overwrite replaced, found stale after its slot was pruned, does not
/// commit again: the overwrite deleted its objects after committing, and the newest snapshot would
/// name missing files (review of #1132, P2). With its objects still there it commits on the newest
/// version, as a stale writer's append does.
#[tokio::test]
async fn an_own_append_whose_files_an_overwrite_deleted_conflicts_when_found_stale() {
    let s = setup();
    let l = log(&s);
    let base = append(&l, None, 0, 5).await;
    data(&s, "own0001").await;
    let own = entry("own", CommitMode::Append, &["own0001"], &[]);
    assert_eq!(l.commit(base, &own).await.unwrap(), 5);
    // The overwrite commits, then deletes the object it replaced.
    let o = entry("o", CommitMode::Overwrite, &["o0001"], &["own0001"]);
    let after = l.commit(Some(5), &o).await.unwrap();
    s.inner.delete(&Path::from("t/own0001")).await.unwrap();
    append(&l, Some(after), 7, 2 * CHECKPOINT_EVERY - 4).await;
    let (entries, checkpoints) = l.listing().await.unwrap();
    assert_eq!(checkpoints.len(), 2);
    assert!(!entries.contains(&5), "{entries:?}");
    let newest = l.snapshot().await.unwrap().version;
    // The stalled writer's put of slot 5 lands only now, then its listing runs.
    let e = l.commit(base, &own).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivConcurrentCommit);
    let snap = l.snapshot().await.unwrap();
    assert_eq!(snap.version, newest);
    assert!(!snap.files.contains_key("own0001"));
    assert!(!l.listing().await.unwrap().0.contains(&5));
    // With the object back, the same append commits on the newest version.
    data(&s, "own0001").await;
    let v = l.commit(base, &own).await.unwrap();
    assert_eq!(Some(v), newest.map(|n| n + 1));
    assert!(l.snapshot().await.unwrap().files.contains_key("own0001"));
}

/// Time travel to a version a prune removed says so even when an older checkpoint outlived a
/// failed prune (review of #1132, nit): the second-newest checkpoint bounds what the log keeps.
#[tokio::test]
async fn a_pruned_version_is_named_so_when_an_old_checkpoint_survived() {
    let s = setup();
    let l = log(&s);
    let c0 = CHECKPOINT_EVERY - 1;
    let base = append(&l, None, 0, 2 * CHECKPOINT_EVERY).await;
    let old =
        l.io.get_object(&l.store, &l.checkpoint_path(c0))
            .await
            .unwrap()
            .unwrap();
    append(&l, base, 2 * CHECKPOINT_EVERY, CHECKPOINT_EVERY).await;
    let (_, checkpoints) = l.listing().await.unwrap();
    assert_eq!(
        checkpoints,
        vec![2 * CHECKPOINT_EVERY - 1, 3 * CHECKPOINT_EVERY - 1]
    );
    // The oldest checkpoint, as a prune whose delete of it failed leaves it.
    l.io.put_object(&l.store, &l.checkpoint_path(c0), old)
        .await
        .unwrap();
    let e = l.snapshot_at(c0 + 1).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCommitLogCorrupt);
    assert!(
        e.to_string().contains(&format!(
            "was pruned: the log keeps versions from {}",
            2 * CHECKPOINT_EVERY - 1
        )),
        "{e}"
    );
}
