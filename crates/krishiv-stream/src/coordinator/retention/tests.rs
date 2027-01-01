// SPDX-License-Identifier: Apache-2.0
//! R16 (b): `Retention` keeps the newest usable manifests and returns what leaves.

use std::collections::BTreeMap;

use krishiv_types::stream::EpochId;

use super::{Checkpoint, Inherited, Leaving, ManifestState, Retention, min_epochs_to_retain};

fn at(n: u64) -> Checkpoint {
    Checkpoint {
        epoch: EpochId(n),
        slot: n + 10,
    }
}

fn e(n: u64) -> EpochId {
    EpochId(n)
}

fn usable(epochs: &[u64]) -> Vec<(Checkpoint, ManifestState)> {
    epochs
        .iter()
        .map(|n| (at(*n), ManifestState::Usable))
        .collect()
}

/// What leaves once everything below `through + 1` may go.
fn leaving(release: &[u64], unreadable: &[u64], through: Option<u64>) -> Leaving {
    Leaving {
        release: release.iter().map(|n| at(*n)).collect(),
        unreadable: unreadable.iter().map(|n| at(*n)).collect(),
        through: through.map(EpochId),
    }
}

fn retained(r: &Retention) -> Vec<u64> {
    r.retained().map(|e| e.0).collect()
}

fn recorded(kept_from: u64) -> Inherited {
    Inherited {
        kept_from: e(kept_from),
        recorded: true,
    }
}

#[test]
fn keeps_the_newest_usable_manifests_and_releases_the_rest_oldest_first() {
    let mut r = Retention::new(2, usable(&[3, 4, 5]), Inherited::FRESH);
    assert_eq!(retained(&r), [4, 5]);
    // 6 is the first checkpoint that says 3 and 4 may go; they go once 7 follows it.
    assert_eq!(r.stamp(e(6)), e(5));
    assert_eq!(r.durable(at(6)), leaving(&[], &[], None));
    assert_eq!(r.oldest_retained(), Some(e(5)));
    assert_eq!(r.stamp(e(7)), e(6));
    assert_eq!(r.durable(at(7)), leaving(&[3, 4], &[], Some(4)));
    assert_eq!(r.removable_below(), e(5));
    assert!(r.durable(at(7)).is_empty(), "a repeat changes nothing");
    assert_eq!(r.durable(at(8)), leaving(&[5], &[], Some(5)));
    assert_eq!(r.oldest_held_slot(), Some(16));
}

/// Checkpoints below the limit the run started with may be gone or not, so a sweep reads none of
/// them, whether an earlier build's checkpoint set that limit or a recorded one.
#[test]
fn the_oldest_held_checkpoint_is_not_below_the_limit_of_the_start() {
    for records in [true, false] {
        let inherited = Inherited {
            kept_from: e(6),
            recorded: records,
        };
        let mut r = Retention::new(100, usable(&[3, 6, 7]), inherited);
        assert_eq!(r.oldest_held_slot(), Some(at(6).slot));
        let _left = r.durable(at(8));
        assert_eq!(r.oldest_held_slot(), Some(at(6).slot));
    }
}

#[test]
fn keep_one_keeps_only_the_newest() {
    // Zero is treated as one (the conf refuses it before).
    for keep in [0, 1] {
        let mut r = Retention::new(keep, [], Inherited::FRESH);
        assert!(r.durable(at(0)).is_empty());
        assert!(r.durable(at(1)).is_empty());
        assert_eq!(r.durable(at(2)), leaving(&[0], &[], Some(0)));
        assert_eq!(retained(&r), [2]);
    }
}

#[test]
fn an_unreadable_manifest_takes_no_slot_and_leaves_with_its_neighbours() {
    let mut found = usable(&[1, 2]);
    found.push((at(3), ManifestState::Unreadable));
    let mut r = Retention::new(2, found, Inherited::FRESH);
    assert_eq!(retained(&r), [1, 2]);
    assert!(r.durable(at(4)).is_empty());
    assert_eq!(r.durable(at(5)), leaving(&[1], &[], Some(1)));
    assert_eq!(r.durable(at(6)), leaving(&[2], &[3], Some(3)));
    assert_eq!(retained(&r), [5, 6]);
}

/// A start fell back past the damaged checkpoint 3 and made it again: both entries leave.
/// The newest manifest reads, but its state is damaged, so the run started from the one before it.
#[test]
fn a_checkpoint_passed_over_for_its_state_takes_no_slot() {
    let slot = at(5).slot;
    let r = Retention::new(2, usable(&[3, 4, 5]), Inherited::FRESH).passed_over([slot]);
    assert_eq!(retained(&r), [3, 4]);
}

#[test]
fn an_epoch_made_again_after_a_fall_back_counts_once_and_both_entries_leave() {
    let again = Checkpoint {
        epoch: e(3),
        slot: 20,
    };
    let mut found = usable(&[2]);
    found.push((again, ManifestState::Usable));
    found.push((at(3), ManifestState::Unreadable));
    let mut r = Retention::new(2, found, Inherited::FRESH);
    assert_eq!(retained(&r), [2, 3]);
    let next = |n: u64| Checkpoint {
        epoch: e(n),
        slot: n + 17,
    };
    assert!(r.durable(next(4)).is_empty());
    assert_eq!(r.durable(next(5)), leaving(&[2], &[], Some(2)));
    let left = r.durable(next(6));
    assert_eq!(left.release, [again]);
    assert_eq!(left.unreadable, [at(3)]);
}

/// The limit a checkpoint records counts only once that checkpoint is durable, however many were
/// handed over meanwhile.
#[test]
fn a_limit_on_its_way_to_the_store_removes_nothing() {
    let mut r = Retention::new(1, usable(&[0]), Inherited::FRESH);
    let stamps: Vec<u64> = (1..=3).map(|n| r.stamp(e(n)).0).collect();
    assert_eq!(stamps, [1, 2, 3]);
    assert!(r.durable(at(1)).is_empty());
    assert_eq!(r.durable(at(2)), leaving(&[0], &[], Some(0)));
    assert_eq!(r.durable(at(3)), leaving(&[1], &[], Some(1)));
}

/// Checkpoint 2 closes a commit group whose sink commit takes longer than checkpoint 3, so it is
/// told after it. The limit in 3 holds only once 4 follows it.
#[test]
fn a_checkpoint_told_after_a_later_one_does_not_make_that_ones_limit_hold() {
    let mut r = Retention::new(1, [], Inherited::FRESH);
    let stamps: Vec<u64> = (1..=3).map(|n| r.stamp(e(n)).0).collect();
    assert_eq!(stamps, [1, 2, 3]);
    assert!(r.durable(at(1)).is_empty());
    assert!(r.durable(at(3)).is_empty());
    assert_eq!(r.removable_below(), e(1));
    assert_eq!(r.durable(at(2)), leaving(&[1], &[], Some(1)));
    assert_eq!(r.oldest_held_slot(), Some(at(2).slot));
    assert_eq!(r.stamp(e(4)), e(4));
    assert_eq!(r.durable(at(4)), leaving(&[2], &[], Some(2)));
}

/// While the background check runs, the limit stays at the oldest checkpoint it may send the
/// query back to.
#[test]
fn pinned_manifests_hold_the_limit_until_the_background_check_ends() {
    let mut r = Retention::new(1, usable(&[1, 2]), Inherited::FRESH);
    r.pin_start();
    // Only 2 was retained at the start, so only 2 is pinned.
    assert!(r.durable(at(3)).is_empty());
    assert_eq!(r.durable(at(4)), leaving(&[1], &[], Some(1)));
    for n in 5..=20 {
        assert_eq!(r.stamp(e(n)), e(2));
        assert!(r.durable(at(n)).is_empty());
        assert_eq!(r.held_back(), n - 4);
    }
    assert_eq!(r.oldest_retained(), Some(e(2)));
    r.unpin();
    assert_eq!(r.stamp(e(21)), e(21));
    assert!(r.durable(at(21)).is_empty());
    let all: Vec<u64> = (2..=20).collect();
    assert_eq!(r.durable(at(22)), leaving(&all, &[], Some(20)));
    assert_eq!(r.held_back(), 0);
}

/// A restart with a larger `minEpochsToRetain`: what the limit gave up does not count again.
#[test]
fn the_limit_never_falls_across_a_restart() {
    let mut r = Retention::new(100, usable(&[4, 5, 6, 7]), recorded(6));
    assert_eq!(retained(&r), [6, 7]);
    assert_eq!(r.stamp(e(8)), e(6));
    // 7 recorded the limit already and 8 follows it.
    assert_eq!(r.durable(at(8)), leaving(&[4, 5], &[], Some(5)));
    assert_eq!(r.stamp(e(9)), e(6));
    assert!(r.durable(at(9)).is_empty());
    assert_eq!(retained(&r), [6, 7, 8, 9]);
}

/// The checkpoints of a build that recorded no limit: the newest becomes the limit, and nothing
/// is removed before a second checkpoint of this build is durable.
#[test]
fn an_inherited_limit_that_no_checkpoint_records_is_recorded_first() {
    let found = usable(&[4, 5, 6, 7]);
    let inherited = Inherited {
        kept_from: e(7),
        recorded: false,
    };
    let mut r = Retention::new(100, found, inherited);
    assert_eq!(r.stamp(e(8)), e(7));
    assert!(r.durable(at(8)).is_empty());
    assert_eq!(r.durable(at(9)), leaving(&[4, 5, 6], &[], Some(6)));
}

#[test]
fn a_failed_delete_comes_back_with_the_next_change() {
    let mut r = Retention::new(1, usable(&[0, 1]), Inherited::FRESH);
    assert!(r.durable(at(2)).is_empty());
    let first = r.durable(at(3));
    assert_eq!(first, leaving(&[0, 1], &[], Some(1)));
    r.retry(first);
    assert_eq!(r.durable(at(4)), leaving(&[0, 1, 2], &[], Some(2)));
    assert_eq!(
        r.durable(at(5)),
        leaving(&[3], &[], Some(3)),
        "the retry is returned once"
    );
}

#[test]
fn min_epochs_to_retain_defaults_to_100_and_refuses_below_one() {
    let conf =
        |v: &str| BTreeMap::from([("krishiv.stream.minEpochsToRetain".to_owned(), v.to_owned())]);
    assert_eq!(min_epochs_to_retain(&BTreeMap::new()).unwrap(), 100);
    assert_eq!(min_epochs_to_retain(&conf("1")).unwrap(), 1);
    for bad in ["0", "-1", "many"] {
        let err = min_epochs_to_retain(&conf(bad)).unwrap_err();
        assert!(
            err.to_string().contains("minEpochsToRetain"),
            "{bad}: {err}"
        );
    }
}
