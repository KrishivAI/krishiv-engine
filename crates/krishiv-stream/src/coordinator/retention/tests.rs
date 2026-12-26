// SPDX-License-Identifier: Apache-2.0
//! R16 (b): `Retention` keeps the newest usable manifests and returns what leaves.

use std::collections::BTreeMap;

use krishiv_types::stream::EpochId;

use super::{Checkpoint, Leaving, ManifestState, Retention, min_epochs_to_retain};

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

fn leaving(release: &[u64], unreadable: &[u64]) -> Leaving {
    Leaving {
        release: release.iter().map(|n| at(*n)).collect(),
        unreadable: unreadable.iter().map(|n| at(*n)).collect(),
    }
}

#[test]
fn keeps_the_newest_usable_manifests_and_releases_the_rest_oldest_first() {
    let mut r = Retention::new(2, usable(&[3, 4, 5]));
    assert_eq!(r.retained().collect::<Vec<_>>(), vec![e(4), e(5)]);
    // The listing's surplus leaves with the first durable manifest, not before.
    assert_eq!(r.durable(at(6)), leaving(&[3, 4], &[]));
    assert_eq!(r.oldest_retained(), Some(e(5)));
    assert_eq!(r.durable(at(7)), leaving(&[5], &[]));
    assert!(r.durable(at(7)).is_empty(), "a repeat changes nothing");
}

#[test]
fn keep_one_keeps_only_the_newest() {
    let mut r = Retention::new(1, []);
    assert!(r.durable(at(0)).is_empty());
    assert_eq!(r.durable(at(1)), leaving(&[0], &[]));
    assert_eq!(r.retained().collect::<Vec<_>>(), vec![e(1)]);
    // Zero is treated as one (the conf refuses it before).
    let mut r = Retention::new(0, usable(&[0]));
    assert_eq!(r.durable(at(1)), leaving(&[0], &[]));
}

#[test]
fn an_unreadable_manifest_takes_no_slot_and_stays_until_older_than_the_oldest_retained() {
    let found = vec![
        (at(1), ManifestState::Usable),
        (at(2), ManifestState::Usable),
        (at(3), ManifestState::Unreadable),
    ];
    let mut r = Retention::new(2, found);
    assert_eq!(r.retained().collect::<Vec<_>>(), vec![e(1), e(2)]);
    // 4 is durable: 1 leaves; 3 is newer than the oldest retained (2) and stays.
    assert_eq!(r.durable(at(4)), leaving(&[1], &[]));
    // 5: 2 leaves, the oldest retained is 4, so 3 goes too.
    assert_eq!(r.durable(at(5)), leaving(&[2], &[3]));
    assert_eq!(r.retained().collect::<Vec<_>>(), vec![e(4), e(5)]);
}

#[test]
fn pinned_manifests_stay_until_the_background_check_ends() {
    let mut r = Retention::new(1, usable(&[1, 2]));
    r.pin_start();
    // Only 2 was retained at the start, so only 2 is pinned.
    assert_eq!(r.durable(at(3)), leaving(&[1], &[]));
    assert_eq!(r.oldest_retained(), Some(e(2)));
    assert_eq!(r.durable(at(4)), leaving(&[3], &[]));
    assert_eq!(r.unpin(), leaving(&[2], &[]));
    assert_eq!(r.retained().collect::<Vec<_>>(), vec![e(4)]);
}

#[test]
fn a_failed_delete_comes_back_with_the_next_change() {
    let mut r = Retention::new(1, []);
    assert!(r.durable(at(0)).is_empty());
    let first = r.durable(at(1));
    assert_eq!(first, leaving(&[0], &[]));
    r.retry(first);
    assert_eq!(r.durable(at(2)), leaving(&[0, 1], &[]));
    assert!(
        r.durable(at(3)) == leaving(&[2], &[]),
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
