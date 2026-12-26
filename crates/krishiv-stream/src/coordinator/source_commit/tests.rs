// SPDX-License-Identifier: Apache-2.0
//! Which manifest's positions a source is told.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_types::stream::{EpochId, SourceId, SourceOffset, SourceSplit, SplitId};

use super::super::io::Offsets;
use super::SourceCommits;

fn split(source: u32) -> SourceSplit {
    SourceSplit {
        source: SourceId(source),
        split: SplitId::new("s0"),
    }
}

fn off(n: u8) -> SourceOffset {
    SourceOffset {
        version: 1,
        bytes: Arc::from(vec![n]),
    }
}

/// Manifests of epochs 2, 4 and 6, each with a split of source 0 and of source 1.
fn manifests() -> BTreeMap<EpochId, Offsets> {
    [2, 4, 6]
        .into_iter()
        .map(|n| {
            let at = Offsets::from([(split(0), off(n)), (split(1), off(n + 100))]);
            (EpochId(u64::from(n)), at)
        })
        .collect()
}

fn resumed(durable: u64, committed: u64) -> SourceCommits {
    SourceCommits::resume(
        Some(EpochId(durable)),
        Some(EpochId(committed)),
        manifests(),
    )
}

/// What source 0 is told.
fn due(commits: &SourceCommits, epoch: u64, held_back: bool) -> Option<(EpochId, Offsets)> {
    commits.due(EpochId(epoch), SourceId(0), held_back)
}

fn of_epoch(n: u8) -> Option<(EpochId, Offsets)> {
    Some((EpochId(u64::from(n)), Offsets::from([(split(0), off(n))])))
}

#[test]
fn a_source_gets_its_own_splits_of_the_epochs_manifest_or_the_one_below() {
    let commits = resumed(6, 6);
    assert_eq!(due(&commits, 6, false), of_epoch(6));
    assert_eq!(due(&commits, 6, true), of_epoch(4));
    assert_eq!(
        commits.due(EpochId(4), SourceId(1), false),
        Some((EpochId(4), Offsets::from([(split(1), off(104))])))
    );
}

#[test]
fn nothing_is_told_without_a_manifest_or_a_split() {
    let commits = resumed(6, 6);
    assert_eq!(due(&commits, 5, false), None, "no manifest of epoch 5");
    assert_eq!(due(&commits, 2, true), None, "none below epoch 2");
    assert_eq!(commits.due(EpochId(6), SourceId(2), false), None);
}

#[test]
fn a_fall_back_drops_what_is_past_its_manifest() {
    let mut commits = resumed(4, 6);
    assert_eq!(commits.take_repeat(), None, "the marker past it is ignored");
    assert_eq!(due(&commits, 6, false), None);
    assert_eq!(due(&commits, 7, true), of_epoch(4));

    let mut fresh = SourceCommits::resume(None, Some(EpochId(2)), manifests());
    assert_eq!(fresh.take_repeat(), None);
    assert_eq!(due(&fresh, 7, true), None);
}

#[test]
fn the_repeat_is_taken_once() {
    let mut commits = resumed(6, 4);
    assert_eq!(commits.take_repeat(), Some(EpochId(4)));
    assert_eq!(commits.take_repeat(), None);
}

#[test]
fn a_told_epoch_stays_for_the_next_held_back_call() {
    let mut commits = resumed(6, 4);
    commits.told(EpochId(4));
    assert_eq!(commits.take_repeat(), None, "it was told");
    assert_eq!(due(&commits, 4, true), None, "the one below was dropped");
    assert_eq!(due(&commits, 6, true), of_epoch(4));
    commits.note(EpochId(8), Offsets::from([(split(0), off(8))]));
    assert_eq!(due(&commits, 8, true), of_epoch(6));
}
