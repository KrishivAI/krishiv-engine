// SPDX-License-Identifier: Apache-2.0
//! A restart under another profile than the run before it (S4 §5): the stored epochs as the loop of
//! the new run reads them.
//!
//! The two loops store where an epoch ended in two places: an epoch-batched or triggered one in the
//! record (`end_offsets`), a continuous one in a cut file, because its record is written first. A
//! replayed epoch keeps its id, its context and its ends whichever loop runs it, so only the place
//! is changed here, in memory; no stored file is written again. New epochs get the new profile.
//!
//! One thing cannot be carried over: a continuous epoch drops late rows by a watermark that moves
//! while it reads, a batched one by the record's. An open epoch of the other loop would give other
//! rows than the sink may already hold, so a query with a watermark and state is refused there
//! ([`open_epoch_of_another_loop`]). A failed run leaves such an epoch, and so does a stop under
//! `krishiv.mode=continuous`, which makes no last checkpoint, unless every epoch has one.

use std::collections::{BTreeMap, BTreeSet};

use krishiv_exec::exchange::stream::InputState;
use krishiv_types::stream::{EpochId, ProfileKind, SourceId, SourceOffset, SourceSplit};

use super::Stored;
use crate::manifest::Manifest;
use crate::record::EpochCut;
use crate::recovery::Started;

/// The first epoch after the `restored` one that the other loop, continuous or batched, began.
pub(super) fn open_epoch_of_another_loop(
    stored: &Stored,
    restored: Option<EpochId>,
    profile: ProfileKind,
) -> Option<EpochId> {
    let continuous = |kind: ProfileKind| kind == ProfileKind::Continuous;
    (stored.records.iter())
        .filter(|record| continuous(record.profile) != continuous(profile))
        .map(|record| record.context.epoch)
        .find(|epoch| restored.is_none_or(|restored| *epoch > restored))
}

/// Turns the `stored` epochs into what a loop of `profile` resumes from, and returns the cuts of the
/// replayed ones: a continuous loop needs one for each, any other loop ignores them.
pub(super) fn switch(
    stored: &mut Stored,
    started: &Started,
    profile: ProfileKind,
) -> Vec<EpochCut> {
    let restored = started.restored.as_ref();
    let cut_files = &started.replay_files.cuts;
    let planned: BTreeSet<SourceId> = started.sources.iter().map(|s| s.id).collect();
    let continuous = profile == ProfileKind::Continuous;
    // Where every split stands after the epochs so far. A record or a cut may leave out a split that
    // had nothing new or has ended, and the loops read a missing split in two different ways.
    let mut at: BTreeMap<SourceSplit, SourceOffset> = restored
        .map(|m| m.source_offsets.clone())
        .unwrap_or_default();
    at.retain(|split, _| planned.contains(&split.source));
    if continuous && let Some(manifest) = restored {
        for split in super::ended_splits(manifest) {
            let _ended = at.remove(&split);
        }
    }
    let mut cuts = Vec::new();
    for record in &mut stored.records {
        let epoch = record.context.epoch;
        if let Some(manifest) = restored.filter(|m| epoch <= m.epoch) {
            if !continuous && record.end_offsets.is_none() {
                // Of the records before the newest checkpoint only the starts are read.
                record.end_offsets = Some(if epoch == manifest.epoch {
                    manifest.source_offsets.clone()
                } else {
                    BTreeMap::new()
                });
            }
            continue;
        }
        for (split, start) in &record.start_offsets {
            if planned.contains(&split.source) {
                let _known = at.entry(split.clone()).or_insert_with(|| start.clone());
            }
        }
        // The plan of the replay refused an unreadable cut.
        let cut = cut_files.get(&epoch).and_then(|cut| cut.as_ref().ok());
        let ends = match (&record.end_offsets, cut) {
            (Some(ends), _) => ends,
            (None, Some(cut)) => &cut.positions,
            // The loop names the epoch whose end nothing says.
            (None, None) => continue,
        };
        at.extend(
            (ends.iter())
                .filter(|(split, _)| planned.contains(&split.source))
                .map(|(split, end)| (split.clone(), end.clone())),
        );
        if !continuous {
            if record.end_offsets.is_none() {
                record.end_offsets = Some(at.clone());
                // A continuous run can skip the checkpoint of an epoch since a later one follows; a
                // bounded trigger may end after this epoch, and its rows would stay uncommitted.
                record.checkpoint = true;
            }
            continue;
        }
        let ended = cut.map(|cut| cut.ended.clone()).unwrap_or_default();
        cuts.push(EpochCut {
            epoch,
            positions: at.clone(),
            ended: ended.clone(),
        });
        at.retain(|split, _| !ended.contains(split));
    }
    cuts
}

/// Where each split's watermark goes on in a continuous run. The manifest of another run has only
/// the query's watermark; a split without a value of its own starts there, or its late rows would
/// open windows again that are closed.
pub(super) fn split_watermarks(manifest: &Manifest) -> BTreeMap<SourceSplit, (i64, InputState)> {
    let mut seeds = manifest.split_watermarks.clone();
    if let Some(global) = manifest.watermarks.values().max() {
        for split in manifest.source_offsets.keys() {
            let _own = seeds
                .entry(split.clone())
                .or_insert((*global, InputState::Active));
        }
    }
    seeds
}
