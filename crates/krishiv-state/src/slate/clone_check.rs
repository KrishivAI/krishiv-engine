// SPDX-License-Identifier: Apache-2.0
//! The check of a clone before its writer opens: does its manifest hold what the manifests of its sources held?
//!
//! `SlateDB` builds a clone from the manifest of each source's checkpoint, cut to the part of the keys that the clone
//! takes from it. This module does the same cut a second time, from the manifests that the caller kept, and compares
//! file by file:
//!
//! - **Files and order.** The level-0 files of the sources one source after the other, in key order of their parts,
//!   then the sorted runs in the same way. The order decides which version of a key is the newest.
//! - **Keys.** The clone reads each file in exactly the source's own range for it, cut to the part. In a sorted run a
//!   file ends where the next one begins; if both hold that key, it counts to both.
//! - **Owners.** Each file belongs to the same instance as in the source, and the clone holds a pin there.
//! - **The newest sequence number**, which the clone's own writes continue from.
//!
//! It holds only until the clone's first compaction, so it runs before the writer opens.

use std::collections::HashMap;
use std::ops::{Bound, RangeBounds};

use ::slatedb::VersionedManifest;
use ::slatedb::manifest::{SsTableHandle, SsTableId, SsTableView};
use bytes::Bytes;
use object_store::path::Path;

#[cfg(test)]
mod tests;

/// One instance that a clone was made from.
pub(super) struct Source<'a> {
    /// Its full path, as the clone's builder was given it.
    pub(super) path: &'a Path,
    /// The keys that the clone takes from it; `None` if it was not cut.
    pub(super) part: Option<(Bound<Bytes>, Bound<Bytes>)>,
    /// The manifest that its checkpoint names.
    pub(super) kept: &'a VersionedManifest,
}

/// Compares the manifest of a new clone with those of its sources.
///
/// # Errors
/// What differs, in words for the message of a failed restore.
pub(super) fn check_clone(clone: &VersionedManifest, sources: &[Source<'_>]) -> Result<(), String> {
    let parts = sources
        .iter()
        .map(|source| {
            let part =
                match &source.part {
                    Some(range) => Some(Keys::of(range).ok_or_else(|| {
                        format!("the part of {} is an empty key range", source.path)
                    })?),
                    None => None,
                };
            Ok(Part {
                path: source.path.to_string(),
                keys: part,
                kept: Held::of(source.kept).map_err(|e| format!("{}: {e}", source.path))?,
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    compare(&Held::of(clone)?, parts)
}

/// The key after `key`: the first one that sorts behind it.
fn after(key: &[u8]) -> Bytes {
    let mut next = Vec::with_capacity(key.len() + 1);
    next.extend_from_slice(key);
    next.push(0);
    Bytes::from(next)
}

/// A key range that is not empty: from `start`, up to and without `end` (`None` = no end).
#[derive(Debug, Clone, PartialEq, Eq)]
struct Keys {
    start: Bytes,
    end: Option<Bytes>,
}

impl Keys {
    fn new(start: Bytes, end: Option<Bytes>) -> Option<Self> {
        end.as_ref()
            .is_none_or(|end| start < *end)
            .then_some(Self { start, end })
    }

    fn of(range: &impl RangeBounds<Bytes>) -> Option<Self> {
        let start = match range.start_bound() {
            Bound::Included(key) => key.clone(),
            Bound::Excluded(key) => after(key),
            Bound::Unbounded => Bytes::new(),
        };
        let end = match range.end_bound() {
            Bound::Included(key) => Some(after(key)),
            Bound::Excluded(key) => Some(key.clone()),
            Bound::Unbounded => None,
        };
        Self::new(start, end)
    }

    fn contains(&self, key: &Bytes) -> bool {
        self.start <= *key && self.end.as_ref().is_none_or(|end| key < end)
    }

    /// The keys in both ranges.
    fn cut(&self, other: &Self) -> Option<Self> {
        let end = match (&self.end, &other.end) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.as_ref().or(b.as_ref()),
        };
        Self::new((&self.start).max(&other.start).clone(), end.cloned())
    }
}

/// A file and the keys that are read from it.
#[derive(Debug, Clone, PartialEq)]
struct View {
    sst: SsTableHandle,
    keys: Keys,
}

impl View {
    fn of(view: &SsTableView) -> Result<Self, String> {
        let file = view.sst.id.value();
        let info = &view.sst.info;
        let first = info
            .first_entry
            .clone()
            .ok_or_else(|| format!("no first key is recorded for file {file}"))?;
        let last = info
            .last_entry
            .clone()
            .map_or(Bound::Unbounded, Bound::Included);
        let stored = Keys::of(&(Bound::Included(first), last));
        let keys = match view.visible_range() {
            Some(visible) => stored
                .zip(Keys::of(&visible))
                .and_then(|(stored, visible)| stored.cut(&visible)),
            None => stored,
        };
        Ok(Self {
            sst: view.sst.clone(),
            keys: keys.ok_or_else(|| format!("no key of file {file} is visible"))?,
        })
    }

    /// The keys that a clone of `part` reads from this file, or `None` if it holds none of them. `next` is the file
    /// that follows in a sorted run.
    fn cut_to(&self, part: Option<&Keys>, next: Option<&Self>) -> Option<Keys> {
        let Some(part) = part else {
            return Some(self.keys.clone());
        };
        match next.map(|next| &next.keys.start) {
            Some(key) if self.keys.contains(key) => {
                Keys::new(self.keys.start.clone(), Some(after(key)))?.cut(part)
            }
            _ => self.keys.cut(part),
        }
    }
}

/// An entry of a manifest's list of ancestors.
#[derive(Debug, Clone)]
struct Ancestor {
    path: String,
    /// Whether the manifest records a pin of its own there.
    pinned: bool,
    files: Vec<SsTableId>,
}

/// What a manifest holds, as far as this check compares it.
#[derive(Debug, Clone)]
struct Held {
    /// The level-0 files, newest first.
    l0: Vec<View>,
    /// The sorted runs, newest first, without empty ones.
    runs: Vec<Vec<View>>,
    ancestors: Vec<Ancestor>,
    last_seq: u64,
}

impl Held {
    fn of(manifest: &VersionedManifest) -> Result<Self, String> {
        // This backend sets no segment extractor.
        if !manifest.segments().is_empty() {
            return Err("the manifest has segments, which this version does not write".to_owned());
        }
        let runs = manifest
            .compacted()
            .iter()
            .filter(|run| !run.sst_views().is_empty())
            .map(|run| run.sst_views().iter().map(View::of).collect())
            .collect::<Result<_, _>>()?;
        Ok(Self {
            l0: manifest
                .l0()
                .iter()
                .map(View::of)
                .collect::<Result<_, _>>()?,
            runs,
            ancestors: manifest
                .external_dbs()
                .iter()
                .map(|db| Ancestor {
                    path: db.path.clone(),
                    pinned: db.final_checkpoint_id.is_some(),
                    files: db.sst_ids.clone(),
                })
                .collect(),
            last_seq: manifest.last_l0_seq(),
        })
    }

    /// The instance that owns each file of another instance.
    fn owners(&self) -> Result<HashMap<SsTableId, &Ancestor>, String> {
        let mut owners: HashMap<SsTableId, &Ancestor> = HashMap::new();
        for ancestor in &self.ancestors {
            for file in &ancestor.files {
                if let Some(other) = owners.insert(*file, ancestor)
                    && other.path != ancestor.path
                {
                    return Err(format!(
                        "file {} is listed under both {} and {}",
                        file.value(),
                        other.path,
                        ancestor.path
                    ));
                }
            }
        }
        Ok(owners)
    }
}

/// A [`Source`] in the form that is compared.
#[derive(Debug, Clone)]
struct Part {
    path: String,
    keys: Option<Keys>,
    kept: Held,
}

fn compare(clone: &Held, mut parts: Vec<Part>) -> Result<(), String> {
    // As SlateDB orders them. The parts do not overlap, so the order of their starts is that of their keys.
    parts.sort_by(|a, b| {
        let start = |part: &Part| part.keys.as_ref().map(|keys| keys.start.clone());
        start(a).cmp(&start(b))
    });
    let mut l0 = Vec::new();
    let mut runs = Vec::new();
    // The owner of each file that the clone should name.
    let mut expected_owners = Vec::new();
    for part in &parts {
        let owners = part
            .kept
            .owners()
            .map_err(|e| format!("{}: {e}", part.path))?;
        let mut take = |view: &View, next: Option<&View>| {
            let keys = view.cut_to(part.keys.as_ref(), next)?;
            let owner = owners
                .get(&view.sst.id)
                .map_or(part.path.as_str(), |ancestor| ancestor.path.as_str());
            expected_owners.push((view.sst.id, owner));
            Some(View {
                sst: view.sst.clone(),
                keys,
            })
        };
        l0.extend(part.kept.l0.iter().filter_map(|view| take(view, None)));
        for run in &part.kept.runs {
            let nexts = run.iter().skip(1).map(Some).chain([None]);
            let cut: Vec<View> = run
                .iter()
                .zip(nexts)
                .filter_map(|(view, next)| take(view, next))
                .collect();
            if !cut.is_empty() {
                runs.push(cut);
            }
        }
    }

    same_files("level 0", &clone.l0, &l0)?;
    if clone.runs.len() != runs.len() {
        return Err(format!(
            "the clone has {} sorted runs, its sources have {} for its keys",
            clone.runs.len(),
            runs.len()
        ));
    }
    for (i, (found, expected)) in clone.runs.iter().zip(&runs).enumerate() {
        same_files(&format!("sorted run {i}"), found, expected)?;
    }

    let owners = clone.owners()?;
    for (file, path) in expected_owners {
        let file_id = file.value();
        match owners.get(&file) {
            Some(ancestor) if ancestor.path != path => {
                return Err(format!(
                    "the clone looks for file {file_id} in {}, but it belongs to {path}",
                    ancestor.path
                ));
            }
            Some(ancestor) if !ancestor.pinned => {
                return Err(format!(
                    "the clone has no pin in {path}, which owns its file {file_id}"
                ));
            }
            Some(_) => {}
            None => {
                return Err(format!(
                    "the clone does not list {path} as the owner of its file {file_id}"
                ));
            }
        }
    }

    let last_seq = parts
        .iter()
        .map(|part| part.kept.last_seq)
        .max()
        .unwrap_or(0);
    if clone.last_seq != last_seq {
        return Err(format!(
            "the clone's newest sequence number is {}, that of its sources is {last_seq}",
            clone.last_seq
        ));
    }
    Ok(())
}

/// Checks that `found` names the files of `expected`, in the same order and for the same keys.
fn same_files(place: &str, found: &[View], expected: &[View]) -> Result<(), String> {
    for (found, expected) in found.iter().zip(expected) {
        let file = expected.sst.id.value();
        if found.sst.id != expected.sst.id {
            return Err(format!(
                "{place}: the clone names file {} where its sources have {file}",
                found.sst.id.value()
            ));
        }
        if found.sst != expected.sst {
            return Err(format!(
                "{place}: the clone describes file {file} differently from its source"
            ));
        }
        if found.keys != expected.keys {
            return Err(format!(
                "{place}: the clone reads other keys of file {file} than its source"
            ));
        }
    }
    if let Some(missing) = expected.get(found.len()) {
        return Err(format!(
            "{place}: file {} is missing from the clone",
            missing.sst.id.value()
        ));
    }
    if let Some(foreign) = found.get(expected.len()) {
        return Err(format!(
            "{place}: file {} of the clone is in none of its sources",
            foreign.sst.id.value()
        ));
    }
    Ok(())
}
