// SPDX-License-Identifier: Apache-2.0
//! `seal(n)`: the one durable step of a checkpoint for all handles (`docs/own-store.md`, 3.2 and 3.5). It writes what
//! the handles handed over for *n* or before, then creates one manifest.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use krishiv_types::stream::EpochId;

use super::buffer::{Run, cuts_of, merge_runs};
use super::compact;
use super::files::StoreError;
use super::handle::{self, ManifestRef, Target};
use super::manifest::Manifest;
use super::restore::meet;
use super::shared::{Held, Kept, Record, Shared, Spill, lock, sorted_rows, write_err};
use super::types::{Cut, FileEntry, Fragment, LAST_PART, Stamp, Valid, Version};
use super::version::{hidden, needed, sort_files, split_for_manifest};
use crate::backend::{Result, internal};
use crate::key::StateSlot;
use crate::snapshot::StateSnapshot;

/// Breaks the store if the seal ends without an answer: what it wrote is not known then.
struct Unfinished<'a>(Option<&'a Shared>);

impl Drop for Unfinished<'_> {
    fn drop(&mut self) {
        if let Some(shared) = self.0 {
            shared.fail(internal(
                "a seal of the state store was cancelled".to_owned(),
            ));
        }
    }
}

/// What the seal takes of one handle.
struct Taken {
    record: Arc<Record>,
    epochs: Vec<EpochId>,
    /// Newest first, all newer than `spilled`.
    memory: Vec<Arc<Run>>,
    /// The files and the range deletes that belong to them.
    spilled: Vec<(Arc<Spill>, Arc<Run>)>,
}

/// What the seal works on, picked under the locks.
struct Picked {
    listed: Vec<Arc<Record>>,
    taken: Vec<Taken>,
    base: Arc<Version>,
}

/// Seals `epoch`; see [`StateBackend::seal`](crate::StateBackend::seal).
pub(crate) async fn seal(
    shared: &Arc<Shared>,
    epoch: EpochId,
    snapshots: &[StateSnapshot],
) -> Result<Vec<StateSnapshot>> {
    let mut unfinished = Unfinished(Some(shared));
    let sealed = run(shared, epoch, snapshots).await;
    unfinished.0 = None;
    sealed.map_err(|e| shared.fail(e))
}

async fn run(
    shared: &Arc<Shared>,
    epoch: EpochId,
    snapshots: &[StateSnapshot],
) -> Result<Vec<StateSnapshot>> {
    let _one = shared.sealing.lock().await;
    shared.check()?;
    compact::wait_for_room(shared).await?;
    let picked = {
        // A spill that is under way swaps its runs first, and the next one sees what this seal has taken.
        let _no_spill = shared.spilling.lock().await;
        pick(shared, epoch, snapshots)?
    };
    let at = Stamp {
        epoch,
        part: LAST_PART,
    };
    let runs: Vec<Arc<Run>> = (picked.taken.iter())
        .map(|t| merge_runs(&t.memory))
        .collect();
    let mut files = spilled_files(&picked.taken, epoch)?;
    let mut cuts: Vec<Cut> = Vec::new();
    for (taken, run) in picked.taken.iter().zip(&runs) {
        cuts.extend(run.cuts(at));
        for (spill, ranges) in &taken.spilled {
            let part = spill.part;
            cuts.extend(cuts_of(&ranges.ranges, Stamp { epoch, part }));
        }
    }
    let spilled = !files.is_empty();
    files.extend(picked.base.files.iter().cloned());
    cuts.extend(picked.base.cuts.iter().cloned());
    let cuts = needed(cuts, &files);

    let wrote = spilled
        || runs.iter().any(|r| !r.rows.is_empty())
        || cuts.iter().any(|c| c.at.resolve(epoch).epoch == epoch);
    if !wrote && let Some(same) = sealed_before(&picked.listed) {
        publish(shared, epoch, &picked, None);
        return Ok(same);
    }

    let mut version = Version {
        epoch,
        files,
        cuts: Arc::from(cuts),
    };
    let (merged, merging) = {
        let mut inner = lock(&shared.inner);
        let merged = inner.merges.take(&mut version);
        (merged, inner.merges.inputs())
    };
    let Version {
        mut files, cuts, ..
    } = version;
    let (cuts, block) = split_for_manifest(needed(cuts.to_vec(), &files));
    let rows = sorted_rows(runs.iter());
    if !rows.is_empty() || !block.is_empty() {
        let part = Fragment { rows, cuts: block };
        let written = (shared.data)
            .write(at, part, shared.names())
            .await
            .map_err(|e| write_err(&format!("epoch {}", epoch.0), &e))?;
        files.extend(written.into_iter().map(Arc::new));
    }
    files.retain(|f| merging.contains(&f.name) || !hidden(f, &cuts));
    sort_files(&mut files);
    let version = shared.uses.version(Version {
        epoch,
        files,
        cuts: Arc::from(cuts),
    });
    let names: HashSet<&Arc<str>> = version.files.iter().map(|f| &f.name).collect();
    for (spill, _) in picked.taken.iter().flat_map(|t| &t.spilled) {
        spill.name(&names);
    }
    merged.keep(&names);
    shared.count_entries(picked.base.files.len(), version.files.len())?;
    let manifest = store_manifest(shared, &version).await?;
    let sealed = (picked.listed.iter())
        .map(|r| {
            let target = Target::Sealed(manifest.clone());
            handle::snapshot(&r.ns, &r.groups, epoch, &target)
        })
        .collect::<Vec<_>>();
    publish(shared, epoch, &picked, Some((version, &sealed)));
    Ok(sealed)
}

/// Checks the list against the handles and marks what this seal takes.
fn pick(shared: &Shared, epoch: EpochId, snapshots: &[StateSnapshot]) -> Result<Picked> {
    let mut inner = lock(&shared.inner);
    if let Some(last) = inner.sealed.filter(|l| epoch <= *l) {
        return Err(internal(format!(
            "seal of epoch {} after epoch {}",
            epoch.0, last.0
        )));
    }
    let unknown = |s: &StateSnapshot, why: &str| {
        internal(format!(
            "seal of epoch {}: snapshot of {:?} key groups {:?} at epoch {}: {why}",
            epoch.0, s.namespace, s.groups, s.epoch.0
        ))
    };
    let mut listed = Vec::with_capacity(snapshots.len());
    let mut ids = BTreeMap::new();
    for s in snapshots {
        let record = match handle::target(s).map_err(|e| unknown(s, &e.to_string()))? {
            Target::Provisional { store, id } if store == shared.dir.uuid => {
                inner.records.get(&id).cloned()
            }
            Target::Provisional { .. } => None,
            Target::Sealed(_) => (inner.records.values())
                .find(|r| lock(&r.state).sealed.as_ref() == Some(s))
                .cloned(),
        };
        let record = record.ok_or_else(|| unknown(s, "this store does not know it"))?;
        if record.ns != s.namespace || record.groups != s.groups || s.epoch > epoch {
            return Err(unknown(s, "it does not fit its handle or the epoch"));
        }
        if ids.insert(record.id, s.epoch).is_some() {
            return Err(unknown(s, "its handle is listed twice"));
        }
        listed.push(record);
    }
    let mut taken = Vec::new();
    // First check all, then mark, so that a refused list changes nothing.
    for record in inner.records.values() {
        let state = lock(&record.state);
        let waiting = || state.layers.iter().filter(|l| l.epoch <= epoch);
        let Some(newest) = waiting().map(|l| l.epoch).max() else {
            continue;
        };
        if ids.get(&record.id) != Some(&newest) {
            return Err(internal(format!(
                "seal of epoch {}: state {:?} key groups {:?} committed epoch {}, which the list does not name",
                epoch.0, record.ns, record.groups, newest.0
            )));
        }
        let mut memory = Vec::new();
        let mut spilled = Vec::new();
        for held in waiting().rev().flat_map(|l| &l.held) {
            match held {
                Held::Memory(_) if !spilled.is_empty() => {
                    return Err(internal(
                        "state in memory below newer state in files".to_owned(),
                    ));
                }
                Held::Memory(run) => memory.push(Arc::clone(run)),
                Held::Spilled { spill, ranges } => {
                    spilled.push((Arc::clone(spill), Arc::clone(ranges)));
                }
            }
        }
        taken.push(Taken {
            record: Arc::clone(record),
            epochs: waiting().map(|l| l.epoch).collect(),
            memory,
            spilled,
        });
    }
    for t in &taken {
        let mut state = lock(&t.record.state);
        for layer in state.layers.iter_mut().filter(|l| l.epoch <= epoch) {
            layer.sealing = true;
        }
    }
    Ok(Picked {
        listed,
        taken,
        base: inner.start_seal(&shared.uses, &shared.budget),
    })
}

/// The entries of the spilled files of `taken`, now that their epoch is known.
fn spilled_files(taken: &[Taken], epoch: EpochId) -> Result<Vec<Arc<FileEntry>>> {
    let mut spills: BTreeMap<u32, (&Arc<Spill>, Vec<&Arc<Record>>)> = BTreeMap::new();
    for t in taken {
        for (spill, _) in &t.spilled {
            let (_, owners) = spills.entry(spill.part).or_insert((spill, Vec::new()));
            owners.push(&t.record);
        }
    }
    let mut files = Vec::new();
    for (part, (spill, records)) in spills {
        let valid = if records.len() == spill.owners.len() {
            Valid::All
        } else {
            // The others were closed before they committed these rows.
            let slots = records.iter().map(|r| r.slots.all().collect());
            let slots: Vec<Vec<_>> = slots.collect();
            valid_part((slots.iter().zip(&records)).map(|(s, r)| (&s[..], &r.groups)))
        };
        files.extend(spill.files.iter().map(|f| {
            Arc::new(FileEntry {
                at: Stamp { epoch, part },
                valid: match &valid {
                    Valid::All => f.valid.clone(),
                    Valid::Slots(slots) => meet(&f.valid, slots),
                },
                ..f.clone()
            })
        }));
    }
    Ok(files)
}

/// The slots in their key groups, sorted and joined.
pub(crate) fn valid_part<'a>(
    parts: impl Iterator<Item = (&'a [StateSlot], &'a Range<u32>)>,
) -> Valid {
    let mut slots: BTreeMap<StateSlot, Vec<Range<u32>>> = BTreeMap::new();
    for (named, groups) in parts.filter(|(_, g)| !g.is_empty()) {
        for slot in named {
            slots.entry(*slot).or_default().push(groups.clone());
        }
    }
    let joined = slots.into_iter().map(|(slot, mut groups)| {
        groups.sort_unstable_by_key(|g| g.start);
        let mut out: Vec<Range<u32>> = Vec::with_capacity(groups.len());
        for g in groups {
            match out.last_mut() {
                Some(last) if g.start <= last.end => last.end = last.end.max(g.end),
                _ => out.push(g),
            }
        }
        (slot, out)
    });
    Valid::Slots(joined.collect())
}

/// The snapshots of the last manifest, if every handle in the list has one.
fn sealed_before(listed: &[Arc<Record>]) -> Option<Vec<StateSnapshot>> {
    listed
        .iter()
        .map(|r| lock(&r.state).sealed.clone())
        .collect()
}

/// Creates the manifest of `version`: the moment the epoch becomes durable.
async fn store_manifest(shared: &Shared, version: &Version) -> Result<ManifestRef> {
    let epoch = version.epoch;
    let name = shared.dir.manifest(epoch);
    let bytes = Manifest {
        query: shared.query,
        dir: shared.dir,
        epoch,
        next_file: shared.next_file.load(Ordering::Relaxed),
        files: version.files.clone(),
        cuts: Arc::clone(&version.cuts),
    }
    .encode()?;
    let manifest = ManifestRef {
        name: Arc::clone(&name),
        length: bytes.len() as u64,
        crc: Manifest::checksum(&bytes),
    };
    let failed = |e: &StoreError| write_err(&format!("manifest of epoch {}", epoch.0), e);
    match shared.files.create(&name, vec![bytes.clone()]).await {
        Ok(()) => Ok(manifest),
        // Only this store uses the name, so it can be our own request, sent again after its answer was lost.
        Err(e @ StoreError::Exists { .. }) => {
            let size = shared.files.size(&name).await.map_err(|e| failed(&e))?;
            if size != manifest.length {
                return Err(failed(&e));
            }
            let there = shared.files.read(&name, 0..size).await;
            if there.map_err(|e| failed(&e))? == bytes {
                Ok(manifest)
            } else {
                Err(failed(&e))
            }
        }
        Err(e) => Err(failed(&e)),
    }
}

/// Makes `new` (`None` after an idle epoch) the state that reads and the next seal start from.
fn publish(
    shared: &Arc<Shared>,
    epoch: EpochId,
    picked: &Picked,
    new: Option<(Arc<Version>, &Vec<StateSnapshot>)>,
) {
    let mut inner = lock(&shared.inner);
    inner.sealed = Some(epoch);
    let started = picked.base.files.len();
    inner.end_seal(new.as_ref().map(|(v, _)| Arc::clone(v)), started, shared);
    if let Some((version, sealed)) = new {
        inner.manifests.push(Kept { epoch, version });
        for (record, snapshot) in picked.listed.iter().zip(sealed) {
            lock(&record.state).sealed = Some(snapshot.clone());
        }
    }
    let base = Arc::clone(&inner.base);
    let listed: BTreeSet<u64> = picked.listed.iter().map(|r| r.id).collect();
    let taken: BTreeMap<u64, &[EpochId]> = (picked.taken.iter())
        .map(|t| (t.record.id, &t.epochs[..]))
        .collect();
    let mut freed = 0;
    inner.records.retain(|id, record| {
        let mut state = lock(&record.state);
        let before = state.unsealed_bytes();
        state.layers.retain(|l| l.epoch > epoch);
        freed += before - state.unsealed_bytes();
        let taken = taken.get(id).copied().unwrap_or_default();
        state.rebase(&base, epoch, taken, &shared.uses);
        !state.closed || !state.layers.is_empty() || listed.contains(id)
    });
    compact::retry(&mut inner);
    compact::start(shared, &mut inner);
    drop(inner);
    shared.budget.release(freed);
    shared.announce();
}

#[cfg(test)]
pub(super) mod tests;
