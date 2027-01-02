// SPDX-License-Identifier: Apache-2.0
//! What a handle takes over from the manifests of a checkpoint (`docs/own-store.md`, section 7): each manifest is read
//! once for all handles, and its files count only in the slots and key groups that a handle has opened.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Range;
use std::sync::{Arc, Mutex};

use futures::future::try_join_all;
use krishiv_common::error::KrishivError;
use krishiv_memory::{ConsumerHandle, MemoryPool, Reservation};
use krishiv_types::stream::{EpochId, QueryId};
use tokio::sync::OnceCell;

use super::buffer::join;
use super::files::{StateFiles, StoreError};
use super::handle::ManifestRef;
use super::manifest::{MAX_MANIFEST_BYTES, Manifest};
use super::release::InUse;
use super::seal::valid_part;
use super::shared::{ENTRY_BYTES, lock};
use super::types::{Cut, FileEntry, Valid, ValidSlots, Version};
use super::version::{hidden, sort_files};
use crate::key::StateSlot;
use crate::snapshot::overlap;

/// A manifest in memory.
#[derive(Debug)]
pub(crate) struct Loaded {
    pub(crate) at: ManifestRef,
    pub(crate) query: QueryId,
    pub(crate) version: Arc<Version>,
    _memory: Reservation,
}

/// A manifest that was read, or is being read.
type Slot = Arc<OnceCell<Arc<Loaded>>>;

/// The manifests that were read. They never change, so each is read once.
pub(crate) struct Loads {
    files: Arc<dyn StateFiles>,
    pool: Arc<dyn MemoryPool>,
    uses: Arc<InUse>,
    read: Mutex<BTreeMap<Arc<str>, Slot>>,
    /// Held while the bytes of a manifest are in memory.
    one: tokio::sync::Mutex<()>,
}

impl Loads {
    pub(crate) fn new(
        files: Arc<dyn StateFiles>,
        pool: Arc<dyn MemoryPool>,
        uses: Arc<InUse>,
    ) -> Self {
        Self {
            files,
            pool,
            uses,
            read: Mutex::default(),
            one: tokio::sync::Mutex::default(),
        }
    }

    /// The manifest `at`, from memory if it was read before.
    pub(crate) async fn get(&self, at: &ManifestRef) -> Result<Arc<Loaded>, StoreError> {
        let cell = Arc::clone(lock(&self.read).entry(Arc::clone(&at.name)).or_default());
        let load = || async {
            let loaded = self.read(at).await?;
            self.sync(&loaded).await?;
            Ok::<_, StoreError>(loaded)
        };
        let loaded = cell.get_or_try_init(load).await?;
        if loaded.at != *at {
            return Err(damaged(at, "two snapshots describe it differently"));
        }
        Ok(Arc::clone(loaded))
    }

    /// The manifest `at`, from memory if it is there. Otherwise it is read and not kept.
    pub(crate) async fn look(&self, at: &ManifestRef) -> Result<Arc<Loaded>, StoreError> {
        let kept = (lock(&self.read).get(&at.name)).and_then(|cell| cell.get().cloned());
        match kept {
            Some(loaded) if loaded.at == *at => Ok(loaded),
            _ => self.read(at).await,
        }
    }

    /// Reads the manifest `at` from the storage, whatever is in memory. One is read at a time, and the pool is asked for
    /// its bytes first.
    pub(crate) async fn read(&self, at: &ManifestRef) -> Result<Arc<Loaded>, StoreError> {
        let size = self.files.size(&at.name).await?;
        if size != at.length || size > MAX_MANIFEST_BYTES as u64 {
            return Err(damaged(
                at,
                &format!("it has {size} bytes instead of {}", at.length),
            ));
        }
        // Leaves the pool with the last of its memory.
        let pool = Arc::clone(&self.pool);
        let mut memory = ConsumerHandle::register(pool, "state store manifest", None).reservation();
        let _one = self.one.lock().await;
        let length = usize::try_from(size).unwrap_or(usize::MAX);
        memory.try_grow(length).map_err(KrishivError::from)?;
        let bytes = self.files.read(&at.name, 0..size).await?;
        if Manifest::checksum(&bytes) != at.crc {
            return Err(damaged(
                at,
                "its checksum is not the one that the snapshot names",
            ));
        }
        let mut manifest = Manifest::decode(&at.name, &bytes)?;
        drop(bytes);
        memory.shrink(length);
        (memory.try_grow(manifest.files.len() * ENTRY_BYTES)).map_err(KrishivError::from)?;
        sort_files(&mut manifest.files);
        Ok(Arc::new(Loaded {
            at: at.clone(),
            query: manifest.query,
            version: self.uses.version(Version {
                epoch: manifest.epoch,
                files: manifest.files,
                cuts: manifest.cuts,
            }),
            _memory: memory,
        }))
    }

    /// Makes the names of `loaded` and of its files durable: a process that was killed may have linked one and not
    /// synced it, and the next manifest names them again.
    async fn sync(&self, loaded: &Loaded) -> Result<(), StoreError> {
        let names = loaded.version.files.iter().map(|f| &f.name);
        let dirs: BTreeSet<&str> = names
            .chain([&loaded.at.name])
            .filter_map(|name| name.rsplit_once('/').map(|(dir, _)| dir))
            .collect();
        try_join_all(dirs.into_iter().map(|dir| self.files.sync_dir(dir))).await?;
        Ok(())
    }

    /// Forgets all manifests but those that `keep` names.
    pub(crate) fn retain(&self, keep: &BTreeSet<Arc<str>>) {
        lock(&self.read).retain(|name, _| keep.contains(name));
    }
}

fn damaged(at: &ManifestRef, cause: &str) -> StoreError {
    StoreError::Damaged {
        file: Arc::clone(&at.name),
        cause: cause.to_owned(),
    }
}

/// What one handle takes from one manifest: the rows of its live slots in `groups`.
#[derive(Debug, Clone)]
pub(crate) struct Part {
    pub(crate) version: Arc<Version>,
    pub(crate) slots: Arc<[StateSlot]>,
    pub(crate) groups: Range<u32>,
}

/// `base` and all `parts` as one version of epoch `epoch`. A file that several manifests or handles name has one
/// entry, which counts wherever one of them says so. Cuts reach no further than the part they come with, because the
/// same slot elsewhere may have another history.
pub(crate) fn inherit(base: &Version, epoch: EpochId, parts: &[Part]) -> Version {
    let mut files = base.files.clone();
    let mut cuts = base.cuts.to_vec();
    let mut places: HashMap<Arc<str>, usize> = (files.iter().enumerate())
        .map(|(i, f)| (Arc::clone(&f.name), i))
        .collect();
    let mut sources: Vec<(&Arc<Version>, Vec<&Part>)> = Vec::new();
    for part in parts {
        match (sources.iter_mut()).find(|(v, _)| Arc::ptr_eq(v, &part.version)) {
            Some((_, parts)) => parts.push(part),
            None => sources.push((&part.version, vec![part])),
        }
    }
    for (version, parts) in sources {
        let region = valid_part(parts.iter().map(|p| (&*p.slots, &p.groups)));
        let Valid::Slots(region) = &region else {
            continue;
        };
        // Many files share one valid part.
        let mut last: Option<(&Valid, Valid)> = None;
        for file in &version.files {
            let valid = match &last {
                Some((from, valid)) if *from == &file.valid => valid.clone(),
                _ => meet(&file.valid, region),
            };
            last = Some((&file.valid, valid.clone()));
            if matches!(&valid, Valid::Slots(s) if s.is_empty()) {
                continue;
            }
            let entry = FileEntry {
                valid,
                ..FileEntry::clone(file)
            };
            if hidden(&entry, &[]) {
                continue;
            }
            if let Some(there) = places.get(&file.name).and_then(|i| files.get_mut(*i)) {
                *there = Arc::new(FileEntry {
                    valid: unite(&there.valid, &entry.valid),
                    level: there.level.min(entry.level),
                    ..entry
                });
            } else {
                places.insert(Arc::clone(&file.name), files.len());
                files.push(Arc::new(entry));
            }
        }
        cuts.extend(version.cuts.iter().flat_map(|cut| clip(cut, region)));
    }
    sort_files(&mut files);
    Version {
        epoch,
        files,
        cuts: Arc::from(join(cuts)),
    }
}

/// The part of `region` in which `valid` counts.
pub(crate) fn meet(valid: &Valid, region: &ValidSlots) -> Valid {
    let Valid::Slots(slots) = valid else {
        return Valid::Slots(Arc::clone(region));
    };
    let both = slots.iter().filter_map(|(slot, groups)| {
        let i = region.binary_search_by_key(slot, |(s, _)| *s).ok()?;
        let (_, others) = region.get(i)?;
        let mut met: Vec<Range<u32>> = (groups.iter())
            .flat_map(|g| others.iter().map(|o| overlap(g, o)))
            .filter(|g| !g.is_empty())
            .collect();
        met.sort_unstable_by_key(|g| g.start);
        (!met.is_empty()).then_some((*slot, met))
    });
    Valid::Slots(both.collect())
}

/// Where `a` or `b` counts.
fn unite(a: &Valid, b: &Valid) -> Valid {
    let (Valid::Slots(a), Valid::Slots(b)) = (a, b) else {
        return Valid::All;
    };
    let parts: Vec<_> = (a.iter().chain(b.iter()))
        .flat_map(|(slot, groups)| groups.iter().map(move |g| (std::slice::from_ref(slot), g)))
        .collect();
    valid_part(parts.into_iter())
}

/// The pieces of `cut` inside `region`.
fn clip(cut: &Cut, region: &ValidSlots) -> Vec<Cut> {
    let found = region.binary_search_by_key(&cut.slot, |(s, _)| *s).ok();
    let groups = found.and_then(|i| region.get(i)).map(|(_, groups)| groups);
    (groups.into_iter().flatten())
        .map(|g| overlap(g, &cut.groups))
        .filter(|groups| !groups.is_empty())
        .map(|groups| Cut {
            groups,
            ..cut.clone()
        })
        .collect()
}

#[cfg(test)]
mod tests;
