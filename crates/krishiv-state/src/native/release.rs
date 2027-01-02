// SPDX-License-Identifier: Apache-2.0
//! Deleting what no checkpoint needs any more (`docs/own-store.md`, 5.4): `release` drops manifests of this store, and
//! a task in the background deletes the files that only they named. [`InUse`] says which files something in this
//! process still reads; the sweep of older generations asks it too.

use std::collections::{BTreeSet, HashSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, Weak};

use futures::stream::{self, StreamExt as _};
use krishiv_types::stream::EpochId;

use super::manifest::StoreDir;
use super::shared::{Held, Record, Shared, lock};
use super::types::Version;
use super::verify::Pins;

/// Deletes at a time.
pub(crate) const DELETES: usize = 8;

/// Everything of this process that may read a data file: versions in memory with their readers, unsealed fragments, and
/// pins.
#[derive(Debug, Default)]
pub(crate) struct InUse {
    pub(crate) pins: Pins,
    versions: Mutex<Vec<Weak<Version>>>,
    stores: Mutex<Vec<Weak<Shared>>>,
}

impl InUse {
    /// `version`, whose files stay as long as anybody holds it. Every version of a store is made here.
    pub(crate) fn version(&self, version: Version) -> Arc<Version> {
        let version = Arc::new(version);
        let mut versions = lock(&self.versions);
        if versions.len() == versions.capacity() {
            versions.retain(|v| v.strong_count() > 0);
            let len = versions.len();
            versions.reserve(len.max(64));
        }
        versions.push(Arc::downgrade(&version));
        version
    }

    pub(crate) fn add_store(&self, store: &Arc<Shared>) {
        let mut stores = lock(&self.stores);
        stores.retain(|s| s.strong_count() > 0);
        stores.push(Arc::downgrade(store));
    }

    /// Those of `files` that something uses.
    pub(crate) fn of(&self, files: &BTreeSet<Arc<str>>) -> HashSet<Arc<str>> {
        let mut used: HashSet<Arc<str>> = (files.iter())
            .filter(|f| self.pins.has(f))
            .cloned()
            .collect();
        if files.is_empty() {
            return used;
        }
        let versions: Vec<Weak<Version>> = lock(&self.versions).clone();
        for version in versions.iter().filter_map(Weak::upgrade) {
            let named = version.files.iter().map(|f| &f.name);
            used.extend(named.filter(|n| files.contains(*n)).cloned());
        }
        let stores: Vec<Weak<Shared>> = lock(&self.stores).clone();
        for store in stores.iter().filter_map(Weak::upgrade) {
            let inner = lock(&store.inner);
            for record in inner.records.values() {
                let state = lock(&record.state);
                let held =
                    (state.open_held.iter()).chain(state.layers.iter().flat_map(|l| &l.held));
                for held in held {
                    if let Held::Spilled { spill, .. } = held {
                        let named = spill.files.iter().map(|f| &f.name);
                        used.extend(named.filter(|n| files.contains(*n)).cloned());
                    }
                }
            }
        }
        used
    }
}

/// Notes that `record` reads no checkpoint up to `through` any more. The rest happens in the background.
pub(crate) fn release(shared: &Arc<Shared>, record: &Record, through: EpochId) {
    {
        let mut inner = lock(&shared.inner);
        let mut state = lock(&record.state);
        if state.closed || state.released >= Some(through) {
            return;
        }
        let before = state.released.replace(through);
        inner.released.moved(before, Some(through));
        drop(state);
        let Some(through) = inner.released.least() else {
            return;
        };
        // The newest manifest at or before the next checkpoint may be the one that this checkpoint names.
        let next = EpochId(through.0.saturating_add(1));
        let mut dropped = Vec::new();
        while let [old, newer, ..] = &inner.manifests[..]
            && newer.epoch <= next
        {
            let kept: HashSet<&Arc<str>> = newer.files.iter().map(|f| &f.name).collect();
            let gone = (old.files.iter().map(|f| &f.name))
                .filter(|n| !kept.contains(n))
                // The sweep removes the files of older stores: another process may use them too.
                .filter(|n| StoreDir::parse(n, "f").is_some_and(|(dir, _)| dir == shared.dir));
            dropped.push(shared.dir.manifest(old.epoch));
            dropped.extend(gone.cloned());
            inner.manifests.remove(0);
        }
        drop(inner);
        let mut doomed = lock(&shared.doomed);
        doomed.extend(dropped);
        if doomed.is_empty() {
            return;
        }
    }
    shared.clean.store(true, Ordering::Release);
    let shared = Arc::clone(shared);
    // One task at a time; what comes too late for its last round waits for the next release.
    tokio::spawn(async move {
        if let Ok(_one) = shared.cleaning.try_lock() {
            while shared.clean.swap(false, Ordering::AcqRel) {
                delete_doomed(&shared).await;
            }
        }
    });
}

/// Deletes the doomed files that nothing uses. The others stay on the list, and so does one whose delete fails.
pub(crate) async fn delete_doomed(shared: &Shared) {
    // After a failed seal nobody knows which files its manifest names.
    if shared.check().is_err() {
        return;
    }
    let doomed = lock(&shared.doomed).clone();
    let used = shared.uses.of(&doomed);
    let (manifests, files): (Vec<_>, Vec<_>) = (doomed.into_iter())
        .filter(|name| !used.contains(name))
        .partition(|name| StoreDir::parse(name, "m").is_some());
    // Manifests first, so that no manifest names a file that is gone.
    for names in [manifests, files] {
        stream::iter(names)
            .for_each_concurrent(DELETES, |name| async move {
                if shared.files.delete(&name).await.is_ok() {
                    lock(&shared.doomed).remove(&name);
                }
            })
            .await;
    }
}

/// How far each open handle has released: the store goes by the one that is furthest behind.
#[derive(Debug, Default)]
pub(crate) struct Released(std::collections::BTreeMap<Option<EpochId>, usize>);

impl Released {
    pub(crate) fn opened(&mut self) {
        *self.0.entry(None).or_default() += 1;
    }

    pub(crate) fn closed(&mut self, at: Option<EpochId>) {
        if let Some(count) = self.0.get_mut(&at) {
            *count -= 1;
            if *count == 0 {
                self.0.remove(&at);
            }
        }
    }

    fn moved(&mut self, from: Option<EpochId>, to: Option<EpochId>) {
        *self.0.entry(to).or_default() += 1;
        self.closed(from);
    }

    /// `None` while a handle has released nothing.
    fn least(&self) -> Option<EpochId> {
        self.0.keys().next().copied().flatten()
    }
}

#[cfg(test)]
mod tests;
