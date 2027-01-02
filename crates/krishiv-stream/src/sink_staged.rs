// SPDX-License-Identifier: Apache-2.0
//! Which staged transaction files of a sink the coordinator deletes (S0 §5.2, §5.4 step 5, §5.5).
//! A file is deleted only when no kept manifest names it, so a commit that is tried again always
//! finds its files. A delete that fails costs disk space only: the next start tries it again.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use krishiv_common::error::KrishivError;
use krishiv_types::stream::{EpochId, SinkId};

use crate::manifest::Manifest;
use crate::sink::TxnPayload;
use crate::sink_run::{SinkFolder, TxnFile};

type Paths = BTreeSet<Arc<str>>;

/// The staged files that the kept manifests name.
#[derive(Debug)]
pub(crate) struct StagedFiles {
    folder: SinkFolder,
    sink: SinkId,
    generation: u32,
    /// Per kept manifest.
    named: Mutex<BTreeMap<EpochId, Paths>>,
}

/// The transaction files of `sink` that `manifest` names.
pub(crate) fn named_by(manifest: &Manifest, sink: &SinkId) -> Paths {
    let entry = manifest.sinks.get(sink).into_iter();
    let txns = entry.flat_map(|s| s.groups.iter().flat_map(|g| &g.txns).chain(&s.open));
    txns.filter_map(|txn| match &txn.payload {
        TxnPayload::Staged(path) => Some(Arc::clone(path)),
        TxnPayload::None | TxnPayload::Inline(_) => None,
    })
    .collect()
}

impl StagedFiles {
    /// `named`: the files that each manifest kept from earlier runs names.
    pub(crate) fn new(
        folder: SinkFolder,
        sink: SinkId,
        generation: u32,
        named: BTreeMap<EpochId, Paths>,
    ) -> Self {
        Self {
            folder,
            sink,
            generation,
            named: Mutex::new(named),
        }
    }

    /// The manifest of `epoch` is made, and is about to be written.
    pub(crate) fn note(&self, epoch: EpochId, named: Paths) {
        if !named.is_empty() {
            self.named().insert(epoch, named);
        }
    }

    /// The manifest of `epoch` is durable: deletes the files of this run's `epoch` that it does not
    /// name, which a lost attempt of a task left.
    pub(crate) async fn durable(&self, epoch: EpochId) {
        let prefix = format!("{}g{}/e{}/", self.folder.txns(), self.generation, epoch.0);
        // No task staged a file in the epoch, so there is no list to ask the store for.
        let staged = |paths: &Paths| paths.iter().any(|p| p.starts_with(&prefix));
        if !self.named().get(&epoch).is_some_and(staged) {
            return;
        }
        self.delete_unnamed(&prefix, |_| true).await;
    }

    /// A start, once no older run can add a manifest: deletes the files of older generations that
    /// no kept manifest names.
    pub(crate) async fn start(&self) {
        let older = |file: TxnFile| file.generation < self.generation;
        self.delete_unnamed(&self.folder.txns(), older).await;
    }

    /// The manifest of `epoch` left the retention and is gone: deletes the files that only it
    /// named.
    pub(crate) async fn released(&self, epoch: EpochId) {
        let gone: Vec<_> = {
            let mut named = self.named();
            let Some(paths) = named.remove(&epoch) else {
                return;
            };
            let kept = |path: &Arc<str>| named.values().any(|n| n.contains(path));
            paths.into_iter().filter(|path| !kept(path)).collect()
        };
        for path in gone {
            // A manifest is read back from the store: a name that is not the coordinator's is
            // never one to delete.
            if TxnFile::parse(&self.sink, &path).is_some() {
                self.delete(&path).await;
            }
        }
    }

    async fn delete_unnamed(&self, prefix: &str, of: impl Fn(TxnFile) -> bool) {
        let found = match self.folder.store().list(prefix).await {
            Ok(found) => found,
            Err(e) => return self.left(prefix, &e),
        };
        for path in found {
            let named = self.named().values().any(|n| n.contains(path.as_str()));
            // A file with another name is not the coordinator's.
            if !named && TxnFile::parse(&self.sink, &path).is_some_and(&of) {
                self.delete(&path).await;
            }
        }
    }

    async fn delete(&self, path: &str) {
        if let Err(e) = self.folder.store().delete(path).await {
            self.left(path, &e);
        }
    }

    fn left(&self, path: &str, error: &KrishivError) {
        tracing::warn!(
            sink = %self.sink,
            path,
            %error,
            "a staged transaction file that is no longer needed was not deleted; the next start \
             of the query tries again"
        );
    }

    fn named(&self) -> MutexGuard<'_, BTreeMap<EpochId, Paths>> {
        self.named.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests;
