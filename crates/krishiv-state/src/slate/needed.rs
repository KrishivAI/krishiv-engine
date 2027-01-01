// SPDX-License-Identifier: Apache-2.0
//! Which instances a sweep must leave alone, asked from those that need them.
//!
//! An instance's own manifest says who still reads its files (the pins, see `retention.rs`). If its newest manifest
//! is lost, the one before it may not have the pin yet, and the instance looks unused. So the sweep asks from the
//! other side: every manifest that a retained checkpoint or an open instance reads names its files, and `SlateDB`
//! copies the whole list of ancestors into each clone, so one manifest is enough for a chain of any length.
//!
//! An instance in this set is never deleted. The collector may run in it only if [`SlateDbBackend::check_pins`]
//! finds each pin that is expected there: the collector deletes what no pin names.
//!
//! An instance outside this set may go, but `delete_db` and the collector remove pins in its parents, by the ids in its
//! newest manifest. [`Needed::foreign_pin`] tells whether that manifest is another instance's.

use std::collections::{BTreeMap, HashMap, HashSet};

use ::slatedb::VersionedManifest;
use ::slatedb::manifest::SsTableId;
use object_store::path::Path;
use uuid::Uuid;

use super::SlateDbBackend;
use crate::verify::VerifyError;

#[cfg(test)]
mod tests;

/// A checkpoint that a clone wrote into an ancestor, and the files that the clone reads there because of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Pin {
    id: Uuid,
    files: HashSet<SsTableId>,
    /// The instance that reads them.
    reader: String,
}

/// The needed instances by their full paths, each with the pins that must be there.
#[derive(Debug, Default)]
pub(super) struct Needed {
    instances: HashMap<String, Vec<Pin>>,
}

impl Needed {
    /// Adds what a manifest of the instance at `path` needs: the instance itself, and each ancestor of which the
    /// manifest names a file.
    ///
    /// # Errors
    /// An ancestor is named without a pin. Nothing may be deleted then.
    pub(super) fn add(&mut self, path: &Path, manifest: &VersionedManifest) -> Result<(), String> {
        let read: HashSet<SsTableId> = manifest.all_sst_views().map(|view| view.sst.id).collect();
        self.instances.entry(path.to_string()).or_default();
        for ancestor in manifest.external_dbs() {
            // An ancestor stays in the list after a compaction has replaced its last file, and `SlateDB` removes its pin.
            // As long as the list names a file, a clone of this manifest needs the pin, whether it reads the file or not.
            if ancestor.sst_ids.is_empty() {
                continue;
            }
            let files: HashSet<_> = ancestor
                .sst_ids
                .iter()
                .filter(|file| read.contains(file))
                .copied()
                .collect();
            let id = ancestor.final_checkpoint_id.ok_or_else(|| {
                format!(
                    "the manifest of {path} names files of {} and has no pin there",
                    ancestor.path
                )
            })?;
            let pins = self
                .instances
                .entry(Path::from(ancestor.path.as_str()).to_string())
                .or_default();
            // Two manifests of one instance expect the same pin; the newer one may read fewer files.
            match pins.iter_mut().find(|pin| pin.id == id) {
                Some(pin) => pin.files.extend(files),
                None => pins.push(Pin {
                    id,
                    files,
                    reader: path.to_string(),
                }),
            }
        }
        Ok(())
    }

    /// The pins that must be in the instance at `path`, or `None` if nothing needs that instance.
    pub(super) fn pins(&self, path: &Path) -> Option<&[Pin]> {
        self.instances.get(path.as_ref()).map(Vec::as_slice)
    }

    /// A pin that a needed instance relies on and that `manifest`, the newest one of an instance outside this set, names
    /// as its own. Each clone makes new ids, so the manifest then belongs to another instance. Neither `delete_db` nor
    /// the collector may run with it: both would remove that pin.
    pub(super) fn foreign_pin(&self, manifest: &VersionedManifest) -> Option<Uuid> {
        manifest
            .external_dbs()
            .iter()
            .filter_map(|ancestor| ancestor.final_checkpoint_id)
            .find(|id| self.instances.values().flatten().any(|pin| pin.id == *id))
    }
}

impl SlateDbBackend {
    /// Checks that the instance at `path` shows each of `pins`, without an expiry, and that the manifest which a
    /// pin keeps names the files that it is there for.
    ///
    /// # Errors
    /// What is missing, or why it cannot be told. The collector must not run in this instance then, and the sweep
    /// must change nothing in it.
    pub(super) async fn check_pins(&self, path: &Path, pins: &[Pin]) -> Result<(), String> {
        if pins.is_empty() {
            return Ok(());
        }
        let failed = |e: VerifyError| format!("its pins cannot be checked: {e:?}");
        let newest = self.read_manifest(path, None).await.map_err(failed)?;
        // Several clones of one checkpoint keep the same manifest: each is read once.
        let mut kept: BTreeMap<u64, Vec<&Pin>> = BTreeMap::new();
        for pin in pins {
            let checkpoint = newest
                .checkpoints()
                .iter()
                .find(|c| c.id == pin.id && c.expire_time.is_none())
                .ok_or_else(|| format!("the pin {} of {} is missing", pin.id, pin.reader))?;
            kept.entry(checkpoint.manifest_id).or_default().push(pin);
        }
        for (id, pins) in kept {
            let manifest = self.read_manifest(path, Some(id)).await.map_err(failed)?;
            let named: HashSet<SsTableId> =
                manifest.all_sst_views().map(|view| view.sst.id).collect();
            for pin in pins {
                if let Some(file) = pin.files.iter().find(|file| !named.contains(file)) {
                    return Err(format!(
                        "the pin {} keeps manifest {id}, which does not name file {} that {} reads",
                        pin.id,
                        file.value(),
                        pin.reader
                    ));
                }
            }
        }
        Ok(())
    }
}
