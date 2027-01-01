// SPDX-License-Identifier: Apache-2.0
//! The sweep: removes the instances of older generations no retained checkpoint names (0.4 DS-0, design D3).
//!
//! An instance is looked at only when its directory name `g<generation>-<uuid>` is below the sweeping
//! generation, so a newer generation's instance is never touched, and only when no retained snapshot names it.
//! A reopened instance keeps the name of the generation that made it. The checkpoint its run started from names it,
//! and so does every one the run makes, so it is never looked at while the run can need it.
//!
//! A clone keeps reading files of its parent, and protects them with an unnamed checkpoint without an expiry in the
//! parent's manifest: the *pin*. (SlateDB's compactor writes unnamed checkpoints too, but those expire.)
//! - **No pin:** the whole instance goes (`Admin::delete_db`, which first removes the pins this instance holds on
//!   its own parents). Younger generations go first, so one sweep can free a chain of ancestors.
//!   Not when a parent lies outside this root: the instance came with a copied root, and the pin it would remove
//!   protects the original's files. It stays and counts as failed.
//! - **Pinned:** its named checkpoints go, then one SlateDB collector pass removes the files only they kept.
//!
//! Every step can be repeated, so the next sweep finishes a killed one.

use std::collections::{HashMap, HashSet};
use std::sync::{MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use ::slatedb::VersionedManifest;
use ::slatedb::admin::Admin;
use ::slatedb::config::GarbageCollectorOptions;
use futures::stream::TryStreamExt as _;
use object_store::ObjectStoreExt as _;
use object_store::path::Path;
use uuid::Uuid;

use super::handle_bytes::{SlateHandle, reads_format};
use super::{SLATEDB_BACKEND, STATE_DIR, SlateDbBackend, failed_err, load_err};
use crate::backend::{Result, SweepReport};
use crate::snapshot::StateSnapshot;

/// The directory levels between the backend root's `state/` and an instance: operator, key groups, instance.
const LEVELS: usize = 3;

/// The checkpoints a pinned instance had at its last collector pass.
#[derive(Debug)]
pub(super) struct Pass {
    checkpoints: Vec<Uuid>,
    /// When the sweep first saw this list.
    since: Instant,
    /// Whether a pass ran after every file was old enough for the collector: a further one finds nothing.
    complete: bool,
}

/// The sweep's memory between runs, by instance path. Losing it costs one more collector pass per instance.
pub(super) type Passes = HashMap<String, Pass>;

/// What the sweep did with one instance.
enum Swept {
    Deleted,
    /// Already empty (a local store keeps the directories of deleted objects).
    Gone,
    Pinned {
        files: u64,
    },
}

/// The generation in an instance's directory name, or `None` for a name this backend does not write.
pub(super) fn generation_of(name: &str) -> Option<u32> {
    let (generation, id) = name.strip_prefix('g')?.split_once('-')?;
    Uuid::parse_str(id).ok()?;
    generation.parse().ok()
}

/// The instance paths `retained` names. A `SlateDB` snapshot that cannot be read stops the sweep: its instance
/// would look unnamed.
fn named(retained: &[StateSnapshot]) -> Result<HashSet<String>> {
    retained
        .iter()
        .filter(|s| &*s.backend == SLATEDB_BACKEND)
        .map(|s| {
            let readable = s.checksum_ok() && reads_format(s.format_version);
            readable
                .then(|| SlateHandle::decode(&s.handle))
                .flatten()
                .map(|h| h.path)
                .ok_or_else(|| {
                    load_err(
                        "sweep",
                        &"a retained snapshot is unreadable, nothing deleted",
                    )
                })
        })
        .collect()
}

/// The file age below which the collector keeps a file whatever the manifests say.
fn min_age(options: &GarbageCollectorOptions) -> Duration {
    [
        &options.manifest_options,
        &options.compacted_options,
        &options.compactions_options,
    ]
    .into_iter()
    .flatten()
    .map(|d| d.min_age)
    .max()
    .unwrap_or_default()
}

impl SlateDbBackend {
    pub(super) async fn sweep_instances(
        &self,
        generation: u32,
        retained: &[StateSnapshot],
    ) -> Result<SweepReport> {
        let named = named(retained)?;
        let mut old: Vec<(u32, Path)> = self
            .instances()
            .await?
            .into_iter()
            .filter(|(g, rel)| *g < generation && !named.contains(rel.as_ref()))
            .collect();
        // Clones are never older than what they were cloned from: children first.
        old.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        self.passes()
            .retain(|path, _| old.iter().any(|(_, rel)| rel.as_ref() == path));
        let mut report = SweepReport::default();
        for (_, rel) in &old {
            match self.sweep_one(rel).await {
                Ok(Swept::Deleted) => report.deleted += 1,
                Ok(Swept::Gone) => {}
                Ok(Swept::Pinned { files }) => {
                    report.pinned += 1;
                    report.files_left += files;
                }
                Err(e) => {
                    report.failed += 1;
                    report.first_failure.get_or_insert(format!("{rel}: {e}"));
                }
            }
        }
        Ok(report)
    }

    fn passes(&self) -> MutexGuard<'_, Passes> {
        self.passes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Every instance under the backend root with its generation; paths relative to the root.
    pub(super) async fn instances(&self) -> Result<Vec<(u32, Path)>> {
        let mut level = vec![Path::from(STATE_DIR)];
        for _ in 0..LEVELS {
            let mut next = Vec::new();
            for rel in &level {
                let listed = self
                    .store
                    .list_with_delimiter(Some(&self.full(rel)))
                    .await
                    .map_err(|e| failed_err("sweep: list instances", &e))?;
                next.extend(
                    listed
                        .common_prefixes
                        .iter()
                        .filter_map(|full| full.prefix_match(&self.root).map(Path::from_iter)),
                );
            }
            level = next;
        }
        Ok(level
            .into_iter()
            .filter_map(|rel| Some((generation_of(rel.filename()?)?, rel)))
            .collect())
    }

    pub(super) async fn objects(&self, prefix: &Path) -> Result<Vec<Path>, object_store::Error> {
        self.store
            .list(Some(prefix))
            .map_ok(|o| o.location)
            .try_collect()
            .await
    }

    async fn sweep_one(
        &self,
        rel: &Path,
    ) -> Result<Swept, Box<dyn std::error::Error + Send + Sync>> {
        let full = self.full(rel);
        let objects = self.objects(&full).await?;
        if objects.is_empty() {
            return Ok(Swept::Gone);
        }
        let manifests = full.clone().join("manifest");
        if !objects.iter().any(|o| o.prefix_matches(&manifests)) {
            // A clone that died before its first manifest, or the end of an interrupted `delete_db`: nothing can
            // read these files, and `delete_db` refuses a directory without a manifest.
            for object in &objects {
                match self.store.delete(object).await {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                    Err(e) => return Err(e.into()),
                }
            }
            return Ok(Swept::Deleted);
        }
        let admin = self.admin(full.clone());
        let marker = full.clone().join(".deleting");
        if !objects.contains(&marker) {
            let (pins, others): (Vec<_>, Vec<_>) = admin
                .list_checkpoints(None)
                .await?
                .into_iter()
                .partition(|c| c.name.is_none() && c.expire_time.is_none());
            if !pins.is_empty() {
                for checkpoint in others.iter().filter(|c| c.name.is_some()) {
                    admin.delete_checkpoint(checkpoint.id).await?;
                }
                self.collect(&admin, rel, pins.iter().map(|c| c.id).collect())
                    .await?;
                let files = self.objects(&full).await?.len();
                return Ok(Swept::Pinned {
                    files: u64::try_from(files).unwrap_or(u64::MAX),
                });
            }
        }
        if let Some(parent) = self.foreign_parent(&admin).await? {
            return Err(format!(
                "not deleted: its parent {parent} is outside the state root {}",
                self.root
            )
            .into());
        }
        admin.delete_db(true).await?;
        Ok(Swept::Deleted)
    }

    /// The first parent in the instance's manifest that is not under this backend's root. Manifests hold full
    /// paths, so a copied root's clones still name the original's instances.
    async fn foreign_parent(&self, admin: &Admin) -> Result<Option<String>, ::slatedb::Error> {
        Ok(admin
            .read_manifest(None)
            .await?
            .and_then(|manifest| self.foreign_parent_in(&manifest)))
    }

    pub(super) fn foreign_parent_in(&self, manifest: &VersionedManifest) -> Option<String> {
        let own = self.full(&Path::from(STATE_DIR));
        manifest
            .external_dbs()
            .iter()
            .find(|parent| !Path::from(parent.path.as_str()).prefix_matches(&own))
            .map(|parent| parent.path.clone())
    }

    /// One collector pass over a pinned instance, unless nothing changed since a complete one. A pass keeps young
    /// files, so passes go on until one ran later than the collector's minimum age after the last change.
    async fn collect(
        &self,
        admin: &Admin,
        rel: &Path,
        mut checkpoints: Vec<Uuid>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        checkpoints.sort_unstable();
        let since = match self.passes().get(rel.as_ref()) {
            Some(p) if p.checkpoints == checkpoints && p.complete => return Ok(()),
            Some(p) if p.checkpoints == checkpoints => p.since,
            _ => Instant::now(),
        };
        let options = self.collector_options();
        let complete = since.elapsed() > min_age(&options);
        admin.run_gc_once(options).await?;
        self.passes().insert(
            rel.to_string(),
            Pass {
                checkpoints,
                since,
                complete,
            },
        );
        Ok(())
    }

    /// The collector options every instance of the backend runs with; the sweep never changes them.
    pub(super) fn collector_options(&self) -> GarbageCollectorOptions {
        self.settings()
            .garbage_collector_options
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests;
