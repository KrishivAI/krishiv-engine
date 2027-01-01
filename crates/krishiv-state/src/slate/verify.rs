// SPDX-License-Identifier: Apache-2.0
//! The check of a snapshot before a restore (S0 §5.4 step 3a, design D4). It only reads: no instance is opened, so
//! no manifest or checkpoint is written, and the check does not count against the instance cap.
//!
//! - The snapshot's own form comes first. A good checksum with another backend or a newer format is a
//!   [`VerifyError::Store`] (never fall back from it); any other failure is damage of the snapshot.
//! - The instance's latest manifest names the snapshot's checkpoint, and the checkpoint the manifest that it keeps:
//!   the one the snapshot names. Its bytes have the length and checksum in the snapshot. It lists the files, those of
//!   the instances it was cloned from included.
//! - Each of those instances still has the pin that the manifest names there. A clone makes its own pins from them, so
//!   without one a restore cannot succeed, although every file may still be there.
//! - `Structure` checks that each file exists and that its footer and index pass their checksums and match the
//!   manifest. `Full` reads each file once, whole, and checks every block against that copy.
//!
//! A range read of a cut or overwritten file fails like a store failure does, so a read that fails under
//! `Structure` is repeated on a whole copy of the file: only an unreadable object is a store failure. The same holds
//! for a manifest that does not decode, which `SlateDB` reports as an internal error without its cause.
//!
//! `SlateDB` refuses a file of a version it does not know as it refuses damage. So every file it refuses is copied and
//! asked for its version ([`versions`]) before it is called damaged: a start never falls back from an unknown version.
//! Only the kept manifest needs no such care: with another checksum than the snapshot's it is damaged, its version too.

use std::collections::HashSet;
use std::sync::Arc;

use ::slatedb::admin::Admin;
use ::slatedb::manifest::{SsTableHandle, SsTableId, SsTableInfo};
use ::slatedb::{PathResolver, SstFile, SstReader, VersionedManifest};
use bytes::Bytes;
use futures::stream::{self, StreamExt as _, TryStreamExt as _};
use krishiv_common::error::KrishivError;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload};

use super::handle_bytes::{SlateHandle, reads_format};
use super::{SLATEDB_BACKEND, SlateDbBackend, check_snapshot, load_err, manifest_file, versions};
use crate::confined::{Note, is_changed, is_outside};
use crate::snapshot::StateSnapshot;
use crate::verify::{VerifyDepth, VerifyError};

/// Files checked at the same time for one snapshot.
const FILE_CONCURRENCY: usize = 8;

/// One file of a snapshot: where it is and what the manifest says about it.
struct SnapshotFile {
    path: Path,
    sst: SsTableHandle,
}

impl SnapshotFile {
    async fn check_in(&self, store: Arc<dyn ObjectStore>, depth: VerifyDepth) -> Result<(), Bad> {
        let sst = reader_of(store, &self.path)
            .open(self.sst.id.value())
            .await?;
        check_sst(&sst, Some(&self.sst.info), depth).await
    }
}

impl SlateDbBackend {
    /// Checks that `snapshot` can be restored from, as deep as `depth` says.
    pub(super) async fn verify_snapshot(
        &self,
        snapshot: &StateSnapshot,
        depth: VerifyDepth,
    ) -> Result<(), VerifyError> {
        let handle = readable(snapshot)?;
        let files = self.snapshot_files(&handle).await?;
        stream::iter(files)
            .map(|file| async move { self.check_file(&file, depth).await })
            .buffer_unordered(FILE_CONCURRENCY)
            .try_collect::<()>()
            .await
    }

    /// Checks only that this build knows the versions of the snapshot, its manifests and its data files, of which it
    /// reads the last two bytes. For a start, before it writes anything.
    ///
    /// Damaged and missing files pass: [`StateBackend::verify`](crate::StateBackend::verify) finds them, and a start
    /// may fall back from them.
    ///
    /// # Errors
    /// The version error, or the store's.
    pub async fn check_formats(&self, snapshot: &StateSnapshot) -> Result<(), KrishivError> {
        let files = async { self.snapshot_files(&readable(snapshot)?).await };
        let files = match files.await {
            Ok(files) => files,
            Err(e) => return not_damage(e),
        };
        stream::iter(files)
            .map(|file| async move {
                match self.read_version(&file).await {
                    Ok(version) => version.map_err(|e| e.error(file.path.as_ref())),
                    Err(e) => not_damage(read_failed(&file.path, e)),
                }
            })
            .buffer_unordered(FILE_CONCURRENCY)
            .try_collect::<()>()
            .await
    }

    /// The files `snapshot` reads, those of the instances it was cloned from included: each one's name under the
    /// backend's root and its size in bytes.
    ///
    /// # Errors
    /// As [`StateBackend::verify`](crate::StateBackend::verify); a listed file that is gone is
    /// [`VerifyError::Missing`].
    pub async fn files_of(
        &self,
        snapshot: &StateSnapshot,
    ) -> Result<Vec<(String, u64)>, VerifyError> {
        let files = self.snapshot_files(&readable(snapshot)?).await?;
        stream::iter(files)
            .map(|file| async move {
                let meta = self.store.head(&file.path).await;
                let size = meta.map_err(|e| read_failed(&file.path, e))?.size;
                Ok((self.name_of(&file.path), size))
            })
            .buffered(FILE_CONCURRENCY)
            .try_collect()
            .await
    }

    /// Reads one file [`files_of`](Self::files_of) named whole, once, and checks its footer, index and every block.
    ///
    /// # Errors
    /// [`VerifyError::Damaged`], [`VerifyError::Missing`], or [`VerifyError::Store`] when the store failed.
    pub async fn verify_file(&self, name: &str) -> Result<(), VerifyError> {
        let path = self.full(&Path::from(name));
        let id = path
            .filename()
            .and_then(|f| f.strip_suffix(".sst"))
            .and_then(|f| f.parse().ok())
            .ok_or_else(|| damaged(&path, "it is not named as a state file".to_owned()))?;
        let (copy, bytes) = self.copy_of(&path).await?;
        versions::check_file(&bytes, None).map_err(|e| unknown(&path, e))?;
        let check = async {
            let sst = reader_of(copy, &path).open(id).await?;
            check_sst(&sst, None, VerifyDepth::Full).await
        };
        check.await.map_err(|Bad(cause)| damaged(&path, cause))
    }

    /// The name of the object at `path` under the backend's root.
    fn name_of(&self, path: &Path) -> String {
        path.prefix_match(&self.root).map_or_else(
            || path.to_string(),
            |rest| Path::from_iter(rest).to_string(),
        )
    }

    /// The files the snapshot's checkpoint pins, each once.
    async fn snapshot_files(&self, handle: &SlateHandle) -> Result<Vec<SnapshotFile>, VerifyError> {
        let root = self.full(&Path::from(handle.path.as_str()));
        let manifest = self.restorable(&root, handle).await?;
        let paths = PathResolver::new(root, &manifest);
        let mut seen: HashSet<SsTableId> = HashSet::new();
        Ok(manifest
            .all_sst_views()
            .filter(|view| seen.insert(view.sst.id))
            .map(|view| SnapshotFile {
                path: paths.sst_path(&view.sst.id),
                sst: view.sst.clone(),
            })
            .collect())
    }

    /// As [`kept_manifest`](Self::kept_manifest), and a clone can be made from it: every ancestor of which it names a
    /// file still has its pin. `SlateDB` makes the clone's own pin there from that one.
    pub(super) async fn restorable(
        &self,
        root: &Path,
        handle: &SlateHandle,
    ) -> Result<VersionedManifest, VerifyError> {
        let manifest = self.kept_manifest(root, handle).await?;
        for ancestor in manifest.external_dbs() {
            // SlateDB removes the pin itself once no manifest of the clone names a file there.
            if ancestor.sst_ids.is_empty() {
                continue;
            }
            let path = Path::from(ancestor.path.as_str());
            let Some(pin) = ancestor.final_checkpoint_id else {
                return Err(damaged(
                    &manifest_file(root, handle.manifest),
                    format!("it names files of {path} and no pin there"),
                ));
            };
            let latest = self.read_manifest(&path, None).await?;
            if !latest.checkpoints().iter().any(|c| c.id == pin) {
                return Err(VerifyError::Missing {
                    file: format!("checkpoint {pin} of {path}, the pin of {root},"),
                });
            }
        }
        Ok(manifest)
    }

    /// The manifest that the checkpoint of `handle` keeps, from the instance at `root`: the one that was committed,
    /// byte for byte, and still pinned by the checkpoint.
    pub(super) async fn kept_manifest(
        &self,
        root: &Path,
        handle: &SlateHandle,
    ) -> Result<VersionedManifest, VerifyError> {
        let latest = self.read_manifest(root, None).await?;
        let checkpoint = || format!("checkpoint {} of {root}", handle.checkpoint);
        let Some(pinned) = latest
            .checkpoints()
            .iter()
            .find(|c| c.id == handle.checkpoint)
        else {
            return Err(VerifyError::Missing { file: checkpoint() });
        };
        if pinned.manifest_id != handle.manifest {
            return Err(VerifyError::Damaged {
                file: checkpoint(),
                cause: format!(
                    "it keeps manifest {}, but the snapshot names {}",
                    pinned.manifest_id, handle.manifest
                ),
            });
        }
        let path = manifest_file(root, handle.manifest);
        let (copy, bytes) = self.copy_of(&path).await?;
        let found = Note::of(&bytes);
        if found != handle.note {
            return Err(damaged(
                &path,
                format!(
                    "it has {} bytes and checksum {:08x}, but the snapshot names {} and {:08x}",
                    found.len, found.crc, handle.note.len, handle.note.crc
                ),
            ));
        }
        versions::check_manifest(&bytes).map_err(|e| unknown(&path, e))?;
        let admin = Admin::builder(root.clone(), copy).build();
        match admin.read_manifest(Some(handle.manifest)).await {
            Ok(Some(manifest)) => Ok(manifest),
            Ok(None) => Err(damaged(&path, "it is not found in its copy".to_owned())),
            Err(e) => Err(damaged(&path, e.to_string())),
        }
    }

    /// The version of `file` by its last two bytes; the outer error is of the read.
    async fn read_version(
        &self,
        file: &SnapshotFile,
    ) -> object_store::Result<Result<(), versions::Unknown>> {
        let size = self.store.head(&file.path).await?.size;
        if versions::is_cut(size, Some(&file.sst.info)) {
            return Ok(Ok(()));
        }
        let end = self
            .store
            .get_range(&file.path, size.saturating_sub(2)..size)
            .await?;
        Ok(versions::check_file_end(&end))
    }

    async fn check_file(&self, file: &SnapshotFile, depth: VerifyDepth) -> Result<(), VerifyError> {
        if depth == VerifyDepth::Structure {
            // A missing file is told apart here; the reader's error does not say it.
            self.store
                .head(&file.path)
                .await
                .map_err(|e| read_failed(&file.path, e))?;
            // Damage, an unknown version or the store: the whole copy below tells.
            if file.check_in(Arc::clone(&self.store), depth).await.is_ok() {
                return Ok(());
            }
        }
        let (copy, bytes) = self.copy_of(&file.path).await?;
        versions::check_file(&bytes, Some(&file.sst.info)).map_err(|e| unknown(&file.path, e))?;
        file.check_in(copy, depth)
            .await
            .map_err(|Bad(cause)| damaged(&file.path, cause))
    }

    /// Manifest `id` of the instance at `root`, or its latest one.
    pub(super) async fn read_manifest(
        &self,
        root: &Path,
        id: Option<u64>,
    ) -> Result<VersionedManifest, VerifyError> {
        let file = || match id {
            Some(id) => format!("manifest {id} of {root}"),
            None => format!("manifest of {root}"),
        };
        let damaged = |e: ::slatedb::Error| VerifyError::Damaged {
            file: file(),
            cause: e.to_string(),
        };
        match self.admin(root.clone()).read_manifest(id).await {
            Ok(Some(manifest)) => Ok(manifest),
            Ok(None) => Err(VerifyError::Missing { file: file() }),
            // Damage, an unknown version or the store: a copy of the object tells. Without a copy it is the store.
            Err(e) => {
                let failed = || VerifyError::Store(load_err(&file(), &e));
                let path = match self.manifest_path(root, id).await {
                    Ok(Some(path)) => path,
                    // The snapshot names an instance outside the state directory, or a manifest changed.
                    Err(e) if is_outside(&e) || is_changed(&e) => {
                        return Err(VerifyError::Damaged {
                            file: file(),
                            cause: e.to_string(),
                        });
                    }
                    Ok(None) | Err(_) => return Err(failed()),
                };
                let (copy, bytes) = self.copy_of(&path).await.map_err(|e| match e {
                    // The bytes are not those that this process wrote.
                    e @ VerifyError::Damaged { .. } => e,
                    _ => failed(),
                })?;
                versions::check_manifest(&bytes).map_err(|e| unknown(&path, e))?;
                let admin = Admin::builder(root.clone(), copy).build();
                match admin.read_manifest(id).await {
                    Ok(Some(manifest)) => Ok(manifest),
                    Ok(None) => Err(failed()),
                    Err(e) => Err(damaged(e)),
                }
            }
        }
    }

    /// The object that holds manifest `id` of the instance at `root`, or its latest one.
    async fn manifest_path(
        &self,
        root: &Path,
        id: Option<u64>,
    ) -> object_store::Result<Option<Path>> {
        let dir = root.clone().join("manifest");
        let objects: Vec<_> = self.store.list(Some(&dir)).try_collect().await?;
        Ok(objects
            .into_iter()
            .filter_map(|object| {
                let name = object.location.filename()?.strip_suffix(".manifest")?;
                let found: u64 = name.parse().ok()?;
                id.is_none_or(|id| id == found)
                    .then_some((found, object.location))
            })
            .max_by_key(|(found, _)| *found)
            .map(|(_, path)| path))
    }

    /// The whole object at `path`, read once: in a store of its own, and its bytes.
    async fn copy_of(&self, path: &Path) -> Result<(Arc<dyn ObjectStore>, Bytes), VerifyError> {
        let read = async { self.store.get(path).await?.bytes().await };
        let bytes = read.await.map_err(|e| read_failed(path, e))?;
        let copy = InMemory::new();
        copy.put(path, PutPayload::from_bytes(bytes.clone()))
            .await
            .map_err(|e| read_failed(path, e))?;
        Ok((Arc::new(copy), bytes))
    }
}

/// Why [`check_sst`] refused a file: its bytes, or a read that failed. Only a whole copy tells them apart.
struct Bad(String);

impl From<::slatedb::Error> for Bad {
    fn from(e: ::slatedb::Error) -> Self {
        Self(e.to_string())
    }
}

/// A reader of the instance that wrote the file at `path`: it looks under `<root>/compacted/`, and a cloned file lies
/// under its writer's root.
fn reader_of(store: Arc<dyn ObjectStore>, path: &Path) -> SstReader {
    let parts: Vec<_> = path.parts().collect();
    let owner = Path::from_iter(parts.iter().take(parts.len().saturating_sub(2)).cloned());
    SstReader::new(owner, store, None, None)
}

/// Checks the index of an opened file (opening checked its footer), and under `Full` every block. `named` is what the
/// manifest says about it.
async fn check_sst(
    sst: &SstFile,
    named: Option<&SsTableInfo>,
    depth: VerifyDepth,
) -> Result<(), Bad> {
    if named.is_some_and(|named| sst.info() != named) {
        return Err(Bad(
            "its footer is not the one the manifest names".to_owned()
        ));
    }
    let blocks = sst.index().await?.len();
    if depth == VerifyDepth::Full {
        sst.stats().await?;
        for block in 0..blocks {
            sst.read_block(block).await?;
        }
    }
    Ok(())
}

/// The handle of a snapshot this build can read.
fn readable(s: &StateSnapshot) -> Result<SlateHandle, VerifyError> {
    check_snapshot(&s.namespace, s).map_err(|e| {
        let foreign = &*s.backend != SLATEDB_BACKEND || !reads_format(s.format_version);
        if s.checksum_ok() && foreign {
            VerifyError::Store(e)
        } else {
            VerifyError::Damaged {
                file: format!("state snapshot of {:?}", s.namespace),
                cause: e.to_string(),
            }
        }
    })
}

/// Damage and a missing file are nothing for a check of versions.
fn not_damage(e: VerifyError) -> Result<(), KrishivError> {
    match e {
        VerifyError::Store(e) => Err(e),
        VerifyError::Damaged { .. } | VerifyError::Missing { .. } => Ok(()),
    }
}

fn damaged(path: &Path, cause: String) -> VerifyError {
    VerifyError::Damaged {
        file: path.to_string(),
        cause,
    }
}

/// A version that this build does not read: the start fails, and does not fall back.
fn unknown(path: &Path, e: versions::Unknown) -> VerifyError {
    VerifyError::Store(e.error(path.as_ref()))
}

fn read_failed(path: &Path, e: object_store::Error) -> VerifyError {
    match e {
        object_store::Error::NotFound { .. } => VerifyError::Missing {
            file: path.to_string(),
        },
        // A name that leads out of the state directory was read from damaged or foreign bytes.
        // A changed one is not the file that this process wrote.
        e if is_outside(&e) || is_changed(&e) => damaged(path, e.to_string()),
        e => VerifyError::Store(load_err(&format!("file {path}"), &e)),
    }
}

#[cfg(test)]
mod tests;
