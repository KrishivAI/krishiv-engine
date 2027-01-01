// SPDX-License-Identifier: Apache-2.0
//! The check of a snapshot before a restore (S0 §5.4 step 3a, design D4). It only reads: no instance is opened, so
//! no manifest or checkpoint is written, and the check does not count against the instance cap.
//!
//! - The snapshot's own form comes first. A good checksum with another backend or a newer format is a
//!   [`VerifyError::Store`] (never fall back from it); any other failure is damage of the snapshot.
//! - The instance's latest manifest names the snapshot's checkpoint, and the checkpoint its manifest version. That
//!   version lists the files, those of the instances it was cloned from included.
//! - A file that is gone does not end the check: [`VerifyError::Missing`] says that nothing else is wrong, because a
//!   caller may rebuild lost state, and must not rebuild over damage.
//! - `Structure` checks that each file exists and that its footer and index pass their checksums and match the
//!   manifest. `Full` reads each file once, whole, and checks every block against that copy.
//!
//! A range read of a cut or overwritten file fails like a store failure does, so a read that fails under
//! `Structure` is repeated on a whole copy of the file: only an unreadable object is a store failure. The same holds
//! for a manifest that does not decode, which `SlateDB` reports as an internal error without its cause.

use std::collections::HashSet;
use std::sync::Arc;

use ::slatedb::admin::Admin;
use ::slatedb::manifest::{SsTableHandle, SsTableId, SsTableInfo};
use ::slatedb::{ErrorKind, PathResolver, SstFile, SstReader, VersionedManifest};
use futures::stream::{self, StreamExt as _, TryStreamExt as _};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload};

use super::handle_bytes::{SlateHandle, reads_format};
use super::{SLATEDB_BACKEND, SlateDbBackend, check_snapshot, store_err};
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
        let missing = stream::iter(files)
            .map(|file| async move { self.check_file(&file, depth).await })
            .buffer_unordered(FILE_CONCURRENCY)
            .map(|checked| match checked {
                Ok(()) => Ok(None),
                Err(missing @ VerifyError::Missing { .. }) => Ok(Some(missing)),
                Err(e) => Err(e),
            })
            .try_fold(None, |first: Option<VerifyError>, missing| async move {
                Ok(first.or(missing))
            })
            .await?;
        missing.map_or(Ok(()), Err)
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
        let copy = self.copy_of(&path).await?;
        let check = async {
            let sst = reader_of(copy, &path).open(id).await?;
            check_sst(&sst, None, VerifyDepth::Full).await
        };
        check
            .await
            .map_err(|(Bad::Damage(cause) | Bad::Read(cause))| damaged(&path, cause))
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
        let latest = self.read_manifest(&root, None).await?;
        let Some(id) = latest
            .checkpoints()
            .iter()
            .find(|c| c.id == handle.checkpoint)
            .map(|c| c.manifest_id)
        else {
            return Err(VerifyError::Missing {
                file: format!("checkpoint {} of {root}", handle.checkpoint),
            });
        };
        let manifest = self.read_manifest(&root, Some(id)).await?;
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

    async fn check_file(&self, file: &SnapshotFile, depth: VerifyDepth) -> Result<(), VerifyError> {
        if depth == VerifyDepth::Structure {
            // A missing file is told apart here; the reader's error does not say it.
            self.store
                .head(&file.path)
                .await
                .map_err(|e| read_failed(&file.path, e))?;
            match file.check_in(Arc::clone(&self.store), depth).await {
                Ok(()) => return Ok(()),
                Err(Bad::Damage(cause)) => return Err(damaged(&file.path, cause)),
                // Damage or the store: the whole copy below tells.
                Err(Bad::Read(_)) => {}
            }
        }
        let copy = self.copy_of(&file.path).await?;
        file.check_in(copy, depth)
            .await
            .map_err(|(Bad::Damage(cause) | Bad::Read(cause))| damaged(&file.path, cause))
    }

    /// Manifest `id` of the instance at `root`, or its latest one.
    async fn read_manifest(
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
            Err(e) if e.kind() == ErrorKind::Data => Err(damaged(e)),
            // Damage or the store: a copy of the object tells. Without a copy it is the store.
            Err(e) => {
                let failed = || VerifyError::Store(store_err(&file(), &e));
                let Ok(Some(path)) = self.manifest_path(root, id).await else {
                    return Err(failed());
                };
                let copy = self.copy_of(&path).await.map_err(|_| failed())?;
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

    /// The whole object at `path`, read once, in a store of its own.
    async fn copy_of(&self, path: &Path) -> Result<Arc<dyn ObjectStore>, VerifyError> {
        let read = async { self.store.get(path).await?.bytes().await };
        let bytes = read.await.map_err(|e| read_failed(path, e))?;
        let copy = InMemory::new();
        copy.put(path, PutPayload::from_bytes(bytes))
            .await
            .map_err(|e| read_failed(path, e))?;
        Ok(Arc::new(copy))
    }
}

/// Why [`check_sst`] refused a file.
enum Bad {
    /// Its bytes are wrong.
    Damage(String),
    /// A read failed: the store's fault, or an offset taken from damaged bytes.
    Read(String),
}

impl From<::slatedb::Error> for Bad {
    fn from(e: ::slatedb::Error) -> Self {
        if e.kind() == ErrorKind::Data {
            Self::Damage(e.to_string())
        } else {
            Self::Read(e.to_string())
        }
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
        return Err(Bad::Damage(
            "its footer is not the one the manifest names".to_owned(),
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

fn damaged(path: &Path, cause: String) -> VerifyError {
    VerifyError::Damaged {
        file: path.to_string(),
        cause,
    }
}

fn read_failed(path: &Path, e: object_store::Error) -> VerifyError {
    match e {
        object_store::Error::NotFound { .. } => VerifyError::Missing {
            file: path.to_string(),
        },
        e => VerifyError::Store(store_err(&format!("file {path}"), &e)),
    }
}

#[cfg(test)]
mod tests;
