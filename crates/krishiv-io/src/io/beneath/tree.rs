// SPDX-License-Identifier: Apache-2.0
//! The tree listing and the counted removals a local Delta `VACUUM` needs
//! (`design/0.4-delta-D1.md` §3.2 "Directories"): directories with their
//! modification times next to the files, and deletes that report whether
//! they removed anything instead of failing on a name that is already gone.
//!
//! Same confinement as the rest of [`BeneathStore`]: every name is resolved
//! relative to the anchor's descriptor, no link is followed (a link is
//! listed as a file of its own and removed itself, never its target).

use chrono::{DateTime, Utc};
use object_store::ObjectMeta;
use object_store::Result as StoreResult;
use object_store::path::Path;
use rustix::fs::{AtFlags, FileType, unlinkat};
use rustix::io::Errno;

use super::{BeneathStore, blocking, errno};

/// What a [`TreeEntry`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TreeEntryKind {
    /// A regular file, or anything else that is not a directory (a link
    /// included: it is never descended into).
    File,
    /// A directory (descended into).
    Directory,
}

/// One entry of [`BeneathStore::list_tree`].
#[derive(Debug, Clone)]
pub struct TreeEntry {
    /// Its object path, size (`0` for a directory) and modification time.
    pub meta: ObjectMeta,
    /// A file or a directory.
    pub kind: TreeEntryKind,
}

impl TreeEntry {
    /// Whether the entry is a directory.
    #[must_use]
    pub fn is_dir(&self) -> bool {
        self.kind == TreeEntryKind::Directory
    }

    /// Its modification time.
    #[must_use]
    pub fn last_modified(&self) -> DateTime<Utc> {
        self.meta.last_modified
    }
}

impl BeneathStore {
    /// Every file and directory below `prefix` (not `prefix` itself), in no
    /// defined order. Links are files of their own; staging files of uploads
    /// in flight are left out, as in [`object_store::ObjectStore::list`]. A
    /// missing prefix, or a file in its place, lists nothing.
    ///
    /// # Errors
    /// `PermissionDenied` when `prefix` is outside the anchor or a link is on
    /// its path; a directory that cannot be read.
    pub async fn list_tree(&self, prefix: &Path) -> StoreResult<Vec<TreeEntry>> {
        let store = self.clone();
        let prefix = prefix.clone();
        blocking(move || store.walk(&prefix, true)).await
    }

    /// Removes the directory `location` if it is empty: `Ok(true)` when it
    /// was removed, `Ok(false)` when it is not empty, is missing (its parent
    /// too), or is no longer a directory (a link put in its place is left
    /// alone). Hadoop's local non-recursive `delete`, as `VACUUM` counts it.
    ///
    /// # Errors
    /// `PermissionDenied` when `location` is the anchor, outside it, or a
    /// link is on the way to its parent; any other failed removal.
    pub async fn remove_empty_dir(&self, location: &Path) -> StoreResult<bool> {
        self.remove(location, AtFlags::REMOVEDIR).await
    }

    /// Removes the file (or link) `location`: `Ok(true)` when it was
    /// removed, `Ok(false)` when it is missing (its parent too). A directory
    /// at the name is an error, never removed.
    ///
    /// # Errors
    /// As [`Self::remove_empty_dir`]; a directory at `location`.
    pub async fn remove_file(&self, location: &Path) -> StoreResult<bool> {
        self.remove(location, AtFlags::empty()).await
    }

    async fn remove(&self, location: &Path, flags: AtFlags) -> StoreResult<bool> {
        let store = self.clone();
        let location = location.clone();
        blocking(move || {
            let (parent, name) = match store.parent_and_name(&location, false) {
                Ok(found) => found,
                Err(object_store::Error::NotFound { .. }) => return Ok(false),
                Err(e) => return Err(e),
            };
            let _lock = if flags.contains(AtFlags::REMOVEDIR) {
                None
            } else {
                store.lock_to_remove(&parent, &location)?
            };
            match unlinkat(&parent, name.as_str(), flags) {
                Ok(()) => Ok(true),
                Err(Errno::NOENT) => Ok(false),
                // Not empty (`EEXIST` on some systems), or a file or link where
                // the directory was: not removed.
                Err(Errno::NOTEMPTY | Errno::EXIST | Errno::NOTDIR)
                    if flags.contains(AtFlags::REMOVEDIR) =>
                {
                    Ok(false)
                }
                Err(e) => Err(errno(&location, e)),
            }
        })
        .await
    }

    /// The walk below `prefix` behind [`Self::list_tree`] (`dirs`) and the
    /// store's file listing (files only).
    pub(super) fn walk(&self, prefix: &Path, dirs: bool) -> StoreResult<Vec<TreeEntry>> {
        let mut out = Vec::new();
        // Directories still to read, by path below the anchor: each is
        // re-resolved when its turn comes (never through a link), so one
        // directory descriptor is open at a time however wide the tree is.
        let mut pending = vec![self.rel(prefix)?];
        while let Some(rel) = pending.pop() {
            let Some(dir) = self.listing_rel(&rel, prefix)? else {
                continue;
            };
            for (name, st) in super::entries(&dir)? {
                // A name no object path holds is left out, a directory with it unvisited.
                let Some(at) = super::child_path(&self.inner.base, &rel, &name) else {
                    continue;
                };
                if FileType::from_raw_mode(st.st_mode) == FileType::Directory {
                    if dirs {
                        let mut meta = super::meta_of(at, &st);
                        meta.size = 0;
                        out.push(TreeEntry {
                            meta,
                            kind: TreeEntryKind::Directory,
                        });
                    }
                    let mut sub = rel.clone();
                    sub.push(name);
                    pending.push(sub);
                } else if !super::is_staging(&name) {
                    // A link is an object of its own (its lstat size and
                    // mtime), never descended into.
                    out.push(TreeEntry {
                        meta: super::meta_of(at, &st),
                        kind: TreeEntryKind::File,
                    });
                }
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests;
