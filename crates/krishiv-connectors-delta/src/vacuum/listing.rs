// SPDX-License-Identifier: Apache-2.0
//! The listing of a table root as [`ListedEntry`]s (design `0.4-delta-D1.md` §3.1 item 7,
//! §3.2 "Directories"), relative to the root.
//!
//! - Local roots: krishiv-io's [`BeneathStore::list_tree`] anchored at the root's canonical
//!   directory, so directories come with their modification times and no link is followed (a
//!   link is a file of its own), as Hadoop's local `listStatus` reports them.
//! - Object stores have no directory objects: the files of [`IoContext::list`], plus every
//!   distinct parent prefix below the root as a directory (what Hadoop's S3A, GCS and ABFS
//!   listings report), with time `0` (a directory's time never decides; §3.1 item 8).
//!
//! An entry outside the root (a store that lists more than the prefix) is dropped, never
//! relativized.

use std::collections::HashSet;

use krishiv_common::error::{KrishivError, KrishivObjectStoreRequestFailed};
use krishiv_io::{IoContext, StoreId};
use object_store::ObjectMeta;
use object_store::path::Path;

use super::{ListedEntry, parents};

/// `location` relative to `root`, `None` when it is not strictly below it.
#[must_use]
pub fn below(root: &Path, location: &Path) -> Option<Path> {
    let rest: Vec<_> = location.prefix_match(root)?.collect();
    if rest.is_empty() {
        return None;
    }
    Some(Path::from_iter(rest))
}

fn millis(meta: &ObjectMeta) -> i64 {
    meta.last_modified.timestamp_millis()
}

/// The entries of an object-store listing of `root`: each file, then each distinct parent
/// prefix between it and the root as a directory.
///
/// An empty object at a path that is also such a prefix is a directory marker (`p=a/`, whose slash
/// an object path drops) and is left out: the prefix stands for it. A marker with nothing below it
/// cannot be told from an empty file and is listed as one; deleting its path names a key that does
/// not exist, so the marker stays.
#[must_use]
pub fn from_objects(
    root: &Path,
    objects: impl IntoIterator<Item = ObjectMeta>,
) -> Vec<ListedEntry> {
    let mut out = Vec::new();
    let mut dirs = HashSet::new();
    for meta in objects {
        let Some(path) = below(root, &meta.location) else {
            continue;
        };
        for parent in parents(&path) {
            if dirs.insert(parent.clone()) {
                out.push(ListedEntry {
                    path: parent,
                    is_dir: true,
                    modified_ms: 0,
                    size: 0,
                });
            }
        }
        out.push(ListedEntry {
            path,
            is_dir: false,
            modified_ms: millis(&meta),
            size: meta.size,
        });
    }
    out.retain(|e| e.is_dir || e.size > 0 || !dirs.contains(&e.path));
    out
}

/// Every object below `root` in `store`, as [`from_objects`] gives them.
///
/// # Errors
/// `KRISHIV_OBJECT_STORE_REQUEST_FAILED` after retries.
pub async fn list_objects(
    io: &IoContext,
    store: &StoreId,
    root: &Path,
) -> Result<Vec<ListedEntry>, KrishivError> {
    Ok(from_objects(root, io.list(store, root).await?))
}

#[cfg(unix)]
pub use local::{LocalListing, anchor_local, from_tree, list_local};

#[cfg(unix)]
pub(super) mod local {
    use std::path::Path as FsPath;

    use krishiv_io::{AnchorError, BeneathStore, TreeEntry};

    use super::{KrishivError, KrishivObjectStoreRequestFailed, ListedEntry, Path, below, millis};

    /// A local root's store (for the deletes that follow) and its listing.
    #[derive(Debug)]
    pub struct LocalListing {
        /// Anchored at the table root: every later removal resolves below it.
        pub store: BeneathStore,
        /// The root's own object path in `store`.
        pub root: Path,
        /// Files and directories below the root.
        pub entries: Vec<ListedEntry>,
    }

    /// The entries of a tree listing of `root`.
    #[must_use]
    pub fn from_tree(
        root: &Path,
        entries: impl IntoIterator<Item = TreeEntry>,
    ) -> Vec<ListedEntry> {
        entries
            .into_iter()
            .filter_map(|e| {
                let path = below(root, &e.meta.location)?;
                Some(ListedEntry {
                    path,
                    is_dir: e.is_dir(),
                    modified_ms: millis(&e.meta),
                    size: if e.is_dir() { 0 } else { e.meta.size },
                })
            })
            .collect()
    }

    /// Lists the local table directory `dir` (canonical, links resolved: `TableRoot::local_dir`).
    /// A missing directory lists nothing.
    ///
    /// # Errors
    /// `KRISHIV_OBJECT_STORE_REQUEST_FAILED` naming the directory when it cannot be anchored
    /// (a component swapped for a link since it was resolved, a name no object path holds) or
    /// a directory below it cannot be read.
    pub async fn list_local(dir: &FsPath) -> Result<LocalListing, KrishivError> {
        let mut listing = anchor_local(dir)?;
        let tree = listing
            .store
            .list_tree(&listing.root)
            .await
            .map_err(|e| failed(&dir.display().to_string(), &e.to_string()))?;
        listing.entries = from_tree(&listing.root, tree);
        Ok(listing)
    }

    /// The store anchored at the local root `dir`, with no listing (a LITE run takes its
    /// candidates from the log).
    ///
    /// # Errors
    /// `KRISHIV_OBJECT_STORE_REQUEST_FAILED` naming `dir` when it cannot be anchored.
    pub fn anchor_local(dir: &FsPath) -> Result<LocalListing, KrishivError> {
        let shown = dir.display().to_string();
        // `anchor` opens the directory above its argument's last name: the root itself.
        let store = BeneathStore::anchor(&dir.join("_delta_log")).map_err(|e| {
            let reason = match e {
                AnchorError::Swapped(p) => format!("a component of `{p}` is not a directory"),
                AnchorError::UnsupportedName(n) => format!("the name {n:?} has no object path"),
                AnchorError::Io(io) => io.to_string(),
            };
            failed(&shown, &reason)
        })?;
        let parts: Vec<String> = dir
            .components()
            .filter_map(|c| match c {
                std::path::Component::Normal(n) => Some(n.to_string_lossy().into_owned()),
                _ => None,
            })
            .collect();
        let root = krishiv_io::local_object_path(&parts)?;
        Ok(LocalListing {
            entries: Vec::new(),
            store,
            root,
        })
    }

    pub(crate) fn failed(path: &str, reason: &str) -> KrishivError {
        let reason = krishiv_common::redact::redact(reason);
        tracing::warn!(path, reason = &*reason, "VACUUM listing failed");
        KrishivObjectStoreRequestFailed {
            path: path.to_owned(),
            attempts: "1".to_owned(),
            reason: reason.into_owned(),
        }
        .into()
    }
}
