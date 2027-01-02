// SPDX-License-Identifier: Apache-2.0
//! What a directory is on each kind of store: whether a path is one, its listing, and the marker
//! objects that stand for directories in a bucket.

use std::collections::HashSet;

use object_store::path::Path;
use object_store::{GetOptions, ObjectMeta, ObjectStore};

use super::{Held, IoContext, Result, ScheduledRequest, StoreId};

impl IoContext {
    /// [`Self::list`] of a directory, `None` when there is no such directory. On an object store
    /// the listing itself answers that, except for an empty one on Azure,
    /// which the listing of its parent names, and on HDFS, which the path itself tells.
    ///
    /// # Errors
    /// `KRISHIV_OBJECT_STORE_REQUEST_FAILED` after retries, and memory errors.
    pub async fn list_directory(
        &self,
        store: &StoreId,
        path: &Path,
    ) -> Result<Option<Held<Vec<ObjectMeta>>>> {
        if store.is_remote() {
            let listed = self.list_after(store, path, None).await?;
            let exists = !listed.is_empty()
                || path.as_ref().is_empty()
                || (empty_directories_exist(store) && self.is_empty_directory(store, path).await?);
            return Ok(exists.then(|| listed.map(|l| without_markers(path, l))));
        }
        if !self.is_directory(store, path).await? {
            return Ok(None);
        }
        self.list(store, path).await.map(Some)
    }

    /// The files and the directories directly in `path`, without looking below them. Both are
    /// empty when there is no such directory.
    ///
    /// # Errors
    /// `KRISHIV_OBJECT_STORE_REQUEST_FAILED` after retries.
    pub async fn list_children(
        &self,
        store: &StoreId,
        path: &Path,
    ) -> Result<(Vec<ObjectMeta>, Vec<Path>)> {
        let (s, lane) = self.sched.store(store)?;
        let listed = self
            .metadata_request(&lane, store, path, || {
                s.list_with_delimiter((path.as_ref() != "").then_some(path))
            })
            .await?;
        let mut files = listed.objects;
        if store.is_remote() {
            // An empty object named as a directory only stands for it.
            let dirs: HashSet<&Path> = listed.common_prefixes.iter().collect();
            files.retain(|m| m.location != *path && (m.size > 0 || !dirs.contains(&m.location)));
        }
        Ok((files, listed.common_prefixes))
    }

    /// Whether `path` is a directory. On an object store that is whether anything lies under it,
    /// which the first page of its own listing answers: its parent may hold any number of other
    /// directories, and the credentials may not cover it. A file system shows an empty directory
    /// only in the listing of its parent, and so does Azure, where the parent is asked about a
    /// path with nothing under it. HDFS is asked about the path itself.
    ///
    /// # Errors
    /// `KRISHIV_OBJECT_STORE_REQUEST_FAILED` after retries.
    pub async fn is_directory(&self, store: &StoreId, path: &Path) -> Result<bool> {
        if path.as_ref().is_empty() {
            // The root always exists.
            return Ok(true);
        }
        if store.is_remote() {
            let (s, lane) = self.sched.store(store)?;
            let first = self
                .metadata_request(&lane, store, path, || async {
                    let mut listed = s.list(Some(path));
                    futures::TryStreamExt::try_next(&mut listed).await
                })
                .await?;
            if first.is_some() || !empty_directories_exist(store) {
                return Ok(first.is_some());
            }
        }
        self.is_empty_directory(store, path).await
    }

    /// Whether `store` may hold a directory that a recursive listing does not show: a file
    /// system, or an Azure hierarchical namespace. A bucket shows one only as a marker object.
    pub fn has_empty_directories(&self, store: &StoreId) -> bool {
        !store.is_remote() || empty_directories_exist(store)
    }

    /// Whether `path`, with nothing under it, is a directory. HDFS is asked about the path
    /// itself: a principal may use a directory whose parent it may not list. Elsewhere the
    /// listing of the parent names it.
    async fn is_empty_directory(&self, store: &StoreId, path: &Path) -> Result<bool> {
        let (s, lane) = self.sched.store(store)?;
        let hdfs = (store.key().split_once("://"))
            .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("hdfs"));
        if hdfs {
            return self
                .metadata_request(&lane, store, path, || async {
                    let head = GetOptions {
                        head: true,
                        extensions: ScheduledRequest.into_extensions(),
                        ..GetOptions::default()
                    };
                    match s.get_opts(path, head).await {
                        Ok(_) => Ok(false),
                        Err(object_store::Error::NotFound { source, .. }) => {
                            Ok(source.is::<krishiv_store::IsDirectory>())
                        }
                        Err(e) => Err(e),
                    }
                })
                .await;
        }
        let mut parts: Vec<_> = path.parts().collect();
        parts.pop();
        let parent = Path::from_iter(parts);
        let listed = self
            .metadata_request(&lane, store, &parent, || {
                s.list_with_delimiter((parent.as_ref() != "").then_some(&parent))
            })
            .await?;
        Ok(listed.common_prefixes.iter().any(|p| p == path))
    }
}

/// Whether the object store `store` may hold a directory with nothing in it: HDFS does, and an
/// Azure account with a hierarchical namespace. `object_store` leaves directories out of `list`, so only
/// the parent's listing names such a one. The id does not say which kind of account it is,
/// so an account with a flat namespace pays one parent listing for every path that is missing.
fn empty_directories_exist(store: &StoreId) -> bool {
    store.key().split_once("://").is_some_and(|(scheme, _)| {
        ["abfss", "abfs", "az", "azure", "hdfs"]
            .iter()
            .any(|azure| scheme.eq_ignore_ascii_case(azure))
    })
}

/// `listed`, the objects under `prefix` in an object store, without the markers that stand for
/// directories: tools write an empty object named `dir/` to make `dir` exist, and an
/// [`ObjectMeta`] names it `dir`, which no object to read has. A marker is the entry named as
/// `prefix` itself, or an empty one named as a directory of another entry. The marker of a
/// directory with nothing under it looks like an empty file and stays; it holds no rows.
pub(super) fn without_markers(prefix: &Path, mut listed: Vec<ObjectMeta>) -> Vec<ObjectMeta> {
    listed.retain(|m| m.location != *prefix);
    if listed.iter().all(|m| m.size > 0) {
        return listed;
    }
    let mut dirs: HashSet<String> = HashSet::new();
    for m in &listed {
        let mut at = m.location.as_ref();
        // An ancestor already there has its own ancestors there too.
        while let Some((dir, _)) = at.rsplit_once('/') {
            if !dirs.insert(dir.to_owned()) {
                break;
            }
            at = dir;
        }
    }
    listed.retain(|m| m.size > 0 || !dirs.contains(m.location.as_ref()));
    listed
}
