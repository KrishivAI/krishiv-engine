// SPDX-License-Identifier: Apache-2.0
//! Reads that are durable before they answer, for a store on local disk.
//!
//! A file has its new name from the rename on, before its directory is synced. SlateDB's collector raises a
//! number in a small boundary file before it deletes manifests, so that a writer that slept cannot create a
//! deleted number again. If the sync after the rename fails, the raise fails, but a later pass reads the raised
//! number, writes nothing and deletes. A power loss could then bring the old boundary back and keep the deletes.
//! So a file that another write left there is synced before its contents are used.
//!
//! SST files need none of this: they are named only by a manifest that was written after they were synced.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use futures::future::BoxFuture;
use object_store::path::Path;
use object_store::{
    Error, GetOptions, GetResult, ObjectStore, ObjectStoreExt as _, PutResult, Result,
};

/// Makes a file that is already there durable.
pub trait SyncFile: fmt::Debug + Send + Sync {
    /// Syncs the bytes of the file at `location` and every directory above it.
    ///
    /// # Errors
    /// `NotFound` if there is no such file; any other error means that a power loss may take it back.
    fn sync_file<'a>(&'a self, location: &'a Path) -> BoxFuture<'a, Result<()>>;

    /// Whether `e`, an error of the store or of [`Self::sync_file`], stays for as long as the store is open, as
    /// after a failed sync or where the store may not go. The state store then reports it instead of trying again.
    fn is_final(&self, _e: &Error) -> bool {
        false
    }
}

/// A failure that the store repeats for every later write. SlateDB does not try `NotSupported` again.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct Final(#[source] Error);

/// How often a read starts again because the file was replaced meanwhile.
const TRIES: usize = 16;

/// The file changed each time that it was read.
#[derive(Debug, thiserror::Error)]
#[error("{0} was replaced {TRIES} times while it was read")]
struct Replaced(Path);

/// Syncs what is read, once for each version of a file. Clones share what is known.
#[derive(Debug, Clone)]
pub(super) struct Synced {
    disk: Arc<dyn SyncFile>,
    /// The e-tag of the last version of a file that is known to be on disk.
    known: Arc<Mutex<HashMap<Path, String>>>,
}

impl Synced {
    pub(super) fn new(disk: Arc<dyn SyncFile>) -> Self {
        Self {
            disk,
            known: Arc::default(),
        }
    }

    /// `result`, with an error that will not go away in a form that SlateDB does not try again.
    pub(super) fn settle<T>(&self, result: Result<T>) -> Result<T> {
        result.map_err(|e| {
            if self.disk.is_final(&e) {
                Error::NotSupported {
                    source: Box::new(Final(e)),
                }
            } else {
                e
            }
        })
    }

    /// Whether a read of `path` must be durable: every file but an SST.
    pub(super) fn concerns(path: &Path) -> bool {
        path.extension() != Some("sst")
    }

    fn known(&self) -> MutexGuard<'_, HashMap<Path, String>> {
        // Every change is one insert or remove.
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Remembers a write that succeeded, and so is durable.
    pub(super) fn wrote(&self, path: &Path, put: &PutResult) {
        if let Some(tag) = &put.e_tag {
            self.known().insert(path.clone(), tag.clone());
        }
    }

    pub(super) fn forget(&self, path: &Path) {
        self.known().remove(path);
    }

    fn is_known(&self, path: &Path, tag: Option<&str>) -> bool {
        tag.is_some() && self.known().get(path).map(String::as_str) == tag
    }

    /// `store.get_opts(path, options)`, answered once that version of the file is on disk. "Not modified" is an
    /// answer from the file too, so it waits in the same way.
    pub(super) async fn get(
        &self,
        store: &dyn ObjectStore,
        path: &Path,
        options: GetOptions,
    ) -> Result<GetResult> {
        for _ in 0..TRIES {
            let got = store.get_opts(path, options.clone()).await;
            let tag = match &got {
                Ok(got) => got.meta.e_tag.clone(),
                Err(Error::NotModified { .. } | Error::Precondition { .. }) => {
                    store.head(path).await?.e_tag
                }
                Err(_) => return got,
            };
            if self.is_known(path, tag.as_deref()) {
                return got;
            }
            self.disk.sync_file(path).await?;
            // An e-tag does not come back, so the version that was read is the one that was synced.
            if let Some(tag) = tag
                && store.head(path).await?.e_tag.as_ref() == Some(&tag)
            {
                self.known().insert(path.clone(), tag);
                return got;
            }
        }
        Err(Error::Generic {
            store: "state",
            source: Box::new(Replaced(path.clone())),
        })
    }
}

#[cfg(test)]
mod tests;
