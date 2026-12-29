// SPDX-License-Identifier: Apache-2.0
//! The checkpoint root on an object store (S0 §5.1): every file is created once, if absent, and
//! never rewritten. A create answered "already exists" is read back (design D6): `object_store`
//! retries a conditional PUT after a 5xx, so the first PUT may have landed. Only identical bytes,
//! `writer` included, are the writer's own create; other bytes, or a damaged file, mean another
//! coordinator owns the checkpoint (`CONCURRENT_STREAM_LOG_UPDATE`). An I/O error on the read-back
//! is the store's error, never blamed on a second coordinator (S0 r28).
//!
//! After S2 merges this becomes the object-store implementation of its `CheckpointStore` (D7).

use std::sync::Arc;

use bytes::Bytes;
use futures::TryStreamExt as _;
use krishiv_common::error::{InternalError, KrishivError};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _, PutMode, PutOptions};

use crate::checkpoint_file::{concurrent_update, is_own_create};

/// How a create-if-absent ended ([`CheckpointRoot::create_or_read`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Created {
    /// The file holds the caller's bytes: written now, or by an earlier try of the same create.
    Own,
    /// The file existed with these other bytes; nothing was written.
    Other(Bytes),
}

/// A checkpoint root: an object store and the root's path in it. Paths given to it are relative
/// to the root (`epochs/3.json`).
#[derive(Debug, Clone)]
pub struct CheckpointRoot {
    store: Arc<dyn ObjectStore>,
    root: Path,
}

impl CheckpointRoot {
    /// The root at `root` in `store`.
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, root: Path) -> Self {
        Self { store, root }
    }

    /// The root's location in its store, for error messages.
    #[must_use]
    pub fn location(&self) -> String {
        self.root.to_string()
    }

    fn path(&self, rel: &str) -> Path {
        rel.split('/')
            .filter(|p| !p.is_empty())
            .fold(self.root.clone(), Path::join)
    }

    /// Creates `rel` with `bytes` if absent (S0 §5.1, D6).
    ///
    /// # Errors
    /// `CONCURRENT_STREAM_LOG_UPDATE` when the file exists with other bytes; the store's error
    /// (after its retries) for a failed write or read-back.
    pub async fn create(&self, rel: &str, bytes: Vec<u8>) -> Result<(), KrishivError> {
        match self.create_or_read(rel, bytes.into()).await? {
            Created::Own => Ok(()),
            Created::Other(_) => Err(concurrent_update(rel)),
        }
    }

    /// As [`create`](Self::create), with `false` when the file exists with other bytes: for a
    /// caller that may take another name.
    ///
    /// # Errors
    /// The store's error (after its retries) for a failed write or read-back.
    pub async fn create_if_free(&self, rel: &str, bytes: Vec<u8>) -> Result<bool, KrishivError> {
        Ok(matches!(
            self.create_or_read(rel, bytes.into()).await?,
            Created::Own
        ))
    }

    /// Creates `rel` with `mine` if absent, and returns the bytes in the way when there are other
    /// ones: the inbox decides by the generation in them who owns a lane.
    ///
    /// # Errors
    /// The store's error (after its retries) for a failed write or read-back. The file may exist
    /// after a failed write: only the same bytes at the same name may be tried again.
    pub async fn create_or_read(&self, rel: &str, mine: Bytes) -> Result<Created, KrishivError> {
        let path = self.path(rel);
        let opts = PutOptions {
            mode: PutMode::Create,
            ..PutOptions::default()
        };
        match self.store.put_opts(&path, mine.clone().into(), opts).await {
            Ok(_) => Ok(Created::Own),
            Err(object_store::Error::AlreadyExists { .. }) => {
                let found = self
                    .store
                    .get(&path)
                    .await
                    .map_err(|e| store_error("read back", rel, &e))?
                    .bytes()
                    .await
                    .map_err(|e| store_error("read back", rel, &e))?;
                if is_own_create(&mine, &found) {
                    Ok(Created::Own)
                } else {
                    Ok(Created::Other(found))
                }
            }
            Err(e) => Err(store_error("create", rel, &e)),
        }
    }

    /// Deletes `rel`; a file that is already gone is no error.
    ///
    /// # Errors
    /// The store's error (after its retries).
    pub async fn delete(&self, rel: &str) -> Result<(), KrishivError> {
        match self.store.delete(&self.path(rel)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(store_error("delete", rel, &e)),
        }
    }

    /// Reads `rel`; `None` when it does not exist.
    ///
    /// # Errors
    /// The store's error (after its retries).
    pub async fn get(&self, rel: &str) -> Result<Option<Bytes>, KrishivError> {
        match self.store.get(&self.path(rel)).await {
            Ok(r) => r
                .bytes()
                .await
                .map(Some)
                .map_err(|e| store_error("read", rel, &e)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(store_error("read", rel, &e)),
        }
    }

    /// The names of the files directly in the directory `rel` (`manifests`), in no order.
    /// Subdirectories are not listed ([`list_dirs`](Self::list_dirs) names them); recursive
    /// listing belongs to retention (D7).
    ///
    /// # Errors
    /// The store's error (after its retries).
    pub async fn list(&self, rel: &str) -> Result<Vec<String>, KrishivError> {
        let listed = self
            .store
            .list_with_delimiter(Some(&self.path(rel)))
            .await
            .map_err(|e| store_error("list", rel, &e))?;
        Ok(listed
            .objects
            .into_iter()
            .filter_map(|m| m.location.filename().map(str::to_owned))
            .collect())
    }

    /// [`list`](Self::list) with each file's size in bytes.
    ///
    /// # Errors
    /// The store's error (after its retries).
    pub async fn list_sizes(&self, rel: &str) -> Result<Vec<(String, u64)>, KrishivError> {
        let listed = self
            .store
            .list_with_delimiter(Some(&self.path(rel)))
            .await
            .map_err(|e| store_error("list", rel, &e))?;
        Ok(listed
            .objects
            .into_iter()
            .filter_map(|m| m.location.filename().map(|name| (name.to_owned(), m.size)))
            .collect())
    }

    /// The names of the directories directly in the directory `rel`, in no order. A directory
    /// exists while a file is in it.
    ///
    /// # Errors
    /// The store's error (after its retries).
    pub async fn list_dirs(&self, rel: &str) -> Result<Vec<String>, KrishivError> {
        let listed = self
            .store
            .list_with_delimiter(Some(&self.path(rel)))
            .await
            .map_err(|e| store_error("list", rel, &e))?;
        Ok(listed
            .common_prefixes
            .into_iter()
            .filter_map(|p| p.filename().map(str::to_owned))
            .collect())
    }

    /// The names of the files in the directory `rel` that sort after `name`, in no order. `rel`
    /// must have no subdirectories. A store that can, starts its listing at `name`.
    ///
    /// # Errors
    /// The store's error (after its retries).
    pub async fn list_after(&self, rel: &str, name: &str) -> Result<Vec<String>, KrishivError> {
        let dir = self.path(rel);
        let after = dir.clone().join(name);
        self.store
            .list_with_offset(Some(&dir), &after)
            .map_ok(|m| m.location.filename().map(str::to_owned))
            .try_filter_map(|name| std::future::ready(Ok(name)))
            .try_collect()
            .await
            .map_err(|e| store_error("list", rel, &e))
    }
}

/// A store failure: an internal error naming the operation and the file. S7's error-class pass
/// (S0 §5.4) gives recovery's cases their own classes.
fn store_error(op: &str, rel: &str, e: &object_store::Error) -> KrishivError {
    InternalError {
        message: format!("checkpoint store {op} of `{rel}` failed: {e}"),
    }
    .into()
}

#[cfg(test)]
mod tests;
