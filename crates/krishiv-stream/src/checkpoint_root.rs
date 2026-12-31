// SPDX-License-Identifier: Apache-2.0
//! The checkpoint root on an object store (S0 §5.1): every file is created once, if absent, and
//! never rewritten. A create answered "already exists" is read back (design D6): `object_store`
//! retries a conditional PUT after a 5xx, so the first PUT may have landed. Only identical bytes,
//! `writer` included, are the writer's own create; other bytes, or a damaged file, mean another
//! coordinator owns the checkpoint (`CONCURRENT_STREAM_LOG_UPDATE`). An I/O error on the read-back
//! is the store's error, never blamed on a second coordinator (S0 r28).
//!
//! It is also the object-store implementation of the coordinator's [`CheckpointStore`] (D7), whose
//! `create` does the same read-back over the raw answers given here.

use std::sync::Arc;

use bytes::Bytes;
use futures::TryStreamExt as _;
use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError, KrishivObjectStoreCreateNotExclusive};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _, PutMode, PutOptions};

use crate::checkpoint_file::{concurrent_update, is_own_create};
use crate::coordinator::store::{CheckpointStore, PutOutcome};

/// A store whose files can be in place and still be lost in a power failure: a local directory.
pub trait SyncFound: std::fmt::Debug + Send + Sync {
    /// Makes a file durable that the caller found and did not write: its bytes, and its name in
    /// every directory above it.
    fn sync_found<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, object_store::Result<()>>;
}

#[cfg(unix)]
impl SyncFound for krishiv_io::BeneathStore {
    fn sync_found<'a>(&'a self, path: &'a Path) -> BoxFuture<'a, object_store::Result<()>> {
        Box::pin(self.sync_file(path))
    }
}

/// A checkpoint root: an object store and the root's path in it. Paths given to it are relative
/// to the root (`epochs/3.json`).
#[derive(Debug, Clone)]
pub struct CheckpointRoot {
    store: Arc<dyn ObjectStore>,
    root: Path,
    sync: Option<Arc<dyn SyncFound>>,
}

impl CheckpointRoot {
    /// The root at `root` in `store`.
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, root: Path) -> Self {
        Self {
            store,
            root,
            sync: None,
        }
    }

    /// This root on a store whose found files need a sync before a decision may rest on them.
    #[must_use]
    pub fn with_sync(mut self, sync: Arc<dyn SyncFound>) -> Self {
        self.sync = Some(sync);
        self
    }

    /// Makes `rel`, a file that was found, durable. Nothing to do on an object store, where a file
    /// that can be read is.
    ///
    /// # Errors
    /// The store's error; also when `rel` does not exist.
    pub async fn sync_found(&self, rel: &str) -> Result<(), KrishivError> {
        match &self.sync {
            None => Ok(()),
            Some(s) => s
                .sync_found(&self.path(rel))
                .await
                .map_err(|e| store_error("sync", rel, &e)),
        }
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

    /// Checks that the store refuses a second create of one file, which is all that keeps two
    /// coordinators from both owning a checkpoint. A store that ignores the condition answers
    /// every create with success, so [`Self::create`] could never tell. Creates one probe file in
    /// the root twice, then deletes it.
    ///
    /// # Errors
    /// `KRISHIV_OBJECT_STORE_CREATE_NOT_EXCLUSIVE` when the store has no conditional create or
    /// ignores it; the store's error for a failed write.
    pub async fn require_exclusive_create(&self) -> Result<(), KrishivError> {
        // Unique, so another query's probe never answers for this one. The dot hides the file.
        let rel = format!(".create-probe-{}", uuid::Uuid::new_v4().simple());
        let path = self.path(&rel);
        let first = self.probe(&path, b"1").await;
        let answer = match first {
            // `object_store` retries a create after a 5xx: the first may have landed.
            Ok(()) | Err(object_store::Error::AlreadyExists { .. }) => {
                let second = self.probe(&path, b"2").await;
                // A file left behind is harmless; a store that forbids deletes can still commit.
                let _ = self.store.delete(&path).await;
                second
            }
            Err(e) => Err(e),
        };
        let answer = match answer {
            Err(object_store::Error::AlreadyExists { .. }) => return Ok(()),
            Ok(()) => "accepted",
            Err(
                object_store::Error::NotImplemented { .. }
                | object_store::Error::NotSupported { .. },
            ) => "not supported",
            Err(e) => return Err(store_error("create", &rel, &e)),
        };
        Err(KrishivObjectStoreCreateNotExclusive {
            location: format!("the checkpoint location {}", self.location()),
            answer: answer.to_owned(),
        }
        .into())
    }

    async fn probe(&self, path: &Path, payload: &'static [u8]) -> object_store::Result<()> {
        let opts = PutOptions {
            mode: PutMode::Create,
            ..PutOptions::default()
        };
        self.store
            .put_opts(path, Bytes::from_static(payload).into(), opts)
            .await
            .map(drop)
    }

    /// Creates `rel` with `bytes` if absent (S0 §5.1, D6).
    ///
    /// # Errors
    /// `CONCURRENT_STREAM_LOG_UPDATE` when the file exists with other bytes; the store's error
    /// (after its retries) for a failed write or read-back.
    pub async fn create(&self, rel: &str, bytes: Vec<u8>) -> Result<(), KrishivError> {
        if self.create_if_free(rel, bytes).await? {
            Ok(())
        } else {
            Err(concurrent_update(rel))
        }
    }

    /// As [`create`](Self::create), with `false` when the file exists with other bytes: for a
    /// caller that may take another name.
    ///
    /// # Errors
    /// The store's error (after its retries) for a failed write or read-back.
    pub async fn create_if_free(&self, rel: &str, bytes: Vec<u8>) -> Result<bool, KrishivError> {
        let path = self.path(rel);
        let mine = Bytes::from(bytes);
        let opts = PutOptions {
            mode: PutMode::Create,
            ..PutOptions::default()
        };
        match self.store.put_opts(&path, mine.clone().into(), opts).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::AlreadyExists { .. }) => {
                let found = self
                    .store
                    .get(&path)
                    .await
                    .map_err(|e| store_error("read back", rel, &e))?
                    .bytes()
                    .await
                    .map_err(|e| store_error("read back", rel, &e))?;
                Ok(is_own_create(&mine, &found))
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

    /// The names of the files directly in the directory `rel` (`epochs`), in no order.
    /// Subdirectories are not listed; [`CheckpointStore::list`] does.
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

    /// The names in the directory `rel` that sort after `after`, in no order: a store that lists
    /// in key order skips the earlier ones.
    ///
    /// # Errors
    /// The store's error (after its retries).
    pub async fn list_after(&self, rel: &str, after: &str) -> Result<Vec<String>, KrishivError> {
        let dir = self.path(rel);
        let after = dir.clone().join(after);
        self.store
            .list_with_offset(Some(&dir), &after)
            .try_filter_map(|m| {
                let name = m.location.filename().map(str::to_owned);
                std::future::ready(Ok(name))
            })
            .try_collect()
            .await
            .map_err(|e| store_error("list", rel, &e))
    }
}

impl CheckpointStore for CheckpointRoot {
    fn put_if_absent<'a>(
        &'a self,
        path: &'a str,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, Result<PutOutcome, KrishivError>> {
        Box::pin(async move {
            let opts = PutOptions {
                mode: PutMode::Create,
                ..PutOptions::default()
            };
            let payload = Bytes::copy_from_slice(bytes).into();
            match self.store.put_opts(&self.path(path), payload, opts).await {
                Ok(_) => Ok(PutOutcome::Written),
                Err(object_store::Error::AlreadyExists { .. }) => Ok(PutOutcome::Exists),
                Err(e) => Err(store_error("create", path, &e)),
            }
        })
    }

    fn read<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<Vec<u8>>, KrishivError>> {
        Box::pin(async move { Ok(self.get(path).await?.map(|b| b.to_vec())) })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, KrishivError>> {
        Box::pin(async move {
            // An object store lists whole path segments, so the last, partial one is matched here.
            let folder = prefix.rsplit_once('/').map_or("", |(folder, _)| folder);
            let listed: Vec<_> = self
                .store
                .list(Some(&self.path(folder)))
                .try_collect()
                .await
                .map_err(|e| store_error("list", prefix, &e))?;
            let mut paths: Vec<String> = listed
                .iter()
                .filter_map(|m| m.location.prefix_match(&self.root))
                .map(|parts| {
                    parts
                        .map(|p| p.as_ref().to_owned())
                        .collect::<Vec<_>>()
                        .join("/")
                })
                .filter(|path| path.starts_with(prefix))
                .collect();
            paths.sort_unstable();
            Ok(paths)
        })
    }

    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            match self.store.delete(&self.path(path)).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
                Err(e) => Err(store_error("delete", path, &e)),
            }
        })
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
pub(crate) mod tests;
