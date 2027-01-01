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
use krishiv_common::error::{
    InternalError, KrishivError, KrishivObjectStoreCreateNotExclusive,
    KrishivObjectStoreRequestFailed,
};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _, PutMode, PutOptions};

use crate::checkpoint_file::{concurrent_update, is_own_create};
use crate::coordinator::store::{CheckpointStore, PutOutcome};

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
/// The error of a request the store failed. Its cause, `KRISHIV_OBJECT_STORE_REQUEST_FAILED`, tells it from a fault of
/// the engine.
fn store_error(op: &str, rel: &str, e: &object_store::Error) -> KrishivError {
    let failed = KrishivError::from(KrishivObjectStoreRequestFailed {
        path: rel.to_owned(),
        attempts: "1".to_owned(),
        reason: e.to_string(),
    });
    KrishivError::from(InternalError {
        message: format!("checkpoint store {op} of `{rel}` failed: {e}"),
    })
    .with_cause(failed)
}

#[cfg(test)]
pub(crate) mod tests;
