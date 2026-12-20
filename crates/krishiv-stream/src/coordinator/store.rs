// SPDX-License-Identifier: Apache-2.0
//! The checkpoint store the coordinator writes through (S2 R13, S0 §5.1 r26 D6/D7): create-if-absent,
//! read and list of whole files under the checkpoint root. [`create`] turns a store's raw answer into
//! R13's three outcomes; [`MemoryCheckpointStore`] is the in-memory store with injected faults
//! (a create that lands and still fails, a lost one, a late one). S7 adds the object-store store.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, MutexGuard, PoisonError};

use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError};

/// What a store's conditional put answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutOutcome {
    /// The file was absent and is now these bytes.
    Written,
    /// A file is already at the path (its bytes may be ours: a retried put whose first try landed).
    Exists,
}

/// R13's outcome of a create.
#[derive(Debug)]
pub enum CreateOutcome {
    /// The file holds these bytes, written by this create (possibly by an earlier try of it).
    Created,
    /// Another writer's file is at the path.
    AlreadyExists,
    /// Whether the file landed is not known; the attempt ends and the next generation decides by
    /// what it finds (R13).
    Unknown(KrishivError),
}

/// Whole-file storage under a checkpoint root. Paths are relative (`epochs/3.json`).
pub trait CheckpointStore: Send + Sync {
    /// Writes `bytes` at `path` only if no file is there.
    ///
    /// # Errors
    /// When the store cannot say whether the file landed.
    fn put_if_absent<'a>(
        &'a self,
        path: &'a str,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, Result<PutOutcome, KrishivError>>;

    /// The file at `path`, `None` when there is none.
    ///
    /// # Errors
    /// When the store cannot be read.
    fn read<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<Vec<u8>>, KrishivError>>;

    /// The paths that start with `prefix`, sorted.
    ///
    /// # Errors
    /// When the store cannot be listed.
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, KrishivError>>;

    /// Deletes the file at `path`; a path with no file is no error (R16 (b), S0 §5.5).
    ///
    /// # Errors
    /// When the store cannot say whether the file is gone.
    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<(), KrishivError>>;
}

/// Creates `bytes` at `path` (R13). An "exists" answer is read back: identical bytes are this
/// writer's own create that landed before a retry (the header's `writer` makes two writers'
/// files differ), so it is [`CreateOutcome::Created`]; other bytes are
/// [`CreateOutcome::AlreadyExists`]. A failed put, a failed read-back or a file gone at read-back
/// is [`CreateOutcome::Unknown`].
pub async fn create(store: &dyn CheckpointStore, path: &str, bytes: &[u8]) -> CreateOutcome {
    match store.put_if_absent(path, bytes).await {
        Ok(PutOutcome::Written) => CreateOutcome::Created,
        Ok(PutOutcome::Exists) => match store.read(path).await {
            Ok(Some(found)) if found == bytes => CreateOutcome::Created,
            Ok(Some(_)) => CreateOutcome::AlreadyExists,
            Ok(None) => CreateOutcome::Unknown(
                InternalError {
                    message: format!(
                        "checkpoint file {path} was reported as existing and is gone at read-back"
                    ),
                }
                .into(),
            ),
            Err(e) => CreateOutcome::Unknown(e),
        },
        Err(e) => CreateOutcome::Unknown(e),
    }
}

/// A fault the memory store applies to the next put at a path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutFault {
    /// The file lands (if absent) and the put still fails, as a 5xx after the write.
    LandedThenFailed,
    /// The file does not land and the put fails.
    Lost,
    /// The put fails now; the file lands (if still absent) at [`MemoryCheckpointStore::land_late`].
    Late,
}

#[derive(Debug, Default)]
struct Inner {
    files: BTreeMap<String, Vec<u8>>,
    faults: BTreeMap<String, Vec<PutFault>>,
    late: Vec<(String, Vec<u8>)>,
    failing_deletes: BTreeSet<String>,
}

/// An in-memory [`CheckpointStore`] with faults injected per path, for tests and the simulator.
#[derive(Debug, Default)]
pub struct MemoryCheckpointStore {
    inner: Mutex<Inner>,
}

impl MemoryCheckpointStore {
    /// An empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        // The data stays consistent across a panic: every change is one map operation.
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Applies `fault` to the next put at `path` (faults queued for one path apply in order).
    pub fn inject(&self, path: &str, fault: PutFault) {
        self.lock()
            .faults
            .entry(path.to_owned())
            .or_default()
            .push(fault);
    }

    /// Lands every [`PutFault::Late`] put still pending, each only if its path is still absent.
    pub fn land_late(&self) {
        let mut inner = self.lock();
        for (path, bytes) in std::mem::take(&mut inner.late) {
            inner.files.entry(path).or_insert(bytes);
        }
    }

    /// Makes every delete of `path` fail (the file stays) until [`Self::heal_delete`].
    pub fn fail_delete(&self, path: &str) {
        self.lock().failing_deletes.insert(path.to_owned());
    }

    /// Lets deletes of `path` succeed again.
    pub fn heal_delete(&self, path: &str) {
        self.lock().failing_deletes.remove(path);
    }

    /// The file at `path`, read without a fault.
    #[must_use]
    pub fn get(&self, path: &str) -> Option<Vec<u8>> {
        self.lock().files.get(path).cloned()
    }

    fn put(&self, path: &str, bytes: &[u8]) -> Result<PutOutcome, KrishivError> {
        let mut inner = self.lock();
        let fault = match inner.faults.get_mut(path) {
            Some(queue) if !queue.is_empty() => Some(queue.remove(0)),
            _ => None,
        };
        let failed = |what: &str| -> KrishivError {
            InternalError {
                message: format!("injected {what} put of checkpoint file {path}"),
            }
            .into()
        };
        match fault {
            None => {
                if inner.files.contains_key(path) {
                    return Ok(PutOutcome::Exists);
                }
                inner.files.insert(path.to_owned(), bytes.to_vec());
                Ok(PutOutcome::Written)
            }
            Some(PutFault::LandedThenFailed) => {
                inner
                    .files
                    .entry(path.to_owned())
                    .or_insert_with(|| bytes.to_vec());
                Err(failed("landed-then-failed"))
            }
            Some(PutFault::Lost) => Err(failed("lost")),
            Some(PutFault::Late) => {
                inner.late.push((path.to_owned(), bytes.to_vec()));
                Err(failed("late"))
            }
        }
    }
}

impl CheckpointStore for MemoryCheckpointStore {
    fn put_if_absent<'a>(
        &'a self,
        path: &'a str,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, Result<PutOutcome, KrishivError>> {
        let outcome = self.put(path, bytes);
        Box::pin(async move { outcome })
    }

    fn read<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<Vec<u8>>, KrishivError>> {
        let found = self.get(path);
        Box::pin(async move { Ok(found) })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, KrishivError>> {
        let paths: Vec<String> = self
            .lock()
            .files
            .keys()
            .filter(|p| p.starts_with(prefix))
            .cloned()
            .collect();
        Box::pin(async move { Ok(paths) })
    }

    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<(), KrishivError>> {
        let outcome = {
            let mut inner = self.lock();
            if inner.failing_deletes.contains(path) {
                Err(InternalError {
                    message: format!("injected failed delete of checkpoint file {path}"),
                }
                .into())
            } else {
                inner.files.remove(path);
                Ok(())
            }
        };
        Box::pin(async move { outcome })
    }
}

#[cfg(test)]
#[path = "store/tests.rs"]
mod tests;
