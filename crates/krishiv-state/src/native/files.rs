// SPDX-License-Identifier: Apache-2.0
//! [`StateFiles`]: every call the shared store makes on the checkpoint's storage. The session hands in the
//! implementation (locally the anchored store of the checkpoint root, which follows no link below it); the store
//! itself never opens a path.

use std::error::Error;
use std::ops::Range;
use std::sync::Arc;
use std::time::SystemTime;
use std::{fmt, io};

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};

use crate::backend::load_err;

/// Why a call on a stored object failed. Damage, an unknown version and a missing object stay apart, because
/// `verify` and the choice of an older checkpoint treat them differently.
#[derive(Debug, Clone)]
pub enum StoreError {
    /// The object is there but its bytes are not what was written.
    Damaged {
        /// Name of the object.
        file: Arc<str>,
        /// What does not fit.
        cause: String,
    },
    /// There is no object of this name.
    Missing {
        /// Name of the object.
        file: Arc<str>,
    },
    /// A create found an object of this name.
    Exists {
        /// Name of the object.
        file: Arc<str>,
    },
    /// The object is intact, but of a version or with a required feature this build does not know.
    Version {
        /// Name of the object.
        file: Arc<str>,
        /// Its format version.
        version: u16,
        /// Its required features.
        features: u32,
    },
    /// Any other failure: the storage, the memory pool, a broken invariant.
    Store(KrishivError),
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Damaged { file, cause } => write!(f, "state file {file} is damaged: {cause}"),
            Self::Missing { file } => write!(f, "state file {file} is missing"),
            Self::Exists { file } => write!(f, "state file {file} exists already"),
            Self::Version {
                file,
                version,
                features,
            } => write!(
                f,
                "state file {file} has format version {version} with required features {features:#x}, which this \
                 build cannot read"
            ),
            Self::Store(e) => e.fmt(f),
        }
    }
}

impl Error for StoreError {}

impl StoreError {
    /// What the storage said about the object `name`. Every [`StateFiles`] over an object store passes its errors
    /// through here: a full disk is named as "no storage space", whatever the system calls it, and a request that
    /// the storage does not know is told apart from one that may succeed later.
    #[must_use]
    pub fn from_storage(name: &str, e: object_store::Error) -> Self {
        let file = Arc::from(name);
        match e {
            object_store::Error::NotFound { .. } => Self::Missing { file },
            object_store::Error::AlreadyExists { .. } => Self::Exists { file },
            e @ (object_store::Error::NotSupported { .. }
            | object_store::Error::NotImplemented { .. }) => {
                let feature = format!("state file {name}: {e}");
                let cause = KrishivUnsupportedFeature { feature }.into();
                Self::Store(load_err(name, &e).with_cause(cause))
            }
            e if no_space(&e) => Self::Store(load_err(
                &format!("no storage space for state file {name}"),
                &e,
            )),
            e => Self::Store(load_err(&format!("state file {name}"), &e)),
        }
    }
}

/// Whether `e` comes from a full disk or a used-up quota.
fn no_space(e: &(dyn Error + 'static)) -> bool {
    std::iter::successors(Some(e), |e| (*e).source()).any(|e| {
        e.downcast_ref::<io::Error>().is_some_and(|e| {
            matches!(
                e.kind(),
                io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
            )
        })
    })
}

impl From<KrishivError> for StoreError {
    fn from(e: KrishivError) -> Self {
        Self::Store(e)
    }
}

/// One object of a listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedFile {
    /// Name relative to the checkpoint root.
    pub name: Arc<str>,
    /// Size in bytes.
    pub size: u64,
}

/// Says of a staging file, by its name and the time of its last change, whether to delete it.
pub type Doomed = Arc<dyn Fn(&str, SystemTime) -> bool + Send + Sync>;

/// One object that is written in parts. Dropped before [`finish`](Self::finish) it leaves nothing that can be read or
/// listed. After an error the object can only be given up.
pub trait Upload: Send {
    /// Appends `chunks` as the next part. All parts but the last have the same size, at least 5 MiB, because some
    /// object services ask for that.
    ///
    /// # Errors
    /// The part was not stored.
    fn part(&mut self, chunks: Vec<Bytes>) -> BoxFuture<'_, Result<(), StoreError>>;

    /// Makes the object visible, as durable as after [`StateFiles::create`].
    ///
    /// # Errors
    /// It is unknown whether the object exists; whoever deletes what nobody uses must look for it.
    fn finish(self: Box<Self>) -> BoxFuture<'static, Result<(), StoreError>>;

    /// Deletes the parts stored so far. A failure is not reported: the parts can never be read.
    fn abort(self: Box<Self>) -> BoxFuture<'static, ()>;
}

/// The storage below one checkpoint root. All names are relative to that root, with `/` between their parts.
///
/// The storage must have exclusive creates, reads that see every finished write, and listings that show every
/// create and delete that ended before the listing began.
pub trait StateFiles: Send + Sync + fmt::Debug {
    /// Creates `name` with `chunks`, one after the other, and never replaces an object. When it resolves the object
    /// survives a power loss: locally the file is synced, and so is every directory above it, up to and including the
    /// anchor.
    ///
    /// An object service may lose the answer to a create that took effect. So its implementation repeats a failed create
    /// and takes an object with these very bytes for its own. A local one does neither: after a failed sync, equal bytes
    /// do not prove that the name survives.
    ///
    /// # Errors
    /// [`StoreError::Exists`] if the name is taken. After any other error the object may exist all the same.
    fn create<'a>(
        &'a self,
        name: &'a str,
        chunks: Vec<Bytes>,
    ) -> BoxFuture<'a, Result<(), StoreError>>;

    /// Starts to write `name` in parts, for an object too large to hold in memory. Nobody can see the object before
    /// [`Upload::finish`]. Unlike [`create`](Self::create) this may replace an object of the same name, so the name
    /// must be one that was never used.
    ///
    /// A failed part or `finish` is not repeated here: the client of an object service has done that by then. The
    /// seal fails, and the query goes on from its last checkpoint.
    ///
    /// # Errors
    /// The storage refused it.
    fn upload<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Box<dyn Upload>, StoreError>>;

    /// The bytes `range` of `name`: all of them, or an error.
    ///
    /// # Errors
    /// [`StoreError::Missing`] without such an object, [`StoreError::Damaged`] if it ends before `range` does.
    fn read<'a>(
        &'a self,
        name: &'a str,
        range: Range<u64>,
    ) -> BoxFuture<'a, Result<Bytes, StoreError>>;

    /// The size of `name` in bytes.
    ///
    /// # Errors
    /// [`StoreError::Missing`] without such an object.
    fn size<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<u64, StoreError>>;

    /// Every object below the directory `dir`, at any depth and in no order. Staging files of unfinished creates
    /// are left out. A directory that does not exist is empty.
    fn list<'a>(&'a self, dir: &'a str) -> BoxStream<'a, Result<ListedFile, StoreError>>;

    /// Deletes `name`; an object that is gone already is no error.
    fn delete<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<(), StoreError>>;

    /// Makes the names in the existing directory `dir` durable, and its own name up to the anchor. Object services
    /// have nothing to do.
    fn sync_dir<'a>(&'a self, dir: &'a str) -> BoxFuture<'a, Result<(), StoreError>>;

    /// Deletes the staging files below `dir` that a killed process left and `doomed` picks. Object services have
    /// none.
    fn sweep_staging<'a>(
        &'a self,
        dir: &'a str,
        doomed: Doomed,
    ) -> BoxFuture<'a, Result<(), StoreError>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_disk_is_named_whatever_the_system_calls_it() {
        let mut errors = vec![
            (io::Error::from(io::ErrorKind::StorageFull), true),
            (io::Error::from(io::ErrorKind::QuotaExceeded), true),
            (io::Error::from(io::ErrorKind::InvalidData), false),
        ];
        // ENOSPC, EDQUOT and EIO: their numbers differ between systems.
        if cfg!(target_os = "linux") {
            let coded = [(28, true), (122, true), (5, false)];
            errors.extend(coded.map(|(code, full)| (io::Error::from_raw_os_error(code), full)));
        }
        for (e, full) in errors {
            let e = object_store::Error::Generic {
                store: "LocalFileSystem",
                source: Box::new(e),
            };
            let StoreError::Store(e) = StoreError::from_storage("g1/f/7", e) else {
                panic!("another kind of error");
            };
            let causes: Vec<_> = e.causes().map(ToString::to_string).collect();
            let named =
                (causes.iter()).any(|c| c.contains("no storage space") && c.contains("g1/f/7"));
            assert_eq!(named, full, "{causes:?}");
        }
    }
}
