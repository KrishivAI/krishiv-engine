// SPDX-License-Identifier: Apache-2.0
//! [`StateFiles`]: every call the shared store makes on the checkpoint's storage. The session hands in the
//! implementation (locally the anchored store of the checkpoint root, which follows no link below it); the store
//! itself never opens a path.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::time::SystemTime;

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_common::error::KrishivError;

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

impl std::error::Error for StoreError {}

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
