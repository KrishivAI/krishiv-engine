// SPDX-License-Identifier: Apache-2.0
//! [`StateStore`]: the object store a durable backend may write to.
//!
//! A checkpoint is durable only if a completed write survives a power loss. An object service
//! promises that; `object_store`'s local file system does so only with fsync on, which is off by
//! default and cannot be read back from the store. So the backend takes this type and not an
//! `Arc<dyn ObjectStore>`: a directory always gets a store with fsync set here, and any other
//! store must come from the engine's store registry for a remote scheme.

use std::fmt;
use std::path::Path as FsPath;
use std::sync::Arc;

use krishiv_common::error::KrishivUnsupportedFeature;
use krishiv_store::{ObjectScheme, ParsedUrl, StoreRegistry};
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use object_store::path::Path;

use crate::backend::{Causes, Result, load_err};
#[cfg(feature = "slatedb")]
use crate::confined::{Confined, SyncFile};

/// An object store whose completed writes are durable.
#[derive(Clone)]
pub struct StateStore {
    store: Arc<dyn ObjectStore>,
    /// A directory of this machine, where a failed create may not be repeated.
    #[cfg(feature = "native")]
    local: bool,
    /// Where the backend's names start in `store`.
    prefix: Path,
    /// Syncs a file on local disk that another write left, before it is read.
    #[cfg(feature = "slatedb")]
    sync: Option<Arc<dyn SyncFile>>,
}

impl fmt::Debug for StateStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "StateStore({})", self.store)
    }
}

impl StateStore {
    /// The store of an existing local directory. Every write is fsynced before it completes.
    ///
    /// # Errors
    /// `CANNOT_LOAD_STATE_STORE` if the directory does not exist or cannot be opened.
    pub fn local(dir: &FsPath) -> Result<Self> {
        let store = LocalFileSystem::new_with_prefix(dir)
            .map_err(|e| load_err(&format!("state directory {}", dir.display()), &Causes(&e)))?
            .with_fsync(true);
        let store: Arc<dyn ObjectStore> = Arc::new(store);
        #[cfg(feature = "slatedb")]
        let store: Arc<dyn ObjectStore> =
            Arc::new(crate::slate::local_store::LocalStore::new(store));
        Ok(Self {
            store,
            #[cfg(feature = "native")]
            local: true,
            prefix: Path::default(),
            #[cfg(feature = "slatedb")]
            sync: None,
        })
    }

    /// The local directory `dir` of `store`, a store that was opened once at a directory above it and does not
    /// look up that directory by name again. The backend's root is then relative to `dir`.
    ///
    /// The caller promises that a write to `store` is synced, file and directories, before it completes.
    #[must_use]
    pub fn anchored(store: Arc<dyn ObjectStore>, dir: Path) -> Self {
        Self {
            store,
            #[cfg(feature = "native")]
            local: true,
            prefix: dir,
            #[cfg(feature = "slatedb")]
            sync: None,
        }
    }

    /// The same store, which has `sync` make a file durable before its contents are used. A store on local disk
    /// needs it: there a file can be seen before its name is safe from a power loss. `sync` takes the same names
    /// as the store.
    #[cfg(feature = "slatedb")]
    #[must_use]
    pub fn with_synced_reads(self, sync: Arc<dyn SyncFile>) -> Self {
        Self {
            sync: Some(sync),
            ..self
        }
    }

    /// The store of a remote URL, built by `registry`. The backend's root is `url.key`.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a scheme that cannot be written to, and the registry's
    /// error when the store cannot be built.
    pub fn remote(registry: &StoreRegistry, url: &ParsedUrl) -> Result<Self> {
        match url.scheme {
            ObjectScheme::S3 | ObjectScheme::Gcs | ObjectScheme::Azure => Ok(Self {
                store: registry.store(url)?,
                #[cfg(feature = "native")]
                local: false,
                prefix: Path::default(),
                #[cfg(feature = "slatedb")]
                sync: None,
            }),
            ObjectScheme::Http | ObjectScheme::HuggingFace => Err(KrishivUnsupportedFeature {
                feature: format!(
                    "streaming state under {}: the {} scheme is read-only",
                    url.display, url.scheme_text
                ),
            }
            .into()),
            ObjectScheme::Hdfs => Err(KrishivUnsupportedFeature {
                feature: format!(
                    "streaming state under {}: the hdfs scheme cannot hold streaming state",
                    url.display
                ),
            }
            .into()),
        }
    }

    /// Any store, for tests: an in-memory one, or one that injects faults. It makes no promise
    /// about durability.
    #[cfg(any(test, feature = "test-store"))]
    #[must_use]
    pub fn for_tests(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            #[cfg(feature = "native")]
            local: false,
            prefix: Path::default(),
            #[cfg(feature = "slatedb")]
            sync: None,
        }
    }

    /// Whether this is a directory of this machine.
    #[cfg(feature = "native")]
    pub(crate) fn is_local(&self) -> bool {
        self.local
    }

    /// The store, and where the backend's names start in it.
    #[cfg(feature = "native")]
    pub(crate) fn into_parts(self) -> (Arc<dyn ObjectStore>, Path) {
        (self.store, self.prefix)
    }

    /// The store, limited to what lies below `dir`.
    #[cfg(feature = "slatedb")]
    pub(crate) fn confined(self, dir: Path) -> Arc<dyn ObjectStore> {
        let confined = Confined::new(self.store, self.prefix, dir);
        Arc::new(match self.sync {
            Some(sync) => confined.with_synced_reads(sync),
            None => confined,
        })
    }
}
