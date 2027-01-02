// SPDX-License-Identifier: Apache-2.0
//! [`StateStore`]: the object store a [`super::SlateDbBackend`] may write to.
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
#[cfg(unix)]
use object_store::{path::Path, prefix::PrefixStore};

use super::load_err;
use super::local_store::LocalStore;
use crate::backend::Result;

/// An object store whose completed writes are durable.
#[derive(Clone)]
pub struct StateStore {
    store: Arc<dyn ObjectStore>,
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
            .map_err(|e| load_err(&format!("directory {}", dir.display()), &e))?
            .with_fsync(true);
        Ok(Self {
            store: Arc::new(LocalStore::new(Arc::new(store))),
        })
    }

    /// The store of the directory `root` in a local directory held open by `store`: no name is resolved outside it,
    /// and no link followed. Every write is fsynced before it completes.
    ///
    /// The backend's root is empty, as for [`Self::local`]. A root of its own would be wrong twice: `SlateDB` escapes
    /// it again when it names a file, so a `#` or `~` in it would send files to another directory, and it records it
    /// in the manifests of clones, so a moved directory could not be opened.
    #[cfg(unix)]
    #[must_use]
    pub fn anchored(store: krishiv_io::BeneathStore, root: Path) -> Self {
        let store = PrefixStore::new(store.with_fsync(true), root);
        Self {
            store: Arc::new(LocalStore::new(Arc::new(store))),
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
        Self { store }
    }

    pub(super) fn into_inner(self) -> Arc<dyn ObjectStore> {
        self.store
    }
}
