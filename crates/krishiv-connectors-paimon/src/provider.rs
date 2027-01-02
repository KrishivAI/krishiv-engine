// SPDX-License-Identifier: Apache-2.0
//! [`PaimonFiles`]: the files of one query's Paimon tables, for the Paimon library.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_io::{IoConfig, IoContext, IoScheduler, StoreId, StoreRegistry};
use object_store::ObjectStore;
use object_store::path::Path;
use opendal_core::Operator;
use paimon::io::{FileIO, FileIOProvider};
use url::Url;

use crate::error::{from_paimon, internal};
use crate::places::{ElsewhereCheck, Places};
use crate::store::{PaimonStore, object_path};

/// The schemes of `krishiv-io`'s stores. Any other is refused, never given to the library.
const SCHEMES: [&str; 7] = ["file", "s3", "s3a", "gs", "az", "abfs", "abfss"];

/// The files of one warehouse or table, for one query: it holds the query's [`IoContext`] and must
/// not outlive the query.
#[derive(Clone)]
pub struct PaimonFiles {
    inner: Arc<Inner>,
}

struct Inner {
    ctx: IoContext,
    stores_of: StoresOf,
    root: String,
    elsewhere: ElsewhereCheck,
    /// One operator per store for the whole query: the library compares them.
    stores: Mutex<HashMap<String, (PaimonStore, Operator)>>,
}

/// Where the stores of the files come from.
enum StoresOf {
    /// The query's registry opens each one with the table's options.
    Registry {
        registry: Arc<StoreRegistry>,
        /// Can hold credentials: never printed.
        options: BTreeMap<String, OptionValue>,
    },
    /// The one store of a declared catalog, by its origin: no other is opened.
    Opened { origin: String, id: StoreId },
}

impl fmt::Debug for PaimonFiles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PaimonFiles").finish_non_exhaustive()
    }
}

/// A path as the library writes it: plain text, where `%` and `#` are letters like any other.
#[derive(Debug, PartialEq, Eq)]
struct Location<'a> {
    scheme: &'a str,
    authority: &'a str,
    /// The unchanged end of the text, without the slash before it.
    key: &'a str,
}

impl<'a> Location<'a> {
    fn parse(text: &'a str) -> Option<Self> {
        let local = |path: &'a str| {
            Some(Self {
                scheme: "file",
                authority: "",
                key: path.strip_prefix('/')?,
            })
        };
        if text.starts_with('/') {
            return local(text);
        }
        let (scheme, rest) = text.split_once(':')?;
        if scheme == "file" {
            return match rest.strip_prefix("//") {
                Some(path) => local(path),
                None => local(rest),
            };
        }
        let (authority, key) = match rest.strip_prefix("//")?.split_once('/') {
            Some(split) => split,
            None => (rest.strip_prefix("//")?, ""),
        };
        (SCHEMES.contains(&scheme) && !authority.is_empty()).then_some(Self {
            scheme,
            authority,
            key,
        })
    }

    /// The root of the store, as a URL.
    fn origin(&self) -> String {
        format!("{}://{}/", self.scheme, self.authority)
    }
}

impl PaimonFiles {
    /// The files at and below `root`, a warehouse or table folder. A path outside it is served
    /// only when `elsewhere` allows it.
    #[must_use]
    pub fn new(
        ctx: IoContext,
        registry: Arc<StoreRegistry>,
        options: BTreeMap<String, OptionValue>,
        root: impl Into<String>,
        elsewhere: ElsewhereCheck,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                ctx,
                stores_of: StoresOf::Registry { registry, options },
                root: root.into(),
                elsewhere,
                stores: Mutex::default(),
            }),
        }
    }

    /// The files at and below `root` in a `store` that is open already, where `root` is the folder
    /// `path`. No other store and no path outside the folder is served.
    ///
    /// `None` when `root` is not the plain text of `path`: Paimon's paths are never decoded, so a
    /// root with `%20` in it would name another folder than the store's.
    pub fn opened(
        store: Arc<dyn ObjectStore>,
        path: &Path,
        root: impl Into<String>,
    ) -> Option<Self> {
        let root = root.into();
        let location = Location::parse(&root)?;
        if object_path(location.key).ok()? != *path {
            return None;
        }
        let origin = location.origin();
        let id = StoreId::new(if location.scheme == "file" {
            "file"
        } else {
            origin.as_str()
        });
        let sched = IoScheduler::new(IoConfig::default());
        sched.register_store(id.clone(), store);
        Some(Self {
            inner: Arc::new(Inner {
                ctx: sched.context(),
                stores_of: StoresOf::Opened { origin, id },
                root,
                elsewhere: Arc::new(|_: &str, _| false),
                stores: Mutex::default(),
            }),
        })
    }

    /// The folder these files lie in, as it was given.
    pub(crate) fn root(&self) -> &str {
        &self.inner.root
    }

    /// The library's file access over these files.
    pub(crate) fn file_io(&self) -> Result<FileIO, KrishivError> {
        // The library's HTTP clients take the process's TLS provider and panic without one.
        // An error means that one is installed already.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let built = FileIO::from_path(&self.inner.root)
            .and_then(|io| io.with_provider(Arc::new(self.clone())).build());
        built.map_err(|e| from_paimon(&e, &self.inner.root))
    }

    /// Where the file `path` is, for the engine's own readers. Asks first, as the library's reads
    /// do, whether the query may read it.
    pub(crate) fn file(&self, path: &str) -> Result<(IoContext, StoreId, Path), KrishivError> {
        let found = Location::parse(path)
            .ok_or_else(not_a_path)
            .and_then(|location| {
                let key = object_path(location.key).map_err(io_error)?;
                Ok((self.store(&location, false)?.0, key))
            });
        let (store, key) = found.map_err(|e| from_paimon(&e, &self.inner.root))?;
        let (io, id) = store.readable(&key)?;
        Ok((io, id, key))
    }

    /// The store of `location`; `write` names the privilege of a refusal.
    fn store(
        &self,
        location: &Location<'_>,
        write: bool,
    ) -> paimon::Result<(PaimonStore, Operator)> {
        let origin = location.origin();
        let mut stores = self
            .inner
            .stores
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(found) = stores.get(&origin) {
            return Ok(found.clone());
        }
        let url = Url::parse(&origin).map_err(|_| not_a_path())?;
        // A store that is not the root's is set up only for a path the session allows: setting
        // one up uses the query's store options.
        if let Some(root) = Location::parse(&self.inner.root)
            && matches!(self.inner.stores_of, StoresOf::Registry { .. })
            && location.scheme != "file"
            && !same_store(&root, location)
        {
            let key = object_path(location.key).map_err(io_error)?;
            // Setting a store up needs either right: every request asks for its own.
            let places = Places::new(&url, None, Arc::clone(&self.inner.elsewhere));
            let principal = self.inner.ctx.principal();
            places
                .check(principal, &key, false)
                .or_else(|read| {
                    let written = places.check(principal, &key, true);
                    written.map_err(|e| if write { e } else { read })
                })
                .map_err(refused)?;
        }
        let id = self.store_id(location.scheme, &origin).map_err(refused)?;
        // The root's folder counts only in the root's own store.
        let root = match Location::parse(&self.inner.root) {
            Some(root)
                if self
                    .store_id(root.scheme, &root.origin())
                    .map_err(refused)?
                    == id =>
            {
                Some(object_path(root.key).map_err(io_error)?)
            }
            _ => None,
        };
        let places = Places::new(&url, root, Arc::clone(&self.inner.elsewhere));
        let store = PaimonStore::new(self.inner.ctx.clone(), id, places);
        let operator = store.clone().operator().map_err(io_error)?;
        stores.insert(origin, (store.clone(), operator.clone()));
        Ok((store, operator))
    }

    fn store_id(&self, scheme: &str, origin: &str) -> Result<StoreId, KrishivError> {
        let (registry, options) = match &self.inner.stores_of {
            StoresOf::Opened { origin: opened, id } if opened == origin => return Ok(id.clone()),
            StoresOf::Opened { .. } => {
                return Err(internal("a Paimon path outside the store of its catalog"));
            }
            StoresOf::Registry { registry, options } => (registry, options),
        };
        if scheme == "file" {
            // The session registers it; `Places` checks each path.
            return Ok(StoreId::new("file"));
        }
        let sched = self.inner.ctx.scheduler();
        krishiv_io::register_with_options(sched, registry, origin, options).map(|(id, _, _)| id)
    }
}

#[async_trait]
impl FileIOProvider for PaimonFiles {
    async fn create(&self, path: &str) -> paimon::Result<(Operator, String)> {
        let location = Location::parse(path).ok_or_else(not_a_path)?;
        let (_, operator) = self.store(&location, false)?;
        Ok((operator, location.key.to_owned()))
    }

    async fn write_atomic_if_not_exists(
        &self,
        path: &str,
        bytes: Bytes,
    ) -> paimon::Result<Option<bool>> {
        let location = Location::parse(path).ok_or_else(not_a_path)?;
        let (store, _) = self.store(&location, true)?;
        let object = object_path(location.key).map_err(io_error)?;
        store.put_if_absent(&object, bytes).await.map_err(io_error)
    }
}

/// The error of a path no store of ours serves. It leaves the path out: a location can hold a
/// credential.
fn not_a_path() -> paimon::Error {
    paimon::Error::IoUnsupported {
        message: "a Paimon file is not in a store this engine reads".to_owned(),
    }
}

/// Whether two locations name one store: `s3`, `s3a` and `s3n` are one scheme.
fn same_store(a: &Location<'_>, b: &Location<'_>) -> bool {
    let family = |scheme: &str| match scheme {
        "s3a" | "s3n" => "s3".to_owned(),
        other => other.to_owned(),
    };
    family(a.scheme) == family(b.scheme) && a.authority == b.authority
}

fn refused(error: KrishivError) -> paimon::Error {
    paimon::Error::UnexpectedError {
        message: error.to_string(),
        source: Some(Box::new(error)),
    }
}

fn io_error(error: opendal_core::Error) -> paimon::Error {
    paimon::Error::IoUnexpected {
        message: error.message().to_owned(),
        source: Box::new(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn another_store_is_not_set_up_for_a_path_that_is_refused() {
        let sched = IoScheduler::new(IoConfig::default());
        let config = Arc::new(krishiv_common::config::Config::new());
        let registry = Arc::new(krishiv_io::query_registry(config, &sched));
        let files = PaimonFiles::new(
            sched.context(),
            registry,
            BTreeMap::new(),
            "s3://b/wh",
            Arc::new(|_: &str, _| false),
        );
        let error = futures::executor::block_on(files.create("s3://other/x")).unwrap_err();
        assert!(
            error.to_string().contains("INSUFFICIENT_PERMISSIONS"),
            "{error}"
        );
        // A principal that may only write there sets the store up too.
        let registry = Arc::new(krishiv_io::query_registry(
            Arc::new(krishiv_common::config::Config::new()),
            &sched,
        ));
        let writer = PaimonFiles::new(
            sched.context(),
            registry,
            BTreeMap::new(),
            "s3://b/wh",
            Arc::new(|_: &str, write| write),
        );
        // The build may have no cloud store; only the access decision is asked about here.
        if let Err(error) = futures::executor::block_on(writer.create("s3://other/x")) {
            assert!(
                !error.to_string().contains("INSUFFICIENT_PERMISSIONS"),
                "{error}"
            );
        }
    }

    #[test]
    fn a_path_is_split_as_text() {
        for (text, expected) in [
            ("/a/b", Some(("file", "", "a/b"))),
            ("file:/a/b", Some(("file", "", "a/b"))),
            ("file:///a/50%25 #1", Some(("file", "", "a/50%25 #1"))),
            ("s3://b/t/x=1%2F2", Some(("s3", "b", "t/x=1%2F2"))),
            ("s3://b", Some(("s3", "b", ""))),
            ("abfss://c@a.net/t", Some(("abfss", "c@a.net", "t"))),
            ("file://host/a", None),
            ("s3:///t", None),
            ("oss://b/t", None),
            ("a/b", None),
        ] {
            let got = Location::parse(text).map(|l| (l.scheme, l.authority, l.key));
            assert_eq!(got, expected, "{text}");
        }
    }
}
