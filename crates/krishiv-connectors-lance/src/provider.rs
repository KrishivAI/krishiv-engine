// SPDX-License-Identifier: Apache-2.0
//! The stores Lance opens: ours, for every scheme.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_io::{IoContext, StoreId, StoreRegistry, register_with_options};
use lance_core::cache::LanceCache;
use lance_io::object_store::{
    ObjectStore, ObjectStoreParams, ObjectStoreProvider, ObjectStoreRegistry,
};
use lance_table_runtime::session::{TableSession, UnregisteredExternalBlobPolicy};
use url::Url;

use crate::places::{ElsewhereCheck, Places};
use crate::store::IoStore;

/// The schemes a Lance table, or a file it refers to, may use. Any other is refused by Lance's
/// registry, which holds only these.
const SCHEMES: [&str; 7] = ["file", "s3", "s3a", "gs", "az", "abfs", "abfss"];

/// The location Lance is told for every store. Lance writes a `file` location itself, past the
/// store it was given, so local tables need another; this one is known to Lance and has no such
/// shortcut.
const LOCATION: &str = "file-object-store:///";

/// Requests Lance runs at once on one store. The I/O scheduler paces them; this only bounds how
/// many wait there.
const IO_PARALLELISM: usize = 64;

/// Opens Lance's stores over one query's [`IoContext`].
///
/// One per query: it holds the query's credentials and counters.
struct StoreProvider {
    ctx: IoContext,
    registry: Arc<StoreRegistry>,
    options: BTreeMap<String, OptionValue>,
    /// The table's folder.
    root: Url,
    elsewhere: ElsewhereCheck,
}

impl StoreProvider {
    /// The registered store `url` is in.
    fn store_id(&self, url: &Url) -> Result<StoreId, KrishivError> {
        if url.scheme() == "file" {
            // The session registers it. It limits listings only; `Places` checks each path and its links.
            return Ok(StoreId::new("file"));
        }
        let (id, _, _) = register_with_options(
            self.ctx.scheduler(),
            &self.registry,
            url.as_str(),
            &self.options,
        )?;
        Ok(id)
    }

    /// Refuses `url` if it is in another store than the table and the session does not allow it:
    /// that store would be set up, with the table's options, only because a manifest names it.
    /// `Places` checks each file later, and every local one.
    fn check_store(&self, url: &Url) -> lance_core::Result<()> {
        if url.scheme() == "file" || same_store(url, &self.root) {
            return Ok(());
        }
        let place = self.extract_path(url)?;
        let places = Places::new(url, None, Arc::clone(&self.elsewhere));
        places
            .check(self.ctx.principal(), &place, false)
            .map_err(external)
    }

    /// What Lance names the store by in the cache keys that hold one: the store and whoever reads
    /// it. Not every store id names the principal, so this does.
    fn cache_prefix(&self, id: &StoreId) -> String {
        format!("{}:{}", id.key(), self.ctx.principal().id())
    }

    /// What the table may use in the store `id`, which `url` is in.
    fn places(&self, url: &Url, id: &StoreId) -> lance_core::Result<Places> {
        let holds_root = self.store_id(&self.root).map_err(external)? == *id;
        let root = holds_root.then(|| self.extract_path(&self.root));
        Ok(Places::new(
            url,
            root.transpose()?,
            Arc::clone(&self.elsewhere),
        ))
    }
}

impl fmt::Debug for StoreProvider {
    /// Names no option: they can hold credentials.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoreProvider").finish_non_exhaustive()
    }
}

#[async_trait]
impl ObjectStoreProvider for StoreProvider {
    async fn new_store(
        &self,
        base_path: Url,
        params: &ObjectStoreParams,
    ) -> lance_core::Result<ObjectStore> {
        self.check_store(&base_path)?;
        let id = self.store_id(&base_path).map_err(external)?;
        let location = Url::parse(LOCATION).map_err(external)?;
        let prefix = self.cache_prefix(&id);
        let places = self.places(&base_path, &id)?;
        let mut store = ObjectStore::try_new(
            Arc::new(IoStore::new(self.ctx.clone(), id, places)),
            location,
            params.block_size,
            None,
            // The upload sizes its own parts.
            false,
            false,
            IO_PARALLELISM,
            // The I/O scheduler retries.
            0,
            None,
        )?;
        store.store_prefix = prefix;
        Ok(store)
    }

    fn calculate_object_store_prefix(
        &self,
        url: &Url,
        _storage_options: Option<&HashMap<String, String>>,
    ) -> lance_core::Result<String> {
        self.check_store(url)?;
        let id = self.store_id(url).map_err(external)?;
        Ok(self.cache_prefix(&id))
    }
}

/// Lance's metadata and index caches. They outlive a query and may be shared by every
/// session of a process: an entry is found only by the principal that stored it, through the same
/// store (see [`LanceSession::new`]). Each has a fixed limit in bytes.
#[derive(Clone)]
pub struct LanceCaches {
    index: LanceCache,
    metadata: LanceCache,
}

impl LanceCaches {
    /// Caches of at most `index_bytes` and `metadata_bytes`.
    #[must_use]
    pub fn with_capacity(index_bytes: usize, metadata_bytes: usize) -> Self {
        Self {
            index: LanceCache::with_capacity(index_bytes),
            metadata: LanceCache::with_capacity(metadata_bytes),
        }
    }
}

impl fmt::Debug for LanceCaches {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LanceCaches").finish_non_exhaustive()
    }
}

/// What Lance needs to open tables for one query. It holds the query's credentials and counters,
/// so it must not outlive the query.
pub struct LanceSession {
    pub(crate) inner: Arc<TableSession>,
}

impl LanceSession {
    /// A session that resolves URLs with `registry` (credentials, egress policy) and the table's
    /// `options`, and sends every request through `ctx`.
    ///
    /// The session is for the one table in the folder `root`, which the caller has checked. Any
    /// other place the table's metadata names is used only if `elsewhere` allows it.
    ///
    /// # Errors
    /// When `registry` refuses the store of `root`.
    pub fn new(
        ctx: IoContext,
        registry: Arc<StoreRegistry>,
        options: BTreeMap<String, OptionValue>,
        root: Url,
        elsewhere: ElsewhereCheck,
        caches: &LanceCaches,
    ) -> Result<Self, KrishivError> {
        let provider = StoreProvider {
            ctx,
            registry,
            options,
            root,
            elsewhere,
        };
        // A cached entry is served without asking the store, and most of Lance's keys (a file's
        // footer, say) hold only the table's URL. So the store and the principal go before every
        // key.
        let store = provider.store_id(&provider.root)?;
        let principal = provider.ctx.principal().id();
        let own = |cache: &LanceCache| {
            cache
                .with_key_prefix(store.key())
                .with_key_prefix(&principal)
        };
        let (index, metadata) = (own(&caches.index), own(&caches.metadata));

        let provider: Arc<dyn ObjectStoreProvider> = Arc::new(provider);
        let stores = ObjectStoreRegistry::empty();
        for scheme in SCHEMES {
            stores.insert(scheme, Arc::clone(&provider));
        }
        let session = TableSession::with_caches(index, metadata, Arc::new(stores))
            .with_unregistered_external_blob_policy(UnregisteredExternalBlobPolicy::Deny);
        Ok(Self {
            inner: Arc::new(session),
        })
    }
}

impl fmt::Debug for LanceSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LanceSession").finish_non_exhaustive()
    }
}

/// Whether two URLs name the same bucket or container the same way (`s3a` is `s3`).
fn same_store(a: &Url, b: &Url) -> bool {
    fn store(url: &Url) -> (&str, &str, Option<&str>, Option<u16>) {
        let scheme = match url.scheme() {
            "s3a" => "s3",
            scheme => scheme,
        };
        (scheme, url.username(), url.host_str(), url.port())
    }
    store(a) == store(b)
}

fn external<E: std::error::Error + Send + Sync + 'static>(error: E) -> lance_core::Error {
    lance_core::Error::io_source(Box::new(error))
}

#[cfg(test)]
mod tests {
    use krishiv_common::config::Config;
    use krishiv_common::principal::{Principal, PrincipalKind};
    use krishiv_io::{IoConfig, IoScheduler};

    use super::*;

    /// The registry's default store ids do not name the principal, so the prefix has to.
    #[test]
    fn the_cache_prefix_of_every_store_names_the_principal() {
        let sched = Arc::new(IoScheduler::new(IoConfig::default()));
        let registry = Arc::new(StoreRegistry::new(Arc::new(Config::default())));
        let prefix = |name: &str, store: &str| {
            let principal = Arc::new(Principal::new(name, PrincipalKind::User));
            let provider = StoreProvider {
                ctx: sched.context().with_principal(principal),
                registry: Arc::clone(&registry),
                options: BTreeMap::new(),
                root: "file:///t".parse().unwrap(),
                elsewhere: Arc::new(|_, _| false),
            };
            provider.cache_prefix(&StoreId::new(store))
        };
        for store in ["file", "s3://b"] {
            assert_ne!(prefix("ada", store), prefix("bo", store), "{store}");
            assert_eq!(prefix("ada", store), prefix("ada", store), "{store}");
        }
        assert_ne!(prefix("ada", "file"), prefix("ada", "s3://b"));
    }

    #[test]
    fn another_store_is_asked_about_before_it_is_set_up() {
        let sched = Arc::new(IoScheduler::new(IoConfig::default()));
        let provider = StoreProvider {
            ctx: sched.context(),
            registry: Arc::new(StoreRegistry::new(Arc::new(Config::default()))),
            options: BTreeMap::new(),
            root: "s3://b/t".parse().unwrap(),
            elsewhere: Arc::new(|place, _| place == "s3://shared/x"),
        };
        for (url, allowed) in [
            ("s3://b/t/data/1.lance", true),
            // The same bucket: each file in it is checked later.
            ("s3a://b/u", true),
            ("s3://shared/x", true),
            ("s3://shared/y", false),
            ("s3://other/t", false),
            ("abfss://b@acc.dfs.core.windows.net/t", false),
        ] {
            let url: Url = url.parse().unwrap();
            assert_eq!(provider.check_store(&url).is_ok(), allowed, "{url}");
            if !allowed {
                let prefix = provider.calculate_object_store_prefix(&url, None);
                let shown = prefix.unwrap_err().to_string();
                assert!(shown.contains("PATH `"), "{shown}");
            }
        }
    }
}
