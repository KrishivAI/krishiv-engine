// SPDX-License-Identifier: Apache-2.0
//! [`ScopedStores`]: what a declared catalog's table with credentials of its own is read through.

use std::fmt;
use std::sync::Arc;

use krishiv_common::config::Config;
use krishiv_exec::files::PathLocator;

/// What a table read with credentials of its own (vended) builds its stores from: the query's
/// configuration and the runtime's I/O scheduler. It holds no credential.
#[derive(Clone)]
pub struct ScopedStores {
    config: Arc<Config>,
    sched: Arc<krishiv_io::IoScheduler>,
    cwd: String,
    /// Whether these stores may open `hdfs://` (see [`Self::with_local_hdfs`]).
    #[cfg(feature = "hdfs")]
    local_hdfs: bool,
}

impl fmt::Debug for ScopedStores {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScopedStores").finish_non_exhaustive()
    }
}

impl ScopedStores {
    /// The stores of one query: `config` its snapshot, `sched` the runtime's scheduler, `cwd` where relative local
    /// paths resolve.
    #[must_use]
    pub fn new(
        config: Arc<Config>,
        sched: Arc<krishiv_io::IoScheduler>,
        cwd: impl Into<String>,
    ) -> Self {
        Self {
            config,
            sched,
            cwd: cwd.into(),
            #[cfg(feature = "hdfs")]
            local_hdfs: false,
        }
    }

    /// Lets these stores open `hdfs://`: only for an embedded runtime, as
    /// `krishiv_store::StoreRegistry::with_local_hdfs` says (ADR 0080).
    #[cfg(feature = "hdfs")]
    #[must_use]
    pub fn with_local_hdfs(mut self) -> Self {
        self.local_hdfs = true;
        self
    }

    /// A path locator whose stores under each scope of `sources` sign with that scope's source, registered under
    /// `cache_scope`, and connect through the runtime's (egress policy) HTTP clients. A location outside every scope
    /// would use the query's static store configuration, so the caller refuses those before it locates them. The
    /// scoped stores are unregistered when the locator is dropped.
    #[must_use]
    pub fn paths(
        &self,
        cache_scope: krishiv_io::CacheScope,
        sources: Vec<(
            krishiv_io::CredentialScope,
            Arc<dyn krishiv_io::CredentialSource>,
        )>,
    ) -> Arc<dyn PathLocator> {
        self.scoped_paths(cache_scope, |mut registry| {
            for (scope, source) in sources {
                registry = registry.with_source(scope, source);
            }
            registry
        })
    }

    /// [`paths`](Self::paths) with the scopes `configure` registers, for one that does not sign
    /// with a credential source.
    #[must_use]
    pub fn scoped_paths(
        &self,
        cache_scope: krishiv_io::CacheScope,
        configure: impl FnOnce(krishiv_io::StoreRegistry) -> krishiv_io::StoreRegistry,
    ) -> Arc<dyn PathLocator> {
        let registry = krishiv_io::query_registry(Arc::clone(&self.config), &self.sched)
            .with_cache_scope(cache_scope);
        #[cfg(feature = "hdfs")]
        let registry = if self.local_hdfs {
            registry.with_local_hdfs()
        } else {
            registry
        };
        let registry = configure(registry);
        Arc::new(krishiv_exec::files::ObjectPaths::new(
            krishiv_io::StoreId::new(crate::session::LOCAL_STORE),
            self.cwd.clone(),
            Arc::clone(&self.sched),
            Arc::new(registry),
        ))
    }
}
