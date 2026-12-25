// SPDX-License-Identifier: Apache-2.0
//! [`CatalogDeps`]: what a catalog factory builds a catalog with, and how a runtime's configuration sets it.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use krishiv_common::config::{
    CATALOG_DELEGATION_MAX_DISTINCT_EXCHANGES_PER_MINUTE,
    CATALOG_DELEGATION_MAX_EXCHANGES_PER_MINUTE, CATALOG_MAX_METADATA_BYTES,
    CATALOG_REQUEST_TIMEOUT, Config, ConfigValue, ICEBERG_PATH_TABLES_WRITES,
};
use krishiv_io::egress::EgressPolicy;

use crate::catalog_decl::DeclMode;

/// What a factory builds a catalog with: the mode, the runtime's egress policy (a catalog's
/// clients scope it to its declared hosts, `CatalogDecl::declared_hosts`), the admin's egress
/// proxy and the catalog client limits (`krishiv.catalog.requestTimeout`,
/// `krishiv.catalog.maxMetadataBytes`). `Debug` never shows the proxy URL.
#[derive(Clone)]
#[non_exhaustive]
pub struct CatalogDeps {
    /// Server or embedded.
    pub mode: DeclMode,
    /// The runtime's egress policy.
    pub egress: Arc<EgressPolicy>,
    /// `krishiv.io.egress.proxy`, when the admin set one.
    pub proxy: Option<String>,
    /// The longest one catalog call may take.
    pub request_timeout: Duration,
    /// The largest response a catalog call may read.
    pub max_response_bytes: u64,
    /// `krishiv.catalog.delegation.maxExchangesPerMinute`.
    pub max_exchanges_per_minute: usize,
    /// `krishiv.catalog.delegation.maxDistinctExchangesPerMinute`.
    pub max_distinct_exchanges_per_minute: usize,
    /// In server mode, `krishiv.io.local.allowedRoots`, canonical: the local directories under
    /// which a declared catalog with `storage = allowed-prefixes` may name `file://` locations.
    /// Empty in embedded mode, when unset, or when a root is invalid (the runtime refuses that
    /// at startup): a remote catalog's `file://` location is then refused.
    pub local_roots: Vec<std::path::PathBuf>,
    /// `krishiv.iceberg.pathTables.writes`: whether a table opened by its path may be written.
    pub iceberg_path_writes: bool,
}

impl fmt::Debug for CatalogDeps {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CatalogDeps")
            .field("mode", &self.mode)
            .field("egress_enforced", &self.egress.enforced())
            .field("proxy", &self.proxy.is_some())
            .field("request_timeout", &self.request_timeout)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("max_exchanges_per_minute", &self.max_exchanges_per_minute)
            .field(
                "max_distinct_exchanges_per_minute",
                &self.max_distinct_exchanges_per_minute,
            )
            .field("local_roots", &self.local_roots.len())
            .field("iceberg_path_writes", &self.iceberg_path_writes)
            .finish()
    }
}

impl CatalogDeps {
    /// Dependencies with the default limits (30 s, 256 MiB, 60 and 20 exchanges a minute) and no
    /// proxy.
    #[must_use]
    pub fn new(mode: DeclMode, egress: Arc<EgressPolicy>) -> Self {
        Self {
            mode,
            egress,
            proxy: None,
            request_timeout: Duration::from_secs(30),
            max_response_bytes: 256 << 20,
            max_exchanges_per_minute: 60,
            max_distinct_exchanges_per_minute: 20,
            local_roots: Vec::new(),
            iceberg_path_writes: false,
        }
    }

    /// The same with writes of tables opened by their path allowed or not
    /// ([`Self::iceberg_path_writes`]).
    #[must_use]
    pub fn with_iceberg_path_writes(mut self, allowed: bool) -> Self {
        self.iceberg_path_writes = allowed;
        self
    }

    /// The same with `roots` as the server's canonical local roots ([`Self::local_roots`]).
    #[must_use]
    pub fn with_local_roots(mut self, roots: Vec<std::path::PathBuf>) -> Self {
        self.local_roots = roots;
        self
    }

    /// The same with the admin's egress proxy.
    #[must_use]
    pub fn with_proxy(mut self, proxy: Option<String>) -> Self {
        self.proxy = proxy;
        self
    }

    /// The dependencies of a runtime with `config` and `egress`.
    pub(super) fn of(mode: DeclMode, egress: &Arc<EgressPolicy>, config: &Config) -> Self {
        let mut deps =
            Self::new(mode, Arc::clone(egress)).with_proxy(crate::egress::egress_proxy(config));
        if let Some(t) = config
            .get(&CATALOG_REQUEST_TIMEOUT)
            .and_then(ConfigValue::as_duration)
        {
            deps.request_timeout = t;
        }
        if let Some(n) = config
            .get(&CATALOG_MAX_METADATA_BYTES)
            .and_then(ConfigValue::as_size)
        {
            deps.max_response_bytes = n;
        }
        let count = |entry| {
            config
                .get(entry)
                .and_then(ConfigValue::as_int)
                .and_then(|n| usize::try_from(n).ok())
        };
        if let Some(n) = count(&CATALOG_DELEGATION_MAX_EXCHANGES_PER_MINUTE) {
            deps.max_exchanges_per_minute = n;
        }
        if let Some(n) = count(&CATALOG_DELEGATION_MAX_DISTINCT_EXCHANGES_PER_MINUTE) {
            deps.max_distinct_exchanges_per_minute = n;
        }
        deps.iceberg_path_writes = config
            .get(&ICEBERG_PATH_TABLES_WRITES)
            .and_then(ConfigValue::as_bool)
            .unwrap_or(false);
        if mode == DeclMode::Server {
            // An invalid root fails the runtime's start (`allowed_roots` there); here it only
            // keeps the list empty, which refuses every `file://` location.
            deps.local_roots = crate::access::allowed_roots(config).unwrap_or_default();
        }
        deps
    }
}
