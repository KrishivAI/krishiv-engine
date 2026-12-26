// SPDX-License-Identifier: Apache-2.0
//! Storage a declared catalog reads directly: the root of a catalog that is a directory, not a server.
//!
//! In server mode a root must lie under `krishiv.io.local.allowedRoots` or
//! `krishiv.io.objectStore.allowedPrefixes`, the same rule a path in a query follows (ADR 0046 §3a).

use std::fmt;
use std::sync::Arc;

use krishiv_common::config::Config;
use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};
use krishiv_common::secret::OptionValue;
use krishiv_exec::files::{file_display, native_path};
use krishiv_io::{IoScheduler, StoreRegistry};
use krishiv_plan::analyzer::AllowAll;
use object_store::ObjectStore;
use object_store::path::Path;

use crate::access::PathPrefixPolicy;
use crate::catalog_decl::{DeclMode, shown_uri};

/// The stores a runtime's declared catalogs may open: the runtime's settings, HTTP clients and path rules.
pub struct CatalogStores {
    /// Kept for the runtime's life: dropping it ends the store ids it gave out.
    registry: StoreRegistry,
    local: Arc<dyn ObjectStore>,
    /// `None` in embedded mode, where the caller owns the process.
    allowed: Option<PathPrefixPolicy>,
}

impl fmt::Debug for CatalogStores {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CatalogStores")
            .field("allowed", &self.allowed)
            .finish_non_exhaustive()
    }
}

/// A catalog's root, opened. Nothing has been read yet.
#[derive(Debug, Clone)]
pub struct CatalogRoot {
    /// The store.
    pub store: Arc<dyn ObjectStore>,
    /// The root within it.
    pub path: Path,
    /// The root as a URL, safe to print.
    pub display: String,
}

impl CatalogStores {
    /// The stores of a runtime with `config`, whose cloud stores share `io`'s HTTP clients.
    ///
    /// # Errors
    /// In server mode, `KRISHIV_INVALID_CONFIG_VALUE` for an invalid allowed root or prefix.
    pub fn new(
        mode: DeclMode,
        config: &Config,
        io: &Arc<IoScheduler>,
    ) -> Result<Self, KrishivError> {
        let allowed = match mode {
            DeclMode::Server => Some(PathPrefixPolicy::from_config(config, Arc::new(AllowAll))?),
            DeclMode::Embedded => None,
        };
        Ok(Self {
            registry: krishiv_io::query_registry(Arc::new(config.clone()), io),
            local: local_store(mode, config)?,
            allowed,
        })
    }

    /// Opens `uri`, the value of the setting `key`: an absolute local path, a `file:` URI or an object-store URL.
    /// Does not connect.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` naming `key` for a local path that is relative, holds `..` or does not resolve,
    /// for a root outside the server's allowed places, and for any local path of a server off Unix; the store registry's refusals (a scheme this build does
    /// not read, invalid store settings).
    pub fn open(&self, key: &str, uri: &str) -> Result<CatalogRoot, KrishivError> {
        let refused = |reason: &str| {
            KrishivError::from(KrishivInvalidConfigValue {
                value: format!("'{}'", shown_uri(uri)),
                key: format!("\"{key}\""),
                reason: reason.to_owned(),
            })
        };
        let outside = "this place is not under krishiv.io.local.allowedRoots or \
                       krishiv.io.objectStore.allowedPrefixes";
        if !(uri.starts_with('/') || uri.starts_with("file:")) {
            if let Some(allowed) = &self.allowed
                && !allowed.allows(&OptionValue::from_user("path", uri.to_owned()))
            {
                return Err(refused(outside));
            }
            let opened = self.registry.open(uri)?;
            return Ok(CatalogRoot {
                store: opened.store,
                path: opened.key,
                display: opened.display,
            });
        }
        // Off Unix a listing follows directory links, so a purge could delete outside the allowed roots.
        if cfg!(not(unix)) && self.allowed.is_some() {
            return Err(refused("a server opens a local directory only on Unix"));
        }
        let written = native_path(uri);
        // `..` is refused, not folded: across a link the two readings name different directories.
        let plain = !written
            .components()
            .any(|c| c == std::path::Component::ParentDir);
        let parts = plain
            .then(|| crate::access::canonical_parts(&written))
            .flatten()
            .ok_or_else(|| {
                refused("expected an absolute path without `..` that resolves to a directory")
            })?;
        // The resolved path is both what is checked and what is opened.
        if let Some(allowed) = &self.allowed
            && !allowed.allows(&OptionValue::Plain(format!("file:/{}", parts.join("/"))))
        {
            return Err(refused(outside));
        }
        Ok(CatalogRoot {
            store: Arc::clone(&self.local),
            path: krishiv_io::local_object_path(&parts)?,
            display: file_display(&written),
        })
    }
}

/// The local file system. Listings never follow a link out of the allowed roots, which a server always has
/// (none set allows no local path) and an embedded runtime has only when they are set.
#[cfg(unix)]
fn local_store(mode: DeclMode, config: &Config) -> Result<Arc<dyn ObjectStore>, KrishivError> {
    let roots = crate::access::allowed_roots(config)?;
    Ok(Arc::new(if mode == DeclMode::Server || !roots.is_empty() {
        krishiv_io::SettledLocalFileSystem::confined(roots)
    } else {
        krishiv_io::SettledLocalFileSystem::new()
    }))
}

/// The local file system. Listings are not confined here (the confined store walks by device and inode).
#[cfg(not(unix))]
#[expect(
    clippy::unnecessary_wraps,
    reason = "the Unix form reads the allowed roots"
)]
fn local_store(_: DeclMode, _: &Config) -> Result<Arc<dyn ObjectStore>, KrishivError> {
    Ok(Arc::new(krishiv_io::LocalDirsAsMissing::new(
        object_store::local::LocalFileSystem::new(),
    )))
}

#[cfg(all(test, unix))]
mod tests;
