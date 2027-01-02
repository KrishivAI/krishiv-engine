// SPDX-License-Identifier: Apache-2.0
//! The inputs a catalog procedure reads and writes tables through (`CALL`), and the session's
//! working directory and scoped store registry.

use std::sync::Arc;

use krishiv_common::config::Config;
use krishiv_exec::files::ObjectPaths;
use krishiv_io::StoreRegistry;

use super::{LOCAL_STORE, Session, StoreId};

impl Session {
    /// The directory relative paths are resolved from.
    pub(crate) fn cwd(&self) -> &str {
        &self.state.cwd
    }

    /// A store registry reading with this session's credential scope (E15).
    pub(crate) fn scoped_stores(&self, config: &Arc<Config>) -> Arc<StoreRegistry> {
        Arc::new(
            self.state
                .runtime
                .query_stores(Arc::clone(config))
                .with_cache_scope(self.credential_scope()),
        )
    }

    /// What a catalog's procedure reads and writes tables through: the query's I/O, its path
    /// placement and its configuration snapshot (`CALL`, design P3-T027 PR-36e §3).
    pub(crate) fn procedure_inputs(&self) -> crate::catalog_registry::ScanInputs {
        let (config, _) = self.state.conf.query_snapshot();
        let stores = self.scoped_stores(&config);
        let io = self.scoped_io();
        let paths: Arc<dyn krishiv_exec::files::PathLocator> = Arc::new(ObjectPaths::new(
            StoreId::new(LOCAL_STORE),
            self.state.cwd.clone(),
            Arc::clone(&self.state.io),
            stores,
        ));
        let declared = self.declared_stores(&config);
        crate::catalog_registry::ScanInputs::new(io, paths, config, 1, declared)
            .with_profile(self.state.profile)
    }
}
