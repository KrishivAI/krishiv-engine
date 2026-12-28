// SPDX-License-Identifier: Apache-2.0
//! Lance tables in the session (feature `lance`, ADR 0027): `spark.read.format("lance").load(p)`
//! and `` lance.`p` ``.
//!
//! As with Delta tables ([`crate::delta`]), each table a query reads is opened once, before
//! planning, with the query's `IoContext` ([`LanceReads`], one per query), so every scan of it
//! in the query reads one version. Across queries the runtime's [`LanceCache`] keeps Lance's
//! file metadata, up to `krishiv.lance.metadataCache.maxBytes`.
//!
//! A Lance table's own metadata may name files outside its folder. In a server they are read
//! only where the path settings (`krishiv.io.local.allowedRoots`,
//! `krishiv.io.objectStore.allowedPrefixes`) allow a user's own path (ADR 0046); elsewhere,
//! only where the session's access policy allows that path.
//!
//! Without the feature, `lance` is not a data source (`DATA_SOURCE_NOT_FOUND`), and
//! [`LanceReads`] is an empty stand-in. A declared catalog's table that the catalog marks as Lance
//! ([`declared`]) is then refused by name (`KRISHIV_CATALOG_TABLE_UNSUPPORTED`).

use std::sync::Arc;

use krishiv_plan::ReadSource;

mod declared;
#[cfg(test)]
mod declared_tests;
pub(crate) use declared::load as load_declared;
#[cfg(feature = "lance")]
pub(crate) use declared::missing_table;
#[cfg(feature = "lance")]
mod match_predicate;
#[cfg(feature = "lance")]
mod reads;
#[cfg(feature = "lance")]
mod search_args;
#[cfg(feature = "lance")]
mod text_search;
#[cfg(feature = "lance")]
mod vector_search;
#[cfg(feature = "lance")]
pub(crate) use reads::{LanceCache, LanceReads};
#[cfg(feature = "lance")]
pub(crate) use vector_search::lower_sql_calls;
#[cfg(feature = "lance")]
pub(crate) use vector_search::rewrite_calls as rewrite_searches;

/// The data source name of Lance tables.
pub(crate) const LANCE: &str = "lance";

/// Whether `format` names a Lance read this build handles.
pub(crate) fn handles(format: &str) -> bool {
    cfg!(feature = "lance") && format.eq_ignore_ascii_case(LANCE)
}

/// Whether `source` is a Lance read this build handles.
pub(crate) fn is_lance(source: &ReadSource) -> bool {
    matches!(source, ReadSource::Files { format, .. } if handles(format))
}

/// What a query's [`LanceReads`] is built from.
#[cfg_attr(
    not(feature = "lance"),
    expect(
        dead_code,
        reason = "read by the Lance reads of the `lance` feature only"
    )
)]
pub(crate) struct LanceInputs {
    /// The query's I/O.
    pub(crate) io: krishiv_io::IoContext,
    /// Where paths live (local and cloud stores).
    pub(crate) paths: Arc<dyn krishiv_exec::files::PathLocator>,
    /// The query's stores, which a table's extra folders are opened in.
    pub(crate) stores: Arc<krishiv_io::StoreRegistry>,
    /// The executor's I/O runtime, which opens the tables.
    pub(crate) runtime: tokio::runtime::Handle,
    /// The query's configuration.
    pub(crate) config: Arc<krishiv_common::config::Config>,
    /// The runtime's metadata cache.
    pub(crate) cache: Arc<LanceCache>,
    /// Whether files outside a table's folder need the path settings' permission (a server).
    pub(crate) confine: bool,
    /// The session's access policy, asked about those files outside a server.
    pub(crate) policy: Arc<dyn krishiv_plan::analyzer::AccessPolicy>,
    /// Who the query runs as.
    pub(crate) principal: Arc<krishiv_plan::analyzer::Principal>,
}

#[cfg(not(feature = "lance"))]
mod disabled {
    use std::sync::Arc;

    use krishiv_common::error::{InternalError, KrishivError};
    use krishiv_exec::planner::TableProvider;
    use krishiv_plan::ReadSource;
    use krishiv_plan::analyzer::TableColumn;

    /// The runtime's metadata cache: nothing without the `lance` feature.
    #[derive(Debug)]
    pub(crate) struct LanceCache;

    impl LanceCache {
        pub(crate) fn from_config(_: &krishiv_common::config::Config) -> Self {
            Self
        }
    }

    /// A query's Lance tables: none without the `lance` feature ([`super::handles`] is false,
    /// so nothing reaches these).
    #[derive(Debug)]
    pub(crate) struct LanceReads;

    impl LanceReads {
        pub(crate) fn new(_: super::LanceInputs) -> Self {
            Self
        }

        pub(crate) fn columns(
            &self,
            _: &ReadSource,
        ) -> std::future::Ready<Result<Vec<TableColumn>, KrishivError>> {
            std::future::ready(Err(not_built()))
        }

        pub(crate) fn open_scanned(
            &self,
            _: &ReadSource,
            _: &arrow_schema::SchemaRef,
        ) -> std::future::Ready<Result<(), KrishivError>> {
            std::future::ready(Err(not_built()))
        }

        pub(crate) fn provider(
            &self,
            _: &ReadSource,
        ) -> Result<Arc<dyn TableProvider>, KrishivError> {
            Err(not_built())
        }
    }

    fn not_built() -> KrishivError {
        InternalError {
            message: "a Lance read in a build without the `lance` feature".to_owned(),
        }
        .into()
    }
}
#[cfg(not(feature = "lance"))]
pub(crate) use disabled::{LanceCache, LanceReads};
