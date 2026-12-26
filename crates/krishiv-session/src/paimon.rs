// SPDX-License-Identifier: Apache-2.0
//! Paimon tables in the session (feature `paimon`, ADR 0027):
//! `spark.read.format("paimon").load(p)` and `` paimon.`p` ``.
//!
//! As with Delta and Lance tables, each table a query reads is opened once, before planning, with
//! the query's `IoContext` ([`PaimonReads`], one per query), so every scan of it in the query
//! reads one snapshot. Nothing is kept across queries.
//!
//! A Paimon table's own metadata may name files outside its folder. In a server they are read
//! only where the path settings (`krishiv.io.local.allowedRoots`,
//! `krishiv.io.objectStore.allowedPrefixes`) allow a user's own path (ADR 0046).
//!
//! Without the feature, `paimon` is not a data source (`DATA_SOURCE_NOT_FOUND`), and
//! [`PaimonReads`] is an empty stand-in that nothing reaches.

use std::sync::Arc;

use krishiv_plan::ReadSource;

mod declared;
pub(crate) use declared::load as load_declared;

#[cfg(feature = "paimon")]
mod reads;
#[cfg(feature = "paimon")]
pub(crate) use reads::PaimonReads;

/// The data source name of Paimon tables.
pub(crate) const PAIMON: &str = "paimon";

/// Whether `format` names a Paimon read this build handles.
pub(crate) fn handles(format: &str) -> bool {
    cfg!(feature = "paimon") && format.eq_ignore_ascii_case(PAIMON)
}

/// Whether `source` is a Paimon read this build handles.
pub(crate) fn is_paimon(source: &ReadSource) -> bool {
    matches!(source, ReadSource::Files { format, .. } if handles(format))
}

/// What a query's [`PaimonReads`] is built from.
#[cfg_attr(
    not(feature = "paimon"),
    expect(
        dead_code,
        reason = "read by the Paimon reads of the `paimon` feature only"
    )
)]
pub(crate) struct PaimonInputs {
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
    /// Whether files outside a table's folder need the path settings' permission (a server).
    pub(crate) confine: bool,
    /// The session's access policy, asked about those files outside a server.
    pub(crate) policy: Arc<dyn krishiv_plan::analyzer::AccessPolicy>,
    /// Who the query runs as.
    pub(crate) principal: Arc<krishiv_plan::analyzer::Principal>,
}

#[cfg(not(feature = "paimon"))]
mod disabled {
    use std::sync::Arc;

    use krishiv_common::error::{InternalError, KrishivError};
    use krishiv_exec::planner::TableProvider;
    use krishiv_plan::ReadSource;
    use krishiv_plan::analyzer::TableColumn;

    /// A query's Paimon tables: none without the `paimon` feature ([`super::handles`] is false,
    /// so nothing reaches these).
    #[derive(Debug)]
    pub(crate) struct PaimonReads;

    impl PaimonReads {
        pub(crate) fn new(_: super::PaimonInputs) -> Self {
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
            message: "a Paimon read in a build without the `paimon` feature".to_owned(),
        }
        .into()
    }
}
#[cfg(not(feature = "paimon"))]
pub(crate) use disabled::PaimonReads;
