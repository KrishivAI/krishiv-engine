// SPDX-License-Identifier: Apache-2.0
//! Apache Hudi tables in the session (feature `hudi`, ADR 0027): `spark.read.format("hudi").load(p)` and
//! `` hudi.`p` ``.
//!
//! As with Delta tables ([`crate::delta`]), each table a query reads is opened once, before planning, with
//! the query's `IoContext` ([`HudiReads`], one per query), so every scan of it in the query reads one
//! instant.
//!
//! Without the feature, `hudi` is not a data source (`DATA_SOURCE_NOT_FOUND`), and [`HudiReads`] is an empty
//! stand-in that nothing reaches.

use std::sync::Arc;

use krishiv_plan::ReadSource;

#[cfg(feature = "hudi")]
mod reads;
#[cfg(feature = "hudi")]
pub(crate) use reads::HudiReads;

/// The data source name of Hudi tables.
pub(crate) const HUDI: &str = "hudi";

/// Whether `format` names a Hudi read this build handles.
pub(crate) fn handles(format: &str) -> bool {
    cfg!(feature = "hudi")
        && (format.eq_ignore_ascii_case(HUDI) || format.eq_ignore_ascii_case("org.apache.hudi"))
}

/// Whether `source` is a Hudi read this build handles.
pub(crate) fn is_hudi(source: &ReadSource) -> bool {
    matches!(source, ReadSource::Files { format, .. } if handles(format))
}

/// What a query's [`HudiReads`] is built from.
#[cfg_attr(
    not(feature = "hudi"),
    expect(
        dead_code,
        reason = "read by the Hudi reads of the `hudi` feature only"
    )
)]
pub(crate) struct HudiInputs {
    /// The query's I/O.
    pub(crate) io: krishiv_io::IoContext,
    /// Where paths live (local and cloud stores).
    pub(crate) paths: Arc<dyn krishiv_exec::files::PathLocator>,
    /// The executor's I/O runtime, which opens the tables.
    pub(crate) runtime: tokio::runtime::Handle,
    /// The query's configuration.
    pub(crate) config: Arc<krishiv_common::config::Config>,
    /// The executor's drivers, for split planning.
    pub(crate) slots: u64,
    /// The session's cached relations, which the end of a commit drops.
    pub(crate) cache: Arc<crate::cache::RelationCache>,
}

#[cfg(not(feature = "hudi"))]
mod disabled {
    use std::sync::Arc;

    use krishiv_common::error::{InternalError, KrishivError};
    use krishiv_exec::planner::TableProvider;
    use krishiv_plan::ReadSource;
    use krishiv_plan::analyzer::TableColumn;

    /// A query's Hudi tables: none without the `hudi` feature ([`super::handles`] is false, so nothing
    /// reaches these).
    #[derive(Debug)]
    pub(crate) struct HudiReads;

    impl HudiReads {
        pub(crate) fn new(_: super::HudiInputs) -> Self {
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

        pub(crate) fn open_part(
            &self,
            _: &ReadSource,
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
            message: "a Hudi read in a build without the `hudi` feature".to_owned(),
        }
        .into()
    }
}
#[cfg(not(feature = "hudi"))]
pub(crate) use disabled::HudiReads;
