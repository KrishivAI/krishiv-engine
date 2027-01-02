// SPDX-License-Identifier: Apache-2.0
//! Delta tables in the session (P3-T021 PR-08b part 2; feature `delta`, ADR 0027).
//!
//! A Delta read is the third kind of scan beside in-memory and file tables: `spark.read
//! .format("delta").load(p)`, `` delta.`p` ``, a catalog table `USING delta LOCATION 'p'` and a
//! temporary view `USING delta OPTIONS (path 'p')`. Each table root a query reads is opened once,
//! before planning, with the query's `IoContext` ([`DeltaReads`], one per query), so every scan
//! of it in the query (a self join, a subquery) reads one snapshot; the table's directory is
//! never listed as files. Across queries the runtime's [`DeltaCache`] keeps each table's latest
//! snapshot under its root, store and the session's principal, and each query brings it up to
//! date (ADR 0037 `per_query`). Both stay in the session, never in a plan node.
//!
//! Errors name a catalog table by `namespace.table` and a path by its Hadoop form
//! (`file:/abs/dir`), as delta-spark does (`tests/fixtures/delta-4.4.1/SESSION.json`).
//!
//! Without the feature, `delta` is not a data source: every Delta read and DDL fails as before
//! (`DATA_SOURCE_NOT_FOUND`), and [`DeltaReads`] is an empty stand-in.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_exec::files::FileReads;
use krishiv_plan::analyzer::{BoxFuture, FileSchemaResolver, SourceKind, TableColumn};
use krishiv_plan::{ReadSource, TimeTravel};

#[cfg(feature = "delta")]
pub(crate) mod pins;
#[cfg(feature = "delta")]
mod reads;
#[cfg(feature = "delta")]
mod table_changes;
#[cfg(feature = "delta")]
pub(crate) use reads::{
    DeltaCache, DeltaReads, columns_of, is_change_feed_key, names_change_range, reads_change_feed,
};
#[cfg(feature = "delta")]
pub(crate) use table_changes::rewrite_calls as rewrite_table_changes;

/// The data source name of Delta tables.
pub(crate) const DELTA: &str = "delta";

/// Whether this build reads Delta tables.
pub(crate) const ENABLED: bool = cfg!(feature = "delta");

/// Whether `format` names a Delta read this build handles.
pub(crate) fn handles(format: &str) -> bool {
    ENABLED && format.eq_ignore_ascii_case(DELTA)
}

/// Whether `source` is a Delta read this build handles.
#[cfg(feature = "delta")]
pub(crate) fn is_delta(source: &ReadSource) -> bool {
    matches!(source, ReadSource::Files { format, .. } if handles(format))
}

/// What a query's [`DeltaReads`] is built from.
#[cfg_attr(
    not(feature = "delta"),
    expect(
        dead_code,
        reason = "read by the Delta reads of the `delta` feature only"
    )
)]
pub(crate) struct DeltaInputs {
    /// The query's I/O.
    pub(crate) io: krishiv_io::IoContext,
    /// Where paths live (local and cloud stores).
    pub(crate) paths: Arc<dyn krishiv_exec::files::PathLocator>,
    /// The executor's I/O runtime, which the kernel's handlers bridge to.
    pub(crate) runtime: tokio::runtime::Handle,
    /// The query's configuration.
    pub(crate) config: Arc<krishiv_common::config::Config>,
    /// The runtime's snapshot cache.
    pub(crate) cache: Arc<DeltaCache>,
    /// The credential identity snapshots are cached under (the session's principal).
    pub(crate) credential: String,
}

#[cfg(not(feature = "delta"))]
mod disabled {
    /// The runtime's snapshot cache: nothing without the `delta` feature.
    #[derive(Debug, Default)]
    pub(crate) struct DeltaCache;

    /// A query's Delta tables: none without the `delta` feature ([`super::handles`] is false,
    /// so nothing reaches these).
    #[derive(Debug, Default)]
    pub(crate) struct DeltaReads;

    impl DeltaCache {
        pub(crate) fn from_config(_: &krishiv_common::config::Config) -> Self {
            Self
        }
    }

    impl DeltaReads {
        pub(crate) fn new(_: super::DeltaInputs) -> Self {
            Self
        }
    }
}
#[cfg(not(feature = "delta"))]
pub(crate) use disabled::{DeltaCache, DeltaReads};

/// The query's file reads with Delta and Lance read beside them: a `delta` source reads its
/// table's schema from the log, a `lance` source from its table; every other source goes to the file reads unchanged.
pub(crate) struct SessionFiles {
    pub(crate) files: Arc<FileReads>,
    #[cfg_attr(
        not(feature = "delta"),
        expect(
            dead_code,
            reason = "read by the Delta reads of the `delta` feature only"
        )
    )]
    pub(crate) delta: Arc<DeltaReads>,
    pub(crate) lance: Arc<crate::lance::LanceReads>,
    #[cfg(feature = "jdbc")]
    jdbc: Arc<crate::jdbc_read::JdbcReads>,
}

impl SessionFiles {
    /// The reads of one query, sharing the loads its planner scans.
    #[cfg_attr(
        not(feature = "jdbc"),
        expect(unused_variables, reason = "read by the `jdbc` feature only")
    )]
    pub(crate) fn new(
        files: Arc<FileReads>,
        delta: Arc<DeltaReads>,
        catalog: &crate::catalog::QueryCatalog,
        lance: Arc<crate::lance::LanceReads>,
    ) -> Arc<Self> {
        Arc::new(Self {
            files,
            delta,
            lance,
            #[cfg(feature = "jdbc")]
            jdbc: Arc::clone(&catalog.scans.jdbc),
        })
    }
}

impl FileSchemaResolver for SessionFiles {
    fn source_kind(&self, name: &str) -> SourceKind {
        if handles(name) || crate::lance::handles(name) {
            SourceKind::File
        } else {
            self.files.source_kind(name)
        }
    }

    fn qualify(&self, path: &OptionValue) -> Result<OptionValue, KrishivError> {
        self.files.qualify(path)
    }

    fn also_reads(
        &self,
        format: &str,
        options: &BTreeMap<String, OptionValue>,
    ) -> Result<Vec<OptionValue>, KrishivError> {
        #[cfg(feature = "jdbc")]
        if crate::jdbc_write::handles(format) {
            return self.jdbc.also_reads(options);
        }
        self.files.also_reads(format, options)
    }

    fn infer<'a>(
        &'a self,
        format: &'a str,
        paths: &'a [OptionValue],
        options: &'a BTreeMap<String, OptionValue>,
    ) -> BoxFuture<'a, Result<Vec<TableColumn>, KrishivError>> {
        #[cfg(feature = "delta")]
        if handles(format) {
            return Box::pin(async move {
                let source = ReadSource::files(DELTA, paths.to_vec(), options.clone());
                self.delta.columns(&source, None).await
            });
        }
        if crate::lance::handles(format) {
            return Box::pin(async move {
                let source =
                    ReadSource::files(crate::lance::LANCE, paths.to_vec(), options.clone());
                self.lance.columns(&source).await
            });
        }
        #[cfg(feature = "jdbc")]
        if crate::jdbc_write::handles(format) {
            return Box::pin(self.jdbc.columns(options));
        }
        self.files.infer(format, paths, options)
    }

    fn infer_at<'a>(
        &'a self,
        format: &'a str,
        paths: &'a [OptionValue],
        options: &'a BTreeMap<String, OptionValue>,
        time_travel: Option<&'a TimeTravel>,
    ) -> BoxFuture<'a, Result<Vec<TableColumn>, KrishivError>> {
        let Some(time_travel) = time_travel else {
            return self.infer(format, paths, options);
        };
        if crate::lance::handles(format) {
            return Box::pin(async move {
                let source =
                    ReadSource::files(crate::lance::LANCE, paths.to_vec(), options.clone())
                        .with_time_travel(time_travel.clone());
                self.lance.columns(&source).await
            });
        }
        self.files
            .infer_at(format, paths, options, Some(time_travel))
    }

    fn with_schema<'a>(
        &'a self,
        format: &'a str,
        paths: &'a [OptionValue],
        options: &'a BTreeMap<String, OptionValue>,
        schema: &'a krishiv_types::StructType,
    ) -> BoxFuture<'a, Result<Vec<TableColumn>, KrishivError>> {
        // A user schema on a Delta read stays refused (the log's schema is the table's).
        #[cfg(feature = "delta")]
        if handles(format) {
            return Box::pin(async {
                Err(krishiv_common::error::KrishivUnsupportedFeature {
                    feature: "a user-specified schema on a Delta read".to_owned(),
                }
                .into())
            });
        }
        if crate::lance::handles(format) {
            return Box::pin(async {
                Err(krishiv_common::error::KrishivUnsupportedFeature {
                    feature: "a user-specified schema on a Lance read".to_owned(),
                }
                .into())
            });
        }
        #[cfg(feature = "jdbc")]
        if crate::jdbc_write::handles(format) {
            return Box::pin(async {
                Err(krishiv_common::error::KrishivUnsupportedFeature {
                    feature: "a user-specified schema on a JDBC read".to_owned(),
                }
                .into())
            });
        }
        self.files.with_schema(format, paths, options, schema)
    }

    fn read_descriptor<'a>(
        &'a self,
        path: &'a str,
        qualified: &'a OptionValue,
    ) -> BoxFuture<'a, Result<Vec<u8>, KrishivError>> {
        self.files.read_descriptor(path, qualified)
    }

    fn keeps_nullability(&self, format: &str) -> bool {
        // A Delta read by path keeps the log's `NOT NULL` columns and fields, as the catalog
        // table over it does (the scan gives its rows those types).
        #[cfg(feature = "delta")]
        if handles(format) {
            return true;
        }
        // Spark's JDBC relation keeps the nullability the server reports.
        #[cfg(feature = "jdbc")]
        if crate::jdbc_write::handles(format) {
            return true;
        }
        // So does a Lance read.
        crate::lance::handles(format) || self.files.keeps_nullability(format)
    }
}

#[cfg(all(test, feature = "delta"))]
mod tests;
