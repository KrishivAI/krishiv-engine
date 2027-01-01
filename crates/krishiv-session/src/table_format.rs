// SPDX-License-Identifier: Apache-2.0
//! Table formats a program registers with the session (ADR 0087): a format is read and written by name, like
//! `spark.read.format(name).load(path)`, and a declared catalog's table may name one.
//!
//! A [`TableFormat`] is registered once, on the engine runtime or the session builder. Each query asks it for one
//! [`TableFormatReads`], which opens every table it reads once, so that all scans of the query see one snapshot.

use std::{collections::BTreeMap, fmt, sync::Arc};

use async_trait::async_trait;
use krishiv_common::{config::Config, error::KrishivError, secret::OptionValue};
use krishiv_exec::{files::PathLocator, planner::TableProvider};
use krishiv_io::{IoContext, StoreId, StoreRegistry};
use krishiv_plan::{
    ReadSource,
    analyzer::{AccessPolicy, Principal, TableColumn},
};
use url::Url;

pub use crate::table_root::{Elsewhere, fields_columns, same_columns, table_key, unsupported};

/// Names of the formats the session has of its own, besides the file formats.
const BUILT_IN: &[&str] = &[
    "console", "delta", "foreach", "iceberg", "jdbc", "kafka", "lance", "memory", "noop", "rate",
    "socket",
];

/// A table format registered with the session.
pub trait TableFormat: fmt::Debug + Send + Sync {
    /// The name `format(..)` and a declared table give it, in lower case.
    fn name(&self) -> &'static str;

    /// The name messages give it.
    fn title(&self) -> &'static str {
        self.name()
    }

    /// The tables of this format that one query reads and writes.
    fn reads(&self, inputs: TableFormatInputs) -> Arc<dyn TableFormatReads>;
}

/// The tables of one format that one query reads and writes.
#[async_trait]
pub trait TableFormatReads: fmt::Debug + Send + Sync {
    /// The columns of the table `source` reads (opening it).
    ///
    /// # Errors
    /// A read the format refuses, or a table that cannot be opened.
    async fn columns(&self, source: &ReadSource) -> Result<Vec<TableColumn>, KrishivError>;

    /// The columns of the table `source` writes to, with the length of a `CHAR(n)` or `VARCHAR(n)`.
    ///
    /// # Errors
    /// As [`Self::columns`].
    async fn target_columns(&self, source: &ReadSource) -> Result<Vec<TableColumn>, KrishivError>;

    /// Opens the table of a planned scan whose analyzed columns are `scanned`.
    ///
    /// # Errors
    /// As [`Self::columns`]; a table whose columns are no longer the analyzed ones.
    async fn open_scanned(
        &self,
        source: &ReadSource,
        scanned: &arrow_schema::SchemaRef,
    ) -> Result<(), KrishivError>;

    /// The provider of the scan of `source`, whose table was opened before planning. Its write
    /// interface takes the writes to the table.
    ///
    /// # Errors
    /// A table this query did not open.
    fn provider(&self, source: &ReadSource) -> Result<Arc<dyn TableProvider>, KrishivError>;

    /// As [`Self::provider`], without a write interface: for a table of a declared catalog that
    /// takes no rows.
    ///
    /// # Errors
    /// As [`Self::provider`].
    fn read_only_provider(
        &self,
        source: &ReadSource,
    ) -> Result<Arc<dyn TableProvider>, KrishivError>;

    /// Refuses the writer options the format cannot honour, before the table is opened.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for such an option.
    fn check_write_options(
        &self,
        options: &BTreeMap<String, OptionValue>,
    ) -> Result<(), KrishivError> {
        let _ = options;
        Ok(())
    }
}

/// What the session gives a format's reads of one query.
#[derive(Clone)]
#[non_exhaustive]
pub struct TableFormatInputs {
    /// The I/O context: memory accounting and cancellation.
    pub io: IoContext,
    /// Resolves a path as the session's own reads do.
    pub paths: Arc<dyn PathLocator>,
    /// The object stores, with their credentials.
    pub stores: Arc<StoreRegistry>,
    /// The I/O runtime; see [`Self::run`].
    pub runtime: tokio::runtime::Handle,
    /// The query's configuration snapshot.
    pub config: Arc<Config>,
    /// Whether the session is confined to its declared catalogs' places.
    pub confine: bool,
    /// The session's access policy.
    pub policy: Arc<dyn AccessPolicy>,
    /// Who the session runs as.
    pub principal: Arc<Principal>,
}

impl fmt::Debug for TableFormatInputs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // No stores and no configuration: either may hold credentials.
        f.debug_struct("TableFormatInputs")
            .field("confine", &self.confine)
            .finish_non_exhaustive()
    }
}

impl TableFormatInputs {
    /// The check of a file outside a table's folder against the path settings and the access policy.
    ///
    /// # Errors
    /// A path setting that is not valid.
    pub fn elsewhere(&self) -> Result<Elsewhere, KrishivError> {
        crate::table_root::elsewhere(&self.config, self.confine, &self.policy, &self.principal)
    }

    /// The folder a read of `paths` names: its store and URL.
    ///
    /// # Errors
    /// Other than one path, a path from a secret, or a path the session cannot resolve.
    pub fn located(
        &self,
        paths: &[OptionValue],
        options: &BTreeMap<String, OptionValue>,
        title: &str,
    ) -> Result<(StoreId, Url), KrishivError> {
        crate::table_root::located(self.paths.as_ref(), paths, options, title)
    }

    /// Runs `work` on the I/O runtime, as the scans run; dropping the returned future aborts it.
    ///
    /// # Errors
    /// The error of `work`.
    pub async fn run<T: Send + 'static>(
        &self,
        work: impl Future<Output = Result<T, KrishivError>> + Send + 'static,
    ) -> Result<T, KrishivError> {
        crate::catalog::run_on(&self.runtime, work).await
    }
}

/// The formats registered with an engine runtime.
#[derive(Debug, Clone, Default)]
pub(crate) struct TableFormats(Vec<Arc<dyn TableFormat>>);

impl TableFormats {
    /// `registered` in order, a later one of a name replacing the earlier.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a built-in format's name; `file_formats` are those of
    /// the file readers.
    pub(crate) fn new(
        registered: Vec<Arc<dyn TableFormat>>,
        file_formats: &[String],
    ) -> Result<Self, KrishivError> {
        let mut formats: Vec<Arc<dyn TableFormat>> = Vec::new();
        for format in registered {
            let name = format.name();
            let built_in = BUILT_IN
                .iter()
                .copied()
                .chain(file_formats.iter().map(String::as_str))
                .any(|b| b.eq_ignore_ascii_case(name));
            if built_in {
                return Err(unsupported(&format!(
                    "registering a table format with the name of a built-in format, {name}"
                )));
            }
            formats.retain(|f| !f.name().eq_ignore_ascii_case(name));
            formats.push(format);
        }
        Ok(Self(formats))
    }

    /// Whether a format of `name` is registered.
    pub(crate) fn has(&self, name: &str) -> bool {
        self.0.iter().any(|f| f.name().eq_ignore_ascii_case(name))
    }

    /// The reads of one query, of every registered format.
    pub(crate) fn for_query(&self, inputs: &TableFormatInputs) -> QueryFormats {
        QueryFormats(
            self.0
                .iter()
                .map(|f| QueryFormat {
                    name: f.name(),
                    title: f.title(),
                    reads: f.reads(inputs.clone()),
                })
                .collect(),
        )
    }
}

/// One format's reads of one query.
#[derive(Debug)]
pub(crate) struct QueryFormat {
    pub(crate) name: &'static str,
    pub(crate) title: &'static str,
    pub(crate) reads: Arc<dyn TableFormatReads>,
}

/// The registered formats' reads of one query.
#[derive(Debug, Default)]
pub(crate) struct QueryFormats(Vec<QueryFormat>);

impl QueryFormats {
    pub(crate) fn get(&self, name: &str) -> Option<&QueryFormat> {
        self.0.iter().find(|f| f.name.eq_ignore_ascii_case(name))
    }

    /// The format of a read of files by a registered name.
    pub(crate) fn of(&self, source: &ReadSource) -> Option<&QueryFormat> {
        match source {
            ReadSource::Files { format, .. } => self.get(format),
            _ => None,
        }
    }
}
