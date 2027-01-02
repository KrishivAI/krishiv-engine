// SPDX-License-Identifier: Apache-2.0
//! The dynamic sink for the crates that connect it: its options, read before the catalog is known,
//! and the sink itself once the query has its checkpoint.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow_schema::Schema;
use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_exec::files::LocatedPath;
use krishiv_io::IoContext;
use krishiv_kernels::cast::TimeZoneRules;
use krishiv_memory::SpillScope;
use krishiv_plan::WriteBranchRequest;
use krishiv_stream::sink::StreamSink;
use krishiv_types::TypeGrammar;
use krishiv_types::stream::{QueryId, SinkId};

use super::options::DynamicOptions;
use super::sink::{DynamicSink, Start};
use crate::plan::version::ReadDialect;
use crate::sink_tables::SinkTables;

/// The checked options of a streaming write to the tables that a column names.
#[derive(Debug, Clone)]
pub struct DynamicSinkOptions {
    options: DynamicOptions,
    ignored: Vec<String>,
}

impl DynamicSinkOptions {
    /// Reads and checks the options of the write. `strict` is `krishiv.io.strictOptions`: an
    /// unknown `dynamic...` option is refused, otherwise it is in [`Self::ignored`].
    ///
    /// # Errors
    /// A needed option that is missing, a value that is not allowed, an unknown option.
    pub fn parse(
        options: &BTreeMap<String, OptionValue>,
        strict: bool,
    ) -> Result<Self, KrishivError> {
        let parsed = DynamicOptions::parse(options, strict)?;
        Ok(Self {
            options: parsed.options,
            ignored: parsed.ignored,
        })
    }

    /// The catalog that `dynamicNamespace` names, as written.
    #[must_use]
    pub fn catalog(&self) -> &str {
        &self.options.catalog
    }

    /// The namespace below which every table of the sink is.
    #[must_use]
    pub fn namespace(&self) -> &[String] {
        &self.options.namespace
    }

    /// Whether the sink may create tables and the namespaces below its own.
    #[must_use]
    pub fn creates_tables(&self) -> bool {
        self.options.create_tables
    }

    /// The namespace and name of the dead-letter table, if the sink has one.
    #[must_use]
    pub fn dead_letter(&self) -> Option<(&[String], &str)> {
        let table = self.options.dead_letter.as_ref()?;
        Some((&table.namespace, &table.table))
    }

    /// The options that no part of the sink reads, for a warning.
    #[must_use]
    pub fn ignored(&self) -> &[String] {
        &self.ignored
    }
}

/// What the start of a query knows about its dynamic sink.
pub struct DynamicSinkStart {
    /// The query's id from its checkpoint.
    pub query_id: QueryId,
    /// The sink's id in the query.
    pub sink_id: SinkId,
    /// The run's writer token (`krishiv.stream.writerToken`).
    pub token: Option<u64>,
    /// What tokens are compared in (`krishiv.stream.writerScope`); the query's id when unset.
    pub scope: Option<String>,
    /// The write's options.
    pub options: DynamicSinkOptions,
    /// The columns of the query's result.
    pub schema: Arc<Schema>,
    /// The tables of the catalog that `dynamicNamespace` names.
    pub tables: Arc<dyn SinkTables>,
    /// The I/O that reaches the checkpoint; the sink works on its runtime.
    pub io: IoContext,
    /// `sinks/<sink id>` below the checkpoint root.
    pub folder: LocatedPath,
    /// `spark.sql.caseSensitive`.
    pub case_sensitive: bool,
    /// The Spark version whose rules choose a table's branch.
    pub dialect: ReadDialect,
    /// The session's write-audit-publish settings (`spark.wap.branch`, `spark.wap.id`), which a
    /// table with `write.wap.enabled` follows. Its `option` is not read.
    pub wap: WriteBranchRequest,
    /// The types that the session's Spark version can name.
    pub grammar: TypeGrammar,
    /// The session's time zone.
    pub zone: Arc<dyn TimeZoneRules>,
    /// Where the writers hold rows back; the sink needs one.
    pub spill: Option<SpillScope>,
}

impl fmt::Debug for DynamicSinkStart {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynamicSinkStart")
            .field("query_id", &self.query_id)
            .field("sink_id", &self.sink_id)
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

/// The sink of one run. Makes no request.
///
/// # Errors
/// A result without the columns that the options name, or with other types; a process that cannot
/// spill.
pub fn dynamic_sink(start: DynamicSinkStart) -> Result<Arc<dyn StreamSink>, KrishivError> {
    Ok(Arc::new(DynamicSink::new(Start {
        query: start.query_id,
        id: start.sink_id,
        options: start.options.options,
        schema: start.schema,
        tables: start.tables,
        io: start.io,
        folder: start.folder,
        case_sensitive: start.case_sensitive,
        dialect: start.dialect,
        wap: start.wap,
        grammar: start.grammar,
        zone: start.zone,
        spill: start.spill,
        token: start.token,
        scope: start.scope,
    })?))
}
