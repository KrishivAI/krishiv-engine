// SPDX-License-Identifier: Apache-2.0
//! The tables of a declared REST catalog that a column of a streaming query's rows names
//! (`writeStream` with `dynamicTableColumn`), as the target of the query.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use krishiv_common::config::{ConfigValue, IO_STRICT_OPTIONS};
use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_connectors_iceberg::plan::ReadDialect;
use krishiv_connectors_iceberg::{
    CreateOutcome, DynamicSinkOptions, DynamicSinkStart, NamedTable, SinkTables, dynamic_sink,
};
use krishiv_session::catalog_registry::{
    CatalogCaller, DynamicTarget, DynamicWrite, ScanInputs, StreamSink, TableRights,
};
use serde_json::Value;

use super::iceberg_read::dialect;
use super::table::RestCatalog;
use super::table::sink_tables::RestSinkTables;

/// The checked options of one start and the catalog's tables for its caller.
#[derive(Debug)]
struct Target {
    options: DynamicSinkOptions,
    tables: Arc<dyn SinkTables>,
    dialect: ReadDialect,
}

/// The target that `options` describe in `catalog`. Makes no request.
///
/// # Errors
/// An option that is missing or wrong; `KRISHIV_UNSUPPORTED_FEATURE` for a catalog declared
/// read-only.
pub(super) fn open(
    catalog: &RestCatalog,
    caller: &CatalogCaller,
    inputs: ScanInputs,
    options: &BTreeMap<String, OptionValue>,
) -> Result<Arc<dyn DynamicTarget>, KrishivError> {
    let strict = matches!(
        inputs.config.get(&IO_STRICT_OPTIONS),
        Some(ConfigValue::Bool(true))
    );
    let options = DynamicSinkOptions::parse(options, strict)?;
    let dialect = dialect(caller.profile);
    let tables = RestSinkTables::new(catalog.clone(), caller.clone(), inputs)?;
    Ok(Arc::new(Target {
        options,
        tables: Arc::new(tables),
        dialect,
    }))
}

impl DynamicTarget for Target {
    fn namespace(&self) -> &[String] {
        self.options.namespace()
    }

    fn creates_tables(&self) -> bool {
        self.options.creates_tables()
    }

    fn dead_letter(&self) -> Option<(&[String], &str)> {
        self.options.dead_letter()
    }

    fn ignored(&self) -> &[String] {
        self.options.ignored()
    }

    fn sink(self: Arc<Self>, write: DynamicWrite) -> Result<Arc<dyn StreamSink>, KrishivError> {
        dynamic_sink(DynamicSinkStart {
            query_id: write.query_id,
            sink_id: write.sink_id,
            token: write.token,
            scope: write.scope,
            options: self.options.clone(),
            schema: write.schema,
            tables: Arc::new(Allowed {
                tables: Arc::clone(&self.tables),
                rights: write.rights,
                _held: write.held,
            }),
            io: write.io,
            folder: write.folder,
            case_sensitive: write.case_sensitive,
            dialect: self.dialect,
            wap: write.wap,
            grammar: write.grammar,
            zone: write.zone,
            spill: write.spill,
        })
    }
}

/// The tables that the query's principal may write. Its rights are asked first, so the sink
/// learns nothing of a table that it may not write, and a right taken away ends the writes.
struct Allowed {
    tables: Arc<dyn SinkTables>,
    rights: TableRights,
    /// The registration of the checkpoint's store, which the sink reads its own files through.
    _held: Arc<dyn Any + Send + Sync>,
}

impl std::fmt::Debug for Allowed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Allowed")
            .field("tables", &self.tables)
            .field("rights", &self.rights)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl SinkTables for Allowed {
    async fn open(&self, namespace: &[String], name: &str) -> Result<NamedTable, KrishivError> {
        self.rights.write(namespace, name).await?;
        self.tables.open(namespace, name).await
    }

    async fn create_table(
        &self,
        namespace: &[String],
        name: &str,
        request: &Value,
    ) -> Result<CreateOutcome, KrishivError> {
        self.rights.create(namespace).await?;
        self.tables.create_table(namespace, name, request).await
    }

    async fn create_namespace(&self, namespace: &[String]) -> Result<CreateOutcome, KrishivError> {
        // Asked of the namespace that gets the new one.
        let parent = namespace
            .split_last()
            .map_or(namespace, |(_, parent)| parent);
        self.rights.create(parent).await?;
        self.tables.create_namespace(namespace).await
    }
}
