// SPDX-License-Identifier: Apache-2.0
//! Bulk ingestion: a caller's stream of Arrow batches loaded into a table (Flight SQL's
//! `CommandStatementIngest`).
//!
//! The stream is copied to a spill file first, one batch in memory at a time, so a load of any
//! size is bounded in memory and a stream that fails writes nothing. The table is then written
//! as `DataFrame.write` writes it, with the same access checks.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::{Stream, StreamExt as _};
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::planner::{SpilledTable, TableProvider};
use krishiv_plan::analyzer::TableColumn;
use krishiv_types::DataType;

use super::row_level::Swept;
use crate::catalog::{TempTable, is_unwritable_view_name, reserved_temp_view_name};
use crate::session::Session;
use crate::store::CatalogStore as _;

/// What a load does when its table does not exist.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IfTableMissing {
    /// Create it with the stream's columns.
    Create,
    /// `TABLE_OR_VIEW_NOT_FOUND`.
    Fail,
}

/// What a load does when its table exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IfTableExists {
    /// `TABLE_OR_VIEW_ALREADY_EXISTS`.
    Fail,
    /// Add the rows, matching columns by name (`writeTo(t).append()`).
    Append,
    /// Replace the table and its columns (`saveAsTable` in overwrite mode).
    Replace,
}

/// The table a bulk load writes and what it does about it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestTarget {
    /// The catalog; needs `schema`.
    pub catalog: Option<String>,
    /// The database; the current one when unset.
    pub schema: Option<String>,
    /// The table's name.
    pub table: String,
    /// A temporary table of this session, which has no catalog or database.
    pub temporary: bool,
    /// What to do when the table does not exist.
    pub if_missing: IfTableMissing,
    /// What to do when it exists.
    pub if_exists: IfTableExists,
}

impl IngestTarget {
    /// The name as SQL writes it, each part quoted.
    pub(super) fn quoted(&self) -> String {
        [&self.catalog, &self.schema]
            .into_iter()
            .flatten()
            .chain(std::iter::once(&self.table))
            .map(|p| format!("`{}`", p.replace('`', "``")))
            .collect::<Vec<_>>()
            .join(".")
    }

    pub(super) fn check(&self) -> Result<(), KrishivError> {
        let refused = |feature: &str| {
            Err(KrishivUnsupportedFeature {
                feature: feature.to_owned(),
            }
            .into())
        };
        if self.table.is_empty() {
            return refused("a bulk load without a table name");
        }
        if self.temporary && (self.catalog.is_some() || self.schema.is_some()) {
            return refused("a temporary table in a catalog or database");
        }
        if self.temporary && self.table.contains('.') {
            return refused("a temporary table whose name has a dot");
        }
        if self.catalog.is_some() && self.schema.is_none() {
            return refused("a bulk load into a catalog without a database");
        }
        Ok(())
    }

    pub(super) fn missing(&self, search_path: String) -> KrishivError {
        krishiv_common::error::TableOrViewNotFound {
            relation_name: self.quoted(),
            search_path,
        }
        .into()
    }

    fn exists(&self) -> KrishivError {
        krishiv_common::error::TableOrViewAlreadyExists {
            relation_name: self.quoted(),
        }
        .into()
    }

    /// Fails when the table's presence is one the target refuses.
    fn admits(&self, present: bool, session: &Session) -> Result<(), KrishivError> {
        match (present, self.if_missing, self.if_exists) {
            (false, IfTableMissing::Fail, _) => Err(self.missing(session.search_path())),
            (true, _, IfTableExists::Fail) => Err(self.exists()),
            _ => Ok(()),
        }
    }
}

/// The columns of a caller's Arrow schema.
pub(super) fn columns_of(schema: &SchemaRef) -> Result<Vec<TableColumn>, KrishivError> {
    schema
        .fields()
        .iter()
        .map(|f| {
            Ok(TableColumn::new(
                f.name().clone(),
                DataType::from_arrow_field(f)?,
                f.is_nullable(),
            ))
        })
        .collect()
}

/// The schema the engine carries a caller's `schema` in, and what turns one of the caller's
/// batches into it (`KRISHIV_UNSUPPORTED_FEATURE` for a batch of another schema).
#[expect(
    clippy::type_complexity,
    reason = "one closure, named where it is used"
)]
pub(super) fn carried(
    schema: SchemaRef,
) -> Result<
    (
        SchemaRef,
        impl Fn(RecordBatch) -> Result<RecordBatch, KrishivError> + Clone + Send + Sync + 'static,
    ),
    KrishivError,
> {
    let canonical = crate::carrier::canonical_schema(Arc::clone(&schema));
    let (viewed, _) = crate::carrier::as_views(&canonical, Vec::new())?;
    let carry = move |batch: RecordBatch| {
        if batch.schema_ref().fields() != schema.fields() {
            return Err(KrishivUnsupportedFeature {
                feature: format!(
                    "a bulk load whose batches change schema from {schema} to {}",
                    batch.schema()
                ),
            }
            .into());
        }
        let batch = crate::carrier::recarried(&batch, &canonical)?;
        let (_, mut batch) = crate::carrier::as_views(&canonical, vec![batch])?;
        batch
            .pop()
            .ok_or_else(|| crate::session::internal("a lost bulk load batch".to_owned()))
    };
    Ok((viewed, carry))
}

impl Session {
    /// Loads `batches`, each of `schema`, into `target`, and returns how many rows they held.
    ///
    /// Nothing is written unless the whole stream arrives. A permanent table is written as the
    /// `DataFrame` writers write it, under their access checks; a temporary one is kept on disk
    /// for the session's life.
    ///
    /// ```
    /// # use krishiv_session::{IfTableExists, IfTableMissing, IngestTarget};
    /// # let s = krishiv_session::Session::new()?;
    /// # let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new("a", arrow_schema::DataType::Int32, false)]));
    /// let target = IngestTarget {
    ///     catalog: None,
    ///     schema: None,
    ///     table: "loaded".to_owned(),
    ///     temporary: true,
    ///     if_missing: IfTableMissing::Create,
    ///     if_exists: IfTableExists::Fail,
    /// };
    /// let rows = futures::executor::block_on(s.ingest(target, schema, futures::stream::empty()))?;
    /// assert_eq!(rows, 0);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// The stream's first error; `TABLE_OR_VIEW_NOT_FOUND` or `TABLE_OR_VIEW_ALREADY_EXISTS` as
    /// `target` asks; `KRISHIV_UNSUPPORTED_FEATURE` for a column type or a target that is not
    /// supported; the writers' schema, access and write errors; a read-only session's refusal.
    pub async fn ingest(
        &self,
        target: IngestTarget,
        schema: SchemaRef,
        batches: impl Stream<Item = Result<RecordBatch, KrishivError>> + Send + 'static,
    ) -> Result<u64, KrishivError> {
        if self.state.mode.reads_only() || (self.state.mode.restricted() && target.temporary) {
            return Err(self.refuse_read_only(krishiv_sql::StatementClass::Write));
        }
        target.check()?;
        let session = self.clone();
        let batches = Box::pin(batches);
        self.on_executor(async move {
            let catalog = Arc::clone(&session.state.catalog);
            // The spill file of a load that failed or was cancelled goes at once.
            Swept::new(catalog, session.load(target, schema, batches)).await
        })
        .await
    }

    async fn load(
        &self,
        target: IngestTarget,
        schema: SchemaRef,
        batches: impl Stream<Item = Result<RecordBatch, KrishivError>> + Send + Unpin + 'static,
    ) -> Result<u64, KrishivError> {
        let columns = columns_of(&schema)?;
        // Refused before the rows are read: access first, so a refusal tells nothing of the table.
        // The privilege asked is the one of the arm that will run: INSERT for an append to a table
        // that exists, CREATE for a new or replaced one.
        let case_sensitive = self.query_env().analysis.conf.case_sensitive;
        let present = if target.temporary {
            if is_unwritable_view_name(&target.table) {
                return Err(reserved_temp_view_name(&target.table));
            }
            self.state
                .catalog
                .get(&target.table, case_sensitive)
                .is_some()
        } else {
            let env = self.query_env();
            let name = self.writer_table_name(&target.quoted(), &env)?;
            let present = self
                .state
                .catalog
                .store
                .table(&name.namespace, &name.name)
                .is_some();
            let appends = present && target.if_exists == IfTableExists::Append;
            self.authorize_table_write(&name, !appends, &env).await?;
            present
        };
        target.admits(present, self)?;
        let (viewed, carry) = carried(schema)?;
        let batches = batches.map(move |batch| carry(batch?));
        let table = self
            .spool("bulk_ingest", batches, std::future::ready(Ok(viewed)))
            .await?;
        let rows = table.file().num_rows();
        if target.temporary {
            // Read, union and put under one lock: a concurrent append would lose rows.
            let _held = self.state.catalog.temp_loads.lock().await;
            let present = self
                .state
                .catalog
                .get(&target.table, case_sensitive)
                .is_some();
            target.admits(present, self)?;
            self.keep_temporary(&target, columns, table, present, case_sensitive)
                .await?;
        } else {
            self.write_loaded(&target, columns, table, present).await?;
        }
        Ok(rows)
    }

    async fn write_loaded(
        &self,
        target: &IngestTarget,
        columns: Vec<TableColumn>,
        table: SpilledTable,
        present: bool,
    ) -> Result<(), KrishivError> {
        let (hidden, entry) = self
            .state
            .catalog
            .put_hidden_provider(columns.clone(), Arc::new(table));
        let df = self.hidden_frame(&hidden, entry, &columns);
        let name = target.quoted();
        match (present, target.if_exists) {
            (true, IfTableExists::Append) => df.write_to_table(&name).append().await,
            (true, IfTableExists::Replace) => {
                df.write().mode("overwrite").save_as_table(&name).await
            }
            _ => df.write().save_as_table(&name).await,
        }
    }

    /// Registers the loaded rows as a temporary table; an append copies the old rows and the new
    /// into one file.
    async fn keep_temporary(
        &self,
        target: &IngestTarget,
        columns: Vec<TableColumn>,
        table: SpilledTable,
        present: bool,
        case_sensitive: bool,
    ) -> Result<(), KrishivError> {
        let mut table: Arc<dyn TableProvider> = Arc::new(table);
        let mut columns = columns;
        if present && target.if_exists == IfTableExists::Append {
            let (hidden, entry) = self
                .state
                .catalog
                .put_hidden_provider(columns.clone(), table);
            let new = self.hidden_frame(&hidden, entry, &columns);
            let old = self.table(&target.quoted());
            let both = old.union_by_name(&new, false);
            columns = both
                .action_analysis()
                .await?
                .analyzed
                .output
                .iter()
                .map(|c| TableColumn::new(c.name.clone(), c.data_type.clone(), c.nullable))
                .collect();
            table = Arc::new(self.spill_rows(&both).await?);
        }
        self.state.catalog.put(
            &target.table,
            TempTable::Provider {
                columns,
                table,
                code: crate::catalog::SourceCode::Engine,
            },
            case_sensitive,
        );
        self.state.cache.forget_view(&target.table, case_sensitive);
        Ok(())
    }
}
