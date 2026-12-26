// SPDX-License-Identifier: Apache-2.0
//! [`PaimonReads`], the Paimon tables one query reads (feature `paimon`): each opened once, before
//! planning (see the parent module).

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use futures::FutureExt as _;
use krishiv_common::error::KrishivError;
use krishiv_connectors_paimon::{PaimonReadOptions, PaimonTable};
use krishiv_exec::planner::TableProvider;
use krishiv_plan::ReadSource;
use krishiv_plan::analyzer::TableColumn;
use url::Url;

use super::PaimonInputs;
use crate::store::StoreColumn;
use crate::table_root::{
    elsewhere, fields_columns, internal, located, same_columns, table_key, unsupported,
};

/// The field metadata that holds the declared type of a `CHAR(n)` or `VARCHAR(n)` column.
const CHAR_VARCHAR: &str = "__CHAR_VARCHAR_TYPE_STRING";

/// Where a Paimon read finds its table, and which snapshot it reads.
struct Wanted {
    root: Url,
    read: PaimonReadOptions,
    /// The query-local key: the table and the snapshot asked for.
    key: String,
}

/// The Paimon tables of one query, by [`Wanted::key`].
pub(crate) struct PaimonReads {
    inputs: PaimonInputs,
    opened: Mutex<Vec<(String, PaimonTable)>>,
}

impl std::fmt::Debug for PaimonReads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PaimonReads")
            .field("opened", &self.lock().len())
            .finish_non_exhaustive()
    }
}

impl PaimonReads {
    pub(crate) fn new(inputs: PaimonInputs) -> Self {
        Self {
            inputs,
            opened: Mutex::new(Vec::new()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Vec<(String, PaimonTable)>> {
        self.opened.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn find(&self, key: &str) -> Option<PaimonTable> {
        self.lock()
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, t)| t.clone())
    }

    /// The table and snapshot the Paimon read `source` asks for.
    fn wanted(&self, source: &ReadSource) -> Result<Wanted, KrishivError> {
        let ReadSource::Files {
            paths,
            options,
            schema,
            ..
        } = source
        else {
            return Err(internal("a Paimon read that is not a read of files"));
        };
        // The table's schema is its own; a declared one is refused, not ignored.
        if schema.is_some() {
            return Err(unsupported("a user-specified schema on a Paimon read"));
        }
        let read = PaimonReadOptions::parse(options)?;
        let (store, root) = located(self.inputs.paths.as_ref(), paths, options, "Paimon")?;
        let key = format!("{}\u{0}{read:?}", table_key(&store, &root));
        Ok(Wanted { root, read, key })
    }

    /// The table `source` reads, opened on its first use in the query.
    ///
    /// # Errors
    /// A read this build refuses, or a table that cannot be opened.
    async fn open(&self, source: &ReadSource) -> Result<PaimonTable, KrishivError> {
        let wanted = self.wanted(source)?;
        if let Some(table) = self.find(&wanted.key) {
            return Ok(table);
        }
        let ReadSource::Files { options, .. } = source else {
            return Err(internal("a Paimon read that is not a read of files"));
        };
        let Wanted { root, read, key } = wanted;
        let io = self.inputs.io.clone();
        let stores = Arc::clone(&self.inputs.stores);
        let options = options.clone();
        let elsewhere = elsewhere(
            &self.inputs.config,
            self.inputs.confine,
            &self.inputs.policy,
            &self.inputs.principal,
        )?;
        // On the I/O runtime, as the scan is. Boxed: its type is nested too deeply for the compiler
        // to prove `Send` from the query's own future.
        let open =
            async move { PaimonTable::open(io, stores, options, &root, elsewhere, &read).await }
                .boxed();
        let table = crate::catalog::run_on(&self.inputs.runtime, open).await?;
        let mut opened = self.lock();
        // Another scan may have opened it meanwhile; the first one stays, so that every scan of
        // the query reads the same snapshot.
        if let Some((_, first)) = opened.iter().find(|(k, _)| *k == key) {
            return Ok(first.clone());
        }
        opened.push((key, table.clone()));
        Ok(table)
    }

    /// The columns of the table `source` reads (opening it).
    ///
    /// # Errors
    /// As [`Self::open`]; a column type without a Spark type.
    pub(crate) async fn columns(
        &self,
        source: &ReadSource,
    ) -> Result<Vec<TableColumn>, KrishivError> {
        fields_columns(self.open(source).await?.schema())
    }

    /// The columns of the table `source` writes to, with the length of a `CHAR(n)` or `VARCHAR(n)`.
    ///
    /// # Errors
    /// As [`Self::columns`].
    pub(crate) async fn target_columns(
        &self,
        source: &ReadSource,
    ) -> Result<Vec<StoreColumn>, KrishivError> {
        let table = self.open(source).await?;
        let schema = table.schema();
        let columns = fields_columns(schema)?;
        Ok(columns
            .into_iter()
            .zip(schema.fields())
            .map(|(c, field)| StoreColumn {
                char_varchar: field.metadata().get(CHAR_VARCHAR).map(ToString::to_string),
                ..StoreColumn::plain(c.name, c.data_type, c.nullable)
            })
            .collect())
    }

    /// Opens the table of a planned scan whose analyzed columns are `scanned`.
    ///
    /// # Errors
    /// As [`Self::open`]; `KRISHIV_UNSUPPORTED_FEATURE` when the table's columns are no longer
    /// the analyzed ones.
    pub(crate) async fn open_scanned(
        &self,
        source: &ReadSource,
        scanned: &arrow_schema::SchemaRef,
    ) -> Result<(), KrishivError> {
        let table = self.open(source).await?;
        same_columns(&fields_columns(table.schema())?, scanned, || {
            "reading a Paimon table after its schema changed (the catalog keeps the schema the \
             table was created with; create it again)"
                .to_owned()
        })
    }

    /// The provider of the scan of `source`, whose table was opened before planning.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a table this query did not open.
    pub(crate) fn provider(
        &self,
        source: &ReadSource,
    ) -> Result<Arc<dyn TableProvider>, KrishivError> {
        self.find(&self.wanted(source)?.key)
            .map(|t| Arc::new(t.writable(self.inputs.runtime.clone())) as Arc<dyn TableProvider>)
            .ok_or_else(|| internal("a Paimon scan whose table was not opened before planning"))
    }
}
