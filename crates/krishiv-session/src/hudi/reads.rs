// SPDX-License-Identifier: Apache-2.0
//! [`HudiReads`], the Hudi tables one query reads (feature `hudi`): each opened once, before planning (see
//! the parent module).

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use futures::FutureExt as _;
use krishiv_common::error::KrishivError;
use krishiv_connectors_hudi::{HudiOpen, HudiReadOptions, HudiTable};
use krishiv_exec::planner::TableProvider;
use krishiv_plan::ReadSource;
use krishiv_plan::analyzer::TableColumn;

use super::HudiInputs;
use crate::table_root::{fields_columns, internal, located, same_columns, table_key, unsupported};

/// The Hudi tables of one query, by the table and the rows asked for.
pub(crate) struct HudiReads {
    inputs: HudiInputs,
    opened: Mutex<Vec<(String, HudiTable)>>,
}

impl std::fmt::Debug for HudiReads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HudiReads")
            .field("opened", &self.lock().len())
            .finish_non_exhaustive()
    }
}

impl HudiReads {
    pub(crate) fn new(inputs: HudiInputs) -> Self {
        Self {
            inputs,
            opened: Mutex::new(Vec::new()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Vec<(String, HudiTable)>> {
        self.opened.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn find(&self, key: &str) -> Option<HudiTable> {
        self.lock()
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, t)| t.clone())
    }

    /// The table `source` reads, opened on its first use in the query.
    ///
    /// # Errors
    /// A read this build refuses, or a table that cannot be opened.
    async fn open(&self, source: &ReadSource) -> Result<HudiTable, KrishivError> {
        let ReadSource::Files {
            paths,
            options,
            schema,
            time_travel,
            ..
        } = source
        else {
            return Err(internal("a Hudi read that is not a read of files"));
        };
        // The table's schema is its own; a declared one is refused, not ignored.
        if schema.is_some() {
            return Err(unsupported("a user-specified schema on a Hudi read"));
        }
        if time_travel.is_some() {
            return Err(unsupported(
                "a time travel clause on a Hudi read (the option as.of.instant reads an instant)",
            ));
        }
        let read = HudiReadOptions::parse(options)?;
        let (store, root) = located(self.inputs.paths.as_ref(), paths, options, "Hudi")?;
        let key = format!("{}\u{0}{read:?}", table_key(&store, &root));
        if let Some(table) = self.find(&key) {
            return Ok(table);
        }
        let (io, source) = (self.inputs.io.clone(), source.clone());
        let config = Arc::clone(&self.inputs.config);
        let worker_slots = self.inputs.slots;
        // Boxed: its type is nested too deeply for the compiler to prove `Send` from the query's own future.
        let open = async move {
            let from = HudiOpen {
                io,
                store,
                root,
                source,
                config: &config,
                worker_slots,
            };
            HudiTable::open(from, &read).await
        }
        .boxed();
        let table = crate::catalog::run_on(&self.inputs.runtime, open).await?;
        let mut opened = self.lock();
        // Another scan may have opened it meanwhile; the first one stays, so that every scan of the query
        // reads the same instant.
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

    /// Opens the table of a planned scan whose analyzed columns are `scanned`.
    ///
    /// # Errors
    /// As [`Self::open`]; `KRISHIV_UNSUPPORTED_FEATURE` when the table's columns are no longer the analyzed
    /// ones.
    pub(crate) async fn open_scanned(
        &self,
        source: &ReadSource,
        scanned: &arrow_schema::SchemaRef,
    ) -> Result<(), KrishivError> {
        let table = self.open(source).await?;
        same_columns(&fields_columns(table.schema())?, scanned, || {
            "reading a Hudi table after its schema changed (the catalog keeps the schema the table was \
             created with; create it again)"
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
        let ReadSource::Files { paths, options, .. } = source else {
            return Err(internal("a Hudi read that is not a read of files"));
        };
        // The planner reads a table with log files as two scans, which name themselves in the options.
        let asked = HudiTable::user_options(options);
        let read = HudiReadOptions::parse(&asked)?;
        let (store, root) = located(self.inputs.paths.as_ref(), paths, &asked, "Hudi")?;
        self.find(&format!("{}\u{0}{read:?}", table_key(&store, &root)))
            .map(|t| t.provider(options))
            .ok_or_else(|| internal("a Hudi scan whose table was not opened before planning"))
    }
}
