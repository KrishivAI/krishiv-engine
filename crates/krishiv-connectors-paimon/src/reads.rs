// SPDX-License-Identifier: Apache-2.0
//! [`PaimonFormat`], Paimon tables as a session table format (ADR 0087), registered with
//! `SessionBuilder::table_format`. Each query opens every table it reads once, before planning.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use async_trait::async_trait;
use futures::FutureExt as _;
use krishiv_common::{
    error::{InternalError, KrishivError},
    secret::OptionValue,
};
use krishiv_exec::planner::TableProvider;
use krishiv_plan::{ReadSource, analyzer::TableColumn};
use krishiv_session::table_format::{
    TableFormat, TableFormatInputs, TableFormatReads, fields_columns, same_columns, table_key,
    unsupported,
};
use krishiv_types::arrow::SPARK_METADATA_KEY;
use url::Url;

use crate::{PaimonReadOptions, PaimonTable};

/// The field metadata that holds the declared type of a `CHAR(n)` or `VARCHAR(n)` column.
const CHAR_VARCHAR: &str = "__CHAR_VARCHAR_TYPE_STRING";

/// The format `paimon`: tables read and written by path, and the tables of a declared warehouse.
#[derive(Debug, Default, Clone, Copy)]
pub struct PaimonFormat;

impl TableFormat for PaimonFormat {
    fn name(&self) -> &'static str {
        "paimon"
    }

    fn title(&self) -> &'static str {
        "Paimon"
    }

    fn reads(&self, inputs: TableFormatInputs) -> Arc<dyn TableFormatReads> {
        Arc::new(PaimonReads {
            inputs,
            opened: Mutex::new(Vec::new()),
        })
    }
}

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

/// Where a Paimon read finds its table, and which snapshot it reads.
struct Wanted {
    root: Url,
    read: PaimonReadOptions,
    /// The query-local key: the table and the snapshot asked for.
    key: String,
}

/// The Paimon tables of one query, by [`Wanted::key`].
struct PaimonReads {
    inputs: TableFormatInputs,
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
        let (store, root) = self.inputs.located(paths, options, "Paimon")?;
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
        let elsewhere = self.inputs.elsewhere()?;
        // On the I/O runtime, as the scan is. Boxed: its type is nested too deeply for the compiler
        // to prove `Send` from the query's own future.
        let open =
            async move { PaimonTable::open(io, stores, options, &root, elsewhere, &read).await }
                .boxed();
        let table = self.inputs.run(open).await?;
        let mut opened = self.lock();
        // Another scan may have opened it meanwhile; the first one stays, so that every scan of
        // the query reads the same snapshot.
        if let Some((_, first)) = opened.iter().find(|(k, _)| *k == key) {
            return Ok(first.clone());
        }
        opened.push((key, table.clone()));
        Ok(table)
    }
}

#[async_trait]
impl TableFormatReads for PaimonReads {
    async fn columns(&self, source: &ReadSource) -> Result<Vec<TableColumn>, KrishivError> {
        fields_columns(self.open(source).await?.schema())
    }

    async fn target_columns(&self, source: &ReadSource) -> Result<Vec<TableColumn>, KrishivError> {
        let table = self.open(source).await?;
        let schema = table.schema();
        let columns = fields_columns(schema)?;
        columns
            .into_iter()
            .zip(schema.fields())
            .map(|(c, field)| {
                // Spark's field metadata travels in one Arrow key.
                let metadata = field
                    .metadata()
                    .get(SPARK_METADATA_KEY)
                    .map(|json| krishiv_types::parse_metadata(json))
                    .transpose()?;
                let char_varchar = metadata
                    .as_ref()
                    .and_then(|m| m.as_map().get(CHAR_VARCHAR))
                    .and_then(|v| v.as_str())
                    .map(str::to_owned);
                Ok(TableColumn { char_varchar, ..c })
            })
            .collect()
    }

    async fn open_scanned(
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

    fn provider(&self, source: &ReadSource) -> Result<Arc<dyn TableProvider>, KrishivError> {
        self.find(&self.wanted(source)?.key)
            .map(|t| Arc::new(t.writable(self.inputs.runtime.clone())) as Arc<dyn TableProvider>)
            .ok_or_else(|| internal("a Paimon scan whose table was not opened before planning"))
    }

    fn read_only_provider(
        &self,
        source: &ReadSource,
    ) -> Result<Arc<dyn TableProvider>, KrishivError> {
        self.find(&self.wanted(source)?.key)
            .map(|t| Arc::new(t) as Arc<dyn TableProvider>)
            .ok_or_else(|| internal("a Paimon scan whose table was not opened before planning"))
    }

    // A write commits to the table as the catalog of its folder names it: a time-travel read
    // option would name a snapshot, and a branch another table.
    fn check_write_options(
        &self,
        options: &BTreeMap<String, OptionValue>,
    ) -> Result<(), KrishivError> {
        for (key, value) in options {
            let k = key.to_ascii_lowercase();
            let merge = k == "write.merge-schema"
                && !value
                    .as_plain()
                    .is_some_and(|v| v.trim().eq_ignore_ascii_case("false"));
            if k.starts_with("scan.") || k.starts_with("incremental-") || k == "branch" || merge {
                return Err(unsupported(&format!(
                    "the option {key} on a write to a Paimon table"
                )));
            }
        }
        Ok(())
    }
}
