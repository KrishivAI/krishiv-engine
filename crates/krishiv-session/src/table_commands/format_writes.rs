// SPDX-License-Identifier: Apache-2.0
//! `df.write.format(name).save(path)` for a registered table format: append and overwrite by
//! position, and the options the format refuses.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::StreamExt;
use krishiv_common::error::{InsertColumnArityMismatchNotEnoughDataColumns, KrishivError};
use krishiv_common::secret::OptionValue;
use krishiv_exec::physical::TableWriteRequest;
use krishiv_exec::planner::{WriteMode, WriteRequest};
use krishiv_io::SaveMode;
use krishiv_plan::analyzer::{Privilege, TableColumn};
use krishiv_plan::{AttrId, BoundColumn, ReadSource, Scan};

use crate::dataframe::{Analysis, DataFrame};
use crate::functions::col;
use crate::session::Session;
use crate::store::StoreColumn;
use crate::table_format::QueryFormat;
use crate::table_root::unsupported;

/// Refuses the options that a write cannot follow: those that name a snapshot to read, a branch,
/// and the one that adds the query's new columns to the table.
fn shown(format: &str, path: &str) -> String {
    let path = path.strip_prefix("file:").unwrap_or(path);
    let path = path.trim_end_matches('/').to_owned();
    crate::call::quote_all(&[format.to_owned(), path])
}

fn target_scan(source: ReadSource, columns: &[TableColumn]) -> Scan {
    let output = (0_u64..)
        .zip(columns)
        .map(|(i, c)| BoundColumn {
            id: AttrId(i),
            name: c.name.clone(),
            data_type: c.data_type.clone(),
            nullable: c.nullable,
        })
        .collect();
    Scan {
        source,
        output,
        version: None,
        variant_requests: Vec::new(),
    }
}

/// Checks that the query's columns `given` can go into `table`'s by position.
fn check_columns(
    given: &[BoundColumn],
    table: &[StoreColumn],
    title: &str,
    shown: &str,
) -> Result<(), KrishivError> {
    if given.len() < table.len() {
        let names = |names: Vec<String>| {
            names
                .iter()
                .map(|n| crate::call::quote_all(std::slice::from_ref(n)))
                .collect::<Vec<_>>()
                .join(", ")
        };
        return Err(InsertColumnArityMismatchNotEnoughDataColumns {
            table_name: shown.to_owned(),
            table_columns: names(table.iter().map(|c| c.name.clone()).collect()),
            data_columns: names(given.iter().map(|c| c.name.clone()).collect()),
        }
        .into());
    }
    for (from, to) in given.iter().zip(table) {
        if !from.data_type.equals_ignore_nullability(&to.data_type) {
            return Err(unsupported(&format!(
                "writing the column {} of type {} into the column {} of type {} of the {title} \
                 table {shown} (columns go in by position, without a cast)",
                from.name,
                from.data_type.sql(),
                to.name,
                to.data_type.sql(),
            )));
        }
    }
    Ok(())
}

fn not_registered(format: &str) -> KrishivError {
    krishiv_common::error::InternalError {
        message: format!("a write to the {format} table format, which is not registered"),
    }
    .into()
}

impl Session {
    /// Writes the rows of `df` into the table of the registered format `format` in the folder
    /// `path`.
    ///
    /// # Errors
    /// `PATH_NOT_FOUND` when there is no table at `path`, in any mode;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for the modes `ignore` and `errorifexists` (the default), for
    /// an option the format's writes cannot follow and for a column of another type than the
    /// table's; `INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS` for too few columns; the
    /// policy's refusal; whatever the query or the write fails with.
    pub(crate) async fn save_format(
        &self,
        df: &DataFrame,
        format: &str,
        path: &str,
        mode: &str,
        options: &BTreeMap<String, OptionValue>,
    ) -> Result<(), KrishivError> {
        let mode = SaveMode::parse(mode)?;
        // Before the store is built from them and before the path is looked at.
        self.authorize_write_options(options, &BTreeMap::new())
            .await?;
        let qualified = self.qualify_path(path)?;
        // Before the path is looked at, so that a refused caller learns nothing about it.
        self.authorize_qualified_root(
            &qualified,
            &[Privilege::Modify],
            krishiv_sql::StatementClass::Write,
        )
        .await?;
        let a = df.action_analysis().await?;
        let QueryFormat { name, title, reads } = a
            .env
            .catalog
            .formats()
            .get(format)
            .ok_or_else(|| not_registered(format))?;
        let (name, title, reads) = (*name, *title, Arc::clone(reads));
        // A query that reads through a row filter or a column mask is never written out.
        crate::access::refuse_guarded_write(self, &a.analyzed)?;
        reads.check_write_options(options)?;
        let source = ReadSource::files(
            name,
            vec![OptionValue::from_user("path", &qualified)],
            options.clone(),
        );
        let table: Vec<StoreColumn> = reads
            .target_columns(&source)
            .await?
            .into_iter()
            .map(|c| StoreColumn {
                char_varchar: c.char_varchar,
                ..StoreColumn::plain(c.name, c.data_type, c.nullable)
            })
            .collect();
        let mode = match mode {
            SaveMode::Append => WriteMode::Append,
            SaveMode::Overwrite => WriteMode::Truncate,
            SaveMode::Ignore | SaveMode::ErrorIfExists => {
                return Err(unsupported(&format!(
                    "saving to a {title} table in a mode other than append and overwrite"
                )));
            }
        };
        let shown = shown(name, &qualified);
        check_columns(&a.analyzed.output, &table, title, &shown)?;
        let staged: Vec<String> = (0..a.analyzed.output.len())
            .map(|i| format!("__krishiv_c{i}"))
            .collect();
        let values = staged
            .iter()
            .zip(&table)
            .map(|(name, column)| {
                let value =
                    crate::char_write::checked(col(name), column, &a.env.analysis.conf, true)?;
                Ok(value.alias(&column.name))
            })
            .collect::<Result<Vec<_>, KrishivError>>()?;
        let a = df
            .to_df(staged.iter())
            .select(values)
            .action_analysis()
            .await?;
        // This analysis is the one that runs, and the policy may have changed since the first.
        crate::access::refuse_guarded_write(self, &a.analyzed)?;
        // The table is opened again in the analysis that is planned: a format's reads are one
        // query's, and its scan finds only the tables they opened.
        let reads = &a
            .env
            .catalog
            .formats()
            .get(format)
            .ok_or_else(|| not_registered(format))?
            .reads;
        let columns = reads.columns(&source).await?;
        // Options that hold a secret are for the store, not for the writer.
        let options = options
            .iter()
            .filter_map(|(k, v)| Some((k.clone(), v.as_plain()?.to_owned())))
            .collect();
        self.run_format_write(&a, target_scan(source, &columns), mode, options, shown)
            .await
            .map_err(crate::char_write::map_error)
    }

    /// Runs the query `a` into the table `scan` reads, as one commit.
    async fn run_format_write(
        &self,
        a: &Analysis,
        scan: Scan,
        mode: WriteMode,
        options: BTreeMap<String, String>,
        shown: String,
    ) -> Result<(), KrishivError> {
        let (_, physical) = self.physical(&a.analyzed, &a.env).await?;
        let mut request = WriteRequest::new(mode, shown, Arc::clone(physical.schema()));
        request.options = options;
        super::row_level::apply_idempotency_key(&a.env.config, &mut request.options)?;
        request.write_id = Some(crate::session::job_uuid());
        let plan = physical.map(|p| p.into_table_write(scan, TableWriteRequest::Write(request)));
        let mut stream = Box::pin(self.run(&plan, &a.env)).await?;
        while let Some(batch) = stream.next().await {
            batch?;
        }
        drop(stream);
        self.refresh_files();
        Ok(())
    }
}
