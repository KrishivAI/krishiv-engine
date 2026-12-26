// SPDX-License-Identifier: Apache-2.0
//! `df.write.format("paimon").save(path)` (feature `paimon`), as paimon-spark 2.1.1 does it on
//! Spark 4.1 (a real run of its save modes): the table must exist, for a save by path never makes
//! one; only `append` and `overwrite` are supported, and `overwrite` replaces the whole table,
//! whatever `partitionOverwriteMode` says. The columns go in by position, with the types the table
//! has: their names are not compared, a column after the table's last one is dropped, and
//! `partitionBy` is not looked at (the table's own partitioning counts).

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
use crate::paimon::PAIMON;
use crate::session::Session;
use crate::store::StoreColumn;
use crate::table_root::unsupported;

/// Refuses the options that a write cannot follow: those that name a snapshot to read, a branch,
/// and the one that adds the query's new columns to the table.
fn refuse_options(options: &BTreeMap<String, OptionValue>) -> Result<(), KrishivError> {
    for (key, value) in options {
        let key = key.to_ascii_lowercase();
        let merges = key == "write.merge-schema"
            && !value
                .as_plain()
                .is_some_and(|v| v.trim().eq_ignore_ascii_case("false"));
        if key.starts_with("scan.") || key.starts_with("incremental-") || key == "branch" || merges
        {
            return Err(unsupported(&format!(
                "the option {key} on a write to a Paimon table"
            )));
        }
    }
    Ok(())
}

/// The name of the table in the folder `path`, as errors show it: `` `paimon`.`/out/wh/t` ``.
fn shown(path: &str) -> String {
    let path = path.strip_prefix("file:").unwrap_or(path);
    let path = path.trim_end_matches('/').to_owned();
    crate::call::quote_all(&[PAIMON.to_owned(), path])
}

/// The scan that names a write's target.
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
                "writing the column {} of type {} into the column {} of type {} of the Paimon \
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

impl Session {
    /// Writes the rows of `df` into the Paimon table in the folder `path`.
    ///
    /// # Errors
    /// `PATH_NOT_FOUND` when there is no table at `path`, in any mode;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for the modes `ignore` and `errorifexists` (the default), for
    /// an option a write cannot follow and for a column of another type than the table's;
    /// `INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS` for too few columns; the policy's
    /// refusal; whatever the query or the write fails with.
    pub(crate) async fn save_paimon(
        &self,
        df: &DataFrame,
        path: &str,
        mode: &str,
        options: &BTreeMap<String, OptionValue>,
    ) -> Result<(), KrishivError> {
        let mode = SaveMode::parse(mode)?;
        refuse_options(options)?;
        let qualified = self.qualify_path(path)?;
        // Before the path is looked at, so that a refused caller learns nothing about it.
        self.authorize_qualified_root(
            &qualified,
            &[Privilege::Modify],
            krishiv_sql::StatementClass::Write,
        )
        .await?;
        let source = ReadSource::files(
            PAIMON,
            vec![OptionValue::from_user("path", &qualified)],
            options.clone(),
        );
        let a = df.action_analysis().await?;
        let table = a.env.catalog.paimon().target_columns(&source).await?;
        let mode = match mode {
            SaveMode::Append => WriteMode::Append,
            SaveMode::Overwrite => WriteMode::Truncate,
            SaveMode::Ignore | SaveMode::ErrorIfExists => {
                return Err(unsupported(
                    "saving to a Paimon table in a mode other than append and overwrite",
                ));
            }
        };
        let shown = shown(&qualified);
        check_columns(&a.analyzed.output, &table, &shown)?;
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
        let columns = a.env.catalog.paimon().columns(&source).await?;
        // Options that hold a secret are for the store, not for the writer.
        let options = options
            .iter()
            .filter_map(|(k, v)| Some((k.clone(), v.as_plain()?.to_owned())))
            .collect();
        self.run_paimon_write(&a, target_scan(source, &columns), mode, options, shown)
            .await
    }

    /// Runs the query `a` into the table `scan` reads, as one commit.
    async fn run_paimon_write(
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
