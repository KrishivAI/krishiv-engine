// SPDX-License-Identifier: Apache-2.0
//! `df.write.format("iceberg").save(path)`: an append to, or an overwrite of, the Iceberg table at a
//! path (design `0.4-iceberg-path-tables`). The rows are matched to the table's columns by name and
//! written by the table's own writer, as a declared catalog's table is ([`super::declared_writes`]).
//!
//! The order is the access rule: the path is qualified, the policy is asked for `MODIFY` on it and for
//! the store options, and only then is storage read. So a principal without the privilege gets the same
//! error whether or not a table is there.
//!
//! Not here: creating a table by its path (`errorifexists` and `ignore` are refused, a missing table is
//! `TABLE_OR_VIEW_NOT_FOUND`), `partitionBy` (the session does not know the table's partitioning, so it
//! cannot check the columns), `#` selectors.

use std::collections::BTreeMap;

use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_io::SaveMode;
use krishiv_plan::analyzer::Privilege;
use krishiv_sql::StatementClass;

use super::{InsertTarget, unsupported};
use crate::dataframe::DataFrame;
use crate::iceberg_paths;
use crate::session::Session;

impl Session {
    /// Saves `df` to the Iceberg table at `path`; with `dry` only checks that it could.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a mode, a `partitionBy` or a path this does not take; `42501`
    /// without `MODIFY` on the path; `TABLE_OR_VIEW_NOT_FOUND` when there is no table;
    /// [`Self::insert_rows`]' and [`Self::write_declared`]'s.
    pub(crate) async fn save_iceberg(
        &self,
        df: &DataFrame,
        path: &str,
        mode: &str,
        options: &BTreeMap<String, OptionValue>,
        partition_by: &[String],
        dry: bool,
    ) -> Result<(), KrishivError> {
        let overwrite = match SaveMode::parse(mode)? {
            SaveMode::Append => false,
            SaveMode::Overwrite => true,
            SaveMode::ErrorIfExists | SaveMode::Ignore => {
                return Err(unsupported(
                    "creating an iceberg table by its path: use mode append or overwrite on a \
                     table that exists",
                ));
            }
        };
        if path.is_empty() {
            return Err(iceberg_paths::no_path());
        }
        if !partition_by.is_empty() {
            return Err(unsupported(
                "partitionBy in a save to an iceberg table's path: the table's own partitioning \
                 is used",
            ));
        }
        let path = iceberg_paths::qualified(path, &|p| self.qualify_path(p))?;
        self.authorize_qualified_root(&path, &[Privilege::Modify], StatementClass::Write)
            .await?;
        let env = self.query_env();
        self.authorize_store_options(
            StatementClass::Write,
            &env.config,
            options.keys().map(String::as_str),
        )
        .await?;
        let Some(target) = self.path_target(&path, &env).await? else {
            return Err(self.declared_not_found(&iceberg_paths::relation(&path)));
        };
        let (name, table) = target.entry();
        let insert = InsertTarget {
            listed: &[],
            by_name: true,
            overwrite,
            statics: &[],
            dry,
            options: Some(options),
            delta_name: None,
            delta_writer_options: false,
            sql_options: &[],
            declared: Some(&target),
            view: None,
            written_before: &[],
        };
        self.ensure_declared_writable(&target, &env).await?;
        self.insert_rows(&name, &table, df, &insert).await?;
        Ok(())
    }
}
