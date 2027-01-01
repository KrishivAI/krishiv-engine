// SPDX-License-Identifier: Apache-2.0
//! The table a delta-spark command names (`VACUUM`, `DESCRIBE HISTORY`, `DESCRIBE DETAIL`): a path
//! string, `` delta.`path` `` or a catalog name (design `0.4-delta-D1.md` §3.2, §4).

use std::path::PathBuf;

use krishiv_common::error::DeltaTableOnlyOperation;
use krishiv_plan::ReadSource;
use krishiv_sql::ast::DeltaTarget;

use super::delta_writes::delta_source;
use super::files::is_absolute_path;
use super::*;
use crate::delta::DELTA;

/// A command's table, located and allowed; its log is not read yet.
pub(super) struct DeltaCommandTable {
    /// The read of the table's files.
    pub(super) source: ReadSource,
    /// `namespace.table` of a catalog table; `None` for a path, which errors name by its root.
    pub(super) name: Option<String>,
    /// The canonical local directory the access check allowed, for a table named by a local
    /// path. A command that deletes files refuses a table that opened anywhere else.
    pub(super) authorized: Option<PathBuf>,
    /// How the refusal of a table that is not Delta names it.
    shown: String,
}

impl DeltaCommandTable {
    /// delta-spark's refusal of `operation` on something that is not a Delta table.
    pub(super) fn not_delta(&self, operation: &str) -> KrishivError {
        DeltaTableOnlyOperation {
            table_name: self.shown.clone(),
            operation: operation.to_owned(),
        }
        .into()
    }
}

impl Session {
    /// Locates the table `target` names for the command `operation` and asks `privilege` on a root
    /// named by path: the statement's own check knows a string by its text and `` delta.`p` `` as a
    /// table name, not where the path leads. A catalog table needs no second question.
    ///
    /// # Errors
    /// The name's checks and `TABLE_OR_VIEW_NOT_FOUND`; the refusal of a view;
    /// `DELTA_TABLE_ONLY_OPERATION` for a catalog table of another format; the access refusal.
    pub(super) async fn delta_command_table(
        &self,
        target: &DeltaTarget,
        operation: &str,
        privilege: Privilege,
        class: StatementClass,
        env: &QueryEnv,
    ) -> Result<DeltaCommandTable, KrishivError> {
        let path = match target {
            DeltaTarget::Path { path, .. } => path.clone(),
            DeltaTarget::Table(written) => {
                let name = self.table_name(written, env)?;
                match crate::access::ddl_parts(written, env)?.as_slice() {
                    [format, path]
                        if format.eq_ignore_ascii_case(DELTA)
                            && is_absolute_path(path)
                            && self
                                .state
                                .catalog
                                .store
                                .table(&name.namespace, &name.name)
                                .is_none()
                            && !self.temp_entry_of(&name, env) =>
                    {
                        path.clone()
                    }
                    _ => return self.delta_catalog_table(&name, operation, privilege, env),
                }
            }
        };
        let qualified = self.qualify_path(&path)?;
        let authorized = match qualified.strip_prefix("file:") {
            Some(local) => {
                let local = krishiv_exec::files::native_path(local);
                let checked = self.authorize_path(&local, &[privilege], class).await?;
                Some(checked.path)
            }
            None => {
                self.authorize_qualified_root(&qualified, &[privilege], class)
                    .await?;
                None
            }
        };
        Ok(DeltaCommandTable {
            authorized,
            source: delta_source(&qualified),
            name: None,
            shown: path_shown(&qualified),
        })
    }

    fn delta_catalog_table(
        &self,
        name: &TableName,
        operation: &str,
        privilege: Privilege,
        env: &QueryEnv,
    ) -> Result<DeltaCommandTable, KrishivError> {
        let table = if privilege == Privilege::Select {
            self.table_for_read_command(name, operation, env)?
        } else {
            self.table_for_write(name, operation, env)?
        };
        let found = DeltaCommandTable {
            authorized: None,
            source: crate::catalog::table_source(&table),
            name: Some(format!("{}.{}", table.namespace, table.name)),
            shown: name.quoted(),
        };
        if delta::is_delta_table(&table) {
            Ok(found)
        } else {
            Err(found.not_delta(operation))
        }
    }
}

/// Whether `e` says that there is no Delta table where one was looked for.
pub(super) fn is_missing_delta(e: &KrishivError) -> bool {
    matches!(
        e.error_class().name(),
        "DELTA_TABLE_NOT_FOUND" | "PATH_NOT_FOUND"
    )
}

/// How errors name the table at `qualified`: URL credentials are redacted.
fn path_shown(qualified: &str) -> String {
    format!(
        "delta.`{}`",
        krishiv_common::secret::OptionValue::from_user("path", qualified)
    )
}

#[cfg(test)]
mod tests {
    use super::path_shown;

    #[test]
    fn a_path_is_shown_without_its_credentials() {
        let shown = path_shown("s3://someuser:hunter2@bucket/t");
        assert!(!shown.contains("hunter2"), "{shown}");
        assert!(shown.contains("bucket/t"), "{shown}");
        assert_eq!(path_shown("file:/tmp/t"), "delta.`file:/tmp/t`");
    }
}
