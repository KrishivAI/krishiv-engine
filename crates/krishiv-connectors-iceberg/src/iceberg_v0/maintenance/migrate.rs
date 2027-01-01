// SPDX-License-Identifier: Apache-2.0
//! The `migrate` procedure as Iceberg 1.12.0's `MigrateTableProcedure`: a file table of the session catalog becomes an
//! Iceberg table of the same name over the same files. No file is copied or deleted.
//!
//! The source is first renamed to a backup, then the new table is staged and appears with its files in one commit.
//! What follows a failure depends on that commit:
//! * before it is sent, or when the catalog did not apply it: the backup gets its old name back;
//! * when nobody can tell whether it was applied: nothing is renamed or dropped, since the new table may exist, and
//!   the error names the backup;
//! * after it succeeded, nothing fails the call any more; `drop_backup` then drops the backup's catalog entry.
//!
//! A call dropped midway follows the same rules. The catalog's part is [`MigrateTables`]; a catalog without one
//! refuses the call as Spark refuses it for a table outside the session catalog. Deliberate differences from Java: a
//! view and an empty `backup_table_name` get a text of their own.
//!
//! Goldens: `tests/fixtures/iceberg-1.12.0/snapshot-migrate/`.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use iceberg::spec::TableMetadata;
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::{
    ErrorClass, KrishivError, KrishivIcebergCommitStateUnknown, KrishivIcebergMigrateNotRestored,
};
use krishiv_plan::analyzer::BoxFuture;
use krishiv_plan::procedure::{AbsentSource, ProcedureContext, ProcedureSource, ProcedureValue};

use super::super::commit::{CommitOutcome, CommitTable};
use super::super::sink::io_clock;
use super::add_files::{self, Request, SourceTable, Target, argument, identifier};
use super::snapshot::{
    NewTable, check_mapping, checked_source, parallelism, string_map, table_argument,
    with_source_columns,
};
use super::{ProcedureTables, refuse_migrate};

/// The source's properties the new table does not take over: they describe the source's own storage.
const NOT_COPIED: [&str; 4] = [
    "path",
    "transient_lastDdlTime",
    "serialization.format",
    "location",
];

/// How a catalog sets one of its file tables aside for `migrate`.
pub trait MigrateTables: fmt::Debug + Send + Sync {
    /// Renames the table `source` to `backup`, a bare name in the same namespace, in one atomic step that applies only
    /// while the table is still the one `source` describes.
    ///
    /// The new table takes the source's old location. A backup whose files lie in a folder the catalog manages must
    /// therefore not stay there, or dropping the backup would delete the new table's files: such a folder moves with
    /// the name.
    ///
    /// # Cancellation
    /// Dropping the future before it returns leaves the table under its old name, as after a failure.
    ///
    /// # Errors
    /// The catalog's failure; the table keeps its old name.
    fn back_up<'a>(
        &'a self,
        source: &'a ProcedureSource,
        backup: &'a str,
    ) -> BoxFuture<'a, Result<BackUp, KrishivError>>;
}

/// The answer of [`MigrateTables::back_up`].
#[derive(Debug, Clone)]
pub enum BackUp {
    /// The table has the backup's name now.
    Done(Arc<dyn BackedUp>),
    /// The table is gone, or is no longer the one the call read.
    Missing,
    /// A table or view has the backup's name already.
    Exists,
}

/// A table that has its backup name.
pub trait BackedUp: fmt::Debug + Send + Sync {
    /// The table as it is now: the location and the partitions' folders are those after the rename.
    fn source(&self) -> &ProcedureSource;

    /// Gives the table its old name, and its files their old folder, back. Never replaces a table that has the old
    /// name by then. The old folder may hold metadata files that the failed call wrote.
    ///
    /// # Errors
    /// The catalog's failure; the table keeps the backup's name.
    fn restore(&self) -> BoxFuture<'_, Result<(), KrishivError>>;

    /// Drops the catalog entry of the backup. Never deletes a file: the new table reads them.
    ///
    /// # Errors
    /// The catalog's failure; the backup stays.
    fn drop_entry(&self) -> BoxFuture<'_, Result<(), KrishivError>>;
}

/// The location a call gives the new table: the `location` key of `properties`.
pub(super) fn location(args: &[ProcedureValue]) -> Option<String> {
    string_map(args.get(1))
        .iter()
        .rev()
        .find(|(k, _)| k == "location")
        .map(|(_, v)| v.clone())
}

/// Runs the procedure; the number of files the new table starts with.
pub(super) async fn run(
    tables: &dyn ProcedureTables,
    ctx: &ProcedureContext,
    args: &[ProcedureValue],
) -> Result<i64, KrishivError> {
    let Some(catalog) = tables.migration() else {
        return Err(refuse_migrate(args, &ctx.catalog));
    };
    let table = table_argument(args, 0, "table")?;
    if ctx.source.is_none()
        && let Some(AbsentSource::OtherCatalog(other)) = &ctx.absent_source
    {
        return Err(refuse_migrate(args, other));
    }
    let source = checked_source(ctx, table, "migrate")?;
    let parallelism = parallelism(args.get(4))?;
    let names = Names::new(table, source, args.get(3))?;
    let (new_table, own_mapping) = new_table(source, location(args), string_map(args.get(1)));
    let request = Request {
        source: table.to_owned(),
        filter: Vec::new(),
        check_duplicates: false,
        ignore_missing_files: matches!(args.get(5), Some(ProcedureValue::Boolean(true))),
        parallelism,
    };

    let backed = match catalog.back_up(source, &names.backup).await? {
        BackUp::Done(backed) => backed,
        BackUp::Missing => {
            return Err(argument(format!(
                "Cannot find source table '{}'",
                names.shown
            )));
        }
        BackUp::Exists => return Err(names.exists()),
    };
    let mut guard = Guard {
        backed: Some(Arc::clone(&backed)),
        sent: Arc::new(AtomicBool::new(false)),
        names,
    };
    let sent = Arc::clone(&guard.sent);
    match create(tables, &request, new_table, own_mapping, &backed, sent).await {
        Ok(files) => {
            guard.backed = None;
            if matches!(args.get(2), Some(ProcedureValue::Boolean(true)))
                && let Err(e) = backed.drop_entry().await
            {
                // The migration is done: an error here would say that it is not.
                tracing::warn!(
                    "{} was migrated, but its backup {} could not be dropped: {e}",
                    guard.names.shown,
                    guard.names.shown_backup
                );
            }
            Ok(files)
        }
        Err(e) => Err(guard.failed(e).await),
    }
}

/// Makes the new table with the files of `backed`. Nothing can fail once the commit is known to be applied.
async fn create(
    tables: &dyn ProcedureTables,
    request: &Request,
    new_table: NewTable,
    own_mapping: Option<String>,
    backed: &Arc<dyn BackedUp>,
    sent: Arc<AtomicBool>,
) -> Result<i64, KrishivError> {
    let staged = tables.stage_table(&request.source, new_table).await?;
    let (committer, io, clock) = staged.maintenance_parts(io_clock)?;
    let committer = Sent {
        inner: committer,
        sent,
    };
    let meta = committer.load(true).await?;
    check_mapping(
        own_mapping,
        meta.current_schema(),
        "migrate",
        &request.source,
    )?;
    let target = Target {
        registered: &staged.registered,
        table: &committer,
        io: &io,
        clock: clock.as_ref(),
        max_metadata_bytes: staged.max_metadata_bytes,
    };
    let source = SourceTable::from(backed.source());
    let added = add_files::import_table(&target, &meta, request, &source).await?;
    Ok(added.files)
}

/// The names a call uses.
#[derive(Debug)]
struct Names {
    /// The backup's bare name.
    backup: String,
    /// The source with its namespace, for messages.
    shown: String,
    /// The backup with its namespace, for messages.
    shown_backup: String,
}

impl Names {
    fn new(
        table: &str,
        source: &ProcedureSource,
        backup: Option<&ProcedureValue>,
    ) -> Result<Self, KrishivError> {
        let name = identifier(table).pop().unwrap_or_default();
        let backup = match backup {
            Some(ProcedureValue::String(b)) if b.is_empty() => {
                return Err(argument(
                    "Cannot handle an empty identifier for argument backup_table_name",
                ));
            }
            Some(ProcedureValue::String(b)) => b.clone(),
            _ => format!("{name}_BACKUP_"),
        };
        // `source.name` ends with the name as written; what is before it is the namespace.
        let namespace = source.name.strip_suffix(name.as_str()).unwrap_or_default();
        let names = Self {
            shown: source.name.clone(),
            shown_backup: format!("{namespace}{backup}"),
            backup,
        };
        if names.backup.eq_ignore_ascii_case(&name) {
            return Err(names.exists());
        }
        Ok(names)
    }

    fn exists(&self) -> KrishivError {
        argument(format!(
            "Cannot rename {} as {} for backup. The backup table already exists.",
            self.shown, self.shown_backup
        ))
    }
}

/// The table to stage, and its name mapping when that is made here and not the caller's or the source's.
fn new_table(
    source: &ProcedureSource,
    location: Option<String>,
    call: &[(String, String)],
) -> (NewTable, Option<String>) {
    let mut properties: BTreeMap<String, String> = source
        .properties
        .iter()
        .filter(|(k, _)| !NOT_COPIED.contains(&k.as_str()))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    properties.extend(call.iter().cloned());
    properties.insert("migrated".to_owned(), "true".to_owned());
    let location = location
        .filter(|l| !l.is_empty())
        .unwrap_or_else(|| source.location.clone());
    with_source_columns(source, Some(location), properties)
}

/// The staged table's committer, which notes that a request was sent.
struct Sent {
    inner: Arc<dyn CommitTable>,
    sent: Arc<AtomicBool>,
}

#[async_trait]
impl CommitTable for Sent {
    fn name(&self) -> String {
        self.inner.name()
    }

    async fn commit(
        &self,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> CommitOutcome {
        self.sent.store(true, Ordering::Release);
        self.inner.commit(requirements, updates).await
    }

    async fn load(&self, all_snapshots: bool) -> Result<TableMetadata, KrishivError> {
        self.inner.load(all_snapshots).await
    }

    async fn load_located(
        &self,
        all_snapshots: bool,
    ) -> Result<(TableMetadata, Option<String>), KrishivError> {
        self.inner.load_located(all_snapshots).await
    }
}

/// Gives the backup its old name back when the call ends without the new table.
struct Guard {
    /// The backup; `None` once its fate is settled.
    backed: Option<Arc<dyn BackedUp>>,
    /// Whether a commit request was sent.
    sent: Arc<AtomicBool>,
    names: Names,
}

impl Guard {
    /// The error of a call that failed with `error`, after the backup has its old name back unless the new table may
    /// exist.
    async fn failed(mut self, error: KrishivError) -> KrishivError {
        let Some(backed) = self.backed.take() else {
            return error;
        };
        if error.error_class() == ErrorClass::KrishivIcebergCommitStateUnknown {
            return unknown_outcome(error, &self.names.shown_backup);
        }
        // Any other error says that no request is in the table. One that had no answer creates a table, which fails
        // once the source has the name again.
        let restored = match tokio::runtime::Handle::try_current() {
            // In a task of its own, so that a call dropped here does not leave the rename half done.
            Ok(runtime) => {
                let kept = krishiv_exec::kept();
                let task = runtime.spawn(async move {
                    let _kept = kept;
                    backed.restore().await
                });
                match task.await {
                    Ok(Ok(())) => return error,
                    Ok(Err(e)) => e.to_string(),
                    Err(e) => e.to_string(),
                }
            }
            Err(_) => match backed.restore().await {
                Ok(()) => return error,
                Err(e) => e.to_string(),
            },
        };
        KrishivError::from(KrishivIcebergMigrateNotRestored {
            table: self.names.shown.clone(),
            backup: self.names.shown_backup.clone(),
            message: error.message().to_owned(),
            reason: restored,
        })
        .with_cause(error)
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        let Some(backed) = self.backed.take() else {
            return;
        };
        let (shown, backup) = (self.names.shown.clone(), self.names.shown_backup.clone());
        if self.sent.load(Ordering::Acquire) {
            tracing::warn!(
                "the migration of {shown} was stopped after its commit was sent: if the table does not exist, rename \
                 {backup} back"
            );
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            tracing::warn!("the migration of {shown} was stopped: the table is now {backup}");
            return;
        };
        // A statement that is cancelled is not ended while its table has the wrong name.
        let kept = krishiv_exec::kept();
        runtime.spawn(async move {
            let _kept = kept;
            if let Err(e) = backed.restore().await {
                tracing::warn!(
                    "the migration of {shown} was stopped and the table, now {backup}, could not be renamed back: {e}"
                );
            }
        });
    }
}

/// `error`, a commit with an unknown outcome, with the backup named.
fn unknown_outcome(error: KrishivError, backup: &str) -> KrishivError {
    let parameter = |name: &str| {
        error
            .message_parameters()
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, v)| v.clone())
            .unwrap_or_default()
    };
    KrishivError::from(KrishivIcebergCommitStateUnknown {
        table: parameter("table"),
        snapshot_id: parameter("snapshotId"),
        write_id: parameter("writeId"),
        reason: format!(
            "{}; the table from before the migration is kept as {backup}: rename it back only if the migrated table \
             does not exist",
            parameter("reason")
        ),
    })
    .with_cause(error)
}

#[cfg(test)]
#[path = "migrate_tests.rs"]
mod tests;
