// SPDX-License-Identifier: Apache-2.0
//! Commits into, and creation of, the Iceberg tables of a declared `sql` catalog with `option.write = true` (`ice-sql-4`): the
//! connector writes the new metadata file, and [`SqlPointerStore`] moves the table's row from the file the commit
//! read to the new one, in one SQLite transaction ([`IcebergSqlCatalog::swap`]).
//!
//! What a swap answers decides whether the connector may delete the new metadata file:
//!
//! - the row moved: `Swapped`;
//! - the row names another file than the commit's base: `Conflict`, and the connector rebases;
//! - the COMMIT itself failed (an I/O error, a full disk), or the call did not finish: `Unknown`. The row may name
//!   the new file, so the connector keeps it and reads the table again;
//! - anything before the COMMIT (the file is locked or read-only, the table is gone): `Failed`, nothing changed.
//!
//! A new table's row ([`TableCreator`]) follows the same rules; after a COMMIT that failed the row is read again, as
//! nothing else in the connector would look.
//!
//! [`IcebergSqlCatalog::swap`]: crate::iceberg_sql::IcebergSqlCatalog::swap

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::pointer_store::spec::TableMetadata;
use krishiv_connectors_iceberg::pointer_store::{
    Pointer, PointerStore, Proposed, SwapOutcome, TableCreator,
};

use super::sql::{Inner, is};

/// The row of one table, as the connector's commit sees it.
pub(super) struct SqlPointerStore {
    pub(super) catalog: Arc<Inner>,
    pub(super) namespace: Vec<String>,
    pub(super) table: String,
    /// The table's name in errors.
    pub(super) relation: String,
    /// The catalog's epoch, moved by a commit so plans over the old snapshot are analyzed again.
    pub(super) epoch: Arc<AtomicU64>,
}

#[async_trait]
impl PointerStore for SqlPointerStore {
    fn name(&self) -> String {
        self.relation.clone()
    }

    async fn current(&self) -> Result<Pointer, KrishivError> {
        let (catalog, namespace, table) = (
            Arc::clone(&self.catalog),
            self.namespace.clone(),
            self.table.clone(),
        );
        let location = tokio::task::spawn_blocking(move || {
            let entry = catalog.file()?.load_table(&namespace, &table)?;
            catalog.metadata_location(entry, &namespace, &table)
        })
        .await
        .map_err(|e| {
            self.catalog
                .failure(&self.relation, format!("the read did not finish ({e})"))
        })??;
        PointerStore::check_location(self, &location)?;
        Ok(Pointer::new(location, None))
    }

    fn check_location(&self, location: &str) -> Result<(), KrishivError> {
        self.catalog.check_location(location, &self.relation)
    }

    async fn swap(&self, base: &Pointer, new: Proposed<'_>) -> SwapOutcome {
        let (catalog, namespace, table, epoch) = (
            Arc::clone(&self.catalog),
            self.namespace.clone(),
            self.table.clone(),
            Arc::clone(&self.epoch),
        );
        let (expected, next) = (base.location.clone(), new.location.to_owned());
        let snapshot_id = new.metadata.current_snapshot_id();
        let joined = tokio::task::spawn_blocking(move || {
            let file = match catalog.file() {
                Ok(file) => file,
                Err(e) => return SwapOutcome::Failed(e),
            };
            let outcome = match file.swap(&namespace, &table, &expected, &next, snapshot_id) {
                Ok(()) => SwapOutcome::Swapped,
                Err(e) if e.may_have_moved => SwapOutcome::Unknown(e.error.to_string()),
                Err(e) if is(&e.error, "KRISHIV_ICEBERG_COMMIT_CONFLICT") => SwapOutcome::Conflict,
                Err(e) => SwapOutcome::Failed(e.error),
            };
            // Here and not after the await: the row has moved even when the caller stopped waiting.
            if matches!(outcome, SwapOutcome::Swapped | SwapOutcome::Unknown(_)) {
                epoch.fetch_add(1, Ordering::SeqCst);
            }
            outcome
        })
        .await;
        joined.unwrap_or_else(|e| SwapOutcome::Unknown(format!("the commit did not finish ({e})")))
    }
}

impl SqlPointerStore {
    /// Adds the row of a new table whose first metadata file is `location`.
    fn add(
        catalog: &Inner,
        namespace: &[String],
        table: &str,
        relation: &str,
        location: &str,
    ) -> SwapOutcome {
        let file = match catalog.file() {
            Ok(file) => file,
            Err(e) => return SwapOutcome::Failed(e),
        };
        match file.add(namespace, table, location) {
            Ok(()) => SwapOutcome::Swapped,
            Err(e) if e.may_have_moved => {
                let unknown = |why: &str| {
                    tracing::warn!(table = relation, error = %e.error, "the commit of a new table failed: {why}");
                    SwapOutcome::Unknown(e.error.to_string())
                };
                match file.load_table(namespace, table) {
                    // A writer may have committed to the new table already: then its first file is the previous one.
                    Ok(row)
                        if [&row.metadata_location, &row.previous_metadata_location]
                            .iter()
                            .any(|l| l.as_deref() == Some(location)) =>
                    {
                        SwapOutcome::Swapped
                    }
                    Ok(_) => unknown("the table has other metadata"),
                    Err(_) => unknown("the table could not be read back"),
                }
            }
            Err(e) if is(&e.error, "TABLE_OR_VIEW_ALREADY_EXISTS") => SwapOutcome::Conflict,
            Err(e) => SwapOutcome::Failed(e.error),
        }
    }
}

#[async_trait]
impl TableCreator for SqlPointerStore {
    fn name(&self) -> String {
        self.relation.clone()
    }

    fn check_location(&self, location: &str) -> Result<(), KrishivError> {
        PointerStore::check_location(self, location)
    }

    async fn create(&self, location: &str, _metadata: &TableMetadata) -> SwapOutcome {
        let (catalog, namespace, table, relation, epoch) = (
            Arc::clone(&self.catalog),
            self.namespace.clone(),
            self.table.clone(),
            self.relation.clone(),
            Arc::clone(&self.epoch),
        );
        let location = location.to_owned();
        let joined = tokio::task::spawn_blocking(move || {
            let outcome = Self::add(&catalog, &namespace, &table, &relation, &location);
            // Here and not after the await, as for a swap.
            if !matches!(outcome, SwapOutcome::Failed(_)) {
                epoch.fetch_add(1, Ordering::SeqCst);
            }
            outcome
        })
        .await;
        joined.unwrap_or_else(|e| {
            SwapOutcome::Unknown(format!("creating the table did not finish ({e})"))
        })
    }
}
