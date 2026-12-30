// SPDX-License-Identifier: Apache-2.0
//! Tables that a metastore catalog gets in one step with their rows: `CREATE TABLE … AS SELECT`, `REPLACE TABLE` and
//! `REPLACE TABLE … AS SELECT` on SQL, Hive and Glue catalogs. The definition is staged in memory, the write runs
//! against it, and one catalog call at the end makes both visible.

use std::sync::Arc;

use async_trait::async_trait;
use iceberg::io::FileIO;
use iceberg::spec::TableMetadata;
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::config::Config;
use krishiv_common::error::{
    KrishivError, KrishivIcebergCommitConflict, KrishivIcebergCommitFailed,
    KrishivIcebergCommitStateUnknown,
};

use super::commit::{
    CHANGED_MEANWHILE, CHECK_ONCE, CommitOutcome, CommitTable, REMOVED, refused_error,
};
use super::metastore_commit::MetastoreCommit;
use super::new_table::{TableDefinition, new_metadata, register};
use super::replace::{Replacement, locally_named};
use super::storage::{Registered, StorageRegistration};
use super::table::{IcebergMetadata, max_metadata_bytes};
use crate::pointer_store::{Pointer, PointerStore, SwapOutcome, TableCreator};

/// The snapshot id the errors of a definition without rows name.
const NO_SNAPSHOT: &str = "none (REPLACE TABLE)";

/// The version of an existing table that a `REPLACE TABLE` starts from.
pub struct StagedBase {
    store: Arc<dyn PointerStore>,
    pointer: Pointer,
    metadata: TableMetadata,
}

impl std::fmt::Debug for StagedBase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StagedBase")
            .field("table", &self.store.name())
            .field("pointer", &self.pointer)
            .finish_non_exhaustive()
    }
}

impl StagedBase {
    /// Reads the table's current pointer and the metadata file it names.
    ///
    /// # Errors
    /// When the catalog or the file cannot be read, or the catalog's rules refuse the table's location.
    pub async fn read(
        store: Arc<dyn PointerStore>,
        storage: &StorageRegistration,
        config: &Config,
    ) -> Result<Self, KrishivError> {
        let current = MetastoreCommit::new(
            Arc::clone(&store),
            storage.file_io(),
            storage.registered()?,
            max_metadata_bytes(config),
        );
        let (pointer, metadata) = current.read_current().await?;
        Ok(Self {
            store,
            pointer,
            metadata,
        })
    }

    /// The table's location, which a `REPLACE TABLE` without a `LOCATION` keeps.
    #[must_use]
    pub fn location(&self) -> &str {
        self.metadata.location()
    }

    /// The table with `table` as its new definition, not committed yet.
    ///
    /// # Errors
    /// When the definition is not one an Iceberg table can have.
    pub fn replace(self, table: TableDefinition<'_>) -> Result<StagedTable, KrishivError> {
        let replacement = Replacement::of(&self.store.name(), &self.metadata, table)?;
        Ok(StagedTable {
            metadata: replacement.metadata,
            target: Target::Swap {
                base: Box::new(self),
                updates: replacement.updates.into_iter().map(locally_named).collect(),
            },
        })
    }
}

/// Where a staged table's commit goes.
enum Target {
    /// A new entry in the catalog.
    Create(Arc<dyn TableCreator>),
    /// A swap from the version the replacement was built on, so any commit in between is a conflict.
    Swap {
        base: Box<StagedBase>,
        updates: Vec<TableUpdate>,
    },
}

/// A table definition that no catalog knows yet: a write goes to it, and its commit creates or replaces the table.
pub struct StagedTable {
    metadata: TableMetadata,
    target: Target,
}

impl std::fmt::Debug for StagedTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StagedTable")
            .field("table", &self.name())
            .field("location", &self.metadata.location())
            .finish_non_exhaustive()
    }
}

impl StagedTable {
    /// A new table, registered with `creator` by its first commit.
    ///
    /// # Errors
    /// When the definition is not one an Iceberg table can have.
    pub fn create(
        creator: Arc<dyn TableCreator>,
        table: TableDefinition<'_>,
    ) -> Result<Self, KrishivError> {
        Ok(Self {
            metadata: new_metadata(&creator.name(), table)?,
            target: Target::Create(creator),
        })
    }

    /// The staged definition.
    #[must_use]
    pub fn metadata(&self) -> IcebergMetadata {
        IcebergMetadata::from_inner(self.metadata.clone())
    }

    /// Commits the definition without rows: a plain `REPLACE TABLE`.
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_COMMIT_CONFLICT` when the table changed since it was read, and
    /// `KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN` when nobody knows whether the catalog took the change.
    pub async fn commit_definition(
        self: Arc<Self>,
        storage: &StorageRegistration,
        config: &Config,
    ) -> Result<(), KrishivError> {
        let table = self.name();
        let commit = StagedCommit::new(
            self,
            storage.file_io(),
            storage.registered()?,
            max_metadata_bytes(config),
        );
        match commit.commit(Vec::new(), Vec::new()).await {
            CommitOutcome::Committed(_) => Ok(()),
            CommitOutcome::Conflict { .. } => Err(KrishivIcebergCommitConflict {
                table,
                snapshot_id: NO_SNAPSHOT.to_owned(),
                conflicting_snapshot_id: "none".to_owned(),
                check: CHECK_ONCE.to_owned(),
                message: CHANGED_MEANWHILE.to_owned(),
                files: "Nothing was written.".to_owned(),
            }
            .into()),
            CommitOutcome::Unknown(reason) => Err(KrishivIcebergCommitStateUnknown {
                table,
                snapshot_id: NO_SNAPSHOT.to_owned(),
                write_id: "none".to_owned(),
                reason,
            }
            .into()),
            CommitOutcome::Refused { class, status } => Err(refused_error(table, class, status)),
            CommitOutcome::Failed(e) => Err(e),
        }
    }

    fn name(&self) -> String {
        match &self.target {
            Target::Create(creator) => creator.name(),
            Target::Swap { base, .. } => base.store.name(),
        }
    }
}

/// The one commit of a staged table.
pub(super) struct StagedCommit {
    staged: Arc<StagedTable>,
    file_io: FileIO,
    registered: Registered,
    max_metadata_bytes: u64,
}

impl StagedCommit {
    pub(super) fn new(
        staged: Arc<StagedTable>,
        file_io: FileIO,
        registered: Registered,
        max_metadata_bytes: u64,
    ) -> Self {
        Self {
            staged,
            file_io,
            registered,
            max_metadata_bytes,
        }
    }

    /// Registers the staged metadata with `updates` applied.
    async fn create(&self, creator: &dyn TableCreator, updates: &[TableUpdate]) -> CommitOutcome {
        let mut builder = self.staged.metadata.clone().into_builder(None);
        for update in updates.iter().cloned() {
            builder = match update.apply(builder) {
                Ok(b) => b,
                Err(e) => return self.failed(updates, format!("an update was refused ({e})")),
            };
        }
        let metadata = match builder.build() {
            Ok(b) => b.metadata,
            Err(e) => return self.failed(updates, format!("an update was refused ({e})")),
        };
        match register(creator, &self.registered, &metadata).await {
            SwapOutcome::Swapped => CommitOutcome::Committed(Box::new(metadata)),
            SwapOutcome::Conflict => CommitOutcome::Conflict {
                stale: false,
                class: None,
            },
            SwapOutcome::Failed(e) => CommitOutcome::Failed(e),
            SwapOutcome::Unknown(why) => CommitOutcome::Unknown(why),
        }
    }

    fn failed(&self, updates: &[TableUpdate], reason: String) -> CommitOutcome {
        let (snapshot_id, write_id) = super::rest_commit::request_ids(updates);
        CommitOutcome::Failed(
            KrishivIcebergCommitFailed {
                table: self.staged.name(),
                snapshot_id,
                write_id,
                attempts: "1".to_owned(),
                reason,
                files: REMOVED.to_owned(),
            }
            .into(),
        )
    }
}

#[async_trait]
impl CommitTable for StagedCommit {
    fn name(&self) -> String {
        self.staged.name()
    }

    /// The definition was built on one version of the table: a second attempt would have the same base.
    fn commits_once(&self) -> bool {
        true
    }

    async fn commit(
        &self,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> CommitOutcome {
        // The write was planned on the staged metadata, so that is what its requirements are about.
        for requirement in &requirements {
            if let Err(e) = requirement.check(Some(&self.staged.metadata)) {
                return self.failed(&updates, format!("a requirement does not hold ({e})"));
            }
        }
        match &self.staged.target {
            Target::Create(creator) => self.create(creator.as_ref(), &updates).await,
            Target::Swap {
                base,
                updates: definition,
            } => {
                let commit = MetastoreCommit::new(
                    Arc::clone(&base.store),
                    self.file_io.clone(),
                    self.registered.clone(),
                    self.max_metadata_bytes,
                );
                let all: Vec<TableUpdate> = definition.iter().cloned().chain(updates).collect();
                commit
                    .swap_from(&base.pointer, base.metadata.clone(), &all)
                    .await
            }
        }
    }

    async fn load(&self, _all_snapshots: bool) -> Result<TableMetadata, KrishivError> {
        Ok(self.staged.metadata.clone())
    }

    async fn load_located(
        &self,
        all_snapshots: bool,
    ) -> Result<(TableMetadata, Option<String>), KrishivError> {
        Ok((self.load(all_snapshots).await?, None))
    }
}
