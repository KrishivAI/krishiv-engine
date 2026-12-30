// SPDX-License-Identifier: Apache-2.0
//! Writes to an Iceberg table opened by its path: [`PathPointerStore`], the connector's [`PointerStore`] over the
//! versions in the table's own `metadata` directory.
//!
//! It commits as a file-system catalog's table does (`hadoop_commit.rs`): the staged metadata file takes the name of
//! the next version by a hard link, which one writer only can make, and the same commits are refused. Every location
//! is checked against the table's directory as well as what the server allows.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::{Pointer, PointerStore, Proposed, SwapOutcome};

use super::hadoop_commit::{file_name, refusal};
use super::local_iceberg::as_uri;
use crate::iceberg_hadoop::{HadoopCommit, HadoopWarehouse};
use crate::location::{LocationPolicy, check_location};
use crate::opened::failure;

/// The metadata pointer of one table opened by its path (module docs).
pub(super) struct PathPointerStore {
    catalog: String,
    relation: String,
    /// The table's directory.
    warehouse: Arc<HadoopWarehouse>,
    /// The table's directory, inside what the server allows.
    policy: Arc<dyn LocationPolicy + Send + Sync>,
    /// The catalog's epoch: moved when a swap may have changed the table.
    epoch: Arc<AtomicU64>,
}

impl PathPointerStore {
    /// The store of the table errors name `relation`, whose directory is `warehouse`'s root.
    pub(super) fn new(
        catalog: &str,
        relation: String,
        warehouse: HadoopWarehouse,
        policy: Arc<dyn LocationPolicy + Send + Sync>,
        epoch: Arc<AtomicU64>,
    ) -> Self {
        Self {
            catalog: catalog.to_owned(),
            relation,
            warehouse: Arc::new(warehouse),
            policy,
            epoch,
        }
    }

    fn failure(&self, reason: String) -> KrishivError {
        failure(&self.catalog, &self.relation, reason)
    }
}

impl fmt::Debug for PathPointerStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PathPointerStore")
            .field("relation", &self.relation)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl PointerStore for PathPointerStore {
    fn name(&self) -> String {
        self.relation.clone()
    }

    async fn current(&self) -> Result<Pointer, KrishivError> {
        let (warehouse, relation) = (Arc::clone(&self.warehouse), self.relation.clone());
        let found = tokio::task::spawn_blocking(move || warehouse.current_at_root(&relation))
            .await
            .map_err(|e| self.failure(format!("the read did not finish ({e})")))??;
        let current = found.ok_or_else(|| self.failure("the table no longer exists".to_owned()))?;
        Ok(Pointer::new(
            format!("file://{}", current.path.display()),
            None,
        ))
    }

    fn check_location(&self, location: &str) -> Result<(), KrishivError> {
        check_location(
            &self.catalog,
            &self.relation,
            &as_uri(location),
            &*self.policy,
        )
    }

    async fn swap(&self, base: &Pointer, new: Proposed<'_>) -> SwapOutcome {
        if let Some(why) = refusal(&new) {
            return SwapOutcome::Failed(self.failure(why.to_owned()));
        }
        let (from, staged) = (
            file_name(&base.location).to_owned(),
            file_name(new.location).to_owned(),
        );
        let (warehouse, relation, epoch) = (
            Arc::clone(&self.warehouse),
            self.relation.clone(),
            Arc::clone(&self.epoch),
        );
        let joined = tokio::task::spawn_blocking(move || {
            let done = warehouse.commit_at_root(&relation, &from, &staged);
            // Here, not after the await: a dropped swap future must still move the epoch when the version was made.
            if matches!(done, Ok(HadoopCommit::Committed | HadoopCommit::Unknown(_))) {
                epoch.fetch_add(1, Ordering::SeqCst);
            }
            done
        })
        .await;
        match joined {
            Ok(Ok(HadoopCommit::Committed)) => SwapOutcome::Swapped,
            Ok(Ok(HadoopCommit::Conflict)) => SwapOutcome::Conflict,
            Ok(Ok(HadoopCommit::Failed(why))) => SwapOutcome::Failed(self.failure(why)),
            Ok(Ok(HadoopCommit::Unknown(why))) => SwapOutcome::Unknown(why),
            Ok(Err(e)) => SwapOutcome::Failed(e),
            // The task may have made the version before it stopped.
            Err(e) => {
                self.epoch.fetch_add(1, Ordering::SeqCst);
                SwapOutcome::Unknown(format!("the swap did not finish ({e})"))
            }
        }
    }
}
