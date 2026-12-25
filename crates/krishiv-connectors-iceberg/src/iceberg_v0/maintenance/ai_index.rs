// SPDX-License-Identifier: Apache-2.0
//! The table property that names a table's AI index (design ai-index-0.4-impl §3): read, set once
//! by `CREATE AI INDEX` and removed by `DROP AI INDEX`, each as one property commit. A refresh of
//! the index does not commit to the table.
//!
//! Iceberg has no requirement on a property's value, so a commit alone cannot say "only if the
//! property is absent". Every load of the table is checked before the commit, and the requests
//! carry the table's UUID; a catalog that compares the whole metadata (a metastore, a file
//! catalog) answers a conflict when anything moved. A REST catalog may accept two concurrent
//! `CREATE`s, so [`change`] reads the table again after its commit, and a writer that was
//! overwritten by then reports the other's value. One overwritten later is not told: its index
//! folder is then named by no table, and the table uses the other index.

use std::collections::HashMap;

use iceberg::spec::TableMetadata;
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::{
    KrishivCatalogTableUnsupported, KrishivError, KrishivIcebergPropertyCommitFailed,
    KrishivIcebergPropertyCommitStateUnknown,
};

use super::super::commit::{Budget, CommitContext, CommitOutcome, CommitTable};

/// The table property that holds the index's name and location.
pub(crate) const PROPERTY: &str = "krishiv.ai-index";

/// A change of the property.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Change {
    /// Read only.
    Get,
    /// Set the property to this value when the table has none.
    Set(String),
    /// Remove the property while it has this value.
    Remove(String),
}

/// The table after a [`Change`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct State {
    /// The table's UUID.
    pub(crate) uuid: String,
    /// The table's location.
    pub(crate) location: String,
    /// The property now; after a `Set` or `Remove` that did not apply, the value in the way.
    pub(crate) value: Option<String>,
}

impl State {
    fn of(meta: &TableMetadata) -> Self {
        Self {
            uuid: meta.uuid().to_string(),
            location: meta.location().to_owned(),
            value: meta.properties().get(PROPERTY).cloned(),
        }
    }
}

/// The updates that make `change` on `meta`; `None` when there is nothing to send: the property is
/// already as asked, or another value is in the way.
fn updates(meta: &TableMetadata, change: &Change) -> Option<Vec<TableUpdate>> {
    let now = meta.properties().get(PROPERTY);
    match change {
        Change::Set(value) if now.is_none() => Some(vec![TableUpdate::SetProperties {
            updates: HashMap::from([(PROPERTY.to_owned(), value.clone())]),
        }]),
        Change::Remove(value) if now == Some(value) => Some(vec![TableUpdate::RemoveProperties {
            removals: vec![PROPERTY.to_owned()],
        }]),
        _ => None,
    }
}

/// Makes `change` and returns the table as it is then. The caller compares [`State::value`] with
/// what it asked for.
///
/// # Errors
/// `KRISHIV_ICEBERG_PROPERTY_COMMIT_FAILED` when other commits won every attempt,
/// `KRISHIV_ICEBERG_PROPERTY_COMMIT_STATE_UNKNOWN` when an answer does not say whether the commit
/// applied, and the catalog's failures.
pub(crate) async fn change(
    table: &dyn CommitTable,
    cx: CommitContext<'_>,
    change: &Change,
) -> Result<State, KrishivError> {
    let mut meta = table.load(true).await?;
    let started = cx.clock.now_ms();
    let uuid = meta.uuid().to_string();
    let budget = Budget::from_properties(meta.properties())?;
    let mut attempts = 0_u32;
    loop {
        // After a conflict this also finds the property as asked when the first request applied
        // and a duplicate of it got the conflict.
        let Some(updates) = updates(&meta, change) else {
            return Ok(State::of(&meta));
        };
        attempts = attempts.saturating_add(1);
        let requirements = vec![TableRequirement::UuidMatch { uuid: meta.uuid() }];
        match table.commit(requirements, updates).await {
            CommitOutcome::Committed(_) => {
                return Ok(State::of(&same(table, &uuid).await?));
            }
            CommitOutcome::Conflict { .. } => {}
            CommitOutcome::Unknown(reason) => {
                return Err(KrishivIcebergPropertyCommitStateUnknown {
                    property: PROPERTY.to_owned(),
                    table: table.name(),
                    reason,
                }
                .into());
            }
            CommitOutcome::Failed(e) => return Err(e),
        }
        let elapsed = u64::try_from(cx.clock.now_ms().saturating_sub(started)).unwrap_or(0);
        if attempts > budget.num_retries || elapsed > budget.total_ms {
            return Err(KrishivIcebergPropertyCommitFailed {
                property: PROPERTY.to_owned(),
                table: table.name(),
                attempts: attempts.to_string(),
            }
            .into());
        }
        cx.clock.sleep(budget.retry.wait(attempts, cx.clock)).await;
        meta = same(table, &uuid).await?;
    }
}

/// The table loaded again, refused when another table took its name.
async fn same(table: &dyn CommitTable, uuid: &str) -> Result<TableMetadata, KrishivError> {
    let meta = table.load(true).await?;
    if meta.uuid().to_string() == uuid {
        return Ok(meta);
    }
    let name = table.name();
    let (catalog, relation) = name.split_once('.').unwrap_or(("", name.as_str()));
    Err(KrishivCatalogTableUnsupported {
        catalog: catalog.to_owned(),
        relation_name: relation.to_owned(),
        feature: "a table replaced by another while its AI index was changed".to_owned(),
    }
    .into())
}
