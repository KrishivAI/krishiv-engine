// SPDX-License-Identifier: Apache-2.0
//! Creates the tables that the rows name, and changes the tables that the rows do not fit.
//!
//! [`TableChanger`] is the [`Changer`] over a catalog. It always looks at what the catalog has
//! first and then takes the one step that is missing. No answer to a creation is trusted to say
//! what the table looks like: when another writer was faster, or when the answer was lost, the
//! table is opened by its name and the rules for an existing table apply to it. A lost answer to a
//! schema change is settled in the same way, and the change is never sent a second time.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use iceberg::spec::{Schema, TableMetadata, UnboundPartitionSpec};
use krishiv_common::error::{
    KrishivError, KrishivIcebergAlterCommitFailed, KrishivIcebergAlterCommitStateUnknown,
};
use krishiv_plan::analyzer::{FieldTransform, TableChange};
use krishiv_types::StructType;

use super::super::commit::{Budget, CommitClock, CommitOutcome, CommitTable, refused_error};
use super::super::maintenance::alter::{new_spec, resolve};
use super::super::types::new_schema;
use super::evolve::{Fit, Rules, created, fit};
use super::limits::{Creates, NewTable};
use super::requests::{Changer, Refusal};
use super::resolve::full_name;
use super::route::Target;
use super::tables::table_failed;

/// How often one request looks at the catalog again. A new table needs up to three looks (the
/// namespace is missing, the table is missing, the answer was lost); the others are for writers
/// that create or drop the same table at the same time.
const MAX_LOOKS: u32 = 6;

/// The wait after the first lost answer; it doubles with each look.
const FIRST_WAIT: Duration = Duration::from_millis(100);

/// What the catalog has under a name.
pub(crate) enum Opened {
    Table(Arc<dyn CommitTable>),
    View,
    Missing,
}

/// The catalog's answer to a creation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Created {
    Done,
    /// Something with this name is there already.
    Exists,
    /// The namespace that should hold it is not there.
    Missing,
    /// The request may have worked or not, for this reason.
    Unknown(String),
}

/// A table to create.
#[derive(Debug, Clone)]
pub(crate) struct NewTableSpec {
    pub(crate) schema: Schema,
    pub(crate) partition: UnboundPartitionSpec,
    pub(crate) properties: HashMap<String, String>,
}

/// What the changer asks of the catalog. An `Err` says that the catalog refused the request or did
/// not receive it.
#[async_trait::async_trait]
pub(crate) trait Catalog: Send + Sync {
    async fn open(&self, name: &Target) -> Result<Opened, KrishivError>;
    async fn create_table(
        &self,
        name: &Target,
        table: &NewTableSpec,
    ) -> Result<Created, KrishivError>;
    async fn create_namespace(&self, namespace: &[String]) -> Result<Created, KrishivError>;
}

/// The user's choices about new and changed tables.
#[derive(Debug, Clone)]
pub(crate) struct Policy {
    /// The sink's own namespace, which the sink never creates.
    pub(crate) namespace: Vec<String>,
    /// The table for refused rows. Its name and columns do not come from the data, so the limits
    /// and the partitions of the tables that the rows name are not for it.
    pub(crate) dead_letter: Option<Target>,
    pub(crate) create_tables: bool,
    pub(crate) evolve: bool,
    pub(crate) partition_by: Vec<FieldTransform>,
    /// The properties of a new table, the required one included.
    pub(crate) properties: BTreeMap<String, String>,
    /// The property that a table must have before the sink touches it.
    pub(crate) required: Option<(String, String)>,
    pub(crate) rules: Rules,
}

/// Creates and changes tables through `catalog`.
pub(crate) struct TableChanger<C> {
    catalog: C,
    clock: Arc<dyn CommitClock>,
    creates: Arc<Creates>,
    policy: Policy,
}

#[async_trait::async_trait]
impl<C: Catalog> Changer for TableChanger<C> {
    async fn change(&self, table: &Target, rows: &StructType) -> Result<(), Refusal> {
        let name = full_name(table);
        // Kept from a lost answer on: the table counts if it turns out to be there.
        let mut room: Option<NewTable<'_>> = None;
        let mut lost = false;
        let is_dead_letter = self.is_dead_letter(table);
        let mut wait = FIRST_WAIT;
        let mut reason = "it is created and dropped again all the time".to_owned();
        for _ in 0..MAX_LOOKS {
            match self.catalog.open(table).await.map_err(Refusal::Failed)? {
                Opened::View => {
                    return Err(conflict(&name, "a view has this name"));
                }
                Opened::Table(found) => {
                    if let Some(room) = room.take() {
                        room.created();
                    }
                    lost = false;
                    let rules = self.rules(table);
                    if self.fit_table(&name, found.as_ref(), rows, rules).await? {
                        return Ok(());
                    }
                    continue;
                }
                Opened::Missing => {}
            }
            let new = self.new_table(table, &name, rows)?;
            let mine = match room.take() {
                Some(room) => Some(room),
                // Rows of a table over the limit go to it, so the limit must not refuse it.
                None if is_dead_letter => None,
                None => Some(self.creates.table().ok_or_else(|| {
                    conflict(&name, "the sink has created dynamicMaxTables tables")
                })?),
            };
            self.creates.turn().await;
            let answer = self.catalog.create_table(table, &new).await;
            match answer.map_err(Refusal::Failed)? {
                Created::Done => {
                    // Made from these rows, so they fit; the caller loads the table anyway.
                    if let Some(mine) = mine {
                        mine.created();
                    }
                    return Ok(());
                }
                // Another writer's table does not count for this sink, but after a lost answer
                // it is most likely this sink's own.
                Created::Exists => room = mine.filter(|_| lost),
                Created::Missing => {
                    lost = false;
                    if let Some(why) = self.create_namespaces(&name, table).await? {
                        reason = why;
                        self.clock.sleep(wait).await;
                        wait = wait.saturating_mul(2);
                    }
                }
                Created::Unknown(why) => {
                    room = mine;
                    lost = true;
                    reason = format!("the catalog did not say whether it was created: {why}");
                    self.clock.sleep(wait).await;
                    wait = wait.saturating_mul(2);
                }
            }
        }
        Err(Refusal::Failed(table_failed(&name, &reason)))
    }
}

impl<C: Catalog> TableChanger<C> {
    pub(crate) fn new(
        catalog: C,
        clock: Arc<dyn CommitClock>,
        creates: Arc<Creates>,
        policy: Policy,
    ) -> Self {
        Self {
            catalog,
            clock,
            creates,
            policy,
        }
    }

    fn is_dead_letter(&self, table: &Target) -> bool {
        self.policy.dead_letter.as_ref() == Some(table)
    }

    /// The rules for the columns of `table`.
    fn rules(&self, table: &Target) -> Rules {
        if self.is_dead_letter(table) {
            self.policy.rules.for_dead_letter()
        } else {
            self.policy.rules
        }
    }

    /// The table that these rows need.
    fn new_table(
        &self,
        table: &Target,
        name: &str,
        rows: &StructType,
    ) -> Result<NewTableSpec, Refusal> {
        let policy = &self.policy;
        if !policy.create_tables {
            let reason = "it does not exist, and dynamicCreateTables is false";
            return Err(conflict(name, reason));
        }
        let rules = self.rules(table);
        let partition_by = if self.is_dead_letter(table) {
            &[]
        } else {
            policy.partition_by.as_slice()
        };
        let columns =
            created(rows, rules).map_err(|refused| Refusal::Conflict(refused.into_error(name)))?;
        let schema = new_schema(&columns).map_err(Refusal::Conflict)?;
        let partition = new_spec(name, &schema, partition_by, rules.case_sensitive)
            .map_err(Refusal::Conflict)?;
        let properties = policy.properties.clone().into_iter().collect();
        Ok(NewTableSpec {
            schema,
            partition,
            properties,
        })
    }

    /// Creates the levels of the table's namespace below the sink's own, from the top; for a
    /// dead-letter table elsewhere, all levels. Returns why a level may be missing still; the next
    /// look at the catalog finds out whether that matters.
    async fn create_namespaces(
        &self,
        name: &str,
        table: &Target,
    ) -> Result<Option<String>, Refusal> {
        let namespace = &table.namespace;
        let elsewhere =
            self.is_dead_letter(table) && !namespace.starts_with(&self.policy.namespace);
        let own = if elsewhere {
            0
        } else {
            self.policy.namespace.len()
        };
        if namespace.len() <= own {
            let reason = "the namespace in dynamicNamespace does not exist";
            return Err(Refusal::Failed(table_failed(name, reason)));
        }
        for end in own + 1..=namespace.len() {
            let level = &namespace[..end];
            self.creates.turn().await;
            let answer = self.catalog.create_namespace(level).await;
            match answer.map_err(Refusal::Failed)? {
                Created::Done | Created::Exists => {}
                Created::Missing if end == own + 1 && !elsewhere => {
                    let reason = "the namespace in dynamicNamespace does not exist";
                    return Err(Refusal::Failed(table_failed(name, reason)));
                }
                Created::Missing => {
                    let level = level.join(".");
                    return Ok(Some(format!("the namespace above {level} was dropped")));
                }
                Created::Unknown(why) => {
                    let level = level.join(".");
                    return Ok(Some(format!(
                        "the catalog did not say whether the namespace {level} was created: {why}"
                    )));
                }
            }
        }
        Ok(None)
    }

    /// Changes `table` until the rows fit. `false`: it was replaced by another table meanwhile.
    async fn fit_table(
        &self,
        name: &str,
        table: &dyn CommitTable,
        rows: &StructType,
        rules: Rules,
    ) -> Result<bool, Refusal> {
        let started = self.clock.now_ms();
        let mut meta = table.load(false).await.map_err(Refusal::Failed)?;
        let uuid = meta.uuid();
        let budget = Budget::from_properties(meta.properties())
            .or_else(|_| Budget::from_properties(&HashMap::new()))
            .map_err(Refusal::Failed)?;
        let mut attempts = 0_u32;
        loop {
            let Some(changes) = self.missing(name, &meta, rows, rules)? else {
                return Ok(true);
            };
            let change =
                resolve(name, &meta, &changes, rules.case_sensitive).map_err(Refusal::Conflict)?;
            let Some((requirements, updates)) = change else {
                // The rows do not fit, yet there is nothing to change: never go on as if they did.
                return Err(conflict(
                    name,
                    "its columns cannot be changed to fit the rows",
                ));
            };
            attempts = attempts.saturating_add(1);
            let lost = match table.commit(requirements, updates).await {
                CommitOutcome::Committed(_) => return Ok(true),
                CommitOutcome::Failed(error) => return Err(Refusal::Failed(error)),
                CommitOutcome::Refused { class, status } => {
                    let refused = refused_error(name.to_owned(), class, status);
                    return Err(Refusal::Failed(refused));
                }
                CommitOutcome::Conflict { .. } => {
                    let elapsed = self.clock.now_ms().saturating_sub(started);
                    let elapsed = u64::try_from(elapsed).unwrap_or(0);
                    if attempts > budget.num_retries || elapsed > budget.total_ms {
                        let failed = KrishivIcebergAlterCommitFailed {
                            table: name.to_owned(),
                            attempts: attempts.to_string(),
                        };
                        return Err(Refusal::Failed(failed.into()));
                    }
                    let wait = budget.retry.wait(attempts, self.clock.as_ref());
                    self.clock.sleep(wait).await;
                    None
                }
                CommitOutcome::Unknown(reason) => Some(reason),
            };
            meta = table.load(false).await.map_err(Refusal::Failed)?;
            if meta.uuid() != uuid {
                return Ok(false);
            }
            if let Some(reason) = lost {
                // The change is there, or it may still arrive: it is not sent again.
                if self.missing(name, &meta, rows, rules)?.is_none() {
                    return Ok(true);
                }
                let unknown = KrishivIcebergAlterCommitStateUnknown {
                    table: name.to_owned(),
                    reason,
                };
                return Err(Refusal::Failed(unknown.into()));
            }
        }
    }

    /// The changes without which the rows do not fit; `None` when they do.
    fn missing(
        &self,
        name: &str,
        meta: &TableMetadata,
        rows: &StructType,
        rules: Rules,
    ) -> Result<Option<Vec<TableChange>>, Refusal> {
        if let Some(reason) = lacks(meta.properties(), self.policy.required.as_ref()) {
            return Err(conflict(name, &reason));
        }
        let changes = match fit(meta.current_schema().as_struct(), rows, rules) {
            Ok(Fit::Ready(_)) => return Ok(None),
            Ok(Fit::Evolve(changes)) => changes,
            Err(refused) => return Err(Refusal::Conflict(refused.into_error(name))),
        };
        if self.policy.evolve {
            return Ok(Some(changes));
        }
        let columns: Vec<String> = changes.iter().filter_map(changed_column).collect();
        let columns = columns.join(", ");
        let reason = format!("the rows need a change of {columns}, and dynamicEvolve is none");
        Err(conflict(name, &reason))
    }
}

/// Why a table with `properties` may not be written: it does not have the property that
/// `dynamicRequireTableProperty` asks for.
pub(super) fn lacks(
    properties: &HashMap<String, String>,
    required: Option<&(String, String)>,
) -> Option<String> {
    let (key, value) = required?;
    (properties.get(key) != Some(value))
        .then(|| format!("it does not have the property {key}={value}"))
}

/// The column that a change of [`fit`] adds or widens.
fn changed_column(change: &TableChange) -> Option<String> {
    match change {
        TableChange::AddColumn { path, .. } | TableChange::UpdateColumnType { path, .. } => {
            Some(path.join("."))
        }
        _ => None,
    }
}

/// The rows cannot go to this table, whoever asks and however often.
fn conflict(name: &str, reason: &str) -> Refusal {
    Refusal::Conflict(table_failed(name, reason))
}

#[cfg(test)]
mod tests;
