// SPDX-License-Identifier: Apache-2.0
//! What a view must do about the commits a source table gained since it was last read: apply
//! them as inserts, read their changes, or rebuild what they rewrote. An overwrite without
//! the change feed has no undo data, so it is never applied as inserts.

use std::collections::{BTreeSet, HashMap};

use krishiv_common::error::KrishivError;
use serde_json::{Map, Value};

use super::{DeltaMvTable, LogState, parse_schema};
use crate::commit::winner::{FileAction, WinningCommit};

const MAPPING: &str = "delta.columnMapping.mode";

/// The values of the partition columns of one partition, in the table's column order.
pub type PartitionKey = Vec<(String, Option<String>)>;

/// What has to be rebuilt after a change with no undo data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rebuild {
    /// Everything read from the table.
    Whole,
    /// These partitions; rows added to any other partition in the same range are inserts.
    Partitions(BTreeSet<PartitionKey>),
}

/// The commits after the version last read, taken together.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceChange {
    /// No row changed (no commit, or only compactions and metadata).
    Unchanged,
    /// Rows were only added.
    Appended,
    /// Rows were updated or deleted and every such commit is in the change data feed.
    Changed,
    /// Rows were removed by at least one commit that the change data feed does not cover.
    NoUndo(Rebuild),
    /// A column the view reads, the partition columns or the column mapping changed.
    SchemaChanged,
    /// Another table is at this location.
    TableReplaced,
    /// The log no longer holds every commit after the version last read.
    HistoryExpired,
}

/// The source's newest version and what happened up to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceRead {
    /// The newest version the result covers.
    pub head: u64,
    /// What happened after the version last read.
    pub change: SourceChange,
}

impl DeltaMvTable {
    /// The commits of this table, used as a view's source, after version `since`; `table_id`
    /// is the id the table had at `since`. `columns` names the top-level columns the view reads,
    /// as they were named at `since`; a change of any other column is no schema change. `None`
    /// compares the whole schema.
    ///
    /// The commits end at version `to`, or at the newest one when it is `None`. A refresh passes the version it
    /// pinned: what was committed after it is for the next refresh.
    ///
    /// A column is compared at every commit in between, with its column id and everything nested
    /// in it. So one that was dropped and added again, or that swapped its name with another, is
    /// a schema change even when the newest schema looks the same.
    ///
    /// # Errors
    /// The log cannot be read, or the query is cancelled.
    pub async fn source_changes(
        &self,
        since: u64,
        to: Option<u64>,
        table_id: &str,
        columns: Option<&BTreeSet<String>>,
    ) -> Result<SourceRead, KrishivError> {
        let (head, id) = match to {
            Some(to) => (to, None),
            None => match self.head_snapshot().await? {
                Some((version, state)) => (version, Some(state.id)),
                None => (self.last_commit_from(since).await?, None),
            },
        };
        let done = |change| Ok(SourceRead { head, change });
        if id.is_some_and(|id| id != table_id) {
            return done(SourceChange::TableReplaced);
        }
        if !self.commit_present(since).await? {
            return done(SourceChange::HistoryExpired);
        }
        // The newest version's table id was compared above; a pinned version's is compared at `since`.
        if head <= since && to.is_none() {
            return done(SourceChange::Unchanged);
        }
        let start = self.state_at(since).await?;
        if start.id != table_id {
            return done(SourceChange::TableReplaced);
        }
        let mut walk = Walk::new(start, columns);
        for version in since..head {
            // `version < head`, so the addition cannot overflow.
            let Some(commit) = self.read(version.saturating_add(1)).await? else {
                return done(SourceChange::HistoryExpired);
            };
            if let Some(change) = walk.apply(&commit)? {
                return done(change);
            }
        }
        done(walk.finish())
    }
}

/// What the commits read so far add up to.
struct Walk<'a> {
    /// The columns the view reads; `None` stands for all of them.
    columns: Option<&'a BTreeSet<String>>,
    /// The table as of the last commit read.
    state: LogState,
    appended: bool,
    removed: bool,
    /// A commit removed rows while the change data feed was off.
    no_undo: bool,
    /// The partitions of the commits that removed rows.
    partitions: BTreeSet<PartitionKey>,
    /// Those partitions cannot be told apart.
    whole: bool,
}

impl<'a> Walk<'a> {
    fn new(state: LogState, columns: Option<&'a BTreeSet<String>>) -> Self {
        Self {
            columns,
            state,
            appended: false,
            removed: false,
            no_undo: false,
            partitions: BTreeSet::new(),
            whole: false,
        }
    }

    /// Adds one commit; a change that ends the walk is returned.
    fn apply(&mut self, commit: &WinningCommit) -> Result<Option<SourceChange>, KrishivError> {
        if let Some(metadata) = &commit.metadata
            && let Some(change) = self.metadata(metadata)?
        {
            return Ok(Some(change));
        }
        // A compaction rewrites files without changing a row.
        if !commit.data_change {
            return Ok(None);
        }
        // One commit can both append and rewrite files without changing their rows.
        let adds = commit.adds.iter().filter(|f| f.data_change);
        let mut removes = commit.removes.iter().filter(|f| f.data_change).peekable();
        if removes.peek().is_none() {
            self.appended |= adds.count() > 0;
            return Ok(None);
        }
        self.removed = true;
        self.no_undo |= !self.is_on("delta.enableChangeDataFeed", "true");
        // Partition values are stored under physical names when columns are mapped.
        let mapped = self.state.configuration.contains_key(MAPPING) && !self.is_on(MAPPING, "none");
        self.whole |= mapped || self.state.partition_columns.is_empty();
        for file in adds.chain(removes) {
            match partition_of(&self.state.partition_columns, file) {
                Some(key) => {
                    self.partitions.insert(key);
                }
                None => self.whole = true,
            }
        }
        Ok(None)
    }

    fn is_on(&self, key: &str, value: &str) -> bool {
        self.state
            .configuration
            .get(key)
            .is_some_and(|v| v.eq_ignore_ascii_case(value))
    }

    fn metadata(
        &mut self,
        metadata: &Map<String, Value>,
    ) -> Result<Option<SourceChange>, KrishivError> {
        if metadata.get("id").and_then(Value::as_str) != Some(self.state.id.as_str()) {
            return Ok(Some(SourceChange::TableReplaced));
        }
        let schema = match metadata.get("schemaString").and_then(Value::as_str) {
            Some(text) => parse_schema(text)?,
            None => Value::Null,
        };
        let partitions: Vec<&str> = metadata
            .get("partitionColumns")
            .and_then(Value::as_array)
            .map(|columns| columns.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        let configuration: HashMap<String, String> = metadata
            .get("configuration")
            .and_then(Value::as_object)
            .map(|entries| {
                entries
                    .iter()
                    .filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_owned())))
                    .collect()
            })
            .unwrap_or_default();
        if !same_columns(&self.state.schema, &schema, self.columns)
            || partitions != self.state.partition_columns
            || configuration.get(MAPPING) != self.state.configuration.get(MAPPING)
        {
            return Ok(Some(SourceChange::SchemaChanged));
        }
        self.state.schema = schema;
        self.state.configuration = configuration;
        Ok(None)
    }

    fn finish(self) -> SourceChange {
        if self.no_undo {
            SourceChange::NoUndo(if self.whole {
                Rebuild::Whole
            } else {
                Rebuild::Partitions(self.partitions)
            })
        } else if self.removed {
            SourceChange::Changed
        } else if self.appended {
            SourceChange::Appended
        } else {
            SourceChange::Unchanged
        }
    }
}

/// Whether the columns `read` are the same in both schemas: name, type, nullability and metadata,
/// which holds the column id. A column that `old` does not have is not the same.
fn same_columns(old: &Value, new: &Value, read: Option<&BTreeSet<String>>) -> bool {
    let Some(read) = read else {
        return old == new;
    };
    old == new
        || read.iter().all(|name| {
            let before = column(old, name);
            before.is_some() && before == column(new, name)
        })
}

/// The top-level column `name`; Delta column names are unique without regard to case.
fn column<'v>(schema: &'v Value, name: &str) -> Option<&'v Value> {
    let name = name.to_lowercase();
    schema.get("fields")?.as_array()?.iter().find(|f| {
        f.get("name")
            .and_then(Value::as_str)
            .is_some_and(|n| n.to_lowercase() == name)
    })
}

/// The partition `file` is in; `None` when the action does not name every partition column
/// (a `remove` need not carry its values).
fn partition_of(columns: &[String], file: &FileAction) -> Option<PartitionKey> {
    columns
        .iter()
        .map(|c| Some((c.clone(), file.partition_values.get(c)?.clone())))
        .collect()
}
