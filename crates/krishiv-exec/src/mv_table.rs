// SPDX-License-Identifier: Apache-2.0
//! The materialized-view table contract (design `0.4-M3-lake-mvs.md` §3.1, ADR 0018
//! item 6): [`MvTable`], the two metadata-only calls an MV sink makes on its lake table
//! besides the commit, [`TableCheck`] (what happened to the table since the version the
//! MV recorded), [`MetadataChange`] (which metadata-only change made it not clean, and
//! [`FullRefreshAction`], what a full refresh does about it) and [`SinkMark`], the
//! streaming high-water mark (commit protocol D-8) by which a sink finds its own commits.
//!
//! Implemented by the lake connectors (krishiv-connectors-delta and -iceberg, L5). The
//! contract lives here, not in krishiv-stream, because the published connectors cannot
//! depend on an unpublished crate.

use std::fmt;

use futures::future::BoxFuture;

use crate::Result;
use crate::error::internal;
pub use crate::planner::TableVersion;

/// Iceberg snapshot-summary key holding the writing query's id (commit protocol D-8).
pub const ICEBERG_QUERY_ID: &str = "krishiv.query-id";
/// Iceberg snapshot-summary key holding the writing sink's id.
pub const ICEBERG_SINK_ID: &str = "krishiv.sink-id";
/// Iceberg snapshot-summary key holding the epoch (group commit) the snapshot committed.
pub const ICEBERG_EPOCH: &str = "krishiv.epoch";

/// Which streaming sink wrote a commit: the (query id, sink id) pair of commit protocol
/// D-8. Delta carries it as a `txn` action's `appId` (`<query id>/<sink id>`, the epoch
/// is the `txn` version); Iceberg as three snapshot-summary keys.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SinkMark {
    query_id: String,
    sink_id: String,
}

impl SinkMark {
    /// A mark. The query id is a UUID (`8-4-4-4-12` hex digits) and the sink id holds only
    /// `[A-Za-z0-9_-]`, 1 to 64 characters (commit protocol §7.2): so the first `/` of a Delta
    /// `appId` splits the two, and no other `appId` (an idempotency key's) reads as a mark.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for an id that breaks those rules: ids are engine-made.
    pub fn new(query_id: impl Into<String>, sink_id: impl Into<String>) -> Result<Self> {
        let (query_id, sink_id) = (query_id.into(), sink_id.into());
        if !Self::valid(&query_id, &sink_id) {
            return Err(internal(format!(
                "invalid sink mark: query id {query_id:?}, sink id {sink_id:?}"
            )));
        }
        Ok(Self { query_id, sink_id })
    }

    fn valid(query_id: &str, sink_id: &str) -> bool {
        let uuid = query_id.len() == 36
            && query_id.char_indices().all(|(i, c)| {
                if matches!(i, 8 | 13 | 18 | 23) {
                    c == '-'
                } else {
                    c.is_ascii_hexdigit()
                }
            });
        let sink = (1..=64).contains(&sink_id.len())
            && sink_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
        uuid && sink
    }

    /// The query id.
    #[must_use]
    pub fn query_id(&self) -> &str {
        &self.query_id
    }

    /// The sink id.
    #[must_use]
    pub fn sink_id(&self) -> &str {
        &self.sink_id
    }

    /// The Delta `txn` `appId` carrying this mark.
    #[must_use]
    pub fn delta_app_id(&self) -> String {
        format!("{}/{}", self.query_id, self.sink_id)
    }

    /// The mark a Delta `txn` `appId` carries, if it is one (split at the first `/`).
    /// Other app ids, such as an idempotency key's, are not marks.
    #[must_use]
    pub fn from_delta_app_id(app_id: &str) -> Option<Self> {
        let (query_id, sink_id) = app_id.split_once('/')?;
        Self::valid(query_id, sink_id).then(|| Self {
            query_id: query_id.to_owned(),
            sink_id: sink_id.to_owned(),
        })
    }

    /// The Iceberg snapshot-summary entries carrying this mark at `epoch`.
    #[must_use]
    pub fn iceberg_summary(&self, epoch: u64) -> [(&'static str, String); 3] {
        [
            (ICEBERG_QUERY_ID, self.query_id.clone()),
            (ICEBERG_SINK_ID, self.sink_id.clone()),
            (ICEBERG_EPOCH, epoch.to_string()),
        ]
    }

    /// The mark and epoch an Iceberg snapshot summary carries, looked up by key; `None`
    /// unless all three keys are present and valid.
    #[must_use]
    pub fn from_iceberg_summary<'a>(get: impl Fn(&str) -> Option<&'a str>) -> Option<(Self, u64)> {
        let query_id = get(ICEBERG_QUERY_ID)?;
        let sink_id = get(ICEBERG_SINK_ID)?;
        let epoch = get(ICEBERG_EPOCH)?.parse::<u64>().ok()?;
        Self::valid(query_id, sink_id).then(|| {
            (
                Self {
                    query_id: query_id.to_owned(),
                    sink_id: sink_id.to_owned(),
                },
                epoch,
            )
        })
    }
}

impl fmt::Display for SinkMark {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "query {} sink {}", self.query_id, self.sink_id)
    }
}

/// The newest commit carrying a sink's mark (`MvTable::newest_own_commit`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct OwnCommit {
    /// The table version the commit made.
    pub version: TableVersion,
    /// The epoch (group commit) it recorded: Delta's `txn` version, Iceberg's `krishiv.epoch`.
    pub epoch: u64,
    /// The commit's Krishiv tags (Delta `commitInfo.tags`, Iceberg summary `krishiv.*` keys).
    pub tags: Vec<(String, String)>,
}

impl OwnCommit {
    /// A commit at `version` that recorded `epoch`, with `tags`.
    #[must_use]
    pub fn new(version: TableVersion, epoch: u64, tags: Vec<(String, String)>) -> Self {
        Self {
            version,
            epoch,
            tags,
        }
    }
}

/// What happened to an MV table after the version the MV recorded (ADR 0018 item 6).
/// Every variant carries the head the check read.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum TableCheck {
    /// Only the MV's own commits, accepted metadata-only commits and compactions.
    Clean {
        /// The head read.
        head: TableVersion,
    },
    /// A foreign data-changing commit, or a head that no longer descends from the
    /// recorded version.
    ModifiedExternally {
        /// The head read.
        head: TableVersion,
        /// The first such commit (the head for a head that does not descend).
        version: TableVersion,
        /// The mark it carries when another Krishiv sink (an abandoned or replaced root) wrote it.
        writer: Option<SinkMark>,
    },
    /// A metadata-only change outside the MV table's allow-list (design §3.1).
    MetadataChanged {
        /// The head read.
        head: TableVersion,
        /// The commit that made the change (the head when no commit can be named).
        version: TableVersion,
        /// What changed.
        change: MetadataChange,
        /// The mark that commit carries when another Krishiv sink wrote it.
        writer: Option<SinkMark>,
    },
    /// The recorded version is no longer in the table's history.
    HistoryExpired {
        /// The head read.
        head: TableVersion,
    },
}

impl TableCheck {
    /// The head the check read.
    #[must_use]
    pub fn head(&self) -> &TableVersion {
        match self {
            Self::Clean { head }
            | Self::ModifiedExternally { head, .. }
            | Self::MetadataChanged { head, .. }
            | Self::HistoryExpired { head } => head,
        }
    }

    /// Whether the table is as the MV left it.
    #[must_use]
    pub fn is_clean(&self) -> bool {
        matches!(self, Self::Clean { .. })
    }

    /// The other Krishiv sink that made the change, if one did.
    #[must_use]
    pub fn writer(&self) -> Option<&SinkMark> {
        match self {
            Self::ModifiedExternally { writer, .. } | Self::MetadataChanged { writer, .. } => {
                writer.as_ref()
            }
            Self::Clean { .. } | Self::HistoryExpired { .. } => None,
        }
    }
}

/// A constraint added to an MV table.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConstraintChange {
    /// A column made `NOT NULL` (Delta) or `required` (Iceberg).
    NotNull {
        /// The column's name.
        column: String,
    },
    /// A Delta `CHECK` constraint.
    Check {
        /// The constraint's name.
        name: String,
    },
}

/// A metadata-only change that makes an MV table not clean (design §3.1, r4 F8 table).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum MetadataChange {
    /// A column added, dropped, renamed or retyped, nested fields included.
    Schema,
    /// A property the MV table keeps (§2.4) changed, or an Iceberg row-level mode other
    /// than `merge-on-read` (absent included).
    Property {
        /// The property.
        key: String,
    },
    /// A constraint added.
    Constraint(ConstraintChange),
    /// The Delta column-mapping mode changed.
    ColumnMapping,
    /// The Delta partition columns changed.
    Partitioning,
    /// A protocol feature the writer supports was enabled (row tracking, for example).
    ProtocolFeature {
        /// The feature's name.
        feature: String,
    },
    /// Another table now stands at the MV table's location (Delta `metaData.id`, Iceberg
    /// table UUID).
    TableReplaced,
    /// A change the classifier does not recognise.
    Unrecognized {
        /// What was seen.
        what: String,
    },
}

/// What a full refresh does about a [`MetadataChange`] (design §3.1, r4 F8 table).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FullRefreshAction {
    /// The overwrite puts back Q's schema and §2.4's properties.
    Revert,
    /// The overwrite writes every file under the table's current metadata.
    Absorb,
    /// No refresh runs: `KRISHIV_MV_TABLE_METADATA_UNSUPPORTED` in every mode.
    Refuse,
}

impl MetadataChange {
    /// What a full refresh does about this change. An unrecognised change is refused:
    /// an overwrite under metadata Krishiv does not understand could break the table.
    #[must_use]
    pub fn full_refresh_action(&self) -> FullRefreshAction {
        match self {
            Self::Schema | Self::Property { .. } => FullRefreshAction::Revert,
            Self::ColumnMapping | Self::Partitioning | Self::ProtocolFeature { .. } => {
                FullRefreshAction::Absorb
            }
            Self::Constraint(_) | Self::TableReplaced | Self::Unrecognized { .. } => {
                FullRefreshAction::Refuse
            }
        }
    }
}

impl fmt::Display for MetadataChange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Schema => f.write_str("schema change"),
            Self::Property { key } => write!(f, "property `{key}` changed"),
            Self::Constraint(ConstraintChange::NotNull { column }) => {
                write!(f, "NOT NULL constraint on `{column}` added")
            }
            Self::Constraint(ConstraintChange::Check { name }) => {
                write!(f, "CHECK constraint `{name}` added")
            }
            Self::ColumnMapping => f.write_str("column mapping mode changed"),
            Self::Partitioning => f.write_str("partitioning changed"),
            Self::ProtocolFeature { feature } => write!(f, "protocol feature `{feature}` enabled"),
            Self::TableReplaced => f.write_str("table replaced"),
            Self::Unrecognized { what } => write!(f, "unrecognised metadata change ({what})"),
        }
    }
}

/// The MV-only calls on an MV's lake table (ADR 0018 item 6). Each reads metadata only.
pub trait MvTable: Send + Sync {
    /// The commits after `since` up to the head, classified. `table_id` is the catalog
    /// entry's: a head of another table id is `MetadataChanged { TableReplaced }` before
    /// anything else is read. The order of the tests (design §3.1): table id; `since`
    /// still present (else `HistoryExpired`); the head descends from `since` (else
    /// `ModifiedExternally` at the head); Iceberg only, the head metadata; then the walk
    /// of the commits after `since`. The first that fails decides.
    fn check<'a>(
        &'a self,
        since: TableVersion,
        own: &'a SinkMark,
        table_id: &'a str,
    ) -> BoxFuture<'a, Result<TableCheck>>;

    /// The newest commit carrying `own`, if any (S0 §6.2, commit protocol D-8).
    fn newest_own_commit<'a>(
        &'a self,
        own: &'a SinkMark,
    ) -> BoxFuture<'a, Result<Option<OwnCommit>>>;
}

#[cfg(test)]
mod tests;
