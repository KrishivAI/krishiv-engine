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

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::future::BoxFuture;

use crate::Result;
use crate::error::internal;
pub use crate::planner::TableVersion;

mod delta;
pub use self::delta::{
    DeltaAttempt, DeltaCounts, KeyEncoder, MAX_DELTA_ATTEMPTS, MvDelta, commit_delta,
};
mod fence;
mod lost_mark;
mod observer;
pub use self::fence::{SINK_FENCE, SinkFence, StoredFence};
mod writer;
pub use self::lost_mark::{GroupAction, GroupCommit, OnLostMark, mark_lost};
pub use self::observer::{SinkCommitObserver, SinkCommitted};
pub use self::writer::{SINK_WRITER, SinkLineage, SinkWriter, StoredWriter};

/// Iceberg snapshot-summary key holding the writing query's id (commit protocol D-8).
pub const ICEBERG_QUERY_ID: &str = "krishiv.query-id";
/// Iceberg snapshot-summary key holding the writing sink's id.
pub const ICEBERG_SINK_ID: &str = "krishiv.sink-id";
/// Iceberg snapshot-summary key holding the epoch (group commit) the snapshot committed.
pub const ICEBERG_EPOCH: &str = "krishiv.epoch";

/// Iceberg snapshot-summary key holding the MV's source versions (design §2.4).
pub const ICEBERG_MV_SOURCE_VERSIONS: &str = "krishiv.mv.source-versions";
/// Delta `commitInfo.tags` key holding the MV's source versions (design §2.4).
pub const DELTA_MV_SOURCE_VERSIONS: &str = "krishiv.mv.sourceVersions";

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

    /// The `appId` of the second Delta `txn`, whose version is the
    /// [`SinkWriter::delta_stamp`] of the commit's writer. It never reads as a mark.
    #[must_use]
    pub fn delta_writer_app_id(&self) -> String {
        format!("{}/{}/writer", self.query_id, self.sink_id)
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
    /// The table id (Delta `metaData.id`, Iceberg table UUID) of the snapshot the commit was
    /// found in. `None` when the format could not say; a replay is then not tied to a table.
    pub table_id: Option<String>,
    /// The run that wrote it; `None` for a commit of a build that did not record one.
    pub writer: Option<StoredWriter>,
}

impl OwnCommit {
    /// A commit at `version` that recorded `epoch`, with `tags`.
    #[must_use]
    pub fn new(version: TableVersion, epoch: u64, tags: Vec<(String, String)>) -> Self {
        Self {
            version,
            epoch,
            tags,
            table_id: None,
            writer: None,
        }
    }

    /// The commit with the writer it records.
    #[must_use]
    pub fn with_writer(mut self, writer: Option<StoredWriter>) -> Self {
        self.writer = writer;
        self
    }

    /// The commit with the table id of the snapshot it was found in.
    #[must_use]
    pub fn with_table_id(mut self, table_id: impl Into<String>) -> Self {
        self.table_id = Some(table_id.into());
        self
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

/// One MV sink commit's identity: the mark, the epoch (group commit) `c` and the source
/// versions the epoch read (design §2.4, §3.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MvCommit {
    mark: SinkMark,
    epoch: u64,
    source_versions: BTreeMap<String, String>,
    max_attempts: usize,
    writer: Option<SinkLineage>,
    fence: Option<SinkFence>,
}

impl MvCommit {
    /// The commit of `epoch` by `mark`, having read `source_versions` (source ident to version).
    #[must_use]
    pub fn new(mark: SinkMark, epoch: u64, source_versions: BTreeMap<String, String>) -> Self {
        Self {
            mark,
            epoch,
            source_versions,
            max_attempts: MAX_DELTA_ATTEMPTS,
            writer: None,
            fence: None,
        }
    }

    /// Records the committing run, and refuses the commit when the sink's newest commit is of
    /// a run outside `lineage` (commit protocol §7.2). Without it no writer is recorded or
    /// checked.
    #[must_use]
    pub fn with_writer(mut self, lineage: SinkLineage) -> Self {
        self.writer = Some(lineage);
        self
    }

    /// The committing run and those it took over from.
    #[must_use]
    pub fn writer(&self) -> Option<&SinkLineage> {
        self.writer.as_ref()
    }

    /// Records the start's writer token and generation in the table's state, and refuses the
    /// commit when the table has seen a higher one (ADR 0085). Without it none is recorded or
    /// checked.
    #[must_use]
    pub fn with_fence(mut self, fence: SinkFence) -> Self {
        self.fence = Some(fence);
        self
    }

    /// The start's writer token and generation.
    #[must_use]
    pub fn fence(&self) -> Option<&SinkFence> {
        self.fence.as_ref()
    }

    /// Sets how many attempts [`commit_delta`] makes after lost races (at least 1): the commit
    /// protocol's retry budget of the table's format (Delta: `krishiv.delta.maxCommitAttempts`),
    /// which the caller above the format crates reads. Default [`MAX_DELTA_ATTEMPTS`].
    #[must_use]
    pub fn with_max_attempts(mut self, attempts: u64) -> Self {
        self.max_attempts = usize::try_from(attempts).unwrap_or(usize::MAX).max(1);
        self
    }

    /// The attempt bound of [`commit_delta`].
    #[must_use]
    pub fn max_attempts(&self) -> usize {
        self.max_attempts
    }

    /// The mark.
    #[must_use]
    pub fn mark(&self) -> &SinkMark {
        &self.mark
    }

    /// The epoch `c`.
    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// The source versions, by source ident.
    #[must_use]
    pub fn source_versions(&self) -> &BTreeMap<String, String> {
        &self.source_versions
    }

    /// `krishiv.mv.source-versions` / `krishiv.mv.sourceVersions`: a compact JSON map
    /// `{source ident: version}`, keys sorted (derived; ADR 0018 item 4).
    #[must_use]
    pub fn source_versions_json(&self) -> String {
        let map: serde_json::Map<String, serde_json::Value> = self
            .source_versions
            .iter()
            .map(|(k, v)| (k.clone(), serde_json::Value::String(v.clone())))
            .collect();
        serde_json::Value::Object(map).to_string()
    }
}

/// What an MV sink commit did (design §3.2).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SinkCommit {
    /// The commit landed and made `version`.
    Committed {
        /// The version made.
        version: TableVersion,
    },
    /// A commit carrying this mark at an epoch at or above `c` is already in the table
    /// (a replay, §4.1 cases 2 and 3): nothing written.
    NoOp {
        /// The version of that commit.
        version: TableVersion,
    },
    /// An incremental group with nothing to append (NEW-EC): no commit.
    SkippedEmpty,
    /// The table is not as the MV left it (§3.2 step 3): no commit. The refresher raises
    /// `KRISHIV_MV_CONCURRENT_EXTERNAL_WRITE` or `KRISHIV_MV_TABLE_HISTORY_EXPIRED` from it
    /// and retires the root.
    NotClean(TableCheck),
}

/// The format half of an MV sink (design §3.1): the writes, each one commit carrying the
/// mark, the epoch and the source versions. The conditions of §3.2 are [`commit_append`]'s,
/// [`commit_overwrite`]'s and [`commit_delta`]'s, shared by both formats.
///
/// Built over each format's write path until the commit protocol's `TableCommitter`
/// (D-12) lands, then re-seated on it.
pub trait MvSink: MvTable {
    /// Appends `rows` in one commit whose base is `head`. A conflict with a commit after
    /// `head` is this call's to resolve under the format's rules. `table_id` is the catalog
    /// entry's: a format that reopens `head` by path refuses a table with another id.
    fn append<'a>(
        &'a self,
        commit: &'a MvCommit,
        table_id: &'a str,
        head: TableVersion,
        rows: Vec<RecordBatch>,
    ) -> BoxFuture<'a, Result<TableVersion>>;

    /// Replaces every live file with `rows` in one commit (§2.5): the removals are built
    /// per attempt from that attempt's base, and the table schema is replaced by `schema`
    /// (nullable at every level) when the head's is not §2.5-equal to it. Empty `rows`
    /// still commit (a marker-only commit over an empty table).
    ///
    /// The head is classified first (§2.5, r7 F1): a table id other than `table_id`, or a
    /// kind §3.1 refuses (a constraint), is `NotClean(MetadataChanged)` and writes nothing;
    /// reverted kinds are put back by the commit, absorbed ones written under.
    fn overwrite<'a>(
        &'a self,
        commit: &'a MvCommit,
        table_id: &'a str,
        schema: SchemaRef,
        rows: Vec<RecordBatch>,
    ) -> BoxFuture<'a, Result<SinkCommit>>;

    /// One attempt of an incremental MERGE on `head`, the version `check` read (§2.2-§2.3,
    /// §3.2 step 4): `delta`'s retractions resolved to positions at `head` (fewer matches than
    /// retractions, or a keyed pure insert over a present key, is
    /// `KRISHIV_MV_TABLE_STATE_MISMATCH`), deleted and its inserts appended in one commit
    /// carrying the mark. A conflict with a commit after `head` that the format cannot rebase
    /// over is [`DeltaAttempt::LostRace`]; [`commit_delta`] then checks again.
    ///
    /// The default refuses (`KRISHIV_UNSUPPORTED_FEATURE`): a format without position deletes
    /// yet.
    fn apply_delta<'a>(
        &'a self,
        commit: &'a MvCommit,
        table_id: &'a str,
        head: TableVersion,
        delta: &'a MvDelta,
    ) -> BoxFuture<'a, Result<DeltaAttempt>> {
        let _ = (commit, table_id, head, delta);
        self::delta::unsupported("this format's")
    }

    /// Refuses `commit` when the table `table_id` names now stores a higher writer token or
    /// generation for its fence's scope, whichever query wrote it: what a commit checks, for the
    /// answers that make none. A commit without a fence, and a table with another id, pass.
    fn admit_fence<'a>(
        &'a self,
        commit: &'a MvCommit,
        table_id: &'a str,
    ) -> BoxFuture<'a, Result<()>>;

    /// Puts the table back to `to`, a version this sink's table had, in one commit that also
    /// carries `commit`'s mark and stores its fence (`SinkFence`, whose token is required): the
    /// first commit of a start after a rollback, made on a table whose head is still `to` too.
    /// `commit`'s epoch is the last one the start keeps; the epochs after it are written again.
    /// Commits of other writers after `to` are undone as well.
    ///
    /// `NoOp` when this start restored the table to `to` before.
    ///
    /// The default refuses (`KRISHIV_UNSUPPORTED_FEATURE`).
    fn restore<'a>(
        &'a self,
        commit: &'a MvCommit,
        table_id: &'a str,
        to: &'a TableVersion,
    ) -> BoxFuture<'a, Result<SinkCommit>> {
        let _ = (commit, table_id, to);
        Box::pin(async {
            Err(krishiv_common::error::KrishivUnsupportedFeature {
                feature: "restoring a stream sink's table of this format".to_owned(),
            }
            .into())
        })
    }
}

/// The table a refresh writes, as [`TableProvider::mv_sink`](crate::planner::TableProvider::mv_sink)
/// gives it.
pub struct MvTarget {
    /// The table's id (Iceberg's table UUID): the `table_id` of every call on the sink.
    pub table_id: String,
    /// The writes.
    pub sink: Arc<dyn MvSink>,
}

impl fmt::Debug for MvTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MvTarget")
            .field("table_id", &self.table_id)
            .finish_non_exhaustive()
    }
}

/// The mark check of §3.2 step 1 (commit protocol D-8): `NoOp` when the newest commit
/// carrying the mark recorded an epoch at or above `epoch`, in the table `table_id` names.
/// A mark found in another table (its id differs) is no replay: the caller goes on to
/// `check`, which reports `TableReplaced`. The commit's own table id is read from the same
/// snapshot as the mark, so an already-applied epoch stays a replay after older history
/// expires.
#[must_use]
pub fn mark_check(own: Option<&OwnCommit>, table_id: &str, epoch: u64) -> Option<SinkCommit> {
    own.filter(|c| c.epoch >= epoch && in_table(c, table_id))
        .map(|c| SinkCommit::NoOp {
            version: c.version.clone(),
        })
}

/// Whether `own` was found in the table `table_id` names, or the format could not say.
fn in_table(own: &OwnCommit, table_id: &str) -> bool {
    own.table_id
        .as_deref()
        .is_none_or(|id| id.trim().eq_ignore_ascii_case(table_id.trim()))
}

/// [`mark_check`] of the sink's newest commit, after the check of its writer: a commit of
/// another run is no replay, whatever its epoch. A writer whose token that commit's tag refuses
/// is told so here rather than answered with a no-op, and so is one that the table's own record
/// refuses: another query of its scope may have written since. For a write, the check that
/// decides is the one inside the table's commit.
async fn replayed<S: MvSink + ?Sized>(
    sink: &S,
    commit: &MvCommit,
    table_id: &str,
) -> Result<Option<SinkCommit>> {
    let own = sink.newest_own_commit(commit.mark()).await?;
    if let Some(own) = own.as_ref().filter(|c| in_table(c, table_id))
        && let (Some(lineage), Some(stored)) = (commit.writer(), &own.writer)
    {
        lineage.admit(commit.mark(), table_id, stored)?;
    }
    if let Some(own) = own.as_ref().filter(|c| in_table(c, table_id))
        && let Some(fence) = commit.fence()
    {
        let tag = own.tags.iter().find(|(key, _)| key == SINK_FENCE);
        fence.admit_tag(table_id, tag.map(|(_, text)| text.as_str()))?;
    }
    let done = mark_check(own.as_ref(), table_id, commit.epoch());
    if done.is_some() {
        sink.admit_fence(commit, table_id).await?;
    }
    Ok(done)
}

/// An incremental append (design §3.2, linear MVs): the mark check, `SkippedEmpty` for
/// no rows, `check(checked)` against the catalog entry's `table_id`, then one append
/// whose base is the checked head.
///
/// # Errors
/// The table's read and write errors.
pub async fn commit_append<S: MvSink + ?Sized>(
    sink: &S,
    commit: &MvCommit,
    checked: TableVersion,
    table_id: &str,
    rows: Vec<RecordBatch>,
) -> Result<SinkCommit> {
    if let Some(done) = replayed(sink, commit, table_id).await? {
        return Ok(done);
    }
    if rows.iter().all(|b| b.num_rows() == 0) {
        sink.admit_fence(commit, table_id).await?;
        return Ok(SinkCommit::SkippedEmpty);
    }
    let check = sink.check(checked, commit.mark(), table_id).await?;
    let TableCheck::Clean { head } = check else {
        return Ok(SinkCommit::NotClean(check));
    };
    let version = sink.append(commit, table_id, head, rows).await?;
    Ok(SinkCommit::Committed { version })
}

/// A full-refresh overwrite (design §2.5): the mark check, then the overwrite, which
/// commits unless the head is refused (no `SkippedEmpty`, no data condition).
///
/// # Errors
/// The table's read and write errors.
pub async fn commit_overwrite<S: MvSink + ?Sized>(
    sink: &S,
    commit: &MvCommit,
    table_id: &str,
    schema: SchemaRef,
    rows: Vec<RecordBatch>,
) -> Result<SinkCommit> {
    if let Some(done) = replayed(sink, commit, table_id).await? {
        return Ok(done);
    }
    sink.overwrite(commit, table_id, schema, rows).await
}

#[cfg(test)]
mod tests;
