// SPDX-License-Identifier: Apache-2.0
//! Where materialized view entries and their refresh history are kept (F-50).
//!
//! [`MvStore`] is separate from the session's table catalog because every method can fail: a disk
//! error must be reported, never read as "no such view". The in-memory implementation here serves
//! tests and sessions without a file; a durable one is built over the same records, whose bytes
//! are [`MvEntry::encode`] and [`RefreshRecord::encode`] (versioned).

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Mutex, MutexGuard, PoisonError};

use krishiv_common::PrincipalKind;
#[cfg(feature = "delta")]
use krishiv_common::error::ClientError;
use krishiv_common::error::KrishivError;
use serde::{Deserialize, Serialize};

/// The format [`MvEntry::encode`] writes. A reader takes this one and the one before it.
///
/// Format 2 added the state roots and source marks of [`MvState`]. A format 1 entry reads as a view without
/// saved state, so its next refresh that has work recomputes the whole view.
pub const ENTRY_FORMAT_VERSION: u32 = 2;

/// The parts of a view's name, catalog first, as the store keys it.
pub type MvName = Vec<String>;

/// The lake format of a view's table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum MvFormat {
    /// Delta Lake.
    Delta,
    /// Apache Iceberg.
    Iceberg,
}

/// Where a view's rows are. A later kind is a new variant and a new [`ENTRY_FORMAT_VERSION`].
// Decision: ADR 0018, update 2026-12-07, item 2.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum MvStorage {
    /// The lake table is the table of record.
    Lake {
        /// Its format.
        format: MvFormat,
        /// Its location.
        location: String,
        /// Its catalog name; `None` for a path-based Delta view.
        table_ident: Option<String>,
    },
}

/// Who the view's refreshes run as.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MvOwner {
    /// The principal's name.
    pub name: String,
    /// The principal's tenant.
    pub tenant: Option<String>,
    /// Whether it is a service principal.
    pub service: bool,
}

impl MvOwner {
    /// The owner of a view `name` creates.
    #[must_use]
    pub fn new(name: impl Into<String>, tenant: Option<String>, kind: PrincipalKind) -> Self {
        Self {
            name: name.into(),
            tenant,
            service: kind == PrincipalKind::Service,
        }
    }
}

/// The definition a view was created with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MvDefinition {
    /// The query's text, as written.
    pub query: String,
    /// The catalog that was current at `CREATE`: names in `query` resolve against it.
    pub current_catalog: String,
    /// The namespace that was current at `CREATE`.
    pub current_namespace: Vec<String>,
    /// `PRIMARY KEY` columns; empty when none was written.
    pub primary_key: Vec<String>,
    /// `REFRESH EVERY`'s interval text; `None` is `REFRESH MANUAL`.
    pub every: Option<String>,
    /// `INCREMENTAL AUTO | ALWAYS | NEVER`, by its keyword.
    pub incremental: String,
    /// The session settings at `CREATE` that say what `query` means, by key: every refresh runs under them. The SQL
    /// path then is the value of `krishiv.sql.defaultPath`, and the session's Spark release that of `spark.version`.
    /// Empty for a view recorded without them, which is refreshed under the settings of the session that asks.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub settings: BTreeMap<String, String>,
}

/// What the last refresh that wrote the table recorded.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MvState {
    /// The version each source was read at, by source name.
    pub source_versions: BTreeMap<String, String>,
    /// Every Delta table that refresh read, in `source_versions`' shape. Kept also when the
    /// versions are not (a clock function, a source that is not Delta): it is the view's lineage.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub source_tables: BTreeMap<String, String>,
    /// The view table's version that refresh committed; `None` before the first one.
    pub table_version: Option<i64>,
    /// The fingerprint of the definition that refresh ran (design M4 §3.1).
    pub refreshed_def: Option<String>,
    /// The number of the last sink commit: the next one is larger.
    pub epoch: u64,
    /// The fingerprint of the analyzed definition the last refresh ran, as
    /// `<fingerprint version>:<32 hex digits>`.
    #[serde(default)]
    pub plan_fp: Option<String>,
    /// The view's data time, in microseconds since the Unix epoch: its rows hold every commit
    /// of its sources up to then. `None` when unknown. A refresh that finds nothing new moves it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_time_us: Option<i64>,
    /// When the newest source commit it read was made, in microseconds since the Unix epoch;
    /// `None` when no source tells.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_commit_time_us: Option<i64>,
    /// The saved state an incremental refresh continues from; `None` when there is none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<RootRef>,
    /// The root of a full refresh that has begun and is not yet recorded as [`Self::root`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_root: Option<PendingRoot>,
    /// The roots given up, whose refresher may still commit to the view's table.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub abandoned_roots: Vec<AbandonedRoot>,
    /// What each source was read at, by the root of its table.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub source_reads: BTreeMap<String, SourceMark>,
    /// The row count and the sum of the row hashes of the view's table at [`Self::table_version`], as
    /// `<version>:<rows>:<32 hex digits>`; `None` when unknown. Every write of the table sets it or clears it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_sum: Option<String>,
}

impl MvState {
    /// Gives up the saved state, after a commit that did not write any. Its query ids are kept with the
    /// time `now_us`: a refresher elsewhere may still commit under one.
    #[cfg(feature = "delta")]
    pub(crate) fn abandon_roots(&mut self, now_us: i64) {
        let root = self.root.take().map(|r| r.query_id);
        let pending = self.pending_root.take().map(|r| r.query_id);
        let given_up = root.into_iter().chain(pending);
        self.abandoned_roots
            .extend(given_up.map(|query_id| AbandonedRoot {
                query_id,
                abandoned_us: now_us,
            }));
    }
}

/// The checkpoint root that holds a view's saved state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RootRef {
    /// Its location.
    pub location: String,
    /// The id of the query that writes it, and part of the mark of that query's commits.
    pub query_id: String,
    /// The last epoch the entry records.
    pub epoch: u64,
    /// The rows each source held when the order of its joins was chosen, by the root of the source's table. The
    /// state fits only a plan with that order. Empty when the joins are as the query has them.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub source_rows: BTreeMap<String, u64>,
}

/// The checkpoint root of a full refresh, written to the entry before that refresh's first epoch opens so that
/// a refresh after a crash finds it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingRoot {
    /// Its location.
    pub location: String,
    /// The id of the query that writes it.
    pub query_id: String,
    /// The fingerprint of the definition the refresh runs, in the form of [`MvState::plan_fp`].
    pub def_fp: String,
    /// The deployment the refresh belongs to; `None` outside a pipeline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deployment_version: Option<u64>,
    /// The refresh's reasons by name, the primary one first.
    pub reasons: Vec<String>,
    /// Whether the refresh must overwrite the table, not commit the difference to it.
    pub overwrite: bool,
    /// [`RootRef::source_rows`].
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub source_rows: BTreeMap<String, u64>,
    /// The sources by table root, as the refresh found them. A refresh of other tables may not go on with the
    /// root; without a value none may.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub source_reads: BTreeMap<String, SourceMark>,
    /// What the refreshes that took the root over found, where it differs from [`Self::source_reads`]: each of them
    /// may have committed its versions, or left an epoch open at them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub taken_over_at: Vec<SourceMark>,
}

/// A checkpoint root that was given up.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AbandonedRoot {
    /// The id of the query that wrote it.
    pub query_id: String,
    /// When it was given up, in microseconds since the Unix epoch.
    pub abandoned_us: i64,
}

/// What a refresh read of one source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceMark {
    /// The table's own id: a table created again at the same root is another table.
    pub table_id: String,
    /// The version read.
    pub version: u64,
}

/// One materialized view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MvEntry {
    /// [`ENTRY_FORMAT_VERSION`] when written by this build.
    pub entry_format_version: u32,
    /// The view's id: unique for one `CREATE`, and the sink mark of its commits.
    pub id: String,
    /// The view's name.
    pub name: MvName,
    /// Who its refreshes run as.
    pub owner: MvOwner,
    /// What it computes.
    pub definition: MvDefinition,
    /// Where its rows are.
    pub storage: MvStorage,
    /// The view table's own id, once the table exists.
    pub table_id: Option<String>,
    /// What the last refresh recorded.
    pub state: MvState,
}

/// The version alone, read before the rest so that a newer entry is refused by its version and
/// not by whatever its fields look like.
#[derive(Deserialize)]
struct Version {
    entry_format_version: u32,
}

impl MvEntry {
    /// The entry's stored form.
    ///
    /// # Errors
    /// An internal error when it cannot be serialized.
    pub fn encode(&self) -> Result<Vec<u8>, KrishivError> {
        serde_json::to_vec(self)
            .map_err(|e| crate::session::internal(format!("materialized view entry: {e}")))
    }

    /// Reads [`Self::encode`]'s form, or that of the format before it. The entry has this build's format either
    /// way, so what is written back is of the format it says.
    ///
    /// # Errors
    /// `KRISHIV_MV_CATALOG_UNREADABLE` when the bytes are damaged, of a newer format, or name a
    /// storage kind this build does not know.
    pub fn decode(bytes: &[u8]) -> Result<Self, KrishivError> {
        let Version {
            entry_format_version,
        } = serde_json::from_slice(bytes).map_err(|e| unreadable(e.to_string()))?;
        if entry_format_version > ENTRY_FORMAT_VERSION {
            return Err(unreadable(format!(
                "entry format {entry_format_version} is newer than {ENTRY_FORMAT_VERSION}"
            )));
        }
        let entry: Self = serde_json::from_slice(bytes).map_err(|e| unreadable(e.to_string()))?;
        Ok(Self {
            entry_format_version: ENTRY_FORMAT_VERSION,
            ..entry
        })
    }
}

fn unreadable(reason: String) -> KrishivError {
    krishiv_common::error::KrishivMvCatalogUnreadable { reason }.into()
}

/// What made a refresh run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RefreshTrigger {
    /// `CREATE MATERIALIZED VIEW`'s first refresh.
    Create,
    /// `REFRESH MATERIALIZED VIEW`.
    Manual,
    /// The `EVERY` schedule.
    Schedule,
    /// A pipeline run.
    Pipeline,
}

/// How a refresh ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
#[non_exhaustive]
pub enum RefreshOutcome {
    /// The table was written.
    Committed {
        /// The version written.
        table_version: i64,
        /// The rows written.
        rows: u64,
    },
    /// No source had changed: nothing ran and nothing was written.
    Skipped,
    /// The refresh failed; the view is as the last successful one left it.
    Failed {
        /// The error class.
        class: String,
        /// The error text.
        message: String,
    },
}

/// One refresh in a view's history.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefreshRecord {
    /// When it started, in microseconds since the Unix epoch.
    pub started_us: i64,
    /// How long it ran, in microseconds.
    pub duration_us: u64,
    /// What made it run.
    pub trigger: RefreshTrigger,
    /// Its refresh reasons by name, the primary one first (M1 §5).
    pub reasons: Vec<String>,
    /// The source versions it read.
    pub source_versions: BTreeMap<String, String>,
    /// How it ended.
    pub outcome: RefreshOutcome,
    /// The view's data time before it, in microseconds since the Unix epoch; `None` when unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_time_before_us: Option<i64>,
    /// The view's data time after it; as before when it failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_time_after_us: Option<i64>,
    /// Why the plan of an incremental refresh could not be built, of a refresh that recomputed the view for that.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_error: Option<PlanError>,
    /// What the cost rule of an `INCREMENTAL AUTO` view found; `None` when it was not asked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost: Option<RefreshCost>,
    /// The refresh finished what an interrupted one had begun and then applied newer changes: the `rows` of its
    /// outcome are those of all its commits, not the rows of the view.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rows_are_a_sum: bool,
}

/// What the cost rule compared before it chose between the changes and a recompute. A field is `None` when the
/// sources did not tell enough to know it, and the refresh was then incremental.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefreshCost {
    /// The rows added to and removed from the sources since the last refresh; an updated row counts in both.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_rows: Option<u64>,
    /// The part of the view that the changes were estimated to reach, in thousandths.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimate_permille: Option<u32>,
    /// The part from which on the view is recomputed, in thousandths.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threshold_permille: Option<u32>,
}

/// An error that stopped the planning of an incremental refresh, as users may read it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanError {
    /// The error class.
    pub class: String,
    /// The error text.
    pub message: String,
}

#[cfg(feature = "delta")]
impl PlanError {
    pub(crate) fn of(error: &KrishivError) -> Self {
        Self::of_client(&error.for_client())
    }

    pub(crate) fn of_client(client: &ClientError) -> Self {
        Self {
            class: client.error().error_class().name().to_owned(),
            message: client.error().message().to_string(),
        }
    }
}

impl RefreshRecord {
    /// The record's stored form.
    ///
    /// # Errors
    /// An internal error when it cannot be serialized.
    pub fn encode(&self) -> Result<Vec<u8>, KrishivError> {
        serde_json::to_vec(self)
            .map_err(|e| crate::session::internal(format!("materialized view history: {e}")))
    }

    /// Reads [`Self::encode`]'s form.
    ///
    /// # Errors
    /// `KRISHIV_MV_CATALOG_UNREADABLE` when the bytes are damaged.
    pub fn decode(bytes: &[u8]) -> Result<Self, KrishivError> {
        serde_json::from_slice(bytes).map_err(|e| unreadable(e.to_string()))
    }
}

/// How a drift check ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
#[non_exhaustive]
pub enum CheckOutcome {
    /// The table holds the rows its query gives over the recorded source versions.
    Clean,
    /// It did not.
    Drifted {
        /// The groups of rows (by hash of the whole row) that differed.
        groups: u32,
        /// The rows the table lacked, duplicates counted.
        missing: u64,
        /// The rows the table should not have held, duplicates counted.
        extra: u64,
        /// The table version of the repair; `None` when the repair did not commit.
        repaired: Option<i64>,
    },
    /// The view could not be compared; says nothing about drift.
    NotChecked {
        /// Why.
        reason: String,
    },
    /// The check failed; says nothing about drift.
    Failed {
        /// The error class.
        class: String,
        /// The error text.
        message: String,
    },
}

/// One drift check in a view's history.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckRecord {
    /// When it started, in microseconds since the epoch.
    pub started_us: i64,
    /// How long it ran, in microseconds.
    pub duration_us: u64,
    /// The version of the view's table it compared.
    pub table_version: Option<i64>,
    /// The source versions it recomputed the view at.
    pub source_versions: BTreeMap<String, String>,
    /// The rows the recompute gave.
    pub rows: u64,
    /// How it ended.
    pub outcome: CheckOutcome,
}

impl CheckRecord {
    /// The record's stored form.
    ///
    /// # Errors
    /// An internal error when it cannot be serialized.
    pub fn encode(&self) -> Result<Vec<u8>, KrishivError> {
        serde_json::to_vec(self)
            .map_err(|e| crate::session::internal(format!("materialized view checks: {e}")))
    }

    /// Reads [`Self::encode`]'s form.
    ///
    /// # Errors
    /// `KRISHIV_MV_CATALOG_UNREADABLE` when the bytes are damaged.
    pub fn decode(bytes: &[u8]) -> Result<Self, KrishivError> {
        serde_json::from_slice(bytes).map_err(|e| unreadable(e.to_string()))
    }
}

/// An entry as the store holds it. `revision` changes on every write of the entry and is what
/// [`MvStore::replace`] checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredMv {
    /// The entry.
    pub entry: MvEntry,
    /// Its revision.
    pub revision: u64,
}

/// The store of materialized views. Every method is atomic.
pub trait MvStore: Send + Sync {
    /// The view named `name`, if there is one.
    ///
    /// # Errors
    /// The store cannot be read.
    fn get(&self, name: &[String]) -> Result<Option<StoredMv>, KrishivError>;

    /// Every view, ordered by name.
    ///
    /// # Errors
    /// The store cannot be read.
    fn list(&self) -> Result<Vec<StoredMv>, KrishivError>;

    /// Adds `entry` and returns its revision; `None`, writing nothing, when its name is taken.
    ///
    /// # Errors
    /// The store cannot be written.
    fn create(&self, entry: MvEntry) -> Result<Option<u64>, KrishivError>;

    /// Replaces the entry of `entry.name` when it is still at `revision`, and returns the new
    /// revision; `None`, writing nothing, when it has changed or is gone. An entry with another id is another view:
    /// it starts without the history and the checks of the one it replaces.
    ///
    /// # Errors
    /// The store cannot be written.
    fn replace(&self, entry: MvEntry, revision: u64) -> Result<Option<u64>, KrishivError>;

    /// Removes the view and its history; `false` when there was none.
    ///
    /// # Errors
    /// The store cannot be written.
    fn remove(&self, name: &[String]) -> Result<bool, KrishivError>;

    /// Appends `record` to the history of the view with id `id` and keeps its newest `keep`
    /// records. A record of a view that was removed, or re-created under another id, is
    /// discarded.
    ///
    /// # Errors
    /// The store cannot be written.
    fn record(
        &self,
        name: &[String],
        id: &str,
        record: RefreshRecord,
        keep: usize,
    ) -> Result<(), KrishivError>;

    /// The history of `name`, oldest first.
    ///
    /// # Errors
    /// The store cannot be read.
    fn history(&self, name: &[String]) -> Result<Vec<RefreshRecord>, KrishivError>;

    /// Appends `record` to the drift checks of the view, as [`Self::record`] does to its history.
    ///
    /// # Errors
    /// The store cannot be written.
    fn record_check(
        &self,
        name: &[String],
        id: &str,
        record: CheckRecord,
        keep: usize,
    ) -> Result<(), KrishivError>;

    /// The drift checks of `name`, oldest first.
    ///
    /// # Errors
    /// The store cannot be read.
    fn checks(&self, name: &[String]) -> Result<Vec<CheckRecord>, KrishivError>;

    /// Takes the lease of the refresh schedule for `holder`, or renews it, until `length_us` after
    /// `now_us`; `false`, writing nothing, while another holder has it ([`ScheduleLease::take`]).
    /// The holder gives it up with a length of 0.
    ///
    /// The lease only keeps two servers from doing the same work: it guards no commit. By default every
    /// holder gets it, which is right for a store that one server uses.
    ///
    /// # Errors
    /// The store cannot be written.
    fn lease_schedule(
        &self,
        holder: &str,
        now_us: i64,
        length_us: i64,
    ) -> Result<bool, KrishivError> {
        let _ = (holder, now_us, length_us);
        Ok(true)
    }
}

/// Who runs the refresh schedule of a store's views, and until when (microseconds since the epoch).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleLease {
    /// The schedule that has the lease.
    pub holder: String,
    /// When it was taken or last renewed.
    pub taken_us: i64,
    /// When it ends unless it is renewed.
    pub until_us: i64,
}

impl ScheduleLease {
    /// The lease that `holder` gets at `now_us` when `held` is the stored one; `None` while another
    /// holder has it. A lease that seems to come from the future by more than its own length was taken
    /// before the clock was set back, and does not count.
    #[must_use]
    pub fn take(held: Option<&Self>, holder: &str, now_us: i64, length_us: i64) -> Option<Self> {
        let free = held.is_none_or(|held| {
            let length = held.until_us.saturating_sub(held.taken_us);
            held.holder == holder
                || now_us >= held.until_us
                || held.taken_us.saturating_sub(now_us) > length
        });
        free.then(|| Self {
            holder: holder.to_owned(),
            taken_us: now_us,
            until_us: now_us.saturating_add(length_us),
        })
    }
}

#[derive(Debug)]
struct Held {
    stored: StoredMv,
    history: VecDeque<RefreshRecord>,
    checks: VecDeque<CheckRecord>,
}

#[derive(Default, Debug)]
struct Views {
    by_name: BTreeMap<MvName, Held>,
    /// The last revision given out. One counter for all views, so that a view re-created under a
    /// name never repeats a revision of the one before.
    revision: u64,
    lease: Option<ScheduleLease>,
}

/// An [`MvStore`] that lives as long as the process.
#[derive(Default, Debug)]
pub struct MemoryMvStore {
    views: Mutex<Views>,
}

impl MemoryMvStore {
    /// An empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn views(&self) -> MutexGuard<'_, Views> {
        // No method can panic with the map half changed.
        self.views.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn push_newest<T>(records: &mut VecDeque<T>, record: T, keep: usize) {
    records.push_back(record);
    while records.len() > keep {
        records.pop_front();
    }
}

impl MvStore for MemoryMvStore {
    fn get(&self, name: &[String]) -> Result<Option<StoredMv>, KrishivError> {
        Ok(self.views().by_name.get(name).map(|h| h.stored.clone()))
    }

    fn list(&self) -> Result<Vec<StoredMv>, KrishivError> {
        Ok(self
            .views()
            .by_name
            .values()
            .map(|h| h.stored.clone())
            .collect())
    }

    fn create(&self, entry: MvEntry) -> Result<Option<u64>, KrishivError> {
        let mut views = self.views();
        if views.by_name.contains_key(&entry.name) {
            return Ok(None);
        }
        views.revision += 1;
        let revision = views.revision;
        views.by_name.insert(
            entry.name.clone(),
            Held {
                stored: StoredMv { entry, revision },
                history: VecDeque::new(),
                checks: VecDeque::new(),
            },
        );
        Ok(Some(revision))
    }

    fn replace(&self, entry: MvEntry, revision: u64) -> Result<Option<u64>, KrishivError> {
        let mut views = self.views();
        let next = views.revision + 1;
        let Some(held) = views
            .by_name
            .get_mut(&entry.name)
            .filter(|h| h.stored.revision == revision)
        else {
            return Ok(None);
        };
        if held.stored.entry.id != entry.id {
            held.history.clear();
            held.checks.clear();
        }
        held.stored = StoredMv {
            entry,
            revision: next,
        };
        views.revision = next;
        Ok(Some(next))
    }

    fn remove(&self, name: &[String]) -> Result<bool, KrishivError> {
        Ok(self.views().by_name.remove(name).is_some())
    }

    fn record(
        &self,
        name: &[String],
        id: &str,
        record: RefreshRecord,
        keep: usize,
    ) -> Result<(), KrishivError> {
        let mut views = self.views();
        if let Some(held) = views
            .by_name
            .get_mut(name)
            .filter(|h| h.stored.entry.id == id)
        {
            push_newest(&mut held.history, record, keep);
        }
        Ok(())
    }

    fn history(&self, name: &[String]) -> Result<Vec<RefreshRecord>, KrishivError> {
        Ok(self
            .views()
            .by_name
            .get(name)
            .map(|h| h.history.iter().cloned().collect())
            .unwrap_or_default())
    }

    fn record_check(
        &self,
        name: &[String],
        id: &str,
        record: CheckRecord,
        keep: usize,
    ) -> Result<(), KrishivError> {
        let mut views = self.views();
        if let Some(held) = views
            .by_name
            .get_mut(name)
            .filter(|h| h.stored.entry.id == id)
        {
            push_newest(&mut held.checks, record, keep);
        }
        Ok(())
    }

    fn checks(&self, name: &[String]) -> Result<Vec<CheckRecord>, KrishivError> {
        Ok(self
            .views()
            .by_name
            .get(name)
            .map(|h| h.checks.iter().cloned().collect())
            .unwrap_or_default())
    }

    fn lease_schedule(
        &self,
        holder: &str,
        now_us: i64,
        length_us: i64,
    ) -> Result<bool, KrishivError> {
        let mut views = self.views();
        let lease = ScheduleLease::take(views.lease.as_ref(), holder, now_us, length_us);
        let held = lease.is_some();
        if held {
            views.lease = lease;
        }
        Ok(held)
    }
}

#[cfg(test)]
mod tests;
