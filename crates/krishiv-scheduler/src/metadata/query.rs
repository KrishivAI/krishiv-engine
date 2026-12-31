// SPDX-License-Identifier: Apache-2.0
//! What the log knows of a query: its submit, and the changes after it.

use krishiv_common::Principal;

use super::{CacheId, Digest, FillId, Opaque, PayloadRef, Secret, StageId, UnixMillis};

/// A query as its planner submitted it and the leader accepted it. It never
/// changes.
#[derive(Debug, Clone, PartialEq)]
pub struct Submit {
    /// The client's session.
    pub session: String,
    /// The client's operation. One principal can use an operation of a
    /// session for one query only.
    pub operation: String,
    /// Whose query it is. A new leader sends it with every task.
    pub principal: Principal,
    /// The id of the token that an agent signed in with, never the token.
    pub agent_token: Option<String>,
    /// The digest of every payload that the query uses. While it runs, none
    /// of them is deleted.
    pub payloads: Vec<Digest>,
    /// The node that planned it.
    pub planner: String,
    /// The digest of the submit message, which tells a repeat from another
    /// query with the same id.
    pub digest: Digest,
    /// Where the plan is.
    pub plan: PlanPlace,
    /// The settings of the session.
    pub settings: PayloadRef,
    /// The list of the functions that it calls.
    pub functions: Option<PayloadRef>,
    /// The client's trace.
    pub traceparent: Option<String>,
    /// The protocol version that the query keeps to its end.
    pub protocol: u32,
    /// The catalog revision that it was planned with.
    pub catalog_revision: u64,
    /// The versions of the tables that it reads.
    pub tables: Vec<PinnedTable>,
    /// Whoever holds this can fetch the query's outputs.
    pub fetch_token: Secret<16>,
    /// The resource group.
    pub group: String,
    /// Its place in the order of admission.
    pub admission_seq: u64,
    /// Whether it starts at once. If not, it waits for
    /// [`QueryChange::Admitted`].
    pub admitted: bool,
    /// What it writes.
    pub write: Option<WriteTarget>,
    /// When it was accepted.
    pub at: UnixMillis,
}

/// Where a query's plan is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlanPlace {
    /// In object storage.
    Stored(PayloadRef),
    /// Nowhere: a small read, whose planner sends it again to a new leader.
    NotStored,
}

/// A version of a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableVersion {
    /// The table does not exist yet.
    Absent,
    /// The version or the snapshot id.
    At(i64),
}

/// Which table. The id tells a table from another one that took its name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableIdentity {
    /// The catalog.
    pub catalog: String,
    /// The name, with its namespace.
    pub name: Vec<String>,
    /// The table's own id, if its format has one.
    pub id: Option<String>,
}

/// A table that a query reads, in one version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinnedTable {
    /// The table.
    pub table: TableIdentity,
    /// The version.
    pub version: TableVersion,
}

/// What a query writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteTarget {
    /// The id that the commit carries into the table, by which it can be
    /// found again.
    pub write_id: [u8; 16],
    /// The table, `None` for a sink that is no table.
    pub table: Option<PinnedTable>,
    /// The partitions that a change of rows reads.
    pub partitions: Opaque,
}

/// A change of a query.
#[derive(Debug, Clone, PartialEq)]
pub enum QueryChange {
    /// It got its slot.
    Admitted,
    /// The plan of a small read is now stored.
    PlanStored(PayloadRef),
    /// A new leader goes on with it.
    TakenOver {
        /// One more than the last. Attempt numbers are made from it, so none
        /// is used twice.
        takeover: u32,
    },
    /// The rest of the plan changed.
    PlanRevised(PlanRevision),
    /// Reports of tasks that the leader accepted.
    Outputs(Outputs),
    /// Lost outputs are made again.
    Rerun(Rerun),
    /// From here on it reads these fills of cached relations.
    CacheMoves(Vec<(CacheId, FillId)>),
    /// The tokens of fills that it runs itself.
    FillTokens(Vec<FillToken>),
    /// Rows of its result may have reached the client.
    Released(ReleasedResults),
    /// Its commit is about to be sent. No task of it starts after this.
    Intent(Intent),
    /// What became of its commit.
    Outcome(WriteOutcome),
    /// It ended.
    Ended {
        /// How.
        end: End,
        /// When.
        at: UnixMillis,
    },
}

/// A change of the plan. The bodies are the plan codec's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanRevision {
    /// One more than the last.
    pub revision: u32,
    /// The stages whose plan is another one now.
    pub fragments: Vec<(StageId, PayloadRef)>,
    /// What each task of a stage reads.
    pub assignments: Vec<(StageId, Opaque)>,
    /// The bounds of the exchanges that are divided by range.
    pub range_bounds: Vec<(StageId, PayloadRef)>,
}

/// A batch of accepted reports.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Outputs {
    /// The attempt that won, per map partition.
    pub winners: Vec<MapOutput>,
    /// Winners that are in object storage now.
    pub published: Vec<Published>,
    /// What the ended attempts used, also those that failed.
    pub usage: Vec<AttemptUsage>,
    /// Stages whose attempts have all ended: their usage becomes one sum.
    pub finished_stages: Vec<StageId>,
}

/// The output of a map partition: which attempt counts, and where it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MapOutput {
    /// The stage.
    pub stage: StageId,
    /// The map partition.
    pub map: u32,
    /// The stage attempt of this map.
    pub stage_attempt: u32,
    /// The task attempt.
    pub attempt: u32,
    /// The query's rerun number when the attempt started.
    pub rerun: u32,
    /// Who has the output.
    pub holder: Option<Holder>,
    /// Its copy in object storage.
    pub object: Option<ObjectPlace>,
    /// The fill, when the output is a block of a cached relation.
    pub fill: Option<(CacheId, FillId)>,
    /// The partial values of observed metrics, at most
    /// [`Self::MAX_OBSERVED`]. A larger one is left out and `observed_lost`
    /// is set, so that a new leader calls the metric missing and never
    /// reports a part of it.
    pub observed: Option<Opaque>,
    /// Whether a partial value was too large to be kept.
    pub observed_lost: bool,
}

impl MapOutput {
    /// The most bytes of observed metrics per map partition.
    pub const MAX_OBSERVED: usize = 1024;
}

/// Who has an output, besides object storage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Holder {
    /// One start of a worker, on its disk.
    Worker {
        /// The node.
        node: String,
        /// That start.
        incarnation: u64,
    },
    /// The leader, in its memory. A new leader has to make it again.
    Inline,
}

/// A part of a file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Extent {
    /// Where it begins.
    pub offset: u64,
    /// Its length in bytes.
    pub length: u64,
}

/// An output in object storage. One object can hold many of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectPlace {
    /// The object's name.
    pub name: String,
    /// The output's part of it.
    pub extent: Extent,
    /// The plan revision of the bounds by which the object was divided, if it
    /// was divided by range.
    pub bounds_revision: Option<u32>,
}

/// The copy of a winner in object storage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Published {
    /// The stage.
    pub stage: StageId,
    /// The map partition.
    pub map: u32,
    /// The stage attempt of the winner.
    pub stage_attempt: u32,
    /// The attempt of the winner.
    pub attempt: u32,
    /// Where it is.
    pub object: ObjectPlace,
}

/// What an attempt or a stage used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Usage {
    /// CPU time in milliseconds.
    pub cpu_ms: u64,
    /// The time that it held a slot, in milliseconds.
    pub slot_ms: u64,
    /// Bytes read from tables.
    pub scanned_bytes: u64,
    /// Bytes written to spill files.
    pub spilled_bytes: u64,
    /// Bytes of exchanges, read and written.
    pub shuffled_bytes: u64,
    /// Bytes that crossed a zone.
    pub cross_zone_bytes: u64,
    /// Requests to object storage.
    pub requests: u64,
    /// Rows written, by winners only.
    pub rows_written: u64,
    /// Bytes written, by winners only.
    pub bytes_written: u64,
    /// Files written, by winners only.
    pub files_written: u64,
    /// The most memory that one attempt held.
    pub peak_memory_bytes: u64,
}

impl Usage {
    /// Adds another attempt or stage: the peak is the larger one, everything
    /// else is a sum.
    pub fn add(&mut self, other: &Self) {
        let Self {
            cpu_ms,
            slot_ms,
            scanned_bytes,
            spilled_bytes,
            shuffled_bytes,
            cross_zone_bytes,
            requests,
            rows_written,
            bytes_written,
            files_written,
            peak_memory_bytes,
        } = self;
        for (sum, more) in [
            (cpu_ms, other.cpu_ms),
            (slot_ms, other.slot_ms),
            (scanned_bytes, other.scanned_bytes),
            (spilled_bytes, other.spilled_bytes),
            (shuffled_bytes, other.shuffled_bytes),
            (cross_zone_bytes, other.cross_zone_bytes),
            (requests, other.requests),
            (rows_written, other.rows_written),
            (bytes_written, other.bytes_written),
            (files_written, other.files_written),
        ] {
            *sum = sum.saturating_add(more);
        }
        *peak_memory_bytes = (*peak_memory_bytes).max(other.peak_memory_bytes);
    }
}

/// What one ended attempt used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttemptUsage {
    /// The stage.
    pub stage: StageId,
    /// The task.
    pub partition: u32,
    /// The stage attempt.
    pub stage_attempt: u32,
    /// The task attempt.
    pub attempt: u32,
    /// What it used.
    pub usage: Usage,
}

/// Outputs that are made again after a loss. One loss, one record: with two,
/// a leader that is lost in between would leave a mix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rerun {
    /// One more than the last.
    pub number: u32,
    /// The map partitions that run again.
    pub stages: Vec<StageRerun>,
    /// Objects that no longer count. Winners in them that still have a holder
    /// stay winners.
    pub discarded_objects: Vec<(StageId, String)>,
    /// Fills that take the place of lost ones.
    pub fills: Vec<FillToken>,
    /// Exchanges that no longer may be pipelined.
    pub now_blocking: Vec<StageId>,
    /// Exchanges whose range bounds no longer hold.
    pub discarded_bounds: Vec<StageId>,
}

/// The maps of one stage that run again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StageRerun {
    /// The stage.
    pub stage: StageId,
    /// Its map partitions.
    pub maps: Vec<u32>,
    /// The stage attempt that they get: one more than the stage's newest.
    pub stage_attempt: u32,
    /// Whether the maps may give other rows than before. What was derived
    /// from the old rows then no longer fits.
    pub other_rows: bool,
}

/// A fill that a query runs, and what lets its blocks be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FillToken {
    /// The cached relation.
    pub cache: CacheId,
    /// The fill.
    pub fill: FillId,
    /// The token.
    pub token: Secret<16>,
}

/// The parts of a result that a client may have begun to read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleasedResults {
    /// The hash of the client's ticket, never the ticket.
    pub ticket: Digest,
    /// Who may read it.
    pub owner: String,
    /// The attempt that is read, per result partition.
    pub partitions: Vec<ReleasedPartition>,
}

/// The one attempt of a result partition that a client can read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleasedPartition {
    /// The partition.
    pub partition: u32,
    /// The task attempt.
    pub attempt: u32,
    /// The worker's node.
    pub node: String,
    /// The start of that worker.
    pub incarnation: u64,
}

/// A commit that is about to be sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Intent {
    /// The query's write id.
    pub write_id: [u8; 16],
    /// Where it goes.
    pub target: IntentTarget,
}

/// Where a commit goes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IntentTarget {
    /// A table, whose history tells whether the commit is in it.
    Table(Box<TableIntent>),
    /// A sink that cannot be asked. Its commit is tried once.
    Opaque {
        /// The connector.
        connector: String,
        /// The table or the target, as the connector names it.
        target: String,
        /// What the connector promises, such as `exactly-once`.
        semantics: String,
    },
}

/// A commit to a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableIntent {
    /// The table.
    pub table: TableIdentity,
    /// The version that the commit builds on.
    pub base: TableVersion,
    /// The bytes to send: the same ones each time.
    pub commit: PayloadRef,
    /// What a commit on a newer base is built from.
    pub parts: PayloadRef,
    /// What the conflict check needs, in the form of the plan codec.
    pub check: Opaque,
    /// The schema, the protocol, the table's id and the time that were fixed
    /// once: a commit that is built again never reads the clock.
    pub change: Opaque,
    /// The user's own key, the operation and the counts, for the answer.
    pub summary: Opaque,
    /// The bases of the intents before this one. Their bytes may still
    /// arrive.
    pub sent: Vec<TableVersion>,
}

/// What became of a commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteOutcome {
    /// It is in the table, or the connector confirmed it.
    Committed {
        /// The version that it made, if the target has versions.
        version: Option<i64>,
    },
    /// It is not in the table and never will be.
    Failed(FailureInfo),
}

/// An error as the client sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailureInfo {
    /// The error class.
    pub class: String,
    /// The SQLSTATE.
    pub sql_state: String,
    /// The message.
    pub message: String,
}

/// How a query ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum End {
    /// With its whole result.
    Finished,
    /// With an error, and nothing written.
    Failed(FailureInfo),
    /// Somebody cancelled it before its commit began.
    Cancelled,
    /// Its commit began and nobody knows what became of it. The outcome can
    /// still be found and saved.
    OutcomeUnknown(FailureInfo),
    /// The cluster was restored from a copy in which it had not ended. It
    /// wrote nothing.
    ClusterRestored,
    /// The same for a query that writes: whether its commit is in the table
    /// has to be looked up.
    OutcomeUnknownAfterRestore,
}
